// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! SpurDB's side of a Hudi staged write: a flush is acked once its file and the file's write
//! status are durable, a background task commits the open instant's statuses through hudi-rs
//! `Table::commit` on an interval, and at startup every instant left open is recommitted from
//! its statuses, or rolled back if it cannot be. The statuses are SpurDB's checkpoint, which
//! hudi-rs never stores.

use crate::common::error::SinkError;
use chrono::{DateTime, Utc};
use futures::{StreamExt, TryStreamExt};
use hudi_core::error::{CoreError, WriteConflictReason};
use hudi_core::metadata::commit::HoodieCommitMetadata;
use hudi_core::table::Table;
use hudi_core::write::{CommitOptions, WriteOperationType, WriteStatus};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Notify};
use tokio::time::Instant;

/// How often a writer refreshes the heartbeats of its instants, and how many refreshes it may miss
/// before another writer takes them over. Every writer of a table must use the same values.
#[derive(Clone, Copy)]
pub struct Lease {
    pub interval: Duration,
    pub misses: u32,
}

/// hudi-rs defaults to 10 minutes, which every start after a crash would wait.
pub const LEASE: Lease = Lease {
    interval: Duration::from_secs(5),
    misses: 6,
};

impl Lease {
    fn expiry(&self) -> Duration {
        self.interval * self.misses
    }

    /// How long a start waits for another writer's heartbeats to stop.
    fn start_limit(&self) -> Duration {
        self.expiry() + 2 * self.interval
    }

    pub(super) fn options(&self) -> [(String, String); 2] {
        [
            (
                "hoodie.client.heartbeat.interval_in_ms".into(),
                self.interval.as_millis().to_string(),
            ),
            (
                "hoodie.client.heartbeat.tolerable.misses".into(),
                self.misses.to_string(),
            ),
        ]
    }
}

/// The trace table and the data schema its handles write and its commits record.
pub struct HudiTable {
    /// None once the commit task ended.
    table: tokio::sync::Mutex<Option<Table>>,
    pub schema: arrow59::datatypes::SchemaRef,
}

pub(super) fn hudi(step: &'static str) -> impl Fn(CoreError) -> SinkError {
    move |error| {
        let message = format!("hudi {step}: {error}");
        match error {
            CoreError::WriteConflict {
                reason: WriteConflictReason::InstantLost,
                ..
            } => SinkError::InstantLost(message),
            _ => SinkError::Storage(message),
        }
    }
}

fn released() -> SinkError {
    SinkError::Flush("the hudi table was released".into())
}

impl HudiTable {
    pub fn new(table: Table, schema: arrow59::datatypes::SchemaRef) -> Self {
        Self {
            table: tokio::sync::Mutex::new(Some(table)),
            schema,
        }
    }

    async fn begin(&self) -> Result<String, SinkError> {
        let mut table = self.table.lock().await;
        let table = table.as_mut().ok_or_else(released)?;
        // Every flush writes a new file group, with no index lookup or small-file packing.
        table
            .start_commit(WriteOperationType::BulkInsert)
            .await
            .map_err(hudi("begin"))
    }

    /// Returns the instant's completion time, which hudi-rs takes just before it stores the commit.
    async fn commit(
        &self,
        instant: &str,
        statuses: Vec<WriteStatus>,
    ) -> Result<Option<String>, SinkError> {
        let mut table = self.table.lock().await;
        let table = table.as_mut().ok_or_else(released)?;
        table
            .commit(instant, statuses, &self.schema, &CommitOptions::new())
            .await
            .map(|result| result.completion_time)
            .map_err(hudi("commit"))
    }

    /// Also completes an instant whose commit stored it and then failed, as a retry must.
    async fn recommit(&self, instant: &str, statuses: Vec<WriteStatus>) -> Result<(), SinkError> {
        let mut table = self.table.lock().await;
        let table = table.as_mut().ok_or_else(released)?;
        table
            .recommit(instant, statuses, &self.schema, &CommitOptions::new())
            .await
            .map(|_| ())
            .map_err(hudi("recommit"))
    }

    /// Undoes an instant that is not completed: deletes the files its markers name.
    async fn rollback(&self, instant: &str) -> Result<(), SinkError> {
        let mut table = self.table.lock().await;
        let table = table.as_mut().ok_or_else(released)?;
        table
            .rollback(instant)
            .await
            .map(|_| ())
            .map_err(hudi("rollback"))
    }

    async fn pending(&self) -> Result<Vec<String>, SinkError> {
        let table = self.table.lock().await;
        let table = table.as_ref().ok_or_else(released)?;
        table.pending_commits().await.map_err(hudi("timeline"))
    }

    /// Whether an instant this writer began can still commit. Reads no storage.
    async fn is_live(&self, instant: &str) -> bool {
        let table = self.table.lock().await;
        match table.as_ref() {
            Some(table) => table.has_live_heartbeat(instant).await.unwrap_or(false),
            None => false,
        }
    }

    /// When the store last saw the instant's heartbeat, by the store's clock.
    async fn heartbeat(&self, instant: &str) -> Result<Option<DateTime<Utc>>, SinkError> {
        let table = self.table.lock().await;
        let table = table.as_ref().ok_or_else(released)?;
        table
            .last_heartbeat_time(instant)
            .await
            .map_err(hudi("read heartbeat"))
    }
}

/// Whether another writer took the instant over, or may have since this one's heartbeat expired.
/// The caller rolls such an instant back. A conflict over files or the schema must not match, as
/// that would delete acked files.
fn instant_taken(error: &SinkError) -> bool {
    matches!(error, SinkError::InstantLost(_))
}

/// The object of a path that a write status names relative to the table.
pub(super) fn object_at(table: &Path, path: &str) -> Path {
    path.split('/')
        .fold(table.clone(), |dir, part| dir.join(part))
}

/// Durable write statuses by transaction, one object per staged file.
pub struct StatusLog {
    store: Arc<dyn ObjectStore>,
    table: Path,
    hoodie: Path,
    root: Path,
}

fn storage(step: &str, error: impl std::fmt::Display) -> SinkError {
    SinkError::Storage(format!("status log {step}: {error}"))
}

impl StatusLog {
    /// Inside `.hoodie`, where readers ignore it.
    pub fn new(store: Arc<dyn ObjectStore>, table: Path) -> Self {
        let hoodie = table.clone().join(".hoodie");
        let root = hoodie.clone().join(".spurdb-staged");
        Self {
            store,
            table,
            hoodie,
            root,
        }
    }

    async fn record(
        &self,
        transaction: &str,
        key: &str,
        status: &WriteStatus,
    ) -> Result<(), SinkError> {
        let bytes = serde_json::to_vec(status).map_err(|e| storage("encode", e))?;
        let path = self
            .root
            .clone()
            .join(transaction)
            .join(format!("{key}.json"));
        self.store
            .put(&path, PutPayload::from(bytes))
            .await
            .map(|_| ())
            .map_err(|e| storage("put", e))
    }

    async fn load(&self, transaction: &str) -> Result<Vec<WriteStatus>, SinkError> {
        let dir = self.root.clone().join(transaction);
        let objects: Vec<_> = self
            .store
            .list(Some(&dir))
            .try_collect()
            .await
            .map_err(|e| storage("list", e))?;
        let mut statuses = Vec::with_capacity(objects.len());
        for object in objects {
            let bytes = self
                .store
                .get(&object.location)
                .await
                .map_err(|e| storage("get", e))?
                .bytes()
                .await
                .map_err(|e| storage("read", e))?;
            statuses.push(serde_json::from_slice(&bytes).map_err(|e| storage("decode", e))?);
        }
        Ok(statuses)
    }

    /// The statuses whose file exists; hudi-rs refuses to recommit any other. A commit deletes the
    /// file of a status it was not given, one whose put was stored but reported as failed.
    async fn with_files(
        &self,
        transaction: &str,
        statuses: Vec<WriteStatus>,
    ) -> Result<Vec<WriteStatus>, SinkError> {
        let found: Vec<_> = futures::stream::iter(statuses)
            .map(|status| async move {
                let Some(path) = status.stat().path.clone() else {
                    return Ok(Some(status));
                };
                match self.store.head(&object_at(&self.table, &path)).await {
                    Ok(_) => Ok(Some(status)),
                    Err(object_store::Error::NotFound { .. }) => {
                        tracing::error!(
                            transaction,
                            path,
                            "a recorded hudi file is gone; its spans are lost if they were acked"
                        );
                        Ok(None)
                    }
                    Err(e) => Err(storage("head", e)),
                }
            })
            .buffer_unordered(32)
            .try_collect()
            .await?;
        Ok(found.into_iter().flatten().collect())
    }

    async fn transactions(&self) -> Result<Vec<String>, SinkError> {
        let listed = self
            .store
            .list_with_delimiter(Some(&self.root))
            .await
            .map_err(|e| storage("list", e))?;
        Ok(listed
            .common_prefixes
            .iter()
            .filter_map(|prefix| prefix.filename().map(str::to_string))
            .collect())
    }

    async fn timeline(&self) -> Result<Vec<Path>, SinkError> {
        let timeline = self.hoodie.clone().join("timeline");
        let listed = self
            .store
            .list_with_delimiter(Some(&timeline))
            .await
            .map_err(|e| storage("list timeline", e))?;
        Ok(listed.objects.into_iter().map(|o| o.location).collect())
    }

    /// Write instants that are not completed, and whether each could be: one is only half begun
    /// without its inflight file, which hudi-rs `pending_commits` leaves out, and a replacecommit
    /// is another engine's.
    async fn pending(&self) -> Result<BTreeMap<String, bool>, SinkError> {
        let timeline = self.timeline().await?;
        let mut pending = BTreeMap::new();
        let mut completed = HashSet::new();
        for name in timeline.iter().filter_map(|path| path.filename()) {
            let Some((instant, state)) = name.split_once('.') else {
                continue;
            };
            match state {
                "inflight" | "commit.inflight" => {
                    pending.insert(instant.to_string(), true);
                }
                "commit.requested" | "replacecommit.requested" | "replacecommit.inflight" => {
                    pending.entry(instant.to_string()).or_insert(false);
                }
                _ => {
                    if let Some((instant, _)) = instant.split_once('_') {
                        completed.insert(instant);
                    }
                }
            }
        }
        pending.retain(|instant, _| !completed.contains(instant.as_str()));
        Ok(pending)
    }

    /// The data files a completed instant's commit metadata names.
    async fn committed_files(&self, instant: &str) -> Result<HashSet<String>, SinkError> {
        let commit = self
            .timeline()
            .await?
            .into_iter()
            .find(|path| {
                path.filename().is_some_and(|name| {
                    name.starts_with(&format!("{instant}_")) && name.ends_with(".commit")
                })
            })
            .ok_or_else(|| storage("read commit", format!("{instant} is not completed")))?;
        let bytes = self
            .store
            .get(&commit)
            .await
            .map_err(|e| storage("get commit", e))?
            .bytes()
            .await
            .map_err(|e| storage("read commit", e))?;
        let metadata =
            HoodieCommitMetadata::from_avro_bytes(&bytes).map_err(|e| storage("read commit", e))?;
        Ok(metadata
            .iter_write_stats()
            .filter_map(|(_, stat)| stat.path.clone())
            .collect())
    }

    /// Whether readers count the instant as committed because the active timeline starts after it.
    async fn before_timeline(&self, instant: &str) -> Result<bool, SinkError> {
        let timeline = self.timeline().await?;
        let first = timeline
            .iter()
            .filter_map(|path| path.filename())
            .filter(|name| name.starts_with(|c: char| c.is_ascii_digit()))
            .min();
        Ok(first.is_some_and(|first| instant < first))
    }

    async fn clear(&self, transaction: &str) -> Result<(), SinkError> {
        let dir = self.root.clone().join(transaction);
        let objects: Vec<_> = self
            .store
            .list(Some(&dir))
            .try_collect()
            .await
            .map_err(|e| storage("list", e))?;
        futures::stream::iter(objects)
            .map(|object| async move {
                match self.store.delete(&object.location).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                    Err(e) => Err(storage("delete", e)),
                }
            })
            .buffer_unordered(32)
            .try_collect::<Vec<()>>()
            .await
            .map(|_| ())
    }
}

/// The files of one transaction still being written; it commits only once they finish.
struct Open {
    id: String,
    writing: AtomicUsize,
    idle: Notify,
    staged: std::sync::Mutex<Vec<WriteStatus>>,
}

impl Open {
    fn new(id: String) -> Arc<Self> {
        Arc::new(Self {
            id,
            writing: AtomicUsize::new(0),
            idle: Notify::new(),
            staged: std::sync::Mutex::new(Vec::new()),
        })
    }

    async fn drained(&self) {
        loop {
            let idle = self.idle.notified();
            if self.writing.load(Ordering::Acquire) == 0 {
                return;
            }
            idle.await;
        }
    }
}

/// A file being written into a transaction; the transaction waits for it to finish or fail.
pub struct Stage {
    open: Arc<Open>,
}

impl Stage {
    pub fn transaction(&self) -> &str {
        &self.open.id
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        if self.open.writing.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.open.idle.notify_waiters();
        }
    }
}

/// Points where tests stop or interleave the commit task and a flush.
#[cfg(any(test, feature = "test-util"))]
#[derive(Default)]
pub struct Hooks {
    /// Runs while a flush takes its instant.
    pub in_stage: std::sync::Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
    /// Runs once the next instant has begun, before the open one is swapped out.
    pub after_begin: std::sync::Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
    /// Runs once the sealed instant has no file in flight, before it commits.
    pub after_drained: std::sync::Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
    pub panic_in_seal: AtomicBool,
    /// Ends a commit with an error at a step, as a crash there would.
    pub stop_at: std::sync::atomic::AtomicU8,
    /// How long the commit task waits after each seal.
    pub waits: std::sync::Mutex<Vec<Duration>>,
}

pub const STOP_BEFORE_COMMIT: u8 = 1;
/// After `Table::commit` stored the instant, before SpurDB clears its statuses.
pub const STOP_AFTER_COMMIT: u8 = 2;

struct Inner {
    table: HudiTable,
    log: StatusLog,
    open: std::sync::Mutex<Arc<Open>>,
    /// Transactions whose commit failed after their successor began; retried first.
    unfinished: tokio::sync::Mutex<Vec<(String, Vec<WriteStatus>)>>,
    /// The instant the next seal opens, begun ahead so its requests do not delay the commit;
    /// changed only under `unfinished`. So an instant is always pending while another commits, and
    /// hudi-rs then skips metadata table compaction: that table must stay off.
    spare: std::sync::Mutex<Option<String>>,
    /// Cleared when the commit task ends, after which nothing may be acked.
    committing: AtomicBool,
    /// Why this writer stopped, once another writer has taken over the table.
    taken_over: std::sync::Mutex<Option<String>>,
    #[cfg(any(test, feature = "test-util"))]
    hooks: Hooks,
}

/// Clears [`Inner::committing`] however the commit task ends, a panic included.
struct Committing(Arc<Inner>);

impl Drop for Committing {
    fn drop(&mut self) {
        self.0.committing.store(false, Ordering::Release);
        // Ends the heartbeats, which would keep another writer from starting.
        if let Ok(mut table) = self.0.table.table.try_lock() {
            table.take();
        }
        // The loop returns at shutdown or once another writer takes over; else it panicked.
        if std::thread::panicking() {
            tracing::error!("the hudi commit task panicked; flushes are refused");
        } else {
            tracing::info!("the hudi commit task stopped");
        }
    }
}

/// Acked files no commit names: another writer rolled back or completed their instant.
pub struct Orphaned {
    pub transaction: String,
    pub statuses: Vec<WriteStatus>,
}

/// The pending instants, once no heartbeat of theirs has changed for the lease's expiry. Compares
/// each heartbeat with its last reading, never with this host's clock, which may be skewed.
async fn abandoned(
    table: &HudiTable,
    log: &StatusLog,
    lease: Lease,
) -> Result<BTreeMap<String, bool>, SinkError> {
    let started = Instant::now();
    let mut seen = HashMap::new();
    loop {
        let pending = log.pending().await?;
        let mut live = None;
        for instant in pending.keys() {
            let Some(beat) = table.heartbeat(instant).await? else {
                continue;
            };
            let now = Instant::now();
            let last = seen.entry(instant.clone()).or_insert((beat, now));
            if last.0 != beat {
                *last = (beat, now);
            }
            if now - last.1 <= lease.expiry() {
                live = Some(instant);
            }
        }
        let Some(live) = live else {
            return Ok(pending);
        };
        if started.elapsed() > lease.start_limit() {
            return Err(SinkError::Storage(format!(
                "another writer is using the hudi table: it refreshed the heartbeat of instant \
                 {live} within the last {:?}; stop it before starting this one",
                lease.expiry()
            )));
        }
        tokio::time::sleep(lease.interval / 2).await;
    }
}

pub struct StagedCommits {
    inner: Arc<Inner>,
    requests: mpsc::UnboundedSender<oneshot::Sender<Result<(), String>>>,
}

impl StagedCommits {
    /// Commits every transaction left open from its logged statuses, then begins one. One that
    /// cannot be committed is rolled back. Returns the acked files that no commit names.
    pub async fn start(
        table: HudiTable,
        log: StatusLog,
        interval: Duration,
        lease: Lease,
    ) -> Result<(Self, Vec<Orphaned>), SinkError> {
        for (transaction, completable) in &abandoned(&table, &log, lease).await? {
            let statuses = log.load(transaction).await?;
            let statuses = log.with_files(transaction, statuses).await?;
            let files = statuses.len();
            if *completable || files > 0 {
                match table.recommit(transaction, statuses).await {
                    Ok(()) => {
                        log.clear(transaction).await?;
                        tracing::info!(transaction, files, "committed a transaction left open");
                        continue;
                    }
                    Err(error) if files > 0 && !instant_taken(&error) => return Err(error),
                    Err(error) => tracing::warn!(%error, transaction, "cannot commit it"),
                }
            }
            table.rollback(transaction).await?;
            tracing::info!(transaction, files, "rolled back a transaction left open");
        }
        let mut orphaned = Vec::new();
        for transaction in log.transactions().await? {
            let mut statuses = log.load(&transaction).await?;
            // A local store keeps the empty directory of every instant.
            if statuses.is_empty() {
                continue;
            }
            // Committed before its statuses were cleared: recommitting only removes its markers.
            match table.recommit(&transaction, statuses.clone()).await {
                Ok(()) => {
                    let named = log.committed_files(&transaction).await?;
                    statuses.retain(|status| {
                        let path = status.stat().path.as_ref();
                        path.is_some_and(|path| !named.contains(path))
                    });
                }
                Err(error) if !instant_taken(&error) => return Err(error),
                Err(_) if log.before_timeline(&transaction).await? => statuses.clear(),
                Err(_) => {}
            }
            if statuses.is_empty() {
                log.clear(&transaction).await?;
            } else {
                orphaned.push(Orphaned {
                    transaction,
                    statuses,
                });
            }
        }
        let first = table.begin().await?;
        let inner = Arc::new(Inner {
            table,
            log,
            open: std::sync::Mutex::new(Open::new(first)),
            unfinished: Default::default(),
            spare: Default::default(),
            committing: AtomicBool::new(true),
            taken_over: Default::default(),
            #[cfg(any(test, feature = "test-util"))]
            hooks: Hooks::default(),
        });
        let (requests, received) = mpsc::unbounded_channel();
        tokio::spawn(commit_loop(inner.clone(), received, interval));
        Ok((Self { inner, requests }, orphaned))
    }

    /// Why flushes are refused, once they are.
    pub fn stopped(&self) -> Option<String> {
        let committing = self.inner.committing.load(Ordering::Acquire);
        (!committing).then(|| self.inner.stopped().to_string())
    }

    /// Forgets a transaction's statuses, once its rows are committed elsewhere.
    pub async fn clear(&self, transaction: &str) -> Result<(), SinkError> {
        self.inner.log.clear(transaction).await
    }

    pub fn table(&self) -> &HudiTable {
        &self.inner.table
    }

    /// Starts writing a file into the open transaction. Counted under the lock that swaps the
    /// open transaction, so a commit cannot miss a file that took its instant.
    pub fn stage(&self) -> Result<Stage, SinkError> {
        let open = self.inner.open.lock().unwrap();
        if !self.inner.committing.load(Ordering::Acquire) {
            return Err(self.inner.stopped());
        }
        #[cfg(any(test, feature = "test-util"))]
        if let Some(hook) = &*self.inner.hooks.in_stage.lock().unwrap() {
            hook();
        }
        open.writing.fetch_add(1, Ordering::AcqRel);
        Ok(Stage { open: open.clone() })
    }

    /// Records the file's status durably; once this returns the file may be acked.
    pub async fn staged(
        &self,
        stage: Stage,
        key: &str,
        status: WriteStatus,
    ) -> Result<(), SinkError> {
        self.inner.log.record(&stage.open.id, key, &status).await?;
        stage.open.staged.lock().unwrap().push(status);
        if !self.inner.committing.load(Ordering::Acquire) {
            return Err(self.inner.stopped());
        }
        Ok(())
    }

    /// Refuses later flushes, then completes every instant, so the next start waits for none.
    pub async fn close(&self) -> Result<(), SinkError> {
        self.commit_pending().await?;
        let mut unfinished = self.inner.unfinished.lock().await;
        let open = {
            let open = self.inner.open.lock().unwrap();
            self.inner.committing.store(false, Ordering::Release);
            open.clone()
        };
        open.drained().await;
        self.inner.finish(&mut unfinished).await?;
        // Kept until committed: a second close must not commit the instant without them.
        let statuses = open.staged.lock().unwrap().clone();
        self.inner.commit(&open.id, statuses, true).await?;
        open.staged.lock().unwrap().clear();
        let spare = self.inner.spare.lock().unwrap().clone();
        if let Some(spare) = spare {
            // Completed empty: a crash inside a rollback would leave that rollback pending.
            match self.inner.commit(&spare, Vec::new(), true).await {
                Err(error) if instant_taken(&error) => self.inner.discard(&spare).await,
                completed => drop(completed?),
            }
            *self.inner.spare.lock().unwrap() = None;
        }
        Ok(())
    }

    /// Commits the open transaction once its files finish, so every acked file is committed.
    pub async fn commit_pending(&self) -> Result<(), SinkError> {
        let stopped = || self.inner.stopped();
        let (done, outcome) = oneshot::channel();
        self.requests.send(done).map_err(|_| stopped())?;
        outcome
            .await
            .map_err(|_| stopped())?
            .map_err(SinkError::Flush)
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn open_transaction(&self) -> String {
        self.inner.open.lock().unwrap().id.clone()
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn spare_transaction(&self) -> Option<String> {
        self.inner.spare.lock().unwrap().clone()
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn hooks(&self) -> &Hooks {
        &self.inner.hooks
    }
}

impl Inner {
    fn stopped(&self) -> SinkError {
        let reason = self.taken_over.lock().unwrap().clone();
        SinkError::Flush(reason.unwrap_or_else(|| "hudi commit task stopped".into()))
    }

    /// Refuses every later flush: its instant may never become readable.
    fn stop_taken_over(&self, instant: &str, error: SinkError) -> SinkError {
        let reason = format!(
            "another writer took over the hudi table while instant {instant} was open, or may \
             have since its heartbeat expired, so this writer stopped accepting writes; run one \
             writer per table and restart it: {error}"
        );
        tracing::error!("{reason}");
        *self.taken_over.lock().unwrap() = Some(reason);
        self.committing.store(false, Ordering::Release);
        self.stopped()
    }

    #[cfg(any(test, feature = "test-util"))]
    fn stop(&self, step: u8) -> Result<(), SinkError> {
        if self.hooks.stop_at.load(Ordering::Acquire) == step {
            return Err(SinkError::Flush(format!("stopped at commit step {step}")));
        }
        Ok(())
    }

    #[cfg(not(any(test, feature = "test-util")))]
    fn stop(&self, _step: u8) -> Result<(), SinkError> {
        Ok(())
    }

    async fn commit(
        &self,
        id: &str,
        statuses: Vec<WriteStatus>,
        retry: bool,
    ) -> Result<Option<String>, SinkError> {
        self.stop(STOP_BEFORE_COMMIT)?;
        let completion = if retry {
            self.table.recommit(id, statuses).await?;
            None
        } else {
            self.table.commit(id, statuses).await?
        };
        self.stop(STOP_AFTER_COMMIT)?;
        if let Err(error) = self.log.clear(id).await {
            tracing::warn!(%error, transaction = id, "statuses of a committed transaction remain; the next start clears them");
        }
        Ok(completion)
    }

    /// Retries the transactions whose commit failed.
    async fn finish(
        &self,
        unfinished: &mut Vec<(String, Vec<WriteStatus>)>,
    ) -> Result<(), SinkError> {
        while let Some((id, statuses)) = unfinished.first().cloned() {
            if let Err(error) = self.commit(&id, statuses, true).await {
                return Err(if instant_taken(&error) {
                    self.stop_taken_over(&id, error)
                } else {
                    error
                });
            }
            unfinished.remove(0);
        }
        Ok(())
    }

    /// Begins an instant, which hudi-rs refuses while another writer's is live.
    async fn begin(&self) -> Result<String, SinkError> {
        match self.table.begin().await {
            // The other instant may be this writer's own, left by a begin that failed.
            Err(error) if instant_taken(&error) => {
                let open = self.open.lock().unwrap().id.clone();
                Err(if self.table.pending().await?.contains(&open) {
                    error
                } else {
                    self.stop_taken_over(&open, error)
                })
            }
            begun => begun,
        }
    }

    /// Begins the spare, unless there is one or a failed commit comes first.
    async fn prepare(&self) -> Result<(), SinkError> {
        let unfinished = self.unfinished.lock().await;
        let wanted = unfinished.is_empty() && self.spare.lock().unwrap().is_none();
        if wanted && self.committing.load(Ordering::Acquire) {
            let started = std::time::Instant::now();
            let spare = self.begin().await;
            // Apart from `hudi_commit`, whose timer has ended.
            crate::common::telemetry::record_sink_stage(
                "hudi_begin_spare",
                started.elapsed().as_secs_f64(),
            );
            *self.spare.lock().unwrap() = Some(spare?);
        }
        Ok(())
    }

    /// The spare, or a new instant without one. A spare whose heartbeat expired cannot commit.
    async fn next(&self) -> Result<String, SinkError> {
        let spare = self.spare.lock().unwrap().clone();
        let next = match spare {
            Some(spare) if self.table.is_live(&spare).await => spare,
            spare => {
                // Begun first: that fails while another writer is live, which may own the spare.
                let next = self.begin().await?;
                if let Some(expired) = spare {
                    self.discard(&expired).await;
                }
                next
            }
        };
        *self.spare.lock().unwrap() = None;
        Ok(next)
    }

    /// Rolls back an instant that no file went to. Its heartbeat ends even if that fails.
    async fn discard(&self, instant: &str) {
        if let Err(error) = self.table.rollback(instant).await {
            tracing::warn!(%error, instant, "an unused hudi instant stays pending; the next start completes it");
        }
    }

    /// Opens the next transaction, then commits the previous one once its files finish. An
    /// idle transaction stays open rather than committing empty. Returns how long ago the commit
    /// was stored, zero without one.
    async fn seal(&self) -> Result<Duration, SinkError> {
        let mut unfinished = self.unfinished.lock().await;
        self.finish(&mut unfinished).await?;
        if !self.committing.load(Ordering::Acquire) {
            return Ok(Duration::ZERO);
        }
        let busy = {
            let open = self.open.lock().unwrap();
            open.writing.load(Ordering::Acquire) > 0 || !open.staged.lock().unwrap().is_empty()
        };
        if !busy {
            return Ok(Duration::ZERO);
        }
        let next = Open::new(self.next().await?);
        #[cfg(any(test, feature = "test-util"))]
        {
            if let Some(hook) = &*self.hooks.after_begin.lock().unwrap() {
                hook();
            }
            if self.hooks.panic_in_seal.load(Ordering::Acquire) {
                panic!("commit task panicked");
            }
        }
        let sealed = std::mem::replace(&mut *self.open.lock().unwrap(), next);
        sealed.drained().await;
        #[cfg(any(test, feature = "test-util"))]
        if let Some(hook) = &*self.hooks.after_drained.lock().unwrap() {
            hook();
        }
        let statuses = std::mem::take(&mut *sealed.staged.lock().unwrap());
        let called = std::time::Instant::now();
        match self.commit(&sealed.id, statuses.clone(), false).await {
            Ok(completion) => Ok(stored_ago(
                completion.as_deref(),
                Utc::now(),
                called.elapsed(),
            )),
            Err(error) => {
                unfinished.push((sealed.id.clone(), statuses));
                Err(if instant_taken(&error) {
                    self.stop_taken_over(&sealed.id, error)
                } else {
                    error
                })
            }
        }
    }
}

/// How long ago a commit completed, at most the time `since_call`: a clock that jumped or a table
/// in another time zone must not make commits run back to back.
fn stored_ago(completion: Option<&str>, now: DateTime<Utc>, since_call: Duration) -> Duration {
    completion
        .and_then(|time| chrono::NaiveDateTime::parse_from_str(time, "%Y%m%d%H%M%S%3f").ok())
        .and_then(|time| (now - time.and_utc()).to_std().ok())
        .unwrap_or_default()
        .min(since_call)
}

async fn commit_loop(
    inner: Arc<Inner>,
    mut requests: mpsc::UnboundedReceiver<oneshot::Sender<Result<(), String>>>,
    interval: Duration,
) {
    // Declared first, so a panic marks this writer stopped before it releases the waiting callers.
    let mut waiting = Vec::new();
    let committing = Committing(inner.clone());
    // The interval runs from when the last commit was stored, so neither its cleanup nor beginning
    // the spare adds to it.
    let mut until = Instant::now() + interval;
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(until) => {}
            request = requests.recv() => match request {
                Some(done) => waiting.push(done),
                None => return,
            },
        }
        while let Ok(done) = requests.try_recv() {
            waiting.push(done);
        }
        let started = std::time::Instant::now();
        let sealed = inner.seal().await;
        let wait = interval.saturating_sub(*sealed.as_ref().unwrap_or(&Duration::ZERO));
        #[cfg(any(test, feature = "test-util"))]
        inner.hooks.waits.lock().unwrap().push(wait);
        until = Instant::now() + wait;
        let outcome = sealed.map(|_| ()).map_err(|error| error.to_string());
        crate::common::telemetry::record_sink_stage("hudi_commit", started.elapsed().as_secs_f64());
        if let Err(error) = &outcome {
            tracing::error!(%error, "commit failed; the transaction stays open and is retried");
        }
        if inner.taken_over.lock().unwrap().is_some() {
            drop(committing);
            for done in waiting.drain(..) {
                let _ = done.send(outcome.clone());
            }
            return;
        }
        for done in waiting.drain(..) {
            let _ = done.send(outcome.clone());
        }
        if let Err(error) = inner.prepare().await {
            if inner.taken_over.lock().unwrap().is_some() {
                return;
            }
            tracing::warn!(%error, "cannot begin the next hudi instant ahead; the next commit begins it");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_commit_is_never_counted_as_stored_before_its_call() {
        let now = DateTime::parse_from_rfc3339("2026-12-24T18:00:02.500Z")
            .unwrap()
            .to_utc();
        let ms = Duration::from_millis;
        for (completion, since_call, ago) in [
            (Some("20261224180001200"), ms(1_700), ms(1_300)),
            // The clock jumped ahead, or the table's zone is behind UTC.
            (Some("20261224100001200"), ms(1_700), ms(1_700)),
            // The clock jumped back, or the table's zone is ahead of UTC.
            (Some("20261225020001200"), ms(1_700), ms(0)),
            (Some("not a time"), ms(1_700), ms(0)),
            (None, ms(1_700), ms(0)),
        ] {
            assert_eq!(
                stored_ago(completion, now, since_call),
                ago,
                "{completion:?}"
            );
        }
    }

    #[test]
    fn only_a_lost_instant_is_taken_not_a_conflict_over_files_or_schema() {
        let taken = |error| instant_taken(&hudi("commit")(error));
        let conflict = |reason| CoreError::WriteConflict {
            reason,
            message: "cannot commit 1".into(),
        };
        assert!(taken(conflict(WriteConflictReason::InstantLost)));
        assert!(!taken(conflict(WriteConflictReason::ConflictingWrite)));
        assert!(!taken(CoreError::Write("recommit it".into())));
        assert!(!taken(CoreError::Schema("cannot change type".into())));
    }
}
