// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! SpurDB's side of a Hudi staged write: a flush is acked once its file and the file's write
//! status are durable, a background task commits the open instant's statuses through
//! [`HudiTransactions`] on an interval, and at startup every instant left open is committed
//! from its statuses. The statuses are SpurDB's checkpoint, which hudi-rs never stores.

use crate::common::error::SinkError;
use crate::writer::hudi::transaction::HudiTransactions;
use futures::{StreamExt, TryStreamExt};
use hudi_core::metadata::commit::HoodieWriteStat;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Notify};

/// Hudi transactions committing the trace table's schema.
pub struct HudiTable {
    pub transactions: HudiTransactions,
    pub schema: arrow59::datatypes::SchemaRef,
}

pub(super) fn hudi(step: &'static str) -> impl Fn(hudi_core::error::CoreError) -> SinkError {
    move |error| SinkError::Storage(format!("hudi {step}: {error}"))
}

impl HudiTable {
    async fn begin(&self) -> Result<String, SinkError> {
        self.transactions.begin().await.map_err(hudi("begin"))
    }

    async fn commit(&self, instant: &str, statuses: Vec<HoodieWriteStat>) -> Result<(), SinkError> {
        self.transactions
            .commit(instant, &statuses, &self.schema)
            .await
            .map_err(hudi("commit"))
    }

    async fn recover(
        &self,
        instant: &str,
        statuses: Vec<HoodieWriteStat>,
    ) -> Result<(), SinkError> {
        self.transactions
            .recover_pending(instant, &statuses, &self.schema)
            .await
            .map_err(hudi("recover"))
    }

    async fn clean_completed(&self) -> Result<(), SinkError> {
        self.transactions
            .clean_completed_markers()
            .await
            .map_err(hudi("markers"))
    }

    async fn pending(&self) -> Result<Vec<String>, SinkError> {
        self.transactions
            .pending_instants()
            .await
            .map_err(hudi("timeline"))
    }
}

/// Durable write statuses by transaction, one object per staged file.
pub struct StatusLog {
    store: Arc<dyn ObjectStore>,
    root: Path,
}

fn storage(step: &str, error: impl std::fmt::Display) -> SinkError {
    SinkError::Storage(format!("status log {step}: {error}"))
}

impl StatusLog {
    pub fn new(store: Arc<dyn ObjectStore>, root: Path) -> Self {
        Self { store, root }
    }

    async fn record(
        &self,
        transaction: &str,
        key: &str,
        status: &HoodieWriteStat,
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

    async fn load(&self, transaction: &str) -> Result<Vec<HoodieWriteStat>, SinkError> {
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
    staged: std::sync::Mutex<Vec<HoodieWriteStat>>,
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
}

struct Inner {
    table: HudiTable,
    log: StatusLog,
    open: std::sync::Mutex<Arc<Open>>,
    /// Transactions whose commit failed after their successor began; retried first.
    unfinished: tokio::sync::Mutex<Vec<(String, Vec<HoodieWriteStat>)>>,
    /// Cleared when the commit task ends, after which nothing may be acked.
    committing: AtomicBool,
    #[cfg(any(test, feature = "test-util"))]
    hooks: Hooks,
}

/// Clears [`Inner::committing`] however the commit task ends, a panic included.
struct Committing(Arc<Inner>);

impl Drop for Committing {
    fn drop(&mut self) {
        self.0.committing.store(false, Ordering::Release);
        // The loop's only return is the writer closing it at shutdown; anything else is a panic.
        if std::thread::panicking() {
            tracing::error!("the hudi commit task panicked; flushes are refused");
        } else {
            tracing::info!("the hudi commit task stopped");
        }
    }
}

pub struct StagedCommits {
    inner: Arc<Inner>,
    requests: mpsc::UnboundedSender<oneshot::Sender<Result<(), String>>>,
}

impl StagedCommits {
    /// Commits every transaction left open from its logged statuses, then begins one.
    pub async fn start(
        table: HudiTable,
        log: StatusLog,
        interval: Duration,
    ) -> Result<Self, SinkError> {
        let pending = table.pending().await?;
        for transaction in &pending {
            let statuses = log.load(transaction).await?;
            let files = statuses.len();
            table.recover(transaction, statuses).await?;
            log.clear(transaction).await?;
            tracing::info!(transaction, files, "committed a transaction left open");
        }
        table.clean_completed().await?;
        // A transaction committed before its statuses were cleared.
        for transaction in log.transactions().await? {
            if !pending.contains(&transaction) {
                log.clear(&transaction).await?;
            }
        }
        let first = table.begin().await?;
        let inner = Arc::new(Inner {
            table,
            log,
            open: std::sync::Mutex::new(Open::new(first)),
            unfinished: Default::default(),
            committing: AtomicBool::new(true),
            #[cfg(any(test, feature = "test-util"))]
            hooks: Hooks::default(),
        });
        let (requests, received) = mpsc::unbounded_channel();
        tokio::spawn(commit_loop(inner.clone(), received, interval));
        Ok(Self { inner, requests })
    }

    pub fn table(&self) -> &HudiTable {
        &self.inner.table
    }

    /// Starts writing a file into the open transaction. Counted under the lock that swaps the
    /// open transaction, so a commit cannot miss a file that took its instant.
    pub fn stage(&self) -> Result<Stage, SinkError> {
        if !self.inner.committing.load(Ordering::Acquire) {
            return Err(SinkError::Flush("hudi commit task stopped".into()));
        }
        let open = self.inner.open.lock().unwrap();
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
        status: HoodieWriteStat,
    ) -> Result<(), SinkError> {
        self.inner.log.record(&stage.open.id, key, &status).await?;
        stage.open.staged.lock().unwrap().push(status);
        if !self.inner.committing.load(Ordering::Acquire) {
            return Err(SinkError::Flush("hudi commit task stopped".into()));
        }
        Ok(())
    }

    /// Commits the open transaction once its files finish, so every acked file is committed.
    pub async fn commit_pending(&self) -> Result<(), SinkError> {
        let stopped = || SinkError::Flush("commit task stopped".into());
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
    pub fn hooks(&self) -> &Hooks {
        &self.inner.hooks
    }
}

impl Inner {
    async fn commit(&self, id: &str, statuses: Vec<HoodieWriteStat>) -> Result<(), SinkError> {
        self.table.commit(id, statuses).await?;
        if let Err(error) = self.log.clear(id).await {
            tracing::warn!(%error, transaction = id, "statuses of a committed transaction remain; the next start clears them");
        }
        Ok(())
    }

    /// Begins the next transaction, then commits the previous one once its files finish. An
    /// idle transaction stays open rather than committing empty.
    async fn seal(&self) -> Result<(), SinkError> {
        let mut unfinished = self.unfinished.lock().await;
        while let Some((id, statuses)) = unfinished.first().cloned() {
            self.commit(&id, statuses).await?;
            unfinished.remove(0);
        }
        let busy = {
            let open = self.open.lock().unwrap();
            open.writing.load(Ordering::Acquire) > 0 || !open.staged.lock().unwrap().is_empty()
        };
        if !busy {
            return Ok(());
        }
        let next = Open::new(self.table.begin().await?);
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
        if let Err(error) = self.commit(&sealed.id, statuses.clone()).await {
            unfinished.push((sealed.id.clone(), statuses));
            return Err(error);
        }
        Ok(())
    }
}

async fn commit_loop(
    inner: Arc<Inner>,
    mut requests: mpsc::UnboundedReceiver<oneshot::Sender<Result<(), String>>>,
    interval: Duration,
) {
    let _committing = Committing(inner.clone());
    loop {
        let mut waiting = Vec::new();
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            request = requests.recv() => match request {
                Some(done) => waiting.push(done),
                None => return,
            },
        }
        while let Ok(done) = requests.try_recv() {
            waiting.push(done);
        }
        let started = std::time::Instant::now();
        let outcome = inner.seal().await.map_err(|error| error.to_string());
        crate::common::telemetry::record_sink_stage("hudi_commit", started.elapsed().as_secs_f64());
        if let Err(error) = &outcome {
            tracing::error!(%error, "commit failed; the transaction stays open and is retried");
        }
        for done in waiting {
            let _ = done.send(outcome.clone());
        }
    }
}
