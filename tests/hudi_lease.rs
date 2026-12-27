// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! One writer per Hudi table: its crash recovery, and the refusal of a second one, on a paused
//! clock with the production lease. See `docs/hudi-recovery.md`.
//! Each writer opens the table through its own symlink: hudi-rs keys its in-process lock by path,
//! so writers here share no more than separate processes do.
#![cfg(all(feature = "hudi", unix))]

use spurdb::common::config::{Compression, TableFormat, TableLocation, TableType};
use spurdb::common::error::SinkError;
use spurdb::common::schema::SchemaVersion;
use spurdb::writer::hudi::staging::LEASE;
use spurdb::writer::hudi::writer::Stores;
use spurdb::writer::hudi::HudiWriter;
use spurdb::writer::otlp::Span;
use spurdb::writer::table_writer::{EncodeInput, TableWriter};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

/// What one writer's storage does. A frozen request waits, before or after it takes effect.
#[derive(Debug)]
struct Faults {
    frozen: watch::Sender<bool>,
    dead: AtomicBool,
    freeze_at_commit: AtomicBool,
    /// The process dies at the write or delete after this many.
    crash_after: AtomicI64,
    /// This `.commit` put fails, counting from 1.
    fail_commit: AtomicI64,
    /// Added to every last-modified time, as a host clock that is behind the store's sees it.
    skew_seconds: AtomicI64,
    /// Puts of paths that end with this fail.
    fail_put: Mutex<Option<String>>,
    /// Puts of paths that end with this are stored and then fail.
    lose_put_reply: Mutex<Option<String>>,
    /// Gets and heads of paths that end with this fail.
    fail_get: Mutex<Option<String>>,
    /// Real time that each delete of a write status takes.
    status_delete_ms: AtomicI64,
}

impl Faults {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            frozen: watch::channel(false).0,
            dead: AtomicBool::new(false),
            freeze_at_commit: AtomicBool::new(false),
            crash_after: AtomicI64::new(i64::MAX),
            fail_commit: AtomicI64::new(0),
            skew_seconds: AtomicI64::new(0),
            fail_put: Mutex::new(None),
            lose_put_reply: Mutex::new(None),
            fail_get: Mutex::new(None),
            status_delete_ms: AtomicI64::new(0),
        })
    }

    async fn pass(&self) {
        let _ = self.frozen.subscribe().wait_for(|frozen| !*frozen).await;
        if self.dead.load(SeqCst) {
            std::future::pending::<()>().await;
        }
    }

    /// Whether the put is to fail.
    async fn before_put(&self, path: &str) -> bool {
        self.before_change();
        if path.ends_with(".commit") && self.freeze_at_commit.swap(false, SeqCst) {
            self.frozen.send_replace(true);
        }
        self.pass().await;
        let fails = self.fail_put.lock().unwrap().clone();
        fails.is_some_and(|suffix| path.ends_with(&suffix))
            || path.ends_with(".commit") && self.fail_commit.fetch_sub(1, SeqCst) == 1
    }

    fn loses_reply(&self, path: &str) -> bool {
        let lost = self.lose_put_reply.lock().unwrap().clone();
        lost.is_some_and(|suffix| path.ends_with(&suffix))
    }

    fn fails_get(&self, path: &str) -> bool {
        let fails = self.fail_get.lock().unwrap().clone();
        fails.is_some_and(|suffix| path.ends_with(&suffix))
    }

    /// Puts and deletes so far, unless `crash_after` was set.
    fn changes(&self) -> i64 {
        i64::MAX - self.crash_after.load(SeqCst)
    }

    fn before_change(&self) {
        if self.crash_after.fetch_sub(1, SeqCst) <= 0 {
            self.kill();
        }
    }

    fn freeze(&self, frozen: bool) {
        self.frozen.send_replace(frozen);
    }

    /// The process is gone: no request of its takes effect or returns any more.
    fn kill(&self) {
        self.dead.store(true, SeqCst);
        self.freeze(false);
    }
}

macro_rules! faulty_store {
    ($module:ident, $($store:ident)::+) => {
        mod $module {
            use super::Faults;
            use futures::stream::{BoxStream, StreamExt};
            use std::sync::{atomic::Ordering::SeqCst, Arc};
            use $($store)::+ as os;
            use os::{path::Path, ObjectMeta, ObjectStore, Result};

            #[derive(Debug)]
            pub struct Store(pub os::local::LocalFileSystem, pub Arc<Faults>);

            impl std::fmt::Display for Store {
                fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    write!(f, "faulty")
                }
            }

            impl Store {
                fn skew(&self, meta: &mut ObjectMeta) {
                    meta.last_modified += std::time::Duration::from_secs(86_400);
                    meta.last_modified -= std::time::Duration::from_secs(
                        (86_400 - self.1.skew_seconds.load(SeqCst)) as u64,
                    );
                }
            }

            #[async_trait::async_trait]
            impl ObjectStore for Store {
                async fn put_opts(
                    &self,
                    at: &Path,
                    payload: os::PutPayload,
                    options: os::PutOptions,
                ) -> Result<os::PutResult> {
                    let failed = || os::Error::Generic {
                        store: "faulty",
                        source: "injected".into(),
                    };
                    if self.1.before_put(at.as_ref()).await {
                        return Err(failed());
                    }
                    let result = self.0.put_opts(at, payload, options).await;
                    self.1.pass().await;
                    if self.1.loses_reply(at.as_ref()) {
                        return Err(failed());
                    }
                    result
                }
                async fn put_multipart_opts(
                    &self,
                    at: &Path,
                    options: os::PutMultipartOptions,
                ) -> Result<Box<dyn os::MultipartUpload>> {
                    self.1.pass().await;
                    self.0.put_multipart_opts(at, options).await
                }
                async fn get_opts(
                    &self,
                    at: &Path,
                    options: os::GetOptions,
                ) -> Result<os::GetResult> {
                    self.1.pass().await;
                    if self.1.fails_get(at.as_ref()) {
                        return Err(os::Error::Generic {
                            store: "faulty",
                            source: "injected".into(),
                        });
                    }
                    let mut result = self.0.get_opts(at, options).await?;
                    self.skew(&mut result.meta);
                    Ok(result)
                }
                fn delete_stream(
                    &self,
                    paths: BoxStream<'static, Result<Path>>,
                ) -> BoxStream<'static, Result<Path>> {
                    let faults = self.1.clone();
                    let gated = paths.then(move |path| {
                        let faults = faults.clone();
                        async move {
                            faults.before_change();
                            faults.pass().await;
                            if matches!(&path, Ok(p) if p.as_ref().contains(".spurdb-staged")) {
                                let ms = faults.status_delete_ms.load(SeqCst);
                                std::thread::sleep(std::time::Duration::from_millis(ms as u64));
                            }
                            path
                        }
                    });
                    self.0.delete_stream(gated.boxed())
                }
                fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
                    let faults = self.1.clone();
                    let listed = self.0.list(prefix);
                    futures::stream::once(async move { faults.pass().await })
                        .flat_map(move |()| futures::stream::empty())
                        .chain(listed)
                        .boxed()
                }
                async fn list_with_delimiter(
                    &self,
                    prefix: Option<&Path>,
                ) -> Result<os::ListResult> {
                    self.1.pass().await;
                    self.0.list_with_delimiter(prefix).await
                }
                async fn copy_opts(
                    &self,
                    from: &Path,
                    to: &Path,
                    options: os::CopyOptions,
                ) -> Result<()> {
                    self.1.pass().await;
                    self.0.copy_opts(from, to, options).await
                }
            }
        }
    };
}
faulty_store!(hudi_store, hudi_core::object_store);
faulty_store!(own_store, object_store);

/// Runs one test at a time: hudi-rs mints instants under a process-wide lock, and a paused clock
/// jumps ahead while its runtime waits for another one's.
fn paused<T>(test: impl std::future::Future<Output = T>) -> T {
    static ONE: Mutex<()> = Mutex::new(());
    let _one = ONE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(test)
}

struct TestTable(PathBuf);

impl Drop for TestTable {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl TestTable {
    async fn new() -> Self {
        let dir = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("spurdb-lease-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(dir.join("table")).unwrap();
        let table = Self(dir);
        table
            .open(&Faults::new())
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        table
    }

    fn location(&self, name: &str) -> TableLocation {
        TableLocation {
            storage_path: format!("file://{}", self.0.join(name).display()),
            options: None,
            database: "default_db".into(),
            table_type: TableType::TracesTable,
            table: "traces_table".into(),
            format: TableFormat::Hudi,
        }
    }

    async fn open(&self, faults: &Arc<Faults>) -> Result<Arc<HudiWriter>, SinkError> {
        let link = uuid::Uuid::new_v4().to_string();
        std::os::unix::fs::symlink(self.0.join("table"), self.0.join(&link)).unwrap();
        let stores = Stores {
            hudi: Arc::new(hudi_store::Store(Default::default(), faults.clone())),
            own: Arc::new(own_store::Store(Default::default(), faults.clone())),
        };
        HudiWriter::open_with(
            &self.location(&link),
            Compression::Zstd(None),
            INTERVAL,
            LEASE,
            Some(stores),
        )
        .await
        .map(Arc::new)
    }

    async fn ids(&self, query: hudi_core::table::QueryType) -> Vec<String> {
        use arrow59::array::AsArray;
        use arrow59::datatypes::DataType::Utf8;
        let options = hudi_core::table::ReadOptions::new()
            .with_query_type(query)
            .with_start_timestamp("20000101000000000");
        let table = hudi_core::table::Table::new(&self.location("table").path())
            .await
            .unwrap();
        let mut ids = vec![];
        for batch in table.read(&options).await.unwrap() {
            let column = batch.column_by_name("span_id").unwrap();
            let column = arrow59::compute::cast(column, &Utf8).unwrap();
            ids.extend(column.as_string::<i32>().iter().flatten().map(String::from));
        }
        ids.sort();
        ids
    }

    /// The files each instant's completed commits name: one entry per commit file.
    fn commits(&self) -> BTreeMap<String, Vec<BTreeSet<String>>> {
        let location = self.location("table");
        let timeline = Path::new(&location.local_path().unwrap()).join(".hoodie/timeline");
        let mut commits: BTreeMap<String, Vec<_>> = BTreeMap::new();
        for entry in std::fs::read_dir(timeline).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            if !name.ends_with(".commit") {
                continue;
            }
            let bytes = std::fs::read(entry.path()).unwrap();
            let metadata =
                hudi_core::metadata::commit::HoodieCommitMetadata::from_avro_bytes(&bytes).unwrap();
            let named = metadata.iter_write_stats();
            let named = named.map(|(_, stat)| stat.path.clone().unwrap()).collect();
            let instant = name.split('_').next().unwrap().to_string();
            commits.entry(instant).or_default().push(named);
        }
        commits
    }

    /// Acked spans in an instant that was rolled back before their files were written.
    async fn orphan(&self, ids: &[&str]) {
        let faults = Faults::new();
        let writer = self.open(&faults).await.unwrap();
        let mut other = hudi_core::table::Table::new(&self.location("table").path())
            .await
            .unwrap();
        assert!(other.rollback(&writer.open_instant()).await.unwrap());
        for id in ids {
            write(&writer, id).await.unwrap();
        }
        faults.kill();
    }

    /// Begins an instant next to one of the writer's, by its files and heartbeat: hudi-rs refuses
    /// to.
    fn start_beside(&self, open: &str) -> String {
        let hoodie = Path::new(&self.location("table").local_path().unwrap()).join(".hoodie");
        let live = (open.parse::<u64>().unwrap() + 1).to_string();
        for state in ["commit.requested", "inflight"] {
            std::fs::copy(
                hoodie.join(format!("timeline/{open}.{state}")),
                hoodie.join(format!("timeline/{live}.{state}")),
            )
            .unwrap();
        }
        std::fs::write(hoodie.join(".heartbeat").join(&live), "").unwrap();
        live
    }

    /// Instants on the timeline that no completed file follows.
    fn unfinished(&self) -> Vec<String> {
        let hoodie = Path::new(&self.location("table").local_path().unwrap()).join(".hoodie");
        let names: Vec<_> = std::fs::read_dir(hoodie.join("timeline"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        let done = |instant: &str| names.iter().any(|n| n.starts_with(&format!("{instant}_")));
        let mut unfinished: Vec<_> = names
            .iter()
            .filter(|n| n.ends_with(".requested") || n.ends_with(".inflight"))
            .filter(|n| !done(n.split('.').next().unwrap()))
            .cloned()
            .collect();
        unfinished.sort();
        unfinished
    }

    async fn check_once(&self) {
        use hudi_core::table::QueryType::{Incremental, Snapshot};
        for query in [Snapshot, Incremental] {
            let label = format!("{query:?}");
            let stored = self.ids(query).await;
            let distinct: BTreeSet<_> = stored.iter().collect();
            assert_eq!(stored.len(), distinct.len(), "{label}: {stored:?}");
        }
    }

    /// Every acked span is in a snapshot and an incremental read, nothing unwritten is, and the
    /// commits of one instant name the same files.
    async fn check(&self, acked: &BTreeSet<String>, tried: &BTreeSet<String>) {
        use hudi_core::table::QueryType::{Incremental, Snapshot};
        for query in [Snapshot, Incremental] {
            let label = format!("{query:?}");
            let stored: BTreeSet<_> = self.ids(query).await.into_iter().collect();
            let lost: Vec<_> = acked.difference(&stored).collect();
            assert!(lost.is_empty(), "{label} read lost acked spans {lost:?}");
            assert!(stored.is_subset(tried), "{label}: {stored:?}");
        }
        for (instant, commits) in self.commits() {
            assert!(
                commits.iter().all(|named| *named == commits[0]),
                "{instant} was committed with different files: {commits:?}"
            );
        }
    }
}

async fn write(writer: &HudiWriter, id: &str) -> Result<(), SinkError> {
    let span = Span {
        trace_id: "trace".into(),
        span_id: id.into(),
        name: "call".into(),
        start_time_unix_nano: 1_770_757_802_596_000_000,
        end_time_unix_nano: 1_770_757_803_796_000_000,
        ..Default::default()
    };
    let record = spurdb::writer::convert::convert(&span, 1000).record;
    let batch = spurdb::writer::arrow_batch::build(&[record])?
        .remove(0)
        .batch;
    let (day, batches) = spurdb::writer::partition::split_by_day(&[batch])?.remove(0);
    let file = writer.encode(EncodeInput {
        name: id,
        day,
        batches: &batches,
        compression: parquet::basic::Compression::UNCOMPRESSED,
        schema_version: SchemaVersion::V1,
        trace_id_bloom_filter: false,
    })?;
    writer.persist(file).await
}

/// Commits what is open, then waits until the instant after it has begun ahead. None after an hour
/// of the paused clock, so a writer that begins none fails its test and does not hang it.
async fn try_commit_and_spare(writer: &HudiWriter) -> Option<String> {
    let spare = async {
        writer.commit_pending().await.unwrap();
        loop {
            if let Some(spare) = writer.staging().spare_transaction() {
                return spare;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let hour = Duration::from_secs(3600);
    tokio::time::timeout(hour, spare).await.ok()
}

async fn commit_and_spare(writer: &HudiWriter) -> String {
    let spare = try_commit_and_spare(writer).await;
    spare.expect("no spare instant began")
}

fn ids(ids: &[&str]) -> BTreeSet<String> {
    ids.iter().map(|id| id.to_string()).collect()
}

/// Tests commit on request only.
const INTERVAL: Duration = Duration::from_secs(86_400);
const EXPIRY: Duration = Duration::from_secs(30);
/// The start limit, one more poll, and the restart's own requests.
const BOUND: Duration = Duration::from_secs(43);

#[test]
fn a_start_after_a_crash_waits_for_the_expiry_and_commits_the_acked_span() {
    paused(async {
        for skew in [0, 3600, -3600] {
            let table = TestTable::new().await;
            let crashed = Faults::new();
            let writer = table.open(&crashed).await.unwrap();
            write(&writer, "a").await.unwrap();
            crashed.kill();
            let faults = Faults::new();
            faults.skew_seconds.store(skew, SeqCst);
            let started = Instant::now();
            let next = table.open(&faults).await.unwrap();
            let waited = started.elapsed();
            assert!(waited > EXPIRY && waited < BOUND, "skew {skew}: {waited:?}");
            write(&next, "b").await.unwrap();
            next.commit_pending().await.unwrap();
            table.check(&ids(&["a", "b"]), &ids(&["a", "b"])).await;
        }
    });
}

#[test]
fn a_start_beside_a_live_writer_is_refused_and_leaves_it_working() {
    paused(async {
        for skew in [0, 3600, -3600] {
            let table = TestTable::new().await;
            let live = table.open(&Faults::new()).await.unwrap();
            write(&live, "a").await.unwrap();
            let faults = Faults::new();
            faults.skew_seconds.store(skew, SeqCst);
            let started = Instant::now();
            let refused = table
                .open(&faults)
                .await
                .map(|_| ())
                .unwrap_err()
                .to_string();
            assert!(refused.contains("another writer is using"), "{refused}");
            assert!(started.elapsed() < BOUND, "{:?}", started.elapsed());
            write(&live, "b").await.unwrap();
            live.commit_pending().await.unwrap();
            table.check(&ids(&["a", "b"]), &ids(&["a", "b"])).await;
            assert_eq!(
                table.ids(hudi_core::table::QueryType::Snapshot).await,
                ["a", "b"]
            );
        }
    });
}

/// A writer whose storage stalls past the expiry loses the table: in a flush, or while it stores
/// its commit, where the commit lands beside the one that replaced it. It must stop as well when
/// the writer that took over is gone by then.
#[test]
fn a_writer_stalled_past_the_expiry_stops_and_no_acked_span_is_lost() {
    paused(async {
        for case in 0..8 {
            let (in_commit, next_closed, spare) = (case & 1 > 0, case & 2 > 0, case & 4 > 0);
            let table = TestTable::new().await;
            let faults = Faults::new();
            let stalled = table.open(&faults).await.unwrap();
            if spare {
                commit_and_spare(&stalled).await;
            }
            write(&stalled, "a").await.unwrap();
            let request = if in_commit {
                faults.freeze_at_commit.store(true, SeqCst);
                let stalled = stalled.clone();
                tokio::spawn(async move { stalled.commit_pending().await })
            } else {
                faults.freeze(true);
                let stalled = stalled.clone();
                tokio::spawn(async move { write(&stalled, "b").await })
            };
            let next = table.open(&Faults::new()).await.unwrap();
            write(&next, "c").await.unwrap();
            if next_closed {
                next.close().await.unwrap();
            }
            faults.freeze(false);
            let mut acked = ids(&["a", "c"]);
            if request.await.unwrap().is_ok() && !in_commit {
                acked.insert("b".into());
            }
            if in_commit {
                assert!(table.commits().values().any(|commits| commits.len() == 2));
            }
            if write(&stalled, "d").await.is_ok() {
                acked.insert("d".into());
            }
            let lost = stalled.commit_pending().await.unwrap_err().to_string();
            assert!(lost.contains("another writer"), "{lost}");
            let refused = write(&stalled, "e").await.unwrap_err().to_string();
            assert!(refused.contains("another writer"), "{refused}");
            assert!(stalled
                .stopped()
                .is_some_and(|cause| cause.contains("another writer")));
            assert_eq!(next.stopped().is_some(), next_closed);
            if !next_closed {
                next.close().await.unwrap();
            }
            table
                .open(&Faults::new())
                .await
                .unwrap()
                .close()
                .await
                .unwrap();
            table.check(&acked, &ids(&["a", "b", "c", "d"])).await;
            table.check_once().await;
        }
    });
}

#[test]
fn a_closed_writer_refuses_flushes_and_the_next_start_does_not_wait() {
    paused(async {
        let table = TestTable::new().await;
        let writer = table.open(&Faults::new()).await.unwrap();
        write(&writer, "a").await.unwrap();
        writer.close().await.unwrap();
        write(&writer, "b").await.unwrap_err();
        let started = Instant::now();
        let next = table.open(&Faults::new()).await.unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{:?}",
            started.elapsed()
        );
        next.close().await.unwrap();
        table.check(&ids(&["a"]), &ids(&["a"])).await;
    });
}

#[test]
fn a_recorded_file_that_a_failed_commit_deleted_does_not_keep_the_writer_from_starting() {
    paused(async {
        for acked in [vec!["a"], vec![]] {
            let table = TestTable::new().await;
            let faults = Faults::new();
            let writer = table.open(&faults).await.unwrap();
            for id in &acked {
                write(&writer, id).await.unwrap();
            }
            *faults.lose_put_reply.lock().unwrap() = Some(".json".into());
            write(&writer, "b").await.unwrap_err();
            *faults.lose_put_reply.lock().unwrap() = None;
            faults.fail_commit.store(1, SeqCst);
            writer.close().await.unwrap_err();
            faults.kill();
            let next = table.open(&Faults::new()).await.unwrap();
            let stored = table.ids(hudi_core::table::QueryType::Snapshot).await;
            assert_eq!(stored, acked);
            next.close().await.unwrap();
            assert_eq!(table.unfinished(), Vec::<String>::new());
        }
    });
}

#[test]
fn a_start_that_cannot_tell_whether_a_recorded_file_exists_fails_and_keeps_it() {
    paused(async {
        let table = TestTable::new().await;
        let faults = Faults::new();
        let writer = table.open(&faults).await.unwrap();
        write(&writer, "a").await.unwrap();
        faults.kill();
        let faults = Faults::new();
        *faults.fail_get.lock().unwrap() = Some(".parquet".into());
        let error = table.open(&faults).await.map(|_| ()).unwrap_err();
        assert!(error.to_string().contains("status log head"), "{error}");
        let next = table.open(&Faults::new()).await.unwrap();
        next.close().await.unwrap();
        table.check(&ids(&["a"]), &ids(&["a"])).await;
    });
}

#[test]
fn a_start_writes_nothing_for_instants_whose_statuses_are_deleted() {
    paused(async {
        let table = TestTable::new().await;
        let start = || async {
            let faults = Faults::new();
            let writer = table.open(&faults).await.unwrap();
            (faults.changes(), writer)
        };
        let (before, writer) = start().await;
        for id in ["a", "b", "c"] {
            write(&writer, id).await.unwrap();
            writer.commit_pending().await.unwrap();
        }
        writer.close().await.unwrap();
        let staged = Path::new(&table.location("table").local_path().unwrap())
            .join(".hoodie/.spurdb-staged");
        assert_eq!(std::fs::read_dir(staged).unwrap().count(), 3);
        let (after, writer) = start().await;
        assert_eq!(after, before);
        writer.close().await.unwrap();
    });
}

/// Runs `life` as a process that dies at its `n`-th write or delete, for every `n` until it lives.
/// `then` starts the next process and checks the table.
async fn crash_at_every_step<L, T>(
    life: impl Fn(Arc<TestTable>, Arc<Faults>) -> L,
    then: impl Fn(Arc<TestTable>) -> T,
    orphans: bool,
) where
    L: std::future::Future<Output = ()>,
    T: std::future::Future<Output = ()>,
{
    for step in 0.. {
        let table = Arc::new(TestTable::new().await);
        if orphans {
            table.orphan(&["a", "b"]).await;
        }
        let faults = Faults::new();
        faults.crash_after.store(step, SeqCst);
        let hour = Duration::from_secs(3600);
        let lived = tokio::time::timeout(hour, life(table.clone(), faults.clone())).await;
        then(table.clone()).await;
        assert_eq!(table.unfinished(), Vec::<String>::new(), "step {step}");
        if lived.is_ok() {
            assert!(step > 10, "only {step} steps");
            return;
        }
    }
}

#[test]
fn a_crash_at_any_write_loses_no_acked_span_and_leaves_no_instant_behind() {
    paused(async {
        let acked: Arc<Mutex<BTreeSet<String>>> = Default::default();
        crash_at_every_step(
            |table, faults| {
                let acked = acked.clone();
                acked.lock().unwrap().clear();
                async move {
                    let writer = table.open(&faults).await.unwrap();
                    for id in ["a", "b"] {
                        write(&writer, id).await.unwrap();
                        acked.lock().unwrap().insert(id.into());
                        writer.commit_pending().await.unwrap();
                    }
                    write(&writer, "c").await.unwrap();
                    acked.lock().unwrap().insert("c".into());
                    writer.close().await.unwrap();
                }
            },
            |table| {
                let acked = acked.clone();
                async move {
                    // A host clock behind the store's makes a leftover heartbeat look live.
                    let faults = Faults::new();
                    faults.skew_seconds.store(7200, SeqCst);
                    let next = table.open(&faults).await.unwrap();
                    next.close().await.unwrap();
                    let acked = acked.lock().unwrap().clone();
                    table.check(&acked, &ids(&["a", "b", "c"])).await;
                    table.check_once().await;
                }
            },
            false,
        )
        .await;
    });
}

#[test]
fn a_restore_that_crashes_at_any_write_stores_each_span_once() {
    paused(async {
        crash_at_every_step(
            |table, faults| async move {
                table.open(&faults).await.unwrap().close().await.unwrap();
            },
            |table| async move {
                let next = table.open(&Faults::new()).await.unwrap();
                next.close().await.unwrap();
                table.check(&ids(&["a", "b"]), &ids(&["a", "b"])).await;
                table.check_once().await;
            },
            true,
        )
        .await;
    });
}

#[test]
fn a_close_whose_commit_failed_can_be_repeated() {
    paused(async {
        let table = TestTable::new().await;
        let faults = Faults::new();
        let writer = table.open(&faults).await.unwrap();
        write(&writer, "a").await.unwrap();
        // Holds the first commit until "b" is in the next instant, which close itself commits.
        let held = writer.staging().stage().unwrap();
        let first = writer.open_instant();
        faults.fail_commit.store(2, SeqCst);
        let closing = tokio::spawn({
            let writer = writer.clone();
            async move { writer.close().await }
        });
        while writer.open_instant() == first {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        write(&writer, "b").await.unwrap();
        drop(held);
        let failed = closing.await.unwrap().unwrap_err().to_string();
        assert!(failed.contains("injected"), "{failed}");
        writer.close().await.unwrap();
        table.check(&ids(&["a", "b"]), &ids(&["a", "b"])).await;
        assert_eq!(table.unfinished(), Vec::<String>::new());
    });
}

/// As after a failed start whose heartbeat could not be deleted: this writer's own instant is
/// untouched, so it goes on once the other one is gone.
#[test]
fn a_live_instant_that_is_not_this_writers_delays_commits_and_does_not_stop_it() {
    paused(async {
        let table = TestTable::new().await;
        let writer = table.open(&Faults::new()).await.unwrap();
        let mut other = hudi_core::table::Table::new(&table.location("table").path())
            .await
            .unwrap();
        let live = table.start_beside(&writer.open_instant());
        write(&writer, "a").await.unwrap();
        writer.commit_pending().await.unwrap_err();
        assert_eq!(writer.stopped(), None);
        write(&writer, "b").await.unwrap();
        other.rollback(&live).await.unwrap();
        writer.commit_pending().await.unwrap();
        table.check(&ids(&["a", "b"]), &ids(&["a", "b"])).await;
    });
}

/// The spare began before the other instant went live, so one commit goes through with it; the
/// commit after that begins its instant itself and is refused, as without a spare.
#[test]
fn a_live_instant_begun_after_the_spare_delays_commits_one_commit_later() {
    paused(async {
        let table = TestTable::new().await;
        let writer = table.open(&Faults::new()).await.unwrap();
        let mut other = hudi_core::table::Table::new(&table.location("table").path())
            .await
            .unwrap();
        let spare = commit_and_spare(&writer).await;
        let live = table.start_beside(&spare);
        write(&writer, "a").await.unwrap();
        writer.commit_pending().await.unwrap();
        assert_eq!(writer.open_instant(), spare);
        for id in ["b", "c"] {
            write(&writer, id).await.unwrap();
            writer.commit_pending().await.unwrap_err();
        }
        assert_eq!(writer.stopped(), None);
        assert_eq!(writer.staging().spare_transaction(), None);
        table.check(&ids(&["a"]), &ids(&["a"])).await;
        other.rollback(&live).await.unwrap();
        commit_and_spare(&writer).await;
        table
            .check(&ids(&["a", "b", "c"]), &ids(&["a", "b", "c"]))
            .await;
        table.check_once().await;
    });
}

#[test]
fn a_close_leaves_no_spare_and_the_next_start_does_not_wait() {
    paused(async {
        let table = TestTable::new().await;
        let writer = table.open(&Faults::new()).await.unwrap();
        write(&writer, "a").await.unwrap();
        commit_and_spare(&writer).await;
        writer.close().await.unwrap();
        assert_eq!(table.unfinished(), Vec::<String>::new());
        // The commit loop still runs, and must begin nothing.
        writer.commit_pending().await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(table.unfinished(), Vec::<String>::new());
        let started = Instant::now();
        let next = table.open(&Faults::new()).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
        next.close().await.unwrap();
        table.check(&ids(&["a"]), &ids(&["a"])).await;
    });
}

#[test]
fn a_crash_with_a_spare_open_loses_no_acked_span_and_waits_no_longer() {
    paused(async {
        let table = TestTable::new().await;
        let faults = Faults::new();
        let writer = table.open(&faults).await.unwrap();
        write(&writer, "a").await.unwrap();
        let spare = commit_and_spare(&writer).await;
        write(&writer, "b").await.unwrap();
        faults.kill();
        let pending = [writer.open_instant(), spare];
        let left = table.unfinished();
        for instant in &pending {
            assert!(left.contains(&format!("{instant}.inflight")), "{left:?}");
        }
        let started = Instant::now();
        let next = table.open(&Faults::new()).await.unwrap();
        assert!(started.elapsed() < BOUND, "{:?}", started.elapsed());
        next.close().await.unwrap();
        assert_eq!(table.unfinished(), Vec::<String>::new());
        table.check(&ids(&["a", "b"]), &ids(&["a", "b"])).await;
        table.check_once().await;
    });
}

#[test]
fn a_spare_whose_heartbeat_expired_is_replaced_and_the_writer_goes_on() {
    paused(async {
        let table = TestTable::new().await;
        let faults = Faults::new();
        let writer = table.open(&faults).await.unwrap();
        let spare = commit_and_spare(&writer).await;
        *faults.fail_put.lock().unwrap() = Some(format!(".heartbeat/{spare}"));
        tokio::time::sleep(EXPIRY + 2 * LEASE.interval).await;
        write(&writer, "a").await.unwrap();
        commit_and_spare(&writer).await;
        assert_ne!(writer.open_instant(), spare);
        write(&writer, "b").await.unwrap();
        assert_eq!(writer.stopped(), None);
        writer.close().await.unwrap();
        assert_eq!(table.unfinished(), Vec::<String>::new());
        assert!(!table.commits().contains_key(&spare));
        table.check(&ids(&["a", "b"]), &ids(&["a", "b"])).await;
    });
}

/// Dies at each write of the commit that replaces an expired spare. Where that leaves a rollback
/// half done, the next writer still commits, archives and keeps every row.
#[test]
fn a_crash_while_an_expired_spare_is_rolled_back_holds_nothing_up() {
    paused(async {
        let mut half_done = 0;
        for step in 0.. {
            let table = TestTable::new().await;
            let faults = Faults::new();
            let writer = table.open(&faults).await.unwrap();
            let spare = commit_and_spare(&writer).await;
            *faults.fail_put.lock().unwrap() = Some(format!(".heartbeat/{spare}"));
            tokio::time::sleep(EXPIRY + 2 * LEASE.interval).await;
            write(&writer, "a").await.unwrap();
            faults.crash_after.store(step, SeqCst);
            if try_commit_and_spare(&writer).await.is_some() {
                assert!(half_done > 2, "only {half_done} of {step} crashes");
                return;
            }
            let left = table.unfinished();
            if !left.iter().any(|name| name.contains(".rollback.")) {
                continue;
            }
            half_done += 1;
            let next = table.open(&Faults::new()).await.unwrap();
            let mut acked = ids(&["a"]);
            // Archives down to 20 commits above 30.
            for commit in 0..34 {
                let id = format!("{commit}");
                write(&next, &id).await.unwrap();
                acked.insert(id);
                next.commit_pending().await.unwrap();
            }
            next.close().await.unwrap();
            let active = table.commits().len();
            assert!((20..=30).contains(&active), "step {step}: {active} commits");
            // The rollback itself may stay pending: a start finishes one only if its target is.
            let mut unfinished = table.unfinished();
            unfinished.retain(|name| !name.contains(".rollback."));
            assert_eq!(unfinished, Vec::<String>::new(), "step {step}: {left:?}");
            // Not an incremental read: hudi-rs refuses one that reaches archived commits.
            let stored = table.ids(hudi_core::table::QueryType::Snapshot).await;
            assert_eq!(stored, Vec::from_iter(acked), "step {step}: {left:?}");
        }
    });
}

#[test]
fn a_spare_that_cannot_begin_fails_no_commit_and_the_next_one_begins_its_own() {
    paused(async {
        let table = TestTable::new().await;
        let faults = Faults::new();
        let writer = table.open(&faults).await.unwrap();
        let spare = commit_and_spare(&writer).await;
        *faults.fail_put.lock().unwrap() = Some(".inflight".into());
        write(&writer, "a").await.unwrap();
        writer.commit_pending().await.unwrap();
        assert_eq!(writer.open_instant(), spare);
        // The commit has to begin an instant itself now, and cannot.
        write(&writer, "b").await.unwrap();
        writer.commit_pending().await.unwrap_err();
        assert_eq!(writer.staging().spare_transaction(), None);
        *faults.fail_put.lock().unwrap() = None;
        writer.commit_pending().await.unwrap();
        assert_ne!(writer.open_instant(), spare);
        writer.close().await.unwrap();
        assert_eq!(table.unfinished(), Vec::<String>::new());
        table.check(&ids(&["a", "b"]), &ids(&["a", "b"])).await;
        table.check_once().await;
    });
}

#[test]
fn a_writer_whose_commit_task_panicked_does_not_block_the_next_start() {
    paused(async {
        let table = TestTable::new().await;
        let writer = table.open(&Faults::new()).await.unwrap();
        write(&writer, "a").await.unwrap();
        let hooks = writer.staging().hooks();
        hooks.panic_in_seal.store(true, SeqCst);
        writer.commit_pending().await.unwrap_err();
        let next = table.open(&Faults::new()).await.unwrap();
        next.close().await.unwrap();
        table.check(&ids(&["a"]), &ids(&["a"])).await;
        assert!(writer.stopped().is_some());
    });
}

#[test]
fn the_wait_for_the_next_commit_runs_from_the_last_one_not_from_its_cleanup() {
    paused(async {
        let table = TestTable::new().await;
        let faults = Faults::new();
        faults.status_delete_ms.store(300, SeqCst);
        let writer = table.open(&faults).await.unwrap();
        let waits = &writer.staging().hooks().waits;
        write(&writer, "a").await.unwrap();
        writer.commit_pending().await.unwrap();
        // Nothing to commit, so the wait after it is a whole interval again.
        writer.commit_pending().await.unwrap();
        let waits = waits.lock().unwrap().clone();
        assert!(
            waits[0] <= INTERVAL - Duration::from_millis(300),
            "{waits:?}"
        );
        assert!(waits[0] > INTERVAL - Duration::from_secs(60), "{waits:?}");
        assert_eq!(waits[1], INTERVAL);
    });
}

/// SplitMix64.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % limit
    }
}

#[derive(Default)]
struct Totals {
    acked: usize,
    crashes: usize,
    closes: usize,
    refused: usize,
}

/// One writer writes, commits, stalls for less than the expiry, crashes with requests in flight,
/// closes and restarts at random times. A second instance started beside it is always refused.
async fn lifetimes(seed: u64) -> Totals {
    use hudi_core::table::QueryType::Snapshot;
    let mut random = Random(seed);
    let table = TestTable::new().await;
    let acked: Arc<Mutex<BTreeSet<String>>> = Default::default();
    let mut tried = BTreeSet::new();
    let mut totals = Totals::default();
    for life in 0..5 {
        let started = Instant::now();
        let faults = Faults::new();
        faults
            .skew_seconds
            .store([0, 7200, -7200][random.below(3) as usize], SeqCst);
        let writer = table.open(&faults).await.expect("a restart");
        assert!(started.elapsed() < BOUND, "{:?}", started.elapsed());
        let mut running = tokio::task::JoinSet::new();
        for step in 0..random.below(8) {
            let pause = [0, 50, 9_000, 70_000][random.below(4) as usize];
            tokio::time::sleep(Duration::from_millis(random.below(pause + 1))).await;
            let current = writer.clone();
            match random.below(12) {
                0..=5 => {
                    let id = format!("{life}-{step}");
                    tried.insert(id.clone());
                    let acked = acked.clone();
                    running.spawn(async move {
                        write(&current, &id).await.unwrap();
                        acked.lock().unwrap().insert(id);
                    });
                }
                6..=8 => {
                    running.spawn(async move { current.commit_pending().await.unwrap() });
                }
                9 => {
                    faults.freeze(true);
                    tokio::time::sleep(Duration::from_millis(random.below(15_000))).await;
                    faults.freeze(false);
                }
                _ => {
                    let second = table.open(&Faults::new()).await.map(|_| ()).unwrap_err();
                    let second = second.to_string();
                    assert!(second.contains("another writer is using"), "{second}");
                    totals.refused += 1;
                }
            }
        }
        if random.below(3) == 0 {
            while let Some(done) = running.join_next().await {
                done.unwrap();
            }
            writer.close().await.unwrap();
            totals.closes += 1;
        } else {
            // Ends the process at its commit, at one of its next writes, or between two.
            match random.below(3) {
                0 => faults.freeze_at_commit.store(true, SeqCst),
                1 => faults.crash_after.store(random.below(15) as i64, SeqCst),
                _ => {
                    tokio::time::sleep(Duration::from_millis(random.below(12))).await;
                    faults.freeze(true);
                }
            }
            let current = writer.clone();
            running.spawn(async move { current.commit_pending().await.unwrap() });
            tokio::time::sleep(Duration::from_millis(random.below(3_000))).await;
            while let Some(done) = running.try_join_next() {
                done.unwrap();
            }
            faults.kill();
            running.shutdown().await;
            totals.crashes += 1;
        }
    }
    let last = table.open(&Faults::new()).await.expect("the last restart");
    last.close().await.unwrap();
    let acked = acked.lock().unwrap().clone();
    table.check(&acked, &tried).await;
    let stored = table.ids(Snapshot).await;
    let distinct: BTreeSet<_> = stored.iter().collect();
    assert_eq!(stored.len(), distinct.len(), "stored twice: {stored:?}");
    for (instant, commits) in table.commits() {
        assert_eq!(commits.len(), 1, "{instant} was completed more than once");
    }
    totals.acked = acked.len();
    totals
}

/// `SPURDB_LEASE_SEEDS=from..to` runs other seeds; a failure names its seed.
#[test]
fn random_crashes_and_restarts_lose_no_acked_span() {
    let seeds = std::env::var("SPURDB_LEASE_SEEDS").unwrap_or("0..40".into());
    let (from, to) = seeds.split_once("..").unwrap();
    let mut totals = Totals::default();
    let mut failed = vec![];
    for seed in from.parse::<u64>().unwrap()..to.parse().unwrap() {
        match std::panic::catch_unwind(|| paused(lifetimes(seed))) {
            Ok(run) => {
                totals.acked += run.acked;
                totals.crashes += run.crashes;
                totals.closes += run.closes;
                totals.refused += run.refused;
            }
            Err(_) => failed.push(seed),
        }
    }
    println!(
        "seeds {seeds}: {} acked spans, {} crashes, {} closes, {} second instances refused",
        totals.acked, totals.crashes, totals.closes, totals.refused
    );
    assert!(failed.is_empty(), "failing seeds: {failed:?}");
    assert!(totals.acked > 0 && totals.refused > 0);
}
