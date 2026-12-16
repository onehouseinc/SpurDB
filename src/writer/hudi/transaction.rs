// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! A Hudi write transaction for files staged by hudi-rs write handles: begin (fence) an
//! instant, create markers, commit a set of write statuses, reconciling the markers against
//! them, and recover instants left pending. Only hudi-core and arrow types cross this API so it
//! can move into hudi-rs. Byte formats follow hudi-rs `write/mod.rs`, `write/append.rs` and
//! `write/markers.rs` at the pinned revision.

use arrow59::datatypes::{DataType, Field, Schema, TimeUnit};
use futures::StreamExt;
use hudi_core::config::HudiConfigs;
use hudi_core::error::{CoreError, Result};
use hudi_core::metadata::commit::{HoodieCommitMetadata, HoodieWriteStat};
use hudi_core::storage::error::StorageError;
use hudi_core::storage::Storage;
use hudi_core::write::{InProcessLockProvider, LockProvider};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// Concurrent deletes per instant: an instant holds a marker per file.
const DELETES_IN_FLIGHT: usize = 32;

const TIMELINE: &str = ".hoodie/timeline";
const MARKERS: &str = ".hoodie/.temp";
const MARKER_EXTENSION: &str = ".marker.";
const PARTITION_METADATA: &str = ".hoodie_partition_metadata";
const OPERATION: &str = "INSERT";

/// Copy-on-write insert transactions on one table, for a single writer process.
pub struct HudiTransactions {
    storage: Arc<Storage>,
    lock: InProcessLockProvider,
    last_millis: tokio::sync::Mutex<i64>,
    partitions: std::sync::Mutex<HashSet<String>>,
    /// Ends a commit at a step with an error, as a crash there would.
    #[cfg(any(test, feature = "test-util"))]
    pub stop_at: std::sync::atomic::AtomicU8,
}

/// Commit steps a test can end at.
pub const STOP_BEFORE_COMPLETION: u8 = 1;
pub const STOP_BEFORE_CLEANUP: u8 = 2;

/// `(instant, completion)` for a completed commit `T_C.commit`, `(instant, None)` for its
/// `T.commit.requested` or `T.inflight`, and `None` for every other action's files.
fn commit_file(name: &str) -> Option<(&str, Option<&str>)> {
    let is_instant = |time: &str| time.len() == 17 && time.bytes().all(|b| b.is_ascii_digit());
    if let Some(rest) = name.strip_suffix(".commit") {
        let (instant, completion) = rest.split_once('_')?;
        return (is_instant(instant) && is_instant(completion))
            .then_some((instant, Some(completion)));
    }
    let instant = name
        .strip_suffix(".commit.requested")
        .or_else(|| name.strip_suffix(".inflight"))?;
    is_instant(instant).then_some((instant, None))
}

fn millis_of(instant: &str) -> Option<i64> {
    let time = chrono::NaiveDateTime::parse_from_str(instant.get(..17)?, "%Y%m%d%H%M%S%3f").ok()?;
    Some(time.and_utc().timestamp_millis())
}

impl HudiTransactions {
    /// `storage_options` as hudi-rs `Table` takes them, for a table on timeline layout 2 with
    /// UTC instants.
    pub fn new(base_uri: &str, storage_options: HashMap<String, String>) -> Result<Self> {
        let configs = HudiConfigs::new([("hoodie.base.path", base_uri)]);
        Ok(Self {
            storage: Storage::new(Arc::new(storage_options), Arc::new(configs))?,
            lock: InProcessLockProvider::new(base_uri),
            last_millis: tokio::sync::Mutex::new(0),
            partitions: Default::default(),
            #[cfg(any(test, feature = "test-util"))]
            stop_at: Default::default(),
        })
    }

    /// Strictly increasing UTC instants, waiting out a 1 ms clock skew like hudi-rs
    /// `generate_instant_time`.
    async fn mint(&self) -> String {
        let mut last = self.last_millis.lock().await;
        loop {
            let now = chrono::Utc::now();
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            if now.timestamp_millis() > *last {
                *last = now.timestamp_millis();
                return now.format("%Y%m%d%H%M%S%3f").to_string();
            }
        }
    }

    /// Mints an instant and fences it: requested, then inflight, each create-if-absent, so a
    /// second writer minting the same instant fails instead of sharing it.
    pub async fn begin(&self) -> Result<String> {
        let _locked = self.lock.lock().await?;
        let instant = self.mint().await;
        self.storage
            .put_file_if_absent(
                &format!("{TIMELINE}/{instant}.commit.requested"),
                Vec::<u8>::new(),
            )
            .await?;
        let inflight = commit_metadata(HashMap::new(), HashMap::new()).to_avro_bytes()?;
        self.storage
            .put_file_if_absent(&format!("{TIMELINE}/{instant}.inflight"), inflight)
            .await?;
        Ok(instant)
    }

    /// The direct marker for a data file the instant is about to write, by its table-relative
    /// path; created before the file.
    pub async fn create_marker(&self, instant: &str, data_path: &str) -> Result<()> {
        let marker = format!("{MARKERS}/{instant}/{data_path}{MARKER_EXTENSION}CREATE");
        Ok(self.storage.put_file(&marker, Vec::<u8>::new()).await?)
    }

    /// `.hoodie_partition_metadata` in Java's `Properties` format, written once per partition.
    pub async fn ensure_partition_metadata(&self, partition: &str, instant: &str) -> Result<()> {
        if partition.is_empty() || self.partitions.lock().unwrap().contains(partition) {
            return Ok(());
        }
        let path = format!("{partition}/{PARTITION_METADATA}");
        if !self.storage.exists(&path).await? {
            let depth = partition.matches('/').count() + 1;
            let body =
                format!("#partition metadata\ncommitTime={instant}\npartitionDepth={depth}\n");
            self.storage.put_file(&path, body.into_bytes()).await?;
        }
        self.partitions
            .lock()
            .unwrap()
            .insert(partition.to_string());
        Ok(())
    }

    /// Completes `instant` with exactly `statuses`: marked files outside them are deleted first,
    /// the completed commit is stored under the lock, then the markers are removed. Completing
    /// an instant that is already completed succeeds without writing it again.
    pub async fn commit(
        &self,
        instant: &str,
        statuses: &[HoodieWriteStat],
        schema: &Schema,
    ) -> Result<()> {
        let (marked, markers) = self.markers(instant).await?;
        if !self.is_completed(instant).await? {
            let committed: HashSet<&str> =
                statuses.iter().filter_map(|s| s.path.as_deref()).collect();
            let uncommitted: Vec<String> = marked
                .into_iter()
                .filter(|file| !committed.contains(file.as_str()))
                .collect();
            self.delete_all(uncommitted)
                .await
                .into_iter()
                .collect::<Result<Vec<()>>>()?;
            let mut by_partition: HashMap<String, Vec<HoodieWriteStat>> = HashMap::new();
            for status in statuses {
                let partition = status.partition_path.clone().unwrap_or_default();
                by_partition
                    .entry(partition)
                    .or_default()
                    .push(status.clone());
            }
            let extra = HashMap::from([("schema".to_string(), avro_schema_json(schema)?)]);
            let bytes = commit_metadata(by_partition, extra).to_avro_bytes()?;
            self.stop(STOP_BEFORE_COMPLETION)?;
            let _locked = self.lock.lock().await?;
            let completion = self.mint().await;
            let path = format!("{TIMELINE}/{instant}_{completion}.commit");
            match self.storage.put_file_if_absent(&path, bytes).await {
                Ok(()) => {}
                Err(_) if self.is_completed(instant).await? => {}
                Err(error) => return Err(error.into()),
            }
        }
        self.stop(STOP_BEFORE_CLEANUP)?;
        if let Some(Err(error)) = self
            .delete_all(markers)
            .await
            .into_iter()
            .find(Result::is_err)
        {
            tracing::warn!(%error, instant, "leaving a completed instant's markers");
        }
        Ok(())
    }

    #[cfg(any(test, feature = "test-util"))]
    fn stop(&self, step: u8) -> Result<()> {
        if self.stop_at.load(std::sync::atomic::Ordering::Acquire) == step {
            return Err(CoreError::Write(format!("stopped at commit step {step}")));
        }
        Ok(())
    }

    #[cfg(not(any(test, feature = "test-util")))]
    fn stop(&self, _step: u8) -> Result<()> {
        Ok(())
    }

    /// Removes the markers of instants that completed before their markers were deleted.
    pub async fn clean_completed_markers(&self) -> Result<()> {
        let completed = self.completed_instants().await?;
        let instants = match self.storage.list_dirs(Some(MARKERS)).await {
            Ok(instants) => instants,
            Err(error) if is_not_found(&error) => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        for instant in instants
            .iter()
            .filter(|instant| completed.contains(*instant))
        {
            let (_, markers) = self.markers(instant).await?;
            self.delete_all(markers)
                .await
                .into_iter()
                .collect::<Result<Vec<()>>>()?;
        }
        Ok(())
    }

    /// Commit instants begun and never completed, oldest first. A process that staged files in
    /// one completes it with [`Self::recover_pending`]; nothing here rolls back.
    pub async fn pending_instants(&self) -> Result<Vec<String>> {
        let mut started = BTreeSet::new();
        let mut completed = BTreeSet::new();
        let mut newest = 0;
        for file in self.storage.list_files(Some(TIMELINE)).await? {
            let name = file.name;
            newest = newest.max(name.get(..17).and_then(millis_of).unwrap_or(0));
            match commit_file(&name) {
                Some((instant, Some(completion))) => {
                    newest = newest.max(millis_of(completion).unwrap_or(0));
                    completed.insert(instant.to_string());
                }
                Some((instant, None)) => {
                    started.insert(instant.to_string());
                }
                None => {}
            }
        }
        let mut last = self.last_millis.lock().await;
        *last = (*last).max(newest);
        Ok(started.difference(&completed).cloned().collect())
    }

    /// Completes a pending instant with the statuses its writer checkpointed; marked files
    /// outside them, which were never acked, are deleted.
    pub async fn recover_pending(
        &self,
        instant: &str,
        statuses: &[HoodieWriteStat],
        schema: &Schema,
    ) -> Result<()> {
        let (marked, _) = self.markers(instant).await?;
        let marked: HashSet<String> = marked.into_iter().collect();
        let mut kept = Vec::with_capacity(statuses.len());
        for status in statuses {
            let path = status.path.as_deref().unwrap_or_default();
            if marked.contains(path) && self.storage.exists(path).await? {
                kept.push(status.clone());
            } else {
                tracing::warn!(
                    instant,
                    path,
                    "dropping a recorded status whose file is missing or unmarked"
                );
            }
        }
        self.commit(instant, &kept, schema).await
    }

    async fn delete_all(&self, paths: Vec<String>) -> Vec<Result<()>> {
        futures::stream::iter(paths)
            .map(|path| {
                let storage = self.storage.clone();
                async move { Ok(storage.delete_file(&path).await?) }
            })
            .buffer_unordered(DELETES_IN_FLIGHT)
            .collect()
            .await
    }

    async fn completed_instants(&self) -> Result<HashSet<String>> {
        Ok(self
            .storage
            .list_files(Some(TIMELINE))
            .await?
            .iter()
            .filter_map(|file| match commit_file(&file.name) {
                Some((instant, Some(_))) => Some(instant.to_string()),
                _ => None,
            })
            .collect())
    }

    async fn is_completed(&self, instant: &str) -> Result<bool> {
        Ok(self.completed_instants().await?.contains(instant))
    }

    /// Data files the instant marked, from direct markers or a hudi-rs `MARKERS0` file, and
    /// every marker file to remove once the instant completes.
    async fn markers(&self, instant: &str) -> Result<(Vec<String>, Vec<String>)> {
        let dir = format!("{MARKERS}/{instant}");
        let mut names = Vec::new();
        let mut pending = vec![String::new()];
        while let Some(sub) = pending.pop() {
            let path = if sub.is_empty() {
                dir.clone()
            } else {
                format!("{dir}/{sub}")
            };
            let join = |name: String| {
                if sub.is_empty() {
                    name
                } else {
                    format!("{sub}/{name}")
                }
            };
            match self.storage.list_files(Some(&path)).await {
                Ok(files) => names.extend(files.into_iter().map(|file| join(file.name))),
                Err(error) if is_not_found(&error) => {}
                Err(error) => return Err(error.into()),
            }
            match self.storage.list_dirs(Some(&path)).await {
                Ok(dirs) => pending.extend(dirs.into_iter().map(join)),
                Err(error) if is_not_found(&error) => {}
                Err(error) => return Err(error.into()),
            }
        }
        let mut marked = Vec::new();
        for name in &names {
            if name.starts_with("MARKERS") && name != "MARKERS.type" {
                let body = self.storage.get_file_data(&format!("{dir}/{name}")).await?;
                marked.extend(String::from_utf8_lossy(&body).lines().map(str::to_string));
            } else if name.contains(MARKER_EXTENSION) {
                marked.push(name.clone());
            }
        }
        let marked = marked
            .iter()
            .filter_map(|marker| {
                marker
                    .rfind(MARKER_EXTENSION)
                    .map(|at| marker[..at].to_string())
            })
            .collect();
        Ok((
            marked,
            names
                .into_iter()
                .map(|name| format!("{dir}/{name}"))
                .collect(),
        ))
    }
}

fn is_not_found(error: &StorageError) -> bool {
    matches!(
        error,
        StorageError::ObjectStoreError(hudi_core::object_store::Error::NotFound { .. })
    )
}

fn commit_metadata(
    partition_to_write_stats: HashMap<String, Vec<HoodieWriteStat>>,
    extra_metadata: HashMap<String, String>,
) -> HoodieCommitMetadata {
    HoodieCommitMetadata {
        version: Some(1),
        operation_type: Some(OPERATION.into()),
        partition_to_write_stats: Some(partition_to_write_stats),
        compacted: Some(false),
        extra_metadata: Some(extra_metadata),
        partition_to_replace_file_ids: None,
    }
}

/// The Avro schema hudi-rs records as `extraMetadata.schema` (`arrow_schema_to_avro_json` in
/// `write/append.rs`, crate-private); a test holds the two equal.
pub(crate) fn avro_schema_json(schema: &Schema) -> Result<String> {
    let fields = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| avro_field(field, &format!("hoodie_record_f{index}")))
        .collect::<Result<Vec<_>>>()?;
    Ok(format!(
        "{{\"type\":\"record\",\"name\":\"hoodie_record\",\"fields\":[{}]}}",
        fields.join(",")
    ))
}

fn nullable(field: &Field, avro: String) -> String {
    if field.is_nullable() {
        format!("[\"null\",{avro}]")
    } else {
        avro
    }
}

fn avro_field(field: &Field, path: &str) -> Result<String> {
    let avro = nullable(field, avro_type(field, path)?);
    Ok(format!(
        "{{\"name\":\"{}\",\"type\":{avro}}}",
        field.name().replace('"', "\\\"")
    ))
}

fn avro_type(field: &Field, path: &str) -> Result<String> {
    Ok(match field.data_type() {
        DataType::Boolean => "\"boolean\"".into(),
        DataType::Int8 | DataType::Int16 | DataType::Int32 => "\"int\"".into(),
        DataType::Int64 => "\"long\"".into(),
        DataType::Float32 => "\"float\"".into(),
        DataType::Float64 => "\"double\"".into(),
        DataType::Utf8 | DataType::LargeUtf8 => {
            "{\"type\":\"string\",\"avro.java.string\":\"String\"}".into()
        }
        DataType::Binary | DataType::LargeBinary => "\"bytes\"".into(),
        DataType::Date32 => "{\"type\":\"int\",\"logicalType\":\"date\"}".into(),
        DataType::Timestamp(unit @ (TimeUnit::Millisecond | TimeUnit::Microsecond), zone) => {
            let kind = if zone.is_none() {
                "local-timestamp"
            } else {
                "timestamp"
            };
            let unit = if *unit == TimeUnit::Millisecond {
                "millis"
            } else {
                "micros"
            };
            format!("{{\"type\":\"long\",\"logicalType\":\"{kind}-{unit}\"}}")
        }
        DataType::List(item) | DataType::LargeList(item) => {
            let avro = nullable(item, avro_type(item, &format!("{path}_item"))?);
            format!("{{\"type\":\"array\",\"items\":{avro}}}")
        }
        DataType::Struct(fields) => {
            let nested = fields
                .iter()
                .enumerate()
                .map(|(index, field)| avro_field(field, &format!("{path}f{index}")))
                .collect::<Result<Vec<_>>>()?;
            format!(
                "{{\"type\":\"record\",\"name\":\"{path}_record\",\"fields\":[{}]}}",
                nested.join(",")
            )
        }
        other => {
            return Err(CoreError::Unsupported(format!(
                "cannot map Arrow type {other:?} to Avro for commit metadata schema"
            )));
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow59::datatypes::Field;

    struct Removed(std::path::PathBuf);
    impl Drop for Removed {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn table(tag: &str) -> (Removed, HudiTransactions) {
        let root = std::env::temp_dir().join(format!(
            "spurdb-hudi-txn-{tag}-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let base = format!("file://{}", root.display());
        (
            Removed(root),
            HudiTransactions::new(&base, HashMap::new()).unwrap(),
        )
    }

    fn schema() -> Schema {
        Schema::new(vec![Field::new("id", DataType::Utf8, false)])
    }

    fn status(path: &str) -> HoodieWriteStat {
        HoodieWriteStat {
            file_id: Some(path.into()),
            path: Some(path.into()),
            partition_path: Some("p".into()),
            ..Default::default()
        }
    }

    fn completed(root: &std::path::Path, instant: &str) -> Vec<std::path::PathBuf> {
        std::fs::read_dir(root.join(TIMELINE))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                let name = path.file_name().unwrap().to_string_lossy();
                name.starts_with(&format!("{instant}_")) && name.ends_with(".commit")
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn committing_an_instant_twice_completes_it_once() {
        let (root, transactions) = table("twice");
        let instant = transactions.begin().await.unwrap();
        transactions.commit(&instant, &[], &schema()).await.unwrap();
        transactions.commit(&instant, &[], &schema()).await.unwrap();
        assert_eq!(completed(&root.0, &instant).len(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn recovery_commits_only_statuses_whose_files_exist_and_are_marked() {
        let (root, transactions) = table("missing");
        let instant = transactions.begin().await.unwrap();
        for path in ["p/stored.parquet", "p/missing.parquet"] {
            transactions.create_marker(&instant, path).await.unwrap();
        }
        std::fs::create_dir_all(root.0.join("p")).unwrap();
        for path in ["p/stored.parquet", "p/unmarked.parquet"] {
            std::fs::write(root.0.join(path), b"x").unwrap();
        }
        let statuses = [
            status("p/stored.parquet"),
            status("p/missing.parquet"),
            status("p/unmarked.parquet"),
        ];
        transactions
            .recover_pending(&instant, &statuses, &schema())
            .await
            .unwrap();
        let commit = std::fs::read(&completed(&root.0, &instant)[0]).unwrap();
        let metadata = HoodieCommitMetadata::from_avro_bytes(&commit).unwrap();
        let files: Vec<String> = metadata
            .partition_to_write_stats
            .unwrap()
            .into_values()
            .flatten()
            .filter_map(|stat| stat.path)
            .collect();
        assert_eq!(files, ["p/stored.parquet"]);
    }
}
