// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Apache Hudi table writer. Each flush is written by a hudi-rs staged `CreateHandle` into the
//! open instant and acked once its file and write status are durable; [`StagedCommits`] commits
//! the instant through hudi-rs on an interval and recovers instants left open.

use crate::common::config::{Compression, TableLocation};
use crate::common::error::SinkError;
use crate::common::schema::{SchemaVersion, VERSION_METADATA_KEY};
use crate::writer::hudi::arrow_bridge;
use crate::writer::hudi::staging::{
    hudi, HudiTable, Lease, Orphaned, StagedCommits, StatusLog, LEASE,
};
use crate::writer::object_storage::{parse_target_with, url_options};
use crate::writer::table_writer::{EncodeInput, EncodedFile, TableWriter};
use arrow::array::StringArray;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use futures::StreamExt;
use hudi_core::config::HudiConfigs;
use hudi_core::file_group::reader::FileGroupReader;
use hudi_core::table::builder::TableBuilder;
use hudi_core::table::{ReadOptions, Table};
use hudi_core::write::CreateHandle;
use object_store::{ObjectStore, ObjectStoreExt};
use std::sync::Arc;
use std::time::Duration;

type HudiBatch = arrow59::record_batch::RecordBatch;

pub const RECORD_KEY_FIELDS: [&str; 2] = ["trace_id", "span_id"];
pub const ORDERING_FIELD: &str = "written_at";

/// One worker flush for one day: the rows with their `_hoodie_record_key`, ready for a handle.
pub struct HudiBatches {
    partition: String,
    batches: Vec<HudiBatch>,
}

pub struct HudiWriter {
    schema: SchemaRef,
    /// The handles' data schema with `_hoodie_record_key` first.
    keyed: arrow59::datatypes::SchemaRef,
    base_uri: String,
    configs: HudiConfigs,
    /// One store for every write handle, so a flush builds no client of its own.
    store: Arc<dyn hudi_core::object_store::ObjectStore>,
    commits: StagedCommits,
    /// Stops a flush between its file and its status, as a crash there would.
    #[cfg(any(test, feature = "test-util"))]
    pub stop_before_record: std::sync::atomic::AtomicBool,
}

/// The table's store as each `object_store` version sees it.
pub struct Stores {
    pub hudi: Arc<dyn hudi_core::object_store::ObjectStore>,
    pub own: Arc<dyn ObjectStore>,
}

/// Refuses a table that stores this writer's maps as another type: hudi-rs commits both, and
/// then no reader can read the table.
async fn check_maps(table: &Table, schema: &arrow59::datatypes::Schema) -> Result<(), SinkError> {
    use arrow59::datatypes::DataType::Map;
    if table.get_timeline().completed_commits.is_empty() {
        return Ok(());
    }
    let stored = table.get_schema().await.map_err(hudi("schema"))?;
    for field in schema.fields() {
        let Ok(found) = stored.field_with_name(field.name()) else {
            continue;
        };
        if matches!(field.data_type(), Map(..)) != matches!(found.data_type(), Map(..)) {
            return Err(SinkError::Storage(format!(
                "hudi table: column {} is {} in the table, and this writer writes {}; it cannot \
                 write to this table",
                field.name(),
                found.data_type(),
                field.data_type()
            )));
        }
    }
    Ok(())
}

/// Trace columns, then the partition column.
pub fn table_schema(version: SchemaVersion) -> SchemaRef {
    let mut fields = crate::common::schema::arrow_schema(version)
        .fields()
        .to_vec();
    fields.push(Arc::new(Field::new(
        crate::writer::partition::COLUMN,
        DataType::Utf8,
        false,
    )));
    Arc::new(Schema::new(fields))
}

fn codec(compression: Compression) -> &'static str {
    match compression {
        Compression::Zstd(_) => "zstd",
        Compression::Lz4 => "lz4",
        Compression::None => "uncompressed",
    }
}

/// hudi-rs adds environment options under full names (`aws_region`); ours must use them to win.
fn full_option_name(scheme: &str, key: &str) -> String {
    use object_store::{aws::AmazonS3ConfigKey, azure::AzureConfigKey, gcp::GoogleConfigKey};
    let key = key.to_ascii_lowercase();
    let full = match scheme {
        "s3" | "s3a" => key
            .parse()
            .ok()
            .map(|k: AmazonS3ConfigKey| k.as_ref().to_string()),
        "gs" => key
            .parse()
            .ok()
            .map(|k: GoogleConfigKey| k.as_ref().to_string()),
        "az" | "azure" | "abfss" => key
            .parse()
            .ok()
            .map(|k: AzureConfigKey| k.as_ref().to_string()),
        _ => None,
    };
    full.unwrap_or(key)
}

/// The file id for a copy of a data file: Hudi ids end in a sequence number.
fn copy_id(name: &str) -> Option<String> {
    let (id, number) = name.split('_').next()?.rsplit_once('-')?;
    Some(format!("{id}-{}", number.parse::<u32>().ok()? + 1))
}

impl HudiWriter {
    pub async fn open(
        location: &TableLocation,
        schema_version: SchemaVersion,
        compression: Compression,
        commit_interval: Duration,
    ) -> Result<Self, SinkError> {
        Self::open_leased(
            location,
            schema_version,
            compression,
            commit_interval,
            LEASE,
            None,
        )
        .await
    }

    /// [`Self::open`] with a shorter lease, through stores that inject faults.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn open_with(
        location: &TableLocation,
        compression: Compression,
        commit_interval: Duration,
        lease: Lease,
        stores: Option<Stores>,
    ) -> Result<Self, SinkError> {
        Self::open_leased(
            location,
            SchemaVersion::V1,
            compression,
            commit_interval,
            lease,
            stores,
        )
        .await
    }

    async fn open_leased(
        location: &TableLocation,
        schema_version: SchemaVersion,
        compression: Compression,
        commit_interval: Duration,
        lease: Lease,
        stores: Option<Stores>,
    ) -> Result<Self, SinkError> {
        let (table, storage_options) = Self::open_table(
            location,
            schema_version,
            compression,
            lease,
            stores.as_ref(),
        )
        .await?;
        let base_uri = location.path();
        let schema = table_schema(schema_version);
        let hudi_schema = arrow_bridge::to_hudi(RecordBatch::new_empty(schema.clone()))
            .map_err(SinkError::Storage)?
            .schema();
        check_maps(&table, &hudi_schema).await?;
        // With the environment's AWS_/GOOGLE_/AZURE_ settings, as hudi-rs resolves them.
        let hudi_storage = table.storage_options();
        let url = url::Url::parse(&base_uri)
            .map_err(|e| SinkError::Storage(format!("hudi table {base_uri}: url: {e}")))?;
        let (handle_store, _) = hudi_core::object_store::parse_url_opts(&url, &hudi_storage)
            .map_err(|e| SinkError::Storage(format!("hudi table {base_uri}: store: {e}")))?;
        let (store, root) = parse_target_with(&base_uri, storage_options.clone())?;
        let (handle_store, store) = match stores {
            Some(stores) => (stores.hudi, stores.own),
            None => (Arc::from(handle_store), store),
        };
        let log = StatusLog::new(store.clone(), root.clone().join(".hoodie"));
        let mut keyed = vec![Arc::new(arrow59::datatypes::Field::new(
            "_hoodie_record_key",
            arrow59::datatypes::DataType::Utf8,
            false,
        ))];
        keyed.extend(hudi_schema.fields().iter().cloned());
        let configs = HudiConfigs::new(table.hudi_options());
        let (commits, orphaned) = StagedCommits::start(
            HudiTable::new(table, hudi_schema),
            log,
            commit_interval,
            lease,
        )
        .await?;
        let writer = Self {
            schema,
            keyed: Arc::new(arrow59::datatypes::Schema::new(keyed)),
            base_uri,
            configs,
            store: handle_store,
            commits,
            #[cfg(any(test, feature = "test-util"))]
            stop_before_record: Default::default(),
        };
        for instant in orphaned {
            writer.restore(instant, store.as_ref(), &root).await?;
        }
        Ok(writer)
    }

    /// Commits acked rows that no commit names again, from the files they are in. Readers may
    /// count the old files too, so those go before the statuses that lead a restart to them.
    async fn restore(
        &self,
        instant: Orphaned,
        store: &dyn ObjectStore,
        root: &object_store::path::Path,
    ) -> Result<(), SinkError> {
        let Orphaned {
            transaction,
            statuses,
        } = instant;
        let mut restored = Vec::new();
        let mut files = 0;
        let mut deleted = 0;
        for status in &statuses {
            let stat = status.stat();
            let (Some(path), Some(partition)) = (&stat.path, &stat.partition_path) else {
                continue;
            };
            let object = path
                .split('/')
                .fold(root.clone(), |dir, part| dir.join(part));
            let failed = |e| SinkError::Storage(format!("hudi restore {path}: {e}"));
            // Named after the original, so a restart finds the copy if this restore is cut short:
            // by then it is committed, or deleted.
            let name = object.filename().unwrap_or_default().to_string();
            let copy = copy_id(&name)
                .ok_or_else(|| SinkError::Storage(format!("hudi restore {path}: its file id")))?;
            let listed = store
                .list_with_delimiter(Some(&root.clone().join(partition.as_str())))
                .await
                .map_err(failed)?;
            let mut names = listed.objects.iter().filter_map(|o| o.location.filename());
            let copied = names
                .clone()
                .any(|n| n.split('_').next() == Some(copy.as_str()));
            let exists = names.any(|n| n == name);
            files += 1;
            if !copied {
                if !exists {
                    deleted += 1;
                    continue;
                }
                let file = HudiBatches {
                    partition: partition.clone(),
                    batches: vec![self.read_file(path).await?],
                };
                self.write_file(file, copy).await?;
            }
            if exists {
                restored.push(object);
            }
        }
        self.commit_pending().await?;
        for object in &restored {
            if let Err(error) = store.delete(object).await {
                tracing::warn!(%error, %object, "a restored hudi file remains; its spans may be read twice");
            }
        }
        self.commits.clear(&transaction).await?;
        if deleted > 0 {
            tracing::error!(instant = %transaction, files = deleted, "another writer deleted files of acked spans, which are lost");
        }
        tracing::warn!(instant = %transaction, files = files - deleted, "another writer rolled back or completed an instant without all its acked spans; they are committed again");
        Ok(())
    }

    /// A data file's rows with the columns a write handle takes.
    async fn read_file(&self, path: &str) -> Result<HudiBatch, SinkError> {
        let encode = |error: &dyn std::fmt::Display| SinkError::Encode(error.to_string());
        let read = FileGroupReader::builder(&self.base_uri)
            .with_resolved_options(self.configs.as_options())
            .with_object_store(self.store.clone())
            .build()
            .map_err(hudi("file reader"))?
            .read_file_slice_from_paths(path, Vec::<String>::new(), &ReadOptions::new())
            .await
            .map_err(hudi("read"))?;
        let columns = self
            .keyed
            .fields()
            .iter()
            .map(|field| {
                let column = read
                    .column_by_name(field.name())
                    .ok_or_else(|| encode(&format!("{path} has no column {}", field.name())))?;
                arrow59::compute::cast(column, field.data_type()).map_err(|e| encode(&e))
            })
            .collect::<Result<Vec<_>, _>>()?;
        HudiBatch::try_new(self.keyed.clone(), columns).map_err(|e| encode(&e))
    }

    /// Opens the table at the location, creating it when it has no `hoodie.properties`.
    async fn open_table(
        location: &TableLocation,
        schema_version: SchemaVersion,
        compression: Compression,
        lease: Lease,
        stores: Option<&Stores>,
    ) -> Result<(Table, Vec<(String, String)>), SinkError> {
        let base_uri = location.path();
        let url = location.url();
        let failed = |step: &str, error: &dyn std::fmt::Display| {
            SinkError::Storage(format!("hudi table {base_uri}: {step}: {error}"))
        };
        let parsed = url::Url::parse(&url).map_err(|e| failed("url", &e))?;
        let storage_options: Vec<(String, String)> = url_options(&url, &parsed, Vec::new())?
            .into_iter()
            .map(|(key, value)| (full_option_name(parsed.scheme(), &key), value))
            .collect();
        let (store, root) = parse_target_with(&base_uri, storage_options.clone())?;
        let properties = root.clone().join(".hoodie").join("hoodie.properties");
        // Only a definite "not found" creates: any other error may hide an existing table.
        match store.head(&properties).await {
            Ok(_) => {}
            Err(object_store::Error::NotFound { .. }) => {
                // Hudi readers fail on a data file they did not name, such as another format's.
                if let Some(found) = store.list(Some(&root)).next().await {
                    let found = found.map_err(|e| failed("listing the table directory", &e))?;
                    return Err(SinkError::Storage(format!(
                        "hudi table {base_uri}: the directory has no .hoodie/hoodie.properties \
                         but holds {}; a Hudi table needs an empty directory",
                        found.location
                    )));
                }
                storage_options
                    .iter()
                    .fold(Table::create(&base_uri), |table, (key, value)| {
                        table.with_storage_option(key, value)
                    })
                    .with_table_name(&location.table)
                    .with_record_key_fields(RECORD_KEY_FIELDS)
                    .with_partition_fields([crate::writer::partition::COLUMN])
                    .with_ordering_fields([ORDERING_FIELD])
                    // hudi-rs MDT commit time grows with the commit count; without it, it is flat.
                    .with_metadata_table_enabled(false)
                    // Host-independent instants, with no repeated hour at a DST change.
                    .with_option("hoodie.table.timeline.timezone", "UTC")
                    .with_option(VERSION_METADATA_KEY, schema_version.as_str())
                    .create()
                    .await
                    .map_err(|e| failed("create", &e))?;
            }
            Err(e) => return Err(failed("checking for hoodie.properties", &e)),
        }
        let options = storage_options
            .clone()
            .into_iter()
            .chain(lease.options())
            .chain([(
                "hoodie.parquet.compression.codec".to_string(),
                codec(compression).to_string(),
            )]);
        let mut builder = TableBuilder::from_base_uri(&base_uri).with_options(options);
        if let Some(stores) = stores {
            builder = builder.with_object_store(stores.hudi.clone());
        }
        let table = builder.build().await.map_err(|e| failed("open", &e))?;
        let stored = table.hudi_options().remove(VERSION_METADATA_KEY);
        if stored.as_deref() != Some(schema_version.as_str()) {
            return Err(SinkError::Storage(format!(
                "hudi table {base_uri}: {VERSION_METADATA_KEY} is {stored:?} in hoodie.properties, \
                 and this writer writes {}",
                schema_version.as_str()
            )));
        }
        if table.is_metadata_table_enabled() {
            return Err(SinkError::Storage(format!(
                "hudi table {base_uri}: the metadata table is enabled, and this writer keeps an \
                 instant open at all times, which holds back metadata table compaction; run Java \
                 or Spark table services with hoodie.metadata.enable=false, or disable or delete \
                 the metadata table"
            )));
        }
        tracing::info!(table = %base_uri, "hudi table opened; it supports this one writer only");
        Ok((table, storage_options))
    }

    /// Commits the open instant once its files are written, committing every acked span.
    pub async fn commit_pending(&self) -> Result<(), SinkError> {
        self.commits.commit_pending().await
    }

    /// Commits everything acked and leaves no instant open. Later flushes are refused.
    pub async fn close(&self) -> Result<(), SinkError> {
        self.commits.close().await
    }

    /// Marker, data file, then the recovery record: the flush is acked only once both the file
    /// and its record are durable.
    async fn write_file(&self, file: HudiBatches, file_id: String) -> Result<(), SinkError> {
        let stage = self.commits.stage()?;
        let instant = stage.transaction().to_string();
        let mut handle = CreateHandle::builder(&self.base_uri)
            .with_resolved_options(self.configs.as_options())
            .with_object_store(self.store.clone())
            .with_data_schema(self.commits.table().schema.clone())
            .with_instant_time(&instant)
            .with_partition_path(&file.partition)
            .with_file_id(&file_id)
            .with_write_token("0-0-0")
            .with_task_partition_id(0)
            .build()
            .map_err(hudi("write handle"))?;
        handle.create_marker().await.map_err(hudi("marker"))?;
        for batch in &file.batches {
            handle.write(batch).await.map_err(hudi("write"))?;
        }
        let status = handle.close().await.map_err(hudi("close"))?;
        #[cfg(any(test, feature = "test-util"))]
        if self
            .stop_before_record
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(SinkError::Flush(
                "stopped before the status was recorded".into(),
            ));
        }
        self.commits.staged(stage, &file_id, status).await
    }

    /// The committed rows, read back through hudi-rs.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn read_all(&self) -> Result<Vec<RecordBatch>, SinkError> {
        let read = |e: hudi_core::error::CoreError| SinkError::Storage(format!("read: {e}"));
        Table::new(&self.base_uri)
            .await
            .map_err(read)?
            .read(&ReadOptions::new())
            .await
            .map_err(read)?
            .into_iter()
            .map(|batch| arrow_bridge::from_hudi(batch).map_err(SinkError::Storage))
            .collect()
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn staging(&self) -> &StagedCommits {
        &self.commits
    }

    /// The instant new files go to.
    #[cfg(any(test, feature = "test-util"))]
    pub fn open_instant(&self) -> String {
        self.commits.open_transaction()
    }
}

#[async_trait::async_trait]
impl TableWriter for HudiWriter {
    fn encode(&self, input: EncodeInput<'_>) -> Result<EncodedFile, SinkError> {
        let encode = |error: &dyn std::fmt::Display| SinkError::Encode(error.to_string());
        crate::writer::parquet::check_encode_fault().map_err(|e| encode(&e))?;
        crate::common::schema::validate_batches(input.batches, input.schema_version)
            .map_err(|e| encode(&e))?;
        let day = crate::writer::partition::value(input.day);
        let batches = input
            .batches
            .iter()
            .map(|batch| {
                let mut columns = batch.columns().to_vec();
                columns.push(Arc::new(StringArray::from(vec![
                    day.as_str();
                    batch.num_rows()
                ])));
                let batch =
                    RecordBatch::try_new(self.schema.clone(), columns).map_err(|e| encode(&e))?;
                let batch = arrow_bridge::to_hudi(batch).map_err(SinkError::Encode)?;
                let keys = hudi_core::keygen::record_key_column(&self.configs, &batch)
                    .map_err(|e| encode(&e))?;
                let mut columns = vec![Arc::new(keys) as arrow59::array::ArrayRef];
                columns.extend(batch.columns().iter().cloned());
                HudiBatch::try_new(self.keyed.clone(), columns).map_err(|e| encode(&e))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(EncodedFile::Hudi(HudiBatches {
            partition: crate::writer::partition::dir(input.day),
            batches,
        }))
    }

    async fn persist(&self, file: EncodedFile) -> Result<(), SinkError> {
        let EncodedFile::Hudi(file) = file else {
            return Err(SinkError::Storage(
                "file belongs to another table writer".into(),
            ));
        };
        let file_id = format!("{}-0", uuid::Uuid::new_v4());
        self.write_file(file, file_id).await
    }

    fn stopped(&self) -> Option<String> {
        self.commits.stopped()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::config::{TableFormat, TableType};

    const V1: SchemaVersion = SchemaVersion::V1;

    struct Removed(String);
    impl Drop for Removed {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn a_short_storage_option_takes_the_name_hudi_rs_reads_from_the_environment() {
        for (scheme, key, full) in [
            ("s3", "region", "aws_region"),
            ("s3a", "Endpoint", "aws_endpoint"),
            ("s3", "aws_region", "aws_region"),
            ("gs", "service_account", "google_service_account"),
            ("abfss", "account_name", "azure_storage_account_name"),
            ("s3", "not_an_option", "not_an_option"),
            ("file", "region", "region"),
        ] {
            assert_eq!(full_option_name(scheme, key), full, "{scheme} {key}");
        }
    }

    fn location(tag: &str) -> TableLocation {
        let root = std::env::temp_dir().join(format!(
            "spurdb-hudi-unit-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        TableLocation {
            storage_path: format!("file://{}", root.display()),
            options: None,
            database: "db".into(),
            table_type: TableType::TracesTable,
            table: "traces_table".into(),
            format: TableFormat::Hudi,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_record_key_names_each_field_and_marks_missing_values() {
        let location = location("keys");
        let _removed = Removed(crate::common::config::local_path(&location.storage_path).unwrap());
        let writer = HudiWriter::open(&location, V1, Compression::None, Duration::from_secs(60))
            .await
            .unwrap();
        let batch = RecordBatch::try_from_iter([
            (
                "trace_id",
                Arc::new(StringArray::from(vec![Some("t1"), None, Some("t3")])) as _,
            ),
            (
                "span_id",
                Arc::new(StringArray::from(vec![Some("s1"), Some("s2"), Some("")])) as _,
            ),
        ])
        .unwrap();
        let batch = arrow_bridge::to_hudi(batch).unwrap();
        let keys = hudi_core::keygen::record_key_column(&writer.configs, &batch).unwrap();
        let keys: Vec<_> = keys.iter().map(|key| key.unwrap()).collect();
        assert_eq!(
            keys,
            [
                "trace_id:t1,span_id:s1",
                "trace_id:__null__,span_id:s2",
                "trace_id:t3,span_id:__empty__"
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_file_of_another_table_writer_is_refused() {
        let location = location("other");
        let _removed = Removed(crate::common::config::local_path(&location.storage_path).unwrap());
        let writer = HudiWriter::open(&location, V1, Compression::None, Duration::from_secs(60))
            .await
            .unwrap();
        let other = EncodedFile::Parquet {
            path: "p".into(),
            bytes: vec![],
        };
        let error = writer.persist(other).await.unwrap_err();
        assert!(matches!(error, SinkError::Storage(_)), "{error}");
    }
}
