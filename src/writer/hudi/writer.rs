// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Apache Hudi table writer. Each flush is written by a hudi-rs staged `CreateHandle` into the
//! open instant and acked once its file and write status are durable; [`StagedCommits`] commits
//! the instant through [`HudiTransactions`] on an interval and recovers instants left open.

use crate::common::config::{Compression, TableLocation};
use crate::common::error::SinkError;
use crate::common::schema::{SchemaVersion, VERSION_METADATA_KEY};
use crate::writer::hudi::arrow_bridge;
use crate::writer::hudi::staging::{hudi, HudiTable, StagedCommits, StatusLog};
use crate::writer::hudi::transaction::HudiTransactions;
use crate::writer::object_storage::{parse_target_with, url_options};
use crate::writer::table_writer::{EncodeInput, EncodedFile, TableWriter};
use arrow::array::{Array, ArrayRef, AsArray, ListArray, StringArray, StructArray};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use futures::StreamExt;
use hudi_core::table::Table;
use hudi_core::write::CreateHandle;
use object_store::{ObjectStore, ObjectStoreExt};
use std::collections::HashMap;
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
    base_uri: String,
    options: HashMap<String, String>,
    /// One store for every write handle, so a flush builds no client of its own.
    store: Arc<dyn hudi_core::object_store::ObjectStore>,
    commits: StagedCommits,
    /// Stops a flush between its file and its status, as a crash there would.
    #[cfg(any(test, feature = "test-util"))]
    pub stop_before_record: std::sync::atomic::AtomicBool,
}

fn entry_fields() -> Fields {
    vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Utf8, true),
    ]
    .into()
}

fn entries_field() -> Arc<Field> {
    Arc::new(Field::new("item", DataType::Struct(entry_fields()), false))
}

/// hudi-rs rejects Arrow maps on write, so a map is stored as its entries, the same layout.
fn map_as_entries(column: &ArrayRef) -> Result<ArrayRef, arrow::error::ArrowError> {
    let map = column.as_map();
    let entries = StructArray::try_new(entry_fields(), map.entries().columns().to_vec(), None)?;
    let list = ListArray::try_new(
        entries_field(),
        map.offsets().clone(),
        Arc::new(entries),
        map.nulls().cloned(),
    )?;
    Ok(Arc::new(list))
}

/// Trace columns with maps as entry lists, then the partition column.
pub fn table_schema(version: SchemaVersion) -> SchemaRef {
    let mut fields: Vec<Arc<Field>> = crate::common::schema::arrow_schema(version)
        .fields()
        .iter()
        .map(|field| match field.data_type() {
            DataType::Map(..) => Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::List(entries_field())),
            ),
            _ => field.clone(),
        })
        .collect();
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

impl HudiWriter {
    pub async fn open(
        location: &TableLocation,
        schema_version: SchemaVersion,
        compression: Compression,
        commit_interval: Duration,
    ) -> Result<Self, SinkError> {
        let (table, storage_options) =
            Self::open_table(location, schema_version, compression).await?;
        let base_uri = location.path();
        let schema = table_schema(schema_version);
        let hudi_schema = arrow_bridge::to_hudi(RecordBatch::new_empty(schema.clone()))
            .map_err(SinkError::Storage)?
            .schema();
        // With the environment's AWS_/GOOGLE_/AZURE_ settings, as hudi-rs resolves them.
        let hudi_storage = table.storage_options();
        let url = url::Url::parse(&base_uri)
            .map_err(|e| SinkError::Storage(format!("hudi table {base_uri}: url: {e}")))?;
        let (handle_store, _) = hudi_core::object_store::parse_url_opts(&url, &hudi_storage)
            .map_err(|e| SinkError::Storage(format!("hudi table {base_uri}: store: {e}")))?;
        let transactions =
            HudiTransactions::new(&base_uri, hudi_storage).map_err(hudi("storage"))?;
        // SpurDB's checkpoint of acked files' statuses, inside .hoodie where readers ignore it.
        let (store, root) = parse_target_with(&base_uri, storage_options.clone())?;
        let log = StatusLog::new(store, root.join(".hoodie").join(".spurdb-staged"));
        let table_transactions = HudiTable {
            transactions,
            schema: hudi_schema,
        };
        let commits = StagedCommits::start(table_transactions, log, commit_interval).await?;
        Ok(Self {
            schema,
            base_uri,
            options: table.hudi_options(),
            store: Arc::from(handle_store),
            commits,
            #[cfg(any(test, feature = "test-util"))]
            stop_before_record: Default::default(),
        })
    }

    /// Opens the table at the location, creating it when it has no `hoodie.properties`.
    async fn open_table(
        location: &TableLocation,
        schema_version: SchemaVersion,
        compression: Compression,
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
        let options = storage_options.clone().into_iter().chain([(
            "hoodie.parquet.compression.codec".to_string(),
            codec(compression).to_string(),
        )]);
        let table = Table::new_with_options(&base_uri, options)
            .await
            .map_err(|e| failed("open", &e))?;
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
                "hudi table {base_uri}: the metadata table is enabled, and this writer does not \
                 update it, so readers that use it would miss the spans it commits; run Java or \
                 Spark table services with hoodie.metadata.enable=false, or disable or delete the \
                 metadata table"
            )));
        }
        tracing::info!(table = %base_uri, "hudi table opened; it supports this one writer only");
        Ok((table, storage_options))
    }

    /// Commits the open instant once its files are written, committing every acked span.
    pub async fn commit_pending(&self) -> Result<(), SinkError> {
        self.commits.commit_pending().await
    }

    /// The committed rows, read back through hudi-rs.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn read_all(&self) -> Result<Vec<RecordBatch>, SinkError> {
        let read = |e: hudi_core::error::CoreError| SinkError::Storage(format!("read: {e}"));
        Table::new(&self.base_uri)
            .await
            .map_err(read)?
            .read(&hudi_core::table::ReadOptions::new())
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

/// `trace_id:<id>,span_id:<id>`, as hudi-rs's complex key generator renders the record key.
fn record_keys(batch: &RecordBatch) -> Result<StringArray, SinkError> {
    let encode = |error: &dyn std::fmt::Display| SinkError::Encode(error.to_string());
    let columns = RECORD_KEY_FIELDS
        .iter()
        .map(|name| {
            let column = batch
                .column_by_name(name)
                .ok_or_else(|| encode(&format!("missing record key column {name}")))?;
            arrow::compute::cast(column, &DataType::Utf8).map_err(|e| encode(&e))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let columns: Vec<&StringArray> = columns.iter().map(|c| c.as_string::<i32>()).collect();
    let rows = batch.num_rows();
    let bytes = columns.iter().map(|c| c.values().len()).sum::<usize>() + rows * 24;
    // Written in place: a format! and a join per row cost more than the rest of the key.
    let mut keys = arrow::array::StringBuilder::with_capacity(rows, bytes);
    for row in 0..rows {
        for (i, (name, values)) in RECORD_KEY_FIELDS.iter().zip(&columns).enumerate() {
            let value = match values.is_valid(row).then(|| values.value(row)) {
                None => "__null__",
                Some("") => "__empty__",
                Some(value) => value,
            };
            for piece in [if i > 0 { "," } else { "" }, name, ":", value] {
                std::fmt::Write::write_str(&mut keys, piece).map_err(|e| encode(&e))?;
            }
        }
        keys.append_value("");
    }
    Ok(keys.finish())
}

#[async_trait::async_trait]
impl TableWriter for HudiWriter {
    fn encode(&self, input: EncodeInput<'_>) -> Result<EncodedFile, SinkError> {
        let encode = |error: &dyn std::fmt::Display| SinkError::Encode(error.to_string());
        crate::writer::parquet::check_encode_fault().map_err(|e| encode(&e))?;
        crate::common::schema::validate_batches(input.batches, input.schema_version)
            .map_err(|e| encode(&e))?;
        let day = crate::writer::partition::value(input.day);
        let mut fields = vec![Arc::new(Field::new(
            "_hoodie_record_key",
            DataType::Utf8,
            false,
        ))];
        fields.extend(self.schema.fields().iter().cloned());
        let keyed = Arc::new(Schema::new(fields));
        let batches = input
            .batches
            .iter()
            .map(|batch| {
                let mut columns = vec![Arc::new(record_keys(batch)?) as ArrayRef];
                for column in batch.columns() {
                    columns.push(match column.data_type() {
                        DataType::Map(..) => map_as_entries(column).map_err(|e| encode(&e))?,
                        _ => column.clone(),
                    });
                }
                columns.push(Arc::new(StringArray::from(vec![
                    day.as_str();
                    batch.num_rows()
                ])));
                let batch = RecordBatch::try_new(keyed.clone(), columns).map_err(|e| encode(&e))?;
                arrow_bridge::to_hudi(batch).map_err(SinkError::Encode)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(EncodedFile::Hudi(HudiBatches {
            partition: crate::writer::partition::dir(input.day),
            batches,
        }))
    }

    /// Marker, partition metafile, data file, then the recovery record: the flush is acked only
    /// once both the file and its record are durable.
    async fn persist(&self, file: EncodedFile) -> Result<(), SinkError> {
        let EncodedFile::Hudi(file) = file else {
            return Err(SinkError::Storage(
                "file belongs to another table writer".into(),
            ));
        };
        let stage = self.commits.stage()?;
        let instant = stage.transaction().to_string();
        let file_id = format!("{}-0", uuid::Uuid::new_v4());
        let mut handle = CreateHandle::builder(&self.base_uri)
            .with_resolved_options(self.options.clone())
            .with_object_store(self.store.clone())
            .with_data_schema(self.commits.table().schema.clone())
            .with_instant_time(&instant)
            .with_partition_path(&file.partition)
            .with_file_id(&file_id)
            .with_write_token("0-0-0")
            .with_task_partition_id(0)
            .build()
            .map_err(hudi("write handle"))?;
        let transactions = &self.commits.table().transactions;
        transactions
            .create_marker(&instant, handle.path())
            .await
            .map_err(hudi("marker"))?;
        transactions
            .ensure_partition_metadata(&file.partition, &instant)
            .await
            .map_err(hudi("partition metadata"))?;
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
        self.commits
            .staged(stage, &file_id, status.stat().clone())
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::config::{TableFormat, TableType};
    use crate::writer::arrow_batch::ColumnWriter;
    use crate::writer::otlp::Span;
    use crate::writer::sink::RowOut;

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

    fn batch(span_id: &str) -> RecordBatch {
        let span = Span {
            trace_id: "trace".into(),
            span_id: span_id.into(),
            name: "call".into(),
            start_time_unix_nano: 1_770_757_802_596_000_000,
            ..Default::default()
        };
        let mut columns = ColumnWriter::new(V1);
        assert!(columns.claim_key_parts(&span.trace_id, &span.span_id, 1000));
        crate::writer::convert::convert_into(&span, 1000, &mut columns);
        columns.set_i64(crate::common::schema::col::EVENT_BYTES, 64);
        columns.end_row();
        columns.finish().unwrap().unwrap().batch
    }

    /// The trace columns as hudi-rs `Table::append` takes them: no record key column.
    fn data_batch(span_id: &str) -> HudiBatch {
        let batch = batch(span_id);
        let mut columns: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .map(|column| match column.data_type() {
                DataType::Map(..) => map_as_entries(column).unwrap(),
                _ => column.clone(),
            })
            .collect();
        columns.push(Arc::new(StringArray::from(vec![
            "2026-02-10";
            batch.num_rows()
        ])));
        arrow_bridge::to_hudi(RecordBatch::try_new(table_schema(V1), columns).unwrap()).unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_commit_schema_is_the_one_hudi_rs_records_for_the_same_rows() {
        let location = location("schema");
        let root = crate::common::config::local_path(&location.storage_path).unwrap();
        let _removed = Removed(root.clone());
        let (mut table, _) = HudiWriter::open_table(&location, V1, Compression::Zstd(None))
            .await
            .unwrap();
        table.append([data_batch("a")]).await.unwrap();
        let timeline = std::path::Path::new(&root).join("db/traces/traces_table/.hoodie/timeline");
        let commit = std::fs::read_dir(timeline)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "commit"))
            .unwrap();
        let metadata = hudi_core::metadata::commit::HoodieCommitMetadata::from_avro_bytes(
            &std::fs::read(commit).unwrap(),
        )
        .unwrap();
        let recorded = &metadata.extra_metadata.unwrap()["schema"];
        let schema = arrow_bridge::to_hudi(RecordBatch::new_empty(table_schema(V1)))
            .unwrap()
            .schema();
        let ours = crate::writer::hudi::transaction::avro_schema_json(&schema).unwrap();
        assert_eq!(recorded, &ours);
    }

    #[test]
    fn a_record_key_names_each_field_and_marks_missing_values() {
        let batch = RecordBatch::try_from_iter([
            (
                "trace_id",
                Arc::new(StringArray::from(vec![Some("t1"), None, Some("t3")])) as ArrayRef,
            ),
            (
                "span_id",
                Arc::new(StringArray::from(vec![Some("s1"), Some("s2"), Some("")])) as ArrayRef,
            ),
        ])
        .unwrap();
        let keys = record_keys(&batch).unwrap();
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
