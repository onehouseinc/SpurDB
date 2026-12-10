// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Apache Hudi table writer over hudi-rs. One task owns the table handle and commits every
//! queued flush as one instant; a flush resolves on the outcome of the commit that carried it.

use crate::common::config::{Compression, TableLocation};
use crate::common::error::SinkError;
use crate::common::schema::{SchemaVersion, VERSION_METADATA_KEY};
use crate::writer::hudi::arrow_bridge;
use crate::writer::object_storage::{parse_target_with, url_options};
use crate::writer::table_writer::{EncodeInput, EncodedFile, TableWriter};
use arrow::array::{Array, ArrayRef, AsArray, ListArray, StringArray, StructArray};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use futures::StreamExt;
use hudi_core::table::Table;
use object_store::{ObjectStore, ObjectStoreExt};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

type HudiBatch = arrow59::record_batch::RecordBatch;
type Outcome = Result<(), String>;

pub const RECORD_KEY_FIELDS: [&str; 2] = ["trace_id", "span_id"];
pub const ORDERING_FIELD: &str = "written_at";

/// One worker flush for one day, ready for a commit.
pub struct HudiBatches {
    batches: Vec<HudiBatch>,
}

struct Flush {
    batches: Vec<HudiBatch>,
    done: oneshot::Sender<Outcome>,
}

pub struct HudiWriter {
    schema: SchemaRef,
    // Unbounded: every queued flush still holds its workers' byte reservations.
    commits: mpsc::UnboundedSender<Flush>,
    #[cfg(any(test, feature = "test-util"))]
    base_uri: String,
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

/// The trace columns, maps as lists of `key`/`value` entries, then the partition column,
/// which Hudi stores in the data files.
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

/// hudi-rs adds the environment's storage options under their full names, so an option given
/// under a short name such as `region` takes the full name to replace the environment's.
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
    ) -> Result<Self, SinkError> {
        let table = Self::open_table(location, schema_version, compression).await?;
        let (commits, queue) = mpsc::unbounded_channel();
        tokio::spawn(commit_loop(table, queue));
        Ok(Self {
            schema: table_schema(schema_version),
            commits,
            #[cfg(any(test, feature = "test-util"))]
            base_uri: location.path(),
        })
    }

    /// Opens the table at the location, creating it when it has no `hoodie.properties`.
    async fn open_table(
        location: &TableLocation,
        schema_version: SchemaVersion,
        compression: Compression,
    ) -> Result<Table, SinkError> {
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
                    // With hudi-rs's metadata table a commit takes longer the more commits came
                    // before it; without one it stays flat, and readers list the day folders.
                    .with_metadata_table_enabled(false)
                    // Instants must not depend on the host's zone or repeat an hour at a DST change.
                    .with_option("hoodie.table.timeline.timezone", "UTC")
                    .with_option(VERSION_METADATA_KEY, schema_version.as_str())
                    .create()
                    .await
                    .map_err(|e| failed("create", &e))?;
            }
            Err(e) => return Err(failed("checking for hoodie.properties", &e)),
        }
        let options = storage_options.into_iter().chain([(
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
        tracing::info!(table = %base_uri, "hudi table opened; it supports this one writer only");
        Ok(table)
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
}

async fn commit_loop(mut table: Table, mut queue: mpsc::UnboundedReceiver<Flush>) {
    while let Some(first) = queue.recv().await {
        let mut flushes = vec![first];
        while let Ok(next) = queue.try_recv() {
            flushes.push(next);
        }
        let started = std::time::Instant::now();
        let mut batches = Vec::new();
        let mut waiting = Vec::with_capacity(flushes.len());
        for flush in flushes {
            batches.extend(flush.batches);
            waiting.push(flush.done);
        }
        let outcome = table
            .append(batches)
            .await
            .map(|_| ())
            .map_err(|error| error.to_string());
        crate::common::telemetry::record_sink_stage("hudi_commit", started.elapsed().as_secs_f64());
        if let Err(error) = &outcome {
            tracing::error!(%error, flushes = waiting.len(), "hudi commit failed");
        }
        for done in waiting {
            let _ = done.send(outcome.clone());
        }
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
                let mut columns = batch
                    .columns()
                    .iter()
                    .map(|column| match column.data_type() {
                        DataType::Map(..) => map_as_entries(column),
                        _ => Ok(column.clone()),
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| encode(&e))?;
                let days = StringArray::from(vec![day.as_str(); batch.num_rows()]);
                columns.push(Arc::new(days) as ArrayRef);
                let batch =
                    RecordBatch::try_new(self.schema.clone(), columns).map_err(|e| encode(&e))?;
                arrow_bridge::to_hudi(batch).map_err(SinkError::Encode)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(EncodedFile::Hudi(HudiBatches { batches }))
    }

    async fn persist(&self, file: EncodedFile) -> Result<(), SinkError> {
        let EncodedFile::Hudi(file) = file else {
            return Err(SinkError::Storage(
                "file belongs to another table writer".into(),
            ));
        };
        let stopped = || SinkError::Flush("hudi commit task stopped".into());
        let (done, outcome) = oneshot::channel();
        self.commits
            .send(Flush {
                batches: file.batches,
                done,
            })
            .map_err(|_| stopped())?;
        outcome
            .await
            .map_err(|_| stopped())?
            .map_err(SinkError::Flush)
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

    fn writer(location: &TableLocation, commits: mpsc::UnboundedSender<Flush>) -> HudiWriter {
        HudiWriter {
            schema: table_schema(V1),
            commits,
            base_uri: location.path(),
        }
    }

    fn encoded(writer: &HudiWriter, span_id: &str) -> Vec<HudiBatch> {
        let file = writer.encode(EncodeInput {
            name: "unused",
            day: chrono::NaiveDate::from_ymd_opt(2026, 2, 10).unwrap(),
            batches: &[batch(span_id)],
            compression: parquet::basic::Compression::UNCOMPRESSED,
            schema_version: V1,
        });
        match file.unwrap() {
            EncodedFile::Hudi(file) => file.batches,
            _ => unreachable!(),
        }
    }

    fn span_ids(batches: &[RecordBatch]) -> Vec<String> {
        let mut ids: Vec<String> = batches
            .iter()
            .flat_map(|batch| {
                let column = batch.column_by_name("span_id").unwrap();
                let column = arrow::compute::cast(column, &DataType::Utf8).unwrap();
                let ids = column.as_any().downcast_ref::<StringArray>().unwrap();
                ids.iter()
                    .map(|id| id.unwrap().to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        ids.sort();
        ids
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn every_flush_of_a_failed_commit_fails_and_the_next_commit_lands() {
        let location = location("round");
        let _removed = Removed(crate::common::config::local_path(&location.storage_path).unwrap());
        let table = HudiWriter::open_table(&location, V1, Compression::Zstd(None))
            .await
            .unwrap();
        let (commits, queue) = mpsc::unbounded_channel();
        let writer = writer(&location, commits);
        // Queued before the loop starts, so one commit carries both.
        let (good, good_outcome) = oneshot::channel();
        let (bad, bad_outcome) = oneshot::channel();
        writer
            .commits
            .send(Flush {
                batches: encoded(&writer, "good"),
                done: good,
            })
            .unwrap();
        let other_schema = arrow59::record_batch::RecordBatch::try_from_iter([(
            "x",
            Arc::new(arrow59::array::Int64Array::from(vec![1])) as arrow59::array::ArrayRef,
        )])
        .unwrap();
        writer
            .commits
            .send(Flush {
                batches: vec![other_schema],
                done: bad,
            })
            .unwrap();
        tokio::spawn(commit_loop(table, queue));
        let failure = bad_outcome.await.unwrap().unwrap_err();
        assert_eq!(good_outcome.await.unwrap(), Err(failure));

        let file = EncodedFile::Hudi(HudiBatches {
            batches: encoded(&writer, "later"),
        });
        writer.persist(file).await.unwrap();
        assert_eq!(span_ids(&writer.read_all().await.unwrap()), ["later"]);
    }

    #[tokio::test]
    async fn a_flush_fails_when_the_commit_task_is_gone_or_drops_it() {
        let location = location("stopped");
        let file = |writer: &HudiWriter| {
            EncodedFile::Hudi(HudiBatches {
                batches: encoded(writer, "a"),
            })
        };
        let (commits, mut queue) = mpsc::unbounded_channel();
        let writer = writer(&location, commits);
        let dropped = tokio::spawn(async move { drop(queue.recv().await) });
        let error = writer.persist(file(&writer)).await.unwrap_err();
        assert!(matches!(error, SinkError::Flush(_)), "{error}");
        dropped.await.unwrap();
        let error = writer.persist(file(&writer)).await.unwrap_err();
        assert!(matches!(error, SinkError::Flush(_)), "{error}");
        let other = EncodedFile::Parquet {
            path: "p".into(),
            bytes: vec![],
        };
        let error = writer.persist(other).await.unwrap_err();
        assert!(matches!(error, SinkError::Storage(_)), "{error}");
    }
}
