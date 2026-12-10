// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

#![cfg(feature = "hudi")]

use arrow::array::{Array, AsArray, StringArray};
use arrow::datatypes::{DataType, TimestampMicrosecondType};
use arrow::record_batch::RecordBatch;
use parquet::file::reader::{FileReader, SerializedFileReader};
use spurdb::common::config::{Compression, TableFormat, TableLocation, TableType};
use spurdb::common::schema::SchemaVersion;
use spurdb::writer::hudi::HudiWriter;
use spurdb::writer::otlp::{AnyValue, Span};
use spurdb::writer::workers::{SpanWrite, WorkerConfig, Workers};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const DAY_NANOS: u64 = 86_400_000_000_000;

struct Directory(PathBuf);
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn location(tag: &str) -> (Directory, TableLocation) {
    let root = std::env::temp_dir().join(format!(
        "spurdb-hudi-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let location = TableLocation {
        storage_path: format!("file://{}", root.display()),
        options: None,
        database: "default_db".into(),
        table_type: TableType::TracesTable,
        table: "traces_table".into(),
        format: TableFormat::Hudi,
    };
    (Directory(root), location)
}

async fn open(
    location: &TableLocation,
    compression: Compression,
) -> Result<(Arc<HudiWriter>, Workers), spurdb::common::error::SinkError> {
    let writer = Arc::new(HudiWriter::open(location, SchemaVersion::V1, compression).await?);
    let workers = Workers::with_table_writer(
        writer.clone(),
        WorkerConfig {
            threads: 2,
            max_bytes: 1,
            max_delay: Duration::from_millis(20),
            ..Default::default()
        },
    )?;
    Ok((writer, workers))
}

fn span(id: &str, day: u64) -> Span {
    Span {
        trace_id: "trace".into(),
        span_id: id.into(),
        name: "call".into(),
        start_time_unix_nano: 1_770_757_802_596_000_000 + day * DAY_NANOS,
        end_time_unix_nano: 1_770_757_803_796_000_000 + day * DAY_NANOS,
        attributes: HashMap::from([
            (
                "trace.observation.input".into(),
                AnyValue::Str(format!("in-{id}")),
            ),
            ("http.route".into(), AnyValue::Str(format!("/{id}"))),
        ]),
        ..Default::default()
    }
}

async fn write(workers: &Workers, spans: Vec<Span>) {
    let request = SpanWrite {
        written_at_micros: 1000,
        event_bytes: 64,
        body_bytes: 64,
    };
    workers.write_spans(spans, request).await.unwrap();
}

fn strings(batches: &[RecordBatch], column: &str) -> Vec<String> {
    batches
        .iter()
        .flat_map(|batch| {
            let column = batch.column_by_name(column).unwrap();
            let column = arrow::compute::cast(column, &DataType::Utf8).unwrap();
            let values = column.as_any().downcast_ref::<StringArray>().unwrap();
            values
                .iter()
                .map(|value| value.unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Rows as the named columns' text, sorted.
fn rows(batches: &[RecordBatch], columns: &[&str]) -> Vec<Vec<String>> {
    let columns: Vec<Vec<String>> = columns.iter().map(|c| strings(batches, c)).collect();
    let mut rows: Vec<Vec<String>> = (0..columns[0].len())
        .map(|row| columns.iter().map(|column| column[row].clone()).collect())
        .collect();
    rows.sort();
    rows
}

fn table_dir(location: &TableLocation) -> PathBuf {
    PathBuf::from(location.local_path().unwrap())
}

fn properties(location: &TableLocation) -> HashMap<String, String> {
    std::fs::read_to_string(table_dir(location).join(".hoodie/hoodie.properties"))
        .unwrap()
        .lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| line.split_once('='))
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

fn files_ending(dir: &Path, suffix: &str) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().ends_with(suffix))
        .collect();
    files.sort();
    files
}

#[tokio::test(flavor = "multi_thread")]
async fn an_acked_write_is_committed_with_hudi_keys_in_day_partitions() {
    let (_dir, location) = location("ack");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    write(&workers, vec![span("a", 0), span("b", 1)]).await;

    // No wait: the ack is the commit.
    let batches = writer.read_all().await.unwrap();
    let columns = [
        "span_id",
        "_hoodie_record_key",
        "_hoodie_partition_path",
        "date",
        "trace_id",
        "input",
    ];
    assert_eq!(
        rows(&batches, &columns),
        [
            [
                "a",
                "trace_id:trace,span_id:a",
                "date=2026-02-10",
                "2026-02-10",
                "trace",
                "in-a"
            ],
            [
                "b",
                "trace_id:trace,span_id:b",
                "date=2026-02-11",
                "2026-02-11",
                "trace",
                "in-b"
            ],
        ]
    );
    for batch in &batches {
        let written_at = batch.column_by_name("written_at").unwrap();
        let written_at = written_at.as_primitive::<TimestampMicrosecondType>();
        assert!(written_at.iter().all(|at| at == Some(1000)));
        let attributes = batch.column_by_name("attributes").unwrap().as_list::<i32>();
        let span_ids = strings(std::slice::from_ref(batch), "span_id");
        for (row, id) in span_ids.iter().enumerate() {
            let entries = attributes.value(row);
            let entries = entries.as_struct();
            let entry = |column: &str| {
                let values = entries.column_by_name(column).unwrap();
                let values = arrow::compute::cast(values, &DataType::Utf8).unwrap();
                values.as_string::<i32>().value(0).to_string()
            };
            assert_eq!(entries.len(), 1);
            assert_eq!(
                (entry("key"), entry("value")),
                ("http.route".into(), format!("/{id}"))
            );
        }
    }
    for day in ["date=2026-02-10", "date=2026-02-11"] {
        let files = files_ending(&table_dir(&location).join(day), ".parquet");
        assert_eq!(files.len(), 1, "{day}: {files:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_table_is_keyed_by_trace_and_span_and_has_no_metadata_table() {
    let (_dir, location) = location("properties");
    open(&location, Compression::Zstd(None)).await.unwrap();
    let properties = properties(&location);
    for (key, value) in [
        ("hoodie.table.name", "traces_table"),
        ("hoodie.table.type", "COPY_ON_WRITE"),
        ("hoodie.table.recordkey.fields", "trace_id,span_id"),
        ("hoodie.table.partition.fields", "date"),
        ("hoodie.table.ordering.fields", "written_at"),
        ("spurdb.schema-version", "V1"),
    ] {
        assert_eq!(
            properties.get(key).map(String::as_str),
            Some(value),
            "{key}"
        );
    }
    assert_eq!(properties.get("hoodie.table.metadata.partitions"), None);
    let (_writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    write(&workers, vec![span("a", 0)]).await;
    assert!(!table_dir(&location).join(".hoodie/metadata").exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_writer_appends_to_the_existing_table() {
    let (_dir, location) = location("reopen");
    for id in ["a", "b"] {
        let (_writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        write(&workers, vec![span(id, 0)]).await;
    }
    let (writer, _workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    let batches = writer.read_all().await.unwrap();
    assert_eq!(rows(&batches, &["span_id"]), [["a"], ["b"]]);
    let timeline = table_dir(&location).join(".hoodie/timeline");
    assert_eq!(files_ending(&timeline, ".commit").len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_without_this_writers_schema_version_is_refused() {
    let (_dir, location) = location("version");
    open(&location, Compression::Zstd(None)).await.unwrap();
    let file = table_dir(&location).join(".hoodie/hoodie.properties");
    let original = std::fs::read_to_string(&file).unwrap();
    assert!(original.contains("spurdb.schema-version=V1"));
    let other = original.replace("spurdb.schema-version=V1", "spurdb.schema-version=V0");
    let without: String = original
        .lines()
        .filter(|line| !line.starts_with("spurdb.schema-version"))
        .map(|line| format!("{line}\n"))
        .collect();
    for (edited, stored) in [(other, "Some(\"V0\")"), (without, "None")] {
        std::fs::write(&file, edited).unwrap();
        let Err(error) = open(&location, Compression::Zstd(None)).await else {
            panic!("opened a table whose schema version is {stored}");
        };
        let error = error.to_string();
        assert!(error.contains("spurdb.schema-version"), "{error}");
        assert!(error.contains(stored), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_writes_are_each_acked_and_stored_once() {
    let (_dir, location) = location("concurrent");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    let ids: Vec<String> = (0..48).map(|id| format!("{id:02}")).collect();
    let writes: Vec<_> = ids
        .iter()
        .map(|id| {
            let (workers, span) = (workers.clone(), span(id, 0));
            tokio::spawn(async move { write(&workers, vec![span]).await })
        })
        .collect();
    for write in writes {
        write.await.unwrap();
    }
    let batches = writer.read_all().await.unwrap();
    let expected: Vec<Vec<String>> = ids.into_iter().map(|id| vec![id]).collect();
    assert_eq!(rows(&batches, &["span_id"]), expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn data_files_use_the_configured_compression() {
    use parquet::basic::Compression as Codec;
    for (tag, compression, codec) in [
        ("zstd", Compression::Zstd(None), "ZSTD"),
        ("lz4", Compression::Lz4, "LZ4"),
        ("none", Compression::None, "UNCOMPRESSED"),
    ] {
        let (_dir, location) = location(tag);
        let (_writer, workers) = open(&location, compression).await.unwrap();
        write(&workers, vec![span("a", 0)]).await;
        let files = files_ending(&table_dir(&location).join("date=2026-02-10"), ".parquet");
        let reader = SerializedFileReader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
        let written: Codec = reader.metadata().row_group(0).column(0).compression();
        assert!(
            format!("{written:?}").starts_with(codec),
            "{tag}: {written:?}"
        );
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_table_directory_is_an_error_and_not_a_new_table() {
    use std::os::unix::fs::PermissionsExt;
    // Root reads through any mode, so the directory would not be unreadable.
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let (_dir, location) = location("unreadable");
    open(&location, Compression::Zstd(None)).await.unwrap();
    let hoodie = table_dir(&location).join(".hoodie");
    let mode = |mode| std::fs::set_permissions(&hoodie, std::fs::Permissions::from_mode(mode));
    mode(0o000).unwrap();
    let opened = open(&location, Compression::Zstd(None)).await;
    mode(0o755).unwrap();
    let Err(error) = opened else {
        panic!("opened a table whose hoodie.properties could not be read");
    };
    let error = error.to_string();
    assert!(error.contains("checking for hoodie.properties"), "{error}");
}
