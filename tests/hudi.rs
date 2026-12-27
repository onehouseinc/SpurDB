// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

#![cfg(feature = "hudi")]

use arrow::array::{Array, AsArray, StringArray};
use arrow::datatypes::{DataType, TimestampMicrosecondType};
use arrow::record_batch::RecordBatch;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use parquet::file::reader::{FileReader, SerializedFileReader};
use spurdb::common::config::{Compression, TableFormat, TableLocation, TableType};
use spurdb::common::error::SinkError;
use spurdb::writer::hudi::staging::Lease;
use spurdb::writer::hudi::HudiWriter;
use spurdb::writer::otlp::{AnyValue, Span};
use spurdb::writer::workers::{SpanWrite, WorkerConfig, Workers};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tower::ServiceExt;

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

/// A start after an unclosed writer waits 3 seconds, not 30.
const SHORT_LEASE: Lease = Lease {
    interval: Duration::from_secs(1),
    misses: 3,
};

async fn open(
    location: &TableLocation,
    compression: Compression,
) -> Result<(Arc<HudiWriter>, Workers), SinkError> {
    // Commits only when a test asks, so what is committed is deterministic.
    let commit_interval = Duration::from_secs(3600);
    let writer = Arc::new(
        HudiWriter::open_with(location, compression, commit_interval, SHORT_LEASE, None).await?,
    );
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
        attributes: [
            (
                "trace.observation.input".into(),
                AnyValue::Str(format!("in-{id}")),
            ),
            ("http.route".into(), AnyValue::Str(format!("/{id}"))),
        ]
        .into_iter()
        .collect(),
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

/// The rows committed once the open instant completes.
async fn committed(writer: &HudiWriter) -> Vec<RecordBatch> {
    writer.commit_pending().await.unwrap();
    writer.read_all().await.unwrap()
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

    let batches = committed(&writer).await;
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
        let span_ids = strings(std::slice::from_ref(batch), "span_id");
        for (row, id) in span_ids.iter().enumerate() {
            assert_eq!(
                map_entries(batch, row),
                Some(vec![("http.route".into(), format!("/{id}"))])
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
        ("hoodie.table.version", "9"),
        ("hoodie.table.timeline.timezone", "UTC"),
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
    // Each writer stops without committing; the next one completes its instant at open.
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

fn files_relative(dir: &Path, under: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .flat_map(|path| {
            if path.is_dir() {
                files_relative(&path, under)
            } else {
                vec![path.strip_prefix(under).unwrap().to_path_buf()]
            }
        })
        .collect();
    files.sort();
    files
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_with_the_metadata_table_enabled_is_refused_before_its_timeline_changes() {
    let (_dir, location) = location("mdt");
    {
        let (_writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        write(&workers, vec![span("a", 0)]).await;
    }
    let dir = table_dir(&location);
    let file = dir.join(".hoodie/hoodie.properties");
    let original = std::fs::read_to_string(&file).unwrap();
    // What a Java or Spark table service with default configs writes.
    let partitions = "hoodie.table.metadata.partitions=column_stats,files,partition_stats\n";
    for enabled in [partitions, "hoodie.metadata.enable=true\n"] {
        std::fs::write(&file, format!("{original}{enabled}")).unwrap();
        let before = files_relative(&dir, &dir);
        let Err(error) = open(&location, Compression::Zstd(None)).await else {
            panic!("opened a table with {enabled}");
        };
        let error = error.to_string();
        assert!(error.contains("metadata table is enabled"), "{error}");
        assert!(error.contains("hoodie.metadata.enable=false"), "{error}");
        assert_eq!(files_relative(&dir, &dir), before, "{enabled}");
    }
    std::fs::write(&file, original).unwrap();
    let (writer, _workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    assert_eq!(span_ids(&writer).await, ["a"]);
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
    let batches = committed(&writer).await;
    let expected: Vec<Vec<String>> = ids.into_iter().map(|id| vec![id]).collect();
    assert_eq!(rows(&batches, &["span_id"]), expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn data_files_use_the_configured_compression() {
    use parquet::basic::Compression as Codec;
    // The footer records no zstd level, so the reader reports the default one.
    let cases = [
        (
            "zstd",
            Compression::Zstd(None),
            Codec::ZSTD(Default::default()),
        ),
        // hudi-rs has no LZ4_RAW, the codec the other formats write for `lz4`.
        ("lz4", Compression::Lz4, Codec::LZ4),
        ("none", Compression::None, Codec::UNCOMPRESSED),
    ];
    for (tag, compression, expected) in cases {
        let (_dir, location) = location(tag);
        let (_writer, workers) = open(&location, compression).await.unwrap();
        write(&workers, vec![span("a", 0)]).await;
        let files = files_ending(&table_dir(&location).join("date=2026-02-10"), ".parquet");
        let reader = SerializedFileReader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
        let written: Codec = reader.metadata().row_group(0).column(0).compression();
        assert_eq!(written, expected, "{tag}");
    }
}

/// The `attributes` entries of a row, `None` for a null map.
fn map_entries(batch: &RecordBatch, row: usize) -> Option<Vec<(String, String)>> {
    let attributes = batch.column_by_name("attributes").unwrap().as_map();
    attributes.is_valid(row).then(|| {
        let entries = attributes.value(row);
        let column = |index: usize| {
            let values = arrow::compute::cast(entries.column(index), &DataType::Utf8).unwrap();
            let values = values.as_string::<i32>();
            (0..values.len())
                .map(|i| values.value(i).to_string())
                .collect::<Vec<_>>()
        };
        column(0).into_iter().zip(column(1)).collect()
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_map_is_stored_as_a_hudi_map_and_a_missing_map_as_null() {
    let (_dir, location) = location("maps");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    let with = |id: &str, attributes: &[(&str, &str)]| Span {
        attributes: attributes
            .iter()
            .map(|(key, value)| (key.to_string(), AnyValue::Str(value.to_string())))
            .collect(),
        ..span(id, 0)
    };
    let spans = vec![
        with("none", &[]),
        with("one", &[("b.key", "1")]),
        with("two", &[("c.key", "3"), ("a.key", "2")]),
    ];
    write(&workers, spans).await;

    let mut stored = Vec::new();
    for batch in committed(&writer).await {
        assert!(matches!(
            batch.column_by_name("attributes").unwrap().data_type(),
            DataType::Map(..)
        ));
        let span_ids = strings(std::slice::from_ref(&batch), "span_id");
        for (row, id) in span_ids.into_iter().enumerate() {
            stored.push((id, map_entries(&batch, row)));
        }
    }
    stored.sort();
    let entries = |pairs: &[(&str, &str)]| {
        Some(
            pairs
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect::<Vec<_>>(),
        )
    };
    assert_eq!(
        stored,
        [
            ("none".to_string(), None),
            ("one".to_string(), entries(&[("b.key", "1")])),
            (
                "two".to_string(),
                entries(&[("a.key", "2"), ("c.key", "3")])
            ),
        ]
    );

    let commit = files_ending(&table_dir(&location).join(".hoodie/timeline"), ".commit");
    let metadata = hudi_core::metadata::commit::HoodieCommitMetadata::from_avro_bytes(
        &std::fs::read(&commit[0]).unwrap(),
    )
    .unwrap();
    let schema: serde_json::Value =
        serde_json::from_str(&metadata.extra_metadata.unwrap()["schema"]).unwrap();
    let attributes = schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|field| field["name"] == "attributes")
        .unwrap();
    assert_eq!(attributes["type"][1]["type"], "map", "{attributes}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_directory_that_already_holds_files_is_not_made_a_hudi_table() {
    let (_dir, location) = location("occupied");
    let day = table_dir(&location).join("date=2026-02-10");
    std::fs::create_dir_all(&day).unwrap();
    std::fs::write(day.join("traces-w-0-0000000000.parquet"), b"other format").unwrap();
    let Err(error) = open(&location, Compression::Zstd(None)).await else {
        panic!("created a Hudi table over another format's files");
    };
    let error = error.to_string();
    assert!(error.contains("needs an empty directory"), "{error}");
    assert!(error.contains("traces-w-0-0000000000.parquet"), "{error}");
    assert!(!table_dir(&location).join(".hoodie").exists());
}

/// Removes a directory's permissions until dropped, failing storage calls in it.
#[cfg(unix)]
struct Locked(PathBuf);

#[cfg(unix)]
impl Locked {
    /// `None` for root, which no mode stops.
    fn new(dir: PathBuf, mode: u32) -> Option<Self> {
        use std::os::unix::fs::PermissionsExt;
        if unsafe { libc::geteuid() } == 0 {
            return None;
        }
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(mode)).unwrap();
        Some(Self(dir))
    }
}

#[cfg(unix)]
impl Drop for Locked {
    fn drop(&mut self) {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
    }
}

async fn try_write(workers: &Workers, id: &str) -> Result<(), SinkError> {
    let request = SpanWrite {
        written_at_micros: 1000,
        event_bytes: 64,
        body_bytes: 64,
    };
    workers.write_spans(vec![span(id, 0)], request).await
}

async fn span_ids(writer: &HudiWriter) -> Vec<String> {
    let mut ids = strings(&committed(writer).await, "span_id");
    ids.sort();
    ids
}

fn timeline(location: &TableLocation, suffix: &str) -> usize {
    files_ending(&table_dir(location).join(".hoodie/timeline"), suffix).len()
}

const DAY: &str = "date=2026-02-10";

/// Files below `dir`; deleting objects on local disk leaves their directories.
fn files_under(dir: &Path) -> usize {
    std::fs::read_dir(dir).map_or(0, |entries| {
        entries
            .map(|entry| entry.unwrap().path())
            .map(|path| if path.is_dir() { files_under(&path) } else { 1 })
            .sum()
    })
}

fn exists(location: &TableLocation, relative: &str) -> bool {
    table_dir(location).join(relative).exists()
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_file_write_is_not_acked_and_its_retry_is_stored_once() {
    let (_dir, location) = location("data");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    write(&workers, vec![span("a", 0)]).await;
    let Some(lock) = Locked::new(table_dir(&location).join(DAY), 0o555) else {
        return;
    };
    let refused = try_write(&workers, "b").await;
    drop(lock);
    assert!(matches!(refused, Err(SinkError::Flush(_))), "{refused:?}");
    assert_eq!(span_ids(&writer).await, ["a"]);
    assert_eq!(workers.buffered_bytes(), 0);

    try_write(&workers, "b").await.unwrap();
    assert_eq!(span_ids(&writer).await, ["a", "b"]);
    assert_eq!(timeline(&location, ".commit"), 2);
    let files = files_ending(&table_dir(&location).join(DAY), ".parquet");
    assert_eq!(files.len(), 2, "{files:?}");
}

/// A file and its record are durable before the commit, so an ack does not wait for the timeline.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_ack_does_not_wait_for_the_timeline_and_commits_once_the_timeline_is_writable() {
    let (_dir, location) = location("fence");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    let Some(lock) = Locked::new(table_dir(&location).join(".hoodie/timeline"), 0o555) else {
        return;
    };
    write(&workers, vec![span("a", 0)]).await;
    writer.commit_pending().await.unwrap_err();
    write(&workers, vec![span("b", 0)]).await;
    drop(lock);
    assert!(writer.read_all().await.unwrap().is_empty());
    assert_eq!(span_ids(&writer).await, ["a", "b"]);
    assert_eq!(timeline(&location, ".commit"), 1);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_without_a_record_is_deleted_when_its_instant_completes() {
    use std::sync::atomic::Ordering::Release;
    let (_dir, location) = location("unrecorded");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    writer.stop_before_record.store(true, Release);
    try_write(&workers, "unacked").await.unwrap_err();
    writer.stop_before_record.store(false, Release);
    write(&workers, vec![span("acked", 0)]).await;
    assert_eq!(
        files_ending(&table_dir(&location).join(DAY), ".parquet").len(),
        2
    );
    assert_eq!(span_ids(&writer).await, ["acked"]);
    assert_eq!(
        files_ending(&table_dir(&location).join(DAY), ".parquet").len(),
        1
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_crash_between_a_file_and_its_record_leaves_the_file_out_at_restart() {
    use std::sync::atomic::Ordering::Release;
    let (_dir, location) = location("crash-file");
    let instant = {
        let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        write(&workers, vec![span("acked", 0)]).await;
        writer.stop_before_record.store(true, Release);
        try_write(&workers, "unacked").await.unwrap_err();
        writer.open_instant()
    };
    assert_eq!(
        files_ending(&table_dir(&location).join(DAY), ".parquet").len(),
        2
    );
    assert_eq!(timeline(&location, ".commit"), 0);

    let (writer, _workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    assert_eq!(
        strings(&writer.read_all().await.unwrap(), "span_id"),
        ["acked"]
    );
    assert_eq!(
        files_ending(&table_dir(&location).join(DAY), ".parquet").len(),
        1
    );
    assert_eq!(timeline(&location, ".commit"), 1);
    assert_eq!(
        files_under(&table_dir(&location).join(format!(".hoodie/.temp/{instant}"))),
        0
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_crash_after_an_ack_commits_the_span_when_the_writer_restarts() {
    let (_dir, location) = location("crash-acked");
    {
        let (_writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        write(&workers, vec![span("a", 0), span("b", 1)]).await;
    }
    assert_eq!(timeline(&location, ".commit"), 0);
    let (writer, _workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    let mut ids = strings(&writer.read_all().await.unwrap(), "span_id");
    ids.sort();
    assert_eq!(ids, ["a", "b"]);
    assert_eq!(timeline(&location, ".commit"), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_completed_instant_leaves_hudi_timeline_files_and_no_markers_or_records() {
    let (_dir, location) = location("layout");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    let first = writer.open_instant();
    write(&workers, vec![span("a", 0)]).await;
    assert!(exists(&location, &format!(".hoodie/.temp/{first}/{DAY}")));
    assert!(exists(
        &location,
        &format!(".hoodie/.spurdb-staged/{first}")
    ));
    writer.commit_pending().await.unwrap();
    let second = writer.open_instant();
    assert!(second > first);

    let completed = files_ending(&table_dir(&location).join(".hoodie/timeline"), ".commit");
    let name = completed[0]
        .file_name()
        .unwrap()
        .to_string_lossy()
        .to_string();
    assert_eq!(completed.len(), 1);
    assert!(name.starts_with(&format!("{first}_")), "{name}");
    for instant in [&first, &second] {
        for suffix in [".commit.requested", ".inflight"] {
            assert!(exists(
                &location,
                &format!(".hoodie/timeline/{instant}{suffix}")
            ));
        }
    }
    let markers = table_dir(&location).join(format!(".hoodie/.temp/{first}/{DAY}"));
    assert_eq!(std::fs::read_dir(markers).map_or(0, |dir| dir.count()), 0);
    let records = table_dir(&location).join(format!(".hoodie/.spurdb-staged/{first}"));
    assert_eq!(std::fs::read_dir(records).map_or(0, |dir| dir.count()), 0);
    assert!(exists(
        &location,
        &format!("{DAY}/.hoodie_partition_metadata")
    ));

    let table = hudi_core::table::Table::new(&location.path())
        .await
        .unwrap();
    let commits = table
        .get_timeline()
        .get_completed_commits(false)
        .await
        .unwrap();
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0].requested_time, first);
}

/// The span ids in the completed commit of `instant`, from its commit metadata.
fn committed_files(location: &TableLocation, instant: &str) -> Vec<String> {
    let timeline = table_dir(location).join(".hoodie/timeline");
    let commits: Vec<PathBuf> = files_ending(&timeline, ".commit")
        .into_iter()
        .filter(|path| {
            let name = path.file_name().unwrap().to_string_lossy();
            name.starts_with(&format!("{instant}_"))
        })
        .collect();
    assert_eq!(commits.len(), 1, "{instant}: {commits:?}");
    let bytes = std::fs::read(&commits[0]).unwrap();
    let metadata =
        hudi_core::metadata::commit::HoodieCommitMetadata::from_avro_bytes(&bytes).unwrap();
    let mut files: Vec<String> = metadata
        .partition_to_write_stats
        .unwrap_or_default()
        .into_values()
        .flatten()
        .filter_map(|stat| stat.path)
        .collect();
    files.sort();
    files
}

fn data_files(location: &TableLocation) -> Vec<String> {
    let mut files: Vec<String> = files_ending(&table_dir(location).join(DAY), ".parquet")
        .into_iter()
        .map(|path| format!("{DAY}/{}", path.file_name().unwrap().to_string_lossy()))
        .collect();
    files.sort();
    files
}

/// A flush that takes the open instant while a seal swaps it out is part of that instant's
/// commit, also when the commit fails once and is retried.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_taking_the_instant_during_a_seal_is_in_its_commit_after_a_retry() {
    use spurdb::writer::hudi::staging::STOP_BEFORE_COMMIT;
    use std::sync::atomic::Ordering::Release;
    let (_dir, location) = location("race");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    write(&workers, vec![span("before", 0)]).await;
    let sealed = writer.open_instant();
    let hooks = writer.staging().hooks();
    let (taking, wait_taking) = std::sync::mpsc::channel::<()>();
    let (drained, wait_drained) = std::sync::mpsc::channel::<()>();
    let wait_drained = Arc::new(std::sync::Mutex::new(Some(wait_drained)));
    // Waits for the seal to find no file in flight; with the flush counted under the swap
    // lock the seal cannot get there first, so the wait only ends at its bound.
    *hooks.in_stage.lock().unwrap() = Some(Box::new(move || {
        if let Some(wait) = wait_drained.lock().unwrap().take() {
            let _ = taking.send(());
            let _ = wait.recv_timeout(Duration::from_millis(500));
        }
    }));
    // Holds the swap until the flush has the instant; else beginning the next one can win the race.
    let wait_taking = std::sync::Mutex::new(Some(wait_taking));
    *hooks.after_begin.lock().unwrap() = Some(Box::new(move || {
        if let Some(wait) = wait_taking.lock().unwrap().take() {
            wait.recv_timeout(Duration::from_secs(10)).unwrap();
        }
    }));
    *hooks.after_drained.lock().unwrap() = Some(Box::new(move || {
        let _ = drained.send(());
    }));
    let stop_at = &writer.staging().hooks().stop_at;
    stop_at.store(STOP_BEFORE_COMMIT, Release);
    let raced = {
        let workers = workers.clone();
        tokio::spawn(async move { try_write(&workers, "raced").await })
    };
    let seal = writer.commit_pending().await;
    raced.await.unwrap().unwrap();
    seal.unwrap_err();
    stop_at.store(0, Release);
    *hooks.in_stage.lock().unwrap() = None;
    *hooks.after_begin.lock().unwrap() = None;
    *hooks.after_drained.lock().unwrap() = None;

    assert_eq!(span_ids(&writer).await, ["before", "raced"]);
    assert_eq!(committed_files(&location, &sealed), data_files(&location));
}

/// A commit that fails after its successor began is retried from the statuses it held, also
/// when it stored the instant before failing.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_commit_is_retried_by_the_next_seal_and_keeps_its_files() {
    use spurdb::writer::hudi::staging::{STOP_AFTER_COMMIT, STOP_BEFORE_COMMIT};
    use std::sync::atomic::Ordering::Release;
    for (tag, step) in [
        ("retry-before", STOP_BEFORE_COMMIT),
        ("retry-after", STOP_AFTER_COMMIT),
    ] {
        let (_dir, location) = location(tag);
        let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        let first = writer.open_instant();
        write(&workers, vec![span("a", 0)]).await;
        let stop_at = &writer.staging().hooks().stop_at;
        stop_at.store(step, Release);
        writer.commit_pending().await.unwrap_err();
        stop_at.store(0, Release);
        write(&workers, vec![span("b", 0)]).await;

        // One seal retries the failed instant, then commits the one holding `b`.
        assert_eq!(span_ids(&writer).await, ["a", "b"], "{tag}");
        assert_eq!(committed_files(&location, &first).len(), 1, "{tag}");
        assert_eq!(timeline(&location, ".commit"), 2, "{tag}");
        assert_eq!(data_files(&location).len(), 2, "{tag}");
        assert_eq!(
            files_under(&table_dir(&location).join(".hoodie/.spurdb-staged")),
            0,
            "{tag}"
        );
    }
}

/// A crash inside a commit, before it or after it stored the completed instant, leaves exactly
/// the acked rows and no markers or statuses once the writer restarts.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_crash_inside_a_commit_leaves_the_acked_rows_and_a_clean_timeline() {
    use spurdb::writer::hudi::staging::{STOP_AFTER_COMMIT, STOP_BEFORE_COMMIT};
    use std::sync::atomic::Ordering::Release;
    for (tag, step) in [
        ("crash-before-commit", STOP_BEFORE_COMMIT),
        ("crash-after-commit", STOP_AFTER_COMMIT),
    ] {
        let (_dir, location) = location(tag);
        let (sealed, instant) = {
            let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
            let sealed = writer.open_instant();
            write(&workers, vec![span("a", 0), span("b", 0)]).await;
            writer.stop_before_record.store(true, Release);
            try_write(&workers, "unacked").await.unwrap_err();
            writer.stop_before_record.store(false, Release);
            writer.staging().hooks().stop_at.store(step, Release);
            writer.commit_pending().await.unwrap_err();
            (sealed, writer.open_instant())
        };
        if step == STOP_AFTER_COMMIT {
            // What a crash between storing the instant and deleting its markers leaves.
            let markers = table_dir(&location).join(format!(".hoodie/.temp/{sealed}/{DAY}"));
            std::fs::create_dir_all(&markers).unwrap();
            std::fs::write(markers.join("left.parquet.marker.CREATE"), b"").unwrap();
            assert!(
                files_under(&table_dir(&location).join(".hoodie/.spurdb-staged")) > 0,
                "{tag}"
            );
        }
        let (writer, _workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        let mut ids = strings(&writer.read_all().await.unwrap(), "span_id");
        ids.sort();
        assert_eq!(ids, ["a", "b"], "{tag}");
        assert_eq!(timeline(&location, ".commit"), 2, "{tag}");
        assert_eq!(data_files(&location).len(), 1, "{tag}");
        assert_eq!(
            files_under(&table_dir(&location).join(".hoodie/.temp")),
            0,
            "{tag}"
        );
        assert_eq!(
            files_under(&table_dir(&location).join(".hoodie/.spurdb-staged")),
            0,
            "{tag}"
        );
        assert!(
            exists(&location, &format!(".hoodie/timeline/{instant}.inflight")),
            "{tag}"
        );
    }
}

/// Only commit instants are SpurDB's to complete; a rollback or a pending clustering is not.
#[tokio::test(flavor = "multi_thread")]
async fn instants_of_other_actions_are_never_completed_as_commits() {
    let (_dir, location) = location("actions");
    drop(open(&location, Compression::Zstd(None)).await.unwrap());
    let timeline = table_dir(&location).join(".hoodie/timeline");
    let (rollback, clustering) = ("20260101000000000", "20260101000000200");
    for name in [
        format!("{rollback}.rollback.requested"),
        format!("{rollback}.rollback.inflight"),
        format!("{rollback}_20260101000000100.rollback"),
        format!("{clustering}.clustering.requested"),
        format!("{clustering}.clustering.inflight"),
    ] {
        std::fs::write(timeline.join(name), b"").unwrap();
    }
    let marker = table_dir(&location).join(format!(".hoodie/.temp/{clustering}/{DAY}"));
    std::fs::create_dir_all(&marker).unwrap();
    std::fs::write(marker.join("clustered.parquet.marker.CREATE"), b"").unwrap();
    std::fs::create_dir_all(table_dir(&location).join(DAY)).unwrap();
    std::fs::write(
        table_dir(&location).join(DAY).join("clustered.parquet"),
        b"x",
    )
    .unwrap();

    let (_writer, _workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    for instant in [rollback, clustering] {
        let completed = files_ending(&timeline, ".commit")
            .into_iter()
            .filter(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with(instant)
            })
            .count();
        assert_eq!(completed, 0, "{instant}");
    }
    assert!(exists(&location, &format!("{DAY}/clustered.parquet")));
    assert!(marker.join("clustered.parquet.marker.CREATE").exists());
}

/// Once the commit task stops, a flush is refused instead of acked into an instant that will
/// never commit.
#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_commit_task_refuses_flushes() {
    use std::sync::atomic::Ordering::Release;
    let (_dir, location) = location("stopped");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    write(&workers, vec![span("a", 0)]).await;
    writer.staging().hooks().panic_in_seal.store(true, Release);
    writer.commit_pending().await.unwrap_err();
    let refused = try_write(&workers, "b").await;
    assert!(matches!(refused, Err(SinkError::Flush(_))), "{refused:?}");
    writer.commit_pending().await.unwrap_err();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn no_acked_span_is_lost_and_no_refused_span_is_stored_across_failures() {
    let (_dir, location) = location("noloss");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    write(&workers, vec![span("first", 0)]).await;
    let mut acked = vec!["first".to_string()];
    for round in 0..9 {
        let lock = match round % 3 {
            2 => match Locked::new(table_dir(&location).join(DAY), 0o555) {
                Some(lock) => Some(lock),
                None => return,
            },
            _ => None,
        };
        let writes: Vec<_> = (0..4)
            .map(|i| {
                let (workers, id) = (workers.clone(), format!("{round}-{i}"));
                tokio::spawn(async move { try_write(&workers, &id).await.map(|()| id) })
            })
            .collect();
        for write in writes {
            match write.await.unwrap() {
                Ok(id) => acked.push(id),
                Err(error) => assert!(lock.is_some(), "round {round}: {error}"),
            }
        }
    }
    acked.sort();
    assert_eq!(acked.len(), 1 + 6 * 4);
    assert_eq!(span_ids(&writer).await, acked);
    assert_eq!(workers.buffered_bytes(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_request_still_commits_its_spans_and_frees_its_bytes() {
    let (_dir, location) = location("dropped");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    {
        let mut request = Box::pin(try_write(&workers, "a"));
        assert!(futures::poll!(&mut request).is_pending());
    }
    workers.drain().await.unwrap();
    assert_eq!(span_ids(&writer).await, ["a"]);
    assert_eq!(workers.buffered_bytes(), 0);
}

fn app(workers: &Workers) -> axum::Router {
    use spurdb::writer::rate_limiter::{RateLimitConfig, RateLimiter};
    spurdb::writer::endpoint::router(spurdb::writer::endpoint::AppState {
        writer: workers.clone(),
        max_body_bytes: Some(8 << 20),
        metrics: None,
        rate_limiter: Arc::new(RateLimiter::new(RateLimitConfig {
            per_second: 1e6,
            burst: 2e6,
        })),
        admission: None,
    })
}

/// An OTLP/JSON export and its trace ids, unique per `request`, all on one day.
fn export(request: u64, spans: usize) -> (Request<Body>, Vec<String>) {
    let body = spurdb::writer::bench_payload::export_body(0, request, spans, 0);
    let ids = (0..spans as u128)
        .map(|i| format!("{:032x}", ((request as u128) << 32 | i) + 1))
        .collect();
    let request = Request::post("/v1/traces")
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap();
    (request, ids)
}

async fn post(app: &axum::Router, request: Request<Body>) -> StatusCode {
    app.clone().oneshot(request).await.unwrap().status()
}

async fn trace_ids(writer: &HudiWriter) -> Vec<String> {
    let mut ids = strings(&committed(writer).await, "trace_id");
    ids.sort();
    ids
}

#[tokio::test(flavor = "multi_thread")]
async fn an_http_200_is_durable_and_committed_by_the_next_writer_after_a_crash() {
    let (_dir, location) = location("http-ack");
    let mut acked = Vec::new();
    {
        let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        let app = app(&workers);
        for request in 0..3 {
            let (request, ids) = export(request, 5);
            assert_eq!(post(&app, request).await, StatusCode::OK);
            acked.extend(ids);
            acked.sort();
            assert_eq!(trace_ids(&writer).await, acked);
        }
        // Acked, never committed: the writer stops here as a crash would.
        let (request, ids) = export(3, 5);
        assert_eq!(post(&app, request).await, StatusCode::OK);
        acked.extend(ids);
        acked.sort();
    }
    let (writer, _workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    let recovered = strings(&writer.read_all().await.unwrap(), "trace_id");
    assert_eq!(recovered.len(), acked.len());
    assert_eq!(trace_ids(&writer).await, acked);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_commit_answers_503_and_the_retried_request_is_stored_once() {
    let (_dir, location) = location("http-retry");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    let app = app(&workers);
    let (first, mut stored) = export(0, 3);
    assert_eq!(post(&app, first).await, StatusCode::OK);

    let Some(lock) = Locked::new(table_dir(&location).join(DAY), 0o555) else {
        return;
    };
    let (request, ids) = export(1, 3);
    assert_eq!(post(&app, request).await, StatusCode::SERVICE_UNAVAILABLE);
    drop(lock);
    assert_eq!(trace_ids(&writer).await, stored);
    assert_eq!(workers.buffered_bytes(), 0);

    let (retry, _) = export(1, 3);
    assert_eq!(post(&app, retry).await, StatusCode::OK);
    stored.extend(ids);
    stored.sort();
    assert_eq!(trace_ids(&writer).await, stored);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_disconnect_after_the_body_still_commits_the_spans() {
    let (_dir, location) = location("http-disconnect");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    let app = app(&workers);
    let (request, ids) = export(0, 4);
    {
        let mut response = std::pin::pin!(post(&app, request));
        while workers.buffered_bytes() == 0 {
            assert!(
                futures::poll!(&mut response).is_pending(),
                "answered before the drop"
            );
            tokio::task::yield_now().await;
        }
    }
    workers.drain().await.unwrap();
    assert_eq!(trace_ids(&writer).await, ids);
    assert_eq!(workers.buffered_bytes(), 0);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn every_200_is_stored_and_no_503_is_under_concurrent_requests_and_failures() {
    let (_dir, location) = location("http-noloss");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    let app = app(&workers);
    let (first, mut acked) = export(0, 2);
    assert_eq!(post(&app, first).await, StatusCode::OK);
    let mut refused = 0;
    for round in 0..9u64 {
        let lock = match round % 3 {
            2 => match Locked::new(table_dir(&location).join(DAY), 0o555) {
                Some(lock) => Some(lock),
                None => return,
            },
            _ => None,
        };
        let requests: Vec<_> = (0..6)
            .map(|i| {
                let (request, ids) = export(1 + round * 6 + i, 8);
                let app = app.clone();
                tokio::spawn(async move { (post(&app, request).await, ids) })
            })
            .collect();
        for request in requests {
            match request.await.unwrap() {
                (StatusCode::OK, ids) => acked.extend(ids),
                (StatusCode::SERVICE_UNAVAILABLE, _) if lock.is_some() => refused += 1,
                (status, _) => panic!("round {round}: {status}"),
            }
        }
    }
    acked.sort();
    assert_eq!(refused, 3 * 6);
    assert_eq!(acked.len(), 2 + 6 * 6 * 8);
    assert_eq!(trace_ids(&writer).await, acked);
    assert_eq!(workers.buffered_bytes(), 0);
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

/// Statuses left by a failed cleanup of a commit that was archived since are not restored again.
#[tokio::test(flavor = "multi_thread")]
async fn the_active_timeline_is_archived_and_its_leftover_statuses_add_no_rows() {
    let (_dir, location) = location("archival");
    let staged = table_dir(&location).join(".hoodie/.spurdb-staged");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    let first = staged.join(writer.open_instant());
    let mut leftover = None;
    for i in 0..32 {
        write(&workers, vec![span(&format!("{i:02}"), 0)]).await;
        if i == 0 {
            let status = files_ending(&first, ".json").remove(0);
            leftover = Some((status.clone(), std::fs::read(status).unwrap()));
        }
        writer.commit_pending().await.unwrap();
    }
    assert!(timeline(&location, ".commit") <= 30);
    assert_eq!(stored_ids(&writer).await.len(), 32);
    drop((writer, workers));
    let (status, bytes) = leftover.unwrap();
    std::fs::create_dir_all(&first).unwrap();
    std::fs::write(status, bytes).unwrap();
    let committed = data_files(&location);
    let (writer, _workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    assert_eq!(stored_ids(&writer).await.len(), 32);
    assert_eq!(data_files(&location), committed);
    assert_eq!(files_under(&staged), 0);
}

async fn stored_ids(writer: &HudiWriter) -> Vec<String> {
    let mut ids = strings(&writer.read_all().await.unwrap(), "span_id");
    ids.sort();
    ids
}

#[tokio::test(flavor = "multi_thread")]
async fn an_acked_span_whose_instant_was_rolled_back_is_restored_once_at_restart() {
    let (_dir, location) = location("rolled-back");
    {
        let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        write(&workers, vec![span("0", 0)]).await;
        writer.commit_pending().await.unwrap();
        let instant = writer.open_instant();
        let mut other = hudi_core::table::Table::new(&location.path())
            .await
            .unwrap();
        assert!(other.rollback(&instant).await.unwrap());
        write(&workers, vec![span("a", 0), span("b", 1)]).await;
        let error = writer.commit_pending().await.unwrap_err().to_string();
        assert!(error.contains(&instant), "{error}");
        assert_eq!(stored_ids(&writer).await, ["0"]);
        let refused = try_write(&workers, "c").await.unwrap_err().to_string();
        assert!(refused.contains("another writer"), "{refused}");
    }
    for restart in 1..=2 {
        let (writer, _workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        assert_eq!(
            stored_ids(&writer).await,
            ["0", "a", "b"],
            "restart {restart}"
        );
        let batches = writer.read_all().await.unwrap();
        assert_eq!(
            rows(&batches, &["_hoodie_record_key", "date"])[1..],
            [
                ["trace_id:trace,span_id:a", "2026-02-10"],
                ["trace_id:trace,span_id:b", "2026-02-11"]
            ]
        );
        // `0` and the restored `a`; the rolled back file of `a` is gone.
        assert_eq!(data_files(&location).len(), 2, "restart {restart}");
        assert_eq!(
            files_under(&table_dir(&location).join(".hoodie/.spurdb-staged")),
            0
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn acked_files_that_another_writer_deleted_do_not_keep_the_writer_from_starting() {
    let (_dir, location) = location("deleted");
    {
        let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        write(&workers, vec![span("0", 0)]).await;
        writer.commit_pending().await.unwrap();
        write(&workers, vec![span("a", 0)]).await;
        let mut other = hudi_core::table::Table::new(&location.path())
            .await
            .unwrap();
        assert!(other.rollback(&writer.open_instant()).await.unwrap());
        assert_eq!(data_files(&location).len(), 1);
        writer.commit_pending().await.unwrap_err();
    }
    let staged = table_dir(&location).join(".hoodie/.spurdb-staged");
    assert_eq!(files_under(&staged), 1);
    for (id, stored) in [("b", vec!["0", "b"]), ("c", vec!["0", "b", "c"])] {
        let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        assert_eq!(files_under(&staged), 0);
        write(&workers, vec![span(id, 0)]).await;
        writer.commit_pending().await.unwrap();
        assert_eq!(stored_ids(&writer).await, stored);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_that_stores_the_maps_as_lists_is_refused_before_anything_is_written() {
    use arrow59::datatypes::{DataType, Field, Schema};
    use hudi_core::write::{CommitOptions, WriteOperationType};
    let (_dir, location) = location("list-maps");
    let (writer, _workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    writer.close().await.unwrap();
    let table = hudi_core::table::Table::new(&location.path())
        .await
        .unwrap();
    let entry = DataType::Struct(
        vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, true),
        ]
        .into(),
    );
    let stored = table.get_schema().await.unwrap();
    let fields = stored.fields().iter().map(|field| {
        let list = DataType::List(Arc::new(Field::new("element", entry.clone(), false)));
        match field.data_type() {
            DataType::Map(..) => Arc::new(Field::new(field.name(), list, true)),
            _ => field.clone(),
        }
    });
    let schema = Schema::new(fields.collect::<Vec<_>>());
    // hudi-rs refuses to change a committed map column to a list, so this must be the first commit.
    let timeline = table_dir(&location).join(".hoodie/timeline");
    std::fs::remove_dir_all(&timeline).unwrap();
    std::fs::create_dir_all(timeline.join("history")).unwrap();
    let mut table = hudi_core::table::Table::new(&location.path())
        .await
        .unwrap();
    let instant = table
        .start_commit(WriteOperationType::BulkInsert)
        .await
        .unwrap();
    table
        .commit(&instant, vec![], &schema, &CommitOptions::new())
        .await
        .unwrap();
    drop(table);

    let before = files_under(&table_dir(&location));
    let refused = open(&location, Compression::Zstd(None)).await.map(|_| ());
    let refused = refused.unwrap_err().to_string();
    assert!(refused.contains("column metadata is List"), "{refused}");
    assert_eq!(files_under(&table_dir(&location)), before);
}

async fn health(workers: &Workers) -> (StatusCode, String) {
    let request = Request::get("/health").body(Body::empty()).unwrap();
    let response = app(workers).oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test(flavor = "multi_thread")]
async fn health_fails_with_the_cause_once_the_writer_has_stopped() {
    use std::sync::atomic::Ordering::Release;
    let (_dir, location) = location("health-lost");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    let instant = writer.open_instant();
    let mut other = hudi_core::table::Table::new(&location.path())
        .await
        .unwrap();
    assert!(other.rollback(&instant).await.unwrap());
    write(&workers, vec![span("a", 0)]).await;
    assert_eq!(health(&workers).await.0, StatusCode::OK);
    writer.commit_pending().await.unwrap_err();
    let (status, body) = health(&workers).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("another writer"), "{body}");
    assert!(body.contains(&instant), "{body}");

    let (_dir, location) = self::location("health-panic");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    write(&workers, vec![span("a", 0)]).await;
    writer.staging().hooks().panic_in_seal.store(true, Release);
    writer.commit_pending().await.unwrap_err();
    let (status, body) = health(&workers).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.contains("commit task stopped"), "{body}");
}

/// Every flush adds file groups without an index lookup, which is what a bulk insert is.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_is_recorded_as_a_bulk_insert() {
    let (_dir, location) = location("operation");
    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    write(&workers, vec![span("a", 0)]).await;
    writer.commit_pending().await.unwrap();
    let commit = files_ending(&table_dir(&location).join(".hoodie/timeline"), ".commit").remove(0);
    let metadata = hudi_core::metadata::commit::HoodieCommitMetadata::from_avro_bytes(
        &std::fs::read(commit).unwrap(),
    )
    .unwrap();
    assert_eq!(metadata.operation_type.as_deref(), Some("BULK_INSERT"));
}

/// A write left behind may be only half begun, record no operation, or replace the whole table.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_write_of_another_engine_is_rolled_back_and_changes_no_row() {
    let overwrite = hudi_core::metadata::commit::HoodieCommitMetadata {
        operation_type: Some("INSERT_OVERWRITE_TABLE".into()),
        ..Default::default()
    };
    let overwrite = overwrite.to_avro_bytes().unwrap();
    for (action, inflight) in [
        ("commit", None),
        ("commit", Some(("inflight", vec![]))),
        ("replacecommit", Some(("replacecommit.inflight", overwrite))),
    ] {
        let (_dir, location) = location("foreign");
        {
            let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
            write(&workers, vec![span("a", 0)]).await;
            writer.commit_pending().await.unwrap();
        }
        let timeline = table_dir(&location).join(".hoodie/timeline");
        let instant = "20990101000000000";
        let requested = timeline.join(format!("{instant}.{action}.requested"));
        std::fs::write(&requested, "").unwrap();
        if let Some((state, metadata)) = inflight {
            std::fs::write(timeline.join(format!("{instant}.{state}")), metadata).unwrap();
        }
        let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        assert_eq!(span_ids(&writer).await, ["a"], "{action}");
        assert!(!requested.exists(), "{action}");
        write(&workers, vec![span("b", 0)]).await;
        writer.commit_pending().await.unwrap();
        assert_eq!(span_ids(&writer).await, ["a", "b"], "{action}");
    }
}

/// As if a restart stopped after it committed the copies and before it cleaned up.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_that_was_cut_short_is_not_repeated() {
    let (_dir, location) = location("restore-twice");
    let (data, statuses) = (
        table_dir(&location).join(DAY),
        table_dir(&location).join(".hoodie/.spurdb-staged"),
    );
    let saved;
    {
        let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        write(&workers, vec![span("0", 0)]).await;
        writer.commit_pending().await.unwrap();
        let committed = files_ending(&data, ".parquet");
        let instant = writer.open_instant();
        let mut other = hudi_core::table::Table::new(&location.path())
            .await
            .unwrap();
        assert!(other.rollback(&instant).await.unwrap());
        write(&workers, vec![span("a", 0)]).await;
        let status = files_ending(&statuses.join(&instant), ".json").remove(0);
        let mut files = files_ending(&data, ".parquet");
        files.retain(|file| !committed.contains(file));
        let file = files.remove(0);
        saved = [status, file].map(|path| (std::fs::read(&path).unwrap(), path));
    }
    drop(open(&location, Compression::Zstd(None)).await.unwrap());
    for (bytes, path) in &saved {
        assert!(!path.exists());
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
    let (writer, _workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    assert_eq!(stored_ids(&writer).await, ["0", "a"]);
    assert_eq!(data_files(&location).len(), 2);
    assert_eq!(files_under(&statuses), 0);
}
