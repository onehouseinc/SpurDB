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
use spurdb::common::schema::SchemaVersion;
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

async fn open(
    location: &TableLocation,
    compression: Compression,
) -> Result<(Arc<HudiWriter>, Workers), SinkError> {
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

#[tokio::test(flavor = "multi_thread")]
async fn a_map_is_stored_as_its_entries_and_a_missing_map_as_null() {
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
    for batch in writer.read_all().await.unwrap() {
        let attributes = batch.column_by_name("attributes").unwrap().as_list::<i32>();
        let span_ids = strings(std::slice::from_ref(&batch), "span_id");
        for (row, id) in span_ids.into_iter().enumerate() {
            let entries = attributes.is_valid(row).then(|| {
                let entries = attributes.value(row);
                let column = |name: &str| {
                    let values = entries.as_struct().column_by_name(name).unwrap();
                    let values = arrow::compute::cast(values, &DataType::Utf8).unwrap();
                    let values = values.as_string::<i32>();
                    (0..values.len())
                        .map(|i| values.value(i).to_string())
                        .collect::<Vec<_>>()
                };
                column("key")
                    .into_iter()
                    .zip(column("value"))
                    .collect::<Vec<_>>()
            });
            stored.push((id, entries));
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
    let mut ids = strings(&writer.read_all().await.unwrap(), "span_id");
    ids.sort();
    ids
}

fn timeline(location: &TableLocation, suffix: &str) -> usize {
    files_ending(&table_dir(location).join(".hoodie/timeline"), suffix).len()
}

const DAY: &str = "date=2026-02-10";

/// Fails before the instant is requested (timeline locked) and after (day folder locked).
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_commit_is_not_acked_and_its_retry_stores_the_span_once() {
    for (tag, locked, rollbacks) in [("fence", ".hoodie/timeline", 0), ("data", DAY, 1)] {
        let (_dir, location) = location(tag);
        let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        write(&workers, vec![span("a", 0)]).await;

        let Some(lock) = Locked::new(table_dir(&location).join(locked), 0o555) else {
            return;
        };
        let refused = try_write(&workers, "b").await;
        drop(lock);
        assert!(
            matches!(refused, Err(SinkError::Flush(_))),
            "{tag}: {refused:?}"
        );
        assert_eq!(span_ids(&writer).await, ["a"], "{tag}");
        assert_eq!(workers.buffered_bytes(), 0, "{tag}");

        try_write(&workers, "b").await.unwrap();
        assert_eq!(span_ids(&writer).await, ["a", "b"], "{tag}");
        assert_eq!(timeline(&location, ".rollback"), rollbacks, "{tag}");
        assert_eq!(timeline(&location, ".commit"), 2, "{tag}");
        let files = files_ending(&table_dir(&location).join(DAY), ".parquet");
        assert_eq!(files.len(), 2, "{tag}: {files:?}");
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_writer_rolls_back_the_commit_its_predecessor_left_pending() {
    let (_dir, location) = location("pending");
    {
        let (_writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        write(&workers, vec![span("a", 0)]).await;
        let Some(_lock) = Locked::new(table_dir(&location).join(DAY), 0o555) else {
            return;
        };
        try_write(&workers, "lost").await.unwrap_err();
    }
    // Requested and never completed: what a writer killed mid-commit leaves behind.
    assert_eq!(timeline(&location, ".commit.requested"), 2);
    assert_eq!(timeline(&location, ".commit"), 1);

    let (writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
    assert_eq!(span_ids(&writer).await, ["a"]);
    try_write(&workers, "b").await.unwrap();
    assert_eq!(span_ids(&writer).await, ["a", "b"]);
    assert_eq!(timeline(&location, ".rollback"), 1);
    assert_eq!(timeline(&location, ".commit.requested"), 2);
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
    let mut ids = strings(&writer.read_all().await.unwrap(), "trace_id");
    ids.sort();
    ids
}

#[tokio::test(flavor = "multi_thread")]
async fn an_http_200_means_the_spans_are_committed_and_survive_a_restart() {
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
    }
    let (writer, _workers) = open(&location, Compression::Zstd(None)).await.unwrap();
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

#[cfg(feature = "duckdb-engine")]
mod reads {
    use super::*;
    use arrow::array::MapArray;
    use futures::TryStreamExt;
    use spurdb::query_service::duckdb_engine::{DuckDbEngine, Source};
    use spurdb::query_service::QueryEngine;

    async fn engine(
        location: &TableLocation,
    ) -> Result<DuckDbEngine, spurdb::query_service::ReadError> {
        DuckDbEngine::new(Source::Hudi {
            location: location.local_path().unwrap(),
        })
        .await
    }

    async fn query(engine: &DuckDbEngine, sql: &str) -> Vec<RecordBatch> {
        engine
            .query(sql)
            .await
            .expect("query")
            .batches
            .try_collect()
            .await
            .expect("stream")
    }

    fn attributes(batches: &[RecordBatch], span_id: &str) -> Vec<(String, String)> {
        for batch in batches {
            let ids = strings(std::slice::from_ref(batch), "span_id");
            let Some(row) = ids.iter().position(|id| id == span_id) else {
                continue;
            };
            let map = batch
                .column_by_name("attributes")
                .unwrap()
                .as_any()
                .downcast_ref::<MapArray>()
                .expect("attributes is a MAP");
            let entries = map.value(row);
            let keys = arrow::compute::cast(entries.column(0), &DataType::Utf8).unwrap();
            let values = arrow::compute::cast(entries.column(1), &DataType::Utf8).unwrap();
            let (keys, values) = (keys.as_string::<i32>(), values.as_string::<i32>());
            return (0..keys.len())
                .map(|i| (keys.value(i).to_string(), values.value(i).to_string()))
                .collect();
        }
        panic!("no span {span_id}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_query_service_reads_committed_spans_with_maps_restored() {
        let (_dir, location) = location("read");
        let (_writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        let empty = engine(&location)
            .await
            .expect("engine on a table with no commit");
        let empty_schema = query(&empty, "SELECT * FROM traces").await;
        assert!(empty_schema.iter().all(|b| b.num_rows() == 0));
        let shape = empty
            .query("SELECT * FROM traces")
            .await
            .expect("query")
            .schema;

        write(&workers, vec![span("a", 0), span("b", 1)]).await;
        let engine = engine(&location).await.expect("engine");
        let result = engine.query("SELECT * FROM traces").await.expect("query");
        assert_eq!(
            result.schema.fields(),
            shape.fields(),
            "a committed table has the same columns and types as an empty one"
        );
        let batches: Vec<RecordBatch> = result.batches.try_collect().await.expect("stream");
        assert_eq!(
            rows(&batches, &["span_id"]),
            vec![vec!["a".to_string()], vec!["b".to_string()]]
        );
        assert!(batches[0]
            .schema()
            .field_with_name("_hoodie_record_key")
            .is_err());
        let attrs = attributes(&batches, "a");
        assert!(
            attrs.contains(&("http.route".to_string(), "/a".to_string())),
            "{attrs:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_query_service_picks_up_a_later_commit() {
        let (_dir, location) = location("read-later");
        let (_writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        write(&workers, vec![span("a", 0)]).await;
        let engine = engine(&location).await.expect("engine");
        assert_eq!(
            rows(
                &query(&engine, "SELECT span_id FROM traces").await,
                &["span_id"]
            )
            .len(),
            1
        );
        write(&workers, vec![span("b", 0)]).await;
        tokio::time::timeout(Duration::from_secs(30), async {
            while query(&engine, "SELECT span_id FROM traces")
                .await
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>()
                != 2
            {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("background refresh must publish the new commit");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_query_service_refuses_another_schema_version() {
        let (_dir, location) = location("read-version");
        let (_writer, workers) = open(&location, Compression::Zstd(None)).await.unwrap();
        write(&workers, vec![span("a", 0)]).await;
        let path = table_dir(&location).join(".hoodie/hoodie.properties");
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("spurdb.schema-version=V1"), "{text}");
        std::fs::write(
            &path,
            text.replace("spurdb.schema-version=V1", "spurdb.schema-version=V2"),
        )
        .unwrap();
        let err = engine(&location).await.err().expect("refused");
        assert!(format!("{err:?}").contains("schema version"), "{err:?}");
    }
}
