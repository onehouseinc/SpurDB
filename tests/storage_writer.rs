// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use object_store::path::Path;
use object_store::ObjectStoreExt;
use spurdb::common::error::SinkError;
use spurdb::writer::local_storage::LocalStorage;
use spurdb::writer::object_storage::ObjectStorage;
use spurdb::writer::otlp::Span;
use spurdb::writer::storage_writer::StorageWriter;
use spurdb::writer::workers::SpanWrite;
use spurdb::writer::workers::{WorkerConfig, Workers};

#[tokio::test]
async fn cloud_storage_uses_the_prefix_and_preserves_create_only_writes() {
    let store = Arc::new(object_store::memory::InMemory::new());
    let storage: Arc<dyn StorageWriter> =
        Arc::new(ObjectStorage::with_store(store.clone(), Path::from("run")));
    storage
        .write("traces/file.parquet", vec![1, 2, 3])
        .await
        .unwrap();
    assert!(storage.write("traces/file.parquet", vec![9]).await.is_err());
    let data = store
        .get(&Path::from("run/traces/file.parquet"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(data.as_ref(), &[1, 2, 3]);
}

#[tokio::test]
async fn local_storage_publishes_the_file_without_a_temporary_file_left_over() {
    let root = std::env::temp_dir().join(format!(
        "spurdb-local-storage-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let storage: Arc<dyn StorageWriter> = Arc::new(LocalStorage::new(&root));
    storage
        .write("traces/file.parquet", vec![1, 2, 3])
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(root.join("traces/file.parquet")).unwrap(),
        [1, 2, 3]
    );
    assert!(!root.join("traces/file.parquet.tmp").exists());
    std::fs::write(root.join("blocked"), b"not a directory").unwrap();
    assert!(storage
        .write("blocked/file.parquet", vec![4])
        .await
        .is_err());
    std::fs::remove_dir_all(root).unwrap();
}

struct FailingStorage;

#[async_trait::async_trait]
impl StorageWriter for FailingStorage {
    async fn write(&self, _path: &str, _bytes: Vec<u8>) -> Result<(), SinkError> {
        Err(SinkError::Storage("controlled storage failure".into()))
    }
}

#[tokio::test]
async fn workers_report_the_injected_storage_writers_failure_to_the_request() {
    let writer = Workers::with_storage(
        Arc::new(FailingStorage),
        WorkerConfig {
            threads: 1,
            max_bytes: 1,
            max_delay: Duration::from_millis(20),

            ..Default::default()
        },
    )
    .unwrap();
    let span = Span {
        trace_id: "trace".into(),
        span_id: "span".into(),
        ..Default::default()
    };
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        writer.write_spans(
            vec![span],
            SpanWrite {
                written_at_micros: 1000,
                event_bytes: 1,
                body_bytes: 64,
            },
        ),
    )
    .await
    .unwrap();
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("controlled storage failure"));
}
