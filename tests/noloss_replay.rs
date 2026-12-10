// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! No accepted span is lost while faults fire at decode, encode and PUT.
//! Duplicates are fine (at-least-once); gaps are not.
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use arrow::array::{Array, StringArray};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use spurdb::writer::endpoint::{router, AppState};
use spurdb::writer::workers::{WorkerConfig, Workers};
use tower::ServiceExt;

const PUBLIC: &str = "pk-test-replay";
const SECRET: &str = "sk-test-replay";

fn tempdir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "spurdb-noloss-{tag}-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn landed(dir: &Path) -> BTreeSet<u128> {
    let mut seen = BTreeSet::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
                continue;
            }
            if p.extension().and_then(|s| s.to_str()) != Some("parquet") {
                continue;
            }
            let Ok(file) = std::fs::File::open(&p) else {
                continue;
            };
            let Ok(builder) = ParquetRecordBatchReaderBuilder::try_new(file) else {
                continue;
            };
            let Ok(reader) = builder.build() else {
                continue;
            };
            for batch in reader.flatten() {
                let Some(col) = batch.column_by_name("trace_id") else {
                    continue;
                };
                let Some(ids) = col.as_any().downcast_ref::<StringArray>() else {
                    continue;
                };
                for k in 0..ids.len() {
                    if ids.is_null(k) {
                        continue;
                    }
                    if let Ok(n) = u128::from_str_radix(ids.value(k), 16) {
                        seen.insert(n);
                    }
                }
            }
        }
    }
    seen
}

fn app(dir: &Path) -> axum::Router {
    let writer = Workers::from_url(
        dir.to_str().unwrap(),
        None,
        WorkerConfig {
            schema_version: spurdb::common::schema::SchemaVersion::V1,
            max_delay: Duration::from_millis(20),
            max_bytes: 256 * 1024,
            max_buffered_bytes: None,

            threads: 1,
            ..WorkerConfig::default()
        },
    )
    .unwrap();
    router(AppState {
        writer,
        max_body_bytes: Some(8 * 1024 * 1024),

        metrics: None,
        rate_limiter: std::sync::Arc::new(spurdb::writer::rate_limiter::RateLimiter::new(
            spurdb::writer::rate_limiter::RateLimitConfig {
                per_second: 1_000_000.0,
                burst: 2_000_000.0,
            },
        )),
        admission: None,
    })
}

/// Ignored: `SPURDB_DEBUG_FAILURE_INJECTION` is process-wide. Run as
/// `SPURDB_DEBUG_FAILURE_INJECTION=encode:0.15,put:0.15 cargo test --test noloss_replay -- --ignored`.
#[tokio::test]
#[ignore]
async fn every_accepted_span_reaches_storage_under_injected_faults() {
    let faults = std::env::var("SPURDB_DEBUG_FAILURE_INJECTION").unwrap_or_default();
    assert!(
        !faults.is_empty() && faults != "off",
        "set SPURDB_DEBUG_FAILURE_INJECTION before running this; a clean run proves nothing"
    );

    let dir = tempdir("gate");
    // A 200 must mean durable, or the no-loss property is untestable.
    let app = app(&dir);

    let mut accepted: BTreeSet<u128> = BTreeSet::new();
    let mut rejected = 0usize;
    let (agents, passes, batch) = (4usize, 25u64, 20usize);

    for seq in 0..passes {
        for agent in 0..agents {
            let body = spurdb::writer::bench_payload::export_body(agent, seq, batch, 0);
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/traces")
                        .header("content-type", "application/json")
                        .header(
                            "authorization",
                            format!("Basic {}", base64_encode(&format!("{PUBLIC}:{SECRET}"))),
                        )
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();

            if res.status() == StatusCode::OK {
                for i in 0..batch {
                    accepted.insert(((agent as u128) << 96 | (seq as u128) << 32 | i as u128) + 1);
                }
            } else {
                rejected += 1;
            }
        }
    }

    tokio::time::sleep(Duration::from_millis(500)).await;

    let stored = landed(&dir);
    let missing: Vec<_> = accepted.difference(&stored).take(10).collect();

    println!(
        "accepted {} spans, rejected {rejected} exports, stored {} distinct, missing {}",
        accepted.len(),
        stored.len(),
        accepted.difference(&stored).count()
    );

    assert!(
        rejected > 0,
        "no export was rejected, so no fault reached the handler -- \
         raise SPURDB_DEBUG_FAILURE_INJECTION or the run proves nothing"
    );
    assert!(
        missing.is_empty(),
        "{} accepted spans never reached storage; first few: {missing:?}",
        accepted.difference(&stored).count()
    );
}

fn base64_encode(s: &str) -> String {
    const T: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let b = s.as_bytes();
    let mut out = String::new();
    for c in b.chunks(3) {
        let n = (c[0] as u32) << 16
            | (*c.get(1).unwrap_or(&0) as u32) << 8
            | (*c.get(2).unwrap_or(&0) as u32);
        out.push(T[(n >> 18 & 63) as usize] as char);
        out.push(T[(n >> 12 & 63) as usize] as char);
        out.push(if c.len() > 1 {
            T[(n >> 6 & 63) as usize] as char
        } else {
            '='
        });
        out.push(if c.len() > 2 {
            T[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}
