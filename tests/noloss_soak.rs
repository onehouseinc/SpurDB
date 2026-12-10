// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The `noloss_replay` property on real trace payloads. Ignored; run as
//! `SPURDB_DEBUG_FAILURE_INJECTION=encode:0.10,put:0.10 SOAK_CORPUS=/path/to/all-traces.jsonl SOAK_SECS=120 \`
//! `cargo test --test noloss_soak -- --ignored --nocapture`.
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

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
        "spurdb-soak-{tag}-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn stamp(body: &str, pass: u64, export: u64) -> Option<(String, Vec<u128>)> {
    use sonic_rs::JsonValueMutTrait;
    let mut v: sonic_rs::Value = sonic_rs::from_str(body).ok()?;
    let mut ids = Vec::new();
    let mut n: u64 = 0;
    let rs = v.get_mut("resourceSpans")?.as_array_mut()?;
    for r in rs.iter_mut() {
        let Some(ss) = r.get_mut("scopeSpans").and_then(|s| s.as_array_mut()) else {
            continue;
        };
        for s in ss.iter_mut() {
            let Some(spans) = s.get_mut("spans").and_then(|s| s.as_array_mut()) else {
                continue;
            };
            for sp in spans.iter_mut() {
                let id = ((pass as u128) << 96 | (export as u128) << 32 | n as u128) + 1;
                sp["traceId"] = sonic_rs::Value::from(format!("{id:032x}").as_str());
                ids.push(id);
                n += 1;
            }
        }
    }
    if ids.is_empty() {
        return None;
    }
    Some((sonic_rs::to_string(&v).ok()?, ids))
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
            let Ok(b) = ParquetRecordBatchReaderBuilder::try_new(file) else {
                continue;
            };
            let Ok(reader) = b.build() else { continue };
            for batch in reader.flatten() {
                let Some(col) = batch.column_by_name("trace_id") else {
                    continue;
                };
                let Some(ids) = col.as_any().downcast_ref::<StringArray>() else {
                    continue;
                };
                for k in 0..ids.len() {
                    if !ids.is_null(k) {
                        if let Ok(n) = u128::from_str_radix(ids.value(k), 16) {
                            seen.insert(n);
                        }
                    }
                }
            }
        }
    }
    seen
}

#[tokio::test]
#[ignore]
async fn real_corpus_soak_loses_nothing() {
    let Ok(corpus_path) = std::env::var("SOAK_CORPUS") else {
        panic!("set SOAK_CORPUS to an all-traces.jsonl corpus");
    };
    let faults = std::env::var("SPURDB_DEBUG_FAILURE_INJECTION").unwrap_or_default();
    assert!(
        !faults.is_empty() && faults != "off",
        "set SPURDB_DEBUG_FAILURE_INJECTION; a clean run proves nothing"
    );
    let secs: u64 = std::env::var("SOAK_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(120);
    let max_exports: usize = std::env::var("SOAK_EXPORTS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(256);

    let corpus = spurdb::writer::bench_payload::load_corpus(&corpus_path, max_exports)
        .unwrap_or_else(|e| panic!("load {corpus_path}: {e}"));
    assert!(!corpus.is_empty(), "corpus loaded zero exports");

    let dir = tempdir("corpus");
    let writer = Workers::from_url(
        dir.to_str().unwrap(),
        None,
        WorkerConfig {
            schema_version: spurdb::common::schema::SchemaVersion::V1,
            max_delay: Duration::from_millis(50),
            max_bytes: 4 * 1024 * 1024,
            max_buffered_bytes: None,

            threads: 2,
            ..WorkerConfig::default()
        },
    )
    .unwrap();
    let app = router(AppState {
        writer,
        max_body_bytes: Some(32 * 1024 * 1024),

        metrics: None,
        rate_limiter: std::sync::Arc::new(spurdb::writer::rate_limiter::RateLimiter::new(
            spurdb::writer::rate_limiter::RateLimitConfig {
                per_second: 1_000_000.0,
                burst: 2_000_000.0,
            },
        )),
        admission: None,
    });

    let auth = format!("Basic {}", base64_encode(&format!("{PUBLIC}:{SECRET}")));
    let mut accepted: BTreeSet<u128> = BTreeSet::new();
    let (mut sent, mut rejected, mut skipped) = (0u64, 0u64, 0u64);
    let deadline = Instant::now() + Duration::from_secs(secs);

    let mut pass = 0u64;
    while Instant::now() < deadline {
        for (e, body) in corpus.iter().enumerate() {
            if Instant::now() >= deadline {
                break;
            }
            let Some((stamped, ids)) = stamp(body, pass, e as u64) else {
                skipped += 1;
                continue;
            };
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/traces")
                        .header("content-type", "application/json")
                        .header("authorization", &auth)
                        .body(Body::from(stamped))
                        .unwrap(),
                )
                .await
                .unwrap();
            sent += 1;
            if res.status() == StatusCode::OK {
                accepted.extend(ids);
            } else {
                rejected += 1;
            }
        }
        pass += 1;
    }

    tokio::time::sleep(Duration::from_millis(1500)).await;
    let stored = landed(&dir);
    let missing = accepted.difference(&stored).count();

    println!(
        "soak {secs}s: {pass} passes, {sent} exports sent, {rejected} rejected, \
         {skipped} unparseable, {} spans accepted, {} stored, {missing} missing",
        accepted.len(),
        stored.len()
    );

    assert!(
        rejected > 0,
        "no export was rejected -- no fault reached the handler"
    );
    assert!(
        sent > corpus.len() as u64,
        "soak did not complete a full pass"
    );
    assert_eq!(missing, 0, "{missing} accepted spans never reached storage");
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
