// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `spurdb_buffered_records` at scrape time. Own binary: the gauge is process-global.

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use spurdb::writer::endpoint::{router, AppState};
use spurdb::writer::workers::{WorkerConfig, Workers};
use std::time::Duration;
use tower::ServiceExt;

const BASIC: &str = "Basic cGstdGVzdC0xOnNrLXRlc3QtMQ==";

const EXPORT: &str = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[
  {"traceId":"9f36cbb09e1e0d3dc63e363a6c9a5f1e","spanId":"b7ad6b7169203331",
   "name":"a","startTimeUnixNano":"1770757802596000000"},
  {"traceId":"9f36cbb09e1e0d3dc63e363a6c9a5f1e","spanId":"b7ad6b7169203332",
   "name":"b","startTimeUnixNano":"1770757802596000000"}]}]}]}"#;

async fn scrape(app: &axum::Router) -> f64 {
    let res = app
        .clone()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), 1 << 20)
        .await
        .unwrap();
    let m = String::from_utf8(body.to_vec()).unwrap();
    m.lines()
        .find_map(|l| l.strip_prefix("spurdb_buffered_records "))
        .unwrap_or_else(|| panic!("spurdb_buffered_records absent:\n{m}"))
        .parse()
        .unwrap()
}

#[tokio::test]
async fn buffered_records_tracks_the_batcher() {
    let metrics = spurdb::common::telemetry::init_metrics().unwrap();
    check(metrics).await;
}

async fn check(metrics: metrics_exporter_prometheus::PrometheusHandle) {
    let case = "traces";
    let i = 0;
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("buffered-records-{}-{i}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let writer = Workers::from_url(
        dir.to_str().unwrap(),
        None,
        WorkerConfig {
            schema_version: spurdb::common::schema::SchemaVersion::V1,
            max_delay: Duration::from_secs(600),
            max_bytes: 5 * 1024 * 1024,
            max_buffered_bytes: None,

            threads: 1,
            ..WorkerConfig::default()
        },
    )
    .unwrap();
    let app = router(AppState {
        writer: writer.clone(),
        max_body_bytes: Some(1024 * 1024),

        metrics: Some(metrics),
        rate_limiter: std::sync::Arc::new(spurdb::writer::rate_limiter::RateLimiter::new(
            spurdb::writer::rate_limiter::RateLimitConfig::default(),
        )),
        admission: None,
    });

    assert_eq!(scrape(&app).await, 0.0, "{case}");

    let request_app = app.clone();
    let request = tokio::spawn(async move {
        request_app
            .oneshot(
                Request::post("/v1/traces")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::AUTHORIZATION, BASIC)
                    .body(Body::from(EXPORT))
                    .unwrap(),
            )
            .await
            .unwrap()
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while scrape(&app).await != 2.0 {
            assert!(
                !request.is_finished(),
                "{case}: request must wait for its flush"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("request must buffer two spans");
    assert!(
        !request.is_finished(),
        "{case}: buffered records must not be acknowledged"
    );

    writer.drain().await.unwrap();
    assert_eq!(request.await.unwrap().status(), StatusCode::OK);
    assert_eq!(scrape(&app).await, 0.0, "{case}: flush drains it");
}
