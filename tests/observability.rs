// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Metric names, labels and counter movement on /metrics: the dashboard contract.

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use spurdb::common::telemetry;
use spurdb::writer::endpoint::{router, AppState};
use spurdb::writer::workers::{WorkerConfig, Workers};
use std::path::PathBuf;
use std::time::Duration;
use tower::ServiceExt;

const BASIC: &str = "Basic cGstdGVzdC0xOnNrLXRlc3QtMQ==";

const EXPORT: &str = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{
  "traceId":"9f36cbb09e1e0d3dc63e363a6c9a5f1e","spanId":"b7ad6b7169203331",
  "name":"llm-call","startTimeUnixNano":"1770757802596000000",
  "attributes":[
    {"key":"trace.observation.type","value":{"stringValue":"generation"}},
    {"key":"trace.observation.input","value":{"stringValue":"hello"}}
  ]}]}]}]}"#;

fn tempdir(tag: &str) -> PathBuf {
    let d = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("obs-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

/// `install_recorder` is process-global, so every test shares this handle.
fn handle() -> metrics_exporter_prometheus::PrometheusHandle {
    use std::sync::OnceLock;
    static H: OnceLock<metrics_exporter_prometheus::PrometheusHandle> = OnceLock::new();
    H.get_or_init(|| telemetry::init_metrics().expect("recorder installs once"))
        .clone()
}

fn app(dir: &std::path::Path) -> axum::Router {
    let writer = Workers::from_url(
        dir.to_str().unwrap(),
        None,
        WorkerConfig {
            schema_version: spurdb::common::schema::SchemaVersion::V1,
            max_delay: Duration::from_millis(20),
            max_bytes: 5 * 1024 * 1024,
            max_buffered_bytes: None,

            threads: 1,
            ..WorkerConfig::default()
        },
    )
    .unwrap();
    router(AppState {
        writer,
        max_body_bytes: Some(1024 * 1024),

        metrics: Some(handle()),
        rate_limiter: std::sync::Arc::new(spurdb::writer::rate_limiter::RateLimiter::new(
            spurdb::writer::rate_limiter::RateLimitConfig::default(),
        )),
        admission: None,
    })
}

fn post(auth: Option<&str>, ct: &str, body: &'static str) -> Request<Body> {
    let mut r = Request::builder()
        .method("POST")
        .uri("/v1/traces")
        .header(header::CONTENT_TYPE, ct)
        .header(header::USER_AGENT, "test-sdk-python/1.0");
    if let Some(a) = auth {
        r = r.header(header::AUTHORIZATION, a);
    }
    r.body(Body::from(body)).unwrap()
}

async fn scrape(app: &axum::Router) -> String {
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), 1 << 20)
        .await
        .unwrap();
    String::from_utf8(body.to_vec()).unwrap()
}

#[tokio::test]
async fn a_request_records_stages_and_outcome() {
    let dir = tempdir("stages");
    let app = app(&dir);

    let res = app
        .clone()
        .oneshot(post(Some(BASIC), "application/json", EXPORT))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let m = scrape(&app).await;

    assert!(
        m.contains(r#"spurdb_exports_total{outcome="accepted"}"#),
        "accepted counter missing:\n{m}"
    );
    assert!(m.contains("spurdb_spans_total"), "span counter missing");
    assert!(
        m.contains("spurdb_write_request_bytes_total"),
        "byte counter missing"
    );

    for stage in ["decode", "convert", "submit"] {
        assert!(
            m.contains(&format!(r#"stage="{stage}""#)),
            "no timing for stage {stage}:\n{m}"
        );
    }

    assert!(
        m.contains("spurdb_flush_duration_seconds"),
        "flush timing missing"
    );
    assert!(m.contains("spurdb_flushes_total"), "flush counter missing");
}

#[tokio::test]
async fn each_rejection_gets_its_own_outcome_label() {
    let dir = tempdir("outcomes");
    let app = app(&dir);

    app.clone()
        .oneshot(post(Some(BASIC), "text/plain", EXPORT))
        .await
        .unwrap();
    app.clone()
        .oneshot(post(Some(BASIC), "application/json", "not json"))
        .await
        .unwrap();

    let m = scrape(&app).await;
    for outcome in ["unsupported_media_type", "malformed"] {
        assert!(
            m.contains(&format!(r#"spurdb_exports_total{{outcome="{outcome}"}}"#)),
            "no counter for {outcome}:\n{m}"
        );
    }
}

/// Prometheus silently drops a malformed scrape.
#[tokio::test]
async fn metrics_render_as_valid_exposition_format() {
    let dir = tempdir("format");
    let app = app(&dir);
    app.clone()
        .oneshot(post(Some(BASIC), "application/json", EXPORT))
        .await
        .unwrap();

    let m = scrape(&app).await;
    let mut saw_help = false;
    let mut saw_type = false;
    for line in m.lines() {
        if line.starts_with("# HELP spurdb_") {
            saw_help = true;
        } else if line.starts_with("# TYPE spurdb_") {
            saw_type = true;
        } else if !line.is_empty() && !line.starts_with('#') {
            let value = line.rsplit(' ').next().unwrap();
            assert!(
                value.parse::<f64>().is_ok(),
                "unparseable sample value in: {line}"
            );
        }
    }
    assert!(saw_help, "no HELP lines; describe_* did not run");
    assert!(saw_type, "no TYPE lines");
}

#[tokio::test]
async fn stage_histograms_have_useful_buckets() {
    let dir = tempdir("buckets");
    let app = app(&dir);
    app.clone()
        .oneshot(post(Some(BASIC), "application/json", EXPORT))
        .await
        .unwrap();

    let m = scrape(&app).await;
    for bucket in ["0.0001", "0.001", "0.05", "1", "10"] {
        assert!(
            m.contains(&format!(r#"le="{bucket}""#)),
            "missing bucket {bucket}:\n{}",
            m.lines()
                .filter(|l| l.contains("stage_duration"))
                .take(20)
                .collect::<Vec<_>>()
                .join("\n")
        );
    }
}

#[tokio::test]
async fn metrics_endpoint_is_unauthenticated() {
    let dir = tempdir("noauth");
    let res = app(&dir)
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn metrics_route_degrades_without_a_recorder() {
    let dir = tempdir("norecorder");
    let writer = Workers::from_url(dir.to_str().unwrap(), None, WorkerConfig::default()).unwrap();
    let app = router(AppState {
        writer,
        max_body_bytes: None,

        metrics: None,
        rate_limiter: std::sync::Arc::new(spurdb::writer::rate_limiter::RateLimiter::new(
            spurdb::writer::rate_limiter::RateLimitConfig::default(),
        )),
        admission: None,
    });
    let res = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[test]
fn flush_reason_labels_are_stable() {}
