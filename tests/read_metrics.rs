// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

#![cfg(feature = "read")]

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::CommandStatementQuery;
use arrow_flight::FlightDescriptor;
use spurdb::query_service::execution_limits::Limits;
use spurdb::query_service::flight_sql_service::ReadService;
use spurdb::query_service::{metrics, QueryEngine, QueryResult, ReadError};

struct NoEngine;

#[async_trait::async_trait]
impl QueryEngine for NoEngine {
    async fn schema(&self, _: &str) -> Result<SchemaRef, ReadError> {
        unreachable!("a rejected query never reaches the engine")
    }
    async fn query(&self, _: &str) -> Result<QueryResult, ReadError> {
        unreachable!()
    }
    async fn explain(&self, _: &str) -> Result<String, ReadError> {
        unreachable!()
    }
}

// The one test in this binary: init_metrics installs the process-global recorder.
#[tokio::test]
async fn health_is_ok_and_metrics_show_a_counted_query() {
    use base64::Engine;
    let handle = spurdb::common::telemetry::init_metrics().expect("recorder");
    let svc = ReadService::new(Arc::new(NoEngine), Limits::default());
    let app = metrics::router(handle, svc.active_probe());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });

    let mut req = tonic::Request::new(FlightDescriptor::default());
    let b64 = base64::engine::general_purpose::STANDARD.encode("pk:sk");
    req.metadata_mut()
        .insert("authorization", format!("Basic {b64}").parse().unwrap());
    let q = CommandStatementQuery {
        query: "COPY traces TO '/tmp/x.csv'".into(),
        transaction_id: None,
    };
    svc.get_flight_info_statement(q, req).await.unwrap_err();

    metrics::record_query("query", "ok", 45.0);
    let health = reqwest::get(format!("{base}/health")).await.unwrap();
    assert_eq!(health.status(), 200);
    assert_eq!(health.text().await.unwrap(), "ok");
    let body = reqwest::get(format!("{base}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        body.contains(r#"spurdb_read_queries_total{kind="query",outcome="rejected"} 1"#),
        "{body}"
    );
    assert!(body.contains("spurdb_read_active_queries 0"), "{body}");
    assert!(
        body.contains(r#"spurdb_read_query_seconds_bucket{kind="query",outcome="ok",le="120"}"#),
        "{body}"
    );
    assert!(
        !body
            .contains(r#"spurdb_read_query_seconds_bucket{kind="query",outcome="unauthenticated""#),
        "{body}"
    );
    assert!(
        !body.contains(r#"spurdb_stage_duration_seconds_bucket{stage="decode",le="120""#),
        "write buckets must not change"
    );
}
