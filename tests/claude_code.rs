// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! A Claude Code trace posted to the OTLP endpoint, committed to Iceberg and read back.

#![cfg(feature = "duckdb-engine")]

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures::TryStreamExt;
use iceberg::{NamespaceIdent, TableIdent};
use serde_json::{json, Value};
use spurdb::common::catalog::memory_catalog;
use spurdb::common::config::{CatalogKind, IcebergConfig};
use spurdb::common::schema::SchemaVersion;
use spurdb::query_service::sql_policy::validate_and_scope;
use spurdb::query_service::{duckdb_engine::DuckDbEngine, QueryEngine};
use spurdb::writer::endpoint::{router, AppState};
use spurdb::writer::iceberg::IcebergWriter;
use spurdb::writer::rate_limiter::{RateLimitConfig, RateLimiter};
use spurdb::writer::workers::{WorkerConfig, Workers};
use tower::ServiceExt;

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const START: u64 = 1_764_000_000_000_000_000;
const NS: &str = "spurdb";
const TABLE: &str = "claude-code";

fn attr(key: &str, value: Value) -> Value {
    json!({"key": key, "value": value})
}

fn s(value: &str) -> Value {
    json!({"stringValue": value})
}

fn i(value: i64) -> Value {
    json!({"intValue": value.to_string()})
}

fn b(value: bool) -> Value {
    json!({"boolValue": value})
}

fn strings(values: &[&str]) -> Value {
    json!({"arrayValue": {"values": values.iter().map(|v| s(v)).collect::<Vec<_>>()}})
}

/// The standard attributes Claude Code sets on every span.
fn standard(span_type: &str) -> Vec<Value> {
    vec![
        attr("span.type", s(span_type)),
        attr("user.id", s("anon-7f9c")),
        attr("session.id", s("session-1")),
    ]
}

fn span(id: &str, parent: &str, name: &str, offset: u64, attributes: Vec<Value>) -> Value {
    let mut span = json!({
        "traceId": TRACE,
        "spanId": id,
        "name": name,
        "startTimeUnixNano": (START + offset).to_string(),
        "endTimeUnixNano": (START + offset + 500_000_000).to_string(),
        "attributes": attributes,
        "status": {"code": 1},
    });
    if !parent.is_empty() {
        span["parentSpanId"] = Value::String(parent.into());
    }
    span
}

fn export() -> Vec<u8> {
    let interaction = "a1b2c3d4e5f60718";
    let tool = "c1b2c3d4e5f60718";

    let mut first_llm = span(
        "b1b2c3d4e5f60718",
        interaction,
        "claude_code.llm_request",
        1_000_000,
        {
            let mut a = standard("claude_code.llm_request");
            a.extend([
                attr("model", s("claude-opus-4-8")),
                attr("gen_ai.system", s("anthropic")),
                attr("gen_ai.request.model", s("claude-opus-4-8")),
                attr("input_tokens", i(1_200)),
                attr("output_tokens", i(345)),
                attr("cache_read_tokens", i(678)),
                attr("cache_creation_tokens", i(90)),
                attr("success", b(true)),
                attr("stop_reason", s("tool_use")),
                attr("gen_ai.response.finish_reasons", strings(&["tool_use"])),
            ]);
            a
        },
    );
    first_llm["events"] = json!([{
        "timeUnixNano": (START + 1_200_000).to_string(),
        "name": "gen_ai.request.attempt",
        "attributes": [attr("attempt", i(2)), attr("client_request_id", s("req-1"))],
    }]);

    let spans = [
        span(interaction, "", "claude_code.interaction", 0, {
            let mut a = standard("claude_code.interaction");
            a.extend([
                attr("user_prompt", s("<REDACTED>")),
                attr("user_prompt_length", i(42)),
                attr("interaction.sequence", i(1)),
                attr("duration_ms", i(1_234)),
            ]);
            a
        }),
        first_llm,
        span(tool, interaction, "claude_code.tool", 2_000_000, {
            let mut a = standard("claude_code.tool");
            a.extend([
                attr("tool_name", s("Bash")),
                attr("tool_name_safe", s("Bash")),
                attr("tool_use_id", s("toolu_01")),
                attr("gen_ai.tool.call.id", s("toolu_01")),
                attr("bash_command_class", s("vcs")),
                attr("bash_argv0", s("git")),
                attr("result_tokens", i(45)),
            ]);
            a
        }),
        span(
            "d1b2c3d4e5f60718",
            tool,
            "claude_code.tool.blocked_on_user",
            2_100_000,
            {
                let mut a = standard("claude_code.tool.blocked_on_user");
                a.extend([
                    attr("tool_use_id", s("toolu_01")),
                    attr("duration_ms", i(100)),
                ]);
                a
            },
        ),
        span(
            "e1b2c3d4e5f60718",
            tool,
            "claude_code.tool.execution",
            2_200_000,
            {
                let mut a = standard("claude_code.tool.execution");
                a.extend([
                    attr("tool_use_id", s("toolu_01")),
                    attr("duration_ms", i(120)),
                ]);
                a
            },
        ),
        span(
            "f1b2c3d4e5f60718",
            interaction,
            "claude_code.llm_request",
            3_000_000,
            {
                let mut a = standard("claude_code.llm_request");
                a.extend([
                    attr("model", s("claude-opus-4-8")),
                    attr("gen_ai.system", s("anthropic")),
                    attr("input_tokens", i(1_500)),
                    attr("output_tokens", i(210)),
                    attr("success", b(true)),
                    attr("stop_reason", s("end_turn")),
                ]);
                a
            },
        ),
    ];

    json!({
        "resourceSpans": [{
            "resource": {"attributes": [
                attr("service.name", s("claude-code")),
                attr("service.version", s("2.1.300")),
                attr("telemetry.sdk.language", s("nodejs")),
            ]},
            "scopeSpans": [{
                "scope": {"name": "claude-code", "version": "2.1.300"},
                "spans": spans,
            }],
        }],
    })
    .to_string()
    .into_bytes()
}

async fn stack() -> (DuckDbEngine, Workers, Arc<dyn iceberg::Catalog>, TableIdent) {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("claude-code-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let catalog = memory_catalog(&format!("file://{}", dir.display()))
        .await
        .unwrap();
    let cfg = IcebergConfig {
        schema_version: SchemaVersion::V1,
        namespace: NS.into(),
        table: TABLE.into(),
        catalog: CatalogKind::Memory,
        catalog_uri: None,
        warehouse: format!("file://{}", dir.display()),
        commit_interval: Duration::from_millis(20),
        expire_interval: None,
        expire_older_than: Duration::from_secs(86400),
        recovery_interval: None,
        recovery_min_age: Duration::ZERO,
        catalog_timeout: Duration::from_secs(2),
        commit_timeout: Duration::from_secs(2),
    };
    let writer = Arc::new(
        IcebergWriter::with_catalog(&cfg, Arc::clone(&catalog))
            .await
            .unwrap(),
    );
    let workers = Workers::with_table_writer(
        writer,
        WorkerConfig {
            schema_version: SchemaVersion::V1,
            threads: 2,
            max_bytes: 1,
            max_delay: Duration::from_millis(20),
            ..WorkerConfig::default()
        },
    )
    .unwrap();
    let app = router(AppState {
        writer: workers.clone(),
        max_body_bytes: Some(4 * 1024 * 1024),
        metrics: None,
        rate_limiter: Arc::new(RateLimiter::new(RateLimitConfig::default())),
        admission: None,
    });

    let response = app
        .oneshot(
            Request::post("/v1/traces")
                .header("content-type", "application/json")
                .body(Body::from(export()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let ident = TableIdent::new(NamespaceIdent::new(NS.into()), TABLE.into());
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let Ok(table) = catalog.load_table(&ident).await else {
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            };
            if let Ok(batches) = table
                .scan()
                .build()
                .unwrap()
                .to_arrow()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
            {
                if batches.iter().map(RecordBatch::num_rows).sum::<usize>() == 6 {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("snapshot publication timed out");

    let engine = DuckDbEngine::iceberg(Arc::clone(&catalog), ident.clone())
        .await
        .unwrap();
    (engine, workers, catalog, ident)
}

async fn query(engine: &DuckDbEngine, sql: &str) -> RecordBatch {
    let scoped = validate_and_scope(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let batches: Vec<_> = engine
        .query(&scoped)
        .await
        .unwrap()
        .batches
        .try_collect()
        .await
        .unwrap();
    arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
}

fn text(batch: &RecordBatch, col: usize) -> Vec<Option<String>> {
    let a = arrow::compute::cast(batch.column(col), &arrow::datatypes::DataType::Utf8).unwrap();
    let a = a.as_any().downcast_ref::<StringArray>().unwrap();
    (0..a.len())
        .map(|i| (!a.is_null(i)).then(|| a.value(i).to_string()))
        .collect()
}

fn int(batch: &RecordBatch, col: usize) -> i64 {
    let a = arrow::compute::cast(batch.column(col), &arrow::datatypes::DataType::Int64).unwrap();
    a.as_any().downcast_ref::<Int64Array>().unwrap().value(0)
}

fn row(batch: &RecordBatch) -> Vec<Option<String>> {
    (0..batch.num_columns())
        .map(|c| text(batch, c).remove(0))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_code_trace_is_written_and_queryable() {
    let (engine, workers, _catalog, _ident) = stack().await;

    let count = query(&engine, "SELECT count(*) FROM traces").await;
    assert_eq!(int(&count, 0), 6, "the endpoint wrote all six spans");
    let count = query(&engine, "SELECT count(*) FROM traces_latest").await;
    assert_eq!(int(&count, 0), 6);

    let root = query(
        &engine,
        "SELECT service_name, type, parent_span_id, is_app_root, user_id, session_id, \
         attributes['span.type'], attributes['user_prompt'] \
         FROM traces_latest WHERE name = 'claude_code.interaction'",
    )
    .await;
    assert_eq!(
        row(&root),
        [
            Some("claude-code".into()),
            Some("AGENT".into()),
            Some(format!("t-{TRACE}")),
            Some("true".into()),
            Some("anon-7f9c".into()),
            Some("session-1".into()),
            Some("claude_code.interaction".into()),
            Some("<REDACTED>".into()),
        ]
    );

    let types = query(
        &engine,
        "SELECT type, count(*) FROM traces_latest GROUP BY type ORDER BY type",
    )
    .await;
    assert_eq!(
        text(&types, 0),
        [
            Some("AGENT".into()),
            Some("GENERATION".into()),
            Some("TOOL".into())
        ]
    );
    assert_eq!(
        (0..types.num_rows())
            .map(|r| {
                let a = arrow::compute::cast(types.column(1), &arrow::datatypes::DataType::Int64)
                    .unwrap();
                a.as_any().downcast_ref::<Int64Array>().unwrap().value(r)
            })
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );

    let llm = query(
        &engine,
        "SELECT provided_model_name, attributes['input_tokens'], attributes['output_tokens'], \
         attributes['cache_read_tokens'], attributes['cache_creation_tokens'], \
         attributes['stop_reason'], provider_name, json_array_length(events) \
         FROM traces_latest WHERE name = 'claude_code.llm_request' \
         AND attributes['stop_reason'] = 'tool_use'",
    )
    .await;
    assert_eq!(
        row(&llm),
        [
            Some("claude-opus-4-8".into()),
            Some("1200".into()),
            Some("345".into()),
            Some("678".into()),
            Some("90".into()),
            Some("tool_use".into()),
            Some("anthropic".into()),
            Some("1".into()),
        ]
    );

    let tool = query(
        &engine,
        "SELECT type, attributes['tool_name'], attributes['tool_use_id'], \
         attributes['gen_ai.tool.call.id'], attributes['bash_command_class'] \
         FROM traces_latest WHERE name = 'claude_code.tool'",
    )
    .await;
    assert_eq!(
        row(&tool),
        [
            Some("TOOL".into()),
            Some("Bash".into()),
            Some("toolu_01".into()),
            Some("toolu_01".into()),
            Some("vcs".into()),
        ]
    );

    let children = query(
        &engine,
        "SELECT count(*) FROM traces_latest WHERE parent_span_id = 'a1b2c3d4e5f60718'",
    )
    .await;
    assert_eq!(int(&children, 0), 3, "two LLM calls and one tool span");
    let children = query(
        &engine,
        "SELECT count(*) FROM traces_latest WHERE parent_span_id = 'c1b2c3d4e5f60718'",
    )
    .await;
    assert_eq!(int(&children, 0), 2, "blocked_on_user and execution");

    workers.drain().await.unwrap();
}
