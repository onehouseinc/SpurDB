// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Standard OTLP written through the Iceberg writer is queryable end to end: the
//! attribute maps, span events and `traces_latest`, through the SQL policy as served.

#![cfg(feature = "duckdb-engine")]

mod support;
use support::{flush_and_publish, TestIcebergWriter};

use arrow::array::{Array, Int64Array, StringArray};
use futures::TryStreamExt;
use iceberg::{NamespaceIdent, TableIdent};
use spurdb::common::catalog::{ensure_namespace, memory_catalog};
use spurdb::query_service::sql_policy::validate_and_scope;
use spurdb::query_service::{duckdb_engine::DuckDbEngine, QueryEngine};
use spurdb::writer::convert::convert;
use spurdb::writer::decoder::{decode, Encoding};
use std::sync::Arc;

const START: u64 = 1_764_000_000_000_000_000;

fn export(status_code: i64) -> Vec<u8> {
    let a = |k: &str, v: serde_json::Value| serde_json::json!({"key": k, "value": v});
    serde_json::json!({"resourceSpans": [{
        "resource": {"attributes": [
            a("service.name", serde_json::json!({"stringValue": "acme-support-agent"})),
            a("host.name", serde_json::json!({"stringValue": "agent-7f9c"})),
        ]},
        "scopeSpans": [{
            "scope": {"name": "acme.agent", "attributes": [a("acme.team", serde_json::json!({"stringValue": "support"}))]},
            "spans": [{
                "traceId": "5b8efff798038103d269b633813fc60c", "spanId": "eee19b7ec3c1b174",
                "name": "POST /v1/refunds", "kind": 3,
                "startTimeUnixNano": START.to_string(), "endTimeUnixNano": (START + 8_000_000_000u64).to_string(),
                "attributes": [
                    a("http.response.status_code", serde_json::json!({"intValue": status_code.to_string()})),
                    a("gen_ai.provider.name", serde_json::json!({"stringValue": "openai"})),
                    a("gen_ai.conversation.id", serde_json::json!({"stringValue": "conv-bob-1"})),
                ],
                "events": [
                    {"timeUnixNano": START.to_string(), "name": "retry", "attributes": []},
                    {"timeUnixNano": (START + 8_000_000_000u64).to_string(), "name": "exception", "attributes": [
                        a("exception.type", serde_json::json!({"stringValue": "TimeoutError"})),
                    ]},
                ],
                "status": {"code": 2, "message": "upstream timed out"},
            }],
        }],
    }]})
    .to_string()
    .into_bytes()
}

/// The span written twice in separate flushes, as an exporter retry would; the second carries 200.
async fn engine(tag: &str) -> DuckDbEngine {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("otlp-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let catalog = memory_catalog(&format!("file://{}", dir.display()))
        .await
        .unwrap();
    ensure_namespace(catalog.as_ref(), "spurdb").await.unwrap();
    let mut sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        "spurdb",
        "traces",
        spurdb::common::schema::SchemaVersion::V1,
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();
    for (written_at, status) in [(1_000, 504), (2_000, 200)] {
        let spans = decode(&export(status), Encoding::Json).unwrap();
        let recs: Vec<_> = spans
            .iter()
            .map(|s| convert(s, written_at).record)
            .collect();
        sink.append(&recs).unwrap();
        flush_and_publish(&mut sink).await.unwrap();
    }
    let ident = TableIdent::new(NamespaceIdent::new("spurdb".into()), "traces".into());
    DuckDbEngine::iceberg(catalog, ident).await.unwrap()
}

/// Runs `sql` exactly as the Flight SQL service would for the key's project.
async fn query(engine: &DuckDbEngine, sql: &str) -> arrow::record_batch::RecordBatch {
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

fn text(b: &arrow::record_batch::RecordBatch, col: usize) -> Vec<Option<String>> {
    let a = arrow::compute::cast(b.column(col), &arrow::datatypes::DataType::Utf8).unwrap();
    let a = a.as_any().downcast_ref::<StringArray>().unwrap();
    (0..a.len())
        .map(|i| (!a.is_null(i)).then(|| a.value(i).to_string()))
        .collect()
}

fn int(b: &arrow::record_batch::RecordBatch, col: usize) -> i64 {
    let a = arrow::compute::cast(b.column(col), &arrow::datatypes::DataType::Int64).unwrap();
    a.as_any().downcast_ref::<Int64Array>().unwrap().value(0)
}

#[tokio::test(flavor = "multi_thread")]
async fn traces_keeps_every_write_and_traces_latest_the_newest() {
    let e = engine("latest").await;
    assert_eq!(int(&query(&e, "SELECT count(*) FROM traces").await, 0), 2);
    let b = query(
        &e,
        "SELECT count(*), max(attributes['http.response.status_code']) FROM traces_latest",
    )
    .await;
    assert_eq!(int(&b, 0), 1);
    assert_eq!(text(&b, 1), [Some("200".into())], "the newer write wins");
    // A time filter on the latest view still matches (and is pushed to the scan).
    let b = query(
        &e,
        "SELECT count(*) FROM traces_latest WHERE start_time >= TIMESTAMP '2025-11-24 00:00:00'",
    )
    .await;
    assert_eq!(int(&b, 0), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn attribute_maps_and_events_are_queryable() {
    let e = engine("maps").await;
    let b = query(
        &e,
        "SELECT resource_attributes['host.name'], scope_attributes['acme.team'], \
         provider_name, session_id, json_array_length(events), \
         json_extract_string(events, '$[1].attributes.\"exception.type\"'), \
         json_extract_string(events, '$[1].name'), cardinality(attributes) \
         FROM traces_latest",
    )
    .await;
    let row: Vec<_> = (0..b.num_columns())
        .map(|c| text(&b, c).remove(0))
        .collect();
    assert_eq!(
        row,
        [
            Some("agent-7f9c".into()),
            Some("support".into()),
            Some("openai".into()),
            Some("conv-bob-1".into()),
            Some("2".into()),
            Some("TimeoutError".into()),
            Some("exception".into()),
            Some("1".into()),
        ]
    );
    // DuckDB's element_at/map_extract return a one-element list, unlike the subscript.
    let b = query(
        &e,
        "SELECT element_at(resource_attributes, 'host.name') FROM traces_latest",
    )
    .await;
    assert_eq!(text(&b, 0), [Some("[agent-7f9c]".into())]);
}
