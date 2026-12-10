// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `spurdb load-sample-traces`: standard OTLP only, deterministic IDs, and the
//! counts and failure the Quickstart describes.

use spurdb::writer::convert::convert;
use spurdb::writer::decoder::{decode, Encoding};
use spurdb::writer::sample_traces::{build, send, SCENARIOS};
use spurdb::writer::sink::Value;
use std::collections::{BTreeMap, BTreeSet};

const NOW: u64 = 1_764_000_000_000_000_000;

fn spans(body: &serde_json::Value) -> Vec<&serde_json::Value> {
    body["resourceSpans"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|r| r["scopeSpans"][0]["spans"].as_array().unwrap())
        .collect()
}

fn text(c: &spurdb::writer::sink::Columns, col: &str) -> Option<String> {
    match c.get(col) {
        Some(Value::Str(s)) => Some(s.clone()),
        _ => None,
    }
}

fn trace_ids(body: &serde_json::Value) -> BTreeSet<&str> {
    spans(body)
        .iter()
        .map(|sp| sp["traceId"].as_str().unwrap())
        .collect()
}

#[test]
fn the_quickstart_counts_and_ids_are_stable() {
    let s = build("1", SCENARIOS, NOW);
    assert_eq!((s.traces, s.spans), (13, 128));
    assert_eq!(spans(&s.body).len(), 128);
    let traces: BTreeSet<&str> = spans(&s.body)
        .iter()
        .map(|sp| sp["traceId"].as_str().unwrap())
        .collect();
    assert_eq!(traces.len(), 13);
    // The README's query output shows these IDs.
    for id in [
        "bed7258215d4ce6fd8c15b25c0bdc578",
        "a37f0b90c585a1bc156c69af6fbad265",
        "ac606258a8e2fdf3b74c12a9413f52cb",
    ] {
        assert!(traces.contains(id), "{id}");
    }
    // Same seed, any time: same IDs. Another seed: a disjoint set.
    let later = build("1", SCENARIOS, NOW + 3_600_000_000_000);
    let ids = |b: &serde_json::Value| -> Vec<String> {
        spans(b)
            .iter()
            .map(|sp| format!("{}/{}", sp["traceId"], sp["spanId"]))
            .collect()
    };
    assert_eq!(ids(&s.body), ids(&later.body));
    let other: BTreeSet<String> = ids(&build("2", SCENARIOS, NOW).body).into_iter().collect();
    assert!(ids(&s.body).iter().all(|id| !other.contains(id)));
}

#[test]
fn the_default_hundred_traces_repeat_the_scenarios_with_fresh_ids() {
    let s = build("1", 100, NOW);
    assert_eq!((s.traces, s.spans), (100, 994));
    let all = spans(&s.body);
    let traces = trace_ids(&s.body);
    assert_eq!(traces.len(), 100);
    let span_ids: BTreeSet<_> = all
        .iter()
        .map(|sp| sp["spanId"].as_str().unwrap())
        .collect();
    assert_eq!(span_ids.len(), all.len(), "span IDs are unique");
    // Round 0 is the 13-trace sample, so the Quickstart's IDs hold at any count.
    let first = build("1", SCENARIOS, NOW);
    assert!(trace_ids(&first.body).is_subset(&traces));
    // Every link points at a trace in the same export.
    for sp in &all {
        for link in sp["links"].as_array().unwrap() {
            assert!(traces.contains(link["traceId"].as_str().unwrap()));
        }
    }
    let attr = |sp: &serde_json::Value, key: &str| -> Option<String> {
        sp["attributes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["key"] == key)
            .map(|a| a["value"]["stringValue"].as_str().unwrap().to_string())
    };
    let users: BTreeSet<_> = all.iter().filter_map(|sp| attr(sp, "user.id")).collect();
    let sessions: BTreeSet<_> = all.iter().filter_map(|sp| attr(sp, "session.id")).collect();
    assert_eq!((users.len(), sessions.len()), (7, 61));
    let failed: BTreeSet<_> = all
        .iter()
        .filter(|sp| sp["status"]["code"] == 2 && sp.get("parentSpanId").is_none())
        .map(|sp| sp["traceId"].as_str().unwrap())
        .collect();
    assert_eq!(failed.len(), 8, "one failed refund per round");
    assert_eq!(build("1", 1, NOW).traces, 1);
    assert_eq!(build("1", 250, NOW).traces, 250);
}

#[test]
fn every_count_stays_inside_the_dashboards_24_hours() {
    for n in [1, 13, 100, 1000] {
        let s = build("1", n, NOW);
        let oldest = spans(&s.body)
            .iter()
            .map(|sp| {
                sp["startTimeUnixNano"]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
            })
            .min()
            .unwrap();
        assert!(NOW - oldest < 23 * 3_600_000_000_000, "{n}");
    }
}

#[test]
fn only_standard_otlp_attribute_names_are_used() {
    let s = build("1", SCENARIOS, NOW);
    let mut keys = BTreeSet::new();
    let mut collect = |attrs: &serde_json::Value| {
        for a in attrs.as_array().into_iter().flatten() {
            keys.insert(a["key"].as_str().unwrap().to_string());
        }
    };
    for r in s.body["resourceSpans"].as_array().unwrap() {
        collect(&r["resource"]["attributes"]);
        collect(&r["scopeSpans"][0]["scope"]["attributes"]);
    }
    for sp in spans(&s.body) {
        collect(&sp["attributes"]);
        for e in sp["events"].as_array().unwrap() {
            collect(&e["attributes"]);
        }
    }
    // SpurDB's own conventions (trace.name, trace.observation.*) must not be needed.
    let ours: Vec<_> = keys.iter().filter(|k| k.starts_with("trace.")).collect();
    assert!(ours.is_empty(), "SpurDB-specific attributes: {ours:?}");
    for k in [
        "gen_ai.conversation.id",
        "gen_ai.provider.name",
        "http.response.status_code",
        "db.system.name",
        "exception.stacktrace",
        "host.name",
        "error.type",
    ] {
        assert!(keys.contains(k), "{k}");
    }
}

#[test]
fn every_span_decodes_and_maps_as_the_quickstart_describes() {
    let s = build("1", SCENARIOS, NOW);
    let decoded = decode(s.body.to_string().as_bytes(), Encoding::Json).unwrap();
    assert_eq!(decoded.len(), 128);
    let rows: Vec<_> = decoded
        .iter()
        .map(|sp| convert(sp, 1).record.columns)
        .collect();
    let mut types = BTreeMap::new();
    for r in &rows {
        *types.entry(text(r, "type").unwrap()).or_insert(0) += 1;
    }
    assert_eq!(
        types,
        BTreeMap::from([
            ("AGENT".to_string(), 13),
            ("EMBEDDING".to_string(), 13),
            ("GENERATION".to_string(), 24),
            ("SPAN".to_string(), 67),
            ("TOOL".to_string(), 11),
        ])
    );
    let users: BTreeSet<_> = rows.iter().filter_map(|r| text(r, "user_id")).collect();
    let sessions: BTreeSet<_> = rows.iter().filter_map(|r| text(r, "session_id")).collect();
    assert_eq!((users.len(), sessions.len()), (7, 8));
    let errors: Vec<_> = rows
        .iter()
        .filter(|r| text(r, "observation_level").as_deref() == Some("ERROR"))
        .map(|r| text(r, "name").unwrap())
        .collect();
    assert_eq!(
        errors,
        [
            "invoke_agent support-agent",
            "execute_tool issue_refund",
            "POST /v1/issue_refund"
        ]
    );
    let tool = rows
        .iter()
        .find(|r| text(r, "name").as_deref() == Some("execute_tool issue_refund"))
        .unwrap();
    assert!(text(tool, "events")
        .unwrap()
        .contains("exception.stacktrace"));
    // Timestamps sit inside the dashboard's default 24 hours.
    let oldest = decoded
        .iter()
        .map(|sp| sp.start_time_unix_nano)
        .min()
        .unwrap();
    assert!(NOW - oldest < 3 * 3_600_000_000_000);
}

async fn writer() -> (String, std::path::PathBuf) {
    use spurdb::writer::endpoint::{router, AppState};
    use spurdb::writer::workers::{WorkerConfig, Workers};
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("sample-traces-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let writer = Workers::from_url(
        dir.to_str().unwrap(),
        None,
        WorkerConfig {
            schema_version: spurdb::common::schema::SchemaVersion::V1,
            max_delay: std::time::Duration::from_millis(20),
            threads: 1,
            ..WorkerConfig::default()
        },
    )
    .unwrap();
    let app = router(AppState {
        writer,
        max_body_bytes: Some(4 * 1024 * 1024),
        metrics: None,
        rate_limiter: std::sync::Arc::new(spurdb::writer::rate_limiter::RateLimiter::new(
            spurdb::writer::rate_limiter::RateLimitConfig::default(),
        )),
        admission: None,
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, dir)
}

#[tokio::test(flavor = "multi_thread")]
async fn send_writes_to_a_running_writer_and_explains_failures() {
    let (url, dir) = writer().await;
    let sent = send(&url, "1", 100).await.expect("accepted");
    assert_eq!((sent.traces, sent.spans), (100, 994));
    // Three requests under the test writer's 4 MiB body limit.
    let sent = send(&url, "2", 250).await.expect("accepted");
    assert_eq!(sent.traces, 250);

    let err = send(&url, "1", 0).await.err().unwrap();
    assert!(err.contains("--num-traces"), "{err}");

    // Nothing listening: the message says to start the server first.
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let err = send(&dead, "1", 13).await.err().unwrap();
    assert!(err.contains("spurdb start-server"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}
