// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use axum::http::{HeaderMap, StatusCode};
use serde_json::{json, Value};

struct Server {
    url: String,
    requests: Arc<Mutex<Vec<Value>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn server(status: StatusCode) -> Server {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let received = Arc::clone(&requests);
    let router = axum::Router::new().route(
        "/v1/traces",
        axum::routing::post(
            move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| {
                let received = Arc::clone(&received);
                async move {
                    assert!(headers.get("authorization").is_none());
                    received.lock().unwrap().push(body);
                    status
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    Server {
        url,
        requests,
        task,
    }
}

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "spurdb-upload-{}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn request(name: &str) -> Value {
    json!({"resourceSpans": [{"scopeSpans": [{"spans": [{
        "traceId": "0123456789abcdef0123456789abcdef",
        "spanId": "0123456789abcdef", "name": name,
        "startTimeUnixNano": "1700000000123456789",
        "endTimeUnixNano": "1700000000987654321"
    }]}]}]})
}

async fn upload(path: &Path, server: &Server, validate: bool) -> std::process::Output {
    let mut command = tokio::process::Command::new("bash");
    command
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts/local-dashboard/upload.sh"))
        .args(["--url", &server.url]);
    if validate {
        command.arg("--validate-only");
    }
    command.arg(path).output().await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_upload_preserves_requests_from_nested_json_and_jsonl() {
    let dir = Directory::new();
    let nested = dir.0.join("nested directory");
    std::fs::create_dir(&nested).unwrap();
    let expected = [request("json"), request("line one"), request("line two")];
    std::fs::write(
        dir.0.join("trace file.json"),
        serde_json::to_string_pretty(&expected[0]).unwrap(),
    )
    .unwrap();
    std::fs::write(
        nested.join("exports.jsonl"),
        format!("{}\n{}\n", expected[1], expected[2]),
    )
    .unwrap();
    std::fs::write(nested.join("ignore.txt"), "not an export").unwrap();
    let server = server(StatusCode::OK).await;
    let output = upload(&dir.0, &server, false).await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut actual: Vec<_> = server
        .requests
        .lock()
        .unwrap()
        .iter()
        .map(Value::to_string)
        .collect();
    let mut expected: Vec<_> = expected.iter().map(Value::to_string).collect();
    actual.sort();
    expected.sort();
    assert_eq!(actual, expected);
    assert!(String::from_utf8_lossy(&output.stdout).contains("posted 3 requests"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_later_export_is_rejected_before_any_request_is_sent() {
    let dir = Directory::new();
    let file = dir.0.join("exports.jsonl");
    std::fs::write(
        &file,
        format!("{}\nnot-json\n", request("valid first export")),
    )
    .unwrap();
    let server = server(StatusCode::OK).await;
    let output = upload(&file, &server, false).await;
    assert!(!output.status.success());
    assert!(server.requests.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validation_only_and_empty_directory_never_contact_the_writer() {
    let dir = Directory::new();
    let server = server(StatusCode::OK).await;
    assert!(!upload(&dir.0, &server, false).await.status.success());
    let file = dir.0.join("export.json");
    std::fs::write(&file, request("validated").to_string()).unwrap();
    assert!(upload(&file, &server, true).await.status.success());
    assert!(server.requests.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_write_fails_the_upload() {
    let dir = Directory::new();
    let file = dir.0.join("export.json");
    std::fs::write(&file, request("rejected").to_string()).unwrap();
    let server = server(StatusCode::BAD_REQUEST).await;
    let output = upload(&file, &server, false).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("HTTP 400"));
    assert_eq!(server.requests.lock().unwrap().len(), 1);
}
