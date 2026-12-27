// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The `spurdb` binary on a Hudi table. tests/hudi.rs covers the writer behind it.
#![cfg(all(
    feature = "hudi",
    feature = "duckdb-engine",
    feature = "dashboard",
    unix
))]

use std::path::PathBuf;
use std::process::ExitStatus;
use std::time::Duration;
use tokio::process::{Child, Command};

struct Dir(PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Dir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("spurdb-server-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Dir(dir)
    }

    fn table(&self) -> PathBuf {
        self.0.join("data/default_db/traces/traces_table")
    }

    fn timeline(&self, suffix: &str) -> Vec<String> {
        std::fs::read_dir(self.table().join(".hoodie/timeline"))
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.ends_with(suffix))
            .collect()
    }

    /// Instants begun and neither completed nor rolled back.
    fn open_instants(&self) -> Vec<String> {
        let requested = self.timeline(".commit.requested");
        let instants = requested
            .iter()
            .map(|n| n.split('.').next().unwrap().to_string());
        let done = self.timeline(".commit");
        instants
            .filter(|i| !done.iter().any(|d| d.starts_with(i)))
            .collect()
    }

    async fn rows(&self) -> usize {
        let table = hudi_core::table::Table::new(self.table().to_str().unwrap())
            .await
            .unwrap();
        let batches = table.read(&hudi_core::table::ReadOptions::new()).await;
        batches.unwrap().iter().map(|b| b.num_rows()).sum()
    }
}

struct Server {
    child: Child,
    log: PathBuf,
    http: String,
}

impl Server {
    fn start(dir: &Dir, name: &str, commit_interval_ms: &str) -> Self {
        let free = || std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let (http, grpc) = (free(), free());
        let (http, grpc) = (http.local_addr().unwrap(), grpc.local_addr().unwrap());
        let log = dir.0.join(format!("{name}.log"));
        let file = std::fs::File::create(&log).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_spurdb"))
            .args(["start-server", "--services", "writer", "--storage-path"])
            .arg(dir.0.join("data"))
            .current_dir(&dir.0)
            .kill_on_drop(true)
            .env("SPURDB_TABLE_FORMAT", "hudi")
            .env("SPURDB_HUDI_COMMIT_INTERVAL_MS", commit_interval_ms)
            .env("SPURDB_WRITER_HOST", http.to_string())
            .env("SPURDB_GRPC_ADDR", grpc.to_string())
            .stdout(file.try_clone().unwrap())
            .stderr(file)
            .spawn()
            .unwrap();
        let http = format!("http://{http}");
        Server { child, log, http }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap()
    }

    async fn health(&self) -> Option<(u16, String)> {
        let response = reqwest::get(format!("{}/health", self.http)).await.ok()?;
        Some((response.status().as_u16(), response.text().await.ok()?))
    }

    async fn healthy(&mut self) {
        // A start after a crash waits for the dead writer's heartbeat to expire.
        for _ in 0..900 {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("server exited {status}: {}", self.log());
            }
            if matches!(self.health().await, Some((200, _))) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("server not ready: {}", self.log());
    }

    async fn write(&self) -> u16 {
        let request = reqwest::Client::new()
            .post(format!("{}/v1/traces", self.http))
            .header("content-type", "application/json")
            .body(include_str!("../scripts/local-e2e/traces.json"));
        request.send().await.unwrap().status().as_u16()
    }

    async fn signal(&mut self, signal: i32) -> ExitStatus {
        unsafe { libc::kill(self.child.id().unwrap() as i32, signal) };
        self.exit(30).await
    }

    async fn exit(&mut self, secs: u64) -> ExitStatus {
        let wait = tokio::time::timeout(Duration::from_secs(secs), self.child.wait());
        wait.await
            .unwrap_or_else(|_| {
                panic!(
                    "still running: {}",
                    std::fs::read_to_string(&self.log).unwrap()
                )
            })
            .unwrap()
    }
}

const NEVER: &str = "3600000";

#[tokio::test]
async fn a_clean_stop_commits_every_acked_span() {
    let dir = Dir::new("stop");
    let mut server = Server::start(&dir, "server", NEVER);
    server.healthy().await;
    assert_eq!(server.write().await, 200);
    // Only the stop can commit: the interval never passes.
    assert_eq!(dir.timeline(".commit").len(), 0);
    let status = server.signal(libc::SIGTERM).await;
    assert!(status.success(), "{}", server.log());
    assert!(!server.log().contains("left pending"), "{}", server.log());
    assert_eq!(dir.rows().await, 3);
}

#[tokio::test]
async fn a_killed_server_loses_and_duplicates_no_acked_span() {
    let dir = Dir::new("kill");
    let mut server = Server::start(&dir, "first", NEVER);
    server.healthy().await;
    assert_eq!(server.write().await, 200);
    server.signal(libc::SIGKILL).await;
    assert_eq!(dir.timeline(".commit").len(), 0);

    let mut server = Server::start(&dir, "second", NEVER);
    server.healthy().await;
    let status = server.signal(libc::SIGTERM).await;
    assert!(status.success(), "{}", server.log());
    assert_eq!(dir.rows().await, 3);
}

#[tokio::test]
async fn health_fails_once_another_writer_has_taken_the_open_instant() {
    let dir = Dir::new("health");
    let mut server = Server::start(&dir, "server", "500");
    server.healthy().await;
    let mut other = hudi_core::table::Table::new(dir.table().to_str().unwrap())
        .await
        .unwrap();
    // The server may commit an instant between listing and rollback, so try the next one.
    let mut taken = false;
    for _ in 0..50 {
        if let Some(instant) = dir.open_instants().first() {
            taken = other.rollback(instant).await.unwrap_or(false);
        }
        if taken {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(taken, "no instant could be rolled back: {}", server.log());
    let mut last = None;
    for _ in 0..100 {
        server.write().await;
        last = server.health().await;
        if matches!(last, Some((503, _))) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (status, body) = last.unwrap();
    assert_eq!(status, 503, "{body} {}", server.log());
    assert!(body.contains("another writer"), "{body}");
    assert!(server.write().await >= 500);
}

#[tokio::test]
async fn a_second_server_refuses_to_start_while_the_first_is_alive() {
    let dir = Dir::new("second");
    let mut first = Server::start(&dir, "first", "500");
    first.healthy().await;
    let mut second = Server::start(&dir, "second", "500");
    assert!(!second.exit(90).await.success(), "{}", second.log());
    let log = second.log();
    assert!(
        log.contains("another writer is using the hudi table"),
        "{log}"
    );
    assert_eq!(first.write().await, 200);
    let status = first.signal(libc::SIGTERM).await;
    assert!(status.success(), "{}", first.log());
    assert_eq!(dir.rows().await, 3);
}
