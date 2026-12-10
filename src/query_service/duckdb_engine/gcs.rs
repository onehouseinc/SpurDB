// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! DuckDB reads `gs://` with a bearer token: its credential chain covers AWS only.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use object_store::gcp::{GoogleCloudStorage, GoogleCloudStorageBuilder};

use super::{engine_err, quote, ReadError};

// object_store hands out a token until 5 minutes before it expires.
const REFRESH: Duration = Duration::from_secs(60);

pub(crate) fn is_gcs(location: &str) -> bool {
    location.starts_with("gs://")
}

pub(crate) struct TokenRefresher(tokio::task::JoinHandle<()>);

impl Drop for TokenRefresher {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The same Application Default Credentials the writer's uploads use.
pub(crate) struct Credentials(Arc<GoogleCloudStorage>);

impl Credentials {
    pub(crate) fn for_location(location: &str) -> Result<Self, ReadError> {
        GoogleCloudStorageBuilder::from_env()
            .with_url(location)
            .build()
            .map(|store| Self(Arc::new(store)))
            .map_err(engine_err)
    }

    async fn token(&self) -> Result<String, ReadError> {
        let credential = self.0.credentials().get_credential().await;
        Ok(credential.map_err(engine_err)?.bearer.clone())
    }

    pub(crate) async fn install(&self, conn: &duckdb::Connection) -> Result<(), ReadError> {
        set_secret(conn, &self.token().await?)
    }

    pub(crate) fn refresh(self, db: Arc<Mutex<duckdb::Connection>>) -> TokenRefresher {
        TokenRefresher(tokio::spawn(async move {
            let mut tick = tokio::time::interval(REFRESH);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await;
            loop {
                tick.tick().await;
                let installed = match self.token().await {
                    Ok(token) => set_secret(&db.lock().unwrap(), &token),
                    Err(error) => Err(error),
                };
                if let Err(error) = installed {
                    tracing::warn!(%error, "GCS token refresh failed; keeping the last token");
                }
            }
        }))
    }
}

fn secret_sql(token: &str) -> String {
    format!(
        "CREATE OR REPLACE SECRET spurdb_gcs (TYPE gcs, BEARER_TOKEN '{}')",
        quote(token)
    )
}

fn set_secret(conn: &duckdb::Connection, token: &str) -> Result<(), ReadError> {
    // The statement holds the token, so DuckDB's error text is not passed on.
    conn.execute_batch(&secret_sql(token))
        .map_err(|_| ReadError::Internal("could not set the GCS secret".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secret(conn: &duckdb::Connection) -> String {
        conn.query_row(
            "SELECT secret_string FROM duckdb_secrets() WHERE name = 'spurdb_gcs'",
            [],
            |r| r.get(0),
        )
        .unwrap()
    }

    #[test]
    fn only_gs_urls_are_gcs() {
        assert!(is_gcs("gs://bucket/prefix"));
        assert!(!is_gcs("s3://bucket/prefix"));
        assert!(!is_gcs("/data/gs://x"));
    }

    #[test]
    fn a_quote_in_the_token_cannot_end_the_literal() {
        assert!(secret_sql("a'b").ends_with("BEARER_TOKEN 'a''b')"));
    }

    #[test]
    fn the_token_can_be_replaced_after_the_configuration_is_locked() {
        let conn = duckdb::Connection::open_in_memory().unwrap();
        conn.execute_batch("INSTALL httpfs; LOAD httpfs;").unwrap();
        set_secret(&conn, "first").unwrap();
        conn.execute_batch("SET enable_external_access = false; SET lock_configuration = true;")
            .unwrap();
        let clone = conn.try_clone().unwrap();
        set_secret(&conn, "second").unwrap();

        let seen = secret(&clone);
        assert!(seen.contains("type=gcs"), "{seen}");
        assert!(seen.contains("scope=gcs://,gs://"), "{seen}");
        assert!(
            !seen.contains("first") && !seen.contains("second"),
            "{seen}"
        );
        let count: i64 = clone
            .query_row(
                "SELECT count(*) FROM duckdb_secrets() WHERE type = 'gcs'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
    }
}
