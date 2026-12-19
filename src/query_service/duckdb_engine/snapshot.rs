// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, Mutex};
use std::time::Duration;

use iceberg::{Catalog, TableIdent};

use super::{engine_err, quote, with_derived};
use crate::query_service::ReadError;

pub(crate) enum Table {
    Iceberg {
        catalog: Arc<dyn Catalog>,
        table: TableIdent,
    },
    #[cfg(feature = "hudi")]
    Hudi { location: String },
}

pub(crate) struct Published {
    pub metadata: String,
    pub body: String,
    pub shape: String,
}

pub(crate) struct Snapshots {
    table: Table,
    db: Arc<Mutex<duckdb::Connection>>,
    current: Mutex<Option<Arc<Published>>>,
    reload_lock: tokio::sync::Mutex<()>,
}

pub(crate) struct Refresher(tokio::task::JoinHandle<()>);

impl Drop for Refresher {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Snapshots {
    pub fn new(table: Table, db: Arc<Mutex<duckdb::Connection>>) -> Self {
        Self {
            table,
            db,
            current: Mutex::default(),
            reload_lock: tokio::sync::Mutex::default(),
        }
    }

    pub fn current(&self) -> Result<Arc<Published>, ReadError> {
        self.current
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| ReadError::Internal("no reader snapshot published".into()))
    }

    pub fn refresh(self: &Arc<Self>, period: Duration) -> Refresher {
        let snapshots = Arc::downgrade(self);
        Refresher(tokio::spawn(async move {
            let mut tick = tokio::time::interval(period);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await;
            loop {
                tick.tick().await;
                let Some(s) = snapshots.upgrade() else {
                    return;
                };
                if let Err(error) = s.reload().await {
                    tracing::warn!(%error, "reader snapshot refresh failed; keeping last published snapshot");
                }
            }
        }))
    }

    pub async fn reload(&self) -> Result<Arc<Published>, ReadError> {
        let _guard = self.reload_lock.lock().await;
        let (metadata, body) = match &self.table {
            Table::Iceberg { catalog, table } => {
                let table = catalog.load_table(table).await.map_err(engine_err)?;
                crate::common::schema::check_schema_version(
                    &table,
                    crate::common::schema::SchemaVersion::V1,
                )
                .map_err(engine_err)?;
                let metadata = table
                    .metadata_location()
                    .ok_or_else(|| ReadError::Internal("table has no metadata location".into()))?
                    .to_string();
                let body = with_derived(&format!(
                    "SELECT * FROM iceberg_scan('{}')",
                    quote(&metadata)
                ));
                (metadata, body)
            }
            #[cfg(feature = "hudi")]
            Table::Hudi { location } => {
                let conn = self.db.lock().unwrap().try_clone().map_err(engine_err)?;
                let location = location.clone();
                tokio::task::spawn_blocking(move || hudi_snapshot(&conn, &location))
                    .await
                    .map_err(engine_err)??
            }
        };
        if let Some(published) = self
            .current
            .lock()
            .unwrap()
            .as_ref()
            .filter(|p| p.metadata == metadata)
            .cloned()
        {
            return Ok(published);
        }
        let conn = self.db.lock().unwrap().try_clone().map_err(engine_err)?;
        let describe = body.clone();
        let shape = tokio::task::spawn_blocking(move || -> Result<String, ReadError> {
            let mut stmt = conn
                .prepare(&format!("DESCRIBE {describe}"))
                .map_err(engine_err)?;
            let columns = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(engine_err)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(engine_err)?;
            let columns: Vec<_> = columns
                .into_iter()
                .map(|(name, ty)| {
                    format!("CAST(NULL AS {ty}) AS \"{}\"", name.replace('"', "\"\""))
                })
                .collect();
            Ok(format!("SELECT {} WHERE false", columns.join(", ")))
        })
        .await
        .map_err(engine_err)??;
        let published = Arc::new(Published {
            metadata,
            body,
            shape,
        });
        *self.current.lock().unwrap() = Some(Arc::clone(&published));
        Ok(published)
    }
}

/// The latest completed Hudi commit, and the traces view pinned to it.
#[cfg(feature = "hudi")]
fn hudi_snapshot(conn: &duckdb::Connection, location: &str) -> Result<(String, String), ReadError> {
    let loc = quote(location);
    let properties: String = conn
        .query_row(
            &format!("SELECT content FROM read_text('{loc}/.hoodie/hoodie.properties')"),
            [],
            |r| r.get(0),
        )
        .map_err(engine_err)?;
    let key = crate::common::schema::VERSION_METADATA_KEY;
    let version = properties
        .lines()
        .find_map(|line| {
            line.trim()
                .strip_prefix(key)?
                .trim_start()
                .strip_prefix('=')
        })
        .map(str::trim);
    let expected = crate::common::schema::SchemaVersion::V1.as_str();
    if version != Some(expected) {
        return Err(ReadError::Internal(format!(
            "unsupported trace schema version {version:?} in hoodie.properties; expected {expected}"
        )));
    }
    // A completed instant is `<requested>_<completed>.<action>` under the v9 timeline.
    let latest: Option<String> = conn
        .query_row(
            &format!(
                "SELECT max(regexp_extract(file, '/([0-9]+)_[0-9]+\\.(commit|replacecommit)$', 1)) \
                 FROM glob('{loc}/.hoodie/timeline/*') \
                 WHERE regexp_matches(file, '/[0-9]+_[0-9]+\\.(commit|replacecommit)$')"
            ),
            [],
            |r| r.get(0),
        )
        .map_err(engine_err)?;
    let Some(instant) = latest else {
        return Ok((location.to_string(), super::empty_traces()));
    };
    // hudi-rs writes maps as their entries; the view restores the MAP type.
    let columns: Vec<String> = crate::common::schema::v1()
        .iter()
        .map(|(name, kind)| {
            let name = name.replace('"', "\"\"");
            match kind {
                crate::common::schema::Kind::StrMap => {
                    format!("map_from_entries(\"{name}\") AS \"{name}\"")
                }
                _ => format!("\"{name}\""),
            }
        })
        .collect();
    let body = with_derived(&format!(
        "SELECT {} FROM read_hudi('{loc}', as_of => '{}')",
        columns.join(", "),
        quote(&instant)
    ));
    Ok((instant, body))
}
