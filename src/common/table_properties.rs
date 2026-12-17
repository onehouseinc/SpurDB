// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The shared table contract. Only writers initialize it, before accepting spans.

use crate::common::error::SinkError;
use crate::common::schema::{TableVersion, LEGACY_SCHEMA_KEY};
use iceberg::table::Table;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions};

const FILE: &str = ".spurdb/spurdb.properties";
const KEY: &str = "spurdb.table-version";
const MAX_BYTES: u64 = 16 * 1024;

fn storage(error: impl std::fmt::Display) -> SinkError {
    SinkError::Storage(format!("{FILE}: {error}"))
}

fn contents(version: TableVersion) -> String {
    format!("{KEY}={}\n", version.as_str())
}

fn parse(bytes: &[u8]) -> Result<TableVersion, SinkError> {
    let mut version = None;
    for line in std::str::from_utf8(bytes).map_err(storage)?.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (key, value) = line
            .split_once('=')
            .ok_or_else(|| storage("invalid property"))?;
        if key.trim() == KEY {
            if version.is_some() {
                return Err(storage(format!("duplicate {KEY}")));
            }
            version = Some(
                value
                    .trim()
                    .parse()
                    .map_err(|_| storage(format!("unsupported {KEY}={}", value.trim())))?,
            );
        }
    }
    version.ok_or_else(|| storage(format!("missing {KEY}")))
}

fn check_size(size: u64) -> Result<(), SinkError> {
    if size > MAX_BYTES {
        return Err(storage("properties file exceeds 16 KiB"));
    }
    Ok(())
}

async fn read_store(
    store: &dyn ObjectStore,
    key: &object_store::path::Path,
) -> Result<Option<TableVersion>, SinkError> {
    match store.get(key).await {
        Ok(result) => {
            check_size(result.meta.size)?;
            parse(&result.bytes().await.map_err(storage)?).map(Some)
        }
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(storage(error)),
    }
}

async fn store_properties(location: &str, create: Option<TableVersion>) -> Result<(), SinkError> {
    let (store, mut key) = if crate::common::config::is_object_url(location) {
        crate::common::storage::parse_target(location)?
    } else {
        let root = location.strip_prefix("file://").unwrap_or(location);
        let path = object_store::path::Path::from_absolute_path(root).map_err(storage)?;
        (
            std::sync::Arc::new(object_store::local::LocalFileSystem::new().with_fsync(true))
                as std::sync::Arc<dyn ObjectStore>,
            path,
        )
    };
    key.extend(object_store::path::Path::from(FILE).parts());
    let found = read_store(store.as_ref(), &key).await?;
    let Some(version) = create else {
        // Older Parquet tables have only footer metadata.
        return Ok(());
    };
    if found == Some(version) {
        return Ok(());
    }
    if found.is_some() {
        return Err(storage("table version mismatch"));
    }
    let opts = PutOptions {
        mode: PutMode::Create,
        ..Default::default()
    };
    match store.put_opts(&key, contents(version).into(), opts).await {
        Ok(_) => Ok(()),
        Err(object_store::Error::AlreadyExists { .. }) => {
            if read_store(store.as_ref(), &key).await? == Some(version) {
                Ok(())
            } else {
                Err(storage(
                    "concurrent table creation with a different version",
                ))
            }
        }
        Err(error) => Err(storage(error)),
    }
}

pub(crate) async fn init_parquet(location: &str, version: TableVersion) -> Result<(), SinkError> {
    store_properties(location, Some(version)).await
}

pub(crate) async fn check_parquet(location: &str) -> Result<(), SinkError> {
    store_properties(location, None).await
}

fn iceberg_path(table: &Table) -> String {
    format!(
        "{}/{FILE}",
        table.metadata().location().trim_end_matches('/')
    )
}

pub(crate) async fn iceberg_version(table: &Table) -> Result<Option<TableVersion>, SinkError> {
    let input = table
        .file_io()
        .new_input(iceberg_path(table))
        .map_err(storage)?;
    if !input.exists().await.map_err(storage)? {
        return Ok(None);
    }
    check_size(input.metadata().await.map_err(storage)?.size)?;
    parse(&input.read().await.map_err(storage)?).map(Some)
}

// Only the catalog supplies credentials for some REST tables. Keep all Iceberg
// metadata access on the same FileIO as the data and recovery markers.
pub(crate) async fn check_iceberg(
    table: &Table,
    writing: bool,
) -> Result<Option<TableVersion>, SinkError> {
    let props = table.metadata().properties();
    if let Some(found) = props.get(LEGACY_SCHEMA_KEY) {
        if found != "V1" {
            return Err(storage(format!("unsupported trace schema version {found}")));
        }
    }
    let legacy = props.get(KEY).map(String::as_str);
    let version = iceberg_version(table).await?;
    match (legacy, version) {
        (None, Some(version)) => Ok(Some(version)),
        // Only the legacy layout with UTC instants can be adopted by a V1 writer.
        (Some("3"), _) => Ok(version),
        (Some("2"), None) if !writing => Ok(None),
        _ => Err(SinkError::Storage(format!(
            "table {} has {KEY}={}, expected {FILE} with {KEY}=V1; use a new table name",
            table.identifier(),
            legacy.unwrap_or("<unset>")
        ))),
    }
}

pub(crate) async fn init_iceberg(table: &Table, version: TableVersion) -> Result<(), SinkError> {
    // Use the same create-only, atomic publish for both formats on local disks.
    if let Some(location) = table.metadata().location().strip_prefix("file://") {
        return store_properties(location, Some(version)).await;
    }
    let path = iceberg_path(table);
    table
        .file_io()
        .new_output(path)
        .map_err(storage)?
        .write(contents(version).into())
        .await
        .map_err(storage)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn require_one_supported_version() {
        assert_eq!(
            parse(b"# settings\r\nother=x\r\nspurdb.table-version = V1\r\n").unwrap(),
            TableVersion::V1
        );
        for bad in [
            "",
            "other=value",
            "spurdb.table-version",
            "spurdb.table-version=V2",
            "spurdb.table-version=V1\nspurdb.table-version=V1",
        ] {
            assert!(parse(bad.as_bytes()).is_err(), "{bad:?}");
        }
        assert!(parse(&[0xff]).is_err());
    }

    #[tokio::test]
    async fn parquet_readers_never_create_and_writers_preserve_existing_properties() {
        let dir = std::env::temp_dir().join(format!(
            "spur-properties-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let root = dir.to_str().unwrap();
        let path = dir.join(FILE);
        check_parquet(root).await.unwrap();
        assert!(!path.exists());
        let (a, b) = tokio::join!(
            init_parquet(root, TableVersion::V1),
            init_parquet(root, TableVersion::V1)
        );
        a.unwrap();
        b.unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "spurdb.table-version=V1\n"
        );
        for value in ["V1", "V2"] {
            let original = format!("custom=true\nspurdb.table-version={value}\n");
            std::fs::write(&path, &original).unwrap();
            assert_eq!(check_parquet(root).await.is_ok(), value == "V1");
            assert_eq!(
                init_parquet(root, TableVersion::V1).await.is_ok(),
                value == "V1"
            );
            assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}
