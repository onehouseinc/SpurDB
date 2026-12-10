// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Table-metadata reads shared by marker recovery and the commit tier.

use std::collections::HashSet;

use iceberg::spec::ManifestFile;
use iceberg::table::Table;

use crate::writer::sink::SinkError;

/// Every data file path the current snapshot references.
pub(crate) async fn committed_paths(table: &Table) -> Result<HashSet<String>, SinkError> {
    alive_paths(table, |_| true).await
}

/// Alive paths in manifests stamped with a snapshot `base` lacks.
pub(crate) async fn paths_added_since(
    table: &Table,
    base: &Table,
) -> Result<HashSet<String>, SinkError> {
    let known = snapshot_ids(base);
    alive_paths(table, |mf| added_since(mf, &known)).await
}

#[cfg(any(test, feature = "test-util"))]
pub fn manifests_added_since<'a>(
    manifests: &'a [ManifestFile],
    base: &Table,
) -> Vec<&'a ManifestFile> {
    let known = snapshot_ids(base);
    manifests
        .iter()
        .filter(|mf| added_since(mf, &known))
        .collect()
}

fn snapshot_ids(table: &Table) -> HashSet<i64> {
    table
        .metadata()
        .snapshots()
        .map(|s| s.snapshot_id())
        .collect()
}

fn added_since(mf: &ManifestFile, known: &HashSet<i64>) -> bool {
    !known.contains(&mf.added_snapshot_id)
}

async fn alive_paths(
    table: &Table,
    select: impl Fn(&ManifestFile) -> bool,
) -> Result<HashSet<String>, SinkError> {
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok(HashSet::new());
    };
    let list = table
        .manifest_list_reader(snapshot)
        .load()
        .await
        .map_err(|e| SinkError::Storage(format!("committed paths: manifest list: {e}")))?;
    let mut out = HashSet::new();
    for mf in list.entries().iter().filter(|mf| select(mf)) {
        let manifest = table
            .manifest_reader()
            .read(mf)
            .await
            .map_err(|e| SinkError::Storage(format!("committed paths: manifest: {e}")))?;
        for entry in manifest.entries() {
            if entry.is_alive() {
                out.insert(entry.data_file().file_path().to_string());
            }
        }
    }
    Ok(out)
}
