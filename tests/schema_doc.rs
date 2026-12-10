// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! docs/storage-and-data-models.md must list exactly the columns the writer emits.

use std::collections::BTreeSet;

#[test]
fn schema_doc_lists_every_written_column() {
    let doc = include_str!("../docs/storage-and-data-models.md")
        .split_once("## Trace Table Schema\n")
        .expect("data model includes the output schema reference")
        .1
        .split("\n## ")
        .next()
        .unwrap();
    let documented: BTreeSet<&str> = doc
        .lines()
        .filter_map(|l| l.strip_prefix("| `")?.split_once('`').map(|(n, _)| n))
        .filter(|n| !n.starts_with("SPURDB_"))
        .collect();
    let written: BTreeSet<&str> = spurdb::common::schema::v1()
        .iter()
        .map(|(n, _)| *n)
        .collect();
    assert_eq!(documented, written);
}
