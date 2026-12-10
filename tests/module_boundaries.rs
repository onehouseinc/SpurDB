// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::path::Path;

fn check_tree(dir: &Path, forbidden: &[&str]) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            check_tree(&path, forbidden);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            let source = std::fs::read_to_string(&path).unwrap();
            let compact: String = source.chars().filter(|c| !c.is_whitespace()).collect();
            for prefix in ["crate", "spurdb"] {
                for module in forbidden {
                    assert!(
                        !compact.contains(&format!("{prefix}::{module}")),
                        "{} depends on {module}",
                        path.display()
                    );
                }
                assert!(
                    !compact.contains(&format!("use{prefix}::{{"))
                        && !compact.contains(&format!("use{prefix}::*")),
                    "{} must name its dependency module explicitly",
                    path.display()
                );
            }
        }
    }
}

#[test]
fn services_only_share_common_code() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    check_tree(
        &src.join("common"),
        &["writer", "query_service", "dashboard", "server"],
    );
    check_tree(
        &src.join("writer"),
        &["query_service", "dashboard", "server"],
    );
    check_tree(
        &src.join("query_service"),
        &["writer", "dashboard", "server"],
    );
    check_tree(&src.join("dashboard"), &["server"]);
}
