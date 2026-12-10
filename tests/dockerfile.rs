// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `/debug/pprof` has no auth, so the profiler must stay out of every image.

#[test]
fn no_image_builds_spurdb_with_the_profiler() {
    let dockerfile = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/Dockerfile"))
        .expect("read Dockerfile");
    let builds: Vec<&str> = dockerfile
        .lines()
        .filter(|line| line.contains("cargo build"))
        .collect();
    assert!(!builds.is_empty(), "found no cargo build in the Dockerfile");
    for line in builds {
        assert!(
            !line.contains("profile"),
            "profiler built into an image: {line}"
        );
    }
}
