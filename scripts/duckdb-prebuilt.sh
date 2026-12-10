#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Downloads DuckDB's prebuilt static libraries for a target, verifies them, and prints
# the variables that make `--features duckdb-engine` link them instead of compiling
# DuckDB (see build.rs). CI appends the output to $GITHUB_ENV.
#
#   bash scripts/duckdb-prebuilt.sh <dir> [target-triple]   # default: the host
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

dir=${1:?usage: $0 <dir> [target-triple]}
target=${2:-$(rustc -vV | sed -n 's/^host: //p')}

# Must match the DuckDB that libduckdb-sys pins; checked below.
version=v2.0.0
case "$target" in
  x86_64-unknown-linux-gnu) asset=linux-amd64 sha=112d62c980f5447cd303a70b3dacbc09acd41ccb4ef6d154e8629f543a0f8568 ;;
  aarch64-unknown-linux-gnu) asset=linux-arm64 sha=8171b4842e68a85b2e82b342d3bf7b542a88fd6666e0c18438d7b459012494ee ;;
  aarch64-apple-darwin) asset=osx-arm64 sha=c3a571e6d4a0da97534c631df463ab13c07f8cf78049625f5df936b7beaab9ce ;;
  x86_64-apple-darwin) asset=osx-amd64 sha=7e6101ddc8de73e8dcc66f790e658e07891165d026992b40ceba20e50b01f8ec ;;
  *) echo "duckdb-prebuilt: no prebuilt DuckDB for $target" >&2; exit 1 ;;
esac

sys=$(cargo metadata --locked --format-version 1 --features duckdb-engine \
  | jq -r '.packages[] | select(.name == "libduckdb-sys") | .manifest_path' | xargs dirname)
pinned=$(sed -n 's/^DUCKDB_RELEASE_VERSION=//p' "$sys/.duckdb-release")
if [ "$pinned" != "$version" ]; then
  echo "duckdb-prebuilt: libduckdb-sys pins DuckDB $pinned, this script $version; update both together" >&2
  exit 1
fi

mkdir -p "$dir"
dir="$(cd "$dir" && pwd)/$version-$asset"
if [ ! -d "$dir" ]; then
  tmp=$(mktemp -d "$dir.XXXXXX")
  trap 'rm -rf "$tmp"' EXIT
  archive="$tmp/duckdb-static-libs-$asset.tar.gz"
  curl -fsSL -o "$archive" "https://github.com/duckdb/duckdb/releases/download/$version/duckdb-static-libs-$asset.tar.gz"
  echo "$sha  $archive" | shasum -a 256 -c - >&2
  tar -xzf "$archive" -C "$tmp"
  rm "$archive"
  # Renamed last, so an interrupted download or extraction is never reused.
  mv "$tmp" "$dir"
fi

echo "DUCKDB_LIB_DIR=$dir"
echo "DUCKDB_INCLUDE_DIR=$dir"
echo "DUCKDB_STATIC=1"
