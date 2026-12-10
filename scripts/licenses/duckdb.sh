#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail
dir=${1:?usage: duckdb.sh <crate-dir> <version>}
version=${2:?usage: duckdb.sh <crate-dir> <version>}
source=licenses/duckdb/source.json
expected=$(jq -r '.sha256' "$source")
archive="$dir/$(jq -r '.archive' "$source")"
if command -v sha256sum >/dev/null; then
  actual=$(sha256sum "$archive" | cut -d ' ' -f 1)
else
  actual=$(shasum -a 256 "$archive" | cut -d ' ' -f 1)
fi
if [ "$version" != "$(jq -r '.version' "$source")" ] || [ "$actual" != "$expected" ]; then
  echo 'DuckDB sources changed: review and update licenses/duckdb before releasing.' >&2
  exit 1
fi
cat licenses/duckdb/THIRD-PARTY-LICENSES.txt
printf '\n%s\n' "================================================================================"
printf 'DuckDB sources (%s): license notices in its source files\n\n' "$(jq -r '.upstream_revision' "$source")"
# Files inside the archive carry notices of their own (hyperloglog, re2's rune.cc).
scanned=${SOURCE_NOTICES_CACHE:+$SOURCE_NOTICES_CACHE/duckdb-$actual}
if [ -n "$scanned" ] && [ -f "$scanned" ]; then
  cat "$scanned"
  exit 0
fi
src=$(mktemp -d)
trap 'rm -rf "$src"' EXIT
tar -xzf "$archive" -C "$src"
python3 scripts/licenses/source-notices.py "$src" duckdb > "$src.notices"
cat "$src.notices"
[ -z "$scanned" ] || mv "$src.notices" "$scanned"
rm -f "$src.notices"
