#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail
dir=${1:?usage: check-archives.sh <artifact-dir>}
shopt -s nullglob
archives=("$dir"/spurdb-*.tar.xz)
[ "${#archives[@]}" -gt 0 ] || { echo 'No release binary archives found' >&2; exit 1; }
for archive in "${archives[@]}"; do
  files=$(tar -tf "$archive")
  for name in LICENSE.txt NOTICE LICENSE.third-party LICENSE.rust-standard-library.html; do
    path=$(printf '%s\n' "$files" | awk -F / -v name="$name" '$NF == name { print }')
    [ -n "$path" ] || { echo "$archive: missing $name" >&2; exit 1; }
    [ -n "$(tar -xOf "$archive" "$path")" ] || { echo "$archive: empty $name" >&2; exit 1; }
  done
  echo "License files present in $archive"
done
