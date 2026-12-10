#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Checks that a release spurdb binary serves the embedded frontend, not the
# "Frontend not built" page. Only release builds embed dashboard/dist, so this runs where
# release binaries are built. Usage: scripts/dashboard-embed-smoke.sh target/release/spurdb
set -euo pipefail

bin=${1:?usage: $0 <path to release spurdb>}
out=$(mktemp)
work=$(mktemp -d)
mkdir -p "$work/data/default_db/traces/traces_table"
SPURDB_QUERY_CACHE_DIR="$work/cache" SPURDB_TABLE_FORMAT=parquet \
SPURDB_QUERY_HOST=127.0.0.1:18815 SPURDB_QUERY_METRICS_HOST=127.0.0.1:19464 \
SPURDB_DASHBOARD_HOST=127.0.0.1:18080 SPURDB_DASHBOARD_METRICS_ADDR=127.0.0.1:19465 \
  "$bin" start-server --storage-path "$work/data" --services query_service &
pid=$!
trap 'kill $pid; wait $pid; rm -f "$out"; rm -rf "$work"' EXIT
# curl -f also fails on the "not built" page, which is a 503.
for _ in $(seq 30); do curl -fsS -o "$out" http://127.0.0.1:18080/ && break; sleep 1; done
grep -q 'id="root"' "$out"
grep -q '/assets/index-' "$out"
! grep -q 'Frontend not built' "$out"
echo "dashboard-embed-smoke: $bin serves the embedded frontend"
