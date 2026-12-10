#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Split deployment: a write server and a read server with its dashboard.
#
#   bash scripts/local-dashboard/check.sh [iceberg|parquet|iceberg-rest] [--check]
#
# iceberg (the default) uses spurdb's defaults: a sqlite catalog in the storage path; iceberg-sql is an alias.
# Verifies the chain, then keeps both servers up until Ctrl-C.
# --check exits after the checks instead. Data and logs stay in $W.
set -euo pipefail

MODE=iceberg; HOLD=1
for a in "$@"; do
  case $a in parquet|iceberg|iceberg-rest) MODE=$a ;; iceberg-sql) MODE=iceberg ;; --check) HOLD=0 ;;
    *) echo "usage: check.sh [iceberg|parquet|iceberg-rest] [--check]" >&2; exit 2 ;; esac
done
HERE=$(cd "$(dirname "$0")" && pwd)
PORT=${SPURDB_DASHBOARD_PORT:-15318}
READ_PORT=$((PORT + 1)); READ_METRICS=$((PORT + 2)); REST_PORT=$((PORT + 3))
UI_PORT=$((PORT + 4)); UI_METRICS=$((PORT + 5))
fail() { echo "FAIL: $*" >&2; [ -z "${W:-}" ] || echo "logs: $W" >&2; exit 1; }
need() { command -v "$1" >/dev/null || fail "missing $1 — install: $2"; }
need git "your package manager"; need cargo "https://rustup.rs"; need curl "your package manager"; need python3 "your package manager"
need uv "https://docs.astral.sh/uv/"
need npm "https://nodejs.org"
[ "$MODE" = iceberg-rest ] && need docker "https://docs.docker.com/get-docker/"
ROOT=$(git -C "$HERE" rev-parse --show-toplevel)
# Realpath: the REST catalog writes this path into metadata and the host reads it back.
W=$(cd "$(mktemp -d "${TMPDIR:-/tmp}/spurdb-dashboard.XXXX")" && pwd -P)
PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null && wait "$p" 2>/dev/null; done
  [ "$MODE" = iceberg-rest ] && docker rm -f "spurdb-dashboard-rest-$PORT" >/dev/null 2>&1
  return 0
}
trap cleanup EXIT
wait_http() { for _ in $(seq 1 150); do curl -fs -o /dev/null "$1" && return 0; sleep 0.2; done; fail "$1 never came up"; }

cd "$ROOT"
# Release spurdb embeds dashboard/dist at compile time; debug reads it from disk, so build it first either way.
if [ ! -f dashboard/dist/index.html ] || [ -n "${SPURDB_DASHBOARD_REBUILD:-}" ]; then
  (cd dashboard && npm ci --silent && npm run build --silent) > "$W/npm.log" 2>&1 || fail "frontend build: $(tail -5 "$W/npm.log")"
fi
# Shared target dir: a binary there may be another checkout's, so always rebuild here.
cargo build -q --no-default-features --features duckdb-bundled,dashboard --bin spurdb
BIN=$(cargo metadata --format-version 1 --no-deps | python3 -c 'import json,sys;print(json.load(sys.stdin)["target_directory"])')/debug

# Tables go under $STORE/default_db/traces/traces_table.
cd "$W"
STORE="$W/store"
case $MODE in
  parquet) SINK_ENV=(SPURDB_TABLE_FORMAT=parquet) ;;
  iceberg) SINK_ENV=(SPURDB_ICEBERG_COMMIT_INTERVAL_MS=500) ;;
  iceberg-rest)
    docker info >/dev/null 2>&1 || fail "Docker is not running; ask before starting it"
    mkdir -p "$W/wh" && chmod 777 "$W/wh"
    docker run -d --rm --name "spurdb-dashboard-rest-$PORT" -p "$REST_PORT:8181" -v "$W/wh:$W/wh" \
      -e CATALOG_WAREHOUSE="file://$W/wh" apache/iceberg-rest-fixture >/dev/null
    wait_http "http://127.0.0.1:$REST_PORT/v1/config"
    STORE="$W/wh"
    SINK_ENV=(SPURDB_ICEBERG_CATALOG=rest
              SPURDB_ICEBERG_CATALOG_URI="http://127.0.0.1:$REST_PORT"
              SPURDB_ICEBERG_COMMIT_INTERVAL_MS=500) ;;
esac

# A 200 means durable, so reading straight after it is fair.
env SPURDB_WRITER_HOST="127.0.0.1:$PORT" \
  "${SINK_ENV[@]}" "$BIN/spurdb" start-server --storage-path "$STORE" --services writer > "$W/server.log" 2>&1 &
PIDS+=($!)
wait_http "http://127.0.0.1:$PORT/health"
code=$(curl -s -o "$W/write.out" -w '%{http_code}' -H 'Content-Type: application/json' \
  --data-binary @"$ROOT/scripts/local-e2e/traces.json" "http://127.0.0.1:$PORT/v1/traces")
[ "$code" = 200 ] || fail "write returned $code: $(cat "$W/write.out")"
echo "write: 200"

env SPURDB_QUERY_HOST="127.0.0.1:$READ_PORT" SPURDB_QUERY_METRICS_HOST="127.0.0.1:$READ_METRICS" \
  SPURDB_DASHBOARD_HOST="127.0.0.1:$UI_PORT" SPURDB_DASHBOARD_METRICS_ADDR="127.0.0.1:$UI_METRICS" \
  "${SINK_ENV[@]}" "$BIN/spurdb" start-server --storage-path "$STORE" --services query_service > "$W/read.log" 2>&1 &
PIDS+=($!)
wait_http "http://127.0.0.1:$READ_METRICS/health"

# ADBC, the way any client connects; no credentials are needed.
adbc=$(uv run -q --no-project --with adbc-driver-flightsql --with pyarrow python -I -W ignore -c "
import sys, adbc_driver_flightsql.dbapi as f
with f.connect(sys.argv[1]) as c, c.cursor() as k:
    k.execute('SELECT count(*) FROM traces'); print(k.fetchall())" "grpc://127.0.0.1:$READ_PORT" 2>&1 | tail -1)
echo "adbc: $adbc"
[ "$adbc" = "[(3,)]" ] || fail "ADBC read: $adbc"

wait_http "http://127.0.0.1:$UI_METRICS/health"

UI="http://127.0.0.1:$UI_PORT"
# The fixture straddles midnight UTC on 2026-02-10.
RANGE='from=2026-02-10T00:00:00Z&to=2026-02-12T00:00:00Z'
traces() { curl -fs "$UI/api/traces?$RANGE" | python3 -c 'import json,sys;print(len(json.load(sys.stdin)["rows"]))'; }
n=$(traces) || fail "GET /api/traces: $(tail -3 "$W/read.log")"
echo "dashboard /api/traces: $n"
[ "$n" = 1 ] || fail "UI traces: $n, want 1"
code=$(curl -s -o /dev/null -w '%{http_code}' "$UI/")
[ "$code" = 200 ] || fail "GET / returned $code (503 means dashboard/dist was not built)"

echo "PASS $MODE  (data: $W)"
[ "$HOLD" = 1 ] || exit 0
cat <<EOF

  UI          $UI          (range: Feb 10-11 2026)
  ADBC        grpc://127.0.0.1:$READ_PORT
  write      http://127.0.0.1:$PORT/v1/traces

  Ctrl-C stops everything.
EOF
wait
