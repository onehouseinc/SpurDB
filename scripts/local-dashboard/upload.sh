#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Check every JSON/request shape before posting OTLP/JSON files or JSONL exports.
set -euo pipefail
URL=http://127.0.0.1:4318
VALIDATE=0
INPUT=
usage() { echo "usage: upload.sh [--url URL] [--validate-only] FILE_OR_DIRECTORY"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
while [ "$#" -gt 0 ]; do
  case $1 in
    --url)
      [ "$#" -ge 2 ] || { usage >&2; exit 2; }
      URL=$2
      shift 2 ;;
    --validate-only) VALIDATE=1; shift ;;
    --help|-h) usage; exit 0 ;;
    --*) usage >&2; exit 2 ;;
    *) [ -z "$INPUT" ] || fail "expected one file or directory"; INPUT=$1; shift ;;
  esac
done
[ -n "$INPUT" ] || { usage >&2; exit 2; }
command -v jq >/dev/null || fail "missing jq"
[ -f "$INPUT" ] || [ -d "$INPUT" ] || fail "not a file or directory: $INPUT"
PAYLOADS=$(mktemp)
RESPONSE=$(mktemp)
FILES=$(mktemp)
trap 'rm -f "$PAYLOADS" "$RESPONSE" "$FILES"' EXIT
files() {
  if [ -d "$INPUT" ]; then
    find "$INPUT" -type f \( -iname '*.json' -o -iname '*.jsonl' \) -print0
  else
    printf '%s\0' "$INPUT"
  fi
}
files > "$FILES" || fail "cannot enumerate trace files: $INPUT"
while IFS= read -r -d '' file; do
  jq -c 'if type == "object" and (.resourceSpans | type == "array") and any(.resourceSpans[]?.scopeSpans[]?.spans[]?; type == "object") then . else error("expected a nonempty OTLP/JSON resourceSpans request") end' "$file" > "$RESPONSE" \
    || fail "invalid trace file: $file"
  [ -s "$RESPONSE" ] || fail "empty trace file: $file"
  cat "$RESPONSE" >> "$PAYLOADS"
done < "$FILES"
[ -s "$PAYLOADS" ] || fail "no OTLP/JSON requests found in: $INPUT"
count=$(wc -l < "$PAYLOADS" | tr -d ' ')
if [ "$VALIDATE" = 1 ]; then
  echo "validated $count requests"
  exit 0
fi
command -v curl >/dev/null || fail "missing curl"
while IFS= read -r payload; do
  code=$(printf '%s' "$payload" | curl -sS -o "$RESPONSE" -w '%{http_code}' \
    -H 'Content-Type: application/json' --data-binary @- "${URL%/}/v1/traces") \
    || fail "request failed: $URL"
  [ "$code" = 200 ] || fail "write returned HTTP $code: $(head -c 1000 "$RESPONSE")"
done < "$PAYLOADS"
echo "posted $count requests"
