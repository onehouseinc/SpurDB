---
name: spurdb-claude-code
description: Set up Claude Code to send OpenTelemetry traces to a running SpurDB server and verify the rows. Use when the user asks to trace Claude Code sessions in SpurDB, debug missing Claude Code telemetry, or configure OpenTelemetry export for Claude Code.
---
<!-- Copyright 2026 Onehouse, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Send Claude Code traces to SpurDB

Follow these steps in order. Ask before changing a user's global settings or
starting long-running processes, and report the exact command you ran.

## 1. Check SpurDB

The writer must be reachable at the address Claude Code will export to:

```bash
curl -fsS http://127.0.0.1:4318/health
```

If nothing answers, start a server in a separate terminal or background job, and
leave it running:

```bash
spurdb start-server --storage-path ./spurdb-data
```

The UI is at <http://127.0.0.1:8080>, the SQL endpoint at `grpc://127.0.0.1:8815`.
SpurDB has no authentication, so keep the listeners on a trusted network.

## 2. Configure Claude Code

Claude Code reads telemetry variables once, at startup. Choose one of these:

**Shell.** Print the exports for the current shell, then ask the user to start
`claude` from it:

```bash
export CLAUDE_CODE_ENABLE_TELEMETRY=1
export CLAUDE_CODE_ENHANCED_TELEMETRY_BETA=1
export OTEL_TRACES_EXPORTER=otlp
export OTEL_METRICS_EXPORTER=none
export OTEL_LOGS_EXPORTER=none
export OTEL_EXPORTER_OTLP_TRACES_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:4318/v1/traces
```

**User settings.** With the user's approval, merge these keys into the `env`
block of `~/.claude/settings.json`. Keep the existing file content; do not
replace other settings.

```json
{
  "env": {
    "CLAUDE_CODE_ENABLE_TELEMETRY": "1",
    "CLAUDE_CODE_ENHANCED_TELEMETRY_BETA": "1",
    "OTEL_TRACES_EXPORTER": "otlp",
    "OTEL_METRICS_EXPORTER": "none",
    "OTEL_LOGS_EXPORTER": "none",
    "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "http/protobuf",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://127.0.0.1:4318/v1/traces"
  }
}
```

Do not put these in the repository's `.claude/settings.json` or
`.claude/settings.local.json`: Claude Code ignores exporter variables there.

Use `http/protobuf` or `http/json`. SpurDB has no OTLP/gRPC listener. Keep the
full `/v1/traces` path in `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`.

## 3. Restart and run a turn

Ask the user to restart Claude Code so it reads the new environment, then submit
one short prompt that uses a tool, for example "list the files in this
directory". Traces appear after Claude Code's 5-second export interval and
SpurDB's 2-second snapshot commit.

## 4. Verify

Run a SQL query through the Python client:

```bash
python -W ignore -c "
import adbc_driver_flightsql.dbapi as f
with f.connect('grpc://127.0.0.1:8815') as c, c.cursor() as k:
    k.execute('''SELECT name, type, provided_model_name,
       attributes['input_tokens'] AS input_tokens
FROM traces_latest
WHERE service_name LIKE 'claude-code%'
ORDER BY start_time''')
    print(k.fetch_arrow_table().to_pandas().to_string(index=False))"
```

Expect an `AGENT` row named `claude_code.interaction`, `GENERATION` rows named
`claude_code.llm_request` with a model and token counts, and `TOOL` rows for
`claude_code.tool` and its children. `session_id` and `user_id` hold the
standard `session.id` and `user.id` attributes.

If the Python client is missing, the UI at <http://127.0.0.1:8080> is enough to
confirm the trace arrived.

## Troubleshooting

- **Nothing appears:** confirm the variables were set before Claude Code
  started, run `/status`, and check whether managed settings override the
  endpoint.
- **`501` responses:** disable metrics and logs exporters with `none`; SpurDB
  writes traces only.
- **Connection or protocol errors:** use `http/protobuf`; gRPC is unsupported.
- **Prompts show `<REDACTED>`:** set `OTEL_LOG_USER_PROMPTS=1` before starting
  Claude Code. Tool content also needs detailed beta tracing.
- **Desktop sessions missing:** filter with `service_name LIKE 'claude-code%'`;
  local Code tab sessions use `claude-code-desktop`.
- **Duplicate rows:** `traces` keeps every write. Query `traces_latest` for one
  row per span.

Full setup, privacy and query details are in `docs/claude-code.md`.
