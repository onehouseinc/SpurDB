<!-- Copyright 2026 Onehouse, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Claude Code telemetry

Claude Code can export a trace for each turn: one root span for the interaction,
a span for every model request and tool call, and child spans for permission
waiting and tool execution. SpurDB writes those spans to its trace table, where
you can query them with SQL or browse them in the trace explorer.

Claude Code also exports metrics and log events. SpurDB accepts OTLP traces only:
`POST /v1/metrics` and `POST /v1/logs` answer `501 Not Implemented`. Set both
exporters to `none` in the configuration below.

## Start SpurDB

Run the writer, query service and UI in one process with
[the Quickstart](../README.md#quickstart), or start just the writer:

```bash
spurdb start-server --storage-path ./spurdb-data
```

The writer listens on `0.0.0.0:4318`, the query service on `8815` and the UI on
`8080`. Check the write endpoint before configuring Claude Code:

```bash
curl -fsS http://127.0.0.1:4318/health
```

## Enable tracing

Claude Code reads telemetry variables once, at startup. Set them before you
launch it, then restart any session that was already running.

### From the shell

Start Claude Code from a shell that has these variables:

```bash
CLAUDE_CODE_ENABLE_TELEMETRY=1 \
CLAUDE_CODE_ENHANCED_TELEMETRY_BETA=1 \
OTEL_TRACES_EXPORTER=otlp \
OTEL_METRICS_EXPORTER=none \
OTEL_LOGS_EXPORTER=none \
OTEL_EXPORTER_OTLP_TRACES_PROTOCOL=http/protobuf \
OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:4318/v1/traces \
claude
```

`OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` must be `http/protobuf` or `http/json`.
SpurDB has no OTLP/gRPC listener, so `grpc` fails to connect.

`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` takes the full `/v1/traces` URL. If you set
the common `OTEL_EXPORTER_OTLP_ENDPOINT` instead, the exporter appends the path
itself; use one or the other, not both.

For a SpurDB instance on another host, replace `127.0.0.1:4318` with its
reachable address. SpurDB has no authentication, so keep the writer on a private
network or put an authenticating proxy in front of it.

### From user settings

To trace every session without exporting variables in each shell, add the same
values to the `env` block of `~/.claude/settings.json`:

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

Claude Code ignores these exporter variables in a repository's
`.claude/settings.json` and `.claude/settings.local.json`, so a project cannot
turn telemetry on for you. Use user or managed settings, or your shell. Managed
settings can also override the endpoint and protocol; run `/status` in Claude
Code to see which values a session is using.

### Optional content and resource attributes

Spans redact prompt text, tool arguments and tool content by default. Add these
to include content, knowing it may contain source code, paths or secrets:

| Variable | Content |
|---|---|
| `OTEL_LOG_USER_PROMPTS=1` | The user prompt and model responses |
| `OTEL_LOG_TOOL_DETAILS=1` | Tool arguments such as commands, file paths and skill names |
| `OTEL_LOG_TOOL_CONTENT=1` | Tool output, as a `tool.output` span event |

Tool content also needs detailed beta tracing (`ENABLE_BETA_TRACING_DETAILED=1`
and `BETA_TRACING_ENDPOINT`), which is meant for debugging rather than
production. Content is truncated at 60 KB by default. Set
`OTEL_RESOURCE_ATTRIBUTES` to add your own resource attributes, for example
`OTEL_RESOURCE_ATTRIBUTES="team.id=platform,cost_center=engineering"`; they stay
queryable in `resource_attributes`.

## What SpurDB stores

Claude Code sends one trace per turn. A turn that runs one tool looks like this:

```text
claude_code.interaction              AGENT
├── claude_code.llm_request          GENERATION
├── claude_code.tool                 TOOL
│   ├── claude_code.tool.blocked_on_user   TOOL
│   └── claude_code.tool.execution         TOOL
└── claude_code.llm_request          GENERATION
```

The writer recognizes Claude Code's `span.type` attribute, so those spans get
the types shown above. It also fills the usual columns:

| Column | Source |
|---|---|
| `service_name` | Resource `service.name`: `claude-code` for terminal sessions, `claude-code-desktop` for local Code tab sessions |
| `name` | Span name, for example `claude_code.llm_request` |
| `user_id` | Standard `user.id` span attribute, an anonymous per-installation id |
| `session_id` | Standard `session.id` span attribute |
| `provided_model_name` | `model`, also set as `gen_ai.request.model` |
| `provider_name` | `gen_ai.system`, always `anthropic` |
| `parent_span_id` | The span's parent; the interaction root's parent is `t-<trace_id>` |
| `events` | Retry attempts appear as `gen_ai.request.attempt` span events |

Claude Code's token counts are not the `gen_ai.usage.*` names. They stay in the
`attributes` map as `input_tokens`, `output_tokens`, `cache_read_tokens` and
`cache_creation_tokens`; `input_tokens` excludes prompt-cache reads and writes.
Other useful attributes include `stop_reason`, `success`, `tool_name`,
`tool_use_id`, `bash_command_class` and `duration_ms`. Identity attributes such
as `user.email`, `organization.id` and `user.account_uuid` also stay in
`attributes` rather than becoming columns.

A write request returns `200` after its data files and recovery markers are
durable. The Iceberg snapshot that makes the rows queryable is published in the
background, on the commit interval (2 seconds by default), so allow a few
seconds after the turn ends; Claude Code also batches spans for 5 seconds by
default.

## Verify the trace

Open <http://127.0.0.1:8080>, or query the table. With the Python client from
the Quickstart:

```bash
python -W ignore -c "
import adbc_driver_flightsql.dbapi as f
with f.connect('grpc://127.0.0.1:8815') as c, c.cursor() as k:
    k.execute('''SELECT name, type, provided_model_name,
       attributes['input_tokens'] AS input_tokens,
       attributes['output_tokens'] AS output_tokens
FROM traces_latest
WHERE service_name LIKE 'claude-code%'
ORDER BY start_time''')
    print(k.fetch_arrow_table().to_pandas().to_string(index=False))"
```

A turn with one model call and one tool shows rows like these:

```text
name                                type        provided_model_name  input_tokens  output_tokens
claude_code.interaction             AGENT                                        None          None
claude_code.llm_request             GENERATION  claude-opus-4-8            1200           345
claude_code.tool                    TOOL                                         None          None
claude_code.tool.blocked_on_user    TOOL                                         None          None
claude_code.tool.execution          TOOL                                         None          None
```

Group a session and read tool names from the attribute map:

```sql
SELECT trace_id, name, type, start_time, attributes['tool_name'] AS tool
FROM traces_latest
WHERE session_id = '<session.id>'
ORDER BY start_time
```

If you send the same turn twice, `traces` keeps both writes and `traces_latest`
keeps the newest row per `trace_id:span_id`.

## Troubleshooting

| Symptom | Check |
|---|---|
| No spans appear | Set the variables before starting Claude Code; run `/status`; check `curl http://127.0.0.1:4318/health`; allow the 5-second export interval and 2-second commit interval |
| `connection refused` | The writer's host and port, and that a remote firewall allows them |
| Errors mentioning `501` | `OTEL_METRICS_EXPORTER` and `OTEL_LOGS_EXPORTER` must be `none`; SpurDB writes traces only |
| Exporter reports a gRPC or protocol error | Use `http/protobuf` (recommended) or `http/json`; gRPC is not supported |
| Prompts are `<REDACTED>` or tool input is missing | Set `OTEL_LOG_USER_PROMPTS=1`; tool content also needs detailed beta tracing |
| Rows are missing from a project session | Claude Code ignores exporter variables in project and local settings; use user or managed settings |
| Traces land on the wrong day | Spans are partitioned by the UTC calendar day of `start_time` |
| Desktop sessions are absent from a `service_name = 'claude-code'` filter | Local Code tab sessions use `claude-code-desktop`; filter with `LIKE 'claude-code%'` |
| User or account columns are empty | `user.id` and `session.id` are columns; `user.email`, `organization.id` and `user.account_uuid` stay in `attributes` |

## Setup skill

This repository includes a Claude Code skill, `spurdb-claude-code`, that walks
through the same steps: start the server, install the environment variables,
run a turn and verify the rows. Start Claude Code in the repository and run
`/spurdb-claude-code`.
