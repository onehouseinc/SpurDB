// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useEffect, useState } from "react";
import { getSpan, type Node, type Range, type SpanEvent, type SpanPayload } from "../api";
import { formatCost, formatDuration, formatNumber } from "../format";
import { formatLocal } from "../time";
import s from "./Drawer.module.css";

const TRUNC = "_truncated";
// Truncation flags use column names; show the section titles instead.
const LABELS: Record<string, string> = { attributes: "span attributes" };
const entries = (m: Record<string, unknown> | undefined) => Object.entries(m ?? {});

// Payload attributes the server maps into input/output (src/writer/convert.rs);
// hidden from "span attributes" while those panels show something.
const PAYLOAD_KEYS = new Set([
  "gen_ai.input.messages", "gen_ai.output.messages", "gen_ai.system_instructions",
  "gen_ai.tool.call.arguments", "gen_ai.tool.call.result", "gen_ai.prompt", "gen_ai.completion",
  "trace.observation.input", "trace.observation.output", "input.value", "output.value",
  "traceloop.entity.input", "traceloop.entity.output", "mlflow.spanInputs", "mlflow.spanOutputs",
  "ai.prompt", "ai.prompt.messages", "ai.response.text", "ai.response.object", "ai.response.toolCalls",
  "ai.result.text", "ai.result.object", "ai.result.toolCalls", "ai.toolCall.args", "ai.toolCall.result",
]);
const PAYLOAD_PREFIXES = ["gen_ai.prompt.", "gen_ai.completion.", "llm.input_messages.", "llm.output_messages."];
const isPayload = (k: string) => PAYLOAD_KEYS.has(k) || PAYLOAD_PREFIXES.some((x) => k.startsWith(x));

// Resource attributes that "details" already shows under a column name.
const RESOURCE_COLUMNS: Record<string, string> = {
  "service.name": "service_name",
  "service.version": "service_version",
  "deployment.environment.name": "environment",
  "telemetry.sdk.language": "telemetry_sdk_language",
  "telemetry.sdk.name": "telemetry_sdk_name",
  "telemetry.sdk.version": "telemetry_sdk_version",
};

type Entries = [string, unknown][];
const split = (all: Entries, hide: (k: string, v: unknown) => boolean): [Entries, Entries] => [
  all.filter(([k, v]) => !hide(k, v)),
  all.filter(([k, v]) => hide(k, v)),
];

const squash = (t: string) => t.replace(/\s+/g, "");

/** Pretty only when lossless: a round trip that changes anything (big ints, 1.0, escapes, dup keys) shows raw. */
export function pretty(text: string | null): string {
  if (text === null) return "—";
  try {
    const v: unknown = JSON.parse(text);
    if (v !== null && typeof v === "object" && squash(JSON.stringify(v)) === squash(text)) {
      return JSON.stringify(v, null, 2);
    }
  } catch {
    // Not JSON, or cut mid-value by truncation.
  }
  return text;
}

function show(v: unknown): string {
  return typeof v === "string" ? v : JSON.stringify(v);
}

function truncatedFields(p: SpanPayload): string[] {
  const out: string[] = [];
  if (p.input_truncated) out.push("input");
  if (p.output_truncated) out.push("output");
  for (const [k, v] of Object.entries(p.attributes)) {
    if (k.endsWith(TRUNC) && v === true) out.push(LABELS[k.slice(0, -TRUNC.length)] ?? k.slice(0, -TRUNC.length));
  }
  return out;
}

type State = { kind: "loading" } | { kind: "error"; message: string } | { kind: "ok"; payload: SpanPayload };

interface Props {
  traceId: string;
  node: Node;
  range: Range;
}

export function SpanPanel({ traceId, node, range }: Props) {
  const [state, setState] = useState<State>({ kind: "loading" });
  const { span_id } = node;

  useEffect(() => {
    let live = true;
    setState({ kind: "loading" });
    getSpan(traceId, span_id, range).then(
      (payload) => live && setState({ kind: "ok", payload }),
      (e: Error) => live && setState({ kind: "error", message: e.message }),
    );
    return () => {
      live = false;
    };
  }, [traceId, span_id, range.from, range.to]);

  const duration = node.end ? Date.parse(node.end) - Date.parse(node.start) : null;
  return (
    <div>
      <h3 className={s.title}>{node.name}</h3>
      <dl className={s.facts}>
        <dt>type</dt>
        <dd>{node.type ?? "—"}</dd>
        <dt>level</dt>
        <dd>{node.level ?? "—"}</dd>
        <dt>start</dt>
        <dd>{formatLocal(node.start)}</dd>
        <dt>duration</dt>
        <dd>{formatDuration(duration)}</dd>
        <dt>model</dt>
        <dd>{node.model ?? "—"}</dd>
        <dt>usage</dt>
        <dd>
          {formatNumber(node.usage_input)} in · {formatNumber(node.usage_output)} out · {formatNumber(node.usage_total)} total
        </dd>
        <dt>cost</dt>
        <dd>{formatCost(node.cost, node.cost_estimated)}</dd>
      </dl>
      {state.kind === "loading" && <div className={s.state}>loading payload…</div>}
      {state.kind === "error" && (
        <div role="alert" className={s.error}>
          {state.message}
        </div>
      )}
      {state.kind === "ok" && <Payload p={state.payload} />}
    </div>
  );
}

function Payload({ p }: { p: SpanPayload }) {
  const cut = truncatedFields(p);
  const attrs = Object.entries(p.attributes).filter(([k]) => !k.endsWith(TRUNC));
  const meta = Object.entries(p.metadata);
  const hasPayload = p.input !== null || p.output !== null;
  const [spanAttrs, spanHidden] = split(entries(p.span_attributes), (k) => hasPayload && isPayload(k));
  const [resource, resourceHidden] = split(entries(p.resource_attributes), (k, v) => {
    const col = RESOURCE_COLUMNS[k];
    return col !== undefined && p.attributes[col] === v;
  });
  return (
    <>
      {cut.length > 0 && (
        <div role="note" className={s.notice}>
          Truncated to 64 KiB by the server: {cut.join(", ")}
        </div>
      )}
      <div className={s.section}>input</div>
      <pre className={s.pre} data-testid="input">
        {pretty(p.input)}
      </pre>
      <div className={s.section}>output</div>
      <pre className={s.pre} data-testid="output">
        {pretty(p.output)}
      </pre>
      <KV title="metadata" entries={meta} />
      <KV title="span attributes" entries={spanAttrs} hidden={spanHidden} hiddenWhere="as input or output" />
      <Events events={p.events ?? []} />
      <KV title="details" entries={attrs} />
      <KV title="resource attributes" entries={resource} hidden={resourceHidden} hiddenWhere="in details" />
      <KV title="scope attributes" entries={entries(p.scope_attributes)} />
    </>
  );
}

function Events({ events }: { events: SpanEvent[] }) {
  if (events.length === 0) return null;
  return (
    <>
      <div className={s.section}>events</div>
      {events.map((e, i) => {
        const { "exception.stacktrace": stack, ...rest } = e.attributes;
        return (
          <div key={i} data-testid="event">
            <div className={s.facts}>
              <strong>{e.name || "(unnamed)"}</strong> · {formatLocal(e.time)}
              {e.dropped_attributes_count ? ` · ${e.dropped_attributes_count} attributes dropped by the SDK` : ""}
            </div>
            <KV title="" entries={Object.entries(rest)} />
            {typeof stack === "string" && stack !== "" && <pre className={s.pre}>{stack}</pre>}
          </div>
        );
      })}
    </>
  );
}

interface KVProps {
  title: string;
  entries: Entries;
  /** Already shown elsewhere in the panel; listed only on request. */
  hidden?: Entries;
  hiddenWhere?: string;
}

function KV({ title, entries, hidden = [], hiddenWhere = "" }: KVProps) {
  const [open, setOpen] = useState(false);
  const rows = open ? [...entries, ...hidden] : entries;
  if (rows.length === 0 && hidden.length === 0) return null;
  return (
    <>
      {title && <div className={s.section}>{title}</div>}
      {rows.length > 0 && (
        <table className={s.kv}>
          <tbody>
            {rows.map(([k, v]) => (
              <tr key={k}>
                <td>{k}</td>
                <td>{show(v)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {hidden.length > 0 && (
        <button type="button" className={s.more} onClick={() => setOpen(!open)}>
          {open ? "hide" : "show"} {hidden.length} {hidden.length === 1 ? "attribute" : "attributes"} shown {hiddenWhere}
        </button>
      )}
    </>
  );
}
