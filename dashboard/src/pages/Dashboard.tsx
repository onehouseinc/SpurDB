// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useEffect, useMemo, useState, type ReactNode } from "react";
import { useSearchParams } from "react-router-dom";
import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { getDashboard, type Dashboard as Data, type Item } from "../api";
import { TimeRange } from "../components/TimeRange";
import { formatCost, formatDuration, formatNumber } from "../format";
import s from "./Dashboard.module.css";
import p from "./Pages.module.css";

function Err({ message }: { message: string }) {
  return (
    <div role="alert" className={s.err}>
      {message}
    </div>
  );
}

function Tile<T>({ label, item, render }: { label: string; item: Item<T>; render: (v: T) => string }) {
  return (
    <section role="group" aria-label={label} className={s.tile}>
      <h2 className={s.label}>{label}</h2>
      {item.error !== undefined ? <Err message={item.error} /> : <div className={s.value}>{render(item.data)}</div>}
    </section>
  );
}

function Chart<T>({ title, item, children }: { title: string; item: Item<T[]>; children: (rows: T[]) => ReactNode }) {
  const id = `chart-${title.replace(/\W+/g, "-").toLowerCase()}`;
  let body: ReactNode;
  if (item.error !== undefined) body = <Err message={item.error} />;
  else if (item.data.length === 0) body = <div className={p.muted}>No data in this range.</div>;
  else body = children(item.data);
  return (
    <figure aria-labelledby={id} className={s.chart}>
      <figcaption id={id} className={s.label}>
        {title}
      </figcaption>
      {body}
    </figure>
  );
}

const hourLabel = (iso: string) => new Date(iso).toLocaleString(undefined, { month: "short", day: "numeric", hour: "2-digit" });

function Hourly({ rows, bars }: { rows: { hour: string }[]; bars: { key: string; name: string; color: string }[] }) {
  return (
    <ResponsiveContainer width="100%" height={220}>
      <BarChart data={rows}>
        <CartesianGrid strokeDasharray="3 3" stroke="var(--border)" />
        <XAxis dataKey="hour" tickFormatter={hourLabel} fontSize={11} />
        <YAxis allowDecimals={false} fontSize={11} />
        <Tooltip labelFormatter={(v) => hourLabel(String(v))} />
        {bars.length > 1 && <Legend />}
        {bars.map((b) => (
          <Bar key={b.key} dataKey={b.key} name={b.name} fill={b.color} stackId="h" />
        ))}
      </BarChart>
    </ResponsiveContainer>
  );
}

function Table({ head, rows }: { head: string[]; rows: ReactNode[][] }) {
  return (
    <table className={s.table}>
      <thead>
        <tr>
          {head.map((h, i) => (
            <th key={h} className={i > 0 ? s.num : undefined}>
              {h}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {rows.map((r, i) => (
          <tr key={i}>
            {r.map((c, j) => (
              <td key={j} className={j > 0 ? s.num : undefined}>
                {c}
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}

type State = { kind: "loading" } | { kind: "error"; message: string } | { kind: "ok"; data: Data };

export function Dashboard() {
  const [params, setParams] = useSearchParams();
  const from = params.get("from") || undefined;
  const to = params.get("to") || undefined;
  const range = useMemo(() => ({ from, to }), [from, to]);
  const [state, setState] = useState<State>({ kind: "loading" });

  useEffect(() => {
    let live = true;
    setState({ kind: "loading" });
    getDashboard(range).then(
      (data) => live && setState({ kind: "ok", data }),
      (e: Error) => live && setState({ kind: "error", message: e.message }),
    );
    return () => {
      live = false;
    };
  }, [range]);

  const d = state.kind === "ok" ? state.data : null;
  return (
    <div className={p.page}>
      <div className={p.toolbar}>
        <h1 className={p.title}>Dashboard</h1>
        <TimeRange value={d?.range ?? null} onChange={(r) => setParams({ from: r.from, to: r.to })} />
      </div>
      {state.kind === "loading" && <div className={p.muted}>loading…</div>}
      {state.kind === "error" && (
        <div role="alert" className={p.error}>
          {state.message}
        </div>
      )}
      {d && (
        <>
          <div className={s.tiles}>
            <Tile label="Traces" item={d.tiles.traces} render={formatNumber} />
            <Tile label="Observations" item={d.tiles.observations} render={formatNumber} />
            <Tile label="p95 trace latency" item={d.tiles.p95_trace_duration_ms} render={formatDuration} />
            <Tile label="Traces with errors" item={d.tiles.trace_error_pct} render={(v) => `${Math.round(v * 10) / 10}%`} />
            <Tile label="Total cost" item={d.tiles.cost} render={(c) => formatCost(c.cost_total, c.cost_estimated, c.cost_partial)} />
          </div>
          <div className={s.charts}>
            <Chart title="Traces per hour" item={d.charts.traces_per_hour}>
              {(rows) => <Hourly rows={rows} bars={[{ key: "traces", name: "traces", color: "var(--accent)" }]} />}
            </Chart>
            <Chart title="Errors and warnings per hour" item={d.charts.errors_per_hour}>
              {(rows) => (
                <Hourly
                  rows={rows}
                  bars={[
                    { key: "errors", name: "errors", color: "var(--danger)" },
                    { key: "warnings", name: "warnings", color: "var(--warn)" },
                  ]}
                />
              )}
            </Chart>
            <Chart title="Latency by model (generations)" item={d.charts.latency_by_model}>
              {(rows) => (
                <>
                  <ResponsiveContainer width="100%" height={220}>
                    <BarChart data={rows.map((r) => ({ ...r, model: r.model ?? "unknown" }))}>
                      <CartesianGrid strokeDasharray="3 3" stroke="var(--border)" />
                      <XAxis dataKey="model" fontSize={11} />
                      <YAxis unit="ms" fontSize={11} />
                      <Tooltip formatter={(v) => formatDuration(Number(v))} />
                      <Legend />
                      <Bar dataKey="p50_ms" name="p50" fill="var(--t-span)" />
                      <Bar dataKey="p95_ms" name="p95" fill="var(--t-generation)" />
                      <Bar dataKey="p99_ms" name="p99" fill="var(--t-tool)" />
                    </BarChart>
                  </ResponsiveContainer>
                  <Table
                    head={["Model", "Count", "p50", "p95", "p99"]}
                    rows={rows.map((r) => [r.model ?? "unknown", formatNumber(r.n), formatDuration(r.p50_ms), formatDuration(r.p95_ms), formatDuration(r.p99_ms)])}
                  />
                </>
              )}
            </Chart>
            <Chart title="Top observation names" item={d.charts.top_names}>
              {(rows) => <Table head={["Name", "Count", "p50 latency"]} rows={rows.map((r) => [r.name ?? "—", formatNumber(r.n), formatDuration(r.p50_ms)])} />}
            </Chart>
            <Chart title="Cost by model" item={d.charts.cost_by_model}>
              {(rows) => (
                <Table
                  head={["Model", "Cost"]}
                  rows={rows.map((r) => [r.model, formatCost(r.cost_total, r.cost_estimated, r.cost_partial)])}
                />
              )}
            </Chart>
          </div>
        </>
      )}
    </div>
  );
}
