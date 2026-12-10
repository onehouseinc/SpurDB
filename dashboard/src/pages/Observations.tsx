// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { listObservations, type ObservationRow } from "../api";
import type { Column } from "../components/DataTable";
import type { FilterDef } from "../components/FilterChips";
import { ListView } from "../components/ListView";
import { cx } from "../components/cx";
import { usePeek } from "../components/usePeek";
import { formatCost, formatDuration, formatNumber } from "../format";
import { formatLocal, observationDetailRange } from "../time";
import { useList, type Fetch } from "../useList";
import s from "./Pages.module.css";

// Mirrors ObsType and Level in src/dashboard/params.rs.
const TYPES = ["SPAN", "GENERATION", "EVENT", "AGENT", "TOOL", "CHAIN", "RETRIEVER", "EVALUATOR", "EMBEDDING", "GUARDRAIL"];
const LEVELS = ["DEBUG", "DEFAULT", "WARNING", "ERROR"];

const FILTERS: FilterDef[] = [
  { key: "name", label: "name contains", kind: "text" },
  { key: "model", label: "model", kind: "text" },
  { key: "type", label: "type", kind: "select", options: TYPES },
  { key: "level", label: "level ≥", kind: "select", options: LEVELS },
];
const QUERY_KEYS = ["from", "to", ...FILTERS.map((f) => f.key)];

const COLUMNS: Column<ObservationRow>[] = [
  { key: "start", header: "Start", render: (r) => formatLocal(r.start_time) },
  { key: "type", header: "Type", render: (r) => r.type ?? "—" },
  { key: "name", header: "Name", render: (r) => r.name ?? "—" },
  { key: "trace", header: "Trace", render: (r) => <span className={s.mono}>{r.trace_id}</span> },
  { key: "model", header: "Model", render: (r) => r.model ?? "—" },
  { key: "latency", header: "Latency", align: "right", render: (r) => formatDuration(r.latency_ms) },
  {
    key: "usage",
    header: "Usage in / out / total",
    align: "right",
    render: (r) => `${formatNumber(r.usage_input)} / ${formatNumber(r.usage_output)} / ${formatNumber(r.usage_total)}`,
  },
  { key: "cost", header: "Cost", align: "right", render: (r) => formatCost(r.cost_total, r.cost_estimated) },
  { key: "level", header: "Level", render: (r) => <span className={cx(s.level, r.level && s[r.level])}>{r.level ?? "—"}</span> },
];

const fetchObservations: Fetch<ObservationRow> = (q, cursor) =>
  listObservations({ from: q.from, to: q.to, type: q.type, name: q.name, model: q.model, level: q.level, cursor });

// Span ids are unique only within a trace.
const rowKey = (r: ObservationRow) => `${r.trace_id}:${r.span_id}`;
const traceOf = (r: ObservationRow) => r.trace_id;
const startOf = (r: ObservationRow) => r.start_time;

export function Observations() {
  const { params, list, error, loadMore, loadingMore, update } = useList(QUERY_KEYS, fetchObservations);
  const peek = params.get("peek");
  const { open, drawer, tableRef } = usePeek({
    rows: list?.rows,
    listRange: list?.range,
    peek,
    rowKey,
    traceOf,
    startOf,
    update,
    detailWindow: observationDetailRange,
  });
  return (
    <ListView
      title="Observations"
      filters={FILTERS}
      params={params}
      update={update}
      list={list}
      error={error}
      loadMore={loadMore}
      loadingMore={loadingMore}
      columns={COLUMNS}
      rowKey={rowKey}
      onRowClick={open}
      tableRef={tableRef}
    >
      {drawer}
    </ListView>
  );
}
