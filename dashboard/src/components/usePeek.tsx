// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useEffect, useMemo, useRef } from "react";
import type { Range } from "../api";
import { detailRange, peekFallbackRange } from "../time";
import { TraceDrawer } from "./TraceDrawer";

interface Args<T> {
  rows: T[] | undefined;
  listRange: Range | undefined;
  peek: string | null;
  rowKey: (r: T) => string;
  traceOf: (r: T) => string;
  startOf: (r: T) => string;
  update: (changes: Record<string, string | null>, replace?: boolean) => void;
  detailWindow?: (start: string) => Range;
}

/** The `?peek` trace drawer over a list: R16/R19 windows, stepping by trace, focus back to the opening row. */
export function usePeek<T>({ rows, listRange, peek, rowKey, traceOf, startOf, update, detailWindow = detailRange }: Args<T>) {
  const traces = useMemo(() => [...new Set(rows?.map(traceOf))], [rows, traceOf]);
  const step = (delta: -1 | 1) => {
    if (!traces.length) return;
    const i = peek === null ? -1 : traces.indexOf(peek);
    const to = traces[i === -1 ? 0 : Math.max(0, Math.min(traces.length - 1, i + delta))];
    if (to && to !== peek) update({ peek: to }, true);
  };

  // `detailWindow` from the earliest loaded row of the trace; R19 when none is loaded.
  const peekStart = useMemo(() => {
    let min: string | undefined;
    for (const r of rows ?? []) {
      if (traceOf(r) !== peek) continue;
      const s = startOf(r);
      if (min === undefined || Date.parse(s) < Date.parse(min)) min = s;
    }
    return min;
  }, [rows, peek, traceOf, startOf]);
  const range = useMemo(
    () => (peekStart ? detailWindow(peekStart) : listRange && peekFallbackRange(listRange)),
    [peekStart, listRange, detailWindow],
  );

  const tableRef = useRef<HTMLDivElement>(null);
  const opener = useRef<string | null>(null);
  const shown = useRef<string | null>(null);
  useEffect(() => {
    if (peek) {
      shown.current = peek;
      return;
    }
    const back = shown.current;
    shown.current = null;
    if (!back) return;
    const first = rows?.find((r) => traceOf(r) === back);
    const want = opener.current ?? (first && rowKey(first));
    opener.current = null;
    for (const tr of tableRef.current?.querySelectorAll<HTMLElement>("tr[data-row-key]") ?? []) {
      if (tr.dataset.rowKey === want) return tr.focus();
    }
  }, [peek, rows, rowKey, traceOf]);

  const open = (r: T) => {
    opener.current = rowKey(r);
    update({ peek: traceOf(r) });
  };

  const drawer =
    peek && range ? <TraceDrawer traceId={peek} range={range} onClose={() => update({ peek: null })} onStep={step} /> : null;
  return { open, drawer, tableRef };
}
