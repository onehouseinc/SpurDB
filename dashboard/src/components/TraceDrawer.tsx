// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useEffect, useMemo, useRef, useState, type KeyboardEvent } from "react";
import { getTrace, type Node, type Range, type TraceDetail } from "../api";
import { formatCost, formatDuration, formatNumber } from "../format";
import { formatLocal } from "../time";
import s from "./Drawer.module.css";
import { SpanPanel } from "./SpanPanel";
import { flatten, SpanTree } from "./SpanTree";

// Mirrors MAX_TRACE_SPANS in src/dashboard/sql.rs.
const MAX_TRACE_SPANS = 5000;

type State = { kind: "loading" } | { kind: "error"; message: string } | { kind: "ok"; detail: TraceDetail };

interface Props {
  traceId: string;
  range: Range;
  onClose: () => void;
  /** Steps to the neighbouring trace in the list: -1 up, +1 down. */
  onStep: (delta: -1 | 1) => void;
}

const FOCUSABLE = 'button:not([disabled]), [href], input:not([disabled]), select, textarea, [tabindex]:not([tabindex="-1"])';

export function TraceDrawer({ traceId, range, onClose, onStep }: Props) {
  const ref = useRef<HTMLElement>(null);
  const [state, setState] = useState<State>({ kind: "loading" });
  const [selected, setSelected] = useState<string | null>(null);

  useEffect(() => {
    let live = true;
    setState({ kind: "loading" });
    setSelected(null);
    getTrace(traceId, range).then(
      (detail) => live && setState({ kind: "ok", detail }),
      (e: Error) => live && setState({ kind: "error", message: e.message }),
    );
    return () => {
      live = false;
    };
  }, [traceId, range.from, range.to]);

  useEffect(() => {
    ref.current?.focus();
  }, []);

  // Into the tree once it exists, unless the user has already moved focus within the drawer.
  const loaded = state.kind === "ok";
  useEffect(() => {
    const el = ref.current;
    if (!loaded || !el) return;
    const active = document.activeElement;
    if (active === el || !el.contains(active)) {
      el.querySelector<HTMLElement>('[role="treeitem"][tabindex="0"]')?.focus();
    }
  }, [loaded, traceId]);

  const onKeyDown = (e: KeyboardEvent<HTMLElement>) => {
    const el = ref.current;
    if (!el) return;
    if (e.key === "Escape") {
      e.preventDefault();
      e.stopPropagation();
      onClose();
      return;
    }
    if (e.key !== "Tab") return;
    const items = [...el.querySelectorAll<HTMLElement>(FOCUSABLE)];
    const [first, last] = [items[0], items[items.length - 1]];
    if (!first || !last) return e.preventDefault();
    const active = document.activeElement;
    if (e.shiftKey && (active === first || active === el)) {
      e.preventDefault();
      last.focus();
    } else if (!e.shiftKey && (active === last || !el.contains(active))) {
      e.preventDefault();
      first.focus();
    }
  };

  const onHeaderKey = (e: KeyboardEvent<HTMLElement>) => {
    if (e.key !== "ArrowDown" && e.key !== "ArrowUp") return;
    e.preventDefault();
    onStep(e.key === "ArrowDown" ? 1 : -1);
  };

  const spans = state.kind === "ok" ? state.detail.spans : null;
  const byId = useMemo(() => {
    const m = new Map<string, Node>();
    for (const f of spans ? flatten(spans) : []) m.set(f.node.span_id, f.node);
    return m;
  }, [spans]);
  const current = (selected && byId.get(selected)) || spans?.[0] || null;

  const t = state.kind === "ok" ? state.detail.trace : null;
  return (
    <>
      <div className={s.backdrop} onClick={onClose} />
      <aside
        ref={ref}
        role="dialog"
        aria-modal="true"
        aria-label={`trace ${traceId}`}
        tabIndex={-1}
        className={s.drawer}
        onKeyDown={onKeyDown}
      >
        <header className={s.head} tabIndex={0} title="↑/↓ step through traces" data-testid="drawer-header" onKeyDown={onHeaderKey}>
          <h2 className={s.title}>{t?.name ?? traceId}</h2>
          {t && (
            <div className={s.meta}>
              <span>{t.trace_id}</span>
              <span>{formatLocal(t.start)}</span>
              <span>{formatDuration(t.duration_ms)}</span>
              <span>{t.spans} spans</span>
              <span>{formatNumber(t.usage_total)} tokens</span>
              <span>{formatCost(t.cost, t.cost_estimated, t.cost_partial)}</span>
              {t.user_id && <span>user {t.user_id}</span>}
              {t.session_id && <span>session {t.session_id}</span>}
            </div>
          )}
          <button className={s.close} onClick={onClose} aria-label="close">
            esc
          </button>
        </header>
        {state.kind === "loading" && <div className={s.state}>loading…</div>}
        {state.kind === "error" && (
          <div role="alert" className={s.error}>
            {state.message}
          </div>
        )}
        {state.kind === "ok" && (
          <>
            {state.detail.truncated && (
              <div role="note" className={s.notice}>
                This trace is too large: only the first {MAX_TRACE_SPANS.toLocaleString("en-US")} spans are shown.
              </div>
            )}
            <div className={s.body}>
              <div className={s.tree}>
                <SpanTree nodes={state.detail.spans} selected={current?.span_id ?? null} onSelect={(n) => setSelected(n.span_id)} />
              </div>
              <div className={s.panel}>
                {current ? <SpanPanel traceId={traceId} node={current} range={range} /> : <div className={s.state}>no spans</div>}
              </div>
            </div>
          </>
        )}
      </aside>
    </>
  );
}
