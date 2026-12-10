// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useEffect, useLayoutEffect, useMemo, useRef, useState, type KeyboardEvent } from "react";
import type { Node } from "../api";
import { formatDuration } from "../format";
import { cx } from "./cx";
import s from "./SpanTree.module.css";

export const ROW_HEIGHT = 24;
export const VIRTUALISE_OVER = 500;
const OVERSCAN = 20;
// jsdom and a not-yet-laid-out drawer report 0.
const FALLBACK_VIEW = 600;
const MAX_INDENT_LEVELS = 40;

export interface FlatNode {
  node: Node;
  depth: number;
}

/** Preorder with depth; iterative because a trace can be thousands deep. */
export function flatten(nodes: Node[]): FlatNode[] {
  const out: FlatNode[] = [];
  const stack: FlatNode[] = [...nodes].reverse().map((node) => ({ node, depth: 0 }));
  while (stack.length) {
    const f = stack.pop()!;
    out.push(f);
    for (let i = f.node.children.length - 1; i >= 0; i--) {
      stack.push({ node: f.node.children[i]!, depth: f.depth + 1 });
    }
  }
  return out;
}

function traceWindow(flat: FlatNode[]): [number, number] {
  let lo = Infinity;
  let hi = -Infinity;
  for (const { node } of flat) {
    const a = Date.parse(node.start);
    const b = node.end ? Date.parse(node.end) : a;
    lo = Math.min(lo, a);
    hi = Math.max(hi, a, b);
  }
  return [lo, hi];
}

const pct = (x: number) => `${Number((x * 100).toFixed(2))}%`;

interface Props {
  nodes: Node[];
  selected: string | null;
  onSelect: (n: Node) => void;
}

export function SpanTree({ nodes, selected, onSelect }: Props) {
  const flat = useMemo(() => flatten(nodes), [nodes]);
  const [lo, hi] = useMemo(() => traceWindow(flat), [flat]);
  const span = Math.max(hi - lo, 1);
  const ref = useRef<HTMLDivElement>(null);
  const [scrollTop, setScrollTop] = useState(0);
  const [view, setView] = useState(FALLBACK_VIEW);
  const virtual = flat.length > VIRTUALISE_OVER;

  useLayoutEffect(() => {
    const el = ref.current;
    if (!el || typeof ResizeObserver === "undefined") return;
    const ro = new ResizeObserver(() => setView(el.clientHeight || FALLBACK_VIEW));
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  const selectedIndex = useMemo(() => flat.findIndex((f) => f.node.span_id === selected), [flat, selected]);
  // Only a keyboard move pulls focus; a click or a new trace must not steal it.
  const moved = useRef(false);

  useEffect(() => {
    const el = ref.current;
    if (!el || selectedIndex < 0) return;
    if (virtual) {
      const top = selectedIndex * ROW_HEIGHT;
      const h = el.clientHeight || view;
      let next = el.scrollTop;
      if (top < next) next = top;
      else if (top + ROW_HEIGHT > next + h) next = top + ROW_HEIGHT - h;
      if (next !== el.scrollTop) {
        el.scrollTop = next;
        setScrollTop(next);
      }
    } else {
      el.querySelector<HTMLElement>(`[data-index="${selectedIndex}"]`)?.scrollIntoView?.({ block: "nearest" });
    }
  }, [selectedIndex, virtual, view]);

  useEffect(() => {
    if (!moved.current) return;
    // A virtualised target renders only after the scroll update, so retry until it exists.
    const row = ref.current?.querySelector<HTMLElement>(`[data-index="${selectedIndex}"]`);
    if (!row) return;
    moved.current = false;
    row.focus();
  });

  const onKeyDown = (e: KeyboardEvent<HTMLDivElement>) => {
    const at = selectedIndex < 0 ? 0 : selectedIndex;
    let to: number;
    switch (e.key) {
      case "ArrowDown":
        to = Math.min(flat.length - 1, selectedIndex < 0 ? 0 : at + 1);
        break;
      case "ArrowUp":
        to = Math.max(0, at - 1);
        break;
      case "Home":
        to = 0;
        break;
      case "End":
        to = flat.length - 1;
        break;
      case "Enter":
      case " ": {
        const i = Number((e.target as HTMLElement).dataset.index ?? at);
        to = Number.isNaN(i) ? at : i;
        break;
      }
      default:
        return;
    }
    // The drawer header's row-stepping must never see the tree's own keys.
    e.preventDefault();
    e.stopPropagation();
    const f = flat[to];
    if (!f) return;
    moved.current = true;
    onSelect(f.node);
  };

  const [first, last] = virtual
    ? [
        Math.max(0, Math.floor(scrollTop / ROW_HEIGHT) - OVERSCAN),
        Math.min(flat.length, Math.ceil((scrollTop + view) / ROW_HEIGHT) + OVERSCAN),
      ]
    : [0, flat.length];
  // Roving tabindex: the selected row, else the first rendered one, is the tree's single tab stop.
  const tabStop = selectedIndex >= first && selectedIndex < last ? selectedIndex : first;

  const rows = [];
  for (let i = first; i < last; i++) {
    const { node: n, depth } = flat[i]!;
    const a = Date.parse(n.start);
    const b = n.end ? Date.parse(n.end) : hi;
    const type = n.type ?? "OTHER";
    rows.push(
      <div
        key={n.span_id}
        role="treeitem"
        aria-level={depth + 1}
        aria-selected={n.span_id === selected}
        aria-label={`${n.name} ${type}`}
        data-span-id={n.span_id}
        data-index={i}
        tabIndex={i === tabStop ? 0 : -1}
        className={cx(s.row, n.span_id === selected && s.selected)}
        style={virtual ? { position: "absolute", top: i * ROW_HEIGHT, left: 0, right: 0 } : undefined}
        onClick={() => onSelect(n)}
      >
        <span className={s.label} style={{ paddingLeft: 8 + Math.min(depth, MAX_INDENT_LEVELS) * 12 }}>
          <span className={s.type} data-type={type}>
            {type}
          </span>
          <span className={s.name}>{n.name}</span>
          {n.orphan && (
            <span className={s.badge} title="parent span not in this trace">
              orphan
            </span>
          )}
          {n.level === "ERROR" && <span className={cx(s.badge, s.error)}>error</span>}
        </span>
        <span className={s.dur}>{formatDuration(n.end ? b - a : null)}</span>
        <span className={s.track}>
          <span data-bar={type} className={s.bar} style={{ left: pct((a - lo) / span), width: pct(Math.max(0, b - a) / span) }} />
        </span>
      </div>,
    );
  }

  return (
    <div
      ref={ref}
      role="tree"
      aria-label="spans"
      data-scroller
      className={s.scroller}
      onKeyDown={onKeyDown}
      onScroll={virtual ? (e) => setScrollTop(e.currentTarget.scrollTop) : undefined}
    >
      {virtual ? <div style={{ height: flat.length * ROW_HEIGHT, position: "relative" }}>{rows}</div> : rows}
    </div>
  );
}
