// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import type { ReactNode, RefObject } from "react";
import type { Range } from "../api";
import type { List } from "../useList";
import { DataTable, type Column } from "./DataTable";
import { FilterChips, type FilterDef } from "./FilterChips";
import { TimeRange } from "./TimeRange";
import s from "../pages/Pages.module.css";

interface Props<T> {
  title: string;
  filters: FilterDef[];
  params: URLSearchParams;
  update: (changes: Record<string, string | null>) => void;
  list: List<T> | null;
  error: string | null;
  loadMore: () => void;
  loadingMore: boolean;
  columns: Column<T>[];
  rowKey: (r: T) => string;
  onRowClick: (r: T) => void;
  selectedKey?: string | null;
  tableRef?: RefObject<HTMLDivElement>;
  children?: ReactNode;
}

/** Toolbar, error, table and paging for every list page. */
export function ListView<T>(p: Props<T>) {
  const onRange = (r: Range) => p.update({ from: r.from, to: r.to, peek: null });
  return (
    <div className={s.page}>
      <div className={s.toolbar}>
        <h1 className={s.title}>{p.title}</h1>
        <TimeRange value={p.list?.range ?? null} onChange={onRange} />
        <FilterChips
          defs={p.filters}
          values={Object.fromEntries(p.filters.map((f) => [f.key, p.params.get(f.key) ?? undefined]))}
          onChange={(k, v) => p.update({ [k]: v, peek: null })}
        />
      </div>
      {p.error && (
        <div role="alert" className={s.error}>
          {p.error}
        </div>
      )}
      {p.list ? (
        <div ref={p.tableRef}>
          <DataTable
            columns={p.columns}
            rows={p.list.rows}
            rowKey={p.rowKey}
            selectedKey={p.selectedKey}
            onRowClick={p.onRowClick}
          />
        </div>
      ) : (
        !p.error && <div className={s.muted}>loading…</div>
      )}
      {p.list?.next && (
        <button type="button" className={s.more} onClick={p.loadMore} disabled={p.loadingMore}>
          {p.loadingMore ? "loading…" : "load more"}
        </button>
      )}
      {p.children}
    </div>
  );
}
