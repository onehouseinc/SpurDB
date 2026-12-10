// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useEffect, useRef, type KeyboardEvent, type ReactNode } from "react";
import { cx } from "./cx";
import s from "./Table.module.css";

export interface Column<T> {
  key: string;
  header: string;
  render: (row: T) => ReactNode;
  align?: "right";
}

interface Props<T> {
  columns: Column<T>[];
  rows: T[];
  rowKey: (row: T) => string;
  onRowClick?: (row: T) => void;
  selectedKey?: string | null;
  empty?: ReactNode;
}

export function DataTable<T>({ columns, rows, rowKey, onRowClick, selectedKey, empty = "No rows in this range." }: Props<T>) {
  const selectedRef = useRef<HTMLTableRowElement>(null);
  useEffect(() => {
    selectedRef.current?.scrollIntoView?.({ block: "nearest" });
  }, [selectedKey]);

  // Scoped to a focused row, so arrows elsewhere still scroll the page.
  const onKeyDown = (e: KeyboardEvent<HTMLTableRowElement>, row: T) => {
    const tr = e.currentTarget;
    if (e.key === "Enter" && onRowClick) {
      e.preventDefault();
      onRowClick(row);
    } else if (e.key === "ArrowDown" || e.key === "ArrowUp") {
      const to = e.key === "ArrowDown" ? tr.nextElementSibling : tr.previousElementSibling;
      if (to instanceof HTMLElement) {
        e.preventDefault();
        to.focus();
      }
    }
  };

  return (
    <div className={s.wrap}>
      <table className={cx(s.table, onRowClick && s.clickable)}>
        <thead>
          <tr>
            {columns.map((c) => (
              <th key={c.key} className={cx(c.align === "right" && s.right)}>
                {c.header}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => {
            const k = rowKey(r);
            const sel = k === selectedKey;
            return (
              <tr
                key={k}
                ref={sel ? selectedRef : undefined}
                aria-selected={sel}
                data-row-key={k}
                tabIndex={onRowClick ? 0 : undefined}
                className={cx(sel && s.selected)}
                onClick={onRowClick && (() => onRowClick(r))}
                onKeyDown={(e) => onKeyDown(e, r)}
              >
                {columns.map((c) => (
                  <td key={c.key} className={cx(c.align === "right" && s.right)}>
                    {c.render(r)}
                  </td>
                ))}
              </tr>
            );
          })}
        </tbody>
      </table>
      {rows.length === 0 && <div className={s.empty}>{empty}</div>}
    </div>
  );
}
