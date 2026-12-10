// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useNavigate } from "react-router-dom";
import type { Range, SessionRow } from "../api";
import type { Column } from "../components/DataTable";
import { formatCost, formatDuration, formatNumber } from "../format";
import { formatLocal } from "../time";

type Group = Omit<SessionRow, "session_id">;

/** Sessions and Users share every column after their key(s). */
export function groupColumns<T extends Group>(...lead: Column<T>[]): Column<T>[] {
  return [
    ...lead,
    { key: "traces", header: "Traces", align: "right", render: (r) => r.traces },
    { key: "first", header: "First seen", render: (r) => formatLocal(r.first_seen) },
    { key: "last", header: "Last seen", render: (r) => formatLocal(r.last_seen) },
    { key: "duration", header: "Total duration", align: "right", render: (r) => formatDuration(r.duration_ms) },
    { key: "usage", header: "Usage", align: "right", render: (r) => formatNumber(r.usage_total) },
    { key: "cost", header: "Cost", align: "right", render: (r) => formatCost(r.cost_total, r.cost_estimated, r.cost_partial) },
  ];
}

/** A group row opens Traces filtered to it, over the range the group list resolved. */
export function useDrillDown<T>(range: Range | undefined, param: "session_id" | "user_id", key: (r: T) => string) {
  const navigate = useNavigate();
  return (r: T) => {
    const q = new URLSearchParams({ [param]: key(r) });
    if (range) {
      q.set("from", range.from);
      q.set("to", range.to);
    }
    navigate(`/traces?${q}`);
  };
}
