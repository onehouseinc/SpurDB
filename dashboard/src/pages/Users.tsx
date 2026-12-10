// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { listUsers, type UserRow } from "../api";
import type { Column } from "../components/DataTable";
import type { FilterDef } from "../components/FilterChips";
import { ListView } from "../components/ListView";
import { useList, type Fetch } from "../useList";
import { groupColumns, useDrillDown } from "./groups";

const FILTERS: FilterDef[] = [{ key: "q", label: "user contains", kind: "text" }];
const QUERY_KEYS = ["from", "to", ...FILTERS.map((f) => f.key)];

const COLUMNS: Column<UserRow>[] = groupColumns<UserRow>(
  { key: "user", header: "User", render: (r) => r.user_id },
  { key: "sessions", header: "Sessions", align: "right", render: (r) => r.sessions },
);

const fetchUsers: Fetch<UserRow> = (q, cursor) => listUsers({ from: q.from, to: q.to, q: q.q, cursor });
const rowKey = (r: UserRow) => r.user_id;

export function Users() {
  const l = useList(QUERY_KEYS, fetchUsers);
  const open = useDrillDown(l.list?.range, "user_id", rowKey);
  return <ListView title="Users" filters={FILTERS} columns={COLUMNS} rowKey={rowKey} onRowClick={open} {...l} />;
}
