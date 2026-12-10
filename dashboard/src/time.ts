// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import type { Range } from "./api";

export type Preset = "1h" | "24h" | "7d";

const HOUR = 3_600_000;
const DAY = 24 * HOUR;
export const PRESETS: Record<Preset, number> = { "1h": HOUR, "24h": DAY, "7d": 7 * DAY };
export const WARN_DAYS = 7;

export function presetRange(p: Preset, now: Date = new Date()): Range {
  return { from: new Date(now.getTime() - PRESETS[p]).toISOString(), to: now.toISOString() };
}

export function rangeDays(r: Range): number {
  return (Date.parse(r.to) - Date.parse(r.from)) / DAY;
}

export function localZone(): string {
  return Intl.DateTimeFormat().resolvedOptions().timeZone;
}

export function formatLocal(iso: string): string {
  return new Date(iso).toLocaleString();
}

/** `<input type="datetime-local">` value, in the viewer's zone. */
export function toLocalInput(iso: string): string {
  const d = new Date(iso);
  const p = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}`;
}

/** A local datetime-local value as UTC ISO; null if unparseable. */
export function fromLocalInput(v: string): string | null {
  const t = new Date(v).getTime();
  return Number.isNaN(t) ? null : new Date(t).toISOString();
}

export const DETAIL_BEFORE_MS = 5 * 60_000;

/** R16: a trace's detail window, from its start minus 5 min to min(now, start + 24h). */
export function detailRange(startIso: string, now: Date = new Date()): Range {
  const start = Date.parse(startIso);
  const from = start - DETAIL_BEFORE_MS;
  let to = Math.min(now.getTime(), start + DAY);
  // A start in the future (clock skew) must still give from < to.
  if (to <= from) to = start + DAY;
  return { from: new Date(from).toISOString(), to: new Date(to).toISOString() };
}

/** An observation row: its trace's root can start well before it, so reach a day back. */
export function observationDetailRange(startIso: string, now: Date = new Date()): Range {
  const start = Date.parse(startIso);
  const from = start - DAY;
  let to = Math.min(now.getTime(), start + DAY);
  if (to <= from) to = start + DAY;
  return { from: new Date(from).toISOString(), to: new Date(to).toISOString() };
}

// Mirrors MAX_RANGE_DAYS in src/dashboard/params.rs: a wider window is a 400.
const MAX_RANGE_MS = 31 * DAY;

/** R19: a ?peek not among the loaded rows has no start; widen the list's range by a day for late children. */
export function peekFallbackRange(list: Range, now: Date = new Date()): Range {
  const from = Date.parse(list.from);
  const listTo = Date.parse(list.to);
  let to = Math.min(now.getTime(), listTo + DAY, from + MAX_RANGE_MS);
  if (to <= from) to = listTo;
  return { from: list.from, to: new Date(to).toISOString() };
}
