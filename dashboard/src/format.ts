// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

function dollars(c: number): string {
  if (c === 0) return "$0.00";
  if (c >= 1) return `$${c.toFixed(2)}`;
  // toPrecision switches to exponent form below 1e-6.
  return c < 1e-6 ? "<$0.000001" : `$${c.toPrecision(3)}`;
}

/** Unknown cost is "—", never $0; `partial` means unpriced usage was left out, so it is a floor. */
export function formatCost(cost: number | null, estimated: boolean, partial = false): string {
  if (cost === null) return "—";
  return `${partial ? "≥ " : ""}${dollars(cost)}${estimated ? " est." : ""}`;
}

export function formatDuration(ms: number | null): string {
  if (ms === null) return "—";
  if (ms < 1000) return `${Math.round(ms)}ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(2)}s`;
  const s = Math.round(ms / 1000);
  return `${Math.floor(s / 60)}m ${s % 60}s`;
}

export function formatNumber(n: number | null): string {
  return n === null ? "—" : n.toLocaleString();
}
