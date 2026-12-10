// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { Dashboard } from "../api";
import { mockFetch } from "../test/fetch";
import { renderAt } from "../test/render";

afterEach(() => vi.unstubAllGlobals());

const RANGE = { from: "2026-09-01T00:00:00.000000Z", to: "2026-09-02T00:00:00.000000Z" };

function body(over: (d: Dashboard) => void = () => {}): Dashboard {
  const d: Dashboard = {
    range: RANGE,
    tiles: {
      traces: { data: 1234 },
      observations: { data: 5678 },
      p95_trace_duration_ms: { data: 2500 },
      trace_error_pct: { data: 12.5 },
      cost: { data: { cost_total: 1.5, cost_estimated: true, cost_partial: true } },
    },
    charts: {
      traces_per_hour: { data: [{ hour: "2026-09-01T10:00:00.000000Z", traces: 3 }] },
      top_names: { data: [{ name: "chat", n: 9, p50_ms: 120 }] },
      latency_by_model: { data: [{ model: "gpt-4o", n: 4, p50_ms: 100, p95_ms: 200, p99_ms: 300 }] },
      errors_per_hour: { data: [{ hour: "2026-09-01T10:00:00.000000Z", errors: 1, warnings: 2 }] },
      cost_by_model: {
        data: [
          { model: "gpt-4o", cost_total: 1.25, cost_estimated: true, cost_partial: false },
          { model: "mixed", cost_total: 0.25, cost_estimated: false, cost_partial: true },
          { model: "mystery", cost_total: null, cost_estimated: false, cost_partial: true },
        ],
      },
    },
  };
  over(d);
  return d;
}

const tile = (name: string) => screen.getByRole("group", { name });
const chart = (name: string) => screen.getByRole("figure", { name });

describe("Dashboard", () => {
  it("renders every tile; a partial cost is a lower bound", async () => {
    mockFetch(({ url }) => (url.pathname === "/api/dashboard" ? { body: body() } : undefined));
    renderAt("/dashboard");
    await screen.findByRole("group", { name: "Traces" });
    expect(within(tile("Traces")).getByText((1234).toLocaleString())).toBeInTheDocument();
    expect(within(tile("Observations")).getByText((5678).toLocaleString())).toBeInTheDocument();
    expect(within(tile("p95 trace latency")).getByText("2.50s")).toBeInTheDocument();
    expect(within(tile("Traces with errors")).getByText("12.5%")).toBeInTheDocument();
    expect(within(tile("Total cost")).getByText("≥ $1.50 est.")).toBeInTheDocument();
  });

  it("one failing tile shows its own error and the rest still render", async () => {
    mockFetch(({ url }) =>
      url.pathname === "/api/dashboard"
        ? { body: body((d) => (d.tiles.cost = { error: "query timed out; narrow the time range" })) }
        : undefined,
    );
    renderAt("/dashboard");
    const cost = await screen.findByRole("group", { name: "Total cost" });
    expect(within(cost).getByRole("alert")).toHaveTextContent("query timed out; narrow the time range");
    expect(within(tile("Traces")).getByText((1234).toLocaleString())).toBeInTheDocument();
    expect(within(tile("Traces")).queryByRole("alert")).toBeNull();
    expect(screen.getAllByRole("alert")).toHaveLength(1);
  });

  it("one failing chart shows its own error and the rest still render", async () => {
    mockFetch(({ url }) =>
      url.pathname === "/api/dashboard"
        ? { body: body((d) => (d.charts.top_names = { error: "query failed" })) }
        : undefined,
    );
    renderAt("/dashboard");
    const names = await screen.findByRole("figure", { name: "Top observation names" });
    expect(within(names).getByRole("alert")).toHaveTextContent("query failed");
    expect(within(chart("Cost by model")).getByText("gpt-4o")).toBeInTheDocument();
    expect(screen.getAllByRole("alert")).toHaveLength(1);
  });

  it("cost by model: partial is ≥, unknown is a dash, never $0", async () => {
    mockFetch(({ url }) => (url.pathname === "/api/dashboard" ? { body: body() } : undefined));
    renderAt("/dashboard");
    const c = await screen.findByRole("figure", { name: "Cost by model" });
    const row = (m: string) => within(c).getByText(m).closest("tr")!;
    expect(within(row("gpt-4o")).getByText("$1.25 est.")).toBeInTheDocument();
    expect(within(row("mixed")).getByText("≥ $0.250")).toBeInTheDocument();
    expect(within(row("mystery")).getByText("—")).toBeInTheDocument();
    expect(within(c).queryByText(/\$0\.00/)).toBeNull();
  });

  it("a null total cost is a dash; a null p95 is a dash", async () => {
    mockFetch(({ url }) =>
      url.pathname === "/api/dashboard"
        ? {
            body: body((d) => {
              d.tiles.cost = { data: { cost_total: null, cost_estimated: false, cost_partial: false } };
              d.tiles.p95_trace_duration_ms = { data: null };
            }),
          }
        : undefined,
    );
    renderAt("/dashboard");
    const cost = await screen.findByRole("group", { name: "Total cost" });
    expect(within(cost).getByText("—")).toBeInTheDocument();
    expect(within(tile("p95 trace latency")).getByText("—")).toBeInTheDocument();
  });

  it("sends the URL range and a failed request shows its error", async () => {
    const calls = mockFetch(({ url }) =>
      url.pathname === "/api/dashboard" ? { status: 400, body: { error: "the range is at most 31 days" } } : undefined,
    );
    renderAt("/dashboard?from=2026-01-01T00:00:00Z&to=2026-03-01T00:00:00Z");
    expect(await screen.findByRole("alert")).toHaveTextContent("the range is at most 31 days");
    const q = calls.find((c) => c.url.pathname === "/api/dashboard")!.url.searchParams;
    expect(Object.fromEntries(q)).toEqual({ from: "2026-01-01T00:00:00Z", to: "2026-03-01T00:00:00Z" });
  });
});
