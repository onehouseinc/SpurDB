// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { fireEvent, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { mockFetch, type Call } from "../test/fetch";
import { detail, node, obsRow } from "../test/fixtures";
import { renderAt, where } from "../test/render";

afterEach(() => vi.unstubAllGlobals());

const RANGE = { from: "2026-09-01T00:00:00.000000Z", to: "2026-09-02T00:00:00.000000Z" };

function api(over: (c: Call) => { status?: number; body?: unknown } | undefined = () => undefined) {
  return mockFetch((c) => {
    const o = over(c);
    if (o) return o;
    const p = c.url.pathname;
    if (p === "/api/observations") {
      return {
        body: {
          range: RANGE,
          rows: [
            obsRow("t1", "a", { start_time: "2026-09-01T12:00:00.000Z", cost_total: null, cost_estimated: false }),
            obsRow("t1", "b", { start_time: "2026-09-01T11:00:00.000Z", level: "ERROR" }),
            obsRow("t2", "c", { start_time: "2026-09-01T10:00:00.000Z" }),
          ],
          next_cursor: null,
        },
      };
    }
    const m = p.match(/^\/api\/traces\/(.+)$/);
    if (m) return { body: detail(m[1]!, [node(`${m[1]}-root`, 0, 1000)]) };
    if (p.startsWith("/api/spans/")) {
      return { body: { input: null, output: null, input_truncated: false, output_truncated: false, metadata: {}, attributes: {} } };
    }
    return undefined;
  });
}

const listCall = (calls: Call[]) => calls.find((c) => c.url.pathname === "/api/observations")!.url.searchParams;

describe("Observations", () => {
  it("sends type, name, model and min level from the URL", async () => {
    const calls = api();
    renderAt("/observations?type=GENERATION&name=chat&model=gpt-4o&level=WARNING&from=2026-09-01T00:00:00Z");
    await screen.findByText("obs a");
    expect(Object.fromEntries(listCall(calls))).toEqual({
      type: "GENERATION",
      name: "chat",
      model: "gpt-4o",
      level: "WARNING",
      from: "2026-09-01T00:00:00Z",
    });
  });

  it("the type and level selects set their filters", async () => {
    api();
    renderAt("/observations");
    await screen.findByText("obs a");
    fireEvent.change(screen.getByLabelText("type"), { target: { value: "TOOL" } });
    expect(where()).toContain("type=TOOL");
    fireEvent.change(screen.getByLabelText("level ≥"), { target: { value: "ERROR" } });
    expect(where()).toContain("level=ERROR");
    fireEvent.change(screen.getByLabelText("type"), { target: { value: "" } });
    expect(where()).not.toContain("type=");
  });

  it("unknown cost is a dash, never $0", async () => {
    api();
    renderAt("/observations");
    const row = (await screen.findByText("obs a")).closest("tr")!;
    expect(within(row).getByText("—")).toBeInTheDocument();
    expect(within(row).queryByText(/\$0/)).toBeNull();
    const b = screen.getByText("obs b").closest("tr")!;
    expect(within(b).getByText("$0.00200 est.")).toBeInTheDocument();
  });

  it("a row opens the drawer on its trace, windowed 24h either side of its earliest loaded row", async () => {
    const calls = api();
    renderAt("/observations");
    fireEvent.click(await screen.findByText("obs a"));
    expect(where()).toContain("peek=t1");
    const drawer = await screen.findByRole("dialog", { name: "trace t1" });
    await within(drawer).findByRole("treeitem", { name: /^t1-root/ });
    const d = calls.find((c) => c.url.pathname === "/api/traces/t1")!;
    expect(Object.fromEntries(d.url.searchParams)).toEqual({ from: "2026-08-31T11:00:00.000Z", to: "2026-09-02T11:00:00.000Z" });
  });

  it("the drawer window covers a root that started well before the loaded observation", async () => {
    const root = "2026-09-01T08:00:00.000Z";
    const calls = api(({ url }) =>
      url.pathname === "/api/observations"
        ? { body: { range: RANGE, rows: [obsRow("t9", "gen", { type: "GENERATION", start_time: "2026-09-01T11:00:00.000Z" })], next_cursor: null } }
        : undefined,
    );
    renderAt("/observations?type=GENERATION");
    fireEvent.click(await screen.findByText("obs gen"));
    await screen.findByRole("dialog", { name: "trace t9" });
    const d = calls.find((c) => c.url.pathname === "/api/traces/t9")!.url.searchParams;
    expect(Date.parse(d.get("from")!)).toBeLessThanOrEqual(Date.parse(root));
  });

  it("Enter on a row opens it, stepping moves by trace, and Escape returns focus to that row", async () => {
    api();
    renderAt("/observations");
    const b = (await screen.findByText("obs b")).closest("tr")!;
    b.focus();
    fireEvent.keyDown(b, { key: "Enter" });
    await screen.findByRole("dialog", { name: "trace t1" });
    fireEvent.keyDown(screen.getByTestId("drawer-header"), { key: "ArrowDown" });
    expect(where()).toContain("peek=t2");
    fireEvent.keyDown(screen.getByTestId("drawer-header"), { key: "ArrowUp" });
    expect(where()).toContain("peek=t1");
    fireEvent.keyDown(screen.getByTestId("drawer-header"), { key: "Escape" });
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(document.activeElement).toBe(screen.getByText("obs b").closest("tr"));
  });

  it("shows the server's error text", async () => {
    api(({ url }) => (url.pathname === "/api/observations" ? { status: 400, body: { error: "unknown observation type" } } : undefined));
    renderAt("/observations?type=NOPE");
    expect(await screen.findByRole("alert")).toHaveTextContent("unknown observation type");
  });
});
