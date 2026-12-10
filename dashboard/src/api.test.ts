// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { afterEach, describe, expect, it, vi } from "vitest";
import { getSpan, getTrace, listTraces } from "./api";
import { mockFetch } from "./test/fetch";

afterEach(() => {
  vi.unstubAllGlobals();
});

const RANGE = { from: "2026-09-28T12:00:00.000000Z", to: "2026-09-29T12:00:00.000000Z" };

describe("api", () => {
  it("errors carry the server's {error} text and status", async () => {
    mockFetch(() => ({ status: 504, body: { error: "query timed out; narrow the time range" } }));
    await expect(listTraces({})).rejects.toMatchObject({
      status: 504,
      message: "query timed out; narrow the time range",
    });
  });

  it("a body without {error} still rejects with the status", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => new Response("<html>", { status: 502 })));
    await expect(listTraces({})).rejects.toMatchObject({ status: 502, message: "HTTP 502" });
  });

  it("listTraces sends filters and the cursor verbatim, and drops empty ones", async () => {
    const calls = mockFetch(() => ({ body: { range: RANGE, rows: [], next_cursor: null } }));
    await listTraces({
      from: RANGE.from,
      to: RANGE.to,
      name: "chat",
      user_id: "",
      has_error: true,
      cursor: "eyJ+/=",
    });
    const q = calls[0]!.url.searchParams;
    expect(calls[0]!.url.pathname).toBe("/api/traces");
    expect(q.get("from")).toBe(RANGE.from);
    expect(q.get("name")).toBe("chat");
    expect(q.get("has_error")).toBe("true");
    expect(q.get("cursor")).toBe("eyJ+/=");
    expect(q.has("user_id")).toBe(false);
  });

  it("trace and span detail carry the range and encode ids", async () => {
    const calls = mockFetch(() => ({ body: {} }));
    await getTrace("a/b", RANGE);
    await getSpan("t 1", "s1", RANGE);
    expect(calls[0]!.url.pathname).toBe("/api/traces/a%2Fb");
    expect(calls[1]!.url.pathname).toBe("/api/spans/t%201/s1");
    for (const c of calls) {
      expect(c.url.searchParams.get("from")).toBe(RANGE.from);
      expect(c.url.searchParams.get("to")).toBe(RANGE.to);
    }
  });
});
