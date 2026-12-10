// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { vi } from "vitest";

export interface Call {
  method: string;
  url: URL;
  body: unknown;
}

type Handler = (c: Call) => { status?: number; body?: unknown } | undefined;

/** Stubs global fetch with a router over path; unrouted requests 404. */
export function mockFetch(handler: Handler): Call[] {
  const calls: Call[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(String(input), "http://localhost");
      const call: Call = {
        method: init?.method ?? "GET",
        url,
        body: init?.body ? JSON.parse(String(init.body)) : undefined,
      };
      calls.push(call);
      const r = handler(call) ?? { status: 404, body: { error: "not found" } };
      const status = r.status ?? 200;
      const text = r.body === undefined ? "" : JSON.stringify(r.body);
      return new Response(status === 204 ? null : text, {
        status,
        headers: { "content-type": "application/json" },
      });
    }),
  );
  return calls;
}
