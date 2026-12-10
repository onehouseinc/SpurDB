// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { pretty, SpanPanel } from "./SpanPanel";
import { node } from "../test/fixtures";
import { mockFetch } from "../test/fetch";

afterEach(() => vi.unstubAllGlobals());

const RANGE = { from: "2026-09-28T12:00:00.000000Z", to: "2026-09-29T12:00:00.000000Z" };

describe("SpanPanel", () => {
  it("loads the payload for the selected span and pretty-prints JSON", async () => {
    const calls = mockFetch(({ url }) =>
      url.pathname === "/api/spans/t1/gen"
        ? {
            body: {
              input: '{"messages":[{"role":"user"}]}',
              output: "plain text answer",
              input_truncated: false,
              output_truncated: false,
              metadata: { "user.plan": "pro" },
              attributes: { environment: "prod" },
            },
          }
        : undefined,
    );
    const n = node("gen", 0, 500, { type: "GENERATION", model: "gpt-4o", cost: 0.5, cost_estimated: true, usage_input: 10, usage_output: 5, usage_total: 15 });
    render(<SpanPanel traceId="t1" node={n} range={RANGE} />);
    const input = await screen.findByTestId("input");
    expect(input.textContent).toBe('{\n  "messages": [\n    {\n      "role": "user"\n    }\n  ]\n}');
    expect(screen.getByTestId("output").textContent).toBe("plain text answer");
    expect(screen.getByText("user.plan")).toBeInTheDocument();
    expect(screen.getByText("prod")).toBeInTheDocument();
    expect(screen.getByText("$0.500 est.")).toBeInTheDocument();
    expect(screen.getByText("gpt-4o")).toBeInTheDocument();
    expect(screen.queryByText(/truncated/i)).toBeNull();
    expect(calls).toHaveLength(1);
    expect(calls[0]!.url.searchParams.get("from")).toBe(RANGE.from);
  });

  it("shows a notice for every field the server truncated", async () => {
    mockFetch(() => ({
      body: {
        input: "{\"a\":",
        output: null,
        input_truncated: true,
        output_truncated: false,
        metadata: {},
        attributes: { status_message: "x", status_message_truncated: true },
      },
    }));
    render(<SpanPanel traceId="t1" node={node("s", 0, 1)} range={RANGE} />);
    const notice = await screen.findByRole("note");
    expect(notice).toHaveTextContent(/input/);
    expect(notice).toHaveTextContent(/status_message/);
    expect(notice).not.toHaveTextContent(/output/);
    expect(screen.getByTestId("input").textContent).toBe('{"a":');
  });

  it("a null cost is a dash", async () => {
    mockFetch(() => ({ body: { input: null, output: null, input_truncated: false, output_truncated: false, metadata: {}, attributes: {} } }));
    render(<SpanPanel traceId="t1" node={node("s", 0, 1, { usage_total: 7 })} range={RANGE} />);
    await screen.findByTestId("input");
    expect(screen.getByText("cost").nextSibling).toHaveTextContent("—");
  });

  it("pretty-prints only when the round trip is lossless", () => {
    expect(pretty('{"a": "x y", "b": [1, 2]}')).toBe('{\n  "a": "x y",\n  "b": [\n    1,\n    2\n  ]\n}');
    for (const raw of ['{"id":12345678901234567890}', '{"v":1.0}', '{"k":1,"k":2}', '{"s":"\\u00e9"}', '"just a string"', "42"]) {
      expect(pretty(raw)).toBe(raw);
    }
  });
  it("shows the OTLP span, resource and scope attributes and events", async () => {
    mockFetch(() => ({
      body: {
        input: null,
        output: null,
        input_truncated: false,
        output_truncated: false,
        metadata: {},
        attributes: { provider_name: "openai", attributes_truncated: true },
        span_attributes: { "error.type": "TimeoutError", "http.response.status_code": "504" },
        resource_attributes: { "host.name": "agent-7f9c" },
        scope_attributes: { "acme.team": "support" },
        events: [
          { time: "2026-11-24T16:00:00.000000000Z", name: "retry", attributes: { attempt: 1 } },
          {
            time: "2026-11-24T16:00:08.123456789Z",
            name: "exception",
            attributes: { "exception.type": "TimeoutError", "exception.stacktrace": "Traceback\n  line 88" },
            dropped_attributes_count: 3,
          },
        ],
      },
    }));
    render(<SpanPanel traceId="t1" node={node("s", 0, 1)} range={RANGE} />);
    for (const title of ["span attributes", "events", "details", "resource attributes", "scope attributes"]) {
      expect(await screen.findByText(title)).toBeInTheDocument();
    }
    expect(screen.getByText("http.response.status_code")).toBeInTheDocument();
    expect(screen.getByText("agent-7f9c")).toBeInTheDocument();
    expect(screen.getByText("support")).toBeInTheDocument();
    const events = screen.getAllByTestId("event");
    expect(events).toHaveLength(2);
    expect(events[0]).toHaveTextContent("retry");
    expect(events[1]).toHaveTextContent("exception");
    expect(events[1]).toHaveTextContent("3 attributes dropped by the SDK");
    // The stack trace renders verbatim, not as a key/value cell.
    expect(events[1]!.querySelector("pre")!.textContent).toBe("Traceback\n  line 88");
    expect(screen.getByRole("note")).toHaveTextContent("span attributes");
  });

  it("renders a payload without the OTLP fields", async () => {
    mockFetch(() => ({
      body: { input: "x", output: null, input_truncated: false, output_truncated: false, metadata: {}, attributes: {} },
    }));
    render(<SpanPanel traceId="t1" node={node("s", 0, 1)} range={RANGE} />);
    expect(await screen.findByTestId("input")).toHaveTextContent("x");
    expect(screen.queryByText("events")).toBeNull();
    expect(screen.queryByText("span attributes")).toBeNull();
  });
  it("folds attributes already shown as input, output or details behind a toggle", async () => {
    mockFetch(() => ({
      body: {
        input: '[{"role":"user"}]',
        output: null,
        input_truncated: false,
        output_truncated: false,
        metadata: {},
        attributes: { service_name: "agent", environment: "prod" },
        span_attributes: {
          "gen_ai.input.messages": '[{"role":"user"}]',
          "gen_ai.prompt.0.content": "hi",
          "gen_ai.agent.name": "support-agent",
        },
        resource_attributes: { "service.name": "agent", "deployment.environment.name": "staging", "host.name": "h1" },
      },
    }));
    render(<SpanPanel traceId="t1" node={node("s", 0, 1)} range={RANGE} />);
    expect(await screen.findByText("gen_ai.agent.name")).toBeInTheDocument();
    expect(screen.queryByText("gen_ai.input.messages")).toBeNull();
    expect(screen.queryByText("gen_ai.prompt.0.content")).toBeNull();
    // Shown under details with the same value, so folded; a different value stays visible.
    expect(screen.queryByText("service.name")).toBeNull();
    expect(screen.getByText("deployment.environment.name")).toBeInTheDocument();
    expect(screen.getByText("host.name")).toBeInTheDocument();

    screen.getByRole("button", { name: "show 2 attributes shown as input or output" }).click();
    expect(await screen.findByText("gen_ai.input.messages")).toBeInTheDocument();
    expect(screen.getByText("gen_ai.prompt.0.content")).toBeInTheDocument();
    screen.getByRole("button", { name: "show 1 attribute shown in details" }).click();
    expect(await screen.findByText("service.name")).toBeInTheDocument();
  });

  it("keeps payload attributes visible when the span has no input or output", async () => {
    mockFetch(() => ({
      body: {
        input: null,
        output: null,
        input_truncated: false,
        output_truncated: false,
        metadata: {},
        attributes: {},
        span_attributes: { "gen_ai.input.messages": "[]" },
      },
    }));
    render(<SpanPanel traceId="t1" node={node("s", 0, 1)} range={RANGE} />);
    expect(await screen.findByText("gen_ai.input.messages")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /^show/ })).toBeNull();
  });
});
