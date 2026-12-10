// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { TimeRange } from "./TimeRange";

const NOW = new Date("2026-09-29T12:00:00.000Z");

beforeEach(() => {
  vi.useFakeTimers({ toFake: ["Date"] });
  vi.setSystemTime(NOW);
});
afterEach(() => vi.useRealTimers());

describe("TimeRange", () => {
  it("presets send UTC ISO ranges ending now", () => {
    const onChange = vi.fn();
    render(<TimeRange value={null} onChange={onChange} />);
    fireEvent.click(screen.getByRole("button", { name: "1h" }));
    expect(onChange).toHaveBeenLastCalledWith({ from: "2026-09-29T11:00:00.000Z", to: "2026-09-29T12:00:00.000Z" });
    fireEvent.click(screen.getByRole("button", { name: "7d" }));
    expect(onChange).toHaveBeenLastCalledWith({ from: "2026-09-22T12:00:00.000Z", to: "2026-09-29T12:00:00.000Z" });
  });

  it("shows the viewer's zone", () => {
    render(<TimeRange value={null} onChange={() => {}} />);
    expect(screen.getByText(Intl.DateTimeFormat().resolvedOptions().timeZone, { exact: false })).toBeInTheDocument();
  });

  it("custom inputs are local and are sent as UTC ISO", () => {
    const onChange = vi.fn();
    render(<TimeRange value={null} onChange={onChange} />);
    fireEvent.click(screen.getByRole("button", { name: "custom" }));
    fireEvent.change(screen.getByLabelText("from"), { target: { value: "2026-09-20T08:30" } });
    fireEvent.change(screen.getByLabelText("to"), { target: { value: "2026-09-21T08:30" } });
    fireEvent.click(screen.getByRole("button", { name: "apply" }));
    expect(onChange).toHaveBeenLastCalledWith({
      from: new Date(2026, 8, 20, 8, 30).toISOString(),
      to: new Date(2026, 8, 21, 8, 30).toISOString(),
    });
  });

  it("warns past 7 days and not at 7", () => {
    const { rerender } = render(
      <TimeRange value={{ from: "2026-09-22T12:00:00.000Z", to: "2026-09-29T12:00:00.000Z" }} onChange={() => {}} />,
    );
    expect(screen.queryByRole("alert")).toBeNull();
    rerender(
      <TimeRange value={{ from: "2026-09-22T11:59:00.000Z", to: "2026-09-29T12:00:00.000Z" }} onChange={() => {}} />,
    );
    expect(screen.getByRole("alert")).toHaveTextContent(/more than 7 days/i);
  });
});
