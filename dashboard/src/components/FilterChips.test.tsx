// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { FilterChips, type FilterDef } from "./FilterChips";

const DEFS: FilterDef[] = [
  { key: "name", label: "name contains", kind: "text" },
  { key: "user_id", label: "user", kind: "text" },
  { key: "has_error", label: "has error", kind: "flag" },
  { key: "level", label: "level ≥", kind: "select", options: ["WARNING", "ERROR"] },
];

describe("FilterChips", () => {
  it("shows active filters as removable chips", () => {
    const onChange = vi.fn();
    render(<FilterChips defs={DEFS} values={{ name: "chat", has_error: "true" }} onChange={onChange} />);
    expect(screen.getByText("name contains: chat")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "remove name contains" }));
    expect(onChange).toHaveBeenLastCalledWith("name", null);
  });

  it("adds a text filter", () => {
    const onChange = vi.fn();
    render(<FilterChips defs={DEFS} values={{}} onChange={onChange} />);
    fireEvent.change(screen.getByLabelText("filter"), { target: { value: "user_id" } });
    fireEvent.change(screen.getByLabelText("value"), { target: { value: "bob" } });
    fireEvent.submit(screen.getByRole("form", { name: "add filter" }));
    expect(onChange).toHaveBeenLastCalledWith("user_id", "bob");
  });

  it("toggles a flag filter", () => {
    const onChange = vi.fn();
    render(<FilterChips defs={DEFS} values={{}} onChange={onChange} />);
    fireEvent.click(screen.getByRole("checkbox", { name: "has error" }));
    expect(onChange).toHaveBeenLastCalledWith("has_error", "true");
  });

  it("a select filter sets its value, and 'any' clears it", () => {
    const onChange = vi.fn();
    render(<FilterChips defs={DEFS} values={{ level: "ERROR" }} onChange={onChange} />);
    const sel = screen.getByLabelText("level ≥");
    expect(sel).toHaveValue("ERROR");
    fireEvent.change(sel, { target: { value: "WARNING" } });
    expect(onChange).toHaveBeenLastCalledWith("level", "WARNING");
    fireEvent.change(sel, { target: { value: "" } });
    expect(onChange).toHaveBeenLastCalledWith("level", null);
  });
});
