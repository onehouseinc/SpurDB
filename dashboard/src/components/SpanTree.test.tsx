// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { fireEvent, render, screen, within } from "@testing-library/react";
import { useState } from "react";
import { describe, expect, it, vi } from "vitest";
import { SpanTree } from "./SpanTree";
import { node } from "../test/fixtures";
import type { Node } from "../api";

function sample(): Node[] {
  const tool = node("tool", 250, 750, { type: "TOOL", parent_span_id: "gen" });
  const gen = node("gen", 0, 500, { type: "GENERATION", parent_span_id: "root", children: [tool] });
  const lost = node("lost", 500, 1000, { parent_span_id: "gone", orphan: true });
  return [node("root", 0, 1000, { children: [gen, lost] })];
}

const rowOf = (id: string) => screen.getByRole("treeitem", { name: new RegExp(`^${id}\\b`) });

describe("SpanTree", () => {
  it("nests children under their parents", () => {
    render(<SpanTree nodes={sample()} selected={null} onSelect={() => {}} />);
    const levels = screen.getAllByRole("treeitem").map((r) => [r.dataset.spanId, r.getAttribute("aria-level")]);
    expect(levels).toEqual([
      ["root", "1"],
      ["gen", "2"],
      ["tool", "3"],
      ["lost", "2"],
    ]);
  });

  it("badges orphans and only orphans", () => {
    render(<SpanTree nodes={sample()} selected={null} onSelect={() => {}} />);
    expect(within(rowOf("lost")).getByText("orphan")).toBeInTheDocument();
    expect(within(rowOf("gen")).queryByText("orphan")).toBeNull();
    expect(screen.getAllByText("orphan")).toHaveLength(1);
  });

  it("sizes timing bars against the trace window and colours them by type", () => {
    render(<SpanTree nodes={sample()} selected={null} onSelect={() => {}} />);
    const bar = (id: string) => rowOf(id).querySelector<HTMLElement>("[data-bar]")!;
    expect(bar("root").style.left).toBe("0%");
    expect(bar("root").style.width).toBe("100%");
    expect(bar("gen").style.width).toBe("50%");
    expect(bar("tool").style.left).toBe("25%");
    expect(bar("tool").style.width).toBe("50%");
    expect(bar("lost").style.left).toBe("50%");
    expect(bar("gen").dataset.bar).toBe("GENERATION");
    expect(bar("tool").dataset.bar).toBe("TOOL");
  });

  it("an unfinished span runs to the window's end", () => {
    const open = node("open", 500, null, { parent_span_id: "root" });
    render(<SpanTree nodes={[node("root", 0, 1000, { children: [open] })]} selected={null} onSelect={() => {}} />);
    const bar = rowOf("open").querySelector<HTMLElement>("[data-bar]")!;
    expect(bar.style.width).toBe("50%");
  });

  it("selects on click", () => {
    const onSelect = vi.fn();
    render(<SpanTree nodes={sample()} selected="gen" onSelect={onSelect} />);
    expect(rowOf("gen")).toHaveAttribute("aria-selected", "true");
    fireEvent.click(rowOf("tool"));
    expect(onSelect).toHaveBeenCalledWith(expect.objectContaining({ span_id: "tool" }));
  });

  it("virtualises: 3,000 nodes render fewer than 200 rows, and scrolling moves the window", () => {
    const kids = Array.from({ length: 2999 }, (_, i) => node(`s${i}`, i, i + 1, { parent_span_id: "root" }));
    const { container } = render(
      <SpanTree nodes={[node("root", 0, 3000, { children: kids })]} selected={null} onSelect={() => {}} />,
    );
    const rows = () => screen.getAllByRole("treeitem");
    expect(rows().length).toBeLessThan(200);
    expect(rows()[0]!.dataset.spanId).toBe("root");
    const scroller = container.querySelector<HTMLElement>("[data-scroller]")!;
    scroller.scrollTop = 24 * 2000;
    fireEvent.scroll(scroller);
    const ids = rows().map((r) => r.dataset.spanId);
    expect(ids.length).toBeLessThan(200);
    expect(ids).toContain("s1999");
    expect(ids).not.toContain("root");
  });

  it("renders every row at or under 500 nodes", () => {
    const kids = Array.from({ length: 499 }, (_, i) => node(`s${i}`, i, i + 1, { parent_span_id: "root" }));
    render(<SpanTree nodes={[node("root", 0, 500, { children: kids })]} selected={null} onSelect={() => {}} />);
    expect(screen.getAllByRole("treeitem")).toHaveLength(500);
  });

  it("flattens a 10,000-deep chain without recursing", () => {
    let n = node("d9999", 9999, 10000);
    for (let i = 9998; i >= 0; i--) n = node(`d${i}`, i, 10000, { children: [n] });
    render(<SpanTree nodes={[n]} selected={null} onSelect={() => {}} />);
    expect(screen.getAllByRole("treeitem").length).toBeLessThan(200);
  });

  it("clamps a span that ends before it starts to zero width", () => {
    const bad = node("bad", 600, 400, { parent_span_id: "root" });
    render(<SpanTree nodes={[node("root", 0, 1000, { children: [bad] })]} selected={null} onSelect={() => {}} />);
    expect(rowOf("bad").querySelector<HTMLElement>("[data-bar]")!.style.width).toBe("0%");
  });
});

function Controlled({ nodes }: { nodes: Node[] }) {
  const [sel, setSel] = useState<string | null>(nodes[0]!.span_id);
  return <SpanTree nodes={nodes} selected={sel} onSelect={(n) => setSel(n.span_id)} />;
}

function big(): Node[] {
  const kids = Array.from({ length: 2999 }, (_, i) => node(`s${i}`, i, i + 1, { parent_span_id: "root" }));
  return [node("root", 0, 3000, { children: kids })];
}

const selectedRow = () => screen.getAllByRole("treeitem").find((r) => r.getAttribute("aria-selected") === "true");

describe("SpanTree keyboard", () => {
  it("is one tab stop, on the selected row (roving tabindex)", () => {
    render(<SpanTree nodes={sample()} selected="gen" onSelect={() => {}} />);
    const stops = screen.getAllByRole("treeitem").filter((r) => r.tabIndex === 0);
    expect(stops.map((r) => r.dataset.spanId)).toEqual(["gen"]);
  });

  it("arrows, Home and End move the selection through 3,000 virtualised nodes, rendered and focused", async () => {
    render(<Controlled nodes={big()} />);
    const start = rowOf("root");
    start.focus();
    fireEvent.keyDown(start, { key: "ArrowDown" });
    fireEvent.keyDown(document.activeElement!, { key: "ArrowDown" });
    expect(selectedRow()?.dataset.spanId).toBe("s1");
    fireEvent.keyDown(document.activeElement!, { key: "ArrowUp" });
    expect(selectedRow()?.dataset.spanId).toBe("s0");

    fireEvent.keyDown(document.activeElement!, { key: "End" });
    expect(selectedRow()?.dataset.spanId).toBe("s2998");
    expect(screen.getAllByRole("treeitem").length).toBeLessThan(200);
    await vi.waitFor(() => expect((document.activeElement as HTMLElement).dataset.spanId).toBe("s2998"));
    expect(selectedRow()!.tabIndex).toBe(0);

    fireEvent.keyDown(document.activeElement!, { key: "ArrowUp" });
    expect(selectedRow()?.dataset.spanId).toBe("s2997");
    fireEvent.keyDown(document.activeElement!, { key: "Home" });
    expect(selectedRow()?.dataset.spanId).toBe("root");
    await vi.waitFor(() => expect((document.activeElement as HTMLElement).dataset.spanId).toBe("root"));
  });

  it("Enter and Space select the focused row, and the keys stop at the tree", () => {
    const onSelect = vi.fn();
    const outer = vi.fn();
    render(
      <div onKeyDown={outer}>
        <SpanTree nodes={sample()} selected="root" onSelect={onSelect} />
      </div>,
    );
    fireEvent.keyDown(rowOf("tool"), { key: "Enter" });
    expect(onSelect).toHaveBeenLastCalledWith(expect.objectContaining({ span_id: "tool" }));
    fireEvent.keyDown(rowOf("lost"), { key: " " });
    expect(onSelect).toHaveBeenLastCalledWith(expect.objectContaining({ span_id: "lost" }));
    fireEvent.keyDown(rowOf("root"), { key: "ArrowDown" });
    expect(outer).not.toHaveBeenCalled();
  });
});
