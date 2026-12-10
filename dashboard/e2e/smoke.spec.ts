// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { expect, test, type Page } from "@playwright/test";

// The window tests/dashboard.rs writes the explorer fixture into.
const RANGE = `from=${encodeURIComponent("2026-02-10T00:00:00Z")}&to=${encodeURIComponent("2026-02-11T00:00:00Z")}`;

const rows = (page: Page) => page.locator("tbody tr[data-row-key]");

async function noErrors(page: Page) {
  await expect(page.getByRole("alert")).toHaveCount(0);
}

test("every page and the trace drawer, with no sign-in", async ({ page }) => {
  const failed: string[] = [];
  page.on("response", (r) => {
    if (r.url().includes("/api/") && r.status() >= 400) failed.push(`${r.status()} ${r.url()}`);
  });
  // R21: a CSP that blocks Recharts or Vite's output shows up only as a console error.
  const blocked: string[] = [];
  page.on("console", (m) => {
    if (m.type() === "error" && /Content Security Policy/i.test(m.text())) blocked.push(m.text());
  });
  const home = await page.request.get("/traces");
  expect(home.headers()["content-security-policy"]).toContain("frame-ancestors 'none'");

  await page.goto(`/traces?${RANGE}`);
  await expect(page).toHaveURL(/\/traces\?from=/);
  await expect(rows(page).first()).toBeVisible();
  await noErrors(page);
  await expect(page.getByRole("button", { name: "sign out" })).toHaveCount(0);

  // Page one is all "bulk"; the filter reaches the trace with a generation child.
  await page.goto(`/traces?${RANGE}&name=${encodeURIComponent("50%_off")}`);
  await expect(rows(page)).toHaveCount(1);
  await page.getByRole("cell", { name: "50%_off 'x'" }).click();
  const drawer = page.getByRole("dialog");
  await expect(drawer.getByRole("treeitem").first()).toBeVisible();
  await expect(drawer.getByRole("treeitem", { name: "llm-call GENERATION" })).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(drawer).toHaveCount(0);

  await page.goto(`/observations?${RANGE}&type=GENERATION`);
  await expect(rows(page).first()).toBeVisible();
  await noErrors(page);
  await rows(page).first().focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("dialog").getByRole("treeitem").first()).toBeVisible();
  await page.keyboard.press("Escape");

  await page.goto(`/sessions?${RANGE}`);
  await expect(page.getByRole("cell", { name: "sess-a" })).toBeVisible();
  await noErrors(page);
  await page.getByRole("cell", { name: "sess-a" }).click();
  await expect(page).toHaveURL(/\/traces\?session_id=sess-a/);
  await expect(rows(page)).toHaveCount(2);

  await page.goto(`/users?${RANGE}`);
  await expect(page.getByRole("cell", { name: "alice", exact: true })).toBeVisible();
  await noErrors(page);

  await page.goto(`/dashboard?${RANGE}`);
  await expect(page.getByRole("group", { name: "Traces", exact: true })).toBeVisible();
  for (const t of ["Observations", "p95 trace latency", "Traces with errors", "Total cost"]) {
    await expect(page.getByRole("group", { name: t, exact: true })).toBeVisible();
  }
  await expect(page.getByRole("figure", { name: "Cost by model" }).getByRole("cell", { name: "gpt-4o" })).toBeVisible();
  await noErrors(page);

  expect(failed).toEqual([]);
  expect(blocked).toEqual([]);
});
