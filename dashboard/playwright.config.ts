// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { defineConfig } from "@playwright/test";

const addr = process.env.SPURDB_E2E_ADDR ?? "127.0.0.1:4173";

export default defineConfig({
  testDir: "e2e",
  timeout: 60_000,
  retries: 0,
  reporter: "list",
  use: { baseURL: `http://${addr}`, trace: "retain-on-failure" },
  projects: [{ name: "chromium", use: { browserName: "chromium" } }],
  webServer: {
    // tests/dashboard.rs: both servers over the explorer fixture; CI compiles it first, so this only links and runs.
    command: "cargo test --no-default-features --features dashboard,duckdb-engine --test dashboard -- --ignored --exact serve_for_e2e --nocapture",
    cwd: "..",
    url: `http://${addr}/traces`,
    timeout: Number(process.env.SPURDB_E2E_BOOT_MS ?? 900_000),
    reuseExistingServer: !process.env.CI,
    env: { SPURDB_E2E_ADDR: addr },
    stdout: "pipe",
  },
});
