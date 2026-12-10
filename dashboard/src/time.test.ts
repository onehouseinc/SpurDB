// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from "vitest";
import { detailRange, observationDetailRange, peekFallbackRange, presetRange, rangeDays } from "./time";

const NOW = new Date("2026-09-29T12:34:56.789Z");

describe("time", () => {
  it("presets end now and are sent as UTC ISO", () => {
    expect(presetRange("1h", NOW)).toEqual({ from: "2026-09-29T11:34:56.789Z", to: "2026-09-29T12:34:56.789Z" });
    expect(presetRange("24h", NOW).from).toBe("2026-09-28T12:34:56.789Z");
    expect(presetRange("7d", NOW).from).toBe("2026-09-22T12:34:56.789Z");
  });
  it("measures a range in days", () => {
    expect(rangeDays({ from: "2026-09-01T00:00:00Z", to: "2026-09-08T00:00:01Z" })).toBeGreaterThan(7);
  });
  it("detail spans start - 5 min to min(now, start + 24h)", () => {
    expect(detailRange("2026-09-01T12:00:00.000000Z", NOW)).toEqual({
      from: "2026-09-01T11:55:00.000Z",
      to: "2026-09-02T12:00:00.000Z",
    });
    expect(detailRange("2026-09-29T12:00:00Z", NOW).to).toBe(NOW.toISOString());
    const skew = detailRange("2026-09-30T00:00:00Z", NOW);
    expect(Date.parse(skew.from)).toBeLessThan(Date.parse(skew.to));
  });
  it("R19: an unloaded peek widens the list range by a day, capped by now and 31 days", () => {
    const r = { from: "2026-09-01T00:00:00.000000Z", to: "2026-09-02T00:00:00.000000Z" };
    expect(peekFallbackRange(r, NOW)).toEqual({ from: r.from, to: "2026-09-03T00:00:00.000Z" });
    const recent = { from: "2026-09-29T00:00:00Z", to: "2026-09-29T12:00:00Z" };
    expect(peekFallbackRange(recent, NOW).to).toBe(NOW.toISOString());
    const wide = { from: "2026-08-29T00:00:00Z", to: "2026-09-29T00:00:00Z" };
    expect(peekFallbackRange(wide, NOW).to).toBe("2026-09-29T00:00:00.000Z");
  });
  it("an observation's window reaches 24h back for its root and stays under 31 days", () => {
    const r = observationDetailRange("2026-09-01T12:00:00.000Z", NOW);
    expect(r).toEqual({ from: "2026-08-31T12:00:00.000Z", to: "2026-09-02T12:00:00.000Z" });
    // A root 3h before the loaded observation is inside the window.
    expect(Date.parse(r.from)).toBeLessThan(Date.parse("2026-09-01T09:00:00.000Z"));
    expect(rangeDays(r)).toBeLessThanOrEqual(31);
    expect(observationDetailRange("2026-09-29T12:00:00Z", NOW).to).toBe(NOW.toISOString());
    const skew = observationDetailRange("2026-09-30T00:00:00Z", NOW);
    expect(Date.parse(skew.from)).toBeLessThan(Date.parse(skew.to));
  });
});
