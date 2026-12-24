import { describe, expect, it } from "vitest";
import {
  clampYearWindow,
  dataAxis,
  periodCoverageUnion,
  periodWindowRelation,
} from "./period";

// The period grammar, wire shaping, days and render are reg-core's: their cases
// live in crates/reg-core/tests/project/source_period.jsonl, which
// reg_core.test.ts runs through the WASM module. This file pins the SPA's own
// composition of those answers.

// DESIGN.md → Time: data ∪ study window, never rounded out. Fails if the axis
// goes back to the catalog span or a round year, drops the window, or widens a
// one-year axis past the catalog's last year.
describe("dataAxis", () => {
  it.each([
    [
      "the window widens the data",
      [2003, 2012],
      { from: 2015, to: 2023 },
      [2003, 2023],
    ],
    ["nothing drawn falls back to the catalog", [], null, [1947, 2025]],
    ["one year takes the next", [2020], null, [2020, 2021]],
    ["the catalog's last year steps backward", [2025], null, [2024, 2025]],
  ] as const)("%s", (_, years, window, expected) => {
    expect(dataAxis(years, window, [1947, 2025])).toEqual(expected);
  });
});

describe("clampYearWindow", () => {
  it("keeps from <= to after clamping (a fully-out-of-range window collapses)", () => {
    const w = clampYearWindow({ from: 2030, to: 2040 }, 1960, 2026);
    expect(w.from).toBeLessThanOrEqual(w.to);
    expect(w).toEqual({ from: 2026, to: 2026 });
  });
});

describe("periodCoverageUnion (#992 find-or-create period extension)", () => {
  it("coalesces year periods into a sorted list, adjacent years joined", () => {
    expect(
      periodCoverageUnion({ from: 2015, to: 2020 }, { from: 2005, to: 2010 }),
    ).toEqual([
      { from: 2005, to: 2010 },
      { from: 2015, to: 2020 },
    ]);
    expect(
      periodCoverageUnion(
        [
          { from: 2005, to: 2010 },
          { from: 2015, to: 2020 },
        ],
        { from: 2011, to: 2014 },
      ),
    ).toEqual({ from: 2005, to: 2020 });
    // A numeric-STRING year coalesces like the int form (Fix 1).
    expect(periodCoverageUnion("2020", 2022)).toEqual([2020, 2022]);
  });

  it("joins day-adjacent sub-annual periods and renders the union's days", () => {
    expect(periodCoverageUnion("2019-Q1", "2019-Q2")).toBe("VT2019");
    expect(
      periodCoverageUnion("2019", { from: "2020-01", to: "2020-06" }),
    ).toEqual({ from: 2019, to: "2020-06-30" });
  });

  // Fails if the union respells a segment the merge left untouched (render would
  // write `2020-H1` as `VT2020`).
  it("keeps a token segment the merge leaves untouched as written", () => {
    expect(periodCoverageUnion("2020-H1", 2022)).toEqual(["2020-H1", 2022]);
  });

  // Fails if a union at the grammar's edge is rendered past it: VT2099 and LA2099
  // join as 2099..2100-06-30, which the grammar refuses.
  it("keeps the joined segments when the union's rendering leaves the grammar", () => {
    expect(periodCoverageUnion("VT2099", "LA2099")).toEqual([
      "VT2099",
      "LA2099",
    ]);
  });

  it("an UNSET side yields the other; an undated side lets the incoming win (Fix 2)", () => {
    expect(periodCoverageUnion(2020, "")).toBe(2020);
    expect(periodCoverageUnion([], 2020)).toBe(2020);
    expect(periodCoverageUnion("", { from: 2010, to: 2015 })).toEqual({
      from: 2010,
      to: 2015,
    });
    expect(periodCoverageUnion(2018, "_default")).toBe("_default");
  });
});

describe("periodWindowRelation", () => {
  // Fails if the window's days are held to the period grammar's 1900-2099: the
  // window check accepts any int years, so a window before 1900 still places.
  it("places a study window outside the period grammar's years", () => {
    expect(periodWindowRelation(1950, { from: 1890, to: 1899 })).toBe(
      "disjoint",
    );
  });
});
