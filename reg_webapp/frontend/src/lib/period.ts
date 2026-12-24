/**
 * Pure period helpers for what the SPA draws and writes (`period.test.ts`).
 *
 * The SPA never parses period grammar or bounds a project period: every period
 * answer here comes from reg-core through `reg_core.ts` (WASM) — token bounds,
 * wire shaping, the days a source period requests, merging and rendering. What
 * stays here is view state and year-integer arithmetic over reg-core's answers.
 */

import type {
  ProjectPeriodSegment,
  ProjectSourcePeriod,
  ProjectStudyWindow,
} from "./project_data";
import {
  type Interval,
  mergeIntervals,
  overlapIntervals,
  renderIntervals,
  sourcePeriodFromWire,
  sourcePeriodIntervals,
  sourcePeriodYears,
  studyWindowInterval,
} from "./reg_core";

// ── Period answers from reg-core ─────────────────────────────────────────────

/** The days a `Source.period` (any draft value) requests, merged, or null when
 * it requests none the SPA can place: the year-independent `_default`, an unset
 * period, or one reg-core's structural check refuses (all-or-nothing: one bad
 * list member refuses the whole period). */
function datedIntervals(period: unknown): Interval[] | null {
  const days = sourcePeriodIntervals(period);
  return "intervals" in days ? days.intervals : null;
}

/** The period that requests exactly `days`: merged, rendered, shaped back from
 * the rendered wire (each interval its coarsest token, else a range with year
 * endpoints where they fall on a year's first or last day). */
export function coveragePeriod(days: readonly Interval[]): ProjectSourcePeriod {
  return sourcePeriodFromWire(renderIntervals(mergeIntervals(days)));
}

function sameIntervals(a: readonly Interval[], b: readonly Interval[]) {
  return JSON.stringify(a) === JSON.stringify(b);
}

/** Whether a period is the UNSET/empty value — the fresh-source no-period marker
 * (`""`, what `sourcePeriodFromWire(null)` yields) or an empty segment list
 * (`[]`). Blank `{from,to}` endpoints ride the string/number arms, so this only
 * tests the two true "no period" shapes. */
function isEmptyPeriod(period: ProjectSourcePeriod): boolean {
  if (Array.isArray(period)) {
    return period.length === 0;
  }
  return typeof period === "string" && period.trim() === "";
}

/** Extend a source's period to cover an incoming one as well (#992: a source is
 * keyed by `register_variant` alone, so a second add of the same variant extends
 * its period). The union of the days both request, through reg-core: merged
 * (overlapping and day-adjacent days join). When both periods are years only the
 * union is rendered whole (`2005..2010,2015..2020`, a string year becoming an
 * int). Otherwise a segment whose days survive the merge unchanged keeps the
 * spelling it was written in (`2020-H1` plus `2022` is `2020-H1,2022`), and only
 * an interval the merge created or changed is rendered (`2019-Q1` and `2019-Q2`
 * become `VT2019`). An unset side yields the other; when either side has no days
 * the SPA can place (`_default`, or a period reg-core refuses) the incoming
 * period wins — the user's most recent explicit choice. */
export function periodCoverageUnion(
  existing: ProjectSourcePeriod,
  incoming: ProjectSourcePeriod,
): ProjectSourcePeriod {
  if (isEmptyPeriod(incoming)) {
    return existing;
  }
  if (isEmptyPeriod(existing)) {
    return incoming;
  }
  const have = datedIntervals(existing);
  const add = datedIntervals(incoming);
  if (have === null || add === null) {
    return incoming;
  }
  const merged = mergeIntervals([...have, ...add]);
  if (
    sourcePeriodYears(existing) !== null &&
    sourcePeriodYears(incoming) !== null
  ) {
    return coveragePeriod(merged);
  }
  // Each segment of an accepted period is itself a period with one interval.
  const written = [existing, incoming].flatMap((period) =>
    (Array.isArray(period) ? period : [period]).map((segment) => ({
      segment,
      days: datedIntervals(segment),
    })),
  );
  const segments = merged.flatMap((interval) => {
    const kept = written.find(
      ({ days }) => days !== null && sameIntervals(days, [interval]),
    );
    if (kept) {
      return [kept.segment];
    }
    const rendered = coveragePeriod([interval]);
    if (datedIntervals(rendered) !== null) {
      return [rendered];
    }
    // At the grammar's edge the rendering can leave it (`VT2099` and `LA2099`
    // render as `2099..2100-06-30`): keep the segments the interval joined, as
    // written, in order.
    const [lo, hi] = interval;
    return written
      .filter(
        ({ days }) => days !== null && lo <= days[0][0] && days[0][1] <= hi,
      )
      .sort((a, b) =>
        (a.days?.[0][0] ?? "").localeCompare(b.days?.[0][0] ?? ""),
      )
      .filter(
        ({ days }, i, all) =>
          i === 0 || !sameIntervals(days ?? [], all[i - 1].days ?? []),
      )
      .map(({ segment }) => segment);
  }) as ProjectPeriodSegment[];
  return segments.length === 1 ? segments[0] : segments;
}

/** Clamp a year window to `[min, max]` (and keep `from <= to`): the bounds
 * guard for a window that falls outside the rendered track. */
export function clampYearWindow(
  window: ProjectStudyWindow,
  min: number,
  max: number,
): ProjectStudyWindow {
  const from = Math.min(Math.max(window.from, min), max);
  const to = Math.min(Math.max(window.to, min), max);
  return { from: Math.min(from, to), to: Math.max(from, to) };
}

/** A page's time axis (DESIGN.md → Time): from the first to the last of
 * `years` (what the page draws, and on a page of one register that register's
 * years), joined with the study window when a project is open. Never rounded
 * out: a label marks where its year starts, so a rounded end reads as empty
 * years (maintainer, 2026-12-22). `years` are already resolved: an open end at
 * the catalog's last year, an unknown start at its first. With neither data
 * nor a window the axis is `catalog`, the catalog's span. One year alone takes
 * a second, so the axis has two ends: the one before where the one after would
 * pass the catalog's last year. */
export function dataAxis(
  years: Iterable<number>,
  window: ProjectStudyWindow | null,
  catalog: readonly [number, number],
): [number, number] {
  const all = [...years];
  if (window) all.push(window.from, window.to);
  if (all.length === 0) all.push(...catalog);
  const from = Math.min(...all);
  const to = Math.max(...all);
  if (to > from) return [from, to];
  return to >= catalog[1] ? [from - 1, to] : [from, to + 1];
}

/** What a coverage drawing marks (DESIGN.md → Time): the delivered runs inside
 * `covered` (one run when `years` is null) and an edition tick at every year
 * boundary inside a run. A year between runs is empty space, not a mark
 * (#1832). */
export function coverageMarks(
  covered: ProjectStudyWindow | null,
  years: readonly number[] | null,
): {
  delivered: ProjectStudyWindow[];
  ticks: number[];
} {
  const delivered: ProjectStudyWindow[] = [];
  if (covered !== null && years === null) delivered.push({ ...covered });
  if (covered !== null && years !== null) {
    for (const y of years) {
      if (y < covered.from || y > covered.to) continue;
      const last = delivered.at(-1);
      if (last && y === last.to + 1) last.to = y;
      else delivered.push({ from: y, to: y });
    }
  }
  const ticks =
    years === null
      ? []
      : delivered.flatMap((r) =>
          Array.from({ length: r.to - r.from }, (_, i) => r.from + i + 1),
        );
  return { delivered, ticks };
}

/** The calendar years a source period's days fall in, one window per stretch,
 * joined where the years meet: a date period draws on the years its first and
 * last days fall in (`2005..2024-06-30` is 2005–2024, #2409). Null when it
 * requests no dated days (`_default`, unset or refused). What the source card's
 * thumbs rest on and its lanes are cut to; `sourcePeriodYears` stays the test of
 * a period the thumbs wrote. */
export function sourcePeriodYearWindows(
  period: unknown,
): ProjectStudyWindow[] | null {
  const days = datedIntervals(period);
  if (days === null || days.length === 0) return null;
  const windows: ProjectStudyWindow[] = [];
  for (const [first, last] of days) {
    const from = Number(first.slice(0, 4));
    const to = Number(last.slice(0, 4));
    const prior = windows.at(-1);
    if (prior && from <= prior.to + 1) prior.to = Math.max(prior.to, to);
    else windows.push({ from, to });
  }
  return windows;
}

/** The years of `window` outside `covered`: what the window asks for that the
 * subject does not deliver. */
export function uncoveredYears(
  window: ProjectStudyWindow,
  covered: ProjectStudyWindow | null,
): ProjectStudyWindow[] {
  if (covered === null) return [];
  const out: ProjectStudyWindow[] = [];
  if (window.from < covered.from) {
    out.push({ from: window.from, to: Math.min(window.to, covered.from - 1) });
  }
  if (window.to > covered.to) {
    out.push({ from: Math.max(window.from, covered.to + 1), to: window.to });
  }
  return out.filter((r) => r.from <= r.to);
}

/** Whether two year windows describe the same span. */
export function sameYearWindow(
  a: ProjectStudyWindow,
  b: ProjectStudyWindow,
): boolean {
  return a.from === b.from && a.to === b.to;
}

/** A year window as a reader sees it: a bare year when it is one year wide, else
 * the en-dash range (`2015–2020`). */
export function yearWindowLabel(window: ProjectStudyWindow): string {
  return window.from === window.to
    ? String(window.from)
    : `${window.from}–${window.to}`;
}

/** How a source period sits against the project's common study window:
 *   - `same`     — it covers exactly the window's years, one unbroken span;
 *   - `differs`  — it overlaps the window but covers more, less, or a holed part
 *                  of it (a token period that overlaps always differs: its grain is
 *                  not the window's);
 *   - `disjoint` — not one day of it falls inside the window.
 * Null when there is nothing to compare: no window, or a period with no dated
 * bounds (unset, malformed, or the year-independent `_default`, which no window
 * applies to, or one reg-core refuses). Disjointness is judged on the days
 * (reg-core's intervals and overlap), so a sub-annual period is placed at its real
 * grain; sameness on merged year spans, so `2010..2014,2015..2020` is the same as
 * `2010..2020`.
 *
 * With the subject's `availability` (the days its data is delivered in), sameness
 * is judged inside it (period ruling 2026-10-22): years the data lacks are the
 * data's narrowing, not the researcher's, so a period of window ∩ availability —
 * what an add writes — is the same as the window. A window wholly outside the
 * availability has no part to match, and falls back to the plain test.
 * Disjointness stays the plain test: it is what blocks an order. */
type WindowRelation = "same" | "differs" | "disjoint";

export function periodWindowRelation(
  period: unknown,
  window: ProjectStudyWindow | null,
  availability: readonly Interval[] | null = null,
): WindowRelation | null {
  if (period == null || window === null) {
    return null;
  }
  const days = datedIntervals(period);
  // The window's days are reg-core's too, not held to the period grammar's years.
  const windowDays = studyWindowInterval(window);
  if (days === null || windowDays === null) {
    return null;
  }
  if (overlapIntervals(days, [windowDays]).length === 0) {
    return "disjoint";
  }
  const available = availability === null ? [] : mergeIntervals(availability);
  const heldWindow = overlapIntervals([windowDays], available);
  if (heldWindow.length > 0) {
    return sameIntervals(overlapIntervals(days, available), heldWindow)
      ? "same"
      : "differs";
  }
  const years = sourcePeriodYears(period);
  return years?.length === 1 &&
    sameYearWindow({ from: years[0][0], to: years[0][1] }, window)
    ? "same"
    : "differs";
}
