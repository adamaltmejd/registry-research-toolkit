import type { CatalogPeriod, Coverage, DayPeriod } from "./api";
import {
  type Interval,
  mergeIntervals,
  overlapIntervals,
  sourcePeriodIntervals,
} from "./reg_core";

/** `day` moved by `by` days. */
export function shiftDay(day: string, by: number): string {
  const moved = new Date(`${day}T00:00:00Z`);
  moved.setUTCDate(moved.getUTCDate() + by);
  return moved.toISOString().slice(0, 10);
}

/** Catalog periods are half-open; reg-core renders inclusive date intervals. */
export function catalogLastDate(period: CatalogPeriod): string | null {
  return period.end === null ? null : shiftDay(period.end, -1);
}

/** A catalog period's inclusive days, open ends as far as they go. */
export function periodDays(period: CatalogPeriod): Interval {
  return [
    period.start ?? "0001-01-01",
    catalogLastDate(period) ?? "9999-12-31",
  ];
}

/** The catalog period of inclusive `days`, `periodDays` undone. */
function daysPeriod([first, last]: Interval): CatalogPeriod {
  return {
    start: first === "0001-01-01" ? null : first,
    end: last === "9999-12-31" ? null : shiftDay(last, 1),
  };
}

/** The part of a catalog period inside inclusive ISO `days` (ascending,
 * disjoint), as catalog periods: a column cut to a source period (#2409). */
export function catalogPeriodWithin(
  period: CatalogPeriod,
  days: readonly Interval[],
): CatalogPeriod[] {
  return overlapIntervals([periodDays(period)], days).map(daysPeriod);
}

/** The days a table delivers, from its `coverage` rows (one, or one per
 * database): its spans, less the stretches with no release or no column, which
 * a table with stated bounds spans over. With `undocumented`, a release that
 * documents no column counts: it delivers the table, though no variable. */
export function deliveredPeriods(
  rows: readonly Coverage["tables"][number][],
  undocumented = false,
): CatalogPeriod[] {
  return rows.flatMap((row) => {
    const gaps = (reason: string) =>
      (row.gaps ?? []).flatMap((gap) =>
        gap.reason === reason ? [periodDays(gap.period)] : [],
      );
    const releases = gaps("release_without_column");
    let days = mergeIntervals([
      ...row.spans.map(periodDays),
      ...(undocumented ? releases : []),
    ]);
    // A gap lies between releases or columns, so both its ends are dated.
    for (const [first, last] of [
      ...gaps("no_release"),
      ...(undocumented ? [] : releases),
    ])
      days = days.flatMap(([from, to]) =>
        (
          [
            [from, to < first ? to : shiftDay(first, -1)],
            [from > last ? from : shiftDay(last, 1), to],
          ] as Interval[]
        ).filter(([a, b]) => a <= b),
      );
    return days.map(daysPeriod);
  });
}

/** Inclusive ISO days, null for an open end. */
type Days = readonly [string | null, string | null];

/** Days as a reader sees them (DESIGN.md → Time): years, never a date or a
 * period token. A whole school year span (1 July to 30 June) reads in school
 * years (`1999/2000`, `1984/1985–2023/2024`); any other span as the calendar
 * years its first and last days fall in, so a 31 December snapshot is its year
 * (`1968–2025`). Spans of one grain join where they meet at it; spans of
 * different grains stay apart (`2018, 2019/2020`). Null when they join into
 * one with no dated bound: there are no years to state. This is display only;
 * `renderIntervals` writes the project file. */
function daysLabel(intervals: readonly Days[]): string | null {
  if (intervals.length === 0) return null;
  const year = (day: string | null) =>
    day === null ? null : Number(day.slice(0, 4));
  type Run = { from: number | null; to: number | null; school: boolean };
  // A school year is numbered by the year it starts in.
  const spans: Run[] = intervals
    .map(([first, last]) => {
      const school = !!first?.endsWith("-07-01") && !!last?.endsWith("-06-30");
      return {
        from: year(first),
        to: school ? (year(last) as number) - 1 : year(last),
        school,
      };
    })
    .sort((a, b) => (a.from ?? -Infinity) - (b.from ?? -Infinity));
  const runs: Run[] = [];
  for (const span of spans) {
    const run = runs.at(-1);
    if (
      run &&
      run.school === span.school &&
      (run.to === null || span.from === null || span.from <= run.to + 1)
    )
      run.to =
        run.to === null || span.to === null ? null : Math.max(run.to, span.to);
    else runs.push({ ...span });
  }
  if (runs.some(({ from, to }) => from === null && to === null)) return null;
  return runs
    .map(({ from, to, school }) => {
      const name = (y: number) => (school ? `${y}/${y + 1}` : String(y));
      if (from === null) return `Through ${name(to as number)}`;
      if (to === null) return `From ${name(from)}`;
      return from === to ? name(from) : `${name(from)}–${name(to)}`;
    })
    .join(", ");
}

const catalogDays = (period: CatalogPeriod): Days => [
  period.start,
  catalogLastDate(period),
];

/** A catalog period's years, or null for one with no dated bound. */
export function catalogPeriodLabel(period: CatalogPeriod): string | null {
  return daysLabel([catalogDays(period)]);
}

function dateFormat(options: Intl.DateTimeFormatOptions) {
  const format = new Intl.DateTimeFormat("en-GB", {
    ...options,
    timeZone: "UTC",
  });
  return (day: string) => format.format(new Date(`${day}T00:00:00Z`));
}

/** One day in words: `15 October 2019`. */
const dayText = dateFormat({ day: "numeric", month: "long", year: "numeric" });
/** A day's month in words: `May 2009`. */
const monthText = dateFormat({ month: "long", year: "numeric" });

/** A first day in words: its year when it starts one (`2022`), else its month
 * (`May 2009`), else the day. */
export function startText(day: string): string {
  const [year, month, date] = day.split("-");
  if (month === "01" && date === "01") return year;
  if (date === "01") return monthText(day);
  return dayText(day);
}

/** Inclusive days in words, at the coarsest grain they fill exactly: a year,
 * a school year, a term (`autumn 2019`; a half year is the same days), a quarter
 * (`2019 Q3`), a month (`February 2020`) or a day; else a range of years
 * where an end falls on a year's edge and of days where it does not. */
function exactText([first, last]: readonly [string, string]): string {
  const year = first.slice(0, 4);
  const from = first.slice(5);
  const to = last.slice(5);
  if (year === last.slice(0, 4)) {
    const whole: Record<string, string> = {
      "01-01 12-31": year,
      "01-01 06-30": `spring ${year}`,
      "07-01 12-31": `autumn ${year}`,
      "01-01 03-31": `${year} Q1`,
      "04-01 06-30": `${year} Q2`,
      "07-01 09-30": `${year} Q3`,
      "10-01 12-31": `${year} Q4`,
    };
    const token = whole[`${from} ${to}`];
    if (token) return token;
    const month = Number(from.slice(0, 2));
    if (from.endsWith("-01") && from.slice(0, 2) === to.slice(0, 2)) {
      const next = new Date(Date.UTC(Number(year), month, 1));
      next.setUTCDate(0);
      if (next.toISOString().slice(0, 10) === last) return monthText(first);
    }
    if (first === last) return dayText(first);
  }
  if (from === "07-01" && to === "06-30")
    return daysLabel([[first, last]]) as string;
  const start = from === "01-01" ? year : dayText(first);
  const end = to === "12-31" ? last.slice(0, 4) : dayText(last);
  return start === end ? start : `${start}–${end}`;
}

/** A project source period as a reader sees it, or null when it states no
 * years (unset, malformed, or the year-independent `_default`). Whole years
 * and school years read as catalog periods do; a period the year thumbs
 * cannot write (a term, quarter, month or day, hand-written in the file)
 * reads exactly, in words (maintainer 2026-11-10, PR #2389). */
export function sourcePeriodLabel(period: unknown): string | null {
  const parsed = sourcePeriodIntervals(period);
  if ("error" in parsed || parsed.intervals === null) return null;
  const { intervals } = parsed;
  const whole = intervals.every(
    ([first, last]) =>
      (first.endsWith("-01-01") && last.endsWith("-12-31")) ||
      (first.endsWith("-07-01") && last.endsWith("-06-30")),
  );
  return whole ? daysLabel(intervals) : intervals.map(exactText).join(", ");
}

/** The periods of a table's `show` as the days they state: a `yearly` one is its
 * `start`'s day in each year, the last the day before `end`. */
export function daysOf(periods: readonly DayPeriod[]): CatalogPeriod[] {
  return periods.flatMap(({ start, end, yearly }) => {
    if (!yearly || start === null || end === null) return [{ start, end }];
    const days: CatalogPeriod[] = [];
    let next = "";
    for (let year = Number(start.slice(0, 4)); next < end; year++) {
      const day = `${year}${start.slice(4)}`;
      next = new Date(Date.parse(day) + 86_400_000).toISOString().slice(0, 10);
      days.push({ start: day, end: next });
    }
    return days;
  });
}

/** The years of several catalog periods, joined where they meet. Segments
 * split at a metadata boundary are coalesced first, so a school year cut in
 * January still reads as a school year. */
export function catalogPeriodRuns(
  periods: readonly CatalogPeriod[],
): string | null {
  const sorted = [...periods].sort((a, b) =>
    a.start === b.start
      ? 0
      : a.start === null
        ? -1
        : b.start === null
          ? 1
          : a.start < b.start
            ? -1
            : 1,
  );
  const runs: CatalogPeriod[] = [];
  for (const period of sorted) {
    const last = runs.at(-1);
    if (
      last &&
      (last.end === null || period.start === null || period.start <= last.end)
    )
      last.end =
        last.end === null || period.end === null
          ? null
          : last.end > period.end
            ? last.end
            : period.end;
    else runs.push({ ...period });
  }
  return daysLabel(runs.map(catalogDays));
}

/** `pieces` of a table, cut to a project's days, in the table's own grain
 * (DESIGN.md → Time). A table delivered in school years (its catalog period's
 * dated bounds on 1 July) widens each piece to the school years its days fall
 * in: the file of a school year cut at 1 January is delivered whole, so the
 * piece reads `1980/1981–…`, not `1981–…` (#2416, maintainer 2026-11-11). Any
 * other table's pieces, and open bounds, are returned as they are. */
export function inTableGrain(
  pieces: readonly CatalogPeriod[],
  table: CatalogPeriod | undefined,
): CatalogPeriod[] {
  const bounds = table ? [table.start, table.end] : [];
  const school =
    bounds.some((bound) => bound !== null) &&
    bounds.every((bound) => bound === null || bound.endsWith("-07-01"));
  if (!school) return [...pieces];
  // The 1 July on or before `day`, or on or after it.
  const july = (day: string, after: boolean) => {
    const year = Number(day.slice(0, 4));
    const monthDay = day.slice(5);
    if (monthDay === "07-01") return day;
    const before = monthDay < "07-01";
    const shift = after ? (before ? 0 : 1) : before ? -1 : 0;
    return `${year + shift}-07-01`;
  };
  return pieces.map(({ start, end }) => ({
    start: start === null ? null : july(start, false),
    end: end === null ? null : july(end, true),
  }));
}

/** The years of segments (or any items with a catalog period), joined: what a
 * drawing's year cells cannot say, such as school years. Empty when there are
 * no dated years. */
export function segmentYears(
  segments: readonly { period: CatalogPeriod }[],
): string {
  return catalogPeriodRuns(segments.map((segment) => segment.period)) ?? "";
}

/** `requested` less `ordered`: the years a clip cannot deliver. Half-open ISO
 * days compare as strings; a null end is open. */
export function periodsLess(
  requested: readonly CatalogPeriod[],
  ordered: readonly CatalogPeriod[],
): CatalogPeriod[] {
  let rest = requested.map((period) => ({ ...period }));
  for (const cut of ordered) {
    rest = rest.flatMap((period) => {
      const overlaps =
        (cut.end === null || period.start === null || period.start < cut.end) &&
        (cut.start === null || period.end === null || cut.start < period.end);
      if (!overlaps) return [period];
      const pieces: CatalogPeriod[] = [];
      if (
        cut.start !== null &&
        (period.start === null || period.start < cut.start)
      )
        pieces.push({ start: period.start, end: cut.start });
      if (cut.end !== null && (period.end === null || period.end > cut.end))
        pieces.push({ start: cut.end, end: period.end });
      return pieces;
    });
  }
  return rest;
}
