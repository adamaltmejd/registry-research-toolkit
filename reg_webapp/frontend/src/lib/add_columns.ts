import type {
  CatalogPeriod,
  CatalogSegment,
  RegisterShow,
  TableShow,
} from "./api";
import { catalogLastDate, catalogPeriodWithin } from "./catalog_period";
import { periodCoverageUnion } from "./period";
import {
  isCatalogBinding,
  isCatalogSource,
  type ProjectCatalogBinding,
  type ProjectCatalogSource,
  type ProjectData,
  type ProjectSource,
  type ProjectSourcePeriod,
  type ProjectStudyWindow,
} from "./project_data";
import {
  checkProject,
  foldIdentity,
  type Interval,
  mergeIntervals,
  overlapIntervals,
  renderIntervals,
  serveIntervals,
  sourcePeriodFromWire,
  sourcePeriodIntervals,
  studyWindowInterval,
} from "./reg_core";
import { removeBinding } from "./source_edits";

export type TablePeriodMetadata = Pick<
  RegisterShow["tables"][number],
  "fqid" | "timeless" | "cadence" | "period"
>;

export interface VariableColumn {
  id: string;
  table: string;
  /** In a table whose releases share years, the release it is in; null
   * elsewhere. */
  release: string | null;
  spelling: string;
  segments: CatalogSegment[];
}

const compare = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);

/** The file a segment is delivered in where its table has parallel files: its
 * release's qualifier ("Gifta"), the part of the release's name that is not a
 * period. Files named by a period alone (a year file and its two term files)
 * differ only in time, which the axis shows, so they are one file, "", as is
 * every table without releases that share days (maintainer, 2026-12-22). */
export type FileOf = (
  segment: Pick<CatalogSegment, "table" | "release" | "release_qualifier">,
) => string;

/** `FileOf` over the tables' `show`. A data holder's catalog lists no releases:
 * there a segment's own qualifier names its file. */
export function fileOfReleases(
  tables: readonly Pick<TableShow, "fqid" | "releases">[],
): FileOf {
  const files = new Map(
    tables.flatMap((table) =>
      (table.releases ?? []).map(
        (release) =>
          [
            JSON.stringify([table.fqid, release.name]),
            release.qualifier,
          ] as const,
      ),
    ),
  );
  return (segment) =>
    files.get(JSON.stringify([segment.table, segment.release])) ??
    segment.release_qualifier ??
    "";
}

/** A delivery column's identity is its table, its release where the table's
 * releases share years, and its column name folded as `reg_core` folds a
 * column's identity: MONA's SQL Server reads column names without regard to
 * case, so `Persid` and `PersId` are one column. A steward's yearly files of
 * one table are the same column delivered in several files; one name in two
 * releases that share a year is two columns, each over its own years. Every
 * column of one folded name in a table, across its releases (SCB's yearly
 * releases spell `AntalBarn0` and `antalbarn0`), shows one spelling, that
 * of its latest delivery (the latest end, then the latest start), the name a
 * researcher meets in the newest file; a tie takes the first in code-point
 * order, so the API's order never decides. */
export function variableColumns(
  segments: readonly CatalogSegment[],
): VariableColumn[] {
  const columns = new Map<string, VariableColumn>();
  // Per table and folded name: the latest delivery's end and start, and its
  // spelling.
  const latest = new Map<string, [string, string, string]>();
  for (const segment of segments) {
    const release = segment.release ?? null;
    const folded = foldIdentity(segment.column);
    const id = JSON.stringify([segment.table, release, folded]);
    let column = columns.get(id);
    if (!column) {
      column = {
        id,
        table: segment.table,
        release,
        spelling: segment.column,
        segments: [],
      };
      columns.set(id, column);
    }
    column.segments.push(segment);
    const name = JSON.stringify([segment.table, folded]);
    const at: [string, string, string] = [
      segment.period.end ?? "9999-12-31",
      segment.period.start ?? "0001-01-01",
      segment.column,
    ];
    const seen = latest.get(name);
    const order = seen
      ? compare(at[0], seen[0]) ||
        compare(at[1], seen[1]) ||
        compare(seen[2], at[2])
      : 1;
    if (order > 0) latest.set(name, at);
  }
  for (const column of columns.values()) {
    const name = JSON.stringify([column.table, foldIdentity(column.spelling)]);
    column.spelling = latest.get(name)?.[2] ?? column.spelling;
  }
  return [...columns.values()];
}

/** The project's sources that bind `variable` in `table`. A binding has no
 * column, so a source binds the variable whatever its columns there (reg-core
 * `Binding`); two sources of one table can each bind it. Sources entered by
 * hand name no table and never match. */
export function bindingSources(
  project: ProjectData | null,
  variable: string,
  table: string,
): ProjectCatalogSource[] {
  return (project?.sources ?? []).filter(
    (source): source is ProjectCatalogSource =>
      isCatalogSource(source) &&
      source.table === table &&
      source.bindings.some(
        (binding) => isCatalogBinding(binding) && binding.variable === variable,
      ),
  );
}

/** Inclusive days of a segment, open ends as far as they go. */
const segmentDays = (segment: CatalogSegment): Interval => [
  segment.period.start ?? "0001-01-01",
  catalogLastDate(segment.period) ?? "9999-12-31",
];

/** Days two or more of a table's releases share, with those releases (`show`). */
export type SharedDays = NonNullable<TableShow["shared_release_days"]>;

/** A source's `releases` as the catalog spells them: an order matches a name
 * exactly, else under the identity fold, so "Wave A" names "WAVE A". */
export function sourceReleaseNames(
  source: ProjectSource,
  shared: SharedDays,
): string[] {
  if (!isCatalogSource(source)) return [];
  const known = [...new Set(shared.flatMap((days) => days.releases))];
  return [
    ...new Set(
      (source.releases ?? []).map(
        (name) =>
          known.find((release) => release === name) ??
          known.find(
            (release) => foldIdentity(release) === foldIdentity(name),
          ) ??
          name,
      ),
    ),
  ];
}

const EVERY_DAY: Interval = ["0001-01-01", "9999-12-31"];

const sharedInterval = (days: SharedDays[number]): Interval => [
  days.period.start ?? EVERY_DAY[0],
  catalogLastDate(days.period) ?? EVERY_DAY[1],
];

/** The parallel file of each of `table`'s releases, by name: as the release's
 * rows in `segments` have it, else as the catalog lists it (`fileOf`). */
export function releaseFiles(
  table: string,
  segments: readonly CatalogSegment[],
  fileOf: FileOf,
): (release: string) => string {
  const rows = new Map(
    segments.flatMap((segment) =>
      segment.table === table && segment.release
        ? [[segment.release, fileOf(segment)] as const]
        : [],
    ),
  );
  return (release) => rows.get(release) ?? fileOf({ table, release });
}

/** The releases of the parallel file `file` that `source` has yet to name:
 * those delivering days it asks for that another release delivers too. */
export function releasesToName(
  source: ProjectSource,
  shared: SharedDays,
  file: string,
  fileOfName: (release: string) => string,
): string[] {
  const period = sourcePeriodIntervals(source.period);
  if ("error" in period) return [];
  const named = new Set(sourceReleaseNames(source, shared));
  const asked = period.intervals ?? [EVERY_DAY];
  return [
    ...new Set(
      shared.flatMap((days) =>
        overlapIntervals([sharedInterval(days)], asked).length
          ? days.releases
          : [],
      ),
    ),
  ].filter((name) => !named.has(name) && fileOfName(name) === file);
}

/** A part of a catalog row a source takes. */
export interface ServedPiece {
  segment: CatalogSegment;
  period: CatalogPeriod;
}

/** The parts of each of a variable's columns in one table that `source` takes,
 * by column id; none is a column the source does not take. A binding has no
 * column, so a column is in only where its years meet the source's (#2408),
 * or `within` while a thumb moves (null: every day); on days two of the
 * table's releases share, only the releases the source names serve, a
 * releaseless column giving way, as the order serves them
 * (`reg_core::days::serve`). Takes all of the variable's columns there: one
 * release's rows shadow a releaseless one's. */
export function columnsInSource(
  columns: readonly VariableColumn[],
  source: ProjectSource,
  shared: SharedDays,
  within?: readonly Interval[] | null,
): Map<string, ServedPiece[]> {
  const out = new Map(
    columns.map((column) => [column.id, [] as ServedPiece[]]),
  );
  let requested = within;
  if (requested === undefined) {
    const period = sourcePeriodIntervals(source.period);
    if ("error" in period) return out;
    requested = period.intervals;
  }
  const rows = columns.flatMap((column) =>
    column.segments.map((segment) => ({ id: column.id, segment })),
  );
  const served = serveIntervals(
    rows.map(({ segment }) => [segmentDays(segment), segment.release ?? null]),
    requested ?? [EVERY_DAY],
    shared.map((days) => [sharedInterval(days), days.releases]),
    sourceReleaseNames(source, shared),
  );
  rows.forEach(({ id, segment }, i) => {
    const days = served[i] ?? [];
    const [first, last] = segmentDays(segment);
    // Served whole: the row as the catalog has it, open ends kept.
    const whole =
      days.length === 1 && days[0]?.[0] === first && days[0]?.[1] === last;
    const periods = whole
      ? [segment.period]
      : catalogPeriodWithin(segment.period, days);
    out.get(id)?.push(...periods.map((period) => ({ segment, period })));
  });
  return out;
}

/** A variable's columns in one table, as rows that never draw two names over
 * one time: successive spellings share a row; columns delivered side by side in
 * one file (a slot's members) take a row each (#2408). One name in releases
 * that share days (a year file and a term file) shares a row over all their
 * days (maintainer, 2026-12-22). Overlap is read on the days a lane draws
 * (`displayedPeriods`). */
export function columnRows(
  columns: readonly VariableColumn[],
  periodOf: (segment: CatalogSegment) => CatalogPeriod,
): VariableColumn[][] {
  const segmentDays = (segment: CatalogSegment): Interval => {
    const period = periodOf(segment);
    return [
      period.start ?? "0001-01-01",
      catalogLastDate(period) ?? "9999-12-31",
    ];
  };
  const first = (column: VariableColumn) =>
    column.segments.reduce(
      (least, segment) =>
        segmentDays(segment)[0] < least ? segmentDays(segment)[0] : least,
      "9999-12-31",
    );
  const rows: VariableColumn[][] = [];
  for (const column of columns.toSorted((a, b) =>
    first(a) < first(b) ? -1 : first(a) > first(b) ? 1 : 0,
  )) {
    const days = column.segments.map(segmentDays);
    const free = rows.filter((placed) =>
      placed.every(
        (other) =>
          other.spelling === column.spelling ||
          other.segments.every(
            (segment) =>
              overlapIntervals(days, [segmentDays(segment)]).length === 0,
          ),
      ),
    );
    // Only where one row takes it: after a slot's members, which row a
    // later column continues is unknown, and sharing one would read as a
    // rename of that member. A column whose name a free row had last (a
    // release's) is no slot member: it continues the latest such row.
    const row =
      free.length === 1
        ? free[0]
        : free
            .filter((placed) => placed.at(-1)?.spelling === column.spelling)
            .toSorted((a, b) => {
              const [x, y] = [a, b].map((placed) =>
                placed.reduce(
                  (most, c) => (first(c) > most ? first(c) : most),
                  "",
                ),
              );
              return x < y ? 1 : x > y ? -1 : 0;
            })[0];
    if (row) row.push(column);
    else rows.push([column]);
  }
  return rows;
}

/** The whole years of a column's deliveries inside the add window: each
 * delivery's calendar years, cut to the window, so an add writes years, never
 * a date end (#2409), and keeps the gaps between deliveries. */
function columnWindowOverlap(
  column: VariableColumn,
  window: ProjectStudyWindow,
): { segments: CatalogSegment[]; intervals: Interval[] } {
  const requested = studyWindowInterval(window);
  const segments: CatalogSegment[] = [];
  const intervals: Interval[] = [];
  if (requested === null) return { segments, intervals };
  for (const segment of column.segments) {
    const [start, end] = segmentDays(segment);
    if (start > end) continue;
    const years: Interval = [
      `${start.slice(0, 4)}-01-01`,
      `${end.slice(0, 4)}-12-31`,
    ];
    const overlap = overlapIntervals([years], [requested]);
    if (overlap.length > 0) {
      segments.push(segment);
      intervals.push(...overlap);
    }
  }
  return { segments, intervals: mergeIntervals(intervals) };
}

/** The whole years delivered in the add window, retaining gaps between
 * deliveries. Timeless tables are handled from their metadata, never inferred
 * from open dates. */
export function columnWindowPeriod(
  column: VariableColumn,
  window: ProjectStudyWindow,
): ProjectSourcePeriod | null {
  const { intervals } = columnWindowOverlap(column, window);
  return intervals.length > 0
    ? sourcePeriodFromWire(renderIntervals(intervals))
    : null;
}

/** An added binding: no `type`, so the order reads the catalog's (#2071); the
 * classification is pinned when every coded segment states the same one. */
function defaultBinding(
  variable: string,
  segments: readonly CatalogSegment[],
): ProjectCatalogBinding {
  const classification = segments[0]?.classification;
  return {
    variable,
    follow_successor: false,
    ...(classification &&
    segments.every(
      (segment) =>
        segment.coded === "yes" &&
        segment.identifier !== true &&
        segment.classification === classification,
    )
      ? { classification }
      : {}),
  };
}

function sourceName(sources: readonly ProjectSource[], table: string): string {
  const leaf = table.split("/").at(-1) ?? "source";
  const names = new Set(sources.map((source) => source.name));
  let name = leaf;
  for (let suffix = 2; names.has(name); suffix++) name = `${leaf}_${suffix}`;
  return name;
}

/** Take each variable out of every source of its table that binds it: the
 * binding goes, and a source with it when it was the last (with its panel
 * memberships). Checked as `addColumns` is. */
export function removeBindings(
  project: ProjectData,
  bindings: readonly { variable: string; table: string }[],
): ProjectData {
  let candidate = project;
  for (const { variable, table } of bindings) {
    // Two sources of one table can each bind the variable.
    for (;;) {
      const sourceIndex = candidate.sources.findIndex(
        (source) =>
          isCatalogSource(source) &&
          source.table === table &&
          source.bindings.some(
            (binding) =>
              isCatalogBinding(binding) && binding.variable === variable,
          ),
      );
      if (sourceIndex < 0) break;
      candidate = removeBinding(
        candidate,
        sourceIndex,
        candidate.sources[sourceIndex].bindings.findIndex(
          (binding) =>
            isCatalogBinding(binding) && binding.variable === variable,
        ),
      );
    }
  }
  const checked = checkProject(JSON.stringify(candidate));
  if (!checked.ok)
    throw new Error(
      checked.issues.map((issue) => issue.message).join(" ") ||
        "The variables could not be removed. Check the project and try again.",
    );
  return candidate;
}

/** Whether `sources` together ask for every one of `days`: then adding a
 * file to their variable widens none of them, so a table split by years never
 * takes one year twice. */
function covers(
  sources: readonly ProjectSource[],
  days: readonly Interval[],
): boolean {
  const have = sources.flatMap((source) => {
    const period = sourcePeriodIntervals(source.period);
    return "error" in period ? [] : (period.intervals ?? [EVERY_DAY]);
  });
  return (
    renderIntervals(
      mergeIntervals(overlapIntervals([...days], mergeIntervals(have))),
    ) === renderIntervals(mergeIntervals([...days]))
  );
}

/** Build and check a candidate before the caller sends it through the store. */
export function addColumns(
  project: ProjectData,
  variable: string,
  columns: readonly VariableColumn[],
  window: ProjectStudyWindow,
  tables: readonly TablePeriodMetadata[],
  /** The releases the add names on a source of the variable's, over its new
   * years: none for a press that names no parallel file. */
  toName: (source: ProjectCatalogSource) => readonly string[] = () => [],
): ProjectData {
  // A copy, so the loop below edits the candidate and never the open project.
  const sources: ProjectSource[] = structuredClone(project.sources);
  const byTable = new Map<
    string,
    { segments: CatalogSegment[]; intervals: Interval[]; timeless: boolean }
  >();
  for (const column of columns) {
    const table = tables.find((entry) => entry.fqid === column.table);
    if (!table)
      throw new Error(
        "Table availability is not loaded. Reload the page and try again.",
      );
    const overlap = table.timeless
      ? { segments: column.segments, intervals: [] }
      : columnWindowOverlap(column, window);
    if (!table.timeless && overlap.intervals.length === 0)
      throw new Error(
        `${column.spelling} has no delivery in the years to add. Change the years.`,
      );
    const requested = byTable.get(column.table) ?? {
      segments: [],
      intervals: [],
      timeless: table.timeless,
    };
    requested.segments.push(...overlap.segments);
    requested.intervals.push(...overlap.intervals);
    byTable.set(column.table, requested);
  }
  for (const [table, requested] of byTable) {
    const period: ProjectSourcePeriod = requested.timeless
      ? "_default"
      : sourcePeriodFromWire(
          renderIntervals(mergeIntervals(requested.intervals)),
        );
    // An add goes to a catalog source only, never into one entered by hand:
    // to one that binds the variable already (a file added to it), if any.
    const held = bindingSources({ ...project, sources }, variable, table);
    let source =
      held[0] ??
      sources.find(
        (entry): entry is ProjectCatalogSource =>
          isCatalogSource(entry) && entry.table === table,
      );
    if (!source) {
      source = {
        name: sourceName(sources, table),
        table,
        period,
        bindings: [],
      };
      sources.push(source);
    } else {
      const existing = sourcePeriodIntervals(source.period);
      if ("error" in existing) throw new Error(existing.message);
      // An unbounded source already covers every year. An add never narrows it.
      if (requested.timeless) source.period = "_default";
      else if (
        existing.intervals !== null &&
        !covers(held, requested.intervals)
      )
        source.period = periodCoverageUnion(source.period, period);
    }
    if (
      !source.bindings.some(
        (binding) => isCatalogBinding(binding) && binding.variable === variable,
      )
    )
      source.bindings.push(defaultBinding(variable, requested.segments));
    for (const bound of bindingSources(
      { ...project, sources },
      variable,
      table,
    )) {
      const releases = toName(bound);
      if (releases.length)
        bound.releases = [...(bound.releases ?? []), ...releases];
    }
  }
  const candidate = { ...project, sources };
  const checked = checkProject(JSON.stringify(candidate));
  if (!checked.ok)
    throw new Error(
      checked.issues.map((issue) => issue.message).join(" ") ||
        "The selected columns could not be added. Check the project and try again.",
    );
  return candidate;
}
