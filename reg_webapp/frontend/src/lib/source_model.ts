import {
  columnRows,
  columnsInSource,
  sourceReleaseNames,
  variableColumns,
} from "./add_columns";
import type {
  CatalogPeriod,
  CatalogSegment,
  RegisterShow,
  TableShow,
} from "./api";
import { catalogHref } from "./catalog";
import {
  catalogPeriodRuns,
  catalogPeriodWithin,
  inTableGrain,
  sourcePeriodLabel,
} from "./catalog_period";
import type { LaneModel, LaneSpanModel } from "./lane_model";
import { sourcePeriodYearWindows } from "./period";
import {
  isCatalogBinding,
  type ProjectCatalogSource,
  type ProjectStudyWindow,
} from "./project_data";
import {
  sourcePeriodIntervals,
  sourcePeriodYears,
  studyWindowInterval,
} from "./reg_core";
import { columnDateRuns, displayedPeriods, tableYears } from "./study_window";
import { issueNames, type ValidationIssue } from "./validation";

/** The catalog table a source reads, from its register's `show`. */
export type SourceTable = RegisterShow["tables"][number];

/** A column of the card beside its lane: what its actions and the block below it
 * show. */
export interface SourceColumn {
  /** The column's place in the file, columns entered by hand included. */
  bindingIndex: number;
  name: string;
  /** Its spellings, and whether the project's period takes each. */
  spellings: { id: string; name: string; taken: boolean }[];
  /** The classification it is pinned to and those it can be, or null where there is
   * nothing to pin. */
  pin: {
    classification: string | null;
    options: { ref: string; delivered: boolean }[];
  } | null;
  findings: ValidationIssue[];
}

/** Everything the card of a catalog source draws, from the source, the catalog's
 * reads and the window a thumb is dragged to. */
export function sourceModel({
  source,
  sourcePath,
  issues,
  names,
  segments,
  sharedDays,
  table,
  schoolYears,
  axis,
  bounds,
  loading,
  failed,
  dragging,
}: {
  source: ProjectCatalogSource;
  /** `/sources/<index>`: where the check's findings locate it. */
  sourcePath: string;
  issues: readonly ValidationIssue[];
  names: ReadonlyMap<string, string>;
  segments: ReadonlyMap<string, readonly CatalogSegment[]>;
  /** The days two of the table's releases share (its `show`). */
  sharedDays: NonNullable<TableShow["shared_release_days"]>;
  table: SourceTable | undefined;
  /** The order lists the table among its `school_year_tables`. */
  schoolYears: boolean;
  axis: readonly [number, number];
  bounds: [number, number];
  /** The card's reads are in flight, or failed. */
  loading: boolean;
  failed: boolean;
  dragging: ProjectStudyWindow | null;
}) {
  // Any dated period rests the thumbs on its years, a date period's too
  // (#2409); only whole years are what the thumbs write.
  const stored = sourcePeriodYearWindows(source.period);
  const wholeYears = sourcePeriodYears(source.period);
  const hull = stored
    ? { from: stored[0].from, to: stored[stored.length - 1].to }
    : null;
  const covered = tableYears(table, bounds);
  const timeless = table?.timeless === true;
  const resting =
    hull ?? (source.period === "_default" && !timeless ? covered : null);
  const unbounded = source.period === "_default" || timeless;
  const graph = !loading && !failed && !!table && (hull !== null || unbounded);

  const period = sourcePeriodIntervals(source.period);
  // The days the source asks for, or the dragged window's while a thumb
  // moves; null (every day) for a year-independent source.
  const within = dragging
    ? [studyWindowInterval(dragging)].filter((days) => days !== null)
    : "intervals" in period
      ? period.intervals
      : null;
  // The shared days the stored period asks for, cut to it: an order names the
  // releases that serve them (crates/DESIGN.md, "Concurrent releases").
  const asked = "error" in period ? [] : period.intervals;
  const shared = sharedDays.flatMap((days) => {
    const cut = asked ? catalogPeriodWithin(days.period, asked) : [days.period];
    return cut.length ? [{ periods: cut, releases: days.releases }] : [];
  });
  const offered = [...new Set(shared.flatMap((days) => days.releases))];
  const named = sourceReleaseNames(source, sharedDays);

  // The text reads in the table's grain, as the delivery summary does (#2416);
  // the drawing keeps the cut.
  const yearsOf = (pieces: readonly { period: CatalogPeriod }[]) =>
    catalogPeriodRuns(
      inTableGrain(
        pieces.map((piece) => piece.period),
        schoolYears,
      ),
    ) ?? "";
  const spans: LaneSpanModel[] = [];
  const lanes: LaneModel[] = [];
  const columns = new Map<string, SourceColumn>();
  source.bindings.forEach((binding, bindingIndex) => {
    if (!isCatalogBinding(binding)) return;
    const id = binding.variable;
    const path = `${sourcePath}/bindings/${bindingIndex}`;
    const findings = issues.filter(
      (issue) => issue.path === path || issue.path.startsWith(`${path}/`),
    );
    // A variable this steward does not offer has no page to read its name
    // from; the check's finding about it names it (#2220).
    const name =
      names.get(id) ??
      findings.map((issue) => issueNames(issue).get(id)).find(Boolean) ??
      "Variable name unavailable";
    const onTable = (segments.get(id) ?? []).filter(
      (segment) => segment.table === source.table,
    );
    const all = variableColumns(onTable);
    // What the stored source takes, and what the dragged window would.
    const taken = columnsInSource(all, source, sharedDays);
    const drawnTaken = dragging
      ? columnsInSource(all, source, sharedDays, within)
      : taken;
    // The server's verdict that the chosen database lacks the column: its lane
    // draws it blocked, as the variable page draws a column outside the study
    // years, not with the plain in-project fill (#2343).
    const elsewhere = findings.some(
      (issue) => issue.code === "not_in_database",
    );
    const delivered = new Set(
      [...taken.values()].flatMap((pieces) =>
        pieces.flatMap(({ segment }) =>
          segment.classification ? [segment.classification] : [],
        ),
      ),
    );
    // One row per run of the variable's columns, successive spellings on one
    // row (#2408). A lane is in the project for its source's days only, so a
    // column is drawn over those days and one outside them is not drawn.
    // Rows pack on the days a lane draws: a snapshot takes its year. The
    // card keeps the source's cut, so no cadence widens it (#2416).
    columnRows(
      all,
      displayedPeriods(onTable, () => null),
    ).forEach((row, index) => {
      const drawn = row.flatMap((column) => {
        const inProject = drawnTaken.get(column.id) ?? [];
        return inProject.length ? [{ column, inProject }] : [];
      });
      // In date order, so abutting parts of one name join into one run.
      const runs = drawn
        .flatMap(({ column, inProject }) =>
          columnDateRuns(inProject, bounds, axis[0]).map((run) => ({
            name: column.spelling,
            ...run,
          })),
        )
        .sort((a, b) => a.from - b.from);
      if (!runs.length) return;
      // One name per spelling: releases that share years repeat it.
      const spellings = [
        ...new Set(drawn.map(({ column }) => column.spelling)),
      ];
      const years = yearsOf(drawn.flatMap(({ inProject }) => inProject));
      spans.push({
        id: `${id}:${index}`,
        lane: id,
        name: spellings.join(", "),
        from: Math.min(...runs.map((run) => run.from)),
        to: Math.max(...runs.map((run) => run.to)),
        segments: runs,
        years,
        // One line per spelling, over all its columns' years.
        columns:
          spellings.length > 1
            ? spellings.map((spelling) => ({
                name: spelling,
                years: yearsOf(
                  drawn
                    .filter(({ column }) => column.spelling === spelling)
                    .flatMap(({ inProject }) => inProject),
                ),
              }))
            : undefined,
        state: "in",
        blocked: elsewhere,
        selectable: false,
        accessibleName: [
          ...spellings,
          name,
          years,
          elsewhere ? "not in the chosen database" : "in project",
        ]
          .filter(Boolean)
          .join(", "),
      });
    });
    const pinned =
      !!binding.classification ||
      findings.some(
        (issue) => issue.code === "classification_version_ambiguous",
      );
    columns.set(id, {
      bindingIndex,
      name,
      spellings: all.map((column) => ({
        id: column.id,
        name: column.spelling,
        taken: !elsewhere && !!taken.get(column.id)?.length,
      })),
      pin: pinned
        ? {
            classification: binding.classification ?? null,
            options: [
              ...new Set([
                ...delivered,
                ...(binding.classification ? [binding.classification] : []),
              ]),
            ].map((ref) => ({ ref, delivered: delivered.has(ref) })),
          }
        : null,
      findings,
    });
    lanes.push({
      id,
      name,
      // A variable the catalog does not name has no page to link to.
      href: names.has(id) ? catalogHref(id) : null,
      action: true,
      // Only a slot with something in it: an empty one still took a padded row
      // under the lane, with a sliver of the study band.
      below: !graph || pinned || findings.length > 0,
    });
  });
  return {
    /** The years are drawn; else the lanes are a plain list. */
    graph,
    lanes,
    spans,
    /** By variable, as the lanes. */
    columns,
    covered,
    /** The stored years as one span, which a thumb at rest is compared with. */
    hull,
    /** Where the thumbs are; null draws none. */
    selection: timeless ? null : (dragging ?? resting),
    // A stored period outside table coverage is preserved, including both thumbs.
    thumbBounds:
      covered && resting
        ? {
            from: Math.min(covered.from, resting.from),
            to: Math.max(covered.to, resting.to),
          }
        : null,
    periodYears: unbounded ? null : sourcePeriodLabel(source.period),
    /** What moving a thumb would take away, or null. */
    dragReplaces:
      graph && stored && wholeYears?.length !== 1
        ? wholeYears
          ? "Moving a thumb replaces these years with one span."
          : "Moving a thumb replaces this period with whole years."
        : null,
    releases: {
      years: catalogPeriodRuns(shared.flatMap((days) => days.periods)),
      named,
      // A named release that serves none of these years stays a choice, so its
      // finding can be cleared here.
      options: [
        ...offered,
        ...named.filter((name) => !offered.includes(name)),
      ].map((name) => ({
        id: name,
        name: offered.includes(name) ? name : `${name} (not for these years)`,
      })),
    },
    /** The findings on the source itself; a column's are with the column. */
    findings: issues.filter(
      (issue) =>
        (issue.path === sourcePath ||
          issue.path.startsWith(`${sourcePath}/`)) &&
        !issue.path.startsWith(`${sourcePath}/bindings/`),
    ),
  };
}
