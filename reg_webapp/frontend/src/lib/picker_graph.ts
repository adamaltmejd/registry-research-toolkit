/** Projection of 5.1 catalog segments onto the variable page's lanes. */
import {
  bindingSources,
  columnRows,
  columnsInSource,
  deliveredInWindow,
  type FileOf,
  releaseFiles,
  releasesToName,
  type SharedDays,
  sourceReleaseNames,
  type VariableColumn,
} from "./add_columns";
import type { CatalogPeriod, CatalogSegment, Graph, VariableShow } from "./api";
import { catalogHref, registerOf } from "./catalog";
import { segmentYears, sourcePeriodLabel } from "./catalog_period";
import { inDatabase, type Space } from "./databases";
import {
  type LaneEdgeModel,
  type LaneModel,
  type LaneSpanModel,
  type LaneSpanSegment,
  STATE_RANK,
} from "./lane_model";
import { periodCoverageUnion, periodWindowRelation } from "./period";
import type { ProjectData, ProjectStudyWindow } from "./project_data";
import { studyWindowInterval } from "./reg_core";
import { columnDateRuns, columnYearRuns } from "./study_window";
import type { ColumnState } from "./ui/types";

/** A variable's span, with the variable in that table it belongs to, the
 * parallel file it draws, or "", and what pressing it stages. */
export interface PickerSpan extends LaneSpanModel {
  binding: string;
  file: string;
  /** The key a press stages: an add of the table or of this file, or (`removes`)
   * a removal, of the variable from the table where the key is `binding`, else
   * of this file. */
  pick: { key: string; removes: boolean };
}

/** A row's drawn parts over the whole years their table's deliveries give
 * them (`wholeYears`), in one database or (null) in all. */
export type Widen = <T extends { from: number; to: number }>(
  table: string,
  database: Space | null,
  parts: readonly T[],
) => T[];

/** The lane of one parallel file under its table's lane. */
export const fileLane = (table: string, file: string) => `${table}|${file}`;

/**
 * A variable's spans, one lane per table and one row per run of its columns
 * there (#2408): a project binds the variable once per table, so pressing a
 * span stages the variable's add, which takes every column of that table inside
 * the years to add, or, once it is in the project, its removal. A parallel
 * file's span stages that add with the file's releases named; while the project
 * leaves the file out, it stages them also for a variable already in the
 * project, and while the project names that file beside another, it stages
 * the removal of the file alone (#3061). Successive spellings share a row;
 * columns delivered side by side take a row each (`columnRows`).
 */
export function variableSpans({
  columns,
  variable,
  names,
  project,
  selection,
  axis,
  catalogBounds,
  selected,
  idPrefix = "",
  readOnly = false,
  database = null,
  notInDatabase = new Set(),
  sharedDays = new Map(),
  unreadable = new Set(),
  tableName = (table) => names.get(table) ?? "Table name unavailable",
  displayed,
  widen,
  fileOf,
}: {
  columns: readonly VariableColumn[];
  variable: Pick<VariableShow, "fqid" | "name">;
  names: ReadonlyMap<string, string>;
  project: ProjectData | null;
  selection: ProjectStudyWindow;
  axis: [number, number];
  catalogBounds: [number, number];
  /** The keys staged for a change (`PickerSpan.pick`). */
  selected: ReadonlySet<string>;
  idPrefix?: string;
  /** Shows each column's "in project" state, with nothing to pick. */
  readOnly?: boolean;
  /** The database the project names: a span draws that database's years, and
   * a column it lacks draws its own years as outside it (#2344). */
  database?: Space | null;
  /** The tables whose binding of this variable the project's check says the
   * database lacks over its years (`not_in_database`). */
  notInDatabase?: ReadonlySet<string>;
  /** Per table, the days two of its releases share (`show`): there a source
   * takes only the releases it names. */
  sharedDays?: ReadonlyMap<string, SharedDays>;
  /** The tables whose read of those days failed: nothing there can be told or
   * staged. */
  unreadable?: ReadonlySet<string>;
  /** How the accessible name names a table. */
  tableName?: (table: string) => string;
  /** The period a lane draws a segment over (`displayedPeriods`). */
  displayed: (segment: CatalogSegment) => CatalogPeriod;
  widen: Widen;
  /** Each parallel file of a table is a lane of its own, under the table's. */
  fileOf: FileOf;
}): PickerSpan[] {
  const study = project?.window ?? null;
  const tables = [...new Set(columns.map((column) => column.table))];
  return tables.flatMap((table) => {
    const binding = `${idPrefix}${table}`;
    const sources = bindingSources(project, variable.fqid, table);
    const source = sources.at(0);
    // The years the project takes the variable for here: the union of its
    // sources' periods when it splits the table into several.
    // simplify: periodCoverageUnion lets a later period win over `_default`;
    // take `_default` first if a split table ever pairs one with a dated source.
    const period = source
      ? sources
          .slice(1)
          .reduce(
            (union, next) => periodCoverageUnion(union, next.period),
            source.period,
          )
      : undefined;
    const here = columns
      .filter((column) => column.table === table)
      .map((all) => {
        const column = {
          ...all,
          segments: inDatabase(all.segments, database),
        };
        const absent = column.segments.length === 0;
        return { all, column, absent, drawn: absent ? all : column };
      });
    // Every column of the table at once: a release's rows shadow a
    // releaseless one's on the days it serves.
    const taken = sources.map((source) =>
      columnsInSource(
        here.map(({ drawn }) => drawn),
        source,
        sharedDays.get(table) ?? [],
      ),
    );
    const parts = new Map(
      here.map(({ all, column, absent, drawn }) => [
        all.id,
        {
          drawn,
          absent,
          inside: !absent && deliveredInWindow(column, selection),
          taken: taken.some((served) => !!served.get(drawn.id)?.length),
        },
      ]),
    );
    const every = [...parts.values()];
    const absent = every.every((part) => part.absent);
    // Whether a committed binding can be ordered from the database turns on
    // its requested years, its other column names and its successor: the
    // project's check decides, and the page shows its verdict.
    const unusable = !!source && notInDatabase.has(table);
    const relation =
      period !== undefined
        ? periodWindowRelation(
            period,
            study,
            every.flatMap((part) =>
              columnYearRuns(part.drawn.segments, catalogBounds, axis[0]).map(
                (era): [string, string] => [
                  `${era.from}-01-01`,
                  `${era.to}-12-31`,
                ],
              ),
            ),
          )
        : null;
    const sourceLabel = sourcePeriodLabel(period);
    // Files never share a row: one would read as the continuation of another.
    const files = new Map<string, VariableColumn[]>();
    for (const { all, drawn } of here) {
      const file = all.segments[0] ? fileOf(all.segments[0]) : "";
      files.set(file, [...(files.get(file) ?? []), drawn]);
    }
    const shared = sharedDays.get(table) ?? [];
    const fileOfName = releaseFiles(
      table,
      columns.flatMap((column) => column.segments),
      fileOf,
    );
    const stagedFile = [...files.keys()].some(
      (file) => !!file && selected.has(fileLane(binding, file)),
    );
    const partsOf = (file: string) =>
      (files.get(file) ?? []).flatMap((column) => parts.get(column.id) ?? []);
    const insideOf = (file: string) =>
      partsOf(file).some((part) => part.inside);
    const takes = (file: string) => partsOf(file).some((part) => part.taken);
    // The project's deliveries here cannot be read off the days: their read
    // failed, or is in flight where a press's meaning turns on it.
    const unknown =
      !sharedDays.has(table) &&
      (unreadable.has(table) || (!!source && [...files.keys()].some(Boolean)));
    const window = studyWindowInterval(selection);
    /** Whether a press on the file's rows adds: the variable, or a file the
     * project leaves out or has releases of left to name in the years to add. A
     * row of no named file is the table's, which adds only the variable. */
    const addsOn = (file: string) =>
      !source ||
      (!!file &&
        insideOf(file) &&
        !(
          takes(file) &&
          sources.every(
            (each) =>
              releasesToName(each, shared, file, fileOfName, window).length ===
              0,
          )
        ));
    const named = (file: string) =>
      !!file &&
      sources.some((each) =>
        sourceReleaseNames(each, shared).some(
          (name) => fileOfName(name) === file,
        ),
      );
    const leaving = (file: string) =>
      !addsOn(file) && selected.has(fileLane(binding, file));
    /** Whether a press on a row of `file` takes out something of the project's. */
    const removable = (file: string) =>
      !addsOn(file) && (!file || named(file) || takes(file));
    /** What a press on a file's rows stages, and how they stand to it. */
    const pickOf = (file: string) => {
      if (unknown) {
        // What the project holds, as far as its own names tell it: a file it
        // names, or the table's row where it takes days of it.
        const held = !!source && (file ? named(file) : takes(file));
        return {
          pick: { key: binding, removes: false },
          adds: false,
          held,
          note: held ? "in project" : null,
          selectable: false,
          isSelected: false,
          staged: null,
          blocked: false,
        };
      }
      const inside = insideOf(file);
      const adds = addsOn(file);
      // Not in the project and nothing to add: the press does nothing, unless
      // no other row could remove the variable.
      const idle =
        !!source &&
        !adds &&
        !removable(file) &&
        [...files.keys()].some(removable);
      const removes = !!source && !adds && !idle;
      // The file alone goes while the project names another that stays; the
      // last one takes the variable with it.
      const alone =
        removes &&
        !selected.has(binding) &&
        named(file) &&
        [...files.keys()].some(
          (other) => other !== file && named(other) && !leaving(other),
        );
      const key =
        file && (adds || idle || alone) ? fileLane(binding, file) : binding;
      // How a committed binding stands to the study window and the project's
      // database, in its accessible name.
      const note = readOnly
        ? source
          ? "in project"
          : "read only"
        : source && (adds || idle)
          ? adds
            ? "check to add"
            : "outside the years to add"
          : unusable && database
            ? `In project, not in ${database.name} for its years.`
            : absent && database
              ? source
                ? `In project; this column name is not in ${database.name}.`
                : `Not in ${database.name}.`
              : relation === "disjoint"
                ? `In project, outside the study years (${sourceLabel}).`
                : relation && relation !== "same"
                  ? `In project for ${sourceLabel}, which differs from the study years.`
                  : !project
                    ? source
                      ? "in project"
                      : null
                    : source
                      ? "in project, check to remove"
                      : inside
                        ? "check to add"
                        : "outside the years to add";
      const selectable =
        !readOnly && !!project && (removes || (adds && inside));
      // The table's add takes the days no file has to itself, so a file's
      // staged add stages the table's rows too.
      const isSelected =
        selectable && (selected.has(key) || (!source && !file && stagedFile));
      const staged = isSelected
        ? removes
          ? ("remove" as const)
          : ("add" as const)
        : null;
      return {
        pick: { key, removes },
        adds,
        held: true,
        note,
        selectable,
        isSelected,
        staged,
        blocked:
          !readOnly &&
          !(source && (adds || idle)) &&
          (relation === "disjoint" || unusable),
      };
    };
    const rows = [...files].flatMap(([file, drawn]) => {
      const picked = pickOf(file);
      return columnRows(drawn, displayed).map((row, index) => ({
        row,
        file,
        index,
        lane: file ? fileLane(binding, file) : binding,
        ...picked,
      }));
    });
    return rows.flatMap((drawnRow): PickerSpan[] => {
      const {
        row,
        file,
        lane,
        index,
        pick,
        adds,
        held,
        note,
        selectable,
        isSelected,
        staged,
        blocked,
      } = drawnRow;
      /** The parts of the row's columns the database has, or those it lacks. */
      const partsDrawn = (absent: boolean) =>
        row.flatMap((column): LaneSpanSegment[] => {
          const part = parts.get(column.id);
          if (!part || part.absent !== absent) return [];
          // Pale is what a press does nothing with: a column the project
          // leaves out and can still add is drawn as any other.
          const state: ColumnState =
            source && held && part.taken
              ? "in"
              : !unknown &&
                  (readOnly ||
                    (part.inside && (!source || (adds && selectable))))
                ? "default"
                : "out";
          return columnDateRuns(
            column.segments.map((segment) => ({ period: displayed(segment) })),
            catalogBounds,
            axis[0],
          ).map((run) => ({
            name: column.spelling,
            ...run,
            state,
            // The columns the staged change takes in or out.
            staged: staged === "add" ? part.inside : part.taken,
          }));
        });
      // Columns the database lacks draw their own years, over every database's,
      // and are widened against every database's deliveries. In date order, so
      // abutting parts of one name join into one run.
      const segments = [
        ...widen(table, database, partsDrawn(false)),
        ...widen(table, null, partsDrawn(true)),
      ].sort((a, b) => a.from - b.from);
      if (!segments.length) return [];
      // One name per spelling: releases that share years repeat it.
      const spellings = [...new Set(row.map((column) => column.spelling))];
      const years = segmentYears(row.flatMap((column) => column.segments));
      return [
        {
          id: `${lane}#${index}`,
          lane,
          binding,
          file,
          pick,
          name: spellings.join(", "),
          tableRef: table,
          from: Math.min(...segments.map((segment) => segment.from)),
          to: Math.max(...segments.map((segment) => segment.to)),
          segments,
          years,
          // One line per spelling, over all its columns' years.
          columns:
            spellings.length > 1
              ? spellings.map((name) => ({
                  name,
                  years: segmentYears(
                    row
                      .filter((column) => column.spelling === name)
                      .flatMap((column) => column.segments),
                  ),
                }))
              : undefined,
          state: segments.reduce<ColumnState>(
            (best, segment) =>
              segment.state && STATE_RANK[segment.state] > STATE_RANK[best]
                ? segment.state
                : best,
            "out",
          ),
          selectable,
          isSelected: readOnly ? undefined : isSelected,
          // A removal marks every row that stages it. An add is marked on the
          // rows it takes columns of: a file's row can lie wholly outside the
          // years to add.
          staged:
            staged === "remove" || segments.some((segment) => segment.staged)
              ? staged
              : null,
          blocked,
          accessibleName: [
            ...spellings,
            variable.name,
            tableName(table),
            file,
            years,
            note,
          ]
            .filter(Boolean)
            .join(", "),
        },
      ];
    });
  });
}

/** One-hop succession on the coverage drawing; API subjects are the newer end. */
export function successionLanes({
  focusSpans,
  members,
  graph,
  neighbourColumns,
  names,
  project,
  axis,
  catalogBounds,
  displayed,
  widen,
  fileOf,
}: {
  focusSpans: readonly LaneSpanModel[];
  /** The page's other subjects' spans (a group's other members): a relation
   * to one is drawn between the two lanes, with no neighbour lane. */
  members: ReadonlyMap<string, readonly LaneSpanModel[]>;
  graph: Graph;
  neighbourColumns: ReadonlyMap<string, readonly VariableColumn[]>;
  names: ReadonlyMap<string, string>;
  project: ProjectData | null;
  axis: [number, number];
  catalogBounds: [number, number];
  /** As `variableSpans` reads them. */
  displayed: (segment: CatalogSegment) => CatalogPeriod;
  widen: Widen;
  fileOf: FileOf;
}): {
  lanes: LaneModel[];
  spans: LaneSpanModel[];
  edges: LaneEdgeModel[];
  relations: ReadonlyMap<string, string[]>;
} {
  const lanes: LaneModel[] = [];
  const spans: LaneSpanModel[] = [];
  const edges: LaneEdgeModel[] = [];
  const relations = new Map<string, string[]>();
  const byVariable = new Map<string, readonly LaneSpanModel[]>();
  for (const [fqid, memberSpans] of members) byVariable.set(fqid, memberSpans);
  byVariable.set(graph.focus, focusSpans);
  const nodes = new Map(graph.nodes.map((node) => [node.fqid, node]));
  for (const [fqid, columns] of neighbourColumns) {
    const node = nodes.get(fqid);
    if (
      !node ||
      node.kind !== "variable" ||
      fqid === graph.focus ||
      members.has(fqid)
    )
      continue;
    const register = registerOf(fqid);
    const crossRegister = register !== registerOf(graph.focus);
    const tableNames = new Map(
      columns.map((column) => {
        const tableName = names.get(column.table) ?? "Table name unavailable";
        const registerName = names.get(register) ?? "Register name unavailable";
        return [
          column.table,
          crossRegister && column.table !== register
            ? `${registerName}, ${tableName}`
            : crossRegister
              ? registerName
              : tableName,
        ];
      }),
    );
    const projected = variableSpans({
      columns,
      variable: node,
      names,
      project,
      axis,
      catalogBounds,
      selection: { from: axis[0], to: axis[1] },
      displayed,
      widen,
      fileOf,
      selected: new Set(),
      idPrefix: `${fqid}|`,
      readOnly: true,
      tableName: (table) => tableNames.get(table) ?? "Table name unavailable",
    });
    byVariable.set(fqid, projected);
    spans.push(...projected);
    for (const span of new Map(
      projected.map((span) => [span.lane, span]),
    ).values()) {
      const table = tableNames.get(span.tableRef ?? "");
      lanes.push({
        id: span.lane,
        name: node.name,
        sub: {
          text: [table ?? "Table name unavailable", span.file]
            .filter(Boolean)
            .join(", "),
        },
        href: catalogHref(fqid),
      });
    }
  }
  for (const edge of graph.edges) {
    if (edge.kind !== "continues") continue;
    const predecessors =
      byVariable.get(edge.to)?.toSorted((a, b) => b.to - a.to) ?? [];
    const successors =
      byVariable.get(edge.from)?.toSorted((a, b) => a.from - b.from) ?? [];
    let predecessor = predecessors[0];
    let successor = successors[0];
    // Anchor on the neighbour's end, then prefer its table on the focus variable.
    if (edge.from === graph.focus && predecessor) {
      successor =
        successors.find((span) => span.tableRef === predecessor?.tableRef) ??
        successor;
    } else if (edge.to === graph.focus && successor) {
      predecessor =
        predecessors.find((span) => span.tableRef === successor?.tableRef) ??
        predecessor;
    }
    const newer = nodes.get(edge.from);
    const older = nodes.get(edge.to);
    if (!newer || !older || !predecessor || !successor) continue;
    const year = edge.at?.start ? Number(edge.at.start.slice(0, 4)) : null;
    // LaneGraph supplies the final period for each lane's relation sentences.
    const caveat = edge.caveat ? `. ${edge.caveat.replace(/\.$/, "")}` : "";
    relations.set(predecessor.lane, [
      ...(relations.get(predecessor.lane) ?? []),
      `Succeeded by ${newer.name}${year === null ? "" : ` from ${year}`}${caveat}`,
    ]);
    relations.set(successor.lane, [
      ...(relations.get(successor.lane) ?? []),
      `Continues ${older.name}${caveat}`,
    ]);
    edges.push({
      id: `${edge.to}|${edge.from}|${edge.at?.start ?? ""}`,
      from: predecessor.id,
      to: successor.id,
      year,
    });
  }
  const firstYear = new Map(
    lanes.map((lane) => [
      lane.id,
      Math.min(
        ...spans
          .filter((span) => span.lane === lane.id)
          .map((span) => span.from),
      ),
    ]),
  );
  lanes.sort((a, b) => (firstYear.get(a.id) ?? 0) - (firstYear.get(b.id) ?? 0));
  return { lanes, spans, edges, relations };
}
