/** Projection of 5.1 catalog segments onto the variable page's lanes. */
import {
  bindingSources,
  columnRows,
  columnsInSource,
  columnWindowPeriod,
  type FileOf,
  releaseFiles,
  releasesToName,
  type SharedDays,
  type VariableColumn,
} from "./add_columns";
import type { CatalogPeriod, CatalogSegment, Graph, VariableShow } from "./api";
import { catalogHref } from "./catalog";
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
import { columnDateRuns, columnYearRuns, studyWindow } from "./study_window";
import type { ColumnState } from "./ui/types";

/** A variable's span, with the variable in that table it belongs to, the
 * parallel file it draws, or "", and what pressing it stages. */
export interface PickerSpan extends LaneSpanModel {
  binding: string;
  file: string;
  /** The key a press stages: an add of the table or of this file, or (`removes`)
   * the variable's removal from the table. */
  pick: { key: string; removes: boolean };
}

/** The lane of one parallel file under its table's lane. */
export const fileLane = (table: string, file: string) => `${table}|${file}`;

/**
 * A variable's spans, one lane per table and one row per run of its columns
 * there (#2408): a project binds the variable once per table, so pressing a
 * span stages the variable's add, which takes every column of that table inside
 * the years to add, or, once it is in the project, its removal. A parallel
 * file's span stages that add with the file's releases named; while the project
 * leaves the file out, it stages them also for a variable already in the
 * project (#3061). Successive spellings share a row; columns delivered side by
 * side take a row each (`columnRows`).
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
  tableName = (table) => names.get(table) ?? "Table name unavailable",
  displayed = (segment) => segment.period,
  fileOf = () => "",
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
  /** How the accessible name names a table. */
  tableName?: (table: string) => string;
  /** The period a lane draws a segment over (`displayedPeriods`); the
   * catalog's own by default. */
  displayed?: (segment: CatalogSegment) => CatalogPeriod;
  /** Each parallel file of a table is a lane of its own, under the table's. */
  fileOf?: FileOf;
}): PickerSpan[] {
  const study = studyWindow(project);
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
          inside: !absent && columnWindowPeriod(column, selection) !== null,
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
    /** What a press on a file's rows stages, and how they stand to it. A row
     * of no named file is the table's: it adds or removes the variable. */
    const pickOf = (file: string, drawn: readonly VariableColumn[]) => {
      const own = drawn.flatMap((column) => parts.get(column.id) ?? []);
      const inside = (file ? own : every).some((part) => part.inside);
      // A file the project takes, with none of its releases left to name.
      const chosen =
        own.some((part) => part.taken) &&
        sources.every(
          (each) => releasesToName(each, shared, file, fileOfName).length === 0,
        );
      const removes = !!source && !(file && inside && !chosen);
      const key = !removes && file ? fileLane(binding, file) : binding;
      // How a committed binding stands to the study window and the project's
      // database, in its accessible name.
      const note = readOnly
        ? source
          ? "in project"
          : "read only"
        : source && !removes
          ? "check to add"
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
      const selectable = !readOnly && !!project && (removes || inside);
      // The table's add takes the days no file has to itself, so a file's
      // staged add stages the table's rows too.
      const isSelected =
        selectable && (selected.has(key) || (!removes && !file && stagedFile));
      const staged = isSelected
        ? removes
          ? ("remove" as const)
          : ("add" as const)
        : null;
      return {
        pick: { key, removes },
        note,
        selectable,
        isSelected,
        staged,
        blocked:
          !readOnly &&
          !(source && !removes) &&
          (relation === "disjoint" || unusable),
      };
    };
    const rows = [...files].flatMap(([file, drawn]) => {
      const picked = pickOf(file, drawn);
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
        note,
        selectable,
        isSelected,
        staged,
        blocked,
      } = drawnRow;
      // In date order, so abutting parts of one name join into one run.
      const segments = row
        .flatMap((column): LaneSpanSegment[] => {
          const part = parts.get(column.id);
          if (!part) return [];
          const state: ColumnState = source
            ? part.taken
              ? "in"
              : readOnly
                ? "default"
                : "out"
            : readOnly || part.inside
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
        })
        .sort((a, b) => a.from - b.from);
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
          // A removal takes the whole binding, so every row of it. An add is
          // marked on the rows it takes columns of: a file's row can lie wholly
          // outside the years to add.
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
  members = new Map(),
  graph,
  neighbourColumns,
  names,
  project,
  axis,
  catalogBounds,
  displayed,
  fileOf,
}: {
  focusSpans: readonly LaneSpanModel[];
  /** The page's other subjects' spans (a group's other members): a relation
   * to one is drawn between the two lanes, with no neighbour lane. */
  members?: ReadonlyMap<string, readonly LaneSpanModel[]>;
  graph: Graph | null;
  neighbourColumns: ReadonlyMap<string, readonly VariableColumn[]>;
  names: ReadonlyMap<string, string>;
  project: ProjectData | null;
  axis: [number, number];
  catalogBounds: [number, number];
  /** As `variableSpans` reads them. */
  displayed?: (segment: CatalogSegment) => CatalogPeriod;
  fileOf?: FileOf;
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
  if (!graph) return { lanes, spans, edges, relations };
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
    const register = fqid.split("/").slice(0, 2).join("/");
    const crossRegister =
      register !== graph.focus.split("/").slice(0, 2).join("/");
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
  for (const lane of lanes) {
    lane.relations = relations.get(lane.id);
  }
  return { lanes, spans, edges, relations };
}
