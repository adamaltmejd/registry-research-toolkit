import {
  addColumns,
  bindingSources,
  type Deliveries,
  deliveredInWindow,
  type FileOf,
  releaseFiles,
  releasesToName,
  removeBindings,
  removeFiles,
  type SharedDays,
  sourceReleaseNames,
  type TablePeriodMetadata,
  type VariableColumn,
  variableColumns,
} from "./add_columns";
import type {
  CatalogSegment,
  Context,
  Coverage,
  Graph,
  OrderCheck,
} from "./api";

import { count, svCollator } from "./catalog";
import {
  deliveredPeriods,
  segmentYears,
  sourcePeriodLabel,
} from "./catalog_period";
import { onlyType, segmentType } from "./column_type";
import {
  chosenDatabase,
  databasesLine,
  inDatabase,
  stewardDatabases,
} from "./databases";
import type { LaneModel } from "./lane_model";
import {
  clampYearWindow,
  coveragePeriod,
  dataAxis,
  sameYearWindow,
  uncoveredYears,
  yearWindowLabel,
} from "./period";
import { fileLane, variableSpans, type Widen } from "./picker_graph";
import {
  catalogBindings,
  isCatalogSource,
  isManualBinding,
  type ProjectCatalogSource,
  type ProjectData,
  type ProjectStudyWindow,
} from "./project_data";
import type { Probe } from "./refusals";
import { studyWindowInterval } from "./reg_core";
import {
  columnDateRuns,
  columnYearRuns,
  datedYearRuns,
  displayedPeriods,
  wholeYears,
} from "./study_window";
import {
  issueNames,
  issueRefs,
  pageMessage,
  plainIssueText,
  type ValidationIssue,
} from "./validation";
import { windowBounds } from "./window_bounds";

/** A variable the page draws and adds from. */
export interface CoverageSubject {
  fqid: string;
  name: string;
  segments: readonly CatalogSegment[];
  /** A group member: its heading row, over one lane per table. Without it
   * (the variable page) the tables' lanes are the lanes. */
  lane?: Omit<LaneModel, "id" | "relations" | "joined">;
}

export interface CoverageInput {
  subjects: readonly CoverageSubject[];
  names: ReadonlyMap<string, string>;
  context: Context | null;
  tables: readonly TablePeriodMetadata[] | null;
  validation: OrderCheck | null;
  successions: readonly Graph[];
  /** What the register's tables deliver. */
  coverage: Coverage["tables"];
  /** The shared days of the bound tables and of those with parallel files, by
   * table; a table is missing until its days are read. */
  sharedDays: ReadonlyMap<string, SharedDays>;
  /** The tables whose read of those days failed. */
  unreadable?: ReadonlySet<string>;
  draft: ProjectData | null;
  allowAdd: boolean;
  /** The staged keys (`PickerSpan.pick`). */
  selected: ReadonlySet<string>;
  /** The years to add as last moved, or null for the study window's. */
  period: ProjectStudyWindow | null;
  /** The parallel file each segment is delivered in. */
  fileOf: FileOf;
  /** The adds the order refuses, by `Probe.key`. */
  refused?: ReadonlyMap<string, readonly ValidationIssue[]>;
}

/** TRIAL (maintainer 2026-12-26), for the maintainer to choose: which
 * timelines draw a column's type glyph in place of the column glyph. "always"
 * is variant A; "differing" is variant B, only the pages whose types differ. */
const TYPE_GLYPHS: "always" | "differing" = "always";

/** The coverage drawing and its add flow, from the page's reads, the project and
 * what the reader has staged: everything VariableCoverage shows, with no view
 * library in it. */
export function coverageModel({
  subjects,
  names,
  context,
  tables,
  validation,
  successions,
  coverage,
  sharedDays,
  unreadable,
  draft,
  allowAdd,
  selected,
  period,
  fileOf,
  refused = new Map(),
}: CoverageInput) {
  // Only a live project can take columns: without one there are no thumbs,
  // no shading and no years to add (maintainer, #2399, 2026-11-11).
  const live = allowAdd && draft !== null;
  const bounds = windowBounds(context);
  const catalogBounds: [number, number] = [bounds.min, bounds.max];
  const study = draft?.window ?? null;
  const databases = stewardDatabases(context);
  const database = chosenDatabase(context, draft);
  // What the add flow reads of a column: its rows in the project's database.
  const offered = (column: VariableColumn): VariableColumn => ({
    ...column,
    segments: inDatabase(column.segments, database),
  });
  // Every column of every subject by its span id: a group member's carries
  // its fqid, since two members can share a table and a column name.
  const prefix = (subject: CoverageSubject) =>
    subject.lane ? `${subject.fqid}|` : "";
  const columnsOf = new Map(
    subjects.map((subject) => [
      subject.fqid,
      variableColumns(subject.segments),
    ]),
  );
  // What is picked is a variable in a table, its lane (#2408): a project
  // binds a variable once per table, so a press stages every column of that
  // table inside the years to add, or, once bound, the binding's removal.
  const bindings = subjects.flatMap((subject) => {
    const columns = columnsOf.get(subject.fqid) ?? [];
    return [...new Set(columns.map((column) => column.table))].map((table) => ({
      key: `${prefix(subject)}${table}`,
      subject,
      table,
      columns: columns.filter((column) => column.table === table),
      sources: bindingSources(draft, subject.fqid, table),
    }));
  });
  const inWindow = (
    binding: (typeof bindings)[number],
    window: ProjectStudyWindow,
  ) =>
    binding.columns.filter((column) =>
      deliveredInWindow(offered(column), window),
    );
  // What every lane, row and the axis draw a segment over, from each table's
  // cadence; the years to add stay on the delivered days.
  const drawnSegments = subjects.flatMap((subject) => subject.segments);
  const cadences = new Map(
    (tables ?? []).map((table) => [table.fqid, table.cadence]),
  );
  const displayed = displayedPeriods(drawnSegments, (table) =>
    cadences.get(table),
  );
  const runs = columnYearRuns(
    subjects.flatMap((subject) => subject.segments),
    catalogBounds,
  );
  const delivered = segmentYears(
    subjects.flatMap((subject) => subject.segments),
  );
  const available = runs.length
    ? { from: runs[0].from, to: runs[runs.length - 1].to }
    : null;
  // The years to add before a thumb moves: the study window cut to the years
  // the data has (to their nearest end where it lies wholly outside them), or
  // without one all of them.
  const seed = available
    ? study
      ? clampYearWindow(study, available.from, available.to)
      : available
    : (study ?? { from: bounds.min, to: bounds.max });
  // A period dragged before the project closed no longer applies.
  const active =
    live && available
      ? clampYearWindow(period ?? seed, available.from, available.to)
      : seed;
  const differs = !sameYearWindow(active, seed);
  const axis = dataAxis(
    [
      // The register's own years, so every page of one register has one axis
      // and an early end or a late start shows as empty track (maintainer,
      // 2026-12-22).
      ...datedYearRuns(tables ?? [], catalogBounds).flatMap((run) => [
        run.from,
        run.to,
      ]),
      // The drawing's years, as its lanes draw them: a delivery drawn over
      // its table's cadence can end past its last delivered day.
      ...columnYearRuns(
        drawnSegments.map((segment) => ({ period: displayed(segment) })),
        catalogBounds,
      ).flatMap((run) => [run.from, run.to]),
      active.from,
      active.to,
    ],
    study,
    catalogBounds,
  );
  const widen: Widen = (table, drawnIn, parts) =>
    wholeYears(
      parts,
      columnDateRuns(
        deliveredPeriods(
          inDatabase(coverage, drawnIn).filter((row) => row.fqid === table),
          true,
        ).map((period) => ({ period })),
        catalogBounds,
        axis[0],
      ),
      cadences.get(table),
    );
  // Every member of a group in one table: the page's head names it, and a
  // member is its own lane, with no table row (#2561).
  const oneTable =
    subjects.every((subject) => subject.lane) &&
    new Set(bindings.map((binding) => binding.table)).size === 1;
  /** A group member whose one table's lane is the member's own. */
  const ownLane = new Map(
    oneTable
      ? bindings.map((binding) => [binding.key, binding.subject.fqid])
      : [],
  );
  const removes = bindings.filter(
    (binding) => selected.has(binding.key) && binding.sources.length > 0,
  );
  /** A table's parallel files in `columns`, first delivered first. */
  const filesOf = (columns: readonly VariableColumn[]) => {
    const first = new Map<string, string>();
    for (const segment of columns.flatMap((column) => column.segments)) {
      const file = fileOf(segment);
      const start = segment.period.start ?? "";
      const seen = first.get(file);
      if (file && (seen === undefined || start < seen)) first.set(file, start);
    }
    return [...first]
      .sort(([a, x], [b, y]) => x.localeCompare(y) || svCollator.compare(a, b))
      .map(([file]) => file);
  };
  // A variable's add in one table or file, as `Probe.key` names it: with what
  // the order's answer to it rests on, apart from the years to add, so an
  // answer is not read once the study years or the table's sources changed.
  const addKey = (
    { subject, table }: { subject: CoverageSubject; table: string },
    pick: string,
  ) =>
    JSON.stringify([
      subject.fqid,
      pick,
      draft?.catalog,
      draft?.window,
      draft?.linkage,
      draft?.sources.filter(
        (source) => isCatalogSource(source) && source.table === table,
      ),
    ]);
  const typeOf =
    TYPE_GLYPHS === "always" || onlyType(drawnSegments) === null
      ? segmentType
      : () => null;
  const spansOf = new Map(
    subjects.map((subject) => [
      subject.fqid,
      variableSpans({
        columns: columnsOf.get(subject.fqid) ?? [],
        displayed,
        widen,
        fileOf,
        typeOf,
        variable: subject,
        names,
        project: live ? draft : null,
        selection: active,
        axis,
        catalogBounds,
        selected,
        idPrefix: prefix(subject),
        database,
        sharedDays,
        unreadable,
        refused: new Set(
          bindings.flatMap((binding) =>
            binding.subject === subject
              ? [
                  binding.key,
                  ...filesOf(binding.columns).map((file) =>
                    fileLane(binding.key, file),
                  ),
                ].filter((pick) => refused.has(addKey(binding, pick)))
              : [],
          ),
        ),
        notInDatabase: new Set(
          (validation?.issues ?? []).flatMap((issue) =>
            issue.code === "not_in_database" &&
            issue.variable === subject.fqid &&
            issue.table
              ? [issue.table]
              : [],
          ),
        ),
      }).map((span) => ({
        ...span,
        lane: ownLane.get(span.lane) ?? span.lane,
      })),
    ]),
  );
  const spans = [...spansOf.values()].flat();
  /** The columns an add of `files` takes of `binding` inside `window`: the
   * pressed files' rows and, for a variable new to the table, the rows of no
   * named file. Never a file that was not pressed. */
  const taking = (
    binding: (typeof bindings)[number],
    files: readonly string[],
    window: ProjectStudyWindow,
  ) =>
    binding.columns.flatMap((column) => {
      const own = offered(column);
      const taken = {
        ...own,
        segments: own.segments.filter((segment) => {
          const file = fileOf(segment);
          return file ? files.includes(file) : binding.sources.length === 0;
        }),
      };
      return deliveredInWindow(taken, window) ? [taken] : [];
    });
  // A variable is added to a table it is not yet bound in, or a parallel file's
  // releases to one it is.
  const adds = bindings.flatMap((binding) => {
    const files = unique(
      spans.flatMap((span) =>
        span.binding === binding.key &&
        span.file &&
        span.selectable &&
        !span.pick.removes &&
        selected.has(span.pick.key)
          ? [span.file]
          : [],
      ),
    );
    const bound = binding.sources.length > 0;
    const pressed =
      files.length > 0 ||
      (!bound &&
        selected.has(binding.key) &&
        !refused.has(addKey(binding, binding.key)));
    return pressed && taking(binding, files, active).length > 0
      ? [{ binding, bound, files }]
      : [];
  });
  // The files staged to leave a variable that stays.
  const drops = bindings.flatMap((binding) => {
    const files = unique(
      spans.flatMap((span) =>
        span.binding === binding.key &&
        span.pick.removes &&
        span.pick.key !== binding.key &&
        selected.has(span.pick.key)
          ? [span.file]
          : [],
      ),
    );
    return files.length ? [{ binding, files }] : [];
  });
  const fileOfName = (table: string) =>
    releaseFiles(
      table,
      subjects.flatMap((subject) => subject.segments),
      fileOf,
    );
  const links = memberLinks(subjects, successions);
  const years = runs.flatMap((run) =>
    Array.from({ length: run.to - run.from + 1 }, (_, i) => run.from + i),
  );
  const outside = study ? uncoveredYears(study, available) : [];
  // A source whose every variable is staged to go leaves the project with
  // them; the bar says so before the press (Operator, #2408).
  const emptied = [
    ...new Set(removes.flatMap(({ sources }) => sources)),
  ].filter((source) =>
    catalogBindings(source).every((binding) =>
      removes.some(
        (staged) =>
          staged.sources.includes(source) &&
          staged.subject.fqid === binding.variable,
      ),
    ),
  );
  // A source that goes leaves its panels too.
  const grouped = emptied.some((source) =>
    draft?.panels?.some((panel) => panel.members.includes(source.name)),
  );
  // The source's name (the file's join key) stands in where the catalog has
  // no name for the table.
  const tableName = (table: string) =>
    names.get(table) ??
    draft?.sources.find(
      (source) => isCatalogSource(source) && source.table === table,
    )?.name ??
    table;
  // A table the project splits into several sources: a removal takes the
  // variable from each, and the bar says how many (Operator, #2408).
  const spread = removes
    .filter(({ sources }) => sources.length > 1)
    .map(
      ({ subject, table, sources }) =>
        `Removes ${subject.name} from ${sources.length} sources of ${tableName(table)}.`,
    );
  const emptiedTables = [...new Set(emptied.map((source) => source.table))];
  // A source names its releases for all its columns, so a file chosen or
  // dropped for one variable is so for every variable of the table.
  const variablesOf = (table: string, staged: readonly string[] = []) =>
    new Set([
      ...(draft?.sources ?? []).flatMap((source) =>
        isCatalogSource(source) && source.table === table
          ? catalogBindings(source).map((binding) => binding.variable)
          : [],
      ),
      ...staged,
    ]).size;
  const dropNotes = unique(drops.map(({ binding }) => binding.table)).flatMap(
    (table) =>
      variablesOf(table) > 1
        ? [
            `Removes ${namedDeliveries(
              unique(
                drops.flatMap((drop) =>
                  drop.binding.table === table ? drop.files : [],
                ),
              ),
            )} from all ${tableName(table)} columns in the project.`,
          ]
        : [],
  );
  const removalNote =
    [
      ...dropNotes,
      ...spread,
      ...(emptied.length
        ? [
            `Also removes ${listNames(
              emptiedTables.map((table) => {
                const going = emptied.filter(
                  (source) => source.table === table,
                );
                // The table leaves only when none of its sources is left;
                // otherwise name the sources that go by their years.
                const kept = (draft?.sources ?? []).some(
                  (source) =>
                    isCatalogSource(source) &&
                    source.table === table &&
                    !going.includes(source),
                );
                if (!kept) return tableName(table);
                const years = going
                  .map((source) => sourcePeriodLabel(source.period))
                  .filter(Boolean)
                  .join(", ");
                return `${count(going.length, "source")} of ${tableName(table)}${years ? ` (${years})` : ""}`;
              }),
            )} from the project${grouped ? " and from its panels" : ""}.`,
          ]
        : []),
      // A catalog table keeps one catalog column at least, so the columns
      // entered by hand in a table that goes are removed with it.
      ...(emptied.some((source) => source.bindings.some(isManualBinding))
        ? ["Columns entered by hand in those tables are removed too."]
        : []),
    ].join(" ") || null;

  /** The parallel files the table's sources name already. */
  const namedFiles = (table: string) =>
    (draft?.sources ?? []).flatMap((source) =>
      isCatalogSource(source) && source.table === table
        ? sourceReleaseNames(source, sharedDays.get(table) ?? []).flatMap(
            (name) => fileOfName(table)(name) || [],
          )
        : [],
    );
  const fileNote =
    unique(adds.map(({ binding }) => binding.table))
      .flatMap((table) => {
        const staged = adds.filter((add) => add.binding.table === table);
        const sources = (draft?.sources ?? []).filter(
          (source) => isCatalogSource(source) && source.table === table,
        );
        const chosen = unique(staged.flatMap((add) => add.files)).filter(
          (file) =>
            sources.length === 0 ||
            sources.some(
              (source) =>
                releasesToName(
                  source,
                  sharedDays.get(table) ?? [],
                  file,
                  fileOfName(table),
                  studyWindowInterval(active),
                ).length > 0,
            ),
        );
        // A variable joining the table's sources is ordered from the files
        // they name too.
        const joins = staged.some(({ bound }) => !bound);
        const files =
          chosen.length || joins
            ? unique([...namedFiles(table), ...chosen])
            : [];
        const variables = variablesOf(
          table,
          staged.map(({ binding }) => binding.subject.fqid),
        );
        return variables > 1 && files.length
          ? [
              `${namedDeliveries(files).replace("the", "The")} ${files.length === 1 ? "applies" : "apply"} to all ${tableName(table)} columns in the project.`,
            ]
          : [];
      })
      .join(" ") || null;

  /** The staged keys that a new window leaves something to do with. */
  const keepStaged = (next: ProjectStudyWindow | null) => {
    const window = next ?? seed;
    const kept = bindings.flatMap((binding) => [
      ...(selected.has(binding.key) &&
      (binding.sources.length > 0 || taking(binding, [], window).length > 0)
        ? [binding.key]
        : []),
      ...spans.flatMap((span) =>
        span.binding === binding.key &&
        span.pick.key !== binding.key &&
        selected.has(span.pick.key) &&
        (span.pick.removes ||
          inWindow(binding, window).some((column) =>
            column.segments.some((segment) => fileOf(segment) === span.file),
          ))
          ? [span.pick.key]
          : [],
      ),
    ]);
    return new Set(kept);
  };
  /** The staged keys after a press on the span `id`. Unpressing a table's row
   * takes back its whole change; an add and a removal of one variable in one
   * table never both stand. */
  const toggle = (staged: ReadonlySet<string>, id: string) => {
    const span = spans.find((each) => each.id === id);
    const next = new Set(staged);
    if (!span) return next;
    const files = spans.flatMap((each) =>
      each.binding === span.binding && each.file
        ? [fileLane(each.binding, each.file)]
        : [],
    );
    if (span.isSelected) {
      next.delete(span.pick.key);
      if (span.pick.key === span.binding) {
        for (const key of files) next.delete(key);
        // Unpressing one file of a staged removal keeps that file alone.
        if (span.pick.removes && span.file)
          for (const each of spans)
            if (
              each.binding === span.binding &&
              each.file &&
              each.file !== span.file &&
              each.isSelected &&
              each.pick.removes
            )
              next.add(fileLane(each.binding, each.file));
      }
      return next;
    }
    next.add(span.pick.key);
    if (span.pick.key === span.binding) {
      if (span.pick.removes) for (const key of files) next.delete(key);
    } else if (
      !span.pick.removes &&
      bindings.some(
        (binding) => binding.key === span.binding && binding.sources.length,
      )
    )
      next.delete(span.binding);
    return next;
  };
  /** `current` with `writes` added over `years`, and the variables new to it. */
  const write = (
    current: ProjectData,
    writes: typeof adds,
    years: ProjectStudyWindow,
  ) => {
    if (!tables)
      throw new Error(
        "Table availability is not loaded. Reload the page and try again.",
      );
    // Each variable is added on top of the one before, with the years of
    // every column of its picked tables inside the window.
    let project = current;
    const picks: string[] = [];
    for (const subject of subjects) {
      const own = writes.filter(({ binding }) => binding.subject === subject);
      const adding = own.flatMap(({ binding, files }) =>
        taking(binding, files, years),
      );
      if (adding.length === 0) continue;
      const deliveries = own.flatMap(
        ({ binding, files }): [string, Deliveries][] => {
          const shared = sharedDays.get(binding.table);
          if (!shared && files.length)
            throw new Error(
              "The table's deliveries are not loaded. Reload the page and try again.",
            );
          return shared
            ? [
                [
                  binding.table,
                  { shared, files, fileOfName: fileOfName(binding.table) },
                ],
              ]
            : [];
        },
      );
      project = addColumns(
        project,
        subject.fqid,
        adding,
        years,
        tables,
        new Map(deliveries),
      );
      if (own.some(({ bound }) => !bound)) picks.push(subject.fqid);
    }
    return { project, picks };
  };
  /** What to ask the order about: each add a press can make, as it would write
   * it. A column the press takes nothing of is asked over the study years, so
   * one with no data there says so. */
  const probes = (current: ProjectData): Probe[] => {
    const studied = study && studyWindowInterval(study);
    const out = new Map<string, Probe>();
    for (const span of spans) {
      const binding = bindings.find((each) => each.key === span.binding);
      if (!binding || span.pick.removes) continue;
      const { subject, table } = binding;
      const pick = span.pick.key;
      const key = addKey(binding, pick);
      const bound = binding.sources.length > 0;
      // A table whose deliveries did not load says so, and takes no press.
      if (unreadable?.has(table)) continue;
      if (out.has(key) || (bound && !span.offers)) continue;
      const files = pick === binding.key ? [] : [span.file];
      // A column the chosen database lacks takes no press and says so already.
      const inChosen = binding.columns.some((column) =>
        offered(column).segments.some(
          (segment) => !files.length || files.includes(fileOf(segment)),
        ),
      );
      if (!inChosen) continue;
      // Else over the study years where it has data there, and a parallel file
      // without over all its years: a question that names no release is not
      // about that file where the files share days.
      const years = span.offers
        ? active
        : !study
          ? null
          : taking(binding, files, study).length > 0
            ? study
            : files.length
              ? { from: bounds.min, to: bounds.max }
              : null;
      let sources: ProjectCatalogSource[];
      if (years) {
        // A press writes among the table's sources only; the rest of the
        // project would be copied and checked for every add on every move.
        const here = {
          ...current,
          panels: undefined,
          sources: current.sources.filter(
            (source) => isCatalogSource(source) && source.table === table,
          ),
        };
        try {
          sources = write(
            here,
            [{ binding, bound, files }],
            years,
          ).project.sources.flatMap((source) => {
            if (!isCatalogSource(source)) return [];
            const own = catalogBindings(source).filter(
              (each) => each.variable === subject.fqid,
            );
            return own.length ? [{ ...source, bindings: own }] : [];
          });
        } catch {
          // The press says why it cannot write.
          continue;
        }
      } else {
        const timeless = tables?.find((each) => each.fqid === table)?.timeless;
        const asked = timeless
          ? "_default"
          : studied && coveragePeriod([studied]);
        if (!asked) continue;
        sources = [
          {
            name: table,
            table,
            period: asked,
            bindings: [{ variable: subject.fqid }],
          },
        ];
      }
      out.set(key, { key, pick, sources });
    }
    return [...out.values()];
  };
  /** The project with every staged variable and file removed. */
  const removed = (current: ProjectData) =>
    drops.reduce(
      (project, { binding, files }) =>
        removeFiles(
          project,
          binding.table,
          {
            shared: sharedDays.get(binding.table) ?? [],
            files,
            fileOfName: fileOfName(binding.table),
          },
          subjects.flatMap((subject) => subject.segments),
          fileOf,
        ),
      removeBindings(
        current,
        removes.map(({ subject, table }) => ({
          variable: subject.fqid,
          table,
        })),
      ),
    );
  /** Why a lane's columns cannot be added, by lane. */
  const reasons = new Map<string, string[]>();
  for (const span of spans) {
    const binding = bindings.find((each) => each.key === span.binding);
    if (!binding || span.pick.removes) continue;
    const issues = refused.get(addKey(binding, span.pick.key));
    if (!issues) continue;
    const files = span.pick.key === binding.key ? [] : [span.file];
    const studied = study && yearWindowLabel(study);
    const noData = !!study && taking(binding, files, study).length === 0;
    // With no data in the study years, what else holds outside them is moot.
    const none =
      noData &&
      issues.some(
        ({ code }) =>
          code === "source_outside_window" || code === "outside_availability",
      );
    const sentences = none
      ? [`No data in the study years (${studied}).`]
      : issues.map((issue) => {
          if (issue.code === "source_outside_window")
            return `The years to add are outside the study years (${studied}).`;
          return plainIssueText(
            pageMessage(issue, false),
            issueRefs(issue, null),
            new Map([
              ...names,
              ...issueNames(issue),
              ...subjects.map(({ fqid, name }) => [fqid, name] as const),
            ]),
          );
        });
    reasons.set(
      span.lane,
      unique([...(reasons.get(span.lane) ?? []), ...sentences]),
    );
  }
  /** The lines a member shows under its name, one for each it replaces. */
  const replaced = (subject: CoverageSubject) =>
    links
      .filter((link) => link.from === subject.fqid)
      .map((link) => {
        const older = subjects.find((each) => each.fqid === link.to);
        // One name for two members says which by its years.
        const shared =
          subjects.filter((each) => each.name === older?.name).length > 1;
        const years = shared && older ? segmentYears(older.segments) : "";
        const name = `${older?.name}${years ? ` (${years})` : ""}`;
        const year = link.at?.start?.slice(0, 4);
        const sentence = `Replaces ${name}${year ? ` from ${year}` : ""}.`;
        return { sentence, note: link.caveat };
      });
  const lanesOf = (subject: CoverageSubject, joined: boolean): LaneModel[] => {
    // A lane per table, titled by the table; a group member heads its tables
    // with its own row, which draws no spans (maintainer ruling, 2026-11-10,
    // #2395). A table's parallel files are lanes under it, each named.
    const columns = columnsOf.get(subject.fqid) ?? [];
    const own = [...new Set(columns.map((column) => column.table))].flatMap(
      (table): LaneModel[] => {
        const id = `${prefix(subject)}${table}`;
        const onTable = subject.segments.filter(
          (segment) => segment.table === table,
        );
        const line = databasesLine(onTable, databases, database);
        // The years beside a stacked row's name: that row's own.
        const yearsOf = (segments: readonly CatalogSegment[]) => {
          const held = inDatabase(segments, database);
          return segmentYears(held.length ? held : segments);
        };
        const unnamed = onTable.filter((segment) => !fileOf(segment));
        const files = filesOf(
          columns.filter((column) => column.table === table),
        ).map(
          (file): LaneModel => ({
            id: fileLane(id, file),
            name: file,
            years: yearsOf(
              onTable.filter((segment) => fileOf(segment) === file),
            ),
            wrap: true,
            row: "file",
            nested: !!subject.lane,
          }),
        );
        // The member's own lane draws the unnamed file.
        if (ownLane.has(id)) return files;
        const tableLane: LaneModel = {
          id,
          name: names.get(table) ?? "Table name unavailable",
          years: yearsOf(unnamed.length ? unnamed : onTable),
          // Which databases have the table's rows (#2344): the line wraps,
          // since a name cut off would hide a database.
          sub: line ? { text: line } : null,
          wrap: !!line,
          row: "table",
          nested: !!subject.lane,
        };
        return [tableLane, ...files];
      },
    );
    if (!subject.lane) return own;
    const member = {
      ...subject.lane,
      id: subject.fqid,
      joined,
      relations: replaced(subject),
    };
    const binding = bindings.find((each) => each.subject === subject);
    if (!binding || !ownLane.has(binding.key))
      return [{ ...member, row: "heading" }, ...own];
    const line = databasesLine(subject.segments, databases, database);
    return [{ ...member, note: line ?? undefined }, ...own];
  };
  const lanes = memberBlocks(subjects, links).flatMap((block) =>
    block.flatMap((subject, index) => lanesOf(subject, index > 0)),
  );
  return {
    live,
    study,
    active,
    seed,
    differs,
    available,
    axis,
    years,
    outside,
    delivered,
    lanes: lanes.map((lane) =>
      reasons.has(lane.id) ? { ...lane, below: true } : lane,
    ),
    reasons,
    probes,
    spans,
    toggle,
    empty: bindings.length === 0,
    /** The variables a press would add, and the deliveries it would add for
     * variables the project has. */
    adds: new Set(
      adds.flatMap(({ binding, bound }) =>
        bound ? [] : [binding.subject.fqid],
      ),
    ).size,
    addsDeliveries: deliveryCount(adds.filter(({ bound }) => bound)),
    addKeys: adds.flatMap(({ binding, files }) => [
      binding.key,
      ...files.map((file) => fileLane(binding.key, file)),
    ]),
    fileNote,
    /** A table of the staged change has deliveries still unread: no press. */
    held: [...adds, ...drops, ...removes.map((binding) => ({ binding }))].some(
      ({ binding }) =>
        !sharedDays.has(binding.table) &&
        (binding.sources.length > 0 ||
          binding.columns.some((column) => column.segments.some(fileOf))),
    ),
    removeKeys: [
      ...removes.map(({ key }) => key),
      ...drops.flatMap(({ binding, files }) =>
        files.map((file) => fileLane(binding.key, file)),
      ),
    ],
    removalNote,
    /** The deliveries a removal takes where every variable stays; 0 where a
     * variable goes. */
    removesDeliveries: removes.length ? 0 : deliveryCount(drops),
    keepStaged,
    added: (current: ProjectData) => write(current, adds, active),
    removed,
  };
}

const unique = (items: readonly string[]) => [...new Set(items)];

/** How many deliveries `changes` name, one that several variables share once. */
const deliveryCount = (
  changes: readonly {
    binding: { table: string };
    files: readonly string[];
  }[],
) =>
  unique(
    changes.flatMap(({ binding, files }) =>
      files.map((file) => fileLane(binding.table, file)),
    ),
  ).length;

/** `the delivery "Gifta"`: quoted, so a delivery's name does not read as a
 * category. */
const namedDeliveries = (files: readonly string[]) =>
  `the ${files.length === 1 ? "delivery" : "deliveries"} ${listNames(files.map((file) => `"${file}"`))}`;

/** "A", "A and B", "A, B and C". */
const listNames = (items: readonly string[]) =>
  new Intl.ListFormat("en-GB").format(items);

/** The `continues` relations between two of the page's variables, once each
 * (both ends' graphs carry one), the earliest first. */
function memberLinks(
  subjects: readonly CoverageSubject[],
  graphs: readonly Graph[],
): Graph["edges"] {
  const own = new Set(subjects.map((subject) => subject.fqid));
  const links = new Map(
    graphs.flatMap((graph) =>
      graph.edges.flatMap((edge) =>
        edge.kind === "continues" && own.has(edge.from) && own.has(edge.to)
          ? [[`${edge.from}|${edge.to}|${edge.at?.start ?? ""}`, edge] as const]
          : [],
      ),
    ),
  );
  return [...links.values()].sort((a, b) =>
    (a.at?.start ?? "").localeCompare(b.at?.start ?? ""),
  );
}

/** The page's variables with those `links` joins in one block, where the
 * block's first one stood: each below every member it replaces, and otherwise
 * the earlier first dated start first. API subjects (`from`) are the newer end. */
function memberBlocks(
  subjects: readonly CoverageSubject[],
  links: Graph["edges"],
): CoverageSubject[][] {
  const first = (subject: CoverageSubject) =>
    subject.segments
      .map((segment) => segment.period.start ?? "9999")
      .sort()[0] ?? "9999";
  const replaces = (a: CoverageSubject, b: CoverageSubject) =>
    links.some((link) => link.from === a.fqid && link.to === b.fqid);
  const placed = new Set<CoverageSubject>();
  return subjects.flatMap((subject) => {
    if (placed.has(subject)) return [];
    const block = new Set([subject]);
    // A set grows while it is walked, so a chain or a split is gathered whole.
    for (const member of block)
      for (const other of subjects)
        if (replaces(member, other) || replaces(other, member))
          block.add(other);
    const waiting = subjects
      .filter((each) => block.has(each))
      .toSorted((a, b) => first(a).localeCompare(first(b)));
    const ordered: CoverageSubject[] = [];
    while (waiting.length > 0) {
      // The earliest that replaces nothing still waiting; the first in a cycle.
      const at = waiting.findIndex(
        (each) => !waiting.some((other) => replaces(each, other)),
      );
      ordered.push(...waiting.splice(Math.max(at, 0), 1));
    }
    for (const each of ordered) placed.add(each);
    return [ordered];
  });
}
