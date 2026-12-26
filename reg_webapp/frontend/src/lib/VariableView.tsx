import { createMemo, createSignal, For, Show } from "solid-js";
import { type FileOf, fileOfReleases, variableColumns } from "./add_columns";
import {
  type CatalogSegment,
  type Context,
  getSegments,
  type OrderCheck,
  type SetShow,
  type VariableShow,
} from "./api";
import styles from "./CatalogNodeView.module.css";
import { catalogHref } from "./catalog";
import {
  catalogRootChildren,
  classFamiliesRead,
  coverageRead,
  loadRegister,
  registerSubjectNames,
  retryCoverageRead,
  retryTableShowRead,
  tableShowRead,
} from "./catalog_names";
import type { CoverageSubject } from "./coverage_model";
import { groupLanes } from "./group_lanes";
import { Paragraphs } from "./Paragraphs";
import { QualityNotes } from "./QualityNotes";
import { RelatedDocumentsPanel } from "./RelatedDocumentsPanel";
import { createCatalogRead, createResource, distinct } from "./reactive";
import { SeriesBreaks } from "./SeriesBreaks";
import { laneBreaks, type PlacedBreak, placeBreaks } from "./series_breaks";
import { Definitions } from "./ui/Definitions";
import { EntityPill } from "./ui/EntityPill";
import { Panel } from "./ui/Panel";
import { ValuesPanel } from "./ValuesPanel";
import { createSuccession, VariableCoverage } from "./VariableCoverage";
import variableStyles from "./VariableView.module.css";
import {
  type ClassFamilies,
  FactYears,
  groupFact,
  segmentFacts,
  someSensitive,
  TypePills,
} from "./variable_facts";

/** The curated description, else the provider's wording: once when every
 * stated period agrees, otherwise each wording with the years it is used, and
 * the tables and parallel files that use it. */
function Description(props: {
  description: string | null | undefined;
  /** The rows whose wording stands in for a missing description. */
  segments: readonly CatalogSegment[];
  fileOf: FileOf;
}) {
  const wordings = createMemo(() =>
    groupFact(props.segments, (row) =>
      row.wording ? { key: row.wording, value: row.wording } : null,
    ),
  );
  return (
    <Show when={props.description || wordings().groups.length > 0}>
      <Panel title="Description">
        <Show
          when={!props.description}
          fallback={<p class={styles.prose}>{props.description}</p>}
        >
          <Show
            when={wordings().groups.length > 1 || wordings().unstated}
            fallback={<Paragraphs text={wordings().groups[0][0]} />}
          >
            <For each={wordings().groups}>
              {([text, group]) => (
                <div class={variableStyles.wording}>
                  <p>
                    <FactYears
                      segments={group.segments}
                      within={{ rows: props.segments, fileOf: props.fileOf }}
                    />
                  </p>
                  <Paragraphs text={text} />
                </div>
              )}
            </For>
          </Show>
        </Show>
      </Panel>
    </Show>
  );
}

/** Each classification version the catalog lists, to its family. */
function createClassFamilies() {
  const families = createCatalogRead(classFamiliesRead);
  return createMemo(
    (): ClassFamilies =>
      new Map(
        (families().value ?? []).flatMap((family) =>
          family.versions.map((version) => [
            version.fqid,
            { fqid: family.fqid, name: family.name },
          ]),
        ),
      ),
  );
}

/** The one page of a variable and of a group (DESIGN.md → Detail pane, #2319):
 * the kind and Type pills, the `h1`, the facts of every column, the
 * description, the coverage drawing with the add flow, the values and the
 * documents. Only the kind pill and the address tell the two apart. */
function VariablePage(props: {
  node: VariableShow | SetShow;
  /** The rows whose wording stands in for a missing description. */
  wording?: readonly CatalogSegment[];
  facets?: readonly { label: string; value: string }[];
  subjects: readonly CoverageSubject[];
  /** Every column's per-period rows: the facts read them. */
  segments: readonly CatalogSegment[] | null;
  loading?: boolean;
  /** What did not load besides the register's tables. */
  failed?: string | null;
  /** One counter retries every read the drawing needs. */
  attempt: number;
  onRetry: () => void;
  focus?: string | null;
  context: Context | null;
  validation: OrderCheck | null;
  breaks: readonly PlacedBreak[];
  notes: NonNullable<VariableShow["quality_notes"]>;
}) {
  const group = () => (props.node.kind === "set" ? props.node.fqid : null);
  const register = createResource(
    () => `${props.node.register}:${props.attempt}`,
    (signal) => loadRegister(props.node.register, signal),
  );
  const fqids = createMemo(() => props.subjects.map((subject) => subject.fqid));
  const succession = createSuccession(fqids, () => props.node.register, group);
  const coverage = createCatalogRead(() => coverageRead(props.node.register));
  const coverageFailed = () => !coverage().loading && !coverage().value;
  const families = createClassFamilies();
  const providers = createCatalogRead(catalogRootChildren);
  const provider = () => {
    const fqid = props.node.register.split("/")[0];
    return providers().value?.find((own) => own.fqid === fqid)?.name;
  };
  const names = createMemo(
    () =>
      new Map([
        ...registerSubjectNames(register().data),
        ...succession().names,
      ]),
  );
  const rows = () => props.segments ?? [];
  // Where a table's releases share days, its parallel files are told apart by
  // the releases in its `show`. An implicit table's address is its register's,
  // which names none.
  const sharedTables = (segments: readonly CatalogSegment[]) =>
    distinct(
      segments.flatMap((row) =>
        row.release && row.table.split("/").length === 3 ? [row.table] : [],
      ),
    );
  const ownShared = createMemo(() => sharedTables(rows()));
  // A succession neighbour's tables: theirs never holds back the page's own.
  const neighbourShared = createMemo(() =>
    sharedTables(
      [...succession().columns.values()].flatMap((columns) =>
        columns.flatMap((column) => column.segments),
      ),
    ).filter((table) => !ownShared().includes(table)),
  );
  const deliveries = createCatalogRead(() =>
    Object.fromEntries(
      [...ownShared(), ...neighbourShared()].map((table) => [
        table,
        tableShowRead(table),
      ]),
    ),
  );
  const fileOf = createMemo(() =>
    fileOfReleases(
      Object.values(deliveries()).flatMap((read) =>
        read.value ? [read.value] : [],
      ),
    ),
  );
  const filesLoading = (tables: readonly string[]) =>
    tables.some((table) => deliveries()[table]?.loading);
  const filesFailed = (tables: readonly string[]) =>
    tables.some((table) => {
      const read = deliveries()[table];
      return read && !read.loading && !read.value;
    });
  const drawnSuccession = createMemo(() => ({
    ...succession(),
    loading: succession().loading || filesLoading(neighbourShared()),
    error:
      succession().error ??
      (filesFailed(neighbourShared())
        ? "Neighbour file names did not load."
        : null),
  }));
  /** The one table every member of a group is in: the head names it (#2561). */
  const oneTable = () => {
    const tables = distinct(rows().map((row) => row.table));
    return group() && tables.length === 1 && !register().loading
      ? tables[0]
      : null;
  };
  // Its own memo: the reads the other facts wait on would rebuild it and shut
  // its list under the reader.
  const sensitive = createMemo(() => someSensitive(props.subjects));
  const definitions = createMemo(() => [
    ...(oneTable()
      ? [
          {
            term: "Table",
            value: (
              <EntityPill
                entity="table"
                name={names().get(oneTable() ?? "") ?? "Table name unavailable"}
                href={catalogHref(oneTable() ?? "")}
              />
            ),
          },
        ]
      : []),
    ...segmentFacts(rows(), families(), sensitive()),
    ...(props.node.tags?.length
      ? [
          {
            term: "Topics",
            value: props.node.tags.map((tag) => tag.name).join(", "),
          },
        ]
      : []),
  ]);
  return (
    <article class={styles.page}>
      <Definitions
        kind={props.node.kind === "set" ? "group" : "variable"}
        pills={<TypePills segments={rows()} />}
        title={props.node.name}
        facets={props.facets}
        definitions={definitions()}
      />
      <Description
        description={props.node.description}
        segments={props.wording ?? []}
        fileOf={fileOf()}
      />
      <SeriesBreaks breaks={props.breaks} />
      <QualityNotes
        notes={props.notes}
        provider={provider()}
        // While its rows load, a variable may be one column: no pill to take back.
        oneColumn={
          !group() &&
          (!!props.loading ||
            distinct(variableColumns(rows()).map((c) => c.table + c.spelling))
              .length === 1)
        }
        tables={register().data?.tables ?? null}
      />
      <VariableCoverage
        subjects={props.subjects}
        label={group() ? "Group members" : "Variable columns"}
        group={group() !== null}
        succession={drawnSuccession()}
        names={names()}
        context={props.context}
        tables={register().data?.tables ?? null}
        coverage={coverage().value?.tables ?? []}
        validation={props.validation}
        fileOf={fileOf()}
        focus={props.focus}
        breaks={laneBreaks(props.breaks)}
        loading={
          register().loading ||
          coverage().loading ||
          !!props.loading ||
          filesLoading(ownShared())
        }
        failed={
          register().error || coverageFailed()
            ? "Could not load the register's tables."
            : (props.failed ??
              (filesFailed(ownShared())
                ? "Could not load which file each column is in."
                : null))
        }
        onRetry={() => {
          retryCoverageRead(props.node.register);
          for (const table of ownShared()) retryTableShowRead(table);
          props.onRetry();
        }}
      >
        <Show when={props.segments}>
          <ValuesPanel
            columns={props.subjects}
            names={names()}
            fileOf={fileOf()}
          />
        </Show>
        <RelatedDocumentsPanel
          fqid={props.node.fqid}
          members={group() ? fqids() : undefined}
          names={names()}
        />
      </VariableCoverage>
    </article>
  );
}

/** An ungrouped variable's page; a grouped one is shown on its group's page
 * (GroupView). */
export function VariableView(props: {
  node: VariableShow;
  context: Context | null;
  validation: OrderCheck | null;
}) {
  const [attempt, setAttempt] = createSignal(0);
  const segments = createResource(
    () => `${props.node.fqid}:${attempt()}`,
    (signal) => getSegments(props.node.fqid, { signal }),
  );
  const rows = () => segments().data ?? [];
  const subjects = createMemo((): CoverageSubject[] => [
    { fqid: props.node.fqid, name: props.node.name, segments: rows() },
  ]);
  return (
    <VariablePage
      node={props.node}
      wording={rows()}
      subjects={subjects()}
      segments={segments().data}
      loading={segments().loading}
      failed={segments().error ? "Could not load this variable's years." : null}
      attempt={attempt()}
      onRetry={() => setAttempt((n) => n + 1)}
      context={props.context}
      validation={props.validation}
      breaks={placeBreaks(null, props.node.series_breaks)}
      notes={props.node.quality_notes ?? []}
    />
  );
}

/** A group's page: every member a lane of the one drawing, titled by its
 * varying facets, with its description where it differs from the group's. A
 * grouped variable's address opens it with that member's lane in focus. */
export function GroupView(props: {
  node: SetShow;
  /** The member whose address opened the page. */
  focus: string | null;
  context: Context | null;
  validation: OrderCheck | null;
}) {
  const [attempt, setAttempt] = createSignal(0);
  const group = createMemo(() => groupLanes(props.node));
  const subjects = createMemo((): CoverageSubject[] =>
    group().lanes.map(({ member, title, sub }) => ({
      fqid: member.fqid,
      name: member.name,
      segments: member.segments,
      lane: {
        name: title,
        sub,
        // A member's name and line wrap whether or not it has a description.
        wrap: true,
        // One that only repeats the name is not shown twice.
        description:
          member.description && member.description.trim() !== member.name
            ? member.description
            : undefined,
      },
    })),
  );
  const segments = createMemo(() =>
    props.node.members.flatMap((member) => member.segments),
  );
  const breaks = createMemo(() =>
    group().lanes.flatMap(({ member, title }) =>
      placeBreaks(title, member.series_breaks),
    ),
  );
  return (
    <VariablePage
      node={props.node}
      facets={group().axes.flatMap((axis) =>
        !axis.varying && axis.value
          ? [{ label: axis.label, value: axis.value }]
          : [],
      )}
      subjects={subjects()}
      segments={segments()}
      attempt={attempt()}
      onRetry={() => setAttempt((n) => n + 1)}
      focus={props.focus}
      context={props.context}
      validation={props.validation}
      breaks={breaks()}
      notes={group().lanes.flatMap(({ member }) => member.quality_notes ?? [])}
    />
  );
}
