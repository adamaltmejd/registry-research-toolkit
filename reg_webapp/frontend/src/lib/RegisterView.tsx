import type { JSX } from "@solidjs/web";
import {
  createEffect,
  createMemo,
  createSignal,
  For,
  onSettled,
  Show,
  untrack,
} from "solid-js";
import type { CatalogPeriod, Context, Coverage, RegisterShow } from "./api";
import styles from "./CatalogNodeView.module.css";
import { catalogHref, svCollator } from "./catalog";
import {
  coverageRead,
  registerSubjectNames,
  retryCoverageRead,
} from "./catalog_names";
import { deliveredPeriods } from "./catalog_period";
import { type BrowseRow, foldRows, matchRows } from "./column_items";
import { type Space, stewardDatabases } from "./databases";
import { FilterInput } from "./FilterInput";
import { Highlight, Matched } from "./Highlight";
import { dataAxis } from "./period";
import { boundVariables } from "./project_data";
import { RelatedDocumentsPanel } from "./RelatedDocumentsPanel";
import {
  createCatalogRead,
  createProject,
  createRegisterLens,
} from "./reactive";
import { lensKeyId, lensTables, publishRegisterLens } from "./register_lens";
import { router } from "./router";
import { SeriesBreaks } from "./SeriesBreaks";
import { type PlacedBreak, placeBreaks } from "./series_breaks";
import {
  datedYearRuns,
  periodBar,
  variablePeriods,
  yearSpan,
} from "./study_window";
import { Button } from "./ui/Button";
import { Definitions } from "./ui/Definitions";
import { EmptyState } from "./ui/EmptyState";
import { EntityPill } from "./ui/EntityPill";
import { FilterChip } from "./ui/FilterChip";
import { Panel } from "./ui/Panel";
import { Skeleton } from "./ui/Skeleton";
import { StatusRow } from "./ui/StatusRow";
import { VariableRow, VariableRowList } from "./ui/VariableRow";
import { boundsSpan } from "./window_bounds";

type Table = RegisterShow["tables"][number];
type Variable = RegisterShow["variables"][number];

/** A table row of the register page: the table's years in all its databases,
 * and each database's on a steward with several. */
interface TableRow {
  table: Table;
  spans: CatalogPeriod[];
  databases: { space: Space; spans: CatalogPeriod[] }[];
}

/** The rows of the tables a variable is delivered in, by name, from the
 * register's `coverage`; their databases in the steward's order. */
function tableRows(
  tables: readonly Table[],
  coverage: Coverage,
  databases: readonly Space[] | null,
): TableRow[] {
  return [...tables]
    .sort((a, b) => svCollator.compare(a.name, b.name))
    .map((table) => {
      const held = coverage.tables.filter((t) => t.fqid === table.fqid);
      return {
        table,
        spans: deliveredPeriods(held),
        databases: (databases ?? []).flatMap((space) => {
          const spans = deliveredPeriods(
            held.filter((t) => t.space === space.id),
          );
          return spans.length > 0 ? [{ space, spans }] : [];
        }),
      };
    });
}

/** A register's page. A table's address renders it too, with that table's
 * filter on (`focus`): a table has no page of its own (maintainer, #2316). */
export function RegisterView(props: {
  /** Fixed for the page's life, as `focus` is. */
  node: RegisterShow;
  /** The table whose address this is, or null. */
  focus: string | null;
  context: Context | null;
}) {
  const project = createProject();
  const bound = createMemo(() => new Set(boundVariables(project().draft)));
  const study = createMemo(() => project().draft?.window ?? null);
  const bounds = createMemo(() => boundsSpan(props.context));
  const axis = createMemo(() =>
    dataAxis(
      datedYearRuns(props.node.tables, bounds()).flatMap((run) => [
        run.from,
        run.to,
      ]),
      study(),
      bounds(),
    ),
  );
  const studyBlock = () => yearSpan(study());
  // The table filter (the archived variant lens, maintainer 2026-11-03; table
  // timelines, #2110, maintainer 2026-11-11): OR within the selection, a lens
  // on the lists only. A row per table that delivers a variable, so no filter
  // narrows the list to nothing, and under it a row per database on a steward
  // with several. It is offered when there are two things to filter by.
  const filterTables = createMemo(() => {
    const delivering = new Set(props.node.variables.flatMap((v) => v.tables));
    return props.node.tables.filter((table) => delivering.has(table.fqid));
  });
  const coverage = createCatalogRead(() => coverageRead(props.node.fqid));
  let tableRegion!: HTMLDivElement;
  const tableList = createMemo(() => {
    const { value } = coverage();
    return (
      value && tableRows(filterTables(), value, stewardDatabases(props.context))
    );
  });
  /** What each table delivers, for the variables' bars. */
  const delivered = createMemo(() => {
    const { value } = coverage();
    return (
      value &&
      new Map(
        [...Map.groupBy(value.tables, (table) => table.fqid)].map(
          ([fqid, rows]) => [fqid, deliveredPeriods(rows)],
        ),
      )
    );
  });
  const filterable = () =>
    filterTables().length > 1 ||
    (tableList()?.some((row) => row.databases.length > 1) ?? false);
  const [selected, setSelected] = createSignal<ReadonlySet<string>>(
    untrack(() => {
      const all = filterTables().map(({ fqid }) => fqid);
      return new Set(
        all.length > 1 ? all.filter((fqid) => fqid === props.focus) : [],
      );
    }),
  );
  // The browse column narrows with the page (#2110, maintainer 2026-11-11).
  createEffect(
    () => [props.node.fqid, selected()] as const,
    ([fqid, keys]) => {
      publishRegisterLens(fqid, keys);
      return () => publishRegisterLens(null);
    },
  );
  const lens = createRegisterLens(() => props.node, selected);
  const chosen = createMemo(() => {
    const at = lens();
    return at.state === "on" ? at.variables : props.node.variables;
  });
  // The variable filter (#2403): the variables column's box, on the list the
  // table filter leaves. A group is one row (#2555), over the variables of it
  // that the table filter leaves.
  const [needle, setNeedle] = createSignal("");
  const every = createMemo(() =>
    foldRows(props.node.variables, props.node.sets),
  );
  const rows = createMemo(() =>
    lens().state === "on" ? foldRows(chosen(), props.node.sets) : every(),
  );
  const shown = createMemo(() => matchRows(rows(), needle()));
  // The first rows are painted before the rest are built: building them all
  // holds the page back (ULF lists over 1,100). Reached by Back or Forward, the
  // page draws them all at once: the reader may have scrolled below the first.
  const [whole, setWhole] = createSignal(router.popped);
  onSettled(() => {
    let timer = 0;
    // A frame's callback runs before its paint, a timer it sets after.
    const frame = requestAnimationFrame(() => {
      timer = window.setTimeout(() => setWhole(true));
    });
    return () => {
      cancelAnimationFrame(frame);
      clearTimeout(timer);
    };
  });
  const byFqid = createMemo(
    () => new Map(props.node.variables.map((v) => [v.fqid, v])),
  );
  /** A row's variables: a group's, or its own. */
  const variablesOf = (row: BrowseRow<Variable>): readonly Variable[] =>
    row.members ?? [byFqid().get(row.fqid) as Variable];
  // The register's own breaks, then its tables' (and their releases'): the
  // selected tables' with a filter on, else every table's.
  const breaks = createMemo((): PlacedBreak[] => {
    const lensed = new Set(
      lensTables(props.node, selected()).map((table) => table.fqid),
    );
    return [
      ...placeBreaks(null, props.node.series_breaks),
      ...props.node.tables
        .filter((table) => selected().size === 0 || lensed.has(table.fqid))
        .flatMap((table) =>
          placeBreaks(table.implicit ? null : table.name, table.series_breaks),
        ),
    ];
  });
  /** A bar draws what the variables' tables deliver, and with a filter on only
   * the selected tables' and databases' years (#2110, maintainer 2026-11-11).
   * A group's draws its variables'. */
  const rowBar = (row: BrowseRow<Variable>) => {
    const at = lens();
    return periodBar(
      variablesOf(row).flatMap((variable) =>
        at.state === "on"
          ? (at.years.get(variable.fqid) ?? [])
          : variablePeriods(variable, props.node.tables, delivered()),
      ),
      bounds(),
    );
  };
  const failedTables = () => {
    const at = lens();
    return at.state === "failed"
      ? at.tables
          .map(
            (fqid) =>
              props.node.tables.find((table) => table.fqid === fqid)?.name ??
              fqid,
          )
          .join(", ")
      : null;
  };
  /** A pill that filters by its table, or by one database of it. */
  const Chip = (own: {
    table: string;
    database: string | null;
    children: JSX.Element;
  }) => {
    const key = () => lensKeyId({ table: own.table, database: own.database });
    return (
      <FilterChip
        selected={selected().has(key())}
        onToggle={() =>
          setSelected((before) => {
            const next = new Set(before);
            if (!next.delete(key())) next.add(key());
            return next;
          })
        }
      >
        {own.children}
      </FilterChip>
    );
  };
  return (
    <article class={styles.page}>
      <Definitions
        kind="register"
        title={props.node.name}
        titleLang="sv"
        description={props.node.description}
      />
      <SeriesBreaks breaks={breaks()} />
      {/* The lists head themselves on their axis rows (#2316); only the empty
          state needs the panel's title. */}
      <Panel
        title={props.node.variables.length === 0 ? "Variables" : undefined}
        flush={props.node.variables.length > 0}
      >
        <Show
          when={props.node.variables.length > 0}
          fallback={<EmptyState title="This register lists no variables." />}
        >
          <div class={styles.listFilter}>
            <FilterInput
              value={needle()}
              onChange={setNeedle}
              total={rows().length}
              shown={shown().length}
              label="Filter this register's variables"
              placeholder="Filter variables…"
            />
          </div>
          {/* The box first, then the tables' timelines, then the variables
              (#2110, maintainer 2026-11-11, arrangement Y). The wrapper takes
              the focus after Retry. */}
          <div ref={tableRegion} tabindex={-1} class={styles.tableRegion}>
            <Show
              when={!coverage().loading}
              fallback={
                <Show when={filterTables().length > 1}>
                  <div class={styles.tableRowsLoading} aria-busy="true">
                    <Skeleton count={filterTables().length} />
                  </div>
                </Show>
              }
            >
              <Show
                when={tableList()}
                fallback={
                  <StatusRow
                    tone="error"
                    live="alert"
                    action={
                      <Button
                        variant="ghost"
                        onPress={() => {
                          retryCoverageRead(props.node.fqid);
                          tableRegion.focus();
                        }}
                      >
                        Retry
                      </Button>
                    }
                  >
                    The tables' years did not load.
                  </StatusRow>
                }
              >
                {(tables) => (
                  <Show when={filterable()}>
                    <VariableRowList
                      label="Tables"
                      note={<span class={styles.note}>Click to filter</span>}
                      axis={axis()}
                    >
                      <For each={tables()} keyed={(row) => row.table.fqid}>
                        {(row) => {
                          const pill = () => (
                            <EntityPill
                              entity="table"
                              name={row().table.name}
                            />
                          );
                          return (
                            <>
                              <VariableRow
                                name={
                                  <span class={styles.tableRowName}>
                                    {/* With one table, only its databases filter. */}
                                    <Show
                                      when={filterTables().length > 1}
                                      fallback={pill()}
                                    >
                                      <Chip
                                        table={row().table.fqid}
                                        database={null}
                                      >
                                        {pill()}
                                      </Chip>
                                    </Show>
                                    <Show when={row().databases.length === 1}>
                                      <EntityPill
                                        entity="database"
                                        name={row().databases[0].space.name}
                                      />
                                    </Show>
                                  </span>
                                }
                                {...periodBar(row().spans, bounds())}
                                axis={axis()}
                                window={studyBlock()}
                              />
                              <Show when={row().databases.length > 1}>
                                <For
                                  each={row().databases}
                                  keyed={({ space }) => space.id}
                                >
                                  {(held) => (
                                    <VariableRow
                                      indent
                                      name={
                                        <span class={styles.tableRowName}>
                                          <Chip
                                            table={row().table.fqid}
                                            database={held().space.id}
                                          >
                                            <EntityPill
                                              entity="database"
                                              name={
                                                <>
                                                  {held().space.name}
                                                  <span class="visually-hidden">
                                                    {` in ${row().table.name}`}
                                                  </span>
                                                </>
                                              }
                                            />
                                          </Chip>
                                        </span>
                                      }
                                      {...periodBar(held().spans, bounds())}
                                      axis={axis()}
                                      window={studyBlock()}
                                    />
                                  )}
                                </For>
                              </Show>
                            </>
                          );
                        }}
                      </For>
                    </VariableRowList>
                  </Show>
                )}
              </Show>
            </Show>
          </div>
          {/* The list stays mounted through loading, a failed read and an
              empty filter, so its count's live region is never inserted
              with its first text (which is not announced). */}
          <VariableRowList
            label="Variables"
            restoreScroll
            note={
              <span class={styles.note} aria-live="polite">
                {lens().state === "on"
                  ? `${rows().length} of ${every().length} variables shown`
                  : ""}
              </span>
            }
            axis={axis()}
          >
            <Show
              when={lens().state !== "loading" && lens().state !== "failed"}
            >
              <For
                each={whole() ? shown() : shown().slice(0, 100)}
                keyed={(row) => row.fqid}
              >
                {(row) => (
                  <VariableRow
                    name={<Highlight text={row().name} needle={needle()} />}
                    matched={
                      row().matched === undefined ? undefined : (
                        <Matched name={row().matched ?? ""} needle={needle()} />
                      )
                    }
                    href={catalogHref(row().fqid)}
                    inProject={variablesOf(row()).some((variable) =>
                      bound().has(variable.fqid),
                    )}
                    {...rowBar(row())}
                    axis={axis()}
                    window={studyBlock()}
                  />
                )}
              </For>
            </Show>
          </VariableRowList>
          <Show
            when={lens().state !== "loading"}
            fallback={
              <div class={styles.tableRowsLoading} aria-busy="true">
                <Skeleton count={3} />
              </div>
            }
          >
            <Show
              when={failedTables()}
              fallback={
                // Empty only through the box: every table row delivers a
                // variable.
                <Show when={shown().length === 0}>
                  <EmptyState
                    title={`No variables match “${needle().trim()}”.`}
                    description="Clear the filter to list them all."
                  />
                </Show>
              }
            >
              {(tables) => (
                <StatusRow tone="error">
                  {`The years of ${tables()} did not load. Reload the page to try again.`}
                </StatusRow>
              )}
            </Show>
          </Show>
        </Show>
      </Panel>
      <RelatedDocumentsPanel
        fqid={props.node.fqid}
        names={registerSubjectNames(props.node)}
        filterable
      />
    </article>
  );
}
