import { createMemo, createSignal, createUniqueId, For, Show } from "solid-js";
import {
  type CatalogSegment,
  type Context,
  errMessage,
  materializeOrder,
  stewardConfig,
  triggerDownload,
} from "./api";
import { count, registerOf } from "./catalog";
import {
  registerRead,
  retrySharedDaysRead,
  sharedDaysReads,
  tableSegmentsReads,
} from "./catalog_names";
import { DeliverySummary } from "./DeliverySummary";
import { stewardDatabases } from "./databases";
import { IssueLink, LocatedIssue, QualityNoteGroup } from "./Finding";
import { focusAfterRemoval } from "./focus_after_removal";
import { ManualSourceCard } from "./ManualSource";
import styles from "./ProjectEditor.module.css";
import { dataAxis, sourcePeriodYearWindows } from "./period";
import {
  DATABASE_CODES,
  type ProjectCheck,
  projectVerdict,
  VERDICT_WORDS,
  type Verdict,
} from "./project_check";
import {
  catalogBindings,
  isCatalogSource,
  type ProjectCatalogSource,
  type ProjectData,
  type ProjectManualSource,
} from "./project_data";
import {
  openProjectFile,
  type ProjectSnapshot,
  projectStore,
  startProject,
} from "./project_store";
import {
  createCatalogNames,
  createCatalogRead,
  createProject,
  createReloadReset,
  distinct,
} from "./reactive";
import { SourceCard } from "./SourceCard";
import { tableYears } from "./study_window";
import { Button } from "./ui/Button";
import { ConfirmDialog } from "./ui/ConfirmDialog";
import { EmptyState } from "./ui/EmptyState";
import { FileButton } from "./ui/FileButton";
import { Select } from "./ui/Select";
import { StatusRow } from "./ui/StatusRow";
import { findingRows, issueId, type ValidationIssue } from "./validation";
import { boundsSpan } from "./window_bounds";

export function ProjectEditor(props: {
  context: Context | null;
  validation: ProjectCheck;
}) {
  const project = createProject();
  const [discarding, setDiscarding] = createSignal(false);
  // Asked about the project as it was, not as another tab has made it since.
  createReloadReset(() => setDiscarding(false));
  const nameId = createUniqueId();
  const raw = () => project().raw;
  const draft = () => project().draft;
  // While a check is in flight the page keeps the previous one, marked busy.
  const busy = () =>
    props.validation.loading && props.validation.previous !== null;
  const shown = createMemo(
    (): ProjectCheck =>
      busy()
        ? {
            ...props.validation,
            data: props.validation.previous,
            error: null,
            loading: false,
          }
        : props.validation,
  );
  const config = () => stewardConfig(props.context);
  // A steward with several databases, each with its own person key: an order
  // draws from one, so the project names it (`linkage.database`). With one
  // database there is nothing to choose and nothing is shown.
  const databases = createMemo(() => stewardDatabases(props.context));
  const database = () => draft()?.linkage?.database ?? null;
  // The client gate, from `/api/context` with no round trip: the server's
  // check may stop before it reaches the database. An id the steward does
  // not have counts as no choice (the server names it `database_unknown`).
  const needsDatabase = () =>
    draft() !== null &&
    databases() !== null &&
    !databases()?.some((space) => space.id === database());
  // A new project has no name, and both files need one: project_data.json
  // names the project, and the order file is named after it.
  const needsName = () => draft()?.name.trim() === "";
  const verdict = () =>
    projectVerdict(project(), shown(), databases() !== null);
  const deliverable = () => {
    const order = shown().data?.order;
    return order && (verdict() === "ready" || verdict() === "warnings")
      ? order
      : null;
  };
  return (
    <article class={styles.editor}>
      <h1 class={styles.title}>Project</h1>
      <Show when={project().storageError}>
        <StatusRow tone="error" live="alert">
          {project().storageError}
        </StatusRow>
      </Show>
      <Show when={project().openError}>
        <StatusRow tone="error" live="alert">
          {project().openError}
        </StatusRow>
      </Show>
      <Show
        when={raw() !== null}
        fallback={
          <EmptyState
            title="No project yet"
            description="Create one, or open a project_data.json."
            action={
              <div class={styles.toolbar}>
                <Button
                  inert={!props.context}
                  onPress={() => {
                    if (props.context) startProject(props.context);
                  }}
                >
                  Create a project
                </Button>
                {/* Only here: to open another, the reader discards this one first. */}
                <FileButton
                  onFile={(file) => void openProjectFile(file, props.context)}
                >
                  Open project_data.json…
                </FileButton>
              </div>
            }
          />
        }
      >
        <Show when={draft()}>
          {(current) => (
            <>
              <div class={styles.field}>
                <label class="micro-label" for={nameId}>
                  Project name
                </label>
                <input
                  id={nameId}
                  type="text"
                  required
                  value={current().name}
                  onInput={(event) =>
                    projectStore.updateField({
                      name: event.currentTarget.value,
                    })
                  }
                />
              </div>
              <div class={styles.fields}>
                <Show when={databases()}>
                  {(options) => (
                    <div class={styles.field}>
                      <Select
                        label="Database"
                        placeholder="Choose a database"
                        value={needsDatabase() ? null : database()}
                        options={options()}
                        onChange={(id) =>
                          projectStore.updateField({
                            linkage: { database: id },
                          })
                        }
                      />
                    </div>
                  )}
                </Show>
                {/* The format of the delivered files, and of the mock data. */}
                <div class={styles.field}>
                  <Select
                    label="Data format"
                    value={current().extract_format}
                    options={EXTRACT_FORMATS}
                    onChange={(format) =>
                      projectStore.updateField({
                        extract_format: format as ProjectData["extract_format"],
                      })
                    }
                  />
                </div>
              </div>
            </>
          )}
        </Show>
        <div class={styles.toolbar}>
          <Button
            inert={needsName() || needsDatabase()}
            aria-describedby={
              [needsName() && NAME_REASON, needsDatabase() && DATABASE_REASON]
                .filter(Boolean)
                .join(" ") || undefined
            }
            onPress={() => projectStore.download()}
          >
            Download project_data.json
          </Button>
          <Button variant="ghost" onPress={() => setDiscarding(true)}>
            Discard
          </Button>
        </div>
        <Show when={config()?.presentation.order_instructions}>
          {(instructions) => (
            <p class={styles.instructions}>{instructions()}</p>
          )}
        </Show>
        <Check
          project={project()}
          validation={shown()}
          busy={busy()}
          databaseShown={draft() !== null && databases() !== null}
          needsDatabase={needsDatabase()}
          needsName={needsName()}
        />
        <Show when={draft()}>
          {(current) => (
            <Sources
              context={props.context}
              draft={current()}
              issues={shown().data?.issues ?? []}
              schoolTables={shown().data?.order?.school_year_tables ?? []}
              raw={raw()}
            />
          )}
        </Show>
        <Show when={deliverable()}>
          {(order) => <DeliverySummary order={order()} busy={busy()} />}
        </Show>
        <Show when={config()?.extract_runner ? draft() : null}>
          {(current) => (
            <OrderFile
              draft={current()}
              raw={raw()}
              waiting={
                needsName()
                  ? "Name the project first."
                  : needsDatabase()
                    ? ORDER_REASONS.database
                    : ORDER_REASONS[verdict()]
              }
            />
          )}
        </Show>
      </Show>
      <ConfirmDialog
        open={discarding()}
        onOpenChange={setDiscarding}
        title="Discard the working project?"
        actions={
          <>
            <Button onPress={() => setDiscarding(false)}>Cancel</Button>
            <Button
              variant="danger"
              onPress={() => {
                projectStore.discard();
                setDiscarding(false);
              }}
            >
              Discard project
            </Button>
          </>
        }
      >
        {`${needsName() ? "Name the project and download" : "Download"} project_data.json first if you want to keep the current project. Discarding it removes the browser's saved working copy.`}
      </ConfirmDialog>
    </article>
  );
}

/** The row that says the project needs a name, which the downloads point at. */
const NAME_REASON = "project-name-reason";
/** The row that says why Download refuses, which the button points at. */
const DATABASE_REASON = "project-database-reason";
/** Why "Generate order" is inert, beside it. */
const ORDER_REASON = "project-order-reason";
/** Why "Generate order" waits, by the verdict; `null` where it can be pressed.
 * A project that needs a name or a database says that first. */
const ORDER_REASONS: Record<Verdict, string | null> = {
  ready: null,
  warnings: null,
  empty: "Add a table first.",
  checking: "Checking the project.",
  unchecked: "The check did not run. Retry it above.",
  problems: "Fix the problems above first.",
  blocked: "Fix the problems above first.",
  database: "Choose a database first.",
};
/** `extract_format`'s values in the reader's words. */
const EXTRACT_FORMATS: { id: ProjectData["extract_format"]; name: string }[] = [
  { id: "parquet", name: "Parquet" },
  { id: "dta", name: "Stata (.dta)" },
  { id: "csv", name: "CSV" },
];

/** The order file's name: the project's name, lowercase, its letters without
 * accents and every other run of characters one hyphen ("Commuting and earnings"
 * is `commuting-and-earnings.json`), at most 64 characters, so the runner's dated
 * folder name stays short on MONA's Windows share. A name with no letter or digit
 * is `order.json`; a Windows device name (`aux`, `com1`) gets `-order` added, since
 * Windows would not save the file or folder under it. */
function orderFileName(name: string): string {
  const slug = name
    .normalize("NFKD")
    .replace(/\p{M}/gu, "")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .slice(0, 64)
    .replace(/^-+|-+$/g, "");
  if (!slug) return "order.json";
  return /^(con|prn|aux|nul|com[1-9]|lpt[1-9])$/.test(slug)
    ? `${slug}-order.json`
    : `${slug}.json`;
}

/** "Generate order": idle (`null`), in flight, or what stopped it: the
 * findings that block the order, or a request the server refused, shown while
 * the project is the one (`raw`) it was made from. */
type OrderFileState =
  | null
  | "busy"
  | { issues: ValidationIssue[]; error: null; raw: string | null }
  | { issues: null; error: string; raw: string | null };

/** A steward with an extract runner makes the order file it reads (#2679): the
 * same server answer as `materialize_order`, its `data` saved as a file. A
 * project the check has not cleared does not offer it, and says why beside
 * the button, which sits at the end of the page, far from the rows above. A
 * project with no catalog table is left to the server's refusal, shown above it. */
function OrderFile(props: {
  draft: ProjectData;
  raw: string | null;
  /** Why the order cannot be made yet, or null. */
  waiting: string | null;
}) {
  const [state, setState] = createSignal<OrderFileState>(null);
  const busy = () => state() === "busy";
  const refusal = () => {
    const at = state();
    return at !== null && at !== "busy" && at.raw === props.raw ? at : null;
  };
  const generate = () => {
    if (busy()) return;
    const { draft, raw } = props;
    setState("busy");
    materializeOrder(draft).then(
      (answer) => {
        // The project changed while the order was made: this file is not its
        // order, so nothing downloads and nothing is shown.
        if (projectStore.raw !== raw) {
          setState(null);
          return;
        }
        if (answer.file === null) {
          setState({ issues: answer.issues, error: null, raw });
          return;
        }
        triggerDownload(
          new Blob([`${JSON.stringify(answer.file, null, 2)}\n`], {
            type: "application/json",
          }),
          orderFileName(draft.name),
        );
        setState(null);
      },
      (error: unknown) =>
        setState({ issues: null, error: errMessage(error), raw }),
    );
  };
  return (
    <div class={styles.order}>
      <Show when={refusal()}>
        {(at) => <OrderFileRefusal refusal={at()} raw={props.raw} />}
      </Show>
      <Show when={props.waiting}>
        <p id={ORDER_REASON} class={styles.orderReason}>
          {props.waiting}
        </p>
      </Show>
      <Button
        inert={props.waiting !== null}
        busy={busy()}
        aria-describedby={props.waiting === null ? undefined : ORDER_REASON}
        onPress={generate}
      >
        {busy() ? "Generating the order…" : "Generate order"}
      </Button>
    </div>
  );
}

/** Why the order was not generated, above "Generate order". A finding the check
 * did not have (the order changed since, or holdings it does not reach) is
 * listed in full, located as under the verdict. */
function OrderFileRefusal(props: {
  refusal: Exclude<OrderFileState, null | "busy">;
  raw: string | null;
}) {
  const problems = () =>
    props.refusal.issues?.filter((issue) => issue.level === "error") ?? [];
  return (
    <Show
      when={props.refusal.issues}
      fallback={
        <StatusRow tone="error" live="alert">
          {`The order was not generated. ${props.refusal.error}`}
        </StatusRow>
      }
    >
      <div class={styles.check}>
        <StatusRow tone="error" live="alert">
          {`The order was not generated: ${count(problems().length, "problem")}. Fix ${problems().length === 1 ? "it" : "them"}, then generate the order again.`}
        </StatusRow>
        <ul class={styles.issues} aria-label="Problems with the order">
          <For each={problems()} keyed={issueId}>
            {(issue) => <LocatedIssue issue={issue()} raw={props.raw} />}
          </For>
        </ul>
      </div>
    </Show>
  );
}

/** The verdict in the banner's words, then the findings no table card holds in
 * full and a plain link to each one a card holds. The banner's verdict link
 * lands here (`#project-checks`). */
function Check(props: {
  project: ProjectSnapshot;
  validation: ProjectCheck;
  busy: boolean;
  /** The Database select is on the page (several databases, a readable draft). */
  databaseShown: boolean;
  needsDatabase: boolean;
  needsName: boolean;
}) {
  // A database not yet chosen: with the select on the page, the info row above
  // is the whole answer (a choice to make, not an error, #2345); once one is
  // chosen, the previous check still says it until the next arrives, so the
  // page says Checking. A chosen database the server still refuses, or no
  // select (no `/api/context`), lists the finding as a problem.
  const verdict = createMemo((): Verdict => {
    const checked = projectVerdict(
      props.project,
      props.validation,
      props.databaseShown,
    );
    if (checked !== "database") return checked;
    if (props.needsDatabase) return "database";
    return props.busy ? "checking" : "blocked";
  });
  const structural = () => props.project.draft === null;
  // While the select and the row above the verdict say what `database_required`
  // and `database_unknown` say, in the page's words, neither finding is listed
  // nor counted again; so too while the check after a choice runs, since the
  // previous check, kept on screen, still carries it.
  const issues = createMemo(() => {
    const hideDatabase =
      props.databaseShown && (props.needsDatabase || props.busy);
    const all: readonly ValidationIssue[] = structural()
      ? props.project.issues
      : (props.validation.data?.issues ?? []);
    return all.filter(
      (issue) => !hideDatabase || !DATABASE_CODES.includes(issue.code),
    );
  });
  const onCard = (issue: ValidationIssue) =>
    !structural() && issue.path.startsWith("/sources/");
  // A note on a card (level info) needs no link here: it changes no verdict.
  const listed = createMemo(() =>
    issues().filter((issue) => !onCard(issue) || issue.level !== "info"),
  );
  const level = (name: ValidationIssue["level"]) =>
    issues().filter((issue) => issue.level === name).length;
  /** The verdict's row in words; null where another row, or none, says it. */
  const words = () => {
    const at = verdict();
    if (at === "warnings")
      return `${VERDICT_WORDS[at]}: ${count(level("warning"), "warning")}. Review ${level("warning") === 1 ? "it" : "them"} before you download.`;
    if (at !== "problems" && at !== "blocked" && at !== "unchecked")
      return null;
    const problems = level("error");
    if (structural())
      return `${VERDICT_WORDS[at]}: this file is not a project_data.json the site can read. Fix the ${count(problems, "problem")} below and open it again.`;
    return problems === 0
      ? `${VERDICT_WORDS[at]}.`
      : `${VERDICT_WORDS[at]}: ${count(problems, "problem")}. Fix ${problems === 1 ? "it" : "them"} below.`;
  };
  const failed = () => (structural() ? null : props.validation.error);
  const settled = () => verdict() !== "empty" && verdict() !== "checking";
  // Without a database the row above is the whole answer.
  const answered = () => settled() && verdict() !== "database";
  return (
    // An empty project has no verdict, but the downloads still need their reasons.
    <Show
      when={verdict() !== "empty" || props.needsDatabase || props.needsName}
    >
      <section
        id="project-checks"
        tabindex={-1}
        aria-label="Check"
        aria-busy={props.busy || verdict() === "checking" ? "true" : undefined}
        class={styles.check}
      >
        <Show when={props.needsName}>
          <StatusRow tone="info" id={NAME_REASON}>
            Name the project.
          </StatusRow>
        </Show>
        <Show when={props.needsDatabase}>
          <StatusRow tone="info" id={DATABASE_REASON}>
            Choose the database your data comes from.
          </StatusRow>
        </Show>
        <Show when={verdict() === "checking"}>
          {/* The verdict word, plain as in the banner: no glyph, no tone. */}
          <p class={styles.checking}>{VERDICT_WORDS.checking}</p>
        </Show>
        <Show when={answered()}>
          <Show
            when={failed()}
            fallback={
              // A ready project shows no verdict (#2417): the row stays as an
              // empty live region, so a later verdict lands in a region the page
              // had.
              <StatusRow
                tone={
                  words() === null
                    ? null
                    : verdict() === "warnings"
                      ? "warn"
                      : "error"
                }
                live="status"
              >
                {words()}
              </StatusRow>
            }
          >
            <StatusRow
              tone="error"
              live="alert"
              action={
                <Button onPress={() => props.validation.retry()}>Retry</Button>
              }
            >
              {`The check did not run (${failed()}). Retry, or reload the page.`}
            </StatusRow>
          </Show>
        </Show>
        <Show when={settled() && listed().length > 0}>
          <ul
            class={styles.issues}
            aria-label={
              verdict() === "ready" ? "Notes" : "Problems and warnings"
            }
          >
            <For each={findingRows(listed())} keyed={(row) => row.key}>
              {(row) => (
                <Show
                  when={row().issues.length > 1}
                  fallback={
                    <Show
                      when={onCard(row().issues[0])}
                      fallback={
                        <LocatedIssue
                          issue={row().issues[0]}
                          raw={props.project.raw}
                        />
                      }
                    >
                      <IssueLink
                        issue={row().issues[0]}
                        raw={props.project.raw}
                      />
                    </Show>
                  }
                >
                  <QualityNoteGroup
                    issues={row().issues}
                    raw={props.project.raw}
                    inList
                  />
                </Show>
              )}
            </For>
          </ul>
        </Show>
      </section>
    </Show>
  );
}

const columnKey = (table: string, variable: string) =>
  JSON.stringify([table, variable]);

/** What the cards of the catalog sources read, together: the tables, their
 * columns' rows and names. A source entered by hand names no table, and a column
 * entered by hand names no variable, so nothing is read for them. */
function createSourceReads(sources: () => readonly ProjectCatalogSource[]) {
  const registers = createCatalogRead(() =>
    Object.fromEntries(
      distinct(sources().map((source) => registerOf(source.table))).map(
        (ref) => [ref, registerRead(ref)],
      ),
    ),
  );
  const segmentReads = createCatalogRead(() => {
    const byTable = new Map<string, Set<string>>();
    for (const source of sources()) {
      const variables = byTable.get(source.table) ?? new Set();
      byTable.set(source.table, variables);
      for (const { variable } of catalogBindings(source))
        variables.add(variable);
    }
    return Object.fromEntries(
      [...byTable].flatMap(([table, variables]) =>
        Object.entries(tableSegmentsReads(table, [...variables])).map(
          ([variable, read]) => [columnKey(table, variable), read],
        ),
      ),
    );
  });
  // Each source table is read whole for the years its releases share: only
  // the table says so, since a source can bind only releaseless rows of a
  // table whose releases share years.
  const sharedDays = createCatalogRead(() =>
    sharedDaysReads(distinct(sources().map((source) => source.table))),
  );
  // By variable, over every table it is a column of: each card keeps its own
  // table's rows.
  const segments = createMemo(() => {
    const rows = new Map<string, CatalogSegment[]>();
    for (const read of Object.values(segmentReads()))
      for (const row of read.value ?? [])
        rows.set(row.variable, [...(rows.get(row.variable) ?? []), row]);
    return rows;
  });
  const names = createCatalogNames(() => [
    ...sources().flatMap((source) => [
      source.table,
      ...catalogBindings(source).flatMap((binding) => [
        binding.variable,
        binding.classification ?? "",
      ]),
    ]),
    ...[...segments().values()].flatMap((rows) =>
      rows.map((row) => row.classification ?? ""),
    ),
  ]);
  const tables = createMemo(() =>
    Object.values(registers()).flatMap((read) => read.value?.tables ?? []),
  );
  return {
    segments,
    names,
    tables,
    sharedDays: (table: string) => sharedDays()[table],
    /** Every read of one source's card. */
    of: (source: ProjectCatalogSource) => {
      const register = registers()[registerOf(source.table)];
      const columns = catalogBindings(source).flatMap(
        ({ variable }) =>
          segmentReads()[columnKey(source.table, variable)] ?? [],
      );
      const missed = (read: { loading: boolean; value: unknown }) =>
        !read.loading && !read.value;
      return {
        loading:
          !!register?.loading ||
          !!sharedDays()[source.table]?.loading ||
          columns.some((read) => read.loading),
        failed: columns.some(missed) || (!!register && missed(register)),
      };
    },
  };
}

function Sources(props: {
  draft: ProjectData;
  issues: readonly ValidationIssue[];
  /** The order's school-year tables; none while the check has no order. */
  schoolTables: readonly string[];
  raw: string | null;
  context: Context | null;
}) {
  let heading: HTMLHeadingElement | undefined;
  const catalogSources = createMemo(() =>
    props.draft.sources.filter(isCatalogSource),
  );
  const reads = createSourceReads(catalogSources);
  const bounds = createMemo(() => boundsSpan(props.context));
  const axis = createMemo(() =>
    dataAxis(
      catalogSources().flatMap((source) => {
        const years = tableYears(
          reads.tables().find((table) => table.fqid === source.table),
          bounds(),
        );
        return [
          ...(years ? [years] : []),
          ...(sourcePeriodYearWindows(source.period) ?? []),
        ].flatMap(({ from, to }) => [from, to]);
      }),
      props.draft.window ?? null,
      bounds(),
    ),
  );
  const toHeading = () => focusAfterRemoval([() => heading]);
  return (
    <section aria-labelledby="project-tables" class={styles.sources}>
      <h2
        id="project-tables"
        ref={(node) => {
          heading = node;
        }}
        tabindex={-1}
        class={styles.sourcesHeading}
      >
        Tables
      </h2>
      <For
        each={props.draft.sources}
        keyed={(source) => source.name}
        fallback={
          <EmptyState
            title="No tables in this project"
            description="Browse the registers and add columns from a variable's page."
          />
        }
      >
        {(source, index) => {
          const catalogSource = () => {
            const at = source();
            return isCatalogSource(at) ? at : null;
          };
          return (
            <Show
              when={catalogSource()}
              fallback={
                <ManualSourceCard
                  draft={props.draft}
                  source={source() as ProjectManualSource}
                  sourceIndex={index()}
                  issues={props.issues}
                  raw={props.raw}
                  onRemoved={toHeading}
                />
              }
            >
              {(at) => {
                const table = () => at().table;
                const sharedDays = () => reads.sharedDays(table());
                return (
                  <SourceCard
                    draft={props.draft}
                    source={at()}
                    sourceIndex={index()}
                    issues={props.issues}
                    raw={props.raw}
                    names={reads.names()}
                    segments={reads.segments()}
                    sharedDays={sharedDays()?.value ?? []}
                    sharedDaysError={
                      !!sharedDays() &&
                      !sharedDays().loading &&
                      !sharedDays().value
                    }
                    onRetrySharedDays={() => retrySharedDaysRead(table())}
                    table={reads.tables().find(({ fqid }) => fqid === table())}
                    schoolYears={props.schoolTables.includes(table())}
                    sharedHeading={catalogSources().some(
                      (other) =>
                        other.table !== table() &&
                        registerOf(other.table) === registerOf(table()),
                    )}
                    axis={axis()}
                    bounds={bounds()}
                    {...reads.of(at())}
                    onRemoved={toHeading}
                  />
                );
              }}
            </Show>
          );
        }}
      </For>
    </section>
  );
}
