import { useRef, useState } from "react";
import { FileTrigger, Input, Label, TextField } from "react-aria-components";
import {
  type CatalogSegment,
  type Context,
  errMessage,
  materializeOrder,
  stewardConfig,
  triggerDownload,
} from "./api";
import {
  registerRead,
  retrySharedDaysRead,
  sharedDaysReads,
  tableSegmentsReads,
} from "./catalog_names";
import { DeliverySummary } from "./DeliverySummary";
import { stewardDatabases } from "./databases";
import { IssueLink, LocatedIssue } from "./Finding";
import { focusAfterRemoval } from "./focus_after_removal";
import { ManualSourceCard } from "./ManualSource";
import styles from "./ProjectEditor.module.css";
import { dataAxis, sourcePeriodYearWindows } from "./period";
import {
  catalogBindings,
  isCatalogSource,
  type ProjectData,
} from "./project_data";
import { type ProjectSnapshot, projectStore } from "./project_store";
import { SourceCard } from "./SourceCard";
import { tableYears } from "./study_window";
import { Button } from "./ui/Button";
import { ConfirmDialog } from "./ui/ConfirmDialog";
import { EmptyState } from "./ui/EmptyState";
import { Select } from "./ui/Select";
import { StatusRow } from "./ui/StatusRow";
import { useCatalogNames } from "./use_catalog_names";
import {
  DATABASE_CODES,
  type ProjectCheck,
  projectVerdict,
  useProject,
  VERDICT_WORDS,
  type Verdict,
} from "./use_project";
import { useCatalogRead, useDistinct } from "./use_store_read";
import { issueId, type ValidationIssue } from "./validation";
import { createProject, windowStore } from "./window";
import { windowBounds } from "./window_bounds";

export function ProjectEditor({
  context,
  validation,
}: {
  context: Context | null;
  validation: ProjectCheck;
}) {
  const project = useProject();
  const [fileError, setFileError] = useState<string | null>(null);
  const [discarding, setDiscarding] = useState(false);
  const raw = project.raw;
  const draft = project.draft;
  // While a check is in flight the page keeps the previous one, marked busy.
  const busy = validation.loading && validation.previous !== null;
  const shown: ProjectCheck = busy
    ? { ...validation, ...validation.previous, loading: false }
    : validation;
  const config = stewardConfig(context);
  const instructions = config?.presentation.order_instructions ?? null;
  // A steward with several databases, each with its own person key: an order
  // draws from one, so the project names it (`linkage.database`). With one
  // database there is nothing to choose and nothing is shown.
  const databases = stewardDatabases(context);
  const database = draft?.linkage?.database ?? null;
  // The client gate, from `/api/context` with no round trip: the server's
  // check may stop before it reaches the database. An id the steward does
  // not have counts as no choice (the server names it `database_unknown`).
  const needsDatabase =
    draft !== null &&
    databases !== null &&
    !databases.some((space) => space.id === database);
  // A new project has no name, and both files need one: project_data.json
  // names the project, and the order file is named after it.
  const needsName = draft !== null && draft.name.trim() === "";
  const reasons =
    [needsName && NAME_REASON, needsDatabase && DATABASE_REASON]
      .filter(Boolean)
      .join(" ") || undefined;
  // A steward with an extract runner makes the order file it reads (#2679): the
  // same server answer as `materialize_order`, its `data` saved as a file. A
  // project the check has not cleared does not offer it, and says why beside
  // the button, which sits at the end of the page, far from the rows above. A
  // project with no catalog table is left to the server's refusal, shown above it.
  const verdict = projectVerdict(project, shown, databases !== null);
  const orderReason = needsName
    ? "Name the project first."
    : needsDatabase || verdict === "database"
      ? "Choose a database first."
      : ORDER_REASONS[verdict];
  const orderable = orderReason === null;
  const [orderFile, setOrderFile] = useState<OrderFileState>(null);
  const generateOrder = () => {
    if (!draft || !orderable || orderFile === "busy") return;
    setOrderFile("busy");
    materializeOrder(draft).then(
      (answer) => {
        // The project changed while the order was made: this file is not its
        // order, so nothing downloads and nothing is shown.
        if (projectStore.raw !== raw) {
          setOrderFile(null);
          return;
        }
        if (answer.file === null) {
          setOrderFile({ issues: answer.issues, error: null, raw });
          return;
        }
        triggerDownload(
          new Blob([`${JSON.stringify(answer.file, null, 2)}\n`], {
            type: "application/json",
          }),
          orderFileName(draft.name),
        );
        setOrderFile(null);
      },
      (error: unknown) =>
        setOrderFile({ issues: null, error: errMessage(error), raw }),
    );
  };
  // A saved window outside this deployment's catalog span is clamped into it at
  // open, so the exported project never keeps decades the catalog cannot hold (#1037).
  // A project drafted on another catalog is left as it is: its span is not this
  // one's, and the check reports the mismatch.
  const open = (text: string) => {
    projectStore.open(text);
    const bounds = windowBounds(context);
    if (
      bounds.enforced &&
      projectStore.draft &&
      projectStore.draft.catalog === context?.catalog
    )
      windowStore.clampTo(bounds.min, bounds.max);
  };
  return (
    <article className={styles.editor}>
      <h1 className={styles.title}>Project</h1>
      {project.storageError && (
        <StatusRow tone="error" live="alert">
          {project.storageError}
        </StatusRow>
      )}
      {fileError && (
        <StatusRow tone="error" live="alert">
          {fileError}
        </StatusRow>
      )}
      {raw === null ? (
        <EmptyState
          title="No project yet"
          description="Create one, or open a project_data.json."
          action={
            <div className={styles.toolbar}>
              <Button
                isInert={!context}
                onPress={() => {
                  if (context) createProject(context);
                }}
              >
                Create a project
              </Button>
              {/* Only here: to open another, the reader discards this one first. */}
              <FileTrigger
                acceptedFileTypes={["application/json", ".json"]}
                onSelect={(files) => {
                  const file = files?.[0];
                  if (!file) return;
                  void file.text().then(
                    (text) => {
                      open(text);
                      setFileError(null);
                    },
                    (error: unknown) =>
                      setFileError(
                        `Could not read the file: ${errMessage(error)}. Choose it again.`,
                      ),
                  );
                }}
              >
                <Button onPress={() => {}}>Open project_data.json…</Button>
              </FileTrigger>
            </div>
          }
        />
      ) : (
        <>
          {draft && (
            <TextField
              className={styles.field}
              value={draft.name}
              isRequired
              onChange={(name) => projectStore.updateField("name", name)}
            >
              {/* The shared form-field label, as `ui/Select` draws it (#2341). */}
              <Label className="micro-label">Project name</Label>
              <Input />
            </TextField>
          )}
          {draft && (
            <div className={styles.fields}>
              {databases && (
                <div className={styles.field}>
                  <Select
                    label="Database"
                    placeholder="Choose a database"
                    value={needsDatabase ? null : database}
                    options={databases}
                    onChange={(id) =>
                      projectStore.updateField("linkage", { database: id })
                    }
                  />
                </div>
              )}
              {/* The format of the delivered files, and of the mock data. */}
              <div className={styles.field}>
                <Select
                  label="Data format"
                  value={draft.extract_format}
                  options={EXTRACT_FORMATS}
                  onChange={(format) =>
                    projectStore.updateField(
                      "extract_format",
                      format as ProjectData["extract_format"],
                    )
                  }
                />
              </div>
            </div>
          )}
          <div className={styles.toolbar}>
            <Button
              isInert={needsName || needsDatabase}
              aria-describedby={reasons}
              onPress={() => {
                if (!needsName && !needsDatabase) projectStore.download();
              }}
            >
              Download project_data.json
            </Button>
            <Button variant="ghost" onPress={() => setDiscarding(true)}>
              Discard
            </Button>
          </div>
          {instructions && (
            <p className={styles.instructions}>{instructions}</p>
          )}
          <Check
            project={project}
            validation={shown}
            busy={busy}
            databaseShown={draft !== null && databases !== null}
            needsDatabase={needsDatabase}
            needsName={needsName}
          />
          {draft && (
            <Sources
              context={context}
              draft={draft}
              issues={shown.data?.issues ?? []}
              raw={raw}
            />
          )}
          {draft &&
            shown.data?.order &&
            ["ready", "warnings"].includes(
              projectVerdict(project, shown, databases !== null),
            ) && <DeliverySummary order={shown.data.order} busy={busy} />}
          {draft && config?.extract_runner && (
            <div className={styles.order}>
              {orderFile !== null &&
                orderFile !== "busy" &&
                orderFile.raw === raw && (
                  <OrderFileRefusal refusal={orderFile} raw={raw} />
                )}
              {orderReason && (
                <p id={ORDER_REASON} className={styles.orderReason}>
                  {orderReason}
                </p>
              )}
              <Button
                isInert={!orderable}
                isBusy={orderFile === "busy"}
                aria-describedby={orderable ? undefined : ORDER_REASON}
                onPress={generateOrder}
              >
                {orderFile === "busy"
                  ? "Generating the order…"
                  : "Generate order"}
              </Button>
            </div>
          )}
        </>
      )}
      <ConfirmDialog
        isOpen={discarding}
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
        {needsName ? "Name the project and download" : "Download"}{" "}
        project_data.json first if you want to keep the current project.
        Discarding it removes the browser's saved working copy.
      </ConfirmDialog>
    </article>
  );
}

/** The row that says the project needs a name, which the downloads point at. */
const NAME_REASON = "project-name-reason";
/** The row that says why Download refuses, which the button points at. */
const DATABASE_REASON = "project-database-reason";
/** The verdict row. */
const VERDICT_ROW = "project-verdict";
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
 * accents and every other run of characters one hyphen ("Long COVID follow-up"
 * is `long-covid-follow-up.json`), at most 64 characters, so the runner's dated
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

/** Why the order was not generated, above "Generate order". A finding the check
 * did not have (the order changed since, or holdings it does not reach) is
 * listed in full, located as under the verdict. */
function OrderFileRefusal({
  refusal,
  raw,
}: {
  refusal: Exclude<OrderFileState, null | "busy">;
  raw: string | null;
}) {
  if (refusal.issues === null)
    return (
      <StatusRow tone="error" live="alert">
        The order was not generated. {refusal.error}
      </StatusRow>
    );
  const problems = refusal.issues.filter((issue) => issue.level === "error");
  return (
    <div className={styles.check}>
      <StatusRow tone="error" live="alert">
        The order was not generated: {count(problems.length, "problem")}. Fix{" "}
        {problems.length === 1 ? "it" : "them"}, then generate the order again.
      </StatusRow>
      <ul className={styles.issues} aria-label="Problems with the order">
        {problems.map((issue) => (
          <LocatedIssue key={issueId(issue)} issue={issue} raw={raw} />
        ))}
      </ul>
    </div>
  );
}

const count = (n: number, word: string) => `${n} ${word}${n === 1 ? "" : "s"}`;

/** The verdict in the banner's words, then the findings no table card holds in
 * full and a plain link to each one a card holds. The banner's verdict link
 * lands here (`#project-checks`). */
function Check({
  project,
  validation,
  busy,
  databaseShown,
  needsDatabase,
  needsName,
}: {
  project: ProjectSnapshot;
  validation: ProjectCheck;
  busy: boolean;
  /** The Database select is on the page (several databases, a readable draft). */
  databaseShown: boolean;
  needsDatabase: boolean;
  needsName: boolean;
}) {
  const checked = projectVerdict(project, validation, databaseShown);
  // A database not yet chosen: with the select on the page, the info row above
  // is the whole answer (a choice to make, not an error, #2345); once one is
  // chosen, the previous check still says it until the next arrives, so the
  // page says Checking. A chosen database the server still refuses, or no
  // select (no `/api/context`), lists the finding as a problem.
  const verdict: Verdict =
    checked !== "database"
      ? checked
      : needsDatabase
        ? "database"
        : busy
          ? "checking"
          : "blocked";
  const structural = project.draft === null;
  // While the select and the row above the verdict say what `database_required`
  // and `database_unknown` say, in the page's words, neither finding is listed
  // nor counted again; so too while the check after a choice runs, since the
  // previous check, kept on screen, still carries it.
  const hideDatabase = databaseShown && (needsDatabase || busy);
  const issues: ValidationIssue[] = (
    structural ? project.issues : (validation.data?.issues ?? [])
  ).filter((issue) => !hideDatabase || !DATABASE_CODES.includes(issue.code));
  const onCard = (issue: ValidationIssue) =>
    !structural && issue.path.startsWith("/sources/");
  // A note on a card (level info) needs no link here: it changes no verdict.
  const listed = issues.filter(
    (issue) => !onCard(issue) || issue.level !== "info",
  );
  const problems = issues.filter((issue) => issue.level === "error").length;
  const warnings = issues.filter((issue) => issue.level === "warning").length;
  // An empty project has no verdict, but the downloads still need their reasons.
  if (verdict === "empty" && !needsDatabase && !needsName) return null;
  // A ready project with nothing listed shows nothing here (#2417): the
  // section stays for its live region but is no named landmark and takes no
  // space in the editor's column.
  const silent =
    verdict === "ready" && !needsDatabase && !needsName && listed.length === 0;
  return (
    <section
      id="project-checks"
      tabIndex={-1}
      aria-label={silent ? undefined : "Check"}
      aria-busy={busy || verdict === "checking" || undefined}
      className={`${styles.check}${silent ? ` ${styles.silent}` : ""}`}
    >
      {needsName && (
        <StatusRow tone="info" id={NAME_REASON}>
          Name the project.
        </StatusRow>
      )}
      {needsDatabase && (
        <StatusRow tone="info" id={DATABASE_REASON}>
          Choose the database your data comes from.
        </StatusRow>
      )}
      {verdict === "empty" ? null : verdict === "checking" ? (
        // The verdict word, plain as in the banner: no glyph, no tone.
        <p id={VERDICT_ROW} className={styles.checking}>
          {VERDICT_WORDS.checking}
        </p>
      ) : validation.error && !structural ? (
        <StatusRow
          id={VERDICT_ROW}
          tone="error"
          live="alert"
          action={<Button onPress={validation.retry}>Retry</Button>}
        >
          The check did not run ({validation.error}). Retry, or reload the page.
        </StatusRow>
      ) : verdict === "database" ? null : verdict === "ready" ? (
        // A ready project shows no verdict (#2417): the row stays as an empty
        // live region, so a later verdict lands in a region the page had.
        <StatusRow tone={null} live="status" />
      ) : (
        <StatusRow
          id={VERDICT_ROW}
          tone={verdict === "warnings" ? "warn" : "error"}
          live="status"
        >
          {verdict === "warnings"
            ? `${VERDICT_WORDS[verdict]}: ${count(warnings, "warning")}. Review ${warnings === 1 ? "it" : "them"} before you download.`
            : structural
              ? `${VERDICT_WORDS[verdict]}: this file is not a project_data.json the site can read. Fix the ${count(problems, "problem")} below and open it again.`
              : problems === 0
                ? `${VERDICT_WORDS[verdict]}.`
                : `${VERDICT_WORDS[verdict]}: ${count(problems, "problem")}. Fix ${problems === 1 ? "it" : "them"} below.`}
        </StatusRow>
      )}
      {listed.length > 0 && !["checking", "empty"].includes(verdict) && (
        <ul className={styles.issues} aria-label="Problems and warnings">
          {listed.map((issue) =>
            onCard(issue) ? (
              <IssueLink key={issueId(issue)} issue={issue} raw={project.raw} />
            ) : (
              <LocatedIssue
                key={issueId(issue)}
                issue={issue}
                raw={project.raw}
              />
            ),
          )}
        </ul>
      )}
    </section>
  );
}

const readRegisters = (refs: readonly string[]) =>
  Object.fromEntries(refs.map((ref) => [ref, registerRead(ref)]));
const columnKey = (table: string, variable: string) =>
  JSON.stringify([table, variable]);
/** Every source's columns' rows in its table, keyed by `columnKey`. */
const readSegments = (columns: readonly string[]) => {
  const byTable = new Map<string, string[]>();
  for (const column of columns) {
    const [table, variable] = JSON.parse(column) as [string, string];
    byTable.set(table, [...(byTable.get(table) ?? []), variable]);
  }
  return Object.fromEntries(
    [...byTable].flatMap(([table, variables]) =>
      Object.entries(tableSegmentsReads(table, variables)).map(
        ([variable, read]) => [columnKey(table, variable), read],
      ),
    ),
  );
};

function Sources({
  draft,
  issues,
  raw,
  context,
}: {
  draft: ProjectData;
  issues: ValidationIssue[];
  raw: string | null;
  context: Context | null;
}) {
  const heading = useRef<HTMLHeadingElement>(null);
  // Everything read from the catalog below comes from these: a source entered
  // by hand names no table, and a column entered by hand names no variable.
  const catalogSources = draft.sources.filter(isCatalogSource);
  const registers = useCatalogRead(
    readRegisters,
    useDistinct(
      catalogSources.map((source) =>
        source.table.split("/").slice(0, 2).join("/"),
      ),
    ),
  );
  const variables = useDistinct(
    catalogSources.flatMap((source) =>
      catalogBindings(source).map((binding) => binding.variable),
    ),
  );
  const segmentReads = useCatalogRead(
    readSegments,
    useDistinct(
      catalogSources.flatMap((source) =>
        catalogBindings(source).map((binding) =>
          columnKey(source.table, binding.variable),
        ),
      ),
    ),
  );
  // By variable, over every table it is a column of: each card keeps its own
  // table's rows.
  const segments = new Map<string, CatalogSegment[]>();
  for (const read of Object.values(segmentReads)) {
    for (const row of read.value ?? [])
      segments.set(row.variable, [...(segments.get(row.variable) ?? []), row]);
  }
  // Each source table is read whole for the years its releases share: only
  // the table says so, since a source can bind only releaseless rows of a
  // table whose releases share years.
  const sharedDays = useCatalogRead(
    sharedDaysReads,
    useDistinct(catalogSources.map((source) => source.table)),
  );
  const columnRead = (table: string, variable: string) =>
    segmentReads[columnKey(table, variable)];
  const names = useCatalogNames([
    ...catalogSources.map((source) => source.table),
    ...variables,
    ...[...segments.values()].flatMap((items) =>
      items.flatMap((segment) =>
        segment.classification ? [segment.classification] : [],
      ),
    ),
    ...catalogSources.flatMap((source) =>
      catalogBindings(source).flatMap((binding) =>
        binding.classification ? [binding.classification] : [],
      ),
    ),
  ]);
  const catalog = windowBounds(context);
  const bounds: [number, number] = [catalog.min, catalog.max];
  const tables = Object.values(registers).flatMap(
    (read) => read.value?.tables ?? [],
  );
  const axis = dataAxis(
    [
      ...tables
        .filter((table) =>
          catalogSources.some((source) => source.table === table.fqid),
        )
        .flatMap((table) => {
          const years = tableYears(table, bounds);
          return years ? [years.from, years.to] : [];
        }),
      ...catalogSources.flatMap(
        (source) =>
          sourcePeriodYearWindows(source.period)?.flatMap(({ from, to }) => [
            from,
            to,
          ]) ?? [],
      ),
    ],
    draft.window ?? null,
    bounds,
  );
  return (
    <section aria-labelledby="project-tables" className={styles.sources}>
      <h2
        id="project-tables"
        ref={heading}
        tabIndex={-1}
        className={styles.sourcesHeading}
      >
        Tables
      </h2>
      {draft.sources.length === 0 ? (
        <EmptyState
          title="No tables in this project"
          description="Browse the registers and add columns from a variable's page."
        />
      ) : (
        draft.sources.map((source, sourceIndex) => {
          if (!isCatalogSource(source))
            return (
              <ManualSourceCard
                key={source.name}
                draft={draft}
                source={source}
                sourceIndex={sourceIndex}
                issues={issues}
                raw={raw}
                onRemoved={() => focusAfterRemoval([() => heading.current])}
              />
            );
          const registerOf = (table: string) =>
            table.split("/").slice(0, 2).join("/");
          const register = registers[registerOf(source.table)];
          return (
            <SourceCard
              key={source.name}
              draft={draft}
              source={source}
              sourceIndex={sourceIndex}
              issues={issues}
              raw={raw}
              names={names}
              segments={segments}
              sharedDays={sharedDays[source.table]?.value ?? []}
              sharedDaysError={
                !!sharedDays[source.table] &&
                !sharedDays[source.table].loading &&
                !sharedDays[source.table].value
              }
              onRetrySharedDays={() => retrySharedDaysRead(source.table)}
              table={tables.find((table) => table.fqid === source.table)}
              sharedHeading={catalogSources.some(
                (other) =>
                  other.table !== source.table &&
                  registerOf(other.table) === registerOf(source.table),
              )}
              axis={axis}
              bounds={bounds}
              loading={
                !!register?.loading ||
                !!sharedDays[source.table]?.loading ||
                catalogBindings(source).some(
                  (binding) =>
                    columnRead(source.table, binding.variable)?.loading,
                )
              }
              loadError={
                (catalogBindings(source).some((binding) => {
                  const read = columnRead(source.table, binding.variable);
                  return read && !read.loading && read.value === null;
                })
                  ? "Column years are unavailable"
                  : null) ??
                (register && !register.loading && !register.value
                  ? "Table availability is unavailable"
                  : null)
              }
              onRemoved={() => focusAfterRemoval([() => heading.current])}
            />
          );
        })
      )}
    </section>
  );
}
