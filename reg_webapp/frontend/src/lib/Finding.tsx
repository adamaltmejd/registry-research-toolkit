import { Tooltip, TooltipContent, TooltipTrigger } from "@ui-sdk/solid/tooltip";
import {
  type Accessor,
  createMemo,
  createSignal,
  For,
  flush,
  Show,
} from "solid-js";
import pageStyles from "./CatalogNodeView.module.css";
import { catalogHref, count, registerOf } from "./catalog";
import { ancestorNameRead, catalogNameRead } from "./catalog_names";
import { catalogPeriodLabel, sourcePeriodLabel } from "./catalog_period";
import styles from "./Finding.module.css";
import {
  createCatalogName,
  createCatalogNames,
  createCatalogRead,
} from "./reactive";
import { Disclosure } from "./ui/Disclosure";
import { EntityPill } from "./ui/EntityPill";
import { rise } from "./ui/rise";
import { Skeleton } from "./ui/Skeleton";
import { StatusRow } from "./ui/StatusRow";
import {
  findingRows,
  issueId,
  issueNames,
  issuePlace,
  issueRefs,
  issueTitle,
  pageMessage,
  plainIssueText,
  type ValidationIssue,
} from "./validation";

// One project finding, wherever it renders: under the column lane or at the top
// of the table card it concerns, or under the project's verdict when it has no
// card (#1906). A notice, so a StatusRow in the finding's tone.

function ColumnPills(props: { columns: readonly string[] }) {
  return (
    <For each={props.columns}>
      {(column) => (
        <>
          {" "}
          <EntityPill entity="column" name={column} />
        </>
      )}
    </For>
  );
}

/** The columns of a finding about several, by the names a researcher types: all
 * of up to four, else three and how many more, so a list of findings scans. */
function ColumnNames(props: { columns: readonly string[] }) {
  const shown = () =>
    props.columns.length > 4 ? props.columns.slice(0, 3) : props.columns;
  const more = () => props.columns.length - shown().length;
  return (
    <>
      <ColumnPills columns={shown()} />
      {more() > 0 ? ` and ${more()} more` : ""}
    </>
  );
}

/** The finding's title, with the columns it is about. Its stable code, the
 * identifier people cite, is in a tooltip that opens on hover after a delay or
 * at once on focus; pressing the title copies the code. */
function FindingTitle(props: {
  title: string;
  columns: readonly string[] | undefined;
  code: string | null;
}) {
  const [copied, setCopied] = createSignal(false);
  const Words = () => (
    <>
      {props.title}
      <Show when={props.columns}>
        {(columns) => (
          <>
            {":"}
            <ColumnNames columns={columns()} />
          </>
        )}
      </Show>
    </>
  );
  return (
    <Show
      when={props.code}
      fallback={
        <strong class={styles.title}>
          <Words />
        </strong>
      }
    >
      {(code) => (
        <>
          {/* The tooltip opens on neither touch nor a screen reader's press, so
            the copy is confirmed here too. */}
          <span class="visually-hidden" aria-live="polite">
            {copied() ? `Code ${code()} copied` : ""}
          </span>
          {/* Kept open on press, so the tooltip can say "Copied"; it resets only
            once the tooltip closes. */}
          <Tooltip
            type="description"
            delay={600}
            closeOnPress={false}
            onOpenChangeComplete={(open) => {
              if (!open) setCopied(false);
            }}
          >
            <TooltipTrigger
              class={styles.titleButton}
              onClick={() => {
                // A refused clipboard leaves the code in the tooltip to select.
                void navigator.clipboard?.writeText(code()).then(
                  () => setCopied(true),
                  () => {},
                );
              }}
            >
              <Words />
            </TooltipTrigger>
            <TooltipContent sideOffset={6} class={rise(styles.tooltip)}>
              <code class={styles.code}>{code()}</code>
              <span class={styles.copyHint}>
                {copied() ? "Copied" : "Press to copy"}
              </span>
            </TooltipContent>
          </Tooltip>
        </>
      )}
    </Show>
  );
}

const SEVERAL_STRETCHES: ReadonlySet<string> = new Set([
  "ambiguous_window",
  "period_clipped",
  "preliminary_data",
]);

/** A finding's place and words, with the catalog's names for its ids and the
 * server's where the catalog has none to give. */
function createFindingText(
  issue: Accessor<ValidationIssue>,
  raw: Accessor<string | null>,
) {
  const place = createMemo(() => issuePlace(issue(), raw()));
  const refs = createMemo(() => issueRefs(issue(), raw()));
  const catalog = createCatalogNames(refs);
  const names = createMemo(
    () => new Map([...issueNames(issue()), ...catalog()]),
  );
  const variable = createCatalogName(() => place().variable);
  return {
    place,
    variable,
    names,
    /** The variable's name: the catalog's, else the server's. */
    variableName: () =>
      variable().value ?? names().get(place().variable ?? "") ?? null,
    table: createCatalogName(() => place().table),
    plain: (text: string) => plainIssueText(text, refs(), names(), raw()),
    period: (includeSource = true) => {
      const period = issue().period;
      if (period) return catalogPeriodLabel(period);
      // One of these without a period covers separate stretches, which its message
      // names: the source's years would claim the ones between.
      if (SEVERAL_STRETCHES.has(issue().code)) return null;
      const at = place().period;
      return at === undefined || !includeSource ? null : sourcePeriodLabel(at);
    },
  };
}

/** The variables of a finding that covers several, whose message does not list
 * them: behind a button above four, so they do not bury the page. The button
 * also opens every column the title cuts. */
function RelatedVariables(props: {
  refs: readonly string[];
  columns: readonly string[] | undefined;
  names: ReadonlyMap<string, string>;
}) {
  const loading = createCatalogRead(() =>
    props.refs.some((ref) => catalogNameRead(ref).loading),
  );
  // Variables of several registers can share a name, so each register's are
  // then listed under its own.
  const lines = () => {
    const name = (ref: string) => props.names.get(ref) ?? "Name unavailable";
    const registers = [...new Set(props.refs.map(registerOf))];
    return registers.map((register) => {
      const list = props.refs
        .filter((ref) => registerOf(ref) === register)
        .map(name)
        .join("; ");
      return registers.length > 1 ? `${name(register)}: ${list}` : list;
    });
  };
  const rows = () => <For each={lines()}>{(line) => <div>{line}</div>}</For>;
  return (
    <Show
      when={!loading()}
      fallback={
        <div aria-label="Variable names" aria-busy="true">
          <Skeleton />
        </div>
      }
    >
      <Show
        when={Math.max(props.refs.length, props.columns?.length ?? 0) > 4}
        fallback={
          <Show when={lines().length === 1} fallback={rows()}>
            <span>{`${props.refs.length === 1 ? "Variable" : "Variables"}: ${lines()[0]}`}</span>
          </Show>
        }
      >
        <Disclosure
          buttonClass={pageStyles.disclosureButton}
          label={count(props.refs.length, "variable")}
        >
          {() => (
            <>
              <Show when={props.columns}>
                {(columns) => (
                  <div>
                    <ColumnPills columns={columns()} />
                  </div>
                )}
              </Show>
              {rows()}
            </>
          )}
        </Disclosure>
      </Show>
    </Show>
  );
}

/** A plain link to a finding that sits on a table card: it scrolls to the
 * finding and focuses it. */
export function IssueLink(props: {
  issue: ValidationIssue;
  raw: string | null;
}) {
  const { place, table, variableName, plain, period } = createFindingText(
    () => props.issue,
    () => props.raw,
  );
  return (
    <li>
      <a
        class="link"
        href={`#${encodeURIComponent(issueId(props.issue))}`}
        onClick={() => document.getElementById(issueId(props.issue))?.focus()}
      >
        {props.issue.level === "warning" ? "Warning: " : ""}
        {/* The table's catalog name, as on its card; nothing while it loads,
          rather than the join key flashing first. */}
        {[
          table().loading ? null : (table().value ?? place().source),
          place().variable ? variableName() : null,
        ]
          .filter(Boolean)
          .map((part) => `${part}: `)
          .join("")}
        <Show when={props.issue.columns}>
          {(columns) => (
            <>
              <ColumnNames columns={columns()} />
              {": "}
            </>
          )}
        </Show>
        {plain(issueTitle(props.issue))}
        {/* One finding per filter entry under one title: the entry tells
          their links apart. */}
        <Show when={place().entry}>
          {(entry) => (
            <>
              {`, ${entry().kind} `}
              <code class={styles.code}>{entry().text}</code>
            </>
          )}
        </Show>
        <Show when={period()}>{(years) => <>{` (${years()})`}</>}</Show>
      </a>
    </li>
  );
}

/** A finding in full, naming its place in the project and the catalog except
 * where the surrounding card already says it (`omitPlace`). */
export function LocatedIssue(props: {
  issue: ValidationIssue;
  raw: string | null;
  omitPlace?: readonly ("variable" | "table" | "period")[];
  /** On a table's card, which holds the controls a message asks for. */
  onCard?: boolean;
}) {
  const { place, variable, variableName, table, names, plain, period } =
    createFindingText(
      () => props.issue,
      () => props.raw,
    );
  const successor = createCatalogName(() => props.issue.successor_fqid ?? null);
  const says = (part: "variable" | "table" | "period") =>
    !props.omitPlace?.includes(part);
  return (
    // A jump link lands here: a focus target, not a tab stop.
    <li id={issueId(props.issue)} class={styles.item} tabindex={-1}>
      <StatusRow
        tone={props.issue.level === "warning" ? "warn" : props.issue.level}
      >
        <div class={styles.body}>
          <FindingTitle
            title={plain(issueTitle(props.issue))}
            columns={props.issue.columns}
            code={props.issue.code}
          />
          {/* A project table is named by the catalog table it reads, as on
            its card; the project's own name for it is the file's join key and
            stands in only where the catalog has no name. */}
          <Show
            when={
              says("table") &&
              !table().loading &&
              (table().value || place().source)
            }
          >
            {(name) => <span>{`Table: ${name()}`}</span>}
          </Show>
          <Show when={place().panel}>
            <span>{place().panel}</span>
          </Show>
          <Show
            when={place().variable && says("variable") && !variable().loading}
          >
            <span>{`Variable: ${variableName() ?? "Name unavailable"}`}</span>
          </Show>
          <Show
            when={
              (variable().loading && says("variable")) ||
              (table().loading && says("table"))
            }
          >
            <div aria-label="Catalog names" aria-busy="true">
              <Skeleton />
            </div>
          </Show>
          <Show when={period(says("period"))}>
            <span>
              {"Years: "}
              <code>{period(says("period"))}</code>
            </span>
          </Show>
          <span class={styles.message}>
            {plain(pageMessage(props.issue, !!props.onCard))}
          </span>
          {/* A `period_clipped` names its related variables in its message. */}
          <Show
            when={
              (props.issue.code === "coverage_end_unstated" ||
                props.issue.code === "sensitive_variables") &&
              props.issue.related_fqids
            }
          >
            {(refs) => (
              <RelatedVariables
                refs={refs()}
                columns={props.issue.columns}
                names={names()}
              />
            )}
          </Show>
          <Show when={props.issue.successor_fqid}>
            {(fqid) => (
              <Show
                when={!successor().loading}
                fallback={
                  <div aria-label="Successor name" aria-busy="true">
                    <Skeleton />
                  </div>
                }
              >
                <a class="link" href={catalogHref(fqid())}>
                  {`Successor: ${successor().value ?? props.issue.successor_name ?? "Name unavailable"}`}
                </a>
              </Show>
            )}
          </Show>
        </div>
      </StatusRow>
    </li>
  );
}

/** Focuses a quality note on its card. Its group may be closed, and a hidden
 * element takes no focus: `beforematch`, the event the browser's find sends,
 * opens the group at once, so the note is at its place when focus scrolls to it. */
function focusNote(id: string) {
  const note = document.getElementById(id);
  note
    ?.closest('[hidden="until-found"]')
    ?.dispatchEvent(new Event("beforematch"));
  flush();
  note?.focus();
}

/** One note of a table's group: the provider's text under the columns and years it
 * is listed for. On the card it is the jump target and names every column; in the
 * list of links, its heading jumps there. */
function QualityNote(props: { issue: ValidationIssue; inList: boolean }) {
  const Head = () => (
    <For each={props.issue.quality_note?.listed}>
      {(listed, i) => (
        <>
          {/* A line break, not a block: the link underlines each line. */}
          <Show when={i() > 0}>
            <br />
          </Show>
          <Show
            when={props.inList}
            fallback={<ColumnPills columns={listed.columns} />}
          >
            <ColumnNames columns={listed.columns} />
          </Show>
          {` (${listed.periods
            .map((period) => catalogPeriodLabel(period) ?? "all years")
            .join(", ")})`}
        </>
      )}
    </For>
  );
  return (
    <li
      id={props.inList ? undefined : issueId(props.issue)}
      class={[styles.item, styles.body]}
      tabindex={props.inList ? undefined : -1}
    >
      <Show
        when={props.inList}
        fallback={
          <strong class={[styles.title, styles.noteHead]}>
            <Head />
          </strong>
        }
      >
        <div>
          <a
            class="link"
            href={`#${encodeURIComponent(issueId(props.issue))}`}
            onClick={() => focusNote(issueId(props.issue))}
          >
            <Head />
          </a>
        </div>
      </Show>
      <span class={[styles.message, styles.noteText]}>
        {props.issue.quality_note?.text}
      </span>
    </li>
  );
}

/** All of one table's quality notes as one line that opens to them, the provider
 * named once above them: on the table's card, or in the list of links, where the
 * line also names the table. */
export function QualityNoteGroup(props: {
  issues: readonly ValidationIssue[];
  raw: string | null;
  inList?: boolean;
}) {
  const { place, table } = createFindingText(
    () => props.issues[0],
    () => props.raw,
  );
  // The provider is the first part of the table's id.
  const provider = createCatalogRead(() =>
    ancestorNameRead(place().table?.split("/")[0] ?? null),
  );
  const label = () => {
    const notes = count(props.issues.length, "quality note");
    if (!props.inList) return notes;
    // As an `IssueLink` starts; no table name while it loads.
    const name = table().loading ? null : (table().value ?? place().source);
    return `Warning: ${name ? `${name}: ` : ""}${notes}`;
  };
  const Notes = () => (
    <div class={styles.notes}>
      <p class={styles.provider}>
        {`${provider().value ? `${provider().value}'s quality` : "Quality"} notes, each under the columns and years it is listed for.`}
      </p>
      <ul class={styles.noteList}>
        <For each={props.issues} keyed={issueId}>
          {(issue) => <QualityNote issue={issue()} inList={!!props.inList} />}
        </For>
      </ul>
    </div>
  );
  return (
    <Show
      when={props.inList}
      fallback={
        <li class={styles.item}>
          <StatusRow tone="warn">
            <Disclosure
              buttonClass={[
                pageStyles.disclosureButton,
                styles.groupButton,
                styles.title,
              ]}
              label={label()}
            >
              {/* Built closed too, so the list's links have their targets and
                the browser's find reaches the text. */}
              {() => <Notes />}
            </Disclosure>
          </StatusRow>
        </li>
      }
    >
      <li>
        <Disclosure
          buttonClass={[pageStyles.disclosureButton, styles.groupButton]}
          label={label()}
        >
          {(opened) => (
            <Show when={opened()}>
              <Notes />
            </Show>
          )}
        </Disclosure>
      </li>
    </Show>
  );
}

/** The findings of one table card or column, which already says its place. */
export function CardFindings(props: {
  issues: readonly ValidationIssue[];
  raw: string | null;
  omitPlace: readonly ("variable" | "table" | "period")[];
  class?: string;
}) {
  return (
    <Show when={props.issues.length > 0}>
      <ul class={props.class}>
        <For each={findingRows(props.issues)} keyed={(row) => row.key}>
          {(row) => (
            <Show
              when={row().issues.length > 1}
              fallback={
                <LocatedIssue
                  issue={row().issues[0]}
                  raw={props.raw}
                  omitPlace={props.omitPlace}
                  onCard
                />
              }
            >
              <QualityNoteGroup issues={row().issues} raw={props.raw} />
            </Show>
          )}
        </For>
      </ul>
    </Show>
  );
}
