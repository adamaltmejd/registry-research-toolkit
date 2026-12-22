import { type Accessor, createMemo, For, Show } from "solid-js";
import type { FileOf } from "./add_columns";
import type { CatalogSegment, ValueSetRef } from "./api";
import pageStyles from "./CatalogNodeView.module.css";
import { SMALL_VALUE_SET } from "./catalog";
import { catalogPeriodRuns, periodsLess, segmentYears } from "./catalog_period";
import type { CoverageSubject } from "./coverage_model";
import { foldIdentity } from "./reg_core";
import { Disclosure } from "./ui/Disclosure";
import { Panel } from "./ui/Panel";
import { ValueSetCodes } from "./ValueSetCodes";
import codeStyles from "./ValueSetCodes.module.css";
import styles from "./ValuesPanel.module.css";
import { groupFact } from "./variable_facts";

/** How each stated date encoding reads on screen. */
const DATE_FORMATS: Record<
  NonNullable<CatalogSegment["date_encoding"]>,
  string
> = {
  yyyymmdd: "YYYYMMDD",
  date: "YYYY-MM-DD",
  yyyymm: "YYYYMM",
  year: "YYYY",
};

interface DateFormat {
  format: string;
  /** Where it applies, unless every row states it: years, or that it is not
   * all of them. */
  limit: string | null;
}

/** How dates held as text or a number are written. A format stands alone only
 * when every row states it. Else a variable's page gives its years where no
 * other row shares them; otherwise, and always on a group page, where pooled
 * years would not say which member, it only says that the format is not all. */
function dateFormats(columns: readonly CoverageSubject[]): DateFormat[] {
  const segments = columns.flatMap((column) => column.segments);
  const { groups, unstated } = groupFact(segments, (row) =>
    row.date_encoding
      ? { key: DATE_FORMATS[row.date_encoding], value: null }
      : null,
  );
  if (groups.length === 1 && !unstated)
    return [{ format: groups[0][0], limit: null }];
  const group = columns.length > 1;
  /** Whether the years of the rows stating a format are true of it. */
  const dated = (stating: readonly CatalogSegment[]) => {
    const periods = stating.map((row) => row.period);
    const others = segments
      .filter((row) => row.date_encoding !== stating[0].date_encoding)
      .map((row) => row.period);
    // Unchanged when no other row shares a day; an undated one shares all.
    return (
      JSON.stringify(periodsLess(periods, others)) === JSON.stringify(periods)
    );
  };
  return groups.map(([format, { segments: stating }]) => ({
    format,
    limit:
      !group && dated(stating)
        ? segmentYears(stating)
        : `Not in all ${group ? "variables" : "tables"} or years`,
  }));
}

interface SpecialValue {
  code: string;
  label?: string;
  /** The members that state it. */
  members: CoverageSubject[];
}

/** The values a date may hold in place of a date, each once. A column's list is
 * the same on every one of its rows, so it has no years. */
function specialValues(columns: readonly CoverageSubject[]): SpecialValue[] {
  const values = new Map<string, SpecialValue>();
  for (const column of columns) {
    for (const { code, label } of column.segments[0]?.special_values ?? []) {
      const key = JSON.stringify([code, label]);
      const value = values.get(key) ?? { code, label, members: [] };
      value.members.push(column);
      values.set(key, value);
    }
  }
  return [...values.values()];
}

/** One column of one table (and of one of its parallel files) over a period. */
interface Use {
  table: string;
  column: string;
  file: string;
  period: CatalogSegment["period"];
}
interface List {
  valueSet: ValueSetRef;
  uses: Use[];
}

/** One list per distinct hash, the newest first: by its last day, then by the
 * last day it starts. */
function valueLists(
  segments: readonly CatalogSegment[],
  fileOf: FileOf,
): List[] {
  const lists = new Map<string, List>();
  for (const segment of segments) {
    const { value_set: valueSet, table, column, period } = segment;
    if (!valueSet) continue;
    const list = lists.get(valueSet.hash) ?? { valueSet, uses: [] };
    lists.set(valueSet.hash, list);
    list.uses.push({ table, column, file: fileOf(segment), period });
  }
  const latest = (list: List): string =>
    [
      list.uses.map((use) => use.period.end ?? "9999-12-31"),
      list.uses.map((use) => use.period.start ?? "0001-01-01"),
    ]
      .map((days) => days.sort().at(-1))
      .join();
  return [...lists.values()].sort((a, b) => latest(b).localeCompare(latest(a)));
}

/** `items` by `key`, in first-seen order. */
function by<T>(items: readonly T[], key: (item: T) => string): [string, T[]][] {
  const groups = new Map<string, T[]>();
  for (const item of items)
    groups.set(key(item), [...(groups.get(key(item)) ?? []), item]);
  return [...groups];
}

/** The uses' years, "" for a timeless table's. */
const years = (uses: readonly Use[]) =>
  catalogPeriodRuns(uses.map((use) => use.period)) ?? "";

/** A list's columns and years, for its heading: the columns with the same years
 * in the same parallel files stand together, so no column or file is given
 * another's years. `files` is "" for columns in no named file. */
function scope(uses: readonly Use[]) {
  const columns = by(uses, (use) => foldIdentity(use.column)).flatMap(
    ([, column]) =>
      // The column's files by their years.
      by(
        by(column, (use) => use.file),
        ([, file]) => years(file),
      ).flatMap(([span, files]) => {
        const name = column[0].column;
        const named = files.flatMap(([file]) => (file ? [file] : []));
        const entry = { name, years: span };
        return [
          ...(named.length < files.length ? [{ ...entry, files: "" }] : []),
          ...(named.length ? [{ ...entry, files: named.join(", ") }] : []),
        ];
      }),
  );
  return by(columns, (column) =>
    JSON.stringify([column.files, column.years]),
  ).map(([, same]) => ({
    files: same[0].files,
    columns: same.map((column) => column.name),
    years: same[0].years,
  }));
}

/** Equal for uses of the same columns, files and years, in any order. */
const scopeKey = (uses: readonly Use[]) =>
  JSON.stringify(
    scope(uses)
      .map((part) =>
        JSON.stringify([
          part.files,
          part.columns.map(foldIdentity).sort(),
          part.years,
        ]),
      )
      .sort(),
  );

/** What the cells of a variable's or a group's columns can hold (DESIGN.md →
 * Values): how a date is written and its special values, then one code list
 * per value set. A list of at most `SMALL_VALUE_SET` codes opens at once; a
 * larger one reads its codes when opened (#2320). */
export function ValuesPanel(props: {
  columns: readonly CoverageSubject[];
  names: ReadonlyMap<string, string>;
  fileOf: FileOf;
}) {
  const segments = createMemo(() =>
    props.columns.flatMap((column) => column.segments),
  );
  const lists = createMemo(() => valueLists(segments(), props.fileOf));
  const formats = createMemo(() => dateFormats(props.columns));
  const specials = createMemo(() => specialValues(props.columns));
  const dated = () => formats().length > 0 || specials().length > 0;
  /** The page's tables: a list names its own only where there are several. */
  const tables = createMemo(
    () => new Set(segments().map((segment) => segment.table)),
  );
  /** The one list, where it is the whole of the page's values: no heading, and
   * its columns and years only where they are not all of the page's. */
  const only = () => (lists().length === 1 ? lists()[0] : null);
  const listProps = (list: List) => ({
    ...list,
    names: props.names,
    tables: tables().size,
  });
  return (
    <Show when={dated() || lists().length > 0}>
      <Panel title={<span class={styles.panelTitle}>Values</span>}>
        <Show when={dated()}>
          <div class={styles.dates}>
            <For each={formats()} keyed={false}>
              {(entry) => (
                <p>
                  Dates written{" "}
                  <code class={styles.pattern}>{entry().format}</code>
                  <Show when={entry().limit}>
                    {(limit) => <span class={styles.muted}> {limit()}</span>}
                  </Show>
                </p>
              )}
            </For>
            <Show when={specials().length > 0}>
              <ul class={pageStyles.plainList} aria-label="Special values">
                <For each={specials()} keyed={false}>
                  {(value) => (
                    <li class={codeStyles.row}>
                      <code class={codeStyles.code}>{value().code}</code>
                      <span class={codeStyles.label}>
                        {value().label}
                        <Show
                          when={value().members.length < props.columns.length}
                        >
                          <OnlyIn
                            members={value().members}
                            of={props.columns}
                          />
                        </Show>
                      </span>
                    </li>
                  )}
                </For>
              </ul>
            </Show>
          </div>
        </Show>
        <Show
          when={only()}
          fallback={
            <For each={lists()} keyed={(list) => list.valueSet.hash}>
              {(list) => <ListEntry {...listProps(list())} />}
            </For>
          }
        >
          {(list) => (
            <OnlyList
              {...listProps(list())}
              everywhere={list().uses.length === segments().length}
            />
          )}
        </Show>
      </Panel>
    </Show>
  );
}

/** The group members a special value is limited to, on their own line. Two
 * members with one title add the lane's second line, a column name in mono. */
function OnlyIn(props: {
  members: readonly CoverageSubject[];
  of: readonly CoverageSubject[];
}) {
  const title = (column: CoverageSubject) => column.lane?.name ?? column.name;
  const second = (column: CoverageSubject) =>
    props.of.filter((other) => title(other) === title(column)).length > 1
      ? column.lane?.sub
      : null;
  return (
    <span class={codeStyles.note}>
      Only in{" "}
      <For each={props.members}>
        {(column, index) => (
          <>
            {index() > 0 ? "; " : ""}
            {title(column)}
            <Show when={second(column)}>
              {(line) => (
                <>
                  {" ("}
                  <Show when={line().mono} fallback={line().text}>
                    <code>{line().text}</code>
                  </Show>
                  {")"}
                </>
              )}
            </Show>
          </>
        )}
      </For>
    </span>
  );
}

interface ListProps extends List {
  names: ReadonlyMap<string, string>;
  /** How many tables the page's columns are in. */
  tables: number;
}

/** A list among several, under a heading that opens and closes it: its shortest
 * source name, its number of codes, and its columns and years. */
function ListEntry(props: ListProps) {
  const name = () =>
    props.valueSet.names.toSorted((a, b) => a.length - b.length)[0] ??
    "Unnamed value set";
  return (
    <Disclosure
      class={styles.entry}
      headingClass={pageStyles.disclosureHeading}
      buttonClass={pageStyles.disclosureButton}
      defaultOpen={props.valueSet.n_items <= SMALL_VALUE_SET}
      label={
        <span class={styles.heading}>
          <span class={styles.name}>{name()}</span>{" "}
          <span class={styles.count}>{codeCount(props.valueSet)}</span>{" "}
          <Scope uses={props.uses} />
        </span>
      }
    >
      {(opened) => (
        <ListBody
          {...props}
          opened={opened()}
          // The heading says a lone name.
          sources={props.valueSet.names.length > 1 ? props.valueSet.names : []}
          context
        />
      )}
    </Disclosure>
  );
}

/** The page's only list: its codes, or a button that shows a large one. */
function OnlyList(props: ListProps & { everywhere: boolean }) {
  const body = (opened: Accessor<boolean>) => (
    <ListBody
      {...props}
      opened={opened()}
      sources={props.valueSet.names}
      context={!props.everywhere}
    />
  );
  const where = () => (
    <Show when={!props.everywhere}>
      <p class={styles.only}>
        <Scope uses={props.uses} />
      </p>
    </Show>
  );
  return (
    <Show
      when={props.valueSet.n_items > SMALL_VALUE_SET}
      fallback={
        <>
          {where()}
          {body(() => true)}
        </>
      }
    >
      <Disclosure
        class={styles.entry}
        headingClass={pageStyles.disclosureHeading}
        buttonClass={pageStyles.disclosureButton}
        label={<span>{`Show ${codeCount(props.valueSet)}`}</span>}
        beside={where()}
      >
        {(opened) => body(opened)}
      </Disclosure>
    </Show>
  );
}

const codeCount = (valueSet: ValueSetRef) =>
  `${valueSet.n_items} ${valueSet.n_items === 1 ? "code" : "codes"}`;

/** The columns and years of a list, muted; a run of years never wraps inside. */
function Scope(props: { uses: readonly Use[] }) {
  return (
    <span class={styles.scope}>
      <For each={scope(props.uses)} keyed={false}>
        {(part, i) => (
          <>
            {i > 0 ? "; " : ""}
            {part().files ? `${part().files}: ` : ""}
            <code>{part().columns.join(", ")}</code>{" "}
            <Runs years={part().years} />
          </>
        )}
      </For>
    </span>
  );
}

function Runs(props: { years: string }) {
  return (
    <For each={props.years.split(", ")} keyed={false}>
      {(run, i) => (
        <>
          {i > 0 ? ", " : ""}
          <span class={styles.run}>{run()}</span>
        </>
      )}
    </For>
  );
}

/** The tables of a list: a name alone where the table has all of the list's
 * columns, files and years, else with its own; tables with the same stand
 * together. */
function Tables(props: {
  uses: readonly Use[];
  names: ReadonlyMap<string, string>;
}) {
  const tables = () => by(props.uses, (use) => use.table);
  const entries = () => {
    const whole = scopeKey(props.uses);
    return by(tables(), ([, uses]) => {
      const own = scopeKey(uses);
      return own === whole ? "" : own;
    }).map(([own, same]) => ({
      names: same
        .map(([table]) => props.names.get(table) ?? "Table name unavailable")
        .join("; "),
      uses: own ? same[0][1] : null,
    }));
  };
  const label = () => (tables().length === 1 ? "Table" : "Tables");
  return (
    <div class={styles.muted}>
      <Show
        when={entries().some((entry) => entry.uses)}
        fallback={
          <p>{`${label()}: ${entries()
            .map((entry) => entry.names)
            .join("; ")}`}</p>
        }
      >
        <p>{`${label()}:`}</p>
        <ul class={pageStyles.plainList}>
          <For each={entries()} keyed={false}>
            {(entry) => (
              <li>
                {entry().names}
                <Show when={entry().uses}>
                  {(uses) => (
                    <>
                      : <Scope uses={uses()} />
                    </>
                  )}
                </Show>
              </li>
            )}
          </For>
        </ul>
      </Show>
    </div>
  );
}

/** A list opened: its tables where the page has several, its codes, then its
 * other source names. */
function ListBody(
  props: ListProps & {
    opened: boolean;
    sources: readonly string[];
    context: boolean;
  },
) {
  return (
    <div class={styles.body}>
      <Show when={props.context && props.tables > 1}>
        <Tables uses={props.uses} names={props.names} />
      </Show>
      <Show when={props.opened}>
        <ValueSetCodes
          subject={{ value_set: props.valueSet.hash }}
          valueSet={props.valueSet}
        />
      </Show>
      <Show when={props.sources.length > 0}>
        <p class={styles.muted}>
          {`${props.sources.length === 1 ? "Source name" : "Source names"}: ${props.sources.join("; ")}`}
        </p>
      </Show>
    </div>
  );
}
