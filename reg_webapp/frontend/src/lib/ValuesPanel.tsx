import { type Accessor, createMemo, createSignal, For, Show } from "solid-js";
import { type FileOf, variableColumns } from "./add_columns";
import {
  type CatalogSegment,
  type FamilyRow,
  getValueFamilies,
  type ValueFamily,
} from "./api";
import pageStyles from "./CatalogNodeView.module.css";
import { SMALL_VALUE_SET } from "./catalog";
import {
  catalogLastDate,
  catalogPeriodRuns,
  periodsLess,
  segmentYears,
} from "./catalog_period";
import type { CoverageSubject } from "./coverage_model";
import { createResource } from "./reactive";
import { foldIdentity } from "./reg_core";
import { Button } from "./ui/Button";
import { Disclosure } from "./ui/Disclosure";
import { Panel } from "./ui/Panel";
import { Skeleton } from "./ui/Skeleton";
import { StatusRow } from "./ui/StatusRow";
import { FamilyCodes, PAGE_SIZE, ValueSetCodes } from "./ValueSetCodes";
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
  /** The value set's. */
  hash: string;
  table: string;
  column: string;
  file: string;
  period: CatalogSegment["period"];
}

/** Where each of the page's value sets is used, by its hash. */
function usesBySet(
  segments: readonly CatalogSegment[],
  fileOf: FileOf,
): Map<string, Use[]> {
  const sets = new Map<string, Use[]>();
  // A column reads as the drawing spells it, whichever of its rows a tag covers.
  const spellings = new Map(
    variableColumns(segments).flatMap(({ spelling, segments: own }) =>
      own.map((segment) => [segment, spelling]),
    ),
  );
  for (const segment of segments) {
    const { value_set: valueSet, table, period } = segment;
    if (!valueSet) continue;
    const uses = sets.get(valueSet.hash) ?? [];
    sets.set(valueSet.hash, uses);
    uses.push({
      hash: valueSet.hash,
      table,
      column: spellings.get(segment) ?? segment.column,
      file: fileOf(segment),
      period,
    });
  }
  return sets;
}

/** Where the lists of `family` are used. */
const familyUses = (
  family: ValueFamily,
  sets: ReadonlyMap<string, Use[]>,
): Use[] => family.value_sets.flatMap((set) => sets.get(set.hash) ?? []);

/** Sorts by the last day, then by the last day a use starts. */
const latest = (uses: readonly Use[]): string =>
  [
    uses.map((use) => use.period.end ?? "9999-12-31"),
    uses.map((use) => use.period.start ?? "0001-01-01"),
  ]
    .map((days) => days.sort().at(-1))
    .join();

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
function scope(uses: readonly Use[], exactDates = false) {
  const span = (own: readonly Use[]) =>
    exactDates
      ? [
          ...new Set(
            own.map(
              ({ period }) =>
                `${period.start ?? "…"}–${catalogLastDate(period) ?? "…"}`,
            ),
          ),
        ].join(", ")
      : years(own);
  const columns = by(uses, (use) => foldIdentity(use.column)).flatMap(
    ([, column]) =>
      // The column's files by their years.
      by(
        by(column, (use) => use.file),
        ([, file]) => span(file),
      ).flatMap(([span, files]) => {
        const name = column[0].column;
        const named = files.flatMap(([file]) => (file ? [file] : []));
        const entry = { name, years: span };
        return [
          ...(named.length < files.length ? [{ ...entry, files: "" }] : []),
          ...(named.length ? [{ ...entry, files: named.join("; ") }] : []),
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

/** A period widened to what its years claim: whole calendar years, but a school
 * year span (1 July to 30 June) reads as school years and stays. */
function claimed({ start, end }: Use["period"]): Use["period"] {
  if (start?.endsWith("-07-01") && end?.endsWith("-07-01"))
    return { start, end };
  const last = catalogLastDate({ start, end });
  return {
    start: start && `${start.slice(0, 4)}-01-01`,
    end: last && `${Number(last.slice(0, 4)) + 1}-01-01`,
  };
}

/** Whether a year of a use in `uses` is one of a use in `others`. */
function shareYears(uses: readonly Use[], others: readonly Use[]): boolean {
  const periods = uses.map((use) => claimed(use.period));
  const left = periodsLess(
    periods,
    others.map((use) => claimed(use.period)),
  );
  return JSON.stringify(left) !== JSON.stringify(periods);
}

/** Where a merged row holds within its family, claiming no more than holds. */
type Held =
  | { years: string }
  | { names: string[]; mono: boolean }
  | { scopes: { table: string | null; uses: Use[] }[]; exactDates?: boolean };

/** The years of `part`, else its tables, columns or files, whichever alone tells
 * it from the rest; else each column's years by table, with exact dates where
 * different lists share the displayed years. Null
 * for a row that holds everywhere. */
function heldIn(
  part: readonly Use[],
  whole: readonly Use[],
  tableName: (table: string) => string,
): Held | null {
  const own = new Set(part);
  const rest = whole.filter((use) => !own.has(use));
  if (rest.length === 0) return null;
  if (!shareYears(part, rest) && years(part)) return { years: years(part) };
  const dimensions: {
    of: (use: Use) => string;
    name: (use: Use) => string;
    mono: boolean;
  }[] = [
    { of: (u) => u.table, name: (u) => tableName(u.table), mono: false },
    { of: (u) => foldIdentity(u.column), name: (u) => u.column, mono: true },
    { of: (u) => u.file, name: (u) => u.file, mono: false },
  ];
  for (const { of, name, mono } of dimensions) {
    const values = new Set(part.map(of));
    if (!values.has("") && rest.every((use) => !values.has(of(use))))
      return {
        names: by(part, of).map(([, uses]) => name(uses[0])),
        mono,
      };
  }
  const exact = (key: (use: Use) => string) =>
    part.every(
      (use) =>
        !shareYears(
          [use],
          rest.filter((other) => key(other) === key(use)),
        ),
    );
  const column = (use: Use) =>
    JSON.stringify([foldIdentity(use.column), use.file]);
  if (exact(column)) return { scopes: [{ table: null, uses: [...part] }] };
  const byTable = by(part, (use) => use.table);
  return {
    scopes: byTable.map(([table, uses]) => ({
      table:
        byTable.length > 1 || new Set(whole.map((use) => use.table)).size > 1
          ? tableName(table)
          : null,
      uses,
    })),
    exactDates: !exact((use) => JSON.stringify([use.table, column(use)])),
  };
}

/** What the cells of a variable's or a group's columns can hold (DESIGN.md →
 * Values): how a date is written and its special values, then one code table
 * per family of value sets that are versions of one another, as `values` groups
 * them. A table of at most `SMALL_VALUE_SET` rows opens at once. */
export function ValuesPanel(props: {
  columns: readonly CoverageSubject[];
  names: ReadonlyMap<string, string>;
  fileOf: FileOf;
}) {
  const segments = createMemo(() =>
    props.columns.flatMap((column) => column.segments),
  );
  const uses = createMemo(() => usesBySet(segments(), props.fileOf));
  /** Oldest first: a code with two labels reads them in the order they held. */
  const hashes = createMemo(() =>
    [...uses()]
      .sort(([, a], [, b]) => latest(a).localeCompare(latest(b)))
      .map(([hash]) => hash),
  );
  const [attempt, setAttempt] = createSignal(0);
  const read = createResource(
    () => (hashes().length ? JSON.stringify([attempt(), ...hashes()]) : null),
    (signal, key) => {
      const [, ...asked] = JSON.parse(key);
      return getValueFamilies(asked, { limit: PAGE_SIZE }, { signal });
    },
  );
  const usesOf = (family: ValueFamily) => familyUses(family, uses());
  const families = createMemo(() => {
    const sets = uses();
    return [...(read().data ?? [])].sort((a, b) =>
      latest(familyUses(b, sets)).localeCompare(latest(familyUses(a, sets))),
    );
  });
  const formats = createMemo(() => dateFormats(props.columns));
  const specials = createMemo(() => specialValues(props.columns));
  const dated = () => formats().length > 0 || specials().length > 0;
  /** The page's tables: a list names its own only where there are several. */
  const tables = createMemo(
    () => new Set(segments().map((segment) => segment.table)),
  );
  /** The one family, where it is the whole of the page's values: no heading, and
   * its columns and years only where they are not all of the page's. */
  const only = () => (families().length === 1 ? families()[0] : null);
  const familyProps = (family: ValueFamily) => ({
    family,
    uses: usesOf(family),
    names: props.names,
    tables: tables().size,
  });
  return (
    <Show when={dated() || hashes().length > 0}>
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
        <Show when={read().loading}>
          <div aria-busy="true">
            <Skeleton count={3} />
          </div>
        </Show>
        <Show when={read().error}>
          {(error) => (
            <StatusRow tone="error" live="alert">
              {`Codes did not load (${error()}). `}
              <Button onPress={() => setAttempt((n) => n + 1)}>Retry</Button>
            </StatusRow>
          )}
        </Show>
        <Show
          when={only()}
          fallback={
            <For
              each={families()}
              keyed={(family) =>
                family.value_sets.map((set) => set.hash).join()
              }
            >
              {(family) => <FamilyEntry {...familyProps(family())} />}
            </For>
          }
        >
          {(family) => (
            <OnlyFamily
              {...familyProps(family())}
              everywhere={usesOf(family()).length === segments().length}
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

interface FamilyProps {
  family: ValueFamily;
  /** Where the family's lists are used. */
  uses: Use[];
  names: ReadonlyMap<string, string>;
  /** How many tables the page's columns are in. */
  tables: number;
}

/** A hierarchical set is a family of its own, browsed level by level. */
const hierarchy = (family: ValueFamily) =>
  family.value_sets.find((set) => set.hierarchical);

/** The rows shown once opened: what decides whether it opens at once. */
const rowCount = (family: ValueFamily) =>
  hierarchy(family) ? family.codes : family.total;

/** The source names of a family's lists, each once. */
const sourceNames = (family: ValueFamily) => [
  ...new Set(family.value_sets.flatMap((set) => set.names)),
];

/** A family among several, under a heading that opens and closes it: its
 * shortest source name, its number of codes, and its columns and years. */
function FamilyEntry(props: FamilyProps) {
  const sources = () => sourceNames(props.family);
  const longScope = () => scope(props.uses).length > 4;
  const name = () =>
    sources().toSorted((a, b) => a.length - b.length)[0] ?? "Unnamed value set";
  return (
    <Disclosure
      class={styles.entry}
      headingClass={pageStyles.disclosureHeading}
      buttonClass={pageStyles.disclosureButton}
      defaultOpen={rowCount(props.family) <= SMALL_VALUE_SET}
      label={
        <span class={styles.heading}>
          <span class={styles.name}>{name()}</span>{" "}
          <span class={styles.count}>{codeCount(props.family)}</span>{" "}
          <Show when={!longScope()}>
            <Scope uses={props.uses} />
          </Show>
        </span>
      }
    >
      {(opened) => (
        <FamilyBody
          {...props}
          opened={opened()}
          // The heading says a lone name.
          sources={sources().length > 1 ? sources() : []}
          context
          scopeDetails={longScope()}
        />
      )}
    </Disclosure>
  );
}

/** The page's only family: its codes, or a button that shows a large one. */
function OnlyFamily(props: FamilyProps & { everywhere: boolean }) {
  const body = (opened: Accessor<boolean>) => (
    <FamilyBody
      {...props}
      opened={opened()}
      sources={sourceNames(props.family)}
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
      when={rowCount(props.family) > SMALL_VALUE_SET}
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
        label={<span>{`Show ${codeCount(props.family)}`}</span>}
        beside={where()}
      >
        {(opened) => body(opened)}
      </Disclosure>
    </Show>
  );
}

const codeCount = (family: ValueFamily) =>
  `${family.codes} ${family.codes === 1 ? "code" : "codes"}`;

/** The columns and years of some uses, muted; a run never wraps inside. */
function Scope(props: { uses: readonly Use[]; exactDates?: boolean }) {
  const parts = () => scope(props.uses, props.exactDates);
  return (
    <span class={styles.scope}>
      <For each={parts()} keyed={false}>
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

/** The tables of a family: a name alone where the table has all of the family's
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
  const contents = () => (
    <div class={styles.muted}>
      <Show
        when={entries().some((entry) => entry.uses)}
        fallback={
          <p>{`${label()}: ${entries()
            .map((entry) => entry.names)
            .join("; ")}`}</p>
        }
      >
        <Show when={tables().length <= 4}>
          <p>{`${label()}:`}</p>
        </Show>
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
  return (
    <Show when={tables().length > 4} fallback={contents()}>
      <Disclosure buttonClass={styles.contextButton} label={label()}>
        {() => contents()}
      </Disclosure>
    </Show>
  );
}

/** The tag of a merged row that does not hold everywhere in its family. */
function RowWhere(props: { held: Held | null }) {
  return (
    <Show when={props.held} keyed>
      {(held) => {
        const content = () =>
          "years" in held ? (
            <Runs years={held.years} />
          ) : "names" in held ? (
            held.mono ? (
              <code>{held.names.join(", ")}</code>
            ) : (
              held.names.join("; ")
            )
          ) : (
            <For each={held.scopes} keyed={false}>
              {(part, i) => (
                <>
                  {i > 0 ? "; " : ""}
                  {part().table ? `${part().table}: ` : ""}
                  <Scope uses={part().uses} exactDates={held.exactDates} />
                </>
              )}
            </For>
          );
        const length =
          "years" in held
            ? held.years.length
            : "names" in held
              ? held.names.join("; ").length
              : held.scopes.reduce(
                  (n, part) =>
                    n +
                    scope(part.uses, held.exactDates).reduce(
                      (size, own) =>
                        size +
                        [part.table, own.files, ...own.columns, own.years].join(
                          " ",
                        ).length,
                      0,
                    ),
                  0,
                );
        return (
          <div class={codeStyles.where}>
            <Show
              when={length > 160 || ("names" in held && held.names.length > 4)}
              fallback={content()}
            >
              <Disclosure
                buttonClass={[styles.contextButton, codeStyles.whereButton]}
                label="Where used"
              >
                {() => content()}
              </Disclosure>
            </Show>
          </div>
        );
      }}
    </Show>
  );
}

/** A family opened: its tables where the page has several, what differs, its
 * codes, then its other source names. */
function FamilyBody(
  props: FamilyProps & {
    opened: boolean;
    sources: readonly string[];
    context: boolean;
    scopeDetails?: boolean;
  },
) {
  const tableName = (table: string) =>
    props.names.get(table) ?? "Table name unavailable";
  const differs = () => {
    const { differing, codes } = props.family;
    return differing === codes
      ? `All ${codeCount(props.family)} ${codes === 1 ? "differs" : "differ"}; each row says where.`
      : `${differing} of ${codeCount(props.family)} ${differing === 1 ? "differs; that row" : "differ; those rows"} ${differing === 1 ? "says" : "say"} where.`;
  };
  const bySet = createMemo(() => new Map(by(props.uses, (use) => use.hash)));
  const where = (row: FamilyRow) => (
    <RowWhere
      held={heldIn(
        row.value_sets.flatMap(
          (at) => bySet().get(props.family.value_sets[at].hash) ?? [],
        ),
        props.uses,
        tableName,
      )}
    />
  );
  return (
    <div class={styles.body}>
      <Show when={props.scopeDetails}>
        <Disclosure
          buttonClass={styles.contextButton}
          label="Columns and years"
        >
          {() => <Scope uses={props.uses} />}
        </Disclosure>
      </Show>
      <Show when={props.context && props.tables > 1}>
        <Tables uses={props.uses} names={props.names} />
      </Show>
      <Show when={props.opened}>
        <Show
          when={hierarchy(props.family)}
          fallback={
            <>
              <Show when={props.family.differing > 0}>
                <p class={styles.muted}>{differs()}</p>
              </Show>
              <FamilyCodes family={props.family} where={where} />
            </>
          }
        >
          {(set) => (
            <ValueSetCodes
              subject={{ value_set: set().hash }}
              valueSet={set()}
            />
          )}
        </Show>
      </Show>
      <Show when={props.sources.length > 0}>
        <Show
          when={props.sources.length > 4}
          fallback={
            <p class={styles.muted}>
              {`${props.sources.length === 1 ? "Source name" : "Source names"}: ${props.sources.join("; ")}`}
            </p>
          }
        >
          <Disclosure buttonClass={styles.contextButton} label="Source names">
            {() => (
              <ul class={[pageStyles.plainList, styles.muted]}>
                <For each={props.sources}>{(name) => <li>{name}</li>}</For>
              </ul>
            )}
          </Disclosure>
        </Show>
      </Show>
    </div>
  );
}
