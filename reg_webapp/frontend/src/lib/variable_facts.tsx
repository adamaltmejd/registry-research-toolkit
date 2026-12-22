import type { JSX } from "@solidjs/web";
import { For, Show } from "solid-js";
import type { CatalogSegment } from "./api";
import pageStyles from "./CatalogNodeView.module.css";
import { catalogHref } from "./catalog";
import { periodsLess, segmentYears } from "./catalog_period";
import type { CoverageSubject } from "./coverage_model";
import type { Definition } from "./ui/Definitions";
import { type ColumnType, isColumnType, TypePill } from "./ui/TypePill";
import styles from "./variable_facts.module.css";

/** One fact of a segment, keyed so equal values group; null when the catalog
 * does not state it, or states "no" for a fact shown only when yes, so the
 * row is left out rather than printed as "Not stated" or "No". */
type SegmentFact<T> = { key: string; value: T } | null;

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

/** A classification version's family, by the version's ref: its name is the
 * server's, from the classifications list. */
export type ClassFamilies = ReadonlyMap<string, { fqid: string; name: string }>;

const facts = (
  families: ClassFamilies,
): readonly {
  term: string;
  of: (row: CatalogSegment) => SegmentFact<() => JSX.Element>;
}[] => [
  // An identifier shows as the Identifier type pill, so it has no row here.
  {
    term: "Sensitive",
    of: (row) => (row.sensitive ? { key: "yes", value: () => "Yes" } : null),
  },
  // The codes themselves have their own section; only the classification
  // they code is a fact here: its family once, whose page lists the versions
  // (#2319), else the version, by the name the server serves (never derived
  // from a ref; a row without one states no fact).
  {
    term: "Classification",
    of: (row) => {
      if (!row.classification) return null;
      const family = families.get(row.classification);
      const [ref, name] = family
        ? [family.fqid, family.name]
        : [row.classification, row.classification_name];
      return name
        ? {
            key: ref,
            value: () => (
              <a class="link" href={catalogHref(ref)}>
                {name}
              </a>
            ),
          }
        : null;
    },
  },
];

/** The segments grouped by one fact's value, in first-seen order, and
 * whether any segment leaves it unstated. */
export function groupFact<T>(
  segments: readonly CatalogSegment[],
  of: (row: CatalogSegment) => SegmentFact<T>,
) {
  const groups = new Map<string, { value: T; segments: CatalogSegment[] }>();
  let unstated = false;
  for (const segment of segments) {
    const fact = of(segment);
    if (!fact) {
      unstated = true;
      continue;
    }
    const group = groups.get(fact.key) ?? { value: fact.value, segments: [] };
    group.segments.push(segment);
    groups.set(fact.key, group);
  }
  return { groups: [...groups], unstated };
}

/** A fact's years, muted, as a fact that differs by period lists them. */
export function FactYears(props: { segments: readonly CatalogSegment[] }) {
  return <span class={styles.years}>{segmentYears(props.segments)}</span>;
}

/** A segment's type as the catalog states it, or null where it states none (no
 * pill). An identifier column shows as Identifier whatever it is stored as
 * (maintainer 2026-11-04: an identifier is its Type pill). */
function segmentType(segment: CatalogSegment): ColumnType | null {
  if (segment.identifier === true) return "identifier";
  return isColumnType(segment.type) ? segment.type : null;
}

/** One pill per catalog type of the columns, with its years
 * inside only where the type changes over time (maintainer 2026-11-04); a
 * column whose type the catalog does not state adds no pill, but the stated
 * type then carries its years, so it never reads as the whole history. */
export function TypePills(props: { segments: readonly CatalogSegment[] }) {
  const types = () => {
    const { groups, unstated } = groupFact(props.segments, (row) => {
      const type = segmentType(row);
      return type && { key: type, value: type };
    });
    return groups.map(([, { value, segments }]) => ({
      type: value,
      years: groups.length > 1 || unstated ? segmentYears(segments) : undefined,
    }));
  };
  return (
    <For each={types()} keyed={(entry) => entry.type}>
      {(entry) => <TypePill type={entry().type} years={entry().years} />}
    </For>
  );
}

/** The facts of a variable's or a group's segments (DESIGN.md → Detail pane):
 * a fact every segment states alike is one value; one that differs lists each
 * value with its years; a fact no segment states is left out. */
export function segmentFacts(
  segments: readonly CatalogSegment[],
  families: ClassFamilies,
): Definition[] {
  return facts(families).flatMap(({ term, of }) => {
    const { groups, unstated } = groupFact(segments, of);
    if (groups.length === 0) return [];
    if (groups.length === 1 && !unstated)
      return [{ term, value: groups[0][1].value() }];
    return [
      {
        term,
        value: (
          <ul class={pageStyles.plainList}>
            <For each={groups}>
              {([, group]) => (
                <li>
                  {group.value()} <FactYears segments={group.segments} />
                </li>
              )}
            </For>
          </ul>
        ),
      },
    ];
  });
}

/** How dates held as text or a number are written. A format stands alone only
 * when every row states it. Else a variable's page gives its years where no
 * other row shares them; otherwise, and always on a group page, where pooled
 * years would not say which member, it only says that the format is not all. */
function dateFormatFacts(columns: readonly CoverageSubject[]): Definition[] {
  const segments = columns.flatMap((column) => column.segments);
  const { groups, unstated } = groupFact(segments, (row) =>
    row.date_encoding
      ? { key: DATE_FORMATS[row.date_encoding], value: null }
      : null,
  );
  if (groups.length === 0) return [];
  const code = (format: string) => <code class={styles.code}>{format}</code>;
  if (groups.length === 1 && !unstated)
    return [{ term: "Date format", value: code(groups[0][0]) }];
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
  return [
    {
      term: "Date format",
      value: (
        <ul class={pageStyles.plainList}>
          <For each={groups}>
            {([format, { segments: stating }]) => (
              <li>
                {code(format)}{" "}
                <Show
                  when={!group && dated(stating)}
                  fallback={
                    <span class={styles.note}>
                      Not in all {group ? "variables" : "tables"} or years
                    </span>
                  }
                >
                  <FactYears segments={stating} />
                </Show>
              </li>
            )}
          </For>
        </ul>
      ),
    },
  ];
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
    <span class={styles.note}>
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
                    <code class={styles.code}>{line().text}</code>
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

/** The values a date may hold in place of a date, each once. A column's list is
 * the same on every one of its rows, so it has no years; a value that not every
 * member of a group states names those that do. */
function specialValueFacts(columns: readonly CoverageSubject[]): Definition[] {
  const values = new Map<
    string,
    { code: string; label?: string; members: CoverageSubject[] }
  >();
  for (const column of columns) {
    for (const { code, label } of column.segments[0]?.special_values ?? []) {
      const key = JSON.stringify([code, label]);
      const value = values.get(key) ?? { code, label, members: [] };
      value.members.push(column);
      values.set(key, value);
    }
  }
  if (values.size === 0) return [];
  return [
    {
      term: "Special values",
      value: (
        <ul class={pageStyles.plainList}>
          <For each={[...values.values()]}>
            {(value) => (
              <li class={styles.special}>
                <code class={styles.code}>{value.code}</code>
                <span>
                  {value.label}
                  <Show when={value.members.length < columns.length}>
                    <OnlyIn members={value.members} of={columns} />
                  </Show>
                </span>
              </li>
            )}
          </For>
        </ul>
      ),
    },
  ];
}

/** The two facts of a date, over a variable's one column of the drawing or a
 * group's members (DESIGN.md → Detail pane). */
export function dateFacts(columns: readonly CoverageSubject[]): Definition[] {
  return [...dateFormatFacts(columns), ...specialValueFacts(columns)];
}
