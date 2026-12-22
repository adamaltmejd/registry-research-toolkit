import type { JSX } from "@solidjs/web";
import { For, Show } from "solid-js";
import type { CatalogSegment } from "./api";
import pageStyles from "./CatalogNodeView.module.css";
import { catalogHref } from "./catalog";
import { segmentYears } from "./catalog_period";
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

/** Each column as a date fact names it: its lane title, and where two members
 * share one, the lane's second line too. */
function memberNames(columns: readonly CoverageSubject[]): string[] {
  const titles = columns.map((column) => column.lane?.name ?? column.name);
  return titles.map((title, i) => {
    const sub = columns[i].lane?.sub?.text;
    return sub && titles.indexOf(title) !== titles.lastIndexOf(title)
      ? `${title} (${sub})`
      : title;
  });
}

/** The group members a date fact is limited to, on their own line. */
function OnlyIn(props: { names: readonly string[] }) {
  return <span class={styles.members}>Only in {props.names.join("; ")}</span>;
}

/** How dates held as text or a number are written. On a variable's page the
 * years follow where only some rows state a format. On a group page the members
 * that write it are named unless all do in every row, since years pooled over
 * members would not say which one. */
function dateFormatFacts(
  columns: readonly CoverageSubject[],
  names: readonly string[],
): Definition[] {
  const formats = new Map<string, { name: string; years: string | null }[]>();
  columns.forEach((column, i) => {
    const { groups } = groupFact(column.segments, (row) =>
      row.date_encoding
        ? { key: DATE_FORMATS[row.date_encoding], value: null }
        : null,
    );
    for (const [format, { segments }] of groups) {
      const stating = formats.get(format) ?? [];
      stating.push({
        name: names[i],
        years:
          segments.length < column.segments.length
            ? segmentYears(segments)
            : null,
      });
      formats.set(format, stating);
    }
  });
  if (formats.size === 0) return [];
  return [
    {
      term: "Date format",
      value: (
        <ul class={pageStyles.plainList}>
          <For each={[...formats]}>
            {([format, stating]) => (
              <li>
                <code class={styles.code}>{format}</code>{" "}
                <Show
                  when={columns.length > 1}
                  fallback={
                    <span class={styles.years}>{stating[0].years}</span>
                  }
                >
                  <Show
                    when={
                      stating.length < columns.length ||
                      stating.some((member) => member.years)
                    }
                  >
                    <OnlyIn
                      names={stating.map(({ name, years }) =>
                        years ? `${name} ${years}` : name,
                      )}
                    />
                  </Show>
                </Show>
              </li>
            )}
          </For>
        </ul>
      ),
    },
  ];
}

/** The values a date may hold in place of a date, each once. A column's list is
 * the same on every one of its rows, so it has no years; a value that not every
 * member of a group states names those that do. */
function specialValueFacts(
  columns: readonly CoverageSubject[],
  names: readonly string[],
): Definition[] {
  const values = new Map<
    string,
    { code: string; label?: string; names: string[] }
  >();
  columns.forEach((column, i) => {
    for (const { code, label } of column.segments[0]?.special_values ?? []) {
      const key = JSON.stringify([code, label]);
      const value = values.get(key) ?? { code, label, names: [] };
      value.names.push(names[i]);
      values.set(key, value);
    }
  });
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
                  <Show when={value.names.length < columns.length}>
                    <OnlyIn names={value.names} />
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
  const names = memberNames(columns);
  return [
    ...dateFormatFacts(columns, names),
    ...specialValueFacts(columns, names),
  ];
}
