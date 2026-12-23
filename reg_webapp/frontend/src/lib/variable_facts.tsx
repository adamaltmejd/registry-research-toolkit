import type { JSX } from "@solidjs/web";
import { For } from "solid-js";
import type { FileOf } from "./add_columns";
import type { CatalogSegment } from "./api";
import pageStyles from "./CatalogNodeView.module.css";
import { catalogHref, svCollator } from "./catalog";
import { segmentYears } from "./catalog_period";
import type { Definition } from "./ui/Definitions";
import { type ColumnType, isColumnType, TypePill } from "./ui/TypePill";
import styles from "./variable_facts.module.css";

/** One fact of a segment, keyed so equal values group; null when the catalog
 * does not state it, or states "no" for a fact shown only when yes, so the
 * row is left out rather than printed as "Not stated" or "No". */
type SegmentFact<T> = { key: string; value: T } | null;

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

/** The years of rows by where they are stated, first delivered first: each
 * table's by name where `all`, the variable's rows, lie in several, and each
 * parallel file's by name. Years stand alone only for a variable in one table
 * without parallel files. */
function placedYears(
  segments: readonly CatalogSegment[],
  all: readonly CatalogSegment[],
  fileOf: FileOf,
) {
  const several = new Set(all.map((row) => row.table)).size > 1;
  const filed = new Set(all.flatMap((row) => (fileOf(row) ? [row.table] : [])));
  const places = new Map<string, CatalogSegment[]>();
  for (const segment of segments) {
    const file = fileOf(segment);
    const table = segment.table_name;
    const place = several
      ? [table, file].filter(Boolean).join(", ")
      : file || (filed.has(segment.table) ? table : "");
    places.set(place, [...(places.get(place) ?? []), segment]);
  }
  const first = (rows: readonly CatalogSegment[]) =>
    rows.map((row) => row.period.start ?? "").sort()[0] ?? "";
  return (
    [...places]
      .sort(
        ([a, x], [b, y]) =>
          first(x).localeCompare(first(y)) || svCollator.compare(a, b),
      )
      // A place or its years can hold commas, so semicolons set them apart.
      .map(([place, rows]) =>
        [place, segmentYears(rows)].filter(Boolean).join(" "),
      )
      .join("; ")
  );
}

/** A fact's years, muted, as a fact that differs by period lists them; named by
 * table and parallel file where `within` is given. */
export function FactYears(props: {
  segments: readonly CatalogSegment[];
  within?: { rows: readonly CatalogSegment[]; fileOf: FileOf };
}) {
  return (
    <span class={[styles.years, props.within && styles.named]}>
      {props.within
        ? placedYears(props.segments, props.within.rows, props.within.fileOf)
        : segmentYears(props.segments)}
    </span>
  );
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
