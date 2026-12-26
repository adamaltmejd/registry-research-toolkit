import type { JSX } from "@solidjs/web";
import { createMemo, For, Show } from "solid-js";
import type { FileOf } from "./add_columns";
import type { CatalogSegment } from "./api";
import pageStyles from "./CatalogNodeView.module.css";
import { catalogHref, svCollator } from "./catalog";
import { catalogLastDate, segmentYears } from "./catalog_period";
import type { CoverageSubject } from "./coverage_model";
import type { Definition } from "./ui/Definitions";
import { Disclosure } from "./ui/Disclosure";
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

/** The years a table's name ends on: a span ("1968-1997"), or an open start
 * ("från 1998-", "fr.o.m. januari 2015", "2017 och senare"). */
const NAMED_YEARS =
  /(\d{4})\s*[-–]\s*(\d{4})?$|(?:fr\.?\s?o\.?\s?m\.?|från och med)\s+(?:januari\s+)?(\d{4})$|(\d{4}) och senare$/i;

/** Whether `name` already says `years`, as `segmentYears` words them. An open
 * start says the years from it that still go on: `latest` is the last year any
 * of the variable's rows reaches, and a year short of it is a later delivery
 * not yet in. */
function nameSays(name: string, years: string, latest: number): boolean {
  const [, from, to, since, after] = NAMED_YEARS.exec(name) ?? [];
  if (to) return years === `${from}–${to}`;
  const start = from ?? since ?? after;
  if (!start) return false;
  if (years === `From ${start}`) return true;
  const [first, last = first] = years.split("–");
  return first === start && Number(last) >= latest - 1;
}

/** Years mid-sentence after a name: "Födda from 1961". */
const afterName = (years: string) =>
  years.replace(/From|Through/g, (word) => word.toLowerCase());

/** The years of rows by where they are stated, first delivered first: each
 * table's by name where `all`, the variable's rows, lie in several, and each
 * parallel file's by name. Years stand alone only for a variable in one table
 * without parallel files, and are left out where the table's name says them. */
function placedYears(
  segments: readonly CatalogSegment[],
  all: readonly CatalogSegment[],
  fileOf: FileOf,
) {
  const several = new Set(all.map((row) => row.table)).size > 1;
  const filed = new Set(all.flatMap((row) => (fileOf(row) ? [row.table] : [])));
  const places = new Map<string, CatalogSegment[]>();
  /** The table name each place opens with, where it names one. */
  const tables = new Map<string, string>();
  const latest = Math.max(
    ...all.map((row) => Number(catalogLastDate(row.period)?.slice(0, 4) ?? 0)),
  );
  for (const segment of segments) {
    const file = fileOf(segment);
    const table = segment.table_name;
    const place = several
      ? [table, file].filter(Boolean).join(", ")
      : file || (filed.has(segment.table) ? table : "");
    if (place && place !== file) tables.set(place, table);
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
      .map(([place, rows]) => {
        const years = segmentYears(rows) ?? "";
        const said = nameSays(tables.get(place) ?? "", years, latest);
        if (!place || said) return place || years;
        return `${place} ${afterName(years)}`;
      })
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

/** What the drawing calls a group's member: its lane's title, with the lane's
 * second line where another of `of` shares the title. */
function memberLines(member: CoverageSubject, of: readonly CoverageSubject[]) {
  const title = (column: CoverageSubject) => column.lane?.name ?? column.name;
  const shared =
    of.filter((other) => title(other) === title(member)).length > 1;
  return {
    title: title(member),
    second: shared ? member.lane?.sub : null,
  };
}

export function MemberName(props: {
  member: CoverageSubject;
  of: readonly CoverageSubject[];
}) {
  const lines = createMemo(() => memberLines(props.member, props.of));
  return (
    <>
      {lines().title}
      <Show when={lines().second}>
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
  );
}

/** "Yes" for a group where only some members are marked sensitive: which, and
 * when. A member is never given another's years. A long list stands behind a
 * disclosure, at the lengths a code's "Where used" does. */
function SomeSensitive(props: {
  marked: readonly CoverageSubject[];
  members: readonly CoverageSubject[];
}) {
  const rows = (member: CoverageSubject) =>
    member.segments.filter((row) => row.sensitive);
  const years = (member: CoverageSubject) =>
    afterName(segmentYears(rows(member)));
  const pooled = () => afterName(segmentYears(props.marked.flatMap(rows)));
  const nameYears = [styles.years, styles.named];
  const long = () =>
    props.marked.length > 4 ||
    props.marked
      .map((member) => {
        const { title, second } = memberLines(member, props.members);
        return [title, second && `(${second.text})`, years(member)]
          .filter(Boolean)
          .join(" ");
      })
      .join("; ").length > 160;
  const entry = (member: CoverageSubject) => (
    <>
      <MemberName member={member} of={props.members} />
      <Show when={years(member)}>
        {" "}
        <span class={nameYears}>{years(member)}</span>
      </Show>
    </>
  );
  return (
    <Show
      when={long()}
      fallback={
        <>
          Yes:{" "}
          <For each={props.marked}>
            {(member, index) => (
              <>
                {index() > 0 ? "; " : ""}
                {entry(member)}
              </>
            )}
          </For>
        </>
      }
    >
      <Disclosure
        buttonClass={pageStyles.disclosureButton}
        label={
          <span>
            Yes: {props.marked.length} of {props.members.length} variables
            <Show when={pooled()}>
              , <span class={nameYears}>{pooled()}</span>
            </Show>
          </span>
        }
      >
        {() => (
          <ul class={[pageStyles.plainList, styles.members]}>
            <For each={props.marked}>
              {(member) => <li>{entry(member)}</li>}
            </For>
          </ul>
        )}
      </Disclosure>
    </Show>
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

/** The Sensitive row of a group where only some members are marked: it names
 * them. Null otherwise. */
export function someSensitive(
  members: readonly CoverageSubject[],
): Definition | null {
  const marked = members.filter((member) =>
    member.segments.some((row) => row.sensitive),
  );
  return marked.length > 0 && marked.length < members.length
    ? {
        term: "Sensitive",
        value: <SomeSensitive marked={marked} members={members} />,
      }
    : null;
}

/** The facts of a variable's or a group's segments (DESIGN.md → Detail pane):
 * a fact every segment states alike is one value; one that differs lists each
 * value with its years; a fact no segment states is left out. `naming`, the
 * `someSensitive` row, stands in for the Sensitive one. */
export function segmentFacts(
  segments: readonly CatalogSegment[],
  families: ClassFamilies,
  naming: Definition | null,
): Definition[] {
  return facts(families).flatMap(({ term, of }) => {
    if (naming?.term === term) return [naming];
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
