// THROWAWAY (design/variable-page): the proposed "Values" panel. Not for main:
// the merged code lists come from proto/codes_server.ts.
import { createMemo, createSignal, For, Show } from "solid-js";
import type { CatalogSegment } from "./api";
import pageStyles from "./CatalogNodeView.module.css";
import { SMALL_VALUE_SET } from "./catalog";
import { catalogPeriodRuns } from "./catalog_period";
import { FilterInput } from "./FilterInput";
import styles from "./ProtoValues.module.css";
import { createResource } from "./reactive";
import { Button } from "./ui/Button";
import { Disclosure } from "./ui/Disclosure";
import { Panel } from "./ui/Panel";
import { Skeleton } from "./ui/Skeleton";

interface Use {
  table: string;
  column: string;
  period: CatalogSegment["period"];
}
interface Family {
  sets: string[];
  names: string[];
  rows: number;
  codes: number;
  differing: number;
}
interface Row {
  code: string;
  label: string | null;
  sentinel: boolean;
  sets: string[];
}

const post = async <T,>(path: string, body: unknown): Promise<T> =>
  (await fetch(path, { method: "POST", body: JSON.stringify(body) })).json();

const useKey = (use: Use) =>
  JSON.stringify([use.table, use.column, use.period.start, use.period.end]);
const periodKey = (use: Use) =>
  JSON.stringify([use.period.start, use.period.end]);
const distinct = <T,>(items: T[]) => [...new Set(items)];
const list = (items: string[], cap = 3) =>
  items.length > cap + 1
    ? `${items.slice(0, cap).join(", ")} and ${items.length - cap} more`
    : items.join(", ");
const years = (uses: Use[]) => catalogPeriodRuns(uses.map((u) => u.period));

const ENCODINGS: Record<string, string> = {
  date: "YYYY-MM-DD",
  year: "YYYY",
  yyyymm: "YYYYMM",
  yyyymmdd: "YYYYMMDD",
};

/** Where `part` holds within `whole`: nothing when everywhere, else the years,
 * tables or columns that say it in the fewest words. */
function where(
  part: Use[],
  whole: Use[],
  names: ReadonlyMap<string, string>,
): string | null {
  const own = new Set(part.map(useKey));
  if (own.size === new Set(whole.map(useKey)).size) return null;
  const says = (of: (use: Use) => string) => {
    const values = new Set(part.map(of));
    return (
      new Set(whole.filter((use) => values.has(of(use))).map(useKey)).size ===
      own.size
    );
  };
  if (says(periodKey)) return years(part);
  const tables = distinct(part.map((u) => u.table));
  if (says((u) => u.table))
    return list(
      tables.map((t) => names.get(t) ?? t),
      2,
    );
  const columns = distinct(part.map((u) => u.column));
  if (says((u) => u.column)) return list(columns);
  return list(
    columns.map(
      (column) =>
        `${column} ${years(part.filter((u) => u.column === column)) ?? ""}`,
    ),
    2,
  );
}

export function ProtoValues(props: {
  segments: readonly CatalogSegment[];
  names: ReadonlyMap<string, string>;
}) {
  const alt = new URLSearchParams(location.search).get("alt") === "b" ? "b" : "a";
  const uses = createMemo(() => {
    const out = new Map<string, Use[]>();
    for (const s of props.segments) {
      if (!s.value_set) continue;
      const found = out.get(s.value_set.hash) ?? [];
      found.push({ table: s.table, column: s.column, period: s.period });
      out.set(s.value_set.hash, found);
    }
    return out;
  });
  const families = createResource(
    () => (uses().size ? JSON.stringify([...uses().keys()]) : null),
    (_signal, key) =>
      post<Family[]>("/proto/families", { sets: JSON.parse(key) }),
  );
  /** Newest first: the codes a reader meets in recent files lead. */
  const ordered = createMemo(() => {
    const latest = (family: Family) =>
      family.sets
        .flatMap((hash) => uses().get(hash) ?? [])
        .map((use) => use.period.end ?? "9999")
        .sort()
        .at(-1) ?? "";
    return [...(families().data ?? [])].sort((a, b) =>
      latest(b).localeCompare(latest(a)),
    );
  });

  const dates = createMemo(() => {
    const out = new Map<string, Use[]>();
    for (const s of props.segments) {
      const encoding = (s as { date_encoding?: string }).date_encoding;
      if (!encoding) continue;
      out.set(encoding, [
        ...(out.get(encoding) ?? []),
        { table: s.table, column: s.column, period: s.period },
      ]);
    }
    return [...out];
  });
  const special = createMemo(() => {
    const out = new Map<
      string,
      { code: string; label: string | null; uses: Use[] }
    >();
    for (const s of props.segments)
      for (const value of s.special_values ?? []) {
        const key = JSON.stringify([value.code, value.label]);
        const found = out.get(key) ?? {
          code: value.code,
          label: value.label ?? null,
          uses: [],
        };
        found.uses.push({
          table: s.table,
          column: s.column,
          period: s.period,
        });
        out.set(key, found);
      }
    return [...out.values()];
  });
  const all = createMemo(() =>
    props.segments.map((s) => ({
      table: s.table,
      column: s.column,
      period: s.period,
    })),
  );
  const many = () => ordered().length > 1;

  return (
    <Show when={uses().size > 0 || dates().length > 0 || special().length > 0}>
      <Panel title="Values">
        <Show when={dates().length > 0}>
          <p class={styles.date}>
            {"Dates written "}
            <For each={dates()}>
              {([encoding, at], i) => (
                <>
                  {i() ? ", " : ""}
                  <code>{ENCODINGS[encoding] ?? encoding}</code>
                  <Show when={dates().length > 1 || at.length < all().length}>
                    <span class={styles.where}> {years(at)}</span>
                  </Show>
                </>
              )}
            </For>
          </p>
        </Show>
        <Show when={special().length > 0}>
          <ul class={[pageStyles.plainList, styles.codes]} aria-label="Special values">
            <For each={special()}>
              {(value) => (
                <li class={styles.row}>
                  <code class={styles.code}>{value.code}</code>
                  <span class={styles.label}>{value.label}</span>
                  <Show when={where(value.uses, all(), props.names)}>
                    {(text) => <span class={styles.where}>{text()}</span>}
                  </Show>
                </li>
              )}
            </For>
          </ul>
        </Show>
        <Show
          when={!families().loading || uses().size === 0}
          fallback={<Skeleton count={3} />}
        >
          <For each={ordered()} keyed={(f) => f.sets.join()}>
            {(family) => (
              <Show
                when={alt === "a"}
                fallback={
                  <ListsB
                    family={family()}
                    uses={uses()}
                    names={props.names}
                    many={many()}
                  />
                }
              >
                <FamilyA
                  family={family()}
                  uses={uses()}
                  names={props.names}
                  many={many()}
                />
              </Show>
            )}
          </For>
        </Show>
      </Panel>
    </Show>
  );
}

const title = (names: string[]) =>
  [...names].sort((a, b) => a.length - b.length)[0] ?? "Codes";

function scope(at: Use[], names: ReadonlyMap<string, string>) {
  const tables = distinct(at.map((u) => u.table));
  const columns = distinct(at.map((u) => u.column));
  return {
    columns: list(columns),
    table: tables.length === 1 ? (names.get(tables[0]) ?? "") : "",
    years: years(at) ?? "",
  };
}

function Heading(props: {
  name: string;
  at: Use[];
  names: ReadonlyMap<string, string>;
  codes: number;
}) {
  const s = () => scope(props.at, props.names);
  return (
    <span class={styles.headingText}>
      <span class={styles.name}>{props.name}</span>
      <span class={styles.count}>
        {props.codes} {props.codes === 1 ? "code" : "codes"}
      </span>
      <span class={styles.scope}>
        <code>{s().columns}</code> {s().years}
      </span>
    </span>
  );
}

function FamilyA(props: {
  family: Family;
  uses: Map<string, Use[]>;
  names: ReadonlyMap<string, string>;
  many: boolean;
}) {
  const at = () => props.family.sets.flatMap((h) => props.uses.get(h) ?? []);
  const large = () => props.family.rows > SMALL_VALUE_SET;
  const body = () => (
    <Codes
      sets={props.family.sets}
      uses={props.uses}
      names={props.names}
      total={props.family.rows}
      note={
        props.family.differing > 0
          ? `${props.family.differing} of ${props.family.codes} codes differ between years or columns; those rows say where they apply.`
          : null
      }
      sources={
        // A heading already says a lone name.
        props.many && props.family.names.length === 1 ? [] : props.family.names
      }
    />
  );
  return (
    <Show
      when={props.many || large()}
      fallback={<div class={styles.single}>{body()}</div>}
    >
      <Disclosure
        class={styles.entry}
        headingClass={styles.heading}
        buttonClass={[pageStyles.disclosureButton, styles.button]}
        defaultOpen={!large()}
        label={
          <Show
            when={props.many}
            fallback={
              <span>{`Show ${props.family.codes} codes`}</span>
            }
          >
            <Heading
              name={title(props.family.names)}
              at={at()}
              names={props.names}
              codes={props.family.codes}
            />
          </Show>
        }
      >
        {(opened) => <Show when={opened()}>{body()}</Show>}
      </Disclosure>
    </Show>
  );
}

function Codes(props: {
  sets: string[];
  uses: Map<string, Use[]>;
  names: ReadonlyMap<string, string>;
  total: number;
  note: string | null;
  sources: string[];
}) {
  const [limit, setLimit] = createSignal(50);
  const [filter, setFilter] = createSignal("");
  const page = createResource(
    () => JSON.stringify([props.sets, filter(), limit()]),
    (_signal, key) => {
      const [sets, q, n] = JSON.parse(key);
      return post<{ total: number; rows: Row[] }>("/proto/codes", {
        sets,
        q,
        limit: n,
      });
    },
  );
  const [shown, setShown] = createSignal<{ total: number; rows: Row[] }>({
    total: 0,
    rows: [],
  });
  const rows = createMemo(() => page().data ?? shown());
  const whole = () => props.sets.flatMap((h) => props.uses.get(h) ?? []);
  return (
    <div class={styles.body}>
      <Show when={props.note}>{(n) => <p class={styles.note}>{n()}</p>}</Show>
      <Show when={props.total > SMALL_VALUE_SET}>
        <FilterInput
          value={filter()}
          onChange={(v) => {
            setShown(rows());
            setFilter(v);
          }}
          total={props.total}
          shown={page().data?.total ?? null}
          label="Search codes"
          placeholder="Search codes…"
        />
      </Show>
      <ul class={[pageStyles.plainList, styles.codes]} aria-label="Codes">
        <For each={rows().rows} keyed={false}>
          {(row, i) => {
            const repeat = () => i > 0 && rows().rows[i - 1]?.code === row().code;
            return (
              <li class={styles.row}>
                <code class={[styles.code, repeat() ? styles.repeat : ""]}>
                  {row().code === "" ? '""' : row().code}
                </code>
                <span class={styles.label}>
                  {row().label ?? "Not stated"}
                  <Show when={row().sentinel}>
                    <span class={styles.special}>Special code</span>
                  </Show>
                </span>
                <Show
                  when={where(
                    row().sets.flatMap((h) => props.uses.get(h) ?? []),
                    whole(),
                    props.names,
                  )}
                >
                  {(text) => <span class={styles.where}>{text()}</span>}
                </Show>
              </li>
            );
          }}
        </For>
      </ul>
      <Show when={rows().total > rows().rows.length}>
        <Button
          onPress={() => {
            setShown(rows());
            setLimit((n) => n + 50);
          }}
        >
          Show more
        </Button>
      </Show>
      <Show when={props.sources.length > 0}>
        <p class={styles.sources}>
          {props.sources.length === 1 ? "Source name: " : "Source names: "}
          {list(props.sources)}
        </p>
      </Show>
    </div>
  );
}

/** Alternative B: one heading per list, saying what it changes. */
function ListsB(props: {
  family: Family;
  uses: Map<string, Use[]>;
  names: ReadonlyMap<string, string>;
  many: boolean;
}) {
  const at = (hash: string) => props.uses.get(hash) ?? [];
  const oldest = createMemo(() => {
    const first = (hash: string) =>
      at(hash)
        .map((u) => u.period.start ?? "")
        .sort()[0];
    return [...props.family.sets].sort((a, b) =>
      first(a).localeCompare(first(b)),
    );
  });
  const newest = createMemo(() => [...oldest()].reverse());
  return (
    <>
      <For each={newest()}>
        {(hash, i) => {
          const previous = () => newest()[i() + 1];
          const diff = createResource(
            () => (previous() ? `${previous()} ${hash}` : null),
            () =>
              post<Record<"added" | "removed" | "relabelled", string[]>>(
                "/proto/changes",
                { from: previous(), to: hash },
              ),
          );
          const info = createResource(
            () => hash,
            () => post<Family[]>("/proto/families", { sets: [hash] }),
          );
          const changed = () => {
            const d = diff().data;
            if (!d) return null;
            const part = (word: string, codes: string[]) =>
              codes.length === 0
                ? null
                : codes.length > 4
                  ? `${word} ${codes.length} codes`
                  : `${word} ${codes.map((c) => c || '""').join(", ")}`;
            return [
              part("adds", d.added),
              part("drops", d.removed),
              part("renames", d.relabelled),
            ]
              .filter(Boolean)
              .join("; ");
          };
          return (
            <Show when={info().data?.[0]}>
              {(one) => (
                <Disclosure
                  class={styles.entry}
                  headingClass={styles.heading}
                  buttonClass={[pageStyles.disclosureButton, styles.button]}
                  defaultOpen={i() === 0 && one().rows <= SMALL_VALUE_SET}
                  label={
                    <Heading
                      name={title(one().names)}
                      at={at(hash)}
                      names={props.names}
                      codes={one().codes}
                    />
                  }
                  beside={
                    <Show when={changed()}>
                      {(text) => (
                        <p class={styles.changes}>
                          {`Compared with ${years(at(previous())) ?? "the list before"}: ${text()}`}
                        </p>
                      )}
                    </Show>
                  }
                >
                  {(opened) => (
                    <Show when={opened()}>
                      <Codes
                        sets={[hash]}
                        uses={props.uses}
                        names={props.names}
                        total={one().rows}
                        note={null}
                        sources={one().names.length === 1 ? [] : one().names}
                      />
                    </Show>
                  )}
                </Disclosure>
              )}
            </Show>
          );
        }}
      </For>
    </>
  );
}
