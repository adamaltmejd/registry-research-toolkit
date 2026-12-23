import type { JSX } from "@solidjs/web";
import {
  type Accessor,
  createEffect,
  createMemo,
  createSignal,
  For,
  Show,
} from "solid-js";
import {
  type FamilyRow,
  getValueFamilies,
  getValues,
  type ValueFamily,
  type ValueItem,
  type ValueSetRef,
  type ValuesSubject,
} from "./api";
import pageStyles from "./CatalogNodeView.module.css";
import { SMALL_VALUE_SET } from "./catalog";
import { FilterInput } from "./FilterInput";
import { createResource } from "./reactive";
import { Button } from "./ui/Button";
import { Disclosure } from "./ui/Disclosure";
import { EmptyState } from "./ui/EmptyState";
import { Skeleton } from "./ui/Skeleton";
import { StatusRow } from "./ui/StatusRow";
import styles from "./ValueSetCodes.module.css";

/** Codes per page past `SMALL_VALUE_SET` (maintainer, 2026-11-10, #2320). */
export const PAGE_SIZE = 50;

/** A code search field's state: the field, the query it asks after a pause, and the
 * matches, once they are of what the field says. */
function createSearch() {
  const [filter, setFilter] = createSignal("");
  const [query, setQuery] = createSignal("");
  const [matches, setMatches] = createSignal<{
    query: string;
    total: number;
  } | null>(null);
  createEffect(filter, (text) => {
    const timer = setTimeout(() => setQuery(text.trim()), 200);
    return () => clearTimeout(timer);
  });
  const shown = () => {
    const found = matches();
    return filter().trim() === query() && found?.query === query()
      ? found.total
      : null;
  };
  return { filter, setFilter, query, shown, setMatches };
}

function CodeSearch(props: {
  search: ReturnType<typeof createSearch>;
  total: number;
}) {
  return (
    <FilterInput
      value={props.search.filter()}
      onChange={props.search.setFilter}
      total={props.total}
      shown={props.search.shown()}
      label="Search codes"
      placeholder="Search codes…"
    />
  );
}

/** One set's or classification version's codes, the set's own levels kept. */
export function ValueSetCodes(props: {
  subject: ValuesSubject;
  valueSet: ValueSetRef;
}) {
  const search = createSearch();
  const query = search.query;
  /** The matches of the query, or without one every code. Keyed: a new query's
   * list starts over, with no page of the old one. */
  const List = (own: { queries: string[] }) => (
    <For each={own.queries}>
      {(asked) => (
        <CodePage
          subject={props.subject}
          hierarchical={props.valueSet.hierarchical}
          query={asked}
          onTotal={(total) => search.setMatches({ query: asked, total })}
        />
      )}
    </For>
  );
  return (
    <div class={styles.panel}>
      <Show when={props.valueSet.n_items > SMALL_VALUE_SET}>
        <CodeSearch search={search} total={props.valueSet.n_items} />
      </Show>
      <Show
        when={props.valueSet.hierarchical}
        fallback={<List queries={[query()]} />}
      >
        {/* Keep the reader's expanded branches while search shows flat matches. */}
        <div hidden={query() !== ""}>
          <CodePage subject={props.subject} hierarchical query="" />
        </div>
        <List queries={query() ? [query()] : []} />
      </Show>
    </div>
  );
}

/** A family's merged table: each (code, label) once, a run of numbers as one row,
 * each row saying where it holds. The first page comes with the family. */
export function FamilyCodes(props: {
  family: ValueFamily;
  /** What a row says about where it holds, or nothing when it is everywhere. */
  where: (row: FamilyRow) => JSX.Element;
}) {
  const search = createSearch();
  return (
    <div class={styles.panel}>
      <Show
        when={
          props.family.codes > SMALL_VALUE_SET ||
          props.family.next_cursor !== null ||
          props.family.items.some((row) => row.run)
        }
      >
        <CodeSearch search={search} total={props.family.codes} />
      </Show>
      <For each={[search.query()]}>
        {(query) => (
          <FamilyPage
            family={props.family}
            query={query}
            where={props.where}
            onCodes={(total) => search.setMatches({ query, total })}
          />
        )}
      </For>
    </div>
  );
}

function FamilyPage(props: {
  family: ValueFamily;
  /** Fixed for the list's life. */
  query: string;
  where: (row: FamilyRow) => JSX.Element;
  onCodes: (codes: number) => void;
}) {
  const pages = createPages<FamilyRow>(async (cursor, signal) => {
    const { family, query } = props;
    if (!cursor && !query) return family;
    const [page] = await getValueFamilies(
      family.value_sets.map((set) => set.hash),
      { limit: PAGE_SIZE, q: query || undefined, cursor },
      { signal },
    );
    if (!signal.aborted) props.onCodes(page.codes);
    return page;
  });
  return (
    <div class={styles.panel}>
      <Show when={pages.items().length > 0}>
        <ul
          ref={pages.listRef}
          tabindex={-1}
          aria-label="Codes"
          class={[pageStyles.plainList, styles.list, styles.familyList]}
        >
          <For each={pages.items()}>
            {(row) => (
              <li class={[styles.row, styles.familyRow]}>
                <FamilyRowText row={row} where={props.where(row)} />
              </li>
            )}
          </For>
        </ul>
      </Show>
      <PagesFoot
        pages={pages}
        what="Codes"
        empty={<NoCodes query={props.query} />}
      />
    </div>
  );
}

/** A run reads as its range, "0–20 poäng"; a number it also writes with leading
 * zeros (`00`) keeps that said, for who matches text values. */
function FamilyRowText(props: { row: FamilyRow; where: JSX.Element }) {
  const run = () => props.row.run;
  const code = () => {
    const last = run()?.last;
    if (last !== undefined) return `${props.row.code}–${last}`;
    return props.row.code === "" ? '""' : props.row.code;
  };
  const label = () => {
    const of = run();
    if (!of) return props.row.label ?? "Not stated";
    const range = `${BigInt(props.row.code)}–${BigInt(of.last)}`;
    return of.unit ? `${range} ${of.unit}` : range;
  };
  /** The first leading-zero spelling of each length, where some number of the run
   * has two spellings. */
  const padded = () => {
    const of = run();
    if (!of) return [];
    const spelled = of.codes.reduce(
      (n, span) => n + Number(span.last) - Number(span.first) + 1,
      0,
    );
    if (spelled <= Number(of.last) - Number(props.row.code) + 1) return [];
    return of.codes.flatMap((span) =>
      span.first.length > 1 && span.first.startsWith("0") ? [span.first] : [],
    );
  };
  return (
    <>
      <code class={styles.code}>{code()}</code>
      <div class={styles.familyContent}>
        <span class={styles.label}>
          <span>{label()}</span>
          <Show when={padded().length > 0}>
            <span class={styles.note}>
              Also written with leading zeros:{" "}
              <For each={padded()}>
                {(spelling, i) => (
                  <>
                    {i() > 0 ? ", " : ""}
                    <code>{spelling}</code>
                  </>
                )}
              </For>
            </span>
          </Show>
          <Show when={props.row.sentinel}>
            <span class={styles.note}>Special code</span>
          </Show>
        </span>
        {props.where}
      </div>
    </>
  );
}

function NoCodes(props: { query: string }) {
  return (
    <EmptyState
      title={props.query ? "No matching codes." : "No codes recorded."}
      description={props.query ? "Try a different code or label." : undefined}
    />
  );
}

function CodeText(props: { item: ValueItem; showLevel?: boolean }) {
  return (
    <>
      <code class={styles.code}>
        {props.item.code === "" ? '""' : props.item.code}
      </code>
      <span class={styles.label}>
        <span>{props.item.label ?? "Not stated"}</span>
        <Show when={props.showLevel}>
          <span class={styles.note}>{`Level ${props.item.level}`}</span>
        </Show>
        <Show when={props.item.sentinel}>
          <span class={styles.note}>Special code</span>
        </Show>
      </span>
    </>
  );
}

function Branch(props: { item: ValueItem; subject: ValuesSubject }) {
  return (
    <Disclosure
      class={styles.branch}
      buttonClass={styles.trigger}
      label={<CodeText item={props.item} />}
    >
      {(opened) => (
        <div class={styles.children}>
          <Show when={opened()}>
            <CodePage
              subject={props.subject}
              hierarchical
              query=""
              parent={props.item.code}
            />
          </Show>
        </div>
      )}
    </Disclosure>
  );
}

/** A list read page by page through the server's cursor. The owner makes a new one
 * to start over. */
function createPages<Item>(
  load: (
    cursor: string | undefined,
    signal: AbortSignal,
  ) => Promise<{ items: Item[]; next_cursor: string | null }>,
) {
  let list: HTMLUListElement | undefined;
  let moreButton: HTMLButtonElement | undefined;
  const [carried, setCarried] = createSignal<{
    items: Item[];
    cursor?: string;
  }>({ items: [] });
  const [attempt, setAttempt] = createSignal(0);
  const page = createResource(
    () => JSON.stringify([carried().cursor, attempt()]),
    async (signal) => {
      const { cursor } = carried();
      const answer = await load(cursor, signal);
      // The last page removes its button. Move focus only if the reader is still on it.
      if (
        !signal.aborted &&
        cursor &&
        answer.next_cursor === null &&
        moreButton &&
        document.activeElement === moreButton
      )
        list?.focus({ preventScroll: true });
      return answer;
    },
  );
  const items = createMemo(() => [
    ...carried().items,
    ...(page().data?.items ?? []),
  ]);
  const next = () => page().data?.next_cursor;
  return {
    items,
    page,
    listRef: (element: HTMLUListElement) => {
      list = element;
    },
    moreRef: (element: HTMLButtonElement) => {
      moreButton = element;
    },
    /** More pages remain, or the next one is on its way. */
    more: () => !!next() || (page().loading && !!carried().cursor),
    readMore: () => {
      const cursor = next();
      if (cursor) setCarried({ items: items(), cursor });
    },
    retry: () => setAttempt((n) => n + 1),
  };
}

/** Under a paged list: loading, a failed page with Retry, or the empty state;
 * then "Show more" while pages remain. */
function PagesFoot(props: {
  pages: ReturnType<typeof createPages>;
  /** What did not load, capitalised: "Codes". */
  what: string;
  empty: JSX.Element;
}) {
  const page: Accessor<{ loading: boolean; error: string | null }> = () =>
    props.pages.page();
  return (
    <>
      <Show
        when={!page().loading}
        fallback={
          <div aria-busy="true">
            <Skeleton count={props.pages.items().length ? 1 : 3} />
          </div>
        }
      >
        <Show
          when={page().error}
          fallback={
            <Show when={props.pages.items().length === 0}>{props.empty}</Show>
          }
        >
          <StatusRow tone="error" live="alert">
            {`${props.what} did not load (${page().error}). `}
            <Button onPress={() => props.pages.retry()}>Retry</Button>
          </StatusRow>
        </Show>
      </Show>
      <Show when={props.pages.more()}>
        <Button
          ref={(element) => props.pages.moreRef(element)}
          busy={page().loading}
          onPress={() => props.pages.readMore()}
        >
          Show more
        </Button>
      </Show>
    </>
  );
}

/** Each sibling list owns its cursor. */
function CodePage(props: {
  subject: ValuesSubject;
  hierarchical: boolean;
  /** Fixed for the list's life. */
  query: string;
  parent?: string;
  onTotal?: (total: number) => void;
}) {
  const pages = createPages<ValueItem>(async (cursor, signal) => {
    const { subject, hierarchical, query, parent } = props;
    const page = await getValues(
      subject,
      {
        limit: PAGE_SIZE,
        q: query || undefined,
        parent,
        level: hierarchical && !query && parent === undefined ? 1 : undefined,
        cursor,
      },
      { signal },
    );
    if (!signal.aborted) props.onTotal?.(page.total);
    return page;
  });
  return (
    <div class={styles.panel}>
      <Show when={pages.items().length > 0}>
        <ul
          ref={pages.listRef}
          tabindex={-1}
          aria-label="Codes"
          class={[pageStyles.plainList, styles.list]}
        >
          <For each={pages.items()}>
            {(item) => (
              <li>
                <Show
                  when={
                    props.hierarchical &&
                    !props.query &&
                    (item.child_count ?? 0) > 0
                  }
                  fallback={
                    <div class={styles.row}>
                      <CodeText
                        item={item}
                        showLevel={props.hierarchical && !!props.query}
                      />
                    </div>
                  }
                >
                  <Branch item={item} subject={props.subject} />
                </Show>
              </li>
            )}
          </For>
        </ul>
      </Show>
      <PagesFoot
        pages={pages}
        what="Codes"
        empty={<NoCodes query={props.query} />}
      />
    </div>
  );
}
