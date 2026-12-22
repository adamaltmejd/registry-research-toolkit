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
  getValues,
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
const PAGE_SIZE = 50;

/** Shared by a variable's or group's value set and a classification version. */
export function ValueSetCodes(props: {
  subject: ValuesSubject;
  valueSet: ValueSetRef;
}) {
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
  /** The matches of the query, or without one every code. Keyed: a new query's
   * list starts over, with no page of the old one. */
  const List = (own: { queries: string[] }) => (
    <For each={own.queries}>
      {(asked) => (
        <CodePage
          subject={props.subject}
          hierarchical={props.valueSet.hierarchical}
          query={asked}
          onTotal={(total) => setMatches({ query: asked, total })}
        />
      )}
    </For>
  );
  return (
    <div class={styles.panel}>
      <Show when={props.valueSet.n_items > SMALL_VALUE_SET}>
        <FilterInput
          value={filter()}
          onChange={setFilter}
          total={props.valueSet.n_items}
          shown={shown()}
          label="Search codes"
          placeholder="Search codes…"
        />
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
        empty={
          <EmptyState
            title={props.query ? "No matching codes." : "No codes recorded."}
            description={
              props.query ? "Try a different code or label." : undefined
            }
          />
        }
      />
    </div>
  );
}
