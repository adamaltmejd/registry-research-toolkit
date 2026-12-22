import type { JSX } from "@solidjs/web";
import {
  Tree,
  TreeItem,
  TreeItemIndicator,
  TreeItemLabel,
} from "@ui-sdk/solid/tree";
import {
  createEffect,
  createMemo,
  createSignal,
  For,
  onCleanup,
  onSettled,
  Show,
} from "solid-js";
import { getRows, providerRegisters } from "./api";
import browseStyles from "./BrowseTree.module.css";
import nodeStyles from "./CatalogNodeView.module.css";
import { catalogHref, sortedRegisters } from "./catalog";
import { sharedShow } from "./catalog_names";
import {
  type BrowseRow,
  type ColumnItem,
  columnItem,
  matchRows,
  serverRows,
} from "./column_items";
import { FilterInput } from "./FilterInput";
import { Highlight, Matched } from "./Highlight";
import styles from "./ProviderColumn.module.css";
import { createResource } from "./reactive";
import { router } from "./router";
import { isPlainArrow } from "./typeahead";
import columnStyles from "./ui/ColumnList.module.css";
import { ColumnShell } from "./ui/ColumnShell";
import { focusBrowseColumn } from "./ui/column_keys";
import { leave } from "./ui/leaving";
import { Skeleton } from "./ui/Skeleton";
import { StatusRow } from "./ui/StatusRow";
import { createVirtualRows, type Placed } from "./ui/virtual_rows";

/** A register's heading, or one of its rows. */
type Row =
  | { key: string; kind: "register"; name: string; count: number }
  | { key: string; kind: "row"; item: ColumnItem };
type Leaf = Extract<Row, { kind: "row" }>;

/** A register's box: its heading and the rows in view under it, so the heading
 * sticks only as long as its own rows last. */
interface Box {
  head: Placed<Row>;
  height: number;
  rows: Placed<Row>[];
}

/** What a provider's column showed when the reader left it, for Back, by the
 * history entry of the visit. */
// simplify: one snapshot per visit, kept until reload; drop the oldest if their
// lists ever weigh.
interface Left {
  needle: string;
  open: ReadonlySet<string>;
  shut: ReadonlySet<string>;
  lists: ReadonlyMap<string, BrowseRow[]>;
  /** The rows' measured heights, so `scroll` lands on the same rows. */
  heights: Map<string, number>;
  scroll: number;
}
const left = new Map<string, Left>();

/**
 * The second browse column on a provider's page (DESIGN.md → Layout): a heading
 * per register, which opens its variable list in place, and whose name goes to
 * the register. The server folds each list (`rows`); a provider with few rows
 * sends them with its page and every register starts open. Pressing a row or a
 * heading leaves for that page, so the arrows only walk the list. Back to the
 * page finds the column as it was left.
 */
export function ProviderColumn(props: {
  /** Fixed for the column's life. */
  fqid: string;
  class?: string;
}) {
  let scroller!: HTMLDivElement;
  // Read once: by the time the column is torn down the router shows the next one.
  const entry = router.entry;
  const back = left.get(entry);
  const resource = createResource(
    () => props.fqid,
    (signal, fqid) => sharedShow(fqid, signal),
  );
  const provider = () => {
    const { data } = resource();
    return data?.kind === "provider" ? data : null;
  };
  const registers = createMemo(() => {
    const node = provider();
    return sortedRegisters(node ? providerRegisters(node) : []);
  });

  // The lists, as far as they have arrived: sent with the page, read as a
  // register is opened, or all at once for the filter.
  const [needle, setNeedle] = createSignal(back?.needle ?? "");
  const [filtered, setFiltered] = createSignal(!!back?.needle);
  const [opened, setOpened] = createSignal<ReadonlyMap<string, BrowseRow[]>>(
    back?.lists ?? new Map(),
  );
  const every = createResource(
    () =>
      filtered() &&
      registers().some(
        (register) => !register.rows && !opened().has(register.fqid),
      )
        ? props.fqid
        : null,
    (signal, fqid) => getRows(fqid, { signal }),
  );
  const sent = createMemo(
    () =>
      new Map<string, BrowseRow[]>(
        registers().flatMap((register) =>
          register.rows
            ? [[register.fqid, serverRows(register.fqid, register.rows)]]
            : [],
        ),
      ),
  );
  const all = createMemo(
    () =>
      new Map<string, BrowseRow[]>(
        every().data?.registers.map((register) => [
          register.fqid,
          serverRows(register.fqid, register.rows),
        ]),
      ),
  );
  const list = (register: string): BrowseRow[] | undefined =>
    sent().get(register) ?? all().get(register) ?? opened().get(register);
  async function load(
    register: string,
    { signal }: { signal: AbortSignal },
  ): Promise<void> {
    const answer = await getRows(register, { signal });
    const rows = serverRows(register, answer.registers[0].rows);
    setOpened((before) => new Map(before).set(register, rows));
  }

  const filtering = () => needle().trim() !== "";
  /** The registers to draw, with their rows and the heading's count: under a
   * filter, those with a match. */
  const shown = createMemo(() =>
    registers().flatMap((register) => {
      const rows = list(register.fqid) ?? [];
      if (!filtering()) return [{ register, rows, count: register.row_count }];
      const hits = matchRows(rows, needle());
      return hits.length > 0
        ? [{ register, rows: hits, count: hits.length }]
        : [];
    }),
  );
  /** Open by choice: every register of a list sent with the page. */
  const [open, setOpen] = createSignal<ReadonlySet<string>>(
    () => back?.open ?? new Set<string>(sent().keys()),
  );
  /** Closed under this filter; its matches otherwise show. */
  const [shut, setShut] = createSignal<ReadonlySet<string>>(() =>
    needle() === back?.needle ? back.shut : new Set<string>(),
  );
  const expanded = createMemo(() =>
    shown()
      .map(({ register }) => register.fqid)
      .filter((fqid) => (filtering() ? !shut().has(fqid) : open().has(fqid))),
  );
  function onExpandedChange(keys: readonly string[]): void {
    for (const fqid of expanded()) if (!keys.includes(fqid)) showHead(fqid);
    if (!filtering()) setOpen(new Set(keys));
    else
      setShut(
        new Set(
          shown()
            .map(({ register }) => register.fqid)
            .filter((fqid) => !keys.includes(fqid)),
        ),
      );
  }

  /** The hierarchy: the rows themselves are drawn flat. A register whose list
   * has not arrived is a branch with no children yet (`load`). */
  const items = createMemo(() =>
    shown().map(({ register, rows, count }) => ({
      value: register.fqid,
      label: register.name,
      children:
        count > 0
          ? rows.map((row) => ({ value: row.fqid, label: row.name }))
          : undefined,
    })),
  );
  const rows = createMemo(() => {
    const at = new Set(expanded());
    return shown().flatMap(({ register, rows, count }): Row[] => [
      { key: register.fqid, kind: "register", name: register.name, count },
      ...(at.has(register.fqid)
        ? rows.map((row) => ({
            key: row.fqid,
            kind: "row" as const,
            item: columnItem(row),
          }))
        : []),
    ]);
  });

  /** The provider's rows with no filter. */
  const size = () =>
    registers().reduce((sum, register) => sum + register.row_count, 0);
  const heights = back?.heights ?? new Map<string, number>();
  const view = createVirtualRows<Row>({
    estimate: (row) =>
      heights.get(row.key) ?? (row.kind === "register" ? 31 : 29),
  });
  const [boxes, setBoxes] = createSignal<Box[]>([]);
  const [height, setHeight] = createSignal(0);
  function sync(): void {
    const next: Box[] = [];
    for (const placed of view.placed()) {
      heights.set(placed.row.key, placed.size);
      const box = next.at(-1);
      // Every heading stays rendered, so a row always has its box.
      if (placed.row.kind === "register" || !box)
        next.push({ head: placed, height: 0, rows: [] });
      else box.rows.push({ ...placed, top: placed.top - box.head.top });
    }
    const size = view.size();
    next.forEach((box, i) => {
      box.height = (next[i + 1]?.head.top ?? size) - box.head.top;
    });
    setBoxes(next);
    setHeight(size);
  }
  /** Where the list is scrolled to, and where Back is still to put it. */
  let scrolled = back?.scroll ?? 0;
  let restore = back?.scroll;
  let restoring = 0;
  onSettled(() => {
    const onScroll = () => {
      scrolled = scroller.scrollTop;
    };
    scroller.addEventListener("scroll", onScroll);
    const disconnect = view.connect(scroller, sync);
    return () => {
      cancelAnimationFrame(restoring);
      scroller.removeEventListener("scroll", onScroll);
      disconnect();
    };
  });
  onCleanup(() => {
    if (!provider()) return;
    left.set(entry, {
      needle: needle(),
      open: open(),
      shut: shut(),
      lists: new Map([...all(), ...opened()]),
      heights,
      scroll: scrolled,
    });
  });
  createEffect(
    () => ({ next: rows(), size: size() }),
    ({ next, size }) => {
      view.set(
        next,
        size,
        next.flatMap((row) => (row.kind === "register" ? [row.key] : [])),
      );
      sync();
      if (restore === undefined || next.length === 0) return;
      const top = restore;
      restore = undefined;
      // The list takes its new height in the flush after this one.
      restoring = requestAnimationFrame(() => {
        scroller.scrollTop = top;
      });
    },
  );

  /** A stuck heading counts as in view while its register's start is above the
   * list's top: bring that start into view, so the heading stands over its own
   * rows' beginning. */
  function showHead(key: string): void {
    const top = boxes().find((box) => box.head.row.key === key)?.head.top;
    if (top !== undefined && scroller.scrollTop > top) scroller.scrollTop = top;
  }

  function press(value: string): void {
    leave();
    router.navigate(catalogHref(value));
  }

  /** Where the list stood before the key the tree is about to take. */
  let stood = 0;
  // Captured, ahead of the tree.
  function onKeyDown(event: KeyboardEvent): void {
    stood = scroller.scrollTop;
    const item = (event.target as Element).closest('[role="treeitem"]');
    if (
      isPlainArrow(event, "ArrowLeft") &&
      item?.getAttribute("aria-level") === "1" &&
      item.getAttribute("aria-expanded") !== "true" &&
      focusBrowseColumn("registers")
    ) {
      event.preventDefault();
      event.stopPropagation();
    }
  }

  const name = () => {
    const node = provider();
    return node ? `Variables in ${node.name}` : "Variables";
  };
  /** The filter waits for the lists it searches. */
  const waiting = () => filtering() && every().loading;
  const error = () => {
    const failed = resource().loading
      ? null
      : provider()
        ? filtering()
          ? every().error
          : null
        : (resource().error ?? "not found");
    return failed === null
      ? null
      : `The variables did not load (${failed}). Reload the page to try again.`;
  };

  /** A row or heading, measured where the virtualizer placed it. */
  const measured = (at: () => Placed<Row>) => {
    let element!: HTMLElement;
    const index = createMemo(() => at().index);
    createEffect(index, (current) => view.measure(current, element));
    onSettled(() => view.bind(at().row.key, element));
    return (node: HTMLElement) => {
      element = node;
    };
  };

  const heading = (box: () => Box): JSX.Element => {
    const row = () => box().head.row as Extract<Row, { kind: "register" }>;
    const ref = measured(() => box().head);
    return (
      <TreeItem
        ref={ref}
        data-key={row().key}
        value={row().key}
        label={row().name}
        class={styles.headItem}
      >
        <TreeItemLabel
          class={[
            columnStyles.row,
            styles.heading,
            { [styles.first]: box().head.top === 0 },
          ]}
        >
          {row().count > 0 ? (
            <TreeItemIndicator class={styles.chevron}>
              <span class={styles.triangle} />
            </TreeItemIndicator>
          ) : (
            <span class={styles.chevronSpacer} />
          )}
          <div class={styles.headingName}>
            <span lang="sv">{row().name}</span>
            <div class={styles.loading}>
              <Skeleton />
            </div>
            {/* The tree keeps a failed branch marked until its own load succeeds. */}
            <Show when={!list(row().key)}>
              <StatusRow tone="error" class={styles.failed}>
                The list did not load. Open it again to retry.
              </StatusRow>
            </Show>
          </div>
          <span class={styles.count}>
            {row().count}
            <span class="visually-hidden">
              {row().count === 1 ? " variable" : " variables"}
            </span>
          </span>
        </TreeItemLabel>
      </TreeItem>
    );
  };

  const leaf = (at: () => Placed<Row>) => {
    const item = () => (at().row as Leaf).item;
    const ref = measured(at);
    return (
      <TreeItem
        ref={ref}
        data-key={item().id}
        value={item().id}
        label={item().label ?? item().name}
        class={[browseStyles.item, styles.leafItem]}
        style={{ top: `${at().top}px` }}
        aria-label={item().label}
      >
        <TreeItemLabel class={[columnStyles.row, styles.leaf]}>
          <span class={columnStyles.name}>
            <span class={nodeStyles.variableLabel} lang="sv">
              <Highlight
                text={item().label ?? item().name}
                needle={needle()}
                wrapSlashes
              />
              {item().matched !== undefined && (
                <Matched name={item().matched ?? ""} needle={needle()} />
              )}
            </span>
          </span>
        </TreeItemLabel>
      </TreeItem>
    );
  };

  return (
    <ColumnShell
      label="Variables"
      subject={provider()?.name}
      href={provider() ? catalogHref(props.fqid) : undefined}
      filterable
      filter={
        <FilterInput
          value={needle()}
          onChange={setNeedle}
          onFocus={() => setFiltered(true)}
          total={size()}
          shown={
            waiting() || !provider() || error()
              ? null
              : shown().reduce((sum, r) => sum + r.count, 0)
          }
          label="Filter variables"
          placeholder="Filter variables…"
        />
      }
      needle={needle()}
      error={error()}
      loading={resource().loading || waiting()}
      empty={
        shown().length > 0
          ? null
          : filtering()
            ? `No variables match “${needle().trim()}”. Clear the filter to list them all.`
            : "This provider lists no variables."
      }
      class={props.class}
      scroller={(element) => {
        scroller = element;
      }}
      onKeyDown={onKeyDown}
      onFocusIn={(event) => {
        const row = (event.target as Element).closest("[data-key]");
        view.held.focused = row?.getAttribute("data-key") ?? null;
      }}
      // The tree's tab stop stays on the row last focused, so it stays rendered.
      onFocusOut={() => {
        view.held.highlighted = null;
      }}
    >
      <Tree
        aria-label={name()}
        class={browseStyles.tree}
        style={{ position: "relative", height: `${height()}px` }}
        items={items()}
        activation="manual"
        value={null}
        expandOnPress={false}
        expanded={expanded()}
        onExpandedChange={onExpandedChange}
        loadChildren={load}
        onHighlight={(value) => {
          // The tree's focus() centres a row that is out of view: put the list
          // back and scroll only as far as the row takes.
          scroller.scrollTop = stood;
          view.held.highlighted = value;
          showHead(value);
          view.reveal(value);
        }}
        onValueChange={(value, details) => {
          // Nothing is selected. A click and Enter reach `onAction`; Space only
          // selects, so it presses here.
          details.cancel();
          if (
            value !== null &&
            details.event instanceof KeyboardEvent &&
            details.event.key === " "
          )
            press(value);
        }}
        onAction={press}
      >
        <For each={boxes()} keyed={(box) => box.head.row.key}>
          {(box) => (
            <div
              role="none"
              class={styles.box}
              style={{
                top: `${box().head.top}px`,
                height: `${box().height}px`,
                // A row scrolled into view clears the sticky heading.
                "--head-height": `${box().head.size}px`,
              }}
            >
              {heading(box)}
              <For each={box().rows} keyed={(at) => at.row.key}>
                {leaf}
              </For>
            </div>
          )}
        </For>
      </Tree>
    </ColumnShell>
  );
}
