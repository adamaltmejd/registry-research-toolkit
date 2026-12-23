import { Tree, TreeItem, TreeItemLabel } from "@ui-sdk/solid/tree";
import { createEffect, createMemo, For, onSettled, Show } from "solid-js";
import styles from "./BrowseTree.module.css";
import {
  type BrowseNode,
  browseNodes,
  type CurrentRow,
  currentRow,
  openProvider,
} from "./browse_nodes";
import { catalogRootChildren, classFamiliesRead } from "./catalog_names";
import { createCatalogRead, createRoute } from "./reactive";
import { router } from "./router";
import { isPlainArrow, isTypeahead } from "./typeahead";
import columnStyles from "./ui/ColumnList.module.css";
import { focusBrowseColumn } from "./ui/column_keys";
import { followSelection } from "./ui/follow_selection";
import { Skeleton } from "./ui/Skeleton";
import { StatusRow } from "./ui/StatusRow";

/**
 * The first browse column (DESIGN.md → Layout): the providers, then
 * Classifications. The open page decides which provider lists its registers
 * (`openProvider`), under its sticky row; nothing is opened or closed by hand.
 * The arrows open a register's page as they pass it, and only move over a
 * provider or Classifications, which open on a press: so the arrows never
 * change which rows the column lists.
 */
export function BrowseTree(props: {
  id?: string;
  class?: string;
  /** The selection (the arrows, or a press) is about to open this row's page. */
  onBrowse?: (key: string) => void;
  /** A row was pressed (pointer, Enter or Space; not the arrows passing it). */
  onChoose?: () => void;
  /** Escape inside the column. */
  onEscape?: () => void;
}) {
  let nav!: HTMLElement;
  let box!: HTMLDivElement;
  let bar!: HTMLSpanElement;
  const route = createRoute();
  const root = createCatalogRead(catalogRootChildren);
  const families = createCatalogRead(classFamiliesRead);
  const current = createMemo(() => currentRow(route()));
  const currentKey = createMemo(() => current()?.key ?? null);
  // The tree waits for both reads, so the Classifications row never arrives
  // under a list already shown.
  const loading = () => root().loading || families().loading;
  const nodes = createMemo(() =>
    browseNodes(root().value ?? [], families().value ?? []),
  );
  const hrefs = createMemo(
    () =>
      new Map(
        nodes().flatMap((node) =>
          [node, ...node.children].map((row) => [row.id, row.href] as const),
        ),
      ),
  );
  const opened = createMemo(() => openProvider(current(), root().value ?? []));
  /** The hierarchy: the rows themselves are drawn flat. A closed provider has no
   * children here, so the tree never offers to open it. */
  const items = createMemo(() =>
    nodes().map(({ id, name, children }) => ({
      value: id,
      label: name,
      children:
        id === opened() && children.length
          ? children.map((child) => ({ value: child.id, label: child.name }))
          : undefined,
    })),
  );
  const expanded = createMemo(() => {
    const id = opened();
    return id === null ? [] : [id];
  });

  function open(key: string): void {
    const href = hrefs().get(key);
    if (href === undefined) return;
    if (key !== currentKey()) props.onBrowse?.(key);
    router.navigate(href);
  }

  /** A press on a row, by pointer, Enter or Space: its page. The open page's
   * own row does nothing but choose it. */
  function press(key: string): void {
    const here = current();
    if (here?.key !== key || !here.exact) open(key);
    props.onChoose?.();
  }

  // Captured: ahead of the tree, which would take → on the open provider for
  // itself, and Escape for nothing.
  function onKeyDown(event: KeyboardEvent): void {
    if (event.key === "Escape" && props.onEscape) {
      event.preventDefault();
      event.stopPropagation();
      props.onEscape();
      return;
    }
    const row = (event.target as Element).closest('[role="treeitem"]');
    // → to the next column from a register, or from the row whose list it holds.
    if (
      isPlainArrow(event, "ArrowRight") &&
      row !== null &&
      (row.getAttribute("aria-level") === "2" ||
        row.hasAttribute("aria-current")) &&
      focusBrowseColumn("variables")
    ) {
      event.preventDefault();
      event.stopPropagation();
    }
  }

  /** Tab into the tree lands on the open page's row: the library keeps the tab
   * stop on the row last focused, or gives it to the first. Not on a press, which
   * goes where the pointer is. */
  function onFocusIn(event: FocusEvent): void {
    const { target, relatedTarget } = event;
    if (relatedTarget instanceof Node && box.contains(relatedTarget)) return;
    if (currentKey() !== null && (target as Element).matches(":focus-visible"))
      focusBrowseColumn("registers");
  }

  // The open page's row comes into view when the page was reached from outside the
  // tree (a load, a link, a search result, the history, the next column). By hand:
  // the controller's `reveal` also takes focus, and `scrollIntoView` would scroll
  // the page too.
  createEffect(
    // The route, not the row: another page under the same register counts too.
    () => (loading() ? null : route()),
    (at) => {
      if (at === null) return;
      const frame = requestAnimationFrame(() => {
        const row = box.querySelector(
          '[data-slot="tree-label"][data-selected]',
        );
        if (!row) return;
        const at = row.getBoundingClientRect();
        const view = box.getBoundingClientRect();
        // A group's row sticks to the top, one row tall. With focus in the
        // column, a row partly in view stays put: it was just pressed or walked
        // to. One that a list opening or closing moved out of view comes back.
        const within = box.contains(document.activeElement);
        const top = view.top + at.height;
        if (
          (within ? at.bottom : at.top) < top ||
          (within ? at.top : at.bottom) > view.bottom
        )
          box.scrollTop += at.top - view.top - (view.height - at.height) / 2;
      });
      return () => cancelAnimationFrame(frame);
    },
  );

  onSettled(() => {
    nav.addEventListener("keydown", onKeyDown, true);
    const unfollow = followSelection(box, bar);
    return () => {
      nav.removeEventListener("keydown", onKeyDown, true);
      unfollow();
    };
  });

  return (
    <nav
      ref={nav}
      id={props.id}
      class={[styles.column, props.class]}
      aria-label="Catalog"
      data-browse-column="registers"
    >
      <div class={styles.header}>
        <span class="micro-label">Providers</span>
      </div>
      <div ref={box} class={styles.scroller} onFocusIn={onFocusIn}>
        <Show
          when={!loading()}
          fallback={
            <div class={styles.note} aria-busy="true">
              <Skeleton count={8} />
            </div>
          }
        >
          <Show
            when={root().value !== null}
            fallback={
              <StatusRow tone="error" live="alert" class={styles.error}>
                The provider list did not load. Reload the page to try again.
              </StatusRow>
            }
          >
            <Tree
              aria-label={
                families().value?.length
                  ? "Providers and classifications"
                  : "Providers"
              }
              class={styles.tree}
              items={items()}
              activation="automatic"
              expandOnPress={false}
              value={currentKey()}
              onValueChange={(value, details) => {
                if (isTypeahead(details)) details.cancel();
                else if (details.reason === "list-navigation") {
                  // Only a register's key holds a "/".
                  if (value?.includes("/")) open(value);
                  else details.cancel();
                } else if (
                  // A click and Enter reach `onAction`; Space only selects, and
                  // on the selected row asks to unselect it.
                  details.event instanceof KeyboardEvent &&
                  details.event.key === " "
                ) {
                  const pressed = value ?? currentKey();
                  if (value === null) details.cancel();
                  if (pressed !== null) press(pressed);
                }
              }}
              expanded={expanded()}
              onExpandedChange={(_, details) => details.cancel()}
              onAction={press}
            >
              <For each={nodes()} keyed={(node) => node.id}>
                {(node) => (
                  // A box per group, so its row sticks only as long as its registers
                  // last. The registers are beside the group's row, not inside its
                  // item as in a `TreeGroup`: a screen reader's click on an open
                  // group goes to the middle of its item.
                  <div role="none">
                    <BrowseItem node={node()} current={current()} />
                    <Show when={opened() === node().id}>
                      <For each={node().children} keyed={(child) => child.id}>
                        {(child) => (
                          <BrowseItem node={child()} current={current()} />
                        )}
                      </For>
                    </Show>
                  </div>
                )}
              </For>
            </Tree>
            <Show when={families().value === null}>
              <StatusRow tone="error" live="alert" class={styles.error}>
                The classification list did not load. Reload the page to try
                again.
              </StatusRow>
            </Show>
          </Show>
        </Show>
        <span
          ref={bar}
          class={columnStyles.selectionBar}
          aria-hidden="true"
          hidden
        />
      </div>
    </nav>
  );
}

function BrowseItem(props: { node: BrowseNode; current: CurrentRow | null }) {
  return (
    <TreeItem
      value={props.node.id}
      label={props.node.name}
      class={[styles.item, styles.entry]}
      // Set here and not through the tree's `current`, which always says "page":
      // that is for the row whose own page is open, "true" for the register row
      // while a page under it is.
      aria-current={
        props.current?.key !== props.node.id
          ? undefined
          : props.current.exact
            ? "page"
            : "true"
      }
    >
      <TreeItemLabel
        class={[styles.row, { [styles.separated]: !!props.node.separated }]}
      >
        <span class={styles.name}>{props.node.name}</span>
      </TreeItemLabel>
    </TreeItem>
  );
}
