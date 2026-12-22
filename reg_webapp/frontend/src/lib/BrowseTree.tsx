import {
  createTreeController,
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
  onSettled,
  Show,
} from "solid-js";
import styles from "./BrowseTree.module.css";
import {
  type BrowseNode,
  browseNodes,
  type CurrentRow,
  currentRow,
  readCollapsed,
  writeCollapsed,
} from "./browse_nodes";
import { catalogRootChildren, classFamiliesRead } from "./catalog_names";
import { createCatalogRead, createRoute } from "./reactive";
import { router } from "./router";
import { isPlainArrow, isTypeahead } from "./typeahead";
import { Button } from "./ui/Button";
import columnStyles from "./ui/ColumnList.module.css";
import { focusBrowseColumn } from "./ui/column_keys";
import { followSelection } from "./ui/follow_selection";
import { Skeleton } from "./ui/Skeleton";
import { StatusRow } from "./ui/StatusRow";

/**
 * The first browse column (DESIGN.md → Layout): every register, grouped under a
 * sticky provider row. Selection follows the arrow keys and a click, and
 * selecting a row opens its page. Every group starts open; a group's chevron,
 * ← / →, and the header's one toggle fold them, remembered per user. Pressing a
 * collapsed group's row also opens it, and never closes one. Collapsing a group
 * never moves the page.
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
  const controller = createTreeController();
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
  /** The hierarchy: the rows themselves are drawn flat. */
  const items = createMemo(() =>
    nodes().map(({ id, name, children }) => ({
      value: id,
      label: name,
      children: children.length
        ? children.map((child) => ({ value: child.id, label: child.name }))
        : undefined,
    })),
  );
  const expandable = createMemo(() =>
    loading()
      ? []
      : nodes()
          .filter((node) => node.children.length > 0)
          .map((node) => node.id),
  );
  const [collapsed, setCollapsed] = createSignal(readCollapsed());
  const expanded = createMemo(() =>
    expandable().filter((id) => !collapsed().has(id)),
  );

  function onExpandedChange(keys: readonly string[]): void {
    const next = new Set(expandable().filter((id) => !keys.includes(id)));
    setCollapsed(next);
    writeCollapsed(next);
  }

  function open(key: string): void {
    const href = hrefs().get(key);
    if (href === undefined) return;
    if (key !== currentKey()) props.onBrowse?.(key);
    router.navigate(href);
  }

  /** A press on a row, by pointer, Enter or Space: its page, and its group
   * opened, never closed. The open page's own row does nothing but that. */
  function press(key: string): void {
    const here = current();
    if (here?.key !== key || !here.exact) open(key);
    if (expandable().includes(key)) controller.expand(key);
    props.onChoose?.();
  }

  // Captured: ahead of the tree, which would take → on an open group for
  // itself, and Escape for nothing.
  function onKeyDown(event: KeyboardEvent): void {
    if (event.key === "Escape" && props.onEscape) {
      event.preventDefault();
      event.stopPropagation();
      props.onEscape();
      return;
    }
    const row = (event.target as Element).closest('[role="treeitem"]');
    if (
      isPlainArrow(event, "ArrowRight") &&
      row !== null &&
      (!row.hasAttribute("aria-expanded") ||
        (row.getAttribute("aria-expanded") === "true" &&
          row.getAttribute("aria-current") === "page")) &&
      focusBrowseColumn("variables")
    ) {
      event.preventDefault();
      event.stopPropagation();
    }
  }

  /** Tab into the tree lands on the open page's row, or on the collapsed group that
   * hides it: the library keeps the tab stop on the row last focused, or gives it to
   * the first. Not on a press, which goes where the pointer is. */
  function onFocusIn(event: FocusEvent): void {
    const { target, relatedTarget } = event;
    if (relatedTarget instanceof Node && box.contains(relatedTarget)) return;
    if (currentKey() !== null && (target as Element).matches(":focus-visible"))
      focusBrowseColumn("registers");
  }

  // The open page's row comes into view when the page was reached from outside the
  // tree (a load, a link, a search result, the history). By hand: the controller's
  // `reveal` also opens the row's group and takes focus, and `scrollIntoView` would
  // scroll the page too. A row in a collapsed group has nothing to show.
  createEffect(
    // The route, not the row: another page under the same register counts too.
    () => (loading() ? null : route()),
    (at) => {
      if (at === null) return;
      const frame = requestAnimationFrame(() => {
        const row = box.querySelector(
          '[data-slot="tree-label"][data-selected]',
        );
        if (!row || box.contains(document.activeElement)) return;
        const at = row.getBoundingClientRect();
        const view = box.getBoundingClientRect();
        // A group's row sticks to the top, one row tall.
        if (at.top < view.top + at.height || at.bottom > view.bottom)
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
        <span class="micro-label">Registers</span>
        <Show when={expandable().length > 0}>
          <Button
            variant="ghost"
            onPress={() =>
              expanded().length > 0
                ? controller.collapseAll()
                : controller.expandAll()
            }
          >
            {expanded().length > 0 ? "Collapse all" : "Expand all"}
          </Button>
        </Show>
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
                The register list did not load. Reload the page to try again.
              </StatusRow>
            }
          >
            <Tree
              aria-label={
                families().value?.length
                  ? "Registers and classifications"
                  : "Registers"
              }
              class={styles.tree}
              controller={controller}
              items={items()}
              activation="automatic"
              expandOnPress={false}
              value={currentKey()}
              onValueChange={(value, details) => {
                if (isTypeahead(details)) details.cancel();
                else if (details.reason === "list-navigation") {
                  // ← moves focus to the group's row and the page stays: ←, ←
                  // folds the group.
                  if (
                    value === null ||
                    (details.event instanceof KeyboardEvent &&
                      details.event.key === "ArrowLeft")
                  )
                    details.cancel();
                  else open(value);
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
              onExpandedChange={onExpandedChange}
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
                    <Show when={expanded().includes(node().id)}>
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
  const branch = () => props.node.children.length > 0;
  return (
    <TreeItem
      value={props.node.id}
      label={props.node.name}
      class={styles.item}
      // Set here and not through the tree's `current`, which also opens the
      // row's group: a group this user collapsed stays collapsed. "page" only on
      // the row whose own page is open; "true" on the register row while a page
      // under it is.
      aria-current={
        props.current?.key !== props.node.id
          ? undefined
          : props.current.exact
            ? "page"
            : "true"
      }
      // ← from the variables column lands here when a collapse hides the row.
      data-holds-current={
        props.current?.key.startsWith(`${props.node.id}/`) ? "" : undefined
      }
    >
      <TreeItemLabel
        class={[styles.row, { [styles.separated]: !!props.node.separated }]}
      >
        <Show when={branch()} fallback={<span class={styles.chevronSpacer} />}>
          <TreeItemIndicator class={styles.chevron}>
            <span class={styles.triangle} />
          </TreeItemIndicator>
        </Show>
        <span class={styles.name}>{props.node.name}</span>
      </TreeItemLabel>
    </TreeItem>
  );
}
