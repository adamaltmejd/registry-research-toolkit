import {
  createTreeController,
  Tree,
  TreeGroup,
  TreeItem,
  TreeItemIndicator,
  TreeItemLabel,
} from "@ui-sdk/solid/tree";
import { createEffect, createMemo, createSignal, For, Show } from "solid-js";
import type { BrowseNode } from "./data";
import { spikeLog } from "./log";
import { navigate } from "./router";

const COLLAPSED_KEY = "spike:browse_collapsed";

function readCollapsed(): Set<string> {
  try {
    const stored: unknown = JSON.parse(localStorage.getItem(COLLAPSED_KEY) ?? "[]");
    return new Set(Array.isArray(stored) ? stored.filter((v): v is string => typeof v === "string") : []);
  } catch {
    return new Set();
  }
}

export interface CurrentRow {
  key: string;
  exact: boolean;
}

export const treeController = createTreeController();

/** The React BrowseTree's behavior, on UI SDK's Tree: selection follows the
 * arrows and opens the row's page; type-ahead moves focus only; a press on a
 * collapsed group opens it and never closes one; collapse state persists; →
 * on a leaf hands focus to the next column. */
export function BrowseTree(props: {
  nodes: BrowseNode[];
  current: CurrentRow | null;
  onRight: () => boolean;
}) {
  const [collapsed, setCollapsed] = createSignal(readCollapsed());
  const expandable = createMemo(() => props.nodes.filter((n) => n.children.length > 0).map((n) => n.id));
  const expanded = createMemo(() => expandable().filter((id) => !collapsed().has(id)));
  createEffect(expanded, (keys) => spikeLog("tree.expanded.committed", { keys }));
  const hrefs = createMemo(
    () => new Map(props.nodes.flatMap((n) => [[n.id, n.href] as const, ...n.children.map((c) => [c.id, c.href] as const)])),
  );

  function setExpanded(keys: string[]): void {
    const next = new Set(expandable().filter((id) => !keys.includes(id)));
    setCollapsed(next);
    try {
      localStorage.setItem(COLLAPSED_KEY, JSON.stringify([...next]));
    } catch {
      // The collapse state lasts this session only.
    }
  }

  function onKeyDownCapture(event: KeyboardEvent): void {
    const row = (event.target as Element).closest('[role="treeitem"]');
    if (
      event.key === "ArrowRight" &&
      !event.altKey &&
      row !== null &&
      !row.hasAttribute("aria-expanded") &&
      props.onRight()
    ) {
      event.preventDefault();
      event.stopPropagation();
    }
  }

  return (
    <nav aria-label="Catalog" class="column" ref={(el) => el.addEventListener("keydown", onKeyDownCapture, { capture: true })}>
      <div class="column-header">
        <span class="micro-label">Registers</span>
        <button
          type="button"
          class="ghost-button"
          onClick={() => (expanded().length > 0 ? treeController.collapseAll() : treeController.expandAll())}
        >
          {expanded().length > 0 ? "Collapse all" : "Expand all"}
        </button>
      </div>
      <div class="scroller">
        <Tree
          aria-label="Registers"
          class="tree"
          controller={treeController}
          activation="automatic"
          // The indicator, ← and "Collapse all" close groups; a press only opens one.
          expandOnPress={false}
          value={props.current?.key ?? null}
          onValueChange={(value, details) => {
            const event = details.event as KeyboardEvent | undefined;
            spikeLog("tree.value", { value, reason: details.reason, key: event?.key });
            // Type-ahead moves focus only (DESIGN.md → BrowseTree).
            if (details.reason === "list-navigation" && event?.key !== undefined && event.key.length === 1) {
              details.cancel();
              return;
            }
            const target = typeof value === "string" ? hrefs().get(value) : undefined;
            if (target !== undefined) navigate(target);
          }}
          current={props.current?.exact ? props.current.key : null}
          expanded={expanded()}
          onExpandedChange={(keys, details) => {
            spikeLog("tree.expanded", { keys, reason: details.reason });
            setExpanded(keys);
          }}
          onAction={(value) => {
            spikeLog("tree.action", { value });
            // A press on a collapsed group opens it, never closes one.
            if (expandable().includes(value) && !expanded().includes(value)) treeController.expand(value);
            // A press on the register row while a page under it is open opens
            // the register's own page (no selection change fires).
            if (props.current?.key === value && !props.current.exact) {
              const target = hrefs().get(value);
              if (target !== undefined) navigate(target);
            }
          }}
        >
          <For each={props.nodes} keyed={(n) => n.id}>
            {(node) => <Row node={node()} current={props.current} />}
          </For>
        </Tree>
      </div>
    </nav>
  );
}

function Row(props: { node: BrowseNode; current: CurrentRow | null }) {
  // "page" (UI SDK's `current`) only on the row whose own page is open; "true"
  // on the register row while a page under it is open.
  const underCurrent = () => props.current?.key === props.node.id && !props.current.exact;
  return (
    <TreeItem value={props.node.id} label={props.node.name} class="row" aria-current={underCurrent() ? "true" : undefined}>
      <TreeItemLabel class="row-label">
        <Show when={props.node.children.length > 0} fallback={<span class="chevron-spacer" />}>
          <TreeItemIndicator class="chevron" />
        </Show>
        <span class="name">{props.node.name}</span>
      </TreeItemLabel>
      <Show when={props.node.children.length > 0}>
        <TreeGroup>
          <For each={props.node.children} keyed={(c) => c.id}>
            {(child) => <Row node={child()} current={props.current} />}
          </For>
        </TreeGroup>
      </Show>
    </TreeItem>
  );
}
