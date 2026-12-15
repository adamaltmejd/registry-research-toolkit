import { createVirtualizer } from "@ui-sdk/core";
import { createListboxController, Listbox, ListboxItem } from "@ui-sdk/solid/listbox";
import { createEffect, createMemo, createSignal, For, onSettled, Show } from "solid-js";
import type { ColumnItem, ColumnSection } from "./data";
import { spikeLog } from "./log";
import { navigate } from "./router";

type Row =
  | { kind: "header"; key: string; label: string }
  | { kind: "item"; key: string; item: ColumnItem; itemIndex: number };

export const listController = createListboxController();

/** The React ColumnList's virtualized path, on UI SDK's Listbox and
 * createVirtualizer: selection follows the arrows and opens the item's page;
 * type-ahead moves focus only; while focus is elsewhere the selected row holds
 * the tab stop and stays rendered; ← hands focus back to the tree. */
export function ColumnList(props: {
  label: string;
  sections: ColumnSection[];
  selectedId: string | null;
  onLeft: () => void;
}) {
  const rows = createMemo<Row[]>(() => {
    let itemIndex = 0;
    return props.sections.flatMap((s) => [
      { kind: "header" as const, key: `h:${s.id}`, label: s.label },
      ...s.items.map((item) => ({ kind: "item" as const, key: item.id, item, itemIndex: itemIndex++ })),
    ]);
  });
  const items = createMemo(() => props.sections.flatMap((s) => s.items.map((i) => ({ value: i.id, label: i.name }))));
  const rowOfItem = createMemo(() => rows().flatMap((r, i) => (r.kind === "item" ? [i] : [])));
  const rowOfId = createMemo(() => new Map(rows().map((r, i) => [r.key, i])));

  let focusedRow: number | null = null;
  // The virtualizer calls back outside any tracking scope: it reads plain
  // copies that the effect below keeps current, then refreshes.
  let rowsNow: Row[] = [];
  let selectedRow: number | undefined;
  const virtual = createVirtualizer({
    count: () => rowsNow.length,
    key: (i: number) => rowsNow[i].key,
    estimate: (i: number) => (rowsNow[i].kind === "header" ? 31 : 29),
    // The focused row, and the selected one (which holds the tab stop while
    // focus is elsewhere), stay rendered wherever the list is scrolled.
    keep: () => {
      return [focusedRow, selectedRow].filter((i): i is number => i !== null && i !== undefined);
    },
  });
  (globalThis as { __virtual?: unknown }).__virtual = virtual;
  const [visible, setVisible] = createSignal(virtual.items());
  const [size, setSize] = createSignal(virtual.size());
  let scroller!: HTMLDivElement;
  // subscribe() reports changes only: a refresh that computes the same rows
  // it already had notifies nobody, so read them after every refresh.
  const sync = () => {
    setVisible(virtual.items());
    setSize(virtual.size());
  };

  onSettled(() => {
    const disconnect = virtual.connect(scroller);
    const unsubscribe = virtual.subscribe(sync);
    virtual.refresh();
    sync();
    return () => {
      unsubscribe();
      disconnect();
    };
  });

  createEffect(
    () => [rows(), props.selectedId === null ? undefined : rowOfId().get(props.selectedId)] as const,
    ([next, selected]) => {
      rowsNow = next;
      selectedRow = selected;
      virtual.refresh();
      sync();
    },
  );

  // While focus is outside the list, the selected row takes the tab stop, so
  // Tab or → from the tree lands on it.
  createEffect(
    () => props.selectedId,
    (id) => {
      if (id !== null && !scroller.contains(document.activeElement)) listController.highlight(id);
    },
  );

  const byId = createMemo(() => new Map(props.sections.flatMap((s) => s.items.map((i) => [i.id, i] as const))));

  return (
    <section class="column" aria-label={props.label}>
      <div class="column-header">
        <span class="micro-label">{props.label}</span>
        <span class="count">{items().length} rows, {visible().length} rendered</span>
      </div>
      <div
        class="scroller"
        ref={scroller}
        onKeyDown={(event) => {
          if (event.key === "ArrowLeft") {
            event.preventDefault();
            props.onLeft();
          }
        }}
        onFocusOut={(event) => {
          const to = event.relatedTarget;
          if (to instanceof Node && scroller.contains(to)) return;
          if (props.selectedId !== null) listController.highlight(props.selectedId);
        }}
      >
        <Listbox
          aria-label={props.label}
          class="list"
          controller={listController}
          items={items()}
          activation="automatic"
          value={props.selectedId}
          keepInView={false}
          onHighlight={(value, details) => {
            const row = rowOfItem()[details.index];
            focusedRow = row ?? null;
            if (row !== undefined) virtual.scrollToIndex(row);
          }}
          onValueChange={(value, details) => {
            const event = details.event as KeyboardEvent | undefined;
            spikeLog("list.value", { value, reason: details.reason, key: event?.key });
            if (details.reason === "list-navigation" && event?.key !== undefined && event.key.length === 1) {
              details.cancel();
              return;
            }
            const item = typeof value === "string" ? byId().get(value) : undefined;
            if (item) navigate(item.href);
          }}
          style={{ position: "relative", height: `${size()}px` }}
        >
          <For each={visible()} keyed={(v) => v.key}>
            {(v) => (
              // The virtualizer's rows trail a shrinking list by one refresh.
              <Show when={rows()[v().index]}>
                {(row) => <VirtualRow row={row()} start={v().start} index={v().index} measure={virtual.measure} />}
              </Show>
            )}
          </For>
        </Listbox>
      </div>
    </section>
  );
}

function VirtualRow(props: {
  row: Row;
  start: number;
  index: number;
  measure: (index: number, el: HTMLElement | null) => () => void;
}) {
  let el!: HTMLDivElement;
  onSettled(() => props.measure(props.index, el));
  const style = () => ({ position: "absolute" as const, top: "0", left: "0", right: "0", transform: `translateY(${props.start}px)` });
  return (
    <Show
      when={props.row.kind === "item" ? props.row : undefined}
      fallback={
        <div ref={el} role="presentation" class="section-header" style={style()}>
          {props.row.kind === "header" ? props.row.label : ""}
        </div>
      }
    >
      {(row) => (
        <ListboxItem ref={el} value={row().key} index={row().itemIndex} label={row().item.name} class="row" style={style()}>
          <span class="name">{row().item.name}</span>
        </ListboxItem>
      )}
    </Show>
  );
}
