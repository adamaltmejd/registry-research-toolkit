import type { JSX } from "@solidjs/web";
import {
  createListboxController,
  Listbox,
  ListboxItem,
} from "@ui-sdk/solid/listbox";
import {
  createEffect,
  createMemo,
  createSignal,
  For,
  onSettled,
} from "solid-js";
import type { ColumnItem } from "../column_items";
import { router } from "../router";
import { isPlainArrow, isTypeahead } from "../typeahead";
import styles from "./ColumnList.module.css";
import { ColumnShell, type ColumnShellProps } from "./ColumnShell";
import { focusBrowseColumn } from "./column_keys";
import { arrive } from "./leaving";
import { createVirtualRows, type Placed } from "./virtual_rows";

export interface ColumnListProps
  extends Pick<
    ColumnShellProps,
    | "label"
    | "subject"
    | "href"
    | "filter"
    | "filterable"
    | "needle"
    | "error"
    | "class"
  > {
  /** Null while the items load. */
  items: readonly ColumnItem[] | null;
  /** How many rows the list holds with no filter. */
  size: number;
  /** The item whose page is open, or null. */
  selectedId: string | null;
  /** True when that page is the item's own, not one under it. */
  selectedExact: boolean;
  /** Shown in place of the list when there are no items. */
  empty: string;
}

/** A row of the virtual list: an item and its place in the list. */
interface Row {
  key: string;
  item: ColumnItem;
  at: number;
}

/**
 * The second browse column of a register or of the classifications (DESIGN.md →
 * ColumnList): a flat list, the current page's item selected. Selection follows
 * the arrow keys and a click, and selecting an item opens its page; type-ahead
 * moves focus only. ← moves back to the provider column.
 */
export function ColumnList(
  props: ColumnListProps & { renderName: (item: ColumnItem) => JSX.Element },
) {
  const controller = createListboxController();
  let scroller!: HTMLDivElement;

  const rows = createMemo(() =>
    (props.items ?? []).map((item, at): Row => ({ key: item.id, item, at })),
  );
  const items = createMemo(() =>
    rows().map(({ item }) => ({
      value: item.id,
      label: item.label ?? item.name,
    })),
  );
  const byId = createMemo(
    () => new Map(rows().map((row) => [row.key, row.item])),
  );

  const list = createVirtualRows<Row>({ estimate: () => 29 });
  const [placed, setPlaced] = createSignal<Placed<Row>[]>([]);
  const [height, setHeight] = createSignal(0);
  function sync(): void {
    setPlaced(list.placed());
    setHeight(list.size());
  }

  const listHasFocus = () => scroller.contains(document.activeElement);
  /** The open page's row, brought into view when it became so. */
  let inView: string | null = null;
  /** The filter's text as last drawn. */
  let filtered = "";
  /** The frame that waits for the open page's row to render. */
  let settling = 0;
  /** The one that moves focus to a row after a press elsewhere. It outlives a
   * further run of the effect, which would lose the focus. */
  let arriving = 0;

  onSettled(() => {
    const disconnect = list.connect(scroller, sync);
    return () => {
      cancelAnimationFrame(settling);
      cancelAnimationFrame(arriving);
      disconnect();
    };
  });

  createEffect(
    () => ({
      rows: rows(),
      selected: props.selectedId,
      size: props.size,
      needle: props.needle.trim(),
    }),
    (next) => {
      // A filtered list is read from its first hits: new text keeps the list
      // there, and clearing it brings the open page's row back into view.
      if (next.needle !== filtered) {
        filtered = next.needle;
        inView = next.needle ? next.selected : null;
        list.stay();
      }
      list.set(
        next.rows,
        next.size,
        next.selected === null ? [] : [next.selected],
      );
      sync();
      cancelAnimationFrame(settling);
      if (next.rows.length === 0) {
        // The list goes, and its scroll position with it.
        inView = null;
        return;
      }
      const target = next.selected ?? next.rows[0].key;
      if (arrive()) {
        list.held.highlighted = target;
        list.refresh();
        sync();
        inView = next.selected;
        cancelAnimationFrame(arriving);
        // The row renders in the flush after this one.
        arriving = requestAnimationFrame(() => {
          if (document.activeElement !== document.body && !listHasFocus())
            return;
          controller.highlight(target);
          controller.focus();
          list.reveal(target);
        });
      } else if (next.selected !== null && !listHasFocus()) {
        const key = next.selected;
        // Another page's row comes into view; the filter's changes under the
        // same page leave the list where the reader has it.
        settling = requestAnimationFrame(() => {
          const turned = key !== inView;
          inView = key;
          if (listHasFocus()) return;
          controller.highlight(key);
          if (turned) list.reveal(key);
        });
      } else inView = next.selected;
    },
  );

  // Captured, so the list never sees the ← that leaves it.
  function onKeyDown(event: KeyboardEvent): void {
    if (
      isPlainArrow(event, "ArrowLeft") &&
      (event.target as Element).closest('[role="option"]') &&
      focusBrowseColumn("registers")
    ) {
      event.preventDefault();
      event.stopPropagation();
    }
  }

  const option = (at: () => Placed<Row>) => {
    const item = () => at().row.item;
    const selected = () => item().id === props.selectedId;
    let element!: HTMLElement;
    // Bound to an index, so measured again under a new one.
    const index = createMemo(() => at().index);
    createEffect(index, (current) => list.measure(current, element));
    onSettled(() => list.bind(at().row.key, element));
    // A row selected for a page under it (a group for its member, a
    // classification for its version) opens its own page when pressed: no
    // selection change comes for a row already selected.
    const openOwn = () => {
      if (selected() && !props.selectedExact) router.navigate(item().href);
    };
    return (
      <ListboxItem
        ref={(node: HTMLElement) => {
          element = node;
        }}
        data-key={item().id}
        value={item().id}
        label={item().label ?? item().name}
        index={at().row.at}
        class={[styles.row, styles.placed]}
        style={{ top: `${at().top}px` }}
        aria-label={item().label}
        aria-current={
          !selected() ? undefined : props.selectedExact ? "page" : "true"
        }
        onClick={openOwn}
        onKeyDown={(event: KeyboardEvent) => {
          if (event.key === "Enter" || event.key === " ") openOwn();
        }}
      >
        <span class={styles.name}>{props.renderName(item())}</span>
      </ListboxItem>
    );
  };

  return (
    <ColumnShell
      label={props.label}
      subject={props.subject}
      href={props.href}
      filter={props.filter}
      filterable={props.filterable}
      needle={props.needle}
      error={props.error}
      loading={props.items === null}
      empty={items().length > 0 ? null : props.empty}
      class={props.class}
      scroller={(element) => {
        scroller = element;
      }}
      onKeyDown={onKeyDown}
      onFocusIn={(event) => {
        const row = (event.target as Element).closest("[data-key]");
        const key = row?.getAttribute("data-key") ?? null;
        list.held.focused = key;
        // Entering a row far from those drawn, the browser scrolls to where it
        // was estimated; measuring the rows around it then moves it away.
        const from = event.relatedTarget;
        if (key !== null && from instanceof Node && !scroller.contains(from))
          list.reveal(key);
      }}
      onFocusOut={(event) => {
        const to = event.relatedTarget;
        if (to instanceof Node && scroller.contains(to)) return;
        // Tab comes back to the open page's row, or with none in the list to the
        // row focus left, which stays drawn.
        list.held.focused = null;
        if (props.selectedId !== null && list.has(props.selectedId)) {
          list.held.highlighted = null;
          controller.highlight(props.selectedId);
        }
      }}
    >
      <Listbox
        aria-label={
          props.subject === undefined
            ? props.label
            : `${props.label} in ${props.subject}`
        }
        class={styles.list}
        style={{ position: "relative", height: `${height()}px` }}
        controller={controller}
        items={items()}
        activation="automatic"
        loop={false}
        keepInView={false}
        value={props.selectedId}
        onHighlight={(value) => {
          if (value === null) return;
          list.held.highlighted = value;
          list.reveal(value);
        }}
        onValueChange={(value, details) => {
          const item = value === null ? undefined : byId().get(value);
          if (item === undefined || isTypeahead(details)) details.cancel();
          else router.navigate(item.href);
        }}
      >
        <For each={placed()} keyed={(at) => at.row.key}>
          {option}
        </For>
      </Listbox>
    </ColumnShell>
  );
}
