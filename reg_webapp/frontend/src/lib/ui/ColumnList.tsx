import type { JSX } from "@solidjs/web";
import { createVirtualizer } from "@ui-sdk/core";
import {
  createListboxController,
  Listbox,
  ListboxGroup,
  ListboxGroupLabel,
  ListboxItem,
} from "@ui-sdk/solid/listbox";
import {
  createEffect,
  createMemo,
  createSignal,
  For,
  onSettled,
  Show,
} from "solid-js";
import type { ColumnItem, ColumnSection } from "../column_items";
import { router } from "../router";
import { isPlainArrow, isTypeahead } from "../typeahead";
import styles from "./ColumnList.module.css";
import { focusBrowseColumn } from "./column_keys";
import { followSelection } from "./follow_selection";
import { Skeleton } from "./Skeleton";
import { StatusRow } from "./StatusRow";

export interface ColumnListProps {
  label: string;
  /** Whose items these are: the header reads "<label> in <subject>". */
  subject?: string;
  /** The page the header links to: the subject's, or the whole list's. */
  href?: string;
  /** Whose list it is: a change re-roots it. None draws no filter box. */
  root?: string;
  /** The column's filter box, in a row of its own under the header. */
  filter?: JSX.Element;
  /** Null while the items load. */
  sections: readonly ColumnSection[] | null;
  /** How many rows the list holds with no filter. */
  size: number;
  /** The item whose page is open, or null. */
  selectedId: string | null;
  /** True when that page is the item's own, not one under it. */
  selectedExact: boolean;
  /** Shown in place of the list when there are no items. */
  empty: string;
  /** Shown in place of the list when the items did not load. */
  error: string | null;
  class?: string;
}

/** Over this many rows only the rows in view render: 4,378 on /catalog/scb. Under
 * it every row does, so find-in-page works in every browser. */
const VIRTUALIZE_OVER = 1500;

/** A row of the virtual list: a section's header, or an item with its place in the
 * whole list and in its section. */
type Row =
  | { kind: "header"; key: string }
  | {
      kind: "item";
      key: string;
      item: ColumnItem;
      at: number;
      place: number;
      of: number;
    };
type ItemRow = Extract<Row, { kind: "item" }>;

/** A section as drawn: a box over all of its rows, rendered or not, so its header
 * is a real group label and sticks only as long as its own rows last. */
interface Box {
  section: ColumnSection;
  /** The header's place in the virtual list; null in a flat list. */
  header: number | null;
  top: number;
  height: number;
  rows: { row: ItemRow; index: number; top: number }[];
}

/**
 * The second browse column (DESIGN.md → ColumnList): a `label` header, then the
 * items, the current page's selected. Selection follows the arrow keys and a
 * click, and selecting an item opens its page; type-ahead moves focus only. ←
 * moves back to the register column.
 */
export function ColumnList(
  props: ColumnListProps & { renderName: (item: ColumnItem) => JSX.Element },
) {
  const controller = createListboxController();
  let nav!: HTMLElement;
  let scroller!: HTMLDivElement;
  let bar!: HTMLSpanElement;

  const name = () =>
    props.subject === undefined
      ? props.label
      : `${props.label} in ${props.subject}`;
  /** The sections with rows: an emptied one (the filter's) draws no header. */
  const sections = createMemo(() =>
    (props.sections ?? []).filter((section) => section.items.length > 0),
  );
  const rows = createMemo(() => {
    let at = 0;
    return sections().flatMap((section): Row[] => [
      ...(section.label === null
        ? []
        : [{ kind: "header" as const, key: `header:${section.id}` }]),
      ...section.items.map((item, i) => ({
        kind: "item" as const,
        key: item.id,
        item,
        at: at++,
        place: i + 1,
        of: section.items.length,
      })),
    ]);
  });
  const items = createMemo(() =>
    sections().flatMap((section) =>
      section.items.map((item) => ({
        value: item.id,
        label: item.label ?? item.name,
      })),
    ),
  );
  const byId = createMemo(
    () =>
      new Map(
        rows().flatMap((row, index) =>
          row.kind === "item" ? [[row.key, { row, index }] as const] : [],
        ),
      ),
  );

  // The virtualizer calls back outside any tracking scope: it reads these plain
  // copies, which the effect under it keeps current.
  let drawn: {
    rows: Row[];
    sections: ColumnSection[];
    all: boolean;
    kept: number[];
    byId: ReturnType<typeof byId>;
  } = { rows: [], sections: [], all: true, kept: [], byId: new Map() };
  /** The row the list is moving focus to, and the one that has it: until a row out
   * of view has rendered, the old one keeps focus, so both stay rendered. */
  let highlighted: string | null = null;
  let focused: string | null = null;
  const virtual = createVirtualizer({
    count: () => drawn.rows.length,
    key: (index) => drawn.rows[index].key,
    estimate: (index) => (drawn.rows[index].kind === "header" ? 31 : 29),
    // Every section's header, so each box has its height; the focused rows, and
    // the selected one, which holds the tab stop while focus is elsewhere.
    keep: () =>
      drawn.all
        ? drawn.rows.map((_, index) => index)
        : [
            ...drawn.kept,
            ...[highlighted, focused].flatMap((key) => {
              const at = key === null ? undefined : drawn.byId.get(key);
              return at ? [at.index] : [];
            }),
          ],
    findable: (index) => {
      const row = drawn.rows[index];
      return row.kind === "item" ? (row.item.label ?? row.item.name) : "";
    },
  });
  const [boxes, setBoxes] = createSignal<Box[]>([]);
  const [height, setHeight] = createSignal(0);
  /** The virtualizer's rows as section boxes, with the row objects they were
   * computed from: a row index is never read against a newer, shorter list. */
  function sync(): void {
    const next: Box[] = [];
    let section = 0;
    for (const { index, start } of virtual.items()) {
      const row = drawn.rows[index];
      if (row.kind === "header" || next.length === 0) {
        next.push({
          section: drawn.sections[section++],
          header: row.kind === "header" ? index : null,
          // A list without sections has no box of its own: its rows are placed
          // in the list.
          top: row.kind === "header" ? start : 0,
          height: 0,
          rows: [],
        });
      }
      const box = next[next.length - 1];
      if (row.kind === "item")
        box.rows.push({ row, index, top: start - box.top });
    }
    const size = virtual.size();
    next.forEach((box, i) => {
      box.height = (next[i + 1]?.top ?? size) - box.top;
    });
    setBoxes(next);
    setHeight(size);
  }

  onSettled(() => {
    const disconnect = virtual.connect(scroller, { findable: true });
    const unsubscribe = virtual.subscribe(sync);
    const unfollow = followSelection(scroller, bar);
    nav.addEventListener("keydown", onKeyDown, true);
    return () => {
      nav.removeEventListener("keydown", onKeyDown, true);
      stay();
      cancelAnimationFrame(revealing);
      cancelAnimationFrame(settling);
      cancelAnimationFrame(arriving);
      unfollow();
      unsubscribe();
      disconnect();
    };
  });

  const elements = new Map<string, HTMLElement>();
  const listHasFocus = () => scroller.contains(document.activeElement);

  /** Bring a row into view and hold it there until it stops moving: rows are
   * measured only once rendered (names wrap), and each measurement moves the rows
   * after it.
   * simplify: a frame loop capped at 30 frames; drop it if the virtualizer
   * gains a settle callback. */
  let revealing = 0;
  /** The frame that waits for the open page's row to render. */
  let settling = 0;
  /** The one that moves focus to a row under a new root. It outlives a further run
   * of the effect, which would lose the focus. */
  let arriving = 0;
  function reveal(key: string): void {
    const at = drawn.byId.get(key);
    if (at === undefined) return;
    if (!elements.has(key)) virtual.scrollToIndex(at.index);
    cancelAnimationFrame(revealing);
    let frames = 0;
    let still = 0;
    let last = Number.NaN;
    const step = () => {
      const element = elements.get(key);
      element?.scrollIntoView({ block: "nearest" });
      const top = element?.getBoundingClientRect().top;
      // The rows around it render a frame or two after a jump, and then move it.
      still = top !== undefined && top === last ? still + 1 : 0;
      if (still === 3 || ++frames >= 30) return;
      last = top ?? Number.NaN;
      revealing = requestAnimationFrame(step);
    };
    step();
  }

  /** The root a leaving row was pressed under. The list then re-roots under
   * another register and its rows go and come back, so focus returns to the opened
   * row, until the reader next presses a key or the pointer. */
  let left: string | null = null;
  /** The open page's row, brought into view when it became so. */
  let inView: string | null = null;
  const stay = () => {
    left = null;
    document.removeEventListener("keydown", stay, true);
    document.removeEventListener("pointerdown", stay, true);
  };
  function open(item: ColumnItem): void {
    if (item.leaves) {
      left = props.root ?? null;
      document.addEventListener("keydown", stay, true);
      document.addEventListener("pointerdown", stay, true);
    }
    router.navigate(item.href);
  }

  createEffect(
    () => ({
      rows: rows(),
      sections: sections(),
      byId: byId(),
      selected: props.selectedId,
      all: props.size <= VIRTUALIZE_OVER,
      root: props.root,
    }),
    (next) => {
      const selected =
        next.selected === null
          ? undefined
          : next.byId.get(next.selected)?.index;
      drawn = {
        rows: next.rows,
        sections: next.sections,
        all: next.all,
        byId: next.byId,
        kept: [
          ...next.rows.flatMap((row, i) => (row.kind === "header" ? [i] : [])),
          ...(selected === undefined ? [] : [selected]),
        ],
      };
      virtual.refresh();
      sync();
      cancelAnimationFrame(settling);
      if (next.rows.length === 0) {
        // The list goes, and its scroll position with it.
        inView = null;
        return;
      }
      const target =
        next.selected ??
        next.rows.find((row) => row.kind === "item" && !row.item.leaves)?.key;
      const arrived = left !== null && left !== next.root;
      if (arrived && target !== undefined) {
        stay();
        highlighted = target;
        virtual.refresh();
        sync();
        inView = next.selected;
        cancelAnimationFrame(arriving);
        // The row renders in the flush after this one.
        arriving = requestAnimationFrame(() => {
          if (document.activeElement !== document.body && !listHasFocus())
            return;
          controller.highlight(target);
          controller.focus();
          reveal(target);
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
          if (turned) reveal(key);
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

  const option = (at: () => Box["rows"][number]) => {
    const item = () => at().row.item;
    const selected = () => item().id === props.selectedId;
    let element!: HTMLElement;
    // Bound to an index, so measured again under a new one.
    const index = createMemo(() => at().index);
    createEffect(index, (current) => virtual.measure(current, element));
    onSettled(() => {
      const key = at().row.key;
      elements.set(key, element);
      return () => {
        if (elements.get(key) === element) elements.delete(key);
      };
    });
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
        // Its place in its own section, not in the whole list ("2 of 4378").
        aria-posinset={at().row.place}
        aria-setsize={at().row.of}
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
    <nav
      ref={nav}
      class={[styles.column, props.class]}
      aria-label={name()}
      data-browse-column="variables"
    >
      <div class={styles.header}>
        <span
          class={[
            "micro-label",
            styles.label,
            { [styles.linked]: props.href !== undefined },
          ]}
          title={props.subject === undefined ? undefined : name()}
        >
          <Show when={props.href} fallback={name()}>
            {(href) => (
              <>
                {props.subject === undefined ? "" : `${props.label} in `}
                <a class="link" href={href()}>
                  {props.subject ?? props.label}
                </a>
              </>
            )}
          </Show>
        </span>
      </div>
      <Show when={props.root !== undefined}>
        <div class={styles.filter}>{props.filter}</div>
      </Show>
      <div
        ref={scroller}
        class={[
          styles.scroller,
          { [styles.headed]: sections()[0]?.label != null },
        ]}
        onFocusIn={(event) => {
          const row = (event.target as Element).closest("[data-key]");
          focused = row?.getAttribute("data-key") ?? null;
        }}
        onFocusOut={(event) => {
          const to = event.relatedTarget;
          if (to instanceof Node && scroller.contains(to)) return;
          // Tab, or → from the registers, comes back to the open page's row.
          highlighted = null;
          focused = null;
          if (props.selectedId !== null) controller.highlight(props.selectedId);
        }}
      >
        <Show
          when={props.error === null}
          fallback={
            <StatusRow tone="error" live="alert" class={styles.error}>
              {props.error}
            </StatusRow>
          }
        >
          <Show
            when={props.sections !== null}
            fallback={
              <div class={styles.note} aria-busy="true">
                <Skeleton count={8} />
              </div>
            }
          >
            <Show
              when={items().length > 0}
              fallback={<p class={styles.note}>{props.empty}</p>}
            >
              <Listbox
                aria-label={name()}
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
                  highlighted = value;
                  reveal(value);
                }}
                onValueChange={(value, details) => {
                  const item =
                    value === null ? undefined : byId().get(value)?.row.item;
                  // A leaving row opens on a click, Enter or Space, not as the
                  // arrows pass it: walking the list does not re-root it.
                  if (
                    item === undefined ||
                    isTypeahead(details) ||
                    (item.leaves && details.reason === "list-navigation")
                  )
                    details.cancel();
                  else open(item);
                }}
              >
                <For each={boxes()} keyed={(box) => box.section.id}>
                  {(box) => (
                    <Show
                      when={box().header !== null}
                      fallback={
                        <For each={box().rows} keyed={(at) => at.row.key}>
                          {option}
                        </For>
                      }
                    >
                      <ListboxGroup
                        class={styles.group}
                        style={{
                          top: `${box().top}px`,
                          height: `${box().height}px`,
                        }}
                      >
                        <SectionHeader
                          label={box().section.label ?? ""}
                          first={box().top === 0}
                          index={box().header ?? 0}
                          measure={virtual.measure}
                        />
                        <For each={box().rows} keyed={(at) => at.row.key}>
                          {option}
                        </For>
                      </ListboxGroup>
                    </Show>
                  )}
                </For>
              </Listbox>
            </Show>
          </Show>
        </Show>
        <span ref={bar} class={styles.selectionBar} aria-hidden="true" hidden />
      </div>
    </nav>
  );
}

function SectionHeader(props: {
  label: string;
  first: boolean;
  index: number;
  measure: (index: number, el: HTMLElement | null) => () => void;
}) {
  let element!: HTMLElement;
  const index = createMemo(() => props.index);
  createEffect(index, (current) => props.measure(current, element));
  return (
    <ListboxGroupLabel
      ref={(node: HTMLElement) => {
        element = node;
      }}
      class={styles.register}
      title={props.label}
      data-first={props.first ? "" : undefined}
    >
      {props.label}
    </ListboxGroupLabel>
  );
}
