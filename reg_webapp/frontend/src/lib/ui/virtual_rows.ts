import { createVirtualizer } from "@ui-sdk/core";

/** Over this many rows only the rows in view render, and find-in-page reaches only
 * those: the column has its own filter box. Under it every row does. */
const VIRTUALIZE_OVER = 300;

export interface Placed<R> {
  row: R;
  index: number;
  top: number;
  size: number;
}

/**
 * A browse list's virtual rows: which render and where, and bringing one into
 * view. The virtualizer calls back outside any tracking scope, so it reads the
 * plain copies `set` leaves here.
 */
export function createVirtualRows<R extends { key: string }>(options: {
  estimate: (row: R) => number;
}) {
  let rows: readonly R[] = [];
  let byKey = new Map<string, number>();
  let all = true;
  let pinned: number[] = [];
  /** The row the list is moving focus to, and the one that has it: until a row out
   * of view has rendered, the old one keeps focus, so both stay rendered. */
  const held: { highlighted: string | null; focused: string | null } = {
    highlighted: null,
    focused: null,
  };
  const at = (key: string | null) =>
    key === null ? undefined : byKey.get(key);
  const virtual = createVirtualizer({
    count: () => rows.length,
    key: (index) => rows[index].key,
    estimate: (index) => options.estimate(rows[index]),
    keep: () =>
      all
        ? rows.map((_, index) => index)
        : [
            ...pinned,
            ...[held.highlighted, held.focused].flatMap((key) => at(key) ?? []),
          ],
  });
  const elements = new Map<string, HTMLElement>();
  /** simplify: a frame loop capped at 30 frames; drop it if the virtualizer
   * gains a settle callback. */
  let revealing = 0;

  return {
    held,
    /** The list's rows: `size` is its length unfiltered, `keep` the keys that
     * stay rendered wherever the reader is. So does the first row: it holds the
     * list's tab stop until another row takes it. */
    set(next: readonly R[], size: number, keep: readonly string[]): void {
      rows = next;
      byKey = new Map(next.map((row, index) => [row.key, index]));
      all = size <= VIRTUALIZE_OVER;
      pinned = keep.flatMap((key) => byKey.get(key) ?? []);
      if (next.length > 0) pinned.push(0);
      virtual.refresh();
    },
    has: (key: string) => byKey.has(key),
    refresh: () => virtual.refresh(),
    placed: (): Placed<R>[] =>
      virtual.items().map(({ index, start, size }) => ({
        row: rows[index],
        index,
        top: start,
        size,
      })),
    size: () => virtual.size(),
    measure: (index: number, element: HTMLElement | null) =>
      virtual.measure(index, element),
    /** The element that draws a row, until the returned call. */
    bind(key: string, element: HTMLElement): () => void {
      elements.set(key, element);
      return () => {
        if (elements.get(key) === element) elements.delete(key);
      };
    },
    /** Follow `scroller`, calling `sync` when the rows to draw change. */
    connect(scroller: HTMLElement, sync: () => void): () => void {
      const disconnect = virtual.connect(scroller);
      const unsubscribe = virtual.subscribe(sync);
      return () => {
        cancelAnimationFrame(revealing);
        unsubscribe();
        disconnect();
      };
    },
    /** Leave the list where it is: a reveal still running is dropped. */
    stay: () => cancelAnimationFrame(revealing),
    /** Bring a row into view and hold it there until it stops moving: rows are
     * measured only once rendered (names wrap), and each measurement moves the
     * rows after it. */
    reveal(key: string): void {
      const index = byKey.get(key);
      if (index === undefined) return;
      if (!elements.has(key)) virtual.scrollToIndex(index);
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
    },
  };
}
