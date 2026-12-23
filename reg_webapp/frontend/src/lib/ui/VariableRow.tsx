import type { JSX } from "@solidjs/web";
import { createUniqueId, For, onSettled, Show } from "solid-js";
import { router } from "../router";
import type { YearRun } from "../study_window";
import { type Entity, EntityPill } from "./EntityPill";
import styles from "./VariableRow.module.css";
import { YearAxis, type YearSpan, YearTrack } from "./YearTrack";

// simplify: one row per history entry until reload; cap if long sessions weigh.
const left = new Map<string, { href: string; top: number }>();

/** A count on a row, as its entity's pill: "4 tables". */
export interface RowCount {
  entity: Entity;
  count: number;
  /** The word after the number, in the count's number ("1 table"). */
  word: string;
}

/**
 * One row of a pane's list (DESIGN.md → Time → VariableRow): a variable in a
 * register's list, or a register in a provider's. The in-project dot, the
 * name in the text face (no FQID: the page already says where the rows live),
 * and a thin `YearTrack` on the pane's axis with the study window as an
 * `accent-bg` block, so a row that does not cover the window shows before it
 * is added. A provider's register row adds the register's description under
 * the name and its counts as pills (#2404). A register's table row carries its
 * filter pills for a name, no link and no project mark (#2110). Never a table
 * row in the HTML sense: the list's one header is its axis, with the counts'
 * headings where the rows carry counts.
 */
export function VariableRow(props: {
  /** The variable's name, or it with a filter's match marked; on a register's
   * table row, its filter pills. */
  name: JSX.Element;
  /** Under the name: what of a group a filter matched. */
  matched?: JSX.Element;
  /** The row's own page; the name links there. A table row has none. */
  href?: string;
  /** Something of this row is in the open project: the dot and the wash. */
  inProject?: boolean;
  /** A table's row for one of its databases, set in under the table's. */
  indent?: boolean;
  /** The years delivered, merged and ordered; empty draws a bare track. */
  coverage: readonly YearRun[];
  /** The delivered years in words (`segmentYears`). */
  years: string;
  /** The pane's axis, shared by every row. */
  axis: YearSpan;
  /** The study window, as a block on the track; null draws none. */
  window: YearSpan | null;
  /** Under the name, cut at about four lines (a provider's register row). */
  description?: string | null;
  /** One per heading in the list's `counts`, in its order. */
  counts?: readonly RowCount[];
}) {
  const marked = () => (props.inProject ? "" : undefined);
  return (
    <li class={styles.row} data-in-project={marked()}>
      <span class={styles.dot} data-in-project={marked()} aria-hidden="true" />
      <div class={styles.head} data-indent={props.indent ? "" : undefined}>
        <Show when={props.href} fallback={props.name}>
          {(href) => (
            <a class={["link", styles.name]} href={href()}>
              {props.name}
            </a>
          )}
        </Show>
        {props.matched}
        <Show when={props.inProject}>
          <span class="visually-hidden">, in the project</span>
        </Show>
        <Show when={props.description}>
          <p class={styles.description}>{props.description}</p>
        </Show>
      </div>
      <Show when={props.counts}>
        {(counts) => (
          <div class={styles.counts}>
            <For each={counts()} keyed={(count) => count.entity}>
              {(count) => (
                <span class={styles.count}>
                  <EntityPill
                    entity={count().entity}
                    name={
                      <>
                        {count().count}
                        <span class={styles.countWord}>
                          {` ${count().word}`}
                        </span>
                      </>
                    }
                  />
                </span>
              )}
            </For>
          </div>
        )}
      </Show>
      <span class={styles.bar}>
        <YearTrack
          coverage={props.coverage}
          years={props.years}
          axis={props.axis}
          window={props.window}
          inProject={props.inProject}
        />
      </span>
    </li>
  );
}

/** The list a pane's VariableRows sit in, under the axis their bars share:
 * its first and last year over the bars' column, beside `label` as the
 * section's heading over the names (DESIGN.md → Time; #2316), and a heading per
 * count between them (#2404). */
export function VariableRowList(props: {
  label: string;
  /** Muted words after the heading: a hint, or a filter's live count. */
  note?: JSX.Element;
  axis: YearSpan;
  /** A column heading per count the rows carry, between the names and the
   * bars on wide screens. Decorative: each count's pill names its word. */
  counts?: readonly string[];
  /** Restore this page's list by row after Back or Forward. */
  restoreScroll?: boolean;
  children: JSX.Element;
}) {
  const labelId = createUniqueId();
  let list!: HTMLUListElement;
  let entry = router.entry;
  const back = router.popped ? left.get(entry) : undefined;
  onSettled(() => {
    if (!props.restoreScroll) return;
    // Router listeners run before the outgoing page is removed or scrolled up.
    const unsubscribe = router.subscribe(() => {
      if (router.entry === entry) return;
      left.delete(entry);
      for (const row of list.children) {
        const href = row.querySelector("a")?.getAttribute("href");
        if (!href) continue;
        const at = row.getBoundingClientRect();
        if (at.bottom <= 0) continue;
        if (at.top < window.innerHeight && window.scrollY > 0)
          left.set(entry, { href, top: at.top });
        break;
      }
      entry = router.entry;
    });
    let frame = 0;
    if (back) {
      frame = requestAnimationFrame(() => {
        const row = list
          .querySelector(`a[href="${CSS.escape(back.href)}"]`)
          ?.closest("li");
        if (!row) return;
        // Reveal the row first: off-screen content uses estimated heights.
        row.scrollIntoView({ block: "start", behavior: "instant" });
        frame = requestAnimationFrame(() => {
          window.scrollBy({
            top: row.getBoundingClientRect().top - back.top,
            behavior: "instant",
          });
        });
      });
    }
    return () => {
      unsubscribe();
      cancelAnimationFrame(frame);
    };
  });
  return (
    <div class={[styles.rows, { [styles.withCounts]: !!props.counts }]}>
      <div class={styles.axisRow}>
        <div class={styles.label}>
          <h2 id={labelId} class="micro-label">
            {props.label}
          </h2>
          {props.note}
        </div>
        <Show when={props.counts}>
          {(counts) => (
            <div
              class={[styles.counts, styles.countHeadings]}
              aria-hidden="true"
            >
              <For each={counts()}>
                {(heading) => <span class="micro-label">{heading}</span>}
              </For>
            </div>
          )}
        </Show>
        <YearAxis axis={props.axis} class={styles.bar} />
      </div>
      <ul ref={list} class={styles.list} aria-labelledby={labelId}>
        {props.children}
      </ul>
    </div>
  );
}
