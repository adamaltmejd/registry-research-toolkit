import type { JSX } from "@solidjs/web";
import { For, Show } from "solid-js";
import type { YearRun } from "../study_window";
import styles from "./YearTrack.module.css";

/** Inclusive years. */
export type YearSpan = readonly [number, number];

/**
 * The thin year bar of a list row (DESIGN.md → Time → VariableRow): a hairline
 * track on the pane's axis, the study window as an `accent-bg` block, and the
 * delivered years as ink segments (accent when `inProject`). Every row of a
 * list and its `YearAxis` share one `axis`, so the bars line up under it.
 */
export function YearTrack(props: {
  /** The years delivered, merged and ordered; empty draws a bare track. An
   * open end is drawn to the axis but said as "from" or "through". */
  coverage: readonly YearRun[];
  /** The delivered years in words (`segmentYears`): the cells cannot say a
   * school year. */
  years: string;
  /** The pane's axis, shared by every row. */
  axis: YearSpan;
  /** The study window, as a block on the track; null draws none. */
  window: YearSpan | null;
  inProject?: boolean;
}) {
  // A year is a cell [year, year + 1), so a one-year span has width.
  const place = ([from, to]: YearSpan): JSX.CSSProperties | null => {
    const [first, last] = props.axis;
    const cells = Math.max(1, last - first + 1);
    const a = Math.max(from, first);
    const b = Math.min(to, last);
    if (b < a) return null;
    return {
      left: `${((a - first) / cells) * 100}%`,
      width: `${((b - a + 1) / cells) * 100}%`,
    };
  };
  const words = () =>
    props.coverage.length === 0
      ? "No dated delivery"
      : props.years
        ? `Delivered ${props.years.replace(/\b(From|Through)\b/g, (bound) => bound.toLowerCase())}`
        : "Delivered in every year";
  return (
    // Decorative: the years are read out beside it for assistive tech.
    <span
      class={styles.bar}
      title={words()}
      data-in-project={props.inProject ? "" : undefined}
    >
      <span class={styles.track} aria-hidden="true">
        <Show when={props.window && place(props.window)}>
          {(at) => <span class={styles.window} style={at()} />}
        </Show>
        <For each={props.coverage} keyed={false}>
          {(run) => (
            <Show when={place([run().from, run().to])}>
              {(at) => <span class={styles.segment} style={at()} />}
            </Show>
          )}
        </For>
      </span>
      <span class="visually-hidden">{`${words()}.`}</span>
    </span>
  );
}

/**
 * The axis over a list's `YearTrack`s: its first year at the track's start and
 * its last at the track's end. Decorative: each row states its own years.
 */
export function YearAxis(props: { axis: YearSpan; class?: string }) {
  return (
    <span class={[styles.axis, props.class]} aria-hidden="true">
      <span>{props.axis[0]}</span>
      <span>{props.axis[1]}</span>
    </span>
  );
}
