import type { JSX } from "@solidjs/web";
import { createEffect, onSettled, Show } from "solid-js";
import styles from "./ColumnList.module.css";
import { followSelection } from "./follow_selection";
import { Skeleton } from "./Skeleton";
import { StatusRow } from "./StatusRow";

export interface ColumnShellProps {
  label: string;
  /** Whose items these are: the header reads "<label> in <subject>". */
  subject?: string;
  /** The page the header links to: the subject's, or the whole list's. */
  href?: string;
  /** The column's filter box, in a row of its own under the header. */
  filter?: JSX.Element;
  /** Whether there is a filter box: not without a list to filter. */
  filterable: boolean;
  /** The filter's text: its first hits come into view as it changes. */
  needle: string;
  /** Shown in place of the list when the items did not load. */
  error: string | null;
  loading: boolean;
  /** Shown in place of the list when there are no items. */
  empty: string | null;
  class?: string;
  /** The list's scroll box. */
  scroller: (element: HTMLDivElement) => void;
  /** Keys the list takes before the library's parts do. */
  onKeyDown: (event: KeyboardEvent) => void;
  onFocusIn: (event: FocusEvent) => void;
  onFocusOut: (event: FocusEvent) => void;
  children: JSX.Element;
}

/** A browse column around its list (DESIGN.md → ColumnList): the header, the
 * filter box, and the scroll box with the selection bar. */
export function ColumnShell(props: ColumnShellProps) {
  let nav!: HTMLElement;
  let scroller!: HTMLDivElement;
  let bar!: HTMLSpanElement;
  const name = () =>
    props.subject === undefined
      ? props.label
      : `${props.label} in ${props.subject}`;

  // A filtered list is read from its top, not from where the whole one stood.
  createEffect(
    () => props.needle.trim(),
    (needle) => {
      if (needle) scroller.scrollTop = 0;
    },
  );
  onSettled(() => {
    const listener = props.onKeyDown;
    const unfollow = followSelection(scroller, bar);
    nav.addEventListener("keydown", listener, true);
    return () => {
      nav.removeEventListener("keydown", listener, true);
      unfollow();
    };
  });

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
      <Show when={props.filterable}>
        <div class={styles.filter}>{props.filter}</div>
      </Show>
      <div
        ref={(element: HTMLDivElement) => {
          scroller = element;
          props.scroller(element);
        }}
        class={styles.scroller}
        onFocusIn={(event) => props.onFocusIn(event)}
        onFocusOut={(event) => props.onFocusOut(event)}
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
            when={!props.loading}
            fallback={
              <div class={styles.note} aria-busy="true">
                <Skeleton count={8} />
              </div>
            }
          >
            <Show
              when={props.empty === null}
              fallback={<p class={styles.note}>{props.empty}</p>}
            >
              {props.children}
            </Show>
          </Show>
        </Show>
        <span ref={bar} class={styles.selectionBar} aria-hidden="true" hidden />
      </div>
    </nav>
  );
}
