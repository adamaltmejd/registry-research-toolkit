import type { JSX } from "@solidjs/web";
import { Show } from "solid-js";
import styles from "./Pill.module.css";
import type { ColumnState } from "./types";

/** The pill hues: an entity's (register, table, variable, the white column),
 * a column type's (identifier, every other type), a steward's database's
 * (no hue) and the sensitive mark's. #2391, #2399, #2110. */
export type PillTone =
  "reg" | "table" | "var" | "column" | "id" | "type" | "database" | "sensitive";

/**
 * The one pill (DESIGN.md → Components → Pill): a glyph in its hue's ink, the
 * name in `text`, and years in muted mono where a caller has them. One size
 * for every pill, so a table pill, a column pill, a span and a filter read as
 * one object (maintainer, #2399, 2026-11-11). Table names wrap; other long names
 * end in an ellipsis and show the whole as hover text only when cut. Callers fix the word
 * and glyph: `EntityPill`, `TypeTag`, `TypePill`.
 */
export function Pill(props: {
  tone: PillTone;
  /** Paths on a 14 px box; decorative, the name carries the meaning. */
  glyph?: JSX.Element;
  /** Already formatted ("2020–2021"). */
  years?: string;
  /** The pill is a link to its page. */
  href?: string;
  /** A page's kind pill ("Variable"): the word at weight 400. */
  kind?: boolean;
  state?: ColumnState;
  /** Stretches the pill (a lane span); never restyles it. */
  class?: string;
  /** False where the caller's own tooltip gives a cut name (a lane span). */
  cutTitle?: boolean;
  /** Empty for a lane span too narrow to hold it. */
  children: JSX.Element;
}) {
  const classes = () => [
    styles.pill,
    styles[props.tone],
    { [styles.kind]: !!props.kind },
    props.class,
  ];
  const body = () => (
    <>
      <Show when={props.glyph}>
        {(glyph) => (
          <svg
            class={styles.glyph}
            viewBox="0 0 14 14"
            width="12"
            height="12"
            aria-hidden="true"
          >
            {glyph()}
          </svg>
        )}
      </Show>
      <Show when={props.children}>
        {(name) => (
          <span
            class={styles.name}
            onPointerEnter={(event) => {
              if (props.cutTitle !== false) titleWhenCut(event.currentTarget);
            }}
          >
            {name()}
          </span>
        )}
      </Show>
      <Show when={props.years}>
        <span class={styles.years}>{props.years}</span>
      </Show>
    </>
  );
  return (
    <Show
      when={props.href}
      fallback={
        <span class={classes()} data-state={props.state}>
          {body()}
        </span>
      }
    >
      {(href) => (
        <a class={classes()} href={href()} data-state={props.state}>
          {body()}
        </a>
      )}
    </Show>
  );
}

/** Hover text only where the name is cut: set when the pointer arrives, since
 * the pill's width follows its container. */
function titleWhenCut(node: HTMLElement) {
  if (node.scrollWidth > node.clientWidth) node.title = node.textContent ?? "";
  else node.removeAttribute("title");
}
