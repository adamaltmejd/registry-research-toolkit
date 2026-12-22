import type { JSX } from "@solidjs/web";
import { Show } from "solid-js";
import styles from "../../../src/lib/ui/Pill.module.css";
import type { ColumnState } from "../../../src/lib/ui/types";

/** The entity glyphs, on the pill's 14 px box. */
const GLYPHS = {
  table: () => (
    <>
      <rect x="1.5" y="2.5" width="11" height="9" rx="1" />
      <path d="M1.5 5.5h11M1.5 8.5h11M5.5 5.5v6M9.5 5.5v6" />
    </>
  ),
  register: () => (
    <>
      <path d="M4 4.5V2.5a1 1 0 0 1 1-1h7a1 1 0 0 1 1 1v6a1 1 0 0 1-1 1h-1.5" />
      <rect x="1" y="4.5" width="9.5" height="8" rx="1" />
      <rect x="1" y="4.5" width="9.5" height="2.5" fill="currentColor" />
    </>
  ),
  column: () => (
    <>
      <rect x="1.5" y="2.5" width="11" height="9" rx="1" />
      <rect x="5.5" y="2.5" width="3" height="9" fill="currentColor" />
    </>
  ),
};

/** Each entity's hue and glyph: a variable shares the column's glyph. */
const ENTITIES = {
  register: { tone: styles.reg, glyph: GLYPHS.register },
  table: { tone: styles.table, glyph: GLYPHS.table },
  variable: { tone: styles.var, glyph: GLYPHS.column },
  column: { tone: styles.column, glyph: GLYPHS.column },
};

/** A catalog entity by name (DESIGN.md → Components → Pill). */
export function EntityPill(props: {
  entity: keyof typeof ENTITIES;
  /** Empty for a lane span too narrow to hold it. */
  name: string;
  /** Already formatted ("2015–2019", "2020–"). */
  years?: string;
  state?: ColumnState;
  /** Stretches the pill into a lane span; never restyles it. */
  class?: string;
  /** False where the caller's own tooltip gives a cut name. */
  cutTitle?: boolean;
  /** False for a lane span too narrow for the glyph. */
  glyph?: boolean;
}) {
  return (
    <span
      class={[styles.pill, ENTITIES[props.entity].tone, props.class]}
      data-state={props.state}
    >
      <Show when={props.glyph !== false}>
        <svg
          class={styles.glyph}
          viewBox="0 0 14 14"
          width="12"
          height="12"
          aria-hidden="true"
        >
          {ENTITIES[props.entity].glyph()}
        </svg>
      </Show>
      <Show when={props.name !== ""}>
        <span
          class={styles.name}
          onPointerEnter={(event) => {
            if (props.cutTitle !== false) titleWhenCut(event.currentTarget);
          }}
        >
          {props.name}
        </span>
      </Show>
      <Show when={props.years}>
        <span class={styles.years}>{props.years}</span>
      </Show>
    </span>
  );
}

/** Hover text only where the name is cut: set when the pointer arrives, since
 * the pill's width follows its container. */
function titleWhenCut(node: HTMLElement) {
  if (node.scrollWidth > node.clientWidth) node.title = node.textContent ?? "";
  else node.removeAttribute("title");
}
