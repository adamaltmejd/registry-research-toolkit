import type { JSX } from "@solidjs/web";
import { createMemo, Show } from "solid-js";
import styles from "../../../src/lib/ui/StatusRow.module.css";
import type { StatusTone } from "../../../src/lib/ui/types";

const GLYPH: Record<StatusTone, string> = {
  error: "✕",
  warn: "▲",
  info: "i",
  ok: "✓",
};

/** Whether the page has seen a pointer press or a key since it loaded: what
 * separates a row that appears in answer to the reader from one the page
 * loaded with (DESIGN.md → StatusRow). */
let userHasActed = false;
const acted = () => {
  userHasActed = true;
  window.removeEventListener("pointerdown", acted, true);
  window.removeEventListener("keydown", acted, true);
};
window.addEventListener("pointerdown", acted, true);
window.addEventListener("keydown", acted, true);

/** A verdict in one line (DESIGN.md → Components → StatusRow). A null `tone`
 * renders the bare live region, so its first message lands in a region the page
 * already had. */
export function StatusRow(props: {
  tone: StatusTone | null;
  /** `alert` for a failure the reader must hear now, `status` for a result they
   * asked for. Omit for a standing note. */
  live?: "alert" | "status";
  id?: string;
  class?: string;
  /** A control after the text, pushed to the row's end. */
  action?: JSX.Element;
  children?: JSX.Element;
}) {
  const tone = createMemo(() => props.tone);
  // Read again only when the tone changes, so a row on screen never replays it.
  const rises = createMemo(() => tone() !== null && userHasActed);
  return (
    <div
      id={props.id}
      role={props.live}
      class={[
        tone() === null
          ? undefined
          : [
              styles.row,
              styles[tone() as StatusTone],
              { "motion-rise-in": rises() },
            ],
        props.class,
      ]}
    >
      <Show when={tone()}>
        {(shown) => (
          <>
            <span aria-hidden="true">{GLYPH[shown()]}</span>
            <span class={styles.text}>{props.children}</span>
            {props.action}
          </>
        )}
      </Show>
    </div>
  );
}
