import { createMemo, Show } from "solid-js";
import styles from "../../src/lib/Highlight.module.css";
import { matchRange } from "../../src/lib/match_range";

/** `text` with the browse filter's match underlined in `accent` at weight 600
 * (DESIGN.md → Layout → Search filters in place). */
export function Highlight(props: { text: string; needle: string }) {
  const range = createMemo(() =>
    props.needle.trim() === "" ? null : matchRange(props.text, props.needle),
  );
  return (
    <Show when={range()} fallback={props.text}>
      {(at) => (
        <>
          {props.text.slice(0, at()[0])}
          <mark class={styles.match}>{props.text.slice(at()[0], at()[1])}</mark>
          {props.text.slice(at()[1])}
        </>
      )}
    </Show>
  );
}
