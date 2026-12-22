import { createMemo, Show } from "solid-js";
import styles from "./Highlight.module.css";
import { matchRange } from "./match_range";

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

/** Under a group a filter keeps for one of its variables: which one. */
export function Matched(props: { name: string; needle: string }) {
  return (
    <span class={styles.matched}>
      <span class="visually-hidden">, </span>
      {"Matches "}
      <Highlight text={props.name} needle={props.needle} />
    </span>
  );
}
