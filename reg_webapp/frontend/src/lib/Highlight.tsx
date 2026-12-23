import { createMemo, For, Show } from "solid-js";
import styles from "./Highlight.module.css";
import { matchRange } from "./match_range";

/** `text` with the browse filter's match underlined in `accent` at weight 600
 * (DESIGN.md → Layout → Search filters in place). */
export function Highlight(props: {
  text: string;
  needle: string;
  /** Slash-separated prose names wrap even without a hyphenation dictionary. */
  wrapSlashes?: boolean;
}) {
  const range = createMemo(() =>
    props.needle.trim() === "" ? null : matchRange(props.text, props.needle),
  );
  const text = (value: string) => (
    <Show when={props.wrapSlashes} fallback={value}>
      <For each={value.split("/")} keyed={false}>
        {(part, i) => (
          <>
            {i > 0 && (
              <>
                /<wbr />
              </>
            )}
            {part()}
          </>
        )}
      </For>
    </Show>
  );
  return (
    <Show when={range()} fallback={text(props.text)}>
      {(at) => (
        <>
          {text(props.text.slice(0, at()[0]))}
          <mark class={styles.match}>
            {text(props.text.slice(at()[0], at()[1]))}
          </mark>
          {text(props.text.slice(at()[1]))}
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
