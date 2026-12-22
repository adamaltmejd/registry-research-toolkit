import { For } from "solid-js";
import styles from "./CatalogNodeView.module.css";

/** Provider text as prose paragraphs, one per non-blank line. */
export function Paragraphs(props: { text: string }) {
  return (
    <For
      each={props.text.split("\n").filter((line) => line.trim() !== "")}
      keyed={false}
    >
      {(line) => <p class={styles.prose}>{line()}</p>}
    </For>
  );
}
