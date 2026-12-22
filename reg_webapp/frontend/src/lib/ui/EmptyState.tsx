import type { JSX } from "@solidjs/web";
import { Show } from "solid-js";
import styles from "./EmptyState.module.css";

/** A quiet empty region (DESIGN.md → Empty and loading states): an `h3`-weight
 * title, a `body-sm` description and a button that names the next action. */
export function EmptyState(props: {
  /** What is empty, as a statement. The next step goes in `action`, never here. */
  title: string;
  description?: string;
  /** The next move: a default `Button` that names it. */
  action?: JSX.Element;
}) {
  return (
    <div class={styles.empty}>
      <p class={styles.title}>{props.title}</p>
      <Show when={props.description}>
        <p class={styles.description}>{props.description}</p>
      </Show>
      <Show when={props.action}>
        {(action) => <div class={styles.action}>{action()}</div>}
      </Show>
    </div>
  );
}
