import type { JSX } from "@solidjs/web";
import { Dynamic } from "@solidjs/web";
import { Show } from "solid-js";
import styles from "./Panel.module.css";

/** The unit of grouping (DESIGN.md → Components): a `label`-level title over a
 * body, on the raised surface. Omit-when-empty is the caller's concern: a Panel
 * always renders its chrome. */
export function Panel(props: {
  /** None where the body heads itself (a VariableRowList's axis row). */
  title?: JSX.Element;
  action?: JSX.Element;
  headingLevel?: 2 | 3;
  /** No body padding: the body is a table or list that owns its own. */
  flush?: boolean;
  children: JSX.Element;
}) {
  const Heading = (own: { class: JSX.ClassValue; children: JSX.Element }) => (
    <Dynamic
      component={props.headingLevel === 3 ? "h3" : "h2"}
      class={own.class}
    >
      {own.children}
    </Dynamic>
  );
  return (
    <section class={styles.panel}>
      <Show when={props.title}>
        {(title) => (
          <Show
            when={props.action}
            fallback={
              <Heading class={["micro-label", styles.title]}>{title()}</Heading>
            }
          >
            {(action) => (
              <header class={styles.header}>
                <Heading class="micro-label">{title()}</Heading>
                {action()}
              </header>
            )}
          </Show>
        )}
      </Show>
      <div class={props.flush ? undefined : styles.body}>{props.children}</div>
    </section>
  );
}
