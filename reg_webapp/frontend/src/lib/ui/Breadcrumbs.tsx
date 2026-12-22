import { For, Show } from "solid-js";
import styles from "./Breadcrumbs.module.css";
import type { BreadcrumbItem } from "./types";

/**
 * The detail pane's path (DESIGN.md → Detail pane): the ancestors' names over
 * the `h1`, ending at the page's parent, which is a link like the others (the
 * `h1` names the page itself). The separator is generated content, so a screen
 * reader reads only the names. `busy` while an ancestor's name is still loading.
 */
export function Breadcrumbs(props: {
  items: readonly BreadcrumbItem[];
  busy?: boolean;
  class?: string;
}) {
  return (
    <Show when={props.items.length > 0}>
      <nav
        aria-label="Breadcrumb"
        aria-busy={props.busy ? "true" : undefined}
        class={props.class}
      >
        <ol class={styles.list}>
          <For each={props.items} keyed={(item) => item.href}>
            {(item) => (
              <li class={styles.crumb}>
                <a href={item().href} class={styles.link}>
                  {item().label}
                </a>
              </li>
            )}
          </For>
        </ol>
      </nav>
    </Show>
  );
}
