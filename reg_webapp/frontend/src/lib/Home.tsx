import { Show } from "solid-js";
import type { StewardConfig } from "./api";
import styles from "./Home.module.css";
import { InlineMarkdown } from "./InlineMarkdown";
import { Landing } from "./Landing";
import { REGKIT_SITE } from "./site";

export function Home(props: {
  config: StewardConfig | null;
  /** `null` while the deployment details are missing: the page then has no name. */
  brand: string | null;
}) {
  return (
    <Show when={!REGKIT_SITE} fallback={<Landing />}>
      <article class={styles.home}>
        <Show
          when={props.brand}
          fallback={<h1 class="visually-hidden">Home</h1>}
        >
          <h1 class={styles.title}>{props.brand}</h1>
        </Show>
        <Show when={props.config?.presentation.description}>
          {(description) => (
            <p class={styles.tagline}>
              <InlineMarkdown text={description()} />
            </p>
          )}
        </Show>
      </article>
    </Show>
  );
}
