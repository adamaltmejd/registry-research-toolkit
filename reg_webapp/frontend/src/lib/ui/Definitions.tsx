import type { JSX } from "@solidjs/web";
import { For, Show } from "solid-js";
import styles from "./Definitions.module.css";
import { type NodeType, TypeTag } from "./TypeTag";

/** One fact: a `label`-level term over prose, or a value the caller renders
 * (a mono identifier, a link). */
export interface Definition {
  term: string;
  value: JSX.Element;
}

/**
 * The head of a detail pane (DESIGN.md → Detail pane; the Definitions mockup):
 * one row of pills (the kind, then the caller's), the `h1`, the facets as a
 * labelled row, then a definition list of `label` terms and `body` values. The
 * breadcrumb above it is the shell's and names what the page belongs to, so
 * there is no member-of line (#2317).
 */
export function Definitions(props: {
  /** The page's kind pill, with its glyph, first in the pill row. A
   * classification's page has none (maintainer, #2317). */
  kind?: NodeType;
  /** More pills after the kind's on the same row: a variable's Type pills. */
  pills?: JSX.Element;
  title: string;
  /** Set where the title is a Swedish name, so that it hyphenates. */
  titleLang?: "sv";
  /** Prose under the title block: a register's or a group's description. */
  description?: string | null;
  /** The subject's facets as a labelled row. */
  facets?: readonly { label: string; value: string }[];
  definitions?: readonly Definition[];
}) {
  return (
    <header class={styles.head}>
      <Show when={props.kind}>
        {(kind) => (
          <div class={styles.pills}>
            <TypeTag type={kind()} />
            {props.pills}
          </div>
        )}
      </Show>
      <h1 class={styles.title} lang={props.titleLang}>
        {props.title}
      </h1>
      <Show when={props.description}>
        <p class={styles.description}>{props.description}</p>
      </Show>
      <Show when={props.facets?.length}>
        <dl class={styles.facets}>
          <For each={props.facets} keyed={(facet) => facet.label}>
            {(facet) => (
              <div>
                <dt class="micro-label">{facet().label}</dt>
                <dd>{facet().value}</dd>
              </div>
            )}
          </For>
        </dl>
      </Show>
      <Show when={props.definitions?.length}>
        <dl class={styles.definitions}>
          <For each={props.definitions} keyed={(row) => row.term}>
            {(row) => (
              <div class={styles.definition}>
                <dt class="micro-label">{row().term}</dt>
                <dd>{row().value}</dd>
              </div>
            )}
          </For>
        </dl>
      </Show>
    </header>
  );
}
