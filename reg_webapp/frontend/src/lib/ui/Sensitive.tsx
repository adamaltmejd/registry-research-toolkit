import { Tooltip, TooltipContent, TooltipTrigger } from "@ui-sdk/solid/tooltip";
import { For } from "solid-js";
import { Pill } from "./Pill";
import { rise } from "./rise";
import styles from "./Sensitive.module.css";

const WORDS = "Sensitive personal data (GDPR articles 9 and 10)";

/** A shield with an exclamation mark, on the pill's 14 px box: the shape says it
 * without the colour. */
const glyph = () => (
  <>
    <path d="M7 1.5 12 3.5V7c0 2.7-2 4.6-5 5.5C4 11.6 2 9.7 2 7V3.5z" />
    <path d="M7 4.5v3M7 9.5v.1" stroke-linecap="round" />
  </>
);

/** The words, then what the source's own marking says, on hover and focus, and
 * on a press, which is how a touch screen opens them. */
function Words(props: { sources: readonly string[] }) {
  return (
    <TooltipContent sideOffset={6} class={rise(styles.tooltip)}>
      {WORDS}
      <For each={props.sources} keyed={false}>
        {(source) => <span class={styles.source}>{source()}</span>}
      </For>
    </TooltipContent>
  );
}

/** The marker by a sensitive member's name, on a group only some of whose
 * members are (DESIGN.md → Components → Sensitive): the glyph alone, named by the
 * tooltip's words. */
export function SensitiveMark(props: {
  /** The id of the member's name. */
  of: string;
  /** The sentence on the source's marking of this member, or null. */
  source: string | null;
}) {
  return (
    <Tooltip toggleable delay={0} type="label">
      <TooltipTrigger class={styles.mark} aria-describedby={props.of}>
        <svg viewBox="0 0 14 14" width="14" height="14" aria-hidden="true">
          {glyph()}
        </svg>
      </TooltipTrigger>
      <Words sources={props.source ? [props.source] : []} />
    </Tooltip>
  );
}

/** The pill in a page's head: all of its variables are sensitive, or `some`. */
export function SensitivePill(props: {
  some: boolean;
  /** The sentences on the source's marking that no member's marker says. */
  sources: readonly string[];
}) {
  return (
    <Tooltip toggleable delay={0}>
      <TooltipTrigger class={styles.pillButton}>
        <Pill tone="sensitive" glyph={glyph()} kind>
          {props.some ? "Some sensitive" : "Sensitive"}
        </Pill>
      </TooltipTrigger>
      <Words sources={props.sources} />
    </Tooltip>
  );
}
