import { Repeat } from "solid-js";
import styles from "./Skeleton.module.css";

/** A loading placeholder. Decorative: the container that swaps it for content
 * carries `aria-busy`. The shimmer stops under reduced motion. */
export function Skeleton(props: {
  variant?: "line" | "block";
  /** A CSS width ("12rem", "60%"); full width when omitted. */
  width?: string;
  /** How many stacked placeholders. */
  count?: number;
}) {
  return (
    <div class={styles.stack} aria-hidden="true">
      <Repeat count={props.count ?? 1}>
        {() => (
          <div
            class={[styles.skeleton, styles[props.variant ?? "line"]]}
            style={{ width: props.width }}
          />
        )}
      </Repeat>
    </div>
  );
}

/** A name still loading inside a line of text (a heading, a link): an inline
 * placeholder, plus visually hidden text so the line keeps an accessible name
 * (an empty heading fails axe). */
export function NameSkeleton(props: { label: string }) {
  return (
    <>
      <span class={styles.nameBox} aria-hidden="true">
        <span class={[styles.skeleton, styles.name]} />
      </span>
      <span class="visually-hidden">{props.label}</span>
    </>
  );
}
