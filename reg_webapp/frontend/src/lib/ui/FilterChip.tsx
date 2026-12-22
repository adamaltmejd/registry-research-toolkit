import type { JSX } from "@solidjs/web";
import styles from "./FilterChip.module.css";

/** A lens over a list (DESIGN.md → FilterChip): a real checkbox whose face is
 * the pill it filters by, neutral at rest and pine when on, at the pill's
 * size (F1, #2399). Toggling narrows what is shown, never the project. */
export function FilterChip(props: {
  selected: boolean;
  /** The caller owns the filter set. */
  onToggle: () => void;
  /** The pill it filters by (a register's table, `EntityPill`). */
  children: JSX.Element;
}) {
  return (
    <label class={styles.chip}>
      <input
        type="checkbox"
        class="visually-hidden"
        checked={props.selected}
        onChange={() => props.onToggle()}
      />
      {props.children}
    </label>
  );
}
