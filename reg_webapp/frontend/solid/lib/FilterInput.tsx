import styles from "../../src/lib/FilterInput.module.css";

/** A type-to-filter field over one list on a page. It owns only the field and
 * the count; the caller filters. The count shows only while filtering. Escape
 * clears it. */
export function FilterInput(props: {
  value: string;
  onChange: (value: string) => void;
  /** The list's full size, for the "12 of 740" count. */
  total: number;
  /** How many match; null while the count is not known yet. */
  shown: number | null;
  label: string;
  placeholder: string;
}) {
  return (
    <div class={styles.filter}>
      <div class={styles.field}>
        <input
          type="search"
          class={styles.input}
          aria-label={props.label}
          placeholder={props.placeholder}
          autocomplete="off"
          value={props.value}
          onInput={(event) => props.onChange(event.currentTarget.value)}
          onKeyDown={(event) => {
            if (event.key !== "Escape" || props.value === "") return;
            event.preventDefault();
            event.stopPropagation();
            props.onChange("");
          }}
        />
      </div>
      <span class={styles.count} aria-live="polite">
        {props.value.trim() !== "" && props.shown !== null
          ? `${props.shown} of ${props.total}`
          : ""}
      </span>
    </div>
  );
}
