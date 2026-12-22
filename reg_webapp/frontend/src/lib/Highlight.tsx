import styles from "./Highlight.module.css";
import { matchRange } from "./match_range";

/** `text` with the browse filter's match underlined in `accent` at weight 600
 * (DESIGN.md → Layout → Search filters in place). */
export function Highlight({ text, needle }: { text: string; needle: string }) {
  const range = needle.trim() === "" ? null : matchRange(text, needle);
  if (range === null) return text;
  const [start, end] = range;
  return (
    <>
      {text.slice(0, start)}
      <mark className={styles.match}>{text.slice(start, end)}</mark>
      {text.slice(end)}
    </>
  );
}
