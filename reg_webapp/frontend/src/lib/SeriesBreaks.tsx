import { For, Show } from "solid-js";
import styles from "./CatalogNodeView.module.css";
import { segmentYears, startText } from "./catalog_period";
import { Paragraphs } from "./Paragraphs";
import breakStyles from "./SeriesBreaks.module.css";
import type { PlacedBreak } from "./series_breaks";
import { Panel } from "./ui/Panel";

/** The muted line over a break: where it is and when, or nothing when neither
 * is stated. */
function when({ where, seriesBreak }: PlacedBreak): string | null {
  const time = seriesBreak.at
    ? `${where ? "from" : "From"} ${startText(seriesBreak.at)}`
    : seriesBreak.releases?.length
      ? segmentYears(seriesBreak.releases)
      : null;
  if (!where) return time;
  return time ? `In ${where}, ${time}` : `In ${where}`;
}

/** The provider's breaks in the series (DESIGN.md → Detail pane): each with its
 * place and day, then what changed. Renders nothing when there are none. */
export function SeriesBreaks(props: { breaks: readonly PlacedBreak[] }) {
  return (
    <Show when={props.breaks.length > 0}>
      <Panel title="Series breaks">
        <ul class={styles.plainList}>
          <For each={props.breaks} keyed={false}>
            {(placed) => (
              <li class={breakStyles.item}>
                <Show when={when(placed())}>
                  {(line) => <p class={breakStyles.when}>{line()}</p>}
                </Show>
                <Show
                  when={placed().seriesBreak.text}
                  fallback={
                    <p class={styles.prose}>
                      A break is noted without saying what changed.
                    </p>
                  }
                >
                  {(text) => <Paragraphs text={text()} />}
                </Show>
              </li>
            )}
          </For>
        </ul>
      </Panel>
    </Show>
  );
}
