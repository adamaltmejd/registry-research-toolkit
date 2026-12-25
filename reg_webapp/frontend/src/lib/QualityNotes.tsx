import { createMemo, For, Show } from "solid-js";
import type { RegisterShow } from "./api";
import type { components } from "./api-types-rust";
import pageStyles from "./CatalogNodeView.module.css";
import { segmentYears } from "./catalog_period";
import styles from "./QualityNotes.module.css";
import { EntityPill } from "./ui/EntityPill";
import { Panel } from "./ui/Panel";

type QualityNote = components["schemas"]["ShowQualityNote"];
type Place = QualityNote["places"][number];

/** Column names in number order, so `DIA2` comes before `DIA10`. */
const byName = new Intl.Collator("sv", { sensitivity: "base", numeric: true });

/** A note's first day; an open start sorts before every day. */
const since = (note: QualityNote) =>
  note.places.map((place) => place.period.start ?? "").sort()[0];

/** Each distinct text once, earliest first, with each column it is on and that
 * column's rows: a group's members repeat texts, and a column has one row per
 * stretch. */
function byText(notes: readonly QualityNote[]) {
  const earliest = [...notes].sort((a, b) => since(a).localeCompare(since(b)));
  return [...Map.groupBy(earliest, (note) => note.text)].map(
    ([text, same]) => ({
      text,
      columns: [
        ...Map.groupBy(
          same
            .flatMap((note) => note.places)
            .sort(
              (a, b) =>
                byName.compare(a.table, b.table) ||
                byName.compare(a.column, b.column),
            ),
          (place) => JSON.stringify([place.table, place.column, place.label]),
        ).values(),
      ],
    }),
  );
}

/** Where and when a column is noted. The years are the provider's row's, not
 * those of a fault the text names, hence "listed for". */
function where(rows: readonly Place[], tables: RegisterShow["tables"] | null) {
  const table = tables?.find((own) => own.fqid === rows[0].table);
  // An implicit table is its register, which the page already names.
  const name = table?.implicit
    ? null
    : (table?.name ?? (tables ? "Table name unavailable" : null));
  // Open-ended years read "From 1960": "listed from 1960", not "for From 1960".
  const years = segmentYears(rows).replace(/From|Through/g, (word) =>
    word.toLowerCase(),
  );
  const listed = /^(from|through) /.test(years) ? years : `for ${years}`;
  if (!name) return years ? `Listed ${listed}` : "";
  return years ? `In ${name}, listed ${listed}` : `In ${name}`;
}

/** The provider's quality notes on the page's columns (DESIGN.md → Detail
 * pane): each text verbatim, then where and when it is noted, with each column
 * there. Renders nothing when there are none. */
export function QualityNotes(props: {
  notes: readonly QualityNote[];
  /** The page is one column of one table, which its title already names. */
  oneColumn: boolean;
  /** Absent until the catalog's providers are read. */
  provider: string | undefined;
  /** The register's, which name the notes' tables; null until read. */
  tables: RegisterShow["tables"] | null;
}) {
  const notes = createMemo(() => {
    const tables = props.tables;
    return byText(props.notes).map(({ text, columns }) => ({
      text,
      // By table too: two tables stay apart while their names are unread.
      places: [
        ...Map.groupBy(columns, (rows) =>
          JSON.stringify([rows[0].table, where(rows, tables)]),
        ).values(),
      ].map((there) => ({ line: where(there[0], tables), columns: there })),
    }));
  });
  return (
    <Show when={notes().length > 0}>
      <Panel
        title={
          props.provider ? `${props.provider}'s quality notes` : "Quality notes"
        }
      >
        <ul class={pageStyles.plainList}>
          <For each={notes()} keyed={false}>
            {(note) => (
              <li class={styles.note}>
                <p class={[pageStyles.prose, styles.text]}>{note().text}</p>
                <For each={note().places} keyed={false}>
                  {(place) => (
                    <div class={styles.place}>
                      <Show when={place().line}>
                        {(line) => <p class={styles.where}>{line()}</p>}
                      </Show>
                      <Show when={!props.oneColumn}>
                        <ul class={[pageStyles.plainList, styles.columns]}>
                          <For each={place().columns} keyed={false}>
                            {(rows) => (
                              <li class={styles.column}>
                                <EntityPill
                                  entity="column"
                                  name={rows()[0].column}
                                />
                                <Show when={rows()[0].label}>
                                  {(label) => <span>{label()}</span>}
                                </Show>
                              </li>
                            )}
                          </For>
                        </ul>
                      </Show>
                    </div>
                  )}
                </For>
              </li>
            )}
          </For>
        </ul>
      </Panel>
    </Show>
  );
}
