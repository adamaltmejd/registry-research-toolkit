import { createMemo, For, Show } from "solid-js";
import type { Graph, RegisterShow } from "./api";
import styles from "./CatalogNodeView.module.css";
import { catalogHref, registerOf } from "./catalog";
import { catalogPeriodLabel } from "./catalog_period";
import type { CoverageSubject } from "./coverage_model";
import { Paragraphs } from "./Paragraphs";
import breakStyles from "./SeriesBreaks.module.css";
import { Panel } from "./ui/Panel";

/** The `continues` relations that leave the page, the page's variables in
 * order and each one's earliest first. */
function leaving(
  subjects: readonly CoverageSubject[],
  graphs: readonly Graph[],
) {
  // A group member by its lane title, with the line under it where two share one.
  const titles = subjects.map((subject) => subject.lane?.name);
  const own = new Map(
    subjects.map(({ fqid, lane }) => {
      const twin =
        titles.indexOf(lane?.name) !== titles.lastIndexOf(lane?.name);
      const sub = twin ? lane?.sub?.text : undefined;
      return [fqid, sub ? `${lane?.name} (${sub})` : lane?.name];
    }),
  );
  return graphs.flatMap((graph) =>
    graph.edges
      .flatMap((edge) => {
        // API subjects are the newer end.
        const replaced = edge.to === graph.focus;
        const other = replaced ? edge.from : edge.to;
        const node = graph.nodes.find((each) => each.fqid === other);
        if (edge.kind !== "continues" || own.has(other) || !node) return [];
        return [
          {
            member: own.get(graph.focus),
            replaced,
            fqid: other,
            name: node.name,
            year: edge.at?.start?.slice(0, 4),
            note: edge.caveat,
          },
        ];
      })
      .sort((a, b) => (a.year ?? "").localeCompare(b.year ?? "")),
  );
}

/** What took over from the page's variables, and what they took over from,
 * among the variables off the page (DESIGN.md → Time): the timeline draws only
 * the page's own, so these are links below it. Renders nothing when there are
 * none. */
export function Replacements(props: {
  subjects: readonly CoverageSubject[];
  graphs: readonly Graph[];
  /** The page's register, and the names of the others the relations reach. */
  register: string;
  registerNames: ReadonlyMap<string, string>;
  /** The page's register's, whose years tell two of one name apart; empty until
   * read. */
  variables: RegisterShow["variables"];
}) {
  const lines = createMemo(() => leaving(props.subjects, props.graphs));
  const elsewhere = (fqid: string) => {
    const register = registerOf(fqid);
    if (register === props.register) return "";
    // Unnamed while the register loads (`""`).
    const name =
      props.registerNames.get(register) ?? "Register name unavailable";
    return name && ` in ${name}`;
  };
  return (
    <Show when={lines().length > 0}>
      <Panel title="Replacements">
        <ul class={styles.plainList}>
          <For each={lines()} keyed={false}>
            {(line) => {
              // As the browse column tells apart two of one name: by years.
              const years = () => {
                const { fqid, name } = line();
                const twins = props.variables.filter(
                  (own) => own.name === name,
                );
                const period =
                  twins.length > 1 &&
                  twins.find((own) => own.fqid === fqid)?.period;
                const label = period ? catalogPeriodLabel(period) : null;
                return label ? ` (${label})` : "";
              };
              const opening = () => {
                const { member, replaced, year } = line();
                const words = replaced
                  ? `replaced${year ? ` from ${year}` : ""} by`
                  : "replaces";
                return member
                  ? `${member}: ${words}`
                  : words.charAt(0).toUpperCase() + words.slice(1);
              };
              const closing = () => {
                const { fqid, replaced, year } = line();
                const from = !replaced && year ? ` from ${year}` : "";
                return `${years()}${elsewhere(fqid)}${from}.`;
              };
              return (
                <li class={breakStyles.item}>
                  <p class={styles.prose}>
                    {`${opening()} `}
                    <a class="link" href={catalogHref(line().fqid)}>
                      {line().name}
                    </a>
                    {closing()}
                  </p>
                  <Show when={line().note}>
                    {(note) => <Paragraphs text={note()} />}
                  </Show>
                </li>
              );
            }}
          </For>
        </ul>
      </Panel>
    </Show>
  );
}
