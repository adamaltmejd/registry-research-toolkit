import { For, Show } from "solid-js";
import type { ClassFamiliesShow, ClassFamilyRef } from "./api";
import styles from "./CatalogNodeView.module.css";
import listStyles from "./ClassificationsView.module.css";
import { catalogHref, svCollator } from "./catalog";
import { CLASSIFICATIONS_LABEL } from "./catalog_names";
import { catalogPeriodLabel } from "./catalog_period";
import { Definitions } from "./ui/Definitions";
import { EmptyState } from "./ui/EmptyState";
import { Panel } from "./ui/Panel";

/** The list of classifications (`/catalog/class`): each by name in Swedish
 * collation, its description, and its versions with their years, under
 * their parts where it has more than one. */
export function ClassificationsView(props: { node: ClassFamiliesShow }) {
  const families = () =>
    [...props.node.families].sort((a, b) => svCollator.compare(a.name, b.name));
  return (
    <article class={styles.page}>
      <Definitions title={CLASSIFICATIONS_LABEL} />
      <Panel title="All classifications" flush={families().length > 0}>
        <Show
          when={families().length > 0}
          fallback={<EmptyState title="The catalog has no classifications." />}
        >
          <ul class={[styles.plainList, listStyles.list]}>
            <For each={families()}>
              {(family) => (
                <li class={listStyles.entry}>
                  <h3 class={listStyles.name}>
                    <a class="link" href={catalogHref(family.fqid)}>
                      {family.name}
                    </a>
                  </h3>
                  <Show when={family.description}>
                    <p class={listStyles.description}>{family.description}</p>
                  </Show>
                  <Versions family={family} />
                </li>
              )}
            </For>
          </ul>
        </Show>
      </Panel>
    </article>
  );
}

/** A classification's versions in start order, grouped under its parts (in
 * the order each part first starts) when it has more than one; a lone version is only its years. */
function Versions(props: { family: ClassFamilyRef }) {
  const versions = () => props.family.versions;
  const parts = () => [
    ...new Set(versions().map((version) => version.part ?? "")),
  ];
  return (
    <Show
      when={versions().length !== 1}
      fallback={
        // One version: its name would repeat the classification's, so only its
        // years; an undated one (ATC) has none.
        <Show when={catalogPeriodLabel(versions()[0].period)}>
          {(years) => <p class={listStyles.single}>{years()}</p>}
        </Show>
      }
    >
      <Show
        when={parts().length > 1}
        fallback={
          <VersionList name={props.family.name} part="" versions={versions()} />
        }
      >
        <div class={listStyles.parts}>
          <For each={parts()}>
            {(part) => (
              <section>
                <Show when={part}>
                  <h4 class={listStyles.part}>{part}</h4>
                </Show>
                <VersionList
                  name={props.family.name}
                  part={part}
                  versions={versions().filter(
                    (version) => (version.part ?? "") === part,
                  )}
                />
              </section>
            )}
          </For>
        </div>
      </Show>
    </Show>
  );
}

function VersionList(props: {
  name: string;
  part: string;
  versions: ClassFamilyRef["versions"];
}) {
  return (
    <ul
      class={[styles.plainList, listStyles.versions]}
      aria-label={`Versions of ${props.name}${props.part ? `, ${props.part}` : ""}`}
    >
      <For each={props.versions}>
        {(version) => {
          const years = catalogPeriodLabel(version.period);
          // A version named as its part (Sektorkod (RAMS/LISA)) would repeat
          // the heading above it: its years are the link.
          return (
            <li>
              <Show
                when={version.name === props.part && years}
                fallback={
                  <>
                    <a class="link" href={catalogHref(version.fqid)}>
                      {version.name}
                    </a>
                    <Show when={years}>
                      {" "}
                      <span class={listStyles.years}>{years}</span>
                    </Show>
                  </>
                }
              >
                <a
                  class="link"
                  href={catalogHref(version.fqid)}
                  aria-label={`${version.name}, ${years}`}
                >
                  {years}
                </a>
              </Show>
            </li>
          );
        }}
      </For>
    </ul>
  );
}
