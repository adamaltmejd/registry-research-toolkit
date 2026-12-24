import { createMemo, createSignal, For, Show } from "solid-js";
import { type Context, type ProviderShow, providerRegisters } from "./api";
import styles from "./CatalogNodeView.module.css";
import { catalogHref, leafSlug, rankFilter, sortedRegisters } from "./catalog";
import { FilterInput } from "./FilterInput";
import { Highlight } from "./Highlight";
import { dataAxis } from "./period";
import { boundVariables } from "./project_data";
import { createProject } from "./reactive";
import { periodBar, yearSpan } from "./study_window";
import { Definitions } from "./ui/Definitions";
import { EmptyState } from "./ui/EmptyState";
import { Panel } from "./ui/Panel";
import { VariableRow, VariableRowList } from "./ui/VariableRow";
import { boundsSpan } from "./window_bounds";

/** A provider's registers as the register page lists its variables: one row
 * per register, its years as one span on the page's axis, under the panel's
 * one heading, with the register page's filter box over them (#2407). Each row
 * describes its register and counts its tables and variables (#2404). */
export function ProviderView(props: {
  node: ProviderShow;
  context: Context | null;
}) {
  const project = createProject();
  const study = createMemo(() => project().draft?.window ?? null);
  const bounds = createMemo(() => boundsSpan(props.context));
  const registers = createMemo(() =>
    sortedRegisters(providerRegisters(props.node)).map((register) => ({
      register,
      ...periodBar(register.periods, bounds()),
    })),
  );
  // The axis spans every register, filtered or not, so a filter never
  // rescales the bars.
  const axis = createMemo(() =>
    dataAxis(
      registers().flatMap(({ coverage }) =>
        coverage.flatMap((run) => [run.from, run.to]),
      ),
      study(),
      bounds(),
    ),
  );
  const [needle, setNeedle] = createSignal("");
  const shown = createMemo(() =>
    rankFilter(registers(), needle(), ({ register }) => [
      register.name,
      leafSlug(register.fqid),
    ]),
  );
  const bound = createMemo(() => boundVariables(project().draft));
  return (
    <article class={styles.page}>
      <Definitions title={props.node.name} />
      <Panel
        title={registers().length === 0 ? "Registers" : undefined}
        flush={registers().length > 0}
      >
        <Show
          when={registers().length > 0}
          fallback={
            <EmptyState title="This provider has no registers in the catalog." />
          }
        >
          <div class={styles.listFilter}>
            <FilterInput
              value={needle()}
              onChange={setNeedle}
              total={registers().length}
              shown={shown().length}
              label="Filter this provider's registers"
              placeholder="Filter registers…"
            />
          </div>
          <Show
            when={shown().length > 0}
            fallback={
              <EmptyState
                title={`No registers match “${needle().trim()}”.`}
                description="Clear the filter to list them all."
              />
            }
          >
            <VariableRowList
              label="Registers"
              restoreScroll
              axis={axis()}
              counts={["Tables", "Variables"]}
            >
              <For each={shown()} keyed={({ register }) => register.fqid}>
                {(row) => {
                  const register = () => row().register;
                  return (
                    <VariableRow
                      name={
                        <Highlight text={register().name} needle={needle()} />
                      }
                      href={catalogHref(register().fqid)}
                      inProject={bound().some((fqid) =>
                        fqid.startsWith(`${register().fqid}/`),
                      )}
                      coverage={row().coverage}
                      years={row().years}
                      axis={axis()}
                      window={yearSpan(study())}
                      description={register().description}
                      counts={[
                        {
                          entity: "table",
                          count: register().table_count,
                          word:
                            register().table_count === 1 ? "table" : "tables",
                        },
                        {
                          entity: "variable",
                          count: register().row_count,
                          word:
                            register().row_count === 1
                              ? "variable"
                              : "variables",
                        },
                      ]}
                    />
                  );
                }}
              </For>
            </VariableRowList>
          </Show>
        </Show>
      </Panel>
    </article>
  );
}
