import { createTreeController, Tree, TreeGroup, TreeItem, TreeItemLabel } from "@ui-sdk/solid/tree";
import { createSignal, For } from "solid-js";

// Controls for the collapse-all defect: UI SDK's own data rendering, then the
// same data with controlled `expanded`, then parts composed by hand.
export const controllers = { data: createTreeController(), controlled: createTreeController(), parts: createTreeController() };
const items = ["a", "b", "c"].map((p) => ({
  value: p,
  label: `Group ${p}`,
  children: [1, 2].map((n) => ({ value: `${p}/${n}`, label: `Item ${p}${n}` })),
}));

export function Control() {
  const [expanded, setExpanded] = createSignal(["a", "b", "c"]);
  const [expanded2, setExpanded2] = createSignal(["a", "b", "c"]);
  return (
    <>
      <Tree id="data" aria-label="Data" controller={controllers.data} items={items} defaultExpanded={["a", "b", "c"]} />
      <Tree id="controlled" aria-label="Controlled" controller={controllers.controlled} items={items} expanded={expanded()} onExpandedChange={setExpanded} />
      <Tree id="parts" aria-label="Parts" controller={controllers.parts} expanded={expanded2()} onExpandedChange={setExpanded2}>
        <For each={items} keyed={(i) => i.value}>
          {(group) => (
            <TreeItem value={group().value}>
              <TreeItemLabel>{group().label}</TreeItemLabel>
              <TreeGroup>
                <For each={group().children} keyed={(c) => c.value}>
                  {(child) => (
                    <TreeItem value={child().value}>
                      <TreeItemLabel>{child().label}</TreeItemLabel>
                    </TreeItem>
                  )}
                </For>
              </TreeGroup>
            </TreeItem>
          )}
        </For>
      </Tree>
    </>
  );
}
