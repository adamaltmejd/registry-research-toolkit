import { render } from "@solidjs/web";
import { createTreeController, Tree } from "@ui-sdk/solid/tree";
import { createSignal } from "solid-js";

const items = ["a", "b"].map((g) => ({
  value: g,
  label: `Group ${g}`,
  children: [1, 2].map((n) => ({ value: `${g}/${n}`, label: `Item ${g}${n}` })),
}));

function Repro() {
  const uncontrolled = createTreeController();
  const controlled = createTreeController();
  const [expanded, setExpanded] = createSignal(["a", "b"]);
  return (
    <>
      <button
        type="button"
        id="s-un"
        onClick={() => uncontrolled.collapseAll()}
      >
        collapse
      </button>
      <Tree
        id="s-uncontrolled"
        aria-label="Uncontrolled"
        controller={uncontrolled}
        items={items}
        defaultExpanded={["a", "b"]}
      />
      <button type="button" id="s-con" onClick={() => controlled.collapseAll()}>
        collapse
      </button>
      <button type="button" id="s-set" onClick={() => setExpanded([])}>
        set []
      </button>
      <Tree
        id="s-controlled"
        keepMounted={location.hash === "#keep"}
        aria-label="Controlled"
        controller={controlled}
        items={items}
        expanded={expanded()}
        onExpandedChange={setExpanded}
      />
    </>
  );
}
render(() => <Repro />, document.getElementById("solid") as HTMLElement);
