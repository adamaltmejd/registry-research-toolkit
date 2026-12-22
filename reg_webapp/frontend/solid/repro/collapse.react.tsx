import { createTreeController, Tree } from "@ui-sdk/react/tree";
import { useState } from "react";
import { createRoot } from "react-dom/client";

const items = ["a", "b"].map((g) => ({
  value: g,
  label: `Group ${g}`,
  children: [1, 2].map((n) => ({ value: `${g}/${n}`, label: `Item ${g}${n}` })),
}));
const uncontrolled = createTreeController();
const controlled = createTreeController();

function Repro() {
  const [expanded, setExpanded] = useState(["a", "b"]);
  return (
    <>
      <button
        type="button"
        id="r-un"
        onClick={() => uncontrolled.collapseAll()}
      >
        collapse
      </button>
      <Tree
        id="r-uncontrolled"
        aria-label="Uncontrolled"
        controller={uncontrolled}
        items={items}
        defaultExpanded={["a", "b"]}
      />
      <button type="button" id="r-con" onClick={() => controlled.collapseAll()}>
        collapse
      </button>
      <button type="button" id="r-set" onClick={() => setExpanded([])}>
        set []
      </button>
      <Tree
        id="r-controlled"
        aria-label="Controlled"
        controller={controlled}
        items={items}
        expanded={expanded}
        onExpandedChange={setExpanded}
      />
    </>
  );
}
createRoot(document.getElementById("react") as HTMLElement).render(<Repro />);
