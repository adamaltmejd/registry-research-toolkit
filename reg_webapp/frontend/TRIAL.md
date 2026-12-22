# Trial: the SPA on Solid 2 + UI SDK

Branch `trial/solid-spa` only; main stays on React and React Aria (RAC). The question is
whether the SPA should move. The maintainer decides after stage 3. Rule for agents:
`.agents/skills/solid-ui-sdk/SKILL.md`.

- Stage 1 (this file's results): the hard parts, then stop.
- Stage 2, after the maintainer's go: port every view, same design and behavior;
  `flows/journeys.sh` is the oracle and only its locators may change.
- Stage 3: the comparison (code size, workarounds, bundle, accessibility, speed).

Fail: a needed behavior that takes a rewrite of library code, or a keyboard or ARIA
behavior we cannot fix.

## Layout and how to run it

`solid/` is a second Vite root beside the React app in `src/`. It imports the
framework-free modules, tokens and CSS Modules from `src/`; nothing in `src/` imports it.
Stage 2 moves it into place and deletes the React half.

```
REG_META_SERVER_URL=http://127.0.0.1:<rust port> bun run dev:solid
```

`solid/repro/collapse.html` is the collapse-all reproduction, Solid beside React.

## Library bugs (drafts; nothing posted)

### B1. Tree: closing two branches in one controlled update leaves the second mounted

- **Package**: `@ui-sdk/solid` 0.1.0-beta.25, `solid-js` and `@solidjs/web` 2.0.5.
  Chrome and jsdom. Not tried: beta.26 and Solid 2.0.6, both younger than the
  seven-day release age on 2026-12-22.
- **What happens**: with `expanded` controlled by a signal, one update that closes two or
  more branches (`controller.collapseAll()`, or setting the signal to `[]`) unmounts only
  the first `TreeGroup`. The others stay mounted with `data-closed`, without `hidden`, and
  their items stay visible. A second `collapseAll()` changes nothing.
- **Expected**: every closed group unmounts, as it does uncontrolled, and as
  `@ui-sdk/react` does both controlled and uncontrolled.
- **Also**: closing the branches one at a time works. `keepMounted` does not help: the
  second group is not hidden.

```tsx
import { render } from "@solidjs/web"
import { Tree } from "@ui-sdk/solid/tree"
import { createSignal, flush } from "solid-js"
import { expect, test } from "vitest"

const items = ["a", "b"].map((group) => ({
  value: group,
  label: `Group ${group}`,
  children: [{ value: `${group}/1`, label: `Item ${group}1` }],
}))

test("one controlled update that closes two branches unmounts both groups", async () => {
  const [expanded, setExpanded] = createSignal(["a", "b"])
  const root = document.body.appendChild(document.createElement("div"))
  const dispose = render(
    () => (
      <Tree
        aria-label="Files"
        items={items}
        expanded={expanded()}
        onExpandedChange={setExpanded}
      />
    ),
    root,
  )
  flush()
  const groups = () => root.querySelectorAll('[data-slot="tree-group"]').length
  expect(groups()).toBe(2)
  setExpanded([])
  flush()
  await new Promise((resolve) => setTimeout(resolve, 100))
  expect(groups()).toBe(0) // 1 in beta.25, five runs of five
  dispose()
})
```

No existing upstream issue has a matching title (searched 2026-12-22).
