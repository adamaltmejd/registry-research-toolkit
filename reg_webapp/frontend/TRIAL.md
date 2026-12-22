# Trial: the SPA on Solid 2 + UI SDK

Branch `trial/solid-spa` only; main stays on React and React Aria (RAC). The question is
whether the SPA should move. The maintainer decides after stage 3. Rule for agents:
`.agents/skills/solid-ui-sdk/SKILL.md`.

- Stage 1 (this file's results): the hard parts, then stop.
- Stage 2, after the maintainer's go: port every view, same design and behavior;
  `reg_webapp/dev/journeys.sh` is the oracle and only its locators may change.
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

`<rust port>`: `dev.sh` prints it (the `run-reg-webapp` skill). `check:solid` type-checks,
`build:solid` builds, `bun run lint` covers both apps. There are no project controls yet:
copy `reg_webapp:project_data` from the React app's `localStorage`.

- `solid/repro/collapse.html`: collapse-all, Solid beside React (B1).
- `solid/repro/errors.html`: one failing pane at a time; `#bare` runs it without
  boundaries.

## State

Stage 1 is done (2026-12-22): nothing met the fail criterion. Next is the maintainer's
decision on stage 2. Versions: solid-js and @solidjs/web 2.0.5, @ui-sdk/* 0.1.0-beta.25.

Ported: the top bar's search and palette, both browse columns with the narrow register
browser, and the coverage part of a variable's and a group's page (LaneGraph, period
slider, add and remove, AddBar). Other pages say they are not in the first stage.

Left for stage 2: project controls and banner in the top bar, breadcrumbs, the register
page's table filter that narrows the variable list, home, provider, register, table,
classification and project pages, value sets, documents, dialogs, selects, `DataTable`.

## Stage 1 results

"Same as React" means: both apps on the same real catalog and project, driven by one
script with the same keys or mouse moves, and the URL, focus, selection, open groups and
announcements compared after each step.

1. **Collapse all: works with one CSS rule.** A library bug (B1 below), only in the Solid
   package. `@ui-sdk/react` is right.
2. **The hard components: work.**
   - *Columns.* Row geometry on /catalog/scb/lisa is identical (320 tree rows, 300
     options). Same as React: arrows, Home, End, type-ahead, Enter, Space, ← and → between
     the columns, filter with counts and marks, mouse, history, rows that lead to another
     register, the narrow browser. Checked on a list of 53,737 rows in sections and one of
     7,027 without. Section headers are sticky and the moving bar works in the long lists;
     neither does with RAC.
   - *Palette.* Same as React for opening, arrows, Escape twice, Tab, a press outside and
     Enter. The field is a `combobox` over a `listbox`, where RAC gives a menu.
   - *Slider.* Same as React for keys, clamping and dragging, with `largeStep` set.
   - *LaneGraph.* Every drawn mark compared (position, size, text, colours): no difference
     on a variable with one table, one with several, and a group of 66 lanes (741 marks);
     the last two also at 390 and 768 px. Tooltips, dated break marks (a mocked response:
     the catalog has none), focus on a linked lane, staging, adding: same. The
     single-pick (radio) mode ran only on a throwaway page with made-up lanes.
3. **Swedish strings: work.** With `<html lang="sv">` the slider names, the result count,
   and the tree's expanded and collapsed announcements come out in Swedish
   (`solid/lib/strings.ts`). "Loading" and "did not load" are in the table but no data path
   triggers them today. The library ships no translations. Stage 2 parts add few words:
   `Toast` and `FileInput` have English labels, found by a text search of the package.
4. **`<Errored>` per pane: works.** On `repro/errors.html` a failure in render, a memo, an
   effect, `onSettled` or a library list item leaves the other panes updating, and "Try
   again" recovers. In the real app a malformed register response fails the variable list
   only; it recovers by itself on the next register. Without boundaries the first such
   error stops the whole page: every pane must stay inside one.
5. **Lint: mostly covered,** see the table below.

axe-core on a variable page: 0 violations. On /catalog/scb and with the palette open: only
the missing `h1` of a page that is not ported.

### Speed, production builds, same machine

Milliseconds from navigation to drawn rows, three runs. React also draws the rest of each
page, so these do not compare the libraries; they show that nothing is slow.

| Page | Solid | React |
| --- | --- | --- |
| /catalog/scb/lisa/kon | 53–57 | 109–128 |
| /catalog/set/scb/lisa/naringsgren (66 lanes) | 181–300 | 169–184 |
| /catalog/scb (53,737 rows) | 268–292 | 271–287 |

Bundle, JS gzip: Solid 170 kB for stage 1's part, React 216 kB for the whole app. Not
comparable until stage 2; UI SDK is not small.

### Differences from React that remain

- Page Up and Page Down move ten rows in a list, not one visible page. Fixable with a key
  handler of ours; left until someone misses it.
- After the browser's Back with focus in the tree, focus stays on its row; RAC moves it to
  the open page's row.
- `:hover` sticks after a tap on a touch screen, where RAC's `data-hovered` did not.
- Row height is 29.5 px in a long list, 30 in RAC, which rounds.

### Not checked

A screen reader, a real touch device, Safari and Firefox, reduced motion, the journeys and
the gate. Only Chrome through agent-browser.

## Decisions

- **Shared, not copied.** Framework-free code inside React components moved to modules both
  apps import (`lane_model`, `browse_nodes`, `column_items`, `palette_rows`,
  `match_range`, `group_lanes`, `same_snapshot`, `ui/follow_selection`). CSS Modules match
  both libraries' state attributes. `coverage_model.ts` is a copy of the derivation in
  `src/lib/VariableCoverage.tsx`: stage 2 deletes the original.
- **Fetches** use a keyed `createResource`, not an async memo under `<Loading>`: a
  transition would hold the old page on screen instead of the skeleton.
- **`Autocomplete`, not `Command`,** for the palette: it opens under the field in the bar.
- **`aria-current` by hand, not Tree's `current`,** which reopens the row's groups.
- **Plain `<button>` and `<input>`** where nothing more is needed.
- **One code path in ColumnList:** always the virtualizer; up to 1,500 rows it keeps every
  row, so find-in-page works.

## Workarounds

Lines are ours, without comments.

| # | Where | Cause | Size |
| --- | --- | --- | --- |
| W1 | `BrowseTree.module.css`, `[data-closed]` | B1 | 3 |
| W2 | `BrowseTree`, `onFocusIn` | after a collapse hides the open page's row, the tab stop goes to the first row, not its group | about 10 |
| W3 | `BrowseTree`, cancel a null value | Space on the selected row asks to clear the selection | 1 |
| W4 | `ColumnList`, `highlighted` and `focused` in `keep` | the virtualizer drops the focused row on a long jump, and focus with it | about 15 |
| W5 | `ColumnList`, `reveal` | no settle callback after rows are measured (React has the same loop for RAC) | about 20 |
| W6 | `ColumnList`, `left` and `stay` | focus after the list re-roots (React needs it too) | about 20 |
| W7 | `CommandPalette.module.css`, `padding: 0` | the browser pads a native popover | 1 |
| W8 | `vite.config.ts`, `performanceTracks: false` | on by default in dev, it made a 66-lane group take 3.3 s instead of 0.3 | 1 |

Gone compared with React: setting the tree's focused key through its captured internal
state (`tree_focus.ts`), unfocusing the list before RAC's blur, fixing RAC's
`aria-posinset`, the static bar and unstuck headers of long lists, and memoizing sections
so RAC does not rebuild its collection. W2 and W4 are in the same class as the first two.

## Lint

`eslint-plugin-solid` 0.20.1 runs in Oxlint as a JS plugin (`solid/.oxlintrc.json`, the
`v2-strict` rules without the server ones). Every rule named in the right
column was tried on a wrong line of code, except those inherited unchanged.

| Today's React rule | On Solid |
| --- | --- |
| `rules-of-hooks` | not needed: a component runs once |
| `exhaustive-deps`, `use-memo`, `preserve-manual-memoization` | no dependency lists; `solid/reactivity` and `no-destructure` catch the counterpart, a read that never updates |
| `set-state-in-render` | `no-write-in-pure-computation` |
| `immutability` | `reactivity` flags a changed prop; `no-store-mutation-outside-setter` |
| `jsx-key` | `prefer-for` |
| `jsx-no-duplicate-props`, `jsx-no-undef`, `jsx-no-script-url` | the `solid/` rules of the same name |
| `no-danger-with-children` | `no-innerhtml` |
| `no-unknown-property` | TypeScript, and `no-react-specific-props` |
| `jsx-no-comment-textnodes`, `void-dom-elements-no-children`, `jsx-no-target-blank` | kept: they do not depend on React |
| `jsx-a11y` | kept |
| `error-boundaries` | `components-return-once` flags the `try` around JSX |
| `static-components`, `no-unstable-nested-components`, `only-export-components`, `globals`, `unsupported-syntax`, `incompatible-library`, `no-children-prop` | dropped: React's render model, compiler or refresh |

**Lost:**

- `set-state-in-effect`: a signal written from an effect passes lint. Solid's dev build
  warns at run time (`EFFECT_RELAY_TEAR`), only on a path someone runs.
- `refs` and `purity`: reading a ref or the clock in a component body passes. The body runs
  once, so the value is stale rather than unstable.
- `no-array-index-key`: `keyed={false}` over rows with state of their own passes.

New: `no-boolean-enumerated-attribute` (`aria-expanded={false}` would drop the attribute;
it misses a signal's boolean, which TypeScript catches), `components-return-once`. `solid/reactivity` gave one false
alarm on this code, and accepts only callbacks passed to `create*` or `use*` functions.

## Found in the React app (not fixed here)

- After "Collapse all", Tab lands on the tree itself and ↓ opens an unrelated register.
- The period slider's thumbs sit 8 px above the centre of the coverage bar: `top: 12px` in
  `PeriodThumbs.module.css` no longer matches the 40 px row.
- A break mark has no tooltip under the mouse while the slider covers it (keyboard focus
  opens it). The Solid app copies this.
- In a list over 1,500 rows the open page's row is not in view on load. Copied too.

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
