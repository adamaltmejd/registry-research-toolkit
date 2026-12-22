# Trial: the SPA on Solid 2 + UI SDK

Branch `trial/solid-spa` only; main stays on React and React Aria (RAC). The question is
whether the SPA should move. The maintainer decides after the comparison below. Rule for
agents: `.agents/skills/solid-ui-sdk/SKILL.md`.

Fail: a needed behavior that takes a rewrite of library code, or a keyboard or ARIA
behavior we cannot fix. Nothing met it. Switch only if everything works and the
workarounds are clearly fewer than React's.

## State (2026-12-22)

- Stage 1, the hard parts: done.
- Stage 2, the port: done. Every view runs on Solid; the React half and its dependencies
  are deleted from this branch.
- Stage 3, the comparison: done. A fresh agent reviewed both apps at four widths; what
  held of its findings is fixed or listed below. The recommendation is at the end of the
  comparison. Next: the maintainer decides.

Versions: solid-js and @solidjs/web 2.0.5, @ui-sdk/* 0.1.0-beta.25, exact.

When main is merged in again: regenerate `src/lib/api-types-rust.ts` with
`bun run gen:types` (#2674 changes it), never resolve it by hand. A change to a React
`.tsx` on main has to be ported.

No workflow change is needed: the gate steps and `dev.sh` run unchanged.

## How to run it

```
bash reg_webapp/dev/dev.sh --db <catalog-dir>       # this branch: the Solid app
```

For React beside it, run the same command in a detached worktree of `origin/main`. Vite
allows one dev server per checkout, so `dev.sh flows` refuses while another one runs.

## The comparison

React is main at 752dc7579; both apps on the same machine, the same catalog and the same
project file. "Same" means one script drove both and compared the result.

| | React | Solid |
| --- | --- | --- |
| Journeys (7, both fixtures) | pass on main's CI | pass |
| Gate step `frontend` | passes on main's CI | passes |
| axe-core, 8 page types | 0 violations | 0 violations |
| JS at start, gzip | 214.1 kB | 205.3 kB |
| JS loaded only for a bottom sheet, unused today | none | 14.1 kB |
| CSS, gzip | 11.7 kB | 13.2 kB |
| Code lines in `src/` (no comments, blanks, tests, generated) | 17,889 | 18,130 |
| `ColumnList.tsx`, the hardest component, code lines | 394 | 475 |
| Runtime dependencies | 3 | 4 |
| Packages in `bun.lock` | 294 | 312 |
| Workaround lines (table below) | 252 | 206, or 162 without the translations |
| The same with the code that draws the long list | 256 | 341, or 297 without the translations |
| Separate workarounds, without that code | 11 | 11 |

The bundle and the amount of code are the same for practical purposes. The React count
includes `DataTable`, which nothing on main uses.

### Speed, production builds

Milliseconds, median (range); page loads five or seven times, clicks three.

| Load, until the last DOM change | React | Solid |
| --- | --- | --- |
| / | 253 (208–304) | 123 (113–133) |
| /catalog/scb/lisa/kon | 411 (397–476) | 249 (227–316) |
| /catalog/class/icd | 278 (264–356) | 171 (168–411) |
| /catalog/scb/lisa (1,315 rows) | 441 (401–494) | 411 (351–884) |
| /catalog/scb/ulf (7,027 variables) | 2,491 (2,434–2,802) | 1,612 (1,425–1,978) |
| /catalog/scb | 923 (728–1,599) | 831 (633–1,451) |

| Click from the start page, until drawn | React | Solid |
| --- | --- | --- |
| /catalog/scb/lisa | 223 (207–232) | **slower:** 245 (230–258) |
| /catalog/scb/ulf | 1,645 (1,225–1,727) | 1,266 (954–1,466) |

First paint is the same (64–96 ms). On lisa Solid blocks the page for one task of about
130 ms, React for 70. The ranges on the two largest pages overlap in part: read them as
"not slower", not as a factor.

### What was compared

- **Layout.** Every text line's position, font and colour, and every box: 12 pages at
  1440 px, the start, register, variable and classification pages at 375 and 768, and all of those
  but the variable page at 1920; a project page with every kind of finding; a steward's pages; the regkit.se build
  (start page, footer, wordmark) at all four widths. No difference, apart from native
  inputs the libraries hide in different places and the row height below.
- **Behavior, same keys or mouse on both:** removing a column and a table (dialog, Escape,
  Cancel, where focus lands), study years, data format, finding links and tooltips,
  creating and discarding a project, downloading it, "Generate order" (same bytes), the
  report form with a mocked server (sent, refused address, too many), the table filter,
  classification versions by mouse and arrows, chapters, "Show more", code search,
  disclosures, breadcrumbs, Back, the start page's tabs. Stage 1 covered the columns, the
  palette, the slider and LaneGraph.
- **Names and roles** of every control on 8 page types: the same, apart from the search
  field, the tree and Select (next section).
- **Reduced motion:** only the 120 ms fade of the scrim plays, in both.

The journeys caught one fault the page comparison had missed: the register page's table
filter did not narrow the variables column. Fixed.

### Differences that remain

Solid is better:

- The four faults under "Faults in the React app" are gone.
- Section headers stick and the moving bar works in lists over 1,500 rows; neither does
  with RAC there.
- A failed pane says so in its place and the others keep working. React has no boundary: a
  render error empties the page.
- A link to a finding scrolls it to the top of the page. In React it only takes focus,
  because RAC's router stops the browser's jump.
- Discarding the project puts focus on "Create a project"; React drops it to the page.
- No stuck hover after a tap: `:hover` applies only where the device can hover.

React is better:

- **RAC ships its words in Swedish; UI SDK ships none.** We keep a table
  (`strings.ts`), and a component that adds a word needs a line there.
- **RAC is stable and widely used.** UI SDK is a beta and Solid 2 is new: we found one
  library bug (B1), and there is less help to find.
- Page Up and Page Down move by one visible page; here by ten rows. Fixable with a key
  handler of ours.
- Back with focus in the tree moves it to the open page's row; here it stays.
- RAC's virtualizer draws the long list from four lines; UI SDK's only computes, and we
  draw it in about 135. For those lines we get the sticky headers and the bar above.
- An error that reaches no boundary stops every later update in Solid, so `ui/Boundary` is
  a rule to keep, not an extra.
- The columns' tree is flat rows. UI SDK nests a group inside its item, so an open
  provider's box covers its registers. A tool that clicks the middle of the item hits a
  register; the journeys click the label instead. Check VoiceOver (checklist, step 2).

Neither: the search field is a `combobox` over a `listbox` (RAC: a menu), the tree is a
`tree` (RAC: a `treegrid` with a button per group), Select's button is a `combobox`. Rows
are 29.5 px in a long list, 30 in RAC, which rounds. LaneGraph measures itself in one more
step: Chrome reports a harmless "ResizeObserver loop" error that React's scheduler avoids.
The dev build warns `HUGE_FAN_IN` on /catalog/scb/ulf: the renderer itself tracks each of the
7,027 rows of a plain list.

### Workarounds, counted by one rule

A workaround is code of ours that is there because the library or framework does not do
what we need. Lines are ours, without comments, blanks and imports, and every line that
serves the workaround counts, on both sides: its variables, its cleanup and the attribute it
sets. Same row, same need. The first count gave Solid 150; the design review found lines
missing, and this is the recount.

| Need | React | lines | Solid | lines |
| --- | --- | --- | --- | --- |
| Tab stop and focus when a group collapses | `tree_focus.ts`: RAC has no controlled focused key, so we capture its state from a render prop | 40 | W2, `onFocusIn`: the tab stop goes to the first row, not the group | 13 |
| Collapse all | | 0 | B1, a library bug: one CSS rule | 3 |
| Focused and open row in a long list | the focused key is set by hand and unset before RAC's blur | 36 | W4: the virtualizer drops both rows on a long jump, and the highlight is put back by hand | 34 |
| Hold a row in view while rows are measured | `revealAfterLayout` | 13 | W5, `reveal` and its map of elements; also brings the open page's row into view on load, which React lacks | 27 |
| Focus after the list opens another register | an observer that waits for RAC's later passes | 41 | W6, `left` and `stay` | 28 |
| Tab into the list opens nothing | RAC selects the first row on focus | 27 | | 0 |
| Arrows, typing and Space do not open what they pass | RAC gives no reason with a selection | 8 | W9: UI SDK selects while typing; W3: Space asks to clear the selection | 21 |
| Press on the row already selected | no event for it | 10 | W10, in the list only | 7 |
| Place in the list, current page | `aria-posinset` is wrong; `aria-current` only through `render` | 26 | W12: the place counts the whole list, not the section; the tree's own `current` reopens groups | 16 |
| Not rebuilding the collection | memoized renderer, `dependencies` | 13 | | 0 |
| Palette closing, layer, Escape | non-modal popover does not close itself | 35 | W7: the browser's padding on a popover; W13: Escape does not clear the field, and typing, Enter and leaving the window change whether it is open | 12 |
| `aria-modal` | not forwarded | 3 | | 0 |
| Swedish | shipped | 0 | W11, `strings.ts` | 44 |
| Dev build speed | | 0 | W8, `performanceTracks: false` | 1 |
| **Total** | 11 needs | **252** | 11 needs | **206** |
| Drawing the long list | `<Virtualizer>` and its options | 4 | the row and box types, the mirror of the rows, `sync`, measuring, placing | 135 |
| **Total with the drawing** | | **256** | 12 needs | **341** |

Without `strings.ts`, Solid has 162, or 297 with the drawing.

How it comes out: without the drawing Solid has a fifth fewer lines, and as many separate
workarounds. With it Solid has a third more. Eight of the needs take code of ours in both.
**"Clearly fewer workarounds than React" does not hold**, whichever way it is counted: fewer
lines is true only when the drawing is left out, and fewer workarounds is not true at all.

### Not run, and the manual checklist

Not run: Firefox and WebKit. This box is arm64 without root, and Playwright, Mozilla, Debian
and Ubuntu's arm64 archive are all outside its network rules. Not run either: a screen
reader and a touch device. Do these by hand on a `dev.sh` of this branch.

1. **Safari and Firefox, mouse.** /catalog/scb/lisa: press "Individer" in "Tables", then a
   variable in the second column; the column narrows, then the page opens. /catalog/scb:
   scroll the second column fast; headers stick, no blank gaps. Press the search field, type
   "kommun", press a result. A variable page with a project open: drag both slider thumbs.
2. **VoiceOver in Safari, the tree.** /catalog/scb: move to "Statistiska Centralbyrån",
   which is open, and press VO+Space. It must open that provider, not a register in the
   middle of the group. A click sent to the item by script does open the provider. This is
   the check most likely to fail.
3. **VoiceOver or NVDA, reading.** In the tree ↓ and ↑ say the name, level and open or
   closed. → goes to the variables and says "n of m". In search, results are counted and
   each row is read as ↓ reaches it. On /project the thumbs say "From year Years for" and the
   table, and removing a column reads the whole question.
4. **Touch (iPhone or iPad).** /catalog/scb/lisa at phone width: "Browse
   registers", choose a register; it closes. Drag a slider thumb. Tap a filter pill twice; no
   hover colour stays. Study years: the popover opens under its button and closes on a tap
   outside. Data format: the list opens where it can be read.
5. **Safari zoomed to 200%.** /project: nothing is cut off, dialogs fit.

## Recommendation

**Stay on React; do not switch now.** The rule asks for two things.

- *Everything works:* yes in Chromium, and nothing met the fail criterion. Not known in
  Safari, Firefox, with a screen reader or by touch: the checklist above is still open.
- *Clearly fewer workarounds:* no. Both apps need eleven, and with the code that draws the
  long list Solid has more lines.

What a switch would give is speed: most page loads take about half to two thirds of the time,
though /catalog/scb and /catalog/scb/lisa differ less and one click is slower. That is
real, but it was not the question, and the bundle and the amount of code are the same. The
price would be a beta library, a new framework, our own Swedish and our own list drawing.

Do instead, on main: fix the faults listed below. Most are a few lines, and none needs Solid.

Look again when UI SDK is stable and either draws a virtual list itself or keeps the
focused and selected rows, and ships Swedish: that would remove W4, W11 and the drawing,
213 of the 341 lines. This branch then needs main merged in, and every `.tsx` changed on
main ported. If that is not planned, delete the branch; this file has the findings.

## Decisions

- **Plain models, thin views.** The rules are in plain modules (`coverage_model`,
  `source_model`, `delivery_model`, `lane_model`, `browse_nodes`, `column_items`,
  `palette_rows`); components draw them. They would serve React as well.
- **Fetches** use a keyed `createResource`, not an async memo under `<Loading>`: a
  transition would hold the old page on screen instead of the skeleton.
- **`Autocomplete`, not `Command`,** for the palette: it opens under the field in the bar.
- **`aria-current` by hand, not Tree's `current`,** which reopens the row's groups.
- **Plain `<button>`, `<input>` and `<label>`** where nothing more is needed.
- **One code path in ColumnList:** always the virtualizer; up to 1,500 rows it keeps every
  row, so find-in-page works.
- **Study years keep focus inside** (`modal="trap-focus"`), as RAC's popover did; UI SDK's
  default closes it when Tab leaves.
- **A slider thumb's name carries its group's,** or a project page has several "From year".
- **Refused changes call `details.cancel()`,** except two: the tooltip of a span whose text is
  not cut keeps the wish, so it opens when the pointer reaches a part that is; and the
  slider applies the clamped year (a controlled component ignores `cancel`).
- **A pending focus in `ColumnList` is not cancelled when its effect runs again,** only when the
  list goes: cancelling would lose the focus after a re-root.
- **`DataTable` is not ported:** nothing on main uses it.
- **Journeys:** only locators changed (`treeitem`, `option`, `combobox`), with
  `press_row` to click a tree row on its label.

## Lint

`eslint-plugin-solid` 0.20.1 runs in Oxlint as a JS plugin (`.oxlintrc.json`, the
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

## Faults in the React app (fixed here, still on main)

Of the first four, only 1 comes from RAC; 2, 3 and 4 are our own and say nothing about the
library.

1. After "Collapse all", Tab lands on the tree itself and ↓ opens an unrelated register.
2. The period slider's thumbs sit 8 px above the centre of the coverage bar: `top: 12px` in
   `PeriodThumbs.module.css` no longer matches the 40 px row.
3. A break mark has no tooltip under the mouse while the slider covers it (keyboard focus
   opens it). Fix: `z-index: 1` on `.breakMark`.
4. The open page's row is not in view on load, in short lists too: on /catalog/scb/lisa/kon
   it is 6,358 px down.
5. The classification select on a project page says its label twice: "… Classification for
   Utbildningsnivå (3 positioner) in Individer Classification". Checked.

The reviewer also saw the three graphs on /project disappear in React when one window was
resized 375 → 768 → 1280 → 1920 px. **Not reproduced:** the same steps with the same project
file showed all three, at the same heights as in Solid, at every width.

## Faults in both apps (the design review's; not fixed here)

Each was checked in both sources, except the last, which is the reviewer's.

- `Pill.module.css`: the years of a column in the project use `--accent-bg`, a background
  colour, as text.
- The search palette's error is styled by hand, not a `ui/StatusRow`.
- `ReportProblem.module.css` uses `display: contents`, which DESIGN.md forbids.
- "More" and "Less" under a graph are a plain `<button>`, not `ui/Button`.
- Both browse columns say "Loading…" in a plain paragraph instead of a `Skeleton`.
- The study years popover has no focus ring when it takes focus itself.
- The search field's ring is on `:focus`, not `:focus-visible`.
- Reviewer's, not checked: raw px and rem where a token exists, in seven CSS modules; `min-width: 0` missing
  in `AddBar`; `box-sizing` and a maximum width missing on the study years popover.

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
