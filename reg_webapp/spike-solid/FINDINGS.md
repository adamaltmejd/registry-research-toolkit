# Spike: Solid 2 + UI SDK for the browse columns (2026-12-15)

Code: this directory, on branch `worktree-spike-solid-uisdk` (uncommitted). Versions:
solid-js and @solidjs/web 2.0.5, @solidjs/vite-plugin 3.0.1, @ui-sdk/solid and
@ui-sdk/core 0.1.0-beta.25 (latest; `bunfig.toml` sets `minimumReleaseAge = 0`, since
beta.25 is 5 days old).

Scope: `BrowseTree` (live data from the fixture server) and the virtualized `ColumnList`
(synthetic: 5,000 rows in 20 sections, names that wrap). Both were driven with real
keyboard input in Chrome. Not covered: the Slider, the command palette, screen-reader
output, sv-SE strings, Oxlint, and the `flows` journeys (the spike is not the whole app).

## What passed with no workaround code

| Behavior | React today | Spike |
|---|---|---|
| Current page row gets `aria-current="page"` and the tab stop | `tree_focus.ts`, state captured from the className render prop | `current` prop |
| Selection follows the arrows and opens the page | RAC selection plus navigate | `activation="automatic"` plus navigate |
| Typeahead moves focus only; Space still opens a row | RAC behavior | `details.cancel()` when the reason is `list-navigation` and the key is printable |
| Collapse all leaves the tree tabbable | `visibleKey` and `keepFocusVisible` | built in: collapse moves focus to the branch |
| A press on a group opens it and its page, and never closes it | `expandGroup` reads RAC's live state | `expandOnPress={false}`, plus `onAction` and `controller.expand` (the default press toggles) |
| `aria-current="true"` on the register row under a variable page | `render` prop | plain attribute passes through |
| → hands focus from the tree to the list, ← hands it back | `focusBrowseColumn` | `listController.focus()`, `treeController.focus()` |
| Arriving in the list by → or Tab selects nothing | `pressing` ref | default behavior |
| End reaches the unrendered 5,000th row | RAC Virtualizer | `onHighlight` plus `scrollToIndex` |
| Typeahead finds unrendered rows | RAC | `items` prop |
| The selected row keeps the tab stop while focus is away | `persistSelected`, a MutationObserver, `onBlurCapture` ordering | one `controller.highlight()` on focusout, plus `keep` in the virtualizer |

Size: the spike's two components are 329 lines. The React equivalents (`BrowseTree.tsx`,
`tree_focus.ts`, `ui/ColumnList.tsx`) are 1,006 lines. This is not like for like: the
React versions also carry sticky provider rows, the Classifications row, load errors,
in-project counts, the selection bar, filters, leaving rows and refocus on re-root.

Bundle (gzipped JS, `gzip -9` over `dist/assets/*.js`):

| Build | Solid 2 + UI SDK | React 19 + RAC |
|---|---|---|
| Empty app, runtime only | 10.5 KB | 67.6 KB |
| Tree, listbox and virtualizer (spike / throwaway RAC build) | 72.6 KB | 119.9 KB |
| Widgets alone (difference) | about 62 KB | about 52 KB |

The saving is the runtime, about 57 KB. Per widget, UI SDK is a little heavier than
RAC. The full React app built today is 210.7 KB.

## What failed or needs work

1. **UI SDK defect with controlled `expanded`.** `controller.collapseAll()` leaves
   collapsed groups mounted with `data-closed`, and their children stay on screen. The
   docs say a group stays mounted only until its closing animation ends, and there is
   none. Controls in `src/Control.tsx` (open `/control`):
   - uncontrolled `items` tree: correct;
   - the same tree with `expanded` / `onExpandedChange` on a signal: defect;
   - hand-composed parts with controlled `expanded`: defect.
   So it is UI SDK in controlled mode on Solid, not the spike's code. Not checked on the
   React adapter, and not reported. A CSS rule hiding
   `[data-slot="tree-group"][data-closed]` works around it.
2. **The Solid adapter is outside UI SDK's tested set.** The tree and listbox docs say
   their "Tested Behavior" lists run in React, Vue and web components.
3. **Revealing a row after a jump.** End scrolls by estimated heights; once the wrapped
   rows are measured, the focused row sits just below the view. React needs a settle
   loop (`revealAfterLayout`) for the same reason, so that workaround stays.
4. **Section headers in a virtualized list.** `ListboxGroup` has to wrap its options,
   which a flat virtual list cannot do. The headers become `role="presentation"` rows,
   so options lose their group name. The real cost needs a screen-reader check.
5. **Solid 2 sharp edges.**
   - One uncaught error in any computation halts the whole reactive system
     (`REACTIVITY_HALTED`), and every later update is dropped. My own bug, a row read
     past the end of a shrinking list, froze the tree. An `<Errored>` boundary per
     column would contain it.
   - Library callbacks (the virtualizer's `key`, `estimate` and `keep`) run outside
     tracking scopes, so they read plain mirrors that an effect keeps current.
   - The virtualizer's `subscribe` reports changes only, so the list stayed empty until
     its rows were read after connecting.
   - The dev diagnostics named each of these precisely, and so did UI SDK's warnings on
     controlled state ("asked for `expanded` [...] and `expanded` stayed []").

6. **The journeys' tree locators change.** React renders the browse tree as a
   `treegrid` of `row`s; UI SDK renders a `tree` of `treeitem`s. `journeys.sh` presses
   or checks `row "<name>"` in 8 steps (lines 91–217), which would become `treeitem`.
   The `listbox` and `option` locators carry over.

## Agent tooling

UI SDK ships a `ui-sdk` skill (`npx skills add vercel-labs/ui --skill ui-sdk`) and
Markdown docs inside each package (`node_modules/@ui-sdk/solid/docs/llms.txt`).
solid-js ships `CHEATSHEET.md` and `skills/`, written for code generation, including a
list of the 1.x and React habits that cause bugs. Both were enough to write the spike
without reading library source.

## Open before a decision

- Attribute the collapse-all bug: rerun it on `@ui-sdk/react` or the web components.
- sv-SE: the Slider's thumb labels and the tree's announcements default to English and
  must be set per language. React Aria ships the sv-SE strings.
- The Slider (two thumbs) and the command palette (`Command` or `Autocomplete`).
- A Solid 2 replacement for the about 30 Oxlint React rules.
