---
name: reg-webapp-frontend-design
description: >-
  Register Research Toolkit `reg_webapp` UI-authoring design skill. Use before building
  new or substantially reworked SPA views, components, app-shell surfaces,
  catalog/project-authoring flows, responsive layouts, or any rendered change under
  reg_webapp/frontend/. Load it together with `frontend-design:frontend-design`. This is
  the pre-implementation counterpart to `reg-webapp-design-reviewer`.
---

# Reg webapp frontend design

Shape new or substantially reworked `reg_webapp` UI **before implementation**: write a
design brief that composes the committed design language, check it against the closest
existing view, then build to it. On this trial branch the stack is Solid 2, UI SDK
for behavior, and CSS Modules reading the roles in `src/tokens.css`; load the
`solid-ui-sdk` skill with this one for the library rules. The post-implementation
pass is `reg-webapp-design-reviewer`.

## Consistency is the design

The design language is decided and committed in `reg_webapp/frontend/DESIGN.md`. Here
the win condition is a view indistinguishable in language from the best existing one,
not a distinctive look per page. A pattern the system lacks (a new primitive, a new
colour sub-system, a new viz encoding) is a **design fork**: surface it with a
recommendation before building; never invent a one-off silently.

## Pair with `frontend-design:frontend-design`

Load the plugin skill alongside this one for process and craft: plan, check the plan
against the brief, build, critique from screenshots; "spend your boldness in one place"
and remove one accessory; and its whole "More on writing in design" section. DESIGN.md
sets every value. Where the plugin says otherwise, DESIGN.md wins:

- "The hero is the first thing": there is no hero. A detail pane opens on breadcrumb and
  `h1` (DESIGN.md → "Layout").
- "Choose your typefaces" and "a 4–6 hex palette": the pairing and tokens are fixed. The
  plan step is the design brief below, which composes existing roles.
- "A monospace face for small data labels" as a tell: mono for machine identifiers is
  settled. Mono for labels stays forbidden, so the two agree on labels.
- "Line lengths under 80 characters": prose in a pane stays under 60.

Where they agree, both apply: no all-caps tracked eyebrows, no middle-dot meta strings,
no "WORD — fragment" labels, no trailing arrows, no page-load motion, motion answers a
user action, no SaaS card kit, sentence case, errors say how to fix it.

## Read first (in this order)

1. `reg_webapp/frontend/DESIGN.md`: front matter is the token set, prose says why and
   how. **On any conflict it wins over this skill.**
2. `reg_webapp/frontend/DESIGN.md` → "Words": the only words that appear on screen (a
   steward site, plain researcher language; no "held", "segments" or catalog internals).
   Then "Components" for the primitives. `reg_webapp/DESIGN.md` → "Catalog pages" only
   if the change touches them.
3. `reg_webapp/frontend/src/tokens.css`: the roles as implemented, held to the front
   matter by `lint:tokens`.
4. `reg_webapp/frontend/src/lib/ui/`: the primitives (one file each) and the one or two
   closest to what you are building.
5. The closest existing view: the pattern you extend.
6. If the change touches a server response shape: `crates/reg-meta/openapi.json` and the
   generated `reg_webapp/frontend/src/lib/api-types-rust.ts` before proposing UI.
7. The UI SDK page for each component you use:
   `reg_webapp/frontend/node_modules/@ui-sdk/solid/docs/components/<name>.md`. The
   installed docs match the pin; do not write from memory.

## Composition ladder (reuse first)

Name in the brief which rung you stopped at:

1. **An existing view pattern.** Most "new" views are an existing pattern with different
   data.
2. **A shared primitive** from `src/lib/ui/`, imported by its file (DESIGN.md →
   "Components").
3. **A UI SDK component** for behavior no primitive covers.
4. **A new CSS Module on semantic roles**, as small as possible. A reusable new unit
   belongs in `lib/ui/` and is a fork to surface first.

A new dependency stops the work until it is justified against the repo ladder.

## Behavior layer: UI SDK, always

**Never hand-roll a widget UI SDK covers:** Dialog, Popover, Tooltip, Menu, Listbox,
Combobox, Autocomplete, Select, Slider, Tabs, Collapsible, Tree, Checkbox, Radio, Toggle.
A plain `<button>`, `<a>` or `<input>` that needs no more behavior stays plain. No
Tailwind, shadcn or a second token system.

- **Values.** `onValueChange`, `onExpandedChange` and `onOpenChange` take `(value,
  details)`. A controlled change is either applied or refused with `details.cancel()`;
  dropping it silently warns in dev and leaves the two out of step.
- **Items** have a stable domain `value` (FQID, slug), unique across the whole list,
  sections included, never an array index. Give `label` to an item whose children are not
  plain text: type-ahead and announcements read it.
- **Lists.** `<For each keyed={(item) => item.id}>` for rows with an identity;
  `keyed={false}` only for rows without state of their own.
- **Controlled state** is owned by the app. Route every change, header buttons included,
  through one handler.
- **Filter by changing the items**, never by hiding rows with CSS.
- **Listbox** wraps at its ends by default: our lists pass `loop={false}`.
- **Labels.** The library ships English defaults for what it announces and no
  translations: each goes through `src/lib/strings.ts`. A slider thumb needs its own
  `aria-label`, with the group's name in it where a page has several sliders.
- **Keys.** The parts own the keyboard. A handler of ours runs before the library's, for a
  key the library does not have (← to the other column); it stops the event it takes.
- **Element.** A `render` prop changes the element (a palette row is an `<a>`): spread the
  given attributes, one root.
- **Routing.** An `href` is followed by the app's one click listener over the vanilla
  router (`onNavClick`); rows that are not links call `router.navigate`.
- **Virtual lists** use `createVirtualizer` with every row placed by it, and keep the
  selected, the highlighted and the focused row, or a long jump drops focus to the page.

## Required primitives and classes

- **A verdict or notice is a `ui/StatusRow`** (tone `error`, `warn`, `info`, `ok`;
  `live` for an alert or status). Never a hand-styled coloured `<p>` or a bare glyph; a
  data warning, a failed load and a refusal all render as one.
- **A classed anchor takes the shared `.link` class** (`utilities.css`), so it gets the
  ink-with-accent-underline look; a plain `<a>` with no class already has it. A row that
  is itself a link keeps its own module class.

## Swedish text: filtering and sorting

- **Filtering** goes through the existing `rankFilter`/`foldSearch` in
  `src/lib/catalog.ts`, a JS fold close to the server search's. It drops diacritics:
  "alderspension" finds "ålderspension". Never filter with
  Autocomplete's default filter (pass `filter={false}`): it disagrees with the server.
- **Sorting** Swedish labels uses one shared
  `Intl.Collator('sv', { sensitivity: 'base' })`, never bare `localeCompare`, so å, ä
  and ö sort after z.

## Tree and sticky-list gotchas

- The `Tree` DOM is nested: a `treeitem` holds its row (`TreeItemLabel`) and its
  `TreeGroup`. The item takes the focus, the label is the row you style. Indent by
  `var(--tree-level)`, never by nesting padding.
- Real nesting gives push-sticky group headers with plain `position: sticky`, in a
  virtual list too, where each section is its own positioned box.
- Closed groups unmount. With controlled `expanded`, several closed in one update can stay
  mounted (TRIAL.md, B1): keep the `[data-closed]` rule in `BrowseTree.module.css`.
- A Space on the selected row asks to clear the selection (`value` is null): refuse it.
- `current` opens the row's ancestors by itself. Our tree sets `aria-current` instead, so
  "Collapse all" holds.
- A collapse can hide the row that has the tab stop. Focus then enters at the group that
  holds the open page, not at the first row (`onFocusIn` in `BrowseTree`).
- Selection does not follow ←-to-parent, type-ahead or collapse. Selection drives the
  detail pane, so the brief states what collapse does to it.
- Inside a scroll container with sticky rows, focus rings are inset
  (`box-shadow: inset …`), or the sticky row covers them.
- `text-transform` on a labelling element leaks into the accessible name.

## Solid 2 rules

The installed Solid docs say how (`solid-ui-sdk` → "Read first"); these are ours:

- **Props are never destructured**, and a value read from them outside JSX, a memo or an
  effect's compute half is read once and goes stale.
- **No effect for derived data**: a memo. An effect only syncs with an external system
  (DOM measurement, a listener) and returns its cleanup from the apply half.
- **Fetches** go through `createResource`, `createCatalogRead` or a store in
  `src/lib/reactive.ts`: aborted when the key changes, stale answers dropped. Not an
  async memo under `<Loading>`: that holds the old page on screen instead of the skeleton.
- **State** lives in the plain-TS stores; the URL owns route state. No new state library.
- **Loading** is an explicit `Skeleton` with `aria-busy`.
- **Every column and pane renders inside `ui/Boundary`.** Without one, an error in any
  computation stops every later update on the page.
- **A JSX prop read twice builds its nodes twice**: read it once, or through a `Show`
  function child.
- **A store reader compares by entry** (`same_snapshot.ts`), so a store hands out a new
  object only when something in it changed.
- **ARIA booleans are strings** (`aria-expanded={open() ? "true" : "false"}`): a boolean
  `false` removes the attribute.
- **Virtualize only over the 1,500-row threshold** in `ColumnList`: shorter lists keep
  every row, so find-in-page works.

Don't load `webapp-testing`: `dev.sh` and agent-browser cover it.

## Visual rules DESIGN.md does not state

- Style in the component's CSS Module through module classes, `:hover` and UI SDK's state
  attributes (`[data-selected]`, `[data-highlighted]`, `[data-checked]`,
  `[data-disabled]`). Never target `[data-slot]` globally, and never import
  `@ui-sdk/core/web.css`.
- Focus: `:focus-visible` with `var(--focus-ring)`. A slider focuses the input inside its
  thumb: `:has(:focus-visible)`.
- A popup is a native popover: reset the browser's own padding on it.
- Overlay motion maps the popup's open state to the `motion.css` classes, so the
  reduced-motion collapse applies.
- Use UI SDK's CSS variables (`--anchor-width`, `--tree-level`) rather than measuring in
  JS.
- Accent-coloured **text** on a tint or surface uses `--accent-ink`, never `--accent`.
- Screen-reader-only content uses `.visually-hidden`, never `display: none`.
- 375 px horizontal overflow is usually a padded 100 %-width element missing
  `box-sizing: border-box`, or a flex child missing `min-width: 0`.

## Output: the design brief

Before coding, write a short brief in the working message or the PR description:

```md
Design brief:
- Surface: <route/component/flow>
- User task: <what the researcher/steward is trying to do>
- Pattern: <existing view + lib/ui primitives + UI SDK components; ladder rung>
- Layout: <desktop and below-breakpoint structure>
- States: <loading/empty/error/selected/focus/disabled>
- State owner: <store / URL / local>
- Keyboard model: <roving/grid/tree; where focus goes after collapse, close, delete>
- Forks: <none, or the pattern/primitive/colour the system lacks — needs a decision>
- Verification routes: <dev.sh shot routes and states>
```

Every new visible element reuses an existing primitive or token pattern from the same
surface. The PR body carries a short "new elements" table: element, nearest existing
analogue on the same page or column, and any deviation with its reason.

A DESIGN.md edit in a PR that changes UI is listed in the PR body as "new rule, proposed
by the implementer" or "maintainer ruling: <quote or ref>". Attribute a line to the
maintainer only with their words or a link to them; your own choice is never a ruling.

Check the brief against the closest existing view: same pattern, primitives, states and
names for the same things? A divergence, or a duplicate of an existing route, primitive
or data contract, is a design fork to surface with a recommendation. Then implement the
smallest coherent change that satisfies the brief.

## Verification

Write no component tests. Behavior is pinned black-box by the `flows` driver and the
existing pure-TS unit tests (AGENTS.md → "Testing policy").

1. `bash scripts/gate.sh frontend`: types, lint (Biome, Oxlint with the Solid rules and
   jsx-a11y, `lint:tokens`), unit tests, build and codegen drift check; none of it is
   visual. Narrower loop: that step's package scripts.

2. Render the changed view at the four widths:

   ```sh
   bash reg_webapp/dev/dev.sh --fixture-db shot --all <route>
   ```

   `dev.sh` prints its output directory on the first line. **Open** each PNG and read
   its `.snapshot.txt` (accessibility tree) and `.a11y.txt` (axe). Fix console errors
   and Solid (`[CODE]`) or UI SDK dev warnings. `smoke` is the desktop catalog flow only. Use
   `--db <db_dir>` instead of `--fixture-db` when content matters.

3. Run `bash reg_webapp/dev/dev.sh --fixture-db flows <out-dir>`; every journey must
   pass, with no assertion weakened. A new user journey goes in `reg_webapp/dev/journeys.sh` only when the
   Testing policy admits it; a component test is not the substitute.

4. Run `reg-webapp-design-reviewer` in a clean subagent; fix or explicitly dismiss each
   finding before declaring.

Attribution: adapted from Anthropic's Apache-2.0 `frontend-design` plugin concept
(LICENSE.txt); the rules above are specific to the Register Research Toolkit.
