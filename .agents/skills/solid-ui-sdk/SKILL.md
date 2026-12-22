---
name: solid-ui-sdk
description: >-
  Register Research Toolkit rules for the `reg_webapp` SPA on Solid 2 and UI SDK. Use
  before writing, changing or reviewing any `.tsx` under `reg_webapp/frontend/`: it
  names the installed library docs to read and our own rules on top of them.
---

# Solid 2 + UI SDK in reg_webapp

Neither library matches what you remember: Solid 2 is not Solid 1 and not React, and
UI SDK is a beta. Read the installed docs, which match the pins; do not write from memory.

## Read first (paths from `reg_webapp/frontend/`)

1. `../DESIGN.md` → "The SPA's stack": the decisions, and each workaround with its cause
   and what would remove it.
2. `node_modules/solid-js/CHEATSHEET.md` and `node_modules/solid-js/skills/solid-2.0/SKILL.md`.
   On a dev warning `[CODE]`, the section of that code in
   `node_modules/solid-js/skills/reactivity-diagnostics/SKILL.md`.
3. `node_modules/@ui-sdk/core/skills/ui-sdk/SKILL.md`, and the reference it sends you to.
4. `node_modules/@ui-sdk/solid/docs/llms.txt`, then `docs/components/<name>.md` of each
   component you use. For a behavior no component has, search `docs/core.md` by heading.
5. `DESIGN.md` for how it looks and reads. The language does not change with the library.

Missing dev dependencies: `bun install --frozen-lockfile` in `reg_webapp/frontend/`.

## Our rules

- **Pins.** `solid-js`, `@solidjs/web` and `@ui-sdk/*` are exact, and the two packages of
  a pair move together. Seven-day release age, never lowered. On a move, check each
  row of the workarounds table and delete the ones it makes unnecessary.
- **No library source patches.** A workaround uses the documented API or our own CSS,
  carries a comment that names its cause, and has a row in the workarounds table. A behavior that
  would need library code rewritten is a stop: write it down and report it.
- **Library bugs** (UI SDK or Solid) and missing features go in the main checkout's
  `.local/ui-sdk-log/LOG.md`, in the format it states; a confirmed bug gets a report text
  in UI SDK's own format there. Post nothing.
- **An `<Errored>` boundary per column and pane.** An uncaught error in one computation
  stops every later update on the page, so no column renders outside a boundary.
- **State.** Shared state stays in the plain-TS stores and the router; `from()` or an
  effect bridges them. Library callbacks (`key`, `estimate`, `keep`, controllers) run
  outside tracking: give them current plain values, never a stale closure.
- **Framework-free modules** (`api`, `period`, `lane_graph`, `router`, `reg_core`, …) are
  imported unchanged. Do not fork one to suit Solid.
- **Strings.** The app and the library both speak English: leave an announcement of the
  library's in place unless ours says more. A part that needs a name gets it from us.
- **CSS Modules on the roles in `tokens.css`.** Style UI SDK state attributes
  (`data-selected`, `data-highlighted`, …) from our own classes; never import
  `@ui-sdk/core/web.css`. `@ui-sdk/core/layer.css` comes first.
- **No new component tests.** AGENTS.md → "Testing policy" wins over the library skill's
  "every task gets tests"; the journeys are the oracle.
- **No agent tools, WebMCP or `createAgent`** unless asked: the library skill's
  "make it agent-ready" step does not apply here.
