# reg_webapp — design

The Rust server (`reg-meta serve`) answers every `/api` route: catalog reads (context,
search, docs and catalog nodes) and project operations (validate / order). There is no
Python web server. This file records the package-local design rationale. Cross-cutting
topology (package tree, dependency graph, perf budgets, version policy, testing-strategy
overview) lives in the root `ARCHITECTURE.md`; remaining/unbuilt work lives in GitHub
issues. The API contract is `conformance/api/operations.toml` with its snapshot
`crates/reg-meta/openapi.json`.

The SPA shell, search, provider, register, variable, classification and loaded-project
pages use the current API. The earlier SPA is archived on
`archive/reg-webapp-spa`.

## Loaded projects

The browser keeps one working `project_data.json` in localStorage, opened from a file
(there is no paste field). WASM checks every opened file and edit before it becomes a
typed draft. Rejected input stays unchanged for download or discard; no migration is
attempted, and its structural issues are listed in full under the verdict. Opening a
replacement or discarding the working copy asks first. Download remains available if
browser persistence fails.

Every tab of a site works on that one copy and every edit writes it whole, so a tab takes
the stored copy whenever another tab writes it (the `storage` event), without writing it
back. It then drops what was asked or staged about its old copy: an open removal or
discard question, a refused table edit, and a variable page's staged columns and years.
Nothing announces the change. A tab whose own write failed keeps its copy, the only one,
and a file chosen before another tab made a project does not replace it.

The banner and project page share one catalog check (`createProjectCheck`): `order`,
through the shared abortable `createResource`, 350 ms after the last accepted edit, with no
manual trigger. `order` answers everything the page shows, so this check does not call
`validate`: both run the same check (on a steward server including the holdings stage of
`materialize_order`, so a column the steward does not hold blocks here too), an
`order_blocked` refusal carries every finding that `validate` would list, and a success
carries the non-blocking findings with the entries, row keys and clips the delivery
summary draws. Those clips are the logical order's: years the steward's tables lack
(`coverage_gap`) are listed as a warning but not subtracted from the summary's years.
The SPA sends only drafts WASM accepted; a `project_invalid` refusal, should the server
disagree, is read the same way. One verdict function names the result for both, in the
words of `frontend/DESIGN.md` → Words. Issues sit under their table or column, with
links from the verdict that focus them. The banner retains the project name, table and
column counts, verdict and download save state across routes. A restored local draft is
recovery, so it remains unsaved until downloaded. The study window is a window-band
picker in a popover from the banner's "Study years" button, bounded by the catalog's
half-open period span. A new project starts
at 2015 through the catalog's last year. Moving the study window never rewrites source
periods.

Variable pages project their segments into a single coverage LaneGraph. A column is the
exact table and spelling pair; selection and its availability-bounded add window are
local to the page. Adding appends one binding per variable, with no type and no
classification pin, so the order reads the catalog's for each year. It goes to the
table's sources that already order the years asked for, no two over one year; years none
of them has widen a source or take one of their own, so no file reaches years it was not
pressed for, and a choice of deliveries can split a source. WASM checks the candidate
before the existing project store writes its sources. Source cards author classification
pin, removal and source period through checked candidates and the same sources write
path. Each table supplies a coverage row over its binding
lanes on one shared data axis. Stored periods are never narrowed on load. Variable and
group pages read one hop of succession relations: one between two of the page's variables
stands them next to each other with a line under the newer one's name, and one that leaves
the page is a link below the timeline, never another lane or an arrow (frontend/DESIGN.md →
"Time"). Adding starts from the variable page;
register rows link there, and both those rows and already-bound columns show in-project
state without a checkbox.

The picker greys out the adds the order would refuse and gives the reason (maintainer
ruling 2026-12-25: "columns the order would refuse in the study years are shown greyed with
the reason and cannot be added. One rule with the server's refusal, not a second copy").
It holds no rule of its own: for each add a press can make it builds the sources that
press would write, with the added variable alone, and asks `validate` about all of them in
one project (`lib/refusals.ts`); `validate` answers 200, so the question is not counted as
a blocked order. A column the press takes nothing of is asked over the study years, and a
parallel file with nothing there over its own. Every error on a table or column of that
project refuses its add, except `release_ambiguous`, which the table's card resolves after
the add. A column the chosen database lacks, or of a table whose deliveries did not load,
is not asked about: it takes no press and says so already. Nothing is greyed that the
order would accept on its own: a refusal that another add's sources could have caused (a
steward server judges the sources that share a file together) is asked again alone. A
steward server checks its files only once the catalog check passes, so the refused are
dropped and the rest asked again. An answer is read only while the study years, the
database and the table's sources are those it was asked about. The add button waits for
the answer, and a staged add that is refused is dropped. A request that did not run greys
nothing and shows a Retry, and the project's own check still reports the problem.
These requests come out of the write limit (Cost protection, below) that the reader's own check
and order draw on, so the picker spends a share of it: 40 requests at once and one back every
two seconds, kept in localStorage for every tab. When the share is spent the columns not yet
answered are not greyed, and a line says that not every column was checked.

The project page shows the logical order under the tables as "What will be delivered",
grouped by project table and catalog table: columns and years, the years a column cannot
deliver (clips) and the row identifier. There is no order page. A steward site whose
steward has an extract runner (`steward_config.extract_runner`) offers the order file
(maintainer, 2026-12-08, #2679, replacing the 2026-11-04 ruling of no order-file
download; 2026-12-09: only where an extract runner reads it, no dialog, named after the
project), so a steward's coordinator makes it where researchers make the project rather
than by calling the API: "Generate order", last on the page, posts the draft to
`materialize_order` and saves the answer's `data`, the file the extract runner reads, as
the project's name made file-safe (`commuting-and-earnings.json`). It is inert while the
project has no name or the check refuses it (the same check already runs the holdings
stage), and an `order_blocked` refusal there, should the order have changed since, lists
its findings located as the verdict's are. A steward's `order_instructions`, when it
sets them, say how to order. Register-name reads are shared with catalog browsing.

**Catalog artifact.** `ARCHITECTURE.md` and `crates/DESIGN.md` own the compiled
contract. The webapp admits one immutable catalog DB and delegates reads to the shared
SQL reader. A steward deployment also admits that steward's holdings DB, which carries
its scope and its `steward_config` branding (`/api/context`).

## The SPA's stack: Solid 2 and UI SDK

The SPA runs on Solid 2 (`solid-js`, `@solidjs/web`) with UI SDK (`@ui-sdk/solid`) for
the behavior of its widgets, and styles them itself. It moved from React and React Aria
on 2026-12-22 (the maintainer's decision, after using both side by side in Chrome and
Safari): most page loads took half to two thirds of the time, with the same bundle size
and about as much code. The price is a beta library and a new framework, so the rules
below limit what that can cost. `frontend/DESIGN.md` still decides how everything looks;
the rules for writing the code are in the `solid-ui-sdk` skill.

- **Pins.** `solid-js` and `@solidjs/web`, and `@ui-sdk/core` and `@ui-sdk/solid`, are
  exact, and the two of a pair move together. A move reads the table below: each row says
  what would make its workaround unnecessary, and the row and its code go together.
- **Library code is never patched**, by a patch file or by a bundler alias. A workaround
  uses the documented API or our own CSS, has a comment with its cause, and has a row
  below.
- **Every column and pane renders inside `ui/Boundary`.** In Solid an error that reaches
  no boundary stops every later update on the page. A failed pane says so in its place,
  offers "Try again", and also recovers when what it reads changes.
- **Plain models, thin views.** What a view decides is in plain modules
  (`coverage_model`, `source_model`, `delivery_model`, `lane_model`, `browse_nodes`,
  `column_items`, `palette_rows`); the components draw them. Shared state stays in plain
  TypeScript stores and the router, read through `reactive.ts`.
- **Fetches** use the keyed `createResource` in `reactive.ts`, not an async memo under
  `<Loading>`: that keeps the old page on screen, where the design shows a skeleton.
- **One code path in the variables column** (`ui/virtual_rows.ts`): always the
  virtualizer, which keeps every row up to 300 rows, so find-in-page works there.
- **A register page paints its first 100 variables before the rest,** which follow
  after that frame. Reached by Back or Forward (`router.popped`) it draws them all at
  once, so that a scroll position can be restored below the first rows.
- **`Autocomplete`, not `Command`,** for the search: it opens under the field in the bar.
- **The browse trees' rows are flat:** a group's rows follow its row instead of
  sitting inside its item in a `TreeGroup`. WebKit sends a screen reader's press to the
  middle of the item, which in an open group is a register. It also avoids a library bug
  that leaves groups mounted when one update closes several.
- **`aria-current` is set by hand,** not with Tree's `current`, which only says "page":
  a register's row says "true" while a page under it is open.
- **The route decides which provider is open** (`openProvider`): `BrowseTree` controls
  `expanded`, refuses the tree's own changes, and gives a closed provider no children,
  so nothing offers to open it. No open state is kept or stored.
- **A provider's column comes back on Back** (`ProviderColumn`, `router.entry`): what it
  showed is kept in memory when it unmounts, under the history entry of that visit, with
  the measured row heights, since the virtualizer places a long list by them.
- **Study years keep focus inside** (`modal="trap-focus"`): by default the popover closes
  when Tab leaves it.
- **A refused change calls `details.cancel()`.** Two do not: the tooltip of a text that is
  not cut keeps the request, so it opens when the pointer reaches a part that is; and the
  period slider applies the clamped year instead.
- **A pending focus in `ColumnList` survives its effect running again** and is dropped only
  with the list: cancelling it would lose the focus when the list opens another register.
- **The library speaks English, as the app does.** Its own announcements stand unless ours
  say more (the search's result count). It ships no translations, so a translated site
  needs its own words for each.

### Workarounds

What our code does because the library does not. Checked against UI SDK 0.1.0-beta.26 and
Solid 2.0.6.

  | Where | Cause | Remove when |
  | ----- | ----- | ----------- |
  | `BrowseTree`, `onFocusIn` | The tab stop stays on the row last focused, also when another page opens from elsewhere, and goes to the first row when its provider's list closes | The tab stop can be set without moving focus |
  | `BrowseTree`, `onValueChange` | Space on the selected row asks to clear the selection | A tree can require a selection |
  | `BrowseTree`, the effect that scrolls | The controller's `reveal` also takes focus | It can scroll only |
  | `typeahead.ts` | Type-ahead selects what it passes, and selecting opens a page | Type-ahead can move focus only |
  | `virtual_rows.ts`, `keep`, `highlighted`, `focused`, the first row | The virtualizer drops the focused and the selected row on a long jump, and focus falls to the page; a scroll drops the row with the tab stop, and Tab lands on the scroll box | It keeps those rows |
  | `virtual_rows.ts`, `reveal`; `ColumnList`, `onFocusIn` | Rows are measured once drawn, and each measurement moves the rows after it, also away from a row Tab or → has just scrolled to | The virtualizer reports when it has settled |
  | `leaving.ts` | Focus is lost when the list opens another register and its rows are replaced | The list keeps focus over new items |
  | `ColumnList`, `openOwn` | A press on the row already selected reports no change | A press is reported apart from the selection |
  | `ColumnList`, `ProviderColumn`, `sync` and the boxes | The virtualizer only computes; drawing the rows and the sticky headings is ours | The library draws a virtual list with sections |
  | `ProviderColumn`, `onValueChange` | Space only asks to select, which is no press (`onAction`), and these rows are never selected | Space presses in a tree with no selection |
  | `ProviderColumn`, `stood` | A key move in a tree focuses the next item without `preventScroll`, so the browser centres a row that is out of view | The tree focuses without scrolling, as the list does |
  | `TopBar`, `onOpenChange` and `onKeyDown` | Typing, Enter and leaving the window open or close the search's list, and Escape does not clear the field | Each can be turned off |
  | `vite.config.ts`, `performanceTracks: false` | Recording every memo took seconds on a group of 66 lanes in development | The dev build is fast with it |

Known and left alone:

- UI SDK can show a popup as a bottom sheet, which we do not use. Its code is a separate
  14 kB chunk (gzip) in the build that no page loads. Leaving it out would take a bundler
  alias over a library file.
- Page Up and Page Down move ten rows in the lists, not one visible page.
- `LaneGraph` measures itself in a second step, and Chrome logs a harmless
  "ResizeObserver loop" error.
- The dev build warns `HUGE_FAN_IN` on a register with thousands of variables: the
  renderer tracks each row of a plain list.

### What lint does not catch

Oxlint runs `eslint-plugin-solid` with its Solid 2 rules, and jsx-a11y. Its `react/` rules
are off but for three that hold for any JSX. A review has to look for these:

- A signal written from an effect. The dev build warns (`EFFECT_RELAY_TEAR`), but only on
  a path someone runs.
- A ref or the clock read in a component's body: the body runs once, so the value is
  stale.
- `keyed={false}` on rows that have state of their own.

## Catalog pages

Provider, register and classification pages read `catalog/{ref}`. A provider's answer
holds its registers with their counts, and their lists only when the rows are few; the
variables column reads the others from `rows/{ref}`, one register's when it is opened
or the provider's whole when the filter is first focused. A table has no page:
its address reads the table, then renders its register's page with that table's filter
on (#2316). A register page also reads its `coverage` for its table rows, and a table's
`show` (its variables' years, per database on a steward with several) on the first
press of that table's filter (#2110). A provider page draws each register from its `periods` (merged
spans of its dated tables), with its `description`, `table_count` and `row_count`
(#2404). The generated OpenAPI types own the response shapes. An
implicit table shares its register's FQID, so its canonical link opens the register.

Catalog periods are half-open ISO date intervals. The frontend adapts the exclusive end
to reg-core's inclusive interval renderer, without copying its period grammar. The
register's `unplaced` list contains release names, not variable identities.

Catalog pages show no build findings: the catalog does not carry them (maintainer
2026-11-06, #2335; #2318 decides what comes back). `Finding.tsx` is the
project-validation renderer. The obsolete variants browser has no route or data source.

Variable value sets stay inline in the Values panel, deduplicated by hash across
segments, with column, table and period coverage. Where a table's releases share days, a
variable or group page reads the table's `show` to name each parallel file by its
release's qualifier, or by the release where the qualifier does not tell it apart; a
segment names only the release. Disclosures fetch codes on first expansion through `values`; hashes
never become routes. Flat sets use debounced server search and cursor paging.
Hierarchical sets start at level one, load children by parent code, and keep expanded
branches while search shows flat matches with levels. Only active search shows a
matching result count; sentinel items are labelled in plain words.

The list of classifications (`/catalog/class`) reads `show` at ref `class`: each
family's name, description and versions (name, part and years). On a steward site the
server lists only the families a held placement's rows carry. The browse column lists
them from the same read, below the providers.

A classification family page (`/catalog/class/<family>`) reads `show`: its publisher,
description and versions in start order, each with its part, the versions it succeeds
and its value set (the `variables` it also serves are not shown). A version route
(`/catalog/class/<family>/<version>`) reads the version, then its family, and renders
the family page with that version picked: one page, as a grouped variable's address
renders its group. The picked version's codes are its whole list through `values` with
`classification`; its changes since each version it succeeds are `values` with
`classification` and `compare`, paged, the counts from the first page. Every
classification name on screen is the name the server serves (`show`, or
`classification_name` on a segment row); the SPA never makes a name up from a slug, and
a null value-set classification is never inferred from its names. The project editor and
its findings name versions only from the segment rows already read, never with a `show`
per version (one binding can have dozens of candidates); where no loaded row carries a
version (a pin not delivered on the project's tables), it shows the version's own id,
the ref's last part, as an id. A cross-register version list names each variable's
register from the root read the browse column makes.

## Why no auth — cost protection instead

The data is public-ish registry metadata; there is **no server-side user-private state**
(project files belong to clients, never to the server). "Auth" here is really cost
protection: read GETs support ETag revalidation, and POSTs carry an origin-side
body-size cap and per-client rate limit (Cost protection, below). Real auth is a v2+
concern, layered on only if a steward ever needs private data.

## Layout

```text
reg_webapp/
  Dockerfile              # catalog bake and Rust server image (global)
  steward.Dockerfile      # a steward's image from released binaries
  docker-entrypoint.sh    # server startup and readiness probes
  fly.toml                # global origin deployment
  edge/                   # edge worker: API and MCP forwards, the SPA
  frontend/               # the SPA (VITE_SITE=regkit: the regkit.se build)
  dev/                    # local dev servers and browser driver
  DESIGN.md
```

Steward configuration and logos are not files here: `reg-build holdings` writes them
into the holdings DB as `steward_config`, and the server serves them at `/api/context`.

## Boot seam (artifact admission)

The Rust server admits its catalog at startup and refuses to serve otherwise
(`Catalog::open` in `crates/reg-catalog`): metadata must be well formed and its schema
version must exactly equal `reg_core::CATALOG_SCHEMA_VERSION`. A steward selection also
admits its holdings partner, whose manifest pins the base catalog's SHA-256. The `api`
admission corpus pins the refusals. The webapp ships no DDL or schema-version authority;
`reg-build verify` owns published artifact invariants.

## Catalog operations (the Rust server)

`reg-build` writes the immutable catalog; `reg-meta serve` reads it through
`reg-catalog`.

`conformance/api/operations.toml` defines the complete operation surface, parameters,
response shapes and error codes. `crates/reg-meta/openapi.json` is its server snapshot.
Catalog operations expose nodes, segments, coverage, schemas, relationships and
content-addressed value sets. Search ranks FTS hits across registers, tables, variables,
classifications, codes and documents. A steward deployment adds holdings and physical
orders (the MONA order file).

Documentation lives in the same admitted catalog. The docs operations search document
sections, return a document by content hash, list linked documents and serve embedded
PDF bytes. There is no separate docs database or schema gate.

## Context (the Rust server)

`GET /api/context` returns what the SPA shell shows as `{data, meta}`: the period span,
the server version and, in steward mode, the steward's presentation and logo
(`steward_config`). Catalog identity is in `meta`. The committed OpenAPI snapshot
describes its response; a Rust snapshot test keeps it identical to the server's rendered
document.

## ETag / Cache-Control

The Rust server sets the reads' ETags and `Cache-Control` (tiers in
`crates/reg-catalog`, validators in `crates/reg-meta/src/validator.rs`); a POST answer
(`validate`, `order`) carries no validator.

**Early revalidation.** App code and the compiled catalog DB are immutable for a process
lifetime; changing either replaces the process. At startup the server derives one token
from the SHA-256 of its own binary and the selected database files. File bytes, not
identity fields: `generation_id` does not cover `catalog_version`, which reaches
responses. The image hashes the binary and database when it is built (`Dockerfile`,
passed in as `REG_META_CONTENT_DIGEST` by the entrypoint): hashing the catalog at boot
on the throttled rootfs would outlast the entrypoint's 60 s readiness deadline. Without
the variable (local runs, the conformance suite) the server hashes its binary and base
catalog at boot; only the image digest covers the holdings partner too. A GET read's
strong ETag is that token plus the request's path and query, excluding `__edge_v`. The
edge reserves this parameter for its cache generation; the server removes it before
operation parameter validation and ETag derivation. Every other unknown parameter is
still rejected. An edge redeploy therefore keeps browser validators valid for unchanged
responses. A tower layer in front of every GET operation and download (a route layer, so
another method keeps its 405) answers a matching `If-None-Match` with a 304 before the
route runs, so a revalidation does no DB work and no body serialization.
`If-None-Match: *` still runs the route, since it matches only a representation that
exists. Only a 200 carries the ETag and tier.

The server owns each read operation's cache tier. Context revalidates always; catalog
and search reads use a short browser lifetime and a longer shared-cache lifetime;
document reads use a day. Every edge worker, global and steward, forwards `/api` and
`/openapi.json` reads stamped with `__edge_v=DEPLOY_VERSION` and leaves `/mcp`
unstamped, so the zone cache keeps reads per deploy generation. Each public host
(`regkit.se` and each public steward host) needs two things for that: its zone's
`/api/*` Cache Rule, without which Cloudflare caches none of these extensionless paths,
and a fresh `DEPLOY_VERSION` on every edge deploy (`container-build.yml`,
`steward-deploy.yml`), without which a redeploy keeps serving the previous generation's
entries for up to their 24-hour shared TTL. Origin cache headers do not establish that a
public edge served a response from cache.

## Production performance budgets

Search origin p95 must stay under 500 ms. Catalog reads target p95 under 200 ms and
project validation/order under 1 s. Measurements at the origin remain separate from edge
evidence: a cache hit does not stand in for a cold origin. Classification and value-set
initial responses are bounded by bucket or page limits, not by the total code count, and
cold and repeat rendered routes target CLS under 0.1. These are v1 targets, not
CI-enforced.

## Compiled artifact identity

Boot admits `reg_meta.db` against `reg_core::CATALOG_SCHEMA_VERSION` by exact equality.
`--catalog swecov` also admits `reg_meta_swecov.db`: its owner, holdings and catalog
schemas, and pinned catalog SHA-256 must match. Published catalog invariants belong to
`reg-build verify`. The paired holdings artifact supplies steward branding and delivery
metadata; no runtime steward repository is loaded.

Every JSON response's `meta` carries API version, project schema version, catalog version
and generation
(and the steward's identity in steward mode). Context's `period_span` bounds the
study-years slider: in steward mode the hull of the years held, otherwise of the
registers' periods, leaving out timeless periods (an ongoing register leaves the end
open); it is null when every period served is timeless.

## OpenAPI snapshot (the drift gate)

`crates/reg-meta/openapi.json` is committed and is the canonical server contract.
`cargo test -p reg-meta --test openapi_snapshot` asserts that it equals the server's
rendered document. `scripts/gate.sh regen` refreshes the snapshot.

## Deployment (global on Fly.io, a Cloudflare edge in front)

The container runs on Fly.io behind Cloudflare. The immutable SQLite artifact and server
binary are baked into a plain Docker image; `fly.toml` and the deploy job supply the
platform-specific configuration. This section is the toolkit's own deployment, the
global catalog. Steward deployments are their repositories' (Steward repositories,
below).

The global catalog lives at `regkit.se` (#2837): the SPA's regkit build on the base
catalog, its start page at `/` (The regkit.se build, below), and the hosted MCP at
`/mcp` (no install, no catalog download). One Fly app is the origin and one worker
the edge, as for a steward. The SPA there has no holdings: a researcher browses and
downloads a draft `project_data.json`, with no Generate order (frontend/DESIGN.md →
"Words").

- **The image runs the Rust server alone**: `reg-meta serve --db /opt/reg_meta` with the
  base catalog. There is no Python at runtime. The Dockerfile has three stages: the
  `regmeta-db` bake (Debian slim with `zstd`: take the catalog from the `catalog` build
  context, verify it against its SHA-256, unpack), a pinned Rust
  stage building `reg-meta`, and a Debian slim runtime with `curl` for the smoke gate.
  The image serves the API and `/mcp` only; the edge worker serves the SPA and the
  site.
- **Hosted MCP** (`crates/DESIGN.md`, "Agent and web interface"): `/mcp` on
  `regkit.se` (the global catalog) and on each public steward host
  (`data.swecov.se`). Every worker forwards `/mcp`; the active Fly config passes
  `REG_META_PUBLIC_HOST`, which rmcp's allowed hosts admit beside the loopback names.
  `/mcp` and the project POSTs share one rate limit per client address (a burst of
  200, then one a second; Cost protection, below). Behind Fly the peer is Fly's proxy,
  so the worker proves a request came through the edge with a shared secret (`EDGE_TOKEN`
  on the worker, `REG_META_EDGE_TOKEN` on the Fly app, sent as `x-edge-token`); only such
  a request is
  keyed on its `CF-Connecting-IP`. With the secret set, the origin refuses every other
  request (Origin lock, below), so a forged `CF-Connecting-IP` buys nothing. A worker
  without the secret refuses every forward with a `no-store` 503, rather than put every
  edge client in the proxy's one bucket. After each edge deploy, `container-build.yml`
  (and `steward-deploy.yml` for a steward) sends `initialize`, `tools/list` and one
  `search` to the public `/mcp`. Those smoke requests send
  `User-Agent: reg-meta-ci-smoke`, which usage statistics count as client `ci` and the
  reports leave out.
  - **Feedback** (`crates/DESIGN.md`, "Agent and web interface"): the origin serves
    the MCP tool `feedback` and the web form's `POST /api/feedback` only with
    `REG_META_FEEDBACK=1` (`serve --feedback`), and `/api/context` then answers
    `feedback: true`, which is what shows the SPA's "Report a problem". An accepted
    note leaves as the `x-reg-feedback` response header, an ASCII JSON object (other
    characters as `\u` escapes, so at most about 30 KiB for 2,000 characters and a
    page): the scrubbed text as `note`, and from the form the scrubbed `page` and the
    reader's `reply_to` as given. Its usage label is `{"op": "feedback"}`, never the
    text. The form is an `/api` POST, which the edge forwards only with
    `Sec-Fetch-Site: same-origin` (any other is a `no-store` 403) and the origin takes
    only as `Content-Type: application/json`, so another site's page cannot send a
    report in a reader's name. It shares the origin's per-address write limit and has
    its own of 5 reports an hour per address, so one sender cannot use up the form's
    50 a day (maintainer, 2026-12-17). Only the global `fly.toml` sets the variable;
    removing it and deploying is the off switch, for the form too.
  - **Feedback mail** (`edge/src/feedback.ts`, #2855): every worker strips
    `x-reg-feedback`. The global worker, with its `send_email` binding `FEEDBACK_MAIL`,
    sender `FEEDBACK_FROM` and the secret `FEEDBACK_TO` (a verified Email Routing
    destination on the zone, kept out of the repository), sends one plain-text email
    per note in `waitUntil`: the text, the page (a form's), the reply address (a
    form's, also as the mail's `Reply-To`), the answer's `meta.catalog_version`, the
    client family, the country and the UTC time; no IP address and no raw User-Agent.
    Nothing is stored and a failed send is lost (the sender was told "received"); the
    send error, with the addresses masked and never the note, goes to the worker log. A person
    reads the inbox; nothing automated does (AGENTS.md → "Issue tracker"). Steward workers
    have no binding and drop the header. The post-deploy MCP smoke never calls the tool,
    so CI sends no mail.
- **Usage recording** (#1323; the origin's label is "Usage statistics" below): each
  worker writes one Workers Analytics Engine data point (dataset `reg_meta_usage`,
  binding `USAGE`, kept 3 months) per forwarded `/api` and `/mcp` request, from the
  origin's `x-reg-usage` label, which `edge/src/usage.ts` strips before answering. The
  blobs are steward (`STEWARD` var), surface, kind, op, fqids, q, err, cache status,
  client family, country and status. The doubles are edge ms (to the origin's response
  headers), app ms, bytes (`-1` when unknown) and hits. The index is `steward:op`.
  - **Surface** is `mcp` for `/mcp`, `spa` for an `/api` request with
    `Sec-Fetch-Site: same-origin`, and `rest` otherwise.
  - **App ms** comes from `Server-Timing`, but only when the response came from the
    origin. On a HIT it would be the time of the request that filled the cache. Hits are
    `-1` when the request is not a search.
  - **Client family** comes from a fixed User-Agent substring table. The raw User-Agent,
    the IP address and any cookie are never written.
  - **An MCP `order`** adds one `pick` data point per bound variable.
  - **`POST /api/event`** is the SPA's pick beacon, one request
    per add, `{"fqids": [...]}` with at most 100 ids, answered 204 `no-store` at the
    edge and never forwarded. It is taken only same-origin (`Sec-Fetch-Site`) with a
    declared length of at most 24 KiB. It never reaches the origin's rate limit; the
    site's Cloudflare rate-limiting rule on `/api/` counts it with the reads, one
    request per add.
  - **Invocation logs are off** (`observability.logs.invocation_logs: false`). They
    record each request's URL, search text included, outside the scrub.
- **App**: `reg-webapp-global` serves `regkit.se` from a single always-on
  `shared-cpu-1x`/1GB machine in `arn` (Stockholm, where the users are). Always-on is
  deliberate: Fly's ephemeral-rootfs I/O is throttled (\~8 MiB/s), so a cold boot
  re-reads the SQLite database slowly — keep the OS page cache warm rather than scale to
  zero (\~$6/mo per app). Config: `reg_webapp/fly.toml`; `--ha=false` keeps the machine
  count at one.
- **Read-only SQLite on the ephemeral rootfs is the right model** — the DB is baked into
  the image and replaced with it. No volume, no LiteFS, nothing persists.
- **Deploys**: releases only; a main push deploys nothing. One workflow
  (`container-build.yml`) owns the origin and the edge worker, and `release.yml` calls it
  twice. `stage: image`, beside `publish`, builds the image from the run's catalog
  artifact, smoke-tests it and pushes it to `registry.fly.io`. `stage: deploy`, once the
  release is published, runs `flyctl deploy --image` with that image's digest and deploys
  the SPA and the edge worker. `gh workflow run container-build.yml --ref main -f
  tag=vX.Y.Z` deploys a published release the same way (break-glass). The server, the SPA
  and the worker are built from the tag's commit, and the image bakes that release's
  catalog, checked against its SHA-256; the bake has no defaults and refuses an unverified
  download. The Fly app uses `FLY_API_TOKEN`. `content.sha256` covers the binary and every
  baked DB in sorted order. Every deploy waits for green CI on the tag's commit
  (`wait-ci.yml`), and origin and edge deploy in one job under one lock, so two deploys
  never interleave. Two gates guard a bad image: the entrypoint smoke gate (it probes
  `context`, `search`, docs search and `/mcp` with `curl`, and the container exits
  non-zero before ever serving when artifact admission or a probe fails) and fly.toml's
  `/healthz` HTTP check (flyctl reports failure if it never passes). The gate's probes
  send the edge token, which the origin lock requires on loopback too. The docs probe
  searches `lisa` and requires a `doc` field in a hit.
- **Schema guard**: `container-build.yml`'s `resolve` job compares
  `CATALOG_SCHEMA_VERSION` (`crates/reg-core/src/lib.rs`) in the code it builds with the
  same constant at the release tag whose catalog it bakes. A deploy that differs, or
  finds it absent, fails with both values. On a pull request the bake is the newest
  release, so a PR that bumps the constant skips its image build with a warning. The
  `image` stage bakes the catalog its own run built and needs no check.
- **Build/registry economics**: the reg_meta DB bake lives in its own Dockerfile stage
  (`regmeta-db`) that copies only `reg_meta.db.zst` from the named build context
  `catalog` and checks it against the build arg `REG_META_DB_SHA256`, so a different
  catalog changes the digest and rebakes. `container-build.yml` fills that context from
  the release run's catalog artifact or, for a break-glass deploy, the published asset;
  `fly deploy` cannot pass it, so a manual Fly deploy uses a prebuilt image
  (`fly deploy --image`, `reg_webapp/fly.toml`). CI builds use no layer cache: the GHA buildx cache cost about 2 min per
  export, never hit the cargo layer (`COPY crates/` busts it on every change) and saved
  only the apt layers and the DB download (about 10 s from cache). PR builds do not
  `load` the image into the runner's docker (nothing runs it; all gates execute during
  the build). Every pushed tag is an immutable rollback handle (`vX.Y.Z-<run_id>`). A
  prune job after each deploy keeps the newest 10 tags and deletes older manifests via
  the registry v2 DELETE (supported by Fly — verified live 2026-06-11; buildx pushes OCI
  indexes, so age is read from the image config's `.created`, and a digest shared with
  any kept tag is never deleted).
- **Cloudflare zone**: `regkit.se` (its own zone), orange-cloud A/AAAA at the apex → the Fly
  app's shared IPv4 + dedicated IPv6, plus a `_fly-ownership` TXT record (proves
  ownership behind the proxy) and a grey-cloud `_acme-challenge` CNAME (DNS-01 cert
  issuance — the reliable path behind a proxy; never proxy a hostname pointing at
  `*.fly.dev`: Fly's edge has no cert for the custom SNI → 525). SSL mode Full (strict)
  covers only the hop to Fly. **Always Use HTTPS** (SSL/TLS → Edge Certificates) is
  on, set once the edge certificate is active: the site and the SPA are answered at the
  edge and never reach Fly's `force_https`, so without it a browser on `http://` would
  send its drafts in the clear. No dedicated IPv4 — the free shared IPv4 works behind the proxy. The Cloudflare token
  must see zone regkit.se; the edge job checks that before deploying. The zone carries
  the `/api/*` Cache Rule (the extensionless API paths need it) and the `/api/`
  rate-limiting rule, as a steward zone does, and Email Routing for the feedback mail.
  `wrangler deploy` adds the worker's routes but, with a zone-scoped token, can leave an
  old one in place: a retired host's route is removed by hand (Workers & Pages → the
  worker → Settings → Domains & Routes) before its DNS records and Fly certificate.
- **Edge worker** (`reg_webapp/edge/`): `wrangler.jsonc` deploys
  `reg-webapp-global-edge` on `regkit.se/*` with the SPA bundle built at the same
  commit with `VITE_SITE=regkit` (`frontend/dist`) as its assets. The worker runs
  first on the origin paths, `/assets/*` and the SPA's paths; `APP_SHELL=/` gives an
  SPA path the shell with a 200, `/` is the shell as an asset, and any other path gets
  the same page as `404.html` with a 404 (`not_found_handling: "404-page"`), which the
  SPA renders as not found. `/api` is stamped with the deploy's `DEPLOY_VERSION` as on
  a steward. After the deploy the edge job probes `/`, a deep `/catalog/` link, an
  unknown path for its 404, the bundle's `.wasm`, `/api/context` and hosted MCP.

After the smoke gate passes, the entrypoint reads the served DBs into the page cache in
the background (`nice cat`), so the site serves while the cache warms; the read ends
with the container. The global boot allows 60 seconds (`REG_META_READY_DEADLINE`). The
entrypoint caps glibc at two malloc arenas for the server, so the process stays near 100
MB instead of climbing with each burst of requests (#2335).

### Rollback

The image prune job's `KEEP=10` window retains only the newest ten tags: note the
running image tag before a risky deploy so the rollback image is not pruned. Steward
deployments, their rollback and their secrets are documented in each steward repository
(swecov-steward `docs/deploy.md`).

## The regkit.se build (`VITE_SITE=regkit`)

regkit.se is the SPA itself (#2837): its home page is the toolkit's start page, so the
site and the catalog browser are one app with one header, one search and one design
language. The static pages that stood beside the SPA under `/` are gone. One build
flag, `VITE_SITE=regkit` (`frontend/vite.config.ts`, read in `src/lib/site.ts`),
makes the regkit build; a steward build leaves it unset and shares everything else.

The flag does four things, all on regkit.se only:

- **The start page** (`src/lib/Landing.tsx`) at `/`: the toolkit's name and lead, the
  catalog's data holders, "How it works" (the catalog, the researcher's computer and
  the data server, drawn as three panes with arrows)
  and the Install pane. The holders are read
  from the catalog, so the page lists what the build serves. Install has two parts.
  "Agent plugin" is a set of tabs, one per agent: the plugin commands for Claude Code
  and Codex in their terminal form (`claude plugin …`; the marketplace is added with
  `--sparse`, so it fetches the plugin's folders and not the repository), and the MCP
  server URL for any other agent (the catalog only, no skills). "Tools" gives the
  Homebrew command, the plugin's installer for Linux without Homebrew, and where Windows
  users go; the plugin README's "Local tools" holds the rest. The gate's default rules,
  in the popover on "export gate" in the third pane, follow the stock policy
  (`reg_export_gate/schemas/aggregates-min10.policy.json`). The page says nothing about
  data stewards. It is short and links to GitHub for detail, so the copy has little to
  drift. The plain-language rule applies (no invented concepts).
- **The wordmark** (`src/lib/Wordmark.tsx`) as the top bar's brand, and the footer
  (`src/lib/SiteFooter.tsx`) with the work-in-progress notice and the maintainer line.
  "Report a problem" is in one place per page (maintainer rulings 2026-12-17): the row
  at the page's foot on the catalog pages and /project, and the footer's button on a
  page without that row (the start page).
- **The head** (`regkitSite()` in `vite.config.ts`): the page title and description,
  the Open Graph and Twitter card tags (absolute `regkit.se` URLs), and a `<noscript>`
  lead. A steward build's `index.html` carries the icons but no card tags, so its links
  do not show regkit's card.
- **`404.html`**, a copy of `index.html`, which the global edge serves for an unknown
  path with a 404 status (Deployment, above); the SPA then renders its not-found page.

### Logo

The logo is the "regkit" wordmark in Schibsted Grotesk Bold, outlined to paths, with
its r drawn as the mitered r: an ink stem and a pine arm split by a 45° seam
(maintainer pick, 2026-12-17). It is inline SVG in `Wordmark.tsx` (ink
`currentColor`, arm `--accent`). The mitered r alone, on a 24 grid, is
`frontend/public/favicon.svg`, with its own dark colours under
`prefers-color-scheme`. A steward site replaces the favicon with its own logo and
drops the touch icon once its context loads; before that it shows the toolkit's mark
(frontend/DESIGN.md, top bar). `frontend/scripts/icons.sh` renders the PNG brand
images in `public/` with headless Chromium, from the r and from the wordmark
component: `apple-touch-icon.png` (180x180) and `og.png` (1200x630, the link card).
The PNGs are committed; rerun the script when a logo changes.

## Steward repositories (reusable workflows)

A steward repository builds, publishes and deploys itself (maintainer 2026-11-04, SWECOV
repository move R1, R8, R14). It pins one toolkit release and calls three reusable
workflows from the toolkit at that tag, passing the same tag as `reg_meta_tag`. None of
them builds Rust for the steward: they download the release's `reg-build`, `reg-meta`,
base catalog and SPA bundle, each checked against its digest. Each workflow's header
lists its inputs and an example call.

- `steward-build.yml`: `reg-build holdings` on the caller's clean checkout (the pin is
  that checkout: `origin`, `HEAD` and `--config`), which also runs the pair verifier and
  its content check, then `reg-build diff --holdings` against a previous holdings asset
  (a release in the caller repository or a URL). When the previous asset is a release
  (digest-checked) compiled from what this build would compile, it rebases that asset
  onto the new base instead (`reg-build holdings --rebase`, crates/DESIGN.md "Holdings
  rebase"); any refusal builds. With no previous asset, the diff is
  skipped and the summary says so. A second job runs the release's pair conformance with
  the released `reg-meta`. The diff goes to the job summary. The pair leaves as a
  workflow artifact.
- `steward-deploy.yml`: bakes `reg_webapp/steward.Dockerfile` (the runtime stage of the
  toolkit image, with the binary and both DBs from the build context, so the image needs
  no token), deploys it to the steward's Fly app, deploys the toolkit's edge worker with
  the caller's wrangler config and the release's SPA, then probes the edge (`.wasm`,
  cache, `/api/context`, hosted MCP). It deploys a holdings release by tag, so rollback
  is a redeploy of an older tag. `access: cloudflare-access` serves a host behind
  Cloudflare Access: the probes send a service token, and the cache probe is skipped.
  `access: password` serves a host behind one shared password (Site password, below):
  each deploy uploads the caller's `SITE_PASSWORD` secret to the worker, the probes
  send it, a probe without it must get 401 on every kind of path, and one signs in
  through the sign-in page.
  `dry_run` builds and runs the image and stops there.
- `steward-bump.yml`: when a newer `v*` release exists (every release bumps every
  steward), re-locks the curation (on `next-toolkit` merged with the caller's ref, only
  when the steward's check passed that branch's tip for the candidate artifact this
  release carries, followed back through releases that carried their predecessor's
  catalog to the steward's pin; the branch is then deleted after the merge, with a lease on that tip)
  against its base, refreshes the config's `[pins]` digests (`reg-build pin`, which adds
  and drops no pin), moves `toolkit.toml` and every mention of the old tag in the
  caller's workflows (the `uses:` refs and `reg_meta_tag` inputs), opens a PR with a
  token the caller supplies (`GITHUB_TOKEN` cannot change workflow files), merges it on
  its green pin check and, on the default branch or a `rehearse/*` branch, dispatches
  the caller's release workflow. It merges only if the base has not moved since it
  branched; a base push in the seconds before the merge is not caught, and then the release
  run's `resolve` pin check fails closed before anything publishes. It waits for a
  release's `SHA256SUMS`. A bump branch for a release the pin has not reached is a bump
  that did not finish: the run fails and links the open PR, or says there is none. The
  toolkit's `release.yml` dispatches each steward's bump
  after a release (`stewards` job, the repositories in the variable `STEWARD_REPOS`); the
  steward's daily schedule is the backstop.
- `steward-check.yml`: called at `@main` by the steward's `check.yml`, which the
  toolkit's `candidate.yml` dispatches with its run id and candidate artifact id
  (crates/DESIGN.md, "Catalog candidates"). It downloads exactly that artifact and
  checks its digest, `SHA256SUMS` and `identity` against the run, re-locks
  `next-toolkit` merged with the default branch (else the default branch) against the
  candidate's catalog, builds the holdings and runs pair conformance with the
  candidate's binaries, and pushes, publishes and deploys nothing. Their output stays in
  files on the runner; the log shows only fixed results and counts. A pass with
  `next-toolkit` uploads the marker artifact `toolkit-check-<artifact id>-<tip>`, which
  the bump reads. The steward's `resolve.yml` exempts exactly this one reference from
  the pin check. Its secret `TOOLKIT_ARTIFACTS_TOKEN` (Actions read on the toolkit
  repository) reads the candidate's artifact.

Steward repositories are private, so their CI spends a metered Actions quota; the
toolkit's own CI does not. A steward therefore builds where it releases, not on every PR
(maintainer 2026-11-06). PR CI checks only that the pins agree. The merge gate is an
independent review that builds, verifies and diffs the holdings locally against the
newest release with the pinned `reg-build`; each steward's `AGENTS.md` has the commands
for a standalone check against a pinned release. From a toolkit checkout the check is
`scripts/holdings-check.sh`. Agents run it on the build VM
(`.local/regkit-buildvm/buildvm.sh run … build holdings <steward>`, the build-db skill),
which passes the previous holdings in because the VM has no GitHub access. Outside the
agent box it also runs locally.
A release is a `workflow_dispatch` of the steward's release workflow, which builds, runs
conformance, publishes and deploys. The repository variable `STEWARD_RELEASE=auto`
restores a release on every push to `main`, for when the PR pace allows it; unset, a
push releases nothing. A bump PR is the exception to the review (maintainer
2026-12-17): it merges on its green pin check and dispatches the release, and that
release build is its holdings gate. A red build publishes and deploys nothing; the site
keeps the previous release and `main` keeps the new pin until a fix merges.

The inputs of these workflows are a contract with every steward repository. A change to
them breaks a steward only at its next bump, as a failed re-lock or in its release
build; the release notes name it.

A steward's Fly app sets `REG_META_EDGE_TOKEN` and its Fly config checks `/healthz`, as
the global one does: with the token set, a check on any other path gets 403 and fails
the deploy (Origin lock, below). Where a site sits behind Cloudflare Access, the lock is
what keeps its `*.fly.dev` origin from answering around Access.

A steward image boots as the global one does, through the same entrypoint, with three
differences:

- **Pair admission** checks the holdings pin against the base catalog's SHA-256. The
  image computes that digest when it is built and the entrypoint passes it in as
  `REG_META_CATALOG_SHA256`. Hashing the 1.33 GB catalog at boot instead took about 80 s
  on Fly's rootfs (\~17 MB/s), and the steward site was down that long on every deploy
  or restart. A wrong digest refuses admission like a wrong file. Without the variable
  (local runs, CI, the conformance suite) the server hashes the file at boot.
- **Boot allowance**: paired boot allows 300 seconds (`REG_META_READY_DEADLINE` and the
  steward Fly check's `grace_period`); the gate's first search reads cold pages and
  reuses that deadline. The check's five-second request timeout applies after binding;
  it is not the startup allowance. The smoke gate also requires a non-null
  `steward_config` object in context.
- **The SPA worker**: the steward's wrangler config adds the assets binding, serving
  `frontend/dist/` with `single-page-application` fallback. Its `run_worker_first` paths
  and `ORIGIN_PATHS` (plus `MCP_PATH`) in `edge/src/index.ts` must stay in lockstep:
  `/api`, `/api/*`, `/openapi.json`, `/mcp` reach the origin, including browser
  navigations. `/assets/*` also runs the worker first: an HTML fallback becomes a
  `no-store` 404. Existing hashed assets receive the immutable one-year policy from
  `frontend/public/_headers`, copied to `dist/`. The SPA HTML keeps Workers' default
  revalidation policy. The worker stamps its API/OpenAPI forwards with
  `__edge_v=DEPLOY_VERSION` as the global one does (`/mcp` is never stamped);
  `steward-deploy.yml` supplies a fresh version per deploy, so earlier `/api/*` zone-cache entries, with
  their 24-hour shared TTL, become unreachable. The server ignores the parameter for
  operation validation and ETags. The steward's zone needs an `/api/*` Cache Rule: these
  extensionless paths need explicit cache eligibility, using the origin cache headers
  and bypassing responses without them. Cloudflare can weaken ETags during compression;
  GET revalidation permits weak comparison.

## Why CI uses a fixture DB, not a real asset

Conformance builds synthetic catalogs from readable source contracts with `reg-build`
and runs the Rust server against them. HTTP requests and expected status/body
projections live in the owning JSON corpora. Admission, catalog, project and cache cases
assert their public boundaries. Real-artifact checks run separately; synthetic success
is not a real-corpus or deployment claim.

## Project operations (the Rust server)

Clients POST a project document to `/api/project/validate` or `/api/project/order`, the
two operations of the `order` MCP tool. The body is parsed strictly: one UTF-8 JSON
object, no byte-order mark or duplicate keys, within the JSON depth limit. Malformed
bodies are refused before the operation runs. Unknown project fields are reported by
structural validation.

Validation returns `200` with `{ok, issues}`, including for an invalid project. Order
returns a logical order or a located `422`: `project_invalid` for structural errors,
`order_blocked` for blocking findings. A blocked order returns every finding, never a
partial order. The logical order check and semantic findings live in `reg-catalog`;
`crates/DESIGN.md` documents their rules. Physical files and the manifest come from the
steward's holdings (`ops/order/materialize.rs`).

## Origin lock (`crates/reg-meta/src/limit.rs`)

Cloudflare guards only the hostnames it fronts. The Fly origin also answers on
`<app>.fly.dev` and its public IPs, where neither the edge's rate limits nor Cloudflare
Access apply. So when `REG_META_EDGE_TOKEN` is set, `serve` refuses every request whose
`x-edge-token` header does not carry it with `edge_token_required` (403, the error
document), on every route and on unknown paths, before the rate limit. The comparison is
of SHA-256 digests without an early exit. Unset, nothing is refused (local runs, CI, the
conformance suite).

- **No separate switch.** A set token that is not enforced is the gap itself: the worker
  already sends the token on every forward, and a deployment that sets it on the origin
  is behind an edge. Every deployment (global, SWECOV, IFAU) sets it.
- **`GET /healthz` is exempt**: 200 with an empty body, once the server is listening
  (that is, after artifact admission). Fly's HTTP check calls the origin directly, and a
  header in a Fly config would commit the secret. It serves nothing, so the exemption
  publishes nothing.
- **Loopback is not exempt.** The entrypoint gate sends the token from its environment
  instead. One rule with one exemption is easier to reason about than a peer-address
  rule, and Fly's proxy is never loopback anyway.
- **Rotation** sets both sides (`wrangler secret put EDGE_TOKEN` and
  `flyctl secrets set REG_META_EDGE_TOKEN=…`) to one new value. Between the two, the
  edge gets 403; set the worker right after the Fly secret (which restarts the machine).
- **Not auth.** It proves a request came through the worker, nothing about the person.
  Who may use a private steward site is decided at the edge: Cloudflare Access, or the
  site password (below).

## Site password (`edge/src/index.ts`, `edge/src/site_password.ts`)

A steward with more users than Cloudflare Access's free plan seats (50 per account,
shared by every Access site; SWECOV has about 130 participants, maintainer 2026-12-08)
puts its site behind one shared password instead (`access: password` in
`steward-deploy.yml`). The deploy sets the worker's `ACCESS` to `password`, so the mode
follows the input, and refuses a wrangler config without `"run_worker_first": true`:
every path, the SPA shell and its assets included, runs the worker, which then requires
the password before anything else.

- **Two credentials.** `Authorization: Bearer <password>` for MCP clients, scripts and
  `reg-mock`, or the session cookie the sign-in page sets for a browser. There is no
  Basic auth: the browser's own prompt would cover the page.
- **The sign-in page.** A navigation without either (`Sec-Fetch-Mode: navigate`, or an
  `Accept` naming `text/html`) gets a `no-store` 401 HTML page with one password field
  (and the host as a hidden, read-only user name, so a password manager saves the pair),
  and no `WWW-Authenticate`. Any other request gets a bare 401 with
  `WWW-Authenticate: Bearer`, which `reg-mock` reads as sign-in evidence. The page
  renders on its own, with the SPA's tokens inline; the SPA's fonts sit behind the
  password, so its type falls back to the system face.
- **Signing in.** The form POSTs to `/__login`, a path the worker keeps for itself. It
  must be same-origin (`Sec-Fetch-Site`, or `Origin` where a client sends no
  `Sec-Fetch-Site`), so another site cannot sign a visitor in. A right password sets
  `__Host-site_session` (`Secure; HttpOnly; SameSite=Lax; Path=/`, 30 days) and answers
  303 to `next`, a path on the same site (one leading `/`, never `//` or `/\`, else `/`):
  no open redirect. A wrong one answers the page again, 401, with the error; a GET of
  `/__login` (a reload of that page) goes on to `next`.
- **The session.** The cookie is the expiry and an HMAC-SHA256 of it keyed by the
  password, checked in constant time and then against the clock. Rotating the password
  ends every session; nothing else can end one early (there is no sign-out).
- **Fail closed.** With `ACCESS` at `password` and no `SITE_PASSWORD` secret, every
  request gets a `no-store` 503, never the open site.
- **It stays at the edge.** The worker deletes `Authorization` and its own cookie (only
  that one) before it forwards, so the origin and the zone cache never see either, and
  the `/api/*` cache works as on a public site. What goes back to the browser says
  `private` where the origin or the assets said `public`, so a shared cache in between
  (a proxy) cannot replay it to someone without the password.
- **Constant time, no rate limit.** The password is SHA-256 hashed on both sides and
  compared with `timingSafeEqual`. Nothing limits guesses at `/__login` or with a Bearer
  header, so the password is a long generated one, not a word, of printable ASCII
  without spaces (what a Bearer header and `reg-mock` carry).
- **One secret, in the steward repository.** `SITE_PASSWORD` is an Actions secret there;
  `steward-deploy.yml` uploads it with each deploy (`wrangler deploy --secrets-file`), so
  rotation is a new secret value and a redeploy. It names no person and cannot be
  revoked for one: anyone who should lose access needs a new password for everyone.
- **Deploy probes.** Without the password, `/`, `/index.html`, the `.wasm`,
  `/api/context` and `/mcp` answer 401, and a navigation to `/` gets the sign-in page
  without `WWW-Authenticate`; a POST of the password to `/__login` sets the cookie, and
  `/` with it answers 200. Before the deploy, the config must parse with
  `assets.run_worker_first` set to `true` (whole-line `//` comments only).

## Cost protection (`crates/reg-meta/src/limit.rs`)

Every project POST and `/mcp` sit behind the same two origin-side guards; GET reads are
not limited. In front of them, each zone's Cloudflare rate-limiting rule covers `/api/`,
so a fast burst of HTTP POSTs is refused at the edge before the origin's bucket is empty
(on regkit.se after about 100 requests, 2026-12-21). `/mcp` has only the origin's bucket.

- **Rate limit** — one in-memory token bucket per client address, shared by `/mcp` and
  the POSTs: 200 tokens, refilled one a second, then `rate_limited` (429,
  `Retry-After: 1`). The 200 lets a first `reg-mock fetch` of a mid-size project (about
  120 calls) through unslowed. `serve --write-limit N` changes it, for verification runs
  (the conformance suite and release admission) that replay many projects from one
  address; a deployment keeps the default. The client is the edge's `CF-Connecting-IP`
  when the edge token (`REG_META_EDGE_TOKEN`) is set (the origin lock has admitted only
  requests that carry it), otherwise the peer, and an IPv6 address counts as its /64.
  **Address-only** by design: a session token would bucket per browser (helpful behind
  NAT) but adds a fingerprinting surface for anonymous public data. Buckets are per
  process (lost on restart, not shared across replicas), which suffices as the origin
  backstop behind the edge. A deployment without the edge token keys every client on
  Fly's proxy, so all of them share one bucket.
- **Body cap** — `payload_too_large` (413) over 1 MiB, counted as the body streams in
  (axum's `DefaultBodyLimit`), never trusting `Content-Length`. 1 MiB is far above any
  plausible `project_data.json`.

## Usage statistics (#1323)

Aggregate counts only, for the maintainer. Nothing links one request to another: no IP
address, no user id, no cookie, no hash of either. The edge worker records each request
in Workers Analytics Engine (3-month retention, fixed by Cloudflare); the server keeps
nothing and logs nothing. Counting at the edge also counts cache hits, which never reach
the server.

The server labels what a request asked for (`crates/reg-meta/src/usage.rs`), so the
worker needs no copy of the route table and parses no bodies. Every operation's
response, over HTTP and over `/mcp`, carries `x-reg-usage`, a compact JSON object with
only the fields the request has:

- `op`: the operation name; for an `/mcp` request that runs none, its JSON-RPC method
  (`initialize`, `tools/list`), or `other` for a method outside the MCP methods the
  server knows, since the client chooses that text.
- `fqids`: the ref parameters, and for an MCP `order` each bound variable (at most 100):
  an agent's pick. The SPA calls `order` after every edit (Loaded projects), so its
  `order` names none; the SPA reports a pick with its own beacon instead.
- `q`, `n`: a search's text and the hits on the answered page. `n: 0` is a search that
  found nothing.
- `err`: a refusal's code, including an MCP tool call or a POST body refused before the
  operation ran (`op` is then the tool or operation name). A refusal from the write
  limits (rate limit, body cap) comes before any operation is known and carries no
  label; the edge records its status.

Search text and ids pass a scrub first: a word holding an `@` and any run of six or more
digits (`-` or `+` allowed between them, any Unicode digit) become `<redacted>`. That
covers person and organisation numbers, dates, phone numbers written without spaces and
email addresses, and also removes a six-digit code someone searched for (accepted,
maintainer 2026-11-04). Digits split by spaces pass: joining them would also join years
listed in a search. The text is kept at most 200 characters and never shown to users.
The header is ASCII (other characters as JSON `\u` escapes) and at most 4 KiB. Ids are
dropped first, then the text is cut. The cached copy of a response keeps its label, so a
cache hit is labelled too. A 304 revalidation answered before the route runs carries no
label. The edge counts it as a revalidation without attributing it, which also stops one
browser's repeat views from counting as fresh opens.

Every response also carries `Server-Timing: app;dur=<ms>`, the server's own time. The
edge records it beside its own time to the origin, which lets real traffic be checked
against the origin budgets (Production performance budgets).

## Input-validation gates (security boundary)

Hostile input on the catalog and docs reads (a malformed ref, a traversal-shaped path, a
bad period, table or query) is refused by the Rust server with a located error; the
grammars and refusals are pinned in `conformance/cases/api`. A project body is parsed
strictly before validation or order checking. Unknown query parameters are refused as
`invalid_parameter`.
