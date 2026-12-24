# Architecture

Cross-cutting design for the Register Research Toolkit — the topology, dependency graph,
and repo-wide invariants that no single package owns. Package-local rationale lives in
each `<package>/DESIGN.md`; remaining (not-yet-built) work lives in GitHub issues.

## Domain

Swedish register research uses administrative microdata produced by Statistics Sweden
(SCB) and other agencies (Socialstyrelsen, Försäkringskassan, …). Each agency publishes
**registers** — population-scale administrative datasets named LISA (labour market), RTB
(population), PAR (patient registry), FRIDA (firms), etc. A register holds **variables**
(columns), each with a stable identifier, definition, data type, and — for categorical
variables — an enumerated **value set** (`Kön ∈ {1=Man, 2=Kvinna}`). Value sets are
versioned (SUN2000 vs SUN2020) and registers themselves drift edition to edition.

A project requests a **variable list** (register × variable × period) plus a population
definition, and — after ethical approval and SCB processing — receives data inside MONA.
Person identifiers are pseudonymized as project-specific `LopNr` running numbers, shared
across registers so records link.

### The MONA constraint

Data delivery is not a download. SCB hosts the data inside **MONA** (Microdata Online
Access), a remote-desktop environment. Three consequences shape the whole toolkit:

- **PII may not leave MONA.** Only aggregate, disclosure-controlled outputs are
  exported. This is the contractual basis for data access, not a nice-to-have.
- **No internet on MONA.** Code that runs there is self-contained: dependencies are
  pre-installed or uploaded with the code. Projects are written in R.
- **LLM agents are not allowed inside MONA.** Researchers develop analysis code with
  coding agents *outside* MONA. Local mock data generated from a `project_data.json` is
  written by `reg-mock`, driven by the plugin's `mock-data` skill.

### Data stewards

Some research organizations re-license registry data from their own warehouses instead
of each project going through SCB directly. Each steward has its own repository, which
builds its holdings against a pinned toolkit release, publishes them and deploys its
own site through the toolkit's reusable workflows. SWECOV's site, data.swecov.se, serves
`reg_meta_swecov.db` beside the base (`--catalog swecov`). The global server, at
regkit.se (the SPA with the toolkit's start page, and MCP, #2837), has no holdings: its `order` returns the logical order of a
project, and nothing receives it.

## What the toolkit is

A Rust server and MCP tools that let researchers browse a catalog, validate a
per-project variable list, and export it as a logical data order. A steward deployment
adds its holdings (`--catalog <steward>`), from which an order's physical manifest is
built. HTTP and MCP are equal surfaces over the same `reg-catalog` operations. The SPA
(`reg_webapp/frontend/`) is a client of the HTTP API.

The unifying research-intent artifact is **`project_data.json`** — authored by
researchers or agents and checked against the catalog by the order check. Its schema and
structural validator are `reg-core`'s
([`crates/reg-core/DESIGN.md`](crates/reg-core/DESIGN.md)). It deliberately does not
encode physical filenames or SQL tables: the order check turns a project and the catalog
into the logical order (per source, the table, period and spelling), which names no
files.

Coverage is browse/search the catalog → choose variables and periods → automatic
validation → the logical order. Population definition (a predicate over base registers,
executed only inside MONA) is deliberately out of scope.

## Package layout

Monorepo: the Rust builder and runtime crates, server deployment and the MONA-side R
packages. CLI binaries are `reg-meta` (the runtime) and `reg-build` (the catalog
builder).

```text
regkit/
  crates/
    reg-base/       # hashes, identifier shape and ISO days, shared with the export gate
    reg-core/       # project_data.json contract + structural validator, grammars
    reg-catalog/    # catalog reader and its operations
    reg-meta/       # binary: `serve` (HTTP API + /mcp)
    reg-mock/       # local mock data: rules and spec contracts (binary: reg-mock)
    reg-run/        # the runner for private research servers (binary: reg-run)
    reg-core-wasm/  # reg-core for the SPA (WebAssembly)
    reg-frame/      # the catalog builder: source frame records
    reg-readers/    #   one reader per input format
    reg-resolve/    #   per-register resolution
    reg-build/      #   link, emit and the CLI (binary: reg-build)
    xtask/          # repo and release tooling (`cargo xtask`), the repo-policy lints
  curation/         # the builder's inputs pin, reader config, curation and id ledgers
  reg_mona_runner/  # MONA extract runner: order file -> extracts inside MONA (R)
  reg_export_gate/  # export gate: MONA check of outputs before export (R), schemas
  conformance/      # contract corpus, run against the Rust server
  plugins/          # the regkit agent plugin (hosted MCP, five skills)
  reg_webapp/
    edge/           # global hosted MCP edge worker
```

Dependency graph (acyclic):

```text
reg-meta       → reg-catalog → reg-core
reg-mock       → reg-core
reg-run        → reg-core (reg-export-gate as a child process, never linked)
reg-export-gate → reg-base
reg-core       → reg-base
reg-core-wasm  → reg-core
reg-build      → reg-resolve, reg-readers → reg-frame, reg-core
reg-frame      → reg-core
reg_webapp     → reg-meta (server container and hosted MCP edge)
reg_mona_runner → the order manifest (a file, offline inside MONA; no code dependency)
reg_export_gate → its schemas and policies (files, offline inside MONA; no code dependency)
```

Nothing is published to PyPI. The runtime releases on `v*` tags: the `reg-meta`
crate version, the catalog asset and the binaries with a consumer (`crates/DESIGN.md`,
"Distribution"). The webapp ships as a container image built from the newest
`v*` release's assets.

### Why this split

- **Runtime vs builder** — `reg-catalog` reads; `reg-build` writes. They share the
  artifact contract and `reg-core`. The built SQLite catalog (`reg_meta.db`, documents
  included) is distributed as one `reg_meta.db.zst` **GitHub release artifact** on
  `v*` tags, fetched with `curl`, SHA-256 verification and `zstd`. See
  [`crates/DESIGN.md`](crates/DESIGN.md) for the runtime and
  [`crates/reg-core/DESIGN.md`](crates/reg-core/DESIGN.md) for the project contract.
- **Compile, don't resolve.** The artifact is immutable and rebuilt on every release, so
  anything that is a pure function of it is computed once by `reg-build` instead of on
  every query. Resolution belongs to `reg-resolve` and the link stage; the reader keeps
  only request-dependent rules.
- **One implementation per contract.** Each contract that crosses a language or package
  boundary (grammars, folds, the project validator, result types) has one home, reached
  directly from the Rust builder and runtime, and through `reg-core-wasm` from the SPA.
  The table is in [`crates/DESIGN.md`](crates/DESIGN.md), "One implementation per
  contract".
- **Builder and runtime are Rust.** The server and MCP tools share one validator, one
  grammar and one set of result types.
- **One operation set for clients.** Exposed over HTTP and MCP (hosted at
  regkit.se and data.swecov.se); there is no query CLI, no local MCP and no
  human-oriented output. The interface rules are in
  [`crates/DESIGN.md`](crates/DESIGN.md), "Agent and web interface".

### Accepted source revisions and catalog generations

`reg-build` reads raw inputs through `reg-readers`, resolves each register with
`reg-resolve`, links registers and emits the SQLite catalog, including search and
documents. There is no prepared stage. `curation/inputs.toml` pins the input repository
and commit; its manifest pins input hashes and release assets. Reader config and id
ledgers live under `curation/`, beside the curation statements. The builder design is in
[`crates/DESIGN.md`](crates/DESIGN.md).

The runtime and `reg_webapp` consume only the published SQLite generation. They never
read the input repository or combine its current state with an older artifact. A failed
build leaves the published artifact unchanged. Publication verifies the artifact and its
checksum before deployment.

Documents and catalog metadata share the artifact, but indexing a document does not make
it a source of variable availability or executable transformations. Holdings are a
separate layer, compiled against a released catalog. None of these inputs change the
MONA constraint: PII stays inside MONA and only aggregate, disclosure-controlled results
leave it.

### Catalog artifact identity

A publishable `reg_meta.db` is one file: the catalog and its documents. The reader
admits it exactly: `meta.schema_version` equals `reg_core::CATALOG_SCHEMA_VERSION`,
every required `meta` key is present and `generation_id` is 64 lowercase hex digits;
anything else is `schema_incompatible` and fails before serving
([`crates/DESIGN.md`](crates/DESIGN.md) → "Artifact admission"). There is no read scope,
no second database and no `REG_WEBAPP_STEWARD`.

Generation identity hashes canonical semantic inputs and the schema version, not output
bytes, timestamps or host paths; builder revision, accepted public pins and the curation
digest participate. Publish the final file SHA-256 separately. Search cursors and the
logical order use `generation_id`, and HTTP read identities include it. The reader opens
the file read-only. Failures leave prior artifacts and accepted inputs unchanged.

## Export gate

The export gate is the toolkit's disclosure checker and transfer. Every result computed
on microdata passes it before it reaches an agent, by one of two paths: MONA's manual
export, or a release from the runner ("Runner"). Its design (components, trust boundaries,
schemas and policy, the check, the receipt, MONA mode and the shared case corpus) is in
[`reg_export_gate/DESIGN.md`](reg_export_gate/DESIGN.md). The MONA check
(`reg_export_gate/export_gate.R`) and the `reg-export-gate` Rust binary
([`crates/reg-export-gate/DESIGN.md`](crates/reg-export-gate/DESIGN.md)) are built; the
binary is the reference the R check imitates, and ships with each `v*` release.

## Runner

`reg-run` ([`crates/reg-run/DESIGN.md`](crates/reg-run/DESIGN.md)) runs a project's
pipeline on a private research server that is not MONA: a queue, the export gate as a
fixed step after the job, a human review, and an agent API through which agents push
code, start runs, read status codes and receive approved packages. Its release is the
second path by which results reach an agent; the bytes released are the bytes a human
reviewed. Unlike `reg-meta serve` it is stateful: it owns repositories, runs, caches,
cell keys and approvals on the server. MONA is unchanged: no agent runs there.

## Repo-wide invariants

These are hygiene that keeps options open, enforced in CI where noted. Package-local
mechanisms are documented in the owning DESIGN.md and only summarized here.

- **Build / runtime cleanly separated.** `reg-build` is the catalog writer;
  `reg-catalog` and `reg-meta` read the artifact.
- **Latest tooling.** Newest stable versions of languages, crates, packages and SDKs,
  and modern methods; no compatibility work for older toolchains. No release binary
  targets native Windows: Windows users have hosted MCP, and WSL for the local tools.
- **Stateless server.** `reg-meta serve` keeps no process-local caches that change
  behavior across requests, and opens the catalog DB read-only. The runner is stateful
  by design ("Runner"); this rule does not cover it.
- **OpenAPI is the canonical contract.** `crates/reg-meta/openapi.json` is committed and
  regenerated by `scripts/gate.sh regen`. CI guards drift with a **snapshot test**
  (`cargo test -p reg-meta --test openapi_snapshot`) that asserts the committed file
  equals the server's rendered document. (There is no `make` target — drift is a failing
  test, not a Makefile step.) The plugin project schema is cut from the committed file
  by `cargo test -p xtask --test project_schema_snapshot`, blessed by `regen` the same
  way.
- **Performance budget (v1 targets, not yet CI-enforced).** Starting points: the catalog
  reads the Rust server answers (`/api/catalog/*` and the facets
  `/api/{segments,values,graph}/*`) p95 ≤ 200 ms (cache miss); `/api/project/validate`
  and `/api/project/order` p95 ≤ 1 s; representative broad `/api/search` cache-miss p95
  ≤ 500 ms. Search correctness and latency are origin properties: edge hits do not
  substitute for cold-origin evidence. Classification/value-set initial responses must
  be bounded by bucket/page limits rather than total code cardinality, and cold/repeat
  rendered routes target CLS < 0.1. There is no load-test harness and no CI perf gate.
- **Project schema version.** Schema breakage is signalled by `project_data.json`'s
  `schema_version`, versioned apart from the API (`meta.api_version`); every response's
  `meta.project_schema_version` names the one the server admits. Schema 5.1.0 added
  optional boolean `follow_successor` on variable bindings; absent or false keeps the bound variable's own history. Schema 5.2.0 adds
  top-level `extract_format` (`dta`, `parquet`, `csv`), optional until 8.0.0. Schema 6.0.0 makes the binding `type` an optional override in catalog type
  names and drops the subtype and format fields. Schema 6.1.0 adds optional top-level
  `linkage.database`, the steward database an order draws from. Schema 6.2.0 adds
  manual items: a source or binding entered by hand (`manual` in place of `table` or
  `variable`) for data the catalog does not document. Schema 6.3.0 adds optional
  `releases` on a catalog source, naming the releases that serve days two of the
  table's releases share. Schema 7.0.0 adds the required top-level `catalog`
  (`global` or a steward id); a server refuses a project naming another catalog with
  `catalog_mismatch`. Schema 8.0.0 makes `extract_format` required: no reader supplies
  a format for a project that states none. `reg-core` accepts
  exactly its `SCHEMA_VERSION` and refuses any other with an
  `unsupported_schema_version` issue rather than migrating it
  ([`crates/reg-core/DESIGN.md`](crates/reg-core/DESIGN.md)). Pre-v1 there are no
  migration scripts, deprecation wrappers or compatibility shims: breaking changes are
  clean breaks and testers re-author affected projects (`AGENTS.md` → "Maturity and
  compatibility").

## API style

The webapp API is **REST**, not GraphQL or tRPC: edge-cacheability is the primary cost
lever (the Rust server's catalog reads, `/api/catalog/*` and its facets, carry
`Cache-Control` and ETags so Cloudflare absorbs repeat traffic), and a stable resource
grammar is the thing a future port must reproduce. See
[`reg_webapp/DESIGN.md`](reg_webapp/DESIGN.md).

## Testing strategy

The binding rules are in `AGENTS.md` → "Testing policy" (whether to write a test) and
the [test-audit](.agents/skills/test-audit/SKILL.md) skill (how to write one). This
section names the boundaries tests assert at, the oracle each one uses, and the three
cost tiers tests run in.

### Boundaries and oracles

This is the complete list of boundaries a test may assert at.

  | Boundary                                 | Oracle (data, not code)                                                                                              |
  | ---------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
  | Raw inputs + curation → catalog artifact | synthetic source fixtures → `reg-build verify` + repeated build bytes                                                |
  | Artifact → HTTP and MCP                  | `openapi.json` snapshot + request → response goldens run against the Rust server over the fixture DB                 |
  | `project_data.json` → validation result  | `crates/reg-core/tests/project/corpus/` run by the Rust consumers                                                    |
  | Project + artifact → logical order       | the order cases in `conformance/cases/order/`: project + fixture → expected logical order or `order_blocked`         |
  | Catalog MCP → saved mock answers         | `crates/reg-mock/tests/fixtures/fetch_catalog.json`: a stub catalog's calls and documents → the saved answer files   |
  | Project + answers + rules + lookup → mock spec or refusals | `crates/reg-mock/tests/fixtures/codes_from/`: project, answers, rules and lookup CSVs → expected spec codes or located refusals |
  | Gated package + rules → draft rules      | `crates/reg-mock/tests/fixtures/calibrate/`: made-up package, project, answers, rules → draft and note codes         |
  | Mock spec → mock files                   | `crates/reg-mock/tests/fixtures/*.spec.json` → repeated `generate` bytes                                             |
  | Candidate output → export gate result    | `reg_export_gate/tests/cases/`: schema, policy, candidate, baseline → pass, receipt, review, or refusal and findings   |
  | Rows + record keys → true counts and cell keys (`cell_key.R`) | sums worked out by hand from a small key file, met by both the R and the DuckDB form                       |
  | Curation TOML → load or located failure  | committed TOML must load; malformed cases name the locator                                                           |
  | FQID / period grammars, interval algebra | input → expected cases and round-trip snapshots in `crates/reg-core/tests/`                                          |
  | Real artifact ↔ accepted inputs          | conformance artifact checks and explicit accepted-input table/cell census, spec and authored mappings                |
  | Repository tooling (`xtask`, `scripts`)  | the tool's own contract: the trust gate's output or refusal, a lint's verdict                                        |
  | SPA over the servers → rendered page     | fixture names in `reg_webapp/dev/journeys.sh`: text, roles, URL and the saved `project_data.json`                    |
  | Runner: project + job → statuses, release | a `runner.toml` plus a fake job → expected status sequence; agent API request → response goldens and its OpenAPI snapshot (`crates/reg-run/DESIGN.md`; `tests/runner/`, `openapi.json`) |

The runner row has one decisive behavior at the agent socket: before approval it serves
no package; after approval it serves exactly the reviewed bytes, checked against the
gate's own receipt for the run.

### Tiers

1. **Package suite (budgeted, every change).** Contract tests over synthetic fixtures
   built from readable source, golden corpora: `cargo test --workspace` and
   `bun run test`. Run narrowed by package while iterating. Each package stays inside
   its budget below.
2. **Push / CI.** Each job's `timeout-minutes` is its CI budget below. The `rust` job's
   15-minute timeout covers `crates/` and the gate's `rust` step (`scripts/gate.sh`: the
   workspace build, the whole conformance suite against the Rust server, then the
   release checks on the synthetic catalog artifact), with room for a cold rust-cache
   and its save. Each binary is built once, in `rust`. The `lint` job runs
   `gate.sh lint` (shellcheck); the repo-policy lints and the plugin schema drift check
   are `crates/xtask` tests in `cargo test --workspace`. The OpenAPI snapshot is a
   `crates/reg-meta` test. The `reg-webapp-frontend` job runs install, WASM generation,
   type checks, lint, unit tests, build and codegen drift;
   `reg-webapp-flows` runs the production-build smoke and the user journeys
   (`reg_webapp/dev/journeys.sh`, agent-browser) against source-built synthetic
   fixtures, at desktop width except one narrow journey at 375 px; the four-width review
   is the design-review skill's. Each frontend job has a 6-minute timeout. The `r` job
   (path-filtered to R code, the template, the pinned gate files, `reg_export_gate/tests`,
   `reg-mock`'s `describe` and `crates/reg-export-gate`) installs pinned R and `rv`,
   restores the `rv` library/cache keyed on OS, R version and `scripts/r/rv.lock`, and
   runs `gate.sh r` (`reg_export_gate` and `reg_mona_runner` testthat suites, `reg-mock`'s
   `describe` end-to-end test, and R/Rust gate parity over `reg_export_gate/tests/cases`),
   with a 10-minute timeout. A job that exceeds its budget fails.
3. **Artifact (maintainer or release gate).** Run
   `REG_ARTIFACT_DIR=/path/to/catalog cargo test -p reg-conformance --test release`
   (plus `REG_CATALOG=<steward>` for a pair) against a release-built `reg-meta`
   (`REG_META_BIN`; see `conformance/README.md`). The reader admits the selected
   artifact before execution; incompatible or non-publishable artifacts fail, never
   silently skip. The checks cover what neither the fixture corpus nor
   `reg-build verify` and `diff` reach: search paging to its depth bound, sampled
   logical orders and validation against an artifact census (repeated orders
   byte-identical, MCP and HTTP orders the same document) and, on the pair, that every
   id the browse root, search and segments show is held. CI runs them against the
   published catalog asset in `integration.yml`, and each steward repository's
   `steward-build.yml` against its pair; there is no separate docs asset. Published
   schema drift is a release-drift failure. Pinned historical baseline acceptance,
   exhaustive representative resolution, performance and rendered checks remain separate
   maintainer work.

Budgets are what a lean suite for the package needs, derived from its boundaries, not
from the suite's current size. Local is wall time with `cargo test` (or `bun run test`,
or the conformance lines of `gate.sh rust`, or `gate.sh r` with a warm `rv` library) on a
10-core developer Mac; CI is the job's `timeout-minutes` in `ci.yml` on `ubuntu-latest`,
including setup. A suite over budget is a finding for the `test-audit` skill, not a
reason to raise the number.

  | Suite                                | Local | CI job | Rationale                                                                                                                     |
  | ------------------------------------ | ----- | ------ | ----------------------------------------------------------------------------------------------------------------------------- |
  | `crates/` (`cargo test --workspace`) | 10 s  | 15 min | The Rust builder's and runtime's tests and the `crates/xtask` repo-policy lints; G0 always runs them.                         |
  | conformance (`scripts/gate.sh rust`) | 30 s  | 15 min | Session-built artifacts, then data-driven HTTP, MCP, order and validate cases against the Rust server; shares the `rust` job. |
  | frontend (`bun run test`)            | 15 s  | 6 min  | Pure-TS shell and utility contracts in jsdom. The CI job also installs, builds WASM, type-checks, lints and builds.           |
  | flows (`scripts/gate.sh flows`)      | —     | 6 min  | Production-build smoke and seven agent-browser user journeys; the job also builds the Rust server, WASM and the fixtures.     |
  | runner (`reg-run`)                   | 20 s  | 15 min | Real local git, sockets, a subprocess job and the real gate; its own step, sharing the `rust` job. |
  | R (`scripts/gate.sh r`)              | 120 s | 10 min | `reg_export_gate` and `reg_mona_runner` testthat suites, `reg-mock`'s `describe` e2e test, and R/Rust gate parity over `reg_export_gate/tests/cases`; packages locked with `rv`. |

The `rust` job budget is 15 minutes: a cold cache after a lock change rebuilds every crate plus aws-lc-sys, the C TLS backend ureq 3.6 brought in, in about 13 minutes, and the cache saves only when the job finishes.

One verification gate cuts across the tiers. It is named G0 so it is not confused with
the tiers. G1 and G2 (the byte-for-byte differential harness against the previous
release) are retired: they could not compare across the rebuild's schema break, and each
release is checked by `reg-build diff` against the previous one.

  | Gate | What runs                                                                                                            | Budget                           | When         |
  | ---- | -------------------------------------------------------------------------------------------------------------------- | -------------------------------- | ------------ |
  | G0   | `scripts/gate.sh g0` (lint and `cargo test --workspace`) and `scripts/gate.sh rust` (conformance on the Rust server) | under 60 s, plus 30 s for `rust` | every change |

`crates/` takes 10 s of G0's 60 s, so any change touching the runtime fits it;
conformance runs in `rust`, with its own 30 s row. A slow gate is a defect to fix, not a
reason to skip it.

### Reader and builder tracks

The reader (`reg-catalog`, `reg-meta`) and the builder (`reg-build`) ship on different
cadences. These rules keep them coupled only through released artifacts.

1. **Reader work develops against the pinned release.** G0 and the `rust` step run on
   synthetic fixtures. Reader work needs no real-seed build. Deploys are releases only:
   a main push deploys nothing (`reg_webapp/DESIGN.md`, "Deployment").
2. **Derived tables and schema.** A derived-table change ships only with the next
   release, because deploys bake released databases without deriving. Core-DDL changes
   the reader needs are batched into the next builder content release. The reader admits
   only `reg_core::CATALOG_SCHEMA_VERSION` exactly, and the deploy guard fails closed
   when the code's constant differs from that of the release whose catalog it bakes.
3. **Releases follow builder batches**, including schema and derived-index changes.

### Conformance suite

Every tier runs the `conformance/` corpus at the repository root, always against the
Rust server, through `crates/reg-conformance`. Thin loaders run its readable cases
against it: HTTP and MCP responses, logical orders, server startup and project
validation. Cases assert domain outputs or located errors, not object internals or query
implementation. Product adapters are not added solely for testing. Fixture-bound cases
always use their named source-built synthetic artifacts. The release checks
(`--test release`) default to the `base` fixture's artifact and use exactly
`REG_ARTIFACT_DIR` under tier 3. They derive expectations from artifact content or
artifact/HTTP agreement, never real-identifier goldens.

Repeated search and successful order comparisons use raw bytes; no fields are removed,
and key/list order remains observable. HTTP/MCP agreement compares JSON documents. The
existing `crates/reg-core/tests/project/corpus/` serves its Rust consumers.

Oversized integration test files are gated by a repo lint
(`crates/xtask/tests/test_size.rs`) with no exemptions or file allowlists. The Rust
reader runs against these oracles.

Coverage is measured as boundaries with a corpus, not as line percentage; a boundary
without a corpus is the gap.
