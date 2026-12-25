# Design: the Rust runtime

Design rationale and constraints for the catalog runtime: `reg-core` (grammars, folds,
interval algebra, the project contract), `reg-catalog` (the reader and its operation
set) and `reg-meta` (the server, `serve`), plus the design of the builder,
`reg-build` ("The catalog builder"), which builds the artifact these crates read. The
project contract has its own note, [reg-core/DESIGN.md](reg-core/DESIGN.md). Holdings
are a separate layer compiled after the artifact ("Holdings"). Cross-package topology is
in [../ARCHITECTURE.md](../ARCHITECTURE.md).

The operation names, parameters, result shapes and routes are
`conformance/api/operations.toml`; error codes with their classes and HTTP statuses are
`conformance/api/errors.toml`. This file does not repeat them; it says why the model is
shaped the way it is.

## Why a compiled catalog and a Rust runtime

Measured on the Python reader it replaced (0.41.0 catalog, warm cache): every CLI call
paid about 250 ms of Python start-up, and search took 650–860 ms, 70–93% of it inside
SQLite, over about 1,600 `execute` calls and 139k calls into a Python fold UDF. One
listing took 72 s in a single badly planned statement. Two conclusions shape the
runtime:

- **Query cost is a query-design problem, not a language one.** A Rust reader runs the
  same SQLite engine. The fix is to move every pure function of the artifact into the
  build ("The catalog builder"), which also keeps the reader small.
- **Start-up does not matter**, because the runtime runs as long-lived processes
  (`serve`, `mcp`). The case for Rust is one implementation of each shared contract
  across build and server, typed contracts, and memory use.

The HTTP server is Rust rather than a Python server calling Rust through bindings. With
bindings every result type would exist twice, as a Rust struct and as a Pydantic model
for OpenAPI, which is the drift this design removes. Most of the old backend was catalog
logic (node assembly, search ranking, semantic validation) that belongs in the operation
set, where agents get it too. The deploy image is one static binary plus the baked DB
(the 1 GB Fly VM is kept for the page cache).

## One implementation per contract

Each contract that crosses a language or package boundary has one implementation, except
the isolated MONA manifest boundary validator named below. New code that needs one of
these calls its home; it does not add a second copy held in step by a parity test.

  | Contract                                | Single home                                                                                                                 | Reached from                                                                                                    |
  | --------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- |
  | Artifact schema (DDL)                   | `reg-build/src/schema.sql` (Rust builder)                                                                                   | `reg-catalog` reads it; admission by the schema version                                                         |
  | Catalog schema version                  | `reg_core::CATALOG_SCHEMA_VERSION`                                                                                          | `reg-build` stamps it; `reg-catalog` admits on equality; the deploy guard compares it with the newest release's |
  | Artifact validation                     | `reg-build verify`                                                                                                          | The single authority; the release tier and the release skill run it                                             |
  | Resolver semantics                      | `reg-resolve` (Rust)                                                                                                        | Compiled into the artifact                                                                                      |
  | FQID and period grammar                 | `reg-core`                                                                                                                  | `reg-build`; reader                                                                                             |
  | Interval algebra over periods           | `reg-core`                                                                                                                  | `reg-build`; reader                                                                                             |
  | Text folds                              | `reg-core`                                                                                                                  | `reg-build`; reader                                                                                             |
  | Canonical JSON + SHA-256 (build hashes) | `reg-frame::canonical_line` and value-set hashing (`src/lib.rs`); `reg-build`'s `main` module (input and generation hashes) | Build only                                                                                                      |
  | Project schema + structural validator   | `reg-core` (`project::check`)                                                                                               | Server and MCP; JSON Schema export                                                                              |
  | Result types                            | Rust structs (serde + utoipa)                                                                                               | OpenAPI and MCP tool schemas derive from it                                                                     |

**Named exception: the MONA manifest boundary.** `reg-core` owns the manifest types and
exported schema; the self-contained R runner independently validates the closed manifest
and its SQL/writer safety constraints. The uploaded self-contained runner ships no Rust
library or binary. Keep this small explicit exception rather than adding an R
JSON-Schema dependency or pretending that JSON shape validation replaces SQL/type
checks. Neither R nor the webapp resolves logical orders independently. E's runner PR
changes the R validator and manifest corpus together.

The builder crates link `reg-core` directly. A `reg-core` change, an interval or grammar
fix included, is therefore a builder change: `reg-build diff` against the previous
release shows any artifact change it causes.

**Text folds.** Specified rather than inherited from a library:

- `fold_identity`: Unicode lowercase with the Final_Sigma context rule, no normalization
  (`str::to_lowercase`; Python's `str.lower()` agrees). It is the column identity rule.
- `normalized_search_query`: split on whitespace, join with single spaces, then full
  case folding (`ß` to `ss`). Evidence comparison uses it.
- Whitespace follows Python, not Rust's std: `White_Space` plus U+001C..U+001F.

`reg-build` fills folded columns with `reg-core`'s folds, the code the reader applies to
the query string. All of `reg-core` uses one Unicode version
(`tests/unicode_version.rs`). The oracle is `conformance/cases/folds/`.

**Canonical JSON** has no floats. A float in a hashed payload is a build error.

**Messages are structured.** Errors and blocked-order findings carry a code and fields;
prose is rendered from templates. Goldens assert codes and fields, so no language's
`repr` quoting appears in a contract.

## Crates and run modes

```text
reg-build: readers → frame → resolve → emit         uses reg-core
                 │
                 ▼
reg_meta.db (documents inside), immutable
                 │
reg-catalog: one operation set
                 │
reg-meta serve: HTTP API + /mcp (hosted)
```

- `reg-core`: no IO. FQID and period grammar, folds, interval algebra, project-data
  types and the structural validator, error codes. Compiles natively and to WebAssembly
  (`reg-core-wasm`, for the SPA).
- `reg-base`: the leaf helpers the export gate shares with the rest (SHA-256 and hex, the
  identifier shape, ISO days), which `reg-core` re-exports. Apart from `reg-core` so that
  a change there needs no new gate version.
- `reg-catalog`: the reader. Opens and admits an artifact and defines the operation set:
  one function per operation, typed parameters and results with JSON Schemas. Search
  (one ranking), the logical order and project semantic validation live here.
- `reg-meta`: the server binary, `serve` only. It is the HTTP API (axum + utoipa;
  early `ETag` revalidation, body-size limit and rate limit as tower layers) plus the
  remote MCP endpoint over streamable HTTP. There is no query CLI and no stdio MCP.
  It bounds concurrent operations in two lanes (`lanes.rs`): `show` of a provider or a
  classification, and `rows` of a provider, whose answers grow with the catalog, run one
  at a time, and every other operation shares a few places, so a quick read does not
  queue behind a large one.
- `reg-export-gate`: the export gate, the disclosure control on aggregates leaving the
  data side. It reads no catalog, and of the workspace it depends only on `reg-base`. Its
  design is
  [reg-export-gate/DESIGN.md](reg-export-gate/DESIGN.md).
- `reg-mock`: local mock data, the `reg-mock` binary on the researcher's machine. It
  calls the catalog's MCP, never a catalog file: `order` on the project file, and
  `fetch`, whose saved answers the mock is compiled from offline. Its design is
  [reg-mock/DESIGN.md](reg-mock/DESIGN.md).
- `reg-run`: the runner for private research servers other than MONA,
  with a queue, the export gate as a child process, human review and an agent API, and
  `reg-run local`, its mock run. Its design is [reg-run/DESIGN.md](reg-run/DESIGN.md).
- `xtask`: repository tooling, not shipped. `cargo xtask gh-issue` is the
  trust gate for issue reads (maintainer or the agent account only); its tests hold the
  repo-policy lints.
  `scripts/release-build.sh` (step 8a) and `candidate.yml` run `release-base-reuse`.
  The holdings asset's content gate is part of the pair verifier
  (`reg-build/src/holdings/scope.rs`), not here: a steward repository verifies its pair
  with the released `reg-build` alone.

Each crate's `Cargo.toml` is its dependency list. Adding a runtime crate is a design
decision, not an implementation detail. `toml` is a runtime dependency only of
`reg-readers`, which reads curation for the builder; the runtime keeps it a dev
dependency.

**Distribution.** The server image is one static binary plus the baked `reg_meta.db`,
verified in the Dockerfile against its SHA-256 and unpacked with `zstd`; release.yml
builds it from its own catalog artifact beside publication, a break-glass deploy from
the published asset. Each `v*` release ships only assets with a consumer, each
verified against GitHub's per-asset SHA-256 digest:

- `reg_meta.db.zst`, the one DB asset (documents included; no separate docs asset);
- `reg-meta` for Linux x86_64, the server a steward deploy runs;
- `reg-build` for Linux x86_64 (steward CI builds, verifies and bumps its holdings
  with it) and macOS arm64 (local holdings checks);
- the export gate's `reg-export-gate` for macOS arm64 and Linux x86_64 and arm64, every
  platform the runner ships for, named by the gate crate's own version
  (`reg-export-gate-<version>-<target>`), for the data servers and `reg-run local`;
- `reg-mock` for macOS arm64, Linux x86_64 and Linux arm64, local mock data on the
  researcher's machine (on Windows, under WSL);
- `reg-run` for macOS arm64 (the laptop: `connect`, `packages`) and Linux x86_64 and arm64
  (the data server; the agent box: `wait`, `submit`, `local`), the runner for private
  research servers;
- the SPA bundle `reg-webapp-spa-<version>.tar.zst` (the built
  `reg_webapp/frontend/dist`), which a steward deploy serves;
- the release conformance tests built as one Linux x86_64 test binary
  (`reg-conformance-release-x86_64-unknown-linux-gnu`), which a steward build runs on
  its pair instead of compiling the crate;
- `SHA256SUMS` over the binaries and the bundle, uploaded last, so its presence marks a
  complete release. Each binary carries a build provenance attestation.

The plugin's `scripts/install.sh` installs `reg-mock`, `reg-run` and `reg-export-gate` on
a researcher's machine and checks them against the latest release. It ships with the
plugin and is not a release asset.

The formula `regkit` in the shared Homebrew tap `adamaltmejd/homebrew-tap` installs
`reg-mock`, `reg-run` and `reg-export-gate` from the newest release (`brew install
adamaltmejd/tap/regkit`; macOS arm64, Linux arm64 and x86_64); each release rewrites
`Formula/regkit.rb` from its `SHA256SUMS` (`scripts/homebrew-formula.sh`), and no other
file of the tap.

A steward repository downloads `reg-build`, `reg-meta`, the conformance test binary and
the SPA bundle at its pinned tag. The MONA runner `extract.R` is one self-contained file,
read from the source tree at the same tag (`reg_mona_runner/README.md`), not a release asset. Another target is
added when a consumer needs it. Linux builds link the runner's glibc, so they need an
Ubuntu 24.04-era distribution or newer. A steward's holdings
(`reg_meta_<steward>.db.zst`, pinning the base's `catalog_sha256`) are released by its
own repository against the toolkit release it pins. There is no PyPI package, no
`fetch` run mode and no local stdio MCP: agents use hosted MCP. The `regkit`
plugin declares one hosted MCP server whose URL is a user setting: the global catalog by
default, a hosted steward catalog (`https://data.swecov.se/mcp`) instead.

**Catalog candidates.** The catalog is built after the merge that changes it, not at
release. A main push whose builder inputs changed since the newest release and since
the nearest candidate on its history (`cargo xtask release-base-reuse --since`, the
same closure 8a diffs) runs `candidate.yml`: `scripts/release-build.sh` at main's own
`0.0.0-dev` (`catalog-build.yml`, which release.yml's catalog job also runs), with
the id compare, diff and release conformance against the newest release. A rerun of an
older run never cancels a newer one, and a push never cancels a running build: its build
queues behind it, one pending at most, the newest push replacing an older pending one.
Its artifact `catalog-candidate` (kept 30 days) holds
the catalog, the Linux `reg-build` and `reg-meta`, the conformance test binary and an
`identity` file (commit, catalog sha256, generation) under `SHA256SUMS`. A candidate's
catalog is compressed at `zstd -3`, not a release's `-19`: the file is never published,
since a release restamps and recompresses it. Each steward
then checks exactly that artifact, by its id, before any release can carry it: the
candidate dispatches the steward's `check.yml` (the toolkit's reusable
`steward-check.yml`, called at `@main`), which re-locks the steward's `next-toolkit`
branch merged with `main` (else `main`) against the candidate's catalog, builds its
holdings and runs pair conformance, keeps their output on the runner and publishes
nothing. The results come back to the public repository only as the commit status
`steward-checks`, whose target is the candidate's run and whose text names the
artifact id, catalog sha256 and generation. A main push skips only a commit whose
candidate already passed; a failed one is rebuilt, so a toolkit fix can replace it. A
release carries the candidate nearest on its commit's history
(`scripts/find-candidate.sh`, `scripts/fetch-candidate.sh`; `release-base-reuse
--candidate`, then `reg-build restamp` to the release version) when no builder input
changed since it and its status is green for that very artifact, and refuses a catalog
that is neither carried from the previous release nor from such a candidate, unless
dispatched with `steward_override`. A same-repository PR labelled `check-stewards`
runs the same pipeline on its head, as advice (status `steward-checks/pr`): only
main's candidates count for a release. A steward change the next toolkit needs goes on
the steward's `next-toolkit` branch, which the check tests. The bump to the release
that carries the checked candidate artifact (named in its notes; a release that carried
that catalog forward counts too, back to the steward's pin; an overridden check does
not) lands it with the new pin, in one PR, and any other release's bump leaves it. Every release bumps every steward.

**Holdings rebase.** A steward release whose holdings would compile to the same content
reuses its previous release's holdings instead of rebuilding them (maintainer
2026-12-18). `reg-build holdings --rebase HOLDINGS --base FILE` (with the build's
`--steward`, `--steward-repo`, `--config` and `--out`) writes the holdings with only
`catalog_sha256` rewritten to the new base's, so the exact pair admission (`reg-catalog`
at boot; `reg-build verify --steward-repo` at the recorded commit) accepts the pair
unchanged.
It refuses unless everything the holdings were compiled from is unchanged:

- the base: its `generation_id` (a restamp keeps it), and its normalized digest, which
  the compile records as `catalog_normalized_sha256`. Generation hashes the build's
  inputs, not the rows, so only the second proves the new base is the compiled one up
  to its version stamp. A restamp rewrites only `meta`'s page (`VACUUM INTO` lays out
  every other page alike), so the digest is SHA-256 over the file's pages with that
  page replaced by `meta`'s rows, sorted and length-framed, `catalog_version` fixed.
  One read-only pass (`emit::catalog_digests`) gives it and the exact pin. It is
  defined only where `meta` is that page: the file is exactly its pages, none free, and
  `meta` is one index-leaf page whose rows cannot overflow. Otherwise the compile
  records none and a rebase refuses;
- the compiler: this `reg-build`'s `compiler_digest` (a hash of everything it compiles
  from, without the version stamp);
- the steward: the checkout, admitted as a build admits it (every pin names a present
  input with its digest), has the recorded repository, config path and input manifest;
  the recorded commit is an ancestor of `HEAD`, and `git diff` finds no change between
  the two in the config or any consumed path (contents, names, deletions, modes), none
  of them reached through a symlink (git compares a link, not what it reaches). A
  steward build refuses a reader that reads outside its input's declared path (a docs
  `sources = "../x"`), so those paths are all the build reads.

A directory pin hashes a single file's bytes without its name; the `git diff` covers a
rename there, and the digest stays as it is, since changing it would move every pin.
The rebase then runs the pair verifier on its output, reading
the steward sources at `HEAD`. The recorded `steward_commit` and `generation_id` stay:
the holdings name the commit they were compiled from, and their content did not move.
A rebase there and back gives back the input bytes. `steward-build.yml` rebases the
previous release (digest-checked) when it can and builds on any refusal; pair
conformance runs on the result either way. Admitting a pair by generation alone, or
deploying reused holdings beside their old catalog bytes, were the rejected
alternatives. For a rebase to apply, a restamp must move no steward lock: a lineage
premise on a base id records its kind and the catalog generation, not the file digest
(below).


## The catalog builder

The builder is `reg-build`, with the crates `reg-frame`, `reg-readers` and
`reg-resolve`. This section holds its design decisions.

**Three stages, each seeing only its inputs.**

1. **Read.** A reader turns one pinned input into a *source frame*. The frame has one
   record shape for every provider: registers, tables, stated deliveries (releases),
   documented columns (occurrences, each with a period), value sets and source-side
   links. Every fact keeps a locator back to its input. Readers are the only code that
   names a provider or a file format. Their config (header aliases, type tables, the
   delivery-name grammar) is data under `curation/readers/`. Value-set normalization
   drops parents absent from the same set; classification readers report the count.
2. **Resolve.** One register's frame plus that register's curation becomes a resolved
   register: variables, segments, coverage, findings and provenance. Resolve is a pure
   function per register, run in parallel and cached by content hash. It never sees
   another register's frame.
3. **Link and emit.** Cross-register links are checked once over all resolved registers.
   The emitter writes one SQLite file, documents included, and decides nothing.

**Text cleaning.** Provider texts are cleaned before storage. A private inputs file,
named by `text_cleaning` in `curation/inputs.toml`, lists whole texts and what to store
instead, and every command that reads the inputs applies it to the frames before anything
else sees them. It runs at the read, not as curation, because a curation correction stores
the original too. An entry is a whole definition, operational definition or value label, or
the whole label of an occurrence that names no column (such a label never becomes a
variable's), matched exactly, with no patterns. The text form of `reg-build diff` prints
none of these, nor a description `description-default` took from them ("Release diff"). A
value set whose labels change takes the address of its new content, so curation locks over
it move. An entry that matches nothing fails the build, so the list never goes stale
silently, and no refusal quotes it. The list's digest is part of the generation id. A
steward's supplemental manifest takes none: the holdings pins would not cover it.

**Change findings (F1).** Resolve reports what changed in a variable's documentation as
`notice` findings, one per (variable, sub-kind, table or none, first day of the new
form), on that day, except for the grouped integer/decimal drift below. Neighbours are
compared: an `ambiguous` segment is skipped and a gap is not a change.

- `F1:type-change`: the stated type family differs between consecutive segments of one
  table. Width and length differences never create findings or reviews. One closed map
  in `reg-frame` assigns the exact frame dtype names to families; an unmapped dtype is
  refused at its source locator. Occurrences retain their normalized dtype and length.
  The neutral frame vocabulary is `int`/`integer` (integer), `decimal` (a separate
  family), `char`/`text` (text), `date`/`datetime` (temporal), `boolean`, `geometry`,
  `uuid`, `binary`, `unspecified` and `identifier`. Reader config normalizes source and
  format literals before they enter the frame. `unspecified` is recognized unknown
  evidence, not a family or a fallback for unmapped names. The catalog publishes one
  name per dtype: `integer`, `decimal`, `text`, `date`, `datetime`, `boolean`,
  `geometry`, `uuid`, `binary`, `identifier`, and NULL for `unspecified`; aliases stay
  in reader config and curation only, and `reg-build verify` refuses an alias in the
  catalog (maintainer 2026-11-04, #2071). An unknown side never creates a type-change
  finding. Integer/decimal, text/integer, text/decimal and transitions between those
  families and temporal remain changes. Integer/decimal transitions produce one notice
  per (variable, table), dated at the first such transition; its message counts those
  transitions and names their first and last day. Other family changes retain one notice
  per transition. A curated `set type` that removes the drift leaves no type-change
  notice; switchers without strict evidence remain uncurated.
- `F1:domain-change`: the value set differs (NULL included), unless either side is
  uncoded. Skip an edition-only transition only when both sides bind versions of one
  classification family, the versions differ, each observed code set is a subset of its
  bound version's code set, and every observed code addition or removal is an edition
  addition or removal: `(old_set Δ new_set) ⊆ (V_old Δ V_new)`. These checks compare
  codes, not labels or hierarchy. An unstated observed set cannot establish the subset
  premise. Same-version transitions, local recodes, and code changes the edition does
  not explain still fire. The message counts codes added, removed and relabelled. This
  subset-and-edition rule amends D-9's former exact-set predicate.
- `F1:label-drift`, `F1:definition-change`, `F1:unit-change`: consecutive text runs
  differ. The definition message names the field, never the text. A run compares what it
  states, the one text or its row texts, so a move from one text to several is
  `changed`, not `removed`.
- `F1:population-change`: the primary releases carrying the variable, in period order,
  state different population names. Undated releases and releases without populations
  are skipped.

V2 (value-set carry across a segment that states none) is a v4 rule not built: on the
first full build 7 coded segments of 166k sat between two neighbours with one value set,
spelling and type. A D `set` states those.

**Review proposals (F3, V1, K1).** Proposals are review findings whose messages carry ranked
candidate statements as TOML in the existing curation grammar. They go to the build's
findings output with the other findings and never change identity, relations or
classification bindings. Accepting one requires reviewed curation and a premise lock.

- F3 compares successive, non-overlapping variables with different source keys,
  including different spellings. Label, type and value-set agreement rank candidates;
  spelling agreement is evidence, never a prerequisite. Within a register it proposes
  `set variable` when the predecessor has a ledger id; otherwise, and across registers
  of one provider, it proposes `link continues` from successor to predecessor. Existing
  continuations are excluded. Candidates meet at adjacent documentation boundaries; at
  most three are reported per successor, ranked deterministically by agreement.
  Proposals require representable whole-occurrence selectors; a cross-register
  predecessor also needs a ledger id so the link can address it.
- V1 compares unbound coded occurrences with inventory versions by value-set agreement
  (codes and labels), ranking exact matches before partial agreement. It proposes
  `set classification` for whole occurrences. Source code-system text and historic label
  rules remain evidence only; neither creates a binding. Inventory book periods do not
  imply occurrence applicability.
- K1 reviews row-key coverage per data table (`reg-build/src/proposals/row_keys.rs`).
  `K1:row-key`: identifier columns and no row key; when exactly one identifier is a unit
  id by an exact-name list (`personnr`, `lopnr`, `orgnr`, `person-orgnr`, `cfar-nummer`,
  …) it proposes `set row_key = true` on `<table>: var:<id>`. `identifier` is evidence for
  the proposal only. `K1:row-key-gap`: a row key, but periods where the table has
  identifiers and no identifier key (a unit id the curation has not keyed for that era; a
  keyed period column does not cover it).
  `K1:row-key-partial`: a segment of a key variable that is not a key, which the
  variable-wide statement rules out; it should stay empty.

**Row keys.** A table's row keys are the smallest set of delivered columns that makes a
row unique within one delivered file (maintainer 2026-11-14): the unit's id (a person,
firm, workplace, school, property, vehicle; both ids in a table about pairs; the case id
of an event table), plus the period column (År, Månad, Kvartal, Termin) where one file
holds several periods per unit (a quarterly stock in a span file, a monthly table in a
yearly file, an FK payment file), plus the event's date (the full date, not its year)
where one unit can have several events in the table (moves, admissions, prescriptions).
An event that happens at most once per unit (a death) is keyed by the unit alone. Where
even these columns repeat (two prescriptions on one day), the key stops at what the
delivered columns identify; no column is invented to complete it. A period column that
repeats the file's own period is not a key, and a birth date column is never one. It is a
property of a table and variable, set only by curation, once per pair:
`set row_key = true` on `<table>: var:<id>`, an address that selects that ledger variable's
occurrences in that table under every spelling and source key, including ones a later pin
adds (the statement's premise then changes and the relock shows it). No other subject
accepts `row_key`, so a key cannot be stated per spelling and lose the years another
spelling covers. A key that changes by era is each era's variable keyed. Source readers
never state it; a segment holds it from its covering occurrences. It is not a role: a key
column keeps its code or measure role. `identifier` never makes one (maintainer
2026-11-14): names, addresses, other persons' ids and property or family ids in a person
table are identifiers but not keys. A table with no unit id has no key. A steward's keys
stay its declared `[[table.key]]` (below). Reference orders carry a table's row keys on
every order (`row_keys`), `show` lists them and `schema` lines flag them.

**Identifier flags.** A source's `identifier` flag is carried as stated, and curation
adds the flag to every variable that names a unit (maintainer ruling 2026-11-27, #2677).
The maintainer ruling of 2026-12-22 narrows that:

- A unit code (hospital, laboratory, workplace, school) that a data holder receives as
  an ordinary code, not as a pseudonymised serial, stays unflagged: curation adds no
  flag.
- An id of a person, or of one person's case, record, decision, card or contact, stays
  flagged, also when it is delivered in clear.
- The provider's own flag on a unit code stays.

A flag on a column that holds no id at all (a survey answer, an admission round, a
period) is an error, whether the provider or a reader rule states it: curation sets
`identifier = false` and cites what shows it. The exception is the child's two birth
dates in `sos/mfr`, which stay flagged although they are not ids.

**Sensitive flags.** `sensitive` marks personal data under GDPR articles 9 and 10
(maintainer ruling, 2026-12-22). An id of a person, firm, case or record is not sensitive
for being an id, and neither is a name, address or telephone number; these keep
`identifier`. Clearing the mark never leaves an id with neither flag: a correction adds
`identifier` where it is missing. The one exception is `scb/ksju/radnummer`, a row number
that restarts at 1 for each company and identifies nothing alone. A variable whose value
itself says something sensitive keeps the mark, id or not: that a `fohm/sminet` `rikskod`
exists says which kind of disease it is. Being in a health register does not by itself
make a variable sensitive. Where a source states the flag otherwise, a
`set sensitive = false` statement quotes it and cites this rule.

`set sensitive = true` statements mark by hand the values that state a diagnosis, cause of
death, drug, procedure, injury, sickness absence or disability or work-injury benefit,
their counts, procedure and treatment dates, autopsies, the basis of a diagnosis and clinical
assessments included. So are compulsory psychiatric and LVM care, LSS category and support,
height, weight, tobacco, pregnancy and birth outcomes, survey answers about health and about
health, dental or social care received or forgone, a medical certificate's measures, benefits
for a sick child or a pregnancy, and a status or reason variable with a code of its own for
sickness, disability or care. Ordinary parental benefit stays unmarked, as does a benefit or
sum whose value tells no illness or disability, a classification with a side code for sickness
(SEI, ESeG, housing form) and a code that joins sickness with old-age pension.
Socialstyrelsen's and SCB's health answers are marked where the source
states no mark or "not sensitive": a source's flag answers its own question. A product or
code table describes no person and is not marked; a variable it shares with a person-level
table is marked on that table's occurrences only. The list is not complete, so an unmarked
variable can still be sensitive.

**Time.**

- Periods are half-open day intervals with a display grain: year, half, quarter, month,
  day, span or `none`.
- Readers convert inclusive source ends. An unstated end stays open.
- A timeless table has one `none`-grain period, addressed as `_default`.
- Releases are optional and never synthesized. A release has an edition (`final`,
  `preliminary` or `unstated`) and a free-text qualifier, both parsed from its name by
  the reader's grammar.
- A name the grammar cannot place is `unparsed`: a finding, with no period.
- Within one period, the final edition is preferred over the preliminary one.
  Primary releases of different periods that share days are concurrent: each keeps its
  own segments, the table's coverage is their union, neither is preferred, and an order
  over a shared day is served by the releases it names, and blocks if it names none
  (below, "Concurrent releases").

**Identity.**

- Reader occurrences carry an opaque *source key*: the provider's variable id where one
  exists, otherwise the folded column name, scoped to the register. An asserted
  occurrence without a `key` guard currently gets a per-statement source key
  (`stmt:<scoped identity>`). Aligning that default with the folded column is deferred,
  because it changes published identities.
- Occurrences with one key in one register are one variable. The exception is a key that
  covers two folded spellings in overlapping periods anywhere in the register. The
  comparison uses the preferred edition of each period, so a preliminary and a final
  delivery of one year never split a key. That key splits by spelling. Two spellings
  in different releases of one table do not split it ("Concurrent releases"): within one
  release a variable still has one column, so it is the pair D-11 lets curation merge.
  An occurrence of no release counts in the one primary release that holds its period.
  Overlap across tables, inside one release, or with a releaseless occurrence no single
  primary holds splits as before.
- Case never distinguishes columns.
- A source key is evidence, not identity: a provider can document distinct columns under
  one key (SCB's LISA has `Ssyk4_2012` and `Ssyk4_2012_J16`, `MedbGrEg3` and
  `MedbGrEg5`, `TfForPeng_Bdag` and `TfForPeng_Bdag_MiDAS` under one VarId each). Two
  spellings that the provider's documentation, its export or a delivery shows in one
  table-year are two columns, also in years where a source names only one of them. A
  later spelling is the same column as an earlier one only when no source shows both
  in one year (maintainer ruling 2026-12-17, #2701).
- A variable has at most one spelling per table and release at a time; outside a table
  with concurrent releases, per table.
- A shared name under different keys is a review proposal, never a merge.
- One column several variables claim in one table and window goes to the variable that
  holds it alone in the nearest releases before and after (the nearest sole holder on
  each side, across gaps and other contested runs); the other listings are
  duplicates and are shadowed (`F2:neighbour-owner`, a notice). A duplicate gives its
  variable no name, delivered alias or table, so the column resolves to its owner alone.
  In a table with concurrent releases a run is contested within one release (with the
  listings of no release), and the neighbours are still read from the whole column. A
  listing of no release is shadowed only when every release its days meet shadows it.
  A variable left with no used occurrence is withheld. When the neighbours disagree,
  neither side has a sole holder, the holder does not claim the whole run, or a losing listing reaches past it,
  the builder does not guess: curation settles the column (`set variable = "none"` on
  the stray listing, or a merge where the claimants are one concept for different row
  kinds), with the more plausible owner where the source does not settle it, and
  evidence saying so. Until then the window is ambiguous and orders over it are blocked
  (`F2:ambiguous`). A long-format column, whose variable a code column picks per row
  (`OBS_VALUE` beside `VARCD`), has no owner: curation marks its occurrences
  `long_format = true` (every claimant key), the rule skips the column in that table when
  any used claimant carries the mark, and it stays ambiguous until the
  catalog models the code column's items (maintainer 2026-11-14). The mark is applied
  with the period corrections, before variables resolve, so `var:` statements see the
  claimants it keeps. A merge is only for a column that means the same thing on every
  row. The rule weighs the claimants curation leaves, and never shadows a listing curation
  assigns to a variable: a pin to its own variable keeps a window as it was before the
  rule (the registers held for the dimension-value model, COS 2026-11-14), and the build
  reports the pin that stops it (`F2:pinned-claim`). The membership the builder freezes
  for `var:` statements is not such a pin: a listing the rule shadowed is a duplicate,
  not a member, so it is left out of the frozen membership. Two listings that mean
  different things on one column (plattfil and flerfil under one key) need a pin each.
  A variable left with no column
  takes its gap markers with it only by statement (`<none>` with `variable = "none"`,
  the one variable value a gap marker accepts); otherwise the build refuses. The refusal
  applies in a register with curated assignments; in a register without, the marker
  attaches to the key's one remaining variable or is dropped (a known gap). There is
  no runtime signal for a placed column (maintainer 2026-11-14).
- Variables never span registers. Cross-register relations are `continues` and
  `derived-from` links and tags.

**Three identifiers.**

- **Source key:** evidence only.
- **Public id** (`provider/register/variable`): stable through a per-register ledger
  (`ids.toml`) that maps each id to an anchor occurrence, so ids survive renames and
  splits. The first ledger is generated from today's slug pins. A release build refuses
  a variable without an id, or a ledger id reported unplaced (no placed target) or split
  (anchors reach several variables). The latter refusals name the ledger file, line and
  id; dev builds keep reporting them without refusing. Build collects publication
  refusals across registers, including refused curation and public-name collisions,
  before placing a catalog. With `--report`, it writes the normal report plus `refusals`
  (register, kind and full details), even when publication is refused. Inventory-wide
  refusals have no register; all curation refusals retain their source locations. Stderr
  summarizes counts; malformed inputs that prevent resolution still abort early.
- **Row id:** renumbered every build and never exposed.

**Curation.**

- A `link` changes exactly its selected subjects. Source links are not displaced to
  accept a conflicting curated link. With no statements, artifact bytes are unchanged.
- Three statement kinds: `assert`, `set` and `link`. `bind` and `assign` are gone: the
  ledger names registers and tables; moving a row or assigning its variable is a field
  change.
- Each register has one optional `curation.toml` beside `ids.toml`, containing
  `[[statement]]` tables. Statements have no hand-written ids. Register-local locks hash
  normalized typed content, including caveat but excluding evidence, file and line.
  Evidence is commentary, not a premise: rewording it moves no lock key, no asserted
  occurrence's `stmt:` source key and no ledger anchor (maintainer, 2026-11-04).
  Publication hashes also include provider and register, preserving separate authoring
  locations for identical statements in different registers.
- A curated code list clears a source `coded = false` on the occurrences it is attached
  to, for any reader, unless the same statement sets `coded` (see "SCB value sets"). Its
  premise therefore records `coded`.
- The typed model and address grammar live in `reg-frame`; the TOML loader lives in
  `reg-readers`. Matching, conflicts, premise validation, application and provenance
  belong to `reg-resolve`; `reg-build` owns lock IO and located diagnostics. The emitter
  writes resolved decisions.
- Application is one ordered pass: parent table/release assertions, table coverage
  overrides, occurrence/release period overrides, table moves, remaining assertions,
  variable assignments, ordinary fields, then links. Each stage reads an immutable
  snapshot; later stages see the accepted corrections. Coverage precedes period checks,
  and corrected periods precede moves and occurrence assertions. A coverage or period
  override must be a separate statement without other fields. Coordinate changes carry
  existing provenance forward without changing its reviewed source values. There is no
  fixpoint or second application pass.
- `set table = "<slug>"` moves selected whole occurrences to an existing table before
  default resolution. It does not merge source rows or rank sources. Disagreements at
  the destination follow the existing F6 and ambiguity rules; a curator corrects the
  disagreeing field with `set`. On a `release:<table>/<handle>` subject it moves the
  placed release with every occurrence and gap marker attached to it; they stay
  attached, so editions, cadence, gaps and the source's notices and documents about
  the release follow it (an exact-occurrence end in that release included), and the
  source table no longer lists it. Another move of any of its rows is a conflict: a release is moved
  whole or not at all. An occurrence selector moves only the selected occurrences, so a
  moved release occurrence becomes dated and detached; unplaced releases and
  population-specific value sets cannot be detached. A table that release moves leave
  with no release and no occurrence is not published (see "Merged variants").
- A selector's period must cover every matched occurrence whole. A partial selection
  refuses with `selector period cuts occurrence …; select whole occurrences`. The one
  exception is a classification year window (#2749, below, "Value sets and
  classifications"): no other operation splits source occurrences. Selectors read an
  immutable phase snapshot.
  Overlapping field changes and a table move that consumes rows another move selects are
  conflicts at both locations; moves never form a chain.
- Assertions add source-shaped occurrences, tables, releases, content-addressed value
  sets or classification versions with curated provenance. Tables and releases precede
  their consumers. Code lists are defined before occurrences consume their hashes;
  attachment to selected occurrences follows occurrence creation. A value-set assertion
  fills an occurrence whose source states no set; replacement needs `set`. Existing
  facts remain assertion refusals. Versions of one classification family may overlap;
  two versions of a family cannot share a slug.
- An asserted occurrence is silent on the text it does not state. Each of its null text
  fields (label, definition, operational definition, unit) takes the value of the
  variable's earlier text run; a field a `set` supplies, a variable-level one included,
  counts as stated. A source-read occurrence's null stays null, and with no earlier run
  the label falls back to the column name. So an assertion that adds a release
  for an existing variable continues its text, and one that states a changed definition
  keeps the label, operational definition and unit it does not restate. An occurrence
  assertion may therefore state no field at all; a table assertion must state one.
- `set variable = "<ledger slug>"` assigns identity during resolution, or `"none"`
  withholds the selected occurrences. An explicit `set variable` changes the variable of
  exactly the selected occurrences; every unselected occurrence resolves as if the
  statement were absent. A default group with no selected member keeps its default id.
  Only a group with both selected and unselected members re-derives its inherited id
  from anchors reaching its unselected members, falling back to the default id if none
  reaches them; a dated anchor identifies the whole remaining group, not only its anchor
  day. This prevents the default pass's id-order winner from absorbing a curated split.
  Anchors spanning several default groups retain default identities rather than merging
  those groups. The same exact-selection rule governs every field override: change only
  selected whole occurrences, or the selected entity for fields owned by tables,
  releases or variables. Selectors and premises use the immutable phase view.
  Assignments cannot merge concurrent different folded spellings in one table;
  resolution refuses with `D-11` at lock, before a malformed segment can be published.
  In a table with concurrent releases the test is per release: two spellings in
  different releases over a shared day merge, two in one release refuse, the message
  naming the release (`in delivery "<name>" of table`). A releaseless occurrence
  (below) that would put a second spelling beside a release's on one day refuses too.
  Assignments may merge one folded spelling documented under two source keys, such as
  SCB's Flergenerationsregistret `antalbarn`, one column under a VarId per parent
  (maintainer, 2026-11-09). A selector matching overlapping occurrences that differ in
  source key or label is ambiguous and needs a `where` guard, except a pair of different
  keys already assigned one variable: default identity splits by key, so only curation
  joins them, and later `var:`, tags and sets statements address the merged variable.
  The curator still sets the per-key labels so that the segment agrees. Like the fold
  test, this test is per release (maintainer, #2515): two occurrences in different
  releases of one table are not a choice, and a releaseless occurrence counts as in
  every release whose days it meets. A subject that takes no guard (`var:`, `table:`,
  `set:`, or a sets or tags statement, which reaches the whole variable) is refused
  with the differing fields instead of a guard suggestion.
- `label`, `definition`, `operational_definition`, `unit`, `value_set`, `coded`,
  `spelling`, `identifier`, `sensitive`, `type` and `date_encoding` belong to occurrences; text
  runs and segments derive from those occurrences. `period` changes occurrence bounds or
  the addressed release's placement. `description` on tables and releases stays on those
  entities. `coverage` replaces a table's source bound and requires a table selector and
  one contiguous period; it lives in the table's existing bounds. The overridden source
  bound remains evidence and the review premise, so a source-bound change reopens
  review. `sets` and `tags` belong to variables; typed curation decisions resolve to
  variable memberships. Tags use the existing variable tag storage; register tags are
  derived by the reader, never curated or propagated to variables. `notice` resolves to
  a finding on its selected subject. The emitter serializes these resolved facts and
  never derives them from provenance. Occurrence descriptions are not a field: source
  wording stays in occurrence labels, definitions and operational definitions. A
  variable has one optional curated `description`, owned by `var:<id>` and stored in
  `variable.description_text` (where none is curated, the default rule below may fill
  it). An occurrence description setter is a located `description-subject` refusal;
  different descriptions for one variable are refused, not selected by period or
  precedence. A set has one optional curated `description` the same way, owned by
  `set:<slug>` and stored in `var_set.description_text` (#2322). Table and release
  descriptions remain fields of those entities. No fact gets a second semantic home. A value-set override chooses the
  occurrence's own set while retaining its source population alternatives as evidence.
  `value_set_drop` (#3107) takes named codes off each selected occurrence's own list,
  for an item no other list leaves out: a total or a range read as a code, a junk or
  duplicate item, a second coding the column's stored type cannot hold. Select only the
  years whose stored type cannot hold the codes. The shortened list is a new value set
  under the old one's names. It is stated alone and overlaps `value_set`. An occurrence
  with no list or with lists per population, a code a selected list does not state and a
  drop that leaves nothing are refused, so a list the provider corrects cannot pass a
  relock silently.
  Unsupported entity/field combinations are located refusals. Type corrections that
  change the family participate in F6 and ambiguity resolution. Corrected conflict
  markers clear while the original premises remain evidence. A date encoding takes
  part in segment agreement and `F6:source-conflict`, not in F1 ("Date encodings").
- **One variable, one description (maintainer, 2026-11-02).** The one curated
  description states both what the variable means and how it is measured or derived.
  There is no separate curated operational definition. For example: "Usual weekly hours
  in the main job; the sum of HuVanlTim and BiVanlTim; from 2021 agreed hours are used
  where usual equals agreed hours." The provider's definition/operational definition
  split is source structure, retained as evidence and in the explicitly marked provider
  fallback when a curated description is not yet available. Spelling variants and
  wording drift are consolidated into one text. A minor change in scope or exact
  definition belongs in that description with its change and year. A material change in
  meaning requires a separate variable. Temporal succession uses `continues` with an
  evidenced `at`; different meanings in parallel tables require a candidate split,
  without a succession edge. Historical codings distinguished within one column do not
  alone imply a split. Materially different meanings cannot be separate descriptions on
  the same variable. Source-field corrections and drift findings retain their existing
  semantics; correcting an occurrence's operational definition does not create a second
  curated variable description. Identity questions require review before splitting
  variables or assigning relation dates.
- **What a description may state (maintainer 2026-11-13).** A fact the sources state
  for only some years, forms or members is never extended beyond them. Text shared by
  many columns (provider boilerplate) stays out of a description. A provider export
  error (a text recycled from another column or year, paired columns swapped) is
  corrected at occurrence level only when the column's own text exists elsewhere in the
  sources and matches; otherwise the text is left out of the description and reported.
- **Default description (proposed; #2322, maintainer 2026-11-10 and 2026-11-11).** The
  builder, not the reader or the SPA, settles one description per variable. Without a
  curated one, a variable whose used occurrences state two or more provider wordings,
  one of which contains every other, takes that longest wording as its description, so
  a wording that only extends another is not shown as a second period. An occurrence's
  wording is its published definition and operational definition, one per line, the one
  dropped when the other contains it; wordings compare by `reg_core::wording_key`
  (whitespace collapsed, case folded, trailing punctuation dropped), the same key the
  reader uses to deduplicate provider texts. Among occurrences with the winning key the
  latest one's text is shown, then the smallest. Silent years do not block the fold. A
  variable with an occurrence that states several operational definitions gets no
  default ("Row texts").
  Wordings that genuinely differ, including a partial fold (one wording inside two
  different longer ones), get no default; the reader keeps splitting them by years and
  they are curated. Scope (maintainer 2026-11-11): only variables with several wordings,
  a single wording staying the reader's provider fallback; and no set members, since a
  set page would show the default on some lanes and not others. A set is described
  once instead (maintainer 2026-11-17, #2513): one curated set-level description covers
  the members, and a member gets a short curated addition only where its name and axis
  value do not carry the difference. Curated > rule: the rule runs after curation and
  only where no curated description applied. The artifact
  records the value as a variable override on `description`, rule
  `description-default`; `show` serves it as the `description` without its origin (open
  question: whether a reader should mark it).
- Curated values beat rules, which beat source values. Losing source values remain
  evidence in the existing `statement`/`override` tables; every curated winner carries
  statement file, line, evidence and caveat. Segment evidence names its statement.
  Overlapping curated values for the same field conflict at both locations, even when
  equal. A value equal to the source produces a redundant-set finding, except `type = "decimal"`
  ("Integer codes").
- Premises capture the overridden source field and its dependencies. Coding changes
  depend on type, existing value sets and population alternatives; period changes depend
  on release placement and parent coverage. Source changes reopen review. With no
  statements, artifact bytes remain unchanged.
- `link` applies `continues`, `derived_from` and `label_of` after field application and
  identity resolution. Endpoints use the selected whole occurrences, ledger variables or
  tables, or a resolved register/variable FQID. Release endpoints remain refused.
  Optional `at` periods become merged validity intervals. Each relation carries its
  statement and caveat. An exact source-edge duplicate gains curated provenance without
  changing the graph's topology.
- A table `continues` points from successor to predecessor. The real corpus drops no
  successions, so no successor-choice or `reject` form exists. Curated links that close
  a cycle or give a table a second successor on one day refuse at their statement
  locations. The existing link stage still drops invalid source-only successions;
  curation does not choose between them or change that evidence. Order following uses
  these same rows (`follow_successor`, D-10); continuation proposals use the findings
  output described above.
- `label_of` is a relation consumed by the runtime's graph endpoint. The converter's
  legacy code/label pairs created presentation groups; D-3c does not synthesize those
  legacy groups, change identity or alter order bindings.
- The findings output is the complete finding collector, including F3, V1 and K1 proposals
  after curated links. F5 is currently a notice, F6 a review; neither independently
  blocks orders. F7 edition findings remain warnings.
- **Findings are a build output, not published (maintainer 2026-11-06, #2335).** The
  catalog carries only what the MCP tools and the SPA read; at 0.80.0 the `finding`
  table and its texts were about a quarter of the file.
  `reg-build build --findings FILE` (and `holdings --findings FILE`) writes every
  finding as JSON Lines for curation work: one object per finding with `register`,
  `code`, `subject_kind`, `subject`, `period` (inclusive ISO days, or null), `severity`
  and `message`, sorted in that field order, so two builds from the same pins write the
  same bytes. A subject is named by keys that survive a rebuild: a register, table or
  variable by its public id, a release as `<table>/<delivery name>`, a segment as
  `<variable>@<table>@<start>` (`<variable>@<table>/<delivery name>@<start>` for one
  release's segment in a table with concurrent releases), an occurrence as `<table>/<source key>@<start>`. No
  reader operation serves findings; #2318 decides what an opt-in MCP tool adds back.
  `reg-build verify` needs no finding for the F6 type exemption: an untyped segment
  whose own occurrences state two or more type families is exactly the segment
  resolution left blank for a source conflict. The one finding fact the catalog keeps is
  F7's: `release.edition_disagreement` marks the release, because the order check's
  `edition_disagreement` info reads it, and re-deriving it would repeat resolve's
  edition comparison (over shadowed occurrences, with types before the integer-codes
  rule) in the reader.
- `classification` selects an exact curated `class/<family>/<version>` for whole
  occurrences. The curated frame carries this optional version through resolution;
  readers leave it unset, and the source JSONL reader refuses it. Referenced inventory
  facts are locked premises; missing references are located refusals. The selected
  version follows occurrences into segments and orders. A value set links to one version
  only from curation (clean-room D29; #2082): `equal` when it is that version's content,
  or `subset` when every segment curated to a version names the same one and the set's
  codes, sentinels aside, are that version's. Several versions, a binding its codes do
  not support, or content shared by several unbound versions leave the link unset;
  containment never makes one. Variable `tags` applies as normalized membership,
  independently of identity, binding, ordering and peers. Table and occurrence `role`
  values use one validated vocabulary for each entity kind. Table setters require a
  source-stated or asserted table, not a synthesized implicit table. Variable names use
  `label`. `set sentinels` at an occurrence or variable address applies after value-set
  overrides to the published hashes, including population alternatives. Sentinel codes
  are set-wide: `vs_item.sentinel` changes for every reference to that shared set.
  Missing codes in an explicit setter and disagreeing local declarations for the same
  hash refuse at their authoring locations. Classification inventory `sentinel_codes`
  names known non-canonical codes in columns bound to that exact version, not codes in
  its canonical book. It marks the listed codes present in each bound occurrence's value
  sets, including population alternatives; declarations absent from all bound sets are
  counted, not refused. Classification lists sharing a bound set are additive. A listed
  code that is canonical in any version bound to that set, including the declaring
  version, refuses at the binding and inventory locations. The bits remain set-wide, and
  the hash remains based on code, label and parent, without sentinel status.
  Occurrence-scoped sentinel claims on shared sets are deferred to sentinel-aware
  value-set identity; revisit when a dropped scoped entry needs it. Register name
  corrections that differ from source remain deferred: they need a register address in
  the grammar.
- `curation.lock` is canonical JSON with `version = 4` and normalized statement
  hashes as keys, one object or statement per line, so a diff shows the records a change
  moved. A lock over 16 MiB is written in 16 parts instead, `curation.0.lock` to
  `curation.f.lock`, by the first hex digit of each key: GitHub refuses a file of 100 MiB.
  A part has the same shape, and its statements' objects may be in another part. The
  reader takes `curation.lock` or all 16 parts, never both, and refuses a key in the wrong
  part. The top-level `objects` map stores each full object once, keyed by the
  SHA-256 of its canonical JSON. Each statement's `objects` is a sorted list of those
  keys; `subjects` is unchanged. References are resolved and digest keys checked when
  reading. Object order is not semantic. A changed premise is reported row by row,
  matched by locator and kind: each row names its kind and address and is `added`,
  `removed` or its changed fields with old/new values. Older versions refuse with an
  instruction to run `reg-build lock`; locks are regenerated, never migrated.
  Variable-level setters are `var:` setters containing only `sets`, `tags`, `facets`,
  `label`, `description`, `definition`, `special_values` or `code_spelling`. Their locked `subjects` record the variable slug, distinct matched locator count and
  SHA-256 of the sorted canonical locator JSON lines. Changed membership refuses with
  the variable subject and old/new counts, even when the counts are equal. Occurrence
  field values and container facts (register, table and release objects) are not
  premises for these setters. No container fact is folded into the digest: these fields
  apply metadata to the matched variable without consuming container contents; selector
  membership is already checked by the locator digest. Non-container objects retain
  their full premises. None of these eight fields references a value set or
  classification: those dependencies arise from other setter fields, which retain full
  premises. A variable-level lock entry therefore has constant size, independent of
  occurrence count and container text length. Every other statement, including mixed
  setters with occurrence-level fields, keeps the full premise. Application and conflict
  detection always use full in-memory subjects. Full premises contain sorted `subjects`
  and `objects`: source locators, coordinates, overridden values, guards and dependent
  facts, including the destination facts used by table moves. Dependencies are evidence,
  never extra rows selected for rewriting. Missing or changed premises, empty or
  ambiguous selectors, and conflicts are located refusals. Release builds fail; dev
  builds skip refused statements and report them. An error raised after statements were
  skipped (a ledger anchor a skipped move made stale) lists those refusals first, as
  the likely cause. A `set` equal to the source is a
  redundant-set finding, except `type = "decimal"` ("Integer codes").
- A premise pins what its statement depends on and nothing that grows with unrelated
  inputs (#2471). A value set is content-addressed: the lock keeps one object per hash
  (`value_set` locator `at = <hash>`, fields `kind`, `hash`, `items`), not the records
  of every input that states those items or the names each gives them, so another
  provider reusing an SCB code list moves no lock. A changed list still refuses, since
  the occurrence's `value_set` hash in the subject rows moves. A classification
  version is addressed by its FQID (`classification` locator), not its authoring line.
  The in-memory premise keeps the records: application finds them by locator.
- Source premise field projections and their canonical sort keys are shared per source
  within each immutable view. Statement, conflict and lock bookkeeping clone shared
  snapshots. Field applications retain before/after records only for changed facts,
  while metadata and provenance remain independent of record changes.
- Evaluation serializes shared code-list facts once per phase and indexes selectors and
  application dependencies once per register phase. Conflict candidates share source
  locators, assertion addresses or table moves; the identity and overlap rules still
  decide each candidate. Identity assignments share an immutable application snapshot
  and emit only assignments and provenance. Frame application moves local facts and
  explicitly referenced code lists out of the frame and back, returning only the records
  a statement edits or adds, while unrelated shared facts stay in the frame.
- `reg-build lock [REGISTER...] --inputs DIR --curation DIR [--assets DIR]` evaluates
  every register's statements and records only the requested locks (all by default). It
  refuses invalid statements before writing any lock; empty selections remove stale
  locks. Builds check locks and never accept changed premises automatically.
- Provenance paths are relative to the curation root, independent of working directory.
- Rules never merge across keys, bind classifications or enrich; those are curated.

The address grammar is:

```text
<table>: <spelling> [@<period-set>] [where <field> = '<value>' [and ...]]
var:<id>
<table>: var:<id>
table:<slug>
release:<table-slug>/<handle>
```

`<table>: var:<id>` is that ledger variable's occurrences in that table; only
`set row_key` takes it ("Row keys").

Tables and ids are catalog slugs; spellings match folded. Brace lists expand literal
alternatives (`{a,b}`). `<none>` addresses a documented-without-column marker. Expansion
is limited to 10,000 spellings. Period sets are comma-separated unions of `reg-core`
periods, with open endpoints (`..2009`, `2019..`) parsed through that same grammar.
Guards read only source `label`, `type`, `unit`, `key` or `release`, by exact equality.
`where release = '<handle>'` compares the release's source handle exactly as recorded in
the frame. Provider coordinates have slots only in `where key`, `where release`, and
direct release addresses, all opaque strings. A direct release address names the release
itself, for example to set its period or assert it. Its table is a catalog slug; the
entire remainder after the first `/` is the source handle, preserved without folding or
trimming, including `/`, `@` and `where`. It takes no additional scope or guards.
Regular expressions are refused. Edition and qualifier remain release attributes;
`:edition` and `/qualifier` address suffixes are unsupported syntax and are refused with
a message pointing at `where release` (maintainer ruling, 2026-10-27).

All three kinds deny unknown fields. `evidence` is nonblank text (including
`doc:<hash>#page=12`). Evidence carried over in D from the retired Python builder cites
its files at the git tag `python-builder-pre-cutover`:
`python-builder-pre-cutover:curation/…` is a file under that builder's package
directory, usually with a `:<line>` suffix, and
`python-builder-pre-cutover:reg_webapp/…` a repository path (a file or, for the `series`
directory, a directory), both at that tag. `caveat` is optional user-facing text.
Kind-specific content is:

- `assert`: `subject` and a `fact` tagged by `entity`: `occurrence` or `table` with
  `fields`, `release` with `name` and `period`, `value-set` with `items`, or
  `classification-version` with `family`, `version` and `items`;
- `set`: `subject` and nonempty `fields`;
- `link`: `subject`, typed `relation`, `object` (address or catalog FQID) and optional
  `at` period set.

`set.fields` is closed: `table`, `name` (a table's), `variable`, `label`, `description`, `sets`, `unit`,
`definition`, `operational_definition`, `value_set`, `value_set_drop`, `coded`, `period`, `spelling`,
`identifier`, `sensitive`, `type`, `date_encoding`, `special_values` (a `var:` subject; see
"Date encodings"), `code_spelling` (a `var:` subject; see "Row filters by code"),
`notice`, `coverage`, `classification`,
`tags`, `sentinels`, `role`, `row_key`, `axes`, `facets`, `long_format`, `cumulative` (a
`table:` subject, `true` only; see "Cumulative tables") and `series_break`
(alone in its statement; see "Series breaks"). Source-shaped assertion fields have a
separate closed schema: table `name`, `description` and `coverage`; occurrence `label`,
`definition`, `unit`, `type`, `length`, `sensitive`, `identifier` and `spelling`. An
asserted occurrence's column is its subject's folded spelling unless `spelling` states
the delivered form (`IDNR` for a subject that folds to `idnr`); it must fold to the
subject's, and it is part of the statement's identity only when stated. A statement's hash leaves every unstated
`set` field out, so adding or renaming a field moves no other statement's key. Lists of sets,
tags, sentinels, dropped codes and special values normalize as sorted sets; asserted codes sort by code, while
duplicate codes are refused. Addresses normalize folded spellings, expanded braces and
sorted guards and period tokens before hashing. Links add relations; conflicting
successions refuse. There is no successor-choice or `reject` form. Merged release
changes update every claim to the release's final placement.

The loader reads every register directory in sorted order. Unknown kinds or fields,
missing evidence, malformed addresses, misplaced coordinate fields, and duplicate
normalized statements within a register are refused at the file and statement line.
Matching and premise validation live in `reg-resolve`; lock IO and located diagnostics
live in `reg-build`. Curated values take precedence over rules and sources; two
overlapping curated overrides are refused at both locations.

**Steward provenance (maintainer ruling, 2026-11-05).** The global catalog may be
enriched with facts a data steward supplied, but nothing public may say that a fact came
from a steward. That a steward exists is public. Evidence that names a steward lives in
the private inputs repository, in `catalog/evidence/private-evidence.toml`
(`ev-NNNN = "<text>"`), and public curation cites it as `evidence = "private:ev-NNNN"`.
A number is given once and never changes: new evidence takes the next free number, and a
deleted reference's number is not reused, so an edit never renumbers other references
(Operator ruling, 2026-11-05). The manifest declares the file as an input with reader
`private-evidence`. Its digest enters the input table, and the reader returns no frame.
The global build refuses, at the statement's file and line, a reference that is
malformed (`private-evidence-ref`), one that has no declared input
(`private-evidence-undeclared`) and one the pinned file does not hold
(`private-evidence-unresolved`). The catalog stores the reference string only. The
private text is never read into a frame, so no reader can serve it. Because evidence is
not part of a statement's identity, moving evidence moves no lock key.

The global build also refuses `steward-name` for every curated string outside the
private references: evidence, caveat, and the text fields of `fact` and `fields`. It
reports each refusal at once, located, before any input is read. It also refuses a
published id (a register's public name, a table or variable slug) that names a steward,
located at its `ids.toml` line when the ledger holds it. Such an id is switched with no
retirement and no redirect. The names are an exact list in `reg-readers`'s
`private_evidence.rs` (only readers may name a provider): `SWECOV`, `P1105`,
`Leveransrapport` and `IFAU`. They are compared case-insensitively as whole tokens, with
text split at every non-alphanumeric character, so `P1105_LopNr` and `p1105-lopnr` match
and a code such as `CP1105` does not. A new steward adds its names to the list. There
are no patterns. Source names are not curated text and are not checked: `subject`, link
`object`, a statement's own `spelling` field, and a classification's `value_set`
locator, each at its exact field path (a facet axis named `spelling` is still checked).
A delivered spelling stays as the source delivers it. `inputs.toml`,
`tag-vocabulary.toml` and `retired.toml` hold no source names, so every decoded key and
value of them is checked, and every raw line too, for the comments. A steward holdings
build (`reg-build holdings`, which passes a base) checks none of this: its curation is
the steward's own. The ruling applies from the change forward. Git history and earlier
release assets are left unchanged.

**Value sets, populations and series.**

- Value sets are content-addressed.
- Per-code validity dates are applied at read time, keeping the codes valid in each
  occurrence's period, and are not published.
- Populations are not a segment dimension. A value set that differs by population is
  kept as population-labelled alternatives, with one review finding per key.
- There is no series entity. Each column of a wide series is a variable. A curated `set`
  groups related columns within a register for picking.
- How a series or a table sits in delivered files is the holdings layer's job. That
  layer is separate from the catalog and reads it by public id.

**Agnosticism is enforced.**

- Only `reg-readers` may name a provider or a format. A `crates/xtask` test scans the
  other builder crates for provider vocabulary and fails on any hit.
- A new provider is a reader or a transcription, plus curation in the existing kinds.

**Storage and determinism.**

- The published catalog is SQLite.
- Build state is Rust structures plus a content-addressed file cache.
- Intermediates are canonical zstd JSONL.
- No DuckDB, no dataframe engine, no Python bridge.
- Iteration is sorted, row ids follow natural-key order, and nothing reads the clock or
  the host.
- `ANALYZE`'s `sqlite_stat1`/`sqlite_stat4` rows are rewritten in `tbl, idx` order (a stat4 index's samples keep their order) before
  `VACUUM INTO`: their walk order follows the platform allocator, so Mac and Linux
  builds from the same pins would otherwise differ in bytes.
- CI builds twice and compares bytes.
- `catalog_version` is the one value a build takes from its version (`generation_id`
  does not hash it), so `reg-build restamp FILE --catalog-version V --out FILE` writes
  the bytes a fresh build at `V` would: it updates that meta row and `VACUUM INTO`s
  from a copy whose schema cookie is one lower, so the written cookie matches a fresh
  build's, and checks it. Release step 8a carries the previous release's catalog, or a
  catalog candidate, forward with it when `cargo xtask release-base-reuse` finds the
  builder's inputs unchanged since it; published pairs (0.104.1 → 0.104.2, 0.104.2 →
  0.105.0) restamp to the fresh build's bytes.
- The period grammar, interval algebra and text folds come from `reg-core`, as
  everything else does ("One implementation per contract").

**Builder memory.** A release build must fit a 14 GiB machine with headroom; the real
seed peaks near 10 GiB, against a catalog of ~670 MB. The source records are about
1 GiB and are not the problem: what pushed past 14 GiB were copies and serializations of
them that outlived their reader. The rule: **one copy of the records is alive, and
anything derived from all of them lives no longer than its phase.**

- **One copy of the source records.** Curation owns the records it rewrites; it keeps no
  untouched copy for a rerun after a refusal and reads the inputs again instead
  (`split_frames`). The reader output is copied once on the main thread, so it sits
  densely and the readers' scratch is returned. Curated records move into the emit
  groups after their last reader, and the catalog is dropped before the SQLite phase.
- **No whole-catalog JSON.** Statement evaluation sees sources as JSON field maps. A
  value set's items stay typed beside them (`Source::items`, presented through
  `field`/`field_names`); a reference view of a register lives only while its
  references resolve, and resolved premises are cached instead. An accepted premise
  keeps only its subjects' coordinate fields in a build, shared across statements.
- **Bounded scratch.** A structural stage's tombstones are compacted once they
  outnumber live records; `resolve_catalog` copies one register at a time; a stage's
  evaluation indexes are dropped before its applications run.
- **Curation threads.** The Fields and Relations stages evaluate registers on at most four
  threads (#2920); the other stages are serial. Every register reads the same snapshot and
  results merge in register order, so the output does not depend on the schedule. Each
  thread holds its own register copy and, in Relations, its own reference views and
  resolved premises.
- **mimalloc.** glibc malloc kept the parallel readers' freed memory resident in
  per-thread arenas, about 5 GiB the main thread could not reuse; mimalloc returns it.
- **Measure, don't guess.** `reg-build: timing` lines carry the resident set and its peak
  (Linux), so a real-seed build shows which phase grew.
- **The emitter is the peak.** Its rows (~4 GiB on the real seed, each cell an owned
  copy) sit beside the catalog until all are built, since text ids need every row
  first; cells borrowed from the catalog are the next cut if the seed outgrows the box.
- **`lock` records as it goes.** A statement's lock entry is recorded when it is
  evaluated, as canonical text with each object held once by digest; from then on its
  premise keeps only coordinates, as in a build. Holding the whole premises until the
  locks were written passed 13 GiB in the Fields stage; a real-seed lock now peaks near
  9 GiB.

**Frames and readers.**

- **Days.** Readers, frames and resolve work in inclusive ISO days through `reg-core`'s
  interval algebra; the emitter writes half-open day numbers. Open time is
  `0001-01-01..9999-12-31`, so `open_end` is the day after `9999-12-31`.
- **Unstated bounds.** An occurrence's unstated bound is its table's stated bound, else
  the register's, else open. The T1 clamp cuts only a stated bound that reaches past
  them, so T1 records what a source claimed, never what it left silent. A table with no
  stated bound and no dated occurrence is timeless, and the register's coverage is the
  hull of its dated tables. An occurrence wholly outside its table's coverage is
  `rejected`, and a variable left with no used occurrence is withheld with its T1
  notices, since a variable needs a segment. An occurrence documented to end before it
  starts is refused, located at its source row.
- **Segments hold whole occurrences.** The variable's overlapping occurrences in one
  table form one segment; adjacent ones of one form join. In a table with concurrent
  releases this holds per release ("Concurrent releases"). Occurrences that disagree
  on label, type family, value set or classification still place: the fields they
  disagree on are left blank, and the segment gets one `F2:forms-differ` review, except a
  family-only disagreement under one source key and one folded spelling, which gets one
  `F6:source-conflict` review per segment for a D `set`, including when case also
  differs (maintainer 2026-11-14: place, do not block). A family disagreement keeps a stated length only when all
  stating occurrences agree, and joins adjacent segments only when their lengths agree.
  Type agreement ignores unknown occurrences: only multiple known families blank the
  type. Unknown evidence cannot conceal a disagreement between
  known families. Within temporal the widening order is `date` < `datetime`; within
  other families equivalent aliases use lexical order. The published length is the
  greatest stated length among known forms when any exist, else among unknown forms.
  Unknown-only components remain separate from adjacent known-family runs, like gaps; F1
  skips comparisons with an unknown side. An overlapping segment with known evidence
  never publishes `unspecified`. No length is invented. Adjacent agreeing known forms
  join with the same widest-form rule. Labels compare ignoring case and spacing.
  Another variable still claiming its folded spelling in any overlap, after the
  neighbouring-owner rule, makes the whole segment ambiguous; in a table with concurrent
  releases only a claim in the same release, or in no release, counts ("Concurrent
  releases").
- **The implicit table** takes its register's id, so `ident` holds that id once, as the
  register's, and the namespace check covers explicit tables only.
- **The ledger** is `curation/registers/<provider>/<register>/ids.toml`: `[tables]` maps
  a table handle to its id, `[variables]` an id to anchors `<table>: <spelling>` (a bare
  spelling names the implicit table), matched by fold. An anchor may end in `@ <day>`:
  it then reaches only the variables placed at that spelling on that day. A variable no
  anchor reaches gets a proposed id from its fold, clear of the register's table ids.
  When two ids reach one variable, the first in id order wins and the other is reported.
  Before minting, reconcile stale anchors against old pins and current placed variables.
  An existing id wins over a duplicate new mint. Pre-v1 pins with no current variable
  for their historical scope, and obsolete merged aliases, are removed without
  redirects. New variable ids use the label-slug rule: NFKD ASCII folding, lowercase
  hyphenation and pure unit parentheticals removed, without general stop-word removal.
  Prefer the latest label when its slug is unique among the register's variables, then
  the latest unique label from another canonical period. Otherwise append the anchor's
  full column spelling slug to the label slug, shortening only the label at a hyphen
  boundary to keep the id within 60 characters. Only remaining collisions take numeric
  suffixes from `-2`, in anchor order, with the same length limit and the column intact.
  With no usable canonical label, use the column alone. Reserve existing, retired and
  table ids before allocating new ones. Existing ids, including manually shortened label
  slugs, are never renamed by minting.
- **Retirements.** For ids published before v1, a rename switches the id; no retirement,
  redirect or rename warning is required. For ids published from v1,
  `curation/retired.toml` permanently records each retired public id, its kind,
  retirement version and reason (`merged`, `split` or `withdrawn`); removing a published
  id requires its entry in the same PR. The builder emits them to `ident_retired`,
  refuses live collisions with both `ident` and `var_set` (including tags), and reserves
  their names during minting and set membership admission. From v1, entries are never
  removed or redirected.
- **Inputs.** `curation/inputs.toml` lists the pinned inputs, each with its reader and,
  for readers that need them, provider and register. A reader's config is
  `curation/readers/<reader>.toml`. An input row covers every file its reader read.
- **The transcription format** (`reg-readers/src/transcription.rs`) is how a provider
  without a machine-readable export enters: per provider, `registers.csv`, optional
  `tables.csv`, one CSV per register with one row per column, and `codes/` lists.
- **The fold** is `reg-core`'s `fold_identity` of the trimmed name; the v4 schema says
  NFC. The A inputs hold no string that NFC changes, so the question stays open for B.

**Resolution.**

- **Editions.** Among a table's releases of one period and qualifier, the primary is
  final, then unstated, then preliminary. Two of the best edition are a collision (F8):
  the first by release handle stays primary, since the schema keeps one primary per
  period, and the twin is neither preferred nor preliminary, so its own columns stay
  `clear`. An occurrence of a non-primary release is `shadowed` where the primary
  documents the same key, under any spelling; otherwise it is used, and a segment made
  only of worse-edition occurrences is `preliminary`. The split test runs over used
  occurrences after shadowing, so a preliminary and a final edition of one period never
  split a key, while two worse editions spelling a key the primary lacks do. A
  non-primary release whose spellings or types for a key differ from the primary's is
  F7. An unparsed release (F9) leaves its occurrences `unplaced`.
- **Gap markers.** A row documenting a key in a release without a column attaches to the
  key's variable when the key is one variable. A key that never has a column is no
  variable: one F5 notice per key.
- **Gaps (T5)** are computed only in tables with a placed primary release. A table's
  cadence is its stated one, else the greatest common step, in months, between its
  primary releases' starts when each start is a whole number of months after the one
  before on the same day (or month end); an inferred cadence is recorded on the table
  (`irregular` for a step with no name). With a cadence, every column, release and
  marker covers its whole step from its start, so a reference-day stock table released
  yearly has no gap between deliveries and a gap is a missing step. Without one, gaps
  are the holes between stated periods. A day between the table's used columns and
  primary releases that no used column covers is a table gap: `release_without_column`
  under a primary release that delivers no column, else `no_release`. Inside a
  variable's hull in that table, an uncovered day under a marker is
  `documented_without_column` and under a primary release `release_without_column`; a
  day no release covers is stored once, as the table's gap. Reader contract: a
  variable's gaps are its own plus its table's gaps inside its span.
- **Unplaced wins.** A column-less row of an unparsed release is `unplaced`, not a gap
  marker: with no period it marks no gap.
- **SCB handles.** Source keys are `v<VarId>`, release handles `r<RegVerID>`, table
  handles the variant's name (unique per register in the export). A register's handle is
  its source coordinate (`r<RegisterId>`): ledgers, links, locators and reader config
  key on it. Its public name, the segment in every published id, is the ledger's
  top-level `public` (a slug, unique among the provider's public names and handles),
  defaulting to the handle; it is ledger data, not a statement or reader config (v4
  §2.3: the public id is stable through the ledger; §7 allows ledger entries; audit
  B-1). Rows that differ only by population are one occurrence with every row as a
  locator; the release lists its populations, with a reference day when one date is
  stated. Compatible known type forms widen as above; a known type replaces an unknown
  provisional type, and unknown rows do not widen known lengths. A label, definition or
  known type family the rows disagree on keeps the first row's as provisional. Every
  field the rows disagree on, the operational definition and unit included, is named in
  the occurrence's `conflicts`, which resolve reports as F6 (source conflict), once per
  variable.
- **Row texts (maintainer 2026-12-22, #2431).** The SCB export documents one column
  several times a year (one row per form or scheme), and the rows' operational
  definitions and units are all kept. Each field is taken on its own: blanks are left
  out, and texts equal by `reg_core::wording_key` are one, spelled as the first by
  bytes; a text with an empty wording key (`%`) is compared as itself. A text another
  contains stays, and nothing is matched more loosely. One value
  left is the occurrence's, as for any column. Several leave the occurrence's field empty
  and are listed with their rows in `row_texts` (catalog `occurrence_row_text`), so a
  reader that does not know the list sees "not stated", never an arbitrary row's text.
  The list is ordered by text, then unit, never by export row order.
  - A curated `set operational_definition` or `set unit` states the field as usual, and
    the list stays as evidence. The list is part of that statement's premise, so a
    change in the provider's texts reopens the review.
  - Neither segments nor ids read it. A text run carries it for the fields it states no
    single value of, so F1 compares what each side states.
  - A variable with a used occurrence that states several operational definitions gets
    no default description; search indexes every listed one.
  - `segments` shows the definition once and every text, one per line, and
    `show(evidence=true)` gives each text its years and its row's unit. Where curation
    states one operational definition in the list's place, `segments` shows that one and
    only the evidence shows the provider's list.
- **NFC.** The SCB export's text is held in CP1252 columns on SCB's server and arrives as
  UTF-16 (`bcp -N`), so it carries precomposed characters only and the fold needs no
  normalization step for it.
- **SCB value sets.** A row's `CVID` names its value set in `MonaMetaPlusVM`. Items
  are interned by `ItemId` and text: the export reuses one `ItemId` for different codes,
  even within one `CVID` (a third of its ids carry more than one text). Rows without an
  `ItemId` are told apart by their text and are undated. `vMonaMetaPlusValueDates`
  applies only the end of a code's validity (D30: at read time only; B2 ruling,
  2026-10-27). An item drops from a placed release's set only when it has dated
  intervals (all of its `ItemId`'s), none open, and the latest `ValidTo` is before the
  release's first day (ISO days, `ValidTo` inclusive). `ValidFrom` is ignored: in the B2
  sample it reads as the day the metadata was entered (a 1996 survey's codes "valid
  from" 2008), and every wrong drop was a code dated only after the release, while every
  right drop was a code whose validity ended before it. Undated items stay. The cost is
  that a code introduced after a release but listed in an older set is kept for that
  release, a superset of what the source stated. A set left empty by its dates stands
  whole and is counted in one warning. The value set is the content of the items kept,
  so CVIDs with equal content are one value set, named by every `Värdemängdsversion` its
  items carry. SCB's export holds a few items as code and label in one cell with no
  label (`4 Ingen alls`: an integer, a space, text with a letter; #3107). Where the list
  has no code `4`, the cell reads as code `4`, label `Ingen alls`; where the label of
  code `4` holds the cell's words in order, the cell is dropped; otherwise it stays, so a
  different meaning stays visible. One warning names every cell repaired. Only an item with
  no label is read so: thousands of labelled items hold an integer and a space in their code
  (`20 exkl. 20.13`). The rule has no stale refusal: a cell the export corrects stops
  matching and shows in the catalog diff. A code repeated across levels keeps its first
  item, counted in one warning. A CVID whose every item has version, level and code all equal to one of the
  config's `uncoded` names (`Tal`, `Beskrivande text`) marks the column as not coded
  when every row's CVID does; otherwise such a population simply has no value set. Rows
  naming different value sets give the occurrence its sets per population, and a
  population whose rows disagree gets each as an alternative; resolve reports either as
  F6. A row's "no codes" beside another row's set is not an alternative (the set
  stands), and a set named by a row without a population is left out with a warning.
  A curated code list (`set value_set`, or an asserted list) replaces that placeholder:
  the occurrence is coded again, unless the same statement sets `coded` (a second
  statement setting it is a `curation-overlap`).
- **Socialstyrelsen code lists.** A workbook states one list per period of a variable's
  life, so a column row bound to a code-list sheet is read as one occurrence per period
  in which the codes are constant (the reader's module doc has the forms). One list over
  the row's whole life gives a code the label of another period. A changeover year
  (`1990/91`) holds both lists. A code that still has two labels in one period keeps the
  first and is a warning; a cell that is no code is left out and is a warning.
- **SCB flags.** `UnikaRegisterVariabler` states a column's flags by register,
  variant, variable and column name (register names are one-to-one with `RegisterId`);
  they apply to every occurrence of that column, whatever its release (its version range
  is not used), and a column stated twice is flagged if either statement flags it. A
  column is sensitive when it is always or sometimes so (`KansligVariabel`,
  `KansligVariabelIbland`); a stated `0` is a statement, an unstated flag stays unknown.
  `vMonaMetaPlusIdentifieringsvariabler` makes every occurrence of a listed `VarId` an identifier, beside the
  summary's own identifiers. In any provider, a segment is sensitive or an identifier if
  any occurrence covering it says so; under-flagging is the dangerous direction.
  Occurrences that state a flag differently raise one F6 per key. `identifier` is
  information (shown, used for disclosure); it never makes a column a row key ("Row
  keys").
- **SCB `vMPTimeseries` is read in C.** Its rows are series breaks, ends and replacements
  of registers, variants, releases and variables: links and document references, which
  no B table holds. `Entitet` fixes what `ID1` and `ID2` are (`Register` a `RegisterId`,
  `RegisterVariant` a `RegVarID`, `RegisterVersion` a `RegVerID`, `Variabel` a `VarId`,
  `AktuellVariabel` a `CVID`; each row's `Namn` is `ID1`'s name). A `CVID` is joined by
  id to `MonaMetaPlusReg`'s `CVID` column: the rows carrying it are one occurrence
  (several rows differ only in population), one column of one `VarId` in one release
  (`RegVerID`) of one variant (`RegVarID`). The event is on the variable that occurrence
  resolves to, not on every piece of the `VarId` (one `VarId` can be many columns,
  such as STATIV's `BAS`, `BASAlt` and `BAS_BoFar`): the frame endpoint carries the
  occurrence's table, release and column, and the link stage looks it up. A `CVID` no
  row carries, or whose rows are several occurrences, is left out and counted; nothing
  is matched by name. `Tidsseriebrott` is a series break on `ID1`'s
  entity, its text `Beskrivning` unless that only repeats `Namn` (see "Series breaks").
  `Avslutad` is a notice on `ID1`'s entity, `<Handelse>: <Beskrivning>`, never
  published. `Ersätter` (`ID1` takes over from `ID2`)
  and `Ersatt av` (`ID2` from `ID1`) are a `continues` link from the newer entity, and
  come in mirrored pairs the link stage folds into one relation; between releases the
  succession is a notice on the newer one, `continues <older name>`. A `VarId` stands
  for each register that documents it. The config's `[timeseries]` holds this map
  (`cvid = true` marks an entity read by `CVID`); `Population`, `PopContext` and
  `VS_Class` are left out and counted (the one `VS_Class` row, SNI 2002 replacing SNI 92
  from 2003, is the classification book's `succeeds`; a table or variable that changes
  SNI version carries its own break), and `FilID` (a document reference, on every
  row) is left to the documents. A row's `VariabelRegister_Källa` is a `derived_from`
  link to the register of that name.
- **LISA workbook attachments.** SCB `r34` carries the LISA workbook's descriptions,
  sensitivity, lineage and adopted sets as ordinary curation (D-8), converted once from
  a since-deleted `lisa` reader. VarId changes remain distinct identities, and SCB
  labels and definitions stand.
- **Dated ledger anchors.** SCB reuses a column name in one table for different VarIds,
  in turn (`V714_65`: one VarId 2007–2009, another 2014–2016) or at once (`Kolumn2` in
  `Gasföretag` names some 90). A spelling alone then reaches several variables, and the
  first in index order took the id: 5,299 SCB ids reached several variables. An anchor
  now carries a day where its spelling is shared, which keeps source keys out of most
  anchors and survives renumbering. The SCB ledgers (generated from today's
  `<RegisterId>.<VarId>` pins) date an anchor only where another key shares its
  spelling, on the first day its key covers and no rival does (a start of its own period
  or the day after a rival's end). Where no day separates them (spellings shared at
  once, such as the long-format `RadNr` columns), the anchor names the source key
  instead: `<table>: <spelling> # <source key>`. The key suffix is allowed only where
  the spelling is shared in that table, counting every occurrence, placed or not; a
  suffix on an unshared spelling is refused (`ledger-anchor-key-unneeded`), so ledgers
  name keys only where they must. Two ids on one anchor are refused at load
  (`ledger-anchor-shared`) rather than left to key order. Generating the SCB ledgers, a
  pin keyed by column gives way to one keyed by VarId, a pin of a whole VarId to its
  split parts, and pins of different VarIds take the key suffix; 582 pins were left out
  this way. Pins keyed by column whose spelling several keys share are left out. An
  anchor splits at its last `: `, since ten SCB table names contain one. Where a ledger
  variable id equals a table id of its register (two cases: today's catalog kept the
  namespaces apart), the table keeps it.

**Release and verification.**

- **Release diff.** `reg-build diff OLD NEW [--json] [-n N]` compares a current-schema
  NEW with an OLD of the same or an older schema by natural key (pid, table name, meta
  key), never by row id, in eight sections: schema (`sqlite_master`), meta, row counts
  per table, ids (added, removed, kind changed, moved, retired), provider, register
  and set names and descriptions, table names, roles, cadences and spans, per-variable segments, label and
  definition runs, row texts (only where both sides have them), value sets (including shared-hash sentinel changes and the codes
  added and removed where only a segment's value-set hash changed). Findings are not in
  the catalog; compare two builds' `--findings` files for those. Text shows at most `N`
  (default 20) per section; `--json` is complete. Text prints a variable description's
  old and new bodies only where curation wrote both, and otherwise says that it was added,
  removed or changed: a `description-default` one is provider text. Exit 0 when nothing differs, 1 when
  something does (the meta keys `generation_id`, `catalog_version`, `builder_version`
  and `curation_digest` never count, since they differ every release), 2 on a usage or
  IO error, a missing `schema_version`, a NEW not on this build's schema or an OLD on a
  newer one. Across a schema bump the report starts with a cross-schema line
  (`cross_schema` in JSON) and a schema changes section naming each table and column on
  one side only; those are never row-diffed, the other sections read only what both
  sides have, and a query the older schema cannot answer exits 2 as
  `OLD: schema N is not comparable: <error>`. A schema-only difference exits 1. A
  surviving variable id is listed as moved when both occurrence target sets are
  non-empty and no old/new pair shares a table slug and folded spelling with overlapping
  `[start, end)` periods. Explicit table ids are compared by table name; implicit tables
  share their register's id and are excluded. `--holdings` compares two holdings
  catalogs instead (release step 8g), OLD on the same or an older holdings schema with
  the same cross-schema report: held columns by (physical table, column), with orderable
  and per-reason counts and blocked tables as the holdings build reports them ("Orderable
  columns"), changed placements grouped by old and new `table_pid` and
  classed newly placed, folded or renamed, variable or interval changed, or unmapped;
  reader-visible text by kind, keyed by pid and source key and listing keys, never
  bodies; and holdings-notice deltas by code, compared by (code, table and column,
  period).
- **The frame reader.** `frame` reads a directory of frame JSONL files as one input, the
  neutral interchange format that conformance fixtures are written in by hand. The
  reader assigns every locator (file and line) and computes every value-set hash, so a
  line states neither, and an occurrence names its value sets. A value set's `names` are
  the source's version names (v4 D24), which the emitter publishes as `valueset_name`;
  so a fixture's names are published too and must not be read later as source data. It
  also refuses a date that is not a calendar day and a population index the occurrence's
  release does not state, each at its line, since a hand-written frame skips the checks
  a source reader's input has passed.
- **Verification.** `reg-build verify FILE [--previous FILE]` is the single artifact
  check: integrity, the schema's post-write queries (including same-register sets with
  at least two distinct members and live/retired collisions), each value set's items
  hashing to its address, and with `--previous` the id rules against the previous
  release. `emit` runs it on the staged file before replacing the output, so conformance
  and the release skill call the same authority. `reg-build compare FILE --previous FILE`
  is the id rules alone, for release step 8b, whose file `build` or `restamp` has just
  verified in the same job: it verifies nothing, and says so. Within one process a
  catalog is verified once: `holdings` passes its base on as a value only `verify` can
  make. The schema version is
  `reg_core::CATALOG_SCHEMA_VERSION`, stamped into both `meta.schema_version` and
  `PRAGMA user_version`; `verify` requires both to equal it. A previous file with a
  missing or newer schema version is not comparable; an older one is compared while the
  id queries still run on it (a missing table or column refuses as
  `schema N is not comparable: <sqlite error>`), and stdout records the cross-schema
  comparison. The previous release's `meta.catalog_version` must be `X.Y.Z`, each
  part ASCII digits; anything else refuses the comparison. When its major is at least 1,
  removed ids from `ident` or `var_set` must appear with the same kind in
  `ident_retired`, and existing retirements must remain. A published variable id's
  targets are its column-bearing occurrences' (table slug, folded spelling,
  `[start, end)` period) triples. Targets overlap when table and spelling match and
  their periods overlap; matching names in disjoint periods do not preserve identity. An
  explicit table id targets its table name. Implicit tables share their register's id
  and are excluded from the table rule. If an id of the same kind survives, both target
  sets are non-empty, and no old/new targets overlap, `verify --previous` refuses it as
  moved under that same version rule, naming the pid and both target sets; retire that
  id and mint a new one. Otherwise, missing unretired ids, moved ids and removed
  retirements are reported on stdout (a `0.y.z` previous release), one line per id in id
  order with a total count, without refusing. The rule follows the previous release's
  version, whatever the candidate's: a `dev` or 1.0.0 candidate compared with a 0.x
  release is lenient. No
  flag changes this rule; other verification checks still apply. Overlapping targets,
  including growth, are allowed. `diff` lists and counts moved ids in its `ids` section.
  Registers and providers are excluded from this rule.
- **The link stage** (`reg-build/src/link.rs`) only matches endpoints: an endpoint names
  its register by handle or by name (`fold_identity` of the trimmed name, which exactly
  one register must match), then a table, a release or a variable by source key, where a
  split key gives every piece. A reviewed endpoint can instead use the existing
  `var:<local-ledger-slug>` address as its variable key to select exactly that final
  variable, without expanding a reused source key, and a reader that knows the exact
  occurrence (an SCB `CVID`) gives its table, release and column, which select the one
  variable that occurrence resolves to. A `continues` needs one entity of one
  kind at each end, a `derived_from` one object and gives a relation per subject piece,
  and a release end is never a relation (a reader states a succession between releases
  as a notice). A series-break notice becomes a `Break` on each subject entity instead
  (a release end included). Any other notice becomes one finding per subject entity, `S0:source-notice` with
  severity `notice`: an addition to v4 §4.5, which has no source-notice code. A source
  can state successions the catalog cannot hold, so after folding the stage drops them
  as misses rather than let the post-write checks refuse the build: every table
  `continues` of one table on one day (the source names no single successor), then, in
  locator order, each `continues` that closes a cycle. Every miss is one `link:`
  warning, counted as `link_unresolved` in the build report. Name matching is per
  provider (the index key is `(provider, fold(name))`), so a source text naming another
  provider's register never matches and is reported unresolved for D curation: that
  count is not a reader defect. A malformed link or notice (an unknown kind, an endpoint
  without exactly one register reference) is refused at its locator. In frame JSONL a
  link's kind is written `relation`, since the record tag owns `kind`.
- **Documents: `doc.content` (plan decision C-7).** A `pdf` document stores its bytes in
  `doc.content`, which deviates from schema.md. The PDFs' only URL is the mikrometadata
  UI, not the file, so the file download needs the bytes; a `parsed` document has none.
  A CHECK ties `content` to `kind = 'pdf'`, and `verify` re-hashes it against the
  document's content hash. Measured on the six PDFs: 7,884,120 B (5,324,468 B at
  `zstd -19`). The build was 630,218,752 B (112,422,605 B at `-19`, 166,077,411 B at
  `-3`), so with the PDFs the `-19` artifact is about 117.7 MB, past schema §5.2's
  90-115 MB. The Operator ruled on 2026-10-27 to keep `doc.content` in the catalog at
  that size and informed the maintainer. If the maintainer objects, §5.2's sidecar lever
  is the fallback: PDFs outside the database. On 2026-12-08 the maintainer chose to pin
  all 44 of SCB's ULF questionnaires and production documents (58,198,744 B, #2710),
  knowing the cost. These have direct scb.se URLs, but the reader embeds every listed PDF
  the same way, so the download serves the pinned bytes even after SCB moves a file. The
  `-19` artifact grew from 136,833,889 B (0.99.0) to 185,662,802 B.
  Nothing caps the size (a release asset may reach 2 GiB). The cost is each install's
  download and each container bake. The 1 GB server VM is unaffected, since a PDF
  blob is read only when it is downloaded.
- **Documents: metadata and subjects (plan decision C-8).** Document metadata
  (`related_documents.toml`: title, licence, fetched, URL) lives beside the PDFs in the
  inputs repository, pinned like any input. The reader states each subject in source
  coordinates (a register handle or name); the link stage resolves it against the
  published ids. An unresolved subject is a `link:` warning counted as
  `doc_subject_unresolved` in the build report, and the document stays searchable. A
  parsed markdown text is titled by its frontmatter (often a section heading) and names
  the published document it comes from in `document_title`, the sources file's title
  (#2081); a pdf's `document_title` is its own title.
- **Schema addition M2.** `alias_variable` indexes `alias(variable_id)` for the
  variable-to-names direction.
- `search_item` code rows are (code, label) pairs, not (value set, item): `code_text`,
  `label_text`, no `valueset_id` (C-10 ruling: one row per item measured 1.48 GB).
- The builder writes a pair's value sets, those some segment references, to
  `search_code_valueset (item_id, valueset_id)`: the `values?code=` drill-down and the
  hit's `value_set_count` read it by primary key. It replaced an index
  `vs_item_code ON vs_item(code_text, label_text)` over every value set (107 MB at
  0.80.0). Referenced sets hold 90% of `vs_item` rows, so the table keeps 5.4M rows and
  about 59 MB of that (#2335). Packing each code row's value-set ids into one value on
  `search_item` is the next lever if size matters, and packing items into one BLOB per
  value set (schema §5.2, about −65 MB on `vs_item`) another. Reading the pairs from
  `vs_item` without either costs a full scan (about 125 MB) per drill-down.
- **Edition and qualifier are not part of a request.** The primary segments serve every
  order (final over preliminary); the builder stores no selection segments. Naming an
  edition or a qualifier is deferred until curation, so the periods grammar and the
  source stay without them until a use is shown. A day two primary releases share is
  the exception: the source names the releases that serve it (`releases`, "Concurrent
  releases"), and such a day blocks unless it does.
- **Implicit tables are not in `ident`.** A 2-part ref resolves through `ident` to the
  register. Where a table is expected, the table is `tbl WHERE pid = ?`, and the
  implicit table has the register's pid. A 2-part table value naming a register with
  named tables is `table_is_register`, listing the tables.
- **Search ignores diacritics.** The new catalog's `search` indexes fold diacritics
  under `unicode61 remove_diacritics 2` (schema §3.2), so `lan` finds `län` and `lon`
  finds `Lön` (non-Swedish keyboards). The maintainer ruling in #2163 reversed plan
  decision C-9, which kept them. The reader passes `q` to FTS unfolded, so the index
  tokenizer folds query and text alike; pre-folding with
  `reg_core::normalized_search_query` (full case folding, `ß` to `ss`) would miss an
  indexed `ß`.

**What the rebuild is checked against.** Not today's artifact byte for byte. It is
checked against what users see (tables, columns, variables, labels, value sets) and
against random full-register orders, with every difference classified.

## Agent and web interface

**Agents use MCP; HTTP exposes the same operations.** Interactive CLI use is out of
scope: no feature, flag or output exists for it (no text output, prompts, progress or
notebook import). Revisit when a concrete human-facing use appears.

**One operation set, two transports.** Each operation in `reg-catalog` has a name, a
typed parameter object and a typed result. The HTTP routes are generated from those
definitions, and the MCP tool schemas are built from the same utoipa OpenAPI document,
so the transports cannot drift. OpenAPI and MCP `tools/list` are the self-description;
there is no `describe` operation. A former CLI use has a transport: agents call MCP
tools, the Docker bake and the publish workflow use `curl` and a started `serve`, and an
order is `POST /api/project/order` or the `order` tool.

Rules:

- **JSON only, `{data, meta}` on every success**, except raw-bytes downloads (the
  document file), which carry their media type and have a JSON operation for their
  metadata. `meta` is `api_version`, `project_schema_version`, `generation` and
  `catalog_version`, so an agent always knows which catalog answered and which project
  version it admits.
- **Deterministic responses.** `meta` carries no timing; the same request on the same
  catalog returns the same bytes, and goldens compare raw output.
- **A ref is an FQID or a bare name.** A bare name resolves through `ident.pid`, then
  `name_fold` (case-insensitive, `fold_identity`), then `ident_retired`, which answers
  `retired_ref`. A slug matches only where it is also the name. A unique name resolves;
  an ambiguous one returns the candidates with their FQIDs as `ambiguous_ref`, so the
  next call can be exact.
- **`show` plus facet operations.** `show(ref)` returns a summary for any kind; separate
  operations fetch the heavy parts: `segments`, `values`, `graph`, `coverage` and
  `schema`/`diff`.
- **One time filter, `period`**, in `reg-core`'s grammar (`2019`, `2015..2019`,
  `LA2019`, `2019-03`, `2019-01-01..2019-06-30`). `diff` takes `from` and `to` in the
  same grammar.
- **Cursor paging for open-ended lists**: `limit` (default 50) and `cursor`, returning
  `{"items": [...], "next_cursor": ...}`. A list bounded by the request or the entity is
  a plain array. Cursors bind to the generation, so a stale cursor fails loudly. No
  offsets.
  One exception (#2708): `show` pages a register's `variables` (and a table's), a list
  bounded by the entity that the SPA needs whole (it filters a register's client-side);
  ULF alone has over 7,000. With `limit` a provider lists each register briefly (fqid, name, one period
  string, `table_count`, `variable_count`). Over HTTP no `limit` is the whole summary: a
  register's, and a provider's registers with their descriptions, periods and counts.
  The MCP tool sends `limit` 100 when the agent gives none, declared on the parameter
  (`Param::mcp_default`) and
  published as the tool schema's `default`. The operation is one implementation; only
  the absent value differs by transport. `variable_count` gives the whole count.
  A classification's `variables` page the same way, except that without `limit` there
  are none: the site shows a classification's versions and codes, not its users.
- **A fact repeated over an answer's rows is sent once** (an agent pays for every
  byte). A value set's names are in the answer's `value_set_names`, by hash, not on each
  `segments` or `schema` row; a population definition is in `population_definitions`,
  which a release's population points into; `coverage_end_unstated` is one finding per
  source, table and days, its variables in `related_fqids`; and in a table's `show`,
  single days a year apart (registers stated per 31 December) are one `yearly` period.
- **List rows are folded by the server** (maintainer, 2026-12-22; #2555). `rows` at a
  register or provider ref answers each register's variable list as browse draws it: a
  variable set is one row carrying its served members' slugs and names, so a filter can
  match them, and a variable's row carries its years only where another row of the
  register has its name. A provider's `show` counts those rows (`row_count`) and, with
  at most 200 in all, carries them. `rows` is HTTP only: an agent reaches every
  variable through a register's `show` pages or `search`.
- **One parameter per concept and one result shape per operation**, independent of
  result count.
- **Errors** are `{error, meta}` with
  `error = {code, class, message, remediation, fields}`; MCP returns the same document
  as a tool error.
- **A tool answer carries its document twice**, as `structuredContent` and as a text
  block, because Claude Code gives the model the former on success but only the text
  block on an error, and Codex's model writes a script over the whole result that may read
  either (Claude Code 2.1.357, Codex 0.180.0; #3054).
- **Few, coarse MCP tools**, about ten, because every tool's schema occupies agent
  context. Fine-grained HTTP routes map onto the same operations.
- **Catalog selection is configuration**: one catalog per process, chosen at start.

**Curated by default, evidence on request (maintainer, 2026-11-02).** A variable's
`show` summary returns its name, the one optional `description` (curated, else the
default rule's), register, coverage hull (`period`), and its sets (groups) and tags when
it has any. Detailed coverage spans and gaps remain the `coverage` facet; its tables and
column names are `segments` rows. The description combines meaning, measurement and derivation; `texts`,
source spellings and a promoted top-level `definition` are not summary fields.

**One per-period list (maintainer, 2026-11-04).** `segments` is the variable's one list
of table, column name, period and provider wording, which the SPA timeline and MCP both
read; no other operation repeats it. A segment is cut where the provider's wording
changes, so each row carries one `wording`: the latest used occurrence's source
definition and operational definitions in that table over that period, never a curated
correction, except that a curated operational definition stands for the row texts it
replaces ("Row texts"). In a table with parallel files, a file's row takes its own
release's occurrences, never another file's. The definition comes first, then each
operational definition, one per line. A text the definition contains is left out, and the
definition is left out only where every text contains it and one says more. Comparison
collapses whitespace, folds case and ignores trailing Unicode punctuation; displayed
wording stays original. A silent provider has no `wording`. A fact the catalog does not state is absent, never `null`: no type, no value
set, `coded` unknown, and `state` clear (the default) are all left out, which keeps
agent context small. Storage type stays in the catalog (orders use it) and is shown only
when stated.

**A page load is a few requests, not one per row (#2232).** The edge rate-limits every
request, cache hits included, so a view never fans out a read per listed entity. The
root `show` carries each provider's registers (the provider summary's list), so the
browse column is one read. A provider's variables column reads one register's `rows` as it
opens, or the provider's once when its filter is first focused. `segments` at a table ref
with `variable` (up to 200
variables) lists those variables' rows in that table as one list, each row naming its
`variable`, so the project page reads a table's columns in a few requests. `graph` and
`docs_related` at a set ref answer the union of its served members' answers (a member's
own graph is the edges that touch it), so a group page reads each in one request, not
one per member. Each page rebuilds the read's whole row set, so naming many variables trades requests for repeated
work: on a 107-column LISA draft 25 variables a read gives 9 reads building 3,010 rows,
100 gives 9 building 11,812. A table ref without `variable` is refused: a whole table's
list runs to thousands of rows, rebuilt per page. A cursor binds a SHA-256 of the
request's parameters, not the parameters themselves, so naming 200 variables keeps it
short.

**Names next to ids.** A response that refers to a register, table or variable carries
its name next to the FQID, as `show` gives it (a reference row's name over a steward
overlay's), so a reader needs no `show` per id: `search` hits have `name` and
`register_name`, `segments` rows `table_name`, and the `order` and `validate` rows and
findings `table_name`, `variable_name` and `successor_name` (`NamedIssue`). One batched
read per origin names a whole response (`refs::names`), never a read per row. The MONA
order file carries ids only.

`show(ref, evidence=true)` adds `evidence`: provider definition/operational-definition
texts use the same containment rule within each occurrence, then identical normalized
texts are grouped with all their periods, preserving gaps. Each text retains its source
occurrences: labels, units, periods, table, status, source keys and exact spellings.
Where an occurrence has row texts, each is a text of its own, a source carries its row's
unit (one source per unit where only units differ), and the definition is listed once. The
input rows behind an occurrence are build provenance and stay in the build: the catalog
has no `occurrence_locator` table (maintainer 2026-11-06, #2335; about 68 MB at 0.80.0,
read by no curation workflow). Occurrences without either text are kept in
`source_only`. Evidence also includes delivered/curated aliases; applied curation fields
with statement file/line, evidence and caveat; and linked documents. Original provider
text and spelling values are restored from override provenance when a correction exists,
including a source that was silent. Actual description, identity and group/tag statement
locators are included; a ledger id does not acquire an invented statement. Evidence is
never loaded or returned by the default summary. `segments(evidence=true)` remains the
structural segment evidence pathway.

**Hosted MCP.** `serve` exposes the global catalog's `/mcp` at regkit.se, so
agents need no install and no 1.2 GB download. `/mcp` and every POST share one rate
limit per client address, sized for tool calls (`reg-meta/src/limit.rs`). A published
server admits its MCP host (`--public-host`).

**Feedback: one MCP tool and one web form** (#2855, maintainer 2026-12-16; the form,
maintainer 2026-12-17). An agent can send the maintainer a note of at most 2,000
characters about the toolkit with the `feedback` tool, after its user has seen the exact
text and agreed; the tool's description carries that rule, since an agent without the
plugin still reads it. A reader of the web catalog sends the same kind of note with the
form behind "Report a problem" (`frontend/DESIGN.md`, "Report a problem"), at
`POST /api/feedback`: `{message, page, reply_to}`, the page path it was sent from
(required) and an optional address for a reply. The form takes only
`Content-Type: application/json` (`malformed_request` otherwise), and the edge forwards
it only with `Sec-Fetch-Site: same-origin`, so another site's page cannot send a report
in a reader's name. Neither is an operation: they read no catalog and have no
`OpenAPI` entry, and the server keeps nothing. One handler (`reg-meta/src/feedback.rs`)
takes both: it scrubs the text and the page as the usage label's search text is
scrubbed, hands them to the edge as the `x-reg-feedback` response header, a JSON object
(`note`, `page`, `reply_to`), and answers `{data: {received: true}, meta}`; the usage
label is `{"op": "feedback"}`, never the text. The reply address is not scrubbed: it is
the reader's own, given to be answered at, and it goes only into the mail, never into a
log or the label. It must be a plain address (printable ASCII, one `@`, two or more
domain labels with none empty, none of `<>()[]\,;:"`), since the edge writes it as the
mail's `Reply-To`; anything else is `invalid_parameter`. Both are off unless
`serve --feedback` or `REG_META_FEEDBACK=1`, and `context` answers `feedback: true`
only then, so the SPA shows the form only where it is served. The global deployment
sets the flag and its edge mails the header (`reg_webapp/DESIGN.md`, "Feedback
mail"); no steward deployment sets it, since toolkit feedback goes to the toolkit's
maintainer, not to a steward. Two in-memory counters cap the tool and the form at 50
notes a UTC day each across all clients (`feedback_limit`), so web spam cannot use up
the agents' notes; both sit behind the per-address rate limit `/mcp` and the POSTs
share. The form also has a per-address limit of its own, 5 reports an hour
(`rate_limited` with the wait), so one sender cannot use up the form's day; a captcha
waits until abuse shows (maintainer, 2026-12-17).


**Hosted MCP has no webapp handoff** (maintainer, 2026-10-20, #1709). The global server
carries no holdings, which a steward deployment serves (`--catalog <steward>`,
"Holdings"); `show`'s root names no webapp. The `order` tool stays: researchers describe
data they already hold on MONA as a `project_data.json`, and it returns the logical
order.

## A provider-neutral substrate

The catalog is the identifier and object-model substrate every downstream artifact
references: `project_data.json`, the HTTP API and MCP tools, the logical order. Their
contract is only as stable as the identifier scheme, so the model is built to outlast
any one provider's vocabulary.

Universal column names (`name`, `description`, `data_type`, ...) carry provider-native
string values verbatim: SCB's `registernamn` for LISA stays under `register.name`
exactly as published, because that is what a provider's intake form expects. The schema
has no provider-specific tables (no `scb_*`, no `sos_*`). Provider variation shows only
as fill rate on the universal columns. Provider-specific parsing lives in the build;
readers see one shape and need no provider conditionals. The provider is a queryable
attribute, not a code path.

An earlier scheme baked SCB's CSV vocabulary and yearly cadence into the model, which
broke when Socialstyrelsen and Försäkringskassan arrived. The v4 model removes those
assumptions: registers own tables, variables are register-scoped, a variable's history
is its segments (one form of the variable in one table over a period), and ids have no
variant or period slot. The relations between entities (`relation`) are rows of their
own, the notices and review items are the build's findings output (never published;
series breaks are published, see "Series breaks"), and
build-time resolution normalizes provider oddities into the universal shape.

## FQID grammar

Every entity has a fully qualified identifier: a `/`-separated string whose kind follows
from its segment count and the leading `class/` or `set/` namespace. `reg-core` owns the
grammar (`grammar.rs`, oracle `conformance/cases/grammar/`); the catalog assigns the ids
(ledgers under `curation/`) and resolves a ref to an entity.

  | Kind                   | Public id                                                                         |
  | ---------------------- | --------------------------------------------------------------------------------- |
  | provider               | `<provider>`                                                                      |
  | register               | `<provider>/<register>`                                                           |
  | table or variable      | `<provider>/<register>/<slug>`; an implicit table uses its register's two-part id |
  | classification family  | `class/<family>`                                                                  |
  | classification version | `class/<family>/<version>`                                                        |
  | set                    | `set/<provider>/<register>/<slug>`                                                |

- `class` is reserved as a slug everywhere. `set` and `group` are reserved only as
  leading provider segments; they remain valid register and final slugs. The set
  namespace's provider obeys the same provider restrictions. The builder refuses a
  reserved provider in the manifest or source frame with located `provider-reserved`. A
  plain three-part ref never addresses a set, even when its final slug matches a set's
  slug. Set refs are presentation addresses, never project bindings, source tables or
  relation endpoints.
- A slash-separated ref is checked against this grammar before exact lookup. The leading
  `set/` namespace resolves only a set. Malformed set refs are `invalid_ref`; a
  well-formed absent set is `not_found`. Exact lookup cannot reinterpret the kind. Sets
  resolve only by their namespaced id: bare-name lookup excludes sets, so a same-slug
  set never makes an ordinary variable's bare name ambiguous. Bare `set` is an ordinary
  name and may resolve a variable; only leading `set/` selects the set namespace.
- A slug is lowercase ASCII kebab-case, `^[a-z](?:-?[a-z0-9])*$`; a class version may
  start with a digit.
- Time is context, not identity: no id has a period slot. The period grammar is `YYYY`,
  `YYYY-MM`, `YYYY-MM-DD`, `HTYYYY`/`VTYYYY`, `LAYYYY` (July of `YYYY` through June of
  the next year), `YYYY-Q[1-4]`, `YYYY-H[12]`, years 1900–2099, plus a `from..to` range.
  Each value has exactly one spelling.
- HTTP routes put the operation before the ref (`/api/segments/{ref}`), so no slug can
  shadow a route.

## Artifact admission

A server or MCP process serves one artifact, chosen at start with `--db DIR` (the file
is `DIR/reg_meta.db`, documents included). Admission is exact: `meta.schema_version`
equals `reg_core::CATALOG_SCHEMA_VERSION`, every required `meta` key is present and
`generation_id` is 64 lowercase hex digits. Anything else is `schema_incompatible`
(`schema_version` is the file's value, or `null`), and the process fails before serving,
with no fallback. The file is opened read-only and `immutable=1`: published files are
replaced by rename, never changed in place. There is no read scope and no second
database. A project is the user's file: the server stores none and checks one only when
it is posted to `validate` or `order`. Holdings are a second, optional database admitted
with `--catalog <steward>` ("Holdings").

## The logical order

`order` runs the order check of design v4 §9 on a 10.1.0 project and returns the logical
order of schema §2.3 as `data`, or the error `order_blocked`. `validate` runs the same
check and returns the same findings as issues. Both transports call the one
implementation in `reg-catalog`, which is what makes their results identical, except
for one note only a successful `order` adds: `sensitive_variables` (below). The check
is written over the v4 catalog (the `r-order-check` PR), not ported from the 4.0.0
physical-order logic, which v5 deletes.

The logical order says what is ordered, never in which files. It stops at the catalog:
physical files, partitions, row filters, file names, the manifest download and the
extract format are the holdings layer's, and the physical manifest is built from the
holdings (`reg-catalog/src/ops/order/materialize.rs`). Nothing in the result names a
steward.

**Shape.** `shape.LogicalOrder` in `conformance/api/operations.toml` is the field list.
In short: `catalog` and `project` identify the generation and the project (with
`project_hash`); `entries` are per source, per binding in declaration order, then by
period start; `row_keys` are per source and period start; `clips` record every
availability clip, also when nothing blocks; `findings` are the non-blocking ones
(warnings and infos), as `NamedIssue`. Every table and variable id in a row has its name
beside it ("Names next to ids"). Periods are half-open ISO-day intervals, with `null`
for the open sentinels; a timeless table has `{start: null, end: null}`.

- An **entry** is one merged segment of one binding in one table. With a table
  succession (`continues` between tables) each day goes to the table whose `at_start`
  window holds it, so one binding can give entries in two tables. Adjacent segments
  merge when their spelling, type and value set agree (design §4.6), so a flag-only
  boundary does not split an entry.
- **`row_keys`** are the table's row-key segments (curated `row_key`, "Row keys") over
  the period; a steward's are its declared `[[table.key]]` components instead. A row key
  that no binding orders still appears there; it is not an entry. This is where a panel
  gets its keys, since the document names none. Since every order carries its row keys,
  an ambiguous row-key segment over the period blocks (`ambiguous_window`, located at
  the source) even when no binding names it.
- A blocked order is `order_blocked`, with every finding at once and nothing partial;
  the blocking ones have level `error`.

**Findings.** Errors block: `fqid_unresolved`, `table_is_register`, `retired_ref`,
`variable_not_in_table`, `outside_availability`, `ambiguous_window`,
`release_ambiguous` (a requested day two primary releases of a serving table share and
the source names none of, located at the source), `release_unresolved` and
`release_outside_period` (a named release the table lacks or that has no requested day,
located at the name), `classification_incompatible`, `period_default_on_dated_table`,
`period_on_timeless_table`, `period_not_orderable` and `project_empty` (no sources; a
whole-project finding) and `source_outside_window` (a dated source period wholly outside
the study window). Warnings and infos do not: `classification_version_ambiguous`,
`preliminary_data` (a window only a preliminary release covers; final wins where both
exist), `edition_disagreement`, `variable_replaced`, `period_clipped`, `form_change`,
`table_succession_undated`, `coverage_end_unstated`, `binding_type_differs`,
`series_break`, `variable_absent_from_files`, `row_key_undeclared` and
`sensitive_variables`. The last two describe the file rather than a fault in the
project, so only a successful `order` gives them, after the check's findings:
`row_key_undeclared` is an info per source and table that the order draws entries from
but carries no row key for (maintainer ruling 2026-11-14), and
`sensitive_variables` one info on every order. Each is an `Issue` whose `path`
points at the source, binding or panel and whose `source`, `variable`, `table` and
`period` say what it is about (`null` for a whole-project finding). The conditions are
the order check's to state in its own tests; the rules that shape them:

- A retired id reports "retired in <version>" and names no successor; no operation
  follows `ident_retired`.
- `variable_replaced` reports an incoming `continues` edge. By default it is a warning
  and the edge is not followed. Opt-in refusal can raise it to an error (below).
- Design §9 blocks only the `ambiguous` window kind. A preliminary segment orders with a
  warning (selecting an edition is deferred until curation), and two class versions on
  one day that the binding does not pin are a warning.
- `classification_version_ambiguous` warns when two served pieces of an unpinned binding
  carry different class versions on the same day, one finding per run of such days, with
  those days as its period. Versions that follow each other in time give no finding from
  this check (maintainer ruling 2026-11-20, #2602: a pin there would drop the other
  years): each entry names its version, and `form_change` reports the codes changing.
  The message does not advise a pin. `classification_incompatible` blocks at the binding's
  `classification` field when the pinned version has no compatible curated windows. A
  pin preserves `ambiguous_window` refusals, including ambiguous segments that state no
  version; it cannot turn them into coverage clips.
- Days only a version the pin leaves out has (another version, or none) are a
  `period_clipped` naming the pin, however few: the year rule below does not hide them,
  because the catalog has the data and the order drops it. `clips` leaves them out, on a
  steward's server too. So does a named release that loses a shared day the other one
  still delivers. A day with no data under any version is judged and worded as if there
  were no pin. A range the pin empties blocks (`outside_availability`), naming it. The
  finding says those days are not ordered, never that they will not arrive: a file of a
  steward's order may hold them.
- The provider's sensitive and identifier flags are variable facts (`segments`, `show`),
  not per-window findings: neither is something to fix in the file (maintainer ruling
  2026-11-13, a trial project's feedback). Every successful `order` (not `validate`,
  not `materialize_order`) adds one info, `sensitive_variables`, at path `""` with
  every coordinate `null`, in two sentences: the catalog's marking is incomplete, so
  check every ordered variable, with each variable some ordered entry flags sensitive
  once and the tables it comes from ("none of them" without one); and research on
  sensitive personal data needs Etikprövningsmyndigheten's approval. It does not say
  that this project needs it. It is given without marks too because a missing flag is
  not "not sensitive": no Socialstyrelsen source states one, so an order of diagnoses
  was silent and the note read as a complete list (newcomer walk, 2026-12-24). It
  comes last, after the sorted findings. On a steward server an entry cut to its
  delivered days keeps its flag, so a variable flagged only in undelivered days is
  still listed. The flag means "always or sometimes", and the catalog states no
  category, so the note says "possibly" and names none.
- `edition_disagreement` is an info: F7 marks the whole release, so it over-reports, and
  a source cannot choose an edition. A year only a preliminary release covers is
  `preliminary_data`, a warning.
- `form_change` names what changes at each boundary in plain words: the column name, the
  type, or the codes (a different value set). A type stated on one side only reads
  as stated or not stated from that day, not as a change from "not stated": "From 2016,
  the type is stated (text).", "From 2019, the type is not stated." (#2603). With
  concurrent named releases each release's time line is read on its own: a change that
  another time line through that day does not make names its releases ("From 2004, in
  the release "2004 - 2005", the column name changes from B to A."), and one they all
  make reads plain (#2614).
- Variables are register-scoped, so members of different registers never share a row-key
  variable. Which keys join is the researcher's call; the catalog stores no identifier
  kind, so the order check does not compare panel members' keys.
- A request partly outside availability is a clip (`period_clipped`), never silent and
  never an error. Only availability empty across the whole request blocks. A gap inside
  a calendar year the request covers whole and the binding delivers on some day is not
  reported, by the logical check or the holdings stage (no `period_clipped`, no
  `coverage_gap`, no clip when nothing else is missing): that year reads as delivered,
  and no whole year fills the gap (frontend DESIGN.md → Time, #2389; #2409). A steward
  order still lists only the delivered days as entries. The year is the request's unit:
  a school year when every requested span starts and ends on 1 July, else a calendar
  year. A unit the request covers whole that nothing delivers is reported whole, so a
  missing 31 December snapshot names its year, not its day. A clip's `ordered` is its
  `requested` less the reported gaps, so `requested` less `ordered` names exactly the
  units the findings report (#2392; maintainer, PR #2389, 2026-11-10: the server fixes
  the gaps). One such gap is named, without changing the clip or the entries: where it
  is whole delivered files (primary releases of a serving table, read on the days the
  source selects them, that the variable has no segment in, such as three of four
  quarterly files), `variable_absent_from_files` is one info per table and requested
  year naming those files' periods, judged against the whole binding's clips (a followed
  binding's too, after its hops); a file
  crossing a year boundary counts in each year it misses (COS ruling 2026-11-20,
  #2603). A file's period is named less the days the order delivers from another file
  or table, so a file overlapping one that has the variable names only the days nothing
  delivers, and overlapping periods read as one (#2617). A followed binding reads each hop's files through that hop: the
  days past a variable's end before its successor starts are the earlier hop's, in its
  tables; outside the source's chain a successor's table serves from its first to its
  last segment day, the table of its last day on through the hop's last requested day. A day of a later hop with no
  successor segment still blocks (`outside_availability`), and the info names its file
  (#2613). A gap inside a file, or where no file is delivered, still gives nothing.
- A `period_clipped` names another variable that has data in a serving table on the
  clipped days when the catalog links the two: a `continues` edge either way, or the
  same delivered column (the folded column name) in that table. Each is named with the
  days the order would read it there (`served`: release selection and shadowing), which
  may be only part of the clip; a named release's own clip names those in that release.
  The finding lists their fqids in `related_fqids`, so a reader resolves their names
  as it does `variable`'s (#2616).
  Nothing is guessed from similar names (COS ruling 2026-11-20, #2603). A followed
  binding (`follow_successor`) rebuilds its clips over the whole chain and names none,
  and a steward's server names none: what a steward holds is decided per database and
  release by the holdings stage, which this check does not repeat. The holdings stage
  drops a `variable_absent_from_files` for a year it clips whole.
- Finding messages write their days in plain words at their grain: `2019`, `2018 to
  2019`, school years as `2004/2005`, months for a part year (`July to December 2018`),
  else days; an open end as `2019 onwards` or `every year through 2019`, and "any
  year" where a message says the days have no data (#2415). The `period` field carries
  the exact days.
- A table succession with no `at` is not followed: the check returns
  `table_succession_undated` naming the successor and clips the rest. No day is inferred
  from coverage (v4 §2.1); D's `link … at` supplies the day.
- `binding_type_differs` is a warning, one per entry whose catalog type is known and is
  not the binding's `type` override, at the binding over the entry's period; the message
  names both types (#2071, maintainer G10). It signals a catalog to fix: the entry keeps
  the catalog type. An unknown catalog type is what the override fills, so it gets none.
  On a steward server the holdings stage drops it where every steward column holding
  those days is stored in the override's family (`manifest::StorageFamily`, the same
  families the holdings build compares storage by), since the researcher then describes
  the real file (G14).

### A clear order

Catalog (illustrative): table `scb/lisa/individ` with yearly spans 2003 onward. Variable
`scb/lisa/dispink` has two segments: `DispInk` over `[2003-01-01, 2004-01-01)`, then
`DispInk04` from 2004, both `int`. Variable `scb/lisa/sun2000niva` starts in 2004.
`scb/lisa/lopnr` is the row key throughout.

Request: source `lisa`, table `scb/lisa/individ`, period `2003..2006`, binding `dispink`
and `sun2000niva`.

```json
{
  "data": {
    "catalog": {"generation_id": "9f2c…", "catalog_version": "0.65.0", "schema_version": "4"},
    "project": {"name": "income-panel", "schema_version": "10.1.0",
                "regkit_version": "0.65.0", "project_hash": "51ab…"},
    "entries": [
      {"source": "lisa", "binding": 0, "provider": "scb", "register": "scb/lisa",
       "table": "scb/lisa/individ", "table_name": "Individer",
       "variable": "scb/lisa/dispink", "variable_name": "Disponibel inkomst",
       "display_name": null,
       "period": {"start": "2003-01-01", "end": "2004-01-01"},
       "spelling": "DispInk", "type": "integer", "length": 8, "value_set": null,
       "classification": null},
      {"source": "lisa", "binding": 0, "provider": "scb", "register": "scb/lisa",
       "table": "scb/lisa/individ", "table_name": "Individer",
       "variable": "scb/lisa/dispink", "variable_name": "Disponibel inkomst",
       "display_name": null,
       "period": {"start": "2004-01-01", "end": "2007-01-01"},
       "spelling": "DispInk04", "type": "integer", "length": 8, "value_set": null,
       "classification": null},
      {"source": "lisa", "binding": 1, "provider": "scb", "register": "scb/lisa",
       "table": "scb/lisa/individ", "table_name": "Individer",
       "variable": "scb/lisa/sun2000niva", "variable_name": "Utbildningsnivå",
       "display_name": null,
       "period": {"start": "2004-01-01", "end": "2007-01-01"},
       "spelling": "Sun2000niva", "type": "text", "length": 3,
       "value_set": {"hash": "c41e…", "n_items": 31}, "classification": null}
    ],
    "row_keys": [
      {"source": "lisa", "table": "scb/lisa/individ", "table_name": "Individer",
       "period": {"start": "2003-01-01", "end": "2007-01-01"},
       "columns": [{"variable": "scb/lisa/lopnr", "variable_name": "Löpnummer",
                    "spelling": "LopNr"}]}
    ],
    "manual": [],
    "clips": [
      {"source": "lisa", "variable": "scb/lisa/sun2000niva",
       "variable_name": "Utbildningsnivå",
       "requested": [{"start": "2003-01-01", "end": "2007-01-01"}],
       "ordered": [{"start": "2004-01-01", "end": "2007-01-01"}]}
    ],
    "findings": [
      {"level": "info", "code": "period_clipped", "path": "/sources/0/bindings/1",
       "message": "There is no data on scb/lisa/sun2000niva in scb/lisa/individ for 2003.
                  That part of the period will not be delivered.",
       "source": "lisa", "variable": "scb/lisa/sun2000niva", "table": "scb/lisa/individ",
       "period": {"start": "2003-01-01", "end": "2004-01-01"}, "successor_fqid": null,
       "variable_name": "Utbildningsnivå", "table_name": "Individer", "successor_name": null},
      {"level": "info", "code": "form_change", "path": "/sources/0/bindings/0",
       "message": "scb/lisa/dispink changes form. From 2004, the column name changes from
                  DispInk to DispInk04.",
       "source": "lisa", "variable": "scb/lisa/dispink", "table": "scb/lisa/individ",
       "period": {"start": "2003-01-01", "end": "2007-01-01"}, "successor_fqid": null,
       "variable_name": "Disponibel inkomst", "table_name": "Individer", "successor_name": null}
    ]
  },
  "meta": {"api_version": "8.0.0", "project_schema_version": "10.1.0", "generation": "9f2c…", "catalog_version": "0.65.0"}
}
```

### A blocked order

Catalog (illustrative): in `scb/lisa/individ`, two variables claim the folded spelling
`kommun` over 2019 and no neighbouring release or curation settles which, so both
segments are `ambiguous` there. `scb/lisa/dispink` for 2020
is delivered only by a `preliminary` release.

Request: source `lisa`, period `2018..2020`, bindings `kommun` and `dispink`.

```json
{
  "error": {
    "code": "order_blocked",
    "class": "order_blocked",
    "message": "the order is blocked by 1 finding",
    "remediation": "Narrow the period around the blocked windows; an ambiguous window needs curation.",
    "fields": {
      "findings": [
        {"level": "error", "code": "ambiguous_window", "path": "/sources/0/bindings/0",
         "message": "scb/lisa/kommun shares its column with another variable in scb/lisa/individ for 2019; pick a shorter period or ask the maintainer",
         "source": "lisa", "variable": "scb/lisa/kommun", "table": "scb/lisa/individ",
         "period": {"start": "2019-01-01", "end": "2020-01-01"}, "successor_fqid": null,
         "variable_name": "Kommun", "table_name": "Individer", "successor_name": null}
      ]
    }
  },
  "meta": {"api_version": "8.0.0", "project_schema_version": "10.1.0", "generation": "9f2c…", "catalog_version": "0.65.0"}
}
```

The 2020 window of `dispink` does not block: it orders, with the warning
`preliminary_data` (no final release covers it). The finding stays until curation
resolves the ambiguity; narrowing the period to 2018 alone also clears it.

## Holdings

Holdings describe possession and delivery topology. They are a separate compilation
layer after the published catalog, reading its public table and variable ids. They do
not change provider identity, segment validity or classification applicability. This
boundary and the absence of a catalog series entity are settled maintainer decisions;
see also "Value sets, populations and series" above. The decisions below include the
maintainer 2026-10-29 rulings and the Operator decision on pre-2018 current coding
derived from them. No open design questions remain.

### Three questions, three scopes

The **reference** scope answers what the providers document. The **steward** scope
answers what this steward physically holds, including accounted but unmapped columns.
The **project** scope answers what a project actually received, described by its own
file/column inventory. Research intent in `project_data.json` and a materialized order
are not evidence that delivery occurred. These are distinct inputs, not three filters on
the logical selection (clean-room design §1 and §13 D7).

A project may order through a steward or directly from providers. `owner.kind` reserves
`steward|project` with an explicit id in the holdings schema; this is not a programme
entity. E implements steward holdings only. Project loading, `scope=project` and
project-inventory mocks are **deferred** until a real metadata-only received-file
inventory supplies an input contract. They are not needed for E's exit. A request or
materialized plan is never substituted for that inventory. Clean-room §1's project scope
remains a domain requirement, not a claim that this path ships in E.

The published catalog and a holdings database remain separate (schema-v3, prefatory
maintainer rulings; clean-room design §0 and §13 D7). The reader opens their pinned pair
read-only. Reference browsing uses the catalog alone.

**A steward deployment serves its holdings only (maintainer, 2026-11-04):** "everything
shown is held, everything held is shown." There is no scope parameter. A register,
table, variable or provider with no accepted placement is `not_found` by ref
(`Catalog::connect_for_ref`, `serves`) and is left out of every list, except a held table
no order can draw on yet (see "Held tables that cannot be ordered"): `show`'s children
and set members (a set's own page included), `schema` and `diff` lines, search hits
(filtered by public id and the requested interval before ranking, counts and
pagination), and graph neighbours. A set is served only while two or more of its members
are held (maintainer 2026-11-11, #2410: "Groups where only a single member is held? …
they should read as the plain variable instead"): a set of one held member is
`not_found` by ref and absent from its register's `sets` and its member's `sets`, so the
member reads as a plain variable. Classifications, value sets, codes and documents are
shared and always served. Every `period` and a table's `spans` are the years held, and
`coverage` reports them per table; a table's releases are the provider's and are left
out. `segments` rows are the accepted placements: the held column name, the `file` it is
held in and the years held, with the form of the catalog segments they overlap in either
origin (preferring the same column name among those); held years no segment covers state
only the role. The reference periods, gaps and releases are not the steward's and are
not served. Cursors bind both generations. Neither an alias, a successor nor equivalence
grants possession. Base-only `order`/`validate` use the published reference catalog
(§9). In steward mode, those same functions read a composed semantic view including the
steward provider definitions and slot variables (maintainer 2026-10-29): the answer may
include steward-specific slot variables and pre-2018 delivery codings absent from the
base. That is an explicit mode divergence, not a claim of identical base-only answers.
The implementation of the logical check is shared; physical mapping then adds possession
restrictions. Its provenance names both generations and the selected semantic mode.

An open provider end stays open and keeps its `coverage_end_unstated` notice. A finite
received-file inventory bounds possession independently; it does not close the
provider's segment or infer an unobserved later delivery (clean-room §2.1 and §15, "Open
ends"). A holdings refresh can therefore change physical clips without changing the
logical order's reference availability.

For example, the checked-in SWECOV definition for `SWECOV_SOS_SV` names the provider
table `sos/par/par-sv`, a physical span 2005–2023 and the row-period column `AR`.
Reference coverage of a variable before 2005 does not make those years held. A project
selecting 2019–2020 yields the held columns and one pooled physical file, filtered on
`AR`; it does not yield two artificial annual files. Existing target variable ids are
resolved against the pinned D catalog, not copied from legacy `representation` fields.

### Inputs and ownership

**Steward repository (maintainer 2026-10-29).** Everything SWECOV-specific lives in a
new dedicated SWECOV repository, including the steward definition, scope, branding,
series/mappings, slot definitions, its own provider definitions and private inputs. The
maintainer creates the GitHub repository; **e-repo** prepares its layout and exact
commit pin before e-holdings. Its access controls must protect the private inputs;
public metadata definitions do not authorize publishing private source files.

The toolkit contains only generic compilation and serving code; it pins no steward. The
steward repository pins a toolkit release instead and builds its holdings from its
own checkout (maintainer 2026-11-04): `reg-build holdings` records the checkout's
`origin` as `<host>/<owner>/<repo>` (scheme, user, port and `.git` dropped, lower-cased,
so HTTPS and SSH clones pin alike; a local path or bare name is refused), its `HEAD`
commit and the `--config` path as the steward pin, and refuses a dirty tree, untracked
files included. The dedicated repo's `steward.toml` declares owner id, scope,
presentation paths, reader/input roles and semantic curation root. Use `scope.toml`,
`branding/` (`steward.json`, logo), `curation/registers/` (normal ledgers and
statements, including slots), `curation/readers/`, and `inputs/` (the storage
export, provider source TOML/converted transcription CSV, inventory and legacy slug
evidence). Pin selected delivery-document evidence there too, retaining originals
privately. Reuse the catalog input-pin discipline: verify the declared paths/hashes in
the clean checkout; no implicit latest branch or neighbouring inputs. The compiled
holdings file carries presentation/config data needed at runtime; serving never checks
out that repo or parses its TOML. `context` serves only what the site shows: the
steward's presentation and logo, the server version and the period span. In steward mode
the span is the hull of the placements, not of the reference registers (which cover
years the steward does not hold); outside it, the hull of the registers. A timeless
period (both bounds open) is left out, so one timeless table cannot take the study-years
slider's bounds; an ongoing register still leaves the end open. Dropping whole periods,
not single open bounds, keeps the hull ordered. A hull open at both ends (one period
open at the start, another at the end) has no span either.

The 27 SWECOV-only providers are public in a legal sense but **must not enter the global
catalog**. Their normal semantic tables live in the holdings file's supplemental part,
built from this repo. This differs from reviewed SWECOV-generated knowledge about
providers already in the global catalog: that remains eligible for global curation under
the existing ruling. Delivery-only wide slots are separate steward variables, with
reviewed per-column routes; existing interval-valid D variables still win. Supplemental
search exposes a separately labelled steward result group with its own FTS ranking,
counts and cursor, alongside the reference group; independent bm25 ranks are never
merged.

A second steward such as IFAU needs its own pinned repo/config, owner id, scope,
branding, logical definitions/ledgers, mappings and a metadata-only storage export,
then a holdings asset paired with the base catalog. The same compiler and
`reg-meta serve --catalog <steward>` select it without SWECOV branches. Serving that
second steward's webapp and steward-specific MCP is later, not E; E establishes the
data/config contract, not a second deployment.

`reg-build holdings --report FILE` forwards the ordinary supplemental build report,
including located release refusals; it does not admit a refused artifact. Reports and
holdings outputs cannot overwrite the reference catalog.

The compiler has explicit paths and pins; it reads no neighbouring files implicitly.

**History: the SWECOV conversion (e-holdings).** The SWECOV inputs were converted once
from the legacy steward tree and the private inputs repository's `swecov/` subtree into
the dedicated steward repository: the physical census, the storage export, 28 legacy
provider TOML files (converted to transcription CSV, read by
`reg-readers/src/transcription.rs`), the generated placement inventory, 55 legacy slug
pin files (converted to `ids.toml` ledgers) and selected delivery-document evidence.
Every legacy mapping was converted, dropped with a reason, or refused at its source.
Missing targets were retargeted to existing ids with evidence, minted as steward-only
definitions or slots, corrected through reviewed global curation, or held or unmapped
with a reason. The legacy paths survive in `steward.toml` only as conversion provenance;
the compiler never reads them. The physical census converted then was retired for the
storage export alone in #2548 (see "Physical possession").

The 27 providers absent from the reference catalog have legally public definitions but
no global-catalog home (maintainer 2026-10-29): they live in the holdings file's
supplemental semantic part. The private storage export, inventory and original
documents are not published; release assets include only admitted metadata and safe
source locators. One generic holdings compiler reads the authored definitions and the
storage export directly. There is no generate-then-reparse inventory stage and no steward-specific
code.

The ordinary catalog pipeline handles missing logical facts before holdings compile:
`reg-readers` → `reg-frame` → `reg-resolve` → `reg-build` emission. Existing-provider
corrections use ordinary `assert`/`set` statements and reviewed global curation;
delivery facts about existing global providers, including evidenced `*-enligt-leverans`
definitions, use that same global curation home. Facts specific to the 27 SWECOV-only
providers stay supplemental, as do the adopted steward slots. Genuinely new
steward-owned shapes get explicit normal ids in the dedicated repo and supplemental
semantic tables, including delivery-only slots (maintainer 2026-10-29). Pre-2018 current
coding uses ordinary steward coding-table definitions as decided below. No route
silently changes a variable's register; physical locations and possession remain
holdings facts; evidenced logical provider occurrences may enter global curation under
S3. There is no physical-table record in the catalog's `reg-frame::Record`: its `Table`
means a logical row shape and its `Release` a stated provider delivery.

No new crate is needed for the physical layer. Pure serialized holdings/order types live
in `reg-core`; format readers in `reg-readers`; compilation and SQLite emission in
`reg-build/src/holdings/`; queries in `reg-catalog/src/holdings.rs` and materialization
in `reg-catalog/src/ops/order/materialize.rs`. The latter consumes the existing order
check. Normal catalog curation stays in
`curation/registers/<provider>/<register>/ids.toml`, `curation.toml` and
`curation.lock`. Steward topology is data, with a closed schema, source locations and
exact pins, not another catalog statement language. Provider and format names remain
confined to readers/configuration, as for the catalog builder.

### Routing and auto-mapping

Each physical table in the steward's `inputs.holdings` topology lists its default
current `table_pid`s (`table_pids`) in its named source register; `series/*.toml` is
conversion evidence, not read by the compiler. The one-shot conversion resolved old
`register` + `variants` through D's `[tables]` ledger using source table handles, never
by copying an old slug. `bu_insats_pnrq0` already routes to `sos/bu/bu-insats-pnrq0`; an
implicit logical table uses its register pid.

A reviewed per-column `table_pid`/`variable_pid` override may route a received slot to a
different explicitly declared register. With the adopted steward slot model (maintainer
2026-10-29), SV's default remains `sos/par`, while a missing diagnosis slot may target
`swecov/par-sv-slots`; that column does not inherit the default's register restriction.
Its target register/table must exist in the holdings file's supplemental semantic part,
the variable must belong there, and evidence must explain the cross-register route. The
same mechanism covers positional `kva_typ` steward slots, without requiring a separate
long kva-typ concept. No new register is introduced by a route alone. Missing target
routes are `holdings_table_route_unresolved`, not a fallback to the whole register;
member tables may narrow the default list.

The generic compiler does the following against the exact catalog/semantic-view pin:

1. Apply table dispositions and explicit column `unmap`/`hold` decisions first. A hold
   carries a reason and follow-up issue; an unmap is permanent. Neither becomes an
   unresolved auto-map candidate. Stale decisions naming absent physical columns refuse.
2. Per routed logical table, match the physical column to documented spellings using
   reader-side trimming followed by `reg-core::fold_identity` (Unicode `to_lowercase()`
   only, no trim or normalization in that function; D12). Only reader-configured renames
   and rewrites may precede the fold (see "Holdings reader renames and rewrites"): carry
   the old `^P1105_LopNr_` key-prefix rewrite explicitly into the holdings reader config,
   with its source evidence. Do not add fuzzy matching, label matching or
   provider-specific branches in resolve. An explicit reviewed mapping may supply a
   different physical/logical header association. A spelling must match documentation at
   the owed interval, not merely somewhere in history. Spellings are candidate evidence,
   never part of the compiled logical key.
3. Normalize each physical edition through the existing period grammar. A plain mapping
   owes the physical table's complete served interval set; a column window owes its
   stated subset; a positional or temporal slot owes the whole table interval (a
   year/month index is topology, checked for form only, as `CIS2006.emp04` below).
   School-year/term periods are spelled in the authored `delivery` with the period
   grammar; the legacy `edition_spelling` anchors (`spring`: year Y → LA(Y−1); `autumn`:
   Y → LAY; `vt`/`ht`: VTY/HTY) were converted into it. Point-status `2015-12-31`
   remains a one-day interval, not an invented year. Timeless can match only timeless.
   Intersect the delivered interval set with that variable's documented orderable
   clear/preliminary coverage in the routed table. Emit the nonempty intersection
   deterministically, with `period_clipped` notice carrying requested, documented and
   admitted intervals; a partial overlap is not a publication refusal. Authored column
   windows override the inferred reach and must validate as authored; they are not
   silently rewritten by this automatic clipping rule. Carried keys serve no ordered
   cell but must be evidenced row keys inside the file's reach. Current coding before
   2018 remains the open coding question, never a generic warning-shaped coverage
   extension. Preserve final preference and `preliminary_data`; ambiguous windows remain
   blocked.
4. Keep distinct rival owners ambiguous. The same `variable_pid` reached through two
   explicitly routed tables is one owner, grouped by variable identity within each table
   coordinate; it yields two valid placements, not two rival variables. Different
   variable ids claiming the same folded column in one routed table/window remain
   `ambiguous_delivered_owners`: a publish-time notice/worklist row with no orderable
   placement over the contested interval (Operator F2). The notice records its rival
   `(table_pid, variable_pid)` pairs (`holding_notice_candidate`), so the contested cell
   stays linked to its variables even where no placement of them survives. Do not select
   by longest coverage, first id or label. Uncontested intervals remain independently
   eligible. An explicit reviewed column `mapping` (`table_pid`, `variable_pid`,
   optional `delivery` window) names an evidence-backed variable and replaces automatic
   matching for that column; it cannot clear an ambiguous catalog segment.
   Partition/projection and duplicate placement checks still apply after owner grouping.
   A mapping may omit `table_pid` (see "Steward-derived tables" below).
5. Emit keys `(table_pid, variable_pid, interval)` pointing to the literal physical
   column. An unmatched or empty-intersection column is retained with a
   `mapping_missing` notice and worklist row, without an orderable mapping. It does
   **not** block publication or require an invented unmap reason.
   `ambiguous_delivered_owners` is likewise a notice with no contested placement, not
   one of the refusal codes below. Explicit hold/unmap decisions retain their own
   reasons. Every held column must still be accounted in the artifact. Invalid
   authored routes/targets/windows, unaccounted held columns and illegal duplicate
   placements remain located refusals (`holdings_table_route_unresolved`,
   `stale_declared_mapping_target`, `inventory_window_invalid`,
   `inventory_cell_conflict`). At request time, a missing placement is
   `mapping_missing`, an uncovered requested remainder `coverage_gap`, and a request
   outside an authored column window `column_window_unavailable`, inside
   `order_blocked`.

The standing target is every held column orderable (maintainer, 2026-10-16), but
unmatched count is tracked coverage work, not a publication gate (Operator S1). Report
mapped/unmatched counts before and after each build, never remove unmatched columns from
the denominator. Under the intersection rule, partial coverage yields clips and notices
and never a publication refusal; an empty intersection yields a `mapping_missing` notice.

Historical-spelling fallbacks are variable/window lookup: a table explicitly serving a
variable can serve its other historical delivered spellings in that table, only over
owed-interval slices where that other spelling is documented, the mapped spelling is
absent, and no other physical column serves that logical cell. This is an
explicit-variable fallback, not authority to auto-match an out-of-period historical
header. Retain the exact physical column; never treat an alias as possession of another
variable or use fallback to defeat an owner/window refusal.

Storage checks run in the holdings compiler **after mapping**: the `disagrees`,
`narrower`, `uncurated` and `unmatched` findings of the old steward build, against the
adopted catalog type and physical precision/scale/length. Catalog typing never sees this
storage export. Storage mismatch findings require review; unsafe output types remain
publication/materialization refusals. Every held column has exactly one storage fact by
construction (see "Physical possession"), so none is missing or ambiguous. No
disagreement auto-corrects provider types.

#### Steward-derived tables

A steward may hold its own small extracts or recodes (a grouping, a citizenship or
migration extract, a generation link) whose columns are catalog variables while no
single catalog table holds them all (maintainer, 2026-11-07: "let a steward table place
columns on catalog variables without naming a source table"). Such a `[[table]]` gives
no `table_pids`, and each placed column has a `[[table.column.mapping]]` with
`variable_pid` and `locator` but no `table_pid`:

```toml
[[table]]
physical_name = "Derived"
disposition = "dated"
delivery = "2017..2019"
locator = "…"

[[table.column]]
name = "Id"
locator = "…"
[[table.column.mapping]]
variable_pid = "demo/owners/id"
carried = true                 # a row key only, as on any mapping
locator = "…"

[[table.key]]
entity = ["demo/owners/id"]
locator = "…"
```

The compiler places such a column on its variable in every catalog or semantic-view
table that documents it, over the owed interval, each table independently: exactly the
placements one explicit mapping per table would give. Only tables of the steward table's
timelessness count, as everywhere. A `delivery` window must lie inside the union of
those tables' unambiguous coverage. `delivery`, `caveat`, `carried`, `hold` and
`follow_up` keep their meaning. A variable no table documents is
`stale_declared_mapping_target`. The holdings schema and readers are unchanged: a
placement still records a real `(table_pid, variable_pid)`, so `segments`, `coverage`
and orders show a derived file as one more held file of each such table, and the
artifact keeps no mark that its mapping named no table.

A route-less table matches no column automatically, so `[[rename]]` never places there;
every placed column, its key columns included, needs its own mapping. The
duplicate-placement rule is unchanged: a derived column placed on a variable that
another of the steward's tables in the same space holds over the same period refuses
(`inventory_cell_conflict`), since an order would get two files for one cell. Mark the
derived copy `carried` where it is a key, or decide the column (`unmap`, `hold`).

#### Cumulative tables

Some registers are delivered cumulatively: each extract holds the whole table from its
start up to the extract's own date (SCB's Flergenerationsregistret: everyone registered
since 1961). Dating each yearly extract to its own year claims false yearly coverage,
and holding them all side by side would place one cell several times (maintainer,
2026-11-17, #2536).

- **The fact** is global curation: `set` on a `table:` subject with
  `cumulative = true`, stored as `tbl.cumulative` (catalog schema 18). Only `true` is
  stated, and a timeless table cannot be cumulative. The table's documented releases
  are unchanged, so its documentation history stays visible.
- **The steward** lists every extract it holds as an ordinary `dated` table routed
  (`table_pids`) to the cumulative table, with `delivery` its own date. The own date is
  the last day of the authored `delivery`; the toolkit never reads file names, so
  `delivery = "2025"` means through 2025-12-31, and a steward whose 2025 file holds the
  register as of 2024-12-31 writes `2024` or the day. No per-steward curation.
- **The build** groups the extracts by linkage space, routes and stated release. In
  each group the newest own date is kept, dated from its routes' earliest table start
  to its own date (`1961..2025`), and placed as any dated table, clipping to documented
  coverage. Partitions and projections of the newest vintage share its date and are all
  kept. Every older extract becomes `superseded`, with `superseded_by` naming the kept
  table (holdings schema 11): no periods, no placements, like `excluded`. A table
  routed to both cumulative and other tables refuses `holdings_cumulative_invalid`, as
  does any extract, superseded or kept, dated before any of its routed tables starts; a steward cannot author `superseded`.
- **Orders** name the kept extract only, since nothing else places a cell. Ordering an
  older vintage is out of scope.
- **Verify** re-derives the effective topology from the steward's sources and compares
  it as for any table. Independently of that derivation, and before it, it checks the
  artifact: a dated table routed to a cumulative table routes only to cumulative tables
  and holds one span from their earliest start that reaches into each, at most one vintage per space, routes and release is dated, and no table that
  does not route to a cumulative table places a column in it (a steward-derived table
  would date its own year again). Refusals: `holdings_cumulative_partial`, and
  `holdings_cumulative_unrouted`, which says to route the table with a delivery date or
  mark it excluded.

`simplify:` a cumulative table whose documented releases overlap (re-documented
1961–2019, then 1961–2025) is a concurrent-releases table, and orders over its shared
days block with `release_ambiguous`. No cumulative table has two primaries today; decide
when one does whether the newest release then serves the shared days.

### Compiled facts and publication

`reg-build holdings --base <published-db> --steward <id> --steward-repo <checkout> --config <path> --out <file>`
is the separate stage. The clean checkout is the pin; the config at `<path>` must name
owner `<id>` and supplies all input/curation paths. It verifies the catalog, reads it
without modifying or copying it, and emits only the holdings layer (maintainer
2026-10-29). The base's entities, row ids, documents and search indexes stay in the
catalog file. Holdings inputs and stored cross-file mappings use public ids; integer ids
are local to each database and never joined across files without their database origin.
Do not import schema-v3's obsolete programme id ranges or `UNION ALL` of unqualified row
ids. `reg-build verify <holdings-db> --catalog <catalog-db> --steward-repo <dir>`
validates the pair, including cross-file references that SQLite cannot enforce as
foreign keys. It admits the clean steward checkout against the repository, commit,
config and input pins recorded in the holdings file, then independently re-reads the
storage export. Every exported table and exact physical column must be present at its
`ordinal_position`, with no extra coordinates; every table must match its source schema
and table type, every column its storage type, length, precision and scale. Compiler-recorded counts are summaries, not
the oracle. Physical mappings must equal the complete admitted explicit mappings or
automatic spelling matches: interval unions grouped by table, variable, role, carried
flag, caveat and authored window. Verification derives these expectations from the
admitted sources independently of compiler candidates and placements, including shared
projection keys. Missing coverage or changed attributes refuse with located
`holdings_mapping_source_mismatch`. Refusals locate source rows/column ordinals or
artifact table/column ids without printing private physical identifiers.

#### Physical possession

The pinned storage export is the authority for physical possession (maintainer,
2026-11-18, #2548; it replaces the 2026-11-02 ruling that made a separate census the
authority). It is the nine `INFORMATION_SCHEMA.COLUMNS` fields `table_schema`,
`table_name`, `table_type`, `column_name`, `data_type`, `character_maximum_length`,
`numeric_precision`, `numeric_scale` and `ordinal_position`, one row per column, and it
is a steward's single physical input (`inputs.storage_export`). The census it replaced
was a projection of the same export, pinned as a second file from a second step, and the
two drifted: one steward's census ordinals were an alphabetical sort, not the tables'
order.

Every table in the pinned export is held. Selection is the steward's export step and
only structural (which databases, which object kinds or name prefixes the steward
publishes from); every content decision (preliminary, raw, superseded or old snapshots,
withheld columns) stays in the authored topology with a reason. The reader config has no
selection vocabulary. The export step is `census.R`, which writes the export with the
selection in its settings ("Steward facts"). A column's ordinal (`holding_column.ordinal`) is its
`ordinal_position`, which verify checks against the export. The ordinal does not set
an order's column order. Materialization sorts a file's columns by source, binding,
entry and slot index, and uses the ordinal only to break the remaining ties. It also
orders the physical columns that one variable maps to within a table when placements
are read.

The reader refuses, at `storage_export:row=N`: an invalid storage fact, a repeated
column name or `ordinal_position` within one table, a table whose rows disagree on
`table_type`, and, without a schema-keyed reader, a table name in a second schema.
Other refusals locate a table at its first export row.

Replacing the export is an ordinary pinned input change followed by recompilation. Reviewed
routes and windows on surviving columns remain authored inputs. A vanished column named
by an authored decision is `stale_declared_mapping_target`, located to that decision and
its route locators; it is not silently retired. A new column passes through ordinary
interval-local matching and is retained with `mapping_missing` when undocumented. There
is no migration or carry-forward of old physical rows.

Steward attestation can support years absent from the reference catalog (maintainer,
2026-11-02). Provider labels, definitions and value sets for those years are not a
prerequisite. This is a review rule, applied in the steward repository when authoring
`inputs.reference_occurrences` (its evidence is that repository's
`reconcile_census_continuity.py` and `census-continuity-evidence.jsonl`, named before the
census was retired); the compiler
does not evaluate it. A canonical occurrence can be added when all five conditions hold:

1. The same register and delivery-table series are established by the physical naming and
   pinned series topology, including its covered-year tables.
2. The exact physical column name occurs for that variable, or its spelling is
   documented. The same exact physical spelling with an unambiguous covered-year mapping
   is a spelling witness; the pinned reader's literal-prefix rules still apply.
3. The periods are contiguous or the series is continuous, with no documented break,
   recode or intervening `continues` successor. Missing provider metadata alone is not a
   documented break.
4. Storage families are compatible with covered-year occurrences. Actual covered-year
   storage facts take precedence over provider type descriptions; nearest covered facts
   are compared so an unrelated later storage change is not projected backwards.
5. No contrary fact assigns the name to another variable in that year/table or documents
   a meaning change. Accepted earlier-coding bindings remain contrary evidence to
   replacing that coding with the later canonical meaning.

A documented steward variable may retain its private definition namespace: both
placements must have located provenance to the same actual source register and physical
series. That namespace alone does not establish a different physical source.

A failed condition leaves the column held. Shared-shape choices without a separating
fact remain held. Documentary new-variable definitions still use ordinary supplemental
transcription and ledgers. Compiling the declared occurrences never changes global
validity or invents historical provider types, code lists or definitions.

A held table need not have a logical route when no route is proved. Its held columns
remain held, and other columns without an accepted owner remain `mapping_missing`.
Absence of a route grants no possession; a declared route for an offered binding must
resolve. This lets a fully held table survive an export refresh without a guessed route.
An authored mapping may itself have `hold` and `follow_up`, with a reason and locator.
It produces a `mapping_held` notice with its requested window and follow-up, never a
placement or automatic fallback. This preserves a proved earlier-coding binding beside
an unproved later meaning without pretending that either widens global validity.

The compiler's closed steward config adds `inputs.holdings` (authored replacement
topology), `inputs.storage_export`, `inputs.holdings_reader` and `[pins]`, mapping
consumed relative paths to SHA-256. A directory pin uses the catalog builder's sorted `path\tsha256\n` tree digest;
individual file pins are also accepted. Every supplemental manifest input is pinned too.
Config bytes must match the checkout's `HEAD` commit, including when index flags hide
worktree changes. Paths stay inside that checkout and directory traversal refuses
symlinks.

`inputs.holdings` declares physical tables and reviewed column decisions once. The old
inventory and series remain migration evidence, not additional compiler authorities.
Automatic matching still reads the raw storage export against the resolved semantic view;
it does not consume generated automatic mappings. The holdings reader's closed config
states `schema_keyed` and permits evidenced exact-name renames and literal prefix
rewrites only. Identifiers remain exact
after reader trimming; renames and rewrites affect matching, not emitted physical names.
CSV errors identify input roles and row numbers without echoing private source values.

#### Orderable columns

The goal is every delivered column orderable (maintainer 2026-11-17), so every holdings
build measures how far it is. Orderable is what `materialize_order` would put in a file
for an order of everything the steward holds, derived from its own selection, not
re-stated: `reg_core::placement` holds the placement query and the projection fold
materialization selects with (`placements_sql`, `select`), and the count runs them for
every (table, variable) over all days, in each database on its own since an order draws
from one, once with no release and once per release that files state, as materialization
folds a concurrent table's shared days within one release's files. The builder and
the reader share only `reg-core` (ARCHITECTURE.md), so the rule lives there rather than
the builder calling the reader. A column a selected placement names is orderable. So is each column a table's unheld
declared keys map to (`reg_core::placement::key_variables`) once any placement opens its
file, a parent-covered `carried` key copy included, as materialization's keys add them.
So is
a table's period column when an unheld key reads its time from it
(`period_key = "column"`, `reg_core::placement::key_reads_period_column`) over days the
table places and the table has a selected placement: materialization adds it as a row
key with no mapping (`period_column_offered`, shared with `reg-build verify`).
`reg-build verify` has already cleared the other refusals that path can raise (keys,
storage, file names). The count is at whole-delivery grain where materialization resolves
keys and the period column over the days a file extracts, so it may overcount one where
a parent covers part of a year (a `simplify:` note in `orderable.rs` names the trigger).

A projection column whose every placement its parent also places (`select` keeps none
of it) is `delivered_through_parent`: no order selects its file, the parent delivers the
data, and it counts neither as orderable nor as a gap. Every other column that is not
orderable gets exactly one reason, from what the compiler recorded, table-level first so
that a held row key's stamped column holds count once, under the key:

| Reason | Recorded as | Gap |
| --- | --- | --- |
| `delivered_through_parent` | placements `select` drops for the parent's | no |
| `table_excluded`, `table_superseded`, `table_lookup` | the table's disposition | no |
| `table_unknown` | disposition `unknown` | yes |
| `row_key_held` | a `hold` in the table's `key_requirements` | yes |
| `column_unmapped` | column disposition `unmap` | no |
| `column_held` | column disposition `hold`, or a `mapping_held` notice | yes |
| `ambiguous` | an `ambiguous_delivered_owners` or `ambiguous_catalog_segment` notice | yes |
| `unmatched` | a `mapping_missing` notice | yes |
| `other` | none of these | yes |

A gap is work still owed; the rest are accounted for (a parent delivers them, or a
stated decision not to order them). A table with no orderable column and some gap is
blocked as a whole: by `row_key_held` (with each key's hold and follow-up),
`table_unknown`, or else `no_orderable_column`.

`reg-build holdings` prints this as warnings (totals, columns and tables per reason,
each blocked table) before its summary line, which stays last since steward workflows
read the final line, and never refuses on it: a hold is a valid recorded state. With
`--report` the same numbers go to the report's `orderability` object: `columns`,
`orderable`, `not_orderable`, `gaps`, `accounted`, `reasons` (`{reason: {columns,
gap}}`) and `tables`, one entry per table with a column that is not orderable
(`schema`, `table`, its `routes` table pids, `columns`, `orderable`, `reasons` by count,
`blocked`, null or `{reason, holds}`, and `through`, the parent table that delivers its
`delivered_through_parent` columns). The steward report is the steward's, so it names
its physical tables. One classifier (`reg-build/src/holdings/orderable.rs`) serves the
build, the report and `reg-build diff --holdings`; when an older holdings schema cannot
answer it, the diff says "orderability: not comparable" and compares the rest.

#### Held tables that cannot be ordered

A held table blocked as a whole is still held, so a steward catalog shows it with its
reason (#2568; maintainer 2026-11-04: "everything held is shown"). The build stores each
blocked table and its reason (`row_key_held`, `table_unknown`, `no_orderable_column`) in
`holding_blocked` (holdings schema 13), from the classifier above; `verify` re-derives
and compares it (`holdings_blocked_mismatch`). A catalog table that a blocked table routes to and no placement names is
shown by `show`, `search` and `segments` (`Catalog::shows`, `connect_for_shown_ref`), with
its register and provider when nothing placed holds them, over the years the blocked
files hold (an `unknown` file states none, so its table lists no `spans` and its
`period` stays the catalog's). `show` lists its blocked files under `not_orderable`
(file, reason, the years the file holds as `spans`, absent for `unknown`, a fixed
plain-language message per reason, and the steward's own row-key holds and follow-ups);
registers and search hits shown only that way carry `not_orderable: true`. Search
matches such a table or register over the blocked files' years, as its hit reports
them; a register or table a placement holds matches over its placements only, so a
period only a blocked table covers finds that table, not its placed register; `segments` on
such a table lists no rows and the same `not_orderable` files; a `variable` it names
must be held or documented in that table, else it is `not_found`. Nothing else changes:
`serves` and every other operation (orders, materialization, coverage, `schema`, the
context span) still see only placements. An unrouted blocked table has no catalog table
to show; excluded, superseded and lookup tables are decisions, not gaps, and stay out.

A table a placement holds that blocked files also route to lists those files the same
way under `not_orderable`, in `show` and `segments`, each with its years. Its own `period`,
`spans`, rows and search matches stay its placements', so a blocked year beside an
orderable one is shown only there. It carries no `not_orderable: true` mark, and a request
about it may name only held variables.

#### Holdings reader renames and rewrites

A steward whose physical column names differ from the catalog's documented spellings
lists the differences in the holdings reader config. `[[rewrite]]` (`prefix`,
`replacement`, `evidence`) replaces a literal prefix of every column that has it.
`[[rename]]` (`physical`, `evidence`, and exactly one of `catalog` and `variable`) maps
one exact trimmed physical name, across every held table, to one catalog name
(`catalog`) or to one catalog variable (`variable`, an FQID). Patterns are never
accepted. A `catalog` match name goes through the ordinary fold. A `variable` target
matches the routed tables' segments of that variable whatever their documented spelling,
so the period picks the spelling: `scb/rtb/familjer-1990-1997` spells the family id
`FAMID90` in 1990, `FAMID91` in 1991 and so on, and one
`variable = "scb/rtb/familjeidentitet-rtb"` rename places a steward's unsuffixed `FAMID`
in every year, where a `catalog` rename would place one. Renames exist because a steward
that renamed a column everywhere (IFAU: 212 such names over about 10,000 tables) would
otherwise need one reviewed `[[table.column.mapping]]` per table.

A rename has no table scope. A spelling that is two variables in one catalog table (the
wage-structure `StoraN`, `Lillan` and `Nsvar`: `scb/slp/storanarb` and the other `…arb`
variables in a steward's manual-worker tables, the `…ovr` ones in its salaried tables)
is mapped per table by `[[table.column.mapping]]`, which is already the table-scoped
variable target; a column with an explicit mapping never consults `[[rename]]`. A
`variable` rename is reader-wide, so a rename to one side places that side in every
table that routes to the variable, the other side's tables included; those tables need
their explicit mappings. Nothing refuses the omission: the catalog cannot tell which
physical tables hold which side.

Order: the reader looks the exact physical name up in `[[rename]]` first. A hit is the
match name, and no rewrite applies to it. Otherwise each `[[rewrite]]` applies in config
order. Rename first is what the real case needs: a source like `dnr2013230_samh` renamed
to `lopnr_samh` would become `samh` if a `dnr2013230_` strip ran first. A physical name
therefore has one match result, never one from each list.

Refusals, each naming the entry by its 1-based position, never by name:

- `holdings_rename_invalid`: an empty or untrimmed physical name, not exactly one of
  `catalog` and `variable`, an empty catalog name, an empty or untrimmed variable, or
  empty evidence.
- `holdings_rename_duplicate`: two entries for one physical name.
- `holdings_rename_chain`: a catalog name that is itself a renamed physical name. Renames
  apply once; a chain means the author expected them to compose, so it refuses rather
  than guess.
- `holdings_rename_unresolved` (compiler and verify): a catalog name that folds to no
  documented spelling, or a variable with no segment, in the base or semantic view. It
  can never match, so it is a typo or a stale entry.

A rename that collides with a rewrite result, or with any other column, is two columns
of one table reaching the same match name. That is refused where both place, by the
duplicate-placement rule at verify
(`inventory_cell_conflict: undeclared duplicate physical placement`), and resolved by a
column decision (`unmap`, `hold` or an explicit mapping) on one of them. The reader does
not refuse it earlier: a reader refusal would come before the column decision that fixes
it, and the steward would have to drop the rename for every table.

#### SCB löpnummer columns

An SCB löpnummer is a key SCB pseudonymised (person, firm and the like). It is always a
whole number, but MONA stores it as `int`, `bigint`, `decimal`, `float` or text,
differing between tables, loads and years of one table: one trial project's delivery held
one person key as int32, double, decimal and string (#2648). The runner writes these
columns as int64 whatever their storage, so every file of an order joins on them without
a cast (maintainer ruling 2026-11-24). A holder's own serial (SIR's `lopnrSiri`, a
tumour's number in `sos/can/lopnr`) keeps its stored type.

The steward declares them, not the catalog. Neither the catalog's `identifier` flag nor
a `lopnr` slug or spelling tells the two apart: both cover holder serials, survey serials
and case ids, and SCB's own metadata names the identity column (`PersonNr`), not the
pseudonym SCB put in its place ("Identifier slug canon" is a naming rule, not this fact).
What marks an SCB löpnummer on MONA is SCB's physical naming of the pseudonymised
columns, which the steward knows. The holdings reader config lists them, each entry in
one of three forms: a name prefix, an exact name, or one column of one table:

```toml
[[lopnr]]
prefix = "P1234_LopNr_"   # ASCII case ignored, as SQL Server does
evidence = "Every P1234_LopNr_ column in this delivery is a person or firm key."

[[lopnr]]
name = "LopNr"            # the whole physical name, ASCII case ignored
evidence = "SCB names the pseudonymised person key LopNr in this project."

[[lopnr]]
table = "P1234_Extra"     # one column of one table, for an exception
column = "PersonKey"
evidence = "A holder table whose person key SCB pseudonymised without the project prefix."
```

Which form fits depends on how SCB named the keys. Where SCB prefixed them with the
project id (`P1234_`), the prefix also names columns it pseudonymised that are not person
or firm keys (a school class, a school code, a household number). A prefix entry marks
every column it matches, and the holdings build refuses a marked column whose catalog
variable is flagged `identifier = false` (`holdings_lopnr_not_identifier`,
`crates/reg-build/src/holdings/lopnr.rs`); it does not skip it. A prefix therefore fits
only where every prefixed column is a key; otherwise list the columns by exact name. Where
the keys are bare names (`LopNr`), a prefix
would also mark a holder's own serial spelled `LopNr…`, so the entry names the column
exactly. A table and column entry marks that column of that table only, an exception to a
prefix or name. Where the reader config is `schema_keyed` and the table name is in
several schemas, the entry also gives `schema`; without it, an entry that marks its table
in a second schema is refused (`holdings_mark_ambiguous`), since it would mark two
tables. A column is marked
when any entry matches its physical name; the mark does not touch matching. The reader
refuses, naming the entry by its 1-based position or the export row, never a name:
`holdings_reader` for an entry with more than one form or none, a `table` without `column`
(or the reverse), a `schema` outside that form, or an empty value or evidence; `holdings_lopnr_unused` for an entry (any
form) that marks no held column (a typo or a stale entry); and `holdings_lopnr_storage`
for a marked column stored otherwise than as an integer, a decimal, a double-precision
`float` or text: a `real` (`float(1..24)`) has already merged distinct keys above 2^24,
and `bit` or `money` is no key. The runner admits the same storage. Holdings schema 14 stores the
mark as `holding_column.lopnr`; `verify` re-derives it from the pinned config and export
(`holdings_lopnr_source_mismatch`), and `reg-build diff --holdings` lists the columns
that gained or lost it. The mark is a column flag, so all forms share schema 14 and the diff
is unchanged.

The catalog still cannot decide the mark, but it can contradict it. For every marked column
the holdings build (and `reg-build verify`, re-deriving it from the pinned config) looks
at the catalog segments the compiler selects for its mappings (matched by spelling or declared, and served by the table's release), so another spelling's or a concurrent release's segment does not count. A segment whose identifier flag is explicitly
false refuses: `config:lopnr=N: holdings_lopnr_not_identifier`, naming the entry by its
position (the first entry that marks the column) and the variable by public id, never a physical name. A flag the catalog does
not state (NULL) prints a `holdings_lopnr_identifier_unknown` warning, once per entry and
variable. A marked column with no mapping passes, and so does an identifier column
without the mark: a holder's own serial stays unmarked.

The order file carries it on the column as `"lopnr": true` (absent: false), manifest
version 5 ("MONA order file"). The runner reads the column in its storage type and
writes it as a `bigint` ([runner design](../reg_mona_runner/DESIGN.md), "Types per
format"); `reg-mock` writes it as one too, so mock and delivered types agree. The
catalog's types and the storage drift check are unchanged: the catalog records the
storage, the delivery need not repeat it.

#### Packed code columns

A packed column holds several codes of one variable in one text value, joined by a
separator: PAR's `DIAGNOS` holds all of a contact's diagnoses as `I10 E119 U099`
(#2604, maintainer ruling 2026-11-25). A code filter on it must match any of the codes,
not the whole value ("Row filters by code", "Packed columns"). How the holder joins the
codes is a fact of its delivery, so the steward declares it beside `[[lopnr]]`, in the
same three forms through the same matcher (a name `prefix`, an exact `name`, or one
`table` and `column`, with `schema` where needed), plus the separator:

```toml
[[packed]]
table = "T_Par_Sv_2020"   # one column of one table, ASCII case ignored
column = "DIAGNOS"
separator = " "
evidence = "Socialstyrelsen's PAR documentation: several diagnosis codes in one string."
```

The full path is the preferred form (maintainer ruling 2026-11-25): a name does not tell,
since LMED's `ATC` holds one code and PAR's `ATC` several, and a packed filter cannot use
an index on the column, so a false mark costs a scan and a missed one returns no rows.
`separator` is one printable ASCII character that is not a letter or digit. The reader
refuses, naming the entry by position or the export row: `holdings_reader` for an entry
with more than one form or none, an empty value or evidence, or a bad separator;
`holdings_packed_unused` for an entry that marks no held column;
`holdings_packed_conflict` for a column two entries give different separators;
`holdings_mark_ambiguous` as for `[[lopnr]]`; and
`holdings_packed_storage` for a packed column stored otherwise than as `char`,
`varchar`, `nchar` or `nvarchar`. A column may be both packed and a löpnummer; a code
filter on it is refused as on any löpnummer (`filter_variable_not_coded`). Holdings
schema 15 stores the separator as `holding_column.packed` (null: not packed); `verify`
re-derives it (`holdings_packed_source_mismatch`) and `reg-build diff --holdings` lists
the columns that gained, lost or changed it. The order file carries it on the column as
`"packed": " "` (absent: not packed), manifest version 7.

The global catalog does not mark packed columns. Its only use of the fact would be the
order check, and that needs none: a filter's entries are single codes, checked against
the variable's value set and classification as on any column (PAR's `DIAGNOS` has no
value set there, so its codes pass unchecked with `filter_codes_unchecked`). Only the
steward's runner reads the values, so the steward's holdings are the one home.

#### Schema-keyed holdings

The holdings reader config states `schema_keyed` (no default). A steward whose export
covers several databases or schemas sets it `true` (IFAU: one schema per database; 1,890
table names repeat across its eight databases), and a table is (schema, name). With
`false` a table is its name, and the reader refuses a name in a second schema at that
row; the table's schema still comes from the export.

`holdings.toml` addresses a table by the existing `[[table]]` fields `schema_name` and
`physical_name`; there is no qualified `schema.table` spelling, since physical names may
contain dots and the order already carries schema and table separately to the runner.
Under a schema-keyed reader every `[[table]]` gives `schema_name`, equal to its export
schema; an entry without it does not match its held table and refuses as
`holdings_accounting_invalid: authored tables differ from the storage export`. Without a
schema-keyed reader `schema_name` is no part of the identity and may be omitted; one that
differs from the table's export schema refuses as `holdings_accounting_invalid`.
Column decisions, keys and dispositions sit inside their `[[table]]`, so they need no
schema of their own. `projection_of` names a parent in the projection's own schema.

The compiled `file_name` of a schema-keyed table is the slug of `<schema>_<name>`
(`AFK_X` → `afk_x`), so two databases' tables of one name get distinct files; a
name-keyed table's file name is the slug of its name as before. `holding_table` is
unique on (`schema_name`, `physical_name`) from holdings schema 7.
`reg-build diff --holdings` keys a table by its stored schema and name as separate
parts, never by a joined string. Readers (the held `file` of `segments` and order
findings) name a table `<schema>.<name>` only when another held table has the same name,
so a single-schema holder's names read unchanged; the order itself carries schema and
table separately. A label can still coincide with a dotted physical name in another
schema; the file name stays the unique handle.

#### Linkage spaces

A linkage space is a set of a steward's tables that share one person key: on screen, a
database. A steward whose databases each have their own key holds separate spaces. A
copy of one series in two databases is then not interchangeable with the other, and an
order draws from one space only. The steward config (`steward.toml`, not the holdings
reader config, since spaces describe the steward's data) declares them:

```toml
[[space]]
id = "a"              # slug; the id an order names
name = "Database A"   # the database's name as the steward shows it
schemas = ["A"]       # export schema values; several schemas may share one space
```

Without `[[space]]` the steward has one implicit space: its owner id, named by its
presentation `name`. Nothing is shown for it, and SWECOV's config is unchanged. With any
`[[space]]` the reader must be schema-keyed, and compile refuses, located at
`config:space=N` or the table's first export row:

- `holdings_space_invalid`: a space without a slug id, a name or a schema; a repeated id
  or name; a listed schema absent from the export or already in another space;
- `holdings_space_unmapped`: an export schema in no space.

Holdings schema 8 stores the spaces in `holding_space` (`id`, `name`, `ord` in config
order) and each table's space in `holding_table.space`. `verify` re-derives both from
the pinned config and export (`holdings_space_source_mismatch`). The duplicate-placement
rule holds within one space: the same variable over the same period in two spaces'
tables is admitted, while inside one space the partition, projection and carried-key
exemptions apply unchanged. The per-column checks are inside one table, so already
inside one space, and a projection's parent is in the projection's own schema.
`reg-build diff --holdings` compares the spaces and each table's space; against holdings
before schema 8 it compares none, and the schema changes name the added table and
column.

Readers stay space-blind except where a space is chosen: possession, `show` and search
serve a variable if any space holds it. `/api/context` `steward_config.spaces` lists
`{id, name}` in config order, always (one entry for a single-space steward). `segments`
gives each held row its `space` id only when the steward has more than one space.
`coverage` then lists a table once per space that holds it, with that space's `space` id
and spans, in config order, so a catalog page can name the databases that hold each
delivery before a project chooses one; a single-space steward's coverage is unchanged. `show`
at a table gives each variable's years there per database the same way (`databases`, in
config order; absent on a single-space steward), so the register page can filter its
variables by database with one read per table, on a press (#2110, maintainer
2026-11-11).

An order names its database in the project's optional `linkage.database` (project
document 6.1.0). The holdings stage of `materialize_order`, which `validate` and `order`
also run on a steward server, resolves it before placement:

- `database_required` (error, `/linkage`): the steward has more than one space and the
  project has no `linkage`;
- `database_unknown` (error, `/linkage/database`): the id is none of the steward's
  spaces. A single-space steward needs no `linkage`; one naming its implicit space is
  accepted;
- `not_in_database` (error, at the binding): the chosen space holds no day of the
  binding, and another space holds one of its entries over the requested days. The
  message names those spaces. It replaces the binding's gap warnings. A binding the
  chosen space holds in part keeps its `coverage_gap` and orders clipped.

Placement, contested cells, column windows and the logical order's row keys read only
the chosen space's tables (the steward row-key cache is keyed by table and space), so
every file of an order comes from one database and `row_keys` names the key it carries.
Each file's `schema` already names it through the steward config, so spaces add no
order-file field: the MONA runner refuses unknown fields, and a single-space steward's
orders change only in `project_hash`.

There is no cross-database order: no option, flag or key-file field. A researcher who
needs two databases makes one project for each, and the extracts are joined outside the
toolkit with SCB's key-to-key file. A `project_data.json` merged from two databases'
projects still names one database, so every binding held only in the other refuses with
`not_in_database`, and such a file never yields an order.

Ordinary supplemental curation records its locks with
`reg-build lock --base <catalog> --inputs <steward-repo> --curation <steward-repo>/curation`.
`reg-build pin --steward-repo <dir> --config <path>` then rewrites the config's `[pins]`
digests that the re-lock changed; it adds and drops no pin. The same premise path runs
during holdings compilation. A referenced base public id records its kind and the
catalog generation in the ordinary premise; changing the base's content requires
explicit lock review, and a restamp (another `catalog_version`, the same generation)
moves no lock. `holding_relation` stores these ordinary `derived_from` links with
qualified public-id endpoints and local statement provenance. The supplemental subject
and reference object retain their own database origins, including reverse graph queries.
Only derivation crosses this boundary; identity/succession relations are not imported as
shortcuts. Standalone catalog builds do not admit `--base` or emit a catalog with
unresolved external endpoints.

Paired metadata search filters register, table and variable hits to accepted placements
and their requested intervals before counts and ranking (above). A code or document hit
is not itself a possession claim; linked values and documents remain available through
semantic metadata. Supplemental results retain their own group, count and cursor.

Steward-only logical descriptions use the ordinary readers/resolver/emitter in a
supplemental semantic part of the holdings file. No existing global register is
overwritten. Their public ids must be distinct except for the explicit same-variable
occurrence bindings below; the reader resolves an ordinary public id to one database
origin before using its local row id. Shared code lists are addressed by content hash.
The same catalog-check implementation can read this composed semantic view without
changing base entities. Ordinary SWECOV-only provider definitions and steward slots both
use this home (maintainer 2026-10-29); pre-2018 current coding also uses ordinary
supplemental coding-table definitions; there is no new addressable "form" entity and no
base-copy/append pipeline.

Steward-attested occurrences of a canonical variable use the same ordinary CSV reader
and ledger with the canonical variable/table ids. The pinned optional
`inputs.reference_occurrences` TOML declares each `(table_pid, variable_pid)` with a
locator and reviewed identity evidence from provider documents or physical series
continuity. The compiler and pair verifier require both endpoints in both origins, the
same register/provider, dated tables, nonempty source periods, and no overlap with
existing reference segments. Both endpoints must exist, but the base may omit their
membership: an evidenced, nonempty steward occurrence can supply the received table's
missing key without inventing global validity. An empty supplemental occurrence still
refuses (`holdings_reference_occurrence_empty`), even if the base lacks membership. Only
the explicit variables, tables and their parent registers may share public identities,
plus overlays: a steward register under the same provider, or a table in the same
register with the same timelessness, may reuse the reference id to add steward-minted
variables and tables to it (#2134). Readers keep the reference row and merge only the
steward's distinct contents. Variable collisions without a declaration still refuse
(`holdings_semantic_collision`). These declarations are occurrence bindings, not
aliases, derivations or copied reference rows. The verifier compares them with the
pinned input. Holdings schema 2 adds `holding_reference_occurrence`; older holdings are
recompiled.

Reference `coverage` spans retain their original meaning. In selected steward mode, the
attested periods reach readers only as held years (`coverage`) and placement rows
(`segments`); a variable's holdings include these steward-attested memberships even when
the global member list omits them. The occurrences' own text and locators are not
served: a release carries catalog items, never steward working files or export row
references (maintainer 2026-11-03).

`reg-build/src/holdings/schema.sql` owns the holdings DDL, except `holding_relation`
(`reg-build/src/holdings/relations.sql`), and `reg_core::HOLDINGS_SCHEMA_VERSION` its
exact schema gate, separate from the catalog schema. `meta` records owner kind/id,
holdings generation, catalog generation and file digest, the steward pin, the
input-manifest digest, the compiler digest and `extract_runner` (`true` when the steward
config names `inputs.extract_config`; served as `steward_config.extract_runner`, so the
site offers "Generate order" only to a steward whose extract runner reads the file).
Admission refuses a pair without it, checks both schemas exactly and
the pairing pins; it does not accept another generation because the public ids happen to
resolve.

Holdings schema 4 adds the optional `holding_column.slot_family`; older holdings are
recompiled. Family declarations and their evidence remain steward input facts, with no
register or physical-table naming rules in the compiler.

Holdings schema 5 adds `holding_notice_candidate` (#2123) and drops background data from
the published pair (#2113): the `locator` columns of `holding_table`, `holding_column`,
`holding_mapping` and `holding_notice`,
`holding_reference_occurrence.locator`/`evidence`, and `meta.input_pins`. Both stay
steward input: a locator on every decision locates compiler and verifier refusals, and
the evidence on every reference occurrence records its review in the steward repo.
`meta.input_manifest_sha256` (one digest over the sorted `path\tsha256` pins) replaces
the per-file pins; `steward_repo`, `steward_commit` and `steward_config` stay because
`reg-build verify --steward-repo` needs them to admit the pinned checkout and recompute
that digest. Build provenance for review lives in the `--report` JSON under `steward`:
repo, commit, config and every input pin. That report is private release evidence.

Holdings schema 7 replaces the unique `holding_table.physical_name` with a unique
(`schema_name`, `physical_name`) for schema-keyed stewards (see "Schema-keyed holdings").

Holdings schema 8 adds `holding_space` and `holding_table.space` (see "Linkage spaces").

Holdings schema 10 adds `holding_table.release` (see "Concurrent releases").

Holdings schema 12 takes column ordinals from the storage export's `ordinal_position`
and renames the accounting meta keys to `held_tables` and `held_columns` (see "Physical
possession"). A steward meets it at its bump to the release that ships it.

Holdings schema 14 adds `holding_column.lopnr` (see "SCB löpnummer columns").
Holdings schema 15 adds `holding_column.packed` (see "Packed code columns").
Holdings schema 16 adds `holding_table.period_end_column_id` (see "Spell overlap").

The following tables describe the physical layer's grains; all intervals use the
catalog's half-open day convention:

  | Table             | Columns and meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
  | ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
  | `holding_table`   | `id`, exact `physical_name`, `schema_name`, `table_type`, compiled `file_name`, `disposition` (`dated`, `timeless`, `unknown`, `lookup`, `excluded`), `delivery`, optional `release` (the catalog name of the primary release the file is), `partition`, optional `projection_of` and `projection_token`, optional `period_column_id` and `period_encoding`, optional `period_end_column_id` (a spell table's end, only beside a period column), pinned `key_requirements` and reason. One row per physical table. `delivery` is the canonical authored dated period-set spelling, NULL for non-dated dispositions; `_default`/`unknown` are not stored values. It is not a provider release id or final/preliminary selector. |
  | `holding_route`   | `holding_id`, public `table_pid`: the table's default logical routes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
  | `holding_period`  | `holding_id`, `start`, `end`: disjoint normalized delivered intervals; no intervals for unknown/excluded disposition. Timeless is explicit, never inferred from missing dates.                                                                                                                                                                                                                                                                                                                                                                                   |
  | `holding_column`  | `id`, `holding_id`, exact `name`, source ordinal, storage type, length, precision, scale, optional slot family/kind/index as topology evidence, `disposition` (`candidate`, `hold`, `unmap`) with its reason and follow-up issue, and `lopnr` (an SCB löpnummer, written as int64), and `packed` (a packed column's separator, else null). Includes every exported column, even when it maps to nothing.                                                                                                                                                                                                                                                                    |
  | `holding_mapping` | `id`, `column_id`, public `table_pid`, public `variable_pid`, `start`, `end`, `role`, `carried` and caveat/window. No spelling selector or concept-to-member identity shortcut. One accepted semantic placement over one served interval. Public ids are resolved and indexed at build time.                                                                                                                                                                                                                                                                     |

Required held keys are the received row's entity components and time components,
reviewed from received-row evidence. The pinned physical `[[table.key]]` declarations
are their authority, not builder panel keys or a catalog identifier role. The 2026-10-23
ruling excludes ordinary linking identifiers and descriptive fields. A donor table's
identifiers do not redefine the received row unit. Each pinned physical table declares
these requirements in `[[table.key]]`; the compiler stores that evidence as
`holding_table.key_requirements`, and standalone verification compares it to the pinned
source again. This is metadata on the physical table, not a new `holding_key` or
`tbl_key` entity. Every offered interval must have exactly one applicable declaration
and every declared physical component must have an applicable mapping on that received
table through its authored default or explicit mapping routes. Those mappings must cover
each offered span; a globally existing variable or a mapping on an unrelated route
cannot satisfy the declaration. There is no identifier-based or missing-key fallback.
Steward orders use the same declared entity/time components and their received column
names. Linking identifiers remain ordinary columns and enter the order only when
explicitly selected.

A time component can instead be supplied by a declared physical period column, or by the
table's period (`year`, `month`, `day`, or the attested delivery `period`). A constant
year/month/day must be the same across the entire physical table; a pooled multi-year
table cannot pretend to supply one year. An attested delivery `period` must be one
merged bounded span, not disjoint deliveries or an open interval. A physical period
column is offered as an implicit time supplier only where an active declaration uses
`period_key = "column"`. Physical time components remain required beside any additional
implicit period dimension. Missing physical components require an explicit, located
table-key hold and follow-up; it must be the table's sole key declaration, without a
scoped `period`. Its columns remain held, not unmatched, and never become orderable
placements. New exported columns remain ordinary `mapping_missing` notices. Semantic `role` is
retained from the reference or supplemental occurrence; it does not by itself make an
identifier required. Carried copies must be declared entity/time components, including
received keys the reference catalog does not curate as row keys. They grant no additional ordered
cell. Stable key ordering derives from column ordinals. Holdings listings are metadata
(§13 D9); this does not authorize publishing private source documents, secrets or
microdata.

Partition and projection are mutually exclusive. A projection parent must exist and must
not itself be a projection. Each mapped child span must have a nonempty shared declared
entity/time key: matching entity components and matching time components in the
applicable child and parent declarations. The parent must actually hold every shared
component over that span; missing claims refuse with located
`holdings_projection_key_missing`. Only shared components the parent holds are carried;
child-only key components remain ordinary child placements. The relationship claims a
shared key served by the parent; the child remains a separate extract with its own key
and file. It does not require the parent to hold every child data variable or cover its
interval. A child-only data cell is an ordinary placement ordered from the child's file.
If the same logical cell is placed in both parent and child, the duplicate is authorized
by the declared projection; undeclared duplicates still refuse. Carried-key rules remain
in force. A child's required held keys may add entity components absent from the parent
(recipient × child) and are independently key-validated. No projection is an SQL join
instruction.

This follows the maintainer's 2026-10-18 rulings "Projection, all 6 years" for
`RTB_PostNr_YYYY` of `RTBYYYY` (`series/rtb-postnr.toml`) and "HUSH projection of PERS"
(`series/swecov-sos-ekb-hush.toml`) for the EKB household extract: postal codes and
household amounts are child-only data, not claims that the parent holds them.

Index mappings by logical table, variable and start/end and columns by holding/name.
Coverage is computed from indexed facts, not stored guesses about future UI summaries.
Include the input-manifest digest and the accepted export accounting (`held_tables`,
`held_columns`) in `meta`; publish no steward locators or per-file pins (schema 5).

`reg-build verify` is the sole publication validator. It checks exact export accounting
(one disposition per table; every physical column represented), stored disposition and
periods against the pinned authored topology before using them as bounds, referential
integrity, form/window containment, complete storage facts for orderable columns, key
roles and presence, disjointness/uniqueness of emitted placements, projection rules and
located caveats. Competing candidate owners have already become
`ambiguous_delivered_owners` notices with their contested placements omitted, so they do
not violate uniqueness; verify re-derives each blocked interval and its recorded rivals
from source, since orders refuse by them. Partitions authorize several explicitly
disjoint locations; projections, carried keys and documented position families authorize
duplicates only under their stated rules. A warning cannot license an otherwise
ambiguous mapping. Unmatched columns are notices/worklist entries, not publication
blockers; they count in coverage but do not order until a valid mapping exists.
Excluded, lookup and retained-unknown tables are accounted with reasons; a lookup used
as a logical codelist is not thereby observation data.

For example, `Swedbank_V15` is explicitly partition `v15` for 2020
(`series/swedbank-v15.toml`); its label is not inferred from its name. Conversely,
`FK_VBBARN_lev4` is projection `barn` of `FK_VB_lev4`, over 2015–2022. Its recipient ×
child × month rows carry both `P1105_LopNr_PersonNr` and `P1105_LopNr_Barn_PersonNr`;
they must never be merged into recipient rows. This is a settled maintainer ruling
recorded in `series/fk-vbbarn-lev4.toml` (2026-10-16).

A steward's holdings layer, `reg_meta_<steward>.db.zst`, is published by the steward's
repository against the `v*` release whose `reg_meta.db.zst`, the reference
catalog, it pins. They are a required pinned pair, not two copies of the reference
catalog. In general, `reg-meta serve --catalog <steward> --db <dir>` opens `reg_meta.db`
and `reg_meta_<steward>.db`, checks the configured owner, and verifies the pair. For
SWECOV, `--catalog swecov` opens `reg_meta_swecov.db` and checks owner `steward:swecov`,
both schema versions and the exact catalog generation/digest named by the holdings file,
then exposes their composed view. `--catalog global` opens only `reg_meta.db`; it does
not make physical promises. Missing or mismatched files fail before serving, with no
fallback. Provider documents remain in the base catalog; approved steward-derived
documents live in the holdings document tables. Runtime TOML is not read. Each
response's generation identifies the selected pair; the manifest also records both
component generations. The default global installation still requires only one file.
Project-file loading is deferred; hosted `serve` derives its steward from startup
configuration and accepts no owner override in a request.

Generation hashes cover the exact base generation and file digest, pinned inputs,
topology/curation digests, schema and compiler semantics. Sort natural keys before row
id allocation; normalize intervals and serialize deterministically; fix SQLite and
compression settings. Never hash clocks, absolute paths or the artifact's own final
digest into itself. The external release digest authenticates the compressed bytes.
Changing a physical spelling or caveat changes generation. Two identical builds and two
identical materializations produce identical bytes; SQL extract row order is not
promised (the runner deliberately has no `ORDER BY`).

### From a logical order to physical files

`materialize_order` is `POST /api/project/materialize`, exposed on the existing coarse
`order` MCP tool. The hosted request is only `project`; the serving steward and pinned
holdings pair come from startup configuration, with no request owner override. The
order file is written in the project's `extract_format` (`dta`, `parquet` or `csv`),
required from project schema 8.0.0 ("Project document 8.0.0"), so materialization
resolves no default. `project.rs::SCHEMA_VERSION` admits
10.1.0 exactly; every other version is `unsupported_schema_version`. Older projects are
re-authored, not migrated or admitted by a compatibility path (AGENTS.md, "Maturity and
compatibility"; ARCHITECTURE.md, "Project schema version"). A project that states no
format is refused with `missing_required_field` at `/extract_format`. The manifest
always carries the project's format. This preserves the researcher-selected
one-format-per-project contract (`reg_mona_runner/DESIGN.md`, "Types per format"): the
project page sets the format, and the coordinator generates the order file from the
reviewed `project_data.json`.
This is not reopened as a choice of operation-only format parameters.

There is no scope parameter: the configured deployment decides ("A steward deployment
serves its holdings only" above). Project loading is deferred. New
operations/shapes/refusals are registered in `conformance/api/operations.toml` and
`errors.toml`. A blank or whitespace-only project name refuses physical materialization
as `project_unnamed`, because provenance must identify the named order; it remains a
valid logical draft. Report all located findings in `order_blocked`, with no partial
manifest. Failures name physical metadata and source or binding paths, never row values.

The v3 `global_fallback` manifest is **dropped**: it described already-held data without
physical tables, filters or added held keys, and ordered nothing. Today's global logical
`order` is that use's contract ("The logical order" above). Do not emit a
runner-readable fallback or invent physical locations from catalog availability. A
caller with no holdings gets the logical result only.

Materialization takes the project and configured steward view, resolves its format, and
binds artifact identity to the result. It first calls the logical check, then intersects
each resulting table/variable/form interval with accepted holdings windows. Partial
possession is an explicit physical clip and wholly unheld selections block. A
publish-time `ambiguous_delivered_owners` notice has no accepted contested placement; a
request for a variable among its recorded rivals therefore blocks over that interval as
`mapping_missing`, not a second runtime holdings-rival resolution. Catalog ambiguity
remains blocking even if only one rival is held. Physical findings never disappear into
the logical `validate.ok` result. The separate physical operation reports its own
success/refusal.

Select all explicit partition members needed for the requested interval. Projection
duplicates use the parent's serving placement for an ordered shared key and retain the
projection's carried copy for its own file. Deduplicate repeated bindings by exact
physical column while retaining their logical provenance. The physical header wins for
that file even when the catalog displays a newer spelling (clean-room design §4.2, §13
D12); case alone never creates a second logical variable. Add only required held row
keys of each selected shape. A missing or ambiguous held key blocks the complete order;
do not substitute a vaguely similar identifier. Row-key-only requests and required
key-only files are valid. The row-key restriction is settled by the runner contract, not
a general permission to extract identifiers.

One output file corresponds to one physical table and its authored physical `delivery`.
Ordered columns come first in logical request order (wide members in numeric member
order), then held row keys in stable key order, with exact duplicates emitted once.
Several logical sources sharing a file share its row filter. Union their requested row
ranges and report that every column in that file is extracted over that union; never
silently claim per-column row restriction. This union-filter behavior is already the v3
rule (historical design, step 6), confirmed by maintainer 2026-10-29. For annual
physical SQL tables, emit one file per year without a row filter; apply union OR only
inside a physical table spanning multiple requested periods. No joins, stacks, pivots,
recodes or researcher display-name renames run in MONA.

**Positional pivots need real targets.** D's `sos/par/ids.toml` anchors the provider DIA
variable at `PAR_OV: DIA`; it does not define `DIA1`…`DIA30`. The 197 legacy
position-member uses cannot be described as existing catalog slot variables. The adopted
model for slots with no existing interval-valid D variable is steward-only slot
variables (maintainer 2026-10-29): transcribe each documented received slot, mint normal
ids, group them by curated set and record lineage to the provider concept. Existing
interval-valid D variables win over every legacy member/slot target by folded-name
resolution; only unmatched slots need new ids. In particular the five legacy year-member
uses are resolution/retargeting work, not an automatic minting queue. D32 still governs
catalog identity: no catalog series entity and no merge of co-delivered slot variables.

Under this decision, `holding_mapping` has one `variable_pid` per physical
column/window; it has no member discriminator. Optional `slot_kind/index` on
`holding_column` describes topology/order and never invents variable identity. A
documented position family may place the same existing variable in several columns of
one physical table (maintainer e-slots ruling, 2026-11-02). Each member explicitly
declares the same nonblank `slot_family`, `slot_kind = "position"`, a distinct positive
integer `slot_index`, and a locator evidencing the slot association. The exception is
local to the same physical table and logical table/variable; it grants no cross-file
duplication or temporal coverage. Index spellings such as `2` and `"02"` denote the same
position: overlapping placements of the same variable at those indexes refuse as
duplicates. The verifier compares family, kind and index with the pinned steward input
(`holdings_slot_source_mismatch`) before accepting the exception. Bare slot tags,
different families and undeclared duplicates still refuse. Existing distinct steward
slot variables keep their identities. For a worked target shape (illustrative ids
pending the normal ledger review),
`(table_pid = swecov/par-sv-slots, variable_pid = swecov/par-sv-slots/dia1, interval = [2019-01-01,2021-01-01))`
points to `SWECOV_SOS_SV.DIA1` and carries `slot_kind = position`, `slot_index = 1` on
its physical column. The provider long DIA is lineage evidence, not the target of that
placement. Without an explicit evidenced family mapping, an order of provider DIA does
**not** select `DIA1`…`DIA30`. Do not publish mappings against invented ids. A family
declaration authorizes physical placements; it does not add a logical-order expansion or
a new catalog series entity.

For example, in the adopted SV slot model, select the thirty adopted slot variables as a
set; each maps to exactly one literal `DIA<N>` column, and the person row key is added
once. CIS has two distinct `emp04` cases: `CIS2006.emp04` fold-matches D's
`scb/innovation-foretag/emp04-enligt-leverans`, asserted over 2006
(`scb/r257/curation.toml:613`). `CIS2004.emp04` does not fold-match that target at 2004:
D documents `antal-anstallda` as `EMP`. It needs the explicit reviewed mapping from
`series/cis.toml:1907–1909` to `antal-anstallda` at 2004, or stays `mapping_missing`.
Neither case mints a duplicate year slot or uses reference-year meaning to extend
documented delivery coverage. The slot model is settled; the SV ids above remain
illustrative until normal ledger review mints them.

Column windows narrow a mapping independently of slot metadata. In
`swecov-sos-barn-insats.toml`, `P1105_LopNr_PersonNr` serves the current BU shape over
2007–2021 and the older `bu-insats-pnrq0` shape over 2015–2016. `PLACDAT1` is an
ordinary 2015–2016 window onto the already-declared D table `bu-insats-pnrq0`
(`sos/bu/ids.toml`, handle `bu_insats_pnrq0`); it needs no new semantic composition
mechanism. A whole-table date cannot stand in for that window. Caveats about current
coding before 2018 stay attached to their actual window; they must not clone or widen
global segments. The source records the **Operator's warn-not-hold call** (2026-10-19,
batch-g), not a maintainer ruling. Preserve that accepted behavior. **Operator decision,
derived from maintainer 2026-10-29 Q1:** represent pre-2018 current coding with explicit
ordinary coding-table definitions in the pinned steward repo and its supplemental
semantic part, preserving provenance and the Operator 2026-10-19 warn-not-hold notice.
Never widen global validity; there is no holdings-only exception contract. This follows
Q1's ordinary semantic-record home for steward definitions. PLACDAT1 and the ordinary
older-table mapping remain ordinary column windows, outside this coding decision.

The six `RTB_PostNr_YYYY` projections are a worked key-only case: ordering the person
key is served by the main `RTBYYYY` placement; a selected projection retains its own
key, even if its selected content reduces to that key. It remains a separate file. The
projection and year-end interpretation are settled by `series/rtb-postnr.toml`
(maintainer rulings 2026-10-16 and 2026-10-18); neither requires a new policy decision.

### MONA order file

The physical manifest replaces v3 directly, with one closed versioned schema in
`reg-core`, exposed by the API operation registry and consumed by the runner. No v3
shim. File-oriented objects avoid repeating conflicting file names and filters on each
entry:

- `version`, required `extract_format` (`dta`, `parquet`, `csv`), `provenance`, `files`,
  `clips` and non-blocking `findings`;
- provenance: `mode = steward_holdings`, steward, catalog release/schema/generation,
  holdings owner/generation, base generation and project schema/hash/name;
- each file: safe `name`, exact physical `schema`, `table`, `delivery`, optional
  partition or projection, one optional `row_filter`, and ordered `columns`;
- each column: exact physical `name`, optional `stata_name`, expected storage metadata,
  logical source/binding/table/variable/period/spelling references, its role
  (`ordered`, `row_key`, `carried`, or `manual` for a column the project names by hand,
  "Manual columns"),
  optional steward slot topology metadata (maintainer 2026-10-29) and `lopnr` when the
  column is an SCB löpnummer, which the runner writes as int64 ("SCB löpnummer columns").
  `packed` (its separator) when it holds several codes in one value ("Packed code columns"). Several logical
  references may share one physical column.

For a 2019–2020 request on `SWECOV_SOS_SV`, the logical interval is
`[2019-01-01,2021-01-01)`. The file's filter names `AR`, encoding `year`, with inclusive
`ranges = [{from: 2019-01-01, to: 2020-12-31}]`. The compiler subtracts one day from a
finite half-open end; it never copies `2021-01-01` into the inclusive runner bound.
After minting the adopted steward slot definitions, select their thirty bindings plus
`P1105_LopNr_PersonNr` once. Physical-table naming yields `swecov_sos_sv.dta`
(maintainer 2026-10-29). A provider delivering one physical SQL table per year, such as
LISA per year, instead yields one file per annual table with no row filter. The union OR
filter applies only when one physical table spans several requested periods; it unites
the requested ranges for that file, with any inclusion-over-request reported. This
confirms the existing union-filter rule (maintainer 2026-10-29).

**Physical-table filenames (maintainer 2026-10-29).** This replaces the 2026-10-23 v3
rule: `<provider>_<register>_<variant>[_<placement>][_<period>]`, omitting `_default`
and adding the physical id when sibling names collide
(`git show f5993d7d8^:crates/DESIGN.md`, "The file's name"). Neither that text nor its
`file_stem` implementation includes `_default`; omission is part of the baseline.
Keeping the rule has real costs: it names the held edition rather than the filtered
request (so the period can be read incorrectly as extracted coverage), and it names a
shared physical table after one majority variant. D also removes that old variant
selector vocabulary. The adopted names follow the physical table, with periods in
manifest metadata instead; no accidental `_default` leak is asserted. Forty-four census
table names contain characters outside `[A-Za-z0-9_]`. Reuse `reg_resolve::slugify`'s
existing transliteration, run-coalescing and leading-letter rule, with `_` as separator
instead of implementing another normalizer; then apply runner length, Windows-device,
log-name and case-insensitive collision checks. The current helper hardcodes `-`, so
implementation parameterizes that same helper or uses its output with `-`→`_`, rather
than pretending it already has a separator argument. An empty or colliding result
refuses with `holdings_filename_invalid`; never disambiguate by iteration order. An
authored `file_name` override is added when the first real collision appears. Normalize
and store `holding_table.file_name` in `reg-build`, which already depends on
`reg-resolve`; readers consume it without gaining a dependency on the resolver. The old
physical-id suffix mechanism is accounted as changed, not silently forgotten.

The runner keeps its operational contract ([runner
design](../reg_mona_runner/DESIGN.md), "The run", "SQL", "Types per format", "No row
values in logs"): named `orders/<project>.json` (a name the coordinator chooses, e.g. `P1234`), hand-run by a data manager, one
file per physical table/delivery, all identifiers/types resolved before rows are read,
parameterized filters, atomic per-order failure cleanup, success archive and
metadata-only logs. Encodings remain `year`, `yyyymm`, `yyyymmdd`, `date`; finer bounds
widen to the encoded grain and are reported. `row_filter = {column, end_column?, encoding,
ranges[]}` keeps sorted disjoint ranges joined with OR (with `end_column`, by spell
overlap: "Spell overlap"); each range has optional inclusive
`from`/`to` bounds. Write every finite bound, also at the edge of the stated delivery: the
table may hold rows past what the steward states. Omit one only where the delivery and
the request are both open. A request that covers the whole stated delivery has no row
filter at all (whether it should is the maintainer's choice). Preserve interrupted and
open-ended ranges (`row-filter-disjoint`, `row-filter-open-ended` runner cases).
NULL/unparseable period values do not pass a filter; `run_log.csv` counts the rows a
filtered file leaves out for one (`rows_without_period`). Unfilterable pooled holdings
report that all rows are included; they do not pretend that selecting columns restricts rows.

The manifest always specifies its format, the project's; neither the server nor the
runner supplies a default. Preserve Stata aliases, exact large-number handling,
precision/range refusals and preflight checks. A logical inference cannot override the
actual SQL storage/writer contract. Expected schema metadata makes storage drift a
located refusal before extraction, not permission to coerce. The R script validates the
closed manifest independently at its input boundary; its validation is not another
logical order resolver.

The file carries metadata only. Agents never run on MONA. Extract files and runner logs
stay on MONA. Only aggregates passing the separate fixed disclosure policy and human
review can leave ([export-gate design](../reg_export_gate/DESIGN.md), "Trust boundaries"
and "MONA mode"). An order is neither disclosure approval nor an export receipt.

**Materialization rules (e-order, 2026-11-03).** `reg_core::manifest` holds the types,
`safe_file_name` and `stata_name`; `Issue` and the result `Period` moved to
`reg_core::issue` so the manifest owns its findings type. The cases are
`conformance/cases/materialize/`.

- `version` is the integer `9`; the runner refuses every other (v5 added the column's
  `lopnr`, "SCB löpnummer columns"; v6 the file's `code_filter`, "Row filters by code";
  v7 the column's `packed`, "Packed code columns"; v8 the row filter's `end_column`,
  "Spell overlap"; v9 the `manual` role, a null `variable` on its references and the
  column's `declined`, "Manual columns"). `extract_format` is the
  project's. `stata_name` is
  the v3 rule byte for byte, emitted only on a `dta` order.
- Provenance: `catalog.generation` is the served pair (`meta.generation`),
  `base_generation` the reference catalog's `generation_id`, `holdings.generation` the
  holdings file's.
- Precedence: `holdings_unavailable` (no holdings served; usage, HTTP 400) before
  `project_invalid`, then `project_unnamed` (usage, 422; `order` still accepts the
  draft), then the logical `order_blocked`, then the physical one. A physical
  `order_blocked` carries the logical non-blocking findings too.
- Gaps are judged per binding over all its entries. A requested day no accepted
  placement holds is a `coverage_gap` warning plus a clip when the binding holds some
  day, and `mapping_missing` (error) when it holds none. A day a routing table delivers
  but only a column `window` leaves out is `column_window_unavailable` under the same
  partial-vs-whole rule. A gap's message ends with what the researcher can do, set
  where its level is: nothing as a warning (those years are not delivered), other years
  or removing the variable as an error (#2220). A day of an
  `ambiguous_delivered_owners` notice that names the variable among its rivals is `mapping_missing` even when the rest is held. A clip is
  the binding's own: its requested days are the logical clip recorded under the project
  binding's variable, so a `follow_successor` binding whose entries name only successors
  still reports the days lost between hops.
- A partition member is selected when it places a requested entry; a sibling without
  that column is no gap. A projection serves a (table, variable) only over the requested
  days its parent does not place it; a request the parent covers selects no projection
  file. A `carried` mapping is a key copy, not a place to order the variable from: it
  serves only the days no other placement of the (table, variable) has, so binding a
  table's person key adds no derived table that merely carries it.
- Keys are the holding's `key_requirements` (entity, then time, in declaration order)
  over the days the file extracts (the requested days widened to the encoding's grain,
  or the whole delivery when unfiltered or a spell table) on which the file's tables deliver (their
  `tbl_span`, read on each table's origin), scoped by a requirement's `period`: a
  calendar-year file of a table delivered each autumn needs no key for the spring. Each
  source sharing the file gets key references over those days. A key column a binding
  orders stays `ordered`; else `carried` when the mapping says so, else `row_key`, with
  `binding: null` references. A source whose binding orders the key column keeps only
  that binding's reference; every other source sharing the file still gets its
  `binding: null` key references. An active requirement with `period_key = "column"`
  adds the physical period column once as a `row_key` with no references. A requirement
  on hold or uncovered is `held_key_missing`, a key two columns place over the same day
  `held_key_ambiguous`; both block the order. A key placed in one column for some years
  and another for the rest joins each over its own years. `reg-build holdings` already
  refuses an uncovered or overlapping key (`holdings_key_missing`,
  `holdings_key_ambiguous`), and a hold holds the whole table, so in an admitted pair
  both guard a foreign artifact only.
- A stored `file_name` failing `safe_file_name` or colliding with another file's when
  case is ignored is `file_name_unsafe`; a NULL `schema_name` is
  `physical_schema_missing`. Both block, located at the file's first binding.
  `reg-build holdings` already refuses such a name at publication
  (`holdings_filename_invalid`), so `file_name_unsafe` guards only a foreign artifact.
- What a file reads is judged against what it serves. A finding that says days are not
  ordered or delivered (`period_clipped`, `coverage_gap`, `column_window_unavailable`)
  also names each of the binding's columns a file of the order still has rows of then:
  the column is not empty there and may hold another variable. Over days a classification
  pin removes, its codes are the variable's own, not the pinned classification's.
- Non-blocking infos: `rows_unfiltered` (no period column, and the file holds days it
  does not serve the source) and `row_filter_widened` (the encoding's grain adds held
  days around what it serves the source). Both count days the source did not request and
  days another file of the order also serves it, whose rows then come twice, and only days
  the file's tables deliver. `rows_spell_overlap` (a spell table's file, filtered, holds
  days the source did not request), `row_filter_union` (a
  source whose days are narrower than its shared file's union). Each is located at the
  source and names the extra days, or the union, in plain words at their grain
  (`July to December 2018`, `2017 to June 2018`, a school year as `2004/2005`, per the
  frontend DESIGN.md Time rule, #2315, #2389); none names the physical file or its
  delivery code, which are not the researcher's (#2409). A
  selected mapping's `caveat` is a `mapping_caveat` warning located at the binding over
  the selected days (the Operator's 2026-10-19 warn-not-hold call); an automatically
  added key's caveat is located at its source.

#### Manual columns

A manual binding on a catalog source (reg-core DESIGN.md, "Manual items") is extracted
by its name from the steward's tables that serve the source (maintainer ruling
2026-12-17). It is the exception to "the holdings admit every column": the project
names a column the catalog does not describe, and the steward's curation of it is not
consulted beyond the checks below. Manual sources stay by hand: they have no held table
to resolve against.

- **Resolution.** In each file a catalog source's entries place, the manual binding
  names the held column (`holding_column`, every exported column, mapped or not) its
  stated `column` folds to (`fold_identity`, as held spellings are matched). The column
  takes the file's own name for it, its storage, `lopnr`, `packed` and `stata_name` as
  any column, role `manual`, and one reference per span of the source's days in the
  file: `binding` the manual binding's index, `table` the source's, `variable` null,
  `spelling` the stated name, no `release`. It sorts by (source, binding) among the
  ordered columns, so it keeps the project's request order, before the keys. The stated
  type is not in the order file: the runner writes by the server's storage, as for every
  column.
- **Refusals**, located at the binding and each reported once across the source's files
  (partitions, yearly tables): `manual_column_missing` when a file lacks the name, naming
  the source's years in that file. A column missing from some of a source's files
  refuses the source (`simplify:` in `materialize.rs`: adopt the `coverage_gap` partial
  rule with a manual clip if researchers hit it). `manual_column_ambiguous` when two
  columns of a file fold to the name (`ID` and `Id` in a case-sensitive table).
  `manual_column_orderable` when the holdings map the column to a variable, or the order
  already adds it (ordered, a row key, a carried key or the period column). Its message
  says what to do: remove the manual binding when the file already has the column; bind
  the variable whose mapping for the source's table covers every requested day; bind a
  variable for the years it covers and ask the steward about the rest; ask the steward
  when the column holds a variable only in other years or tables. A manual twin of an orderable column would also collide
  with it in the file.
- **Warnings.** The `manual_item` on a catalog source is a warning, naming each column
  (and "an identifier" when stated so); on a manual source, where nothing is extracted,
  it stays an info. `manual_column_unmapped` when the steward declines the column
  (`unmap`), quoting its reason; the column carries that reason as `declined`, which the
  runner prints. A steward's `unmap` stays in its holdings, and the catalog does not
  show the column: the order overrides the decision for this project only, in view of
  the data manager and the approver. `hold` and undecided columns get no extra finding.
  `manual_type_differs` when the stated type's storage family is not the held one's, or
  when the column is a löpnummer (`lopnr`) stated as anything but `identifier`: the
  warning then names it a person or unit number, so the approver sees an identifier
  the project did not declare as one. The mock draws the stated type and the real file
  has the stored one. The runner's `manual` line names a löpnummer the same way.
- **Order file contract.** Reading an order file (`reg_core::manifest`) checks each
  column against its role: a `manual` column has references, each with a null
  `variable`; every other column's references name one; `variable` is required, null or
  not; only a `manual` column carries `declined`, never empty. `extract.R` checks the
  role and `declined` the same way; it does not read the references.
- **What is lost** against a catalog column: the steward's review of meaning and
  spelling, the catalog's definition, value set and classification checks, the
  provider's `sensitive` and identifier flags, `mapping_caveat`, and code filters
  (refused on a manual binding). What stays: the column must exist in a table the order
  already extracts, so it adds no table, row or delivery; storage drift and type
  refusals apply on MONA; row keys stay the declared ones; and nothing leaves MONA but
  through the export gate.

### Row filters by code

#2604 (overnight 2026-11-24; "ruling N" is the Operator's numbered ruling, under the
maintainer's delegation), awaiting the maintainer's review.

An order selects rows by period only. A trial project's extract (2026-11-24) delivered
prescriptions (LMED) 2015–2026 as one file of about 1.5 billion rows, most of 33 GB,
for a project that needs a few ATC groups. A code filter only removes rows from a file
the order already plans: it changes no file, column, key, reference or clip. Spell
tables stay unfiltered (maintainer ruling 2026-11-21 on #2608).

#### Contract and checks

**Project contract.** A catalog binding may carry `filter`, the codes of that variable
the project wants rows for:

```json
{"variable": "sos/lmed/atc", "filter": {"codes": ["R03AC02"], "prefixes": ["N06A", "N05"]}}
```

A row is kept when the binding's column equals one of `codes` or starts with one of
`prefixes`. At most one binding of a source has a filter (ruling 1: one variable per
source; equality or prefix only). The filter sits on the binding, not the source,
because the binding already resolves the variable to its physical column in each file;
a filter naming a variable the source does not order would need a second resolution
path. A researcher who wants the rows but not the column still orders it: the column is
small and makes the selection visible in the data.

Structural refusals (reg-core, located at `/sources/{s}/bindings/{b}/filter...`):

| Code | When |
| --- | --- |
| `invalid_field_type` | `filter` not an object; `codes` or `prefixes` not a list of strings; a blank entry; an entry outside printable ASCII (see "Runner") or longer than 64 characters (`CODE_ENTRY_MAX`, checked again by the runner) |
| `unexpected_field` | a field other than `codes` and `prefixes`; `filter` on a manual binding |
| `filter_empty` | neither list has an entry |
| `filter_duplicate` | an entry repeating an earlier one in its list |
| `filter_multiple` | a second binding of the source with a filter (located at the second) |

Order-check findings (the logical `order`, so `validate` reports them on every catalog;
ruling 2). The codes a filter is checked against are the union, over the binding's
selected segments, of each segment's value set and, when it has one, its classification
version's value set (`vs_item.code_text`): LMED's ATC column is bound to the ATC
classification, whose codes are wider than the delivered value set.

| Code | Level | When |
| --- | --- | --- |
| `filter_variable_not_coded` | error | a selected segment has `coded = no`, or is an identifier (a key list is the separate cohort filter, ruling 6) |
| `filter_type` | error | a prefix on a variable whose catalog type is not `text`, or an exact code that is not an optional `-` and 1 to 18 digits on an `integer` variable (the range the runner binds as `bigint`); other types (`decimal`, `date`, ...) refuse any filter |
| `filter_code_unknown` | error | an exact code in no checked value set, in either spelling (below), at `.../filter/codes/{k}` |
| `filter_prefix_unknown` | error | a prefix that starts no code of a checked value set, in either spelling, at `.../filter/prefixes/{k}` |
| `filter_codes_unchecked` | warning | no selected segment has a value set or classification: the codes are passed on unchecked |
| `filter_code_spelling` | error | an entry with a dot on a variable stated `undotted` (below), at `.../filter/codes/{k}` or `.../prefixes/{k}` |
| `filter_spelling_unstated` | warning | the filter selects only one spelling of an entry, at `.../filter/codes/{k}` or `.../prefixes/{k}` |

**Spelling.** A delivery may write a classification's codes without its marks
(ICD-10's dot, ICD-8's comma). A gated export from a trial project published no
diagnosis code with a dot, so there a filter on `I21.9` selects no rows, and `I219` was
refused. Where the catalog does not state how a column is delivered, a code or prefix of a
classification written with a mark is accepted with or without it, and
`filter_spelling_unstated` names the spelling the filter leaves out. A dotted entry on
a column with no list gets the same warning. A mark on a code of a value set alone is
part of the code. Nothing is rewritten: the order file carries the project's text, and
listing both spellings selects the rows however they are written. An integer column has
one spelling.

**The stated spelling.** Curation may state a variable's `code_spelling`, one value,
`undotted`: the delivery writes its codes without dots. Absent means unknown. `set
code_spelling` takes a `var:` subject, global or steward; the artifact holds it on
`variable`, `segments` and `show` serve it, and `reg-build diff` compares it. It is one
value per variable, not per period, and speaks of dots only. State it where a delivery
shows the variable's codes of four or more characters without a dot; a column that
shows only three-character codes is not evidence. On such a column a dotted entry is
`filter_code_spelling`, whether or not the column has a code list, and the other entries
are checked against the listed codes with their dots removed, with no
`filter_spelling_unstated` for a dot (a comma still warns). A followed binding is
refused only where every variable it is served from states it. `reg-mock` writes such a
variable's codes without dots, and holds a column to the spelling where every variable
in it states it.

`coded = unknown` is admitted like `yes`. A code valid in one selected segment and not
another is admitted: codes come and go across years, and the union is what the file
can hold.

**Order file.** Each file gets an optional `code_filter` beside `row_filter`:

```json
"code_filter": {"column": "ATC", "codes": ["R03AC02"], "prefixes": ["N05", "N06A"]}
```

`column` is the physical column that places the filtered variable in this file.
`codes` and `prefixes` are sorted, each once, and a prefix another kept prefix covers is
dropped (`N06A` goes when `N06` is kept). A code a prefix covers stays: SQL Server's `=`
ignores trailing spaces and `LIKE` does not, so the two can keep different rows. A row passes the file when it passes
`row_filter` (if any) and `code_filter` (if any).

Materialization (ruling 3). Blocking findings are located at the filtered binding's
`filter`; `code_filter_union`, `code_filter_dropped` and `filter_too_large` at the
source, as `row_filter_union`:

- Sources sharing a file: when every source with an ordered column in the file filters the
  same physical column, the file's `code_filter` is the union of their entries; each
  source whose own entries are narrower gets the info `code_filter_union` ("This table
  shares its file with another table of the project, so the file keeps rows with
  the codes ..."), as `row_filter_union`. When any of them does not filter, or they filter
  different columns, the file has no `code_filter` and each filtering source gets the
  info `code_filter_dropped` naming the reason. The file then keeps the union of the
  period ranges and the union of the code lists independently, a superset of each
  source's own (period and code) selection; the findings say so, as today.
- A file of the source that does not place the filtered variable (a partition member
  without the column, a projection) cannot be filtered: blocking `filter_column_missing`.
  So is a file whose column holds the variable over only part of the days the file serves
  the source, since the filter would drop the other rows in every column; a gap inside a
  requested year the column holds in part is let through, as a clip would be (#2409).
  So is a file where the variable is placed in two physical columns over the file's days
  (`filter_column_split`), and so is one whose filtered column holds another variable in
  rows the runner reads (`filter_column_mixed`): by the holdings' mappings of the column
  over the days the file reads (the row filter's, or the whole delivery without one),
  requested or not. A column of the `Owners` kind holds one variable in 2017 and another
  in 2019 with no period column, so a filter on the 2017 variable would also read, and
  wrongly keep or drop, the 2019 rows. The variable's own mappings are those that serve
  its references, a successor hop's included. Days a blocked placement left to rival owners
  (a holdings notice with candidates, such as `ambiguous_delivered_owners`) refuse the
  same way where the file reads them: their rows' variable is unsettled. All three are rare; narrowing the period or
  removing the filter is the remedy and the message says so. A source with only row keys in a file neither filters nor widens it
  (a `simplify:` in `code_filter`).
- The held storage decides how the runner compares: `char`, `varchar`, `nchar` and
  `nvarchar` take codes and prefixes; `tinyint`, `smallint`, `int` and `bigint` exact
  integer codes only, and so does `float`, in which SCB stores whole-number codes, below
  2^53 in magnitude: above it SQL Server rounds the bound `bigint` to the column's `float`
  (`CodeFilter::selects`, whose twin is the runner's `check_codes`). A prefix, a non-integer
  code or a larger one against such storage, or any filter against other storage (`text`,
  `ntext`, `bit`, `real`, decimal, money or date), blocks (`filter_storage`).
  A column the order marks `lopnr` blocks as `filter_variable_not_coded`, whatever the
  catalog's identifier flag says. The catalog type was checked at the order check; this catches a
  holdings storage that differs from it.
- More than 1,000 entries in a file's union, or more than 2,100 parameters with the row
  filter's period bounds, blocks (`filter_too_large`): every entry and every bound is one
  bound parameter, and `sp_executesql` takes at most 2,100. The runner refuses the same
  (`CODE_FILTER_MAX`, `PARAMS_MAX`). simplify: parameters, not
  a temporary table; move to a table-valued load if a real order needs more codes.

**Runner** ([runner design](../reg_mona_runner/DESIGN.md), "SQL", ruling 4). The terms
are bound parameters, never SQL text: an exact code is `col = @pN` (bound as text, in a
parameter of the column's own kind: `varchar` or `nvarchar`, or `bigint`, which SQL
Server converts exactly within that bound), a prefix `col LIKE @pN` with the bound
value the prefix with `[`, `%` and `_` escaped as `[[]`, `[%]`, `[_]`, plus `%`. The
comparison runs under the column's own collation, so the filter can use an index on the
column; codes are matched as SQL Server compares them there (MONA's default collation
ignores case, the catalog's codes are upper case). A NULL code passes no term. Entries
are printable ASCII (refused otherwise, at both ends): a non-ASCII parameter has not
been shown to reach SQL Server intact from R on MONA, as non-ASCII names had not
(simplify: lift the rule by binding such entries as the `NCHAR()` expression `sql_text`
already builds, once a value set needs one). The pre-count uses the same `WHERE`.
`run_log.csv` keeps its columns: `rows` is the rows the filter kept, `filter` describes
the code filter after the period filter (`ATC: 1 code, 2 prefixes`), and
`rows_without_period` counts rows that pass the code filter but have no period value,
since rows the code filter drops would be gone in any case. No count of rows before the
code filter: it would be one more scan of the largest tables.

**Packed columns** (maintainer ruling 2026-11-25; "Packed code columns" under the
holdings). On a column the order file marks `packed`, an entry matches any code of the
value, not the whole value. "Any diagnosis U09" is the usual question; matching a code
at a given position is out of scope. The order check is the same as on any column: each
entry is one code, checked against the value set and classification. Materialization
adds two refusals, both `filter_storage`: an entry that contains the column's separator
(it would match across two codes), and, through the holdings reader, any storage but
`char`, `varchar`, `nchar` and `nvarchar`. With the separator `s` bound once per file as
`@s`, the runner's terms are:

- exact code `c`: `CAST(@s AS max) + v + @s + N'.' LIKE @p`, bound as `%` `s` `c` `s` `%`;
- prefix `p`: `CAST(@s AS max) + v LIKE @p`, bound as `%` `s` `p` `%`;

where `v` is `RTRIM(col)` on `char` and `nchar` storage and `col` otherwise, and `max`
is `varchar(max)` or `nvarchar(max)` like the parameters. Concatenating non-max strings
truncates the result at 8,000 bytes, which would cut the last code of a full-width
`nvarchar(4000)` value; the `CAST` keeps it whole. Each term is

bound with `[`, `%` and `_` escaped in `s`, `c` and `p` as for any prefix. These are the
four token-boundary cases (the whole value, first, last or inner code) in one pattern.
`RTRIM` drops a `char` column's padding, which would otherwise end the last code with
blanks before a separator that is not a space; a `varchar` value keeps its own trailing
blank. A leading, trailing or repeated separator
is an empty code and matches nothing. A NULL value makes the expression NULL and passes
no term. The `N'.'` ends the expression with a non-blank,
since `LIKE` ignores the trailing blanks of the expression it matches, which would drop
the separator after the last code when the separator is a space. The separator is one
more bound parameter, counted toward the 2,100. A packed term cannot use an index on the
column (its pattern starts with `%`): a packed filter scans the table, which is still
far less than extracting it.

**Mock** (ruling 5, [reg-mock design](reg-mock/DESIGN.md), "Generate"). Every row a filtered
file holds passes its filter: the spec carries the file's `code_filter`, and the
generator drops a row whose value in the column the filter does not admit (a value from
a unit attribute, or a missing one in a year the column is not held), as the runner
would. So that few rows are dropped, a filtered column is never missing and draws only
codes its filter admits. With a value set, it draws from the codes the filter admits; a
value set with no such code is left as it is, so the file has no rows; without one (`filter_codes_unchecked`), from the exact codes and the prefixes as written
(simplify: a prefix is drawn as itself, not completed to a longer code). The filter is
taken where the file's rows are decided: the manifest's `code_filter` in the delivery
layout, and in the standard layout the same union rule over the sources sharing the
table-year file, refused as the materializer refuses it (`filter_column_missing`,
`filter_column_split`, `filter_column_mixed`). The union rule is one function in `reg_core::manifest`, which both
`materialize_order` and `reg-mock compile` call.
A packed column (the order file's `packed`) draws one to three codes joined by its
separator, as many as its held width holds, from its code list or, without one, as
synthetic four-letter codes; in a filtered file a row passes when any of them is
admitted, and the drawn codes are the admitted ones, so every row passes. A project type
override on it must be written as text (`packed_type` otherwise) and keeps the held width;
no code may contain the separator (`packed_code`). A column also marked `lopnr` is a
löpnummer, written as int64.

**Out of scope** (ruling 6): cohort filters (a key list on MONA), a steward refusing a large unfiltered order, more than
one filtered variable per source, ranges and negation.

#### Versions and checks

- Project document 8.1.0 (below) for `filter`; every `project_hash` changes.
- The manifest version takes the step after #2656's (v5, the `lopnr` mark) for
  `code_filter`: 6; `extract.R` and `reg-mock` refuse every other.
- Packed columns (a separate PR by the maintainer's 2026-11-25 ruling): manifest version 7
  for the column's `packed`, `HOLDINGS_SCHEMA_VERSION` 15 for `holding_column.packed`.
  `CATALOG_SCHEMA_VERSION` unchanged.
- The new codes are findings, not error codes, so `errors.toml` is unchanged; the SPA
  titles them (`validation.ts`). The generated OpenAPI and project schema follow from
  `bash scripts/gate.sh regen`.
- The `project-data` skill learns `filter` (with the `values` tool to find codes); the
  plugin version is bumped.
- Tests (AGENTS.md, Testing policy): one materialize conformance case at the hardest
  case: two sources sharing a file, one filtering by code (the union and
  `code_filter_dropped`). One order case for `filter_prefix_unknown` beside an
  admitted prefix. The runner's testthat suite gains the manifest refusals only; the SQL
  is checked by hand on MONA.

### Spell overlap

#2608. A spell table (sickness or disability benefit) has a start and an end per row.
Filtered on its start, it loses spells that began before the request; on its end, spells
that end after it or are open. Such tables were delivered whole (from 1994 in a trial
project's order). The maintainer's 2026-11-25 ruling reverses the 2026-11-21 "spell tables stay
unfiltered" ruling and builds the overlap filter.

**The invariant.** A spell-filtered file is resolved exactly as an unfiltered file is,
over its whole delivery: keys, column references, clips and the mock's years do not
change. The filter only drops spells that end before the request or begin after it, so
the delivered rows are a subset of a delivery the order already covers. This is why
#2609 was closed: it resolved a spell-filtered file over the requested days, and every
later step (keys, references, clips, release attribution, projection precedence, the
mock) then met spells that began before them. In `materialize`, `extracted` returns
the whole delivery for a spell table, as for a table without a period column.

**Holdings.** A steward table may declare `period_end_column` beside `period_column`
(then the spell start); both share `period_encoding`. An end column without a period
column, naming the start column or naming a column the table lacks is
`holdings_period_column_invalid`. `holding_table.period_end_column_id` holds it, with
`CHECK (period_end_column_id IS NULL OR period_column_id IS NOT NULL)`; `verify`
re-derives it (`holdings_period_source_mismatch`) and refuses a foreign column, and
`reg-build diff --holdings` lists an end column added, removed or redirected (`spell_ends`). A row
key with `period_key = "column"` keeps reading the start. Declaring the columns on a
steward's tables waits for the release that ships this.

**Order file.** `row_filter` gains optional `end_column`. Ranges are computed from the
requested days as for any filtered file (union, widened to the encoding's grain, every
finite bound written). With `end_column`, a range keeps a row when
`start <= to` and (`end IS NULL` or `end >= from`); an absent bound drops its test.
`row_filter_widened` and `row_filter_union` are reported as for any filtered file, and
`rows_spell_overlap` in place of `rows_unfiltered`, to each source when the file holds
held days it did not request: "Spells that overlap your period are included, with the
days they cover outside it." It names no days, since a spell's reach is in its rows.

**Open ends.** A NULL end is an open spell. The runner reads the end through the same
`period_key` as the start, so blank text and an unreadable end (`20170230`) read as
NULL: such a spell is kept, never silently dropped. A high sentinel (`9999-12-31`,
`99991231`) already passes `end >= from`. simplify: no declared sentinel; add
`period_end_open = [...]` to the holdings table when a steward table closes open spells
with a low sentinel such as `0` or `19000101`.

**NULL start.** As for any filtered file (#2620): a row whose start is NULL or
unreadable is dropped and counted in `run_log.csv` (`rows_without_period`). A range
without `to` therefore tests `start IS NOT NULL` itself.

**Runner and mock.** `extract.R` resolves the end column's type after the start's,
checks it against the encoding, and binds each bound once (`to` against the start,
`from` against the end), so the 2,100-parameter count with a code filter is unchanged.
`reg-mock` draws a spell file's start and end against its ranges (the spec column's
`spell`): for a row of year Y it takes the first range that does not end before Y (else
the last), draws the start in Y no later than that range's `to`, and writes the end
(`Attribute::YearEnd`) as the later of Y's last day and the range's `from`. Every mock
spell then ends on or after its start and passes the runner's filter, including rows
in the years outside the request that a whole-delivery key reference brings in.

**Versions and tests.** Manifest version 8, `HOLDINGS_SCHEMA_VERSION` 16,
`CATALOG_SCHEMA_VERSION` unchanged. One materialize case (`spell-overlap`: a spell table
asked for its last two years, whose earlier identifier column the file must still
carry) and one holdings refusal (`spell-end-is-start`). The SQL is checked by hand on
MONA.

### Integer codes

Reader text (`char`) or `decimal` whose documented code list is all plain integers
publishes as `integer` (`reg-resolve/src/integer_codes.rs`). A plain integer is `0` or an
optional `-` and digits without a leading zero; a zero-padded, alphanumeric, decimal or
comma code keeps the column's type, and so does a code list that includes a non-integer
sentinel. The rule judges a whole published segment: every delivery in it must be of the
one reader type with such a code list, not `coded = false`, not classification-bound and
not an identifier; a curated row key that is not an identifier (a period column)
qualifies like any other column. Otherwise the segment keeps its type, so the rule never
splits a segment into two types. It runs in resolution after the segments are built and
before F1, so a type change between an integer segment and a text or decimal neighbour is
an ordinary `F1:type-change` notice.

A decimal column may hold amounts beside its codes (SCB types whole columns as float,
codes and amounts alike), so a decimal segment has more conditions (they replace the
2026-10-28 ruling, which left integer/decimal switches to curation, for this pattern):

- Each delivery's code list holds at least two codes that are not special. A special code
  is, by convention, one kept for a missing or special answer: negative, all 7s or all 8s,
  or 9s that may end in 5-8 (`9`, `95`, `99`, `998`, `9999`). A list of missing answers,
  or of one bound or zero (`0` "Ingen", `99` "Uppgift saknas"), annotates amounts. A
  single tick code therefore stays decimal too. A code that `set sentinels` declares for
  the value set is special whatever its digits.
- Every decimal segment of the column (one variable's spelling in one table) qualifies. A
  delivery without such a list may hold real amounts, and the rule never splits a column
  into integer and decimal years.
- No decimal segment that stays decimal, of any variable, has the same spelling in the
  same table on days the segment holds (in one release, as for rival claimants): several
  variables can share one physical column, amounts among them.

A segment the last two keep decimal keeps others by them in turn, to a fixed point, so no
column is decimal and integer over days it shares.

Curated > rule > source: a `set` may name a type only by its published name (`type-name`
refusal otherwise), so an override to text is `text`, which the rule never reads, and
`set type = "text"` pins a column as text. `decimal` is also the reader's name, so the
rule reads which statement made the claim: an adopted `set type = "decimal"` pins a column
as decimal, and is never a redundant set, even over a source decimal. An `assert`
transcribes a delivery in reader vocabulary, so it does not pin: the rule reads its `char`
or `decimal` like a source record's. Each
change the rule makes is provenance: an occurrence override on `type`, rule
`integer-codes`, with the stated type as its source value. A converted segment that now
matches an adjacent integer segment of one form joins it, as segment building joins
adjacent runs. The rule reads documented code literals only, never labels, MONA rows,
names or sampling, so a list of two or more ordinary integers on an amount column, in
every year, converts it; the pin is the remedy.

The adopted type is catalog metadata. Extract files take their types from SQL storage
(`reg_mona_runner/DESIGN.md`, "Types per format"), an SCB löpnummer as int64, so the
rule changes no `.dta`, Parquet or CSV byte; the holdings compiler's storage notices
compare it with the held storage as with any adopted type.

For a concrete pattern input, `DIA1` in the SV pivot is a diagnosis code slot: its
alphanumeric codes keep it text. `P1105_LopNr_PersonNr` and `P1105_LopNr_Barn_PersonNr`
in the FK child projection have separately evidenced recipient/child identifier roles
and stay text whatever their codes.

Mock generation is not a server capability. `reg-mock` runs on the researcher's
machine, offline, on catalog answers its `fetch` saves from the metadata operations (the
order, `segments`, `values`) over MCP, and a reviewed rules file; the hosted MCP exposes
metadata only. `reg-mock calibrate` also reads an export package that passed the export
gate and that the user has approved for model access: published aggregates, never rows. A
mock uses adopted types, lengths, value sets and classification pins, reads no MONA rows,
and refuses a type that would need a guess. Synthetic keys are
conspicuous and reused only across compatible identifier kinds, never real person
numbers. The design is in [`reg-mock/DESIGN.md`](reg-mock/DESIGN.md) (#707).

### Holdings checks

The logical `order` corpus (`conformance/cases/order`, run by `crates/reg-conformance`)
is the contract for availability clips, row keys, ambiguity, classification and
`validate` agreement. A physical corpus drives small readable storage-export and
curation inputs through the real holdings stage. Refusals assert located codes;
`reg-build verify` owns structural invariants.

Companion and crosswalk tables (`VaraText`, school-code crosswalks, FEK keys and
`LopNrByte`) are not ordinary observation variables. A small closed code set can be a
value set or classification; large lookups and crosswalks stay accounted physical
companions. No `companion_of` or automatic attach exists; `LopNrByte` needs explicit
reviewed selection. Its pseudonym values never enter the catalog or leave MONA.

The release checks (`crates/reg-conformance`, `--test release`) keep an independent
published-catalog SQL census of sampled whole-table orders and their repeat bytes. On a
steward pair the census also reads the holdings file: it samples the reference tables
the holdings place something in, binds only the variables placed there, and models the
holdings' own segments and row keys. A held-only sweep there checks that the browse
root, every register and table page, search and segments name only held ids (a table a blocked file routes to counts,
with its register and provider), since that
filter lives in each reader operation. The holdings release proof is release step 8g
(`reg-build diff --holdings` against the previous paired release), which compares the
orderable-column and held-period census and classifies every difference; a failed or
missing mapping is never dropped from the denominator. Real-artifact runs are maintainer
scheduled.

The MONA runner's testthat suite reads the materialize corpus's manifests and covers the
pre-database refusals only; extraction is verified by hand on MONA, with no SQL Server
suite ([runner design](../reg_mona_runner/DESIGN.md), "Tests").

### Steward facts

#2680 (maintainer rulings 2026-11-27). This is the list of every fact the holdings build
reads from a steward, the field it fills, where the fact comes from and what makes it
stale. A fact the build needs that is not listed here is a design gap. The census side,
`census.R` on the platform, and the census file format are in
[`reg_mona_runner/DESIGN.md`](../reg_mona_runner/DESIGN.md), "Census".

There are three sources:

- **census**: the database, read on the platform by `census.R` and exported as rounded
  counts, names and types. A census fact is stale when its object's fingerprint changes
  (columns, types and row count; outside the steward's stable schemas also a view's
  definition or run-time types), when the object is new, or when
  the census version of that measure changes; a key check also when the declared key
  or its löpnummer marks change; every census fact when the steward's delivery label
  changes (a new delivery).
- **documents**: the holder's delivery documents and metadata, pinned as evidence in the
  steward repository. Stale when a new delivery or a new document arrives.
- **ruling**: a reviewed decision by the steward or the maintainer, with its reason in
  the entry. Stale only when a new ruling replaces it, or when the object it names
  changes, which the build reports as a stale or unused entry.

Configuration that describes no data (`owner`, `scope`, `curation_root`, presentation,
`[pins]`) is not a fact and is not listed.

| Fact | Steward field | Source | Stale when | Build step that reads it |
| --- | --- | --- | --- | --- |
| Which objects and columns are held, column order, object type, storage type, length, precision, scale | `inputs.storage_export` (nine `INFORMATION_SCHEMA.COLUMNS` fields) | census (it writes the export) | an object is added, dropped or changed | possession, accounting, storage findings, `verify` |
| Which object kinds, schemas and name prefixes are published | the export's selection | ruling (the census's selection settings) | a new database or schema on the platform | possession |
| Whether one table name is in several schemas | reader `schema_keyed` | census (read off the export) and ruling | the export gains a schema | table identity |
| Which schemas share one person key | `[[space]]` in `steward.toml` | documents and ruling | the export gains a schema (refused as `holdings_space_unmapped`) | spaces, orders |
| What a table is: dated, timeless, lookup, excluded, unknown, and why | `[[table]]` `disposition`, `reason` | documents and ruling | a new table | possession, orderability |
| Which provider tables it delivers, and which primary release | `table_pids`, `release` | documents | a new table or delivery document | routing |
| The days a dated table holds | `delivery` | documents; census (rows per year of a declared period column), which wins where they disagree | a new or changed table | periods, clipping, cumulative dating |
| Partition label, projection parent and token | `partition`, `projection_of`, `projection_token` | documents and ruling | a new table | placement, duplicate rule |
| Which column carries the row's period, and how it is encoded | `period_column`, `period_end_column`, `period_encoding` | documents name the column; census confirms the encoding reads every non-null value | a changed table | row filters, row keys with `period_key = "column"`, spell overlap |
| What a received row is (entity and time components) | `[[table.key]]` | documents and ruling; census (duplicate keys among the declared components) | a new or changed table or document | row keys, orderability |
| Which variable a column holds, over which window, with which caveat; holds and unmaps; slot topology | `[[table.column]]`, its `mapping`, `slot_*` | documents and ruling | a new column or document | routing, matching |
| Whether a column is empty in a table | the reason of an `unmap` or `hold` | census (`values` published as 0) | a changed table | column decisions |
| Physical spellings that differ from the documented ones | reader `[[rename]]`, `[[rewrite]]` | census (the names) and documents (what they mean) | a new physical name | matching |
| Which columns are SCB löpnummer, and that every value converts to int64 | reader `[[lopnr]]` | ruling (which columns SCB pseudonymised); census (every value converts; a leading zero warns) | a changed table, or a new table with such a column | `holding_column.lopnr`, int64 delivery |
| Which columns hold several codes, and the separator | reader `[[packed]]` | documents (several codes per value); census (empty codes under the declared separator) | a changed table | `holding_column.packed`, code filters |
| Years a steward holds that the catalog does not document | `inputs.reference_occurrences` | documents and the export's storage facts (the five conditions, "Physical possession") | a new table or a changed column type | reference occurrences |
| Whether a table is cumulative | global curation `cumulative` | documents | a new delivery document | cumulative dating |
| Steward-only definitions, code lists and slots | supplemental curation, transcriptions | documents | a new document | supplemental semantic part |

The census counts only what this table's build steps read (its cost is per row and
per measure; `reg_mona_runner/DESIGN.md`, "Census"). One later consumer adds its
measure when it is built: integer keys of 16 digits or more, which a `.dta` order refuses
at 2^53 and `extract.R` finds only at extract time.

**From census files to entries** (maintainer and COS rulings 2026-11-27). The build reads
the pinned census file as one more steward input (`inputs.census`). A steward whose
holder gives metadata another way (IFAU's documentation API) writes the same census file
format from that source, so the build has one reader. With no census input the build
checks nothing below. It never authors an entry from the census.

The census names objects and columns only, so a census file read beside another storage
export could lay old counts on a same-named replacement column. The census file
therefore records the SHA-256 of the storage export its run wrote, and before any check
below the build compares it with the pinned `inputs.storage_export`: a mismatch refuses
(`holdings_census_stale`), naming both inputs. A delivery with an unchanged schema writes
the same storage export, so the digest alone would let an old census pass beside a new
delivery: the census file also records the delivery label it was taken under
(`census.delivery` in the steward's `extract-config.json`, which the coordinator changes
per delivery), and the build reads that file as a pinned input too
(`inputs.extract_config`, required with `inputs.census`) and refuses a label that
differs with the same `holdings_census_stale`. A source mapped from other metadata
records the digest of the export it was written with and its own label. A census object
the storage export does not hold refuses too, located by its census row: the files are
from different runs. The census file is read closed (an unknown measure or header field
refuses), and a count that is not 0 or a multiple of 10 is refused as malformed, since
the rounding rule is part of the format. The census
file's format is in [`reg_mona_runner/DESIGN.md`](../reg_mona_runner/DESIGN.md),
"Census". The checks:

- **Contradictions refuse.** An existing `[[lopnr]]` entry whose column the census shows
  failing (a storage `extract.R` refuses, or a published `not_bigint`, `not_whole`,
  `beyond_exact`, `spaces` or `not_digits` above 0, among those that apply to its
  storage) refuses the build with
  `config:lopnr=N: holdings_lopnr_census`. A positive `leading_zeros` is a warning
  instead: the key converts, but is written without its zeros, so two keys may collide.
  An existing `[[packed]]` entry refuses with `config:packed=N: holdings_packed_census`
  only on evidence that its separator contract is broken: `empty_token` above 0 for its
  separator (an empty code), the one separator measure the census counts. A separator the census does not
  profile has no evidence either way and is listed under coverage (the census adds a
  candidate in a new measure version). Each names the
  entry by position, never a physical name, and `reg-build verify` re-derives both from
  the pinned census file. Failing at the build, not at extract time, is the fail-fast
  rule: a refused key otherwise surfaces as exit 8 in a researcher's order.
- **Proposals are a worklist** in the build report, committed by a reviewed steward PR,
  never applied (ruling 5). It proposes no `[[lopnr]]` or `[[packed]]` entry
  (maintainer, 2026-12-07): the census profiles only the columns those entries already
  mark, so it discovers neither. Which columns are keys is the catalog's identifier
  flags (a marked column whose variable is no identifier already refuses,
  `holdings_lopnr_not_identifier`) and the steward's ruling that SCB pseudonymised it;
  which columns hold several codes is the documents'. A comma in values does not tell
  text from a separator, and the per-row text profile of every column was most of the
  census's cost.
  - `period_encoding`: a declared period column whose census `not_read` under the
    declared encoding is above 0, with an encoding whose `not_read` is 0, if one is. A
    `year` proposal also needs `not_year4` 0, since `extract.R` reads any whole number as
    a year (a numeric `yyyymm` column holding `202013` fails `yyyymm` but reads as a
    year).
  - `delivery`: a dated table whose period column's years (the census's rows per year)
    disagree with its authored `delivery`, when the census read those years under the
    declared `period_encoding` (each year measure names its encoding,
    `year:<encoding>:<yyyy>`; the census reads years only for the period columns its
    settings declare, under the encoding declared there, so years under another encoding
    come from a stale `census_periods` list and are a coverage item, never a delivery
    proposal). Delivered data wins over documents (ruling
    2026-11-14), so the worklist proposes the data's years. Not for a spell table (one
    with `period_end_column`): its period column is the spell start, so start years miss
    the years a spell runs through (a 2019 to 2021 spell shows 2019 only). Its `delivery`
    stays with the documents, and no correction is proposed from the census.
  - Row keys: a declared `[[table.key]]` whose census shows duplicate or null key rows.
  - Coverage: a `[[packed]]` column without its separator's `empty_token` measure (a
    separator the census does not profile, a column missing from the census settings'
    `packed`, or a mapped census without the measure); a `[[lopnr]]` column without
    `not_bigint` (`lopnr_unprofiled`: missing from the settings' `lopnr` and from every
    declared key); a held object the
    census file does not list, or lists as failed; a column of a listed object it has no
    row for; a declared key the census file has not checked, or checked on other columns
    or marks (a key declared since the last run is checked on the next); and a declared
    period column with values but no years under its declared encoding (a stale
    `census_periods` list).

  The worklist is the report's `census` object, one list per item kind above
  (`period_encoding`, `delivery`, `row_keys`, `coverage`), in table then column
  order, with the census's delivery label and database; the build prints one warning line
  with the list sizes, and one per `leading_zeros` warning.
- **Keys for the census.** The census checks each table's declared row key, so it must
  know the key's physical columns, which only the build resolves (a key names
  variables). The build report lists them per table (`census_keys`: schema, table,
  columns with each one's `[[lopnr]]` mark, the period column where
  `period_key = "column"`; a constant period supplies no column), and the steward copies
  that list into the census settings
  ([`reg_mona_runner/DESIGN.md`](../reg_mona_runner/DESIGN.md), "Census"), whose `keys`
  entries take the same shape (`schema`, `table`, `columns` of `{name, lopnr}`). The
  census file records the columns and marks it checked, which is how the build finds a
  stale list. A key's columns are, per stretch of its period over which the same columns
  supply it, its entity then time variables' columns mapped there, by ordinal, then the
  period column: a key variable renamed between deliveries is one entry per column,
  never a composite of both. Identical lists of one table are one entry. The census
  checks each list over the whole object, so it may show nulls or duplicates from days
  other columns supply (a `simplify:` ceiling in `holdings/census.rs`).
- **Period columns for the census** (COS 2026-12-02). The census publishes years only
  for declared period columns: a year label from any other column publishes a value (a
  birth year, a code that parses as a month or a year), not a period. The build report
  lists them per dated table (`census_periods`: schema, table, the `period_column`'s
  physical name and its `period_encoding`; a spell table's start column too), in the
  census settings' `periods` shape, and the steward copies the list in beside
  `census_keys`.
- **Marked columns for the census** (maintainer 2026-12-07). The census profiles a
  column as a key only on a declared key's columns and the `[[lopnr]]`-marked ones, and
  as packed codes only on the `[[packed]]` ones. The build report lists the marks as
  physical columns (`census_lopnr`: schema, table, column; `census_packed`: the same
  and the separator), in the census settings' `lopnr` and `packed` shapes, and the
  steward copies them in beside `census_keys`.

  All four lists are in every holdings build report, with or without a census
  input, so the first run has them; a subcommand would need its own compile to resolve
  keys to columns. A period
  column declared since the last census run gets its years on the next. A new table has
  no declaration yet: the documents name its period column, or the agent writing its
  entry asks the user. The census does not profile undeclared columns for date shapes
  (2026-12-07), so it suggests no candidate. Once the column and encoding are declared in
  `periods`, the next census run counts its years; without an answer a rerun cannot help.
  The holdings build then checks the authored `delivery` years. The steps are in the runner README,
  "A new table in a delivery".

`reg-build diff --holdings` then shows what changed between two builds: new tables to
place, new keys, packed columns or encodings to declare, and years that disagree with
`delivery`.

**Facts across columns** stay ruling text with no counts kept (COS, 2026-11-27).
Conclusions such as "a label column is one to one with its code" or "the dispensing year
is the year of the dispensing date" support column decisions and owner choices. They
rest on one-off aggregate checks; the census profiles one column at a time, apart from
the declared key, and does not cover them.

## Project semantic validation

The validate operation runs the supported-version decision, then the structural
validator ([reg-core/DESIGN.md](reg-core/DESIGN.md)), and concatenates their issues with
the order check's findings ("The logical order"). A failing project is a result, not an
error. A structural failure skips the catalog layer, so a rejected document costs no
catalog read. `validate`'s `ok` is true exactly when `order` returns a logical order. On
a steward server `validate` and `order` also run the holdings stage of
`materialize_order`, so `ok` is true, and `order` succeeds, exactly when
`materialize_order` would not block: a variable the steward does not hold is
`mapping_missing` at check time, not when the coordinator makes the order (#2194). A
steward `order` that succeeds carries the holdings stage's warnings with its own, and
the order file's clips in place of the logical ones, each entry cut to its binding's
delivered days and each row key to its table's: a `coverage_gap` is not listed as
delivered (#2220). Each entry also carries the column name the held files use over its
days, split where that name changes, as row keys already do: a held file can name a
column otherwise than the catalog (`AvgAr` for `avgar`). Days several differently named
columns deliver at once (a slot family's members) keep the catalog spelling (#2409).

**The project's catalog.** Once the document passes structural validation, and
before any other refusal (`materialize_order`'s `holdings_unavailable` included),
`validate`, `order` and `materialize_order` compare the project's `catalog` with the
one served (the steward's id, or `global` with no holdings; `context` reports it). A
difference is one error, `catalog_mismatch` at `/catalog`, reported alone: every other
finding would answer for a catalog the project is not on. reg-core keeps no list of
stewards, so this is also the only check that the named one exists. Moving a project to
another catalog is a hand edit of the field, not a feature. `reg-mock fetch` needs no
check of its own: it asks the server, which refuses. The SPA leaves a project drafted
on another catalog as it is (no study-window clamp at open) and checks it even when it
has no tables, so the mismatch is shown.

### Project document 10.1.0

`schema_version` `10.1.0` adds the optional `stored.date_encoding` and
`stored.special_values` on catalog bindings: how the delivery writes a date, and what it
holds in place of one ("Date encodings"). Every `project_hash` changes. A 10.0.0 document
is re-authored by setting `schema_version`; 10.0.0 below holds otherwise.

### Project document 10.0.0

`schema_version` `10.0.0` records delivery facts in `project_data.json` so
`mock_rules.json` (version 3) keeps only mock choices (#2597, part of #2984): per-source
`unit` (`person` | `firm`), `unit_key`, and `delivery` (`path`, `file`, `files`,
delimited text `layout` moved from mock rules, and `period: {column, end_column?,
encoding}`, replacing #2670 item 2's manifest v10); and per-binding `stored` (delivered
column name and/or physical `StoredType`) and `statistics` override (`code` | `number` |
`date`, refused beside `type = "identifier"`). On a steward server, `validate`, `order`
and `materialize_order` refuse any `delivery` or `stored` fact on a catalog source that
the order file already gives (`delivery_in_manifest`: `path`, `file`, `files`, `layout`,
`stored`, and `period` on a row-filtered file; `delivery.period` is permitted when the
source's files have no `row_filter`, and manual sources keep their delivery facts). Every
`project_hash` changes. A 9.0.0 document is re-authored by setting `schema_version`; 9.0.0
below holds otherwise.

### Project document 9.0.0

`schema_version` `9.0.0` renames the required top-level `reg_meta_version` to
`regkit_version`, which holds the toolkit release as plain `X.Y.Z` (the release tag is
`vX.Y.Z`; installer design, 2026-12-15). `/api/context` reports the same field under the
same name, and `API_VERSION` 8.0.0 carries that rename. Every `project_hash` changes. An
8.1.0 document is re-authored by setting `schema_version`, renaming the field and
writing its value as plain `X.Y.Z` (`reg_meta/v0.105.0` becomes `0.105.0`; the structural
layer checks only that it is a string); 8.1.0 below holds otherwise.

### Project document 8.1.0

`schema_version` `8.1.0` adds the optional catalog-binding field `filter`
(`{codes, prefixes}`), the codes of the binding's variable the project wants rows for
(#2604; "Row filters by code").
Its structural and order-check refusals are listed there. Every `project_hash` changes.
An 8.0.0 document is re-authored by setting `schema_version`; 8.0.0 below holds
otherwise.

### Project document 8.0.0

`schema_version` `8.0.0` makes the top-level `extract_format` required (maintainer
ruling 2026-11-20). An absent field meant `dta`, then `parquet`; a required field has
no default to disagree about, and the extract runner already requires it in the order
file. Absent is `missing_required_field` at `/extract_format`; the other rules are
5.2.0's. No reader supplies a format: `materialize_order` and `reg-mock compile` take
the project's. Every `project_hash` changes. A 7.0.0
document is re-authored by setting `schema_version` and stating `extract_format`; 7.0.0
below holds otherwise.

### Project document 7.0.0

`schema_version` `7.0.0` adds the required top-level `catalog`: `global` or a steward
id, the catalog the project is drafted on and ordered from (#2566; design note and
maintainer ruling 2026-11-19). It reverses 5.0.0's removal of `steward`
([reg-core/DESIGN.md](reg-core/DESIGN.md), "Logical selection, not physical delivery").
The field names the catalog by id only, never its URL (the user's MCP configuration)
or a version (`regkit_version` records the release). The structural layer checks its
shape (`missing_required_field`, `invalid_field_type`, `invalid_slug`); the comparison
is above. Every `project_hash` changes. A 6.3.0 document is re-authored by setting
`schema_version` and adding `catalog`; 6.3.0 below holds otherwise.

### Project document 6.3.0

`schema_version` `6.3.0` adds the optional catalog-source field `releases`: the names
of the primary releases that serve the days two of the table's releases share
("Concurrent releases"; maintainer ruling 2026-11-16: an order names a release by its
name, required only on shared days). The structural layer refuses an empty list or a
non-string or blank name (`invalid_field_type`), a name repeating an earlier one under
case folding (`duplicate_release`), and `releases` on a manual source
(`unexpected_field`: a hand-entered source has no catalog releases). The order check
resolves each name (`release_unresolved`, `release_outside_period`). Each order entry
and row key gains `release`, the release it is delivered from on a shared day and
`null` elsewhere. Every `project_hash` changes. A 6.2.0 document is re-authored by
setting `schema_version`; 6.2.0 below holds otherwise.

### Project document 6.2.0

`schema_version` `6.2.0` adds manual items: data the catalog does not document, entered
by hand (a trial project's report, maintainer 2026-11-13). A binding with `manual` in
place of `variable` is a column the delivery has that the catalog does not describe; a
source with `manual` in place of `table` is a file or years the catalog has no table for.
The shape and structural rules are in [reg-core/DESIGN.md](reg-core/DESIGN.md) ("Manual
items"). What each tool does with them:

- **Order check.** A catalog source is checked over its catalog bindings, and keeps at
  least one; its manual bindings are skipped (no resolution, no clip, no
  `binding_type_differs`). A manual source gets no catalog check, only the
  document-only rules `source_outside_window` and `period_not_orderable`. Each source
  with manual items gets one `manual_item` at `/sources/<i>` naming its manual
  columns, not one per column: `order.manual` already lists each (Operator, Q9). It is a
  warning on a catalog source, whose manual columns the order file extracts, and an info
  on a manual source ("Manual columns"). It is emitted by the order check, so it reaches
  `validate`, `order.findings` and the order file's `findings`. On a steward the
  holdings stage resolves a catalog source's manual columns ("Manual columns") but never
  makes one `mapping_missing`, a gap or a clip, and a project with no catalog source
  skips that stage (it would otherwise block on `database_required`).
- **`LogicalOrder.manual`** lists each manual binding, by source then binding:
  `source`, `binding`, the stated `column`, `type` and `display_name`, the source's
  `table` (a catalog source) or its `provider_name` and `register_name` (a manual
  source), and the source's requested `period`, unclipped since nothing says where it
  is delivered. Codes are not copied; the project is their one home. Putting them in
  `entries` would null its required catalog fields.
- **The order file** extracts a catalog source's manual columns by name from the
  steward's tables ("Manual columns", manifest version 9, 2026-12-17). A manual source
  has no held table, so the data manager learns of it from its `manual_item` finding and
  adds it by hand. A project whose sources are all manual
  has nothing for the runner, which refuses an empty `files`, so `materialize_order`
  refuses it with `order_manual_only` (usage, 422), checked beside `project_unnamed`;
  `validate` and `order` accept it. That is the second exception, with
  `project_unnamed`, to `validate`'s `ok` matching a `materialize_order` that does not
  block.

Every `project_hash` changes. A 6.1.0 document is re-authored by setting
`schema_version`. Nothing else changes: 6.1.0 below holds otherwise.

### Project document 6.1.0

`schema_version` `6.1.0` adds the optional top-level `linkage`, a closed
`{"database": <string>}`: the steward database (linkage space) the order draws from. The
structural check tests the shape only (`unexpected_field`, `missing_required_field`,
`invalid_field_type` under `/linkage`); whether the id is one of the steward's, and
whether the steward needs one, are holdings findings ("Linkage spaces"). Optional fields
hash as `null`, so every `project_hash` changes (maintainer, 2026-11-06). A 6.0.0
document is re-authored by setting `schema_version`.

Nothing else changes: 6.0.0 below holds otherwise.

### Project document 6.0.0

`schema_version` `6.0.0` makes the binding `type` an optional override of the catalog
type for the whole binding, in the catalog's published names (`integer`, `decimal`,
`text`, `date`, `datetime`, `boolean`, `geometry`, `uuid`, `binary`, `identifier`), and
removes `id_subtype`, `numeric_subtype`, `date_format` and `datetime_format` (#2071,
maintainer G10–G12). Absent means the catalog type. A 5.x type name is
`invalid_enum_value`, a removed field `unexpected_field`, an explicit `null` type
`invalid_field_type`. The extract's storage is the steward's SQL type, so the override
reaches no order file; the order check compares it with the catalog
(`binding_type_differs`, "The logical order"). A 5.2.0 document is re-authored by
deleting `type` and the four fields.

Nothing else changes: 5.2.0 below holds otherwise.

### Project document 5.2.0

`schema_version` `5.2.0` adds the optional top-level `extract_format`, one of `dta`,
`parquet` or `csv`: the file format of the order's extract files, one per project. It is
a string; an explicit `null` is `invalid_field_type`, any other string is
`invalid_enum_value`, both at `/extract_format`. Through 7.0.0 the field was optional
and the order file resolved an absent one to a default; 8.0.0 requires it ("Project
document 8.0.0").

Nothing else changes. The field tables and rules below hold for 5.2.0, except that
`extract_format` is a known top-level key.

### Project document fields (5.1.0 and later)

Optional boolean `follow_successor` on variable bindings (default false) arrived in
5.1.0. The reader takes its own version exactly (`unsupported_schema_version`), with no
migration path. The tables give each field and its reason.

Source:

  | Field                  | 5.1.0                                    | Why                                                                                                                                                                                                    |
  | ---------------------- | ---------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
  | `register_variant`     | replaced by `table`: a table's public id | v4 has tables, not variants (design §2.2). A 2-part id names a register with one implicit table; for a register with named tables it is `table_is_register`.                                           |
  | `period`               | same grammar                             | `_default` now means "a timeless table" (design §2.1), checked against the catalog (`period_default_on_dated_table`).                                                                                  |
  | `edition`, `qualifier` | removed                                  | Selecting an edition or a qualifier is deferred until curation; the primary segments serve every order (final over preliminary). A preliminary-only window orders with the `preliminary_data` warning. |

Binding and panel:

`follow_successor` is optional and accepts only a boolean; explicit null is refused.
Absence and false leave order routing unchanged. It belongs to a binding's variable, not
a source, panel or other object (unknown keys remain `unexpected_field`). Every binding
must resolve to a variable; a non-variable reference is `fqid_unresolved`, also when the
field is present and false.

With true, follow incoming variable-to-variable `continues` rows, regardless of whether
their provenance is source or curated. Retain the original binding index, display name
and type declarations, but emit each entry with its actual variable, provider, register,
table, spelling and form. Each hop starts at the later of the predecessor's exclusive
coverage end and the relation's stated start day. Never replace an earlier window or
fill an internal gap in the predecessor. Follow transitively, including intermediate
variables outside the requested period; stop when no requested day remains or no
successor exists. A missing interval between hops is explicitly clipped. No date is
inferred for an undated relation.

A successor remains a separate register-scoped variable. Prefer the source's explicit
table succession chain when the successor occurs there, honoring its dated table
routing. Otherwise use the successor's segment tables, requiring exactly one table per
requested day. This also permits a cross-register successor without inventing a
cross-register variable or a new source. Those serving tables contribute their own row
keys. Overlapping candidate tables are `ambiguous_window`, never an arbitrary table
choice.

When the request extends beyond a predecessor's end, multiple successor rows or an
undated successor block with `variable_replaced` at error level. A cycle or a hop that
cannot advance is `ambiguous_window`. Ordinary segment checks still apply: ambiguous
successor segments block with `ambiguous_window`. Every uncovered requested successor
window blocks with `outside_availability`: withheld occurrences retain no variable
identity, so missing successor coverage cannot safely be treated as an ordinary clip.
This is deliberately conservative even for a terminal successor. A withheld identity
absent from the published catalog cannot be invented or resolved by its label. Only
published relation endpoints can be followed. Ordinary bindings and the predecessor
retain explicit clipping; preliminary data remains a warning. A refusal blocks the whole
order with the existing structured findings, never returns a partial order.

  | Field                                     | 5.1.0                                                    | Why                                                                                                                                                                                                                                                                      |
  | ----------------------------------------- | -------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
  | `value_set`                               | replaced by `classification`: `class/<family>/<version>` | A value set is content-addressed by hash in v5; the pin selects an exact curated class version (schema §2.2). Missing versions are `fqid_unresolved`; unrelated versions are refused.                                                                                    |
  | `representation`                          | removed                                                  | A spelling is evidence, not a selector (design §7). The order check splits by form and returns the spelling per window. Where two spellings claim a window it is `ambiguous` and blocks; curation fixes it, a pin does not.                                              |
  | `type`, `display_name`, subtypes, formats | unchanged                                                | The researcher's declared output column. Nothing in v4 replaces it.                                                                                                                                                                                                      |
  | panel `members`                           | source names only                                        | The member object form existed only to override keys.                                                                                                                                                                                                                    |
  | panel `entity_key`, `time_key`            | removed                                                  | Steward keys come from the pinned holdings table's declared entity/time requirements, not identifiers. Reference-only orders use the catalog's curated row-key segments; their time axis is the member table's `time_point` / `time_start` segment, else the source period. |

A panel is a named grouping of sources with a comment. Which keys join across members is
the researcher's call; the order check does not compare them.

Catalog rules are the order check's, listed in "The logical order": `fqid_unresolved`
(also for an unknown table or classification), `retired_ref`,
`period_default_on_dated_table`, `period_on_timeless_table`, `variable_not_in_table`,
`table_is_register`.

## Search

`search` reads the primary FTS5 index `search` (columns `name`: pid
and delivered spellings; `label`: labels; `body`: definitions, register/table
descriptions and document text), plus `search_description` for the curated variable
description; a variable without one is indexed there by the curated descriptions of the
sets it belongs to, so a group is found by its description (#2322). Both indexes use
`search_item.id` as rowid. The builder indexes raw text under
`unicode61 remove_diacritics 2`, which folds case and diacritics, and the reader applies
no fold of its own: `lan` finds `län` (#2163). An exact-spelling index that ranked
diacritic-exact matches first (`search_exact`, about 74 MB at 0.80.0) was dropped on the
maintainer's ruling of 2026-11-06 (#2335): it moved 3 top-1 hits of 59 measured queries
(`län`, `lön`, `företag`). Pins, synonyms and type priors are curation (D). A call
returns one ranked list.

1. **Tokens.** Each maximal run of Unicode letters and digits in `q` is a quoted prefix
   term `"tok"*`, joined by spaces (AND, within one row), so FTS5 operators in `q` are
   inert and `ink` finds `inkomst`. A one-character token is a prefix term too:
   `prefix = '2 3'` only makes two- and three-character prefixes cheap. `q` over 200
   characters or holding a NUL is `invalid_parameter`; a `q` with no token returns no
   items without a query. `ops/fts.rs` (`terms`, joined by `query`) is the one
   implementation; `docs_search` shares it (and keeps AND only).
2. **Rank.** Primary matches first, then description matches absent from the primary
   match set. Within each, `bm25(index, 10.0, 5.0, 1.0)` (name, label, body), ascending;
   `här` and `har` match the same rows and rank them alike. The primary corpus and its
   scores are unaffected by descriptions. FTS5 scores a row by its weighted hit count
   against its whole token count, so a hit weighs most in an id or spelling and least in
   a definition or document text: a variable labelled `Vikt` ranks above a longer one
   whose definition says vikt.
   When no row matches every term (after the filters), `search` falls back to rows
   matching any distinct term, most terms matched first, then by the sum over terms of
   each term's best score in either index (a trial project's feedback, 2026-11-13: a
   five-word query returned nothing). The choice is made per query (per result group on a steward
   server, each group deciding alone), so every page of it agrees; a query some row matches whole is answered exactly as before.
3. **Ties.** Then `search_item.kind` in SQL text order (`code`, `document`, `register`,
   `table`, `variable`), then `sort_key`, which is unique. Two rows tie on bm25 when the
   query hits the same weighted count in rows of equal token count.
4. **Filters**, ANDed with the match. `type` keeps `kind = type`. `register` resolves
   through `refs::resolve`; a ref of another kind is `invalid_ref`; it keeps
   `search_item.register_id = id`, which drops code rows and keeps a document linked to
   that register (its first linked subject's). `period` keeps `start < e AND s < end`
   over the row's hull, which drops code and document rows (no span). So `type=code`
   with `register` or `period` is empty. `tag` accepts a tag slug or its `tag/<slug>`
   public id and keeps only variables belonging to that tag; an unknown tag refuses with
   `not_found`, like an unknown register. It applies before paging and paired-result
   counts, and belongs to the cursor context like every other search filter.
5. **Paging.** Offset paging over that order: fetch `limit + 1` rows at the offset. The
   cursor's context is every parameter but `cursor` and `limit`, its offset the hits
   returned so far, its position the last hit's `sort_key`; `depth` is 1000. A page
   never passes the 1000th hit, and the page that reaches it has `next_cursor: null`.
6. **Hits**, each tagged `type`, from the row's entity:
   - register `{fqid, name, description, period}` (`description` `null` when none);
   - table `{fqid, name, register_name, role, period}`;
   - variable `{fqid, name, register_name, definition, spellings, period}`: `name` is
     the label, `spellings` the variable's `alias` folds, sorted;
   - code `{code, label, value_set_count}`: `label` `null` when the pair has none, the
     count is of distinct value sets holding the pair that some segment references
     (`search_code_valueset`, written by the builder);
   - document `{doc, title, heading, page}`: `doc` is the hash; `heading` and `page`
     come from the document's best `doc_fts` section for the same expression
     (`bm25(doc_fts)`, then `ord`), both `null` when no section matches.

**Variable descriptions (#2039).** The one variable description (curated, else the
default rule's) is indexed in `search_description`, alongside the primary name, labels,
definitions and operational definitions, every row text of a used column included, so
AND queries can span source and curated
text. A description equal to a
primary definition or operational definition is not indexed twice. The separate index
keeps the primary BM25 corpus, scores and ranks unchanged; only new matches follow,
ranked with the same weights and ties. Search hits keep
their definition field, and `show` supplies the one description. `period` filters the
variable's coverage hull, including gaps, rather than the wording's applicability; a
dated minor change is stated in the description. The index and variable description
field are part of this PR's catalog schema 5.

`resolve` is different: exact `fold_identity` lookup of delivered column names, no
full-text fallback and no scoring. It maps known headers; it is not discovery.

## Value sets and classifications

A value set is content-addressed: its hash covers the sorted `(code, label, parent)`
items, so segments that deliver the same codes share one set, and a segment with no
value set has `value_set: null`. `values` reads a set by its hash, or lists the sets
holding a code and label. The blank code `""` is an item like any other. Classifications
(versions, codes) use curated identities. `curation/classifications.toml` holds
family/version metadata, served names, publisher, existence periods, sentinel codes and
explicit succession edges. A family is one classification as a researcher knows it (SUN,
with its level, field, group and aggregate codes; ICD with KS87-P), so its versions can
run side by side. Each version of a family with several lines states its `part` (SUN's
"Utbildningsnivå"), and every version of such a family states one, or the build refuses
with `classification-part-partial`; a family with one line states none. Family facts
(`family_name`, `family_description`, `publisher`) may be stated on any of its entries
and must agree where repeated (`classification-family-conflict`); the description is
stated once. Its code lists reference reader value sets; they are never copied into
inventory items. Inventory versions reuse the existing `assert classification-version`
construction and emission path. Inline `items` remain available for genuinely
hand-authored assertions.

Book periods describe existence only. They are neither inferred nor truncated, and
versions of one family may overlap. Applicability comes exclusively from occurrence
`set classification` statements naming exact versions. An order classification pin
selects only compatible curated version windows, preserving coverage clipping and
refusing an unrelated version at the binding's classification field. A pin never
substitutes a version or reinterprets codes.

**Year windows inside an occurrence (#2749, maintainer rulings 2026-12-07).** Some
source occurrences span several editions: Socialstyrelsen documents a diagnosis column
once from 1964 although its codes follow ICD-7, -8, -9 and -10 in turn. A `set
classification` stated alone on a dated occurrence selector binds only the selector's
years where they cut an occurrence (`dors: ulorsak @1969..1986`), and binds the whole
occurrence where they cover it. Each selector period that meets an occurrence must
cover it whole or lie within it; one that straddles its start or end refuses with
`classification-window-outside` at the statement's location, so a window is never
clipped silently to its occurrence. Two windows on one occurrence must not overlap, or
both statements refuse as overlapping field changes (`curation-overlap`), as a window
and a whole-occurrence binding do. The windows are a curated list on the frame
occurrence (`classification_windows`); a frame input that states them is refused, as
one that states `classification` is, and the field stage merges the lists of
independent window statements. Resolve then publishes the occurrence as one part per
window and per unbound remainder of its period (after the T1 clamp, whose cut days take
no part), in time order. Every used occurrence of the same table, delivery and folded
column (the grouping segments use) that overlaps a windowed one is cut at the same
days, and all of them at each other's bounds, so an overlapping listing that spans a
switch cannot join the editions into one segment: each segment then holds parts that
agree or disagree on its days alone. Each part keeps the source occurrence's identity,
locator and every other field, so assignments, ledger anchors, statements and
provenance still address the whole occurrence, and rules that rank or contest
occurrences (the latest occurrence, the neighbouring owner, the default description,
T1) see the whole one. A part's published period carries the rule
`classification-window` with the source period as the losing value, and its
classification the claim of the window that holds it. Segments split
where the version changes, so `segments` shows a per-period classification, and an
order gets one entry per run of one version (an edition that recurs in disjoint runs
gets one per run), each naming its version. A switch that changes only the
classification gives no `form_change`, which names column name, type and code-list
changes (#2602). Days a window leaves unbound stay unbound: a period whose edition is
not catalogued (ICD-7, TÅL), or a transition year whose edition differs by region (PAR
and MFR 1997, Skåne coding ICD-9 that year). MFR's `ICD` columns state each record's
edition, ICD-9 included; PAR's documents only ICD-10 and no main diagnosis, so the
source evidence for PAR 1997 is the documented regional switch. A column whose string
mixes classifications (PAR's `DIAGNOS` with ATC codes) takes no binding at all.

`show` at `class` lists the classifications, each with its description, its versions
(`fqid`, `name`, `period`, `part`, in start order), its version count and the span from
the first version's start to the last one's end. On a data holder's catalog it lists
only those the holder's variables use. `show` at `class/<family>` adds the publisher,
and each version there, like `show` at `class/<family>/<version>`, carries its value
set, its `part` and `succeeds`: the versions it directly succeeds by a curated edge, in
id order. Both also count the variables that use the classification (`variable_count`) and,
under `limit` only, list a page of them, each as its fqid, name, years and the versions it
uses; its rows are its `segments`. With their rows, one page of 100 was still about a
million tokens to an agent, and no reader of the page used them.

The catalog has no code correspondence tables between versions (#795). What a reader can
see is the difference of two code lists: `values` with `classification` and `compare`
lists the codes added in `classification`, removed from `compare`, and kept under
another label, by exact code, the blank code included. The two versions may belong to
different families.

### Merged value lists

Providers publish one variable's codes as many lists that differ in a code or two: 101
on the largest group. Maintainer ruling, 2026-12-22: "yes to automatic grouping" of
similar value lists and number runs, **for display only**; it replaces the 2026-11-19
"curated only" ruling on those two things (#2559, #2560), and grouping variables stays
curated. So `values` with `value_sets` answers families (`reg-catalog/src/ops/families.rs`):

- A family is by content, never by name: two lists belong together when more than half
  of each one's (code, label) pairs are in the other, joined over chains. Betyg 2013 and
  2014 share 6 of 8; "0 Nej, 1 Ja" and "1 Ja, 2 Nej" share 1 and stay apart. A
  hierarchical set is never merged: it is browsed by level.
- A family is one table of pairs, each naming the lists that hold it, so a one-code
  difference is a row and nothing is dropped.
- Five or more consecutive whole numbers, held by the same lists and labelled with their
  number and at most one same word, are one row. A score list spells 0–120 with one, two
  and three digits: leading-zero spellings with the same label are in the run, which
  keeps every code as spans, since a researcher matching text values needs them. Two
  spellings with different labels stay rows.

It is computed per request, not built into the catalog: on the 101 lists (291,000
items) the server answers in about 0.1 s. A reader that asks for more than 200 lists is
refused (`Type::Strings`); the most on one page today is 101.

## Sets and tags

Variable membership is curated with `set sets` and `set tags` and emitted through the
existing membership storage. A register's `set:<slug>` subject gives an existing set its
`label`, optional `description` and ordered `axes = [{id, label}]`. These use the same
statements, resolution, locks and provenance as other curated fields. Each may be its
own statement with its own evidence, as a variable's description is (#2322): two
statements stating one field of one set conflict at lock with both locations, and a
blank label or description refuses. A set without a curated label is named by its slug. Set labels and
descriptions occupy `var_set.name_text` and `description_text`; ordered axes occupy
`var_set_axis`. A variable's `facets = {axis = {value, label}}` supplies its coordinate
in its one set, in `var_set_member_facet`; omitted labels default to the value. Axes are
optional (maintainer 2026-11-13) and have two uses (maintainer 2026-11-17):

- A dimension the members vary along, curated where it helps a reader filter or group a
  set of more than two members in which some axis value is shared by several members.
- An ordering, for a set whose order the members' names cannot give: ranks or orders
  stated in words ("största, näst största, tredje största förvärvskälla"), months,
  low/medium/high. The facet value is the rank, the facet label the word shown.

An axis whose every value belongs to one member is allowed only as an ordering, and only
where number-aware name order would be wrong: "Diagnoskod 1" to "Diagnoskod 12" need no
axis. Otherwise the members' labels and descriptions are enough. A set's description says
what ties its members together, naming axes only when the set has them. An
undeclared axis or a variable outside the set refuses at its statement location. These
tables are part of catalog schema 6.

Facets do not name a set, so a faceted variable must belong to exactly one set;
ambiguous membership refuses rather than choosing one alphabetically. Presentation
refusals use the ordinary curation removal and rerun path. A stale set declaration
withdraws dependent facets and their provenance: development builds continue with
located warnings, while release builds collect the refusals in their report.

`show` at `set/<provider>/<register>/<slug>` returns `kind: "set"`, its `fqid`, `name`,
optional `description`, register public id, ordered `axes`, and `members`. Each member
supplies `fqid`, `name`, `segments` (its whole per-period list: every row `segments`
serves for it, unpaged, in that order and shape, without evidence) and `facets` (`axis`,
`value`, `label`) in axis order, so the set page needs one request. The set's
`description` is its curated one; without one, a description every member states alike
is sent once as the set's (maintainer 2026-11-04). A member carries its own
`description` only where it differs from the set's. Members sort by facet value in axis
order (missing coordinates first), then by name and public id. Values and names compare
number-aware (`reg_core::natural_cmp`): a run of ASCII digits compares as a number, so
"2" sorts before "10" and "Yrke 2" before "Yrke 10", and the rest compares as text. This
is the one member order: the SPA's group page draws the members as `show` lists them. `tags` is the union of
the members' tags in public-id order. The summary contains curated presentation data;
source evidence remains on the individual variables.

`show` at a register lists its `sets` (`fqid`, `name`, member variable `fqid`s, each in
public-id order) for the register page's grouping (a paged request, with `limit`, leaves
the member lists out, #2708), and `tags`, the union of its variables' tags in public-id
order. Register tags are derived, not curated: a register
carries a tag iff one of its variables does. The 12 legacy curated register tags and
their ranks are not ported; derivation reproduces each where the register's variables
carry that tag.

The D-9 converter ported memberships; W6 restores unambiguously mapped legacy set
labels, axes and member coordinates. Delivery-column hints, multi-coordinate identity
splits, tag rank, star and note, and classification groups stay outside this
presentation model: a tag is a broad search theme with thousands of members, so a ranked
or starred representative per register would surface co-tagged variables, which the tag
ruling excludes (#1794). Tags filter search and have no `show` page.

**A set** (formerly a concept group) lies within one register and is the single-register
picking unit: one concept in one register, gathering what a researcher looking for it
there should find in one place. A set never spans registers, and finding a concept
across registers is a tag's job. Its public id addresses presentation only; it is never
a variable identity, a binding or an order key.

A set is warranted when one register has two or more closely related variables. Most
often each is an amount (or a coding) of the same concept for some unit under some
definition; a component the source names as part of the concept counts, and so does a
quantity computed from it (a ratio to the median, a weight, a cost-adjusted remainder).
Closely related variables with no common measure (a few related survey items on one
topic) also form a set. An input to the concept stays out: gross income goes into
disposable income but is not a quantity of it. A lone variable gets no set. Members that
differ in whose value they measure, sub-population, classification version or level of
aggregation stay in one set; when a variable is split by level of aggregation, each
resulting variable stays in the set (maintainer 2026-11-13). Lock and build refuse fewer
than two distinct final member variables (`set-too-small`) at the originating curation
statement, after all memberships resolve; `reg-build lock` checks every register, not
only the ones it relocks, and refuses before writing any lock. Repeated occurrences of
one variable never supply a second member. Artifact verification also checks this
minimum and that every member belongs to the set's register. Lock and build refuse a
variable assigned to more than one set, naming every set and originating
statement after identity resolution and before membership setters apply; tags are
exempt.

**A tag** is a curated thematic vocabulary across providers and registers, so a
researcher can find "a measure of income" without knowing the register. A tag is broad:
a topic typed before knowing which register holds it (`income`, `transfers`,
`employment`), with members in several registers. A term that would only list one
register's variables is a set. Tags are search-only: they discover and never touch
identity, and a variable page does not list the variables sharing its tags (#1794).

`curation/tag-vocabulary.toml` defines the flat vocabulary as `[[tag]]` entries with
only `id`, `label` and `definition`. Ids are unique catalog slugs; labels and
definitions are nonblank Swedish text. Unknown fields refuse. Build and lock refuse
unknown membership slugs at their curation statement locations. The vocabulary is
included in the build input hash, but never in lock premises or per-register lock
digests: editing a definition needs no relock. Tag labels and definitions populate the
existing `var_set.name_text` and `description_text`. Variable and set summaries expose
tag memberships, and `search?tag=` narrows discovery to the tag's variables.

## Relationship graph

`graph` returns the `relation` edges where the ref is the subject or the object. A
relation has a `kind`: `continues` (successor → predecessor, with its evidenced `at`),
`derived_from` (the lineage) and `label_of`. `kind` narrows the edges. A lone entity
with no relations returns no edges. Variable succession and table succession use
`continues`; a representation change is not a separate succession model. The public `at`
period is stored as `at_start`/`at_end` on the relation, and no day is inferred from a
coverage end.

## Merged variants

A provider can publish one series as several tables that differ only by a series break:
SCB LISA "Individer, 16 år och äldre" to 2009 and "Individer, 15 år och äldre" from
2010. The catalog shows one table with a break (maintainer ruling 2026-11-14); orders
still name the table the provider delivers for each era.

- **Curation.** Each release of the older table moves into the newer one
  (`set table` on `release:<table>/<handle>`); the merged table gets a description, its
  coverage, a `set name` when neither provider name fits both eras, and a curated
  `series_break` at the first year of the new era when the variants differ in more than
  their name. The older table's ledger entry stays, since the moves address it by slug.
  Statements about either table's columns address the merged table, scoped to the era
  they described; a spelling the two tables placed on different variables keeps them
  apart by a keyed or dated ledger anchor.
- **Emptied tables.** A table the moves leave with no release and no occurrence is not
  published. A table that never had releases (a routed holdings table) stays. What the
  source says about an emptied table moves to the merged table: its notices and series
  breaks, its documents' subjects and its links. A link that would then join the merged
  table to itself (the provider's own succession between the variants) is the merge, and
  is dropped. A table whose releases moved to several tables has no single destination:
  what names it stays unresolved and counts as `link_unresolved`.
- **Delivered name.** Each release keeps the name of the table it was delivered in,
  `release.delivered_text` (schema 15). It is the table's name when the parent stage
  ends, before coverage, moves and curated names: a source or asserted table's own
  name, else its handle, else the register's name for the implicit table. A release
  that never moved has its table's source name.
- **Orders** (project schema 6.3.0). Every order entry and row-key piece has
  `delivered_table`. An entry or piece whose days span releases with different
  delivered names splits at the first day of each era, so each part names one delivered
  table. One that names a `release` (a shared day, "Concurrent releases") takes that
  release's delivered name, unsplit. Eras come from the table's primary releases, and in composed mode its held
  releases too: a day takes the delivered name of the release covering it (the
  latest-starting where several do, which only a blocked shared day or a base and a held
  release can be), and a day none covers keeps the era before it. A table with no
  releases is delivered under its own name.
- **Verify.** Two overlapping primary releases may have different delivered names: an
  ordered day still has one, because a shared day blocks ("Concurrent releases").

## Concurrent releases

A provider can deliver one table in releases whose periods overlap: SCB's CIS survey
covers three years per release, two years apart, so neighbouring releases share a
year and mostly spell each question differently. Check (9) allows it (one primary per
period and qualifier), and the catalog keeps every release's own columns.

- **Derived, not curated.** A table has concurrent releases when two of its placed
  primary releases share a day. The build reports each such table once,
  `T6:concurrent-releases` (a notice naming the first sharing pair and their count), so
  a pin that makes a table concurrent shows in `reg-build diff`. A misplaced release is
  fixed where it is wrong (`period` on the release).
- **Segments per release.** Every segment of such a table belongs to one primary
  release, `segment.release_id` (schema 17), across the whole table, not only on shared
  days: one rule per table. An occurrence of a non-primary release counts as the
  primary it competes with. A releaseless occurrence takes the one primary that
  contains it whole, else no release. Elsewhere `release_id` is null and segments are
  as before. On 0.86.0 this is 24 tables and about 3.6% more segments.
- **Checks.** (4) no overlap holds per variable, table and release. (4b) a segment's
  release is a primary of its own table that covers it; only a table with concurrent
  releases has keyed segments, and there an occurrence of a release never sits in a
  segment of no release. (7) an occurrence and its segment name the same release, or
  releases of one period and qualifier. (9c) primary release names are unique per
  table, since orders will name primaries by them; an edition collision (F8) may
  repeat a name, because only one of the pair is primary. (5) two variables' segments of
  one fold that overlap are `ambiguous` only within one release: segments of two
  releases do not contest a column, and a segment of no release contests every release.
  On 0.86.0 that clears 50 segments in `scb/fou` (uoh-ekonomi 24, uoh-personal 26).
  The neighbouring-owner rule (Identity) counts a contest the same way, per release, and
  still reads its neighbours from the column's whole timeline.
- **Identity.** `D-11` is tested per release (Identity, `set variable`): one variable
  may be `A` in one release and `B` in another over a shared day. Default identity uses the
  same test: a source key spelled differently in two releases of one table is one
  variable (Identity), which would merge 84 keys on 0.86.0 (CIS 74, breg 5, prisindex 3, rtb
  and hreg 1 each); curation keeps the three prisindex keys split.
- **Reading.** `segments` rows name their `release` in such a table, ordered by start,
  table, release, column. In an order, a requested day two primary releases of a
  serving table share is served only by the releases the source names in `releases`
  (project 6.3.0); a shared day none of them covers blocks the source with
  `release_ambiguous`, listing the releases, so nothing is picked silently. A name is
  matched exactly, then case-folded, against the primaries of the source's table; one
  that matches none is `release_unresolved` and one with no requested day is
  `release_outside_period` (both errors at `/sources/<i>/releases/<k>`). Naming two
  releases of one shared day delivers that day once per release, each in its own
  entries and row keys: an entry or row key over a shared day names its `release`, and
  is delivered under that release's own name (`eras`). On a shared day a named release
  serves its own segments plus releaseless ones where its own do not reach. That
  shadowing rule is one function, `reg_core::days::shadow`, which the order's columns,
  its row keys and reg-mock all apply per variable. Coverage is checked per named
  release: a shared day one named release lacks a column for is `period_clipped`,
  naming that release, even when another named release delivers it. Other days are served
  as before, `release` null: an entry merges across releases where spelling, type,
  value set and classification agree, so per-release segments change no order that
  meets no shared day, and a segment of no release gives way to a release's own on the
  days it covers. `form_change` compares spellings along one timeline per release (the
  unshared days plus that release's shared ones), so two releases spelling a column
  differently on one day are not a change. Names resolve against the source's table
  only, not a predecessor's in a table succession (`releases.rs`, `simplify:`: no
  concurrent table is in one on 0.86.0). `show` lists a table's shared days and the
  releases sharing each (`shared_release_days`), on the table and on its register's
  `tables` row, an implicit table's only route (its fqid is the register's); `schema` gives each line its
  `release`.
- **Holdings.** A physical table that is one release's file states it: `release` in
  the topology, a primary release of a routed table matched as an order matches
  `releases` (exactly, else case-folded), stored by its catalog name in
  `holding_table.release` (holdings schema 10). Only a dated table states one, and its
  `delivery` lies inside that release's period; otherwise `holdings_release_invalid`.
  A stated release applies in every routed table: another concurrent table's segments
  of other releases are not placed.
  A table places a segment on the days it serves an order under the one shadowing
  rule (`reg_core::days::shadow`), with the table's release as the lane: a release's
  file places its release's segments and releaseless ones where those do not reach,
  never another release's, so a column matched by name on a shared day goes to the
  right release. A table that states no release places as on an unshared day, its
  shared days included, so its keys and other routes stay placed; a steward-derived
  table (no `table_pids`) cannot state one. Two tables of different releases may place
  one variable on a shared day of its table: each is its release's delivery, not a
  duplicate (`inventory_cell_conflict` still refuses two tables of one release, or one
  of a release and one of none). An order entry of a release draws only on the
  files that state that release, for its placements, its gap evidence (contested
  columns, authored windows) and its steward row keys; an entry with no release draws
  on every file. Its gaps (`coverage_gap`, `column_window_unavailable`) name the
  release and are judged by what that release's files and the unshared days deliver,
  so another release's file on the same day hides none, and they clip the binding. A
  column's `refs` name that release, so the order keeps each release's entries and row
  keys to its own files; the runner does not read `refs`, so the manifest version is
  unchanged. Compile
  places one slice of a physical column once per variable and table, so two segments
  of one variable on one day place it once. A table's releases and shared days are
  read on its origin, as the order check reads them: the base catalog's, or the
  holdings database's for a table only it defines.

## Date encodings

The catalog says how a column that holds a date as text or a number writes it:
`date_encoding` on occurrences and segments, one of `date` (`YYYY-MM-DD`), `year`,
`yyyymm` and `yyyymmdd`, the values `delivery.period.encoding` and the holdings
`period_encoding` use (`reg_core::manifest::Encoding` is the only definition). It is NULL
when not stated. Encodings outside the four stay NULL; the provider's wording shows them.

- **Where it may be.** A `date` or `datetime` column states none: the type says it, and an
  encoding a source states there is dropped. `date` is text only, the others text, integer
  or decimal, and a text column must be at least as wide as the encoding.
  `Encoding::fits` is the one rule: the resolver drops what a column cannot hold, a
  curated one it cannot hold refuses (`date-encoding-storage`), and `verify` checks the
  artifact. The segment's type and length apply too: what they cannot hold (a narrower
  overlapping delivery, integer-coded text) is dropped from its occurrences.
- **Sources.** The SoS reader maps whole `Värdemängd` cells (`[date_encodings]` in
  `curation/readers/sos-workbook.toml`), never column names. Everything else is
  `set date_encoding`, on the evidence of a provider's text or delivered data. A column's
  type, length and unit are never evidence. The statement's premise holds the source
  `type` and `length`, so a change of either reopens the review.
- **Segments.** The encoding is part of a segment's form. A silent occurrence does not
  contradict a stated one; two stated encodings on the same days leave the field blank and
  join the variable's `F6:source-conflict`.

**Special values** belong to the variable: the values it may hold in place of a date,
each with what it means when a source says (`variable_special_value`). A code is digits in
year-month-day order (`0`, `99999999`, `19000101`) or a form for an unknown part,
`YYYYMM00`, `YYYY0000` (a `yyyymmdd` or `date` column) or `YYYY00` (`yyyymm`); a `date`
text column writes eight digits with hyphens. `set special_values` takes a `var:` subject
and locks only which variable it names; the build refuses a value no date column of the
variable can hold (`special-value-storage`; a native date holds calendar dates only) and
two different lists reaching one variable. They never split a segment and are not a value
set, which would make the column coded. The list says what may occur, not in which years.

`segments` rows carry `date_encoding` and the variable's `special_values` (a held row no
catalog segment covers, the latter only), and `show` carries `special_values` on a
variable. `reg-build diff` compares both.

**A project's delivery** may write dates otherwise than the catalog says, so a catalog
binding's `stored` states it: `date_encoding`, and `special_values` as `{code, label?}`
codes in the form above. `reg-mock compile`, `generate` and `describe` take a column's
encoding from the first of:

1. None on a native date column: `stored.type`, else the held storage, else the binding's
   `type`, else the catalog's type makes it one.
2. On a period column, the order file's `row_filter.encoding`, else
   `delivery.period.encoding`.
3. `stored.date_encoding`, refused on a period column, which already states one, and where
   the storage cannot hold it (`date_encoding_incompatible`).
4. The catalog's `date_encoding`. One the storage cannot hold, or segments that state
   different ones, warns (`date_encoding_unused`) and the column has none.

`stored.special_values` replaces the catalog's list, and an empty one says the delivery
holds none. It is refused on a column that holds no date (`special_values_not_date`) and
for a value the storage cannot hold (`special_value_incompatible`); a catalog value it
cannot hold is skipped. Manual columns get neither field. On a native date manual column,
a `manual.codes` list of sentinels only is read as special values, so the column is not
coded.

## Series breaks

A provider's note that a series changes meaning at some point (SCB `Tidsseriebrott`) is
published, to the reader and to the AI ("are important and must be shown by reg_meta to
the user and the AI", maintainer ruling 2026-11-14, relayed in the Operator's brief): a researcher who
orders across it must know. It is stored as `series_break` rows (subject kind
`register`, `table`, `release` or `variable`, the subject's row id, an optional `at`
day, optional text, provenance `source` or `curated` with its statement), not as a
relation and not as a document.

- **Source.** The reader emits a frame `notice` with `series_break: true`; the link stage
  resolves its endpoint to one entity per piece, a release included. A break without
  text is kept: the provider still marks one there.
- **Curation.** A `set` statement whose only field is `series_break = { at?, text }`
  puts a break on its subject (a table, release or variable address; not a set). `at` is one interval with a stated start; the break is at its first day. It is
  for the rows the reader cannot place (a `CVID` or release id missing from the
  export), for dating a source break whose text states a year, and for the break where
  merged variants meet (see "Merged variants"). A dated curated
  break with the same text as a source break on its subject, or on a release of its
  table, replaces that source break. Its `replaces = [{ on?, text }]` names further
  source breaks it stands for, by exact text on `on` (a `var:`, `table:` or `release:`
  address, a table with its releases; the statement's subject when absent): the
  provider's rewordings of one break, folded to one, or a copy the source put on the
  wrong piece of a split column (a `CVID` names the newest column, whose variable may
  not cover the years the text describes). An entry that names no source break refuses
  the statement, so a source change cannot leave it silently stale.
- **`show`** lists a register's own breaks, each table's with its releases' (a release
  break as its release's name and period, one entry per text), and a variable's own;
  a set lists each member's. Absent when none.
- **The order check** adds one `series_break` per entity and text that the ordered days
  meet: a dated break when they span its day (`first < at <= last`), so a series that
  starts at the break is not reported; an undated release break when they overlap the
  release; any other undated break whenever the entity is ordered. A variable break is
  at its binding, a table, release or register break at its source with `table` set. It
  is a warning when the provider says what changed, else an info. It never blocks. An
  undated break reads "without a date"; one with no text "The provider marks a series
  break in X from 2019 but gives no explanation.", or "… in X without a date or
  explanation." when no day is stated either (#2603).
- **The SPA** shows a register's and its tables' breaks on the register page (the
  selected tables' with a table filter on) and a variable's on its page, without release
  names or provenance (frontend DESIGN.md → Words).

## Documentation and what is not in the catalog

The catalog answers "what variables exist and what shape they have". Register
documentation (quality narratives, time-series breaks, legal text) is in the same
database, as catalog tables, and a document's binary is served by its own download. The
provenance database, maintainer-only and never shipped, holds build artifacts: approval
dates, delivery metadata, checksums, raw provider ids.

Localization is deferred: one canonical text per field, in the provider's language.

Population and object type are read-only metadata under a register version, not entities
and not FQID kinds.

## Versioning and determinism

- **Schema gate.** The reader requires the artifact's schema version to equal
  `reg_core::CATALOG_SCHEMA_VERSION` exactly; anything else is `schema_incompatible`.
  There is no major/minor compatibility rule. The artifact is regenerated, never
  migrated. The deploy guard is fail-closed: it compares the constant at HEAD with the
  newest release's, and a missing constant or a mismatch blocks deployment. A PR that
  bumps `CATALOG_SCHEMA_VERSION` is red at `schema-guard` until it merges and its
  release publishes. That is expected; the check is not required on main. Merge, then
  release when the maintainer runs it; a gap is allowed, with deployments blocked until
  the matching release publishes.
- **API version.** `API_VERSION` versions the operation set and its JSON shapes, apart
  from the `project_data.json` schema (`reg_core::project::SCHEMA_VERSION`); `meta`
  reports both on every response, as `api_version` and `project_schema_version`, so a
  client reads the project version the server admits instead of copying it.
- **Releases** are tagged `vX.Y.Z`: one tag names the toolkit release. Each release
  carries the `reg_meta.db.zst` catalog asset (documents included) and the binaries.
  Steward holdings are released in each steward's repository. `project_data.json`
  records the release it was written against as `regkit_version`, plain `X.Y.Z`.
- **Determinism.** The same request on the same artifact returns the same bytes: stable
  ordering with a unique final tie-breaker, sorted JSON keys where the contract says so,
  no timing in `meta`, cursors bound to the generation.
- **Security.** Metadata only, no microdata. No credentials are read or stored. The
  server makes no outbound requests.

Documentary relationships (typed source crosswalks and derivation clauses) are
`owner_bound_literal` metadata: they make no formula executable, establish no
equivalence and extend no availability.

## Glossary

The normative schema is [`reg-build/src/schema.sql`](reg-build/src/schema.sql). These
terms describe its cross-provider meanings.

  | Term           | Meaning                                                                                                |
  | -------------- | ------------------------------------------------------------------------------------------------------ |
  | variable       | The addressable variable and FQID target: identity `(provider, register, slug)`, one or more segments. |
  | set            | A register-local presentation group at `set/<provider>/<register>/<slug>`; not an order binding.       |
  | binding        | A project's use of a variable, named by its FQID.                                                      |
  | segment        | A maximal run of one form of a variable in one table.                                                  |
  | classification | A named vocabulary family, `class/<slug>`, with versions at `class/<slug>/<version>`.                  |
  | valueset       | A content-addressed code list on a segment.                                                            |

Column names are universal English; values stay provider-native. Source names and
spellings are evidence on occurrences; descriptive text varies over time in
`variable_text`. Type, length, value set, sensitivity and identifier status belong to
segments. Sensitivity follows the source per segment rather than a variable-wide flag.
Population metadata belongs to stated releases. Holdings are a separate layer
("Holdings").
