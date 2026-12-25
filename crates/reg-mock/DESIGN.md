# Design: `reg-mock`, local mock data

Mock data lets a researcher write and run analysis code before the real extract exists,
on their own machine, against files that look like the delivery. Issue #707; the plan
and its maintainer rulings (2026-11-04, 2026-11-05) are summarized here. The skill that
drives it lives in `plugins/regkit`.

## Boundaries

- **No data rows.** Mocks read catalog metadata, the project and the researcher's reviewed
  rules. `calibrate` also reads a gated
  export package that the user has approved for model access: published aggregates, never
  rows. Keys are synthetic, never real person numbers.
- **Not a server capability.** The hosted MCP exposes metadata only. Mock generation
  runs in the `reg-mock` binary on the researcher's machine, offline.
- **Network in `order` and `fetch` only.** `reg-mock fetch` saves the catalog's answers
  verbatim from its MCP tools into the project, where they are committed; `compile`,
  `generate` and `calibrate` read only files. Output then depends only on files in the
  project.

## Two contracts, one crate

- `mock_rules.json` (`rules.rs`, version 3): mock-only choices written by the agent and
  reviewed by the researcher. Project-wide `keys` (key pools: simulated event entities
  below the unit, each stating its `unit`, `mean`, `reason` and per-instance attributes)
  and, per project source: the population (age bounds, whether departed units stay), rows
  per unit and year (or per instance of a key pool via `per_key`) with a stated reason,
  and column rules (a unit attribute such as birth year or sex, a key pool id `key` or
  pool attribute `key_attribute`, its code map, a missing rate, a share of zeros, code
  `weights`, five published `quantiles`, the delivery's own codes, or a project CSV
  lookup file supplying them). Delivery facts
  (`unit`, `unit_key`, delivered file names and subfolders `delivery.{path,file,files}`,
  delimited text `delivery.layout`, `delivery.period`, and per-binding `stored` names and
  types and date facts) live in `project_data.json` (schema 11.0.0), not in `mock_rules.json`; source
  `unit`, `rename` and `layout` were removed in rules version 3 (#2597).
- `mock_spec.json` (`spec.rs`, version 3): everything `generate` reads, compiled. Committed in the
  project so a reviewer sees exactly what is generated.

Both are closed and versioned (`deny_unknown_fields`). They live here, not in
`reg-core`, because this crate is their only reader and writer, and `reg-core` is also
the SPA's WebAssembly build, which has no use for them. The saved answers are
another contract's documents (conformance/api/operations.toml): `input.rs` reads only
the fields it uses and ignores the rest.

## Invariants

What `compile` and `generate` hold to; each rule names its one place in the code.

1. **Answers are whole and current** (`load_answers`, `compile`): one catalog
   generation, the order answer for this project (`check_answers_hash`), every page of
   every answer (numbered `-0001`, ..., the last with `next_cursor: null`), each value
   set's codes once and `n_items` of them, ISO periods. Anything else is refused.
2. **A physical column is resolved once** (`Context::resolve`). Its references (the
   variables it delivers, and row keys) are gathered first: in the delivery layout the
   order file's column, in the standard layout one name in one table-year file. There a
   variable spelled in two cases (`reg_core::fold_identity`; the catalog's spelling can
   change mid-year, #2993) is one column, named by the binding's `stored.name`, else by
   the spelling that reaches latest into the file's year; two variables whose names
   differ only by case are refused (`column_name_collision`). A variable renamed
   within a year (`KlBet`, then `Klass`, 1997) is also one column when its binding
   states `stored.name`; without one it stays two, warned (`column_renamed`), since
   the catalog cannot say which name the delivery used. Then:
   - *type*: the project's `type` for any of its variables, matched by variable (its own
     source first), so a row key or a carried copy without a binding takes it too; two
     different `type`s are refused (`column_types_disagree`). Else the held storage's
     type, else the catalog's, which every segment must state alike (#2071, G8/G10,
     `resolve_type`).
   - *segments*: per reference, those overlapping one of the column's years (the order's
     period for a timeless file), from the held placement's rows (delivery), else the
     reference's table, else, for a reference without a binding only, any table (a
     person id carried from another register). None for a reference is
     `segment_missing`.
   - *codes*: every code of every value set of those segments, once.
   - *identifier and length*: the earliest segment's.
3. **Years** (`delivery_files`, `standard_files`): a delivery file holds the union of
   its references' years, and every column is read over all of them, as the runner does.
   One without a period column (no row filter, no runner's period column, and no column
   that `delivery.period` names) whose `delivery` is a single year is that year instead,
   read over the delivery's days: an `LA2019` file is 2019, one row per unit, although
   the request touches 2019 and 2020. A delivery of several years keeps the requested
   ones. Either way a column is missing only in years its placement holds no segment. A
   standard file is one table-year, and its columns' period is that year within the
   order; a table the order lists in `school_year_tables` is split at 1 July instead,
   its `_2019` file holding 2019/20 (dates drawn in it use 2019). simplify: one code list
   per column, not per year; give codes years if a pipeline checks codes by year.
4. **Rules** (`apply_rules`): a file's sources agree on unit, population, rows and text
   layout; a column's sources agree on its column rule; a rule naming no column is
   refused.
5. **Generate refuses before it writes** (`generate`): it runs compile's checks on the
   spec (`check_spec`, so a hand-edited spec gets compile's refusals) and refuses a type
   or storage the runner does not write in the spec's format (`Kind::of`) and a year
   outside 1900–2100 (`year_invalid`) before any row is drawn. A code, missing-value code
   or attribute's mapped value the column cannot hold is one of compile's checks
   (`unwritable_codes`: `code_invalid`, every such column at once, naming the codes).
   simplify: whether a unit attribute itself fits its column's type is found at the first
   row, as `code_invalid`; check it up front if that refusal comes too late.
6. **No value changes silently** (`cell`, `from_int`, `from_text`, `write`): a supplied
   code, mapped value or attribute is written exactly or refused (`code_invalid`): a
   number that is not one, a day the calendar lacks, a boolean other than 0/1 or a
   yes/no code, more decimals than the scale, an integer or text outside its storage. A
   drawn value stays within its storage. A value the format cannot hold is refused, as
   the runner refuses it. `real` is float32 in Parquet, as the runner writes it.
7. **Units and key pools are drawn once** (`population.rs`, `draw_pools`,
   `attribute_cell`): every unit attribute comes from the one simulated population, or
   from the unit's own stream over the spec's sorted municipality codes, and every key
   pool (a simulated event entity below the unit) and its attributes are drawn once per
   unit and year on their own streams keyed by pool and attribute name, never a column's,
   so files across sources join and agree.
8. **Same inputs, same bytes** (`rng.rs`, `write.rs`).

## Order

`reg-mock order --catalog URL --project FILE --operation validate|order|materialize_order`
is one call of the MCP `order` tool with the project file as its `project`, so an agent
passes a path and not the whole document, which it could also retype wrongly. It prints
the answer's `structuredContent` pretty-printed on stdout and saves nothing. It is no
mock step: it lives here because this binary already reads the file, calls the catalog and
holds the steward credential (below, "Fetch", with its rate-limit waits and refusals).
`validate` reports a project's errors in its answer (exit 0, `ok: false`), as the tool
does; a blocked or invalid `order` is `catalog_refused`. The catalog orders a source with
no `unit` and `compile` refuses it, so after a `validate` the command warns on stderr
(`compile_will_refuse`) from `compile`'s own check; stdout stays the catalog's answer. The
catalog's `validate` does not state it: the rule is `compile`'s. The answer of
`materialize_order` is wrapped with its `meta`, so it is not the order file the runner
reads: `fetch --order-file` writes that one.

## Fetch

`reg-mock fetch --catalog URL --project FILE --mode order|materialize --out DIR [--order-file FILE]` (#2446)
saves into `DIR` every answer compile reads (below), each a `tools/call`'s
`structuredContent` (the document the HTTP operation returns), written pretty-printed
with sorted keys so a re-fetch of an unchanged catalog is byte-identical and its diff
reviewable. `URL` is a catalog's MCP endpoint, the plugin's `catalog_url`: mode `order`
for the global catalog, `materialize` for a steward's, which knows the delivery's names.
A project whose `catalog` is a steward's is refused in mode `order` before any call
(`order_on_steward`, at `/catalog`, maintainer 2026-12-02, #2726): a steward's logical
order carries the delivery's spellings, so its standard layout would put them in year
files no extract writes (a 2015 KSJU file with both `P1105_LopNr_FallId` and
`P1105_LopNr_Id`, where the runner writes one quarterly file per spelling). The mock of
a steward's project is the runner's layout only. It sends only the project document and
reads metadata only. A URL serving another catalog than the project's `catalog` fails
the fetch with the server's `catalog_mismatch`; fetch has no check of its own.

- **Calls** (`fetch.rs`): the order answer; `segments` once per table with up to 200 of
  the variables the order reads there, and once per row-key (materialize: unbound)
  variable, whose table may hold no segment of it; then `values` for each value set
  those segments name. For a variable the project filters by prefix, a segment with a
  classification and no value set also gets `values` of that classification with `q`,
  once per classification and search, saved under `prefixes/`. `q` is the prefix's
  first two characters, since a classification can write a dot after them that the
  delivery leaves out (`F32.0` for the prefix `F320`). These searches are asked again on
  every fetch. Every listing is followed to its last page, 200 items a page.
  The hosted rate limit (200 calls, then one a second) answers 429 with `Retry-After`,
  which fetch waits out, up to 30 times a call. A successful fetch ends by stating its
  calls, the time it waited on the limit and its total time.
- **Kept value sets**: `values` calls are about half of a large project's fetch (64 of
  121 for a steward order of 24 sources, 2026-12-21), so a value set is not asked again
  when its saved pages are still its whole answer: that hash's values pages, the cursor
  chain ending in `null`, `n_items` distinct codes, and the order answer's whole `meta`
  (catalog generation and steward holdings included). The hash alone is not enough: it covers codes, labels and
  parents, not the sentinel flags. #2448 would fold the calls into one.
- **The project sent** is saved as `fetched_project.json`, so `compile` can tell which
  project edits leave the answers current (below).
- **Steward sign-in** (#2569): a steward behind Cloudflare Access takes a service token,
  `CF_ACCESS_CLIENT_ID` and `CF_ACCESS_CLIENT_SECRET`; a steward behind a password takes
  `STEWARD_PASSWORD`. `STEWARD_HOST` names the steward's host. They are environment
  variables, not flags, to keep the secret out of shell history; setting both kinds is
  refused. With none set for the URL's host, fetch reads the per-host file
  `$XDG_CONFIG_HOME/regkit/credentials` (else `~/.config/regkit/credentials`), which an
  agent started any way (the desktop app loads no `.envrc`) finds: a TOML table per host,
  `["steward.example"]`, with `password`, or `cf_access_client_id` and
  `cf_access_client_secret`; the table's name stands in for `STEWARD_HOST`, and every check
  below applies. A file others can read (mode beyond 600, Unix) is refused as
  `access_credentials` before a request, without printing its contents. Every call to the URL whose parsed host equals `STEWARD_HOST` carries the pair
  as `CF-Access-Client-Id` and `CF-Access-Client-Secret`, or the password as
  `Authorization: Bearer`; a fetch from the same shell to any other host (the public
  catalog) sends nothing. The credential goes only over https, or to a loopback host reached
  directly (no proxy from the environment), and never with user-info in the URL: any
  other case is refused as `access_credentials` before a request. Redirects are not
  followed. Every secret value is removed from every refusal before it prints, raw and
  JSON-escaped. A reply is refused as `access_required` only on sign-in evidence (a
  redirect to `*.cloudflareaccess.com`, a `cf-access-*` response header, a 403 to a
  credentialed call, or a 401 with `www-authenticate`); any other non-JSON reply stays
  `catalog_unreadable`.
- **Order file** (#2679): with `--order-file FILE` (mode `materialize` only, a usage
  error otherwise), fetch also writes the order answer's `data` to `FILE`, the order file
  a steward's extract runner reads, once the answers are saved and checked. The saved
  `manifest.json` stays the answer as the catalog sent it, wrapped with its `meta` (the
  catalog generation `compile` checks), which the runner refuses; the order file is the
  one a project hands over. An order file inside `DIR` is refused before any write
  (`order_file_in_answers`): it could replace `manifest.json`. A steward's site makes the same file ("Generate order",
  `reg_webapp/DESIGN.md`).
- **All or nothing**: the earlier answers (`order.json`, `manifest.json`, `segments/`,
  `values/`, `prefixes/`, `fetched_project.json`) are replaced only once every answer has arrived, and the saved set is then
  read as compile reads it, so a catalog redeployed during the fetch is refused there
  (`mixed_generations`), not at compile.
- **Refusals**: `order_on_steward` (above); the catalog's error as `catalog_refused`, its code and message first,
  then one per item of its `issues` (`project_invalid`) or `findings`
  (`order_blocked`), errors first, each with its level and code, at its project path; `network` for a failed request;
  `catalog_unreadable` for a reply that is not a tool result (a wrong URL, a proxy's
  page); `access_required` for a sign-in refusal (above); `access_credentials` for a half-set,
  doubled, malformed or unsendable credential.

## Compile

`reg-mock compile --project --rules --answers DIR --out`. `DIR` holds exactly one order
answer, `order.json` (the `order` tool's `order`, any catalog) or `manifest.json` (its
`materialize_order`, a steward's), plus every page under `segments/` (`segments` with
the table as `ref` and its variables as `variable`, and with the variable as `ref` where
its table has none, for a row key from another register) and `values/` (`values` by `value_set`, each answer's
pages named `<answer>-0001.json`, `-0002.json`, ..., as `fetch` writes them).
A page left out (numbering with a gap, or a last page whose `next_cursor` is not null),
answers from different catalog generations, an order answer for another project
(`answers_stale`), and a value set whose saved pages do not hold each of its
`n_items` codes once are refused.

**Current answers.** The order answer carries the `project_hash` of the project it was
asked for. It is current when that is this project's hash, or when `fetched_project.json`
has that hash and differs from this project only in what the catalog never reads: a
source's `unit`, `unit_key` and `delivery`, and a binding's `stored` and `statistics`
(`answer_basis`). So recording a delivered file or column name needs no fetch. Any other
edit does. The order file of `--order-file` keeps the hash of the project it was made
from, which the runner only requires to be there: fetch again before handing it over.

**Layout.** With a manifest, files and columns are the runner's: the order file's names,
`stata_name` aliases and labels, and the period column, a row key placing no variable,
as the year (`Attribute::Year`, in the row filter's encoding, a whole year without one).
A spell table's end column (the row filter's `end_column`), when the file delivers it,
is the later of the last day of the row's year and the `from` of the range the row is
drawn against (`Attribute::YearEnd`), and the start is drawn no later than that range's
`to` (the spec column's `spell`), so every mock spell, in any of the file's years, ends
on or after its start and passes the runner's overlap filter. The range is the first that
does not end before the row's year, so the start stays in that year; a year after every
range (a row key's period can bring one) holds no kept spell and is left out of the
file, and a spec holding one is refused (`spell_year`), as is a range bound that is no
ISO day or a `from` after its `to` (`spell_range_invalid`). A missing end is NULL, an
open spell, never a missing-value code, which the runner could read as a day before the
request. Without a row filter (a table without a period column, or a whole delivery with no
stated end) the order file names
neither the end column nor the encoding; when `project_data.json` states
`delivery.period`, `compile` applies its period columns and encoding (replacing #2670
item 2's manifest v10), and otherwise the mock draws both columns independently.
A column is drawn from its held placement's segment row. A file holds its columns'
requested years, or its delivery's one year (invariant 3); a column is missing in the
years its placement does not hold (its segment rows), as the runner reads every column
over the file's years, and takes the codes of every variable it delivers. The runner
extracts a file without a row filter over its whole delivery, and a spell table's file with spells reaching outside the
request, so there the mock holds fewer years than the extract. A `keep_undated` file also
holds rows without a readable period, and rows from before the stated start or from a gap
in the delivery, none of which the mock draws (a `simplify:` in `delivery_files`). Without
one, most researchers' case (they get data
straight from the provider, with no delivery names yet), files follow a standard style:
the table's public id with `_` for `/` and `-`, one file per year,
`scb_lsum_individer_sociala_agi_ku_2019` (maintainer, 2026-11-05). Columns keep the
catalog's names, and each year's column takes that year's segment, since a value set or
type can change between years. Sources reading one table and year share its file, as in
the delivery layout. An order entry or row key that names a `release` (a day two of the
table's releases share) goes in that release's own file, the name suffixed with the
release name's lowercase words (`_2003_2004`), and its columns read that release's
segments and the releaseless ones on the days its own do not cover, as the order does;
elsewhere a releaseless segment gives way to any release's on the days it covers. Names never mark the data as mock, so a pipeline switches between
real and mock by its input directory alone. `delivery` (`file`, `files`, `path`, `layout`)
and binding `stored` (`name`, `type`) in `project_data.json` adopt the delivery's names,
layout and storage once known.

**Types** (#2071, G8/G10, `resolve_type`): the binding's `type` in `project_data.json`
wins; else the held storage's type (`reg_core::manifest::StorageFamily`, split into
date/datetime and boolean); else the catalog's type. A semantic `binding.type` override
drops a steward's held storage so the column is written in the override's type; by
contrast, an explicit `binding.stored.type` in `project_data.json` records the delivered
physical storage and is kept alongside any semantic `binding.type` override (so fixing an
inexact `float32` key on a non-runner file changes or removes `stored.type`, whereas on a
runner file changing `binding.type` drops the held `real` storage). An unknown type, and geometry, uuid
or binary (maintainer, 2026-11-05), is refused, never guessed. An SCB löpnummer (the order
file's `lopnr`) is written as `bigint` storage whatever the override or its held
storage, as the runner writes it (#2648). The identifier flag comes
from the segment, not from `type = identifier`, except on a manual column, which has no
segment (below). A variable's segments come from its own
table; only a row key may take another table's (a person id carried into a steward
table).

**Manual items** (project contract 6.2.0, `manual_files`): columns and sources the
catalog does not document are read from the project, not the answers, so the project is
their one home.

- A manual column in a catalog source joins every file of that source, under its stated
  `column`, `type` and `codes`; its years are the file's. In the delivery layout the
  order file places it (role `manual`, crates/DESIGN.md, "Manual columns"): it is in
  the files the order file puts it in, under the file's name for it, with the stated
  type and codes of the project binding each reference names, which must agree
  (`column_types_disagree`). A reference is `column_unplaced` unless it names a manual
  binding of a catalog source on its table, stated under its spelling, which folds to
  the file's name. It then takes a delivery column's handling: a löpnummer is drawn as an
  id and written as `bigint` (its stated codes are `identifier_codes`: a code drawn for
  every row would join rows that are not one person or unit), a packed column keeps its separator and width, and the period attribute
  applies. It has no segment, so it is
  drawn by type, and its identifier flag comes from `type = identifier`: without it the
  column would be written as an id but drawn as a plain integer. It is a random id
  unless a rule marks it `person_key` or `firm_key`.
- A manual source makes its own files, one per year of its period or one timeless file
  for `_default`, named `<source name>[_<year>]` (a period item from 1 July to 30 June
  by its first year, any other by each calendar year it touches; item by item, unmerged),
  since the name is its only id; `delivery.file` and `delivery.files` in
  `project_data.json` adopt the delivery's name as for catalog files.
- Refused: a manual column named like another column of its file, case ignored
  (`column_name_collision`; a manual `LopNr` beside the row key is the likely case), two
  sources stating one manual column of a shared file differently
  (`column_types_disagree`), a rule's `codes` on a manual column (`codes_in_project`),
  which would silently replace the project's, and a rule's `codes_from` on a manual
  column whose project already states `manual.codes` (`codes_in_project`; without
  project codes, `codes_from` is allowed). A rule names a
  column by the compiled file's name for it, so in the delivery layout that is the held
  spelling (`BirthDay`), and the refusal is checked there.

Their `unit` and `unit_key` live in `project_data.json`, while their population, rows and
column rules stay in `mock_rules.json` by source name, as for every source.

**Rules.** A file delivering several sources needs their unit, population, rows and
text layout to agree (`file_sources_disagree`, `layout_disagrees`), and the sources
sharing a column must state the same rule for it. A column rule that names no column is
refused, since a misspelt name would otherwise do nothing. Every refusal is returned at
once, located, with a stable code.

**Delivery facts from `project_data.json` (#2597).** On non-steward projects (and on
manual sources in any project), `compile` reads `delivery` (`path` subfolder written into
`SpecFile.path` with its own `mock_manifest.json`, `file` stem pattern with `{year}`,
per-year `files` overrides, delimited text `layout` resolved into `SpecFile.text`, and
`period: {column, end_column?, encoding}` setting `Attribute::Year`/`YearEnd` and
`encoding`) and per-binding `stored` (`name` renaming the compiled column once per
original physical column group, including unbound row keys across sources sharing the
file, `type` setting the column's physical storage, and `date_encoding` and
`special_values`, "Dates"). On any project, `source.unit`
(required at compile; `SourceRules` has no `unit`) and `source.unit_key` set the file's
unit and mark its `person_key`/`firm_key` column; the catalog renames a column between
years, so a file without a column of the `unit_key` name marks the one holding that column's
variable (`ColumnNames::unit_key`, which `describe` asks too). In a steward's delivery layout, catalog
sources' `delivery.{path,file,files,layout}`, `binding.stored`, and `delivery.period` on
any row-filtered source are refused as `delivery_in_manifest` (enumerated once by
`reg-core`); `delivery.period` on an unfiltered steward source (no `row_filter`)
supplements the manifest, replacing #2670 item 2's manifest v10. `SpecFile.manual`
preserves file origin so `check_spec` refuses `text` (`layout_on_runner_files`) and `path`
(`path_on_runner_files`) on runner files while allowing them on manual files in the same
steward project. Shared-file layouts are compared after resolving defaults, period
encodings and date attributes (`birth_date`, `death_date`, and unfiltered period columns
backed by a key-pool date attribute) are checked against effective storage and format
(`period_encoding_incompatible`, `date_storage_incompatible`, `period_order_invalid`),
an unfiltered period column that already draws from a compatible key-pool date attribute
keeps that pool attribute as its sole draw so shared event dates stay aligned across
files, same-stem files in different folders include the relative folder in their random
stream labels (with a length-delimited nested column prefix, leaving root-file streams
unchanged), and output paths are checked for case-insensitive folder spelling and
file/folder/manifest collisions before any write (`file_path_conflict`). Refused:
`unit_missing`, `unit_key_unknown`, `delivery_disagrees`, `layout_disagrees`,
`delivery_period_disagrees`, `column_names_disagree`, `column_name_collision`,
`period_encoding_incompatible`, `period_order_invalid`, `date_storage_incompatible`,
`delivery_file_pattern`, `delivery_file_unknown`, `delivery_period_column_unknown`,
`delivery_path_invalid`, `delivery_in_manifest`, `layout_on_runner_files`,
`path_on_runner_files`, `layout_decimal_separator`, `file_path_conflict`, and
`key_column_conflict` when a rule attribute disagrees with `unit_key` or `delivery.period`.

A column rule's `codes_from: { file, column, label? }` reads codes in file order from a
project UTF-8 CSV file with a header, replacing the catalog's codes and writing them
into the spec column's `codes`, so `generate` reads no project file and the reviewed
spec shows what is drawn (#2961). `file` is relative to `mock_rules.json` and must stay
inside its folder: no absolute path, no `..` and no symlink escape
(`codes_file_outside`). A variable the catalog states is written without dots
(`code_spelling`) gives its catalog codes to the column with their dots removed. Where
every segment in a column states it, a dotted code in `codes` or `codes_from`, or one a
referenced key-pool `code` attribute writes there (after `map`), is refused
(`codes_dotted`, once per source and column).
An empty list, a blank, line-breaking, quoted or duplicate code,
malformed quoting (such as an unterminated quoted field), invalid UTF-8/CSV or a missing
or duplicate header column is refused (`codes_file_invalid`); valid multi-line labels are
allowed. `codes` and `codes_from` on the same column are refused (`codes_both`), and
`codes_from` on an identifier, held löpnummer or key column is refused before the CSV is read
(`identifier_codes`). Everything else applies as
to any coded column (code filters, `zero_rate`, storage fit, packed columns), and
determinism follows from file order then the column's existing stream. Lookup files stay
in the project; nothing is sent anywhere.

Project-wide key pools (`rules.keys`, #2961) model simulated event entities below the
unit (such as a hospital stay or prescription): each pool has a `unit`, a `mean`
instances per resident unit and year, a `reason`, and optional `attributes` (`date`,
optionally `after` another date attribute of the same pool; or `code`, from inline
`codes`, `codes_from`, or the catalog/project codes of referencing columns). A source
hangs its rows off a pool with `rows_per_unit.per_key`, and any column in its files may
reference the pool's id (`"key": "<pool>"`) or one of its attributes
(`"key_attribute": "<pool>.<attribute>"`) across sources and registers. `compile` copies
the resolved pools and their attributes (including loaded `codes_from` and gathered
catalog codes) into `Spec.keys`, and records `lopnr` and `project_codes` flags on
`SpecColumn` so `check_spec` enforces identifier and project-owned code guards on saved
specs too, while `generate` reads no rules or lookup file. Refused:
unknown pool (`key_unknown`), unknown or malformed pool attribute
(`key_attribute_unknown`), `key` or `key_attribute` in a file whose `per_key` does not
name that pool (`key_without_rows`), pool unit differing from the file's (`key_unit`),
pool key in Parquet `real` storage (`key_inexact`), pool key that does not cover every
emitted file year (`key_years_incomplete`), pool attribute incompatible with the
column's type or output precision (`key_attribute_type`), non-empty `map` on a date pool
attribute (`key_attribute_map`), empty or `.`/`/`-containing pool/attribute name
(`key_name_invalid`), invalid/non-date/cyclic `after` (`key_attribute_after_invalid`), a
`code` attribute with no codes (`key_attribute_no_codes`), identifier or held löpnummer
referencing a `code` pool attribute (`identifier_codes`, before any lookup CSV is read),
a manual column with project-declared codes taking pool codes or codes outside its
project list (`codes_in_project`), and conflicting value sources on one column
(`key_column_conflict`, or `identifier_codes` for `codes`/`codes_from` on a `key`
column).

`compile` warns (`person_keys`, stdout, exit 0) of a file with more than one
`person_key` column, each the row's own id: a parent's id takes `mother_key` or
`father_key` (#2816). A warning on the count, not a refusal of a column: an ordered row
key stays `ordered` in an order file, and a person id that is no row key (a carried key,
an event table's) may be a file's one `person_key`. It also warns (`key_unmarked`,
stdout, exit 0) of an unmarked column named like another file's `person_key` or
`firm_key` column (case ignored, across units: when a firm file appears to carry a person
key, the warning advises checking the source's unit), since an unmarked id draws a random
value and will not join (#2961).

**Row keys.** The catalog states a table's row key as what makes a row unique, and the mock
draws each column on its own. No part of a key is missing at the spec's rate (`compile`
states `null_rate` 0 on it; a rule's own rate wins, and a date's special values stay). A
file that can still repeat its key is warned (`row_key_repeats`, one per source and key):
safe is a key holding, in a column with a value on every row, an id drawn without repeats, a
pool's id at one row per instance, or the unit's id at one row per unit, with the year in it
where the file holds several. `compile` has no row count, so past 10 000 000 rows in a file
drawn ids repeat unwarned.
simplify: a warning, not unique rows: a person has one employer for life, so no redraw
makes person and employer unique; drawing keys as tuples replaces it if pipelines need
them unique. A steward's order file marks no key column that a binding orders, so there the
unit's id column counts as part of the key and another ordered key column goes unseen.

**Made-up values** (#2675). `compile` also warns (stdout, exit 0) of a column the mock
has no real value for though the catalog says what it holds: no role (key, attribute,
identifier) and no code for a value, so a list of missing-value codes alone counts as
none. Where the column's type holds those codes (a text column; a number such as `99` in
a numeric one) the mock draws only them; otherwise (`.` in a numeric column, or no list)
it draws letters or amounts, unless a date encoding or a native date type draws days.
`date_unstated`: every segment types the column `date` or `datetime`, the mock draws
letters or amounts, and neither catalog nor project states how the date is written (an
encoding the storage cannot hold warns as `date_encoding_unused` instead, date
`quantiles` draw dates, and a boolean takes no encoding). `codes_unstated`: a segment
says `coded = yes` or links a classification, and catalog, project and rules give no code
for a value; also a catalog date drawn from missing-value codes alone, which no encoding
changes. The warning names the links. A link is the vocabulary, not the column's list,
and says nothing of how the delivery spells a code, so nothing is drawn from it. One
warning per source and column, at its place in the rules. A column the catalog says
nothing about gets none: names are not guessed from.

## Dates

A date column is a native date or datetime, or one with a date encoding. `compile`
settles the encoding and the special values ([../DESIGN.md](../DESIGN.md), "Date
encodings", has the precedence) and writes them into the spec column; `dates.rs` spells
every date from them.

- **One writer.** Period columns, birth and death dates, key-pool dates, drawn dates and
  date quantiles take the column's `encoding`, `date` as `YYYY-MM-DD`. Without one a
  period column is a year and the others `YYYYMMDD`; a native date states none.
- **Checks follow it.** The storage must hold what the column writes, a `date` text
  column 10 characters (`period_encoding_incompatible`, `date_storage_incompatible`,
  and `date_encoding_incompatible` for a drawn date or a stated encoding).
- **Drawn dates.** A column with an encoding and no other source of values draws a day in
  the row's year. A column with an encoding is no amount, so `zero_rate` is refused on it.
- **Special values.** A missing draw takes one of the column's special values, each
  equally often, in place of a missing code or NULL, so `null_rate` is their share. A
  form (`YYYYMM00`, `YYYY0000`, `YYYY00`) keeps the known part of a day drawn in the
  row's year. A period column is never missing, also where the extract keeps rows without one
  (`keep_undated`), and a spell's end is missing as NULL, so neither draws one.

## Generate

`reg-mock generate --spec --out DIR [--seed N] [--persons N] [--allow-large]`
writes one file per spec file, `<name>.<dta|parquet|csv>` (or `<name>.<extension>` for
a file carrying a delimited text layout `text`), and `mock_manifest.json`
(files, row counts, seed, persons, the mock marker). `--seed` defaults to 1 and
`--persons` to 10 000. More than 1 000 000 persons needs `--allow-large`.

**Size guard** (`size.rs`, #2651). Before generating rows, `generate` counts each file's
eligible units per year in the simulated population (resident units when `per_key` is
set), multiplies by `rows_per_unit` (and by the pool's `mean` for `per_key` files), adds
estimated in-memory pool storage (indices and instances for used pools only), and
prices a row by its columns' kinds in the file's effective format (CSV text widths for
CSV and delimited text layouts without per-encoding adjustments, Parquet about half the
fixed widths, `.dta` fixed widths). It prints the total and the five largest files on
stdout (stderr holds only a refusal) and refuses a total above 2 GiB (`size_too_large`) unless `--allow-large`, the one
flag for both limits. The bytes are a rough estimate, off in either direction (it is a guard, not a
measurement; it does not model mapped text widths, decimal scale, missing values, Parquet
dictionary encoding or age windows across years), the rows exact in expectation. A table with no year
column holds a row set per year over its whole period, so a yearly rate multiplies across
decades; `compile` warns (`rows_per_person`, stdout `{"warnings": [...]}`, exit 0) when a
person source's rows per person across its distinct years (multiplying by the pool's
`mean` for `per_key` sources), summed over its files and capped by its age bounds, exceed 50.

**Population** (`population.rs`). One simulated population serves every file, so keys
join across files. Its structure comes from SCB's public demography 1968–2024
(`data/demography.csv`: population, deaths, immigrants and emigrants by year, sex and
age; `data/county.csv`: population by county), embedded in the binary. The population of
the year before the window is scaled to `--persons`; each year then adds births and
immigrants and removes deaths and emigrants at the observed rates. Years outside
1968–2024 use the nearest year's figures. Firms are one per 20 persons, and each person
has one employer for life (a `simplify:`). Keys are synthetic and disjoint: persons from
900 000 001, firms from 800 000 001, any other identifier from 700 000 001, or from 1 where
the column is too narrow for that (random, not repeating until the column has held every
id it can, so
it joins nothing; a rule marks a person or firm id as `person_key` or `firm_key`), and
key pools from 100 000 001 (disjoint from persons, firms, random ids and other pools,
skipping 700M–999M if ever reached).

**Parents** (#2816). A person born in the window or resident at its start has a mother
and a father: a woman and a man of the population 15–45 years older at the birth and alive
and in the country then, from the residents at the start for a resident, from those
resident by the birth year for a birth; each unknown at 2%
or when no one fits (most of the old). Residents at the start get parents too, so a cohort
born before the window still links; an immigrant has none. `mother_key` and `father_key`
write their keys; a key written as Parquet float32 (`real` storage), exact only below
2^24, is refused (`key_inexact`). A stream of their own, drawn last, so no other draw
changes.

**Key pools** (`draw_pools`, #2961). A key pool is a simulated event entity below the
unit, such as a hospital stay or prescription. Only pools referenced by at least one
file's `per_key` are materialized, over the emitted years of those files. For each year
and each resident unit of the pool's kind, the pool draws an instance count from its
`mean` on its own stream (`key/<pool>`, with checked counts and allocation returning
`size_too_large` on overflow), assigns each instance a synthetic key from
`100 000 001`, and draws each declared attribute once per instance on its own stream
(`key/<pool>/<attribute>`): `date` attributes uniformly within the instance's year (or
on or after a referenced `after` date attribute through 31 December), and `code`
attributes uniformly from the attribute's drawable codes. A spec with no used pools draws
no pool streams, keeping existing outputs byte-identical. simplify: one year per pool
instance (a stay crossing New Year is two); give pools multi-year spans if a pipeline
joins one event across years.

**Rows.** A person file holds, each year, the persons its population rules admit (age
bounds, resident that year unless departed units stay). Without `per_key`, each unit has
one row with probability `rows_per_unit` when the mean is at most 1, else 1 plus a
Poisson draw for the rest. With `per_key`, the file hangs its rows off the named pool:
each eligible unit's pool instances in that year each draw `rows_per_unit` rows (same
share-or-Poisson rule), so a child file's keys appear in its parent at 100% on the child
side (for units both files admit), parent keys without children occur at the rate the
means give, and every file referencing a `key_attribute` sees the same instance value
across sources. Pool keys and pool attributes are resolved from the instance, and only a
column's own `null_rate` leaves one missing, so referencing columns agree at the default
rate. Otherwise a column draws its unit attribute when the rules name one, else one of
its codes (uniformly by default, keeping the all-sentinel fallback; or weighted when
`weights` is set: `{code: share}`, normalized by total weight over non-sentinel codes
only, with `"(other)"` spread evenly over unlisted non-sentinel codes; `weights` adds no
codes and is refused on uncoded/identifier/protected-key/attribute/key-pool columns as
`weights_not_coded`, on codes missing from the column's codes as `weights_code_unknown`,
on sentinels—including sentinel-only lists—as `weights_code_sentinel`, and when empty,
negative, zero-total or giving `"(other)"` positive weight with no unlisted non-sentinel
codes as `weights_invalid`), else a value of its type (from `quantiles` when set:
piecewise-linear between `p10`, `p25`, `p50`, `p75`, `p90` with outer slopes extended
into the tails; `compile` resolves semantic `quantile_scale` (`integer`, `continuous` or
`date`) from the same statistics class and integer flag `describe` uses so a binding
`type` override cannot change how published quantiles are read (a catalog `integer` on
float or `decimal(p,s)` storage draws integers clamped to the largest whole number that
fits, and a date on `int32`/text storage is written in the column's encoding,
`YYYYMMDD` without one),
refusing a true conflict between a binding `type` override and the catalog statistics
class as `quantiles_statistics_conflict` (prompting an explicit `statistics` override),
with tails clamped to storage and output format bounds, and a numeric draw never below
the rule's `min`, or 0 when no quantile is below 0: a day count or an amount the extended
lower slope would otherwise make negative (COS 2026-12-24; the catalog states no
minimum); refused on non-numeric/non-date,
coded, identifier, protected-key, attribute, packed or key-pool columns as
`quantiles_not_numeric`, when non-monotone as `quantiles_non_monotone`, and when
non-finite, outside storage/format bounds, or on date storage that cannot hold the
column's encoding accurately, or with a `min` over `p10`, non-finite or on dates, as
`quantiles_invalid`; otherwise amounts lognormal, text short and random). `zero_rate` is the
probability that a row of an integer or decimal amount is forced to 0 (days of
unemployment), drawn first; the missing rate applies to the other rows, and their
ordinary draw may also be 0. On a coded column the 0 is its first non-sentinel code that
is exactly 0, fits its storage and passes any code filter, compared as drawn (`zero_rate_no_zero` without one); on any other
column it is refused (`zero_rate_not_amount`). A unit's
municipality is drawn once from every municipality code in the spec, in its county where
one is, so a column may hold a code its own value set lacks; with no codes at all it is
the county seat (`<county>80`). A value set of sentinels only is drawn as such, text is
no wider than its held storage, and decimals keep every digit. Values are missing at the
column's rate (the spec's 2% by default), as a sentinel code where the value set has
one. Identifiers, unit keys and pool references are missing only at a rate the column states
itself (no employer), and the year never is.

**Codes that spell an empty cell.** Providers list how their source writes no value:
`.`, `*`, `**`, an empty code, `blank`, `blankt`, `NULL` (bracketed too). A column of
any type but text cannot hold one, so `compile` marks it a sentinel in the spec
(`spells_empty_cell`, a closed list, whatever the label). `generate` never writes a
sentinel that is no value of the column's type (on a numeric column, no number; one
outside its range or precision is refused): a missing draw takes another sentinel, or
NULL without one. A list of such codes alone leaves the column to be drawn from its type. Any other code its column cannot hold is refused: a category on a
numeric column is a wrong type, fixed with the binding's `type` or in curation, never
drawn as NULL. Where the empty cell is itself a category (`1` or `NULL` "not
unaccompanied"), `null_rate` sets its share.

Under a code filter (#2604; [../DESIGN.md](../DESIGN.md),
"Row filters by code"), every row of a filtered file passes the filter: the spec carries the
file's `code_filter` and the generator drops a row it does not admit. It compares as the
runner's SQL does, on the held storage: as numbers on integer and float storage (`01` and
`1.00` keep 1, a fraction nothing), as text otherwise, a storage the runner cannot select
refused (`filter_storage`), and on the code as drawn, before a project's type override converts it. Without a value set the
filtered column draws the filter's codes and, under each prefix, the linked
classification's codes (`codes_under` in `compile.rs`), those its storage holds; with none left, its rows are all dropped. Under
each prefix they are the most specific codes (one that another extends or names as its
parent is a level or a block), written as the delivery does and no longer than the
column's length, since analysis code must meet the subcodes it will meet in the extract
(COS 2026-12-24). A prefix with none is drawn as written and warned
(`prefix_codes_unavailable`): no code is made up. The filtered column
draws only the codes the filter admits and is never missing, so few rows are dropped. A
packed column (the order file's `packed`) draws one to three codes joined by its
separator, as many as its held width holds, from its code list or, without one, as
synthetic four-letter codes; a filtered file keeps a row when any of them is admitted. A
type override on it must be written as text (`packed_type`; not `identifier`, written as
int64) and keeps the held width, which every code drawn fits (`code_invalid`); no code
may contain the separator (`packed_code`). A column both packed and a löpnummer is a
löpnummer, written as int64, not as joined codes. The size
estimate counts three joined codes. A timeless file is drawn in the window's last year, and a
spec with only timeless files in 2024.

**Writers** (`write.rs`) follow the runner's types (reg_mona_runner/DESIGN.md, "Types
per format"), so a pipeline reads mock and real files alike:

  | type                                 | dta             | parquet                 |
  | :----------------------------------- | :-------------- | :---------------------- |
  | int storage, or integer without one  | long            | int32                   |
  | bigint, an identifier without one    | double `%20.0g` | int64                   |
  | decimal(p ≤ 15)                      | double `%20.0g` | decimal128              |
  | decimal(p > 15)                      | str             | decimal128              |
  | float, real, decimal without storage | double `%10.0g` | float64 (real: float32) |
  | date                                 | `%td`           | date32                  |
  | datetime                             | `%tc` (ms)      | timestamp(µs, UTC)      |
  | text                                 | str, NULL as "" | string                  |
  | bit, boolean                         | long (0/1)      | bool                    |

The CSV writer (`write::csv`) takes the file's `TextLayout` (defaulting to comma,
header, UTF-8, LF, quotes only when needed, empty missing, `.` decimal, ISO date,
byte-identical to the runner's CSV). Under `quote: needed`, a text value equal to
`missing` (`""`, `NA`, or `.`) is quoted so it stays distinct from NULL. Under
`windows-1252` (`encoding_rs`), any character the encoding cannot hold is refused as
`code_invalid`; under `quote: none`, any text value equal to `missing` or holding the
separator, a quote or a line break is refused as `code_invalid`. `write_all` validates
every text file's headers and cells before opening any destination so a layout refusal
leaves no partial output. Every file states that it is mock data where the format has a
place for it (the `.dta` dataset label, a Parquet key-value entry) and in
`mock_manifest.json`, never in a file or column name.

**Determinism.** The same spec, seed and `--persons` give byte-identical files: the
generator is xoshiro256\*\* written out (`rng.rs`, not `rand`, whose output may change
between releases), each file and column draws from its own stream keyed by its name, the
`.dta` timestamp is unset and Parquet's `created_by` is fixed.

**Refreshing the demography.** `data/refresh.sh` (bash, curl and jq) fetches the tables
from SCB's statistical database API (CC0) and rewrites both CSVs. Run it by hand at
release time when SCB publishes a new year; the diff is the review.

## Describe (`reg-mock describe`)

`reg-mock describe --project FILE --answers DIR --out FILE` (#2984) writes one ASCII-only
`describe_data.R` with the project's spec baked in from `project_data.json` and the saved
catalog answers (`fetch`), needing no `mock_rules.json` or compiled mock spec. The R
template lives at `crates/reg-mock/src/describe_data.R` (embedded via `include_str!`) and
carries `reg_mona_runner/facts.R` verbatim between marker lines (checked by xtask's
`runner_shared`).

- **Statistics class (ruling 7).** Default eligibility comes from catalog semantics (not
  physical storage): columns with a catalog value set or explicit project codes get
  `code`; catalog `integer`/`decimal` columns get `number` (with semantic integer scale
  carried independently of storage); catalog `date`/`datetime` columns, and columns whose
  date encoding ("Dates") is `yyyymmdd` or `date`, get `date`;
  everything else (including manual columns without project codes, packed columns, and
  every identifier, row key, carried key, held löpnummer (`lopnr`) and `unit_key` column
  across all segments and files) gets structure only (`none`). A reference without a
  binding is a source that needs the column as a key, and protects it, as a row or
  carried key's `role` does in the order file. The one exception is an order-file column
  the catalog types as a date in a role other than a key's: another source sharing the
  file orders it (a period column two tables share), so it is described for each source.
  A segment marked `coded = no`
  gives no codes even with a value set (maintainer 2026-12-21: a survey weight's values
  name what each weight stands for), so the column is classified by its type; this holds
  in `compile` too. A binding's `statistics`
  override is refused as `identifier_statistics` on any protected column (and
  `packed_statistics` on a packed column), `delivery.period` bindings to protected
  columns are refused as `identifier_period`, and non-protected overrides emit a
  `statistics_override` warning on stdout naming the column and stating what of its values
  the export will hold (labels for `code`, statistics and quantiles for `number` and
  `date`). A `structure_only` warning names each bound column of a person source with a
  `unit_key`, other than keys and identifiers, that gets no value statistics, and why. It
  also names a key column that is no identifier. It says to order it as a variable only for a
  catalog date, so no unflagged id number is advised into figures, and only where that gives
  figures: in a steward's order file, with no copy in a projection's file. A global order
  keeps its row keys however they are ordered.
- **Name guard (maintainer 2026-12-21).** A column whose delivered or catalog name (or
  variable slug) holds `lopnr`, `löpnr` or `personnr` gets structure only, whatever its flag,
  type or `statistics` override. When nothing else marked it, `describe` warns
  `identifier_flag_missing`, so the source gets fixed. Only in `describe` and only in
  this direction: catalog typing keeps exact names.
- **Special values.** The spec carries a `date` column's values spelled
  as the column writes them. `describe_dates` counts each by name before the encodings,
  on a native date too, and with them every form with an unknown month or day
  (`YYYYMM00`, `YYYY0000`, `YYYY-MM-00`, `YYYY-00-00`), stated or not. Quantiles, mean
  and SD leave all of these out. A CSV column with a value in bare digits is read as
  text, so `00000000` stays itself. These counts pass the same floor and cell key as
  every other row. A stated value held by fewer than `min_cell_count` persons gets no
  row, since its label alone would publish that somebody holds it; the form names stay.
  A stated `date_encoding` on the `delivery.period` column is refused
  (`date_encoding_period_column`), by `compile` too.
- **Dates.** A time-zone timestamp counts as its UTC day and year: DuckDB cannot cast it
  without the ICU extension, which MONA cannot download (`facts.R` `date_value`). Day
  numbers have five digits and the gate rounds statistics to four significant digits, so
  date quantiles from 1997 on are to the nearest 10 days; good enough for mock data.
- **Errors.** A query or read error can quote row values, so the script replaces it with
  a code naming the file and column. Once `check_input_files` has accepted the data folder
  as mock, the error's own text follows.
- **Header lines.** `fread` takes the first row of a headerless file of text for its
  header, and that row is a person's record. So text from a delimited file's first line is
  published only where the project confirms it is a header: `delivery.layout` states
  `header: true` (the default `true` is no statement), or the line names every column the
  project expects in the file. Otherwise the layout says `header` = `unconfirmed` and the
  number of `columns`, the file is read as headerless, so no column name in DuckDB holds its
  text, and its `describe_files` rows say `header_unconfirmed`. A file the project does not
  list is never confirmed: its column names are lost until someone lists it and states the
  header. A stated `header: false` stands in a file of text only. A stated `header: true` is
  believed, so `describe` warns (`header_stated`) for each source that states it. For a listed
  file left `unconfirmed` the log says how many expected columns the line named and which it did
  not, by the project's names alone.
- **Number columns.** `describe_present` splits a number column's rows into `missing`
  (NULL, blank text or a non-finite float), `zero`, `value` and `unread`: any other value
  that reads as no number, such as `-`, `1 234` or `12,5` in Parquet text, and under a decimal
  comma any text with a dot (`1.234` may be a thousands group). Quantiles, mean
  and SD cover the values that read. Text read as `missing` would pass for a high missing
  share with nothing to show it. A text file's decimal mark applies to its text columns
  too, since one odd value leaves a column as text.
- **Stated layout.** `delivery.layout`'s `header`, `missing`, `quote`, `separator`,
  `decimal` and `encoding` are baked in, and a file is held to each; the rest is detected.
  A defaulted value is no statement. A file ends `undetermined` where a stated separator
  reads it as one field and another splits it, where it is not the stated `utf-8`, and under
  `windows-1252` where it has a byte order mark, non-ASCII UTF-8 or a byte only the code page
  has (0x80 to 0x9F, such as `€` or a curly quote). `windows-1252` is read as latin-1, since
  DuckDB needs an extension for the code page. The encoding is judged on the first 256 KB,
  whether or not the data are read; past that, DuckDB refuses what it cannot decode, and
  UTF-8 it can decode as latin-1 reads as other letters.
- **Quoting.** A file whose quoting the project does not state and that only reads unquoted
  (a stray quote mark) keeps the marks in its values. If any field starts with one, the file
  is taken for a quoted one and ends `undetermined`: read on, `1` and `"1"` would be two
  persons, and a group under the floor could pass it. A mark inside a field passes. The
  first 50 rows and the full-column scan carry the check, so it reads no file a further time;
  a file not chosen for figures has the 50 rows alone. A stated
  `quote: none` is believed, except of person ids (next).
- **One person, two ids.** Two spellings of an id are two persons, and can lift a group over
  the floor. So a source gets no figures where a person id starts with a double quote mark, also
  after `=` or white space (`unit_key_quotes`), or where two of its ids differ only by white
  space, single or double quote marks or a leading `=` around them, or, in ids of digits, by
  leading zeros or a trailing `.0` (`unit_key_spellings`); ids padded alike everywhere pass.
  White space is any Unicode separator, control or format
  character. An id of nothing else is no person, as an empty one. No id is changed: the gate
  keys ids as stored. The check reads the collected distinct ids, not the files, unless it
  finds one.
- **Column matching.** A delivered column matches a spec column whatever its case, as in
  SQL Server (an exact match wins): a delivery may hold another of the catalog's
  spellings than the file's year takes (#2993). A name the project or the rules state
  (`unit_key`, `delivery.period`, a column rule) likewise names, besides the column
  written so, one differing only in case that holds the same variables for that source,
  since each year's file has its own spelling.
- **Execution.** Lives at the project root beside `run.R` (MONA) or `runner.toml`
  (reg-run), never in `src/`. Verifies mock/real input markers via `src/inputs.R`
  (`check_input_files`) before any row scan (unreadable metadata fails closed in the
  pipeline and marks the file unreadable without scanning it in describe). Uses one
  in-process DuckDB connection over Parquet, delimited text (`data.table::fread` head
  detection with `delivery.layout` honoured where stated ("Stated layout") and
  explicit DuckDB `read_csv` options:
  `skip = 0`, `allow_quoted_nulls = false`, key/period/code columns forced to `VARCHAR`; one
  `sniff_csv` over the whole file finds the column types and date formats, which the view then
  states, so that a query does not detect them again; physical first-record header
  verification, full-column validation;
  any mismatch, warning or failure becomes `undetermined` with no header line, column
  names or statistics; "Header lines" says when the first record is published), `.dta`
  (`haven`, Stata `""` to missing, `duckdb_register`), and `.sas7bdat` (structure-only in
  sprint 1: header/column inventory via `haven::read_sas` with `n_max = 0`, no spec
  matching or value statistics). Reuses the project's
  `src/cell_key.R` (`ck_key_table_db`, `ck_key_sum_db`), `src/disclosure.R`
  (`prepare_keys`, `read_keys`, `release_tables`), `src/inputs.R` (`check_input_files`) and
  `src/staging.R` (`write_staging`) over the shared key store. Stages into `aggregates`
  v5 (`counts.parquet`, `quantiles.parquet`, `statistics.parquet`): structure rows carry
  null truths; data-derived dimensions (codes, stated special values, coverage years) are floored at the
  policy's `min_cell_count`; codes are capped at 1,000 per column (staged sorted by code,
  never by true count) with `(other)`; one discrete-scale decision governs `type = 1`
  quantiles and `discrete_outcome` across numbers and dates; floating aggregates run
  single-threaded for repeatability; pre-gate checks enforce policy `max_rows` and
  uncompressed rewrite `max_file_bytes` with value-free diagnostics. On reg-run it stops
  after staging; on MONA it invalidates stale exports before fallible setup, verifies
  unique `PINS` for `export_gate.R`, `cell_key.R`, schema and policy before sourcing
  unpinned helpers, calls `export_gate()` into `output/describe/export`, and passes the
  receipt-verified gate review to `src/review.R`. `describe` itself reads no package;
  `calibrate` does.
- **Counting (#2984).** Every count is taken in DuckDB and one row per cell reaches R: a
  register can hold more than a billion rows, and one R row each took 60 to 290 MB per
  million. The SQL lives in the pinned `cell_key.R` beside `ck_key_sum()`, so the key
  arithmetic is one hash-checked file; the join to the record keys is an outer one that
  stops on an id without a key, and the key table is refused unless each id is on one
  row. A whole float or decimal code is grouped as an integer, as person ids are, so a
  column stored as an integer in one file and a float in another gives one `1`; text and
  fractions stay as stored. Codes are picked first (floor, 1,000 cap), then counted once
  with the rest as one group, so a person with several unkept codes is one person in
  `(other)`. Quantiles come from a count per distinct value, since DuckDB's own quantile
  functions hold every value in memory and cannot spill. `.dta` files are read whole by
  `haven`, one at a time, and
  moved into DuckDB. The distinct person ids alone are fetched, for the key file.
- **Choice of files (#3020).** `--structure-only` and `--figures SOURCE[=YEAR,...]` set
  `figures` on each file's sources in the baked spec; the default is every one. One rule in
  the script: a file with no source chosen is not read past its metadata or first lines, and
  says `not_selected` in `group_4` of its `describe_files` rows unless it has a status of
  its own. So the package says what its figures cover, and only a chosen file without data
  withholds a source. A year chooses the files that hold it alone: rows are never filtered,
  so a file of several years is chosen whole, without a year. A name or year that chooses no
  file is refused locally (`figures_source_unknown`, `figures_year_unknown`). Two things a
  structure-only run cannot give: the types of a text file's columns, which take a full read
  (`group_3` is null), and row counts, since the gate publishes counts of persons with cell
  keys and has no rule for a file's exact or rounded size.
- **Reads.** A Parquet file's own check is its metadata. Its data are first read by the
  queries that use them, so an unused column is never read, and a damaged page in a used one
  fails a query and costs the source its figures (`query_failed`).
- **Memory and threads.** DuckDB gets at most half the memory it detects, up to 8 GiB, and
  `REG_CPUS` threads (at most 8 where that is unset), then spills. A non-interactive run on
  delivered data in a `run.R` project gets up to 100 GiB and 16 threads. `MEMORY_GIB` in
  `run.R` states another limit, for a server that allows a job less; a mock run ignores it.
  A runner job keeps the 8 GiB: its `memory` is a budget figure that nothing enforces and
  that the job cannot see (`reg-run` would have to pass it in a variable as it does
  `REG_CPUS`). The limit is DuckDB's: R's own memory, and memory freed but not yet given
  back, come on top. On 1.5 billion rows at 100 GiB, 16 threads took 23 % less time than 8,
  and 24 about the same as 16. The process peaked near 80 GiB; at a 32 GiB limit it was
  above the limit for two minutes, 46 GiB at most. Both peaks were in the quantiles of a
  column whose values all differ, which read the source whole whatever the parts. The spill
  folder holds row data, so it lies in the project (`.regkit/tmp-describe`; under a runner
  the run's own `TMPDIR`, as the project is a read-only snapshot) and is removed at the end. A killed run's folder goes at the
  start of the next run on MONA; on a runner `reg-run` removes a job's `TMPDIR` when the
  job ends, however it ends. A folder that cannot be removed stops the start of a run and
  is named in the log at its end. Insertion order is not preserved, so every fetched
  result states its order; the single-threaded floating sums turn it back on.
- **Large sources.** Spilling is not enough for a grouping of mostly distinct pairs
  (person and code): DuckDB ran out of memory on 250 million rows under 6 GiB. So rows are
  grouped by person at most 10 million per GiB of the limit at once (`ROWS_PER_GIB`), and
  never fewer than 100 million (`MIN_GROUPED_ROWS`): 1 billion at 100 GiB. A `MEMORY_GIB`
  above the run's default limit does not enlarge the parts, so it is spare room. A source
  above the part size is written once to Parquet in the spill folder, its used columns only,
  split by a hash of the person id, and grouped one part at a time. A grouping takes about
  70 bytes a row (750 million rows a part added up to 50 GiB), so a full part is some 70 %
  of the limit: a failed query costs a new run, a copy only minutes. No person has rows in
  two parts, so persons and keys add up exactly and the counts do not depend on the split.
  Means, standard deviations and quantiles need no grouping by person and read the delivered
  files whole. Dominance
  shares are summed as whole numbers (multiples of a power of two, about 2^60 of them in
  the largest value), since a sum of doubles follows the order of the rows. So the staged
  files are the same bytes with and without the split, and for any memory limit and thread
  count. Rows
  without a person id are in no count, and are left out before the split.
- **A shared file.** Sources that split a file by the same id into the same number of parts
  share one copy, which holds the union of their columns. Each still queries its own columns
  under its own protection. The copy is deleted when the last of them is done. A union can
  fail where a source's own columns would not (a damaged page in another's column, a fuller
  disk), so where any file is shared, the first failed query deletes the copies and runs that
  source again, and every later one splits its own. Figures and statuses are thus those of
  unshared copies. Sources that call for different numbers of parts split the file once each.
- **Disk.** The parts take about the size of their columns as Parquet. The need is that of the
  copies a source still has to write, estimated from the first million rows of each file, with
  a quarter added and 10 GiB for the spill, and logged in whole GiB. Too little free space costs the source its figures
  (`query_failed`), before the parts are written. R cannot read free space, so DuckDB's own
  spill limit gives it; where that fails, the log says what a full disk needs after a failed
  write. The 10 GiB do not cover quantiles of a column whose values nearly all differ (51 GiB
  for 1.5 billion of them); that spill can fail later, for its source only. On MONA an
  optional `TEMP_DIR` in `run.R` moves the folder to another disk, into a subfolder named
  by a hash of the project's path so that clearing it touches no other project.
- **A failed source.** A query that fails, or a person id that fails its check ("One person,
  two ids"), costs that source its figures only: its rows are kept together until it is done,
  then added or dropped whole, and its `describe_files` rows say `query_failed` (or the
  check's own status) in `group_4`. The log names the
  source, column, table and DuckDB's error type from a fixed list. Only the failed-query
  error class is caught: a missing record key, a bad key table or a disclosure rule stops
  the run.
- **A file without data.** A file that cannot be read says `read_failed` in `group_4` of its
  `describe_files` rows: Parquet, `.dta`, `.sas7bdat`, text that ends `undetermined`, or a
  file whose mock label `check_input_files()` could not read. A text file that reads but
  has no header says `headerless`, or `header_unconfirmed` ("Header lines"): without column
  names it gives no data either. Figures from a source's other files would pass for the
  whole source's, so a source with any such file among those chosen gets none: the others say
  `source_incomplete`, its persons get no record key for it, and the closing warning names
  it with the reason. A structure-only run chooses no source, so its closing warning names the
  listed files that could not be read.

## Calibrate (`reg-mock calibrate`)

`reg-mock calibrate --project FILE --rules FILE --answers DIR --package DIR --out FILE
[--persons national|N]` (#3018) lays the figures of a gated `describe` package over the
current rules and writes a draft `mock_rules.json`; `calibrate.rs` is the one place. It
changes neither `compile`, the rules format nor `generate`: it compiles the current rules,
so population, keys and attributes stand and the catalog's codes and sentinel flags are
known, and it compiles the draft before writing it. It is a command and not a skill recipe
because a column can publish a thousand codes, which an agent cannot retype, and only the
compiled spec knows the sentinels. `--out` is a file beside `--rules`, so lookup files
resolve as they do for the rules, and `--rules` is never written over.

The package is a folder with the export gate's `receipt.json` for the `aggregates` schema,
version 6, and `describe` tables in it: research results pass the same gate and schema and
are refused. No older version is read, so `describe_data.R` stops at the start on another
pinned schema: an older gate would drop the new columns, pass, and leave a package refused
only after the round trip. The import step checked its hashes, so `calibrate` does not.
The draft holds published counts, so they reach `mock_rules.json` and `mock_spec.json`, in
the project's git beside the package.

A field is replaced only where the package publishes the figure; a suppressed cell keeps
the current value and nothing is reconstructed.

| Rule field | From | How |
| --- | --- | --- |
| `null_rate` | `describe_present`, sentinel rows of `describe_codes`, special-value rows of `describe_dates` | missing share `m`; with zero share `z`, `m/(1-z)`. Written when 0 too, else the default applies |
| `zero_rate` | `describe_present` | amounts only |
| `weights` | `describe_codes` | published row counts, sentinels left out |
| `codes` | compiled code lists and published codes | only when a file of the column lacks a published code |
| `quantiles` | `quantiles.parquet` | all five or none |
| `rows_per_unit` | `describe_files`, `describe_coverage` | below |

- **Codes** are matched by the value the column writes (an integer column's `1` is the
  catalog's `01`). A code the storage cannot hold is left out. Columns entered by hand and
  columns with `codes_from` take no `codes`: the project or the lookup file is their home,
  so the note names the codes to add there.
- **`(other)`** is kept only where the column has an unlisted code to spread it over, the
  existing rule, also when it is all a column publishes. Otherwise it is dropped and its
  share noted: the package says nothing about the tail, so no prefix rule invents one. A
  suppressed `(other)` keeps the current weights, since the named codes' shares are unknown
  without it.
- **Unread values.** A number column's `unread` rows are in the total of both shares, as neither
  missing nor 0, and `number_values` says how many there are.
- **Years.** Rules have no year and the package pools codes and quantiles, so those are
  drawn in every year. Date quantiles are carried only for a column whose sources compile
  to one file; in year-split files they would put the described years' dates into every
  year, and a day in the row's own year is better.
- **Columns sharing rules.** Sources that share a column's rules entry must have the same
  figures, else nothing is carried for it.
- **What the delivery covers** is stated, never assumed:
  `--persons national` for every resident, or the number of persons it covers. The package
  cannot say, and taking the nation for a sample or cohort gives means too low by the ratio
  of the two, with nothing in the draft to show it; an unchanged mean is better than that.
  So without `--persons` every `mean` stands and is listed as not carried.
- **Rows per unit.** `mean` = delivered rows / eligible person-years: rows from
  `describe_files` (for one file holding several years, from the period column's coverage,
  where a mock year without a published count keeps the mean; without coverage, its total),
  eligible persons from a population of 100 000 simulated with seed 1, admitted by
  `generate::eligible` and scaled to SCB's yearly totals, or to the stated number of
  persons in every year. A source with one row per person in every file is capped at 1.
  `per_key` and firm sources, and a source with a failed or suppressed file, are left. Two
  limits are printed and not solved: the rules cannot state the share with a row apart from
  their rows, and a stated number of persons is taken to have Sweden's age structure, so
  for a cohort of one age the means are set by hand.
- **Never drawn by rules**, so listed: attribute, key, pool, identifier and packed
  columns. `mean` and `sd` are not used, and there are no joint distributions.
