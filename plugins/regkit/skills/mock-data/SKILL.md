---
name: mock-data
description: Generate local mock register data from a project_data.json with
  `reg-mock`, so analysis code runs on the researcher's machine before the real
  extract exists. Use when the user asks for mock, synthetic or fake data for a register
  project, or a mock run of their pipeline.
---

# Mock register data

`reg-mock` writes files shaped like the project's delivery: the same file and
column names, the runner's types and format (`.dta`, Parquet or CSV), drawn from a
simulated population built from SCB's public demography. It reads catalog metadata and, in
`calibrate` only (step 4), the published aggregates of a gated export that the user has
approved for model access; never a data row. Every key is synthetic. A project's pipeline reads them in a mock run
(`run.R` locally, or `reg-run local`), in place of the delivered files.

The paths below are a project's as `project-setup` lays it out: answers, rules and spec
in `.regkit/mock/`, committed; the generated files in `.regkit/mock-data/`, ignored.

Three steps, each leaving a file the researcher can review and commit: save the
catalog's answers, write the rules and compile them into `mock_spec.json`, generate.

## 0. The binary and the catalog

- `reg-mock` is a local tool, always at the latest release: the `project-setup` skill's
  `references/local-tools.md` has the check and the install command.
- The answers come from the catalog the project orders from, the one its `catalog`
  names, over MCP (a server for another catalog refuses with `catalog_mismatch`):
  - a steward's catalog (the project's `steward-catalog` server,
    `https://<steward-host>/mcp`) with mode `materialize`, which gives the delivery's
    own file and column names, file by file as the extract writes them. Mode `order` on
    a steward's project is refused (`order_on_steward`);
  - the global catalog (`https://regkit.se/mcp`) with mode `order`. Files then
    follow the standard names: the table's public id with `_` for `/` and `-`, one file
    per year (`scb_lsum_individer_sociala_agi_ku_2019`). A school-year table (the order's
    `school_year_tables`) has one per school year, named by its first: `_2019` is 2019/20.
- `reg-mock order` and `fetch` call the catalog themselves; they do not use the agent's
  MCP servers. For a steward behind a sign-in they need a credential, which the user sets
  up as the `catalog-search` skill's `references/data-stewards.md` says, "Stewards behind a
  sign-in" (without one, they refuse as `access_required` or `access_credentials`). The
  credential is the user's secret: never read the file that holds it, ask for its value or
  write it yourself.
- The project must validate first (`project-data` skill): `reg-mock order --catalog
  <catalog-mcp-url> --project project_data.json --operation validate` checks the file
  itself, and `data.ok` must be `true`. When `reg-mock` cannot make the call (no
  network, no credential), pass the document to the `order` tool.

## 1. Save the answers

```bash
reg-mock fetch --catalog <catalog-mcp-url> --project project_data.json \
  --mode order|materialize --out .regkit/mock/answers \
  [--order-file order_file.json]
```

`fetch` sends the project to the catalog's MCP tools and saves the order answer, every
segment page for each column, and every page of each value set, unchanged, with the
project it sent (`fetched_project.json`). It replaces the answers saved before only once
all have arrived, and waits out the hosted rate limit, so a very large project takes about
a second per call once the limit's burst is used up. Value sets saved from the same
catalog release are kept, not asked again, so fetching into the same `--out` is faster
than the first fetch. A refusal is JSON on stderr, exit 2, as for compile;
`catalog_refused` items carry the catalog's own findings, errors first, each with its
level and code; only the errors block, and the warnings and notes listed with them say
what else the order would change. One at `/catalog`, whose message names two catalogs,
means `--catalog` is the wrong server: fetch again from the URL of the catalog the
project's `catalog` names, without editing the project (for the global catalog, with
`--mode order`). Fix any other finding in the project (`project-data` skill) and fetch
again.

With `--mode materialize`, `--order-file` also writes the order file itself, the file the
steward's extract runner reads. The saved `manifest.json` is the catalog's answer around
it (with `meta`), which `compile` reads and the runner refuses: hand over the order file,
never `manifest.json` (`project-data` skill, step 9). The order file carries the hash of
the project it was made from: run `fetch` with `--order-file` again before you hand it
over if `project_data.json` has changed.

Commit `.regkit/mock/answers/`: compile reads only these files, so the mock never depends on
the network again. Edits to delivery facts (`unit`, `unit_key`, `delivery`, a binding's
`stored`) and to `statistics` need no new fetch. After any other project edit, fetch again:
compile refuses answers saved for another project (`answers_stale`), and an order file of
another version than the runner reads (`manifest_version`).

## 2. Write the rules and compile

The catalog cannot say who a table holds or how many rows a person has. Write those mock
choices in `.regkit/mock/mock_rules.json` (version 3), one entry per project source, and
give the reason for each choice so the researcher can judge it. Delivery facts (delivered
file names and subfolders, delimited text layout, stored column names and types, period
columns, and source `unit`/`unit_key`) live in `project_data.json`, not in
`mock_rules.json`; `compile` refuses a source without a `unit`:

```json
{
  "version": 3,
  "sources": {
    "lisa": {
      "population": { "age_min": 15 },
      "rows_per_unit": { "mean": 1, "reason": "yearly snapshot of residents 15+" },
      "columns": {
        "Kon": { "attribute": "sex", "map": { "male": "1", "female": "2" } },
        "FodelseAr": { "attribute": "birth_year" },
        "Kommun": { "attribute": "municipality" },
        "Civil": { "weights": { "G": 0.42, "OG": 0.41, "(other)": 0.17 } },
        "DispInk": {
          "zero_rate": 0.04,
          "quantiles": { "p10": 1200, "p25": 2100, "p50": 3200, "p75": 4600, "p90": 6400 }
        }
      }
    },
    "par": {
      "rows_per_unit": { "mean": 1.8, "reason": "1.8 outpatient visits per resident and year" }
    }
  }
}
```

Four choices need judgment:

- **`population`**: `age_min`, `age_max`, and `include_departed` for registers that keep
  the dead and emigrated (cause of death).
- **`rows_per_unit`**: `mean` and `reason`. `mean` counts rows per eligible person (or
  firm) and year in each of the source's files, those without a row included: below 1, the
  share with a row; above 1, the mean count. Eligible is everyone the source's `population`
  admits that year. `population` does not apply to a firm source: every mock firm is
  eligible, every year.
- **Key columns**: mark the row's own person or firm id `person_key` or `firm_key` in
  every file it should join across, unless the source's `unit_key` in `project_data.json`
  already names it; a parent's id is `mother_key` or `father_key`. Any other identifier is
  random, and does not repeat within a file while the column holds enough ids.
- **Row keys**: no part of a row key is missing unless a rule states its `null_rate`.
  `compile` warns `row_key_repeats` where the mock can still repeat one (two jobs at one
  employer, a month drawn twice): assert that key on real data only, and never add a
  dedup to the pipeline for it, which would hide real duplicates.
- **`null_rate` and `zero_rate`**: `null_rate` (default 0.02, settable for the whole spec)
  is the share missing; `zero_rate` forces 0, for a count most persons lack or a rare 0/1
  flag, and draws before `null_rate`. A date column's special values (`segments`) are
  drawn on its missing draws, so add their share to `null_rate`. An identifier, unit key or
  pool reference is missing only where its own rule states a rate (no employer: a
  `null_rate` on the employer's id).
  For a yes/no flag whose "no" is an empty cell (its codes are `1` and `NULL`, `blank` or
  `.`), the mock draws "yes" on nearly every row: set `null_rate` to the share of "no".
  On a text column also set `"codes": [{ "code": "1" }]`, or the mock writes `blank` or
  `.` as a word (on a manual column, remove that code from `manual.codes` instead).

Read [mock-rules.md](references/mock-rules.md) before writing key pools (events such as a
hospital stay that join across files), `weights`, `quantiles`, `codes_from` lookups,
`map`, or columns entered by hand, and for its recipes: diagnosis and ATC codes, sex, rare
outcomes and partial death dates.

```bash
reg-mock compile --project project_data.json --rules .regkit/mock/mock_rules.json \
  --answers .regkit/mock/answers --out .regkit/mock/mock_spec.json
```

A column renamed within a year gets one mock column per name, and `compile` warns
(`column_renamed`, stdout). Ask the researcher which name the delivery uses, or read it
from the described package, and state it as the binding's `stored.name`: the two become
one column. Leave them if the delivery really holds both.

`compile` also warns of a column it fills with made-up values (stdout, exit 0), naming
where the fix goes. `codes_unstated`: a coded column without a code for a value (no list,
as is common for diagnosis and ATC columns, or missing-value codes alone, which may then
be all the mock draws); write its codes in the rules. `date_unstated`: a date held as
text or a number with nothing stating how it is written; read that from the described
package or ask the researcher, never guess. Fix those the analysis uses and tell the
researcher about the rest.

A refusal is JSON on stderr, exit 2: every problem at once, each with a `code`, where
(`at`) and what to do. Fix the rules or save the answers again; never edit
`mock_spec.json` by hand. Show the researcher the rules and the compiled spec's files
and columns, and commit both.

## 3. Generate

```bash
reg-mock generate --spec .regkit/mock/mock_spec.json --out .regkit/mock-data \
  [--seed 1] [--persons 10000]
```

The mock folder mirrors the server's data folder, each file at the path it has there (the
approved `describe_data.R` package shows it; else ask the server's human): record any subfolder in
`delivery.path` in `project_data.json`, and `generate --out .regkit/mock-data` creates
those subfolders and writes `mock_manifest.json` in each folder automatically.

The same spec, seed and size give the same bytes. More than 1 000 000 persons needs
`--allow-large`.

`generate` prints an estimate (stdout) of the rows and bytes it will write, the largest
files first, before writing anything, and refuses an estimated total above 2 GiB unless
`--allow-large` is given. It is a rough estimate that can be off in either direction. A table with no
year column repeats its yearly rate over every year it holds, so a large estimate usually
means a source with many years. Ordering fewer years changes the project, so `compile` refuses the saved
answers (`answers_stale`): edit the project, run `fetch` again, then `compile`. Lowering only a source's `rows_per_unit` in the
rules needs only `compile` again. `compile` warns (`rows_per_person` on stdout, exit 0) for a source whose
expected rows per person across its years exceed 50; show the researcher that warning.
It also warns (`person_keys`) of a file with more than one `person_key` column: fix the
rules so only the row's own id is one; and (`key_unmarked`) of an unmarked column named
like another file's `person_key` or `firm_key` (case ignored), which otherwise draws a
random value and will not join.

Delete `.regkit/mock-data/` before generating again: `generate` leaves
files from an earlier spec in place. Each file states it is mock data where the format
supports metadata (the `.dta` label, Parquet metadata) and `mock_manifest.json` lists
every written file (with its extension) and row count.

## 4. Calibrating from delivered data (`describe`, `calibrate`)

On **each delivery** (when data first arrives, and again on every new delivery), prompt
the user to run `describe_data.R` on the server (`project-data` skill, `references/delivered-data.md`). For
calibration, choose the sources the mock needs and few years of each:

```bash
reg-mock describe --project project_data.json \
  --answers .regkit/mock/answers --out describe_data.R --figures lisa=2015,2020
```

`calibrate` reads that package's published aggregates, never a row. Run it only once the
user has approved the package for model access and it is imported to
`results/<date>-describe/` (`delivered-data.md`, step 3; on a runner server
`results/<run>/`).

To have the delivery's own codes and their shares for a column `describe` reads for
structure only (a diagnosis or ATC column without a code list), give its binding
`"statistics": "code"` before `describe`. The export then holds its code counts, so ask
the user first, and never on free text (notes, names, addresses).

1. **Update `project_data.json`** first with any delivery facts (`delivery`, `stored`,
   `unit`, `unit_key`, manual items; `project-data` skill). Re-run `reg-mock fetch` if
   anything else than `delivery`, `stored`, `unit`, `unit_key` and `statistics` changed,
   such as a source's `period`, its bindings or a manual item.
2. **Draft the rules from the package:**

   ```bash
   reg-mock calibrate --project project_data.json --rules .regkit/mock/mock_rules.json \
     --answers .regkit/mock/answers --package results/<date>-describe \
     --out .regkit/mock/mock_rules.draft.json --persons <national|N>
   ```

   `--persons` states what the delivery covers: `national` for every resident, else the
   number of persons it covers (a sample or cohort: `--persons 25000`). The package cannot
   say. Ask the user and never guess; if they do not know, leave the option out, and every
   `rows_per_unit.mean` stays as it is.

   The current rules must compile; the draft keeps them and replaces a field only where
   the package publishes the figure: `null_rate`, `zero_rate`, `weights` (published row
   counts), `codes` (where a file's column lacks a delivered code), the five `quantiles`
   and `rows_per_unit`. A suppressed figure keeps the current value: **never**
   reconstruct, interpolate or guess withheld values, in the draft either. The draft
   compiles, and `--rules` is never written over.
3. **Work through what it prints** (stdout, `warnings`, each with a `code`, `at` and
   message) and tell the user what it means for their mock:
   - `not_carried`: the field kept its value. Where the message names codes to add to
     `manual.codes` or a lookup file, or a `project_data.json` edit, propose it and run
     again.
   - `min_dropped`: the draft removes a column's `min`, which the published figures
     contradict: tell the user.
   - `number_values`: rows of a number column hold values that read as no number. Where the
     file writes a decimal comma, propose `delivery.layout.separator` and `decimal` and
     describe again; else ask what they stand for.
   - `date_values`: dates the mock would write otherwise than the delivery: propose the
     named `stored.special_values` or `stored.date_encoding` and run again.
   - `dropped_share`: rows hold codes the package does not name and the column has no
     other code to take them, so the named codes are drawn too often.
   - `missing_shape`: the mock writes every missing draw as a missing-value code, in equal
     shares.
   - `pooled_years`: codes and number quantiles are the described years pooled.
   - `rows_per_unit`: each mean is delivered rows per **eligible** person and year among
     those `--persons` states. A number of persons is taken to have Sweden's age structure
     every year: for a cohort that does not (one age, or only the old), set `mean` = rows /
     (eligible persons × years) from what the user says about it. Below 1, `mean` is the
     share with a row and nobody gets two in a year; from 1 up, everybody has a row. A firm
     source is left as it is: `mean` = rows / (firms the delivery covers × years), from a
     number the user states. A `per_key` source is left too: its `mean` is per pool
     instance, which the package does not count. Never guess a number of persons or firms.
4. **Show the user how the draft differs** from the rules. Once they accept, move the
   draft over `.regkit/mock/mock_rules.json`, compile and regenerate
   `.regkit/mock-data/`.
5. **Verify mock realism:** run `reg-run local describe` (or `Rscript describe_data.R`
   locally in MONA mode) and compare the mock package's `quantiles.parquet`,
   `statistics.parquet` (mean and SD) and `counts.parquet` against the real approved
   package.

## Done

The mock data is done when `compile` and `generate` exit 0 and the pipeline's mock run
(`Rscript run.R` locally on MONA's template, `reg-run local pipeline` on a runner's) reads
every file. Right after setup the pipeline has no analysis and reads none: `compile` and
`generate` are then enough.

## Limits

- The data are plausible in shape, not in content: values within a column are drawn
  independently, so no relation between columns (income by age, diagnosis by sex)
  survives beyond the population's age, sex, county, deaths and parents. Never read a result off
  a mock run.
- A numeric column without bounds in the catalog is drawn without a real-world cap
  (unless shaped with `quantiles`): a score that is 0–320 in the data can reach
  thousands in the mock. A range assertion that holds on real data can fail on mock
  data; assert such a bound only on columns the mock is shaped to.
- Mock rows come in a fixed order, a delivery's in none: sort or join by key, never by
  position.
- A missing text value is `NA` in the mock, while a delivery can also hold a blank there,
  in columns the mock cannot know: test `is.na(x) | x == ""`.
- To make the mock closer for a specific test, add a post-step in the project that edits
  the generated files; keep it in the project's own code, not in the spec. It must keep
  each file's `reg_mock` metadata, which `arrow::write_parquet(df, ...)`
  drops (the next mock run stops: `the mock label does not match the mode`): write an
  Arrow Table that carries the original's `$metadata`.
- Geometry, uuid and binary columns, and SQL storage the runner refuses, are refused.
