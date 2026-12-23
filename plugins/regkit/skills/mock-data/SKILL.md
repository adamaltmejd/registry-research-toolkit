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
simulated population built from SCB's public demography. It reads catalog metadata only,
never a data row; every key is synthetic. A project's pipeline reads them in a mock run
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
    per year (`scb_lsum_individer_sociala_agi_ku_2019`).
- `reg-mock fetch` calls the catalog itself; it does not use the agent's MCP servers.
  For a steward behind a sign-in it needs a credential, which the user sets up as the
  `catalog-search` skill's `references/data-stewards.md` says, "Stewards behind a sign-in"
  (without one, `fetch` refuses as `access_required` or `access_credentials`). The
  credential is the user's secret: never read the file that holds it, ask for its value or
  write it yourself.
- The project must validate first (`project-data` skill).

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
  random.
- **`null_rate` and `zero_rate`**: `null_rate` (default 0.02, settable for the whole spec)
  is the share missing; `zero_rate` forces 0, for a count most persons lack or a rare 0/1
  flag, and draws before `null_rate`. A date column's special values (`segments`) are
  drawn on its missing draws, so add their share to `null_rate`.

Read [mock-rules.md](references/mock-rules.md) before writing key pools (events such as a
hospital stay that join across files), `weights`, `quantiles`, `codes_from` lookups,
`map`, or columns entered by hand.

```bash
reg-mock compile --project project_data.json --rules .regkit/mock/mock_rules.json \
  --answers .regkit/mock/answers --out .regkit/mock/mock_spec.json
```

A column renamed within a year gets one mock column per name, and `compile` warns
(`column_renamed`, stdout). Ask the researcher which name the delivery uses, or read it
from the described package, and state it as the binding's `stored.name`: the two become
one column. Leave them if the delivery really holds both.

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

## 4. Calibrating from delivered data (`reg-mock describe`)

On **each delivery** (when data first arrives, and again on every new delivery), prompt
the user to run `describe_data.R` on the server (`project-data` skill, `references/delivered-data.md`). For
calibration, choose the sources the mock needs and few years of each:

```bash
reg-mock describe --project project_data.json \
  --answers .regkit/mock/answers --out describe_data.R --figures lisa=2015,2020
```

`reg-mock` never reads the exported package directly. Once the gated describe package is
approved and brought back to the laptop:

1. **Update `project_data.json`** first with any delivery facts (`delivery`, `stored`,
   `unit`, `unit_key`, manual items; `project-data` skill). Re-run `reg-mock fetch` if
   anything else than `delivery`, `stored`, `unit`, `unit_key` and `statistics` changed,
   such as a source's `period`, its bindings or a manual item.
2. **Propose updates to `.regkit/mock/mock_rules.json`** from the approved package
   (`counts.parquet` and `quantiles.parquet`) and apply them only once the user accepts.
   Skip any rate or rule whose required published counts or quantiles are suppressed
   (null), and **never** reconstruct, interpolate or guess withheld values:
   - `rows_per_unit`: `mean` $=$ rows $/$ eligible persons (or firms) for a year, **not**
     `n_units / n_persons`, which is rows per person who has a row: a `mean` of 1 or more
     gives every eligible person a row.
     - Rows: `n_units` of `describe_files` in `counts.parquet`, summed over the source's
       files of that year, all of them published. `mean` applies to each file: with several
       files of the source in a year, divide their summed `n_units` by the number of files.
       For one file holding several years, use the period column's `describe_coverage`
       `n_units` per year, or else the file's total divided by its number of years (say so in
       `reason`).
     - Eligible: for a firm source, the number of firms the delivery covers. For persons,
       those the source's `population` admits that year among the people the delivery
       covers. The source's own figures do not count them. Use the `n_persons` that year of
       a delivered source holding exactly those persons (a yearly population register with
       the same age bounds); else, for a delivery covering every resident, SCB's population
       of those ages that year (name the table in `reason`); for a sample or cohort, ask the
       user how many persons it holds. Never guess: without this number, leave `mean` as it
       is and tell the user.

     Average over the years and note variation in `reason`. Where `n_units` and
     `n_persons` are about equal (one row per person), keep `mean` at 1 or below. One
     number cannot state both the share with a row and their rows: below 1 nobody gets two
     rows in a year, from 1 up everybody gets one. With `include_departed`, `generate`
     also admits those who died or emigrated in earlier mock years, so a mean over
     residents gives somewhat more rows than the delivery holds. Leave a `per_key`
     source's `mean`: it is per pool instance, which the package does not count;
   - `null_rate` and `zero_rate`: from `describe_present` in `counts.parquet`
     (`group_3` = `missing`, `zero`, `value`, pooled across years or from a
     representative year; skip if any required cell is suppressed). Because `reg-mock`
     draws `zero_rate` before `null_rate`, on a numeric column with zero share $z$ and
     missing share $m$ propose `zero_rate` $= z$ and `null_rate` $= m / (1 - z)$ (or `0`
     if $z = 1$). A column with a date encoding takes no `zero_rate`, `year` and `yyyymm`
     columns included, though `describe_present` gives those a `zero` share: put its zeros
     in as special value `0` (the catalog's, or in `stored.special_values`) and propose
     `null_rate` $= m + z$. On date columns propose `null_rate` $= m + d$, where $d$ is
     the share that the column's `stored.special_values`, else the catalog's
     `special_values`, have in `describe_dates` on the same total (`reg-mock` writes every
     missing draw of such a column as one of them, never NULL). Record
     `stored.date_encoding` or `stored.special_values` where the delivery differs from the
     catalog. On coded columns,
     `describe_present` counts only SQL NULLs as `missing` while published missing-value
     sentinel codes appear in `describe_codes`: combine published sentinel counts and
     SQL NULL counts on the same pooled total-row denominator $N = n_{\text{null}} +
     n_{\text{nonnull}}$ to compute `null_rate` $= (n_{\text{null}} + n_{\text{sent}}) /
     N$, and when **both** SQL NULLs and sentinel codes occur, flag to the user that
     `reg-mock` writes every missing draw as a sentinel code when sentinels exist and
     cannot distinguish the two;
   - `weights`: from `describe_codes` in `counts.parquet` (`group_3` = code or
     `"(other)"`). Convert published `n_units` (or `n_persons` for one-row-per-person
     tables) into `{code: share}`, omitting missing-value sentinel codes (rolled into
     `null_rate` above) and renormalizing over the remaining non-sentinel codes. Keep
     `"(other)"` when published **only** if at least one non-sentinel code of the column
     remains unlisted to receive it; if every known non-sentinel code already has a
     weight (so `"(other)"` has no recipient and would fail `weights_invalid`), flag the
     unrepresented share to the user and propose omitting `"(other)"` for their approval
     — never guess rare labels. If the delivery contains a published code the column's
     catalog or project list lacks, propose adding it to `codes` (catalog column) or
     `manual.codes` in `project_data.json` (manual column) first — `weights` adds no
     codes and refuses unknown ones;
   - `quantiles`: from `quantiles.parquet` (`table == "describe"`, `group_1` = source,
     `variable` = column), **only when all five** (`p10`, `p25`, `p50`, `p75`, `p90`)
     are published (non-null; the gate suppresses each quantile independently). When all
     five are present, copy them directly (already over non-missing, non-zero values for
     numbers, and day numbers since `1970-01-01` for dates, rounded to four significant
     digits: to the nearest 10 days for dates from 1997 on); if any is suppressed, skip
     `quantiles` for that column;
   - Do **not** draw from `statistics.parquet` (`mean` and `sd`), and inspect
     `describe_dates`, `describe_coverage` and `describe_keys` for period and key
     realism.
3. **Verify mock realism:** compile and regenerate `.regkit/mock-data/`, then run
   `reg-run local describe` (or `Rscript describe_data.R` locally in MONA mode) and
   compare the mock package's `quantiles.parquet`, `statistics.parquet` (mean and SD) and
   `counts.parquet` against the real approved package.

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
- To make the mock closer for a specific test, add a post-step in the project that edits
  the generated files; keep it in the project's own code, not in the spec. It must keep
  each file's `reg_mock` metadata, which `arrow::write_parquet(df, ...)`
  drops (the next mock run stops: `the mock label does not match the mode`): write an
  Arrow Table that carries the original's `$metadata`.
- Geometry, uuid and binary columns, and SQL storage the runner refuses, are refused.
