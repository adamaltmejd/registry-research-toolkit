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
  For a steward behind a sign-in it needs a credential, and a steward uses one of two
  routes (`catalog-search` skill, `references/data-stewards.md`, which says how to tell
  them apart: `401` "Password required" is a password, a redirect to
  `cloudflareaccess.com` or `403` is Cloudflare Access):
  - **a password**: `password` in the steward host's table of the user's credentials file
    `~/.config/regkit/credentials` (mode 600, which `reg-mock` refuses if others can
    read it), or `STEWARD_PASSWORD` and `STEWARD_HOST` in the environment;
  - **Cloudflare Access**: `cf_access_client_id` and `cf_access_client_secret` in that
    table, or `CF_ACCESS_CLIENT_ID`, `CF_ACCESS_CLIENT_SECRET` and `STEWARD_HOST`.

  The file works however the agent was started, so prefer it: the desktop app loads no
  `.envrc`. The environment overrides the file. Both send the credential only to that
  host, only over https. The user creates the file; never ask for its contents or write
  a secret yourself. Without a credential such a steward is refused as `access_required`
  (the message says which route); a half-set, doubled or unsendable credential, or a
  file others can read, as `access_credentials`.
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
`mock_rules.json` (rules of an older version: [UPGRADING.md](../../UPGRADING.md)):

```json
{
  "version": 3,
  "sources": {
    "lisa": {
      "population": { "age_min": 16 },
      "rows_per_unit": { "mean": 1, "reason": "yearly snapshot of residents 16+" },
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
      "rows_per_unit": { "mean": 1.8, "reason": "about two outpatient visits a year" }
    }
  }
}
```

- `unit` and `unit_key` live on the source in `project_data.json` (`unit`: `"person"` or
  `"firm"`, required at compile — omitting it is refused as `unit_missing`; `unit_key`
  marks the file's `person_key`/`firm_key` column so `mock_rules.json` needs no
  `person_key`/`firm_key` column rule). `population`: `age_min`, `age_max`, and
  `include_departed` for registers that keep the dead and emigrated (cause of death).
- `rows_per_unit`: `mean` (below 1, the share with a row; above 1, the mean count) and
  `reason`. Set `per_key` to a pool name from `keys` to draw `mean` rows per pool
  instance instead of per unit and year.
- Project-wide `keys` (key pools) model simulated event entities below the unit (such as
  a hospital stay or prescription) that join tables across sources and registers:

  ```json
  "keys": {
    "stays": {
      "unit": "person",
      "mean": 0.12,
      "reason": "about one inpatient stay per eight persons a year",
      "attributes": {
        "admission_date": { "type": "date" },
        "discharge_date": { "type": "date", "after": "admission_date" },
        "ward": { "type": "code", "codes": [{ "code": "101" }, { "code": "201" }] }
      }
    }
  }
  ```

  Each pool draws instances once per resident unit and year, and draws each attribute once
  per instance (`date` within the instance's year, optionally `after` another date
  attribute of the same pool; or `code`, from inline `codes`, `codes_from`, or—when
  neither is set—the catalog or project codes of the columns referencing it). A source
  whose rows belong to the entity sets `"rows_per_unit": { "per_key": "stays", "mean": 1,
  "reason": "..." }`, and any column in any source's file references the instance id with
  `"key": "stays"` (never missing; synthetic ids from 100M, disjoint from persons, firms,
  random ids and other pools) or an attribute with `"key_attribute":
  "stays.admission_date"`. So the same stay shows the same id and admission date in the
  visits file, a diagnosis file, and another register's file. Pool instances are scoped to
  one year (a stay crossing New Year is two). Compile refuses an unknown pool
  (`key_unknown`), an unknown or malformed attribute (`key_attribute_unknown`), a `key` or
  `key_attribute` without matching `per_key` (`key_without_rows`), a unit mismatch
  (`key_unit`), a pool key in Parquet `real` storage (`key_inexact`), a pool key that
  does not cover every emitted file year (`key_years_incomplete`), an attribute whose
  type or codes do not fit the column's storage precision (`key_attribute_type`), a `map`
  on a date pool attribute (`key_attribute_map`), an empty or `.`/`/`-containing
  pool/attribute name (`key_name_invalid`), an invalid or cyclic `after`
  (`key_attribute_after_invalid`), a `code` attribute with no codes
  (`key_attribute_no_codes`), an identifier or held löpnummer referencing a `code` pool
  attribute (`identifier_codes`), a manual column with project-declared codes taking pool
  codes outside them (`codes_in_project`), and conflicting column rules
  (`key_column_conflict`).
- `columns`, by the column's name in the compiled file (its `stored.name` when set in
  `project_data.json`, or the manifest column name on a steward, never the shorter
  `stata_name` a `.dta` file shows; where a variable's spelling changes case between
  years, one entry covers them all, and an entry written exactly wins): `attribute`
  (`person_key`, `mother_key`, `father_key`, `firm_key`, `sex`, `birth_year`,
  `birth_date`, `age`, `county`, `municipality`, `death_date`, `year`), `key` (pool id),
  `key_attribute` (`<pool>.<attribute>`), `map` from a unit attribute's or a `code`
  `key_attribute`'s value to the delivered code (`male`/`female` for sex; refused on a
  `date` `key_attribute` as `key_attribute_map`), `null_rate`,
  `zero_rate`, `weights`, `quantiles`, `codes` replacing the catalog's, or `codes_from` reading them from a
  project CSV lookup file (`{ "file": "lookup/sjukhus.csv", "column": "kod", "label":
  "namn" }`, `label` optional; mutually exclusive with `codes`, refused as
  `codes_both`). `codes_from.file` is a UTF-8 CSV with a header, relative to
  `mock_rules.json` and inside its folder (so under `.regkit/mock/`; no absolute path or
  `..`, refused as `codes_file_outside`). Codes keep file order; an empty list, blank,
  duplicate or malformed/quoted code, unterminated quoting, or missing column is refused
  (`codes_file_invalid`), and `codes_from` on an identifier or key column is refused
  (`identifier_codes`). `compile` copies
  the codes into `mock_spec.json`, so `generate` reads no lookup file and nothing leaves
  the project. Mark the row's own person or firm id
  `person_key` or `firm_key` in every file it should join across; a parent's id
  (Flergenerationsregistret's mother and father columns) `mother_key` or `father_key`,
  which hold a woman and a man of the population 15–45 years older; any other
  identifier is random. `zero_rate` is the probability that a row of an integer or decimal
  column is forced to 0, for a count most persons lack (days of unemployment) or a rare
  0/1 flag; `null_rate` applies to the other rows, which draw as usual and may also be 0.
  For `AterPNr` with codes 0 and 1, 0.998 leaves 0.2% drawn from both codes: about
  0.1% ones. Compile refuses it on an identifier, an attribute or another type, and on a
  coded column without a code 0.
- `weights` (`{code: share}`, optional `"(other)"`) reweights a coded column's existing
  non-sentinel codes (from the catalog, `codes`, `codes_from` or `manual.codes`) and adds
  none: `"(other)"`'s share is spread evenly over unlisted non-sentinel codes, and
  omitted codes get weight 0 without `"(other)"`. Non-negative finite weights are
  normalized by their sum. Compile refuses `weights` on an uncoded, identifier, row/carried
  key, attribute or key-pool column (`weights_not_coded`), on a code the column's codes
  lack (`weights_code_unknown` — add the code to `codes` or `manual.codes` first), on a
  missing-value sentinel including sentinel-only lists (`weights_code_sentinel` — control
  missingness with `null_rate`), and when empty, negative, summing to zero, or giving
  `"(other)"` positive weight with no unlisted non-sentinel codes (`weights_invalid`).
- `quantiles` (`{"p10": ..., "p25": ..., "p50": ..., "p75": ..., "p90": ...}`) draws an
  uncoded numeric (`integer`, `decimal`) or date (`date`, `datetime`, as day numbers
  since `1970-01-01`) column piecewise-linearly between the five quantiles with the
  outer slopes extended into the tails, preserving semantic integer scale on float
  storage, writing non-native date storage (such as `int32` or `text`) as `YYYYMMDD`,
  and clamping tails to storage bounds. `zero_rate` and `null_rate` still draw first,
  matching `describe_data.R`'s non-missing, non-zero quantiles. Compile refuses
  `quantiles` on a non-numeric/non-date, coded, identifier, row/carried key, attribute,
  packed or key-pool column (`quantiles_not_numeric`), when non-monotone
  (`quantiles_non_monotone`), or when non-finite, outside the column's storage/format
  range, or on date storage that cannot hold `YYYYMMDD` accurately (`quantiles_invalid`,
  including `YYYYMMDD` integers passed in place of day numbers).
- Optional: `null_rate` for the whole spec (default 0.02). Delivered file names,
  subfolder paths, delimited text layouts, period columns and stored column names/types
  are recorded on the source and bindings in `project_data.json` (`project-data` skill,
  "Recording delivery facts"); `mock_rules.json` version 3 has no `rename` or `layout`.
  Compile reads `delivery` and `stored` from `project_data.json` (refusing
  `delivery_in_manifest` on a steward's catalog sources where the order file already gives
  them, `delivery_disagrees` / `layout_disagrees` / `delivery_period_disagrees` /
  `column_names_disagree` when sources sharing a file differ, `column_name_collision` when
  distinct columns resolve to the same name, `period_encoding_incompatible` when the
  column's storage and format cannot hold `delivery.period.encoding` accurately,
  `delivery_file_unknown` / `delivery_period_column_unknown` / `unit_key_unknown` for
  unmatched names, `file_path_conflict` for folder-case or file/folder/manifest
  collisions, and `layout_decimal_separator` for `,` decimal with `,` separator). Under `delivery.layout` with `quote: needed`, a text value equal
  to `missing` is quoted so it stays distinct from NULL; `generate` validates every text
  file before writing and refuses a character `windows-1252` cannot encode, or under
  `quote: none` a value equal to `missing` or holding the separator, a quote or a line
  break (`code_invalid`).
- Columns and sources entered by hand (`manual` in `project_data.json`) need no answers:
  compile reads their name, type, optional `stored.type` and codes from the project. A
  manual column joins its source's files (from a materialize answer, the files the order
  file puts it in, under the file's spelling of its name); a manual source gets files
  named `<source>_<year>` unless `delivery.file`/`delivery.files` renames them. Give a
  manual source its `population` and `rows_per_unit` under `sources` like any other
  (stating `unit` on the source in `project_data.json`), and key its columns by their
  `manual.column`. A rule's `codes` on a manual column is refused (`codes_in_project`):
  edit the project's. `codes_from` on a manual column is allowed only when
  `project_data.json` states no `manual.codes` for it (otherwise `codes_in_project`).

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
the user to run `describe_data.R` on the server (`project-data` skill, "Delivered data"). For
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
   - `rows_per_unit`: from `describe_files` in `counts.parquet` (`n_units / n_persons`
     per source and year where both are published, averaging across years or noting
     variation in `reason`);
   - `null_rate` and `zero_rate`: from `describe_present` in `counts.parquet`
     (`group_3` = `missing`, `zero`, `value`, pooled across years or from a
     representative year; skip if any required cell is suppressed). Because `reg-mock`
     draws `zero_rate` before `null_rate`, on a numeric column with zero share $z$ and
     missing share $m$ propose `zero_rate` $= z$ and `null_rate` $= m / (1 - z)$ (or `0`
     if $z = 1$); on date columns propose `null_rate` $= m$. On coded columns,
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
