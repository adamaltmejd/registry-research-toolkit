# The export gate

The release stage is the toolkit's export gate, not project code. Its canonical source
is the `reg_export_gate/` folder of the toolkit repository
(<https://github.com/adamaltmejd/registry-research-toolkit/tree/main/reg_export_gate>):
`export_gate.R`, the schemas and policies in `schemas/`, the MONA steps in `README.md`
and the design in `DESIGN.md`. There is one copy of the check, there; a project holds a
pinned copy of its bytes and never a variant.

**Pinned version: `EXPORT_GATE_VERSION <- "0.7.0"`.** Take `export_gate.R` from the
`reg_meta` tag the project's `reg_meta_version` names (0.7.0 is in `reg_meta`
`v0.97.0` and later):
`https://raw.githubusercontent.com/adamaltmejd/registry-research-toolkit/reg_meta/vX.Y.Z/reg_export_gate/export_gate.R`.
Check the version line in the copy; its SHA-256 goes in `PINS` in `run.R`. In that release the
file is `d42fa37015117a7bd2f724cae4eb6d5acb091d8368461415177c359b130d407a`. The default
`aggregates` schema, version 2, is
`4e6e88b602200f7dbf7b7e9f3bffceebcbef5cbd2fdc7d4495b6ffcba28ffe86` and its policy (internal
name `aggregates-min5`), version 2,
`68ea2bdf238fd0d303ac2535982f63b9112b9960aa616edeae031e648d021204`, in `reg_meta`
`v0.96.0` and later. A newer gate
version is a deliberate update of this pin, not something to pick up silently.

The R file imitates the Rust gate (`crates/reg-export-gate`), which is the reference and
can be ahead of it. A schema or policy that uses a field a gate predates is refused as
`setup` (`schema_invalid`, `policy_invalid`), so on MONA use only pairs the R version
accepts: 0.7.0 accepts everything the shipped schemas and policies use.

## What the project holds

- `export_gate.R`, byte for byte as the toolkit ships it. Never edit, wrap or
  concatenate it into project code: every receipt names its version.
- The schema and its policy, by file name in the toolkit's `reg_export_gate/schemas/`.
  Default: `schemas/aggregates.schema.json` (long-form counts, means, quantiles and
  regression coefficients by groups) with `schemas/aggregates.policy.json`, whose
  internal policy name is `aggregates-min5` (there is no `aggregates-min5.policy.json`);
  both unchanged from the toolkit.
  The toolkit's other pairs (`trial`, `mock-stats`) are for trials and local mock
  statistics, not a project's outputs. If the project needs a different policy, see
  "The disclosure policy" below.
- The pins: `PINS` in `run.R` holds each file's SHA-256, and a run stops on a file that
  differs. The project instructions name the gate version and the schema and policy.

The files live in `src/`, committed, and travel unchanged with every batch.

## The disclosure policy

The gate only checks. The pipeline does the protecting: it suppresses, rounds and
perturbs before writing, and the gate refuses what still breaks the policy. The toolkit
ships cited defaults, and every disclosure parameter is configurable per project. The
default policy (`schemas/aggregates.policy.json`, named `aggregates-min5`) sets:

- a floor of 5, for every published count and every statistic's true support;
- cell-key perturbation of every published count (D 5, V 6.5, js 4), applied by the
  pipeline. Each count names its true persons (`n_true`, check-only), and the gate
  refuses a count further than 5 from them or resting on fewer than 5. It cannot verify
  the noise itself, so it keeps the floor on the published count too;
- at most 4 significant digits for every statistic (coefficients and standard errors
  included);
- a regression small-group check: a term describes 0 or at least 5 true persons, and
  leaves 0 or at least 5 beside it;
- no dominance check: a magnitude statistic over firms is the reviewer's to judge.

Each choice and its source is in `reg_export_gate/DESIGN.md`, "The shipped files".

**The disclosure stage.** The pipeline has one disclosure stage, between the analyses and
the staging writer, in this order:

1. **Suppress.** Set a statistic to `NA` where its true support is below the minimum:
   `n_true` below 5 for `statistics.parquet` and each quantile column's `min_support`
   (50, 20, 10, 20, 50) in `quantiles.parquet`. In `coefficients.parquet`, set
   `estimate` and `std_error` to `NA` where `n_true` is below 5, or where `k_true` or
   `n_true - k_true` is 1 to 4.
2. **Perturb.** Every published count is a person count, `n_persons` in all four files,
   and comes from `ck_perturb()` in [cell_key.R](../../project-setup/scripts/cell_key.R) (through
   `perturbed_counts()`, with the keys `step_keys()` reads once for the step), from the
   persons behind the cell, never from a computed count.
   It returns `n_true` (true, check-only) and the perturbed `n_persons`, already `NA`
   where either is below the floor. Publish no other count, in any file: a model's rows
   or person-years have no column in the default schema, and are never written as a
   `statistics.parquet` value either (the gate cannot tell a count from a mean there,
   so it would pass). An exact count beside a perturbed one undoes its noise. A share is one `counts.parquet` row per outcome
   category, each perturbed, never a ratio.
3. **Round** every `double` statistic to 4 significant digits with
   `round_statistic(x, 4)` (`src/disclosure.R`). It rounds through the gate's own check
   (`sprintf("%.*e")` read back by C's `strtod`), so its values pass on every platform.
   Never `signif()`: on MONA's Windows R it can land one unit in the last place off, which
   the gate refuses as `statistic_not_rounded` (with `detail=one_ulp` in a gate after
   0.7.0).

`n_true` and `k_true` stay true and unperturbed: the gate tests them and never exports
them.

Stage exactly the columns the schema declares for each file, nothing more (the
template's `src/staging.R` does). Every file of the default `aggregates` schema declares
`n_true` beside `n_persons` (`"units": "n_true"`, `"perturbation": 5`), so each keeps
`ck_perturb()`'s `n_true`. A count whose `n_true` is missing is refused as
`disclosure` (`unsupported_count`), one off its truth by more than 5 as
`count_perturbation_exceeded`, and one on fewer than 5 true persons as
`count_units_too_small`. A project schema that adds a count gives it `units` and
`perturbation` the same way: its policy's `count_units_required` refuses one without.

`cell_key.R` is the toolkit's helper, shipped with the `project-setup` skill and copied
unchanged into the project as `src/cell_key.R`, pinned in `run.R` beside the gate's
files. Its record keys are a secret key file, `.regmeta/keys/cell_keys.csv` in the
project folder on the server that holds the data. It is never uploaded, exported or
committed, and the agent never opens it. On MONA the project folder is usually in
`PXXXX_Gem`, which the MONA project's members share: they already read the data. The helper also
writes the file with mode 0600, which a folder's inherited access rights (a default
ACL, Windows permissions) can override. The keys come from a cryptographic generator, the `openssl` R package, which
also checks the p-table's SHA-256: it is the helper's one package requirement on every R
version (install it on MONA from the configured repository; without it the helper
refuses as `cell_key_openssl_missing`). Nobody runs a key script: `step_keys()`
in `src/disclosure.R` creates the key file on the first run (key epoch 1) and adds keys
for persons it lacks, in the same epoch; existing keys never change. A new epoch
(`ck_keys_create(..., new_epoch = TRUE)`) replaces every key, so a table published
under two epochs loses its protection. Make one only on the researcher's explicit
request. Deleting the project folder on MONA deletes the keys and has the same effect. A key
file that goes missing on its own stops the run (`.regmeta/cell_keys.made` records that
one was made): restore it, or the researcher decides to start over.
The run writes the `key_epoch` to `output/run_manifest.json`, never to staging or the
export. A local mock run makes its own key file from the mock person ids.

**A project sets its own policy** as a `<name>.policy.json` (format
`reg-export-gate/policy`, fields in `reg_export_gate/DESIGN.md`, "Policy format"),
paired with a schema it names, and passes it as `policy =` in the `export_gate()` call.
The policy must name the schema it is written for; a mismatch is refused
(`policy_schema_mismatch`). The receipt records the policy's name, version and SHA-256,
so the importing side sees which policy ran. The researcher decides the parameters,
against the data holder's disclosure rules. The agent drafts or edits a policy only when
the researcher asks, and never changes a parameter to make a failing run pass. A policy
or schema outside the toolkit's shipped files is the researcher's to review before real
release.

## The pipeline's last step

The pipeline writes its complete output into a fresh staging folder (delete and recreate
it at the start of every run), then calls the gate as its final step, with nothing after
it writing to the export folder. The call is in `run.R`, so no batch upload can drop it:

```r
source("src/export_gate.R")
export_gate(
  staging = ".regmeta/staging",
  output = "output/export",
  schema = "src/<name>.schema.json",
  policy = "src/<name>.policy.json",
  baseline = ".regmeta/exports/<hash16>/export", # the last approved export, if any
  baseline_receipt = "<its receipt SHA-256>"
)
```

After a pass `run.R` writes the review copies in `output/review/` and the manifest, and
archives the export. Only `output/export/` leaves. A Python pipeline's `run_gate.R`
leaves out the baseline arguments.

- The output files are Parquet, one per schema file; column types as the schema says (R
  `integer` for counts); a suppressed cell is `NA` (null), never `0`, `NaN` or `Inf`.
- On a pass the gate rewrites each checked table (the decoded data only, no metadata)
  into a temporary `.export-gate-*` folder beside `output/export`, adds `receipt.json`
  and renames that folder to `output/export`. Staging is not moved or changed. The export
  holds exactly the schema's files and the receipt; the receipt's hashes are of the
  files the gate wrote, not of the staged bytes.
- `output/export` must be absent, empty or a prior gate export (a receipt and the files
  it lists). The gate deletes a prior export before checking, so a refused run never
  leaves an old export looking current; any other content, even a file Windows Explorer
  adds (`desktop.ini`, `Thumbs.db`), is refused as `setup` (`output_not_gate_export`).
- On a refusal there is no export, staging is as it was, and the call errors with class
  `export_gate_refusal` and a category code: `setup`, `inventory`, `structure`,
  `disclosure` or `backstop`. The pipeline fails with it.
- The report (rule, plus file and column where the schema declares them; never a value)
  is `output/.diagnostics/export_gate_report.json`. A file or column the schema does not
  declare is located by its `position` in the sorted listing or column order, never by
  name. It stays on the data side: never exported, synced or shown to the agent. The
  agent learns a refusal's category code from the user, nothing more.

## The review

The researcher reads only what changed since the last export they sent out, the
*baseline*. The gate checks every table on every run either way: an unchanged table is
checked like any other, and the review never changes a pass or a refusal.

This needs the template's baseline-aware `run.R` (gate 0.7.0 or later: it sets
`APPROVED` and sources `src/review.R`). A project with an older `run.R`, or a Python
pipeline's `run_gate.R`, has no baseline and keeps no `src/approved.txt` (an older
`run.R` stops on it as an unlisted file); its reviewer reads every row. Moving a
project to it is a deliberate re-pin, with `run.R` uploaded again.

- **The archive.** After each pass `run.R` copies `output/export/` and
  `run_manifest.json` into `.regmeta/exports/<hash16>/` (`export/` and the manifest),
  named by the first 16 hex of the SHA-256 of its `receipt.json`. It stays on the
  server, like the rest of `.regmeta/`, and is never uploaded or committed.
- **The approval.** At import ("Importing an export") the agent appends the receipt's
  SHA-256 to `src/approved.txt`, one hash per line, newest last, and commits it. The
  next batch uploads it with the rest of `src/`, and the source id covers it.
- **The comparison.** `run.R` names the last hash and its archive folder to the gate.
  The gate uses the folder only if it is byte for byte that export, and writes
  `output/.diagnostics/export_gate_review.json`: per file, which rows are new, changed
  (and in which columns) or removed, by row number, never a value. Rows are matched on
  the schema's `dimension` columns, and cells compare exactly: a perturbed count is the
  same only for the same persons and key epoch. No `approved.txt`, a hash with no
  archive (the server folder was deleted), or a changed archive: every row is new.
- **The copies.** `run.R` renders the review as CSV in `output/review/`:
  `_changes.csv` (per file, and per value of the `table` column: status and counts of
  new, changed, removed and unchanged rows), `<file>.csv` (the new and changed rows,
  with `review.change`, `review.changed_columns` and the approved value in
  `<column>.approved` beside each changed column; a dot never occurs in a schema
  column name), `<file>.removed.csv` and `unchanged/<file>.csv`.
- **The console.** After the source id, `BASELINE: <hash16>, source id …, run …`
  names the baseline by the source id and time of the run that made it, or says
  `review everything`. `KEY EPOCH CHANGED` follows when the key epoch differs from the
  baseline's: every count has new noise, and two exports under two epochs can be
  differenced. `KEY EPOCH OF THE BASELINE UNKNOWN` means the archived manifest does
  not say: treat it the same way. Both appear also when the review falls back to
  every row new. The manifest records `receipt`, `baseline` and `baseline_verified`.
- **Failures.** A passed export stays whatever happens to the review or the archive.
  A baseline whose review cannot be written gives `BASELINE: ... review everything`
  and copies with every row new; copies that cannot be written at all give
  `REVIEW COPIES NOT WRITTEN`, and an archive that cannot be written gives
  `NOT ARCHIVED`: a later run then reviews everything. Only a manifest that cannot be
  written removes the export, as before.

"Unchanged" means equal to an export already sent out, not approved again: a changed
statistic beside its approved value can reveal the few persons who moved it, which the
reviewer judges. The agent sees nothing of the review.

## A Python pipeline

The gate is R even when the pipeline is not. With a Python/DuckDB stack,
`run.py` writes the staging Parquet files and exits; the gate then runs as its own R
step:

```sh
uv run run.py          # writes .regmeta/staging; non-zero exit on any failure
Rscript run_gate.R     # the gate, only if run.py succeeded
```

`run_gate.R` is a few lines of project code: it `source()`s the pinned `export_gate.R`
and makes the `export_gate()` call above with the paths `run.py` used. It adds no checks
and never edits the gate. Here "the execution file's last step" means the gate is the
last command of the run: `run.py` never writes to `output/export`, and nothing runs after
`Rscript`. A refusal makes `Rscript` exit non-zero; the category code is in its console
line and in the report.

The gate checks each column's Arrow type as Parquet stores it. Write each column with a
type the gate accepts for its schema type:

  | Schema type | Arrow types accepted     | Write from DuckDB as  |
  | ----------- | ------------------------ | --------------------- |
  | `integer`   | `int32`, `int64`         | `INTEGER` or `BIGINT` |
  | `double`    | `double` (float64)       | `DOUBLE`              |
  | `string`    | `string`, `large_string` | `VARCHAR`             |
  | `boolean`   | `bool`                   | `BOOLEAN`             |
  | `date`      | `date32[day]`            | `DATE`                |

Cast every output column explicitly in the final `SELECT` (`n::BIGINT`, `mean::DOUBLE`):
`FLOAT` and `DECIMAL` are refused as `structure` (`column_type`). A dictionary column (an
R factor, a pandas `category`) is read as its value type. A staging file over 8 MiB or
100,000 rows is refused as `structure` (`too_large`). A suppressed cell is SQL `NULL`, never `NaN` or `Infinity`:
a `NaN` in any `double` column is refused as `disclosure` (`nan_value`). The gate writes
`integer` columns as `int64`, `double` as `float64` and `date` as `date32`. It also
refuses a value shaped like a personnummer in any string, integer, date or the
whole-number part of a double (`backstop`, `identifier_pattern`). Under a policy that
sets them, a statistic resting on too small a support is `disclosure`
(`statistic_support_too_small`), and a `double` statistic with more significant digits
than allowed is `disclosure` (`statistic_not_rounded`): round it with `round_statistic()`
before writing. From a gate after 0.7.0, the finding's `detail=one_ulp` says a value
is one unit in the last place from its rounding: most likely rounded in another precision
(`signif()`), or not rounded at all.

## Preflight

The gate needs R 4.2 or newer with `arrow` 9.0.0 or newer and `jsonlite`, plus SHA-256:
base `tools::sha256sum` on R 4.5 or newer, else the `digest` package. Each call installs
whichever is missing or too old into R's default library from the configured repository;
one it cannot install refuses as `setup` (`arrow_missing`, `arrow_too_old`,
`jsonlite_missing`, `sha256_missing`). Step 3 of the gate README says what to do then.
Check that `Rscript` is on the path where `run.py` runs.

## Locally, on mocks

Run the same call last in every local mock run (the Preflight packages, including
SHA-256), so the pipeline's final step is exercised before any handoff. A mock pass is
not disclosure clearance. Do not add a test that the gate refuses a bad file: the gate's
own case corpus covers it.

## Importing an export

Before reading an export, check each file's SHA-256 against `receipt.json` (it hashes
the files the gate wrote), and the receipt's gate version and schema and policy hashes
against the project's pins. A mismatch is a rejected import. The receipt is unsigned: it
shows integrity, not that the gate ran.

In a project with the baseline-aware `run.R` ("The review"), an accepted import
appends the SHA-256 of its `receipt.json`, as received, to `src/approved.txt` (a new
line, newest last), so the next run on the server reviews against it. Only an export
the researcher sent out goes there.

## Other servers

A Linux x86_64 server that can run executables uses the `reg-export-gate` binary, an
asset of each `reg_meta/v*` release named by the gate's own version
(`reg-export-gate-<version>-x86_64-unknown-linux-gnu`; in `reg_meta/v0.87.3`,
`reg-export-gate-0.6.0-x86_64-unknown-linux-gnu`, SHA-256
`d1c4330b58d1bf99244ddf6c2abf1961a021f646dec45602cbec18e20233157f`). Its `export`
step refuses a schema with check-only columns, which the default `aggregates` schema
has, so that schema is delivered through MONA's own export. The pipeline's last step runs
`reg-export-gate check --project NAME --staging DIR`, with the schema, policy and folders
in the server's project config, outside the project. The reviewer, after inspecting the
checked output, runs `reg-export-gate export --project NAME --receipt <SHA-256 of the
reviewed receipt.json>` to deliver it one way to the agent's side. There is no review
UI; the setup is in `crates/reg-export-gate/DESIGN.md` in the toolkit repository. A server that cannot run it runs the same R file as the
last step, the same way, and the human review of the export stays as described in
[operator-review.md](operator-review.md).
