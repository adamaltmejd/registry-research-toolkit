# The export gate

The release stage is the toolkit's export gate, not project code. Its canonical source
is the `reg_export_gate/` folder of the toolkit repository
(<https://github.com/adamaltmejd/registry-research-toolkit/tree/main/reg_export_gate>):
`export_gate.R`, the schemas and policies in `schemas/`, the MONA steps in `README.md`
and the design in `DESIGN.md`. There is one copy of the check, there; a project holds a
pinned copy of its bytes and never a variant. The R file imitates the Rust gate
(`crates/reg-export-gate`, the `reg-export-gate` binary a runner server and
`reg-run local` run), which is the reference and can be ahead of it.

**Pinned version: export gate 0.15.0, cell key 0.8.0.** The files ship with this plugin,
in the `project-setup` skill's `pinned/` folder, and a project copies them from there,
byte for byte: never from the network. The gate's version is the plugin's, independent
of the catalog release a project orders from (`regkit_version` in
`project_data.json`), so a project ordered at an older release keeps that release for
its order and mock data and still runs this gate. A newer gate arrives with a plugin
update and is a deliberate re-pin ("What changed"), never picked up silently.

| File                           | SHA-256                                                            |
| ------------------------------ | ------------------------------------------------------------------ |
| `export_gate.R` (0.15.0)       | `963442bf26e03167678a8f0e680bff58d896c267ab7a5b4c6a2314a12a80e99f` |
| `aggregates.schema.json` (5)   | `2edecdb1f9685a2fbc48477cf070ded17e43bdbf56717761d1b415ce63aafc24` |
| `aggregates-min10.policy.json` (7) | `eb2a371e450129505e29c5983add8a39c005fead4d5685a7a551d8ff90471735` |
| `cell_key.R` (0.8.0)           | `4cd5a473059a28fef8fe07e360f28f19ca580a17342bf10228e27bc99ebfb828` |

A schema or policy that uses a field a gate predates is refused as `setup`
(`schema_invalid`, `policy_invalid`), so on MONA use only pairs the R version accepts:
0.15.0 accepts everything the shipped schema and policy use.

## What the project holds

- The schema and its policy, `aggregates.schema.json` (version 5: long-form counts,
  means, quantiles, model estimates, model tests and estimator settings by groups, and
  the support cells model rows rest on) and
  `aggregates-min10.policy.json` (the policy named `aggregates-min10`; the file is named
  by its policy), both unchanged. It is the only pair the toolkit ships. If the project
  needs a different policy, see "The disclosure policy" below.
- `cell_key.R`, the key-sum helper ("The disclosure stage").
- On MONA, `export_gate.R`, byte for byte. Never edit, wrap or concatenate it into
  project code: every receipt names its version. A runner project holds no copy: the
  server runs its own pinned `reg-export-gate` binary, and `reg-run local` the one on the
  path.
- The pins: on MONA `PINS` in `run.R` holds each file's SHA-256 (line endings
  normalized), and a run stops on a file that differs; on a runner server `[gate]` in
  `runner.toml` names the schema's and the policy's name, version and SHA-256, which the
  runner checks against the server's own files and `reg-run local` against the
  project's. The project instructions name the gate version and the schema and policy.

The files live in `src/`, committed, and travel unchanged with every batch.

## The disclosure policy

The gate applies the disclosure control; the pipeline supplies the evidence. The
pipeline writes each count as its true persons and their cell key, and each statistic
as computed; the gate writes the published counts, suppresses what rests on too few
true persons and rounds. It derives nothing. The toolkit ships cited defaults, and
every disclosure parameter is configurable per project. The default policy
(`aggregates-min10`) sets:

- a floor of 10 true persons under every published figure: a count (a count of rows or
  of other units on its persons too), a statistic's support (persons, and units where a
  row has them), each side of a quantile (`min_support` 100, 40, 20, 40, 100 for p10 to
  p90), each support cell of a model row, and a cluster count (on its clusters and its
  persons);
- on a clustered model, a supplied p-value, and an interval not labelled `normal`,
  suppressed whatever its cluster count;
- on an intercept-only fit (`params_true` 1, a control mean), every model statistic but
  the estimate suppressed (standard error, p-value, interval, first-stage F, Wald
  statistic, R²): beside the group's published SD each would give N back;
- model statistics suppressed where the published estimation rows less the parameters,
  `n_obs` − `params_true`, are below 15 (the floor plus the noise's largest step);
- `r_squared` suppressed (`few_parameters`) on a model row whose published `rank` is
  below 3 (`r_squared_min_rank`, i.e. `rank` ≤ 2) or null;
- the cell key method on every count (D 5, V 6.5, js 4), applied by the gate from the
  true count and the cell key. Every published N is perturbed, model output and cluster
  counts included;
- no unit counted exactly: a project policy may list `exact_units`, units that are not
  persons and whose counts are public (a design's cutoffs), whose `n_units` the gate then
  publishes exact, still floored on the row's persons, so its file keeps the
  `n_persons` those persons are counted in (setup refuses it otherwise). Listing a unit is a policy change
  a human makes and the reviewer sees; never list persons, households, schools, firms or
  any other unit a count could identify;
- 4 significant digits for every statistic, rounded by the gate. `statistic_significant_digits`
  applies to every statistic: raising it for a large estimate also publishes shares,
  small means and single-cell terms at that precision, which pins their N. Raise it
  only when a project's statistics are large magnitudes; a coarser display scale can
  always be applied after import;
- review flag codes the pipeline may set on a row: `small_group`, `nested_sample`,
  `sensitive_outcome`, `few_clusters`, `discrete_outcome`, `dominance`;
- two flags the gate sets for the reviewer, never a suppression: `dominance` on a
  magnitude whose largest unit holds at least 50% of its total or whose two largest hold
  at least 70% (from the dominance shares the pipeline supplies), and `balanced_panel` on
  a count of rows that divides back to its exact persons.

Each choice and its source is in `reg_export_gate/DESIGN.md`, "The disclosure control",
"`aggregates` version 3", "`aggregates` version 4" and "`aggregates` version 5".

**What the gate does with a small cell.** It suppresses the figure (a null) and
everything resting on it, records the suppression in `receipt.json` (file, column,
rule, the small cell for `cell_too_small`, row) and passes. A small cell never
refuses, so a mock run that passes predicts a real run that passes. A refusal
means a pipeline bug, which the mock run shows too: `structure` for an impossible
truth or key (a negative count, a key on a true 0, a cell above its row's persons, a
parameter count below the rank), an impossible design figure (a rank of 0, more
clusters than rows, a p-value on a `normal` row), a support cell that matches no row or
is declared twice, or an unknown review flag; `disclosure` for a NaN or a statistic
without its truth or its cells.
Real data can still refuse where the mock passed: a file over the size caps (`structure`,
`too_large`), a real value of identifier shape (`backstop`), or an impossible real
value the mock data did not have. The researcher investigates those on the server.

**The disclosure stage.** The pipeline has one disclosure stage, between the analyses and
the staging writer. It writes, for each table:

1. **Counts as truths and keys.** Every published count comes from `cell_counts()`
   (`src/disclosure.R`, through `ck_key_sum()` in
   [cell_key.R](../../project-setup/pinned/cell_key.R), with the keys `read_keys()` reads
   once for the step), from the persons behind the cell, never from a computed count.
   Every helper between a step and `cell_counts()` takes `keys`, one passed to
   `lapply(..., keys = keys)` too: the step reads the key file once, and a helper that read it
   itself would read and check it again on every call.
   It returns `n_true` and `n_key`, and with `unit =` (and `unit_id =` or
   `unit_rows = TRUE`) also `unit`, `units_true` and `units_key`: a count of a second unit beside the persons (schools, firms, cutoffs,
   person-years), keyed by that unit's own record keys. The gate writes `n_persons` and
   `n_units` from them. A statistic of a variable defined on a group (a household's or
   family's income, a workplace's or school's size or mean) is shared by every person in
   that group: count the group as the row's unit (`unit = "household"`, `unit_id =` its
   id), so the gate floors the statistic on the households, not only on the persons. The
   same holds when each person carries the group's value as a column of their own
   (family disposable income on every family member's row). When it is unclear whether a
   variable is defined per person or per group, read its definition in the catalog
   before writing the step. A share is one `counts.parquet` row per outcome category, never
   a ratio. Never write a count as a `statistics.parquet` value: the gate cannot tell a
   count from a mean there.
2. **Model rows and their cells.** A regression's terms come from `term_counts()` and a
   model row from `model_counts()` (`src/disclosure.R`): `n_true` and `n_key` over the
   estimation sample's persons, `obs_true` and `obs_key` over its rows (the gate writes
   `n_obs`), `params_true`, every estimated parameter with absorbed levels, and the
   support cells in `support.parquet`, one row per cell, which the pipeline declares
   (the research skill's `references/regression.md`); the toolkit infers no cell from a model.
   The gate floors each cell, suppresses a row's cell statistics when one has 1 to 9
   true persons (`cell_too_small`), and publishes each cell's count. A 0/1 outcome's
   cells are split into ones and zeros by person (`outcome =`). Where they partition a
   cell (one row per person), a share, a control group's too, is derived from their
   noisy counts (`control_1`, `control_0`); where a person has rows on both sides of the
   outcome they do not, and a share comes from a person-level outcome or counts of
   rows. `rank` is the
   rank without absorbed levels. A clustered model passes `clusters =`, each estimation
   row's cluster id, and `cluster_unit =`, the unit whose keys prepare_keys() made for
   those ids (`"person"` when clustering by person), and gets `clusters_true` and
   `clusters_key`, from which the gate writes `clusters`; under multiway clustering pass
   the dimension with fewer clusters. A comparison group's mean of a continuous outcome
   (a control mean) is an intercept-only model's `(Intercept)` row on the comparison
   group, that group its one cell ([regression.md](regression.md)).
3. **Statistics as computed.** Means, quantiles, estimates and standard errors
   unrounded and unsuppressed: the gate does both. Quantiles on an integer scale use
   `type = 1` (no interpolation, e.g. `quantile(x, probs, type = 1)`), since interpolated
   fractional quantiles narrow N. A statistic is null only where it
   does not apply. A non-finite one (0/0, a mean over an empty subset, which the mock
   data may never produce) is such a null: the template's `release_tables()` nulls
   every NaN and infinity, since the gate refuses a NaN (`disclosure`, `nan_value`). A
   mean of a magnitude that is non-negative by definition carries `top_1_share` and
   `top_2_share` (`dominance_shares()`, with the statistic's weights and protected
   unit), check-only, for the gate's `dominance` flag, in `statistics.parquet` and on a
   mean published as a coefficient row (a control mean). A mean of a transformed
   non-negative variable (demeaned, standardized, logged) carries the raw variable's
   shares (`dominance_shares(..., value = "income_demeaned", raw = "income")`). Any
   other statistic, a variable that can be negative included, leaves them null.
4. **The minimal set.** Never publish what a reader can derive from the published
   figures: no degrees of freedom, adjusted R², model F or its p-value, Wald p-value,
   and no p-value or interval on the normal or t reference from `estimate` and
   `std_error` (the research skill's `scripts/derived.R` derives them after import),
   and never root mean squared error, log-likelihoods or information criteria. Supplied
   inference (`p_value`, `ci_lower`, `ci_upper`) is only what cannot be derived: a
   robust bias-corrected interval (`inference` `normal`, interval only), a bootstrap or
   wild-cluster figure (`inference` `resampling`), 95% intervals. On a clustered model
   only a `normal` interval is published: the gate suppresses a supplied p-value, and
   any other interval, wherever `clusters_true` is set, since a resampling figure's
   possible values give the true cluster count back. No standard error on a descriptive
   mean (a control mean), and no set of figures for one sample from which the standard
   error of its mean or its N can be solved: never a group's SD beside a standard error
   of its mean (SE = SD/√N gives N back), never a mean of a nonlinear function of a
   variable (X², log X) beside its mean and SD, use one SD convention only (never sample
   SD beside a population SD or mean squared deviation), and never the R² of a
   dummy-only model beside its group means and SDs. The gate suppresses every model
   statistic but the estimate of an intercept-only fit (`params_true` 1,
   `intercept_only`), and the reviewer checks the rest. Never a t-reference
   figure with degrees of freedom from N: it would carry the exact N. A first-stage F is
   a `coefficients.parquet` row under its endogenous variable, using exactly the
   variance behind the published `std_error`.
5. **Review flags** (optional). Set `review_flag` on a row the reviewer should check
   with extra care, one code from the policy's list (above), the one whose check is
   most at stake: `small_group` for a figure on a group just above the floor (and a
   weighted fit whose weight sits on a few persons, or a saturated block),
   `nested_sample` for one of samples a few persons apart (a bandwidth grid, horizons),
   `sensitive_outcome`, `few_clusters`, `discrete_outcome` for a mean, difference,
   standard error or resampling bound of a discrete outcome on fewer than a few hundred
   persons (`term_counts(..., outcome =)` sets it on a 0/1 term whose smallest cell has
   fewer than 300), and `dominance` for a magnitude over units one of which may
   dominate where the gate has no shares (a variable that can be negative). The gate
   adds its own `dominance` and `balanced_panel` after the pipeline's code. The flags go
   to the human's review, never to the export.

A check-only pair is named `<x>_true` and `<x>_key`: the suffix `_key` marks the sum of
record keys, and `n_key` is the key of `n_true`, never a count. A column that starts with
`n_` and does not end in `_true` or `_key` is one the gate writes (`n_persons`, `n_units`,
`n_obs`). A column a project adds follows the same pair names.

`n_true`, `n_key` and the other check-only columns stay true: the gate reads them and
never exports them. Stage exactly the columns the schema stages for each file (all but
the counts; the template's `src/staging.R` does). A project schema that adds a count
gives it `units` and `cell_key` columns the same way; setup refuses one without
(`units_required`). One that adds a model statistic (`std_error`, `p_value`,
`ci_lower`, `ci_upper`, `first_stage_f`, `r_squared`, `wald_chi2`) makes it a `double`
and gives the file `rank`, naming `params_true` as its `parameters`, beside an `n_obs`
count, as the shipped `coefficients.parquet` does. A `wald_chi2` also names
`fit_params_true` as its own `parameters`, a check-only integer nothing else names, as
the shipped `models.parquet` does. Setup refuses either binding missing or pointed at
another column (`schema_invalid`). Each of these parameter counts, and the truths of
`n_obs` and `clusters`, is a column of its own that no other field names (one column,
one role; setup refuses a shared one).

`cell_key.R` is the toolkit's helper, shipped with the `project-setup` skill and copied
unchanged into the project as `src/cell_key.R`, pinned beside the gate's files. Its
record keys are a secret key file on the server that holds the data: on MONA
`.regkit/keys/cell_keys.csv` in the project folder, on a runner server the runner's
own, at `$REG_KEYS`. It is never uploaded, exported or
committed, and the agent never opens it. On MONA the project folder is usually in
`PXXXX_Gem`, which the MONA project's members share: they already read the data. The
helper also writes the file with mode 0600, which a folder's inherited access rights (a
default ACL, Windows permissions) can override. The keys come from a cryptographic
generator, the `openssl` R package: it is the helper's one package requirement (install
it on MONA from the configured repository; without it the helper refuses as
`cell_key_openssl_missing`). Nobody runs a key script: the pipeline's one key
step, the `cell_keys` target (`prepare_keys()` in `src/disclosure.R`), creates the key
file on the first run (key epoch 1) and adds keys for persons it lacks, in the same
epoch, before any table step; existing keys never change. The file holds keys by unit
and id (columns `key_epoch`, `unit`, `id`, `key`), so a school's key is the same in
every table; the `unit` column is optional, and a file without it holds person keys:
that keeps a re-pinned project's keys (cell key 0.5.0 wrote none), so its published
counts keep their noise. One epoch covers every unit. Table steps only read it
(`read_keys()`), so parallel workers never write it at once. A new epoch replaces
every key, so a table published under two epochs loses its protection: make one only on
the researcher's explicit request, with `REG_NEW_EPOCH=1` for one run (a runner sets
it when a human arms a new epoch) or `ck_keys_create(..., new_epoch = TRUE)`. Each run
writes the epoch it used to `epoch` beside the key file. Deleting the project folder on
MONA deletes the keys and has the same effect. A key file that goes missing on its own
stops the run (`.regkit/cell_keys.made` records that one was made): restore it, or the
researcher decides to start over. On MONA the run writes the `key_epoch` to
`output/run_manifest.json`; a runner records it with the run; never in staging or the
export. A mock run makes its own key file from the mock person ids, never touching
the real one: `run.R` in `.regkit/mock-run/keys/`, `reg-run local` in `.regkit/keys/`
of the local checkout.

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

The pipeline's last target, `staged`, writes its complete output into a fresh staging
folder, `$REG_EXPORT`, on every run (`tar_cue(mode = "always")`: a skipped one would
leave the folder empty). Then the gate runs, with nothing after it writing to the export
folder. On a runner server the runner runs it, outside the job. On MONA the call is in
`run.R`, so no batch upload can drop it:

```r
source("src/export_gate.R")
source <- source_hash(".", c("run.R", "src", if (dir.exists("data")) "data")) # before the pipeline runs
# ... the pipeline ...
export_gate(
  staging = ".regkit/staging",
  output = "output/export",
  schema = "src/<name>.schema.json",
  policy = "src/<name>.policy.json",
  source = source,
  baseline = ".regkit/exports/<hash16>/export", # the last approved export, if any
  baseline_receipt = "<its receipt SHA-256>"
)
```

After a pass `run.R` writes the review copies in `output/review/` and the manifest, and
archives the export. Only `output/export/` leaves. `source` is the tree hash of the
code (`run.R`, `src/` and `data/` when the project has one), which the receipt records: `run.R` takes it before any project code runs, so it
cannot depend on the data, and prints its first 8 hex digits as the source id (`SOURCE ID`, also in the manifest). Each file is hashed without
its carriage returns, so an upload that rewrites line endings keeps it.

- The output files are Parquet, one per schema file; column types as the schema says (R
  `integer` for truths and keys); a statistic that does not apply is `NA` (null), never
  `0`, `NaN` or `Inf`. The gate's suppressions are nulls in the export, listed in the
  receipt.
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
  name. The file stays on the data side, never exported or synced. On MONA the agent
  learns a refusal's category code from the user; on a runner server the run's status
  carries the findings themselves (rule, file, column, position), never the log.

## The review on MONA

On a runner server the review is the runner's page ([runner.md](runner.md)). On MONA
the researcher reads only what changed since the last export they sent out, the
*baseline*. The gate checks every table on every run either way: an unchanged table is
checked like any other, and the review never changes a pass or a refusal.

This needs the template's baseline-aware `run.R` (gate 0.7.0 or later: it sets
`APPROVED` and sources `src/review.R`). A project with an older `run.R` has no baseline
and keeps no `src/approved.txt` (that `run.R` stops on it as an unlisted file); its
reviewer reads every row. Moving a
project to it is a deliberate re-pin, with `run.R` uploaded again.

- **The archive.** After each pass `run.R` copies `output/export/` and
  `run_manifest.json` into `.regkit/exports/<hash16>/` (`export/` and the manifest),
  named by the first 16 hex of the SHA-256 of its `receipt.json`. It stays on the
  server, like the rest of `.regkit/`, and is never uploaded or committed.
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
  new, changed, removed, unchanged and flagged rows; a flag can change while the values
  stay, so a flagged unchanged row is read too; `dropped_columns` names the columns left
  out of the copies of a file because they are null on every row, with no suppression and
  no change: the export keeps them), `<file>.csv` (the new and changed rows,
  with `review.change`, `review.changed_columns` and the approved value in
  `<column>.approved` beside each changed column; a dot never occurs in a schema
  column name), `<file>.removed.csv` and `unchanged/<file>.csv`. Every row also shows
  `review.flags` (the row's review flags, space-separated: the pipeline's code, then the
  gate's `dominance` and `balanced_panel`) and `review.suppressed` (the cells the gate
  suppressed, `column:rule`): a flagged row, above all a new or changed one, gets the
  check its code names.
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
reviewer judges. Watch for figures that pin a group's exact N, especially across
repeated exports and partitions (a Total row beside all group means). The agent sees
nothing of the review.

## Column types

The gate checks each column's Arrow type as Parquet stores it. arrow writes each R type
as a type the gate accepts for its schema type:

  | Schema type | Arrow types accepted     | R type      |
  | ----------- | ------------------------ | ----------- |
  | `integer`   | `int32`, `int64`         | `integer`   |
  | `double`    | `double` (float64)       | `double`    |
  | `string`    | `string`, `large_string` | `character` |
  | `boolean`   | `bool`                   | `logical`   |
  | `date`      | `date32[day]`            | `Date`      |

A `float32` or decimal column is refused as `structure` (`column_type`). A dictionary
column (an R factor) is read as its value type. A staging file, or its rewrite, over the
policy's caps (8 MiB and 100,000 rows in the shipped policy) is refused as `structure`
(`too_large`). A null cell is `NA`, never `NaN` or `Inf`: a `NaN` in any `double` column
is refused as `disclosure` (`nan_value`). The gate writes `integer` columns as `int64`,
`double` as `float64` and `date` as `date32`. It also refuses a published value shaped
like a personnummer in any string, integer, date or the whole-number part of a double
(`backstop`, `identifier_pattern`). The run writes truths and cell keys as `integer` (a
key is below 2^26) and statistics unrounded: the gate suppresses and rounds.

## Preflight

The gate needs R 4.2 or newer with `arrow` 9.0.0 or newer and `jsonlite`, plus SHA-256:
base `tools::sha256sum` on R 4.5 or newer, else the `digest` package. Each call installs
whichever is missing or too old into R's default library from the configured repository;
one it cannot install refuses as `setup` (`arrow_missing`, `arrow_too_old`,
`jsonlite_missing`, `sha256_missing`). Step 3 of the gate README says what to do then.

## Locally, on mocks

Run the same call last in every local mock run (the Preflight packages, including
SHA-256), so the pipeline's final step is exercised before any handoff. A mock pass is
not disclosure clearance. Do not add a test that the gate refuses a bad file: the gate's
own case corpus covers it.

## Importing an export

Before reading an export, check each file's SHA-256 against `receipt.json` (it hashes
the files the gate wrote), and the receipt's gate version and schema and policy hashes
against the project's pins. A mismatch is a rejected import. The receipt is unsigned: it
shows integrity, not that the gate ran. On a runner server `reg-run wait` does the file
check, and checks the receipt against the SHA-256 the human approved, before it
installs the package in `results/<run>/`.

On MONA an accepted import appends the SHA-256 of its `receipt.json`, as received, to
`src/approved.txt` (a new line, newest last), so the next run on the server reviews
against it ("The review on MONA"). Only an export the researcher sent out goes there.
The receipt's `source` names the code: on MONA a `tree` hash, which
`reg-export-gate source-hash <checkout> run.R src data` (leave `data` out when the project has no `data/` folder) on the batch's commit reproduces; on
a runner server the `commit` it ran.

A null the receipt lists, per file under `files[].suppressed` (column, rule, cell, rows),
is the gate's: report it as suppressed by the gate, and the pipeline's own nulls as not
applicable. For `cell_too_small`, `cell` names the support cell that was small (the
first in `support.parquet` order); widen that comparison or pool it, never drop the
cell from the declaration.
Never rebuild a suppressed cell from margins. The figures the export does not publish
are derived after import by [scripts/derived.R](../scripts/derived.R):
`derived_inference("results/<folder>", absorbing = c("<model>", ...))` gives, for
`coefficients.parquet`, the degrees of freedom, the normal- and t-reference p-value and
95% interval, and the few-cluster t reference on a published `clusters` (G − 1 degrees
of freedom); for `models.parquet`, the degrees of freedom, adjusted R², the model F and
its p-value, and the Wald p-value. The degrees of freedom are `n_obs` less `rank`, and
only for a model that absorbs nothing: name every model with absorbed fixed effects in
`absorbing`, since the published `rank` leaves their levels out, and it gets no degrees
of freedom or figures resting on them. A joint test whose reference is F(q, G − 1)
publishes `wald_chi2`, `restrictions` and `clusters` on its test row; `wald_f` (the Wald
statistic over its restrictions) and `wald_f_p_value` rebuild it after release. Each
rests on the published, perturbed `n_obs` (and `clusters`) and is labelled so
(`basis`): report it as derived from the perturbed N (and G).

## Runner servers

A private research server with the toolkit's runner (`reg-run`) runs the gate itself
after each job, as the `reg-export-gate` binary (an asset of each `v*` release,
named by the gate's own version, which the server's config pins), with the server's own
copies of the schema and policy, which must match `[gate]` in `runner.toml`. It seals
the export by its receipt and shows the human the rendered review before anything is
released; the project never calls the gate there ([runner.md](runner.md)).

## Schema migrations

A gate reads one version of the `aggregates` schema, the one in this plugin's `pinned/`
folder: a gate that adds a version drops the old one, and release notes and the plugin
update say so. A project pinned to the dropped version is refused at setup (`schema_invalid`
or `policy_schema_mismatch`, by what differs), and the gate (Rust and R) and `reg-run local`
print a line beside the refusal naming the version the gate reads and the one the project
pins. Move the project with the entry below for each version it skipped, oldest first,
together with its "What changed" entry (the files to replace, the review that follows).
Outputs a gate wrote under the old version stay valid as record; the new gate does not
verify their receipts.

### `aggregates` version 4 → 5 (plugin 0.30.8, gate 0.13.0)

Checked column by column against the version 4 and version 5 schemas.

- **Control means are rows of their own.** `control_mean` and `control_n_true` are removed
  from `coefficients.parquet`. A comparison group's mean is an intercept-only model's
  `(Intercept)` row with that group as its one cell; a weighted share of a 0/1 outcome is
  the same, with the ones and zeros as cells. An unweighted share stays two counts
  (ones, zeros). Its standard error is suppressed.
- **Mean shares.** `coefficients.parquet` gains `top_1_share` and `top_2_share`
  (check-only doubles, null for an estimate that is not a mean), as `statistics.parquet`
  has them.
- **Cluster counts are keyed counts.** `clusters` changes from a staged statistic to a
  count the gate writes, in `coefficients.parquet` and `models.parquet`. Stage
  `clusters_true` (the model's number of clusters) and `clusters_key` (their cell key)
  beside it, both check-only integers. The gate floors `clusters` on the clusters and the
  persons and publishes it only where the published count is at least 2D below the
  published `n_persons`. In the code: `clusters =` and `cluster_unit =` to
  `term_counts()` or `model_counts()`.
- **`fit_params_true`** is a new check-only integer column in `models.parquet`: the
  fewest parameters of any fit the row rests on. A model row's is its own `params_true`;
  a test's is the smallest `params_true` of the models it spans.
- **`group_4` and `group_5`** are new string keys beside `group_3` in every file that has
  `group_1` to `group_3` (null where a table has fewer).
- **Nothing else** is added, removed or retyped in the schema. **Policy version 6** adds
  `exact_units`; the stock policy lists none. The receipt's
  suppressions gain `cell`.

## What changed

Each version of the gate or the template that a project re-pins to, newest first: which
files to replace unchanged, what changes in the project's own code, and what the first
review after it shows. Copy replaced files from the `project-setup` skill's `pinned/`
and `template/`, never by hand.

### Plugin 0.39.0: cell key 0.8.0

- **Replace unchanged:** `cell_key.R` (0.8.0), and on MONA `run.R` for its `PINS` (upload
  it again with all of `src/`, carrying the project's `DATA_DIR` and `PACKAGES` into it
  first). The gate, schema and policy are unchanged, so `[gate]` in `runner.toml` stays.
  Add `.regkit/staging-describe/` and `.regkit/tmp-describe/` to `.gitignore`.
- **What changed:** `ck_key_sum()` is exact at any row count. Before, a cell of more than
  2^27 rows (about 134 million) could get a wrong key, and so another key's noise. The
  record keys, the key file and its epoch are unchanged, and so is every count below that
  size. New: `ck_key_sum_db()` counts in DuckDB and fetches one row per cell
  (`ck_key_table_db()` gives it the record keys). `describe_data.R` counts with it, so a
  script generated from now on stops on an older `cell_key.R`.
- **First review after it:** only a count of rows in a cell above that size can differ.

### Plugin 0.32.11: export gate 0.15.0, policy version 7

- **Replace unchanged:** `export_gate.R` (MONA), `aggregates-min10.policy.json`
  (version 7), and on MONA `run.R` for its `PINS` (upload it again, carrying the
  project's `DATA_DIR` and `PACKAGES` into it first). On a runner server the human runs
  `reg-run gate pin` for gate 0.15.0, and `[gate]` in `runner.toml` moves to policy
  version 7 and its new hash. The schema (version 5) and `cell_key.R` (0.7.0) are
  unchanged.
- **What changed:** on a model row, `r_squared` is suppressed (`few_parameters`) when
  the published `rank` is below the required `r_squared_min_rank` (3 in the shipped
  policy, i.e. `rank` ≤ 2) or null, because on a 2-parameter OLS fit R² beside the
  slope and its standard error solves for exact N. The rule reads only the published
  `rank` (which excludes absorbed fixed-effect levels), so a fit with absorbed fixed
  effects and one or two non-absorbed slopes also loses `r_squared`. Policy
  `aggregates-min10` moves to version 7 to set `r_squared_min_rank: 3`; gate 0.15.0
  requires the field and refuses omission or duplication as `policy_invalid`, and
  gate 0.14.0 refuses policy version 7 as `policy_invalid`.
- **The project's code:** nothing changes unless the project uses a custom policy file,
  which must add `r_squared_min_rank`.
- **The first review:** model rows with published `rank` ≤ 2 or null `rank` now have
  null `r_squared` (recorded as `few_parameters` in `receipt.json`); everything else
  is unchanged.

### Plugin 0.32.6: export gate 0.14.0

- **Replace unchanged:** `export_gate.R` (MONA) and `run.R` for its `PINS` (upload it
  again, carrying the project's `DATA_DIR` and `PACKAGES` into it first). The schema
  (version 5), policy (version 6) and `cell_key.R` (0.7.0) are unchanged, so `[gate]` in
  `runner.toml` stays as it is.
- **What changed:** the Rust gate (`reg-export-gate`) adds `stock --out DIR` to emit the
  compiled-in stock schema and policy so `reg-run gate pin` installs them beside the
  binary; `export_gate.R` moves its `EXPORT_GATE_VERSION` to 0.14.0 with no change to
  the check itself.
- **The project's code:** nothing changes.
- **The first review:** nothing new from this change: receipts differ only in the gate
  version they name, and the same staging gives the same export.

### Plugin 0.32: staging is `$REG_EXPORT`; `$REG_OUTPUT` is the output folder

- **Replace unchanged:** `run.R` and `src/staging.R` (upload `run.R` again on MONA,
  carrying the project's `DATA_DIR` and `PACKAGES` into it first). The gate, schema,
  policy and `cell_key.R` are unchanged, so the `PINS` hashes are the same. Add
  `.regkit/output/` to the project's own `.gitignore`; do not replace the file.
- **The project's code:** the staging folder's variable is now `REG_EXPORT`; rename
  `REG_OUTPUT` to `REG_EXPORT` wherever the project stages files. `REG_OUTPUT` now names
  the project's output folder, kept across runs. A run gets it only when the commit's
  `runner.toml` declares `output = true` (and, on a server, the server gives the project
  one), because the old staging code empties the folder it is given before writing: a
  branch still on the old name would empty the project's output. Rename staging on
  every branch that may still run before any branch declares `output = true`.
- **New:** a job may declare `export = false` (it builds row-level files into
  `$REG_OUTPUT` and exports nothing); such a run ends `finished`. See `runner.md`.

### Plugin 0.30.8: `aggregates` version 5 (gate 0.13.0, policy version 6)

- **Replace unchanged:** `export_gate.R` (MONA), `aggregates.schema.json` (version 5),
  `aggregates-min10.policy.json` (version 6) and `src/disclosure.R`, and on MONA `run.R`
  for its `PINS` (upload it again, carrying the project's `DATA_DIR` and `PACKAGES` into
  it first). On a runner server the human runs `reg-run gate pin` for gate 0.13.0, and
  `[gate]` in `runner.toml` moves to the new hashes and versions. The gate no longer
  reads version 4. Before replacing `src/disclosure.R`, move the project's own functions
  out of it.
- **The project's code:** `group_4` and `group_5` are keys: a table that joined extra
  keys into `group_3` may split them out. `control_mean` is gone: a comparison group's
  mean of a continuous outcome is an intercept-only model's `(Intercept)` row with that
  group as its one cell (`references/regression.md`). A clustered model no longer adds
  `clusters` itself: pass `clusters =` and `cluster_unit =` to `term_counts()` or
  `model_counts()` (and the cluster unit's ids to `prepare_keys()` unless it is the
  person). A mean of a transformed non-negative variable passes the raw one to
  `dominance_shares(..., raw =)`; a control mean row carries its shares too, and no
  standard error. `model_counts()` takes `fits`, the fits a model or test row rests on.
- **The first review against a version 4 baseline** shows every row as new: a version 4
  receipt does not verify under gate 0.13.0. `clusters` is now perturbed and may be
  suppressed where version 4 published it, a clustered model's p-value and non-normal
  interval are always suppressed, an intercept-only fit (or a test spanning one) keeps
  only its estimate, and a `cell_too_small` suppression names its cell where the name
  is unambiguous.

### Plugin 0.28: the server's gate is pinned by `reg-run gate pin`

- **Replace unchanged:** nothing. The project's files, `[gate]` in `runner.toml`
  included, stay as they are.
- **On a runner server on reg-run 0.107 or older:** the human deletes the `[gate]` table
  from the server config once, then runs `reg-run update <server>`, which pins the gate.
  The new runner refuses a server config that still has `[gate]` (`references/runner.md`).

### Plugin 0.23: the plugin is `regkit`, the state folder `.regkit/`

- **Replace unchanged:** `run.R` (upload it again on MONA, carrying the project's
  `DATA_DIR` and `PACKAGES` into it first). The gate, schema, policy and `cell_key.R` are
  unchanged, so the `PINS` hashes are the same.
- **Edit in place:** `.regmeta/` to `.regkit/` in `.gitignore` and `.gitattributes`
  (runner projects), and `regmeta`/`.regmeta/` to `regkit`/`.regkit/` in `AGENTS.md`.
- **On MONA, first:** rename the project's `.regmeta\` to `.regkit\` before the new
  `run.R` runs. Otherwise it finds no cell-key file, makes a new one and starts a new
  epoch.
- **Locally:** rename `.regmeta/` to `.regkit/`, and `~/.config/regmeta/credentials` to
  `~/.config/regkit/credentials`. Nothing reads the old names.

### Plugin 0.20: the job variables are `REG_*`

- **Replace unchanged:** `run.R` and `src/disclosure.R`, `src/inputs.R`, `src/make.R`,
  `src/staging.R` (upload `run.R` again on MONA, carrying the project's `DATA_DIR` and
  `PACKAGES` into it first). The gate, schema, policy and `cell_key.R` are unchanged, so
  the `PINS` hashes are the same.
- **The project's code:** the job variables changed prefix, `RRT` to `REG` (`REG_DATA`,
  the staging folder's, which is `REG_EXPORT` since 0.32, `REG_CACHE`, `REG_KEYS`, `REG_MODE`, `REG_NEW_EPOCH`, `REG_CPUS`). Rename them in the
  project's own code too; the old names are no longer set and nothing falls
  back to them.

### Plugin 0.19: template and cell key fixes (cell key 0.7.0)

- **Replace unchanged:** `cell_key.R` (0.7.0) and `src/disclosure.R`, and on MONA
  `src/review.R` and `run.R` (upload it again; carry the project's `DATA_DIR` and
  `PACKAGES` into the new `run.R` first, since it replaces them). The gate, schema and
  policy are unchanged. Before replacing `src/disclosure.R`, move the project's own
  functions out of it into a file of their own (and into `SRC_FILES`).
- **The key file:** cell key 0.7.0 reads and writes it as UTF-8. A key file whose ids are
  all ASCII is kept as it is. A project whose ids contain non-ASCII characters starts a
  new key epoch when it re-pins (`REG_NEW_EPOCH=1`, armed by a human: every count then has
  new noise), because older versions wrote the file in the machine's encoding and
  reading it as UTF-8 could give a published unit another unit's key. Some older
  encodings form valid UTF-8 (Windows-1252 `Å` + no-break space is `C5 A0`), which the
  new version cannot tell from the right ids: arm the new epoch even when the file reads.
  A file that is not valid UTF-8 is refused (`cell_key_key_file_not_utf8`). An id that cannot be converted to UTF-8
  without loss is refused (`cell_key_bad_id`). A missing `openssl` is reported as
  `cell_key_openssl_missing`, and a failed write names its step and R's message.
- **One source id.** `run.R` takes one tree hash over `run.R`, `src/` and `data/` before
  the run, prints its first 8 hex digits once as the source id (`SOURCE ID`), and records
  the hash in the receipt and manifest. The id of a run differs from the one before this
  version, so a reviewer matches the new id to the commit.
- **The project's code:** a `fixest` fit's `params` come from `fixest_params(fit)`, not
  `fit$nparams` (the research skill's `references/regression.md`). `release_tables()`
  accepts a data.table part.
- **The first review:** the review copies leave out columns that are null on every row,
  with no suppression and no change, and `_changes.csv` lists them in `dropped_columns`;
  an empty value is written blank, never `NA`.

### Plugin 0.18: the file caps in the policy (gate 0.11.0, policy version 5)

- **Replace unchanged:** `export_gate.R` (MONA) and `aggregates-min10.policy.json`
  (version 5), and on MONA `run.R` for its `PINS`. On a runner server, `[gate]` in
  `runner.toml` moves to the policy's new hash and version 5, a human copies the new
  policy to the server's gate folder (the server config's `policy` path), and the server
  needs gate 0.11.0. The schema is unchanged (version 4).
- **The caps are the policy's.** A data file, as staged and as the gate writes it
  (uncompressed), is at most `max_file_bytes` and `max_rows`: 8 MiB and 100,000 rows in
  the shipped policy, as before. A project whose real files need more raises either in
  its own copy of the policy, up to the gate's ceiling of 64 MiB and 1,000,000 rows (a
  higher value is `policy_invalid`). That is a policy change, so a human makes it and the
  reviewer sees it: the policy's hash in the receipt and `[gate]` change with it. Raise
  only what the real files need; the reviewer reads what is published. On a runner
  server, near the ceiling a wide or sparse file (many nullable columns) can still be
  `too_large`: the gate refuses a file or a review it could not read back for review.
- **The report** (`.diagnostics/export_gate_report.json`) adds `caps`, the caps in
  effect, and `files`: per schema file its staged bytes, its rows and the bytes the gate
  wrote. Sizes and counts only.
- **The project's code:** nothing changes.
- **The first review:** nothing new from this change: the same staging gives the same
  export. The baseline shows `same_policy: false`, since the policy's bytes changed.

### Plugin 0.16: `aggregates` version 4 (gate 0.10.0, cell key 0.6.0)

- **Replace unchanged:** `export_gate.R` (MONA), `aggregates.schema.json` (version 4),
  `aggregates-min10.policy.json` (version 4), `cell_key.R` (0.6.0), `src/disclosure.R`,
  and on MONA `src/review.R` and `run.R` (upload it again). On a runner
  server, `[gate]` in `runner.toml` moves to the new hashes and version 4, and a human
  copies the new schema and policy to the server's gate folder (the server config's
  `schema` and `policy` paths). The gate no longer reads version 3, and the server needs
  gate 0.10.0.
- **Before replacing `src/disclosure.R`,** move the project's own functions out of it
  into a file of their own (and into `SRC_FILES`); the replacement overwrites them.
- **The key file is kept.** Cell key 0.6.0 keys by unit and id, and reads a key file
  without a `unit` column as person keys: the same keys give the same published counts.
  Never delete it for the re-pin.
- **The project's code:** each `term_counts()` call takes cells instead of groups:
  `groups = list(treat = est$treat == 1)` becomes `cells = list(treat = list(above =
  est$treat == 1, below = est$treat == 0))`, every cell the estimate rests on (the
  research skill's `references/regression.md`), plus `params` (every parameter with absorbed
  levels) and `at` (the row's keys, set on the terms and their cells). It returns a
  result holding `coefficients.parquet` and `support.parquet`. Drop `k_true`, `k_key`,
  the `control_with*` and `control_without*` columns and `n_group`: a group's count is
  its cell's in `support.parquet`, and a binary control share is the `below_1` and
  `below_0` cells (`outcome =`) where those partition the side (one row per person). A model row with `r_squared` or `wald_chi2` declares
  its cells too (`model_counts()`). `first_stage_f` moves to its own
  `coefficients.parquet` row under the endogenous variable. `rank` leaves out absorbed
  levels; `clusters` under multiway clustering is the smaller count. A mean of a
  magnitude that is non-negative by definition may add `dominance_shares()`. A count of
  another unit takes `unit_id =`, or `unit_rows = TRUE` for person-years. The interim
  `discrete_outcome` flag for ones or zeros under 10 is gone: the cells suppress those.
- **The first review against a version 3 baseline** shows every row as new: a version 3
  receipt does not verify under gate 0.10.0. Counts and statistics are the same figures
  under the same keys; the reviewer compares them with the version 3 export by eye, and
  reads the model rows and their cells in full.

### Plugin 0.15: the runner, keys made once (gate 0.9.0, cell key 0.5.0)

- **Replace unchanged:** `src/disclosure.R`, `src/staging.R`, and on MONA `run.R`
  (upload it again). Rename `src/aggregates.policy.json` to
  `src/aggregates-min10.policy.json` (same bytes; on MONA its `PINS` entry and `POLICY`
  follow in the new `run.R`). `export_gate.R`, the schema, the policy and `cell_key.R`
  (0.5.0) are unchanged; they now come from the plugin, not a catalog release's tag.
- **The project's code:** the variables are `REG_*` (`REG_DATA`, `REG_KEYS`,
  `REG_MODE`, `REG_NEW_EPOCH`; `REGMETA_MOCK` is gone): rename any the project's own
  code reads. A run is mock unless it is told it is real; delete the
  `Sys.setenv(REGMETA_MOCK = "1")` line from `.Rprofile`. In `src/inputs.R`,
  `check_inputs()` takes the template's (mock unless `REG_MODE` is `real`; a manifest
  per mock folder). In `src/pipeline.R`: add `staging.R` to `SRC_FILES`; replace the
  `cell_keys` target's `key_state()` with `prepare_keys()` on the ids of every input
  whose persons a table counts, each an `<input>_ids` target
  (`unique(<input>$person_id)`); add the `staged` target last
  (`write_staging(release, file.path("src", "aggregates.schema.json"))`,
  `cue = always`). In each disclosure step, `step_keys(persons)` becomes
  `read_keys(cell_keys)`. A project that computed regression terms' truths with one
  `ck_key_sum()` per group may use `term_counts()` instead, with the groups it declared; one that nulled non-finite
  statistics itself may drop that, since `release_tables()` does it.
- **On MONA,** `run.R` now keeps a mock run's keys, staging, archive and output apart
  (`.regkit/mock-run/`, `output/mock/`) and stops when both input folders exist or
  neither does: add `.regkit/mock-run/` to `.gitignore` (the template's has it), and
  delete `.regkit/mock-data/` from the MONA folder if it was copied there.
- **The first review:** nothing new from this change: the same keys give the same
  published counts. A statistic that was NaN (and refused the run) is now a null.

### Gate 0.9.0: `aggregates` version 3 (plugin 0.14)

- **Replace unchanged:** `export_gate.R`, `aggregates.schema.json` (version 3), the
  policy (`aggregates-min10`, version 3), `cell_key.R` (0.5.0), `src/disclosure.R`,
  `src/staging.R`, `src/review.R` and `run.R`. The gate no longer reads version 2.
- **The project's code:** `perturbed_counts()` becomes `cell_counts()`: counts are
  written as their truths and keys (`n_true`, `n_key`, renamed per column), and the
  project no longer perturbs, suppresses or rounds (`round_statistic()` is gone): the
  gate does all three, with a floor of 10 (was 5). Coefficient rows carry `k_true` and
  `k_key` on every term and the minimal set: no degrees of freedom, adjusted R², model
  F or normal/t p-values and intervals, which `scripts/derived.R` derives after import.
  Supplied inference is labelled `normal` or `resampling` (`inference`, a key column).
  A row may carry a `review_flag`.
- **The first review against a version 2 baseline:** every coefficient row is `new`
  (its keys changed) and the version 2 rows `removed`. Counts and statistics compare
  row by row: a cell the new floor of 10 suppresses, or whose rounding moved to the
  gate, shows as `changed`; the reviewer reads those, not the whole export.
