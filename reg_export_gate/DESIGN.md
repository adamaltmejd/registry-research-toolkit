# Design: the export gate (`reg_export_gate`)

The export gate is the toolkit's disclosure control and transfer. It is the only path by
which results computed on microdata reach an agent. It fills the checker slot of the
plugin's project template, which treats the disclosure checker as an external
executable it consumes. The domain invariant holds throughout: PII never leaves the data
side, only aggregate statistics do, and disclosure control is a load-bearing guard.

The pipeline supplies true figures and cell keys; the gate checks them and writes what is
published: every count from its truth and key with the cell key method, every figure on
too few true persons suppressed, every statistic rounded. It derives nothing ("The
disclosure control"). The MONA check (`export_gate.R`), the schema and policy and the
case corpus are built, and so is the Rust binary,
[`crates/reg-export-gate`](../crates/reg-export-gate/DESIGN.md) (#1803), the reference
the R check imitates. Both are at gate 0.9.0. Trial steps for MONA are in
[README.md](README.md).

## Components

- **`reg-export-gate`.** One Rust binary, in a crate of the same name in `crates/`,
  released as an asset of each `reg_meta/v*` release. It runs the whole check and
  writes the export (`check`), and renders a sealed export's review with its values for
  a human (`review`). On a private research server the runner, `reg-run`, calls it
  ("Private-server runner"); an agent never reimplements it. The name says what it
  does: the check is disclosure control on aggregates, not only PII detection, so "pii"
  is avoided.
- **Schema and policy.** Fixed, versioned JSON files supplied by the toolkit, a policy
  file beside each schema, in `schemas/`. Choosing or adding a schema is a deliberate
  user configuration step. An agent never writes or edits a schema or a policy.
- **MONA check file.** `export_gate.R`: one fixed, version-pinned R file of check
  functions that runs in MONA's R environment (see "MONA mode").

## Trust boundaries

Three parties, which may share one host; on a shared host the same separation holds
between the agent's environment and the gate:

- **Agent.** Code, mock data and approved aggregates only. It never sees unreviewed
  output, check reports (beyond the refusal category code), reviews or logs.
- **Data side.** Microdata, the pipeline and the gate. The pipeline sits with the
  microdata; what crosses to the human, and after approval to the agent, is only what
  the gate wrote.
- **Human.** Reviews the gate's export on the data side and approves its release.

On MONA the human reviews the export folder and sends it out through MONA's own export.
On a private server the runner seals the export by its receipt hash, shows the human the
rendered review, and releases only an approved package, whose every file it verifies
against the receipt ("Private-server runner"). The receipt records the SHA-256 of each
file the gate writes, so a changed byte voids the approval and needs a new check.

The prior art is the education-returns `server.sh` (adamaltmejd/education-returns#18).
It stops three times: before code reaches the data server, before checked output is
transferred, and before results are published to git. It stages output with SHA-256
checksums. The gate takes over the second stop. Carrying code into the data side (the
first stop) is the runner's (`crates/reg-run/DESIGN.md`).

## Schemas

A schema is a JSON file that declares exactly the files an export may hold. Per file:
its name, its columns, each column's type and its role. JSON is readable from Rust and,
on MONA, from R through jsonlite, which the extract runner already uses.

Thresholds are not in the schema. A separate policy file beside the schema holds the
disclosure parameters: the floor, the significant digits, the cell key method's
p-table, the review flag codes. The schema says what each column is (a count of
persons, a statistic resting on a true count); the policy says how strict the rules on
those roles are. The schema stays fixed while an institution's parameters change. Every
disclosure parameter is the project's to set: the toolkit ships motivated defaults, each
citing published best practice (the ESSnet and SDAP handbooks, SCB, ONS), never an ad
hoc choice, and a project may replace any of them with its own reviewed schema and
policy (maintainer, 2026-11-17). The method is fixed: every count is the gate's, from its
truth and cell key (maintainer, 2026-12-09; "The disclosure control"). The schema in
force is identified by name, version and content hash, and every check records them.

The code under check must not also define what the check accepts. In education-returns
each script brought its own schema (`schemas/<script>.R`) and its checks were project R
(`src/export.R`, `EXPORT_COLUMNS`). An agent writing the analysis could widen the gate
in the same commit. So schemas and policy are toolkit files, never project code.

The choice of schema is configuration, kept in two places by mode:

- **MONA.** It lives with the project, since MONA mode has no separate app.
- **Server.** The runner's server configuration, outside any repo an agent can write;
  the project's `runner.toml` pins the files by name, version and SHA-256 ("Private-server
  runner").

Wherever the choice lives, the schema and policy files are toolkit files: on MONA the
project setup copies them in with the R file, and on the server they live in the runner's
configuration. A policy change loosens or tightens disclosure, so it is a human,
reviewed step.

### Schema format (`format_version` 1)

Every object is closed: an unknown key is a setup refusal.

```json
{
  "format": "reg-export-gate/schema",
  "format_version": 1,
  "name": "minimal",
  "version": 1,
  "description": "optional",
  "files": [
    {
      "name": "summary_by_year.parquet",
      "description": "optional",
      "columns": [
        { "name": "year", "type": "integer", "role": "dimension" },
        { "name": "n_true", "type": "integer", "role": "check_only" },
        { "name": "n_key", "type": "integer", "role": "check_only" },
        { "name": "n_persons", "type": "integer", "role": "person_count",
          "units": "n_true", "cell_key": "n_key" },
        { "name": "mean_value", "type": "double", "role": "statistic", "support": "n_true" }
      ]
    }
  ]
}
```

- `name` is a lowercase slug; `version` a positive integer. A file name is a lowercase
  slug ending in `.parquet`, so `receipt.json` can never be a data file; a schema that
  declares it anyway is refused by name (`schema_reserved_name`). Column names are
  lowercase snake case.
- `type` is one of `integer`, `double`, `string`, `boolean`, `date`. Each accepts these
  Arrow types in the Parquet file: `integer` → `int32` or `int64` (width is not a
  disclosure concern, and R writes `int32`), `double` → `double`, `string` → `string`
  (and `large_string` in R), `boolean` → `bool`, `date` → `date32[day]`.
- `role` is one of `dimension`, `count`, `person_count`, `statistic`, `check_only` and
  `review_flag`:
  - `dimension`: a key (year, region, group). `values`, on a `string` dimension, closes
    it to the listed values; any other value is `design_invalid`.
  - `count` and `person_count`: an `integer` count the gate writes. It is absent from
    staging. `units` names the check-only column holding its truth (the true distinct
    persons, or the true count of whatever it counts), `cell_key` the check-only column
    holding its cell key; every count names both (`units_required`, setup, otherwise).
    The two roles are separate so a later policy can treat them differently; the policy
    applies one method and one floor to both.
  - `statistic`: names in `support` the count or check-only column in its own file that
    it rests on; its truth is that column, or the count's `units`. `min_support` raises
    the floor for this column and must exceed the policy's `min_cell_count`
    (`policy_schema_mismatch`), so a schema can never appear to lower it. `group` names
    a check-only column: the true units the statistic's value describes within its
    support's truth (below).
  - `check_only`: a true figure or a cell key, `integer`, present in staging, read by
    the rules, never exported, not scanned by the backstop. Some column must name it,
    as a truth (`support`, `units`, `group`) or as a key (`cell_key`), never both.
  - `review_flag`: a `string` column, at most one per file, holding null or one code of
    the policy's `review_flags` ("Review flags"). Never exported.

Staging holds the schema's columns less the gate-written counts, in the schema's order;
the export holds the published columns (all but the check-only and review-flag ones),
gate-written ones included, in that order.

A statistic's `group`, for a regression term: for a dummy (a factor level, an
interaction of dummies), the persons with value 1; for the intercept, the persons at the
reference level of every categorical regressor (the whole sample if there is none); for
a continuous term, the whole sample; for a comparison of two groups, the first (treated)
side. The intercept is the reference group's mean, and a dummy's coefficient is the
difference of its group's mean from it, so each group, and what is left beside it, must
be large enough to be a cell (maintainer, 2026-11-17; the SDC Outputs handbook [O],
"Regressions", p. 67, lists a regression on a single unit, sequential regressions whose
samples differ by a few observations, and a model of only categorical variables as the
disclosive cases). The gate cannot tell a dummy from a continuous term; a group set to
the whole sample passes, and the reviewer checks what it means. A cell made by combining
terms (a level of A outside an A × B interaction) is no term's group and is not checked
either.

A gate that predates a field refuses a schema naming it (`schema_invalid`), so an older
gate fails closed; the format version stays 1 across additions.

### Policy format (`format_version` 1)

```json
{
  "format": "reg-export-gate/policy",
  "format_version": 1,
  "name": "aggregates-min10",
  "version": 3,
  "description": "optional",
  "schema": { "name": "aggregates", "version": 3 },
  "min_cell_count": 10,
  "statistic_significant_digits": 4,
  "cell_key": {
    "key_bits": 26, "d": 5, "v": 6.5, "js": 4,
    "ptable": [[0, 0, 0.0, 1.0], [10, -5, 0.0, 0.03702695], "…"]
  },
  "review_flags": ["small_group", "nested_sample", "sensitive_outcome", "few_clusters",
    "discrete_outcome", "dominance"]
}
```

The policy names the schema name and version it was written for; any other pairing is
`policy_schema_mismatch`. Every integer field, here and in the schema (`version`,
`min_support`), is a JSON integer literal from the 32-bit signed range: `10.0`, `1e1` or
a value past 2^31 − 1 is invalid in both gates, which read the same values (R through
jsonlite, which gives those as doubles).

- `min_cell_count`, a positive integer: the floor on every truth a published figure
  rests on ("One floor of 10").
- `statistic_significant_digits`, optional, an integer from 1 to 17: every non-null
  `double` statistic is published as the double nearest its own decimal rendering with
  that many significant digits (C's `%.*e`, read back by a correctly rounded parser). An
  unrounded double carries 64 bits the other rules leave free. R's own parser
  (`as.numeric`) is not correctly rounded at extreme exponents, so the R gate reads the
  rendering back through jsonlite (C `strtod`); the corpus pins two such values.
  Without the field nothing is rounded.
- `cell_key`, required: the key's size as a power of two (`key_bits`, 1 to 53, so a key
  over 2^`key_bits` is an exact double), the largest noise `d`, the variance bound `v`
  (recorded, not used), `js` (no count publishes 1 to `js`), and the p-table, one row per
  true count, noise and cell-key interval `[lower, upper)`. The gate validates the rows:
  every true count from 0 to the last has rows whose intervals tile [0, 1) exactly; no
  noise exceeds `d`; a true 0 publishes 0; no row publishes a negative count or one in 1
  to `js`; and since a truth past the last row draws that row's noise, every such truth
  that is published (at or above the floor) lands above `js`: the larger of the last
  truth plus one and `min_cell_count`, plus the last row's smallest noise, exceeds `js`.
  Otherwise `policy_invalid`. It does not regenerate them: neither gate reimplements
  `ptable`'s optimisation [P].
- `review_flags`, optional: the closed list of review flag codes, distinct snake-case
  names. A schema with a `review_flag` column under a policy without them is
  `policy_schema_mismatch`.

A gate that predates a field refuses a policy naming it (`policy_invalid`), so an older
gate fails closed; a policy without `cell_key`, as any written for gate 0.8.0 or older,
is `policy_invalid`.

### The shipped files

`schemas/aggregates.schema.json` (version 3) and `schemas/aggregates-min10.policy.json`
(`aggregates-min10`, version 3), the toolkit's default for a real project's aggregate
results (maintainer, 2026-11-17, 2026-12-09), in long form so one schema fits any
project, and the only shipped pair. A project may replace it with its own. A file the
project does not use is written with zero rows. Its files, and what each field may
reveal, are in "`aggregates` version 3"; its disclosure model is "The disclosure
control". Version 2 (a floor of 5, counts perturbed by the pipeline and checked by the
gate) and the `trial` and `mock-stats` pairs are in git history; a project that pinned
a copy of one keeps its copy, which gate 0.9.0 refuses (`policy_invalid`: no
`cell_key`).

Known limits of the default: no dominance rule, so a magnitude statistic over firms (a
mean turnover, a total) is not protected against one firm dominating it, and the
reviewer checks it ([O] p. 24 calls dominance more of a concern for business statistics;
maintainer, 2026-11-17: skipped for now). Free string keys (`table`, `group_1` to
`group_3`, `statistic`, `variable`, `model`, `outcome`, `term`, `parameter`) are an
open channel that the backstop and the reviewer cover; a count published as a
`statistics.parquet` value (an exact `n_obs`) is one such use, and the reviewer refuses
it.

Sources: [S] SCB, *Handbok i statistisk röjandekontroll* (2015, updated 2018),
<https://www.scb.se/contentassets/0cd92207266d40eb8829244d51d90b94/handbok_i_statistisk_rojandekontroll_2015_uppdaterad_2018.pdf>,
and *Utveckling av röjandeskyddet* (the cell key method from 2022),
<https://www.scb.se/dokumentation/statistikomraden-under-forandring/utveckling-av-rojandeskyddet/>;
[O] Griffiths et al., *Handbook on Statistical Disclosure Control for Outputs*, v2.0
(Safe Data Access Professionals, July 2024), <https://securedatagroup.org/sdc-handbook/>.
[P] the `ptable` R package (Destatis), which builds the p-table from D, V and js,
<https://cran.r-project.org/web/packages/ptable/vignettes/introduction.html>.

## The check

The check runs over the complete candidate output in a staging directory: on MONA as the
pipeline's last step, on a private server by the runner after the job has ended. A
partial run is never checked, so it cannot become a releasable output. In order:

1. **Inventory.** The staging directory holds exactly the schema's files: none missing,
   none extra, no links, folders or hidden files, and no `receipt.json`.
2. **Structure.** Each file is at most 8 MiB and 100,000 rows, and so is its rewrite,
   which is uncompressed (`too_large`; maintainer, 2026-11-04), so a small compressed
   file cannot become a large table, is readable Parquet, and its columns are the
   schema's staged columns (all but the gate-written counts) in the schema's order, each
   of an accepted type. Then the values the pipeline supplies must be possible evidence:
   - `cell_key_invalid`: a count's key is null beside a non-null truth, non-null beside
     a null truth, outside 0 to 2^`key_bits` − 1, or non-zero on a true 0 (the sum of no
     keys);
   - `truth_invalid`: a negative truth, a group above its support's truth, or a truth
     whose published count would leave `int64`;
   - `design_invalid`: a string outside its dimension's `values`, and the model rules
     ("`aggregates` version 3"): a `rank` or `restrictions` below 1, a `rank` missing
     beside a non-null `estimate`, a negative `std_error`, `wald_chi2` or
     `first_stage_f`, an `r_squared` above 1, a `clusters` below 1 or above its truth,
     an `inference` set exactly when no inference is supplied or the reverse, and a
     `p_value` on a `normal` row;
   - `review_flag_invalid`: a flag outside the policy's codes.

   None depends on the real data's cell sizes, so a mock run meets them as the real one
   does. A pipeline that writes an impossible truth gets `structure`, not `disclosure`:
   it is a bug in the evidence, not an unsafe figure.
3. **Disclosure.** Two refusals, then the disclosure control. No `double` column holds
   NaN, whatever its role (`nan_value`): NaN is not null, and its payload bits (about
   51) survive Parquet and the rewrite, so a cell that looks suppressed could carry a
   value. A non-null statistic whose truth or group is null is `unsupported_statistic`:
   a figure without its evidence. Null-ness is Arrow's validity, which is what the
   rewrite writes. R reads some valid Arrow values as `NA` (a NaN whose low 32-bit word
   is 1954, R's `NA_real_` pattern with room for 21 free payload bits; `int32`
   `INT_MIN`; the `int64` NA sentinel), so both gates read validity from Arrow, the R
   gate through Arrow compute functions, never R's conversion: that NaN is
   `nan_value`, and a sentinel in an integer column is an ordinary value. Then the gate
   writes every count, suppresses and rounds ("The disclosure control"); no small cell
   refuses.
4. **Backstop scan.** Every published value, the gate's counts and rounded figures
   included, is scanned for personnummer and samordningsnummer shapes (10 or 12 digits,
   optional `-` or `+`, a valid month and day or day + 60, not inside a longer digit
   run): strings as written, integers in full, dates as their day number, and doubles
   by their whole-number part (an identifier stored as a number is whole; the digits of
   a fraction would match by chance; a double rounded to 4 significant digits cannot
   hold the shape). This is a backstop only: a pattern scan cannot establish safety
   (#20), and a misclassified column can pass a count threshold (#17).
   Organisationsnummer share the shape and also match. Key-value metadata is not
   scanned: the gate never exports it (below). Check-only and review-flag columns are
   not scanned either, for the same reason.

Setup stops at its first finding; each of the four steps collects every finding over all
files, and the check stops at the first step with a finding. On any refusal the output
folder holds nothing. The output folder is data-side: its files are checked but not yet
approved. Refusals have stable codes by category: setup, inventory, structure,
disclosure, backstop, and delivery (the binary's `review` only). Reports, logs and
diagnostics stay on the data side and never enter the output folder.

A finding names the rule and locates it, never by a value. A file or column the schema
declares is named, since the name comes from the fixed schema. A file or column it does
not declare (an extra or hidden file, a folder, an extra column) is located by its
1-based `position` instead: its name is the author's and can itself be a value (a wide
pivot makes values into column names). A staging position counts the folder's entries
sorted by bytes, not by the locale; a column position counts the file's columns as
written.

## The disclosure control

The gate perturbs the counts, nulls the small cells and rounds the figures itself, from
true figures the pipeline supplies (maintainer, 2026-12-09; through gate 0.8.0 the
pipeline did all three and the gate refused any miss). The check is a rewriting step:
every published count, every suppression and every rounding is the gate's. It derives nothing: what is a
function of published figures is computed after release, on the researcher's side
("Publish a minimal set").

**One method** (maintainer, 2026-12-09). Every count is protected one way: the pipeline
supplies the true count and its cell key, and the gate adds the noise. There is no
policy mode in which the pipeline perturbs counts and the gate only checks them, so
suppress-and-pass always applies. The method is fixed; its parameters stay the policy's
and configurable, as ruled on 2026-11-17: the floor (`min_cell_count`), the p-table's
D, V and js, and the significant digits. What existed only for the other mode went with
it: the `trial` and `mock-stats` pairs; the schema's `perturbation` and the `share` role
(a ratio of true counts beside a gate-written count gives the exact n, "Binary control
means stay two counts"); the policy's `count_units_required` (every count names its
truth and key) and `statistic_min_support` (a second floor for statistics, which the one
floor replaces: every support is a truth under `min_cell_count`); and the rules that
only they or pipeline-written counts reached. A `mock_stats.R` scaffold, if ever built,
writes truths and keys like any pipeline.

**The gate applies the count noise.** For each published count the pipeline writes two
check-only columns: the true count and its cell key. The cell key is the sum of the
record keys of the cell's distinct persons, from the project's key store, reduced to
its fractional part. The template's record keys are integers below 2^26 (`cell_key.R`),
so the pipeline writes the key as that sum modulo 2^26, an exact integer, and the gate
reads it as that integer over 2^26. Summing keys is the pipeline's only person-level
step in disclosure control. The gate looks the truth and the key up in the policy's
p-table, writes truth plus noise as the published count, and drops both check-only
columns. A null key beside a truth, a key beside a null truth, a key outside `0..2^26
− 1`, or a non-zero key on a true 0 (the sum of no keys) is `cell_key_invalid`, a
structure refusal.

Why keys per person, summed by the pipeline: only the pipeline sees persons, and the
noise must be a function of who is in a cell. The same persons then draw the same noise
in every table, run and branch, so it cannot be averaged away over reruns or over tables
that relabel the same cell; and a cell with one person more draws unrelated noise, so
differencing two cells does not isolate the person. Noise drawn per cell label has
neither property. The key store and its epochs stay where they are: with the pipeline on
MONA, in the runner's store on a server.

The gate checks that a key is in range, not that it is a key sum. A pipeline that wrote
a constant key would draw the same noise for every truth and could subtract it. The
template computes the key, and the reviewer sees the template's step. An unperturbed
count takes a forged key, not a forgotten step.

The template's key-sum helper returns each cell's true count and cell key; the p-table
and its lookup are the gate's and the policy's.

The p-table is the policy's: D 5, V 6.5, js 4 (maintainer, 2026-11-05, 2026-11-17), as
rows of true count, noise and cell-key interval, generated once with Destatis' `ptable`
package [P]. The gate validates the rows ("Policy format") but does not regenerate
them. A truth past the table's last row (10) uses that row.

The cell key method was developed by the Australian Bureau of Statistics for its
TableBuilder and recommended by Eurostat for the 2021 census round. SCB uses it for its
own published statistics: the population statistics (BAS) since May 2022, the 2021
census, parts of the income statistics, and the integration statistics from April 2026
[S, "Utveckling av röjandeskyddet"]. Using it for research output is the maintainer's
ruling (2026-11-05, 2026-11-17), not an SCB rule for output from MONA.

**One floor of 10.** Every published figure rests on at least 10 true persons: a
count's truth, a statistic's support, a share's two counts, a regression term's group
and what is left beside it, and each side of a quantile. The quantiles' `min_support`
is 100, 40, 20, 40 and 100 for p10 to p90 (10 divided by the smaller tail). [O]
assumes a threshold of N = 10 throughout, the Office for National Statistics' value
(pp. 23–24), and its rule of thumb for frequencies asks that counts, and the
mean, median, mode, standard deviation or variance, rest on at least N observations
(p. 32). The floor was 5 through version 2 of the default. A trial project measured the cost of 10: about 1.7% of
its counts and of its statistics, all in tails and subgroup tables it did not need.

The floor is one parameter, the policy's `min_cell_count`, and it is common to every
published figure: with `aggregates` the only shipped pair, there is no second floor. A
cluster count is floored by it too, in clusters ("Clustered inference").

The noise and the floor are separate parameters, and D stays 5. Under a floor of 10,
every published count has a truth of at least 10 and draws from the p-table's last row
(noise −5 to 5, variance at most 6.5); the rows for truths 1 to 9, and js, matter only
under a lower floor. The floor applies to truths, so a published count can be 5 to 9
(a truth of 10 to 14 with negative noise): nulling those too would make a null depend on
the noise and protect no one more. A true 0 publishes 0, since an empty cell singles out
no one.

**Value-dependent rules suppress; structural rules refuse.** A mock run that passes must
predict a real run that passes, so no MONA or runner round trip is spent on a small
cell.

- *Value-dependent* rules depend on the real data's cell sizes, which a mock run cannot
  know: the floor on a count's truth (`count_units_too_small`), a statistic's support
  (`statistic_support_too_small`, the quantiles' included), a term's group
  (`group_cell_too_small`), the residual degrees of freedom (`residual_df_too_small`)
  and a cluster count (`cluster_count_too_small`, both below). The gate nulls the
  figure, which is primary suppression, and everything that rests on it: a count's
  statistics, and, for a term, its inference columns. Then it passes. Each cell is
  suppressed under the first rule that reaches it, in that order, and a statistic
  resting on a suppressed count is suppressed by its own support rule (the same truth
  is below the floor), so the receipt names one rule per cell. A cell the pipeline left
  null is not the gate's and is not recorded.
- *Structural* rules refuse: setup, inventory and structure (a missing check-only or
  cell-key column is `missing_column`), the value rules (`cell_key_invalid`,
  `truth_invalid`, `design_invalid`, `review_flag_invalid`; "The check"), NaN, a
  statistic whose truth is null (`unsupported_statistic`) and the backstop. None
  depends on the real data's cell sizes, so the mock run hits them as the real one
  does.
- *Rounding*: the gate rounds every non-null `double` statistic to the policy's
  significant digits ("Policy format"); an unrounded figure is never refused.

Suppression comes with the noise: suppress-and-pass is safe only because every margin
is noisy. Exact counts with a suppressed cell would give it away as the exact margin
less the other exact cells; that is why there is one method and no exact-count mode.

Secondary suppression, argued. Counts: a suppressed cell recovered from a margin (the
total less the visible cells) carries the noise of every count in that sum, each up to
±5 and drawn from its own persons, so a truth of 1 to 9 is recovered only to within
noise of its own size; there is no count rounding. Means: a suppressed group's total is
the margin's mean times its N, less each other group's mean times its N, and every N is
perturbed, so the error is up to 5 persons' worth of a mean for each count in the sum,
the size of the 1 to 9 persons' total being recovered. This is the design's argument,
and so a reviewer check: a table whose margin escapes the noise (a total published as a
`statistic`, a sum beside its mean) breaks it.

Two known limits of that argument, both reviewer checks. Differencing across tables: the
noise cannot be averaged away for one cell, but a small group published inside many
margins with different neighbours (the group with Y1, with Y2, and so on, each Yi
published alone) gives one difference per margin, each with independent noise, and
their average converges on the group. This is a known weakness of the cell key method;
the reviewer watches for many overlapping margins around one small group. Dominance: up
to 5 persons' worth of a mean is small beside one dominant value, so a suppressed group
holding one very large income is recovered to within a few percent, and so is the
dropped person of a nested sample. That is the "no dominance rule" limit ("The
shipped files").

The receipt records the suppressions ("Receipt"): per file, column and
rule, the suppressed row numbers. Row numbers and schema names only, no values, as in
the review. It is in the receipt so that the sealed package, and the rendered review
built from it, say which nulls are the gate's: a researcher reports those as suppressed
by the gate and the pipeline's own nulls as not applicable. A pipeline rarely nulls a
figure beside a published count, so the record adds little to the null itself.

**N stays perturbed everywhere, model output included.** Every published N is a
gate-written cell-key count; no N is published as the truth and no degrees of freedom
are computed from it. Two edges pin a truth anyway, both at or above the floor: a
published 5 can only be a truth of 10 drawn at −5 (about one truth of 10 in 27), and
a suppression by a raised minimum beside a published count says the truth is below that
minimum (a published 104 beside a suppressed p10 puts the truth at exactly 99). Each
pins one N of 10 or more, which gives one side of a difference, not both; the reviewer
knows them. The residual-degrees-of-freedom and cluster rules read the published N, not
the truth, so they add no third edge (COS ruling, 2026-12-09): on the truth, whether a
row is suppressed would say whether the true N is at least the rank plus the floor, a
cutoff that moves with each model's rank and, beside a published N drawn at ±D, can pin
the truth. The one exact count published is a cluster count, which counts clusters,
not persons, and is published only where it lies at least 2D below the published N
("Clustered inference").

Perturbed N is what protects nested and sequential samples, which research output
publishes routinely: censoring and outcome windows, 1:k matching that nests 1:1, margins
beside their groups, bandwidth grids. Two samples a few persons apart publish two N's,
each noisy by up to ±5 and drawn from its own persons, so differencing them tells neither
how many persons dropped nor, through any mean or estimate times N, their total. An exact
N would reopen [O]'s sequential-regression case, results on cohorts whose number of
observations changes by a small number each time (p. 67).

This departs from [O]. It lists the number of observations and the degrees of freedom as
a minimum requirement for a regression (p. 66), and its rule of thumb checks that the
degrees of freedom are at least N and that sequential regressions do not differ in their
counts of observations by less than N (p. 68). Here N is published perturbed, with the
rank, so a reader has the degrees of freedom within the noise; the degrees-of-freedom
check runs in the gate on the published N (below), and nested samples are protected by the
noise rather than checked: no rule compares samples, and the reviewer still watches for
them. The research cost is negligible at the sample sizes seen, tens of thousands to
millions (next point). Small samples, a discontinuity's bandwidth sample say, use the
normal reference, which needs no degrees of freedom.

**Publish a minimal set; derive the rest after release** (maintainer, 2026-12-09). The
gate derives nothing, and nothing that is a function of published figures is published.

- *Published*, written by the pipeline and gated like any statistic: `estimate`,
  `std_error`, `r_squared`, `rank` (a design parameter), and inference that cannot be
  derived from those: a robust bias-corrected interval, a bootstrap or wild-cluster
  interval or p-value, a first-stage F (with the existing rule: it uses exactly the
  variance behind the published `std_error`, the same finite-sample factors included), a
  Wald χ² with its number of restrictions, and the like. Plus the gate's perturbed
  `n_persons` and its suppressions.
- *Not published, derived after release* from the package: the residual degrees of
  freedom (published N − rank), adjusted R², the model's F and its p-value, a Wald χ²'s
  p-value, and a term's normal- or t-reference p-value and interval from `estimate` and
  `std_error`.
- *Not published at all*: root mean squared error, log-likelihoods, AIC and BIC. Each
  encodes the exact N (beside R², or the BIC less the AIC is a function of rank and N),
  and none can be derived from published figures. `statistics.parquet` and
  `models.parquet` take free statistic names, so this rests on the template and the
  reviewer.

The derivation is reporting, not research design, so it lives with reporting: a helper
the research skill ships beside its import step, run on the researcher's side on an
installed package (from the runner, or imported from MONA). It reads only the package,
uses the published N, and labels its figures as derived from the perturbed N. Its error
is bounded by the count noise, at most 5 in N:

- degrees of freedom: off by at most 5;
- adjusted R², 1 − (1 − R²)(N − 1)/(N − rank): off by about
  5 (1 − R²)(rank − 1)/N², below 10⁻⁶ for 10,000 persons and a rank of 20;
- the model's F, R²(N − rank)/((1 − R²)(rank − 1)): off by a relative 5/(N − rank);
- a t-reference p-value or interval: the t quantile moves by about 5 q(1 + q²)/(4 df²)
  (q the normal quantile), about 10⁻⁵ at a thousand degrees of freedom and 10⁻⁷ at ten
  thousand; a tail p-value's relative error is larger (about 1% at t = 10 and a
  thousand degrees of freedom), immaterial to inference but visible at 4 digits; a
  normal or χ² reference does not use N at all.

**The pipeline must not encode N in what it supplies.** The pipeline cannot compute from
the published N (the gate writes it after the pipeline has finished), so a supplied
p-value or interval on a t reference with exact degrees of freedom would carry the exact
N. A guard was considered: for a supplied figure whose schema declares a t reference,
the gate uses `n_true` and `rank` to test whether the figure is consistent with the
exact degrees of freedom and distinguishable from the normal reference at 4 significant
digits, and suppresses it if so.

That guard is not sound as stated, and not cheap where it would matter:

- It needs the figure's own centre and scale. A supplied robust bias-corrected or
  small-sample interval is centred on a bias-corrected estimate and scaled by a robust
  standard error, neither of which is published. The gate can recover them only where a
  row supplies both an interval and its p-value (the midpoint, and the half-width over
  the quantile for each candidate degrees of freedom); otherwise it needs both as further
  check-only columns.
- It needs the degrees-of-freedom formula, and they vary (N − rank, N − rank − 1, a
  Satterthwaite approximation). The sound form tests sensitivity, not a formula: does the
  4-digit figure change as the degrees of freedom move across the noise window
  (`n_true` − rank − 6 to `n_true` − rank + 5: the noise of ±5, plus one for a
  formula one lower)? If it does, the figure resolves N within the noise; suppress.
  Monotonicity in the degrees of freedom makes that two evaluations per figure.
- "At large N the two are indistinguishable at 4 digits" does not hold in the tail. A
  p-value is rounded to significant digits, so a very small p-value keeps its relative
  precision: at t = 10 and a thousand degrees of freedom, five more degrees of freedom
  change the p-value by about 1%, visible at 4 digits. An interval bound near zero
  (estimate ≈ q × standard error) shows the same. The sensitivity test would suppress
  exactly the most significant results.
- Both gates would need the t, normal, F and χ² distribution functions (R has them; Rust
  a new dependency) only for this check.

Decided instead (maintainer, 2026-12-09): **supplied inference is `normal` or
`resampling` only, by schema.** Each supplied inference column sits beside a closed
`inference` dimension (`values` `normal` and `resampling`): `normal` for a figure on
the normal reference (a robust bias-corrected interval), `resampling` for a bootstrap
or wild-cluster figure. No supplied figure uses a t reference with degrees of freedom
from N: t-reference inference on N is the standard kind, derived after release from
the published N, by the reporting helper. A pipeline that labels a t-reference figure
`normal` is not caught by the gate; the template computes these figures and the
reviewer checks them, as with the first-stage F. The sensitivity test above is the
upgrade if a project ever needs supplied t-reference inference (`simplify:` normal or
resampling only, until a supplied t-reference figure is needed).

Resampling figures carry no explicit degrees of freedom. A bootstrap interval is
quantiles of the estimates over resamples of persons, and a bootstrap p-value a share
of B draws: both functions of the data and the seed, not of a formula in N, and they
are statistics resting on `n_true` with the group rule, like the estimate. No df guard
is needed. One exception is a wild cluster bootstrap: on G clusters it has at most 2^G
distinct draws, so with few clusters its p-value's resolution reveals G (not N), which
the cluster rule below covers. And a percentile bootstrap bound on a discrete outcome's
mean, or on a difference of such means, is itself a ratio with the exact n, so it falls
under the discrete-outcome limit below, as the mean does.

The rank is the pipeline's, a design parameter. [O]'s degrees-of-freedom rule (p. 68)
runs on the published N, the degrees of freedom a reader sees: on a row where the count
the gate wrote on the rank's truth, less the rank, is below the floor, the gate
suppresses every statistic resting on that truth but the rank and `restrictions`
(`residual_df_too_small`): in `coefficients.parquet` the estimate, standard error,
supplied inference and cluster count, in `models.parquet` the R², first-stage F, Wald χ²
and cluster count. The counts, the rank and a `control_mean` (on the comparison group's
truth) stay. A row without a rank (a joint test) has no such rule; a file with a rank but
no count on its truth suppresses those statistics, since it has no N to read. A rank
below 1, a `restrictions` below 1, a negative standard error or test statistic, an R²
above 1, or an `inference` outside its declared values is `design_invalid` (structure).

**Clustered inference: an exact cluster count is published** (maintainer, 2026-12-09).
A few-cluster t reference needs the number of clusters G, so a clustered model publishes
it, and the reader derives that reference (G − 1 degrees of freedom) after release, as
it derives the others.

- *Where.* `clusters`, an `integer` statistic on the model's `n_true`, pipeline-written,
  in `coefficients.parquet` and `models.parquet` beside `rank`: a model figure repeated
  on each of the model's rows, as `rank` is, so each row's rule runs on that row alone.
  It is null on an unclustered model.
- *Exact.* The gate neither perturbs nor rounds it (an integer statistic). It counts
  clusters, not persons, so the cell key, which protects counts of persons, does not
  apply to it; what it could reveal about persons is bounded by the two rules below.
  That it counts clusters, and the right ones, is the template's rule, which the gate
  cannot check, as with the first-stage F; the reviewer checks it.
- *The floor applies, in clusters.* A `clusters` below the floor (10 under
  `aggregates-min10`) is suppressed (`cluster_count_too_small`, value-dependent): the
  floor is the rule for every published count, and a model on fewer than 10 clusters
  rests on a handful of units, often small ones (households, workplaces). The
  estimate and standard error stay; the reader has no few-cluster reference for them,
  and the pipeline flags such a model (`few_clusters`).
- *What rests on it.* Whenever `clusters` is suppressed, by this rule or the next, the
  row's supplied `p_value`, `ci_lower` and `ci_upper` go with it: a wild-cluster
  figure's resolution (2^G draws) would show the G the gate suppressed.
- *It must not give N.* Every cluster holds at least one of the model's persons, so
  G ≤ N. The gate publishes `clusters` only where G ≤ `n_persons` − 2D, on the
  published N, which it has written before it suppresses. Whether G is published then
  depends only on published figures, so the suppression says nothing about the truth;
  and a published G lies below the reader's window for N (the published N less D), so
  it narrows N no further than the noise does. Otherwise the gate suppresses
  `clusters` (`cluster_count_too_small`). The rule could not run on `n_true`: then a
  published G would tell the reader N ≥ G + 2D, which beside a published N drawn at
  −D pins the truth. Clustering by person (person-years clustered by person) gives
  G = N, never at least 2D below the published N, so it is never published; there G
  is large and the normal reference serves.
- *Invalid.* A `clusters` below 1 or above `n_true` is `design_invalid` (structure).

The 2D rule reads D from the policy's `cell_key`; with the shipped D of 5, 2D is 10,
the same as the floor, but the two stay separate parameters. Both rules run on the row's
own figures: `clusters`, and the `n_persons` the gate wrote for it.

## `aggregates` version 3

Version 2 has no place for what a regression-discontinuity or instrumental-variable
study reports: p-values and confidence intervals, a comparison group's mean, fit and
test statistics, and the estimator's design parameters, and its estimates have two keys
(`model`, `term`). Version 3 extends the default in place: one schema, same name, a new
version, with the policy `aggregates-min10` of version 3 naming it. Version 2 stays in
git history; a MONA project keeps the copy it pinned until it bumps the pin, and moves
to version 3 with gate 0.9.0, which no longer reads version 2.

The format it uses (gate-written counts with `units` and `cell_key`, a closed `values`
dimension, the `review_flag` role, the policy's `cell_key` and `review_flags`) is in
"Schema format" and "Policy format".

**Who writes what.** Every published column is the pipeline's except the counts: the
gate writes those from their truths and keys, nulls what it suppresses and rounds the
doubles. In every file the pipeline also writes the check-only truths, cell keys and
`review_flag`.

| File | Pipeline writes | Gate writes |
|---|---|---|
| `counts.parquet` | keys; `n_true`, `n_key`, `review_flag` | `n_persons` |
| `statistics.parquet` | keys, `statistic`; `n_true`, `n_key`, `review_flag`; `value` | `n_persons` |
| `quantiles.parquet` | keys, `variable`; `n_true`, `n_key`, `review_flag`; `p10` to `p90` | `n_persons` |
| `coefficients.parquet` | keys, `term`, `inference`; `n_true`, `n_key`, `k_true`, `k_key`, the control truths and keys, `control_n_true`, `review_flag`; `rank`, `clusters`, `estimate`, `std_error`, `p_value`, `ci_lower`, `ci_upper`, `control_mean` | `n_persons`, `n_group`, `control_with`, `control_without` |
| `models.parquet` | keys; `n_true`, `n_key`, `k_true`, `review_flag`; `rank`, `clusters`, `r_squared`, `first_stage_f`, `wald_chi2`, `restrictions` | `n_persons` |
| `design.parquet` | keys, `parameter`; `n_true`, `review_flag`; `value` | nothing |

The keys are `table`, `year` and `group_1` to `group_3` in the first three files, as in
version 2, and `table`, `model`, `outcome` and `group_1` to `group_3` in the three model
files.

The model rules read their columns by name: `rank`, `clusters`, `restrictions`,
`estimate`, `std_error`, `p_value`, `ci_lower`, `ci_upper`, `r_squared`,
`first_stage_f` and `wald_chi2` as statistics, `inference` as a dimension. A file that
holds a column of one of these names and roles gets its rules, whichever schema declares
it; a project schema that names its columns otherwise gets none of them.

**`coefficients.parquet`**: one estimate per row, a regression term or a comparison of
two groups (a difference in means, a discontinuity, a first stage):

```json
{ "name": "table", "type": "string", "role": "dimension" },
{ "name": "model", "type": "string", "role": "dimension" },
{ "name": "outcome", "type": "string", "role": "dimension" },
{ "name": "group_1", "type": "string", "role": "dimension" },
{ "name": "group_2", "type": "string", "role": "dimension" },
{ "name": "group_3", "type": "string", "role": "dimension" },
{ "name": "term", "type": "string", "role": "dimension" },
{ "name": "inference", "type": "string", "role": "dimension", "values": ["normal", "resampling"] },
{ "name": "n_true", "type": "integer", "role": "check_only" },
{ "name": "n_key", "type": "integer", "role": "check_only" },
{ "name": "k_true", "type": "integer", "role": "check_only" },
{ "name": "k_key", "type": "integer", "role": "check_only" },
{ "name": "control_n_true", "type": "integer", "role": "check_only" },
{ "name": "control_with_true", "type": "integer", "role": "check_only" },
{ "name": "control_with_key", "type": "integer", "role": "check_only" },
{ "name": "control_without_true", "type": "integer", "role": "check_only" },
{ "name": "control_without_key", "type": "integer", "role": "check_only" },
{ "name": "review_flag", "type": "string", "role": "review_flag" },
{ "name": "n_persons", "type": "integer", "role": "person_count", "units": "n_true", "cell_key": "n_key" },
{ "name": "n_group", "type": "integer", "role": "person_count", "units": "k_true", "cell_key": "k_key" },
{ "name": "rank", "type": "integer", "role": "statistic", "support": "n_true" },
{ "name": "clusters", "type": "integer", "role": "statistic", "support": "n_true" },
{ "name": "estimate", "type": "double", "role": "statistic", "support": "n_true", "group": "k_true" },
{ "name": "std_error", "type": "double", "role": "statistic", "support": "n_true", "group": "k_true" },
{ "name": "p_value", "type": "double", "role": "statistic", "support": "n_true", "group": "k_true" },
{ "name": "ci_lower", "type": "double", "role": "statistic", "support": "n_true", "group": "k_true" },
{ "name": "ci_upper", "type": "double", "role": "statistic", "support": "n_true", "group": "k_true" },
{ "name": "control_mean", "type": "double", "role": "statistic", "support": "control_n_true" },
{ "name": "control_with", "type": "integer", "role": "person_count",
  "units": "control_with_true", "cell_key": "control_with_key" },
{ "name": "control_without", "type": "integer", "role": "person_count",
  "units": "control_without_true", "cell_key": "control_without_key" }
```

`p_value`, `ci_lower` and `ci_upper` hold only supplied inference that cannot be derived
from the row's published figures (a robust bias-corrected interval, a bootstrap or
wild-cluster interval or p-value), with `inference` saying which kind; on a row with
none they are null, and the reader derives the standard ones after release. A `normal`
row carries the interval only: its p-value follows from the interval (its midpoint, and
its half-width over 1.96) and is derived after release, so a `normal` row with a
`p_value` is `design_invalid`. `inference` is null exactly when all three are null
(`design_invalid` otherwise); a null dimension is allowed, as `group_1` is. Since
`inference` is a key, a row that gains or drops supplied inference shows in the review
as removed and new, which is what changed. Supplied intervals are 95%, as the reader's
derived ones are: the template's rule, which the gate cannot check. `rank` is
required beside every non-null estimate (`design_invalid` otherwise), since the
degrees-of-freedom rule and the reader's derivation both need it. It is an integer
statistic, so the rounding rule does not touch it, and it repeats the model's rank on
each of its terms, so each row's rule runs on that row alone, with no join across files.
`clusters` repeats the same way (above).

**`models.parquet`**: one row per model or joint test, under the model's keys
(a test's name in `model`). `n_true` is the model's true persons, and for a test
across models or samples the persons in any of them. `k_true` is as on the model's
comparison row (the treated side), the smallest group among the terms a test covers,
or `n_true` when there is no comparison. Every statistic rests on `n_true`, and the
figures (`r_squared`, `first_stage_f`, `wald_chi2`) have `group` `k_true`: a
one-restriction test, or a one-instrument first-stage F, is its term's (estimate /
standard error)², so it must be suppressed wherever the term is. `rank`, `clusters` and
`restrictions` are design parameters on `n_true` alone, as in `coefficients.parquet`. A
model row fills `rank`, `r_squared` and `first_stage_f` (for an instrumented model,
one form: the Kleibergen-Paap rk Wald F under clustered or robust errors); a test
row fills `wald_chi2` and `restrictions`; either fills `clusters` when its errors
are clustered. The rest is null. The reader derives the degrees of freedom, adjusted
R², the classical F and the Wald p-value after release; the classical F holds for a
least-squares model with an intercept, so the template publishes `r_squared` only for
one, and a robust or instrumented model's joint test is a Wald row. The gate cannot
tell which R² it was given, and the reviewer checks it.

**`design.parquet`**: the estimator's settings, one per row, under the model's
keys and a free `parameter` name: `cutoff`, `bandwidth` (or `bandwidth_left` and
`bandwidth_right`), `polynomial_order`. `value` is a `double` statistic on the model's
`n_true`, with the rounding and support rules of any other. There is no role exempt from
them: a data-driven parameter, such as an optimal bandwidth, is a function of the persons
near the cutoff, and an exempt numeric column would be a channel no rule covers. A fixed
setting of 4 significant digits or fewer (a cutoff of 0, an order of 1) is unchanged by
rounding. One with more (a cutoff date as a day number, an income threshold of 123,456)
would be rounded and misreported, so it goes in the `model` name, as a categorical
setting (the kernel, the bandwidth selector) does. Design parameters are rows, not
columns, because each estimator has its own, and they are their own file because the
model rows are wide.

**Support counts for difference rows.** A comparison of two groups rests on both. Its
`k_true` is one group (the treated side, the persons above the cutoff) and `n_true`
both, so the `group` rule suppresses an estimate whose either side has 1 to 9 true
persons, with every inference figure on it. `n_persons` publishes both sides together
and `n_group` the first side, each perturbed from its own persons' keys; the reader gets
the other side as their difference, within the noise. `k_true` keeps its version 2
meaning on every term (the persons a dummy or the intercept describes, the whole sample
for a continuous term), so the group rule covers every term, and the pipeline writes
`k_key` beside it on every row: `n_group` is the perturbed group size on every term, and
equals `n_persons` for a continuous one.

**Binary control means stay two counts.** A comparison row may report the comparison
group's mean outcome. On a comparison row the comparison group is the other side, so
`control_n_true` is `n_true − k_true`, the pipeline's to write. It is its own column
because the reference group of a regression term is not always the term's complement. A
continuous outcome's mean, or any weighted or fitted value (a kernel-weighted mean, a
local polynomial's intercept at the cutoff), is `control_mean`, a statistic on the
control group's truth. A binary outcome's unweighted share within the bandwidth is
`control_with` and `control_without`, the control persons with and without the outcome,
each gate-perturbed; the reader divides.

Suppression does not make a true share safe to publish as a ratio. Under the floor of
10 a share's numerator and complement are each at least 10, so no small cell shows; but
a true ratio k/n at 4 significant digits is usually the only fraction in its rounding
interval with a denominator within the noise of the published n, up to n of a few
hundred: a 4-digit interval is about 10⁻⁴ wide, so each of the 11 candidate denominators
admits about n × 10⁻⁴ fractions in it. So it gives the exact n and k, and an exact n is
what keeping N perturbed everywhere prevents. Two perturbed counts keep both noisy. This
keeps version 2's rule that shares are counts, and is why the `share` role (a proportion
of two true counts) goes ("One method").

### Each field against the others released with it

The disclosure model is the cell key method applied by the gate from the project's one
key store, a floor of 10 on every truth, and suppression of what falls below it; nothing
is rounded to 10 (that rule is the census's, not research output's). The check-only
columns (every `*_true`, every `*_key`) are verified, then dropped in the rewrite, and
reach no exported file, receipt, report, review or rendered review.

Two published figures that differ only by a known function of the true sample size
reveal it, and 4 significant digits do not hide it in the small samples where it
matters: the ratio of two 4-digit figures can pin a sample of hundreds to the person.
Under version 3 nothing a reader can compute from the package is published, and no
supplied figure uses a reference whose degrees of freedom come from N. The estimates and
standard errors are the pipeline's, and the discrete-outcome case below is their limit.
Field by field:

- **Keys** (`table`, `outcome`, `group_1` to `group_3`, `term`, `model`, `statistic`,
  `parameter`): free strings, the open channel version 2 already has; the backstop and
  the reviewer cover them. `inference` is closed.
- **`n_group`**: a perturbed count. Beside `n_persons` it gives the other side within
  the noise. The same persons draw the same cell key, so a group that equals a
  `counts.parquet` cell publishes the same figure there, and differencing gains nothing.
- **`p_value`, `ci_lower`, `ci_upper`**: supplied, normal-reference or resampling only
  (above), so they carry no degrees of freedom. A `normal` interval gives its own centre
  and standard error (a robust bias-corrected estimate and standard error), neither of
  which gives a count. A resampling bound on a discrete outcome is the discrete-outcome
  limit below.
- **`rank`, `restrictions`**: design parameters. With the true degrees of freedom they
  would give N; no degrees of freedom are published, and the reader's are the perturbed
  N less the rank.
- **`clusters`**: exact, a count of clusters, not persons. Suppressed below the floor
  and unless it lies at least 2D below the published N, so it narrows N no further than
  the noise does (above). Two nested samples publish two exact G's, whose difference is
  how many clusters dropped; with clusters of one or two persons (households) that is
  close to how many persons did. The reviewer watches for it, as for nested samples, and
  the pipeline flags such rows (`nested_sample`).
- **`r_squared`**: alone it gives no count. With the adjusted R² or the model's F it
  would give N, so those are not published; the reader derives them from the perturbed
  N.
- **`first_stage_f`, and a one-restriction `wald_chi2`**: with one instrument, or one
  restriction, the statistic is the term's (estimate / standard error)² up to the
  variance's finite-sample factors. Their ratio to the published term would show any
  factor that differs, and a factor in N gives N. So the statistic uses exactly the
  variance behind the published `std_error`, the same factors included: the template's
  rule, which the gate cannot check. A Wald χ² carries no degrees of freedom; its
  p-value is the reader's.
- **`control_with`, `control_without`**: perturbed counts (above).
- **`control_mean`, `estimate`, `std_error`**, and the means in `statistics.parquet`: a
  mean of a continuous outcome gives no count. A mean of a discrete outcome is a ratio
  with denominator n, and pins n for a small group as a share does (above); so does a
  binary outcome's difference in means, and a binary mean's standard error,
  sqrt(p(1 − p)/n), beside the mean. Known limit: the gate cannot tell a discrete
  outcome from a continuous one; the template publishes a binary outcome's mean as
  counts, flags the others (`discrete_outcome`, "Review flags"), and the reviewer checks
  discrete means, their differences, their standard errors and their resampling
  interval bounds on groups of fewer than a few hundred.
- **Root mean squared error, log-likelihoods, information criteria**: not published
  (above).
- **Design parameters**: statistics (above). A data-driven bandwidth beside perturbed
  counts by bins of the running variable differences only perturbed figures.
- **Nested samples** (a bandwidth grid, a donut, horizons): protected by the perturbed
  N (above). The reviewer still watches for samples a few persons apart, which the
  pipeline can flag (`nested_sample`).
- **`review_flag`**: check-only, never exported (below).

The gate cannot tell how a pipeline figure was computed: which variance a test statistic
used, which reference a supplied interval used, or whether a fit statistic outside the
standard set was written under a free name. Those rest on the template's disclosure
stage and the reviewer, and the research skill's export-gate reference states them
beside the existing steps.

### Worked example: a regression-discontinuity study

The first trial project's exports include descriptive tables that version 2 already
fits, and discontinuity estimates and a joint test that it does not: too few keys, and
no place for robust intervals, a first-stage F, binary control means or design
parameters. Under version 3:

- The descriptive exports stay in the count, statistic and quantile files; the pipeline
  writes truths and keys, the gate the counts.
- Each discontinuity estimate is a `coefficients.parquet` row: `table` the paper's
  table, `outcome`, `group_1` to `group_3` for the sample, the horizon and the
  specification, `model` the estimator (kernel and bandwidth selector in its name),
  `term` the jump (and for a fuzzy design the first stage, reduced form and instrumented
  estimate as their own terms). The pipeline writes the conventional `estimate` and
  `std_error`, the robust bias-corrected `p_value`, `ci_lower` and `ci_upper` with
  `inference` `normal`, the truths and keys of both sides within the bandwidth
  (`n_true`) and of the side above the cutoff (`k_true`), and the control truths and
  keys. The gate writes `n_persons` and `n_group`. The conventional p-value and interval
  are the reader's, on the normal reference.
- The mean below the cutoff is `control_mean`, on `control_n_true`, the persons below
  the cutoff; for a binary outcome's unweighted share it is `control_with` and
  `control_without` instead, whose truths split those persons by the outcome.
- The bandwidths, cutoff and polynomial order are `design.parquet` rows; a fuzzy
  design's first-stage strength is the model's `first_stage_f`.
- The joint test is a `models.parquet` row under its name, with `wald_chi2` and
  `restrictions`; its p-value is the reader's.
- The bandwidth grid and the horizons are nested samples, protected by the perturbed N,
  and flagged `nested_sample` for the reviewer.

## The export is a rewrite

The gate never exports the author's bytes. Only when every file passes does it write
each published table afresh: new arrays of one Arrow type per schema type (`integer` →
`int64`, `double` → `double`, `string` → `string`, `boolean` → `bool`, `date` →
`date32[day]`), in the schema's column order, with no schema or field key-value
metadata. The values are the gate's where it applies the control (each count from its
truth and key, the suppressed cells null, the doubles rounded) and the decoded ones
elsewhere. Check-only and review-flag columns are dropped here and only here. The rules
read them from the decoded tables, and the true figures and cell keys reach no exported
file, so they also reach no receipt hash. Findings never carry them either, since a
finding names a rule, a schema file and a column, never a value. It writes these files
and `receipt.json` into a new folder beside the output folder (same volume), then
renames that folder to the output folder, so the files and the receipt appear together.
Staging is left as it was and is never exported.

So whatever a Parquet file can carry beside its values never leaves: bytes between
column chunks and the footer that readers skip, file and column metadata (free text, R
attributes), dictionary, page and row-group layout. A file changed or added in staging
after the check is not exported either, since only what the gate read and checked is
written. Links in staging are refused where R can see them (`Sys.readlink()` does not on
Windows); the rewrite is what guarantees that only checked data leaves. It is
deterministic: the noise is a function of the truth, the key and the policy's p-table,
so the same staging writes the same bytes under one gate version.

Only checked data leaving is not only aggregates leaving. A string dimension's values
and row order are open channels, and a double is free within its rounding. These are
outside what the gate checks; the human review covers them.

Every write option that affects bytes is pinned (no compression, no dictionary, no
statistics, Parquet 2.4, one row group per 1,048,576 rows), so the same data writes the
same bytes under one arrow release, whatever file it came from. Two entries remain that
R's arrow always writes and the gate cannot turn off: `ARROW:schema`, the Arrow schema
the gate built, and the `created_by` string naming the arrow version. Neither holds
anything of the author's; the version string means byte identity holds per arrow
release, not across releases.

A failed check tells the agent only the refusal category code. Each export is checked
alone: the review ("Review") lists what changed since an approved export for the human,
but no rule tests one export against another.

### Refusal codes and rules

The code is the category; the rule locates the finding. Both are stable.

- `setup`: `staging_missing`, `output_parent_missing`, `paths_overlap`,
  `output_not_gate_export`, `output_not_removable`, `schema_unreadable`,
  `schema_invalid`, `schema_version`, `schema_reserved_name`, `policy_missing`,
  `policy_unreadable`, `policy_invalid`, `policy_version`, `policy_schema_mismatch`,
  `units_required`, `export_not_writable`, `move_failed`, `internal_error` (Rust: an IO
  or writer failure, reported without its message). In the binary's `review` only:
  `receipt_schema_mismatch`. In the R gate only: `jsonlite_missing`, `arrow_missing`,
  `arrow_too_old`, `sha256_missing`, `internal_warning`,
  `internal_error:<R condition class>`, and `baseline_invalid` (the Rust binary: a
  usage error).
- `inventory`: `missing_file`, `extra_file`, `hidden_file`, `not_a_file`,
  `reserved_name`.
- `structure`: `unreadable`, `too_large`, `missing_column`, `extra_column`,
  `column_order`, `column_type`, `cell_key_invalid`, `truth_invalid`, `design_invalid`,
  `review_flag_invalid`.
- `disclosure`: `nan_value`, `unsupported_statistic`.
- `backstop`: `identifier_pattern`.
- `delivery` (the binary's `review` only): `receipt_mismatch`, the named export is not
  the sealed one.

The value-dependent rules (`count_units_too_small`, `statistic_support_too_small`,
`group_cell_too_small`, `residual_df_too_small`, `cluster_count_too_small`) suppress
and pass; they are never refusals. They are rule names in the receipt's record of
suppressions.

`schema_version` and `policy_version` mean a `format_version` this gate does not read.
`policy_schema_mismatch` means the policy does not fit the schema: it names another
schema name or version, a column's `min_support` does not exceed `min_cell_count`, or
the schema has a `review_flag` column and the policy no codes. `paths_overlap` means
staging and output are the same folder or one is inside the other; an existing output
is resolved on disk first, so another spelling of staging (case, Unicode form, a
symlink, a Windows short name) cannot pass as a different folder and be cleared. A
Windows junction or a mapped drive versus its UNC path may still pass; then
`clear_output()` can delete only files a gate receipt lists, in a folder holding nothing
else. Before any check the gate removes its previous export from the output folder, so a
refused run never leaves an old export looking current. A previous export is an output
folder holding a `receipt.json` whose `format` is `reg-export-gate/receipt` and, beside
it, only files that receipt lists (no folders); the gate deletes exactly those files and
then the empty folder. An empty folder is removed too. Anything else is
`output_not_gate_export`, with nothing deleted: the gate leaves it for the user.
`export_not_writable` means the gate could not create its new folder beside the output
folder; `move_failed` that it could not rename that folder to the output folder (on
Windows, an Explorer window or another program holding the folder open blocks it).

### Receipt

The receipt is exported with the data. It holds only the gate version, the schema's and
policy's name, version and hash, the SHA-256 of each file the gate wrote, and the gate's
suppressions by file, column, rule and row number: no values, counts or messages.
Anyone downstream (the agent, a co-author, a replication) can check the files against it
with any SHA-256 tool. That is integrity, not authenticity: the receipt is unsigned, so
it shows the files match what the gate wrote, not that the gate ran. The author's
staging files do not match it: they are not what was exported. The runner seals an
export by its receipt's hash, so a changed receipt fails verification like a changed
data file. Its format is fixed by the toolkit, not by the schema:

```json
{
  "format": "reg-export-gate/receipt",
  "format_version": 2,
  "gate": { "implementation": "rust", "version": "0.9.0" },
  "schema": { "name": "aggregates", "version": 3, "sha256": "…" },
  "policy": { "name": "aggregates-min10", "version": 3, "sha256": "…" },
  "files": [
    {
      "name": "counts.parquet",
      "sha256": "…",
      "suppressed": [{ "column": "n_persons", "rule": "count_units_too_small", "rows": [4] }]
    }
  ]
}
```

`implementation` is `rust` for the binary and `R` for the MONA check, each with its own
version. Files are listed in schema order, and each file's `suppressed` by column in
schema order, then rule; rows are 1-based row numbers of the file, ascending. There is
no timestamp, so a rerun over the same data under the same gate version (for R, the same
arrow release) writes the same receipt. Hashes are of the file bytes the gate wrote; the
schema and policy hashes are of the JSON files as read. A receipt lists row numbers, so
it can grow past the data files' 8 MiB: both gates write and read back a receipt, and
the binary its gate-time review, up to 64 MiB, and a receipt over that is `too_large`
(structure) on `receipt.json`, so the gate never writes one it or the runner cannot
read.

Reports, logs and diagnostics go in a `.diagnostics/` folder beside the output folder
and are never exported. The gate writes one, `.diagnostics/export_gate_report.json`: the
gate version, `result` (`pass` or `refused`), `code` and `findings` (`file`, `column`,
`position`, `rule`, each but `rule` null where it does not apply). On a pass the review
goes beside it ("Review").

## Review

After a pass the gate writes `.diagnostics/export_gate_review.json` beside the report
(#2725). It tells the human reviewer what changed since an approved export,
the baseline, so they read only what is new or changed. It never changes a pass or a
refusal: the gate reads the baseline only after a full check of all of staging, and an
unchanged table is checked like any other. Every run that writes a report first removes
the previous review, and writes a new one only on a pass. A review that is there
therefore names, by its receipt hash, the export it describes, and a reader checks that
hash against the export.

The caller names the baseline as an export folder plus the SHA-256 of the
`receipt.json` that was approved: `export_gate(..., baseline = DIR, baseline_receipt =
HEX)` in R, `check ... --baseline DIR --baseline-receipt HEX` in Rust. Without them the
review has no baseline. In R, a baseline without its hash, or a hash without a baseline,
refuses as `setup` (`baseline_invalid`); in Rust it is a usage error. A receipt value that
is not a hash only fails to verify. The baseline verifies when the folder is exactly a
gate export:
- `receipt.json` hashes to the named value and is a gate receipt;
- the folder holds exactly the receipt and the files it lists, all regular files, none a
  symbolic link;
- each file hashes to the value the receipt lists.

Each entry is read under the byte cap, never through a symbolic link and never blocking.
R cannot see a file's type, so it checks every entry before reading any, and an empty
entry does not verify: a FIFO or device reports size 0, and no file of a gate export is
empty. A hard link is a regular file, and its bytes are hashed like any other. To pass as
the baseline, a folder must be byte for byte the export that was approved. A baseline
that does not verify (missing, changed, wrong hash) is reported as such, and every row is
`new`. A bad baseline therefore means reviewing everything, never skipping something.

Rows are compared on decoded values, not bytes. Bytes vary with the arrow release, and
the R and Rust gates write different bytes. A row's key is its `dimension` cells. A row
whose key has one row in each export is `unchanged` if every other published cell is
equal, or else `changed`, naming the columns that differ. A key absent from the baseline
is `new`, and a key only the baseline holds is `removed`. A key on more than one row on
either side cannot be matched, so its rows are `new` and the baseline's are `removed`.

Equality is exact:
- doubles by value (`-0` equals `0`);
- null equals null (Arrow's validity);
- there is no tolerance band. A cell-key count is the same for the same persons and key
  epoch, and any other count is a different population.

A file whose decoded columns differ from the current schema's published columns (a
schema change) is `new`, with every row new. The file's `status` is `new`, `changed` or
`unchanged`.

```json
{
  "format": "reg-export-gate/review",
  "format_version": 2,
  "gate": { "implementation": "rust", "version": "0.9.0" },
  "receipt": "<SHA-256 of this export's receipt.json>",
  "baseline": {
    "receipt": "…", "verified": true, "same_schema": true, "same_policy": true
  },
  "files": [
    {
      "name": "statistics.parquet",
      "status": "changed",
      "new": [4],
      "changed": [{ "row": 2, "baseline_row": 2, "columns": ["value"] }],
      "removed": [7],
      "flags": [{ "row": 4, "code": "nested_sample" }]
    }
  ]
}
```

Rows are 1-based row numbers: `new` and `changed` number rows in this export, and
`removed` and `baseline_row` number rows in the baseline. `baseline` is null when none
was given. `same_schema` and `same_policy` compare the baseline receipt's hashes with
this run's, and are null when the baseline does not verify. `flags` are the pipeline's
review flags by row of this export ("Review flags"). The review holds no value, only
row numbers, schema column names, flag codes and hashes, so it is no more disclosive
than the report. The rendered review pairs it with the two exports to show values
("The rendered review").

The review JSON is the contract, so the comparison lives in the gate as one module
(`review.rs` in the Rust library, the "Review" section of `export_gate.R`), not in
project code. The MONA template's review copies read it, and the runner's review page
shows its rendering. The receipt stays a pure function of the export; the baseline is
recorded data-side, in the review.

Out of v1:
- Comparing against more than the one named baseline.
- A disclosure rule across exports. A changed statistic whose truth moved by a few
  persons (below the floor) can be differenced against the approved one. The review
  lists every changed cell for the reviewer, but no rule refuses it (maintainer,
  2026-12-03). The gate writes the N beside it, so that N is always perturbed, which
  protects the pair as it does nested samples ("N stays perturbed everywhere").

### Review flags

The pipeline can mark a published row as one to check with extra care, especially when
it changes (maintainer, 2026-12-09). The review shows it with a warning pill.

- **Shape.** `review_flag` is a role: a check-only `string` column, at most one per file,
  holding null or one code from the policy's closed `review_flags` list. A code outside
  the list is `review_flag_invalid` (structure); a schema with a `review_flag` column
  under a policy without `review_flags` is `policy_schema_mismatch`. There is no free
  text: a free-text flag would be a channel from the pipeline into the review that could
  carry values, and the review holds none.
- **Codes** of `aggregates-min10` (maintainer, 2026-12-09), each naming a reviewer check of this
  note: `small_group` (a figure on a group or a complement just above the floor),
  `nested_sample` (one of samples a few persons apart), `sensitive_outcome` (a special
  category of personal data: health, crime, ethnicity and the like), `few_clusters`
  (a clustered model on few clusters: below the floor, where the gate suppresses the
  cluster count and supplied inference but keeps the standard error, or a few dozen
  at most, where each cluster weighs much and the reviewer checks what a cluster is),
  `discrete_outcome` (a mean, a difference, a standard error or a resampling bound of a
  discrete outcome on a group of fewer than a few hundred) and `dominance` (a magnitude
  over units one of which may dominate). One code per row: a row at more than one risk
  takes the one whose check is most at stake (the template's order), since a list would
  make the column a set the review must compare.
- **Where it goes.** The gate checks the code and drops the column in the rewrite, like
  any check-only column: it is never exported, never in the receipt and not scanned by
  the backstop (its values are the policy's). The gate writes the flags into the review
  (`.diagnostics/export_gate_review.json`): per file,
  `"flags": [{ "row": 3, "code": "nested_sample" }]`, by row number of this export, whose
  key is the row's dimension cells. Flags never reach the agent: the review is the
  human's, the runner's agent API serves no review content, and on MONA the review stays
  in `.diagnostics/`.
- **On the review page.** The flags are not in the sealed export, so the runner keeps
  the gate-time review with the run (sealed with it, recorded by hash, never part of the
  package) and passes it to the renderer, which checks that it names the export's
  receipt. The render gives each row its `flag`; the page shows a pill, a stronger one
  when a flagged row is `changed` or `new` against the baseline, and a "flagged only"
  filter. A removed row has no flag: flags are this export's.
- **Column-level flags: not now.** A schema could mark a whole column as risky, but the
  default schema is the same for every project, so a column flag there would flag every
  project's values, and a project's own schema gets the same effect by flagging every
  row. Add one if a project schema needs it.

### The rendered review

The review JSON holds row numbers, not values, and the gate's Parquet reader is its own.
So the gate renders: `reg-export-gate review` (the crate's DESIGN.md) takes a sealed
export, its receipt hash, the schema, the run's gate-time review (for the flags) and
optionally a baseline export and its receipt hash, compares them as the review does, and
prints the review with each row's values, the suppressions and the flags. The runner
shows it and never reads Parquet itself. It is computed when the page is shown, so a
baseline that another approval has moved is compared afresh.

```json
{
  "format": "reg-export-gate/review-render",
  "format_version": 1,
  "gate": { "implementation": "rust", "version": "0.9.0" },
  "receipt": "<SHA-256 of the export's receipt.json>",
  "baseline": { "receipt": "…", "verified": true, "same_schema": true, "same_policy": true },
  "files": [
    {
      "name": "coefficients.parquet",
      "status": "changed",
      "suppressed": 3,
      "columns": [{ "name": "table", "type": "string", "role": "dimension" }],
      "rows": [
        { "status": "unchanged", "row": 1, "values": ["…"] },
        { "status": "changed", "row": 2, "baseline_row": 2, "columns": ["estimate"],
          "values": ["…"], "baseline_values": ["…"] },
        { "status": "new", "row": 3, "values": ["…"], "flag": "nested_sample",
          "suppressed": [{ "column": "estimate", "rule": "group_cell_too_small" }] },
        { "status": "removed", "baseline_row": 7, "baseline_values": ["…"] }
      ]
    }
  ]
}
```

- `baseline`, the file and row statuses, the row numbers and the changed columns are
  exactly what the review JSON gives for the same two exports: the render is the review
  plus values, from the same module.
- `suppressed` is the receipt's record: a file's count, and on each row its suppressed
  columns and rules, so the page tells the gate's nulls from the pipeline's.
- `flag` is the row's review flag from the gate-time review, absent when none.
- `columns` are the schema's published columns in order, with type and role. `rows`
  holds every row of the export in order, then the baseline's removed rows in theirs,
  so the page shows the whole export as well as the change. At the caps (100,000 rows a
  file) that is tens of MB of JSON a view; for the first trial project's exports, which
  are far smaller, it is accepted (`simplify:` one document a view; page by file and
  row range if a review page grows slow).
- A value is `null`, a JSON string of decimal digits for an `integer` (no reader loses
  an `int64`), a JSON number for a `double` (its shortest decimal that reads back to the
  same double; an infinity, which JSON has no number for, is the string `Infinity` or
  `-Infinity`), a string, a boolean, or a `date` as `YYYY-MM-DD`.

It never carries a true figure or a cell key. Its inputs are sealed exports, the gate's
rewrites, which hold no check-only column, and the gate-time review, which holds row
numbers and closed codes; it takes no staging folder. Its values are
what the export releases and what an earlier approval released.

## Output format

One Parquet file per schema file, readable from Rust, R and Python. Outputs are Parquet
only. On MONA they are written with the `arrow` R package. The `duckdb` R package is
also installed there, but DuckDB is a reader only: no `.duckdb` files are outputs.
Column types come from the schema; the gate writes each as one Arrow type ("The export
is a rewrite"). A suppressed cell is null, never zero or NaN.

## MONA mode

No standalone MONA system and no web UI. No agent runs on MONA and the Rust binary is
not run there; the R file is the only toolkit code on MONA. The toolkit ships one fixed,
version-pinned R file of check functions; project setup copies it into the project, and
the pipeline's last step calls it with the chosen schema and its policy. The
output-folder model is the same: the folder holds exactly the schema's files and
`receipt.json`, which appear only if the whole check passes. Logs, error messages and
diagnostics never go in output files; they go in `.diagnostics/` beside the folder. The
user reviews the folder, zips it and sends it out through MONA's export. MONA gains
most from the gate applying the control itself: a mock run that passes predicts a MONA
run that passes, so no round trip is spent on a small cell.

The Rust binary and the R file are two implementations of one check, an exception to
"one implementation per contract". One case corpus (schema and candidate folder →
expected export or refusal) runs against both, so their agreement is the oracle. The
binary is the reference; `EXPORT_GATE_VERSION` in the R file is its pin, in every
receipt: it names the binary version the R file imitates (0.9.0, the binary's own;
`crates/reg-export-gate/DESIGN.md`, "The R gate follows"). The R file may lag the
binary; the corpus marks a case with `gate_min`, and the R run skips a case past its
version.

### The R file

- **Base R (>= 4.2), jsonlite and arrow (>= 9.0.0).** SHA-256 comes from
  `tools::sha256sum` (R >= 4.5) or else the `digest` package. Both hash the bytes in
  memory.
- **UTF-8 whatever the native encoding.** MONA's R runs in code page 1252, not UTF-8
  (#2727). The file is ASCII; a schema, policy or receipt is read as bytes and parsed
  with its text marked UTF-8 (jsonlite converts unmarked text from the native encoding
  first, which would garble any non-ASCII text), and JSON is written from `enc2utf8()`.
- **It installs its own packages.** MONA has its own CRAN mirror and library path in R's
  options, and a batch server can lack the packages the user has elsewhere. So
  `export_gate()` first installs whichever of jsonlite, arrow (missing or below 9.0.0)
  and, without `tools::sha256sum`, digest is missing, with plain
  `install.packages(pkg)`: R's default library (`.libPaths()[1]`) and the configured
  repository. It never adds a library path (a project folder is likely NFS and does not
  belong on it), and installs only when the default library is writable and a CRAN
  mirror is set: otherwise `install.packages` would prompt for a personal library (which
  it prepends to `.libPaths()`) or a mirror, pausing the gate on a dialog. Without both,
  the researcher installs the package. Then it checks again, and a package still missing
  or too old refuses `setup` with the rule that names it (`jsonlite_missing`,
  `arrow_missing`, `arrow_too_old`, `sha256_missing`), before reading or deleting
  anything. No new rule: after an attempted install, these rules already mean "could not
  be installed", and a generic rule would lose the package's name, which a finding has
  no other slot for. Install warnings and errors are caught, so a failed install reports
  that rule rather than `internal_warning` or `internal_error`. A namespace already
  loaded below the floor cannot be replaced in the session (on Windows the DLL copy
  fails), so the gate does not try and refuses `arrow_too_old` at once. The researcher
  restarts R, runs `install.packages("arrow")` before anything loads arrow, and reruns
  the pipeline. The install runs in the call, after the path checks and before the prior
  export is cleared, not when the file is sourced: sourcing stays free of side effects,
  and a mistyped path refuses at once without a slow install. The extract runner
  (`reg_mona_runner/extract.R`) carries the same helper, since each file is uploaded to
  MONA alone.
- **Two names.** Sourcing defines `EXPORT_GATE_VERSION` and `export_gate()`; the helpers
  live in the function's closure, so the file does not clutter the pipeline's
  environment.
- **`export_gate(staging, output, schema, policy, baseline = NULL, baseline_receipt =
  NULL)`** returns `"pass"` invisibly, or signals an error of class
  `export_gate_refusal` with `$code`, so a refused gate fails the pipeline. The console
  shows the code and the findings (rules, files, columns). The
  `.diagnostics/` folder is `dirname(output)/.diagnostics`.
- **Each file is read once,** into memory (at most the byte cap plus one byte), and
  parsed from that raw vector, so no file handle stays open in staging. The structure
  order is the binary's: byte cap, footer row count, columns, then decoding and a
  recount.
- **Where R cannot match the binary.** Each is an edge no corpus case reaches:
  - arrow R restores types from the author's `ARROW:schema` entry and cannot skip it.
    The gate reads a dictionary (an R factor) as its value type, as the binary does;
    other hints are not undone, so a column hinted as, say, `duration` over a Parquet
    `int64` is `column_type` here and `integer` to the binary.
  - Only the footer's total row count is checked before decoding (arrow R exposes no
    per-row-group count); the recount after decoding catches a footer that understates.
  - No 64 MiB bound on decoded memory: arrow R gives no decoded size on arrow 9.
  - The rewrite's bytes differ from the binary's (arrow writes `ARROW:schema` and its
    own `created_by`), so a rewrite within a few hundred bytes of the 8 MiB cap can be
    `too_large` in one gate only.
  - The rewrite cap is checked on the files written into the new folder, so a folder
    that cannot be created is `export_not_writable` before `too_large`; the binary
    checks the rewrite in memory first.
  - Links in staging and in a review baseline go unseen on Windows (`Sys.readlink()`).
  - Integer truth rules compare in Arrow's `decimal128`, R's stand-in for `i128`,
    verified on arrow 26; arrow 9 has decimal arithmetic and comparison, untested
    here. The disclosure control also uses `min_element_wise` and `if_else`.
- **The export is written, then renamed.** The checked tables and the receipt go into a
  folder `.export-gate-<random>` (hidden on Unix only) the gate creates beside `output`,
  which one `file.rename()` turns into `output`; so only the output folder's parent must
  be writable, and the new folder is on its volume. On any failure the gate removes its
  own new folder whole. Staging is never moved or changed. The report and the review go
  the same way: a new file of a random name beside them, renamed over the entry, so a
  link planted at their name is replaced, never written through. Both are written or
  removed only where staging resolves and `.diagnostics` is not a link and lies neither
  in nor around staging or the output, the Rust gate's rule: so no report on
  `staging_missing`, as in Rust.
- **No values in output.** Rules, schema file and column names, positions and fixed
  details only. An unexpected R error is reported by its condition class, and an R
  warning refuses (`internal_warning`) rather than printing, since R and Arrow messages
  can quote a value.

## Private-server runner

The toolkit's runner, `reg-run` ([its design note](../crates/reg-run/DESIGN.md)), runs a
project's pipeline on a private research server that holds register data, with a human
review before anything is released. The binary's side (how the runner calls `check`, the
`review` renderer, the platforms) is in [the crate's
DESIGN.md](../crates/reg-export-gate/DESIGN.md).

The runner, not the pipeline, calls the gate. After a job has ended and all its
processes have exited, the runner runs `reg-export-gate check` on the server, with the
run's staging folder, a new output folder of its own for the run, and the schema and
policy files the server's configuration names. The project's committed `runner.toml`
pins those by name, version and SHA-256 (the policy by its own name, `aggregates-min10`
for the default); the runner compares the pins with the configured files before the job
starts, and refuses the run on a mismatch. The job never names the gate's files or
folders and never sees the output. That makes the check the guard. The rest is the
runner's:

- **Sealing.** The runner records the SHA-256 of the gate's `receipt.json` when the gate
  passes. Review, approval and release refer to that hash, and the released package is
  built only from the receipt and the files it lists, each verified against it on the
  server before it is shown or served. The bytes released are the bytes reviewed.
- **The approval record.** The runner keeps every approved package; the agent fetches
  one through the runner's API and checks it against the receipt and the approved hash.
  Nothing is written to a folder an agent can read.
- **The baseline is the job's latest approved release on the run's branch, else on
  `main`**, from the runner's approval records (the MONA template keeps its
  `src/approved.txt`).
- **Check-only schemas work on the server.** The runner's one `check` reads staging, so
  the `aggregates` default, whose every count and statistic rests on check-only truths,
  runs there as on MONA.

The trust boundaries stay: the agent receives a status code, and an approved package
only after a human approves it. The report, the review and the rendered review are the
human's, on the server or in the runner's review page.

## Case corpus

`tests/cases/<case>/case.json`, one behavior per case, run by hand through
`tests/testthat/` (neither the gate nor CI runs it; with `REG_EXPORT_GATE` naming a
`reg-export-gate` binary it runs each case through both gates) and by the Rust crate's
`corpus` test. It is data: every expectation is in the JSON.

- `description`: the behavior, and so the regression that breaks it.
- `schema`, `policy`: paths relative to the case folder, or null for "not given". The
  shipped pair is `../../../schemas/aggregates.schema.json` and
  `../../../schemas/aggregates-min10.policy.json`; cases that need only some valid
  pair use the corpus pair in `pass-minimal/` (`schema.json`, `policy.json`: persons
  by year and group, a mean by year, the shipped p-table, a floor of 10 and 4 digits);
  a setup case carries its own beside `case.json`.
- `candidate`: the staging folder, by file name. A Parquet file is
  `{"columns": [{"name", "type", "values", "metadata"}], "metadata": {...}, "inner_bytes": "..."}`
  with Arrow types `int32`, `int64`, `double`, `string`, `bool`, JSON `null` for a null
  cell and `"NaN"` for NaN in a `double` column. In a `double` column, `"0x"` and 16 hex
  digits is the value with exactly those IEEE 754 bits (high byte first), except
  `0x8000000000000000` (-0), which is int64's NA and becomes a null. The optional
  `metadata` are the column's and the file's key-value metadata; `inner_bytes` is text
  spliced in just before the footer, where readers skip it. A column's optional `repeat`
  is how many times its `values` follow one another. Other entries are
  `{"text": "...", "repeat": n}` (raw bytes, `repeat` optional) or `{"folder": true}`.
- `output_before`: the output folder before the run, in the same form (optional).
- `baseline` (optional): an approved export to review against,
  `{"candidate": {...}, "schema", "policy", "tamper"}`. The runner first passes its
  `candidate` through the same gate (under its own `schema` and `policy`, paths
  relative to the case folder, else the case's) into a folder beside the output, then
  names that folder and its receipt's hash as the case run's baseline. The hash is the
  gate's own: R and Rust write different bytes. `tamper` names a file that gets one
  byte more after that run, so the baseline no longer verifies. The two runs share the
  diagnostics folder, so a refused case also shows that no earlier review is left.
- `gate_min` (optional): the oldest gate version that implements the behavior the case
  pins. The Rust runner fails a case whose `gate_min` is above its own version, since the
  reference implements every case. The R runner skips it while `gate_min` is above
  `EXPORT_GATE_VERSION`, naming the version needed, and runs it once the R file catches
  up. A binary named by `REG_EXPORT_GATE` must be at least every case's `gate_min`.
- `sentinels` (optional): distinctive true values the case's check-only columns hold
  (for example 7340033). They are asserted absent from the report and from every file
  the gate wrote, both as decimal text and as little-endian `int64` bytes. Small truths
  such as 4 appear in any file by chance, so only distinctive values can be checked
  this way.
- `expect`: `{"result": "pass"}`, or
  `{"result": "refused", "code", "findings": [{"file", "column", "position", "rule"}]}`
  (an absent key is null) with `"output": "unchanged"` when the output folder is not the
  gate's to clear. A pass may also give `"export": {file: {column: [values]}}`, the
  published values of the gate-written and rounded columns (a JSON integer or number,
  `"0x"` and 16 hex digits for a double by its bits, or null); `"suppressed": {file:
  [{"column", "rule", "rows"}]}`, the receipt's record (none for a file not given); and
  `"review": {"baseline": {"verified", "same_schema", "same_policy"}, "files": [...]}`,
  the review less what differs by gate (the hashes, the implementation), each file's
  `flags` empty unless given. Both `export` and `suppressed` compare as values, so one
  expectation holds for both gates.

Every case asserts that the report holds no string value, no metadata or inner bytes,
and no file or column name the schema does not declare, and that staging is left as it
was. A refusal asserts the code, the exact findings, no export and no review. A pass
asserts the output folder holding exactly the schema's files and `receipt.json`, no
key-value metadata and none of the candidate's metadata or inner bytes in the exported
files, the receipt's hashes recomputed from the files as they landed, and a second run
writing the same receipt. It also asserts the published values (`expect.export`), the
suppressions (`expect.suppressed`) and the review: its `expect.review`, or, without
one, no baseline and every row of every file `new` and unflagged; the receipt it names
is the export's. The Rust
runner also holds the report, the receipt, the review and the binary's stdout to their
goldens exactly (no field beyond those the format names), and checks that each exported
file decodes to exactly the schema's published columns. The rendered review is Rust
only, so its golden is the crate's (`tests/review/`).

## Out of scope

- Mock data generation (metadata-only, from a `project_data.json`): `reg-mock`
  (`crates/reg-mock/DESIGN.md`).
- Changes to the MONA extract runner.
- Carrying code into the data side (the first stop of the education-returns flow): the
  runner's.
- A disclosure rule across exports (differencing a changed figure against an approved
  one); the review only lists the change ("Review"). The perturbed N protects such a pair
  as it does nested samples ("N stays perturbed everywhere").
- Signing the receipt.

## Future direction

The agent may later run code on the data and see a strictly limited subset of error
messages, so it can iterate without a human relaying failures. Not in v1; the v1 agent
sees only the refusal category code. Any such subset needs its own design for what it
may reveal.

A sample-sketch check, only if an exact N is ever published. Perturbed N protects nested
samples because a reader cannot tell how many persons two samples differ by. Were an
exact N needed, the gate could check that difference itself: the pipeline writes, as a
check-only column per row, a set sketch of the sample's record keys (an invertible Bloom
lookup table), and the gate subtracts two rows' sketches to find two published samples
that differ by fewer than the floor in actual persons, not in N. Not built, and not
needed while N is perturbed.
