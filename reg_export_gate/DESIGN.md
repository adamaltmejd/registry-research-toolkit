# Design: the export gate (`reg_export_gate`)

The export gate is the toolkit's disclosure checker and transfer. It is the only path by
which results computed on microdata reach an agent. It fills the checker slot of the
plugin's project template, which treats the disclosure checker as an external
executable it consumes. The domain invariant holds throughout: PII never leaves the data
side, only aggregate statistics do, and disclosure control is a load-bearing guard.

The MONA check (`export_gate.R`), its schemas and policies and the case corpus are
built, and so is the Rust binary,
[`crates/reg-export-gate`](../crates/reg-export-gate/DESIGN.md) (#1803), the reference
the R check imitates. Trial steps for MONA are in [README.md](README.md).

## Components

- **`reg-export-gate`.** One Rust binary, in a crate of the same name in `crates/`,
  released as an asset of each `reg_meta/v*` release. It runs the whole disclosure check
  (`check`), and, when the human has reviewed the checked output, re-derives it and
  delivers the approved bytes to the agent VM (`export`). An agent calls it; it never
  reimplements it. On a private server the runner calls it instead, and `export` goes
  ("Private-server runner"). The name says what it does: the check is disclosure control
  on aggregates, not only PII detection, so "pii" is avoided.
- **Schemas and policy.** Fixed, versioned JSON files supplied by the toolkit, each with
  a policy file beside it, in `schemas/`. Choosing or adding a schema is a deliberate
  user configuration step. An agent never writes or edits a schema or a policy.
- **MONA check file.** `export_gate.R`: one fixed, version-pinned R file of check
  functions that runs in MONA's R environment (see "MONA mode").

## Trust boundaries

Three parties, which may share one host; on a shared host the same separation holds
between the agent's environment and the gate:

- **Agent VM.** Code, mock data and approved aggregates only. It never sees unreviewed
  output, check reports (beyond the refusal category code) or logs.
- **Data VM.** Microdata, the pipeline and `reg-export-gate`.
- **Human.** Reviews the checked output on the data side and runs
  `reg-export-gate export`, naming the receipt they reviewed.

v1 has no review UI (maintainer, 2026-11-04): the reviewer inspects a copy of the output
folder with any tool. `export` writes the approved bytes one way to a shared folder that
the agent VM sees read-only; the separation of the VMs is enforced by the VM network
setup, not by instructions to the agent. The procedure and its checks are in [the
crate's DESIGN.md](../crates/reg-export-gate/DESIGN.md), "Export and delivery". The gate
records the SHA-256 of each file it writes and verifies it on delivery. A changed byte
voids the approval and needs a new check.

Server mode and `export` are replaced by the runner's flow in gate 0.9.0 ("Private-server
runner"); this section describes them until then. 0.9.0 also moves disclosure control
into the gate: the pipeline supplies true figures and cell keys, and the gate writes the
published counts, suppresses and rounds; it derives nothing. The pipeline still sits
inside the data side with the microdata; what crosses to the human, and after approval
to the agent, is only what the gate wrote.

The prior art is the education-returns `server.sh` (adamaltmejd/education-returns#18).
It stops three times: before code reaches the data server, before checked output is
transferred, and before results are published to git. It stages output with SHA-256
checksums. The gate takes over the second stop. Carrying code into the data VM (the
first stop) is out of scope for v1.

## Schemas

A schema is a JSON file that declares exactly the files an export may hold. Per file:
its name, its columns, each column's type and its role. JSON is readable from Rust and,
on MONA, from R through jsonlite, which the extract runner already uses.

Thresholds are not in the schema. A separate policy file beside the schema holds the
disclosure rules, such as the smallest count allowed. The schema says what each column
is (a count of persons, a statistic resting on a count); the policy says how strict the
rules on those roles are. The schema stays fixed while an institution's thresholds
change. Every disclosure parameter is the project's to set: the toolkit ships motivated
defaults, each citing published best practice (the ESSnet and SDAP handbooks, SCB,
ONS), never an ad hoc choice, and a project may replace any of them with its own
reviewed schema and policy (maintainer, 2026-11-17). The schema in force is identified by
name, version and content hash, and every check records them.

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
configuration, outside any repo the agent can write. A policy change loosens or tightens
disclosure, so it is a human, reviewed step.

### Schema format (`format_version` 1)

Every object is closed: an unknown key is a setup refusal.

```json
{
  "format": "reg-export-gate/schema",
  "format_version": 1,
  "name": "trial",
  "version": 1,
  "description": "optional",
  "files": [
    {
      "name": "summary_by_year.parquet",
      "description": "optional",
      "columns": [
        { "name": "year", "type": "integer", "role": "dimension" },
        { "name": "n_persons", "type": "integer", "role": "person_count" },
        { "name": "mean_value", "type": "double", "role": "statistic", "support": "n_persons" }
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
  disclosure concern, and R writes `int32`), `double` → `double`, `string` → `string` or
  `large_string`, `boolean` → `bool`, `date` → `date32[day]`.
- `role` is one of `dimension` (a key: year, region, group), `count`, `person_count` and
  `statistic`. A count of either kind has type `integer`. A `statistic` names in
  `support` the count or person count in its own file that it rests on; no other role
  has `support`.

`count` and `person_count` are separate roles so a later policy can treat them
differently (a person count is the unit disclosure control protects); the format-1
policy applies one minimum to both.

#### Check-only columns (gate 0.5.0; `group` 0.6.0)

Some disclosure rules need figures the export does not hold: the true number of persons
behind a perturbed count, or the true numerator of a share. A schema declares them as
**check-only** columns: present in staging, read by the disclosure rules, never
exported. The R gate reads them from 0.6.0, ported when the aggregates default needed
them on MONA (maintainer, 2026-11-15: R follows when a MONA project needs these rules).

```json
{ "name": "units_true", "type": "integer", "role": "check_only" },
{ "name": "k_true", "type": "integer", "role": "check_only" },
{ "name": "n_true", "type": "integer", "role": "check_only" },
{ "name": "n_rows", "type": "integer", "role": "count", "units": "units_true" },
{ "name": "n_persons", "type": "integer", "role": "person_count",
  "units": "units_true", "perturbation": 2 },
{ "name": "share", "type": "double", "role": "share", "support": "n_rows",
  "numerator": "k_true", "denominator": "n_true" },
{ "name": "p10", "type": "double", "role": "statistic", "support": "n_rows",
  "min_support": 10 }
```

- `check_only` is a role. Its type is `integer`, it has no floor of its own (true
  values below the minimum are the point), it is not scanned by the backstop and never
  exported, and some column in its file must reference it.
- `units`, on a `count` or `person_count`, names a check-only column. It holds the true
  number of units behind the cell: persons in a table of persons, otherwise the true
  count itself (rows, keys). A null there beside a non-null count is refused, so a
  check-only column the caller forgot cannot pass as "not applicable".
- `perturbation`, on a `person_count` that names `units`, is the most its published
  figure may differ from those units (default 0). It is allowed only there, where the
  units are the count's own truth. A `count` (of rows or keys) in a table of persons
  has persons as its units, a different quantity from the count, so no bound is
  defined for it: the gate does not compare a published `count` with its units at
  all. In a table without persons, the units hold the true count itself.
- `support` may now also name a check-only column.
- `share` is a role: a `double` statistic that is a proportion of two true counts. Its
  `numerator` and `denominator` are both required and both name check-only columns.
- `min_support`, on a `statistic` or `share`, raises the policy's
  `statistic_min_support` for that column. It must exceed the policy's value when the
  policy has one (`policy_schema_mismatch`), so a schema can never appear to lower the
  policy.
- `group` (gate 0.6.0), on a `statistic`, names a check-only column: the true units the
  statistic's value describes within its support's truth. For a regression term: for a
  dummy (a factor level, an interaction of dummies), the persons with value 1; for the
  intercept, the persons at the reference level of every categorical regressor (the
  whole sample if there is none); for a continuous term, the whole sample. The
  intercept is the reference group's mean, and a dummy's coefficient is the difference
  of its group's mean from it, so each group, and what is left beside it, must be large
  enough to be a cell (maintainer, 2026-11-17; the SDC Outputs handbook [O],
  "Regressions", p. 67, lists a regression on a single unit, sequential regressions whose
  samples differ by a few observations, and a model of only categorical variables as
  the disclosive cases). The support must have a truth (a check-only support, or a
  count with `units`). The gate cannot tell a dummy from a continuous term; a group set
  to the whole sample passes, and the reviewer checks what it means. A cell made by
  combining terms (a level of A outside an A × B interaction) is no term's group and is
  not checked either.

The rules are in "The check" below. The format version stays 1: these are additions,
and a gate that predates them refuses them (`schema_invalid`, `policy_invalid`).

### Policy format (`format_version` 1)

```json
{
  "format": "reg-export-gate/policy",
  "format_version": 1,
  "name": "trial-min5",
  "version": 1,
  "description": "optional",
  "schema": { "name": "trial", "version": 1 },
  "min_cell_count": 5,
  "statistic_min_support": 50,
  "statistic_significant_digits": 3
}
```

The policy names the schema name and version it was written for; any other pairing is
refused. `min_cell_count` is a positive integer. Two fields are optional, and without
one its rule does not apply:

- `statistic_min_support`, a positive integer: a non-null `statistic` rests on a support
  count of at least this.
- `statistic_significant_digits`, an integer from 1 to 17: a non-null `double` statistic
  is exactly the double nearest its own decimal rendering with that many significant
  digits (C's `%.*e`, read back by a correctly rounded parser). An unrounded double
  carries 64 bits the other rules leave free; 3 digits leave about 10. R's own parser
  (`as.numeric`) is not correctly rounded at extreme exponents, so the R gate reads the
  rendering back through jsonlite (C `strtod`); the corpus pins two such values.
- `count_units_required`, a boolean (gate 0.5.0): every `count` and `person_count`
  names its `units`, or setup refuses (`units_required`, located by file and column). A
  statistic's or share's support is then a count with units or a check-only column, so
  every statistic is tested on its truth, and a share's numerator and denominator are
  required by its role. The mandate covers counts only. A share declared as a plain
  `statistic`, or a non-median decile without `min_support`, still passes. The gate
  cannot tell what a column means; the human review covers it.

A gate that predates a field refuses a policy naming it (`policy_invalid`), so an older
gate fails closed.

The shipped files:

- `schemas/trial.schema.json` and `schemas/trial.policy.json` (minimum 5), for the first
  MONA trial.
- `schemas/mock-stats.schema.json` and `schemas/mock-stats.policy.json`, the marginal
  statistics for local mock data: unit counts and deciles of the delivered files, by
  year, age range and sex, to be written by a `mock_stats.R` scaffold that is not yet
  built. The policy is minimum 5, statistics on at least 50 units (5 per decile
  group) and 3 significant digits. The scaffold perturbs every count with the cell key
  method; the gate cannot verify noise, which is why it still checks the minimum of 5 on
  these counts: a waived floor would let raw small counts pass under the mock-stats name
  (maintainer, 2026-11-05). `n_rows` (rows per cell) is a `statistic` resting on
  `n_units`, not a count: the scaffold perturbs it as a magnitude (cell key method on
  the sum of each unit's rows, δ = 0.1, maintainer, 2026-11-05), so it is not a whole
  number. Its protection is the 50 units it rests on and its 3 digits; a small value
  over 50 units is not a small cell.
- `schemas/aggregates.schema.json` and `schemas/aggregates.policy.json`
  (version 2), the toolkit's default for a real project's aggregate results
  (maintainer, 2026-11-17), in long form so one schema fits any project. A project
  may replace it with its own. Its schema sets `min_support` 10 on the median,
  so a project policy pairing with it must keep `statistic_min_support` below 10
  (`policy_schema_mismatch`), or use its own schema. A file the project does not use
  is written with zero rows. Gate 0.6.0, so the R gate on MONA runs it. Gate 0.9.0
  replaces it with version 3, which reverses three of the choices below (a floor of
  10, not 5; counts perturbed by the gate, not the pipeline; small cells suppressed
  and doubles rounded by the gate, not refused). The same gate deletes the `trial`
  and `mock-stats` pairs, so `aggregates` is the only shipped pair: "Private-server
  runner", "The gate applies the disclosure control". Each choice of version 2 and its
  source:
  - **One floor of 5** for every published count and every statistic's true support
    (`min_cell_count` 5; a check-only support's minimum is that floor). SCB's handbook
    on disclosure control [S] sets thresholds of 3, 5 or 10 (ch. 5.1–5.3), and the SDC
    Outputs handbook [O] gives 3 to 30 (p. 23); the maintainer ruled 5, as SCB uses
    (2026-11-05, 2026-11-17).
  - **Counts are perturbed by the pipeline with the cell key method**:
    per-record keys from a secret key file that stays on MONA, an explicit key epoch,
    and the p-table D = 5, V = 6.5, js = 4 (maintainer, 2026-11-05, for mock-stats; the
    same for this default, 2026-11-17). SCB has used the method for its own published
    statistics since 2022 [S]; using it for research output is the maintainer's ruling.
    Its noise is unbiased, it never publishes 1–4 (a true 1–4 is published as 0 or as 5
    or more) and it gives a cell with one person more an
    unrelated cell key, so differencing two tables does not recover a person. The one
    suppression is primary, by the truth (next point): a published count rests on at
    least 5 true persons. The margins stay perturbed, so differencing a total against
    its visible cells recovers a null only to within the noise; that is why there is no
    secondary-suppression rule and no count rounding. The toolkit ships
    the method as `cell_key.R` in the plugin's `project-setup` skill
    (`scripts/`); the mock-stats plan's `mock_stats.R` scaffold is unbuilt.
  - **One count, bounded by its truth** (#2723). Every file publishes one count,
    `n_persons`, a `person_count` with `units` `n_true` and `perturbation` 5 (D), and
    the policy sets `count_units_required`, so the gate tests every published count
    against its true persons: within 5 of them (`count_perturbation_exceeded`) and on
    at least 5 (`count_units_too_small`). A true 1–4 that the p-table publishes as 5
    or more is therefore nulled by `ck_perturb()` as well, so a null stands for a true
    1–4 or a perturbed 0 (a true 5 one time in six), and a non-null count for at least 5
    true persons. The gate cannot verify noise, so it
    keeps the floor of 5 on the published counts too. There is no plain `count`: a
    count of rows (`n_obs`, person-years) beside `n_persons` has persons as its units,
    a different quantity, so no bound holds it, and in a person-level model it equals
    the true persons and undoes their noise. A reader needs the perturbed persons, not
    the rows; a project that must publish rows perturbs them and writes its own schema.
    The gate does not refuse a count equal to its truth: a cell of 10 or more persons
    draws no noise one time in seven (14%), a cell of 5 to 8 more often, so a rule
    refusing a file whose counts all equal their truths would refuse a correct one-row
    table about one time in seven or more. That a count was perturbed at all rests on
    the pipeline (`ck_perturb()`) and the reviewer, and so does a count written as a
    statistic: `statistics.parquet` takes any value under a free `statistic` key, so
    a row `n_obs` holding an exact count passes the gate (see "Known limits").
  - **Every statistic rests on a check-only true count** (`n_true`), never only on the
    published, perturbed `n_persons`: a published 5 can rest on one true person, and a
    mean is not perturbed. So a mean needs 5 true persons.
  - **Quantiles are fixed columns** (p10, p25, p50, p75, p90) with a `min_support` of 5
    divided by the smaller tail (50, 20, 10, 20, 50): at least 5 persons on each side,
    so no quantile is one person's value. That is the floor of 5 per group, as ruled for
    the mock-stats deciles (2026-11-05). [O] (p. 35) asks for at least the threshold
    behind each percentile, and its box-plot rule (p. 41) asks that the quartiles and
    median not be single observations. A free quantile key would admit p99, a minimum
    or a maximum on 5 persons, which [O] treats as one person's value (p. 32).
  - **Regression terms** carry their check-only `group` (above), so a dummy or an
    intercept that describes 1–4 true persons, or leaves 1–4 beside it, refuses. [O]
    releases regression results by default (p. 68) and lists three disclosive cases
    (p. 67); the group rule covers the categorical one. Its rule of thumb (p. 68), a
    check of the degrees of freedom and of sequential regressions whose counts of
    observations differ by less than the threshold, is the reviewer's.
  - **Shares are counts**: one `counts.parquet` row per outcome category, each a
    perturbed cell under the floor, never a ratio. A ratio computed from true counts
    beside perturbed ones would undo the noise, and the reader can divide.
  - **4 significant digits** for every double statistic (maintainer, 2026-11-17, for
    coefficients and standard errors; the digits field is the policy's, so it covers
    means and quantiles too). [O] recommends rounding percentile values (p. 35).
  - **Known limits.** No dominance rule: a magnitude statistic over firms (a mean
    turnover, a total) is not protected against one firm dominating it, so the
    reviewer checks it ([O] p. 24 calls dominance more of a concern for business
    statistics; maintainer, 2026-11-17: skipped for now). Free string keys (`table`,
    `group_1` to `group_3`, `statistic`, `variable`, `model`, `term`) are an open
    channel that the backstop and the reviewer cover; a count published as a
    `statistics.parquet` value (an exact `n_obs`) is one such use, and the reviewer
    refuses it. Server-mode `export` refuses
    check-only schemas, so this default delivers through MONA's own export only (until the
    runner, "Private-server runner").

  Sources: [S] SCB, *Handbok i statistisk röjandekontroll* (2015, updated 2018),
  <https://www.scb.se/contentassets/0cd92207266d40eb8829244d51d90b94/handbok_i_statistisk_rojandekontroll_2015_uppdaterad_2018.pdf>,
  and *Utveckling av röjandeskyddet* (the cell key method from 2022),
  <https://www.scb.se/dokumentation/statistikomraden-under-forandring/utveckling-av-rojandeskyddet/>;
  [O] Griffiths et al., *Handbook on Statistical Disclosure Control for Outputs*, v2.0
  (Safe Data Access Professionals, July 2024), <https://securedatagroup.org/sdc-handbook/>.
  [P] the `ptable` R package (Destatis), which builds the p-table from D, V and js,
  <https://cran.r-project.org/web/packages/ptable/vignettes/introduction.html>.

## The check

The check runs as the pipeline's last step, over the complete candidate output in a
staging directory. A partial run is never checked, so it cannot become a releasable
output. In order:

1. **Inventory.** The staging directory holds exactly the schema's files: none missing,
   none extra, no links, folders or hidden files, and no `receipt.json`.
2. **Structure.** Each file is at most 8 MiB and 100,000 rows, and so is its rewrite,
   which is uncompressed (`too_large`; maintainer, 2026-11-04), so a small compressed
   file cannot become a large table, is readable Parquet, and its columns are the
   schema's columns in the schema's order, each of an accepted type.
3. **Disclosure.** Each file passes the policy's rules: every non-null `count` and
   `person_count` is at least `min_cell_count`, and a `statistic` is null wherever its
   `support` is null. Null is the suppression marker, so a zero count is refused like
   any other count below the minimum. No `double` column holds NaN, whatever its role:
   NaN is not null, and its payload bits (about 51) survive Parquet and the rewrite, so
   a cell that looks suppressed could carry a value. A suppressed statistic is a true
   null. The rule covers every double rather than only statistics beside a suppressed
   count, because the channel is the same in a dimension or an unsuppressed row, and an
   aggregate has no legitimate NaN to lose. Null-ness is Arrow's validity, which is what
   the rewrite writes: a NaN beside a suppressed count is a value, so its statistic is
   also `unsupported_statistic`. R reads some valid Arrow values as `NA` (a NaN whose
   low 32-bit word is 1954, R's `NA_real_` pattern with room for 21 free payload bits;
   `int32` `INT_MIN`; the `int64` NA sentinel), so both gates read validity from Arrow,
   the R gate through Arrow compute functions, never R's conversion: that NaN is
   `nan_value`, a sentinel count is `min_cell_count`, and a sentinel in an integer
   dimension is an ordinary value. Under a policy with the optional fields, a non-null
   `statistic` resting on a support below `statistic_min_support` is
   `statistic_support_too_small`, and a `double` statistic not rounded to
   `statistic_significant_digits` is `statistic_not_rounded`. Its `detail` is
   `one_ulp` when a refused value is one unit in the last place from its rounding: most
   likely a rounding computed in another precision (`signif()` in 80-bit long double, say),
   though a value never rounded can land there too (#2759).

   With check-only columns, the rules also test the truth:
   - A non-null count whose `units` is null is `unsupported_count`. Units below
     `min_cell_count` are `count_units_too_small`. A person count further than its
     `perturbation` from its units is `count_perturbation_exceeded`.
   - A statistic's truth is the units of its support, or the support itself when that
     is check-only. A non-null statistic whose truth is null is
     `unsupported_statistic`. Its minimum is the largest of `statistic_min_support`, its
     own `min_support` and, when its support is check-only, `min_cell_count` (a
     published support has that floor as a count; a check-only one has no other), and it applies to the published support and to the truth:
     either below it is `statistic_support_too_small`.
   - A non-null share with a null numerator or denominator is `unsupported_share`.
     Either its numerator `k` or its complement `n − k` in `1..min_cell_count − 1`, or
     negative, is `share_cell_too_small`. A share of 0 or 1 singles no one out and
     passes.
   - A non-null statistic with a `group` whose value is null is
     `unsupported_statistic`. The group `k` or its complement `n − k` within the
     support's truth `n`, in `1..min_cell_count − 1` or negative, is
     `group_cell_too_small` (gate 0.6.0). Zero singles out no one and passes.
   - Integer rules compare exactly, with no wrap (the Rust gate uses `i128`, the R gate
     Arrow's `decimal128`).

   The published floors stay: a published count below `min_cell_count`, or a published
   support below the minimum, refuses even when its truth passes, since a count below 5
   is never published (maintainer, 2026-11-05). This matches a caller that perturbs and
   then nulls what falls below the floor. No rule refuses a published figure for
   differing from its truth within the declared perturbation.
4. **Backstop scan.** Every value is scanned for personnummer and samordningsnummer
   shapes (10 or 12 digits, optional `-` or `+`, a valid month and day or day + 60, not
   inside a longer digit run): strings as written, integers in full, dates as their day
   number, and doubles by their whole-number part (an identifier stored as a number is
   whole; the digits of a fraction would match by chance). This is a backstop only: a
   pattern scan cannot establish safety (#20), and a misclassified column can pass a
   count threshold (#17). Organisationsnummer share the shape and also match. Key-value
   metadata is not scanned: the gate never exports it (below). Check-only columns are
   not scanned either, for the same reason.

Setup stops at its first finding; each of the four steps collects every finding over all
files, and the check stops at the first step with a finding. On any refusal the output
folder holds nothing. The output folder is data-side: its files are checked but not yet
approved, and only the human's `export` delivers them to the agent VM. Refusals have
stable codes by category: setup, inventory, structure, disclosure, backstop, and
delivery integrity (a hash mismatch; binary only). Reports, logs and diagnostics stay on
the data side and never enter the output folder.

A finding names the rule and locates it, never by a value.
A file or column the schema declares is named, since the name comes from the fixed
schema. A file or column it does not declare (an extra or hidden file, a folder, an
extra column) is located by its 1-based `position` instead: its name is the author's and
can itself be a value (a wide pivot makes values into column names). A staging position
counts the folder's entries sorted by bytes, not by the locale; a column position counts
the file's columns as written.

### The export is a rewrite

The gate never exports the author's bytes. Only when every file passes does it write
each checked table afresh, from the decoded data: new arrays of one Arrow type per
schema type (`integer` → `int64`, `double` → `double`, `string` → `string`, `boolean` →
`bool`, `date` → `date32[day]`), in the schema's column order, with no schema or field
key-value metadata. Check-only columns are dropped here and only here. The rules read
them from the decoded tables, and the true figures reach no exported file, so they also
reach no receipt hash. Findings never carry them either, since a finding names a rule,
a schema file and the published column, never a value. It writes these files and `receipt.json` into a new folder beside
the output folder (same volume), then renames that folder to the output folder, so the
files and the receipt appear together. Staging is left as it was and is never exported.

So whatever a Parquet file can carry beside its values never leaves: bytes between
column chunks and the footer that readers skip, file and column metadata (free text, R
attributes), dictionary, page and row-group layout. A file changed or added in staging
after the check is not exported either, since only what the gate read and checked is
written. Links in staging are refused where R can see them (`Sys.readlink()` does not on
Windows); the rewrite is what guarantees that only checked data leaves.

From gate 0.9.0 the rewrite also changes values ("Private-server runner", "The gate
applies the disclosure control"). The gate writes each published count from its truth
and cell key, nulls what falls below the floor, and rounds every double statistic. The
check is then a rewriting step: what the human reviews and the agent receives is
computed by the gate, not only checked by it. It stays deterministic: the noise is a
function of the truth, the key and the policy's p-table, so the same staging writes the
same bytes, and the receipt's byte identity holds as before.

Only checked data leaving is not only aggregates leaving. A double that is not
suppressed carries 64 bits the check does not constrain, and row order and the values of
a string dimension are open channels too. These are inherent to a threshold-only policy
and outside what the gate checks; the human review covers them.

Every write option that affects bytes is pinned (no compression, no dictionary, no
statistics, Parquet 2.4, one row group per 1,048,576 rows), so the same data writes the
same bytes under one arrow release, whatever file it came from. Two entries remain that
arrow always writes and the gate cannot turn off: `ARROW:schema`, the Arrow schema the
gate built, and the `created_by` string naming the arrow version. Neither holds anything
of the author's; the version string means byte identity holds per arrow release, not
across releases.

A failed check tells the agent only the refusal category code. Each export is checked
alone: the review ("Review") lists what changed since an approved export for the human,
but no rule tests one export against another. The format-1 policy has no secondary
suppression, dominance rule or check across files (a suppressed cell recoverable from a
margin in another file passes). A policy that perturbs counts with the cell key method,
as the aggregates default does, needs no secondary suppression; the human review covers
dominance and, under a policy that suppresses, recovery across files.

### Refusal codes and rules

The code is the category; the rule locates the finding. Both are stable.

- `setup`: `staging_missing`, `output_parent_missing`, `paths_overlap`,
  `output_not_gate_export`, `output_not_removable`, `schema_unreadable`,
  `schema_invalid`, `schema_version`, `schema_reserved_name`, `policy_missing`,
  `policy_unreadable`, `policy_invalid`, `policy_version`, `policy_schema_mismatch`,
  `units_required`, `export_not_writable`, `move_failed`, `internal_error` (Rust: an IO
  or writer failure, reported without its message). In the Rust gate's server mode
  only: `config_missing`, `config_invalid`, `config_writable`
  (`crates/reg-export-gate/DESIGN.md`, "Server mode"), and in its `export` only,
  `check_only_unsupported`. In the R gate only: `jsonlite_missing`, `arrow_missing`,
  `arrow_too_old`, `sha256_missing`, `internal_warning`,
  `internal_error:<R condition class>`, and from 0.7.0 `baseline_invalid` (the Rust
  binary: a usage error).
- `inventory`: `missing_file`, `extra_file`, `hidden_file`, `not_a_file`,
  `reserved_name`.
- `structure`: `unreadable`, `too_large`, `missing_column`, `extra_column`,
  `column_order`, `column_type`.
- `disclosure`: `nan_value`, `min_cell_count`, `unsupported_statistic`,
  `statistic_support_too_small`, `statistic_not_rounded`, and from gate 0.5.0
  `unsupported_count`, `count_units_too_small`, `count_perturbation_exceeded`,
  `unsupported_share`, `share_cell_too_small`, and from 0.6.0 `group_cell_too_small`.
- `backstop`: `identifier_pattern`.
- `delivery` (the Rust gate's `export` only): `receipt_mismatch`,
  `destination_writable`, `hash_mismatch` (`crates/reg-export-gate/DESIGN.md`, "Export
  and delivery").

Gate 0.9.0 changes the list ("Private-server runner", and the crate's DESIGN.md,
"Planned: the runner's gate"). No category and no exit code goes, so the runner's
`gate_refused:<category>` mapping holds.

- `statistic_not_rounded` goes: the gate rounds.
- `cell_key_invalid`, `truth_invalid`, `design_invalid` and `review_flag_invalid` join
  `structure`. A negative truth, or a group above its total, was a `disclosure` refusal
  (`group_cell_too_small`) and is now `truth_invalid`, so its runner status moves from
  `gate_refused:disclosure` to `gate_refused:structure`, deliberately: it is a bug in
  the evidence, not an unsafe figure.
- The value-dependent rules (`count_units_too_small`, `statistic_support_too_small`,
  `group_cell_too_small`, and the new `residual_df_too_small` and
  `cluster_count_too_small`) suppress and pass; they never refuse. They stay rule names,
  in the receipt's record of suppressions, not refusal codes. Every policy has a cell
  key, so there is no policy under which they refuse.
- What existed only for pipeline-written counts goes ("One method"): `min_cell_count` as
  a refusal (no published count is the pipeline's), `unsupported_count` (a null truth
  publishes a null count), `count_perturbation_exceeded`, and the `share` role with
  `unsupported_share` and `share_cell_too_small`. `units_required` stays and always
  applies.
- `disclosure` keeps `nan_value` and `unsupported_statistic`.
- `receipt_schema_mismatch` joins `setup`, for `review` only; `delivery` keeps
  `receipt_mismatch`, for `review`.
- Server mode's and `export`'s rules go with them: `config_missing`, `config_invalid`,
  `config_writable`, `check_only_unsupported`, `destination_writable`, `hash_mismatch`.

`schema_version` and `policy_version` mean a `format_version` this gate does not read.
`policy_schema_mismatch` means the policy does not fit the schema: it names another
schema name or version, or a column's `min_support` does not exceed the policy's
`statistic_min_support`.
`paths_overlap` means staging and output are the same folder or one is inside the other;
an existing output is resolved on disk first, so another spelling of staging (case,
Unicode form, a symlink, a Windows short name) cannot pass as a different folder and be
cleared. A Windows junction or a mapped drive versus its UNC path may still pass; then
`clear_output()` can delete only files a gate receipt lists, in a folder holding nothing
else. Before any check the gate removes its previous export from the output folder, so a
refused run never leaves an old export looking current. A previous export is an output
folder holding a `receipt.json` whose `format` is `reg-export-gate/receipt` and, beside
it, only files that receipt lists (no folders); the gate deletes exactly those files and
then the empty folder. An empty folder is removed too. Anything else is
`output_not_gate_export`, with nothing deleted: the gate leaves it for the user.
`export_not_writable` means the gate could not create its new folder beside the output
folder (or, in the Rust gate's `export`, in the destination); `move_failed` that it
could not rename that folder to the output folder (on Windows, an Explorer window or
another program holding the folder open blocks it).

### Receipt

The receipt is exported with the data. It holds only the gate version, the schema's and
policy's name, version and hash, and the SHA-256 of each file the gate wrote: no values,
counts or messages. Anyone downstream (the agent, a co-author, a replication) can check
the files against it with any SHA-256 tool. That is integrity, not authenticity: the
receipt is unsigned, so it shows the files match what the gate wrote, not that the gate
ran. The author's staging files do not match it: they are not what was exported. The
gate's delivery record covers `receipt.json` too, so a changed receipt fails delivery
like a changed data file. From gate 0.9.0 it also lists the gate's suppressions, by
file, column, rule and row number (`format_version` 2; "Private-server runner"). Its
format is fixed by the toolkit, not by the schema:

```json
{
  "format": "reg-export-gate/receipt",
  "format_version": 1,
  "gate": { "implementation": "rust", "version": "0.3.0" },
  "schema": { "name": "trial", "version": 1, "sha256": "…" },
  "policy": { "name": "trial-min5", "version": 1, "sha256": "…" },
  "files": [{ "name": "persons_by_year_group.parquet", "sha256": "…" }]
}
```

`implementation` is `rust` for the binary and `R` for the MONA check, each with its own
version. Files are listed in schema order; there is no timestamp, so a rerun over the
same data under the same gate version (for R, the same arrow release) writes the same
receipt. Hashes are of the file bytes the gate wrote; the schema and policy hashes are
of the JSON files as read.

Reports, logs and diagnostics go in a `.diagnostics/` folder beside the output folder
and are never exported. The MONA check writes one,
`.diagnostics/export_gate_report.json`: the gate version, `result` (`pass` or
`refused`), `code` and `findings` (`file`, `column`, `position`, `rule`, `detail`, each
but `rule` null where it does not apply; `detail` is a fixed token, never a value). On a
pass the review goes beside it ("Review").

### Review

After a pass the gate writes `.diagnostics/export_gate_review.json` beside the report
(gate 0.7.0, #2725). It tells the human reviewer what changed since an approved export,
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
  "format_version": 1,
  "gate": { "implementation": "rust", "version": "0.7.0" },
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
      "removed": [7]
    }
  ]
}
```

Rows are 1-based row numbers: `new` and `changed` number rows in this export, and
`removed` and `baseline_row` number rows in the baseline. `baseline` is null when none
was given. `same_schema` and `same_policy` compare the baseline receipt's hashes with
this run's, and are null when the baseline does not verify. The review holds no value,
only row numbers, schema column names and hashes, so it is no more disclosive than the
report. The consumer pairs it with the two exports to show values.

The review JSON is the contract, so the comparison lives in the gate as one module
(`review.rs` in the Rust library, the "Review" section of `export_gate.R`), not in
project code. The pipeline's review copies read it today. The maintainer plans a
reviewer's interface on the data server that shows diffs and records approval; that
interface would read the same JSON. From gate 0.9.0 the review (`format_version` 2) also
carries the pipeline's review flags, by row ("Private-server runner", "Review flags").

The receipt does not change. It stays a pure function of the export, which Rust `export`
re-derives byte for byte. The baseline is recorded data-side, in the review. From gate
0.9.0 the receipt (`format_version` 2) also lists the gate's suppressions, still a pure
function of the check; `export` goes, and the runner verifies the sealed package against
the receipt instead ("Private-server runner").

Out of v1:
- Comparing against more than the one named baseline.
- A server-mode baseline taken from the destination's last delivered folder (#2739); moot
  once the runner's approval records name the baseline ("Private-server runner").
- A disclosure rule across exports. A changed statistic whose truth moved by a few
  persons (below the floor) can be differenced against the approved one. The review
  lists every changed cell for the reviewer, but no rule refuses it (maintainer,
  2026-12-03). From gate 0.9.0 the gate writes the N beside it, so that N is always
  perturbed, which protects the pair as it does nested samples.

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
user reviews the folder, zips it and sends it out through MONA's export.

The Rust binary and the R file are two implementations of one check, an exception to
"one implementation per contract". One case corpus (schema and candidate folder →
expected pass or refusal code) runs against both, so their agreement is the oracle. The
binary is the reference; `EXPORT_GATE_VERSION` in the R file is its pin, in every
receipt: it names the binary version the R file imitates (0.7.0 today, the binary's own;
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
    verified on arrow 25; arrow 9 has decimal subtraction and comparison, untested
    here. A `perturbation` past 2^53 arrives from jsonlite as an inexact double.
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

## Case corpus

`tests/cases/<case>/case.json`, one behavior per case, run by hand through
`tests/testthat/` (neither the gate nor CI runs it; with `REG_EXPORT_GATE` naming a
`reg-export-gate` binary it runs each case through both gates) and by the Rust crate's
`corpus` test. It is data: every expectation is in the JSON.

- `description`: the behavior, and so the regression that breaks it.
- `schema`, `policy`: paths relative to the case folder (the shipped files are
  `../../../schemas/trial.*.json`; a setup case carries its own beside `case.json`), or
  null for "not given".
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
- `baseline` (optional, gate 0.7.0): an approved export to review against,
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
  `{"result": "refused", "code", "findings": [{"file", "column", "position", "rule", "detail"}]}`
  (an absent key is null) with `"output": "unchanged"` when the output folder is not the
  gate's to clear. A pass with a `baseline` also gives
  `"review": {"baseline": {"verified", "same_schema", "same_policy"}, "files": [...]}`:
  the review less what differs by gate (the hashes, the implementation).

Every case asserts that the report holds no string value, no metadata or inner bytes,
and no file or column name the schema does not declare, and that staging is left as it
was. A refusal asserts the code, the exact findings, no export and no review. A pass
asserts the output folder holding exactly the schema's files and `receipt.json`, no
key-value metadata and none of the candidate's metadata or inner bytes in the exported
files, the receipt's hashes recomputed from the files as they landed, and a second run
writing the same receipt. It also asserts the review: its `expect.review`, or, with no
baseline, every row of every file `new`; the receipt it names is the export's. The Rust
runner also holds the report, the receipt, the review and the binary's stdout to their
goldens exactly (no field beyond those the format names), and checks that each exported
file decodes to exactly the schema's columns less its check-only ones.


## Private-server runner (planned, gate 0.9.0)

The toolkit's runner, `reg-run` (its design note is the runner's own), runs a project's
pipeline on a private research server that holds register data, with a human review
before anything is released. This section is the gate's side of that change: who calls
the gate there, the disclosure control the gate now applies itself, `aggregates`
version 3, and the rendered review. The binary's side (the `review` subcommand, the
platforms, what server mode's deletion removes) is in
[the crate's DESIGN.md](../crates/reg-export-gate/DESIGN.md), "Planned: the runner's
gate". When the change lands, its text replaces the sections it supersedes and this
heading goes.

MONA keeps its flow: `export_gate.R` as the pipeline's last step, MONA's own export, no
agent. The R gate follows the check's changes, since MONA, where a round trip costs most,
gains most from fewer of them ("The R gate and the corpus").

### Where the gate sits on a runner server

The runner, not the pipeline, calls the gate. After a job has ended and all its
processes have exited, the runner runs `reg-export-gate check` on the server, with the
run's staging folder, a new output folder of its own for the run, and the schema and
policy files the server's configuration names. The project's committed `runner.toml`
pins those by name, version and SHA-256 (the policy by its own name, `aggregates-min10`
for the default); the runner compares the pins with the configured files before the job
starts, and refuses the run on a mismatch. The job never names the gate's files or
folders and never sees the output.

That makes the check the guard, where server-mode `check` was advisory (the pipeline
ran it and owned the output folder, so `export` had to check again). The rest of server
mode's job moves to the runner:

- **Sealing replaces `export`.** The runner records the SHA-256 of the gate's
  `receipt.json` when the gate passes. Review, approval and release refer to that hash,
  and the released package is built only from the receipt and the files it lists, each
  verified against it on the server before it is shown or served. The bytes released
  are the bytes reviewed, which is what `export`'s copy, hash and re-derivation
  procedure secured.
- **The approval record replaces the destination folder.** The runner keeps every
  approved package; the agent fetches one through the runner's API and checks it against
  the receipt and the approved hash. Nothing is written to a folder an agent can read.
- **The baseline is the job's latest approved release on any branch**, from the
  runner's approval records (the MONA template keeps its `src/approved.txt`). The
  server-mode baseline from the destination's last delivery (#2739) is moot.
- **Check-only schemas work on the server.** `export` refused them, since it could
  re-check only published figures. The runner's one `check` reads staging, so the
  `aggregates` default, whose every count and statistic rests on check-only truths, runs
  there as on MONA.

The trust boundaries stay: the agent receives a status code, and an approved package
only after a human approves it. The report, the review and the rendered review are the
human's, on the server or in the runner's review page.

### The gate applies the disclosure control

Through gate 0.8.0 the pipeline perturbs its counts (`ck_perturb()`), nulls its small
cells and rounds its figures, and the gate checks the result and refuses any miss. From
0.9.0 the gate does all three itself, from true figures the pipeline supplies
(maintainer, 2026-12-09). The check becomes a rewriting step: every published count,
every suppression and every rounding is the gate's. It derives nothing: what is a
function of published figures is computed after release, on the researcher's side
("Publish a minimal set").

**One method** (maintainer, 2026-12-09). Every count is protected one way: the pipeline
supplies the true count and its cell key, and the gate adds the noise. There is no
policy mode in which the pipeline perturbs counts and the gate only checks them, so
suppress-and-pass always applies. The method is fixed; its parameters stay the policy's
and configurable, as ruled on 2026-11-17: the floor (`min_cell_count`), the p-table's
D, V and js, and the significant digits. The implementing change deletes what existed
only for the other mode, per the dead-code rule:

- the `trial` (`trial-min5`) and `mock-stats` schema and policy pairs. `aggregates` is
  the only shipped pair. A project that pinned a copy of either keeps its copy, which a
  0.9.0 gate refuses (`policy_invalid`: no `cell_key`);
- the schema's `perturbation` and the `share` role (a ratio of true counts beside
  a gate-written count gives the exact n, "Binary control means stay two counts"),
  the policy's `count_units_required` (every count names its truth and key) and
  `statistic_min_support` (a second floor for statistics, which the one floor replaces:
  every support is a truth under `min_cell_count`), and the rules that only they or
  pipeline-written counts reach: `count_perturbation_exceeded`, `unsupported_count`,
  `unsupported_share`, `share_cell_too_small`, and `min_cell_count` as a refusal of a
  published count;
- the corpus cases that pin them ("The R gate and the corpus").

The `mock_stats.R` scaffold the mock-stats pair was written for is unbuilt. If it is
ever built, it is redesigned on `aggregates` and gate-applied noise: its counts are
truths and keys like any pipeline's, not counts it perturbs itself.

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
template computes the key, and the reviewer sees the template's step. Through 0.8.0 an
unperturbed count was a step a pipeline could forget; from 0.9.0 it takes a forged key.

The template changes in its own PR, described here: `ck_perturb()` becomes a key-sum
helper that returns each cell's true count and cell key; `ck_lookup()` and the p-table
move to the gate and the policy. Record keys, the key file and epochs do not change.

The p-table is the policy's: D 5, V 6.5, js 4 (maintainer, 2026-11-05, 2026-11-17), as
rows of true count, noise and cell-key interval, generated once with Destatis' `ptable`
package [P], the rows the template carries today. The gate validates the rows (for each
true count the intervals tile [0, 1); no noise exceeds D; no published value falls in
1..js) but does not regenerate them: neither gate reimplements `ptable`'s optimisation.
A truth past the table's last row (10) uses that row.

The cell key method was developed by the Australian Bureau of Statistics for its
TableBuilder and recommended by Eurostat for the 2021 census round. SCB uses it for its
own published statistics: the population statistics (BAS) since May 2022, the 2021
census, parts of the income statistics, and the integration statistics from April 2026
[S, "Utveckling av röjandeskyddet"]. Using it for research output is the maintainer's
ruling (2026-11-05, 2026-11-17), not an SCB rule for output from MONA.

**One floor of 10.** Every published figure rests on at least 10 true persons: a
count's truth, a statistic's support, a share's two counts, a regression term's group
and what is left beside it, and each side of a quantile. The quantiles' `min_support`
becomes 100, 40, 20, 40 and 100 for p10 to p90 (10 divided by the smaller tail). [O]
assumes a threshold of N = 10 throughout, the Office for National Statistics' value
(pp. 23–24), and its rule of thumb for frequencies asks that counts, and the
mean, median, mode, standard deviation or variance, rest on at least N observations
(p. 32). The floor of 10 replaces 5. A trial project measured the cost: about 1.7% of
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
  statistics, and, for a term, its inference columns. Then it passes.
- *Structural* rules refuse as today, with today's exit codes: setup, inventory
  and structure (a missing check-only or cell-key column is `missing_column`),
  the backstop, NaN, a statistic whose truth is null (`unsupported_statistic`), and
  four new structure rules: `cell_key_invalid` (above), `truth_invalid` (a negative
  truth, or a group above its total; through 0.8.0 the group rule caught these as
  `disclosure`), `design_invalid` (an invalid rank, cluster count or design row, below)
  and `review_flag_invalid` ("Review flags"). A pipeline that writes an impossible
  truth now gets `gate_refused:structure`, not `gate_refused:disclosure`, deliberately:
  it is a bug in the evidence, not an unsafe figure. None depends on the real data's
  cell sizes, so the mock run hits them as the real one does.
- *Rounding*: the gate rounds every non-null `double` statistic to the policy's
  significant digits, the rendering the check uses today, instead of refusing an
  unrounded one. `statistic_not_rounded` and its `one_ulp` detail go.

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
dropped person of a nested sample. That is the existing "no dominance rule" limit
(version 2's known limits).

The receipt records the suppressions (receipt `format_version` 2): per file, column and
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
knows them. The one exact count published is a cluster count, which counts clusters,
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
check runs on the truths in the gate (below), and nested samples are protected by the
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
runs on the truths: where the true N less the rank is below the floor, the gate
suppresses the model's estimates and every figure resting on them
(`residual_df_too_small`). A rank below 1, a `restrictions` below 1, a negative standard
error or test statistic, an R² above 1, or an `inference` outside its declared values is
`design_invalid` (structure).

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

### `aggregates` version 3

Version 2 has no place for what a regression-discontinuity or instrumental-variable
study reports: p-values and confidence intervals, a comparison group's mean, fit and
test statistics, and the estimator's design parameters, and its estimates have two keys
(`model`, `term`). Version 3 extends the default in place: one schema, same name, a new
version, with the policy `aggregates-min10` of version 3 naming it. Version 2 stays in
git history; a MONA project keeps the copy it pinned until it bumps the pin, and moves
to version 3 with gate 0.9.0, which no longer reads version 2.

**Format additions** (`format_version` stays 1; a gate that predates them refuses them,
as before):

- `cell_key`, on a `count` or `person_count`, names a check-only column holding the cell
  key; every count names one, beside its `units` (`units_required`, setup, otherwise).
  The count is gate-written: absent from staging, written by the gate from its units and
  key. It is the only gate-written kind of column.
- `values`, on a `string` dimension, closes it to the listed values; any other is
  `design_invalid`. Only `inference` uses it.
- `review_flag` is a role: a check-only `string` column, at most one per file, holding
  null or one code from the policy's `review_flags` ("Review flags").
- Staging holds the schema's columns less the gate-written ones, in the schema's order;
  the export holds the published columns, gate-written ones included, in that order.
- The policy's `cell_key` (the key's modulus as a power of two, D, V, js, and the
  p-table rows) is required: a policy without it is `policy_invalid` ("One method").
  `min_cell_count` is the floor on every truth, and no longer a refusal of a published
  count, since none is the pipeline's.
- Deleted from the format ("One method"): `perturbation`, the `share` role with
  its `numerator` and `denominator`, and the policy's `count_units_required` and
  `statistic_min_support`; a gate 0.9.0 refuses a file naming them (`schema_invalid`,
  `policy_invalid`). A column's `min_support` stays, for the quantiles, and must exceed
  `min_cell_count` (`policy_schema_mismatch` otherwise).

```json
{
  "format": "reg-export-gate/policy",
  "format_version": 1,
  "name": "aggregates-min10",
  "version": 3,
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

**Who writes what.** Every published column is the pipeline's, as through 0.8.0, except
the counts: the gate writes those from their truths and keys, and nulls what it
suppresses. In every file the pipeline also writes the check-only truths, cell keys and
`review_flag`.

| File | Pipeline writes | Gate writes |
|---|---|---|
| `counts.parquet` | keys; `n_true`, `n_key`, `review_flag` | `n_persons` |
| `statistics.parquet` | keys, `statistic`; `n_true`, `n_key`, `review_flag`; `value` | `n_persons` |
| `quantiles.parquet` | keys, `variable`; `n_true`, `n_key`, `review_flag`; `p10` to `p90` | `n_persons` |
| `coefficients.parquet` | keys, `term`, `inference`; `n_true`, `n_key`, `k_true`, `k_key`, the control truths and keys, `control_n_true`, `review_flag`; `rank`, `clusters`, `estimate`, `std_error`, `p_value`, `ci_lower`, `ci_upper`, `control_mean` | `n_persons`, `n_group`, `control_with`, `control_without` |
| `models.parquet` (new) | keys; `n_true`, `n_key`, `k_true`, `review_flag`; `rank`, `clusters`, `r_squared`, `first_stage_f`, `wald_chi2`, `restrictions` | `n_persons` |
| `design.parquet` (new) | keys, `parameter`; `n_true`, `review_flag`; `value` | nothing |

The keys are `table`, `year` and `group_1` to `group_3` in the first three files, as in
version 2, and `table`, `model`, `outcome` and `group_1` to `group_3` in the three model
files.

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

**`models.parquet`** (new): one row per model or joint test, under the model's keys
(a test's name in `model`). `n_true` is the model's true persons, and for a test
across models or samples the persons in any of them. `k_true` is as on the model's
comparison row (the treated side), the smallest group among the terms a test covers,
or `n_true` when there is no comparison. Every statistic has `support` `n_true` and
`group` `k_true`: a one-restriction test, or a one-instrument first-stage F, is its
term's (estimate / standard error)², so it must be suppressed wherever the term is. A
model row fills `rank`, `r_squared` and `first_stage_f` (for an instrumented model,
one form: the Kleibergen-Paap rk Wald F under clustered or robust errors); a test
row fills `wald_chi2` and `restrictions`; either fills `clusters` when its errors
are clustered. The rest is null. The reader derives the degrees of freedom, adjusted
R², the classical F and the Wald p-value after release; the classical F holds for a
least-squares model with an intercept, so the template publishes `r_squared` only for
one, and a robust or instrumented model's joint test is a Wald row. The gate cannot
tell which R² it was given, and the reviewer checks it.

**`design.parquet`** (new): the estimator's settings, one per row, under the model's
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

### Each new field against the others released with it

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

### The R gate and the corpus

Gate 0.9.0 changes check behavior, so `export_gate.R` moves to 0.9.0 with it, in the same
change. MONA gains most: a mock run that passes now predicts a real run that passes. The
R file takes on:

- the p-table lookup from the policy, comparing the key as an exact double (an integer
  over 2^26) with the bounds as jsonlite parses them, as the Rust gate does;
- writing gate-written columns in the schema's order, and suppression, with the
  receipt's record;
- rounding, through the rendering it uses to check rounding today;
- review flags: checking the codes, dropping the column, and the review's `flags`;
- the new rules (`cell_key_invalid`, `truth_invalid`, `design_invalid`,
  `review_flag_invalid`, `residual_df_too_small`, `cluster_count_too_small`) and the new
  schema and policy fields (`cell_key`, `values`, the `review_flag` role, the policy's
  `cell_key` and `review_flags`);
- the deletions, as in Rust ("One method"): `statistic_not_rounded`, `perturbation`, the
  `share` role, `count_units_required`, and the rules only they reached. The R file's
  `decimal128` comparison stays for the truth rules; the `perturbation` past 2^53 edge
  goes with its field.

Neither gate needs a distribution function: the gate computes no p-value.

The corpus format gains `expect.export`, the published values of the gate-written and
rounded columns per file, and `expect.suppressed`, the receipt's record; both compare as
values, so one expectation holds for both gates. `expect.review` gains the flags.

The corpus loses its three pairs without a cell key: `trial` and `mock-stats` (shipped)
and `check-only-min5` (the `pass-check-only` case's, shared by twelve cases). Cases that
need only some valid pair move to one corpus pair with a cell key, in the
`pass-minimal` case folder, of `trial`'s shape: a file of persons by `year` (integer)
and `group` (string), and a summary file by `year` with a mean, each count written as
its truth and key, under a policy with the shipped p-table, a floor of 10 and 4 digits.
Their candidates write the truth and key instead of the count. Case-local schema and
policy files (the setup cases', `review-schema-changed`'s earlier pair,
`review-unchanged-still-checked`'s policy) are rewritten to the 0.9.0 format, with a
`cell_key`, so each still reaches the rule it pins. Cases:

- **Deleted, with the mode** ("One method"): `pass-mock-stats`;
  `disclosure-aggregates-count-beyond-perturbation`,
  `disclosure-count-perturbation-exceeded` and `disclosure-perturbation-overflow`
  (`perturbation`); `disclosure-unsupported-count` (a null truth now publishes a null
  count); `disclosure-share-numerator-small`, `disclosure-share-complement-small`,
  `disclosure-unsupported-share` and `setup-share-without-numerator` (the `share`
  role); `disclosure-count-below-minimum` and `disclosure-zero-count` (a published
  count below the floor; no count is the pipeline's); `pass-check-only` (its
  check-only sentinels are `pass-aggregates`'s); and
  `disclosure-statistic-support-too-small` and `disclosure-check-only-support-floor`
  (a support below the minimum now suppresses, the truth-of-9 case below).
- **Change expected output:** `pass-aggregates` moves to version 3, with a row in every
  file, truths and keys chosen at p-table interval edges, a true 0 published as 0, a
  comparison row whose sides are exactly 10 true persons each, a supplied robust
  interval, a cluster count published at both edges (exactly 10, and exactly 2D below
  its published N, on a published N of at least 20), a flagged row, and sentinel truths
  and keys asserted absent from every file the gate writes.
  `disclosure-statistic-not-rounded` moves to the corpus pair and becomes a pass whose
  statistic the gate rounds. `review-unchanged-still-checked` keeps its point under a
  floor of 11: its count's truth of 10 is suppressed, so the run passes and the review
  shows the row changed. `setup-min-support-not-above-policy` keeps its rule
  (`policy_schema_mismatch`), now for a column `min_support` that does not exceed
  `min_cell_count`.
- **Rebuilt as suppressions** (each a pass with its `expect.suppressed`):
  `disclosure-count-units-too-small` becomes a truth of 9 suppressed with its
  statistic, beside a truth of 10 published;
  `disclosure-statistic-truth-below-raised-minimum` a quantile below its raised
  support; `disclosure-group-cell-too-small` (built for a floor of 5, 5 of 9 true
  persons, whose 9 now fails the support floor first) a dummy of 10 of 19, a reference
  group of 9, so the intercept and the dummy are suppressed while the 19 passes.
- **Moved to the corpus pair, expectation kept:** every other case that read `trial`
  or `check-only-min5` (inventory, structure, backstop, review, setup, the NaN cases
  and `disclosure-unsupported-statistic`), and `pass-trial`, which becomes
  `pass-minimal` with its int32 and int64 truths, its period-like string and its
  14-digit run. Three change shape to keep their behavior: `structure-column-type`
  writes a truth as a double, `order-inventory-before-disclosure` pairs its extra file
  with a NaN (a small truth now passes), and `setup-units-required` drops a count's
  `cell_key`. `disclosure-negative-count` becomes the `truth_invalid` case below.
- **New suppressions:** the degrees-of-freedom rule; a cluster count of 9, and one
  of its published N less 2D, plus one, each suppressed with its supplied
  interval (`cluster_count_too_small`).
- **New refusals:** `cell_key_invalid` (a null key, a key on a true 0, a key beside a
  null truth), `truth_invalid` (a negative truth), `design_invalid` (a rank of 0, a
  cluster count above its true persons, an `inference` outside its values, a `p_value`
  on a `normal` row), `review_flag_invalid` (a code outside the policy's list), a
  `review_flag` column under a policy without `review_flags` (`policy_schema_mismatch`),
  and a policy without a `cell_key` and one whose p-table does not tile
  (`policy_invalid`, one case each).

### Review flags

The pipeline can mark a published row as one to check with extra care, especially when
it changes (maintainer, 2026-12-09). The review shows it with a warning pill.

- **Shape.** `review_flag` is a role: a check-only `string` column, at most one per file,
  holding null or one code from the policy's closed `review_flags` list. A code outside
  the list is `review_flag_invalid` (structure); a schema with a `review_flag` column
  under a policy without `review_flags` is `policy_schema_mismatch`. There is no free
  text: a free-text flag would be a channel from the pipeline into the review that could
  carry values, and the review holds none.
- **Codes** proposed for `aggregates-min10`, each naming a reviewer check of this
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
  (`.diagnostics/export_gate_review.json`, `format_version` 2): per file,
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
  same double), a string, a boolean, or a `date` as `YYYY-MM-DD`.

It never carries a true figure or a cell key. Its inputs are sealed exports, the gate's
rewrites, which hold no check-only column, and the gate-time review, which holds row
numbers and closed codes; it takes no staging folder. Its values are
what the export releases and what an earlier approval released.

## Out of scope

- Mock data generation (metadata-only, from a `project_data.json`): `reg-mock`
  (`crates/reg-mock/DESIGN.md`).
- Changes to the MONA extract runner.
- Carrying code into the data VM (the first stop of the education-returns flow).
- A disclosure rule across exports (differencing a changed figure against an approved
  one); the review only lists the change ("Review"). From gate 0.9.0 the perturbed N
  protects such a pair as it does nested samples ("Private-server runner").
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
