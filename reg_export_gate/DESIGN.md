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
the R check imitates. Both read `aggregates` version 5 (five group keys, a comparison
group's mean as a coefficient row, the cluster count under the cell key, public units
counted exactly, the suppressing cell in the receipt; "`aggregates` version 5"), built on
version 4 (support cells, counts of other units, the dominance and `balanced_panel`
flags, the source id; "`aggregates` version 4"), with the file caps set by the policy
("File caps"). Version 5 ships with gate 0.13.0 (the release sets both gates' version). Trial steps
for MONA are in [README.md](README.md).

## Components

- **`reg-export-gate`.** One Rust binary, in a crate of the same name in `crates/`,
  released as an asset of each `v*` release. It runs the whole check and
  writes the export (`check`), loads only a schema and policy so a caller learns before
  a job runs whether this gate can check under them (`check-config`, which also warns on stderr when the policy keeps the name and version of the shipped one with other bytes; a warning, not a refusal), renders a
  sealed export's review with its values for a human (`review`) and writes the stock
  schema and policy it ships (`stock`). On a private research server the runner, `reg-run`, calls it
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
- **Server.** The runner's server configuration, outside any repo an agent can write,
  names each file: a stock file by its name (`schema = "aggregates"`), taken from the
  gate the server pins, or a hand-written file by its path; the project's `runner.toml`
  pins the files by name, version and SHA-256 ("Private-server runner").

Wherever the choice lives, the schema and policy files are toolkit files: on MONA the
project setup copies them in with the R file, and on the server the pinned gate brings
the stock ones (`reg-export-gate stock`) and the runner's configuration names one of
them or a hand-written file. A policy change
loosens or tightens disclosure, so it is a human, reviewed step.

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
    it to the listed values; any other value is `design_invalid`. `required: true` makes
    a null `design_invalid`.
  - `count` and `person_count`: an `integer` count the gate writes. It is absent from
    staging. `units` names the check-only column holding its truth (the true distinct
    persons, or the true count of whatever it counts), `cell_key` the check-only column
    holding its cell key; every count names both (`units_required`, setup, otherwise).
    The two roles are separate so a later policy can treat them differently; the policy
    applies one method and one floor to both. `persons`, on a count, names a check-only
    column of the persons it counts for (the persons behind a count of rows or of
    another unit): the count is floored on them too, and flagged `balanced_panel` when
    it divides back to them ("Observation counts are published").
  - `statistic`: names in `support` the count or check-only column in its own file that
    it rests on; its truth is that column, or the count's `units`. `min_support` raises
    the floor for this column and must exceed the policy's `min_cell_count`
    (`policy_schema_mismatch`), so a schema can never appear to lower it. `unit_support`
    names a second check-only truth the statistic rests on where it is non-null, at the
    same minimum (a row's count of another unit; null on a persons-only row). `cells:
    true` rests the statistic on its row's support cells (below). `parameters`, on
    `rank`, names the check-only count of every estimated parameter ("Residual degrees
    of freedom"), valid there beside an `n_obs` count, where the rule reads it. On
    `wald_chi2` it is required and names exactly `fit_params_true`, a check-only integer
    no other field names: the fewest parameters of any fit the row rests on, which the
    intercept-only rule reads (R8 in "`aggregates` version 5"). Anywhere else, or on
    `wald_chi2` naming any other column (a count's truth, `rank`'s parameters), it is
    `schema_invalid` (Bindings, below). `dominance` names two check-only `double` columns,
    the largest unit's share and the two largest units' combined share of the
    statistic's total ("A dominance flag the gate computes").
  - **Bindings: one column, one role** (review round 8, OPS ruling 2026-12-17). Every
    field above that names another column is a binding a rule reads. Each must name a
    check-only column of its own kind, and a column a rule reads as one thing only is
    named by no other field, so no rule reads a figure meant for another (with
    `rank`'s parameters on a schools truth the estimate also rests on, the
    intercept-only rule would compare 10 schools to 1). Setup refuses a schema that
    breaks any of these (`schema_invalid` on `schema.json`, both gates; a support is
    resolved through the count it names to that count's truth):

    | Binding | Must name | Enforced by |
    | --- | --- | --- |
    | `units` (a count's truth) | a check-only `integer` | `units_required`; `schema_invalid` (kind) |
    | `cell_key` | a check-only `integer`, named only as a key | `schema_invalid` (kind, not the count's `units`) |
    | `persons` | a check-only `integer` truth | `schema_invalid` (kind); a public unit's: `exact_units_without_persons` |
    | `support` | a count, or a check-only `integer` truth | `schema_invalid` (kind) |
    | `unit_support` | a check-only `integer` truth | `schema_invalid` (kind) |
    | `cells.within` | a check-only `integer` truth of its file | `schema_invalid` |
    | `dominance` | two distinct check-only `double` shares, named only as shares | `schema_invalid` (kind) |
    | `rank.parameters` | a check-only `integer` named by nothing else, beside an `n_obs` count | `schema_invalid` (dedicated) |
    | `wald_chi2.parameters` | `fit_params_true`, a check-only `integer` named by nothing else | `schema_invalid` (dedicated) |
    | `n_obs.units` | a check-only `integer` named by nothing else | `schema_invalid` (dedicated) |
    | `clusters.units` (the cluster count) | a check-only `integer` named by nothing else | `schema_invalid` (dedicated) |

    The last four are *dedicated*: their rules read the column as a parameter count, a
    row count or a cluster count, never as persons. The truths of persons and of other
    units (`units`, `persons`, `support`, `unit_support`, `within`) may be shared among
    themselves, since every rule reads them as what they count (`n_true` is a count's
    truth, the persons behind other counts, the support of statistics and the cells'
    `within` at once). A person truth used as another unit's truth is the exact-units
    case's (`exact_units_without_persons`, on the truth whatever the role).

    **No binding rule keys on a role label** (review round 9). Each rule above decides
    on which truth a field names, a support resolved through any column with `units`;
    a role label is read only to refuse (a `clusters` that is not a count, a dimension
    named for the inference class, an `n_units` that is a person count), never to
    exempt. The rules this PR added, and what each reads:

    | Rule | Read a role label | Reads now |
    | --- | --- | --- |
    | `exact_units_without_persons` | a `person_count`'s truth | any other field naming the `n_units` truth but `unit_support`; and its `persons` the truth of a gate-written `n_persons` (round 10) |
    | one column, one role (`dedicated`) | `rank` and `wald_chi2` as statistics, `n_obs` and `clusters` as counts; a support resolved through counts only | the `parameters` and `units` fields of those names, whatever role; a support resolved through any column with `units` |
    | the inference class (double, parameter count) | statistics only, so a dimension of those names escaped | also refuses a dimension of those names; a count (gate-written) or an unpublished column is not the figure |
    | `intercept_only`, residual df, `clustered_inference`, the cluster count, the receipt `cell` | read by name; where a role does not match the rule does not run, and setup refuses each such schema (`parameters` off `rank` or without `n_obs`, `clusters` not a count, the inference class without the parameter count) | unchanged |
    | public units (`exact`), `balanced_panel` on exact rows | read `unit` as a string dimension; another role makes no row exact, publishing less | unchanged |

    A general check that a support names
    persons rather than another unit is not made (the same under `aggregates` 4,
    #2915).
  - `check_only`: a true figure, a cell key or a dominance share, present in staging,
    read by the rules, never exported, not scanned by the backstop. Some column must
    name it, as exactly one of a truth (`support`, `unit_support`, `units`, `persons`,
    `parameters`, a file's `cells.within`), a key (`cell_key`), both `integer`, or a
    share (`dominance`), `double`.
  - `review_flag`: a `string` column, at most one per file, holding null or one code of
    the policy's `review_flags` ("Review flags"). Never exported.

Staging holds the schema's columns less the gate-written counts, in the schema's order;
the export holds the published columns (all but the check-only and review-flag ones),
gate-written ones included, in that order.

A file's `cells`, `{ "file": "support.parquet", "within": "n_true" }`, names its support
file and the check-only truth no cell of a row may exceed ("Support cells"). The support
file is another file of the schema that names no cells itself, with a `string`
dimension `cell` and exactly one count, whose `units` is the cell's truth; each of its
other dimensions that the naming file has is a dimension there of the same type
(`schema_invalid` otherwise). A statistic with `cells: true` needs a file with `cells`.

A regression term's cells: for a dummy (a factor level, an interaction of dummies), the
persons with value 1 and the rest beside them; for the intercept, the persons at the
reference level of every categorical regressor (the whole sample if there is none) and
the rest; for a continuous term, the whole sample; for a comparison of two groups, each
side; for a discontinuity by group, the cells of "Support cells". The intercept is the
reference group's mean, and a dummy's coefficient is the difference of its group's mean
from it, so each group, and what is left beside it, must be large enough to be a cell
(maintainer, 2026-11-17; the SDC Outputs handbook [O], "Regressions", p. 67, lists a
regression on a single unit, sequential regressions whose samples differ by a few
observations, and a model of only categorical variables as the disclosive cases). The
gate cannot tell a dummy from a continuous term: the pipeline declares the cells, and the
reviewer checks what they mean.

A gate that predates a field refuses a schema naming it (`schema_invalid`), so an older
gate fails closed; the format version stays 1 across additions.

### Policy format (`format_version` 1)

```json
{
  "format": "reg-export-gate/policy",
  "format_version": 1,
  "name": "aggregates-min10",
  "version": 7,
  "description": "optional",
  "schema": { "name": "aggregates", "version": 5 },
  "min_cell_count": 10,
  "statistic_significant_digits": 4,
  "cell_key": {
    "key_bits": 26, "d": 5, "v": 6.5, "js": 4,
    "ptable": [[0, 0, 0.0, 1.0], [10, -5, 0.0, 0.03702695], "…"]
  },
  "dominance": [[1, 0.5], [2, 0.7]],
  "review_flags": ["small_group", "nested_sample", "sensitive_outcome", "few_clusters",
    "discrete_outcome", "dominance", "balanced_panel"],
  "max_file_bytes": 8388608,
  "max_rows": 100000,
  "r_squared_min_rank": 3,
  "exact_units": ["cutoff"]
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
  (recorded, not used), `js` (no perturbed count publishes 1 to `js`; a public unit's exact
  count, below, can, beside persons still floored), and the p-table, one row per
  true count, noise and cell-key interval `[lower, upper)`. The gate validates the rows:
  every true count from 0 to the last has rows whose intervals tile [0, 1) exactly; no
  noise exceeds `d`; a true 0 publishes 0; no row publishes a negative count or one in 1
  to `js`; and since a truth past the last row draws that row's noise, every such truth
  that is published (at or above the floor) lands above `js`: the larger of the last
  truth plus one and `min_cell_count`, plus the last row's smallest noise, exceeds `js`.
  Otherwise `policy_invalid`. It does not regenerate them: neither gate reimplements
  `ptable`'s optimisation [P].
- `dominance`, optional: the (n, k) rule the gate flags a magnitude by, one pair per n,
  n 1 or 2 and k in (0, 1], k read as its JSON text's nearest double in both gates; it
  needs `dominance` among the `review_flags` (`policy_invalid` otherwise). A schema
  naming dominance shares needs it (`policy_schema_mismatch`).
- `review_flags`, optional: the closed list of review flag codes, distinct snake-case
  names. A schema with a `review_flag` column under a policy without them is
  `policy_schema_mismatch`, and so is a schema with a count naming `persons` under a
  policy without `balanced_panel`.
- `max_file_bytes` and `max_rows`, optional, each a positive integer: the most bytes a
  data file may hold, as staged and as the gate writes it, and the most rows a staged
  file may hold ("File caps"). Absent, 8 MiB (8,388,608) and 100,000. Above the
  ceiling, 64 MiB (67,108,864) and 1,000,000, either is `policy_invalid`.
- `r_squared_min_rank`, required (from policy version 7), a positive integer: the least
  published `rank` on which a model row may publish `r_squared`; a row whose published
  `rank` is below it (at most 2 at the shipped value 3) or null loses `r_squared`
  (`few_parameters`). Omitting it, repeating it, or setting a non-positive or non-integer
  value is `policy_invalid` in both gates (no implicit default, so a policy without the
  field cannot pass a gate that enforces G2 while also passing an older gate that lacks
  it). The shipped policy sets 3, cited default: local analysis beside [O] p. 68 (#2915),
  where on a 2-parameter classical OLS fit R² beside the slope and its standard error
  solves for N (N = 2 + t²(1 − R²)/R²).
- `exact_units`, optional (from policy version 6): the units the project declares
  public, distinct column-name strings matched against a count row's `unit` ("`aggregates`
  version 5", "Public units counted exactly"). The shipped policy lists none;
  the example's `cutoff` is a project's own. With a non-empty list, every `n_units`
  the list can reach (a count of that name beside a string `unit`) must be a `count`
  naming `persons`, those persons must be the truth of a gate-written `n_persons` in the
  same file, and its `units` must be named by no other field of its file but
  statistics' `unit_support` (not another count's truth, whatever that count's role,
  nor a `persons` link or a support): otherwise the public count would drop the
  person floor or publish persons exactly (`exact_units_without_persons`, setup, located
  on the column).

A gate that predates a field refuses a policy naming it (`policy_invalid`), so an older
gate fails closed; a policy without `cell_key` (as any written for gate 0.8.0 or older)
or without `r_squared_min_rank` (as any written for gate 0.14.0 or older) is
`policy_invalid`. Duplicate keys in any schema or policy object are refused as
`schema_invalid` or `policy_invalid` in both gates.

### The shipped files

`schemas/aggregates.schema.json` (version 5) and `schemas/aggregates-min10.policy.json`
(`aggregates-min10`, version 7: version 6's rules tightened with
`r_squared_min_rank: 3`, keeping the name under the tightening rule below; version 6
was version 5's rules with the default file caps written out and no public unit), the
toolkit's default for a real project's aggregate
results (maintainer, 2026-11-17, 2026-12-09), in long form so one schema fits any
project, and the only shipped pair. A project may replace it with its own. A file the
project does not use is written with zero rows. Its files, and what each field may
reveal, are in "`aggregates` version 3", "`aggregates` version 4" and "`aggregates`
version 5"; its disclosure model is "The disclosure control". Versions 2 (a floor of 5,
counts perturbed by the pipeline and checked by the gate), 3 and 4 and the `trial` and
`mock-stats` pairs are in git history; a project that pinned a copy of one keeps its
copy, which gate 0.13.0 and later refuses at setup (version 4's `clusters`, a statistic,
is `schema_invalid`: the cluster rules read it as a count).

The gate compiles the shipped pair in and writes it with `reg-export-gate stock --out
DIR`; these are the stock files a runner server names by name ("Private-server runner";
`reg-run gate pin` installs them with the gate).
A stock policy's floor never changes under its name: the name carries it
(`aggregates-min10`), and a test of the gate holds every stock policy named `<x>-min<k>`
to `min_cell_count` k. Any other change that loosens a stock policy (a wider p-table,
higher caps, a public unit, a weaker dominance rule) also takes a new name, which a
server's admin must choose explicitly; tightening may keep the name, with a new version
(maintainer, 2026-12-18; `REVIEW.md`). A server takes up a stock file's new version
with its next gate, unseen, so only a tightening may arrive that way.

Known limits of the default: dominance is a reviewer flag, not a suppression, so a
magnitude statistic over firms (a mean turnover) dominated by one firm is published and
flagged for the reviewer ("A dominance flag the gate computes"; [O] p. 24 calls
dominance more of a concern for business statistics). Free string keys (`table`,
`group_1` to `group_5`, `statistic`, `variable`, `model`, `outcome`, `term`,
`parameter`) are an open channel that the backstop and the reviewer cover; a count
published as a `statistics.parquet` value (an exact `n_obs`) is one such use, and the
reviewer refuses it. The gate cannot see a group-level variable the pipeline did
not declare: a mean household income with a null `unit` is floored on persons only
("Counts of other units").

The gate guards against accidents, not deliberate bypasses (maintainer threat-model
ruling, 2026-12-15; COS, 2026-12-17). In scope is anything reachable with the shipped
schema and policy, or through a plausible honest mistake in a project schema: a wrong
type, a missing binding, a column named for the wrong truth. Out of scope is a bypass
that needs a hand-written project schema that deliberately mislabels or rebinds
columns and has no effect on the shipped schema; such findings are tracked on #2915,
not fixed release by release. Setup still refuses the shapes found so far (review
rounds 7 to 9: "Bindings"), since each is a cheap generic rule.

Sources: [S] SCB, *Handbok i statistisk röjandekontroll* (2015, updated 2018),
<https://www.scb.se/contentassets/0cd92207266d40eb8829244d51d90b94/handbok_i_statistisk_rojandekontroll_2015_uppdaterad_2018.pdf>,
and *Utveckling av röjandeskyddet* (the cell key method from 2022),
<https://www.scb.se/dokumentation/statistikomraden-under-forandring/utveckling-av-rojandeskyddet/>;
[O] Griffiths et al., *Handbook on Statistical Disclosure Control for Outputs*, v2.0
(Safe Data Access Professionals, July 2024),
<https://securedatagroup.org/sdc-handbook/>. [P] the `ptable` R package (Destatis),
which builds the p-table from D, V and js,
<https://cran.r-project.org/web/packages/ptable/vignettes/introduction.html>.

## The check

The check runs over the complete candidate output in a staging directory: on MONA as the
pipeline's last step, on a private server by the runner after the job has ended. A
partial run is never checked, so it cannot become a releasable output. In order:

1. **Inventory.** The staging directory holds exactly the schema's files: none missing,
   none extra, no links, folders or hidden files, and no `receipt.json`.
2. **Structure.** Each file is within the policy's caps (`max_file_bytes` and
   `max_rows`; by default 8 MiB and 100,000 rows), and its rewrite, which is
   uncompressed, within the byte cap (`too_large`; "File caps"), so a small compressed
   file cannot become a large table, is readable Parquet, and its columns are the
   schema's staged columns (all but the gate-written counts) in the schema's order, each
   of an accepted type. Then the values the pipeline supplies must be possible evidence:
   - `cell_key_invalid`: a count's key is null beside a non-null truth (except an
     `n_units` on a public unit's row, which is written as its truth), non-null beside
     a null truth, outside 0 to 2^`key_bits` − 1, or non-zero on a true 0 (the sum of no
     keys);
   - `truth_invalid`: a negative truth, a truth whose published count would leave
     `int64`, a count's truth beside a null `persons` truth, an `n_obs` truth below its
     persons, a `params_true` below the `rank`, and a support cell above its row's
     `within` truth;
   - `design_invalid`: a string outside its dimension's `values`, a null in a `required`
     dimension, dominance shares not both null or both set with 0 ≤ s1 ≤ s12 ≤ 1, a
     `unit` set without its count of units or the reverse, the support join's rules (a
     duplicate cell, a support row that matches no row, a null cell truth; "Support
     cells"), and the model rules ("`aggregates` version 3"): a `rank` or
     `restrictions` below 1, a `rank` missing beside a non-null `estimate`, a negative
     `std_error`, `wald_chi2` or `first_stage_f`, an `r_squared` above 1, a
     `clusters_true` (the cluster count's truth) below 1 or above its bound (the
     estimation rows where the file counts them, else its persons), an `inference` set exactly when no inference is supplied or the
     reverse, and a `p_value` on a `normal` row;
   - `review_flag_invalid`: a flag outside the policy's codes.

   None depends on the real data's cell sizes, so a mock run meets them as the real one
   does. A pipeline that writes an impossible truth gets `structure`, not `disclosure`:
   it is a bug in the evidence, not an unsafe figure.
3. **Disclosure.** Two refusals, then the disclosure control. No `double` column holds
   NaN, whatever its role (`nan_value`): NaN is not null, and its payload bits (about
   51) survive Parquet and the rewrite, so a cell that looks suppressed could carry a
   value. A non-null statistic without its evidence is `unsupported_statistic`: its
   truth null, no support cell where it rests on cells, or, for a model statistic of the
   degrees-of-freedom rule or a cluster count with a non-null truth, its estimation rows
   or parameters null. Null-ness is Arrow's
   validity, which is what the rewrite writes. R reads some valid Arrow values as `NA`
   (a NaN whose low 32-bit word is 1954, R's `NA_real_` pattern with room for 21 free
   payload bits; `int32` `INT_MIN`; the `int64` NA sentinel), so both gates read
   validity from Arrow, the R gate through Arrow compute functions, never R's
   conversion: that NaN is `nan_value`, and a sentinel in an integer column is an
   ordinary value. Then the gate writes every count, suppresses and rounds ("The
   disclosure control"); no small cell refuses.
4. **Backstop scan.** Every published value, the gate's counts and rounded figures
   included, is scanned for personnummer and samordningsnummer shapes (10 or 12 digits,
   optional `-` or `+`, a valid month and day or day + 60, not inside a longer digit
   run): strings as written, integers in full, dates as their day number, and doubles by
   their whole-number part (an identifier stored as a number is whole; the digits of a
   fraction would match by chance; a double rounded to 4 significant digits cannot hold
   the shape). This is a backstop only: a pattern scan cannot establish safety (#20),
   and a misclassified column can pass a count threshold (#17). Organisationsnummer
   share the shape and also match. Key-value metadata is not scanned: the gate never
   exports it (below). Check-only and review-flag columns are not scanned either, for
   the same reason.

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

### File caps

Each data file has a byte cap and a row cap (`too_large`). The byte cap applies to the
staged file, read at most the cap plus one byte, and to the rewrite, which is
uncompressed and has no dictionary, so it is the size the export and the review carry;
the row cap applies to the footer's declared rows and again to the decoded rows. The
caps exist for two reasons (maintainer, 2026-11-04): the gate holds each file in memory,
and a human reviews what is published. Neither is a disclosure rule. Every row is under
the same floor, suppressions and rounding at any size, so a larger file publishes more
rows, each as safe as before.

From gate 0.11.0 the caps are policy fields, `max_file_bytes` and `max_rows`, defaulting
to the fixed caps they replace, 8 MiB and 100,000 rows (maintainer, 2026-12-15, #2846).
A trial project's real `support.parquet` came to 90,000 to 120,000 rows and 12 to 16 MB
as the gate writes it, where version 4 had sized it at about 25,000 rows ("Support
cells"), and that `simplify:` note's trigger was reached: splitting the file by `table`
across jobs does not help a project whose one model family is that large, and
compressing the rewrite does not lift the row cap. A cap is a project's to set, as every
disclosure parameter is ("Schemas"), and setting it is the same human, reviewed step as
any policy change: the receipt records the policy's hash, a review against a baseline
written under the old policy shows `same_policy: false`, and a runner server checks the
policy against the project's `[gate]` pin.

Above any policy, both gates keep a ceiling: 1,000,000 rows and 64 MiB a file. A policy
above it is `policy_invalid`. 64 MiB is the binary's bound on a file's decoded Arrow
memory (`MAX_DECODED_BYTES`, not a policy field), and the record cap on a receipt or
review; 1,000,000 rows is the most the maintainer accepts a reviewer meeting in one
file. The review exists to find patterns that risk disclosure, not to read every row
(maintainer, 2026-12-15), so a review page at the ceiling leads the reviewer to the flags,
suppressions and changes rather than load every row: each view of the rendered review
prints every table's counts and one page of one table, flagged rows first ("The
rendered review").

- **A sealed export is read under the ceiling**, not the current policy's caps: a
  review's baseline, the rendered review and the gate-time review decode files that any
  valid policy may have written. A file's identity there is its receipt hash; the
  ceiling only bounds memory.
- **The binary passes only what it can read back.** The effective limit on a file is
  not only its byte and row caps: the binary decodes each rewrite as the review does
  (under the ceiling and the 64 MiB decoded bound) before anything is written, and a
  rewrite it cannot decode is `too_large` on that file. Decoded Arrow memory exceeds
  the rewrite's bytes where the rewrite widens `int32` to `int64` (every `integer` is
  written as `int64`) and where a null, nearly free in Parquet, takes its column's
  full width in Arrow; string offsets and validity add to it. So a wide or sparse file
  near the ceiling can be `too_large` with its rewrite well under 64 MiB. The staged
  file is held to the same decoded bound, with the check-only columns the rewrite
  drops. Without this, such a file passed `check` and then could not be reviewed: no
  gate-time review, a runner that cannot seal it, `review` answering
  `receipt_mismatch`, and a later baseline that compares as all new. R has no decoded
  bound ("Where R cannot match the binary") and its exports are read back only by R,
  so it passes them. At the trial project's sizes (35 MB across its files) the bound is
  far off.
- **The review must fit its record cap.** The binary computes the gate-time review
  before it writes the export, and a review over 64 MiB, the cap `review` reads it
  under, is `too_large` on `export_gate_review.json` (structure), with every flag kept:
  the review is never cut down to fit. It lists row numbers (every new row, every
  flagged row with its codes), so 1,000,000 rows with most of them flagged can reach
  it. A baseline is compared in the review, so here alone a baseline can change the
  result: one that makes the review too large refuses. The R gate writes its review
  after the export and nothing reads it back under a cap.
- **The receipt's record cap is not raised.** A receipt lists suppressed row numbers;
  at 1,000,000 rows with several suppressible columns it can pass 64 MiB, and is then
  `too_large` on `receipt.json` ("Receipt").
- **The report gives the sizes** a runner needs to warn before a cap is reached: the
  caps in effect and each file's staged bytes, rows and written bytes ("Receipt").
  Mock data can have a fraction of the real combinations, so a mock run that passes
  with little room left is worth a warning.

## The disclosure control

The gate perturbs the counts, nulls the small cells and rounds the figures itself, from
true figures the pipeline supplies (maintainer, 2026-12-09; through gate 0.8.0 the
pipeline did all three and the gate refused any miss). The check is a rewriting step:
every published count, every suppression and every rounding is the gate's. It derives
nothing: what is a function of published figures is computed after release, on the
researcher's side ("Publish a minimal set").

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
columns. A null key beside a truth (except on a public unit's exact count, which
reads no key: `exact_units`), a key beside a null truth, a key outside `0..2^26 − 1`,
or a non-zero key on a true 0 (the sum of no keys) is `cell_key_invalid`, a structure
refusal.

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

**One floor of 10.** Every published figure rests on at least 10 true persons: a count's
truth, a statistic's support (and its units, where a row counts another unit), a share's
two counts, each support cell of a model row, and each side of a quantile. The
quantiles' `min_support` is 100, 40, 20, 40 and 100 for p10 to p90 (10 divided by the
smaller tail). [O] assumes a threshold of N = 10 throughout, the Office for National
Statistics' value (pp. 23–24), and its rule of thumb for frequencies asks that counts,
and the mean, median, mode, standard deviation or variance, rest on at least N
observations (p. 32). The floor was 5 through version 2 of the default. A trial project
measured the cost of 10: about 1.7% of its counts and of its statistics, all in tails
and subgroup tables it did not need.

The floor is one parameter, the policy's `min_cell_count`, and it is common to every
published figure: with `aggregates` the only shipped pair, there is no second floor. A
cluster count is floored by it too, in clusters ("Clustered inference").

The noise and the floor are separate parameters, and D stays 5. Under a floor of 10,
every published perturbed count has a truth of at least 10 (a public unit's exact
count, `exact_units`, has no floor of its own; its persons keep theirs) and draws from the p-table's last row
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
  (`statistic_support_too_small`, the quantiles' and a second unit's included), a
  row's support cells (`cell_too_small`, "Support cells"), the residual degrees of
  freedom (`residual_df_too_small`), a cluster count (`cluster_count_too_small`,
  both below) and, by design rather than value, a clustered model's supplied inference
  but a normal interval (`clustered_inference`, "Clustered inference"), and an
  intercept-only fit's inference class, every model statistic but the estimate
  (`intercept_only`, R8 in
  "`aggregates` version 5"), and `r_squared` on a low-rank or unranked model row
  (`few_parameters`, "Exact statistics that solve for N (#2915)"). A count resting
  on persons is floored on them too (`count_units_too_small`). The gate nulls the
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
dropped person of a nested sample. That is why the gate flags dominance for the
reviewer ("The shipped files").

The receipt records the suppressions ("Receipt"): per file, column, rule and, for
`cell_too_small`, the support cell, the suppressed row numbers. Row numbers, schema
names and a cell's name only, no values, as in the review: the cell's name is the
support row's `cell`, a dimension value the export already publishes. It is in the receipt so that the sealed package, and the rendered review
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
knows them. The residual-degrees-of-freedom and cluster rules read the published
counts, not the truths, so they add no third edge (COS ruling, 2026-12-09): on the
truth, whether a row is suppressed would say whether the true N is at least the
parameters plus the floor, a cutoff that moves with each model's rank and, beside a
published N drawn at ±D, can pin the truth ("Residual degrees of freedom on
observations"). The one exact count of something other than persons is a count of a unit
the policy declares public (`exact_units`), floored on its persons ("`aggregates`
version 5"); from version 5 the cluster count is perturbed like any count ("Clustered
inference").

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
check runs in the gate on the published rows less the parameters (below), and nested
samples are protected by the noise rather than checked: no rule compares samples, and
the reviewer still watches for them. The research cost is negligible at the sample sizes
seen, tens of thousands to millions (next point). Small samples, a discontinuity's
bandwidth sample say, use the normal reference, which needs no degrees of freedom.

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
  freedom (published `n_obs` − `rank`, for a model that absorbs nothing), adjusted R²,
  the model's F and its p-value, a Wald χ²'s p-value, and a term's normal- or
  t-reference p-value and interval from `estimate` and `std_error`.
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
are statistics resting on `n_true` and the row's cells, like the estimate. No df guard
is needed. One exception is a wild cluster bootstrap: on G clusters it has at most 2^G
distinct draws, so with few clusters its p-value's resolution reveals G (not N), which
the cluster rule below covers. And a percentile bootstrap bound on a discrete outcome's
mean, or on a difference of such means, is itself a ratio with the exact n, so it falls
under the discrete-outcome limit below, as the mean does.

The rank is the pipeline's, a design parameter. [O]'s degrees-of-freedom rule (p. 68)
runs on the published estimation rows less every estimated parameter, at the floor
plus D (`residual_df_too_small`; "Residual degrees of freedom on observations"). A rank
below 1, a `restrictions` below 1, a negative standard error or test statistic, an R²
above 1, or an `inference` outside its declared values is `design_invalid` (structure).

**Clustered inference: the cluster count is published under the cell key** (maintainer,
2026-12-09; perturbed from `aggregates` version 5, maintainer, 2026-12-17). A
few-cluster t reference needs the number of clusters G, so a clustered model publishes
it, and the reader derives that reference (G − 1 degrees of freedom) after release, as
it derives the others, from the published G.

- *Where.* `clusters`, a gate-written `count` in `coefficients.parquet` and
  `models.parquet` beside `rank`, from two check-only columns the pipeline writes: the
  true clusters (`clusters_true`) and their cell key (`clusters_key`, the sum of the
  clusters' record keys modulo 2^26, from the key store's keys for the cluster unit). A
  model figure repeated on each of the model's rows, as `rank` is, so each row's rule
  runs on that row alone. Both null on an unclustered model.
- *Perturbed, not exact.* Through version 4 the gate published G exact, an integer
  statistic, on the argument that it counts clusters, not persons. A trial project
  showed why that fails (round 4 addendum): a small model clustered by a unit that is
  nearly one per person publishes a G that equals or nearly equals the true persons,
  and undoes the noise on `n_persons`. So G takes the noise like any count: the same
  clusters draw the same noise in every table, and clustering by person gives G's key
  as the persons' key, so the G the gate computes is exactly the `n_persons` beside it
  (and the 2D rule below never releases it). The cost: a
  few-cluster reference on G − 1 moves with up to ±5 of noise, which the reader's
  derivation labels as resting on the perturbed G, as it does for N.
- *The floor applies, in clusters and persons.* `clusters` names `persons: n_true`, so
  the count rule floors it on the persons (`count_units_too_small`), and the cluster
  rule on its own truth (`cluster_count_too_small`, the 2D rule's reason too, so the
  receipt never tells whether the true G was under the floor; review round 1): a model
  on fewer than 10 clusters rests on a handful of units, often small ones
  (households, workplaces). The estimate and standard error stay; the reader has no
  few-cluster reference for them, and the pipeline flags such a model (`few_clusters`).
  It is a model figure: the degrees-of-freedom rule suppresses it with the model
  statistics, and a non-null `clusters_true` without `obs_true` or `params_true` is
  `unsupported_statistic`.
- *What rests on it.* Whenever `clusters` is suppressed, by any rule, the row's
  supplied `p_value`, `ci_lower` and `ci_upper` go with it (`cluster_count_too_small`):
  a wild-cluster figure's resolution (2^G draws) would show the G the gate suppressed.
  A published G does not make resampling inference safe either: with few clusters a
  p-value's smallest attainable value (2/2^G for a two-sided wild-cluster test) is a
  function of the true G, which the published G hides only by its noise (15 true
  clusters published as 10 beside a p-value of 2/2^15 give the 15 back), and an
  interval's bounds come from the same 2^G draws. The gate cannot tell a resampling
  figure from anything but its label, which a project schema may leave out or name
  otherwise, so the rule does not rest on it: on a clustered row (a non-null
  `clusters_true`) the supplied `p_value` is always suppressed, and `ci_lower` and
  `ci_upper` unless the row is labelled `normal` (`clustered_inference`), after the
  cluster rule; a normal interval is published only beside a published G, and the
  reader has the estimate and standard error. A statistic named `p_value`,
  `ci_lower` or `ci_upper` must be a `double` beside the parameter count
  (`schema_invalid` otherwise, R8 in "`aggregates` version 5"), so no type escapes the
  rule. The schema has no draw count independent of G that would let a
  resampling figure through (review rounds 3 and 4, Codex on the p-value and on the
  label; the interval too, failing closed, COS 2026-12-17; `simplify:` suppressed
  whatever the design, until a project needs resampling inference with a fixed number
  of draws, which would need a draw count in the schema and a bound on G).
- *It must not give N.* Every cluster holds at least one of the model's persons, so
  G ≤ N. The gate publishes `clusters` only where its published G ≤ `n_persons` − 2D,
  both as the gate wrote them before it suppresses (`cluster_count_too_small`
  otherwise). Whether G is published then depends only on published figures, so the
  suppression says nothing about the truth; and a published G lies at least D below the
  reader's window for N (the published N less D), and the true G at most D above it, so
  G narrows N no further than the noise does. Through version 4 the rule read the exact
  G, which was the published one; reading the published G keeps the principle (a true G
  of 31 drawn at −1 beside an N published as 40 is published as 30, and a true 29 drawn
  at +2 is suppressed; version 4 suppressed the first and published the second exact).
  The maintainer accepted this rule as it stands, with no condition on the true G
  (2026-12-17). The rule could not run on `n_true`: then a published G would
  tell the reader N ≥ G + 2D, which beside a published N drawn at −D pins the truth.
  Clustering by person gives G = N, never at least 2D below the published N, so it is
  never published; there G is large and the normal reference serves.
- *Invalid.* A `clusters_true` below 1 or above the model's estimation rows
  (`obs_true`; `n_true` in a file without them) is `design_invalid` (structure):
  one-way clustering by cutoff can have more clusters than persons.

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
to version 3 with gate 0.9.0, which no longer reads version 2. Version 4 extends it again
("`aggregates` version 4", gate 0.10.0), and version 5 once more ("`aggregates` version
5", gate 0.13.0): this section describes the shape the three share, with version 4's
columns; what each later version changed, and why, is in its own section.

The format it uses (gate-written counts with `units` and `cell_key`, a closed `values`
dimension, the `review_flag` role, the policy's `cell_key` and `review_flags`) is in
"Schema format" and "Policy format".

**Who writes what.** Every published column is the pipeline's except the counts: the
gate writes those from their truths and keys, nulls what it suppresses and rounds the
doubles. In every file the pipeline also writes the check-only truths, cell keys and
`review_flag`.

| File | Pipeline writes | Gate writes |
|---|---|---|
| `counts.parquet` | keys, `unit`; `n_true`, `n_key`, `units_true`, `units_key`, `review_flag` | `n_persons`, `n_units` |
| `statistics.parquet` | keys, `unit`, `statistic`; `n_true`, `n_key`, `units_true`, `units_key`, `top_1_share`, `top_2_share`, `review_flag`; `value` | `n_persons`, `n_units` |
| `quantiles.parquet` | keys, `unit`, `variable`; `n_true`, `n_key`, `units_true`, `units_key`, `review_flag`; `p10` to `p90` | `n_persons`, `n_units` |
| `coefficients.parquet` | keys, `term`, `inference`; `n_true`, `n_key`, `obs_true`, `obs_key`, `params_true`, `control_n_true`, `review_flag`; `rank`, `clusters`, `estimate`, `std_error`, `p_value`, `ci_lower`, `ci_upper`, `first_stage_f`, `control_mean` | `n_persons`, `n_obs` |
| `models.parquet` | keys; `n_true`, `n_key`, `obs_true`, `obs_key`, `params_true`, `review_flag`; `rank`, `clusters`, `r_squared`, `wald_chi2`, `restrictions` | `n_persons`, `n_obs` |
| `design.parquet` | keys, `parameter`; `n_true`, `review_flag`; `value` | nothing |
| `support.parquet` | the model keys, `term`, `cell`; `cell_true`, `cell_key` | `n_persons` |

The keys are `table`, `year` and `group_1` to `group_3` in the first three files, as in
version 2 (with `unit` from version 4), and `table`, `model`, `outcome` and `group_1` to
`group_3` in the three model files and the support file.

The model rules read their columns by name: `rank`, `restrictions`, `estimate`,
`std_error`, `p_value`, `ci_lower`, `ci_upper`, `r_squared`, `first_stage_f` and
`wald_chi2` as statistics, `inference` and `unit` as dimensions, `n_obs`, `n_units` and
(from version 5) `clusters` as counts; a `clusters` of any other role is
`schema_invalid`. The degrees-of-freedom rule suppresses the model statistics and,
of the counts, only `clusters`: a count that shares a statistic's name keeps its own
rules. A file that holds a column of one of these names and roles gets its rules,
whichever schema declares it; a project schema that names its columns otherwise gets
none of them.

**`coefficients.parquet`**: one estimate per row, a regression term, a comparison of
two groups (a difference in means, a discontinuity, a first stage), or a first-stage F
under its endogenous variable as `term`; the file names `"cells": { "file":
"support.parquet", "within": "n_true" }`:

```json
{ "name": "table", "type": "string", "role": "dimension" },
{ "name": "model", "type": "string", "role": "dimension" },
{ "name": "outcome", "type": "string", "role": "dimension" },
{ "name": "group_1", "type": "string", "role": "dimension" },
{ "name": "group_2", "type": "string", "role": "dimension" },
{ "name": "group_3", "type": "string", "role": "dimension" },
{ "name": "term", "type": "string", "role": "dimension", "required": true },
{ "name": "inference", "type": "string", "role": "dimension", "values": ["normal", "resampling"] },
{ "name": "n_true", "type": "integer", "role": "check_only" },
{ "name": "n_key", "type": "integer", "role": "check_only" },
{ "name": "obs_true", "type": "integer", "role": "check_only" },
{ "name": "obs_key", "type": "integer", "role": "check_only" },
{ "name": "params_true", "type": "integer", "role": "check_only" },
{ "name": "control_n_true", "type": "integer", "role": "check_only" },
{ "name": "review_flag", "type": "string", "role": "review_flag" },
{ "name": "n_persons", "type": "integer", "role": "person_count", "units": "n_true", "cell_key": "n_key" },
{ "name": "n_obs", "type": "integer", "role": "count", "units": "obs_true", "cell_key": "obs_key", "persons": "n_true" },
{ "name": "rank", "type": "integer", "role": "statistic", "support": "n_true", "parameters": "params_true" },
{ "name": "clusters", "type": "integer", "role": "statistic", "support": "n_true" },
{ "name": "estimate", "type": "double", "role": "statistic", "support": "n_true", "cells": true },
{ "name": "std_error", "type": "double", "role": "statistic", "support": "n_true", "cells": true },
{ "name": "p_value", "type": "double", "role": "statistic", "support": "n_true", "cells": true },
{ "name": "ci_lower", "type": "double", "role": "statistic", "support": "n_true", "cells": true },
{ "name": "ci_upper", "type": "double", "role": "statistic", "support": "n_true", "cells": true },
{ "name": "first_stage_f", "type": "double", "role": "statistic", "support": "n_true", "cells": true },
{ "name": "control_mean", "type": "double", "role": "statistic", "support": "control_n_true", "cells": true }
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
across models or samples the persons in any of them; `obs_true`, `obs_key`,
`n_obs` and `params_true` are as in `coefficients.parquet`. Every statistic rests on
`n_true`, and the figures (`r_squared`, `wald_chi2`) rest on the row's support cells
too (its support rows with `term` null): a one-restriction test is its term's (estimate
/ standard error)², so it must be suppressed wherever the term is, and its cells are the
term's. `rank`, `clusters` and `restrictions` are design parameters on `n_true` alone,
as in `coefficients.parquet`. A model row fills `rank` and `r_squared`; a first-stage F
is a `coefficients.parquet` row of its own ("First-stage F per endogenous variable"); a
test row fills `wald_chi2` and `restrictions`; either fills `clusters` when its errors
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

**Support counts for difference rows.** A comparison of two groups rests on both: it
declares each side as a support cell, so a side of 1 to 9 true persons suppresses the
estimate with every inference figure on it (`cell_too_small`), and each side's count is
published from its own persons' keys. A regression term declares its group and the rest
beside it, a continuous term the whole sample ("Support cells").

**Binary control means stay two counts.** A comparison row may report the comparison
group's mean outcome. On a comparison row the comparison group is the other side, whose
persons are `control_n_true`, the pipeline's to write. It is its own column because the
reference group of a regression term is not always the term's complement. A continuous
outcome's mean, or any weighted or fitted value (a kernel-weighted mean, a local
polynomial's intercept at the cutoff), is `control_mean`, a statistic on the control
group's truth and on the row's cells. A binary outcome's unweighted share within the
bandwidth is two support cells, the control persons with and without the outcome, each
gate-perturbed; the reader divides ("A binary outcome's ones and zeros").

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
Under versions 3 and 4 nothing a reader can compute from the package is published, and no
supplied figure uses a reference whose degrees of freedom come from N. The estimates and
standard errors are the pipeline's, and the discrete-outcome case below is their limit.
Field by field:

- **Keys** (`table`, `outcome`, `group_1` to `group_3`, `term`, `model`, `statistic`,
  `parameter`): free strings, the open channel version 2 already has; the backstop and
  the reviewer cover them. `inference` is closed.
- **Support cells' counts**: perturbed counts, each from its own persons' keys. The
  same persons draw the same cell key, so a cell that equals a `counts.parquet` cell
  publishes the same figure there, and differencing gains nothing ("Publish each
  cell's count").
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
parameters. Under version 4:

- The descriptive exports stay in the count, statistic and quantile files; the pipeline
  writes truths and keys, the gate the counts.
- Each discontinuity estimate is a `coefficients.parquet` row: `table` the paper's
  table, `outcome`, `group_1` to `group_3` for the sample, the horizon and the
  specification, `model` the estimator (kernel and bandwidth selector in its name),
  `term` the jump (and for a fuzzy design the first stage, reduced form and instrumented
  estimate as their own terms). The pipeline writes the conventional `estimate` and
  `std_error`, the robust bias-corrected `p_value`, `ci_lower` and `ci_upper` with
  `inference` `normal`, the truth and key of both sides within the bandwidth
  (`n_true`), the estimation rows and parameters, and the row's support cells (each
  side, `above` and `below`, or a group's own sides and the reference group's for a
  fully interacted model). The gate writes `n_persons`, `n_obs` and each cell's count.
  The conventional p-value and interval are the reader's, on the normal reference.
- The mean below the cutoff is `control_mean`, on `control_n_true`, the persons below
  the cutoff; for a binary outcome's unweighted share it is the cells of the ones and
  zeros below the cutoff instead, whose truths split those persons by the outcome.
- The bandwidths, cutoff and polynomial order are `design.parquet` rows; a fuzzy
  design's first-stage strength is a `coefficients.parquet` row with `first_stage_f`.
- The joint test is a `models.parquet` row under its name, with `wald_chi2` and
  `restrictions`; its p-value is the reader's.
- The bandwidth grid and the horizons are nested samples, protected by the perturbed N,
  and flagged `nested_sample` for the reviewer.

## `aggregates` version 4

Two trial projects ran against gate 0.9.0 (2026-12-10/11) and found figures that
version 3 cannot carry, or carries under the wrong rule (#2794, #2673, and a trial
project's report of 2026-12-11). The maintainer's positions (2026-12-11):

- The format must not force a researcher away from a standard specification. Where it
  cannot express a standard design, the toolkit changes. It stays general: kinds of
  figure with their disclosure rules, no project-specific columns.
- The pipeline declares what each figure rests on. The gate checks the declared truths
  and keys, applies the noise and the floor of 10, suppresses and passes. The toolkit
  infers nothing from models, and the gate derives nothing.
- Counts of other units (schools, firms, admission cutoffs) are treated like person
  counts: noise and floor.
- Binned shares of a 0/1 outcome are fine when derived after release from noisy counts.
  Scatter plots of individual points are never published, demeaned or not.

Built in gate 0.10.0 (both gates), with the schema, the policy and the corpus; the
template, the skills and the runner's review page follow ("Building it"). Where the build
settled a detail the design left open, the text says so (COS, 2026-12-11).

### Support cells

**What failed in version 3.** A coefficient row declared one group (`k_true`), and the gate
checked k and n − k against the floor. That fits a pooled comparison, where n − k is
the other side. It does not fit a fully interacted model fitted once on all groups, the
standard way to estimate a discontinuity by background group with one covariance:

- A *level* row (the jump for one group) rests on two cells: that group's persons above
  the cutoff and its persons below. With k the group above, n − k is everyone else in
  the model, so the group's own persons below are never checked: 3 persons below the
  cutoff pass.
- A *difference* row (one group's jump less the reference group's, a linear
  combination) rests on four cells: two groups on two sides.

The trial project could not stage these rows: 25 of its 30 first-stage rows, 20 of 24
horizon rows and half its balance rows.

**The rule.** A row declares any number of support cells, each a true count and a cell
key. The gate floors each cell: when any cell of a row has a truth of 1 to 9, it
suppresses the row's statistics that rest on cells (`cell_too_small`, value-dependent,
replacing `group_cell_too_small`). It writes each cell's perturbed count from its truth
and key, as for any count, and floors that count too (`count_units_too_small`). A true 0
is not under the floor, as for a count ("One floor of 10"): an empty cell singles out
no one. The gate learns nothing about what a cell is: the pipeline declares the cells,
the reviewer sees the declaration in the diff.

**Version 3's rule is the two-cell case.** A version 3 term with group k declares two
cells, the group (k) and the rest of the sample (n − k). Their truths are the same
persons, so the two rules suppress the same rows. A continuous term declares one cell,
the whole sample, as its `k_true` was the whole sample.

**The discontinuity cases.** With `above` and `below` the persons within the bandwidth
on each side:

| Row | Cells | Version 3 |
|---|---|---|
| pooled jump | `above`, `below` | k = above, n − k = below: the same |
| one group's level, from the interacted model | `g_above`, `g_below` | k = g_above, n − k = everyone else: `g_below` unchecked |
| a group's difference from the reference group | `g_above`, `g_below`, `ref_above`, `ref_below` | not expressible |
| a difference in differences, a triple difference | 4, 8 | not expressible |

**Shape: a long support file** (recommended, and the COS's lean). One file,
`support.parquet`, one row per cell:

```json
{ "name": "table", "type": "string", "role": "dimension" },
{ "name": "model", "type": "string", "role": "dimension" },
{ "name": "outcome", "type": "string", "role": "dimension" },
{ "name": "group_1", "type": "string", "role": "dimension" },
{ "name": "group_2", "type": "string", "role": "dimension" },
{ "name": "group_3", "type": "string", "role": "dimension" },
{ "name": "term", "type": "string", "role": "dimension" },
{ "name": "cell", "type": "string", "role": "dimension", "required": true },
{ "name": "cell_true", "type": "integer", "role": "check_only" },
{ "name": "cell_key", "type": "integer", "role": "check_only" },
{ "name": "n_persons", "type": "integer", "role": "person_count",
  "units": "cell_true", "cell_key": "cell_key" }
```

A file whose rows rest on cells names the support file and the truth no cell may exceed
(`"cells": { "file": "support.parquet", "within": "n_true" }`), and each statistic that
rests on them says so (`"cells": true`), in place of version 3's `group`. `within` is
explicit because no other column can be: `control_mean` rests on cells but on
`control_n_true`, and a cell of the treated side exceeds that (settled in the build). A
row's cells are the support rows whose dimensions other than `cell` equal the row's; a
dimension the row's file does not have (`term`, for `models.parquet`) must be null in
the support row. So a coefficient row is matched on its model keys and its term, a model
row on its model keys, and `inference` is not matched: a term published with a `normal`
and a `resampling` interval has one set of cells. `term` is `required` in
`coefficients.parquet`, so no coefficient row matches a model's cells.

The structure rules close the join, so an incomplete declaration fails closed:

- two support rows with the same dimensions and `cell` are `design_invalid`;
- a support row that matches no row of any file naming it is `design_invalid` (a typo
  on the support side would otherwise leave a row with fewer cells, and a passing one);
- a support row's `cell_true` is never null (`design_invalid`): a declared cell without
  its truth would match and pass the floor;
- a cell's truth above the `n_true` of a row it matches, or beside a row whose `n_true`
  is null, is `truth_invalid`, as `k_true` above `n_true` was in version 3: every cell
  is a subset of the model's persons, and one beside no persons is no evidence (settled
  in review);
- the join keeps, per key, only whether a cell has a truth, its largest truth and the
  first small cell in support-file order (the one the receipt names), so its memory is
  linear in the rows however many cells share a key;
- a non-null cell statistic on a row with no cells is `unsupported_statistic` (a typo
  on the row's side).

`required`, a new dimension field, makes a null `design_invalid`. A cell that a typo
moves to another existing term passes these rules; the template guards it, since
`term_counts()` builds a term's row and its support rows from one declaration, so a
cell cannot be staged under another term's keys.

What a cell counts is the pipeline's declaration: the persons whose rows the estimate
rests on. Under absorbed fixed effects those are the persons in groups where the term
varies, so 2 switchers among 200 always- or never-treated persons are a cell of 2, not
of 102; in a weighted fit, only persons with a positive weight count. The gate cannot
check that a declaration is complete, and the toolkit trusts the builder here
(maintainer, 2026-12-11): the research skill states the rules, and the reviewer checks
each declaration against the estimand, as the demeaned profile below shows.

**Against numbered columns** (`cell_1_true`, `cell_1_key`, … on the row):

| | Long support file | Numbered columns |
|---|---|---|
| Cells per row | any | a fixed most (4 fits a difference, not a triple difference) |
| Cell names | a dimension the reviewer reads (`g_above`) | none, or a name column per cell |
| Width | 3 columns, one file | 3 to 4 columns per cell, in each file that uses them, mostly null |
| Published counts | rows of one file, by name | a count column per cell |
| Gate | a join across files: new code in both gates, and the rules above | rules stay row-local |
| Size | one support row per cell: 2 to 8 per row | none added |

The join is the cost, and it is a one-time cost in two implementations; the fixed
most, the unnamed cells and the width are costs every project pays. The size is bounded
by the existing caps, 100,000 rows and 8 MiB a staged file (and 64 MiB decoded): the
trial project's 3,193 estimates at 2 to 8 cells come to at most about 25,000 support
rows. Measured at the build (R arrow, 3,193 estimates times 8 cells, 25,544 rows, all
six key dimensions filled with names of 5 to 31 characters): 0.40 MB as R's
`write_parquet` writes it by default (Snappy, dictionary), 3.95 MB uncompressed without
dictionary (155 bytes a row), and 4.0 MB decoded in Arrow. So the trial shape fits the
byte cap with room even unencoded, and the row cap is the bound that binds first for a
program writing defaults. (A trial project reached the caps with 90,000 to 120,000
support rows; gate 0.11.0 made them policy fields rather than splitting the file, "File
caps".)

**Publish each cell's count** (maintainer, 2026-12-11). A table of discontinuity
estimates shows N on each side, and a reader needs it to judge the estimate. The
trade-off, as weighed:

- *For.* The counts are what a reader reports. Each is perturbed from its own persons,
  so it is as safe as any count in `counts.parquet`, and a cell published twice (the
  same side under two terms) draws the same noise both times. Without them, the reader
  has only the model's N.
- *Against.* More counts of overlapping sets: the pooled `above` beside each group's
  `g_above`. Each difference carries the noise of every count in it, as for margins
  ("Secondary suppression, argued"), but many overlapping cells around one small group
  feed the averaging that is the cell key method's known weakness ("Two known limits").
  A small group's cells are floored like any count, and the reviewer watches the
  overlaps.
- *Not chosen.* Cells check-only: the support file would hold only truths the gate
  floors. Both gates refuse a check-only column no other column names, so that shape
  would need its own schema field for the cell truth; not built.

`n_group` goes: it is the group cell's count, now in the support file.

### A binary outcome's ones and zeros (#2673)

A term on a 0/1 outcome is a share or a difference of shares, and times its group's
published N it gives back the count of ones almost exactly (with a 2% outcome, a group
of thousands holding 3 cases gives 3 ± 0.1). The floor must apply to the ones and the
zeros.

**They are cells of their own** (recommended). The pipeline splits each cell by the
outcome, `above_1` and `above_0` beside `above`, and the gate floors each like any cell.
The gate needs no notion of an outcome, and the rule is the general one. The other
shape, ones and zeros as two more truths on each cell, would add an outcome concept to
the support file for one kind of figure. The template does the split
(`term_counts(..., outcome = y)`), and writes the side as well as its split, so a reader
gets N per side without summing two noisy counts. Cells may overlap; the gate does not
check that they partition anything.

The published counts of the ones and zeros by side are what a reader divides for a
share, so a binned share or a control group's share is derived after release from
noisy counts. `control_with`, `control_without` and their four truth and key columns
go: they are the control side's `below_1` and `below_0`. `control_mean` (a continuous
outcome's mean, or any weighted or fitted value) keeps its own floor on
`control_n_true` and also takes `"cells": true`: a kernel-weighted share of a 0/1
outcome on a control side with 2 cases would otherwise pass beside a suppressed
`below_1`. A weighted share in `statistics.parquet` cannot be derived from counts and
has no cells there, so the template publishes a weighted 0/1 share as a
`coefficients.parquet` row (an intercept-only weighted fit) with its ones and zeros as
cells, never as a statistic.

The cells floor the ones and the zeros; they do not stop a share on a few hundred
persons from giving its exact denominator ("Binary control means stay two counts"):
two nested intercept-only fits, 37 of 100 and 37 of 101, each admit one fraction within
the noise of their published N. So `discrete_outcome` stays for a 0/1 term on a group
of fewer than a few hundred, as for other discrete outcomes, and the reviewer checks
it; the template sets it. What goes is the interim flag for ones or zeros under 10,
which the cells now suppress.

**Binned means of a 0/1 outcome, demeaned within cutoff** (a discontinuity's profile
figure). A bin's plain share is derived after release from the bin's counts of ones and
zeros (`counts.parquet`). The demeaned profile is the coefficients of bin dummies in a
regression with cutoff fixed effects, so it is a `coefficients.parquet` model like any
other: one term per bin. With the cutoff effects absorbed, a bin's coefficient draws on
every cutoff-by-bin cell its cutoffs link it to, not only its own and the reference
bin's: a bridge bin shared by two cutoffs carries a comparison from one to the other,
and 3 ones in a bridge bin at one cutoff can show in a displayed bin at the other. So
each bin's term declares as cells the ones and zeros of every cutoff-by-bin cell of the
model (of its connected cutoffs, where the design splits into parts). Any of them with 1
to 9 suppresses the term; with many sparse cutoffs most bins go, and the plain share
from counts is the figure that remains. Scatter plots of individual points are never
published (maintainer, 2026-12-11). [O] p. 49 calls them generally disclosive, since
each point is one data subject, and treats the plot as a frequency table, no cell under
N; the outright rule is the toolkit's.

**A zero beside a non-empty group is allowed** (maintainer, 2026-12-11). A group of 40
with no ones publishes a share of 0: every person in it is without the outcome, which
[O] calls attribution ("if a group of data subjects share one characteristic", p. 23).
The count rule already allows it (a true 0 publishes 0, so a `counts.parquet` pair of 40
and 0 says the same), and the cell rule follows the count rule: a true 0 is not under
the floor. Making a 0 cell suppress would need the same change for counts, and a
`counts.parquet` table of a rare outcome would lose its empty cells.

### Residual degrees of freedom on observations

**What failed in version 3.** The rule suppresses a row's statistics when the published
N less the rank is below the floor. With absorbed fixed effects (cutoffs, programme
slopes) the rank counts every level, and with repeated persons (one row per cutoff
applied to, per year) the model's rows are many more than its persons. The rank can then
exceed the persons in a well-supported model: up to 1.36 times on the trial's mock data,
which suppressed 87 of 3,193 estimates, all wrongly. Residual degrees of freedom are
rows less parameters, not persons less parameters.

**The rule.** `coefficients.parquet` and `models.parquet` gain the model's estimation
rows as a count, `obs_true` and `obs_key` with a gate-written `n_obs` (below), and a
check-only `params_true`: every estimated parameter, absorbed fixed-effect levels
included, after collinear columns are dropped. On a row where the published `n_obs` less
`params_true` is below the floor plus D (15 under the shipped policy), the gate
suppresses the row's model statistics (`residual_df_too_small`): in
`coefficients.parquet` the estimate, standard error, supplied inference, `first_stage_f`
and `clusters`, in `models.parquet` `r_squared`, `wald_chi2` and `clusters`. The counts,
`rank`, `restrictions` and `control_mean` (on the comparison group, as in version 3)
stay. The scope is named, not found by resolving supports to one truth as both gates did
in version 3: that resolution would find nothing once the rows and the persons are
different truths.

- **On what the researcher knows** (refining the maintainer's 2026-12-11 answer, which
  put the rule on the truths). A decision on true rows less true parameters pins the
  truth: in a cross-section the rows are the persons and the parameters the published
  rank, so a rank of 90 that passes beside a rank of 91 that is suppressed says the
  cohort is exactly 100, whatever the noise. So the decision reads only the published
  `n_obs` and the parameter count, which the researcher knows: the suppression tells a
  reader nothing that the package and the researcher's own specification do not. It
  still fixes the panel misfire, since `n_obs` counts rows, not persons. A cross-section
  writes the persons as its rows, so its `n_obs` is its `n_persons` and the rule is
  version 3's, with the absorbed levels counted and D added (COS ruling, 2026-12-11).
  Under person fixed effects `params_true` counts the persons; a suppression then bounds
  them only where the rows barely exceed the persons, a model with almost one row per
  person.
- [O]'s rule is degrees of freedom of at least N (p. 68), and at least N degrees of
  freedom and N units for any modelled result (p. 71). The published `n_obs` is at most
  D above `obs_true`, so `n_obs` − `params_true` ≥ 10 + D gives true degrees of
  freedom of at least 10 on every draw: the rule meets [O] while it reads only published
  and known figures. The cost is up to 2D degrees of freedom of models suppressed that a
  rule on the truth would pass, negligible beside the trial's panels.
- `obs_true`, `obs_key` and `params_true` are non-null on every row with a non-null
  model statistic (`unsupported_statistic` otherwise), so a missing truth cannot skip
  the rule. `obs_true` is at least `n_true`, and `params_true` at least `rank`, each a
  `truth_invalid` otherwise. `params_true` is named by `rank` (`"parameters":
  "params_true"`), so no check-only column is left unnamed.
- `n_true`, its floor and `rank`'s support on it stay: every statistic still rests on 10
  true persons, and the degrees-of-freedom rule is the second check, against a
  saturated fit.
- `clusters` may exceed the persons (one-way clustering by cutoff, with more cutoffs
  than persons), so its structural bound moves to `obs_true`: a `clusters` above it is
  `design_invalid`. The 2D rule stays on `n_persons` ("Clustered inference"). It keeps G
  out of the reader's window for the persons, and since G ≤ `n_persons` − 2D <
  `n_true` ≤ `obs_true`, it keeps G below the rows too. A model clustered on more
  cutoffs than its persons less 2D never publishes G; its reader uses the normal
  reference.
- Clusters keep their own rule. The degrees-of-freedom rule runs on rows for every
  model, clustered or not.

**Observation counts are published** (maintainer, 2026-12-11). A regression table
reports its observations, and panels are often unbalanced or large. `n_obs` is
perturbed like any count from `obs_true` and `obs_key`, and floored twice: on its own
truth and on the persons. With `n_true` of 1 to 9 it is suppressed with `n_persons`
(`count_units_too_small`): 3 persons over 10 years would otherwise publish about 30
rows beside a suppressed 3, and 30 / 10 gives it back.

- `obs_key` is the sum over the rows of each row's person's record key, modulo 2^26: a
  person on three rows adds their key three times. Same rows, same noise; one row more
  draws unrelated noise, as for persons. A cross-section writes `obs_true` = `n_true`
  and `obs_key` = `n_key`, so `n_obs` equals `n_persons` exactly.
- **The risk.** The noise is per count, not per person. In a panel of T periods with m
  rows missing, `n_obs` is T times the persons, less m, plus at most D, so `n_obs` / T
  gives the persons within (m + D) / T. When that is under one half, every draw rounds
  back to the exact persons: a 30-year panel missing 8 rows does. Two such panels a few
  persons apart give the size of the dropped group.
- **The threat model** (COS, 2026-12-11, in review). The reader knows the panel's design:
  its periods T and its missing rows m (a cohort followed 10 years, those who emigrated
  dropped), as a paper's methods section tells them. Knowing m exactly, the reader adds
  it back: `n_obs` + m is T times the persons plus the noise, so the persons are the P
  with |`n_obs` + m − T · P| ≤ D, and the true persons are the only one when
  T > D + |`n_obs` − `obs_true`|. m adds no uncertainty.
- **The flag** (maintainer, 2026-12-11; the test refined twice in review). The gate
  flags a published `n_obs` with the review flag `balanced_panel` when that test holds
  for the shortest design that holds the rows, T = ⌈`obs_true` / `n_true`⌉ ≥ 2 (fewer
  missing rows than persons). D is the policy p-table's largest noise (`cell_key.d`, 5).
  So every count of 2D + 1 (11) or more rows a person is flagged whatever the draw, and
  below that the draw decides: 40 persons over 10 complete periods published as 400
  leave one multiple of 10 within ±5 and are flagged, as are nested panels of 40 and 41
  persons each 4 rows short and published as 396 and 406 (adding 4 gives 400 and 410,
  and the difference is a person). The gate also keeps the earlier test, for a reader
  who knows only that at most m = |`obs_true` − T · `n_true`| rows are missing: the
  persons are the P with |`n_obs` − T · P| ≤ D + m, and the true persons are the only
  one when T > D + m + |`n_obs` − T · `n_true`|, tested at the two T beside the larger of
  `obs_true` / `n_true` and `n_obs` / `n_true` (T less the right side rises with T until
  T passes both, then falls, so no other T can meet it). It adds a flag only where the
  persons are few against D. History: the design first flagged a panel only when every
  draw gives it back (2 · (m + D) < T), which missed the 400 and 410 pair; the first
  review fix tested the draw with m as uncertainty, which missed 396 and 406. Both gates
  test in integers (`i128`, R's `decimal128`). None when `n_true` is 0. The schema ties a
  count to its persons with the count field `persons` (settled in the build), which also
  floors the count on them; a schema with such a count needs `balanced_panel` among the
  policy's flags. It is a flag, as `dominance` is ("A dominance flag"): the reviewer
  decides; nothing is suppressed. The same test runs on a descriptive row's published
  `n_units` against its `units_true` ("Counts of other units"). A suppressed count gets
  no flag.
- **What it does not catch.** The gate cannot see the design, so it assumes the shortest
  one. A longer design with p or more rows missing (a whole period's worth) gives the
  persons back as readily (the test only gets easier as T grows) and is not flagged.
  Below 2D + 1 rows a person, a draw at the edge of the noise leaves two candidates (405
  for 400 rows over 10 periods), so those rows narrow the persons without pinning them.
  The reviewer reads a panel's design, not only its flags, and a large panel that passes
  the person floor is fine (maintainer, 2026-12-11).

The reader's derivation uses `n_obs` less `rank` as the degrees of freedom only for a
model that absorbs nothing: the published `rank` excludes absorbed levels (below).

**`rank` excludes absorbed levels.** With person fixed effects, a rank that counts them
is the persons plus a few, exact: two published ranks of 112 and 113 over a known year
window give cohorts of 100 and 101. So the published `rank` counts only the estimated,
non-absorbed parameters, the columns a reader sees, and `params_true` carries the full
count for the rule. That is the template's rule, which the gate cannot check beyond
`params_true` ≥ `rank`.

**Multiway clustering.** `clusters` is one number. With two-way clustering (person,
cutoff) the pipeline writes the smaller of the two counts, the G behind the t(G − 1)
reference of Cameron, Gelbach and Miller (*Robust inference with multiway clustering*,
2011). The research skill states it.

**No per-group degrees-of-freedom rule** (maintainer, 2026-12-11). In a fully
interacted model each group's estimates come from its own rows and its own parameters,
so the model's rows less its parameters can be large while one group's are below the
floor. The cells floor that group's persons, not its degrees of freedom. The pipeline
could write, on each row, the rows and parameters of the part of the model the row
rests on; the rule would then run per row. Not done: a group's estimate still rests on
cells of at least 10. Known limit, and a reviewer check: a saturated block (a
ninth-degree polynomial on ten distinct running values on one side) can make a group's
jump one person's outcome while the pooled model has rows to spare; the template flags
such a fit `small_group`.

### First-stage F per endogenous variable

A system with several endogenous variables (one indicator per field, each with its own
instrument) needs one first-stage F per endogenous variable: the conditional F of
Sanderson and Windmeijer (2016), as they define it, with the model's covariance (the
same clustering or robust form as the published standard errors). `models.parquet` has
one per model.

`first_stage_f` moves to `coefficients.parquet` and leaves `models.parquet`. It sits on
a row of its own, keyed by the first-stage model and the endogenous variable as
`term`, so it declares its own cells: each excluded instrument's group and what is left
beside it, as for the instrument's first-stage term. It rests on `n_true` and those
cells. The conditional F also depends on the other first stages, whose instruments the
pipeline lists among the cells too; the gate floors what it is given. With one
endogenous variable and one instrument it is the model's first-stage F, and version 3's
rule holds: it is the square of the instrument's first-stage t, using exactly the
variance behind that term's published `std_error`, the same finite-sample factors
included. With several, the rule is the template's statement of the covariance and
scaling above; the gate cannot check either.

A joint test with a finite-sample reference is a `models.parquet` test row with
`wald_chi2`, `restrictions` and `clusters`. The reader's derivation gives the χ²
p-value and, where `clusters` is present, the F p-value of the same Wald quadratic form
divided by the restrictions, on F(restrictions, G − 1).

### Counts of other units

`counts.parquet`, `statistics.parquet` and `quantiles.parquet` gain a count of a second
unit beside the persons: `unit`, a string dimension naming it (`school`, `firm`,
`cutoff`), check-only `units_true` and `units_key`, and a gate-written `n_units`. Null
on a row about persons only. `unit` is free text, as the other keys are (the open
channel the backstop and the reviewer cover); a closed list would be project-specific.

- **Both floors.** `n_true`, `n_key` and `n_persons` stay: the persons behind the row,
  floored as before. `n_units` is floored on `units_true` and on `n_true`, and every
  statistic on a row with a unit rests on both: with 2 persons, a published count of 20
  person-years would give them back. Twenty person-years from two persons, or ten
  schools holding six pupils, describe fewer than 10 persons, and the person floor
  suppresses them. In the schema, `n_units` names `persons: n_true`, and each statistic
  names `unit_support: units_true`, floored at the statistic's own minimum (a quantile's
  too) where it is non-null; a row names `unit` exactly when it has `units_true`
  (`design_invalid` otherwise), so a unit's statistics never pass without the unit's
  floor (settled in the build). Where the register's units are not persons (a firm
  register), `n_true` counts the protected units, firms, and `unit` is null.
- **Noise.** The pipeline writes the unit's true count and a cell key from that unit's
  record keys. The key store holds keys by unit and id, so a school's key is the same in
  every table, and the epochs are per store as before. Same p-table, same floor of 10.
- **Units that repeat persons.** A count of person-years is a `unit` like any other,
  with its key summed over rows as for `obs_key`. Its statistics rest on the persons
  too, so a mean over twenty person-years of two persons is suppressed. Its count
  divides back to the persons as `n_obs` does, and the gate flags `balanced_panel` on
  the same test (above).
- **Why.** The unit of observation decides what disclosure means ([O] p. 21, "Unit of
  observation": individuals, businesses, households), and statistics about one kind of
  unit can disclose another: SCB's example is grade statistics by school revealing a
  pupil, and pay statistics revealing the firm ([S], section 4.1, "Relaterade objekt",
  p. 31).
- **Groups of persons.** A statistic of a variable defined on a group (a household's or
  family's income, a workplace's size) is shared by every person in the group, also when
  each person's row carries the group's value. It takes the group as its unit like any
  other (`unit = "household"`), so it is floored on the households as well as the
  persons. The gate sees only aggregates and cannot tell a household-level variable from
  a person-level one: declaring the unit is the pipeline's job, checking it the
  reviewer's ([S] section 4.1, above).
- **Clusters stay exact** (maintainer, 2026-12-11, keeping the 2026-12-09 ruling). A
  model's cluster count is a count of other units (persons, cutoffs, schools). Version 3
  publishes it exact, with the floor and the 2D rule, because the few-cluster reference
  needs the exact G: G − 1 degrees of freedom, where a noise of ±5 on 30 clusters moves
  the reference. So `clusters` is a design parameter of inference with its own rules,
  not a count under the noise. Counts of other units in the descriptive files get the
  noise (above). Superseded by version 5 (maintainer, 2026-12-17): G is a count under
  the cell key ("Clustered inference: the cluster count is published under the cell
  key").

### A dominance flag the gate computes

The default has no dominance rule (its stated limit, "The shipped files"). Both sources
describe one for a magnitude (a total or mean of a non-negative variable) over units of
unequal size:

- [O] p. 24: one observation may dominate a statistic, more often a firm than a person;
  p. 65 (concentration ratios), the rule of thumb: no single observation dominates the
  measure by X percent, "often, this is 40 per cent".
- [S] section 5.3, the (n, k) rule, pp. 44–45: a cell is at risk when its n largest
  contributions make up at least k% of its total, often with two parameter sets at once
  ((1,60) and (2,90); (1,50) with (2,70) for a dominant firm). Section 5.2, the p% rule,
  pp. 42–43: a cell is at risk when the second-largest contributor can estimate the
  largest within p% (X − x2 − x1 < p/100 × x1; p often 5, 10 or 15). Both
  are for non-negative variables.

Both rules need only the largest contribution's share of the total, s1, and the two
largest together, s12. So:

- A magnitude statistic in `statistics.parquet` may carry two check-only `double`
  columns, `top_1_share` and `top_2_share`: the largest protected unit's share of the
  statistic's total, and the two largest units' combined share, each unit's rows summed
  first (a person's years are one contribution). The statistic names them (`"dominance":
  ["top_1_share", "top_2_share"]`). Check-only columns become `integer` or `double`; a
  truth or key stays `integer`.
- The combined share is supplied, not summed by the gate, so no comparison depends on
  the gate's floating-point addition: 0.55 + 0.15 is above 0.7 in doubles, 0.5 + 0.2 is
  not. The template computes both shares from the sums, clamps them to [0, 1], and
  writes 0 for both on a zero total.
- Structure: both null or both set, 0 ≤ s1 ≤ s12 ≤ 1, else `design_invalid` (located on
  the first share); a NaN is `nan_value`, as in any `double` column. Null means the row
  is not a magnitude of a non-negative variable, which is the pipeline's declaration:
  the gate cannot tell a magnitude from a mean of a score, as it cannot check a key sum,
  and the reviewer sees the template's step.
- **Non-negative magnitudes only** (COS, 2026-12-11). Both rules are defined for
  non-negative variables ([S] sections 5.2 and 5.3). For a variable that can be negative
  (net capital income, a change, profits and losses), a share of the total is
  meaningless: the total can be near zero or below the largest contribution. There the
  pipeline supplies no shares, both stay null, and the gate never flags `dominance`. A
  magnitude of such a variable over a few dominant units is the reviewer's check, as
  every magnitude was in version 3; the pipeline may set `dominance` itself.
- The policy's `dominance` holds the (n, k) pairs, `[[1, 0.5], [2, 0.7]]`: [S]'s pair
  for a market with a dominant firm (section 5.3, p. 45; maintainer, 2026-12-11). The
  gate flags a row where s1 ≥ 0.5 or s12 ≥ 0.7: [S]'s definition is inclusive ("minst k
  %", p. 44), the worked example on p. 45 says "more than", and a boundary case goes to
  the reviewer at no cost to a figure. `n` is 1 or 2 and `k` in (0, 1] (`policy_invalid`
  otherwise: two shares cannot evaluate a top-three rule); a policy with `dominance`
  must list `dominance` among its `review_flags`, and a schema naming shares needs a
  policy with `dominance` (`policy_schema_mismatch`). The corpus pins a share at exactly
  0.5.
- The gate flags only rows whose statistic it publishes; a suppressed figure needs no
  check. A row's flags are a list of distinct codes: the pipeline's `review_flag` first,
  then the gate's in a fixed order (`dominance`, `balanced_panel`), so a mean over
  person-years can carry both. The review's entry is `{ "row": 3, "codes":
  ["nested_sample", "balanced_panel"] }`, and the rendered review's row `flag` becomes
  `flags`, the same list. Both review formats get a new version.
- **Weights.** A weighted mean is dominated by weight as well as by value: twenty
  contributors pass the floor when one carries nearly all the weight. The shares are of
  the weighted contributions (weight times value), and a weighted coefficient or a
  weighted `control_mean` whose weight sits on a few persons is the reviewer's check;
  the template flags it `small_group`.

**A flag, not a suppression** (maintainer, 2026-12-11). It keeps the human's judgement,
as for the other review checks, and costs no figure. Both sources treat a dominated cell
as a risk cell that is not published as it is; suppression would be a value-dependent
rule like the floor (`dominance_too_high`), suppress-and-pass, one rule and a policy
field away if a project needs it.

### The source id in the receipt

On MONA nothing in an exported package ties it to the code that produced it. The
receipt gains `source` (format version 3), and who supplies it depends on who is
trusted:

- **Runner.** The runner, not the job, passes `check --source <commit>`: the full git
  commit it checked out and the human approved to start. The job cannot change it.
- **MONA** (COS ruling on the maintainer's answer, 2026-12-11). There is no trusted
  caller on MONA: a value the pipeline passes, even one of hex shape, is a channel of
  256 bits from the microdata into the exported receipt, past the backstop. So `run.R`,
  which is pinned toolkit code, computes the id before it runs any project code: it
  calls the gate's `source_hash(root, c("run.R", "src", "data"))` on the uploaded code (`data/`, the project's reference files, when it has one) and
  passes the result to `export_gate(..., source)`. The hash is the SHA-256 of
  `sha256sum`'s lines (`<SHA-256 of the file> <path>\n`) over every regular file under
  the paths, by relative path with `/` separators, sorted by bytes, so `find run.R src data
  -type f | LC_ALL=C sort | xargs sha256sum | sha256sum` gives it too on files with LF
  line endings. Each file is hashed with CRLF read as LF, `run.R`'s rule for its pins:
  a MONA upload may rewrite line endings, and the hash must still match the commit. A
  lone CR stays, since R reads it as a line break: stripping it would let two programs
  that run differently share a hash (COS, 2026-12-11, and review; the shared fixture
  holds a CRLF file and a lone CR). A path is
  `/`-separated names, none empty, `.` or `..` and none holding `\` or `:` (a Windows
  separator or drive), the same grammar in both gates; a link anywhere on a path or under
  it, or a name holding a newline, is an error. Since R's `Sys.readlink()` may not see a
  Windows junction (MONA runs Windows), both gates also resolve each file (R
  `normalizePath(mustWork = TRUE)`, Rust `canonicalize`) and refuse one that lands
  outside the resolved root, so the hash never takes bytes from outside the code (settled
  in the build and in review; `tests/source-hash.json` pins it for both gates). Taken
  before the job starts, it cannot depend on the data. The researcher matches it to a
  commit by hashing that commit's folder the same way
  (`reg-export-gate source-hash DIR run.R src data`, without `data` when the project has
  no `data/` folder).
- `source` is `{"commit": "<hex>"}` or `{"tree": "<hex>"}`, between `policy` and `files`
  in the receipt. A runner `--source` that is not a full commit id (40 or 64 lowercase
  hex digits, SHA-1 or SHA-256 git), or a MONA source that is not 64 lowercase hex
  digits, is `setup` (`source_invalid`), checked after the schema and policy load, so
  after the prior export is cleared, as every setup refusal past the paths check
  (settled in the build: the design's "before the prior export is cleared" could not
  hold, since the gates clear before they load the schema); in the binary a missing
  `--source` is a usage error like any missing required argument. `reg-run local` passes
  `HEAD` (a local receipt is never released).
- The receipt stays unsigned: the id says which code the gate was told of, or found, not
  that the job ran it.
- A baseline's receipt is verified on its `format_version` too (both gates checked only
  `format` before), so a version 2 baseline does not verify and the first review after
  the re-pin shows every row as new.

### Nested samples and linked releases stay a noise argument

A strict subset table beside its superset, 1 to 9 persons apart, is protected only by
the count noise ("N stays perturbed everywhere"). Every count added here (cells, other
units) is perturbed from its own keys, so none reopens it, except that a count of
rows from a balanced panel divides back to its persons (flagged `balanced_panel`,
above). Publishing an exact N beside a mean, or narrowing the noise, would. A
suppression beside a published count of a known superset one person larger pins both
truths (9 and 10); that is one of the two edges version 3 names, and a
rule across releases stays out of scope (maintainer, 2026-12-03; "Review").

### Building it

No project migrates (pre-v1, no shims): a project moves by re-pinning. One schema
version, `aggregates` 4, with `aggregates-min10` 4, read by gate 0.10.0, which no longer
reads version 3. The schema and policy formats stay at version 1 (a gate that predates a
field refuses it, "Schema format"); the receipt goes to format version 3, the review
and its render to their next versions.

What changes (the schema, the policy, both gates, the corpus and the runner's two lines
are built; the template and the skills are next):

- **Schema and policy** (`schemas/`, built): `support.parquet`; `cells` on the
  coefficient and model files and their statistics (`control_mean` included), `group`
  gone; `obs_true`, `obs_key`, `n_obs` and `params_true`; `first_stage_f` on its own
  term rows; `k_true`, `k_key`, `n_group` and the `control_with*`/`control_without*`
  columns gone; `unit`, `units_true`, `units_key` and `n_units` in the three descriptive
  files; the dominance shares (`top_1_share`, `top_2_share`: check-only doubles,
  described as the largest and two largest protected units' shares of a non-negative
  magnitude's total, null for any other statistic, a variable that can be negative
  included); `required` on `term` and `cell`. The policy gains `dominance`, and its
  `review_flags` gain `balanced_panel`.
- **Both gates, together** (Rust reference and `export_gate.R`, to 0.10.0, since every
  MONA project needs the change; built): the cells join and its structure rules,
  `cell_too_small`, `required`, the degrees-of-freedom rule on `obs_true` and
  `params_true` with its named scope on the published `n_obs`, the person floor on
  `n_obs` and `n_units`, the cluster bound on `obs_true`, statistics on two truths
  (persons and units), check-only doubles, the dominance and `balanced_panel` flags as a
  list of codes per row, `source` (the runner's commit, MONA's tree hash, `source-hash`
  and R's `source_hash()`) and the receipt, the baseline's format version, the review's
  flags. `crates/reg-export-gate/DESIGN.md` gets the join, the source and the review
  change.
- **Corpus** (one case per behavior, at its hardest case; built): a group level whose
  own below-cutoff cell is 3 (passes in 0.9.0, suppressed now); a difference row with
  one small cell of four; ones and zeros as cells with a rare outcome; a support row
  with a null truth, an orphan support row and a row without cells (refusals); a panel
  at the boundary, published `n_obs` less `params_true` 14 (suppressed) beside 15
  (passes), with persons fewer than parameters; a cluster count above the persons and
  below the rows (valid); a statistic over 10 units on fewer than 10 persons
  (suppressed); a share at exactly 0.5 (flagged); `balanced_panel` on the published
  count: a complete 10-period panel published as 400 (flagged) beside the same panel
  published as 405 (not), nested 10-period panels 4 rows short published as 396 and 406
  (both flagged), and a 30-period panel 13 rows short at the largest draw (flagged, 2D + 1
  or more rows a person); 3 persons over 10 years (`n_obs` suppressed with
  `n_persons`); the source in the receipt and `source_invalid`. Cases that pin
  `group_cell_too_small`, `n_group` and `control_with` go with the code. The cases are
  `suppress-cell-too-small`, `suppress-binary-outcome-cells`, `structure-support-truth`,
  `structure-support-orphan`, `disclosure-statistic-without-cells`,
  `suppress-residual-df`, `suppress-cluster-count`, `suppress-units-on-few-persons`,
  `flag-dominance`, `flag-balanced-panel`, `suppress-rows-on-few-persons` and
  `setup-source-invalid`, and from review `structure-support-without-parent` and
  `setup-parameters-off-rank`; `tests/source-hash.json` pins the tree hash for both
  gates.
- **Template** (`project-setup`): `cell_key.R` keeps keys by unit and id (a new
  version); `disclosure.R`: `term_counts()` takes a named list of cells per term and
  returns the terms and their support rows from one declaration, splits each cell by a
  0/1 `outcome`, writes `obs_true`, `obs_key` and `params_true`, and sets
  `discrete_outcome` on a 0/1 term under a few hundred persons; `cell_counts()` takes
  the unit; a helper for the two dominance shares; `staging.R` writes `support.parquet`;
  `run.R` hashes the code before the pipeline runs and passes it as the source.
- **Skills**: the research skill's "Regression terms" (cells per term, the discontinuity
  cases above, what a cell counts under absorbed fixed effects and weights), "A binary
  outcome", the demeaned profile's cells, and its derivation helper (degrees of freedom
  from `n_obs` only for a model that absorbs nothing, the clustered test's F); its
  export-gate reference (pins, the disclosure stage, the model files, `rank` without
  absorbed levels, multiway clusters, units that repeat persons); project-setup's pinned
  files and hashes; a plugin version bump.
- **Runner** (`reg-run`): passes `--source` with the commit it ran (`reg-run local`:
  `HEAD`) and the review page reads a row's flags as a list, built with the gates so the
  runner keeps working; the page's polish and the `[gate]` pins move with the release.

Order: this design, reviewed; then both gates, the schema, the policy and the corpus in
one change (the corpus is their shared oracle); then the template, `cell_key.R` and the
skills, which need the new gate to pass a mock run; the runner's `--source` and review
change beside that; a release; the trial project re-pins and stages the rows it held
back.

Not covered here, from the same report: more than three group keys, the mock-data marker
for `.fst` inputs, warnings on mock runs, a job's CPU count and the key marker in the
working tree. They are not disclosure format questions.

## `aggregates` version 5

Round 4 of the trial project's feedback (maintainer rulings 2026-12-16 and 2026-12-17)
changes the default once more, in one schema version: `aggregates` 5, with
`aggregates-min10` 6, read by gate 0.13.0, which no longer reads version 4 (its
`clusters`, a statistic, is `schema_invalid`). The receipt goes to format 4; the schema
and policy formats stay at version 1, the review at 3. No project migrates: a project
re-pins.

- **Five group keys** (R7). `group_4` and `group_5` follow `group_3` in every file that
  has the first three. A study with more breakdowns than that writes them into `table`
  or a group's value. `simplify:` five fixed columns; a list column or a free key set if
  a project needs a sixth.
- **A comparison group's mean is a coefficient row** (R8). `control_mean` and
  `control_n_true` go. A continuous control mean, or a weighted share of a 0/1 outcome,
  is an intercept-only model's `(Intercept)` row: its `estimate` is the mean, and its
  support cell (`control`, the comparison group's persons; for a weighted share, its
  ones and zeros) floors it like any estimate. An unweighted share of a 0/1 outcome is
  never an estimate (review round 6): it is published as two cells, its ones and zeros,
  and the reader divides their perturbed counts ("A binary outcome's ones and zeros",
  "Binary control means stay two counts"). As a coefficient its 4 significant digits
  would give back the true fraction: 13 ones and 18 zeros pass both cells, and 0.4194
  beside a published 32 is 13/31 and no other fraction within the noise. One way to
  publish each kind of mean, and the coefficient path already has every rule a mean
  needs.
- **An intercept-only fit keeps only its estimate** (maintainer ruling, 2026-12-17, on
  review round 4; COS rulings, 2026-12-17, on rounds 5 and 6). An intercept-only fit's
  standard error is the group's standard deviation over the square root of N, so
  published beside the group's standard deviation (a `statistics.parquet` row) it gives
  the true N back (SE = SD/√N), which every count's noise hides; and every figure that
  gives the standard error back does the same. On a row whose `params_true` is 1 or less
  the gate suppresses the whole *inference class* (`intercept_only`) and keeps the
  estimate, the mean. It reads `params_true`, the degrees-of-freedom rule's parameters,
  which is fixed by specification except on a fit whose parameters come only from
  realized fixed-effect levels (accepted residual risk: "Exact statistics that solve for
  N (#2915)"). A model with
  covariates keeps its intercept's inference: there it is not one group's SD over its
  N. The rule runs after the value-dependent and cluster rules and before
  `few_parameters` (which runs last, on `r_squared` alone), so a cell an earlier rule
  reached keeps that reason and a 1-parameter fit's `r_squared` keeps `intercept_only`. Setup
  refuses (`schema_invalid`) a statistic of the class that is not a `double`, or in a
  file without the parameter count (`rank` naming its parameters, beside an `n_obs`
  count), so no file holds a figure the rule cannot reach (review round 4, OPS: fail
  closed).

  **A test across models** (round 6). A `models.parquet` test row may span several fits,
  and its own `params_true` counts them all: a joint test of two intercept-only fits has
  2. Its Wald statistic still solves for their standard errors: with means 8 and 3, SDs
  2 and 3 and noisy counts 31 and 39, a Wald of 520 = 16N₁ + N₂ leaves only (30, 40)
  within the noise. A mixed test is no safer: an intercept-only fit A beside a model B
  with covariates, testing A's intercept and B's slope, has `params_true` 3 and 2
  restrictions, and B's published estimate and standard error leave A's standard error
  to solve for. No rule on a row's own parameters and restrictions tells these apart, so
  `models.parquet` carries a check-only `fit_params_true`, the fewest parameters of any
  fit the row rests on (a model row's own `params_true`; for a test, the smallest of the
  models it spans), named by `wald_chi2` as its `parameters` (OPS and COS, 2026-12-17).
  The rule fires on a row whose `params_true` or `fit_params_true` is 1 or less. Setup
  refuses a `wald_chi2` whose `parameters` is not that dedicated column (none, `rank`'s,
  or a count's truth such as `obs_true`, which a joint test of two intercept-only fits
  would hold at 70; review round 7), and a non-null
  `wald_chi2` beside a null `fit_params_true` is `unsupported_statistic`. The template's
  `model_counts()` computes it from the fits it is given, never from a hand-entered
  number.

  **The class** (`model::INFERENCE_CLASS`, `INFERENCE_CLASS` in `export_gate.R`) is every
  model statistic but the estimate. Each schema statistic, on an intercept-only row:

  | Column | File | On an intercept-only row |
  | --- | --- | --- |
  | `std_error` | coefficients | suppressed: it is SD/√N |
  | `p_value` | coefficients | suppressed: its z or t is estimate/SE |
  | `ci_lower`, `ci_upper` | coefficients | suppressed: a normal interval's width is SE times a known constant |
  | `first_stage_f` | coefficients | suppressed: one instrument's F is (coefficient/SE)² |
  | `wald_chi2` | models | suppressed: on one parameter it is (estimate/SE)², and a test spanning an intercept-only fit solves for its SE (`fit_params_true`) |
  | `r_squared` | models | suppressed: 0 on an intercept-only fit, so it reveals nothing, but it is a model statistic and goes with the class, failing closed |
  | `estimate` | coefficients | published: the mean itself, floored on its cell |
  | `rank`, `restrictions` | both | published: integers fixed by the specification (1, and the tested count), no function of the data |
  | `clusters` | both | a count, under the cell key and the cluster rules, no function of the SE |
  | `value` | statistics, design | not a model statistic and on no parameter count: a descriptive figure or a design setting; descriptive figures that solve for an SE are the reviewer's check below |
  | `p10` to `p90` | quantiles | not a model statistic: quantiles of the variable, on their own support floors |

  A statistic added to a model file joins the class unless it cannot reveal the standard
  error on one parameter; the table says why for each one outside it.

  **What the reviewer checks** (round 6). The research skill states the general rule:
  no set of figures for one sample is published from which the standard error of its
  mean, or its N, can be solved. A descriptive mean of a group carries no standard
  error; a group's SD is never published beside a standard error of its mean (a
  regression's intercept on that group, or the intercept of a model with only a
  treatment dummy, gives N back nearly as well); and a mean, its SD and a second moment
  of the same sample (a mean of squares) are never published together beside a count:
  with the sample SD, SD² − (mean(X²) − mean²) = SD²/N = SE², so the three give N (mean
  0.5, SD 2 and mean square 4.09 give 4 − 3.84 = 0.16 = 4/25, N = 25, beside a
  published count of 26). The reviewer withholds one of them. The
  gate cannot see that figures in different rows or files describe one sample, so this is
  the reviewer's check, not the gate's.
- **Dominance on coefficient rows and on the raw variable** (A2). `coefficients.parquet`
  gains `top_1_share` and `top_2_share`, named by `estimate`, so a control mean (or any
  mean published as a coefficient) is flagged as a mean in `statistics.parquet` is. A
  mean of a transformed non-negative variable (demeaned, standardized, logged) carries
  the shares of the raw variable: a share of a demeaned total is meaningless (the total
  is near zero), but the transformed mean still rests on the same few large
  contributions. The template's helper takes the raw values beside the transformed
  ones; the gate, which sees no values, reads the shares as before ("A dominance flag
  the gate computes").
- **The cluster count under the cell key** (A1). `clusters` is a gate-written count from
  `clusters_true` and `clusters_key`, floored on the persons and, under the 2D rule's
  reason, on the clusters, with the 2D rule on the published figures, which the
  maintainer accepted with no condition on the true G (2026-12-17; "Clustered
  inference: the cluster count is published under the cell key"). An exact G undid the
  noise on a model clustered by a unit that is nearly one per person. A clustered
  model's supplied p-value, and its interval unless labelled `normal`, are suppressed
  whatever G (`clustered_inference`; review rounds 3 and 4): a resampling figure's
  attainable values give the true G back, and the label alone cannot be trusted.
- **Public units counted exactly** (R6). A policy may list `exact_units` (policy
  version 6): units that are not persons and whose counts are public facts, as a
  regression-discontinuity study's cutoffs or a register's municipalities are. On a row
  whose `unit` is listed, `n_units` is published as its truth with no noise and no floor
  of its own: noise on a count the reader can look up hides nothing and costs the
  figure. Everything else stays: the row's persons are floored and perturbed, `n_units`
  is suppressed with them (a count of 12 cutoffs beside 9 persons goes), and a statistic
  on the row keeps its unit floor (`unit_support`), so a mean over 3 cutoffs is still
  suppressed. The key may be null on such a row (`cell_key_invalid` otherwise). The
  persons floor is what keeps the exact count safe, so setup refuses a list that could
  reach an `n_units` without a `persons` link, whose `persons` is not the truth of a
  gate-written `n_persons` in its file, or whose truth any other field of its file
  names but a statistic's `unit_support` (its units and persons swapped, say, even with
  the person count relabelled a plain count, or left out of a file of cutoff counts
  alone, where nothing else would name the persons' truth), which would publish the
  persons exactly (`exact_units_without_persons`; review rounds 1, 2, 9 and 10). The test reads
  which truth each field names, never a role label: a schema author can change a
  label, not what the rule reads. Its `balanced_panel` flag
  reads only published figures: the exact count, and every person count within D of
  the published one, since a flag on the hidden persons would name them (review round
  2; the published-only principle of 2026-12-09). The shipped policy lists no unit:
  whether a unit is public is the project's declaration and the reviewer's check, and a unit wrongly listed (a school, a firm) publishes its
  exact count, which is the cost of the declaration.
- **The cell behind a suppression** (R1). A `cell_too_small` suppression names the
  support cell that triggered it in the receipt and the rendered review (the first cell
  under the floor in `support.parquet` order, not the smallest, so the name says which
  cell without ranking the cells' truths), so the author sees which comparison to
  widen. The name is already published as the support row's `cell`; its count is not
  added. Every other rule's `cell` is null. The cell is named only when the name is
  unambiguous: when the support count's own floor is the only rule that can suppress
  it (it names no `persons`, as the shipped `support.parquet`'s does not, and is not
  named `clusters`), so the first null support count a reader sees is the cell named.
  A project support count that names `persons` could be suppressed for its persons,
  and one named `clusters` by the cluster rule (with no persons, nothing holds it 2D
  below), so the first small cell's name would tell which hidden count met the floor:
  there every `cell` is null (review rounds 2 and 3; COS, 2026-12-17: null, not a setup
  refusal).

The corpus adds one case per behavior at its hardest point: `pass-exact-public-units`
(3 public units published exact beside noisy persons and a school count of 3
suppressed, 12 public units beside 9 persons suppressed, 12 with a +2 key published as
12, a statistic on 3 public units suppressed on its unit floor; 51 public units beside
10 persons drawn at +5 and 11 drawn at +4, both published as 15, both flagged
`balanced_panel` from the published figures alone),
`suppress-cluster-count` rewritten for the perturbed G (a G of 9 drawn at +1 and
published as 10, which passes the 2D rule, suppressed for the true floor under the same
reason; true 31 drawn at −1 beside an N published as 40, published 30; true 29 drawn
at +2, over N − 2D, suppressed; clusters by cutoff above the persons; resampling
inference beside the published 30 suppressed, a normal interval beside it and an
unclustered model's resampling inference published),
`suppress-clustered-inference-unlabelled` (a project schema with no `inference`
label: a clustered p-value and interval suppressed),
`suppress-cell-too-small` (the first small cell named, not the smallest),
`suppress-cell-name-ambiguous` (its twin on a project schema: a support count that
names persons and one named `clusters`, each with a null `cell`),
`flag-dominance` (a control mean as an intercept row, flagged on the raw variable's
shares), `suppress-intercept-only` (a control mean's standard error, normal interval and Wald
statistic suppressed, a covariate model on the same persons keeping all three, and a
joint test over two intercept-only fits, `params_true` 2 and `fit_params_true` 1,
losing its Wald statistic),
`suppress-residual-df` (the cluster count in the degrees-of-freedom scope: suppressed at
14, published at 15),
`disclosure-statistic-without-cells` (a cluster count beside a null `params_true`, on a
second row with no statistics, named beside the statistics without cells),
`setup-clusters-not-count` (version 4's statistic refused),
`setup-supplied-inference-not-double` (a string `p_value` statistic refused, beside the
parameter count), `setup-inference-without-parameters` (a `double` `std_error` in a
file without the parameter count refused; `suppress-clustered-inference-unlabelled`,
which has it, is the twin), `setup-wald-parameters-not-fit` (`wald_chi2` naming
`obs_true` in place of `fit_params_true` refused; the shipped schema is the twin),
`setup-parameters-shared` (`rank` naming a schools truth the estimate also rests on as
its `unit_support` refused: one column, one role),
`setup-exact-units-person-truth` (an exact `n_units` whose truth is the file's
person truth refused) and
`suppress-r-squared-low-rank` (`rank` 2 with absorbed fixed effects, `params_true` 10,
loses `r_squared` as `few_parameters`, pinning that the rule reads published `rank`,
its twin at `rank` 3 keeps `r_squared`, and a null `rank` loses it),
`setup-policy-without-r-squared-min-rank` (a policy omitting `r_squared_min_rank`
refused as `policy_invalid`), and `setup-policy-duplicate-r-squared-min-rank` (a policy
repeating `r_squared_min_rank` as 2 then 3 refused as `policy_invalid` in both gates).

### Exact statistics that solve for N (#2915)

Exact statistics published beside a perturbed count can narrow or pin the true N even
at 4 significant digits (maintainer ruling, 2026-12-20). Under the threat model
(accidents, not hostile readers; maintainer ruling 2026-12-15), the toolkit adds one
gate rule on a public design fact, three template and research-skill defaults, one
reviewer reminder, and leaves the rest to the reviewer as accepted residual risk, with
no separate audit command.

- **Low-rank R² (`few_parameters`, gate rule G2).** On a model row, `r_squared` is
  suppressed when the published `rank` is below the required `r_squared_min_rank` (3 in
  the shipped policy, i.e. `rank` ≤ 2) or null, running last (after `intercept_only`) so
  a 1-parameter fit keeps `intercept_only`. On a 2-parameter classical OLS fit, R² beside
  the slope and its
  standard error gives N = 2 + t²(1 − R²)/R² (local analysis beside [O] p. 68). The rule
  reads only the published `rank` (never `params_true`, which counts realized
  fixed-effect levels after collinear columns drop), so neither outcome reveals anything
  not already published. Cost: `rank` excludes absorbed fixed-effect levels, so a model
  with absorbed fixed effects and one or two non-absorbed slopes also loses `r_squared`.
  Ships in policy `aggregates-min10` version 7 (`r_squared_min_rank: 3`, tightening
  version 6 under the same name) and gate 0.15.0 (both Rust and R; both require the field
  and refuse omission or duplication as `policy_invalid`, and an older closed gate such
  as 0.14.0 refuses policy 7 as `policy_invalid`).
- **Template and research-skill defaults (not gate rules):** no mean of a nonlinear
  function of a variable (X², log X) beside its mean and SD, and one SD convention only
  (F1: S1, S7); no R² of a dummy-only model beside its group means and SDs (F6: S6;
  [O] p. 67); quantiles on an integer scale use `type = 1`, no interpolation (F7: S8;
  [O] p. 35). No total beside a mean or count (F2: S2) is already the rule.
- **Accepted residual risk (left to the reviewer).** Each combination below is checked
  by the reviewer ("watch for figures that pin a group's exact N, especially across
  repeated exports and partitions (a Total row beside all group means)") rather than
  blocked by the gate, under the accidents threat model and because blocking it in the
  gate would damage ordinary research outputs or require cross-row, cross-file or
  cross-export links the schema does not carry:
  - **F3 (S3, S11, S12 — discrete outcomes: shares, discrete means/SDs, unweighted share
    differences):** left to the reviewer (`discrete_outcome` flag on small groups;
    unweighted 0/1 shares already publish as counts) because the gate cannot tell a
    discrete scale from a continuous one and banning means or SDs of integer variables
    would block ordinary descriptive tables.
  - **F4 (S4b, S4c, S5, S5p — dummy-only intercept or difference SEs and stand-alone
    tests beside group SDs):** left to the reviewer (`intercept_only` covers
    single-parameter fits) because suppressing inference on 2-parameter models in the
    gate would strip every simple difference-in-means and bivariate regression SE
    (2026-12-17 covariate boundary).
  - **F5's nested parts (S9b, S9c — R² beside an overall classical test of all slopes,
    or two nested classical OLS fits on the same rows beside the added term's t):** left
    to the reviewer (`few_parameters` covers S9 at `rank` ≤ 2) because the schema does
    not link a test row or reduced fit to its full model, and dropping R² from all
    models would cost standard model summaries.
  - **F8 / S13 (group means beside their pooled mean, e.g. a Total row beside all group
    means):** left to the reviewer because the schema carries no partition link across
    rows, and banning a Total row of means would break ordinary summary tables.
  - **G1's `intercept_only` residual risk:** `intercept_only` reads `params_true` and
    `fit_params_true`, so on a fit whose parameters come only from realized fixed-effect
    levels, the `intercept_only` reason can distinguish one observed level from two;
    kept because the standard error it removes is a direct pin (S4a). Nested samples and
    repeated exports (S10, S14) remain reviewer checks ("Nested samples and linked
    releases stay a noise argument").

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
  `units_required`, `exact_units_without_persons`, `source_invalid`,
  `export_not_writable`, `move_failed`,
  `internal_error` (Rust: an IO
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
`cell_too_small`, `residual_df_too_small`, `cluster_count_too_small`), and
`clustered_inference`, `intercept_only` and `few_parameters`, suppress and pass; they are never refusals.
They are rule names in the receipt's record of suppressions.

`schema_version` and `policy_version` mean a `format_version` this gate does not read.
`source_invalid` means a source that is not a full commit id (the binary's
`--source`) or 64 lowercase hex digits (the R gate's `source`, a tree hash; "The source
id in the receipt"). `policy_schema_mismatch` means the policy does not fit the schema:
it names another
schema name or version, a column's `min_support` does not exceed `min_cell_count`, or
the schema has a `review_flag` column and the policy no codes, names dominance shares
and the policy no `dominance`, or has a count naming `persons` and the policy no
`balanced_panel`. `paths_overlap` means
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
policy's name, version and hash, the source id ("The source id in the receipt"), the
SHA-256 of each file the gate wrote, and the gate's suppressions by file, column, rule,
cell and row number: no values, counts or messages. `cell` names the support cell that
triggered a `cell_too_small` suppression (the first of the row's cells under the floor,
in `support.parquet` order), a name the schema's `cell` dimension carries and the
reviewer already sees, never its count, and only where it is unambiguous ("`aggregates`
version 5"); it is null for every other rule (format 4, from
`aggregates` version 5). Anyone downstream (the agent, a
co-author, a replication) can check the files against it with any SHA-256 tool. That is
integrity, not authenticity: the receipt is unsigned, so it shows the files match what
the gate wrote, not that the gate ran. The author's staging files do not match it: they
are not what was exported. The runner seals an export by its receipt's hash, so a
changed receipt fails verification like a changed data file. Its format is fixed by the
toolkit, not by the schema:

```json
{
  "format": "reg-export-gate/receipt",
  "format_version": 4,
  "gate": { "implementation": "rust", "version": "0.13.0" },
  "schema": { "name": "aggregates", "version": 5, "sha256": "…" },
  "policy": { "name": "aggregates-min10", "version": 6, "sha256": "…" },
  "source": { "commit": "…" },
  "files": [
    {
      "name": "coefficients.parquet",
      "sha256": "…",
      "suppressed": [
        { "column": "n_persons", "rule": "count_units_too_small", "cell": null, "rows": [4] },
        { "column": "estimate", "rule": "cell_too_small", "cell": "below", "rows": [2, 3] }
      ]
    }
  ]
}
```

`implementation` is `rust` for the binary and `R` for the MONA check, each with its own
version; `source` is the binary's `commit` and the R gate's `tree`. Files are listed in
schema order, and each file's `suppressed` by column in schema order, then rule, then
cell (null first, then by name); rows are 1-based row numbers of the file, ascending. There is no timestamp, so a rerun over
the same data under the same gate version (for R, the same arrow release) writes the
same receipt. Hashes are of the file bytes the gate wrote; the schema and policy hashes
are of the JSON files as read. A receipt lists row numbers, so it can grow past the data
files' byte cap: both gates write and read back a receipt, and the binary its gate-time
review, up to 64 MiB, and a receipt over that is `too_large` (structure) on
`receipt.json`, so the gate never writes one it or the runner cannot read.

Reports, logs and diagnostics go in a `.diagnostics/` folder beside the output folder
and are never exported. The gate writes one, `.diagnostics/export_gate_report.json`: the
gate version, `result` (`pass` or `refused`), `code` and `findings` (`file`, `column`,
`position`, `rule`, each but `rule` null where it does not apply), and the sizes the run
reached, on a pass and on a refusal ("File caps"):

```json
{
  "caps": { "max_file_bytes": 8388608, "max_rows": 100000 },
  "files": [
    { "file": "support.parquet", "staged_bytes": 612034, "rows": 24811,
      "written_bytes": 3846122 }
  ]
}
```

- `caps`, the caps in effect (the policy's, else the defaults); null when the run
  refused before the policy loaded.
- `files`, one entry per schema file in schema order: empty before the structure step
  (any setup or inventory refusal up to it), and kept from it on, so a later refusal,
  `move_failed` included, reports them: `staged_bytes`, the staged file's size on
  disk (a stat beside the capped read, so a file over the byte cap shows its real size;
  null for a file gone since the inventory); `rows`, the rows its footer declares, null
  where the footer was not read (a file over the byte cap, or not Parquet);
  `written_bytes`, the rewrite's size, null
  unless the run reached the rewrite, and set on a rewrite that is `too_large`.

Sizes and counts only: no value and no name the schema does not declare. A runner reads
them to warn when a file nears a cap. On a pass the review goes beside the report
("Review").

## Review

After a pass the gate writes `.diagnostics/export_gate_review.json` beside the report
(#2725). It tells the human reviewer what changed since an approved export,
the baseline, so they read only what is new or changed. It never changes a pass or a
refusal but in one case, a review too large to read back ("File caps"): the gate reads
the baseline only after a full check of all of staging, and an unchanged table is
checked like any other. Every run that writes a report first removes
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
  "format_version": 3,
  "gate": { "implementation": "rust", "version": "0.11.0" },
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
      "flags": [{ "row": 4, "codes": ["nested_sample", "dominance"] }]
    }
  ]
}
```

Rows are 1-based row numbers: `new` and `changed` number rows in this export, and
`removed` and `baseline_row` number rows in the baseline. `baseline` is null when none
was given. `same_schema` and `same_policy` compare the baseline receipt's hashes with
this run's, and are null when the baseline does not verify. `flags` are each flagged
row's codes, the pipeline's then the gate's, by row of this export ("Review flags"). The
review holds no value, only row numbers, schema column names, flag codes and hashes, so
it is no more disclosive than the report. The rendered review pairs it with the two
exports to show values ("The rendered review").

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

- **Shape.** `review_flag` is a role: a check-only `string` column, at most one per
  file, holding null or one code from the policy's closed `review_flags` list. A code
  outside the list is `review_flag_invalid` (structure); a schema with a `review_flag`
  column under a policy without `review_flags` is `policy_schema_mismatch`. There is no
  free text: a free-text flag would be a channel from the pipeline into the review that
  could carry values, and the review holds none.
- **Codes** of `aggregates-min10` (maintainer, 2026-12-09), each naming a reviewer check
  of this note: `small_group` (a figure on a group or a complement just above the
  floor), `nested_sample` (one of samples a few persons apart), `sensitive_outcome` (a
  special category of personal data: health, crime, ethnicity and the like),
  `few_clusters` (a clustered model on few clusters: below the floor, where the gate
  suppresses the cluster count and supplied inference but keeps the standard error, or a
  few dozen at most, where each cluster weighs much and the reviewer checks what a
  cluster is), `discrete_outcome` (a mean, a difference, a standard error or a
  resampling bound of a discrete outcome on a group of fewer than a few hundred) and
  `dominance` (a magnitude over units one of which may dominate), and the gate's
  `balanced_panel` (a count of rows that divides back to its exact persons). The
  pipeline writes one code per row: a row at more than one risk takes the one whose
  check is most at stake (the template's order), since a list would make the column a
  set the review must compare. The gate adds its own codes after it, each once, in a
  fixed order (`dominance`, `balanced_panel`; "A dominance flag the gate computes",
  "Observation counts are published"), so a row's flags are a list.
- **Where it goes.** The gate checks the code and drops the column in the rewrite, like
  any check-only column: it is never exported, never in the receipt and not scanned by
  the backstop (its values are the policy's). The gate writes the flags into the review
  (`.diagnostics/export_gate_review.json`): per file, `"flags": [{ "row": 3, "codes":
  ["nested_sample", "balanced_panel"] }]`, by row number of this export, whose key is
  the row's dimension cells. Flags never reach the agent: the review is the human's, the
  runner's agent API serves no review content, and on MONA the review stays in
  `.diagnostics/`.
- **On the review page.** The flags are not in the sealed export, so the runner keeps
  the gate-time review with the run (sealed with it, recorded by hash, never part of the
  package) and passes it to the renderer, which checks that it names the export's
  receipt. The render gives each row its `flags`; the page shows a pill per code, a
  stronger one when a flagged row is `changed` or `new` against the baseline, and a
  "flagged only" filter. A removed row has no flag: flags are this export's.
- **Column-level flags: not now.** A schema could mark a whole column as risky, but the
  default schema is the same for every project, so a column flag there would flag every
  project's values, and a project's own schema gets the same effect by flagging every
  row. Add one if a project schema needs it.

### The rendered review

The review JSON holds row numbers, not values, and the gate's Parquet reader is its own.
So the gate renders: `reg-export-gate review` (the crate's DESIGN.md) takes a sealed
export, its receipt hash, the schema, the run's gate-time review (for the flags) and
optionally a baseline export and its receipt hash, compares them as the review does, and
prints one view of the review: every table's counts, and one page of one table's rows
with their values, suppressions and flags. The runner shows it and never reads Parquet
itself. It is computed when the page is shown, so a baseline that another approval has
moved is compared afresh.

A view is three optional flags, the review page's own query: `--table FILE:TABLE` (the
file's place in the schema and the table's place in the file, both 0-based), `--start N`
(with a table only) and `--flagged`. Without `--table` no table is open, which is how
the page starts (maintainer, 2026-12-16: every table starts collapsed). A table is the
rows of one `table` value, the export's rows then the baseline's removed ones, in
first-appearance order (a null and an empty string apart); a file without a `table`
column is one table.

```json
{
  "format": "reg-export-gate/review-render",
  "format_version": 3,
  "gate": { "implementation": "rust", "version": "0.13.0" },
  "receipt": "<SHA-256 of the export's receipt.json>",
  "baseline": { "receipt": "…", "verified": true, "same_schema": true, "same_policy": true },
  "page_rows": 200,
  "files": [
    {
      "name": "coefficients.parquet",
      "status": "changed",
      "suppressed": 3,
      "columns": [{ "name": "table", "type": "string", "role": "dimension" }],
      "tables": [
        { "table": "table_1", "rows": 4, "changed": 1, "new": 1, "removed": 1,
          "flagged": 1, "suppressed": 1 }
      ]
    }
  ],
  "open": {
    "file": 0, "table": 0, "start": 0, "total": 4, "cells": ["below"],
    "rows": [
      { "status": "new", "row": 3, "values": ["…"], "flags": ["nested_sample"],
        "suppressed": [{ "column": "estimate", "rule": "cell_too_small", "cell": 0 }] },
      { "status": "changed", "row": 2, "baseline_row": 2, "columns": ["estimate"],
        "values": ["…"], "baseline_values": ["…"] },
      { "status": "removed", "baseline_row": 7, "baseline_values": ["…"] },
      { "status": "unchanged", "row": 1, "values": ["…"] }
    ]
  }
}
```

- `baseline`, the file and row statuses, the row numbers and the changed columns are
  exactly what the review JSON gives for the same two exports: the render is the review
  plus values, from the same module.
- `suppressed` is the receipt's record: a file's count of suppressed cells, a table's,
  and on each row its suppressed columns, rules and (for `cell_too_small`) the cell
  that triggered it, so the page tells the gate's nulls from the pipeline's and the
  reviewer sees which cell was small. The open page lists each named cell once
  (`cells`) and a row's suppression gives its place there, so a long name is not
  repeated on every row it reaches (review round 2).
- `flags` are the row's review flags from the gate-time review, absent when none. A
  removed row has none: flags are the current export's.
- `columns` are the schema's published columns in order, with type and role.
- `tables` gives each table's value (`null` without a `table` column) and its counts
  over every row, whatever the view: rows, changed, new, removed, flagged and
  suppressed cells. So every count, flag and change of the whole export is on every
  view.
- `open` is the open table's page, `null` when no table is open or the place is past
  the end. Its rows are ordered flagged first, then changed, new and removed, then the
  rest, each group in file order (the export's rows, then the removed ones), and it
  holds at most `page_rows` of them from `start`. `total` counts the open table's rows
  in the view (its flagged rows under `--flagged`); a `start` past the last page gives
  the last page, and `start` says which. Every row is reachable by paging: the order
  is fixed for a given export, baseline and view, so the same view gives the same
  bytes.
- A value is `null`, a JSON string of decimal digits for an `integer` (no reader loses
  an `int64`), a JSON number for a `double` (its shortest decimal that reads back to the
  same double; an infinity, which JSON has no number for, is the string `Infinity` or
  `-Infinity`), a string, a boolean, or a `date` as `YYYY-MM-DD`.

A view's output is the table list plus one page, whatever the export's size; its memory
is one decoded copy of each export file and of its baseline file; its CPU is still the
whole comparison. Measured at the ceiling (one synthetic `counts.parquet` of 1,000,000
rows in 20 tables against a baseline of the same shape, 1% changed, 0.1% new and
removed, about 1,000 flags; release build, 2026-12-17): 1.3–2.3 s and
907 MiB peak RSS a view, under the 1 GiB a render may use (maintainer, 2026-12-16);
16 KB of JSON for the table list alone, 98 KB with a page open. Format 2, which printed
every row, took 3.0–3.9 s, 3.12 GB and 265 MB of JSON at the same size. The memory is
the decoded rows (a `Cell` is several times its Arrow size), so a file at the decoded
cap with more short strings or nulls comes nearer the budget; past it, the comparison
moves to Arrow arrays. `simplify:` each view compares the whole export again; cache the
ranked rows per receipt pair if a view at the ceiling takes more than about 5 s.
`simplify:` the table list is not paged (tables are model families, dozens to a file);
page it if a real export has more than about 1,000 tables in a file.

It never carries a true figure or a cell key. Its inputs are sealed exports, the gate's
rewrites, which hold no check-only column, and the gate-time review, which holds row
numbers and closed codes; it takes no staging folder. Its values are
what the export releases and what an earlier approval released.

## Output format

One Parquet file per schema file, readable from Rust and R. Outputs are Parquet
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
receipt: it names the binary version the R file imitates (0.15.0, the binary's version too;
`crates/reg-export-gate/DESIGN.md`, "The R gate follows"). The R file may lag the binary;
the corpus marks a case with `gate_min`, and the R run skips a case past its version.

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
- **Three names.** Sourcing defines `EXPORT_GATE_VERSION`, `export_gate()` and
  `source_hash()`; the helpers live in their closure, so the file does not clutter the
  pipeline's environment.
- **`source_hash(root, paths)`** gives the tree hash `run.R` passes as the source ("The
  source id in the receipt"). It installs digest first where `tools::sha256sum` is
  missing, as `export_gate()` does, and stops with an error on a link on or under a
  path, a path that is not plain names under `root`, or a name holding a newline; R
  cannot tell a FIFO or device from a file, so one in the code folder would block the
  read.
- **`export_gate(staging, output, schema, policy, source, baseline = NULL,
  baseline_receipt = NULL)`** returns `"pass"` invisibly, or signals an error of class
  `export_gate_refusal` with `$code`, so a refused gate fails the pipeline. The console
  shows the code and the findings (rules, files, columns). The `.diagnostics/` folder is
  `dirname(output)/.diagnostics`.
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
  - No 64 MiB bound on decoded memory: arrow R gives no decoded size on arrow 9. So R
    neither refuses a staged file nor a rewrite on it, and it has no review record cap:
    near the ceiling a wide or sparse file the binary refuses can pass here ("File
    caps").
  - The rewrite's bytes differ from the binary's (arrow writes `ARROW:schema` and its
    own `created_by`), so a rewrite within a few hundred bytes of the byte cap can be
    `too_large` in one gate only.
  - The rewrite cap is checked on the files written into the new folder, so a folder
    that cannot be created is `export_not_writable` before `too_large`; the binary
    checks the rewrite in memory first.
  - Links in staging and in a review baseline go unseen on Windows (`Sys.readlink()`).
  - Integer truth rules compare in Arrow's `decimal128`, R's stand-in for `i128`,
    verified on arrow 26; arrow 9 has decimal arithmetic and comparison, untested here.
    The disclosure control also uses `min_element_wise` and `if_else`.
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
policy files the server's configuration names: a stock file by its name, from the files
the pinned gate ships ("The shipped files"), or a hand-written file by
its path. The
project's committed `runner.toml` pins those by name, version and SHA-256 (the policy
by its own name, `aggregates-min10` for the default); the runner compares the pins with
the configured files before the job starts, and refuses the run on a mismatch. The job
never names the gate's files or folders and never sees the output. That makes the check
the guard. The rest is the runner's:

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

`tests/cases/<case>/case.json`, one behavior per case, run by `scripts/gate.sh r` (and
CI's `r` job) through `tests/testthat/` for the R gate and `tests/parity.R` for direct
R-vs-Rust cross-checks, and by the Rust crate's `corpus` test (which also runs
`check-config` on each case that names both files: it refuses `setup` with the case's
findings where the case refuses on its schema or policy, and passes otherwise). Manual
runs of `tests/testthat/` also accept `REG_EXPORT_GATE` naming a `reg-export-gate`
binary to run both gates under the same per-case assertions. `tests/parity.R` compares
both gates directly over every corpus case (outcome, located findings, report caps and
staged file sizes/rows, every published Parquet file's schema, Arrow types against the
schema type mapping, null validity and cell values across all columns including
unchanged dimension values against the staged fixture, receipt after validating each
`gate` and `source` object exactly and per-file Parquet hashes, and review after
validating each `gate` object), failing on any disagreement or skipped case. It is data:
every expectation is in the JSON.

- `description`: the behavior, and so the regression that breaks it.
- `schema`, `policy`: paths relative to the case folder, or null for "not given". The
  shipped pair is `../../../schemas/aggregates.schema.json` and
  `../../../schemas/aggregates-min10.policy.json`; cases that need only some valid pair
  use the corpus pair in `pass-minimal/` (`schema.json`, `policy.json`: persons by year
  and group, a mean by year, the shipped p-table, a floor of 10 and 4 digits); a setup
  case carries its own beside `case.json`.
- `candidate`: the staging folder, by file name. A Parquet file is `{"columns":
  [{"name", "type", "values", "metadata"}], "metadata": {...}, "inner_bytes": "..."}`
  with Arrow types `int32`, `int64`, `double`, `string`, `bool`, JSON `null` for a null
  cell and `"NaN"` for NaN in a `double` column. In a `double` column, `"0x"` and 16 hex
  digits is the value with exactly those IEEE 754 bits (high byte first), except
  `0x8000000000000000` (-0), which is int64's NA and becomes a null. The optional
  `metadata` are the column's and the file's key-value metadata; `inner_bytes` is text
  spliced in just before the footer, where readers skip it. A column's optional `repeat`
  is how many times its `values` follow one another. Other entries are `{"text": "...",
  "repeat": n}` (raw bytes, `repeat` optional) or `{"folder": true}`.
- `output_before`: the output folder before the run, in the same form (optional).
- `baseline` (optional): an approved export to review against, `{"candidate": {...},
  "schema", "policy", "tamper"}`. The runner first passes its `candidate` through the
  same gate (under its own `schema` and `policy`, paths relative to the case folder,
  else the case's) into a folder beside the output, then names that folder and its
  receipt's hash as the case run's baseline. The hash is the gate's own: R and Rust
  write different bytes. `tamper` names a file that gets one byte more after that run,
  so the baseline no longer verifies. The two runs share the diagnostics folder, so a
  refused case also shows that no earlier review is left.
- `gate_min` (optional): the oldest gate version that implements the behavior the case
  pins. The Rust runner fails a case whose `gate_min` is above its own version, since
  the reference implements every case. The R runner skips it while `gate_min` is above
  `EXPORT_GATE_VERSION`, naming the version needed, and runs it once the R file catches
  up. A binary named by `REG_EXPORT_GATE` must be at least every case's `gate_min`.
- `sentinels` (optional): distinctive true values the case's check-only columns hold
  (for example 7340033). They are asserted absent from the report and from every file
  the gate wrote, both as decimal text and as little-endian `int64` bytes. Small truths
  such as 4 appear in any file by chance, so only distinctive values can be checked this
  way.
- `source` (optional): the source id the case runs under, else a fixed 64-hex value,
  which the binary takes as a commit and the R gate as a tree hash; the receipt is
  asserted to carry it, as `commit` or `tree` by gate.
- `expect`: `{"result": "pass"}`, or `{"result": "refused", "code", "findings":
  [{"file", "column", "position", "rule"}]}` (an absent key is null) with `"output":
  "unchanged"` when the output folder is not the gate's to clear. A pass may also give
  `"export": {file: {column: [values]}}`, the published values of the gate-written and
  rounded columns (a JSON integer or number, `"0x"` and 16 hex digits for a double by
  its bits, or null); `"suppressed": {file: [{"column", "rule", "cell", "rows"}]}`, the
  receipt's record (none for a file not given); and `"review": {"baseline": {"verified",
  "same_schema", "same_policy"}, "files": [...]}`, the review less what differs by gate
  (the hashes, the implementation), each file's `flags` empty unless given. Both
  `export` and `suppressed` compare as values, so one expectation holds for both gates.

Every case asserts that the report's string values hold no author string, no metadata or
inner bytes, and no file or column name the schema does not declare; that its `caps`
are the policy's and its `files` the staged files' sizes (on a pass, also the exported
files' sizes and rows), with the report's shape exact (its keys, its findings' keys,
and every size and count a number or null); and that staging is left as it was. A
refusal asserts the code, the exact findings, no export and no review. A pass asserts
the output folder holding exactly the schema's files and `receipt.json`, no
key-value metadata and none of the candidate's metadata or inner bytes in the exported
files, the receipt's hashes recomputed from the files as they landed, and a second run
writing the same receipt. It also asserts the published values (`expect.export`), the
suppressions (`expect.suppressed`) and the review: its `expect.review`, or, without
one, no baseline and every row of every file `new` and unflagged; the receipt it names
is the export's. The Rust
runner also holds the report, the receipt, the review and the binary's stdout to their
goldens exactly (no field beyond those the format names), and checks that each exported
file decodes to exactly the schema's published columns. The rendered review is Rust
only, so its golden is the crate's (`tests/review/`). `tests/source-hash.json` is the
tree hash's fixture (files, paths, the shell's hash), which both gates' suites check.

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
