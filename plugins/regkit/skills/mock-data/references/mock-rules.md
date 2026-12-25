# `mock_rules.json` reference

The rule fields beyond the example in [SKILL.md](../SKILL.md). `reg-mock compile`
refuses a rule that breaks a constraint here, naming it, where and what to do.

The file holds `"version": 3`, `sources` (one entry per project source), optional `keys`
(key pools) and optional `null_rate`. Delivery facts are not rules: they are in
`project_data.json` (below).

## Sources

| Field | Meaning | Constraint |
| --- | --- | --- |
| `population` | `age_min`, `age_max`, and `include_departed` for registers that keep the dead and emigrated (cause of death) | |
| `rows_per_unit` | `mean` per eligible unit and year in each file of the source, those without a row included (below 1, the share with a row; above 1, the mean count), and `reason`; `per_key: "<pool>"` draws `mean` rows per pool instance instead of per unit and year | |
| `columns` | rules by column name (below) | |

The source's `unit` (`"person"` or `"firm"`, required) and `unit_key` live in
`project_data.json`. `unit_key` marks the file's own `person_key` or `firm_key` column,
which then needs no column rule.

## Column rules

A column goes by its name in the compiled file: its `stored.name` when
`project_data.json` sets one, or the manifest's column name on a steward, never the
shorter `stata_name` a `.dta` file shows. Where a variable's spelling changes case
between years, one entry covers them all; an entry written exactly wins.

| Field | Meaning | Constraint |
| --- | --- | --- |
| `attribute` | `person_key`, `mother_key`, `father_key`, `firm_key`, `sex`, `birth_year`, `birth_date`, `age`, `county`, `municipality`, `death_date` or `year` | |
| `key` | the instance id of a pool | the source's `rows_per_unit.per_key` names that pool |
| `key_attribute` | `<pool>.<attribute>` | the same |
| `map` | from a unit attribute's or a `code` pool attribute's value to the delivered code (`male`/`female` for sex) | not on a `date` pool attribute |
| `null_rate` | share missing, among the rows `zero_rate` did not force to 0; an identifier, key or pool column has none unless stated here | on a date column with special values, every missing draw is one of them |
| `zero_rate` | probability that the row is forced to 0: a count most persons lack (days of unemployment), a rare 0/1 flag | integer or decimal columns only, never an identifier, attribute or column with a date encoding; a coded column needs a code 0 |
| `weights` | `{code: share}`, optional `"(other)"` | see below |
| `quantiles` | `p10`, `p25`, `p50`, `p75`, `p90` | see below |
| `min` | the least value a `quantiles` draw takes | see below |
| `codes` | replaces the catalog's codes | not on a manual column: edit the project's |
| `codes_from` | codes from a project CSV, `{ "file": "lookup/sjukhus.csv", "column": "kod", "label": "namn" }` (`label` optional) | see below |

Rules for one column must not conflict.

- **Keys of persons and firms.** Mark the row's own id `person_key` or `firm_key` in
  every file it should join across. A parent's id (Flergenerationsregistret's mother and
  father columns) is `mother_key` or `father_key`, which hold a woman and a man of the
  population 15–45 years older. Any other identifier is random, and does not repeat within
  a file while the column holds enough ids.
- **`zero_rate` with `null_rate`.** The other rows draw as usual and may also be 0. For
  `AterPNr` with codes 0 and 1, `zero_rate` 0.998 leaves 0.2% drawn from both codes:
  about 0.1% ones.
- **`weights`** reweights a coded column's non-sentinel codes (from the catalog, `codes`,
  `codes_from` or `manual.codes`) and adds none: add a missing code to `codes` or
  `manual.codes` first. `"(other)"`'s share is spread evenly over unlisted non-sentinel
  codes; without it, omitted codes get weight 0. Weights are normalized by their sum, so
  they are finite, non-negative and not all zero, and `"(other)"` with a positive share
  needs an unlisted code. Never on a missing-value sentinel (use `null_rate`), and never
  on an uncoded, identifier, row or carried key, attribute or pool column.
- **`quantiles`** draws an uncoded numeric (`integer`, `decimal`) or date (`date`,
  `datetime`, or a `yyyymmdd` or `date` encoding; as day numbers since `1970-01-01`, not
  `YYYYMMDD`) column piecewise
  linearly between the five quantiles, the outer slopes extended into the tails and the
  tails clamped to the storage bounds. On a numeric column whose quantiles are all 0 or
  more, no value is below 0: where the lower slope would go under, the row draws 0, as a
  day count or an amount must. State `min` for a variable that does go below 0 (a net
  result). An integer stays integral on float storage, and a
  date in non-native storage (`int32`, `text`) is written in the column's encoding,
  `YYYYMMDD` without one. `zero_rate` and
  `null_rate` draw first, matching `describe_data.R`'s non-missing, non-zero quantiles.
  The values are finite, non-decreasing and within the column's storage and format range.
  Never on a coded, identifier, row or carried key, attribute, packed or pool column.
- **`min`** replaces that floor of 0: a draw below `min` is written as `min`. It is a
  finite number no greater than `p10`, within the column's storage and format range, and
  only beside numeric `quantiles` (not date ones).
- **`codes_from`** reads a UTF-8 CSV with a header, relative to `mock_rules.json` and
  inside its folder (so under `.regkit/mock/`; no absolute path or `..`). Codes keep file
  order. No empty list, blank, duplicate, malformed or quoted code, unterminated quoting
  or missing column; never with `codes`, and never on an identifier or key column.
  `compile` copies the codes into `mock_spec.json`, so `generate` reads no lookup file and
  nothing leaves the project. On a manual column it is allowed only when
  `project_data.json` states no `manual.codes`.

## Filtered columns

A column under a binding's code `filter` draws only codes the filter keeps. Where the
catalog lists no codes for the column, it draws the filter's `codes` as written and,
under each prefix, the codes of the classification the catalog links, which `reg-mock
fetch` saves (`prefixes/` in the answers):

- the most specific ones: `F320`, not the level `F32` over it;
- as the delivery writes them: without the dot where the catalog says the column is
  written so, else as the classification writes them;
- no longer than the column's length, where the catalog or a recorded `stored.type`
  states one. A column that holds fewer positions than its classification (three-position
  diagnoses) and states no length draws longer codes: record its `stored.type`, or state
  its `codes`.

A prefix with no such code (no classification linked, none under it, or answers saved
without them) is drawn as written, and `compile` warns `prefix_codes_unavailable`. State
the delivery's codes with `codes` or `codes_from` then: code that selects longer codes is
not tested otherwise.

## Recipes

Column rules for what the catalog alone does not give. Names and codes are examples.

```json
"HDIA": {
  "codes": [{ "code": "I219" }, { "code": "J450" }, { "code": "U099" }],
  "weights": { "U099": 0.005, "(other)": 0.995 }
},
"ATC": { "codes": [{ "code": "C07AB02" }, { "code": "N06AB04" }] },
"Kon": { "attribute": "sex", "map": { "male": "1", "female": "2" }, "null_rate": 0 },
"DODSDAT": { "null_rate": 0.05 }
```

- **Diagnosis and ATC codes.** Write the codes the analysis selects and a few others,
  spelled as the delivery writes them: some deliveries write ICD codes without the dot
  (`I219`, not `I21.9`), and a mock spelled the other way hides a filter that finds
  nothing in the real data. Check the described package or the provider's documentation.
  A long list goes in a `codes_from` file.
- **Sex.** The `map` gives the delivered codes, with or without a code list, and follows
  the simulated person; `null_rate` 0 leaves none missing.
- **Rare outcomes.** A code's weight is its share of the rows that are not missing
  (`U099` above, 0.5%). Generate enough persons for it to appear.
- **Partial death dates.** Where the column's special values include forms such as
  `YYYYMM00` or `YYYY0000` (an unknown day or month), they are drawn on its missing
  draws, so `null_rate` is their share. Where the catalog lists none and the delivery has
  them, state them on the binding (not on a steward's catalog source):
  `"stored": { "special_values": [{ "code": "YYYYMM00" }, { "code": "YYYY0000" }] }`.
  These forms need a text or number column with a `yyyymmdd` or `date` encoding and no
  code list: where the catalog states no encoding, add `stored.date_encoding`, and where
  the mock would write a native date, a text or number `stored.type` too.

## Key pools

`keys` models simulated event entities below the unit (a hospital stay, a prescription)
that join tables across sources and registers:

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

Each pool draws instances once per resident unit and year, and each attribute once per
instance: a `date` within the instance's year, optionally `after` another date attribute
of the pool, or a `code` from inline `codes`, from `codes_from`, or, when neither is set,
from the catalog or project codes of the columns referencing it. A source whose rows
belong to the entity sets
`"rows_per_unit": { "per_key": "stays", "mean": 1, "reason": "..." }`, and any column in
any source's file references the instance id with `"key": "stays"` (never missing;
synthetic ids from 100M, disjoint from persons, firms, random ids and other pools) or an
attribute with `"key_attribute": "stays.admission_date"`. So one stay shows the same id
and admission date in a visits file, a diagnosis file and another register's file.
Instances are scoped to one year: a stay crossing New Year is two.

Constraints:

- Pool and attribute names are non-empty, without `.` or `/`.
- A referencing source has the pool's `unit`, and the pool covers every file year the
  source writes.
- An attribute's type and codes fit the column's storage precision. A pool key is not
  stored as Parquet `real`.
- `after` names another date attribute without a cycle, and a `code` attribute has codes
  from somewhere.
- An identifier or held löpnummer never references a `code` attribute, and a manual
  column with project-declared codes takes only pool codes among them.

## Delivery facts, and entered-by-hand columns

Delivery facts (file names, subfolders, text layout, stored column names and types,
period columns, `unit`/`unit_key`) are on the sources and bindings of
`project_data.json` (`project-data` skill, `references/delivered-data.md`). `compile`
reads them there and refuses:

- sources that share a file and disagree on delivery, layout, period or column names, or
  two columns that resolve to one name;
- a `delivery` or `stored` on a steward's catalog source, where the order file already
  gives it;
- a period encoding the column's storage and format cannot hold, a delivery file, period
  column or unit key that matches nothing, paths that collide (by folder case, file
  against folder, or with a manifest), and a `,` decimal with a `,` separator.

Under `delivery.layout` with `quote: needed`, a text value equal to `missing` is quoted so
it stays distinct from NULL. `generate` checks every text file before writing and refuses
a character `windows-1252` cannot encode, or under `quote: none` a value equal to
`missing` or holding the separator, a quote or a line break.

Columns and sources entered by hand (`manual`) need no saved answers: compile reads their
name, type, optional `stored.type` and codes from the project. A manual column joins its
source's files (from a materialize answer, the files the order file puts it in, under the
file's spelling of its name); a manual source gets files named `<source>_<year>` unless
`delivery.file` or `delivery.files` renames them. Give a manual source its `population`
and `rows_per_unit` under `sources` like any other, state `unit` on it in
`project_data.json`, and key its columns by their `manual.column`.
