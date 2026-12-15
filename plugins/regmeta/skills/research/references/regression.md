# Regression terms and a binary outcome

Moved from the `research` skill; read it when an analysis stages a regression or a 0/1 outcome.

## Regression terms

A coefficient rests on cells of persons, and the gate floors each one: when any cell
of a row has 1 to 9 true persons, it suppresses the row's estimate, standard error and
supplied inference (`cell_too_small`), and it publishes each cell's count. The toolkit
infers no cell from a model: the pipeline declares each staged term's cells, each a
logical vector over the estimation rows, and `term_counts()` sums their keys and returns
the term rows (`coefficients.parquet`) and their cells (`support.parquet`) from that one
declaration, under the same keys (`at`), so a cell cannot be staged under another row's
keys. A staged term without cells stops the step (`cell_key_missing_cells`). The
researcher writes the cells with the analysis, and the reviewer checks them against the
estimand in the diff of the start approval or the batch. The common shapes, for
treatment-coded factors:

| Term | Its cells |
| --- | --- |
| the intercept | the reference cell: every categorical regressor at its reference level |
| a dummy or a factor level, pooled | its persons, and the persons beside it (the reference level) |
| a continuous main effect | everyone, or the reference group when it also interacts with dummies (it is that group's slope) |
| dummy x continuous | the dummy's persons and the reference group's (the difference of their two slopes) |
| dummy x dummy | the four cells of the two dummies |

Name each cell for what the estimate compares (`treated` and `control`, `women` and
`men`, an interaction's four cells). A discontinuity is one case, with `above` and
`below` the persons within the bandwidth on each side:

| Row | Cells |
| --- | --- |
| the pooled jump | `above`, `below` |
| one group's jump, from a model interacted with the group | `g_above`, `g_below` |
| a group's difference from the reference group | `g_above`, `g_below`, `ref_above`, `ref_below` |
| a difference in differences, a triple difference | its 4, its 8 |

```r
est <- rows[complete.cases(rows[c("y", "treat", "z")]), ] # the estimation rows
fit <- lm(y ~ treat * z, est, na.action = na.fail)
above <- est$treat == 1
below <- est$treat == 0
cells <- list(
  "(Intercept)" = list(below = below), # the left side's level at the cutoff
  treat = list(above = above, below = below), # the jump
  z = list(below = below), # the left side's slope
  "treat:z" = list(above = above, below = below) # the slope difference
)
result <- term_counts(
  names(coef(fit)), est$person_id, cells, keys,
  params = fit$rank,
  at = list(table = "rd", model = "local_linear", outcome = "y")
)
coefs <- result[["coefficients.parquet"]] # add estimate, std_error, rank, clusters
```

Return a list holding `coefs` and `result[["support.parquet"]]` under their file names
(`release_tables()` binds the results). A term published under two `inference` rows (a
`normal` and a `resampling` interval) has one set of cells: call `term_counts()` once
and copy its coefficient row per `inference`; a second call stages the cells twice,
which the gate refuses. A first-stage F is a row of its own under the
endogenous variable as `term`, with each excluded instrument's cells, and those of the
other first stages' instruments for a conditional F (Sanderson and Windmeijer). It uses
the model's covariance, the same as the published standard errors. A model row
(`models.parquet`, whose `r_squared` and `wald_chi2` rest on cells) comes from
`model_counts(ids, cells, keys, params, at)`, its cells under a null `term`. A negative
first-stage statistic (`fixest`'s Kleibergen-Paap under a clustered variance that is not
positive definite) is refused as `design_invalid`: stage it as null (not applicable),
with a comment saying why.

- **The estimation rows.** The ids and the cells come from the same frame the model is
  fitted on. Build that complete estimation frame first (every variable of the model,
  the weights too, without a missing value) and fit with `na.action = na.fail`: a model
  left to drop rows itself would count persons it never used. An estimator can still
  drop complete rows (`fixest` drops singleton fixed-effect groups): build the ids, the
  cells, the outcome and the weights on the rows it kept (`obs(fit)` in `fixest`), and
  check that `nobs(fit)` equals the number of those rows with a positive weight (an
  estimator drops zero weights too) before `term_counts()`. A person on several rows
  (one row per cutoff applied to, per year) is one person in `n_true` and a cell, and
  each row counts in `obs_true` and `obs_key`, which `term_counts()` writes; the gate
  writes `n_obs` from them.
- **A row's cells cover every statistic on it**, not only the persons that identify the
  estimate. A control mean over all controls, when some sit at a one-sided cutoff, needs
  a `controls` cell: without it `below_1` can be 0 while the mean rests on 1 to 9
  persons with a 1.
- **A joint test** declares the cells of the terms it tests, so the row is suppressed
  whenever one of those coefficients would be.
- **What a cell counts** is the persons whose rows the estimate rests on. Under absorbed
  fixed effects those are the persons in groups where the term varies: 2 switchers among
  200 always- or never-treated persons are a cell of 2, not of 102. In a weighted fit,
  only persons with a positive weight count: pass `weights = weights(fit)` (a glm's
  `fit$prior.weights`). A weighted fit whose weight sits on a few persons gets
  `small_group`, as does a saturated block (a ninth-degree polynomial on ten distinct
  running values on one side), where a group's jump can be one person's outcome.
- **The parameters.** `params` is every estimated parameter, absorbed fixed-effect levels
  included, after collinear columns are dropped (`params_true`; `fixest_params(fit)` for a
  `fixest` fit, `lm`'s `fit$rank`). `fit$nparams` is not that: it counts every absorbed
  level, redundant ones across dimensions included (nested dimensions, unconnected blocks),
  so it can exceed the identified number and suppress a whole table. `fixest_params()`
  counts the coefficients plus at most min(parameters, rows) per absorbed group, less the
  redundancy across dimensions: exact for two plain dimensions, otherwise one per
  dimension that carries an intercept after the first (a slope-only dimension, `g[[w]]`,
  has no intercept and gets none). Pass the single fit as estimated: `fixest_params()`
  refuses a multiple estimation and an aggregated fit (`summary(fit, agg = ...)`, or
  `sunab()`, which aggregates by default; `sunab(..., no_agg = TRUE)` gives the fit
  itself). It is never below the identified number. The gate suppresses a row's model statistics when
  the published `n_obs` less `params_true` is below 15. The published `rank` counts only
  the estimated, non-absorbed parameters, the columns a reader sees: a rank that counted
  person fixed effects would be the persons plus a few, exactly.
- **Clusters.** `clusters` is one number. Under two-way clustering (person, cutoff)
  stage the smaller of the two counts, the G of the t(G − 1) reference (Cameron,
  Gelbach and Miller 2011). It may exceed the persons, not the rows.

A term no shape above covers (a computed term, a product of two continuous variables, a
spline) gets the cells its estimate rests on, stated in a comment beside it; when in
doubt, ask the researcher.

## A binary outcome

In a descriptive table a 0/1 outcome is never a share or a mean: it is two
`counts.parquet` rows, the persons with it and without it, each a truth and a key
(`cell_counts()`), which the gate perturbs. A share beside a perturbed N gives the exact
count back ([export-gate.md](export-gate.md), "The disclosure stage").

A regression on a 0/1 outcome has the same exposure in its terms: a term's estimate is
a share or a difference of shares, and times its cell's published N it gives back the
count of ones. So pass the outcome, `term_counts(..., outcome = y)`: each cell is also
split into its persons with a 1 and with a 0 (`treated_1`, `treated_0` beside `treated`),
which the gate floors like any cell and publishes. The split is by person: with one row
per person the ones and zeros partition each cell, and a reader derives a share from
the noisy counts. Where a person has several rows (a panel, several cutoffs) a person
can be in both, and the two counts give no share; publish a descriptive share from a
person-level outcome or from counts of rows (`cell_counts(..., unit_rows = TRUE)`). A
term whose smallest cell has fewer than 300 persons also gets the review flag
`discrete_outcome`: a share on a few hundred persons can still give its exact
denominator. The reviewer decides; the agent never drops or nulls such a row itself.

A control group's share of a 0/1 outcome is its `control_1` and `control_0` counts only
where they partition the side (one row per person; above); otherwise it comes from a
person-level outcome or counts of rows, never `control_mean`. A weighted share cannot
be derived from counts: publish it as a coefficient row (an intercept-only weighted
fit) with its ones and zeros as cells, never as a statistic.
