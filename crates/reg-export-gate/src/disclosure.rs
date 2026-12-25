//! Disclosure (`reg_export_gate/DESIGN.md`, "The gate applies the disclosure
//! control"): the two refusals, then the control itself.
//!
//! Refused: a NaN in any `double` column, whatever its role (a NaN is not null,
//! and its payload bits survive Parquet and the rewrite, so a cell that looks
//! suppressed could carry a value), and a non-null statistic without its
//! evidence (`unsupported_statistic`): its truth null, no support cell where it
//! rests on cells, the non-zero contributors its `nonzero` names null (on a
//! regression's term, the cell statistic `estimate` on a row of two or more
//! parameters, they are not read), or, for a model statistic or the cluster
//! count, its estimation rows or parameters null. Null-ness is Arrow's
//! validity, which is exactly what the
//! rewrite writes.
//!
//! Applied, on the truths, in one pass per file: each count is written as its
//! truth plus the p-table's noise for its cell key (a public unit's `n_units`
//! as its truth); then the value-dependent rules null what falls below the
//! floor, each cell under the first rule that reaches it, in this order: a
//! count's truth (not a public unit's, nor the cluster count's) and its
//! persons (`count_units_too_small`), a statistic's support and second unit
//! (`statistic_support_too_small`), its row's support cells
//! (`cell_too_small`), its non-zero contributors, 1 to the policy's
//! `min_contributors` less one of them, a regression's term aside, and, for a
//! cell statistic on a row that is no model of two or more parameters, with
//! every statistic on the row's cells (`contributors_too_small`), the
//! residual degrees of freedom
//! (`residual_df_too_small`) and the cluster count on its own floor and against
//! its persons (`cluster_count_too_small`, one reason for both), and a clustered
//! model's supplied inference, but for a normal interval (`clustered_inference`),
//! an intercept-only fit's inference class, every model statistic but its
//! estimate (`intercept_only`), and `r_squared` on a low-rank or unranked fit
//! (`few_parameters`).
//! A cell the pipeline left null is not the gate's and is not recorded. The
//! receipt names a `cell_too_small` suppression's support cell where that is
//! unambiguous.
//! Every non-null `double` statistic is rounded to the policy's significant
//! digits. Last, each row's review flags: the pipeline's, then the gate's
//! (`dominance`, `balanced_panel`, `cell_key_zero`, `zero_contributors`,
//! `small_share`,
//! `id_like_labels`). Integer rules compare in `i128`, so no sum
//! or difference of two `int64` values wraps.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array};
use arrow_schema::DataType;

use crate::model::{self, Model};
use crate::rules::{doubles, has_nan, integers, is_double_statistic, truth_of};
use crate::schema::{
    BALANCED_PANEL, CELL_KEY_ZERO, Column, DOMINANCE, ID_LIKE_LABELS, SMALL_SHARE,
    ZERO_CONTRIBUTORS,
};
use crate::structure::Candidate;
use crate::{Code, ColumnType, File, Finding, Policy, Refusal, Role};

/// One rule's suppressions in one column: 1-based row numbers, ascending. On
/// `cell_too_small`, `cell` names the support cell that reached each row (the
/// row's first small cell in support-file order), else it is null.
#[derive(Clone, Debug, serde::Serialize)]
pub(crate) struct Suppressed {
    pub column: String,
    pub rule: &'static str,
    pub cell: Option<String>,
    pub rows: Vec<usize>,
}

/// What suppressed a published cell: the rule, and for `cell_too_small` the
/// support cell.
type Cause = (&'static str, Option<Arc<str>>);

/// A file as the gate publishes it: its published columns (in the export's
/// types), the gate's suppressions and the pipeline's review flags by row.
pub(crate) struct Published {
    pub spec: File,
    pub columns: Vec<ArrayRef>,
    pub suppressed: Vec<Suppressed>,
    pub flags: Vec<(usize, Vec<String>)>,
}

pub(crate) fn check(candidates: &[Candidate]) -> Result<(), Refusal> {
    let mut findings = Vec::new();
    for cand in candidates {
        let file = cand.spec.name.as_str();
        let regression = regression_rows(cand);
        let df = Model::of(cand).df().map(|(n_obs, parameters)| {
            let obs = integers(cand.array(n_obs.units.as_deref().expect("units")));
            let params = integers(cand.array(parameters));
            (obs, params)
        });
        for col in cand.spec.columns.iter().filter(|c| c.role.is_staged()) {
            let array = cand.array(&col.name);
            if col.ty == ColumnType::Double && has_nan(array) {
                findings.push(Finding::column("nan_value", file, &col.name));
            }
            if col.role != Role::Statistic {
                continue;
            }
            let support = col
                .support
                .as_deref()
                .expect("a statistic names its support");
            let truth = integers(cand.array(truth_of(cand, support)));
            let cells = cand.cells.as_ref().filter(|_| col.cells == Some(true));
            // The degrees-of-freedom rule's truths, beside a model statistic.
            let df = df
                .as_ref()
                .filter(|_| model::DF_SCOPE.contains(&col.name.as_str()));
            // The fit parameters a statistic other than `rank` names
            // (`wald_chi2`), which the intercept-only rule reads.
            let fit = col
                .parameters
                .as_deref()
                .filter(|_| col.name != model::RANK)
                .map(|f| integers(cand.array(f)));
            // The non-zero contributors the statistic names, where they are read.
            let nonzero = col.nonzero.as_deref().map(|k| integers(cand.array(k)));
            let unsupported = (0..array.len()).any(|i| {
                array.is_valid(i)
                    && (truth[i].is_none()
                        || cells.is_some_and(|c| !c[i].has)
                        || df.is_some_and(|(obs, params)| obs[i].is_none() || params[i].is_none())
                        || fit.as_ref().is_some_and(|f| f[i].is_none())
                        || (reads_contributors(col, regression[i])
                            && nonzero.as_ref().is_some_and(|k| k[i].is_none())))
            });
            if unsupported {
                findings.push(Finding::column("unsupported_statistic", file, &col.name));
            }
        }
        // The cluster count is a model figure too: never without the
        // degrees-of-freedom rule's truths.
        if let (Some(count), Some((obs, params))) = (Model::of(cand).count(model::CLUSTERS), &df) {
            let truth = integers(cand.array(count.units.as_deref().expect("units")));
            let unsupported = truth
                .iter()
                .enumerate()
                .any(|(i, g)| g.is_some() && (obs[i].is_none() || params[i].is_none()));
            if unsupported {
                findings.push(Finding::column("unsupported_statistic", file, &count.name));
            }
        }
    }
    if findings.is_empty() {
        Ok(())
    } else {
        Err(Refusal {
            code: Code::Disclosure,
            findings,
        })
    }
}

/// Per row, whether `rank`'s parameters make it a model of two or more; not in a
/// file without them, or where the count is null.
fn regression_rows(cand: &Candidate) -> Vec<bool> {
    match Model::of(cand).df() {
        Some((_, parameters)) => integers(cand.array(parameters))
            .iter()
            .map(|p| p.is_some_and(|p| p >= 2))
            .collect(),
        None => vec![false; cand.rows()],
    }
}

/// Whether a statistic's `nonzero` is read on a row: everywhere but on a
/// regression's term, the cell statistic `estimate` on a regression row. Any
/// other figure beside it, a project's own mean included, is read.
fn reads_contributors(col: &Column, regression: bool) -> bool {
    !(regression && col.cells == Some(true) && col.name == model::ESTIMATE)
}

/// A finite `v`'s decimal rendering with `digits` significant digits, read back:
/// the double nearest that decimal. Formatting and parsing are both correctly
/// rounded, so this is the same as C's `%.*e` and `strtod`, which the R gate
/// uses. An infinity is itself.
fn rounding(v: f64, digits: i32) -> f64 {
    if !v.is_finite() {
        return v;
    }
    let precision = usize::try_from(digits - 1).expect("at most 17");
    format!("{v:.precision$e}")
        .parse::<f64>()
        .expect("a rendered double")
}

/// One file under the control: the rule that nulled each published cell.
struct Pass<'a> {
    cand: &'a Candidate,
    floor: i128,
    /// Per published column name, per row: what suppressed it.
    rules: BTreeMap<&'a str, Vec<Option<Cause>>>,
    /// The gate-written counts, by column name.
    counts: BTreeMap<&'a str, Vec<Option<i64>>>,
    /// Per row, whether a count's key is 0 beside a truth: the reviewer is told.
    keyless: Vec<bool>,
}

impl Pass<'_> {
    /// Whether a true `x` is a small cell: 1 to the floor less one. Zero
    /// singles out no one.
    fn small(&self, x: i128) -> bool {
        (1..self.floor).contains(&x)
    }

    /// Nulls a non-null published cell not yet suppressed.
    fn suppress(&mut self, column: &str, row: usize, rule: &'static str) {
        self.suppress_by(column, row, (rule, None));
    }

    fn suppress_by(&mut self, column: &str, row: usize, cause: Cause) {
        // A count the gate wrote null (its truth null) is the pipeline's.
        if self.counts.get(column).is_some_and(|c| c[row].is_none()) {
            return;
        }
        let staged = self
            .cand
            .spec
            .column(column)
            .is_some_and(|c| c.role.is_staged());
        if staged && self.cand.array(column).is_null(row) {
            return;
        }
        if let Some(rules) = self.rules.get_mut(column)
            && rules[row].is_none()
        {
            rules[row] = Some(cause);
        }
    }

    fn suppressed(&self, column: &str, row: usize) -> bool {
        self.rules.get(column).is_some_and(|r| r[row].is_some())
    }

    fn write_counts(&mut self, policy: &Policy) {
        let cand = self.cand;
        for col in cand.spec.columns.iter().filter(|c| c.role.is_count()) {
            let truth = integers(cand.array(col.units.as_deref().expect("units")));
            let key = integers(cand.array(col.cell_key.as_deref().expect("a cell key")));
            let persons = col.persons.as_deref().map(|p| integers(cand.array(p)));
            let exact = Model::of(cand).exact(col, policy);
            let clusters = Model::of(cand)
                .count(model::CLUSTERS)
                .is_some_and(|c| c.name == col.name);
            let mut written = Vec::with_capacity(truth.len());
            for (row, (t, k)) in truth.iter().zip(&key).enumerate() {
                written.push(t.map(|t| {
                    if exact[row] {
                        return t;
                    }
                    // The structure rules held the key in range and the sum in int64.
                    let noise = policy.cell_key.noise(t, k.unwrap_or(0));
                    t.checked_add(noise).expect("held within int64")
                }));
                // Floored on its own truth (a public unit's count only on its
                // persons; the cluster count's own floor is the cluster rule's,
                // so its reason never tells which truth tripped it) and on the
                // persons it counts for; a null count is the pipeline's.
                let own = if exact[row] || clusters { None } else { *t };
                let on_persons = persons.as_ref().and_then(|p| p[row]);
                if t.is_some()
                    && [own, on_persons]
                        .iter()
                        .flatten()
                        .any(|x| self.small(i128::from(*x)))
                {
                    self.suppress(&col.name, row, "count_units_too_small");
                }
                // A key of 0 beside a true 1 or more is a forgotten key (an
                // honest sum is 0 once in 2^26): its noise would be no secret.
                if !exact[row] && t.is_some_and(|t| t >= 1) && *k == Some(0) {
                    self.suppress(&col.name, row, "cell_key_zero");
                    self.keyless[row] = true;
                }
            }
            self.counts.insert(&col.name, written);
        }
    }

    fn statistics(&mut self) {
        let cand = self.cand;
        for col in cand
            .spec
            .columns
            .iter()
            .filter(|c| c.role == Role::Statistic)
        {
            let support = col
                .support
                .as_deref()
                .expect("a statistic names its support");
            let truth = integers(cand.array(truth_of(cand, support)));
            // A row's second unit, where it has one, at the same minimum.
            let units = col.unit_support.as_deref().map(|u| integers(cand.array(u)));
            let min = self.floor.max(col.min_support.map_or(0, i128::from));
            for (row, n) in truth.iter().enumerate() {
                let unit = units.as_ref().and_then(|u| u[row]);
                if [*n, unit].iter().flatten().any(|x| i128::from(*x) < min) {
                    self.suppress(&col.name, row, "statistic_support_too_small");
                }
            }
        }
    }

    /// A row with a support cell of 1 to the floor less one loses every
    /// statistic resting on its cells, the cell named.
    fn cells(&mut self) {
        let cand = self.cand;
        let Some(cells) = &cand.cells else {
            return;
        };
        for col in cand.spec.columns.iter().filter(|c| c.cells == Some(true)) {
            for (row, row_cells) in cells.iter().enumerate() {
                if row_cells.small {
                    let cause = ("cell_too_small", row_cells.cell.clone());
                    self.suppress_by(&col.name, row, cause);
                }
            }
        }
    }

    /// A statistic with 1 to `min_contributors` less one non-zero contributors
    /// goes: it times the published N is their total, which one of two can
    /// take their own value from. A regression's term is not read
    /// (`reads_contributors`). A cell statistic on any row but a regression's
    /// takes every statistic on the row's cells with it; on a regression row it
    /// goes alone, the model's terms staying.
    fn contributors(&mut self, min: Option<i32>) {
        // Setup holds the minimum present where the schema names `nonzero`.
        let Some(min) = min.map(i128::from) else {
            return;
        };
        let cand = self.cand;
        let regression = regression_rows(cand);
        let columns = &cand.spec.columns;
        for col in columns {
            let Some(nonzero) = col.nonzero.as_deref() else {
                continue;
            };
            for (row, k) in integers(cand.array(nonzero)).iter().enumerate() {
                if !k.is_some_and(|k| (1..min).contains(&i128::from(k)))
                    || !reads_contributors(col, regression[row])
                {
                    continue;
                }
                self.suppress(&col.name, row, "contributors_too_small");
                if col.cells == Some(true) && !regression[row] {
                    for other in columns.iter().filter(|c| c.cells == Some(true)) {
                        self.suppress(&other.name, row, "contributors_too_small");
                    }
                }
            }
        }
    }

    /// Where the published estimation rows less every estimated parameter are
    /// below the floor plus D, the model statistics are suppressed. The rule
    /// reads the published `n_obs` and the parameters the researcher knows, so
    /// whether it fires says nothing the package and the specification do not;
    /// with `n_obs` at most D above its truth, a row it passes has true degrees
    /// of freedom of at least the floor on every draw.
    fn residual_df(&mut self, d: i32) {
        let cand = self.cand;
        let Some((n_obs, parameters)) = Model::of(cand).df() else {
            return;
        };
        let published = self.counts[n_obs.name.as_str()].clone();
        let params = integers(cand.array(parameters));
        let min = self.floor + i128::from(d);
        let scope: Vec<&str> = model::DF_SCOPE
            .into_iter()
            .filter(|name| {
                cand.spec.column(name).is_some_and(|c| {
                    c.role == Role::Statistic || (c.role.is_count() && c.name == model::CLUSTERS)
                })
            })
            .collect();
        for (row, (n, p)) in published.iter().zip(&params).enumerate() {
            if let (Some(n), Some(p)) = (n, p)
                && i128::from(*n) - i128::from(*p) < min
            {
                for name in &scope {
                    self.suppress(name, row, "residual_df_too_small");
                }
            }
        }
    }

    /// The count the gate wrote on `truth` (before suppression), by row: the
    /// published N the cluster rule reads. `None` if no count rests on that
    /// truth.
    fn published_on(&self, truth: &str) -> Option<Vec<Option<i64>>> {
        self.cand
            .spec
            .columns
            .iter()
            .find(|c| c.role.is_count() && c.units.as_deref() == Some(truth))
            .and_then(|c| self.counts.get(c.name.as_str()))
            .cloned()
    }

    /// The cluster count, a count the gate writes and floors on its persons
    /// like any other, is published only on at least the floor of true clusters
    /// and at least 2D below the published N (the count on its persons), both
    /// as the gate wrote them, so whether the 2D rule fires says nothing a
    /// reader cannot see. Both suppress under one reason, so the receipt never
    /// tells which tripped; whenever it is suppressed, the row's supplied
    /// inference goes with it. A clustered model's supplied inference always
    /// goes, but for an interval labelled `normal` beside a published G.
    fn clusters(&mut self, d: i32) {
        let cand = self.cand;
        let m = Model::of(cand);
        let Some(count) = m.count(model::CLUSTERS) else {
            return;
        };
        let clusters = self.counts[model::CLUSTERS].clone();
        let truth = integers(cand.array(count.units.as_deref().expect("units")));
        let published = count.persons.as_deref().and_then(|p| self.published_on(p));
        let two_d = 2 * i128::from(d);
        let supplied: Vec<&str> = model::SUPPLIED
            .into_iter()
            .filter(|name| m.doubles(name).is_some())
            .collect();
        for (row, g) in clusters.iter().enumerate() {
            let Some(g) = g.map(i128::from) else {
                continue;
            };
            let n = published.as_ref().and_then(|p| p[row]).map(i128::from);
            let few = truth[row].is_some_and(|t| self.small(i128::from(t)));
            if few || n.is_none_or(|n| g > n - two_d) {
                self.suppress(model::CLUSTERS, row, "cluster_count_too_small");
            }
            if self.suppressed(model::CLUSTERS, row) {
                for name in &supplied {
                    self.suppress(name, row, "cluster_count_too_small");
                }
            }
        }
        // Supplied inference on a clustered model goes whatever G, unless it is
        // an interval labelled `normal`: a resampling figure's attainable values
        // (a p-value's smallest is 2 / 2^G for a wild-cluster test; an
        // interval's bounds are as discrete) are a function of the true G, which
        // the published G hides only by noise, and the gate cannot tell a
        // resampling figure from its label alone, so a missing or other label
        // fails closed. A normal row carries no p-value (`design_invalid`).
        let inference = m.strings(model::INFERENCE);
        for row in (0..cand.rows()).filter(|&row| truth[row].is_some()) {
            let normal = inference
                .as_ref()
                .is_some_and(|kind| kind[row] == Some("normal"));
            for name in &supplied {
                if !normal || *name == model::P_VALUE {
                    self.suppress(name, row, "clustered_inference");
                }
            }
        }
    }

    /// An intercept-only fit (one parameter, a comparison group's mean) keeps
    /// only its estimate: it loses the inference class, every figure that gives
    /// its standard error back (COS, 2026-12-17). Its standard error is the
    /// group's standard deviation over the square root of the true N, so beside
    /// a published standard deviation it pins N (maintainer, 2026-12-17). A
    /// model with covariates keeps its intercept's. A test that spans an
    /// intercept-only fit (`wald_chi2`'s fit parameters, the fewest of any fit
    /// it rests on) is one too: a joint Wald statistic over such fits solves for
    /// their standard errors. Both counts are the researcher's own.
    fn intercept_only(&mut self) {
        let cand = self.cand;
        let m = Model::of(cand);
        let Some((_, parameters)) = m.df() else {
            return;
        };
        let scope: Vec<&str> = model::INFERENCE_CLASS
            .into_iter()
            .filter(|name| m.doubles(name).is_some())
            .collect();
        let params = integers(cand.array(parameters));
        let fit = m.fit_parameters().map(|f| integers(cand.array(f)));
        for (row, p) in params.iter().enumerate() {
            let fewest = fit.as_ref().and_then(|f| f[row]);
            if p.is_some_and(|p| p <= 1) || fewest.is_some_and(|f| f <= 1) {
                for name in &scope {
                    self.suppress(name, row, "intercept_only");
                }
            }
        }
    }

    /// `r_squared` on a low-rank fit (published `rank` below
    /// `r_squared_min_rank`, or null) is suppressed (`few_parameters`): on a
    /// 2-parameter OLS fit, R² beside the slope and classical standard error
    /// gives N = 2 + t²(1 − R²)/R² (#2915). Reads only the published `rank`
    /// (never `params_true`, which counts realized fixed-effect levels), so the
    /// suppression reveals nothing not already published.
    fn few_parameters(&mut self, min_rank: i32) {
        let cand = self.cand;
        let m = Model::of(cand);
        if m.doubles(model::R_SQUARED).is_none() {
            return;
        }
        let rank = m.integers(model::RANK);
        let min_rank = i64::from(min_rank);
        for row in 0..cand.rows() {
            let published_rank = rank
                .as_ref()
                .and_then(|r| r[row])
                .filter(|_| !self.suppressed(model::RANK, row));
            if published_rank.is_none_or(|r| r < min_rank) {
                self.suppress(model::R_SQUARED, row, "few_parameters");
            }
        }
    }

    /// Each row's review flags: the pipeline's code, then the gate's, in a
    /// fixed order, each once. The gate flags a published magnitude the
    /// policy's dominance rule reaches, and a published count that divides
    /// back to its exact persons (`balanced_panel`); an exact-unit count is
    /// tested on published counts only, flagged unless the published persons
    /// count rules every design within D out. A suppressed figure gets no
    /// flag of the gate's.
    fn flags(&self, policy: &Policy) -> Vec<(usize, Vec<String>)> {
        let cand = self.cand;
        let mut by_row: Vec<Vec<String>> = vec![Vec::new(); cand.rows()];
        if let Some(c) = cand
            .spec
            .columns
            .iter()
            .find(|c| c.role == Role::ReviewFlag)
        {
            for (row, code) in crate::rules::strings(cand.array(&c.name))
                .iter()
                .enumerate()
            {
                by_row[row].extend(code.map(str::to_owned));
            }
        }
        let mut add = |row: usize, code: &str| {
            if !by_row[row].iter().any(|c| c == code) {
                by_row[row].push(code.to_owned());
            }
        };
        let rules = policy.dominance.as_deref().unwrap_or_default();
        for col in &cand.spec.columns {
            let Some([top_1, top_2]) = col.dominance.as_deref() else {
                continue;
            };
            let value = cand.array(&col.name);
            let (s1, s12) = (doubles(cand.array(top_1)), doubles(cand.array(top_2)));
            for row in 0..cand.rows() {
                if value.is_null(row) || self.suppressed(&col.name, row) {
                    continue;
                }
                let reached = rules.iter().any(|r| {
                    let share = if r.0 == 1 { s1[row] } else { s12[row] };
                    share.is_some_and(|s| s >= r.1.0)
                });
                if reached {
                    add(row, DOMINANCE);
                }
            }
        }
        let d = i128::from(policy.cell_key.d);
        for col in cand.spec.columns.iter().filter(|c| c.role.is_count()) {
            let Some(persons) = col.persons.as_deref() else {
                continue;
            };
            let x = integers(cand.array(col.units.as_deref().expect("units")));
            let p = integers(cand.array(persons));
            let y = &self.counts[col.name.as_str()];
            let exact = Model::of(cand).exact(col, policy);
            // A public unit's count carries no noise to hide the persons behind,
            // so its flag reads only what is published: the count, and the
            // persons' published count within D (none published: flagged). With
            // no noise on the rows, a count of y rows gives back any P of 1 to
            // y - 1 (`divides_back(y, y, P, 0)`), so the test is whether that
            // range meets the window [N - D, N + D].
            let person_count = cand
                .spec
                .columns
                .iter()
                .find(|c| c.role.is_count() && c.units.as_deref() == Some(persons));
            let published_persons = |row: usize| {
                let count = person_count?;
                (!self.suppressed(&count.name, row))
                    .then(|| self.counts[count.name.as_str()][row])
                    .flatten()
            };
            for row in 0..cand.rows() {
                let Some(y) = y[row].map(i128::from) else {
                    continue;
                };
                if self.suppressed(&col.name, row) {
                    continue;
                }
                let flagged = if exact[row] {
                    published_persons(row)
                        .map(i128::from)
                        .is_none_or(|n| (n - d).max(1) <= (n + d).min(y - 1))
                } else {
                    matches!((x[row], p[row]), (Some(x), Some(p))
                        if divides_back(i128::from(x), y, i128::from(p), d))
                };
                if flagged {
                    add(row, BALANCED_PANEL);
                }
            }
        }
        for row in (0..cand.rows()).filter(|&row| self.keyless[row]) {
            add(row, CELL_KEY_ZERO);
        }
        for row in self.zero_contributor_rows() {
            add(row, ZERO_CONTRIBUTORS);
        }
        for row in self.small_shares() {
            add(row, SMALL_SHARE);
        }
        for row in self.id_like_rows() {
            add(row, ID_LIKE_LABELS);
        }
        by_row
            .into_iter()
            .enumerate()
            .filter(|(_, codes)| !codes.is_empty())
            .map(|(row, codes)| (row + 1, codes))
            .collect()
    }

    /// The rows with a published figure that is not zero beside no non-zero
    /// contributor: the two contradict each other, as after a failed merge
    /// filled with 0 (a demeaned mean can do it honestly).
    fn zero_contributor_rows(&self) -> Vec<usize> {
        let cand = self.cand;
        let regression = regression_rows(cand);
        let mut rows = Vec::new();
        for col in cand
            .spec
            .columns
            .iter()
            .filter(|c| c.ty == ColumnType::Double)
        {
            let Some(nonzero) = col.nonzero.as_deref() else {
                continue;
            };
            let values = doubles(cand.array(&col.name));
            for (row, k) in integers(cand.array(nonzero)).iter().enumerate() {
                if *k == Some(0)
                    && reads_contributors(col, regression[row])
                    && !self.suppressed(&col.name, row)
                    && values[row].is_some_and(|v| v != 0.0)
                {
                    rows.push(row);
                }
            }
        }
        rows
    }

    /// The rows with a published mean between 0 and 1 that reads as a share of
    /// under the floor's persons (and units, where the row has them), on either
    /// side.
    fn small_shares(&self) -> Vec<usize> {
        let cand = self.cand;
        let m = Model::of(cand);
        let (Some(statistic), Some(value)) = (m.strings(model::STATISTIC), m.doubles(model::VALUE))
        else {
            return Vec::new();
        };
        let col = cand.spec.column(model::VALUE).expect("read above");
        let support = col
            .support
            .as_deref()
            .expect("a statistic names its support");
        let persons = integers(cand.array(truth_of(cand, support)));
        let units = col.unit_support.as_deref().map(|u| integers(cand.array(u)));
        #[expect(clippy::cast_precision_loss, reason = "a count and the floor")]
        let floor = self.floor as f64;
        (0..cand.rows())
            .filter(|&row| {
                let unit = units.as_ref().and_then(|u| u[row]);
                let size = [persons[row], unit].into_iter().flatten().min();
                statistic[row] == Some("mean")
                    && !self.suppressed(model::VALUE, row)
                    && matches!((value[row], size), (Some(v), Some(n)) if {
                        #[expect(clippy::cast_precision_loss, reason = "a count of persons")]
                        let n = n as f64;
                        v > 0.0 && v < 1.0 && (v * n < floor || (1.0 - v) * n < floor)
                    })
            })
            .collect()
    }

    /// The rows of each table (one value of `table`, else the file) of 20 or
    /// more rows, with a free-text label beside `table` and 90% or more of its
    /// counts suppressed: its labels may be ids, and the reviewer reads them.
    fn id_like_rows(&self) -> Vec<usize> {
        let cand = self.cand;
        let counted: Vec<_> = cand
            .spec
            .columns
            .iter()
            .filter(|c| c.role.is_count())
            .collect();
        let labels: Vec<_> = cand
            .spec
            .columns
            .iter()
            .filter(|c| {
                c.role == Role::Dimension
                    && c.ty == ColumnType::String
                    && c.name != model::TABLE
                    && c.values.is_none()
            })
            .map(|c| crate::rules::strings(cand.array(&c.name)))
            .collect();
        if counted.is_empty() || labels.is_empty() {
            return Vec::new();
        }
        let table = Model::of(cand).strings(model::TABLE);
        let mut tables: BTreeMap<Option<&str>, Vec<usize>> = BTreeMap::new();
        for row in 0..cand.rows() {
            let of = table.as_ref().and_then(|t| t[row]);
            tables.entry(of).or_default().push(row);
        }
        let flagged = |rows: &Vec<usize>| {
            let (mut supplied, mut nulled) = (0, 0);
            for (col, &row) in counted
                .iter()
                .flat_map(|c| rows.iter().map(move |r| (c, r)))
            {
                supplied += usize::from(self.counts[col.name.as_str()][row].is_some());
                nulled += usize::from(self.suppressed(&col.name, row));
            }
            rows.len() >= 20
                && rows
                    .iter()
                    .any(|&row| labels.iter().any(|l| l[row].is_some()))
                && supplied > 0
                && 10 * nulled >= 9 * supplied
        };
        tables.into_values().filter(flagged).flatten().collect()
    }
}

/// Whether the published count `y` of `x` true rows gives back exactly `p`
/// persons to a reader who knows the panel's design: its periods T >= 2 and
/// its missing rows m. The true rows lie within d of `y`.
///
/// - Missing rows known: the reader adds m back, so the persons are the P with
///   |y + m - TP| <= d. As x = Tp - m, `p` is the only one when T > d + |y - x|.
///   The gate cannot see T; it takes the shortest design that holds the rows,
///   T = ceil(x / p) (fewer than p rows missing), so every count of 2d + 1 or
///   more rows a person is flagged whatever the draw. The test rises with T: a
///   longer design with p or more rows missing gives back as much, unflagged.
/// - Missing rows only bounded (up to m = |x - Tp|): `p` is the only
///   P with |y - TP| <= d + m when T > d + m + |y - Tp|. T less the right side
///   rises with T until T passes both x / p and y / p, then falls by at least
///   2p - 1 a step, so only the two T beside the larger quotient can meet it.
///   It is kept beside the first: for a small p against a large d it can flag a
///   longer design the first does not.
fn divides_back(x: i128, y: i128, p: i128, d: i128) -> bool {
    if p <= 0 {
        return false;
    }
    let shortest = (x + p - 1) / p;
    let top = x.max(y);
    (shortest >= 2 && shortest > d + (y - x).abs())
        || [top / p, top / p + 1]
            .into_iter()
            .any(|t| t >= 2 && t > d + (x - t * p).abs() + (y - t * p).abs())
}

/// A staged column as the export writes it: an `int32` widened to `int64`.
fn widened(array: &ArrayRef) -> ArrayRef {
    if array.data_type() == &DataType::Int32 {
        Arc::new(
            array
                .as_primitive::<Int32Type>()
                .iter()
                .map(|v| v.map(i64::from))
                .collect::<Int64Array>(),
        )
    } else {
        array.clone()
    }
}

fn publish(cand: &Candidate, policy: &Policy) -> Published {
    let spec = cand.spec.published();
    let mut pass = Pass {
        cand,
        floor: i128::from(policy.min_cell_count),
        rules: spec
            .columns
            .iter()
            .map(|c| (c.name.as_str(), vec![None; cand.rows()]))
            .collect(),
        counts: BTreeMap::new(),
        keyless: vec![false; cand.rows()],
    };
    pass.write_counts(policy);
    pass.statistics();
    pass.cells();
    pass.contributors(policy.min_contributors);
    pass.residual_df(policy.cell_key.d);
    pass.clusters(policy.cell_key.d);
    pass.intercept_only();
    pass.few_parameters(policy.r_squared_min_rank);
    let mut columns = Vec::with_capacity(spec.columns.len());
    let mut suppressed = Vec::new();
    for col in &spec.columns {
        let rules = &pass.rules[col.name.as_str()];
        let array: ArrayRef = if col.role.is_count() {
            Arc::new(Int64Array::from(pass.counts[col.name.as_str()].clone()))
        } else if is_double_statistic(col)
            && let Some(digits) = policy.statistic_significant_digits
        {
            let values = doubles(cand.array(&col.name));
            Arc::new(Float64Array::from(
                values
                    .iter()
                    .map(|v| v.map(|v| rounding(v, digits)))
                    .collect::<Vec<_>>(),
            ))
        } else {
            widened(cand.array(&col.name))
        };
        let nulled: BooleanArray = rules.iter().map(|r| Some(r.is_some())).collect();
        columns.push(arrow_select::nullif::nullif(&array, &nulled).expect("same length"));
        // By rule, then cell (null first), each by bytes.
        let mut by_cause: BTreeMap<&Cause, Vec<usize>> = BTreeMap::new();
        for (row, cause) in rules.iter().enumerate() {
            if let Some(cause) = cause {
                by_cause.entry(cause).or_default().push(row + 1);
            }
        }
        suppressed.extend(by_cause.into_iter().map(|((rule, cell), rows)| Suppressed {
            column: col.name.clone(),
            rule,
            cell: cell.as_deref().map(str::to_owned),
            rows,
        }));
    }
    let flags = pass.flags(policy);
    Published {
        spec,
        columns,
        suppressed,
        flags,
    }
}

/// Every file as the gate publishes it.
pub(crate) fn apply(candidates: &[Candidate], policy: &Policy) -> Vec<Published> {
    candidates
        .iter()
        .map(|cand| publish(cand, policy))
        .collect()
}
