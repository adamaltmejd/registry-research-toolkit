//! Disclosure (`reg_export_gate/DESIGN.md`, "The gate applies the disclosure
//! control"): the two refusals, then the control itself.
//!
//! Refused: a NaN in any `double` column, whatever its role (a NaN is not null,
//! and its payload bits survive Parquet and the rewrite, so a cell that looks
//! suppressed could carry a value), and a non-null statistic whose truth or
//! group is null (`unsupported_statistic`). Null-ness is Arrow's validity,
//! which is exactly what the rewrite writes.
//!
//! Applied, on the truths, in one pass per file: each count is written as its
//! truth plus the p-table's noise for its cell key; then the value-dependent
//! rules null what falls below the floor, each cell under the first rule that
//! reaches it, in this order: a count's truth (`count_units_too_small`), a
//! statistic's support (`statistic_support_too_small`) and group
//! (`group_cell_too_small`), the residual degrees of freedom
//! (`residual_df_too_small`) and the cluster count
//! (`cluster_count_too_small`). A cell the pipeline left null is not the
//! gate's and is not recorded. Last, every non-null `double` statistic is
//! rounded to the policy's significant digits. Integer rules compare in
//! `i128`, so no sum or difference of two `int64` values wraps.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array};
use arrow_schema::DataType;

use crate::model::{self, Model};
use crate::rules::{doubles, has_nan, integers, is_double_statistic, truth_of};
use crate::structure::Candidate;
use crate::{Code, ColumnType, File, Finding, Policy, Refusal, Role};

/// One rule's suppressions in one column: 1-based row numbers, ascending.
#[derive(Clone, Debug, serde::Serialize)]
pub(crate) struct Suppressed {
    pub column: String,
    pub rule: &'static str,
    pub rows: Vec<usize>,
}

/// A file as the gate publishes it: its published columns (in the export's
/// types), the gate's suppressions and the pipeline's review flags by row.
pub(crate) struct Published {
    pub spec: File,
    pub columns: Vec<ArrayRef>,
    pub suppressed: Vec<Suppressed>,
    pub flags: Vec<(usize, String)>,
}

pub(crate) fn check(candidates: &[Candidate]) -> Result<(), Refusal> {
    let mut findings = Vec::new();
    for cand in candidates {
        let file = cand.spec.name.as_str();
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
            let group = col.group.as_deref().map(|g| integers(cand.array(g)));
            let unsupported = (0..array.len()).any(|i| {
                array.is_valid(i)
                    && (truth[i].is_none() || group.as_ref().is_some_and(|g| g[i].is_none()))
            });
            if unsupported {
                findings.push(Finding::column("unsupported_statistic", file, &col.name));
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
    /// Per published column name, per row: the rule that suppressed it.
    rules: BTreeMap<&'a str, Vec<Option<&'static str>>>,
    /// The gate-written counts, by column name.
    counts: BTreeMap<&'a str, Vec<Option<i64>>>,
}

impl Pass<'_> {
    /// Whether a true `x` is a small cell: 1 to the floor less one. Zero
    /// singles out no one.
    fn small(&self, x: i128) -> bool {
        (1..self.floor).contains(&x)
    }

    /// Nulls a non-null published cell not yet suppressed.
    fn suppress(&mut self, column: &str, row: usize, rule: &'static str) {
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
            rules[row] = Some(rule);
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
            let mut written = Vec::with_capacity(truth.len());
            for (row, (t, k)) in truth.iter().zip(&key).enumerate() {
                written.push(t.map(|t| {
                    // The structure rules held the key in range and the sum in int64.
                    let noise = policy.cell_key.noise(t, k.unwrap_or(0));
                    t.checked_add(noise).expect("held within int64")
                }));
                if t.is_some_and(|t| self.small(i128::from(t))) {
                    self.suppress(&col.name, row, "count_units_too_small");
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
            let group = col.group.as_deref().map(|g| integers(cand.array(g)));
            let min = self.floor.max(col.min_support.map_or(0, i128::from));
            for (row, n) in truth.iter().enumerate() {
                let Some(n) = n.map(i128::from) else {
                    continue;
                };
                if n < min {
                    self.suppress(&col.name, row, "statistic_support_too_small");
                } else if let Some(k) = group.as_ref().and_then(|g| g[row]).map(i128::from)
                    && (self.small(k) || self.small(n - k))
                {
                    self.suppress(&col.name, row, "group_cell_too_small");
                }
            }
        }
    }

    /// The count the gate wrote on `truth` (before suppression), by row: the
    /// published N the residual-df and cluster rules read. `None` if no count
    /// rests on that truth.
    fn published_on(&self, truth: &str) -> Option<Vec<Option<i64>>> {
        self.cand
            .spec
            .columns
            .iter()
            .find(|c| c.role.is_count() && c.units.as_deref() == Some(truth))
            .and_then(|c| self.counts.get(c.name.as_str()))
            .cloned()
    }

    /// Where the published N less the rank is below the floor, the statistics
    /// resting on the rank's truth, but the rank and `restrictions`, are
    /// suppressed. The rule reads the published N, never the truth, so whether
    /// it fires says nothing the reader cannot see (N stays perturbed).
    fn residual_df(&mut self) {
        let cand = self.cand;
        let m = Model::of(cand);
        let Some(rank) = m.integers(model::RANK) else {
            return;
        };
        let support = |name: &str| {
            cand.spec
                .column(name)
                .and_then(|c| c.support.as_deref())
                .map(|s| truth_of(cand, s))
        };
        let truth = support(model::RANK).expect("a statistic");
        let published = self.published_on(truth);
        let scope: Vec<&str> = cand
            .spec
            .columns
            .iter()
            .filter(|c| {
                c.role == Role::Statistic
                    && support(&c.name) == Some(truth)
                    && c.name != model::RANK
                    && c.name != model::RESTRICTIONS
            })
            .map(|c| c.name.as_str())
            .collect();
        for (row, r) in rank.iter().enumerate() {
            let Some(r) = r else {
                continue;
            };
            let n = published.as_ref().and_then(|p| p[row]);
            if n.is_none_or(|n| i128::from(n) - i128::from(*r) < self.floor) {
                for name in &scope {
                    self.suppress(name, row, "residual_df_too_small");
                }
            }
        }
    }

    /// A cluster count is published only at or above the floor and at least
    /// 2D below the published N (the count on the same truth); whenever it is
    /// suppressed, the row's supplied inference goes with it.
    fn clusters(&mut self, d: i32) {
        let cand = self.cand;
        let m = Model::of(cand);
        let Some(clusters) = m.integers(model::CLUSTERS) else {
            return;
        };
        let support = cand
            .spec
            .column(model::CLUSTERS)
            .and_then(|c| c.support.as_deref())
            .expect("a statistic");
        let truth = truth_of(cand, support);
        let published = self.published_on(truth);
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
            if g < self.floor || n.is_none_or(|n| g > n - two_d) {
                self.suppress(model::CLUSTERS, row, "cluster_count_too_small");
            }
            if self.suppressed(model::CLUSTERS, row) {
                for name in &supplied {
                    self.suppress(name, row, "cluster_count_too_small");
                }
            }
        }
    }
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
    };
    pass.write_counts(policy);
    pass.statistics();
    pass.residual_df();
    pass.clusters(policy.cell_key.d);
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
        let mut by_rule: BTreeMap<&'static str, Vec<usize>> = BTreeMap::new();
        for (row, rule) in rules.iter().enumerate() {
            if let Some(rule) = rule {
                by_rule.entry(rule).or_default().push(row + 1);
            }
        }
        suppressed.extend(by_rule.into_iter().map(|(rule, rows)| Suppressed {
            column: col.name.clone(),
            rule,
            rows,
        }));
    }
    let flags = cand
        .spec
        .columns
        .iter()
        .find(|c| c.role == Role::ReviewFlag)
        .map_or_else(Vec::new, |c| {
            crate::rules::strings(cand.array(&c.name))
                .iter()
                .enumerate()
                .filter_map(|(row, code)| code.map(|code| (row + 1, code.to_owned())))
                .collect()
        });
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
