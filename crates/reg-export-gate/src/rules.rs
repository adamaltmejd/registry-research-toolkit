//! The structure rules on values (`reg_export_gate/DESIGN.md`, "The check"):
//! what the pipeline supplies must be possible evidence before any figure is
//! written from it. None depends on the real data's cell sizes, so a mock run
//! meets them as a real run does.
//!
//! - `cell_key_invalid`: a count's key is null beside a non-null truth (but
//!   on a public unit's `n_units`, counted exactly), non-null beside a null
//!   truth, outside `0..2^key_bits`, or non-zero on a true 0.
//! - `truth_invalid`: a negative truth, a truth so large its published count
//!   would leave `int64`, a count's truth beside null persons, estimation rows
//!   fewer than the persons, or parameters fewer than the rank.
//! - `design_invalid`: a string outside its dimension's `values`, a null in a
//!   `required` dimension, dominance shares out of order, and the model
//!   columns' rules, by name ([`model`](crate::model)).
//! - `review_flag_invalid`: a flag outside the policy's codes.
//!
//! The support-cell join's rules are [`cells`](crate::cells)'.
//!
//! Integer rules compare in `i128`, so no sum or difference of two `int64`
//! values wraps.

use std::collections::BTreeSet;

use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef};

use crate::model::{self, Model};
use crate::structure::Candidate;
use crate::{ColumnType, Finding, Policy, Role};

/// An integer column's cells, widened; the structure check admitted only
/// `int32` and `int64` for an integer column.
pub(crate) fn integers(array: &ArrayRef) -> Vec<Option<i64>> {
    use arrow_array::types::{Int32Type, Int64Type};
    use arrow_schema::DataType;
    match array.data_type() {
        DataType::Int32 => array
            .as_primitive::<Int32Type>()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        DataType::Int64 => array.as_primitive::<Int64Type>().iter().collect(),
        other => unreachable!("structure admitted {other} as an integer"),
    }
}

pub(crate) fn doubles(array: &ArrayRef) -> Vec<Option<f64>> {
    array.as_primitive::<Float64Type>().iter().collect()
}

pub(crate) fn strings(array: &ArrayRef) -> Vec<Option<&str>> {
    array.as_string::<i32>().iter().collect()
}

/// The check-only column holding a statistic's truth: its support when that is
/// check-only, else the support count's `units`.
pub(crate) fn truth_of<'a>(cand: &'a Candidate, support: &'a str) -> &'a str {
    let spec = cand
        .spec
        .column(support)
        .expect("the schema check found it");
    if spec.role == Role::CheckOnly {
        support
    } else {
        spec.units.as_deref().expect("setup required units")
    }
}

/// Findings, one per rule and column.
#[derive(Default)]
struct Found(BTreeSet<(&'static str, String)>);

impl Found {
    fn add(&mut self, rule: &'static str, column: &str) {
        self.0.insert((rule, column.to_owned()));
    }
}

fn counts(found: &mut Found, cand: &Candidate, policy: &Policy) {
    let modulus = 1_i128 << policy.cell_key.key_bits;
    let d = i128::from(policy.cell_key.d);
    for col in cand.spec.columns.iter().filter(|c| c.role.is_count()) {
        let units = col.units.as_deref().expect("setup required units");
        let key_name = col.cell_key.as_deref().expect("setup required a cell key");
        let truth = integers(cand.array(units));
        let key = integers(cand.array(key_name));
        // A public unit is counted without its key, which may then be null.
        let exact = Model::of(cand).exact(col, policy);
        for ((t, k), exact) in truth.iter().zip(&key).zip(exact) {
            let bad_key = match (t, k) {
                (None, None) => false,
                (Some(_), None) => !exact,
                (None, Some(_)) => true,
                (Some(t), Some(k)) => {
                    let k = i128::from(*k);
                    !(0..modulus).contains(&k) || (*t == 0 && k != 0)
                }
            };
            if bad_key {
                found.add("cell_key_invalid", key_name);
            }
            if t.is_some_and(|t| i128::from(t) + d > i128::from(i64::MAX)) {
                found.add("truth_invalid", units);
            }
        }
    }
}

fn truths(found: &mut Found, cand: &Candidate) {
    let mut names: BTreeSet<&str> = BTreeSet::new();
    for col in &cand.spec.columns {
        names.extend(col.units.as_deref());
        names.extend(col.persons.as_deref());
        names.extend(col.unit_support.as_deref());
        names.extend(col.parameters.as_deref());
        names.extend(col.nonzero.as_deref());
        if let Some(support) = col.support.as_deref() {
            names.insert(truth_of(cand, support));
        }
    }
    names.extend(cand.spec.cells.as_ref().map(|c| c.within.as_str()));
    for name in names {
        if integers(cand.array(name)).iter().flatten().any(|&v| v < 0) {
            found.add("truth_invalid", name);
        }
    }
    // No more contributors than the row's persons, or units where it has them.
    for col in &cand.spec.columns {
        let (Some(nonzero), Some(support)) = (col.nonzero.as_deref(), col.support.as_deref())
        else {
            continue;
        };
        let k = integers(cand.array(nonzero));
        for name in [Some(truth_of(cand, support)), col.unit_support.as_deref()]
            .into_iter()
            .flatten()
        {
            let over = k
                .iter()
                .zip(integers(cand.array(name)))
                .any(|(k, n)| matches!((k, n), (Some(k), Some(n)) if *k > n));
            if over {
                found.add("truth_invalid", nonzero);
            }
        }
    }
    // A count resting on persons counts something of theirs: never without them.
    for col in cand.spec.columns.iter().filter(|c| c.role.is_count()) {
        let (Some(units), Some(persons)) = (col.units.as_deref(), col.persons.as_deref()) else {
            continue;
        };
        let x = integers(cand.array(units));
        let p = integers(cand.array(persons));
        // Estimation rows hold each of the model's persons at least once.
        let fewer = col.name == model::N_OBS;
        let bad = x.iter().zip(&p).any(|(x, p)| match (x, p) {
            (Some(_), None) => true,
            (Some(x), Some(p)) => fewer && x < p,
            _ => false,
        });
        if bad {
            found.add("truth_invalid", units);
        }
    }
    // Every estimated parameter, so never fewer than the published rank.
    let m = Model::of(cand);
    if let (Some(rank), Some(parameters)) = (
        m.integers(model::RANK),
        cand.spec
            .column(model::RANK)
            .and_then(|c| c.parameters.as_deref()),
    ) {
        let params = integers(cand.array(parameters));
        if rank
            .iter()
            .zip(&params)
            .any(|(r, p)| matches!((r, p), (Some(r), Some(p)) if p < r))
        {
            found.add("truth_invalid", parameters);
        }
    }
}

fn design(found: &mut Found, cand: &Candidate) {
    for col in &cand.spec.columns {
        if col.required == Some(true) && cand.array(&col.name).null_count() > 0 {
            found.add("design_invalid", &col.name);
        }
        if let Some(values) = &col.values {
            let outside = strings(cand.array(&col.name))
                .iter()
                .flatten()
                .any(|v| !values.iter().any(|a| a == v));
            if outside {
                found.add("design_invalid", &col.name);
            }
        }
    }
    let m = Model::of(cand);
    let at_least_one = |name: &str| {
        m.integers(name)
            .is_some_and(|v| v.iter().flatten().any(|&x| x < 1))
    };
    for name in [model::RANK, model::RESTRICTIONS] {
        if at_least_one(name) {
            found.add("design_invalid", name);
        }
    }
    if let (Some(rank), Some(estimate)) = (m.integers(model::RANK), m.doubles(model::ESTIMATE))
        && rank
            .iter()
            .zip(&estimate)
            .any(|(r, e)| r.is_none() && e.is_some())
    {
        found.add("design_invalid", model::RANK);
    }
    for name in [model::STD_ERROR, model::WALD_CHI2, model::FIRST_STAGE_F] {
        if m.doubles(name)
            .is_some_and(|v| v.iter().flatten().any(|&x| x < 0.0))
        {
            found.add("design_invalid", name);
        }
    }
    if m.doubles(model::R_SQUARED)
        .is_some_and(|v| v.iter().flatten().any(|&x| x > 1.0))
    {
        found.add("design_invalid", model::R_SQUARED);
    }
    if let Some(count) = m.count(model::CLUSTERS) {
        // Bounded by the estimation rows where the file counts them (else by
        // its persons): one-way clustering by cutoff can have more clusters
        // than persons.
        let truth = count.units.as_deref().expect("units");
        let clusters = integers(cand.array(truth));
        let bound = m
            .count(model::N_OBS)
            .and_then(|c| c.units.as_deref())
            .or(count.persons.as_deref());
        let n = bound.map(|b| integers(cand.array(b)));
        let bad = clusters.iter().enumerate().any(|(i, g)| {
            let n = n.as_ref().and_then(|n| n[i]);
            g.is_some_and(|g| g < 1 || n.is_some_and(|n| g > n))
        });
        if bad {
            found.add("design_invalid", truth);
        }
    }
    if let Some(inference) = m.strings(model::INFERENCE) {
        let supplied: Vec<Vec<Option<f64>>> = model::SUPPLIED
            .iter()
            .filter_map(|c| m.doubles(c))
            .collect();
        // Labelled exactly when some inference is supplied.
        let unlabelled = inference
            .iter()
            .enumerate()
            .any(|(i, kind)| kind.is_some() != supplied.iter().any(|c| c[i].is_some()));
        if unlabelled {
            found.add("design_invalid", model::INFERENCE);
        }
        // A normal row's p-value follows from its interval, so it is the reader's.
        let normal_p = m.doubles(model::P_VALUE).is_some_and(|p| {
            inference
                .iter()
                .zip(&p)
                .any(|(kind, p)| *kind == Some("normal") && p.is_some())
        });
        if normal_p {
            found.add("design_invalid", model::P_VALUE);
        }
    }
}

/// A row names its second unit exactly when it counts it.
fn unit(found: &mut Found, cand: &Candidate) {
    let m = Model::of(cand);
    let (Some(unit), Some(count)) = (m.strings(model::UNIT), m.count(model::N_UNITS)) else {
        return;
    };
    let truth = integers(cand.array(count.units.as_deref().expect("units")));
    if unit
        .iter()
        .zip(&truth)
        .any(|(u, t)| u.is_some() != t.is_some())
    {
        found.add("design_invalid", model::UNIT);
    }
}

/// A statistic's dominance shares: both null or both set, with 0 <= s1 <= s12
/// <= 1. A NaN is left to the disclosure step (`nan_value`).
fn shares(found: &mut Found, cand: &Candidate) {
    for col in &cand.spec.columns {
        let Some([top_1, top_2]) = col.dominance.as_deref() else {
            continue;
        };
        let s1 = doubles(cand.array(top_1));
        let s12 = doubles(cand.array(top_2));
        let bad = s1.iter().zip(&s12).any(|(a, b)| match (a, b) {
            (None, None) => false,
            (Some(a), Some(b)) if a.is_nan() || b.is_nan() => false,
            (Some(a), Some(b)) => !(0.0 <= *a && a <= b && *b <= 1.0),
            _ => true,
        });
        if bad {
            found.add("design_invalid", top_1);
        }
    }
}

fn review_flags(found: &mut Found, cand: &Candidate, policy: &Policy) {
    let codes = policy.review_flags.as_deref().unwrap_or_default();
    for col in cand
        .spec
        .columns
        .iter()
        .filter(|c| c.role == Role::ReviewFlag)
    {
        let outside = strings(cand.array(&col.name))
            .iter()
            .flatten()
            .any(|v| !codes.iter().any(|c| c == v));
        if outside {
            found.add("review_flag_invalid", &col.name);
        }
    }
}

/// The value rules' findings over the decoded files, located by file and column.
pub(crate) fn check(candidates: &[Candidate], policy: &Policy) -> Vec<Finding> {
    let mut findings = Vec::new();
    for cand in candidates {
        let mut found = Found::default();
        counts(&mut found, cand, policy);
        truths(&mut found, cand);
        design(&mut found, cand);
        unit(&mut found, cand);
        shares(&mut found, cand);
        review_flags(&mut found, cand, policy);
        findings.extend(
            found
                .0
                .iter()
                .map(|(rule, column)| Finding::column(rule, &cand.spec.name, column)),
        );
    }
    findings
}

/// Whether `col` in `cand` is a `double` statistic (rounded, NaN-checked).
pub(crate) fn is_double_statistic(col: &crate::Column) -> bool {
    col.role == Role::Statistic && col.ty == ColumnType::Double
}

/// Whether a non-null cell of a `double` column is NaN, by `array`'s validity.
pub(crate) fn has_nan(array: &ArrayRef) -> bool {
    (0..array.len())
        .any(|i| array.is_valid(i) && array.as_primitive::<Float64Type>().value(i).is_nan())
}
