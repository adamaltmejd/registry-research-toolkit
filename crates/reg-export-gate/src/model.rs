//! The model columns of `aggregates` version 3, which some rules read by name
//! (`reg_export_gate/DESIGN.md`, "The gate applies the disclosure control"): a
//! design rule, the residual degrees of freedom and the cluster count need to
//! know which statistic is a rank, a cluster count or a supplied p-value. A
//! file holding a statistic (or, for `inference`, a dimension) of one of these
//! names gets its rules, whatever schema declares it.

use arrow_array::ArrayRef;

use crate::Role;
use crate::rules::{doubles, integers, strings, truth_of};
use crate::structure::Candidate;

pub(crate) const RANK: &str = "rank";
pub(crate) const CLUSTERS: &str = "clusters";
pub(crate) const RESTRICTIONS: &str = "restrictions";
pub(crate) const ESTIMATE: &str = "estimate";
pub(crate) const STD_ERROR: &str = "std_error";
pub(crate) const P_VALUE: &str = "p_value";
pub(crate) const CI_LOWER: &str = "ci_lower";
pub(crate) const CI_UPPER: &str = "ci_upper";
pub(crate) const R_SQUARED: &str = "r_squared";
pub(crate) const WALD_CHI2: &str = "wald_chi2";
pub(crate) const FIRST_STAGE_F: &str = "first_stage_f";
pub(crate) const INFERENCE: &str = "inference";
/// The supplied inference: what `inference` labels, and what goes with a
/// suppressed cluster count.
pub(crate) const SUPPLIED: [&str; 3] = [P_VALUE, CI_LOWER, CI_UPPER];

/// A decoded file's model columns, by name.
pub(crate) struct Model<'a> {
    cand: &'a Candidate,
}

impl<'a> Model<'a> {
    pub(crate) fn of(cand: &'a Candidate) -> Self {
        Model { cand }
    }

    fn array(&self, name: &str, role: Role) -> Option<&'a ArrayRef> {
        let col = self.cand.spec.column(name)?;
        (col.role == role).then(|| self.cand.array(name))
    }

    /// An integer statistic's cells (`rank`, `clusters`, `restrictions`).
    pub(crate) fn integers(&self, name: &str) -> Option<Vec<Option<i64>>> {
        let col = self.cand.spec.column(name)?;
        (col.ty == crate::ColumnType::Integer)
            .then(|| self.array(name, Role::Statistic).map(integers))
            .flatten()
    }

    /// A double statistic's cells.
    pub(crate) fn doubles(&self, name: &str) -> Option<Vec<Option<f64>>> {
        let col = self.cand.spec.column(name)?;
        (col.ty == crate::ColumnType::Double)
            .then(|| self.array(name, Role::Statistic).map(doubles))
            .flatten()
    }

    /// The `inference` dimension's cells, if it is a string dimension.
    pub(crate) fn strings(&self, name: &str) -> Option<Vec<Option<&'a str>>> {
        let col = self.cand.spec.column(name)?;
        (col.ty == crate::ColumnType::String)
            .then(|| self.array(name, Role::Dimension).map(strings))
            .flatten()
    }

    /// The truth a statistic rests on, per row.
    pub(crate) fn truth(&self, name: &str) -> Vec<Option<i64>> {
        let support = self
            .cand
            .spec
            .column(name)
            .and_then(|c| c.support.as_deref())
            .expect("a statistic");
        integers(self.cand.array(truth_of(self.cand, support)))
    }
}
