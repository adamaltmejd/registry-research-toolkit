//! The model columns of `aggregates` version 6, which some rules read by name
//! (`reg_export_gate/DESIGN.md`, "`aggregates` version 6"): a design rule, the
//! residual degrees of freedom and the cluster count need to know which
//! statistic is a rank or a supplied p-value, which count holds the estimation
//! rows or the clusters, and which dimension names a second unit. A file holding
//! a column of one of these names, of its role (a statistic, a count, or for
//! `inference` and `unit` a dimension), gets its rules, whatever schema declares
//! it.

use arrow_array::ArrayRef;

use crate::rules::{doubles, integers, strings};
use crate::structure::Candidate;
use crate::{ColumnType, Role};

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
/// The check-only fit parameters `wald_chi2` names: the fewest parameters of any
/// fit a row rests on.
pub(crate) const FIT_PARAMS_TRUE: &str = "fit_params_true";
pub(crate) const FIRST_STAGE_F: &str = "first_stage_f";
pub(crate) const INFERENCE: &str = "inference";
/// The `small_share` flag's columns, a mean and its value, and the dimension
/// naming a row's table, by which `id_like_labels` groups rows.
pub(crate) const STATISTIC: &str = "statistic";
pub(crate) const VALUE: &str = "value";
pub(crate) const TABLE: &str = "table";
/// The count of a model's estimation rows, which the residual
/// degrees-of-freedom rule reads (published) and bounds a cluster count by
/// (its truth).
pub(crate) const N_OBS: &str = "n_obs";
/// A descriptive row's second unit: its name, and the count of it.
pub(crate) const UNIT: &str = "unit";
pub(crate) const N_UNITS: &str = "n_units";
/// The persons count an exact `n_units` is floored beside.
pub(crate) const N_PERSONS: &str = "n_persons";
/// What the residual degrees-of-freedom rule suppresses: the model statistics
/// and the cluster count, never the other counts, `rank` or `restrictions`.
pub(crate) const DF_SCOPE: [&str; 9] = [
    ESTIMATE,
    STD_ERROR,
    P_VALUE,
    CI_LOWER,
    CI_UPPER,
    FIRST_STAGE_F,
    R_SQUARED,
    WALD_CHI2,
    CLUSTERS,
];
/// The supplied inference: what `inference` labels, and what goes with a
/// suppressed cluster count.
pub(crate) const SUPPLIED: [&str; 3] = [P_VALUE, CI_LOWER, CI_UPPER];
/// The inference class (R8, `reg_export_gate/DESIGN.md`): every model
/// statistic but the estimate, each of which on an intercept-only fit gives
/// back the standard error, or is suppressed with them all. The
/// intercept-only rule suppresses it; setup requires it `double`, beside the
/// parameter count. A model statistic added to the schema joins it unless it
/// cannot reveal the standard error.
pub(crate) const INFERENCE_CLASS: [&str; 7] = [
    STD_ERROR,
    P_VALUE,
    CI_LOWER,
    CI_UPPER,
    FIRST_STAGE_F,
    R_SQUARED,
    WALD_CHI2,
];

/// A decoded file's model columns, by name.
pub(crate) struct Model<'a> {
    cand: &'a Candidate,
}

impl<'a> Model<'a> {
    pub(crate) fn of(cand: &'a Candidate) -> Self {
        Model { cand }
    }

    /// The cells of the column `name`, if it has this type and role.
    fn typed(&self, name: &str, ty: ColumnType, role: Role) -> Option<&'a ArrayRef> {
        let col = self.cand.spec.column(name)?;
        (col.ty == ty && col.role == role).then(|| self.cand.array(name))
    }

    /// An integer statistic's cells (`rank`, `restrictions`).
    pub(crate) fn integers(&self, name: &str) -> Option<Vec<Option<i64>>> {
        self.typed(name, ColumnType::Integer, Role::Statistic)
            .map(integers)
    }

    /// A double statistic's cells.
    pub(crate) fn doubles(&self, name: &str) -> Option<Vec<Option<f64>>> {
        self.typed(name, ColumnType::Double, Role::Statistic)
            .map(doubles)
    }

    /// The `inference` dimension's cells, if it is a string dimension.
    pub(crate) fn strings(&self, name: &str) -> Option<Vec<Option<&'a str>>> {
        self.typed(name, ColumnType::String, Role::Dimension)
            .map(strings)
    }

    /// A gate-written count of this name.
    pub(crate) fn count(&self, name: &str) -> Option<&'a crate::Column> {
        self.cand.spec.column(name).filter(|c| c.role.is_count())
    }

    /// Per row, whether `col` is the `n_units` count on a row whose `unit` the
    /// policy declares public: counted exactly, floored on its persons only.
    pub(crate) fn exact(&self, col: &crate::Column, policy: &crate::Policy) -> Vec<bool> {
        let rows = self.cand.rows();
        match self.strings(UNIT) {
            Some(unit) if col.name == N_UNITS && col.role.is_count() => unit
                .iter()
                .map(|u| u.is_some_and(|u| policy.exact_unit(u)))
                .collect(),
            _ => vec![false; rows],
        }
    }

    /// The degrees-of-freedom rule's inputs, where the file has them: the
    /// `n_obs` count and the check-only parameters `rank` names.
    pub(crate) fn df(&self) -> Option<(&'a crate::Column, &'a str)> {
        let rank = self.cand.spec.column(RANK)?;
        let parameters = rank.parameters.as_deref()?;
        (rank.role == Role::Statistic).then_some(())?;
        Some((self.count(N_OBS)?, parameters))
    }

    /// The check-only column `wald_chi2` names: the fewest parameters of any
    /// fit the row rests on, so a test across models that spans an
    /// intercept-only fit is one.
    pub(crate) fn fit_parameters(&self) -> Option<&'a str> {
        let wald = self.cand.spec.column(WALD_CHI2)?;
        (wald.role == Role::Statistic).then_some(())?;
        wald.parameters.as_deref()
    }
}
