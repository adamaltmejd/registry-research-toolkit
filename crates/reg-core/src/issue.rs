//! The located finding (`shape.Issue`) and the result period (`shape.Period`) that the
//! order check, `validate` and the MONA order file ([`crate::manifest`]) share
//! (crates/DESIGN.md, "The logical order" and "MONA order file").

use serde::{Deserialize, Serialize};

use crate::{IssueLevel, ValidationIssue};
pub use reg_base::iso_day;

/// A half-open `[start, end)` of ISO days, `null` for an open end.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct Period {
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub start: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub end: Option<String>,
}

impl Period {
    /// The period of the day numbers `[start, end)`; an end equal to its `open`
    /// sentinel (`meta` `open_start`, `open_end`) is `null`.
    #[must_use]
    pub fn new(open: (i64, i64), start: i64, end: i64) -> Self {
        Self {
            start: (start != open.0).then(|| iso_day(start)),
            end: (end != open.1).then(|| iso_day(end)),
        }
    }

    /// The day numbers `[start, end)`, an open end read as its `open` sentinel.
    ///
    /// # Panics
    ///
    /// When a bound is not an ISO day, which [`Period::new`] never writes.
    #[must_use]
    pub fn days(&self, open: (i64, i64)) -> (i64, i64) {
        let day = |iso: &Option<String>, sentinel| {
            iso.as_deref()
                .map_or(sentinel, |d| crate::iso_day_number(d).expect("an ISO day"))
        };
        (day(&self.start, open.0), day(&self.end, open.1))
    }
}

/// A provider's quality note as an order meets it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct OrderQualityNote {
    /// The provider's note, verbatim.
    pub text: String,
    /// The columns it is listed for, those met on the same days together.
    pub listed: Vec<ListedColumns>,
}

/// Columns a quality note is listed for, and the ordered days it meets on them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ListedColumns {
    /// The column names, as the order gives them.
    pub columns: Vec<String>,
    pub periods: Vec<Period>,
}

/// A project issue or an order finding, located in the project.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct Issue {
    pub level: IssueLevel,
    pub code: String,
    /// An RFC 6901 pointer into the project; empty for the whole document.
    pub path: String,
    pub message: String,
    /// The project source's name.
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub source: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub variable: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub table: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub period: Option<Period>,
    /// The days of a `period_clipped` whose `period` is null because they are several
    /// stretches. The message names them; a steward's holdings stage reads them here.
    #[serde(skip)]
    pub stretches: Vec<Period>,
    /// The successor a `variable_replaced` finding names, or the successor table of an
    /// undated succession (`table_succession_undated`).
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub successor_fqid: Option<String>,
    /// The other variables a `period_clipped` finding names as having data on its
    /// days (the same delivered column, or linked by succession), in the order its
    /// message names them. Absent when none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub related_fqids: Vec<String>,
    /// The order's column names for a finding on several columns. Not part of the
    /// order file's finding: a server serves it beside the names (`NamedIssue`).
    #[serde(skip)]
    pub columns: Vec<String>,
    /// A `quality_note`'s text and columns apart from `message`'s words; served like
    /// `columns`.
    #[serde(skip)]
    pub quality_note: Option<OrderQualityNote>,
}

impl Issue {
    /// An issue with no source, variable, table, period, successor or related ids; set those with
    /// struct update (`Issue { source: .., ..Issue::new(..) }`).
    #[must_use]
    pub fn new(
        level: IssueLevel,
        code: &str,
        path: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            level,
            code: code.to_owned(),
            path: path.into(),
            message: message.into(),
            source: None,
            variable: None,
            table: None,
            period: None,
            stretches: Vec::new(),
            successor_fqid: None,
            related_fqids: Vec::new(),
            columns: Vec::new(),
            quality_note: None,
        }
    }

    /// Whether the issue blocks: an `error`.
    #[must_use]
    pub fn blocks(&self) -> bool {
        self.level == IssueLevel::Error
    }

    /// The ordering within one anchor (a source, a binding, a panel): code, then period
    /// start.
    #[must_use]
    pub fn key(&self) -> (String, Option<String>) {
        (
            self.code.clone(),
            self.period.as_ref().and_then(|p| p.start.clone()),
        )
    }
}

/// A structural issue, whose located fields are `null`.
impl From<ValidationIssue> for Issue {
    fn from(issue: ValidationIssue) -> Self {
        Self {
            successor_fqid: issue.successor_fqid,
            ..Self::new(issue.level, issue.code, issue.path, issue.message)
        }
    }
}
