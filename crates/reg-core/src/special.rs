//! A date column's special values (`crates/DESIGN.md`, "Date encodings"): their grammar
//! and which column storage can hold one.

use serde::{Deserialize, Serialize};

use crate::iso_day_number;
use crate::manifest::Encoding;

/// A value a date variable may hold in place of a date, or a form for dates with an
/// unknown part.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct SpecialValue {
    /// Digits in year-month-day order (`0`, `99999999`, `19000101`), or the form
    /// `YYYYMM00`, `YYYY0000` (unknown day, or month and day) or `YYYY00` (unknown
    /// month of a `yyyymm` column).
    pub code: String,
    /// What the value means, when a source says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub label: Option<String>,
}

impl SpecialValue {
    /// Whether `code` is an exact value or one of the three forms.
    #[must_use]
    pub fn is_code(code: &str) -> bool {
        matches!(code, "YYYYMM00" | "YYYY0000" | "YYYY00")
            || (!code.is_empty() && code.bytes().all(|b| b.is_ascii_digit()))
    }

    /// Whether a column of published type `dtype`, stated `length` and date `encoding`
    /// can hold the value. A native date holds the calendar dates only; any other column
    /// needs an encoding, and a `date` text column writes an eight-digit value with
    /// hyphens.
    #[must_use]
    pub fn fits(
        &self,
        dtype: Option<&str>,
        length: Option<i64>,
        encoding: Option<Encoding>,
    ) -> bool {
        let code = self.code.as_str();
        if matches!(dtype, Some("date" | "datetime")) {
            return code.len() == 8
                && code.bytes().all(|b| b.is_ascii_digit())
                && iso_day_number(&format!("{}-{}-{}", &code[..4], &code[4..6], &code[6..]))
                    .is_some();
        }
        let Some(encoding) = encoding.filter(|e| e.fits(dtype, length)) else {
            return false;
        };
        match code {
            "YYYYMM00" | "YYYY0000" => matches!(encoding, Encoding::Yyyymmdd | Encoding::Date),
            "YYYY00" => encoding == Encoding::Yyyymm,
            exact => {
                let width = if encoding == Encoding::Date && exact.len() == 8 {
                    Encoding::Date.width()
                } else {
                    exact.len()
                };
                dtype != Some("text")
                    || length.is_none_or(|l| usize::try_from(l).is_ok_and(|l| width <= l))
            }
        }
    }
}
