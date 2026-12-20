//! The mock rules (`mock_rules.json`): what the catalog cannot say, written by the
//! agent and reviewed by the researcher. Who each source holds, how many rows a unit
//! has, which columns are unit attributes, and the delivery's departures from the
//! catalog. Columns the catalog does not document are the project's (manual items), not
//! the rules'. Closed and versioned like the spec.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::spec::{
    Attribute, Code, DateFormat, DecimalMark, LineEnd, MissingText, Population, Quote, Separator,
    TextEncoding, TextExtension, TextLayout, Unit,
};

/// The rules `version` this crate reads.
pub const RULES_VERSION: u32 = 2;

/// The default share of missing values.
pub const DEFAULT_NULL_RATE: f64 = 0.02;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rules {
    pub version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub null_rate: Option<f64>,
    /// Named key pools (simulated event entities below the unit), project-wide.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub keys: BTreeMap<String, KeyPoolRules>,
    /// One entry per project source, by its name.
    pub sources: BTreeMap<String, SourceRules>,
    /// A file name the compiled spec would use → the name the delivery uses.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub rename: BTreeMap<String, String>,
}

/// A simulated event entity below the unit (such as a hospital stay or prescription):
/// each unit gets instances per year drawn from `mean`, with `attributes` drawn once per
/// instance and referenced from any file across sources.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyPoolRules {
    pub unit: Unit,
    pub mean: f64,
    pub reason: String,
    /// Attributes drawn once per instance, referenced as `"<pool>.<attribute>"`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attributes: BTreeMap<String, PoolAttributeRules>,
}

/// One attribute of a [`KeyPoolRules`] instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum PoolAttributeRules {
    /// A day within the instance's year, optionally on or after another date attribute
    /// of the same pool.
    Date {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<String>,
    },
    /// A code drawn from inline `codes`, a project CSV lookup file (`codes_from`), or
    /// (when neither is set) the catalog/project codes of the columns referencing it.
    Code {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        codes: Option<Vec<Code>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        codes_from: Option<CodesFrom>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceRules {
    pub unit: Unit,
    #[serde(default)]
    pub population: Population,
    pub rows_per_unit: RowsPerUnit,
    /// By the column's name in the file.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub columns: BTreeMap<String, ColumnRules>,
    /// Delimited text layout for this source's files, overriding `extract_format`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub layout: Option<FileLayout>,
}

fn default_true() -> bool {
    true
}

/// A source's delimited text layout in `mock_rules.json` (`crates/reg-mock/DESIGN.md`).
/// Closed: unknown fields are refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileLayout {
    /// File name pattern without extension: `{year}` is required for a yearly source
    /// and refused for a timeless one (`layout_file_pattern`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    #[serde(default)]
    pub extension: TextExtension,
    #[serde(default)]
    pub separator: Separator,
    #[serde(default = "default_true")]
    pub header: bool,
    #[serde(default)]
    pub encoding: TextEncoding,
    #[serde(default)]
    pub line_end: LineEnd,
    #[serde(default)]
    pub quote: Quote,
    #[serde(default)]
    pub missing: MissingText,
    #[serde(default)]
    pub decimal: DecimalMark,
    #[serde(default)]
    pub date: DateFormat,
}

impl FileLayout {
    #[must_use]
    pub fn text_layout(&self) -> TextLayout {
        TextLayout {
            extension: self.extension,
            separator: self.separator,
            header: self.header,
            encoding: self.encoding,
            line_end: self.line_end,
            quote: self.quote,
            missing: self.missing,
            decimal: self.decimal,
            date: self.date,
        }
    }
}

/// Rows per eligible unit and year (or per instance of `per_key`), with the reason the
/// agent chose it, so a reviewer can judge it (one for a yearly snapshot, more for events
/// such as diagnoses).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowsPerUnit {
    /// Hang this source's rows off a key pool: `mean` rows per pool instance instead of
    /// per unit and year.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub per_key: Option<String>,
    pub mean: f64,
    pub reason: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnRules {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attribute: Option<Attribute>,
    /// The key pool whose instance id this column writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// A key pool's attribute (`<pool>.<attribute>`) whose instance value this column
    /// writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_attribute: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub map: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub null_rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zero_rate: Option<f64>,
    /// The delivery's codes, replacing the catalog's; a column entered by hand states
    /// its codes in the project instead (`codes_in_project`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codes: Option<Vec<Code>>,
    /// A project CSV lookup file supplying the column's codes, replacing the catalog's;
    /// mutually exclusive with `codes` (`codes_both`). On a manual column, allowed only
    /// when the project states no codes for it (`codes_in_project`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codes_from: Option<CodesFrom>,
}

/// A project CSV lookup file supplying a column's codes (UTF-8, with a header).
/// `file` is relative to `mock_rules.json` and must stay inside its folder.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CodesFrom {
    pub file: String,
    pub column: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}
