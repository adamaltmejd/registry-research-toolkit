//! The mock spec (`mock_spec.json`): everything `generate` reads, compiled from the
//! project, the saved catalog answers and the rules (crates/reg-mock/DESIGN.md). Closed
//! and versioned: an unknown field anywhere is a refusal.

use std::collections::BTreeMap;

use reg_core::manifest::{Encoding, Range, Storage};
use reg_core::project::{ColumnType, ExtractFormat};
use serde::{Deserialize, Serialize};

/// The spec `version` this crate writes and reads.
pub const SPEC_VERSION: u32 = 2;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub version: u32,
    pub format: ExtractFormat,
    pub layout: Layout,
    pub project: SpecProject,
    /// The catalog generation the saved answers came from.
    pub catalog_generation: String,
    /// The share of values written missing (NULL, or a sentinel code where the column
    /// has one) unless a column states its own.
    pub null_rate: f64,
    /// Key pools (simulated event entities below the unit) drawn once per unit and year
    /// and referenced from any file.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub keys: BTreeMap<String, SpecKeyPool>,
    pub files: Vec<SpecFile>,
}

/// A compiled key pool (simulated event entity below the unit): drawn once per unit and
/// year on its own random stream, with attributes drawn once per instance.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpecKeyPool {
    pub unit: Unit,
    pub mean: f64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attributes: BTreeMap<String, SpecPoolAttribute>,
}

/// One compiled attribute of a [`SpecKeyPool`], drawn once per instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum SpecPoolAttribute {
    /// A day within the instance's year, optionally on or after another date attribute
    /// of the same pool.
    Date {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<String>,
    },
    /// A code drawn from `codes`.
    Code { codes: Vec<Code> },
}

/// `delivery`: the steward's order file named the files and columns, so they are the
/// runner's. `standard`: no delivery layout was known; files follow
/// [`crate::compile::standard_file_name`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Layout {
    Delivery,
    Standard,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpecProject {
    pub name: String,
    pub hash: String,
}

/// One output file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpecFile {
    /// The file name without its extension.
    pub name: String,
    /// The project source it delivers (the first, when several share it).
    pub source: String,
    pub unit: Unit,
    #[serde(default)]
    pub population: Population,
    /// The expected rows per eligible unit and year (or per instance of `per_key`).
    pub rows_per_unit: f64,
    /// The key pool this file's rows hang off, when `rows_per_unit` is per pool instance
    /// rather than per unit and year.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub per_key: Option<String>,
    /// The years the file holds, ascending; empty for a timeless table.
    #[serde(default)]
    pub years: Vec<i32>,
    pub columns: Vec<SpecColumn>,
    /// The rows the runner keeps by code (crates/DESIGN.md, "Row filters by code"): a
    /// generated row whose value in the filter's column it does not admit is dropped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code_filter: Option<reg_core::manifest::CodeFilter>,
    /// Delimited text layout, when the source's rules state one: the file is written as
    /// text in this layout whatever [`Spec::format`] says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<TextLayout>,
}

impl SpecFile {
    /// The format this file is written in: text ([`ExtractFormat::Csv`]) when it carries
    /// a delimited text layout, else the spec's default format.
    #[must_use]
    pub fn effective_format(&self, default: ExtractFormat) -> ExtractFormat {
        if self.text.is_some() {
            ExtractFormat::Csv
        } else {
            default
        }
    }

    /// The extension this file is written with.
    #[must_use]
    pub fn extension(&self, default: ExtractFormat) -> &'static str {
        self.text
            .as_ref()
            .map_or_else(|| default.as_str(), |t| t.extension.as_str())
    }
}

fn default_true() -> bool {
    true
}

/// Delimited text layout options for a file written as text (`crates/reg-mock/DESIGN.md`).
/// Closed: unknown fields are refused. The defaults match the extract runner's CSV.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TextLayout {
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

impl Default for TextLayout {
    fn default() -> Self {
        Self {
            extension: TextExtension::default(),
            separator: Separator::default(),
            header: true,
            encoding: TextEncoding::default(),
            line_end: LineEnd::default(),
            quote: Quote::default(),
            missing: MissingText::default(),
            decimal: DecimalMark::default(),
            date: DateFormat::default(),
        }
    }
}

/// File extension for a delimited text file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TextExtension {
    #[default]
    Csv,
    Txt,
    Tsv,
    Dat,
}

impl TextExtension {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Txt => "txt",
            Self::Tsv => "tsv",
            Self::Dat => "dat",
        }
    }
}

/// Field delimiter for a delimited text file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Separator {
    #[default]
    #[serde(rename = ",")]
    Comma,
    #[serde(rename = ";")]
    Semicolon,
    #[serde(rename = "\t")]
    Tab,
    #[serde(rename = "|")]
    Pipe,
}

impl Separator {
    #[must_use]
    pub const fn as_char(self) -> char {
        match self {
            Self::Comma => ',',
            Self::Semicolon => ';',
            Self::Tab => '\t',
            Self::Pipe => '|',
        }
    }

    #[must_use]
    pub const fn as_byte(self) -> u8 {
        self.as_char() as u8
    }
}

/// Character encoding for a delimited text file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum TextEncoding {
    #[default]
    #[serde(rename = "utf-8")]
    Utf8,
    #[serde(rename = "windows-1252")]
    Windows1252,
}

/// Line ending for a delimited text file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LineEnd {
    #[default]
    Lf,
    Crlf,
}

impl LineEnd {
    #[must_use]
    pub const fn as_bytes(self) -> &'static [u8] {
        match self {
            Self::Lf => b"\n",
            Self::Crlf => b"\r\n",
        }
    }
}

/// Quoting rule for text fields in a delimited text file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Quote {
    #[default]
    Needed,
    None,
}

/// Text written for a missing (NULL) cell in a delimited text file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum MissingText {
    #[default]
    #[serde(rename = "")]
    Empty,
    #[serde(rename = "NA")]
    Na,
    #[serde(rename = ".")]
    Dot,
}

impl MissingText {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Empty => "",
            Self::Na => "NA",
            Self::Dot => ".",
        }
    }

    #[must_use]
    pub const fn as_bytes(self) -> &'static [u8] {
        self.as_str().as_bytes()
    }
}

/// Decimal mark for real and decimal columns in a delimited text file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum DecimalMark {
    #[default]
    #[serde(rename = ".")]
    Dot,
    #[serde(rename = ",")]
    Comma,
}

impl DecimalMark {
    #[must_use]
    pub const fn as_char(self) -> char {
        match self {
            Self::Dot => '.',
            Self::Comma => ',',
        }
    }
}

/// Date format for `date` columns in a delimited text file (datetimes stay ISO).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DateFormat {
    #[default]
    Iso,
    Yyyymmdd,
}

/// What one row describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Unit {
    Person,
    Firm,
}

/// Which units a register holds in a year. Absent bounds mean no limit.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Population {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_min: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_max: Option<u8>,
    /// Also units dead or emigrated before the year (a cause-of-death register).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub include_departed: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpecColumn {
    /// The column name in the file.
    pub name: String,
    /// A `.dta` file's name for it, when `name` is not a Stata name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stata_name: Option<String>,
    /// A `.dta` variable label: the full name of an aliased column.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// The type values are drawn and written in, after the precedence of
    /// [`crate::compile::resolve_type`].
    #[serde(rename = "type")]
    pub dtype: ColumnType,
    /// The SQL storage the runner writes the column from: the held storage, or `bigint`
    /// for an SCB löpnummer (the order's `lopnr`); absent when unknown or when the
    /// project overrides the type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<Storage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub length: Option<i64>,
    /// The documented codes a coded column draws from.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub codes: Vec<Code>,
    /// The unit attribute the value comes from, instead of a draw.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attribute: Option<Attribute>,
    /// The key pool whose instance id this column writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// A key pool's attribute (`<pool>.<attribute>`) whose instance value this column
    /// writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_attribute: Option<String>,
    /// The attribute's values as this column codes them (`female` → `2`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub map: BTreeMap<String, String>,
    /// How a [`Attribute::Year`] or [`Attribute::YearEnd`] column writes the year: the
    /// order file's row filter encoding. Absent: the plain year.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encoding: Option<Encoding>,
    /// A spell table's row filter ranges, on its start and end columns: the start is
    /// drawn on or before a range's `to` and the end on or after its `from`, so every
    /// mock spell passes the runner's overlap filter (crates/reg-mock/DESIGN.md).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub spell: Vec<Range>,
    /// The years the column is held in, when fewer than its file's; it is missing in
    /// the file's other years.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub years: Vec<i32>,
    /// The catalog flags the column an identifier.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub identifier: bool,
    /// The steward's order file flags this column an SCB löpnummer (`manifest::Column::lopnr`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub lopnr: bool,
    /// This column is entered by hand and its `codes` are project-owned (`manual.codes`
    /// in `project_data.json`), so pool references must stay within them.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub project_codes: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub null_rate: Option<f64>,
    /// The probability that a row of an amount is forced to 0 (one most units lack), as
    /// its own code 0 on a coded column; `null_rate` applies to the other rows, whose
    /// ordinary draw may also be 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zero_rate: Option<f64>,
    /// The separator of a packed column (the order file's `packed`): each value is one to
    /// three codes joined by it.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "reg_core::manifest::packed"
    )]
    pub packed: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Code {
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// A missing-value code (`okänd`, `uppgift saknas`), drawn as a missing value.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sentinel: bool,
}

/// Codes drawn as non-missing values: non-sentinel codes, or all codes when the list
/// documents sentinels only (never invent values outside the list).
pub(crate) fn drawable_codes(codes: &[Code]) -> impl Iterator<Item = &str> {
    let all_sentinel = codes.iter().all(|c| c.sentinel);
    codes
        .iter()
        .filter(move |c| !c.sentinel || all_sentinel)
        .map(|c| c.code.as_str())
}

/// The years the population must cover: every file's and column's years, or 2024 when
/// every file is timeless.
pub(crate) fn window(files: &[SpecFile]) -> (i32, i32) {
    let years = files.iter().flat_map(|f| {
        f.years
            .iter()
            .chain(f.columns.iter().flat_map(|c| &c.years))
    });
    let (min, max) = years.fold((i32::MAX, i32::MIN), |(lo, hi), &y| (lo.min(y), hi.max(y)));
    if min > max { (2024, 2024) } else { (min, max) }
}

/// The years a file emits rows in: its own, or `last` for a timeless file.
pub(crate) fn file_years(file: &SpecFile, last: i32) -> Vec<i32> {
    if file.years.is_empty() {
        vec![last]
    } else {
        file.years.clone()
    }
}

/// The emitted years each used key pool is referenced in, sorted ascending. Pools no
/// file uses via `per_key` are absent.
pub(crate) fn used_pool_years(spec: &Spec, last: i32) -> BTreeMap<&str, Vec<i32>> {
    let mut by_pool: BTreeMap<&str, std::collections::BTreeSet<i32>> = BTreeMap::new();
    for file in &spec.files {
        if let Some(pool_name) = file.per_key.as_deref()
            && spec.keys.contains_key(pool_name)
        {
            by_pool
                .entry(pool_name)
                .or_default()
                .extend(file_years(file, last));
        }
    }
    by_pool
        .into_iter()
        .map(|(name, years)| (name, years.into_iter().collect()))
        .collect()
}

/// A value a column takes from the unit rather than from a draw, so that a person's
/// age, sex and keys agree across every file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Attribute {
    PersonKey,
    /// The person's mother's and father's keys in the population, missing when unknown.
    MotherKey,
    FatherKey,
    FirmKey,
    Sex,
    BirthYear,
    BirthDate,
    Age,
    County,
    Municipality,
    DeathDate,
    /// The row's year, in the column's own encoding.
    Year,
    /// A spell table's end, in the column's own encoding: the later of the row's year's
    /// last day and its spell range's `from`, so a mock spell ends on or after its start.
    YearEnd,
}
