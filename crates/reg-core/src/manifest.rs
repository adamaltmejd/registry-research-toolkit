//! The MONA order file (crates/DESIGN.md, "MONA order file"): the closed, versioned
//! manifest `materialize_order` writes and `reg_mona_runner/extract.R` reads.
//! Every object refuses an unknown field; an absent optional field means none.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::is_letter;
use crate::issue::{Issue, Period};
use crate::project::ExtractFormat;

/// The manifest `version` this crate writes; the runner refuses every other.
pub const MANIFEST_VERSION: u32 = 9;

/// The order file: one file per table and delivery, with its columns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// The order file format's version; the runner refuses every other.
    pub version: u32,
    /// The project's `extract_format`.
    pub extract_format: ExtractFormat,
    pub provenance: Provenance,
    /// By first appearance in the order, then name.
    pub files: Vec<File>,
    /// Every requested variable the order delivers less of than requested.
    pub clips: Vec<Clip>,
    /// The non-blocking findings (level `warning` or `info`).
    pub findings: Vec<Issue>,
}

/// Which artifacts and which project the order binds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct Provenance {
    pub mode: Mode,
    /// The data holder whose tables serve the order.
    pub steward: String,
    pub catalog: CatalogIdentity,
    pub holdings: HoldingsIdentity,
    /// The reference catalog's own `generation_id`.
    pub base_generation: String,
    pub project: ProjectIdentity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ManifestMode))]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    StewardHoldings,
}

/// The catalog version the order was checked against.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct CatalogIdentity {
    pub release: String,
    pub schema: String,
    pub generation: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct HoldingsIdentity {
    pub owner: String,
    pub generation: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ProjectIdentity {
    pub schema_version: String,
    /// A hash of the project document.
    pub project_hash: String,
    /// Never blank: an unnamed project is `project_unnamed`.
    pub name: String,
}

/// One output file: one of the holder's tables in one delivery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ManifestFile))]
#[serde(deny_unknown_fields)]
pub struct File {
    /// The file's name without the extension; the runner adds the format's extension.
    pub name: String,
    /// The exact schema and table in the database.
    pub schema: String,
    pub table: String,
    /// The authored delivery period; null for a timeless table.
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub delivery: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
    /// The projection token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub projection: Option<String>,
    /// Absent: every row of the table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_filter: Option<RowFilter>,
    /// Absent: no code filter. A row is kept when it passes both filters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code_filter: Option<CodeFilter>,
    /// Requested columns in request order, then the row keys. Each is checked against
    /// its role when read ([`Column::role_error`]).
    #[serde(deserialize_with = "columns")]
    pub columns: Vec<Column>,
}

/// Keep a row whose period value lies in any range; for a spell table, a row whose
/// spell overlaps any range (crates/DESIGN.md, "Spell overlap"). With `keep_undated`,
/// also a row without a readable period value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct RowFilter {
    /// The period column; for a spell table, the spell start.
    pub column: String,
    /// A spell table's end column, read in the same encoding: a row is kept for a range
    /// when its start is on or before `to` and its end is NULL or on or after `from`.
    /// Absent: the start alone is compared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_column: Option<String>,
    pub encoding: Encoding,
    /// Sorted and disjoint.
    pub ranges: Vec<Range>,
    /// Also keep a row whose period value (a spell's start) is missing or unreadable:
    /// written when the request covers the whole stated delivery. Only `true` is written
    /// or read; `false` and `null` are refused, as the runner refuses them.
    #[serde(
        default,
        skip_serializing_if = "std::ops::Not::not",
        deserialize_with = "only_true"
    )]
    #[cfg_attr(feature = "openapi", schema(schema_with = keep_undated_schema))]
    pub keep_undated: bool,
}

/// A code filter's limits, checked again by `extract.R` (its `CODE_FILTER_MAX`,
/// `CODE_ENTRY_MAX` and `PARAMS_MAX`): entries per file, characters per entry, and the
/// parameters `sp_executesql` binds per file (codes, prefixes and period bounds).
pub const CODE_FILTER_MAX: usize = 1_000;
pub const CODE_ENTRY_MAX: usize = 64;
pub const PARAMS_MAX: usize = 2_100;
/// The magnitude from which a `float` no longer holds every whole number.
const FLOAT_EXACT: u64 = 1 << 53;

/// Keep a row whose `column` equals one of `codes` or starts with one of `prefixes`
/// (crates/DESIGN.md, "Row filters by code"). Built by [`CodeFilter::new`]: both lists
/// sorted, each once, without a prefix another kept prefix covers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct CodeFilter {
    pub column: String,
    pub codes: Vec<String>,
    pub prefixes: Vec<String>,
}

impl CodeFilter {
    /// The filter on `column` keeping `codes` and `prefixes`, sorted, each once, with a
    /// prefix that a shorter kept prefix starts dropped.
    #[must_use]
    pub fn new<'a>(
        column: &str,
        codes: impl IntoIterator<Item = &'a str>,
        prefixes: impl IntoIterator<Item = &'a str>,
    ) -> Self {
        // In sorted order every string between a prefix and one it covers also starts
        // with it, so one pass against the last kept prefix drops the covered ones.
        let mut all: Vec<&str> = prefixes.into_iter().collect();
        all.sort_unstable();
        let mut kept: Vec<String> = Vec::new();
        for p in all {
            if kept.last().is_none_or(|k| !p.starts_with(k.as_str())) {
                kept.push(p.to_owned());
            }
        }
        // A code a prefix covers stays: SQL Server's `=` ignores trailing spaces and
        // `LIKE` does not, so `A ` as a code and as a prefix keep different rows.
        let mut codes: Vec<String> = codes.into_iter().map(str::to_owned).collect();
        codes.sort_unstable();
        codes.dedup();
        Self {
            column: column.to_owned(),
            codes,
            prefixes: kept,
        }
    }

    /// The filter a file shared by several sources keeps: the union of their entries when
    /// every source filters, all on one column; none when one does not filter or two
    /// filter different columns, since one column's list cannot keep another's rows.
    #[must_use]
    pub fn union<'a>(filters: impl IntoIterator<Item = Option<&'a Self>>) -> Option<Self> {
        let filters: Vec<&Self> = filters.into_iter().collect::<Option<_>>()?;
        let column = &filters.first()?.column;
        if filters.iter().any(|f| f.column != *column) {
            return None;
        }
        Some(Self::new(
            column,
            filters
                .iter()
                .flat_map(|f| f.codes.iter().map(String::as_str)),
            filters
                .iter()
                .flat_map(|f| f.prefixes.iter().map(String::as_str)),
        ))
    }

    /// The family a code filter selects a column stored as `sql_type` in: text for
    /// `char`, `varchar`, `nchar` and `nvarchar`, integer for `tinyint`, `smallint`,
    /// `int`, `bigint` and `float` (a column of whole numbers); none for any other type.
    /// [`Self::selects`] says which entries it takes.
    #[must_use]
    pub fn storage(sql_type: &str) -> Option<StorageFamily> {
        match sql_type.to_ascii_lowercase().as_str() {
            "char" | "varchar" | "nchar" | "nvarchar" => Some(StorageFamily::Text),
            "tinyint" | "smallint" | "int" | "bigint" | "float" => Some(StorageFamily::Integer),
            _ => None,
        }
    }

    /// Whether a column stored as `sql_type` is selected exactly by `codes` and
    /// `prefixes`: text by any, an integer type by integer codes, and `float` by those below
    /// 2^53 in magnitude, above which the comparison rounds. Twin: `check_codes` in
    /// `extract.R`.
    #[must_use]
    pub fn selects(sql_type: &str, codes: &[String], prefixes: &[String]) -> bool {
        match Self::storage(sql_type) {
            Some(StorageFamily::Text) => true,
            Some(StorageFamily::Integer) => {
                let float = sql_type.eq_ignore_ascii_case("float");
                prefixes.is_empty()
                    && codes.iter().all(|c| {
                        Self::integer_code(c)
                            && (!float
                                || c.parse().is_ok_and(|n: i64| n.unsigned_abs() < FLOAT_EXACT))
                    })
            }
            _ => false,
        }
    }

    /// Whether `entry` is a well-formed code or prefix: non-blank, at most
    /// [`CODE_ENTRY_MAX`] characters, printable ASCII only (crates/DESIGN.md, "Row
    /// filters by code"). Twin: `check_code_filter` in `extract.R`.
    #[must_use]
    pub fn entry_ok(entry: &str) -> bool {
        !entry.trim().is_empty()
            && entry.len() <= CODE_ENTRY_MAX
            && entry.bytes().all(|b| (0x20..=0x7e).contains(&b))
    }

    /// Whether `code` is an exact code of an integer column: an optional `-` and 1 to
    /// 18 digits, the range `check_codes` in `extract.R` binds as `bigint`.
    #[must_use]
    pub fn integer_code(code: &str) -> bool {
        let digits = code.strip_prefix('-').unwrap_or(code);
        (1..=18).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit())
    }

    /// Whether the filter keeps a row holding `value`, compared as the runner's SQL
    /// compares it: as numbers in an `integer` column (`01` and a float's `1.0` keep 1, and
    /// a fraction or a value that is not a number is kept by nothing), else as text,
    /// exactly or by prefix.
    #[must_use]
    pub fn admits(&self, value: &str, integer: bool) -> bool {
        if integer {
            let Some(n) = whole_number(value) else {
                return false;
            };
            return self.codes.iter().any(|c| c.parse::<i64>() == Ok(n));
        }
        self.codes.iter().any(|c| c == value)
            || self.prefixes.iter().any(|p| value.starts_with(p.as_str()))
    }
}

/// The whole number `value` writes, plainly or as a float does (`7.0`); `None` for a
/// fraction, or a float so large that it rounds.
#[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
fn whole_number(value: &str) -> Option<i64> {
    let value = value.trim();
    value.parse().ok().or_else(|| {
        let x: f64 = value.parse().ok()?;
        (x.fract() == 0.0 && x.abs() < FLOAT_EXACT as f64).then_some(x as i64)
    })
}

/// How a delivery writes a variable's codes, where curation states it (crates/DESIGN.md,
/// "Row filters by code"). Absent means unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum CodeSpelling {
    /// Without the dots a classification writes (`I219` for `I21.9`).
    Undotted,
}

impl CodeSpelling {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Undotted => "undotted",
        }
    }

    /// The spelling the artifact's `code_spelling` column holds.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        (s == Self::Undotted.as_str()).then_some(Self::Undotted)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum Encoding {
    Date,
    Year,
    Yyyymm,
    Yyyymmdd,
}

impl Encoding {
    /// Every encoding, in declaration order.
    pub const ALL: &[Self] = &[Self::Date, Self::Year, Self::Yyyymm, Self::Yyyymmdd];

    /// The characters a value takes.
    #[must_use]
    pub const fn width(self) -> usize {
        match self {
            Self::Date => 10,
            Self::Year => 4,
            Self::Yyyymm => 6,
            Self::Yyyymmdd => 8,
        }
    }

    /// Whether a column of published type `dtype` and stated `length` can hold a date in
    /// this encoding. A native date states none, `date` is text only, and a text column
    /// must be at least as wide as the value. An unknown type rules nothing out.
    #[must_use]
    pub fn fits(self, dtype: Option<&str>, length: Option<i64>) -> bool {
        match dtype {
            None => true,
            Some("text") => {
                length.is_none_or(|l| usize::try_from(l).is_ok_and(|l| self.width() <= l))
            }
            Some("integer" | "decimal") => self != Self::Date,
            Some(_) => false,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Date => "date",
            Self::Year => "year",
            Self::Yyyymm => "yyyymm",
            Self::Yyyymmdd => "yyyymmdd",
        }
    }

    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "date" => Self::Date,
            "year" => Self::Year,
            "yyyymm" => Self::Yyyymm,
            "yyyymmdd" => Self::Yyyymmdd,
            _ => return None,
        })
    }
}

/// Inclusive ISO days; an absent bound means no limit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = RowFilterRange))]
#[serde(deny_unknown_fields)]
pub struct Range {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
}

/// One column of the file, with every requested variable it delivers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ManifestColumn))]
#[serde(deny_unknown_fields)]
pub struct Column {
    /// The exact column name in the file.
    pub name: String,
    /// Only on a `dta` order, when `name` is not a valid Stata variable name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stata_name: Option<String>,
    pub storage: Storage,
    pub role: Role,
    pub refs: Vec<Ref>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<Slot>,
    /// An SCB löpnummer (a key SCB pseudonymised), by the steward's holdings: the runner
    /// writes it as int64 whatever its storage, and refuses a value that is no whole
    /// number. Absent: written in its storage type. Only `true` is written or read;
    /// `false` and `null` are refused, as the runner refuses them.
    #[serde(
        default,
        skip_serializing_if = "std::ops::Not::not",
        deserialize_with = "only_true"
    )]
    #[cfg_attr(feature = "openapi", schema(schema_with = lopnr_schema))]
    pub lopnr: bool,
    /// The separator of a packed column, which holds several codes of one variable in one
    /// value (PAR's `DIAGNOS`), by the steward's holdings: a code filter on it matches any
    /// of the codes. Absent: not packed. One printable ASCII character other than a letter
    /// or digit ([`packed_separator`]); `null` is refused, as the runner refuses it.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "packed"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub packed: Option<String>,
    /// Only on a `manual` column the steward's holdings decline to offer (`unmap`): the
    /// steward's reason, which the runner prints. Absent: no such decision. Never `null`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub declined: Option<String>,
}

/// An optional string present only when set: non-empty, never `null` (`check_string` in
/// `extract.R`).
fn present<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    let s = String::deserialize(d)?;
    if s.is_empty() {
        return Err(serde::de::Error::custom(
            "an optional string is absent or non-empty",
        ));
    }
    Ok(Some(s))
}

/// A file's columns, each checked against its role ([`Column::role_error`]).
fn columns<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<Column>, D::Error> {
    let columns = Vec::<Column>::deserialize(d)?;
    for column in &columns {
        if let Some(error) = column.role_error() {
            return Err(serde::de::Error::custom(format!(
                "column {}: {error}",
                column.name
            )));
        }
    }
    Ok(columns)
}

impl Column {
    /// Why the column's fields disagree with its role, if they do: a `manual` column has
    /// references, each with a null `variable`; every other column's name a variable; only a
    /// `manual` column carries `declined` (`check_column` in `extract.R` checks the last).
    #[must_use]
    pub fn role_error(&self) -> Option<&'static str> {
        let manual = self.role == Role::Manual;
        if manual && self.refs.is_empty() {
            return Some("a manual column has no references");
        }
        if self.refs.iter().any(|r| r.variable.is_none() != manual) {
            return Some("a reference's variable is null exactly on a manual column");
        }
        if self.declined.is_some() && !manual {
            return Some("declined is set on a column that is not manual");
        }
        None
    }
}

/// A flag that is present only when set: `true`, never `false` or `null`.
fn only_true<'de, D: serde::Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    if bool::deserialize(d)? {
        Ok(true)
    } else {
        Err(serde::de::Error::custom(
            "a flag is true or absent, never false",
        ))
    }
}

/// A packed column's separator: present only when valid ([`packed_separator`]), never
/// `null`. For `deserialize_with` on an optional field with `default`; reg-mock's spec
/// reads its `packed` with it too.
///
/// # Errors
/// A value that is not a string, or not a valid separator.
pub fn packed<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    let s = String::deserialize(d)?;
    if packed_separator(&s) {
        Ok(Some(s))
    } else {
        Err(serde::de::Error::custom(
            "a packed separator is one printable ASCII character other than a letter or digit",
        ))
    }
}

/// Whether `s` can separate a packed column's codes: one printable ASCII character that
/// is not a letter or digit. Twin: `check_column` in `extract.R`.
#[must_use]
pub fn packed_separator(s: &str) -> bool {
    matches!(s.as_bytes(), [b] if (0x20..=0x7e).contains(b) && !b.is_ascii_alphanumeric())
}

#[cfg(feature = "openapi")]
fn lopnr_schema() -> utoipa::openapi::Object {
    flag_schema(
        "An SCB löpnummer (a key SCB pseudonymised), by the steward's holdings: the runner \
         writes it as int64 whatever its storage, and refuses a value that is no whole \
         number. Absent: written in its storage type. Only true, never false or null.",
    )
}

#[cfg(feature = "openapi")]
fn keep_undated_schema() -> utoipa::openapi::Object {
    flag_schema(
        "Also keep a row whose period value (a spell's start) is missing or unreadable: \
         written when the request covers the whole stated delivery. Only true, never false \
         or null.",
    )
}

/// The schema of a flag read by [`only_true`].
#[cfg(feature = "openapi")]
fn flag_schema(description: &str) -> utoipa::openapi::Object {
    utoipa::openapi::ObjectBuilder::new()
        .schema_type(utoipa::openapi::Type::Boolean)
        .enum_values(Some([true]))
        .description(Some(description))
        .build()
}

/// The expected SQL storage, checked before extraction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct Storage {
    #[serde(rename = "type")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub dtype: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub length: Option<i64>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub precision: Option<i64>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub scale: Option<i64>,
}

/// The coarse class a SQL storage type and a catalog type are compared by: the holdings
/// build's storage findings and the order's binding type override (G14) both read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageFamily {
    Integer,
    Real,
    Text,
    Date,
}

impl StorageFamily {
    /// The family of a SQL Server storage type (`data_type`, any case), if orderable.
    #[must_use]
    pub fn of(sql_type: &str) -> Option<Self> {
        match sql_type.to_ascii_lowercase().as_str() {
            "tinyint" | "smallint" | "int" | "bigint" | "bit" => Some(Self::Integer),
            "decimal" | "numeric" | "real" | "float" | "money" | "smallmoney" => Some(Self::Real),
            "char" | "nchar" | "varchar" | "nvarchar" | "text" | "ntext" => Some(Self::Text),
            "date" | "datetime" | "datetime2" | "smalldatetime" | "datetimeoffset" | "time" => {
                Some(Self::Date)
            }
            _ => None,
        }
    }
}

/// `ordered`: requested; `row_key`: a key the file needs; `carried`: the parent table's key
/// copied into this one; `manual`: a column the project names by hand, which the catalog
/// does not describe (crates/DESIGN.md, "Manual columns").
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ColumnRole))]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Ordered,
    RowKey,
    Carried,
    Manual,
}

/// A requested variable this column delivers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ColumnRef))]
#[serde(deny_unknown_fields)]
pub struct Ref {
    pub source: String,
    /// The variable's position in the source; null for a row key nobody requested.
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub binding: Option<usize>,
    pub table: String,
    /// The catalog variable; null exactly on a `manual` column, which places none.
    /// Required, though it may be null.
    #[serde(deserialize_with = "Option::deserialize")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub variable: Option<String>,
    /// The release of the entry it serves: the one a shared day of a concurrent table
    /// is ordered in (none elsewhere, and for a row key nobody requested). The runner
    /// does not read it; the order reads it to cut each release's entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release: Option<String>,
    /// The days of this reference the file holds.
    pub period: Period,
    /// The catalog's column name, or a manual column's name as the project states it;
    /// the file uses `name`.
    pub spelling: String,
}

/// How the column is laid out in the holder's files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct Slot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub family: Option<String>,
    pub kind: String,
    pub index: String,
}

/// A requested variable that covers less than the requested period.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ManifestClip))]
#[serde(deny_unknown_fields)]
pub struct Clip {
    pub source: String,
    pub binding: usize,
    pub variable: String,
    pub requested: Vec<Period>,
    pub ordered: Vec<Period>,
}

/// Why a stored file stem cannot name an output file.
///
/// # Errors
///
/// The reason, when `name` is outside the runner's slug spelling, longer than 128
/// UTF-16 units, the stem of a Windows device name or of the runner's own logs (case
/// ignored).
pub fn safe_file_name(name: &str) -> Result<(), &'static str> {
    const DEVICES: [&str; 4] = ["con", "prn", "aux", "nul"];
    let mut chars = name.chars();
    let slug = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | ',' | '-'));
    if !slug {
        return Err("not slug spelling");
    }
    if name.encode_utf16().count() > 128 {
        return Err("longer than 128 UTF-16 units");
    }
    let stem = name
        .split('.')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let numbered = ["com", "lpt"].iter().any(|p| {
        stem.strip_prefix(p)
            .is_some_and(|n| n.len() == 1 && matches!(n.as_bytes()[0], b'1'..=b'9'))
    });
    if DEVICES.contains(&stem.as_str()) || numbered {
        return Err("a Windows device name");
    }
    if matches!(stem.as_str(), "run_log" | "error_log") {
        return Err("the runner's log name");
    }
    Ok(())
}

/// Why a relative subfolder path inside a data folder cannot be used.
///
/// # Errors
///
/// The reason, when `path` is empty, starts or ends with `/`, contains `\` or an empty
/// segment, or any `/`-separated segment fails [`safe_file_name`] (which also rejects
/// `.`, `..`, Windows device names, and non-slug spellings).
pub fn safe_relative_path(path: &str) -> Result<(), &'static str> {
    if path.is_empty() {
        return Err("empty path");
    }
    if path.starts_with('/') || path.ends_with('/') {
        return Err("leading or trailing '/'");
    }
    if path.contains('\\') {
        return Err("contains '\\'");
    }
    for segment in path.split('/') {
        safe_file_name(segment)?;
    }
    Ok(())
}

/// The Stata variable name a `.dta` file holds `name` under, when `name` is not one
/// (the v3 rule, kept byte-identical): its first 25 characters, each that is not a
/// letter, ASCII digit or `_` made `_` (and `_` put first when it would start with a
/// digit or `str` and a digit), then `_` and the first 6 hex digits of the SHA-256 of
/// its UTF-8 bytes. A function of the name alone, so a column takes one alias in every
/// table, order and catalog generation. `None` for a valid Stata name.
#[must_use]
pub fn stata_name(name: &str) -> Option<String> {
    if is_stata_name(name) {
        return None;
    }
    let mut alias: String = name
        .chars()
        .map(|c| {
            if is_letter(c) || c.is_ascii_digit() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let str_digit = alias
        .strip_prefix("str")
        .is_some_and(|rest| rest.starts_with(|c: char| c.is_ascii_digit()));
    if str_digit || alias.starts_with(|c: char| c.is_ascii_digit()) {
        alias.insert(0, '_');
    }
    let mut alias: String = alias.chars().take(25).collect();
    alias.push('_');
    alias.push_str(&crate::hex(&Sha256::digest(name.as_bytes())[..3]));
    debug_assert!(is_stata_name(&alias), "{alias} is a Stata name");
    Some(alias)
}

/// Whether `name` is a variable name a `.dta` file (format 118) can hold: Stata's rule
/// (stricter than `ReadStat`), which `stata_name_ok` in `reg_mona_runner` repeats. 1 to
/// 32 characters; a letter (general category L*) or `_` first, then letters, ASCII
/// digits and `_`; not a reserved word, nor `str` followed by a digit.
fn is_stata_name(name: &str) -> bool {
    const RESERVED: [&str; 20] = [
        "_all", "_b", "byte", "_coef", "_cons", "double", "float", "if", "in", "int", "long", "_n",
        "_N", "_pi", "_pred", "_rc", "_skip", "strL", "using", "with",
    ];
    let mut chars = name.chars();
    chars.next().is_some_and(|c| is_letter(c) || c == '_')
        && chars.all(|c| is_letter(c) || c.is_ascii_digit() || c == '_')
        && name.chars().count() <= 32
        && !RESERVED.contains(&name)
        && !name
            .strip_prefix("str")
            .is_some_and(|rest| rest.starts_with(|c: char| c.is_ascii_digit()))
}

#[cfg(test)]
mod tests {
    use super::{CodeFilter, safe_file_name};

    // Fails if a float column takes a code it would round to another (2^53 and beyond),
    // if `decimal` or `numeric` storage becomes selectable, or if the mock's comparison
    // keeps a fraction or drops the `1.0` a float holds for 1. The runner's twin is
    // `test-code-filter.R`.
    #[test]
    fn a_float_column_is_selected_only_where_the_comparison_is_exact() {
        let selects = |sql, code: &str| CodeFilter::selects(sql, &[code.to_owned()], &[]);
        assert!(selects("float", "9007199254740991"));
        assert!(!selects("float", "9007199254740992"));
        assert!(!selects("float", "-9007199254740992"));
        assert!(selects("bigint", "9007199254740992"));
        assert!(!selects("decimal", "1"));
        assert!(!selects("numeric", "1"));
        let one = CodeFilter::new("c", ["1"], []);
        assert!(one.admits("1.0", true));
        assert!(!one.admits("1.5", true));
    }

    // Fails if a stem the runner refuses (a device name in any case, its own log
    // name, a name past SQL Server's 128 units) passes, or a plain stem is refused.
    #[test]
    fn safe_file_name_refuses_what_the_runner_refuses() {
        assert!(safe_file_name("swecov_sos_sv").is_ok());
        assert!(safe_file_name(&"a".repeat(128)).is_ok());
        assert!(safe_file_name(&"a".repeat(129)).is_err());
        assert!(safe_file_name("con").is_err());
        assert!(safe_file_name("CON").is_err());
        assert!(safe_file_name("Lpt9.x").is_err());
        assert!(safe_file_name("com10").is_ok());
        assert!(safe_file_name("run_log").is_err());
        assert!(safe_file_name("Error_Log").is_err());
        assert!(safe_file_name("../x").is_err());
        assert!(safe_file_name("").is_err());
    }

    // Fails if the alias drifts from the frozen v3 manifest's bytes (the v3
    // `stata-names` order golden, `git show f5993d7d8^:conformance/cases/order/`),
    // which researchers' do-files already name.
    #[test]
    fn stata_name_keeps_the_v3_aliases() {
        assert_eq!(
            super::stata_name("LopNrForSammanstalldaForetagsgrupper").as_deref(),
            Some("LopNrForSammanstalldaFore_bdf70d")
        );
        assert_eq!(
            super::stata_name("\u{24b6}Value").as_deref(),
            Some("_Value_e5ce0c")
        );
    }
}
