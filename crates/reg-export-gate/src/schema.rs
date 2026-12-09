//! Schema and policy loading (`reg_export_gate/DESIGN.md`, "Schema format" and
//! "Policy format"). The setup rules apply in the R gate's order: unreadable,
//! not the format, `format_version`, the reserved name, then the closed shape.

use std::collections::HashSet;
use std::path::Path;

use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::{Finding, RECEIPT, Refusal};

const SCHEMA_FORMAT: &str = "reg-export-gate/schema";
const POLICY_FORMAT: &str = "reg-export-gate/policy";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ColumnType {
    Integer,
    Double,
    String,
    Boolean,
    Date,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Dimension,
    /// Gate-written from its truth (`units`) and cell key.
    Count,
    /// Gate-written from its truth (`units`) and cell key.
    PersonCount,
    Statistic,
    /// A true figure or a cell key: checked, never exported.
    CheckOnly,
    /// The pipeline's review flag: checked, never exported, shown in the review.
    ReviewFlag,
}

impl Role {
    /// A count of either kind: written by the gate, absent from staging.
    #[must_use]
    pub fn is_count(self) -> bool {
        matches!(self, Role::Count | Role::PersonCount)
    }

    /// Whether the column is published (in the export).
    #[must_use]
    pub fn is_published(self) -> bool {
        !matches!(self, Role::CheckOnly | Role::ReviewFlag)
    }

    /// Whether the pipeline writes the column (in staging).
    #[must_use]
    pub fn is_staged(self) -> bool {
        !self.is_count()
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Column {
    pub name: String,
    #[serde(rename = "type")]
    pub ty: ColumnType,
    pub role: Role,
    /// The count or check-only column a statistic rests on.
    #[serde(default)]
    pub support: Option<String>,
    /// The check-only column holding a count's truth.
    #[serde(default)]
    pub units: Option<String>,
    /// The check-only column holding a count's cell key.
    #[serde(default)]
    pub cell_key: Option<String>,
    /// Raises the policy's `min_cell_count` for this statistic.
    #[serde(default)]
    pub min_support: Option<i32>,
    /// A statistic's check-only column: the true units its value singles out
    /// within its support's truth (a regression term's group).
    #[serde(default)]
    pub group: Option<String>,
    /// A string dimension's closed set of values.
    #[serde(default)]
    pub values: Option<Vec<String>>,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct File {
    pub name: String,
    pub columns: Vec<Column>,
    #[serde(default)]
    pub description: Option<String>,
}

impl File {
    /// The column named `name`.
    #[must_use]
    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|c| c.name == name)
    }

    /// The file with only the columns `keep` admits, in order.
    #[must_use]
    pub fn only(&self, keep: impl Fn(&Column) -> bool) -> File {
        let mut file = self.clone();
        file.columns.retain(keep);
        file
    }

    /// The file as staging holds it: the gate-written counts left out.
    #[must_use]
    pub fn staged(&self) -> File {
        self.only(|c| c.role.is_staged())
    }

    /// The file as exported: the check-only and review-flag columns left out.
    #[must_use]
    pub fn published(&self) -> File {
        self.only(|c| c.role.is_published())
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schema {
    pub format: String,
    pub format_version: u64,
    pub name: String,
    pub version: i32,
    #[serde(default)]
    pub description: Option<String>,
    pub files: Vec<File>,
    /// SHA-256 of the file as read, for the receipt.
    #[serde(skip)]
    pub sha256: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaRef {
    pub name: String,
    pub version: i32,
}

/// One p-table row: a true count, its noise, and the cell-key interval
/// `[lower, upper)` that selects it.
#[derive(Clone, Debug, Deserialize)]
pub struct PtableRow(pub i32, pub i32, pub Bound, pub Bound);

/// An interval bound: the double nearest its JSON text, as C's `strtod` (and
/// so the R gate, through jsonlite) reads it.
#[derive(Clone, Copy, Debug)]
pub struct Bound(pub f64);

impl<'de> Deserialize<'de> for Bound {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = Box::<serde_json::value::RawValue>::deserialize(d)?;
        let text = raw.get();
        // A JSON number only: Rust's parser would also take `inf` or `nan`.
        let number = text.starts_with(|c: char| c == '-' || c.is_ascii_digit());
        number
            .then(|| text.parse::<f64>().ok())
            .flatten()
            .map(Bound)
            .ok_or_else(|| serde::de::Error::custom("not a number"))
    }
}

/// The cell key method's parameters and p-table.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CellKey {
    /// A key is an integer below 2^`key_bits`, read as that integer over 2^`key_bits`.
    pub key_bits: i32,
    /// The largest noise.
    pub d: i32,
    /// The noise variance's bound; recorded, not used by the gate.
    pub v: f64,
    /// No count publishes 1..=`js`.
    pub js: i32,
    pub ptable: Vec<PtableRow>,
}

impl CellKey {
    /// The last true count with rows.
    fn last(&self) -> i64 {
        self.ptable
            .iter()
            .map(|r| i64::from(r.0))
            .max()
            .unwrap_or(0)
    }

    /// The noise for a true count `truth` (at least 0) and an in-range `key`:
    /// the row of `truth` (or the last row, for a larger truth) whose interval
    /// holds the key as a fraction. Exact: a key below 2^53 over a power of two
    /// is the double it names, and each bound is the double its JSON text
    /// parses to, as in the R gate.
    pub(crate) fn noise(&self, truth: i64, key: i64) -> i64 {
        let row = truth.min(self.last());
        #[expect(clippy::cast_precision_loss, reason = "a key is below 2^53")]
        let at = key as f64 / f64::from(self.key_bits).exp2();
        self.ptable
            .iter()
            .find(|r| i64::from(r.0) == row && r.2.0 <= at && at < r.3.0)
            .map_or(0, |r| i64::from(r.1))
    }

    /// Every true count from 0 to the last has rows whose intervals tile
    /// [0, 1); no noise exceeds `d`; a true 0 publishes 0 and no true count
    /// publishes a negative count or one in 1..=`js`. A truth past the last row
    /// draws that row's noise, so every truth past it that is published (at or
    /// above `floor`) must land above `js` with the row's smallest noise.
    fn valid(&self, floor: i32) -> bool {
        let last = self.last();
        let (d, js) = (i64::from(self.d), i64::from(self.js));
        let tiled = (0..=last).all(|truth| {
            let mut rows: Vec<&PtableRow> = self
                .ptable
                .iter()
                .filter(|r| i64::from(r.0) == truth)
                .collect();
            rows.sort_by(|a, b| a.2.0.total_cmp(&b.2.0));
            #[expect(clippy::float_cmp, reason = "a tiling is exact")]
            let tiles = rows.first().is_some_and(|r| r.2.0 == 0.0)
                && rows.last().is_some_and(|r| r.3.0 == 1.0)
                && rows.windows(2).all(|w| w[0].3.0 == w[1].2.0)
                && rows.iter().all(|r| r.2.0 < r.3.0);
            tiles
                && rows.iter().all(|r| {
                    let published = truth + i64::from(r.1);
                    i64::from(r.1).abs() <= d
                        && published >= 0
                        && !(1..=js).contains(&published)
                        && (truth > 0 || published == 0)
                })
        });
        let smallest = self
            .ptable
            .iter()
            .filter(|r| i64::from(r.0) == last)
            .map(|r| i64::from(r.1))
            .min();
        (1..=53).contains(&self.key_bits)
            && d >= 0
            && js >= 0
            && self.ptable.iter().all(|r| r.0 >= 0)
            && !self.ptable.is_empty()
            && tiled
            && smallest.is_some_and(|noise| (last + 1).max(i64::from(floor)) + noise > js)
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub format: String,
    pub format_version: u64,
    pub name: String,
    pub version: i32,
    #[serde(default)]
    pub description: Option<String>,
    pub schema: SchemaRef,
    /// The floor on every truth a published figure rests on.
    pub min_cell_count: i32,
    /// The significant digits every non-null `double` statistic is rounded to;
    /// absent, none.
    #[serde(default)]
    pub statistic_significant_digits: Option<i32>,
    pub cell_key: CellKey,
    /// The closed list of review-flag codes; absent, a schema has no flag column.
    #[serde(default)]
    pub review_flags: Option<Vec<String>>,
    /// SHA-256 of the file as read, for the receipt.
    #[serde(skip)]
    pub sha256: String,
}

/// `^[a-z0-9][a-z0-9_-]*$`
pub(crate) fn is_slug(s: &str) -> bool {
    let mut bytes = s.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

/// A slug ending in `.parquet`, so `receipt.json` can never be a data file.
pub(crate) fn is_file_name(s: &str) -> bool {
    s.strip_suffix(".parquet").is_some_and(is_slug)
}

/// `^[a-z][a-z0-9_]*$`
fn is_column_name(s: &str) -> bool {
    let mut bytes = s.bytes();
    bytes.next().is_some_and(|b| b.is_ascii_lowercase())
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// Non-empty and without a repeat.
fn distinct(items: &[String]) -> bool {
    !items.is_empty() && items.iter().collect::<HashSet<_>>().len() == items.len()
}

/// The file's basename, the only part of a toolkit path a finding names.
fn where_of(path: Option<&Path>) -> Option<String> {
    path.and_then(Path::file_name)
        .map(|name| name.to_string_lossy().into_owned())
}

fn setup(rule: &'static str, file: Option<&str>) -> Refusal {
    Refusal::setup(match file {
        Some(file) => Finding::file(rule, file),
        None => Finding::rule(rule),
    })
}

/// The file's bytes and parsed JSON, or `None` for a missing path, a folder,
/// unreadable bytes or invalid JSON.
fn read_json(path: Option<&Path>) -> Option<(Vec<u8>, Value)> {
    let path = path?;
    if path.is_dir() {
        return None;
    }
    let bytes = std::fs::read(path).ok()?;
    let doc = serde_json::from_slice(&bytes).ok()?;
    Some((bytes, doc))
}

/// The staged checks shared by schema and policy: the format string, then
/// `format_version` exactly the integer 1.
fn check_format(
    doc: &Value,
    format: &str,
    invalid: &'static str,
    version: &'static str,
    file: Option<&str>,
) -> Result<(), Refusal> {
    if doc.get("format").and_then(Value::as_str) != Some(format) {
        return Err(setup(invalid, file));
    }
    // `1.0` is a float in serde_json and not 1 here, as in jsonlite.
    if doc.get("format_version").and_then(Value::as_u64) != Some(1) {
        return Err(setup(version, file));
    }
    Ok(())
}

/// Deserialized from the bytes, not the parsed value, so a duplicate key is
/// refused rather than resolved to one of its values.
fn typed<T: DeserializeOwned>(bytes: &[u8]) -> Option<T> {
    serde_json::from_slice(bytes).ok()
}

/// Whether a column's role, type and fields fit together; `col_of` gives a
/// column of the same file by name.
fn valid_column<'a>(col: &Column, col_of: &impl Fn(&str) -> Option<&'a Column>) -> bool {
    let names = |name: &Option<String>, ok: fn(Role) -> bool| {
        name.as_deref().and_then(col_of).is_some_and(|c| ok(c.role))
    };
    let check_only: fn(Role) -> bool = |r| r == Role::CheckOnly;
    let supports: fn(Role) -> bool = |r| r.is_count() || r == Role::CheckOnly;
    let count_fields = col.units.is_some() || col.cell_key.is_some();
    let statistic_fields =
        col.support.is_some() || col.min_support.is_some() || col.group.is_some();
    let plain = !count_fields && !statistic_fields && col.values.is_none();
    match col.role {
        Role::Dimension => {
            !count_fields
                && !statistic_fields
                && col
                    .values
                    .as_ref()
                    .is_none_or(|values| col.ty == ColumnType::String && distinct(values))
        }
        // A check-only column is a true count or a cell key.
        Role::CheckOnly => col.ty == ColumnType::Integer && plain,
        Role::ReviewFlag => col.ty == ColumnType::String && plain,
        Role::Count | Role::PersonCount => {
            col.ty == ColumnType::Integer
                && (col.units.is_none() || names(&col.units, check_only))
                && (col.cell_key.is_none() || names(&col.cell_key, check_only))
                && (col.units.is_none() || col.units != col.cell_key)
                && !statistic_fields
                && col.values.is_none()
        }
        Role::Statistic => {
            names(&col.support, supports)
                && col.min_support.is_none_or(|n| n >= 1)
                && !count_fields
                && col.values.is_none()
                && (col.group.is_none() || names(&col.group, check_only))
        }
    }
}

fn valid_columns(columns: &[Column]) -> bool {
    let mut names = HashSet::new();
    let unique = columns
        .iter()
        .all(|col| names.insert(col.name.as_str()) && is_column_name(&col.name));
    let col_of = |name: &str| columns.iter().find(|c| c.name == name);
    let truths: HashSet<&str> = columns
        .iter()
        .flat_map(|c| [&c.support, &c.units, &c.group])
        .filter_map(|r| r.as_deref())
        .collect();
    let keys: HashSet<&str> = columns
        .iter()
        .filter_map(|c| c.cell_key.as_deref())
        .collect();
    // A check-only column is a truth or a key, never both, and some rule
    // reads it: otherwise it would be kept in staging for nothing.
    let check_only_used = |name: &str| truths.contains(name) != keys.contains(name);
    unique
        // At least one column is exported.
        && columns.iter().any(|col| col.role.is_published())
        && columns.iter().filter(|c| c.role == Role::ReviewFlag).count() <= 1
        && columns.iter().all(|col| {
            valid_column(col, &col_of)
                && (col.role != Role::CheckOnly || check_only_used(&col.name))
        })
}

pub(crate) fn load_schema(path: Option<&Path>) -> Result<Schema, Refusal> {
    let file = where_of(path);
    let file = file.as_deref();
    let (bytes, doc) = read_json(path).ok_or_else(|| setup("schema_unreadable", file))?;
    check_format(
        &doc,
        SCHEMA_FORMAT,
        "schema_invalid",
        "schema_version",
        file,
    )?;
    let declares_receipt = doc
        .get("files")
        .and_then(Value::as_array)
        .is_some_and(|files| {
            files
                .iter()
                .any(|f| f.get("name").and_then(Value::as_str) == Some(RECEIPT))
        });
    if declares_receipt {
        return Err(setup("schema_reserved_name", file));
    }
    let invalid = || setup("schema_invalid", file);
    let mut schema: Schema = typed(&bytes).ok_or_else(invalid)?;
    schema.sha256 = reg_core::sha256_hex(&bytes);
    let mut file_names = HashSet::new();
    let ok = is_slug(&schema.name)
        && schema.version >= 1
        && !schema.files.is_empty()
        && schema.files.iter().all(|f| {
            file_names.insert(f.name.as_str()) && is_file_name(&f.name) && valid_columns(&f.columns)
        });
    if !ok {
        return Err(invalid());
    }
    Ok(schema)
}

pub(crate) fn load_policy(path: Option<&Path>, schema: &Schema) -> Result<Policy, Refusal> {
    let file = where_of(path);
    let file = file.as_deref();
    if !path.is_some_and(Path::exists) {
        return Err(setup("policy_missing", file));
    }
    let (bytes, doc) = read_json(path).ok_or_else(|| setup("policy_unreadable", file))?;
    check_format(
        &doc,
        POLICY_FORMAT,
        "policy_invalid",
        "policy_version",
        file,
    )?;
    let invalid = || setup("policy_invalid", file);
    let mut policy: Policy = typed(&bytes).ok_or_else(invalid)?;
    policy.sha256 = reg_core::sha256_hex(&bytes);
    let ok = is_slug(&policy.name)
        && policy.version >= 1
        && policy.schema.version >= 1
        && policy.min_cell_count >= 1
        // 17 digits name every double, so more would be no rule at all.
        && policy
            .statistic_significant_digits
            .is_none_or(|d| (1..=17).contains(&d))
        && policy.cell_key.valid(policy.min_cell_count)
        && policy
            .review_flags
            .as_ref()
            .is_none_or(|codes| distinct(codes) && codes.iter().all(|c| is_column_name(c)));
    if !ok {
        return Err(invalid());
    }
    let columns = || schema.files.iter().flat_map(|f| &f.columns);
    // A column minimum raises the floor, never restates or lowers it.
    let lowers = columns().any(|c| c.min_support.is_some_and(|n| n <= policy.min_cell_count));
    let unflagged = policy.review_flags.is_none() && columns().any(|c| c.role == Role::ReviewFlag);
    if policy.schema.name != schema.name
        || policy.schema.version != schema.version
        || lowers
        || unflagged
    {
        return Err(setup("policy_schema_mismatch", file));
    }
    // Every count names its truth and its cell key: the gate writes it from them.
    for f in &schema.files {
        let bare = f
            .columns
            .iter()
            .find(|c| c.role.is_count() && (c.units.is_none() || c.cell_key.is_none()));
        if let Some(col) = bare {
            return Err(Refusal::setup(Finding::column(
                "units_required",
                &f.name,
                &col.name,
            )));
        }
    }
    Ok(policy)
}
