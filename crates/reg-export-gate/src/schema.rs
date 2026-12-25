//! Schema and policy loading (`reg_export_gate/DESIGN.md`, "Schema format" and
//! "Policy format"). The setup rules apply in the R gate's order: unreadable,
//! not the format, `format_version`, the reserved name, then the closed shape.

use std::collections::HashSet;
use std::path::Path;

use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::{Caps, Finding, RECEIPT, Refusal};

const SCHEMA_FORMAT: &str = "reg-export-gate/schema";
const POLICY_FORMAT: &str = "reg-export-gate/policy";
/// The one key size: `cell_key.R`'s, keys modulo 2^26.
const KEY_BITS: i32 = 26;
/// The support file's dimension naming each cell.
pub(crate) const CELL: &str = "cell";
/// The gate's own review flags, in the order a row lists them after the
/// pipeline's: the dominance rule's, and a count that divides back to its
/// persons.
pub(crate) const DOMINANCE: &str = "dominance";
pub(crate) const BALANCED_PANEL: &str = "balanced_panel";
/// The gate's flag on a row with a count whose cell key is 0 beside a truth.
pub(crate) const CELL_KEY_ZERO: &str = "cell_key_zero";
/// The gate's flag on a figure that is not zero beside no non-zero contributor.
pub(crate) const ZERO_CONTRIBUTORS: &str = "zero_contributors";
pub(crate) const SMALL_SHARE: &str = "small_share";
pub(crate) const ID_LIKE_LABELS: &str = "id_like_labels";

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
    /// A statistic's second truth where non-null: the units of a row that
    /// counts another unit beside its persons (null on a persons-only row).
    #[serde(default)]
    pub unit_support: Option<String>,
    /// The check-only column holding a count's truth.
    #[serde(default)]
    pub units: Option<String>,
    /// The check-only column holding a count's cell key.
    #[serde(default)]
    pub cell_key: Option<String>,
    /// A count's persons: the count is floored on them too, and flagged
    /// `balanced_panel` when its truth divides back to them.
    #[serde(default)]
    pub persons: Option<String>,
    /// Raises the policy's `min_cell_count` for this statistic.
    #[serde(default)]
    pub min_support: Option<i32>,
    /// The `rank` statistic's check-only count of every estimated parameter,
    /// absorbed levels included: the residual degrees-of-freedom rule's.
    #[serde(default)]
    pub parameters: Option<String>,
    /// Whether a statistic rests on its row's support cells (the file's `cells`).
    #[serde(default)]
    pub cells: Option<bool>,
    /// A statistic's two check-only `double` shares: the largest unit's share
    /// of its total, and the two largest units' combined share.
    #[serde(default)]
    pub dominance: Option<Vec<String>>,
    /// The check-only count of a mean's, standard deviation's or intercept-only
    /// estimate's contributors with a non-zero value; on 1 to the policy's
    /// `min_contributors` less one the gate suppresses the figure. A statistic
    /// with `dominance` names it.
    #[serde(default)]
    pub nonzero: Option<String>,
    /// A string dimension's closed set of values.
    #[serde(default)]
    pub values: Option<Vec<String>>,
    /// A dimension that is never null.
    #[serde(default)]
    pub required: Option<bool>,
    #[serde(default)]
    pub description: Option<String>,
}

/// A file's support cells: the support file, whose rows match this file's on
/// their shared dimensions, and the check-only truth no cell may exceed.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cells {
    pub file: String,
    pub within: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct File {
    pub name: String,
    #[serde(default)]
    pub cells: Option<Cells>,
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
    /// A key is an integer below 2^`key_bits` (26, the only size), read as that
    /// integer over 2^`key_bits`.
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
    /// holds the key as a fraction. Exact: a key below 2^26 over 2^26 is the
    /// double it names, and each bound is the double its JSON text
    /// parses to, as in the R gate.
    pub(crate) fn noise(&self, truth: i64, key: i64) -> i64 {
        let row = truth.min(self.last());
        #[expect(clippy::cast_precision_loss, reason = "a key is below 2^26")]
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
        self.key_bits == KEY_BITS
            && d >= 0
            && js >= 0
            && self.ptable.iter().all(|r| r.0 >= 0)
            && !self.ptable.is_empty()
            && tiled
            && smallest.is_some_and(|noise| (last + 1).max(i64::from(floor)) + noise > js)
    }
}

/// One (n, k) pair of the dominance rule; k is the double nearest its JSON
/// text, as a p-table bound is.
#[derive(Clone, Debug, Deserialize)]
pub struct DominanceRule(pub i32, pub Bound);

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
    /// The fewest non-zero contributors a figure that names `nonzero` may rest
    /// on, 0 aside; needed where the schema names `nonzero`.
    #[serde(default)]
    pub min_contributors: Option<i32>,
    /// The significant digits every non-null `double` statistic is rounded to;
    /// absent, none.
    #[serde(default)]
    pub statistic_significant_digits: Option<i32>,
    pub cell_key: CellKey,
    /// The (n, k) dominance rule: a magnitude is flagged `dominance` where its
    /// n largest units (n 1 or 2) hold at least the share k of its total.
    #[serde(default)]
    pub dominance: Option<Vec<DominanceRule>>,
    /// The closed list of review-flag codes; absent, a schema has no flag column.
    #[serde(default)]
    pub review_flags: Option<Vec<String>>,
    /// The public units: a row whose `unit` is one of them has its `n_units`
    /// published exact, floored on its persons only; absent, none.
    #[serde(default)]
    pub exact_units: Option<Vec<String>>,
    /// The most bytes a data file, staged or rewritten, may hold; absent,
    /// [`Caps::DEFAULT`]'s.
    #[serde(default)]
    pub max_file_bytes: Option<u32>,
    /// The most rows a data file may hold; absent, [`Caps::DEFAULT`]'s.
    #[serde(default)]
    pub max_rows: Option<u32>,
    /// Minimum published `rank` required to publish `r_squared` (required,
    /// positive integer; stock policy sets 3).
    pub r_squared_min_rank: i32,
    /// SHA-256 of the file as read, for the receipt.
    #[serde(skip)]
    pub sha256: String,
}

impl Policy {
    /// The data files' size caps: the policy's, else the default's.
    pub(crate) fn caps(&self) -> Caps {
        Caps {
            bytes: self.max_file_bytes.map_or(Caps::DEFAULT.bytes, u64::from),
            rows: self.max_rows.map_or(Caps::DEFAULT.rows, u64::from),
        }
    }

    /// Whether `code` is one of the policy's review flags.
    pub(crate) fn flags(&self, code: &str) -> bool {
        self.review_flags
            .as_ref()
            .is_some_and(|codes| codes.iter().any(|c| c == code))
    }

    /// Whether `unit` is one the policy declares public.
    pub(crate) fn exact_unit(&self, unit: &str) -> bool {
        self.exact_units
            .as_ref()
            .is_some_and(|units| units.iter().any(|u| u == unit))
    }

    /// The dominance rule: one pair per n (1 or 2, all two shares can
    /// evaluate), each k in (0, 1], and `dominance` among the review flags.
    fn valid_dominance(&self, rules: &[DominanceRule]) -> bool {
        let ns: HashSet<i32> = rules.iter().map(|r| r.0).collect();
        !rules.is_empty()
            && ns.len() == rules.len()
            && rules
                .iter()
                .all(|r| (1..=2).contains(&r.0) && r.1.0 > 0.0 && r.1.0 <= 1.0)
            && self.flags(DOMINANCE)
    }

    /// Each size cap the policy sets is at least 1 and at most the ceiling's.
    fn within_ceiling(&self) -> bool {
        let within = |field: Option<u32>, ceiling: u64| {
            field.is_none_or(|n| (1..=ceiling).contains(&u64::from(n)))
        };
        within(self.max_file_bytes, Caps::CEILING.bytes)
            && within(self.max_rows, Caps::CEILING.rows)
    }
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
    let optional = |name: &Option<String>, ok: fn(Role) -> bool| name.is_none() || names(name, ok);
    let check_only: fn(Role) -> bool = |r| r == Role::CheckOnly;
    let supports: fn(Role) -> bool = |r| r.is_count() || r == Role::CheckOnly;
    let count_fields = col.units.is_some() || col.cell_key.is_some() || col.persons.is_some();
    let statistic_fields = col.support.is_some()
        || col.unit_support.is_some()
        || col.min_support.is_some()
        || col.parameters.is_some()
        || col.cells.is_some()
        || col.dominance.is_some()
        || col.nonzero.is_some();
    let plain =
        !count_fields && !statistic_fields && col.values.is_none() && col.required.is_none();
    match col.role {
        Role::Dimension => {
            !count_fields
                && !statistic_fields
                && col
                    .values
                    .as_ref()
                    .is_none_or(|values| col.ty == ColumnType::String && distinct(values))
        }
        // A check-only column is a truth, a cell key or a dominance share;
        // `valid_columns` checks which, and its type.
        Role::CheckOnly | Role::ReviewFlag => {
            plain && (col.role == Role::CheckOnly || col.ty == ColumnType::String)
        }
        Role::Count | Role::PersonCount => {
            col.ty == ColumnType::Integer
                && optional(&col.units, check_only)
                && optional(&col.cell_key, check_only)
                && optional(&col.persons, check_only)
                && (col.units.is_none() || col.units != col.cell_key)
                && !statistic_fields
                && col.values.is_none()
                && col.required.is_none()
        }
        Role::Statistic => {
            names(&col.support, supports)
                && optional(&col.unit_support, check_only)
                && optional(&col.parameters, check_only)
                && optional(&col.nonzero, check_only)
                // A magnitude's contributors are counted beside its shares.
                && (col.dominance.is_none() || col.nonzero.is_some())
                && col.min_support.is_none_or(|n| n >= 1)
                && col.dominance.as_ref().is_none_or(|shares| {
                    shares.len() == 2
                        && distinct(shares)
                        && shares
                            .iter()
                            .all(|s| col_of(s).is_some_and(|c| check_only(c.role)))
                })
                && !count_fields
                && col.values.is_none()
                && col.required.is_none()
        }
    }
}

/// How many fields of `file` name the column `name`: a support (resolved
/// through the count it names to that count's truth), a truth, a key, a
/// parameter count, a non-zero count, a dominance share, or the cells' `within`.
fn columns_naming(file: &File, name: &str) -> usize {
    let support = |s: &str| {
        file.column(s)
            .and_then(|c| c.units.as_deref())
            .unwrap_or(s)
            .to_owned()
    };
    let fields = file.columns.iter().flat_map(|c| {
        [
            &c.unit_support,
            &c.units,
            &c.persons,
            &c.cell_key,
            &c.parameters,
            &c.nonzero,
        ]
        .into_iter()
        .flatten()
        .cloned()
        .chain(c.support.as_deref().map(support))
        .chain(c.dominance.iter().flatten().cloned())
    });
    fields
        .chain(file.cells.as_ref().map(|c| c.within.clone()))
        .filter(|f| f == name)
        .count()
}

/// One column, one role (`reg_export_gate/DESIGN.md`, "Bindings"): each truth
/// a disclosure rule reads as one thing only, `rank`'s parameters,
/// `wald_chi2`'s fit parameters, the `n_obs` count's rows and the cluster
/// count's clusters, is a column no other field names. Shared with a support or
/// another count, a rule would read the wrong figure: 10 schools as the
/// parameters of an intercept-only fit. A statistic's non-zero contributors are
/// likewise a column only `nonzero` fields name.
fn dedicated(file: &File) -> bool {
    // By name, whatever role the column declares.
    let parameters = |name: &str| file.column(name).and_then(|c| c.parameters.clone());
    let units = |name: &str| file.column(name).and_then(|c| c.units.clone());
    [
        parameters(crate::model::RANK),
        parameters(crate::model::WALD_CHI2),
        units(crate::model::N_OBS),
        units(crate::model::CLUSTERS),
    ]
    .into_iter()
    .flatten()
    .all(|truth| columns_naming(file, &truth) == 1)
        && file
            .columns
            .iter()
            .filter_map(|c| c.nonzero.as_deref())
            .all(|truth| {
                let named = file
                    .columns
                    .iter()
                    .filter(|c| c.nonzero.as_deref() == Some(truth));
                columns_naming(file, truth) == named.count()
            })
}

fn valid_columns(file: &File) -> bool {
    // The degrees-of-freedom rule reads `parameters` on `rank` beside the `n_obs`
    // count only: declared anywhere else, the rule would not run.
    let df_ready = |col: &Column| {
        col.name == crate::model::RANK
            && file
                .column(crate::model::N_OBS)
                .is_some_and(|c| c.role.is_count())
    };
    // The parameters the degrees-of-freedom and intercept-only rules read.
    let parameters = file.column(crate::model::RANK).is_some_and(|rank| {
        rank.role == Role::Statistic && rank.parameters.is_some() && df_ready(rank)
    });
    let inference = crate::model::INFERENCE_CLASS;
    // `wald_chi2` names the fit parameters, the fewest of any fit its row rests
    // on, and only the dedicated `fit_params_true` (which `dedicated` keeps to
    // that one field): a test across models with the total, or any count, in
    // their place would hide an intercept-only fit it spans.
    let fit_ready = |col: &Column| {
        col.name == crate::model::WALD_CHI2
            && parameters
            && col.parameters.as_deref() == Some(crate::model::FIT_PARAMS_TRUE)
            && file
                .column(crate::model::FIT_PARAMS_TRUE)
                .is_some_and(|c| c.role == Role::CheckOnly && c.ty == ColumnType::Integer)
    };
    let columns = &file.columns;
    let mut names = HashSet::new();
    let unique = columns
        .iter()
        .all(|col| names.insert(col.name.as_str()) && is_column_name(&col.name));
    let col_of = |name: &str| columns.iter().find(|c| c.name == name);
    let truths: HashSet<&str> = columns
        .iter()
        .flat_map(|c| {
            [
                &c.support,
                &c.unit_support,
                &c.units,
                &c.persons,
                &c.parameters,
                &c.nonzero,
            ]
        })
        .filter_map(|r| r.as_deref())
        .chain(file.cells.as_ref().map(|c| c.within.as_str()))
        .collect();
    let keys: HashSet<&str> = columns
        .iter()
        .filter_map(|c| c.cell_key.as_deref())
        .collect();
    let shares: HashSet<&str> = columns
        .iter()
        .flat_map(|c| c.dominance.iter().flatten())
        .map(String::as_str)
        .collect();
    // A check-only column is exactly one of a truth, a key (both integers) and
    // a dominance share (a double), so some rule reads it and as one thing.
    let check_only_used = |col: &Column| {
        let name = col.name.as_str();
        let uses = [
            truths.contains(name),
            keys.contains(name),
            shares.contains(name),
        ];
        uses.iter().filter(|u| **u).count() == 1
            && (col.ty == ColumnType::Double) == shares.contains(name)
            && matches!(col.ty, ColumnType::Integer | ColumnType::Double)
    };
    // `within` is a check-only column of the file; a statistic rests on cells
    // only where the file has them.
    let within = file
        .cells
        .as_ref()
        .is_none_or(|c| col_of(&c.within).is_some_and(|w| w.role == Role::CheckOnly));
    unique
        && within
        // At least one column is exported.
        && columns.iter().any(|col| col.role.is_published())
        && columns.iter().filter(|c| c.role == Role::ReviewFlag).count() <= 1
        && columns.iter().all(|col| {
            valid_column(col, &col_of)
                && (col.role != Role::CheckOnly || check_only_used(col))
                && (col.cells.is_none() || file.cells.is_some())
                && (col.parameters.is_none() || df_ready(col) || fit_ready(col))
                && (col.role != Role::Statistic
                    || col.name != crate::model::WALD_CHI2
                    || col.parameters.is_some())
                // The cluster rules read `clusters` as a count only: as a
                // statistic (`aggregates` version 4), they would not run.
                && (col.name != crate::model::CLUSTERS || col.role.is_count())
                // The cluster and intercept-only rules suppress the inference
                // class as doubles, the intercept-only rule on the parameters
                // `rank` names beside `n_obs`: of another type, or without those
                // parameters, one would publish where a rule would suppress it.
                // A dimension of those names is published as staged, under no
                // rule, so it is refused too; a count (the gate writes it) or
                // an unpublished column is not the figure.
                && (!inference.contains(&col.name.as_str())
                    || (col.role != Role::Dimension
                        && (col.role != Role::Statistic
                            || (col.ty == ColumnType::Double && parameters))))
        })
}

/// The support file a file's `cells` names: another file of the schema that
/// names no cells itself, with a string dimension `cell` and exactly one
/// count, whose `units` is the cell's truth. Each of its other dimensions that
/// the naming file has is a dimension there of the same type.
fn valid_cells(schema: &Schema, file: &File) -> bool {
    let Some(cells) = &file.cells else {
        return true;
    };
    let Some(support) = schema.files.iter().find(|f| f.name == cells.file) else {
        return false;
    };
    let counts = support.columns.iter().filter(|c| c.role.is_count()).count();
    let cell = support
        .column(CELL)
        .is_some_and(|c| c.role == Role::Dimension && c.ty == ColumnType::String);
    let shared = support
        .columns
        .iter()
        .filter(|c| c.role == Role::Dimension && c.name != CELL)
        .all(|d| {
            file.column(&d.name)
                .is_none_or(|c| c.role == Role::Dimension && c.ty == d.ty)
        });
    support.name != file.name && support.cells.is_none() && counts == 1 && cell && shared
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
    schema.sha256 = reg_base::sha256_hex(&bytes);
    let mut file_names = HashSet::new();
    let ok = is_slug(&schema.name)
        && schema.version >= 1
        && !schema.files.is_empty()
        && schema.files.iter().all(|f| {
            file_names.insert(f.name.as_str())
                && is_file_name(&f.name)
                && valid_columns(f)
                && dedicated(f)
        });
    if !ok || !schema.files.iter().all(|f| valid_cells(&schema, f)) {
        return Err(invalid());
    }
    Ok(schema)
}

/// The stock files: the schema and policy the toolkit ships
/// (`reg_export_gate/schemas/`), compiled in, each by its file name
/// (`<name>.schema.json`, `<name>.policy.json`). `stock --out` writes them, and
/// a runner server's config names them by `name`.
pub const STOCK: [(&str, &[u8]); 2] = [
    (
        "aggregates.schema.json",
        include_bytes!("../../../reg_export_gate/schemas/aggregates.schema.json"),
    ),
    (
        "aggregates-min10.policy.json",
        include_bytes!("../../../reg_export_gate/schemas/aggregates-min10.policy.json"),
    ),
];

/// A warning when `policy` keeps the name and version of a stock policy but
/// not its bytes: an edit a reader of the receipt would take for the stock one.
pub(crate) fn edited_shipped_policy(policy: &Policy) -> Option<String> {
    let edited = STOCK
        .iter()
        .filter(|(file, _)| file.ends_with(".policy.json"))
        .any(|(_, bytes)| {
            let stock: Policy = typed(bytes).expect("a stock policy parses");
            policy.name == stock.name
                && policy.version == stock.version
                && policy.sha256 != reg_base::sha256_hex(bytes)
        });
    edited.then(|| {
        format!(
            "warning: policy {} version {} differs from the policy of that name and version \
             this gate ships; give an edited policy its own name or a new version",
            policy.name, policy.version
        )
    })
}

/// The line beside a `setup` refusal, for the caller to show: the stock schema's
/// version this gate reads and the one the project pins, when the pinned schema
/// (or the schema the pinned policy names) is the stock schema's name at another
/// version. The refusal's code is unchanged.
#[must_use]
pub fn stale_pin_note(schema: Option<&Path>, policy: Option<&Path>) -> Option<String> {
    let (_, stock) = STOCK.iter().find(|(f, _)| f.ends_with(".schema.json"))?;
    let stock: Value = serde_json::from_slice(stock).ok()?;
    let (name, reads) = (stock["name"].as_str()?, stock["version"].as_i64()?);
    let schema_pin = read_json(schema).map(|(_, d)| d);
    let policy_pin = read_json(policy).map(|(_, d)| d["schema"].clone());
    let pinned = [schema_pin.as_ref(), policy_pin.as_ref()]
        .into_iter()
        .flatten()
        .filter(|d| d["name"] == name)
        .filter_map(|d| d["version"].as_i64())
        .find(|v| *v != reads)?;
    Some(format!(
        "this gate reads {name} schema version {reads}; the project pins version {pinned}: \
         move the project to the plugin's current pinned files, see \"Schema migrations\" in \
         the regkit plugin's research skill, references/export-gate.md"
    ))
}

/// Whether the policy is one for the schema: it names it, and holds what its
/// columns need.
fn written_for(policy: &Policy, schema: &Schema) -> bool {
    let columns = || schema.files.iter().flat_map(|f| &f.columns);
    // A column minimum raises the floor, never restates or lowers it.
    let lowers = columns().any(|c| c.min_support.is_some_and(|n| n <= policy.min_cell_count));
    let unflagged = policy.review_flags.is_none() && columns().any(|c| c.role == Role::ReviewFlag);
    // The gate's own flags and thresholds need their rule and their code.
    let shares = columns().any(|c| c.dominance.is_some()) && policy.dominance.is_none();
    let panels = columns().any(|c| c.persons.is_some()) && !policy.flags(BALANCED_PANEL);
    let contributors = columns().any(|c| c.nonzero.is_some()) && policy.min_contributors.is_none();
    policy.schema.name == schema.name
        && policy.schema.version == schema.version
        && !(lowers || unflagged || shares || panels || contributors)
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
    policy.sha256 = reg_base::sha256_hex(&bytes);
    let ok = is_slug(&policy.name)
        && policy.version >= 1
        && policy.schema.version >= 1
        && policy.min_cell_count >= 1
        && policy.min_contributors.is_none_or(|n| n >= 1)
        // 17 digits name every double, so more would be no rule at all.
        && policy
            .statistic_significant_digits
            .is_none_or(|d| (1..=17).contains(&d))
        && policy.cell_key.valid(policy.min_cell_count)
        && policy
            .review_flags
            .as_ref()
            .is_none_or(|codes| distinct(codes) && codes.iter().all(|c| is_column_name(c)))
        && policy
            .exact_units
            .as_ref()
            .is_none_or(|units| distinct(units) && units.iter().all(|u| is_column_name(u)))
        && policy.dominance.as_ref().is_none_or(|rules| policy.valid_dominance(rules))
        && policy.within_ceiling()
        && policy.r_squared_min_rank >= 1
        // Only an absent cap takes the default: serde reads a null as absent.
        && ["max_file_bytes", "max_rows"]
            .iter()
            .all(|key| doc.get(key).is_none_or(|v| !v.is_null()));
    if !ok {
        return Err(invalid());
    }
    if !written_for(&policy, schema) {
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
    // A public unit's count drops only its own noise and floor: every `n_units`
    // the list can reach (beside a string `unit`) must be a count of units on
    // its persons, which keep their floor, and its truth named by nothing but its
    // own `units` and statistics' `unit_support`, whatever role the naming
    // columns declare (another count of any role, a `persons` link or a support
    // reads it as persons), or the exact count would publish persons. Its
    // `persons` must also be the truth of a gate-written `n_persons` in the same
    // file: a swap with no person count beside it leaves nothing else naming
    // the persons' truth, so only that binding shows the persons are persons.
    if policy.exact_units.as_ref().is_some_and(|u| !u.is_empty()) {
        for f in &schema.files {
            let has_unit = f
                .column(crate::model::UNIT)
                .is_some_and(|c| c.role == Role::Dimension && c.ty == crate::ColumnType::String);
            let reached = f
                .column(crate::model::N_UNITS)
                .filter(|c| has_unit && c.role.is_count());
            if let Some(col) = reached
                && (col.role != Role::Count
                    || col.persons.is_none()
                    || col.units.as_deref().is_some_and(|truth| {
                        let unit_supports = f
                            .columns
                            .iter()
                            .filter(|c| c.unit_support.as_deref() == Some(truth))
                            .count();
                        columns_naming(f, truth) - unit_supports > 1
                    })
                    || !f.column(crate::model::N_PERSONS).is_some_and(|c| {
                        c.role.is_count() && c.units.is_some() && c.units == col.persons
                    }))
            {
                return Err(Refusal::setup(Finding::column(
                    "exact_units_without_persons",
                    &f.name,
                    &col.name,
                )));
            }
        }
    }
    Ok(policy)
}
