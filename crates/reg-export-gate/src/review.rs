//! The review: what a passing export changed since an approved one
//! (`reg_export_gate/DESIGN.md`, "Review"), and its rendering with values
//! ("The rendered review").
//!
//! The review compares the export's files, row by row on their `dimension`
//! columns, with a baseline export verified against the receipt hash the
//! caller names, and gives row numbers, column names and the pipeline's
//! review flags only, never a value. It changes a pass in one case only: a
//! review over the record cap is `too_large` on the review ("File caps").
//!
//! The render is the same comparison with each row's values, the gate's
//! suppressions (from the export's receipt) and the flags (from the gate-time
//! review). It reads sealed exports only, never staging, so it can hold no
//! true figure or cell key.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use bytes::Bytes;
use reg_core::{is_sha256_hex, sha256_hex};
use serde::Serialize;
use serde_json::{Value, json};

use crate::structure::{self, Caps, Outcome};
use crate::{Code, File, Finding, Policy, RECEIPT, Refusal, Role, Schema, VERSION, schema};

const REVIEW_FORMAT: &str = "reg-export-gate/review";
const RENDER_FORMAT: &str = "reg-export-gate/review-render";

/// An approved export to compare with: a gate's export folder and the
/// SHA-256 (64 lowercase hex digits) of the `receipt.json` that was approved.
#[derive(Clone, Debug)]
pub struct Baseline {
    pub folder: PathBuf,
    pub receipt: String,
}

#[derive(Serialize)]
struct Gate {
    implementation: &'static str,
    version: &'static str,
}

const GATE: Gate = Gate {
    implementation: "rust",
    version: VERSION,
};

#[derive(Serialize)]
struct BaselineState {
    /// The hash the caller named, if it is one.
    receipt: Option<String>,
    verified: bool,
    /// Whether the baseline's receipt names the same schema and policy (by
    /// SHA-256); null when it is not verified.
    same_schema: Option<bool>,
    same_policy: Option<bool>,
}

#[derive(Serialize)]
struct Changed {
    row: usize,
    baseline_row: usize,
    columns: Vec<String>,
}

#[derive(Serialize)]
struct Flag {
    row: usize,
    codes: Vec<String>,
}

#[derive(Serialize)]
struct FileReview {
    name: String,
    status: &'static str,
    new: Vec<usize>,
    changed: Vec<Changed>,
    removed: Vec<usize>,
    flags: Vec<Flag>,
}

#[derive(Serialize)]
pub(crate) struct Review {
    format: &'static str,
    format_version: u64,
    gate: Gate,
    receipt: String,
    baseline: Option<BaselineState>,
    files: Vec<FileReview>,
}

/// One cell, compared exactly: a double by value (`-0` is `0`), null equal
/// to null.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum Cell {
    Null,
    Int(i64),
    Float(u64),
    Text(String),
    Bool(bool),
    Date(i32),
}

/// Days since 1970-01-01 as `YYYY-MM-DD` (the proleptic Gregorian calendar).
fn iso_date(days: i32) -> String {
    let z = i64::from(days) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

impl Cell {
    /// The render's JSON for a value: an integer as decimal digits in a
    /// string (no reader loses an `int64`), a double as its shortest decimal
    /// (an infinity, which JSON has no number for, as the string `Infinity`
    /// or `-Infinity`), a date as `YYYY-MM-DD`.
    fn json(&self) -> Value {
        match self {
            Cell::Null => Value::Null,
            Cell::Int(v) => Value::String(v.to_string()),
            Cell::Float(bits) => {
                let v = f64::from_bits(*bits);
                serde_json::Number::from_f64(v).map_or_else(
                    || Value::String(if v > 0.0 { "Infinity" } else { "-Infinity" }.into()),
                    Value::Number,
                )
            }
            Cell::Text(v) => Value::String(v.clone()),
            Cell::Bool(v) => Value::Bool(*v),
            Cell::Date(v) => Value::String(iso_date(*v)),
        }
    }
}

pub(crate) fn cells(array: &ArrayRef) -> Option<Vec<Cell>> {
    let n = array.len();
    let cell = |i: usize, f: &dyn Fn(usize) -> Cell| {
        if array.is_null(i) { Cell::Null } else { f(i) }
    };
    let out = match array.data_type() {
        DataType::Int64 => {
            let a = array.as_primitive::<Int64Type>();
            (0..n)
                .map(|i| cell(i, &|i| Cell::Int(a.value(i))))
                .collect()
        }
        DataType::Int32 => {
            let a = array.as_primitive::<Int32Type>();
            (0..n)
                .map(|i| cell(i, &|i| Cell::Int(i64::from(a.value(i)))))
                .collect()
        }
        DataType::Float64 => {
            let a = array.as_primitive::<Float64Type>();
            (0..n)
                .map(|i| {
                    cell(i, &|i| {
                        let v = a.value(i);
                        Cell::Float(if v == 0.0 { 0 } else { v.to_bits() })
                    })
                })
                .collect()
        }
        DataType::Utf8 => {
            let a = array.as_string::<i32>();
            (0..n)
                .map(|i| cell(i, &|i| Cell::Text(a.value(i).to_owned())))
                .collect()
        }
        DataType::Boolean => {
            let a = array.as_boolean();
            (0..n)
                .map(|i| cell(i, &|i| Cell::Bool(a.value(i))))
                .collect()
        }
        DataType::Date32 => {
            let a = array.as_primitive::<Date32Type>();
            (0..n)
                .map(|i| cell(i, &|i| Cell::Date(a.value(i))))
                .collect()
        }
        _ => return None,
    };
    Some(out)
}

/// A decoded export file: its cells row by row (one copy, `width` a row),
/// with the positions in a row of its key (the dimension columns) and of its
/// other columns, and those other columns' names.
struct Rows {
    cells: Vec<Cell>,
    width: usize,
    key_at: Vec<usize>,
    value_at: Vec<usize>,
    value_names: Vec<String>,
}

impl Rows {
    fn len(&self) -> usize {
        self.cells.len().checked_div(self.width).unwrap_or(0)
    }

    /// Row `i` (0-based), its cells in column order.
    fn row(&self, i: usize) -> &[Cell] {
        &self.cells[i * self.width..(i + 1) * self.width]
    }

    fn key(&self, i: usize) -> Key<'_> {
        Key {
            row: self.row(i),
            at: &self.key_at,
        }
    }
}

/// A row's key cells, read in place: rows of two files compare by key when
/// both files have the same spec, so the same positions.
#[derive(Clone, Copy)]
struct Key<'a> {
    row: &'a [Cell],
    at: &'a [usize],
}

impl Key<'_> {
    fn cells(&self) -> impl Iterator<Item = &Cell> {
        self.at.iter().map(|&c| &self.row[c])
    }
}

impl PartialEq for Key<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cells().eq(other.cells())
    }
}

impl Eq for Key<'_> {}

impl Hash for Key<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.cells().for_each(|c| c.hash(state));
    }
}

/// The export file's rows, or `None` if its bytes do not decode to exactly
/// the published columns, of their types. Decoded under the ceiling: a
/// baseline may have been written under another policy's caps.
fn rows(spec: &File, bytes: &[u8]) -> Option<Rows> {
    let arrays = structure::decode(spec, Bytes::copy_from_slice(bytes), Caps::CEILING).ok()?;
    let mut columns: Vec<std::vec::IntoIter<Cell>> = arrays
        .iter()
        .map(|a| cells(a).map(Vec::into_iter))
        .collect::<Option<_>>()?;
    drop(arrays);
    let width = columns.len();
    let n = columns.first().map_or(0, ExactSizeIterator::len);
    let mut cells = Vec::with_capacity(n * width);
    for _ in 0..n {
        cells.extend(columns.iter_mut().map(|c| c.next().expect("equal lengths")));
    }
    let (mut key_at, mut value_at, mut value_names) = (Vec::new(), Vec::new(), Vec::new());
    for (i, col) in spec.columns.iter().enumerate() {
        if col.role == Role::Dimension {
            key_at.push(i);
        } else {
            value_at.push(i);
            value_names.push(col.name.clone());
        }
    }
    Some(Rows {
        cells,
        width,
        key_at,
        value_at,
        value_names,
    })
}

/// Per key, its first row (0-based) and how many rows hold it.
fn counts(rows: &Rows) -> HashMap<Key<'_>, (usize, usize)> {
    let mut at: HashMap<Key<'_>, (usize, usize)> = HashMap::with_capacity(rows.len());
    for i in 0..rows.len() {
        at.entry(rows.key(i)).or_insert((i, 0)).1 += 1;
    }
    at
}

/// One file compared. Rows are 1-based. A key on more than one row on
/// either side cannot be matched, so its rows are new (and the baseline's
/// removed). Without a comparable baseline file every row is new.
fn compare(name: &str, current: &Rows, baseline: Option<&Rows>) -> FileReview {
    let mut review = FileReview {
        name: name.to_owned(),
        status: "new",
        new: Vec::new(),
        changed: Vec::new(),
        removed: Vec::new(),
        flags: Vec::new(),
    };
    let Some(baseline) = baseline else {
        review.new = (1..=current.len()).collect();
        return review;
    };
    let (here, there) = (counts(current), counts(baseline));
    let unique =
        |k: &Key<'_>| here.get(k).is_none_or(|v| v.1 == 1) && there.get(k).is_none_or(|v| v.1 == 1);
    for i in 0..current.len() {
        let key = current.key(i);
        match there.get(&key) {
            Some(&(b, _)) if unique(&key) => {
                let (x, y) = (current.row(i), baseline.row(b));
                let columns: Vec<String> = current
                    .value_at
                    .iter()
                    .zip(&current.value_names)
                    .filter(|(c, _)| x[**c] != y[**c])
                    .map(|(_, name)| name.clone())
                    .collect();
                if !columns.is_empty() {
                    review.changed.push(Changed {
                        row: i + 1,
                        baseline_row: b + 1,
                        columns,
                    });
                }
            }
            _ => review.new.push(i + 1),
        }
    }
    for b in 0..baseline.len() {
        let key = baseline.key(b);
        if !here.contains_key(&key) || !unique(&key) {
            review.removed.push(b + 1);
        }
    }
    review.status =
        if review.new.is_empty() && review.changed.is_empty() && review.removed.is_empty() {
            "unchanged"
        } else {
            "changed"
        };
    review
}

/// The folder's receipt and files, if it is exactly a gate export whose
/// `receipt.json` hashes to `receipt`, each file to the hash it lists.
fn verify(folder: &Path, receipt: &str) -> Option<(Value, HashMap<String, Vec<u8>>)> {
    // Rebuilt from its components: `link/` would make the OS follow a link.
    let folder: PathBuf = folder.components().collect();
    let folder = folder.as_path();
    let Outcome::Ok(bytes) = structure::read_record(&folder.join(RECEIPT)) else {
        return None;
    };
    // The hash first: nothing the receipt says is read before it is the one
    // approved.
    if sha256_hex(&bytes) != receipt {
        return None;
    }
    let doc: Value = serde_json::from_slice(&bytes).ok()?;
    // Its format version too: an export of another receipt format is not this
    // gate's to compare, and its rows show as new.
    if doc.get("format").and_then(Value::as_str) != Some(crate::export::RECEIPT_FORMAT)
        || doc.get("format_version").and_then(Value::as_u64) != Some(crate::export::RECEIPT_VERSION)
    {
        return None;
    }
    let listed: Vec<(String, String)> = doc
        .get("files")?
        .as_array()?
        .iter()
        .map(|f| {
            let name = f.get("name")?.as_str()?;
            let hash = f.get("sha256")?.as_str()?;
            schema::is_file_name(name).then(|| (name.to_owned(), hash.to_owned()))
        })
        .collect::<Option<_>>()?;
    let mut names: Vec<&str> = listed.iter().map(|(n, _)| n.as_str()).collect();
    names.push(RECEIPT);
    if names.iter().collect::<HashSet<_>>().len() != names.len() {
        return None;
    }
    // Read again, as one listing: the receipt beside the files must be the
    // one hashed.
    let mut read = structure::read_folder(folder, &names)?;
    let mut ok = |name: &str| match read.remove(name) {
        Some(Outcome::Ok(bytes)) => Some(bytes),
        _ => None,
    };
    if ok(RECEIPT)? != bytes {
        return None;
    }
    let mut files = HashMap::new();
    for (name, hash) in listed {
        let bytes = ok(&name)?;
        if sha256_hex(&bytes) != hash {
            return None;
        }
        files.insert(name, bytes);
    }
    Some((doc, files))
}

type Verified = Option<(Value, HashMap<String, Vec<u8>>)>;

/// The baseline's state against this export's schema and policy hashes.
fn state(baseline: &Baseline, verified: &Verified, schema: &str, policy: &str) -> BaselineState {
    let pinned = |key: &str, sha: &str| {
        verified
            .as_ref()
            .map(|(doc, _)| doc[key]["sha256"].as_str() == Some(sha))
    };
    BaselineState {
        receipt: is_sha256_hex(&baseline.receipt).then(|| baseline.receipt.clone()),
        verified: verified.is_some(),
        same_schema: pinned("schema", schema),
        same_policy: pinned("policy", policy),
    }
}

/// The review of `written` (the export as the gate wrote it: each schema
/// file, then `receipt.json`), with each file's review flags by row, against
/// `baseline`. A baseline that does not verify is reported as such and every
/// row is new. `None` only if the gate's own export does not decode, which a
/// pass rules out.
pub(crate) fn review(
    schema: &Schema,
    policy: &Policy,
    written: &[(String, Vec<u8>)],
    flags: &[Vec<(usize, Vec<String>)>],
    baseline: Option<&Baseline>,
) -> Option<Review> {
    let bytes_of = |name: &str| {
        written
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, b)| b.as_slice())
    };
    let verified = baseline.and_then(|b| verify(&b.folder, &b.receipt));
    let files = schema
        .files
        .iter()
        .zip(flags)
        .map(|(spec, flags)| {
            let spec = spec.published();
            let current = bytes_of(&spec.name).and_then(|b| rows(&spec, b))?;
            let prior = verified
                .as_ref()
                .and_then(|(_, files)| files.get(&spec.name))
                .and_then(|b| rows(&spec, b));
            let mut review = compare(&spec.name, &current, prior.as_ref());
            review.flags = flags
                .iter()
                .map(|(row, codes)| Flag {
                    row: *row,
                    codes: codes.clone(),
                })
                .collect();
            Some(review)
        })
        .collect::<Option<_>>()?;
    Some(Review {
        format: REVIEW_FORMAT,
        format_version: 3,
        gate: GATE,
        receipt: sha256_hex(bytes_of(RECEIPT).unwrap_or_default()),
        baseline: baseline.map(|b| state(b, &verified, &schema.sha256, &policy.sha256)),
        files,
    })
}

fn delivery() -> Refusal {
    Refusal {
        code: Code::Delivery,
        findings: vec![Finding::rule("receipt_mismatch")],
    }
}

/// The gate-time review's flags by file name and row, if it is a gate review
/// naming the export `receipt`.
fn read_flags(path: &Path, receipt: &str) -> Option<HashMap<String, HashMap<u64, Value>>> {
    let Outcome::Ok(bytes) = structure::read_record(path) else {
        return None;
    };
    let doc: Value = serde_json::from_slice(&bytes).ok()?;
    if doc.get("format").and_then(Value::as_str) != Some(REVIEW_FORMAT)
        || doc.get("format_version").and_then(Value::as_u64) != Some(3)
        || doc.get("receipt").and_then(Value::as_str) != Some(receipt)
    {
        return None;
    }
    doc.get("files")?
        .as_array()?
        .iter()
        .map(|f| {
            let flags = f
                .get("flags")?
                .as_array()?
                .iter()
                .map(|flag| {
                    let codes = flag.get("codes")?.as_array()?;
                    codes.iter().all(Value::is_string).then_some(())?;
                    Some((flag.get("row")?.as_u64()?, Value::Array(codes.clone())))
                })
                .collect::<Option<_>>()?;
            Some((f.get("name")?.as_str()?.to_owned(), flags))
        })
        .collect()
}

/// The receipt's suppressions for `file`: per 1-based row, its columns and rules.
fn suppressions(receipt: &Value, file: &str) -> BTreeMap<u64, Vec<Value>> {
    let mut by_row: BTreeMap<u64, Vec<Value>> = BTreeMap::new();
    let listed = receipt["files"].as_array().into_iter().flatten();
    for f in listed.filter(|f| f["name"] == file) {
        for s in f["suppressed"].as_array().into_iter().flatten() {
            for row in s["rows"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_u64)
            {
                by_row
                    .entry(row)
                    .or_default()
                    .push(json!({ "column": s["column"], "rule": s["rule"] }));
            }
        }
    }
    by_row
}

/// The rendered review (`reg_export_gate/DESIGN.md`, "The rendered review")
/// of the sealed export in `export` whose receipt hashes to `receipt`, under
/// the schema that receipt names, with the review flags of `flags` (the
/// run's gate-time review) and, if given, against `baseline`.
///
/// # Errors
///
/// `delivery` (`receipt_mismatch`) when the export does not verify against
/// `receipt` or the flags file does not name it; `setup` when the schema is
/// unreadable or invalid, or not the one the receipt names
/// (`receipt_schema_mismatch`).
pub fn render(
    export: &Path,
    receipt: &str,
    schema_path: &Path,
    flags: &Path,
    baseline: Option<&Baseline>,
) -> Result<Value, Refusal> {
    let (doc, files) = verify(export, receipt).ok_or_else(delivery)?;
    let schema = schema::load_schema(Some(schema_path))?;
    if doc["schema"]["sha256"].as_str() != Some(schema.sha256.as_str()) {
        return Err(Refusal::setup(Finding::rule("receipt_schema_mismatch")));
    }
    let flags = read_flags(flags, receipt).ok_or_else(delivery)?;
    let verified = baseline.and_then(|b| verify(&b.folder, &b.receipt));
    let policy_sha = doc["policy"]["sha256"].as_str().unwrap_or_default();
    let mut rendered = Vec::new();
    for spec in &schema.files {
        let spec = spec.published();
        let current = files
            .get(&spec.name)
            .and_then(|b| rows(&spec, b))
            .ok_or_else(delivery)?;
        let prior = verified
            .as_ref()
            .and_then(|(_, files)| files.get(&spec.name))
            .and_then(|b| rows(&spec, b));
        let review = compare(&spec.name, &current, prior.as_ref());
        let suppressed = suppressions(&doc, &spec.name);
        let file_flags = flags.get(&spec.name);
        let new: HashSet<usize> = review.new.iter().copied().collect();
        let changed: HashMap<usize, &Changed> = review.changed.iter().map(|c| (c.row, c)).collect();
        let values = |cells: &[Cell]| Value::Array(cells.iter().map(Cell::json).collect());
        let mut out_rows = Vec::new();
        for i in 0..current.len() {
            let row_cells = current.row(i);
            let row = i + 1;
            let mut r = serde_json::Map::new();
            if let (Some(c), Some(prior)) = (changed.get(&row), prior.as_ref()) {
                r.insert("status".into(), "changed".into());
                r.insert("row".into(), row.into());
                r.insert("baseline_row".into(), c.baseline_row.into());
                r.insert("columns".into(), json!(c.columns));
                r.insert("values".into(), values(row_cells));
                r.insert(
                    "baseline_values".into(),
                    values(prior.row(c.baseline_row - 1)),
                );
            } else {
                let status = if new.contains(&row) {
                    "new"
                } else {
                    "unchanged"
                };
                r.insert("status".into(), status.into());
                r.insert("row".into(), row.into());
                r.insert("values".into(), values(row_cells));
            }
            if let Some(codes) = file_flags.and_then(|f| f.get(&(row as u64))) {
                r.insert("flags".into(), codes.clone());
            }
            if let Some(s) = suppressed.get(&(row as u64)) {
                r.insert("suppressed".into(), Value::Array(s.clone()));
            }
            out_rows.push(Value::Object(r));
        }
        // Only a baseline has removed rows.
        if let Some(prior) = prior.as_ref() {
            for &b in &review.removed {
                out_rows.push(json!({
                    "status": "removed",
                    "baseline_row": b,
                    "baseline_values": values(prior.row(b - 1)),
                }));
            }
        }
        rendered.push(json!({
            "name": spec.name,
            "status": review.status,
            "suppressed": suppressed.values().map(Vec::len).sum::<usize>(),
            "columns": spec.columns.iter().map(|c| json!({
                "name": c.name, "type": c.ty, "role": c.role,
            })).collect::<Vec<_>>(),
            "rows": out_rows,
        }));
    }
    let schema_sha = schema.sha256.clone();
    Ok(json!({
        "format": RENDER_FORMAT,
        "format_version": 2,
        "gate": GATE,
        "receipt": receipt,
        "baseline": baseline.map(|b| state(b, &verified, &schema_sha, policy_sha)),
        "files": rendered,
    }))
}
