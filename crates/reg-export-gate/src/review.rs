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

/// The receipt's suppressions for `file`: per 1-based row, the receipt's entries
/// that list it, shared, so a cell name is copied only for a row a view shows.
fn suppressions<'a>(receipt: &'a Value, file: &str) -> BTreeMap<u64, Vec<&'a Value>> {
    let mut by_row: BTreeMap<u64, Vec<&'a Value>> = BTreeMap::new();
    let listed = receipt["files"].as_array().into_iter().flatten();
    for f in listed.filter(|f| f["name"] == file) {
        for s in f["suppressed"].as_array().into_iter().flatten() {
            for row in s["rows"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_u64)
            {
                by_row.entry(row).or_default().push(s);
            }
        }
    }
    by_row
}

/// The most rows a view shows of its open table: part of the render format.
pub const PAGE_ROWS: usize = 200;

/// One view of the rendered review (`reg_export_gate/DESIGN.md`, "The rendered
/// review"): which table is open, from which row, and whether it shows flagged
/// rows only. The default shows every table's counts and no rows.
#[derive(Clone, Copy, Debug, Default)]
pub struct View {
    pub flagged: bool,
    /// The file's place in the schema and the table's place in the file (in
    /// first-appearance order), both 0-based. A place past the end opens none.
    pub table: Option<(usize, usize)>,
    /// The first row shown, 0-based in the page's order; past the end, the
    /// last page.
    pub start: usize,
}

/// One table's counts, over every row of it whatever the view.
#[derive(Default)]
struct Counts {
    rows: usize,
    changed: usize,
    new: usize,
    removed: usize,
    flagged: usize,
    suppressed: usize,
}

/// A rendered row: a row of the export, or a removed row of the baseline
/// (each 0-based). The export's rows come first, then the removed ones.
#[derive(Clone, Copy)]
enum Entry {
    Current(usize),
    Removed(usize),
}

/// A row's place in the page's order: flagged first, then changed, new or
/// removed, then the rest.
fn rank(status: &str, flagged: bool) -> u8 {
    if flagged {
        0
    } else if status == "unchanged" {
        2
    } else {
        1
    }
}

/// One file compared, with its suppressions and flags: what each rendered row
/// shows.
struct Compared<'a> {
    current: &'a Rows,
    prior: Option<&'a Rows>,
    new: HashSet<usize>,
    changed: HashMap<usize, &'a Changed>,
    flags: Option<&'a HashMap<u64, Value>>,
    suppressed: &'a BTreeMap<u64, Vec<&'a Value>>,
}

impl Compared<'_> {
    fn status(&self, e: Entry) -> &'static str {
        match e {
            Entry::Removed(_) => "removed",
            Entry::Current(i) if self.changed.contains_key(&(i + 1)) => "changed",
            Entry::Current(i) if self.new.contains(&(i + 1)) => "new",
            Entry::Current(_) => "unchanged",
        }
    }

    /// A flag is the current export's: a removed row has none.
    fn flags(&self, e: Entry) -> Option<&Value> {
        match e {
            Entry::Current(i) => self.flags.and_then(|f| f.get(&(i as u64 + 1))),
            Entry::Removed(_) => None,
        }
    }

    fn suppressed(&self, e: Entry) -> Option<&Vec<&Value>> {
        match e {
            Entry::Current(i) => self.suppressed.get(&(i as u64 + 1)),
            Entry::Removed(_) => None,
        }
    }

    /// The row's cells: a removed row's are the baseline's, which a removed row
    /// implies.
    fn cells(&self, e: Entry) -> &[Cell] {
        match (e, self.prior) {
            (Entry::Current(i), _) => self.current.row(i),
            (Entry::Removed(b), Some(prior)) => prior.row(b),
            (Entry::Removed(_), None) => &[],
        }
    }

    /// The rendered row: its status and row numbers, its values (and a changed
    /// row's approved values with the changed columns), its flags and
    /// suppressions, each suppression's cell by its place in the page's `cells`.
    fn json(&self, e: Entry, names: &mut CellNames) -> Value {
        let values = |cells: &[Cell]| Value::Array(cells.iter().map(Cell::json).collect());
        let mut r = serde_json::Map::new();
        r.insert("status".into(), self.status(e).into());
        match e {
            Entry::Current(i) => {
                r.insert("row".into(), (i + 1).into());
                r.insert("values".into(), values(self.cells(e)));
                if let (Some(c), Some(prior)) = (self.changed.get(&(i + 1)), self.prior) {
                    r.insert("baseline_row".into(), c.baseline_row.into());
                    r.insert("columns".into(), json!(c.columns));
                    r.insert(
                        "baseline_values".into(),
                        values(prior.row(c.baseline_row - 1)),
                    );
                }
            }
            Entry::Removed(b) => {
                r.insert("baseline_row".into(), (b + 1).into());
                r.insert("baseline_values".into(), values(self.cells(e)));
            }
        }
        if let Some(codes) = self.flags(e) {
            r.insert("flags".into(), codes.clone());
        }
        if let Some(s) = self.suppressed(e) {
            let s = s.iter().map(|s| {
                let cell = s["cell"].as_str().map(|name| names.place(name));
                json!({ "column": s["column"], "rule": s["rule"], "cell": cell })
            });
            r.insert("suppressed".into(), Value::Array(s.collect()));
        }
        Value::Object(r)
    }
}

/// The support cells a page's suppressions name, each once, in first-use
/// order: a row refers to one by its place, so a long name is not repeated on
/// every row it reaches.
#[derive(Default)]
struct CellNames {
    list: Vec<String>,
    at: HashMap<String, usize>,
}

impl CellNames {
    fn place(&mut self, name: &str) -> usize {
        if let Some(&i) = self.at.get(name) {
            return i;
        }
        self.list.push(name.to_owned());
        self.at.insert(name.to_owned(), self.list.len() - 1);
        self.list.len() - 1
    }
}

/// One file of the render: its tables' counts and, when `open` (the view's
/// flagged choice, the table's place and the first row) is one of its tables, that
/// table's page.
fn render_file(
    spec: &File,
    compared: &Compared<'_>,
    removed: &[usize],
    open: Option<(bool, usize, usize)>,
) -> (Vec<Value>, Option<Value>) {
    let entries: Vec<Entry> = (0..compared.current.len())
        .map(Entry::Current)
        .chain(removed.iter().map(|&b| Entry::Removed(b - 1)))
        .collect();
    // The tables: the rows of each `table` value (a null and an empty string
    // apart) in first-appearance order; the whole file without the column.
    let table_at = spec.columns.iter().position(|c| c.name == "table");
    let mut tables: Vec<(Option<&Cell>, Counts)> = Vec::new();
    let mut index: HashMap<Option<&Cell>, usize> = HashMap::new();
    let mut table_of = Vec::with_capacity(entries.len());
    for &e in &entries {
        let value = table_at.and_then(|t| compared.cells(e).get(t));
        let t = *index.entry(value).or_insert_with(|| {
            tables.push((value, Counts::default()));
            tables.len() - 1
        });
        table_of.push(t);
        let counts = &mut tables[t].1;
        counts.rows += 1;
        match compared.status(e) {
            "changed" => counts.changed += 1,
            "new" => counts.new += 1,
            "removed" => counts.removed += 1,
            _ => {}
        }
        counts.flagged += usize::from(compared.flags(e).is_some());
        counts.suppressed += compared.suppressed(e).map_or(0, Vec::len);
    }
    let page = open
        .filter(|&(_, t, _)| t < tables.len())
        .map(|(flagged, t, start)| {
            let mut shown: Vec<Entry> = entries
                .iter()
                .zip(&table_of)
                .filter(|&(&e, &of)| of == t && (!flagged || compared.flags(e).is_some()))
                .map(|(&e, _)| e)
                .collect();
            // Stable: each rank in file order.
            shown.sort_by_key(|&e| rank(compared.status(e), compared.flags(e).is_some()));
            let total = shown.len();
            let start = start.min(total.saturating_sub(1) / PAGE_ROWS * PAGE_ROWS);
            let end = (start + PAGE_ROWS).min(total);
            let mut names = CellNames::default();
            let rows: Vec<Value> = shown[start..end]
                .iter()
                .map(|&e| compared.json(e, &mut names))
                .collect();
            json!({
                "table": t,
                "start": start,
                "total": total,
                "rows": rows,
                "cells": names.list,
            })
        });
    let tables = tables
        .iter()
        .map(|(value, c)| {
            json!({
                "table": value.map_or(Value::Null, Cell::json),
                "rows": c.rows,
                "changed": c.changed,
                "new": c.new,
                "removed": c.removed,
                "flagged": c.flagged,
                "suppressed": c.suppressed,
            })
        })
        .collect();
    (tables, page)
}

/// The rendered review (`reg_export_gate/DESIGN.md`, "The rendered review")
/// of the sealed export in `export` whose receipt hashes to `receipt`, under
/// the schema that receipt names, with the review flags of `flags` (the
/// run's gate-time review) and, if given, against `baseline`: every table's
/// counts, and the rows of the page `view` opens.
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
    view: View,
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
    let mut open = Value::Null;
    for (place, spec) in schema.files.iter().enumerate() {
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
        let compared = Compared {
            current: &current,
            prior: prior.as_ref(),
            new: review.new.iter().copied().collect(),
            changed: review.changed.iter().map(|c| (c.row, c)).collect(),
            flags: flags.get(&spec.name),
            suppressed: &suppressed,
        };
        let here = view
            .table
            .filter(|&(f, _)| f == place)
            .map(|(_, t)| (view.flagged, t, view.start));
        // Only a baseline has removed rows.
        let (tables, page) = render_file(&spec, &compared, &review.removed, here);
        if let Some(mut page) = page {
            page["file"] = place.into();
            open = page;
        }
        rendered.push(json!({
            "name": spec.name,
            "status": review.status,
            "suppressed": suppressed.values().map(Vec::len).sum::<usize>(),
            "columns": spec.columns.iter().map(|c| json!({
                "name": c.name, "type": c.ty, "role": c.role,
            })).collect::<Vec<_>>(),
            "tables": tables,
        }));
    }
    let schema_sha = schema.sha256.clone();
    Ok(json!({
        "format": RENDER_FORMAT,
        "format_version": 3,
        "gate": GATE,
        "receipt": receipt,
        "baseline": baseline.map(|b| state(b, &verified, &schema_sha, policy_sha)),
        "page_rows": PAGE_ROWS,
        "files": rendered,
        "open": open,
    }))
}
