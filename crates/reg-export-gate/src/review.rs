//! The review: what a passing export changed since an approved one
//! (`reg_export_gate/DESIGN.md`, "Review"). It compares the export's files,
//! row by row on their `dimension` columns, with a baseline export verified
//! against the receipt hash the caller names, and gives row numbers and column
//! names only, never a value. Its JSON is the contract: the pipeline's review
//! copies read it today, a reviewer's interface may later. It never changes a
//! pass or a refusal.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use bytes::Bytes;
use serde::Serialize;
use serde_json::Value;

use crate::structure::{self, Outcome};
use crate::{File, Policy, RECEIPT, Role, Schema, VERSION, schema, sha256_hex};

const REVIEW_FORMAT: &str = "reg-export-gate/review";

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

#[derive(Serialize)]
struct BaselineState {
    /// The hash the caller named, if it is one.
    receipt: Option<String>,
    verified: bool,
    /// Whether the baseline's receipt names this schema and policy (by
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
struct FileReview {
    name: String,
    status: &'static str,
    new: Vec<usize>,
    changed: Vec<Changed>,
    removed: Vec<usize>,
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
enum Cell {
    Null,
    Int(i64),
    Float(u64),
    Text(String),
    Bool(bool),
    Date(i32),
}

fn cells(array: &ArrayRef) -> Option<Vec<Cell>> {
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

/// A decoded export file: per row its key (the dimension cells) and its other
/// cells, with those columns' names.
struct Rows {
    keys: Vec<Vec<Cell>>,
    values: Vec<Vec<Cell>>,
    value_names: Vec<String>,
}

/// The schema file as exported: its columns less the check-only ones.
fn exported(spec: &File) -> File {
    let mut spec = spec.clone();
    spec.columns.retain(|c| c.role != Role::CheckOnly);
    spec
}

/// The export file's rows, or `None` if its bytes do not decode to exactly
/// the exported columns, of their types.
fn rows(spec: &File, bytes: &[u8]) -> Option<Rows> {
    let arrays = structure::decode(spec, Bytes::copy_from_slice(bytes)).ok()?;
    let columns: Vec<Vec<Cell>> = arrays.iter().map(cells).collect::<Option<_>>()?;
    let n = columns.first().map_or(0, Vec::len);
    let (mut keys, mut values) = (vec![Vec::new(); n], vec![Vec::new(); n]);
    let mut value_names = Vec::new();
    for (col, column) in spec.columns.iter().zip(columns) {
        let side = if col.role == Role::Dimension {
            &mut keys
        } else {
            value_names.push(col.name.clone());
            &mut values
        };
        for (row, c) in side.iter_mut().zip(column) {
            row.push(c);
        }
    }
    Some(Rows {
        keys,
        values,
        value_names,
    })
}

fn counts(keys: &[Vec<Cell>]) -> HashMap<&Vec<Cell>, Vec<usize>> {
    let mut at: HashMap<&Vec<Cell>, Vec<usize>> = HashMap::new();
    for (i, k) in keys.iter().enumerate() {
        at.entry(k).or_default().push(i);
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
    };
    let Some(baseline) = baseline else {
        review.new = (1..=current.keys.len()).collect();
        return review;
    };
    let (here, there) = (counts(&current.keys), counts(&baseline.keys));
    let unique = |k: &Vec<Cell>| {
        here.get(k).is_none_or(|v| v.len() == 1) && there.get(k).is_none_or(|v| v.len() == 1)
    };
    for (i, key) in current.keys.iter().enumerate() {
        match there.get(key) {
            Some(b) if unique(key) => {
                let b = b[0];
                let columns: Vec<String> = current.values[i]
                    .iter()
                    .zip(&baseline.values[b])
                    .zip(&current.value_names)
                    .filter(|((x, y), _)| x != y)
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
    for (b, key) in baseline.keys.iter().enumerate() {
        if !here.contains_key(key) || !unique(key) {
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

/// The baseline's receipt and files, if the folder is exactly a gate export
/// whose `receipt.json` hashes to `receipt`, each file to the hash it lists.
fn verify(baseline: &Baseline) -> Option<(Value, HashMap<String, Vec<u8>>)> {
    // Rebuilt from its components: `link/` would make the OS follow a link.
    let folder: PathBuf = Path::new(&baseline.folder).components().collect();
    let folder = folder.as_path();
    let Outcome::Ok(bytes) = structure::read(&folder.join(RECEIPT)) else {
        return None;
    };
    // The hash first: nothing the receipt says is read before it is the one
    // approved.
    if sha256_hex(&bytes) != baseline.receipt {
        return None;
    }
    let doc: Value = serde_json::from_slice(&bytes).ok()?;
    if doc.get("format").and_then(Value::as_str) != Some("reg-export-gate/receipt") {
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

fn is_sha256(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// The review of `written` (the export as the gate wrote it: each schema
/// file, then `receipt.json`) against `baseline`. A baseline that does not
/// verify is reported as such and every row is new. `None` only if the
/// gate's own export does not decode, which a pass rules out.
pub(crate) fn review(
    schema: &Schema,
    policy: &Policy,
    written: &[(String, Vec<u8>)],
    baseline: Option<&Baseline>,
) -> Option<Review> {
    let bytes_of = |name: &str| {
        written
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, b)| b.as_slice())
    };
    let verified = baseline.and_then(verify);
    let state = baseline.map(|b| {
        let pinned = |key: &str, sha: &str| {
            verified
                .as_ref()
                .map(|(doc, _)| doc[key]["sha256"].as_str() == Some(sha))
        };
        BaselineState {
            receipt: is_sha256(&b.receipt).then(|| b.receipt.clone()),
            verified: verified.is_some(),
            same_schema: pinned("schema", &schema.sha256),
            same_policy: pinned("policy", &policy.sha256),
        }
    });
    let files = schema
        .files
        .iter()
        .map(|spec| {
            let spec = exported(spec);
            let current = bytes_of(&spec.name).and_then(|b| rows(&spec, b))?;
            let prior = verified
                .as_ref()
                .and_then(|(_, files)| files.get(&spec.name))
                .and_then(|b| rows(&spec, b));
            Some(compare(&spec.name, &current, prior.as_ref()))
        })
        .collect::<Option<_>>()?;
    Some(Review {
        format: REVIEW_FORMAT,
        format_version: 1,
        gate: Gate {
            implementation: "rust",
            version: VERSION,
        },
        receipt: sha256_hex(bytes_of(RECEIPT).unwrap_or_default()),
        baseline: state,
        files,
    })
}
