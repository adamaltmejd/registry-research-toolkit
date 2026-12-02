//! The census file (`census.csv`), version 1: rounded per-column counts a steward's
//! census run exported from the platform (`reg_mona_runner/DESIGN.md`, "Census", which
//! is the format's contract). The reader is closed: an unknown header field, measure or
//! row shape refuses. Errors locate the file row and never reproduce a name, value or
//! count.

use std::collections::BTreeMap;
use std::path::Path;

use serde::Deserialize;

use crate::holdings::physical_name;
use crate::{ReadError, error};

const ROLE: &str = "census";
const HEADER: &str = "schema,object,column,measure,count";
const ENCODINGS: [&str; 4] = ["year", "yyyymm", "yyyymmdd", "date"];
/// The candidate separators census.R profiles, by the name its measures use.
pub const SEPARATORS: [(&str, &str); 6] = [
    ("space", " "),
    ("comma", ","),
    ("semicolon", ";"),
    ("pipe", "|"),
    ("slash", "/"),
    ("plus", "+"),
];

pub struct Census {
    pub delivery: String,
    pub database: String,
    pub storage_export_sha256: String,
    /// By (schema, object).
    pub objects: BTreeMap<(String, String), Object>,
}

pub struct Object {
    /// The file row of the object's status row.
    pub row: usize,
    /// `false` for `status:failed:<SQLSTATE>`, which has no counts.
    pub ok: bool,
    pub rows: Option<u64>,
    /// Column name → measure → published count.
    pub columns: BTreeMap<String, BTreeMap<String, u64>>,
    /// Declared key identity → (`duplicate_rows`, `key_nulls`).
    pub keys: BTreeMap<Vec<KeyColumn>, (u64, u64)>,
}

/// One column of a key's identity, as census.R writes it in the column field.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct KeyColumn {
    pub name: String,
    pub lopnr: bool,
}

enum Kind {
    Status(bool),
    Rows,
    Column,
    Key,
}

fn at(row: usize, message: &str) -> ReadError {
    error(ROLE, format!("row={row}: {message}"))
}

/// What a measure name is, `None` when the grammar does not admit it.
fn kind(measure: &str) -> Option<Kind> {
    let mut parts = measure.split(':');
    let head = parts.next()?;
    let rest: Vec<&str> = parts.collect();
    let kind = match (head, rest.as_slice()) {
        ("status", ["ok"]) => Kind::Status(true),
        ("status", ["failed", state]) => {
            if state.is_empty() || !state.bytes().all(|b| b.is_ascii_alphanumeric()) {
                return None;
            }
            Kind::Status(false)
        }
        ("rows", []) => Kind::Rows,
        ("duplicate_rows" | "key_nulls", []) => Kind::Key,
        (
            "nulls" | "values" | "not_bigint" | "not_whole" | "beyond_exact" | "digits_16"
            | "leading_zeros" | "spaces" | "not_digits" | "not_year4" | "zero_month" | "zero_day",
            [],
        ) => Kind::Column,
        ("not_read", [encoding]) if ENCODINGS.contains(encoding) => Kind::Column,
        ("contains" | "empty_token" | "not_split", [name])
            if SEPARATORS.iter().any(|(n, _)| n == name) =>
        {
            Kind::Column
        }
        ("year", [encoding, year])
            if ENCODINGS.contains(encoding)
                && year.len() == 4
                && year.bytes().all(|b| b.is_ascii_digit()) =>
        {
            Kind::Column
        }
        _ => return None,
    };
    Some(kind)
}

/// Read a census file.
///
/// # Errors
/// An unreadable file, a missing, repeated or unknown header field, a census version
/// other than 1, a wrong column header, an unknown measure, a count that is not 0 or a
/// multiple of 10 (the census's rounding rule), a status row that is not an object's
/// first, a failed object with counts, an object without `rows` or whose rows are not
/// contiguous, a key identity that is not the closed JSON form, or a repeated
/// measure.
#[allow(clippy::too_many_lines)]
pub fn read(path: &Path) -> Result<Census, ReadError> {
    let text = std::fs::read_to_string(path).map_err(|_| error(ROLE, "cannot read file"))?;
    let text = text.trim_start_matches('\u{feff}');
    let mut fields: BTreeMap<&str, &str> = BTreeMap::new();
    let mut offset = 0;
    let mut body = text;
    while let Some(line) = body.strip_prefix('#') {
        offset += 1;
        let (line, next) = line.split_once('\n').unwrap_or((line, ""));
        let line = line.trim_end_matches('\r');
        body = next;
        // `# key=value` is a header field; any other `#` line is a comment.
        let Some((key, value)) = line.strip_prefix(' ').and_then(|l| l.split_once('=')) else {
            continue;
        };
        if key.is_empty()
            || !key
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            continue;
        }
        if ![
            "census_version",
            "delivery",
            "database",
            "storage_export_sha256",
        ]
        .contains(&key)
        {
            return Err(at(offset, "unknown header field"));
        }
        if fields.insert(key, value).is_some() {
            return Err(at(offset, "repeated header field"));
        }
    }
    let field = |key: &str| -> Result<String, ReadError> {
        fields
            .get(key)
            .filter(|v| !v.is_empty())
            .map(|v| (*v).to_owned())
            .ok_or_else(|| error(ROLE, format!("missing header field {key}")))
    };
    if field("census_version")? != "1" {
        return Err(error(ROLE, "census_version is not 1"));
    }
    let sha = field("storage_export_sha256")?;
    if sha.len() != 64 || !sha.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return Err(error(ROLE, "storage_export_sha256 is not a SHA-256"));
    }
    let mut csv = csv::ReaderBuilder::new()
        .has_headers(false)
        .from_reader(body.as_bytes());
    let mut records = csv.records();
    let header = records
        .next()
        .ok_or_else(|| error(ROLE, "missing column header"))?
        .map_err(|_| at(offset + 1, "malformed CSV record"))?;
    if header.iter().collect::<Vec<_>>().join(",") != HEADER {
        return Err(at(
            offset + 1,
            "column header is not schema,object,column,measure,count",
        ));
    }
    let mut objects: BTreeMap<(String, String), Object> = BTreeMap::new();
    let mut current: Option<(String, String)> = None;
    for record in records {
        let record = record.map_err(|_| error(ROLE, "malformed CSV record"))?;
        let row = offset
            + record
                .position()
                .and_then(|p| usize::try_from(p.line()).ok())
                .unwrap_or(0);
        if record.len() != 5 {
            return Err(at(row, "not five fields"));
        }
        // Names read as the storage export's are, so the two match.
        let (schema, object, column, measure, count) = (
            physical_name(&record[0]),
            physical_name(&record[1]),
            physical_name(&record[2]),
            &record[3],
            &record[4],
        );
        if schema.is_empty() || object.is_empty() {
            return Err(at(row, "empty schema or object"));
        }
        let kind = kind(measure).ok_or_else(|| at(row, "unknown measure"))?;
        let identity = (schema.to_owned(), object.to_owned());
        if current.as_ref() != Some(&identity) {
            if let Some(done) = &current {
                finish(&objects[done])?;
            }
            if objects.contains_key(&identity) {
                return Err(at(row, "an object's rows are not contiguous"));
            }
            let Kind::Status(ok) = kind else {
                return Err(at(row, "an object's first row is not its status"));
            };
            if !column.is_empty() || !count.is_empty() {
                return Err(at(row, "a status row has a column or count"));
            }
            objects.insert(
                identity.clone(),
                Object {
                    row,
                    ok,
                    rows: None,
                    columns: BTreeMap::new(),
                    keys: BTreeMap::new(),
                },
            );
            current = Some(identity);
            continue;
        }
        let Some(entry) = objects.get_mut(&identity) else {
            return Err(at(row, "an object's first row is not its status"));
        };
        if !entry.ok {
            return Err(at(row, "a failed object has counts"));
        }
        let count: u64 = count
            .parse()
            .ok()
            .filter(|n| n % 10 == 0)
            .ok_or_else(|| at(row, "count is not 0 or a multiple of 10"))?;
        let repeated = match kind {
            Kind::Status(_) => return Err(at(row, "a second status row")),
            Kind::Rows => {
                if !column.is_empty() {
                    return Err(at(row, "rows has a column"));
                }
                entry.rows.replace(count).is_some()
            }
            Kind::Column => {
                if column.is_empty() {
                    return Err(at(row, "a column measure has no column"));
                }
                entry
                    .columns
                    .entry(column.to_owned())
                    .or_default()
                    .insert(measure.to_owned(), count)
                    .is_some()
            }
            Kind::Key => {
                let key: Vec<KeyColumn> = serde_json::from_str(column)
                    .ok()
                    .map(|k: Vec<KeyColumn>| {
                        k.into_iter()
                            .map(|c| KeyColumn {
                                name: physical_name(&c.name).to_owned(),
                                lopnr: c.lopnr,
                            })
                            .collect()
                    })
                    .filter(|k: &Vec<KeyColumn>| {
                        !k.is_empty() && k.iter().all(|c| !c.name.is_empty())
                    })
                    .ok_or_else(|| at(row, "key identity is not a JSON array of {name, lopnr}"))?;
                // Each key has both counts; u64::MAX marks the one not read yet.
                let counts = entry.keys.entry(key).or_insert((u64::MAX, u64::MAX));
                let slot = if measure == "duplicate_rows" {
                    &mut counts.0
                } else {
                    &mut counts.1
                };
                std::mem::replace(slot, count) != u64::MAX
            }
        };
        if repeated {
            return Err(at(row, "repeated measure"));
        }
    }
    if let Some(done) = &current {
        finish(&objects[done])?;
    }
    Ok(Census {
        delivery: field("delivery")?,
        database: field("database")?,
        storage_export_sha256: sha,
        objects,
    })
}

/// An ok object has `rows`, and each key both its counts.
fn finish(object: &Object) -> Result<(), ReadError> {
    if object.ok
        && (object.rows.is_none()
            || object
                .keys
                .values()
                .any(|(d, n)| *d == u64::MAX || *n == u64::MAX))
    {
        return Err(at(object.row, "an object lacks rows or a key count"));
    }
    Ok(())
}
