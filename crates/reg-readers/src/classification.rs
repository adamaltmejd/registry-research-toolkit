//! Classification CSVs: one code list per file, read as a value set named by the
//! file's stem. The header names of the code, label and parent columns come from
//! `curation/readers/classification-csv.toml`; other columns are not read in A
//! (item validity waits for classification versions, milestone B).

use std::path::Path;

use reg_frame::{Frame, Item, Locator, Record, ValueSet};
use serde::Deserialize;

use crate::{ReadError, ReadOutput, error, names_in, nonblank};

/// `curation/readers/classification-csv.toml`: accepted header names per column.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub code: Vec<String>,
    pub label: Vec<String>,
    pub parent: Vec<String>,
}

/// Read every `*.csv` directly in `rel` (relative to the inputs root), in name order.
///
/// # Errors
/// An unreadable directory or file, or a file with no recognised code column.
pub fn read(root: &Path, rel: &str, config: &Config) -> Result<ReadOutput, ReadError> {
    let names = names_in(root, rel, "csv")?;
    let mut out = ReadOutput::default();
    let mut records = Vec::new();
    let mut orphaned = 0;
    for name in names {
        let path = format!("{rel}/{name}");
        let mut reader =
            csv::Reader::from_path(root.join(&path)).map_err(|e| error(&path, e.to_string()))?;
        let headers = reader.headers().map_err(|e| error(&path, e.to_string()))?;
        let find = |names: &[String]| headers.iter().position(|h| names.iter().any(|n| n == h));
        let code = find(&config.code)
            .ok_or_else(|| error(&path, "no code column (see classification-csv.toml)"))?;
        let label = find(&config.label);
        let parent = find(&config.parent);
        let mut items = Vec::new();
        for record in reader.records() {
            let record = record.map_err(|e| error(&path, e.to_string()))?;
            let cell = |i: Option<usize>| i.and_then(|i| record.get(i)).and_then(nonblank);
            let Some(code) = cell(Some(code)) else {
                continue;
            };
            items.push(Item {
                code,
                label: cell(label),
                parent: cell(parent),
            });
        }
        let stem = name.trim_end_matches(".csv").to_owned();
        let locator = Locator {
            input: path.clone(),
            at: String::new(),
        };
        let (set, dropped) = ValueSet::counted(items, Some(stem), locator);
        orphaned += dropped;
        records.push(Record::ValueSet(set));
        out.files.push(path);
    }
    if orphaned > 0 {
        out.warnings.push(format!(
            "{rel}: {orphaned} items name a parent the list does not hold (dropped)"
        ));
    }
    out.frame = Frame::new(records);
    Ok(out)
}
