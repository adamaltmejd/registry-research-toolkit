//! Structure: each schema file is readable Parquet within the size caps, whose
//! columns are the schema's less the gate-written counts, in its order, each of
//! an accepted type.
//!
//! Each file is opened once, never through a link, and read into memory; it is
//! decoded from those bytes, so what is checked is what the rewrite writes. The
//! author's embedded Arrow schema (`ARROW:schema`) is ignored: column types come
//! from the Parquet types alone.

use std::cell::Cell;
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Read as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::sync::Once;

use arrow_array::{ArrayRef, new_empty_array};
use arrow_schema::{DataType, Schema as ArrowSchema};
use bytes::Bytes;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};

use crate::export::{FileSize, Sizes};
use crate::{Code, ColumnType, File, Finding, Policy, Refusal, Schema};

/// A data file's size caps: its bytes (a staging file and its rewrite) and its
/// rows. The policy sets them (`max_file_bytes`, `max_rows`), each at most its
/// [`Caps::CEILING`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Caps {
    pub bytes: u64,
    pub rows: u64,
}

impl Caps {
    /// A policy's caps where it sets none (maintainer, 2026-11-04).
    pub const DEFAULT: Caps = Caps {
        bytes: 8 * 1024 * 1024,
        rows: 100_000,
    };
    /// The most a policy may set, and the caps a sealed export is read back
    /// under, whatever policy wrote it (maintainer, 2026-12-15). The bytes are
    /// the decoded bound's.
    pub const CEILING: Caps = Caps {
        bytes: MAX_DECODED_BYTES as u64,
        rows: 1_000_000,
    };
}

/// The most decoded Arrow memory a staging file may take. Not a disclosure
/// rule: it stops a few compressed values expanding without bound, where the
/// row cap does not (one huge string repeated). simplify: it counts finished
/// batches only; the decoder's page buffers (sized by the page header, up to
/// 2 GiB a page) are not counted, and bounding them needs the decoder's help.
pub const MAX_DECODED_BYTES: usize = 64 * 1024 * 1024;

/// A schema file as decoded: its spec and one array per staged column (the
/// spec's columns less the gate-written counts), in the spec's order. Only the
/// arrays are kept, never the decoder's Arrow schema (which can carry the
/// author's file metadata): the rewrite builds its own.
#[derive(Debug)]
pub(crate) struct Candidate {
    pub spec: File,
    pub columns: Vec<ArrayRef>,
    /// Where the file names `cells`: per row, what its support cells tell.
    pub cells: Option<Vec<crate::cells::RowCells>>,
}

impl Candidate {
    /// The staged column named `name`; the structure check found it.
    pub(crate) fn array(&self, name: &str) -> &ArrayRef {
        let at = self
            .spec
            .columns
            .iter()
            .filter(|c| c.role.is_staged())
            .position(|c| c.name == name)
            .expect("a staged column");
        &self.columns[at]
    }

    /// The number of rows.
    pub(crate) fn rows(&self) -> usize {
        self.columns.first().map_or(0, |a| a.len())
    }
}

/// What reading a staging file gave.
pub(crate) enum Outcome<T> {
    Ok(T),
    TooLarge,
    Unreadable,
}

fn accepts(ty: ColumnType, data_type: &DataType) -> bool {
    match ty {
        // Width is not a disclosure concern, and R writes int32.
        ColumnType::Integer => matches!(data_type, DataType::Int32 | DataType::Int64),
        ColumnType::Double => *data_type == DataType::Float64,
        ColumnType::String => *data_type == DataType::Utf8,
        ColumnType::Boolean => *data_type == DataType::Boolean,
        ColumnType::Date => *data_type == DataType::Date32,
    }
}

#[cfg(unix)]
fn open(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    // A link swapped in after the inventory fails to open; a FIFO opens
    // without waiting for a writer and is then refused as not a regular file.
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
}

#[cfg(not(unix))]
fn open(path: &Path) -> std::io::Result<std::fs::File> {
    OpenOptions::new().read(true).open(path)
}

/// The largest receipt or review the gate writes or reads back. They list row
/// numbers (suppressions, flags, new rows), so they grow past the data files' cap:
/// 100,000 rows with every cell of a few columns suppressed is over 8 MiB.
/// simplify: one fixed cap, about 4 million row entries; a schema with that many
/// suppressible cells per file gets `too_large` on its receipt, and the cap moves
/// if a project needs it.
pub const MAX_RECORD_BYTES: u64 = 64 * 1024 * 1024;

/// A staging or export data file's bytes ([`read_capped`] under the byte cap).
pub(crate) fn read(path: &Path, caps: Caps) -> Outcome<Vec<u8>> {
    read_capped(path, caps.bytes)
}

/// A receipt's or review's bytes ([`read_capped`] under the record cap).
pub(crate) fn read_record(path: &Path) -> Outcome<Vec<u8>> {
    read_capped(path, MAX_RECORD_BYTES)
}

/// The file's bytes, read once from one handle checked to be a regular file,
/// and never more than the cap plus one byte.
fn read_capped(path: &Path, cap: u64) -> Outcome<Vec<u8>> {
    let Ok(file) = open(path) else {
        return Outcome::Unreadable;
    };
    if !file.metadata().is_ok_and(|m| m.is_file()) {
        return Outcome::Unreadable;
    }
    let mut bytes = Vec::new();
    if file.take(cap + 1).read_to_end(&mut bytes).is_err() {
        return Outcome::Unreadable;
    }
    if bytes.len() as u64 > cap {
        Outcome::TooLarge
    } else {
        Outcome::Ok(bytes)
    }
}

thread_local! {
    static DECODING: Cell<bool> = const { Cell::new(false) };
}

/// The default panic hook prints the message before `catch_unwind` sees it,
/// and a decoder message can quote an author's name or value. This hook stays
/// silent for panics while this thread decodes and defers to the previous hook
/// for every other panic.
fn quiet_decoder_panics() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if !DECODING.with(Cell::get) {
                previous(info);
            }
        }));
    });
}

/// Decodes one schema file under `caps`, or gives its findings. In order: the
/// footer's row counts against the row cap, the columns against the schema (so a column
/// that would be refused, a nested one say, is never decoded), then the rows,
/// counted again and with their decoded size summed as they come. Anything that
/// is not readable Parquet, a decoder panic included, is `unreadable`, with no
/// error text kept.
pub(crate) fn decode(spec: &File, bytes: Bytes, caps: Caps) -> Result<Vec<ArrayRef>, Vec<Finding>> {
    decode_counted(spec, bytes, caps).1
}

/// [`decode`], with the rows the footer declares where it was read.
fn decode_counted(
    spec: &File,
    bytes: Bytes,
    caps: Caps,
) -> (Option<u64>, Result<Vec<ArrayRef>, Vec<Finding>>) {
    let file = spec.name.as_str();
    let refuse = |rule| Err(vec![Finding::file(rule, file)]);
    let mut declared = None;
    quiet_decoder_panics();
    DECODING.with(|d| d.set(true));
    let decoded = catch_unwind(AssertUnwindSafe(|| {
        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let Ok(builder) = ParquetRecordBatchReaderBuilder::try_new_with_options(bytes, options)
        else {
            return refuse("unreadable");
        };
        let metadata = builder.metadata();
        declared = u64::try_from(metadata.file_metadata().num_rows()).ok();
        let within = |n: i64| u64::try_from(n).is_ok_and(|n| n <= caps.rows);
        // Each group checked and the sum without wrapping, so declared counts
        // cannot overflow back under the cap.
        let grouped = metadata.row_groups().iter().try_fold(0_i64, |sum, group| {
            let n = group.num_rows();
            within(n).then(|| sum.checked_add(n)).flatten()
        });
        if !within(metadata.file_metadata().num_rows()) || !grouped.is_some_and(within) {
            return refuse("too_large");
        }
        let mut findings = Vec::new();
        check_file(spec, builder.schema(), &mut findings);
        if !findings.is_empty() {
            return Err(findings);
        }
        let schema = builder.schema().clone();
        let Ok(reader) = builder.build() else {
            return refuse("unreadable");
        };
        let mut batches = Vec::new();
        let (mut rows, mut size) = (0, 0);
        for batch in reader {
            let Ok(batch) = batch else {
                return refuse("unreadable");
            };
            rows += batch.num_rows();
            size += batch.get_array_memory_size();
            if rows as u64 > caps.rows || size > MAX_DECODED_BYTES {
                return refuse("too_large");
            }
            batches.push(batch);
        }
        // One array per spec column, taken by index: the columns matched the
        // spec's names in order above, so index i is spec column i.
        (0..spec.columns.len())
            .map(|i| {
                let parts: Vec<_> = batches.iter().map(|b| b.column(i).as_ref()).collect();
                if parts.is_empty() {
                    Ok(new_empty_array(schema.field(i).data_type()))
                } else {
                    arrow_select::concat::concat(&parts)
                }
            })
            .collect::<Result<_, _>>()
            .or_else(|_| refuse("unreadable"))
    }));
    DECODING.with(|d| d.set(false));
    (declared, decoded.unwrap_or_else(|_| refuse("unreadable")))
}

fn check_file(spec: &File, schema: &ArrowSchema, findings: &mut Vec<Finding>) {
    let file = spec.name.as_str();
    let want: Vec<&str> = spec.columns.iter().map(|c| c.name.as_str()).collect();
    let have: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    for col in &want {
        if !have.contains(col) {
            findings.push(Finding::column("missing_column", file, col));
        }
    }
    for (i, col) in have.iter().enumerate() {
        if !want.contains(col) {
            findings.push(Finding::position("extra_column", Some(file), i + 1));
        }
    }
    let same_set = want.iter().all(|c| have.contains(c)) && have.iter().all(|c| want.contains(c));
    if same_set && want != have {
        findings.push(Finding::file("column_order", file));
    }
    for col in &spec.columns {
        // The first column of that name; a duplicate already refused above.
        if let Some(field) = schema.fields().iter().find(|f| f.name() == &col.name)
            && !accepts(col.ty, field.data_type())
        {
            findings.push(Finding::column("column_type", file, &col.name));
        }
    }
}

/// Structure over each schema file in staging: its decoding under the policy's
/// caps, then the value rules on the files that decode (`rules`), all findings
/// together. Each file's staged size and declared rows go in `sizes`.
pub(crate) fn check(
    staging: &Path,
    schema: &Schema,
    policy: &Policy,
    sizes: &mut Sizes,
) -> Result<Vec<Candidate>, Refusal> {
    let caps = policy.caps();
    let mut findings = Vec::new();
    let mut candidates = Vec::new();
    for spec in &schema.files {
        let path = staging.join(&spec.name);
        // A stat beside the capped read: the report's size, never the check's.
        let staged_bytes = std::fs::symlink_metadata(&path).ok().map(|m| m.len());
        let (rows, decoded) = match read(&path, caps) {
            Outcome::Ok(bytes) => decode_counted(&spec.staged(), Bytes::from(bytes), caps),
            Outcome::TooLarge => (None, Err(vec![Finding::file("too_large", &spec.name)])),
            Outcome::Unreadable => (None, Err(vec![Finding::file("unreadable", &spec.name)])),
        };
        sizes.files.push(FileSize {
            file: spec.name.clone(),
            staged_bytes,
            rows,
            written_bytes: None,
        });
        match decoded {
            Ok(columns) => candidates.push(Candidate {
                spec: spec.clone(),
                columns,
                cells: None,
            }),
            Err(file_findings) => findings.extend(file_findings),
        }
    }
    findings.extend(crate::rules::check(&candidates, policy));
    let (cells, joined) = crate::cells::join(schema, &candidates, policy.min_cell_count);
    findings.extend(joined);
    for (cand, cells) in candidates.iter_mut().zip(cells) {
        cand.cells = cells;
    }
    if findings.is_empty() {
        Ok(candidates)
    } else {
        Err(Refusal {
            code: Code::Structure,
            findings,
        })
    }
}

/// A sealed export's entries, each read once as staging files are (never
/// through a link; a data file under the ceiling's byte cap, since any policy
/// may have written it, and the receipt under the record cap), or `None` unless
/// `folder` is a real folder holding exactly `names`, all regular files.
pub(crate) fn read_folder(
    folder: &Path,
    names: &[&str],
) -> Option<HashMap<String, Outcome<Vec<u8>>>> {
    if !std::fs::symlink_metadata(folder).ok()?.is_dir() {
        return None;
    }
    let mut files = HashMap::new();
    for entry in std::fs::read_dir(folder).ok()? {
        let entry = entry.ok()?;
        let name = entry.file_name().into_string().ok()?;
        if !entry.file_type().ok()?.is_file() || !names.contains(&name.as_str()) {
            return None;
        }
        let path = folder.join(&name);
        let bytes = if name == crate::RECEIPT {
            read_record(&path)
        } else {
            read(&path, Caps::CEILING)
        };
        files.insert(name, bytes);
    }
    (files.len() == names.len()).then_some(files)
}
