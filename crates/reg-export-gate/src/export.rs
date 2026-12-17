//! The paths, clearing a prior export, the rewrite, the receipt and the report
//! (`reg_export_gate/DESIGN.md`, "The export is a rewrite" and "Receipt").

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use serde::Serialize;
use serde_json::Value;

use reg_core::sha256_hex;

use crate::disclosure::{Published, Suppressed};
use crate::structure::MAX_RECORD_BYTES;
use crate::{Caps, Code, ColumnType, Finding, Policy, RECEIPT, Refusal, Schema, Source, VERSION};

pub(crate) const RECEIPT_FORMAT: &str = "reg-export-gate/receipt";
/// The receipt format this gate writes, and the only one a baseline verifies under.
pub(crate) const RECEIPT_VERSION: u64 = 4;
const REPORT: &str = "export_gate_report.json";
pub(crate) const REVIEW: &str = "export_gate_review.json";
const DIAGNOSTICS: &str = ".diagnostics";
/// The rows per row group the gate writes, as the R gate does.
const ROW_GROUP_ROWS: usize = 1_048_576;

fn setup(rule: &'static str) -> Refusal {
    Refusal::setup(Finding::rule(rule))
}

/// The folder `output` sits in; a bare name sits in the current folder.
pub(crate) fn parent(output: &Path) -> PathBuf {
    match output.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => PathBuf::from("."),
    }
}

/// A path's identity on disk: device and inode, so two spellings of one folder
/// (case or Unicode form on a case-insensitive volume, a link) compare equal.
#[cfg(unix)]
fn identity(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
}

#[cfg(not(unix))]
fn identity(path: &Path) -> Option<PathBuf> {
    path.canonicalize().ok()
}

/// Whether `inner` (a resolved path) or a folder it is in is `outer`.
pub(crate) fn inside(inner: &Path, outer: &Path) -> bool {
    let Some(outer) = identity(outer) else {
        return false;
    };
    inner
        .ancestors()
        .any(|a| identity(a).as_ref() == Some(&outer))
}

/// Whether staging `s` (resolved), the output and the diagnostics
/// folder beside the output are apart: none is another of them or inside one.
/// Compared by identity on disk, and the output's name also case-blind against
/// `.diagnostics`, which may not exist yet. `None` if the output's folder
/// cannot be resolved or the output has no name.
fn apart(s: &Path, output: &Path) -> Option<bool> {
    let parent = parent(output).canonicalize().ok()?;
    let name = output.file_name()?;
    let o = parent.join(name);
    let o = if o.exists() {
        o.canonicalize().ok()?
    } else {
        o
    };
    let d = parent.join(DIAGNOSTICS);
    let same = identity(&o).is_some_and(|o| identity(&d) == Some(o));
    // The parent too: an output that is a link inside staging resolves out of
    // it, but the diagnostics folder would still be created in staging.
    let overlap = inside(&parent, s) || inside(&o, s) || inside(s, &o) || inside(s, &d);
    Some(!(name.eq_ignore_ascii_case(DIAGNOSTICS) || same || overlap))
}

/// `apart`, then again once the diagnostics folder exists (created here if
/// the first check passes): only then can identity see an output whose name
/// the volume folds to `.diagnostics` (another case or Unicode form).
fn apart_settled(staging: &Path, output: &Path) -> Option<bool> {
    if apart(staging, output)? {
        let _ = std::fs::create_dir(parent(output).canonicalize().ok()?.join(DIAGNOSTICS));
        apart(staging, output)
    } else {
        Some(false)
    }
}

/// Staging exists, the output's folder exists, and staging, the output and the
/// diagnostics folder beside it are apart, so nothing the gate clears or the
/// report it writes can land in staging, and the report never in the export.
pub(crate) fn check_paths(staging: &Path, output: &Path) -> Result<(), Refusal> {
    if !staging.is_dir() {
        return Err(setup("staging_missing"));
    }
    if !parent(output).is_dir() || output.file_name().is_none() {
        return Err(setup("output_parent_missing"));
    }
    let s = staging
        .canonicalize()
        .map_err(|_| setup("internal_error"))?;
    match apart_settled(&s, output) {
        Some(true) => Ok(()),
        Some(false) => Err(setup("paths_overlap")),
        None => Err(setup("internal_error")),
    }
}

/// Writes a new file, never through a link and never over an existing one: a
/// name planted in a folder the pipeline can write cannot redirect the write.
fn write_new(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    options.open(path)?.write_all(bytes)
}

/// The data file names a gate receipt lists, or `None` if `path` is not one.
fn receipt_files(path: &Path) -> Option<Vec<String>> {
    // Opened as staging files are: never through a link, never blocking.
    let crate::structure::Outcome::Ok(bytes) = crate::structure::read_record(path) else {
        return None;
    };
    let doc: Value = serde_json::from_slice(&bytes).ok()?;
    if doc.get("format").and_then(Value::as_str) != Some(RECEIPT_FORMAT) {
        return None;
    }
    let files = doc.get("files")?.as_array()?;
    if files.is_empty() {
        return None;
    }
    files
        .iter()
        .map(|f| {
            let name = f.get("name")?.as_str()?;
            crate::schema::is_file_name(name).then(|| name.to_owned())
        })
        .collect()
}

/// Removes the prior export in `output`, or an empty folder there, before
/// anything is checked, so a refused run never leaves an old export looking
/// current. A prior export is a gate receipt and only files it lists, all
/// regular files; the gate deletes exactly those. Anything else is not the
/// gate's to delete: `output_not_gate_export`, with nothing deleted.
pub(crate) fn clear_output(output: &Path) -> Result<(), Refusal> {
    let Ok(meta) = std::fs::symlink_metadata(output) else {
        return Ok(());
    };
    if !meta.is_dir() {
        return Err(setup("output_not_gate_export"));
    }
    let listing = || -> Result<Vec<(String, bool)>, Refusal> {
        let mut entries = Vec::new();
        for entry in std::fs::read_dir(output).map_err(|_| setup("internal_error"))? {
            let entry = entry.map_err(|_| setup("internal_error"))?;
            let regular = entry.file_type().is_ok_and(|t| t.is_file());
            // A name that is not UTF-8 is never one a receipt lists.
            let name = entry.file_name().into_string().unwrap_or_default();
            entries.push((name, regular));
        }
        Ok(entries)
    };
    let present = listing()?;
    if !present.is_empty() {
        let receipt_regular = present.iter().any(|(n, r)| n == RECEIPT && *r);
        let listed = receipt_regular
            .then(|| receipt_files(&output.join(RECEIPT)))
            .flatten();
        let ours = listed.is_some_and(|listed| {
            present
                .iter()
                .all(|(n, r)| *r && (n == RECEIPT || listed.contains(n)))
        });
        if !ours {
            return Err(setup("output_not_gate_export"));
        }
        for (name, _) in &present {
            // A file that will not go is caught by the listing below.
            let _ = std::fs::remove_file(output.join(name));
        }
        if !listing()?.is_empty() {
            return Err(setup("output_not_removable"));
        }
    }
    std::fs::remove_dir(output).map_err(|_| setup("output_not_removable"))
}

/// The one Arrow type the gate writes each schema type as.
fn export_type(ty: ColumnType) -> DataType {
    match ty {
        ColumnType::Integer => DataType::Int64,
        ColumnType::Double => DataType::Float64,
        ColumnType::String => DataType::Utf8,
        ColumnType::Boolean => DataType::Boolean,
        ColumnType::Date => DataType::Date32,
    }
}

/// Every option that affects the bytes, pinned, so the same data writes the
/// same bytes under one gate version whatever file it came from.
fn writer_properties() -> WriterProperties {
    WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::UNCOMPRESSED)
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::None)
        .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
        .set_created_by(format!("reg-export-gate {VERSION}"))
        .build()
}

/// A published table written afresh: a new Arrow schema of the export types in
/// the spec's order, with no key-value metadata (not even `ARROW:schema`), so
/// nothing of the author's file but its values reaches the export. The
/// check-only and review-flag columns were dropped when the gate published the
/// file, so the true figures and cell keys never reach a written file.
fn rewrite(file: &Published) -> Option<Vec<u8>> {
    let fields: Vec<Field> = file
        .spec
        .columns
        .iter()
        .map(|col| Field::new(&col.name, export_type(col.ty), true))
        .collect();
    let schema = Arc::new(ArrowSchema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), file.columns.clone()).ok()?;
    let options = ArrowWriterOptions::new()
        .with_properties(writer_properties())
        .with_skip_arrow_metadata(true);
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new_with_options(&mut bytes, schema, options).ok()?;
    writer.write(&batch).ok()?;
    writer.close().ok()?;
    Some(bytes)
}

#[derive(Serialize)]
struct Gate {
    implementation: &'static str,
    version: &'static str,
}

#[derive(Serialize)]
struct Pinned<'a> {
    name: &'a str,
    version: i32,
    sha256: &'a str,
}

#[derive(Serialize)]
struct Written<'a> {
    name: &'a str,
    sha256: String,
    suppressed: &'a [Suppressed],
}

/// Fields in the format's order; no timestamp, so a rerun over the same data
/// writes the same receipt.
#[derive(Serialize)]
struct Receipt<'a> {
    format: &'static str,
    format_version: u64,
    gate: Gate,
    schema: Pinned<'a>,
    policy: Pinned<'a>,
    source: &'a Source,
    files: Vec<Written<'a>>,
}

pub(crate) fn json_bytes<T: Serialize>(value: &T) -> Vec<u8> {
    let mut bytes = serde_json::to_vec_pretty(value).expect("serializable");
    bytes.push(b'\n');
    bytes
}

/// The export's files, as written: each published table, in schema order,
/// then `receipt.json` with each file's hash and the gate's suppressions. The
/// same staging gives the same bytes under one gate version. A rewritten file
/// over the policy's byte cap is `too_large` (structure): the gate writes
/// uncompressed, so a compressed staging file under the cap can grow past it.
/// So is one the gate cannot read back as its review does (under the ceiling and
/// the decoded bound): a rewrite widens `int32` to `int64`, and a null costs
/// its full width decoded, so a file within the byte cap can decode past the
/// bound. Each rewrite's size goes in `sizes`, refused or not.
pub(crate) fn rewritten(
    schema: &Schema,
    policy: &Policy,
    source: &Source,
    published: &[Published],
    sizes: &mut Sizes,
) -> Result<Vec<(String, Vec<u8>)>, Refusal> {
    let mut out = Vec::new();
    let mut files = Vec::new();
    let mut too_large = Vec::new();
    for file in published {
        let bytes = rewrite(file).ok_or_else(|| setup("internal_error"))?;
        sizes.written(&file.spec.name, bytes.len() as u64);
        if bytes.len() as u64 > policy.caps().bytes || !reads_back(file, &bytes)? {
            too_large.push(Finding::file("too_large", &file.spec.name));
        }
        files.push(Written {
            name: &file.spec.name,
            sha256: sha256_hex(&bytes),
            suppressed: &file.suppressed,
        });
        out.push((file.spec.name.clone(), bytes));
    }
    if !too_large.is_empty() {
        return Err(Refusal {
            code: Code::Structure,
            findings: too_large,
        });
    }
    let receipt = Receipt {
        format: RECEIPT_FORMAT,
        format_version: RECEIPT_VERSION,
        gate: Gate {
            implementation: "rust",
            version: VERSION,
        },
        schema: Pinned {
            name: &schema.name,
            version: schema.version,
            sha256: &schema.sha256,
        },
        policy: Pinned {
            name: &policy.name,
            version: policy.version,
            sha256: &policy.sha256,
        },
        source,
        files,
    };
    let receipt = json_bytes(&receipt);
    // So a receipt the gate writes is one it, and the runner, can read back.
    if receipt.len() as u64 > MAX_RECORD_BYTES {
        return Err(Refusal {
            code: Code::Structure,
            findings: vec![Finding::file("too_large", RECEIPT)],
        });
    }
    out.push((RECEIPT.to_owned(), receipt));
    Ok(out)
}

/// Whether `bytes`, the rewrite of `file`, decode as the review decodes an
/// export. Only `too_large` is an answer; any other failure to read the
/// gate's own write is `internal_error`.
fn reads_back(file: &Published, bytes: &[u8]) -> Result<bool, Refusal> {
    let spec = file.spec.published();
    match crate::structure::decode(&spec, Bytes::copy_from_slice(bytes), Caps::CEILING) {
        Ok(_) => Ok(true),
        Err(findings) if findings.iter().all(|f| f.rule == "too_large") => Ok(false),
        Err(_) => Err(setup("internal_error")),
    }
}

/// Writes `files` into a new folder beside `target`, then renames it to
/// `target`: the files appear together or not at all. On any failure the new
/// folder is removed whole.
pub(crate) fn place(target: &Path, files: &[(String, Vec<u8>)]) -> Result<(), Refusal> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let fresh = parent(target).join(format!(".export-gate-{}-{nanos}", std::process::id()));
    std::fs::create_dir(&fresh).map_err(|_| setup("export_not_writable"))?;
    let written = (|| {
        for (name, bytes) in files {
            write_new(&fresh.join(name), bytes).map_err(|_| setup("export_not_writable"))?;
        }
        std::fs::rename(&fresh, target).map_err(|_| setup("move_failed"))
    })();
    if written.is_err() {
        let _ = std::fs::remove_dir_all(&fresh);
    }
    written
}

/// The caps in effect, as the report names them.
#[derive(Serialize)]
struct ReportCaps {
    max_file_bytes: u64,
    max_rows: u64,
}

/// One schema file's sizes in the report: sizes and a row count, never a value.
#[derive(Debug, Serialize)]
pub(crate) struct FileSize {
    pub file: String,
    /// The staged file's size on disk.
    pub staged_bytes: Option<u64>,
    /// The footer's declared rows; `None` if the footer was not read.
    pub rows: Option<u64>,
    /// The rewrite's size; `None` unless the run reached the rewrite.
    pub written_bytes: Option<u64>,
}

/// What the report says of the files' sizes, filled in as the steps reach them
/// (`reg_export_gate/DESIGN.md`, "Receipt"): the caps once the policy loads,
/// each schema file's staged size and rows once structure reads it, its
/// rewrite's size once written.
#[derive(Debug, Default)]
pub(crate) struct Sizes {
    pub caps: Option<Caps>,
    pub files: Vec<FileSize>,
}

impl Sizes {
    fn written(&mut self, file: &str, bytes: u64) {
        if let Some(f) = self.files.iter_mut().find(|f| f.file == file) {
            f.written_bytes = Some(bytes);
        }
    }
}

#[derive(Serialize)]
struct ReportFinding<'a> {
    file: Option<&'a str>,
    column: Option<&'a str>,
    position: Option<usize>,
    rule: &'a str,
}

#[derive(Serialize)]
struct Report<'a> {
    gate_version: &'static str,
    result: &'static str,
    code: Option<&'static str>,
    findings: Vec<ReportFinding<'a>>,
    caps: Option<ReportCaps>,
    files: &'a [FileSize],
}

/// Writes `.diagnostics/export_gate_report.json` beside `output`, never into
/// it, and `export_gate_review.json` beside it when there is a review (a
/// pass), with the sizes the run reached. Best effort: a report that cannot be
/// written does not change the result. Each is written only where it cannot
/// touch staging, the export (the paths check's rule, applied again since that
/// check may be what refused), into a real folder, as a new file: a planted link or
/// hard link named like the report is unlinked, never written through.
pub(crate) fn write_report(
    staging: &Path,
    output: &Path,
    refusal: Option<&Refusal>,
    sizes: &Sizes,
    review: Option<&[u8]>,
) {
    // Only beside a staging folder that resolves: a path that does not (absent,
    // a dangling link) could come to name the diagnostics folder once it is
    // created, and the report would land in staging.
    let Ok(staging) = staging.canonicalize() else {
        return;
    };
    let Ok(dir) = parent(output).canonicalize().map(|p| p.join(DIAGNOSTICS)) else {
        return;
    };
    if apart_settled(&staging, output) != Some(true) {
        return;
    }
    let report = Report {
        gate_version: VERSION,
        result: if refusal.is_some() { "refused" } else { "pass" },
        code: refusal.map(|r| r.code.as_str()),
        findings: refusal.map_or_default(|r| {
            r.findings
                .iter()
                .map(|f| ReportFinding {
                    file: f.file.as_deref(),
                    column: f.column.as_deref(),
                    position: f.position,
                    rule: f.rule,
                })
                .collect()
        }),
        caps: sizes.caps.map(|c| ReportCaps {
            max_file_bytes: c.bytes,
            max_rows: c.rows,
        }),
        files: &sizes.files,
    };
    if !std::fs::symlink_metadata(&dir).is_ok_and(|m| m.is_dir()) {
        return;
    }
    let path = dir.join(REPORT);
    let _ = std::fs::remove_file(&path);
    let _ = write_new(&path, &json_bytes(&report));
    // The review of this pass, and no other run's: removed first, as the report.
    let path = dir.join(REVIEW);
    let _ = std::fs::remove_file(&path);
    if let Some(review) = review {
        let _ = write_new(&path, review);
    }
}
