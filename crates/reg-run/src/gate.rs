//! The gate step (DESIGN.md, "The gate"): `reg-export-gate check` as a child
//! process, never linked, and its exit status mapped to a run status; and
//! `check-config` before the job. Nothing is read from the gate's stdout; on a
//! refusal its report's findings are kept, checked against the pinned schema,
//! for the run page and the agent's status.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{self, Read as _};
use std::ops::RangeInclusive;
use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::backend::End;
use crate::fsx::utf8;
use crate::package::RECEIPT;
use crate::status::{Refusal, Status};

/// The gate's own time limit: it reads at most a few files of at most 64 MiB.
pub const TIMEOUT: Duration = Duration::from_secs(3600);

/// The paths of one gate run. `output` is the gate folder's `export/`; the gate
/// writes `.diagnostics/` beside it.
pub struct Check<'a> {
    pub gate: &'a Path,
    pub staging: &'a Path,
    pub output: &'a Path,
    pub schema: &'a Path,
    pub policy: &'a Path,
    /// The commit the run checked out, which the gate records in its receipt.
    pub source: &'a str,
}

/// The check's command line.
///
/// # Errors
/// When a path is not UTF-8.
pub fn argv(c: &Check<'_>) -> io::Result<Vec<String>> {
    Ok(vec![
        utf8(c.gate)?,
        "check".into(),
        "--staging".into(),
        utf8(c.staging)?,
        "--output".into(),
        utf8(c.output)?,
        "--schema".into(),
        utf8(c.schema)?,
        "--policy".into(),
        utf8(c.policy)?,
        "--source".into(),
        c.source.to_owned(),
    ])
}

/// `check-config`'s time limit: it loads two small files.
pub const CONFIG_TIMEOUT: Duration = Duration::from_secs(10);

/// `check-config`'s command line: whether the gate loads `schema` and `policy`,
/// before a job runs under them.
///
/// # Errors
/// When a path is not UTF-8.
pub fn config_argv(gate: &Path, schema: &Path, policy: &Path) -> io::Result<Vec<String>> {
    Ok(vec![
        utf8(gate)?,
        "check-config".into(),
        "--schema".into(),
        utf8(schema)?,
        "--policy".into(),
        utf8(policy)?,
    ])
}

/// The status for the gate's end: a pass awaits review, a refusal names its
/// category, and a usage error (the runner's own call), any other code or a
/// signal is the runner's error.
#[must_use]
pub fn status_for(end: End) -> Status {
    match end {
        End::Exited { code: 0 } => Status::AwaitingReview,
        End::Exited { code: 10 } => Status::GateRefused(Refusal::Setup),
        End::Exited { code: 11 } => Status::GateRefused(Refusal::Inventory),
        End::Exited { code: 12 } => Status::GateRefused(Refusal::Structure),
        End::Exited { code: 13 } => Status::GateRefused(Refusal::Disclosure),
        End::Exited { code: 14 } => Status::GateRefused(Refusal::Backstop),
        End::Cancelled => Status::Cancelled,
        End::Exited { .. } | End::Signalled { .. } | End::Timeout => Status::RunnerError,
    }
}

/// The exit codes by which a job says it completed, and those by which it says it
/// stopped, where the server config names them (DESIGN.md, "Job messages").
pub const COMPLETED: RangeInclusive<i32> = 10..=19;
pub const STOPPED: RangeInclusive<i32> = 20..=29;

/// The message the project's `messages` (by exit code; the config holds only codes
/// in [`COMPLETED`] and [`STOPPED`]) name for the job's end.
#[must_use]
pub fn message(end: End, messages: &BTreeMap<String, String>) -> Option<&str> {
    match end {
        End::Exited { code } => messages.get(&code.to_string()).map(String::as_str),
        _ => None,
    }
}

/// The final status for the job's end, or `None` when it succeeded: exit 0, or a
/// [`COMPLETED`] code the project's `messages` list.
#[must_use]
pub fn job_status(end: End, messages: &BTreeMap<String, String>) -> Option<Status> {
    match end {
        End::Exited { code: 0 } => None,
        End::Exited { code } if COMPLETED.contains(&code) && message(end, messages).is_some() => {
            None
        }
        End::Exited { .. } | End::Signalled { .. } => Some(Status::CodeError),
        End::Timeout => Some(Status::Timeout),
        End::Cancelled => Some(Status::Cancelled),
    }
}

/// The gate's diagnostics folder in a gate folder, and its report there.
const DIAGNOSTICS: &str = ".diagnostics";
const REPORT: &str = "export_gate_report.json";
/// The largest report read: far above any schema's findings.
const MAX_REPORT_BYTES: u64 = 1 << 20;
/// The most findings relayed. `simplify:` the rest are dropped unsaid; count them if
/// a refusal ever lists more.
pub const MAX_FINDINGS: usize = 100;
/// The cap finding, beside which the report's file sizes are relayed.
const TOO_LARGE: &str = "too_large";
/// The longest file or column name relayed.
const MAX_NAME: usize = 128;
/// The largest position relayed: a staged file's place in its folder or a column's
/// in its file, far above any real one.
const MAX_POSITION: u64 = 10_000;

/// One located finding of a refusal (DESIGN.md, "The gate"): the gate's rule, and
/// the file and column where the pinned schema declares them; a file or column it
/// does not declare is located only by its 1-based `position`. Never a value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Finding {
    pub rule: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<u64>,
}

/// A refusal's findings as the run keeps them, with the category they were relayed
/// for, which [`verify`] compares with the run's status.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Relayed {
    pub category: String,
    pub findings: Vec<Finding>,
    /// Beside a `too_large` finding, the report's sizes of the files the schema
    /// declares.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<FileSize>>,
}

/// One file's sizes from the gate's report, relayed beside a `too_large` finding so
/// the agent sees how far over the policy's caps it is: the staged file's bytes, its
/// rows, and the rewrite's bytes, each absent where the gate did not reach it.
/// Never a value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct FileSize {
    pub file: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staged_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub written_bytes: Option<u64>,
}

/// A finding as the gate's report gives it; any other field is left behind.
#[derive(Deserialize)]
struct ReportFinding {
    rule: String,
    file: Option<String>,
    column: Option<String>,
    position: Option<u64>,
}

/// The fields of the report the runner reads; the rest (the caps) it ignores.
#[derive(Deserialize)]
struct Report {
    gate_version: String,
    result: String,
    code: Option<String>,
    findings: Vec<ReportFinding>,
    #[serde(default)]
    files: Vec<ReportFile>,
}

/// A file's sizes as the gate's report gives them; any other field is left behind.
#[derive(Deserialize)]
pub(crate) struct ReportFile {
    pub(crate) file: String,
    /// Null when the gate could not stat the staged file.
    pub(crate) staged_bytes: Option<u64>,
    /// Null when the gate could not read the file's footer.
    pub(crate) rows: Option<u64>,
    /// Null unless the run reached the rewrite.
    pub(crate) written_bytes: Option<u64>,
}

/// The names a schema declares: each file's name and its columns' names.
struct Declared(Vec<(String, Vec<String>)>);

impl Declared {
    fn parse(schema: &[u8]) -> Option<Declared> {
        let schema: Value = serde_json::from_slice(schema).ok()?;
        let files = schema["files"].as_array()?;
        let name = |v: &Value| v["name"].as_str().map(str::to_owned);
        files
            .iter()
            .map(|f| {
                let columns: Option<Vec<String>> =
                    f["columns"].as_array()?.iter().map(name).collect();
                Some((name(f)?, columns?))
            })
            .collect::<Option<_>>()
            .map(Declared)
    }

    fn file(&self, file: &str) -> bool {
        file == RECEIPT || self.0.iter().any(|(f, _)| f == file)
    }

    fn column(&self, file: &str, column: &str) -> bool {
        self.0
            .iter()
            .any(|(f, columns)| f == file && columns.iter().any(|c| c == column))
    }

    /// Whether every name `f` holds is one this schema declares.
    fn holds(&self, f: &Finding) -> bool {
        match (&f.file, &f.column) {
            (None, None) => true,
            (Some(file), None) => self.file(file),
            (Some(file), Some(column)) => self.column(file, column),
            (None, Some(_)) => false,
        }
    }
}

/// The findings of a refusal in `category` from the gate's `report`, as the agent
/// may get them: `None` unless the report is the pinned gate `version`'s refusal in
/// that category with at least one finding, every rule a closed code. A file or
/// column `schema` does not declare loses its name (the gate never writes one: this
/// is the backstop), and at most [`MAX_FINDINGS`] are kept. Beside a `too_large`
/// finding come the report's sizes of the files `schema` declares; an undeclared
/// file's are dropped.
#[must_use]
pub fn relay(report: &[u8], schema: &[u8], version: &str, category: Refusal) -> Option<Relayed> {
    let report: Report = serde_json::from_slice(report).ok()?;
    if report.gate_version != version
        || report.result != "refused"
        || report.code.as_deref() != Some(category.as_str())
        || report.findings.is_empty()
        || !report.findings.iter().all(|f| closed_code(&f.rule))
    {
        return None;
    }
    let declared = Declared::parse(schema)?;
    let findings = report
        .findings
        .into_iter()
        .take(MAX_FINDINGS)
        .map(|f| {
            let file = f.file.filter(|file| declared.file(file));
            let column = match (&file, f.column) {
                (Some(file), Some(column)) if declared.column(file, &column) => Some(column),
                _ => None,
            };
            Finding {
                rule: f.rule,
                file,
                column,
                position: f.position,
            }
        })
        .collect::<Vec<_>>();
    let files = findings
        .iter()
        .any(|f| f.rule == TOO_LARGE)
        .then(|| {
            report
                .files
                .into_iter()
                .filter(|f| declared.file(&f.file))
                .take(MAX_FINDINGS)
                .map(|f| FileSize {
                    file: f.file,
                    staged_bytes: f.staged_bytes,
                    rows: f.rows,
                    written_bytes: f.written_bytes,
                })
                .collect::<Vec<_>>()
        })
        .filter(|files| !files.is_empty());
    (well_formed(&findings) && sizes_well_formed(&findings, files.as_deref())).then(|| Relayed {
        category: category.as_str().to_owned(),
        findings,
        files,
    })
}

/// Whether stored findings are ones [`relay`] could have given for a run with
/// `status` and the pinned `schema`: relayed for the status's refusal category, at
/// least one and at most [`MAX_FINDINGS`], every rule a closed code and every name
/// one the schema declares, sizes only beside a `too_large`.
#[must_use]
pub fn verify(relayed: &Relayed, schema: &[u8], status: Status) -> bool {
    let Some(declared) = Declared::parse(schema) else {
        return false;
    };
    matches!(status, Status::GateRefused(c) if c.as_str() == relayed.category)
        && well_formed(&relayed.findings)
        && relayed.findings.iter().all(|f| declared.holds(f))
        && sizes_well_formed(&relayed.findings, relayed.files.as_deref())
        && relayed
            .files
            .iter()
            .flatten()
            .all(|f| declared.file(&f.file))
}

/// Whether `files` may stand beside `findings`, for a reader without the schema
/// (`reg-run wait`): none, or at least one and at most [`MAX_FINDINGS`] beside a
/// `too_large` finding, each name short and plain.
#[must_use]
pub fn sizes_well_formed(findings: &[Finding], files: Option<&[FileSize]>) -> bool {
    files.is_none_or(|files| {
        findings.iter().any(|f| f.rule == TOO_LARGE)
            && (1..=MAX_FINDINGS).contains(&files.len())
            && files.iter().all(|f| plain_name(&f.file))
    })
}

/// Whether findings have the shape any relayed list has, for a reader without the
/// schema (`reg-run wait`): at least one and at most [`MAX_FINDINGS`], every rule a
/// closed code, every name short and plain, no column without its file, and a
/// position 1-based, at most [`MAX_POSITION`] and never beside a named column.
#[must_use]
pub fn well_formed(findings: &[Finding]) -> bool {
    let plain = |name: &Option<String>| name.as_deref().is_none_or(plain_name);
    (1..=MAX_FINDINGS).contains(&findings.len())
        && findings.iter().all(|f| {
            closed_code(&f.rule)
                && plain(&f.file)
                && plain(&f.column)
                && !(f.file.is_none() && f.column.is_some())
                && f.position
                    .is_none_or(|p| (1..=MAX_POSITION).contains(&p) && f.column.is_none())
        })
}

/// A relayed file or column name's shape: short and plain.
fn plain_name(n: &str) -> bool {
    (1..=MAX_NAME).contains(&n.len())
        && n.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

/// The report in a gate folder the runner made new for this gate run, if it is a
/// regular file in a real `.diagnostics` folder: never through a link.
#[must_use]
pub fn report(gate_dir: &Path) -> Option<Vec<u8>> {
    use std::os::unix::fs::MetadataExt as _;
    let dir = gate_dir.join(DIAGNOSTICS);
    if !std::fs::symlink_metadata(&dir).is_ok_and(|m| m.is_dir()) {
        return None;
    }
    let path = dir.join(REPORT);
    let seen = std::fs::symlink_metadata(&path)
        .ok()
        .filter(std::fs::Metadata::is_file)?;
    let mut file = std::fs::File::open(&path).ok()?;
    // The file opened is the one looked at, not a link put in its place since.
    let opened = file.metadata().ok()?;
    if (opened.dev(), opened.ino()) != (seen.dev(), seen.ino()) {
        return None;
    }
    let mut bytes = Vec::new();
    (&mut file)
        .take(MAX_REPORT_BYTES + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    (bytes.len() as u64 <= MAX_REPORT_BYTES).then_some(bytes)
}

/// A gate rule's shape: a lowercase snake-case code.
fn closed_code(rule: &str) -> bool {
    (1..=64).contains(&rule.len())
        && rule.starts_with(|c: char| c.is_ascii_lowercase())
        && rule
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// A finding on one line: its rule, then where it is (`file`, `column`, `position`).
#[must_use]
pub fn describe(f: &Finding) -> String {
    let mut line = f.rule.clone();
    if let Some(file) = &f.file {
        let _ = write!(line, " file={file}");
    }
    if let Some(column) = &f.column {
        let _ = write!(line, " column={column}");
    }
    if let Some(position) = f.position {
        let _ = write!(line, " position={position}");
    }
    line
}

/// One line for a relayed file's sizes, as `wait` prints it.
#[must_use]
pub fn describe_size(f: &FileSize) -> String {
    let mut line = f.file.clone();
    for (name, value) in [
        ("staged_bytes", f.staged_bytes),
        ("rows", f.rows),
        ("written_bytes", f.written_bytes),
    ] {
        if let Some(value) = value {
            let _ = write!(line, " {name}={value}");
        }
    }
    line
}
