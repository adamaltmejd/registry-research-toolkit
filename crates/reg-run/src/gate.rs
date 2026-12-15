//! The gate step (DESIGN.md, "The gate"): `reg-export-gate check` as a child
//! process, never linked, and its exit status mapped to a run status. Nothing is
//! read from its stdout; on a refusal its report's findings are kept, checked
//! against the pinned schema, for the run page and the agent's status.

use std::fmt::Write as _;
use std::io::{self, Read as _};
use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::backend::End;
use crate::fsx::utf8;
use crate::package::RECEIPT;
use crate::status::{Refusal, Status};

/// The gate's own time limit: it reads at most a few files of at most 8 MiB.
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

/// The final status for the job's end, or `None` when it succeeded and the gate
/// comes next.
#[must_use]
pub fn job_status(end: End) -> Option<Status> {
    match end {
        End::Exited { code: 0 } => None,
        End::Exited { .. } | End::Signalled { .. } => Some(Status::CodeError),
        End::Timeout => Some(Status::Timeout),
        End::Cancelled => Some(Status::Cancelled),
    }
}

/// The gate's report, beside its export.
const REPORT: &str = ".diagnostics/export_gate_report.json";
/// The largest report read: far above any schema's findings.
const MAX_REPORT_BYTES: u64 = 1 << 20;
/// The most findings kept. `simplify:` the rest are dropped unsaid; count them if a
/// refusal ever lists more.
const MAX_FINDINGS: usize = 100;

/// One located finding of a refusal (DESIGN.md, "The gate"): the gate's rule, and
/// the file and column where the pinned schema declares them; a file or column it
/// does not declare is located only by its 1-based `position`. Never a value.
/// Read from the report, any other field is left behind: only these four are relayed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct Finding {
    pub rule: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<u64>,
}

/// The fields of the report the runner reads; the rest (sizes, caps) it ignores.
#[derive(Deserialize)]
struct Report {
    gate_version: String,
    result: String,
    code: Option<String>,
    findings: Vec<Finding>,
}

/// The findings of a refusal in `category`, from the gate folder's report: `None`
/// when there is no report, or it is not the pinned gate's refusal in that
/// category. A rule that is not a closed code drops the whole report; a file or
/// column the schema does not declare drops that name, since an author's name can
/// be a value.
#[must_use]
pub fn findings(
    gate_dir: &Path,
    schema: &[u8],
    version: &str,
    category: Refusal,
) -> Option<Vec<Finding>> {
    let mut bytes = Vec::new();
    std::fs::File::open(gate_dir.join(REPORT))
        .ok()?
        .take(MAX_REPORT_BYTES + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > MAX_REPORT_BYTES {
        return None;
    }
    let report: Report = serde_json::from_slice(&bytes).ok()?;
    if report.gate_version != version
        || report.result != "refused"
        || report.code.as_deref() != Some(category.as_str())
    {
        return None;
    }
    let schema: Value = serde_json::from_slice(schema).ok()?;
    let files = schema["files"].as_array()?;
    let declared_file = |file: &str| file == RECEIPT || files.iter().any(|f| f["name"] == file);
    let declared_column = |file: &str, column: &str| {
        files.iter().any(|f| {
            f["name"] == file
                && f["columns"]
                    .as_array()
                    .is_some_and(|c| c.iter().any(|c| c["name"] == column))
        })
    };
    let mut kept = Vec::new();
    for mut f in report.findings.into_iter().take(MAX_FINDINGS) {
        if !closed_code(&f.rule) {
            return None;
        }
        f.file = f.file.filter(|file| declared_file(file));
        f.column = match (&f.file, f.column) {
            (Some(file), Some(column)) if declared_column(file, &column) => Some(column),
            _ => None,
        };
        kept.push(f);
    }
    Some(kept)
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
