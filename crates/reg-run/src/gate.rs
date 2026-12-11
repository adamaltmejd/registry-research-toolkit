//! The gate step (DESIGN.md, "The gate"): `reg-export-gate check` as a child
//! process, never linked, and its exit status mapped to a run status. Nothing is
//! read from its stdout or report.

use std::io;
use std::path::Path;
use std::time::Duration;

use crate::backend::End;
use crate::fsx::utf8;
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
