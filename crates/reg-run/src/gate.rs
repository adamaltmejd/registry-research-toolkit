//! The gate step (DESIGN.md, "The gate"): `reg-export-gate check` as a child
//! process, never linked, and its exit status mapped to a run status. Nothing is
//! read from its stdout or report.

use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};

use crate::status::{Refusal, Status};

/// The status for the gate's exit: a pass awaits review, a refusal names its
/// category, and a usage error (the runner's own call), any other code or a
/// signal is the runner's error.
#[must_use]
fn status_for(exit: ExitStatus) -> Status {
    match exit.code() {
        Some(0) => Status::AwaitingReview,
        Some(10) => Status::GateRefused(Refusal::Setup),
        Some(11) => Status::GateRefused(Refusal::Inventory),
        Some(12) => Status::GateRefused(Refusal::Structure),
        Some(13) => Status::GateRefused(Refusal::Disclosure),
        Some(14) => Status::GateRefused(Refusal::Backstop),
        _ => Status::RunnerError,
    }
}

/// The paths of one gate run. `output` is the gate folder's `export/`; the gate
/// writes `.diagnostics/` beside it.
pub struct Check<'a> {
    pub gate: &'a Path,
    pub staging: &'a Path,
    pub output: &'a Path,
    pub schema: &'a Path,
    pub policy: &'a Path,
}

/// Runs the check. `stdout` is where its one line goes: the caller's own on a mock
/// run, nowhere on the server.
///
/// # Errors
/// When the gate cannot be started.
pub fn check(c: &Check<'_>, stdout: Stdio) -> std::io::Result<Status> {
    let exit = Command::new(c.gate)
        .arg("check")
        .arg("--staging")
        .arg(c.staging)
        .arg("--output")
        .arg(c.output)
        .arg("--schema")
        .arg(c.schema)
        .arg("--policy")
        .arg(c.policy)
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(Stdio::null())
        .status()?;
    Ok(status_for(exit))
}
