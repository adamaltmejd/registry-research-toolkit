//! The agent API's contract (DESIGN.md, "Agents"): its request and answer types,
//! which the server uses, and its `OpenAPI` document, committed as `openapi.json`
//! and checked by a snapshot test. Git under `/git/<project>.git/` is beside it,
//! not in it: git's own protocol.
//!
//! It serves no logs, timings, counts, unapproved files or review content; a job's
//! message is one of the server config's slugs, and a refusal's gate findings are
//! rules and declared names, never a value. Errors are fixed codes, never text from
//! a run.

use serde::{Deserialize, Serialize};
use utoipa::openapi::schema::{KnownFormat, SchemaFormat};
use utoipa::openapi::{ObjectBuilder, RefOr, Schema, Type};
use utoipa::{OpenApi, PartialSchema, ToSchema};

use crate::engine::Release;
use crate::gate::{FileSize, Finding};
use crate::project::Mismatch;
use crate::status::{CacheUse, Earlier, Status, WaitReason};

/// The longest `wait` a status request may hold, in seconds.
pub const MAX_WAIT: u64 = 60;

impl PartialSchema for Status {
    fn schema() -> RefOr<Schema> {
        ObjectBuilder::new()
            .schema_type(Type::String)
            .description(Some(
                "A run's status code: a closed list, versioned by `status_version`.",
            ))
            .enum_values(Some(Status::all().iter().map(ToString::to_string)))
            .into()
    }
}

impl ToSchema for Status {}

/// The release package: the bytes of an uncompressed tar.
pub struct Package;

impl PartialSchema for Package {
    fn schema() -> RefOr<Schema> {
        ObjectBuilder::new()
            .schema_type(Type::String)
            .format(Some(SchemaFormat::KnownFormat(KnownFormat::Binary)))
            .into()
    }
}

impl ToSchema for Package {}

/// `POST /runs`: a run of `job` at the commit `ref` (a branch name) points at.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Submission {
    pub project: String,
    #[serde(rename = "ref")]
    pub branch: String,
    pub job: String,
    /// The store this run alone uses, in place of the job's: a name as
    /// `runner.toml`'s `cache` takes.
    #[serde(default)]
    pub cache: Option<String>,
}

/// The run's id and the commit the branch resolved to (`null` when it did not).
#[derive(Debug, Serialize, ToSchema)]
pub struct Submitted {
    pub id: u64,
    pub commit: Option<String>,
}

/// A run's status; `message`, once the job has ended with an exit code the server
/// config names, that code's message (the admin's words, whatever the run's status
/// becomes); and on a `gate_refused:*` the gate's findings: each a rule,
/// and the file and column where the schema declares them (an undeclared one by
/// its `position`), never a value. Absent when the run was not refused or its
/// report could not be relayed; at most 100. Beside a `too_large` finding, `files`:
/// the report's sizes of the declared files. On `gate_config_mismatch`,
/// `mismatch`: which gate file is not the pinned one, and both SHA-256s; that status
/// carries no `message` and no earlier user of the `cache`, also after the job. On
/// `queued`, `wait_reason`: why the scheduler has not started the run yet (config
/// paths and budget numbers, never a value). `cache`: the job's store, its name and
/// never its path, once the job has it (who had it before) or when `submit` set the
/// name. On `interrupted`, `job_started`: whether the job had started.
#[derive(Debug, Serialize, ToSchema)]
pub struct RunStatus {
    pub status_version: u32,
    pub status: Status,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub findings: Option<Vec<Finding>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<FileSize>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mismatch: Option<Mismatch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_reason: Option<WaitReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache: Option<CacheUse>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_started: Option<bool>,
}

/// A human's note on a failed or rejected run, if there is one. It never holds a
/// value from the run: the note form says so and flags identity-number shapes.
#[derive(Debug, Serialize, ToSchema)]
pub struct Note {
    pub note: Option<String>,
}

/// The project's approved releases, in approval order.
#[derive(Debug, Serialize, ToSchema)]
pub struct Releases {
    pub releases: Vec<Release>,
}

/// A refusal: one fixed code.
#[derive(Debug, Serialize, ToSchema)]
pub struct Refusal {
    /// `bad_request`, `bad_host`, `bad_origin`, `unknown_project`, `unknown_run`,
    /// `over_budget`, `bad_cache`, `not_your_run`, `not_cancellable`, `not_approved`,
    /// `package_mismatch`, `runner_error` or `version_mismatch`.
    pub error: String,
}

#[derive(OpenApi)]
#[openapi(
    info(title = "reg-run agent API", version = "1"),
    paths(submit, run_status, cancel, release, note, releases),
    components(schemas(
        Submission, Submitted, RunStatus, Finding, FileSize, Mismatch, WaitReason, CacheUse,
        Earlier, Note, Releases, Release, Refusal, Status
    ))
)]
pub struct AgentApi;

/// Submits a run. An unknown project or a job over the whole budget is refused
/// with no run; every other submission records one, whose status says why it
/// will not run, if it will not.
#[utoipa::path(
    post,
    path = "/runs",
    params(
        ("Reg-Run-Protocol" = u32, Header, description = "The client's runner protocol; required"),
    ),
    request_body = Submission,
    responses(
        (status = 200, body = Submitted),
        (status = 400, body = Refusal, description = "`bad_request`"),
        (status = 404, body = Refusal, description = "`unknown_project`"),
        (status = 409, body = Refusal, description = "`version_mismatch`"),
        (status = 422, body = Refusal, description = "`over_budget` or `bad_cache`"),
    )
)]
#[allow(dead_code)]
fn submit() {}

/// A run's status, held up to `wait` seconds (at most 60) and answered as soon as
/// it changes.
#[utoipa::path(
    get,
    path = "/runs/{id}",
    params(
        ("id" = u64, Path, description = "The run"),
        ("wait" = Option<u64>, Query, description = "Seconds to hold for a change, 0 to 60"),
        ("Reg-Run-Protocol" = u32, Header, description = "The client's runner protocol; required"),
    ),
    responses(
        (status = 200, body = RunStatus),
        (status = 400, body = Refusal, description = "`bad_request`: a wait over 60"),
        (status = 404, body = Refusal, description = "`unknown_run`"),
        (status = 409, body = Refusal, description = "`version_mismatch`"),
    )
)]
#[allow(dead_code)]
fn run_status() {}

/// Cancels a run this account submitted on the agent socket, while it is queued,
/// awaiting start approval or running: a running job's process is stopped. Cancel
/// grants nothing; from `awaiting_review` on a run is past cancelling.
#[utoipa::path(
    post,
    path = "/runs/{id}/cancel",
    params(
        ("id" = u64, Path, description = "The run"),
        ("Reg-Run-Protocol" = u32, Header, description = "The client's runner protocol; required"),
    ),
    responses(
        (status = 204, description = "Cancelled, or for a running run, its stop requested"),
        (status = 403, body = Refusal, description = "`not_your_run`"),
        (status = 404, body = Refusal, description = "`unknown_run`"),
        (status = 409, body = Refusal, description = "`not_cancellable` or `version_mismatch`"),
        (status = 500, body = Refusal, description = "`runner_error`"),
    )
)]
#[allow(dead_code)]
fn cancel() {}

/// The approved package: an uncompressed tar of the gate's files then its
/// `receipt.json`, the same bytes on every fetch, with the approved receipt's
/// SHA-256 in `Reg-Run-Receipt-Sha256`, and the run's job and commit (as the
/// release index lists them) in `Reg-Run-Job` and `Reg-Run-Commit`. Before
/// approval, a fixed refusal.
#[utoipa::path(
    get,
    path = "/runs/{id}/release",
    params(
        ("id" = u64, Path, description = "The run"),
        ("Reg-Run-Protocol" = u32, Header, description = "The client's runner protocol; required"),
    ),
    responses(
        (status = 200, content_type = "application/x-tar", body = Package,
         headers(
             ("Reg-Run-Receipt-Sha256" = String, description = "The approved receipt's SHA-256"),
             ("Reg-Run-Job" = String, description = "The run's job"),
             ("Reg-Run-Commit" = String, description = "The commit the run ran"),
         )),
        (status = 404, body = Refusal, description = "`unknown_run`"),
        (status = 409, body = Refusal, description = "`not_approved` or `version_mismatch`"),
        (status = 500, body = Refusal, description = "`package_mismatch`"),
    )
)]
#[allow(dead_code)]
fn release() {}

/// A human's note on a failed or rejected run.
#[utoipa::path(
    get,
    path = "/runs/{id}/note",
    params(
        ("id" = u64, Path, description = "The run"),
        ("Reg-Run-Protocol" = u32, Header, description = "The client's runner protocol; required"),
    ),
    responses(
        (status = 200, body = Note),
        (status = 404, body = Refusal, description = "`unknown_run`"),
        (status = 409, body = Refusal, description = "`version_mismatch`"),
    )
)]
#[allow(dead_code)]
fn note() {}

/// The project's approved releases, in approval order, with no times.
#[utoipa::path(
    get,
    path = "/projects/{project}/releases",
    params(
        ("project" = String, Path, description = "The project"),
        ("Reg-Run-Protocol" = u32, Header, description = "The client's runner protocol; required"),
    ),
    responses(
        (status = 200, body = Releases),
        (status = 404, body = Refusal, description = "`unknown_project`"),
        (status = 409, body = Refusal, description = "`version_mismatch`"),
    )
)]
#[allow(dead_code)]
fn releases() {}

/// The agent API's document, as `openapi.json` commits it.
#[must_use]
pub fn openapi() -> utoipa::openapi::OpenApi {
    let mut doc = AgentApi::openapi();
    // The crate's metadata has no description or license to carry.
    doc.info.license = None;
    doc.info.description = Some(
        "The agent API of `reg-run`, the runner for private research servers \
         (crates/reg-run/DESIGN.md, \"Agents\"). Git under `/git/<project>.git/` is beside it. \
         Every request carries `Reg-Run-Protocol`, the client's runner protocol, and every \
         answer carries the server's in `Reg-Run-Protocol` and its release in \
         `Reg-Run-Version`; a request without this runner's protocol is refused \
         `version_mismatch` (DESIGN.md, \"Versions\")."
            .into(),
    );
    doc
}
