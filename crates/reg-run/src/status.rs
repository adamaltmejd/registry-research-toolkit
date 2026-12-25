//! The run status codes (DESIGN.md, "Status codes"): a closed, versioned contract.

use std::fmt;
use std::path::Path;

/// The status-code contract's version, in every agent API response.
pub const STATUS_VERSION: u32 = 7;

/// The longest job message.
pub const MAX_MESSAGE: usize = 40;

/// Whether `text` has a job message's shape (DESIGN.md, "Job messages"): a short slug.
#[must_use]
pub fn is_message(text: &str) -> bool {
    text.len() <= MAX_MESSAGE && reg_core::is_slug(text)
}

/// The gate's refusal category, from its exit status.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    Setup,
    Inventory,
    Structure,
    Disclosure,
    Backstop,
}

impl Refusal {
    /// The gate's category code, as its report and the status name it.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Refusal::Setup => "setup",
            Refusal::Inventory => "inventory",
            Refusal::Structure => "structure",
            Refusal::Disclosure => "disclosure",
            Refusal::Backstop => "backstop",
        }
    }
}

/// A run's status.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Queued,
    AwaitingStartApproval,
    Running,
    RefNotFound,
    JobNotFound,
    EnvMissing,
    GateConfigMismatch,
    PipelineInvalid,
    StartRejected,
    Cancelled,
    CodeError,
    /// A job that exports nothing (`export = false`) succeeded: the run has nothing to
    /// release.
    Finished,
    Timeout,
    OutOfMemory,
    GateRefused(Refusal),
    AwaitingReview,
    Approved,
    Rejected,
    Expired,
    Interrupted,
    RunnerError,
}

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let code = match self {
            Status::Queued => "queued",
            Status::AwaitingStartApproval => "awaiting_start_approval",
            Status::Running => "running",
            Status::RefNotFound => "ref_not_found",
            Status::JobNotFound => "job_not_found",
            Status::EnvMissing => "env_missing",
            Status::GateConfigMismatch => "gate_config_mismatch",
            Status::PipelineInvalid => "pipeline_invalid",
            Status::StartRejected => "start_rejected",
            Status::Cancelled => "cancelled",
            Status::CodeError => "code_error",
            Status::Finished => "finished",
            Status::Timeout => "timeout",
            Status::OutOfMemory => "out_of_memory",
            Status::GateRefused(refusal) => return write!(f, "gate_refused:{}", refusal.as_str()),
            Status::AwaitingReview => "awaiting_review",
            Status::Approved => "approved",
            Status::Rejected => "rejected",
            Status::Expired => "expired",
            Status::Interrupted => "interrupted",
            Status::RunnerError => "runner_error",
        };
        f.write_str(code)
    }
}

impl std::str::FromStr for Status {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        ALL.iter()
            .copied()
            .find(|status| status.to_string() == s)
            .ok_or_else(|| format!("not a status code: {s:?}"))
    }
}

/// Every status, for parsing by the one spelling `Display` gives.
const ALL: [Status; 25] = [
    Status::Queued,
    Status::AwaitingStartApproval,
    Status::Running,
    Status::RefNotFound,
    Status::JobNotFound,
    Status::EnvMissing,
    Status::GateConfigMismatch,
    Status::PipelineInvalid,
    Status::StartRejected,
    Status::Cancelled,
    Status::CodeError,
    Status::Finished,
    Status::Timeout,
    Status::OutOfMemory,
    Status::GateRefused(Refusal::Setup),
    Status::GateRefused(Refusal::Inventory),
    Status::GateRefused(Refusal::Structure),
    Status::GateRefused(Refusal::Disclosure),
    Status::GateRefused(Refusal::Backstop),
    Status::AwaitingReview,
    Status::Approved,
    Status::Rejected,
    Status::Expired,
    Status::Interrupted,
    Status::RunnerError,
];

impl serde::Serialize for Status {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> serde::Deserialize<'de> for Status {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

impl Status {
    /// Whether the status is final: neither in progress (`queued`, `running`) nor
    /// waiting for a human (`awaiting_start_approval`, `awaiting_review`).
    #[must_use]
    pub fn is_final(self) -> bool {
        !matches!(
            self,
            Status::Queued
                | Status::Running
                | Status::AwaitingStartApproval
                | Status::AwaitingReview
        )
    }

    /// Whether a run with this status can have a job that exited with a code, and so
    /// carry a message: a run past its job, `running` included (the gate is part of
    /// it).
    #[must_use]
    pub fn may_carry_message(self) -> bool {
        !(self.before_the_job() || matches!(self, Status::Timeout | Status::OutOfMemory))
    }

    /// Whether the agent's answer for a run with this status says nothing of a job:
    /// the run never got as far as one. `gate_config_mismatch` can come after it, when
    /// the gate pin moved, and answers the same.
    #[must_use]
    pub fn before_the_job(self) -> bool {
        matches!(
            self,
            Status::Queued
                | Status::AwaitingStartApproval
                | Status::RefNotFound
                | Status::JobNotFound
                | Status::EnvMissing
                | Status::GateConfigMismatch
                | Status::PipelineInvalid
                | Status::StartRejected
        )
    }

    /// Whether the status waits for a human.
    #[must_use]
    pub fn needs_human(self) -> bool {
        matches!(self, Status::AwaitingStartApproval | Status::AwaitingReview)
    }

    /// Every status code, in the contract's order.
    #[must_use]
    pub fn all() -> &'static [Status] {
        &ALL
    }
}

/// Which run last had a run's store before it, as the runner's records have it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(tag = "from", rename_all = "snake_case", deny_unknown_fields)]
pub enum Earlier {
    /// No run had it. A human may still have copied a store into it.
    NoRun {},
    Run {
        branch: String,
        run: u64,
    },
}

/// The store a run's job gets as `$REG_CACHE` (DESIGN.md, "Caches"): its name, never
/// its path, and who had it before.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CacheUse {
    pub name: String,
    /// Named by `submit --cache`, not by `runner.toml`.
    pub set_at_submit: bool,
    /// Absent until the run's job has the store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earlier: Option<Earlier>,
}

impl CacheUse {
    /// Whether this has a valid closed contract shape.
    #[must_use]
    pub fn well_formed(&self) -> bool {
        let earlier = match &self.earlier {
            Some(Earlier::Run { branch, run }) => {
                *run > 0
                    && !branch.is_empty()
                    && !branch.chars().any(|c| c.is_control() || c.is_whitespace())
            }
            Some(Earlier::NoRun {}) | None => true,
        };
        reg_core::is_slug(&self.name) && earlier
    }

    /// Plain text for the pages and `reg-run wait`.
    #[must_use]
    pub fn describe(&self) -> String {
        let set = if self.set_at_submit {
            " (set at submit)"
        } else {
            ""
        };
        let earlier = match &self.earlier {
            None => String::new(),
            Some(Earlier::NoRun {}) => ", no earlier run".to_owned(),
            Some(Earlier::Run { branch, run }) => format!(", last used by {branch} (run {run})"),
        };
        format!("cache `{}`{set}{earlier}", self.name)
    }
}

/// What an `interrupted` run's human and agent are told; `job_started` is unknown
/// only for a record that does not say.
#[must_use]
pub fn interrupted(job_started: Option<bool>) -> &'static str {
    match job_started {
        Some(true) => "the job had started; submit the run again",
        Some(false) => "the job had not started; submit the run again",
        None => "submit the run again",
    }
}

/// Why a queued run has not started yet (DESIGN.md, "Scheduler"): the reason the
/// scheduler computes, with no data values (folder paths are config). Present only
/// while `status` is `queued`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WaitReason {
    /// `package_hold`, `env_building`, `same_project`, `folder_overlap`, `budget`,
    /// or `queue_ahead`.
    pub kind: String,
    /// The blocking run's id: on `same_project`, `folder_overlap` and `queue_ahead`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<u64>,
    /// The blocking run's project: on `same_project`, `folder_overlap` and
    /// `queue_ahead`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// The blocking run's status (`running` or `queued`): on `same_project` and
    /// `folder_overlap`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_status: Option<Status>,
    /// Closed detail code:
    /// - `same_project`: `cache_and_key_store`, `key_store`, `cache`, or `earlier_run`
    /// - `folder_overlap`: `output_overlaps_data`, `output_linked_from_data`,
    ///   `data_overlaps_output`, `configured_output_overlap`, or `unknown_folders`
    /// - `queue_ahead`: `cpu`, `memory`, or `cpu_and_memory`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// The overlapping configured folder path (plain absolute path): on
    /// `folder_overlap` when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
    /// CPU budget numbers (cores) when CPU budget blocks the run (`budget`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpus_needed: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpus_in_use: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpus_total: Option<u32>,
    /// Memory budget numbers (bytes) when memory budget blocks the run (`budget`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_needed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_in_use: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_total: Option<u64>,
}

impl WaitReason {
    fn empty(kind: &str) -> WaitReason {
        WaitReason {
            kind: kind.to_owned(),
            run: None,
            project: None,
            run_status: None,
            detail: None,
            folder: None,
            cpus_needed: None,
            cpus_in_use: None,
            cpus_total: None,
            memory_needed: None,
            memory_in_use: None,
            memory_total: None,
        }
    }

    #[must_use]
    pub fn package_hold() -> WaitReason {
        WaitReason::empty("package_hold")
    }

    #[must_use]
    pub fn env_building() -> WaitReason {
        WaitReason::empty("env_building")
    }

    #[must_use]
    pub fn same_project(run: u64, project: &str, run_status: Status, detail: &str) -> WaitReason {
        WaitReason {
            run: Some(run),
            project: Some(project.to_owned()),
            run_status: Some(run_status),
            detail: Some(detail.to_owned()),
            ..WaitReason::empty("same_project")
        }
    }

    #[must_use]
    pub fn folder_overlap(
        run: u64,
        project: &str,
        run_status: Status,
        detail: &str,
        folder: Option<String>,
    ) -> WaitReason {
        WaitReason {
            run: Some(run),
            project: Some(project.to_owned()),
            run_status: Some(run_status),
            detail: Some(detail.to_owned()),
            folder,
            ..WaitReason::empty("folder_overlap")
        }
    }

    #[must_use]
    pub fn budget(cpu: Option<(u32, u32, u32)>, memory: Option<(u64, u64, u64)>) -> WaitReason {
        WaitReason {
            cpus_needed: cpu.map(|(n, _, _)| n),
            cpus_in_use: cpu.map(|(_, u, _)| u),
            cpus_total: cpu.map(|(_, _, t)| t),
            memory_needed: memory.map(|(n, _, _)| n),
            memory_in_use: memory.map(|(_, u, _)| u),
            memory_total: memory.map(|(_, _, t)| t),
            ..WaitReason::empty("budget")
        }
    }

    #[must_use]
    pub fn queue_ahead(run: u64, project: &str, detail: &str) -> WaitReason {
        WaitReason {
            run: Some(run),
            project: Some(project.to_owned()),
            detail: Some(detail.to_owned()),
            ..WaitReason::empty("queue_ahead")
        }
    }

    /// Which budget resource(s) a `budget` wait reason is waiting on.
    #[must_use]
    pub fn budget_detail(&self) -> &'static str {
        match (self.cpus_needed.is_some(), self.memory_needed.is_some()) {
            (true, true) => "cpu_and_memory",
            (true, false) => "cpu",
            _ => "memory",
        }
    }

    /// Whether this wait reason has a valid closed contract shape.
    #[must_use]
    pub fn well_formed(&self) -> bool {
        let no_run = self.run.is_none()
            && self.project.is_none()
            && self.run_status.is_none()
            && self.detail.is_none()
            && self.folder.is_none();
        let no_budget = self.cpus_needed.is_none()
            && self.cpus_in_use.is_none()
            && self.cpus_total.is_none()
            && self.memory_needed.is_none()
            && self.memory_in_use.is_none()
            && self.memory_total.is_none();
        let valid_run = self.run.is_some_and(|id| id > 0)
            && self.project.as_deref().is_some_and(reg_core::is_slug);
        let valid_folder =
            |path: &str| crate::config::plain_form("folder", Path::new(path)).is_ok();
        match self.kind.as_str() {
            "package_hold" | "env_building" => no_run && no_budget,
            "same_project" => {
                valid_run
                    && matches!(self.run_status, Some(Status::Running | Status::Queued))
                    && matches!(
                        self.detail.as_deref(),
                        Some("cache_and_key_store" | "key_store" | "cache" | "earlier_run")
                    )
                    && self.folder.is_none()
                    && no_budget
            }
            "folder_overlap" => {
                let folder_ok = match self.detail.as_deref() {
                    Some("unknown_folders") => self.folder.is_none(),
                    Some(
                        "output_overlaps_data"
                        | "output_linked_from_data"
                        | "data_overlaps_output"
                        | "configured_output_overlap",
                    ) => self.folder.as_deref().is_some_and(valid_folder),
                    _ => false,
                };
                valid_run
                    && matches!(self.run_status, Some(Status::Running | Status::Queued))
                    && folder_ok
                    && no_budget
            }
            "budget" => {
                let cpu = match (self.cpus_needed, self.cpus_in_use, self.cpus_total) {
                    (None, None, None) => Some(false),
                    (Some(need), Some(used), Some(total))
                        if need > 0
                            && total > 0
                            && u64::from(used) + u64::from(need) > u64::from(total) =>
                    {
                        Some(true)
                    }
                    _ => None,
                };
                let mem = match (self.memory_needed, self.memory_in_use, self.memory_total) {
                    (None, None, None) => Some(false),
                    (Some(need), Some(used), Some(total))
                        if need > 0
                            && total > 0
                            && u128::from(used) + u128::from(need) > u128::from(total) =>
                    {
                        Some(true)
                    }
                    _ => None,
                };
                no_run && matches!((cpu, mem), (Some(true), Some(_)) | (Some(_), Some(true)))
            }
            "queue_ahead" => {
                valid_run
                    && self.run_status.is_none()
                    && matches!(
                        self.detail.as_deref(),
                        Some("cpu" | "memory" | "cpu_and_memory")
                    )
                    && self.folder.is_none()
                    && no_budget
            }
            _ => false,
        }
    }

    /// Plain text for the run page, the run list, and `reg-run wait`.
    #[must_use]
    pub fn describe(&self) -> String {
        let who = || {
            let id = self.run.unwrap_or(0);
            let project = self.project.as_deref().unwrap_or("unknown");
            if self.run_status == Some(Status::Queued) {
                format!("queued run {id} ({project})")
            } else {
                format!("run {id} ({project})")
            }
        };
        match self.kind.as_str() {
            "package_hold" => "waiting for a package install hold".to_owned(),
            "env_building" => "waiting for its environment to finish building".to_owned(),
            "same_project" => {
                let why = match self.detail.as_deref() {
                    Some("cache_and_key_store") => "shares its cache and key store",
                    Some("key_store") => "shares this project's key store",
                    Some("cache") => "shares its cache",
                    _ => "earlier run of the same project",
                };
                format!("waiting for {}: {why}", who())
            }
            "folder_overlap" => {
                let folder = self.folder.as_deref().unwrap_or_default();
                let why = match self.detail.as_deref() {
                    Some("output_overlaps_data") => {
                        format!("its output folder ({folder}) overlaps this run's data folder")
                    }
                    Some("output_linked_from_data") => {
                        format!(
                            "its output folder ({folder}) is linked from this run's data folder"
                        )
                    }
                    Some("data_overlaps_output") => {
                        format!("this run's output folder ({folder}) overlaps what it reads")
                    }
                    Some("configured_output_overlap") => {
                        format!("configured output folders overlap ({folder})")
                    }
                    _ => "overlapping folders could not be ruled out".to_owned(),
                };
                format!("waiting for {}: {why}", who())
            }
            "budget" => {
                let cpu = match (self.cpus_needed, self.cpus_in_use, self.cpus_total) {
                    (Some(need), Some(used), Some(total)) => {
                        Some(format!("{used} of {total} cores in use, needs {need}"))
                    }
                    _ => None,
                };
                let mem = match (self.memory_needed, self.memory_in_use, self.memory_total) {
                    (Some(need), Some(used), Some(total)) => Some(format!(
                        "{} of {} in use, needs {}",
                        format_memory(used),
                        format_memory(total),
                        format_memory(need)
                    )),
                    _ => None,
                };
                match (cpu, mem) {
                    (Some(c), Some(m)) => {
                        format!("waiting for CPU and memory budget ({c}; {m})")
                    }
                    (Some(c), None) => format!("waiting for CPU budget ({c})"),
                    (None, Some(m)) => format!("waiting for memory budget ({m})"),
                    (None, None) => "waiting for CPU or memory budget".to_owned(),
                }
            }
            "queue_ahead" => {
                let id = self.run.unwrap_or(0);
                let project = self.project.as_deref().unwrap_or("unknown");
                let what = match self.detail.as_deref() {
                    Some("cpu") => "CPU budget",
                    Some("memory") => "memory budget",
                    _ => "CPU and memory budget",
                };
                format!("waiting behind queued run {id} ({project}), which is waiting for {what}")
            }
            _ => "waiting in queue".to_owned(),
        }
    }
}

/// Binary units, as `runner.toml` writes them.
const UNITS: &[(char, u64)] = &[
    ('T', 1 << 40),
    ('G', 1 << 30),
    ('M', 1 << 20),
    ('K', 1 << 10),
];

/// Formats bytes as `64G`, `512M`, etc., matching `runner.toml`'s units.
fn format_memory(bytes: u64) -> String {
    for &(unit, size) in UNITS {
        if bytes >= size && bytes.is_multiple_of(size) {
            return format!("{}{unit}", bytes / size);
        }
    }
    rounded_bytes(bytes)
}

/// Bytes to one decimal in the largest unit they reach: `44.1G`.
pub(crate) fn rounded_bytes(bytes: u64) -> String {
    for &(unit, size) in UNITS {
        if bytes >= size {
            let tenths = (u128::from(bytes) * 10 + u128::from(size) / 2) / u128::from(size);
            return format!("{}.{}{unit}", tenths / 10, tenths % 10);
        }
    }
    format!("{bytes}B")
}
