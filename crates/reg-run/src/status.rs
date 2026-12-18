//! The run status codes (DESIGN.md, "Status codes"): a closed, versioned contract.

use std::fmt;

/// The status-code contract's version, in every agent API response.
pub const STATUS_VERSION: u32 = 4;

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
    /// A job that exports nothing (`export = false`) exited 0: the run succeeded and
    /// has nothing to release.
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

    /// Whether the status waits for a human.
    #[must_use]
    pub fn needs_human(self) -> bool {
        matches!(self, Status::AwaitingStartApproval | Status::AwaitingReview)
    }
}

impl Status {
    /// Every status code, in the contract's order.
    #[must_use]
    pub fn all() -> &'static [Status] {
        &ALL
    }
}
