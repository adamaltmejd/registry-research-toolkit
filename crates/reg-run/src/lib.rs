//! `reg-run`, the runner for private research servers (DESIGN.md): a run queue on the
//! server, the export gate as a fixed step after the job, a human review before
//! anything leaves, and an agent API. Built so far: the process backend and
//! `reg-run local`, the mock run.

pub mod backend;
pub mod gate;
pub mod local;
pub mod project;
pub mod status;
