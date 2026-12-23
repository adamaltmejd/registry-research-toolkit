//! `reg-run`, the runner for private research servers (DESIGN.md): a run queue on the
//! server, the export gate as a fixed step after the job, a human review before
//! anything leaves, and an agent API.

use std::sync::{Mutex, MutexGuard, PoisonError};

pub mod api;
pub mod backend;
pub mod client;
pub mod config;
pub mod connect;
pub mod engine;
pub mod folders;
pub mod fsx;
pub mod gate;
pub mod hold;
pub mod local;
pub mod package;
pub mod packages;
pub mod project;
pub mod protocol;
pub mod repo;
pub mod runners;
pub mod serve;
pub mod sessions;
pub mod signal;
pub mod ssh;
pub mod status;
pub mod store;
pub mod tunnel;
pub mod update;
pub mod upstream;

/// `m`'s lock, also after a thread panicked while it held it.
fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}
