//! The runner suite (crates/reg-run/DESIGN.md, "Tests"): a synthetic project in a real
//! git repository, the job as a real subprocess and the real gate. Run by
//! `scripts/gate.sh rust` after `cargo build --workspace`, or by hand:
//! `cargo build -p reg-export-gate && cargo test -p reg-run --test runner`.

// The gate corpus's folder format, so the passing export here is the gate's own
// passing case and follows it when the gate changes.
#[path = "../../../reg-export-gate/tests/corpus/materialize.rs"]
#[allow(dead_code)]
mod materialize;

mod agent;
mod api;
mod config;
mod harness;
mod keys;
mod local;
mod outcome;
mod packages;
mod release;
mod serve;
mod sessions;
mod store;
mod support;
mod tunnel;
