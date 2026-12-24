//! Repository tooling behind `cargo xtask` (alias in `.cargo/config.toml`).
//!
//! The repo-policy lints live in this crate's tests, so `cargo test --workspace` runs
//! them on every change.

pub mod gen_case_folding;
pub mod gh_issue;
pub mod json;
pub mod release_base_reuse;
pub mod scb_fixture;
pub mod search_eval;
pub mod usage;

pub const USAGE: &str = "usage: cargo xtask gh-issue view <n> [--comments]
       cargo xtask release-base-reuse --previous <vX.Y.Z> <its reg_meta.db>
       cargo xtask release-base-reuse --candidate <commit> <its reg_meta.db>
       cargo xtask release-base-reuse --since <commit>
       cargo xtask gen-case-folding --source <CaseFolding.txt>
       cargo xtask scb-fixture
       cargo xtask search-eval [--url URL] [--limit N]
       cargo xtask usage volume|top|zero|perf|rollup [...]";
