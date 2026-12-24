//! `reg-base`: the few leaf helpers the export gate shares with the rest of the runtime,
//! re-exported by `reg-core`, whose users take them from there.
//!
//! The gate links this crate and no other workspace crate, so a change here needs a new
//! gate version (`crates/xtask/tests/release_versions.rs`) and a change to `reg-core`
//! does not. Add only what the gate uses, or the other half of such a pair.

mod civil;
mod digest;
mod identifier;

pub use civil::{civil_from_days, days_from_civil, iso_day};
pub use digest::{hex, is_lower_hex, is_sha256_hex, sha256_hex, sha256_reader, unhex};
pub use identifier::identifier_shape;
