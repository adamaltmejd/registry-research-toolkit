//! The build fixture's SCB export (`scb.zip`, `bcp -N` tables) is written by
//! `cargo xtask scb-fixture` from its readable source. Regression caught: a source CSV
//! edited without rewriting the archive (or the archive rewritten by hand), so the
//! suites build from data the source no longer shows.

use std::path::Path;

use xtask::scb_fixture::{ARCHIVE, SOURCE, archive};

#[test]
fn scb_fixture_archive_matches_its_source() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let written = archive(&root.join(SOURCE)).expect("the source encodes");
    let committed = std::fs::read(root.join(ARCHIVE)).expect("the archive is committed");
    assert!(
        written == committed,
        "{ARCHIVE} is stale: run `cargo xtask scb-fixture` and update its sha256 pin"
    );
}
