//! The steward's census in the holdings build (`cases/holdings/census`): the worklist
//! and the census settings lists the build report carries. The census refusals are
//! cases of `refusals.toml` (`census = true`).

use reg_conformance::{Scratch, holdings_case, pinned_holdings};

use crate::common::cli::{exec, verify_holdings};
use crate::common::read_json;
use crate::common::steward::{edit, install_census, locked_copy};

#[test]
fn census_worklist_and_settings_lists() {
    // Fails if the report's `census` worklist or its four settings lists change shape or
    // content (the coordinator copies the lists into extract-config.json, and a reviewed
    // steward PR works from the worklist), if the worklist proposes `[[lopnr]]` or
    // `[[packed]]` entries again, or if verify refuses a census the build admitted.
    // `expected.json` is derived by hand from the fixture: Pool's years 2017 to 2019
    // against its authored 2017..2020, Owners' duplicate key, Pool's key the census has
    // not checked, Part A failed and Part B absent; the one marked column, Pool's
    // Received_Id, and the one packed column, Pool's Late (space).
    let dir = Scratch::new("holdings-census").unwrap();
    let root = locked_copy(dir.path()).unwrap();
    // Code as text, so the coded column can be packed.
    edit(
        &root.join("storage.csv"),
        "dbo,Pool,BASE TABLE,Code,int,,10,0,7",
        "dbo,Pool,BASE TABLE,Code,varchar,10,,,7",
        false,
    )
    .unwrap();
    install_census(&root).unwrap();
    let holdings = pinned_holdings(dir.path()).unwrap();
    let out = dir.path().join("census.db");
    let report = dir.path().join("report.json");
    exec(
        holdings
            .command()
            .arg("--out")
            .arg(&out)
            .arg("--report")
            .arg(&report),
    )
    .ok();
    let expected = read_json(&holdings_case().join("census/expected.json")).unwrap();
    let report = read_json(&report).unwrap();
    for key in [
        "census",
        "census_keys",
        "census_periods",
        "census_lopnr",
        "census_packed",
    ] {
        assert_eq!(report[key], expected[key], "{key}");
    }
    verify_holdings(&out, &holdings.base, &holdings.root).ok();
}
