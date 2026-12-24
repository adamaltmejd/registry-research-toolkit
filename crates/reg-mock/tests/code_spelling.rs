//! A column the catalog states is written without dots (`code_spelling`), at the
//! `reg-mock compile` CLI boundary (`ARCHITECTURE.md`, "Boundaries and oracles"). A
//! regression that lets a rule put a dotted code into such a column fails here. Oracle:
//! the fixture's `code_spelling` answer and `DESIGN.md`.

use std::path::Path;
use std::process::Command;

use serde_json::Value;

#[test]
fn a_dotted_rules_code_is_refused_on_an_undotted_column() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/code_spelling");
    let out = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-code-spelling.json");
    let refused = Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .arg("compile")
        .arg("--project")
        .arg(fixture.join("project_data.json"))
        .arg("--rules")
        .arg(fixture.join("rules/rules_refused.json"))
        .arg("--answers")
        .arg(fixture.join("answers"))
        .arg("--out")
        .arg(&out)
        .output()
        .expect("runs reg-mock compile");
    assert_eq!(refused.status.code(), Some(2));
    let body: Value = serde_json::from_slice(&refused.stderr).expect("refusal JSON");
    assert_eq!(body["refusals"][0]["code"], "codes_dotted");
    assert_eq!(body["refusals"][0]["at"], "/sources/par/columns/HDIA");
}
