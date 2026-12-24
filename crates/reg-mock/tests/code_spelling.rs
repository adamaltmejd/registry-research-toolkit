//! A column the catalog states is written without dots (`code_spelling`), at the
//! `reg-mock compile` CLI boundary (`ARCHITECTURE.md`, "Boundaries and oracles"). A
//! regression that lets the catalog's dotted codes or a dotted rules code into such a
//! column fails here. Oracle: the fixture's `code_spelling` answer and `DESIGN.md`.

use std::path::Path;
use std::process::{Command, Output};

use reg_mock::spec::Spec;
use serde_json::Value;

fn compile(rules: &str, out: &Path) -> Output {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/code_spelling");
    Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .arg("compile")
        .arg("--project")
        .arg(fixture.join("project_data.json"))
        .arg("--rules")
        .arg(fixture.join("rules").join(rules))
        .arg("--answers")
        .arg(fixture.join("answers"))
        .arg("--out")
        .arg(out)
        .output()
        .expect("runs reg-mock compile")
}

#[test]
fn an_undotted_column_takes_only_undotted_codes() {
    let out = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-code-spelling.json");
    let _ = std::fs::remove_file(&out);

    let ok = compile("rules_ok.json", &out);
    assert!(
        ok.status.success(),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let spec: Spec =
        serde_json::from_slice(&std::fs::read(&out).expect("spec written")).expect("valid spec");
    let column = spec.files[0].columns.iter().find(|c| c.name == "HDIA");
    let codes: Vec<&str> = column
        .expect("the diagnosis column")
        .codes
        .iter()
        .map(|c| c.code.as_str())
        .collect();
    assert_eq!(codes, ["I219"]);

    let refused = compile("rules_refused.json", &out);
    assert_eq!(refused.status.code(), Some(2));
    let body: Value = serde_json::from_slice(&refused.stderr).expect("refusal JSON");
    assert_eq!(body["refusals"][0]["code"], "codes_dotted");
    assert_eq!(body["refusals"][0]["at"], "/sources/par/columns/HDIA");
}
