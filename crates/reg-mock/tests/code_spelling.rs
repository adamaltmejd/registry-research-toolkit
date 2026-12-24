//! A column the catalog states is written without dots (`code_spelling`), at the
//! `reg-mock compile` CLI boundary (`ARCHITECTURE.md`, "Boundaries and oracles"). A
//! regression that lets dotted codes into such a column (from the catalog, a rules code or
//! a key pool), takes the dots from a variable that states nothing and shares a column
//! with one that does, holds such a shared column to the spelling, or repeats a refusal
//! for each year file fails here. Oracle: the fixture's `code_spelling` answers and
//! `DESIGN.md`.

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
    let codes = |name: &str| -> Vec<&str> {
        let column = spec.files[0].columns.iter().find(|c| c.name == name);
        let column = column.expect("a column of the fixture");
        column.codes.iter().map(|c| c.code.as_str()).collect()
    };
    assert_eq!(codes("HDIA"), ["I219"]);
    // Shared with a variable that states nothing, whose dotted code stays.
    assert_eq!(codes("DIA"), ["I219", "J45.0"]);

    let refused = compile("rules_refused.json", &out);
    assert_eq!(refused.status.code(), Some(2));
    let body: Value = serde_json::from_slice(&refused.stderr).expect("refusal JSON");
    let got: Vec<(&str, &str)> = body["refusals"]
        .as_array()
        .expect("refusals array")
        .iter()
        .map(|r| (r["code"].as_str().unwrap(), r["at"].as_str().unwrap()))
        .collect();
    assert_eq!(
        got,
        [
            ("codes_dotted", "/sources/par/columns/HDIA"),
            ("codes_dotted", "/sources/par/columns/PDIA"),
        ]
    );
}
