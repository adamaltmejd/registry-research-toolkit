//! Project lookup codes (`codes_from`, #2961 part 2) at the `reg-mock compile` CLI
//! boundary (`ARCHITECTURE.md`, "Boundaries and oracles"): allowed twin beside its
//! refusal twin, checked against fixture data oracles (`expected_ok.json` and
//! `expected_refusals.json`). A regression that drops path containment (`..`, absolute
//! paths, or escaping symlinks), reorders or drops lookup codes, breaks valid multi-line
//! labels, ignores the optional label column, accepts malformed quoting or
//! empty/duplicate/missing-column CSVs, lets `codes` and `codes_from` coexist, lets
//! `codes_from` replace a manual column's `manual.codes`, or allows `codes_from` on an
//! identifier fails here.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::{Command, Output};

use reg_mock::spec::{Code, Spec};
use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct LocatedRefusal {
    code: String,
    at: String,
}

fn run_compile(fixture: &Path, rules: &str, out: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .args([
            "compile",
            "--project",
            fixture.join("project_data.json").to_str().unwrap(),
            "--rules",
            fixture.join(rules).to_str().unwrap(),
            "--answers",
            fixture.join("answers").to_str().unwrap(),
            "--out",
            out.to_str().unwrap(),
        ])
        .output()
        .expect("runs reg-mock compile")
}

#[test]
fn codes_from_compiles_allowed_lookup_and_refuses_violations() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/codes_from");
    let out_dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-codes-from");
    let _ = std::fs::remove_dir_all(&out_dir);
    std::fs::create_dir_all(&out_dir).expect("tmp dir");

    let spec_path = out_dir.join("spec.json");
    let ok = run_compile(&fixture, "rules/rules_ok.json", &spec_path);
    assert!(
        ok.status.success(),
        "allowed twin refused: {}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let spec: Spec = serde_json::from_slice(&std::fs::read(&spec_path).expect("spec written"))
        .expect("valid spec");
    let expected_ok: BTreeMap<String, Vec<Code>> = serde_json::from_slice(
        &std::fs::read(fixture.join("expected_ok.json")).expect("expected_ok"),
    )
    .expect("valid expected_ok");
    for (name, expected_codes) in expected_ok {
        let column = spec.files[0]
            .columns
            .iter()
            .find(|c| c.name == name)
            .unwrap_or_else(|| panic!("missing column {name}"));
        assert_eq!(column.codes, expected_codes, "column {name}");
    }

    let bad_path = out_dir.join("bad.json");
    let refused = run_compile(&fixture, "rules/rules_refused.json", &bad_path);
    assert_eq!(refused.status.code(), Some(2));
    assert!(!bad_path.exists());
    let body: Value = serde_json::from_slice(&refused.stderr).expect("refusal JSON");
    let mut got: Vec<LocatedRefusal> = body["refusals"]
        .as_array()
        .expect("refusals array")
        .iter()
        .map(|r| LocatedRefusal {
            code: r["code"].as_str().expect("code").to_owned(),
            at: r["at"].as_str().expect("at").to_owned(),
        })
        .collect();
    got.sort();
    let mut expected: Vec<LocatedRefusal> = serde_json::from_slice(
        &std::fs::read(fixture.join("expected_refusals.json")).expect("expected_refusals"),
    )
    .expect("valid expected_refusals");
    expected.sort();
    assert_eq!(got, expected);
}
