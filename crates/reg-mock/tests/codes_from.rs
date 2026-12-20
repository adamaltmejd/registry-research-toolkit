//! Project lookup codes (`codes_from`, #2961 part 2) at the `reg-mock compile` CLI
//! boundary: allowed twin beside its refusal twin. A regression that drops path
//! containment (`..` or absolute paths), reorders or drops lookup codes, ignores the
//! optional label column, accepts empty/duplicate/missing-column CSVs, lets `codes` and
//! `codes_from` coexist, or lets `codes_from` replace a manual column's `manual.codes`
//! in `project_data.json` fails here.

use std::path::Path;
use std::process::{Command, Output};

use reg_mock::spec::{Code, Spec};
use serde_json::Value;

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
    let ok = run_compile(&fixture, "rules_ok.json", &spec_path);
    assert!(
        ok.status.success(),
        "allowed twin refused: {}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let spec: Spec = serde_json::from_slice(&std::fs::read(&spec_path).expect("spec written"))
        .expect("valid spec");
    assert_eq!(spec.files.len(), 1);
    let cols = &spec.files[0].columns;
    let codes_of = |name: &str| {
        cols.iter()
            .find(|c| c.name == name)
            .unwrap_or_else(|| panic!("missing column {name}"))
            .codes
            .clone()
    };
    let code = |c: &str, label: Option<&str>| Code {
        code: c.into(),
        label: label.map(str::to_owned),
        sentinel: false,
    };
    // Catalog column: replaces catalog codes, keeps file order (200 before 010) and labels.
    assert_eq!(
        codes_of("Sun2000Inr"),
        vec![
            code("200", Some("Sahlgrenska")),
            code("010", Some("Karolinska")),
        ]
    );
    // Manual column without project codes: allowed, keeps file order without labels.
    assert_eq!(
        codes_of("Sjukhus"),
        vec![code("200", None), code("010", None)]
    );
    // Manual column with project codes: stays untouched when rules omit codes_from.
    assert_eq!(codes_of("Avdelning"), vec![code("A1", Some("Medicin"))]);

    let bad_path = out_dir.join("bad.json");
    let refused = run_compile(&fixture, "rules_refused.json", &bad_path);
    assert_eq!(refused.status.code(), Some(2));
    assert!(!bad_path.exists());
    let body: Value = serde_json::from_slice(&refused.stderr).expect("refusal JSON");
    let mut got: Vec<(&str, &str)> = body["refusals"]
        .as_array()
        .expect("refusals array")
        .iter()
        .map(|r| {
            (
                r["code"].as_str().expect("code"),
                r["at"].as_str().expect("at"),
            )
        })
        .collect();
    got.sort_unstable();
    let mut expected = vec![
        ("codes_both", "/sources/lisa/columns/Sun2000Inr"),
        ("codes_in_project", "/sources/lisa/columns/Avdelning"),
        ("codes_file_outside", "/sources/lisa/columns/OutsideUp"),
        ("codes_file_outside", "/sources/lisa/columns/OutsideAbs"),
        ("codes_file_invalid", "/sources/lisa/columns/Dup"),
        ("codes_file_invalid", "/sources/lisa/columns/Empty"),
        ("codes_file_invalid", "/sources/lisa/columns/MissingCol"),
    ];
    expected.sort_unstable();
    assert_eq!(got, expected);
}
