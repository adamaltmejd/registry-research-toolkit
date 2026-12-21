//! Project delivery facts (`delivery`, `stored`, `unit`, `unit_key`, #2597) at the
//! `reg-mock compile` + `generate` CLI boundary (`ARCHITECTURE.md`, "Boundaries and
//! oracles"): allowed twin beside its refusal twin. A regression that stops reading
//! `delivery.{path,file,files,layout,period}`, `stored.{name,type}`, `unit` or
//! `unit_key` from `project_data.json`, duplicates an unbound row key when its variable
//! is bound with `stored.name`, fails to write files into `delivery.path` with a
//! per-folder `mock_manifest.json`, or drops any refusal (`unit_disagrees`,
//! `unit_key_unknown`, `delivery_file_unknown`, `delivery_period_column_unknown`,
//! `key_column_conflict`) fails here.

use std::path::Path;
use std::process::{Command, Output};

use reg_core::manifest::Encoding;
use reg_mock::spec::{Attribute, Separator, Spec, TextEncoding, TextExtension, Unit};
use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct LocatedRefusal {
    code: String,
    at: String,
}

fn compile(project: &Path, rules: &Path, answers: &Path, out: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .args([
            "compile",
            "--project",
            project.to_str().unwrap(),
            "--rules",
            rules.to_str().unwrap(),
            "--answers",
            answers.to_str().unwrap(),
            "--out",
            out.to_str().unwrap(),
        ])
        .output()
        .expect("runs reg-mock compile")
}

#[test]
fn delivery_facts_compile_generate_and_refuse_violations() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/delivery");
    let out_dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-delivery");
    let _ = std::fs::remove_dir_all(&out_dir);
    std::fs::create_dir_all(&out_dir).expect("tmp dir");

    let spec_path = out_dir.join("spec.json");
    let ok = compile(
        &fixture.join("project_ok.json"),
        &fixture.join("rules_ok.json"),
        &fixture.join("answers_ok"),
        &spec_path,
    );
    assert!(
        ok.status.success(),
        "allowed twin refused: {}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let spec: Spec = serde_json::from_slice(&std::fs::read(&spec_path).expect("spec written"))
        .expect("valid spec");
    assert_eq!(spec.files.len(), 2);
    assert_eq!(spec.files[0].path.as_deref(), Some("raw/scb"));
    assert_eq!(spec.files[0].name, "lisa_2019");
    assert_eq!(spec.files[1].path.as_deref(), Some("raw/scb"));
    assert_eq!(spec.files[1].name, "LISA_2020_rev");
    for file in &spec.files {
        assert_eq!(file.unit, Unit::Person);
        let text = file.text.as_ref().expect("delivery.layout applied");
        assert_eq!(text.extension, TextExtension::Txt);
        assert_eq!(text.separator, Separator::Tab);
        assert_eq!(text.encoding, TextEncoding::Windows1252);
        let names: Vec<&str> = file.columns.iter().map(|c| c.name.as_str()).collect();
        // Bound `scb/lisa/personnr` merges with the unbound row key under `lopnr`.
        assert_eq!(names, vec!["lopnr", "start_dt", "stop_dt", "tag"]);
        assert_eq!(file.columns[0].attribute, Some(Attribute::PersonKey));
        assert_eq!(
            file.columns[0]
                .storage
                .as_ref()
                .and_then(|s| s.dtype.as_deref()),
            Some("bigint")
        );
        assert_eq!(file.columns[1].attribute, Some(Attribute::Year));
        assert_eq!(file.columns[1].encoding, Some(Encoding::Yyyymmdd));
        assert_eq!(file.columns[2].attribute, Some(Attribute::YearEnd));
        assert_eq!(file.columns[2].encoding, Some(Encoding::Yyyymmdd));
        assert_eq!(
            file.columns[3]
                .storage
                .as_ref()
                .and_then(|s| s.dtype.as_deref()),
            Some("varchar")
        );
    }

    let data_dir = out_dir.join("data");
    let generated = Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .args([
            "generate",
            "--spec",
            spec_path.to_str().unwrap(),
            "--out",
            data_dir.to_str().unwrap(),
            "--seed",
            "1",
            "--persons",
            "20",
        ])
        .output()
        .expect("runs reg-mock generate");
    assert!(
        generated.status.success(),
        "generate failed: {}",
        String::from_utf8_lossy(&generated.stderr)
    );
    let sub = data_dir.join("raw/scb");
    assert!(sub.join("lisa_2019.txt").is_file());
    assert!(sub.join("LISA_2020_rev.txt").is_file());
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(sub.join("mock_manifest.json")).expect("manifest"))
            .expect("manifest JSON");
    let listed: Vec<&str> = manifest["files"]
        .as_array()
        .expect("files array")
        .iter()
        .map(|f| f["file"].as_str().expect("file"))
        .collect();
    assert_eq!(listed, vec!["lisa_2019.txt", "LISA_2020_rev.txt"]);
    assert_refusals(&fixture, &out_dir);
}

fn assert_refusals(fixture: &Path, out_dir: &Path) {
    let bad_path = out_dir.join("bad.json");
    let refused = compile(
        &fixture.join("project_refused.json"),
        &fixture.join("rules_refused.json"),
        &fixture.join("answers_refused"),
        &bad_path,
    );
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
