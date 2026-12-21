//! `reg-mock describe` CLI boundary (#2984): allowed twin (deterministic ASCII output,
//! baked spec with ruling-7 statistics classes, `statistics_override` warning naming the
//! column and stating its values will appear as labels) beside refusal twin
//! (`identifier_statistics` on a catalog identifier, `unit_key_unknown`).
//! Fails if `reg-mock describe` stops emitting ASCII-only R with non-ASCII names escaped,
//! drops ruling-7 classification or the `statistics_override` warning, stops refusing
//! `statistics` on catalog identifiers, or diverges across repeated runs.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct LocatedRefusal {
    code: String,
    at: String,
}

fn fixture(rel: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/describe")
        .join(rel)
}

fn run_describe(project: &Path, answers: &Path, out: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .args([
            "describe",
            "--project",
            project.to_str().unwrap(),
            "--answers",
            answers.to_str().unwrap(),
            "--out",
            out.to_str().unwrap(),
        ])
        .output()
        .expect("runs reg-mock describe")
}

/// Extract and parse the JSON spec baked into `DESCRIBE_SPEC_JSON <- "..."`.
fn extract_baked_spec(script: &str) -> Value {
    let prefix = "DESCRIBE_SPEC_JSON <- ";
    let line = script
        .lines()
        .find(|l| l.starts_with(prefix))
        .expect("DESCRIBE_SPEC_JSON assignment");
    let r_literal = &line[prefix.len()..];
    // R double-quoted string with `\"`, `\\`, `\n`, `\r`, `\t` uses the exact same
    // escape syntax as a JSON string literal.
    let json_text: String = serde_json::from_str(r_literal).expect("decodes R string literal");
    serde_json::from_str(&json_text).expect("parses baked spec JSON")
}

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("reg-mock-describe-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn describe_emits_ascii_script_with_baked_spec_and_override_warning() {
    let dir = scratch("ok");
    let out1 = dir.join("describe_1.R");
    let out2 = dir.join("describe_2.R");

    let res1 = run_describe(&fixture("project_ok.json"), &fixture("answers_ok"), &out1);
    assert!(
        res1.status.success(),
        "expected exit 0, got {:?}; stderr: {}",
        res1.status.code(),
        String::from_utf8_lossy(&res1.stderr)
    );
    let res2 = run_describe(&fixture("project_ok.json"), &fixture("answers_ok"), &out2);
    assert!(res2.status.success());

    let bytes1 = std::fs::read(&out1).unwrap();
    let bytes2 = std::fs::read(&out2).unwrap();
    assert_eq!(bytes1, bytes2, "describe output must be byte-identical");
    let script = String::from_utf8(bytes1).unwrap();
    assert!(
        script.is_ascii(),
        "describe_data.R must be strictly ASCII for MONA code page 1252"
    );

    let spec = extract_baked_spec(&script);
    let expected: Value =
        serde_json::from_slice(&std::fs::read(fixture("expected_ok.json")).unwrap()).unwrap();
    assert_eq!(spec["files"], expected["files"]);

    let stdout: Value = serde_json::from_slice(&res1.stdout).expect("warnings JSON on stdout");
    let warnings = stdout["warnings"].as_array().expect("warnings array");
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0]["code"], "statistics_override");
    let msg = warnings[0]["message"].as_str().unwrap();
    assert!(
        msg.contains("Fritext") && msg.contains("labels in the export"),
        "warning must name overridden column and warn about labels: {msg}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn describe_refuses_statistics_on_catalog_identifier_and_unknown_unit_key() {
    let dir = scratch("refused");
    let out = dir.join("describe.R");

    let res = run_describe(
        &fixture("project_refused.json"),
        &fixture("answers_refused"),
        &out,
    );
    assert_eq!(res.status.code(), Some(2));
    assert!(!out.exists(), "refused describe must not write output file");

    let body: Value = serde_json::from_slice(&res.stderr).expect("refusals JSON on stderr");
    let mut got: Vec<LocatedRefusal> =
        serde_json::from_value(body["refusals"].clone()).expect("refusals list");
    got.sort();
    let mut expected: Vec<LocatedRefusal> =
        serde_json::from_slice(&std::fs::read(fixture("expected_refusals.json")).unwrap()).unwrap();
    expected.sort();
    assert_eq!(got, expected);
    let _ = std::fs::remove_dir_all(&dir);
}
