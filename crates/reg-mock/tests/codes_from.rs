//! Project lookup codes (`codes_from`, #2961 part 2) at the `reg-mock compile` CLI
//! boundary (`ARCHITECTURE.md`, "Boundaries and oracles"): allowed twin beside its
//! refusal twin, checked against fixture data oracles (`expected_ok.json` and
//! `expected_refusals.json`). A regression that drops any path check (`..` staying
//! inside, an absolute path inside the rules folder, or an escaping symlink), reorders
//! or drops lookup codes, breaks valid multi-line labels, ignores the optional label
//! column, accepts malformed quoting or empty/duplicate/missing-column CSVs, lets
//! `codes` and `codes_from` coexist, lets `codes_from` replace a manual column's
//! `manual.codes`, or allows `codes_from` on an identifier fails here. So does a compile
//! that draws made-up values without saying so (`expected_warnings.json`): a linked column
//! without codes, a coded number column listing only `.` or a catalog date held as text
//! with no encoding left unwarned, or a warning on a column whose codes, encoding or date
//! quantiles the user has stated.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use reg_mock::spec::{Code, Spec};
use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Located {
    code: String,
    at: String,
}

/// The `(code, at)` of each refusal or warning in `items`.
fn located(items: &Value) -> Vec<Located> {
    items
        .as_array()
        .expect("an array")
        .iter()
        .map(|item| Located {
            code: item["code"].as_str().expect("code").to_owned(),
            at: item["at"].as_str().expect("at").to_owned(),
        })
        .collect()
}

fn run_compile(fixture: &Path, rules: &Path, out: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .args([
            "compile",
            "--project",
            fixture.join("project_data.json").to_str().unwrap(),
            "--rules",
            rules.to_str().unwrap(),
            "--answers",
            fixture.join("answers").to_str().unwrap(),
            "--out",
            out.to_str().unwrap(),
        ])
        .output()
        .expect("runs reg-mock compile")
}

/// Stage the refusal rules in `out_dir` with `OutsideAbs` pointing to the canonical
/// absolute path of the in-folder `lookup/sjukhus.csv`, so removing the absolute-path
/// lexical check fails the test rather than falling through to canonicalize containment.
fn stage_refused_rules(fixture: &Path, out_dir: &Path) -> PathBuf {
    let staged_lookup = out_dir.join("rules/lookup");
    std::fs::create_dir_all(&staged_lookup).expect("staged lookup dir");
    std::fs::copy(fixture.join("outside.csv"), out_dir.join("outside.csv")).expect("outside.csv");
    for entry in std::fs::read_dir(fixture.join("rules/lookup")).expect("lookup dir") {
        let entry = entry.expect("lookup entry");
        let src = entry.path();
        let dst = staged_lookup.join(entry.file_name());
        let meta = std::fs::symlink_metadata(&src).expect("metadata");
        if meta.file_type().is_symlink() {
            let target = std::fs::read_link(&src).expect("read_link");
            #[cfg(unix)]
            std::os::unix::fs::symlink(&target, &dst).expect("symlink");
            #[cfg(not(unix))]
            std::fs::copy(&src, &dst).expect("copy symlink target");
        } else {
            std::fs::copy(&src, &dst).expect("copy lookup csv");
        }
    }
    let abs_in_folder = staged_lookup
        .join("sjukhus.csv")
        .canonicalize()
        .expect("canonical sjukhus.csv");
    let template = std::fs::read_to_string(fixture.join("rules/rules_refused.json"))
        .expect("rules_refused.json");
    let abs_json = serde_json::to_string(abs_in_folder.to_str().unwrap()).expect("json path");
    let rendered = template.replace("\"__ABS_IN_FOLDER_CSV__\"", &abs_json);
    let rules_path = out_dir.join("rules/rules_refused.json");
    std::fs::write(&rules_path, rendered).expect("write staged rules");
    rules_path
}

#[test]
fn codes_from_compiles_allowed_lookup_and_refuses_violations() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/codes_from");
    let out_dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-codes-from");
    let _ = std::fs::remove_dir_all(&out_dir);
    std::fs::create_dir_all(&out_dir).expect("tmp dir");

    let spec_path = out_dir.join("spec.json");
    let ok = run_compile(&fixture, &fixture.join("rules/rules_ok.json"), &spec_path);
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
    let printed: Value = serde_json::from_slice(&ok.stdout).expect("warnings JSON");
    let mut warned = located(&printed["warnings"]);
    warned.sort();
    let expected_warnings: Vec<Located> = serde_json::from_slice(
        &std::fs::read(fixture.join("expected_warnings.json")).expect("expected_warnings"),
    )
    .expect("valid expected_warnings");
    assert_eq!(warned, expected_warnings);

    let refused_rules = stage_refused_rules(&fixture, &out_dir);
    let bad_path = out_dir.join("bad.json");
    let refused = run_compile(&fixture, &refused_rules, &bad_path);
    assert_eq!(refused.status.code(), Some(2));
    assert!(!bad_path.exists());
    let body: Value = serde_json::from_slice(&refused.stderr).expect("refusal JSON");
    let mut got = located(&body["refusals"]);
    got.sort();
    let mut expected: Vec<Located> = serde_json::from_slice(
        &std::fs::read(fixture.join("expected_refusals.json")).expect("expected_refusals"),
    )
    .expect("valid expected_refusals");
    expected.sort();
    assert_eq!(got, expected);
}
