//! Project delivery facts (`delivery`, `stored`, `unit`, `unit_key`, #2597) at the
//! `reg-mock compile` + `generate` CLI boundaries (`ARCHITECTURE.md`, "Boundaries and
//! oracles"): allowed twin beside compile and saved-spec refusal twins, with every
//! expectation in reviewed JSON fixtures (`expected_ok.json`, `expected_refusals.json`,
//! `expected_spec_refusals.json`). A regression that stops reading
//! `delivery.{path,file,files,layout,period}`, `stored.{name,type}`, `unit` or
//! `unit_key` from `project_data.json`, duplicates an unbound row key when its variable
//! is bound with `stored.name`, fails to write files into `delivery.path` with a
//! per-folder `mock_manifest.json`, lets renames collapse distinct columns
//! (`column_name_collision`), accepts incompatible period encodings
//! (`period_encoding_incompatible`), unordered pool-backed period endpoints
//! (`period_order_invalid`), or inexact `birth_date`/`death_date` storage
//! (`date_storage_incompatible`), allows a source without `unit` (`unit_missing`),
//! drops any other refusal (`unit_key_unknown`, `delivery_file_unknown`,
//! `delivery_period_column_unknown`, `key_column_conflict`), or drops the saved-spec
//! runner-file guard (`layout_on_runner_files`, `path_on_runner_files`) while still
//! allowing manual files in a delivery spec fails here.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use reg_core::manifest::Encoding;
use reg_mock::spec::{Attribute, Separator, Spec, SpecFile, TextEncoding, TextExtension, Unit};
use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct LocatedRefusal {
    code: String,
    at: String,
}

#[derive(Debug, Deserialize)]
struct ExpectedFile {
    unit: Unit,
    text: Option<ExpectedText>,
    columns: BTreeMap<String, ExpectedColumn>,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct ExpectedText {
    extension: TextExtension,
    separator: Separator,
    encoding: TextEncoding,
}

#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
struct ExpectedColumn {
    attribute: Option<Attribute>,
    encoding: Option<Encoding>,
    storage: Option<String>,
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

fn generate(spec: &Path, out: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .args([
            "generate",
            "--spec",
            spec.to_str().unwrap(),
            "--out",
            out.to_str().unwrap(),
            "--seed",
            "1",
            "--persons",
            "20",
        ])
        .output()
        .expect("runs reg-mock generate")
}

fn relative_file(spec: &Spec, file: &SpecFile) -> String {
    let ext = file.extension(spec.format);
    match &file.path {
        Some(rel) => format!("{rel}/{}.{ext}", file.name),
        None => format!("{}.{ext}", file.name),
    }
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
    let expected_ok: BTreeMap<String, ExpectedFile> = serde_json::from_slice(
        &std::fs::read(fixture.join("expected_ok.json")).expect("expected_ok"),
    )
    .expect("valid expected_ok");

    let by_rel: BTreeMap<String, &SpecFile> = spec
        .files
        .iter()
        .map(|f| (relative_file(&spec, f), f))
        .collect();
    assert_eq!(
        by_rel.len(),
        spec.files.len(),
        "distinct relative filenames"
    );
    assert_eq!(
        by_rel.keys().cloned().collect::<BTreeSet<_>>(),
        expected_ok.keys().cloned().collect::<BTreeSet<_>>()
    );
    for (rel, exp) in &expected_ok {
        let file = by_rel[rel];
        assert_eq!(file.unit, exp.unit, "{rel}: unit");
        let got_text = file.text.as_ref().map(|t| ExpectedText {
            extension: t.extension,
            separator: t.separator,
            encoding: t.encoding,
        });
        assert_eq!(got_text, exp.text, "{rel}: text layout");
        let got_cols: BTreeMap<String, ExpectedColumn> = file
            .columns
            .iter()
            .map(|c| {
                (
                    c.name.clone(),
                    ExpectedColumn {
                        attribute: c.attribute,
                        encoding: c.encoding,
                        storage: c.storage.as_ref().and_then(|s| s.dtype.clone()),
                    },
                )
            })
            .collect();
        assert_eq!(
            got_cols.len(),
            file.columns.len(),
            "{rel}: distinct columns"
        );
        assert_eq!(got_cols, exp.columns, "{rel}: columns");
    }

    assert_generated_files(&spec_path, &out_dir.join("data"), &expected_ok);
    assert_refusals(&fixture, &out_dir);
    assert_spec_refusals(&fixture, &out_dir);
}

fn assert_generated_files(
    spec_path: &Path,
    data_dir: &Path,
    expected_ok: &BTreeMap<String, ExpectedFile>,
) {
    let generated = generate(spec_path, data_dir);
    assert!(
        generated.status.success(),
        "generate failed: {}",
        String::from_utf8_lossy(&generated.stderr)
    );
    let mut expected_by_folder: BTreeMap<PathBuf, BTreeSet<String>> = BTreeMap::new();
    for rel in expected_ok.keys() {
        let path = data_dir.join(rel);
        assert!(path.is_file(), "expected generated file {rel}");
        let rel_path = Path::new(rel);
        let folder = rel_path.parent().unwrap_or(Path::new("")).to_path_buf();
        let file_name = rel_path
            .file_name()
            .expect("file name")
            .to_str()
            .expect("utf-8")
            .to_owned();
        expected_by_folder
            .entry(folder)
            .or_default()
            .insert(file_name);
    }
    for (folder, expected_members) in expected_by_folder {
        let manifest_path = data_dir.join(&folder).join("mock_manifest.json");
        let manifest: Value =
            serde_json::from_slice(&std::fs::read(&manifest_path).expect("manifest"))
                .expect("manifest JSON");
        let arr = manifest["files"].as_array().expect("files array");
        let listed: BTreeSet<String> = arr
            .iter()
            .map(|f| f["file"].as_str().expect("file").to_owned())
            .collect();
        assert_eq!(listed.len(), arr.len(), "no duplicate manifest entries");
        assert_eq!(
            listed,
            expected_members,
            "manifest membership in {}",
            folder.display()
        );
    }
}

fn assert_refusal_output(output: &Output, expected_path: &Path) {
    assert_eq!(output.status.code(), Some(2));
    let body: Value = serde_json::from_slice(&output.stderr).expect("refusal JSON");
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
    let mut expected: Vec<LocatedRefusal> =
        serde_json::from_slice(&std::fs::read(expected_path).expect("expected refusals"))
            .expect("valid expected refusals");
    expected.sort();
    assert_eq!(got, expected);
}

fn assert_refusals(fixture: &Path, out_dir: &Path) {
    let bad_path = out_dir.join("bad.json");
    let refused = compile(
        &fixture.join("project_refused.json"),
        &fixture.join("rules_refused.json"),
        &fixture.join("answers_refused"),
        &bad_path,
    );
    assert!(!bad_path.exists());
    assert_refusal_output(&refused, &fixture.join("expected_refusals.json"));
}

fn assert_spec_refusals(fixture: &Path, out_dir: &Path) {
    let bad_data = out_dir.join("bad-data");
    let refused = generate(&fixture.join("spec_refused.json"), &bad_data);
    assert!(!bad_data.exists());
    assert_refusal_output(&refused, &fixture.join("expected_spec_refusals.json"));
}

/// A variable renamed within a year (`KlBet`, then `Klass`, 1997) gives two columns and a
/// `column_renamed` warning, and one column once its binding states `stored.name`, from
/// the same saved answers: `stored` is nothing the catalog reads (`fetched_project.json`).
/// An edit it does read still makes them stale. A regression that keeps the two columns
/// apart under one stored name, asks for a new fetch after a delivery fact, or accepts
/// answers for another period fails here.
#[test]
fn a_renamed_column_joins_under_its_stored_name_without_a_new_fetch() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/rename");
    let out_dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-rename");
    std::fs::create_dir_all(&out_dir).expect("tmp dir");
    let read = |name: &str| -> Value {
        serde_json::from_slice(&std::fs::read(fixture.join(name)).expect("fixture")).expect("JSON")
    };
    let expected = read("expected.json");
    let run = |project: &Value| {
        let (path, spec) = (out_dir.join("project.json"), out_dir.join("spec.json"));
        std::fs::write(&path, project.to_string()).expect("the project");
        let output = compile(
            &path,
            &fixture.join("rules.json"),
            &fixture.join("answers"),
            &spec,
        );
        (output, spec)
    };

    let mut project = read("project.json");
    for case in ["as_fetched", "stored_name"] {
        if case == "stored_name" {
            project["sources"][0]["bindings"][1]["stored"] = serde_json::json!({"name": "Klass"});
        }
        let (output, spec) = run(&project);
        assert!(
            output.status.success(),
            "{case}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let spec: Spec =
            serde_json::from_slice(&std::fs::read(spec).expect("spec")).expect("a spec");
        let columns: Vec<&str> = spec.files[0]
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        let printed: Value = serde_json::from_slice(&output.stdout).unwrap_or_default();
        let warnings: Vec<String> = printed["warnings"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|w| {
                format!(
                    "{} {}",
                    w["code"].as_str().unwrap(),
                    w["at"].as_str().unwrap()
                )
            })
            .collect();
        assert_eq!(
            serde_json::json!({"columns": columns, "warnings": warnings}),
            expected[case],
            "{case}"
        );
    }

    project["sources"][0]["period"] = serde_json::json!(1997);
    let (stale, _) = run(&project);
    assert_eq!(stale.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&stale.stderr);
    assert!(stderr.contains("\"code\":\"answers_stale\""), "{stderr}");
}
