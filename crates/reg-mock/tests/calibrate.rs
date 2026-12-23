//! `reg-mock calibrate` at its CLI boundary (#3018): a hand-written gated package, project
//! and rules in `fixtures/calibrate/` → the draft in `expected_draft.json` and the
//! `(code, at)` of each note in `expected_notes.json`, both worked out by hand. The five
//! things the rules cannot take as published are in it (codes to type in, `(other)` with
//! and without codes to spread over, a year without a code list, quantiles of the period
//! column and of year-split dates, sentinels among the codes). Fails if a published figure
//! is carried wrongly or a suppressed one filled in, if a row mean ignores the stated
//! number of persons or is changed when the delivery's coverage is not stated, if the
//! draft stops compiling or stops being the same bytes, if a folder that is no gated
//! `aggregates` export is read, or if the rules file can be written over.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};

fn fixture(rel: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/calibrate")
        .join(rel)
}

fn read(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap_or_else(|e| panic!("{}: {e}", path.display())))
        .expect("valid JSON")
}

/// The fixture's answers, with the hash of its project.
fn write_answers(dir: &Path) {
    let project = reg_core::project::check(&read(&fixture("project.json"))).expect("a project");
    let hash = reg_core::project::project_hash(&project);
    for rel in [
        "order.json",
        "segments/vard-0001.json",
        "values/civil-0001.json",
        "values/ssyk-0001.json",
    ] {
        let text = fs::read_to_string(fixture("answers").join(rel)).expect("an answer");
        let path = dir.join(rel);
        fs::create_dir_all(path.parent().expect("a folder")).expect("mkdir");
        fs::write(path, text.replace("PROJECT_HASH", &hash)).expect("write");
    }
}

fn write_parquet(path: &Path, columns: Vec<(&str, ArrayRef)>) {
    let batch = RecordBatch::try_from_iter_with_nullable(
        columns.into_iter().map(|(name, array)| (name, array, true)),
    )
    .expect("a batch");
    let file = fs::File::create(path).expect("create");
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).expect("writer");
    writer.write(&batch).expect("write");
    writer.close().expect("close");
}

fn strings(rows: &[Value], i: usize) -> ArrayRef {
    Arc::new(StringArray::from_iter(rows.iter().map(|r| r[i].as_str())))
}

fn integers(rows: &[Value], i: usize) -> ArrayRef {
    Arc::new(Int64Array::from_iter(rows.iter().map(|r| r[i].as_i64())))
}

/// `package.json` as the gate writes a package: a receipt and two Parquet files.
fn write_package(dir: &Path) {
    let package = read(&fixture("package.json"));
    fs::create_dir_all(dir).expect("mkdir");
    fs::write(dir.join("receipt.json"), package["receipt"].to_string()).expect("receipt");
    let counts = package["counts"].as_array().expect("rows");
    let names = package["counts_columns"].as_array().expect("names");
    let columns = names.iter().enumerate().map(|(i, name)| {
        let name = name.as_str().expect("a name");
        let array = if ["year", "n_persons", "n_units"].contains(&name) {
            integers(counts, i)
        } else {
            strings(counts, i)
        };
        (name, array)
    });
    write_parquet(&dir.join("counts.parquet"), columns.collect());
    let quantiles = package["quantiles"].as_array().expect("rows");
    let table: ArrayRef = Arc::new(StringArray::from(vec!["describe"; quantiles.len()]));
    let mut columns = vec![
        ("table", table),
        ("group_1", strings(quantiles, 0)),
        ("variable", strings(quantiles, 1)),
    ];
    for (i, name) in (2..).zip(["p10", "p25", "p50", "p75", "p90"]) {
        let values: ArrayRef = Arc::new(Float64Array::from_iter(
            quantiles.iter().map(|r| r[i].as_f64()),
        ));
        columns.push((name, values));
    }
    write_parquet(&dir.join("quantiles.parquet"), columns);
}

fn reg_mock(args: &[&str], paths: &[&Path]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_reg-mock"));
    command.arg(args[0]);
    for (flag, path) in args[1..].iter().zip(paths) {
        command.arg(flag).arg(path);
    }
    command.output().expect("runs reg-mock")
}

fn refusal(output: &Output) -> String {
    assert_eq!(output.status.code(), Some(2), "not refused");
    let stderr: Value = serde_json::from_slice(&output.stderr).expect("refusals");
    stderr["refusals"][0]["code"]
        .as_str()
        .expect("a code")
        .to_owned()
}

/// The fixtures laid out in a folder of their own.
struct Case {
    tmp: PathBuf,
    package: PathBuf,
    rules: PathBuf,
}

impl Case {
    fn new(name: &str) -> Self {
        let tmp = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
        let _ = fs::remove_dir_all(&tmp);
        write_answers(&tmp.join("answers"));
        let package = tmp.join("2026-01-02-describe");
        write_package(&package);
        let rules = tmp.join("mock_rules.json");
        fs::copy(fixture("rules.json"), &rules).expect("copy");
        Self {
            tmp,
            package,
            rules,
        }
    }

    fn calibrate(&self, out: &Path, persons: Option<&str>) -> Output {
        let project = fixture("project.json");
        let answers = self.tmp.join("answers");
        let mut flags = vec![
            "calibrate",
            "--project",
            "--rules",
            "--answers",
            "--package",
            "--out",
        ];
        let mut values = vec![&*project, &*self.rules, &*answers, &*self.package, out];
        if let Some(persons) = persons {
            flags.push("--persons");
            values.push(Path::new(persons));
        }
        reg_mock(&flags, &values)
    }
}

/// The notes a run printed.
fn notes(output: &Output) -> Vec<Value> {
    let printed: Value = serde_json::from_slice(&output.stdout).expect("notes");
    printed["warnings"].as_array().expect("notes").clone()
}

fn succeeded(output: Output) -> Output {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

#[test]
fn a_package_calibrates_to_the_expected_draft() {
    let case = Case::new("reg-mock-calibrate");
    let draft = case.tmp.join("mock_rules.draft.json");
    let first = succeeded(case.calibrate(&draft, Some("national")));
    assert_eq!(read(&draft), read(&fixture("expected_draft.json")));

    let notes = notes(&first);
    let mut found: Vec<Value> = notes.iter().map(|n| json!([n["code"], n["at"]])).collect();
    found.sort_by_key(Value::to_string);
    assert_eq!(json!(found), read(&fixture("expected_notes.json")));
    // The code the person has to add to the project is named.
    assert!(
        notes.iter().any(|n| n["message"]
            .as_str()
            .is_some_and(|m| m.contains("manual.codes") && m.contains("Y7"))),
        "{notes:?}"
    );

    let again = case.tmp.join("again.json");
    let second = succeeded(case.calibrate(&again, Some("national")));
    assert_eq!(second.stdout, first.stdout);
    assert_eq!(fs::read(&again).unwrap(), fs::read(&draft).unwrap());

    succeeded(reg_mock(
        &["compile", "--project", "--rules", "--answers", "--out"],
        &[
            &fixture("project.json"),
            &draft,
            &case.tmp.join("answers"),
            &case.tmp.join("spec.json"),
        ],
    ));

    let before = fs::read(&case.rules).unwrap();
    assert_eq!(refusal(&case.calibrate(&case.rules, None)), "calibrate_out");
    assert_eq!(fs::read(&case.rules).unwrap(), before);

    fs::write(
        case.package.join("receipt.json"),
        r#"{"schema": {"name": "aggregates", "version": 4}}"#,
    )
    .unwrap();
    assert_eq!(refusal(&case.calibrate(&draft, None)), "package_invalid");
}

#[test]
fn the_stated_coverage_sets_the_row_means() {
    let case = Case::new("reg-mock-calibrate-coverage");

    // 40 000 000 persons, resident in each year: vard's 10 486 941 rows over two years,
    // and pers's 30 000 000 over one.
    let some = case.tmp.join("some.json");
    succeeded(case.calibrate(&some, Some("40000000")));
    let some = read(&some);
    let mean = |source: &str| some["sources"][source]["rows_per_unit"]["mean"].clone();
    assert_eq!((mean("vard"), mean("pers")), (json!(0.1311), json!(0.75)));

    // Coverage not stated: the rules' means stand, and the columns are carried as before.
    let unstated = case.tmp.join("unstated.json");
    let output = succeeded(case.calibrate(&unstated, None));
    let mut expected = read(&fixture("expected_draft.json"));
    for source in ["vard", "pers"] {
        expected["sources"][source]["rows_per_unit"] = json!({ "mean": 3.0, "reason": "a guess" });
    }
    assert_eq!(read(&unstated), expected);
    let listed: Vec<Value> = notes(&output)
        .iter()
        .filter(|n| {
            n["at"]
                .as_str()
                .is_some_and(|at| at.ends_with("rows_per_unit"))
        })
        .map(|n| json!([n["code"], n["at"]]))
        .collect();
    assert_eq!(
        json!(listed),
        json!([
            ["not_carried", "/sources/vard/rows_per_unit"],
            ["not_carried", "/sources/pers/rows_per_unit"]
        ])
    );
}
