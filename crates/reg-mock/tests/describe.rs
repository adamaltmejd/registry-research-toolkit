//! `reg-mock describe` public boundary (#2984): allowed twin (deterministic ASCII output,
//! `statistics_override` warning naming the column and stating its values will appear as
//! labels, and end-to-end execution of the generated job through the pinned export gate
//! and review renderer on a synthetic mock delivery) beside refusal twin
//! (`identifier_statistics` on a catalog identifier, `unit_key_unknown`).
//! Fails if `reg-mock describe` stops emitting byte-identical ASCII-only R, drops the
//! `statistics_override` warning, stops refusing `statistics` on catalog identifiers, or
//! lets a protected identifier, unoverridden free text, or sub-floor code leak into the
//! gated export or review copies, or drops discrete quantiles / `discrete_outcome` flags.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct LocatedRefusal {
    code: String,
    at: String,
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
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

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("reg-mock-describe-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

/// True when `Rscript` and the packages `describe_data.R` requires are installed locally.
fn r_runtime_available() -> bool {
    Command::new("Rscript")
        .args([
            "-e",
            "pkgs <- c('DBI','duckdb','data.table','haven','arrow','jsonlite','openssl'); \
             quit(status = if (all(vapply(pkgs, requireNamespace, logical(1), quietly = TRUE))) 0L else 1L)",
        ])
        .status()
        .is_ok_and(|s| s.success())
}

/// Write a 30-person synthetic mock `lisa_2021.parquet` matching `project_ok.json`
/// (`PersonNr` identifier, `Kön` coded with a sub-floor rare code, `Inkomst` integer 1..30,
/// `StartDat` yyyymmdd, `Fritext` overridden to code, `Kommentar` unoverridden free text).
fn write_synthetic_lisa_parquet(path: &Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("PersonNr", DataType::Utf8, false),
        Field::new("K\u{00f6}n", DataType::Utf8, false),
        Field::new("Inkomst", DataType::Int32, false),
        Field::new("StartDat", DataType::Int32, false),
        Field::new("Fritext", DataType::Utf8, false),
        Field::new("Kommentar", DataType::Utf8, false),
    ]));
    let ids: Vec<String> = (1..=30).map(|i| format!("{}", 900_000_000 + i)).collect();
    let sex: Vec<&str> = (1..=30)
        .map(|i| {
            if i <= 14 {
                "1"
            } else if i <= 28 {
                "2"
            } else {
                "RARE9"
            }
        })
        .collect();
    let income: Vec<i32> = (1..=30).collect();
    let start_dat: Vec<i32> = vec![20_210_615; 30];
    let fritext: Vec<&str> = vec!["alpha"; 30];
    let kommentar: Vec<&str> = vec!["SECRET_FREE_TEXT"; 30];

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(StringArray::from(sex)),
            Arc::new(Int32Array::from(income)),
            Arc::new(Int32Array::from(start_dat)),
            Arc::new(StringArray::from(fritext)),
            Arc::new(StringArray::from(kommentar)),
        ],
    )
    .expect("synthetic batch");

    let props = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![KeyValue::new(
            "reg_mock".to_owned(),
            "Synthetic mock data from reg-mock: not real records".to_owned(),
        )]))
        .build();
    let file = File::create(path).expect("create parquet");
    let mut writer = ArrowWriter::try_new(file, schema, Some(props)).expect("parquet writer");
    writer.write(&batch).expect("write batch");
    writer.close().expect("close parquet");
}

fn read_parquet_batches(path: &Path) -> Vec<RecordBatch> {
    let file = File::open(path).unwrap_or_else(|e| panic!("open {}: {e}", path.display()));
    ParquetRecordBatchReaderBuilder::try_new(file)
        .expect("parquet reader builder")
        .build()
        .expect("parquet reader")
        .map(|b| b.expect("parquet batch"))
        .collect()
}

fn string_col<'a>(batch: &'a RecordBatch, name: &str) -> &'a StringArray {
    batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("missing string column {name}"))
        .as_string::<i32>()
}

fn assert_gated_export(export_dir: &Path, review_dir: &Path) {
    assert!(export_dir.join("receipt.json").is_file());

    // Assert counts.parquet at the public gated boundary.
    let mut codes_seen: Vec<(String, String)> = Vec::new();
    let mut present_cols: BTreeSet<String> = BTreeSet::new();
    let mut coverage_years: BTreeSet<(String, i64)> = BTreeSet::new();
    let mut key_cols: BTreeSet<String> = BTreeSet::new();
    for batch in read_parquet_batches(&export_dir.join("counts.parquet")) {
        let tbl = string_col(&batch, "table");
        let year = batch
            .column_by_name("year")
            .unwrap()
            .as_primitive::<Int64Type>();
        let g1 = string_col(&batch, "group_1");
        let g2 = string_col(&batch, "group_2");
        let g3 = string_col(&batch, "group_3");
        for i in 0..batch.num_rows() {
            for col in [tbl, g1, g2, g3] {
                if !col.is_null(i) {
                    let v = col.value(i);
                    assert!(!v.contains("SECRET_FREE_TEXT"), "free text leaked: {v}");
                    assert!(!v.contains("RARE9"), "sub-floor code leaked: {v}");
                    assert!(!v.contains("9000000"), "identifier value leaked: {v}");
                }
            }
            match tbl.value(i) {
                "describe_codes" => {
                    codes_seen.push((g2.value(i).to_owned(), g3.value(i).to_owned()));
                }
                "describe_present" => {
                    present_cols.insert(g2.value(i).to_owned());
                }
                "describe_coverage" if !year.is_null(i) => {
                    coverage_years.insert((g2.value(i).to_owned(), year.value(i)));
                }
                "describe_keys" => {
                    key_cols.insert(g2.value(i).to_owned());
                }
                _ => {}
            }
        }
    }
    assert_eq!(
        codes_seen,
        vec![
            ("K\u{00f6}n".to_owned(), "1".to_owned()),
            ("K\u{00f6}n".to_owned(), "2".to_owned()),
            ("Fritext".to_owned(), "alpha".to_owned()),
        ],
        "codes must include floored catalog and overridden columns only, sorted by code"
    );
    assert!(present_cols.contains("Inkomst"));
    assert!(!present_cols.contains("Kommentar"));
    assert!(!present_cols.contains("PersonNr"));
    assert!(coverage_years.contains(&("StartDat".to_owned(), 2021)));
    assert!(key_cols.contains("PersonNr"));

    // Assert discrete (type = 1) quantiles for Inkomst (1..30 -> p50 = 15, not 15.5) and StartDat.
    let mut q_p50: BTreeMap<String, f64> = BTreeMap::new();
    for batch in read_parquet_batches(&export_dir.join("quantiles.parquet")) {
        let var = string_col(&batch, "variable");
        let p50 = batch
            .column_by_name("p50")
            .unwrap()
            .as_primitive::<Float64Type>();
        for i in 0..batch.num_rows() {
            q_p50.insert(var.value(i).to_owned(), p50.value(i));
        }
    }
    assert_eq!(q_p50.get("Inkomst"), Some(&15.0));
    assert!(q_p50.contains_key("StartDat"));

    // Assert MONA review copies received the verified gate review (including discrete_outcome).
    let stats_review = fs::read_to_string(review_dir.join("statistics.csv")).unwrap();
    let quant_review = fs::read_to_string(review_dir.join("quantiles.csv")).unwrap();
    for review_csv in [&stats_review, &quant_review] {
        assert!(
            review_csv.contains("discrete_outcome"),
            "MONA review copy must carry discrete_outcome from gate review:\n{review_csv}"
        );
        assert!(!review_csv.contains("SECRET_FREE_TEXT"));
        assert!(!review_csv.contains("RARE9"));
        assert!(!review_csv.contains("9000000"));
    }
}

#[test]
fn describe_emits_ascii_script_with_override_warning_and_gates_synthetic_delivery() {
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

    let bytes1 = fs::read(&out1).unwrap();
    let bytes2 = fs::read(&out2).unwrap();
    assert_eq!(bytes1, bytes2, "describe output must be byte-identical");
    assert!(
        bytes1.is_ascii(),
        "describe_data.R must be strictly ASCII for MONA code page 1252"
    );

    let stdout: Value = serde_json::from_slice(&res1.stdout).expect("warnings JSON on stdout");
    let warnings = stdout["warnings"].as_array().expect("warnings array");
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0]["code"], "statistics_override");
    let msg = warnings[0]["message"].as_str().unwrap();
    assert!(
        msg.contains("Fritext") && msg.contains("labels in the export"),
        "warning must name overridden column and warn about labels: {msg}"
    );

    if r_runtime_available() {
        let proj = dir.join("project");
        let src_dir = proj.join("src");
        let mock_dir = proj.join(".regkit/mock-data");
        fs::create_dir_all(&src_dir).unwrap();
        fs::create_dir_all(&mock_dir).unwrap();

        let setup = repo_root().join("plugins/regkit/skills/project-setup");
        fs::copy(setup.join("template/run.R"), proj.join("run.R")).unwrap();
        for name in ["disclosure.R", "staging.R", "inputs.R", "review.R"] {
            fs::copy(setup.join("template/src").join(name), src_dir.join(name)).unwrap();
        }
        for name in [
            "export_gate.R",
            "cell_key.R",
            "aggregates.schema.json",
            "aggregates-min10.policy.json",
        ] {
            fs::copy(setup.join("pinned").join(name), src_dir.join(name)).unwrap();
        }
        fs::copy(&out1, proj.join("describe_data.R")).unwrap();

        write_synthetic_lisa_parquet(&mock_dir.join("lisa_2021.parquet"));
        fs::write(
            mock_dir.join("mock_manifest.json"),
            r#"{"files":[{"file":"lisa_2021.parquet"}]}"#,
        )
        .unwrap();

        let run = Command::new("Rscript")
            .arg("describe_data.R")
            .current_dir(&proj)
            .output()
            .expect("runs Rscript describe_data.R");
        assert!(
            run.status.success(),
            "describe_data.R failed (exit {:?}); stdout:\n{}\nstderr:\n{}",
            run.status.code(),
            String::from_utf8_lossy(&run.stdout),
            String::from_utf8_lossy(&run.stderr)
        );
        assert_gated_export(
            &proj.join("output/mock/describe/export"),
            &proj.join("output/mock/describe/review"),
        );
    }

    let _ = fs::remove_dir_all(&dir);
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
        serde_json::from_slice(&fs::read(fixture("expected_refusals.json")).unwrap()).unwrap();
    expected.sort();
    assert_eq!(got, expected);
    let _ = fs::remove_dir_all(&dir);
}
