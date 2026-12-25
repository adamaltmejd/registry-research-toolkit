//! `reg-mock describe` public boundary (#2984): allowed twin (deterministic ASCII output
//! and `statistics_override` warning naming the column and stating its values will appear
//! as labels) beside refusal twin (`identifier_statistics` on a catalog identifier,
//! `unit_key_unknown`), plus an `#[ignore]` end-to-end R test executing the generated job
//! through a pinned export gate and review renderer on a synthetic CSV delivery.
//! Fails if `reg-mock describe` stops emitting byte-identical ASCII-only R, drops the
//! `statistics_override` warning, stops refusing `statistics` on catalog identifiers, or
//! lets a protected identifier, unoverridden free text, or sub-floor code leak into the
//! gated export or review copies, or drops discrete quantiles / `discrete_outcome` flags.
//! Also fails if a column named like a löpnummer but flagged nowhere gets statistics.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, RecordBatch, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use reg_core::sha256_hex;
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

fn run_describe(project: &Path, answers: &Path, out: &Path, figures: &[&str]) -> Output {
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
        .args(figures.iter().flat_map(|f| ["--figures", f]))
        .output()
        .expect("runs reg-mock describe")
}

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("reg-mock-describe-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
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

#[allow(clippy::too_many_lines)]
fn assert_gated_export(export_dir: &Path, review_dir: &Path) {
    assert!(export_dir.join("receipt.json").is_file());

    // Assert counts.parquet at the public gated boundary.
    let mut codes_seen: Vec<(String, String)> = Vec::new();
    let mut present_cols: BTreeSet<String> = BTreeSet::new();
    let mut coverage_years: BTreeSet<(String, i64)> = BTreeSet::new();
    let mut key_cols: BTreeSet<String> = BTreeSet::new();
    let mut header_lines: Vec<String> = Vec::new();
    let mut unlisted_header = None;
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
                    assert!(!v.contains("MOCKNAME"), "a record left as a header: {v}");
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
                "describe_headers" => {
                    header_lines.push(format!("{}: {}", g1.value(i), g2.value(i)));
                }
                "describe_layout"
                    if g1.value(i) == "unlisted_headerless.csv" && g2.value(i) == "header" =>
                {
                    unlisted_header = Some(g3.value(i).to_owned());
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
    // A listed file's header holds every bound column; nothing confirms the unlisted one's.
    assert_eq!(
        header_lines,
        [
            "care_2021.csv: PersonNr,Vardform",
            "care_2022.csv: PersonNr,Vardform",
            "care_2023.csv: PersonNr,Vardform",
            "lisa_2021.csv: PERSONNR,k\u{00f6}n,INKOMST,startdat,FRITEXT,kommentar,atglopnr",
            "visits_2021.csv: PersonNr,Vardform",
        ]
    );
    assert_eq!(unlisted_header.as_deref(), Some("unconfirmed"));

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
    // `AtgLopNr` is an integer nothing flags: only its name keeps it from statistics.
    assert!(!q_p50.contains_key("AtgLopNr"));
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

/// One headerless year costs `visits` the figures of the year that reads. In 2023 a stray
/// quote mark leaves the ids quoted: read unquoted, each person would count as another one.
/// `care` writes its ids with leading zeros, `.0` and a thin space in 2022, which would do the
/// same.
fn assert_sources_withheld(export_dir: &Path) {
    let mut files: Vec<(String, String)> = Vec::new();
    for batch in read_parquet_batches(&export_dir.join("counts.parquet")) {
        let [tbl, g1, g2, g4] =
            ["table", "group_1", "group_2", "group_4"].map(|name| string_col(&batch, name));
        for i in 0..batch.num_rows() {
            let withheld = |source| ["care", "visits"].contains(&source);
            assert!(!withheld(g1.value(i)), "figures in {}", tbl.value(i));
            if tbl.value(i) == "describe_files" && withheld(g2.value(i)) {
                files.push((g1.value(i).to_owned(), g4.value(i).to_owned()));
            }
        }
    }
    files.sort();
    assert_eq!(
        files,
        vec![
            ("care_2021.csv".to_owned(), "unit_key_spellings".to_owned()),
            ("care_2022.csv".to_owned(), "unit_key_spellings".to_owned()),
            ("care_2023.csv".to_owned(), "not_selected".to_owned()),
            ("visits_2021.csv".to_owned(), "source_incomplete".to_owned()),
            ("visits_2022.csv".to_owned(), "headerless".to_owned()),
            ("visits_2023.csv".to_owned(), "read_failed".to_owned()),
        ]
    );
}

#[test]
fn describe_emits_ascii_script_with_override_warning() {
    let dir = scratch("ok");
    let out1 = dir.join("describe_1.R");
    let out2 = dir.join("describe_2.R");

    let res1 = run_describe(
        &fixture("project_ok.json"),
        &fixture("answers_ok"),
        &out1,
        &[],
    );
    assert!(
        res1.status.success(),
        "expected exit 0, got {:?}; stderr: {}",
        res1.status.code(),
        String::from_utf8_lossy(&res1.stderr)
    );
    let res2 = run_describe(
        &fixture("project_ok.json"),
        &fixture("answers_ok"),
        &out2,
        &[],
    );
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
    let by_code: BTreeMap<&str, &str> = warnings
        .iter()
        .map(|w| (w["code"].as_str().unwrap(), w["message"].as_str().unwrap()))
        .collect();
    // Kommentar alone lacks a class: keys, identifiers and period columns are not listed.
    assert_eq!(warnings.len(), 3);
    assert!(by_code["structure_only"].contains("Kommentar"));
    assert!(by_code["identifier_flag_missing"].contains("AtgLopNr"));
    let msg = by_code["statistics_override"];
    assert!(
        msg.contains("Fritext") && msg.contains("labels in the export"),
        "warning must name overridden column and warn about labels: {msg}"
    );

    let _ = fs::remove_dir_all(&dir);
}

/// A `project-setup` project at `proj`; returns the mock data folder. It pins this tree's
/// gate, not the plugin's: that one moves only after a release, and `describe_data.R`
/// writes the schema of the gate beside it.
fn set_up_project(proj: &Path) -> PathBuf {
    let src_dir = proj.join("src");
    let mock_dir = proj.join(".regkit/mock-data");
    fs::create_dir_all(&src_dir).unwrap();
    fs::create_dir_all(&mock_dir).unwrap();
    let setup = repo_root().join("plugins/regkit/skills/project-setup");
    fs::copy(setup.join("template/run.R"), proj.join("run.R")).unwrap();
    for name in ["disclosure.R", "staging.R", "inputs.R", "review.R"] {
        fs::copy(setup.join("template/src").join(name), src_dir.join(name)).unwrap();
    }
    fs::copy(setup.join("pinned/cell_key.R"), src_dir.join("cell_key.R")).unwrap();
    let mut run_r = fs::read_to_string(proj.join("run.R")).unwrap();
    for (name, current) in [
        ("export_gate.R", "export_gate.R"),
        ("aggregates.schema.json", "schemas/aggregates.schema.json"),
        (
            "aggregates-min10.policy.json",
            "schemas/aggregates-min10.policy.json",
        ),
    ] {
        let bytes = fs::read(repo_root().join("reg_export_gate").join(current)).unwrap();
        let shipped = fs::read(setup.join("pinned").join(name)).unwrap();
        run_r = run_r.replace(&sha256_hex(shipped), &sha256_hex(&bytes));
        fs::write(src_dir.join(name), bytes).unwrap();
    }
    fs::write(proj.join("run.R"), run_r).unwrap();
    mock_dir
}

fn run_script(proj: &Path) {
    let run = Command::new("Rscript")
        .arg("describe_data.R")
        .current_dir(proj)
        .output()
        .expect("runs Rscript describe_data.R");
    assert!(
        run.status.success(),
        "describe_data.R failed (exit {:?}); stdout:\n{}\nstderr:\n{}",
        run.status.code(),
        String::from_utf8_lossy(&run.stdout),
        String::from_utf8_lossy(&run.stderr)
    );
}

fn run_reg_mock(args: &[&std::ffi::OsStr]) {
    let out = Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .args(args)
        .output()
        .expect("runs reg-mock");
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// A `YYYY-MM-DD` text column with stated exact special values and an unknown-day form,
/// generated by `reg-mock generate` and then described. Fails if the mock writes the dates
/// or special values in another spelling than `describe_data.R` reads, so that one is not
/// counted by name or enters the column's date quantiles, or if a stated value under the
/// floor gets a row, whose label alone would publish that somebody holds it.
#[test]
#[ignore = "needs Rscript + DBI, duckdb, data.table, haven, arrow, jsonlite, openssl"]
fn describe_counts_the_mocked_special_values_by_name() {
    let dir = scratch("dates");
    let proj = dir.join("project");
    let mock_dir = set_up_project(&proj);
    let (project, answers, spec) = (
        fixture("dates/project.json"),
        fixture("dates/answers"),
        dir.join("spec.json"),
    );
    let flag = std::ffi::OsStr::new;
    run_reg_mock(&[
        flag("compile"),
        flag("--project"),
        project.as_os_str(),
        flag("--rules"),
        fixture("dates/mock_rules.json").as_os_str(),
        flag("--answers"),
        answers.as_os_str(),
        flag("--out"),
        spec.as_os_str(),
    ]);
    run_reg_mock(&[
        flag("generate"),
        flag("--spec"),
        spec.as_os_str(),
        flag("--out"),
        mock_dir.as_os_str(),
        flag("--persons"),
        flag("2000"),
    ]);
    // One of the values is left to three persons, under the floor of ten.
    let csv = mock_dir.join("scb_komvux_kurs_2021.csv");
    let mut holders = 0;
    let rows: String = fs::read_to_string(&csv)
        .unwrap()
        .split_inclusive('\n')
        .map(|row| {
            holders += u32::from(row.contains("1900-01-02"));
            if holders > 3 {
                row.replace("1900-01-02", "1900-01-01")
            } else {
                row.to_owned()
            }
        })
        .collect();
    assert!(holders > 3, "{holders}");
    fs::write(&csv, rows).unwrap();
    let res = run_describe(&project, &answers, &proj.join("describe_data.R"), &[]);
    assert!(
        res.status.success(),
        "{}",
        String::from_utf8_lossy(&res.stderr)
    );
    run_script(&proj);
    let export = proj.join("output/mock/describe/export");

    let mut groups = BTreeSet::new();
    for batch in read_parquet_batches(&export.join("counts.parquet")) {
        let [tbl, g2, g3] = ["table", "group_2", "group_3"].map(|name| string_col(&batch, name));
        for i in 0..batch.num_rows() {
            if tbl.value(i) == "describe_dates" && g2.value(i) == "KursSlut" {
                groups.insert(g3.value(i).to_owned());
            }
        }
    }
    assert_eq!(
        groups,
        BTreeSet::from(["1900-01-01", "YYYY-MM-00", "date"].map(str::to_owned))
    );

    // Day numbers: every quantile lies in 2021 (18628 to 18992, at four significant
    // digits), which 1900-01-01, a fifth of the values, would pull the low ones out of.
    let mut quantiles = Vec::new();
    for batch in read_parquet_batches(&export.join("quantiles.parquet")) {
        for name in ["p10", "p90"] {
            let column = batch.column_by_name(name).unwrap();
            let column = column.as_primitive::<Float64Type>();
            quantiles.extend((0..batch.num_rows()).map(|i| column.value(i)));
        }
    }
    assert_eq!(quantiles.len(), 2);
    assert!(
        quantiles.iter().all(|q| (18620.0..=19000.0).contains(q)),
        "{quantiles:?}"
    );

    let _ = fs::remove_dir_all(&dir);
}

/// End-to-end disclosure boundary test on a synthetic CSV delivery (`lisa_2021.csv`),
/// run by `scripts/gate.sh r` and CI's `r` job
/// (`cargo test -p reg-mock --test describe -- --ignored`; kept `#[ignore]` so
/// `cargo test --workspace` needs no R runtime).
/// The delivery's headers differ in case from the spec's names, the unit key and a
/// non-ASCII one included. Beside it lies an all-text file without a header that the
/// project does not list, whose first record `fread` takes for a header. Fails if that
/// record leaves as a header line or as column names, if a source with one headerless year
/// (`visits`) gets figures from its other year alone, if a file reads with its quote marks
/// kept in the ids, if ids that differ by leading zeros, `.0` and a thin space (`care`) count
/// one person twice,
/// if a file not chosen (`care` in 2023) gives keys or figures, or
/// if `describe_data.R` leaks protected identifiers, unoverridden free
/// text, or sub-floor codes into the gated Parquet export or review copies, matches column
/// names by case, mis-sorts codes, or drops discrete quantiles / `discrete_outcome` review flags.
#[test]
#[ignore = "needs Rscript + DBI, duckdb, data.table, haven, arrow, jsonlite, openssl"]
fn describe_gates_synthetic_csv_delivery() {
    let dir = scratch("e2e");
    let proj = dir.join("project");
    let mock_dir = set_up_project(&proj);

    let script = proj.join("describe_data.R");
    let res = run_describe(
        &fixture("project_ok.json"),
        &fixture("answers_ok"),
        &script,
        &["lisa", "visits", "care=2021,2022"],
    );
    assert!(
        res.status.success(),
        "expected exit 0, got {:?}; stderr: {}",
        res.status.code(),
        String::from_utf8_lossy(&res.stderr)
    );

    let mut files = Vec::new();
    for name in [
        "care_2021.csv",
        "care_2022.csv",
        "care_2023.csv",
        "lisa_2021.csv",
        "unlisted_headerless.csv",
        "visits_2021.csv",
        "visits_2022.csv",
        "visits_2023.csv",
    ] {
        fs::copy(fixture(name), mock_dir.join(name)).unwrap();
        files.push(serde_json::json!({ "file": name }));
    }
    fs::write(
        mock_dir.join("mock_manifest.json"),
        serde_json::json!({ "files": files }).to_string(),
    )
    .unwrap();

    run_script(&proj);
    assert_gated_export(
        &proj.join("output/mock/describe/export"),
        &proj.join("output/mock/describe/review"),
    );
    assert_sources_withheld(&proj.join("output/mock/describe/export"));
    // `care`'s 2023 file, with persons of its own, was not chosen: it is not read, so they
    // get no record key.
    let keys = fs::read_to_string(proj.join(".regkit/mock-run/keys/cell_keys.csv")).unwrap();
    assert!(keys.contains("900000001") && !keys.contains("900000101"));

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
        &[],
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

/// Fails if `--figures` drops a source or year no file has, which would show only as
/// missing figures once the package is back from the server.
#[test]
fn describe_refuses_a_chosen_source_or_year_without_files() {
    let dir = scratch("figures");
    let out = dir.join("describe.R");
    let res = run_describe(
        &fixture("project_ok.json"),
        &fixture("answers_ok"),
        &out,
        &["lisa", "visits=2022,2030", "vists=2022"],
    );
    assert_eq!(res.status.code(), Some(2));
    assert!(!out.exists(), "refused describe must not write output file");
    let body: Value = serde_json::from_slice(&res.stderr).expect("refusals JSON on stderr");
    let got: Vec<LocatedRefusal> =
        serde_json::from_value(body["refusals"].clone()).expect("refusals list");
    let refusal = |code: &str, at: &str| LocatedRefusal {
        code: code.to_owned(),
        at: at.to_owned(),
    };
    assert_eq!(
        got,
        [
            refusal("figures_year_unknown", "--figures visits=2030"),
            refusal("figures_source_unknown", "--figures vists"),
        ]
    );
    let _ = fs::remove_dir_all(&dir);
}

/// Two sources share one order file: `disp` orders `EDATUM` and `FallId`, `vara` carries
/// both as keys (a reference without a binding). Fails if such a key stops being
/// protected, or if the shared date column is protected like any other.
#[test]
fn describe_keeps_a_shared_key_protected_unless_it_is_a_date() {
    let dir = scratch("shared-key");
    let res = run_describe(
        &fixture("shared_key/project.json"),
        &fixture("shared_key/answers"),
        &dir.join("describe.R"),
        &[],
    );
    assert_eq!(res.status.code(), Some(2));
    let body: Value = serde_json::from_slice(&res.stderr).expect("refusals JSON on stderr");
    let got: Vec<LocatedRefusal> =
        serde_json::from_value(body["refusals"].clone()).expect("refusals list");
    let expected: Vec<LocatedRefusal> =
        serde_json::from_slice(&fs::read(fixture("shared_key/expected_refusals.json")).unwrap())
            .unwrap();
    assert_eq!(got, expected);
    let _ = fs::remove_dir_all(&dir);
}
