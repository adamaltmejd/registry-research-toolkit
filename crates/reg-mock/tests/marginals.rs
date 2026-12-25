//! Per-column `weights` and `quantiles` (#2984) at the `reg-mock compile` + `generate`
//! CLI boundaries (`ARCHITECTURE.md`, "Boundaries and oracles"): allowed twin beside
//! compile, JSON read-boundary, and saved-spec refusal twins, with every expectation in
//! reviewed JSON fixtures (`expected_ok.json`, `expected_refusals.json`,
//! `expected_bad_json_refusals.json`, `expected_spec_refusals.json`). A regression that
//! ignores `weights` or `(other)` spreading, allows weights on sentinel-only lists,
//! draws unlisted codes when `(other)` is absent, fails to normalize weights, ignores
//! `quantiles` or tail extension, writes day numbers instead of `YYYYMMDD` for a catalog
//! date stored as `int32`, writes fractional values for a catalog integer stored as
//! `float64`, allows marginals on non-identifier row/carried keys in compile or saved
//! specs, double-counts `zero_rate`, breaks determinism, or drops any refusal code or
//! location fails here.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::{Command, Output};

use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct LocatedRefusal {
    code: String,
    at: String,
}

#[derive(Debug, Deserialize)]
struct ExpectedOk {
    files: BTreeMap<String, ExpectedFile>,
}

#[derive(Debug, Deserialize)]
struct ExpectedFile {
    #[serde(default)]
    weights: BTreeMap<String, ExpectedWeights>,
    #[serde(default)]
    quantiles: BTreeMap<String, ExpectedQuantiles>,
}

#[derive(Debug, Deserialize)]
struct ExpectedWeights {
    shares: BTreeMap<String, f64>,
    #[serde(default)]
    forbidden: Vec<String>,
    tolerance: f64,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum QuantileKind {
    Float,
    Integer,
    IsoDate,
    YyyymmddDate,
}

#[derive(Debug, Deserialize)]
struct ExpectedQuantiles {
    zero_share: Option<f64>,
    zero_tolerance: Option<f64>,
    targets: [f64; 5],
    tolerances: [f64; 5],
    kind: QuantileKind,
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

fn generate(spec: &Path, out: &Path, seed: u64, persons: u64) -> Output {
    Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .args([
            "generate",
            "--spec",
            spec.to_str().unwrap(),
            "--out",
            out.to_str().unwrap(),
            "--seed",
            &seed.to_string(),
            "--persons",
            &persons.to_string(),
        ])
        .output()
        .expect("runs reg-mock generate")
}

fn project_hash(project_path: &Path) -> String {
    let raw: Value = serde_json::from_slice(&std::fs::read(project_path).expect("project"))
        .expect("valid project JSON");
    let project = reg_core::project::check(&raw).expect("valid project contract");
    reg_core::project::project_hash(&project)
}

fn order_entry(source: &str, binding: usize, table: &str, var: &str, spelling: &str) -> Value {
    json!({
        "source": source,
        "binding": binding,
        "table": table,
        "release": null,
        "variable": var,
        "period": { "start": "2021-01-01", "end": "2022-01-01" },
        "spelling": spelling
    })
}

fn segment_item(table: &str, var: &str, dtype: &str, identifier: bool) -> Value {
    json!({
        "variable": var,
        "table": table,
        "period": { "start": "2021-01-01", "end": "2022-01-01" },
        "type": dtype,
        "identifier": identifier
    })
}

fn write_answers_ok(project_path: &Path, dir: &Path) {
    let hash = project_hash(project_path);
    std::fs::create_dir_all(dir.join("segments")).expect("segments dir");
    let t = "scb/lisa/individer";
    let order = json!({
        "data": {
            "project": { "project_hash": hash },
            "entries": [
                order_entry("lisa", 0, t, "scb/lisa/datum_int", "DatumInt"),
                order_entry("lisa", 1, t, "scb/lisa/datum_ovr_int", "DatumOvrInt"),
                order_entry("lisa", 2, t, "scb/lisa/antal_float", "AntalFloat"),
                order_entry("lisa", 3, t, "scb/lisa/antal_ovr_dec", "AntalOvrDec"),
            ],
            "school_year_tables": [],
            "row_keys": [{
                "source": "lisa",
                "table": t,
                "release": null,
                "period": { "start": "2021-01-01", "end": "2022-01-01" },
                "columns": [{ "variable": "scb/lisa/personnr", "spelling": "PersonNr" }]
            }]
        },
        "meta": { "generation": "g1" }
    });
    let segments = json!({
        "data": {
            "items": [
                segment_item(t, "scb/lisa/personnr", "text", true),
                segment_item(t, "scb/lisa/datum_int", "date", false),
                segment_item(t, "scb/lisa/datum_ovr_int", "date", false),
                segment_item(t, "scb/lisa/antal_float", "integer", false),
                segment_item(t, "scb/lisa/antal_ovr_dec", "integer", false),
            ],
            "next_cursor": null
        },
        "meta": { "generation": "g1" }
    });
    std::fs::write(
        dir.join("order.json"),
        serde_json::to_vec_pretty(&order).expect("json"),
    )
    .expect("order.json");
    std::fs::write(
        dir.join("segments/0001-table-0001.json"),
        serde_json::to_vec_pretty(&segments).expect("json"),
    )
    .expect("segments");
}

fn write_answers_refused(project_path: &Path, dir: &Path) {
    let hash = project_hash(project_path);
    std::fs::create_dir_all(dir.join("segments")).expect("segments dir");
    let order = json!({
        "data": {
            "project": { "project_hash": hash },
            "entries": [
                {
                    "source": "keys",
                    "binding": 0,
                    "table": "scb/keys/t",
                    "release": null,
                    "variable": "scb/keys/val",
                    "period": { "start": "2021-01-01", "end": "2022-01-01" },
                    "spelling": "Val"
                },
                {
                    "source": "keys",
                    "binding": 1,
                    "table": "scb/keys/t",
                    "release": null,
                    "variable": "scb/keys/conflict_date",
                    "period": { "start": "2021-01-01", "end": "2022-01-01" },
                    "spelling": "ConflictDate"
                }
            ],
            "school_year_tables": [],
            "row_keys": [
                {
                    "source": "keys",
                    "table": "scb/keys/t",
                    "release": null,
                    "period": { "start": "2021-01-01", "end": "2022-01-01" },
                    "columns": [
                        { "variable": "scb/keys/personnr", "spelling": "PersonNr" },
                        { "variable": "scb/keys/rowpart", "spelling": "RowPart" }
                    ]
                }
            ]
        },
        "meta": { "generation": "g1" }
    });
    let segments = json!({
        "data": {
            "items": [
                {
                    "variable": "scb/keys/personnr",
                    "table": "scb/keys/t",
                    "period": { "start": "2021-01-01", "end": "2022-01-01" },
                    "type": "text",
                    "identifier": true
                },
                {
                    "variable": "scb/keys/rowpart",
                    "table": "scb/keys/t",
                    "period": { "start": "2021-01-01", "end": "2022-01-01" },
                    "type": "integer",
                    "identifier": false
                },
                {
                    "variable": "scb/keys/val",
                    "table": "scb/keys/t",
                    "period": { "start": "2021-01-01", "end": "2022-01-01" },
                    "type": "integer",
                    "identifier": false
                },
                {
                    "variable": "scb/keys/conflict_date",
                    "table": "scb/keys/t",
                    "period": { "start": "2021-01-01", "end": "2022-01-01" },
                    "type": "integer",
                    "identifier": false
                }
            ],
            "next_cursor": null
        },
        "meta": { "generation": "g1" }
    });
    std::fs::write(
        dir.join("order.json"),
        serde_json::to_vec_pretty(&order).expect("json"),
    )
    .expect("order.json");
    std::fs::write(
        dir.join("segments/0001-table-0001.json"),
        serde_json::to_vec_pretty(&segments).expect("json"),
    )
    .expect("segments");
}

#[test]
fn marginals_compile_generate_and_refuse_violations() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/marginals");
    let out_dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-marginals");
    let _ = std::fs::remove_dir_all(&out_dir);
    std::fs::create_dir_all(&out_dir).expect("tmp dir");

    let answers_ok = out_dir.join("answers_ok");
    write_answers_ok(&fixture.join("project_ok.json"), &answers_ok);
    let spec_path = out_dir.join("spec.json");
    let ok = compile(
        &fixture.join("project_ok.json"),
        &fixture.join("rules_ok.json"),
        &answers_ok,
        &spec_path,
    );
    assert!(
        ok.status.success(),
        "allowed twin refused: {}",
        String::from_utf8_lossy(&ok.stderr)
    );

    let data_1 = out_dir.join("data_1");
    let data_2 = out_dir.join("data_2");
    for data_dir in [&data_1, &data_2] {
        let generated = generate(&spec_path, data_dir, 1, 2000);
        assert!(
            generated.status.success(),
            "generate failed: {}",
            String::from_utf8_lossy(&generated.stderr)
        );
    }

    let expected_ok: ExpectedOk = serde_json::from_slice(
        &std::fs::read(fixture.join("expected_ok.json")).expect("expected_ok"),
    )
    .expect("valid expected_ok");
    for (file_name, exp_file) in &expected_ok.files {
        let csv_1 = std::fs::read(data_1.join(file_name)).expect("csv 1");
        let csv_2 = std::fs::read(data_2.join(file_name)).expect("csv 2");
        assert_eq!(
            csv_1, csv_2,
            "{file_name}: same seed must produce identical bytes"
        );
        assert_csv_marginals(std::str::from_utf8(&csv_1).expect("utf8"), exp_file);
    }

    assert_compile_refusals(&fixture, &out_dir);
    assert_bad_json_refusal(&fixture, &answers_ok, &out_dir);
    assert_spec_refusals(&fixture, &out_dir);
}

fn assert_csv_marginals(csv: &str, expected: &ExpectedFile) {
    let mut lines = csv.lines();
    let header: Vec<&str> = lines.next().expect("header").split(',').collect();
    let rows: Vec<Vec<&str>> = lines.map(|l| l.split(',').collect()).collect();
    assert!(rows.len() > 1500, "expected ~2000 rows, got {}", rows.len());
    assert_csv_weights(&header, &rows, &expected.weights);
    assert_csv_quantiles(&header, &rows, &expected.quantiles);
}

fn assert_csv_weights(
    header: &[&str],
    rows: &[Vec<&str>],
    weights: &BTreeMap<String, ExpectedWeights>,
) {
    #[allow(clippy::cast_precision_loss)]
    let n = rows.len() as f64;
    for (col, exp) in weights {
        let idx = header
            .iter()
            .position(|c| c == col)
            .unwrap_or_else(|| panic!("missing column {col}"));
        let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
        for row in rows {
            *counts.entry(row[idx]).or_default() += 1;
        }
        for bad in &exp.forbidden {
            assert_eq!(
                counts.get(bad.as_str()).copied().unwrap_or(0),
                0,
                "{col}: forbidden code {bad:?} was drawn"
            );
        }
        for (code, &target) in &exp.shares {
            #[allow(clippy::cast_precision_loss)]
            let got = counts.get(code.as_str()).copied().unwrap_or(0) as f64 / n;
            assert!(
                (got - target).abs() <= exp.tolerance,
                "{col} code {code:?}: share {got:.4} outside {target} ± {}",
                exp.tolerance
            );
        }
    }
}

fn parse_yyyymmdd_day(raw: &str) -> Option<i64> {
    if raw.len() != 8 || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let iso = format!("{}-{}-{}", &raw[..4], &raw[4..6], &raw[6..]);
    reg_core::iso_day_number(&iso)
}

fn assert_csv_quantiles(
    header: &[&str],
    rows: &[Vec<&str>],
    quantiles: &BTreeMap<String, ExpectedQuantiles>,
) {
    #[allow(clippy::cast_precision_loss)]
    let n = rows.len() as f64;
    for (col, exp) in quantiles {
        let idx = header
            .iter()
            .position(|c| c == col)
            .unwrap_or_else(|| panic!("missing column {col}"));
        let mut values = Vec::with_capacity(rows.len());
        let mut zeros = 0usize;
        for row in rows {
            let raw = row[idx];
            match exp.kind {
                QuantileKind::IsoDate => {
                    let day = reg_core::iso_day_number(raw)
                        .unwrap_or_else(|| panic!("{col}: invalid ISO date {raw:?}"));
                    #[allow(clippy::cast_precision_loss)]
                    values.push(day as f64);
                }
                QuantileKind::YyyymmddDate => {
                    let day = parse_yyyymmdd_day(raw)
                        .unwrap_or_else(|| panic!("{col}: invalid YYYYMMDD date {raw:?}"));
                    #[allow(clippy::cast_precision_loss)]
                    values.push(day as f64);
                }
                QuantileKind::Integer => {
                    let v: i64 = raw
                        .parse()
                        .unwrap_or_else(|_| panic!("{col}: non-integer value {raw:?}"));
                    #[allow(clippy::cast_precision_loss)]
                    values.push(v as f64);
                }
                QuantileKind::Float => {
                    let v: f64 = raw
                        .parse()
                        .unwrap_or_else(|_| panic!("{col}: non-numeric value {raw:?}"));
                    if exp.zero_share.is_some() && v == 0.0 {
                        zeros += 1;
                    } else {
                        values.push(v);
                    }
                }
            }
        }
        if let (Some(target_z), Some(tol_z)) = (exp.zero_share, exp.zero_tolerance) {
            #[allow(clippy::cast_precision_loss)]
            let got_z = zeros as f64 / n;
            assert!(
                (got_z - target_z).abs() <= tol_z,
                "{col}: zero share {got_z:.4} outside {target_z} ± {tol_z}"
            );
        }
        values.sort_by(f64::total_cmp);
        assert!(
            values[0] < exp.targets[0],
            "{col}: lower tail did not extend below p10 ({} >= {})",
            values[0],
            exp.targets[0]
        );
        assert!(
            *values.last().unwrap() > exp.targets[4],
            "{col}: upper tail did not extend above p90 ({} <= {})",
            values.last().unwrap(),
            exp.targets[4]
        );
        let probs = [
            ("p10", 0.10),
            ("p25", 0.25),
            ("p50", 0.50),
            ("p75", 0.75),
            ("p90", 0.90),
        ];
        for ((&(label, p), &target), &tol) in probs.iter().zip(&exp.targets).zip(&exp.tolerances) {
            #[allow(
                clippy::cast_precision_loss,
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss
            )]
            let at = ((values.len() as f64 - 1.0) * p).round() as usize;
            let got = values[at];
            assert!(
                (got - target).abs() <= tol,
                "{col} {label}: got {got}, expected {target} ± {tol}",
            );
        }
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

fn assert_compile_refusals(fixture: &Path, out_dir: &Path) {
    let answers = out_dir.join("answers_refused");
    write_answers_refused(&fixture.join("project_refused.json"), &answers);
    let bad_spec = out_dir.join("bad_spec.json");
    let refused = compile(
        &fixture.join("project_refused.json"),
        &fixture.join("rules_refused.json"),
        &answers,
        &bad_spec,
    );
    assert!(!bad_spec.exists());
    assert_refusal_output(&refused, &fixture.join("expected_refusals.json"));
}

fn assert_bad_json_refusal(fixture: &Path, answers_ok: &Path, out_dir: &Path) {
    let bad_spec = out_dir.join("bad_json_spec.json");
    let refused = Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .current_dir(fixture)
        .args([
            "compile",
            "--project",
            "project_ok.json",
            "--rules",
            "rules_bad_json.json",
            "--answers",
            answers_ok.to_str().unwrap(),
            "--out",
            bad_spec.to_str().unwrap(),
        ])
        .output()
        .expect("runs reg-mock compile");
    assert!(!bad_spec.exists());
    assert_refusal_output(&refused, &fixture.join("expected_bad_json_refusals.json"));
}

fn assert_spec_refusals(fixture: &Path, out_dir: &Path) {
    let bad_data = out_dir.join("bad_data");
    let refused = generate(&fixture.join("spec_refused.json"), &bad_data, 1, 20);
    assert!(!bad_data.exists());
    assert_refusal_output(&refused, &fixture.join("expected_spec_refusals.json"));
}
