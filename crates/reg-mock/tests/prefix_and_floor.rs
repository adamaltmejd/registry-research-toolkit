//! What a mock draws where the catalog's facts and the rules leave room to draw values
//! the delivery never holds, at the `reg-mock compile` + `generate` CLI boundaries
//! (`ARCHITECTURE.md`, "Boundaries and oracles"). A regression that draws a prefix
//! filter's prefixes though the saved searches hold codes under them, draws a level, a
//! block or a code longer than the column instead of the most specific ones, keeps the
//! dots of a column written without them, says nothing about a prefix without codes,
//! extends a quantile tail below 0, or ignores `min` (in a draw, or one above `p10` in
//! compile) fails here. Oracle: the fixture's codes and rules and
//! `plugins/regkit/skills/mock-data/references/mock-rules.md`.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

use serde_json::Value;

fn run(args: &[&std::ffi::OsStr]) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .args(args)
        .output()
        .expect("runs reg-mock");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap_or_default()
}

#[test]
fn draws_codes_under_a_prefix_and_no_negative_amounts() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/prefix_and_floor");
    let out = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-prefix-and-floor");
    let _ = std::fs::remove_dir_all(&out);
    std::fs::create_dir_all(&out).expect("a directory");
    let spec = out.join("mock_spec.json");

    let report = run(&[
        "compile".as_ref(),
        "--project".as_ref(),
        fixture.join("project_data.json").as_ref(),
        "--rules".as_ref(),
        fixture.join("rules.json").as_ref(),
        "--answers".as_ref(),
        fixture.join("answers").as_ref(),
        "--out".as_ref(),
        spec.as_ref(),
    ]);
    let warned: Vec<(&str, &str)> = report["warnings"]
        .as_array()
        .expect("warnings")
        .iter()
        .filter(|w| w["code"] == "prefix_codes_unavailable")
        .map(|w| (w["at"].as_str().unwrap(), w["message"].as_str().unwrap()))
        .collect();
    assert_eq!(warned.len(), 1);
    assert_eq!(warned[0].0, "/sources/par/columns/HDIA");
    assert!(warned[0].1.contains("Z99") && !warned[0].1.contains("F32"));

    run(&[
        "generate".as_ref(),
        "--spec".as_ref(),
        spec.as_ref(),
        "--out".as_ref(),
        out.join("data").as_ref(),
        "--persons".as_ref(),
        "2000".as_ref(),
    ]);
    let text = std::fs::read_to_string(out.join("data/sos_par_par_ov_2020.csv")).expect("a file");
    let mut lines = text.lines();
    let header: Vec<&str> = lines.next().expect("a header").split(',').collect();
    let rows: Vec<Vec<&str>> = lines.map(|l| l.split(',').collect()).collect();
    let column = |name: &str| {
        let at = header.iter().position(|h| *h == name).expect("a column");
        rows.iter().map(move |row| row[at])
    };
    let amounts = |name: &str| column(name).map(|v| v.parse::<f64>().expect("a number"));

    let drawn: BTreeSet<&str> = column("HDIA").collect();
    assert_eq!(drawn, BTreeSet::from(["F320", "F323", "F329", "Z99"]));
    assert!(amounts("DAYS").all(|v| v >= 0.0));
    // The extended tail reaches -1.67, so `min` -1 binds.
    assert!(amounts("BALANCE").all(|v| v >= -1.0));
    assert!(amounts("BALANCE").any(|v| v < 0.0));

    let refused = Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .arg("compile")
        .arg("--project")
        .arg(fixture.join("project_data.json"))
        .arg("--rules")
        .arg(fixture.join("rules_min_over_p10.json"))
        .arg("--answers")
        .arg(fixture.join("answers"))
        .arg("--out")
        .arg(out.join("refused.json"))
        .output()
        .expect("runs reg-mock compile");
    let body: Value = serde_json::from_slice(&refused.stderr).expect("refusal JSON");
    assert_eq!(body["refusals"][0]["code"], "quantiles_invalid");
    assert_eq!(body["refusals"][0]["at"], "sos_par_par_ov_2020/DAYS");
}
