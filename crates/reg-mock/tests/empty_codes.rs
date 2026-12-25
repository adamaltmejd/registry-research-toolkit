//! Codes that spell an empty cell at the `reg-mock compile` + `generate` CLI boundary
//! (`ARCHITECTURE.md`, "Boundaries and oracles"), against `empty_codes/expected.json`:
//! on a numeric column `.`, `blank`, `NULL` and a sentinel that is no number are written
//! as missing, a text column keeps `.`, and any other code a numeric column cannot hold
//! is refused at compile, every such column at once, naming the code, a sentinel that is
//! a number too large for the column among them. A regression that draws one of them as a
//! value, lets a list of them alone block the column, writes a category or an oversized
//! number as missing, or reports one column per run fails here.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::{Command, Output};

use serde_json::{Value, json};

fn reg_mock(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .args(args)
        .output()
        .expect("runs reg-mock")
}

fn read(path: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(path).expect("fixture")).expect("JSON")
}

/// Compile `project` with the fixture's rules into `dir`. A project entered by hand asks
/// the catalog for nothing, so its order answer holds only the project's hash.
fn compile(fixture: &Path, project: &str, dir: &Path) -> Output {
    let project = fixture.join(project);
    let checked = reg_core::project::check(&read(&project)).expect("valid project");
    std::fs::create_dir_all(dir.join("answers")).expect("answers dir");
    let order = json!({
        "data": {
            "project": { "project_hash": reg_core::project::project_hash(&checked) },
            "entries": [],
            "school_year_tables": [],
            "row_keys": []
        },
        "meta": { "generation": "g1" }
    });
    std::fs::write(dir.join("answers/order.json"), order.to_string()).expect("order");
    reg_mock(&[
        "compile",
        "--project",
        project.to_str().unwrap(),
        "--rules",
        fixture.join("rules.json").to_str().unwrap(),
        "--answers",
        dir.join("answers").to_str().unwrap(),
        "--out",
        dir.join("spec.json").to_str().unwrap(),
    ])
}

#[test]
fn empty_cell_codes_are_missing_and_other_codes_are_refused() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/empty_codes");
    let expected = read(&fixture.join("expected.json"));
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-empty-codes");
    let _ = std::fs::remove_dir_all(&dir);

    let ok = compile(&fixture, "project.json", &dir.join("ok"));
    assert!(
        ok.status.success(),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let out = dir.join("ok/data");
    let generated = reg_mock(&[
        "generate",
        "--spec",
        dir.join("ok/spec.json").to_str().unwrap(),
        "--out",
        out.to_str().unwrap(),
        "--persons",
        "500",
    ]);
    assert!(
        generated.status.success(),
        "{}",
        String::from_utf8_lossy(&generated.stderr)
    );
    let csv = std::fs::read_dir(&out)
        .expect("output")
        .map(|e| e.expect("entry").path())
        .find(|p| p.extension().is_some_and(|x| x == "csv"))
        .expect("a CSV file");
    let text = std::fs::read_to_string(csv).expect("CSV");
    let mut lines = text.lines().map(|l| l.split(',').collect::<Vec<_>>());
    let header = lines.next().expect("header");
    let rows: Vec<_> = lines.collect();
    let column = |name: &str| -> BTreeSet<&str> {
        let i = header.iter().position(|h| *h == name).expect("column");
        rows.iter().map(|r| r[i]).collect()
    };
    for (name, values) in expected["drawn"].as_object().expect("drawn") {
        let values: BTreeSet<&str> = values
            .as_array()
            .expect("values")
            .iter()
            .map(|v| v.as_str().expect("a value"))
            .collect();
        assert_eq!(column(name), values, "{name}");
    }
    for name in expected["numbers_or_empty"].as_array().expect("names") {
        let values = column(name.as_str().expect("name"));
        assert!(
            values
                .iter()
                .all(|v| v.is_empty() || v.parse::<f64>().is_ok())
        );
        assert!(values.len() > 2, "drawn from the type: {values:?}");
    }

    let refused = compile(&fixture, "project_refused.json", &dir.join("refused"));
    let stderr = String::from_utf8_lossy(&refused.stderr);
    let refusals: Value = serde_json::from_str(stderr.trim()).expect("refusals");
    let refusals = refusals["refusals"].as_array().expect("refusals");
    let expected = expected["refusals"].as_array().expect("expected");
    assert_eq!(refusals.len(), expected.len(), "{stderr}");
    for want in expected {
        let found = refusals
            .iter()
            .find(|r| r["at"] == want["at"])
            .unwrap_or_else(|| panic!("no refusal at {}: {stderr}", want["at"]));
        assert_eq!(found["code"], want["code"]);
        for code in want["codes"].as_array().expect("codes") {
            let message = found["message"].as_str().expect("message");
            assert!(message.contains(code.as_str().expect("code")), "{message}");
        }
    }
}
