//! `gate::relay` against its corpus, `relay_cases.json`: what of a gate report the
//! agent may get (DESIGN.md, "The gate"). The runner boundary cannot reach these
//! cases, since the real gate writes no undeclared name and no other rule shape.

use std::path::Path;

use reg_run::gate::{FileSize, Finding, relay};
use reg_run::status::Status;
use serde_json::Value;

/// `list` with its first entry repeated `n` times in its place, when `n` is given.
fn repeated(mut list: Vec<Value>, n: Option<u64>) -> Vec<Value> {
    if let Some(n) = n {
        let first = list.remove(0);
        let copies = std::iter::repeat_n(first, usize::try_from(n).unwrap());
        list = copies.chain(list).collect();
    }
    list
}

/// Fails if a name the schema does not declare reaches the agent, a malformed or
/// another refusal's report is relayed, more than 100 findings are, or an
/// undeclared file's sizes reach the agent beside a `too_large`.
#[test]
fn relay_matches_its_cases() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let corpus: Value =
        serde_json::from_slice(&std::fs::read(dir.join("relay_cases.json")).unwrap()).unwrap();
    let schema = std::fs::read(dir.join(corpus["schema"].as_str().unwrap())).unwrap();
    let version = corpus["gate_version"].as_str().unwrap();
    for case in corpus["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let mut report = case["report"].clone();
        report["findings"] = Value::Array(repeated(
            report["findings"].as_array().unwrap().clone(),
            case["repeat_first"].as_u64(),
        ));
        let Ok(Status::GateRefused(category)) =
            format!("gate_refused:{}", case["category"].as_str().unwrap()).parse()
        else {
            panic!("{name}: not a refusal category");
        };
        let expect: Option<Vec<Finding>> = case["expect"].as_array().map(|list| {
            repeated(list.clone(), case["expect_repeat_first"].as_u64())
                .into_iter()
                .map(|f| serde_json::from_value(f).unwrap())
                .collect()
        });
        let got = relay(
            &serde_json::to_vec(&report).unwrap(),
            &schema,
            version,
            category,
        );
        let expect_files: Option<Vec<FileSize>> = case["expect_files"]
            .as_array()
            .map(|list| serde_json::from_value(Value::Array(list.clone())).unwrap());
        assert_eq!(got.as_ref().map(|r| &r.findings), expect.as_ref(), "{name}");
        assert_eq!(got.and_then(|r| r.files), expect_files, "{name}: files");
    }
}
