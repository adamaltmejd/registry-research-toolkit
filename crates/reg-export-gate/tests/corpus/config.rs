//! `check-config` over the corpus: each distinct schema and policy pair the cases
//! name, loaded alone.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::Value;

use crate::json_finding;

/// The setup rules a check gives before or after loading the schema and policy
/// (its paths, the prior output, the source): every other setup finding is the
/// schema's or the policy's (this crate's DESIGN.md, "The binary").
const NOT_CONFIG: [&str; 6] = [
    "staging_missing",
    "output_parent_missing",
    "paths_overlap",
    "output_not_gate_export",
    "output_not_removable",
    "source_invalid",
];

/// What `check-config` prints and exits with for a case's pair: `setup` with the
/// case's findings exactly when the case refuses on its schema or policy, else
/// `pass`. It reads no staging, so the candidate never matters.
type Expected = (&'static str, i32, String);

fn expected(case: &Value) -> Expected {
    let expect = &case["expect"];
    let findings = expect["findings"].as_array().into_iter().flatten();
    let refused = expect["code"] == "setup"
        && findings
            .clone()
            .all(|f| !NOT_CONFIG.contains(&f["rule"].as_str().unwrap_or_default()));
    if !refused {
        return ("pass\n", 0, String::new());
    }
    let mut lines: Vec<String> = findings
        .map(|f| {
            let f = json_finding(f);
            let mut line = f.rule.to_owned();
            for (key, value) in [("file", f.file), ("column", f.column)] {
                if let Some(value) = value {
                    let _ = write!(line, " {key}={value}");
                }
            }
            line + "\n"
        })
        .collect();
    lines.sort();
    ("refused: setup\n", 10, lines.concat())
}

/// The case's schema and policy, `..` resolved so that cases naming one pair
/// share it (a missing file too); `None` unless it names both.
fn pair(case_dir: &Path, case: &Value) -> Option<(PathBuf, PathBuf)> {
    let path = |key: &str| {
        let p = case_dir.join(case[key].as_str()?);
        Some(p.parent()?.canonicalize().ok()?.join(p.file_name()?))
    };
    Some((path("schema")?, path("policy")?))
}

/// `check-config` once per distinct pair the cases name, against what every
/// case naming that pair expects of it.
pub(crate) fn expect_configs(cases: &[(String, PathBuf, Value)]) -> Vec<String> {
    let mut failures = Vec::new();
    let mut pairs: BTreeMap<(PathBuf, PathBuf), (&str, Expected)> = BTreeMap::new();
    for (name, case_dir, case) in cases {
        let Some(key) = pair(case_dir, case) else {
            continue;
        };
        let want = expected(case);
        match pairs.get(&key) {
            Some((first, seen)) if *seen != want => failures.push(format!(
                "{name}: expects another check-config result than {first} for one pair"
            )),
            Some(_) => {}
            None => {
                pairs.insert(key, (name, want));
            }
        }
    }
    for ((schema, policy), (name, (line, status, stderr))) in pairs {
        let out = Command::new(env!("CARGO_BIN_EXE_reg-export-gate"))
            .arg("check-config")
            .arg("--schema")
            .arg(&schema)
            .arg("--policy")
            .arg(&policy)
            .output()
            .expect("the binary runs");
        let got = (
            String::from_utf8_lossy(&out.stdout).into_owned(),
            out.status.code(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        );
        if got != (line.to_owned(), Some(status), stderr.clone()) {
            failures.push(format!(
                "{name}: check-config gave {got:?}, not {:?}",
                (line, status, stderr)
            ));
        }
    }
    failures
}
