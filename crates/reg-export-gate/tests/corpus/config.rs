//! `check-config` over the corpus: each case's schema and policy, loaded alone.

use std::fmt::Write as _;
use std::path::Path;
use std::process::Command;

use serde_json::Value;

use crate::{Failures, json_finding};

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

/// `check-config` on a case with both files refuses `setup` with the case's
/// findings exactly when the case refuses on its schema or policy, and passes
/// otherwise; it reads no staging, so the candidate never matters.
pub(crate) fn expect_config(f: &mut Failures, case_dir: &Path, case: &Value) {
    let path = |key: &str| case[key].as_str().map(|p| case_dir.join(p));
    let (Some(schema), Some(policy)) = (path("schema"), path("policy")) else {
        return;
    };
    let out = Command::new(env!("CARGO_BIN_EXE_reg-export-gate"))
        .arg("check-config")
        .arg("--schema")
        .arg(&schema)
        .arg("--policy")
        .arg(&policy)
        .output()
        .expect("the binary runs");
    let expect = &case["expect"];
    let findings = expect["findings"].as_array().into_iter().flatten();
    let refused = expect["code"] == "setup"
        && findings
            .clone()
            .all(|f| !NOT_CONFIG.contains(&f["rule"].as_str().unwrap_or_default()));
    let (line, status, stderr) = if refused {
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
    } else {
        ("pass\n", 0, String::new())
    };
    f.check(out.stdout == line.as_bytes(), || {
        format!(
            "check-config stdout {:?}",
            String::from_utf8_lossy(&out.stdout)
        )
    });
    f.check(out.status.code() == Some(status), || {
        format!("check-config exit {:?} not {status}", out.status.code())
    });
    f.check(out.stderr == stderr.as_bytes(), || {
        format!(
            "check-config stderr {:?}",
            String::from_utf8_lossy(&out.stderr)
        )
    });
}
