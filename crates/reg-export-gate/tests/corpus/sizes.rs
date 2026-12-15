//! The report's `caps` and `files` (`reg_export_gate/DESIGN.md`, "Receipt"),
//! held to what the case's own files give: the policy's caps, the staged files'
//! sizes on disk, and on a pass the exported files' sizes and rows. Fails if a
//! gate reports the default caps under a raised policy, or a size or row count
//! other than the files'.

use serde_json::{Value, json};

use crate::{Failures, Run, row_count};

/// The caps the case's policy sets, else the defaults.
fn policy_caps(run: &Run) -> Value {
    let policy: Value = run
        .policy
        .as_deref()
        .and_then(|p| std::fs::read(p).ok())
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or(Value::Null);
    let or = |key: &str, default: u64| policy[key].as_u64().unwrap_or(default);
    json!({
        "max_file_bytes": or("max_file_bytes", 8 * 1024 * 1024),
        "max_rows": or("max_rows", 100_000),
    })
}

fn size(path: &std::path::Path) -> Value {
    std::fs::symlink_metadata(path).map_or(Value::Null, |m| m.len().into())
}

pub(crate) fn expect_sizes(f: &mut Failures, case: &Value, run: &Run, report: &Value) {
    let expect = &case["expect"];
    let passed = expect["result"] == "pass";
    // The policy loads before every step but setup's own.
    let loaded = passed || expect["code"] != "setup";
    let caps = &report["caps"];
    f.check(
        if loaded {
            *caps == policy_caps(run)
        } else {
            caps.is_null() || *caps == policy_caps(run)
        },
        || format!("report caps {caps}"),
    );
    let files = report["files"].as_array().cloned().unwrap_or_default();
    if !passed && matches!(expect["code"].as_str(), Some("setup" | "inventory")) {
        f.check(files.is_empty(), || "report files before structure".into());
        return;
    }
    let schema: Value = run
        .schema
        .as_deref()
        .and_then(|p| std::fs::read(p).ok())
        .and_then(|b| serde_json::from_slice(&b).ok())
        .expect("a schema past setup");
    let names: Vec<&str> = schema["files"]
        .as_array()
        .expect("files")
        .iter()
        .map(|file| file["name"].as_str().expect("a name"))
        .collect();
    f.check(files.len() == names.len(), || {
        format!("report files {files:?}")
    });
    for (entry, name) in files.iter().zip(&names) {
        let staged = size(&run.staging.join(name));
        let mut want = json!({
            "file": name,
            "staged_bytes": staged,
            "rows": entry["rows"],
            "written_bytes": entry["written_bytes"],
        });
        if passed {
            let exported = run.output.join(name);
            want["written_bytes"] = size(&exported);
            want["rows"] = std::fs::read(&exported).map_or(Value::Null, |b| row_count(b).into());
        }
        f.check(*entry == want, || {
            format!("report sizes of {name}: {entry}, not {want}")
        });
    }
}
