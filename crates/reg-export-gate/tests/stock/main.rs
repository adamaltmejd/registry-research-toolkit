//! The stock files, as `stock --out` writes them.

use std::path::Path;
use std::process::Command;

use serde_json::Value;

/// A stock policy's floor never changes under its name: one named `<x>-min<k>`
/// has `min_cell_count` k, so a lowered floor takes a new name a server's admin
/// must choose. Regression caught: a stock policy's floor edited under the same
/// name, which a server naming that policy would take up at its next gate pin.
#[test]
fn stock_policy_names_carry_their_floor() {
    let out = Path::new(env!("CARGO_TARGET_TMPDIR")).join("stock");
    let _ = std::fs::remove_dir_all(&out);
    let run = Command::new(env!("CARGO_BIN_EXE_reg-export-gate"))
        .arg("stock")
        .arg("--out")
        .arg(&out)
        .output()
        .expect("the gate runs");
    assert!(run.status.success(), "stock --out exits {}", run.status);
    let mut policies = 0;
    for entry in std::fs::read_dir(&out).expect("the stock folder") {
        let path = entry.expect("an entry").path();
        let policy: Value =
            serde_json::from_slice(&std::fs::read(&path).expect("a stock file")).expect("JSON");
        if policy["format"] != "reg-export-gate/policy" {
            continue;
        }
        policies += 1;
        let name = policy["name"].as_str().expect("a name");
        let floor = name
            .rsplit_once("-min")
            .and_then(|(_, k)| k.parse::<u64>().ok());
        if let Some(k) = floor {
            assert_eq!(
                policy["min_cell_count"].as_u64(),
                Some(k),
                "stock policy {name} has another floor than its name says"
            );
        }
    }
    assert!(policies > 0, "the gate ships no stock policy");
}
