//! `reg-export-gate source-hash`, at the binary's boundary, against the
//! fixture both gates share (`reg_export_gate/tests/source-hash.json`), whose
//! hash is the shell's. Regression: a manifest that differs from `sha256sum`'s
//! lines (another separator, order or path form), a file outside the paths
//! hashed, a CRLF hashed unlike LF (a MONA upload that rewrites line endings) or
//! a lone CR dropped (a line break R runs), so a researcher could not match a
//! MONA receipt to a commit.

use std::path::Path;
use std::process::Command;

use serde_json::Value;

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../reg_export_gate/tests/source-hash.json"
);

#[test]
fn the_tree_hash_is_sha256sum_over_the_sorted_files() {
    let fixture: Value =
        serde_json::from_slice(&std::fs::read(FIXTURE).expect("the fixture")).expect("JSON");
    let root = Path::new(env!("CARGO_TARGET_TMPDIR")).join("source-hash");
    let _ = std::fs::remove_dir_all(&root);
    for (name, text) in fixture["files"].as_object().expect("files") {
        let path = root.join(name);
        std::fs::create_dir_all(path.parent().expect("a folder")).expect("a folder");
        std::fs::write(path, text.as_str().expect("text")).expect("a file");
    }
    let out = Command::new(env!("CARGO_BIN_EXE_reg-export-gate"))
        .arg("source-hash")
        .arg(&root)
        .args(
            fixture["paths"]
                .as_array()
                .expect("paths")
                .iter()
                .map(|p| p.as_str().expect("a path")),
        )
        .output()
        .expect("the binary runs");
    assert_eq!(out.status.code(), Some(0));
    let want = format!("{}\n", fixture["sha256"].as_str().expect("a hash"));
    assert_eq!(String::from_utf8_lossy(&out.stdout), want);
}
