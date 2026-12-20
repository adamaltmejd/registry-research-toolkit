//! Delimited text layout (`SpecFile.text`, #2960) at the `Mock spec → mock files` CLI
//! boundary (`ARCHITECTURE.md`, "Boundaries and oracles"): a Parquet-format spec whose
//! file states a delimited text layout (`txt`, tab separator, CRLF, Windows-1252,
//! `missing: "NA"`, decimal `,`, `date: "yyyymmdd"`) → exact bytes in
//! `tests/fixtures/text_layout/expected/lisa_2020.txt`. A regression that obeys
//! `spec.format` over `file.text`, writes the wrong extension or manifest file name,
//! writes the wrong separator or fails to quote a value containing the configured
//! separator, writes LF instead of CRLF, writes UTF-8 instead of Windows-1252, writes
//! `.` instead of `,` on decimal or real columns, drops the `NA` missing text, formats
//! date columns as ISO instead of `yyyymmdd`, or alters datetime columns away from ISO
//! fails here.

use std::path::Path;
use std::process::Command;

use serde_json::Value;

#[test]
fn text_layout_writes_expected_bytes() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/text_layout");
    let out_dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-text-layout");
    let _ = std::fs::remove_dir_all(&out_dir);

    let output = Command::new(env!("CARGO_BIN_EXE_reg-mock"))
        .args([
            "generate",
            "--spec",
            fixture.join("spec.json").to_str().unwrap(),
            "--out",
            out_dir.to_str().unwrap(),
            "--seed",
            "1",
            "--persons",
            "20",
        ])
        .output()
        .expect("runs reg-mock generate");
    assert!(
        output.status.success(),
        "generate failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let got = std::fs::read(out_dir.join("lisa_2020.txt")).expect("lisa_2020.txt written");
    let expected =
        std::fs::read(fixture.join("expected/lisa_2020.txt")).expect("expected fixture bytes");
    assert_eq!(got, expected);
    assert!(!out_dir.join("lisa_2020.parquet").exists());

    let manifest: Value = serde_json::from_slice(
        &std::fs::read(out_dir.join("mock_manifest.json")).expect("mock_manifest.json"),
    )
    .expect("valid manifest JSON");
    assert_eq!(manifest["files"][0]["file"], "lisa_2020.txt");
    assert_eq!(manifest["files"][0]["rows"], 13);
}
