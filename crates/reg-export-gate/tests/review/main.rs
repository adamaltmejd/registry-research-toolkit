//! `reg-export-gate review`, the rendered review, at the binary's boundary
//! (`crates/reg-export-gate/DESIGN.md`, "`review`: the renderer"). The render
//! is Rust only (the R gate has none), so the corpus cannot hold it. It runs
//! the corpus case `review-rows-added-removed` through the binary's `check`
//! (its baseline, then its candidate), then renders the sealed export against
//! the baseline with the run's gate-time review as the flags, with the first
//! table of `counts.parquet` open.

#[path = "../corpus/materialize.rs"]
mod materialize;

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use reg_export_gate::{RECEIPT, VERSION};
use serde_json::Value;

const CASE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../reg_export_gate/tests/cases/review-rows-added-removed"
);

fn gate(args: &[&Path]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_reg-export-gate"))
        .args(args)
        .output()
        .expect("the binary runs")
}

fn receipt_hash(folder: &Path) -> String {
    reg_core::sha256_hex(std::fs::read(folder.join(RECEIPT)).expect("a receipt"))
}

/// The case checked through the binary: its root, the export, the baseline,
/// the schema and the run's gate-time review, kept beside them.
struct Sealed {
    root: PathBuf,
    export: PathBuf,
    baseline: PathBuf,
    schema: PathBuf,
    flags: PathBuf,
}

fn sealed(name: &str) -> Sealed {
    let root = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("review")
        .join(name);
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("a root");
    let case: Value =
        serde_json::from_slice(&std::fs::read(Path::new(CASE).join("case.json")).expect("case"))
            .expect("JSON");
    let at = |key: &str| Path::new(CASE).join(case[key].as_str().expect("a path"));
    let (schema, policy) = (at("schema"), at("policy"));
    let check = |staging: &Path, output: &Path, baseline: Option<&Path>| {
        let mut args: Vec<PathBuf> = ["check", "--staging"]
            .iter()
            .map(PathBuf::from)
            .chain([
                staging.to_path_buf(),
                "--output".into(),
                output.to_path_buf(),
            ])
            .chain([
                "--schema".into(),
                schema.clone(),
                "--policy".into(),
                policy.clone(),
                "--source".into(),
                "0".repeat(40).into(),
            ])
            .collect();
        if let Some(b) = baseline {
            args.extend([
                "--baseline".into(),
                b.to_path_buf(),
                "--baseline-receipt".into(),
            ]);
            args.push(receipt_hash(b).into());
        }
        let args: Vec<&Path> = args.iter().map(PathBuf::as_path).collect();
        assert_eq!(gate(&args).stdout, b"pass\n");
    };
    let materialized = |dir: &str, candidate: &Value| {
        let staging = root.join(dir);
        materialize::materialize(&staging, candidate.as_object().expect("a candidate"));
        staging
    };
    let baseline = root.join("baseline");
    check(
        &materialized("baseline-staging", &case["baseline"]["candidate"]),
        &baseline,
        None,
    );
    let export = root.join("export");
    check(
        &materialized("staging", &case["candidate"]),
        &export,
        Some(&baseline),
    );
    let flags = root.join("flags.json");
    std::fs::copy(root.join(".diagnostics/export_gate_review.json"), &flags).expect("a review");
    Sealed {
        root,
        export,
        baseline,
        schema,
        flags,
    }
}

fn render(s: &Sealed) -> Output {
    let receipt = PathBuf::from(receipt_hash(&s.export));
    let baseline_receipt = PathBuf::from(receipt_hash(&s.baseline));
    gate(&[
        Path::new("review"),
        Path::new("--export"),
        &s.export,
        Path::new("--receipt"),
        &receipt,
        Path::new("--schema"),
        &s.schema,
        Path::new("--flags"),
        &s.flags,
        Path::new("--baseline"),
        &s.baseline,
        Path::new("--baseline-receipt"),
        &baseline_receipt,
        Path::new("--table"),
        Path::new("0:0"),
    ])
}

#[test]
fn the_render_is_the_review_with_values_suppressions_and_flags() {
    // Regressions this catches: a row status or row number that differs from
    // the review's, a value rendered in another form (an int64 as a number, a
    // date as a day count), a suppression or flag on the wrong row, a removed
    // row without its approved values, a true figure in the render.
    let s = sealed("golden");
    let out = render(&s);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8(out.stdout).expect("UTF-8");
    assert!(!text.contains("7340033"), "the render holds a truth");
    let got: Value = serde_json::from_str(&text).expect("JSON");
    let golden = include_str!("render.json")
        .replace("<version>", VERSION)
        .replace("<receipt>", &receipt_hash(&s.export))
        .replace("<baseline_receipt>", &receipt_hash(&s.baseline));
    let want: Value = serde_json::from_str(&golden).expect("the golden");
    assert_eq!(got, want, "{text}");
}

#[test]
fn an_export_changed_after_sealing_is_refused() {
    // Regression: the render would show bytes other than the sealed ones.
    let s = sealed("tampered");
    let file = s.export.join("counts.parquet");
    let mut bytes = std::fs::read(&file).expect("a file");
    bytes.push(0);
    std::fs::write(&file, bytes).expect("tampered");
    let out = render(&s);
    assert_eq!(out.status.code(), Some(15));
    assert_eq!(out.stdout, b"refused: delivery\n");
    assert_eq!(out.stderr, b"receipt_mismatch\n");
    let _ = std::fs::remove_dir_all(&s.root);
}
