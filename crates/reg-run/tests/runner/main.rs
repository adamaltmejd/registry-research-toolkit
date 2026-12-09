//! The runner suite (crates/reg-run/DESIGN.md, "Tests"): a synthetic project in a real
//! git repository, the job as a real subprocess and the real gate. Run by
//! `scripts/gate.sh rust` after `cargo build --workspace`, or by hand:
//! `cargo build -p reg-export-gate && cargo test -p reg-run --test runner`.

// The gate corpus's folder format, so the passing export here is the gate's own
// passing case and follows it when the gate changes.
#[path = "../../../reg-export-gate/tests/corpus/materialize.rs"]
#[allow(dead_code)]
mod materialize;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::Deserialize;

/// The gate corpus's passing case for the shipped schema and policy.
const PASS_CASE: &str = "../../reg_export_gate/tests/cases/pass-aggregates";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Cases {
    case: Vec<Case>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    name: String,
    #[allow(dead_code)]
    fails_if: String,
    run: String,
    validate: Option<String>,
    timeout: Option<String>,
    schema_sha256: Option<String>,
    expect: String,
}

/// The gate's schema, policy and passing candidate, read from its case.
struct Gate {
    bin_dir: PathBuf,
    schema: (String, u64, Vec<u8>),
    policy: (String, u64, Vec<u8>),
    candidate: PathBuf,
}

fn gate_file(case_dir: &Path, case: &serde_json::Value, key: &str) -> (String, u64, Vec<u8>) {
    let path = case_dir.join(case[key].as_str().expect("a file path"));
    let bytes = fs::read(&path).expect("the gate file");
    let json: serde_json::Value = serde_json::from_slice(&bytes).expect("gate file JSON");
    let name = json["name"].as_str().expect("a name").to_owned();
    (name, json["version"].as_u64().expect("a version"), bytes)
}

fn gate(scratch: &Path) -> Gate {
    let bin = reg_conformance::binary("reg-export-gate", "REG_EXPORT_GATE_BIN");
    assert!(
        bin.is_file(),
        "{} is missing: cargo build -p reg-export-gate",
        bin.display()
    );
    let case_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join(PASS_CASE);
    let case: serde_json::Value =
        serde_json::from_slice(&fs::read(case_dir.join("case.json")).expect("case.json"))
            .expect("case JSON");
    let candidate = scratch.join("candidate");
    materialize::materialize(
        &candidate,
        case["candidate"].as_object().expect("a candidate"),
    );
    Gate {
        bin_dir: bin.parent().expect("the gate's folder").to_owned(),
        schema: gate_file(&case_dir, &case, "schema"),
        policy: gate_file(&case_dir, &case, "policy"),
        candidate,
    }
}

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@t"])
        .args(args)
        .output()
        .expect("git");
    assert!(out.status.success(), "git {args:?}: {out:?}");
}

/// The synthetic project for `case`, committed, in `dir`.
fn project(dir: &Path, gate: &Gate, case: &Case) {
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::create_dir_all(dir.join("fixture")).unwrap();
    fs::create_dir_all(dir.join(".regmeta/mock-data")).unwrap();
    fs::write(dir.join(".regmeta/mock-data/persons.csv"), "id\n1\n").unwrap();
    for entry in fs::read_dir(&gate.candidate).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), dir.join("fixture").join(entry.file_name())).unwrap();
    }
    let mut pins = toml::Table::new();
    for (kind, (name, version, bytes)) in [("schema", &gate.schema), ("policy", &gate.policy)] {
        fs::write(dir.join(format!("src/{name}.{kind}.json")), bytes).unwrap();
        let sha = match (kind, &case.schema_sha256) {
            ("schema", Some(sha)) => sha.clone(),
            _ => reg_core::sha256_hex(bytes),
        };
        let mut pin = toml::Table::new();
        pin.insert("name".into(), name.clone().into());
        pin.insert("version".into(), i64::try_from(*version).unwrap().into());
        pin.insert("sha256".into(), sha.into());
        pins.insert(kind.into(), pin.into());
    }
    let mut job = toml::Table::new();
    job.insert("run".into(), case.run.clone().into());
    let validate = case.validate.clone().unwrap_or_else(|| "echo main".into());
    job.insert("validate".into(), validate.into());
    job.insert("cpus".into(), 1.into());
    job.insert("memory".into(), "1G".into());
    let timeout = case.timeout.clone().unwrap_or_else(|| "1m".into());
    job.insert("timeout".into(), timeout.into());
    let mut jobs = toml::Table::new();
    jobs.insert("main".into(), job.into());
    let mut runner = toml::Table::new();
    runner.insert("gate".into(), pins.into());
    runner.insert("jobs".into(), jobs.into());
    fs::write(dir.join("runner.toml"), toml::to_string(&runner).unwrap()).unwrap();
    fs::write(dir.join(".gitignore"), ".regmeta/\nignored.txt\n").unwrap();
    git(dir, &["init", "-q"]);
    git(dir, &["add", "."]);
    git(dir, &["commit", "-q", "-m", "project"]);
    fs::write(dir.join("untracked.txt"), "u").unwrap();
    fs::write(dir.join("ignored.txt"), "i").unwrap();
}

/// `reg-run local main` in the project: its exit status and last stdout line.
fn local(dir: &Path, gate: &Gate) -> (Option<i32>, String, String) {
    let path = std::env::join_paths(std::iter::once(gate.bin_dir.clone()).chain(
        std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()),
    ))
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_reg-run"))
        .args(["local", "main"])
        .current_dir(dir)
        .env("PATH", path)
        // A caller's own REGMETA_* never reaches a step.
        .env("REGMETA_DATA", "/caller")
        .output()
        .expect("reg-run");
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    // The kept gate folder is the mock run's; this test has no use for it.
    if let Some(kept) = stderr.lines().find_map(|l| l.strip_prefix("gate folder: ")) {
        let _ = fs::remove_dir_all(Path::new(kept).parent().expect("the run's scratch"));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let last = stdout.lines().last().unwrap_or_default().to_owned();
    (out.status.code(), last, stderr)
}

#[test]
fn local_runs_give_the_server_status() {
    let cases: Cases = toml::from_str(
        &fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/runner/local.toml"))
            .unwrap(),
    )
    .unwrap();
    let scratch = std::env::temp_dir().join(format!("reg-run-test-{}", std::process::id()));
    let _ = fs::remove_dir_all(&scratch);
    fs::create_dir_all(&scratch).unwrap();
    let gate = gate(&scratch);
    let failures: Vec<String> = std::thread::scope(|s| {
        let handles: Vec<_> = cases
            .case
            .iter()
            .map(|case| {
                let (gate, dir) = (&gate, scratch.join(&case.name));
                s.spawn(move || {
                    project(&dir, gate, case);
                    let (code, status, stderr) = local(&dir, gate);
                    let want_code = if case.expect == "awaiting_review" {
                        0
                    } else {
                        10
                    };
                    (status != case.expect || code != Some(want_code)).then(|| {
                        format!(
                            "{}: got {status:?} (exit {code:?}), want {:?}\n{stderr}",
                            case.name, case.expect
                        )
                    })
                })
            })
            .collect();
        handles
            .into_iter()
            .filter_map(|h| h.join().unwrap())
            .collect()
    });
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    let _ = fs::remove_dir_all(&scratch);
}
