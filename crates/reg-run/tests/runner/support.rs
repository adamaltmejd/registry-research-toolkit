//! The suite's fixtures: the gate's passing case, a synthetic project and scratch
//! folders.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU32, Ordering};

/// The gate corpus's passing case for the shipped schema and policy.
const PASS_CASE: &str = "../../reg_export_gate/tests/cases/pass-aggregates";

/// A gate file: its own name and version, and its bytes.
pub struct GateFile {
    pub name: String,
    pub version: u64,
    pub bytes: Vec<u8>,
}

/// The gate binary, and its schema, policy and passing candidate, read from its
/// case.
pub struct Gate {
    pub bin: PathBuf,
    /// The gate's own version, which its receipts carry.
    pub version: String,
    pub schema: GateFile,
    pub policy: GateFile,
    pub candidate: PathBuf,
}

fn gate_file(case_dir: &Path, case: &serde_json::Value, key: &str) -> GateFile {
    let path = case_dir.join(case[key].as_str().expect("a file path"));
    let bytes = fs::read(&path).expect("the gate file");
    let json: serde_json::Value = serde_json::from_slice(&bytes).expect("gate file JSON");
    GateFile {
        name: json["name"].as_str().expect("a name").to_owned(),
        version: json["version"].as_u64().expect("a version"),
        bytes,
    }
}

/// A new, empty folder of the system's temporary folder, short enough to hold a
/// socket path, by its real path: the runner refuses config paths through a link
/// (macOS `/var`, a linked `TMPDIR`).
pub fn scratch() -> PathBuf {
    static N: AtomicU32 = AtomicU32::new(0);
    let dir = std::env::temp_dir().join(format!(
        "rr-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    fs::canonicalize(&dir).unwrap()
}

pub fn gate() -> &'static Gate {
    static GATE: OnceLock<Gate> = OnceLock::new();
    GATE.get_or_init(|| {
        let bin = reg_conformance::binary("reg-export-gate", "REG_EXPORT_GATE_BIN");
        assert!(
            bin.is_file(),
            "{} is missing: cargo build -p reg-export-gate",
            bin.display()
        );
        let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
        let case_dir = manifest.join(PASS_CASE);
        let case: serde_json::Value =
            serde_json::from_slice(&fs::read(case_dir.join("case.json")).expect("case.json"))
                .expect("case JSON");
        let candidate = scratch().join("candidate");
        crate::materialize::materialize(
            &candidate,
            case["candidate"].as_object().expect("a candidate"),
        );
        let gate_toml: toml::Table = toml::from_str(
            &fs::read_to_string(manifest.join("../reg-export-gate/Cargo.toml")).unwrap(),
        )
        .unwrap();
        Gate {
            bin,
            version: gate_toml["package"]["version"].as_str().unwrap().to_owned(),
            schema: gate_file(&case_dir, &case, "schema"),
            policy: gate_file(&case_dir, &case, "policy"),
            candidate,
        }
    })
}

pub fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@t"])
        .args(args)
        .output()
        .expect("git");
    assert!(out.status.success(), "git {args:?}: {out:?}");
}

/// The job `main` of a synthetic project.
pub struct Job<'a> {
    pub run: &'a str,
    pub validate: &'a str,
    pub timeout: &'a str,
    /// Overrides the schema's pin in `[gate]`.
    pub schema_sha256: Option<&'a str>,
    /// A lockfile (`lock.txt`), named by `[environment]` with the library `lib`;
    /// the working tree has a git-ignored `lib/ready`, as a synced library would.
    pub lockfile: Option<&'a str>,
}

impl Default for Job<'_> {
    fn default() -> Self {
        Job {
            // A real run: the runner sets the mode, and the data is the project's
            // one folder (the harness puts `persons.csv` in it).
            run: r#"test "$REG_MODE" = real && test "$REG_CPUS" = 1 && test -f "$REG_DATA/persons.csv" || exit 4
cp fixture/*.parquet "$REG_EXPORT"/"#,
            validate: r#"test "$REG_CPUS" = 1 && echo main"#,
            timeout: "1m",
            schema_sha256: None,
            lockfile: None,
        }
    }
}

/// The synthetic project, committed on `main`, in `dir`: `fixture/` (the gate's
/// passing candidate), the pinned schema and policy in `src/`, `runner.toml`,
/// `.regkit/mock-data/`, an untracked `untracked.txt` and an ignored
/// `ignored.txt`.
pub fn project(dir: &Path, job: &Job<'_>) {
    let gate = gate();
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::create_dir_all(dir.join("fixture")).unwrap();
    fs::create_dir_all(dir.join(".regkit/mock-data")).unwrap();
    fs::write(dir.join(".regkit/mock-data/persons.csv"), "id\n1\n").unwrap();
    for entry in fs::read_dir(&gate.candidate).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), dir.join("fixture").join(entry.file_name())).unwrap();
    }
    let mut pins = toml::Table::new();
    for (kind, file) in [("schema", &gate.schema), ("policy", &gate.policy)] {
        fs::write(
            dir.join(format!("src/{}.{kind}.json", file.name)),
            &file.bytes,
        )
        .unwrap();
        let sha = match (kind, job.schema_sha256) {
            ("schema", Some(sha)) => sha.to_owned(),
            _ => reg_core::sha256_hex(&file.bytes),
        };
        let mut pin = toml::Table::new();
        pin.insert("name".into(), file.name.clone().into());
        pin.insert(
            "version".into(),
            i64::try_from(file.version).unwrap().into(),
        );
        pin.insert("sha256".into(), sha.into());
        pins.insert(kind.into(), pin.into());
    }
    let mut spec = toml::Table::new();
    spec.insert("run".into(), job.run.into());
    spec.insert("validate".into(), job.validate.into());
    spec.insert("cpus".into(), 1.into());
    spec.insert("memory".into(), "1G".into());
    spec.insert("timeout".into(), job.timeout.into());
    let mut jobs = toml::Table::new();
    jobs.insert("main".into(), spec.into());
    let mut runner = toml::Table::new();
    runner.insert("gate".into(), pins.into());
    runner.insert("jobs".into(), jobs.into());
    if let Some(lock) = job.lockfile {
        fs::write(dir.join("lock.txt"), lock).unwrap();
        let mut env = toml::Table::new();
        env.insert("lockfile".into(), "lock.txt".into());
        env.insert("library".into(), "lib".into());
        fs::create_dir_all(dir.join("lib")).unwrap();
        fs::write(dir.join("lib/ready"), "").unwrap();
        runner.insert("environment".into(), env.into());
    }
    fs::write(dir.join("runner.toml"), toml::to_string(&runner).unwrap()).unwrap();
    fs::write(dir.join(".gitignore"), ".regkit/\nignored.txt\nlib/\n").unwrap();
    git(dir, &["init", "-q", "-b", "main"]);
    git(dir, &["add", "."]);
    git(dir, &["commit", "-q", "-m", "project"]);
    fs::write(dir.join("untracked.txt"), "u").unwrap();
    fs::write(dir.join("ignored.txt"), "i").unwrap();
}

/// Another passing case of the gate's corpus under the same schema and policy,
/// its candidate written into `dir`.
pub fn candidate(case: &str, dir: &Path) {
    let case_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../reg_export_gate/tests/cases")
        .join(case);
    let case: serde_json::Value =
        serde_json::from_slice(&fs::read(case_dir.join("case.json")).expect("case.json"))
            .expect("case JSON");
    crate::materialize::materialize(dir, case["candidate"].as_object().expect("a candidate"));
}
