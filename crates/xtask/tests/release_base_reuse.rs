//! `cargo xtask release-base-reuse`: when may release 8a carry an earlier catalog
//! forward? Against a tiny workspace in a temporary git repository, from a
//! commit tagged as the previous release: a version-only bump of a crate outside the
//! builder's closure carries (exit 0); a dependency change in that crate's manifest, a
//! closure crate's version bump (seen in Cargo.lock) and an unparseable manifest rebuild.
//! Regression caught: the version-only exemption failing open, so a release carries a
//! catalog its builder would now build differently; 8b verify and 8c diff compare against
//! that same previous catalog and would not see it.
//!
//! A catalog candidate (`--candidate`) carries only when its recorded version is its
//! commit's `reg-meta` version (`0.0.0-dev` on main), never a release's. Regression
//! caught: a catalog built at some other version, or one the commit did not build, being
//! restamped as a release.
//!
//! `--since`, `candidate.yml`'s question, also counts what the steward check runs: a
//! change in `reg-meta` alone needs a candidate (exit 1) while a release still carries
//! the catalog, and prose needs neither. Regression caught: the two questions merged, so
//! server code ships that no steward check ran, or a server change rebuilds the catalog.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn run(dir: &Path, program: &str, args: &[&str]) -> Output {
    let out = Command::new(program)
        .current_dir(dir)
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("{program}: {e}"));
    assert!(
        out.status.success() || program != "git" && program != "cargo",
        "{program} {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

fn git(repo: &Path, args: &[&str]) {
    let mut all = vec![
        "-c",
        "user.name=t",
        "-c",
        "user.email=t@t",
        "-c",
        "commit.gpgsign=false",
    ];
    all.extend(args);
    run(repo, "git", &all);
}

fn write(repo: &Path, path: &str, text: &str) {
    let path = repo.join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn manifest(name: &str, version: &str, deps: &str) -> String {
    format!(
        "[package]\nname = \"{name}\"\nversion = \"{version}\"\nedition = \"2024\"\n\n[dependencies]\n{deps}"
    )
}

/// Commit the working tree (with a fresh lockfile when `lock`), then run the check.
fn check(repo: &Path, db: &Path, lock: bool) -> (i32, String) {
    if lock {
        run(repo, "cargo", &["generate-lockfile", "--offline"]);
    }
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-qm", "case"]);
    reuse(repo, &["--previous", "v0.1.0", db.to_str().unwrap()])
}

fn reuse(repo: &Path, args: &[&str]) -> (i32, String) {
    let mut all = vec!["release-base-reuse"];
    all.extend(args);
    let out = run(repo, env!("CARGO_BIN_EXE_xtask"), &all);
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
    )
}

/// A workspace (`reg-build` → `reg-core`; `reader`, `reg-meta`, `reg-conformance` and
/// `xtask` outside the closure) committed and tagged `v0.1.0`, and that release's
/// catalog as far as the check reads it: its meta records. Returns the scratch root, the
/// repository and the catalog.
fn previous_release() -> (PathBuf, PathBuf, PathBuf) {
    let root = std::env::temp_dir().join(format!(
        "xtask-reuse-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let repo = root.join("repo");
    fs::create_dir_all(&repo).unwrap();
    let toolchain = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../rust-toolchain.toml");
    fs::copy(toolchain, repo.join("rust-toolchain.toml")).unwrap();
    write(
        &repo,
        "Cargo.toml",
        "[workspace]\nresolver = \"3\"\nmembers = [\"crates/reg-build\", \"crates/reg-core\", \"crates/reader\", \"crates/reg-meta\", \"crates/reg-conformance\", \"crates/xtask\"]\n",
    );
    let on_core = "reg-core = { path = \"../reg-core\" }\n";
    write(
        &repo,
        "crates/reg-build/Cargo.toml",
        &manifest("reg-build", "0.0.0", on_core),
    );
    write(&repo, "crates/reg-build/src/main.rs", "fn main() {}\n");
    write(
        &repo,
        "crates/reg-core/Cargo.toml",
        &manifest("reg-core", "0.0.0", ""),
    );
    write(&repo, "crates/reg-core/src/lib.rs", "");
    write(
        &repo,
        "crates/reader/Cargo.toml",
        &manifest("reader", "0.1.0", ""),
    );
    write(&repo, "crates/reader/src/lib.rs", "");
    write(
        &repo,
        "crates/reg-meta/Cargo.toml",
        &manifest("reg-meta", "0.0.0-dev", ""),
    );
    write(&repo, "crates/reg-meta/src/lib.rs", "");
    write(
        &repo,
        "crates/reg-conformance/Cargo.toml",
        &manifest("reg-conformance", "0.0.0", ""),
    );
    write(&repo, "crates/reg-conformance/src/lib.rs", "");
    write(
        &repo,
        "crates/xtask/Cargo.toml",
        &manifest("xtask", "0.0.0", ""),
    );
    write(&repo, "crates/xtask/src/lib.rs", "");
    git(&repo, &["init", "-q"]);
    run(&repo, "cargo", &["generate-lockfile", "--offline"]);
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "previous release"]);
    git(&repo, &["tag", "v0.1.0"]);

    let db = root.join("prev.db");
    catalog(&db, "0.1.0");
    (root, repo, db)
}

/// A catalog at `path` as far as the check reads it: its meta records, at `version`.
fn catalog(path: &Path, version: &str) {
    let schema = reg_core::CATALOG_SCHEMA_VERSION;
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(&format!(
            "PRAGMA user_version = {schema};
             CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO meta VALUES ('catalog_version', '{version}'), ('schema_version', '{schema}'),
               ('sqlite_version', '{}'), ('builder_version', '0.0.0');",
            rusqlite::version()
        ))
        .unwrap();
}

#[test]
fn carry_only_when_the_builder_cannot_change() {
    let (root, repo, db) = previous_release();
    let reset = || git(&repo, &["reset", "-q", "--hard", "v0.1.0"]);

    write(
        &repo,
        "crates/reader/Cargo.toml",
        &manifest("reader", "0.2.0", ""),
    );
    let (code, stdout) = check(&repo, &db, true);
    assert_eq!(
        code, 0,
        "version-only bump outside the closure carries:\n{stdout}"
    );

    reset();
    let on_core = "reg-core = { path = \"../reg-core\" }\n";
    write(
        &repo,
        "crates/reader/Cargo.toml",
        &manifest("reader", "0.1.0", on_core),
    );
    let (code, stdout) = check(&repo, &db, true);
    assert_eq!(code, 1, "a dependency change rebuilds:\n{stdout}");

    reset();
    write(
        &repo,
        "crates/reg-core/Cargo.toml",
        &manifest("reg-core", "0.0.1", ""),
    );
    let (code, stdout) = check(&repo, &db, true);
    assert_eq!(
        code, 1,
        "a closure crate's version bump rebuilds:\n{stdout}"
    );
    assert!(stdout.lines().any(|l| l.trim() == "Cargo.lock"), "{stdout}");

    reset();
    write(&repo, "crates/reader/Cargo.toml", "[package\nname = ");
    let (code, stdout) = check(&repo, &db, false);
    assert_ne!(code, 0, "an unparseable manifest never carries:\n{stdout}");

    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn a_candidate_carries_only_at_its_commits_version() {
    let (root, repo, _) = previous_release();
    let candidate = String::from_utf8(run(&repo, "git", &["rev-parse", "HEAD"]).stdout).unwrap();
    let candidate = candidate.trim();
    write(&repo, "README.md", "not a builder input\n");
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "after the candidate"]);

    let dev = root.join("candidate-dev.db");
    catalog(&dev, "0.0.0-dev");
    let (code, stdout) = reuse(&repo, &["--candidate", candidate, dev.to_str().unwrap()]);
    assert_eq!(
        code, 0,
        "a candidate at its commit's version carries:\n{stdout}"
    );

    let released = root.join("candidate-released.db");
    catalog(&released, "0.1.0");
    let (code, stdout) = reuse(
        &repo,
        &["--candidate", candidate, released.to_str().unwrap()],
    );
    assert_eq!(
        code, 2,
        "a catalog at another version is refused:\n{stdout}"
    );

    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn since_also_counts_what_the_steward_check_runs() {
    let (root, repo, db) = previous_release();
    let db = db.to_str().unwrap();
    let commit = |path: &str| {
        write(&repo, path, "// changed\n");
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-qm", "case"]);
    };

    commit("README.md");
    let (code, stdout) = reuse(&repo, &["--since", "v0.1.0"]);
    assert_eq!(code, 0, "prose needs no candidate:\n{stdout}");

    commit("crates/reg-meta/src/lib.rs");
    let (code, stdout) = reuse(&repo, &["--since", "v0.1.0"]);
    assert_eq!(code, 1, "a server change needs a candidate:\n{stdout}");
    let (code, stdout) = reuse(&repo, &["--previous", "v0.1.0", db]);
    assert_eq!(code, 0, "and a release still carries:\n{stdout}");

    fs::remove_dir_all(&root).unwrap();
}
