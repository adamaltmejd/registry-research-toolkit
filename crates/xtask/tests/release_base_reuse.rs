//! `cargo xtask release-base-reuse --previous`: when may release 8a carry the previous
//! catalog forward? Against a tiny workspace in a temporary git repository, from a
//! commit tagged as the previous release: a version-only bump of a crate outside the
//! builder's closure carries (exit 0); a dependency change in that crate's manifest, a
//! closure crate's version bump (seen in Cargo.lock) and an unparseable manifest rebuild.
//! Regression caught: the version-only exemption failing open, so a release carries a
//! catalog its builder would now build differently; 8b verify and 8c diff compare against
//! that same previous catalog and would not see it.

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
    let db = db.to_str().unwrap();
    let args = ["release-base-reuse", "--previous", "reg_meta/v0.1.0", db];
    let out = run(repo, env!("CARGO_BIN_EXE_xtask"), &args);
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
    )
}

/// A workspace (`reg-build` → `reg-core`, and `reader` outside the closure) committed
/// and tagged `reg_meta/v0.1.0`, and that release's catalog as far as the check reads
/// it: its meta records. Returns the scratch root, the repository and the catalog.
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
        "[workspace]\nresolver = \"3\"\nmembers = [\"crates/reg-build\", \"crates/reg-core\", \"crates/reader\"]\n",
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
    git(&repo, &["init", "-q"]);
    run(&repo, "cargo", &["generate-lockfile", "--offline"]);
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "previous release"]);
    git(&repo, &["tag", "reg_meta/v0.1.0"]);

    let db = root.join("prev.db");
    let schema = reg_core::CATALOG_SCHEMA_VERSION;
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(&format!(
            "PRAGMA user_version = {schema};
             CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO meta VALUES ('catalog_version', '0.1.0'), ('schema_version', '{schema}'),
               ('sqlite_version', '{}'), ('builder_version', '0.0.0');",
            rusqlite::version()
        ))
        .unwrap();
    (root, repo, db)
}

#[test]
fn carry_only_when_the_builder_cannot_change() {
    let (root, repo, db) = previous_release();
    let reset = || git(&repo, &["reset", "-q", "--hard", "reg_meta/v0.1.0"]);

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
