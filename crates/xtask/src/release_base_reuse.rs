//! `cargo xtask release-base-reuse`: may a release reuse a catalog built earlier?
//!
//! ```text
//! cargo xtask release-base-reuse <earlier evidence dir>
//! cargo xtask release-base-reuse --previous <vX.Y.Z> <its reg_meta.db>
//! ```
//!
//! Run from the release checkout (clean, at the release commit). The catalog is a
//! deterministic function of the `reg-build` binary, the curation tree (including the
//! inputs pin, `curation/inputs.toml`), the toolchain and the build flags, so a reuse is
//! safe exactly when all of those are unchanged between the commit that built it and
//! the release commit. Two sources:
//!
//! - An earlier evidence build of this release (maintainer ruling 2026-11-04): reused
//!   as it is.
//! - The previous published release's catalog (maintainer decision 2026-12-15): carried
//!   forward with `reg-build restamp`, which writes the bytes a fresh build at this
//!   release's version would. A carried catalog is itself those bytes, so the previous
//!   release's commit stands for whichever commit built it.
//!
//! What the diff covers:
//!
//! - Builder closure: the workspace crates `reg-build` depends on (normal and build
//!   dependencies, not dev), read from `cargo metadata` at the release commit, so a new
//!   crate joins without editing this file. A new dependency edge changes a closure
//!   crate's `Cargo.toml`, which the diff sees. Every other member's `Cargo.toml` too:
//!   the `--workspace` build unifies features, so a reader crate's manifest can change
//!   what the builder links. Plus `curation/`, the root `Cargo.toml` and `Cargo.lock`,
//!   `.cargo/`, any `rust-toolchain*` and `scripts/release-build.sh` (step 8a's flags).
//! - A change to `Cargo.lock` or a non-closure member's `Cargo.toml` that only moves
//!   non-closure members' own versions (every release bump moves `reg-meta`'s) is not a
//!   change: the builder neither links nor reads them. Anything else in those files, or
//!   a file that does not parse, is.
//!
//! An evidence directory must also hold what step 8a records for a build:
//! `source-revision`, `rustc.txt` (equal to `rustc -vV` here), `build-args.txt` (`--release`
//! and `--catalog-version` equal to this release's `reg-meta` version and to the base's
//! `meta.catalog_version`), `base.sha256` and `catalog/reg_meta.db` still hashing to it. A
//! step's result carries over only when the evidence's `passed` file lists it against
//! this base digest (each step appends `<step> <base sha>` once it passes); only 8b and
//! 8c can. Conformance (8d) runs the release commit's server, so it and the 8e
//! `base_sha` check always run at the release commit.
//!
//! A previous release's catalog must record that release's version as
//! `meta.catalog_version`, and meet `reg-build restamp`'s preconditions: this toolkit's
//! catalog schema version (`user_version` and `meta.schema_version`), its SQLite and its
//! `reg-build` version. Its toolchain is the pinned `rust-toolchain.toml` the diff covers.
//! Every check runs again on the carried catalog (8b-8e).
//!
//! A missing or inconsistent record fails closed. Exit 0: reuse (or carry) the catalog.
//! Exit 1: rebuild it. Exit 2: the records do not support a reuse; rebuild it.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Command;

use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::Value;
use sha2::{Digest, Sha256};

const EXIT_REBUILD: u8 = 1;
const EXIT_REFUSED: u8 = 2;

const USAGE: &str = "usage: cargo xtask release-base-reuse <earlier evidence dir>
       cargo xtask release-base-reuse --previous <vX.Y.Z> <its reg_meta.db>";

const ALWAYS_BUILDER: [&str; 6] = [
    "curation",
    "Cargo.toml",
    "Cargo.lock",
    ".cargo",
    ":(glob)rust-toolchain*",
    "scripts/release-build.sh",
];

/// Step 8a's `reg-build build` value options.
const BUILD_VALUES: [&str; 6] = [
    "--inputs",
    "--assets",
    "--curation",
    "--out",
    "--catalog-version",
    "--report",
];

#[must_use]
pub fn main(args: &[String]) -> u8 {
    let source = match args {
        [evidence] => Source::Evidence(PathBuf::from(evidence)),
        [flag, tag, db] if flag == "--previous" => Source::Previous {
            tag: tag.clone(),
            db: PathBuf::from(db),
        },
        _ => {
            eprintln!("{USAGE}");
            return EXIT_REFUSED;
        }
    };
    match run(&source) {
        Ok(code) => code,
        Err(message) => {
            eprintln!("{message}");
            EXIT_REFUSED
        }
    }
}

/// A refusal of the records; the caller prints it with the rebuild advice.
struct Refused(String);

fn refused(message: impl Into<String>) -> Refused {
    Refused(message.into())
}

/// Stdout of a command that must succeed.
fn output(program: &str, args: &[&str]) -> Result<String, String> {
    let out = Command::new(program)
        .args(args)
        .output()
        .map_err(|e| format!("command failed: {program} {}: {e}", args.join(" ")))?;
    if !out.status.success() {
        return Err(format!(
            "command failed: {program} {}\n{}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim_end()
        ));
    }
    String::from_utf8(out.stdout).map_err(|e| format!("{program}: {e}"))
}

/// What the earlier catalog is.
enum Source {
    Evidence(PathBuf),
    Previous { tag: String, db: PathBuf },
}

/// The builder paths that differ between `built` and `release`, less the files whose
/// only change is a non-closure member's own version.
fn changed(built: &str, release: &str, paths: &PathSets) -> Result<Vec<String>, String> {
    let mut args = vec!["diff", "--name-only", built, release, "--"];
    args.extend(paths.builder.iter().map(String::as_str));
    Ok(output("git", &args)?
        .split_whitespace()
        .filter(|path| !version_only(built, release, path, paths))
        .map(str::to_owned)
        .collect())
}

/// `path` differs between the two commits only in non-closure members' versions: in
/// `Cargo.lock`, their own `[[package]]` entries' `version`; in a non-closure member's
/// `Cargo.toml`, `package.version`. False for any other file, or one that is missing or
/// does not parse on either side.
fn version_only(built: &str, release: &str, path: &str, paths: &PathSets) -> bool {
    let member_manifest = paths.reader_manifests.iter().any(|m| m == path);
    if path != "Cargo.lock" && !member_manifest {
        return false;
    }
    let read = |rev: &str| -> Option<toml::Table> {
        let mut table: toml::Table = output("git", &["show", &format!("{rev}:{path}")])
            .ok()?
            .parse()
            .ok()?;
        if member_manifest {
            table
                .get_mut("package")?
                .as_table_mut()?
                .remove("version")?;
        } else {
            for package in table.get_mut("package")?.as_array_mut()? {
                let package = package.as_table_mut()?;
                let name = package.get("name")?.as_str()?;
                if !package.contains_key("source") && paths.reader_names.contains(name) {
                    package.remove("version")?;
                }
            }
        }
        Some(table)
    };
    matches!((read(built), read(release)), (Some(a), Some(b)) if a == b)
}

/// The previous release's commit, once its catalog supports carrying it forward.
fn check_previous(tag: &str, db: &Path, repo: &Path) -> Result<String, Refused> {
    // The `reg_meta/` prefix is the pre-`v*` tag form: delete in the next release's PR.
    let Some(version) = tag
        .strip_prefix("reg_meta/")
        .unwrap_or(tag)
        .strip_prefix('v')
    else {
        return Err(refused(format!("{tag} is not a vX.Y.Z tag")));
    };
    let commit = output(
        "git",
        &["rev-parse", "--verify", &format!("{tag}^{{commit}}")],
    )
    .map_err(|_| refused(format!("tag {tag} is not in this clone: git fetch it")))?
    .trim()
    .to_owned();
    if !db.is_file() {
        return Err(refused(format!("{} is missing", db.display())));
    }
    // `reg-build restamp`'s preconditions, so a catalog it would refuse is rebuilt rather
    // than carried into a failing restamp. One Cargo.lock: this SQLite is reg-build's.
    let builder_version = read_toml(&repo.join("crates/reg-build/Cargo.toml"))
        .map_err(refused)?
        .get("package")
        .and_then(|p| p.get("version"))
        .and_then(toml::Value::as_str)
        .ok_or_else(|| refused("crates/reg-build/Cargo.toml has no package.version"))?
        .to_owned();
    let conn = open_ro(db).map_err(refused)?;
    let user_version: u32 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .map_err(|e| refused(format!("{}: {e}", db.display())))?;
    if user_version != reg_core::CATALOG_SCHEMA_VERSION {
        return Err(refused(format!(
            "{} user_version is {user_version}, not {}",
            db.display(),
            reg_core::CATALOG_SCHEMA_VERSION
        )));
    }
    for (key, want) in [
        ("catalog_version", version.to_owned()),
        (
            "schema_version",
            reg_core::CATALOG_SCHEMA_VERSION.to_string(),
        ),
        ("sqlite_version", rusqlite::version().to_owned()),
        ("builder_version", builder_version),
    ] {
        let have = meta_value(&conn, key).map_err(refused)?;
        if have.as_deref() != Some(want.as_str()) {
            return Err(refused(format!(
                "{} meta.{key} is {}, not {want}",
                db.display(),
                have.as_deref().unwrap_or("(none)")
            )));
        }
    }
    Ok(commit)
}

fn record(evidence: &Path, name: &str) -> Result<String, Refused> {
    let path = evidence.join(name);
    if !path.is_file() {
        return Err(refused(format!(
            "{} is missing: record it in step 8a",
            path.display()
        )));
    }
    fs::read_to_string(&path)
        .map(|s| s.trim().to_owned())
        .map_err(|e| refused(format!("{}: {e}", path.display())))
}

fn sha256(path: &Path) -> Result<String, String> {
    let mut file = fs::File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut digest = Sha256::new();
    let mut buf = vec![0; 1 << 24];
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        digest.update(&buf[..n]);
    }
    Ok(reg_core::hex(&digest.finalize()))
}

fn first_word(text: &str) -> &str {
    text.split_whitespace().next().unwrap_or("")
}

fn open_ro(path: &Path) -> Result<Connection, String> {
    Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| format!("{}: {e}", path.display()))
}

fn meta_value(conn: &Connection, key: &str) -> Result<Option<String>, String> {
    conn.query_row("SELECT value FROM meta WHERE key = ?", [key], |r| r.get(0))
        .optional()
        .map_err(|e| e.to_string())
}

fn read_toml(path: &Path) -> Result<toml::Table, String> {
    fs::read_to_string(path)
        .map_err(|e| format!("{}: {e}", path.display()))?
        .parse()
        .map_err(|e| format!("{}: {e}", path.display()))
}

/// Step 8a's `reg-build build` arguments, exactly: every value option once, plus
/// `--release`. Anything else (a subset, a diagnostic flag) is not a release build.
fn build_options(args: &[&str]) -> Result<BTreeMap<String, String>, Refused> {
    let Some((&"build", rest)) = args.split_first() else {
        return Err(refused("build-args.txt is not a `reg-build build` command"));
    };
    let mut options = BTreeMap::new();
    let mut rest = rest.iter();
    while let Some(&flag) = rest.next() {
        if flag == "--release" && !options.contains_key(flag) {
            options.insert(flag.to_owned(), String::new());
        } else if BUILD_VALUES.contains(&flag)
            && !options.contains_key(flag)
            && let Some(&value) = rest.as_slice().first()
        {
            rest.next();
            options.insert(flag.to_owned(), value.to_owned());
        } else {
            return Err(refused(format!(
                "build-args.txt has an unexpected argument {flag:?}"
            )));
        }
    }
    if options.len() != BUILD_VALUES.len() + 1 {
        return Err(refused(
            "build-args.txt is not step 8a's full release build",
        ));
    }
    Ok(options)
}

/// The built commit and base digest, once every record supports reusing it.
fn check_records(evidence: &Path, repo: &Path) -> Result<(String, String), Refused> {
    let built = record(evidence, "source-revision")?;
    let commit = format!("{built}^{{commit}}");
    if output("git", &["cat-file", "-e", &commit]).is_err() {
        return Err(refused(format!(
            "built commit {built} is not in this clone: git fetch it"
        )));
    }
    let recorded_rustc = record(evidence, "rustc.txt")?;
    if recorded_rustc != output("rustc", &["-vV"]).map_err(refused)?.trim() {
        return Err(refused("rustc -vV differs from the recorded rustc.txt"));
    }
    let args = record(evidence, "build-args.txt")?;
    let args: Vec<&str> = args.split('\n').collect();
    let version = read_toml(&repo.join("crates/reg-meta/Cargo.toml"))
        .map_err(refused)?
        .get("package")
        .and_then(|p| p.get("version"))
        .and_then(toml::Value::as_str)
        .ok_or_else(|| refused("crates/reg-meta/Cargo.toml has no package.version"))?
        .to_owned();
    let options = build_options(&args)?;
    if options["--catalog-version"] != version {
        return Err(refused(format!(
            "the recorded build's --catalog-version is not {version}"
        )));
    }
    if options["--curation"] != "curation" {
        return Err(refused(
            "the recorded build did not read this checkout's curation/",
        ));
    }
    // The catalog file itself is not resolved: only its directory names the evidence.
    let db = evidence.join("catalog/reg_meta.db");
    let out = Path::new(&options["--out"]);
    let out_dir = out.parent().unwrap_or(Path::new(""));
    let out_dir = if out_dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        out_dir
    };
    let resolved = resolve(out_dir).join(out.file_name().unwrap_or_default());
    if resolved != db {
        return Err(refused(
            "the recorded build did not write this evidence's catalog",
        ));
    }
    if !db.is_file() {
        return Err(refused(format!("{} is missing", db.display())));
    }
    let catalog_version = open_ro(&db)
        .and_then(|conn| meta_value(&conn, "catalog_version"))
        .map_err(refused)?;
    if catalog_version.as_deref() != Some(version.as_str()) {
        return Err(refused(format!(
            "{} meta.catalog_version is not {version}",
            db.display()
        )));
    }
    let recorded = first_word(&record(evidence, "base.sha256")?).to_owned();
    if sha256(&db).map_err(refused)? != recorded {
        return Err(refused(format!(
            "{} no longer matches base.sha256",
            db.display()
        )));
    }
    Ok((built, recorded))
}

/// Python's non-strict `Path.resolve()`: an absolute path with symlinks resolved as far
/// as the path exists.
fn resolve(path: &Path) -> PathBuf {
    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let mut existing = absolute.as_path();
    let mut rest = Vec::new();
    loop {
        if let Ok(real) = existing.canonicalize() {
            return rest
                .iter()
                .rev()
                .fold(real, |p: PathBuf, part| p.join(part));
        }
        match (existing.parent(), existing.file_name()) {
            (Some(parent), Some(name)) => {
                rest.push(name.to_owned());
                existing = parent;
            }
            _ => return absolute,
        }
    }
}

/// Steps `passed` records against this base digest (`<step> <base sha>` lines).
fn passed_steps(evidence: &Path, base_sha: &str) -> BTreeSet<String> {
    let Ok(text) = fs::read_to_string(evidence.join("passed")) else {
        return BTreeSet::new();
    };
    text.lines()
        .filter_map(
            |line| match line.split_whitespace().collect::<Vec<_>>()[..] {
                [step, sha] if sha == base_sha => Some(step.to_owned()),
                _ => None,
            },
        )
        .collect()
}

/// Workspace package ids `root_name` reaches through normal and build deps. Fails
/// closed: an absent root or resolve node would shrink the builder paths to nothing.
fn workspace_closure(
    meta: &Value,
    members: &BTreeSet<String>,
    root_name: &str,
) -> Result<BTreeSet<String>, String> {
    let root = meta["packages"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|p| p["name"] == root_name && members.contains(p["id"].as_str().unwrap_or("")))
        .and_then(|p| p["id"].as_str())
        .map(str::to_owned)
        .ok_or_else(|| format!("{root_name} is not a workspace member"))?;
    let nodes: BTreeMap<&str, &Value> = meta["resolve"]["nodes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|n| Some((n["id"].as_str()?, n)))
        .collect();
    let mut seen = BTreeSet::new();
    let mut todo = vec![root];
    while let Some(id) = todo.pop() {
        if !seen.insert(id.clone()) {
            continue;
        }
        let node = nodes
            .get(id.as_str())
            .ok_or_else(|| format!("cargo metadata has no resolve node for {id}"))?;
        for dep in node["deps"].as_array().into_iter().flatten() {
            let pkg = dep["pkg"].as_str().unwrap_or("");
            let not_dev_only = dep["dep_kinds"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|k| k["kind"] != "dev");
            if members.contains(pkg) && not_dev_only {
                todo.push(pkg.to_owned());
            }
        }
    }
    Ok(seen)
}

fn run(source: &Source) -> Result<u8, String> {
    // Resolved before the directory change below.
    let source = match source {
        Source::Evidence(dir) => Source::Evidence(resolve(dir)),
        Source::Previous { tag, db } => Source::Previous {
            tag: tag.clone(),
            db: resolve(db),
        },
    };
    let repo = PathBuf::from(output("git", &["rev-parse", "--show-toplevel"])?.trim());
    // Every pathspec below is repository-relative.
    std::env::set_current_dir(&repo).map_err(|e| format!("{}: {e}", repo.display()))?;
    if !output("git", &["status", "--porcelain"])?.is_empty() {
        eprintln!("refused: the release checkout is dirty");
        return Ok(EXIT_REFUSED);
    }
    let release = output("git", &["rev-parse", "HEAD"])?.trim().to_owned();
    let records = match &source {
        Source::Evidence(evidence) => check_records(evidence, &repo)
            .map(|(built, sha)| (built, Some(sha), evidence.display().to_string())),
        Source::Previous { tag, db } => {
            check_previous(tag, db, &repo).map(|built| (built, None, tag.clone()))
        }
    };
    let (built, base_sha, label) = match records {
        Ok(records) => records,
        Err(Refused(message)) => {
            eprintln!("refused: {message}; rebuild the base");
            return Ok(EXIT_REFUSED);
        }
    };

    let paths = PathSets::read(&repo)?;
    println!("built   {built} ({label})");
    println!("release {release}");
    println!("builder closure: {}", paths.builder_dirs.join(" "));
    let base = changed(&built, &release, &paths)?;
    if !base.is_empty() {
        println!(
            "base: rebuild (builder input changed):\n  {}",
            base.join("\n  ")
        );
        return Ok(EXIT_REBUILD);
    }
    let Source::Evidence(evidence) = &source else {
        println!("base: carry (reg-build restamp the previous release's catalog)");
        println!("always: 8b, 8c, 8d and 8e on the carried catalog");
        return Ok(0);
    };
    let passed = passed_steps(evidence, base_sha.as_deref().unwrap_or_default());
    println!("base: reuse");
    for step in ["8b", "8c"] {
        if passed.contains(step) {
            println!("{step}: carries over");
        } else {
            println!("{step}: run it (not passed in the evidence)");
        }
    }
    println!("always: 8d and the 8e base_sha check at the release commit");
    Ok(0)
}

/// The pathspecs each verdict diffs, from `cargo metadata` at the release commit.
struct PathSets {
    /// The builder closure's crate directories, for the report.
    builder_dirs: Vec<String>,
    /// What the base build reads.
    builder: Vec<String>,
    /// The members outside the closure: their package names and manifests, whose own
    /// versions the builder does not read.
    reader_names: BTreeSet<String>,
    reader_manifests: Vec<String>,
}

impl PathSets {
    fn read(repo: &Path) -> Result<Self, String> {
        let meta: Value = serde_json::from_str(&output(
            "cargo",
            &["metadata", "--format-version", "1", "--locked"],
        )?)
        .map_err(|e| format!("cargo metadata: {e}"))?;
        let members: BTreeSet<String> = meta["workspace_members"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|m| m.as_str().map(str::to_owned))
            .collect();
        let mut dirs = BTreeMap::new();
        let mut names = BTreeMap::new();
        for p in meta["packages"].as_array().into_iter().flatten() {
            let Some(id) = p["id"].as_str().filter(|id| members.contains(*id)) else {
                continue;
            };
            let manifest = Path::new(p["manifest_path"].as_str().unwrap_or(""));
            let dir = manifest
                .parent()
                .and_then(|d| d.strip_prefix(repo).ok())
                .ok_or_else(|| format!("{} is outside {}", manifest.display(), repo.display()))?;
            dirs.insert(id.to_owned(), dir.display().to_string());
            names.insert(id.to_owned(), p["name"].as_str().unwrap_or("").to_owned());
        }
        let builder = workspace_closure(&meta, &members, "reg-build")?;
        let sorted = |ids: Vec<&String>, suffix: &str| {
            let mut v: Vec<String> = ids
                .iter()
                .map(|i| format!("{}{suffix}", dirs[*i]))
                .collect();
            v.sort();
            v
        };
        let reader: Vec<&String> = members.difference(&builder).collect();
        let reader_names = reader.iter().map(|id| names[*id].clone()).collect();
        let builder_dirs = sorted(builder.iter().collect(), "");
        // `--workspace` builds unify features across every member, so any member's
        // manifest can change what the builder links (e.g. a reader crate enabling a
        // feature of a shared dependency) without touching Cargo.lock.
        let reader_manifests = sorted(reader, "/Cargo.toml");
        Ok(Self {
            builder: [
                builder_dirs.clone(),
                reader_manifests.clone(),
                ALWAYS_BUILDER.map(str::to_owned).to_vec(),
            ]
            .concat(),
            builder_dirs,
            reader_names,
            reader_manifests,
        })
    }
}
