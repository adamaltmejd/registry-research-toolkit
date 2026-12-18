//! `cargo xtask release-base-reuse`: may release 8a carry an earlier catalog forward
//! instead of building it?
//!
//! ```text
//! cargo xtask release-base-reuse --previous <vX.Y.Z> <its reg_meta.db>
//! cargo xtask release-base-reuse --candidate <commit> <its reg_meta.db>
//! cargo xtask release-base-reuse --since <commit>
//! ```
//!
//! Run from the release checkout (clean, at the release commit). The catalog is a
//! deterministic function of the `reg-build` binary, the curation tree (including the
//! inputs pin, `curation/inputs.toml`), the toolchain and the build flags, so a carry is
//! safe exactly when all of those are unchanged between the commit that built the
//! earlier catalog and the release commit (maintainer decision 2026-12-15). The carry
//! writes the bytes a fresh build at this release's version would (`reg-build
//! restamp`); a carried catalog is itself those bytes, so the earlier commit stands for
//! whichever commit built it.
//!
//! The earlier catalog is either the previous release's (`--previous`, its tag) or a
//! catalog candidate (`--candidate`, the main commit `candidate.yml` built it at, with
//! that commit's `reg-meta` version, `0.0.0-dev` on a versionless main; crates/DESIGN.md,
//! "Catalog candidates"). `--since` reads no catalog: it answers whether the builder's
//! inputs changed since a commit, which is how `candidate.yml` decides whether a main
//! push needs a new candidate.
//!
//! What the diff covers:
//!
//! - Builder closure: the workspace crates `reg-build` depends on (normal and build
//!   dependencies, not dev), read from `cargo metadata` at the release commit, so a new
//!   crate joins without editing this file. A new dependency edge changes a closure
//!   crate's `Cargo.toml`, which the diff sees. Every other member's `Cargo.toml` too:
//!   cargo unifies features across the packages of one build (8a builds `reg-build`
//!   with `xtask`), so another member's manifest can change what the builder links.
//!   Plus `curation/`, the root `Cargo.toml` and `Cargo.lock`, `.cargo/`, any
//!   `rust-toolchain*` and `scripts/release-build.sh` (step 8a's flags).
//! - `Cargo.lock` counts only in the packages 8a's cargo invocation builds
//!   (`BUILT_TOGETHER`) and everything they reach in the lockfile's own dependency
//!   graph (every kind and platform, so a superset of what links): a dependency bump of
//!   the server, the runner or the SPA's wasm crate does not change the builder. A
//!   non-closure member's `Cargo.toml` whose only change is its own `package.version`
//!   (such as `reg-meta`'s move to `0.0.0-dev`) is not a change either. A file that does
//!   not parse is.
//!
//! The earlier catalog must record its commit's version as `meta.catalog_version` (the
//! tag's for `--previous`, the commit's `reg-meta` manifest's for `--candidate`), and
//! meet `reg-build restamp`'s preconditions: this toolkit's catalog schema version
//! (`user_version` and `meta.schema_version`), its SQLite and its `reg-build` version.
//! Its toolchain is the pinned `rust-toolchain.toml` the diff covers. Every check runs
//! again on the carried catalog (8b-8e).
//!
//! A missing or inconsistent record fails closed. Exit 0: carry the catalog (`--since`:
//! the builder's inputs are unchanged). Exit 1: build it (changed). Exit 2: the records
//! do not support a carry, or the arguments are wrong; build it.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::Value;

const EXIT_REBUILD: u8 = 1;
const EXIT_REFUSED: u8 = 2;

const USAGE: &str = "usage: cargo xtask release-base-reuse --previous <vX.Y.Z> <its reg_meta.db>
       cargo xtask release-base-reuse --candidate <commit> <its reg_meta.db>
       cargo xtask release-base-reuse --since <commit>";

const ALWAYS_BUILDER: [&str; 6] = [
    "curation",
    "Cargo.toml",
    "Cargo.lock",
    ".cargo",
    ":(glob)rust-toolchain*",
    "scripts/release-build.sh",
];

/// The packages of 8a's one cargo invocation (`scripts/release-build.sh`), whose
/// features cargo unifies with the builder's.
const BUILT_TOGETHER: [&str; 2] = ["reg-build", "xtask"];

/// The manifest whose version a commit's catalog records: `reg-meta`'s.
const VERSION_MANIFEST: &str = "crates/reg-meta/Cargo.toml";

/// The earlier catalog's commit, named by the arguments.
enum Base {
    Previous { tag: String, db: PathBuf },
    Candidate { commit: String, db: PathBuf },
    Since { commit: String },
}

#[must_use]
pub fn main(args: &[String]) -> u8 {
    let base = match args {
        [flag, tag, db] if flag == "--previous" => Base::Previous {
            tag: tag.clone(),
            db: resolve(Path::new(db)),
        },
        [flag, commit, db] if flag == "--candidate" => Base::Candidate {
            commit: commit.clone(),
            db: resolve(Path::new(db)),
        },
        [flag, commit] if flag == "--since" => Base::Since {
            commit: commit.clone(),
        },
        _ => {
            eprintln!("{USAGE}");
            return EXIT_REFUSED;
        }
    };
    match run(&base) {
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

/// The builder paths that differ between `built` and `release`, less the files whose
/// change cannot reach the builder.
fn changed(built: &str, release: &str, paths: &PathSets) -> Result<Vec<String>, String> {
    let mut args = vec!["diff", "--name-only", built, release, "--"];
    args.extend(paths.builder.iter().map(String::as_str));
    Ok(output("git", &args)?
        .split_whitespace()
        .filter(|path| !outside_builder(built, release, path, paths))
        .map(str::to_owned)
        .collect())
}

/// `path` differs between the two commits only outside what the builder links: in
/// `Cargo.lock`, outside the lockfile closure of `BUILT_TOGETHER`; in a non-closure
/// member's `Cargo.toml`, in `package.version`. False for any other file, or one that
/// is missing or does not parse on either side.
fn outside_builder(built: &str, release: &str, path: &str, paths: &PathSets) -> bool {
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
            let closure = lock_closure(table.get("package")?.as_array()?)?;
            table.insert("package".to_owned(), toml::Value::Array(closure));
        }
        Some(table)
    };
    matches!((read(built), read(release)), (Some(a), Some(b)) if a == b)
}

/// The lockfile entries `BUILT_TOGETHER` reach through the lockfile's dependency lists,
/// in lockfile order. A dependency is `name`, `name version` or `name version (source)`;
/// every entry that matches the given parts counts. None when an entry or a root is
/// missing or malformed.
fn lock_closure(packages: &[toml::Value]) -> Option<Vec<toml::Value>> {
    fn field<'a>(entry: &'a toml::Table, key: &str) -> Option<&'a str> {
        entry.get(key).and_then(toml::Value::as_str)
    }
    let entries: Vec<&toml::Table> = packages
        .iter()
        .map(toml::Value::as_table)
        .collect::<Option<_>>()?;
    let mut seen = BTreeSet::new();
    let mut todo: Vec<String> = BUILT_TOGETHER.map(str::to_owned).to_vec();
    while let Some(dep) = todo.pop() {
        let mut parts = dep.split_whitespace();
        let name = parts.next()?;
        let version = parts.next();
        let source = parts
            .next()
            .map(|s| s.trim_start_matches('(').trim_end_matches(')'));
        let matches: Vec<usize> = (0..entries.len())
            .filter(|&i| {
                field(entries[i], "name") == Some(name)
                    && version.is_none_or(|v| field(entries[i], "version") == Some(v))
                    && source.is_none_or(|s| field(entries[i], "source") == Some(s))
            })
            .collect();
        if matches.is_empty() {
            return None;
        }
        for i in matches {
            if seen.insert(i) {
                for d in entries[i]
                    .get("dependencies")
                    .and_then(toml::Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    todo.push(d.as_str()?.to_owned());
                }
            }
        }
    }
    Some(seen.into_iter().map(|i| packages[i].clone()).collect())
}

/// The earlier catalog's commit, once its catalog supports carrying it forward.
fn check_base(base: &Base, repo: &Path) -> Result<String, Refused> {
    let (rev, db) = match base {
        Base::Previous { tag, db } => (tag, Some(db)),
        Base::Candidate { commit, db } => (commit, Some(db)),
        Base::Since { commit } => (commit, None),
    };
    let commit = output(
        "git",
        &["rev-parse", "--verify", &format!("{rev}^{{commit}}")],
    )
    .map_err(|_| refused(format!("{rev} is not in this clone: git fetch it")))?
    .trim()
    .to_owned();
    let Some(db) = db else {
        return Ok(commit);
    };
    let version = match base {
        Base::Previous { tag, .. } => tag
            .strip_prefix('v')
            .ok_or_else(|| refused(format!("{tag} is not a vX.Y.Z tag")))?
            .to_owned(),
        _ => output("git", &["show", &format!("{commit}:{VERSION_MANIFEST}")])
            .ok()
            .and_then(|text| text.parse::<toml::Table>().ok())
            .and_then(|t| {
                t.get("package")?
                    .get("version")?
                    .as_str()
                    .map(str::to_owned)
            })
            .ok_or_else(|| {
                refused(format!(
                    "{VERSION_MANIFEST} at {commit} has no package.version"
                ))
            })?,
    };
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
        ("catalog_version", version),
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

fn run(base: &Base) -> Result<u8, String> {
    let repo = PathBuf::from(output("git", &["rev-parse", "--show-toplevel"])?.trim());
    // Every pathspec below is repository-relative.
    std::env::set_current_dir(&repo).map_err(|e| format!("{}: {e}", repo.display()))?;
    if !output("git", &["status", "--porcelain"])?.is_empty() {
        eprintln!("refused: the release checkout is dirty");
        return Ok(EXIT_REFUSED);
    }
    let release = output("git", &["rev-parse", "HEAD"])?.trim().to_owned();
    let built = match check_base(base, &repo) {
        Ok(built) => built,
        Err(Refused(message)) => {
            eprintln!("refused: {message}; rebuild the base");
            return Ok(EXIT_REFUSED);
        }
    };

    let paths = PathSets::read(&repo)?;
    let (label, carry) = match base {
        Base::Previous { tag, .. } => (tag.as_str(), "the previous release's catalog"),
        Base::Candidate { .. } => ("candidate", "the candidate's catalog"),
        Base::Since { .. } => ("since", ""),
    };
    println!("built   {built} ({label})");
    println!("release {release}");
    println!("builder closure: {}", paths.builder_dirs.join(" "));
    let base_changed = changed(&built, &release, &paths)?;
    if !base_changed.is_empty() {
        println!(
            "base: rebuild (builder input changed):\n  {}",
            base_changed.join("\n  ")
        );
        return Ok(EXIT_REBUILD);
    }
    if carry.is_empty() {
        println!("base: unchanged (no builder input changed)");
    } else {
        println!("base: carry (reg-build restamp {carry})");
        println!("always: 8b, 8c, 8d and 8e on the carried catalog");
    }
    Ok(0)
}

/// The pathspecs each verdict diffs, from `cargo metadata` at the release commit.
struct PathSets {
    /// The builder closure's crate directories, for the report.
    builder_dirs: Vec<String>,
    /// What the base build reads.
    builder: Vec<String>,
    /// The manifests of the members outside the closure, whose own versions the
    /// builder does not read.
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
        let builder_dirs = sorted(builder.iter().collect(), "");
        // Cargo unifies features across the packages of one build, so a member's
        // manifest can change what the builder links (e.g. a reader crate enabling a
        // feature of a shared dependency) without touching Cargo.lock.
        let reader_manifests = sorted(members.difference(&builder).collect(), "/Cargo.toml");
        Ok(Self {
            builder: [
                builder_dirs.clone(),
                reader_manifests.clone(),
                ALWAYS_BUILDER.map(str::to_owned).to_vec(),
            ]
            .concat(),
            builder_dirs,
            reader_manifests,
        })
    }
}
