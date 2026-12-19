//! Versions that name shipped content move with that content, judged against the newest
//! release tag (the previous release), so the release needs no one to judge them.
//!
//! - The export gate: when anything that builds into `reg-export-gate` (the sources of it
//!   and of every workspace crate it depends on, normal or build, and the versions of its
//!   external dependencies in `Cargo.lock`), the stock files it compiles in
//!   (`reg_export_gate/schemas/`) or `reg_export_gate/export_gate.R` differs from the
//!   previous release, the gate crate's version must be above that release's. Its
//!   asset is named by that version, receipts record it and `export` relies on byte
//!   identity per version. When `export_gate.R` changed, its `EXPORT_GATE_VERSION` must
//!   equal the crate's version. Regression caught: a gate change released under the
//!   version an earlier, different gate already shipped as.
//! - The schemas: `crates/reg-build/src/schema.sql` and `reg_core::CATALOG_SCHEMA_VERSION`,
//!   and `crates/reg-build/src/holdings/schema.sql` and `reg_core::HOLDINGS_SCHEMA_VERSION`,
//!   change together, the version upward. Readers admit on exact equality. Regression
//!   caught: a DDL change released under the previous schema version, or a version bump
//!   without one.
//!
//! The previous release is the highest `vX.Y.Z` tag on `origin`, fetched by SHA at depth
//! 1 when absent (CI's checkout is shallow and tagless). Without `origin` the tests skip
//! locally, printing why, and fail in CI.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::OnceLock;

use serde_json::Value;

const GATE: &str = "reg-export-gate";
const GATE_R: &str = "reg_export_gate/export_gate.R";
/// The stock schema and policy, compiled into the gate (`stock`).
const GATE_SCHEMAS: &str = "reg_export_gate/schemas";

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn git(root: &Path, args: &[&str]) -> Output {
    Command::new("git")
        .arg("-C")
        .arg(root)
        .args(args)
        .output()
        .expect("git runs")
}

fn git_stdout(root: &Path, args: &[&str]) -> Option<String> {
    let out = git(root, args);
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

/// `X.Y.Z` as numbers, so versions order by value (0.9.0 < 0.13.0).
fn triple(version: &str) -> Option<(u64, u64, u64)> {
    let parts: Vec<u64> = version
        .split('.')
        .map(str::parse)
        .collect::<Result<_, _>>()
        .ok()?;
    match parts[..] {
        [a, b, c] => Some((a, b, c)),
        _ => None,
    }
}

fn version(text: &str, what: &str) -> (u64, u64, u64) {
    triple(text).unwrap_or_else(|| panic!("{what}: version {text} is not X.Y.Z"))
}

/// The previous release's tag and commit, or why there is none to compare with. Found
/// once per test binary: the tests run in parallel, and two shallow fetches into one
/// `.git` collide on `shallow.lock`.
fn previous_release(root: &Path) -> Result<(String, String), String> {
    static FOUND: OnceLock<Result<(String, String), String>> = OnceLock::new();
    FOUND.get_or_init(|| find_previous_release(root)).clone()
}

fn find_previous_release(root: &Path) -> Result<(String, String), String> {
    let in_ci = std::env::var_os("GITHUB_ACTIONS").is_some();
    let Some(listed) = git_stdout(root, &["ls-remote", "--tags", "origin", "refs/tags/v*"]) else {
        assert!(!in_ci, "cannot list origin's tags");
        return Err("cannot list origin's tags".to_owned());
    };
    // An annotated tag's `^{}` line names its commit; a lightweight tag's own line does.
    let mut tags: BTreeMap<String, String> = BTreeMap::new();
    for line in listed.lines() {
        let Some((sha, name)) = line.split_once('\t') else {
            continue;
        };
        let name = name.trim_start_matches("refs/tags/");
        let (name, peeled) = match name.strip_suffix("^{}") {
            Some(name) => (name, true),
            None => (name, false),
        };
        if peeled || !tags.contains_key(name) {
            tags.insert(name.to_owned(), sha.to_owned());
        }
    }
    let (tag, sha) = tags
        .into_iter()
        .filter_map(|(tag, sha)| Some((triple(tag.strip_prefix('v')?)?, tag, sha)))
        .max()
        .map(|(_, tag, sha)| (tag, sha))
        .expect("origin has no vX.Y.Z tag");
    let commit = format!("{sha}^{{commit}}");
    let present = || git(root, &["cat-file", "-e", &commit]).status.success();
    let fetch = || {
        git(root, &["fetch", "--no-tags", "--depth=1", "origin", &sha])
            .status
            .success()
    };
    assert!(
        present() || (fetch() && present()),
        "cannot fetch {tag} ({sha})"
    );
    let commit = git_stdout(root, &["rev-parse", &commit]).unwrap();
    Ok((tag, commit.trim().to_owned()))
}

/// `path` at `rev`, or the working tree's with `rev` None.
fn read(root: &Path, rev: Option<&str>, path: &str) -> String {
    match rev {
        None => fs::read_to_string(root.join(path)).unwrap_or_else(|e| panic!("{path}: {e}")),
        Some(rev) => git_stdout(root, &["show", &format!("{rev}:{path}")])
            .unwrap_or_else(|| panic!("cannot read {path} at {rev}")),
    }
}

fn changed(root: &Path, base: &str, paths: &[String]) -> Vec<String> {
    let mut args = vec!["diff", "--name-only", base, "--"];
    args.extend(paths.iter().map(String::as_str));
    git_stdout(root, &args)
        .expect("git diff runs")
        .lines()
        .map(str::to_owned)
        .collect()
}

fn crate_version(manifest: &str, what: &str) -> String {
    let table: toml::Table = manifest.parse().unwrap_or_else(|e| panic!("{what}: {e}"));
    table["package"]["version"]
        .as_str()
        .unwrap_or_else(|| panic!("{what}: no package.version"))
        .to_owned()
}

/// `EXPORT_GATE_VERSION <- "X.Y.Z"` in the R gate.
fn r_gate_version(text: &str) -> String {
    text.lines()
        .find_map(|line| line.strip_prefix("EXPORT_GATE_VERSION <- \""))
        .and_then(|rest| rest.strip_suffix('"'))
        .unwrap_or_else(|| panic!("{GATE_R}: no EXPORT_GATE_VERSION line"))
        .to_owned()
}

/// `name` → its (version, source) entries in a `Cargo.lock`.
fn locked(text: &str) -> BTreeMap<String, BTreeSet<(String, String)>> {
    let table: toml::Table = text.parse().expect("Cargo.lock parses");
    let mut out: BTreeMap<String, BTreeSet<(String, String)>> = BTreeMap::new();
    for package in table["package"].as_array().expect("Cargo.lock packages") {
        let field = |key: &str| package.get(key).and_then(|v| v.as_str()).unwrap_or("");
        out.entry(field("name").to_owned())
            .or_default()
            .insert((field("version").to_owned(), field("source").to_owned()));
    }
    out
}

/// The gate's closure at the working tree: its workspace crates' directories and its
/// external packages' names.
fn gate_closure(root: &Path) -> (Vec<String>, BTreeSet<String>) {
    let out = Command::new("cargo")
        .current_dir(root)
        .args(["metadata", "--format-version", "1", "--locked"])
        .output()
        .expect("cargo runs");
    assert!(
        out.status.success(),
        "cargo metadata: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let meta: Value = serde_json::from_slice(&out.stdout).unwrap();
    let members: BTreeSet<&str> = meta["workspace_members"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let packages: BTreeMap<&str, &Value> = meta["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| (p["id"].as_str().unwrap(), p))
        .collect();
    let nodes: BTreeMap<&str, &Value> = meta["resolve"]["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| (n["id"].as_str().unwrap(), n))
        .collect();
    let root_id = *packages
        .keys()
        .find(|id| packages[*id]["name"] == GATE && members.contains(*id))
        .unwrap_or_else(|| panic!("{GATE} is not a workspace member"));
    let mut seen = BTreeSet::new();
    let mut todo = vec![root_id];
    while let Some(id) = todo.pop() {
        if !seen.insert(id) {
            continue;
        }
        let node = nodes
            .get(id)
            .unwrap_or_else(|| panic!("cargo metadata has no resolve node for {id}"));
        for dep in node["deps"].as_array().into_iter().flatten() {
            let not_dev_only = dep["dep_kinds"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|k| k["kind"] != "dev");
            if not_dev_only {
                todo.push(dep["pkg"].as_str().unwrap());
            }
        }
    }
    let root = root.canonicalize().unwrap();
    let mut dirs = Vec::new();
    let mut externals = BTreeSet::new();
    for id in seen {
        let package = packages[id];
        if members.contains(id) {
            let manifest = Path::new(package["manifest_path"].as_str().unwrap());
            let dir = manifest.parent().unwrap().strip_prefix(&root).unwrap();
            dirs.push(dir.display().to_string());
        } else {
            externals.insert(package["name"].as_str().unwrap().to_owned());
        }
    }
    (dirs, externals)
}

#[test]
fn gate_version_moves_with_the_gate() {
    let root = root();
    let (tag, base) = match previous_release(&root) {
        Ok(found) => found,
        Err(reason) => return eprintln!("skipping the gate version check: {reason}"),
    };
    let (dirs, externals) = gate_closure(&root);
    let mut paths = dirs;
    paths.push(GATE_R.to_owned());
    paths.push(GATE_SCHEMAS.to_owned());
    let mut reasons = changed(&root, &base, &paths);
    // simplify: compares every locked version of a name the gate uses, so a second copy
    // of that name moving elsewhere in the workspace also asks for a gate bump; read the
    // base's resolve graph if that happens often.
    let (was, now) = (
        locked(&read(&root, Some(&base), "Cargo.lock")),
        locked(&read(&root, None, "Cargo.lock")),
    );
    for name in &externals {
        if was.get(name) != now.get(name) {
            reasons.push(format!("Cargo.lock: {name}"));
        }
    }
    let manifest = "crates/reg-export-gate/Cargo.toml";
    let current = crate_version(&read(&root, None, manifest), manifest);
    let released = crate_version(&read(&root, Some(&base), manifest), manifest);
    let mut errors = Vec::new();
    if !reasons.is_empty() && version(&current, manifest) <= version(&released, manifest) {
        errors.push(format!(
            "the export gate changed since {tag}, but {manifest} is still {current}: raise \
             its version above {released} (then `cargo update -p {GATE} --offline`). \
             Changed:\n  {}",
            reasons.join("\n  ")
        ));
    }
    if reasons.iter().any(|r| r == GATE_R) {
        let r_version = r_gate_version(&read(&root, None, GATE_R));
        if r_version != current {
            errors.push(format!(
                "{GATE_R} changed since {tag}: set its EXPORT_GATE_VERSION ({r_version}) to \
                 {manifest}'s version {current}"
            ));
        }
    }
    // The R gate's own copy of the stock schema version, for its stale-pin note.
    let stock: serde_json::Value = serde_json::from_str(&read(
        &root,
        None,
        &format!("{GATE_SCHEMAS}/aggregates.schema.json"),
    ))
    .expect("the stock schema parses");
    let declared = format!(
        "STOCK_SCHEMA <- list(name = \"aggregates\", version = {}L)",
        stock["version"]
    );
    if !read(&root, None, GATE_R)
        .lines()
        .any(|l| l.trim() == declared)
    {
        errors.push(format!(
            "{GATE_R}: STOCK_SCHEMA must be `{declared}`, the stock schema's version"
        ));
    }
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}

#[test]
fn schema_versions_move_with_their_ddl() {
    let root = root();
    let (tag, base) = match previous_release(&root) {
        Ok(found) => found,
        Err(reason) => return eprintln!("skipping the schema version check: {reason}"),
    };
    let constants = "crates/reg-core/src/lib.rs";
    let released_constants = read(&root, Some(&base), constants);
    let released = |name: &str| -> u32 {
        let prefix = format!("pub const {name}: u32 = ");
        released_constants
            .lines()
            .find_map(|line| line.strip_prefix(&prefix)?.strip_suffix(';')?.parse().ok())
            .unwrap_or_else(|| panic!("{constants} at {tag}: no {prefix}<n>;"))
    };
    let mut errors = Vec::new();
    for (ddl, name, current) in [
        (
            "crates/reg-build/src/schema.sql",
            "CATALOG_SCHEMA_VERSION",
            reg_core::CATALOG_SCHEMA_VERSION,
        ),
        (
            "crates/reg-build/src/holdings/schema.sql",
            "HOLDINGS_SCHEMA_VERSION",
            reg_core::HOLDINGS_SCHEMA_VERSION,
        ),
    ] {
        let ddl_changed = !changed(&root, &base, &[ddl.to_owned()]).is_empty();
        let was = released(name);
        match (ddl_changed, current.cmp(&was)) {
            (true, std::cmp::Ordering::Greater) | (false, std::cmp::Ordering::Equal) => {}
            (true, _) => errors.push(format!(
                "{ddl} changed since {tag}: raise reg_core::{name} above {was}"
            )),
            (false, _) => errors.push(format!(
                "reg_core::{name} is {current}, {tag} shipped {was}, but {ddl} is unchanged: \
                 a schema version moves only with its DDL"
            )),
        }
    }
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}
