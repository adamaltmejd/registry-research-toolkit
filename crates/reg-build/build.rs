//! The holdings compiler's identity, `REG_BUILD_COMPILER_DIGEST` (holdings meta
//! `compiler_digest`): a SHA-256 over what `reg-build` is compiled from. That is
//! `reg-build`'s dependency closure in `Cargo.lock` (every kind and platform, a superset
//! of what links): each workspace crate in it by its manifest, its build script if any,
//! and the sorted `.rs` and `.sql` files under its `src/`; each other package by its
//! lockfile entry; plus this script, `lock_closure.rs`, the root manifest (profiles,
//! lints), `.cargo/config.toml` and the toolchain pin. Other files under `src/` (editor
//! swap files, `.DS_Store`) do not count; an `include_str!`/`include_bytes!` of anything
//! but a hashed source fails the build until it is listed in `EXTRA`. `reg-meta`, whose
//! version a release stamps into `Cargo.lock`, is not in the closure, so the same sources
//! at two release versions give one digest, and any change to a file the builder
//! compiles gives another. A steward may reuse its holdings only while this digest and
//! the base catalog's content are unchanged (`reg-build holdings --rebase`).

#[path = "lock_closure.rs"]
mod lock_closure;

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::fs;
use std::path::{Component, Path, PathBuf};

use sha2::{Digest, Sha256};

/// Repository-relative files the closure compiles in other than its `.rs` and `.sql`
/// sources (`include_str!`/`include_bytes!` targets of another kind).
const EXTRA: [&str; 0] = [];

fn main() {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let root = normalize(&manifest_dir.join("../.."));
    let lock_path = root.join("Cargo.lock");
    let lock: toml::Table = read(&lock_path).parse().expect("Cargo.lock parses");
    let packages = lock["package"].as_array().expect("Cargo.lock has packages");
    let closure = lock_closure::lock_closure(packages, &["reg-build"]).expect("Cargo.lock closure");

    let mut hasher = Sha256::new();
    let mut add = |label: &str, bytes: &[u8]| {
        hasher.update(format!("{label}\n{}\n", bytes.len()));
        hasher.update(bytes);
    };
    let fixed = [
        "crates/reg-build/build.rs",
        "crates/reg-build/lock_closure.rs",
        "Cargo.toml",
        ".cargo/config.toml",
        "rust-toolchain.toml",
    ];
    for path in fixed.iter().chain(EXTRA.iter()) {
        let file = root.join(path);
        watch(&file);
        add(path, &bytes(&file));
    }
    watch(&lock_path);
    let mut sources = BTreeSet::new();
    for i in closure {
        let package = packages[i].as_table().unwrap();
        let name = package["name"].as_str().unwrap();
        if package.contains_key("source") {
            add(&format!("lock {name}"), package.to_string().as_bytes());
            continue;
        }
        let dir = root.join("crates").join(name);
        // The whole crate, which also catches a new source or build script. A watched
        // path that does not exist (most crates' `build.rs`) is stale on every run.
        watch(&dir);
        for extra in ["Cargo.toml", "build.rs"] {
            let file = dir.join(extra);
            if extra == "Cargo.toml" || file.exists() {
                add(&format!("crates/{name}/{extra}"), &bytes(&file));
            }
        }
        let src = dir.join("src");
        let mut files = Vec::new();
        walk(&src, &mut files);
        files.retain(|f| matches!(f.extension().and_then(|e| e.to_str()), Some("rs" | "sql")));
        files.sort();
        for file in files {
            add(&label(&root, &file), &bytes(&file));
            sources.insert(file);
        }
    }
    for file in sources
        .iter()
        .filter(|f| f.extension().is_some_and(|e| e == "rs"))
    {
        for target in includes(&read(file)) {
            let path = normalize(&file.parent().unwrap().join(&target));
            let listed = EXTRA.iter().any(|e| root.join(e) == path);
            assert!(
                sources.contains(&path) || listed,
                "{} includes {target}: hash it by adding it to EXTRA in crates/reg-build/build.rs",
                label(&root, file)
            );
        }
    }
    let digest = hasher.finalize().iter().fold(String::new(), |mut hex, b| {
        let _ = write!(hex, "{b:02x}");
        hex
    });
    println!("cargo:rustc-env=REG_BUILD_COMPILER_DIGEST={digest}");
}

/// The string literals of the file's `include_str!(…)` and `include_bytes!(…)` calls; a
/// call without a literal path panics.
fn includes(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    for mac in ["include_str!(", "include_bytes!("] {
        for (at, _) in text.match_indices(mac) {
            let rest = text[at + mac.len()..].trim_start();
            let path = rest
                .strip_prefix('"')
                .and_then(|r| r.split_once('"'))
                .map(|(p, _)| p.to_owned());
            out.push(path.unwrap_or_else(|| panic!("{mac}…) without a literal path")));
        }
    }
    out
}

fn label(root: &Path, file: &Path) -> String {
    file.strip_prefix(root)
        .unwrap()
        .to_string_lossy()
        .into_owned()
}

/// `..` and `.` removed lexically, so labels and include targets compare as paths.
fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for part in path.components() {
        match part {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other),
        }
    }
    out
}

fn read(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn bytes(path: &Path) -> Vec<u8> {
    fs::read(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn watch(path: &Path) {
    println!("cargo:rerun-if-changed={}", path.display());
}

fn walk(dir: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display())) {
        let path = entry.unwrap().path();
        if path.is_dir() {
            walk(&path, files);
        } else {
            files.push(path);
        }
    }
}
