//! The holdings compiler's identity, `REG_BUILD_COMPILER_DIGEST` (holdings meta
//! `compiler_digest`): a SHA-256 over everything `reg-build` is compiled from. That is
//! `reg-build`'s dependency closure in `Cargo.lock` (every kind and platform, a superset
//! of what links): each workspace crate in it by its manifest and every file under its
//! `src/`, each other package by its lockfile entry; plus this script, the root
//! manifest (profiles, lints), `.cargo/config.toml` and the toolchain pin. `reg-meta`,
//! whose version a release stamps into `Cargo.lock`, is not in the closure, so the same
//! sources at two release versions give one digest, and any change to a file the builder
//! compiles gives another. A steward may reuse its holdings only while this digest and the
//! base catalog's generation are unchanged (`reg-build holdings --compare`).

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

fn main() {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let root = manifest_dir.join("../..");
    let lock_path = root.join("Cargo.lock");
    let lock: toml::Table = read(&lock_path).parse().expect("Cargo.lock parses");
    let packages: Vec<&toml::Table> = lock["package"]
        .as_array()
        .expect("Cargo.lock has packages")
        .iter()
        .map(|p| p.as_table().expect("a lockfile package is a table"))
        .collect();

    let mut hasher = Sha256::new();
    let mut add = |label: &str, bytes: &[u8]| {
        hasher.update(format!("{label}\n{}\n", bytes.len()));
        hasher.update(bytes);
    };
    for path in [
        "crates/reg-build/build.rs",
        "Cargo.toml",
        ".cargo/config.toml",
        "rust-toolchain.toml",
    ] {
        let file = root.join(path);
        watch(&file);
        add(path, read(&file).as_bytes());
    }
    watch(&lock_path);
    for i in closure(&packages, "reg-build") {
        let package = packages[i];
        let name = field(package, "name");
        if package.contains_key("source") {
            add(&format!("lock {name}"), package.to_string().as_bytes());
            continue;
        }
        let dir = root.join("crates").join(name);
        let manifest = dir.join("Cargo.toml");
        watch(&manifest);
        add(
            &format!("crates/{name}/Cargo.toml"),
            read(&manifest).as_bytes(),
        );
        let src = dir.join("src");
        watch(&src);
        let mut files = Vec::new();
        walk(&src, &mut files);
        files.sort();
        for file in files {
            let label = file
                .strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .into_owned();
            add(&label, &fs::read(&file).unwrap());
        }
    }
    let digest = hasher.finalize().iter().fold(String::new(), |mut hex, b| {
        let _ = write!(hex, "{b:02x}");
        hex
    });
    println!("cargo:rustc-env=REG_BUILD_COMPILER_DIGEST={digest}");
}

fn read(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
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

fn field<'a>(package: &'a toml::Table, key: &str) -> &'a str {
    package.get(key).and_then(toml::Value::as_str).unwrap_or("")
}

/// The lockfile entries `root` reaches through the dependency lists, in lockfile order.
/// A dependency is `name`, `name version` or `name version (source)`.
fn closure(packages: &[&toml::Table], root: &str) -> BTreeSet<usize> {
    let mut seen = BTreeSet::new();
    let mut todo = vec![root.to_owned()];
    while let Some(dep) = todo.pop() {
        let mut parts = dep.split_whitespace();
        let name = parts.next().unwrap();
        let version = parts.next();
        let source = parts
            .next()
            .map(|s| s.trim_start_matches('(').trim_end_matches(')'));
        let matches: Vec<usize> = (0..packages.len())
            .filter(|&i| {
                field(packages[i], "name") == name
                    && version.is_none_or(|v| field(packages[i], "version") == v)
                    && source.is_none_or(|s| field(packages[i], "source") == s)
            })
            .collect();
        assert!(!matches.is_empty(), "Cargo.lock has no package {dep}");
        for i in matches {
            if seen.insert(i) {
                for d in packages[i]
                    .get("dependencies")
                    .and_then(toml::Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    todo.push(d.as_str().unwrap().to_owned());
                }
            }
        }
    }
    seen
}
