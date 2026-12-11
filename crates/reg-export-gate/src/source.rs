//! The source id in the receipt (`reg_export_gate/DESIGN.md`, "The source id
//! in the receipt"): which code the gate was told of, or found. The runner
//! passes the commit it checked out; on MONA the pinned `run.R` hashes the
//! uploaded code before the pipeline runs (`source_hash`, the R gate's
//! `source_hash()`), so neither value can come from the data.

use std::path::Path;

use serde::Serialize;

/// The code a gate run checked the output of.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    /// A full git commit id: 40 (SHA-1) or 64 (SHA-256) lowercase hex digits.
    Commit(String),
    /// A [`source_hash`]: 64 lowercase hex digits.
    Tree(String),
}

fn lower_hex(s: &str, lengths: &[usize]) -> bool {
    lengths.contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl Source {
    /// Whether the id has its kind's shape; anything else could carry a
    /// value into the receipt (`source_invalid`).
    #[must_use]
    pub fn valid(&self) -> bool {
        match self {
            Source::Commit(id) => lower_hex(id, &[40, 64]),
            Source::Tree(id) => lower_hex(id, &[64]),
        }
    }
}

/// Every regular file under `path` (a file, or a folder walked whole), by its
/// path relative to `root` with `/` separators. A link or any other entry is
/// an error: the hash names exactly the bytes of regular files.
fn walk(root: &Path, rel: &str, out: &mut Vec<(String, Vec<u8>)>) -> std::io::Result<()> {
    let invalid =
        |what: &str| std::io::Error::new(std::io::ErrorKind::InvalidInput, what.to_owned());
    let path = root.join(rel);
    let meta = std::fs::symlink_metadata(&path)?;
    if meta.is_file() {
        out.push((rel.to_owned(), std::fs::read(&path)?));
    } else if meta.is_dir() {
        for entry in std::fs::read_dir(&path)? {
            let name = entry?.file_name();
            let name = name
                .to_str()
                .ok_or_else(|| invalid("a name that is not UTF-8"))?;
            walk(root, &format!("{rel}/{name}"), out)?;
        }
    } else {
        return Err(invalid("not a file or folder"));
    }
    Ok(())
}

/// `bytes` with each CRLF pair read as LF; a lone CR stays.
fn crlf_as_lf(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len());
    for (i, &b) in bytes.iter().enumerate() {
        if !(b == b'\r' && bytes.get(i + 1) == Some(&b'\n')) {
            out.push(b);
        }
    }
    out
}

/// The tree hash of `paths` (files or folders, relative to `root`): the
/// SHA-256 of a manifest with one line `<SHA-256 of the file>  <path>\n` per
/// regular file under them, by its relative path with `/` separators, sorted
/// by path bytes. The same as `sha256sum` lines over those files, sorted and
/// hashed, except that each file is hashed with CRLF read as LF (`run.R`'s
/// rule for its pins), so an upload that rewrites line endings keeps the hash; a
/// lone CR, which R reads as a line break, is hashed as it is. A path is `/`-separated names, none empty, `.` or `..` and none
/// holding `\` or `:`; a link anywhere on it or under it, a file that resolves
/// outside the root, another entry type or a name holding a newline is an
/// error.
///
/// # Errors
///
/// An IO error, or `InvalidInput` for an entry the hash cannot name.
pub fn source_hash(root: &Path, paths: &[&str]) -> std::io::Result<String> {
    let invalid =
        |what: &str| std::io::Error::new(std::io::ErrorKind::InvalidInput, what.to_owned());
    let mut files = Vec::new();
    for rel in paths {
        // One grammar in both gates: `/`-separated names, none empty, `.` or
        // `..`, none holding `\` or `:` (a Windows separator or drive).
        let rel = rel.trim_end_matches('/');
        let names: Vec<&str> = rel.split('/').collect();
        let plain = names
            .iter()
            .all(|n| !n.is_empty() && *n != "." && *n != ".." && !n.contains(['\\', ':']));
        if !plain || Path::new(rel).is_absolute() {
            return Err(invalid("a path outside the root"));
        }
        // No folder on the way is a link: it would hash files outside the root.
        for depth in 1..names.len() {
            if !std::fs::symlink_metadata(root.join(names[..depth].join("/")))?.is_dir() {
                return Err(invalid("a link or a file on the way"));
            }
        }
        walk(root, rel, &mut files)?;
    }
    files.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    files.dedup_by(|a, b| a.0 == b.0);
    // Each file resolves inside the root: a link the checks above cannot see
    // (a Windows junction) would hash bytes from outside the code.
    let base = std::fs::canonicalize(root)?;
    for (rel, _) in &files {
        if !std::fs::canonicalize(root.join(rel))?.starts_with(&base) {
            return Err(invalid("a file outside the root"));
        }
    }
    let mut manifest = String::new();
    for (rel, bytes) in &files {
        if rel.contains('\n') {
            return Err(invalid("a path holding a newline"));
        }
        manifest.push_str(&reg_core::sha256_hex(crlf_as_lf(bytes)));
        manifest.push_str("  ");
        manifest.push_str(rel);
        manifest.push('\n');
    }
    Ok(reg_core::sha256_hex(manifest.as_bytes()))
}
