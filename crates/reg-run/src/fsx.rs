//! File leaves the runner's state and snapshots share.

use std::fs;
use std::io;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;

/// Writes `bytes` to a temporary file beside `path`, then renames it over `path`:
/// a reader sees the old file or the new one, never a part.
///
/// # Errors
/// When the file cannot be written or renamed.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::other("a file path"))?;
    let mut tmp_name = std::ffi::OsString::from(".");
    tmp_name.push(name);
    tmp_name.push(".tmp");
    let tmp = path.with_file_name(tmp_name);
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, path)
}

/// Every file and folder under `path` (and `path`) without write bits; links are
/// left as they are.
///
/// # Errors
/// When a mode cannot be read or set.
pub fn read_only(path: &Path) -> io::Result<()> {
    let meta = fs::symlink_metadata(path)?;
    if meta.is_dir() {
        for entry in fs::read_dir(path)? {
            read_only(&entry?.path())?;
        }
    } else if meta.is_symlink() {
        return Ok(());
    }
    let mode = meta.permissions().mode() & !0o222;
    fs::set_permissions(path, fs::Permissions::from_mode(mode))
}

/// Removes `path`, a file or a folder made read-only by [`read_only`]: its
/// folders get their owner's bits back first. A missing path is no error.
///
/// # Errors
/// When something under `path` cannot be removed.
pub fn remove(path: &Path) -> io::Result<()> {
    fn writable(path: &Path) -> io::Result<()> {
        let meta = fs::symlink_metadata(path)?;
        if meta.is_dir() {
            let mode = meta.permissions().mode() | 0o700;
            fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
            for entry in fs::read_dir(path)? {
                writable(&entry?.path())?;
            }
        }
        Ok(())
    }
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
        Ok(meta) if meta.is_dir() => {
            writable(path)?;
            fs::remove_dir_all(path)
        }
        Ok(_) => fs::remove_file(path),
    }
}

/// `path` as UTF-8, which every path the runner hands a step must be.
///
/// # Errors
/// When it is not.
pub fn utf8(path: &Path) -> io::Result<String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| io::Error::other(format!("not UTF-8: {}", path.display())))
}

/// `text` with every byte but `[A-Za-z0-9._-]` spelled `%XX`: one path segment
/// (a branch's cache folder) or one URL query value.
#[must_use]
pub fn percent_encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for b in text.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-') {
            out.push(char::from(b));
        } else {
            let _ = std::fmt::Write::write_fmt(&mut out, format_args!("%{b:02X}"));
        }
    }
    out
}

/// Puts the built library at the project's own library path `at` (relative,
/// validated as plain names) in the snapshot `source`, as a symlink to `built`, so
/// the project's activation (rv's `.Rprofile`) finds it. Whatever the snapshot has
/// there goes first. A symlink on the way (a committed `rv -> /elsewhere`), or at
/// `at` itself, is refused before anything changes: the removal and the folders
/// made must stay inside the snapshot. The link is left as it is by [`read_only`]
/// and [`remove`], so `built` is never touched through it.
///
/// # Errors
/// When the path holds a symlink, cannot be cleared, or the link cannot be made.
pub fn place_library(source: &Path, at: &str, built: &Path) -> io::Result<()> {
    if symlink_on_path(source, at)? {
        return Err(io::Error::other(format!(
            "the library path {at} passes through a symlink in the snapshot"
        )));
    }
    let link = source.join(at);
    remove(&link)?;
    if let Some(parent) = link.parent() {
        fs::create_dir_all(parent)?;
    }
    std::os::unix::fs::symlink(built, link)
}

/// Whether any of `rel`'s prefixes under `root` (`rv`, then `rv/library`) is a
/// symlink. A missing prefix ends the walk: nothing below it exists.
///
/// # Errors
/// When a prefix's metadata cannot be read.
pub fn symlink_on_path(root: &Path, rel: &str) -> io::Result<bool> {
    let mut path = root.to_owned();
    for part in Path::new(rel).components() {
        path.push(part);
        match fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_symlink() => return Ok(true),
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e),
        }
    }
    Ok(false)
}
