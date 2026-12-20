//! File leaves the runner's state and snapshots share.

use std::fs;
use std::io::{self, Write as _};
use std::os::unix::fs::{
    DirBuilderExt as _, FileTypeExt as _, OpenOptionsExt as _, PermissionsExt as _,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Writes `bytes` to a temporary file beside `path` and renames it over `path`:
/// a reader sees the old file or the new one, never a part, and once this returns
/// the new one is on disk (the file and the folder's entry are flushed), so a power
/// loss cannot take it back.
///
/// # Errors
/// When the file cannot be written, flushed or renamed.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    renamed(path, bytes, 0o666)?;
    sync_dir(parent(path));
    Ok(())
}

/// [`write_atomic`] for a file only its owner reads: made 0600.
///
/// # Errors
/// When the file cannot be written, flushed or renamed.
pub fn write_atomic_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    renamed(path, bytes, 0o600)?;
    sync_dir(parent(path));
    Ok(())
}

/// Whether `path` is a folder (not a link to one) of this account that no other
/// account can enter.
///
/// # Errors
/// When its metadata cannot be read.
pub fn private_dir(path: &Path) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt as _;
    let meta = fs::symlink_metadata(path)?;
    let shared = meta.mode() & 0o077 != 0;
    Ok(meta.is_dir() && meta.uid() == nix::unistd::geteuid().as_raw() && !shared)
}

/// [`write_atomic`] for a laptop command: the file made 0600, and a folder that
/// cannot be flushed an error to report, not [`fatal`], since the command must stop
/// what it started.
///
/// # Errors
/// When the file cannot be written, flushed or renamed.
pub fn write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    renamed(path, bytes, 0o600)?;
    fs::File::open(parent(path)).and_then(|f| f.sync_all())
}

fn renamed(path: &Path, bytes: &[u8], mode: u32) -> io::Result<()> {
    let tmp = staged(path, bytes, mode)?;
    fs::rename(&tmp, path).inspect_err(|_| {
        let _ = fs::remove_file(&tmp);
    })
}

/// [`write_atomic`] for a file that must not be replaced: made with `mode`, and
/// an `AlreadyExists` error when `path` is there.
///
/// # Errors
/// When `path` exists, or the file cannot be written or flushed.
pub fn write_new(path: &Path, bytes: &[u8], mode: u32) -> io::Result<()> {
    linked(path, bytes, mode)?;
    sync_dir(parent(path));
    Ok(())
}

/// [`write_new`] for a laptop command: a folder that cannot be flushed an error to
/// report, not [`fatal`].
///
/// # Errors
/// When `path` exists, or the file cannot be written or flushed.
pub fn write_new_laptop(path: &Path, bytes: &[u8], mode: u32) -> io::Result<()> {
    linked(path, bytes, mode)?;
    fs::File::open(parent(path)).and_then(|f| f.sync_all())
}

fn linked(path: &Path, bytes: &[u8], mode: u32) -> io::Result<()> {
    let tmp = staged(path, bytes, mode)?;
    // A link, unlike a rename, never replaces what is at `path`.
    let linked = fs::hard_link(&tmp, path);
    let _ = fs::remove_file(&tmp);
    linked
}

/// `bytes` in a new, flushed temporary file beside `path`, made with `mode`, under
/// a name no other writer uses (this process's id and a count); a file or link a
/// crash left at that name is removed, never written through.
fn staged(path: &Path, bytes: &[u8], mode: u32) -> io::Result<PathBuf> {
    static COUNT: AtomicU64 = AtomicU64::new(0);
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::other("a file path"))?;
    let mut tmp_name = std::ffi::OsString::from(".");
    tmp_name.push(name);
    tmp_name.push(format!(
        ".tmp-{}-{}",
        std::process::id(),
        COUNT.fetch_add(1, Ordering::Relaxed)
    ));
    let tmp = path.with_file_name(tmp_name);
    match fs::remove_file(&tmp) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let written = (|| {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode)
            .open(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()
    })();
    if let Err(e) = written {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    Ok(tmp)
}

fn parent(path: &Path) -> &Path {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}

/// Makes the folder `path` and any missing folder on the way to it, with `mode`,
/// each one's entry flushed in its parent, so a file flushed inside cannot lose its
/// path to a power loss.
///
/// # Errors
/// When a folder cannot be made, or something on the way is not a folder.
pub fn make_dirs(path: &Path, mode: u32) -> io::Result<()> {
    match fs::metadata(path) {
        Ok(meta) => return is_dir(path, meta.is_dir()),
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        Err(_) => {}
    }
    let up = parent(path);
    make_dirs(up, mode)?;
    match fs::DirBuilder::new().mode(mode).create(path) {
        Ok(()) => {
            sync_dir(up);
            Ok(())
        }
        // Made meanwhile, or a dangling link.
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            is_dir(path, fs::metadata(path).is_ok_and(|m| m.is_dir()))
        }
        Err(e) => Err(e),
    }
}

fn is_dir(path: &Path, dir: bool) -> io::Result<()> {
    if dir {
        Ok(())
    } else {
        Err(io::Error::other(format!(
            "{} is not a folder",
            path.display()
        )))
    }
}

/// Flushes `path` to disk: a file, or a folder with everything under it (links
/// are left). Not the entry naming `path` in its folder: that is [`sync_dir`] of
/// the folder.
///
/// # Errors
/// When something under `path` cannot be flushed, or is neither a file, a folder
/// nor a link (a FIFO, say, which opening would wait on).
pub fn sync_tree(path: &Path) -> io::Result<()> {
    let kind = fs::symlink_metadata(path)?.file_type();
    if kind.is_symlink() {
        return Ok(());
    }
    if kind.is_dir() {
        for entry in fs::read_dir(path)? {
            sync_tree(&entry?.path())?;
        }
    } else if !kind.is_file() {
        let what = if kind.is_fifo() {
            "a FIFO"
        } else {
            "a special file"
        };
        return Err(io::Error::other(format!("{} is {what}", path.display())));
    }
    fs::File::open(path)?.sync_all()
}

/// Flushes the folder `dir`'s entries (names made, renamed or removed in it). It
/// runs after the change is visible, so a failure is [`fatal`].
pub fn sync_dir(dir: &Path) {
    if let Err(e) = fs::File::open(dir).and_then(|f| f.sync_all()) {
        fatal(&format!("flushing {}", dir.display()), &e);
    }
}

/// The exit status of a process whose state change is visible but may not be on
/// disk ([`fatal`]).
pub const FATAL_EXIT: i32 = 3;

/// Ends the process at once: a change is visible that may not be on disk, so the
/// disk is failing and what the process holds may differ from what a restart
/// reads. Nothing more is saved or answered; a restart reads the state on disk and
/// reattaches the supervisors.
pub fn fatal(what: &str, e: &io::Error) -> ! {
    let _ = writeln!(
        io::stderr().lock(),
        "reg-run: {what}: {e}: stopping; restart once the disk is sound"
    );
    std::process::exit(FATAL_EXIT)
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
/// the project's activation (rv's `.Rprofile`) finds it. The snapshot must hold
/// nothing at `at` and no symlink on the way ([`library_path_free`]), checked before
/// anything changes, so the folders made stay inside the snapshot and nothing the
/// commit holds is replaced. The link is left as it is by [`read_only`] and
/// [`remove`], so `built` is never touched through it.
///
/// # Errors
/// When the path is not free, or the link cannot be made.
pub fn place_library(source: &Path, at: &str, built: &Path) -> io::Result<()> {
    if !library_path_free(source, at)? {
        return Err(library_not_free(at));
    }
    let link = source.join(at);
    if let Some(parent) = link.parent() {
        fs::create_dir_all(parent)?;
    }
    std::os::unix::fs::symlink(built, link)
}

/// Whether the library path `at` is free in a snapshot of a commit: nothing there
/// (a project never commits its library), and no symlink on the way to it (a
/// committed `rv -> /elsewhere`), so a sync or a link made there stays inside
/// `root`.
///
/// # Errors
/// When a prefix's metadata cannot be read.
pub fn library_path_free(root: &Path, at: &str) -> io::Result<bool> {
    if symlink_on_path(root, at)? {
        return Ok(false);
    }
    match fs::symlink_metadata(root.join(at)) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(true),
        Err(e) => Err(e),
        Ok(_) => Ok(false),
    }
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

/// Why the library path `at` is not free ([`library_path_free`]).
#[must_use]
pub fn library_not_free(at: &str) -> io::Error {
    io::Error::other(format!(
        "the commit holds {at}, the library's path, or a symlink on the way to it: a project never commits its library"
    ))
}

/// The last whole lines of `file`, at most `lines` of them and `bytes` bytes of
/// UTF-8 (separators included; invalid bytes count as the replacement character
/// they become). Reads at most `bytes + 1` bytes, wherever the file ends.
///
/// # Errors
/// When the file cannot be read.
pub fn tail(file: &mut fs::File, lines: usize, bytes: u64) -> io::Result<String> {
    use io::{Read as _, Seek as _};
    let len = file.metadata()?.len();
    let start = len.saturating_sub(bytes);
    // One byte more, before the window: whether its first line is whole.
    let from = start.saturating_sub(1);
    file.seek(io::SeekFrom::Start(from))?;
    let mut window = Vec::new();
    file.take(bytes + 1).read_to_end(&mut window)?;
    let whole = if start == 0 {
        &window[..]
    } else {
        match window.iter().position(|&b| b == b'\n') {
            Some(i) => &window[i + 1..],
            None => &[],
        }
    };
    let text = String::from_utf8_lossy(whole);
    let mut kept: Vec<&str> = Vec::new();
    let mut size = 0;
    for line in text.lines().rev().take(lines) {
        let more = line.len() + usize::from(!kept.is_empty());
        if size + more > usize::try_from(bytes).unwrap_or(usize::MAX) {
            break;
        }
        size += more;
        kept.push(line);
    }
    kept.reverse();
    Ok(kept.join("\n"))
}

/// A new, empty file at `path`, open to read and write, never whatever file was
/// there (a symlink elsewhere, say): that is unlinked first. A directory there is
/// an error, never removed.
///
/// # Errors
/// When the old entry cannot be unlinked or the file created.
pub fn create_fresh(path: &Path) -> io::Result<fs::File> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)
}

/// A new folder of the system's temporary folder, made by this call: a name already
/// taken is an error, never a folder of another's to use or remove.
///
/// # Errors
/// When it cannot be made.
pub fn scratch_dir(prefix: &str) -> io::Result<PathBuf> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos());
    let dir = std::env::temp_dir().join(format!("{prefix}-{}-{nanos}", std::process::id()));
    fs::create_dir(&dir)?;
    Ok(dir)
}

/// `bytes` random bytes from the system's source, as lowercase hex.
///
/// # Errors
/// When the source cannot be read.
pub fn random_hex(bytes: usize) -> io::Result<String> {
    let mut buf = vec![0u8; bytes];
    io::Read::read_exact(&mut fs::File::open("/dev/urandom")?, &mut buf)?;
    Ok(reg_core::hex(&buf))
}
