//! The folders runs read and write, as the scheduler compares them (DESIGN.md,
//! "Scheduler"), and the server's checks of the config's folders that need the
//! filesystem ("Output folders"). The config's own paths must be plain: no link in
//! any part ([`plain_on_disk`]), so every overlap is a comparison of the paths as
//! written. Only the entries of a data folder may be links (how a consumer reads a
//! producer's output), and those are what [`resolve`] follows. Run where the folders
//! are, at the runner's start and reload, never in the pure `Config::validate` that
//! `update` also runs on the laptop.

use std::collections::{BTreeMap, VecDeque};
use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};

use crate::config::{Config, GateFile, overlaps, plain_form};

/// A run's folders as written: its data folder and its output folder, if any. A
/// queued run's come from the config, a running run's from its record.
pub type Key = (PathBuf, Option<PathBuf>);

/// What a pair of folders reads and writes.
#[derive(Debug)]
struct Footprint {
    /// The data folder and the resolved target of each link directly inside it.
    reads: Vec<PathBuf>,
    write: Option<PathBuf>,
    /// The data folder lies in an output folder, so it is not listed (the runner
    /// never lists an output): its links are unknown, and it shares with every writer.
    unlisted: bool,
}

/// Every footprint the scheduler may compare: the config's projects' (each also in
/// its read-only form, for a run whose branch does not declare `output = true`) and
/// the running runs'.
#[derive(Debug, Default)]
pub struct Folders {
    by: BTreeMap<Key, Footprint>,
}

impl Folders {
    /// The footprints of `config`'s projects and of `running`, the folders of the runs
    /// still running (kept until they end, whatever the config now says), after the
    /// checks only the filesystem can make: every data and output folder and every gate
    /// file given by path, configured or recorded, is plain on disk (`state` is checked
    /// when the config loads, [`Config::load_unpinned`]); no output folder is, holds or
    /// lies inside the state folder or its own data folder; and no gate file given by
    /// path lies inside an output folder.
    ///
    /// # Errors
    /// The check that fails, located, or a data folder, entry or link that cannot be
    /// read or resolved: a pair the scan cannot see is never left out.
    pub fn scan(
        config: &Config,
        running: impl IntoIterator<Item = Key>,
    ) -> Result<Folders, String> {
        let mut keys: Vec<(String, Key)> = config
            .projects
            .iter()
            .map(|(name, p)| {
                (
                    format!("projects.{name}"),
                    (p.data.clone(), p.output.clone()),
                )
            })
            .collect();
        keys.extend(
            running
                .into_iter()
                .map(|key| (String::from("a running run"), key)),
        );
        for (what, (data, output)) in &keys {
            plain_on_disk(&format!("{what}.data"), data)?;
            if let Some(output) = output {
                plain_on_disk(&format!("{what}.output"), output)?;
                if overlaps(output, &config.state) {
                    return Err(format!("{what}.output overlaps state"));
                }
                if overlaps(output, data) {
                    return Err(format!("{what}.output overlaps its data"));
                }
            }
        }
        let writes: Vec<&PathBuf> = keys.iter().filter_map(|(_, (_, o))| o.as_ref()).collect();
        for (name, project) in &config.projects {
            for (kind, file) in [("schema", &project.schema), ("policy", &project.policy)] {
                if let Some(GateFile::Path(path)) = file {
                    let field = format!("projects.{name}.{kind}");
                    plain_on_disk(&field, path)?;
                    if writes.iter().any(|w| path.starts_with(w)) {
                        return Err(format!("{field} lies in an output folder"));
                    }
                }
            }
        }
        let read_only: Vec<Key> = keys.iter().map(|(_, (d, _))| (d.clone(), None)).collect();
        let mut by = BTreeMap::new();
        for key in keys.iter().map(|(_, k)| k.clone()).chain(read_only) {
            if by.contains_key(&key) {
                continue;
            }
            let data = &key.0;
            let unlisted = writes.iter().any(|w| data.starts_with(w));
            let mut reads = vec![data.clone()];
            if !unlisted {
                reads.extend(links(data)?);
            }
            let write = key.1.clone();
            by.insert(
                key,
                Footprint {
                    reads,
                    write,
                    unlisted,
                },
            );
        }
        Ok(Folders { by })
    }

    /// Whether runs on folders `a` and `b` must not run at once: one writes where the
    /// other reads or writes. A footprint the scan does not hold shares with all.
    #[must_use]
    pub fn conflict(&self, a: &Key, b: &Key) -> bool {
        let (Some(a), Some(b)) = (self.by.get(a), self.by.get(b)) else {
            return true;
        };
        let writes_into = |x: &Footprint, y: &Footprint| {
            x.write.as_ref().is_some_and(|w| {
                y.unlisted || y.reads.iter().chain(&y.write).any(|f| overlaps(w, f))
            })
        };
        writes_into(a, b) || writes_into(b, a)
    }
}

/// Refuses `path`, the config's `field`, unless it is plain: absolute, written in
/// plain form (no `.` or `..`, no doubled or trailing `/`), and with no link in any
/// part that exists. A missing tail is fine (a folder the server's human makes later).
///
/// # Errors
/// What is wrong, with the path to write where it can be worked out.
pub(crate) fn plain_on_disk(field: &str, path: &Path) -> Result<(), String> {
    plain_form(field, path)?;
    let mut prefix = PathBuf::new();
    for part in path.components() {
        prefix.push(part);
        match fs::symlink_metadata(&prefix) {
            Ok(meta) if meta.file_type().is_symlink() => {
                let instead = resolve(path)
                    .map_or_else(|_| String::new(), |p| format!(": write {}", p.display()));
                return Err(format!(
                    "{field} ({}) goes through the link {}; the config's paths name folders directly{instead}",
                    path.display(),
                    prefix.display()
                ));
            }
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(format!("{field}: {}: {e}", prefix.display())),
        }
    }
    Ok(())
}

/// The resolved target of each link directly inside `data`; none when `data` does not
/// exist yet.
fn links(data: &Path) -> Result<Vec<PathBuf>, String> {
    let shown = |e: io::Error, what: &Path| format!("{}: {e}", what.display());
    let entries = match fs::read_dir(data) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(shown(e, data)),
    };
    let mut targets = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| shown(e, data))?;
        let kind = entry.file_type().map_err(|e| shown(e, &entry.path()))?;
        if kind.is_symlink() {
            targets.push(resolve(&entry.path())?);
        }
    }
    Ok(targets)
}

/// One step of a path being resolved.
enum Part {
    Up,
    Name(OsString),
}

fn parts(path: &Path) -> impl DoubleEndedIterator<Item = Part> + '_ {
    path.components().filter_map(|c| match c {
        Component::ParentDir => Some(Part::Up),
        Component::Normal(name) => Some(Part::Name(name.to_owned())),
        _ => None,
    })
}

/// `path`, absolute, as it is on disk: walked part by part from the root, each link
/// followed, `..` taken from the folder reached. Once a part is confirmed absent, the
/// rest is taken as written (a link to a folder a producer has not made yet, such as
/// `out/current` before its first build, still names where it will be), until `..`
/// climbs back to a folder that exists, where the walk checks the disk again.
///
/// # Errors
/// A part that cannot be checked (permissions, I/O, a file where a folder should be) or
/// a link loop, located.
fn resolve(path: &Path) -> Result<PathBuf, String> {
    /// Links followed before the walk counts it a loop.
    const HOPS: u32 = 40;
    let mut todo: VecDeque<Part> = parts(path).collect();
    let mut out = PathBuf::from("/");
    // How many parts at the end of `out` are confirmed absent.
    let mut missing = 0usize;
    let mut hops = 0;
    while let Some(part) = todo.pop_front() {
        match part {
            Part::Up => {
                // From a folder that exists, `..` is taken only if the walk could pass
                // through it: a folder (not a file) it may search. `out/.` checks both.
                if missing == 0 {
                    fs::symlink_metadata(out.join("."))
                        .map_err(|e| format!("{}: {e}", out.display()))?;
                }
                missing = missing.saturating_sub(1);
                out.pop();
            }
            Part::Name(name) => {
                out.push(&name);
                if missing > 0 {
                    missing += 1;
                    continue;
                }
                match fs::symlink_metadata(&out) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        hops += 1;
                        if hops > HOPS {
                            return Err(format!("{}: too many links (a loop?)", path.display()));
                        }
                        let target =
                            fs::read_link(&out).map_err(|e| format!("{}: {e}", out.display()))?;
                        out.pop();
                        if target.is_absolute() {
                            out = PathBuf::from("/");
                        }
                        for p in parts(&target).rev() {
                            todo.push_front(p);
                        }
                    }
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => missing = 1,
                    Err(e) => return Err(format!("{}: {e}", out.display())),
                }
            }
        }
    }
    Ok(out)
}
