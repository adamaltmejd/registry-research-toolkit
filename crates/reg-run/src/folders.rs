//! The folders runs read and write, as the scheduler compares them (DESIGN.md,
//! "Scheduler"), and the server's checks of the config's folders that need the
//! filesystem ("Output folders"). Both resolve paths as they are on disk, so they run
//! where the folders are, at the runner's start and reload, never in the pure
//! `Config::validate` that `update` also runs on the laptop.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};

use crate::config::{Config, GateFile, overlaps};

/// A run's folders as written: its data folder and its output folder, if any. A
/// queued run's come from the config, a running run's from its record.
pub type Key = (PathBuf, Option<PathBuf>);

/// What a pair of folders reads and writes, resolved.
#[derive(Debug)]
struct Footprint {
    /// The data folder and the target of each link directly inside it.
    reads: Vec<PathBuf>,
    write: Option<PathBuf>,
    /// The data folder lies in an output folder, so it is not listed (the runner
    /// never lists an output): its links are unknown, and it shares with every writer.
    unlisted: bool,
}

/// Every footprint the scheduler may compare: the config's projects' and the
/// running runs'.
#[derive(Debug, Default)]
pub struct Folders {
    by: BTreeMap<Key, Footprint>,
}

impl Folders {
    /// The footprints of `config`'s projects and of `running`, the folders of the runs
    /// still running (kept until they end, whatever the config now says), after the
    /// checks only the filesystem can make: no project's output folder, resolved, is,
    /// holds or lies inside the state folder or its own data folder, and no gate file
    /// given by path lies inside an output folder.
    ///
    /// # Errors
    /// The check that fails, or a data folder, entry or link that cannot be read:
    /// a pair the scan cannot see is never left out.
    pub fn scan(
        config: &Config,
        running: impl IntoIterator<Item = Key>,
    ) -> Result<Folders, String> {
        let state = resolve(&config.state);
        let mut keys: Vec<Key> = running.into_iter().collect();
        for (name, project) in &config.projects {
            let data = resolve(&project.data);
            if let Some(output) = project.output.as_deref().map(resolve) {
                if overlaps(&output, &state) {
                    return Err(format!(
                        "projects.{name}.output, resolved ({}), overlaps state ({})",
                        output.display(),
                        state.display()
                    ));
                }
                if overlaps(&output, &data) {
                    return Err(format!(
                        "projects.{name}.output, resolved ({}), overlaps its data ({})",
                        output.display(),
                        data.display()
                    ));
                }
            }
            keys.push((project.data.clone(), project.output.clone()));
        }
        let writes: Vec<PathBuf> = keys
            .iter()
            .filter_map(|(_, output)| output.as_deref().map(resolve))
            .collect();
        for (name, project) in &config.projects {
            for (kind, file) in [("schema", &project.schema), ("policy", &project.policy)] {
                if let Some(GateFile::Path(path)) = file {
                    let path = resolve(path);
                    if writes.iter().any(|w| path.starts_with(w)) {
                        return Err(format!(
                            "projects.{name}.{kind}, resolved ({}), lies in an output folder",
                            path.display()
                        ));
                    }
                }
            }
        }
        let mut by = BTreeMap::new();
        for key in keys {
            if by.contains_key(&key) {
                continue;
            }
            let data = resolve(&key.0);
            let unlisted = writes.iter().any(|w| data.starts_with(w));
            let mut reads = vec![data.clone()];
            if !unlisted {
                reads.extend(links(&data)?);
            }
            let write = key.1.as_deref().map(resolve);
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
            let target = fs::read_link(entry.path()).map_err(|e| shown(e, &entry.path()))?;
            targets.push(resolve(&data.join(target)));
        }
    }
    Ok(targets)
}

/// `path` as it is on disk: its longest existing ancestor resolved (links followed),
/// then the rest as written, `.` dropped and `..` taken lexically; a link whose target
/// does not exist yet is followed to that target. A link to a folder a producer has not
/// made yet (`out/current` before its first build) then still names where it will be.
#[must_use]
pub fn resolve(path: &Path) -> PathBuf {
    /// Links followed through missing targets before giving up (a loop).
    const HOPS: u32 = 40;
    let mut head = path.to_path_buf();
    // The parts past the existing ancestor, last first: a name, or `None` for `..`.
    let mut tail: Vec<Option<OsString>> = Vec::new();
    let mut hops = 0;
    loop {
        if let Ok(mut out) = fs::canonicalize(&head) {
            for part in tail.iter().rev() {
                match part {
                    Some(name) => out.push(name),
                    None => {
                        out.pop();
                    }
                }
            }
            return out;
        }
        if let Ok(target) = fs::read_link(&head) {
            hops += 1;
            if hops > HOPS {
                return path.to_path_buf();
            }
            head = head
                .parent()
                .map_or(target.clone(), |dir| dir.join(&target));
            continue;
        }
        match head.components().next_back() {
            Some(Component::Normal(name)) => tail.push(Some(name.to_owned())),
            Some(Component::ParentDir) => tail.push(None),
            Some(Component::CurDir) => {}
            _ => return path.to_path_buf(),
        }
        if !head.pop() {
            return path.to_path_buf();
        }
    }
}
