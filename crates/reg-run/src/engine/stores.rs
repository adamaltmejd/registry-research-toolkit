//! The stores on disk (DESIGN.md, "Caches"): what the stores page lists, removing
//! one, and measuring them. A store is a real folder `stores/<project>/<cache>`,
//! reached through no link: nothing else is listed or removed.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::time::{Instant, UNIX_EPOCH};

use super::{CLEAN_EVERY, Engine, TICK, locked};
use crate::config::Config;
use crate::fsx;
use crate::status::Status;
use crate::store::{FolderId, Run, Size, now};

/// The prefix of a store set aside for removal; a cache name has no leading dot.
const GONE: &str = ".gone-";

/// A project's stores, as the stores page shows them.
pub struct Stores {
    /// `<state>/stores/<project>`.
    pub folder: PathBuf,
    /// Whether that folder or `stores/` is a link, through which nothing is listed.
    pub linked: bool,
    /// Bytes free to the runner on the stores' disk.
    pub free: Option<u64>,
    pub rows: Vec<StoreRow>,
}

/// One store.
pub struct StoreRow {
    pub name: String,
    /// The last measure of the folder that is there now.
    pub size: Option<Size>,
    /// The last run that had a store of this name: its id, branch, and when it ended.
    pub last: Option<(u64, String, u64)>,
    /// A queued, awaiting-start or running run that names it: it is not removed.
    pub in_use: Option<u64>,
    /// When it is removed unless a run uses it before; `None`: only a human does.
    pub removes_at: Option<u64>,
}

impl Engine {
    /// The stores of `project`.
    ///
    /// # Errors
    /// `unknown_project`, or `runner_error` when the folder cannot be read.
    pub fn stores(&self, project: &str) -> Result<Stores, &'static str> {
        let config = self.config();
        if !config.projects.contains_key(project) {
            return Err("unknown_project");
        }
        let runs = locked(&self.runs);
        self.list_stores(&runs, project, &config).map_err(|e| {
            eprintln!("reg-run: {project}'s stores: {e}");
            "runner_error"
        })
    }

    fn list_stores(
        &self,
        runs: &BTreeMap<u64, Run>,
        project: &str,
        config: &Config,
    ) -> io::Result<Stores> {
        let all = self.store.root.join("stores");
        let folder = all.join(project);
        let is_link = |p: &Path| fs::symlink_metadata(p).is_ok_and(|m| m.is_symlink());
        let linked = is_link(&all) || is_link(&folder);
        let free = free_bytes(if folder.exists() { &folder } else { &all });
        let mut rows = Vec::new();
        let entries = match fs::read_dir(&folder) {
            Ok(entries) if !linked => Some(entries),
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => None,
        };
        for entry in entries.into_iter().flatten() {
            let entry = entry?;
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if !reg_core::is_slug(&name) {
                continue;
            }
            // `None` for a file or a link.
            let Some(id) = folder_id(&entry.path())? else {
                continue;
            };
            let named = || {
                let named = runs.values().filter(|r| r.project == project);
                named.filter(|r| r.cache.as_deref() == Some(name.as_str()))
            };
            let in_use = named().find(|r| {
                matches!(
                    r.status,
                    Status::Queued | Status::AwaitingStartApproval | Status::Running
                )
            });
            let last = named()
                .filter(|r| r.earlier.is_some())
                .max_by_key(|r| (r.started_at(), r.id))
                .map(|r| (r.id, r.branch.clone(), ended(r)));
            let size = named()
                .filter_map(|r| r.cache_folder?.size)
                .filter(|s| s.folder == id)
                .max_by_key(|s| s.at);
            let removes_at = expiry(named(), id, config.retention_days);
            rows.push(StoreRow {
                in_use: in_use.map(|r| r.id),
                name,
                size,
                last,
                removes_at,
            });
        }
        rows.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(Stores {
            folder,
            linked,
            free,
            rows,
        })
    }

    /// Removes the store `cache` of `project` on a human's confirmation. `seen` is
    /// the last run the confirmation named (0 for none): a store used since is not
    /// the one confirmed.
    ///
    /// # Errors
    /// A fixed code: `unknown_project`, `unknown_store`, `store_in_use`,
    /// `store_changed` or `runner_error`.
    pub fn delete_store(
        &self,
        project: &str,
        cache: &str,
        seen: u64,
        by: &str,
    ) -> Result<(), &'static str> {
        let config = self.config();
        if !config.projects.contains_key(project) {
            return Err("unknown_project");
        }
        // Held across the check and the rename: no run is submitted in between.
        let runs = locked(&self.runs);
        let stores = self
            .list_stores(&runs, project, &config)
            .map_err(|_| "runner_error")?;
        let row = stores.rows.iter().find(|r| r.name == cache);
        let row = row.ok_or("unknown_store")?;
        if row.in_use.is_some() {
            return Err("store_in_use");
        }
        if row.last.as_ref().map_or(0, |l| l.0) != seen {
            return Err("store_changed");
        }
        self.set_aside(project, cache, &format!("deleted by {by}"))
    }

    /// Removes each store that only `submit --cache` runs have used and none for
    /// `retention_days` (DESIGN.md, "Caches").
    pub(super) fn clean_stores(&self, runs: &BTreeMap<u64, Run>, config: &Config) {
        for project in config.projects.keys() {
            let stores = match self.list_stores(runs, project, config) {
                Ok(stores) => stores,
                Err(e) => {
                    eprintln!("reg-run: retention: keeping {project}'s stores: {e}");
                    continue;
                }
            };
            let due =
                |r: &&StoreRow| r.in_use.is_none() && r.removes_at.is_some_and(|t| t <= now());
            for row in stores.rows.iter().filter(due) {
                // A failure is logged and tried again at the next pass.
                let _ = self.set_aside(project, &row.name, "unused, and only --cache runs used it");
            }
        }
    }

    /// Takes a listed store out of its name in one rename, so a run can make a new
    /// one at once; [`Engine::remove_set_aside`] deletes it off the run list's lock.
    fn set_aside(&self, project: &str, cache: &str, why: &str) -> Result<(), &'static str> {
        let path = self.store.cache(project, cache);
        fsx::random_hex(8)
            .and_then(|hex| fs::rename(&path, path.with_file_name(format!("{GONE}{hex}"))))
            .map_err(|e| {
                eprintln!("reg-run: store {project}/{cache}: {e}");
                "runner_error"
            })?;
        fsx::sync_dir(path.parent().expect("the project's stores"));
        println!("reg-run: removing store {project}/{cache}: {why}");
        Ok(())
    }

    /// The slow disk work on stores, on a thread of its own, never under the run
    /// list's lock: deleting what was set aside and measuring what a run left.
    pub fn tend_stores_forever(&self) -> ! {
        let mut retry = Instant::now();
        loop {
            if Instant::now() >= retry && !self.remove_set_aside() {
                retry = Instant::now() + CLEAN_EVERY;
            }
            self.measure_stores();
            std::thread::sleep(TICK);
        }
    }

    /// Whether every store set aside is gone.
    fn remove_set_aside(&self) -> bool {
        let is_dir = |p: &Path| fs::symlink_metadata(p).is_ok_and(|m| m.is_dir());
        let entries = |p: &Path| fs::read_dir(p).into_iter().flatten().flatten();
        let mut all_gone = true;
        let stores = self.store.root.join("stores");
        if !is_dir(&stores) {
            return true;
        }
        for project in entries(&stores).filter(|p| is_dir(&p.path())) {
            for entry in entries(&project.path()) {
                let set_aside = entry
                    .file_name()
                    .to_str()
                    .is_some_and(|n| n.starts_with(GONE));
                if set_aside && let Err(e) = fsx::remove(&entry.path()) {
                    eprintln!("reg-run: removing {}: {e}", entry.path().display());
                    all_gone = false;
                }
            }
        }
        all_gone
    }

    /// Measures each store an ended run had and that run has no size for, walking it
    /// once for all of them.
    fn measure_stores(&self) {
        let mut waiting: BTreeMap<(String, String), Vec<(u64, FolderId)>> = BTreeMap::new();
        for run in locked(&self.runs).values() {
            if run.status != Status::Running
                && let (Some(cache), Some(folder)) = (&run.cache, run.cache_folder)
                && folder.size.is_none()
            {
                let key = (run.project.clone(), cache.clone());
                waiting.entry(key).or_default().push((run.id, folder.id));
            }
        }
        for ((project, cache), runs) in waiting {
            let path = self.store.cache(&project, &cache);
            let folder = folder_id(&path).ok().flatten();
            let bytes = folder.and_then(|_| {
                disk_bytes(&path)
                    .inspect_err(|e| eprintln!("reg-run: measuring {}: {e}", path.display()))
                    .ok()
            });
            let at = now();
            for (id, had) in runs {
                // A store that is gone is settled too, so it is not looked for again.
                let size = Size {
                    folder: folder.unwrap_or(had),
                    bytes,
                    at,
                };
                // A failure to record is logged by `change`; the next pass measures again.
                let _ = self.change(id, |run| {
                    if let Some(f) = &mut run.cache_folder {
                        f.size = Some(size);
                    }
                    Ok(())
                });
            }
        }
    }
}

/// The identity of the folder at `path`; `None` when it is a file or a link.
pub(super) fn folder_id(path: &Path) -> io::Result<Option<FolderId>> {
    let meta = fs::symlink_metadata(path)?;
    let born = meta.created().ok();
    let born = born.and_then(|t| t.duration_since(UNIX_EPOCH).ok());
    Ok(meta.is_dir().then(|| FolderId {
        inode: meta.ino(),
        born: born.and_then(|d| u64::try_from(d.as_nanos()).ok()),
    }))
}

/// When a run's job let go of its store: its first status after `running`.
fn ended(run: &Run) -> u64 {
    let after = run
        .history
        .iter()
        .skip_while(|c| c.status != Status::Running)
        .find(|c| c.status != Status::Running);
    after.or(run.history.last()).map_or(0, |c| c.at)
}

/// When the folder `id`, the store that `named` runs' name is, is removed if unused:
/// `retention_days` after the last of them. `None` unless the runner made the folder
/// and only `submit --cache` runs have had it: one from before, or copied or moved
/// in by hand, has no run that made it, and only a human removes it.
fn expiry<'a>(
    named: impl Iterator<Item = &'a Run>,
    id: FolderId,
    retention_days: u32,
) -> Option<u64> {
    // Without a birth time a folder's successor can take its inode.
    id.born?;
    let had: Vec<&Run> = named
        .filter(|r| r.cache_folder.is_some_and(|f| f.id == id))
        .collect();
    let made = had.iter().any(|r| r.cache_folder.is_some_and(|f| f.made));
    if !made || !had.iter().all(|r| r.cache_at_submit) {
        return None;
    }
    let last = had.iter().map(|r| ended(r)).max()?;
    Some(last + u64::from(retention_days) * 86_400)
}

/// What a file or folder takes on disk, links not followed. What vanishes during
/// the walk (the next run may be writing) counts nothing.
///
/// `simplify:` a file with several links counts once for each.
fn disk_bytes(path: &Path) -> io::Result<u64> {
    let gone = |e: &io::Error| e.kind() == io::ErrorKind::NotFound;
    let meta = match fs::symlink_metadata(path) {
        Err(e) if gone(&e) => return Ok(0),
        other => other?,
    };
    let mut bytes = meta.blocks() * 512;
    if meta.is_dir() {
        let entries = match fs::read_dir(path) {
            Err(e) if gone(&e) => return Ok(bytes),
            other => other?,
        };
        for entry in entries {
            bytes += disk_bytes(&entry?.path())?;
        }
    }
    Ok(bytes)
}

/// Bytes free to this account on the disk holding `path`.
// The counts are `u32` on macOS and `u64` on Linux.
#[allow(clippy::useless_conversion)]
fn free_bytes(path: &Path) -> Option<u64> {
    let disk = nix::sys::statvfs::statvfs(path).ok()?;
    Some(u64::from(disk.blocks_available()) * u64::from(disk.fragment_size()))
}
