//! The runner's state on disk (DESIGN.md, "Retention"): plain files under the
//! state folder, one JSON record per run written through a rename, read by scanning
//! at start (`simplify:` an index, SQLite say, once a server holds thousands of
//! runs).
//!
//! ```text
//! <state>/lock                  held by the one runner on this state
//! <state>/runner-id             this runner's stable id (`crate::sessions`), 0600
//! <state>/sessions.json         the laptop sessions (`crate::sessions`), 0600
//! <state>/sockets/              the sockets (human, agent, control), 0700
//! <state>/repos/<project>.git   one bare repository per project
//! <state>/hooks/                the repositories' hooks (`core.hooksPath`)
//! <state>/runs/<id>/run.json    a run's record, beside its folders
//! <state>/stores/<project>/<cache>/  a job's `$REG_CACHE`, shared by every branch
//! <state>/stores/<project>/.gone-<inode>-<born>/  a removed store, until it is deleted
//! <state>/keys/<project>/keys/cell_keys.csv
//! <state>/envs/<key>/                built environments: `env.json`, the synced `project/`
//! ```

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::io;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::fsx::{make_dirs, write_atomic};
use crate::status::{CacheUse, Earlier, Status};

const RECORD: &str = "run.json";

/// Who may do what comes from the socket a request arrives on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Human,
    Agent,
}

impl Role {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Human => "human",
            Role::Agent => "agent",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Submitter {
    pub role: Role,
    /// The connecting account (the socket's peer).
    pub user: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Change {
    pub status: Status,
    /// Unix seconds.
    pub at: u64,
}

/// The step a running run is in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepName {
    Validate,
    Job,
    Gate,
}

/// What the gate ran with: the pinned binary and the server's files.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateRecord {
    pub version: String,
    pub binary_sha256: String,
    pub schema_sha256: String,
    pub policy_sha256: String,
    /// Where each file came from, with its name and version; absent in a record from
    /// through 0.114.0. Make them required once no `runs/*/run.json` on a server
    /// lacks them: retention keeps every record.
    pub schema: Option<FileUsed>,
    pub policy: Option<FileUsed>,
}

/// A gate file a run was gated under: the pinned gate's stock file or the
/// admin's path (DESIGN.md, "The gate"), and its own name and version.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileUsed {
    pub source: crate::config::Source,
    pub name: String,
    pub version: u64,
}

impl FileUsed {
    /// The file `pin` names, which matched it, from `source`.
    #[must_use]
    pub fn of(source: crate::config::Source, pin: &crate::project::Pin) -> FileUsed {
        FileUsed {
            source,
            name: pin.name.clone(),
            version: pin.version,
        }
    }
}

/// The sealed export's digests ("Sealing").
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sealed {
    pub receipt_sha256: String,
    pub review_sha256: String,
}

/// Who approved an export, when, and the receipt it named.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Approval {
    pub by: String,
    pub at: u64,
    pub receipt_sha256: String,
    /// The approval's place among the server's approvals, 1 first.
    pub seq: u64,
}

/// A folder's identity: one removed and replaced under the same name has another.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FolderId {
    pub inode: u64,
    /// Birth time, Unix nanoseconds; `None` where the filesystem keeps none.
    pub born: Option<u64>,
}

/// The store folder a run's job got (DESIGN.md, "Caches").
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheFolder {
    pub id: FolderId,
    /// The runner made it for this run, so it started empty.
    pub made: bool,
    /// The store's size once the run had ended.
    pub size: Option<Size>,
}

/// A store's size on disk, as measured.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Size {
    /// The folder measured.
    pub folder: FolderId,
    /// `None` when it could not be read.
    pub bytes: Option<u64>,
    pub at: u64,
}

/// A run's record.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
// Independent facts of a record, not states of one.
#[allow(clippy::struct_excessive_bools)]
pub struct Run {
    pub id: u64,
    pub project: String,
    pub job: String,
    pub branch: String,
    /// The branch's commit at submission; `None` when it did not resolve.
    pub commit: Option<String>,
    pub submitter: Submitter,
    pub status: Status,
    /// Every status the run has had, the first at submission.
    pub history: Vec<Change>,
    /// The job's claim on the budget (zero when no job was found).
    pub cpus: u32,
    pub memory: u64,
    pub cancel_requested: bool,
    pub step: Option<StepName>,
    /// Gate runs so far; each writes a fresh `gate-<n>` folder.
    pub gate_attempts: u32,
    pub gate: Option<GateRecord>,
    pub sealed: Option<Sealed>,
    /// The human approval of the sealed export: the package may leave.
    pub approval: Option<Approval>,
    /// A human's note on a failed or rejected run, for the agent. Never a value.
    pub note: Option<String>,
    /// A gate refusal's findings, from its report (`gate::findings`); `None` when the
    /// run was not refused or the report could not be relayed. Never a value.
    pub findings: Option<crate::gate::Relayed>,
    /// On `gate_config_mismatch`, the gate file that is not the pinned one. Never a value.
    pub mismatch: Option<crate::project::Mismatch>,
    /// Whether retention has removed the run's working folders.
    pub swept: bool,
    /// The job's exit code, for the human only.
    pub exit_code: Option<i32>,
    /// The server config's message for that code (DESIGN.md, "Job messages"), as
    /// the config had it when the job ended.
    pub message: Option<String>,
    /// The cell-key epoch the job reported using (`epoch` beside `$REG_KEYS`).
    pub key_epoch: Option<String>,
    /// The library variable and path the job gets, fixed when the run starts.
    pub library: Option<(String, String)>,
    /// The built environment the run uses (its key), fixed when the run starts:
    /// retention keeps it while the run keeps its folders.
    pub env: Option<String>,
    /// The job's data folder (`$REG_DATA`), fixed when the run starts: a reload
    /// while `validate` runs cannot move it.
    pub data: Option<String>,
    /// The project's output folder (`$REG_OUTPUT`), fixed when the run starts as
    /// `data` is; `None` when the project has none.
    pub output: Option<String>,
    /// Whether the job exports through the gate (`runner.toml`'s `export`), fixed
    /// at submission; on by default, as in `runner.toml`.
    // The default reads records from through 0.115.0, without which the runner would
    // not start. Remove it once no `runs/*/run.json` on a server lacks the field:
    // retention keeps every record.
    #[serde(default = "on")]
    pub export: bool,
    /// The cache the job uses (`submit --cache`, else `runner.toml`'s `cache`, else
    /// the job's name), fixed at submission.
    pub cache: Option<String>,
    /// Whether `submit --cache` named it.
    // The default reads records from through 0.121.0, without which the runner would
    // not start. Remove it once no `runs/*/run.json` on a server lacks the field:
    // retention keeps every record.
    #[serde(default)]
    pub cache_at_submit: bool,
    /// The store's folder, set as the job gets it.
    pub cache_folder: Option<CacheFolder>,
    /// Who had the store before, set as the job gets it: `Some` marks a run that
    /// used it.
    pub earlier: Option<Earlier>,
    /// On `interrupted`, whether the job had started.
    pub job_started: Option<bool>,
}

impl Run {
    /// A submitted run of `job` of `project` at `branch`, before any check.
    #[must_use]
    pub fn new(
        id: u64,
        (project, job, branch): (&str, &str, &str),
        commit: Option<String>,
        submitter: Submitter,
    ) -> Run {
        Run {
            id,
            project: project.to_owned(),
            job: job.to_owned(),
            branch: branch.to_owned(),
            commit,
            submitter,
            status: Status::Queued,
            history: Vec::new(),
            cpus: 0,
            memory: 0,
            cancel_requested: false,
            step: None,
            gate_attempts: 0,
            gate: None,
            sealed: None,
            approval: None,
            note: None,
            findings: None,
            mismatch: None,
            swept: false,
            exit_code: None,
            message: None,
            key_epoch: None,
            library: None,
            env: None,
            data: None,
            output: None,
            export: true,
            cache: None,
            cache_at_submit: false,
            cache_folder: None,
            earlier: None,
            job_started: None,
        }
    }

    /// The run's store as the agent is told of it, once it is named.
    #[must_use]
    pub fn cache_use(&self) -> Option<CacheUse> {
        Some(CacheUse {
            name: self.cache.clone()?,
            set_at_submit: self.cache_at_submit,
            earlier: self.earlier.clone(),
        })
    }

    /// When the run started, by its first `running`.
    #[must_use]
    pub fn started_at(&self) -> Option<u64> {
        let first = self.history.iter().find(|c| c.status == Status::Running);
        first.map(|c| c.at)
    }

    /// Moves the run to `status`, recording the change.
    pub fn set(&mut self, status: Status) {
        self.status = status;
        self.history.push(Change { status, at: now() });
    }
}

/// Unix seconds.
#[must_use]
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

pub struct Store {
    pub root: PathBuf,
}

impl Store {
    /// The state folder at `root`, its folders made if missing.
    ///
    /// # Errors
    /// When a folder cannot be made.
    pub fn open(root: &Path) -> io::Result<Store> {
        make_dirs(root, 0o700)?;
        for dir in [
            "sockets", "repos", "hooks", "runs", "stores", "keys", "envs",
        ] {
            make_dirs(&root.join(dir), 0o700)?;
        }
        Ok(Store {
            root: root.to_owned(),
        })
    }

    /// Takes the state folder for this process: an exclusive lock on `<state>/lock`,
    /// held while the returned file is open. A second runner on the same state
    /// would schedule from its own copy of the runs.
    ///
    /// # Errors
    /// When another process holds it, or the lock file cannot be opened.
    pub fn own(&self) -> io::Result<fs::File> {
        let path = self.root.join("lock");
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(&path)?;
        file.try_lock().map_err(|_| {
            io::Error::other(format!(
                "another reg-run serve holds {}",
                self.root.display()
            ))
        })?;
        Ok(file)
    }

    #[must_use]
    pub fn repos(&self) -> PathBuf {
        self.root.join("repos")
    }

    #[must_use]
    pub fn repo(&self, project: &str) -> PathBuf {
        self.repos().join(format!("{project}.git"))
    }

    #[must_use]
    pub fn hooks(&self) -> PathBuf {
        self.root.join("hooks")
    }

    #[must_use]
    pub fn run_dir(&self, id: u64) -> PathBuf {
        self.root.join("runs").join(id.to_string())
    }

    /// The store of (project, cache name), `$REG_CACHE`; both are slugs.
    #[must_use]
    pub fn cache(&self, project: &str, cache: &str) -> PathBuf {
        self.root.join("stores").join(project).join(cache)
    }

    /// The project's cell-key file, `$REG_KEYS`, in the template's layout
    /// (DESIGN.md, "Cell keys").
    #[must_use]
    pub fn keys(&self, project: &str) -> PathBuf {
        self.root
            .join("keys")
            .join(project)
            .join("keys/cell_keys.csv")
    }

    /// One run's record, as last written.
    ///
    /// # Errors
    /// When there is no such run, or its record cannot be read.
    pub fn load_run(&self, id: u64) -> io::Result<Run> {
        let path = self.run_dir(id).join(RECORD);
        let bytes = fs::read(&path)?;
        serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::other(format!("{}: {e}", path.display())))
    }

    /// Every run's record, by id.
    ///
    /// # Errors
    /// When the runs folder or a record cannot be read.
    pub fn load_runs(&self) -> io::Result<BTreeMap<u64, Run>> {
        let mut runs = BTreeMap::new();
        for entry in fs::read_dir(self.root.join("runs"))? {
            let path = entry?.path().join(RECORD);
            let bytes = match fs::read(&path) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                other => other?,
            };
            let run: Run = serde_json::from_slice(&bytes)
                .map_err(|e| io::Error::other(format!("{}: {e}", path.display())))?;
            runs.insert(run.id, run);
        }
        Ok(runs)
    }

    /// Writes a run's record.
    ///
    /// # Errors
    /// When it cannot be written.
    pub fn save(&self, run: &Run) -> io::Result<()> {
        let dir = self.run_dir(run.id);
        make_dirs(&dir, 0o777)?;
        let record = dir.join(RECORD);
        let first = !record.exists();
        let bytes = serde_json::to_vec_pretty(run).map_err(io::Error::other)?;
        write_atomic(&record, &bytes)?;
        // The run's folder may predate its record (a retry after a restart): its
        // entry in `runs/` is on disk before the run is acknowledged.
        if first {
            crate::fsx::sync_dir(&self.root.join("runs"));
        }
        Ok(())
    }

    /// A run's log files, in step order: `validate`'s stderr and the steps it
    /// listed (its stdout), the job's output and each recorded gate attempt's, as
    /// (heading, path). Only a file that is not there is left out: one that cannot
    /// be looked up is listed, so its reader says it cannot be read.
    ///
    /// # Errors
    /// When there is no such run, or its record cannot be read.
    pub fn log_files(&self, id: u64) -> io::Result<Vec<(String, PathBuf)>> {
        let run = self.load_run(id)?;
        let dir = self.run_dir(id);
        let mut names = vec![
            "validate/log".to_owned(),
            "validate/steps.txt".to_owned(),
            "job/log".to_owned(),
        ];
        names.extend((1..=run.gate_attempts).map(|n| format!("gate-{n}/step/log")));
        Ok(names
            .into_iter()
            .map(|name| {
                let path = dir.join(&name);
                (name, path)
            })
            .filter(|(_, path)| {
                !matches!(fs::symlink_metadata(path), Err(e) if e.kind() == io::ErrorKind::NotFound)
            })
            .collect())
    }

    /// A run's raw logs, for a human: each of [`Store::log_files`] under a heading;
    /// with none, one line on why: retention removed them, the run ended before a
    /// step ran, or it has not reached one yet.
    ///
    /// # Errors
    /// When there is no such run; a log that cannot be read says so in its place.
    pub fn logs(&self, id: u64) -> io::Result<String> {
        let mut text = String::new();
        for (name, path) in self.log_files(id)? {
            let _ = writeln!(text, "== {name}");
            match fs::read(path) {
                Ok(bytes) => text.push_str(&String::from_utf8_lossy(&bytes)),
                Err(e) => {
                    let _ = writeln!(text, "(this log could not be read: {e})");
                }
            }
        }
        if text.is_empty() {
            let run = self.load_run(id)?;
            let status = run.status;
            text = if run.swept {
                format!("no log: retention removed the logs of this {status} run\n")
            } else if status.is_final() {
                format!("no log: the run ended at {status} before a step ran\n")
            } else {
                format!("no log yet: the run is {status}\n")
            };
        }
        Ok(text)
    }

    /// Where `reg-run keys new-epoch` arms the project's next real run: beside its
    /// key store, never in it.
    fn epoch_request(&self, project: &str) -> PathBuf {
        self.root.join("keys").join(project).join("new-epoch")
    }

    /// Arms the project's next real run to start a new key epoch.
    ///
    /// # Errors
    /// When the request cannot be written.
    pub fn request_epoch(&self, project: &str) -> io::Result<()> {
        make_dirs(&self.root.join("keys").join(project), 0o777)?;
        write_atomic(&self.epoch_request(project), b"")
    }

    /// Whether the project's next real run is to start a new epoch.
    #[must_use]
    pub fn epoch_requested(&self, project: &str) -> bool {
        self.epoch_request(project).exists()
    }

    /// Disarms the request, once the run that takes it has started. The job has
    /// been told to start a new epoch, so a request that stays (or a power loss
    /// brings back) would start a second one: a failure is fatal.
    pub fn clear_epoch_request(&self, project: &str) {
        let request = self.epoch_request(project);
        match fs::remove_file(&request) {
            Ok(()) => crate::fsx::sync_dir(&self.root.join("keys").join(project)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => crate::fsx::fatal(&format!("removing {}", request.display()), &e),
        }
    }

    /// The project's queue lock: held while a run of the project becomes queued or
    /// starts its job, and while `keys new-epoch` checks and arms, so arming never
    /// races a run into flight. Released when the file closes. The runner takes it
    /// after its run list, never before.
    ///
    /// # Errors
    /// When the lock file cannot be opened or locked.
    pub fn project_lock(&self, project: &str) -> io::Result<fs::File> {
        let dir = self.root.join("keys").join(project);
        make_dirs(&dir, 0o777)?;
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(dir.join("queue.lock"))?;
        file.lock()?;
        Ok(file)
    }

    /// The epoch the key helper reports, in `epoch` beside the key file: its first
    /// line, at most 64 characters.
    #[must_use]
    pub fn key_epoch(&self, project: &str) -> Option<String> {
        let keys = self.keys(project);
        let text = fs::read_to_string(keys.with_file_name("epoch")).ok()?;
        let line = text.lines().next()?.trim();
        (!line.is_empty() && line.chars().count() <= 64).then(|| line.to_owned())
    }

    /// A built environment's folder.
    #[must_use]
    pub fn env_dir(&self, key: &str) -> PathBuf {
        self.root.join("envs").join(key)
    }

    /// The sync's output for the environment of `key`.
    #[must_use]
    pub fn env_log(&self, key: &str) -> PathBuf {
        self.root.join("envs").join(format!("{key}.log"))
    }

    /// Whether the environment of `key` is built: its record is there, written
    /// last.
    #[must_use]
    pub fn env_ready(&self, key: &str) -> bool {
        self.env_dir(key).join(ENV_RECORD).is_file()
    }

    /// The most recent built environment of `project`, for the lockfile diff.
    #[must_use]
    pub fn last_env(&self, project: &str) -> Option<EnvRecord> {
        fs::read_dir(self.root.join("envs"))
            .ok()?
            .flatten()
            // Not one being built (`.<key>.tmp-<pid>`) or set aside for removal
            // (`.<key>.gone`): both still hold a record.
            .filter(|e| !e.file_name().as_encoded_bytes().starts_with(b"."))
            .filter_map(|e| fs::read(e.path().join(ENV_RECORD)).ok())
            .filter_map(|b| serde_json::from_slice::<EnvRecord>(&b).ok())
            .filter(|r| r.project == project)
            .max_by_key(|r| r.at)
    }
}

/// A built environment's record, `env.json` in its folder.
pub const ENV_RECORD: &str = "env.json";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnvRecord {
    pub key: String,
    pub project: String,
    pub commit: String,
    pub lockfile: String,
    pub lockfile_sha256: String,
    pub at: u64,
}

fn on() -> bool {
    true
}
