//! A run, start to end (DESIGN.md): submission and its checks, the queue, the
//! snapshot, `validate`, the job and the gate under supervisors, and sealing. The
//! status is written from exit statuses and the runner's own state only, never by
//! reading a log.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use reg_core::sha256_hex;

use crate::backend::{self, BaseEnv, End, State, Step};
use crate::config::{Config, GateBinary, GateFile, Source};
use crate::folders::{Folders, Key, run_folders, running_folders};
use crate::fsx::{self, utf8};
use crate::gate::{self, Check};
use crate::locked;
use crate::package::{self, RECEIPT, Receipt};
use crate::packages::REMOTE_PORT;
use crate::project::{GateSpec, Job, Mismatch, Pin, RUNNER_TOML, RunnerToml, pinned};
use crate::repo;
use crate::status::{CacheUse, Earlier, Status, WaitReason, is_message};
use crate::store::{Approval, FileUsed, GateRecord, Run, Sealed, StepName, Store, Submitter, now};
use crate::store::{CacheFolder, ENV_RECORD, EnvRecord};

mod stores;
pub use stores::{StoreRow, Stores};

/// How often the runner looks at its runs.
pub const TICK: Duration = Duration::from_millis(200);
/// How long a package install's hold lasts without renewal.
const HOLD: Duration = Duration::from_mins(30);
/// The sync's own time limit.
const SYNC_TIMEOUT: Duration = Duration::from_hours(1);
/// How long the hold outlasts a sync, for the laptop to close its tunnel and release it.
const AFTER_SYNC: Duration = Duration::from_mins(2);
/// Gate runs a run may take; a lost one, or a pass under a replaced pin, past this
/// ends the run `interrupted`.
const GATE_ATTEMPTS: u32 = 3;
/// How long the scheduler leaves a run whose record it could not write.
const RETRY: Duration = Duration::from_secs(5);
/// How much of a failed sync's log `reg-run packages` is shown: lines, and bytes.
const SYNC_LOG_LINES: usize = 40;
const SYNC_LOG_BYTES: u64 = 4096;
/// The branch a review's baseline falls back to, and whose environment is kept.
const MAIN: &str = "main";
/// How often retention looks for environments to remove: it asks git for each
/// project's `main`.
const CLEAN_EVERY: Duration = Duration::from_mins(1);
/// The suffix of an environment set aside for removal.
const GONE: &str = ".gone";

/// Why a submission is refused with no run recorded.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    UnknownProject,
    /// `--cache` is not a name `runner.toml` could give.
    BadCache,
    OverBudget,
    /// The run could not be recorded (a full state volume, say).
    NotRecorded,
}

/// Why a sync built no environment: a fixed code, and with `sync_failed` the last
/// lines of the sync's own log, for the human who ran it (package-install text
/// from a snapshot with no data in it).
#[derive(Debug, PartialEq, Eq)]
pub struct SyncFailed {
    pub code: &'static str,
    pub log: Option<String>,
}

/// A package install's slot on the server: its id, until when it lasts, the
/// account that took it (named when another install is refused), whether it holds
/// the run queue (`true` in wait/drain mode, `false` when the human chose to
/// install beside live runs), and the `(project, env_key)` it is building so a run
/// needing that environment waits for the sync instead of ending `env_missing`.
#[derive(Clone, Debug)]
struct Hold {
    id: u64,
    until: Instant,
    holder: String,
    /// Whether this slot holds the run queue (`true` in wait/drain mode, `false`
    /// when the human chose to install beside live runs).
    queue: bool,
    /// `(project, env_key)` this install is building, if known.
    building: Option<(String, String)>,
    /// A sync runs under it: a release only marks it cancelled, and the hold goes
    /// once the sync has stopped and cleaned up.
    syncing: bool,
    cancelled: bool,
}

/// How `POST /hold` treats live runs (DESIGN.md, "Package installs").
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HoldMode {
    /// Hold the queue and wait until nothing runs (default, and non-interactive).
    #[default]
    Wait,
    /// Take the queue hold only when nothing runs; else list running runs without
    /// holding the queue, so the human can choose continue / wait / stop.
    IfIdle,
    /// Install beside live runs with no queue hold.
    Now,
}

/// One running run, as `packages` lists it when asking whether to install beside
/// live runs.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunningRun {
    pub id: u64,
    pub project: String,
    pub state: String,
}

/// The result of [`Engine::hold`].
#[derive(Debug)]
pub enum HoldOutcome {
    /// The install owns `id` (holding the queue unless `mode` was `Now`).
    Held {
        id: u64,
        idle: bool,
        running: Vec<RunningRun>,
    },
    /// `HoldMode::IfIdle` found runs running; no hold was taken.
    Busy { running: Vec<RunningRun> },
}

/// Why an install slot was not given: `held` names the install that occupies the
/// server's install slot (which excludes other installs, and holds the queue only
/// when taken as a queue hold) and how long its slot lasts unrenewed.
#[derive(Debug)]
pub enum HoldRefused {
    Held { holder: String, seconds_left: u64 },
    Error(&'static str),
}

impl From<&'static str> for SyncFailed {
    fn from(code: &'static str) -> Self {
        SyncFailed { code, log: None }
    }
}

/// What a held status request watches: a run's status; when `queued`, why the most
/// recent scheduler pass ([`Engine::tick`]) did not start it (`None` until a tick
/// observes a blocker); and its job's message and who had its store, each of which
/// can come while the run is already `running`.
pub type Watched = (Status, Option<WaitReason>, Option<String>, Option<Earlier>);

/// A step the record to be names, started once that is written ([`Engine::spawn`]).
struct Launch {
    dir: PathBuf,
    step: Step,
    /// A job's hold on the project's queue lock until it has started: `keys
    /// new-epoch` cannot arm in between.
    _queue: Option<fs::File>,
    /// The job was handed the armed new epoch, disarmed once it has started.
    takes_epoch: bool,
}

pub struct Engine {
    pub store: Store,
    exe: PathBuf,
    config: RwLock<Arc<Config>>,
    /// The folders the scheduler compares ([`Folders`]), for the config of the
    /// moment and the runs still running: swapped with the config, under the runs lock.
    folders: Mutex<Arc<Folders>>,
    runs: Mutex<BTreeMap<u64, Run>>,
    /// Supervisors this process started, reaped as they end.
    children: Mutex<Vec<Child>>,
    /// Active package install slot: holds the queue when `queue` is true (wait or
    /// idle mode), or tracks a continue-mode install beside live runs.
    hold: Mutex<Option<Hold>>,
    /// Why each queued run did not start on the most recent scheduler pass
    /// ([`Engine::tick`]), updated under the runs lock. Absent for runs that are
    /// not queued or have not yet been observed blocked by a tick.
    wait_reasons: Mutex<BTreeMap<u64, WaitReason>>,
    /// When the scheduler last failed to write each run's record ([`RETRY`]).
    unrecorded: Mutex<BTreeMap<u64, Instant>>,
    /// When environments were last cleaned ([`CLEAN_EVERY`]).
    cleaned: Mutex<Option<Instant>>,
    /// Held while the gate renders a review: one render at a time, so several tabs
    /// or quick reloads at the ceiling do not each start a gate.
    /// `simplify:` one render at a time; a per-run lock if two reviewers wait on
    /// each other.
    rendering: Mutex<()>,
    /// Held for the life of the process: one runner per state folder.
    _owner: fs::File,
}

/// Whether a package install's tunnel listens on the server (`reg-run packages`'
/// `-R` forward to [`REMOTE_PORT`]). The hold lives in memory, so a runner restarted
/// during an install (by `update`, a crash or a human) has none: the open tunnel
/// holds the queue instead, until it closes. On Linux, read from the IPv4 socket
/// table: a listener on the forward's 127.0.0.1 or on 0.0.0.0, port [`REMOTE_PORT`],
/// counts as open, and so does a table that cannot be read (logged once on entering
/// that state). A bind probe is not used there: some network stacks let a second
/// `SO_REUSEADDR` socket bind a listening port.
#[cfg(target_os = "linux")]
fn tunnel_open() -> bool {
    use std::sync::atomic::{AtomicBool, Ordering};
    static UNREADABLE: AtomicBool = AtomicBool::new(false);
    let table = match fs::read_to_string("/proc/net/tcp") {
        Ok(table) => {
            UNREADABLE.store(false, Ordering::Relaxed);
            table
        }
        Err(e) => {
            if !UNREADABLE.swap(true, Ordering::Relaxed) {
                eprintln!(
                    "reg-run: cannot read /proc/net/tcp ({e}): queued runs wait until it can be read, \
                     since a package install's tunnel may be open"
                );
            }
            return true;
        }
    };
    // The table prints each address as the in-memory u32, so in host byte order.
    let loopback = format!(
        "{:08X}:{REMOTE_PORT:04X}",
        u32::from_ne_bytes([127, 0, 0, 1])
    );
    let any = format!("00000000:{REMOTE_PORT:04X}");
    table.lines().skip(1).any(|line| {
        let fields: Vec<&str> = line.split_whitespace().collect();
        // `local_address` and `st`; 0A is LISTEN.
        fields.get(1).is_some_and(|a| *a == loopback || *a == any) && fields.get(3) == Some(&"0A")
    })
}

/// Elsewhere, by binding the port: anything but a free port counts as open.
#[cfg(not(target_os = "linux"))]
fn tunnel_open() -> bool {
    std::net::TcpListener::bind(("127.0.0.1", REMOTE_PORT)).is_err()
}

/// Whether `run` was gated by `gate`, the server's gate pin (DESIGN.md, "The gate
/// changed"): the same binary and version. A run gated by another is neither
/// reviewed nor approved; it is resubmitted.
#[must_use]
pub fn gated_by(run: &Run, gate: &GateBinary) -> bool {
    run.gate
        .as_ref()
        .is_some_and(|g| g.binary_sha256 == gate.sha256 && g.version == gate.version)
}

impl Engine {
    /// The runner over `config`'s state folder: its runs read back, the hooks
    /// written and each project's repository made.
    ///
    /// # Errors
    /// When the state cannot be read, a repository made, or the folders checked
    /// ([`Folders::scan`]).
    pub fn new(config: Config, exe: PathBuf) -> io::Result<Engine> {
        let store = Store::open(&config.state)?;
        let owner = store.own()?;
        repo::write_hooks(&store, &exe)?;
        for project in config.projects.keys() {
            repo::init(&store, project)?;
        }
        for dep in config.git_dependencies.keys() {
            repo::init_dependency(&store, dep)?;
        }
        let mut runs = store.load_runs()?;
        // Stored findings are served only while they still check against the run's
        // status and pinned schema ([`gate::verify`]), a mismatch and a message only
        // while they are well-formed for the status.
        for run in runs.values_mut() {
            if run
                .message
                .as_ref()
                .is_some_and(|m| !(is_message(m) && run.status.may_carry_message()))
            {
                run.message = None;
            }
            if run.findings.as_ref().is_some_and(|f| {
                !pinned_schema(&store, run).is_some_and(|s| gate::verify(f, &s, run.status))
            }) {
                run.findings = None;
            }
            if run
                .mismatch
                .as_ref()
                .is_some_and(|m| run.status != Status::GateConfigMismatch || !m.well_formed())
            {
                run.mismatch = None;
            }
        }
        let folders = Folders::scan(&config, running_folders(&runs)).map_err(io::Error::other)?;
        Ok(Engine {
            store,
            exe,
            folders: Mutex::new(Arc::new(folders)),
            config: RwLock::new(Arc::new(config)),
            runs: Mutex::new(runs),
            children: Mutex::new(Vec::new()),
            hold: Mutex::new(None),
            wait_reasons: Mutex::new(BTreeMap::new()),
            unrecorded: Mutex::new(BTreeMap::new()),
            cleaned: Mutex::new(None),
            rendering: Mutex::new(()),
            _owner: owner,
        })
    }

    #[must_use]
    pub fn config(&self) -> Arc<Config> {
        self.config
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Takes `config` in place of the running one; the state folder cannot move.
    ///
    /// # Errors
    /// Why it was not taken.
    pub fn reload(&self, config: Config) -> Result<(), String> {
        if config.state != self.store.root {
            return Err("state cannot change while the runner runs".into());
        }
        // A queued run bigger than the new budget would wait forever.
        // Checked, and the config swapped, under the runs lock, where `submit` reads it.
        let mut runs = locked(&self.runs);
        if let Some(run) = runs.values().find(|r| {
            r.status == Status::Queued
                && config.projects.contains_key(&r.project)
                && !config.budget.holds(r.cpus, r.memory)
        }) {
            return Err(format!(
                "queued run {} needs more than the new budget",
                run.id
            ));
        }
        for project in config.projects.keys() {
            repo::init(&self.store, project).map_err(|e| e.to_string())?;
        }
        // Under the runs lock, so no run starts or ends between the scan and the swap.
        let folders = Folders::scan(&config, running_folders(&runs))?;
        for dep in config.git_dependencies.keys() {
            repo::init_dependency(&self.store, dep).map_err(|e| e.to_string())?;
        }
        // A queued run of a project the config no longer has could never start: it
        // ends now, as its start would, whatever holds the queue. A record that
        // fails stops the runner: going on would keep the old config, and its gate pin,
        // while `update` reports the new one live.
        for run in runs
            .values_mut()
            .filter(|r| r.status == Status::Queued && !config.projects.contains_key(&r.project))
        {
            Self::finish(run, Status::GateConfigMismatch);
            if let Err(e) = self.store.save(run) {
                fsx::fatal(&format!("run {}: the record", run.id), &e);
            }
        }
        *locked(&self.folders) = Arc::new(folders);
        *self
            .config
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(config);
        Ok(())
    }

    /// A copy of every run, by id.
    #[must_use]
    pub fn runs(&self) -> BTreeMap<u64, Run> {
        locked(&self.runs).clone()
    }

    #[must_use]
    pub fn status(&self, id: u64) -> Option<Status> {
        locked(&self.runs).get(&id).map(|r| r.status)
    }

    /// What a held status request watches ([`Watched`]) of run `id`.
    #[must_use]
    pub fn watched(&self, id: u64) -> Option<Watched> {
        let runs = locked(&self.runs);
        let run = runs.get(&id)?;
        let reason = self.wait_reason(run);
        Some((run.status, reason, run.message.clone(), run.earlier.clone()))
    }

    /// Run `id` and, when `queued`, why the most recent scheduler pass did not start
    /// it, read from one snapshot of the run list.
    #[must_use]
    pub fn run_with_wait(&self, id: u64) -> Option<(Run, Option<WaitReason>)> {
        let runs = locked(&self.runs);
        let run = runs.get(&id)?.clone();
        let reason = self.wait_reason(&run);
        Some((run, reason))
    }

    /// Every run (in id order) with the wait reason recorded by the most recent
    /// scheduler pass when `queued`.
    #[must_use]
    pub fn runs_with_wait(&self) -> Vec<(Run, Option<WaitReason>)> {
        let runs = locked(&self.runs);
        runs.values()
            .map(|r| (r.clone(), self.wait_reason(r)))
            .collect()
    }

    /// Why the last scheduler pass did not start `run`, while it is `queued`. Called
    /// under the runs lock, so the pass cannot change between runs.
    fn wait_reason(&self, run: &Run) -> Option<WaitReason> {
        (run.status == Status::Queued)
            .then(|| locked(&self.wait_reasons).get(&run.id).cloned())
            .flatten()
    }

    /// Writes `next`, and only then takes it in `run`'s place: the run list never
    /// says more than the record.
    fn record(&self, run: &mut Run, next: Run) -> io::Result<()> {
        self.store
            .save(&next)
            .inspect_err(|e| eprintln!("reg-run: run {}: the record: {e}", next.id))?;
        *run = next;
        Ok(())
    }

    /// The scheduler's change of a run: [`Engine::record`], and only then the step
    /// it names. When the record cannot be written the run stays as it was, nothing
    /// is started, and it is left alone for [`RETRY`].
    fn apply(&self, run: &mut Run, next: Run, launch: Option<Launch>) {
        let made_store = run.cache_folder.is_none() && next.cache_folder.is_some_and(|f| f.made);
        if self.record(run, next).is_ok() {
            if let Some(launch) = launch {
                self.spawn(run, launch);
            }
            return;
        }
        locked(&self.unrecorded).insert(run.id, Instant::now());
        // Left, the retry would find a store the runner did not make (DESIGN.md,
        // "Caches"). Only an empty folder goes.
        if made_store && let Some(name) = &run.cache {
            let _ = fs::remove_dir(self.store.cache(&run.project, name));
        }
    }

    fn paused(&self, id: u64) -> bool {
        locked(&self.unrecorded)
            .get(&id)
            .is_some_and(|at| at.elapsed() < RETRY)
    }

    /// Records a run of `job` at `branch`'s commit, checked in order (DESIGN.md,
    /// "A run, start to end", 1): the branch resolves, `runner.toml` names the
    /// job, `[gate]` matches the server's files, and the pinned gate loads them
    /// (`check-config`). An unknown project or a job bigger than the whole budget
    /// is refused with no run.
    ///
    /// # Errors
    /// The refusal.
    pub fn submit(
        &self,
        project: &str,
        branch: &str,
        job: &str,
        cache: Option<&str>,
        submitter: Submitter,
    ) -> Result<(u64, Option<String>), Refused> {
        if !self.config().projects.contains_key(project) {
            return Err(Refused::UnknownProject);
        }
        if cache.is_some_and(|c| !reg_core::is_slug(c)) {
            return Err(Refused::BadCache);
        }
        let repo = self.store.repo(project);
        // Resolved once: the gate checks the commit the run records.
        let commit = repo::resolve(&repo, branch);
        // The gate's config check can take seconds, so it runs before the runs lock;
        // a reload after it is caught by the check at start.
        let checked = commit
            .as_deref()
            .and_then(|commit| self.submit_check(project, &repo, commit, job));
        let mut runs = locked(&self.runs);
        // Read under the runs lock, which `reload` holds to check the queue and swap.
        let config = self.config();
        let server = config
            .projects
            .get(project)
            .ok_or(Refused::UnknownProject)?;
        // Every run waits for a human before it runs, where the project asks, whoever submitted it.
        let approve_first = server.start_approval;
        // A queued run is in flight for `keys new-epoch`: queued under its lock.
        let _queue = self
            .store
            .project_lock(project)
            .map_err(|_| Refused::NotRecorded)?;
        let id = runs.keys().next_back().map_or(1, |last| last + 1);
        let mut run = Run::new(id, (project, job, branch), commit.clone(), submitter);
        let status = match &commit {
            None => Status::RefNotFound,
            Some(commit) => match runner_toml(&repo, commit) {
                Some(runner) if runner.jobs.contains_key(job) => {
                    let spec = &runner.jobs[job];
                    if !config.budget.holds(spec.cpus, spec.memory) {
                        return Err(Refused::OverBudget);
                    }
                    run.cpus = spec.cpus;
                    run.memory = spec.memory;
                    run.export = spec.export;
                    // The one place the name is chosen: `--cache` outlives the start.
                    let own = spec.cache_name(job);
                    run.cache_at_submit = cache.is_some_and(|c| c != own);
                    run.cache = Some(cache.unwrap_or(own).to_owned());
                    if let Some(Err(mismatch)) =
                        spec.export.then(|| gate_files(&runner, server, &config))
                    {
                        run.mismatch = mismatch.map(|m| *m);
                        Status::GateConfigMismatch
                    } else if let Some(status) = checked {
                        status
                    } else if !self.env_ready_or_building(&config, project, &runner, &repo, commit)
                    {
                        Status::EnvMissing
                    } else if approve_first {
                        Status::AwaitingStartApproval
                    } else {
                        Status::Queued
                    }
                }
                _ => Status::JobNotFound,
            },
        };
        if let Some(commit) = &commit
            && let Err(e) = repo::keep(&repo, id, commit)
        {
            eprintln!("reg-run: run {id}: keeping its commit: {e}");
            // The mismatch belongs to `gate_config_mismatch` alone.
            run.mismatch = None;
            run.set(Status::RunnerError);
        } else {
            run.set(status);
        }
        // Acknowledged only once recorded: a run the state does not hold could be
        // started, then lost with its id reused after a restart.
        self.store.save(&run).map_err(|e| {
            eprintln!("reg-run: run {id}: the record: {e}");
            Refused::NotRecorded
        })?;
        runs.insert(id, run);
        Ok((id, commit))
    }

    /// `check-config` for a submission, on the config of the moment: the status it
    /// gives when the job exports, its `[gate]` matches the server's files and the
    /// gate refuses them or fails, else `None`.
    fn submit_check(&self, project: &str, repo: &Path, commit: &str, job: &str) -> Option<Status> {
        let config = self.config();
        let server = config.projects.get(project)?;
        let runner =
            runner_toml(repo, commit).filter(|r| r.jobs.get(job).is_some_and(|j| j.export))?;
        gate_files(&runner, server, &config).ok()?;
        let (schema, _) = config.locate(server.schema.as_ref()?, "schema")?;
        let (policy, _) = config.locate(server.policy.as_ref()?, "policy")?;
        config_check(&config, &schema, &policy, Path::new("/"))
            .err()
            .map(|e| e.status(&format!("a submit to {project}")))
    }

    /// Applies `change` to run `id` and records it ([`Engine::record`]), so an
    /// answer never outruns the state.
    fn change(
        &self,
        id: u64,
        change: impl FnOnce(&mut Run) -> Result<(), &'static str>,
    ) -> Result<(), &'static str> {
        let mut runs = locked(&self.runs);
        let run = runs.get_mut(&id).ok_or("unknown_run")?;
        let mut next = run.clone();
        change(&mut next)?;
        self.record(run, next).map_err(|_| "runner_error")
    }

    /// Cancels a run that has not reached the gate's end: a queued or
    /// approval-waiting one at once, a running one by stopping its step. With
    /// `only`, an agent's cancel: only of a run `only` submitted.
    ///
    /// # Errors
    /// A fixed code: no such run, not the agent's run, past cancelling, or not
    /// recorded.
    pub fn cancel(&self, id: u64, only: Option<&Submitter>) -> Result<(), &'static str> {
        let mut stop = None;
        self.change(id, |run| {
            if only.is_some_and(|s| *s != run.submitter) {
                return Err("not_your_run");
            }
            match run.status {
                Status::Queued | Status::AwaitingStartApproval => run.set(Status::Cancelled),
                Status::Running => {
                    run.cancel_requested = true;
                    stop = self.step_dir(run);
                }
                _ => return Err("not_cancellable"),
            }
            Ok(())
        })?;
        if let Some(dir) = stop {
            backend::cancel(&dir).map_err(|_| "runner_error")?;
        }
        Ok(())
    }

    /// A human's start decision on a run awaiting it: approved, it queues;
    /// rejected, it ends `start_rejected`.
    ///
    /// # Errors
    /// A fixed code: no such run, not awaiting a start decision, or not recorded.
    pub fn decide_start(&self, id: u64, approve: bool) -> Result<(), &'static str> {
        let mut runs = locked(&self.runs);
        let run = runs.get_mut(&id).ok_or("unknown_run")?;
        if run.status != Status::AwaitingStartApproval {
            return Err("not_awaiting_start_approval");
        }
        // Queued under the project's queue lock, as a submission is.
        let _queue = self
            .store
            .project_lock(&run.project)
            .map_err(|_| "runner_error")?;
        let mut next = run.clone();
        next.set(if approve {
            Status::Queued
        } else {
            Status::StartRejected
        });
        self.record(run, next).map_err(|_| "runner_error")
    }

    /// What a human approves a start on (DESIGN.md, "A run"): the run, where its
    /// branch is now, and against the project's last commit that started (the whole
    /// tree for a first run): the diff, the paths `export-ignore` leaves out of the
    /// snapshot, and the files a changed `export-ignore` now lets in, whose contents
    /// the diff would not show.
    ///
    /// # Errors
    /// A fixed code when git cannot give any of it: the page then offers no start.
    pub fn start_review(&self, id: u64) -> Result<StartReview, &'static str> {
        let runs = self.runs();
        let run = runs.get(&id).ok_or("unknown_run")?.clone();
        let commit = run.commit.clone().ok_or("unknown_run")?;
        let repo = self.store.repo(&run.project);
        // The last to start, by when it started: ids follow submission, and an
        // older run may start after a newer one.
        let base = runs
            .values()
            .filter(|r| r.project == run.project && r.id != id)
            .filter_map(|r| Some(((r.started_at()?, r.id), r.commit.clone()?)))
            .max()
            .map(|(_, commit)| commit);
        let failed = |_| "review_failed";
        let ignored = repo::export_ignored(&repo, &commit).map_err(failed)?;
        let let_in = match &base {
            Some(base) => {
                let before = repo::export_ignored(&repo, base).map_err(failed)?;
                let now: BTreeSet<&String> = ignored.iter().collect();
                let mut files = Vec::new();
                for path in before.iter().filter(|p| !now.contains(p)) {
                    files.extend(repo::files_under(&repo, &commit, path).map_err(failed)?);
                }
                files
            }
            None => Vec::new(),
        };
        let mut diff = repo::diff(&repo, base.as_deref(), &commit).map_err(failed)?;
        for path in &let_in {
            repo::append_file(&repo, &commit, path, &mut diff).map_err(failed)?;
        }
        // Recorded once the job has the store; before that, who has it now.
        let mut cache = run.cache_use();
        if let Some(cache) = &mut cache
            && cache.earlier.is_none()
            && !run.status.is_final()
        {
            // A store that is not there will be made empty, whoever had the name.
            cache.earlier = Some(if self.store.cache(&run.project, &cache.name).exists() {
                last_use(&runs, id)
            } else {
                Earlier::NoRun {}
            });
        }
        Ok(StartReview {
            cache,
            branch_now: repo::resolve(&repo, &run.branch),
            diff,
            ignored,
            let_in,
            base,
            run,
        })
    }

    /// A copy of run `id`.
    #[must_use]
    pub fn run(&self, id: u64) -> Option<Run> {
        locked(&self.runs).get(&id).cloned()
    }

    /// The baseline of `run` (DESIGN.md, "Review"): the most recent approved
    /// release of the same job on the run's branch, else on main, else none, as
    /// its kept package and approved receipt SHA-256.
    fn baseline(&self, run: &Run) -> Option<(PathBuf, String)> {
        let runs = locked(&self.runs);
        let latest_on = |branch: &str| {
            runs.values()
                .filter(|r| {
                    r.project == run.project
                        && r.job == run.job
                        && r.branch == branch
                        && r.id != run.id
                })
                .filter_map(|r| {
                    r.approval
                        .as_ref()
                        .map(|a| (a.seq, r.id, a.receipt_sha256.clone()))
                })
                .max()
        };
        latest_on(&run.branch)
            .or_else(|| latest_on(MAIN))
            .map(|(_, id, receipt)| (self.store.run_dir(id).join(SEALED), receipt))
    }

    /// The rendered review of run `id` (`reg-export-gate review`), compared with
    /// the baseline current now. Its refusals are the runner's own errors, as fixed
    /// codes: the run stays `awaiting_review` and the page offers no approval. A
    /// run awaiting review that another gate gated is `gate_changed`; an approved
    /// run stays viewable after a gate upgrade. `view` is the page asked for: the
    /// gate prints every table's counts and that page's rows only.
    ///
    /// # Errors
    /// A fixed code.
    pub fn render(&self, id: u64, view: &View) -> Result<serde_json::Value, &'static str> {
        let run = self.run(id).ok_or("unknown_run")?;
        let sealed = run.sealed.as_ref().ok_or("not_sealed")?;
        let config = self.config();
        if run.status == Status::AwaitingReview && !gated_by(&run, &config.gate) {
            return Err("gate_changed");
        }
        let dir = self.store.run_dir(id);
        let review = dir.join(SEALED_REVIEW);
        if fs::read(&review).map(|b| sha256_hex(&b)).ok().as_ref() != Some(&sealed.review_sha256) {
            return Err("review_not_sealed");
        }
        if fs::read(&config.gate.binary)
            .map(|b| sha256_hex(&b))
            .ok()
            .as_ref()
            != Some(&config.gate.sha256)
        {
            return Err("gate_not_pinned");
        }
        let mut cmd = Command::new(&config.gate.binary);
        cmd.arg("review")
            .arg("--export")
            .arg(dir.join(SEALED))
            .arg("--receipt")
            .arg(&sealed.receipt_sha256)
            .arg("--schema")
            .arg(dir.join("pins/schema.json"))
            .arg("--flags")
            .arg(&review);
        if let Some((folder, receipt)) = self.baseline(&run) {
            cmd.arg("--baseline")
                .arg(folder)
                .arg("--baseline-receipt")
                .arg(receipt);
        }
        if view.flagged {
            cmd.arg("--flagged");
        }
        if let Some((file, table)) = view.table {
            cmd.arg("--table")
                .arg(format!("{file}:{table}"))
                .arg("--start")
                .arg(view.start.to_string());
        }
        let _one = locked(&self.rendering);
        let out = cmd
            .env_clear()
            .env("PATH", &config.path)
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .output()
            .map_err(|_| "render_failed")?;
        match out.status.code() {
            Some(0) => {}
            Some(15) => return Err("receipt_mismatch"),
            Some(10) => return Err("receipt_schema_mismatch"),
            _ => return Err("render_failed"),
        }
        let rendered: serde_json::Value =
            serde_json::from_slice(&out.stdout).map_err(|_| "render_failed")?;
        if rendered["format"] != RENDER_FORMAT
            || rendered["format_version"] != RENDER_VERSION
            || rendered["receipt"] != *sealed.receipt_sha256
        {
            return Err("render_failed");
        }
        Ok(rendered)
    }

    /// The sealed files of `run` in package order (the receipt's, then
    /// `receipt.json`), each checked: the receipt against `receipt_sha256`, every
    /// file against the receipt. The bytes returned are the bytes checked.
    fn sealed_files(
        &self,
        run: &Run,
        receipt_sha256: &str,
    ) -> Result<Vec<(String, Vec<u8>)>, String> {
        let sealed = self.store.run_dir(run.id).join(SEALED);
        let read = |name: &str| fs::read(sealed.join(name)).map_err(|e| format!("{name}: {e}"));
        let receipt_bytes = read(RECEIPT)?;
        if sha256_hex(&receipt_bytes) != receipt_sha256 {
            return Err("the sealed receipt is not the approved one".into());
        }
        let receipt: Receipt =
            serde_json::from_slice(&receipt_bytes).map_err(|e| format!("the receipt: {e}"))?;
        let mut files = Vec::new();
        for file in receipt.files {
            let bytes = read(&file.name)?;
            files.push((file.name, bytes));
        }
        files.push((RECEIPT.to_owned(), receipt_bytes));
        package::check(&files, receipt_sha256)?;
        Ok(files)
    }

    /// A reviewer approves the whole export of run `id`, named by its receipt's
    /// SHA-256 as the page showed it. The sealed files are checked first.
    ///
    /// # Errors
    /// A fixed code.
    pub fn approve(&self, id: u64, by: &str, receipt: &str) -> Result<(), &'static str> {
        let mut runs = locked(&self.runs);
        // Read under the runs lock, where `reload` swaps it: an approval and a reload
        // never interleave.
        let config = self.config();
        let seq = runs
            .values()
            .filter_map(|r| r.approval.as_ref().map(|a| a.seq))
            .max()
            .unwrap_or(0)
            + 1;
        let run = runs.get_mut(&id).ok_or("unknown_run")?;
        Self::reviewer(&config, run, by)?;
        let sealed = run.sealed.clone().ok_or("not_sealed")?;
        if run.status != Status::AwaitingReview {
            return Err("not_awaiting_review");
        }
        // The same config snapshot as the reviewer check: a reload in between
        // cannot slip a run gated by the old pin past this.
        if !gated_by(run, &config.gate) {
            return Err("gate_changed");
        }
        if receipt != sealed.receipt_sha256 {
            return Err("stale_receipt");
        }
        if let Err(e) = self.sealed_files(run, &sealed.receipt_sha256) {
            eprintln!("reg-run: run {id}: approving: {e}");
            return Err("package_mismatch");
        }
        // Recorded before it is published: the package may leave only on an
        // approval a restart keeps.
        let mut next = run.clone();
        next.approval = Some(Approval {
            by: by.to_owned(),
            at: now(),
            receipt_sha256: sealed.receipt_sha256,
            seq,
        });
        next.set(Status::Approved);
        self.record(run, next).map_err(|_| "runner_error")
    }

    /// A reviewer rejects the export of run `id`, with an optional note for the
    /// agent.
    ///
    /// # Errors
    /// A fixed code.
    pub fn reject(&self, id: u64, by: &str, note: Option<String>) -> Result<(), &'static str> {
        let config = self.config();
        self.change(id, |run| {
            Self::reviewer(&config, run, by)?;
            if run.status != Status::AwaitingReview {
                return Err("not_awaiting_review");
            }
            run.note = note;
            run.set(Status::Rejected);
            Ok(())
        })
    }

    fn reviewer(config: &Config, run: &Run, by: &str) -> Result<(), &'static str> {
        let project = config.projects.get(&run.project);
        if project.is_some_and(|p| p.reviewers.iter().any(|r| r == by)) {
            Ok(())
        } else {
            Err("not_a_reviewer")
        }
    }

    /// The release of run `id` (DESIGN.md, "Sealing" and "Release"): only once
    /// approved, built from the sealed copy, each file checked against the approved
    /// receipt on the server before it is served. Gives the package and the run's
    /// release record (its job, commit and approved receipt SHA-256), the one the
    /// release index lists.
    ///
    /// # Errors
    /// A fixed code: `not_approved`, or `package_mismatch` when the sealed bytes are
    /// not the approved ones.
    pub fn release(&self, id: u64) -> Result<(Vec<u8>, Release), &'static str> {
        let run = self.run(id).ok_or("unknown_run")?;
        let (approval, commit) = match (&run.status, &run.approval, &run.commit) {
            (Status::Approved, Some(approval), Some(commit)) => (approval.clone(), commit),
            _ => return Err("not_approved"),
        };
        let files = self
            .sealed_files(&run, &approval.receipt_sha256)
            .map_err(|e| {
                eprintln!("reg-run: run {id}: releasing: {e}");
                "package_mismatch"
            })?;
        let package = package::write(&files).map_err(|_| "package_mismatch")?;
        let release = Release {
            run: id,
            job: run.job.clone(),
            commit: commit.clone(),
            receipt_sha256: approval.receipt_sha256,
        };
        Ok((package, release))
    }

    /// Removes each run's `tmp` once its `validate` and job can no longer be
    /// running (DESIGN.md, "Retention"): what they leave there may be row-level.
    /// From the records alone, so the first pass after a restart covers jobs that
    /// ended or were lost meanwhile, and a removal that fails is tried again.
    fn clear_tmp(&self, runs: &BTreeMap<u64, Run>) {
        let over = |r: &&Run| r.status != Status::Running || r.step == Some(StepName::Gate);
        for run in runs.values().filter(|r| !r.swept).filter(over) {
            if let Err(e) = fsx::remove(&self.store.run_dir(run.id).join("tmp")) {
                eprintln!("reg-run: run {}: removing its tmp: {e}", run.id);
            }
        }
    }

    /// Retention (DESIGN.md): a run that has sat `retention_days` since its last
    /// change loses its working folders; an export still awaiting review then
    /// expires. An approved run keeps its sealed package and gate-time review; the
    /// record stays for every run. Queued and approval-waiting runs are left alone.
    fn sweep(&self, runs: &mut BTreeMap<u64, Run>, config: &Config) {
        let cutoff = now().saturating_sub(u64::from(config.retention_days) * 86_400);
        for run in runs.values_mut().filter(|r| !r.swept && !self.paused(r.id)) {
            let last = run.history.last().map_or(0, |c| c.at);
            // An expired run not yet swept is due: a removal failed.
            if (last > cutoff && run.status != Status::Expired)
                || matches!(
                    run.status,
                    Status::Queued | Status::Running | Status::AwaitingStartApproval
                )
            {
                continue;
            }
            if run.status == Status::AwaitingReview {
                let mut next = run.clone();
                next.set(Status::Expired);
                // Expired on disk before anything of it goes.
                self.apply(run, next, None);
                if run.status != Status::Expired {
                    continue;
                }
            }
            let dir = self.store.run_dir(run.id);
            let Ok(entries) = fs::read_dir(&dir) else {
                continue;
            };
            let keep: &[&str] = if run.status == Status::Approved {
                &["run.json", SEALED, SEALED_REVIEW, "pins"]
            } else if run.findings.is_some() {
                // The schema its findings are checked against at each start.
                &["run.json", "pins"]
            } else {
                &["run.json"]
            };
            // Swept only once every removal went through; a failure is tried again.
            let mut clean = true;
            for entry in entries {
                let removed = entry.and_then(|entry| {
                    if keep.iter().any(|k| entry.file_name() == **k) {
                        Ok(())
                    } else {
                        fsx::remove(&entry.path())
                    }
                });
                if let Err(e) = removed {
                    eprintln!("reg-run: run {}: retention: {e}", run.id);
                    clean = false;
                }
            }
            if clean {
                let mut next = run.clone();
                next.swept = true;
                self.apply(run, next, None);
            }
        }
    }

    /// Retention of stores and environments (DESIGN.md, "Retention"), every
    /// [`CLEAN_EVERY`], under the run list's lock as the sweep is, so no run is
    /// submitted, starts or fixes its environment meanwhile.
    ///
    /// Stores: see [`Engine::clean_stores`]. Environments: it removes a built
    /// environment that no run keeping its
    /// folders uses, that no run waiting to start needs, that is not the one main's
    /// commit needs, and that is older than the retention window. A removal that
    /// fails is tried again at the next pass.
    ///
    /// `simplify:` a config reload or a push landing between the lookups and the
    /// removals can still remove an environment that has just become needed; the
    /// worst case is a rebuild (`env_missing`, then `reg-run packages`). Take the
    /// reload lock and the repository's refs as one snapshot if the server gets
    /// several users or cleans more often.
    fn clean(&self, runs: &BTreeMap<u64, Run>, config: &Config) {
        {
            let mut cleaned = locked(&self.cleaned);
            if cleaned.is_some_and(|at| at.elapsed() < CLEAN_EVERY) {
                return;
            }
            *cleaned = Some(Instant::now());
        }
        self.clean_stores(runs, config);
        self.clean_envs(runs, config);
    }

    /// Built environments nothing needs any more ([`Engine::clean`]).
    fn clean_envs(&self, runs: &BTreeMap<u64, Run>, config: &Config) {
        // Not while a package install is active (holding the queue or syncing beside
        // live runs): the environment it builds or finds ready must still be there
        // when its run is submitted.
        if self.install_active() {
            return;
        }
        // The environments still needed. A project whose need cannot be read (a
        // waiting run's or main's runner.toml or lockfile, or main itself) keeps all
        // its environments this pass: a failed lookup never deletes one.
        let mut needed: BTreeSet<String> = runs
            .values()
            .filter(|r| !r.swept)
            .filter_map(|r| r.env.clone())
            .collect();
        let mut unsure: BTreeSet<String> = BTreeSet::new();
        let waiting = runs
            .values()
            .filter(|r| matches!(r.status, Status::Queued | Status::AwaitingStartApproval))
            .map(|r| (r.project.clone(), r.commit.clone()));
        let mains = config.projects.keys().filter_map(|p| {
            let repo = self.store.repo(p);
            match repo::resolve(&repo, MAIN) {
                Some(commit) => Some((p.clone(), Some(commit))),
                // A project with no main yet: main needs no environment.
                None if repo::branch_missing(&repo, MAIN) => None,
                None => Some((p.clone(), None)),
            }
        });
        for (project, commit) in waiting.chain(mains) {
            let has_env = config
                .projects
                .get(&project)
                .is_some_and(|p| p.environment.is_some());
            if !has_env {
                continue;
            }
            let repo = self.store.repo(&project);
            let key = commit.and_then(|commit| {
                let runner = runner_toml(&repo, &commit)?;
                env_key(config, &project, &runner, &repo, &commit).ok()?
            });
            match key {
                Some((key, _)) => {
                    needed.insert(key);
                }
                None => {
                    if unsure.insert(project.clone()) {
                        eprintln!(
                            "reg-run: retention: keeping {project}'s environments: the environment a waiting run or main needs cannot be read"
                        );
                    }
                }
            }
        }
        let cutoff = now().saturating_sub(u64::from(config.retention_days) * 86_400);
        let envs = self.store.root.join("envs");
        for entry in fs::read_dir(&envs).into_iter().flatten().flatten() {
            let Some(key) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            // One set aside by an earlier pass whose removal failed.
            if key.ends_with(GONE) {
                remove_logged(&entry.path());
                continue;
            }
            // Only a built environment: its record is written last.
            let Some(record) = fs::read(entry.path().join(ENV_RECORD))
                .ok()
                .and_then(|b| serde_json::from_slice::<EnvRecord>(&b).ok())
            else {
                continue;
            };
            if record.key != key
                || needed.contains(&key)
                || unsure.contains(&record.project)
                || record.at > cutoff
            {
                continue;
            }
            // Set aside first: a removal cut short is no longer a built
            // environment, and the next pass finishes it.
            let gone = envs.join(format!(".{key}{GONE}"));
            if let Err(e) = fs::rename(entry.path(), &gone) {
                eprintln!("reg-run: retention: environment {key}: {e}");
                continue;
            }
            remove_logged(&self.store.env_log(&key));
            remove_logged(&gone);
        }
    }

    /// A human's note for the agent on a run that failed or was rejected: any final
    /// status but `approved`. Replaces an earlier note; the empty note removes it.
    ///
    /// # Errors
    /// A fixed code: no such run, not a failed run, or not recorded.
    pub fn set_note(&self, id: u64, note: Option<String>) -> Result<(), &'static str> {
        self.change(id, |run| {
            if !run.status.is_final() || run.status == Status::Approved {
                return Err("not_failed");
            }
            run.note = note;
            Ok(())
        })
    }

    /// The approved releases of `project`, in approval order: each run, job,
    /// commit and approved receipt SHA-256. No times: an agent gets no timings.
    #[must_use]
    pub fn releases(&self, project: &str) -> Vec<Release> {
        let mut releases: Vec<(u64, Release)> = locked(&self.runs)
            .values()
            .filter(|r| r.project == project && r.status == Status::Approved)
            .filter_map(|r| {
                let approval = r.approval.as_ref()?;
                Some((
                    approval.seq,
                    Release {
                        run: r.id,
                        job: r.job.clone(),
                        commit: r.commit.clone()?,
                        receipt_sha256: approval.receipt_sha256.clone(),
                    },
                ))
            })
            .collect();
        releases.sort_by_key(|(seq, _)| *seq);
        releases.into_iter().map(|(_, r)| r).collect()
    }

    /// Whether the run's environment is built, or it needs none: a project the
    /// server config gives no environment runs without one.
    fn env_ready(
        &self,
        config: &Config,
        project: &str,
        runner: &RunnerToml,
        repo: &Path,
        commit: &str,
    ) -> bool {
        match env_key(config, project, runner, repo, commit) {
            Ok(None) => true,
            Ok(Some((key, _))) => self.store.env_ready(&key),
            Err(()) => false,
        }
    }

    /// Like [`Engine::env_ready`], also accepting an environment an active sync is
    /// currently building so a run submitted mid-sync queues and waits for it
    /// instead of ending `env_missing`.
    fn env_ready_or_building(
        &self,
        config: &Config,
        project: &str,
        runner: &RunnerToml,
        repo: &Path,
        commit: &str,
    ) -> bool {
        match env_key(config, project, runner, repo, commit) {
            Ok(None) => true,
            // Check the in-progress build BEFORE the published record on disk:
            // `build_env` renames the environment into place before `end_sync`
            // clears `building`, so this order closes the race where a sync
            // finishes between the two checks.
            Ok(Some((key, _))) => {
                self.building_env()
                    .is_some_and(|(p, k)| p == project && k == key)
                    || self.store.env_ready(&key)
            }
            Err(()) => false,
        }
    }

    /// Whether `run`'s environment is the one `building` (`(project, env_key)`) is
    /// currently syncing. Checked only while a sync is active for `run.project`.
    fn env_building_for(&self, config: &Config, run: &Run, building: &(String, String)) -> bool {
        if run.project != building.0 {
            return false;
        }
        let Some(commit) = run.commit.as_deref() else {
            return false;
        };
        let repo = self.store.repo(&run.project);
        let Some(runner) = runner_toml(&repo, commit) else {
            return false;
        };
        matches!(
            env_key(config, &run.project, &runner, &repo, commit),
            Ok(Some((key, _))) if key == building.1 && !self.store.env_ready(&key)
        )
    }

    /// The `(project, env_key)` an active install is building, if any.
    fn building_env(&self) -> Option<(String, String)> {
        let now = Instant::now();
        locked(&self.hold)
            .as_ref()
            .filter(|h| now < h.until && !h.cancelled)
            .and_then(|h| h.building.clone())
    }

    /// The built library a run uses, if its project has an environment: the
    /// variable that names it, its path under the environment, and the project's
    /// own path for it (`runner.toml`). Fixed when the run starts, so a reload
    /// while `validate` runs cannot point the job at an environment never checked.
    fn library(
        &self,
        config: &Config,
        project: &str,
        runner: &RunnerToml,
        repo: &Path,
        commit: &str,
    ) -> Option<Library> {
        let env = config.projects.get(project)?.environment.as_ref()?;
        let at = runner.environment.as_ref()?.library.clone();
        let (key, _) = env_key(config, project, runner, repo, commit).ok()??;
        let path = self.store.env_dir(&key).join("project").join(&at);
        Some(Library {
            var: env.library_var.clone(),
            path: path.to_str()?.to_owned(),
            at,
            key,
        })
    }

    /// Whether the queue is held: by a wait-mode package install, or (when no
    /// install is in memory, e.g. after a runner restart) by a package listener
    /// already open ([`tunnel_open`]). A continue-mode install (`queue == false`)
    /// does not hold the queue even while its listener is open.
    fn held(&self) -> bool {
        match locked(&self.hold)
            .as_ref()
            .filter(|h| Instant::now() < h.until)
        {
            Some(h) => h.queue,
            None => tunnel_open(),
        }
    }

    /// Whether any package install is active (holding the queue, syncing beside
    /// live runs, or an orphaned listener after a restart), for retention.
    fn install_active(&self) -> bool {
        locked(&self.hold)
            .as_ref()
            .is_some_and(|h| Instant::now() < h.until)
            || tunnel_open()
    }

    /// Currently running runs, as `reg-run packages` lists them before asking
    /// whether to install beside live runs.
    #[must_use]
    pub fn running_runs(&self) -> Vec<RunningRun> {
        running_list(&locked(&self.runs))
    }

    /// Whether the sync under the hold `id` names is to stop: the hold was
    /// released, or is gone.
    fn sync_cancelled(&self, id: u64) -> bool {
        !locked(&self.hold)
            .as_ref()
            .is_some_and(|h| h.id == id && !h.cancelled)
    }

    /// Takes the install slot for `holder`, or renews the one `id` names ([`HOLD`]
    /// from now), according to `mode`:
    /// - [`HoldMode::Wait`]: holds the queue and reports whether nothing runs.
    /// - [`HoldMode::IfIdle`]: takes the queue hold only when nothing runs; when
    ///   runs are running, returns [`HoldOutcome::Busy`] with those runs and holds
    ///   nothing.
    /// - [`HoldMode::Now`]: takes the install slot with no queue hold, so live runs
    ///   keep running and queued runs start as usual.
    ///
    /// The slot is exclusive so two installs never share the listener port.
    ///
    /// # Errors
    /// `held`, naming the install that holds the server and how long its slot lasts.
    pub fn hold(
        &self,
        id: Option<u64>,
        holder: &str,
        mode: HoldMode,
        building: Option<(String, String)>,
    ) -> Result<HoldOutcome, HoldRefused> {
        // Same lock order as `tick` and `begin_sync`: runs first, then hold.
        let runs = locked(&self.runs);
        let mut hold = locked(&self.hold);
        let now = Instant::now();
        let active = hold.as_ref().filter(|h| now < h.until);
        if let Some(h) = active
            && id != Some(h.id)
        {
            return Err(HoldRefused::Held {
                holder: h.holder.clone(),
                seconds_left: h.until.duration_since(now).as_secs(),
            });
        }
        let running = running_list(&runs);
        let idle = running.is_empty();
        if mode == HoldMode::IfIdle && !idle && active.is_none() {
            return Ok(HoldOutcome::Busy { running });
        }
        let id = match (active, id) {
            (Some(h), Some(id)) if h.id == id => id,
            _ => fsx::random_hex(8)
                .ok()
                .and_then(|hex| u64::from_str_radix(&hex, 16).ok())
                .ok_or(HoldRefused::Error("runner_error"))?,
        };
        match hold.as_mut() {
            // A renewal never shortens a sync's longer hold.
            Some(h) if h.id == id => {
                h.until = h.until.max(now + HOLD);
                if building.is_some() && !h.syncing {
                    h.building = building;
                }
            }
            _ => {
                *hold = Some(Hold {
                    id,
                    until: now + HOLD,
                    holder: holder.to_owned(),
                    queue: mode != HoldMode::Now,
                    building,
                    syncing: false,
                    cancelled: false,
                });
            }
        }
        Ok(HoldOutcome::Held { id, idle, running })
    }

    /// Releases the install slot `id` names; another install's is left alone. While a
    /// sync runs under it, the sync is stopped and the slot goes once the sync has
    /// stopped and cleaned up, excluding other installs until cleanup (and holding
    /// the queue while stopping only when the slot was taken as a queue hold).
    pub fn release_hold(&self, id: u64) {
        let mut hold = locked(&self.hold);
        let syncing = match hold.as_mut() {
            Some(h) if h.id == id => {
                h.cancelled = true;
                h.syncing
            }
            _ => return,
        };
        if !syncing {
            *hold = None;
        }
    }

    /// Starts a sync under the slot `id` names, in one step: it still lasts, no
    /// other sync runs under it, and when the slot is a queue hold (`queue`),
    /// nothing runs. Records `(project, key)` as building so a run needing it waits
    /// instead of ending `env_missing`. It then lasts the sync out.
    fn begin_sync(&self, id: u64, project: &str, key: &str) -> Result<(), &'static str> {
        // The tick's order: runs, then the hold.
        let runs = locked(&self.runs);
        let mut hold = locked(&self.hold);
        let now = Instant::now();
        let Some(h) = hold
            .as_mut()
            .filter(|h| h.id == id && now < h.until && !h.cancelled)
        else {
            return Err("not_held");
        };
        if h.syncing {
            return Err("held");
        }
        if h.queue && runs.values().any(|r| r.status == Status::Running) {
            return Err("not_idle");
        }
        h.syncing = true;
        h.building = Some((project.to_owned(), key.to_owned()));
        h.until = now + SYNC_TIMEOUT + HOLD;
        Ok(())
    }

    /// Ends the sync under the hold `id` names: clears `building` (the built
    /// environment is already renamed into place on success), a released hold goes
    /// now, else it lasts [`AFTER_SYNC`] for the laptop to close its tunnel and
    /// release it.
    fn end_sync(&self, id: u64) {
        let mut hold = locked(&self.hold);
        let cancelled = match hold.as_mut() {
            Some(h) if h.id == id => {
                h.syncing = false;
                h.building = None;
                h.until = Instant::now() + AFTER_SYNC;
                h.cancelled
            }
            _ => return,
        };
        if cancelled {
            *hold = None;
        }
    }

    /// What `reg-run packages` shows before a sync: the environment's key and
    /// whether it is built, the commit's lockfile, the project's last built
    /// lockfile, and the hosts the sync may reach.
    ///
    /// # Errors
    /// A fixed code.
    pub fn environment(&self, project: &str, branch: &str) -> Result<EnvInfo, &'static str> {
        let repo = self.store.repo(project);
        let commit = repo::resolve(&repo, branch).ok_or("ref_not_found")?;
        self.environment_at(&self.config(), project, &commit)
    }

    fn environment_at(
        &self,
        config: &Config,
        project: &str,
        commit: &str,
    ) -> Result<EnvInfo, &'static str> {
        let env = config
            .projects
            .get(project)
            .ok_or("unknown_project")?
            .environment
            .as_ref()
            .ok_or("no_environment")?;
        let repo = self.store.repo(project);
        let runner = runner_toml(&repo, commit).ok_or("job_not_found")?;
        let (key, lockfile) = env_key(config, project, &runner, &repo, commit)
            .ok()
            .flatten()
            .ok_or("env_missing")?;
        Ok(EnvInfo {
            ready: self.store.env_ready(&key),
            key,
            commit: commit.to_owned(),
            lockfile: String::from_utf8_lossy(&lockfile).into_owned(),
            library: runner.environment.ok_or("env_missing")?.library,
            previous: self.store.last_env(project).map(|r| r.lockfile),
            hosts: env.hosts.clone(),
            git_dependencies: config
                .git_dependencies
                .iter()
                .map(|(name, dep)| (name.clone(), dep.url.clone()))
                .collect(),
        })
    }

    /// Whether the runner's repository of git dependency `name` holds `commit`
    /// (DESIGN.md, "Package installs"): `packages` checks each pinned commit before
    /// the sync, which would otherwise fail deep in its fetch. The runner reads no
    /// lockfile for this: the laptop names the commit.
    ///
    /// # Errors
    /// `unknown_dependency`, or `bad_commit` for a name that is not a full commit id.
    pub fn dependency_has(&self, name: &str, commit: &str) -> Result<bool, &'static str> {
        if !self.config().git_dependencies.contains_key(name) {
            return Err("unknown_dependency");
        }
        let id = matches!(commit.len(), 40 | 64)
            && commit
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if !id {
            return Err("bad_commit");
        }
        Ok(repo::has_commit(&self.store.repo(name), commit))
    }

    /// Builds the environment the human reviewed (DESIGN.md, "Package installs",
    /// 3): `commit` and `key` as `reg-run packages` showed them, refused when the
    /// key is no longer the commit's under the running config. The sync command
    /// runs in a fresh snapshot, with `proxy` as its only way out and each git
    /// dependency read from the runner's own repository, only under the install's
    /// own slot (and with nothing running when the slot holds the queue). The slot
    /// stays until the laptop releases it (or [`AFTER_SYNC`] passes), so on a
    /// queue-holding install nothing starts while its tunnel is open; a release
    /// while the sync runs (the laptop stopped) stops it, `sync_cancelled`. The
    /// environment is made read-only, its library checked, and it takes its place by
    /// a rename, its record written last.
    ///
    /// # Errors
    /// A fixed code; the sync's own output is in `<state>/envs/<key>.log`, and
    /// its last lines come with `sync_failed`.
    pub fn sync(
        &self,
        hold: u64,
        project: &str,
        commit: &str,
        key: &str,
        proxy: &str,
    ) -> Result<String, SyncFailed> {
        // Only under the install's own slot, taken before (and idle when holding the queue).
        self.begin_sync(hold, project, key)?;
        // One config for the key and the build: a reload cannot slip between.
        let config = self.config();
        let result = self
            .environment_at(&config, project, commit)
            .map_err(SyncFailed::from)
            .and_then(|info| {
                if info.key == key {
                    self.build_env(&config, project, &info, proxy, hold)
                } else {
                    Err("stale_preview".into())
                }
            });
        self.end_sync(hold);
        result
    }

    /// The sync's environment: the config's `PATH`, `home`, `proxy` as its only
    /// way out, and each git dependency read from the runner's own repository.
    fn sync_env(
        &self,
        config: &Config,
        home: &Path,
        proxy: &str,
    ) -> io::Result<Vec<(String, String)>> {
        let mut vars = vec![
            ("PATH".to_owned(), config.path.clone()),
            ("HOME".to_owned(), utf8(home)?),
        ];
        for name in ["HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"] {
            vars.push((name.to_owned(), proxy.to_owned()));
        }
        // Per command, never global: each dependency's URL reads the runner's own
        // repository.
        vars.push((
            "GIT_CONFIG_COUNT".to_owned(),
            config.git_dependencies.len().to_string(),
        ));
        for (i, (name, dep)) in config.git_dependencies.iter().enumerate() {
            let local = utf8(&self.store.repo(name))?;
            vars.push((
                format!("GIT_CONFIG_KEY_{i}"),
                format!("url.{local}.insteadOf"),
            ));
            vars.push((format!("GIT_CONFIG_VALUE_{i}"), dep.url.clone()));
        }
        vars.extend(backend::locale());
        Ok(vars)
    }

    /// Kills what the stopped sync under the hold `id` names left outside its group
    /// ([`backend::kill_marked`]), keeping the slot while that takes.
    fn stop_left(&self, id: u64, tmp: &Path, mark: &str, first: Option<&backend::Proc>) {
        let since = first.and_then(|p| p.start.parse().ok());
        while !backend::kill_marked(tmp, mark, since, true) {
            if let Some(h) = locked(&self.hold).as_mut().filter(|h| h.id == id) {
                h.until = h.until.max(Instant::now() + HOLD);
            }
            std::thread::sleep(TICK);
        }
    }

    fn build_env(
        &self,
        config: &Config,
        project: &str,
        info: &EnvInfo,
        proxy: &str,
        hold: u64,
    ) -> Result<String, SyncFailed> {
        if info.ready {
            return Ok(info.key.clone());
        }
        let env = config
            .projects
            .get(project)
            .and_then(|p| p.environment.as_ref())
            .ok_or("no_environment")?;
        let envs = self.store.root.join("envs");
        // The hold in the name too: a quick retry never shares a dying sync's folder.
        let tmp = envs.join(format!(".{}.tmp-{}-{hold}", info.key, std::process::id()));
        // The sync's mark, as a run's step carries its folder's, and, once it is launched,
        // its first process if that could be read.
        let mark = tmp.to_string_lossy().into_owned();
        let mut launched = None;
        let mut timed_out = false;
        let log = self.store.env_log(&info.key);
        let mut log_file = None;
        let built = (|| -> io::Result<Result<(), &'static str>> {
            fsx::remove(&tmp)?;
            // A failed sync's lines are read from this handle, not the path.
            log_file = Some(fsx::create_fresh(&log)?);
            fs::create_dir_all(tmp.join("project"))?;
            fs::create_dir_all(tmp.join("home"))?;
            repo::archive(
                &self.store.repo(project),
                &info.commit,
                &tmp.join("project"),
            )?;
            // The sync runs in the snapshot: with a committed symlink on the
            // library's path it could write outside, and a committed library would
            // be built over. A project never commits its library.
            if !fsx::library_path_free(&tmp.join("project"), &info.library)? {
                return Ok(Err("library_committed"));
            }
            let mut vars = self.sync_env(config, &tmp.join("home"), proxy)?;
            vars.push((backend::MARKER.to_owned(), mark.clone()));
            let step = Step {
                argv: env.sync.clone(),
                cwd: tmp.join("project"),
                base_env: BaseEnv::Empty,
                env: vars,
                timeout: SYNC_TIMEOUT,
                stdout: Some(log.clone()),
                stderr: Some(log.clone()),
            };
            let end = backend::supervise(&step, &|| self.sync_cancelled(hold), &mut |pid| {
                launched = Some(backend::Proc::of(pid));
            })?;
            timed_out = end == End::Timeout;
            match end {
                End::Exited { code: 0 } => {}
                End::Cancelled => return Ok(Err("sync_cancelled")),
                _ => return Ok(Err("sync_failed")),
            }
            // A sync that left no library at the configured path built nothing a job
            // can use; a symlink on that path (a committed `lib -> /elsewhere`) would
            // point the environment outside its read-only snapshot.
            // simplify: symlinks inside the synced library are left as they are (rv
            // may link into its own cache); check them if a sync is seen linking
            // outside the environment, or with the container backend.
            let library = tmp.join("project").join(&info.library);
            if fsx::symlink_on_path(&tmp.join("project"), &info.library)? || !library.is_dir() {
                return Ok(Err("sync_failed"));
            }
            // A prebuilt package's system libraries (igraph needs libglpk) are the
            // server's: the sync succeeds without them and the run fails at `validate`.
            if !libraries_resolve(&library, &config.path, log_file.as_mut())? {
                return Ok(Err("sync_failed"));
            }
            fsx::read_only(&tmp.join("project"))?;
            let record = EnvRecord {
                key: info.key.clone(),
                project: project.to_owned(),
                commit: info.commit.clone(),
                lockfile: info.lockfile.clone(),
                lockfile_sha256: sha256_hex(info.lockfile.as_bytes()),
                at: now(),
            };
            fs::write(
                tmp.join(ENV_RECORD),
                serde_json::to_vec_pretty(&record).map_err(io::Error::other)?,
            )?;
            // The record says the environment is built: everything is on disk
            // before it is in place.
            fsx::sync_tree(&tmp)?;
            // A release after the sync ended still stops the environment going in place.
            if self.sync_cancelled(hold) {
                return Ok(Err("sync_cancelled"));
            }
            fs::rename(&tmp, self.store.env_dir(&info.key))?;
            fsx::sync_dir(&self.store.root.join("envs"));
            Ok(Ok(()))
        })();
        // A cancelled or timed-out sync may have left a process outside its group: it
        // goes before the folder it writes to and the install's slot do.
        if let Some(first) = &launched
            && (timed_out || self.sync_cancelled(hold))
        {
            self.stop_left(hold, &tmp, &mark, first.as_ref());
        }
        let _ = fsx::remove(&tmp);
        match built {
            Ok(Ok(())) => Ok(info.key.clone()),
            Ok(Err(code @ "sync_failed")) => Err(SyncFailed {
                code,
                log: log_file
                    .as_mut()
                    .and_then(|f| fsx::tail(f, SYNC_LOG_LINES, SYNC_LOG_BYTES).ok()),
            }),
            Ok(Err(code)) => Err(code.into()),
            Err(e) => {
                eprintln!("reg-run: {project}: the environment: {e}");
                Err("runner_error".into())
            }
        }
    }
    /// Runs the engine forever, one [`Engine::tick`] per [`TICK`].
    pub fn run_forever(&self) -> ! {
        loop {
            self.tick();
            std::thread::sleep(TICK);
        }
    }

    /// One pass: reap supervisors, move each running run on, then start what the
    /// queue allows. Real runs are serialized per project (cell-key writes, and so
    /// the caches too) and with runs whose folders it shares ([`Folders::conflict`]): a
    /// queued run waits while one of its own project, or one it shares with, runs or
    /// waits ahead of it, so a writer is never passed by later readers. A queued run
    /// that does not fit the budget holds back every later one, first in, first out.
    ///
    /// `simplify:` the pass holds the run list while it snapshots and seals; move
    /// that work off the lock if requests wait on it.
    pub fn tick(&self) {
        locked(&self.children).retain_mut(|c| matches!(c.try_wait(), Ok(None)));
        // The runs lock first: `reload` swaps the config and the folders under it, so
        // the two read here belong together.
        let mut runs = locked(&self.runs);
        let config = self.config();
        let folders = locked(&self.folders).clone();
        for id in ids(&runs, Status::Running) {
            let earlier = last_use(&runs, id);
            let Some(run) = runs.get_mut(&id).filter(|_| !self.paused(id)) else {
                continue;
            };
            let mut next = run.clone();
            let launch = self.advance(&mut next, &config, earlier);
            if (run.status, run.step, run.gate_attempts)
                != (next.status, next.step, next.gate_attempts)
            {
                self.apply(run, next, launch);
            }
        }
        self.clear_tmp(&runs);
        self.sweep(&mut runs, &config);
        self.clean(&runs, &config);
        let running = || runs.values().filter(|r| r.status == Status::Running);
        let mut cpus: u32 = running().map(|r| r.cpus).sum();
        let mut memory: u64 = running().map(|r| r.memory).sum();
        // What a queued run waits behind: each running run, by its recorded folders, and
        // each queued run ahead of it that waits, by the config's.
        let mut ahead: Vec<AheadEntry> = running()
            .map(|r| AheadEntry::of(r, run_folders(r)))
            .collect();
        // Probed only when a run waits to start.
        let held = runs.values().any(|r| r.status == Status::Queued) && self.held();
        let building = self.building_env();
        let mut reasons: BTreeMap<u64, WaitReason> = BTreeMap::new();
        let mut budget_blocked: Option<(u64, String, &'static str)> = None;
        for id in ids(&runs, Status::Queued) {
            let earlier = last_use(&runs, id);
            let Some(run) = runs.get_mut(&id) else {
                continue;
            };
            if held {
                reasons.insert(run.id, WaitReason::package_hold());
                continue;
            }
            if let Some((head_id, ref head_project, head_detail)) = budget_blocked {
                reasons.insert(
                    run.id,
                    WaitReason::queue_ahead(head_id, head_project, head_detail),
                );
                continue;
            }
            // A project the config no longer has, after a restart or a start approved
            // after the reload that removed it (the reload ends the queued ones): the
            // run ends, as its start would, holding nothing back.
            let Some(server) = config.projects.get(&run.project) else {
                if !self.paused(id) {
                    let mut next = run.clone();
                    Self::finish(&mut next, Status::GateConfigMismatch);
                    self.apply(run, next, None);
                }
                continue;
            };
            let key = (server.data.clone(), server.output.clone());
            // A run whose environment an active sync is building waits for that sync
            // (no `env_missing` race) while unrelated projects keep starting.
            if building
                .as_ref()
                .is_some_and(|b| self.env_building_for(&config, run, b))
            {
                reasons.insert(run.id, WaitReason::env_building());
                ahead.push(AheadEntry::of(run, Some(key)));
                continue;
            }
            if let Some(reason) = blocker(run, &key, &ahead, &folders) {
                reasons.insert(run.id, reason);
                ahead.push(AheadEntry::of(run, Some(key)));
                continue;
            }
            if let Some(reason) = budget_reason(run, cpus, memory, &config.budget) {
                // A run over the whole budget waits for a larger one: it holds back
                // its own project, not the queue.
                if config.budget.holds(run.cpus, run.memory) {
                    budget_blocked = Some((run.id, run.project.clone(), reason.budget_detail()));
                } else {
                    ahead.push(AheadEntry::of(run, Some(key)));
                }
                reasons.insert(run.id, reason);
                continue;
            }
            if !self.paused(id) {
                let mut next = run.clone();
                let launch = self.start(&mut next, &config, earlier);
                self.apply(run, next, launch);
            }
            match run.status {
                Status::Running => {
                    cpus += run.cpus;
                    memory += run.memory;
                    ahead.push(AheadEntry::of(run, run_folders(run)));
                }
                // Its record could not be written: later runs do not pass it.
                Status::Queued => ahead.push(AheadEntry::of(run, Some(key))),
                _ => {}
            }
        }
        *locked(&self.wait_reasons) = reasons;
    }

    fn step_dir(&self, run: &Run) -> Option<PathBuf> {
        let dir = self.store.run_dir(run.id);
        Some(match run.step? {
            StepName::Validate => dir.join("validate"),
            StepName::Job => dir.join("job"),
            StepName::Gate => dir.join(format!("gate-{}", run.gate_attempts)).join("step"),
        })
    }

    /// Ends the run; `None`, since an ended run starts no step.
    fn finish(run: &mut Run, status: Status) -> Option<Launch> {
        run.step = None;
        run.set(status);
        None
    }

    fn fail(run: &mut Run, what: &str, e: &dyn std::fmt::Display) -> Option<Launch> {
        eprintln!("reg-run: run {}: {what}: {e}", run.id);
        Self::finish(run, Status::RunnerError)
    }

    /// Names a prepared step in the run; it starts once that is recorded.
    fn launch(
        run: &mut Run,
        name: StepName,
        dir: PathBuf,
        step: io::Result<Step>,
    ) -> Option<Launch> {
        let step = match step {
            Ok(step) => step,
            Err(e) => return Self::fail(run, "preparing a step", &e),
        };
        run.step = Some(name);
        if run.status != Status::Running {
            run.set(Status::Running);
        }
        Some(Launch {
            dir,
            step,
            _queue: None,
            takes_epoch: false,
        })
    }

    /// Starts a recorded step under its supervisor. The record names it first, so
    /// a restart in between finds the step lost, never a supervisor that no record
    /// watches; one that does not start now is found lost by the next pass.
    fn spawn(&self, run: &Run, launch: Launch) {
        match backend::start(&self.exe, &launch.dir, launch.step) {
            Ok(child) => {
                locked(&self.children).push(child);
                if launch.takes_epoch {
                    self.store.clear_epoch_request(&run.project);
                }
            }
            Err(e) => eprintln!("reg-run: run {}: starting a step: {e}", run.id),
        }
    }

    /// Moves a running run on, in `run` alone: the step to start once that is
    /// recorded.
    fn advance(&self, run: &mut Run, config: &Config, earlier: Earlier) -> Option<Launch> {
        let Some(dir) = self.step_dir(run) else {
            return Self::fail(run, "running with no step", &"state");
        };
        // What a step left is stopped first, for a job however it ended (the next run
        // gets the same store), else for a lost, cancelled or timed-out step: the run
        // stays running, and so its project and budget taken, until nothing of it is
        // left. The supervisor waits for the job's process group; a process that left
        // the group (`targets`' `callr` child) is found here. After a job that ended
        // by itself, a process the runner cannot read holds nothing: the account may be
        // a human's, with an `ssh-agent` of its own.
        let end = match backend::state(&dir) {
            State::Running => {
                // A recorded cancel may not have reached the step (the runner died
                // before writing the request, or the write failed): written again.
                if run.cancel_requested {
                    backend::cancel_again(&dir);
                }
                return None;
            }
            State::Ended(end) => {
                // A cancel can come just after the step's own end.
                let stopped = run.cancel_requested || matches!(end, End::Cancelled | End::Timeout);
                if (stopped || run.step == Some(StepName::Job)) && !kill_left(&dir, stopped) {
                    return None;
                }
                end
            }
            // Then a lost gate step is run again into a fresh folder (the gate is
            // deterministic), and anything else lost is interrupted.
            State::Lost if !kill_left(&dir, true) => return None,
            State::Lost
                if run.step == Some(StepName::Gate) && run.gate_attempts < GATE_ATTEMPTS =>
            {
                return self.start_gate(run, config);
            }
            State::Lost => {
                let started = match run.step {
                    Some(StepName::Validate) | None => false,
                    Some(StepName::Job) => backend::launched(&dir),
                    Some(StepName::Gate) => true,
                };
                run.job_started = Some(started);
                if !started {
                    run.earlier = None;
                }
                return Self::finish(run, Status::Interrupted);
            }
        };
        match run.step {
            Some(StepName::Validate) => match end {
                _ if run.cancel_requested => Self::finish(run, Status::Cancelled),
                End::Exited { code: 0 } => self.start_job(run, config, earlier),
                End::Cancelled => Self::finish(run, Status::Cancelled),
                _ => Self::finish(run, Status::PipelineInvalid),
            },
            Some(StepName::Job) => {
                // The epoch the key helper used, as it reported it: a run record, never
                // released. A run that exports nothing used none.
                if run.export {
                    run.key_epoch = self.store.key_epoch(&run.project);
                }
                self.after_job(run, config, end)
            }
            Some(StepName::Gate) => self.after_gate(run, config, end),
            None => None,
        }
    }

    fn after_job(&self, run: &mut Run, config: &Config, end: End) -> Option<Launch> {
        // The admin's list as it is now: a reload while the job ran applies to it.
        let messages = config.projects.get(&run.project).map(|p| &p.messages);
        let messages = messages.unwrap_or(const { &BTreeMap::new() });
        if let End::Exited { code } = end {
            run.exit_code = Some(code);
        }
        run.message = gate::message(end, messages).map(str::to_owned);
        match gate::job_status(end, messages) {
            Some(status) => Self::finish(run, status),
            None if run.cancel_requested => Self::finish(run, Status::Cancelled),
            // Nothing to gate, seal or release.
            None if !run.export => Self::finish(run, Status::Finished),
            None => self.start_gate(run, config),
        }
    }

    fn after_gate(&self, run: &mut Run, config: &Config, end: End) -> Option<Launch> {
        match gate::status_for(end) {
            _ if run.cancel_requested => Self::finish(run, Status::Cancelled),
            // The pin moved while the gate ran. A pass under a replaced gate releases
            // nothing, and nobody has seen it, so the gate runs again.
            Status::AwaitingReview if !gated_by(run, &config.gate) => {
                if run.gate_attempts < GATE_ATTEMPTS {
                    return self.start_gate(run, config);
                }
                run.job_started = Some(true);
                Self::finish(run, Status::Interrupted)
            }
            Status::AwaitingReview => match self.seal(run, config) {
                Ok(sealed) => {
                    run.sealed = Some(sealed);
                    Self::finish(run, Status::AwaitingReview)
                }
                Err(e) => Self::fail(run, "sealing", &e),
            },
            status => {
                if let Status::GateRefused(category) = status {
                    run.findings = self.findings(run, category);
                }
                Self::finish(run, status)
            }
        }
    }

    /// A refused gate run's findings ([`gate::relay`]), from the report in the gate
    /// folder this run's gate step made new, checked against the gate version and
    /// the schema the run was pinned to.
    fn findings(&self, run: &Run, category: crate::status::Refusal) -> Option<gate::Relayed> {
        let dir = self.store.run_dir(run.id);
        let schema = pinned_schema(&self.store, run)?;
        let report = gate::report(&dir.join(format!("gate-{}", run.gate_attempts)))?;
        gate::relay(&report, &schema, &run.gate.as_ref()?.version, category)
    }

    /// Queued to running: the gate pins again (the config may have been
    /// reloaded), the snapshot, the run's folders, the gate's config check on the
    /// run's pins, then `validate`, or the job straight away when it has none.
    fn start(&self, run: &mut Run, config: &Config, earlier: Earlier) -> Option<Launch> {
        let repo = self.store.repo(&run.project);
        let commit = run.commit.clone().unwrap_or_default();
        let (Some(server), Some(runner)) = (
            config.projects.get(&run.project),
            runner_toml(&repo, &commit),
        ) else {
            return Self::finish(run, Status::GateConfigMismatch);
        };
        let Some(job) = runner.jobs.get(&run.job) else {
            return Self::finish(run, Status::JobNotFound);
        };
        run.export = job.export;
        // Only an exporting job is gated: the files it is gated under, as `[gate]`
        // pins them.
        let pins = if job.export {
            match gate_files(&runner, server, config) {
                Ok(files) => Some(files),
                Err(mismatch) => {
                    run.mismatch = mismatch.map(|m| *m);
                    return Self::finish(run, Status::GateConfigMismatch);
                }
            }
        } else {
            None
        };
        if !self.env_ready(config, &run.project, &runner, &repo, &commit) {
            return Self::finish(run, Status::EnvMissing);
        }
        let library = self.library(config, &run.project, &runner, &repo, &commit);
        run.library = library.as_ref().map(|l| (l.var.clone(), l.path.clone()));
        run.env = library.as_ref().map(|l| l.key.clone());
        run.data = match utf8(&server.data) {
            Ok(data) => Some(data),
            Err(e) => return Self::fail(run, "the data folder", &e),
        };
        // Only a project that declares it gets its output folder.
        let output = server.output.as_deref().filter(|_| runner.output);
        run.output = match output.map(utf8).transpose() {
            Ok(output) => output,
            Err(e) => return Self::fail(run, "the output folder", &e),
        };
        let dir = self.store.run_dir(run.id);
        if let (Some(files), Some(gate)) = (&pins, &runner.gate) {
            run.gate = Some(gate_record(config, gate, files));
        }
        let source = dir.join("source");
        let prepared = self.prepare(run, &dir, &commit, library.as_ref(), pins.as_ref());
        if let Err(e) = prepared {
            return Self::fail(run, "preparing the run", &e);
        }
        if pins.is_some()
            && let Err(status) = check_pins(config, &dir, run.id)
        {
            return Self::finish(run, status);
        }
        let Some(validate) = &job.validate else {
            return self.start_job(run, config, earlier);
        };
        let step = (|| -> io::Result<Step> {
            fs::create_dir(dir.join("validate"))?;
            Ok(Step {
                argv: Step::shell(validate),
                cwd: source,
                base_env: BaseEnv::Empty,
                env: base_env(config, &dir, run)?,
                timeout: job.timeout,
                stdout: Some(dir.join("validate/steps.txt")),
                stderr: Some(dir.join("validate/log")),
            })
        })();
        Self::launch(run, StepName::Validate, dir.join("validate"), step)
    }

    /// A starting run's folders: fresh scratch folders, the read-only snapshot with
    /// its library and, for an exporting run, staging, the pins and the cell keys'
    /// folder.
    fn prepare(
        &self,
        run: &Run,
        dir: &Path,
        commit: &str,
        library: Option<&Library>,
        pins: Option<&GateFiles>,
    ) -> io::Result<()> {
        let source = dir.join("source");
        let repo = self.store.repo(&run.project);
        for sub in ["source", "home", "tmp", "staging", "validate", "pins"] {
            fsx::remove(&dir.join(sub))?;
        }
        for sub in ["source", "home", "tmp"] {
            fs::create_dir(dir.join(sub))?;
        }
        if let Some([(schema, _), (policy, _)]) = pins {
            fs::create_dir(dir.join("staging"))?;
            fs::create_dir(dir.join("pins"))?;
            // The gate reads copies of the bytes that passed the pin check.
            fs::write(dir.join("pins/schema.json"), schema)?;
            fs::write(dir.join("pins/policy.json"), policy)?;
        }
        repo::archive(&repo, commit, &source)?;
        if let Some(l) = library {
            fsx::place_library(&source, &l.at, Path::new(&l.path))?;
        }
        fsx::read_only(&source)?;
        // A restart may go straight to the job, or run the gate long after:
        // the snapshot and the pins are on disk before either starts.
        fsx::sync_tree(&source)?;
        if pins.is_some() {
            fsx::sync_tree(&dir.join("pins"))?;
        }
        fsx::sync_dir(dir);
        // Only an exporting run uses the cell keys.
        if run.export {
            let keys = self.store.keys(&run.project);
            fsx::make_dirs(keys.parent().expect("the keys folder"), 0o777)?;
        }
        Ok(())
    }

    /// The run's store, made if missing, and its folder as the record keeps it.
    /// One run at a time has it: real runs of a project are serialized. A link, at
    /// its name or at the project's stores, is refused: two names would share a
    /// store, and a waiting run of one would not keep it under the other.
    fn make_cache(&self, run: &Run) -> io::Result<(PathBuf, CacheFolder)> {
        let name = run
            .cache
            .as_deref()
            .ok_or_else(|| io::Error::other("the run has no cache name"))?;
        let cache = self.store.cache(&run.project, name);
        let stores = cache.parent().expect("the project's stores");
        let is_link = |p: &Path| fs::symlink_metadata(p).is_ok_and(|m| m.is_symlink());
        if is_link(stores) {
            return Err(io::Error::other(format!(
                "{} is a link, and a project's stores are a folder of their own: to keep \
                 them on another disk, mount it there",
                stores.display()
            )));
        }
        fs::create_dir_all(stores)?;
        if is_link(&cache) {
            return Err(io::Error::other(format!(
                "{} is a link, and a store is a folder of its own: remove the link, or move \
                 the folder there",
                cache.display()
            )));
        }
        // Whether the runner made it is the store's origin (DESIGN.md, "Caches").
        let made = match fs::create_dir(&cache) {
            Ok(()) => true,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && cache.is_dir() => false,
            Err(e) => return Err(e),
        };
        let id = stores::folder_id(&cache)?
            .ok_or_else(|| io::Error::other("the store is not a folder"))?;
        let folder = CacheFolder {
            id,
            made,
            size: None,
        };
        Ok((cache, folder))
    }

    /// `earlier`: who had the run's store before it ([`last_use`]).
    fn start_job(&self, run: &mut Run, config: &Config, earlier: Earlier) -> Option<Launch> {
        let dir = self.store.run_dir(run.id);
        // Held while the request is read and the job starts: `keys new-epoch` cannot
        // arm in between.
        let queue = match self.store.project_lock(&run.project) {
            Ok(queue) => queue,
            Err(e) => return Self::fail(run, "the project's queue lock", &e),
        };
        // Recorded with the step, so a restart knows the job had the store.
        run.earlier = Some(earlier);
        let cache = self.make_cache(run).map(|(path, folder)| {
            // A folder made now is empty, whoever had the name before.
            if folder.made {
                run.earlier = Some(Earlier::NoRun {});
            }
            run.cache_folder = Some(folder);
            path
        });
        // A run that exports nothing uses no cell keys: an armed epoch waits for one that does.
        let new_epoch = run.export && self.store.epoch_requested(&run.project);
        let repo = self.store.repo(&run.project);
        let step = (|| -> io::Result<Step> {
            let runner = runner_toml(&repo, run.commit.as_deref().unwrap_or_default())
                .ok_or_else(|| io::Error::other("runner.toml is gone"))?;
            let job: &Job = runner
                .jobs
                .get(&run.job)
                .ok_or_else(|| io::Error::other("the job is gone"))?;
            // A start whose record was not written left one: no job has run in it.
            fsx::remove(&dir.join("job"))?;
            fs::create_dir(dir.join("job"))?;
            // Why the job gets no store is said where the human looks, its log.
            let cache = cache.inspect_err(|e| {
                let _ = fs::write(dir.join("job/log"), format!("reg-run: {e}\n"));
            })?;
            let data = run
                .data
                .clone()
                .ok_or_else(|| io::Error::other("the run has no data folder"))?;
            let mut env = base_env(config, &dir, run)?;
            env.extend([
                ("REG_DATA".to_owned(), data),
                ("REG_CACHE".to_owned(), utf8(&cache)?),
            ]);
            if let Some(output) = &run.output {
                env.push(("REG_OUTPUT".to_owned(), output.clone()));
            }
            if run.export {
                env.extend([
                    ("REG_EXPORT".to_owned(), utf8(&dir.join("staging"))?),
                    ("REG_KEYS".to_owned(), utf8(&self.store.keys(&run.project))?),
                ]);
            }
            // An armed new epoch goes to this run alone: disarmed once it has started.
            if new_epoch {
                env.push(("REG_NEW_EPOCH".to_owned(), "1".to_owned()));
            }
            let log = Some(dir.join("job/log"));
            Ok(Step {
                argv: Step::shell(&job.run),
                cwd: dir.join("source"),
                base_env: BaseEnv::Empty,
                env,
                timeout: job.timeout,
                stdout: log.clone(),
                stderr: log,
            })
        })();
        let launch = Self::launch(run, StepName::Job, dir.join("job"), step);
        // A job that does not start has nothing of the store.
        if launch.is_none() {
            run.earlier = None;
        }
        launch.map(|launch| Launch {
            _queue: Some(queue),
            takes_epoch: new_epoch,
            ..launch
        })
    }

    /// The gate into a fresh `gate-<n>` folder, after the binary's pin is checked: the
    /// live pin, which a run that started under another is moved to first
    /// ([`Engine::repin`]).
    fn start_gate(&self, run: &mut Run, config: &Config) -> Option<Launch> {
        let binary = match fs::read(&config.gate.binary) {
            Ok(bytes) => sha256_hex(&bytes),
            Err(e) => return Self::fail(run, "the gate binary", &e),
        };
        if binary != config.gate.sha256 {
            return Self::fail(run, "the gate binary", &"not the pinned one");
        }
        if !gated_by(run, &config.gate)
            && let Err(status) = self.repin(run, config)
        {
            // `gate_config_mismatch` carries no job message, after the job too.
            if status == Status::GateConfigMismatch {
                run.message = None;
            }
            return Self::finish(run, status);
        }
        // A run that started resolved its commit; the gate records it.
        let Some(commit) = run.commit.clone() else {
            return Self::fail(run, "the run's commit", &"unknown");
        };
        run.gate_attempts += 1;
        let dir = self.store.run_dir(run.id);
        let gate_dir = dir.join(format!("gate-{}", run.gate_attempts));
        let step = (|| -> io::Result<Step> {
            // A new folder, made here: only this gate run can have written a report
            // in it (`gate::report`).
            fsx::remove(&gate_dir)?;
            fs::create_dir(&gate_dir)?;
            fs::create_dir(gate_dir.join("step"))?;
            let log = Some(gate_dir.join("step/log"));
            Ok(Step {
                argv: gate::argv(&Check {
                    gate: &config.gate.binary,
                    staging: &dir.join("staging"),
                    output: &gate_dir.join("export"),
                    schema: &dir.join("pins/schema.json"),
                    policy: &dir.join("pins/policy.json"),
                    source: &commit,
                })?,
                cwd: gate_dir.clone(),
                base_env: BaseEnv::Empty,
                env: vec![("PATH".to_owned(), config.path.clone())],
                timeout: gate::TIMEOUT,
                stdout: log.clone(),
                stderr: log,
            })
        })();
        Self::launch(run, StepName::Gate, gate_dir.join("step"), step)
    }

    /// Records the live gate pin on a run another pin started (DESIGN.md, "The gate
    /// changed"), once `[gate]` still pins the server's files and the new gate loads
    /// the run's copies, as at a start. Else the status that ends the run.
    fn repin(&self, run: &mut Run, config: &Config) -> Result<(), Status> {
        let commit = run.commit.as_deref().unwrap_or_default();
        let (Some(server), Some(runner)) = (
            config.projects.get(&run.project),
            runner_toml(&self.store.repo(&run.project), commit),
        ) else {
            return Err(Status::GateConfigMismatch);
        };
        let files = gate_files(&runner, server, config).map_err(|mismatch| {
            run.mismatch = mismatch.map(|m| *m);
            Status::GateConfigMismatch
        })?;
        check_pins(config, &self.store.run_dir(run.id), run.id)?;
        let gate = runner.gate.as_ref().ok_or(Status::GateConfigMismatch)?;
        run.gate = Some(gate_record(config, gate, &files));
        Ok(())
    }

    /// Seals a pass (DESIGN.md, "Sealing"): the receipt's SHA-256, the receipt
    /// checked against the pins, exactly the files it lists copied and checked
    /// into `sealed/`, and the gate-time review kept beside it, all read-only.
    /// Each file's bytes are read once: the bytes hashed are the bytes kept.
    fn seal(&self, run: &Run, config: &Config) -> Result<Sealed, String> {
        let dir = self.store.run_dir(run.id);
        let gate_dir = dir.join(format!("gate-{}", run.gate_attempts));
        let export = gate_dir.join("export");
        let read = |path: &Path| fs::read(path).map_err(|e| format!("{}: {e}", path.display()));
        let receipt_bytes = read(&export.join(RECEIPT))?;
        let receipt: Receipt =
            serde_json::from_slice(&receipt_bytes).map_err(|e| format!("the receipt: {e}"))?;
        let record = run.gate.as_ref().ok_or("no gate record")?;
        if receipt.gate.version != config.gate.version
            || receipt.schema.sha256 != record.schema_sha256
            || receipt.policy.sha256 != record.policy_sha256
        {
            return Err("the receipt does not name the pinned gate, schema and policy".into());
        }
        let sealed = dir.join(SEALED);
        fsx::remove(&sealed).map_err(|e| e.to_string())?;
        fs::create_dir(&sealed).map_err(|e| e.to_string())?;
        for file in &receipt.files {
            // A name the package cannot hold would seal an export that never leaves.
            if !package::packageable(&file.name) || file.name == RECEIPT {
                return Err(format!("the receipt lists {:?}", file.name));
            }
            let bytes = read(&export.join(&file.name))?;
            if sha256_hex(&bytes) != file.sha256 {
                return Err(format!("{} is not the file the receipt lists", file.name));
            }
            fs::write(sealed.join(&file.name), &bytes).map_err(|e| e.to_string())?;
        }
        fs::write(sealed.join(RECEIPT), &receipt_bytes).map_err(|e| e.to_string())?;
        let review_bytes = read(&gate_dir.join(".diagnostics").join(REVIEW))?;
        let review = dir.join(SEALED_REVIEW);
        fsx::remove(&review).map_err(|e| e.to_string())?;
        fs::write(&review, &review_bytes).map_err(|e| e.to_string())?;
        fsx::read_only(&sealed).map_err(|e| e.to_string())?;
        fsx::read_only(&review).map_err(|e| e.to_string())?;
        // On disk before the run records the seal.
        fsx::sync_tree(&sealed)
            .and_then(|()| fsx::sync_tree(&review))
            .map_err(|e| e.to_string())?;
        fsx::sync_dir(&dir);
        Ok(Sealed {
            receipt_sha256: sha256_hex(&receipt_bytes),
            review_sha256: sha256_hex(&review_bytes),
        })
    }
}

/// The gate's review file name.
const REVIEW: &str = "export_gate_review.json";
/// The sealed gate-time review, beside `sealed/`, never in it.
const SEALED_REVIEW: &str = "gate-review.json";
/// The sealed export: the package, once approved.
const SEALED: &str = "sealed";
/// The rendered review's format (`reg_export_gate/DESIGN.md`, "The rendered review").
const RENDER_FORMAT: &str = "reg-export-gate/review-render";
const RENDER_VERSION: u64 = 3;

/// One view of the rendered review: flagged rows only or all, and the open table
/// (its file's and its own place, 0-based) from row `start` of its page order.
#[derive(Clone, Copy, Debug, Default)]
pub struct View {
    pub flagged: bool,
    pub table: Option<(usize, usize)>,
    pub start: usize,
}

/// The commit's `runner.toml`, if it has a valid one.
fn runner_toml(repo: &Path, commit: &str) -> Option<RunnerToml> {
    let bytes = repo::show(repo, commit, RUNNER_TOML)?;
    RunnerToml::parse(std::str::from_utf8(&bytes).ok()?).ok()
}

/// The server's schema and policy bytes, each with its source, if they are the files
/// `[gate]` names: for an exporting job, which `gate_config_mismatch` ends without
/// them. `Err(None)` when `runner.toml` has no `[gate]`; a server file the config
/// does not give is `unreadable`, as a missing one is.
fn gate_files(
    runner: &RunnerToml,
    server: &crate::config::Project,
    config: &Config,
) -> Result<GateFiles, Option<Box<Mismatch>>> {
    let gate = runner.gate.as_ref().ok_or(None)?;
    let one = |file: Option<&GateFile>, pin: &Pin, kind: &str| {
        let (bytes, source) = file.map_or((None, Source::Path), |f| config.read_gate_file(f, kind));
        pinned(bytes, source, pin, kind).map(|bytes| (bytes, source))
    };
    Ok([
        one(server.schema.as_ref(), &gate.schema, "schema")?,
        one(server.policy.as_ref(), &gate.policy, "policy")?,
    ])
}

/// The schema and policy bytes a run is gated under, each with its source.
type GateFiles = [(Vec<u8>, Source); 2];

/// The record of a run gated under the live pin and `files`, which passed `[gate]`.
fn gate_record(config: &Config, gate: &GateSpec, files: &GateFiles) -> GateRecord {
    let [(schema, schema_source), (policy, policy_source)] = files;
    GateRecord {
        version: config.gate.version.clone(),
        binary_sha256: config.gate.sha256.clone(),
        schema_sha256: sha256_hex(schema),
        policy_sha256: sha256_hex(policy),
        schema: Some(FileUsed::of(*schema_source, &gate.schema)),
        policy: Some(FileUsed::of(*policy_source, &gate.policy)),
    }
}

/// [`config_check`] on the run's own copies, which its gate reads: the status a
/// failure ends the run with.
fn check_pins(config: &Config, dir: &Path, id: u64) -> Result<(), Status> {
    let pins = dir.join("pins");
    config_check(
        config,
        &pins.join("schema.json"),
        &pins.join("policy.json"),
        dir,
    )
    .map_err(|e| e.status(&format!("run {id}")))
}

/// Why the gate's config check did not pass.
enum ConfigCheck {
    /// The gate does not load the files (`check-config` exit 10).
    Refused,
    /// The runner's own failure: the binary is not the pinned one, or the check
    /// timed out or ended any other way.
    Failed(String),
}

impl ConfigCheck {
    /// The run status, with a runner failure logged for `what`.
    fn status(self, what: &str) -> Status {
        match self {
            ConfigCheck::Refused => Status::GateConfigMismatch,
            ConfigCheck::Failed(e) => {
                eprintln!("reg-run: {what}: the gate's config check: {e}");
                Status::RunnerError
            }
        }
    }
}

/// `reg-export-gate check-config` on `schema` and `policy` (DESIGN.md, "A run,
/// start to end"): the binary checked against the pin first, as before every
/// gate call, then run in the scrubbed environment under its time limit.
fn config_check(
    config: &Config,
    schema: &Path,
    policy: &Path,
    cwd: &Path,
) -> Result<(), ConfigCheck> {
    let binary = fs::read(&config.gate.binary).map_err(|e| ConfigCheck::Failed(e.to_string()))?;
    if sha256_hex(&binary) != config.gate.sha256 {
        return Err(ConfigCheck::Failed(
            "the gate binary is not the pinned one".into(),
        ));
    }
    let null = Some(PathBuf::from("/dev/null"));
    let step = Step {
        argv: gate::config_argv(&config.gate.binary, schema, policy)
            .map_err(|e| ConfigCheck::Failed(e.to_string()))?,
        cwd: cwd.to_owned(),
        base_env: BaseEnv::Empty,
        env: vec![("PATH".to_owned(), config.path.clone())],
        timeout: gate::CONFIG_TIMEOUT,
        stdout: null.clone(),
        stderr: null,
    };
    match backend::supervise(&step, &|| false, &mut |_| {}) {
        Ok(End::Exited { code: 0 }) => Ok(()),
        Ok(End::Exited { code: 10 }) => Err(ConfigCheck::Refused),
        Ok(end) => Err(ConfigCheck::Failed(format!("{end:?}"))),
        Err(e) => Err(ConfigCheck::Failed(e.to_string())),
    }
}

/// The scrubbed environment of a run's `validate` and job (DESIGN.md, "The
/// process backend has no isolation"): the config's `PATH`, the runner's locale,
/// `HOME` and `TMPDIR` in the run's scratch folders, `REG_CPUS` (the job's `cpus`), `REG_MODE=real` (unset is
/// mock, so only the runner makes a run real), and the run's library variable.
fn base_env(config: &Config, dir: &Path, run: &Run) -> io::Result<Vec<(String, String)>> {
    let mut env = vec![
        ("PATH".to_owned(), config.path.clone()),
        ("HOME".to_owned(), utf8(&dir.join("home"))?),
        ("TMPDIR".to_owned(), utf8(&dir.join("tmp"))?),
        ("REG_MODE".to_owned(), "real".to_owned()),
        ("REG_CPUS".to_owned(), run.cpus.to_string()),
    ];
    env.extend(run.library.clone());
    env.extend(backend::locale());
    Ok(env)
}

/// An approved release, as the agent API lists it.
#[derive(Clone, Debug, serde::Serialize, utoipa::ToSchema)]
pub struct Release {
    pub run: u64,
    pub job: String,
    pub commit: String,
    pub receipt_sha256: String,
}

/// An environment as `reg-run packages` sees it ([`Engine::environment`]).
#[derive(Debug, serde::Serialize)]
pub struct EnvInfo {
    pub key: String,
    pub ready: bool,
    pub commit: String,
    pub lockfile: String,
    /// The library folder's path in the project (`runner.toml`).
    pub library: String,
    pub previous: Option<String>,
    pub hosts: Vec<String>,
    /// The server config's git dependencies: the runner's repository name, and the
    /// URL the sync reads from it.
    pub git_dependencies: BTreeMap<String, String>,
}

/// The environment's key for a commit (DESIGN.md, "Projects declare environment
/// and jobs"): the platform, the toolchain, the sync command, the library path
/// and the lockfile's SHA-256, with the lockfile's bytes. `Ok(None)` when the
/// server gives the project no environment; `Err` when it does and the commit
/// names no readable lockfile.
fn env_key(
    config: &Config,
    project: &str,
    runner: &RunnerToml,
    repo: &Path,
    commit: &str,
) -> Result<Option<(String, Vec<u8>)>, ()> {
    let Some(env) = config
        .projects
        .get(project)
        .and_then(|p| p.environment.as_ref())
    else {
        return Ok(None);
    };
    let lockfile = runner.environment.as_ref().ok_or(())?;
    let bytes = repo::show(repo, commit, &lockfile.lockfile).ok_or(())?;
    let material = [
        project.to_owned(),
        std::env::consts::OS.to_owned(),
        std::env::consts::ARCH.to_owned(),
        env.toolchain.clone(),
        env.sync.join("\u{1f}"),
        lockfile.library.clone(),
        sha256_hex(&bytes),
    ]
    .join("\0");
    Ok(Some((sha256_hex(material), bytes)))
}

/// What the start-approval page shows ([`Engine::start_review`]).
pub struct StartReview {
    /// The run's store and who had it last.
    pub cache: Option<CacheUse>,
    pub run: Run,
    /// The branch's commit now: `None` when it is gone.
    pub branch_now: Option<String>,
    /// The commit the diff starts from: the project's last that ran.
    pub base: Option<String>,
    pub diff: repo::Diff,
    pub ignored: Vec<String>,
    /// Files that ran under `export-ignore` at the base and run now: their whole
    /// contents are in the diff.
    pub let_in: Vec<String>,
}

/// A run's built library ([`Engine::library`]).
struct Library {
    /// The variable that names it (`library_var`) and its path under the
    /// environment.
    var: String,
    path: String,
    /// The project's own path for it, in the snapshot.
    at: String,
    /// The environment's key.
    key: String,
}

/// Removes `path` for retention; a failure is logged, and the next pass tries again.
fn remove_logged(path: &Path) {
    if let Err(e) = fsx::remove(path) {
        eprintln!("reg-run: retention: {}: {e}", path.display());
    }
}

/// Whether the loader finds every system library the shared objects under
/// `library` need. `ldd` runs under `R CMD`, with R's own loader path (`libR.so`
/// of a Posit or rig build is found only there). When one is missing, each goes
/// to `log` once, with the first object that needs it, for the human who ran the
/// sync: a missing library (`=> not found`) or a symbol version the server's is
/// too old for (`version ... not found`). A file `ldd` does not take (not an ELF
/// object) is no error.
fn libraries_resolve(library: &Path, path: &str, log: Option<&mut fs::File>) -> io::Result<bool> {
    // simplify: symlinked files and folders in the library are not followed (rv
    // copies packages in); follow them if a sync is seen linking packages in.
    fn objects(dir: &Path, found: &mut Vec<PathBuf>) -> io::Result<()> {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            let path = entry.path();
            if kind.is_dir() {
                objects(&path, found)?;
            } else if kind.is_file() && path.extension().is_some_and(|e| e == "so") {
                found.push(path);
            }
        }
        Ok(())
    }
    let mut files = Vec::new();
    objects(library, &mut files)?;
    files.sort();
    // Missing library → (first object needing it, how many need it).
    let mut missing: BTreeMap<String, (String, usize)> = BTreeMap::new();
    for file in files {
        let out = Command::new("R")
            .args(["CMD", "ldd"])
            .arg(&file)
            .env_clear()
            .env("PATH", path)
            .stdin(Stdio::null())
            .output()
            .map_err(|e| io::Error::new(e.kind(), format!("R CMD ldd: {e}")))?;
        let needed_by = file
            .strip_prefix(library)
            .unwrap_or(&file)
            .display()
            .to_string();
        let text = [out.stdout, out.stderr].concat();
        for line in String::from_utf8_lossy(&text).lines() {
            if let Some(name) = unresolved(line) {
                missing
                    .entry(name)
                    .and_modify(|(_, n)| *n += 1)
                    .or_insert((needed_by.clone(), 1));
            }
        }
    }
    if missing.is_empty() {
        return Ok(true);
    }
    if let Some(f) = log {
        use io::{Seek as _, Write as _};
        f.seek(io::SeekFrom::End(0))?;
        writeln!(
            f,
            "reg-run: system libraries missing on this server; install them and run packages again:"
        )?;
        for (name, (first, n)) in &missing {
            let more = if *n > 1 {
                format!(" and {} more", n - 1)
            } else {
                String::new()
            };
            writeln!(f, "  {name} (needed by {first}{more})")?;
        }
    }
    Ok(false)
}

/// The library an `ldd` line says the loader cannot find: `libglpk.so.40` from
/// its `=> not found` line, or, from a line saying a symbol version of
/// `/lib/libc.so.6` is `not found (required by ...)`, that library and version.
fn unresolved(line: &str) -> Option<String> {
    if let Some((name, rest)) = line.split_once("=>") {
        return (rest.trim() == "not found").then(|| name.trim().to_owned());
    }
    let (head, _) = line.split_once(" not found (required by")?;
    let (head, version) = head.rsplit_once(": version ")?;
    let lib = head.rsplit_once(": ").map_or(head, |(_, lib)| lib);
    Some(format!("{} version {version}", lib.trim()))
}

/// [`backend::kill_left`], and once nothing is left, a line in the step's log on how
/// many processes it stopped.
fn kill_left(dir: &Path, unread_holds: bool) -> bool {
    if !backend::kill_left(dir, unread_holds) {
        return false;
    }
    let stopped = backend::take_stopped(dir);
    if stopped > 0 {
        use std::io::Write as _;
        let said = fs::OpenOptions::new()
            .append(true)
            .open(dir.join("log"))
            .and_then(|mut log| {
                writeln!(log, "reg-run: stopped {stopped} process(es) left running")
            });
        if let Err(e) = said {
            eprintln!("reg-run: step {}: its log: {e}", dir.display());
        }
    }
    true
}

/// The ids of the runs in `status`, in order.
fn ids(runs: &BTreeMap<u64, Run>, status: Status) -> Vec<u64> {
    let with = runs.values().filter(|r| r.status == status);
    with.map(|r| r.id).collect()
}

/// Who had the store of run `id` before it: of the other runs of its project that
/// used a cache of that name, the last to start.
fn last_use(runs: &BTreeMap<u64, Run>, id: u64) -> Earlier {
    let last = runs.get(&id).and_then(|run| {
        runs.values()
            .filter(|r| r.id != id && r.earlier.is_some())
            .filter(|r| r.project == run.project && r.cache == run.cache)
            .max_by_key(|r| (r.started_at(), r.id))
    });
    last.map_or(Earlier::NoRun {}, |r| Earlier::Run {
        branch: r.branch.clone(),
        run: r.id,
    })
}

/// One run ahead of a queued run in the scheduler's pass (either running, or an
/// earlier queued run that is waiting).
struct AheadEntry {
    id: u64,
    project: String,
    status: Status,
    cache: String,
    export: bool,
    folders: Option<Key>,
}

impl AheadEntry {
    fn of(run: &Run, folders: Option<Key>) -> AheadEntry {
        AheadEntry {
            id: run.id,
            project: run.project.clone(),
            status: run.status,
            cache: run.cache.clone().unwrap_or_else(|| run.job.clone()),
            export: run.export,
            folders,
        }
    }
}

/// The first entry in `ahead` that serializes `run` (same project, or overlapping
/// folders), as a [`WaitReason`], used by [`Engine::tick`].
fn blocker(run: &Run, key: &Key, ahead: &[AheadEntry], folders: &Folders) -> Option<WaitReason> {
    let run_cache = run.cache.as_deref().unwrap_or(&run.job);
    for other in ahead {
        if other.project == run.project {
            let detail = if other.status == Status::Queued {
                "earlier_run"
            } else {
                let same_cache = other.cache == run_cache;
                let key_store = run.export && other.export;
                match (same_cache, key_store) {
                    (true, true) => "cache_and_key_store",
                    (false, true) => "key_store",
                    (true, false) => "cache",
                    (false, false) => "earlier_run",
                }
            };
            return Some(WaitReason::same_project(
                other.id,
                &other.project,
                other.status,
                detail,
            ));
        }
        let overlap = match &other.folders {
            Some(b) => folders.conflict_detail(key, b),
            // A running run with no recorded folders shares with all.
            None => Some(crate::folders::FolderOverlap {
                detail: "unknown_folders",
                folder: None,
            }),
        };
        if let Some(overlap) = overlap {
            return Some(WaitReason::folder_overlap(
                other.id,
                &other.project,
                other.status,
                overlap.detail,
                overlap.folder,
            ));
        }
    }
    None
}

/// Whether `run` exceeds the remaining CPU and/or memory budget, used by
/// [`Engine::tick`].
fn budget_reason(
    run: &Run,
    cpus: u32,
    memory: u64,
    budget: &crate::config::Budget,
) -> Option<WaitReason> {
    let cpu_over = cpus + run.cpus > budget.cpus;
    let mem_over = memory + run.memory > budget.memory;
    if !cpu_over && !mem_over {
        return None;
    }
    Some(WaitReason::budget(
        cpu_over.then_some((run.cpus, cpus, budget.cpus)),
        mem_over.then_some((run.memory, memory, budget.memory)),
    ))
}

/// The currently running runs, in id order, with each run's live state.
fn running_list(runs: &BTreeMap<u64, Run>) -> Vec<RunningRun> {
    runs.values()
        .filter(|r| r.status == Status::Running)
        .map(|r| {
            let base = match r.step {
                Some(StepName::Validate) => "running (validate)",
                Some(StepName::Job) => "running (job)",
                Some(StepName::Gate) => "running (gate)",
                None => "running",
            };
            let state = if r.cancel_requested {
                format!("{base}, cancelling")
            } else {
                base.to_owned()
            };
            RunningRun {
                id: r.id,
                project: r.project.clone(),
                state,
            }
        })
        .collect()
}

/// The run's pinned schema, if its bytes are still the ones its gate record names.
fn pinned_schema(store: &Store, run: &Run) -> Option<Vec<u8>> {
    let schema = fs::read(store.run_dir(run.id).join("pins/schema.json")).ok()?;
    (sha256_hex(&schema) == run.gate.as_ref()?.schema_sha256).then_some(schema)
}
