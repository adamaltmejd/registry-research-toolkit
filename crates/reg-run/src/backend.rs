//! The process backend (DESIGN.md, "Two execution backends"): a job as a process
//! group of its own, a timeout, and an end only once no process of the group is left.
//! It has no isolation: start approval is the real guard on it.
//!
//! On the server each step runs under a supervisor, `reg-run supervise <step dir>`,
//! which outlives the runner. The step folder holds the files they share:
//! `spec.json` (the [`Step`], from the runner), `supervisor.json` (the
//! supervisor's [`Proc`], from the runner), `job.json` (the job's, from the
//! supervisor), `cancel` (the runner's request) and `exit.json` (the [`End`],
//! written last, through a rename).

use std::fs::File;
use std::io;
use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;
use serde::{Deserialize, Serialize};

use crate::fsx::write_atomic;

/// After `TERM` to the group, how long until `KILL`.
const GRACE: Duration = Duration::from_secs(5);
/// How often the supervisor looks at the group.
const TICK: Duration = Duration::from_millis(50);

const SPEC: &str = "spec.json";
const SUPERVISOR: &str = "supervisor.json";
const JOB: &str = "job.json";
const CANCEL: &str = "cancel";
const EXIT: &str = "exit.json";

/// The environment a step starts from, before [`Step::env`] is set over it.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BaseEnv {
    /// Nothing: the server's scrubbed environment.
    Empty,
    /// The caller's, less every `RRT_*` variable and the ssh agent's socket
    /// (`reg-run local`).
    Caller,
}

/// One command of a run: `validate`, the job or the gate.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Step {
    /// The program and its arguments.
    pub argv: Vec<String>,
    pub cwd: PathBuf,
    pub base_env: BaseEnv,
    pub env: Vec<(String, String)>,
    pub timeout: Duration,
    /// The file stdout goes to, or the caller's stdout.
    pub stdout: Option<PathBuf>,
    /// The file stderr goes to (the same file as stdout is shared), or the
    /// caller's stderr.
    pub stderr: Option<PathBuf>,
}

impl Step {
    /// The argument vector for a shell command line, run by `/bin/sh -c`.
    #[must_use]
    pub fn shell(command: &str) -> Vec<String> {
        vec!["/bin/sh".into(), "-c".into(), command.into()]
    }
}

/// How a step ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "end", rename_all = "snake_case", deny_unknown_fields)]
pub enum End {
    /// The group's leader exited with this code (0 is success).
    Exited {
        code: i32,
    },
    /// The leader was killed by a signal the supervisor did not send.
    Signalled {
        signal: i32,
    },
    Timeout,
    Cancelled,
}

/// A process, by its id and its start time, since ids are reused.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proc {
    pub pid: u32,
    pub start: String,
}

impl Proc {
    fn of(pid: u32) -> Option<Proc> {
        start_time(pid).map(|start| Proc { pid, start })
    }

    /// Whether this process still runs: its id names a live process (not a
    /// zombie) that started when this one did.
    #[must_use]
    pub fn alive(&self) -> bool {
        start_time(self.pid).as_ref() == Some(&self.start)
    }
}

/// A live process's start time, as the system gives it; `None` for a zombie or
/// no process.
#[cfg(target_os = "linux")]
fn start_time(pid: u32) -> Option<String> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // After the command name in parentheses: the state, then field 22 of
    // proc(5), the start time, 19 fields on.
    let fields: Vec<&str> = stat.get(stat.rfind(')')? + 2..)?.split(' ').collect();
    (*fields.first()? != "Z").then(|| fields.get(19).map(|s| (*s).to_owned()))?
}

#[cfg(not(target_os = "linux"))]
fn start_time(pid: u32) -> Option<String> {
    let out = Command::new("ps")
        .args(["-o", "stat=,lstart=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    let text = String::from_utf8(out.stdout).ok()?;
    let (stat, start) = text.trim().split_once(' ')?;
    (!stat.starts_with('Z')).then(|| start.trim().to_owned())
}

fn json_file<T: Serialize>(path: &Path, value: &T) -> io::Result<()> {
    write_atomic(
        path,
        &serde_json::to_vec_pretty(value).map_err(io::Error::other)?,
        0o666,
    )
}

fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Option<T> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

/// Runs `step` to its end: the command in its own process group, `TERM` to the
/// group at the timeout or on `cancelled()`, `KILL` after [`GRACE`], and the end
/// only once no process of the group is left, so nothing it started still writes.
/// `started` gets the leader's process id.
///
/// # Errors
/// When the command or an output file cannot be started or opened.
///
/// # Panics
/// When the leader's pid does not fit an `i32`, which a pid always does.
pub fn supervise(
    step: &Step,
    cancelled: &dyn Fn() -> bool,
    started: &mut dyn FnMut(u32),
) -> io::Result<End> {
    let (program, args) = step
        .argv
        .split_first()
        .ok_or_else(|| io::Error::other("an empty command"))?;
    let mut cmd = Command::new(program);
    cmd.args(args)
        .current_dir(&step.cwd)
        .process_group(0)
        .stdin(Stdio::null());
    match step.base_env {
        BaseEnv::Empty => {
            cmd.env_clear();
        }
        BaseEnv::Caller => {
            for (key, _) in std::env::vars_os() {
                if key.to_str().is_some_and(|k| k.starts_with("RRT_")) {
                    cmd.env_remove(key);
                }
            }
            cmd.env_remove("SSH_AUTH_SOCK");
        }
    }
    cmd.envs(step.env.iter().map(|(k, v)| (k, v)));
    let stdout = step.stdout.as_deref().map(File::create).transpose()?;
    if let Some(path) = &step.stderr {
        let file = match &stdout {
            Some(out) if step.stdout.as_deref() == Some(path) => out.try_clone()?,
            _ => File::create(path)?,
        };
        cmd.stderr(file);
    }
    if let Some(file) = stdout {
        cmd.stdout(file);
    }
    let deadline = Instant::now()
        .checked_add(step.timeout)
        .ok_or_else(|| io::Error::other("the timeout is too long"))?;
    let mut child = cmd.spawn()?;
    started(child.id());
    // `process_group(0)`: the group's id is the leader's pid.
    let group = Pid::from_raw(i32::try_from(child.id()).expect("a pid fits an i32"));
    let mut leader = None;
    let mut stopping: Option<End> = None;
    let mut kill_at = None;
    let mut give_up_at = None;
    loop {
        if leader.is_none() {
            leader = child.try_wait()?;
        }
        // Signal 0 to the group: an error once no process of it is left.
        if leader.is_some() && killpg(group, None).is_err() {
            break;
        }
        let now = Instant::now();
        if stopping.is_none() {
            stopping = if cancelled() {
                Some(End::Cancelled)
            } else if now >= deadline {
                Some(End::Timeout)
            } else {
                None
            };
            if stopping.is_some() {
                let _ = killpg(group, Signal::SIGTERM);
                kill_at = Some(now + GRACE);
            }
        } else if kill_at.is_some_and(|at| now >= at) {
            let _ = killpg(group, Signal::SIGKILL);
            kill_at = None;
            give_up_at = Some(now + GRACE);
        } else if give_up_at.is_some_and(|at| now >= at) {
            // Still there after KILL: only zombies an init that does not reap
            // leaves behind, which can no longer write.
            break;
        }
        std::thread::sleep(TICK);
    }
    if let Some(end) = stopping {
        return Ok(end);
    }
    let status = leader.expect("the leader has exited");
    Ok(match (status.code(), status.signal()) {
        (Some(code), _) => End::Exited { code },
        (None, Some(signal)) => End::Signalled { signal },
        (None, None) => unreachable!("an exit status has a code or a signal"),
    })
}

/// Starts `step` under a supervisor, `exe supervise <dir>`, in a process group of
/// its own so it outlives the runner. The step carries [`MARKER`] for
/// [`kill_lost`]. `dir` must exist and be empty. The caller
/// reaps the returned child; after a restart the supervisor is no one's child and
/// [`state`] watches it by its [`Proc`].
///
/// # Errors
/// When the step folder cannot be written or the supervisor cannot start.
pub fn start(exe: &Path, dir: &Path, mut step: Step) -> io::Result<Child> {
    step.env
        .push((MARKER.to_owned(), dir.to_string_lossy().into_owned()));
    json_file(&dir.join(SPEC), &step)?;
    let child = Command::new(exe)
        .arg("supervise")
        .arg(dir)
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    // A supervisor gone before its start time is read has written its end, or
    // [`state`] finds it lost.
    let proc = Proc::of(child.id()).unwrap_or(Proc {
        pid: child.id(),
        start: String::new(),
    });
    json_file(&dir.join(SUPERVISOR), &proc)?;
    Ok(child)
}

/// The supervisor's side of [`start`]: runs the step in `dir` and writes its end.
///
/// # Errors
/// When the spec cannot be read, or the end cannot be written.
pub fn run_supervisor(dir: &Path) -> io::Result<()> {
    let step: Step = read_json(&dir.join(SPEC)).ok_or_else(|| io::Error::other("no spec"))?;
    let cancel = dir.join(CANCEL);
    let job = dir.join(JOB);
    let end = supervise(&step, &|| cancel.exists(), &mut |pid| {
        if let Some(proc) = Proc::of(pid) {
            let _ = json_file(&job, &proc);
        }
    })
    // A step that cannot start is the job's to fix, like a failed command.
    .unwrap_or(End::Exited { code: 127 });
    json_file(&dir.join(EXIT), &end)
}

/// Where a supervised step is.
#[derive(Debug, PartialEq, Eq)]
pub enum State {
    Ended(End),
    Running,
    /// No end and no supervisor: it died, or the machine restarted.
    Lost,
}

/// The state of the step in `dir`.
#[must_use]
pub fn state(dir: &Path) -> State {
    if let Some(end) = read_json(&dir.join(EXIT)) {
        return State::Ended(end);
    }
    let supervisor: Option<Proc> = read_json(&dir.join(SUPERVISOR));
    if supervisor.is_some_and(|p| p.alive()) {
        return State::Running;
    }
    // The supervisor may have written its end just before it exited.
    read_json(&dir.join(EXIT)).map_or(State::Lost, State::Ended)
}

/// Asks the supervisor in `dir` to stop its step (`TERM`, then `KILL`).
///
/// # Errors
/// When the request cannot be written.
pub fn cancel(dir: &Path) -> io::Result<()> {
    std::fs::write(dir.join(CANCEL), b"")
}

/// The environment variable every process of a launched step carries, set to the
/// step's folder: unique to each attempt and each state folder, and inherited by
/// whatever the step starts, so what a lost step left behind is found by it.
const MARKER: &str = "REG_RUN_STEP";

/// Kills what is left of a lost step, and says whether nothing of it is left.
///
/// On Linux: every process of the runner's own account whose environment holds the
/// step's [`MARKER`] entry, whatever its process group (a job's background worker
/// outlives its shell). A process of the account that cannot be told apart is
/// named in the log and counts as left. After a reboot no process carries the
/// marker. A job that clears its environment for a child escapes this; the
/// container backend is the stronger plan (DESIGN.md).
#[cfg(target_os = "linux")]
#[must_use]
pub fn kill_lost(dir: &Path) -> bool {
    use std::os::unix::fs::MetadataExt as _;

    if before_boot(dir) {
        return true;
    }
    // A process that started before the step cannot hold its marker.
    let step_start =
        read_json::<Proc>(&dir.join(SUPERVISOR)).and_then(|p| p.start.parse::<u64>().ok());
    // As [`start`] sets it.
    let entry = format!("{MARKER}={}", dir.to_string_lossy()).into_bytes();
    let me = nix::unistd::getuid().as_raw();
    let procs = match std::fs::read_dir("/proc") {
        Ok(procs) => procs,
        Err(e) => {
            eprintln!("reg-run: /proc: {e}; {} counts as left", dir.display());
            return false;
        }
    };
    let mut gone = true;
    for proc in procs.flatten() {
        let Some(pid) = proc
            .file_name()
            .to_str()
            .and_then(|s| s.parse::<i32>().ok())
        else {
            continue;
        };
        // Another account's process is never read; one that has exited is gone.
        if !proc.metadata().is_ok_and(|m| m.uid() == me) {
            continue;
        }
        match std::fs::read(proc.path().join("environ")) {
            Ok(environ) => {
                if environ.split(|&b| b == 0).any(|e| e == entry) {
                    // simplify: the check and the signal are two steps, so a pid that
                    // exits and is reused in between would be signalled; use a pidfd
                    // once one is reachable without unsafe code.
                    let _ = nix::sys::signal::kill(Pid::from_raw(pid), Signal::SIGKILL);
                    gone = false;
                }
            }
            // Exited since the folder was listed.
            Err(e) if e.kind() == io::ErrorKind::NotFound || e.raw_os_error() == Some(3) => {}
            // Unreadable (a process that made itself non-dumpable, as `ssh-agent`
            // does): left, unless it is older than the step.
            Err(_) if older(pid, step_start) => {}
            Err(e) => {
                unknown(pid, dir, &e);
                gone = false;
            }
        }
    }
    gone
}

/// Whether the step in `dir` started before the machine's last boot, so nothing
/// of it runs: its spec is older than `/proc/stat`'s `btime`.
#[cfg(target_os = "linux")]
fn before_boot(dir: &Path) -> bool {
    let boot = std::fs::read_to_string("/proc/stat").ok().and_then(|stat| {
        stat.lines()
            .find_map(|l| l.strip_prefix("btime "))
            .and_then(|s| s.trim().parse::<u64>().ok())
    });
    let spec = std::fs::metadata(dir.join(SPEC))
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok());
    matches!((boot, spec), (Some(boot), Some(spec)) if spec.as_secs() < boot)
}

/// Whether process `pid` started before `start` (both in ticks since this boot).
#[cfg(target_os = "linux")]
fn older(pid: i32, start: Option<u64>) -> bool {
    let started = u32::try_from(pid)
        .ok()
        .and_then(start_time)
        .and_then(|s| s.parse::<u64>().ok());
    matches!((started, start), (Some(started), Some(start)) if started < start)
}

/// Names a process `kill_lost` cannot classify, once per process and step: the
/// runner looks again every tick.
#[cfg(target_os = "linux")]
fn unknown(pid: i32, dir: &Path, e: &io::Error) {
    use std::collections::BTreeSet;
    use std::sync::Mutex;
    static SAID: Mutex<BTreeSet<(i32, PathBuf)>> = Mutex::new(BTreeSet::new());
    let mut said = SAID
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if said.insert((pid, dir.to_owned())) {
        eprintln!(
            "reg-run: process {pid} may be left of {} (its environment: {e}); the project waits for it",
            dir.display()
        );
    }
}

/// Elsewhere (no server runs there): the job's process group, if its leader still
/// runs.
#[cfg(not(target_os = "linux"))]
#[must_use]
pub fn kill_lost(dir: &Path) -> bool {
    if let Some(job) = read_json::<Proc>(&dir.join(JOB)).filter(Proc::alive)
        && let Ok(pid) = i32::try_from(job.pid)
    {
        let _ = killpg(Pid::from_raw(pid), Signal::SIGKILL);
    }
    true
}
