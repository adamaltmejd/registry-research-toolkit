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
/// its own so it outlives the runner. `dir` must exist and be empty. The caller
/// reaps the returned child; after a restart the supervisor is no one's child and
/// [`state`] watches it by its [`Proc`].
///
/// # Errors
/// When the step folder cannot be written or the supervisor cannot start.
pub fn start(exe: &Path, dir: &Path, step: &Step) -> io::Result<Child> {
    json_file(&dir.join(SPEC), step)?;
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

/// Kills what is left of a lost step's job, and says whether nothing of it is
/// left. The job's process group outlives its leader when the job started a
/// background worker, so the group is signalled while any member lives.
///
/// A group id is not reused while a member of the group lives, and the leader's
/// pid is the group id, so a live process with that pid that is not the recorded
/// leader means the job's group is gone. With no `job.json` nothing is known to
/// kill (DESIGN.md, "Settled with `reg-run serve`").
#[must_use]
pub fn kill_lost(dir: &Path) -> bool {
    let Some(job) = read_json::<Proc>(&dir.join(JOB)) else {
        return true;
    };
    let Ok(pgid) = i32::try_from(job.pid) else {
        return true;
    };
    if !job.alive() && start_time(job.pid).is_some() {
        return true;
    }
    if !group_alive(pgid) {
        return true;
    }
    let _ = killpg(Pid::from_raw(pgid), Signal::SIGKILL);
    false
}

/// Whether a live process (not a zombie) is in process group `pgid`.
#[cfg(target_os = "linux")]
fn group_alive(pgid: i32) -> bool {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return false;
    };
    entries.flatten().any(|entry| {
        let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else {
            return false;
        };
        // After the command name in parentheses: the state, the parent, the group.
        let mut fields = stat
            .get(stat.rfind(')').map_or(stat.len(), |i| i + 2)..)
            .unwrap_or_default()
            .split(' ');
        fields.next().is_some_and(|state| state != "Z")
            && fields.nth(1).and_then(|g| g.parse().ok()) == Some(pgid)
    })
}

/// Whether process group `pgid` has a member, by signal 0 (zombies count).
#[cfg(not(target_os = "linux"))]
fn group_alive(pgid: i32) -> bool {
    killpg(Pid::from_raw(pgid), None).is_ok()
}
