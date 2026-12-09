//! The process backend (DESIGN.md, "Two execution backends"): a job as a process
//! group of its own, a timeout, and an end only once no process of the group is left.
//! It has no isolation: start approval is the real guard on it.

use std::ffi::OsString;
use std::fs::File;
use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;

/// After `TERM` to the group, how long until `KILL`.
const GRACE: Duration = Duration::from_secs(5);
/// How often the supervisor looks at the group.
const TICK: Duration = Duration::from_millis(50);

/// The environment a step starts from, before [`Step::env`] is set over it.
pub enum BaseEnv {
    /// Nothing: the server's scrubbed environment.
    Empty,
    /// The caller's, less every `REGMETA_*` variable and the ssh agent's socket
    /// (`reg-run local`).
    Caller,
}

/// One command of a run: `validate` or the job.
pub struct Step {
    /// A shell command line, run by `/bin/sh -c`.
    pub command: String,
    pub cwd: PathBuf,
    pub base_env: BaseEnv,
    pub env: Vec<(String, OsString)>,
    pub timeout: Duration,
    /// The file stdout goes to, or the caller's stdout.
    pub stdout: Option<PathBuf>,
    /// The file stderr goes to, or the caller's stderr.
    pub stderr: Option<PathBuf>,
}

/// How a step ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// The group's leader exited with this code (0 is success).
    Exited(i32),
    /// The leader was killed by a signal the supervisor did not send.
    Signalled(i32),
    Timeout,
    Cancelled,
}

/// Runs `step` to its end: the command in its own process group, `TERM` to the
/// group at the timeout or on `cancelled()`, `KILL` after [`GRACE`], and the end
/// only once no process of the group is left, so nothing it started still writes.
///
/// # Errors
/// When the command or an output file cannot be started or opened.
///
/// # Panics
/// When the leader's pid does not fit an `i32`, which a pid always does.
pub fn supervise(step: &Step, cancelled: &dyn Fn() -> bool) -> std::io::Result<End> {
    let mut cmd = Command::new("/bin/sh");
    cmd.arg("-c")
        .arg(&step.command)
        .current_dir(&step.cwd)
        .process_group(0)
        .stdin(Stdio::null());
    match step.base_env {
        BaseEnv::Empty => {
            cmd.env_clear();
        }
        BaseEnv::Caller => {
            for (key, _) in std::env::vars_os() {
                if key.to_str().is_some_and(|k| k.starts_with("REGMETA_")) {
                    cmd.env_remove(key);
                }
            }
            cmd.env_remove("SSH_AUTH_SOCK");
        }
    }
    cmd.envs(step.env.iter().map(|(k, v)| (k, v)));
    if let Some(path) = &step.stdout {
        cmd.stdout(File::create(path)?);
    }
    if let Some(path) = &step.stderr {
        cmd.stderr(File::create(path)?);
    }
    let deadline = Instant::now()
        .checked_add(step.timeout)
        .ok_or_else(|| std::io::Error::other("the timeout is too long"))?;
    let mut child = cmd.spawn()?;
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
        (Some(code), _) => End::Exited(code),
        (None, Some(signal)) => End::Signalled(signal),
        (None, None) => unreachable!("an exit status has a code or a signal"),
    })
}
