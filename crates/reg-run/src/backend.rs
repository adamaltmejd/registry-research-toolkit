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

use std::collections::BTreeSet;
use std::fs::File;
use std::io;
use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;
use serde::{Deserialize, Serialize};

use crate::fsx::write_atomic;
use crate::locked;

/// After `TERM` to the group, how long until `KILL`.
const GRACE: Duration = Duration::from_secs(5);
/// How often the supervisor looks at the group.
const TICK: Duration = Duration::from_millis(50);

const SPEC: &str = "spec.json";
const SUPERVISOR: &str = "supervisor.json";
const JOB: &str = "job.json";
const CANCEL: &str = "cancel";
const EXIT: &str = "exit.json";

/// The runner's own locale (`LANG`, `LC_*`), which a step's cleared environment
/// keeps. Selected by name before any value is read, so a variable that is not
/// UTF-8 elsewhere in the environment never stops a run; a locale value that is
/// not UTF-8 is left out.
#[must_use]
pub fn locale() -> Vec<(String, String)> {
    std::env::vars_os()
        .filter_map(|(k, v)| {
            let k = k.into_string().ok()?;
            (k == "LANG" || k.starts_with("LC_")).then_some((k, v.into_string().ok()?))
        })
        .collect()
}

/// The environment a step starts from, before [`Step::env`] is set over it.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BaseEnv {
    /// Nothing: the server's scrubbed environment.
    Empty,
    /// The caller's, less every job variable (`JOB_VARS`) and the ssh agent's socket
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

/// A launched step's `spec.json`: the step as launched, its marker included, and
/// the boot and moment it was launched in.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    step: Step,
    boot: Option<String>,
    /// Before anything of the step started, as `/proc` gives a process's start
    /// time. `None` off Linux, and in a step launched by 0.124.0 or before.
    since: Option<u64>,
}

/// Now, as `/proc` gives a process's start time: that of a thread made to read it.
#[cfg(target_os = "linux")]
fn now_started() -> Option<u64> {
    let read = || Stat::of("thread-self").ok().map(|s| s.start);
    std::thread::spawn(read).join().ok().flatten()
}

#[cfg(not(target_os = "linux"))]
fn now_started() -> Option<u64> {
    None
}

/// This boot's id (Linux), which a clock step does not move as it moves `btime`.
fn boot_id() -> Option<String> {
    let id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    Some(id.trim().to_owned()).filter(|id| !id.is_empty())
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
    /// The process `pid`, a zombie included: its start time is still its own.
    pub(crate) fn of(pid: u32) -> Option<Proc> {
        started(pid).map(|(_, start)| Proc { pid, start })
    }

    /// Whether this process still runs: its id names a live process (not a
    /// zombie) that started when this one did.
    #[must_use]
    pub fn alive(&self) -> bool {
        started(self.pid).is_some_and(|(zombie, start)| !zombie && start == self.start)
    }
}

/// The fields of `/proc/<pid>/stat` after the command name, which is in
/// parentheses and may hold anything, spaces and bytes that are not UTF-8 included.
#[cfg(target_os = "linux")]
fn stat_fields(stat: &[u8]) -> Option<Vec<&[u8]>> {
    let close = stat.iter().rposition(|&b| b == b')')?;
    Some(stat.get(close + 2..)?.split(|&b| b == b' ').collect())
}

/// Whether process `pid` is a zombie, and its start time as the system gives it.
#[cfg(target_os = "linux")]
fn started(pid: u32) -> Option<(bool, String)> {
    let stat = std::fs::read(format!("/proc/{pid}/stat")).ok()?;
    let fields = stat_fields(&stat)?;
    // The state, then field 22 of proc(5), the start time, 19 fields on.
    let began = std::str::from_utf8(fields.get(19)?).ok()?.to_owned();
    Some((*fields.first()? == b"Z", began))
}

#[cfg(not(target_os = "linux"))]
fn started(pid: u32) -> Option<(bool, String)> {
    let out = Command::new("ps")
        .args(["-o", "stat=,lstart=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    let text = String::from_utf8(out.stdout).ok()?;
    let (stat, start) = text.trim().split_once(' ')?;
    Some((stat.starts_with('Z'), start.trim().to_owned()))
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
                if key.to_str().is_some_and(|k| JOB_VARS.contains(&k)) {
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
/// [`kill_left`]. `dir` must exist and be empty. The caller
/// reaps the returned child; after a restart the supervisor is no one's child and
/// [`state`] watches it by its [`Proc`].
///
/// # Errors
/// When the step folder cannot be written or the supervisor cannot start.
pub fn start(exe: &Path, dir: &Path, mut step: Step) -> io::Result<Child> {
    step.env
        .push((MARKER.to_owned(), dir.to_string_lossy().into_owned()));
    json_file(
        &dir.join(SPEC),
        &Spec {
            step,
            boot: boot_id(),
            since: now_started(),
        },
    )?;
    let mut child = Command::new(exe)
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
    // Unnamed, it would be taken for lost: it goes before it can start a command
    // the runner has already looked for.
    if let Err(e) = json_file(&dir.join(SUPERVISOR), &proc) {
        let _ = child.kill();
        let _ = child.wait();
        return Err(e);
    }
    Ok(child)
}

/// The supervisor's side of [`start`]: runs the step in `dir` and writes its end.
///
/// # Errors
/// When the spec cannot be read, or the end cannot be written.
pub fn run_supervisor(dir: &Path) -> io::Result<()> {
    let Spec { step, .. } =
        read_json(&dir.join(SPEC)).ok_or_else(|| io::Error::other("no spec"))?;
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

/// Whether the step in `dir` got as far as starting its command.
#[must_use]
pub fn launched(dir: &Path) -> bool {
    dir.join(JOB).exists()
}

/// Asks the supervisor in `dir` to stop its step (`TERM`, then `KILL`).
///
/// # Errors
/// When the request cannot be written.
pub fn cancel(dir: &Path) -> io::Result<()> {
    std::fs::write(dir.join(CANCEL), b"")
}

/// [`cancel`] for a recorded request, on every pass while the step runs: nothing to
/// do once the request is there, and a failure to write it is said once.
pub fn cancel_again(dir: &Path) {
    if !dir.join(CANCEL).exists()
        && let Err(e) = cancel(dir)
    {
        say(dir, &format!("the cancel request: {e}"));
    }
}

/// The environment variable every process of a launched step carries, set to the
/// step's folder, and of a package sync, set to its temporary folder: unique to each
/// attempt and each state folder, and inherited by whatever the step starts, so what a
/// lost or stopped one left behind is found by it.
pub const MARKER: &str = "REG_RUN_STEP";

/// The variables the runner sets for a job; the runner owns these names.
pub const JOB_VARS: [&str; 8] = [
    "REG_DATA",
    "REG_EXPORT",
    "REG_OUTPUT",
    "REG_CACHE",
    "REG_KEYS",
    "REG_MODE",
    "REG_NEW_EPOCH",
    "REG_CPUS",
];

/// The processes [`kill_marked`] has killed, by step folder, until [`take_stopped`].
static STOPPED: Mutex<BTreeSet<(PathBuf, u32)>> = Mutex::new(BTreeSet::new());

/// How many processes of the step in `dir` have been killed since the last call.
#[must_use]
pub fn take_stopped(dir: &Path) -> usize {
    let mut stopped = locked(&STOPPED);
    let before = stopped.len();
    stopped.retain(|(of, _)| of != dir);
    before - stopped.len()
}

/// Kills what is left of a step that is lost, was cancelled or timed out, or is a
/// job's and has ended, and says whether nothing of it is left.
///
/// On Linux: see [`kill_marked`], by the step's [`MARKER`] entry as `spec.json` records
/// it, and for `unread_holds`. After a reboot nothing carries the marker.
#[cfg(target_os = "linux")]
#[must_use]
pub fn kill_left(dir: &Path, unread_holds: bool) -> bool {
    // `spec.json` is written before the supervisor starts, so before anything
    // carries the marker: with neither confirmed absent, nothing was launched.
    let spec = match std::fs::read(dir.join(SPEC)) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            match std::fs::symlink_metadata(dir.join(SUPERVISOR)) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => return true,
                Err(e) => say(dir, &format!("no spec.json, and its supervisor.json: {e}")),
                Ok(_) => say(dir, "no spec.json, but a supervisor.json"),
            }
            return false;
        }
        Err(e) => {
            say(dir, &format!("its spec.json: {e}"));
            return false;
        }
        Ok(bytes) => match serde_json::from_slice::<Spec>(&bytes) {
            Ok(spec) => spec,
            Err(e) => {
                say(dir, &format!("its spec.json: {e}"));
                return false;
            }
        },
    };
    // Rebooted only when both ids are there and differ; anything else scans.
    if let (Some(then), Some(now)) = (&spec.boot, boot_id())
        && *then != now
    {
        return true;
    }
    let Some((_, mark)) = spec.step.env.iter().find(|(k, _)| k == MARKER) else {
        say(dir, "its spec.json names no marker");
        return false;
    };
    // A step from before `since` was recorded is bounded by its supervisor's start.
    let since = spec
        .since
        .or_else(|| read_json::<Proc>(&dir.join(SUPERVISOR))?.start.parse().ok());
    kill_marked(dir, mark, since, unread_holds)
}

/// Kills every process of the runner's own account whose environment holds the
/// [`MARKER`] entry `mark`, whatever its process group (a job's background worker
/// outlives its shell), and says whether none is left. A process that started before
/// `since` cannot hold it. A process that cannot be told apart is named in the runner's
/// log, and counts as left if `unread_holds`. A job that clears its environment for a
/// child escapes this; the container backend is the stronger plan (DESIGN.md).
#[cfg(target_os = "linux")]
#[must_use]
pub fn kill_marked(dir: &Path, mark: &str, since: Option<u64>, unread_holds: bool) -> bool {
    let scan = Scan {
        dir,
        entry: format!("{MARKER}={mark}").into_bytes(),
        me: nix::unistd::getuid().as_raw(),
        start: since,
        unread_holds,
    };
    for _ in 0..PASSES {
        match scan.pass() {
            Pass::Clean => return true,
            Pass::Left => return false,
            Pass::Moved => {}
        }
    }
    say(
        dir,
        &format!("processes kept changing over {PASSES} passes"),
    );
    false
}

/// Full passes over `/proc` one call makes while processes vanish mid-pass.
#[cfg(target_os = "linux")]
const PASSES: usize = 10;

#[cfg(target_os = "linux")]
enum Pass {
    /// A full pass found nothing of the step and lost nothing.
    Clean,
    /// Something of the step was killed, or could not be told apart.
    Left,
    /// A process vanished before it was classified: a marked process may have
    /// forked a child the listing missed.
    Moved,
}

#[cfg(target_os = "linux")]
struct Scan<'a> {
    dir: &'a Path,
    entry: Vec<u8>,
    me: u32,
    start: Option<u64>,
    unread_holds: bool,
}

#[cfg(target_os = "linux")]
impl Scan<'_> {
    fn pass(&self) -> Pass {
        use std::os::unix::fs::MetadataExt as _;

        let procs = match std::fs::read_dir("/proc") {
            Ok(procs) => procs,
            Err(e) => {
                say(self.dir, &format!("/proc: {e}"));
                return Pass::Left;
            }
        };
        let (mut left, mut moved) = (false, false);
        for proc in procs {
            let proc = match proc {
                Ok(proc) => proc,
                Err(e) => {
                    say(self.dir, &format!("listing /proc: {e}"));
                    return Pass::Left;
                }
            };
            let Some(pid) = proc
                .file_name()
                .to_str()
                .and_then(|s| s.parse::<u32>().ok())
            else {
                continue;
            };
            let owner = match proc.metadata() {
                Ok(m) => m.uid(),
                Err(e) if gone(&e) => {
                    moved = true;
                    continue;
                }
                Err(e) => {
                    left |= self.unread(pid, &e);
                    continue;
                }
            };
            // Another account's process is never read.
            if owner != self.me {
                continue;
            }
            match self.classify(pid) {
                Class::Other => {}
                Class::Marked => {
                    // simplify: the check and the signal are two steps, so a pid
                    // reused in between would be signalled; pids are handed out in
                    // sequence, so that takes a full wrap. Use a pidfd once `nix`
                    // has one, or if pids are seen recycled fast on the server.
                    if let Ok(pid) = i32::try_from(pid) {
                        let _ = nix::sys::signal::kill(Pid::from_raw(pid), Signal::SIGKILL);
                    }
                    locked(&STOPPED).insert((self.dir.to_owned(), pid));
                    left = true;
                }
                Class::Moved => moved = true,
                Class::Unknown(e) => left |= self.unread(pid, &e),
            }
        }
        if left {
            Pass::Left
        } else if moved {
            Pass::Moved
        } else {
            Pass::Clean
        }
    }

    /// Names a process it cannot classify, once per process and step (the runner
    /// looks again every tick), and says whether it counts as left.
    fn unread(&self, pid: u32, e: &io::Error) -> bool {
        let then = if self.unread_holds {
            "the project waits for it"
        } else {
            "the job ended by itself, so the run goes on"
        };
        say(
            self.dir,
            &format!("process {pid} may be left of it ({e}); {then}"),
        );
        self.unread_holds
    }

    /// What one of the account's own processes is to the step.
    fn classify(&self, pid: u32) -> Class {
        let before = match Stat::of(pid) {
            Ok(stat) => stat,
            Err(e) if gone(&e) => return Class::Moved,
            Err(e) => return Class::Unknown(e),
        };
        match std::fs::read(format!("/proc/{pid}/environ")) {
            Ok(environ) if environ.split(|&b| b == 0).any(|e| e == self.entry) => Class::Marked,
            // An environment read as a process exits can come back empty, so a
            // read that does not match counts only from a process still there,
            // alive as it was before the read.
            Ok(_) => match Stat::of(pid) {
                Ok(after)
                    if after.start == before.start
                        && after.zombie == before.zombie
                        // A zombie has the flag too; an exiting task not yet one is
                        // mid-exit.
                        && (!after.exiting || after.zombie) =>
                {
                    Class::Other
                }
                Ok(_) => Class::Moved,
                Err(e) if gone(&e) => Class::Moved,
                Err(e) => Class::Unknown(e),
            },
            Err(e) if gone(&e) => Class::Moved,
            // Unreadable: a process that made itself non-dumpable, as `ssh-agent`
            // and an ssh login's `sshd` session do.
            Err(_) if self.foreign(&before) => Class::Other,
            Err(e) => Class::Unknown(e),
        }
    }

    /// Whether an unreadable process cannot be the step's: it started before the
    /// step, or its parent is another account's process other than pid 1 (an ssh
    /// login's session under the root `sshd`). A step's processes have the step's
    /// own, pid 1 or the account's subreaper as parent.
    fn foreign(&self, stat: &Stat) -> bool {
        use std::os::unix::fs::MetadataExt as _;

        self.start.is_some_and(|start| stat.start < start)
            || (stat.parent != 1
                && std::fs::metadata(format!("/proc/{}", stat.parent))
                    .is_ok_and(|m| m.uid() != self.me))
    }
}

#[cfg(target_os = "linux")]
enum Class {
    /// Not the step's: no marker, or provably someone else's.
    Other,
    Marked,
    /// Gone, or changed, before it was classified.
    Moved,
    /// Could not be read for another reason.
    Unknown(io::Error),
}

/// What `kill_left` reads of a process's `stat`.
#[cfg(target_os = "linux")]
struct Stat {
    zombie: bool,
    /// `PF_EXITING` in the flags: the task has begun to exit.
    exiting: bool,
    parent: u64,
    start: u64,
}

#[cfg(target_os = "linux")]
impl Stat {
    fn of(pid: impl std::fmt::Display) -> io::Result<Stat> {
        let stat = std::fs::read(format!("/proc/{pid}/stat"))?;
        let malformed = || io::Error::other("a stat line it cannot parse");
        let fields = stat_fields(&stat).ok_or_else(malformed)?;
        let number =
            |i: usize| -> Option<u64> { std::str::from_utf8(fields.get(i)?).ok()?.parse().ok() };
        Ok(Stat {
            zombie: *fields.first().ok_or_else(malformed)? == b"Z",
            // Field 9 of proc(5), the flags; `PF_EXITING` is 0x4.
            exiting: number(6).ok_or_else(malformed)? & 0x4 != 0,
            parent: number(1).ok_or_else(malformed)?,
            start: number(19).ok_or_else(malformed)?,
        })
    }
}

/// Whether a `/proc` read failed because the process has exited.
#[cfg(target_os = "linux")]
fn gone(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::NotFound || e.raw_os_error() == Some(nix::libc::ESRCH)
}

/// Says what is wrong with a step, once per step and message: the runner looks
/// again every tick.
fn say(dir: &Path, why: &str) {
    use std::collections::BTreeSet;
    use std::sync::Mutex;
    static SAID: Mutex<BTreeSet<(PathBuf, String)>> = Mutex::new(BTreeSet::new());
    if locked(&SAID).insert((dir.to_owned(), why.to_owned())) {
        eprintln!("reg-run: step {}: {why}", dir.display());
    }
}

/// Elsewhere (no server runs there): the job's process group, if its leader still
/// runs.
#[cfg(not(target_os = "linux"))]
#[must_use]
pub fn kill_left(dir: &Path, _unread_holds: bool) -> bool {
    if let Some(job) = read_json::<Proc>(&dir.join(JOB)).filter(Proc::alive)
        && let Ok(pid) = i32::try_from(job.pid)
    {
        let _ = killpg(Pid::from_raw(pid), Signal::SIGKILL);
    }
    true
}

/// Nothing is scanned elsewhere: the step's group is all that is stopped.
#[cfg(not(target_os = "linux"))]
#[must_use]
pub fn kill_marked(_dir: &Path, _mark: &str, _since: Option<u64>, _unread_holds: bool) -> bool {
    true
}
