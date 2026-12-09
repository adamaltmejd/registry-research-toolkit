//! `reg-run local <job>` (DESIGN.md, "Commands"): a mock run with the server's
//! contract, on the researcher's machine or in the agent box. Its output is mock, so
//! unlike the server it shows the job's and the gate's output.

use std::ffi::{OsStr, OsString};
use std::fs;
use std::io;
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::backend::{BaseEnv, End, Step, supervise};
use crate::gate::{self, Check};
use crate::project::{Job, RUNNER_TOML, RunnerToml, pinned};
use crate::status::Status;

/// The gate binary, looked up on `PATH`.
const GATE: &str = "reg-export-gate";
/// Under the project root: the mock data `REGMETA_DATA` names (the `mock-data`
/// skill writes it) and the mock cell-key file `REGMETA_KEYS` names.
const MOCK_DATA: &str = ".regmeta/mock-data";
const MOCK_KEYS: &str = ".regmeta/keys/cell_keys.csv";

/// Runs `job` of the project around the working directory and gives the status the
/// server would give. A run that cannot start at all (not in a git repository, no
/// mock data, no gate on `PATH`) is an error, not a status.
///
/// # Errors
/// What to fix before a mock run can start.
pub fn run(job: &str) -> Result<Status, String> {
    let root = toplevel()?;
    if !root.join(MOCK_DATA).is_dir() {
        return Err(format!(
            "no mock data in {MOCK_DATA}/: make it first (the mock-data skill, reg-mock)"
        ));
    }
    let gate = on_path(GATE).ok_or_else(|| format!("{GATE} is not on PATH: install it"))?;
    let runner = match fs::read_to_string(root.join(RUNNER_TOML))
        .map_err(|e| e.to_string())
        .and_then(|text| RunnerToml::parse(&text))
    {
        Ok(runner) => runner,
        Err(e) => {
            eprintln!("{RUNNER_TOML}: {e}");
            return Ok(Status::JobNotFound);
        }
    };
    let Some(spec) = runner.jobs.get(job) else {
        eprintln!("{RUNNER_TOML} has no job {job:?}");
        return Ok(Status::JobNotFound);
    };
    // The project's pinned copies stand in for the server's files.
    let schema = root.join(format!("src/{}.schema.json", runner.gate.schema.name));
    let policy = root.join(format!("src/{}.policy.json", runner.gate.policy.name));
    let pins = match (
        pinned(&schema, &runner.gate.schema),
        pinned(&policy, &runner.gate.policy),
    ) {
        (Ok(schema), Ok(policy)) => [schema, policy],
        (Err(e), _) | (_, Err(e)) => {
            eprintln!("{e}");
            return Ok(Status::GateConfigMismatch);
        }
    };
    let scratch = scratch_dir().map_err(|e| format!("a scratch folder: {e}"))?;
    // The gate reads copies of the bytes that passed the pin check.
    let (schema, policy) = (scratch.join("schema.json"), scratch.join("policy.json"));
    for (path, bytes) in [(&schema, &pins[0]), (&policy, &pins[1])] {
        fs::write(path, bytes).map_err(|e| format!("{}: {e}", path.display()))?;
    }
    let gate_dir = scratch.join("gate");
    let files = Files {
        root: &root,
        scratch: &scratch,
        gate: &gate,
        schema: &schema,
        policy: &policy,
    };
    let status = steps(&files, spec, &cancel_on_signal()).unwrap_or_else(|e| {
        eprintln!("reg-run: {e}");
        Status::RunnerError
    });
    // Everything but the gate folder goes; the read-only snapshot first needs its
    // write bits back.
    for entry in [
        "source",
        "tmp",
        "staging",
        "cache",
        "steps.txt",
        "schema.json",
        "policy.json",
    ] {
        let path = scratch.join(entry);
        let _ = writable(&path);
        let _ = fs::remove_dir_all(&path).or_else(|_| fs::remove_file(&path));
    }
    if gate_dir.exists() {
        eprintln!("gate folder: {}", gate_dir.display());
    } else {
        let _ = fs::remove_dir(&scratch);
    }
    Ok(status)
}

struct Files<'a> {
    root: &'a Path,
    scratch: &'a Path,
    gate: &'a Path,
    schema: &'a Path,
    policy: &'a Path,
}

/// Snapshot, `validate`, the job, the gate: the status at the first that fails.
fn steps(f: &Files<'_>, job: &Job, cancel: &Arc<AtomicBool>) -> io::Result<Status> {
    let source = f.scratch.join("source");
    let (tmp, staging, cache) = (
        f.scratch.join("tmp"),
        f.scratch.join("staging"),
        f.scratch.join("cache"),
    );
    for dir in [&tmp, &staging, &cache] {
        fs::create_dir(dir)?;
    }
    fs::create_dir_all(f.root.join(MOCK_KEYS).parent().expect("a folder"))?;
    snapshot(f.root, &source)?;
    let cancelled = || cancel.load(Ordering::Relaxed);
    let tmp_env = ("TMPDIR".to_owned(), tmp.into_os_string());
    let validate = Step {
        command: job.validate.clone(),
        cwd: source.clone(),
        base_env: BaseEnv::Caller,
        env: vec![tmp_env.clone()],
        timeout: job.timeout,
        stdout: Some(f.scratch.join("steps.txt")),
        stderr: None,
    };
    match supervise(&validate, &cancelled)? {
        End::Exited(0) => {}
        End::Cancelled => return Ok(Status::Cancelled),
        _ => return Ok(Status::PipelineInvalid),
    }
    let var = |k: &str, v: &Path| (k.to_owned(), OsString::from(v));
    let run = Step {
        command: job.run.clone(),
        cwd: source,
        base_env: BaseEnv::Caller,
        env: vec![
            tmp_env,
            ("REGMETA_MOCK".to_owned(), "1".into()),
            var("REGMETA_DATA", &f.root.join(MOCK_DATA)),
            var("REGMETA_OUTPUT", &staging),
            var("REGMETA_CACHE", &cache),
            var("REGMETA_KEYS", &f.root.join(MOCK_KEYS)),
        ],
        timeout: job.timeout,
        stdout: None,
        stderr: None,
    };
    match supervise(&run, &cancelled)? {
        End::Exited(0) => {}
        End::Exited(_) | End::Signalled(_) => return Ok(Status::CodeError),
        End::Timeout => return Ok(Status::Timeout),
        End::Cancelled => return Ok(Status::Cancelled),
    }
    let gate_dir = f.scratch.join("gate");
    fs::create_dir(&gate_dir)?;
    let status = gate::check(
        &Check {
            gate: f.gate,
            staging: &staging,
            output: &gate_dir.join("export"),
            schema: f.schema,
            policy: f.policy,
        },
        Stdio::inherit(),
    )?;
    // Ctrl-C reaches the gate too (it shares the terminal's process group).
    Ok(if cancelled() {
        Status::Cancelled
    } else {
        status
    })
}

/// The root of the git repository around the working directory.
fn toplevel() -> Result<PathBuf, String> {
    let out = Command::new("git")
        .args(["rev-parse", "--show-toplevel"])
        .stderr(Stdio::null())
        .output()
        .map_err(|e| format!("git: {e}"))?;
    if !out.status.success() {
        return Err("not in a git repository: run it in the project's folder".to_owned());
    }
    let text = out.stdout.strip_suffix(b"\n").unwrap_or(&out.stdout);
    Ok(PathBuf::from(OsStr::from_bytes(text)))
}

fn on_path(name: &str) -> Option<PathBuf> {
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join(name))
        .find(|path| path.is_file())
}

/// A new folder of the system's temporary folder.
fn scratch_dir() -> io::Result<PathBuf> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos());
    let dir = std::env::temp_dir().join(format!("reg-run-local-{}-{nanos}", std::process::id()));
    fs::create_dir(&dir)?;
    Ok(dir)
}

/// A flag that SIGINT or SIGTERM sets: the job's process group is its own, so the
/// terminal's Ctrl-C reaches only the runner, which stops the group.
fn cancel_on_signal() -> Arc<AtomicBool> {
    let flag = Arc::new(AtomicBool::new(false));
    let (int_flag, term_flag) = (flag.clone(), flag.clone());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a signal runtime");
    std::thread::spawn(move || {
        runtime.block_on(async move {
            use tokio::signal::unix::{SignalKind, signal};
            let mut int = signal(SignalKind::interrupt()).expect("a SIGINT handler");
            let mut term = signal(SignalKind::terminate()).expect("a SIGTERM handler");
            tokio::spawn(async move {
                while int.recv().await.is_some() {
                    int_flag.store(true, Ordering::Relaxed);
                }
            });
            while term.recv().await.is_some() {
                term_flag.store(true, Ordering::Relaxed);
            }
        });
    });
    flag
}

/// A read-only copy of the files git would commit (tracked and untracked, not
/// ignored), so a job that writes into its own source fails here as on the server.
fn snapshot(root: &Path, dest: &Path) -> io::Result<()> {
    let out = Command::new("git")
        .arg("-C")
        .arg(root)
        .args([
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
        ])
        .output()?;
    if !out.status.success() {
        return Err(io::Error::other("git ls-files failed"));
    }
    fs::create_dir(dest)?;
    for rel in out.stdout.split(|&b| b == 0).filter(|r| !r.is_empty()) {
        let rel = Path::new(OsStr::from_bytes(rel));
        // Under a folder now replaced by a symlink: no longer in a commit made now,
        // and copying it would follow the link (out of the project, or onto itself).
        if rel
            .ancestors()
            .skip(1)
            .filter(|a| !a.as_os_str().is_empty())
            .any(|a| fs::symlink_metadata(root.join(a)).map_or(true, |m| !m.is_dir()))
        {
            continue;
        }
        let from = root.join(rel);
        let meta = match fs::symlink_metadata(&from) {
            Ok(meta) => meta,
            // Tracked but deleted in the working tree: not in a commit made now.
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        let to = dest.join(rel);
        fs::create_dir_all(to.parent().expect("a file in the snapshot"))?;
        if meta.is_symlink() {
            std::os::unix::fs::symlink(fs::read_link(&from)?, &to)?;
        } else if meta.is_file() {
            fs::copy(&from, &to)?;
        }
        // A folder here is a submodule's: git would commit only its commit id.
    }
    read_only(dest)
}

fn read_only(path: &Path) -> io::Result<()> {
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

/// The folders under `path` writable again, so it can be removed.
fn writable(path: &Path) -> io::Result<()> {
    let meta = fs::symlink_metadata(path)?;
    if meta.is_dir() {
        fs::set_permissions(
            path,
            fs::Permissions::from_mode(meta.permissions().mode() | 0o700),
        )?;
        for entry in fs::read_dir(path)? {
            writable(&entry?.path())?;
        }
    }
    Ok(())
}
