//! `reg-run local <job>` (DESIGN.md, "Commands"): a mock run with the server's
//! contract, on the researcher's machine or in the agent box. Its output is mock, so
//! unlike the server it shows the job's and the gate's output.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs;
use std::io;
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::signal::unix::SignalKind;

use crate::backend::{BaseEnv, End, Step, supervise};
use crate::config::Source;
use crate::fsx;
use crate::gate::{self, COMPLETED, Check, ReportFile, STOPPED};
use crate::package::RECEIPT;
use crate::project::{GateSpec, Job, RUNNER_TOML, RunnerToml, pinned};
use crate::protocol::UPGRADE;
use crate::signal;
use crate::status::Status;

/// The gate binary, looked up on `PATH`.
const GATE: &str = "reg-export-gate";
/// Under the project root: the mock data `REG_DATA` names (the `mock-data`
/// skill writes it), the mock cell-key file `REG_KEYS` names and the mock output
/// folder `REG_OUTPUT` names where `runner.toml` declares one, kept between runs. No `REG_MODE`: unset is mock.
const MOCK_DATA: &str = ".regkit/mock-data";
const MOCK_KEYS: &str = ".regkit/keys/cell_keys.csv";
const MOCK_OUTPUT: &str = ".regkit/output";
/// Under the project root: the caches `--keep-cache` keeps, one per cache name.
const MOCK_CACHE: &str = ".regkit/mock-cache";

/// Runs `job` of the project around the working directory and gives the status the
/// server would give. With `keep_cache`, `REG_CACHE` is the job's kept mock cache
/// instead of an empty folder. A run that cannot start at all (not in a git
/// repository, no mock data, an exporting job with no gate on `PATH`) is an error,
/// not a status.
///
/// # Errors
/// What to fix before a mock run can start.
pub fn run(job: &str, keep_cache: bool) -> Result<Status, String> {
    let root = toplevel()?;
    let source = head(&root)?;
    if !root.join(MOCK_DATA).is_dir() {
        return Err(format!(
            "no mock data in {MOCK_DATA}/: make it first (the mock-data skill, reg-mock)"
        ));
    }
    if root.join(".gitmodules").is_file() {
        eprintln!(
            "reg-run: the project has a .gitmodules file. The runner does not fetch submodules, so their code and data are missing on the server: vendor the code into the project, or use a package from the runner's own repository (reg-run packages)"
        );
    }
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
    // Only an exporting job is gated.
    let gated = if spec.export {
        match gated(&root, &runner)? {
            Ok(gated) => Some(gated),
            Err(status) => return Ok(status),
        }
    } else {
        None
    };
    let scratch =
        fsx::scratch_dir("reg-run-local").map_err(|e| format!("a scratch folder: {e}"))?;
    if let Some(g) = &gated {
        warn_behind(&g.binary, g.spec, &scratch.join("stock"));
        // The gate reads copies of the bytes that passed the pin check.
        for (name, bytes) in [("schema.json", &g.pins[0]), ("policy.json", &g.pins[1])] {
            let path = scratch.join(name);
            fs::write(&path, bytes).map_err(|e| format!("{}: {e}", path.display()))?;
        }
    }
    let gate_dir = scratch.join("gate");
    let files = Files {
        root: &root,
        scratch: &scratch,
        gate: gated.as_ref().map(|g| g.binary.as_path()),
        output: runner.output,
        kept_cache: keep_cache.then(|| spec.cache_name(job)),
        source: &source,
        library: runner.environment.as_ref().map(|e| e.library.as_str()),
        lockfile: runner.environment.as_ref().map(|e| e.lockfile.as_str()),
    };
    let status = steps(
        &files,
        spec,
        // The job's process group is its own, so the terminal's Ctrl-C reaches only
        // the runner, which stops the group.
        &signal::flag_on(&[SignalKind::interrupt(), SignalKind::terminate()]),
    )
    .unwrap_or_else(|e| {
        eprintln!("reg-run: {e}");
        Status::RunnerError
    });
    // Everything but the gate folder goes.
    for entry in [
        "source",
        "tmp",
        "staging",
        "cache",
        "home",
        "steps.txt",
        "schema.json",
        "policy.json",
        "stock",
    ] {
        let _ = fsx::remove(&scratch.join(entry));
    }
    if gate_dir.exists() {
        eprintln!("gate folder: {}", gate_dir.display());
    } else {
        let _ = fs::remove_dir(&scratch);
    }
    if status == Status::AwaitingReview {
        say_export(&gate_dir.join("export"));
    }
    Ok(status)
}

/// What a mock table is made from: a passed run's export folder, and how many of its
/// cells the gate suppressed, as the receipt lists them.
fn say_export(export: &Path) {
    #[derive(serde::Deserialize)]
    struct Receipt {
        files: Vec<File>,
    }
    #[derive(serde::Deserialize)]
    struct File {
        suppressed: Vec<Column>,
    }
    #[derive(serde::Deserialize)]
    struct Column {
        rows: Vec<u64>,
    }
    eprintln!("export folder: {}", export.display());
    let path = export.join(RECEIPT);
    let receipt = fs::read(&path)
        .map_err(|e| e.to_string())
        .and_then(|bytes| serde_json::from_slice::<Receipt>(&bytes).map_err(|e| e.to_string()));
    match receipt {
        Ok(receipt) => {
            let columns = receipt.files.iter().flat_map(|f| &f.suppressed);
            let cells: usize = columns.map(|c| c.rows.len()).sum();
            eprintln!("cells suppressed by the gate: {cells}");
        }
        Err(e) => eprintln!(
            "reg-run: {}: {e}: no count of suppressed cells",
            path.display()
        ),
    }
}

/// An exporting job's gate: the binary on `PATH`, the project's `[gate]` and the
/// bytes of its pinned schema and policy.
struct Gated<'a> {
    binary: PathBuf,
    spec: &'a GateSpec,
    pins: [Vec<u8>; 2],
}

/// The gate on `PATH` and the project's pinned copies of the schema and policy,
/// which stand in for the server's files, checked as the server checks its own:
/// `Ok(Err(status))` when the server would end the run there.
///
/// # Errors
/// No gate on `PATH`, or one older than this reg-run.
fn gated<'a>(root: &Path, runner: &'a RunnerToml) -> Result<Result<Gated<'a>, Status>, String> {
    let binary = on_path(GATE)
        .and_then(|p| std::path::absolute(p).ok())
        .ok_or_else(|| format!("{GATE} is not on PATH: install it"))?;
    let Some(spec) = &runner.gate else {
        eprintln!("{RUNNER_TOML}: the job exports, so it needs [gate]; or set export = false");
        return Ok(Err(Status::GateConfigMismatch));
    };
    let schema = root.join(format!("src/{}.schema.json", spec.schema.name));
    let policy = root.join(format!("src/{}.policy.json", spec.policy.name));
    let pins = match (
        pinned(fs::read(&schema).ok(), Source::Path, &spec.schema, "schema"),
        pinned(fs::read(&policy).ok(), Source::Path, &spec.policy, "policy"),
    ) {
        (Ok(schema), Ok(policy)) => [schema, policy],
        (Err(e), _) | (_, Err(e)) => {
            let path = if e.file == "schema" { &schema } else { &policy };
            eprintln!("{}: {}", path.display(), e.describe());
            return Ok(Err(Status::GateConfigMismatch));
        }
    };
    // A stale gate stops here, in seconds, not after the job.
    if let Some(status) = config_check(&binary, &schema, &policy)? {
        return Ok(Err(status));
    }
    Ok(Ok(Gated { binary, spec, pins }))
}

/// `check-config` on the project's pinned schema and policy: `None` when the gate
/// loads them, `gate_config_mismatch` when it refuses them (its findings on
/// stderr), and an error naming the stale gate when it has no `check-config` (an
/// older gate's usage error, exit 2) or ends any other way.
fn config_check(gate: &Path, schema: &Path, policy: &Path) -> Result<Option<Status>, String> {
    let step = Step {
        argv: gate::config_argv(gate, schema, policy).map_err(|e| e.to_string())?,
        cwd: PathBuf::from("/"),
        base_env: BaseEnv::Caller,
        env: Vec::new(),
        timeout: gate::CONFIG_TIMEOUT,
        stdout: Some(PathBuf::from("/dev/null")),
        stderr: None,
    };
    let end =
        supervise(&step, &|| false, &mut |_| {}).map_err(|e| format!("{}: {e}", gate.display()))?;
    if end == (End::Exited { code: 0 }) {
        return Ok(None);
    }
    let gate = gate.display();
    match end {
        End::Exited { code: 10 } => {
            eprintln!(
                "reg-run: {gate} does not load {} and {}: if it is not the latest release's, update it with {UPGRADE}",
                schema.display(),
                policy.display()
            );
            Ok(Some(Status::GateConfigMismatch))
        }
        End::Exited { code: 2 } => Err(format!(
            "{gate} has no check-config: it is older than this reg-run; update it with {UPGRADE}"
        )),
        end => Err(format!(
            "{gate} did not finish its config check ({end:?}); update it with {UPGRADE}"
        )),
    }
}

struct Files<'a> {
    root: &'a Path,
    scratch: &'a Path,
    /// The gate binary, for an exporting job; it reads the pins in `scratch`.
    gate: Option<&'a Path>,
    /// Whether the project declares an output folder (`runner.toml`'s `output`).
    output: bool,
    /// The name of the cache to keep between runs; without one the run's is empty.
    kept_cache: Option<&'a str>,
    /// The commit `HEAD` names, the gate's source.
    source: &'a str,
    /// The project's library path (`runner.toml`'s `[environment] library`).
    library: Option<&'a str>,
    /// The project's lockfile path (`runner.toml`'s `[environment] lockfile`).
    lockfile: Option<&'a str>,
}

/// Snapshot, `validate` if the job has one, the job, the gate for an exporting
/// job: the status at the first that fails, `finished` for a job that exports
/// nothing and succeeds.
fn steps(f: &Files<'_>, job: &Job, cancel: &Arc<AtomicBool>) -> io::Result<Status> {
    let source = f.scratch.join("source");
    let (tmp, staging, home) = (
        f.scratch.join("tmp"),
        f.scratch.join("staging"),
        f.scratch.join("home"),
    );
    for dir in [&tmp, &home] {
        fs::create_dir(dir)?;
    }
    // Made before the snapshot, which must not copy a kept one.
    let cache = cache_folder(f)?;
    if f.output {
        fs::create_dir_all(f.root.join(MOCK_OUTPUT))?;
    }
    if f.gate.is_some() {
        fs::create_dir(&staging)?;
        fs::create_dir_all(f.root.join(MOCK_KEYS).parent().expect("a folder"))?;
    }
    snapshot(f.root, &source, f.library)?;
    let cancelled = || cancel.load(Ordering::Relaxed);
    let tmp_env = ("TMPDIR".to_owned(), fsx::utf8(&tmp)?);
    // The environment the server gives `validate` and the job (`engine::base_env`):
    // nothing of the caller's but `PATH` (the server's is its config's) and the
    // locale, and `HOME` in the scratch folder, so the caller's R user library,
    // `~/.Renviron` and `~/.Rprofile` are out of reach as on the server.
    let mut base = vec![
        ("PATH".to_owned(), std::env::var("PATH").unwrap_or_default()),
        ("HOME".to_owned(), fsx::utf8(&home)?),
        tmp_env.clone(),
        ("REG_CPUS".to_owned(), job.cpus.to_string()),
    ];
    base.extend(crate::backend::locale());
    if let Some(lockfile) = f.lockfile {
        warn_r_library(&f.root.join(lockfile), &base, f.scratch);
    }
    if let Some(validate) = &job.validate {
        let validate = Step {
            argv: Step::shell(validate),
            cwd: source.clone(),
            base_env: BaseEnv::Empty,
            env: base.clone(),
            timeout: job.timeout,
            stdout: Some(f.scratch.join("steps.txt")),
            stderr: None,
        };
        match supervise(&validate, &cancelled, &mut |_| {})? {
            End::Exited { code: 0 } => {}
            End::Cancelled => return Ok(Status::Cancelled),
            _ => return Ok(Status::PipelineInvalid),
        }
    }
    let mut env = base;
    let mut var = |k: &str, v: &Path| -> io::Result<()> {
        env.push((k.to_owned(), fsx::utf8(v)?));
        Ok(())
    };
    var("REG_DATA", &f.root.join(MOCK_DATA))?;
    var("REG_CACHE", &cache)?;
    if f.output {
        var("REG_OUTPUT", &f.root.join(MOCK_OUTPUT))?;
    }
    if f.gate.is_some() {
        var("REG_EXPORT", &staging)?;
        var("REG_KEYS", &f.root.join(MOCK_KEYS))?;
    }
    let run = Step {
        argv: Step::shell(&job.run),
        cwd: source,
        base_env: BaseEnv::Empty,
        env,
        timeout: job.timeout,
        stdout: None,
        stderr: None,
    };
    if let Some(status) = mock_job_status(supervise(&run, &cancelled, &mut |_| {})?) {
        return Ok(status);
    }
    let Some(gate) = f.gate else {
        return Ok(Status::Finished);
    };
    let gate_dir = f.scratch.join("gate");
    fs::create_dir(&gate_dir)?;
    let check = Step {
        argv: gate::argv(&Check {
            gate,
            staging: &staging,
            output: &gate_dir.join("export"),
            schema: &f.scratch.join("schema.json"),
            policy: &f.scratch.join("policy.json"),
            source: f.source,
        })?,
        cwd: f.scratch.to_owned(),
        base_env: BaseEnv::Caller,
        env: vec![tmp_env],
        timeout: gate::TIMEOUT,
        stdout: None,
        stderr: None,
    };
    let status = gate::status_for(supervise(&check, &cancelled, &mut |_| {})?);
    warn_near_caps(&gate_dir);
    Ok(status)
}

/// [`gate::job_status`] for a mock run, which has no server config to name an exit
/// code: it says so for a code the server's may name, and goes on after a 10-19 as a
/// server that lists it would.
fn mock_job_status(end: End) -> Option<Status> {
    match end {
        End::Exited { code } if COMPLETED.contains(&code) => {
            eprintln!(
                "reg-run: the job exited {code}: the server config names this code. A server that lists it goes on as here, with its message; one that does not ends the run code_error"
            );
            None
        }
        End::Exited { code } if STOPPED.contains(&code) => {
            eprintln!(
                "reg-run: the job exited {code}: the server config names this code, and the run ends code_error, with its message where the server lists it"
            );
            Some(Status::CodeError)
        }
        _ => gate::job_status(end, &BTreeMap::new()),
    }
}

/// The run's `REG_CACHE`: an empty folder in the scratch folder, or with
/// `--keep-cache` the kept one in the project, made if missing. A server run's cache
/// is in the runner's state folder, never in the project; the kept folder also
/// ignores itself, whatever the project's `.gitignore` says, so no commit carries
/// mock results there. `simplify:` no lock, so two runs at once on one kept cache
/// can damage it (delete it); lock it if that happens.
fn cache_folder(f: &Files<'_>) -> io::Result<PathBuf> {
    let Some(name) = f.kept_cache else {
        let empty = f.scratch.join("cache");
        fs::create_dir(&empty)?;
        return Ok(empty);
    };
    let all = f.root.join(MOCK_CACHE);
    let cache = all.join(name);
    fs::create_dir_all(&cache)?;
    fs::write(all.join(".gitignore"), "*\n")?;
    Ok(cache)
}

/// Mock data can hold a tenth of the real data's combinations, so a mock file past
/// a tenth of a gate cap may pass here and be refused on the server.
const MOCK_SHARE: u64 = 10;

/// The gate report's size statistics (`reg_export_gate/DESIGN.md`, "Reports"); its
/// other keys are not read here.
#[derive(serde::Deserialize)]
struct Report {
    /// Null when the run was refused before the policy loaded.
    caps: Option<Caps>,
    /// Empty on a setup or inventory refusal. A report without the key (a gate
    /// older than the size statistics) reads as empty.
    #[serde(default)]
    files: Vec<ReportFile>,
}

#[derive(serde::Deserialize)]
struct Caps {
    max_file_bytes: u64,
    max_rows: u64,
}

/// Warns of each file past [`MOCK_SHARE`] of a cap, from the gate's report: its
/// staged and written bytes and its rows against the caps in effect. A report
/// with no caps or no files gives none; one that does not read as the gate
/// writes it is said, since its warnings would be lost.
fn warn_near_caps(gate_dir: &Path) {
    let path = gate_dir.join(".diagnostics/export_gate_report.json");
    let Ok(bytes) = fs::read(&path) else {
        // No report: the gate stopped before writing one, and said why.
        return;
    };
    let report = match serde_json::from_slice::<Report>(&bytes) {
        Ok(report) => report,
        Err(e) => {
            return eprintln!(
                "reg-run: {} does not read as the gate's report ({e}): no warning of files near the gate's caps",
                path.display()
            );
        }
    };
    let Some(Caps {
        max_file_bytes: max_bytes,
        max_rows,
    }) = report.caps
    else {
        return;
    };
    let mib = |n: u64| {
        let tenths = n.saturating_mul(10) >> 20;
        format!("{}.{} MiB", tenths / 10, tenths % 10)
    };
    let share = |n: u64, cap: u64| n.saturating_mul(100) / cap.max(1);
    for file in &report.files {
        let name = &file.file;
        let mut near = Vec::new();
        for (what, size) in [
            ("staged", file.staged_bytes),
            ("written", file.written_bytes),
        ] {
            if let Some(n) = size.filter(|n| n.saturating_mul(MOCK_SHARE) > max_bytes) {
                near.push(format!(
                    "{} {what} of the {} cap ({}%)",
                    mib(n),
                    mib(max_bytes),
                    share(n, max_bytes)
                ));
            }
        }
        if let Some(n) = file
            .rows
            .filter(|n| n.saturating_mul(MOCK_SHARE) > max_rows)
        {
            near.push(format!(
                "{n} of the {max_rows} rows cap ({}%)",
                share(n, max_rows)
            ));
        }
        if !near.is_empty() {
            eprintln!(
                "reg-run: {name} is near the gate's caps for real data: {}. Real data can hold ten times mock's combinations, and a file over a cap is refused too_large: split it, or raise the cap in the project's policy",
                near.join(", ")
            );
        }
    }
}

/// Warns of packages in R's own and site libraries that the lockfile does not
/// list. Clearing the environment hides the caller's user library and `R_LIBS*`,
/// but R always reads its own library (where CRAN's R on macOS installs packages
/// for an admin account) and the site libraries its startup files name (Debian's
/// R names them whatever the environment says); the server builds only the
/// lockfile's packages, so a job that loads such a package passes here and fails
/// there. Silent when R or the lockfile cannot be read: the
/// job then says why.
fn warn_r_library(lockfile: &Path, env: &[(String, String)], scratch: &Path) {
    let Some(lock) = fs::read_to_string(lockfile)
        .ok()
        .and_then(|text| crate::packages::Lock::parse(&text).ok())
    else {
        return;
    };
    // Packages with no priority: neither base nor recommended, which every R has.
    let Ok(out) = Command::new("Rscript")
        .args([
            "--vanilla",
            "-e",
            "ip <- installed.packages(c(.Library.site, .Library)); cat(rownames(ip)[is.na(ip[, 'Priority'])], sep = '\\n')",
        ])
        .env_clear()
        .envs(env.iter().map(|(k, v)| (k, v)))
        .current_dir(scratch)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
    else {
        return;
    };
    if !out.status.success() {
        return;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let extra: BTreeSet<&str> = text
        .lines()
        .map(str::trim)
        .filter(|name| !name.is_empty() && !lock.packages.contains_key(*name))
        .collect();
    if !extra.is_empty() {
        eprintln!(
            "reg-run: R's own and site libraries on this machine hold packages {} does not list: {}. A mock run finds them, but the server builds only the lockfile's packages: add each one the pipeline uses to the lockfile",
            lockfile
                .file_name()
                .map_or_else(String::new, |n| n.to_string_lossy().into_owned()),
            shown(&extra)
        );
    }
}

/// The commit `HEAD` names: a mock run's source in its receipt. The copy the
/// job runs on may hold uncommitted files, so it names the commit the work
/// stands on, not exactly the files (a local receipt is never released).
fn head(root: &Path) -> Result<String, String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["rev-parse", "--verify", "--quiet", "HEAD^{commit}"])
        .stderr(Stdio::null())
        .output()
        .map_err(|e| format!("git: {e}"))?;
    let text = String::from_utf8(out.stdout).unwrap_or_default();
    match text.trim() {
        id if out.status.success() && !id.is_empty() => Ok(id.to_owned()),
        _ => Err("no commit yet: commit the project first".to_owned()),
    }
}

/// The root of the git repository around the working directory.
pub(crate) fn toplevel() -> Result<PathBuf, String> {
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

/// A read-only copy of the files git would commit (tracked and untracked, not
/// ignored), so a job that writes into its own source fails here as on the server.
fn snapshot(root: &Path, dest: &Path, library: Option<&str>) -> io::Result<()> {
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
    // A link to the working tree's library at its own path, as the server places
    // the built one; the library itself is the caller's and stays writable.
    // simplify: a job that writes into its library passes here and fails on the
    // server, whose library is read-only; copy the library read-only if a project
    // trips on it (a copy per mock run costs too much for now).
    if let Some(at) = library {
        // A copy that holds anything at the path (a tracked library, a file, a
        // link) is refused whether or not the working tree has a library to link.
        if !fsx::library_path_free(dest, at)? {
            return Err(fsx::library_not_free(at));
        }
        if root.join(at).is_dir() {
            fsx::place_library(dest, at, &root.join(at))?;
        }
    }
    fsx::read_only(dest)
}

/// Up to a dozen names, and how many more.
fn shown(names: &BTreeSet<&str>) -> String {
    const SHOWN: usize = 12;
    let first: Vec<&str> = names.iter().take(SHOWN).copied().collect();
    match names.len().saturating_sub(SHOWN) {
        0 => first.join(", "),
        more => format!("{} and {more} more", first.join(", ")),
    }
}

/// Warns when `[gate]` pins an older version of a stock file than the gate on `PATH`
/// ships, which an updated server refuses as `project_behind`: the project learns it
/// at its mock run. Says nothing when that gate cannot write its stock files.
fn warn_behind(gate: &Path, pins: &GateSpec, out: &Path) {
    let Ok(stock) = crate::config::stock(gate, out, BaseEnv::Caller) else {
        return;
    };
    for (kind, pin) in [("schema", &pins.schema), ("policy", &pins.policy)] {
        if let Some((s, _)) = stock
            .iter()
            .find(|(s, _)| s.is(kind, &pin.name) && s.version > pin.version)
        {
            eprintln!(
                "warning: runner.toml pins {kind} {} version {}; the gate on PATH ships version {}: \
                 re-pin before submitting (the research skill, \"What changed\")",
                pin.name, pin.version, s.version
            );
        }
    }
}
