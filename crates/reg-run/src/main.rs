//! The `reg-run` binary (DESIGN.md, "Commands").
//!
//! - `local <job> [--keep-cache]`: a mock run of the project around the working
//!   directory, with an empty cache or, with `--keep-cache`, the one kept from earlier
//!   such runs; prints the status the server would give. Exit status: 0 when the run
//!   would await review or end `finished`, 10 for any other status (printed), 2 when
//!   it cannot start.
//! - `serve [--config FILE]`: the runner, on the server.
//! - `session [--config FILE] list` and `session [--config FILE] revoke --all`: on
//!   the server, over ssh from any machine: the laptop sessions, and ending them all
//!   (DESIGN.md, "Sessions").
//! - `tunnel [--config FILE]`: on the server, run by `connect` and `packages` over ssh
//!   (internal): the tunnel's streams on stdin and stdout (`reg_run::tunnel`).
//! - `log [--config FILE] [-f] <run>`: a run's raw logs, for a human on the server;
//!   with `-f`, followed until the run is no longer queued, running or awaiting its
//!   start.
//! - `keys [--config FILE] new-epoch <project>`: arms the project's next exporting real run to
//!   start a new cell-key epoch; refused while a run of the project is queued or
//!   running.
//! - `gate [--config FILE]`: the pinned gate (DESIGN.md, "The gate pin"); `gate
//!   [--config FILE] pin <binary>` pins `binary`, which the runner takes at its next
//!   start or reload.
//! - `submit <project> <ref> <job> [--cache <name>]`: submits a run at the runner
//!   `$REG_RUN_URL` names (the box's agent route, or on the laptop `connect`'s agent
//!   address, `http://127.0.0.1:7651` by default) and prints its id, and its page's
//!   address on stderr. A run already final prints why on stderr and exits 10.
//!   `--cache` names the store this run alone uses.
//! - `wait <run>`: waits for a run (at `$REG_RUN_URL`) and installs an approved package
//!   into `results/<run>/`, recorded in `results/manifest.json`. Exit status: 0
//!   installed or `finished`, 10 any other final status, 11 the run awaits review, 12 no
//!   answer for ten minutes, 13 the package failed verification, 14 the status
//!   answer is not the contract (each printed), 2 when it cannot start or cannot
//!   record an installed run.
//! - `cancel <run>`: cancels a run this agent submitted (at `$REG_RUN_URL`)
//!   while it is queued, awaiting its start or running. Exit
//!   status: 0 cancelled (a running one stops shortly), 1 refused or unreachable (printed).
//! - `connect <server> [--port NUMBER] [--agent ADDRESS] [--no-open]`: on the laptop,
//!   reg-run's tunnel to the server and its listeners (the human socket on
//!   127.0.0.1:NUMBER, 7650 by default; the agent socket on ADDRESS, 127.0.0.1:7651),
//!   one laptop session for the run (its tokens and the human address kept in the config
//!   folder, the session ended and the token file deleted at its stop); when a run
//!   needs a human it says so in the terminal and rings its bell, and it opens the UI
//!   logged in unless `--no-open`.
//! - `open <server> [--no-open]`: on the laptop while `connect` runs: a new one-time
//!   login page for a browser, opened, or with `--no-open` its path printed.
//! - `packages <server> <project> <ref> [--git-source <package>=<path>]...`: on the
//!   laptop: installs the environment of the commit's lockfile on the server, after
//!   pushing a git source's pinned commit the server lacks from a local clone (exit 0
//!   built, 1 declined or failed).
//! - `remote <server> <project>`: on the laptop, in the project's folder: the human
//!   git remote, named after the server, with `credential` as its helper.
//! - `update <server> [--rollback]`: on the laptop, by a human at a terminal: the
//!   server's reg-run and gate moved to the latest release (`gh` downloads and checks
//!   them), after one y/N; pins the new gate, restarts or reloads and checks the
//!   reg-run that runs. `--rollback` puts back what the last update replaced.
//! - `credential <server> <operation>`: git's credential helper (internal).
//! - `--version`: the toolkit release the binary ships in.
//! - `config-dir`: the config folder, absolute (DESIGN.md, "The config folder"):
//!   `$XDG_CONFIG_HOME/reg-run` when that is absolute, else `~/.config/reg-run`; on a
//!   second line its real path, when a symlinked ancestor makes it differ.
//! - `supervise <step dir>` and `hook pre-receive`: internal.
//!
//! The config is `--config`, else `$REG_RUN_CONFIG`, else `server.toml` in the
//! config folder. A server command but `serve` whose config is not a running
//! runner's is refused (DESIGN.md, "The config folder"). Usage errors exit 2; a
//! server command that fails exits 1 with the reason on stderr. Any server-side
//! process (`serve`, a supervisor, `keys`) exits 3 at once when a state
//! change is visible but cannot be flushed to disk (`fsx::fatal`).

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use reg_run::config::{self, Config};
use reg_run::status::Status;
use reg_run::store::Store;

/// Each subcommand's usage line; `-h`/`--help` and the usage errors print from here.
const COMMANDS: &[(&str, &str)] = &[
    (
        "local",
        "reg-run local <job> [--keep-cache]\n    --keep-cache keeps the job's cache in .regkit/mock-cache/ between mock runs, to test \
         that a second run skips finished steps",
    ),
    ("serve", "reg-run serve [--config FILE]"),
    (
        "session",
        "reg-run session [--config FILE] list\n  reg-run session [--config FILE] revoke --all\n    on the server (over ssh from any machine): the laptop sessions; revoke ends them all, \
         every connect and browser logged out",
    ),
    (
        "tunnel",
        "reg-run tunnel [--config FILE]\n    internal: what reg-run connect and packages run over ssh",
    ),
    ("keys", "reg-run keys [--config FILE] new-epoch <project>"),
    ("gate", "reg-run gate [--config FILE] [pin <binary>]"),
    (
        "connect",
        "reg-run connect <server> [--port <number>] [--agent <address>] [--no-open]",
    ),
    (
        "open",
        "reg-run open <server> [--no-open]\n    while reg-run connect runs: logs a browser in (a second browser, or one that lost its \
         login); --no-open prints the login page instead",
    ),
    (
        "packages",
        "reg-run packages <server> <project> <ref> [--git-source <package>=<path>]...\n    \
         builds the commit's environment on the server; a git source's pinned commit the server \
         lacks is pushed from the clone at <path>, or one found beside the project",
    ),
    (
        "remote",
        "reg-run remote <server> <project>\n    adds a git remote named after the server, whose credential helper is reg-run, \
         so `git push <server>` works while `reg-run connect` runs",
    ),
    ("update", "reg-run update <server> [--rollback]"),
    (
        "config-dir",
        "reg-run config-dir\n    prints reg-run's folder (the laptop's session tokens and connection, the server's config), \
         then its real path when a symlink leads there",
    ),
    ("log", "reg-run log [--config FILE] [-f] <run>"),
    (
        "submit",
        "reg-run submit <project> <ref> <job> [--cache <name>]\n    --cache: the store this \
         run alone uses as $REG_CACHE, in place of the job's; a new name is empty",
    ),
    ("wait", "reg-run wait <run>"),
    ("cancel", "reg-run cancel <run>"),
];

fn usage_text(command: Option<&str>) -> String {
    let lines: String = COMMANDS
        .iter()
        .filter(|(name, _)| command.is_none() || command == Some(name))
        .flat_map(|(_, line)| ["  ", line, "\n"])
        .collect();
    let version = if command.is_none() {
        "  reg-run --version\n"
    } else {
        ""
    };
    format!("usage:\n{lines}{version}")
}

fn usage() -> ExitCode {
    eprint!("{}", usage_text(None));
    ExitCode::from(2)
}

/// Only the explicit forms: `help`, `help <command>`, `-h`/`--help` alone, and
/// `-h`/`--help` as a subcommand's first argument. Later arguments may be values
/// (a git branch can be named `--help`), so they are never scanned. The usage goes to
/// stdout and nothing runs.
fn help(args: &[&str]) -> Option<ExitCode> {
    let known = |c: &str| COMMANDS.iter().any(|(name, _)| *name == c);
    let command = match args {
        ["help" | "-h" | "--help"] => None,
        ["help", c] | [c, "-h" | "--help", ..] if known(c) => Some(*c),
        _ => return None,
    };
    print!("{}", usage_text(command));
    Some(ExitCode::SUCCESS)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    if let Some(code) = help(&args) {
        return code;
    }
    // `--config FILE` may follow the command.
    let (command, rest) = match args.split_first() {
        Some((c, rest)) => (*c, rest),
        None => return usage(),
    };
    let (config_flag, rest) = match rest {
        ["--config", file, rest @ ..] => (Some(PathBuf::from(file)), rest),
        rest => (None, rest),
    };
    let has_config = config_flag.is_some();
    let config_path = || config::path(config_flag.clone());
    // Every server command but `serve` (DESIGN.md, "The config folder"). A `--config`
    // names its file, so only a path from the environment is compared.
    let server_config = || {
        let path = config_path()?;
        if !has_config {
            reg_run::runners::check(&path)?;
        }
        Ok::<_, String>(path)
    };
    let done = |result: Result<(), String>| match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("reg-run: {e}");
            ExitCode::from(1)
        }
    };
    match (command, rest) {
        ("--version", []) if args.len() == 1 => {
            println!("reg-run {}", env!("REG_SHOWN_VERSION"));
            ExitCode::SUCCESS
        }
        ("local", [job]) if args.len() == 2 => local(job, false),
        ("local", [job, "--keep-cache"]) if args.len() == 3 => local(job, true),
        ("config-dir", []) if args.len() == 1 => done(config_dir()),
        ("serve", []) => done(config_path().and_then(|p| reg_run::serve::serve(&p))),
        ("session", ["list"] | ["revoke", "--all"]) => {
            done(server_config().and_then(|p| session(&p, rest.len() == 2)))
        }
        ("open", [server, flag @ ..]) if !has_config && matches!(flag, [] | ["--no-open"]) => {
            done(reg_run::connect::open(server, flag.is_empty()))
        }
        ("tunnel", []) => done(server_config().and_then(|p| reg_run::tunnel::serve(&p))),
        ("keys", ["new-epoch", project]) => {
            done(server_config().and_then(|p| new_epoch(&p, project)))
        }
        ("gate", []) => done(server_config().and_then(|p| show_pin(&p))),
        ("gate", ["pin", binary]) => done(server_config().and_then(|p| pin(&p, Path::new(binary)))),
        ("packages", [server, project, branch, flags @ ..]) => match git_source_flags(flags) {
            Some(clones) => packages(server, project, branch, &clones),
            None => usage(),
        },
        ("connect", [server, flags @ ..]) => match connect_flags(flags) {
            Some((port, agent, open)) => {
                done(config_path().and_then(|p| connect(server, port, agent, open, &p)))
            }
            None => usage(),
        },
        ("remote", [server, project]) => done(reg_run::client::remote(server, project)),
        ("update", [server, flags @ ..]) if !has_config => {
            update(server, flags).map_or_else(usage, done)
        }
        ("credential", [server, operation]) => done(reg_run::client::credential(server, operation)),
        ("log", [run]) => match run.parse() {
            Ok(id) => done(server_config().and_then(|p| log(&p, id))),
            Err(_) => usage(),
        },
        ("log", ["-f", run]) => match run.parse() {
            Ok(id) => done(server_config().and_then(|p| follow(&p, id))),
            Err(_) => usage(),
        },
        ("supervise", [dir]) if args.len() == 2 => {
            done(reg_run::backend::run_supervisor(Path::new(dir)).map_err(|e| e.to_string()))
        }
        ("submit", [project, branch, job]) if !has_config => submit(project, branch, job, None),
        ("submit", [project, branch, job, "--cache", cache]) if !has_config => {
            submit(project, branch, job, Some(cache))
        }
        ("wait", [run]) if !has_config => match run.parse() {
            Ok(id) => wait(id),
            Err(_) => usage(),
        },
        ("cancel", [run]) if !has_config => match run.parse() {
            Ok(id) => done(reg_run::client::cancel(id)),
            Err(_) => usage(),
        },
        ("hook", ["pre-receive"]) if args.len() == 2 => reg_run::repo::pre_receive(),
        _ => usage(),
    }
}

/// `packages`, its outcome as the exit status.
fn packages(
    server: &str,
    project: &str,
    branch: &str,
    clones: &std::collections::BTreeMap<String, PathBuf>,
) -> ExitCode {
    match reg_run::packages::packages(server, project, branch, clones) {
        Ok(Some(key)) => {
            println!("environment {key} is built");
            ExitCode::SUCCESS
        }
        Ok(None) => {
            println!("not installed");
            ExitCode::from(1)
        }
        Err(e) => {
            eprintln!("reg-run: {e}");
            ExitCode::from(1)
        }
    }
}

/// `update <server>` or `update <server> --rollback`; `None` for any other flags.
fn update(server: &str, flags: &[&str]) -> Option<Result<(), String>> {
    match flags {
        [] => Some(reg_run::update::update(server)),
        ["--rollback"] => Some(reg_run::update::rollback(server)),
        _ => None,
    }
}

/// `--git-source <package>=<path>` flags, any number; `None` for anything else.
fn git_source_flags(flags: &[&str]) -> Option<std::collections::BTreeMap<String, PathBuf>> {
    let mut clones = std::collections::BTreeMap::new();
    for pair in flags.chunks(2) {
        let ["--git-source", value] = pair else {
            return None;
        };
        let (package, path) = value.split_once('=')?;
        if package.is_empty() || path.is_empty() {
            return None;
        }
        clones.insert(package.to_owned(), PathBuf::from(path));
    }
    Some(clones)
}

/// `connect`, after a note if `reg-run remote`'s credential helper is gone.
fn connect(server: &str, port: u16, agent: &str, open: bool, config: &Path) -> Result<(), String> {
    if let Some(note) = reg_run::client::missing_helper(server) {
        eprintln!("reg-run: {note}");
    }
    reg_run::connect::connect(server, port, agent, open, config)
}

/// `connect`'s flags, in any order: the port, the agent address, and `--no-open`.
fn connect_flags<'a>(mut flags: &[&'a str]) -> Option<(u16, &'a str, bool)> {
    let mut port = reg_run::connect::HUMAN_PORT;
    let mut agent = reg_run::connect::AGENT_ADDRESS;
    let mut open = true;
    loop {
        flags = match flags {
            [] => return Some((port, agent, open)),
            ["--port", value, rest @ ..] => {
                port = value.parse().ok()?;
                rest
            }
            ["--agent", value, rest @ ..] => {
                agent = value;
                rest
            }
            ["--no-open", rest @ ..] => {
                open = false;
                rest
            }
            _ => return None,
        };
    }
}

fn local(job: &str, keep_cache: bool) -> ExitCode {
    match reg_run::local::run(job, keep_cache) {
        Ok(status) => {
            println!("{status}");
            ExitCode::from(
                if matches!(status, Status::AwaitingReview | Status::Finished) {
                    0
                } else {
                    10
                },
            )
        }
        Err(e) => {
            eprintln!("reg-run: {e}");
            ExitCode::from(2)
        }
    }
}

fn store(config_path: &Path) -> Result<Store, String> {
    let config = Config::load_unpinned(config_path)?;
    Store::open(&config.state).map_err(|e| format!("{}: {e}", config.state.display()))
}

/// `session list` or `session revoke --all`, on the server.
fn session(config_path: &Path, revoke: bool) -> Result<(), String> {
    let config = Config::load_unpinned(config_path)?;
    reg_run::sessions::command(&config.state, revoke)
}

/// A run's logs: `validate`'s stderr, the job's output and each gate run's.
fn log(config_path: &Path, id: u64) -> Result<(), String> {
    let logs = store(config_path)?
        .logs(id)
        .map_err(|e| format!("run {id}: {e}"))?;
    print!("{logs}");
    Ok(())
}

/// `reg-run log -f <run>`: the logs so far, then what each log gains, until the run
/// has left `queued`, `running` and `awaiting_start_approval`; a log's heading
/// comes once, when it first appears. The bytes are written as the job wrote them.
fn follow(config_path: &Path, id: u64) -> Result<(), String> {
    use std::io::{Seek as _, SeekFrom, Write as _};
    let store = store(config_path)?;
    let mut offsets: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    let mut out = std::io::stdout().lock();
    loop {
        // Read before the logs: the last pass after the run leaves these
        // statuses has everything its steps wrote.
        let live = matches!(
            store
                .load_run(id)
                .map_err(|e| format!("run {id}: {e}"))?
                .status,
            Status::Queued | Status::Running | Status::AwaitingStartApproval
        );
        for (name, path) in store.log_files(id).map_err(|e| format!("run {id}: {e}"))? {
            if !offsets.contains_key(&name) {
                writeln!(out, "== {name}").map_err(|e| e.to_string())?;
                offsets.insert(name.clone(), 0);
            }
            let offset = offsets.entry(name.clone()).or_default();
            let mut file = std::fs::File::open(&path).map_err(|e| format!("{name}: {e}"))?;
            file.seek(SeekFrom::Start(*offset))
                .map_err(|e| format!("{name}: {e}"))?;
            *offset += std::io::copy(&mut file, &mut out).map_err(|e| format!("{name}: {e}"))?;
        }
        out.flush().map_err(|e| e.to_string())?;
        if !live {
            return Ok(());
        }
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
}

fn submit(project: &str, branch: &str, job: &str, cache: Option<&str>) -> ExitCode {
    match reg_run::client::submit(project, branch, job, cache) {
        Ok(placed) => {
            println!("{}", placed.id);
            eprintln!("run page: {}", placed.page);
            // Final at submission: nothing to wait for. Exit 10, as `wait` does.
            let Some((status, details)) = placed.ended else {
                return ExitCode::SUCCESS;
            };
            eprintln!("run {} is already final: {status}", placed.id);
            if let Some(text) =
                reg_run::project::explain(status, details.mismatch.as_deref(), project, branch)
            {
                eprintln!("{status}: {text}");
            }
            ExitCode::from(10)
        }
        Err(e) => {
            eprintln!("reg-run: {e}");
            ExitCode::from(1)
        }
    }
}

fn wait(id: u64) -> ExitCode {
    use reg_run::client::Waited;
    let waited = match reg_run::client::wait(id) {
        Ok(waited) => waited,
        Err(e) => {
            eprintln!("reg-run: {e}");
            return ExitCode::from(2);
        }
    };
    match &waited {
        Waited::Installed(path) => println!("approved: installed in {}", path.display()),
        Waited::Finished(note) => {
            println!("finished: the run succeeded and released nothing");
            if let Some(note) = note {
                println!("note: {note}");
            }
        }
        Waited::Final(status, details, note) => {
            println!("{status}");
            if *status == reg_run::status::Status::Interrupted {
                println!("{}", reg_run::status::interrupted(details.job_started));
            }
            for f in &details.findings {
                println!("finding: {}", reg_run::gate::describe(f));
            }
            for f in &details.files {
                println!("size: {}", reg_run::gate::describe_size(f));
            }
            // The status answer names no project or ref.
            if let Some(text) = reg_run::project::explain(
                *status,
                details.mismatch.as_deref(),
                "<project>",
                "<ref>",
            ) {
                println!("{status}: {text}");
            }
            if let Some(note) = note {
                println!("note: {note}");
            }
        }
        Waited::NeedsHuman(status) => {
            println!("{status}: waiting for a human review; run wait again");
        }
        Waited::NoAnswer => println!("no answer from the runner for ten minutes"),
        Waited::InvalidAnswer => {
            println!("the runner's status answer is not valid: nothing shown, nothing installed");
        }
        Waited::BadPackage(e) => {
            println!("the package failed verification, nothing installed: {e}");
        }
    }
    ExitCode::from(waited.code())
}

/// `reg-run keys new-epoch <project>` (DESIGN.md, "Cell keys"): on the server, by a
/// human, with no real run of the project in flight. The runner starts the next
/// exporting real run with `REG_NEW_EPOCH=1` and disarms it as that run starts.
fn new_epoch(config_path: &Path, project: &str) -> Result<(), String> {
    let config = Config::load_unpinned(config_path)?;
    if !config.projects.contains_key(project) {
        return Err(format!("no project {project:?} in the config"));
    }
    let store = Store::open(&config.state).map_err(|e| e.to_string())?;
    // Held while it checks and arms: no run goes into flight in between.
    let _queue = store.project_lock(project).map_err(|e| e.to_string())?;
    let runs = store.load_runs().map_err(|e| e.to_string())?;
    if let Some(run) = runs
        .values()
        .find(|r| r.project == project && matches!(r.status, Status::Queued | Status::Running))
    {
        return Err(format!(
            "run {} of {project} is {}: arm a new epoch when no run of it is queued or running",
            run.id, run.status
        ));
    }
    store.request_epoch(project).map_err(|e| e.to_string())?;
    println!("the next exporting real run of {project} starts a new key epoch");
    Ok(())
}

fn print_pin(pin: &reg_run::config::GatePin, old: Option<&reg_run::config::GatePin>) {
    println!("binary: {}", pin.binary.display());
    println!("sha256: {}", pin.sha256);
    println!("version: {}", pin.version);
    println!("{}", pin.stock_line(old));
}

/// `reg-run gate`: the pin, as the runner reads it at its next start or reload.
fn show_pin(config_path: &Path) -> Result<(), String> {
    let config = Config::load_unpinned(config_path)?;
    let pin = reg_run::config::GatePin::read(&config.state)?
        .ok_or("no gate is pinned: run `reg-run gate pin <binary>`")?;
    print_pin(&pin, None);
    Ok(())
}

/// `reg-run gate pin <binary>` (DESIGN.md, "The gate pin"): the one way a gate is
/// pinned, by `update` and by a human alike. The stock line shows each stock file's
/// version change against the pin it replaces.
fn pin(config_path: &Path, binary: &Path) -> Result<(), String> {
    let config = Config::load_unpinned(config_path)?;
    // Checked before the state folder is opened, so a refused gate writes nothing.
    let staged = reg_run::config::GatePin::stage(binary, &config.projects)?;
    let store =
        Store::open(&config.state).map_err(|e| format!("{}: {e}", config.state.display()))?;
    // The folder checks the runner's start and reload make, on the running runs'
    // recorded folders too: a pin the reload would refuse is refused here first, so
    // `update` never reports a gate the runner does not take.
    let runs = store
        .load_runs()
        .map_err(|e| format!("{}: {e}", config.state.display()))?;
    reg_run::folders::Folders::scan(&config, reg_run::folders::running_folders(&runs))?;
    // A pin from before the stock list has none to compare.
    let old = reg_run::config::GatePin::read(&store.root).ok().flatten();
    let pin = staged.install(&store.root)?;
    print_pin(&pin, old.as_ref());
    println!("pinned: the runner takes it at its next start or reload (SIGHUP)");
    Ok(())
}

/// `reg-run config-dir`: the folder, then its real path when that differs (the
/// project-setup skill writes deny rules for both).
fn config_dir() -> Result<(), String> {
    let dir = config::dir()?;
    let real = config::real(&dir)?;
    println!("{}", dir.display());
    if real != dir {
        println!("{}", real.display());
    }
    Ok(())
}
