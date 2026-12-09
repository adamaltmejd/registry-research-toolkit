//! The `reg-run` binary (DESIGN.md, "Commands").
//!
//! - `local <job>`: a mock run of the project around the working directory; prints
//!   the status the server would give. Exit status: 0 when the run would await
//!   review, 10 for any other status (printed), 2 when it cannot start.
//! - `serve [--config FILE]`: the runner, on the server.
//! - `token [--config FILE]`: the human socket's token and the UI's login path.
//! - `log [--config FILE] <run>`: a run's raw logs, for a human on the server.
//! - `submit <project> <ref> <job>`: submits a run at the runner `$REG_RUN_URL` names
//!   and prints its id; with `$REG_RUN_TOKEN_FILE` (the laptop only) as a human.
//! - `wait <run>`: waits for a run at `$REG_RUN_URL` and installs an approved package
//!   into `results/<run>/`. Exit status: 0 installed, 10 a final status with no
//!   release, 11 the run needs a human, 12 no answer for ten minutes, 13 the package
//!   failed verification (each printed), 2 when it cannot start.
//! - `supervise <step dir>` and `hook pre-receive`: internal.
//!
//! The config is `--config`, else `$REG_RUN_CONFIG`, else
//! `~/.config/reg-run/server.toml`. Usage errors exit 2; a server command that
//! fails exits 1 with the reason on stderr.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use reg_run::config::{self, Config};
use reg_run::status::Status;
use reg_run::store::Store;

const USAGE: &str = "usage:
  reg-run local <job>
  reg-run serve [--config FILE]
  reg-run token [--config FILE]
  reg-run log [--config FILE] <run>
  reg-run submit <project> <ref> <job>
  reg-run wait <run>
";

fn usage() -> ExitCode {
    eprint!("{USAGE}");
    ExitCode::from(2)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    // `--config FILE` may follow the command.
    let (command, rest) = match args.split_first() {
        Some((c, rest)) => (*c, rest),
        None => return usage(),
    };
    let (config_flag, rest) = match rest {
        ["--config", file, rest @ ..] => (Some(PathBuf::from(file)), rest),
        rest => (None, rest),
    };
    let config_path = config::path(config_flag);
    let done = |result: Result<(), String>| match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("reg-run: {e}");
            ExitCode::from(1)
        }
    };
    match (command, rest) {
        ("local", [job]) if args.len() == 2 => local(job),
        ("serve", []) => done(reg_run::serve::serve(&config_path)),
        ("token", []) => done(token(&config_path)),
        ("log", [run]) => match run.parse() {
            Ok(id) => done(log(&config_path, id)),
            Err(_) => usage(),
        },
        ("supervise", [dir]) if args.len() == 2 => {
            done(reg_run::backend::run_supervisor(Path::new(dir)).map_err(|e| e.to_string()))
        }
        ("submit", [project, branch, job]) if args.len() == 4 => {
            match reg_run::client::submit(project, branch, job) {
                Ok(id) => {
                    println!("{id}");
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("reg-run: {e}");
                    ExitCode::from(1)
                }
            }
        }
        ("wait", [run]) if args.len() == 2 => match run.parse() {
            Ok(id) => wait(id),
            Err(_) => usage(),
        },
        ("hook", ["pre-receive"]) if args.len() == 2 => reg_run::repo::pre_receive(),
        _ => usage(),
    }
}

fn local(job: &str) -> ExitCode {
    match reg_run::local::run(job) {
        Ok(status) => {
            println!("{status}");
            ExitCode::from(if status == Status::AwaitingReview {
                0
            } else {
                10
            })
        }
        Err(e) => {
            eprintln!("reg-run: {e}");
            ExitCode::from(2)
        }
    }
}

fn store(config_path: &Path) -> Result<Store, String> {
    let config = Config::load(config_path)?;
    Store::open(&config.state).map_err(|e| format!("{}: {e}", config.state.display()))
}

fn token(config_path: &Path) -> Result<(), String> {
    let store = store(config_path)?;
    let token = store.token().map_err(|e| format!("the token: {e}"))?;
    println!("{token}");
    println!(
        "socket: {}",
        reg_run::serve::human_socket(&store.root).display()
    );
    println!("UI: /login?token={token}");
    Ok(())
}

/// A run's logs: `validate`'s stderr, the job's output and each gate run's.
fn log(config_path: &Path, id: u64) -> Result<(), String> {
    let logs = store(config_path)?
        .logs(id)
        .map_err(|e| format!("run {id}: {e}"))?;
    print!("{logs}");
    Ok(())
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
        Waited::Final(status, note) => {
            println!("{status}");
            if let Some(note) = note {
                println!("note: {note}");
            }
        }
        Waited::NeedsHuman(status) => println!("{status}: waiting for a human; run wait again"),
        Waited::NoAnswer => println!("no answer from the runner for ten minutes"),
        Waited::BadPackage(e) => {
            println!("the package failed verification, nothing installed: {e}");
        }
    }
    ExitCode::from(waited.code())
}
