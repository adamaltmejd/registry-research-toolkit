//! `reg-run connect <server>` (DESIGN.md, "Commands"), on the laptop: it owns the
//! ssh forwards, restores them after a dropped connection or sleep, keeps the
//! human token in a laptop file, and raises a notification when a run needs a
//! human.
//!
//! The ssh host is the laptop's own (`~/.ssh/config`), never one from a file the
//! box's shells load. The human socket is forwarded to one loopback TCP port for the
//! browser, the CLI and the human git remote; the agent socket to the address the
//! agent route forwards into the box. Both need the server's sshd to forward to
//! Unix sockets (DESIGN.md, "Open questions", 1).

use std::collections::BTreeSet;
use std::fs;
use std::io::{IsTerminal as _, Read as _};
use std::os::unix::fs::DirBuilderExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tokio::signal::unix::SignalKind;

use crate::client::Client;
use crate::{fsx, signal};

/// How often the runs that need a human are looked at, and the token fetched again
/// at most.
const POLL: Duration = Duration::from_secs(30);
/// The pause before the forwards are opened again.
const RECONNECT: Duration = Duration::from_secs(5);
/// How long ssh has to bind its forwards before the first request.
const SETTLE: Duration = Duration::from_secs(3);
/// How long one look at the runs may take, so a stop is not held up by it.
const REQUEST: Duration = Duration::from_secs(5);
/// How often a wait looks at the stop flag.
const SLICE: Duration = Duration::from_millis(100);

/// The ports `connect` forwards to, by default: the human socket's and the
/// agent socket's.
pub const HUMAN_PORT: u16 = 7650;
pub const AGENT_ADDRESS: &str = "127.0.0.1:7651";

/// What `reg-run token` prints on the server.
struct Remote {
    token: String,
    human: String,
    agent: String,
}

/// An ssh child, stopped and reaped when it goes out of scope: on a signal, an
/// error or a panic. Ctrl-C reaches it through the terminal's process group, but a
/// launchd stop or a logout signals the laptop command alone, and a forward left
/// behind keeps the addresses a new `connect` needs.
pub(crate) struct Ssh(pub(crate) Child);

impl Drop for Ssh {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn ssh(server: &str) -> Command {
    let mut cmd = Command::new("ssh");
    cmd.args(["-o", "BatchMode=yes", "-o", "ConnectTimeout=10"])
        .arg(server);
    cmd
}

/// Sleeps for `time`, or until stopped.
fn pause(time: Duration, stopped: &dyn Fn() -> bool) {
    let end = Instant::now() + time;
    while !stopped() {
        let left = end.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        std::thread::sleep(left.min(SLICE));
    }
}

/// `reg-run token` on the server, given up (the ssh child stopped) once stopped.
fn remote(server: &str, stopped: &dyn Fn() -> bool) -> Result<Remote, String> {
    let mut child = Ssh(ssh(server)
        .args(["reg-run", "token"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| format!("ssh: {e}"))?);
    // Its output, three short lines, fits the pipe while it runs.
    let status = loop {
        if stopped() {
            return Err("stopped".into());
        }
        match child.0.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => std::thread::sleep(SLICE),
            Err(e) => return Err(format!("ssh: {e}")),
        }
    };
    if !status.success() {
        return Err(format!("ssh {server} reg-run token failed"));
    }
    let mut text = String::new();
    if let Some(mut out) = child.0.stdout.take() {
        out.read_to_string(&mut text)
            .map_err(|e| format!("ssh: {e}"))?;
    }
    let token = text.lines().next().unwrap_or_default().trim().to_owned();
    let field = |key: &str| {
        text.lines()
            .find_map(|l| l.strip_prefix(key))
            .map(|v| v.trim().to_owned())
            .ok_or_else(|| format!("reg-run token on {server} gave no {key}"))
    };
    if !reg_core::is_sha256_hex(&token) {
        return Err(format!("reg-run token on {server} gave no token"));
    }
    Ok(Remote {
        token,
        human: field("human:")?,
        agent: field("agent:")?,
    })
}

/// The laptop file that keeps a server's token: mode 0600, in a 0700 folder
/// outside any folder the agent box mounts.
pub(crate) fn token_file(server: &str) -> Result<PathBuf, String> {
    if server.is_empty()
        || !server
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    {
        return Err(format!("not an ssh host name: {server:?}"));
    }
    let home = std::env::var_os("HOME").ok_or("HOME is not set")?;
    let dir = PathBuf::from(home).join(".config/reg-run");
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)
        .map_err(|e| format!("{}: {e}", dir.display()))?;
    Ok(dir.join(format!("{server}.token")))
}

/// Replaces the token file whole, so `submit` or `packages` never reads it missing
/// or part-written.
fn keep_token(path: &Path, token: &str) -> Result<(), String> {
    fsx::write_private(path, token.as_bytes()).map_err(|e| format!("{}: {e}", path.display()))
}

/// A notification for a human: macOS's own where there is one, else a line.
fn notify(text: &str) {
    println!("reg-run: {text}");
    if cfg!(target_os = "macos") {
        let script = format!(
            "display notification \"{}\" with title \"reg-run\"",
            text.replace(['"', '\\'], "")
        );
        let _ = Command::new("osascript").args(["-e", &script]).status();
    }
}

/// The forwards, once both addresses are free: a listener already there (another
/// connect, any local service) would get the token.
fn open(server: &str, port: u16, agent: &str, remote: &Remote) -> Result<Ssh, String> {
    for address in [format!("127.0.0.1:{port}"), agent.to_owned()] {
        std::net::TcpListener::bind(&address).map_err(|e| {
            format!("{address} is taken ({e}): choose others with --port and --agent")
        })?;
    }
    let child = ssh(server)
        .args([
            "-N",
            "-o",
            "ExitOnForwardFailure=yes",
            "-o",
            "ServerAliveInterval=15",
            "-o",
            "ServerAliveCountMax=2",
            "-L",
            &format!("127.0.0.1:{port}:{}", remote.human),
            "-L",
            &format!("{agent}:{}", remote.agent),
        ])
        .stdin(Stdio::null())
        .spawn()
        .map_err(|e| format!("ssh: {e}"))?;
    Ok(Ssh(child))
}

/// A notification for each run that needs a human, once per run and status.
fn notify_runs(body: &serde_json::Value, told: &mut BTreeSet<(u64, String)>) {
    for run in body["runs"].as_array().into_iter().flatten() {
        let key = (run["id"].as_u64().unwrap_or(0), run["status"].to_string());
        if told.insert(key) {
            notify(&format!(
                "run {} of {} is {}",
                run["id"],
                run["project"].as_str().unwrap_or_default(),
                run["status"].as_str().unwrap_or_default()
            ));
        }
    }
}

/// The addresses, once the forwards answer. The login link holds the token, so it
/// is printed whole only when given the token (a terminal), never into a log.
fn announce(url: &str, token: Option<&str>, quoted: &str, agent: &str) {
    match token {
        Some(token) => println!("reg-run: the UI is {url}/login?token={token}"),
        None => println!("reg-run: the UI is {url}/login?token= followed by the token in {quoted}"),
    }
    println!("reg-run: for the CLI and git: export REG_RUN_URL={url} REG_RUN_TOKEN_FILE={quoted}");
    println!("reg-run: the agent route forwards to {agent}");
}

/// Prints why the token could not be renewed, when the reason is new.
fn report(said: &mut Option<String>, reason: String) {
    if said.as_deref() != Some(reason.as_str()) {
        eprintln!("reg-run: {reason}");
        *said = Some(reason);
    }
}

/// Runs until stopped by SIGINT, SIGTERM or SIGHUP.
///
/// # Errors
/// When the server cannot be reached at the start, or the token cannot be kept.
pub fn connect(server: &str, port: u16, agent: &str) -> Result<(), String> {
    let stop = signal::flag_on(&[
        SignalKind::interrupt(),
        SignalKind::terminate(),
        SignalKind::hangup(),
    ]);
    let stopped = || stop.load(Ordering::Relaxed);
    let first = match remote(server, &stopped) {
        _ if stopped() => return Ok(()),
        first => first?,
    };
    let file = token_file(server)?;
    keep_token(&file, &first.token)?;
    let mut last_fetch = Instant::now();
    let mut token = first.token.clone();
    let url = format!("http://127.0.0.1:{port}");
    let mut client = Client::with_timeout(&url, Some(token.clone()), REQUEST)?;
    let quoted = format!("'{}'", file.display().to_string().replace('\'', "'\\''"));
    // The login link holds the token: only a terminal gets it, never a log.
    let terminal = std::io::stdout().is_terminal();
    let mut announced = false;
    let mut said = None;
    // A token installed and not yet answered for.
    let mut validating = false;
    let mut told = BTreeSet::new();
    while !stopped() {
        let mut forwards = open(server, port, agent, &first)?;
        // ssh binds or exits (`ExitOnForwardFailure`) within its start; only a forward
        // that is still up after it is asked for runs.
        let mut next = Instant::now() + SETTLE;
        while matches!(forwards.0.try_wait(), Ok(None)) && !stopped() {
            // One clock per poll: a slow request never skips the next fetch.
            let now = Instant::now();
            if now >= next {
                next = now + POLL;
                match client.get("/runs") {
                    Ok((200, body)) => {
                        said = None;
                        validating = false;
                        if !announced {
                            announced = true;
                            announce(&url, terminal.then_some(token.as_str()), &quoted, agent);
                        }
                        notify_runs(&body, &mut told);
                    }
                    Ok((401, _)) => {
                        // A just-installed token refused is said first, whatever the
                        // fetch timer says.
                        let installed = std::mem::take(&mut validating);
                        if installed {
                            report(
                                &mut said,
                                format!("{server} refuses the new token in {quoted}"),
                            );
                        }
                        // The server's token was replaced: fetch it again, at most
                        // once per poll whatever reopens the forwards.
                        if now.duration_since(last_fetch) < POLL {
                            if !installed {
                                report(
                                    &mut said,
                                    format!("{server} refuses the token in {quoted}"),
                                );
                            }
                        } else {
                            last_fetch = now;
                            let fetched = remote(server, &stopped);
                            if stopped() {
                                break;
                            }
                            match fetched {
                                Ok(fresh) if fresh.token != token => {
                                    keep_token(&file, &fresh.token)?;
                                    token = fresh.token;
                                    client =
                                        Client::with_timeout(&url, Some(token.clone()), REQUEST)?;
                                    said = None;
                                    announced = false;
                                    validating = true;
                                    next = Instant::now();
                                    println!(
                                        "reg-run: {server} has a new token; {quoted} now holds it"
                                    );
                                }
                                // The same token, its refusal already said above.
                                Ok(_) if installed => {}
                                Ok(_) => report(
                                    &mut said,
                                    format!("{server} refuses the token `reg-run token` gives"),
                                ),
                                Err(e) => report(&mut said, e),
                            }
                        }
                    }
                    _ => {}
                }
            }
            pause(Duration::from_secs(1), &stopped);
        }
        if !stopped() {
            eprintln!("reg-run: the forwards to {server} closed; opening them again");
            pause(RECONNECT, &stopped);
        }
    }
    Ok(())
}
