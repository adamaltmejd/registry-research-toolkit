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
use std::io::Write as _;
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::client::Client;

/// How often the runs that need a human are looked at.
const POLL: Duration = Duration::from_secs(30);
/// The pause before the forwards are opened again.
const RECONNECT: Duration = Duration::from_secs(5);
/// How long ssh has to bind its forwards before the first request.
const SETTLE: Duration = Duration::from_secs(3);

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

fn ssh(server: &str) -> Command {
    let mut cmd = Command::new("ssh");
    cmd.args(["-o", "BatchMode=yes"]).arg(server);
    cmd
}

fn remote(server: &str) -> Result<Remote, String> {
    let out = ssh(server)
        .args(["reg-run", "token"])
        .stdin(Stdio::null())
        .output()
        .map_err(|e| format!("ssh: {e}"))?;
    if !out.status.success() {
        return Err(format!("ssh {server} reg-run token failed"));
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut lines = text.lines();
    let token = lines.next().unwrap_or_default().trim().to_owned();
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

fn keep_token(path: &PathBuf, token: &str) -> Result<(), String> {
    let _ = fs::remove_file(path);
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    file.write_all(token.as_bytes())
        .map_err(|e| format!("{}: {e}", path.display()))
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

/// Runs until stopped (Ctrl-C).
///
/// # Errors
/// When the server cannot be reached at the start, or the token cannot be kept.
pub fn connect(server: &str, port: u16, agent: &str) -> Result<(), String> {
    let remote = remote(server)?;
    let file = token_file(server)?;
    keep_token(&file, &remote.token)?;
    let url = format!("http://127.0.0.1:{port}");
    let client = Client::new(&url, Some(remote.token.clone()))?;
    let quoted = format!("'{}'", file.display().to_string().replace('\'', "'\\''"));
    let mut announced = false;
    let mut told = BTreeSet::new();
    loop {
        // Both addresses must be free before ssh takes them: a listener already
        // there (another connect, any local service) would get the token.
        for address in [format!("127.0.0.1:{port}"), agent.to_owned()] {
            std::net::TcpListener::bind(&address).map_err(|e| {
                format!("{address} is taken ({e}): choose others with --port and --agent")
            })?;
        }
        let mut forwards = ssh(server)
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
        // ssh binds or exits (`ExitOnForwardFailure`) within its start; only a forward
        // that is still up after it is asked for runs.
        let mut next = Instant::now() + SETTLE;
        while matches!(forwards.try_wait(), Ok(None)) {
            if Instant::now() >= next {
                next = Instant::now() + POLL;
                if let Ok((200, body)) = client.get("/runs") {
                    if !announced {
                        announced = true;
                        println!("reg-run: the UI is {url}/login?token={}", remote.token);
                        println!(
                            "reg-run: for the CLI and git: export REG_RUN_URL={url} REG_RUN_TOKEN_FILE={quoted}"
                        );
                        println!("reg-run: the agent route forwards to {agent}");
                    }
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
            }
            std::thread::sleep(Duration::from_secs(1));
        }
        eprintln!("reg-run: the forwards to {server} closed; opening them again");
        std::thread::sleep(RECONNECT);
    }
}
