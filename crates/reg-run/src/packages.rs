//! `reg-run packages <server> <project> <ref>` (DESIGN.md, "Package installs"), on
//! the laptop, by a human: the lockfile's change since the project's last built
//! environment, an approval, the queue held until nothing runs, then the server's
//! sync with a proxy on the laptop as its only way out, behind one `ssh -R`.
//! The queue is released at the end, also on a failure.
//!
//! The proxy takes `CONNECT` to the package repository's hosts (the server
//! config's) on port 443 and nothing else, straight or through the laptop's own
//! HTTP proxy (`crate::upstream`).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, BufReader, IsTerminal as _, Write as _};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::time::Duration;

use serde_json::Value;

use crate::client::Client;
use crate::connect::{Ssh, token_file};
use crate::fsx;
use crate::upstream::{self, Upstream};

/// The port on the server's loopback the sync's proxy is forwarded to.
pub const REMOTE_PORT: u16 = 7652;
/// The longest a sync may take, and so its request.
const SYNC: Duration = Duration::from_hours(2);
/// How long ssh has to bind its forward.
const SETTLE: Duration = Duration::from_secs(3);

/// Runs the install; `Ok(None)` when the human declined it.
///
/// # Errors
/// What failed: a refusal's code, or the transport.
pub fn packages(
    server: &str,
    port: u16,
    project: &str,
    branch: &str,
) -> Result<Option<String>, String> {
    // Before the approval: an unusable proxy setting fails here, not mid-sync.
    let upstream = Upstream::from_env()?;
    let token = std::fs::read_to_string(token_file(server)?)
        .map_err(|e| format!("no token for {server}: run reg-run connect {server} first ({e})"))?;
    let url = format!("http://127.0.0.1:{port}");
    let client = Client::with_timeout(&url, Some(token.trim().to_owned()), SYNC)?;
    let (status, info) = client.get(&format!(
        "/projects/{project}/environment?ref={}",
        fsx::percent_encode(branch)
    ))?;
    if status != 200 {
        return Err(refusal(&info));
    }
    if info["ready"] == true {
        println!("the environment of {project} at {branch} is built already");
        return Ok(Some(info["key"].as_str().unwrap_or_default().to_owned()));
    }
    let lines = package_lines(&info)?;
    println!(
        "{}",
        if info["previous"].is_string() {
            "Packages changed since the last built environment:"
        } else {
            "No environment of this project is built yet. Packages:"
        }
    );
    for line in &lines {
        println!("{line}");
    }
    print!("Install these packages for {project} on {server}? [y/N] ");
    std::io::stdout().flush().map_err(|e| e.to_string())?;
    let mut answer = String::new();
    let read = std::io::stdin()
        .read_line(&mut answer)
        .map_err(|e| e.to_string())?;
    if read == 0 {
        println!();
        if std::io::stdin().is_terminal() {
            return Ok(None);
        }
        let flag = if port == crate::connect::HUMAN_PORT {
            String::new()
        } else {
            format!(" --port {port}")
        };
        return Err(format!(
            "no answer was read; a human confirms the install in a terminal: run `reg-run packages {server} {project} {branch}{flag}` there"
        ));
    }
    if !matches!(answer.trim(), "y" | "Y" | "yes") {
        return Ok(None);
    }
    let hosts: Vec<String> = info["hosts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|h| h.as_str().map(str::to_owned))
        .collect();
    let mut hold = None;
    let result = install(&client, server, project, &info, hosts, upstream, &mut hold);
    // Released whatever happened, once the tunnel is closed.
    if let Some(id) = hold {
        let _ = client.delete(&format!("/hold/{id}"));
    }
    result.map(Some)
}

fn refusal(answer: &Value) -> String {
    let code = answer["error"].as_str().unwrap_or("runner_error");
    match answer["log"].as_str() {
        // A failed sync: its last lines say why.
        Some(log) => format!("refused: {code}; the sync's last lines:\n{log}"),
        None => format!("refused: {code}"),
    }
}

/// A parsed `rv.lock`: its `[[packages]]` tables by name, and the other top-level keys.
struct Lock {
    packages: BTreeMap<String, toml::Table>,
    rest: toml::Table,
}

impl Lock {
    fn parse(lockfile: &str) -> Result<Self, String> {
        let mut rest: toml::Table = lockfile
            .parse()
            .map_err(|e| format!("the lockfile does not parse: {e}"))?;
        let Some(toml::Value::Array(entries)) = rest.remove("packages") else {
            return Err("the lockfile has no `packages` array".into());
        };
        let mut packages = BTreeMap::new();
        for entry in entries {
            let toml::Value::Table(table) = entry else {
                return Err("the lockfile has a `packages` entry that is not a table".into());
            };
            let name = table.get("name").and_then(toml::Value::as_str);
            if name.is_none() || table.get("version").and_then(toml::Value::as_str).is_none() {
                return Err("the lockfile has a package without a string name and version".into());
            }
            let name = name.unwrap_or_default().to_owned();
            if packages.insert(name.clone(), table).is_some() {
                return Err(format!("the lockfile lists the package {name} twice"));
            }
        }
        Ok(Self { packages, rest })
    }
}

fn version(table: &toml::Table) -> &str {
    table
        .get("version")
        .and_then(toml::Value::as_str)
        .unwrap_or_default()
}

/// What the human approves, as lines: the lockfile's packages for the first
/// environment, else its change since the project's last built environment.
fn package_lines(info: &Value) -> Result<Vec<String>, String> {
    let lockfile = info["lockfile"]
        .as_str()
        .ok_or("the runner's answer has no lockfile")?;
    let lock = Lock::parse(lockfile)?;
    let Some(previous) = info["previous"].as_str() else {
        return Ok(lock
            .packages
            .iter()
            .map(|(name, p)| format!("{name} {}", version(p)))
            .collect());
    };
    let previous = Lock::parse(previous)?;
    let mut lines = Vec::new();
    for (name, new) in &lock.packages {
        match previous.packages.get(name) {
            None => lines.push(format!("{name} {}", version(new))),
            Some(old) if version(old) != version(new) => {
                lines.push(format!("{name} {} -> {}", version(old), version(new)));
            }
            Some(old) if old != new => {
                lines.push(format!("{name} {} (source changed)", version(new)));
            }
            Some(_) => {}
        }
    }
    for (name, old) in &previous.packages {
        if !lock.packages.contains_key(name) {
            lines.push(format!("{name} {} (removed)", version(old)));
        }
    }
    if lines.is_empty() {
        // No package differs, yet the key changed: the other top-level keys differ.
        let keys: BTreeSet<&String> = lock.rest.keys().chain(previous.rest.keys()).collect();
        let changed: Vec<&str> = keys
            .into_iter()
            .filter(|k| lock.rest.get(*k) != previous.rest.get(*k))
            .map(String::as_str)
            .collect();
        lines.push(if changed.is_empty() {
            "no package or lockfile key changed: the environment's key changed for another reason (toolchain, sync, library or lockfile formatting)".to_owned()
        } else {
            format!("no package changed; changed lockfile keys: {}", changed.join(", "))
        });
    }
    Ok(lines)
}

fn install(
    client: &Client,
    server: &str,
    project: &str,
    info: &Value,
    hosts: Vec<String>,
    upstream: Option<Upstream>,
    hold: &mut Option<u64>,
) -> Result<String, String> {
    loop {
        let body = serde_json::json!({ "hold": *hold });
        let (status, answer) = client.post("/hold", &body)?;
        if status != 200 {
            return Err(refusal(&answer));
        }
        *hold = answer["hold"].as_u64();
        if answer["idle"] == true {
            break;
        }
        println!("waiting for the running runs to end");
    }
    let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
    let local = listener.local_addr().map_err(|e| e.to_string())?.port();
    std::thread::spawn(move || proxy(&listener, &hosts, upstream.as_ref()));
    let mut tunnel = Ssh(Command::new("ssh")
        .args([
            "-o",
            "BatchMode=yes",
            "-o",
            "ExitOnForwardFailure=yes",
            "-N",
            "-R",
        ])
        .arg(format!("127.0.0.1:{REMOTE_PORT}:127.0.0.1:{local}"))
        .arg(server)
        .stdin(Stdio::null())
        .spawn()
        .map_err(|e| format!("ssh: {e}"))?);
    std::thread::sleep(SETTLE);
    if !matches!(tunnel.0.try_wait(), Ok(None)) {
        return Err(format!("the tunnel to {server} did not open"));
    }
    // The commit and key the human reviewed: the server refuses a stale preview.
    let body = serde_json::json!({
        "hold": *hold,
        "commit": info["commit"],
        "key": info["key"],
        "proxy": format!("http://127.0.0.1:{REMOTE_PORT}"),
    });
    let (status, answer) = client.post(&format!("/projects/{project}/environment"), &body)?;
    // The tunnel closes before the hold is released.
    drop(tunnel);
    match (status, answer["key"].as_str()) {
        (200, Some(key)) => Ok(key.to_owned()),
        _ => Err(refusal(&answer)),
    }
}

/// The CONNECT-only proxy: each connection names one of `hosts` on port 443, or
/// is refused.
fn proxy(listener: &TcpListener, hosts: &[String], upstream: Option<&Upstream>) {
    for client in listener.incoming().flatten() {
        let (hosts, upstream) = (hosts.to_vec(), upstream.cloned());
        std::thread::spawn(move || {
            let _ = tunnel_one(client, &hosts, upstream.as_ref());
        });
    }
}

fn tunnel_one(
    mut client: TcpStream,
    hosts: &[String],
    route: Option<&Upstream>,
) -> std::io::Result<()> {
    let mut reader = BufReader::new(client.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    // The request's headers, up to the blank line.
    let mut header = String::new();
    while reader.read_line(&mut header)? > 2 {
        header.clear();
    }
    let target = line
        .strip_prefix("CONNECT ")
        .and_then(|rest| rest.split(' ').next())
        .and_then(|t| t.rsplit_once(':'))
        .filter(|(host, port)| *port == "443" && hosts.iter().any(|h| h == host));
    let Some((host, _)) = target else {
        client.write_all(b"HTTP/1.1 403 Forbidden\r\n\r\n")?;
        return client.shutdown(Shutdown::Both);
    };
    // Reported here, on the laptop: the server's sync sees only a failed download.
    let upstream = match upstream::connect(route, host) {
        Ok(stream) => stream,
        Err(e) => {
            eprintln!("reg-run: package proxy: {e}");
            client.write_all(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")?;
            return client.shutdown(Shutdown::Both);
        }
    };
    client.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")?;
    let (mut up_read, mut up_write) = (upstream.try_clone()?, upstream);
    let mut down_write = client;
    // Bytes the reader buffered past the headers belong to the tunnel.
    let buffered = reader.buffer().to_vec();
    up_write.write_all(&buffered)?;
    let mut down_read = reader.into_inner();
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut down_read, &mut up_write);
        let _ = up_write.shutdown(Shutdown::Write);
    });
    std::io::copy(&mut up_read, &mut down_write)?;
    down_write.shutdown(Shutdown::Write)
}
