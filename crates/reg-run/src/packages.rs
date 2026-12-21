//! `reg-run packages <server> <project> <ref>` (DESIGN.md, "Package installs"), on
//! the laptop, by a human: the lockfile's change since the project's last built
//! environment, an approval, then the server's sync with a proxy on the laptop as its
//! only way out. When nothing runs it holds the queue as before; when runs are
//! running it lists them and asks to continue now (no queue hold), wait until they
//! finish, or stop (non-interactive calls wait). The preview runs over `connect`'s
//! listener when `connect` runs; the install over a tunnel of the command's own (one
//! login, after the yes), whose listener on the server's `127.0.0.1:7652` relays to
//! the proxy. The install slot is released at the end, also on a failure or Ctrl-C,
//! which stops the server's sync; a package host the laptop cannot reach ends the
//! sync with that reason.
//!
//! The proxy takes `CONNECT` to the package repository's hosts (the server
//! config's) on port 443 and nothing else, straight or through the laptop's own
//! HTTP proxy (`crate::upstream`).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, BufReader, IsTerminal as _, Write as _};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use tokio::signal::unix::SignalKind;

use serde_json::Value;

use crate::connect::{Session, own_session, session};
use crate::engine::RunningRun;
use crate::upstream::{self, Upstream};
use crate::{fsx, signal};

/// The port on the server's loopback the sync's proxy is forwarded to.
pub const REMOTE_PORT: u16 = 7652;
/// The longest a sync may take, and so its request.
const SYNC: Duration = Duration::from_hours(2);
/// The pause before a package host is tried again, once.
const RETRY: Duration = Duration::from_secs(2);
/// How often a wait looks at the stop flag and the proxy.
const SLICE: Duration = Duration::from_millis(100);
/// How long the server has to close the package listener.
const CLOSE: Duration = Duration::from_secs(10);

/// Runs the install; `Ok(None)` when the human declined it.
///
/// `clones` names a local clone for a git source by its package name
/// (`--git-source <package>=<path>`), to push a pinned commit the server lacks.
///
/// # Errors
/// What failed: a refusal's code, or the transport.
pub fn packages(
    server: &str,
    project: &str,
    branch: &str,
    clones: &BTreeMap<String, PathBuf>,
) -> Result<Option<String>, String> {
    // Before the approval: an unusable proxy setting fails here, not mid-sync.
    let upstream = Upstream::from_env()?;
    // From here a Ctrl-C stops the command, never kills it: its own tunnel
    // closes, and once the install has begun, the server's sync and the hold go too.
    let stop = signal::flag_on(&[SignalKind::interrupt(), SignalKind::terminate()]);
    let session = session(server, SYNC, &|| stop.load(Ordering::Relaxed))?;
    let client = session.client().clone();
    let path = format!(
        "/projects/{project}/environment?ref={}",
        fsx::percent_encode(branch)
    );
    let (status, info) = {
        let client = client.clone();
        signal::until_stopped(&stop, move || client.get(&path)).ok_or("stopped")??
    };
    if status != 200 {
        return Err(refusal(&info));
    }
    if info["ready"] == true {
        println!("the environment of {project} at {branch} is built already");
        return Ok(Some(info["key"].as_str().unwrap_or_default().to_owned()));
    }
    let lockfile = info["lockfile"]
        .as_str()
        .ok_or("the runner's answer has no lockfile")?;
    let lock = Lock::parse(lockfile)?;
    let lines = package_lines(&lock, &info)?;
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
    let ask = |question: &str| confirm(question, &stop, &format!("{server} {project} {branch}"));
    let sources = lock.git_sources();
    if !sources.is_empty() {
        println!("Git sources, which the sync reads from the server's own repositories:");
        for s in &sources {
            println!("{} {} {}", s.package, s.url, s.commit);
        }
        if !git_sources_on_server(
            &session, server, project, branch, &info, &sources, clones, &ask,
        )? {
            return Ok(None);
        }
    }
    if !ask(&format!(
        "Install these packages for {project} on {server}?"
    ))? {
        return Ok(None);
    }
    // When preview ran over `connect` and stdin is a terminal, check for running
    // runs before opening `packages`' own tunnel so choosing stop costs no extra
    // ssh login.
    let pre_choice = match check_running(&session, server, &stop)? {
        Some(OnRunning::Stop) => return Ok(None),
        choice => choice,
    };
    // The install's listener needs a tunnel of the command's own: one login, also
    // while `connect` runs.
    let session = if session.tunnel().is_some() {
        session
    } else {
        drop(session);
        own_session(server, SYNC, &|| stop.load(Ordering::Relaxed))?
    };
    let hosts: Vec<String> = info["hosts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|h| h.as_str().map(str::to_owned))
        .collect();
    let mut held = Held::default();
    let result = install(
        &session, server, project, &info, hosts, upstream, pre_choice, &mut held, &stop,
    );
    // Released whatever happened, once the listener is closed: a release while the
    // sync runs stops it.
    let released = match (held.hold, held.listening) {
        (None, _) => Ok(()),
        (Some(_), true) => Err(format!(
            "the package listener on {server} would not close: the listener closes as this command's tunnel ends; the install slot then ends within 30 minutes"
        )),
        (Some(id), false) => match session
            .client()
            .delete(&format!("/hold/{id}"))
            .map_err(String::from)
        {
            Ok(204) => Ok(()),
            Ok(code) => Err(format!(
                "the server did not release the install slot ({code}); it ends within 30 minutes"
            )),
            Err(e) => Err(format!(
                "the install slot was not released ({e}); it ends within 30 minutes"
            )),
        },
    };
    match (result, released) {
        (Ok(key), Ok(())) => Ok(key),
        (Err(e), Ok(())) if held.hold.is_some() => Err(format!(
            "{e}\nThe install on {server} is stopped and its hold released"
        )),
        (Ok(_), Err(e)) | (Err(e), Ok(())) => Err(e),
        (Err(e), Err(r)) => Err(format!("{e}\n{r}")),
    }
}

/// What the human chose when runs are already running on the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OnRunning {
    Continue,
    Wait,
    Stop,
}

/// Closed answer to `GET /hold`.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct HoldStatusAnswer {
    running: Vec<RunningRun>,
}

/// Closed answer to `POST /hold` when a slot was acquired or renewed.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct HeldAnswer {
    hold: u64,
    idle: bool,
    running: Vec<RunningRun>,
}

/// Closed answer to `POST /hold` in `if_idle` mode when runs are running and no slot
/// was taken.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BusyAnswer {
    idle: bool,
    running: Vec<RunningRun>,
}

fn valid_running(running: &[RunningRun]) -> bool {
    running
        .iter()
        .all(|r| r.id > 0 && reg_core::is_slug(&r.project) && !r.state.is_empty())
}

fn decode_object<T: serde::de::DeserializeOwned>(value: Value, what: &str) -> Result<T, String> {
    if !value.is_object() {
        return Err(format!("the runner's {what} answer is not valid"));
    }
    serde_json::from_value(value).map_err(|_| format!("the runner's {what} answer is not valid"))
}

/// Checks for running runs over `connect`'s session before opening `packages`' own
/// tunnel, so choosing stop costs no extra ssh login.
fn check_running(
    session: &Session,
    server: &str,
    stop: &Arc<AtomicBool>,
) -> Result<Option<OnRunning>, String> {
    if session.tunnel().is_some() || !std::io::stdin().is_terminal() {
        return Ok(None);
    }
    let client = session.client().clone();
    let (status, answer) =
        signal::until_stopped(stop, move || client.get("/hold")).ok_or("stopped")??;
    if status != 200 {
        return Err(refusal(&answer));
    }
    let parsed: HoldStatusAnswer = decode_object(answer, "/hold")?;
    if !valid_running(&parsed.running) {
        return Err("the runner's /hold answer is not valid".into());
    }
    if parsed.running.is_empty() {
        Ok(None)
    } else {
        ask_on_running(&parsed.running, server, stop).map(Some)
    }
}

/// Lists the running runs, states the risk of installing beside them, and asks
/// continue now / wait / stop. Without a terminal, waits (today's behaviour).
fn ask_on_running(
    running: &[RunningRun],
    server: &str,
    stop: &Arc<AtomicBool>,
) -> Result<OnRunning, String> {
    if !std::io::stdin().is_terminal() {
        return Ok(OnRunning::Wait);
    }
    println!("Runs currently running on {server}:");
    for run in running {
        println!("  run {} ({}): {}", run.id, run.project, run.state);
    }
    println!("Installing now opens a route from the server to the package hosts while they run.");
    loop {
        print!("Continue now, wait until they finish, or stop? [c/w/s] ");
        std::io::stdout().flush().map_err(|e| e.to_string())?;
        let Some(answered) = signal::until_stopped(stop, || {
            let mut answer = String::new();
            std::io::stdin().read_line(&mut answer).map(|n| (n, answer))
        }) else {
            println!();
            return Ok(OnRunning::Stop);
        };
        let (read, answer) = answered.map_err(|e| e.to_string())?;
        if read == 0 {
            println!();
            return Ok(OnRunning::Stop);
        }
        match answer.trim().to_ascii_lowercase().as_str() {
            "c" | "continue" | "continue now" => return Ok(OnRunning::Continue),
            "w" | "wait" => return Ok(OnRunning::Wait),
            "s" | "stop" => return Ok(OnRunning::Stop),
            _ => println!("Please answer c (continue now), w (wait), or s (stop)."),
        }
    }
}

/// What an install holds on the server: its install slot (which excludes other
/// installs, and holds the queue only in wait/idle mode), and whether the package
/// listener is open.
#[derive(Default)]
struct Held {
    hold: Option<u64>,
    listening: bool,
}

fn refusal(answer: &Value) -> String {
    let code = answer["error"].as_str().unwrap_or("runner_error");
    if let (Some(holder), Some(left)) = (answer["holder"].as_str(), answer["seconds_left"].as_u64())
    {
        return format!(
            "refused: held: {holder}'s package install occupies the server's install slot; it is freed when that install finishes or is stopped, at the latest in {} min",
            left.div_ceil(60)
        );
    }
    match answer["log"].as_str() {
        // A failed sync: its last lines say why.
        Some(log) => format!("refused: {code}; the sync's last lines:\n{log}"),
        None => format!("refused: {code}"),
    }
}

/// Asks `question` with `[y/N]`: `Ok(false)` on a no, a Ctrl-C or an end of input in a
/// terminal; with no terminal to answer, it says where to run the command (`args`).
fn confirm(question: &str, stop: &Arc<AtomicBool>, args: &str) -> Result<bool, String> {
    print!("{question} [y/N] ");
    std::io::stdout().flush().map_err(|e| e.to_string())?;
    // Ctrl-C at the prompt is a no.
    let Some(answered) = signal::until_stopped(stop, || {
        let mut answer = String::new();
        std::io::stdin().read_line(&mut answer).map(|n| (n, answer))
    }) else {
        println!();
        return Ok(false);
    };
    let (read, answer) = answered.map_err(|e| e.to_string())?;
    if read == 0 {
        println!();
        if std::io::stdin().is_terminal() {
            return Ok(false);
        }
        return Err(format!(
            "no answer was read; a human confirms the install in a terminal: run `reg-run packages {args}` there"
        ));
    }
    Ok(matches!(answer.trim(), "y" | "Y" | "yes"))
}

/// A lockfile package fetched with git: rv's `source = { git, sha }`.
struct GitSource {
    package: String,
    url: String,
    commit: String,
}

/// Checks that the server's repository for each git source holds its pinned
/// commit (DESIGN.md, "Package installs"), and offers to push one it lacks from a
/// local clone: the one `clones` names, or a folder beside the project named after
/// the package or the repository. `Ok(false)` when the human declined a push.
///
/// # Errors
/// Why the sync would fail on a git source, with the command that fixes it.
#[allow(clippy::too_many_arguments)]
fn git_sources_on_server(
    session: &Session,
    server: &str,
    project: &str,
    branch: &str,
    info: &Value,
    sources: &[GitSource],
    clones: &BTreeMap<String, PathBuf>,
    ask: &dyn Fn(&str) -> Result<bool, String>,
) -> Result<bool, String> {
    let has = |repo: &str, commit: &str| -> Result<bool, String> {
        match session.client().get(&format!(
            "/git-dependencies/{repo}/commits/{}",
            fsx::percent_encode(commit)
        ))? {
            (204, _) => Ok(true),
            (404, answer) if answer["error"] == "commit_not_found" => Ok(false),
            (_, answer) => Err(refusal(&answer)),
        }
    };
    for s in sources {
        let (package, url, commit) = (&s.package, &s.url, &s.commit);
        // The sync's `insteadOf` maps a dependency's URL exactly as the config writes it.
        let repo = info["git_dependencies"]
            .as_object()
            .and_then(|deps| deps.iter().find(|(_, u)| u.as_str() == Some(url)))
            .map(|(name, _)| name.clone())
            .ok_or_else(|| {
                format!(
                    "{package}: the server keeps no repository for {url}, so the sync cannot fetch it. \
                     The server's admin adds it to the runner's config (`[git_dependencies.<name>]` with \
                     `url = \"{url}\"`) and reloads the runner; then run `reg-run packages {server} {project} {branch}` again"
                )
            })?;
        if has(&repo, commit)? {
            continue;
        }
        let fix = format!(
            "reg-run packages {server} {project} {branch} --git-source {package}=<a local clone of {url}>"
        );
        let clone = match clones.get(package) {
            Some(path) if holds(path, commit) => path.clone(),
            Some(path) => {
                return Err(format!(
                    "{package}: {} is not a git clone that holds commit {commit}",
                    path.display()
                ));
            }
            None => find_clone(package, &repo, url, commit).ok_or_else(|| {
                format!(
                    "{package}: the server's repository {repo} lacks commit {commit}, so the sync would fail. \
                     Push it from a local clone that holds the commit: {fix}"
                )
            })?,
        };
        if !ask(&format!(
            "The server's repository {repo} lacks commit {commit} of {package}. Push it from {}?",
            clone.display()
        ))? {
            return Ok(false);
        }
        // After the y/N: the git token goes only to the runner the preview used.
        session.push_commit(&clone, &repo, commit)?;
        if !has(&repo, commit)? {
            return Err(format!(
                "{package}: the push ended, yet the server's repository {repo} still lacks commit {commit}"
            ));
        }
    }
    Ok(true)
}

/// Whether `path` is a git clone of its own that holds `commit`.
fn holds(path: &Path, commit: &str) -> bool {
    path.join(".git").exists()
        && std::process::Command::new("git")
            .arg("-C")
            .arg(path)
            .args(["cat-file", "-e", &format!("{commit}^{{commit}}")])
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
}

/// A clone beside the project's folder that holds `commit`, named after the
/// package, the server's repository or the URL's last part.
fn find_clone(package: &str, repo: &str, url: &str, commit: &str) -> Option<PathBuf> {
    let parent = crate::local::toplevel().ok()?.parent()?.to_path_buf();
    let last = url.trim_end_matches('/').rsplit('/').next()?;
    let last = last.strip_suffix(".git").unwrap_or(last);
    [package, repo, last]
        .into_iter()
        .filter(|name| !name.is_empty() && *name != "." && *name != "..")
        .map(|name| parent.join(name))
        .find(|path| holds(path, commit))
}

/// A parsed `rv.lock`: its `[[packages]]` tables by name, and the other top-level keys.
pub(crate) struct Lock {
    pub(crate) packages: BTreeMap<String, toml::Table>,
    rest: toml::Table,
}

impl Lock {
    pub(crate) fn parse(lockfile: &str) -> Result<Self, String> {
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

    /// The packages fetched with git, with their URL and pinned commit.
    fn git_sources(&self) -> Vec<GitSource> {
        self.packages
            .iter()
            .filter_map(|(name, table)| {
                let source = table.get("source")?.as_table()?;
                Some(GitSource {
                    package: name.clone(),
                    url: source.get("git")?.as_str()?.to_owned(),
                    commit: source.get("sha")?.as_str()?.to_owned(),
                })
            })
            .collect()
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
fn package_lines(lock: &Lock, info: &Value) -> Result<Vec<String>, String> {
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

/// Why the install stopped early: a Ctrl-C, or a package host the laptop cannot
/// reach (the proxy's first such failure, after its retry).
type Failed = Arc<Mutex<Option<String>>>;

/// Acquires the server's install slot according to `pre_choice` (and the user's
/// answer when `if_idle` finds live runs). Returns `Ok(None)` if the user chose
/// stop.
fn acquire_slot(
    session: &Session,
    server: &str,
    project: &str,
    key: Option<&str>,
    pre_choice: Option<OnRunning>,
    held: &mut Held,
    stop: &Arc<AtomicBool>,
) -> Result<Option<u64>, String> {
    let stopped = || stop.load(Ordering::Relaxed);
    let stopped_text = || "stopped".to_owned();
    let mut mode = match pre_choice {
        Some(OnRunning::Continue) => "now",
        Some(OnRunning::Stop) => return Ok(None),
        None if std::io::stdin().is_terminal() => "if_idle",
        Some(OnRunning::Wait) | None => "wait",
    };
    // Each request answers within a minute; a Ctrl-C is acted on at its answer, so
    // the hold it takes is known and released.
    loop {
        let mut body = serde_json::json!({ "hold": held.hold, "mode": mode });
        if let Some(key) = key {
            body["project"] = Value::String(project.to_owned());
            body["key"] = Value::String(key.to_owned());
        }
        let (status, answer) = session.client().post("/hold", &body)?;
        if status != 200 {
            return Err(refusal(&answer));
        }
        match mode {
            "now" => {
                let parsed: HeldAnswer = decode_object(answer, "/hold")?;
                if !valid_running(&parsed.running) {
                    return Err("the runner's /hold answer is not valid".into());
                }
                held.hold = Some(parsed.hold);
                if stopped() {
                    return Err(stopped_text());
                }
                return Ok(Some(parsed.hold));
            }
            "wait" => {
                let parsed: HeldAnswer = decode_object(answer, "/hold")?;
                if !valid_running(&parsed.running) {
                    return Err("the runner's /hold answer is not valid".into());
                }
                held.hold = Some(parsed.hold);
                if stopped() {
                    return Err(stopped_text());
                }
                if parsed.idle {
                    return Ok(Some(parsed.hold));
                }
                println!("waiting for the running runs to end");
            }
            "if_idle" => {
                if answer.is_object() && answer.get("hold").is_some() {
                    let parsed: HeldAnswer = decode_object(answer, "/hold")?;
                    if !parsed.idle || !valid_running(&parsed.running) {
                        return Err("the runner's /hold answer is not valid".into());
                    }
                    held.hold = Some(parsed.hold);
                    if stopped() {
                        return Err(stopped_text());
                    }
                    return Ok(Some(parsed.hold));
                }
                let parsed: BusyAnswer = decode_object(answer, "/hold")?;
                if parsed.idle || parsed.running.is_empty() || !valid_running(&parsed.running) {
                    return Err("the runner's /hold answer is not valid".into());
                }
                if stopped() {
                    return Err(stopped_text());
                }
                match ask_on_running(&parsed.running, server, stop)? {
                    OnRunning::Continue => mode = "now",
                    OnRunning::Wait => mode = "wait",
                    OnRunning::Stop => return Ok(None),
                }
            }
            _ => unreachable!("hold mode is closed"),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn install(
    session: &Session,
    server: &str,
    project: &str,
    info: &Value,
    hosts: Vec<String>,
    upstream: Option<Upstream>,
    pre_choice: Option<OnRunning>,
    held: &mut Held,
    stop: &Arc<AtomicBool>,
) -> Result<Option<String>, String> {
    let stopped = || stop.load(Ordering::Relaxed);
    let stopped_text = || "stopped".to_owned();
    let Some(hold_id) = acquire_slot(
        session,
        server,
        project,
        info["key"].as_str(),
        pre_choice,
        held,
        stop,
    )?
    else {
        return Ok(None);
    };
    let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
    let local = listener.local_addr().map_err(|e| e.to_string())?;
    let failed: Failed = Arc::default();
    let proxy_failed = failed.clone();
    std::thread::spawn(move || proxy(&listener, &hosts, upstream.as_ref(), &proxy_failed));
    let listening = session
        .tunnel()
        .ok_or("no tunnel of its own")?
        .listen(local)?;
    held.listening = true;
    // The commit and key the human reviewed: the server refuses a stale preview.
    let body = serde_json::json!({
        "hold": hold_id,
        "commit": info["commit"],
        "key": info["key"],
        "proxy": format!("http://127.0.0.1:{REMOTE_PORT}"),
    });
    let (tx, rx) = mpsc::channel();
    let client = session.client().clone();
    let path = format!("/projects/{project}/environment");
    std::thread::spawn(move || {
        let _ = tx.send(client.post(&path, &body).map_err(String::from));
    });
    let answered = loop {
        if stopped() {
            break Err(stopped_text());
        }
        if let Some(reason) = failed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            break Err(format!(
                "{reason}\nThe laptop could not reach a package host, so the sync on {server} is stopped. Check the laptop's network (and its proxy settings), then run packages again"
            ));
        }
        match rx.recv_timeout(SLICE) {
            Ok(answer) => break answer,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break Err("runner_error".into()),
        }
    };
    // The listener closes before the hold is released.
    match listening.close(CLOSE) {
        Ok(()) => held.listening = false,
        Err(e) => eprintln!("reg-run: the package listener on {server} did not close: {e}"),
    }
    let (status, answer) = answered?;
    match (status, answer["key"].as_str()) {
        (200, Some(key)) => Ok(Some(key.to_owned())),
        _ => Err(refusal(&answer)),
    }
}

/// The CONNECT-only proxy: each connection names one of `hosts` on port 443, or
/// is refused.
fn proxy(listener: &TcpListener, hosts: &[String], upstream: Option<&Upstream>, failed: &Failed) {
    for client in listener.incoming().flatten() {
        let (hosts, upstream, failed) = (hosts.to_vec(), upstream.cloned(), failed.clone());
        std::thread::spawn(move || {
            let _ = tunnel_one(client, &hosts, upstream.as_ref(), &failed);
        });
    }
}

fn tunnel_one(
    mut client: TcpStream,
    hosts: &[String],
    route: Option<&Upstream>,
    failed: &Failed,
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
    // Tried twice (a first lookup or connect fails now and then); a second failure
    // ends the install with its reason, said here on the laptop: the server's sync
    // sees only a failed download.
    let upstream = match upstream::connect(route, host).or_else(|_| {
        std::thread::sleep(RETRY);
        upstream::connect(route, host)
    }) {
        Ok(stream) => stream,
        Err(e) => {
            eprintln!("reg-run: package proxy: {e}");
            failed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get_or_insert(format!("package proxy: {e}"));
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
