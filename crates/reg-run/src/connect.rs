//! `reg-run connect <server>` (DESIGN.md, "Commands"), on the laptop: it keeps
//! reg-run's own ssh connection (`crate::ssh`) with the forwards on it, opens it
//! again after a dropped connection or sleep, keeps the human token and the
//! runner's address in laptop files, and raises a notification when a run needs a
//! human. [`session`] gives the laptop's one-off commands the runner, through
//! `connect`'s forward or a connection of their own.
//!
//! The ssh host is the laptop's own (`~/.ssh/config`), never one from a file the
//! box's shells load. The human socket is forwarded to one loopback TCP port for the
//! browser, the CLI and the human git remote; the agent socket to the address the
//! agent route forwards into the box. Both need the server's sshd to forward to
//! Unix sockets (DESIGN.md, "Open questions", 1).

use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tokio::signal::unix::SignalKind;

use crate::client::{Client, ClientError};
use crate::ssh::{Connection, Failure};
use crate::{fsx, signal};

/// How often the runs that need a human are looked at, and the token fetched again
/// at most.
const POLL: Duration = Duration::from_secs(30);
/// The first pause before connecting again; it doubles on each failure in a row
/// up to [`RECONNECT_MAX`].
const RECONNECT: Duration = Duration::from_secs(5);
const RECONNECT_MAX: Duration = Duration::from_mins(5);
/// Failed connections in a row after which `connect` stops: about half an hour.
const ATTEMPTS: u32 = 10;
/// How long one look at the runs may take, so a stop is not held up by it.
const REQUEST: Duration = Duration::from_secs(5);
/// How long a new forward has to answer.
const SETTLE: Duration = Duration::from_secs(10);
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

/// The laptop's reg-run folder, `~/.config/reg-run` (mode 0700, outside any folder
/// the agent box mounts), for a server named as an ssh host. It holds the token and
/// ssh's control sockets, so a folder that is not the account's own and private is
/// refused, not used.
pub(crate) fn laptop_dir(server: &str) -> Result<PathBuf, String> {
    // A leading `-` would read as an ssh or git option, a leading `.` as a hidden
    // or relative name.
    if !server.starts_with(|c: char| c.is_ascii_alphanumeric())
        || !server
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    {
        return Err(format!("not an ssh host name: {server:?}"));
    }
    let home = std::env::var_os("HOME").ok_or("HOME is not set")?;
    let dir = PathBuf::from(home).join(".config/reg-run");
    let shown = dir.display();
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)
        .map_err(|e| format!("{shown}: {e}"))?;
    let meta = fs::symlink_metadata(&dir).map_err(|e| format!("{shown}: {e}"))?;
    if !meta.is_dir() || meta.uid() != nix::unistd::geteuid().as_raw() || meta.mode() & 0o077 != 0 {
        return Err(format!(
            "{shown} must be a folder of your own that only you can read: `chmod 700 {shown}`"
        ));
    }
    Ok(dir)
}

/// The laptop file that keeps a server's token: mode 0600.
pub(crate) fn token_file(server: &str) -> Result<PathBuf, String> {
    Ok(laptop_dir(server)?.join(format!("{server}.token")))
}

/// The laptop file that keeps the runner's address `connect` forwards to.
fn url_file(server: &str) -> Result<PathBuf, String> {
    Ok(laptop_dir(server)?.join(format!("{server}.url")))
}

/// The runner's address for `server`: the one `connect` keeps, exactly the
/// `http://127.0.0.1:<port>` it writes, else (no file) the default port's.
///
/// # Errors
/// When the file cannot be read or holds anything else.
pub(crate) fn url(server: &str) -> Result<String, String> {
    let path = url_file(server)?;
    let text = match fs::read_to_string(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(format!("http://127.0.0.1:{HUMAN_PORT}"));
        }
        other => other.map_err(|e| format!("{}: {e}", path.display()))?,
    };
    let url = text.trim();
    match url.strip_prefix("http://127.0.0.1:").map(str::parse::<u16>) {
        Some(Ok(port)) if port != 0 && url == format!("http://127.0.0.1:{port}") => {
            Ok(url.to_owned())
        }
        _ => Err(format!(
            "{} is not an address reg-run connect wrote: run reg-run connect {server} again",
            path.display()
        )),
    }
}

/// The servers `connect` has kept an address for, by name.
pub(crate) fn known_servers() -> Vec<String> {
    let Some(home) = std::env::var_os("HOME") else {
        return Vec::new();
    };
    let mut names: Vec<String> = fs::read_dir(PathBuf::from(home).join(".config/reg-run"))
        .into_iter()
        .flatten()
        .filter_map(|e| {
            let name = e.ok()?.file_name().into_string().ok()?;
            name.strip_suffix(".url").map(str::to_owned)
        })
        .collect();
    names.sort();
    names
}

/// The token kept for `server`, if there is one.
pub(crate) fn kept_token(server: &str) -> Result<Option<String>, String> {
    match fs::read_to_string(token_file(server)?) {
        Ok(t) => Ok(Some(t.trim().to_owned())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("the token file for {server}: {e}")),
    }
}

/// Replaces a laptop file whole, so a reader never finds it missing or part-written.
fn keep(path: &Path, text: &str) -> Result<(), String> {
    fsx::write_private(path, text.as_bytes()).map_err(|e| format!("{}: {e}", path.display()))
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

/// `reg-run token` on the server, over the connection.
fn remote(c: &Connection, server: &str, stopped: &dyn Fn() -> bool) -> Result<Remote, Failure> {
    let text = c.run(&["reg-run", "token"], stopped)?;
    let token = text.lines().next().unwrap_or_default().trim().to_owned();
    let bad = |what: &str| {
        // Not a transport failure: the server's reg-run answered something else.
        Failure::Refused(format!(
            "`reg-run token` on {server} gave no {what}: is the runner set up there (`reg-run serve`)?"
        ))
    };
    let field = |key: &str| {
        text.lines()
            .find_map(|l| l.strip_prefix(key))
            .map(|v| v.trim().to_owned())
            .ok_or_else(|| bad(key))
    };
    if !reg_core::is_sha256_hex(&token) {
        return Err(bad("token"));
    }
    // Before any forward opens: a mismatch blocks git, the UI and the agent route.
    let protocol = field("protocol:").ok().and_then(|p| p.parse::<u32>().ok());
    if protocol != Some(crate::protocol::RUNNER_PROTOCOL) {
        let version = field("version:").ok();
        return Err(Failure::Refused(crate::protocol::mismatch(
            protocol,
            version.as_deref(),
        )));
    }
    Ok(Remote {
        token,
        human: field("human:")?,
        agent: field("agent:")?,
    })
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

/// Fails unless `address` is free: a listener already there (another connect, any
/// local service) would get the token. Retrying cannot help, so it stops `connect`.
fn free(address: &str, flag: &str) -> Result<(), Failure> {
    std::net::TcpListener::bind(address).map(drop).map_err(|e| {
        Failure::Refused(format!(
            "{address} is taken on this laptop ({e}): stop what listens there, or choose another with {flag}"
        ))
    })
}

/// A free loopback port, for a one-off command's own forward.
fn free_port() -> Result<u16, String> {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .map(|a| a.port())
        .map_err(|e| format!("a free loopback port: {e}"))
}

/// Adds the human forward, and the agent's when given, once their addresses are
/// free. A forward ssh refuses (the connection lost meanwhile) is a failure to
/// retry.
fn forward(
    c: &mut Connection,
    port: u16,
    agent: Option<&str>,
    remote: &Remote,
) -> Result<(), Failure> {
    let human = format!("127.0.0.1:{port}");
    free(&human, "--port <number>")?;
    if let Some(agent) = agent {
        free(agent, "--agent <address>")?;
    }
    c.forward("-L", &format!("{human}:{}", remote.human))
        .map_err(Failure::Other)?;
    if let Some(agent) = agent {
        c.forward("-L", &format!("{agent}:{}", remote.agent))
            .map_err(Failure::Other)?;
    }
    Ok(())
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

/// Opens the UI logged in, through a page in the laptop's private folder that
/// sends the browser to the login link: the token is never in a process's
/// arguments or the opener's output. Whether the opener ran; why not is printed.
fn open_browser(server: &str, url: &str, token: &str) -> bool {
    let opener = if cfg!(target_os = "macos") {
        "open"
    } else {
        "xdg-open"
    };
    let page = match laptop_dir(server).map(|d| d.join(format!("{server}.login.html"))) {
        Ok(page) => page,
        Err(e) => {
            eprintln!("reg-run: the browser was not opened: {e}");
            return false;
        }
    };
    let html = format!(
        "<!doctype html><meta http-equiv=\"refresh\" content=\"0; url={url}/login?token={token}\"><title>reg-run</title>\n"
    );
    if let Err(e) = keep(&page, &html) {
        eprintln!("reg-run: the browser was not opened: {e}");
        return false;
    }
    match Command::new(opener)
        .arg(&page)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
    {
        Ok(s) if s.success() => return true,
        Ok(s) => eprintln!("reg-run: the browser was not opened: {opener} exited with {s}"),
        Err(e) => eprintln!("reg-run: the browser was not opened: {opener}: {e}"),
    }
    false
}

/// The addresses, once the forwards answer: the UI and `login`, how its browser is
/// logged in; the remote command while the working folder has no remote named after
/// the server; and the agent route. The token stays in its file.
fn announce(server: &str, url: &str, login: &str, agent: &str) {
    println!("reg-run: connected to {server}: {url}{login}");
    if !has_remote(server) {
        println!(
            "reg-run: in the project's folder, `reg-run remote {server} <project>` adds the git remote {server}"
        );
    }
    println!("reg-run: the agent route forwards to {agent}");
}

/// Whether the working folder's git repository has a remote named `server`.
fn has_remote(server: &str) -> bool {
    Command::new("git")
        .args(["remote", "get-url", server])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Prints why the token could not be renewed, when the reason is new.
fn report(said: &mut Option<String>, reason: String) {
    if said.as_deref() != Some(reason.as_str()) {
        eprintln!("reg-run: {reason}");
        *said = Some(reason);
    }
}

/// `connect` is the laptop's: on the server it would ssh to itself. Refused where
/// the server config the command would read exists, or a runner runs.
fn refuse_on_server(config: &Path) -> Result<(), String> {
    let found = if config.exists() {
        Some(format!("a reg-run server config ({})", config.display()))
    } else {
        runner_running().then(|| "a running reg-run serve".to_owned())
    };
    match found {
        Some(what) => Err(format!(
            "this machine has {what}: connect is the laptop's command; run it on your laptop"
        )),
        None => Ok(()),
    }
}

/// Whether a `reg-run serve` of this account runs here, whatever its config:
/// read from `/proc` (a Linux server; a laptop has none to read).
fn runner_running() -> bool {
    let me = nix::unistd::getuid().as_raw();
    fs::read_dir("/proc")
        .into_iter()
        .flatten()
        .flatten()
        .any(|entry| {
            let dir = entry.path();
            if fs::metadata(&dir).map_or(true, |m| m.uid() != me) {
                return false;
            }
            let Ok(cmdline) = fs::read(dir.join("cmdline")) else {
                return false;
            };
            let mut args = cmdline.split(|&b| b == 0);
            let program = args.next().unwrap_or_default();
            program.rsplit(|&b| b == b'/').next() == Some(b"reg-run".as_slice())
                && args.next() == Some(b"serve".as_slice())
        })
}

/// Failed connections in a row, and the pause before the next.
struct Backoff {
    failures: u32,
    wait: Duration,
}

impl Backoff {
    fn new() -> Self {
        Backoff {
            failures: 0,
            wait: RECONNECT,
        }
    }

    /// Counts a failure: the pause before the next attempt, or the reason to stop.
    fn fail(&mut self, server: &str, failure: Failure) -> Result<Duration, String> {
        let restart = format!("run `reg-run connect {server}` again when it is fixed");
        let reason = match failure {
            Failure::Refused(reason) => return Err(format!("{reason}\n{restart}")),
            Failure::Other(reason) => reason,
        };
        self.failures += 1;
        if self.failures >= ATTEMPTS {
            return Err(format!(
                "gave up after {ATTEMPTS} failed connections to {server} in a row; the last: {reason}\n{restart}"
            ));
        }
        let wait = self.wait;
        eprintln!(
            "reg-run: {reason}\nreg-run: connecting again in {} s",
            wait.as_secs()
        );
        self.wait = (self.wait * 2).min(RECONNECT_MAX);
        Ok(wait)
    }

    fn reset(&mut self) {
        *self = Backoff::new();
    }
}

/// Waits until `client` answers, for up to [`SETTLE`]; a runner of another
/// protocol is an error at once, never retried.
fn answers(client: &Client, stopped: &dyn Fn() -> bool) -> Result<bool, String> {
    let end = Instant::now() + SETTLE;
    while Instant::now() < end && !stopped() {
        match client.get("/runs") {
            Ok(_) => return Ok(true),
            Err(ClientError::VersionMismatch(e)) => return Err(e),
            Err(ClientError::Unreachable(_)) => {}
        }
        pause(Duration::from_millis(300), stopped);
    }
    Ok(false)
}

/// The UI's browser, as `connect` knows it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Browser {
    /// To be opened logged in at the first answer (not `--no-open`).
    ToOpen,
    /// Opened logged in with the current token.
    Opened,
    /// Not opened, or logged in with a token since replaced.
    LoggedOut,
}

/// What `connect` keeps between its looks at the runner: the token and its client,
/// what was said, and the runs already notified.
struct Watch<'a> {
    server: &'a str,
    url: String,
    file: PathBuf,
    agent: &'a str,
    browser: Browser,
    told: BTreeSet<(u64, String)>,
    token: String,
    client: Option<Client>,
    announced: bool,
    said: Option<String>,
    /// A token installed and not yet answered for.
    validating: bool,
    last_fetch: Instant,
    next: Instant,
}

impl Watch<'_> {
    /// A new connection with `token`: looked at at once, and announced once it answers.
    fn start(&mut self, token: String) -> Result<(), String> {
        self.client = Some(Client::with_timeout(
            &self.url,
            Some(token.clone()),
            REQUEST,
        )?);
        // A browser logged in with another token is logged out.
        if token != self.token && self.browser == Browser::Opened {
            self.browser = Browser::LoggedOut;
        }
        self.token = token;
        self.announced = false;
        self.said = None;
        self.validating = false;
        self.last_fetch = Instant::now();
        self.next = Instant::now();
        Ok(())
    }

    fn client(&self) -> Result<&Client, String> {
        self.client.as_ref().ok_or_else(|| "no client".to_owned())
    }

    /// One look at the runs, when it is due.
    fn poll(&mut self, c: &Connection, stopped: &dyn Fn() -> bool) -> Result<(), String> {
        // One clock per poll: a slow request never skips the next fetch.
        let now = Instant::now();
        if now < self.next {
            return Ok(());
        }
        self.next = now + POLL;
        match self.client()?.get("/runs") {
            Ok((200, body)) => {
                self.said = None;
                self.validating = false;
                if !self.announced {
                    self.announced = true;
                    let (browser, login) = match self.browser {
                        Browser::ToOpen if open_browser(self.server, &self.url, &self.token) => {
                            (Browser::Opened, " (opened in your browser)".to_owned())
                        }
                        Browser::Opened => (Browser::Opened, String::new()),
                        _ => (
                            Browser::LoggedOut,
                            format!(
                                "; log in at {}/login?token= followed by the token in {}",
                                self.url,
                                self.file.display()
                            ),
                        ),
                    };
                    self.browser = browser;
                    announce(self.server, &self.url, &login, self.agent);
                }
                notify_runs(&body, &mut self.told);
            }
            Ok((401, _)) => self.refused(c, now, stopped)?,
            // The server's runner was replaced by one of another protocol.
            Err(ClientError::VersionMismatch(e)) => {
                return Err(format!(
                    "{e}\nrun `reg-run connect {}` again when it is fixed",
                    self.server
                ));
            }
            _ => {}
        }
        Ok(())
    }

    /// The runner refused the token: the server's token was replaced (its file
    /// removed, the runner restarted), so it is fetched again, at most once per poll.
    fn refused(
        &mut self,
        c: &Connection,
        now: Instant,
        stopped: &dyn Fn() -> bool,
    ) -> Result<(), String> {
        let server = self.server;
        let shown = self.file.display().to_string();
        // A just-installed token refused is said first, whatever the fetch timer says.
        let installed = std::mem::take(&mut self.validating);
        if installed {
            report(
                &mut self.said,
                format!("{server} refuses the new token in {shown}"),
            );
        }
        if now.duration_since(self.last_fetch) < POLL {
            if !installed {
                report(
                    &mut self.said,
                    format!("{server} refuses the token in {shown}"),
                );
            }
            return Ok(());
        }
        self.last_fetch = now;
        let fetched = remote(c, server, stopped);
        if stopped() {
            return Ok(());
        }
        match fetched {
            Ok(fresh) if fresh.token != self.token => {
                keep(&self.file, &fresh.token)?;
                self.start(fresh.token)?;
                self.validating = true;
                println!("reg-run: {server} has a new token; {shown} now holds it");
            }
            // The same token, its refusal already said above.
            Ok(_) if installed => {}
            Ok(_) => report(
                &mut self.said,
                format!("{server} refuses the token `reg-run token` gives"),
            ),
            // The server's reg-run answered something unusable (another protocol, no
            // token): retrying cannot help.
            Err(Failure::Refused(e)) => return Err(e),
            Err(e) => report(&mut self.said, e.text().to_owned()),
        }
        Ok(())
    }
}

/// Runs until stopped by SIGINT, SIGTERM or SIGHUP, or until the connection fails
/// in a way retrying cannot fix: a refused login, a taken address, or
/// [`ATTEMPTS`] failures in a row.
///
/// # Errors
/// Why it stopped, and how to start it again.
pub fn connect(
    server: &str,
    port: u16,
    agent: &str,
    open: bool,
    config: &Path,
) -> Result<(), String> {
    refuse_on_server(config)?;
    let stop = signal::flag_on(&[
        SignalKind::interrupt(),
        SignalKind::terminate(),
        SignalKind::hangup(),
    ]);
    let stopped = || stop.load(Ordering::Relaxed);
    let url = format!("http://127.0.0.1:{port}");
    let mut watch = Watch {
        server,
        url: url.clone(),
        file: token_file(server)?,
        agent,
        browser: if open {
            Browser::ToOpen
        } else {
            Browser::LoggedOut
        },
        told: BTreeSet::new(),
        token: String::new(),
        client: None,
        announced: false,
        said: None,
        validating: false,
        last_fetch: Instant::now(),
        next: Instant::now(),
    };
    let mut backoff = Backoff::new();
    while !stopped() {
        let attempt = (|| {
            let mut c = Connection::open(server, false, &stopped)?;
            let first = remote(&c, server, &stopped)?;
            forward(&mut c, port, Some(agent), &first)?;
            Ok::<_, Failure>((c, first))
        })();
        let (mut c, first) = match attempt {
            _ if stopped() => break,
            Ok(up) => up,
            Err(failure) => {
                let wait = backoff.fail(server, failure)?;
                pause(wait, &stopped);
                continue;
            }
        };
        keep(&watch.file, &first.token)?;
        watch.start(first.token.clone())?;
        if !answers(watch.client()?, &stopped)? && !stopped() {
            drop(c);
            let failure = Failure::Other(format!(
                "the runner on {server} does not answer at {url}: is `reg-run serve` running there?"
            ));
            pause(backoff.fail(server, failure)?, &stopped);
            continue;
        }
        if stopped() {
            break;
        }
        // Published only now that this connect owns the connection and its forward.
        keep(&url_file(server)?, &url)?;
        backoff.reset();
        let closed = loop {
            if stopped() {
                break None;
            }
            if let Err(failure) = c.check() {
                break Some(failure);
            }
            watch.poll(&c, &stopped)?;
            pause(Duration::from_secs(1), &stopped);
        };
        drop(c);
        if let Some(failure) = closed {
            eprintln!("reg-run: the connection to {server} closed");
            let wait = backoff.fail(server, failure)?;
            pause(wait, &stopped);
        }
    }
    Ok(())
}

/// The runner for a laptop command: its client, and the connection it opened when
/// `connect` was not running (closed when this drops).
pub struct Session {
    pub client: Client,
    pub connection: Connection,
}

/// The runner on `server` for a one-off laptop command (`packages`, `submit`):
/// `connect`'s connection and forward when they answer, else a connection of its
/// own with the human forward on a free port of its own, for as long as the
/// command runs. `timeout` is each later request's; the look at `connect`'s
/// forward takes [`REQUEST`] at most. Once `stopped`, it gives up, its own
/// connection closed.
///
/// # Errors
/// Why the runner cannot be reached, or `stopped`.
pub fn session(
    server: &str,
    timeout: Duration,
    stopped: &dyn Fn() -> bool,
) -> Result<Session, String> {
    if let (Some(c), Some(token)) = (Connection::of_connect(server), kept_token(server)?) {
        let url = url(server)?;
        let probe = Client::with_timeout(&url, Some(token.clone()), REQUEST)?;
        let answer = probe.get("/runs");
        if let Err(ClientError::VersionMismatch(e)) = answer {
            return Err(e);
        }
        if matches!(answer, Ok((200, _))) {
            return Ok(Session {
                client: Client::with_timeout(&url, Some(token), timeout)?,
                connection: c,
            });
        }
    }
    let mut c = Connection::open(server, true, stopped).map_err(|f| f.text().to_owned())?;
    let remote = remote(&c, server, stopped).map_err(|f| f.text().to_owned())?;
    keep(&token_file(server)?, &remote.token)?;
    let port = free_port()?;
    forward(&mut c, port, None, &remote).map_err(|f| f.text().to_owned())?;
    let url = format!("http://127.0.0.1:{port}");
    let probe = Client::with_timeout(&url, Some(remote.token.clone()), REQUEST)?;
    if !answers(&probe, stopped)? {
        if stopped() {
            return Err("stopped".into());
        }
        return Err(format!(
            "the runner on {server} does not answer: is `reg-run serve` running there?"
        ));
    }
    Ok(Session {
        client: Client::with_timeout(&url, Some(remote.token), timeout)?,
        connection: c,
    })
}
