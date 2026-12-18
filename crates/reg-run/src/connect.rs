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
use std::io::IsTerminal as _;
use std::net::{IpAddr, UdpSocket};
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::Ordering;
use std::sync::mpsc::Receiver;
use std::time::{Duration, Instant, SystemTime};

use tokio::signal::unix::SignalKind;

use crate::client::{Client, ClientError};
use crate::ssh::{Connection, Failure};
use crate::{fsx, hold, signal};

/// How often the runs that need a human are looked at, and the token fetched again
/// at most.
const POLL: Duration = Duration::from_secs(30);
/// The first pause before connecting again while the laptop has a network and the
/// server does not answer; it doubles on each failure in a row up to
/// [`RECONNECT_MAX`].
const RECONNECT: Duration = Duration::from_secs(5);
const RECONNECT_MAX: Duration = Duration::from_mins(5);
/// Failed connections in a row, with a network, after which `connect` stops: about
/// half an hour.
const ATTEMPTS: u32 = 10;
/// How long one look at the runs may take, so a stop is not held up by it.
const REQUEST: Duration = Duration::from_secs(5);
/// How long a new forward has to answer.
const SETTLE: Duration = Duration::from_secs(10);
/// How long the look after a wake or a network change waits for an answer; two
/// unanswered close the connection.
const PROBE: Duration = Duration::from_secs(3);
/// A wall-clock step between two of `connect`'s looks longer than this is a wake.
const WAKE: Duration = Duration::from_secs(10);
/// How often `connect` looks at its connection and the laptop's network.
const TICK: Duration = Duration::from_secs(1);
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

/// Keeps the human and agent addresses `connect` forwards, for the commands that read them.
fn keep_addresses(server: &str, url: &str, agent: &str) -> Result<(), String> {
    keep(&url_file(server)?, url)?;
    keep(&agent_file(server)?, &format!("http://{agent}"))
}

/// The laptop file that keeps the agent address `connect` forwards: no token.
fn agent_file(server: &str) -> Result<PathBuf, String> {
    Ok(laptop_dir(server)?.join(format!("{server}.agent-url")))
}

/// The agent address `connect` keeps for `server`, the one an agent on the laptop uses
/// (it needs no token; the human address does).
///
/// # Errors
/// When `connect` has not run for `server`.
pub(crate) fn agent_url(server: &str) -> Result<String, String> {
    let path = agent_file(server)?;
    let text = fs::read_to_string(&path).map_err(|e| {
        format!(
            "no agent address for {server} ({}: {e}): run reg-run connect {server}, or set REG_RUN_URL",
            path.display()
        )
    })?;
    let url = text.trim();
    if !is_agent_url(url) {
        return Err(format!(
            "{} is not an address reg-run connect wrote: run reg-run connect {server} again",
            path.display()
        ));
    }
    Ok(url.to_owned())
}

/// Exactly `http://127.0.0.1:<port>`, as `connect` writes the human address.
fn is_loopback_url(url: &str) -> bool {
    url.strip_prefix("http://127.0.0.1:")
        .and_then(|p| p.parse::<u16>().ok())
        .is_some_and(|port| port != 0 && url == format!("http://127.0.0.1:{port}"))
}

/// `http://<host>:<port>` for a loopback host `--agent` allows, as `connect` writes it.
fn is_agent_url(url: &str) -> bool {
    url.strip_prefix("http://")
        .and_then(|rest| rest.rsplit_once(':'))
        .is_some_and(|(host, port)| {
            matches!(host, "127.0.0.1" | "[::1]" | "localhost")
                && port
                    .parse::<u16>()
                    .is_ok_and(|p| p != 0 && port == p.to_string())
        })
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
    if is_loopback_url(url) {
        Ok(url.to_owned())
    } else {
        Err(format!(
            "{} is not an address reg-run connect wrote: run reg-run connect {server} again",
            path.display()
        ))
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

/// Binds `address` (loopback only) for `connect`'s whole run, relayed to `upstream` ([`hold`]). A
/// listener already there (another connect, any local service) would get the token;
/// retrying cannot help, so it stops `connect`.
fn hold_open(address: &str, flag: &str, upstream: PathBuf) -> Result<(), String> {
    hold::listen(address, upstream).map_err(|e| match e.kind() {
        std::io::ErrorKind::InvalidInput => {
            format!("{address}: {e}: choose a loopback address with {flag}")
        }
        _ => format!(
            "{address} is taken on this laptop ({e}): stop what listens there, or choose another with {flag}"
        ),
    })
}

/// A free loopback port, for a one-off command's own forward.
fn free_port() -> Result<u16, String> {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .map(|a| a.port())
        .map_err(|e| format!("a free loopback port: {e}"))
}

/// Forwards each laptop end to its socket on the server: `(laptop, server)`. A
/// forward ssh refuses (the connection lost meanwhile) is a failure to retry.
fn forward(c: &mut Connection, ends: &[(String, &str)]) -> Result<(), Failure> {
    for (laptop, server) in ends {
        c.forward("-L", &format!("{laptop}:{server}"))
            .map_err(Failure::Other)?;
    }
    Ok(())
}

/// Said each time ssh waits for the security key, and raised: after a network change
/// nobody may be watching, and the key waits only so long.
fn ask_touch(server: &str) {
    notify(&format!(
        "touch your security key to log in to {server}: ssh is waiting for it"
    ));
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
/// logged in; on the `first` connection, the remote command while the working
/// folder has no remote named after the server, and the agent route. The token
/// stays in its file.
fn announce(server: &str, url: &str, login: &str, agent: &str, first: bool) {
    println!("reg-run: connected to {server}: {url}{login}");
    if !first {
        return;
    }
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

/// What `connect` waits for before it opens its connection, and the status line
/// that says so.
enum Next {
    /// Nothing: the first connection, or one after the last closed (the line says
    /// why).
    Now(String),
    /// A pause: the laptop has a network and the server did not answer.
    After(Duration, String),
    /// A network: a failure while the laptop has none, which does not count. ssh's
    /// reason is not said: with no network it is noise.
    Network,
    /// A short pause after the first failure once the network is back (it may still
    /// be settling), which does not count either.
    Back,
    /// A human at the laptop: the key did not sign, and asking again on a timer would
    /// ask all night. Enter, a wake or a network change tries again.
    Key(String),
}

impl Next {
    /// After the connection closed: tried again at once, said with ssh's reason,
    /// unless the laptop has no network, where the reason is noise.
    fn closed(server: &str, why: &str) -> Next {
        Next::Now(if Route::now().online() {
            format!("reconnecting to {server}: {why}")
        } else {
            OFFLINE.to_owned()
        })
    }

    fn line(&self, server: &str) -> String {
        match self {
            Next::Now(line) => line.clone(),
            Next::After(wait, why) => {
                format!("reconnecting to {server} in {} s: {why}", wait.as_secs())
            }
            Next::Network => OFFLINE.to_owned(),
            Next::Back => format!(
                "the network is back: connecting to {server} again in {} s",
                RECONNECT.as_secs()
            ),
            Next::Key(why) => format!(
                "waiting for your security key: {why}; press Enter here to connect to {server} again, then touch the key"
            ),
        }
    }
}

/// The status line while the laptop has no network.
const OFFLINE: &str = "offline: waiting for a network";

/// Failed connections in a row while the laptop has a network, and the pause before
/// the next.
struct Backoff {
    failures: u32,
    wait: Duration,
    /// Whether the last failure was while the laptop had no network.
    offline: bool,
}

impl Backoff {
    fn new() -> Self {
        Backoff {
            failures: 0,
            wait: RECONNECT,
            offline: false,
        }
    }

    /// What to wait for after `failure`, or the reason to stop. Only a failure with
    /// a network counts, and not the first once the network is back.
    fn fail(&mut self, server: &str, failure: Failure, online: bool) -> Result<Next, String> {
        let restart = format!("run `reg-run connect {server}` again when it is fixed");
        let was_offline = std::mem::replace(&mut self.offline, !online);
        let reason = match failure {
            Failure::Refused(reason) => return Err(format!("stopped: {reason}\n{restart}")),
            Failure::Key(reason) => return Ok(Next::Key(reason)),
            Failure::Other(_) if !online => return Ok(Next::Network),
            Failure::Other(_) if was_offline => return Ok(Next::Back),
            Failure::Other(reason) => reason,
        };
        self.failures += 1;
        if self.failures >= ATTEMPTS {
            return Err(format!(
                "stopped: {ATTEMPTS} failed connections to {server} in a row; the last: {reason}\n{restart}"
            ));
        }
        let wait = self.wait;
        self.wait = (self.wait * 2).min(RECONNECT_MAX);
        Ok(Next::After(wait, reason))
    }

    fn reset(&mut self) {
        *self = Backoff::new();
    }
}

/// The source address the laptop would use for the default route, per family:
/// none for either when it is offline.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Route(Option<IpAddr>, Option<IpAddr>);

impl Route {
    fn now() -> Route {
        // Documentation addresses (RFC 5737, RFC 3849): routed as any other, never
        // sent to, since a UDP connect sends nothing.
        Route(source("192.0.2.1:9"), source("[2001:db8::1]:9"))
    }

    fn online(self) -> bool {
        self.0.is_some() || self.1.is_some()
    }
}

fn source(to: &str) -> Option<IpAddr> {
    let any = if to.starts_with('[') {
        "[::]:0"
    } else {
        "0.0.0.0:0"
    };
    let socket = UdpSocket::bind(any).ok()?;
    socket.connect(to).ok()?;
    Some(socket.local_addr().ok()?.ip())
}

/// What makes `connect` look at its connection at once.
enum Event {
    Woke,
    Moved,
    Enter,
}

impl Event {
    fn said(&self) -> &'static str {
        match self {
            Event::Woke => "the laptop woke",
            Event::Moved => "the network changed",
            Event::Enter => "Enter was pressed",
        }
    }
}

/// The laptop as `connect` sees it between ticks: the wall clock (it moves on
/// across a sleep, which the monotonic clock may not), the route, and Enter at the
/// terminal.
struct Sensor {
    wall: SystemTime,
    route: Route,
    enter: Option<Receiver<()>>,
}

impl Sensor {
    fn new() -> Sensor {
        // A terminal's Enter only: a closed or redirected stdin (launchd) is never
        // read as one.
        let enter = std::io::stdin().is_terminal().then(|| {
            let (send, enter) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                for _ in std::io::stdin().lines().map_while(Result::ok) {
                    if send.send(()).is_err() {
                        break;
                    }
                }
            });
            enter
        });
        Sensor {
            wall: SystemTime::now(),
            route: Route::now(),
            enter,
        }
    }

    /// Takes the laptop as it is now, with nothing to report: after an attempt, whose
    /// length is no sleep and whose network is the one its failure or connection
    /// belongs to.
    fn settle(&mut self) {
        self.wall = SystemTime::now();
        self.route = Route::now();
        if let Some(enter) = &self.enter {
            enter.try_iter().count();
        }
    }

    /// What happened since the last look, if anything.
    fn look(&mut self) -> Option<Event> {
        let wall = SystemTime::now();
        let step = wall.duration_since(self.wall).unwrap_or_default();
        self.wall = wall;
        let route = Route::now();
        let moved = route != self.route;
        self.route = route;
        let entered = self
            .enter
            .as_ref()
            .is_some_and(|e| e.try_iter().count() > 0);
        if moved {
            Some(Event::Moved)
        } else if step > WAKE {
            Some(Event::Woke)
        } else if entered {
            Some(Event::Enter)
        } else {
            None
        }
    }

    /// Waits for what `next` names, looking once per [`TICK`]; until stopped.
    fn wait(&mut self, next: &Next, stopped: &dyn Fn() -> bool) {
        let end = match next {
            Next::Now(_) => return,
            Next::After(wait, _) => Some(Instant::now() + *wait),
            // A laptop that reaches its server with no default route never looks
            // online, so it still tries on a short timer: a try with no network never
            // reaches a login, so it asks for no key touch.
            Next::Network | Next::Back => Some(Instant::now() + RECONNECT),
            Next::Key(_) => None,
        };
        // The attempt before this wait (up to ssh's connect timeout and more) is no
        // sleep, and an Enter pressed before it is no answer to it.
        self.settle();
        while !stopped() {
            pause(TICK, stopped);
            let event = self.look();
            let done = match next {
                Next::Key(_) => event.is_some(),
                Next::Network if self.route.online() => true,
                _ => event.is_some() || end.is_some_and(|end| Instant::now() >= end),
            };
            if done {
                return;
            }
        }
    }
}

/// Whether the runner answers through the forward within [`PROBE`], in two tries:
/// any answer, a refused token or another protocol included, shows the path works.
fn probe(url: &str, token: &str) -> bool {
    let Ok(client) = Client::with_timeout(url, Some(token.to_owned()), PROBE) else {
        return true;
    };
    (0..2).any(|_| !matches!(client.get("/runs"), Err(ClientError::Unreachable(_))))
}

/// The status line: each state is said once, on one line, when it changes.
#[derive(Default)]
struct Status(Option<String>);

impl Status {
    /// Says what `next` waits for, with a notification for a key, unless that was the
    /// last said.
    fn say(&mut self, next: &Next, server: &str) {
        let line = next.line(server);
        let line = line
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .collect::<Vec<_>>()
            .join("; ");
        // A key state is said again: its retry failed once more.
        if !matches!(next, Next::Key(_)) && self.0.as_deref() == Some(line.as_str()) {
            return;
        }
        if matches!(next, Next::Key(_)) {
            notify(&line);
        } else {
            eprintln!("reg-run: {line}");
        }
        self.0 = Some(line);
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
    /// Whether the remote command and the agent route were said.
    introduced: bool,
    said: Option<String>,
    /// A token installed and not yet answered for.
    validating: bool,
    last_fetch: Instant,
    next: Instant,
}

impl<'a> Watch<'a> {
    /// Before the first connection: no token yet; the browser opened at the first
    /// answer when `open`.
    fn new(server: &'a str, url: String, agent: &'a str, open: bool) -> Result<Self, String> {
        Ok(Watch {
            server,
            url,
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
            introduced: false,
            said: None,
            validating: false,
            last_fetch: Instant::now(),
            next: Instant::now(),
        })
    }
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

    /// Keeps the connection `c` until stopped (`None`) or until it closes or stops
    /// answering: why.
    fn hold(
        &mut self,
        c: &mut Connection,
        sensor: &mut Sensor,
        stopped: &dyn Fn() -> bool,
    ) -> Result<Option<String>, String> {
        sensor.settle();
        let opened = sensor.route;
        while !stopped() {
            if let Err(failure) = c.check() {
                return Ok(Some(failure.text().to_owned()));
            }
            // A reconnect costs a login (a touch, two through a jump host), so only a
            // path that cannot work any more is closed at once: after a wake or a
            // network change, the laptop has a network from another address than the
            // connection's, and the runner does not answer. On the same address (a
            // sleep on one network, Wi-Fi still rejoining) ssh's keepalive decides.
            if let Some(event) = sensor.look()
                && sensor.route.online()
                && sensor.route != opened
                && !probe(&self.url, &self.token)
            {
                return Ok(Some(format!(
                    "{}, and the connection to {} stopped answering",
                    event.said(),
                    self.server
                )));
            }
            self.poll(c, stopped)?;
            pause(TICK, stopped);
        }
        Ok(None)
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
                    announce(self.server, &self.url, &login, self.agent, !self.introduced);
                    self.introduced = true;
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
/// [`ATTEMPTS`] failures in a row while the laptop has a network.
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
    // Held until `connect` returns, across every reconnect.
    let _lock = crate::ssh::lock(server)?;
    let stop = signal::flag_on(&[
        SignalKind::interrupt(),
        SignalKind::terminate(),
        SignalKind::hangup(),
    ]);
    let stopped = || stop.load(Ordering::Relaxed);
    let url = format!("http://127.0.0.1:{port}");
    // The laptop ends of the forwards, behind `connect`'s own listeners.
    let human_end = crate::ssh::laptop_socket(server, "human.sock")?;
    let agent_end = crate::ssh::laptop_socket(server, "agent.sock")?;
    hold_open(
        &format!("127.0.0.1:{port}"),
        "--port <number>",
        human_end.clone(),
    )?;
    hold_open(agent, "--agent <address>", agent_end.clone())?;
    let mut watch = Watch::new(server, url.clone(), agent, open)?;
    let mut sensor = Sensor::new();
    let mut status = Status::default();
    let mut backoff = Backoff::new();
    let touch = || ask_touch(server);
    let mut next = Next::Now(format!("connecting to {server}…"));
    while !stopped() {
        status.say(&next, server);
        sensor.wait(&next, &stopped);
        if stopped() {
            break;
        }
        let mut c = match Connection::open(server, false, &touch, &stopped) {
            _ if stopped() => break,
            Ok(c) => c,
            Err(failure) => {
                sensor.settle();
                next = backoff.fail(server, failure, sensor.route.online())?;
                continue;
            }
        };
        // Logged in: a failure from here on is the server's, whatever the route says,
        // and not the network's return.
        backoff.offline = false;
        let fetched = remote(&c, server, &stopped).and_then(|first| {
            // ssh binds no socket where one is left; none is in use, `connect`'s lock held.
            for end in [&human_end, &agent_end] {
                let _ = fs::remove_file(end);
            }
            forward(
                &mut c,
                &[
                    (human_end.display().to_string(), &first.human),
                    (agent_end.display().to_string(), &first.agent),
                ],
            )?;
            Ok(first)
        });
        let first = match fetched {
            _ if stopped() => break,
            Ok(first) => first,
            Err(failure) => {
                next = backoff.fail(server, failure, true)?;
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
            next = backoff.fail(server, failure, true)?;
            continue;
        }
        if stopped() {
            break;
        }
        // Published only now that this connect owns the connection and its forward.
        keep_addresses(server, &url, agent)?;
        backoff.reset();
        // Said by `announce` at the first answer: the next state change is said anew.
        status = Status::default();
        let closed = watch.hold(&mut c, &mut sensor, &stopped)?;
        drop(c);
        let Some(why) = closed else { break };
        next = Next::closed(server, &why);
    }
    Ok(())
}

/// The runner for a laptop command: its client, and the connection it opened when
/// `connect` was not running (closed when this drops).
pub struct Session {
    pub client: Client,
    pub connection: Connection,
}

/// The runner on `server` for a one-off laptop command (`packages`):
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
    eprintln!("reg-run: connecting to {server}…");
    let mut c = Connection::open(server, true, &crate::ssh::say_touch, stopped)
        .map_err(|f| f.text().to_owned())?;
    let remote = remote(&c, server, stopped).map_err(|f| f.text().to_owned())?;
    keep(&token_file(server)?, &remote.token)?;
    let port = free_port()?;
    forward(&mut c, &[(format!("127.0.0.1:{port}"), &remote.human)])
        .map_err(|f| f.text().to_owned())?;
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
