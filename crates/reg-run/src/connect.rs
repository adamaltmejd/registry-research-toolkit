//! `reg-run connect <server>` (DESIGN.md, "Commands"), on the laptop: it keeps a
//! tunnel to the server (`crate::tunnel`, one plain ssh session carrying `reg-run
//! tunnel`) under its own loopback listeners (`crate::hold`), opens it again after a
//! dropped connection or sleep, keeps the human token and the runner's address in
//! laptop files, and raises a notification when a run needs a human. [`session`] gives
//! the laptop's one-off commands the runner, through `connect`'s listener or a tunnel
//! of their own.
//!
//! The ssh host is the laptop's own (`~/.ssh/config`), never one from a file the
//! box's shells load. The human socket is relayed to one loopback TCP port for the
//! browser, the CLI and the human git remote; the agent socket to the address the
//! agent route forwards into the box.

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
use crate::ssh::Failure;
use crate::tunnel::{Mux, Socket, Tunnel};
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
/// How long the runner has to answer through a new tunnel.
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

/// The addresses `connect` relays from, by default: the human socket's and the
/// agent socket's.
pub const HUMAN_PORT: u16 = 7650;
pub const AGENT_ADDRESS: &str = "127.0.0.1:7651";

/// The folder (`config::dir`), refused when its real path is not plain: project-setup
/// writes a deny rule for that path too. Reads only.
fn folder() -> Result<PathBuf, String> {
    let dir = crate::config::dir()?;
    crate::config::real(&dir)?;
    Ok(dir)
}

/// The laptop's reg-run folder (`config::dir`, mode 0700, outside any folder
/// the agent box mounts), for a server named as an ssh host. It holds the token, so a
/// folder that is not the account's own and private is refused, not used.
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
    let dir = folder()?;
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

/// The human address of a `connect` to `server` that has logged in and still runs,
/// the only one a command sends the token to (packages' previews, git's credential
/// helper): the address file, read before and after the look at [`ready_lock`], and
/// the same both times. `None` when there is no such `connect`; never the default
/// port's guess.
///
/// # Errors
/// When the folder or the file cannot be read, or the file holds anything else.
pub(crate) fn ready_url(server: &str) -> Result<Option<String>, String> {
    let path = url_file(server)?;
    let read = || match fs::read_to_string(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        other => other
            .map(Some)
            .map_err(|e| format!("{}: {e}", path.display())),
    };
    let Some(before) = read()? else {
        return Ok(None);
    };
    // The file is written before the lock is taken, so a file read before a held
    // lock and unchanged after it is that `connect`'s.
    if !connect_ready(server)? || read()?.as_ref() != Some(&before) {
        return Ok(None);
    }
    let url = before.trim();
    if is_loopback_url(url) {
        Ok(Some(url.to_owned()))
    } else {
        Err(format!(
            "{} is not an address reg-run connect wrote: run reg-run connect {server} again",
            path.display()
        ))
    }
}

/// The servers `connect` has kept an address for, by name.
pub(crate) fn known_servers() -> Result<Vec<String>, String> {
    let dir = folder()?;
    let mut names: Vec<String> = fs::read_dir(dir)
        .into_iter()
        .flatten()
        .filter_map(|e| {
            let name = e.ok()?.file_name().into_string().ok()?;
            name.strip_suffix(".url").map(str::to_owned)
        })
        .collect();
    names.sort();
    Ok(names)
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

/// `connect`'s lock on `server`, `<server>.lock`, held for its whole run (dropped with
/// the file): one `connect` per server, and while it runs, the laptop's other commands
/// use its listeners.
///
/// # Errors
/// When another `connect` to `server` holds it, or the file cannot be opened.
pub(crate) fn lock(server: &str) -> Result<fs::File, String> {
    let path = laptop_dir(server)?.join(format!("{server}.lock"));
    let file = fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(fs::TryLockError::WouldBlock) => Err(format!(
            "another reg-run connect to {server} is running: stop it first"
        )),
        Err(fs::TryLockError::Error(e)) => Err(format!("{}: {e}", path.display())),
    }
}

/// `connect`'s second lock, `<server>.ready`, taken once its listeners are bound and
/// their addresses kept, and held for its whole run: while it is held, `<server>.url`
/// names this `connect`'s own listener, so a laptop command may send the token there.
/// [`lock`] alone does not say that: until then the address file may be an earlier
/// `connect`'s, whose port another program may hold now.
fn ready_lock(server: &str) -> Result<fs::File, String> {
    let path = laptop_dir(server)?.join(format!("{server}.ready"));
    let file = fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    file.try_lock()
        .map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(file)
}

/// Whether a `connect` to `server` holds [`ready_lock`]. Only a lock held elsewhere
/// says so; a lock that cannot be tried (`ENOLCK`) is an error, never "not running".
fn connect_ready(server: &str) -> Result<bool, String> {
    let path = laptop_dir(server)?.join(format!("{server}.ready"));
    let file = match fs::File::open(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        other => other.map_err(|e| format!("{}: {e}", path.display()))?,
    };
    match file.try_lock_shared() {
        Ok(()) => Ok(false),
        Err(fs::TryLockError::WouldBlock) => Ok(true),
        Err(fs::TryLockError::Error(e)) => Err(format!("{}: {e}", path.display())),
    }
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

/// Binds `address` (loopback only) for the command's whole run, relayed to `socket`
/// through `mux`'s tunnel ([`hold`]): the address bound. A listener already there
/// (another connect, any local service) would get the token; retrying cannot help, so
/// it stops the command.
fn hold_open(
    mux: &Mux,
    address: &str,
    flag: &str,
    socket: Socket,
) -> Result<std::net::SocketAddr, String> {
    hold::listen(mux, address, socket).map_err(|e| match e.kind() {
        std::io::ErrorKind::InvalidInput => {
            format!("{address}: {e}: choose a loopback address with {flag}")
        }
        _ => format!(
            "{address} is taken on this laptop ({e}): stop what listens there, or choose another with {flag}"
        ),
    })
}

/// Said each time ssh waits for the key to sign, and raised: after a network change
/// nobody may be watching, and the key waits only so long.
fn ask_touch(server: &str) {
    notify(&format!(
        "confirm the login to {server} on your laptop: ssh is waiting for your key"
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
        (!crate::runners::running().is_empty()).then(|| "a running reg-run serve".to_owned())
    };
    match found {
        Some(what) => Err(format!(
            "this machine has {what}: connect is the laptop's command; run it on your laptop"
        )),
        None => Ok(()),
    }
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
    /// unless the laptop has no network, where the reason is noise. The server's own
    /// close is said whatever the route: the server answered, so the path works.
    fn closed(server: &str, why: &Failure) -> Next {
        Next::Now(match why {
            Failure::Closed(why) => {
                format!("the server closed the connection ({why}): connecting to {server} again")
            }
            why if Route::now().online() => format!("reconnecting to {server}: {}", why.text()),
            _ => OFFLINE.to_owned(),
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
                "waiting for your key: {why}; press Enter here to connect to {server} again"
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
            Failure::Closed(reason) | Failure::Other(reason) => reason,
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

/// Whether the tunnel answers a ping within [`PROBE`], in two tries.
fn probe(tunnel: &Tunnel) -> bool {
    (0..2).any(|_| tunnel.ping(PROBE))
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

    /// Keeps the tunnel until stopped (`None`) or until it closes or stops answering:
    /// why.
    fn hold(
        &mut self,
        tunnel: &mut Tunnel,
        sensor: &mut Sensor,
        stopped: &dyn Fn() -> bool,
    ) -> Result<Option<Failure>, String> {
        sensor.settle();
        let opened = sensor.route;
        while !stopped() {
            if let Err(failure) = tunnel.check() {
                return Ok(Some(failure));
            }
            // A reconnect costs a login (a touch, two through a jump host), so only a
            // path that cannot work any more is closed at once: after a wake or a
            // network change, the laptop has a network from another address than the
            // tunnel's, and the server does not answer a ping. On the same address (a
            // sleep on one network, Wi-Fi still rejoining) ssh's keepalive decides.
            if let Some(event) = sensor.look()
                && sensor.route.online()
                && sensor.route != opened
                && !probe(tunnel)
            {
                return Ok(Some(Failure::Other(format!(
                    "{}, and the connection to {} stopped answering",
                    event.said(),
                    self.server
                ))));
            }
            self.poll(tunnel, stopped)?;
            pause(TICK, stopped);
        }
        Ok(None)
    }

    fn client(&self) -> Result<&Client, String> {
        self.client.as_ref().ok_or_else(|| "no client".to_owned())
    }

    /// One look at the runs, when it is due.
    fn poll(&mut self, tunnel: &Tunnel, stopped: &dyn Fn() -> bool) -> Result<(), String> {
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
            Ok((401, _)) => self.refused(tunnel, now, stopped)?,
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
    /// removed, the runner restarted), so it is fetched again over the tunnel, at most
    /// once per poll.
    fn refused(
        &mut self,
        tunnel: &Tunnel,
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
        let fetched = tunnel.token(REQUEST);
        if stopped() {
            return Ok(());
        }
        match fetched {
            Ok(fresh) if fresh != self.token => {
                keep(&self.file, &fresh)?;
                self.start(fresh)?;
                self.validating = true;
                println!("reg-run: {server} has a new token; {shown} now holds it");
            }
            // The same token, its refusal already said above.
            Ok(_) if installed => {}
            Ok(_) => report(
                &mut self.said,
                format!("{server} refuses the token its reg-run gives"),
            ),
            // The server's reg-run answered something unusable: retrying cannot help.
            Err(Failure::Refused(e)) => return Err(e),
            Err(e) => report(&mut self.said, e.text().to_owned()),
        }
        Ok(())
    }
}

/// Runs until stopped by SIGINT, SIGTERM or SIGHUP, or until the tunnel fails in a
/// way retrying cannot fix: a refused login, a taken address, or [`ATTEMPTS`]
/// failures in a row while the laptop has a network.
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
    let _lock = lock(server)?;
    let stop = signal::flag_on(&[
        SignalKind::interrupt(),
        SignalKind::terminate(),
        SignalKind::hangup(),
    ]);
    let stopped = || stop.load(Ordering::Relaxed);
    let url = format!("http://127.0.0.1:{port}");
    let mux = Mux::new()?;
    hold_open(
        &mux,
        &format!("127.0.0.1:{port}"),
        "--port <number>",
        Socket::Human,
    )?;
    hold_open(&mux, agent, "--agent <address>", Socket::Agent)?;
    // Taken at the first runner that answers, and held to the end ([`ready_url`]).
    let mut ready = None;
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
        let mut tunnel = match Tunnel::open(server, &mux, &touch, &stopped) {
            _ if stopped() => break,
            Ok(tunnel) => tunnel,
            Err(failure) => {
                sensor.settle();
                next = backoff.fail(server, failure, sensor.route.online())?;
                continue;
            }
        };
        // Logged in: a failure from here on is the server's, whatever the route says,
        // and not the network's return.
        backoff.offline = false;
        let token = match tunnel.token(REQUEST) {
            _ if stopped() => break,
            Ok(token) => token,
            Err(failure) => {
                next = backoff.fail(server, failure, true)?;
                continue;
            }
        };
        tunnel.relay(&mux);
        keep(&watch.file, &token)?;
        watch.start(token)?;
        if !answers(watch.client()?, &stopped)? && !stopped() {
            drop(tunnel);
            let failure = Failure::Other(format!(
                "the runner on {server} does not answer at {url}: is `reg-run serve` running there?"
            ));
            next = backoff.fail(server, failure, true)?;
            continue;
        }
        if stopped() {
            break;
        }
        // Published only now that this connect relays to a runner that answers: the
        // addresses first, then the lock that vouches for them.
        if ready.is_none() {
            keep_addresses(server, &url, agent)?;
            ready = Some(ready_lock(server)?);
        }
        backoff.reset();
        // Said by `announce` at the first answer: the next state change is said anew.
        status = Status::default();
        let closed = watch.hold(&mut tunnel, &mut sensor, &stopped)?;
        drop(tunnel);
        let Some(why) = closed else { break };
        next = Next::closed(server, &why);
    }
    Ok(())
}

/// A tunnel a one-off command opened, on its own runtime (the tunnel ends first).
struct Own {
    tunnel: Tunnel,
    _mux: Mux,
}

/// The runner for a laptop command: its client, and the tunnel it opened when it did
/// not use `connect`'s listener (closed when this drops).
pub struct Session {
    client: Client,
    own: Option<Own>,
    /// `connect`'s listener this session borrows, by server and address: checked
    /// again before each request ([`Session::client`]).
    borrowed: Option<(String, String)>,
}

impl Session {
    /// The tunnel of this command's own, if it opened one.
    #[must_use]
    pub fn tunnel(&self) -> Option<&Tunnel> {
        self.own.as_ref().map(|own| &own.tunnel)
    }

    /// The client, for one request. A borrowed listener is looked at again first: a
    /// `connect` stopped meanwhile (at a y/N, say), or another in its place, gets no
    /// token.
    ///
    /// # Errors
    /// When the `connect` this session borrows no longer runs at its address.
    pub fn client(&self) -> Result<&Client, String> {
        if let Some((server, url)) = &self.borrowed
            && ready_url(server)?.as_ref() != Some(url)
        {
            return Err(format!(
                "reg-run connect {server} stopped or moved while this ran: nothing was sent; run the command again"
            ));
        }
        Ok(&self.client)
    }
}

/// The runner on `server` for a one-off laptop command (`packages`): `connect`'s
/// listener when a `connect` that has logged in runs ([`ready_url`]) and the runner
/// answers there, else [`own_session`]. `timeout` is each later request's; the look
/// at `connect`'s listener takes [`REQUEST`] at most.
///
/// # Errors
/// Why the runner cannot be reached, or `stopped`.
pub fn session(
    server: &str,
    timeout: Duration,
    stopped: &dyn Fn() -> bool,
) -> Result<Session, String> {
    if let Some(url) = ready_url(server)?
        && let Some(token) = kept_token(server)?
    {
        let probe = Client::with_timeout(&url, Some(token.clone()), REQUEST)?;
        let answer = probe.get("/runs");
        if let Err(ClientError::VersionMismatch(e)) = answer {
            return Err(e);
        }
        if matches!(answer, Ok((200, _))) {
            return Ok(Session {
                client: Client::with_timeout(&url, Some(token), timeout)?,
                own: None,
                borrowed: Some((server.to_owned(), url)),
            });
        }
    }
    own_session(server, timeout, stopped)
}

/// A tunnel of the command's own (one login), with the human socket on a free
/// loopback port of its own, for as long as the command runs: a `connect` that
/// reconnects meanwhile does not touch it. Once `stopped`, it gives up, its tunnel
/// closed.
///
/// # Errors
/// Why the runner cannot be reached, or `stopped`.
pub fn own_session(
    server: &str,
    timeout: Duration,
    stopped: &dyn Fn() -> bool,
) -> Result<Session, String> {
    eprintln!("reg-run: connecting to {server}…");
    let mux = Mux::new()?;
    let mut tunnel = Tunnel::open(server, &mux, &crate::ssh::say_touch, stopped)
        .map_err(|f| f.text().to_owned())?;
    let token = tunnel.token(REQUEST).map_err(|f| f.text().to_owned())?;
    keep(&token_file(server)?, &token)?;
    let bound = hold_open(&mux, "127.0.0.1:0", "", Socket::Human)?;
    tunnel.relay(&mux);
    let url = format!("http://127.0.0.1:{}", bound.port());
    let probe = Client::with_timeout(&url, Some(token.clone()), REQUEST)?;
    if !answers(&probe, stopped)? {
        if stopped() {
            return Err("stopped".into());
        }
        return Err(format!(
            "the runner on {server} does not answer: is `reg-run serve` running there?"
        ));
    }
    Ok(Session {
        client: Client::with_timeout(&url, Some(token), timeout)?,
        own: Some(Own { tunnel, _mux: mux }),
        borrowed: None,
    })
}
