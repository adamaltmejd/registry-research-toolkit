//! `reg-run connect <server>` (DESIGN.md, "Commands"), on the laptop: it keeps a
//! tunnel to the server (`crate::tunnel`, one plain ssh session carrying `reg-run
//! tunnel`) under its own loopback listeners (`crate::hold`), opens it again after a
//! dropped connection or sleep, holds one laptop session for its whole run
//! (`crate::sessions`: minted at the start, ended at a clean exit), keeps its tokens
//! and the runner's address in laptop files, logs the browser in with a one-time code,
//! and raises a notification when a run needs a human. [`session`] gives the laptop's
//! one-off commands the runner, through `connect`'s listener or a tunnel of their own.
//!
//! The ssh host is the laptop's own (`~/.ssh/config`), never one from a file the
//! box's shells load. The human socket is relayed to one loopback TCP port for the
//! browser, the CLI and the human git remote; the agent socket to the address the
//! agent route forwards into the box.

use std::collections::BTreeSet;
use std::fs;
use std::io::IsTerminal as _;
use std::net::{IpAddr, UdpSocket};
use std::os::unix::fs::DirBuilderExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::Ordering;
use std::sync::mpsc::Receiver;
use std::time::{Duration, Instant, SystemTime};

use tokio::signal::unix::SignalKind;

use crate::client::{Client, ClientError};
use crate::serve::BROWSER_HOST;
use crate::sessions::{Kind, Minted};
use crate::ssh::Failure;
use crate::tunnel::{Mux, Socket, Tunnel};
use crate::{fsx, hold, signal};

/// How often the runs that need a human are looked at: also how soon a connected
/// laptop sees its session revoked.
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
    if !fsx::private_dir(&dir).map_err(|e| format!("{shown}: {e}"))? {
        return Err(format!(
            "{shown} must be a folder of your own that only you can read: `chmod 700 {shown}`"
        ));
    }
    Ok(dir)
}

/// The laptop file that keeps a running `connect`'s session tokens ([`Tokens`]): mode
/// 0600, deleted when `connect` stops.
pub(crate) fn token_file(server: &str) -> Result<PathBuf, String> {
    Ok(laptop_dir(server)?.join(format!("{server}.token")))
}

/// The login page `connect` and `open` write for a browser: mode 0600, inert once its
/// code is used or a minute old, deleted when `connect` stops.
fn login_file(server: &str) -> Result<PathBuf, String> {
    Ok(laptop_dir(server)?.join(format!("{server}.login.html")))
}

/// A laptop session's id and two tokens, as the token file keeps them: each refused as
/// it is read when malformed.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Tokens {
    /// The session's id: which session a borrowed listener must still hold.
    #[serde(deserialize_with = "crate::sessions::read_id")]
    pub session: String,
    /// The CLI's bearer, and what asks for a browser's login codes.
    #[serde(deserialize_with = "crate::sessions::read_token")]
    pub human: String,
    /// git's password on `/git/*`, and nothing else.
    #[serde(deserialize_with = "crate::sessions::read_token")]
    pub git: String,
}

/// This laptop's id (`<folder>/laptop-id`, made at its first session): which sessions
/// a new one ends. Not a secret: only an ssh login can send it.
fn laptop_id() -> Result<String, String> {
    let path = folder()?.join("laptop-id");
    let shown = path.display();
    match fs::read_to_string(&path) {
        Ok(id) if crate::sessions::is_id(id.trim()) => return Ok(id.trim().to_owned()),
        Ok(_) => return Err(format!("{shown} is damaged: remove it")),
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            return Err(format!("{shown}: {e}"));
        }
        Err(_) => {}
    }
    let id = fsx::random_hex(16).map_err(|e| format!("a laptop id: {e}"))?;
    match fsx::write_new_laptop(&path, id.as_bytes(), 0o600) {
        Ok(()) => Ok(id),
        // Another command made it first.
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => laptop_id(),
        Err(e) => Err(format!("{shown}: {e}")),
    }
}

/// The address a browser opens the human port at: [`BROWSER_HOST`], whose cookie no
/// server on another port of `127.0.0.1` receives.
fn browser_url(port: u16) -> String {
    format!("http://{BROWSER_HOST}:{port}")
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

/// The client for `$REG_RUN_URL` and `$REG_RUN_TOKEN_FILE`: the file must be a running
/// `connect`'s token file and `url` its live address ([`ready`]), and the client is
/// bound to that `connect` ([`Client::bound`]), so a shell that still holds an old
/// address never sends the new token there, nor a later request to a replacement.
///
/// # Errors
/// When the file is not a token file `connect` keeps, that `connect` is not running,
/// or `url` is not its address.
pub(crate) fn human_client(file: &Path, url: &str) -> Result<Client, String> {
    let kept = |server: &str| {
        token_file(server)
            .ok()
            .and_then(|f| fs::canonicalize(f).ok())
            .is_some_and(|f| fs::canonicalize(file).is_ok_and(|g| g == f))
    };
    let server = file
        .file_name()
        .and_then(|n| n.to_str())
        .and_then(|n| n.strip_suffix(".token"))
        .filter(|server| kept(server))
        .ok_or_else(|| {
            format!(
                "REG_RUN_TOKEN_FILE: {} is not a token file a running reg-run connect keeps",
                file.display()
            )
        })?;
    let (live, tokens) = ready(server)?
        .ok_or_else(|| format!("reg-run connect {server} is not running here: start it"))?;
    if url.trim_end_matches('/') != live {
        return Err(format!(
            "REG_RUN_URL is not the address reg-run connect {server} listens at ({live}): nothing was sent"
        ));
    }
    Ok(Client::new(url, Some(tokens.human))?.bound(server, &tokens.session))
}

/// Whether `connect` to `server` still runs at `url` with session `session`
/// ([`ready`]): checked by a [`Client::bound`] before each request it sends a token
/// in, so a `connect` stopped meanwhile, or another in its place on another port or
/// the same one, gets nothing.
///
/// # Errors
/// When it does not, or the files cannot be read.
pub(crate) fn still_live(server: &str, url: &str, session: &str) -> Result<(), String> {
    if ready(server)?.is_some_and(|(u, t)| u == url && t.session == session) {
        Ok(())
    } else {
        Err(format!(
            "reg-run connect {server} stopped or moved while this ran: nothing was sent; run the command again"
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

/// [`ready_url`] and the session tokens of the same `connect`: the token file read
/// before and after the address's look, and the same both times. A `connect` writes
/// its tokens before its address and lock, so a listener that changed meanwhile
/// changes one or the other, and no token goes to another run's listener.
///
/// # Errors
/// As [`ready_url`], or when the token file cannot be read or is damaged.
pub(crate) fn ready(server: &str) -> Result<Option<(String, Tokens)>, String> {
    let path = token_file(server)?;
    let read = || match fs::read(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        other => other
            .map(Some)
            .map_err(|e| format!("the token file for {server}: {e}")),
    };
    let before = read()?;
    let Some(url) = ready_url(server)? else {
        return Ok(None);
    };
    let (Some(bytes), true) = (&before, read()? == before) else {
        return Ok(None);
    };
    let tokens = crate::sessions::read_json(bytes)
        .map_err(|e| format!("the token file for {server}: {e}"))?;
    Ok(Some((url, tokens)))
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
    lock_file(
        &laptop_dir(server)?.join(format!("{server}.lock")),
        &format!("another reg-run connect to {server} is running: stop it first"),
    )
}

/// `packages`' lock on the runner (`<runner id>.packages-lock`), taken after reading
/// the runner's stable id over the tunnel and before minting, and held until that
/// session is ended: minting replaces sessions by laptop id and kind, so keying on
/// the runner stops a second `packages` under another ssh name for the same runner
/// from revoking the first one's session while its hold is open.
///
/// # Errors
/// When another `packages` to this runner holds it, or the file cannot be opened.
fn packages_lock(dir: &Path, server: &str, runner: &str) -> Result<fs::File, String> {
    lock_file(
        &dir.join(format!("{runner}.packages-lock")),
        &format!(
            "another reg-run packages to {server} is installing on this laptop: run this one once it ends"
        ),
    )
}

/// The lock file at `path`, held: `busy` when another process holds it.
fn lock_file(path: &Path, busy: &str) -> Result<fs::File, String> {
    let file = fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(fs::TryLockError::WouldBlock) => Err(busy.to_owned()),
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

/// The human port on `::1` too, where the laptop has IPv6: the browser's
/// `reg-run.localhost` may resolve there first, and the login code must reach this
/// relay, not whatever else listens at that port. Held, like the `127.0.0.1` one, from
/// before the session is minted to the end, so the ready lock vouches for both.
///
/// # Errors
/// When the port is taken there.
fn hold_v6(mux: &Mux, port: u16) -> Result<(), String> {
    match hold::listen(mux, &format!("[::1]:{port}"), Socket::Human) {
        Ok(_) => Ok(()),
        // No IPv6 here: nothing can listen there either.
        Err(e)
            if e.kind() == std::io::ErrorKind::AddrNotAvailable
                || e.raw_os_error() == Some(nix::errno::Errno::EAFNOSUPPORT as i32) =>
        {
            Ok(())
        }
        Err(e) => Err(format!(
            "[::1]:{port} is taken on this laptop ({e}): stop what listens there, or choose another with --port <number>"
        )),
    }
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

/// Writes the login page for a browser: a form that POSTs a one-time code (from the
/// runner, for the human token `client` sends) to `/login` at `base`, sent by a line
/// of script, with a Log in button without script. No token in any URL or history,
/// and nothing in a process's arguments or the opener's output.
///
/// `None` when the runner refused the session (`401`): it has ended.
///
/// # Errors
/// When no code came or the page cannot be written.
fn login_page(server: &str, client: &Client, base: &str) -> Result<Option<PathBuf>, String> {
    let code = match client.post("/login/code", &serde_json::Value::Null)? {
        (401, _) => return Ok(None),
        (200, body) => body["code"]
            .as_str()
            .filter(|c| reg_core::is_sha256_hex(c))
            .map(str::to_owned),
        (_, body) => {
            return Err(format!(
                "{server} gave no login code: {}",
                body["error"].as_str().unwrap_or("runner_error")
            ));
        }
    }
    .ok_or_else(|| format!("{server} gave no login code"))?;
    let page = login_file(server)?;
    let html = format!(
        "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\"><title>reg-run: log in to {server}</title></head>\n\
         <body><form method=\"post\" action=\"{base}/login\"><input type=\"hidden\" name=\"code\" value=\"{code}\">\
         <button>Log in to {server}</button></form>\n<script>document.forms[0].submit()</script></body></html>\n"
    );
    keep(&page, &html)?;
    Ok(Some(page))
}

/// Why `connect` stops when the runner refuses its session (`401`): ended on the server,
/// and a new session would undo a revocation.
fn session_ended(server: &str) -> String {
    format!(
        "stopped: {server} ended this laptop's session (revoked, replaced by a newer reg-run connect on this laptop, or 30 days old); run `reg-run connect {server}` again"
    )
}

/// Opens `page` in the default browser. Whether the opener ran; why not is printed.
fn open_browser(page: &Path) -> bool {
    let opener = if cfg!(target_os = "macos") {
        "open"
    } else {
        "xdg-open"
    };
    match Command::new(opener)
        .arg(page)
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

/// `reg-run open <server> [--no-open]`, on the laptop while `connect` runs: a new
/// login page, opened in the default browser, or with `--no-open` only its path
/// printed, for another browser or a browser that lost its cookie.
///
/// # Errors
/// When no `connect` to `server` runs, or no code came.
pub fn open(server: &str, launch: bool) -> Result<(), String> {
    let Some((url, tokens)) = ready(server)? else {
        return Err(format!(
            "reg-run connect {server} is not running here: start it; it logs the browser in"
        ));
    };
    let port = url.rsplit_once(':').map_or("", |(_, p)| p);
    let base = format!("http://{BROWSER_HOST}:{port}");
    let page = login_page(
        server,
        &Client::with_timeout(&url, Some(tokens.human), REQUEST)?,
        &base,
    )?
    .ok_or_else(|| {
        format!("{server} ended this laptop's session: reg-run connect {server} stops shortly")
    })?;
    if launch && open_browser(&page) {
        println!("reg-run: opened the login to {server} in your browser");
    } else {
        println!(
            "reg-run: open {} in the browser to log in, within a minute; it logs one browser in",
            page.display()
        );
    }
    Ok(())
}

/// The addresses, once the forwards answer: the UI and `login`, how its browser is
/// logged in; on the `first` connection, the remote command while the working
/// folder has no remote named after the server, and the agent route. The tokens
/// stay in their file.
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

/// Waits until `client` answers the runner on `server`, for up to [`SETTLE`]; a runner
/// of another protocol, or one that refuses the session (`401`), is an error at once,
/// never retried.
fn answers(server: &str, client: &Client, stopped: &dyn Fn() -> bool) -> Result<bool, String> {
    let end = Instant::now() + SETTLE;
    while Instant::now() < end && !stopped() {
        match client.get("/runs") {
            Ok((401, _)) => return Err(session_ended(server)),
            Ok(_) => return Ok(true),
            Err(ClientError::VersionMismatch(e) | ClientError::Moved(e)) => return Err(e),
            Err(ClientError::Unreachable(_)) => {}
        }
        pause(Duration::from_millis(300), stopped);
    }
    Ok(false)
}

/// What `connect` keeps between its looks at the runner: its session's client, what
/// was said, and the runs already notified.
struct Watch<'a> {
    server: &'a str,
    url: String,
    /// The address the browser is logged in at ([`browser_url`]).
    browser: String,
    agent: &'a str,
    /// Whether to open the browser logged in at the first answer (not `--no-open`).
    open: bool,
    told: BTreeSet<(u64, String)>,
    client: Client,
    announced: bool,
    /// Whether the remote command and the agent route were said.
    introduced: bool,
    next: Instant,
}

impl Watch<'_> {
    /// A new connection: looked at at once, and announced once it answers.
    fn start(&mut self) {
        self.announced = false;
        self.next = Instant::now();
    }

    /// Keeps the tunnel until stopped (`None`) or until it closes or stops answering:
    /// why.
    ///
    /// # Errors
    /// When the runner refuses the session (`401`) or speaks another protocol.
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
            self.poll()?;
            pause(TICK, stopped);
        }
        Ok(None)
    }

    /// One look at the runs, when it is due.
    ///
    /// # Errors
    /// When the runner refuses the session: revoked (`reg-run session revoke --all`, a
    /// newer `connect` on this laptop), past its backstop, or the runner's state reset.
    /// A new session would undo a revocation, so `connect` stops.
    fn poll(&mut self) -> Result<(), String> {
        // One clock per poll: a slow request never skips the next fetch.
        let now = Instant::now();
        if now < self.next {
            return Ok(());
        }
        self.next = now + POLL;
        match self.client.get("/runs") {
            Ok((200, body)) => {
                if !self.announced {
                    self.announced = true;
                    let login = if std::mem::take(&mut self.open) {
                        match login_page(self.server, &self.client, &self.browser) {
                            Ok(None) => return Err(session_ended(self.server)),
                            Ok(Some(page)) if open_browser(&page) => {
                                " (opened in your browser)".to_owned()
                            }
                            Ok(Some(page)) => {
                                format!("; to log a browser in, open {}", page.display())
                            }
                            Err(e) => {
                                eprintln!("reg-run: the browser was not opened: {e}");
                                String::new()
                            }
                        }
                    } else if self.introduced {
                        String::new()
                    } else {
                        format!("; `reg-run open {}` logs a browser in", self.server)
                    };
                    announce(
                        self.server,
                        &self.browser,
                        &login,
                        self.agent,
                        !self.introduced,
                    );
                    self.introduced = true;
                }
                notify_runs(&body, &mut self.told);
            }
            Ok((401, _)) => return Err(session_ended(self.server)),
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
}

/// Runs until stopped by SIGINT, SIGTERM or SIGHUP, or until the tunnel fails in a
/// way retrying cannot fix: a refused login, a taken address, a refused session, or
/// [`ATTEMPTS`] failures in a row while the laptop has a network. On a clean stop it
/// ends its session on the server; on any stop it deletes the token file and the
/// login page, still holding its lock. A session it could not end (the tunnel was
/// down) ends at this laptop's next `connect`.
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
    // Held until `connect` returns, across every reconnect; taken before the session
    // is minted, so a second `connect` refuses without ending the live session.
    let _lock = lock(server)?;
    let files = [token_file(server)?, login_file(server)?];
    let ran = run(server, port, agent, open);
    for file in &files {
        match fs::remove_file(file) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                eprintln!("reg-run: {}: {e}: remove it by hand", file.display());
            }
            _ => {}
        }
    }
    ran
}

/// [`connect`] under its lock.
fn run(server: &str, port: u16, agent: &str, open: bool) -> Result<(), String> {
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
    hold_v6(&mux, port)?;
    hold_open(&mux, agent, "--agent <address>", Socket::Agent)?;
    let laptop = laptop_id()?;
    // Minted at the first login, kept for the whole run: a reconnect never mints.
    let mut session: Option<(String, Watch)> = None;
    // Taken at the first runner that answers, and held to the end ([`ready_url`]).
    let mut ready = None;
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
        if session.is_none() {
            let minted = match tunnel.mint(&laptop, Kind::Connect, REQUEST) {
                Ok(minted) => minted,
                Err(failure) => {
                    next = backoff.fail(server, failure, true)?;
                    continue;
                }
            };
            let client = kept(server, &url, &tunnel, &minted)?;
            let watch = Watch {
                server,
                url: url.clone(),
                browser: browser_url(port),
                agent,
                open,
                told: BTreeSet::new(),
                client,
                announced: false,
                introduced: false,
                next: Instant::now(),
            };
            session = Some((minted.id, watch));
        }
        let Some((id, watch)) = session.as_mut() else {
            break;
        };
        tunnel.relay(&mux);
        watch.start();
        if !answers(server, &watch.client, &stopped)? && !stopped() {
            drop(tunnel);
            let failure = Failure::Other(format!(
                "the runner on {server} does not answer at {}: is `reg-run serve` running there?",
                watch.url
            ));
            next = backoff.fail(server, failure, true)?;
            continue;
        }
        if stopped() {
            end((server, Kind::Connect), &tunnel, id);
            break;
        }
        // Published only now that this connect relays to a runner that answers: the
        // addresses first, then the lock that vouches for them.
        if ready.is_none() {
            ready = Some(or_end(
                keep_addresses(server, &url, agent).and_then(|()| ready_lock(server)),
                (server, Kind::Connect),
                &tunnel,
                id,
            )?);
        }
        backoff.reset();
        // Said by `announce` at the first answer: the next state change is said anew.
        status = Status::default();
        let closed = watch.hold(&mut tunnel, &mut sensor, &stopped)?;
        let Some(why) = closed else {
            end((server, Kind::Connect), &tunnel, id);
            break;
        };
        drop(tunnel);
        next = Next::closed(server, &why);
    }
    Ok(())
}

/// Ends session `id` of `kind` on `server` over `tunnel`; a failure is said, and the
/// laptop's next session of that kind ends it.
fn end((server, kind): (&str, Kind), tunnel: &Tunnel, id: &str) {
    if let Err(e) = tunnel.end(id, REQUEST) {
        eprintln!(
            "reg-run: the session on {server} was not ended ({e}): the next reg-run {} here ends it",
            kind.as_str()
        );
    }
}

/// `result`, with session `id` ended first when it failed: a laptop file or lock
/// that could not be made leaves no session behind.
fn or_end<T>(
    result: Result<T, String>,
    session: (&str, Kind),
    tunnel: &Tunnel,
    id: &str,
) -> Result<T, String> {
    if result.is_err() {
        end(session, tunnel, id);
    }
    result
}

/// `connect`'s new session `minted` kept in the token file (0600), and a client at
/// `url` with its human token; the session ended when either fails.
fn kept(server: &str, url: &str, tunnel: &Tunnel, minted: &Minted) -> Result<Client, String> {
    let tokens = Tokens {
        session: minted.id.clone(),
        human: minted.human.clone(),
        git: minted.git.clone(),
    };
    let made = serde_json::to_string(&tokens)
        .map_err(|e| e.to_string())
        .and_then(|json| keep(&token_file(server)?, &json))
        .and_then(|()| Client::with_timeout(url, Some(tokens.human), REQUEST));
    or_end(made, (server, Kind::Connect), tunnel, &minted.id)
}

/// A tunnel a one-off command opened, on its own runtime (the tunnel ends first), and
/// the session it minted, ended when this drops.
struct Own {
    server: String,
    tunnel: Tunnel,
    session: String,
    mux: Mux,
    /// [`packages_lock`], released once the session is ended.
    _lock: fs::File,
}

impl Drop for Own {
    fn drop(&mut self) {
        end((&self.server, Kind::Packages), &self.tunnel, &self.session);
    }
}

/// The runner for a laptop command: its client (bound to `connect`'s listener when it
/// borrows that, [`Client::bound`]), the git token, and the tunnel it opened when it
/// did not use `connect`'s listener (closed when this drops).
pub struct Session {
    client: Client,
    git: String,
    own: Option<Own>,
}

impl Session {
    /// The tunnel of this command's own, if it opened one.
    #[must_use]
    pub fn tunnel(&self) -> Option<&Tunnel> {
        self.own.as_ref().map(|own| &own.tunnel)
    }

    /// The client. One that borrows `connect`'s listener looks at it again before each
    /// request: a `connect` stopped meanwhile (at a y/N, say), or another in its place,
    /// gets no token.
    #[must_use]
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Pushes `commit` from the clone at `clone` to the runner's repository `repo`
    /// with the session's git token ([`Client::push_commit`]).
    ///
    /// # Errors
    /// As [`Client::push_commit`].
    pub fn push_commit(&self, clone: &Path, repo: &str, commit: &str) -> Result<(), String> {
        self.client.push_commit(clone, repo, commit, &self.git)
    }
}

/// The runner on `server` for a one-off laptop command (`packages`): `connect`'s
/// listener and session when a `connect` that has logged in runs ([`ready_url`]) and
/// the runner answers there, else [`own_session`]. `timeout` is each later
/// request's; the look at `connect`'s listener takes [`REQUEST`] at most.
///
/// # Errors
/// Why the runner cannot be reached, or `stopped`.
pub fn session(
    server: &str,
    timeout: Duration,
    stopped: &dyn Fn() -> bool,
) -> Result<Session, String> {
    if let Some((url, tokens)) = ready(server)? {
        let probe = Client::with_timeout(&url, Some(tokens.human.clone()), REQUEST)?;
        let answer = probe.get("/runs");
        if let Err(ClientError::VersionMismatch(e)) = answer {
            return Err(e);
        }
        if matches!(answer, Ok((200, _))) {
            return Ok(Session {
                client: Client::with_timeout(&url, Some(tokens.human), timeout)?
                    .bound(server, &tokens.session),
                git: tokens.git,
                own: None,
            });
        }
    }
    own_session(server, timeout, stopped)
}

/// A tunnel of the command's own (one login) and a session of kind `packages`, ending
/// this laptop's older `packages` sessions and never a `connect`'s, with the human
/// socket on a free loopback port of its own, for as long as the command runs: a
/// `connect` that reconnects meanwhile does not touch it. The tokens stay in memory.
/// Once `stopped`, it gives up, its tunnel closed.
///
/// # Errors
/// Why the runner cannot be reached, or `stopped`.
pub fn own_session(
    server: &str,
    timeout: Duration,
    stopped: &dyn Fn() -> bool,
) -> Result<Session, String> {
    let dir = laptop_dir(server)?;
    eprintln!("reg-run: connecting to {server}…");
    let laptop = laptop_id()?;
    let mux = Mux::new()?;
    let tunnel = Tunnel::open(server, &mux, &crate::ssh::say_touch, stopped)
        .map_err(|f| f.text().to_owned())?;
    let runner = tunnel.runner_id(REQUEST).map_err(|f| f.text().to_owned())?;
    let lock = packages_lock(&dir, server, &runner)?;
    let minted = tunnel
        .mint(&laptop, Kind::Packages, REQUEST)
        .map_err(|f| f.text().to_owned())?;
    // Ends the session from here on, whatever fails.
    let mut own = Own {
        server: server.to_owned(),
        tunnel,
        session: minted.id,
        mux,
        _lock: lock,
    };
    let bound = hold_open(&own.mux, "127.0.0.1:0", "", Socket::Human)?;
    own.tunnel.relay(&own.mux);
    let url = format!("http://127.0.0.1:{}", bound.port());
    let probe = Client::with_timeout(&url, Some(minted.human.clone()), REQUEST)?;
    if !answers(server, &probe, stopped)? {
        if stopped() {
            return Err("stopped".into());
        }
        return Err(format!(
            "the runner on {server} does not answer: is `reg-run serve` running there?"
        ));
    }
    Ok(Session {
        client: Client::with_timeout(&url, Some(minted.human), timeout)?,
        git: minted.git,
        own: Some(own),
    })
}
