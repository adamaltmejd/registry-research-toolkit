//! reg-run's own ssh connection to a server, on the laptop (DESIGN.md, "Commands"):
//! one master connection, opened once (one key touch), that carries `reg-run token`,
//! `connect`'s forwards and `packages`' `-R` tunnel. The master is reg-run's alone:
//! its own control socket and `ControlMaster=yes`, whatever the user's
//! `~/.ssh/config` says about sharing, so a user's `ControlMaster auto` neither takes
//! the forwards nor breaks them. The ssh host itself, and how to log in to it, is the
//! laptop's own config; every request over the master reads no config at all.
//!
//! `connect`'s master is at `<server>.ssh` in the laptop folder (`reg-run config-dir`), beside
//! `<server>.lock`, which `connect` holds for its whole run; a one-off command (`packages`, `submit`)
//! uses it while `connect` runs, else opens its own, beside it, for as long as it runs.

use std::fs::File;
use std::io::{BufRead as _, BufReader, Read as _};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;

/// How often a wait looks at the stop flag and the master.
const SLICE: Duration = Duration::from_millis(100);
/// ssh's last lines kept, for the reason a connection or a command failed.
const KEEP_LINES: usize = 6;
/// The longest control-socket path: under macOS's 104-byte socket limit, with
/// room for the suffix ssh adds while it binds.
const MAX_SOCKET_PATH: usize = 80;
/// ssh's keepalive: a request every [`ALIVE`] seconds, the master closed after
/// [`ALIVE_MISSED`] unanswered, so a dead path is noticed within [`DEAD`] to
/// [`DEAD`] + [`ALIVE`] seconds.
const ALIVE: u64 = 5;
const ALIVE_MISSED: u64 = 3;
pub const DEAD: u64 = ALIVE * ALIVE_MISSED;
/// A master that says nothing for this long while it connects, and is not waiting
/// for a signature, is given up: reg-run's own connect timeout. ssh's
/// `ConnectTimeout` is not set: it also bounds the banner exchange, which through a
/// `ProxyJump` waits on the jump host's login, so it cut that touch (trial,
/// 2026-12-18).
const STALL: Duration = Duration::from_secs(10);
/// The longest an attempt may take outside touches, however much ssh (or a chatty
/// `ProxyCommand`) prints.
const OPEN_MAX: Duration = Duration::from_secs(30);
/// How long a key may wait for its signature (a touch, an agent's prompt) before the
/// attempt is given up as unsigned; the key usually gives up sooner itself. Each key
/// the server accepts adds it to [`OPEN_MAX`].
const SIGN_WAIT: Duration = Duration::from_mins(1);
/// How long ssh may be silent after an agent key is accepted before the human is told
/// to confirm: a plain agent key signs in milliseconds and raises nothing.
const PROMPT_AFTER: Duration = Duration::from_secs(2);

/// An ssh child, stopped and reaped when it goes out of scope: on a signal, an
/// error or a panic.
pub(crate) struct Ssh(pub(crate) Child);

impl Drop for Ssh {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Why a connection or a command over it failed.
#[derive(Debug)]
pub enum Failure {
    /// The server refused the login, or the host key: trying again cannot help.
    Refused(String),
    /// The key did not sign: nobody confirmed it in time, or the agent declined. A human can fix it at the laptop, so `connect` waits for one.
    Key(String),
    /// Anything else: the network, a sleep, the server's sshd.
    Other(String),
}

/// What OpenSSH prints when the key did not sign: `sign_and_send_pubkey: signing
/// failed for <key> [from agent]: <why>`, and the agent's own refusal. A touch asked
/// for and no login after it is read as unsigned whatever ssh says, bar
/// [`TRANSPORT`] ([`Failure::from_ssh`]).
const KEY_UNSIGNED: [&str; 2] = ["signing failed for", "agent refused operation"];

/// What OpenSSH prints when the path itself failed: a network failure, even with a
/// touch awaited.
const TRANSPORT: [&str; 5] = [
    "Connection reset by ",
    "Broken pipe",
    "Network is unreachable",
    "No route to host",
    // macOS says `Can't`, Linux `Cannot`.
    "assign requested address",
];

/// `-v`'s lines for a login step done, the master's or a `ProxyJump`'s ssh's
/// (`Authenticated to <host> ([<address>]:<port>) using "publickey".`, and a key
/// accepted as one of two factors, `Authenticated using "<method>" with partial
/// success.`): the key accepted before them has signed.
const LOGGED_IN: [&str; 2] = ["Authenticated to ", "with partial success"];

/// The master runs with `-v`, which ssh also passes to a `ProxyJump`'s ssh, for the
/// line that shows the server accepted a key, so ssh now asks it to sign
/// (`debug1: Server accepts key: <comment> ED25519-SK SHA256:…`); the key then signs, a
/// `-SK` key after a touch, an agent's after its own prompt. ssh's own prompt goes to a
/// terminal only, never to a pipe.
const KEY_ACCEPTED: &str = "debug1: Server accepts key:";

/// `-v`'s lines that are not why a connection failed: kept out of the reason.
const VERBOSE: [&str; 5] = [
    "debug",
    // A `ProxyJump`'s ssh, stopped by the master as it closes.
    "Killed by signal",
    "Authenticated to",
    "Transferred:",
    "Bytes per second:",
];

/// What OpenSSH prints when the host key is refused: it wins over any other line, so
/// a host-key failure always stops `connect`.
const HOST_KEY: [&str; 2] = [
    "Host key verification failed",
    "REMOTE HOST IDENTIFICATION HAS CHANGED",
];

/// The methods that need typing, in `Permission denied (<methods>)`.
const TYPED: [&str; 2] = ["password", "keyboard-interactive"];

/// What OpenSSH prints when the login is refused.
const REFUSED: [&str; 2] = ["Permission denied", "Too many authentication failures"];

impl Failure {
    #[must_use]
    pub fn text(&self) -> &str {
        match self {
            Failure::Refused(t) | Failure::Key(t) | Failure::Other(t) => t,
        }
    }

    /// Classifies ssh's last lines; `up` when the master had connected, so its
    /// silent end is the keepalive's; `signing` when the server accepted a key and no
    /// login followed; `touching` when that key is a `-SK` one.
    fn from_ssh(server: &str, lines: &str, up: bool, signing: bool, touching: bool) -> Failure {
        let said = lines.trim();
        let has = |words: &[&str]| words.iter().any(|w| said.contains(w));
        // The server accepted the security key, so no login after it means it was not
        // touched: whatever ssh said next (a jump host's banner exchange cut,
        // `Permission denied` once ssh tried its other keys) is not a refusal, unless
        // the host key or the path itself failed. ssh's own line names the key's file,
        // so it is never quoted.
        if !has(&HOST_KEY) && (has(&KEY_UNSIGNED) || (touching && !up && !has(&TRANSPORT))) {
            return Failure::Key(format!(
                "{server}'s login needs your key: it did not sign (a prompt not confirmed, or a security key not touched)"
            ));
        }
        if said.is_empty() {
            return Failure::Other(if up {
                format!("the connection to {server} stopped answering (no reply for {DEAD} s)")
            } else {
                format!("ssh {server} stopped without saying why")
            });
        }
        // A ProxyCommand's own lines (gcloud's warnings) are not the reason: only the
        // refusal is quoted.
        let quoted = |words: &[&str]| {
            said.lines()
                .filter(|l| words.iter().any(|w| l.contains(w)))
                .collect::<Vec<_>>()
                .join("\n")
        };
        let refused = |reason: String| {
            Failure::Refused(format!(
                "{server} refused the ssh login: {reason}\nCheck that `ssh {server}` works in a terminal (the key, the agent, the host key)"
            ))
        };
        let host_key = quoted(&HOST_KEY);
        if !host_key.is_empty() {
            return refused(host_key);
        }
        let login = quoted(&REFUSED);
        if login.is_empty() {
            return Failure::Other(format!("ssh {server}: {said}"));
        }
        // `Permission denied (publickey,password)`: the methods ssh could still use.
        let typed = said.lines().any(|l| {
            l.split_once("Permission denied (")
                .and_then(|(_, m)| m.split_once(')'))
                .is_some_and(|(m, _)| m.split(',').any(|m| TYPED.contains(&m)))
        });
        // A key accepted and never used (a passphrase key not in the agent) is not a
        // login that needs typing: the password only shows in ssh's list.
        if typed && !signing {
            return Failure::Refused(format!(
                "{server} asks for a password or code; reg-run connect needs a login ssh can complete without typing: a key in your ssh agent, a security key, or a Secure Enclave / Touch ID agent key"
            ));
        }
        refused(login)
    }
}

/// The last [`KEEP_LINES`] of a pipe, read as they come, so the child never blocks
/// on a full pipe.
struct Tail {
    heard: Arc<Mutex<Heard>>,
    reader: Option<JoinHandle<()>>,
}

/// What a [`Tail`] has heard so far.
struct Heard {
    lines: Vec<String>,
    /// Keys the server accepted: each adds [`SIGN_WAIT`] to [`OPEN_MAX`].
    accepted: usize,
    /// The notices due so far: a `-SK` key at once, an agent's after [`PROMPT_AFTER`]
    /// of silence.
    notices: usize,
    /// An agent key accepted and not yet noticed.
    unnoticed: bool,
    /// Whether the server accepted any key and no login followed yet: ssh waits for
    /// its signature.
    signing: bool,
    /// Whether that key is a `-SK` one: no login after it means it was not touched.
    touching: bool,
    /// When ssh last printed a line that is not blank: one that says nothing for a
    /// while is stuck, or waits for a touch.
    last: Instant,
}

impl Heard {
    fn new() -> Heard {
        Heard {
            lines: Vec::new(),
            accepted: 0,
            notices: 0,
            unnoticed: false,
            signing: false,
            touching: false,
            last: Instant::now(),
        }
    }

    fn hear(&mut self, line: String, verbose: bool) {
        if line.trim().is_empty() {
            return;
        }
        self.last = Instant::now();
        // `-v`'s lines name no reason: they show a key accepted (a signature asked
        // for) and a login.
        if verbose && line.starts_with(KEY_ACCEPTED) {
            self.accepted += 1;
            self.signing = true;
            if line.contains("-SK") {
                self.notices += 1;
                self.unnoticed = false;
                self.touching = true;
            } else {
                self.unnoticed = true;
            }
        }
        if verbose && LOGGED_IN.iter().any(|l| line.contains(l)) {
            self.signing = false;
            self.touching = false;
            self.unnoticed = false;
            // What ssh said before a login (a jump host's) is not why a later step fails.
            if line.contains(LOGGED_IN[0]) {
                self.lines.clear();
            }
        }
        if verbose && VERBOSE.iter().any(|v| line.starts_with(v)) {
            return;
        }
        self.lines.push(line);
        let excess = self.lines.len().saturating_sub(KEEP_LINES);
        self.lines.drain(..excess);
    }

    /// The notices due now: an agent key whose prompt ssh has waited on for
    /// [`PROMPT_AFTER`].
    fn notices(&mut self) -> usize {
        if self.signing && self.unnoticed && self.last.elapsed() > PROMPT_AFTER {
            self.unnoticed = false;
            self.notices += 1;
        }
        self.notices
    }

    /// Why ssh ended, once it has ([`Failure::from_ssh`]).
    fn failure(&self, server: &str, up: bool) -> Failure {
        Failure::from_ssh(
            server,
            &self.lines.join("\n"),
            up,
            self.signing,
            self.touching,
        )
    }
}

impl Tail {
    /// `verbose`: the pipe is a `-v` ssh's, whose debug lines are read, not kept.
    fn of(pipe: impl std::io::Read + Send + 'static, verbose: bool) -> Tail {
        let heard = Arc::new(Mutex::new(Heard::new()));
        let shared = heard.clone();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(pipe).lines().map_while(Result::ok) {
                shared
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .hear(line, verbose);
            }
        });
        Tail {
            heard,
            reader: Some(reader),
        }
    }

    fn heard(&self) -> std::sync::MutexGuard<'_, Heard> {
        self.heard
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Forgets the lines so far: what ssh said while it logged in is not why it
    /// closes later.
    fn clear(&self) {
        self.heard().lines.clear();
    }

    /// The lines, once the pipe is closed (the child has exited): none is lost.
    fn finish(&mut self) -> String {
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
        self.heard().lines.join("\n")
    }

    /// Why ssh ended, once it has: its lines classified ([`Failure::from_ssh`]).
    fn failure(&mut self, server: &str, up: bool) -> Failure {
        self.finish();
        self.heard().failure(server, up)
    }
}

/// A master connection: this process's own, or `connect`'s.
pub struct Connection {
    server: String,
    socket: PathBuf,
    /// The master and its stderr, when this process opened it; `None` when it is
    /// `connect`'s.
    master: Option<(Ssh, Tail)>,
    /// The forwards this process added (`-L` or `-R`, and the spec), cancelled when
    /// it drops a master that is not its own.
    forwards: Vec<(&'static str, String)>,
    /// Whether the master has connected: a silent end after it is the keepalive's.
    up: bool,
}

/// `<server>.ssh` for `connect`; `<server>.<pid>.ssh` for a one-off command's own.
fn socket_path(server: &str, own: bool) -> Result<PathBuf, String> {
    if own {
        laptop_socket(server, &format!("{}.ssh", std::process::id()))
    } else {
        laptop_socket(server, "ssh")
    }
}

/// A socket of ssh's in the laptop folder: `<server>.<suffix>`.
pub(crate) fn laptop_socket(server: &str, suffix: &str) -> Result<PathBuf, String> {
    let path = crate::connect::laptop_dir(server)?.join(format!("{server}.{suffix}"));
    if path.as_os_str().len() > MAX_SOCKET_PATH {
        return Err(format!(
            "{}: ssh's socket path is too long; use a shorter ssh host name or config folder (`reg-run config-dir`)",
            path.display()
        ));
    }
    Ok(path)
}

/// The control path as ssh reads it: `%` is its token character.
fn control(socket: &Path) -> String {
    socket.display().to_string().replace('%', "%%")
}

/// `ssh` for a request over the master at `socket`: no config file (a user's
/// forwards or sharing settings never join the request), and no way to connect
/// on its own: with the master gone it fails rather than open a second
/// connection (another key touch). The caller adds its options, then the host.
fn over(socket: &Path) -> Command {
    let mut cmd = Command::new("ssh");
    cmd.args(["-F", "/dev/null", "-S"])
        .arg(control(socket))
        .args([
            "-o",
            "ControlMaster=no",
            "-o",
            "BatchMode=yes",
            "-o",
            "ProxyCommand=false",
        ]);
    cmd
}

/// Whether a master answers at `socket`.
fn alive_at(socket: &Path, server: &str) -> bool {
    over(socket)
        .args(["-O", "check", server])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

impl Connection {
    /// `connect`'s master, if one answers.
    #[must_use]
    pub fn of_connect(server: &str) -> Option<Connection> {
        let socket = socket_path(server, false).ok()?;
        alive_at(&socket, server).then(|| Connection {
            server: server.to_owned(),
            socket,
            master: None,
            forwards: Vec::new(),
            up: true,
        })
    }

    /// Opens a master: `connect`'s (`own` false; `connect` holds [`lock`]), or a
    /// one-off command's own. A hardware key waits for a touch with no prompt, so
    /// the caller says first that it is connecting, and `touch` runs each time ssh
    /// asks the key for one (twice through a jump host).
    ///
    /// # Errors
    /// Why the connection failed; [`Failure::Refused`] when retrying cannot help.
    pub fn open(
        server: &str,
        own: bool,
        touch: &dyn Fn(),
        stopped: &dyn Fn() -> bool,
    ) -> Result<Self, Failure> {
        let socket = socket_path(server, own).map_err(Failure::Refused)?;
        // A socket a crashed master left (`connect`'s under its [`lock`], a one-off
        // command's named by its own pid, never a live one): ssh would not replace it.
        let _ = std::fs::remove_file(&socket);
        let mut child = Command::new("ssh");
        child
            .args(["-N", "-v"])
            .arg("-S")
            .arg(control(&socket))
            .args([
                "-o",
                "ControlMaster=yes",
                "-o",
                "ControlPersist=no",
                // The forwards are reg-run's alone, never the config's.
                "-o",
                "ClearAllForwardings=yes",
                "-o",
                "BatchMode=yes",
                "-o",
                &format!("ServerAliveInterval={ALIVE}"),
                "-o",
                &format!("ServerAliveCountMax={ALIVE_MISSED}"),
            ])
            .arg(server)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            // Its own process group: the terminal's Ctrl-C reaches reg-run alone,
            // which still needs the connection to release what it holds, and
            // closes it last ([`Drop`]).
            .process_group(0);
        let mut child = Ssh(child
            .spawn()
            .map_err(|e| Failure::Other(format!("ssh: {e}")))?);
        let Some(stderr) = child.0.stderr.take() else {
            return Err(Failure::Other("ssh: no stderr".into()));
        };
        let tail = Tail::of(stderr, true);
        let mut connection = Connection {
            server: server.to_owned(),
            socket,
            master: Some((child, tail)),
            forwards: Vec::new(),
            up: false,
        };
        let mut told = 0;
        let started = Instant::now();
        loop {
            if stopped() {
                return Err(Failure::Other("stopped".into()));
            }
            connection.check()?;
            if let Some((master, tail)) = &mut connection.master {
                let (asked, accepted, signing, quiet) = {
                    let mut heard = tail.heard();
                    (
                        heard.notices(),
                        heard.accepted,
                        heard.signing,
                        heard.last.elapsed(),
                    )
                };
                for _ in told..asked {
                    touch();
                }
                told = asked;
                // A signature awaited is never cut by the connect timeout, only by its own.
                let limit = if signing { SIGN_WAIT } else { STALL };
                let late = started.elapsed()
                    > OPEN_MAX + SIGN_WAIT * u32::try_from(accepted).unwrap_or(u32::MAX);
                if quiet > limit || late {
                    // The whole group: a `ProxyJump`'s ssh or a `ProxyCommand` would
                    // outlive the master, still waiting on the key or holding the pipe.
                    let _ = killpg(Pid::from_raw(master.0.id().cast_signed()), Signal::SIGKILL);
                    let _ = master.0.wait();
                    return Err(if signing {
                        Failure::Key(format!(
                            "{server}'s login needs your key: it did not sign within {} s",
                            SIGN_WAIT.as_secs()
                        ))
                    } else if late {
                        Failure::Other(format!(
                            "ssh {server}: not connected within {} s",
                            started.elapsed().as_secs()
                        ))
                    } else {
                        Failure::Other(format!(
                            "ssh {server}: no answer for {} s while connecting",
                            STALL.as_secs()
                        ))
                    });
                }
            }
            if alive_at(&connection.socket, server) {
                connection.up = true;
                if let Some((_, tail)) = &connection.master {
                    tail.clear();
                }
                return Ok(connection);
            }
            std::thread::sleep(SLICE * 2);
        }
    }

    /// Whether the master still answers; a closed one says why.
    ///
    /// # Errors
    /// Why the master closed.
    pub fn check(&mut self) -> Result<(), Failure> {
        match &mut self.master {
            Some((master, tail)) => match master.0.try_wait() {
                Ok(None) => Ok(()),
                _ => Err(tail.failure(&self.server, self.up)),
            },
            None if alive_at(&self.socket, &self.server) => Ok(()),
            None => Err(Failure::Other(format!(
                "the connection reg-run connect keeps to {} closed",
                self.server
            ))),
        }
    }

    /// Runs `command` on the server over the master: its stdout, given up (the ssh
    /// child stopped) once stopped.
    ///
    /// # Errors
    /// The command's failure with what it printed on stderr.
    pub fn run(&self, command: &[&str], stopped: &dyn Fn() -> bool) -> Result<String, Failure> {
        self.run_with(command, &format!("`{}`", command.join(" ")), None, stopped)
    }

    /// `script` run by `sh` on the server (`update`), with `input` on its stdin if
    /// given; a failure is named `what`, never by the script's text.
    ///
    /// # Errors
    /// The script's failure with what it printed on stderr.
    pub fn script(
        &self,
        what: &str,
        script: &str,
        input: Option<Vec<u8>>,
        stopped: &dyn Fn() -> bool,
    ) -> Result<String, Failure> {
        // ssh hands the remote shell one command line: the script as one quoted word.
        let command = format!("sh -c '{}'", script.replace('\'', r"'\''"));
        self.run_with(&[&command], what, input, stopped)
    }

    fn run_with(
        &self,
        command: &[&str],
        what: &str,
        input: Option<Vec<u8>>,
        stopped: &dyn Fn() -> bool,
    ) -> Result<String, Failure> {
        let mut child = Ssh(over(&self.socket)
            .arg(&self.server)
            .args(command)
            .stdin(if input.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| Failure::Other(format!("ssh: {e}")))?);
        // Written on a thread of its own, closed at the end: the command sees EOF.
        if let (Some(bytes), Some(mut stdin)) = (input, child.0.stdin.take()) {
            std::thread::spawn(move || {
                let _ = std::io::Write::write_all(&mut stdin, &bytes);
            });
        }
        // Both pipes are read while it runs, so a long one never blocks it.
        let (Some(mut stdout), Some(stderr)) = (child.0.stdout.take(), child.0.stderr.take())
        else {
            return Err(Failure::Other("ssh: no pipes".into()));
        };
        let out = std::thread::spawn(move || {
            let mut text = String::new();
            let _ = stdout.read_to_string(&mut text);
            text
        });
        let mut err = Tail::of(stderr, false);
        let status = loop {
            if stopped() {
                return Err(Failure::Other("stopped".into()));
            }
            match child.0.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) => std::thread::sleep(SLICE),
                Err(e) => return Err(Failure::Other(format!("ssh: {e}"))),
            }
        };
        let out = out.join().unwrap_or_default();
        let err = err.finish();
        if status.success() {
            return Ok(out);
        }
        let shown = match err.trim() {
            "" => "it printed nothing",
            shown => shown,
        };
        Err(Failure::Other(format!(
            "{what} on {} failed: {shown}",
            self.server
        )))
    }

    /// Adds a forward to the master: `-L` (a laptop address to the server) or `-R`.
    ///
    /// # Errors
    /// What ssh said when the forward could not be made.
    pub fn forward(&mut self, kind: &'static str, spec: &str) -> Result<(), String> {
        self.request("forward", kind, spec)?;
        self.forwards.push((kind, spec.to_owned()));
        Ok(())
    }

    /// Removes a forward this process added. One ssh refuses to remove stays on
    /// the list, for the drop to try again.
    ///
    /// # Errors
    /// What ssh said.
    pub fn cancel(&mut self, kind: &'static str, spec: &str) -> Result<(), String> {
        self.request("cancel", kind, spec)?;
        self.forwards.retain(|(k, s)| !(*k == kind && s == spec));
        Ok(())
    }

    fn request(&self, op: &str, kind: &str, spec: &str) -> Result<(), String> {
        let out = over(&self.socket)
            .args(["-O", op, kind, spec, &self.server])
            .stdin(Stdio::null())
            .output()
            .map_err(|e| format!("ssh: {e}"))?;
        if out.status.success() {
            return Ok(());
        }
        let said = String::from_utf8_lossy(&out.stderr);
        Err(format!(
            "ssh could not {op} {kind} {spec} on the connection to {}: {}",
            self.server,
            said.trim()
        ))
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if self.master.is_some() {
            // Its forwards close with it.
            let _ = over(&self.socket)
                .args(["-O", "exit", &self.server])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
            // The master's own drop stops and reaps it, if `-O exit` did not.
            self.master = None;
            let _ = std::fs::remove_file(&self.socket);
        } else {
            for (kind, spec) in std::mem::take(&mut self.forwards) {
                if let Err(e) = self.request("cancel", kind, &spec) {
                    eprintln!("reg-run: {e}");
                }
            }
        }
    }
}

/// `touch` for a command at a terminal: one line each time ssh waits for the key.
pub fn say_touch() {
    eprintln!("reg-run: confirm the login on your laptop: ssh is waiting for your key");
}

/// `connect`'s lock on `server`, `<server>.lock`, held for its whole run (dropped with
/// the file): one `connect` per server, and while it runs, `submit` uses its
/// listener.
///
/// # Errors
/// When another `connect` to `server` holds it, or the file cannot be opened.
pub fn lock(server: &str) -> Result<File, String> {
    let path = socket_path(server, false)?.with_extension("lock");
    let file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    if file.try_lock().is_err() {
        return Err(format!(
            "another reg-run connect to {server} is running: stop it first"
        ));
    }
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::{Failure, Heard};

    /// ssh's stderr, as `-v` prints it, to the failure `connect` acts on.
    fn failure(stderr: &str) -> Failure {
        let mut heard = Heard::new();
        for line in stderr.lines() {
            heard.hear(line.to_owned(), true);
        }
        heard.failure("srv", false)
    }

    const ACCEPTED: &str = "debug1: Server accepts key: id ED25519-SK SHA256:a\n";
    const JUMP_LOGIN: &str = "Authenticated to jump ([192.0.2.1]:22) using \"publickey\".\n";

    /// A security key accepted and not touched, through a jump host, ends in whatever
    /// ssh says next (here the `Permission denied` of the keys it tried after): a key
    /// to touch, not a refused login that stops `connect`. Fails if the refusal is
    /// read before the touch, or if the jump host's login does not end its own touch
    /// (then a refusal after it would wait for a key).
    #[test]
    fn an_untouched_key_is_not_a_refused_login() {
        let denied = "user@srv: Permission denied (publickey).\n";
        let untouched = format!("{ACCEPTED}{JUMP_LOGIN}{ACCEPTED}{denied}");
        assert!(matches!(failure(&untouched), Failure::Key(_)));
        let refused = format!("{ACCEPTED}{JUMP_LOGIN}{denied}");
        assert!(matches!(failure(&refused), Failure::Refused(_)));
        // A refused host key stops `connect` even with a touch awaited.
        let host_key = format!("{ACCEPTED}Host key verification failed.\n");
        assert!(matches!(failure(&host_key), Failure::Refused(_)));
    }
}
