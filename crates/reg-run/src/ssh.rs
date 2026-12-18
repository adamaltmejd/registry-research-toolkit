//! ssh to a server, on the laptop (DESIGN.md, "The tunnel"): one plain ssh per session,
//! with no master and no control socket, so no other process can ride it to a shell.
//! `connect` and `packages` run `reg-run tunnel` over it (`crate::tunnel`); `update`
//! runs `sh` ([`Shell`]). Its options are on the command line, where the first value
//! wins over the user's config: no sharing, no forwards, no agent or X11 forwarding, no
//! local or configured remote command, no terminal. The ssh host, and how to log in to
//! it (`ProxyJump` included), is the laptop's own config.
//!
//! ssh runs with `-v`, read for the login's steps (a key accepted, a login), in its own
//! process group, killed whole when the session ends or a login is given up.

use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::os::unix::process::CommandExt as _;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::mpsc::{Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;

/// How often a wait looks at the stop flag and ssh.
const SLICE: Duration = Duration::from_millis(50);
/// How long a login that ended unanswered waits for its stdout reader to reach the
/// pipe's end, where an answer may still be.
const READER_ENDS: Duration = Duration::from_millis(500);
/// ssh's last lines kept, for the reason a connection or a command failed.
const KEEP_LINES: usize = 6;
/// ssh's keepalive: a request every [`ALIVE`] seconds, the connection closed after
/// [`ALIVE_MISSED`] unanswered, so a dead path is noticed within [`DEAD`] to
/// [`DEAD`] + [`ALIVE`] seconds.
const ALIVE: u64 = 5;
const ALIVE_MISSED: u64 = 3;
const DEAD: u64 = ALIVE * ALIVE_MISSED;
/// A login that says nothing for this long, and is not waiting for a signature, is
/// given up: reg-run's own connect timeout. ssh's `ConnectTimeout` is not set: it also
/// bounds the banner exchange, which through a `ProxyJump` waits on the jump host's
/// login, so it cut that touch (trial, 2026-12-18).
const STALL: Duration = Duration::from_secs(10);
/// The longest a login may take outside signatures, however much ssh (or a chatty
/// `ProxyCommand`) prints.
const OPEN_MAX: Duration = Duration::from_secs(30);
/// How long a key may wait for its signature (a touch, an agent's prompt) before the
/// attempt is given up as unsigned; the key usually gives up sooner itself. Each key
/// the server accepts adds it to [`OPEN_MAX`].
const SIGN_WAIT: Duration = Duration::from_mins(1);
/// How long ssh may be silent after an agent key is accepted before the human is told
/// to confirm: a plain agent key signs in milliseconds and raises nothing.
const PROMPT_AFTER: Duration = Duration::from_secs(2);
/// The most the account's shell startup files may print before what runs on the
/// server answers (`reg-run tunnel`'s first line, [`Shell`]'s start mark).
pub(crate) const NOISE_MAX: usize = 8 << 10;

/// The options every ssh of reg-run's runs with. Nothing newer than these: an older
/// ssh on a laptop would refuse an option it does not know.
fn options() -> [String; 14] {
    [
        // No master, no control socket: nothing another process can join.
        "ControlMaster=no",
        "ControlPath=none",
        "ControlPersist=no",
        // No forward of the config's, no laptop agent or display on the server.
        "ClearAllForwardings=yes",
        "ForwardAgent=no",
        "ForwardX11=no",
        "Tunnel=no",
        // A `LocalCommand` printing to stdout would corrupt the stream; a configured
        // `RemoteCommand` would make ssh refuse ours.
        "PermitLocalCommand=no",
        "RemoteCommand=none",
        "RequestTTY=no",
        "EscapeChar=none",
        // ssh never prompts: a login that needs typing is refused ([`Failure::from_ssh`]).
        "BatchMode=yes",
        &format!("ServerAliveInterval={ALIVE}"),
        &format!("ServerAliveCountMax={ALIVE_MISSED}"),
    ]
    .map(str::to_owned)
}

/// An ssh child, its whole process group killed and the child reaped when it goes
/// out of scope (on a signal, an error or a panic): a `ProxyJump`'s ssh or a
/// `ProxyCommand` would outlive it, holding the pipes or waiting on the key.
pub(crate) struct Ssh(Child);

impl Ssh {
    /// Kills what is left of the group: the group outlives a reaped ssh while a
    /// member runs, so its id is still the group's.
    fn kill_group(&self) {
        let _ = killpg(Pid::from_raw(self.0.id().cast_signed()), Signal::SIGKILL);
    }
}

impl Drop for Ssh {
    fn drop(&mut self) {
        self.kill_group();
        let _ = self.0.wait();
    }
}

/// Why a connection or a command over it failed.
#[derive(Debug)]
pub enum Failure {
    /// The server refused the login, the host key or what runs there: trying again
    /// cannot help.
    Refused(String),
    /// The key did not sign: nobody confirmed it in time, or the agent declined. A
    /// human can fix it at the laptop, so `connect` waits for one.
    Key(String),
    /// The remote command ended after it had answered (its exit status or signal
    /// reached the laptop): the server closed the connection, and the path to it works.
    Closed(String),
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

/// `-v`'s lines for a login step done, the server's or a `ProxyJump`'s ssh's
/// (`Authenticated to <host> ([<address>]:<port>) using "publickey".`, and a key
/// accepted as one of two factors, `Authenticated using "<method>" with partial
/// success.`): the key accepted before them has signed.
const LOGGED_IN: [&str; 2] = ["Authenticated to ", "with partial success"];

/// ssh runs with `-v`, which it also passes to a `ProxyJump`'s ssh, for the line that
/// shows the server accepted a key, so ssh now asks it to sign (`debug1: Server
/// accepts key: <comment> ED25519-SK SHA256:…`); the key then signs, a `-SK` key after
/// a touch, an agent's after its own prompt. ssh's own prompt goes to a terminal only,
/// never to a pipe.
const KEY_ACCEPTED: &str = "debug1: Server accepts key:";

/// `-v`'s lines that are not why a connection failed: kept out of the reason.
const VERBOSE: [&str; 5] = [
    "debug",
    // A `ProxyJump`'s ssh, stopped as the session closes.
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

/// `-v`'s lines for the remote command's end, which only the server sends
/// (`client_input_channel_req: channel 0 rtype exit-status reply 0`).
const EXITED: [&str; 2] = ["rtype exit-status", "rtype exit-signal"];

/// The start of a [`Shell`]'s marks on stderr: kept out of a step's lines.
const MARK: &str = "REG-RUN-MARK-";

impl Failure {
    #[must_use]
    pub fn text(&self) -> &str {
        match self {
            Failure::Refused(t) | Failure::Key(t) | Failure::Closed(t) | Failure::Other(t) => t,
        }
    }

    /// Classifies ssh's last lines; `up` when the session had answered, so its silent
    /// end is the keepalive's; `signing` when the server accepted a key and no login
    /// followed; `touching` when that key is a `-SK` one.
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
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent facts read from ssh's lines, not a state machine"
)]
pub(crate) struct Heard {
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
    /// A [`Shell`]'s marks seen, in order.
    marks: Vec<String>,
    /// Whether the remote command's exit status or signal reached ssh ([`EXITED`]).
    exited: bool,
    /// The bytes read since the last login, but for `-v`'s lines and marks: a
    /// [`Shell`]'s startup output on stderr, bounded like stdout's.
    noise: usize,
    /// Whether the last line counted in `noise` ended in a newline not yet counted: the
    /// one before a mark is the mark's own (`\n<mark>`), not startup output.
    newline: bool,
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
            marks: Vec::new(),
            exited: false,
            noise: 0,
            newline: false,
        }
    }

    /// Counts a line of `raw` bytes in `noise`, its newline once the next line shows
    /// it was not a mark's.
    fn count(&mut self, raw: usize) {
        self.noise += raw.saturating_sub(1) + usize::from(self.newline);
        self.newline = true;
    }

    /// `raw` is the line's length as read, its newline included: startup output is
    /// bounded in bytes sent, not in the text kept.
    fn hear(&mut self, line: String, raw: usize) {
        if line.trim().is_empty() {
            self.count(raw);
            return;
        }
        self.last = Instant::now();
        if line.starts_with(MARK) {
            self.marks.push(line.trim().to_owned());
            self.newline = false;
            return;
        }
        if EXITED.iter().any(|e| line.contains(e)) {
            self.exited = true;
        }
        // `-v`'s lines name no reason: they show a key accepted (a signature asked
        // for) and a login.
        if line.starts_with(KEY_ACCEPTED) {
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
        if LOGGED_IN.iter().any(|l| line.contains(l)) {
            self.signing = false;
            self.touching = false;
            self.unnoticed = false;
            // What ssh said before a login (a jump host's) is not why a later step fails.
            if line.contains(LOGGED_IN[0]) {
                self.lines.clear();
                self.noise = 0;
                self.newline = false;
            }
        }
        if VERBOSE.iter().any(|v| line.starts_with(v)) {
            return;
        }
        self.count(raw);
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

    /// Why ssh ended, from its lines alone ([`Failure::from_ssh`]).
    fn failure(&self, server: &str, up: bool) -> Failure {
        Failure::from_ssh(
            server,
            &self.lines.join("\n"),
            up,
            self.signing,
            self.touching,
        )
    }

    /// The lines, or that there were none.
    fn said(&self) -> String {
        match self.lines.join("\n").trim() {
            "" => "it printed nothing".to_owned(),
            said => said.to_owned(),
        }
    }
}

impl Tail {
    /// ssh's stderr, `-v`'s debug lines read, not kept. Read as bytes: a line that is
    /// not UTF-8 (a step's diagnostic) is shown lossily and does not end the reading.
    fn of(pipe: impl std::io::Read + Send + 'static) -> Tail {
        let heard = Arc::new(Mutex::new(Heard::new()));
        let shared = heard.clone();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(pipe).split(b'\n').map_while(Result::ok) {
                let raw = line.len() + 1;
                let line = line.strip_suffix(b"\r").unwrap_or(&line);
                shared
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .hear(String::from_utf8_lossy(line).into_owned(), raw);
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

    /// Whether the reader stopped: the pipe closed, or failed.
    fn stopped(&self) -> bool {
        self.reader
            .as_ref()
            .is_none_or(std::thread::JoinHandle::is_finished)
    }

    /// Waits for the pipe to close (the child has exited): no line is lost.
    fn finish(&mut self) {
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

/// What runs on the server after the login.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Remote {
    /// `reg-run tunnel` (`crate::tunnel`).
    Tunnel,
    /// `sh`, reading `update`'s steps ([`Shell`]).
    Shell,
}

impl Remote {
    fn words(self) -> &'static [&'static str] {
        match self {
            Remote::Tunnel => &["reg-run", "tunnel"],
            Remote::Shell => &["sh"],
        }
    }

    /// Why ssh ended with exit `code` (`None`: a signal), `up` once the remote
    /// command had answered. 255 is ssh's own failure, read from its lines. Any other
    /// status before the answer is the remote command's: refused, never a retry, which
    /// would ask for another touch. After it, the remote command's end (a status, or a
    /// signal there that ssh reports as 255) is [`Failure::Closed`].
    fn ended(self, server: &str, code: Option<i32>, heard: &Heard, up: bool) -> Failure {
        let command = self.words().join(" ");
        match code {
            // ssh exits 255 when the remote command was killed by a signal too.
            Some(255) if up && heard.exited => {
                Failure::Closed(format!("`{command}` on {server} was stopped"))
            }
            Some(255) => heard.failure(server, up),
            None => Failure::Other(format!("ssh {server} was stopped by a signal")),
            Some(code) if up => Failure::Closed(format!(
                "`{command}` on {server} ended with exit {code}: {}",
                heard.said()
            )),
            Some(code @ (126 | 127)) if self == Remote::Tunnel => Failure::Refused(format!(
                "{server} has no reg-run on the PATH an ssh command gets (exit {code}): \
                 install it there, with ~/.local/bin on that PATH"
            )),
            Some(2) if self == Remote::Tunnel => Failure::Refused(format!(
                "{server}'s reg-run has no `tunnel` command (an older release): run `reg-run update {server}`"
            )),
            Some(code) => Failure::Refused(format!(
                "`{command}` on {server} ended before it answered (exit {code}): {}",
                heard.said()
            )),
        }
    }
}

/// One ssh login running `remote` on `server`, its stdin and stdout piped to the
/// caller, its stderr read by a [`Tail`].
pub(crate) struct Login {
    server: String,
    remote: Remote,
    child: Ssh,
    tail: Tail,
    /// Whether the remote command has answered: a silent end after it is the
    /// keepalive's.
    up: bool,
}

impl Login {
    /// Starts ssh. A hardware key waits for a touch with no prompt, so the caller says
    /// first that it is connecting.
    ///
    /// # Errors
    /// When ssh cannot be started.
    pub(crate) fn spawn(
        server: &str,
        remote: Remote,
    ) -> Result<(Login, ChildStdin, ChildStdout), Failure> {
        let mut command = Command::new("ssh");
        command.args(["-T", "-v"]);
        for option in options() {
            command.arg("-o").arg(option);
        }
        let mut child = command
            .arg("--")
            .arg(server)
            .args(remote.words())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            // Its own process group: the terminal's Ctrl-C reaches reg-run alone, which
            // still needs the session to release what it holds, and ends it last.
            .process_group(0)
            .spawn()
            .map_err(|e| Failure::Other(format!("ssh: {e}")))?;
        let (Some(stdin), Some(stdout), Some(stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            return Err(Failure::Other("ssh: no pipes".into()));
        };
        let login = Login {
            server: server.to_owned(),
            remote,
            child: Ssh(child),
            tail: Tail::of(stderr),
            up: false,
        };
        Ok((login, stdin, stdout))
    }

    /// Waits for the login, under reg-run's timers, until `ready` (given ssh's lines so
    /// far) says the remote command answered, or why it cannot. `touch` runs each
    /// time ssh waits for a key to sign (a `-SK` key at once, an agent's after
    /// [`PROMPT_AFTER`]; twice through a jump host).
    ///
    /// # Errors
    /// Why the login failed: [`Failure::Refused`] when retrying cannot help.
    pub(crate) fn wait(
        &mut self,
        touch: &dyn Fn(),
        stopped: &dyn Fn() -> bool,
        ready: &mut dyn FnMut(&Heard) -> Option<Result<(), Failure>>,
    ) -> Result<(), Failure> {
        let server = self.server.clone();
        let mut told = 0;
        let started = Instant::now();
        loop {
            if stopped() {
                return Err(Failure::Other("stopped".into()));
            }
            let (asked, accepted, signing, quiet, answered) = {
                let mut heard = self.tail.heard();
                let answered = ready(&heard);
                (
                    heard.notices(),
                    heard.accepted,
                    heard.signing,
                    heard.last.elapsed(),
                    answered,
                )
            };
            for _ in told..asked {
                touch();
            }
            told = asked;
            // What the remote command said wins over how ssh then ended (killed by a
            // closed pipe).
            if let Some(Err(refused)) = answered {
                return Err(refused);
            }
            // An answer before ssh ended makes its end a reconnect, not a refusal.
            self.up = answered.is_some();
            if let Err(failure) = self.check() {
                return Err(self.answered_late(failure, ready));
            }
            if answered.is_some() {
                // What ssh said while it logged in is not why it closes later.
                self.tail.heard().lines.clear();
                return Ok(());
            }
            // A signature awaited is never cut by the connect timeout, only by its own.
            let limit = if signing { SIGN_WAIT } else { STALL };
            let late = started.elapsed()
                > OPEN_MAX + SIGN_WAIT * u32::try_from(accepted).unwrap_or(u32::MAX);
            if quiet > limit || late {
                // The whole group, with the child: [`Ssh`]'s drop when this returns.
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
            std::thread::sleep(SLICE);
        }
    }

    /// ssh ended (`failure`) before `ready` said the remote command answered: its
    /// stdout may still hold the answer, which the reader reads to the pipe's end. An
    /// answer found within [`READER_ENDS`] makes the end a reconnect ([`Remote::ended`]
    /// after it answered); a refusal in it wins.
    fn answered_late(
        &mut self,
        failure: Failure,
        ready: &mut dyn FnMut(&Heard) -> Option<Result<(), Failure>>,
    ) -> Failure {
        if self.up {
            return failure;
        }
        let until = Instant::now() + READER_ENDS;
        while Instant::now() < until {
            let answered = ready(&self.tail.heard());
            match answered {
                Some(Err(refused)) => return refused,
                Some(Ok(())) => {
                    self.up = true;
                    return self.check().err().unwrap_or(failure);
                }
                None => std::thread::sleep(SLICE),
            }
        }
        failure
    }

    /// Whether ssh still runs; once it has ended, why ([`Remote::ended`]).
    ///
    /// # Errors
    /// Why ssh ended.
    pub(crate) fn check(&mut self) -> Result<(), Failure> {
        let status = match self.child.0.try_wait() {
            Ok(None) => return Ok(()),
            Ok(Some(status)) => status,
            Err(e) => return Err(Failure::Other(format!("ssh: {e}"))),
        };
        // A `ProxyCommand` left running would hold stderr open, and the join below
        // would wait on it.
        self.child.kill_group();
        self.tail.finish();
        let heard = self.tail.heard();
        Err(self
            .remote
            .ended(&self.server, status.code(), &heard, self.up))
    }
}

/// `touch` for a command at a terminal: one line each time ssh waits for the key.
pub fn say_touch() {
    eprintln!("reg-run: confirm the login on your laptop: ssh is waiting for your key");
}

/// `update`'s shell on the server (DESIGN.md, "Updating the server"): one ssh running
/// `sh`, for the whole update, whatever the server's reg-run is. Each step runs as
/// `sh -c '<script>'` with no stdin, its output in temporary files there, so a step
/// never reads the command stream and a dropped connection does not stop it halfway;
/// then the shell prints a mark of the step's own with its status on stdout and
/// stderr. A step ends when both marks are read.
pub struct Shell {
    login: Login,
    /// The steps' text, written in order by a thread of its own.
    input: Sender<Vec<u8>>,
    /// stdout as it comes, by a thread of its own.
    output: Receiver<Vec<u8>>,
    /// stdout read and not yet taken by a step.
    out: Vec<u8>,
    marks: u64,
}

/// A step's end: its exit status and what it printed.
pub struct Done {
    pub status: i32,
    pub out: String,
    pub err: String,
}

impl Shell {
    /// Logs in and waits for the shell's start mark, past whatever the account's
    /// startup files print.
    ///
    /// # Errors
    /// Why the login failed.
    pub fn open(
        server: &str,
        touch: &dyn Fn(),
        stopped: &dyn Fn() -> bool,
    ) -> Result<Shell, Failure> {
        let (login, mut stdin, mut stdout) = Login::spawn(server, Remote::Shell)?;
        let (input, steps) = std::sync::mpsc::channel::<Vec<u8>>();
        std::thread::spawn(move || {
            for step in steps {
                if stdin.write_all(&step).is_err() {
                    break;
                }
            }
        });
        let (sent, output) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut buf = [0u8; 16 << 10];
            while let Ok(n @ 1..) = stdout.read(&mut buf) {
                if sent.send(buf[..n].to_vec()).is_err() {
                    break;
                }
            }
        });
        let mut shell = Shell {
            login,
            input,
            output,
            out: Vec::new(),
            marks: 0,
        };
        let mark = shell.mark();
        shell.send(format!(
            "printf '\\n%s 0\\n' {mark}; printf '\\n%s\\n' {mark} >&2\n"
        ));
        let Shell {
            login, output, out, ..
        } = &mut shell;
        let server = server.to_owned();
        login.wait(touch, stopped, &mut |heard| {
            out.extend(output.try_iter().flatten());
            // Each pipe's startup output is bounded before its mark counts: on stdout by
            // the mark's offset, on stderr by the bytes read before it (not ssh's `-v`).
            let at = mark_at(out, &mark);
            // Before the mark is whole, its part read so far is not counted.
            let printed = at.unwrap_or_else(|| out.len().saturating_sub(mark.len() + 4));
            if printed > NOISE_MAX || heard.noise > NOISE_MAX {
                return Some(Err(Failure::Refused(format!(
                    "the shell on {server} did not start: its startup files printed more than {} KiB",
                    NOISE_MAX >> 10
                ))));
            }
            // Taken only with both marks read: a step's text after it stays.
            (at.is_some() && heard.marks.contains(&mark) && take_mark(out, &mark).is_some())
                .then_some(Ok(()))
        })?;
        shell.login.tail.heard().marks.clear();
        Ok(shell)
    }

    /// A mark no step's output holds by chance.
    fn mark(&mut self) -> String {
        self.marks += 1;
        let seed = format!(
            "{}:{:?}:{}",
            std::process::id(),
            std::time::SystemTime::now(),
            self.marks
        );
        format!("{MARK}{}", &reg_core::sha256_hex(seed.as_bytes())[..16])
    }

    fn send(&self, text: String) {
        let _ = self.input.send(text.into_bytes());
    }

    /// Sends `text` to the shell, which ends with `mark`'s two lines, and waits for
    /// both.
    fn step(
        &mut self,
        text: String,
        mark: &str,
        stopped: &dyn Fn() -> bool,
    ) -> Result<Done, String> {
        self.login.tail.heard().lines.clear();
        self.send(text);
        loop {
            if stopped() {
                return Err("stopped".into());
            }
            self.out.extend(self.output.try_iter().flatten());
            let seen = self.login.tail.heard().marks.iter().any(|m| m == mark);
            if seen && let Some((out, status)) = take_mark(&mut self.out, mark) {
                let mut heard = self.login.tail.heard();
                heard.marks.clear();
                let err = std::mem::take(&mut heard.lines).join("\n");
                // Parsed and hashed as it is (a server config): never lossily.
                let out = String::from_utf8(out).map_err(|e| {
                    format!(
                        "its output is not UTF-8 (at byte {})",
                        e.utf8_error().valid_up_to()
                    )
                })?;
                return Ok(Done { status, out, err });
            }
            self.login.check().map_err(|f| f.text().to_owned())?;
            if self.login.tail.stopped() {
                return Err("ssh's stderr is no longer read: its mark cannot come".into());
            }
            std::thread::sleep(SLICE);
        }
    }

    /// Runs `script` as one step: `sh -c` with no stdin, so it never reads the
    /// command stream.
    ///
    /// # Errors
    /// When the shell or the connection ended; the script's own failure is its status.
    pub fn exec(&mut self, script: &str, stopped: &dyn Fn() -> bool) -> Result<Done, String> {
        let mark = self.mark();
        let text = format!(
            r#"o=$(mktemp) && e=$(mktemp) || exit 1
sh -c {} </dev/null >"$o" 2>"$e"; s=$?
cat "$o" || exit 1; printf '\n%s %s\n' {mark} "$s"; cat "$e" >&2 || exit 1; printf '\n%s\n' {mark} >&2; rm -f "$o" "$e"
"#,
            quote(script)
        );
        self.step(text, &mark, stopped)
    }

    /// Runs `script` ([`Shell::exec`]): its stdout, or its failure named `what` with
    /// what it printed on stderr.
    ///
    /// # Errors
    /// The step's failure, or the connection's.
    pub fn run(
        &mut self,
        what: &str,
        script: &str,
        stopped: &dyn Fn() -> bool,
    ) -> Result<String, String> {
        let done = self
            .exec(script, stopped)
            .map_err(|e| format!("{what} on {}: {e}", self.login.server))?;
        if done.status == 0 {
            return Ok(done.out);
        }
        let shown = match done.err.trim() {
            "" => "it printed nothing",
            shown => shown,
        };
        Err(format!("{what} on {} failed: {shown}", self.login.server))
    }

    /// Appends `bytes` to the file `path` (a shell word) on the server, as base64
    /// here-documents of about 1 MiB each, read by the shell itself: no step reads
    /// the command stream, and a small `/tmp` (where shells keep here-documents) is
    /// enough.
    ///
    /// # Errors
    /// When a chunk is not written, named `what`.
    pub fn append(
        &mut self,
        what: &str,
        path: &str,
        bytes: &[u8],
        stopped: &dyn Fn() -> bool,
    ) -> Result<(), String> {
        for chunk in bytes.chunks(1 << 20) {
            let mark = self.mark();
            // `_` is outside base64's alphabet, so no line of the chunk ends it.
            let text = format!(
                "base64 -d >> {path} <<'_REG_RUN_'\n{}_REG_RUN_\ns=$?; printf '\\n%s %s\\n' {mark} \"$s\"; printf '\\n%s\\n' {mark} >&2\n",
                base64(chunk)
            );
            let done = self.step(text, &mark, stopped)?;
            if done.status != 0 {
                return Err(format!(
                    "{what} on {} failed: {}",
                    self.login.server,
                    done.err.trim()
                ));
            }
        }
        Ok(())
    }
}

/// Takes what precedes `mark`'s line (`\n<mark> <status>\n`) out of `out`, with the
/// status, once the whole line is there.
fn take_mark(out: &mut Vec<u8>, mark: &str) -> Option<(Vec<u8>, i32)> {
    let at = mark_at(out, mark)?;
    let head = mark.len() + 2;
    let rest = &out[at + head..];
    let end = rest.iter().position(|&b| b == b'\n')?;
    let status = std::str::from_utf8(&rest[..end]).ok()?.parse().ok()?;
    let text = out[..at].to_vec();
    out.drain(..=at + head + end);
    Some((text, status))
}

/// Where `mark`'s line (`\n<mark> `) starts in `out`.
fn mark_at(out: &[u8], mark: &str) -> Option<usize> {
    let head = format!("\n{mark} ");
    out.windows(head.len()).position(|w| w == head.as_bytes())
}

/// `text` as one single-quoted shell word.
pub(crate) fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', r"'\''"))
}

/// `bytes` in base64, in lines of 76.
fn base64(bytes: &[u8]) -> String {
    bytes
        .chunks(57)
        .map(|line| crate::upstream::base64(line) + "\n")
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{Failure, Heard, Remote};

    fn heard(stderr: &str) -> Heard {
        let mut heard = Heard::new();
        for line in stderr.lines() {
            heard.hear(line.to_owned(), line.len() + 1);
        }
        heard
    }

    /// ssh's stderr, as `-v` prints it, to the failure `connect` acts on.
    fn failure(stderr: &str) -> Failure {
        heard(stderr).failure("srv", false)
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

    /// The tunnel's exit status before it answered: ssh's own failure (255) is read
    /// from its lines, a signal is retried, and the remote command's own end (no
    /// reg-run, an older one without `tunnel`, a failed start) stops `connect`. After
    /// it answered, the remote command's end, by a status or a signal there (ssh's
    /// 255 too), is the server closing the connection, and a silent 255 the path's.
    /// Fails if a remote status is retried before the answer (each retry asks for
    /// another touch), or if the server's close is read as the network's.
    #[test]
    fn the_remote_commands_end_is_refused_before_it_answered_and_closed_after() {
        let logged_in = heard(&format!(
            "{ACCEPTED}Authenticated to srv ([192.0.2.2]:22) using \"publickey\".\nreg-run: no config\n"
        ));
        for code in [0, 1, 2, 126, 127] {
            let ended = Remote::Tunnel.ended("srv", Some(code), &logged_in, false);
            assert!(matches!(ended, Failure::Refused(_)), "exit {code}");
        }
        let network = heard("ssh: connect to host srv port 22: Network is unreachable\n");
        assert!(matches!(
            Remote::Tunnel.ended("srv", Some(255), &network, false),
            Failure::Other(_)
        ));
        assert!(matches!(
            Remote::Tunnel.ended("srv", None, &logged_in, false),
            Failure::Other(_)
        ));
        assert!(matches!(
            Remote::Tunnel.ended("srv", Some(1), &logged_in, true),
            Failure::Closed(_)
        ));
        let killed =
            heard("debug1: client_input_channel_req: channel 0 rtype exit-signal reply 0\n");
        assert!(matches!(
            Remote::Tunnel.ended("srv", Some(255), &killed, true),
            Failure::Closed(_)
        ));
        let timeout = heard("Timeout, server srv not responding.\n");
        assert!(matches!(
            Remote::Tunnel.ended("srv", Some(255), &timeout, true),
            Failure::Other(_)
        ));
    }
}
