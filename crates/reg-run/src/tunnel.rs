//! The tunnel (DESIGN.md, "The tunnel"): one plain ssh session (`crate::ssh`) running
//! `reg-run tunnel` on the server, whose stdin and stdout carry yamux streams. Nothing
//! else of reg-run's reaches the server: no master, no control socket and no ssh
//! forward, so no other process of the user gets a shell through it.
//!
//! `reg-run tunnel` first writes one line, [`PREAMBLE`] with the runner protocol and
//! its release, after whatever the account's startup files print. Then the laptop opens
//! streams, each naming what it wants on its first line: `human` or `agent` (relayed to
//! that socket of the runner, resolved from the server's own config), `session id`,
//! `session new <laptop> <kind>` and `session end <id>` (the runner's stable id and a
//! laptop session's start and end, asked of the runner's control socket,
//! `crate::sessions`), `ping`, or `listen` (`packages`'
//! proxy, on the server's `127.0.0.1:7652` for as long as the stream is open; each
//! connection there is a stream from the server to the laptop). The server connects to
//! its own sockets and that one port only: no command, no path from the laptop.
//!
//! On the laptop a [`Mux`] owns one tokio runtime: the listeners `connect` keeps
//! (`crate::hold`) relay into whichever [`Tunnel`] is up. The laptop pings every
//! [`PING`]. While `packages`' listener is open, the server ends after [`ORPHAN`] with
//! no stream, so a tunnel orphaned by a dead path closes the listener even where sshd
//! keeps the session. Otherwise it waits: a laptop asleep longer than that keeps its
//! session (no new login) when ssh's connection survives the sleep.

use std::io;
use std::net::SocketAddr;
use std::os::fd::{AsFd as _, OwnedFd};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use nix::fcntl::{FcntlArg, OFlag, fcntl};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, ReadBuf};
use tokio::net::unix::pipe;
use tokio::net::{TcpListener, TcpStream, UnixStream};
use tokio::sync::{mpsc, oneshot, watch};

use crate::config::Config;
use crate::protocol::{RUNNER_PROTOCOL, VERSION};
use crate::ssh::{Failure, Login, NOISE_MAX, Remote};
use crate::store::Store;

/// The first word of `reg-run tunnel`'s first line: `reg-run-tunnel <protocol>
/// <release>`.
const PREAMBLE: &str = "reg-run-tunnel";
/// How often the laptop pings the server.
const PING: Duration = Duration::from_secs(15);
/// How long the server waits for any stream, while the package listener is open,
/// before it ends.
const ORPHAN: Duration = Duration::from_secs(45);
/// How long the laptop waits for ssh to end once the tunnel's pipes closed: its
/// status and lines say whether the server closed them or the path dropped.
const SSH_ENDS: Duration = Duration::from_secs(2);
/// The longest stream name, and the longest answer to a request.
const NAME_MAX: usize = 64;
const ANSWER_MAX: u64 = 64 << 10;
/// What the server answers `listen` with, and the end of the listener.
const LISTENING: &str = "listening";
const CLOSED: &str = "closed";
/// The start of a request's answer that says why the server cannot give it.
const REFUSED: &str = "refused: ";

/// The runner socket a relayed stream goes to.
#[derive(Clone, Copy)]
pub enum Socket {
    Human,
    Agent,
}

impl Socket {
    fn name(self) -> &'static str {
        match self {
            Socket::Human => "human",
            Socket::Agent => "agent",
        }
    }
}

/// A pair of pipes (or sockets) as one byte stream for yamux: the ssh child's stdout
/// and stdin on the laptop, fds 0 and 1 on the server. Non-blocking copies, so a
/// read is cancelled with its task (tokio's `stdin()` cannot be).
struct Pipes {
    read: pipe::Receiver,
    write: pipe::Sender,
}

impl Pipes {
    /// Inside the runtime.
    fn new(read: OwnedFd, write: OwnedFd) -> io::Result<Pipes> {
        for fd in [&read, &write] {
            let flags = OFlag::from_bits_retain(fcntl(fd.as_fd(), FcntlArg::F_GETFL)?);
            fcntl(fd.as_fd(), FcntlArg::F_SETFL(flags | OFlag::O_NONBLOCK))?;
        }
        Ok(Pipes {
            read: pipe::Receiver::from_owned_fd_unchecked(read)?,
            write: pipe::Sender::from_owned_fd_unchecked(write)?,
        })
    }
}

impl futures::io::AsyncRead for Pipes {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let mut buf = ReadBuf::new(buf);
        ready!(tokio::io::AsyncRead::poll_read(
            Pin::new(&mut self.read),
            cx,
            &mut buf
        ))?;
        Poll::Ready(Ok(buf.filled().len()))
    }
}

impl futures::io::AsyncWrite for Pipes {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        tokio::io::AsyncWrite::poll_write(Pin::new(&mut self.write), cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        tokio::io::AsyncWrite::poll_flush(Pin::new(&mut self.write), cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        tokio::io::AsyncWrite::poll_shutdown(Pin::new(&mut self.write), cx)
    }
}

/// A yamux stream as a tokio byte stream: closing its write side half-closes it.
pub(crate) struct Channel(yamux::Stream);

impl tokio::io::AsyncRead for Channel {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let n = ready!(futures::io::AsyncRead::poll_read(
            Pin::new(&mut self.0),
            cx,
            buf.initialize_unfilled()
        ))?;
        buf.advance(n);
        Poll::Ready(Ok(()))
    }
}

impl tokio::io::AsyncWrite for Channel {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        futures::io::AsyncWrite::poll_write(Pin::new(&mut self.0), cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures::io::AsyncWrite::poll_flush(Pin::new(&mut self.0), cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures::io::AsyncWrite::poll_close(Pin::new(&mut self.0), cx)
    }
}

type Reply = oneshot::Sender<Result<yamux::Stream, yamux::ConnectionError>>;

/// Opens streams on a tunnel's connection, through its driver ([`drive`]).
#[derive(Clone)]
pub(crate) struct Opener(mpsc::UnboundedSender<Reply>);

fn gone() -> io::Error {
    io::Error::new(io::ErrorKind::NotConnected, "the tunnel is closed")
}

impl Opener {
    async fn open(&self) -> io::Result<Channel> {
        let (reply, answer) = oneshot::channel();
        self.0.send(reply).map_err(|_| gone())?;
        let stream = answer
            .await
            .map_err(|_| gone())?
            .map_err(io::Error::other)?;
        Ok(Channel(stream))
    }

    /// A stream whose first line is `name`.
    pub(crate) async fn named(&self, name: &str) -> io::Result<Channel> {
        let mut channel = self.open().await?;
        channel.write_all(format!("{name}\n").as_bytes()).await?;
        Ok(channel)
    }

    pub(crate) async fn relayed(&self, socket: Socket) -> io::Result<Channel> {
        self.named(socket.name()).await
    }

    /// A request's answer: the stream named `name`, closed for writing, read to its end.
    async fn request(&self, name: &str) -> io::Result<String> {
        let mut channel = self.named(name).await?;
        channel.shutdown().await?;
        let mut answer = String::new();
        (&mut channel)
            .take(ANSWER_MAX)
            .read_to_string(&mut answer)
            .await?;
        Ok(answer)
    }
}

fn yamux_config() -> yamux::Config {
    yamux::Config::default()
}

/// Drives `connection` until it ends: opens the streams asked for through `opens`, and
/// hands each stream the other side opens to `inbound`.
async fn drive<T>(
    mut connection: yamux::Connection<T>,
    mut opens: mpsc::UnboundedReceiver<Reply>,
    mut inbound: impl FnMut(yamux::Stream),
) -> Result<(), yamux::ConnectionError>
where
    T: futures::io::AsyncRead + futures::io::AsyncWrite + Unpin,
{
    let mut waiting: std::collections::VecDeque<Reply> = std::collections::VecDeque::new();
    std::future::poll_fn(|cx| {
        loop {
            while let Poll::Ready(Some(reply)) = opens.poll_recv(cx) {
                waiting.push_back(reply);
            }
            if !waiting.is_empty()
                && let Poll::Ready(opened) = connection.poll_new_outbound(cx)
            {
                if let Some(reply) = waiting.pop_front() {
                    let _ = reply.send(opened);
                }
                continue;
            }
            match connection.poll_next_inbound(cx) {
                Poll::Ready(Some(Ok(stream))) => inbound(stream),
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Err(e)),
                Poll::Ready(None) => return Poll::Ready(Ok(())),
                Poll::Pending => return Poll::Pending,
            }
        }
    })
    .await
}

/// Reads one line of up to [`NAME_MAX`] bytes, one byte at a time.
async fn read_line(channel: &mut Channel) -> io::Result<String> {
    let mut line = Vec::new();
    loop {
        match channel.read_u8().await? {
            b'\n' => return String::from_utf8(line).map_err(io::Error::other),
            _ if line.len() >= NAME_MAX => return Err(io::Error::other("line too long")),
            byte => line.push(byte),
        }
    }
}

/// `reg-run tunnel`'s side: what one ssh session from the laptop reaches.
struct Server {
    store: Store,
    opener: Opener,
    /// When the laptop last opened a stream.
    seen: Mutex<Instant>,
    /// Whether `packages`' listener is open.
    listening: AtomicBool,
}

impl Server {
    fn saw(&self) {
        *self
            .seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Instant::now();
    }

    fn idle(&self) -> Duration {
        self.seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .elapsed()
    }

    fn socket(&self, socket: Socket) -> PathBuf {
        match socket {
            Socket::Human => crate::serve::human_socket(&self.store.root),
            Socket::Agent => crate::serve::agent_socket(&self.store.root),
        }
    }
}

/// `reg-run tunnel [--config FILE]`, on the server, run by ssh from the laptop: the
/// preamble on stdout, then yamux over stdin and stdout until stdin ends, or no stream
/// came for [`ORPHAN`] while the package listener is open.
///
/// # Errors
/// When the config or the state folder cannot be read (before the preamble, so the
/// laptop says why and stops), or the connection fails.
pub fn serve(config_path: &Path) -> Result<(), String> {
    let config = Config::load_unpinned(config_path)?;
    let store =
        Store::open(&config.state).map_err(|e| format!("{}: {e}", config.state.display()))?;
    let read = io::stdin()
        .as_fd()
        .try_clone_to_owned()
        .map_err(|e| format!("stdin: {e}"))?;
    let write = io::stdout()
        .as_fd()
        .try_clone_to_owned()
        .map_err(|e| format!("stdout: {e}"))?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("the tunnel's runtime: {e}"))?;
    runtime.block_on(async move {
        let mut pipes = Pipes::new(read, write).map_err(|e| format!("the tunnel's pipes: {e}"))?;
        // On a line of its own, after startup output that did not end its last line.
        let line = format!("\n{PREAMBLE} {RUNNER_PROTOCOL} {VERSION}\n");
        pipes
            .write
            .write_all(line.as_bytes())
            .await
            .map_err(|e| format!("stdout: {e}"))?;
        let (opener, opens) = mpsc::unbounded_channel();
        let server = Arc::new(Server {
            store,
            opener: Opener(opener),
            seen: Mutex::new(Instant::now()),
            listening: AtomicBool::new(false),
        });
        let connection = yamux::Connection::new(pipes, yamux_config(), yamux::Mode::Server);
        let answering = server.clone();
        let driven = drive(connection, opens, move |stream| {
            tokio::spawn(answer(Channel(stream), answering.clone()));
        });
        tokio::select! {
            ended = driven => ended.map_err(|e| format!("the tunnel: {e}")),
            () = orphaned(&server) => Ok(()),
        }
    })
}

/// Returns once no stream has come for [`ORPHAN`] while the package listener is open.
async fn orphaned(server: &Server) {
    loop {
        tokio::time::sleep(Duration::from_secs(5)).await;
        if server.listening.load(Ordering::Relaxed) && server.idle() >= ORPHAN {
            return;
        }
    }
}

/// One stream from the laptop, by its first line.
async fn answer(mut channel: Channel, server: Arc<Server>) {
    let Ok(name) = read_line(&mut channel).await else {
        return;
    };
    server.saw();
    let _ = match name.as_str() {
        "human" => relay(channel, server.socket(Socket::Human)).await,
        "agent" => relay(channel, server.socket(Socket::Agent)).await,
        "ping" => say(&mut channel, "pong").await,
        "listen" => listen(channel, &server).await,
        // The runner id and a session's start and end only: `list` and `revoke-all` are
        // a human's over ssh (`reg-run session`).
        session => match session.strip_prefix("session ") {
            Some(request)
                if request == "id"
                    || request.starts_with("new ")
                    || request.starts_with("end ") =>
            {
                let control = crate::sessions::control_socket(&server.store.root);
                let request = request.to_owned();
                let answer = tokio::task::spawn_blocking(move || {
                    crate::sessions::request(&control, &request)
                })
                .await
                .unwrap_or_else(|e| Err(e.to_string()));
                let answer = answer.unwrap_or_else(|e| format!("{REFUSED}{e}"));
                say(&mut channel, &answer).await
            }
            _ => Ok(()),
        },
    };
}

async fn say(channel: &mut Channel, line: &str) -> io::Result<()> {
    channel.write_all(format!("{line}\n").as_bytes()).await?;
    channel.shutdown().await
}

/// A stream relayed to the runner's socket at `path`: the runner's peer check sees
/// this account. A runner that does not answer closes the stream unanswered. The two
/// directions end on their own: a runner that refuses early and closes fails the
/// upload's next write, and its answer still goes down.
async fn relay(channel: Channel, path: PathBuf) -> io::Result<()> {
    let socket = UnixStream::connect(path).await?;
    let (mut from_runner, mut to_runner) = socket.into_split();
    let (mut from_laptop, mut to_laptop) = tokio::io::split(channel);
    let up = async {
        let _ = tokio::io::copy(&mut from_laptop, &mut to_runner).await;
        let _ = to_runner.shutdown().await;
    };
    let down = async {
        let _ = tokio::io::copy(&mut from_runner, &mut to_laptop).await;
        let _ = to_laptop.shutdown().await;
    };
    tokio::join!(up, down);
    Ok(())
}

/// `packages`' listener on the server's `127.0.0.1:7652`, for as long as the laptop
/// keeps `channel` open: each connection becomes a stream to the laptop. Its end, the
/// laptop's close or the tunnel's, closes the listener and its connections, then says
/// [`CLOSED`].
async fn listen(mut channel: Channel, server: &Server) -> io::Result<()> {
    let listener = match TcpListener::bind(("127.0.0.1", crate::packages::REMOTE_PORT)).await {
        Ok(listener) => listener,
        Err(e) => return say(&mut channel, &format!("{REFUSED}{e}")).await,
    };
    server.listening.store(true, Ordering::Relaxed);
    channel
        .write_all(format!("{LISTENING}\n").as_bytes())
        .await?;
    let mut connections = tokio::task::JoinSet::new();
    let mut byte = [0u8; 1];
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let Ok((mut client, _)) = accepted else { continue };
                let opener = server.opener.clone();
                connections.spawn(async move {
                    if let Ok(mut stream) = opener.open().await {
                        let _ = tokio::io::copy_bidirectional(&mut stream, &mut client).await;
                    }
                });
            }
            // The laptop's close, or the stream's end: no more connections.
            _ = channel.read(&mut byte) => break,
        }
        while connections.try_join_next().is_some() {}
    }
    drop(listener);
    connections.shutdown().await;
    server.listening.store(false, Ordering::Relaxed);
    say(&mut channel, CLOSED).await
}

/// The laptop's side: one tokio runtime, for as long as the command runs, and the
/// tunnel its listeners relay into while one is up.
pub struct Mux {
    runtime: tokio::runtime::Runtime,
    up: watch::Sender<Option<Opener>>,
}

impl Mux {
    /// # Errors
    /// When the runtime cannot be made.
    pub fn new() -> Result<Mux, String> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| format!("the tunnel's runtime: {e}"))?;
        Ok(Mux {
            runtime,
            up: watch::Sender::new(None),
        })
    }

    pub(crate) fn handle(&self) -> &tokio::runtime::Handle {
        self.runtime.handle()
    }

    /// The tunnel the listeners relay into, as it comes and goes.
    pub(crate) fn link(&self) -> watch::Receiver<Option<Opener>> {
        self.up.subscribe()
    }
}

/// How far the preamble has been read.
enum Opening {
    Reading,
    /// The preamble: the server's protocol and release.
    Answered(u32, String),
    /// [`NOISE_MAX`] bytes and no preamble: their last line.
    Noise(String),
    /// stdout ended first: ssh's exit says why.
    Ended,
}

/// One tunnel to a server, on a [`Mux`]: the ssh session and the yamux connection over
/// it. Dropping it ends both.
pub struct Tunnel {
    server: String,
    login: Login,
    opener: Opener,
    handle: tokio::runtime::Handle,
    /// Why the connection ended while ssh still ran.
    broken: Arc<Mutex<Option<String>>>,
    /// The listeners' link, while this tunnel is theirs ([`Tunnel::relay`]).
    relays: Option<watch::Sender<Option<Opener>>>,
    /// Where a stream from the server goes (`packages`' proxy), while one is open.
    proxy: Arc<Mutex<Option<SocketAddr>>>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Tunnel {
    /// Logs in to `server` and waits for `reg-run tunnel`'s preamble ([`Login::wait`]:
    /// reg-run's timers, `touch` for each signature asked). A preamble of another
    /// protocol, or none within [`NOISE_MAX`] bytes, is refused.
    ///
    /// # Errors
    /// Why the tunnel did not come up; [`Failure::Refused`] when retrying cannot help.
    pub fn open(
        server: &str,
        mux: &Mux,
        touch: &dyn Fn(),
        stopped: &dyn Fn() -> bool,
    ) -> Result<Tunnel, Failure> {
        let (mut login, stdin, stdout) = Login::spawn(server, Remote::Tunnel)?;
        let opening = Arc::new(Mutex::new(Opening::Reading));
        let broken = Arc::new(Mutex::new(None));
        let proxy = Arc::new(Mutex::new(None));
        let (opener, opens) = mpsc::unbounded_channel();
        let opener = Opener(opener);
        let handle = mux.handle().clone();
        handle.spawn(run(
            OwnedFd::from(stdout),
            OwnedFd::from(stdin),
            opening.clone(),
            broken.clone(),
            proxy.clone(),
            opener.clone(),
            opens,
        ));
        login.wait(touch, stopped, &mut |_| match &*lock(&opening) {
            Opening::Reading | Opening::Ended => None,
            Opening::Answered(protocol, _) if *protocol == RUNNER_PROTOCOL => Some(Ok(())),
            Opening::Answered(protocol, version) => Some(Err(Failure::Refused(
                crate::protocol::mismatch(Some(*protocol), Some(version)),
            ))),
            Opening::Noise(last) => Some(Err(Failure::Refused(format!(
                "reg-run tunnel on {server} did not answer: the account's startup files printed more than {} KiB, the last line {last:?}",
                NOISE_MAX >> 10
            )))),
        })?;
        Ok(Tunnel {
            server: server.to_owned(),
            login,
            opener,
            handle,
            broken,
            relays: None,
            proxy,
        })
    }

    /// Whether the tunnel is still up; once it is not, why.
    ///
    /// # Errors
    /// Why it closed.
    pub fn check(&mut self) -> Result<(), Failure> {
        let broken = lock(&self.broken).clone();
        let Some(why) = broken else {
            return self.login.check();
        };
        let until = Instant::now() + SSH_ENDS;
        while Instant::now() < until {
            self.login.check()?;
            std::thread::sleep(Duration::from_millis(50));
        }
        Err(Failure::Other(format!(
            "the tunnel to {} closed: {why}",
            self.server
        )))
    }

    fn request(&self, name: &str, timeout: Duration) -> io::Result<String> {
        self.handle
            .block_on(async { tokio::time::timeout(timeout, self.opener.request(name)).await })
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "no answer"))?
    }

    /// The runner's stable id (`crate::sessions`), read before minting so `packages`
    /// keys its laptop lock on the runner rather than the ssh host name.
    ///
    /// # Errors
    /// When the server gave none: [`Failure::Refused`] when it answered, whole, with
    /// anything but a runner id; an answer cut short is the connection's failure.
    pub fn runner_id(&self, timeout: Duration) -> Result<String, Failure> {
        let server = &self.server;
        let answer = self
            .request("session id", timeout)
            .map_err(|e| Failure::Other(format!("the runner id from {server}: {e}")))?;
        let Some(answer) = answer.strip_suffix('\n') else {
            return Err(Failure::Other(format!(
                "the runner id from {server}: the connection closed before the answer"
            )));
        };
        if let Some(why) = answer.strip_prefix(REFUSED) {
            return Err(Failure::Refused(format!(
                "reg-run tunnel on {server} gave no runner id ({why}): is the runner running there (`reg-run serve`)?"
            )));
        }
        if crate::sessions::is_id(answer) {
            Ok(answer.to_owned())
        } else {
            Err(Failure::Refused(format!(
                "reg-run tunnel on {server} gave a runner id this reg-run cannot read: update reg-run here and there"
            )))
        }
    }

    /// A new session for this laptop (`crate::sessions`), ending its older ones of
    /// `kind`: once per `connect` or `packages` run, never on a reconnect.
    ///
    /// # Errors
    /// When the server gave none: [`Failure::Refused`] when it answered, whole, with
    /// anything but a session; an answer cut short (the stream closed with the
    /// connection, which yamux reads as its end) is the connection's failure. Only a
    /// refusal's own words are shown: any other answer may hold the tokens, so it
    /// gets a fixed error, and the session it names, if its id reads as one, is ended.
    pub fn mint(
        &self,
        laptop: &str,
        kind: crate::sessions::Kind,
        timeout: Duration,
    ) -> Result<crate::sessions::Minted, Failure> {
        let server = &self.server;
        let answer = self
            .request(&format!("session new {laptop} {}", kind.as_str()), timeout)
            .map_err(|e| Failure::Other(format!("a session from {server}: {e}")))?;
        let Some(answer) = answer.strip_suffix('\n') else {
            return Err(Failure::Other(format!(
                "a session from {server}: the connection closed before the answer"
            )));
        };
        if let Some(why) = answer.strip_prefix(REFUSED) {
            return Err(Failure::Refused(format!(
                "reg-run tunnel on {server} gave no session ({why}): is the runner running there (`reg-run serve`)?"
            )));
        }
        if let Ok(minted) = crate::sessions::read_json(answer.as_bytes()) {
            return Ok(minted);
        }
        let saved = serde_json::from_str::<serde_json::Value>(answer)
            .ok()
            .and_then(|v| v["id"].as_str().map(str::to_owned))
            .filter(|id| crate::sessions::is_id(id));
        let ended = match saved {
            Some(id) if self.end(&id, timeout).is_ok() => "; the session it made is ended",
            Some(_) => "; the session it made could not be ended: the next one ends it",
            None => "",
        };
        Err(Failure::Refused(format!(
            "reg-run tunnel on {server} gave a session answer this reg-run cannot read{ended}: update reg-run here and there"
        )))
    }

    /// Ends session `id` on the server, within `timeout`. Ending one already gone is
    /// no error.
    ///
    /// # Errors
    /// When the server did not say it ended.
    pub fn end(&self, id: &str, timeout: Duration) -> Result<(), String> {
        let answer = self
            .request(&format!("session end {id}"), timeout)
            .map_err(|e| e.to_string())?;
        match answer.trim_end() {
            "ended" => Ok(()),
            other => Err(other
                .strip_prefix(REFUSED)
                .unwrap_or("an answer this reg-run cannot read")
                .to_owned()),
        }
    }

    /// Whether the server answers a ping within `timeout`.
    #[must_use]
    pub fn ping(&self, timeout: Duration) -> bool {
        self.request("ping", timeout)
            .is_ok_and(|answer| answer.trim() == "pong")
    }

    /// Makes this the tunnel `mux`'s listeners relay into, until it drops.
    pub fn relay(&mut self, mux: &Mux) {
        mux.up.send_replace(Some(self.opener.clone()));
        self.relays = Some(mux.up.clone());
    }

    /// Opens `packages`' listener on the server, each connection to it relayed to
    /// `proxy` on the laptop, until [`Listening::close`].
    ///
    /// # Errors
    /// When the server did not open it.
    pub fn listen(&self, proxy: SocketAddr) -> Result<Listening<'_>, String> {
        *lock(&self.proxy) = Some(proxy);
        let opened = self.handle.block_on(async {
            let mut channel = self.opener.named("listen").await?;
            let mut answer = String::new();
            let mut byte = [0u8; 1];
            while channel.read(&mut byte).await? == 1 && byte[0] != b'\n' {
                answer.push(char::from(byte[0]));
            }
            Ok::<_, io::Error>((channel, answer))
        });
        match opened {
            Ok((channel, answer)) if answer == LISTENING => Ok(Listening {
                tunnel: self,
                channel: Some(channel),
            }),
            Ok((_, answer)) => Err(format!(
                "the server did not open the package listener: {answer}"
            )),
            Err(e) => Err(format!("the package listener: {e}")),
        }
    }
}

impl Drop for Tunnel {
    fn drop(&mut self) {
        if let Some(relays) = self.relays.take() {
            relays.send_replace(None);
        }
        // `login`'s own drop then kills ssh, which ends the connection.
    }
}

/// `packages`' listener on the server, open until [`Listening::close`] answers.
pub struct Listening<'a> {
    tunnel: &'a Tunnel,
    channel: Option<Channel>,
}

impl Listening<'_> {
    /// Asks the server to close the listener and waits up to `timeout` for its answer.
    ///
    /// # Errors
    /// When no answer came: the listener may still be open, until the tunnel ends.
    pub fn close(mut self, timeout: Duration) -> Result<(), String> {
        let Some(mut channel) = self.channel.take() else {
            return Ok(());
        };
        let closing = async {
            channel.shutdown().await?;
            let mut answer = String::new();
            (&mut channel)
                .take(ANSWER_MAX)
                .read_to_string(&mut answer)
                .await?;
            Ok::<_, io::Error>(answer)
        };
        // The timer is made inside the runtime.
        let answer = self
            .tunnel
            .handle
            .block_on(async { tokio::time::timeout(timeout, closing).await });
        match answer {
            Ok(Ok(answer)) if answer.trim() == CLOSED => {
                *lock(&self.tunnel.proxy) = None;
                Ok(())
            }
            Ok(Ok(answer)) => Err(format!("the server answered {:?}", answer.trim())),
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err(format!("no answer within {} s", timeout.as_secs())),
        }
    }
}

/// The laptop's tunnel task: the preamble read one byte at a time (no byte of the first
/// frame lost to a buffer), then the connection driven until it ends, pinging every
/// [`PING`].
async fn run(
    read: OwnedFd,
    write: OwnedFd,
    opening: Arc<Mutex<Opening>>,
    broken: Arc<Mutex<Option<String>>>,
    proxy: Arc<Mutex<Option<SocketAddr>>>,
    opener: Opener,
    opens: mpsc::UnboundedReceiver<Reply>,
) {
    let mut pipes = match Pipes::new(read, write) {
        Ok(pipes) => pipes,
        Err(e) => {
            *lock(&broken) = Some(format!("the tunnel's pipes: {e}"));
            return;
        }
    };
    let preamble = preamble(&mut pipes.read).await;
    let answered = matches!(preamble, Opening::Answered(p, _) if p == RUNNER_PROTOCOL);
    *lock(&opening) = preamble;
    if !answered {
        return;
    }
    let pinger = opener.clone();
    let pings = tokio::spawn(async move {
        loop {
            tokio::time::sleep(PING).await;
            if let Ok(Err(e)) = tokio::time::timeout(PING, pinger.request("ping")).await
                && e.kind() == io::ErrorKind::NotConnected
            {
                return;
            }
        }
    });
    let connection = yamux::Connection::new(pipes, yamux_config(), yamux::Mode::Client);
    let ended = drive(connection, opens, move |stream| {
        // Only `packages`' proxy takes a stream from the server, while it listens.
        if let Some(to) = *lock(&proxy) {
            tokio::spawn(async move {
                if let Ok(mut proxy) = TcpStream::connect(to).await {
                    let _ = tokio::io::copy_bidirectional(&mut Channel(stream), &mut proxy).await;
                }
            });
        }
    })
    .await;
    pings.abort();
    *lock(&broken) = Some(match ended {
        Ok(()) => "the server ended it".to_owned(),
        Err(e) => e.to_string(),
    });
}

/// Reads up to the preamble line, past the account's startup output.
async fn preamble(read: &mut pipe::Receiver) -> Opening {
    let mut line = Vec::new();
    let mut last = String::new();
    let mut total = 0;
    loop {
        let Ok(byte) = read.read_u8().await else {
            return Opening::Ended;
        };
        total += 1;
        if byte == b'\n' {
            let text = String::from_utf8_lossy(&line).into_owned();
            let words: Vec<&str> = text.split_whitespace().collect();
            if let [PREAMBLE, protocol, version] = words[..] {
                return match protocol.parse() {
                    Ok(protocol) => Opening::Answered(protocol, version.to_owned()),
                    Err(_) => Opening::Answered(0, version.to_owned()),
                };
            }
            if !text.trim().is_empty() {
                last = text;
            }
            line.clear();
        } else {
            line.push(byte);
        }
        if total > NOISE_MAX {
            return Opening::Noise(last);
        }
    }
}
