//! The laptop's own loopback listeners (DESIGN.md, "Commands"): `connect`'s human port
//! and agent address stay open while the tunnel under them closes and opens again,
//! and `packages`' human port for as long as it runs. Each accepted connection is
//! relayed to a stream of the tunnel that is up ([`crate::tunnel`]); while none is,
//! the connection is held for up to [`HOLD`], so the browser, `git push` and the box's
//! `wait` see a slow answer rather than a refused one.

use std::io;
use std::net::{SocketAddr, ToSocketAddrs as _};

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::{Duration, Instant};

use crate::tunnel::{Channel, Mux, Opener, Socket};

/// How long a connection waits for a tunnel.
const HOLD: Duration = Duration::from_mins(1);
/// The most of a held connection's request read into memory while it waits (a
/// `git push` of a large pack is the longest); a longer one is refused.
const HELD_BYTES: usize = 64 << 20;

/// Binds `address`, a loopback address, and relays each connection to `socket`
/// through the tunnel `mux` has up, for as long as the process runs. The address
/// bound: `address` may name port 0.
///
/// # Errors
/// When `address` is not a loopback address (`InvalidInput`: the agent API and git
/// endpoints are never offered to the network), or cannot be bound.
pub fn listen(mux: &Mux, address: &str, socket: Socket) -> io::Result<SocketAddr> {
    let addresses: Vec<SocketAddr> = address.to_socket_addrs()?.collect();
    if addresses.is_empty() || !addresses.iter().all(|a| a.ip().is_loopback()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "not a loopback address (127.0.0.1 or ::1)",
        ));
    }
    let listener = std::net::TcpListener::bind(&addresses[..])?;
    listener.set_nonblocking(true)?;
    let bound = listener.local_addr()?;
    // Registered with the runtime here, so a failure fails `listen`: no address is
    // published for a listener that never accepts.
    let listener = {
        let _runtime = mux.handle().enter();
        tokio::net::TcpListener::from_std(listener)?
    };
    let link = mux.link();
    mux.handle().spawn(async move {
        loop {
            if let Ok((client, _)) = listener.accept().await {
                tokio::spawn(relay(client, link.clone(), socket));
            }
        }
    });
    Ok(bound)
}

/// Reads what `client` has sent into `held`. False once the client has closed (it gave
/// up: a timeout, Ctrl-C, the browser's Stop), so its request must not reach the
/// runner, and false past [`HELD_BYTES`]: a close behind more than that could not be
/// seen, so such a request is refused rather than risked.
fn still_there(read: &io::Result<usize>, buf: &[u8], held: &mut Vec<u8>) -> bool {
    match read {
        Ok(0) | Err(_) => false,
        Ok(n) if held.len() + *n > HELD_BYTES => false,
        Ok(n) => {
            held.extend_from_slice(&buf[..*n]);
            true
        }
    }
}

/// A stream of the tunnel that is up, once one is: `None` after [`HOLD`], or at once
/// when the client closes while it waits. The open itself waits under the same
/// deadline and client reads (yamux leaves an open pending while 256 streams are
/// unacknowledged), and gives way to a new tunnel.
async fn stream(
    client: &mut TcpStream,
    link: &mut watch::Receiver<Option<Opener>>,
    socket: Socket,
    held: &mut Vec<u8>,
) -> Option<Channel> {
    let end = Instant::now() + HOLD;
    let mut buf = vec![0u8; 16 << 10];
    loop {
        let opener = link.borrow_and_update().clone();
        let open = async {
            match opener {
                Some(opener) => opener.named(socket.name()).await.ok(),
                None => None,
            }
        };
        tokio::pin!(open);
        // Until the open answers; a failed one (or no tunnel) waits for the next.
        let mut opening = true;
        loop {
            tokio::select! {
                channel = &mut open, if opening => match channel {
                    Some(channel) => return Some(channel),
                    None => opening = false,
                },
                // A new tunnel, or the one that failed to open a stream gone.
                changed = link.changed() => {
                    changed.ok()?;
                    break;
                }
                read = client.read(&mut buf) => {
                    if !still_there(&read, &buf, held) {
                        return None;
                    }
                }
                () = tokio::time::sleep_until(end) => return None,
            }
        }
    }
}

/// One connection, relayed once a tunnel is up.
async fn relay(mut client: TcpStream, mut link: watch::Receiver<Option<Opener>>, socket: Socket) {
    let mut held = Vec::new();
    let Some(channel) = stream(&mut client, &mut link, socket, &mut held).await else {
        return;
    };
    // A last look, now that the runner answers: a client that left meanwhile is not
    // relayed. A read of the socket itself, not tokio's, which can say "would block"
    // before its reactor has seen a close the kernel already has. It reads what was
    // queued at the handoff, at most the socket's receive buffer: a close is seen
    // only behind that, and more means the client is still sending (a live upload,
    // which then goes up beside the answer, unbounded by the hold's limit).
    let queued = nix::sys::socket::getsockopt(&client, nix::sys::socket::sockopt::RcvBuf)
        .unwrap_or(HELD_BYTES);
    let mut buf = vec![0u8; 16 << 10];
    let mut looked = 0;
    while looked <= queued {
        let read = match nix::unistd::read(&client, &mut buf) {
            Err(nix::errno::Errno::EAGAIN) => break,
            Err(nix::errno::Errno::EINTR) => continue,
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        held.extend_from_slice(&buf[..read]);
        looked += read;
    }
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = tokio::io::split(channel);
    // The held bytes go up beside the answer coming down: a runner that answers early
    // (a refused token, a request too large) is heard while they are still written.
    let up = async {
        if to_server.write_all(&held).await.is_ok() {
            let _ = tokio::io::copy(&mut from_client, &mut to_server).await;
        }
        let _ = to_server.shutdown().await;
    };
    let down = async {
        let _ = tokio::io::copy(&mut from_server, &mut to_client).await;
    };
    tokio::pin!(up, down);
    // The server's side ended (answered, or the tunnel closed): the client's side
    // ends with it, as everything drops here.
    tokio::select! {
        () = &mut down => {}
        () = &mut up => down.await,
    }
}
