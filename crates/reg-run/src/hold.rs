//! `connect`'s own loopback listeners (DESIGN.md, "Commands"): the human port and the
//! agent address stay open while the ssh connection under them closes and opens
//! again. Each accepted connection is relayed to the connection's forward, a Unix
//! socket in the laptop folder; while that does not answer, the connection is held
//! for up to [`HOLD`], so the browser, `git push` and the box's `wait` see a slow
//! answer rather than a refused one. What the relay connects into is the transport's
//! one seam: another transport changes only the socket behind it.

use std::io::{self, Read as _, Write as _};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs as _};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// How long a connection waits for the forward behind it.
const HOLD: Duration = Duration::from_mins(1);
/// How often a held connection tries the forward again.
const RETRY: Duration = Duration::from_millis(200);
/// The most of a held connection's request read into memory while it waits (a
/// `git push` of a large pack is the longest); a longer one is refused.
const HELD_BYTES: usize = 64 << 20;

/// Binds `address`, a loopback address, and relays each connection to `upstream`,
/// each on threads of its own, for as long as the process runs.
///
/// # Errors
/// When `address` is not a loopback address (`InvalidInput`: the agent API and git
/// endpoints are never offered to the network), or cannot be bound.
pub fn listen(address: &str, upstream: PathBuf) -> io::Result<()> {
    let addresses: Vec<SocketAddr> = address.to_socket_addrs()?.collect();
    if addresses.is_empty() || !addresses.iter().all(|a| a.ip().is_loopback()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "not a loopback address (127.0.0.1 or ::1)",
        ));
    }
    let listener = TcpListener::bind(&addresses[..])?;
    std::thread::spawn(move || {
        for client in listener.incoming().flatten() {
            let upstream = upstream.clone();
            std::thread::spawn(move || relay(client, &upstream));
        }
    });
    Ok(())
}

/// Reads everything `client` has sent so far into `held`, without waiting (the
/// socket is non-blocking): until it would block, or until EOF, which comes only
/// after every byte before it. False once the client has closed (it gave up: a
/// timeout, Ctrl-C, the browser's Stop), so its request must not reach the runner,
/// and false past [`HELD_BYTES`]: a close behind more than that could not be seen,
/// so such a request is refused rather than risked.
fn still_there(client: &mut TcpStream, held: &mut Vec<u8>) -> bool {
    let mut buf = [0u8; 16 * 1024];
    loop {
        match client.read(&mut buf) {
            Ok(0) => return false,
            Ok(n) if held.len() + n > HELD_BYTES => return false,
            Ok(n) => held.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return true,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => return false,
        }
    }
}

/// One connection, to `upstream` once it answers, closed unanswered after [`HOLD`],
/// or at once when the client closes while it waits.
fn relay(mut client: TcpStream, upstream: &Path) {
    let end = Instant::now() + HOLD;
    let mut held = Vec::new();
    let mut waited = false;
    if client.set_nonblocking(true).is_err() {
        return;
    }
    let server = loop {
        match UnixStream::connect(upstream) {
            Ok(server) => break server,
            Err(_) if Instant::now() < end && still_there(&mut client, &mut held) => {
                waited = true;
                std::thread::sleep(RETRY);
            }
            Err(_) => return,
        }
    };
    // A last look, now that the runner answers: a held client that left meanwhile is
    // not relayed.
    if (waited && !still_there(&mut client, &mut held)) || client.set_nonblocking(false).is_err() {
        return;
    }
    let (Ok(mut from_client), Ok(mut to_server)) = (client.try_clone(), server.try_clone()) else {
        return;
    };
    // The held bytes go up on the up thread: a runner that answers early (a refused
    // token, a request too large) is heard while they are still being written.
    let up = std::thread::spawn(move || {
        if to_server.write_all(&held).is_ok() {
            let _ = io::copy(&mut from_client, &mut to_server);
        }
        let _ = to_server.shutdown(Shutdown::Write);
    });
    let (mut from_server, mut to_client) = (server, client);
    let _ = io::copy(&mut from_server, &mut to_client);
    // The server's side ended (answered, or the connection closed): the client's
    // side ends with it, which also ends the copy up.
    let _ = to_client.shutdown(Shutdown::Both);
    let _ = up.join();
}
