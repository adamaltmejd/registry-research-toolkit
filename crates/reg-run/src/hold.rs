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
/// What a held connection's request is read into while it waits; the rest stays in
/// the kernel's buffer.
const HELD_BYTES: usize = 1 << 20;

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

/// Reads what `client` has sent so far into `held`, up to [`HELD_BYTES`], waiting at
/// most [`RETRY`]. False once the client has closed: it gave up (a timeout, Ctrl-C,
/// the browser's Stop), so its request must not reach the runner.
fn still_there(client: &mut TcpStream, held: &mut Vec<u8>) -> bool {
    if held.len() >= HELD_BYTES {
        std::thread::sleep(RETRY);
        return true;
    }
    let mut buf = [0u8; 16 * 1024];
    match client.read(&mut buf) {
        Ok(0) => false,
        Ok(n) => {
            held.extend_from_slice(&buf[..n]);
            true
        }
        Err(e) => matches!(
            e.kind(),
            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut | io::ErrorKind::Interrupted
        ),
    }
}

/// One connection, to `upstream` once it answers, closed unanswered after [`HOLD`],
/// or at once when the client closes while it waits.
fn relay(mut client: TcpStream, upstream: &Path) {
    let end = Instant::now() + HOLD;
    let mut held = Vec::new();
    if client.set_read_timeout(Some(RETRY)).is_err() {
        return;
    }
    let mut server = loop {
        match UnixStream::connect(upstream) {
            Ok(server) => break server,
            Err(_) if Instant::now() < end => {
                if !still_there(&mut client, &mut held) {
                    return;
                }
            }
            Err(_) => return,
        }
    };
    // A last look, without waiting: a client that left since is not relayed.
    if client.set_nonblocking(true).is_err()
        || !still_there(&mut client, &mut held)
        || client.set_nonblocking(false).is_err()
        || client.set_read_timeout(None).is_err()
        || server.write_all(&held).is_err()
    {
        return;
    }
    let (Ok(mut from_client), Ok(mut to_server)) = (client.try_clone(), server.try_clone()) else {
        return;
    };
    let up = std::thread::spawn(move || {
        let _ = io::copy(&mut from_client, &mut to_server);
        let _ = to_server.shutdown(Shutdown::Write);
    });
    let (mut from_server, mut to_client) = (server, client);
    let _ = io::copy(&mut from_server, &mut to_client);
    // The server's side ended (answered, or the connection closed): the client's
    // side ends with it, which also ends the copy up.
    let _ = to_client.shutdown(Shutdown::Both);
    let _ = up.join();
}
