//! `connect`'s own loopback listeners (DESIGN.md, "Commands"): the human port and the
//! agent address stay open while the ssh connection under them closes and opens
//! again. Each accepted connection is relayed to the connection's forward, a Unix
//! socket in the laptop folder; while that does not answer, the connection is held
//! for up to [`HOLD`], so the browser, `git push` and the box's `wait` see a slow
//! answer rather than a refused one. What the relay connects into is the transport's
//! one seam: another transport changes only the socket behind it.

use std::io;
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// How long a connection waits for the forward behind it.
const HOLD: Duration = Duration::from_mins(1);
/// How often a held connection tries the forward again.
const RETRY: Duration = Duration::from_millis(200);

/// Binds `address` and relays each connection to `upstream`, each on threads of its
/// own, for as long as the process runs.
///
/// # Errors
/// When `address` cannot be bound: taken, or not this laptop's.
pub fn listen(address: &str, upstream: PathBuf) -> io::Result<()> {
    let listener = TcpListener::bind(address)?;
    std::thread::spawn(move || {
        for client in listener.incoming().flatten() {
            let upstream = upstream.clone();
            std::thread::spawn(move || relay(client, &upstream));
        }
    });
    Ok(())
}

/// One connection, to `upstream` once it answers, closed unanswered after [`HOLD`].
fn relay(client: TcpStream, upstream: &Path) {
    let end = Instant::now() + HOLD;
    let server = loop {
        match UnixStream::connect(upstream) {
            Ok(server) => break server,
            Err(_) if Instant::now() < end => std::thread::sleep(RETRY),
            Err(_) => return,
        }
    };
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
