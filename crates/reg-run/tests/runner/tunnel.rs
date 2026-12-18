//! `reg-run connect` through `reg-run tunnel` (DESIGN.md, "The tunnel"): its two
//! loopback ports, each relayed to its own runner socket.

use std::fs;
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt as _;
use std::process::{Child, Command, Stdio};

use crate::harness::{Server, protocol_header, tcp_request};
use crate::support::scratch;

/// A loopback listener on a free port: kept bound until every port is chosen, so
/// two calls cannot get the same one.
fn free_port() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    (listener, port)
}

/// `connect`, stopped when the case ends.
struct Connect(Child);

impl Drop for Connect {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The human port asks for the token and the agent port takes the agent API's
/// protocol header, through one tunnel whose account prints startup text with no
/// line end before `reg-run tunnel` starts. Fails if the two ports' streams reach
/// the wrong socket (the human request without a token would be answered
/// `version_mismatch`, the agent request refused 401), or if the first frame after
/// the startup text is lost (no answer: the hold ends).
#[test]
fn connect_relays_each_port_to_its_socket_past_startup_text() {
    let _seen = crate::harness::seen_runner();
    let server = Server::start();
    let home = scratch();
    let bin = home.join("bin");
    fs::create_dir_all(&bin).unwrap();
    std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_reg-run"), bin.join("reg-run")).unwrap();
    // ssh's stand-in: its options and the host dropped, the remote command run with
    // the runner's config, after what an account's rc file might print.
    let ssh = bin.join("ssh");
    fs::write(
        &ssh,
        format!(
            "#!/bin/sh\nwhile [ \"$1\" != -- ]; do shift; done\nshift 2\nprintf 'Welcome to the server'\nREG_RUN_CONFIG='{}' exec \"$@\"\n",
            server.config.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&ssh, fs::Permissions::from_mode(0o755)).unwrap();
    let ((human_held, human), (agent_held, agent)) = (free_port(), free_port());
    drop((human_held, agent_held));
    let _connect = Connect(
        Command::new(env!("CARGO_BIN_EXE_reg-run"))
            .args(["connect", "srv", "--port", &human.to_string(), "--agent"])
            .arg(format!("127.0.0.1:{agent}"))
            .arg("--no-open")
            .env("HOME", &home)
            .env_remove("REG_RUN_CONFIG")
            .env_remove("XDG_CONFIG_HOME")
            .env(
                "PATH",
                format!("{}:{}", bin.display(), std::env::var("PATH").unwrap()),
            )
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    // The listeners hold a request until the tunnel is up.
    let human = format!("127.0.0.1:{human}");
    let agent = format!("127.0.0.1:{agent}");
    let ready = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while std::net::TcpStream::connect(&agent).is_err() {
        assert!(std::time::Instant::now() < ready, "connect did not listen");
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let releases = "GET /projects/p/releases";
    let (method, path) = releases.split_once(' ').unwrap();
    let protocol = protocol_header();
    let (code, answer) = tcp_request(&agent, method, path, &[&protocol], "");
    assert_eq!(
        (code, answer.as_str()),
        (200, r#"{"releases":[]}"#),
        "agent"
    );
    let (code, _) = tcp_request(&human, method, path, &[], "");
    assert_eq!(code, 401, "human");
}
