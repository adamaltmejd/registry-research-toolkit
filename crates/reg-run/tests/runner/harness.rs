//! A runner of its own for a test: `reg-run serve` on a fresh state folder, its
//! sockets, and git over loopback TCP forwards as `reg-run connect` and the agent
//! route give them.

use std::fs;
use std::io::{Read as _, Write as _};
use std::net::TcpListener;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crate::support::{Job, gate, git, project, scratch};

pub struct Server {
    pub root: PathBuf,
    pub config: PathBuf,
    child: Option<Child>,
    pub token: String,
    /// A loopback TCP address forwarded to the human socket, for git.
    pub git_url: String,
    /// The same for the agent socket: the agent route's address.
    pub agent_url: String,
}

impl Server {
    /// A runner with project `p` (the stock schema and policy its pinned gate ships,
    /// by name), project `q`, whose server schema is not the one the project pins,
    /// and project `r`, whose server policy the gate refuses ([`refused_policy`]). The test's
    /// account reviews each; files are kept 30 days.
    pub fn start() -> Server {
        Server::start_with(30)
    }

    /// [`Server::start`], keeping files `retention_days`.
    pub fn start_with(retention_days: u32) -> Server {
        Server::start_full(retention_days, "", false)
    }

    /// [`Server::start_with`], with `extra` TOML at the end of the config and start
    /// approval `start_approval`: off in the other starts, so a run starts at once.
    pub fn start_full(retention_days: u32, extra: &str, start_approval: bool) -> Server {
        let gate = gate();
        let root = scratch();
        let files = root.join("files");
        fs::create_dir_all(&files).unwrap();
        // The projects' one data folder.
        fs::create_dir_all(files.join("data")).unwrap();
        fs::write(files.join("data/persons.csv"), "id\n1\n").unwrap();
        fs::write(files.join("schema.json"), &gate.schema.bytes).unwrap();
        fs::write(files.join("policy.json"), &gate.policy.bytes).unwrap();
        let mut other = gate.schema.bytes.clone();
        other.push(b'\n');
        fs::write(files.join("other-schema.json"), other).unwrap();
        fs::write(files.join("refused-policy.json"), refused_policy()).unwrap();
        let config = root.join("server.toml");
        fs::write(
            &config,
            format!(
                r#"state = "{state}"
path = "{path}"
retention_days = {retention_days}

[budget]
cpus = 4
memory = "8G"

[projects.p]
schema = "{schema}"
policy = "{policy}"
data = "{files}/data"
reviewers = ["{user}"]
start_approval = {start_approval}

[projects.q]
schema = "{files}/other-schema.json"
policy = "{files}/policy.json"
data = "{files}/data"
reviewers = ["{user}"]
start_approval = {start_approval}

[projects.r]
schema = "{files}/schema.json"
policy = "{files}/refused-policy.json"
data = "{files}/data"
reviewers = ["{user}"]
start_approval = {start_approval}
{extra}"#,
                state = root.join("state").display(),
                path = std::env::var("PATH").unwrap(),
                files = files.display(),
                schema = gate.schema.name,
                policy = gate.policy.name,
                user = whoami(),
            ),
        )
        .unwrap();
        // The gate is pinned as on a server: `reg-run gate pin`, which reads the
        // version the binary prints.
        let out = Command::new(env!("CARGO_BIN_EXE_reg-run"))
            .args(["gate", "--config"])
            .arg(&config)
            .arg("pin")
            .arg(&gate.bin)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && stdout.contains(&format!("version: {}\n", gate.version)),
            "{stdout}{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let mut server = Server {
            root,
            config,
            child: None,
            token: String::new(),
            git_url: String::new(),
            agent_url: String::new(),
        };
        server.run();
        let out = Command::new(env!("CARGO_BIN_EXE_reg-run"))
            .args(["token", "--config"])
            .arg(&server.config)
            .output()
            .unwrap();
        let stdout = String::from_utf8(out.stdout).unwrap();
        let token = stdout.lines().next().unwrap().to_owned();
        server.token = token;
        server.git_url = forward(server.socket());
        server.agent_url = forward(server.root.join("state/sockets/agent.sock"));
        server
    }

    pub fn socket(&self) -> PathBuf {
        self.root.join("state/sockets/human.sock")
    }

    /// Starts `reg-run serve` and waits for its socket.
    pub fn run(&mut self) {
        self.run_with(serve_command());
    }

    /// [`Server::run`] under the name `reg-run`, so other commands see a runner (hold
    /// [`seen_runner`] meanwhile).
    pub fn run_seen(&mut self) {
        self.run_with(Command::new(env!("CARGO_BIN_EXE_reg-run")));
    }

    fn run_with(&mut self, mut serve: Command) {
        let _ = fs::remove_file(self.socket());
        let child = serve
            .args(["serve", "--config"])
            .arg(&self.config)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        self.child = Some(child);
        let deadline = Instant::now() + Duration::from_secs(10);
        while UnixStream::connect(self.socket()).is_err() {
            assert!(Instant::now() < deadline, "the runner did not start");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Asks the runner to reload its config (`SIGHUP`); it is applied shortly after.
    pub fn reload(&self) {
        let pid = self.child.as_ref().unwrap().id().to_string();
        assert!(
            Command::new("kill")
                .args(["-HUP", &pid])
                .status()
                .unwrap()
                .success()
        );
    }

    /// Kills the runner (its supervisors live on).
    pub fn kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// One HTTP/1.1 request on the human socket: the status code and the body.
    pub fn request(&self, method: &str, path: &str, headers: &[&str], body: &str) -> (u16, String) {
        request(&self.socket(), method, path, headers, body)
    }

    /// Run `id`'s review page as a reviewer reads it: the page with every table
    /// collapsed, then each table opened from its link in the list, one after another.
    pub fn review_opened(&self, id: u64) -> String {
        let auth = format!("Authorization: Bearer {}", self.token);
        let get = |query: &str| {
            self.request("GET", &format!("/runs/{id}/review{query}"), &[&auth], "")
                .1
        };
        let page = get("");
        let mut all = page.clone();
        for link in page.split("<li id=\"").skip(1) {
            let href = link
                .split("<a href=\"")
                .nth(1)
                .and_then(|l| l.split(['"', '#']).next())
                .unwrap();
            all.push_str(&get(&href.replace("&amp;", "&")));
        }
        all
    }

    /// The same on the agent socket, which takes no token, as `reg-run` sends it:
    /// with this runner's protocol.
    pub fn agent_request(
        &self,
        method: &str,
        path: &str,
        headers: &[&str],
        body: &str,
    ) -> (u16, String) {
        let protocol = protocol_header();
        let headers: Vec<&str> = headers.iter().copied().chain([protocol.as_str()]).collect();
        self.agent_raw(method, path, &headers, body)
    }

    /// [`Server::agent_request`] with exactly `headers`.
    pub fn agent_raw(
        &self,
        method: &str,
        path: &str,
        headers: &[&str],
        body: &str,
    ) -> (u16, String) {
        request(
            &self.root.join("state/sockets/agent.sock"),
            method,
            path,
            headers,
            body,
        )
    }

    pub fn api(&self, method: &str, path: &str, body: &str) -> (u16, serde_json::Value) {
        let auth = format!("Authorization: Bearer {}", self.token);
        let (code, body) = self.request(method, path, &[&auth], body);
        (code, serde_json::from_str(&body).unwrap_or_default())
    }

    pub fn push(&self, dir: &Path, refspec: &str) {
        self.push_to(dir, "p", refspec);
    }

    /// [`Server::push`] to project `project`'s repository.
    pub fn push_to(&self, dir: &Path, project: &str, refspec: &str) {
        let header = format!("http.extraHeader=Authorization: Bearer {}", self.token);
        git(
            dir,
            &[
                "-c",
                &header,
                "push",
                "-q",
                &format!("{}/git/{project}.git", self.git_url),
                refspec,
            ],
        );
    }

    pub fn submit(&self, project: &str, branch: &str) -> (u16, serde_json::Value) {
        let body = serde_json::json!({ "project": project, "ref": branch, "job": "main" });
        self.api("POST", "/runs", &body.to_string())
    }

    pub fn status(&self, id: u64) -> String {
        let (_, body) = self.api("GET", &format!("/runs/{id}"), "");
        body["status"].as_str().unwrap_or_default().to_owned()
    }

    /// Waits until run `id` leaves `queued` and `running`, then gives its recorded
    /// status history.
    pub fn settle(&self, id: u64) -> Vec<String> {
        let deadline = Instant::now() + Duration::from_secs(30);
        while matches!(self.status(id).as_str(), "queued" | "running") {
            assert!(Instant::now() < deadline, "run {id} did not settle");
            std::thread::sleep(Duration::from_millis(50));
        }
        self.record(id)["history"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["status"].as_str().unwrap().to_owned())
            .collect()
    }

    pub fn run_dir(&self, id: u64) -> PathBuf {
        self.root.join(format!("state/runs/{id}"))
    }

    pub fn record(&self, id: u64) -> serde_json::Value {
        serde_json::from_slice(&fs::read(self.run_dir(id).join("run.json")).unwrap()).unwrap()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.kill();
        // Read-only snapshots and sealed folders need their write bits back.
        let _ = Command::new("chmod")
            .args(["-R", "u+w"])
            .arg(&self.root)
            .status();
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// A loopback TCP port forwarded to `socket`, as `reg-run connect` gives git.
fn forward(socket: PathBuf) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for tcp in listener.incoming().flatten() {
            let Ok(unix) = UnixStream::connect(&socket) else {
                continue;
            };
            let (mut tcp_in, mut unix_out) = (tcp.try_clone().unwrap(), unix.try_clone().unwrap());
            std::thread::spawn(move || {
                let _ = std::io::copy(&mut tcp_in, &mut unix_out);
                let _ = unix_out.shutdown(std::net::Shutdown::Write);
            });
            let (mut unix_in, mut tcp_out) = (unix, tcp);
            std::thread::spawn(move || {
                let _ = std::io::copy(&mut unix_in, &mut tcp_out);
                let _ = tcp_out.shutdown(std::net::Shutdown::Write);
            });
        }
    });
    url
}

pub fn pushed(server: &Server, job: &Job<'_>) -> PathBuf {
    let dir = server.root.join("project");
    project(&dir, job);
    server.push(&dir, "main");
    dir
}

/// The gate's policy with `max_rows` one over the gate's ceiling of 1,000,000: its
/// own name and version, so a project can pin it, but the gate refuses it
/// (`policy_invalid`).
pub fn refused_policy() -> Vec<u8> {
    let mut policy: serde_json::Value = serde_json::from_slice(&gate().policy.bytes).unwrap();
    policy["max_rows"] = 1_000_001.into();
    serde_json::to_vec_pretty(&policy).unwrap()
}

/// `reg-run` for `serve`, through a link of another name: `reg-run connect` refuses
/// where a `reg-run serve` of the account runs (it reads program names from `/proc`),
/// and the tunnel case runs `connect` beside the suite's runners.
pub fn serve_command() -> Command {
    static LINK: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    let link = LINK.get_or_init(|| {
        let link = crate::support::scratch().join("rr-serve");
        std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_reg-run"), &link).unwrap();
        link
    });
    Command::new(link)
}

/// Held by a case that runs a runner other commands see ([`Server::run_seen`]) and by
/// one that runs `connect`, which refuses beside it.
pub fn seen_runner() -> std::sync::MutexGuard<'static, ()> {
    static SEEN: std::sync::Mutex<()> = std::sync::Mutex::new(());
    SEEN.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// One HTTP/1.1 request on `socket`: the status code and the body.
fn request(socket: &Path, method: &str, path: &str, headers: &[&str], body: &str) -> (u16, String) {
    exchange(
        UnixStream::connect(socket).unwrap(),
        method,
        path,
        headers,
        body,
    )
}

/// The same on a loopback TCP address.
pub fn tcp_request(
    address: &str,
    method: &str,
    path: &str,
    headers: &[&str],
    body: &str,
) -> (u16, String) {
    exchange(
        std::net::TcpStream::connect(address).unwrap(),
        method,
        path,
        headers,
        body,
    )
}

fn exchange(
    mut stream: impl std::io::Read + std::io::Write,
    method: &str,
    path: &str,
    headers: &[&str],
    body: &str,
) -> (u16, String) {
    let mut head = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for h in headers {
        head.push_str(h);
        head.push_str("\r\n");
    }
    stream.write_all(head.as_bytes()).unwrap();
    stream.write_all(b"\r\n").unwrap();
    stream.write_all(body.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let code = response[9..12].parse().unwrap();
    let body = response.split_once("\r\n\r\n").map_or("", |(_, b)| b);
    (code, body.to_owned())
}

/// The protocol header every `reg-run` request carries.
pub fn protocol_header() -> String {
    format!("Reg-Run-Protocol: {}", reg_run::protocol::RUNNER_PROTOCOL)
}

/// The test's account, as the runner names a socket's peer.
pub fn whoami() -> String {
    let out = Command::new("id").arg("-un").output().unwrap();
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

impl Server {
    /// A GET on the agent socket, as bytes: the status code, the header block and
    /// the body.
    pub fn agent_get(&self, path: &str) -> (u16, String, Vec<u8>) {
        let mut stream = UnixStream::connect(self.root.join("state/sockets/agent.sock")).unwrap();
        let head = format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{}\r\n\r\n",
            protocol_header()
        );
        stream.write_all(head.as_bytes()).unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).unwrap();
        let split = response.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let headers = String::from_utf8_lossy(&response[..split]).into_owned();
        let code = headers[9..12].parse().unwrap();
        (code, headers, response[split + 4..].to_vec())
    }
}
