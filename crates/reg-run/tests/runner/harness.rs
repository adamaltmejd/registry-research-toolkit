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

/// Coordinates tests with the host-wide package listener port (7652): normal
/// runners hold a shared read lock so they run in parallel, while a case that
/// actually opens the package listener holds the exclusive write lock so no other
/// runner's `tunnel_open()` probe sees it.
static PACKAGE_PORT: std::sync::RwLock<()> = std::sync::RwLock::new(());

#[allow(dead_code)] // Held for its `Drop` lock release.
enum PortGuard {
    Shared(std::sync::RwLockReadGuard<'static, ()>),
    Exclusive(std::sync::RwLockWriteGuard<'static, ()>),
}

pub struct Server {
    pub root: PathBuf,
    pub config: PathBuf,
    child: Option<Child>,
    /// A laptop session's id, human token (the CLI's bearer) and git token, minted
    /// on the control socket as `reg-run tunnel` asks for one.
    pub session: String,
    pub token: String,
    pub git: String,
    /// A browser session of that laptop session, as `POST /login` set it: the
    /// `Cookie` header line.
    pub cookie: String,
    /// A loopback TCP address forwarded to the human socket, for git.
    pub git_url: String,
    /// The same for the agent socket: the agent route's address.
    pub agent_url: String,
    /// Dropped after `Server::drop` kills and reaps `child`.
    _port: PortGuard,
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
        let port = PortGuard::Shared(
            PACKAGE_PORT
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        Server::start_inner(retention_days, extra, start_approval, port)
    }

    /// [`Server::start_full`], holding the exclusive package-port lock so a case can
    /// open `reg-run packages`' loopback listener (port 7652) without other runners'
    /// `tunnel_open()` probes seeing it.
    pub fn start_exclusive_package_port(
        retention_days: u32,
        extra: &str,
        start_approval: bool,
    ) -> Server {
        let port = PortGuard::Exclusive(
            PACKAGE_PORT
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        Server::start_inner(retention_days, extra, start_approval, port)
    }

    fn start_inner(
        retention_days: u32,
        extra: &str,
        start_approval: bool,
        port: PortGuard,
    ) -> Server {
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
            session: String::new(),
            token: String::new(),
            git: String::new(),
            cookie: String::new(),
            git_url: String::new(),
            agent_url: String::new(),
            _port: port,
        };
        server.run();
        let minted = server.mint(LAPTOP);
        minted["id"]
            .as_str()
            .unwrap()
            .clone_into(&mut server.session);
        minted["human"]
            .as_str()
            .unwrap()
            .clone_into(&mut server.token);
        minted["git"].as_str().unwrap().clone_into(&mut server.git);
        server.cookie = server.log_in(&server.token).expect("a browser session");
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

    /// Dates every run's status changes and every environment two days back, so the
    /// next start's retention (a window of 1 day) finds them past it. Kill the
    /// runner first.
    pub fn age(&self) {
        let back = |at: &mut serde_json::Value| *at = (at.as_u64().unwrap() - 2 * 86_400).into();
        for (folder, file) in [("runs", "run.json"), ("envs", "env.json")] {
            let Ok(entries) = fs::read_dir(self.root.join("state").join(folder)) else {
                continue;
            };
            for entry in entries {
                let path = entry.unwrap().path().join(file);
                let Ok(bytes) = fs::read(&path) else {
                    continue;
                };
                let mut record: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                if folder == "runs" {
                    let history = record["history"].as_array_mut().unwrap();
                    for change in history {
                        back(&mut change["at"]);
                    }
                } else {
                    back(&mut record["at"]);
                }
                fs::write(&path, serde_json::to_vec_pretty(&record).unwrap()).unwrap();
            }
        }
    }

    /// Kills the runner (its supervisors live on) and waits until its state is free.
    pub fn kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
            // A child the runner was starting (`git`) holds a copy of its state lock
            // until it execs, so the next runner could still be refused.
            if let Ok(lock) = fs::File::open(self.root.join("state/lock")) {
                let _ = lock.lock();
            }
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
        let header = self.git_header();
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

/// Writes its marker file on drop so an assertion failure releases a
/// marker-gated stand-in job or sync.
pub struct ReleaseOnDrop(pub PathBuf);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        let _ = fs::write(&self.0, "");
    }
}

/// The laptop id the harness's sessions are minted for.
pub const LAPTOP: &str = "0123456789abcdef0123456789abcdef";

impl Server {
    /// One request on the runner's control socket, as `reg-run tunnel` and `reg-run
    /// session` send it: the answer line.
    pub fn control(&self, line: &str) -> String {
        let mut stream = UnixStream::connect(self.root.join("state/sockets/control.sock")).unwrap();
        stream.write_all(format!("{line}\n").as_bytes()).unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        answer.trim_end().to_owned()
    }

    /// A new `connect` session for `laptop`: its id and two tokens.
    pub fn mint(&self, laptop: &str) -> serde_json::Value {
        serde_json::from_str(&self.control(&format!("new {laptop} connect"))).unwrap()
    }

    /// A browser logged in as `connect`'s login page does it: a code for the human
    /// token `human`, `POST`ed from a `file://` page (Origin `null`). The `Cookie` line
    /// it set, or `None` when refused.
    pub fn log_in(&self, human: &str) -> Option<String> {
        let auth = format!("Authorization: Bearer {human}");
        let (_, code) = self.request("POST", "/login/code", &[&auth], "");
        let code: serde_json::Value = serde_json::from_str(&code).ok()?;
        self.login_with(code["code"].as_str()?).1
    }

    /// `POST /login` with `code` from a `file://` page: its status, and the `Cookie`
    /// line it set.
    pub fn login_with(&self, code: &str) -> (u16, Option<String>) {
        let host = browser_host();
        let (status, head, _) = exchange_full(
            UnixStream::connect(self.socket()).unwrap(),
            "POST",
            "/login",
            &[
                &host,
                "Origin: null",
                "Content-Type: application/x-www-form-urlencoded",
            ],
            &format!("code={code}"),
        );
        let cookie = head
            .lines()
            .find_map(|l| {
                l.strip_prefix("set-cookie: ")
                    .or_else(|| l.strip_prefix("Set-Cookie: "))
            })
            .and_then(|set| Some(format!("Cookie: {}", set.split(';').next()?)));
        (status, cookie)
    }

    /// A browser's decision on the human socket: a form `POST`ed with the browser
    /// session's cookie and its own Origin. A decision done is `303` to the run list.
    pub fn decide(&self, path: &str, form: &str) -> (u16, String) {
        let host = browser_host();
        let origin = format!("Origin: http://{}", reg_run::serve::BROWSER_HOST);
        self.request(
            "POST",
            path,
            &[
                &host,
                &self.cookie,
                &origin,
                "Content-Type: application/x-www-form-urlencoded",
            ],
            form,
        )
    }

    /// git's `-c` setting that sends the git token as `reg-run credential` gives it.
    pub fn git_header(&self) -> String {
        format!("http.extraHeader=Authorization: Basic {}", basic(&self.git))
    }
}

/// `Basic` of `reg-run:<token>`, encoded outside the code under test.
pub fn basic(token: &str) -> String {
    let mut encode = Command::new("base64")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    encode
        .stdin
        .take()
        .unwrap()
        .write_all(format!("reg-run:{token}").as_bytes())
        .unwrap();
    let out = encode.wait_with_output().unwrap();
    assert!(out.status.success());
    String::from_utf8(out.stdout).unwrap().replace('\n', "")
}

/// The `Host` line of a browser on the human port (port 80: no forward).
pub fn browser_host() -> String {
    format!("Host: {}", reg_run::serve::BROWSER_HOST)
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
    stream: impl std::io::Read + std::io::Write,
    method: &str,
    path: &str,
    headers: &[&str],
    body: &str,
) -> (u16, String) {
    let (code, _, body) = exchange_full(stream, method, path, headers, body);
    (code, body)
}

/// [`exchange`], with the answer's header block too. `Host: localhost` unless
/// `headers` name a Host.
fn exchange_full(
    mut stream: impl std::io::Read + std::io::Write,
    method: &str,
    path: &str,
    headers: &[&str],
    body: &str,
) -> (u16, String, String) {
    let host = if headers.iter().any(|h| h.starts_with("Host:")) {
        ""
    } else {
        "Host: localhost\r\n"
    };
    let mut head = format!(
        "{method} {path} HTTP/1.1\r\n{host}Connection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for h in headers {
        head.push_str(h);
        head.push_str("\r\n");
    }
    // One write: a server that refuses a request unread closes before a later one.
    head.push_str("\r\n");
    head.push_str(body);
    stream.write_all(head.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let code = response[9..12].parse().unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap_or((&response, ""));
    (code, head.to_owned(), body.to_owned())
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
