//! `reg-run serve` on the human socket: a synthetic project pushed over git, runs
//! submitted, and the statuses the runner records (DESIGN.md, "A run, start to
//! end"). Each test has its own runner and state folder.

use std::fs;
use std::io::{Read as _, Write as _};
use std::net::TcpListener;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crate::support::{Job, gate, git, project, scratch};

struct Server {
    root: PathBuf,
    config: PathBuf,
    child: Option<Child>,
    token: String,
    /// A loopback TCP address forwarded to the human socket, for git.
    git_url: String,
}

impl Server {
    /// A runner with project `p` (the gate's own schema and policy) and project
    /// `q`, whose server schema is not the one the project pins.
    fn start() -> Server {
        let gate = gate();
        let root = scratch();
        let files = root.join("files");
        fs::create_dir_all(&files).unwrap();
        fs::write(files.join("schema.json"), &gate.schema.bytes).unwrap();
        fs::write(files.join("policy.json"), &gate.policy.bytes).unwrap();
        let mut other = gate.schema.bytes.clone();
        other.push(b'\n');
        fs::write(files.join("other-schema.json"), other).unwrap();
        let bin = fs::read(&gate.bin).unwrap();
        let config = root.join("server.toml");
        fs::write(
            &config,
            format!(
                r#"state = "{state}"
path = "{path}"

[budget]
cpus = 4
memory = "8G"

[gate]
binary = "{bin}"
sha256 = "{sha}"
version = "{version}"

[projects.p]
schema = "{files}/schema.json"
policy = "{files}/policy.json"

[projects.q]
schema = "{files}/other-schema.json"
policy = "{files}/policy.json"
"#,
                state = root.join("state").display(),
                path = std::env::var("PATH").unwrap(),
                bin = gate.bin.display(),
                sha = reg_core::sha256_hex(&bin),
                version = gate.version,
                files = files.display(),
            ),
        )
        .unwrap();
        let mut server = Server {
            root,
            config,
            child: None,
            token: String::new(),
            git_url: String::new(),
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
        server
    }

    fn socket(&self) -> PathBuf {
        self.root.join("state/sockets/human.sock")
    }

    /// Starts `reg-run serve` and waits for its socket.
    fn run(&mut self) {
        let _ = fs::remove_file(self.socket());
        let child = Command::new(env!("CARGO_BIN_EXE_reg-run"))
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

    /// Kills the runner (its supervisors live on).
    fn kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// One HTTP/1.1 request on the human socket: the status code and the body.
    fn request(&self, method: &str, path: &str, headers: &[&str], body: &str) -> (u16, String) {
        let mut stream = UnixStream::connect(self.socket()).unwrap();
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

    fn api(&self, method: &str, path: &str, body: &str) -> (u16, serde_json::Value) {
        let auth = format!("Authorization: Bearer {}", self.token);
        let (code, body) = self.request(method, path, &[&auth], body);
        (code, serde_json::from_str(&body).unwrap_or_default())
    }

    fn push(&self, dir: &Path, refspec: &str) {
        let header = format!("http.extraHeader=Authorization: Bearer {}", self.token);
        git(
            dir,
            &[
                "-c",
                &header,
                "push",
                "-q",
                &format!("{}/git/p.git", self.git_url),
                refspec,
            ],
        );
    }

    fn submit(&self, project: &str, branch: &str) -> (u16, serde_json::Value) {
        let body = serde_json::json!({ "project": project, "ref": branch, "job": "main" });
        self.api("POST", "/runs", &body.to_string())
    }

    fn status(&self, id: u64) -> String {
        let (_, body) = self.api("GET", &format!("/runs/{id}"), "");
        body["status"].as_str().unwrap_or_default().to_owned()
    }

    /// Waits until run `id` leaves `queued` and `running`, then gives its recorded
    /// status history.
    fn settle(&self, id: u64) -> Vec<String> {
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

    fn run_dir(&self, id: u64) -> PathBuf {
        self.root.join(format!("state/runs/{id}"))
    }

    fn record(&self, id: u64) -> serde_json::Value {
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

fn pushed(server: &Server, job: &Job<'_>) -> PathBuf {
    let dir = server.root.join("project");
    project(&dir, job);
    server.push(&dir, "main");
    dir
}

/// Fails if sealing keeps other bytes than the gate wrote, or files the receipt
/// does not list, or the status sequence of a passing run changes.
#[test]
fn pass_is_sealed_as_the_gate_wrote_it() {
    let server = Server::start();
    pushed(&server, &Job::default());
    let (code, body) = server.submit("p", "main");
    assert_eq!(code, 200, "{body}");
    let id = body["id"].as_u64().unwrap();
    assert_eq!(server.settle(id), ["queued", "running", "awaiting_review"]);
    // The oracle is the gate's own export and receipt for the run.
    let export = server.run_dir(id).join("gate-1/export");
    let receipt = fs::read(export.join("receipt.json")).unwrap();
    let listed: serde_json::Value = serde_json::from_slice(&receipt).unwrap();
    let mut want: Vec<String> = listed["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["name"].as_str().unwrap().to_owned())
        .collect();
    want.push("receipt.json".into());
    want.sort();
    let sealed = server.run_dir(id).join("sealed");
    let mut got: Vec<String> = fs::read_dir(&sealed)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    got.sort();
    assert_eq!(got, want);
    for name in &want {
        assert_eq!(
            fs::read(sealed.join(name)).unwrap(),
            fs::read(export.join(name)).unwrap()
        );
    }
    assert_eq!(
        server.record(id)["sealed"]["receipt_sha256"],
        reg_core::sha256_hex(&receipt)
    );
}

/// Fails if a restart marks a running run `interrupted` instead of watching its
/// supervisor, which outlives the runner.
#[test]
fn restart_resumes_a_running_job() {
    let mut server = Server::start();
    pushed(
        &server,
        &Job {
            run: r#"sleep 2; cp fixture/*.parquet "$REGMETA_OUTPUT"/"#,
            ..Job::default()
        },
    );
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while server.status(id) != "running" {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
    server.kill();
    server.run();
    assert_eq!(server.settle(id), ["queued", "running", "awaiting_review"]);
}

/// Fails if two real runs of one project overlap (they share the cell-key store):
/// the second job finds the first's marker and exits 7, `code_error`.
#[test]
fn runs_of_one_project_never_overlap() {
    let server = Server::start();
    pushed(
        &server,
        &Job {
            run: r#"busy="$REGMETA_KEYS.busy"; test ! -e "$busy" || exit 7
touch "$busy"; sleep 1; rm "$busy"; cp fixture/*.parquet "$REGMETA_OUTPUT"/"#,
            ..Job::default()
        },
    );
    let first = server.submit("p", "main").1["id"].as_u64().unwrap();
    let second = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(first).last().unwrap(), "awaiting_review");
    assert_eq!(server.settle(second).last().unwrap(), "awaiting_review");
}

/// Fails if cancelling a running run does not stop its job.
#[test]
fn cancel_stops_a_running_job() {
    let server = Server::start();
    pushed(
        &server,
        &Job {
            run: "sleep 60",
            ..Job::default()
        },
    );
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while server.status(id) != "running" || !server.run_dir(id).join("job/job.json").exists() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(server.api("POST", &format!("/runs/{id}/cancel"), "").0, 204);
    assert_eq!(server.settle(id).last().unwrap(), "cancelled");
}

/// Submission's refusals and its statuses before any code runs: an unknown
/// project or a job over the whole budget is an HTTP refusal and no run; an
/// unknown branch is `ref_not_found` with no commit; a server schema that is
/// not the pinned one is `gate_config_mismatch`. Fails if any is recorded
/// differently, or a refused submission leaves a run.
#[test]
fn submission_checks() {
    let server = Server::start();
    let dir = pushed(&server, &Job::default());
    let header = format!("http.extraHeader=Authorization: Bearer {}", server.token);
    git(
        &dir,
        &[
            "-c",
            &header,
            "push",
            "-q",
            &format!("{}/git/q.git", server.git_url),
            "main",
        ],
    );
    let (code, body) = server.submit("nope", "main");
    assert_eq!(
        (code, body["error"].as_str()),
        (404, Some("unknown_project"))
    );
    let (code, body) = server.submit("p", "missing");
    assert_eq!((code, body["commit"].is_null()), (200, true));
    let id = body["id"].as_u64().unwrap();
    assert_eq!(server.settle(id), ["ref_not_found"]);
    let (_, body) = server.submit("q", "main");
    let id = body["id"].as_u64().unwrap();
    assert_eq!(server.settle(id), ["gate_config_mismatch"]);
    // A job over the budget's 4 cpus, on a branch of its own.
    let toml = fs::read_to_string(dir.join("runner.toml")).unwrap();
    fs::write(
        dir.join("runner.toml"),
        toml.replace("cpus = 1", "cpus = 5"),
    )
    .unwrap();
    git(&dir, &["commit", "-q", "-am", "big"]);
    server.push(&dir, "HEAD:refs/heads/big");
    let (code, body) = server.submit("p", "big");
    assert_eq!((code, body["error"].as_str()), (422, Some("over_budget")));
    assert!(
        !server.run_dir(id + 1).exists(),
        "a refused submission left a run"
    );
}

/// The human socket's guard, each refusal beside its allowed twin: no token is
/// 401; the cookie with a foreign Origin is 403, with its own Origin it passes;
/// a cookie write without an Origin is 403. Fails if any guard is dropped.
#[test]
fn human_socket_needs_the_token() {
    let server = Server::start();
    assert_eq!(server.request("GET", "/runs/1", &[], "").0, 401);
    let cookie = format!("Cookie: reg_run_token={}", server.token);
    let foreign = server.request("GET", "/", &[&cookie, "Origin: http://example.org"], "");
    assert_eq!(foreign.0, 403);
    let own = server.request("GET", "/", &[&cookie, "Origin: http://localhost"], "");
    assert_eq!(own.0, 200);
    let write = server.request("POST", "/runs/1/cancel", &[&cookie], "");
    assert_eq!(write.0, 403);
}
