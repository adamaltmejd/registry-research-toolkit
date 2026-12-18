//! `reg-run serve` on the human socket: a synthetic project pushed over git, runs
//! submitted, and the statuses the runner records (DESIGN.md, "A run, start to
//! end"). Each test has its own runner and state folder.

use std::fs;
use std::time::{Duration, Instant};

use crate::harness::{Server, pushed, refused_policy};
use crate::support::{Job, gate, git, project, scratch};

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
            run: r#"sleep 2; cp fixture/*.parquet "$REG_OUTPUT"/"#,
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
            run: r#"busy="$REG_KEYS.busy"; test ! -e "$busy" || exit 7
touch "$busy"; sleep 1; rm "$busy"; cp fixture/*.parquet "$REG_OUTPUT"/"#,
            ..Job::default()
        },
    );
    let first = server.submit("p", "main").1["id"].as_u64().unwrap();
    let second = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(first).last().unwrap(), "awaiting_review");
    assert_eq!(server.settle(second).last().unwrap(), "awaiting_review");
}

/// A check job naming the pipeline's cache and declaring no `validate`: it finds
/// the file the pipeline left in the cache and goes straight to its job. Fails if
/// the cache is keyed by job rather than cache name (the check exits 7,
/// `code_error`), or if `validate` is required again (`job_not_found`).
#[test]
fn a_check_job_shares_the_pipelines_cache_without_validate() {
    let server = Server::start();
    let dir = server.root.join("project");
    crate::support::project(
        &dir,
        &Job {
            run: r#"touch "$REG_CACHE/built"; cp fixture/*.parquet "$REG_OUTPUT"/"#,
            ..Job::default()
        },
    );
    let mut toml = fs::read_to_string(dir.join("runner.toml")).unwrap();
    toml.push_str(
        r#"
[jobs.check]
run = 'test -e "$REG_CACHE/built" || exit 7; cp fixture/*.parquet "$REG_OUTPUT"/'
cache = "main"
cpus = 1
memory = "1G"
timeout = "1m"
"#,
    );
    fs::write(dir.join("runner.toml"), toml).unwrap();
    git(&dir, &["commit", "-q", "-am", "check job"]);
    server.push(&dir, "main");
    let main = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(main).last().unwrap(), "awaiting_review");
    let body = serde_json::json!({ "project": "p", "ref": "main", "job": "check" });
    let check = server.api("POST", "/runs", &body.to_string()).1["id"]
        .as_u64()
        .unwrap();
    assert_eq!(
        server.settle(check),
        ["queued", "running", "awaiting_review"]
    );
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
/// not the pinned one is `gate_config_mismatch`, and so is a pinned policy the
/// gate refuses, at submission, never queued. The agent's status names the
/// mismatched file and both SHA-256s, and the gate's refusal, whose pins match,
/// names none. Fails if any is recorded differently (the gate's config check
/// skipped at submission, say), if the mismatch stops reaching the agent or is
/// given beside matching pins, or if a refused submission leaves a run.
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
    // Project q's server schema is the pinned one plus a newline (the harness).
    let mut other = gate().schema.bytes.clone();
    other.push(b'\n');
    assert_eq!(
        agent_status(&server, id),
        serde_json::json!({
            "status_version": 3,
            "status": "gate_config_mismatch",
            "mismatch": {
                "file": "schema",
                "source": "path",
                "reason": "sha256",
                "sha256": reg_core::sha256_hex(&other),
                "pinned_sha256": reg_core::sha256_hex(&gate().schema.bytes),
            },
        })
    );
    // Pins that match the server's files, which the gate refuses: never queued.
    let toml = fs::read_to_string(dir.join("runner.toml")).unwrap();
    let pinned = reg_core::sha256_hex(&gate().policy.bytes);
    let refused = reg_core::sha256_hex(refused_policy());
    fs::write(dir.join("runner.toml"), toml.replace(&pinned, &refused)).unwrap();
    git(&dir, &["commit", "-q", "-am", "refused policy"]);
    git(
        &dir,
        &[
            "-c",
            &header,
            "push",
            "-q",
            &format!("{}/git/r.git", server.git_url),
            "HEAD:refs/heads/main",
        ],
    );
    let (_, body) = server.submit("r", "main");
    let id = body["id"].as_u64().unwrap();
    assert_eq!(server.settle(id), ["gate_config_mismatch"]);
    assert_eq!(
        agent_status(&server, id),
        serde_json::json!({ "status_version": 3, "status": "gate_config_mismatch" })
    );
    git(&dir, &["reset", "-q", "--hard", "HEAD~1"]);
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
/// a cookie write without an Origin is 403. The token as a `Basic` password
/// passes on git alone: real git pushes to the remote `reg-run remote` sets up,
/// and the same credential on a human action is 401. Fails if any guard is
/// dropped, if git is not told to ask for a credential, if the remote does not get
/// the token from `reg-run credential`, or if `Basic` reaches past `/git/` (a
/// browser caches it).
#[test]
fn human_socket_needs_the_token() {
    use std::io::Write as _;
    use std::os::unix::fs::PermissionsExt as _;
    use std::process::{Command, Stdio};
    let server = Server::start();
    assert_eq!(server.request("GET", "/runs/1", &[], "").0, 401);
    let cookie = format!("Cookie: reg_run_token_80={}", server.token);
    let foreign = server.request("GET", "/", &[&cookie, "Origin: http://example.org"], "");
    assert_eq!(foreign.0, 403);
    let own = server.request("GET", "/", &[&cookie, "Origin: http://localhost"], "");
    assert_eq!(own.0, 200);
    let write = server.request("POST", "/runs/1/cancel", &[&cookie], "");
    assert_eq!(write.0, 403);
    // The laptop's files, as `connect` keeps them, in a HOME of the test's own.
    let home = scratch();
    let laptop = home.join(".config/reg-run");
    fs::create_dir_all(&laptop).unwrap();
    fs::set_permissions(&laptop, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(laptop.join("srv.token"), &server.token).unwrap();
    fs::write(laptop.join("srv.url"), &server.git_url).unwrap();
    let dir = server.root.join("project");
    project(&dir, &Job::default());
    let in_project = |program: &str| {
        let mut cmd = Command::new(program);
        cmd.current_dir(&dir)
            .env("HOME", &home)
            // The fixture is the folder under HOME: git's helper inherits this too.
            .env_remove("XDG_CONFIG_HOME")
            .env("GIT_TERMINAL_PROMPT", "0");
        cmd
    };
    let remote = in_project(env!("CARGO_BIN_EXE_reg-run"))
        .args(["remote", "srv", "p"])
        .output()
        .unwrap();
    assert!(remote.status.success(), "{remote:?}");
    let push = in_project("git")
        .args(["push", "-q", "srv", "main"])
        .output()
        .unwrap();
    assert!(push.status.success(), "{push:?}");
    // The same credential, encoded outside the code under test.
    let mut encode = Command::new("base64")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = encode.stdin.take().unwrap();
    stdin
        .write_all(format!("reg-run:{}", server.token).as_bytes())
        .unwrap();
    drop(stdin);
    let encoded = encode.wait_with_output().unwrap();
    assert!(encoded.status.success());
    let basic = String::from_utf8(encoded.stdout).unwrap().replace('\n', "");
    let action = server.request(
        "POST",
        "/runs/1/cancel",
        &[&format!("Authorization: Basic {basic}")],
        "",
    );
    assert_eq!(action.0, 401);
}

/// A damaged token (empty after a power loss) stops the runner before it serves:
/// exit 1, the file named, no socket. Fails if the token is read without its check,
/// where the empty token would let `reg_run_token=` through.
#[test]
fn a_damaged_token_stops_the_runner() {
    let mut server = Server::start();
    server.kill();
    fs::write(server.root.join("state/token"), "").unwrap();
    let _ = fs::remove_file(server.socket());
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_reg-run"))
        .args(["serve", "--config"])
        .arg(&server.config)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("the runner started on a damaged token");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("state/token is damaged"), "{stderr}");
    assert!(!server.socket().exists());
}

/// The agent socket's status answer for run `id`.
fn agent_status(server: &Server, id: u64) -> serde_json::Value {
    let (code, answer) = server.agent_request("GET", &format!("/runs/{id}"), &[], "");
    assert_eq!(code, 200);
    serde_json::from_str(&answer).unwrap()
}

/// Project p takes the stock policy its gate ships; a project pinned to the
/// version before it is `project_behind` at submission, and the agent's status
/// carries the source and both versions. Fails if the reason, the source or a
/// version stops reaching the agent (expected from the fixture, not the runner).
#[test]
fn a_project_behind_the_stock_policy_learns_both_versions() {
    let server = Server::start();
    let dir = pushed(&server, &Job::default());
    let policy = &gate().policy;
    let mut runner: toml::Table =
        toml::from_str(&fs::read_to_string(dir.join("runner.toml")).unwrap()).unwrap();
    let mut old = runner["gate"]["policy"].as_table().unwrap().clone();
    old.insert(
        "version".into(),
        i64::try_from(policy.version - 1).unwrap().into(),
    );
    old.insert("sha256".into(), "0".repeat(64).into());
    runner["gate"]
        .as_table_mut()
        .unwrap()
        .insert("policy".into(), old.into());
    fs::write(dir.join("runner.toml"), toml::to_string(&runner).unwrap()).unwrap();
    git(&dir, &["commit", "-q", "-am", "older policy"]);
    server.push(&dir, "HEAD:refs/heads/older");
    let (_, body) = server.submit("p", "older");
    let id = body["id"].as_u64().unwrap();
    assert_eq!(server.settle(id), ["gate_config_mismatch"]);
    assert_eq!(
        agent_status(&server, id),
        serde_json::json!({
            "status_version": 3,
            "status": "gate_config_mismatch",
            "mismatch": {
                "file": "policy",
                "source": "stock",
                "reason": "project_behind",
                "sha256": reg_core::sha256_hex(&policy.bytes),
                "pinned_sha256": "0".repeat(64),
                "name": policy.name,
                "version": policy.version,
                "pinned_name": policy.name,
                "pinned_version": policy.version - 1,
            },
        })
    );
}

/// `reg-run gate pin` refuses a gate that does not ship a stock file the config
/// names, with its exit status and the located refusal, and writes nothing, not
/// even the state folder. Fails if the check is dropped or moves after the state
/// is opened, which would let `update` pin a gate whose reload the runner then
/// refuses, leaving the server on its old pin unseen.
#[test]
fn gate_pin_refuses_an_unshipped_stock_name() {
    let root = scratch();
    let config = root.join("server.toml");
    fs::write(
        &config,
        format!(
            r#"state = "{state}"
path = "/usr/bin"
retention_days = 30

[budget]
cpus = 1
memory = "1G"

[projects.p]
schema = "{schema}"
policy = "aggregates-min5"
data = "{data}"
reviewers = []
"#,
            state = root.join("state").display(),
            schema = gate().schema.name,
            data = root.display(),
        ),
    )
    .unwrap();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_reg-run"))
        .args(["gate", "--config"])
        .arg(&config)
        .arg("pin")
        .arg(&gate().bin)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        (out.status.code(), stderr.trim()),
        (
            Some(1),
            format!(
                "reg-run: projects.p.policy names stock aggregates-min5, which gate {} does not ship",
                gate().version
            )
            .as_str()
        ),
    );
    assert!(!root.join("state").exists(), "the state folder was made");
}
