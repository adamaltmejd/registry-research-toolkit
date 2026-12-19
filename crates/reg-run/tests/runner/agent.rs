//! The agent socket and start approval (DESIGN.md, "Agents" and "A run, start to
//! end", 2): what an agent may push and submit, and that its code waits for a human.

use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use std::os::unix::fs::PermissionsExt;

use crate::harness::{Server, pushed};
use crate::support::{Job, git, project};

/// An agent's push of `refspec` (no token: the agent route carries none).
fn agent_push(server: &Server, dir: &Path, refspec: &str) -> bool {
    Command::new("git")
        .arg("-C")
        .arg(dir)
        .args([
            "push",
            "-q",
            &format!("{}/git/p.git", server.agent_url),
            refspec,
        ])
        .output()
        .unwrap()
        .status
        .success()
}

/// `reg-run submit` as the box runs it, against the agent route's address.
fn submit(server: &Server, branch: &str) -> u64 {
    let out = Command::new(env!("CARGO_BIN_EXE_reg-run"))
        .args(["submit", "p", branch, "main"])
        .env("REG_RUN_URL", &server.agent_url)
        .env_remove("REG_RUN_TOKEN_FILE")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

/// Fails if an agent can push outside `refs/heads/agent/*`, or the agent socket
/// serves a browser (any request with an Origin).
#[test]
fn agents_push_only_agent_branches() {
    let server = Server::start();
    let dir = server.root.join("project");
    project(&dir, &Job::default());
    assert!(!agent_push(&server, &dir, "main"), "an agent pushed main");
    assert!(agent_push(&server, &dir, "HEAD:refs/heads/agent/try"));
    let (code, _) = server.agent_request("GET", "/runs/1", &["Origin: http://localhost"], "");
    assert_eq!(code, 403);
}

/// An agent's run waits for a human, who sees the paths `export-ignore` leaves
/// out, and which are not in what runs (the job exits 3 if `secret.txt` is
/// there). The agent socket cannot approve. Fails if an agent's code can run
/// before a human starts it, or the snapshot and the page disagree on what runs.
#[test]
fn an_agent_run_waits_for_a_human() {
    let server = Server::start_full(30, "", true);
    let dir = server.root.join("project");
    project(
        &dir,
        &Job {
            run: r#"test ! -e secret.txt && test ! -e private || exit 3; cp fixture/*.parquet "$REG_EXPORT"/"#,
            ..Job::default()
        },
    );
    fs::write(dir.join("secret.txt"), "s").unwrap();
    fs::create_dir_all(dir.join("private")).unwrap();
    fs::write(dir.join("private/p.txt"), "s").unwrap();
    fs::write(
        dir.join(".gitattributes"),
        "secret.txt export-ignore\nprivate/ export-ignore\n",
    )
    .unwrap();
    git(&dir, &["add", "secret.txt", "private", ".gitattributes"]);
    git(&dir, &["commit", "-q", "-m", "ignored"]);
    assert!(agent_push(&server, &dir, "HEAD:refs/heads/agent/try"));
    let id = submit(&server, "agent/try");
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(server.status(id), "awaiting_start_approval");
    assert!(
        !server.run_dir(id).join("source").exists(),
        "it ran before approval"
    );
    let (code, _) = server.agent_request("POST", &format!("/runs/{id}/start"), &[], "");
    assert_eq!(code, 404, "the agent socket approved a start");
    let auth = format!("Authorization: Bearer {}", server.token);
    let (code, page) = server.request("GET", &format!("/runs/{id}/start"), &[&auth], "");
    assert_eq!(code, 200);
    assert!(page.contains("<li><code>secret.txt</code></li>"), "{page}");
    assert!(page.contains("<li><code>private</code></li>"), "{page}");
    assert_eq!(server.api("POST", &format!("/runs/{id}/start"), "").0, 204);
    assert_eq!(
        server.settle(id),
        [
            "awaiting_start_approval",
            "queued",
            "running",
            "awaiting_review"
        ]
    );
}

/// `reg-run wait` waits through start approval, saying so once on stderr, and ends
/// with the run's final status. Fails if a rejected start still runs the agent's
/// code, or if `wait` returns at `awaiting_start_approval` (exit 11 there is
/// `awaiting_review`'s alone).
#[test]
fn a_rejected_start_never_runs() {
    use std::io::BufRead as _;
    let server = Server::start_full(30, "", true);
    let dir = server.root.join("project");
    project(&dir, &Job::default());
    assert!(agent_push(&server, &dir, "HEAD:refs/heads/agent/try"));
    let id = submit(&server, "agent/try");
    let mut wait = Command::new(env!("CARGO_BIN_EXE_reg-run"))
        .args(["wait", &id.to_string()])
        .current_dir(&dir)
        .env("REG_RUN_URL", &server.agent_url)
        .env_remove("REG_RUN_TOKEN_FILE")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    // Its line comes once it has seen the start awaiting approval, and it goes on.
    let mut line = String::new();
    std::io::BufReader::new(wait.stderr.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert!(
        line.starts_with("waiting for a human to approve the start at "),
        "{line:?}"
    );
    assert_eq!(server.status(id), "awaiting_start_approval");
    assert_eq!(
        server
            .api("POST", &format!("/runs/{id}/start/reject"), "")
            .0,
        204
    );
    assert_eq!(
        server.settle(id),
        ["awaiting_start_approval", "start_rejected"]
    );
    assert!(!server.run_dir(id).join("source").exists());
    let out = wait.wait_with_output().unwrap();
    assert_eq!(
        (out.status.code(), String::from_utf8(out.stdout).unwrap()),
        (Some(10), "start_rejected\n".to_owned())
    );
}

/// With `REG_RUN_URL` unset on the laptop, `submit` and `wait` use the agent
/// address `connect` keeps (`<server>.agent-url`) with no token file anywhere, and
/// a run already final at submission (project `q`: the server's schema is not the
/// pinned one) exits 10 with the explanation, the same from `wait`. Fails if they
/// go back to the human address and token, or `submit` stays silent and exits 0 on
/// a run that can never go on.
#[test]
fn laptop_commands_use_the_agent_address_and_explain_a_final_run() {
    let server = Server::start();
    let dir = pushed(&server, &Job::default());
    let header = format!("http.extraHeader=Authorization: Bearer {}", server.token);
    let q = format!("{}/git/q.git", server.git_url);
    git(&dir, &["-c", &header, "push", "-q", &q, "main"]);
    let home = server.root.join("home");
    let kept = home.join(".config/reg-run");
    fs::create_dir_all(&kept).unwrap();
    fs::set_permissions(&kept, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(kept.join("srv.url"), "http://127.0.0.1:7650").unwrap();
    fs::write(kept.join("srv.agent-url"), &server.agent_url).unwrap();
    let reg_run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_reg-run"))
            .args(args)
            .current_dir(&dir)
            .env("HOME", &home)
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("REG_RUN_URL")
            .env_remove("REG_RUN_TOKEN_FILE")
            .output()
            .unwrap()
    };
    let out = reg_run(&["submit", "q", "main", "main"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(10), "{out:?}");
    assert!(stderr.contains("mismatch: On this server"), "{stderr}");
    let id = String::from_utf8(out.stdout).unwrap().trim().to_owned();
    let out = reg_run(&["wait", &id]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(out.status.code(), Some(10), "{out:?}");
    assert!(stdout.contains("mismatch: On this server"), "{stdout}");
}

/// `reg-run cancel` on the agent route: an agent cancels its own run before it
/// runs, but not once it awaits review (a human's is refused
/// `not_your_run` in `agent_api.json`). Fails if an agent's cancel reaches a run past the gate's end,
/// where it would discard output a human is to review, or stops cancelling its own.
#[test]
fn an_agent_cancels_its_own_run_only_before_review() {
    let server = Server::start_full(30, "", true);
    let dir = server.root.join("project");
    project(&dir, &Job::default());
    assert!(agent_push(&server, &dir, "HEAD:refs/heads/agent/try"));
    let (mine, reviewed) = (submit(&server, "agent/try"), submit(&server, "agent/try"));
    let cancel = |id: u64| {
        let out = Command::new(env!("CARGO_BIN_EXE_reg-run"))
            .args(["cancel", &id.to_string()])
            .env("REG_RUN_URL", &server.agent_url)
            .env_remove("REG_RUN_TOKEN_FILE")
            .output()
            .unwrap();
        (out.status.code(), String::from_utf8(out.stderr).unwrap())
    };
    assert_eq!(cancel(mine), (Some(0), String::new()));
    assert_eq!(server.status(mine), "cancelled");
    assert_eq!(
        server.api("POST", &format!("/runs/{reviewed}/start"), "").0,
        204
    );
    assert_eq!(server.settle(reviewed).last().unwrap(), "awaiting_review");
    assert_eq!(
        cancel(reviewed),
        (Some(1), "reg-run: refused: not_cancellable\n".to_owned())
    );
    assert_eq!(server.status(reviewed), "awaiting_review");
}
