//! The agent socket and start approval (DESIGN.md, "Agents" and "A run, start to
//! end", 2): what an agent may push and submit, and that its code waits for a human.

use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use crate::harness::Server;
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
    let server = Server::start();
    let dir = server.root.join("project");
    project(
        &dir,
        &Job {
            run: r#"test ! -e secret.txt && test ! -e private || exit 3; cp fixture/*.parquet "$RRT_OUTPUT"/"#,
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

/// Fails if a rejected start still runs the agent's code.
#[test]
fn a_rejected_start_never_runs() {
    let server = Server::start();
    let dir = server.root.join("project");
    project(&dir, &Job::default());
    assert!(agent_push(&server, &dir, "HEAD:refs/heads/agent/try"));
    let id = submit(&server, "agent/try");
    let deadline = Instant::now() + Duration::from_secs(5);
    while server.status(id) != "awaiting_start_approval" {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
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
}
