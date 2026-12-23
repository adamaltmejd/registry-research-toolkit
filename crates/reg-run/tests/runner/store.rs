//! The job's store, `$REG_CACHE` (DESIGN.md, "Caches"): one per project and cache
//! name, shared by every branch, and `submit --cache` in place of it.

use std::fs;
use std::process::Command;

use crate::harness::{Server, pushed};
use crate::serve::agent_status;
use crate::support::{Job, git};

/// A job that leaves one line in its store each time it runs.
const BUILD: &str = r#"echo x >> "$REG_CACHE/built"; cp fixture/*.parquet "$REG_EXPORT"/"#;

/// Fails if a branch, or main once that branch is gone, does not get the store the
/// runs before it left, or if the approver of a start or of an export does not see
/// which run had the store last.
#[test]
fn every_branch_gets_the_one_store() {
    let mut server = Server::start_full(30, "", true);
    let dir = pushed(
        &server,
        &Job {
            run: BUILD,
            ..Job::default()
        },
    );
    let auth = format!("Authorization: Bearer {}", server.token);
    let page = |server: &Server, path: &str| {
        let (code, page) = server.request("GET", path, &[&auth, "Accept: text/html"], "");
        assert_eq!(code, 200, "{path}");
        page
    };
    let run = |server: &Server, branch: &str, says: &str| {
        let id = server.submit("p", branch).1["id"].as_u64().unwrap();
        let start = page(server, &format!("/runs/{id}/start"));
        assert!(start.contains(says), "{start}");
        server.decide(&format!("/runs/{id}/start"), "");
        server.settle(id);
        id
    };
    let used = |branch: &str, run: u64| {
        serde_json::json!({
            "name": "main",
            "set_at_submit": false,
            "earlier": { "from": "run", "branch": branch, "run": run },
        })
    };
    git(&dir, &["branch", "agent/a"]);
    git(&dir, &["branch", "agent/b"]);
    server.push(&dir, "agent/a");
    server.push(&dir, "agent/b");
    let a = run(&server, "agent/a", "cache `main`, no earlier run");
    let b = run(&server, "agent/b", "last used by agent/a (run 1)");
    assert_eq!(agent_status(&server, b)["cache"], used("agent/a", a));
    server.push(&dir, ":agent/a");
    server.push(&dir, ":agent/b");
    // Retention's first pass comes with a restart.
    server.kill();
    server.run();
    let main = run(&server, "main", "last used by agent/b (run 2)");
    assert_eq!(agent_status(&server, main)["cache"], used("agent/b", b));
    let review = page(&server, &format!("/runs/{main}/review"));
    assert!(review.contains("last used by agent/b (run 2)"), "{review}");
    let built = fs::read_to_string(server.root.join("state/stores/p/main/built")).unwrap();
    assert_eq!(built, "x\nx\nx\n");
}

/// Fails if the start takes the job's own store after all, over the one
/// `submit --cache` named, or if a name `runner.toml` could not give is taken.
#[test]
fn a_cache_named_at_submit_outlives_the_start() {
    let server = Server::start();
    let dir = pushed(
        &server,
        &Job {
            run: BUILD,
            ..Job::default()
        },
    );
    let reg_run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_reg-run"))
            .args(args)
            .current_dir(&dir)
            .env("REG_RUN_URL", &server.agent_url)
            .env_remove("REG_RUN_TOKEN_FILE")
            .output()
            .unwrap()
    };
    let submit = |cache: &str| reg_run(&["submit", "p", "main", "main", "--cache", cache]);

    let refused = submit("../main");
    assert_eq!(refused.status.code(), Some(1), "{refused:?}");
    assert_eq!(refused.stderr, b"reg-run: refused: bad_cache\n");
    assert!(
        !server.run_dir(1).exists(),
        "a refused submission left a run"
    );

    assert!(submit("trial").status.success());
    server.settle(1);
    let stores = server.root.join("state/stores/p");
    assert!(stores.join("trial/built").is_file());
    assert!(
        !stores.join("main").exists(),
        "the job's own store was made"
    );
    assert_eq!(
        agent_status(&server, 1)["cache"],
        serde_json::json!({ "name": "trial", "set_at_submit": true, "earlier": { "from": "no_run" } })
    );
    let wait = reg_run(&["wait", "1"]);
    let stderr = String::from_utf8_lossy(&wait.stderr);
    assert_eq!(stderr, "cache `trial` (set at submit), no earlier run\n");

    // The job's own name is no override.
    assert!(submit("main").status.success());
    server.settle(2);
    assert_eq!(agent_status(&server, 2)["cache"]["set_at_submit"], false);
}

/// Fails if a process a job leaves outside its process group still runs once the run
/// has ended, when the next run of the project gets the same store, or if stopping it
/// turns a successful run into anything else.
#[cfg(target_os = "linux")]
#[test]
fn a_finished_job_leaves_no_process_on_the_store() {
    let server = Server::start();
    pushed(
        &server,
        &Job {
            // The job ends only once the process has left its group and said its pid.
            run: r#"setsid sh -c 'echo $$ > "$REG_CACHE/left"; exec sleep 60' &
while [ ! -s "$REG_CACHE/left" ]; do sleep 0.05; done; cp fixture/*.parquet "$REG_EXPORT"/"#,
            ..Job::default()
        },
    );
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(id).last().unwrap(), "awaiting_review");
    let left = fs::read_to_string(server.root.join("state/stores/p/main/left")).unwrap();
    // Gone, or a zombie its new parent has not reaped yet.
    let stat = fs::read_to_string(format!("/proc/{}/stat", left.trim())).unwrap_or_default();
    assert!(stat.is_empty() || stat.contains(") Z "), "{stat}");
    let log = fs::read_to_string(server.run_dir(id).join("job/log")).unwrap();
    assert!(
        log.contains("reg-run: stopped 1 process(es) left running\n"),
        "{log}"
    );
}
