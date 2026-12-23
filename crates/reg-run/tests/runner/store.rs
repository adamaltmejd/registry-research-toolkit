//! The job's store, `$REG_CACHE` (DESIGN.md, "Caches"): one per project and cache
//! name, shared by every branch, and `submit --cache` in place of it.

use std::fs;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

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

/// Kills the child also when the test fails: left up, it would hold other tests' runs.
#[cfg(target_os = "linux")]
struct Killed(Child);

#[cfg(target_os = "linux")]
impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Fails if a process a job leaves outside its process group still runs once the run
/// has ended, when the next run of the project gets the same store, if stopping it
/// turns a successful run into anything else, or if a process the runner cannot read,
/// an `ssh-agent` someone else starts on the account during the job, holds the run.
#[cfg(target_os = "linux")]
#[test]
fn a_finished_job_leaves_no_process_on_the_store() {
    let server = Server::start();
    pushed(
        &server,
        &Job {
            // The job ends only once the process has left its group and said its pid,
            // and the agent is up.
            run: r#"setsid sh -c 'echo $$ > "$REG_CACHE/left"; exec sleep 60' &
while [ ! -e "$REG_CACHE/go" ]; do sleep 0.05; done; cp fixture/*.parquet "$REG_EXPORT"/"#,
            ..Job::default()
        },
    );
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    let store = server.root.join("state/stores/p/main");
    let wait_for = |path: &Path| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while fs::metadata(path).map_or(true, |m| m.is_file() && m.len() == 0) {
            assert!(Instant::now() < deadline, "{}", path.display());
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    wait_for(&store.join("left"));
    let socket = server.root.join("agent.sock");
    let agent = Command::new("ssh-agent")
        .args(["-D", "-a"])
        .arg(&socket)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let _agent = Killed(agent);
    wait_for(&socket);
    fs::write(store.join("go"), "").unwrap();
    assert_eq!(server.settle(id).last().unwrap(), "awaiting_review");
    let left = fs::read_to_string(store.join("left")).unwrap();
    // Gone, or a zombie its new parent has not reaped yet.
    let stat = fs::read_to_string(format!("/proc/{}/stat", left.trim())).unwrap_or_default();
    assert!(stat.is_empty() || stat.contains(") Z "), "{stat}");
    let log = fs::read_to_string(server.run_dir(id).join("job/log")).unwrap();
    assert!(
        log.contains("reg-run: stopped 1 process(es) left running\n"),
        "{log}"
    );
}

/// Submits job `main` of `p` at `main`, with `--cache` when given.
fn submit_with(server: &Server, cache: Option<&str>) -> u64 {
    let mut body = serde_json::json!({ "project": "p", "ref": "main", "job": "main" });
    if let Some(cache) = cache {
        body["cache"] = cache.into();
    }
    let answer = server.api("POST", "/runs", &body.to_string()).1;
    answer["id"].as_u64().unwrap()
}

/// [`submit_with`], its start approved, run to its end.
fn run_with(server: &Server, cache: Option<&str>) {
    let id = submit_with(server, cache);
    server.decide(&format!("/runs/{id}/start"), "");
    server.settle(id);
}

fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Fails if a job gets a store through a link, so that two names share one folder and
/// neither's runs speak for the other.
#[test]
fn a_linked_store_is_refused() {
    let server = Server::start();
    pushed(
        &server,
        &Job {
            run: BUILD,
            ..Job::default()
        },
    );
    run_with(&server, Some("trial"));
    let stores = server.root.join("state/stores/p");
    let refused = || {
        let id = submit_with(&server, None);
        server.decide(&format!("/runs/{id}/start"), "");
        server.settle(id);
        let auth = format!("Authorization: Bearer {}", server.token);
        let log = server
            .request("GET", &format!("/runs/{id}/log"), &[&auth], "")
            .1;
        assert!(log.contains("is a link"), "{log}");
    };
    std::os::unix::fs::symlink(stores.join("trial"), stores.join("main")).unwrap();
    refused();
    // The project's stores, linked to another folder.
    fs::remove_file(stores.join("main")).unwrap();
    let elsewhere = server.root.join("elsewhere");
    fs::rename(&stores, &elsewhere).unwrap();
    std::os::unix::fs::symlink(&elsewhere, &stores).unwrap();
    refused();
    assert!(!elsewhere.join("main").exists());
    assert_eq!(
        fs::read_to_string(stores.join("trial/built")).unwrap(),
        "x\n"
    );
}

/// Fails if retention removes a store a run has used by the job's own name or through
/// `runner.toml`, one a human put in place (before its first run, or instead of the
/// runner's), one a run in flight names, or one that had another name when a run used it,
/// whatever it is called now, or keeps a store only `--cache` runs used.
#[test]
fn only_a_trial_store_is_removed_unused() {
    // Kept 0 days: a store is due as soon as its run ends.
    let mut server = Server::start_full(0, "", true);
    let dir = pushed(
        &server,
        &Job {
            run: BUILD,
            ..Job::default()
        },
    );
    let stores = server.root.join("state/stores/p");
    fs::create_dir_all(stores.join("moved")).unwrap();
    for cache in ["trial", "moved", "swapped", "named", "held"] {
        run_with(&server, Some(cache));
    }
    // The main line's store, under a trial name for one run.
    run_with(&server, Some("back"));
    fs::rename(stores.join("back"), stores.join("main")).unwrap();
    run_with(&server, None);
    fs::rename(stores.join("main"), stores.join("back")).unwrap();
    // A trial's store, moved to another name.
    run_with(&server, Some("shifted"));
    fs::rename(stores.join("shifted"), stores.join("elsewhere")).unwrap();
    run_with(&server, None);
    fs::remove_dir_all(stores.join("swapped")).unwrap();
    fs::create_dir(stores.join("swapped")).unwrap();
    // The trial is merged: main's runner.toml names it.
    let toml = fs::read_to_string(dir.join("runner.toml")).unwrap();
    let toml = toml.replace("[jobs.main]", "[jobs.main]\ncache = \"named\"");
    fs::write(dir.join("runner.toml"), toml).unwrap();
    git(&dir, &["commit", "-q", "-am", "keep the trial's results"]);
    server.push(&dir, "main");
    run_with(&server, None);
    let waiting = submit_with(&server, Some("held"));
    let left = || {
        let names = fs::read_dir(&stores).unwrap();
        let mut names: Vec<_> = names
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| !n.starts_with('.'))
            .collect();
        names.sort();
        names
    };
    // Retention's first pass comes with a restart.
    server.kill();
    server.run();
    until("the trial store stayed", || !stores.join("trial").exists());
    assert_eq!(
        left(),
        [
            "back",
            "elsewhere",
            "held",
            "main",
            "moved",
            "named",
            "swapped"
        ]
    );

    server.decide(&format!("/runs/{waiting}/start/reject"), "");
    server.kill();
    server.run();
    until("the store no run names stayed", || {
        !stores.join("held").exists()
    });
    assert_eq!(
        left(),
        ["back", "elsewhere", "main", "moved", "named", "swapped"]
    );
}

/// Fails if Delete acts without a browser's confirmation, on the agent socket, while a
/// run in flight names the store, or after a run the confirmation did not show, if it
/// follows a link out of the stores, if it takes a human's own folder for one it set
/// aside, or if a deleted store's successor is said to come from the runs before it.
#[test]
fn a_store_is_deleted_only_as_a_human_confirmed_it() {
    let server = Server::start_full(30, "", true);
    pushed(
        &server,
        &Job {
            run: BUILD,
            ..Job::default()
        },
    );
    run_with(&server, None);
    let stores = server.root.join("state/stores/p");
    let outside = server.root.join("outside");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("kept"), "").unwrap();
    std::os::unix::fs::symlink(&outside, stores.join("linked")).unwrap();
    std::os::unix::fs::symlink(&outside, stores.join("main/out")).unwrap();
    fs::create_dir(stores.join(".gone-backup")).unwrap();
    fs::write(stores.join(".gone-backup/kept"), "").unwrap();
    let auth = format!("Authorization: Bearer {}", server.token);
    let page = |path: &str| {
        server
            .request("GET", path, &[&auth, "Accept: text/html"], "")
            .1
    };
    let delete = "/projects/p/stores/main/delete";
    until("the store was not measured", || {
        page("/projects/p/stores").contains(", measured ")
    });
    assert!(page(delete).contains(r#"name="last" value="1""#));

    assert_eq!(server.api("POST", delete, "last=1").0, 403);
    assert_eq!(server.agent_request("POST", delete, &[], "last=1").0, 404);
    let waiting = submit_with(&server, None);
    assert_eq!(server.decide(delete, "last=1").0, 409);
    server.decide(&format!("/runs/{waiting}/start"), "");
    server.settle(waiting);
    assert_eq!(server.decide(delete, "last=1").0, 409);
    assert_eq!(
        server
            .decide("/projects/p/stores/linked/delete", "last=0")
            .0,
        409
    );
    assert!(stores.join("main/built").is_file());

    assert_eq!(server.decide(delete, "last=2").0, 303);
    until("the store was not deleted", || {
        fs::read_dir(&stores).unwrap().count() == 2
    });
    assert!(outside.join("kept").is_file(), "a link was followed");
    assert!(stores.join(".gone-backup/kept").is_file());
    let next = submit_with(&server, None);
    let start = page(&format!("/runs/{next}/start"));
    assert!(start.contains("cache `main`, no earlier run"), "{start}");
}
