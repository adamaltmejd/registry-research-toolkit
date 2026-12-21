//! Environments (DESIGN.md, "Projects declare environment and jobs" and "Package
//! installs"): a run whose commit has no built environment is `env_missing`; a
//! sync, while the queue is held, builds it with each git dependency read from the
//! runner's own repository; the job then gets the library.

use std::fs;
use std::time::{Duration, Instant};

use crate::harness::{ReleaseOnDrop, Server};
use crate::support::{Job, git, project, scratch};

/// The project's environment: a stand-in sync that reaches its git dependency
/// by the dependency's URL (which only the per-command `insteadOf` maps to the
/// runner's repository; the proxy it is given leads nowhere) and writes the
/// library. The `dep 1.1` lockfile's sync is slow, for a release to stop.
const ENVIRONMENT: &str = r#"
[projects.p.environment]
toolchain = "test 1"
sync = ["sh", "-c", "if grep -q 'dep 1.1' lock.txt; then sleep 60; fi; git ls-remote https://packages.invalid/dep main | grep -q refs/heads/main && mkdir lib && touch lib/ready"]
library_var = "TEST_LIB"
hosts = ["packages.invalid"]

[git_dependencies.dep]
url = "https://packages.invalid/dep"
"#;

/// Fails if a run starts without its environment, if a sync runs without the
/// install's own hold or on a preview the human did not see, if a git dependency is not read from the runner's repository, if
/// `validate` and the job do not find the built library at the project's own path
/// (and the job by its variable), if the runner says it holds a git dependency's
/// commit before the push or lacks it after, if a changed lockfile reuses the old
/// environment, or if releasing the hold during a sync does not stop it
/// (`sync_cancelled`) and free the queue for the next install.
#[test]
fn a_run_needs_its_environment_built() {
    let server = Server::start_full(30, ENVIRONMENT, false);
    // The dependency, pushed by a human.
    let dep = scratch().join("dep");
    fs::create_dir_all(&dep).unwrap();
    fs::write(dep.join("DESCRIPTION"), "Package: dep\n").unwrap();
    git(&dep, &["init", "-q", "-b", "main"]);
    git(&dep, &["add", "."]);
    git(&dep, &["commit", "-q", "-m", "dep"]);
    let rev_parse = std::process::Command::new("git")
        .args(["-C", dep.to_str().unwrap(), "rev-parse", "HEAD"])
        .output()
        .unwrap();
    let commit = String::from_utf8(rev_parse.stdout).unwrap();
    // What `packages` asks before the sync: whether the runner's repository holds
    // the lockfile's pinned commit.
    let has = format!("/git-dependencies/dep/commits/{}", commit.trim());
    let (code, answer) = server.api("GET", &has, "");
    assert_eq!(
        (code, answer["error"].as_str()),
        (404, Some("commit_not_found"))
    );
    let header = server.git_header();
    let url = format!("{}/git/dep.git", server.git_url);
    git(&dep, &["-c", &header, "push", "-q", &url, "main"]);
    assert_eq!(server.api("GET", &has, "").0, 204);
    let dir = server.root.join("project");
    project(
        &dir,
        &Job {
            // The built library at the project's own path in the snapshot, from
            // `validate` on, and named by the library variable.
            run: r#"test -f "$TEST_LIB/ready" && test -f lib/ready || exit 3; cp fixture/*.parquet "$REG_EXPORT"/"#,
            validate: "test -f lib/ready && echo main",
            lockfile: Some("dep 1.0\n"),
            ..Job::default()
        },
    );
    server.push(&dir, "main");
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(id), ["env_missing"]);
    // The preview the human approves: the commit and the key.
    let (_, info) = server.api("GET", "/projects/p/environment?ref=main", "");
    assert_eq!(info["ready"], false);
    let sync = |hold: &serde_json::Value, key: &serde_json::Value| {
        let body = serde_json::json!({
            "hold": hold, "commit": info["commit"], "key": key, "proxy": "http://127.0.0.1:9",
        });
        server.api("POST", "/projects/p/environment", &body.to_string())
    };
    let (code, answer) = sync(&1.into(), &info["key"]);
    assert_eq!((code, answer["error"].as_str()), (409, Some("not_held")));
    let (_, held) = server.api("POST", "/hold", "");
    assert_eq!(held["idle"], true);
    // The hold is the install's alone.
    let (code, answer) = server.api("POST", "/hold", "");
    assert_eq!((code, answer["error"].as_str()), (409, Some("held")));
    let (code, answer) = sync(&held["hold"], &"0".repeat(64).into());
    assert_eq!(
        (code, answer["error"].as_str()),
        (409, Some("stale_preview"))
    );
    let (code, answer) = sync(&held["hold"], &info["key"]);
    assert_eq!(code, 200, "{answer}");
    let release = format!("/hold/{}", held["hold"]);
    assert_eq!(server.api("DELETE", &release, "").0, 204);
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(id), ["queued", "running", "awaiting_review"]);
    fs::write(dir.join("lock.txt"), "dep 1.1\n").unwrap();
    git(&dir, &["commit", "-q", "-am", "dep 1.1"]);
    server.push(&dir, "HEAD:refs/heads/newer");
    let (_, info) = server.api("GET", "/projects/p/environment?ref=newer", "");
    assert_eq!(info["ready"], false);
    assert_eq!(info["previous"], "dep 1.0\n");
    assert_eq!(info["lockfile"], "dep 1.1\n");
    // The laptop stops mid-sync: its release stops the sync, and the hold goes
    // with it.
    let (_, held) = server.api("POST", "/hold", "");
    let envs = server.root.join("state/envs");
    let body = serde_json::json!({
        "hold": held["hold"], "commit": info["commit"], "key": info["key"], "proxy": "http://127.0.0.1:9",
    })
    .to_string();
    let cancelled = std::thread::scope(|s| {
        let syncing = s.spawn(|| server.api("POST", "/projects/p/environment", &body));
        let deadline = Instant::now() + Duration::from_secs(10);
        while !fs::read_dir(&envs)
            .unwrap()
            .any(|e| e.unwrap().file_name().to_string_lossy().contains(".tmp-"))
        {
            assert!(Instant::now() < deadline, "the sync never started");
            std::thread::sleep(Duration::from_millis(20));
        }
        let release = format!("/hold/{}", held["hold"]);
        assert_eq!(server.api("DELETE", &release, "").0, 204);
        syncing.join().unwrap()
    });
    assert_eq!(
        (cancelled.0, cancelled.1["error"].as_str()),
        (409, Some("sync_cancelled"))
    );
    assert_eq!(server.api("POST", "/hold", "").0, 200);
}

/// Retention's cleanup at its hardest edge: a deleted branch's cache and an
/// expired environment nothing needs are removed, while main's cache stays, and so
/// does the environment of a run waiting for start approval whose branch is gone
/// too. Fails if retention removes an environment a waiting run needs or main's
/// cache, or keeps a deleted branch's cache or an unused expired environment.
#[test]
fn retention_removes_only_what_nothing_needs() {
    const SYNC: &str = r#"
[projects.p.environment]
toolchain = "test 1"
sync = ["sh", "-c", "mkdir lib && touch lib/ready"]
library_var = "TEST_LIB"
hosts = ["packages.invalid"]
"#;
    // Every environment is past a window of 0 days as soon as it is built.
    let mut server = Server::start_full(0, SYNC, true);
    let build = |branch: &str| {
        let (_, info) = server.api("GET", &format!("/projects/p/environment?ref={branch}"), "");
        let (_, held) = server.api("POST", "/hold", "");
        let body = serde_json::json!({
            "hold": held["hold"], "commit": info["commit"], "key": info["key"], "proxy": "http://127.0.0.1:9",
        });
        let (code, answer) = server.api("POST", "/projects/p/environment", &body.to_string());
        assert_eq!(code, 200, "{answer}");
        server.api("DELETE", &format!("/hold/{}", held["hold"]), "");
        info["key"].as_str().unwrap().to_owned()
    };
    let dir = server.root.join("project");
    project(
        &dir,
        &Job {
            lockfile: Some("a\n"),
            ..Job::default()
        },
    );
    server.push(&dir, "main");
    let main_env = build("main");
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    server.decide(&format!("/runs/{id}/start"), "");
    server.settle(id);
    let branch = |name: &str, lock: &str| {
        git(&dir, &["checkout", "-q", "-B", name, "main"]);
        fs::write(dir.join("lock.txt"), lock).unwrap();
        git(&dir, &["commit", "-q", "-am", lock]);
        server.push(&dir, name);
        build(name)
    };
    // A branch that ran, then went: its cache and environment are no one's.
    let gone_env = branch("agent/x", "b\n");
    let id = server.submit("p", "agent/x").1["id"].as_u64().unwrap();
    server.decide(&format!("/runs/{id}/start"), "");
    server.settle(id);
    // An agent's run waiting for a human, its branch gone too.
    let waiting_env = branch("agent/w", "c\n");
    let body = serde_json::json!({ "project": "p", "ref": "agent/w", "job": "main" });
    let (_, waiting) = server.agent_request("POST", "/runs", &[], &body.to_string());
    let waiting: serde_json::Value = serde_json::from_str(&waiting).unwrap();
    let waiting = waiting["id"].as_u64().unwrap();
    assert_eq!(server.status(waiting), "awaiting_start_approval");
    server.push(&dir, ":agent/x");
    server.push(&dir, ":agent/w");
    // A restart cleans at its first pass.
    server.kill();
    server.run();
    let caches = server.root.join("state/caches/p/main");
    let deadline = Instant::now() + Duration::from_secs(10);
    let envs = server.root.join("state/envs");
    while caches.join("agent%2Fx").exists() || envs.join(&gone_env).exists() {
        assert!(
            Instant::now() < deadline,
            "a deleted branch's cache or an unused expired environment stayed"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(caches.join("main").is_dir(), "main's cache went");
    assert!(envs.join(&main_env).is_dir(), "main's environment went");
    assert!(
        envs.join(&waiting_env).is_dir(),
        "the waiting run's environment went"
    );
}

/// Stops a spawned helper process on drop so an unwind never leaks it.
struct ChildGuard(Option<std::process::Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Drains a child's output stream on a background thread so prompt waits are
/// always bounded by a deadline and the PTY pipe never fills up.
struct OutputReader {
    state: std::sync::Arc<(std::sync::Mutex<(String, bool)>, std::sync::Condvar)>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl OutputReader {
    fn spawn(mut stream: impl std::io::Read + Send + 'static) -> OutputReader {
        let state = std::sync::Arc::new((
            std::sync::Mutex::new((String::new(), false)),
            std::sync::Condvar::new(),
        ));
        let shared = std::sync::Arc::clone(&state);
        let thread = std::thread::spawn(move || {
            let mut chunk = [0u8; 256];
            loop {
                match stream.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let (lock, cvar) = &*shared;
                        let mut guard = lock
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard.0.push_str(&String::from_utf8_lossy(&chunk[..n]));
                        cvar.notify_all();
                    }
                }
            }
            let (lock, cvar) = &*shared;
            let mut guard = lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.1 = true;
            cvar.notify_all();
        });
        OutputReader {
            state,
            thread: Some(thread),
        }
    }

    fn wait_for(&self, needle: &str, timeout: Duration) -> String {
        let deadline = Instant::now() + timeout;
        let (lock, cvar) = &*self.state;
        let mut guard = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while !guard.0.contains(needle) && !guard.1 {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (g, _) = cvar
                .wait_timeout(guard, remaining)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard = g;
        }
        assert!(
            guard.0.contains(needle),
            "{} waiting for {needle:?}; saw:\n{}",
            if guard.1 {
                "unexpected EOF"
            } else {
                "timed out"
            },
            guard.0
        );
        guard.0.clone()
    }

    fn snapshot(&self) -> String {
        self.state
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .0
            .clone()
    }

    fn finish(mut self, timeout: Duration) -> String {
        let deadline = Instant::now() + timeout;
        let (lock, cvar) = &*self.state;
        let mut guard = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while !guard.1 {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (g, _) = cvar
                .wait_timeout(guard, remaining)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard = g;
        }
        let done = guard.1;
        let text = guard.0.clone();
        drop(guard);
        if done && let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
        text
    }
}

/// Continuing a package install beside live runs through the real `reg-run packages`
/// CLI and stand-in SSH tunnel (with the package listener on port 7652 actually open):
/// while a live run is active, `GET /hold` and `POST /hold` (`mode = "if_idle"`) list
/// it without holding; choosing `c` (continue now) at the interactive prompt opens
/// port 7652 and starts the controllable stand-in sync with no queue hold, so an
/// unrelated project finishes within 5 s BEFORE the sync is released (restoring an
/// unconditional `|| tunnel_open()` hold in `Engine::held` fails this check), while a
/// run whose environment this sync is building queues with `env_building` instead of
/// ending `env_missing` and passes once the sync is released.
#[test]
fn packages_continue_runs_beside_live_runs_without_env_missing_race() {
    use std::io::Write as _;
    use std::os::unix::fs::PermissionsExt as _;
    use std::process::{Command, Stdio};

    let _seen = crate::harness::seen_runner();
    let sync_gate = scratch();
    let sync_started = sync_gate.join("sync.started");
    let sync_release = sync_gate.join("sync.release");
    let live_release = sync_gate.join("live.release");
    let data_b = scratch().join("data-b");
    let data_c = scratch().join("data-c");
    fs::create_dir_all(&data_b).unwrap();
    fs::create_dir_all(&data_c).unwrap();
    // Bounded stand-in waits (max 20s) paired with drop guards so an assertion
    // failure never hangs CI.
    let sync_cmd = format!(
        "touch '{}'; i=0; while [ ! -f '{}' ] && [ $i -lt 400 ]; do sleep 0.05; i=$((i+1)); done; mkdir lib && touch lib/ready",
        sync_started.display(),
        sync_release.display(),
    );
    let extra = format!(
        r#"
[projects.p.environment]
toolchain = "test 1"
sync = ["sh", "-c", "{sync_cmd}"]
library_var = "TEST_LIB"
hosts = ["packages.invalid"]

[projects.b]
data = "{}"
reviewers = []
start_approval = false

[projects.c]
data = "{}"
reviewers = []
start_approval = false
"#,
        data_b.display(),
        data_c.display(),
    );
    let server = Server::start_exclusive_package_port(30, &extra, false);
    let sync_guard = ReleaseOnDrop(sync_release.clone());
    let live_guard = ReleaseOnDrop(live_release.clone());

    let dir_p = server.root.join("project-p");
    project(
        &dir_p,
        &Job {
            run: r#"test -f "$TEST_LIB/ready" && test -f lib/ready || exit 3; cp fixture/*.parquet "$REG_EXPORT"/"#,
            validate: "test -f lib/ready && echo main",
            lockfile: Some("[[packages]]\nname = \"pkg\"\nversion = \"1.0.0\"\n"),
            ..Job::default()
        },
    );
    server.push(&dir_p, "main");
    let dir_b = server.root.join("project-b");
    project(&dir_b, &Job::default());
    let toml_b = format!(
        "{}\n[jobs.hold]\nrun = 'i=0; while [ ! -f \"{}\" ] && [ \"$i\" -lt 400 ]; do sleep 0.05; i=$((i+1)); done'\nexport = false\ncpus = 1\nmemory = \"1G\"\ntimeout = \"1m\"\n",
        fs::read_to_string(dir_b.join("runner.toml")).unwrap(),
        live_release.display(),
    );
    fs::write(dir_b.join("runner.toml"), toml_b).unwrap();
    git(&dir_b, &["commit", "-q", "-am", "hold job"]);
    server.push_to(&dir_b, "b", "main");
    let dir_c = server.root.join("project-c");
    project(&dir_c, &Job::default());
    let toml_c = format!(
        "{}\n[jobs.quick]\nrun = 'true'\nexport = false\ncpus = 1\nmemory = \"1G\"\ntimeout = \"1m\"\n",
        fs::read_to_string(dir_c.join("runner.toml")).unwrap()
    );
    fs::write(dir_c.join("runner.toml"), toml_c).unwrap();
    git(&dir_c, &["commit", "-q", "-am", "quick job"]);
    server.push_to(&dir_c, "c", "main");

    let live = server
        .api(
            "POST",
            "/runs",
            &serde_json::json!({ "project": "b", "ref": "main", "job": "hold" }).to_string(),
        )
        .1["id"]
        .as_u64()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while server.status(live) != "running" {
        assert!(Instant::now() < deadline, "live run did not start");
        std::thread::sleep(Duration::from_millis(20));
    }

    // Read-only check and `if_idle` both list the live run without holding.
    let (code, status) = server.api("GET", "/hold", "");
    assert_eq!(code, 200);
    assert_eq!(status["running"][0]["id"], live);
    assert_eq!(status["running"][0]["project"], "b");
    assert!(
        status["running"][0]["state"]
            .as_str()
            .is_some_and(|s| s.starts_with("running")),
        "{status}"
    );
    let (code, busy) = server.api("POST", "/hold", r#"{"mode":"if_idle"}"#);
    assert_eq!(code, 200);
    assert_eq!(busy["idle"], false);
    assert!(busy.get("hold").is_none(), "if_idle took a hold: {busy}");
    assert_eq!(busy["running"][0]["id"], live);

    // Stand-in `ssh` runs `reg-run tunnel` against this server's config, so
    // `reg-run packages` opens the real loopback listener on port 7652.
    let home = scratch();
    let bin = home.join("bin");
    fs::create_dir_all(&bin).unwrap();
    std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_reg-run"), bin.join("reg-run")).unwrap();
    let ssh = bin.join("ssh");
    fs::write(
        &ssh,
        format!(
            "#!/bin/sh\nwhile [ \"$1\" != -- ]; do shift; done\nshift 2\nREG_RUN_CONFIG='{}' exec \"$@\"\n",
            server.config.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&ssh, fs::Permissions::from_mode(0o755)).unwrap();
    let path_env = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());

    // Run `reg-run packages` inside a PTY so it prompts on the live run.
    let mut cmd = Command::new("script");
    #[cfg(target_os = "macos")]
    cmd.args([
        "-q",
        "/dev/null",
        env!("CARGO_BIN_EXE_reg-run"),
        "packages",
        "srv",
        "p",
        "main",
    ]);
    #[cfg(not(target_os = "macos"))]
    cmd.args([
        "-qec",
        &format!("'{}' packages srv p main", env!("CARGO_BIN_EXE_reg-run")),
        "/dev/null",
    ]);
    let mut pkg = ChildGuard(Some(
        cmd.env("HOME", &home)
            .env_remove("REG_RUN_CONFIG")
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("https_proxy")
            .env_remove("HTTPS_PROXY")
            .env_remove("no_proxy")
            .env_remove("NO_PROXY")
            .env("PATH", &path_env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    ));
    let mut stdin = pkg.0.as_mut().unwrap().stdin.take().unwrap();
    let output = OutputReader::spawn(pkg.0.as_mut().unwrap().stdout.take().unwrap());
    output.wait_for("[y/N]", Duration::from_secs(10));
    writeln!(stdin, "y").unwrap();
    stdin.flush().unwrap();
    let prompt_out = output.wait_for("[c/w/s]", Duration::from_secs(10));
    assert!(prompt_out.contains(&format!("run {live}")), "{prompt_out}");
    assert!(prompt_out.contains("(b)"), "{prompt_out}");
    writeln!(stdin, "c").unwrap();
    stdin.flush().unwrap();
    drop(stdin);

    let start_deadline = Instant::now() + Duration::from_secs(10);
    while !sync_started.exists() {
        assert!(
            Instant::now() < start_deadline,
            "stand-in sync never started"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // Port 7652 is genuinely open through the stand-in SSH tunnel while sync runs.
    assert!(
        std::net::TcpListener::bind(("127.0.0.1", reg_run::packages::REMOTE_PORT)).is_err(),
        "package listener port {} is not open during sync",
        reg_run::packages::REMOTE_PORT
    );

    // Dependent run p queues with `env_building` rather than ending `env_missing`.
    let waiting_p = server.submit("p", "main").1["id"].as_u64().unwrap();
    let wait_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (code, body) = server.agent_request("GET", &format!("/runs/{waiting_p}"), &[], "");
        assert_eq!(code, 200);
        let answer: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            answer["status"], "queued",
            "dependent run did not stay queued: {answer}"
        );
        if answer["wait_reason"]["kind"] == "env_building" {
            break;
        }
        assert!(
            Instant::now() < wait_deadline,
            "dependent run never reported env_building: {answer}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    // Unrelated project c must complete within 5s BEFORE the sync is released,
    // even with port 7652 open.
    let quick_id = server
        .api(
            "POST",
            "/runs",
            &serde_json::json!({ "project": "c", "ref": "main", "job": "quick" }).to_string(),
        )
        .1["id"]
        .as_u64()
        .unwrap();
    let quick_deadline = Instant::now() + Duration::from_secs(5);
    while server.status(quick_id) != "finished" {
        assert!(
            Instant::now() < quick_deadline,
            "unrelated run did not finish while sync and port {} were open (status={})",
            reg_run::packages::REMOTE_PORT,
            server.status(quick_id)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(server.status(waiting_p), "queued");

    // Release the sync: `packages` closes the listener, releases the slot, and exits 0.
    drop(sync_guard);
    let exit_deadline = Instant::now() + Duration::from_secs(10);
    let pkg_status = loop {
        if let Some(status) = pkg.0.as_mut().unwrap().try_wait().unwrap() {
            pkg.0 = None;
            break status;
        }
        assert!(
            Instant::now() < exit_deadline,
            "packages did not exit after sync release; output:\n{}",
            output.snapshot()
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    let tail = output.finish(Duration::from_secs(5));
    assert!(
        pkg_status.success(),
        "packages failed ({pkg_status}): {tail}"
    );
    assert_eq!(
        server.settle(waiting_p),
        ["queued", "running", "awaiting_review"]
    );
    assert_eq!(server.status(quick_id), "finished");
    drop(live_guard);
    assert_eq!(server.settle(live), ["queued", "running", "finished"]);
}
