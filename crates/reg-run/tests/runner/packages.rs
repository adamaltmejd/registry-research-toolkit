//! Environments (DESIGN.md, "Projects declare environment and jobs" and "Package
//! installs"): a run whose commit has no built environment is `env_missing`; a
//! sync, while the queue is held, builds it with each git dependency read from the
//! runner's own repository; the job then gets the library.

use std::fs;

use crate::harness::Server;
use crate::support::{Job, git, project, scratch};

/// The project's environment: a stand-in sync that reaches its git dependency
/// by the dependency's URL (which only the per-command `insteadOf` maps to the
/// runner's repository; the proxy it is given leads nowhere) and writes the
/// library.
const ENVIRONMENT: &str = r#"
[projects.p.environment]
toolchain = "test 1"
sync = ["sh", "-c", "git ls-remote https://packages.invalid/dep main | grep -q refs/heads/main && mkdir lib && touch lib/ready"]
library_var = "TEST_LIB"
library = "lib"
hosts = ["packages.invalid"]

[git_dependencies.dep]
url = "https://packages.invalid/dep"
"#;

/// Fails if a run starts without its environment, if a sync runs without the
/// queue held, if a git dependency is not read from the runner's repository, if
/// the job does not get the built library, or if a changed lockfile reuses the
/// old environment.
#[test]
fn a_run_needs_its_environment_built() {
    let server = Server::start_full(30, ENVIRONMENT);
    // The dependency, pushed by a human.
    let dep = scratch().join("dep");
    fs::create_dir_all(&dep).unwrap();
    fs::write(dep.join("DESCRIPTION"), "Package: dep\n").unwrap();
    git(&dep, &["init", "-q", "-b", "main"]);
    git(&dep, &["add", "."]);
    git(&dep, &["commit", "-q", "-m", "dep"]);
    let header = format!("http.extraHeader=Authorization: Bearer {}", server.token);
    let url = format!("{}/git/dep.git", server.git_url);
    git(&dep, &["-c", &header, "push", "-q", &url, "main"]);
    let dir = server.root.join("project");
    project(
        &dir,
        &Job {
            run: r#"test -f "$TEST_LIB/ready" || exit 3; cp fixture/*.parquet "$REGMETA_OUTPUT"/"#,
            lockfile: Some("dep 1.0\n"),
            ..Job::default()
        },
    );
    server.push(&dir, "main");
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(id), ["env_missing"]);
    let sync = serde_json::json!({ "ref": "main", "proxy": "http://127.0.0.1:9" }).to_string();
    let (code, answer) = server.api("POST", "/projects/p/environment", &sync);
    assert_eq!((code, answer["error"].as_str()), (409, Some("not_held")));
    assert_eq!(server.api("POST", "/hold", "").1["idle"], true);
    let (code, answer) = server.api("POST", "/projects/p/environment", &sync);
    assert_eq!(code, 200, "{answer}");
    let id = server.submit("p", "main").1["id"].as_u64().unwrap();
    assert_eq!(server.settle(id), ["queued", "running", "awaiting_review"]);
    fs::write(dir.join("lock.txt"), "dep 1.1\n").unwrap();
    git(&dir, &["commit", "-q", "-am", "dep 1.1"]);
    server.push(&dir, "HEAD:refs/heads/newer");
    let (_, info) = server.api("GET", "/projects/p/environment?ref=newer", "");
    assert_eq!(info["ready"], false);
    assert_eq!(info["previous"], "dep 1.0\n");
    assert_eq!(info["lockfile"], "dep 1.1\n");
}
