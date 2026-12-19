//! The human socket's credentials (DESIGN.md, "Humans" and "Sessions"): a laptop
//! session's human and git tokens, a browser session from a one-time code, and what
//! ends them.

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::process::Command;

use crate::harness::{LAPTOP, Server, basic, browser_host};
use crate::support::{Job, project, scratch};

/// The guard, each refusal beside its allowed twin: no credential is 401; a browser
/// cookie with a foreign Origin is 403 and with its own passes; a cookie write without
/// an Origin is 403. A decision takes the browser session only: the human token is
/// `403 browser_session_required` where the cookie gets through (to `unknown_run`).
/// The git token pushes through `reg-run remote`'s helper and reaches nothing else
/// (`403 git_only` on a page); the human token on `/git/*` is 401 with
/// `WWW-Authenticate`, so git asks its helper. A login code logs in once. Fails if a
/// guard is dropped, if the CLI token can decide, if the git token reaches a page or
/// the human token git, if the helper stops giving the git token, or if a code works
/// twice.
#[test]
fn each_credential_reaches_its_own_routes_only() {
    let server = Server::start();
    let page = |headers: &[&str]| server.request("GET", "/", headers, "").0;
    assert_eq!(page(&[]), 401);
    let host = browser_host();
    let own = format!("Origin: http://{}", reg_run::serve::BROWSER_HOST);
    assert_eq!(
        page(&[&host, &server.cookie, "Origin: http://example.org"]),
        403
    );
    assert_eq!(page(&[&host, &server.cookie, &own]), 200);
    let cancel = |headers: &[&str]| server.request("POST", "/runs/1/cancel", headers, "");
    assert_eq!(cancel(&[&host, &server.cookie]).0, 403);
    // A decision: refused to the human token, passed to the browser session.
    let bearer = format!("Authorization: Bearer {}", server.token);
    assert_eq!(
        server.request("POST", "/runs/1/note", &[&bearer], ""),
        (403, r#"{"error":"browser_session_required"}"#.to_owned())
    );
    assert_eq!(
        server.decide("/runs/1/note", "").1,
        r#"{"error":"unknown_run"}"#
    );
    // The git token: a page refuses it, git takes it from `reg-run credential`.
    let git_basic = format!("Authorization: Basic {}", basic(&server.git));
    assert_eq!(
        server.request("GET", "/", &[&git_basic], ""),
        (403, r#"{"error":"git_only"}"#.to_owned())
    );
    let refs = "/git/p.git/info/refs?service=git-upload-pack";
    assert_eq!(server.request("GET", refs, &[&bearer], "").0, 401);
    assert_eq!(server.request("GET", refs, &[&git_basic], "").0, 200);
    // The laptop's files, as `connect` keeps them, in a HOME of the test's own.
    let home = scratch();
    let laptop = home.join(".config/reg-run");
    fs::create_dir_all(&laptop).unwrap();
    fs::set_permissions(&laptop, fs::Permissions::from_mode(0o700)).unwrap();
    let tokens =
        serde_json::json!({ "session": server.session, "human": server.token, "git": server.git });
    fs::write(laptop.join("srv.token"), tokens.to_string()).unwrap();
    fs::write(laptop.join("srv.url"), &server.git_url).unwrap();
    // `connect`'s ready lock, held for the case as a running `connect` holds it: the
    // helper answers only then.
    let ready = fs::File::create(laptop.join("srv.ready")).unwrap();
    ready.try_lock().unwrap();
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
    // A code logs one browser in, once.
    let auth = format!("Authorization: Bearer {}", server.token);
    let (_, code) = server.request("POST", "/login/code", &[&auth], "");
    let code: serde_json::Value = serde_json::from_str(&code).unwrap();
    let code = code["code"].as_str().unwrap();
    assert!(matches!(server.login_with(code), (200, Some(_))));
    assert_eq!(
        server.login_with(code),
        (401, None),
        "a code logged in twice"
    );
}

/// A new session for a laptop ends that laptop's older one, its browser sessions
/// with it, and leaves another laptop's; `reg-run session revoke --all` ends every
/// one. Fails if a new `connect` leaves the crashed one's tokens alive, ends another
/// laptop's, if a browser outlives its session, or if revoke misses one.
#[test]
fn a_new_session_ends_the_laptops_older_one_and_revoke_ends_all() {
    let server = Server::start();
    let other = server.mint("fedcba9876543210fedcba9876543210");
    let runs = |token: &str| {
        let auth = format!("Authorization: Bearer {token}");
        server.request("GET", "/runs", &[&auth], "").0
    };
    let browser = |cookie: &str| {
        let host = browser_host();
        server.request("GET", "/", &[&host, cookie], "").0
    };
    let newer = server.mint(LAPTOP);
    let newer = newer["human"].as_str().unwrap();
    assert_eq!(runs(&server.token), 401, "the older session lives on");
    assert_eq!(browser(&server.cookie), 401, "its browser lives on");
    assert_eq!(runs(newer), 200);
    let other = other["human"].as_str().unwrap();
    assert_eq!(runs(other), 200, "another laptop's session ended");
    let revoke = Command::new(env!("CARGO_BIN_EXE_reg-run"))
        .args(["session", "--config"])
        .arg(&server.config)
        .args(["revoke", "--all"])
        .output()
        .unwrap();
    assert!(revoke.status.success(), "{revoke:?}");
    assert_eq!((runs(newer), runs(other)), (401, 401));
}
