//! The config folder (DESIGN.md, "The config folder"): where reg-run looks, and the
//! server commands' check against the running runner's config.

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::process::{Command, Output};
use std::time::{Duration, Instant};

use crate::harness::Server;
use crate::support::gate;

fn reg_run(args: &[&str], env: &[(&str, Option<&str>)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_reg-run"));
    cmd.args(args)
        .env_remove("REG_RUN_CONFIG")
        .env_remove("XDG_CONFIG_HOME");
    for (name, value) in env {
        match value {
            Some(v) => cmd.env(name, v),
            None => cmd.env_remove(name),
        };
    }
    cmd.output().unwrap()
}

/// `XDG_CONFIG_HOME` → the folder, from the XDG spec: used when absolute; unset,
/// empty or relative falls back to `~/.config`. Fails if an empty or relative value
/// is taken, which would put the token and ssh's socket in whatever folder reg-run
/// runs from, an agent's project folder included. A folder that is not a plain path
/// (whitespace, a glob character, one part) is refused and one with `//`, `.` or `..`
/// is printed normalized, since the deny rules name it literally; fails if either is
/// printed as given.
#[test]
fn config_dir_follows_an_absolute_xdg_config_home() {
    for xdg in ["/x/my conf", "/x/conf*", "/"] {
        let out = reg_run(
            &["config-dir"],
            &[("HOME", Some("/h")), ("XDG_CONFIG_HOME", Some(xdg))],
        );
        assert_eq!(
            (out.status.code(), out.stdout.len()),
            (Some(1), 0),
            "{xdg:?}: {out:?}"
        );
    }
    for (xdg, expected) in [
        (None, "/h/.config/reg-run"),
        (Some(""), "/h/.config/reg-run"),
        (Some("rel/conf"), "/h/.config/reg-run"),
        (Some("/x/conf"), "/x/conf/reg-run"),
        (Some("/x/conf///"), "/x/conf/reg-run"),
        (Some("/x/./a/../conf"), "/x/conf/reg-run"),
    ] {
        let out = reg_run(
            &["config-dir"],
            &[("HOME", Some("/h")), ("XDG_CONFIG_HOME", xdg)],
        );
        assert!(out.status.success(), "{xdg:?}: {out:?}");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            format!("{expected}\n"),
            "{xdg:?}"
        );
    }
}

/// With a runner running, a server command whose config comes from its environment
/// and is not a runner's is refused, naming both paths; the runner's own config
/// passes. The other config is a valid one, so only the check can refuse it. Linux
/// only: the runners are read from `/proc`. Fails if the check is dropped, which lets
/// `gate pin` or `token` act on a state folder no runner reads.
#[cfg(target_os = "linux")]
#[test]
fn a_server_command_on_another_config_than_the_runner_is_refused() {
    let _seen = crate::harness::seen_runner();
    let mut server = Server::start();
    server.kill();
    server.run_seen();
    let own = std::fs::canonicalize(&server.config).unwrap();
    let out = reg_run(&["gate"], &[("REG_RUN_CONFIG", own.to_str())]);
    assert!(out.status.success(), "{out:?}");
    let other = server.root.join("other.toml");
    std::fs::copy(&server.config, &other).unwrap();
    let other = std::fs::canonicalize(&other).unwrap();
    let out = reg_run(&["gate"], &[("REG_RUN_CONFIG", other.to_str())]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let (own, other) = (own.to_str().unwrap(), other.to_str().unwrap());
    assert!(stderr.contains(other) && stderr.contains(own), "{stderr}");
}

/// `reg-run gate` says whether the running runner checks exports with the pinned
/// gate, the line `update` waits for before it reports a gate live. Fails if it is
/// answered from the pin on disk, which a refused reload leaves unused.
#[test]
fn gate_says_whether_the_runner_runs_the_pin() {
    let server = Server::start();
    // The same gate as another binary.
    let next = server.root.join("next-gate");
    let script = format!("#!/bin/sh\nexec '{}' \"$@\"\n", gate().bin.display());
    fs::write(&next, &script).unwrap();
    fs::set_permissions(&next, fs::Permissions::from_mode(0o755)).unwrap();
    let run = |args: &[&str]| {
        let config = server.config.to_str().unwrap();
        let out = reg_run(&[&["gate", "--config", config], args].concat(), &[]);
        assert!(out.status.success(), "{out:?}");
        String::from_utf8(out.stdout).unwrap()
    };
    let runner = || run(&[]).lines().last().unwrap().to_owned();
    run(&["pin", next.to_str().unwrap()]);
    assert_eq!(
        runner(),
        format!(
            "runner: runs gate {} (sha256 {}), not this one",
            gate().version,
            reg_core::sha256_hex(fs::read(&gate().bin).unwrap()),
        )
    );
    server.reload();
    let deadline = Instant::now() + Duration::from_secs(10);
    while runner() != "runner: runs this gate" {
        assert!(Instant::now() < deadline, "{}", runner());
        std::thread::sleep(Duration::from_millis(50));
    }
}
