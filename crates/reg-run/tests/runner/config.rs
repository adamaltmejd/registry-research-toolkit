//! The config folder (DESIGN.md, "The config folder"): where reg-run looks, and the
//! server commands' check against the running runner's config.

use std::process::{Command, Output};

use crate::harness::Server;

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
/// runs from, an agent's project folder included.
#[test]
fn config_dir_follows_an_absolute_xdg_config_home() {
    for (xdg, expected) in [
        (None, "/h/.config/reg-run"),
        (Some(""), "/h/.config/reg-run"),
        (Some("rel/conf"), "/h/.config/reg-run"),
        (Some("/x/conf"), "/x/conf/reg-run"),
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
/// passes. Fails if the check is dropped, which lets `gate pin` or `token` act on a
/// state folder no runner reads.
#[test]
fn a_server_command_on_another_config_than_the_runner_is_refused() {
    let server = Server::start();
    let own = server.config.to_str().unwrap();
    let out = reg_run(&["gate"], &[("REG_RUN_CONFIG", Some(own))]);
    assert!(out.status.success(), "{out:?}");
    let other = server.root.join("other.toml");
    let other = other.to_str().unwrap();
    let out = reg_run(&["gate"], &[("REG_RUN_CONFIG", Some(other))]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(stderr.contains(other) && stderr.contains(own), "{stderr}");
}
