//! The account's running `reg-run serve` processes and the config each reads, from
//! `/proc` (DESIGN.md, "The config folder"). A Linux server has them; a laptop has no
//! `/proc` and so no runner.

use std::ffi::{OsStr, OsString};
use std::fs;
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};

use crate::config;

/// A running `reg-run serve` of this account.
pub struct Runner {
    pub pid: String,
    /// The absolute config path it reads, or why it cannot be told.
    pub config: Result<PathBuf, String>,
}

/// The config a runner reads, from its arguments (`reg-run serve [--config FILE]`),
/// its environment and its working folder, by the rule this process uses
/// ([`config::path_in`]); a relative path is taken against `cwd`. `None` when the
/// arguments are not a runner's.
pub fn config_of(
    args: &[&OsStr],
    env: &dyn Fn(&str) -> Option<OsString>,
    cwd: Option<&Path>,
) -> Option<Result<PathBuf, String>> {
    let [program, serve, rest @ ..] = args else {
        return None;
    };
    let name = program.as_bytes().rsplit(|&b| b == b'/').next();
    if name != Some(b"reg-run".as_slice()) || *serve != "serve" {
        return None;
    }
    let flag = match rest {
        [flag, file, ..] if *flag == "--config" => Some(PathBuf::from(file)),
        _ => None,
    };
    let path = config::path_in(
        flag,
        env("REG_RUN_CONFIG").as_deref(),
        env("XDG_CONFIG_HOME").as_deref(),
        env("HOME").as_deref(),
    );
    Some(path.and_then(|p| match cwd {
        _ if p.is_absolute() => Ok(p),
        Some(cwd) => Ok(cwd.join(p)),
        None => Err(format!(
            "its config {} is relative and its working folder cannot be read",
            p.display()
        )),
    }))
}

/// This account's runners, read from `/proc`.
#[must_use]
pub fn running() -> Vec<Runner> {
    let me = nix::unistd::getuid().as_raw();
    let mut found = Vec::new();
    for entry in fs::read_dir("/proc").into_iter().flatten().flatten() {
        let dir = entry.path();
        if fs::metadata(&dir).map_or(true, |m| m.uid() != me) {
            continue;
        }
        let Ok(cmdline) = fs::read(dir.join("cmdline")) else {
            continue;
        };
        let args: Vec<&OsStr> = nul_split(&cmdline).collect();
        let environ = fs::read(dir.join("environ"));
        let env = |name: &str| {
            let environ = environ.as_ref().ok()?;
            nul_split(environ).find_map(|kv| {
                let rest = kv.as_bytes().strip_prefix(name.as_bytes())?;
                rest.strip_prefix(b"=")
                    .map(|v| OsStr::from_bytes(v).to_owned())
            })
        };
        let cwd = fs::read_link(dir.join("cwd")).ok();
        if let Some(config) = config_of(&args, &env, cwd.as_deref()) {
            let config = match &environ {
                Ok(_) => config,
                Err(e) => Err(format!("its environment cannot be read: {e}")),
            };
            found.push(Runner {
                pid: entry.file_name().to_string_lossy().into_owned(),
                config,
            });
        }
    }
    found
}

fn nul_split(bytes: &[u8]) -> impl Iterator<Item = &OsStr> {
    bytes
        .split(|&b| b == 0)
        .filter(|a| !a.is_empty())
        .map(OsStr::from_bytes)
}

/// A server command's check before it reads `config`: when this account runs a
/// runner, the config must be one a runner reads, compared absolute and canonical. An
/// ssh command, a systemd unit and an interactive shell can see different
/// environments, and a `gate pin` or `token` from another config than the runner's
/// would act on a state the runner never reads. No runner: no check.
///
/// # Errors
///
/// A difference, with both paths and the fix.
pub fn check(config: &Path) -> Result<(), String> {
    let runners = running();
    if runners.is_empty() {
        return Ok(());
    }
    let own = canonical(config);
    if runners
        .iter()
        .any(|r| r.config.as_deref().is_ok_and(|p| canonical(p) == own))
    {
        return Ok(());
    }
    let theirs: Vec<String> = runners
        .iter()
        .map(|r| match &r.config {
            Ok(p) => format!("{} (pid {})", canonical(p).display(), r.pid),
            Err(e) => format!("a config that cannot be told (pid {}: {e})", r.pid),
        })
        .collect();
    Err(format!(
        "this command reads the config {}, but the running reg-run serve reads {}: pass \
         `--config <path>`, or set REG_RUN_CONFIG or XDG_CONFIG_HOME the same for the runner's \
         unit, ssh commands and your shell",
        own.display(),
        theirs.join(", ")
    ))
}

/// `path` absolute, with its links resolved when it exists.
fn canonical(path: &Path) -> PathBuf {
    fs::canonicalize(path)
        .or_else(|_| std::path::absolute(path))
        .unwrap_or_else(|_| path.to_owned())
}
