//! The projects' bare repositories (DESIGN.md, "Code in: git, never GitHub"): made
//! and configured by the runner, served by `git http-backend`, guarded by the
//! runner's own pre-receive hook. Hooks and config are the runner's, never
//! anything pushed. Runs keep their commit under a hidden ref, `refs/runs/<id>`.

use std::io::{self, BufRead as _};
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::{Command, ExitCode, Stdio};

use crate::store::Store;

/// The variable naming the socket's role for the hook.
pub const ROLE_VAR: &str = "REG_RUN_ROLE";
/// Where runs keep their commits, hidden from fetch and push.
const RUN_REFS: &str = "refs/runs";

fn git(repo: &Path) -> Command {
    let mut cmd = Command::new("git");
    cmd.arg("--git-dir").arg(repo).stdin(Stdio::null());
    cmd
}

fn ok(mut cmd: Command) -> io::Result<()> {
    let out = cmd.stdout(Stdio::null()).stderr(Stdio::piped()).output()?;
    if out.status.success() {
        Ok(())
    } else {
        Err(io::Error::other(format!(
            "git: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )))
    }
}

/// Writes the hooks folder: a pre-receive hook that runs `exe hook pre-receive`.
///
/// # Errors
/// When the hook cannot be written, or `exe`'s path cannot be quoted.
pub fn write_hooks(store: &Store, exe: &Path) -> io::Result<()> {
    let exe = exe
        .to_str()
        .filter(|s| !s.contains('\''))
        .ok_or_else(|| io::Error::other("the runner's path must be UTF-8 without a quote"))?;
    let hook = store.hooks().join("pre-receive");
    std::fs::write(&hook, format!("#!/bin/sh\nexec '{exe}' hook pre-receive\n"))?;
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o700))
}

/// Makes the project's bare repository if it is missing, and sets its config.
///
/// # Errors
/// When git fails.
pub fn init(store: &Store, project: &str) -> io::Result<()> {
    let repo = store.repo(project);
    if !repo.exists() {
        let mut cmd = Command::new("git");
        cmd.args(["init", "--bare", "--quiet", "--initial-branch=main"])
            .arg(&repo);
        ok(cmd)?;
    }
    let hooks = store.hooks();
    let hooks = hooks
        .to_str()
        .ok_or_else(|| io::Error::other("a UTF-8 state path"))?;
    for (key, value) in [
        // No REMOTE_USER: the runner authenticates, the hook authorizes.
        ("http.receivepack", "true"),
        ("core.hooksPath", hooks),
        ("transfer.hideRefs", RUN_REFS),
    ] {
        let mut cmd = git(&repo);
        cmd.args(["config", key, value]);
        ok(cmd)?;
    }
    Ok(())
}

/// The commit `refs/heads/<branch>` points at, or `None`.
#[must_use]
pub fn resolve(repo: &Path, branch: &str) -> Option<String> {
    let full = format!("refs/heads/{branch}");
    let valid = Command::new("git")
        .args(["check-ref-format", &full])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());
    if !valid {
        return None;
    }
    let out = git(repo)
        .args([
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("{full}^{{commit}}"),
        ])
        .stderr(Stdio::null())
        .output()
        .ok()?;
    let text = String::from_utf8(out.stdout).ok()?;
    out.status.success().then(|| text.trim().to_owned())
}

/// Keeps `commit` for run `id` under its hidden ref.
///
/// # Errors
/// When git fails.
pub fn keep(repo: &Path, id: u64, commit: &str) -> io::Result<()> {
    let mut cmd = git(repo);
    cmd.args(["update-ref", &format!("{RUN_REFS}/{id}"), commit]);
    ok(cmd)
}

/// The bytes of `path` in `commit`, or `None` if it has no such file.
#[must_use]
pub fn show(repo: &Path, commit: &str, path: &str) -> Option<Vec<u8>> {
    let out = git(repo)
        .args(["cat-file", "blob", &format!("{commit}:{path}")])
        .stderr(Stdio::null())
        .output()
        .ok()?;
    out.status.success().then_some(out.stdout)
}

/// `git archive` of `commit` unpacked into `dest`, which must exist and be empty.
/// It honours the commit's `export-ignore` attributes.
///
/// # Errors
/// When git or tar fails.
///
/// # Panics
/// Never: the archive's stdout is piped.
pub fn archive(repo: &Path, commit: &str, dest: &Path) -> io::Result<()> {
    let mut archive = git(repo)
        .args(["archive", "--format=tar", commit])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let tar = Command::new("tar")
        .arg("-x")
        .arg("-C")
        .arg(dest)
        .arg("-f")
        .arg("-")
        .stdin(archive.stdout.take().expect("piped"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()?;
    let archived = archive.wait()?;
    if archived.success() && tar.success() {
        Ok(())
    } else {
        Err(io::Error::other("git archive | tar failed"))
    }
}

/// `reg-run hook pre-receive`: an agent pushes only `refs/heads/agent/*`, a human
/// anywhere (hidden run refs refuse by git's own config). No role, no push: the
/// push did not come through the runner. Replies are fixed text.
pub fn pre_receive() -> ExitCode {
    let role = std::env::var(ROLE_VAR).unwrap_or_default();
    let refuse = |text: &str| {
        eprintln!("reg-run: {text}");
        ExitCode::from(1)
    };
    match role.as_str() {
        "human" => ExitCode::SUCCESS,
        "agent" => {
            for line in io::stdin().lock().lines() {
                let Ok(line) = line else {
                    return refuse("unreadable push");
                };
                let name = line.split(' ').nth(2).unwrap_or_default();
                let branch = name.strip_prefix("refs/heads/agent/").unwrap_or_default();
                if branch.is_empty() {
                    return refuse("agents push only to refs/heads/agent/*");
                }
            }
            ExitCode::SUCCESS
        }
        _ => refuse("pushes go through the runner"),
    }
}

/// The most of a diff a page shows.
const MAX_DIFF_BYTES: usize = 2 << 20;

/// A diff as text, cut at [`MAX_DIFF_BYTES`].
pub struct Diff {
    pub text: String,
    pub truncated: bool,
}

/// The diff from `base` (or from nothing: every file) to `commit`.
#[must_use]
pub fn diff(repo: &Path, base: Option<&str>, commit: &str) -> Diff {
    // Nothing is the empty tree, in the repository's own hash.
    let empty_tree = git(repo)
        .args(["hash-object", "-t", "tree", "/dev/null"])
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .unwrap_or_default();
    let from = base.unwrap_or(empty_tree.trim());
    let out = git(repo)
        .args(["diff", "--no-color", "--no-ext-diff", from, commit, "--"])
        .stderr(Stdio::null())
        .output()
        .map_or_else(|_| Vec::new(), |o| o.stdout);
    let truncated = out.len() > MAX_DIFF_BYTES;
    let shown = &out[..out.len().min(MAX_DIFF_BYTES)];
    Diff {
        text: String::from_utf8_lossy(shown).into_owned(),
        truncated,
    }
}

/// The paths of `commit` its own `.gitattributes` marks `export-ignore`: in the
/// diff a human approves, not in what runs.
///
/// # Panics
/// Never: the check's stdin is piped.
#[must_use]
pub fn export_ignored(repo: &Path, commit: &str) -> Vec<String> {
    let Ok(listed) = git(repo)
        .args(["ls-tree", "-r", "-z", "--name-only", commit])
        .stderr(Stdio::null())
        .output()
    else {
        return Vec::new();
    };
    let Ok(mut check) = git(repo)
        .args([
            "check-attr",
            "-z",
            "--stdin",
            &format!("--source={commit}"),
            "export-ignore",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
    else {
        return Vec::new();
    };
    let mut stdin = check.stdin.take().expect("piped");
    let writer = std::thread::spawn(move || {
        let _ = std::io::Write::write_all(&mut stdin, &listed.stdout);
    });
    let out = check
        .wait_with_output()
        .map_or_else(|_| Vec::new(), |o| o.stdout);
    let _ = writer.join();
    // `-z` output: path, attribute, value, each NUL-terminated.
    let fields: Vec<&[u8]> = out.split(|&b| b == 0).collect();
    fields
        .chunks(3)
        .filter(|f| f.len() == 3 && f[2] == b"set")
        .map(|f| String::from_utf8_lossy(f[0]).into_owned())
        .collect()
}
