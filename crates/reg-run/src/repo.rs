//! The projects' bare repositories (DESIGN.md, "Code in: git, never GitHub"): made
//! and configured by the runner, served by `git http-backend`, guarded by the
//! runner's own pre-receive hook. Hooks and config are the runner's, never
//! anything pushed. Runs keep their commit under a hidden ref, `refs/runs/<id>`.

use std::fmt::Write as _;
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

/// Whether git says `branch` does not exist: a ref that cannot be read, or a git
/// too old for `show-ref --exists` (2.43), is not missing.
#[must_use]
pub fn branch_missing(repo: &Path, branch: &str) -> bool {
    git(repo)
        .args(["show-ref", "--exists", &format!("refs/heads/{branch}")])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.code() == Some(2))
}

/// The repository's branch names.
///
/// # Errors
/// When git fails.
pub fn branches(repo: &Path) -> io::Result<Vec<String>> {
    let out = git(repo)
        .args([
            "for-each-ref",
            "--format=%(refname:lstrip=2)",
            "refs/heads/",
        ])
        .stderr(Stdio::null())
        .output()?;
    if !out.status.success() {
        return Err(io::Error::other("git for-each-ref failed"));
    }
    let text = String::from_utf8(out.stdout).map_err(io::Error::other)?;
    Ok(text.lines().map(str::to_owned).collect())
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

/// A git command's stdout, read up to `cap` bytes: the bytes, and whether there
/// was more (the command is then stopped).
///
/// # Errors
/// When git cannot start, or fails.
fn bounded(mut cmd: Command, cap: usize) -> io::Result<(Vec<u8>, bool)> {
    let mut child = cmd.stdout(Stdio::piped()).stderr(Stdio::null()).spawn()?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("no stdout"))?;
    let mut out = Vec::new();
    let limit = u64::try_from(cap).unwrap_or(u64::MAX).saturating_add(1);
    io::Read::read_to_end(&mut io::Read::take(stdout, limit), &mut out)?;
    if out.len() > cap {
        let _ = child.kill();
        let _ = child.wait();
        out.truncate(cap);
        return Ok((out, true));
    }
    if child.wait()?.success() {
        Ok((out, false))
    } else {
        Err(io::Error::other("git failed"))
    }
}

/// The diff from `base` (or from nothing: every file) to `commit`.
///
/// # Errors
/// When git fails: a page must not show a failed diff as an empty one.
pub fn diff(repo: &Path, base: Option<&str>, commit: &str) -> io::Result<Diff> {
    // Nothing is the empty tree, in the repository's own hash.
    let (empty_tree, _) = bounded(
        {
            let mut cmd = git(repo);
            cmd.args(["hash-object", "-t", "tree", "/dev/null"]);
            cmd
        },
        1024,
    )?;
    let empty_tree = String::from_utf8_lossy(&empty_tree).trim().to_owned();
    let mut cmd = git(repo);
    cmd.args(["diff", "--no-color", "--no-ext-diff"])
        .arg(base.unwrap_or(&empty_tree))
        .args([commit, "--"]);
    let (out, truncated) = bounded(cmd, MAX_DIFF_BYTES)?;
    Ok(Diff {
        text: String::from_utf8_lossy(&out).into_owned(),
        truncated,
    })
}

/// Appends the whole of `path` in `commit` to `diff`, under a heading, within the
/// diff's cap.
///
/// # Errors
/// When git fails.
pub fn append_file(repo: &Path, commit: &str, path: &str, diff: &mut Diff) -> io::Result<()> {
    let room = MAX_DIFF_BYTES.saturating_sub(diff.text.len());
    if diff.truncated || room == 0 {
        diff.truncated = true;
        return Ok(());
    }
    let mut cmd = git(repo);
    cmd.args(["cat-file", "blob", &format!("{commit}:{path}")]);
    let (out, truncated) = bounded(cmd, room)?;
    let _ = write!(
        diff.text,
        "\n=== {path}: runs now, left out by export-ignore before ===\n"
    );
    diff.text.push_str(&String::from_utf8_lossy(&out));
    diff.truncated |= truncated;
    Ok(())
}

/// The files of `commit` at or under `path`.
///
/// # Errors
/// When git fails.
pub fn files_under(repo: &Path, commit: &str, path: &str) -> io::Result<Vec<String>> {
    let mut cmd = git(repo);
    cmd.args(["ls-tree", "-r", "-z", "--name-only", commit, "--", path]);
    let (out, _) = bounded(cmd, usize::MAX >> 1)?;
    Ok(out
        .split(|&b| b == 0)
        .filter(|p| !p.is_empty())
        .map(|p| String::from_utf8_lossy(p).into_owned())
        .collect())
}

/// The paths of `commit` its own `.gitattributes` marks `export-ignore`, files
/// and folders (a folder leaves out its whole subtree): in the diff a human
/// approves, not in what runs.
///
/// # Errors
/// When git fails.
pub fn export_ignored(repo: &Path, commit: &str) -> io::Result<Vec<String>> {
    let mut list = git(repo);
    list.args(["ls-tree", "-r", "-t", "-z", commit]);
    let (tree, _) = bounded(list, usize::MAX >> 1)?;
    // A folder-only pattern (`dir/`) matches a tree only when asked as `dir/`,
    // as `git archive` does; a pattern without the slash matches both forms.
    let mut listed = Vec::new();
    for entry in tree.split(|&b| b == 0).filter(|e| !e.is_empty()) {
        let Some(tab) = entry.iter().position(|&b| b == b'\t') else {
            continue;
        };
        listed.extend_from_slice(&entry[tab + 1..]);
        if entry[..tab].split(|&b| b == b' ').nth(1) == Some(b"tree".as_slice()) {
            listed.push(b'/');
        }
        listed.push(0);
    }
    let mut check = git(repo)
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
        .spawn()?;
    let mut stdin = check
        .stdin
        .take()
        .ok_or_else(|| io::Error::other("no stdin"))?;
    let writer = std::thread::spawn(move || io::Write::write_all(&mut stdin, &listed));
    let out = check.wait_with_output()?;
    let _ = writer.join();
    if !out.status.success() {
        return Err(io::Error::other("git check-attr failed"));
    }
    // `-z` output: path, attribute, value, each NUL-terminated. A path under an
    // ignored folder is left out of the list: its folder stands for it.
    let mut ignored: Vec<String> = Vec::new();
    for f in out.stdout.split(|&b| b == 0).collect::<Vec<_>>().chunks(3) {
        if f.len() == 3 && f[2] == b"set" {
            let path = String::from_utf8_lossy(f[0])
                .trim_end_matches('/')
                .to_owned();
            if !ignored
                .iter()
                .any(|dir| path.starts_with(&format!("{dir}/")))
            {
                ignored.push(path);
            }
        }
    }
    Ok(ignored)
}

/// Whether `repo` holds `commit` as a commit, for a git dependency's pinned commit.
#[must_use]
pub fn has_commit(repo: &Path, commit: &str) -> bool {
    git(repo)
        .args(["cat-file", "-e", &format!("{commit}^{{commit}}")])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Makes a git dependency's bare repository if it is missing: a human pushes it,
/// an environment's sync fetches from it by path, by commit.
///
/// # Errors
/// When git fails.
pub fn init_dependency(store: &Store, name: &str) -> io::Result<()> {
    init(store, name)?;
    let mut cmd = git(&store.repo(name));
    // rv fetches a pinned commit by its id.
    cmd.args(["config", "uploadpack.allowReachableSHA1InWant", "true"]);
    ok(cmd)
}
