//! `reg-run local` cases (`local.toml`): a job → the status the server would give.

use std::fs;
use std::path::Path;
use std::process::Command;

use serde::Deserialize;

use crate::support::{Job, gate, project, scratch};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Cases {
    case: Vec<Case>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    name: String,
    #[allow(dead_code)]
    fails_if: String,
    run: String,
    validate: Option<String>,
    timeout: Option<String>,
    schema_sha256: Option<String>,
    lockfile: Option<String>,
    expect: String,
}

/// `reg-run local main <flags>` in the project, with the gate found in `bin_dir`: its
/// exit status, last stdout line and stderr.
fn local(dir: &Path, bin_dir: &Path, flags: &[&str]) -> (Option<i32>, String, String) {
    let bin_dir = bin_dir.to_owned();
    let path = std::env::join_paths(std::iter::once(bin_dir).chain(std::env::split_paths(
        &std::env::var_os("PATH").unwrap_or_default(),
    )))
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_reg-run"))
        .args(["local", "main"])
        .args(flags)
        .current_dir(dir)
        .env("PATH", path)
        // A caller's own job variables never reaches a step: this run stays mock.
        .env("REG_MODE", "real")
        // Nor does any other caller variable, or the caller's HOME.
        .env("R_LIBS", "/caller-r-libs")
        .env("HOME", "/caller-home")
        .output()
        .expect("reg-run");
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    // The kept gate folder is the mock run's; this test has no use for it.
    if let Some(kept) = stderr.lines().find_map(|l| l.strip_prefix("gate folder: ")) {
        let _ = fs::remove_dir_all(Path::new(kept).parent().expect("the run's scratch"));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let last = stdout.lines().last().unwrap_or_default().to_owned();
    (out.status.code(), last, stderr)
}

#[test]
fn local_runs_give_the_server_status() {
    let cases: Cases = toml::from_str(
        &fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/runner/local.toml"))
            .unwrap(),
    )
    .unwrap();
    let root = scratch();
    let failures: Vec<String> = std::thread::scope(|s| {
        let handles: Vec<_> = cases
            .case
            .iter()
            .map(|case| {
                let dir = root.join(&case.name);
                s.spawn(move || {
                    project(
                        &dir,
                        &Job {
                            run: &case.run,
                            validate: case.validate.as_deref().unwrap_or("echo main"),
                            timeout: case.timeout.as_deref().unwrap_or("1m"),
                            schema_sha256: case.schema_sha256.as_deref(),
                            lockfile: case.lockfile.as_deref(),
                        },
                    );
                    let (code, status, stderr) = local(&dir, gate().bin.parent().unwrap(), &[]);
                    let want_code = if case.expect == "awaiting_review" {
                        0
                    } else {
                        10
                    };
                    (status != case.expect || code != Some(want_code)).then(|| {
                        format!(
                            "{}: got {status:?} (exit {code:?}), want {:?}\n{stderr}",
                            case.name, case.expect
                        )
                    })
                })
            })
            .collect();
        handles
            .into_iter()
            .filter_map(|h| h.join().unwrap())
            .collect()
    });
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    let _ = fs::remove_dir_all(&root);
}

/// A gate older than `check-config` answers it with a usage error (exit 2): the
/// run stops before the job and names the gate to update. Fails if `reg-run local`
/// skips the config check, runs it after the job, or reads exit 2 as a pass.
#[test]
fn stale_gate_stops_before_the_job() {
    use std::os::unix::fs::PermissionsExt as _;
    let root = scratch();
    let ran = root.join("job-ran");
    let dir = root.join("project");
    project(
        &dir,
        &Job {
            run: &format!("touch {}", ran.display()),
            ..Job::default()
        },
    );
    let bin = root.join("bin");
    fs::create_dir(&bin).unwrap();
    let stub = bin.join("reg-export-gate");
    fs::write(&stub, "#!/bin/sh\necho usage >&2\nexit 2\n").unwrap();
    fs::set_permissions(&stub, fs::Permissions::from_mode(0o755)).unwrap();
    let (code, _, stderr) = local(&dir, &bin, &[]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains(&stub.display().to_string()), "{stderr}");
    assert!(!ran.exists(), "the job ran");
    let _ = fs::remove_dir_all(&root);
}

/// Fails if `--keep-cache` does not hand the next such run the cache the last one
/// left, if a run without it sees that cache, or if the kept cache can be committed
/// (and so reach the server) where the project's `.gitignore` does not cover it.
#[test]
fn kept_cache_is_opt_in_and_never_committed() {
    let root = scratch();
    let dir = root.join("project");
    project(
        &dir,
        &Job {
            run: r#"test -e "$REG_CACHE/built" || { touch "$REG_CACHE/built"; exit 3; }
cp fixture/*.parquet "$REG_EXPORT"/"#,
            ..Job::default()
        },
    );
    fs::write(dir.join(".gitignore"), "ignored.txt\n").unwrap();
    let bin = gate().bin.parent().unwrap();
    let status = |flags: &[&str]| local(&dir, bin, flags).1;
    assert_eq!(status(&["--keep-cache"]), "code_error");
    assert_eq!(status(&["--keep-cache"]), "awaiting_review");
    assert_eq!(status(&[]), "code_error");
    let committable = Command::new("git")
        .args(["ls-files", "--others", "--exclude-standard"])
        .arg(".regkit/mock-cache")
        .current_dir(&dir)
        .output()
        .expect("git");
    assert!(committable.status.success());
    assert_eq!(String::from_utf8_lossy(&committable.stdout), "");
    let _ = fs::remove_dir_all(&root);
}
