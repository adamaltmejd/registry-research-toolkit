//! `reg-mock` and `reg-run` (whose manifest names this file as its build script) ship
//! in the toolkit release, whose version lives only in `crates/reg-meta/Cargo.toml`:
//! `0.0.0-dev` on main, set to the release's version in the release job's tree
//! (`scripts/set-version.sh`). Read it from there so `--version` names the release the
//! binary was built in.

fn main() {
    let manifest = "../reg-meta/Cargo.toml";
    println!("cargo:rerun-if-changed={manifest}");
    let text = std::fs::read_to_string(manifest).expect("crates/reg-meta/Cargo.toml is readable");
    let version = text
        .lines()
        .find_map(|l| l.strip_prefix("version = \""))
        .and_then(|l| l.strip_suffix('"'))
        .expect("crates/reg-meta/Cargo.toml has a `version = \"…\"` line");
    println!("cargo:rustc-env=REG_META_VERSION={version}");

    // `--version` of a dev build also names its commit, so two test builds can be told
    // apart. Joined by a `.`: `reg-run update` reads no `+` in a version.
    let mut shown = version.to_owned();
    if version == "0.0.0-dev"
        && let Some(commit) = git(&["rev-parse", "--short=8", "HEAD"])
        && let Some(log) = git(&[
            "rev-parse",
            "--path-format=absolute",
            "--git-path",
            "logs/HEAD",
        ])
    {
        println!("cargo:rerun-if-changed={log}");
        shown = format!("{version}.{commit}");
    }
    println!("cargo:rustc-env=REG_SHOWN_VERSION={shown}");
}

fn git(args: &[&str]) -> Option<String> {
    let out = std::process::Command::new("git").args(args).output().ok()?;
    let text = String::from_utf8(out.stdout).ok()?;
    out.status.success().then(|| text.trim().to_owned())
}
