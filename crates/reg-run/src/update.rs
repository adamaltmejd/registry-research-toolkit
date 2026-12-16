//! `reg-run update <server>` (DESIGN.md, "Updating the server"), on the laptop, by a
//! human: the server's `reg-run` and the release's gate moved to the latest release,
//! over reg-run's ssh connection. Exempt from the runner protocol: it reads the
//! server with shell commands alone, so it updates a server of any release.
//!
//! It reads both sides, downloads and checks the release's binaries with `gh`
//! (`SHA256SUMS` and the build attestation), asks once, copies them to
//! `~/.local/lib/regkit/<version>/`, switches `~/.local/bin/reg-run` to the new one
//! with a rename and restarts the `systemd --user` unit. It never edits the server
//! config: a new gate is printed as `[gate]` lines for the human to apply, since a
//! reload changes disclosure behaviour. It prints the rollback command.

use std::fs;
use std::io::{IsTerminal as _, Write as _};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::Ordering;

use tokio::signal::unix::SignalKind;

use crate::signal;
use crate::ssh::{Connection, Failure};

/// The toolkit's repository: its latest release is what `update` installs.
const REPO: &str = "adamaltmejd/registry-research-toolkit";
/// The binary the unit runs, and the folder each release's binaries go in, under
/// the server account's home.
const BIN: &str = ".local/bin/reg-run";
const LIB: &str = ".local/lib/regkit";
/// The `systemd --user` unit (DESIGN.md, "Hosting on the trial server").
const UNIT: &str = "reg-run";

/// The latest release, as `gh` gives it.
struct Release {
    tag: String,
    version: String,
    assets: Vec<String>,
}

/// The server, as `update` reads it before changing anything.
struct Side {
    home: String,
    target: &'static str,
    /// The release `~/.local/bin/reg-run --version` names.
    version: String,
    /// Where `~/.local/bin/reg-run` points now; `None` when it is the binary itself.
    link: Option<String>,
    /// Whether the `systemd --user` unit is there.
    unit: bool,
    config: String,
    gate: Gate,
}

/// The server config's `[gate]`.
#[derive(PartialEq, Eq)]
struct Gate {
    binary: String,
    sha256: String,
    version: String,
}

impl Gate {
    fn lines(&self) -> String {
        format!(
            "[gate]\nbinary = \"{}\"\nsha256 = \"{}\"\nversion = \"{}\"",
            self.binary, self.sha256, self.version
        )
    }
}

/// A word safe in a path and a shell command unquoted: a release, a version, a
/// target.
fn plain(word: &str) -> bool {
    !word.is_empty()
        && word
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

/// `text` as one single-quoted shell word.
fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', r"'\''"))
}

/// `script` run by `sh` on the server: ssh hands the remote shell one command line.
fn remote(c: &Connection, script: &str, stopped: &dyn Fn() -> bool) -> Result<String, String> {
    c.run(&[&format!("sh -c {}", quote(script))], stopped)
        .map_err(|f| f.text().to_owned())
}

fn gh(args: &[&str]) -> Result<String, String> {
    let out = Command::new("gh")
        .args(args)
        .output()
        .map_err(|e| format!("gh: {e}: update needs the GitHub CLI (https://cli.github.com)"))?;
    if !out.status.success() {
        return Err(format!(
            "gh {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn latest() -> Result<Release, String> {
    let text = gh(&[
        "release",
        "view",
        "--repo",
        REPO,
        "--json",
        "tagName,assets",
    ])?;
    let json: serde_json::Value =
        serde_json::from_str(&text).map_err(|e| format!("gh release view: {e}"))?;
    let tag = json["tagName"].as_str().unwrap_or_default().to_owned();
    let version = tag.strip_prefix('v').unwrap_or_default().to_owned();
    if !plain(&version) {
        return Err(format!("the latest release's tag is not vX.Y.Z: {tag:?}"));
    }
    let assets = json["assets"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|a| a["name"].as_str().map(str::to_owned))
        .collect();
    Ok(Release {
        tag,
        version,
        assets,
    })
}

/// The target a server's `uname -sm` runs: the Linux ones the release ships
/// `reg-run` for.
fn target(uname: &str) -> Option<&'static str> {
    match uname.trim() {
        "Linux x86_64" => Some("x86_64-unknown-linux-gnu"),
        "Linux aarch64" => Some("aarch64-unknown-linux-gnu"),
        _ => None,
    }
}

/// The value after `key=` on a line of `output`.
fn field<'a>(output: &'a str, key: &str) -> Option<&'a str> {
    output
        .lines()
        .find_map(|l| l.strip_prefix(key)?.strip_prefix('='))
}

/// The command line of a unit's `ExecStart`, as `systemctl show` prints it:
/// `{ path=… ; argv[]=<words> ; … }`.
fn exec_argv(exec_start: &str) -> Vec<&str> {
    exec_start
        .split_once("argv[]=")
        .map_or("", |(_, rest)| rest.split(" ;").next().unwrap_or_default())
        .split_whitespace()
        .collect()
}

const READ: &str = r#"uname -sm
echo "home=$HOME"
echo "config_env=${REG_RUN_CONFIG:-}"
b="$HOME/.local/bin/reg-run"
if [ -x "$b" ]; then echo "version=$("$b" --version)"; fi
if [ -L "$b" ]; then echo "link=$(readlink "$b")"; fi
if command -v systemctl >/dev/null 2>&1; then
  systemctl --user show -p LoadState -p KillMode -p ExecStart -p Environment reg-run 2>/dev/null || true
fi"#;

/// Reads the server: its target, its `reg-run`, the unit and the config `serve`
/// reads (the unit's `--config`, else its `REG_RUN_CONFIG`, else the default; with
/// no unit, the account's `REG_RUN_CONFIG`). Stops before anything changes when a
/// restart would kill running jobs.
fn read(c: &Connection, server: &str, stopped: &dyn Fn() -> bool) -> Result<Side, String> {
    let out = remote(c, READ, stopped)?;
    let uname = out.lines().next().unwrap_or_default();
    let target = target(uname).ok_or_else(|| {
        format!("{server} is {uname:?}: update installs reg-run on Linux x86_64 or aarch64")
    })?;
    let home = field(&out, "home").unwrap_or_default().to_owned();
    if !home.starts_with('/') {
        return Err(format!("{server} gave no home folder"));
    }
    let version = field(&out, "version")
        .and_then(|v| v.strip_prefix("reg-run "))
        .filter(|v| plain(v))
        .ok_or_else(|| {
            format!(
                "{server} has no reg-run at ~/{BIN}: update replaces the reg-run installed there"
            )
        })?
        .to_owned();
    let link = field(&out, "link").map(str::to_owned);
    let unit = field(&out, "LoadState") == Some("loaded");
    let config = if unit {
        let argv = exec_argv(field(&out, "ExecStart").unwrap_or_default());
        let bin = format!("{home}/{BIN}");
        if argv.first() != Some(&bin.as_str()) {
            return Err(format!(
                "the {UNIT} unit on {server} runs {:?}, not {bin}: update switches only {bin}",
                argv.first().unwrap_or(&"nothing")
            ));
        }
        let kill_mode = field(&out, "KillMode").unwrap_or_default();
        if kill_mode != "process" {
            return Err(format!(
                "the {UNIT} unit on {server} has KillMode={kill_mode}: a restart would kill \
                 the running jobs. Set KillMode=process in its [Service] section \
                 (DESIGN.md, \"Hosting on the trial server\"), run `systemctl --user daemon-reload`, then update again"
            ));
        }
        argv.windows(2)
            .find(|w| w[0] == "--config")
            .map(|w| w[1].to_owned())
            .or_else(|| {
                // `simplify:` whitespace-split; a quoted value with spaces is misread.
                field(&out, "Environment")?
                    .split_whitespace()
                    .find_map(|kv| kv.strip_prefix("REG_RUN_CONFIG="))
                    .map(str::to_owned)
            })
    } else {
        field(&out, "config_env")
            .filter(|c| !c.is_empty())
            .map(str::to_owned)
    };
    let config = config.unwrap_or_else(|| format!("{home}/.config/reg-run/server.toml"));
    let text = remote(c, &format!("cat -- {}", quote(&config)), stopped)?;
    let gate = gate_of(&text).ok_or_else(|| format!("{config} on {server} has no valid [gate]"))?;
    Ok(Side {
        home,
        target,
        version,
        link,
        unit,
        config,
        gate,
    })
}

/// `[gate]` of a server config, read loosely: only its three values.
fn gate_of(toml_text: &str) -> Option<Gate> {
    let table: toml::Table = toml_text.parse().ok()?;
    let gate = table.get("gate")?.as_table()?;
    let value = |key: &str| gate.get(key)?.as_str().map(str::to_owned);
    Some(Gate {
        binary: value("binary")?,
        sha256: value("sha256")?,
        version: value("version")?,
    })
}

/// A folder of the laptop's own, removed when it drops.
struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Downloads `names` of the release with `gh`, checks each against `SHA256SUMS`
/// and its build attestation: each one's bytes.
fn download(release: &Release, names: &[&str]) -> Result<Vec<Vec<u8>>, String> {
    let dir = Scratch(std::env::temp_dir().join(format!("reg-run-update.{}", std::process::id())));
    let _ = fs::remove_dir_all(&dir.0);
    fs::create_dir(&dir.0).map_err(|e| format!("{}: {e}", dir.0.display()))?;
    let shown = dir.0.display().to_string();
    let mut args = vec![
        "release",
        "download",
        &release.tag,
        "--repo",
        REPO,
        "--dir",
        &shown,
    ];
    for name in names.iter().copied().chain(["SHA256SUMS"]) {
        args.extend(["--pattern", name]);
    }
    gh(&args)?;
    let sums =
        fs::read_to_string(dir.0.join("SHA256SUMS")).map_err(|e| format!("SHA256SUMS: {e}"))?;
    names
        .iter()
        .map(|name| {
            let path = dir.0.join(name);
            let bytes = fs::read(&path).map_err(|e| format!("{name}: {e}"))?;
            let want = sums.lines().find_map(|l| {
                let (sum, file) = l.split_once(char::is_whitespace)?;
                (file.trim_start().trim_start_matches('*') == *name).then_some(sum)
            });
            match want {
                None => {
                    return Err(format!(
                        "SHA256SUMS of {} has no line for {name}",
                        release.tag
                    ));
                }
                Some(sum) if sum != reg_core::sha256_hex(&bytes) => {
                    return Err(format!(
                        "{name} does not match SHA256SUMS of {}",
                        release.tag
                    ));
                }
                Some(_) => {}
            }
            gh(&[
                "attestation",
                "verify",
                &path.display().to_string(),
                "--repo",
                REPO,
            ])
            .map_err(|e| format!("{name} has no valid attestation from {REPO}: {e}"))?;
            Ok(bytes)
        })
        .collect()
}

/// Copies `bytes` to `<lib>/<version>/<name>` on the server, through a temporary
/// file the server checks against `sha256` before the rename.
fn upload(
    c: &Connection,
    version: &str,
    name: &str,
    bytes: Vec<u8>,
    stopped: &dyn Fn() -> bool,
) -> Result<(), String> {
    let sha256 = reg_core::sha256_hex(&bytes);
    let script = format!(
        r#"set -e
d="$HOME/{LIB}/{version}"; mkdir -p "$d"
t="$d/.{name}.tmp.$$"; trap 'rm -f "$t"' EXIT
cat > "$t"
echo "{sha256}  $t" | sha256sum -c --status
chmod 755 "$t"; mv -f "$t" "$d/{name}""#
    );
    c.upload(&[&format!("sh -c {}", quote(&script))], bytes, stopped)
        .map(drop)
        .map_err(|f| match f {
            Failure::Refused(t) | Failure::Other(t) => format!("copying {name}: {t}"),
        })
}

/// The shell lines that point `~/.local/bin/reg-run` at `target` with one rename.
fn switch(target: &str) -> String {
    format!(
        r#"ln -s {target} "$HOME/.local/bin/.reg-run.tmp.$$" && mv -f -T "$HOME/.local/bin/.reg-run.tmp.$$" "$HOME/{BIN}""#,
        target = quote(target)
    )
}

const RESTART: &str = "systemctl --user restart reg-run";

/// Asks y/N; a Ctrl-C or an empty line is a no.
fn confirm(question: &str, stop: &std::sync::atomic::AtomicBool) -> Result<bool, String> {
    print!("{question} [y/N] ");
    std::io::stdout().flush().map_err(|e| e.to_string())?;
    let Some(answered) = signal::until_stopped(stop, || {
        let mut answer = String::new();
        std::io::stdin().read_line(&mut answer).map(|_| answer)
    }) else {
        println!();
        return Ok(false);
    };
    let answer = answered.map_err(|e| e.to_string())?;
    Ok(matches!(answer.trim(), "y" | "Y" | "yes"))
}

/// The release's `reg-run` and gate for `target`, and the gate's version (from its
/// asset's name), once `SHA256SUMS` is there too.
fn assets(release: &Release, target: &str) -> Result<(String, String, String), String> {
    let uploading = |what: &str| {
        format!(
            "{} has no {what} yet: the release is still uploading, retry later",
            release.tag
        )
    };
    let gate_version = |asset: &str| {
        asset
            .strip_prefix("reg-export-gate-")?
            .strip_suffix(&format!("-{target}"))
            .filter(|v| plain(v))
            .map(str::to_owned)
    };
    let (gate, version) = release
        .assets
        .iter()
        .find_map(|a| Some((a.clone(), gate_version(a)?)))
        .ok_or_else(|| uploading(&format!("reg-export-gate for {target}")))?;
    let run = format!("reg-run-{target}");
    for name in [run.as_str(), "SHA256SUMS"] {
        if !release.assets.iter().any(|a| a == name) {
            return Err(uploading(name));
        }
    }
    Ok((run, gate, version))
}

/// What to do next, after the switch: the new gate's lines when the gate moves,
/// and the rollback.
fn after(server: &str, side: &Side, previous: &str, new_gate: &Gate) {
    let gate_moves = side.gate.sha256 != new_gate.sha256 || side.gate.version != new_gate.version;
    if gate_moves {
        println!(
            "\nThe release's gate differs from [gate] in {config}. update does not change it: \
             a reload changes disclosure behaviour, and a run awaiting review under the old \
             gate can then not be approved (`gate_changed`; it is resubmitted). To move to the \
             new gate, set in {config}:\n\n{lines}\n\nthen reload the runner on {server}: \
             kill -HUP \"$(systemctl --user show -p MainPID --value {UNIT})\"",
            config = side.config,
            lines = new_gate.lines(),
        );
    }
    let restart = if side.unit {
        format!(" && {RESTART}")
    } else {
        String::new()
    };
    println!(
        "\nTo roll back:\n  ssh {server} {}",
        quote(&format!("{}{restart}", switch(previous)))
    );
    if gate_moves {
        println!(
            "and, if [gate] was changed, put it back:\n\n{}",
            side.gate.lines()
        );
    }
}

/// Runs the update.
///
/// # Errors
/// Why it stopped; nothing on the server changed unless the error says so.
pub fn update(server: &str) -> Result<(), String> {
    // R1: a server update needs a human, who answers the question below.
    if !std::io::stdin().is_terminal() {
        return Err(format!(
            "update asks a human before it changes {server}: run `reg-run update {server}` in a terminal"
        ));
    }
    let stop = signal::flag_on(&[SignalKind::interrupt(), SignalKind::terminate()]);
    let stopped = || stop.load(Ordering::Relaxed);
    let release = latest()?;
    let c = match Connection::of_connect(server) {
        Some(c) => c,
        None => Connection::open(server, true, &stopped).map_err(|f| f.text().to_owned())?,
    };
    let side = read(&c, server, &stopped)?;
    if side.version == release.version {
        println!(
            "reg-run on {server} is {}, the latest release",
            side.version
        );
        return Ok(());
    }
    let (run_asset, gate_asset, gate_version) = assets(&release, side.target)?;
    println!("checking {} ({run_asset}, {gate_asset})", release.tag);
    let mut bytes = download(&release, &[&run_asset, &gate_asset])?.into_iter();
    let (run_bytes, gate_bytes) = (
        bytes.next().unwrap_or_default(),
        bytes.next().unwrap_or_default(),
    );
    let new_dir = format!("{}/{LIB}/{}", side.home, release.version);
    let new_gate = Gate {
        binary: format!("{new_dir}/reg-export-gate"),
        sha256: reg_core::sha256_hex(&gate_bytes),
        version: gate_version,
    };
    println!(
        "{server}: reg-run {} → {}, gate {} → {}",
        side.version, release.version, side.gate.version, new_gate.version
    );
    if !confirm(&format!("Update {server}?"), &stop)? {
        println!("nothing changed");
        return Ok(());
    }
    upload(&c, &release.version, "reg-run", run_bytes, &stopped)?;
    upload(
        &c,
        &release.version,
        "reg-export-gate",
        gate_bytes,
        &stopped,
    )?;
    // A first update: the binary in place is kept as its release's, for the rollback.
    let (previous, keep) = match &side.link {
        Some(link) => (link.clone(), String::new()),
        None => (
            format!("{}/{LIB}/{}/reg-run", side.home, side.version),
            format!(
                r#"mkdir -p "$HOME/{LIB}/{v}" && {{ [ -e "$HOME/{LIB}/{v}/reg-run" ] || cp -p "$HOME/{BIN}" "$HOME/{LIB}/{v}/reg-run"; }} && "#,
                v = side.version
            ),
        ),
    };
    remote(
        &c,
        &format!("{keep}{}", switch(&format!("{new_dir}/reg-run"))),
        &stopped,
    )
    .map_err(|e| format!("{e}\n{server}'s reg-run was not switched"))?;
    println!("~/{BIN} on {server} is now reg-run {}", release.version);
    if side.unit {
        remote(
            &c,
            &format!("{RESTART} && systemctl --user is-active {UNIT}"),
            &stopped,
        )
        .map_err(|e| {
            format!("{e}\nreg-run is switched but did not restart: `{RESTART}` on {server}")
        })?;
        println!("restarted the {UNIT} unit");
    } else {
        println!(
            "no {UNIT} systemd unit on {server}: stop `reg-run serve` there and start it again"
        );
    }
    after(server, &side, &previous, &new_gate);
    Ok(())
}
