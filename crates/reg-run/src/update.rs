//! `reg-run update <server>` (DESIGN.md, "Updating the server"), on the laptop, by a
//! human: the server's `reg-run` and the release's gate moved to the latest release,
//! over a shell session of its own. Exempt from the runner protocol: it reads the
//! server with shell commands alone, so it updates a server of any release.
//!
//! It reads both sides, downloads and checks the release's binaries with `gh`
//! (`SHA256SUMS` and the build attestation), asks once, copies them to
//! `~/.local/lib/regkit/<version>/`, records what it replaces, switches
//! `~/.local/bin/reg-run` to the new one with a rename, pins the new gate with the
//! new reg-run (`reg-run gate pin`), restarts the `systemd --user` unit and checks
//! which reg-run runs. On a server whose reg-run is already current it copies and pins
//! a gate the pin does not name, then reloads and checks that the runner took it (it
//! can refuse a reload). `update <server> --rollback` puts back what the last update
//! recorded, the same way.

use std::ffi::OsStr;
use std::fs;
use std::io::IsTerminal as _;
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::Ordering;

use tokio::signal::unix::SignalKind;

use crate::config::{Config, GateBinary, StockFile};
use crate::sessions::RUNS_PIN;
use crate::ssh::{Shell, quote};
use crate::{fsx, signal};

/// The toolkit's repository: its latest release is what `update` installs.
const REPO: &str = "adamaltmejd/regkit";
/// The binary the unit runs, and the folder each release's binaries go in, under
/// the server account's home.
const BIN: &str = ".local/bin/reg-run";
const LIB: &str = ".local/lib/regkit";
/// What the last update replaced, which `--rollback` puts back ([`Change::record`]).
const PREVIOUS: &str = ".local/lib/regkit/previous";
/// The `systemd --user` unit (DESIGN.md, "Hosting on the trial server").
const UNIT: &str = "reg-run";
/// A restart forgets the runner's in-memory package hold (DESIGN.md, "Updating the
/// server").
const NO_INSTALL: &str = "Run no `reg-run packages` install until this finishes.";
/// Said when the gate moves: a run awaiting review under the old gate is refused.
const GATE_CHANGES: &str =
    "A run awaiting review under the old gate can then not be approved (`gate_changed`).";
/// Said when the gate moves: its stock files may be other versions, which `update`
/// cannot list before the pin (the server's gate does not run on the laptop).
const STOCK_CHANGES: &str = "A project whose runner.toml pins another version of a stock \
                             schema or policy than this gate ships must re-pin \
                             (`gate_config_mismatch`, `project_behind`): its queued runs do \
                             not start, and a job of it running now ends without an export, \
                             so wait for it or accept that.";

/// Over a non-interactive ssh command the user bus may not be named: systemd's own
/// default for it.
const USER_BUS: &str = r#"export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}""#;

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
    /// The release `~/.local/bin/reg-run --version` names; `None` when it does not
    /// run (which only `--rollback` accepts).
    version: Option<String>,
    /// The pid and release of a running runner (the unit's main process, else one run
    /// by hand, one not on [`Side::version`] first); `None` when none runs.
    runner: Option<(String, String)>,
    /// Where `~/.local/bin/reg-run` points now; `None` when it is the binary itself.
    link: Option<String>,
    /// Whether the `systemd --user` unit runs the runner; else it is run by hand.
    unit: bool,
    config: String,
    /// The SHA-256 of the config as read and validated.
    config_sha256: String,
    /// The pin in the config's state folder; `None` before the first.
    gate: Option<GateBinary>,
    /// The pin's stock list; `None` before the first pin. Compared again after the
    /// question.
    stock: Option<Vec<StockFile>>,
    /// Whether `serve` takes the pin with this config: a stock list that ships
    /// every stock file a project names. Else `update` pins again even when the gate
    /// is the release's, and restarts, as for a first pin (the runner may not run).
    stock_complete: bool,
    /// What the last update replaced; `None` when nothing is recorded, an error
    /// when the record cannot be read or is damaged.
    previous: Option<Result<Change, String>>,
}

impl Side {
    /// The release the runner runs when it is not the installed one: a change that
    /// stopped after the switch, or a runner by hand not restarted since.
    fn stale(&self) -> Option<&str> {
        let running = self.runner.as_ref().map(|(_, v)| v.as_str());
        running.filter(|v| Some(*v) != self.version.as_deref())
    }
}

/// A change `update` makes on the server, and the record of what it replaced.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Change {
    /// The target `~/.local/bin/reg-run` is pointed at, and that reg-run's release.
    run: Option<(String, String)>,
    /// The gate binary pinned, and its version.
    gate: Option<(String, String)>,
}

impl Change {
    const KEYS: [&str; 4] = ["reg-run", "reg-run-version", "gate", "gate-version"];

    /// The record as `read` gets it (`previous=yes` when a file is there, then each
    /// of its lines after `previous.`); `None` when there is none. Fails closed: an
    /// unreadable file, a line that is not a known key with a value, a repeated key,
    /// a path without its version or the reverse, a version that is not one, or a
    /// record that names nothing is an error.
    fn parse(out: &str) -> Option<Result<Change, String>> {
        field(out, "previous")?;
        Some(Self::from_lines(out))
    }

    fn from_lines(out: &str) -> Result<Change, String> {
        let mut seen = std::collections::BTreeMap::new();
        for line in out.lines().filter_map(|l| l.strip_prefix("previous.")) {
            let Some((key, value)) = line.split_once('=') else {
                return Err(format!("a line is not key=value: {line:?}"));
            };
            if key == "unreadable" {
                return Err("it cannot be read".to_owned());
            }
            if !Self::KEYS.contains(&key) {
                return Err(format!("unknown key {key:?}"));
            }
            if value.is_empty() {
                return Err(format!("{key} is empty"));
            }
            if seen.insert(key, value).is_some() {
                return Err(format!("{key} appears twice"));
            }
        }
        let pair = |path: &str, version: &str| match (seen.get(path), seen.get(version)) {
            (None, None) => Ok(None),
            (Some(p), Some(v)) if plain(v) => Ok(Some(((*p).to_owned(), (*v).to_owned()))),
            (Some(_), Some(v)) => Err(format!("{version} {v:?} is not a version")),
            _ => Err(format!("{path} and {version} come as a pair")),
        };
        let change = Change {
            run: pair(Self::KEYS[0], Self::KEYS[1])?,
            gate: pair(Self::KEYS[2], Self::KEYS[3])?,
        };
        if change.run.is_none() && change.gate.is_none() {
            return Err("it names no reg-run and no gate".to_owned());
        }
        Ok(change)
    }

    /// The shell that writes `self` as the record `--rollback` reads, through a
    /// rename; an empty change removes it, so no older record outlives an update.
    fn record(&self) -> String {
        let pairs = [&self.run, &self.gate];
        let lines: Vec<String> = Self::KEYS
            .chunks(2)
            .zip(pairs)
            .filter_map(|(keys, pair)| {
                let (path, version) = pair.as_ref()?;
                Some(format!(
                    "{} {}",
                    quote(&format!("{}={path}", keys[0])),
                    quote(&format!("{}={version}", keys[1]))
                ))
            })
            .collect();
        if lines.is_empty() {
            return format!(r#"rm -f "$HOME/{PREVIOUS}""#);
        }
        format!(
            r#"set -e
f="$HOME/{PREVIOUS}"; t="$f.tmp.$$"; trap 'rm -f "$t"' EXIT
mkdir -p "$HOME/{LIB}"
printf '%s\n' {} > "$t"
mv -f -T "$t" "$f""#,
            lines.join(" ")
        )
    }
}

/// Whether `a` is the same gate as `b`: its bytes and version, wherever it lies.
fn same(a: &GateBinary, b: &GateBinary) -> bool {
    a.sha256 == b.sha256 && a.version == b.version
}

/// A pin's version, or `none` before the first.
fn version_of(gate: Option<&GateBinary>) -> &str {
    gate.map_or("none", |g| g.version.as_str())
}

/// A word safe in a path and a shell command unquoted: a release, a version, a
/// target.
fn plain(word: &str) -> bool {
    !word.is_empty()
        && word
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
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

/// The server read in one command. The rollback record ends with a newline of its own
/// (and its unreadable marker starts with one), so a file without a final newline
/// cannot join its last line to the next field. The account's `HOME`, `REG_RUN_CONFIG`
/// and `XDG_CONFIG_HOME` are refused with a line break in them, which would forge a
/// field. Each running `reg-run serve`'s command line, the three variables of its
/// environment the config rule reads (none for a runner with `--config`, as the local
/// scan) and its working folder go as hex: they may hold any byte but NUL.
const READ: &str = r#"uname -sm
nl='
'
cr=$(printf '\r')
case "$HOME${REG_RUN_CONFIG:-}${XDG_CONFIG_HOME:-}" in *"$nl"*|*"$cr"*) echo "HOME, REG_RUN_CONFIG or XDG_CONFIG_HOME holds a line break" >&2; exit 1 ;; esac
printf 'home=%s\n' "$HOME"
if [ "${REG_RUN_CONFIG+set}" = set ]; then printf 'config_env=%s\n' "$REG_RUN_CONFIG"; fi
printf 'xdg_env=%s\n' "${XDG_CONFIG_HOME:-}"
hex() { od -An -v -tx1 | tr -d ' \n'; }
for d in /proc/[0-9]*; do
  [ -O "$d" ] && a=$(tr '\0' '\n' < "$d/cmdline" 2>/dev/null) || continue
  case "${a%%"$nl"*}" in reg-run|*/reg-run) ;; *) continue ;; esac
  r=${a#*"$nl"}; [ "${r%%"$nl"*}" = serve ] || continue
  f=${r#*"$nl"}
  printf 'runner=%s\n' "${d#/proc/}"
  printf 'runner.cmdline=%s\n' "$(hex < "$d/cmdline")"
  if [ "$f" != "$r" ] && [ "${f%%"$nl"*}" = --config ]; then e=; else e=$({ grep -zE '^(REG_RUN_CONFIG|XDG_CONFIG_HOME|HOME)=' "$d/environ" 2>/dev/null || :; } | hex); fi
  printf 'runner.environ=%s\n' "$e"
  printf 'runner.cwd=%s\n' "$(readlink "$d/cwd" | hex)"
  printf 'runner.%s.version=%s\n' "${d#/proc/}" "$("$d/exe" --version 2>/dev/null || :)"
done
b="$HOME/.local/bin/reg-run"
if [ -x "$b" ]; then printf 'version=%s\n' "$("$b" --version)"; fi
if [ -L "$b" ]; then printf 'link=%s\n' "$(readlink "$b")"; fi
p="$HOME/.local/lib/regkit/previous"
if [ -e "$p" ] || [ -L "$p" ]; then echo previous=yes; sed 's/^/previous./' "$p" 2>/dev/null || printf '\nprevious.unreadable=yes\n'; echo; fi
if [ -d /run/systemd/system ]; then
  command -v systemctl >/dev/null 2>&1 || { echo "systemd runs here, but systemctl is not on the PATH of an ssh command" >&2; exit 1; }
  export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"
  echo systemd=yes
  systemctl --user show -p LoadState -p KillMode -p ExecStart -p Environment -p EnvironmentFiles -p MainPID reg-run
fi"#;

/// Reads the server: its target, its `reg-run`, the unit and the config `serve`
/// reads (`served_config`), which must be one `serve` takes.
/// Only a host without systemd, or a unit systemd does not find, is run by hand; a
/// unit that cannot be inspected, or is in any other state, stops it.
fn read(c: &mut Shell, server: &str, stopped: &dyn Fn() -> bool) -> Result<Side, String> {
    let out = c
        .run("reading reg-run and its unit", READ, stopped)
        .map_err(|e| format!("{e}\nupdate could not read {server}'s reg-run or its unit"))?;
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
        .map(str::to_owned);
    let link = field(&out, "link").map(str::to_owned);
    let unit = field(&out, "systemd") == Some("yes")
        && match field(&out, "LoadState") {
            Some("loaded") => true,
            Some("not-found") => false,
            state => {
                return Err(format!(
                    "the {UNIT} unit on {server} is LoadState={}: fix it (`systemctl --user status {UNIT}`), then update again",
                    state.unwrap_or("unknown")
                ));
            }
        };
    let main = field(&out, "MainPID");
    let runners: Vec<(&str, &str)> = out
        .lines()
        .filter_map(|l| l.strip_prefix("runner.")?.split_once(".version=reg-run "))
        .filter(|(pid, v)| plain(pid) && plain(v) && (!unit || Some(*pid) == main))
        .collect();
    let runner = runners
        .iter()
        .find(|(_, v)| Some(*v) != version.as_deref())
        .or(runners.first())
        .map(|(pid, v)| ((*pid).to_owned(), (*v).to_owned()));
    let config = served_config(&out, server, unit, &home)?;
    let text = c.run(
        "reading the config",
        &format!("cat -- {}", quote(&config)),
        stopped,
    )?;
    // The runner restarts into this file: one `serve` refuses stops the update here.
    let parsed = Config::from_text(&text).map_err(|e| {
        format!("{config} on {server} is not a config reg-run serve takes ({e}): fix it, then update again")
    })?;
    let (gate, stock) = gate_pin(c, server, &parsed.state, stopped)?.unzip();
    let stock_complete = gate.as_ref().zip(stock.as_ref()).is_some_and(|(g, list)| {
        crate::config::unshipped(&parsed.projects, list, &g.version).is_ok()
    });
    Ok(Side {
        home,
        target,
        version,
        runner,
        link,
        unit,
        gate,
        stock,
        stock_complete,
        previous: Change::parse(&out),
        config_sha256: reg_core::sha256_hex(text.as_bytes()),
        config,
    })
}

/// The config `serve` reads on the server (DESIGN.md, "Updating the server"), from
/// `READ`'s output. A running unit: the config its main process runs with, read from
/// `/proc`, and an `ExecStart` `--config` that names another (a `daemon-reload` without a
/// restart) is refused. A stopped unit: its absolute `--config`, else the default the
/// account's ssh commands resolve; a unit that sets the config through its environment
/// instead is refused (update reads no `Environment=`), and so is a runner started by
/// hand beside it. No unit: the runner's, else that default.
fn served_config(out: &str, server: &str, unit: bool, home: &str) -> Result<String, String> {
    let runners = runners(out, server)?;
    let default = || {
        // Present only when set: an empty one is no path, and `serve` would fail on it.
        let env = field(out, "config_env");
        if env == Some("") {
            return Err(format!(
                "REG_RUN_CONFIG is set but empty in {server}'s ssh environment: unset it or \
                 name the config, then update again"
            ));
        }
        let xdg = field(out, "xdg_env").filter(|x| !x.is_empty());
        let path = crate::config::path_in(
            None,
            env.map(OsStr::new),
            xdg.map(OsStr::new),
            Some(OsStr::new(home)),
        )?;
        Ok::<_, String>(path.display().to_string())
    };
    if !unit {
        let mut configs: Vec<String> = Vec::new();
        for (_, config) in runners {
            let config = config?;
            if !configs.contains(&config) {
                configs.push(config);
            }
        }
        return match configs.as_slice() {
            [one] => Ok(one.clone()),
            [] => default(),
            many => Err(format!(
                "the reg-run serve processes on {server} read different configs ({}): stop all \
                 but one, then update again",
                many.join(", ")
            )),
        };
    }
    let argv = exec_argv(field(out, "ExecStart").unwrap_or_default());
    // The guard checks the binary and KillMode again before the switch.
    unit_ok(&argv, field(out, "KillMode"), home, server)?;
    let flag = argv
        .windows(2)
        .find(|w| w[0] == "--config")
        .map(|w| w[1].to_owned());
    if let Some(flag) = flag.as_deref().filter(|f| !f.starts_with('/')) {
        return Err(format!(
            "the {UNIT} unit on {server} runs with a relative `--config {flag}`: make it absolute, \
             then update again"
        ));
    }
    if let Some(pid) = field(out, "MainPID").filter(|p| *p != "0") {
        let Some((_, running)) = runners.into_iter().find(|(p, _)| p == pid) else {
            return Err(format!(
                "the {UNIT} unit's main process on {server} (pid {pid}) is not a reg-run serve \
                 update can read: run `systemctl --user status {UNIT}` there, then update again"
            ));
        };
        let running = running?;
        if let Some(flag) = flag.filter(|f| *f != running) {
            return Err(format!(
                "the {UNIT} unit on {server} names `--config {flag}`, but its running process reads \
                 {running}: restart it (`systemctl --user restart {UNIT}`), then update again"
            ));
        }
        return Ok(running);
    }
    if !runners.is_empty() {
        let pids: Vec<&str> = runners.iter().map(|(p, _)| p.as_str()).collect();
        return Err(format!(
            "the {UNIT} unit on {server} is stopped and reg-run serve runs by hand (pid {}): \
             stop it, or start the unit, then update again",
            pids.join(", ")
        ));
    }
    if let Some(flag) = flag {
        return Ok(flag);
    }
    let environment = field(out, "Environment").unwrap_or_default();
    if ["REG_RUN_CONFIG=", "XDG_CONFIG_HOME="]
        .iter()
        .any(|k| environment.contains(k))
        || field(out, "EnvironmentFiles").is_some_and(|f| !f.is_empty())
    {
        return Err(format!(
            "the {UNIT} unit on {server} is stopped and may set its config through its environment, \
             which update does not read: add an absolute `--config <path>` to its ExecStart, then \
             update again"
        ));
    }
    default()
}

/// A server runner's pid and the config it reads, or why that cannot be told.
type RemoteRunner = (String, Result<String, String>);

/// The server's running runners from `READ`'s `runner` records (hex, so any byte but
/// NUL survives), each with the config it reads by the rule `serve` uses
/// (`runners::config_of`), or why it cannot be told.
fn runners(out: &str, server: &str) -> Result<Vec<RemoteRunner>, String> {
    let bad =
        || format!("reading the running reg-run serve processes on {server}: unexpected output");
    let mut found = Vec::new();
    let mut lines = out.lines().peekable();
    while let Some(line) = lines.next() {
        let Some(pid) = line.strip_prefix("runner=") else {
            continue;
        };
        let mut record = |key: &str| {
            lines
                .next_if(|l| l.starts_with(key))
                .and_then(|l| reg_core::unhex(&l[key.len()..]))
                .ok_or_else(bad)
        };
        let cmdline = record("runner.cmdline=")?;
        let environ = record("runner.environ=")?;
        let mut cwd = record("runner.cwd=")?;
        if cwd.last() == Some(&b'\n') {
            cwd.pop();
        }
        let args: Vec<&OsStr> = crate::runners::nul_split(&cmdline).collect();
        if !crate::runners::is_runner(&args) {
            continue;
        }
        let cwd = Some(Path::new(OsStr::from_bytes(&cwd))).filter(|d| d.is_absolute());
        let env = |name: &str| crate::runners::env_value(&environ, name);
        let config = crate::runners::config_of(&args, &env, cwd)
            .and_then(|p| {
                p.to_str()
                    .filter(|p| !p.contains(['\n', '\r']))
                    .map(str::to_owned)
                    .ok_or_else(|| {
                        format!(
                            "its config {:?} is not UTF-8 or holds a line break",
                            p.display()
                        )
                    })
            })
            .map_err(|e| format!("the reg-run serve on {server} (pid {pid}): {e}"));
        found.push((pid.to_owned(), config));
    }
    Ok(found)
}

/// A server's gate pin and its stock list.
type ServerPin = (GateBinary, Vec<StockFile>);

/// The gate pin in the config's state folder and its stock list; `None` before the
/// first. A missing or malformed stock list stops `update` before any switch.
fn gate_pin(
    c: &mut Shell,
    server: &str,
    state: &Path,
    stopped: &dyn Fn() -> bool,
) -> Result<Option<ServerPin>, String> {
    let pin = GateBinary::path(state).display().to_string();
    // A marker line whenever anything is at the path, a dangling link included, so
    // that only an absent file is "no pin yet"; an empty or unreadable one fails.
    let pinned = c.run(
        "reading the gate pin",
        &format!(
            "f={}; if [ -e \"$f\" ] || [ -L \"$f\" ]; then echo {PIN_MARK}; cat -- \"$f\"; fi",
            quote(&pin)
        ),
        stopped,
    )?;
    if pinned.is_empty() {
        return Ok(None);
    }
    let text = pinned
        .strip_prefix(&format!("{PIN_MARK}\n"))
        .ok_or_else(|| format!("reading {pin} on {server}: unexpected output"))?;
    let (gate, stock) = GateBinary::from_text(text).map_err(|e| {
        format!("{pin} on {server} is not a gate pin ({e}): pin the gate with `reg-run gate pin <binary>` there, then update again")
    })?;
    Ok(Some((gate, stock)))
}

/// The unit runs `~/.local/bin/reg-run`, which the switch moves, and a restart
/// leaves its jobs running (`KillMode=process`).
fn unit_ok(argv: &[&str], kill_mode: Option<&str>, home: &str, server: &str) -> Result<(), String> {
    let bin = format!("{home}/{BIN}");
    if argv.first() != Some(&bin.as_str()) {
        return Err(format!(
            "the {UNIT} unit on {server} runs {:?}, not {bin}: update switches only {bin}",
            argv.first().unwrap_or(&"nothing")
        ));
    }
    let kill_mode = kill_mode.unwrap_or_default();
    if kill_mode != "process" {
        return Err(format!(
            "the {UNIT} unit on {server} has KillMode={kill_mode}: a restart would kill \
             the running jobs. Set KillMode=process in its [Service] section \
             (DESIGN.md, \"Hosting on the trial server\"), run `systemctl --user daemon-reload`, \
             then update again"
        ));
    }
    Ok(())
}

/// Shell that fails, saying why, when a unit must not be restarted now: it no
/// longer runs `~/.local/bin/reg-run` with `KillMode=process`. A package install in
/// progress needs no check here: a restarted runner holds its queue while the
/// install's tunnel is open ("Package installs"). Without a unit: nothing.
fn guard(unit: bool) -> String {
    if !unit {
        return "true".to_owned();
    }
    format!(
        r#"{USER_BUS}; k=$(systemctl --user show -p KillMode --value {UNIT}) || exit 1; [ "$k" = process ] || {{ echo "the {UNIT} unit has KillMode=$k: a restart would kill the running jobs" >&2; exit 1; }}; e=$(systemctl --user show -p ExecStart --value {UNIT}) || exit 1; case "$e" in *"argv[]=$HOME/{BIN} "*) ;; *) echo "the {UNIT} unit no longer runs $HOME/{BIN}" >&2; exit 1 ;; esac"#
    )
}

/// Downloads `names` of the release with `gh`, checks each against `SHA256SUMS`
/// and its build attestation: each one's bytes.
fn download(release: &Release, names: &[&str]) -> Result<Vec<Vec<u8>>, String> {
    /// The folder this call made, removed when it drops.
    struct Scratch(PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let dir =
        Scratch(fsx::scratch_dir("reg-run-update").map_err(|e| format!("a scratch folder: {e}"))?);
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
/// file of this copy's own (`mktemp` there, so a concurrent update has another),
/// which the server checks against its SHA-256 before the rename, and which is
/// removed when the copy fails.
fn upload(
    c: &mut Shell,
    version: &str,
    name: &str,
    bytes: &[u8],
    stopped: &dyn Fn() -> bool,
) -> Result<(), String> {
    let what = format!("copying {name}");
    let sha256 = reg_core::sha256_hex(bytes);
    let dir = format!(r#""$HOME/{LIB}/{version}""#);
    let made = c.run(
        &what,
        &format!("set -e; mkdir -p {dir}; mktemp {dir}/.{name}.tmp.XXXXXXXX"),
        stopped,
    )?;
    let temp = match made.strip_suffix('\n') {
        Some(path) if !path.is_empty() && !path.contains('\n') => quote(path),
        _ => return Err(format!("{what}: mktemp on the server printed {made:?}")),
    };
    let copied = c.append(&what, &temp, bytes, stopped).and_then(|()| {
        c.run(
            &what,
            &format!(
                r#"set -e
echo "{sha256}  "{temp} | sha256sum -c --status
chmod 755 {temp}; mv -f {temp} {dir}/{name}"#
            ),
            stopped,
        )
    });
    if copied.is_err() {
        // Best effort: the connection may be what failed.
        let _ = c.run(&what, &format!("rm -f {temp}"), stopped);
    }
    copied.map(drop)
}

/// The shell lines that point `~/.local/bin/reg-run` at `target` with one rename,
/// refused unless `target` (absolute, or relative to that folder) is an executable
/// file: neither a switch nor a rollback leaves a broken link in its place. In a
/// subshell, so its `cd` stays there, and checked whole: `set -e` does not stop at a
/// failure inside an `&&` chain.
fn switch(target: &str) -> String {
    format!(
        r#"(cd "$HOME/.local/bin" && {} && ln -s {target} ".reg-run.tmp.$$" && mv -f -T ".reg-run.tmp.$$" reg-run) || exit 1"#,
        executable(target),
        target = quote(target),
    )
}

/// The shell that fails, saying so, unless `path` is an executable file: nothing
/// is switched to a binary that is not there.
fn executable(path: &str) -> String {
    format!(
        r#"{{ [ -f {path} ] && [ -x {path} ] || {{ echo "{shown} is not an executable file: nothing switched" >&2; exit 1; }}; }}"#,
        path = quote(path),
        shown = path.replace(['"', '\\', '$', '`'], "")
    )
}

const RESTART: &str = "systemctl --user restart reg-run";

/// The line `read` prints before the gate pin's text when a file is at its path.
const PIN_MARK: &str = "pinned";

/// The shell line that pins `binary` with the server's `~/.local/bin/reg-run`,
/// against the config `serve` reads.
fn pin(side: &Side, binary: &str) -> String {
    format!(
        r#""$HOME/{BIN}" gate --config {} pin {}"#,
        quote(&side.config),
        quote(binary)
    )
}

/// The shell line that reloads the runner's unit (`SIGHUP` to its main process).
fn reload() -> String {
    format!("{USER_BUS}\nsystemctl --user kill -s HUP --kill-who=main {UNIT}")
}

/// After a restart or reload, under `set -e`: the unit still active a second later
/// (a runner that refuses its config or pin exits at once), then the release of the
/// binary its main process runs.
const RUNNING: &str = r#"sleep 1
systemctl --user is-active --quiet reg-run || { echo "the reg-run unit is not active: journalctl --user -u reg-run says why" >&2; exit 1; }
p=$(systemctl --user show -p MainPID --value reg-run)
[ "${p:-0}" != 0 ] || { echo "the reg-run unit has no main process" >&2; exit 1; }
r=$("/proc/$p/exe" --version)
echo "running=$r""#;

/// How many seconds a reload is waited for: it waits for the scheduler's pass, whose
/// gate check of a starting run may take 10 s.
const RELOAD_WAIT: u32 = 30;

/// The shell line for `reg-run gate` on the server: the pin, and whether the running
/// runner checks exports with it.
fn show_pin(side: &Side) -> String {
    format!(r#""$HOME/{BIN}" gate --config {}"#, quote(&side.config))
}

/// After a reload, under `set -e`: `reg-run gate`'s `runner:` line, once it says
/// the runner took the pin or [`RELOAD_WAIT`] is over (no line from a reg-run that
/// has none).
fn reloaded(side: &Side) -> String {
    format!(
        r#"i=0
while o=$({show}) || exit 1; ! printf '%s\n' "$o" | grep -qxF '{RUNS_PIN}' && [ "$i" -lt {RELOAD_WAIT} ]; do i=$((i+1)); sleep 1; done
printf '%s\n' "$o" | grep '^runner: ' || true"#,
        show = show_pin(side)
    )
}

/// Fails, saying what to do, unless `out` (`reg-run gate`'s) says the running runner
/// checks exports with the pinned gate, `version`: a runner that refuses a reload
/// keeps the gate it had.
fn runs_pin(server: &str, side: &Side, version: &str, out: &str) -> Result<(), String> {
    let line = out.lines().find(|l| l.starts_with("runner: "));
    if line == Some(RUNS_PIN) {
        return Ok(());
    }
    let (why, reload) = if side.unit {
        (
            format!("`journalctl --user -u {UNIT}`"),
            format!("`systemctl --user kill -s HUP --kill-who=main {UNIT}`"),
        )
    } else {
        ("its output".to_owned(), "`kill -HUP <its pid>`".to_owned())
    };
    // No line: the installed reg-run is of a release before it, as a rollback's can be.
    let Some(line) = line else {
        return Err(format!(
            "gate {version} is pinned on {server}, but its reg-run is of a release that cannot \
             say which gate the runner checks exports with. {why} on {server} says whether it \
             took the pin; a restart of the runner reads the pin as it starts"
        ));
    };
    Err(format!(
        "gate {version} is pinned on {server}, but the runner is not known to check exports \
         with it (`reg-run gate` there says \"{line}\"). {why} on {server} says why it did \
         not reload: fix that, reload it ({reload}) and check that `reg-run gate` says \
         \"{RUNS_PIN}\""
    ))
}

/// Whether `change` restarts the runner, which forgets its package hold: a new
/// reg-run, or a pin `serve` does not take (none yet, or without the stock files the
/// config names), so the runner may not run. Else it reloads.
fn restarts(side: &Side, change: &Change) -> bool {
    change.run.is_some() || !side.stock_complete
}

/// "reg-run A → B, gate X → Y"; a part that stays has no arrow.
fn versions(side: &Side, change: &Change) -> String {
    let part = |from: &str, to: Option<&(String, String)>| match to {
        Some((_, v)) if v != from => format!("{from} → {v}"),
        _ => from.to_owned(),
    };
    let runs = side.stale().or(side.version.as_deref());
    format!(
        "reg-run {}, gate {}",
        part(runs.unwrap_or("unknown"), change.run.as_ref()),
        part(version_of(side.gate.as_ref()), change.gate.as_ref())
    )
}

/// The versions, the warnings that apply, then one y/N: no package install across
/// a restart, and when the gate moves, that a run awaiting review under the old gate
/// can then not be approved (the server approves a run only under the gate that gated
/// it).
fn ask(
    server: &str,
    side: &Side,
    change: &Change,
    verb: &str,
    stop: &std::sync::atomic::AtomicBool,
) -> Result<bool, String> {
    println!("{server}: {}", versions(side, change));
    if restarts(side, change) {
        println!("{NO_INSTALL}");
    }
    if change.gate.is_some() {
        println!("{GATE_CHANGES}");
        println!("{STOCK_CHANGES}");
    }
    let yes = confirm(&format!("{verb} {server}?"), stop)?;
    if !yes {
        println!("nothing changed");
    }
    Ok(yes)
}

/// Asks y/N; a Ctrl-C or an empty line is a no.
fn confirm(question: &str, stop: &std::sync::atomic::AtomicBool) -> Result<bool, String> {
    let answer = signal::prompt(&format!("{question} [y/N] "), stop)?;
    Ok(answer.is_some_and(|a| matches!(a.trim(), "y" | "Y" | "yes")))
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

/// After the question, before any change: the server is as it was read before it
/// (the same config file, byte for byte, the same pin, unit, reg-run and record).
fn unchanged(
    c: &mut Shell,
    server: &str,
    side: &Side,
    stopped: &dyn Fn() -> bool,
) -> Result<(), String> {
    let now = read(c, server, stopped)?;
    if (
        &now.config,
        &now.config_sha256,
        now.unit,
        &now.link,
        &now.version,
        &now.stale(),
        &now.gate,
        &now.stock,
        &now.previous,
    ) != (
        &side.config,
        &side.config_sha256,
        side.unit,
        &side.link,
        &side.version,
        &side.stale(),
        &side.gate,
        &side.stock,
        &side.previous,
    ) {
        return Err(format!(
            "{server} changed since update read it ({}, the gate pin, the {UNIT} unit or ~/{BIN}): \
             nothing switched or pinned; run update again",
            side.config
        ));
    }
    Ok(())
}

/// What a change to release `to` replaces, as `--rollback` puts it back: the release
/// that runs, else the installed one (`installed`), and `old_gate`, the pin's when
/// the gate moves.
fn replaced(
    c: &mut Shell,
    side: &Side,
    installed: &str,
    to: &str,
    old_gate: Option<(String, String)>,
    stopped: &dyn Fn() -> bool,
) -> Result<Change, String> {
    let running = side.runner.as_ref().map(|(_, v)| v.as_str());
    // `to` is installed and seen running: only the gate moves, if anything.
    if installed == to && running == Some(to) {
        return Ok(Change {
            run: None,
            gate: old_gate,
        });
    }
    let from = running.unwrap_or(installed);
    Ok(match side.previous.as_ref().and_then(|p| p.as_ref().ok()) {
        // A change that stopped halfway, or a runner that stopped since: the record
        // still names what last worked.
        Some(kept) if from == to || kept.run.as_ref().is_some_and(|(_, v)| v == from) => Change {
            run: kept.run.clone(),
            gate: kept.gate.clone().or(old_gate),
        },
        // With no record, a `from` that is `to` leaves no reg-run to go back to: no
        // other release is known to have run.
        _ => Change {
            run: if from == to {
                None
            } else {
                Some((keep_old(c, side, from, stopped)?, from.to_owned()))
            },
            gate: old_gate,
        },
    })
}

/// The reg-run of release `from`, as a rollback's target: the installed one, where
/// `~/.local/bin/reg-run` links, or on a first update the binary itself; when the
/// installed one is another release, the running runner's executable. A binary with
/// no link to it is kept as its release's: staged beside it, renamed and checked to
/// be the same file (an earlier copy is reused only when it is).
fn keep_old(
    c: &mut Shell,
    side: &Side,
    from: &str,
    stopped: &dyn Fn() -> bool,
) -> Result<String, String> {
    let source = match &side.runner {
        Some((pid, _)) if side.version.as_deref() != Some(from) => format!("/proc/{pid}/exe"),
        _ => match &side.link {
            Some(link) => return Ok(link.clone()),
            None => format!("$HOME/{BIN}"),
        },
    };
    let keep = format!(
        r#"set -e
d="$HOME/{LIB}/{from}"; mkdir -p "$d"
kept() {{ [ -f "$d/reg-run" ] && [ -x "$d/reg-run" ] && cmp -s "{source}" "$d/reg-run"; }}
kept || {{ cp -p "{source}" "$d/.reg-run.tmp.$$"; chmod u+x "$d/.reg-run.tmp.$$"; mv -f "$d/.reg-run.tmp.$$" "$d/reg-run"; }}
kept"#
    );
    c.run("keeping the old reg-run", &keep, stopped)
        .map_err(|e| format!("{e}\nnothing switched"))?;
    Ok(format!("{}/{LIB}/{from}/reg-run", side.home))
}

/// An action of [`apply`]: its name, its shell, and what may have changed when it
/// fails.
type Action = (&'static str, String, String);

/// [`apply`]'s actions on the server, in order.
fn actions(server: &str, side: &Side, change: &Change) -> Vec<Action> {
    let mut actions = Vec::new();
    if let Some((target, _)) = &change.run {
        // The gate to pin is checked too, so a missing one stops it before the switch.
        let gate = change.gate.as_ref().map_or(String::new(), |(binary, _)| {
            format!("{}\n", executable(binary))
        });
        actions.push((
            "the switch",
            format!("{}\n{gate}{}", guard(side.unit), switch(target)),
            format!("~/{BIN} on {server} may be unchanged or switched."),
        ));
    }
    if let Some((binary, _)) = &change.gate {
        actions.push((
            "pinning the gate",
            pin(side, binary),
            format!("the gate pin on {server} may be unchanged or the new one."),
        ));
    }
    if side.unit {
        let (what, shell) = if restarts(side, change) {
            (
                "the restart",
                format!("{}\n{RESTART}\n{RUNNING}", guard(true)),
            )
        } else {
            (
                "the reload",
                format!("{}\n{RUNNING}\n{}", reload(), reloaded(side)),
            )
        };
        let after = format!("{what} of the {UNIT} unit on {server} did not complete.");
        actions.push((what, shell, after));
    }
    actions
}

/// Makes `change` on the server read as `side`, in one step there (a dropped
/// connection cannot stop it between its actions): `~/.local/bin/reg-run` switched
/// (guarded), the gate pinned by the reg-run it then names (switched first, so a
/// rollback's old gate is pinned by the old reg-run, known to run), then the unit
/// restarted, or reloaded when only the gate moves, and the reg-run it runs checked
/// to be the one switched to. Without a unit the human restarts it. Each action
/// prints `step=<n>` first, so a failure names its action. `undo` ends each error,
/// since any action may have run.
fn apply(
    c: &mut Shell,
    server: &str,
    side: &Side,
    change: &Change,
    undo: &str,
    stopped: &dyn Fn() -> bool,
) -> Result<(), String> {
    let fail = |text: String| {
        if undo.is_empty() {
            text
        } else {
            format!("{text}\n{undo}")
        }
    };
    // The release the unit must run afterwards: a gate-only change keeps the
    // reg-run in place, which must run to pin it.
    let Some(run) = change
        .run
        .as_ref()
        .map(|(_, v)| v.as_str())
        .or(side.version.as_deref())
    else {
        return Err(format!(
            "~/{BIN} on {server} does not run, and this switches no reg-run: nothing changed"
        ));
    };
    let actions = actions(server, side, change);
    let script: String = std::iter::once("set -e".to_owned())
        .chain(
            actions
                .iter()
                .enumerate()
                .map(|(i, (_, shell, _))| format!("echo step={i}\n{shell}")),
        )
        .collect::<Vec<_>>()
        .join("\n");
    let done = c.exec(&script, stopped).map_err(|e| {
        fail(format!(
            "{e}\nthe connection to {server} closed while it applied the change, which runs on there to its end"
        ))
    })?;
    if done.status != 0 {
        let step = done
            .out
            .lines()
            .filter_map(|l| l.strip_prefix("step=")?.parse::<usize>().ok())
            .next_back()
            .unwrap_or(0);
        let (what, _, after) = &actions[step.min(actions.len() - 1)];
        let shown = match done.err.trim() {
            "" => "it printed nothing",
            shown => shown,
        };
        return Err(fail(format!("{what} on {server} failed: {shown}\n{after}")));
    }
    // The stock files the new pin lists, each version change shown.
    for line in done.out.lines().filter(|l| l.starts_with("stock: ")) {
        println!("{server}: {line}");
    }
    let gate = change
        .gate
        .as_ref()
        .map_or(version_of(side.gate.as_ref()), |(_, v)| v);
    if !side.unit {
        println!("{server}: reg-run {run}, gate {gate} installed; the runner is not restarted");
        return Ok(());
    }
    let reloads = !restarts(side, change);
    let what = if reloads { "the reload" } else { "the restart" };
    let running = field(&done.out, "running").unwrap_or_default().trim();
    if running.strip_prefix("reg-run ") != Some(run) {
        return Err(fail(format!(
            "{server} runs {running:?} after {what}, not reg-run {run}"
        )));
    }
    // A restarted runner read the pin as it started, or is not running.
    if reloads {
        runs_pin(server, side, gate, &done.out).map_err(fail)?;
    }
    println!("{server}: running reg-run {run}, gate {gate}");
    Ok(())
}

/// What the human does next: `connect` after a restart, or the restart itself on a
/// server without a unit.
fn next(server: &str, side: &Side, change: &Change) {
    match (side.unit, restarts(side, change)) {
        (true, true) => println!("Next: reg-run connect {server}"),
        (true, false) => {}
        (false, true) => println!(
            "Next: no {UNIT} systemd unit on {server}: stop `reg-run serve` there and start it \
             again, then reg-run connect {server}"
        ),
        (false, false) => println!(
            "Next: send SIGHUP to the `reg-run serve` process on {server} (`kill -HUP <its pid>`), \
             or start it if it is not running. It can refuse the reload and keep the old gate: \
             check that `reg-run gate` there says \"{RUNS_PIN}\""
        ),
    }
}

/// R1: a server update needs a human, who answers the question.
fn human(command: &str) -> Result<(), String> {
    if std::io::stdin().is_terminal() {
        return Ok(());
    }
    Err(format!(
        "update asks a human before it changes the server: run `{command}` in a terminal"
    ))
}

/// `update`'s shell on the server (one login for the whole update), and the server read.
fn open(server: &str, stopped: &dyn Fn() -> bool) -> Result<(Shell, Side), String> {
    eprintln!("reg-run: connecting to {server}…");
    let mut c =
        Shell::open(server, &crate::ssh::say_touch, stopped).map_err(|f| f.text().to_owned())?;
    let side = read(&mut c, server, stopped)?;
    Ok((c, side))
}

/// Runs the update.
///
/// # Errors
/// Why it stopped; nothing on the server changed unless the error says so.
pub fn update(server: &str) -> Result<(), String> {
    human(&format!("reg-run update {server}"))?;
    let stop = signal::flag_on(&[SignalKind::interrupt(), SignalKind::terminate()]);
    let stopped = || stop.load(Ordering::Relaxed);
    let release = latest()?;
    let (mut c, side) = open(server, &stopped)?;
    let Some(version) = side.version.clone() else {
        return Err(format!(
            "~/{BIN} on {server} is missing or does not run (`--version`): update replaces a \
             working reg-run; after a failed update, `reg-run update {server} --rollback`"
        ));
    };
    let (run_asset, gate_asset, gate_version) = assets(&release, side.target)?;
    // Installed and running: no runner on another release, and a unit's runs (without
    // one, a stopped runner is the human's to start). A current reg-run still needs
    // the release's gate: the pin is compared either way.
    let running = side.runner.as_ref().map(|(_, v)| v.as_str());
    let current =
        version == release.version && side.stale().is_none() && (running.is_some() || !side.unit);
    let names: &[&str] = if current {
        &[&gate_asset]
    } else {
        &[&run_asset, &gate_asset]
    };
    let mut bytes = download(&release, names)?;
    let gate_bytes = bytes.pop().unwrap_or_default();
    let run_bytes = bytes.pop().unwrap_or_default();
    let new_dir = format!("{}/{LIB}/{}", side.home, release.version);
    let new_gate = GateBinary {
        binary: PathBuf::from(format!("{new_dir}/reg-export-gate")),
        sha256: reg_core::sha256_hex(&gate_bytes),
        version: gate_version,
    };
    // A pin `serve` would not take with this config (one without a stock file a
    // project names) is pinned again, which writes the release's list.
    let gate_moves =
        !(side.stock_complete && side.gate.as_ref().is_some_and(|g| same(g, &new_gate)));
    let change = Change {
        run: (!current).then(|| (format!("{new_dir}/reg-run"), release.version.clone())),
        gate: gate_moves.then(|| (pinned(&new_gate), new_gate.version.clone())),
    };
    if change.run.is_none() && change.gate.is_none() {
        // The pin is on disk: a runner that refused its reload still runs another.
        if running.is_some() {
            let out = c.run("reading the runner's gate", &show_pin(&side), &stopped)?;
            runs_pin(server, &side, &new_gate.version, &out)?;
        }
        let stopped = if running.is_none() {
            ". No `reg-run serve` runs there: start it"
        } else {
            ""
        };
        println!(
            "{server}: reg-run {version}, gate {}, the latest release{stopped}",
            new_gate.version
        );
        return Ok(());
    }
    if !ask(server, &side, &change, "Update", &stop)? {
        return Ok(());
    }
    if !current {
        upload(&mut c, &release.version, "reg-run", &run_bytes, &stopped)?;
    }
    if gate_moves {
        upload(
            &mut c,
            &release.version,
            "reg-export-gate",
            &gate_bytes,
            &stopped,
        )?;
    }
    unchanged(&mut c, server, &side, &stopped)?;
    // A first pin has no gate to go back to.
    let old_gate = side
        .gate
        .as_ref()
        .filter(|_| gate_moves)
        .map(|g| (pinned(g), g.version.clone()));
    let previous = replaced(
        &mut c,
        &side,
        &version,
        &release.version,
        old_gate,
        &stopped,
    )?;
    c.run("recording the rollback", &previous.record(), &stopped)
        .map_err(|e| format!("{e}\nnothing switched or pinned"))?;
    let undo = if previous.run.is_some() || previous.gate.is_some() {
        format!("To undo: reg-run update {server} --rollback")
    } else {
        String::new()
    };
    apply(&mut c, server, &side, &change, &undo, &stopped)?;
    if !undo.is_empty() {
        println!("{undo}");
    }
    next(server, &side, &change);
    Ok(())
}

/// Puts back what the last update recorded (`update <server> --rollback`): its
/// reg-run, its gate, or both, the way `update` makes a change, then removes the
/// record, so a second rollback finds nothing.
///
/// # Errors
/// Why it stopped, nothing to roll back to included; nothing on the server changed
/// unless the error says so.
pub fn rollback(server: &str) -> Result<(), String> {
    let again = format!("reg-run update {server} --rollback");
    human(&again)?;
    let stop = signal::flag_on(&[SignalKind::interrupt(), SignalKind::terminate()]);
    let stopped = || stop.load(Ordering::Relaxed);
    let (mut c, side) = open(server, &stopped)?;
    let change = match side.previous.clone() {
        None => {
            return Err(format!(
                "nothing to roll back to on {server}: no update is recorded there (~/{PREVIOUS}), \
                 or the last one was rolled back already"
            ));
        }
        Some(Err(e)) => {
            return Err(format!(
                "~/{PREVIOUS} on {server} is damaged ({e}): nothing changed; fix or remove it \
                 there (each update writes a new one)"
            ));
        }
        Some(Ok(change)) => change,
    };
    // A gate-only rollback pins with the reg-run in place, which must run.
    if change.run.is_none() && side.version.is_none() {
        return Err(format!(
            "~/{BIN} on {server} is missing or does not run (`--version`), and the record \
             names only a gate, which that reg-run would pin: nothing changed"
        ));
    }
    if !ask(server, &side, &change, "Roll back", &stop)? {
        return Ok(());
    }
    unchanged(&mut c, server, &side, &stopped)?;
    apply(
        &mut c,
        server,
        &side,
        &change,
        &format!("To retry: {again}"),
        &stopped,
    )?;
    let done = Change {
        run: None,
        gate: None,
    };
    c.run("removing the rollback record", &done.record(), &stopped)
        .map_err(|e| {
            format!("{e}\n{server} is rolled back, but ~/{PREVIOUS} remains: remove it there")
        })?;
    next(server, &side, &change);
    Ok(())
}

/// A pin's binary, as the shell names it.
fn pinned(gate: &GateBinary) -> String {
    gate.binary.display().to_string()
}
