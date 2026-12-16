//! The server config (DESIGN.md, "Humans"): TOML on the server, owned by the
//! runner's account. What grants lives only here: the projects, their data paths
//! and gate files and the budget. The gate binary's pin is not in it: it is
//! `<state>/gate.json`, which only `reg-run gate pin` writes ("The gate pin"). Both
//! are read at start and on reload (`SIGHUP`); an invalid one leaves the running
//! config in place.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use reg_core::{is_sha256_hex, is_slug};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The runner's state folder: repositories, runs, caches, keys, the token
    /// and the sockets. Fixed for the life of the process.
    pub state: PathBuf,
    /// The jobs' `PATH`.
    pub path: String,
    pub budget: Budget,
    /// Days a run's working folders are kept, and an export awaits review, before
    /// they go and it expires (DESIGN.md, "Retention").
    pub retention_days: u32,
    /// The pinned gate, from `<state>/gate.json`: set by [`Config::load`], empty in a
    /// config read without it ([`Config::load_unpinned`], [`Config::from_text`]).
    #[serde(skip)]
    pub gate: GateBinary,
    pub projects: BTreeMap<String, Project>,
    /// Git dependencies (an R package the researcher maintains, say): each a bare
    /// repository a human pushes to, which an environment's sync reads in place of
    /// its URL, so building one never needs the URL's host.
    #[serde(default)]
    pub git_dependencies: BTreeMap<String, GitDependency>,
}

/// What runs at once may claim between them. The process backend has no hard
/// limits, so this is bookkeeping.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Budget {
    pub cpus: u32,
    #[serde(deserialize_with = "crate::project::memory")]
    pub memory: u64,
}

/// The gate binary, pinned: its SHA-256 is checked before each gate run, and its
/// version against every receipt. `<state>/gate.json`, written by `reg-run gate pin`.
#[derive(Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GateBinary {
    pub binary: PathBuf,
    pub sha256: String,
    pub version: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Project {
    /// The authoritative schema and policy files; a run's `[gate]` must name
    /// them exactly.
    pub schema: PathBuf,
    pub policy: PathBuf,
    /// The job's input data, one folder (`<data-root>/<project>`): `$REG_DATA`
    /// is this folder itself, organised as the project likes (`raw/`, `processed/`).
    /// Read-only to the job is the server setup's work: the runner does not own it.
    pub data: PathBuf,
    /// Whether an agent's run waits for a human before any of its code runs
    /// (DESIGN.md, "A run, start to end", 2). On unless the config turns it off: the
    /// process backend has no isolation.
    #[serde(default = "on")]
    pub start_approval: bool,
    /// The accounts that may approve or reject the project's exports.
    pub reviewers: Vec<String>,
    /// How the project's environment is built, where it has one.
    pub environment: Option<EnvConfig>,
}

/// A project's environment (DESIGN.md, "Package installs"): the runner stays
/// toolchain-blind; this names what it runs and where the library lands.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnvConfig {
    /// The toolchain's version, as the server's human writes it (`R 4.4.2`): part
    /// of the environment's key, so a new toolchain needs a new environment.
    pub toolchain: String,
    /// The sync command, run in a snapshot of the commit: `["rv", "sync", "--locked"]`.
    pub sync: Vec<String>,
    /// The variable that gives a job the library's path (`R_LIBS`); the path
    /// itself is the project's (`runner.toml`'s `[environment] library`).
    pub library_var: String,
    /// The package repository's hosts, the only ones the sync's proxy reaches.
    pub hosts: Vec<String>,
}

/// A git dependency: the URL the project's lockfile names.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitDependency {
    pub url: String,
}

impl Config {
    /// The config at `path` with its gate pin, as `serve` runs it.
    ///
    /// # Errors
    /// Why either cannot be read or is not valid, or that no gate is pinned.
    pub fn load(path: &Path) -> Result<Config, String> {
        let mut config = Config::load_unpinned(path)?;
        config.gate = GateBinary::read(&config.state)?.ok_or_else(|| {
            format!(
                "no gate is pinned in {}: run `reg-run gate pin <binary>`",
                config.state.display()
            )
        })?;
        Ok(config)
    }

    /// The config at `path` without its gate pin, for the commands that need only
    /// the state folder or the projects.
    ///
    /// # Errors
    /// Why it cannot be read or is not a valid config.
    pub fn load_unpinned(path: &Path) -> Result<Config, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        Config::from_text(&text).map_err(|e| format!("{}: {e}", path.display()))
    }

    /// A config from its text, as `serve` would take it (`update` reads the server's
    /// over ssh), without its gate pin. The error never quotes the text.
    ///
    /// # Errors
    /// Why it is not a valid config.
    pub fn from_text(text: &str) -> Result<Config, String> {
        // A config from before the pin file: named, since `deny_unknown_fields`
        // alone would not say what replaced it.
        if text
            .parse::<toml::Table>()
            .is_ok_and(|t| t.contains_key("gate"))
        {
            return Err("the gate is managed by `reg-run gate pin`; remove [gate]".into());
        }
        let config: Config = toml::from_str(text).map_err(|e| e.message().to_owned())?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), String> {
        if !self.state.is_absolute() {
            return Err("state must be an absolute path".into());
        }
        if self.budget.cpus == 0 || self.budget.memory == 0 {
            return Err("the budget must be above zero".into());
        }
        for (name, project) in &self.projects {
            if !is_slug(name) {
                return Err(format!("project name is not a slug: {name:?}"));
            }
            if [&project.schema, &project.policy, &project.data]
                .iter()
                .any(|p| !p.is_absolute())
            {
                return Err(format!("projects.{name}: paths must be absolute"));
            }
            if let Some(env) = &project.environment
                && (env.sync.is_empty() || env.hosts.is_empty() || env.library_var.is_empty())
            {
                return Err(format!(
                    "projects.{name}.environment: a sync command, hosts and a library variable"
                ));
            }
            // The library variable is set after the job's own: it must not replace
            // one (`REG_MODE=real`, say) or the scratch folders and `PATH`.
            if let Some(env) = &project.environment {
                let var = &env.library_var;
                if var.contains(['=', '\0']) {
                    return Err(format!(
                        "projects.{name}.environment.library_var: {var:?} is not a variable name"
                    ));
                }
                if crate::backend::JOB_VARS.contains(&var.as_str())
                    || ["PATH", "HOME", "TMPDIR", crate::backend::MARKER].contains(&var.as_str())
                {
                    return Err(format!(
                        "projects.{name}.environment.library_var: {var:?} is reserved: the runner sets it"
                    ));
                }
            }
        }
        for (name, dep) in &self.git_dependencies {
            if !is_slug(name) || self.projects.contains_key(name) {
                return Err(format!(
                    "git_dependencies.{name}: a slug that is not a project's"
                ));
            }
            if dep.url.is_empty() {
                return Err(format!("git_dependencies.{name}.url is empty"));
            }
        }
        Ok(())
    }
}

impl GateBinary {
    /// The pin file in the state folder `state`.
    #[must_use]
    pub fn path(state: &Path) -> PathBuf {
        state.join("gate.json")
    }

    /// The pin in `state`; `None` when there is none.
    ///
    /// # Errors
    /// Why the file cannot be read or is not a valid pin.
    pub fn read(state: &Path) -> Result<Option<GateBinary>, String> {
        let path = GateBinary::path(state);
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(format!("{}: {e}", path.display())),
        };
        GateBinary::from_text(&text)
            .map(Some)
            .map_err(|e| format!("{}: {e}", path.display()))
    }

    /// A pin from its text (`update` reads the server's over ssh).
    ///
    /// # Errors
    /// Why it is not a valid pin.
    pub fn from_text(text: &str) -> Result<GateBinary, String> {
        let pin: GateBinary = serde_json::from_str(text).map_err(|e| e.to_string())?;
        if !pin.binary.is_absolute() {
            return Err("binary must be an absolute path".into());
        }
        if !is_sha256_hex(&pin.sha256) {
            return Err("sha256 is not a lowercase SHA-256".into());
        }
        if pin.version.is_empty() || pin.version.contains(char::is_whitespace) {
            return Err("version is empty or has whitespace".into());
        }
        Ok(pin)
    }

    /// Pins `binary` in `state` (`reg-run gate pin`): its absolute path, its
    /// SHA-256, and the version its `--version` prints.
    ///
    /// # Errors
    /// Why the binary cannot be read or run, or the pin not written.
    pub fn pin(state: &Path, binary: &Path) -> Result<GateBinary, String> {
        let binary =
            std::fs::canonicalize(binary).map_err(|e| format!("{}: {e}", binary.display()))?;
        let bytes = std::fs::read(&binary).map_err(|e| format!("{}: {e}", binary.display()))?;
        let out = std::process::Command::new(&binary)
            .arg("--version")
            .env_clear()
            .output()
            .map_err(|e| format!("{} --version: {e}", binary.display()))?;
        let version = String::from_utf8_lossy(&out.stdout)
            .trim()
            .strip_prefix("reg-export-gate ")
            .filter(|v| out.status.success() && !v.is_empty() && !v.contains(char::is_whitespace))
            .map(str::to_owned)
            .ok_or_else(|| {
                format!(
                    "{} is not a reg-export-gate: its --version does not print `reg-export-gate <version>`",
                    binary.display()
                )
            })?;
        let pin = GateBinary {
            binary,
            sha256: reg_core::sha256_hex(&bytes),
            version,
        };
        let mut text = serde_json::to_string_pretty(&pin).map_err(|e| e.to_string())?;
        text.push('\n');
        crate::fsx::write_private(&GateBinary::path(state), text.as_bytes())
            .map_err(|e| format!("{}: {e}", GateBinary::path(state).display()))?;
        Ok(pin)
    }
}

/// The config path: `--config`, else `$REG_RUN_CONFIG`, else
/// `~/.config/reg-run/server.toml`.
#[must_use]
pub fn path(flag: Option<PathBuf>) -> PathBuf {
    flag.or_else(|| std::env::var_os("REG_RUN_CONFIG").map(PathBuf::from))
        .unwrap_or_else(|| {
            let home = std::env::var_os("HOME").unwrap_or_default();
            Path::new(&home).join(".config/reg-run/server.toml")
        })
}

fn on() -> bool {
    true
}
