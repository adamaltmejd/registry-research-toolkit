//! The server config (DESIGN.md, "Humans"): TOML on the server, owned by the
//! runner's account. What grants lives only here: the projects, their data paths
//! and gate files, the gate binary's pin and the budget. Validated at start and on
//! reload (`SIGHUP`); an invalid file leaves the running config in place.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use reg_core::{is_sha256_hex, is_slug};
use serde::Deserialize;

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
/// version against every receipt.
#[derive(Debug, Deserialize)]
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
    /// The config at `path`.
    ///
    /// # Errors
    /// Why it cannot be read or is not a valid config.
    pub fn load(path: &Path) -> Result<Config, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let config: Config =
            toml::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))?;
        config
            .validate()
            .map_err(|e| format!("{}: {e}", path.display()))?;
        Ok(config)
    }

    /// A config from its text, as `serve` would take it (`update` reads the server's
    /// over ssh). The error never quotes the text.
    ///
    /// # Errors
    /// Why it is not a valid config.
    pub fn from_text(text: &str) -> Result<Config, String> {
        let config: Config = toml::from_str(text).map_err(|e| e.message().to_owned())?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), String> {
        if !self.state.is_absolute() || !self.gate.binary.is_absolute() {
            return Err("state and gate.binary must be absolute paths".into());
        }
        if !is_sha256_hex(&self.gate.sha256) {
            return Err("gate.sha256 is not a lowercase SHA-256".into());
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
