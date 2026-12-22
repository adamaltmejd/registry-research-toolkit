//! The server config (DESIGN.md, "Humans"): TOML on the server, owned by the
//! runner's account. What grants lives only here: the projects, their data paths
//! and gate files and the budget. The gate binary's pin is not in it: it is
//! `<state>/gate.json`, which only `reg-run gate pin` writes ("The gate pin"), with
//! the stock schema and policy the gate ships, installed beside it. Both are read at
//! start and on reload (`SIGHUP`); an invalid one leaves the running config in place.

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::path::{Component, Path, PathBuf};

use reg_core::{is_sha256_hex, is_slug, sha256_hex};
use serde::{Deserialize, Serialize};

use crate::backend::{BaseEnv, End, Step};
use crate::fsx;
use crate::gate::{COMPLETED, STOPPED};
use crate::status::{MAX_MESSAGE, is_message};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The runner's state folder: repositories, runs, caches, keys, the laptop
    /// sessions and the sockets. Fixed for the life of the process.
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
    /// The stock files the pinned gate ships, from the same pin; empty without it.
    #[serde(skip)]
    pub stock: Vec<StockFile>,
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
/// version against every receipt. From `<state>/gate.json` ([`GatePin`]), written by
/// `reg-run gate pin`.
#[derive(Debug, Default, PartialEq)]
pub struct GateBinary {
    pub binary: PathBuf,
    pub sha256: String,
    pub version: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Project {
    /// The authoritative schema and policy files, each a stock name or an absolute
    /// path ([`GateFile`]); a run's `[gate]` must name them exactly. Both or neither:
    /// a project with neither runs only jobs that export nothing.
    pub schema: Option<GateFile>,
    pub policy: Option<GateFile>,
    /// The job's input data, one folder (`<data-root>/<project>`): `$REG_DATA`
    /// is this folder itself, organised as the project likes (`raw/`, `processed/`).
    /// Read-only to the job is the server setup's work: the runner does not own it.
    pub data: PathBuf,
    /// The project's output folder (DESIGN.md, "Output folders"): `$REG_OUTPUT` in
    /// every real run that declares `output = true` in `runner.toml`, kept across
    /// runs. The runner never reads, lists, cleans or serves it; the server's human
    /// makes it, as with `data`.
    pub output: Option<PathBuf>,
    /// Whether a run waits for a human before any of its code runs
    /// (DESIGN.md, "A run, start to end", 2). On unless the config turns it off: the
    /// process backend has no isolation.
    #[serde(default = "on")]
    pub start_approval: bool,
    /// The accounts that may approve or reject the project's exports.
    pub reviewers: Vec<String>,
    /// How the project's environment is built, where it has one.
    pub environment: Option<EnvConfig>,
    /// What a job's exit code says (DESIGN.md, "Job messages"): a short slug for a
    /// code from 10 to 29, the admin's words, which reach the agent without review.
    #[serde(default)]
    pub messages: BTreeMap<String, String>,
}

/// A project's schema or policy (DESIGN.md, "The gate"): a stock file by its name
/// (`aggregates-min10`), one the pinned gate ships, or a hand-written file by its
/// absolute path. There is no default: the server's admin names one per project.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "String")]
pub enum GateFile {
    Stock(String),
    Path(PathBuf),
}

impl From<String> for GateFile {
    /// Any other text is a stock name, which [`Config::from_text`] holds to a slug.
    fn from(text: String) -> GateFile {
        if text.starts_with('/') {
            GateFile::Path(PathBuf::from(text))
        } else {
            GateFile::Stock(text)
        }
    }
}

/// Where a gate file came from: the pinned gate's stock files or the admin's path.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Stock,
    Path,
}

impl Source {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Source::Stock => "stock",
            Source::Path => "path",
        }
    }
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
        let pin = GatePin::read(&config.state)?.ok_or_else(|| {
            format!(
                "no gate is pinned in {}: run `reg-run gate pin <binary>`",
                config.state.display()
            )
        })?;
        unshipped(&config.projects, &pin.stock, &pin.version)?;
        config.stock = pin.stock;
        config.gate = GateBinary {
            binary: pin.binary,
            sha256: pin.sha256,
            version: pin.version,
        };
        Ok(config)
    }

    /// Where the project's `kind` file (`schema` or `policy`) is read, and from what:
    /// a stock file in the pin's folder, or the configured path. `None` for a stock
    /// name the pin does not list, which [`Config::load`] refuses.
    #[must_use]
    pub fn locate(&self, file: &GateFile, kind: &str) -> Option<(PathBuf, Source)> {
        match file {
            GateFile::Path(path) => Some((path.clone(), Source::Path)),
            GateFile::Stock(name) => self
                .stock
                .iter()
                .find(|s| s.file == kind && s.name == *name)
                .map(|s| (GatePin::stock_path(&self.state, &s.sha256), Source::Stock)),
        }
    }

    /// The bytes of the project's `kind` file (`schema` or `policy`) and where they
    /// came from: the configured path's, or the stock file's installed copy, only
    /// while it still holds the bytes the pin lists for it (its SHA-256, role, name
    /// and version), so another file put under that name never passes as stock.
    /// `None` when they cannot be read or are not the listed ones.
    #[must_use]
    pub fn read_gate_file(&self, file: &GateFile, kind: &str) -> (Option<Vec<u8>>, Source) {
        let name = match file {
            GateFile::Path(path) => return (std::fs::read(path).ok(), Source::Path),
            GateFile::Stock(name) => name,
        };
        let bytes = self
            .stock
            .iter()
            .find(|s| s.file == kind && s.name == *name)
            .and_then(|s| {
                let bytes = std::fs::read(GatePin::stock_path(&self.state, &s.sha256)).ok()?;
                let id = crate::project::identify(&bytes)?;
                (sha256_hex(&bytes) == s.sha256
                    && (id.file, id.name.as_str(), id.version) == (kind, name.as_str(), s.version))
                    .then_some(bytes)
            });
        (bytes, Source::Stock)
    }

    /// The config at `path` without its gate pin, for the server's commands that need
    /// only the state folder or the projects. Unlike [`Config::from_text`], it checks
    /// the disk: `state` has no link in any part, before anything writes through it.
    ///
    /// # Errors
    /// Why it cannot be read or is not a valid config.
    pub fn load_unpinned(path: &Path) -> Result<Config, String> {
        let shown = |e: String| format!("{}: {e}", path.display());
        let text = std::fs::read_to_string(path).map_err(|e| shown(e.to_string()))?;
        let config = Config::from_text(&text).map_err(shown)?;
        crate::folders::plain_on_disk("state", &config.state).map_err(shown)?;
        Ok(config)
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
        plain_form("state", &self.state)?;
        if self.budget.cpus == 0 || self.budget.memory == 0 {
            return Err("the budget must be above zero".into());
        }
        for (name, project) in &self.projects {
            if !is_slug(name) {
                return Err(format!("project name is not a slug: {name:?}"));
            }
            plain_form(&format!("projects.{name}.data"), &project.data)?;
            if let Some(output) = &project.output {
                plain_form(&format!("projects.{name}.output"), output)?;
            }
            // The job writes its output folder: never over the runner's state, and
            // never into the folder it reads.
            if let Some(output) = &project.output {
                if overlaps(output, &self.state) {
                    return Err(format!(
                        "projects.{name}.output overlaps state: neither may hold the other"
                    ));
                }
                if overlaps(output, &project.data) {
                    return Err(format!(
                        "projects.{name}.output overlaps its data: neither may hold the other"
                    ));
                }
            }
            for (code, message) in &project.messages {
                let listed = code.parse::<i32>().is_ok_and(|n| {
                    (COMPLETED.contains(&n) || STOPPED.contains(&n)) && n.to_string() == *code
                });
                if !listed {
                    return Err(format!(
                        "projects.{name}.messages: {code:?} is not an exit code from 10 to 29"
                    ));
                }
                if !is_message(message) {
                    return Err(format!(
                        "projects.{name}.messages.{code}: {message:?} is not a slug of at most {MAX_MESSAGE} characters"
                    ));
                }
            }
            if project.schema.is_some() != project.policy.is_some() {
                return Err(format!(
                    "projects.{name}: give both schema and policy, or neither"
                ));
            }
            for (kind, file) in [("schema", &project.schema), ("policy", &project.policy)] {
                if let Some(GateFile::Stock(stock)) = file
                    && !is_slug(stock)
                {
                    return Err(format!(
                        "projects.{name}.{kind}: {stock:?} is neither a stock file's name (a slug, such as aggregates) nor an absolute path"
                    ));
                }
                if let Some(GateFile::Path(path)) = file {
                    plain_form(&format!("projects.{name}.{kind}"), path)?;
                }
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

/// Every stock name a project in `projects` gives that `stock`, the list of gate
/// `version`, does not ship, as one refusal.
///
/// # Errors
/// The refusal, naming each project file.
pub fn unshipped(
    projects: &BTreeMap<String, Project>,
    stock: &[StockFile],
    version: &str,
) -> Result<(), String> {
    let missing: Vec<String> = projects
        .iter()
        .flat_map(|(p, project)| {
            [("schema", &project.schema), ("policy", &project.policy)]
                .into_iter()
                .filter_map(move |(kind, file)| match file {
                    Some(GateFile::Stock(name))
                        if !stock.iter().any(|s| s.file == kind && s.name == *name) =>
                    {
                        Some(format!("projects.{p}.{kind} names stock {name}"))
                    }
                    _ => None,
                })
        })
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(format!(
        "{}, which gate {version} does not ship",
        missing.join("; ")
    ))
}

impl GateBinary {
    /// The pin file in the state folder `state`.
    #[must_use]
    pub fn path(state: &Path) -> PathBuf {
        state.join("gate.json")
    }

    /// A pin's text as `update` reads the server's over ssh: the binary it names,
    /// and its stock list, `None` for a pin written before stock lists (of any
    /// release, which `update` must still read).
    ///
    /// # Errors
    /// Why it is not a valid pin, a malformed stock list included.
    pub fn from_text(text: &str) -> Result<(GateBinary, Option<Vec<StockFile>>), String> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct PinFile {
            binary: PathBuf,
            sha256: String,
            version: String,
            // Only an omitted list is absent: `null` is malformed, as is `[]` below.
            #[serde(default, deserialize_with = "present")]
            stock: Option<Vec<StockFile>>,
        }
        fn present<'de, D: serde::Deserializer<'de>>(
            d: D,
        ) -> Result<Option<Vec<StockFile>>, D::Error> {
            Vec::deserialize(d).map(Some)
        }
        let pin: PinFile = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let gate = GateBinary {
            binary: pin.binary,
            sha256: pin.sha256,
            version: pin.version,
        };
        if !gate.binary.is_absolute() {
            return Err("binary must be an absolute path".into());
        }
        if !is_sha256_hex(&gate.sha256) {
            return Err("sha256 is not a lowercase SHA-256".into());
        }
        if gate.version.is_empty() || gate.version.contains(char::is_whitespace) {
            return Err("version is empty or has whitespace".into());
        }
        if pin.stock.as_ref().is_some_and(Vec::is_empty) {
            return Err("the stock list is empty".into());
        }
        for (i, s) in pin.stock.iter().flatten().enumerate() {
            if !matches!(s.file.as_str(), "schema" | "policy")
                || !is_slug(&s.name)
                || !is_sha256_hex(&s.sha256)
            {
                return Err(format!("stock entry {} is not a stock file", i + 1));
            }
            if pin
                .stock
                .iter()
                .flatten()
                .take(i)
                .any(|t| t.file == s.file && t.name == s.name)
            {
                return Err(format!("stock lists {} {} twice", s.file, s.name));
            }
        }
        Ok((gate, pin.stock))
    }
}

/// The folder of the state folder the stock files are installed in, each as
/// `<sha256>.json`, read-only. `simplify:` never pruned (a few KB a gate release);
/// prune the files no pin lists if the folder ever grows past a few hundred.
const GATE_FILES: &str = "gate-files";

/// One stock file a pinned gate ships (DESIGN.md, "The gate pin"): its role
/// (`schema` or `policy`), its own `name` and `version`, and the SHA-256 it is
/// installed under.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StockFile {
    pub file: String,
    pub name: String,
    pub version: u64,
    pub sha256: String,
}

/// `<state>/gate.json`: the pinned gate binary and the stock files it ships.
#[derive(Debug, PartialEq, Serialize)]
pub struct GatePin {
    pub binary: PathBuf,
    pub sha256: String,
    pub version: String,
    pub stock: Vec<StockFile>,
}

/// A gate checked for pinning ([`GatePin::stage`]): its binary, version and stock
/// files with their bytes, nothing written yet.
pub struct Staged {
    pin: GatePin,
    files: Vec<(StockFile, Vec<u8>)>,
}

impl GatePin {
    /// Where the stock file of SHA-256 `sha256` is installed in `state`.
    #[must_use]
    pub fn stock_path(state: &Path, sha256: &str) -> PathBuf {
        state.join(GATE_FILES).join(format!("{sha256}.json"))
    }

    /// The pin in `state`; `None` when there is none.
    ///
    /// # Errors
    /// Why the file cannot be read or is not a valid pin, one without a stock list
    /// (written before the stock files) included: pin the gate again.
    pub fn read(state: &Path) -> Result<Option<GatePin>, String> {
        let path = GateBinary::path(state);
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(format!("{}: {e}", path.display())),
        };
        let pinned = GateBinary::from_text(&text).and_then(|(gate, stock)| {
            Ok(GatePin {
                binary: gate.binary,
                sha256: gate.sha256,
                version: gate.version,
                stock: stock.ok_or("no stock list (a pin from before stock files)")?,
            })
        });
        pinned.map(Some).map_err(|e| {
            format!(
                "{}: {e}: pin the gate with `reg-run gate pin <binary>`",
                path.display()
            )
        })
    }

    /// The first half of `reg-run gate pin`, which writes nothing: `binary`'s
    /// absolute path, its SHA-256, the version its `--version` prints, and the stock
    /// files its `stock` writes into a scratch folder of the system's. Refused when
    /// a project of `projects` names a stock file it does not ship.
    ///
    /// # Errors
    /// Why the binary cannot be read or run, or a project's stock name it lacks.
    pub fn stage(binary: &Path, projects: &BTreeMap<String, Project>) -> Result<Staged, String> {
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
        let scratch =
            fsx::scratch_dir("reg-run-stock").map_err(|e| format!("a scratch folder: {e}"))?;
        let files = stock(&binary, &scratch.join("stock"), BaseEnv::Empty);
        let _ = fsx::remove(&scratch);
        let files = files?;
        let list: Vec<StockFile> = files.iter().map(|(s, _)| s.clone()).collect();
        unshipped(projects, &list, &version)?;
        Ok(Staged {
            pin: GatePin {
                binary,
                sha256: sha256_hex(&bytes),
                version,
                stock: list,
            },
            files,
        })
    }

    /// The stock list as one line, with the version each file had in `old` where it
    /// changed: `stock: schema aggregates 5, policy aggregates-min10 6 → 7`. A file
    /// `old` lists and this pin does not is `→ none`.
    #[must_use]
    pub fn stock_line(&self, old: Option<&GatePin>) -> String {
        let before = |s: &StockFile| {
            old.and_then(|o| {
                o.stock
                    .iter()
                    .find(|t| t.file == s.file && t.name == s.name)
            })
            .map(|t| t.version)
        };
        let mut parts: Vec<String> = self
            .stock
            .iter()
            .map(|s| match before(s) {
                Some(v) if v != s.version => format!("{} {} {v} → {}", s.file, s.name, s.version),
                _ => format!("{} {} {}", s.file, s.name, s.version),
            })
            .collect();
        for t in old.map_or(&[][..], |o| &o.stock) {
            if !self
                .stock
                .iter()
                .any(|s| s.file == t.file && s.name == t.name)
            {
                parts.push(format!("{} {} {} → none", t.file, t.name, t.version));
            }
        }
        format!("stock: {}", parts.join(", "))
    }
}

impl Staged {
    /// The second half of `reg-run gate pin`: each stock file installed in `state` as
    /// `gate-files/<sha256>.json`, then the pin written. An installed file is kept
    /// only when it is a regular file with these bytes and no write bits; anything
    /// else at its name is replaced.
    ///
    /// # Errors
    /// Why the files or the pin cannot be written.
    pub fn install(self, state: &Path) -> Result<GatePin, String> {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = state.join(GATE_FILES);
        let io = |e: std::io::Error| format!("{}: {e}", dir.display());
        std::fs::create_dir_all(&dir).map_err(io)?;
        for (s, bytes) in &self.files {
            let path = GatePin::stock_path(state, &s.sha256);
            let sound = std::fs::symlink_metadata(&path)
                .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o222 == 0)
                && std::fs::read(&path).is_ok_and(|b| sha256_hex(&b) == s.sha256);
            if sound {
                continue;
            }
            fsx::remove(&path).map_err(io)?;
            fsx::write_new(&path, bytes, 0o444).map_err(io)?;
        }
        let mut text = serde_json::to_string_pretty(&self.pin).map_err(|e| e.to_string())?;
        text.push('\n');
        fsx::write_private(&GateBinary::path(state), text.as_bytes())
            .map_err(|e| format!("{}: {e}", GateBinary::path(state).display()))?;
        Ok(self.pin)
    }
}

/// The stock files gate `binary` ships: its `stock --out` run into `out` (which must
/// not exist) under the gate's config-check time limit, each file read back as a
/// gate file ([`crate::project::identify`]), no role and name twice. The schema
/// first, then the policy, each by name, with the bytes.
///
/// # Errors
/// Why the gate wrote no stock files (a gate before 0.14.0 has no `stock`), or which
/// file is not one.
pub fn stock(
    binary: &Path,
    out: &Path,
    base_env: BaseEnv,
) -> Result<Vec<(StockFile, Vec<u8>)>, String> {
    let shown = binary.display();
    let null = Some(PathBuf::from("/dev/null"));
    let step = Step {
        argv: vec![
            fsx::utf8(binary).map_err(|e| e.to_string())?,
            "stock".into(),
            "--out".into(),
            fsx::utf8(out).map_err(|e| e.to_string())?,
        ],
        cwd: PathBuf::from("/"),
        base_env,
        env: Vec::new(),
        timeout: crate::gate::CONFIG_TIMEOUT,
        stdout: null.clone(),
        stderr: null,
    };
    match crate::backend::supervise(&step, &|| false, &mut |_| {}) {
        Ok(End::Exited { code: 0 }) => {}
        Ok(end) => {
            return Err(format!(
                "{shown} stock did not write its stock files ({end:?}): reg-run needs a gate that ships them (0.14.0 or later)"
            ));
        }
        Err(e) => return Err(format!("{shown} stock: {e}")),
    }
    let mut files = Vec::new();
    let entries = std::fs::read_dir(out).map_err(|e| format!("{shown} stock: {e}"))?;
    for entry in entries {
        let entry = entry.map_err(|e| format!("{shown} stock: {e}"))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let bad = |why: &str| format!("{shown} stock wrote {name:?}, which {why}");
        if !entry.file_type().is_ok_and(|t| t.is_file()) {
            return Err(bad("is not a file"));
        }
        let bytes = std::fs::read(entry.path()).map_err(|e| bad(&e.to_string()))?;
        let Some(id) = crate::project::identify(&bytes) else {
            return Err(bad(
                "is not a schema or policy with a slug name and an integer version",
            ));
        };
        files.push((
            StockFile {
                file: id.file.to_owned(),
                name: id.name,
                version: id.version,
                sha256: sha256_hex(&bytes),
            },
            bytes,
        ));
    }
    // The schema before the policy, as the config and runner.toml give them.
    let key = |s: &StockFile| (s.file != "schema", s.name.clone());
    files.sort_by_key(|(s, _)| key(s));
    if let Some(w) = files.windows(2).find(|w| key(&w[0].0) == key(&w[1].0)) {
        return Err(format!(
            "{shown} stock wrote {} {} twice",
            w[0].0.file, w[0].0.name
        ));
    }
    if files.is_empty() {
        return Err(format!("{shown} stock wrote no stock files"));
    }
    Ok(files)
}

/// reg-run's folder (DESIGN.md, "The config folder"), on the laptop and the server
/// alike: `$XDG_CONFIG_HOME/reg-run` when that is set, non-empty and absolute (the XDG
/// spec says to ignore a relative one), else `$HOME/.config/reg-run`. On every OS,
/// macOS included.
///
/// # Errors
///
/// When neither gives an absolute folder, or the folder is not a plain path
/// ([`plain`]).
pub fn dir_in(xdg_config_home: Option<&OsStr>, home: Option<&OsStr>) -> Result<PathBuf, String> {
    let dir = match absolute(xdg_config_home) {
        Some(base) => base.join("reg-run"),
        None => absolute(home)
            .map(|h| h.join(".config/reg-run"))
            .ok_or("HOME is not set to an absolute folder")?,
    };
    plain(&lexical(&dir))
}

/// `path` with repeated slashes, `.` and `..` resolved by the text alone: the deny
/// rules match the printed folder literally, and a path is checked here that may be
/// another machine's (`update`).
fn lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for part in path.components() {
        match part {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other),
        }
    }
    out
}

/// `dir` when its path is plain: UTF-8, no whitespace and no glob character
/// (`* ? [ ] { }`), and two parts or more. The project-setup skill's deny rules name
/// the folder literally and by its last two parts, which anything else would make miss.
///
/// # Errors
///
/// A path that is not plain, with the fix.
pub fn plain(dir: &Path) -> Result<PathBuf, String> {
    let ok = dir
        .components()
        .filter(|c| matches!(c, Component::Normal(_)))
        .count()
        >= 2
        && dir
            .to_str()
            .is_some_and(|d| !d.contains(|c: char| c.is_whitespace() || "*?[]{}".contains(c)));
    if ok {
        Ok(dir.to_owned())
    } else {
        Err(format!(
            "reg-run's folder {} is not a plain path (UTF-8, two parts or more, no whitespace, \
             no * ? [ ] {{ }}): set XDG_CONFIG_HOME to a folder whose path is",
            dir.display()
        ))
    }
}

/// `dir` with its symlinks resolved: the deepest ancestor that exists, canonical, with
/// the rest joined. A folder under a linked `~/.config` (a dotfiles repository) is
/// also reachable by this path, which the deny rules must name too.
///
/// # Errors
///
/// As [`plain`], for the resolved path.
pub fn real(dir: &Path) -> Result<PathBuf, String> {
    let mut rest = Vec::new();
    let mut base = dir;
    let canonical = loop {
        if let Ok(c) = std::fs::canonicalize(base) {
            break c;
        }
        match (base.file_name(), base.parent()) {
            (Some(name), Some(parent)) => {
                rest.push(name);
                base = parent;
            }
            _ => break base.to_owned(),
        }
    };
    plain(&rest.iter().rev().fold(canonical, |p, name| p.join(name)))
}

fn absolute(value: Option<&OsStr>) -> Option<&Path> {
    value.map(Path::new).filter(|p| p.is_absolute())
}

/// [`dir_in`] for this process's environment.
///
/// # Errors
///
/// As [`dir_in`].
pub fn dir() -> Result<PathBuf, String> {
    dir_in(
        std::env::var_os("XDG_CONFIG_HOME").as_deref(),
        std::env::var_os("HOME").as_deref(),
    )
}

/// The config path from its sources: `--config`, else `$REG_RUN_CONFIG`, else
/// `server.toml` in the folder ([`dir_in`]). The one rule for this process and for a
/// running runner read from `/proc` (`runners`) or over ssh (`update`).
///
/// # Errors
///
/// As [`dir_in`], when the folder is needed.
pub fn path_in(
    flag: Option<PathBuf>,
    reg_run_config: Option<&OsStr>,
    xdg_config_home: Option<&OsStr>,
    home: Option<&OsStr>,
) -> Result<PathBuf, String> {
    match flag.or_else(|| reg_run_config.map(PathBuf::from)) {
        Some(path) => Ok(path),
        None => Ok(dir_in(xdg_config_home, home)?.join("server.toml")),
    }
}

/// [`path_in`] for this process's environment.
///
/// # Errors
///
/// As [`path_in`].
pub fn path(flag: Option<PathBuf>) -> Result<PathBuf, String> {
    path_in(
        flag,
        std::env::var_os("REG_RUN_CONFIG").as_deref(),
        std::env::var_os("XDG_CONFIG_HOME").as_deref(),
        std::env::var_os("HOME").as_deref(),
    )
}

/// Maximum byte length of a configured plain path (enforced identically at config
/// load and in `WaitReason::well_formed`).
pub const MAX_PATH_BYTES: usize = 4096;

/// Refuses `path`, the config's `field`, unless it is absolute, UTF-8 with no
/// control characters, at most [`MAX_PATH_BYTES`] bytes, and written in plain form:
/// no `.` or `..`, no doubled or trailing `/`, so [`overlaps`] can compare it as
/// written and status answers never emit a path `wait` rejects. The server also
/// refuses a link in any part of it (`folders`).
///
/// # Errors
/// Naming `field`, with the plain spelling when the text alone gives it (no `..`,
/// which a link could make mean another folder).
pub fn plain_form(field: &str, path: &Path) -> Result<(), String> {
    let text = path
        .to_str()
        .filter(|s| !s.chars().any(char::is_control))
        .ok_or_else(|| {
            format!(
                "{field} ({}) must be a UTF-8 path with no control characters",
                path.display()
            )
        })?;
    if text.len() > MAX_PATH_BYTES {
        return Err(format!("{field} is longer than {MAX_PATH_BYTES} bytes"));
    }
    // For an absolute path, `components` drops every `.` and doubled or trailing `/`.
    let spelled: PathBuf = path.components().collect();
    let up = path.components().any(|c| c == Component::ParentDir);
    if path.is_absolute() && !up && spelled.as_os_str() == text {
        return Ok(());
    }
    let instead = if path.is_absolute() && !up {
        format!(": write {}", spelled.display())
    } else {
        String::new()
    };
    Err(format!(
        "{field} ({}) must be an absolute path in plain form: no `.`, `..`, doubled or trailing `/`{instead}",
        path.display()
    ))
}

/// Whether `a` and `b` are one folder or one holds the other, by their components.
#[must_use]
pub fn overlaps(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

fn on() -> bool {
    true
}
