//! A project's committed `runner.toml` (DESIGN.md, "Projects declare environment and
//! jobs"): what the project expects of the gate, and its jobs. Agents write it, so
//! nothing in it grants anything.

use std::collections::BTreeMap;
use std::time::Duration;

use reg_core::{is_sha256_hex, is_slug, sha256_hex};
use serde::{Deserialize, Serialize};

use crate::config::Source;
use crate::status::Status;

/// The file's name at the project's root.
pub const RUNNER_TOML: &str = "runner.toml";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerToml {
    /// The schema and policy an exporting job is gated under; a project whose jobs
    /// export nothing needs none.
    pub gate: Option<GateSpec>,
    /// Whether the project uses an output folder: its runs get `$REG_OUTPUT` only when
    /// it says so (and on the server, the config gives one). Off by default, so a
    /// branch from before output folders, whose staging code may empty `$REG_OUTPUT`,
    /// never gets one.
    #[serde(default)]
    pub output: bool,
    pub jobs: BTreeMap<String, Job>,
    /// The project's environment, where the server builds one.
    pub environment: Option<Environment>,
}

/// What the project's environment is built from and where its library lives: the
/// lockfile, whose SHA-256 is part of the environment's key, and the library
/// folder the project's own activation reads (rv's `.Rprofile`).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Environment {
    /// The lockfile's path in the project, such as `rv.lock`.
    pub lockfile: String,
    /// The library folder's path in the project, such as `rv/library`: the sync
    /// writes it, and a run finds the built one there, read-only.
    pub library: String,
}

/// The schema and policy the project expects; the files that count are the
/// server's, checked against these ([`pinned`]).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateSpec {
    pub schema: Pin,
    pub policy: Pin,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pin {
    pub name: String,
    pub version: u64,
    pub sha256: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Job {
    /// A shell command line, run by `/bin/sh -c` in the snapshot.
    pub run: String,
    /// A shell command line printing the job's step names, one per line, run with no
    /// data before the job. Without it the job starts straight away and has no step
    /// list.
    pub validate: Option<String>,
    /// The cache the job uses, a slug; the job's own name when absent. Jobs naming
    /// the same cache share it.
    pub cache: Option<String>,
    /// Budget bookkeeping on the process backend, which has no hard limits.
    pub cpus: u32,
    #[serde(deserialize_with = "memory")]
    pub memory: u64,
    #[serde(deserialize_with = "timeout")]
    pub timeout: Duration,
    /// Whether the job exports through the gate (DESIGN.md, "The job's contract"). A
    /// job that does not gets no `$REG_EXPORT` or `$REG_KEYS`, and ends `finished`
    /// when it succeeds, with nothing to release.
    #[serde(default = "on")]
    pub export: bool,
}

impl Job {
    /// The name of the cache job `name` uses: its `cache`, or its own name.
    #[must_use]
    pub fn cache_name<'a>(&'a self, name: &'a str) -> &'a str {
        self.cache.as_deref().unwrap_or(name)
    }
}

impl RunnerToml {
    /// The parsed file, or why it is not one. Names are slugs and digests are
    /// lowercase SHA-256 hex.
    ///
    /// # Errors
    /// When the text is not a valid `runner.toml`.
    pub fn parse(text: &str) -> Result<Self, String> {
        let parsed: RunnerToml = toml::from_str(text).map_err(|e| e.to_string())?;
        for (what, pin) in parsed
            .gate
            .iter()
            .flat_map(|g| [("schema", &g.schema), ("policy", &g.policy)])
        {
            if !is_slug(&pin.name) {
                return Err(format!("gate.{what}.name is not a slug: {:?}", pin.name));
            }
            if !is_sha256_hex(&pin.sha256) {
                return Err(format!("gate.{what}.sha256 is not a lowercase SHA-256"));
            }
        }
        if let Some(env) = &parsed.environment {
            // Plain names joined by `/`, written as `Path` would give them back: no
            // leading, doubled or trailing slash (`components()` drops a trailing one,
            // where a link could not be made), and no `.` or `..`.
            let plain = |path: &str| {
                path.split('/')
                    .all(|part| !part.is_empty() && part != "." && part != "..")
            };
            if !plain(&env.lockfile) || !plain(&env.library) {
                return Err(
                    "environment.lockfile and environment.library must be plain paths inside the project, such as rv/library"
                        .into(),
                );
            }
        }
        for (name, job) in &parsed.jobs {
            if !is_slug(name) {
                return Err(format!("job name is not a slug: {name:?}"));
            }
            if job.cpus == 0 {
                return Err(format!("jobs.{name}.cpus must be at least 1"));
            }
            if let Some(cache) = &job.cache
                && !is_slug(cache)
            {
                return Err(format!("jobs.{name}.cache is not a slug: {cache:?}"));
            }
        }
        Ok(parsed)
    }
}

fn on() -> bool {
    true
}

/// `64G`: a whole number and a binary unit, `K`, `M`, `G` or `T`.
pub(crate) fn memory<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    let text = String::deserialize(d)?;
    let unit = |c| match c {
        'K' => Some(1u64 << 10),
        'M' => Some(1 << 20),
        'G' => Some(1 << 30),
        'T' => Some(1 << 40),
        _ => None,
    };
    amount(&text, unit)
        .filter(|&b| b > 0)
        .ok_or_else(|| serde::de::Error::custom(format!("memory {text:?}: write it as 64G")))
}

/// `12h`: a whole number and a unit, `s`, `m`, `h` or `d`.
fn timeout<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
    let text = String::deserialize(d)?;
    let unit = |c| match c {
        's' => Some(1u64),
        'm' => Some(60),
        'h' => Some(3600),
        'd' => Some(86_400),
        _ => None,
    };
    amount(&text, unit)
        .filter(|&s| s > 0)
        .map(Duration::from_secs)
        .ok_or_else(|| serde::de::Error::custom(format!("timeout {text:?}: write it as 12h")))
}

fn amount(text: &str, unit: impl Fn(char) -> Option<u64>) -> Option<u64> {
    let last = text.chars().last()?;
    let digits = &text[..text.len() - last.len_utf8()];
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse::<u64>().ok()?.checked_mul(unit(last)?)
}

/// Why a gate file is not the one `[gate]` pins (DESIGN.md, "The gate"): which file,
/// where the server takes it from, and why, with both hashes; when the server's file
/// is another version or another file, both names and versions. Hashes, a closed
/// role and toolkit names and versions, never a path or a value, so the agent's
/// status may carry it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Mismatch {
    /// `schema` or `policy`.
    pub file: String,
    /// `stock` (a file the server's pinned gate ships) or `path` (a file the
    /// server's admin wrote).
    // Defaulted, empty, only in a run record from through 0.114.0: not well-formed,
    // so the runner drops it at start rather than refusing to load the record and so
    // to start. Remove the default once no `runs/*/run.json` on a server has a
    // mismatch without it: retention keeps every record.
    #[serde(default)]
    #[schema(required = true)]
    pub source: String,
    /// `unreadable` (missing or not JSON), `sha256` (other bytes under the pinned
    /// name and version, or a file without them), `name_version` (the pinned bytes,
    /// but not the `name` and `version` the pin gives), `project_behind` (the server's
    /// file is a newer version of the pinned one), `server_behind` (an older one) or
    /// `name` (another file).
    pub reason: String,
    /// The file's SHA-256; absent when it cannot be read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// The SHA-256 `runner.toml` pins.
    pub pinned_sha256: String,
    /// The server file's own `name` and `version`, and the pin's: only beside
    /// `project_behind`, `server_behind` and `name`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_version: Option<u64>,
}

/// The reasons that name both files.
const NAMED: [&str; 3] = ["project_behind", "server_behind", "name"];

impl Mismatch {
    /// Whether it has a shape [`pinned`] gives, for a reader without the files.
    #[must_use]
    pub fn well_formed(&self) -> bool {
        let sha256 = self.sha256.as_deref();
        let named = match (
            self.name.as_deref(),
            self.version,
            self.pinned_name.as_deref(),
            self.pinned_version,
        ) {
            (None, None, None, None) => !NAMED.contains(&self.reason.as_str()),
            (Some(name), Some(v), Some(pinned), Some(pv)) if is_slug(name) && is_slug(pinned) => {
                match self.reason.as_str() {
                    "project_behind" => name == pinned && v > pv,
                    "server_behind" => name == pinned && v < pv,
                    "name" => name != pinned,
                    _ => false,
                }
            }
            _ => false,
        };
        matches!(self.file.as_str(), "schema" | "policy")
            && matches!(self.source.as_str(), "stock" | "path")
            && match self.reason.as_str() {
                // A file that cannot be read has no digest; one not JSON has.
                "unreadable" => sha256.is_none_or(is_sha256_hex),
                "sha256" | "name_version" | "project_behind" | "server_behind" | "name" => {
                    sha256.is_some_and(is_sha256_hex)
                }
                _ => false,
            }
            && named
            && is_sha256_hex(&self.pinned_sha256)
    }

    /// One line for a human: the file, what differs, and both hashes, or both names
    /// and versions.
    #[must_use]
    pub fn describe(&self) -> String {
        let (file, pinned) = (&self.file, &self.pinned_sha256);
        let named = (
            self.name.as_deref(),
            self.version,
            self.pinned_name.as_deref(),
            self.pinned_version,
        );
        match (self.reason.as_str(), &self.sha256, named) {
            ("project_behind" | "server_behind", _, (Some(name), Some(v), _, Some(pv))) => {
                format!("the {file} is {name} version {v}; runner.toml pins version {pv}")
            }
            ("name", _, (Some(name), Some(v), Some(pn), Some(pv))) => {
                format!("the {file} is {name} version {v}; runner.toml pins {pn} version {pv}")
            }
            ("sha256", Some(sha), _) => {
                format!("the {file} has SHA-256 {sha}; runner.toml pins {pinned}")
            }
            ("name_version", _, _) => format!(
                "the {file} has the pinned SHA-256 {pinned}, but not the name and version runner.toml gives it"
            ),
            (_, None, _) => {
                format!(
                    "the {file} is missing or cannot be read; runner.toml pins SHA-256 {pinned}"
                )
            }
            _ => format!("the {file} is not JSON; runner.toml pins SHA-256 {pinned}"),
        }
    }

    /// What differs and what to do, in plain sentences for an agent or a human: the
    /// run page and `reg-run submit` and `wait` print this same text. The server's
    /// file is authoritative: a project's own gate file is never used on the server.
    #[must_use]
    pub fn explain(&self) -> String {
        let what = self.describe();
        let file = &self.file;
        let stock = self.source == "stock";
        let act = match self.reason.as_str() {
            "unreadable" => format!(
                "The server's {file} file is missing or not JSON: tell the researcher, since only \
                 the server's admin can restore it."
            ),
            "project_behind" => format!(
                "The project is behind: re-pin [gate] {file} in runner.toml to version {} \
                 (the research skill, \"What changed\"), then submit again.",
                self.version.unwrap_or_default()
            ),
            "server_behind" if stock => format!(
                "The server is behind: its gate ships an older stock {file}. Tell the \
                 researcher: a human runs `reg-run update <server>` on the laptop, then \
                 submit again."
            ),
            "server_behind" => format!(
                "The server is behind: its {file} is a file its admin wrote. Tell the \
                 researcher: a human replaces the server's file with version {}, then submit \
                 again.",
                self.pinned_version.unwrap_or_default()
            ),
            _ => format!(
                "The server's {file} is chosen by its admin and is authoritative; a project's \
                 own {file} is never used there. Tell the researcher, who decides whether the \
                 server config or the project changes; do not edit the pin to match on your own."
            ),
        };
        format!("On this server, {what}. {act}")
    }
}

/// What a run that ended before its job means and what to do, in plain sentences
/// for an agent or a human: the run page and `reg-run submit` and `wait` print this
/// same text. `gate_config_mismatch` is its [`Mismatch::explain`]; `env_missing` names
/// the command that builds the environment, with `project` and `branch` where the
/// caller knows them.
#[must_use]
pub fn explain(
    status: Status,
    mismatch: Option<&Mismatch>,
    project: &str,
    branch: &str,
) -> Option<String> {
    match (status, mismatch) {
        (Status::GateConfigMismatch, Some(m)) => Some(m.explain()),
        (Status::EnvMissing, _) => Some(format!(
            "The server has no environment built for this commit's lockfile: the lockfile \
             changed since the last built environment, or none is built yet. A human builds it \
             on the laptop with `reg-run packages <server> {project} {branch}`, which shows the \
             package changes and asks before installing; then submit the run again."
        )),
        _ => None,
    }
}

/// A gate file's identity, read from its own fields: its role from `format`, its
/// `name` (a slug) and `version` (an integer).
#[derive(Debug, PartialEq, Eq)]
pub struct Identity {
    pub file: &'static str,
    pub name: String,
    pub version: u64,
}

/// The identity of `bytes` if they are a gate file: JSON whose `format` is the
/// gate's schema or policy format, with a slug `name` and an integer `version`.
#[must_use]
pub fn identify(bytes: &[u8]) -> Option<Identity> {
    let json: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    let file = match json["format"].as_str()? {
        "reg-export-gate/schema" => "schema",
        "reg-export-gate/policy" => "policy",
        _ => return None,
    };
    let name = json["name"].as_str().filter(|n| is_slug(n))?.to_owned();
    let version = json["version"].as_u64()?;
    Some(Identity {
        file,
        name,
        version,
    })
}

/// `bytes`, the server's gate file from `source` (`None` when it cannot be read), if
/// it is the one `pin` names: the SHA-256 of its bytes, and its own `name` and
/// `version`. The caller hands the gate a copy of these bytes, never the path again,
/// so a later edit cannot reach the check. `file` is its role, `schema` or `policy`.
///
/// # Errors
/// What differs: on other bytes, which side is behind when the file is another
/// version of the pinned one, or that it is another file. Names and versions are
/// given only for a gate file of the role ([`identify`]); anything else gets hashes
/// only.
pub fn pinned(
    bytes: Option<Vec<u8>>,
    source: Source,
    pin: &Pin,
    file: &str,
) -> Result<Vec<u8>, Box<Mismatch>> {
    let mismatch = |reason: &str, sha256: Option<String>| Mismatch {
        file: file.to_owned(),
        source: source.as_str().to_owned(),
        reason: reason.to_owned(),
        sha256,
        pinned_sha256: pin.sha256.clone(),
        name: None,
        version: None,
        pinned_name: None,
        pinned_version: None,
    };
    let Some(bytes) = bytes else {
        return Err(Box::new(mismatch("unreadable", None)));
    };
    let digest = sha256_hex(&bytes);
    if digest != pin.sha256 {
        let Some(id) = identify(&bytes).filter(|id| id.file == file) else {
            return Err(Box::new(mismatch("sha256", Some(digest))));
        };
        let reason = if id.name != pin.name {
            "name"
        } else if id.version > pin.version {
            "project_behind"
        } else if id.version < pin.version {
            "server_behind"
        } else {
            return Err(Box::new(mismatch("sha256", Some(digest))));
        };
        return Err(Box::new(Mismatch {
            name: Some(id.name),
            version: Some(id.version),
            pinned_name: Some(pin.name.clone()),
            pinned_version: Some(pin.version),
            ..mismatch(reason, Some(digest))
        }));
    }
    let Ok(json) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return Err(Box::new(mismatch("unreadable", Some(digest))));
    };
    let name = json.get("name").and_then(serde_json::Value::as_str);
    let version = json.get("version").and_then(serde_json::Value::as_u64);
    if name != Some(pin.name.as_str()) || version != Some(pin.version) {
        return Err(Box::new(mismatch("name_version", Some(digest))));
    }
    Ok(bytes)
}
