//! A project's committed `runner.toml` (DESIGN.md, "Projects declare environment and
//! jobs"): what the project expects of the gate, and its jobs. Agents write it, so
//! nothing in it grants anything.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use reg_core::{is_sha256_hex, is_slug, sha256_hex};
use serde::Deserialize;

/// The file's name at the project's root.
pub const RUNNER_TOML: &str = "runner.toml";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerToml {
    pub gate: GateSpec,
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
    /// the same cache share it on each branch.
    pub cache: Option<String>,
    /// Budget bookkeeping on the process backend, which has no hard limits.
    pub cpus: u32,
    #[serde(deserialize_with = "memory")]
    pub memory: u64,
    #[serde(deserialize_with = "timeout")]
    pub timeout: Duration,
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
        for (what, pin) in [
            ("schema", &parsed.gate.schema),
            ("policy", &parsed.gate.policy),
        ] {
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

/// The bytes of the gate file at `path` if it is the one `pin` names: the SHA-256
/// of its bytes, and its own `name` and `version`. The caller hands the gate a copy
/// of these bytes, never the path again, so a later edit cannot reach the check.
///
/// # Errors
/// What differs, or why the file cannot be read.
pub fn pinned(path: &Path, pin: &Pin) -> Result<Vec<u8>, String> {
    let shown = path.display();
    let bytes = std::fs::read(path).map_err(|e| format!("{shown}: {e}"))?;
    let digest = sha256_hex(&bytes);
    if digest != pin.sha256 {
        return Err(format!(
            "{shown}: SHA-256 {digest}, runner.toml pins {}",
            pin.sha256
        ));
    }
    let json: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|e| format!("{shown}: {e}"))?;
    let name = json.get("name").and_then(serde_json::Value::as_str);
    let version = json.get("version").and_then(serde_json::Value::as_u64);
    if name != Some(pin.name.as_str()) || version != Some(pin.version) {
        return Err(format!(
            "{shown}: names {name:?} version {version:?}, runner.toml pins {} version {}",
            pin.name, pin.version
        ));
    }
    Ok(bytes)
}
