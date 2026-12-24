//! Closed steward input contract, pinned by the clean checkout; no legacy inventory is
//! read at runtime.
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

use crate::error::Result;
use serde::{Deserialize, Serialize};

/// A steward checkout's identity: its `origin` URL, `HEAD` commit and config path. A
/// holdings build reads it from the checkout; `verify` reads it back from the artifact.
pub(super) struct Pin {
    pub repo: String,
    pub commit: String,
    pub config: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    pub owner: String,
    pub scope: String,
    pub curation_root: String,
    pub presentation: Presentation,
    pub inputs: Inputs,
    pub pins: BTreeMap<String, String>,
    /// The steward's linkage spaces (`crates/DESIGN.md`, "Linkage spaces"); none means one
    /// implicit space.
    #[serde(default)]
    pub space: Vec<Space>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Space {
    pub id: String,
    pub name: String,
    pub schemas: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Presentation {
    pub steward: String,
    pub logo: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Inputs {
    pub reference_occurrences: Option<String>,
    pub storage_export: String,
    pub holdings: String,
    pub holdings_reader: String,
    /// The census file and the `extract-config.json` whose `census.delivery` it must
    /// carry (crates/DESIGN.md, "Steward facts"); only together.
    pub census: Option<String>,
    pub extract_config: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Topology {
    pub table: Vec<Table>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Table {
    pub physical_name: String,
    pub schema_name: Option<String>,
    pub disposition: String,
    pub delivery: Option<String>,
    /// The primary release of a routed table the file is (crates/DESIGN.md, "Concurrent
    /// releases").
    pub release: Option<String>,
    #[serde(default)]
    #[serde(rename = "table_pids")]
    pub routes: Vec<String>,
    pub locator: String,
    pub reason: Option<String>,
    pub partition: Option<String>,
    pub projection_of: Option<String>,
    pub projection_token: Option<String>,
    pub period_column: Option<String>,
    /// A spell table's end column, beside `period_column` (the spell start), in its
    /// encoding (crates/DESIGN.md, "Spell overlap").
    pub period_end_column: Option<String>,
    pub period_encoding: Option<String>,
    #[serde(default)]
    pub column: Vec<Column>,
    #[serde(default)]
    pub key: Vec<RowKey>,
    /// The newer extract of a cumulative table this one is superseded by, as
    /// `(schema, physical name)`; set by `cumulative::resolve`, never authored.
    #[serde(skip)]
    pub superseded_by: Option<(Option<String>, String)>,
}

/// Reviewed entity/time components of a served shape, not every identifier.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct RowKey {
    pub entity: Vec<String>,
    #[serde(default)]
    pub time: Vec<String>,
    pub period: Option<String>,
    pub period_key: Option<String>,
    pub hold: Option<String>,
    pub follow_up: Option<String>,
    pub locator: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Column {
    pub name: String,
    pub slot_family: Option<String>,
    pub slot_kind: Option<String>,
    pub slot_index: Option<SlotIndex>,
    pub hold: Option<String>,
    pub unmap: Option<String>,
    pub follow_up: Option<String>,
    pub locator: String,
    #[serde(default)]
    pub mapping: Vec<Mapping>,
}

#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum SlotIndex {
    Number(i64),
    Text(String),
}

impl std::fmt::Display for SlotIndex {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Number(n) => n.fmt(formatter),
            Self::Text(s) => s.fmt(formatter),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Mapping {
    /// The catalog table the column is placed in. Absent, the column is placed on its
    /// variable in every table that documents it (`crates/DESIGN.md`, "Steward-derived
    /// tables").
    pub table_pid: Option<String>,
    pub variable_pid: String,
    pub delivery: Option<String>,
    pub caveat: Option<String>,
    pub locator: String,
    pub hold: Option<String>,
    pub follow_up: Option<String>,
    #[serde(default)]
    pub carried: bool,
}

/// Relative paths only, including after symlink resolution.
pub(super) fn path(root: &Path, relative: &str) -> Result<PathBuf> {
    let rel = Path::new(relative);
    if rel.as_os_str().is_empty() || rel.components().any(|p| !matches!(p, Component::Normal(_))) {
        return Err("holdings_input_path_invalid: expected a relative input path".into());
    }
    let full = root
        .join(rel)
        .canonicalize()
        .map_err(|_| "holdings_input_missing: declared input is absent".to_owned())?;
    let root = root.canonicalize()?;
    if !full.starts_with(root) {
        return Err("holdings_input_path_invalid: input escapes steward checkout".into());
    }
    Ok(full)
}

fn git(root: &Path, args: &[&str]) -> Result<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(args)
        .output()
        .map_err(|e| format!("holdings_pin_invalid: git: {e}"))?;
    if !output.status.success() {
        return Err("holdings_pin_invalid: cannot inspect supplied checkout".into());
    }
    String::from_utf8(output.stdout)
        .map(|s| s.trim().to_owned())
        .map_err(|_| "holdings_pin_invalid: invalid git output".into())
}

/// Refuse unless `built`, the commit a holdings file records, is `pin.commit` or an
/// ancestor of it and git sees no difference between the two in the config or any path
/// the build reads (contents, names, deletions and file modes), none of them reached
/// through a symlink. `config` is the one `admit` read at `pin`.
pub(super) fn unchanged_since(root: &Path, pin: &Pin, config: &Config, built: &str) -> Result<()> {
    if built.len() != 40 || !built.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("holdings_meta_invalid: invalid steward_commit".into());
    }
    let status = |args: &[&str]| {
        Command::new("git")
            .arg("-C")
            .arg(root)
            .args(args)
            .output()
            .map(|out| out.status.code())
            .map_err(|e| format!("holdings_pin_invalid: git: {e}"))
    };
    if status(&["merge-base", "--is-ancestor", built, &pin.commit])? != Some(0) {
        return Err(
            "holdings_rebase_refused: the holdings' steward commit is not in this history".into(),
        );
    }
    let paths: Vec<String> = std::iter::once(pin.config.clone())
        .chain(consumed(root, config)?)
        .collect();
    // Git compares a symlink as its target string, not the files it reaches.
    for rel in &paths {
        let mut at = root.to_path_buf();
        for part in Path::new(rel).components() {
            at.push(part);
            if at
                .symlink_metadata()
                .is_ok_and(|m| m.file_type().is_symlink())
            {
                return Err(
                    "holdings_rebase_refused: a steward input is reached through a symlink".into(),
                );
            }
        }
    }
    let mut args = vec![
        "--literal-pathspecs".to_owned(),
        "diff".to_owned(),
        "--quiet".to_owned(),
        "--no-ext-diff".to_owned(),
        "--no-renames".to_owned(),
        built.to_owned(),
        pin.commit.clone(),
        "--".to_owned(),
    ];
    args.extend(paths);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    if status(&args)? != Some(0) {
        return Err(
            "holdings_rebase_refused: steward inputs changed since the holdings were built".into(),
        );
    }
    Ok(())
}

/// The pin of the checkout at `root` as it stands; `admit` then refuses a dirty tree.
pub(super) fn checkout(root: &Path, config: &str) -> Result<Pin> {
    Ok(Pin {
        repo: canonical_remote(&git(root, &["remote", "get-url", "origin"])?)?,
        commit: git(root, &["rev-parse", "HEAD"])?,
        config: config.to_owned(),
    })
}

/// A remote URL's canonical form, `<host>/<owner>/<repo>` lower-cased, so an HTTPS
/// clone (steward CI) and an SSH clone (a local build) pin the same repository. Scheme,
/// user, port, a trailing `.git` and `/` are dropped. Anything that is not a
/// recognisable `host/owner/repo` remote (a local path, a bare name, a deeper path) is
/// refused: the pin must name the steward repository.
fn canonical_remote(url: &str) -> Result<String> {
    // The URL is not echoed: an HTTPS origin can carry a token.
    let refuse = || -> crate::error::Error {
        "holdings_pin_invalid: origin is not a host/owner/repo remote".into()
    };
    let (host, path) = if let Some(rest) = ["https://", "http://", "ssh://", "git://"]
        .iter()
        .find_map(|scheme| url.strip_prefix(scheme))
    {
        rest.split_once('/').ok_or_else(refuse)?
    } else if let Some((host, path)) = url.split_once(':') {
        // scp-like `git@host:owner/repo`; a `/` before the `:` makes it a path.
        if host.contains('/') {
            return Err(refuse());
        }
        (host, path)
    } else {
        return Err(refuse());
    };
    let host = host.rsplit('@').next().unwrap_or(host);
    let host = host.split(':').next().unwrap_or(host);
    let path = path.trim_end_matches('/');
    let path = path.trim_suffix(".git");
    let name = |s: &str| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            && !s.starts_with('.')
    };
    let host_ok = name(host) && host.contains('.');
    match path.split('/').collect::<Vec<_>>()[..] {
        [owner, repo] if host_ok && name(owner) && name(repo) => {
            Ok(format!("{host}/{owner}/{repo}").to_ascii_lowercase())
        }
        _ => Err(refuse()),
    }
}

#[allow(clippy::too_many_lines)]
pub(super) fn admit(root: &Path, pin: &Pin, owner: &str) -> Result<Config> {
    if pin.commit.len() != 40
        || !pin.commit.bytes().all(|b| b.is_ascii_hexdigit())
        || git(root, &["rev-parse", "HEAD"])? != pin.commit
        || canonical_remote(&git(root, &["remote", "get-url", "origin"])?)? != pin.repo
        || !git(root, &["status", "--porcelain", "--untracked-files=all"])?.is_empty()
    {
        return Err("holdings_pin_invalid: checkout must match the exact clean steward pin".into());
    }
    let config_path = path(root, &pin.config)?;
    let committed = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["show", &format!("{}:{}", pin.commit, pin.config)])
        .output()
        .map_err(|_| "holdings_pin_invalid: cannot inspect pinned config")?;
    if !committed.status.success()
        || committed.stdout != std::fs::read(&config_path).map_err(|_| "holdings_config_invalid")?
    {
        return Err("holdings_pin_invalid: config bytes differ from pinned commit".into());
    }
    let config: Config = reg_readers::config(&config_path)
        .map_err(|_| "holdings_config_invalid: malformed steward config".to_owned())?;
    if config.owner != owner || !reg_core::is_slug(owner) {
        return Err(
            "holdings_owner_invalid: configured owner differs from selected steward".into(),
        );
    }
    // Every pin names a present input with its digest: a pinned file deleted from a
    // per-file pinned directory refuses, though no consumed path reaches it any more.
    for (rel, expected) in &config.pins {
        let full = path(root, rel)?;
        let actual = if full.is_dir() {
            let mut files = std::collections::BTreeSet::new();
            tree(&full, "", &mut files)?;
            crate::digest(&full, &files)?.0
        } else if full.is_file() {
            crate::sha256_file(&full)?.0
        } else {
            return Err("holdings_input_missing: a pinned input is missing".into());
        };
        if actual != *expected {
            return Err("holdings_input_digest_mismatch: declared input changed".into());
        }
    }
    // The digests are checked above; each consumed path need only be pinned, whole or
    // file by file.
    let pinned = |rel: &str| -> Result<()> {
        if config.pins.contains_key(rel) {
            Ok(())
        } else {
            Err("holdings_input_unpinned: consumed input has no hash".into())
        }
    };
    for rel in &consumed(root, &config)? {
        let full = path(root, rel)?;
        if full.is_dir() && !config.pins.contains_key(rel) {
            let mut files = std::collections::BTreeSet::new();
            tree(&full, "", &mut files)?;
            for file in &files {
                pinned(&format!("{rel}/{file}"))?;
            }
        } else {
            pinned(rel)?;
        }
    }
    Ok(config)
}

/// The paths a holdings build reads, relative to the steward root: the config's inputs,
/// the curation tree and the supplemental manifest's inputs.
fn consumed(root: &Path, config: &Config) -> Result<Vec<String>> {
    let curation = Path::new(&config.curation_root)
        .parent()
        .ok_or("holdings_input_path_invalid: curation_root has no parent")?
        .to_string_lossy()
        .into_owned();
    let manifest: crate::Manifest =
        reg_readers::config(&path(root, &format!("{curation}/inputs.toml"))?)
            .map_err(|_| "holdings_config_invalid: malformed supplemental manifest".to_owned())?;
    if manifest.input.iter().any(|input| input.release.is_some()) {
        return Err(
            "holdings_input_invalid: supplemental inputs must be inside the pinned checkout".into(),
        );
    }
    // The list would be read outside the pins and missed by a rebase.
    if manifest.text_cleaning.is_some() {
        return Err(
            "holdings_input_invalid: a supplemental manifest takes no text_cleaning".into(),
        );
    }
    if config.inputs.census.is_some() != config.inputs.extract_config.is_some() {
        return Err(
            "holdings_config_invalid: inputs.census and inputs.extract_config go together".into(),
        );
    }
    let mut consumed = vec![
        config.scope.clone(),
        curation,
        config.presentation.steward.clone(),
        config.presentation.logo.clone(),
        config.inputs.storage_export.clone(),
        config.inputs.holdings.clone(),
        config.inputs.holdings_reader.clone(),
    ];
    consumed.extend(config.inputs.reference_occurrences.iter().cloned());
    consumed.extend(config.inputs.census.iter().cloned());
    consumed.extend(config.inputs.extract_config.iter().cloned());
    consumed.extend(manifest.input.into_iter().map(|input| input.path));
    Ok(consumed)
}

/// Recompute the digest of every path already in the config's `[pins]` and rewrite the
/// values that changed, in place: the step after a re-lock rewrites `curation.lock`
/// files. It adds and drops no pin, so what the steward pins stays a reviewed change.
/// Returns the number of pins rewritten.
pub(super) fn refresh_pins(root: &Path, config: &str) -> Result<usize> {
    // Only `[pins]`, with each value's byte span, so the rewrite keeps every other
    // byte (comments, spacing, line endings) as the steward wrote it.
    #[derive(Deserialize)]
    struct Spans {
        pins: BTreeMap<String, toml::Spanned<String>>,
    }
    let config_path = path(root, config)?;
    let _: Config = reg_readers::config(&config_path)
        .map_err(|_| "holdings_config_invalid: malformed steward config".to_owned())?;
    let mut text = std::fs::read_to_string(&config_path)
        .map_err(|_| "holdings_config_invalid: unreadable steward config")?;
    let spans: Spans = toml::from_str(&text)
        .map_err(|_| "holdings_config_invalid: malformed steward config".to_owned())?;
    let mut edits = Vec::new();
    for (rel, old) in &spans.pins {
        let full = path(root, rel)?;
        let new = if full.is_dir() {
            let mut files = std::collections::BTreeSet::new();
            tree(&full, "", &mut files)?;
            crate::digest(&full, &files)?.0
        } else {
            crate::sha256_file(&full)?.0
        };
        if new != *old.get_ref() {
            edits.push((old.span(), new));
        }
    }
    // Back to front, so an earlier span stays valid after a later one is rewritten.
    edits.sort_by_key(|(span, _)| std::cmp::Reverse(span.start));
    for (span, new) in &edits {
        text.replace_range(span.clone(), &format!("\"{new}\""));
    }
    std::fs::write(&config_path, text)
        .map_err(|e| format!("holdings_config_invalid: write {config}: {e}"))?;
    Ok(edits.len())
}

/// One digest over the pinned input list, so the artifact names its inputs without
/// carrying their paths. The per-file pins stay in the build report.
pub(super) fn manifest_digest(pins: &BTreeMap<String, String>) -> String {
    reg_core::sha256_hex(pin_lines(pins))
}

/// `path\tsha256\n` per pin, in path order.
pub(super) fn pin_lines(pins: &BTreeMap<String, String>) -> String {
    pins.iter().fold(String::new(), |mut lines, (path, sha)| {
        writeln!(lines, "{path}\t{sha}").expect("write to String");
        lines
    })
}

/// Inputs cannot redirect directory traversal through a symlink, even if Git tracks it.
fn tree(dir: &Path, prefix: &str, out: &mut std::collections::BTreeSet<String>) -> Result<()> {
    for entry in std::fs::read_dir(dir).map_err(|_| "holdings_input_missing")? {
        let entry = entry.map_err(|_| "holdings_input_missing")?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| "holdings_input_path_invalid")?;
        if name.starts_with('.') {
            continue;
        }
        let kind = entry.file_type().map_err(|_| "holdings_input_missing")?;
        if kind.is_symlink() {
            return Err("holdings_input_path_invalid: directory contains a symlink".into());
        }
        let rel = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        if kind.is_dir() {
            tree(&entry.path(), &rel, out)?;
        } else {
            out.insert(rel);
        }
    }
    Ok(())
}
