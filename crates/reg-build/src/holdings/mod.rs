//! Steward compilation after the immutable reference catalog. The ordinary semantic
//! pipeline emits the supplemental part; this stage adds possession facts only.
mod census;
mod compile;
mod cumulative;
mod input;
mod keys;
mod lopnr;
pub(crate) mod orderable;
mod references;
mod scope;
mod spaces;
mod verify;
mod verify_mappings;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::error::Result;
use rusqlite::{Connection, OpenFlags, params};

pub(crate) fn run(args: impl Iterator<Item = String>) -> Result<()> {
    let flags = flags(args)?;
    let need = |name: &str| {
        flags
            .get(name)
            .cloned()
            .ok_or(format!("{name} is required"))
    };
    if flags.keys().any(|k| {
        ![
            "--base",
            "--steward",
            "--steward-repo",
            "--out",
            "--config",
            "--report",
            "--findings",
        ]
        .contains(&k.as_str())
    }) {
        return Err("holdings: unknown flag".into());
    }
    let base = PathBuf::from(need("--base")?);
    let root = PathBuf::from(need("--steward-repo")?);
    let out = PathBuf::from(need("--out")?);
    let owner = need("--steward")?;
    let report = flags.get("--report").map(PathBuf::from);
    let findings = flags.get("--findings").map(PathBuf::from);
    // The pin is the checkout itself: its `origin`, `HEAD` and the config path, admitted
    // only on a clean tree. Each steward repository pins the toolkit, not the reverse.
    let pin = input::checkout(&root, &need("--config")?)?;
    let config = input::admit(&root, &pin, &owner)?;
    crate::verify::catalog(&base, None)?;
    if std::iter::once(&out)
        .chain(report.iter())
        .chain(findings.iter())
        .any(|path| path == &base || path.canonicalize().ok() == base.canonicalize().ok())
    {
        return Err("holdings_output_invalid: output must differ from base".into());
    }
    if let Some(path) = &findings {
        let mut others = vec![out.as_path()];
        others.extend(report.as_deref());
        crate::findings::refuse_alias(path, &others)?;
    }
    // The scratch is only supplemental metadata, never a reference-catalog copy.
    let name = out
        .file_name()
        .ok_or("holdings_output_invalid")?
        .to_string_lossy();
    let scratch = out.with_file_name(format!(".{name}.holdings-scratch"));
    let staged = out.with_file_name(format!(".{name}.holdings-staged"));
    if scratch.exists() || staged.exists() {
        return Err("holdings_output_invalid: scratch output already exists".into());
    }
    crate::emit::staged_into(&scratch, &staged, || {
        write(
            &base,
            &root,
            &scratch,
            &staged,
            &owner,
            &pin,
            &config,
            report.as_deref(),
            findings.as_deref(),
        )?;
        verify::pair(&staged, &base, &root)?;
        let (summary, orderable) = {
            let db = open(&staged)?;
            let orderable = orderable::summary(&db)?;
            if let Some(path) = &report {
                amend_report(path, "orderability", orderable.clone())?;
            }
            (
                format!(
                    "holdings: tables={} columns={} mapped={} unmatched={}",
                    meta(&db, "held_tables")?,
                    meta(&db, "held_columns")?,
                    meta(&db, "mapped_columns")?,
                    meta(&db, "unmatched_columns")?
                ),
                orderable,
            )
        };
        std::fs::rename(&staged, &out)?;
        // A warning, never a refusal: holds and unplaced columns are valid recorded states.
        for line in orderable::warnings(&orderable) {
            eprintln!("{line}");
        }
        // Last: steward workflows read the final line as the build summary.
        eprintln!("{summary}");
        Ok(())
    })
}

fn flags(mut args: impl Iterator<Item = String>) -> Result<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    while let Some(flag) = args.next() {
        if !flag.starts_with("--") {
            return Err("holdings: expected named arguments".into());
        }
        let value = args.next().ok_or("holdings: option needs a value")?;
        if out.insert(flag, value).is_some() {
            return Err("holdings: duplicate option".into());
        }
    }
    Ok(out)
}

pub(crate) fn verify_args(mut args: impl Iterator<Item = String>) -> Result<()> {
    let file = PathBuf::from(
        args.next()
            .ok_or("usage: reg-build verify FILE --catalog FILE --steward-repo DIR")?,
    );
    let flags = flags(args)?;
    if flags
        .keys()
        .any(|key| !["--catalog", "--steward-repo"].contains(&key.as_str()))
    {
        return Err("usage: reg-build verify FILE --catalog FILE --steward-repo DIR".into());
    }
    let base = flags.get("--catalog").ok_or("--catalog is required")?;
    let root = flags
        .get("--steward-repo")
        .ok_or("holdings_source_required: --steward-repo is required")?;
    verify::pair(&file, Path::new(base), Path::new(root))
}

/// `reg-build holdings --compare HOLDINGS --base FILE`: would compiling against `FILE` with
/// this `reg-build` move the toolkit side of `HOLDINGS`? It compares the holdings' recorded
/// `catalog_generation` with the base's `generation_id` (a restamp keeps it) and their
/// `compiler_digest` with this binary's, and prints each that differs. A steward's bump
/// (`steward-bump.yml`) skips a release where neither moved. Exit 0: unchanged, 1: changed,
/// 2: error, as `reg-build diff`.
pub(crate) fn compare(args: impl Iterator<Item = String>) -> std::process::ExitCode {
    let usage = "usage: reg-build holdings --compare HOLDINGS --base FILE";
    let compared = flags(args).and_then(|flags| {
        let (Some(holdings), Some(base), 2) =
            (flags.get("--compare"), flags.get("--base"), flags.len())
        else {
            return Err(usage.into());
        };
        let holdings = open(Path::new(holdings))?;
        let base = open(Path::new(base))?;
        let mut changed = Vec::new();
        let (built, now) = (
            meta(&holdings, "catalog_generation")?,
            meta(&base, "generation_id")?,
        );
        if built != now {
            changed.push(format!("catalog generation: {built} -> {now}"));
        }
        let (built, now) = (meta(&holdings, "compiler_digest")?, compiler_digest());
        if built != now {
            changed.push(format!("compiler digest: {built} -> {now}"));
        }
        Ok(changed)
    });
    match compared {
        Ok(changed) if changed.is_empty() => {
            println!("unchanged");
            std::process::ExitCode::SUCCESS
        }
        Ok(changed) => {
            for line in changed {
                println!("{line}");
            }
            std::process::ExitCode::from(1)
        }
        Err(e) => {
            eprintln!("reg-build: {e}");
            std::process::ExitCode::from(2)
        }
    }
}

/// `reg-build pin --steward-repo DIR --config FILE`: refresh the config's pin digests.
pub(crate) fn pin_args(args: impl Iterator<Item = String>) -> Result<()> {
    let flags = flags(args)?;
    let usage = "usage: reg-build pin --steward-repo DIR --config FILE";
    if flags.len() != 2 || !flags.contains_key("--steward-repo") || !flags.contains_key("--config")
    {
        return Err(usage.into());
    }
    let changed = input::refresh_pins(Path::new(&flags["--steward-repo"]), &flags["--config"])?;
    eprintln!("reg-build: pin: {changed} pin(s) rewritten");
    Ok(())
}

pub(super) fn open(path: &Path) -> Result<Connection> {
    Ok(Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?)
}

pub(super) fn meta(db: &Connection, key: &str) -> Result<String> {
    Ok(db
        .query_row("SELECT value FROM meta WHERE key=?", [key], |r| r.get(0))
        .map_err(|_| format!("holdings_meta_invalid: missing {key}"))?)
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn write(
    base: &Path,
    root: &Path,
    scratch: &Path,
    staged: &Path,
    owner: &str,
    pin: &input::Pin,
    config: &input::Config,
    report: Option<&Path>,
    findings: Option<&Path>,
) -> Result<()> {
    let curation = input::path(root, &config.curation_root)?
        .parent()
        .ok_or("holdings_input_path_invalid")?
        .to_path_buf();
    let context = crate::external::Context::open(base)?;
    crate::build_with_provenance(
        &crate::Args {
            command: "build".into(),
            inputs: root.to_path_buf(),
            curation,
            out: scratch.to_path_buf(),
            assets: None,
            report: report.map(Path::to_path_buf),
            findings: findings.map(Path::to_path_buf),
            catalog_version: "supplemental".into(),
            release: true,
            registers: vec![],
            base: None,
        },
        Some((&pin.repo, &pin.commit)),
        Some(&context),
    )?;
    // Input provenance is review evidence, not catalog content: it goes to the report.
    if let Some(path) = report {
        amend_report(
            path,
            "steward",
            serde_json::json!({
                "repo": pin.repo,
                "commit": pin.commit,
                "config": pin.config,
                "input_pins": config.pins,
            }),
        )?;
    }
    let semantic = open(scratch)?;
    let base_db = open(base)?;
    let semantic_generation = meta(&semantic, "generation_id")?;
    let semantic_sha256 = crate::sha256_file(scratch)?.0;
    let declarations = references::read(root, config)?;
    drop(semantic);
    let semantic = Connection::open(scratch)?;
    semantic.execute_batch(include_str!("schema.sql"))?;
    semantic.execute_batch(include_str!("relations.sql"))?;
    references::write(&semantic, &declarations)?;
    verify::distinct(&semantic, &base_db, &declarations)?;
    let base_generation = meta(&base_db, "generation_id")?;
    let (base_sha, _) = crate::sha256_file(base)?;
    drop(semantic);
    let topology: input::Topology = crate::toml_file(&input::path(root, &config.inputs.holdings)?)
        .map_err(|_| "holdings_topology_invalid: malformed authored topology".to_owned())?;
    let held = reg_readers::holdings::read(
        &input::path(root, &config.inputs.storage_export)?,
        &input::path(root, &config.inputs.holdings_reader)?,
    )?;
    let census = census::admit(root, config, &held.tables)?;
    let spaces = spaces::resolve(root, config, &held.tables)?;
    let mut db = Connection::open(scratch)?;
    db.execute_batch("PRAGMA foreign_keys=ON;")?;
    let counts = compile::write(
        &mut db,
        &base_db,
        topology,
        held.tables,
        &held.rename_targets,
        &spaces,
    )?;
    for (holding, reason) in orderable::blocked(&db)? {
        db.execute(
            "INSERT INTO holding_blocked VALUES (?,?)",
            params![holding, reason],
        )?;
    }
    if let Some(path) = report {
        for (key, list) in census::settings(&db)? {
            amend_report(path, key, list)?;
        }
    }
    if let Some(census) = &census {
        let worklist = census::worklist(&db, census)?;
        eprintln!("{}", census::summary(&worklist));
        if let Some(path) = report {
            amend_report(path, "census", worklist)?;
        }
    }
    for line in census.iter().flat_map(|c| &c.warnings) {
        eprintln!("{line}");
    }
    let mut generation = crate::sha256_file(&input::path(root, &pin.config)?)?.0;
    for part in [
        &base_generation,
        &base_sha,
        &semantic_generation,
        &semantic_sha256,
        &pin.commit,
        &owner.to_owned(),
        &reg_core::HOLDINGS_SCHEMA_VERSION.to_string(),
        &compiler_digest(),
    ] {
        generation += part;
        generation += "\n";
    }
    let generation = reg_core::sha256_hex(generation + &input::pin_lines(&config.pins));
    let config_json = |relative: &str, json: bool| -> Result<String> {
        let text = std::fs::read_to_string(input::path(root, relative)?)?;
        let value = if json {
            serde_json::from_str::<serde_json::Value>(&text)
                .map_err(|_| "holdings_presentation_invalid".to_owned())?
        } else {
            serde_json::to_value(
                toml::from_str::<toml::Value>(&text)
                    .map_err(|_| "holdings_scope_invalid".to_owned())?,
            )?
        };
        Ok(serde_json::to_string(&value)?)
    };
    let metadata = BTreeMap::from([
        (
            "schema_version",
            reg_core::HOLDINGS_SCHEMA_VERSION.to_string(),
        ),
        (
            "semantic_schema_version",
            reg_core::CATALOG_SCHEMA_VERSION.to_string(),
        ),
        ("generation_id", generation),
        ("semantic_generation", semantic_generation),
        ("semantic_sha256", semantic_sha256),
        ("catalog_generation", base_generation),
        ("catalog_sha256", base_sha),
        ("owner_kind", "steward".into()),
        ("owner_id", owner.into()),
        ("steward_repo", pin.repo.clone()),
        ("steward_commit", pin.commit.clone()),
        ("steward_config", pin.config.clone()),
        ("compiler_digest", compiler_digest()),
        (
            "input_manifest_sha256",
            input::manifest_digest(&config.pins),
        ),
        ("steward", config_json(&config.presentation.steward, true)?),
        ("scope", config_json(&config.scope, false)?),
        (
            "logo",
            std::fs::read_to_string(input::path(root, &config.presentation.logo)?)?,
        ),
        ("held_tables", counts.0.to_string()),
        ("held_columns", counts.1.to_string()),
        ("mapped_columns", counts.2.to_string()),
        ("unmatched_columns", counts.3.to_string()),
        (
            "extract_runner",
            config.inputs.extract_config.is_some().to_string(),
        ),
    ]);
    let tx = db.transaction()?;
    for (key, value) in metadata {
        tx.execute(
            "INSERT OR REPLACE INTO meta VALUES (?,?)",
            params![key, value],
        )?;
    }
    tx.pragma_update(None, "user_version", reg_core::HOLDINGS_SCHEMA_VERSION)?;
    tx.commit()?;
    db.execute_batch("ANALYZE;")?;
    db.execute("VACUUM INTO ?", [staged.to_string_lossy().as_ref()])?;
    Ok(())
}

/// Set `key` of the build report at `path` to `value`.
fn amend_report(path: &Path, key: &str, value: serde_json::Value) -> Result<()> {
    let mut doc: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?,
    )?;
    doc[key] = value;
    let text = serde_json::to_string_pretty(&doc)?;
    std::fs::write(path, text + "\n").map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(())
}

fn compiler_digest() -> String {
    // Every file of this module, and every source file the holdings compile calls into.
    // New entries go last: the digest is order-sensitive.
    let sources = [
        include_str!("mod.rs"),
        include_str!("input.rs"),
        include_str!("keys.rs"),
        include_str!("orderable.rs"),
        include_str!("references.rs"),
        include_str!("compile.rs"),
        include_str!("verify.rs"),
        include_str!("scope.rs"),
        include_str!("spaces.rs"),
        include_str!("schema.sql"),
        include_str!("../main.rs"),
        include_str!("../emit.rs"),
        include_str!("../verify.rs"),
        include_str!("../../../reg-readers/src/holdings.rs"),
        include_str!("../../../reg-readers/src/transcription.rs"),
        include_str!("../../../reg-resolve/src/lib.rs"),
        include_str!("../../../reg-core/src/lib.rs"),
        include_str!("../../../reg-core/src/grammar.rs"),
        include_str!("../../../reg-frame/src/lib.rs"),
        include_str!("../../../../Cargo.lock"),
        include_str!("../external.rs"),
        include_str!("relations.sql"),
        include_str!("../curation.rs"),
        include_str!("../link/curated.rs"),
        include_str!("cumulative.rs"),
        include_str!("verify_mappings.rs"),
        include_str!("../error.rs"),
        include_str!("../findings.rs"),
        include_str!("../../../reg-readers/src/lib.rs"),
        include_str!("../../../reg-core/src/digest.rs"),
        include_str!("../../../reg-core/src/interval.rs"),
        include_str!("../../../reg-core/src/issue.rs"),
        include_str!("../../../reg-core/src/manifest.rs"),
        include_str!("../../../reg-core/src/placement.rs"),
        include_str!("../../../reg-core/src/project.rs"),
        include_str!("../schema.sql"),
        include_str!("../checks.sql"),
        include_str!("lopnr.rs"),
        include_str!("census.rs"),
        include_str!("../../../reg-readers/src/census.rs"),
    ];
    reg_core::sha256_hex(env!("CARGO_PKG_VERSION").to_owned() + &sources.concat())
}
