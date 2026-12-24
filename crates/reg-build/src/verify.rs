//! Artifact verification: the one authority for a written catalog file's invariants
//! (§4.2, §4.3). `emit` runs it before replacing the output; `reg-build verify`
//! runs it on any file. The id rules against a previous release ([`compare`]) are
//! apart: `reg-build compare` runs only them, on a catalog its builder just verified.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use crate::error::{Result, open_read_only};
use reg_frame::Item;
use rusqlite::{Connection, OpenFlags, OptionalExtension};

const CHECKS: &str = include_str!("checks.sql");

/// A catalog file that passed [`catalog`] in this process, which only reads it. Only
/// `catalog` makes one, so code handed one does not check the file again.
pub(crate) struct Verified(PathBuf);

impl Verified {
    pub fn path(&self) -> &Path {
        &self.0
    }
}

/// Every invariant of a written catalog file (§4.2, §4.3). Read-only.
///
/// # Errors
/// The first failure, naming the check: `integrity_check: …`, `post-write check failed:\n<sql>`,
/// `valueset <hash>: content hashes to <actual>` or `doc <hash>: content hashes to <actual>`.
pub fn catalog(path: &Path) -> Result<Verified> {
    let db = open_read_only(path)?;
    semantic(&db)?;
    schema_version(&db)?;
    Ok(Verified(path.to_path_buf()))
}

/// Shared semantic-table checks for a base catalog and a supplemental catalog.
pub(crate) fn semantic(db: &Connection) -> Result<()> {
    let integrity: String = db.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    if integrity != "ok" {
        return Err(format!("integrity_check: {integrity}").into());
    }
    for statement in &statements(CHECKS) {
        if has_rows(db, statement)? {
            return Err(format!("post-write check failed:\n{statement}").into());
        }
    }
    types(db)?;
    date_encodings(db)?;
    valuesets(db)?;
    pdfs(db)?;
    Ok(())
}

/// Use the same closed family map as resolution, including blank types over disagreeing families. The
/// catalog holds only published names, never a reader or curation alias (#2071).
fn types(db: &Connection) -> Result<()> {
    let mut stated = db.prepare(
        "SELECT dtype FROM occurrence UNION SELECT dtype FROM segment
         UNION SELECT value FROM override WHERE field = 'type'",
    )?;
    for dtype in stated.query_map([], |r| r.get::<_, Option<String>>(0))? {
        if let Some(dtype) = dtype?
            && reg_frame::dtype_info(&dtype).and_then(|d| d.published) != Some(dtype.as_str())
        {
            return Err(format!("unpublished catalog dtype {dtype:?}").into());
        }
    }
    let family = |dtype: Option<&str>| {
        dtype.and_then(|t| reg_frame::dtype_info(t).expect("validated dtype").family)
    };
    // An untyped segment whose own occurrences state two or more known families.
    let mut owns = BTreeMap::<i64, BTreeSet<&'static str>>::new();
    let mut stated = db.prepare(
        "SELECT o.segment_id, o.dtype
         FROM occurrence o JOIN segment s ON s.id = o.segment_id
         WHERE s.dtype IS NULL",
    )?;
    let mut rows = stated.query([])?;
    while let Some(row) = rows.next()? {
        let own = owns.entry(row.get(0)?).or_default();
        if let Some(f) = family(row.get::<_, Option<String>>(1)?.as_deref()) {
            own.insert(f);
        }
    }
    // Occurrences that disagree on form still place, with the disagreeing fields blank
    // (maintainer 2026-11-14): a blank type needs two known families beneath it.
    let conflicts: BTreeSet<i64> = owns
        .into_iter()
        .filter(|(_, families)| families.len() > 1)
        .map(|(segment, _)| segment)
        .collect();
    let mut pairs = db.prepare(
        "SELECT o.id, o.dtype, s.dtype, s.state, s.id
         FROM occurrence o JOIN segment s ON s.id = o.segment_id
         WHERE o.dtype IS NOT s.dtype",
    )?;
    let mut rows = pairs.query([])?;
    while let Some(row) = rows.next()? {
        let occurrence: Option<String> = row.get(1)?;
        let segment: Option<String> = row.get(2)?;
        // A published unknown is NULL (the alias check above refuses `unspecified`); a
        // known type beneath it fails the family check below unless ambiguity or an F6
        // conflict left it blank.
        let (own, published) = (family(occurrence.as_deref()), family(segment.as_deref()));
        if own.is_some()
            && own == published
            && reg_frame::widest_dtype(occurrence.as_deref().into_iter().chain(segment.as_deref()))
                != segment.as_deref()
        {
            return Err(format!(
                "occurrence {}: segment type is narrower than its source",
                row.get::<_, i64>(0)?
            )
            .into());
        }
        let state: String = row.get(3)?;
        let conflict = conflicts.contains(&row.get::<_, i64>(4)?);
        if state != "ambiguous" && own.is_some() && own != published && !conflict {
            return Err(format!(
                "occurrence {}: type family disagrees with its segment",
                row.get::<_, i64>(0)?
            )
            .into());
        }
    }
    Ok(())
}

/// Every published encoding is one its column's type and length can hold.
fn date_encodings(db: &Connection) -> Result<()> {
    let mut stated = db.prepare(
        "SELECT date_encoding, dtype, length FROM occurrence WHERE date_encoding IS NOT NULL
         UNION SELECT date_encoding, dtype, length FROM segment WHERE date_encoding IS NOT NULL",
    )?;
    let mut rows = stated.query([])?;
    while let Some(row) = rows.next()? {
        let encoding: String = row.get(0)?;
        let dtype: Option<String> = row.get(1)?;
        let length: Option<i64> = row.get(2)?;
        if !reg_core::manifest::Encoding::parse(&encoding)
            .is_some_and(|e| e.fits(dtype.as_deref(), length))
        {
            return Err(format!(
                "date encoding {encoding:?} on a column of type {dtype:?}, length {length:?}"
            )
            .into());
        }
    }
    Ok(())
}

/// `PRAGMA user_version` and `meta.schema_version` both equal the one constant.
pub(crate) fn schema_version(db: &Connection) -> Result<()> {
    let user: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    let meta: Option<String> = db
        .query_row(
            "SELECT value FROM meta WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    let expected = reg_core::CATALOG_SCHEMA_VERSION;
    if user != i64::from(expected) || meta.as_deref() != Some(expected.to_string().as_str()) {
        return Err(format!(
            "schema version: user_version {user}, meta {}, expected {expected}",
            meta.as_deref().unwrap_or("(none)")
        )
        .into());
    }
    Ok(())
}

/// The statements of a SQL file: `--` comments dropped to the end of their line and the
/// text split at `;`, both outside string literals; trimmed, empty ones skipped.
pub(crate) fn statements(sql: &str) -> Vec<String> {
    let (mut out, mut statement, mut quoted) = (Vec::new(), String::new(), false);
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '-' if !quoted && chars.peek() == Some(&'-') => {
                while chars.next_if(|&c| c != '\n').is_some() {}
            }
            ';' if !quoted => out.push(std::mem::take(&mut statement)),
            _ => {
                quoted ^= c == '\'';
                statement.push(c);
            }
        }
    }
    out.push(statement);
    out.iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

fn has_rows(db: &Connection, statement: &str) -> Result<bool> {
    let mut stmt = db
        .prepare(statement)
        .map_err(|e| format!("{statement}: {e}"))?;
    Ok(stmt.exists([])?)
}

/// Each value set's items hash to its address, the way `reg_frame::ValueSet::new` does.
fn valuesets(db: &Connection) -> Result<()> {
    let mut sets = db.prepare("SELECT id, hash FROM valueset ORDER BY id")?;
    let mut items = db.prepare(
        "SELECT c.body, l.body, i.parent_ord
               FROM vs_item i
               JOIN text c ON c.id = i.code_text
               LEFT JOIN text l ON l.id = i.label_text
              WHERE i.valueset_id = ?1 ORDER BY i.ord",
    )?;
    let sets = sets
        .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?
        .collect::<Result<Vec<_>, _>>()?;
    for (id, hash) in sets {
        let rows = items
            .query_map([id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<u32>>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let list: Vec<Item> = rows
            .iter()
            .map(|(code, label, parent)| Item {
                code: code.clone(),
                label: label.clone(),
                parent: parent
                    .and_then(|p| rows.get(p as usize))
                    .map(|p| p.0.clone()),
            })
            .collect();
        let actual = reg_core::sha256_hex(reg_frame::canonical_line(&list));
        if actual != hash {
            return Err(format!("valueset {hash}: content hashes to {actual}").into());
        }
    }
    Ok(())
}

/// Each stored pdf hashes to its address.
fn pdfs(db: &Connection) -> Result<()> {
    let mut stmt = db.prepare("SELECT hash, content FROM doc WHERE kind = 'pdf' ORDER BY id")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let hash: String = row.get(0)?;
        let actual = reg_core::sha256_hex(row.get_ref(1)?.as_blob()?);
        if actual != hash {
            return Err(format!("doc {hash}: content hashes to {actual}").into());
        }
    }
    Ok(())
}

/// Ids published from v1 survive on overlapping targets or are permanently retired.
/// Earlier releases report these changes without refusing them. This compares only: it
/// runs none of [`catalog`]'s checks on `path` beyond the schema version its queries
/// assume.
///
/// # Errors
/// The first failure, `previous release: …`, or a `path` of another schema version.
pub fn compare(path: &Path, previous: &Path) -> Result<()> {
    // `ATTACH` reads a URI only on a connection that admits one.
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    schema_version(&db)?;
    let fail = |what: String| format!("previous release: {what}");
    // `#`, `?` and `%` are URI syntax: encode every byte but unreserved ones and `/`.
    let encoded: String = previous
        .to_string_lossy()
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' | b'/' => {
                char::from(b).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect();
    let uri = format!("file:{encoded}?mode=ro");
    db.execute("ATTACH DATABASE ?1 AS prev", [uri])
        .map_err(|e| fail(format!("{}: {e}", previous.display())))?;
    // `schema_version` above has shown the file's own schema is the constant. An older
    // schema stays comparable while the id queries below still run on it; a newer one is
    // never assumed to be.
    let current = reg_core::CATALOG_SCHEMA_VERSION;
    let prev_text: Option<String> = db
        .query_row(
            "SELECT value FROM prev.meta WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| fail(format!("{}: {e}", previous.display())))?;
    let prev = match prev_text.as_deref().map(str::parse::<u32>) {
        Some(Ok(p)) if p <= current => p,
        _ => {
            return Err(fail(format!(
                "schema {} is not comparable",
                prev_text.as_deref().unwrap_or("(none)")
            ))
            .into());
        }
    };
    // A query error on the same schema is a broken file, not a schema gap.
    let incomparable = |e: crate::error::Error| {
        if prev == current {
            fail(e.into())
        } else {
            fail(format!("schema {prev} is not comparable: {e}"))
        }
    };
    let catalog_version: String = db
        .query_row(
            "SELECT value FROM prev.meta WHERE key = 'catalog_version'",
            [],
            |r| r.get(0),
        )
        .map_err(|e| fail(e.to_string()))?;
    let Some(major) = release_major(&catalog_version) else {
        return Err(fail(format!("catalog_version {catalog_version:?} is not X.Y.Z")).into());
    };
    let pre_v1 = major == 0;
    if prev != current {
        println!(
            "previous release: cross-schema comparison: previous schema {prev}, current schema {current}"
        );
    }
    let mut changes = Vec::new();
    for (change, statement) in [
        ("removed id", "SELECT p.pid FROM prev.ident p
          WHERE NOT EXISTS (SELECT 1 FROM main.ident c WHERE c.pid = p.pid AND c.kind = p.kind)
            AND NOT EXISTS (SELECT 1 FROM main.ident_retired r WHERE r.pid = p.pid AND r.kind = p.kind)"),
        ("removed id", "SELECT p.pid FROM prev.var_set p
          WHERE p.kind = 'tag' AND NOT EXISTS (SELECT 1 FROM main.var_set c WHERE c.pid = p.pid AND c.kind = p.kind)
            AND NOT EXISTS (SELECT 1 FROM main.ident_retired r WHERE r.pid = p.pid AND r.kind = p.kind)"),
        ("removed retirement", "SELECT pid FROM prev.ident_retired EXCEPT SELECT pid FROM main.ident_retired"),
    ] {
        let pids = crate::error::rows(&db, statement, [], |r| r.get::<_, String>(0))
            .map_err(incomparable)?;
        for pid in pids {
            if !pre_v1 {
                return Err(fail(format!("{change} {pid}")).into());
            }
            changes.push((pid.clone(), format!("{change} {pid}")));
        }
    }
    for moved in crate::id_targets::moved(&db, "prev", &db, "main").map_err(incomparable)? {
        if !pre_v1 {
            return Err(fail(format!(
                "moved id {}; retire the published id and mint a new one",
                moved.text()
            ))
            .into());
        }
        changes.push((moved.pid.clone(), format!("moved id {}", moved.text())));
    }
    if pre_v1 {
        changes.sort();
        for (_, change) in &changes {
            println!("previous release (pre-v1): {change}");
        }
        println!("previous release (pre-v1): id changes: {}", changes.len());
    }
    Ok(())
}

/// The major of a release version `X.Y.Z`, each part ASCII digits (`u64` parsing alone
/// would admit a leading `+`); `None` for anything else.
fn release_major(version: &str) -> Option<u64> {
    let digits = |p: &&str| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit());
    match version.split('.').collect::<Vec<_>>()[..] {
        [major, minor, patch] if [major, minor, patch].iter().all(digits) => major.parse().ok(),
        _ => None,
    }
}
