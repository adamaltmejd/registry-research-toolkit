//! `reg-build diff --holdings OLD NEW`: what changed between two holdings catalogs
//! (release step 8g; `crates/DESIGN.md`, "Release diff").
//!
//! Held columns are keyed by (schema, physical table, column name), text and notices by the
//! natural keys below, never by row id. Only counts and keys are printed: no text body
//! and no storage value.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use super::{Item, Pair, Report, Section, has_quality_notes, memberships, query};
use crate::error::Result;
use crate::holdings::orderable::{self, Reason};

/// (`table_pid`, `variable_pid`, start, end), the bounds as text.
type Placement = (String, String, String, String);
/// (stored schema, physical table, column): a steward may hold one table name in two
/// schemas, and a physical name may contain a dot, so the parts are never joined.
type Column = (Option<String>, String, String);
/// (code, subject key, start, end) -> occurrences.
type Bag = BTreeMap<(String, String, String, String), i64>;

/// Occurrence text kinds and their `occurrence` column, keyed by table, source key and
/// bounds in `texts`.
const OCCURRENCE_TEXT: [(&str, &str); 5] = [
    ("label", "label_text"),
    ("definition", "definition_text"),
    ("operational definition", "opdef_text"),
    ("unit", "unit_text"),
    ("quality note", "quality_note_text"),
];

/// Reader-visible text by kind, as SQL returning (natural key, body), after the
/// occurrence text.
const TEXT: [(&str, &str); 8] = [
    (
        "variable label",
        "SELECT v.pid, x.body FROM variable v JOIN text x ON x.id = v.label_text",
    ),
    (
        "variable definition",
        "SELECT v.pid, x.body FROM variable v JOIN text x ON x.id = v.definition_text",
    ),
    (
        "variable description",
        "SELECT v.pid, x.body FROM variable v JOIN text x ON x.id = v.description_text",
    ),
    (
        "table description",
        "SELECT t.pid, x.body FROM tbl t JOIN text x ON x.id = t.description_text",
    ),
    (
        "register description",
        "SELECT r.pid, x.body FROM register r JOIN text x ON x.id = r.description_text",
    ),
    (
        "set name",
        "SELECT s.pid, x.body FROM var_set s JOIN text x ON x.id = s.name_text WHERE s.kind = 'set'",
    ),
    (
        "set description",
        "SELECT s.pid, x.body FROM var_set s JOIN text x ON x.id = s.description_text WHERE s.kind = 'set'",
    ),
    (
        "mapping caveat",
        "SELECT json_array(t.schema_name, t.physical_name) || '/' || c.name || ' ' || m.table_pid || ' ' || m.variable_pid || '@' || m.start || '-' || m.end, m.caveat FROM holding_mapping m JOIN holding_column c ON c.id = m.column_id JOIN holding_table t ON t.id = c.holding_id WHERE m.caveat IS NOT NULL",
    ),
];

/// Statement subjects by kind, as SQL returning (row id, key that survives a rebuild).
const SUBJECTS: [(&str, &str); 9] = [
    ("register", "SELECT id, pid FROM register"),
    ("table", "SELECT id, pid FROM tbl"),
    (
        "release",
        "SELECT r.id, t.pid || '/' || r.source_key FROM release r JOIN tbl t ON t.id = r.table_id",
    ),
    ("variable", "SELECT id, pid FROM variable"),
    (
        "segment",
        "SELECT s.id, v.pid || '@' || t.pid || '@' || s.start FROM segment s JOIN variable v ON v.id = s.variable_id JOIN tbl t ON t.id = s.table_id",
    ),
    (
        "occurrence",
        "SELECT o.id, t.pid || '/' || o.source_key || '@' || ifnull(o.start, '') FROM occurrence o JOIN tbl t ON t.id = o.table_id",
    ),
    ("valueset", "SELECT id, hash FROM valueset"),
    ("set", "SELECT id, pid FROM var_set"),
    ("class_version", "SELECT id, pid FROM class_version"),
];

fn subject_cte() -> String {
    SUBJECTS
        .iter()
        .map(|(kind, sql)| format!("SELECT '{kind}', * FROM ({sql})"))
        .collect::<Vec<_>>()
        .join(" UNION ALL ")
}

/// A statement is keyed by its file, kind and the stable keys of what it won (overrides,
/// relations), not by its hash: the hash covers the whole statement, so a non-text
/// edit would read as removed and added text, and file and kind alone merge statements.
fn statement_sql() -> String {
    format!(
        "WITH subject(kind, id, key) AS ({}), target(sid, t) AS (\
         SELECT o.statement_id, o.subject_kind || ':' || ifnull(k.key, o.subject_id) || '.' || o.field \
         FROM override o LEFT JOIN subject k ON k.kind = o.subject_kind AND k.id = o.subject_id \
         WHERE o.statement_id IS NOT NULL \
         UNION SELECT r.statement_id, r.kind || ' ' || ifnull(a.key, r.subject_id) || ' -> ' || ifnull(b.key, r.object_id) \
         FROM relation r LEFT JOIN subject a ON a.kind = r.subject_kind AND a.id = r.subject_id \
         LEFT JOIN subject b ON b.kind = r.object_kind AND b.id = r.object_id \
         WHERE r.statement_id IS NOT NULL) \
         SELECT s.file || ' ' || s.kind || ' ' || ifnull((SELECT group_concat(t, '; ') \
         FROM (SELECT t FROM target WHERE sid = s.id ORDER BY t)), ''), \
         json_array(ifnull(e.body, ''), ifnull(c.body, '')) FROM statement s \
         LEFT JOIN text e ON e.id = s.evidence_text LEFT JOIN text c ON c.id = s.caveat_text",
        subject_cte()
    )
}

fn schema(conn: &rusqlite::Connection) -> Result<(i64, Option<String>)> {
    let user = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    let meta = query(
        conn,
        "SELECT value FROM meta WHERE key = 'schema_version'",
        |r| r.get(0),
    )?;
    Ok((user, meta.into_iter().next()))
}

/// Each held column with its status ([`status`]) and its placements, and whether the
/// orderability classifier could read this side. An older holdings schema it cannot
/// answer leaves every status unclassified, and the rest of the diff goes on.
fn placements(conn: &rusqlite::Connection) -> Result<(HeldColumns, bool)> {
    let mut out: HeldColumns = BTreeMap::new();
    for column in query(
        conn,
        "SELECT t.schema_name, t.physical_name, c.name FROM holding_column c \
         JOIN holding_table t ON t.id = c.holding_id",
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )? {
        out.insert(column, ("unclassified", BTreeSet::new()));
    }
    let classified = match orderable::columns(conn) {
        Ok(columns) => {
            for c in columns {
                if let Some(entry) = out.get_mut(&(c.schema, c.physical, c.name)) {
                    entry.0 = status(c.reason);
                }
            }
            true
        }
        Err(_) => false,
    };
    for (column, placement) in query(
        conn,
        "SELECT t.schema_name, t.physical_name, c.name, m.table_pid, m.variable_pid, \
         ifnull(CAST(m.start AS TEXT), ''), ifnull(CAST(m.end AS TEXT), '') FROM holding_mapping m \
         JOIN holding_column c ON c.id = m.column_id JOIN holding_table t ON t.id = c.holding_id",
        |r| {
            Ok((
                (r.get(0)?, r.get(1)?, r.get(2)?),
                (r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?),
            ))
        },
    )? {
        if let Some((_, set)) = out.get_mut(&column) {
            set.insert(placement);
        }
    }
    Ok((out, classified))
}

/// `orderable`, or why the column is not: the classification the holdings build
/// reports (`crate::holdings::orderable`).
fn status(reason: Option<Reason>) -> &'static str {
    reason.map_or("orderable", Reason::as_str)
}

fn table_pids(placed: &BTreeSet<Placement>) -> String {
    let pids: BTreeSet<&str> = placed.iter().map(|p| p.0.as_str()).collect();
    if pids.is_empty() {
        "(none)".to_owned()
    } else {
        pids.into_iter().collect::<Vec<_>>().join(", ")
    }
}

const CLASSES: [&str; 4] = [
    "newly placed",
    "folded or renamed",
    "variable or interval changed",
    "unmapped",
];

/// The reason class of a placement change, from its table pids alone.
fn reason(old: &str, new: &str) -> &'static str {
    match (old, new) {
        ("(none)", _) => "newly placed",
        (_, "(none)") => "unmapped",
        (o, n) if o == n => "variable or interval changed",
        _ => "folded or renamed",
    }
}

fn shown(item: Item) -> Item {
    Item {
        counts: false,
        ..item
    }
}

/// Held columns by key: (status, placements).
type HeldColumns = BTreeMap<Column, (&'static str, BTreeSet<Placement>)>;

/// Orderable and per-reason totals, blocked tables, and the columns on one side only.
/// When either side's schema cannot answer the classifier, one line says so in place of
/// the totals and blocked tables.
fn totals(p: &Pair, old: &HeldColumns, new: &HeldColumns, classified: bool) -> Result<Vec<Item>> {
    let mut counts = Vec::new();
    if classified {
        counts = orderability(p, old, new)?;
    } else {
        let (user, _) = schema(&p.old)?;
        counts.push(shown(Item::new(
            json!({"status": "orderability", "compared": false, "old_schema": user}),
            format!("orderability: not comparable, holdings schema {user}"),
        )));
    }
    let only = |a: &BTreeMap<Column, _>, b: &BTreeMap<Column, _>| -> Vec<Value> {
        a.keys()
            .filter(|k| !b.contains_key(*k))
            .map(|(s, t, c)| json!({"schema": s, "table": t, "column": c}))
            .collect()
    };
    for (name, list) in [
        ("only in old", only(old, new)),
        ("only in new", only(new, old)),
    ] {
        if !list.is_empty() {
            counts.push(Item::new(
                json!({"status": name, "columns": list}),
                format!("columns {name}: {}", list.len()),
            ));
        }
    }
    Ok(counts)
}

/// Orderable and per-reason totals and blocked tables, both sides classified.
fn orderability(p: &Pair, old: &HeldColumns, new: &HeldColumns) -> Result<Vec<Item>> {
    let count = |side: &HeldColumns| {
        let mut t: BTreeMap<&str, usize> = BTreeMap::new();
        for (s, _) in side.values() {
            *t.entry(s).or_default() += 1;
        }
        t
    };
    let (to, tn) = (count(old), count(new));
    let mut counts: Vec<Item> = std::iter::once("orderable")
        .chain(Reason::ALL.iter().map(|r| r.as_str()))
        .filter(|s| to.contains_key(s) || tn.contains_key(s))
        .map(|s| {
            let (o, n) = (
                to.get(s).copied().unwrap_or(0),
                tn.get(s).copied().unwrap_or(0),
            );
            let item = Item::new(
                json!({"status": s, "old": o, "new": n}),
                format!("{s}: {o} → {n}"),
            );
            if o == n { shown(item) } else { item }
        })
        .collect();
    // Blocked tables as the build reports them, by (schema, table).
    let blocked = |conn| -> Result<BTreeSet<(Option<String>, String)>> {
        let summary = orderable::summary(conn)?;
        Ok(summary["tables"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|t| !t["blocked"].is_null())
            .map(|t| {
                (
                    t["schema"].as_str().map(str::to_owned),
                    t["table"].as_str().unwrap_or_default().to_owned(),
                )
            })
            .collect())
    };
    let (bo, bn) = (blocked(&p.old)?, blocked(&p.new)?);
    let item = Item::new(
        json!({"status": "blocked tables", "old": bo.len(), "new": bn.len()}),
        format!("blocked tables: {} → {}", bo.len(), bn.len()),
    );
    counts.push(if bo == bn { shown(item) } else { item });
    // A blocked table that left the export is a removed column set, listed below, not
    // an unblocked table.
    let held: BTreeSet<(Option<String>, String)> =
        new.keys().map(|(s, t, _)| (s.clone(), t.clone())).collect();
    let still: BTreeSet<_> = bo.intersection(&held).cloned().collect();
    for (name, a, b) in [("newly blocked", &bn, &bo), ("unblocked", &still, &bn)] {
        let list: Vec<Value> = a
            .difference(b)
            .map(|(s, t)| json!({"schema": s, "table": t}))
            .collect();
        if !list.is_empty() {
            counts.push(Item::new(
                json!({"status": name, "tables": list}),
                format!("tables {name}: {}", list.len()),
            ));
        }
    }
    Ok(counts)
}

fn held_columns(p: &Pair) -> Result<Vec<Section>> {
    let ((old, old_classified), (new, new_classified)) = (placements(&p.old)?, placements(&p.new)?);
    let classified = old_classified && new_classified;
    let mut counts = totals(p, &old, &new, classified)?;

    let mut moves: BTreeMap<(String, String), Vec<Value>> = BTreeMap::new();
    let mut statuses: BTreeMap<(&str, &str), Vec<Value>> = BTreeMap::new();
    for (key, (od, op)) in &old {
        let Some((nd, np)) = new.get(key) else {
            continue;
        };
        let column = json!({"schema": key.0, "table": key.1, "column": key.2});
        if op != np {
            let mut c = column;
            c["old"] = json!(op);
            c["new"] = json!(np);
            moves
                .entry((table_pids(op), table_pids(np)))
                .or_default()
                .push(c);
        } else if classified && od != nd {
            statuses.entry((*od, *nd)).or_default().push(column);
        }
    }
    let mut moves: Vec<_> = moves.into_iter().collect();
    // Largest groups first, ties in key order.
    moves.sort_by(|a, b| b.1.len().cmp(&a.1.len()).then(a.0.cmp(&b.0)));
    let mut classes: BTreeMap<&str, Vec<Item>> = BTreeMap::new();
    for ((o, n), columns) in moves {
        let class = reason(&o, &n);
        classes.entry(class).or_default().push(Item::new(
            json!({"old": o, "new": n, "columns": columns}),
            format!("{o} → {n}: {} columns", columns.len()),
        ));
    }
    let status_items = statuses
        .into_iter()
        .map(|((o, n), columns)| {
            Item::new(
                json!({"old": o, "new": n, "columns": columns}),
                format!("{o} → {n}: {} columns", columns.len()),
            )
        })
        .collect();
    for class in CLASSES {
        let n: usize = classes.get(class).map_or(0, |items| {
            items
                .iter()
                .map(|i| i.json["columns"].as_array().map_or(0, Vec::len))
                .sum()
        });
        if n > 0 {
            counts.push(Item::new(
                json!({"status": "placement changed", "class": class, "columns": n}),
                format!("placement changed, {class}: {n} columns"),
            ));
        }
    }
    let mut placement = Section {
        key: "placement_changes",
        title: "changed placements (by old → new table_pid)",
        groups: Vec::new(),
    };
    for class in CLASSES {
        if let Some(items) = classes.remove(class) {
            placement.groups.push((class, items));
        }
    }
    if placement.groups.is_empty() {
        placement.groups.push(("", Vec::new()));
    }
    Ok(vec![
        Section::flat("placement", "held-column placement", counts),
        placement,
        Section::flat(
            "status_changes",
            "orderability status changes (old → new reason)",
            status_items,
        ),
    ])
}

/// Per kind: counts, and the keys (never the bodies) changed, added and removed.
fn texts(p: &Pair) -> Result<Section> {
    // A column one side lacks is named by the schema changes, never compared.
    let noted = has_quality_notes(&p.old)? && has_quality_notes(&p.new)?;
    let kinds = OCCURRENCE_TEXT
        .iter()
        .filter(|(_, column)| noted || *column != "quality_note_text")
        .map(|(kind, column)| {
            (
                format!("occurrence {kind}"),
                format!(
                    "SELECT t.pid || '/' || o.source_key || '@' || ifnull(o.start, '') || '-' || ifnull(o.end, ''), d.body FROM occurrence o JOIN tbl t ON t.id = o.table_id JOIN text d ON d.id = o.{column}"
                ),
            )
        })
        .chain(TEXT.iter().map(|&(kind, sql)| (kind.to_owned(), sql.to_owned())))
        .chain([("statement".to_owned(), statement_sql())]);
    let mut items = Vec::new();
    for (kind, sql) in kinds {
        let (old, new) = (memberships(&p.old, &sql)?, memberships(&p.new, &sql)?);
        let changed: Vec<&String> = old
            .iter()
            .filter(|(k, v)| new.get(*k).is_some_and(|n| n != *v))
            .map(|(k, _)| k)
            .collect();
        let added: Vec<&String> = new.keys().filter(|k| !old.contains_key(*k)).collect();
        let removed: Vec<&String> = old.keys().filter(|k| !new.contains_key(*k)).collect();
        let item = Item::new(
            json!({"kind": kind, "old": old.len(), "new": new.len(),
                   "changed": changed, "added": added, "removed": removed}),
            format!(
                "{kind}: {} → {}; changed {}, added {}, removed {}",
                old.len(),
                new.len(),
                changed.len(),
                added.len(),
                removed.len()
            ),
        );
        items.push(
            if changed.is_empty() && added.is_empty() && removed.is_empty() {
                shown(item)
            } else {
                item
            },
        );
    }
    Ok(Section::flat("text", "reader-visible text", items))
}

fn bag(conn: &rusqlite::Connection, sql: &str) -> Result<Bag> {
    let mut out = Bag::new();
    for k in query(conn, sql, |r| {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
    })? {
        *out.entry(k).or_default() += 1;
    }
    Ok(out)
}

/// Per-code counts and the (code, subject, period) multiset differences.
fn delta(key: &'static str, title: &'static str, pair: &Pair, sql: &str) -> Result<Section> {
    let (old, new) = (bag(&pair.old, sql)?, bag(&pair.new, sql)?);
    let keys: BTreeSet<_> = old.keys().chain(new.keys()).collect();
    let mut by_code: BTreeMap<&str, [i64; 4]> = BTreeMap::new();
    let mut lists: BTreeMap<&str, (Vec<Value>, Vec<Value>)> = BTreeMap::new();
    for k in keys {
        let (o, n) = (
            old.get(k).copied().unwrap_or(0),
            new.get(k).copied().unwrap_or(0),
        );
        let e = by_code.entry(&k.0).or_default();
        e[0] += o;
        e[1] += n;
        let row = json!([k.1, k.2, k.3]);
        let l = lists.entry(&k.0).or_default();
        for _ in 0..(n - o).max(0) {
            e[2] += 1;
            l.0.push(row.clone());
        }
        for _ in 0..(o - n).max(0) {
            e[3] += 1;
            l.1.push(row.clone());
        }
    }
    let items = by_code
        .into_iter()
        .filter(|(_, c)| c[2] > 0 || c[3] > 0)
        .map(|(code, [o, n, a, r])| {
            let (added, removed) = lists.remove(code).unwrap_or_default();
            Item::new(
                json!({"code": code, "old": o, "new": n, "added": added, "removed": removed}),
                format!("{code}: {o} → {n}; added {a}, removed {r}"),
            )
        })
        .collect();
    Ok(Section::flat(key, title, items))
}

/// The deliveries whose edition disagrees with the primary (`release.edition_disagreement`,
/// the order check's warning), keyed by table and source key. Catalogs before schema 12
/// carry the fact as F7 findings instead: the section says so and compares nothing.
fn editions(p: &Pair) -> Result<Section> {
    let has = |conn: &rusqlite::Connection| -> Result<bool> {
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('release')
                           WHERE name = 'edition_disagreement')",
            [],
            |r| r.get(0),
        )?)
    };
    if !has(&p.old)? || !has(&p.new)? {
        return Ok(Section::flat(
            "editions",
            "edition disagreements",
            vec![shown(Item::new(
                json!({"compared": false}),
                "editions: not compared, one side predates catalog schema 12".to_owned(),
            ))],
        ));
    }
    delta(
        "editions",
        "edition disagreements (by table/delivery, period)",
        p,
        "SELECT 'edition_disagreement', t.pid || '/' || r.source_key, \
         ifnull(CAST(r.start AS TEXT), ''), ifnull(CAST(r.end AS TEXT), '') \
         FROM release r JOIN tbl t ON t.id = r.table_id WHERE r.edition_disagreement = 1",
    )
}

/// Each table's disposition and stored delivery, keyed by its stored schema and name,
/// with the kept extract a `superseded` one names (crates/DESIGN.md, "Cumulative
/// tables"). Holdings before schema 11 have no `superseded_by`; there the field is blank
/// on both sides.
fn dispositions(p: &Pair) -> Result<Section> {
    let has = |conn: &rusqlite::Connection| -> Result<bool> {
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('holding_table') WHERE name = 'superseded_by')",
            [],
            |r| r.get(0),
        )?)
    };
    let kept = if has(&p.old)? && has(&p.new)? {
        "ifnull((SELECT json_array(s.schema_name, s.physical_name) FROM holding_table s \
         WHERE s.id = t.superseded_by), '')"
    } else {
        "''"
    };
    delta(
        "dispositions",
        "table dispositions (by table: disposition and delivery, superseded by)",
        p,
        &format!(
            "SELECT t.disposition, json_array(t.schema_name, t.physical_name), \
             ifnull(t.delivery, ''), {kept} FROM holding_table t"
        ),
    )
}

/// The linkage spaces (id, name, order) and each table's space, keyed by its stored
/// schema and name. Holdings before schema 8 have no spaces: the section says so and
/// compares nothing, and the schema changes list the added table and column.
fn spaces(p: &Pair) -> Result<Section> {
    let has = |conn: &rusqlite::Connection| -> Result<bool> {
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'holding_space')",
            [],
            |r| r.get(0),
        )?)
    };
    if !has(&p.old)? || !has(&p.new)? {
        return Ok(Section::flat(
            "spaces",
            "linkage spaces",
            vec![shown(Item::new(
                json!({"compared": false}),
                "spaces: not compared, one side predates holdings schema 8".to_owned(),
            ))],
        ));
    }
    delta(
        "spaces",
        "linkage spaces (by id, name, order) and table spaces (by table)",
        p,
        "SELECT 'space', id, name, CAST(ord AS TEXT) FROM holding_space UNION ALL \
         SELECT 'table space', json_array(schema_name, physical_name), space, '' \
         FROM holding_table",
    )
}

/// The packed columns, by table/column with their separator: a changed separator lists
/// as one removed and one added. Holdings before schema 15 mark none.
fn packed(p: &Pair) -> Result<Section> {
    let has = |conn: &rusqlite::Connection| -> Result<bool> {
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('holding_column') WHERE name = 'packed')",
            [],
            |r| r.get(0),
        )?)
    };
    if !has(&p.old)? || !has(&p.new)? {
        return Ok(Section::flat(
            "packed",
            "packed columns",
            vec![shown(Item::new(
                json!({"compared": false}),
                "packed: not compared, one side predates holdings schema 15".to_owned(),
            ))],
        ));
    }
    delta(
        "packed",
        "packed columns (by table/column, separator)",
        p,
        "SELECT 'packed', json_array(t.schema_name, t.physical_name) || '/' || c.name, c.packed, '' \
         FROM holding_column c JOIN holding_table t ON t.id = c.holding_id WHERE c.packed IS NOT NULL",
    )
}

/// The spell tables' end columns (crates/DESIGN.md, "Spell overlap"), by table with the
/// start and end column: a redirected end lists as one removed and one added. Holdings
/// before schema 16 declare none.
fn spell_ends(p: &Pair) -> Result<Section> {
    let has = |conn: &rusqlite::Connection| -> Result<bool> {
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('holding_table') \
             WHERE name = 'period_end_column_id')",
            [],
            |r| r.get(0),
        )?)
    };
    if !has(&p.old)? || !has(&p.new)? {
        return Ok(Section::flat(
            "spell_ends",
            "spell end columns",
            vec![shown(Item::new(
                json!({"compared": false}),
                "spell_ends: not compared, one side predates holdings schema 16".to_owned(),
            ))],
        ));
    }
    delta(
        "spell_ends",
        "spell end columns (by table, start, end)",
        p,
        "SELECT 'spell_end', json_array(t.schema_name, t.physical_name), s.name, e.name \
         FROM holding_table t JOIN holding_column e ON e.id = t.period_end_column_id \
         JOIN holding_column s ON s.id = t.period_column_id",
    )
}

/// The columns marked as löpnummer (pseudonymised keys, written as int64), by table and column. Holdings
/// before schema 14 mark none: the section says so and compares nothing.
fn lopnr(p: &Pair) -> Result<Section> {
    let has = |conn: &rusqlite::Connection| -> Result<bool> {
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('holding_column') WHERE name = 'lopnr')",
            [],
            |r| r.get(0),
        )?)
    };
    if !has(&p.old)? || !has(&p.new)? {
        return Ok(Section::flat(
            "lopnr",
            "löpnummer columns",
            vec![shown(Item::new(
                json!({"compared": false}),
                "lopnr: not compared, one side predates holdings schema 14".to_owned(),
            ))],
        ));
    }
    delta(
        "lopnr",
        "löpnummer columns (by table/column)",
        p,
        "SELECT 'lopnr', json_array(t.schema_name, t.physical_name) || '/' || c.name, '', '' \
         FROM holding_column c JOIN holding_table t ON t.id = c.holding_id WHERE c.lopnr = 1",
    )
}

/// The holdings sections, and (old, current) holdings schemas when they differ. Equal
/// schemas diff as always. Otherwise NEW must be on this build's holdings schema and OLD
/// on an older one, each with `user_version` equal to `meta.schema_version`.
pub(super) fn sections(p: &Pair, old_path: &str, new_path: &str) -> Result<Report> {
    let (os, ns) = (schema(&p.old)?, schema(&p.new)?);
    if os == ns {
        return Ok((same_schema(p, &os)?, None));
    }
    let version = |(user, meta): &(i64, Option<String>)| {
        meta.as_deref()
            .and_then(|m| m.parse::<u32>().ok())
            .filter(|m| i64::from(*m) == *user)
    };
    let current = reg_core::HOLDINGS_SCHEMA_VERSION;
    let old = match (version(&os), version(&ns)) {
        (Some(old), Some(new)) if new == current && old < new => old,
        _ => {
            return Err(format!(
                "holdings schema mismatch: (user_version, schema_version) {old_path} {os:?}, {new_path} {ns:?}"
            )
            .into());
        }
    };
    // A query the older schema cannot answer is a located refusal, not a silent gap.
    let sections = (|| -> Result<Vec<Section>> {
        let (mut changes, _) = super::schema_changes(p)?;
        // The version itself counts: a bump that changes only a CHECK, a type or an
        // index has no one-sided table or column, yet is still a schema-only difference.
        changes.groups.insert(
            0,
            (
                "version",
                vec![Item::new(
                    json!({"old": old, "new": current}),
                    format!("holdings schema {old} → {current}"),
                )],
            ),
        );
        let mut out = vec![changes];
        out.extend(same_schema(p, &os)?);
        Ok(out)
    })()
    .map_err(|e| format!("{old_path}: holdings schema {old} is not comparable: {e}"))?;
    Ok((sections, Some((old, current))))
}

/// Every section but schema changes; `os` is the old side's (`user_version`, `schema_version`).
fn same_schema(p: &Pair, os: &(i64, Option<String>)) -> Result<Vec<Section>> {
    let meta_sql = "SELECT key, value FROM meta WHERE key IN \
                    ('generation_id', 'steward_commit', 'compiler_digest') ORDER BY key";
    let meta = |conn| {
        query(conn, meta_sql, |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        })
    };
    let (om, nm) = (meta(&p.old)?, meta(&p.new)?);
    let mut sides = vec![shown(Item::new(
        json!({"user_version": os.0, "schema_version": os.1}),
        format!(
            "schema: user_version {}, schema_version {}",
            os.0,
            os.1.as_deref().unwrap_or("-")
        ),
    ))];
    for (side, m) in [("old", om), ("new", nm)] {
        let text = m
            .iter()
            .map(|(k, v)| format!("{k} {}", v.as_deref().unwrap_or("-")))
            .collect::<Vec<_>>()
            .join("; ");
        let obj: serde_json::Map<String, Value> =
            m.into_iter().map(|(k, v)| (k, json!(v))).collect();
        sides.push(shown(Item::new(
            json!({"side": side, "meta": obj}),
            format!("{side}: {text}"),
        )));
    }
    let notices_sql = "SELECT n.code, json_array(t.schema_name, t.physical_name) || '/' || ifnull(c.name, ''), \
                       ifnull(CAST(n.start AS TEXT), ''), ifnull(CAST(n.end AS TEXT), '') \
                       FROM holding_notice n JOIN holding_table t ON t.id = n.holding_id \
                       LEFT JOIN holding_column c ON c.id = n.column_id";
    let mut out = vec![Section::flat("meta", "holdings", sides)];
    out.extend(held_columns(p)?);
    out.push(texts(p)?);
    out.push(delta(
        "notices",
        "holdings notices (by code, table/column, period)",
        p,
        notices_sql,
    )?);
    out.push(editions(p)?);
    out.push(spaces(p)?);
    out.push(lopnr(p)?);
    out.push(packed(p)?);
    out.push(spell_ends(p)?);
    out.push(dispositions(p)?);
    Ok(out)
}
