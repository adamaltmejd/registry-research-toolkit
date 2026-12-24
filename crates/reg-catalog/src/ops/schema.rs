//! `schema` and `diff` (schema.md §2.1, "Schema of a table" and "Schema diff"): one
//! line per (table, variable, folded spelling) over a period, and two periods' lines
//! joined on variable.

use std::collections::BTreeMap;

use rusqlite::{Connection, OptionalExtension};
use serde::Serialize;
use serde_json::{Value, json};
use utoipa::ToSchema;

use super::shape::{self, ValueSetNames, ValueSetRef, value_set};
use super::{
    Cache, HeldClip, Operation, Param, Params, Period, Server, Type, component, cursor, refs,
};
use crate::{Error, rows};

pub const OPERATIONS: &[Operation] = &[
    Operation {
        name: "schema",
        paths: &["/api/schema/{ref}"],
        tool: Some("schema"),
        description: "The columns of a table, a register or a variable's tables over a period, \
            with type, length, value set, role and row key. A line's value set is named in \
            `value_set_names`, by hash.",
        params: &[
            Param::required("ref", Type::Ref),
            Param::optional("period", Type::Period),
            Param::optional("table", Type::Ref),
            Param::optional("limit", Type::Limit),
            Param::optional("cursor", Type::Cursor),
        ],
        cache: Cache::Minute,
        run: schema,
        result: component::<SchemaPage>,
    },
    Operation {
        name: "diff",
        paths: &["/api/diff/{ref}"],
        tool: Some("schema"),
        description: "Compare a table's or register's columns at two periods: added, removed \
            and changed (name, type, length, value set).",
        params: &[
            Param::required("ref", Type::Ref),
            Param::required("from", Type::Period),
            Param::required("to", Type::Period),
            Param::optional("table", Type::Ref),
        ],
        cache: Cache::Minute,
        run: diff,
        result: component::<Diff>,
    },
];

#[derive(Serialize, ToSchema)]
pub struct SchemaPage {
    items: Vec<SchemaLine>,
    #[schema(required = true)]
    next_cursor: Option<String>,
    /// The names of the value sets the page's lines refer to, by hash.
    #[serde(skip_serializing_if = "ValueSetNames::is_empty")]
    value_set_names: ValueSetNames,
}

/// One variable under one column name in one table.
#[derive(Serialize, ToSchema)]
pub struct SchemaLine {
    table: String,
    /// In a table two of whose releases share days, the release this column is in (an
    /// order names it in `releases`); absent elsewhere. Lines of one variable in two
    /// releases may overlap.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    release: Option<String>,
    variable: String,
    /// The variable's label.
    name: String,
    spelling: String,
    #[schema(required = true)]
    r#type: Option<String>,
    #[schema(required = true)]
    length: Option<i64>,
    #[schema(required = true)]
    value_set: Option<ValueSetRef>,
    role: String,
    /// One of the table's row keys, curated; never inferred from `identifier`.
    row_key: bool,
    state: String,
    /// Its period, cut to the requested one.
    period: Period,
}

#[derive(Serialize, ToSchema)]
pub struct Diff {
    fqid: String,
    /// The request's `from`.
    from: String,
    /// The request's `to`.
    to: String,
    tables: Vec<DiffTable>,
    /// The names of the value sets the lines and changes refer to, by hash.
    #[serde(skip_serializing_if = "ValueSetNames::is_empty")]
    value_set_names: ValueSetNames,
}

#[derive(Serialize, ToSchema)]
pub struct DiffTable {
    table: String,
    added: Vec<SchemaLine>,
    removed: Vec<SchemaLine>,
    changed: Vec<DiffChanged>,
    summary: DiffSummary,
}

#[derive(Serialize, ToSchema)]
pub struct DiffChanged {
    variable: String,
    changes: Vec<DiffChange>,
}

/// One field that differs between the two periods: `spelling`, `type`, `length` or
/// `value_set`.
#[derive(Serialize, ToSchema)]
pub struct DiffChange {
    field: &'static str,
    #[schema(value_type = Value)]
    from: Value,
    #[schema(value_type = Value)]
    to: Value,
}

#[derive(Serialize, ToSchema)]
pub struct DiffSummary {
    added: usize,
    removed: usize,
    changed: usize,
    unchanged: usize,
}

/// What a ref's lines are read from: its tables by pid, each with its local ids in
/// every origin that has segments for it.
struct Scope {
    fqid: String,
    tables: Vec<ScopeTable>,
}

struct ScopeTable {
    pid: String,
    /// (origin, table id, variable id for a variable ref).
    locals: Vec<(usize, i64, Option<i64>)>,
}

/// The tables of `value`: a table, a register's tables (implicit included) or, when
/// `variable_ok`, the tables a variable's segments are in, over every origin; in
/// steward mode only held ones. `table` keeps one of them.
fn scope(
    server: &Server,
    conn: &Connection,
    origins: &[Connection],
    value: &str,
    table: Option<&str>,
    variable_ok: bool,
    operation: &str,
) -> Result<Scope, Error> {
    let hit = refs::resolve(conn, value)?;
    let (local, sql) = match hit.kind.as_str() {
        "table" => (
            "SELECT id FROM tbl WHERE pid = ?",
            "SELECT id, pid FROM tbl WHERE id = ?",
        ),
        "register" => (
            "SELECT id FROM register WHERE pid = ?",
            "SELECT id, pid FROM tbl WHERE register_id = ? ORDER BY pid",
        ),
        "variable" if variable_ok => (
            "SELECT id FROM variable WHERE pid = ?",
            "SELECT DISTINCT t.id, t.pid FROM segment s JOIN tbl t ON t.id = s.table_id
             WHERE s.variable_id = ? ORDER BY t.pid",
        ),
        kind => {
            return Err(refs::wrong_kind(
                value,
                kind,
                &format!("which {operation} does not take"),
            ));
        }
    };
    // The narrowing table may be the steward's own: the first origin naming it wins,
    // and the ref's origin's error stands when none does.
    let keep = table
        .map(|table| {
            let pid = |db: &Connection| -> Result<String, Error> {
                let id = refs::table(db, table)?;
                Ok(db.query_row("SELECT pid FROM tbl WHERE id = ?", [id], |row| row.get(0))?)
            };
            origins
                .iter()
                .find_map(|db| pid(db).ok())
                .map_or_else(|| pid(conn), Ok)
        })
        .transpose()?;
    let mut tables: BTreeMap<String, Vec<(usize, i64, Option<i64>)>> = BTreeMap::new();
    for (origin, db) in origins.iter().enumerate() {
        let Some(id) = db
            .query_row(local, [&hit.pid], |row| row.get::<_, i64>(0))
            .optional()?
        else {
            continue;
        };
        let variable = (hit.kind == "variable").then_some(id);
        for (table, pid) in rows(db, sql, [id], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })? {
            if server.catalog.serves("table", &pid) {
                tables
                    .entry(pid)
                    .or_default()
                    .push((origin, table, variable));
            }
        }
    }
    if let (Some(table), Some(pid)) = (table, &keep) {
        if !tables.contains_key(pid) {
            return Err(Error::invalid_ref(
                table,
                format!("{table:?} is not one of the tables of {value:?}."),
            ));
        }
        tables.retain(|t, _| t == pid);
    }
    Ok(Scope {
        fqid: hit.pid,
        tables: tables
            .into_iter()
            .map(|(pid, locals)| ScopeTable { pid, locals })
            .collect(),
    })
}

/// One (table, release, variable, folded spelling) over the request: the fields are those
/// of its latest segment inside the request.
struct Line {
    /// Index of the database origin `valueset_id` belongs to.
    origin: usize,
    table: String,
    release: Option<String>,
    variable: String,
    name: String,
    folded: String,
    spelling: String,
    dtype: Option<String>,
    length: Option<i64>,
    valueset_id: Option<i64>,
    role: String,
    row_key: bool,
    state: String,
    /// First segment start to last segment end, clipped to the request.
    start: i64,
    end: i64,
}

/// The lines of `tables` over `[from, to)`, ordered by (table pid, variable pid,
/// start, spelling). In steward mode each segment is first clipped to the years its
/// variable is held in its table, and one held in none of them is dropped, so an
/// unheld segment never supplies a line's facts (crates/DESIGN.md, "A steward
/// deployment serves its holdings only").
fn lines(
    server: &Server,
    origins: &[Connection],
    tables: &[ScopeTable],
    (from, to): (i64, i64),
) -> Result<Vec<Line>, Error> {
    let extra = server.catalog.connect_holdings()?;
    let mut held = extra.as_ref().map(HeldClip::new).transpose()?;
    let mut segments: Vec<Line> = Vec::new();
    for table in tables {
        for &(origin, id, variable) in &table.locals {
            let mut stmt = origins[origin].prepare_cached(
                "SELECT v.pid, l.body, f.folded, sp.exact, s.dtype, s.length, s.valueset_id,
                        s.role, s.state, s.start, s.end, s.row_key, rn.body
                 FROM segment s
                   JOIN variable v ON v.id = s.variable_id
                   JOIN text l ON l.id = v.label_text
                   JOIN name_fold f ON f.id = s.fold_id
                   JOIN spelling sp ON sp.id = s.spelling_id
                   LEFT JOIN release r ON r.id = s.release_id
                   LEFT JOIN text rn ON rn.id = r.name_text
                 WHERE s.table_id = ?1 AND (?2 IS NULL OR s.variable_id = ?2)
                   AND s.start < ?4 AND ?3 < s.end",
            )?;
            let found = stmt.query_map(rusqlite::params![id, variable, from, to], |row| {
                Ok(Line {
                    origin,
                    table: table.pid.clone(),
                    release: row.get(12)?,
                    variable: row.get(0)?,
                    name: row.get(1)?,
                    folded: row.get(2)?,
                    spelling: row.get(3)?,
                    dtype: row.get(4)?,
                    length: row.get(5)?,
                    valueset_id: row.get(6)?,
                    role: row.get(7)?,
                    row_key: row.get(11)?,
                    state: row.get(8)?,
                    start: row.get::<_, i64>(9)?.max(from),
                    end: row.get::<_, i64>(10)?.min(to),
                })
            })?;
            for segment in found {
                segments.push(segment?);
            }
        }
    }
    if let Some(held) = held.as_mut() {
        segments = held_lines(held, segments)?;
    }
    segments.sort_by(|a, b| {
        (&a.table, &a.release, &a.variable, &a.folded, a.start).cmp(&(
            &b.table,
            &b.release,
            &b.variable,
            &b.folded,
            b.start,
        ))
    });
    let mut out: Vec<Line> = Vec::new();
    for segment in segments {
        // A group's segments are now adjacent and in start order: a later one
        // replaces the fields and extends the end.
        match out.last_mut() {
            Some(last)
                if last.table == segment.table
                    && last.release == segment.release
                    && last.variable == segment.variable
                    && last.folded == segment.folded =>
            {
                *last = Line {
                    start: last.start,
                    end: last.end.max(segment.end),
                    ..segment
                };
            }
            _ => out.push(segment),
        }
    }
    out.sort_by(|a, b| a.key().cmp(&b.key()));
    Ok(out)
}

impl Line {
    /// The page order and cursor key: (table, variable, start, spelling, release name or
    /// empty; a release name is never empty).
    fn key(&self) -> (&str, &str, i64, &str, &str) {
        (
            &self.table,
            &self.variable,
            self.start,
            &self.spelling,
            self.release.as_deref().unwrap_or_default(),
        )
    }

    fn shape(
        self,
        server: &Server,
        origins: &[Connection],
        value_set_names: &mut ValueSetNames,
    ) -> Result<SchemaLine, Error> {
        let conn = &origins[self.origin];
        Ok(SchemaLine {
            table: self.table,
            release: self.release,
            variable: self.variable,
            name: self.name,
            spelling: self.spelling,
            r#type: self.dtype,
            length: self.length,
            value_set: self
                .valueset_id
                .map_or(Ok(None), |id| value_set(conn, id).map(Some))?
                .map(|set| set.filed(value_set_names)),
            role: self.role,
            row_key: self.row_key,
            state: self.state,
            period: server.period(self.start, self.end),
        })
    }
}

const SEPARATOR: char = '\u{1f}';

/// A cursor's position: the key of the last line returned ([`Line::key`]).
fn position(text: &str) -> Result<(String, String, i64, String, String), Error> {
    let parts: Vec<&str> = text.split(SEPARATOR).collect();
    let &[table, variable, start, spelling, release] = parts.as_slice() else {
        return Err(cursor::invalid("Cursor is malformed."));
    };
    let start = start
        .parse()
        .map_err(|_| cursor::invalid("Cursor is malformed."))?;
    Ok((
        table.to_owned(),
        variable.to_owned(),
        start,
        spelling.to_owned(),
        release.to_owned(),
    ))
}

fn schema(server: &Server, params: &Params) -> Result<Value, Error> {
    let limit = super::limit(params)?;
    let request = super::days(params, "period")?.unwrap_or((i64::MIN, i64::MAX));
    // The cursor is checked before the ref: a cursor from another generation is stale
    // whatever its ref now resolves to.
    let (offset, after) = match cursor::start(server, params, "cursor", "", usize::MAX)? {
        Some((offset, text)) => (offset, Some(position(&text)?)),
        None => (0, None),
    };
    let conn = server.catalog.connect_for_ref(params["ref"])?;
    let origins = server.catalog.origins()?;
    let scope = scope(
        server,
        &conn,
        &origins,
        params["ref"],
        params.get("table").copied(),
        true,
        "schema",
    )?;
    // simplify: every line of the ref is built, then paged in memory; page in SQL if a
    // register's lines pass a few thousand.
    let mut rest: Vec<Line> = lines(server, &origins, &scope.tables, request)?
        .into_iter()
        .filter(|l| {
            after.as_ref().is_none_or(|(t, v, start, s, r)| {
                l.key() > (t.as_str(), v.as_str(), *start, s.as_str(), r.as_str())
            })
        })
        .take(limit + 1)
        .collect();
    let next_cursor = cursor::next(&mut rest, limit, |last| {
        let (table, variable, start, spelling, release) = last.key();
        Some(cursor::token(
            server,
            params,
            "",
            offset + limit,
            &format!(
                "{table}{SEPARATOR}{variable}{SEPARATOR}{start}{SEPARATOR}{spelling}\
                 {SEPARATOR}{release}"
            ),
        ))
    });
    let mut value_set_names = ValueSetNames::default();
    let items = rest
        .into_iter()
        .map(|l| l.shape(server, &origins, &mut value_set_names))
        .collect::<Result<_, _>>()?;
    Ok(serde_json::to_value(SchemaPage {
        items,
        next_cursor,
        value_set_names,
    })
    .expect("SchemaPage serializes"))
}

/// One line per variable at a period: the one with the latest start.
// simplify: on a day two releases share, the last line in key order stands (at one start,
// the later release name), so `diff` compares one release's column there; key `diff` by
// release if a concurrent table's diff is ever asked about.
fn by_variable(lines: Vec<Line>) -> BTreeMap<String, Line> {
    let mut map = BTreeMap::new();
    for line in lines {
        map.insert(line.variable.clone(), line);
    }
    map
}

/// The changes between a variable's lines at the two periods, in the order spelling,
/// type, length, value set.
fn changes(
    origins: &[Connection],
    from: &Line,
    to: &Line,
    value_set_names: &mut ValueSetNames,
) -> Result<Vec<DiffChange>, Error> {
    let mut out = Vec::new();
    if from.spelling != to.spelling {
        out.push(DiffChange {
            field: "spelling",
            from: json!(from.spelling),
            to: json!(to.spelling),
        });
    }
    if from.dtype != to.dtype {
        out.push(DiffChange {
            field: "type",
            from: json!(from.dtype),
            to: json!(to.dtype),
        });
    }
    if from.length != to.length {
        out.push(DiffChange {
            field: "length",
            from: json!(from.length),
            to: json!(to.length),
        });
    }
    // A value set is content-addressed: compare hashes, since the two lines' ids may
    // belong to different origins whose names for the same set differ.
    let set = |line: &Line| {
        line.valueset_id
            .map(|id| value_set(&origins[line.origin], id))
            .transpose()
    };
    let (before, after) = (set(from)?, set(to)?);
    if before.as_ref().map(|v| &v.set.hash) != after.as_ref().map(|v| &v.set.hash) {
        let mut side = |set: Option<shape::ValueSet>| {
            serde_json::to_value(set.map(|v| v.filed(value_set_names)))
                .expect("ValueSetRef serializes")
        };
        out.push(DiffChange {
            field: "value_set",
            from: side(before),
            to: side(after),
        });
    }
    Ok(out)
}

fn diff(server: &Server, params: &Params) -> Result<Value, Error> {
    let from = super::days(params, "from")?.expect("a required parameter");
    let to = super::days(params, "to")?.expect("a required parameter");
    let conn = server.catalog.connect_for_ref(params["ref"])?;
    let origins = server.catalog.origins()?;
    let scope = scope(
        server,
        &conn,
        &origins,
        params["ref"],
        params.get("table").copied(),
        false,
        "diff",
    )?;
    let mut tables = Vec::new();
    let mut value_set_names = ValueSetNames::default();
    for table in &scope.tables {
        let one = std::slice::from_ref(table);
        let before = by_variable(lines(server, &origins, one, from)?);
        let mut after = by_variable(lines(server, &origins, one, to)?);
        let (mut removed, mut changed, mut unchanged) = (Vec::new(), Vec::new(), 0);
        for (variable, line) in before {
            match after.remove(&variable) {
                None => removed.push(line.shape(server, &origins, &mut value_set_names)?),
                Some(now) => {
                    let differences = changes(&origins, &line, &now, &mut value_set_names)?;
                    if differences.is_empty() {
                        unchanged += 1;
                    } else {
                        changed.push(DiffChanged {
                            variable,
                            changes: differences,
                        });
                    }
                }
            }
        }
        let added = after
            .into_values()
            .map(|line| line.shape(server, &origins, &mut value_set_names))
            .collect::<Result<Vec<_>, _>>()?;
        let summary = DiffSummary {
            added: added.len(),
            removed: removed.len(),
            changed: changed.len(),
            unchanged,
        };
        tables.push(DiffTable {
            table: table.pid.clone(),
            added,
            removed,
            changed,
            summary,
        });
    }
    Ok(serde_json::to_value(Diff {
        fqid: scope.fqid,
        from: params["from"].to_owned(),
        to: params["to"].to_owned(),
        tables,
        value_set_names,
    })
    .expect("Diff serializes"))
}

/// Steward mode: each segment clipped to the hull of the days its table's files hold
/// of it under release shadowing ([`HeldClip::served`]); one a file holds on no day is
/// dropped. A hull, one span per segment, because a line needs one span.
fn held_lines(held: &mut HeldClip<'_>, segments: Vec<Line>) -> Result<Vec<Line>, Error> {
    let mut groups: BTreeMap<(String, String), Vec<Line>> = BTreeMap::new();
    for segment in segments {
        groups
            .entry((segment.table.clone(), segment.variable.clone()))
            .or_default()
            .push(segment);
    }
    let mut out = Vec::new();
    for ((table, variable), group) in groups {
        let spans: Vec<_> = group
            .iter()
            .map(|s| ((s.start, s.end), s.release.as_deref(), s.folded.as_str()))
            .collect();
        let served = held.served(&table, &variable, &spans)?;
        for (mut segment, held) in group.into_iter().zip(served) {
            let days = reg_core::days::merge(held.into_iter().map(|(_, span)| span).collect());
            if let (Some(first), Some(last)) = (days.first(), days.last()) {
                segment.start = first.0;
                segment.end = last.1;
                out.push(segment);
            }
        }
    }
    Ok(out)
}
