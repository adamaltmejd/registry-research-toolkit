//! `resolve`: delivered column names to variables, through `name_fold` → `alias` →
//! `variable`.

use std::collections::BTreeMap;

use reg_core::days::{Span, merge};
use rusqlite::OptionalExtension;
use serde::Serialize;
use serde_json::Value;
use utoipa::ToSchema;

use super::refs;
use super::{Cache, Operation, Param, Params, Server, Type, component};
use crate::Error;

pub const OPERATIONS: &[Operation] = &[Operation {
    name: "resolve",
    paths: &["/api/resolve"],
    tool: Some("resolve"),
    description: "Find the variables behind column names (up to 200), optionally in one \
        register. Each match lists the tables that deliver it under that name and the years \
        they do. On a steward catalog only the years a held file delivers it under that name \
        count, and a variable never so delivered is not a match. Names that match nothing \
        are reported as unmatched.",
    params: &[
        Param::required("columns", Type::Strings),
        Param::optional("register", Type::Ref),
    ],
    cache: Cache::Minute,
    run: resolve,
    result: component::<Resolved>,
}];

/// `{columns: [ResolvedColumn]}`.
#[derive(Serialize, ToSchema)]
pub struct Resolved {
    columns: Vec<ResolvedColumn>,
}

/// A requested column and the variables it names.
#[derive(Serialize, ToSchema)]
pub struct ResolvedColumn {
    /// As asked.
    column: String,
    /// `matched` for one variable, `ambiguous` for several, `unmatched` for none.
    status: &'static str,
    matches: Vec<ResolvedMatch>,
}

#[derive(Serialize, ToSchema)]
pub struct ResolvedMatch {
    fqid: String,
    /// The variable's label.
    name: String,
    /// The register's fqid.
    register: String,
    /// `delivered` or `curated`.
    alias: String,
    /// The tables that deliver the variable under this column name, by fqid, each with
    /// the periods it does so: not the variable's whole span when its name changed.
    tables: Vec<ResolvedTable>,
}

#[derive(Serialize, ToSchema)]
pub struct ResolvedTable {
    fqid: String,
    /// In the period grammar, comma-joined (`2002..2003,2010`); `_default` for a
    /// timeless table, an open end left blank (`2019..`).
    period: String,
}

fn resolve(server: &Server, params: &Params) -> Result<Value, Error> {
    let register = params
        .get("register")
        .map(|value| {
            let origin = server.catalog.connect_for_ref(value)?;
            Ok::<_, Error>(refs::expect(&origin, value, &["register"], "not a register")?.pid)
        })
        .transpose()?;
    let conn = server.catalog.connect()?;
    let extra = server.catalog.connect_holdings()?;
    // Steward mode: the variable's placements, with their held column names.
    let mut placed = extra
        .as_ref()
        .map(|extra| {
            extra.prepare(
                "SELECT m.table_pid, c.name, m.start, m.end
                 FROM holding_mapping m JOIN holding_column c ON c.id = m.column_id
                 WHERE m.variable_pid = ?1",
            )
        })
        .transpose()?;
    let mut lookups = Vec::new();
    for origin in std::iter::once(&conn).chain(extra.as_ref()) {
        let local_register = if let Some(pid) = &register {
            let Some(id) = origin
                .query_row("SELECT id FROM register WHERE pid = ?", [pid], |row| {
                    row.get::<_, i64>(0)
                })
                .optional()?
            else {
                continue;
            };
            Some(id)
        } else {
            None
        };
        // One row per segment of the variable under the name's fold: the spelling's days
        // are those of the name's, not the variable's whole span.
        lookups.push((
            origin.prepare(
                "SELECT v.pid, l.body, r.pid, a.kind, t.pid, s.start, s.end
         FROM name_fold f JOIN alias a ON a.fold_id = f.id
           JOIN variable v ON v.id = a.variable_id
           JOIN text l ON l.id = v.label_text
           JOIN register r ON r.id = v.register_id
           LEFT JOIN segment s ON s.variable_id = v.id AND s.fold_id = f.id
           LEFT JOIN tbl t ON t.id = s.table_id
         WHERE f.folded = ?1 AND (?2 IS NULL OR v.register_id = ?2)",
            )?,
            local_register,
        ));
    }
    let mut columns = Vec::new();
    for column in params.list("columns") {
        let matches = matches(server, &mut lookups, placed.as_mut(), column)?;
        columns.push(ResolvedColumn {
            column: (*column).to_owned(),
            status: match matches.len() {
                0 => "unmatched",
                1 => "matched",
                _ => "ambiguous",
            },
            matches,
        });
    }
    Ok(serde_json::to_value(Resolved { columns }).expect("Resolved serializes"))
}

/// The variables `column` names over every origin's lookup, by fqid, so a variable in
/// both origins is one match, each with its tables' periods under that name. In
/// steward mode (`placed`, a variable's placements) the alias only identifies the
/// variable: its periods are the days the steward's files deliver it in a column of
/// that name (by fold), whatever the catalog spells it then, and a variable never so
/// delivered is no match.
fn matches(
    server: &Server,
    lookups: &mut [(rusqlite::Statement<'_>, Option<i64>)],
    mut placed: Option<&mut rusqlite::Statement<'_>>,
    column: &str,
) -> Result<Vec<ResolvedMatch>, Error> {
    let fold = reg_core::fold_identity(column);
    let mut found: BTreeMap<String, (ResolvedMatch, BTreeMap<String, Vec<Span>>)> = BTreeMap::new();
    for (lookup, local_register) in lookups {
        let rows = lookup.query_map((&fold, *local_register), |row| {
            let line = match row.get::<_, Option<String>>(4)? {
                Some(table) => Some((table, (row.get(5)?, row.get(6)?))),
                None => None,
            };
            Ok((
                ResolvedMatch {
                    fqid: row.get(0)?,
                    name: row.get(1)?,
                    register: row.get(2)?,
                    alias: row.get(3)?,
                    tables: Vec::new(),
                },
                line,
            ))
        })?;
        for row in rows {
            let (resolved, line) = row?;
            // Steward mode: a variable the steward does not hold is not served.
            if !server.catalog.serves("variable", &resolved.fqid) {
                continue;
            }
            let (_, tables) = found
                .entry(resolved.fqid.clone())
                .or_insert_with(|| (resolved, BTreeMap::new()));
            if let Some((table, span)) = line {
                tables.entry(table).or_default().push(span);
            }
        }
    }
    let steward = placed.is_some();
    let mut out = Vec::new();
    for (fqid, (mut resolved, mut tables)) in found {
        if let Some(placed) = placed.as_deref_mut() {
            tables = BTreeMap::new();
            let rows = placed.query_map([&fqid], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    (row.get(2)?, row.get(3)?),
                ))
            })?;
            for row in rows {
                let (table, name, span) = row?;
                if reg_core::fold_identity(&name) == fold {
                    tables.entry(table).or_default().push(span);
                }
            }
        }
        resolved.tables = tables
            .into_iter()
            .map(|(table, spans)| ResolvedTable {
                fqid: table,
                period: server.period_text(&merge(spans)),
            })
            .collect();
        // Steward mode: a variable never delivered under this name is not a match.
        if !(steward && resolved.tables.is_empty()) {
            out.push(resolved);
        }
    }
    Ok(out)
}
