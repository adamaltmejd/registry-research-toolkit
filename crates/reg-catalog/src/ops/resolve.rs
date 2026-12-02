//! `resolve`: delivered column names to variables, through `name_fold` → `alias` →
//! `variable`.

use std::collections::BTreeMap;

use reg_core::days::{Span, merge};
use rusqlite::OptionalExtension;
use serde::Serialize;
use serde_json::Value;
use utoipa::ToSchema;

use super::refs;
use super::{Cache, HeldClip, Operation, Param, Params, Server, Type, component};
use crate::Error;

pub const OPERATIONS: &[Operation] = &[Operation {
    name: "resolve",
    paths: &["/api/resolve"],
    tool: Some("resolve"),
    description: "Find the variables behind column names (up to 200), optionally in one \
        register. Each match lists the tables that deliver it under that name and the years \
        they do. On a steward catalog only held years count, and a variable never held under \
        that name is not a match. Names that match nothing are reported as unmatched.",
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
    let mut held = extra.as_ref().map(HeldClip::new).transpose()?;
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
        // One row per segment delivered under the name's fold: the spelling's days,
        // not the variable's whole span.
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
        let matches = matches(server, &mut lookups, held.as_mut(), column)?;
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
/// steward mode only held days count, and a variable held under this name in none of
/// its tables is no match.
fn matches(
    server: &Server,
    lookups: &mut [(rusqlite::Statement<'_>, Option<i64>)],
    mut held: Option<&mut HeldClip<'_>>,
    column: &str,
) -> Result<Vec<ResolvedMatch>, Error> {
    let mut found: BTreeMap<String, (ResolvedMatch, BTreeMap<String, Vec<Span>>)> = BTreeMap::new();
    for (lookup, local_register) in lookups {
        let rows = lookup.query_map((reg_core::fold_identity(column), *local_register), |row| {
            let segment = match row.get::<_, Option<String>>(4)? {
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
                segment,
            ))
        })?;
        for row in rows {
            let (resolved, segment) = row?;
            // Steward mode: a variable the steward does not hold is not served.
            if !server.catalog.serves("variable", &resolved.fqid) {
                continue;
            }
            let fqid = resolved.fqid.clone();
            let (_, tables) = found
                .entry(fqid.clone())
                .or_insert_with(|| (resolved, BTreeMap::new()));
            let Some((table, span)) = segment else {
                continue;
            };
            // Steward mode: only the days the variable is held in that table.
            let spans = match held.as_deref_mut() {
                Some(held) => held
                    .clip_each(&table, &fqid, span)?
                    .into_iter()
                    .map(|(_, span)| span)
                    .collect(),
                None => vec![span],
            };
            if !spans.is_empty() {
                tables.entry(table).or_default().extend(spans);
            }
        }
    }
    let steward = held.is_some();
    Ok(found
        .into_values()
        // Steward mode: a variable never held under this name is not a match.
        .filter(|(_, tables)| !(steward && tables.is_empty()))
        .map(|(mut resolved, tables)| {
            resolved.tables = tables
                .into_iter()
                .map(|(fqid, spans)| ResolvedTable {
                    fqid,
                    period: server.period_text(&merge(spans)),
                })
                .collect();
            resolved
        })
        .collect())
}
