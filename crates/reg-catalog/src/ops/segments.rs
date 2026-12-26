//! `segments`: a variable's segments, the reader's main row, with each
//! segment's occurrences when `evidence` is asked for.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};

use reg_core::SpecialValue;
use reg_core::manifest::{CodeSpelling, Encoding};
use rusqlite::{Connection, OptionalExtension};
use serde::Serialize;
use serde_json::Value;
use utoipa::ToSchema;

use super::shape::{self, Definitions, Release, ValueSetNames, ValueSetRef};
use super::show_evidence;
use super::{
    Cache, HeldSegment, Operation, Param, Params, Period, Server, Type, component, cursor, days,
    flag, limit, placed_days, refs,
};
use crate::holdings::NotOrderable;
use crate::{Error, rows};

pub const OPERATIONS: &[Operation] = &[Operation {
    name: "segments",
    paths: &["/api/segments/{ref}"],
    tool: Some("segments"),
    description: "A variable's columns over time: per table, column name and period one row, in \
        time order, with the provider's wording and the form (type, value set, flags) where \
        stated. A change of form or wording starts a new row. A row's `value_set` is named in \
        `value_set_names`, by hash. On a data holder's catalog, also \
        its columns and files over the years it holds. A table ref with `variable` (up to \
        200 variables) lists those variables' rows in that table, in one list. \
        `evidence=true` adds the deliveries behind each row and the curated values that \
        replaced the provider's.",
    params: &[
        Param::required("ref", Type::Ref),
        Param::optional("variable", Type::Strings),
        Param::optional("period", Type::Period),
        Param::optional("table", Type::Ref),
        Param::optional("value_set_name", Type::String),
        Param::optional("evidence", Type::Boolean),
        Param::optional("limit", Type::Limit),
        Param::optional("cursor", Type::Cursor),
    ],
    cache: Cache::Minute,
    run: segments,
    result: component::<SegmentPage>,
}];

#[derive(Serialize, ToSchema)]
pub struct SegmentPage {
    items: Vec<Segment>,
    #[schema(required = true)]
    next_cursor: Option<String>,
    /// The names of the value sets the page's rows refer to, by hash.
    #[serde(skip_serializing_if = "ValueSetNames::is_empty")]
    value_set_names: ValueSetNames,
    /// With `evidence`, each population definition the deliveries' releases point to
    /// (`definition_index`), once.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    population_definitions: Vec<String>,
    /// On a data holder's catalog, when the list names a table (a table ref, or a
    /// variable ref with `table`) that the holder holds in files no order can draw on
    /// yet, whether or not other files of it are orderable: those files, their years and
    /// why. Absent otherwise.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    not_orderable: Vec<NotOrderable>,
}

/// One row of the variable's per-period list: a column of one table over one period
/// with one form and one provider wording. A fact the catalog does not state is left
/// out, never `null`: no type, no value set, `coded` unknown, and `state` clear (the
/// default).
#[derive(Clone, Default, Serialize, ToSchema)]
pub struct Segment {
    /// The variable's fqid.
    variable: String,
    /// The table's fqid.
    table: String,
    /// The table's name, as `show` gives it.
    table_name: String,
    /// In a table whose releases share days, the name of the release the row belongs to
    /// (`show` lists them); absent elsewhere.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    release: Option<String>,
    /// Which of the table's parallel files the row is in, as the provider names it
    /// (`Gifta`): the qualifier of `release`. Absent without one, and on a data holder's
    /// catalog unless the holder's file is itself that release.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    release_qualifier: Option<String>,
    /// The column name it is delivered under; on a data holder's catalog, the holder's column.
    column: String,
    period: Period,
    /// On a data holder's catalog, the file the holder has the column in.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    file: Option<String>,
    /// On a data holder with several databases, the id of the database the file is in.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    space: Option<String>,
    /// The provider's definition over this period; a change of wording starts a row.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    wording: Option<String>,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    dtype: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    length: Option<i64>,
    /// How a date held as text or a number is written: `date` (`YYYY-MM-DD`), `year`,
    /// `yyyymm` or `yyyymmdd`. A `date` or `datetime` column states none.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    date_encoding: Option<Encoding>,
    /// The values the variable may hold in place of a date, the same on every row of the
    /// variable; absent when none is stated.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    special_values: Vec<SpecialValue>,
    /// How the delivery writes the variable's codes, the same on every row of the
    /// variable: `undotted`, without the dots its classification writes. Absent when
    /// unknown.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    code_spelling: Option<CodeSpelling>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    value_set: Option<ValueSetRef>,
    /// A classification version's ref.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    classification: Option<String>,
    /// The classification version's name.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    classification_name: Option<String>,
    /// `yes` or `no`.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    coded: Option<String>,
    /// Sensitive personal data (GDPR articles 9 and 10), the same on every row of the
    /// variable; absent when nothing states it.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    sensitive: Option<bool>,
    /// The source's own marking of sensitive personal data, only where it is
    /// inconsistent: some of the variable's columns marked, others marked as not. The
    /// same on every row of the variable; absent otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    source_sensitive: Option<SourceSensitive>,
    /// The variable names a unit, the same on every row of it; absent when nothing
    /// states it.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    identifier: Option<bool>,
    role: String,
    /// Present only when the column is ambiguous; absent means clear.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    state: Option<String>,
    /// Present only when `evidence` is asked for.
    #[serde(skip_serializing_if = "Option::is_none")]
    evidence: Option<Vec<Occurrence>>,
}

/// The days a source's own metadata marks a variable's columns sensitive, and the days
/// it marks them not; a column it states nothing on is in neither.
#[derive(Clone, Serialize, ToSchema)]
pub struct SourceSensitive {
    marked: Vec<Period>,
    unmarked: Vec<Period>,
}

/// One delivery behind this row.
#[derive(Clone, Serialize, ToSchema)]
pub struct Occurrence {
    #[schema(required = true)]
    release: Option<Release>,
    period: Period,
    spelling: String,
    #[schema(required = true)]
    label: Option<String>,
    source_key: String,
    status: String,
    overrides: Vec<Override>,
}

/// A curated value that replaced the provider's.
#[derive(Clone, Serialize, ToSchema)]
pub struct Override {
    field: String,
    #[schema(required = true)]
    value: Option<String>,
    prov: String,
    /// Where the curated value is written.
    #[schema(required = true)]
    statement: Option<StatementLocation>,
    #[schema(required = true)]
    rule: Option<String>,
    #[schema(required = true)]
    source_value: Option<String>,
}

#[derive(Clone, Serialize, ToSchema)]
pub struct StatementLocation {
    pub(super) file: String,
    pub(super) line: i64,
}

fn segments(server: &Server, params: &Params) -> Result<Value, Error> {
    let conn = server.catalog.connect_for_shown_ref(params["ref"])?;
    let given = params["ref"];
    let hit = refs::resolve(&conn, given)?;
    let named = params.list("variable");
    // A variable ref is its own list; a table ref lists the named variables' rows in
    // that table, so a project's table reads its columns in one request (#2232).
    let (variables, table) = match (hit.kind.as_str(), named.is_empty()) {
        ("variable", true) => {
            let table = table_pid(&conn, params, &hit)?;
            (vec![hit.pid], table)
        }
        // A variable ref names its variable; a second list would contradict it.
        ("variable", false) => return Err(Error::invalid_parameter("variable")),
        (_, false) => {
            // The ref is the table: a `table` narrowing could only contradict it.
            if params.get("table").is_some() {
                return Err(Error::invalid_parameter("table"));
            }
            let id = refs::table(&conn, given)?;
            let pid: String =
                conn.query_row("SELECT pid FROM tbl WHERE id = ?", [id], |row| row.get(0))?;
            (variable_pids(server, named, &pid)?, Some(pid))
        }
        (kind, true) => {
            return Err(refs::wrong_kind(given, kind, "not a variable"));
        }
    };
    let evidence = flag(params, "evidence")?;
    let limit = limit(params)?;
    let offset = cursor::start(server, params, "cursor", "", usize::MAX)?.map_or(0, |(o, _)| o);
    // simplify: the whole list is built, then paged; a variable has tens of rows and
    // a table read at most 200 variables' rows in one table. Page in SQL again if a
    // list reaches thousands.
    let origins = server.catalog.origins()?;
    let value_set_name = params.get("value_set_name").copied();
    let mut rows = Vec::new();
    for variable in &variables {
        rows.extend(listed(
            &origins,
            variable,
            table.as_deref(),
            value_set_name,
        )?);
    }
    let mut rows: Vec<Row> = match days(params, "period")? {
        Some((first, end)) => rows
            .into_iter()
            .filter(|row| row.start < end && first < row.end)
            .collect(),
        None => rows,
    };
    sort(&mut rows);
    let paging = cursor::Paging {
        limit: Some(limit),
        offset,
        extra: "",
    };
    let (page, next_cursor) = paging.page(server, params, rows);
    let mut value_set_names = ValueSetNames::default();
    let mut definitions = Definitions::default();
    let items = served(
        server,
        &origins,
        page,
        evidence.then_some(&mut definitions),
        &mut value_set_names,
    )?;
    let not_orderable = table
        .as_deref()
        .map_or_else(Vec::new, |t| server.not_orderable(t));
    Ok(serde_json::to_value(SegmentPage {
        items,
        next_cursor,
        value_set_names,
        population_definitions: definitions.into_vec(),
        not_orderable,
    })
    .expect("a page serializes"))
}

/// A variable's whole list as `segments` serves it unnarrowed: every row, unpaged, in
/// the same order and shape, without evidence.
pub(super) fn all(
    server: &Server,
    origins: &[Connection],
    variable: &str,
    value_set_names: &mut ValueSetNames,
) -> Result<Vec<Segment>, Error> {
    let mut rows = listed(origins, variable, None, None)?;
    sort(&mut rows);
    served(server, origins, rows, None, value_set_names)
}

/// The rows of `variable`'s list that carry a classification version, each as that
/// version and its `[start, end)` days.
pub(super) fn classified(
    origins: &[Connection],
    variable: &str,
) -> Result<Vec<(String, i64, i64)>, Error> {
    Ok(listed(origins, variable, None, None)?
        .into_iter()
        .filter_map(|row| Some((row.segment.classification?, row.start, row.end)))
        .collect())
}

/// The variables `values` names, each resolved in its own origin (as a ref is), in
/// pid order without repeats.
/// On a steward catalog a variable must be one a request about `table` may name
/// (`Catalog::resolve_in`), else it is `not_found`, as an unheld ref is.
fn variable_pids(server: &Server, values: &[&str], table: &str) -> Result<Vec<String>, Error> {
    let origins = server.catalog.origins()?;
    let mut pids = values
        .iter()
        .map(|&value| {
            let entity = server.catalog.resolve_in(&origins, value, table)?;
            if entity.kind != "variable" {
                return Err(refs::wrong_kind(value, &entity.kind, "not a variable"));
            }
            Ok(entity.pid)
        })
        .collect::<Result<Vec<_>, Error>>()?;
    pids.sort_unstable();
    pids.dedup();
    Ok(pids)
}

/// The list's order: by start day, then table, release, column, file and variable (a table
/// read's variables can share the rest).
fn sort(rows: &mut [Row]) {
    rows.sort_by(|a, b| {
        (
            a.start,
            &a.segment.table,
            &a.segment.release,
            &a.segment.column,
            &a.segment.file,
            &a.segment.variable,
        )
            .cmp(&(
                b.start,
                &b.segment.table,
                &b.segment.release,
                &b.segment.column,
                &b.segment.file,
                &b.segment.variable,
            ))
    });
}

/// The rows as served: each with its period and value set, the set's names filed in
/// `value_set_names`, and its deliveries when `evidence` is asked for (`Some`, the
/// definitions their releases point into).
fn served(
    server: &Server,
    origins: &[Connection],
    rows: Vec<Row>,
    mut evidence: Option<&mut Definitions>,
    value_set_names: &mut ValueSetNames,
) -> Result<Vec<Segment>, Error> {
    let names = refs::names_in(
        origins,
        rows.iter().flat_map(|row| {
            std::iter::once(row.segment.table.as_str()).chain(row.segment.classification.as_deref())
        }),
    )?;
    let mut items = Vec::with_capacity(rows.len());
    // A fact of the variable, read once per variable of the page.
    let mut marked: HashMap<String, Option<SourceSensitive>> = HashMap::new();
    for Row {
        id,
        origin,
        valueset_id,
        start,
        end,
        mut segment,
    } in rows
    {
        let conn = &origins[origin];
        segment.table_name = names.of(refs::Named::Table, &segment.table)?;
        segment.classification_name = segment
            .classification
            .as_deref()
            .map(|c| names.of(refs::Named::ClassVersion, c))
            .transpose()?;
        segment.period = server.period(start, end);
        segment.source_sensitive = match marked.entry(segment.variable.clone()) {
            Entry::Occupied(read) => read.get().clone(),
            Entry::Vacant(unread) => {
                let read = source_sensitive(server, origins, unread.key())?;
                unread.insert(read).clone()
            }
        };
        segment.value_set = valueset_id
            .map(|valueset| shape::value_set(conn, valueset))
            .transpose()?
            .map(|set| set.filed(value_set_names));
        segment.evidence = match (evidence.as_deref_mut(), id) {
            (Some(definitions), Some(id)) => Some(occurrences(server, conn, id, definitions)?),
            (Some(_), None) => Some(vec![]),
            (None, _) => None,
        };
        items.push(segment);
    }
    Ok(items)
}

/// The variable's rows over every origin, before the `period` filter and paging. A
/// steward's supplemental occurrences of a reference variable are its forms in the
/// holdings origin under the same public id, so both are read and each row keeps its
/// origin; in steward mode the rows are then the held placements.
fn listed(
    origins: &[Connection],
    variable: &str,
    table: Option<&str>,
    value_set_name: Option<&str>,
) -> Result<Vec<Row>, Error> {
    let mut rows = Vec::new();
    let mut runs = Vec::new();
    let mut named = HashSet::new();
    for (origin, conn) in origins.iter().enumerate() {
        let Some(id) = conn
            .query_row("SELECT id FROM variable WHERE pid = ?", [variable], |row| {
                row.get::<_, i64>(0)
            })
            .optional()?
        else {
            continue;
        };
        rows.extend(segment_rows(conn, origin, id, table)?);
        runs.extend(show_evidence::wordings(conn, id)?);
        if let Some(name) = value_set_name {
            named.extend(
                named_value_sets(conn, name)?
                    .into_iter()
                    .map(|v| (origin, v)),
            );
        }
    }
    runs.sort_by_key(|run| std::cmp::Reverse((run.start, run.end)));
    if let [_, extra] = origins {
        rows = held_rows(extra, variable, table, &rows)?;
    }
    if value_set_name.is_some() {
        rows.retain(|row| {
            row.valueset_id
                .is_some_and(|valueset| named.contains(&(row.origin, valueset)))
        });
    }
    // After the held rows, so years no catalog segment covers carry them too.
    let special = special_values(origins, variable)?;
    let spelling = code_spelling(origins.iter(), variable)?;
    let (sensitive, identifier) = flags(origins, variable)?;
    for row in &mut rows {
        variable.clone_into(&mut row.segment.variable);
        row.segment.special_values.clone_from(&special);
        row.segment.code_spelling = spelling;
        row.segment.sensitive = sensitive;
        row.segment.identifier = identifier;
    }
    Ok(with_wording(&runs, rows))
}

/// The variable's [`SourceSensitive`] over every origin, or `None` where the source
/// states one thing or nothing.
fn source_sensitive(
    server: &Server,
    origins: &[Connection],
    variable: &str,
) -> Result<Option<SourceSensitive>, Error> {
    let (mut marked, mut unmarked) = (Vec::new(), Vec::new());
    for conn in origins {
        let stated = rows(
            conn,
            "SELECT o.source_sensitive, o.start, o.end FROM variable v
               JOIN occurrence o ON o.variable_id = v.id
             WHERE v.pid = ? AND o.status = 'used' AND o.source_sensitive IS NOT NULL",
            [variable],
            |row| Ok((row.get::<_, bool>(0)?, (row.get(1)?, row.get(2)?))),
        )?;
        for (mark, span) in stated {
            if mark { &mut marked } else { &mut unmarked }.push(span);
        }
    }
    let periods = |spans| {
        reg_core::days::merge(spans)
            .into_iter()
            .map(|(start, end)| server.period(start, end))
            .collect()
    };
    Ok(
        (!marked.is_empty() && !unmarked.is_empty()).then(|| SourceSensitive {
            marked: periods(marked),
            unmarked: periods(unmarked),
        }),
    )
}

/// The variable's special values, from the first origin that states any.
pub(super) fn special_values(
    origins: &[Connection],
    variable: &str,
) -> Result<Vec<SpecialValue>, Error> {
    for conn in origins {
        let values = rows(
            conn,
            "SELECT c.body, l.body FROM variable v
               JOIN variable_special_value s ON s.variable_id = v.id
               JOIN text c ON c.id = s.code_text
               LEFT JOIN text l ON l.id = s.label_text
             WHERE v.pid = ? ORDER BY s.ord",
            [variable],
            |row| {
                Ok(SpecialValue {
                    code: row.get(0)?,
                    label: row.get(1)?,
                })
            },
        )?;
        if !values.is_empty() {
            return Ok(values);
        }
    }
    Ok(Vec::new())
}

/// How the delivery writes the variable's codes, from the first origin that states it.
pub(super) fn code_spelling<'a>(
    origins: impl IntoIterator<Item = &'a Connection>,
    variable: &str,
) -> Result<Option<CodeSpelling>, Error> {
    for conn in origins {
        let stated = conn
            .query_row(
                "SELECT code_spelling FROM variable WHERE pid = ?",
                [variable],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?;
        if let Some(value) = stated.flatten() {
            return Ok(Some(
                CodeSpelling::parse(&value).expect("an admitted code spelling"),
            ));
        }
    }
    Ok(None)
}

/// The variable's `(sensitive, identifier)` over every origin, the marked side winning.
pub(super) fn flags(
    origins: &[Connection],
    variable: &str,
) -> Result<(Option<bool>, Option<bool>), Error> {
    let (mut sensitive, mut identifier) = (None, None);
    for conn in origins {
        let stated = conn
            .query_row(
                "SELECT sensitive, identifier FROM variable WHERE pid = ?",
                [variable],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((s, i)) = stated {
            sensitive = sensitive.max(s);
            identifier = identifier.max(i);
        }
    }
    Ok((sensitive, identifier))
}

/// The public id of the `table` narrowing, checked to be in the variable's register.
fn table_pid(
    conn: &Connection,
    params: &Params,
    variable: &refs::Entity,
) -> Result<Option<String>, Error> {
    let Some(&table) = params.get("table") else {
        return Ok(None);
    };
    let id = refs::table(conn, table)?;
    let register = |sql: &str, id: i64| conn.query_row(sql, [id], |row| row.get::<_, i64>(0));
    if register("SELECT register_id FROM tbl WHERE id = ?", id)?
        != register("SELECT register_id FROM variable WHERE id = ?", variable.id)?
    {
        let given = params["ref"];
        return Err(Error::invalid_ref(
            table,
            format!("{table:?} is not a table of {given:?}'s register."),
        ));
    }
    Ok(Some(conn.query_row(
        "SELECT pid FROM tbl WHERE id = ?",
        [id],
        |row| row.get(0),
    )?))
}

/// The value sets in `conn` named `name`.
fn named_value_sets(conn: &Connection, name: &str) -> Result<Vec<i64>, Error> {
    Ok(rows(
        conn,
        "SELECT n.valueset_id FROM valueset_name n JOIN text x ON x.id = n.name_text
         WHERE x.body = ?",
        [name],
        |row| row.get(0),
    )?)
}

/// One row of the list before paging: its segment (none for a steward row no
/// catalog segment describes), value set id and `[start, end)` days.
#[derive(Clone)]
struct Row {
    id: Option<i64>,
    /// Index of the database origin the row's ids belong to.
    origin: usize,
    valueset_id: Option<i64>,
    start: i64,
    end: i64,
    segment: Segment,
}

/// The variable's catalog segments in one origin, in `table` when given.
fn segment_rows(
    conn: &Connection,
    origin: usize,
    variable: i64,
    table: Option<&str>,
) -> Result<Vec<Row>, Error> {
    let sql = "SELECT s.id, t.pid, s.start, s.end, sp.exact, s.dtype, s.length, s.date_encoding,
                s.valueset_id, cv.pid, s.coded, s.role, s.state,
                n.body, nullif(r.qualifier, '')
         FROM segment s
           JOIN tbl t ON t.id = s.table_id
           JOIN spelling sp ON sp.id = s.spelling_id
           LEFT JOIN class_version cv ON cv.id = s.class_version_id
           LEFT JOIN release r ON r.id = s.release_id
           LEFT JOIN text n ON n.id = r.name_text
         WHERE s.variable_id = ?1 AND (?2 IS NULL OR t.pid = ?2)";
    let stated = |value: String, unstated: &str| (value != unstated).then_some(value);
    Ok(rows(
        conn,
        sql,
        rusqlite::params![variable, table],
        |row| {
            Ok(Row {
                id: Some(row.get(0)?),
                origin,
                valueset_id: row.get(8)?,
                start: row.get(2)?,
                end: row.get(3)?,
                // `variable` is set by `listed`, which has the pid; `table_name` per page
                // in `segments`, after paging.
                segment: Segment {
                    table: row.get(1)?,
                    column: row.get(4)?,
                    dtype: row.get(5)?,
                    length: row.get(6)?,
                    date_encoding: row
                        .get::<_, Option<String>>(7)?
                        .map(|e| Encoding::parse(&e).expect("an admitted encoding")),
                    classification: row.get(9)?,
                    coded: stated(row.get(10)?, "unknown"),
                    role: row.get(11)?,
                    state: stated(row.get(12)?, "clear"),
                    release: row.get(13)?,
                    release_qualifier: row.get(14)?,
                    ..Segment::default()
                },
            })
        },
    )?)
}

/// Steward mode: one row per held file and column over the years held, never the
/// catalog's wider periods (maintainer 2026-11-04). A placement takes its facts from
/// the catalog segments it overlaps in its table, preferring the same column name
/// among those; held years no segment covers state only the role.
fn held_rows(
    extra: &Connection,
    variable: &str,
    table: Option<&str>,
    catalog: &[Row],
) -> Result<Vec<Row>, Error> {
    let placements = rows(
        extra,
        &format!(
            "SELECT m.table_pid, c.name, m.start, m.end, {}, m.role,
               CASE WHEN (SELECT count(*) FROM holding_space) > 1 THEN h.space END, h.release
             FROM holding_mapping m
               JOIN holding_column c ON c.id = m.column_id
               JOIN holding_table h ON h.id = c.holding_id
             WHERE m.variable_pid = ?1 AND (?2 IS NULL OR m.table_pid = ?2)",
            crate::holdings::TABLE_LABEL
        ),
        rusqlite::params![variable, table],
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, Option<String>>(7)?,
            ))
        },
    )?;
    let mut out = Vec::new();
    for (table, column, start, end, file, role, space, release) in placements {
        let in_table: Vec<&Row> = catalog
            .iter()
            .filter(|r| r.segment.table == table)
            .collect();
        // The file reads its table's segments under release shadowing with its release
        // as the lane (crates/DESIGN.md, "Concurrent releases"): on a day two releases
        // share, a file of one never holds the other's segment.
        let folds: Vec<String> = in_table
            .iter()
            .map(|r| reg_core::fold_identity(&r.segment.column))
            .collect();
        let segments: Vec<HeldSegment<'_>> = in_table
            .iter()
            .zip(&folds)
            .map(|(r, fold)| {
                (
                    (r.start, r.end),
                    r.segment.release.as_deref(),
                    fold.as_str(),
                )
            })
            .collect();
        let held = placed_days(
            &segments,
            release.as_deref(),
            &reg_core::fold_identity(&column),
            (start, end),
        );
        let mut parts: Vec<Row> = in_table
            .iter()
            .zip(held)
            .flat_map(|(r, days)| {
                days.into_iter().map(|(start, end)| Row {
                    start,
                    end,
                    ..(*r).clone()
                })
            })
            .collect();
        // Held years no catalog segment covers state only the role: another
        // period's form would be a guess.
        parts.sort_by_key(|part| part.start);
        let covered: Vec<_> = parts.iter().map(|part| (part.start, part.end)).collect();
        let gaps = reg_core::days::minus(&[(start, end)], &covered);
        parts.extend(
            gaps.into_iter()
                .map(|(start, end)| bare(&table, &column, &role, start, end)),
        );
        for mut part in parts {
            part.segment.table.clone_from(&table);
            part.segment.column.clone_from(&column);
            part.segment.file = Some(file.clone());
            // A file of no release reads every parallel one's rows and is none of them.
            if release.is_none() {
                part.segment.release_qualifier = None;
            }
            part.segment.space.clone_from(&space);
            out.push(part);
        }
    }
    Ok(out)
}

/// A held row that states only its column and role.
fn bare(table: &str, column: &str, role: &str, start: i64, end: i64) -> Row {
    Row {
        id: None,
        origin: 0,
        valueset_id: None,
        start,
        end,
        segment: Segment {
            table: table.to_owned(),
            column: column.to_owned(),
            role: role.to_owned(),
            ..Segment::default()
        },
    }
}

/// The rows cut where the provider's wording changes, each carrying the wording in
/// force: the latest used occurrence's in the row's table (and, for a row of one of the
/// table's parallel files, of its release) that states one, else (a steward table the
/// catalog has no occurrence in) any table's on that day.
fn with_wording(runs: &[show_evidence::Wording], list: Vec<Row>) -> Vec<Row> {
    let mut out = Vec::new();
    for row in list {
        let (table, release) = (&row.segment.table, &row.segment.release);
        let own = runs.iter().any(|run| &run.table == table);
        let wording_at = |day: i64| {
            runs.iter()
                .filter(|run| !own || &run.table == table)
                .filter(|run| !own || release.is_none() || &run.release == release)
                .find(|run| run.start <= day && day < run.end && run.text.is_some())
                .and_then(|run| run.text.clone())
        };
        let mut cuts: Vec<i64> = runs
            .iter()
            .flat_map(|run| [run.start, run.end])
            .filter(|day| row.start < *day && *day < row.end)
            .collect();
        cuts.sort_unstable();
        cuts.dedup();
        let mut start = row.start;
        let mut wording = wording_at(start);
        for cut in cuts {
            let next = wording_at(cut);
            if next != wording {
                let mut part = row.clone();
                part.start = start;
                part.end = cut;
                part.segment.wording = wording;
                out.push(part);
                start = cut;
                wording = next;
            }
        }
        let mut part = row;
        part.start = start;
        part.segment.wording = wording;
        out.push(part);
    }
    out
}

/// A segment's occurrences, in time, then source key and spelling order.
fn occurrences(
    server: &Server,
    conn: &Connection,
    segment: i64,
    definitions: &mut Definitions,
) -> Result<Vec<Occurrence>, Error> {
    let rows = rows(
        conn,
        "SELECT o.id, o.release_id, o.start, o.end, sp.exact, l.body, o.source_key, o.status
             FROM occurrence o
               JOIN spelling sp ON sp.id = o.spelling_id
               LEFT JOIN text l ON l.id = o.label_text
             WHERE o.segment_id = ?
             ORDER BY o.start, o.source_key, sp.exact, o.id",
        [segment],
        |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Option<i64>>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, String>(6)?,
                row.get::<_, String>(7)?,
            ))
        },
    )?;
    let mut overrides = conn.prepare(
        "SELECT o.field, o.value, o.prov, o.rule_code, o.source_value, s.file, s.line
         FROM override o LEFT JOIN statement s ON s.id = o.statement_id
         WHERE o.subject_kind = 'occurrence' AND o.subject_id = ?
         ORDER BY o.field",
    )?;
    rows.into_iter()
        .map(
            |(id, release, start, end, spelling, label, source_key, status)| {
                Ok(Occurrence {
                    release: release
                        .map(|release| shape::release(server, conn, release, definitions))
                        .transpose()?,
                    period: server.period(start, end),
                    spelling,
                    label,
                    source_key,
                    status,
                    overrides: overrides
                        .query_map([id], |row| {
                            Ok(Override {
                                field: row.get(0)?,
                                value: row.get(1)?,
                                prov: row.get(2)?,
                                statement: row
                                    .get::<_, Option<String>>(5)?
                                    .zip(row.get::<_, Option<i64>>(6)?)
                                    .map(|(file, line)| StatementLocation { file, line }),
                                rule: row.get(3)?,
                                source_value: row.get(4)?,
                            })
                        })?
                        .collect::<rusqlite::Result<_>>()?,
                })
            },
        )
        .collect()
}
