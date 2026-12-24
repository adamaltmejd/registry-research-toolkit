//! The result shapes several operations share, with their loaders: `ValueSet` and
//! `ValueSetRef` (segments, values, schema, show), `Release` (show, coverage, segments)
//! and `DayPeriod` (show). What repeats over an answer's rows is served once beside them:
//! a value set's names (`ValueSetNames`) and a population definition (`Definitions`).

use std::collections::{BTreeMap, BTreeSet};

use reg_core::days::Span;
use rusqlite::{Connection, Row};
use serde::Serialize;
use utoipa::ToSchema;

use super::{Period, Server, iso_day};
use crate::{Error, rows};

/// A value set by its hash, as a row refers to it: the names sources gave it are in the
/// answer's `value_set_names`.
#[derive(Clone, Serialize, ToSchema)]
pub struct ValueSetRef {
    pub(super) hash: String,
    pub(super) n_items: i64,
    pub(super) hierarchical: bool,
    /// The classification this value set belongs to; `null` when none.
    #[schema(required = true)]
    classification: Option<String>,
}

/// A value set by its hash, with the names sources gave it.
#[derive(Clone, Serialize, ToSchema)]
pub struct ValueSet {
    #[serde(flatten)]
    pub(super) set: ValueSetRef,
    names: Vec<String>,
}

/// The names sources gave each value set an answer's rows refer to, by hash; a value set
/// without a name has no entry.
#[derive(Clone, Default, Serialize, ToSchema)]
pub struct ValueSetNames(BTreeMap<String, BTreeSet<String>>);

impl ValueSetNames {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl ValueSet {
    /// The reference a row carries, its names filed in `names`.
    pub(super) fn filed(self, names: &mut ValueSetNames) -> ValueSetRef {
        if !self.names.is_empty() {
            names
                .0
                .entry(self.set.hash.clone())
                .or_default()
                .extend(self.names);
        }
        self.set
    }
}

/// `valueset_id`'s [`ValueSet`].
///
/// # Errors
///
/// `internal_error` when the query fails or no such value set exists.
pub fn value_set(conn: &Connection, valueset_id: i64) -> Result<ValueSet, Error> {
    let mut statement = conn.prepare_cached(
        "SELECT v.hash, v.n_items, v.hierarchical, c.pid
         FROM valueset v LEFT JOIN class_version c ON c.id = v.class_version_id
         WHERE v.id = ?",
    )?;
    let set = statement.query_row([valueset_id], |row| {
        Ok(ValueSetRef {
            hash: row.get(0)?,
            n_items: row.get(1)?,
            hierarchical: row.get(2)?,
            classification: row.get(3)?,
        })
    })?;
    let names = rows(
        conn,
        "SELECT DISTINCT t.body
             FROM valueset_name n JOIN text t ON t.id = n.name_text
             WHERE n.valueset_id = ? ORDER BY t.body",
        [valueset_id],
        |row| row.get(0),
    )?;
    Ok(ValueSet { set, names })
}

/// A period of days, or a run of single days a year apart (`yearly`).
// Not a `Period` with a field more: `Period`'s schema is closed
// (`deny_unknown_fields`), so an `allOf` over it would refuse `yearly`.
#[derive(Serialize, ToSchema)]
pub struct DayPeriod {
    /// ISO day, inclusive; `null` for an open start.
    #[schema(required = true)]
    start: Option<String>,
    /// ISO day, exclusive; `null` for an open end.
    #[schema(required = true)]
    end: Option<String>,
    /// Present and `true` when this is not every day of the period but one day a year:
    /// the day of `start`, then the same month and day each following year. The last of
    /// them is the day before `end`.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    yearly: bool,
}

/// Ascending, disjoint day spans `[start, end)` as periods, a run of single days on one
/// month and day in consecutive years as one `yearly` period (registers stated per 31
/// December).
pub(super) fn day_periods(server: &Server, spans: &[Span]) -> Vec<DayPeriod> {
    let next_year = |a: i64, b: i64| {
        let (a, b) = (iso_day(a), iso_day(b));
        a[4..] == b[4..] && a[..4].parse::<i32>().map(|y| y + 1) == b[..4].parse()
    };
    spans
        .chunk_by(|a, b| a.1 - a.0 == 1 && b.1 - b.0 == 1 && next_year(a.0, b.0))
        .map(|run| {
            let period = server.period(run[0].0, run[run.len() - 1].1);
            DayPeriod {
                start: period.start,
                end: period.end,
                yearly: run.len() > 1,
            }
        })
        .collect()
}

/// A delivery of a table.
#[derive(Clone, Serialize, ToSchema)]
pub struct Release {
    name: String,
    /// `null` when the release is unparsed.
    #[schema(required = true)]
    period: Option<Period>,
    edition: String,
    qualifier: String,
    /// `null` when the release is unparsed.
    #[schema(required = true)]
    primary: Option<bool>,
    parse_state: String,
    populations: Vec<Population>,
}

/// The population definitions an answer's releases point into, each once, in the order
/// first used.
#[derive(Default)]
pub struct Definitions(Vec<String>);

impl Definitions {
    // simplify: a linear scan; an answer has tens of definitions, so index them if one
    // reaches thousands.
    fn index(&mut self, definition: String) -> usize {
        self.0
            .iter()
            .position(|d| *d == definition)
            .unwrap_or_else(|| {
                self.0.push(definition);
                self.0.len() - 1
            })
    }

    pub(super) fn into_vec(self) -> Vec<String> {
        self.0
    }
}

/// One population a release states.
#[derive(Clone, Serialize, ToSchema)]
pub struct Population {
    name: String,
    /// The population's definition, as an index into the answer's
    /// `population_definitions`; `null` when none is stated.
    #[schema(required = true)]
    definition_index: Option<usize>,
    /// The ISO day the population is stated for.
    #[schema(required = true)]
    ref_day: Option<String>,
}

const RELEASE_COLUMNS: &str = "SELECT r.id, n.body, r.start, r.end, r.edition, r.qualifier,
        r.is_primary, r.parse_state
    FROM release r JOIN text n ON n.id = r.name_text";

fn release_row(server: &Server, row: &Row) -> rusqlite::Result<(i64, Release)> {
    let start: Option<i64> = row.get(2)?;
    let end: Option<i64> = row.get(3)?;
    Ok((
        row.get(0)?,
        Release {
            name: row.get(1)?,
            period: start.zip(end).map(|(s, e)| server.period(s, e)),
            edition: row.get(4)?,
            qualifier: row.get(5)?,
            primary: row.get(6)?,
            parse_state: row.get(7)?,
            populations: vec![],
        },
    ))
}

fn populations(
    conn: &Connection,
    release_id: i64,
    definitions: &mut Definitions,
) -> rusqlite::Result<Vec<Population>> {
    conn.prepare(
        "SELECT n.body, d.body, p.ref_day
         FROM release_population p
           JOIN text n ON n.id = p.name_text
           LEFT JOIN text d ON d.id = p.definition_text
         WHERE p.release_id = ? ORDER BY p.ord",
    )?
    .query_map([release_id], |row| {
        Ok(Population {
            name: row.get(0)?,
            definition_index: row
                .get::<_, Option<String>>(1)?
                .map(|d| definitions.index(d)),
            ref_day: row.get::<_, Option<i64>>(2)?.map(iso_day),
        })
    })?
    .collect()
}

fn with_populations(
    conn: &Connection,
    rows: Vec<(i64, Release)>,
    definitions: &mut Definitions,
) -> Result<Vec<Release>, Error> {
    rows.into_iter()
        .map(|(id, mut release)| {
            release.populations = populations(conn, id, definitions)?;
            Ok(release)
        })
        .collect()
}

/// A table's releases: unparsed last, then by period, qualifier, edition and source
/// key, so the order is total.
///
/// # Errors
///
/// `internal_error` when a query fails.
pub fn releases(
    server: &Server,
    conn: &Connection,
    table_id: i64,
    definitions: &mut Definitions,
) -> Result<Vec<Release>, Error> {
    let rows = rows(
        conn,
        &format!(
            "{RELEASE_COLUMNS} WHERE r.table_id = ?
             ORDER BY r.start IS NULL, r.start, r.end, r.qualifier, r.edition, r.source_key"
        ),
        [table_id],
        |row| release_row(server, row),
    )?;
    with_populations(conn, rows, definitions)
}

/// One release.
///
/// # Errors
///
/// `internal_error` when a query fails or no such release exists.
pub fn release(
    server: &Server,
    conn: &Connection,
    release_id: i64,
    definitions: &mut Definitions,
) -> Result<Release, Error> {
    let row = conn.query_row(
        &format!("{RELEASE_COLUMNS} WHERE r.id = ?"),
        [release_id],
        |row| release_row(server, row),
    )?;
    Ok(with_populations(conn, vec![row], definitions)?.remove(0))
}
