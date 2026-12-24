//! One binding of a source: its ids, then the request over the variable's primary
//! segments in the serving tables. The request minus the segments is the clip; the rest, split by merged form, is the binding's entries; the
//! window findings come from the segments the entries cover.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use reg_core::project::{CatalogBinding, CatalogSource};
use reg_core::{Interval, IssueLevel, gaps, intersect, merge, next_iso_day, overlap};
use rusqlite::{Connection, OptionalExtension, Row};

use super::{
    Issue, OrderClip, OrderEntry, OrderValueSet, Serving, clip_ordered, day, days, interval,
    iso_day, period, refused, reported_intervals, span, words,
};
use crate::ops::{Server, refs};
use crate::{Code, Error, rows};

/// What a binding is checked against: its source and the source's serving tables.
pub(super) struct Scope<'a> {
    pub server: &'a Server,
    pub conn: &'a Connection,
    /// The source's index in the project.
    pub index: usize,
    pub source: &'a CatalogSource,
    /// The source's table.
    pub table: &'a str,
    pub serving: &'a [Serving],
    /// The ids of the source's table and its dated successors (spec 02 rule 4).
    pub chain: &'a [i64],
    /// Every requested day (inclusive ISO intervals, ascending).
    pub requested: &'a [Interval],
    /// The primary releases the source names (`releases`), by catalog name.
    pub named: &'a [String],
    /// The steward's composed view over a base table: its variables' held segments
    /// (reference occurrences) join the base ones.
    pub composed: bool,
}

/// A binding's findings, entries and clip.
#[derive(Default)]
pub(super) struct Outcome {
    pub findings: Vec<Issue>,
    pub entries: Vec<OrderEntry>,
    pub clip: Option<OrderClip>,
    pub serving: Vec<Serving>,
    /// Files the variable is missing from (`absent::files`), reported against `removed`.
    pub missing: Vec<super::absent::Missing>,
    /// The requested days the binding's clip reports.
    pub removed: Vec<Interval>,
    /// The requested days only a class version the binding's pin leaves out has. Each
    /// is reported, with no year tolerance: the researcher loses data the catalog has.
    pub pinned: Vec<Interval>,
    /// What a code filter on the binding is checked against: one per served piece.
    pub coding: Vec<Coding>,
}

/// A served piece's coding facts, for the binding's code filter (`super::filter`).
#[derive(Clone)]
pub(super) struct Coding {
    pub dtype: Option<String>,
    /// The value set's hash.
    pub valueset: Option<String>,
    /// The class version's public id.
    pub class_version: Option<String>,
    pub coded: String,
    pub identifier: bool,
    /// The piece's variable is written without dots (`code_spelling`).
    pub undotted: bool,
}

/// A resolved binding variable.
pub(super) struct Variable {
    id: i64,
    pid: String,
    /// The pinned class version's public id.
    classification: Option<String>,
}

/// One served piece of the request: part of a primary segment inside the requested days.
#[derive(Clone)]
struct Piece {
    /// The index of its serving table.
    serving: usize,
    days: Interval,
    spelling: String,
    dtype: Option<String>,
    length: Option<i64>,
    /// The value set's hash and size.
    valueset: Option<(String, i64)>,
    /// The class version's public id.
    class_version: Option<String>,
    sensitive: bool,
    state: String,
    /// Its source row ends at the open sentinel: no coverage end is stated.
    open: bool,
    /// The release its segment belongs to (a concurrent table's), by name.
    release: Option<String>,
    /// On a shared day, the release it is delivered in: an entry of its own.
    lane: Option<String>,
    coded: String,
    identifier: bool,
}

/// The segments a binding reads, keyed by the connection's own table and variable ids,
/// with the variable's public id, the folded column name, and value sets and class
/// versions by public identity so rows never cross origins.
/// In the composed view a base table's held segments join through public ids: a base
/// variable's (a reference occurrence, never overlapping the base ones) by its base id,
/// a variable only the holdings database defines by its negated held id (`held_id`).
pub(super) fn segments(scope: &Scope) -> String {
    let part = |db: &str, ids: &str, joins: &str| {
        format!(
            "SELECT {ids}, x.start AS start, x.end AS end, sp.exact AS exact, \
             x.dtype AS dtype, x.length AS length, vs.hash AS vs_hash, vs.n_items AS vs_n, \
             cv.pid AS cv_pid, COALESCE(x.sensitive, 0) AS sensitive, x.state AS state, \
             rn.body AS release, x.coded AS coded, COALESCE(x.identifier, 0) AS identifier
             FROM {db}.segment x {joins} JOIN {db}.spelling sp ON sp.id = x.spelling_id
             LEFT JOIN {db}.release rl ON rl.id = x.release_id
             LEFT JOIN {db}.text rn ON rn.id = rl.name_text
             LEFT JOIN {db}.valueset vs ON vs.id = x.valueset_id
             LEFT JOIN {db}.class_version cv ON cv.id = x.class_version_id"
        )
    };
    let base = part(
        "main",
        "x.table_id AS table_id, x.variable_id AS variable_id",
        "",
    );
    if !scope.composed {
        return base;
    }
    let held = part(
        "held",
        "bt.id, COALESCE(bv.id, -hv.id)",
        "JOIN held.tbl ht ON ht.id = x.table_id JOIN main.tbl bt ON bt.pid = ht.pid
         JOIN held.variable hv ON hv.id = x.variable_id
         LEFT JOIN main.variable bv ON bv.pid = hv.pid",
    );
    format!("{base} UNION ALL {held}")
}

/// The binding's variable and its classification pin, and the findings refusing them
/// (`fqid_unresolved`, `retired_ref`), located at the field. A resolved variable is
/// returned even when its pin is refused, so its window checks still run: a blocked
/// order reports every finding at once. In the composed view (`composed`) a pin the base
/// does not know may name a class version defined only in the holdings database.
pub(super) fn refs(
    conn: &Connection,
    composed: bool,
    index: usize,
    b: usize,
    source: &CatalogSource,
    binding: &CatalogBinding,
    table: Option<&str>,
) -> Result<(Option<Variable>, Vec<Issue>), Error> {
    let mut findings = Vec::new();
    let mut issue = |field: &str, variable: Option<&str>, (code, message): (&str, String)| {
        findings.push(Issue {
            source: Some(source.name.clone()),
            variable: variable.map(str::to_owned),
            table: table.map(str::to_owned),
            ..Issue::new(
                IssueLevel::Error,
                code,
                format!("/sources/{index}/bindings/{b}/{field}"),
                message,
            )
        });
    };
    let variable = match named(
        conn,
        composed,
        &binding.variable,
        ("variable", "variable"),
        |hit| (hit.id, hit.pid),
        || Ok(held_id(conn, &binding.variable)?.map(|id| (id, binding.variable.clone()))),
    )? {
        Ok(found) => Some(found),
        Err(refusal) => {
            issue("variable", None, refusal);
            None
        }
    };
    let pid = variable.as_ref().map(|(_, pid)| pid.as_str());
    let mut classification = None;
    if let Some(pin) = &binding.classification {
        match named(
            conn,
            composed,
            pin,
            ("class_version", "classification version"),
            |hit| hit.pid,
            || held_class_version(conn, pin),
        )? {
            Ok(found) => classification = Some(found),
            Err(refusal) => issue("classification", pid, refusal),
        }
    }
    let variable = variable.map(|(id, pid)| Variable {
        id,
        pid,
        classification,
    });
    Ok((variable, findings))
}

/// What `value` names as a `kind` (`what` in a finding): `of` the base's hit, else, in the
/// composed view and for an id the base does not know, what `held` finds; else the
/// refusal to report.
fn named<T>(
    conn: &Connection,
    composed: bool,
    value: &str,
    (kind, what): (&str, &str),
    of: impl FnOnce(refs::Entity) -> T,
    held: impl FnOnce() -> Result<Option<T>, Error>,
) -> Result<Result<T, (&'static str, String)>, Error> {
    Ok(match refs::resolve(conn, value) {
        Ok(hit) if hit.kind == kind => Ok(of(hit)),
        Ok(_) => Err((
            "fqid_unresolved",
            format!("{value} names no {what} in the catalog."),
        )),
        // The base wins when it knows the id; only a miss falls through.
        Err(err) => {
            if composed
                && err.kind() == Code::NotFound
                && let Some(found) = held()?
            {
                Ok(found)
            } else {
                Err(refused(conn, value, what, &err)?)
            }
        }
    })
}

/// A variable only the attached holdings database defines, by exact public id, keyed as
/// `segments` keys it in the composed view: its negated held id, which no base id equals.
fn held_id(conn: &Connection, pid: &str) -> Result<Option<i64>, Error> {
    Ok(conn
        .query_row(
            "SELECT -id FROM held.variable WHERE pid = ?1",
            [pid],
            |row| row.get(0),
        )
        .optional()?)
}

/// A class version of the attached holdings database, by exact public id.
fn held_class_version(conn: &Connection, pin: &str) -> Result<Option<String>, Error> {
    Ok(conn
        .query_row(
            "SELECT pid FROM held.ident WHERE pid = ?1 AND kind = 'class_version'",
            [pin],
            |row| row.get(0),
        )
        .optional()?)
}

/// One binding over its source's serving tables, with its `variable_absent_from_files`
/// findings against the whole binding's clips.
pub(super) fn binding(scope: &Scope, b: usize, binding: &CatalogBinding) -> Result<Outcome, Error> {
    let mut out = check(scope, b, binding, None)?;
    let missing = std::mem::take(&mut out.missing);
    let delivered = super::entry_days(scope.server, &out.entries);
    out.findings.extend(super::absent::findings(
        scope,
        b,
        &missing,
        &out.removed,
        &delivered,
    ));
    Ok(out)
}

/// [`binding`] before its file findings. A followed binding's hops run this with `hop`,
/// since their clips are not final until the whole chain is checked: the requested days
/// past the variable's own end and before its successor starts (#2613). Those days order
/// nothing; only the hop's files are read on them.
pub(super) fn check(
    scope: &Scope,
    b: usize,
    binding: &CatalogBinding,
    hop: Option<&[Interval]>,
) -> Result<Outcome, Error> {
    let (variable, findings) = refs(
        scope.conn,
        scope.composed,
        scope.index,
        b,
        scope.source,
        binding,
        Some(scope.table),
    )?;
    let mut outcome = Outcome {
        findings,
        ..Outcome::default()
    };
    let Some(variable) = variable else {
        return Ok(outcome);
    };
    let at = Located {
        scope,
        b,
        variable: &variable,
    };
    if !in_chain(scope, variable.id)? {
        outcome.findings.push(at.issue(
            IssueLevel::Error,
            "variable_not_in_table",
            scope.table,
            None,
            format!("{} has no column in {}.", variable.pid, scope.table),
        ));
        return Ok(outcome);
    }
    if binding.follow_successor == Some(true) {
        if variable.id > 0 {
            return super::successor::binding(scope, b, binding);
        }
        // simplify: succession of a variable only the holdings database defines
        // (negative id) on a reference table is refused, not followed; a source whose
        // table only the holdings database defines runs on that origin and does follow.
        // Make `successor.rs` origin-aware when a steward needs this.
        if let Some(mut issue) = replaced(&at)?.into_iter().next() {
            issue.level = IssueLevel::Error;
            issue.message.push_str(
                "; following it on a reference table is not supported, so order each variable on its own.",
            );
            outcome.findings.push(issue);
            return Ok(outcome);
        }
    }
    materialize(scope, b, binding, &variable, outcome, hop)
}

/// Whether the base or, in the composed view, the holdings database states that the
/// variable's codes are written without dots.
fn undotted(scope: &Scope, pid: &str) -> Result<bool, Error> {
    let dbs: &[&str] = if scope.composed {
        &["main", "held"]
    } else {
        &["main"]
    };
    for db in dbs {
        let sql = format!(
            "SELECT EXISTS (SELECT 1 FROM {db}.variable WHERE pid = ?1 \
             AND code_spelling = 'undotted')"
        );
        if scope.conn.query_row(&sql, [pid], |row| row.get(0))? {
            return Ok(true);
        }
    }
    Ok(false)
}

#[allow(clippy::too_many_lines)]
fn materialize(
    scope: &Scope,
    b: usize,
    binding: &CatalogBinding,
    variable: &Variable,
    mut outcome: Outcome,
    hop: Option<&[Interval]>,
) -> Result<Outcome, Error> {
    let at = Located { scope, b, variable };
    // The days the variable may be ordered on: a hop's tail only has its files read.
    let orderable = gaps(scope.requested, hop.unwrap_or_default().to_vec());
    let mut pieces = Vec::new();
    let mut blocked = Vec::new();
    let mut lanes = Vec::new();
    for k in 0..scope.serving.len() {
        let one = served(scope, k, variable.id)?;
        pieces.extend(one.pieces);
        blocked.extend(one.blocked);
        lanes.extend(one.lanes);
    }
    // A blocked day (`release_ambiguous`, at the source) is neither served nor clipped.
    let wanted = gaps(scope.requested, blocked);
    // The pieces the pin leaves out.
    let mut dropped = Vec::new();
    if let Some(version) = &variable.classification
        && !orderable.is_empty()
    {
        // Ambiguous windows must still block: their unresolved version is not a clip.
        (pieces, dropped) = pieces
            .into_iter()
            .partition(|p| p.state == "ambiguous" || p.class_version.as_ref() == Some(version));
        let mut compatible = !pieces.is_empty();
        for &table in scope.chain {
            if compatible {
                break;
            }
            compatible = scope.conn.query_row(
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM ({}) WHERE variable_id = ?1 \
                     AND table_id = ?2 AND cv_pid = ?3)",
                    segments(scope)
                ),
                rusqlite::params![variable.id, table, version],
                |row| row.get(0),
            )?;
        }
        if !compatible {
            let mut finding = at.issue(
                IssueLevel::Error,
                "classification_incompatible",
                scope.table,
                Some(&hull(&orderable)),
                format!(
                    "{} has no codes from {} over the requested period.",
                    variable.pid,
                    binding.classification.as_deref().expect("resolved pin")
                ),
            );
            finding.path.push_str("/classification");
            outcome.findings.push(finding);
            outcome.findings.extend(replaced(&at)?);
            return Ok(outcome);
        }
    }
    pieces.sort_by(|a, b| (&a.days, &a.lane).cmp(&(&b.days, &b.lane)));
    let ordered = merge(pieces.iter().map(|p| p.days.clone()).collect());
    if wanted.is_empty() {
        outcome.findings.extend(replaced(&at)?);
        return Ok(outcome);
    }
    outcome.pinned = gaps(
        &merge(dropped.iter().map(|p| p.days.clone()).collect()),
        ordered.clone(),
    );
    if ordered.is_empty() && !orderable.is_empty() {
        let requested = hull(&orderable);
        let mut message = format!(
            "{} is not available for {}.",
            variable.pid,
            words::plain_none(&[period(scope.server, &requested)])
        );
        if let Some(pin) = &binding.classification
            && !outcome.pinned.is_empty()
        {
            write!(
                message,
                " Its data for {} has no codes from {pin}, the classification pinned on \
                 this column; remove the pin to order it.",
                words::plain(&periods(scope.server, &outcome.pinned))
            )
            .expect("a String write");
        }
        outcome.findings.push(at.issue(
            IssueLevel::Error,
            "outside_availability",
            scope.table,
            Some(&requested),
            message,
        ));
        outcome.findings.extend(replaced(&at)?);
        // A hop's files are named even when it delivers nothing: its days block, and
        // the findings say which files lack the variable (#2613).
        if hop.is_some() {
            outcome.missing =
                super::absent::files(scope, variable.id, &variable.pid, &wanted, &[], &lanes)?;
        }
        return Ok(outcome);
    }
    // The days the catalog has the variable on, under any version: a day without data
    // is judged as if there were no pin, and the pin's own days are reported beside it.
    let had = merge([ordered.as_slice(), outcome.pinned.as_slice()].concat());
    let absent = reported_intervals(&gaps(&wanted, had.clone()), &wanted, &had);
    let removed = merge([absent.as_slice(), outcome.pinned.as_slice()].concat());
    if !removed.is_empty() {
        outcome.clip = Some(clip(scope, b, &variable.pid, &ordered, &outcome.pinned));
        if let Some(pin) = &binding.classification {
            for days in &outcome.pinned {
                outcome
                    .findings
                    .push(pin_clipped(scope, b, &variable.pid, pin, None, days));
            }
        }
        // A followed binding's gaps are reported once, over the whole binding
        // (`successor.rs`).
        for days in absent.iter().filter(|_| hop.is_none()) {
            let message = format!(
                "There is no data on {} in {} for {}. That part of the period will not be delivered.",
                variable.pid,
                scope.table,
                span(scope.server, days)
            );
            outcome.findings.push(at.clipped(
                days,
                message,
                covering(&at, days, None, hop.is_some())?,
                "",
            ));
        }
    }
    // An ordinary binding's clips are final here, so their files need no lookup.
    let settled = if hop.is_some() {
        ordered.clone()
    } else {
        merge([ordered.as_slice(), removed.as_slice()].concat())
    };
    outcome.missing =
        super::absent::files(scope, variable.id, &variable.pid, &wanted, &settled, &lanes)?;
    outcome.removed = removed;
    // Coverage per named release: a shared day another release serves would hide this
    // one's gap in the union above (days none serves are clipped there already).
    for (name, days) in &lanes {
        let in_lane = |pieces: &[Piece]| {
            merge(
                pieces
                    .iter()
                    .filter(|p| p.lane.as_ref() == Some(name))
                    .map(|p| p.days.clone())
                    .collect(),
            )
        };
        let own = in_lane(&pieces);
        // This release has these days only under a version the pin leaves out.
        let unpinned = gaps(&in_lane(&dropped), own.clone());
        if let Some(pin) = &binding.classification {
            for days in overlap(&overlap(std::slice::from_ref(days), &unpinned), &ordered) {
                outcome
                    .findings
                    .push(pin_clipped(scope, b, &variable.pid, pin, Some(name), &days));
            }
        }
        let had = merge([own, unpinned].concat());
        let missing = overlap(&gaps(std::slice::from_ref(days), had), &ordered);
        for days in &missing {
            let message = format!(
                "There is no data on {} in the release \"{name}\" of {} for {}. Only the \
                 other named releases deliver it there.",
                variable.pid,
                scope.table,
                span(scope.server, days)
            );
            outcome.findings.push(at.clipped(
                days,
                message,
                covering(&at, days, Some(name), hop.is_some())?,
                "this release of ",
            ));
        }
    }
    let undotted = binding.filter.is_some() && undotted(scope, &variable.pid)?;
    outcome.coding = pieces
        .iter()
        .map(|p| Coding {
            dtype: p.dtype.clone(),
            valueset: p.valueset.as_ref().map(|(h, _)| h.clone()),
            class_version: p.class_version.clone(),
            coded: p.coded.clone(),
            identifier: p.identifier,
            undotted,
        })
        .collect();
    outcome.findings.extend(windows(&at, &pieces));
    outcome.findings.extend(editions(&at, &pieces)?);
    outcome.findings.extend(replaced(&at)?);
    // A variable only the holdings database defines (negative id) has no provider breaks.
    if variable.id > 0 {
        let base = |level, message| at.issue(level, "series_break", scope.table, None, message);
        outcome.findings.extend(super::breaks::met(
            &super::breaks::Anchor {
                server: scope.server,
                pid: &variable.pid,
                base: &base,
            },
            &super::breaks::variable(scope.conn, variable.id)?,
            &ordered,
        ));
    }
    // Days two pieces of different class versions both cover (two named releases on a
    // day they share). Versions that follow each other in time give no finding here:
    // a pin would drop the other years (#2602).
    let mut twice = Vec::new();
    if variable.classification.is_none() {
        // `pieces` is sorted by start (above), so a later piece that starts past `a`'s
        // end ends the scan for `a`.
        for (i, a) in pieces.iter().enumerate() {
            for b in &pieces[i + 1..] {
                if b.days.0 > a.days.1 {
                    break;
                }
                if a.class_version.is_some()
                    && b.class_version.is_some()
                    && a.class_version != b.class_version
                {
                    twice.extend(intersect(&a.days, &b.days));
                }
            }
        }
    }
    for days in merge(twice) {
        outcome.findings.push(at.issue(
            IssueLevel::Warning,
            "classification_version_ambiguous",
            scope.table,
            Some(&days),
            format!(
                "{} carries more than one classification version at the same time for {}. \
                 Each order entry names the version its codes follow.",
                variable.pid,
                span(scope.server, &days)
            ),
        ));
    }
    let (entries, change) = entries(&at, binding, &pieces);
    outcome
        .findings
        .extend(type_differs(&at, binding, &entries));
    outcome.entries = entries;
    outcome.findings.extend(change);
    Ok(outcome)
}

/// The clip of binding `b`: its requested days, and those `ordered` less the reported
/// ones ([`clip_ordered`]).
pub(super) fn clip(
    scope: &Scope,
    b: usize,
    variable: &str,
    ordered: &[Interval],
    pinned: &[Interval],
) -> OrderClip {
    OrderClip {
        source: scope.source.name.clone(),
        variable: variable.to_owned(),
        variable_name: String::new(),
        requested: periods(scope.server, scope.requested),
        ordered: clip_ordered(
            scope.server,
            &days(scope.requested),
            &days(ordered),
            &days(pinned),
        ),
        binding: b,
        pinned: days(pinned),
    }
}

/// The `period_clipped` for `days` that `pin`, binding `b`'s classification, removes from
/// `variable`, from the named release `release` when only that file loses them.
fn pin_clipped(
    scope: &Scope,
    b: usize,
    variable: &str,
    pin: &str,
    release: Option<&str>,
    days: &Interval,
) -> Issue {
    let (table, then) = release.map_or_else(
        || {
            let then = "That part of the period is not ordered; remove the pin to order it.";
            (scope.table.to_owned(), then)
        },
        |name| {
            let then = "Only the other named releases are ordered there; remove the pin to order \
                        this one too.";
            (format!("the release \"{name}\" of {}", scope.table), then)
        },
    );
    Issue {
        source: Some(scope.source.name.clone()),
        variable: Some(variable.to_owned()),
        table: Some(scope.table.to_owned()),
        period: Some(period(scope.server, days)),
        ..Issue::new(
            IssueLevel::Info,
            "period_clipped",
            format!("/sources/{}/bindings/{b}", scope.index),
            format!(
                "{variable} has data in {table} for {} without codes from {pin}, the \
                 classification pinned on this column. {then}",
                span(scope.server, days)
            ),
        )
    }
}

/// `binding_type_differs`: one per entry whose catalog type is known and is not the
/// binding's type override, at the entry's period. An unknown catalog type is what the
/// override fills, so it is not reported. A steward's order drops the finding where the
/// held storage is of the override's family (`materialize::build`, G14).
fn type_differs(at: &Located, binding: &CatalogBinding, entries: &[OrderEntry]) -> Vec<Issue> {
    let Some(stated) = binding.column_type else {
        return Vec::new();
    };
    entries
        .iter()
        .filter_map(|e| {
            let catalog = e.dtype.as_deref()?;
            (catalog != stated.as_str()).then(|| {
                let mut issue = at.issue(
                    IssueLevel::Warning,
                    "binding_type_differs",
                    &e.table,
                    None,
                    format!(
                        "the project gives {} the type {}, but the catalog has {catalog} in \
                         {} for {}",
                        e.variable,
                        stated.as_str(),
                        e.table,
                        words::plain(std::slice::from_ref(&e.period)),
                    ),
                );
                issue.period = Some(e.period.clone());
                issue
            })
        })
        .collect()
}

/// A binding's finding constructor.
struct Located<'a> {
    scope: &'a Scope<'a>,
    b: usize,
    variable: &'a Variable,
}

impl Located<'_> {
    fn issue(
        &self,
        level: IssueLevel,
        code: &str,
        table: &str,
        days: Option<&Interval>,
        message: String,
    ) -> Issue {
        Issue {
            source: Some(self.scope.source.name.clone()),
            variable: Some(self.variable.pid.clone()),
            table: Some(table.to_owned()),
            period: days.map(|d| period(self.scope.server, d)),
            ..Issue::new(
                level,
                code,
                format!("/sources/{}/bindings/{}", self.scope.index, self.b),
                message,
            )
        }
    }

    /// A `period_clipped` finding on `days`: `message`, then each variable that has data
    /// there (`covering`, in `where_` its table), named in prose and in `related_fqids`.
    fn clipped(
        &self,
        days: &Interval,
        mut message: String,
        covering: Vec<(String, String, Vec<Interval>)>,
        where_: &str,
    ) -> Issue {
        let mut related = Vec::new();
        for (other, table, has) in covering {
            let has = words::plain(&periods(self.scope.server, &has));
            write!(message, " {other} has data in {where_}{table} for {has}.")
                .expect("a String write");
            if !related.contains(&other) {
                related.push(other);
            }
        }
        Issue {
            related_fqids: related,
            ..self.issue(
                IssueLevel::Info,
                "period_clipped",
                self.scope.table,
                Some(days),
                message,
            )
        }
    }

    /// The pid of serving table `k`.
    fn table_of(&self, k: usize) -> &str {
        &self.scope.serving[k].table.pid
    }
}

/// Whether the variable has a segment anywhere in the succession chain; one there but not
/// on the requested days is `outside_availability`, not `variable_not_in_table`.
pub(super) fn in_chain(scope: &Scope, variable: i64) -> Result<bool, Error> {
    for &table in scope.chain {
        let hit: bool = scope.conn.query_row(
            &format!(
                "SELECT EXISTS (SELECT 1 FROM ({}) WHERE variable_id = ?1 AND table_id = ?2)",
                segments(scope)
            ),
            [variable, table],
            |row| row.get(0),
        )?;
        if hit {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The pieces serving table `k` gives the variable over its requested days, and the days
/// that block there. On a day one primary release covers, the primary segments clipped
/// to the request, a segment of no one release (a releaseless delivery spanning several)
/// giving way to a release's own. On a day several share, each release the source names
/// serves its own segments, and a releaseless one where its own do not reach (it is in
/// every primary its days meet), each as an entry of that release; with none named the
/// day blocks (`release_ambiguous`) and serves nothing. Shadowing is `reg_core::days::shadow`.
fn served(scope: &Scope, k: usize, variable: i64) -> Result<Served, Error> {
    let s = &scope.serving[k];
    let rows: Vec<Piece> = rows(
        scope.conn,
        &format!(
            "SELECT start, end, exact, dtype, length, vs_hash, vs_n, cv_pid, sensitive, \
             state, end = ?3, release, coded, identifier
             FROM ({}) WHERE variable_id = ?1 AND table_id = ?2
             ORDER BY start",
            segments(scope)
        ),
        rusqlite::params![variable, s.table.id, scope.server.open.1],
        |row| piece(k, row),
    )?;
    let mut pieces = Vec::new();
    for row in rows {
        for days in overlap(std::slice::from_ref(&row.days), &s.requested) {
            pieces.push(Piece {
                days,
                ..row.clone()
            });
        }
    }
    let shared = super::releases::shared(scope.conn, s, scope.named)?;
    let days: Vec<Interval> = shared.iter().map(|x| x.days.clone()).collect();
    // The days one release at most covers, then each shared run in its releases' lanes.
    let alone: Vec<Piece> = pieces
        .iter()
        .flat_map(|p| {
            gaps(std::slice::from_ref(&p.days), days.clone())
                .into_iter()
                .map(|days| Piece { days, ..p.clone() })
        })
        .collect();
    let mut out = shadowed(&alone, None);
    let mut blocked = Vec::new();
    let mut lanes = Vec::new();
    for x in shared {
        if x.chosen.is_empty() {
            blocked.push(x.days);
            continue;
        }
        let here: Vec<Piece> = pieces
            .iter()
            .flat_map(|p| {
                overlap(std::slice::from_ref(&p.days), std::slice::from_ref(&x.days))
                    .into_iter()
                    .map(|days| Piece { days, ..p.clone() })
            })
            .collect();
        for name in &x.chosen {
            out.extend(shadowed(&here, Some(name)));
            lanes.push((name.clone(), x.days.clone()));
        }
    }
    out.sort_by(|a, b| (&a.days, &a.lane).cmp(&(&b.days, &b.lane)));
    Ok(Served {
        pieces: out,
        blocked,
        lanes,
    })
}

/// [`served`]'s answer for one serving table.
struct Served {
    pieces: Vec<Piece>,
    /// Shared days no named release covers (`release_ambiguous`).
    blocked: Vec<Interval>,
    /// Each named release with the shared days it is to serve.
    lanes: Vec<(String, Interval)>,
}

/// `pieces` (one variable in one table) as `lane` reads them, by release shadowing
/// (`reg_core::days::shadow`), each kept piece in that lane.
fn shadowed(pieces: &[Piece], lane: Option<&String>) -> Vec<Piece> {
    let spans: Vec<((i64, i64), Option<&str>)> = pieces
        .iter()
        .map(|p| (days(std::slice::from_ref(&p.days))[0], p.release.as_deref()))
        .collect();
    let kept = reg_core::days::shadow(&spans, lane.map(String::as_str));
    pieces
        .iter()
        .zip(kept)
        .flat_map(|(p, keep)| {
            keep.into_iter().map(|(lo, hi)| Piece {
                days: interval(lo, hi),
                lane: lane.cloned(),
                ..p.clone()
            })
        })
        .collect()
}

/// A [`segments`] row as [`served`] selects it, then `open`.
fn piece(serving: usize, row: &Row) -> rusqlite::Result<Piece> {
    let hash: Option<String> = row.get(5)?;
    Ok(Piece {
        serving,
        days: interval(row.get(0)?, row.get(1)?),
        spelling: row.get(2)?,
        dtype: row.get(3)?,
        length: row.get(4)?,
        valueset: hash.map(|h| row.get(6).map(|n| (h, n))).transpose()?,
        class_version: row.get(7)?,
        sensitive: row.get(8)?,
        state: row.get(9)?,
        open: row.get(10)?,
        release: row.get(11)?,
        lane: None,
        coded: row.get(12)?,
        identifier: row.get(13)?,
    })
}

/// The window findings: the blocking kind (an ambiguous piece), the preliminary warning
/// and open ends, one per run of adjacent pieces in one table. A preliminary piece is one
/// only a preliminary release covers (final wins where both exist); it orders, warned.
fn windows(at: &Located, pieces: &[Piece]) -> Vec<Issue> {
    let scope = at.scope;
    let pid = &at.variable.pid;
    let mut found = Vec::new();
    let mut each =
        |test: &dyn Fn(&Piece) -> bool, level, code, message: &dyn Fn(&str, &str) -> String| {
            for (k, days) in runs(pieces, test) {
                let table = at.table_of(k);
                let text = message(table, &span(scope.server, &days));
                found.push(at.issue(level, code, table, Some(&days), text));
            }
        };
    each(
        &|p| p.state == "ambiguous",
        IssueLevel::Error,
        "ambiguous_window",
        &|t, p| {
            format!(
                "{pid} shares its column with another variable in {t} for {p}; pick a shorter period or ask the maintainer"
            )
        },
    );
    each(
        &|p| p.state == "preliminary",
        IssueLevel::Warning,
        "preliminary_data",
        &|t, p| format!("{pid} in {t} for {p} is preliminary data: no final release covers it"),
    );
    each(
        &|p| p.open && !scope.serving[p.serving].table.timeless,
        IssueLevel::Info,
        "coverage_end_unstated",
        &|t, p| {
            format!(
                "{pid} in {t}: the provider states no end year, so data for {p} is not confirmed"
            )
        },
    );
    found
}

/// The runs of adjacent pieces in one table and one release's entries that pass `test`,
/// as (serving index, days), each once.
fn runs(pieces: &[Piece], test: &dyn Fn(&Piece) -> bool) -> Vec<(usize, Interval)> {
    let mut passing: Vec<&Piece> = pieces.iter().filter(|p| test(p)).collect();
    passing.sort_by(|a, b| (&a.lane, a.serving, &a.days).cmp(&(&b.lane, b.serving, &b.days)));
    let mut runs: Vec<(Option<&String>, usize, Interval)> = Vec::new();
    for p in passing {
        match runs.last_mut() {
            Some((lane, k, days))
                if *lane == p.lane.as_ref()
                    && *k == p.serving
                    && next_iso_day(&days.1) == p.days.0 =>
            {
                days.1.clone_from(&p.days.1);
            }
            _ => runs.push((p.lane.as_ref(), p.serving, p.days.clone())),
        }
    }
    let mut runs: Vec<(usize, Interval)> = runs.into_iter().map(|(_, k, d)| (k, d)).collect();
    runs.sort_by(|a, b| (&a.1, a.0).cmp(&(&b.1, b.0)));
    runs.dedup();
    runs
}

/// `edition_disagreement`: reg-resolve's F7 marks a release
/// (`release.edition_disagreement`), so it reaches the binding through a release of a
/// serving table that documents the variable and overlaps its pieces there.
// simplify: F7 marks the release, not the keys that disagree, so a variable the release
// documents in agreement is reported too; revisit if F7 gains a variable subject. That
// over-report, and an edition the researcher cannot choose, make it an info.
fn editions(at: &Located, pieces: &[Piece]) -> Result<Vec<Issue>, Error> {
    let scope = at.scope;
    let mut found = Vec::new();
    let part = |db: &str, table: &str, variable: &str, joins: &str| {
        format!(
            "SELECT r.start, r.end
             FROM {db}.release r {joins}
             WHERE r.edition_disagreement = 1
               AND r.start IS NOT NULL AND {table} = ?1
               AND EXISTS (SELECT 1 FROM {db}.occurrence o {variable})"
        )
    };
    let base = part(
        "main",
        "r.table_id",
        "WHERE o.release_id = r.id AND o.variable_id = ?2",
        "",
    );
    // The holdings database's own releases reach a base table and variable by public id.
    let sql = if scope.composed {
        let held = part(
            "held",
            "bt.id",
            "JOIN held.variable hv ON hv.id = o.variable_id \
             LEFT JOIN main.variable bv ON bv.pid = hv.pid \
             WHERE o.release_id = r.id AND COALESCE(bv.id, -hv.id) = ?2",
            "JOIN held.tbl ht ON ht.id = r.table_id JOIN main.tbl bt ON bt.pid = ht.pid",
        );
        format!("SELECT DISTINCT start, end FROM ({base} UNION ALL {held}) ORDER BY start, end")
    } else {
        format!("SELECT DISTINCT start, end FROM ({base}) ORDER BY start, end")
    };
    let mut query = scope.conn.prepare(&sql)?;
    for (k, s) in scope.serving.iter().enumerate() {
        let here = merge(
            pieces
                .iter()
                .filter(|p| p.serving == k)
                .map(|p| p.days.clone())
                .collect(),
        );
        let rows: Vec<(i64, i64)> = query
            .query_map([s.table.id, at.variable.id], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        for (start, end) in rows {
            let hit = overlap(&here, &[interval(start, end)]);
            if hit.is_empty() {
                continue;
            }
            let days = hull(&hit);
            found.push(at.issue(
                IssueLevel::Info,
                "edition_disagreement",
                &s.table.pid,
                Some(&days),
                format!(
                    "the preliminary and final releases of {} differ on {} for {}",
                    s.table.pid,
                    at.variable.pid,
                    span(scope.server, &days)
                ),
            ));
        }
    }
    Ok(found)
}

/// `variable_replaced`: an incoming variable `continues` edge whose `at_start` lies
/// before the request end, or that states no `at` (then with no period: no day is
/// inferred). This notice does not route the request; opt-in following is handled
/// by `successor` before the per-window checks.
fn replaced(at: &Located) -> Result<Vec<Issue>, Error> {
    let scope = at.scope;
    let requested = hull(scope.requested);
    // A variable only the holdings database defines states its succession there.
    let (origin, id) = if at.variable.id < 0 {
        ("held.", -at.variable.id)
    } else {
        ("", at.variable.id)
    };
    let rows: Vec<(String, Option<i64>, Option<String>)> = rows(
        scope.conn,
        &format!(
            "SELECT v.pid, r.at_start, c.body
             FROM {origin}relation r JOIN {origin}variable v ON v.id = r.subject_id
               LEFT JOIN {origin}text c ON c.id = r.caveat_text
             WHERE r.kind = 'continues' AND r.subject_kind = 'variable'
               AND r.object_kind = 'variable' AND r.object_id = ?1
               AND (r.at_start IS NULL OR r.at_start <= ?2)
             ORDER BY r.at_start, v.pid"
        ),
        rusqlite::params![id, day(&requested.1)],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    Ok(rows
        .into_iter()
        .map(|(successor, at_start, caveat)| {
            let days = at_start.map(|a| (iso_day(a).max(requested.0.clone()), requested.1.clone()));
            let from = at_start.map_or_else(
                || " without a stated date".to_owned(),
                |a| format!(" from {}", words::plain_start(&iso_day(a))),
            );
            let caveat = caveat.map_or_else(String::new, |c| format!(": {c}"));
            let mut issue = at.issue(
                IssueLevel::Warning,
                "variable_replaced",
                scope.table,
                days.as_ref(),
                format!(
                    "{} is continued by {successor}{from}{caveat}",
                    at.variable.pid
                ),
            );
            issue.successor_fqid = Some(successor);
            issue
        })
        .collect())
}

/// The variables a `continues` edge links to variable `id` either way, with their ids
/// (reference catalog only: [`covering`] names none on a steward's server). Each
/// direction is its own lookup, so the `relation_subject` and `relation_object` indexes
/// serve it.
fn linked(scope: &Scope, id: i64) -> Result<Vec<(i64, String)>, Error> {
    Ok(rows(
        scope.conn,
        "SELECT v.id, v.pid FROM main.relation r JOIN main.variable v ON v.id = r.object_id
         WHERE r.subject_kind = 'variable' AND r.subject_id = ?1 AND r.kind = 'continues'
           AND r.object_kind = 'variable'
         UNION
         SELECT v.id, v.pid FROM main.relation r JOIN main.variable v ON v.id = r.subject_id
         WHERE r.object_kind = 'variable' AND r.object_id = ?1 AND r.kind = 'continues'
           AND r.subject_kind = 'variable'",
        [id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?)
}

/// The variables that have data in a serving table on clipped `days` and that the catalog
/// links to this one: a `continues` edge either way, or the same delivered column (by
/// folded name) in that table. Each with the table and the days it has there as the
/// order reads them (`served`: release selection and shadowing), so a `period_clipped`
/// can name it (#2603); with `lane`, only in that named release. Nothing is guessed from
/// similar names. A steward's server names none: what it holds is decided per database
/// and release by materialization, which this check does not repeat. A successor hop names
/// none either: `successor::finish` rebuilds its clips without them.
fn covering(
    at: &Located,
    days: &Interval,
    lane: Option<&str>,
    hop: bool,
) -> Result<Vec<(String, String, Vec<Interval>)>, Error> {
    let scope = at.scope;
    if scope.server.catalog.steward().is_some() || hop {
        return Ok(Vec::new());
    }
    let linked_ids = linked(scope, at.variable.id)?;
    let own_sql = format!(
        "SELECT DISTINCT exact FROM ({}) WHERE variable_id = ?1 AND table_id = ?2",
        segments(scope)
    );
    // Same-column candidates by folded name through `segment_fold`.
    let same_sql = "SELECT DISTINCT s.variable_id, v.pid FROM main.name_fold f
           JOIN main.segment s ON s.fold_id = f.id
           JOIN main.variable v ON v.id = s.variable_id
         WHERE f.folded IN (SELECT value FROM json_each(?1)) AND s.table_id = ?2";
    let mut found = Vec::new();
    for (k, s) in scope.serving.iter().enumerate() {
        let here = overlap(&s.requested, std::slice::from_ref(days));
        if here.is_empty() {
            continue;
        }
        let mut folds: Vec<String> = rows(
            scope.conn,
            &own_sql,
            rusqlite::params![at.variable.id, s.table.id],
            |row| row.get::<_, String>(0),
        )?
        .iter()
        .map(|exact| reg_core::fold_identity(exact))
        .collect();
        folds.sort();
        folds.dedup();
        let mut candidates: Vec<(i64, String)> = rows(
            scope.conn,
            same_sql,
            rusqlite::params![
                serde_json::to_string(&folds).expect("strings serialize"),
                s.table.id
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        candidates.extend(linked_ids.iter().cloned());
        candidates.retain(|(id, _)| *id != at.variable.id);
        candidates.sort_by(|a, b| a.1.cmp(&b.1));
        candidates.dedup();
        for (other_id, other) in candidates {
            let is_linked = linked_ids.iter().any(|(_, p)| *p == other);
            let has: Vec<Interval> = served(scope, k, other_id)?
                .pieces
                .iter()
                .filter(|p| p.state != "ambiguous")
                .filter(|p| lane.is_none_or(|l| p.lane.as_deref().is_none_or(|x| x == l)))
                .filter(|p| is_linked || folds.contains(&reg_core::fold_identity(&p.spelling)))
                .flat_map(|p| overlap(&here, std::slice::from_ref(&p.days)))
                .collect();
            if !has.is_empty() {
                found.push((other, s.table.pid.clone(), merge(has)));
            }
        }
    }
    Ok(found)
}

/// The shared days the source selects other releases on and not `release` (half-open
/// gaps of [`served`]'s lanes): days where `release`'s own segments are not read.
pub(super) fn not_selected(lanes: &[(String, Interval)], release: &str) -> Vec<Interval> {
    let (own, other): (Vec<_>, Vec<_>) = lanes.iter().partition(|(name, _)| name == release);
    gaps(
        &merge(other.into_iter().map(|(_, d)| d.clone()).collect()),
        own.into_iter().map(|(_, d)| d.clone()).collect(),
    )
}

/// One entry being built: its latest piece, its days and whether any piece is sensitive.
struct Merged<'p> {
    last: &'p Piece,
    days: Interval,
    sensitive: bool,
}

/// The entries: adjacent pieces of one table and one release's entries merge when
/// spelling, type and value set and classification agree, so a flag-only boundary never
/// splits one; the latest piece's length stands, and an entry is sensitive when any of
/// its pieces is. More than one spelling/type/value-set form along a release's time line
/// (the unshared days and that release's shared ones) is a `form_change`, naming what
/// changes at each boundary; two releases' entries on one day are not a change.
#[allow(clippy::too_many_lines)]
fn entries(
    at: &Located,
    binding: &CatalogBinding,
    pieces: &[Piece],
) -> (Vec<OrderEntry>, Option<Issue>) {
    let scope = at.scope;
    let mut lanes: Vec<Option<&String>> = pieces.iter().map(|p| p.lane.as_ref()).collect();
    lanes.sort();
    lanes.dedup();
    let mut by_lane: Vec<(Option<&String>, Vec<Merged>)> = Vec::new();
    for lane in lanes {
        let mut merged: Vec<Merged> = Vec::new();
        for p in pieces.iter().filter(|p| p.lane.as_ref() == lane) {
            match merged.last_mut() {
                Some(m)
                    if m.last.serving == p.serving
                        && next_iso_day(&m.days.1) == p.days.0
                        && (&m.last.spelling, &m.last.dtype, &m.last.valueset)
                            == (&p.spelling, &p.dtype, &p.valueset)
                        && m.last.class_version == p.class_version =>
                {
                    m.last = p;
                    m.days.1.clone_from(&p.days.1);
                    m.sensitive |= p.sensitive;
                }
                _ => merged.push(Merged {
                    last: p,
                    days: p.days.clone(),
                    sensitive: p.sensitive,
                }),
            }
        }
        by_lane.push((lane, merged));
    }
    let unshared: &[Merged] = by_lane
        .iter()
        .find(|(lane, _)| lane.is_none())
        .map_or(&[], |(_, m)| m);
    let mut timelines: Vec<(Option<&String>, Vec<&Merged>)> = by_lane
        .iter()
        .filter(|(lane, _)| lane.is_some())
        .map(|(lane, own)| {
            let mut line: Vec<&Merged> = unshared.iter().chain(own).collect();
            line.sort_by(|a, b| a.days.cmp(&b.days));
            (*lane, line)
        })
        .collect();
    if timelines.is_empty() {
        timelines.push((None, unshared.iter().collect()));
    }
    // By boundary day, each statement once with the releases whose time lines make it:
    // two releases' time lines share their unshared days. A statement some time line
    // through that day does not make names its releases, since it does not hold for the
    // others (#2614).
    let mut by_day: BTreeMap<&String, BTreeMap<String, Vec<&String>>> = BTreeMap::new();
    for (lane, line) in &timelines {
        for pair in line.windows(2) {
            let from = &pair[1].days.0;
            if let Some(what) = changed(pair[0].last, pair[1].last) {
                let lanes = by_day.entry(from).or_default().entry(what).or_default();
                lanes.extend(*lane);
            }
        }
    }
    let mut changes: Vec<String> = Vec::new();
    for (from, said) in &by_day {
        let when = words::plain_start(from);
        let through = timelines
            .iter()
            .filter(|(_, line)| {
                line.iter()
                    .any(|m| m.days.0 <= **from && **from <= m.days.1)
            })
            .count();
        for (what, lanes) in said {
            if !lanes.is_empty() && lanes.len() < through {
                let names: Vec<String> = lanes.iter().map(|n| format!("\"{n}\"")).collect();
                let release = if names.len() == 1 {
                    "release"
                } else {
                    "releases"
                };
                let names = match names.split_last() {
                    Some((last, rest)) if !rest.is_empty() => {
                        format!("{} and {last}", rest.join(", "))
                    }
                    _ => names.concat(),
                };
                changes.push(format!("From {when}, in the {release} {names}, {what}."));
            } else {
                changes.push(format!("From {when}, {what}."));
            }
        }
    }
    let mut all: Vec<(Option<&String>, &Merged)> = by_lane
        .iter()
        .flat_map(|(lane, merged)| merged.iter().map(move |m| (*lane, m)))
        .collect();
    all.sort_by(|a, b| (&a.1.days, a.0).cmp(&(&b.1.days, b.0)));
    let change = (!changes.is_empty()).then(|| {
        let days = hull(&all.iter().map(|(_, m)| m.days.clone()).collect::<Vec<_>>());
        at.issue(
            IssueLevel::Info,
            "form_change",
            scope.table,
            Some(&days),
            format!("{} changes form. {}", at.variable.pid, changes.join(" ")),
        )
    });
    let mut entries = Vec::new();
    for (lane, m) in all {
        let p = m.last;
        let table = &scope.serving[p.serving].table;
        entries.push(OrderEntry {
            source: scope.source.name.clone(),
            binding: at.b,
            provider: table.provider.clone(),
            register: table.register.clone(),
            table: table.pid.clone(),
            table_name: String::new(),
            delivered_table: String::new(),
            release: lane.cloned(),
            variable: at.variable.pid.clone(),
            variable_name: String::new(),
            display_name: binding.display_name.clone(),
            period: period(scope.server, &m.days),
            spelling: p.spelling.clone(),
            dtype: p.dtype.clone(),
            length: p.length,
            value_set: p
                .valueset
                .clone()
                .map(|(hash, n_items)| OrderValueSet { hash, n_items }),
            classification: p.class_version.clone(),
            sensitive: m.sensitive,
        });
    }
    (entries, change)
}

/// What changes between two adjacent forms, as a plain clause (column name, type,
/// codes), or `None` when spelling, type and value set agree. A type stated on one side
/// only reads as stated or not stated from that day, which needs no knowledge of years
/// outside the request (#2603).
fn changed(before: &Piece, after: &Piece) -> Option<String> {
    let mut what = Vec::new();
    if before.spelling != after.spelling {
        what.push(format!(
            "the column name changes from {} to {}",
            before.spelling, after.spelling
        ));
    }
    match (&before.dtype, &after.dtype) {
        (Some(a), Some(b)) if a != b => what.push(format!("the type changes from {a} to {b}")),
        (Some(_), None) => what.push("the type is not stated".to_owned()),
        (None, Some(b)) => what.push(format!("the type is stated ({b})")),
        _ => {}
    }
    if before.valueset != after.valueset {
        what.push("the codes change".to_owned());
    }
    (!what.is_empty()).then(|| what.join(", "))
}

/// The result periods of inclusive ISO intervals.
pub(super) fn periods(server: &Server, intervals: &[Interval]) -> Vec<crate::ops::Period> {
    intervals.iter().map(|i| period(server, i)).collect()
}

/// The first to the last day of non-empty intervals.
fn hull(intervals: &[Interval]) -> Interval {
    reg_core::hull(intervals).expect("non-empty intervals")
}
