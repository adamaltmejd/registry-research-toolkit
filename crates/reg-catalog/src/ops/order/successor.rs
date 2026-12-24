//! Opt-in variable succession. Each hop reuses the ordinary binding checks on a
//! bounded request; successor tables contribute their own row keys and panel kinds.

use std::collections::BTreeSet;

use reg_core::project::CatalogBinding;
use reg_core::{Interval, IssueLevel, gaps, merge, overlap};
use rusqlite::params;

use super::window::{self, Outcome, Scope};
use super::{Issue, Serving, day, interval, period, reported_intervals, table_ref};
use crate::{Error, rows};

pub(super) fn binding(scope: &Scope, b: usize, binding: &CatalogBinding) -> Result<Outcome, Error> {
    let mut out = Outcome::default();
    let mut current = binding.clone();
    current.follow_successor = None;
    let mut lower = scope.server.open.0;
    let until = day(&scope.requested.last().expect("requested days").1) + 1;
    let mut seen = BTreeSet::new();
    let mut first = true;
    loop {
        let (id, end): (i64, i64) = scope.conn.query_row(
            "SELECT id, end FROM variable WHERE pid = ?",
            [&current.variable],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        // The base hull misses held segments; the composed view extends it.
        let end = if scope.composed {
            let held: Option<i64> = scope.conn.query_row(
                &format!(
                    "SELECT MAX(end) FROM ({}) WHERE variable_id = ?1",
                    window::segments(scope)
                ),
                [id],
                |row| row.get(0),
            )?;
            held.map_or(end, |h| h.max(end))
        } else {
            end
        };
        if !seen.insert(id) || (!first && end <= lower) {
            out.findings.push(refusal(
                scope,
                b,
                &current.variable,
                "ambiguous_window",
                "The successor chain does not advance in time.",
            ));
            break;
        }
        // Edges point from successor to predecessor. Do not filter by provenance:
        // source and curated relations have the same authority here.
        let successors: Vec<(String, Option<i64>)> = rows(
            scope.conn,
            "SELECT v.pid, r.at_start FROM relation r
             JOIN variable v ON v.id = r.subject_id
             WHERE r.kind = 'continues' AND r.subject_kind = 'variable'
               AND r.object_kind = 'variable' AND r.object_id = ?1
               AND (r.at_start IS NULL OR r.at_start < ?2)
             ORDER BY v.pid, r.at_start",
            params![id, until],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let needs_next = end < until && !successors.is_empty();
        // A dated successor starting past this variable's end leaves days no hop orders:
        // they are this hop's tail, where it reads its files only (#2613), so a file
        // missing there is named, and its tables and releases are this hop's own.
        let stop = match successors.as_slice() {
            [(_, Some(at))] if needs_next => end.max(*at).min(until),
            _ if needs_next => end,
            _ => until,
        };
        let requested = overlap(scope.requested, &[interval(lower, stop.max(lower + 1))]);
        let tail = if needs_next && stop > end.max(lower) {
            overlap(&requested, &[interval(end.max(lower), stop)])
        } else {
            Vec::new()
        };
        if lower < stop && !requested.is_empty() {
            materialize(scope, b, &current, id, first, &requested, &tail, &mut out)?;
        }
        if !needs_next {
            break;
        }
        let [(successor, Some(at))] = successors.as_slice() else {
            let mut finding = refusal(
                scope,
                b,
                &current.variable,
                "variable_replaced",
                "Following needs exactly one successor with a known start date; the catalog has none.",
            );
            if successors.len() == 1 {
                finding.successor_fqid = Some(successors[0].0.clone());
            }
            out.findings.push(finding);
            break;
        };
        lower = end.max(*at).max(lower);
        current.variable.clone_from(successor);
        first = false;
        if lower >= until {
            break;
        }
    }
    finish(scope, b, binding, &mut out);
    Ok(out)
}

/// One hop over its `requested` days, the last of them its `tail` (days it orders nothing
/// on and reads only its files, see [`binding`]).
#[allow(clippy::too_many_arguments)]
fn materialize(
    scope: &Scope,
    b: usize,
    current: &CatalogBinding,
    id: i64,
    first: bool,
    requested: &[Interval],
    tail: &[Interval],
    out: &mut Outcome,
) -> Result<(), Error> {
    let (serving, routed) = if first {
        let serving = within(scope.serving, requested);
        (serving.clone(), serving)
    } else {
        tables(
            scope,
            b,
            id,
            &current.variable,
            requested,
            tail,
            &mut out.findings,
        )?
    };
    let chain: Vec<i64> = if first {
        scope.chain.to_vec()
    } else {
        routed.iter().map(|s| s.table.id).collect()
    };
    let own = gaps(requested, tail.to_vec());
    // A later hop with no successor segment blocks; its files are still read, so the
    // blocked days' missing files are named (#2613). That check's own findings would
    // repeat the refusal.
    let refused = !first && serving.is_empty() && !own.is_empty();
    if refused {
        out.findings.push(refusal(
            scope,
            b,
            &current.variable,
            "outside_availability",
            "The successor has no column that can be ordered over this period.",
        ));
    }
    if first || !routed.is_empty() {
        let part = Scope {
            serving: &routed,
            chain: &chain,
            requested,
            table: routed.first().map_or(scope.table, |s| s.table.pid.as_str()),
            ..*scope
        };
        let checked = window::check(&part, b, current, Some(tail))?;
        out.missing.extend(checked.missing);
        out.pinned.extend(checked.pinned);
        if !refused {
            out.findings.extend(checked.findings);
            out.entries.extend(checked.entries);
            out.coding.extend(checked.coding);
        }
    }
    if !first {
        out.serving.extend(serving);
    }
    Ok(())
}

fn finish(scope: &Scope, b: usize, binding: &CatalogBinding, out: &mut Outcome) {
    out.entries
        .sort_by_key(|e| (e.period.start.clone(), e.table.clone(), e.variable.clone()));
    let ordered = super::entry_days(scope.server, &out.entries);
    // Ordinary per-hop checks already report local clips; this records the full
    // binding, including any gap between the predecessor's end and the edge's date.
    // The days a hop's pin removes are kept where no hop orders them.
    let pinned = gaps(&merge(std::mem::take(&mut out.pinned)), ordered.clone());
    let had = merge([ordered.as_slice(), pinned.as_slice()].concat());
    let absent = reported_intervals(&gaps(scope.requested, had.clone()), scope.requested, &had);
    // Reconstruct once so local and between-hop gaps have identical findings; a hop's
    // own request can cut a year the whole binding's request holds.
    out.findings.retain(|f| f.code != "period_clipped");
    out.clip = None;
    out.removed = merge([absent.as_slice(), pinned.as_slice()].concat());
    if !out.removed.is_empty() {
        out.clip = Some(window::clip(scope, b, &binding.variable, &ordered, &pinned));
        if let Some(pin) = &binding.classification {
            for days in &pinned {
                out.findings.push(window::pin_clipped(
                    scope,
                    b,
                    &binding.variable,
                    pin,
                    None,
                    days,
                ));
            }
        }
        for days in absent {
            let mut finding = refusal(
                scope,
                b,
                &binding.variable,
                "period_clipped",
                "This part of the requested period is unavailable and is not ordered.",
            );
            finding.level = IssueLevel::Info;
            finding.period = Some(period(scope.server, &days));
            out.findings.push(finding);
        }
    }
}

/// The hop's serving tables, as (`serving`, `routed`). `serving` holds each table's
/// requested days the successor has a segment on: its row keys, and every other day of
/// the hop's own (not `tail`) blocks with `outside_availability`. Use the source's
/// explicit table chain when it contains the successor. Across registers (or outside
/// that chain), require a unique serving table on every day. `routed` is the days the
/// hop reads in each table, so a file the successor is missing from is named (#2613):
/// with the source's chain, the source's own routing; else each table from its first to
/// its last segment day less the other tables' segment days, the table of the last
/// segment day on through the hop's last requested day.
#[allow(clippy::type_complexity)]
fn tables(
    scope: &Scope,
    b: usize,
    variable: i64,
    pid: &str,
    requested: &[Interval],
    tail: &[Interval],
    findings: &mut Vec<Issue>,
) -> Result<(Vec<Serving>, Vec<Serving>), Error> {
    // Explicit-chain membership must not change when the requested period changes.
    let in_source = window::in_chain(scope, variable)?;
    let rows: Vec<(String, i64, i64)> = rows(
        scope.conn,
        &format!(
            "SELECT t.pid, s.start, s.end FROM ({}) s JOIN tbl t ON t.id = s.table_id
             WHERE s.variable_id = ? ORDER BY t.pid, s.start",
            window::segments(scope)
        ),
        [variable],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    // Every table the successor has a segment in, with all its segment days.
    let mut held: Vec<(super::Table, Vec<Interval>)> = Vec::new();
    for (table, start, end) in rows {
        let days = interval(start, end);
        if let Some(last) = held.last_mut().filter(|(t, _)| t.pid == table) {
            last.1.push(days);
        } else if let Ok(table) = table_ref(scope.conn, &table)? {
            held.push((table, vec![days]));
        }
    }
    let mut serving: Vec<Serving> = held
        .iter()
        .map(|(table, days)| Serving {
            table: table.clone(),
            requested: merge(overlap(requested, days)),
        })
        .filter(|s| !s.requested.is_empty())
        .collect();
    if in_source {
        serving.retain(|s| scope.chain.contains(&s.table.id));
        for s in &mut serving {
            s.requested = scope
                .serving
                .iter()
                .filter(|original| original.table.id == s.table.id)
                .flat_map(|original| overlap(&original.requested, &s.requested))
                .collect();
            s.requested = merge(std::mem::take(&mut s.requested));
        }
        serving.retain(|s| !s.requested.is_empty());
    }
    for (i, s) in serving.iter().enumerate() {
        if serving[..i]
            .iter()
            .any(|other| !overlap(&other.requested, &s.requested).is_empty())
        {
            findings.push(refusal(scope, b, pid, "ambiguous_window",
                "The successor is available in several tables for the same days; name the table in the source."));
            return Ok((vec![], vec![]));
        }
    }
    // Withheld occurrences have no variable id. Uncovered days cannot be
    // distinguished safely from withheld successor data, so fail closed.
    let covered = merge(serving.iter().flat_map(|s| s.requested.clone()).collect());
    for days in gaps(&gaps(requested, tail.to_vec()), covered) {
        let mut finding = refusal(
            scope,
            b,
            pid,
            "outside_availability",
            "The successor has no data over this period.",
        );
        finding.period = Some(period(scope.server, &days));
        findings.push(finding);
    }
    let routed = if in_source {
        within(scope.serving, requested)
    } else {
        spans(&held, requested)
    };
    Ok((serving, routed))
}

/// The serving tables' days inside `requested`, each table with some.
fn within(serving: &[Serving], requested: &[Interval]) -> Vec<Serving> {
    serving
        .iter()
        .filter_map(|s| {
            let requested = overlap(&s.requested, requested);
            (!requested.is_empty()).then(|| Serving {
                table: s.table.clone(),
                requested,
            })
        })
        .collect()
}

/// [`tables`]' `routed` outside the source's chain: each table `held` names, from its
/// first to its last segment day less the other tables' segment days, the table of the
/// last segment day on through the end of `requested`, inside `requested`.
fn spans(held: &[(super::Table, Vec<Interval>)], requested: &[Interval]) -> Vec<Serving> {
    let last = held
        .iter()
        .flat_map(|(_, days)| days.iter().map(|d| d.1.clone()))
        .max();
    held.iter()
        .enumerate()
        .filter_map(|(i, (table, days))| {
            let (lo, mut hi) = reg_core::hull(days)?;
            if Some(&hi) == last.as_ref()
                && let Some((_, end)) = reg_core::hull(requested)
            {
                hi = hi.max(end);
            }
            let others: Vec<Interval> = held
                .iter()
                .enumerate()
                .filter(|&(j, _)| j != i)
                .flat_map(|(_, (_, d))| d.clone())
                .collect();
            let requested = gaps(&overlap(requested, &[(lo, hi)]), others);
            (!requested.is_empty()).then(|| Serving {
                table: table.clone(),
                requested,
            })
        })
        .collect()
}

fn refusal(scope: &Scope, b: usize, variable: &str, code: &str, message: &str) -> Issue {
    Issue {
        source: Some(scope.source.name.clone()),
        variable: Some(variable.to_owned()),
        table: Some(scope.table.to_owned()),
        ..Issue::new(
            IssueLevel::Error,
            code,
            format!("/sources/{}/bindings/{b}", scope.index),
            message,
        )
    }
}
