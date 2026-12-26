//! `quality_note` (crates/DESIGN.md, "Quality notes"): a provider's quality note on a
//! column the order draws, met when the ordered days overlap a provider row that carries
//! it. One warning per source, table and text, naming its columns and the met days.

use std::collections::{BTreeMap, BTreeSet};

use reg_core::days::{Span, merge, overlap};
use reg_core::issue::{ListedColumns, OrderQualityNote};
use reg_core::{IssueLevel, natural_cmp};
use rusqlite::{Connection, params};

use super::{Issue, words};
use crate::ops::Server;
use crate::{Error, rows};

/// One ordered column over some days.
#[derive(Clone, Copy)]
pub(super) struct Ordered<'a> {
    /// The source's index in the project.
    pub source: usize,
    pub source_name: &'a str,
    pub variable: &'a str,
    pub table: &'a str,
    pub days: Span,
    /// The column name the order gives it.
    pub column: &'a str,
}

/// What one finding collects.
#[derive(Default)]
struct Met<'a> {
    source_name: &'a str,
    provider: String,
    variables: BTreeSet<&'a str>,
    /// The met days of each column, in order of first appearance.
    columns: Vec<(&'a str, Vec<Span>)>,
}

/// The findings for `ordered`, from the notes of the catalog `conn` is on.
pub(super) fn findings<'a>(
    server: &Server,
    conn: &Connection,
    ordered: impl IntoIterator<Item = Ordered<'a>>,
) -> Result<Vec<Issue>, Error> {
    // By source, table and text.
    let mut met: BTreeMap<(usize, &str, String), Met> = BTreeMap::new();
    for one in ordered {
        // simplify: releases are not told apart: the one reader that reads notes names no
        // release. Match `entry.release` when a provider with releases states notes.
        let noted: Vec<(i64, i64, String, String)> = rows(
            conn,
            "SELECT o.start, o.end, n.body, pn.body
             FROM main.occurrence o
               JOIN main.text n ON n.id = o.quality_note_text
               JOIN main.tbl t ON t.id = o.table_id
               JOIN main.register r ON r.id = t.register_id
               JOIN main.provider p ON p.id = r.provider_id
               JOIN main.text pn ON pn.id = p.name_text
             WHERE o.variable_id = (SELECT id FROM main.variable WHERE pid = ?1)
               AND t.pid = ?2 AND o.status = 'used'",
            params![one.variable, one.table],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
        for (start, end, text, provider) in noted {
            let days = overlap(&[one.days], &[(start, end)]);
            if days.is_empty() {
                continue;
            }
            let found = met.entry((one.source, one.table, text)).or_default();
            found.source_name = one.source_name;
            found.provider = provider;
            found.variables.insert(one.variable);
            match found.columns.iter_mut().find(|(c, _)| *c == one.column) {
                Some((_, had)) => had.extend(days),
                None => found.columns.push((one.column, days)),
            }
        }
    }
    Ok(met
        .into_iter()
        .map(|((source, table, text), found)| issue(server, source, table, &text, found))
        .collect())
}

fn issue(server: &Server, source: usize, table: &str, text: &str, mut found: Met) -> Issue {
    found.columns.sort_by(|(a, _), (b, _)| natural_cmp(a, b));
    // Columns met on the same days are named together, number-aware.
    let mut alike: Vec<(Vec<Span>, Vec<String>)> = Vec::new();
    let (mut first, mut last) = (i64::MAX, i64::MIN);
    for (column, days) in found.columns {
        let days = merge(days);
        for &(lo, hi) in &days {
            (first, last) = (first.min(lo), last.max(hi));
        }
        match alike.iter_mut().find(|(d, _)| *d == days) {
            Some((_, columns)) => columns.push(column.to_owned()),
            None => alike.push((days, vec![column.to_owned()])),
        }
    }
    let listed: Vec<ListedColumns> = alike
        .into_iter()
        .map(|(days, columns)| ListedColumns {
            columns,
            periods: days
                .into_iter()
                .map(|(lo, hi)| server.period(lo, hi))
                .collect(),
        })
        .collect();
    let described: Vec<String> = listed
        .iter()
        .map(|l| format!("{} ({})", words::and(&l.columns), words::plain(&l.periods)))
        .collect();
    Issue {
        source: Some(found.source_name.to_owned()),
        table: Some(table.to_owned()),
        period: Some(server.period(first, last)),
        related_fqids: found.variables.into_iter().map(str::to_owned).collect(),
        // In the order the message names them.
        columns: listed.iter().flat_map(|l| l.columns.clone()).collect(),
        quality_note: Some(OrderQualityNote {
            text: text.to_owned(),
            listed,
        }),
        ..Issue::new(
            IssueLevel::Warning,
            "quality_note",
            format!("/sources/{source}"),
            format!(
                "{}'s quality note, listed for {} in {table}: {text}",
                found.provider,
                described.join("; ")
            ),
        )
    }
}
