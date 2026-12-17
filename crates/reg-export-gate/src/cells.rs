//! Support cells (`reg_export_gate/DESIGN.md`, "Support cells"): a file that
//! names `cells` rests each row on the support file's rows whose dimensions,
//! other than `cell`, equal its own; a dimension the row's file lacks must be
//! null in the support row. The join's structure rules close it, so an
//! incomplete declaration fails closed:
//!
//! - `design_invalid` (on `cell`): two support rows with the same dimensions
//!   and `cell`, or a support row that matches no row of any file naming it;
//! - `design_invalid` (on the cell truth): a cell whose truth is null;
//! - `truth_invalid` (on the cell truth): a cell above the `within` truth of a
//!   row it matches, or beside a row whose `within` is null.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::Finding;
use crate::review::{Cell, cells};
use crate::rules::integers;
use crate::schema::CELL;
use crate::structure::Candidate;
use crate::{File, Role, Schema};

/// The support file's dimensions other than `cell`, its cell truth, and whether
/// a small cell may be named: only where the count's own floor is the only rule
/// that can suppress it (no `persons`, and not `clusters`, which the cluster rule
/// suppresses), so the first null count a reader sees is the first small cell.
/// Otherwise the name could tell which hidden count met the floor.
fn support_shape(support: &File) -> (Vec<&str>, &str, bool) {
    let dims = support
        .columns
        .iter()
        .filter(|c| c.role == Role::Dimension && c.name != CELL)
        .map(|c| c.name.as_str())
        .collect();
    let count = support
        .columns
        .iter()
        .find(|c| c.role.is_count())
        .expect("setup found the support file's count");
    let truth = count.units.as_deref().expect("setup required units");
    (
        dims,
        truth,
        count.persons.is_none() && count.name != crate::model::CLUSTERS,
    )
}

/// A decoded column's cells, or nulls where the file lacks it.
fn column(cand: &Candidate, name: &str) -> Option<Vec<Cell>> {
    cand.spec
        .column(name)
        .filter(|c| c.role == Role::Dimension)
        .map(|_| cells(cand.array(name)).expect("a dimension of an accepted type"))
}

/// What a row's support cells tell the disclosure step: whether it has one
/// with a truth, whether one is small (a truth of 1 to the floor less one; a
/// true 0 is not under the floor), and the first small cell's name in
/// support-file order, the cell the receipt names (null if the support file
/// left it null, or where the name would be ambiguous: see `support_shape`).
/// That cell's own count is suppressed in the support file, and only its own
/// floor can suppress it, so naming it tells nothing more. The rows it reaches
/// share the name.
#[derive(Clone, Debug, Default)]
pub(crate) struct RowCells {
    pub has: bool,
    pub small: bool,
    pub cell: Option<Arc<str>>,
}

/// One join key's cells, summarized as the join goes, so memory stays linear in
/// the rows however many cells share a key: whether any has a truth, the
/// largest truth (the subset bound) and the first small cell's support row.
#[derive(Clone, Copy, Default)]
struct KeyCells {
    has: bool,
    largest: i64,
    small: Option<usize>,
}

/// Per naming file (by index, `None` for any other), per row, its cells.
type FileCells = Vec<Option<Vec<RowCells>>>;

/// Joins each naming file with its support file: per naming file (by index),
/// per row, what its cells tell; and the join's findings. A file whose support
/// file did not decode gets no cells (its findings refuse).
/// A cell is small at a truth of 1 to `floor` less one.
pub(crate) fn join(
    schema: &Schema,
    candidates: &[Candidate],
    floor: i32,
) -> (FileCells, Vec<Finding>) {
    let mut out = vec![None; candidates.len()];
    let mut findings = HashSet::new();
    // Per support file: whether each row matched some row of a naming file.
    let mut matched: HashMap<&str, Vec<bool>> = HashMap::new();
    for (at, cand) in candidates.iter().enumerate() {
        let Some(spec) = &cand.spec.cells else {
            continue;
        };
        let Some(support) = candidates.iter().find(|c| c.spec.name == spec.file) else {
            continue;
        };
        let (dims, truth_name, nameable) = support_shape(&support.spec);
        let truth = integers(support.array(truth_name));
        let within = integers(cand.array(&spec.within));
        let support_columns: Vec<Vec<Cell>> = dims
            .iter()
            .map(|d| column(support, d).expect("a dimension"))
            .collect();
        let own: Vec<Option<Vec<Cell>>> = dims.iter().map(|d| column(cand, d)).collect();
        let key_of = |row: usize| -> Vec<&Cell> { own.iter().flatten().map(|c| &c[row]).collect() };
        let mut keys: HashMap<Vec<&Cell>, KeyCells> = (0..cand.rows())
            .map(|row| (key_of(row), KeyCells::default()))
            .collect();
        let hit = matched
            .entry(support.spec.name.as_str())
            .or_insert_with(|| vec![false; support.rows()]);
        for s in 0..support.rows() {
            // A dimension this file lacks is null on the support rows it matches.
            let absent_null = own
                .iter()
                .zip(&support_columns)
                .all(|(o, c)| o.is_some() || c[s] == Cell::Null);
            if !absent_null {
                continue;
            }
            let key: Vec<&Cell> = own
                .iter()
                .zip(&support_columns)
                .filter(|(o, _)| o.is_some())
                .map(|(_, c)| &c[s])
                .collect();
            let Some(summary) = keys.get_mut(&key) else {
                continue;
            };
            hit[s] = true;
            let Some(t) = truth[s] else {
                continue;
            };
            summary.largest = if summary.has {
                summary.largest.max(t)
            } else {
                t
            };
            summary.has = true;
            if summary.small.is_none() && (1..i64::from(floor)).contains(&t) {
                summary.small = Some(s);
            }
        }
        let names = column(support, CELL).expect("the support file's cell");
        let mut shared: HashMap<usize, Option<Arc<str>>> = HashMap::new();
        let mut per_row = Vec::with_capacity(cand.rows());
        for row in 0..cand.rows() {
            let summary = keys[&key_of(row)];
            // Every cell is a subset of its row's persons: above them, or
            // beside a row without them, it is no evidence.
            if summary.has && within[row].is_none_or(|n| summary.largest > n) {
                findings.insert(Finding::column(
                    "truth_invalid",
                    &support.spec.name,
                    truth_name,
                ));
            }
            per_row.push(RowCells {
                has: summary.has,
                small: summary.small.is_some(),
                cell: summary.small.filter(|_| nameable).and_then(|s| {
                    shared
                        .entry(s)
                        .or_insert_with(|| match &names[s] {
                            Cell::Text(name) => Some(Arc::from(name.as_str())),
                            _ => None,
                        })
                        .clone()
                }),
            });
        }
        out[at] = Some(per_row);
    }
    let named: HashSet<&str> = schema
        .files
        .iter()
        .filter_map(|f| f.cells.as_ref().map(|c| c.file.as_str()))
        .collect();
    for support in candidates
        .iter()
        .filter(|c| named.contains(c.spec.name.as_str()))
    {
        let hit = matched.get(support.spec.name.as_str());
        support_rules(schema, candidates, support, hit, &mut findings);
    }
    let mut findings: Vec<Finding> = findings.into_iter().collect();
    findings.sort_by(|a, b| (&a.file, &a.column, a.rule).cmp(&(&b.file, &b.column, b.rule)));
    (out, findings)
}

/// The support file's own rules: no null cell truth, no two rows with the same
/// dimensions and `cell`, and, once every file naming it decoded, no row that
/// matched none of theirs.
fn support_rules(
    schema: &Schema,
    candidates: &[Candidate],
    support: &Candidate,
    matched: Option<&Vec<bool>>,
    findings: &mut HashSet<Finding>,
) {
    let name = support.spec.name.as_str();
    // An orphan is told only once every file naming it decoded.
    let naming_decoded = schema
        .files
        .iter()
        .filter(|f| f.cells.as_ref().is_some_and(|c| c.file == name))
        .all(|f| candidates.iter().any(|c| c.spec.name == f.name));
    let orphan = naming_decoded && matched.is_none_or(|m| m.iter().any(|hit| !hit));
    let (_, truth_name, _) = support_shape(&support.spec);
    if integers(support.array(truth_name))
        .iter()
        .any(Option::is_none)
    {
        findings.insert(Finding::column("design_invalid", name, truth_name));
    }
    let keys: Vec<Vec<Cell>> = support
        .spec
        .columns
        .iter()
        .filter(|c| c.role == Role::Dimension)
        .map(|c| cells(support.array(&c.name)).expect("a dimension"))
        .collect();
    let mut seen = HashSet::new();
    let duplicate =
        (0..support.rows()).any(|s| !seen.insert(keys.iter().map(|k| &k[s]).collect::<Vec<_>>()));
    if duplicate || (orphan && support.rows() > 0) {
        findings.insert(Finding::column("design_invalid", name, CELL));
    }
}
