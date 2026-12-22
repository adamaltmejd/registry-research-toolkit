//! The rule `values` applies to several value sets at once, for display (maintainer,
//! 2026-12-22): which lists are versions of one another, their merged (code, label) rows,
//! and runs of numbers read as one row. It is by content, never by name, and it changes
//! no identity: grouping variables stays curated.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};

use serde::Serialize;
use utoipa::ToSchema;

/// Lists that are versions of one another, as indices into `lists`, each family's in
/// order and the families by their first list. Two lists belong together when more than
/// half of each one's pairs are in the other, and families join over chains of such
/// lists. Each list is its sorted, distinct pair keys; a `None` list (a hierarchical
/// set, which is browsed by level) stays alone.
pub(super) fn families(lists: &[Option<Vec<u64>>]) -> Vec<Vec<usize>> {
    let mut root: Vec<usize> = (0..lists.len()).collect();
    for (a, first) in lists.iter().enumerate() {
        let Some(first) = first else { continue };
        for (b, second) in lists.iter().enumerate().skip(a + 1) {
            let Some(second) = second else { continue };
            // More than half of the longer list cannot be in a list that is no longer
            // than that half.
            let half = first.len().max(second.len()) / 2;
            if first.len().min(second.len()) > half
                && find(&mut root, a) != find(&mut root, b)
                && shared(first, second) > half
            {
                let (a, b) = (find(&mut root, a), find(&mut root, b));
                root[b] = a;
            }
        }
    }
    let mut families: Vec<Vec<usize>> = Vec::new();
    let mut at = HashMap::new();
    for list in 0..lists.len() {
        let family = *at.entry(find(&mut root, list)).or_insert_with(|| {
            families.push(Vec::new());
            families.len() - 1
        });
        families[family].push(list);
    }
    families
}

fn find(root: &mut [usize], mut list: usize) -> usize {
    while root[list] != list {
        root[list] = root[root[list]];
        list = root[list];
    }
    list
}

/// The keys two sorted lists share.
fn shared(first: &[u64], second: &[u64]) -> usize {
    let (mut i, mut j, mut n) = (0, 0, 0);
    while i < first.len() && j < second.len() {
        match first[i].cmp(&second[j]) {
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
            Ordering::Equal => (i, j, n) = (i + 1, j + 1, n + 1),
        }
    }
    n
}

/// A row of a family's merged table: one (code, label) pair, or a run of numbers.
#[derive(Clone, Serialize, ToSchema)]
pub struct FamilyRow {
    /// May be `""`: a real code. On a run, its first code.
    pub(super) code: String,
    /// The label of `code`.
    #[schema(required = true)]
    pub(super) label: Option<String>,
    /// Whether any list holding the row marks it a special code.
    pub(super) sentinel: bool,
    /// The lists that hold the row, as indices into the family's `value_sets`.
    pub(super) value_sets: Vec<usize>,
    /// Present when the row stands for a run: five or more consecutive whole numbers,
    /// held by the same lists, each labelled with nothing but its number and, on all of
    /// them or none, one same word in any case. The same number written with leading zeros is part of
    /// the run when its label is the same.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub(super) run: Option<CodeRun>,
}

#[derive(Clone, Serialize, ToSchema)]
pub struct CodeRun {
    /// The run's last number, in its shortest spelling.
    last: String,
    /// The word after the number in every label (`poäng`), in lower case; `""` when the
    /// labels are the numbers alone.
    unit: String,
    /// Every code the row stands for, by length and then number.
    codes: Vec<CodeSpan>,
}

/// Every whole number from `first` to `last`, each written with as many digits as they
/// are: `00` to `99` is `00`, `01`, … `99`.
#[derive(Clone, Serialize, ToSchema)]
pub struct CodeSpan {
    first: String,
    last: String,
}

/// The fewest numbers that read as a run.
const RUN: usize = 5;

/// The order of a merged table: codes number-aware, one code's rows by their first list
/// and then label.
pub(super) fn in_order(a: &FamilyRow, b: &FamilyRow) -> Ordering {
    reg_core::natural_cmp(&a.code, &b.code)
        .then_with(|| a.value_sets.cmp(&b.value_sets))
        .then_with(|| a.label.cmp(&b.label))
}

/// The number a row's code is and the word its label adds to it, where the label says
/// nothing else.
fn numbered(row: &FamilyRow) -> Option<(u64, &str)> {
    let digits = |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
    if row.sentinel || !digits(&row.code) {
        return None;
    }
    let number: u64 = row.code.parse().ok()?;
    let mut words = row.label.as_deref()?.split_whitespace();
    let stated = words.next()?;
    let unit = words.next().unwrap_or_default();
    (digits(stated)
        && stated.parse() == Ok(number)
        && unit.chars().all(char::is_alphabetic)
        && words.next().is_none())
    .then_some((number, unit))
}

/// The rows that can join one run, by number: one word, one set of lists.
type Chains<'r> = BTreeMap<(String, &'r [usize]), BTreeMap<u64, Vec<usize>>>;

/// `rows`, in order, with each run of numbers as one row at its first number's place.
pub(super) fn collapse(rows: Vec<FamilyRow>) -> Vec<FamilyRow> {
    let mut chains = Chains::new();
    for (at, row) in rows.iter().enumerate() {
        if let Some((number, unit)) = numbered(row) {
            let unit = reg_core::fold_identity(unit);
            let chain = chains.entry((unit, &row.value_sets)).or_default();
            chain.entry(number).or_default().push(at);
        }
    }
    let mut runs: HashMap<usize, FamilyRow> = HashMap::new();
    let mut within: HashSet<usize> = HashSet::new();
    for ((unit, _), numbers) in chains {
        // A number written two ways with two labels stays as its rows.
        let numbers: Vec<(u64, Vec<usize>)> = numbers
            .into_iter()
            .filter(|(_, at)| at.iter().all(|&i| rows[i].label == rows[at[0]].label))
            .collect();
        for run in numbers.chunk_by(|a, b| a.0 + 1 == b.0) {
            if run.len() < RUN {
                continue;
            }
            let shortest = |at: &[usize]| {
                *at.iter()
                    .min_by_key(|&&i| (rows[i].code.len(), &rows[i].code))
                    .expect("a number has a row")
            };
            let first = shortest(&run[0].1);
            let last = rows[shortest(&run[run.len() - 1].1)].code.clone();
            let mut codes: Vec<(usize, u64, &str)> = run
                .iter()
                .flat_map(|(number, at)| {
                    at.iter()
                        .map(|&i| (rows[i].code.len(), *number, rows[i].code.as_str()))
                })
                .collect();
            codes.sort_unstable();
            let spans = codes
                .chunk_by(|a, b| a.0 == b.0 && a.1 + 1 == b.1)
                .map(|span| CodeSpan {
                    first: span[0].2.to_owned(),
                    last: span[span.len() - 1].2.to_owned(),
                })
                .collect();
            within.extend(run.iter().flat_map(|(_, at)| at.iter().copied()));
            runs.insert(
                first,
                FamilyRow {
                    run: Some(CodeRun {
                        last,
                        unit: unit.clone(),
                        codes: spans,
                    }),
                    ..rows[first].clone()
                },
            );
        }
    }
    rows.into_iter()
        .enumerate()
        .filter_map(|(at, row)| {
            runs.remove(&at)
                .or_else(|| (!within.contains(&at)).then_some(row))
        })
        .collect()
}
