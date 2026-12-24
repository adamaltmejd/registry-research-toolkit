//! The register ledger (`ids.toml`) and the assignment of public ids.

use std::collections::{BTreeMap, BTreeSet};

use reg_core::fold_identity;
use serde::Deserialize;

use crate::{Report, ResolvedOccurrence, ResolvedTable, Variable, slugify};

/// A register's `ids.toml`: public ids of its tables and variables. An anchor is
/// `<table>: <spelling>`, or a bare spelling for the implicit table, matched by fold.
/// Where several source keys share the spelling in that table, `# <source key>` names
/// one and `@ <day>` one day (`<table>: <spelling> # <key> @ <day>`).
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ledger {
    /// The register's public name, the segment after its provider in every id; absent,
    /// its handle.
    pub public: Option<String>,
    #[serde(default)]
    pub tables: BTreeMap<String, String>,
    #[serde(default)]
    pub variables: BTreeMap<String, Vec<String>>,
    /// Retired table and variable slugs in the register's public namespace, supplied
    /// by the builder from `curation/retired.toml`.
    #[serde(skip)]
    pub retired: BTreeSet<String>,
}

impl Ledger {
    /// The register's public name: `public`, else its handle.
    #[must_use]
    pub fn public_name<'a>(&'a self, register: &'a str) -> &'a str {
        self.public.as_deref().unwrap_or(register)
    }

    /// The public slug of the table `handle`: the implicit table (`""`) takes the
    /// register's public name.
    pub(crate) fn handle_slug(&self, handle: &str, register: &str) -> String {
        if handle.is_empty() {
            self.public_name(register).to_owned()
        } else {
            self.table_slug(handle)
        }
    }

    /// A named table's public slug: its `tables` entry, else its slugified handle.
    #[must_use]
    pub fn table_slug(&self, handle: &str) -> String {
        self.tables
            .get(handle)
            .cloned()
            .unwrap_or_else(|| slugify(handle))
    }
}

/// A ledger anchor, parsed: table, folded spelling, source key and day.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Anchor<'a> {
    table: &'a str,
    spelling: String,
    key: Option<&'a str>,
    day: Option<&'a str>,
}

impl<'a> Anchor<'a> {
    /// `None` when its `@` part is not a day.
    fn parse(text: &'a str) -> Option<Self> {
        let (rest, day) = match text.rsplit_once(" @ ") {
            Some((rest, day)) => {
                let day = day.trim();
                reg_core::iso_day_number(day)?;
                (rest, Some(day))
            }
            None => (text, None),
        };
        let (rest, key) = match rest.rsplit_once(" # ") {
            Some((rest, key)) => (rest, Some(key.trim())),
            None => (rest, None),
        };
        let (table, spelling) = rest.rsplit_once(": ").unwrap_or(("", rest));
        Some(Self {
            table: table.trim(),
            spelling: fold_identity(spelling.trim()),
            key,
            day,
        })
    }
}

/// Ledger ids to the occurrence indices their anchors reach. Matching and anchor
/// validation are shared by inherited identity and final id assignment.
pub(crate) fn anchor_targets<'a>(
    resolved: &[ResolvedOccurrence],
    tables: &[ResolvedTable],
    ledger: &'a Ledger,
) -> Result<BTreeMap<&'a str, BTreeSet<usize>>, String> {
    // Anchors match the folded spellings of each table's placed columns; a keyed anchor
    // only that source key's variables, a dated one only those placed there that day.
    // A spelling's source keys count every occurrence, placed or not.
    let mut by_anchor: BTreeMap<(&str, String), Vec<_>> = BTreeMap::new();
    let mut keys: BTreeMap<(&str, String), BTreeSet<&str>> = BTreeMap::new();
    for (i, r) in resolved
        .iter()
        .enumerate()
        .filter(|(_, r)| !r.occurrence.column.is_empty())
    {
        let at = (
            tables[r.table].table.table.as_str(),
            fold_identity(&r.occurrence.column),
        );
        keys.entry(at.clone())
            .or_default()
            .insert(r.occurrence.source_key.as_str());
        if r.variable.is_some() {
            by_anchor.entry(at).or_default().push((
                i,
                r.period.as_ref(),
                r.occurrence.source_key.as_str(),
            ));
        }
    }
    // Two ids on one anchor would leave the id to key order: refused, as is a key where
    // the spelling has only one.
    let mut anchored: BTreeMap<Anchor, &str> = BTreeMap::new();
    let mut result = BTreeMap::new();
    for (id, anchors) in &ledger.variables {
        let mut targets = BTreeSet::new();
        for text in anchors {
            let anchor = Anchor::parse(text)
                .ok_or_else(|| format!("ledger id {id:?}: anchor {text:?} names no day"))?;
            let (key, day) = (anchor.key, anchor.day);
            let at = (anchor.table, anchor.spelling.clone());
            let placed = by_anchor.get(&at).map_or(&[][..], Vec::as_slice);
            let shared = keys.get(&at).is_some_and(|k| k.len() > 1);
            if let Some(other) = anchored.insert(anchor, id) {
                return Err(format!(
                    "ledger-anchor-shared: ledger ids {other:?} and {id:?} both anchor {text:?}"
                ));
            }
            if key.is_some() && !shared {
                return Err(format!(
                    "ledger-anchor-key-unneeded: ledger id {id:?}: anchor {text:?} names a source key where one key has the spelling"
                ));
            }
            targets.extend(
                placed
                    .iter()
                    .filter(|&&(_, period, k)| {
                        key.is_none_or(|key| key == k)
                            && day.is_none_or(|d| {
                                period.is_some_and(|p| p.0.as_str() <= d && d <= p.1.as_str())
                            })
                    })
                    .map(|&(v, _, _)| v),
            );
        }
        result.insert(id.as_str(), targets);
    }
    Ok(result)
}

/// Ledger ids onto variables by anchor; proposed ids for the rest.
pub(crate) fn assign_ids(
    variables: &mut [Variable],
    resolved: &[ResolvedOccurrence],
    tables: &[ResolvedTable],
    ledger: &Ledger,
    report: &mut Report,
) -> Result<(), String> {
    // Tables and variables share the register's namespace, and a ledger id stays
    // reserved even where it anchors nothing.
    let table_ids: BTreeSet<String> = tables.iter().filter_map(|t| t.slug.clone()).collect();
    for id in table_ids.iter().chain(ledger.variables.keys()) {
        if !reg_core::is_slug(id) {
            return Err(format!("id {id:?} is not a slug"));
        }
    }
    let mut taken = table_ids.clone();
    for id in ledger.variables.keys() {
        if !taken.insert(id.clone()) {
            return Err(format!("ledger id {id:?} is also a table id"));
        }
    }
    taken.extend(ledger.retired.iter().cloned());
    for (id, occurrences) in anchor_targets(resolved, tables, ledger)? {
        let targets: BTreeSet<_> = occurrences
            .into_iter()
            .filter_map(|i| resolved[i].variable)
            .collect();
        if variables
            .iter()
            .any(|variable| variable.pinned && variable.slug == id)
        {
            continue;
        }
        if targets.len() > 1 {
            report.split_ids.push(id.to_owned());
        }
        let Some(&target) = targets.iter().find(|&&v| !variables[v].pinned) else {
            if targets.is_empty() {
                report.unplaced_ids.push(id.to_owned());
            } else {
                report.merged_ids.push(id.to_owned());
            }
            continue;
        };
        id.clone_into(&mut variables[target].slug);
        variables[target].pinned = true;
    }
    for v in variables.iter_mut().filter(|v| !v.pinned) {
        let base = slugify(&v.fold);
        let mut slug = base.clone();
        let mut n = 2;
        while taken.contains(&slug) || !reg_core::is_slug(&slug) {
            slug = format!("{base}-{n}");
            n += 1;
        }
        report.unminted.push(slug.clone());
        taken.insert(slug.clone());
        v.slug = slug;
    }
    Ok(())
}
