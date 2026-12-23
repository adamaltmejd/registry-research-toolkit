//! Integer-coded text and decimals publish as integer (crates/DESIGN.md, "Integer
//! codes"; maintainer 2026-11-04, #2071).
//!
//! A segment whose every covering occurrence is reader text (`char`), or every one
//! `decimal`, with a documented code list of plain integers is an integer column. A
//! decimal column can hold amounts beside its codes, so it has more conditions.
//! Curated > rule > source: a `set` may state a type only under its published name, so an
//! override to text is `text`, which this rule never reads; an override to `decimal` is
//! told from the source's by its claim. Provenance records each change as rule
//! `integer-codes`.

use std::collections::{BTreeMap, BTreeSet};

use reg_core::next_iso_day;
use reg_frame::{ValueSet, widest_dtype};

use crate::provenance::Claim;
use crate::{
    OccurrenceIdentity, ResolvedOccurrence, Segment, Variable, agreed_encoding, fold_identity,
    same_form, segment_encodings, share_rows,
};

/// `0`, `7`, `-12`: no sign without digits, no leading zero, no `-0`. A zero-padded or
/// alphanumeric code keeps the column text; so does a decimal point or a comma.
fn integer_code(code: &str) -> bool {
    let digits = code.trim_prefix('-');
    !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && (digits == "0" || !digits.starts_with('0'))
        && code != "-0"
}

/// A code that by convention stands for a missing or special answer: negative, all 7s or
/// all 8s, or 9s that may end in 5–8 (9, 95, 99, 998, 9999). Of an integer code.
fn special_code(code: &str) -> bool {
    let (head, last) = code.split_at(code.len() - 1);
    code.starts_with('-')
        || code.bytes().all(|b| b == b'7')
        || code.bytes().all(|b| b == b'8')
        || (head.bytes().all(|b| b == b'9') && (last == "9" || (!head.is_empty() && last >= "5")))
}

/// Whether the list alone shows that a decimal column holds its codes: at least two that
/// are neither special nor declared sentinels (`set sentinels`). A list of missing answers,
/// or of one bound or zero, annotates amounts.
fn names_categories(set: &ValueSet, sentinels: Option<&BTreeSet<String>>) -> bool {
    set.items
        .iter()
        .filter(|item| {
            !special_code(&item.code) && !sentinels.is_some_and(|s| s.contains(&item.code))
        })
        .nth(1)
        .is_some()
}

/// Every covering occurrence must qualify, so the rule never splits a segment into text
/// and integer years (G3). A decimal column (a variable's spelling in one table) converts
/// only when all its decimal segments qualify: a delivery without such a list may hold
/// real amounts. So may another variable's, under that name in that table on the same
/// days: it is the same physical column. A segment kept decimal for either reason keeps
/// its neighbours in the same way ([`keep_decimal`]). Identifiers stay text: a code list never covers
/// every unit id (G2). Being a row key does not matter: a keyed period column (År, Månad) is integer like
/// any other. A classification governs its own codes. Sentinels are not
/// removed: a non-integer sentinel keeps the column text (stricter than N1 was, and no
/// 0.75.0 N1 review had one).
pub(crate) fn apply(
    variables: &mut [Variable],
    resolved: &mut [ResolvedOccurrence],
    valuesets: &BTreeMap<&str, &ValueSet>,
    claims: &[Claim],
    sentinels: &BTreeMap<String, BTreeSet<String>>,
) {
    let typed: BTreeSet<_> = claims
        .iter()
        .filter(|c| c.change.pins_type)
        .filter_map(|c| Some((&c.change.locator, c.change.identity.as_ref()?)))
        .collect();
    let pinned = |r: &ResolvedOccurrence| {
        let source = &r.occurrence;
        let identity = OccurrenceIdentity::new(source, r.source_period());
        std::iter::once(&source.locator)
            .chain(&source.also)
            .any(|at| typed.contains(&(at, &identity)))
    };
    let mut candidates = Vec::new();
    // The decimal segments that do not qualify.
    let mut amounts = Vec::new();
    let mut flipped = BTreeSet::new();
    let mut covering = BTreeMap::<(usize, usize), Vec<usize>>::new();
    for (i, r) in resolved.iter().enumerate() {
        if let (Some(v), Some(s)) = (r.variable, r.segment) {
            covering.entry((v, s)).or_default().push(i);
        }
    }
    for ((v, s), members) in covering {
        let segment = &variables[v].segments[s];
        let Some(dtype @ ("char" | "decimal")) = segment.dtype.as_deref() else {
            continue;
        };
        let decimal = dtype == "decimal";
        let qualifies = segment.identifier != Some(true)
            && segment.classification.is_none()
            && members.iter().all(|&i| {
                let o = &resolved[i].occurrence;
                o.dtype.as_deref() == Some(dtype)
                    && o.coded != Some(false)
                    && o.classification.is_none()
                    && o.identifier != Some(true)
                    && !(decimal && pinned(&resolved[i]))
                    && o.valueset.as_deref().is_some_and(|hash| {
                        valuesets.get(hash).is_some_and(|set| {
                            !set.items.is_empty()
                                && set.items.iter().all(|item| integer_code(&item.code))
                                && (!decimal || names_categories(set, sentinels.get(hash)))
                        })
                    })
            });
        if qualifies {
            candidates.push((v, s, members, decimal));
        } else if decimal {
            amounts.push((v, s));
        }
    }
    keep_decimal(variables, &mut candidates, amounts);
    for (v, s, members, _) in candidates {
        variables[v].segments[s].dtype = Some("integer".to_owned());
        flipped.insert((v, s));
        for &i in &members {
            let o = &mut resolved[i];
            o.stated_dtype = o.occurrence.dtype.replace("integer".to_owned());
        }
        let segment = &mut variables[v].segments[s];
        let encodings = segment_encodings(resolved, &members, Some("integer"), segment.length);
        segment.date_encoding = agreed_encoding(&encodings);
    }
    rejoin(variables, resolved, &flipped);
}

/// Drop from `candidates` every decimal segment that shares a physical column (one name in
/// one table) with one of `kept`, as the same variable's or on days of its rows, and so on
/// from each dropped one: no column is left decimal on some of those days and integer on
/// others.
fn keep_decimal(
    variables: &[Variable],
    candidates: &mut Vec<(usize, usize, Vec<usize>, bool)>,
    mut kept: Vec<(usize, usize)>,
) {
    let physical = |s: &Segment| (s.table, fold_identity(&s.spelling));
    let mut open = BTreeMap::<_, Vec<(usize, usize)>>::new();
    for &(v, s, _, decimal) in candidates.iter() {
        if decimal {
            let column = physical(&variables[v].segments[s]);
            open.entry(column).or_default().push((v, s));
        }
    }
    let mut dropped = BTreeSet::new();
    while let Some((v, s)) = kept.pop() {
        let segment = &variables[v].segments[s];
        let Some(others) = open.get_mut(&physical(segment)) else {
            continue;
        };
        others.retain(|&(other, at)| {
            let shares = other == v || share_rows(segment, &variables[other].segments[at]);
            if shares {
                dropped.insert((other, at));
                kept.push((other, at));
            }
            !shares
        });
    }
    candidates.retain(|&(v, s, _, _)| !dropped.contains(&(v, s)));
}

/// A converted segment can now match its integer neighbour, which segment building kept
/// apart only for the type: join them as segment building joins adjacent runs of one
/// form, and point the occurrences at the joined segment. Only a pair with a converted
/// member joins; any other boundary was drawn for another reason.
fn rejoin(
    variables: &mut [Variable],
    resolved: &mut [ResolvedOccurrence],
    flipped: &BTreeSet<(usize, usize)>,
) {
    for v in flipped.iter().map(|&(v, _)| v).collect::<BTreeSet<_>>() {
        let old = std::mem::take(&mut variables[v].segments);
        let mut index = Vec::with_capacity(old.len());
        let mut kept: Vec<(Segment, bool)> = Vec::new();
        for (s, segment) in old.into_iter().enumerate() {
            let converted = flipped.contains(&(v, s));
            match kept.last_mut() {
                Some((prev, prev_converted))
                    if (converted || *prev_converted)
                        && prev.table == segment.table
                        && next_iso_day(&prev.period.1) == segment.period.0
                        && same_form(prev, &segment) =>
                {
                    prev.period.1 = segment.period.1;
                    prev.spelling = segment.spelling;
                    prev.dtype = widest_dtype(
                        prev.dtype
                            .as_deref()
                            .into_iter()
                            .chain(segment.dtype.as_deref()),
                    )
                    .map(str::to_owned);
                    prev.length = prev.length.max(segment.length);
                    *prev_converted = converted;
                }
                _ => kept.push((segment, converted)),
            }
            index.push(kept.len() - 1);
        }
        variables[v].segments = kept.into_iter().map(|(segment, _)| segment).collect();
        for r in resolved.iter_mut().filter(|r| r.variable == Some(v)) {
            if let Some(s) = r.segment {
                r.segment = Some(index[s]);
            }
        }
    }
}
