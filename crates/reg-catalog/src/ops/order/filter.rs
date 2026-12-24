//! The order check of a binding's code filter (crates/DESIGN.md, "Row filters by code"):
//! the variable must be coded and not an identifier, its type must hold the entries, and
//! each entry must name a code of the value sets and classifications its served pieces
//! carry, in either spelling where a classification writes it with a mark. An entry whose
//! other spelling the filter leaves out is warned of; a variable stated `undotted` has one
//! spelling, and a dotted entry is refused. The structural layer has already checked the
//! filter's shape.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use reg_core::IssueLevel;
use reg_core::manifest::CodeFilter;
use reg_core::project::CatalogBinding;
use rusqlite::Connection;

use super::Issue;
use super::window::Coding;
use crate::Error;

/// What a classification writes inside a code and a delivery may leave out: ICD-10's dot
/// and ICD-8's comma.
const MARKS: [char; 2] = ['.', ','];

/// The findings of `binding`'s filter over `coding`, the facts of every piece it is
/// served from (successor hops included). None without a filter or a served piece.
pub(super) fn check(
    conn: &Connection,
    composed: bool,
    (source, s, b): (&str, usize, usize),
    binding: &CatalogBinding,
    coding: &[Coding],
) -> Result<Vec<Issue>, Error> {
    let Some(filter) = &binding.filter else {
        return Ok(Vec::new());
    };
    if coding.is_empty() {
        return Ok(Vec::new());
    }
    let base = format!("/sources/{s}/bindings/{b}/filter");
    let issue = |level, code: &str, path: String, message: String| Issue {
        source: Some(source.to_owned()),
        variable: Some(binding.variable.clone()),
        ..Issue::new(level, code, path, message)
    };
    let variable = &binding.variable;
    if coding.iter().any(|c| c.coded == "no" || c.identifier) {
        return Ok(vec![issue(
            IssueLevel::Error,
            "filter_variable_not_coded",
            base,
            format!(
                "{variable} is not a coded variable, so its rows cannot be selected by code. \
                 Remove the filter."
            ),
        )]);
    }
    let types: BTreeSet<&str> = coding.iter().filter_map(|c| c.dtype.as_deref()).collect();
    if let Some(other) = types.iter().find(|t| !matches!(**t, "text" | "integer")) {
        return Ok(vec![issue(
            IssueLevel::Error,
            "filter_type",
            base,
            format!(
                "{variable} is {other}, and only text and integer variables can be selected \
                 by code. Remove the filter."
            ),
        )]);
    }
    let mut found = Vec::new();
    if types.contains("integer") {
        if !filter.prefixes.is_empty() {
            found.push(issue(
                IssueLevel::Error,
                "filter_type",
                format!("{base}/prefixes"),
                format!(
                    "{variable} is an integer, which is selected by exact codes only. \
                     List the codes instead of prefixes."
                ),
            ));
        }
        for (k, code) in filter.codes.iter().enumerate() {
            if !CodeFilter::integer_code(code) {
                found.push(issue(
                    IssueLevel::Error,
                    "filter_type",
                    format!("{base}/codes/{k}"),
                    format!("{variable} is an integer, and {code:?} is not a whole number of at most 18 digits."),
                ));
            }
        }
    }
    let (mut listed, mut classified) = known(conn, composed, coding)?;
    // Refused only where every served piece says so: a successor may not.
    let undotted = coding.iter().all(|c| c.undotted);
    if undotted {
        for codes in [&mut listed, &mut classified] {
            *codes = codes.iter().map(|c| c.replace('.', "")).collect();
        }
    }
    if listed.is_empty() {
        found.push(issue(
            IssueLevel::Warning,
            "filter_codes_unchecked",
            base.clone(),
            format!(
                "{variable} has no documented code list here, so the filter's codes are \
                 passed on unchecked."
            ),
        ));
    }
    // An integer column holds numbers, which have one spelling.
    found.extend(entries(
        &Lists::new(filter, &listed, &classified),
        variable,
        &base,
        !types.contains("integer"),
        undotted,
        issue,
    ));
    Ok(found)
}

/// The findings of each entry: dotted where the variable is written without dots, unknown
/// to the lists, or with another spelling the filter leaves out, which only `text` has.
fn entries(
    lists: &Lists,
    variable: &str,
    base: &str,
    text: bool,
    undotted: bool,
    issue: impl Fn(IssueLevel, &str, String, String) -> Issue,
) -> Vec<Issue> {
    let mut found = Vec::new();
    let dotted = |entry: &str, path: &str| {
        (undotted && entry.contains('.')).then(|| {
            issue(
                IssueLevel::Error,
                "filter_code_spelling",
                path.to_owned(),
                format!(
                    "{variable} is written without dots: write {:?}, not {entry:?}.",
                    entry.replace('.', "")
                ),
            )
        })
    };
    for (k, code) in lists.filter.codes.iter().enumerate() {
        let path = format!("{base}/codes/{k}");
        if let Some(refusal) = dotted(code, &path) {
            found.push(refusal);
            continue;
        }
        match lists.code(code) {
            Err(Unlisted) => found.push(issue(
                IssueLevel::Error,
                "filter_code_unknown",
                path,
                format!(
                    "{code:?} is not a code of {variable} in the requested period. Check the \
                     codes with the values tool."
                ),
            )),
            Ok(Some(other)) if text => found.push(issue(
                IssueLevel::Warning,
                "filter_spelling_unstated",
                path,
                unstated(variable, code, &other, false),
            )),
            Ok(_) => {}
        }
    }
    for (k, prefix) in lists.filter.prefixes.iter().enumerate() {
        let path = format!("{base}/prefixes/{k}");
        if let Some(refusal) = dotted(prefix, &path) {
            found.push(refusal);
            continue;
        }
        match lists.prefix(prefix) {
            Err(Unlisted) => found.push(issue(
                IssueLevel::Error,
                "filter_prefix_unknown",
                path,
                format!(
                    "No code of {variable} in the requested period starts with {prefix:?}. \
                     Check the codes with the values tool."
                ),
            )),
            Ok(Some(other)) if text => found.push(issue(
                IssueLevel::Warning,
                "filter_spelling_unstated",
                path,
                unstated(variable, prefix, &other, true),
            )),
            Ok(_) => {}
        }
    }
    found
}

/// The message of an entry whose other spelling `other` the filter leaves out.
fn unstated(variable: &str, entry: &str, other: &str, is_prefix: bool) -> String {
    // A mark that only ends a prefix: without it, the prefix selects both.
    let remedy = if is_prefix && entry.starts_with(other) {
        format!("Write {other:?}, which selects both.")
    } else {
        format!("{entry:?} does not select {other:?}. List both.")
    };
    format!(
        "Whether the delivery writes the codes of {variable} with punctuation is not stated, \
         and the filter matches exactly. {remedy}"
    )
}

/// An entry that names no listed code in either spelling.
struct Unlisted;

/// What a filter's entries are checked against. Empty lists check nothing.
struct Lists<'a> {
    filter: &'a reg_core::project::CodeFilter,
    /// What the runner keeps of a text value; the check knows no physical column.
    selects: CodeFilter,
    listed: &'a BTreeSet<String>,
    classified: &'a BTreeSet<String>,
    /// The classification codes written with a mark, by how they read without one.
    marked: BTreeMap<String, Vec<&'a str>>,
}

impl<'a> Lists<'a> {
    fn new(
        filter: &'a reg_core::project::CodeFilter,
        listed: &'a BTreeSet<String>,
        classified: &'a BTreeSet<String>,
    ) -> Self {
        let mut marked: BTreeMap<String, Vec<&str>> = BTreeMap::new();
        for code in classified.iter().filter(|c| c.contains(MARKS)) {
            marked
                .entry(code.replace(MARKS, ""))
                .or_default()
                .push(code);
        }
        Self {
            filter,
            selects: CodeFilter::new(
                "",
                filter.codes.iter().map(String::as_str),
                filter.prefixes.iter().map(String::as_str),
            ),
            listed,
            classified,
            marked,
        }
    }

    /// The other spelling of the exact code `code` when the filter does not select it.
    fn code(&self, code: &str) -> Result<Option<String>, Unlisted> {
        let listed = self.listed.contains(code);
        if !self.listed.is_empty() && !listed && !self.marked.contains_key(code) {
            return Err(Unlisted);
        }
        Ok(if code.contains(MARKS) {
            // On a value set alone, a mark is part of the code.
            (self.listed.is_empty() || self.classified.contains(code))
                .then(|| code.replace(MARKS, ""))
                .filter(|o| !o.is_empty() && !self.selects.admits(o, false))
        } else {
            self.marked
                .get(code)
                .into_iter()
                .flatten()
                .find(|c| !self.selects.admits(c, false))
                .map(|&c| c.to_owned())
        })
    }

    /// Whether a prefix of the filter covers the longer codes `spelling` starts; an exact
    /// code does not.
    fn covers(&self, spelling: &str) -> bool {
        self.filter
            .prefixes
            .iter()
            .any(|p| spelling.starts_with(p.as_str()))
    }

    /// A spelling of `prefix`, or of a code it names, that the filter does not select.
    fn prefix(&self, prefix: &str) -> Result<Option<String>, Unlisted> {
        // The classification codes `prefix` names when their marks are left out.
        let mut unmarked = self
            .marked
            .range::<str, _>((Bound::Included(prefix), Bound::Unbounded))
            .take_while(|(read, _)| read.starts_with(prefix))
            .flat_map(|(_, codes)| codes.iter().copied())
            .peekable();
        if !self.listed.is_empty() && !starts_some(self.listed, prefix) && unmarked.peek().is_none()
        {
            return Err(Unlisted);
        }
        if prefix.contains(MARKS) {
            let other = prefix.replace(MARKS, "");
            let coded = self.listed.is_empty() || starts_some(self.classified, prefix);
            return Ok((coded && !other.is_empty() && !self.covers(&other)).then_some(other));
        }
        Ok(unmarked
            .filter(|c| !c.starts_with(prefix))
            .map(|c| leading(c, prefix.len()))
            .find(|spelling| !self.covers(spelling)))
    }
}

/// The start of `code` that holds `n` characters besides its marks.
fn leading(code: &str, n: usize) -> String {
    let mut left = n;
    code.chars()
        .take_while(|c| {
            let take = left > 0;
            if !MARKS.contains(c) {
                left = left.saturating_sub(1);
            }
            take
        })
        .collect()
}

/// Whether a code starts with `prefix`: the first code at or after it does, if any does.
fn starts_some(codes: &BTreeSet<String>, prefix: &str) -> bool {
    codes
        .range::<str, _>((Bound::Included(prefix), Bound::Unbounded))
        .next()
        .is_some_and(|c| c.starts_with(prefix))
}

/// Every code of the pieces' value sets and class versions, and those of the class
/// versions alone, read by public identity (hash, class version id) in the base and, in the
/// composed view, the holdings database.
fn known(
    conn: &Connection,
    composed: bool,
    coding: &[Coding],
) -> Result<(BTreeSet<String>, BTreeSet<String>), Error> {
    let hashes: BTreeSet<&str> = coding
        .iter()
        .filter_map(|c| c.valueset.as_deref())
        .collect();
    let versions: BTreeSet<&str> = coding
        .iter()
        .filter_map(|c| c.class_version.as_deref())
        .collect();
    let dbs: &[&str] = if composed {
        &["main", "held"]
    } else {
        &["main"]
    };
    let mut listed = BTreeSet::new();
    let mut classified = BTreeSet::new();
    for db in dbs {
        for (keys, codes, sql) in [
            (
                &hashes,
                &mut listed,
                format!(
                    "SELECT t.body FROM {db}.valueset v JOIN {db}.vs_item i ON i.valueset_id = v.id \
                     JOIN {db}.text t ON t.id = i.code_text WHERE v.hash = ?1"
                ),
            ),
            (
                &versions,
                &mut classified,
                format!(
                    "SELECT t.body FROM {db}.class_version cv \
                     JOIN {db}.vs_item i ON i.valueset_id = cv.valueset_id \
                     JOIN {db}.text t ON t.id = i.code_text WHERE cv.pid = ?1"
                ),
            ),
        ] {
            let mut stmt = conn.prepare(&sql)?;
            for key in keys {
                for code in stmt.query_map([key], |row| row.get::<_, String>(0))? {
                    codes.insert(code?);
                }
            }
        }
    }
    listed.extend(classified.iter().cloned());
    Ok((listed, classified))
}
