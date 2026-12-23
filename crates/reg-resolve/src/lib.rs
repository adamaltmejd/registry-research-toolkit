//! `reg-resolve`: one register's source frame plus its curation becomes a resolved
//! register (`crates/DESIGN.md`, "The catalog builder"). A pure function: it sees one
//! register's records and ledger, never another register's, and reads nothing else.
//!
//! Table moves and assertions prepare its input frame. Explicit variable assignments
//! enter the identity step; field overrides enter as the curated frame.
//!
//! - **Periods.** An occurrence of a release takes the release's period; an unplaced
//!   release leaves its occurrences unplaced. Otherwise an occurrence's unstated bound is
//!   its table's stated bound, else the register's, else open. A table with a stated
//!   bound clamps its occurrences to it (T1). A table with no stated bound and no dated
//!   occurrence is timeless.
//! - **Editions (T2).** Among a table's releases of one period and qualifier, the
//!   primary is final, then unstated, then preliminary; two of the best edition are a
//!   collision (F8), and the first by handle stays primary. An occurrence of a
//!   non-primary release whose key the primary also documents is shadowed, whatever its
//!   spelling; a key only a non-primary release documents is used, in a `preliminary`
//!   segment. Editions that disagree on a
//!   key's spellings or type families are F7.
//! - **Identity.** Occurrences with one source key are one variable, unless the key
//!   covers two folded spellings in overlapping periods anywhere in the register, among
//!   used occurrences (after shadowing), other than a pair in two releases of one table
//!   (`Deliveries::apart`): then it splits by spelling. A key documented only without a
//!   column is no variable (F5).
//! - **Owners (F2).** A column several variables claim in one table and window goes to
//!   the one that holds it alone in the neighbouring releases ([`owners`]); with
//!   concurrent releases a run is contested within one release.
//! - **Segments.** Per variable and table, maximal runs of one form. Fields the
//!   variable's own occurrences disagree on are left blank (F2 forms-differ; a family-only
//!   disagreement under one source key and folded spelling is F6). A run another
//!   variable still claims under the same folded spelling in the same release, or with
//!   no release, is ambiguous (F2).
//! - **Gaps (T5).** In a table with releases, the holes in the table's coverage (no
//!   release), and the days inside a variable's hull a release covers without the
//!   variable's column: documented without a column, or not documented.
//! - **Ids.** The ledger maps each public id to anchor occurrences; a variable no
//!   anchor reaches gets a proposed id from its folded spelling.

pub mod curation;
pub mod description_default;
pub mod provenance;

mod f1;
mod gaps;
mod integer_codes;
mod ledger;
mod owners;

use std::collections::{BTreeMap, BTreeSet};

use reg_core::manifest::Encoding;
use reg_core::{
    Form, Interval, SpecialValue, fold_identity, intersect, label_key, merge, next_iso_day,
    prev_iso_day,
};
use reg_frame::{
    Locator, OPEN_END, Occurrence, Record, Register, Release, RowText, Table, ValueSet, bounds,
    dtype_info, widest_dtype,
};
use serde::Serialize;

use gaps::gaps;
pub use ledger::Ledger;
use ledger::assign_ids;

/// The coordinates of one documented occurrence, independent of source location.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct OccurrenceIdentity {
    pub provider: String,
    pub register: String,
    pub table: String,
    pub release: Option<String>,
    pub column: String,
    pub source_key: String,
    pub period: Option<Interval>,
}

impl OccurrenceIdentity {
    #[must_use]
    pub fn new(row: &Occurrence, period: Option<Interval>) -> Self {
        Self {
            provider: row.provider.clone(),
            register: row.register.clone(),
            table: row.table.clone(),
            release: row.release.clone(),
            column: row.column.clone(),
            source_key: row.source_key.clone(),
            period,
        }
    }

    pub(crate) fn from_fields(fields: &BTreeMap<String, serde_json::Value>) -> Option<Self> {
        let text = |key| fields.get(key).and_then(serde_json::Value::as_str);
        (text("kind") == Some("occurrence")).then_some(())?;
        Some(Self {
            provider: text("provider")?.into(),
            register: text("register")?.into(),
            table: text("table")?.into(),
            release: text("release").map(str::to_owned),
            column: text("spelling")?.into(),
            source_key: text("key")?.into(),
            period: serde_json::from_value(fields.get("period")?.clone()).ok()?,
        })
    }
}

/// One occurrence and a holder of its source evidence.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct OccurrenceKey {
    pub identity: OccurrenceIdentity,
    pub locator: Locator,
}

impl OccurrenceKey {
    #[must_use]
    pub fn new(identity: OccurrenceIdentity, locator: &Locator) -> Self {
        Self {
            identity,
            locator: locator.clone(),
        }
    }
}

pub(crate) struct OccurrenceContext<'a> {
    registers: BTreeMap<(&'a str, &'a str), &'a Register>,
    tables: BTreeMap<(&'a str, &'a str, &'a str), &'a Table>,
    releases: BTreeMap<(&'a str, &'a str, &'a str, &'a str), &'a Release>,
}

impl<'a> OccurrenceContext<'a> {
    pub(crate) fn new(records: impl IntoIterator<Item = &'a Record>) -> Self {
        let mut context = Self {
            registers: BTreeMap::new(),
            tables: BTreeMap::new(),
            releases: BTreeMap::new(),
        };
        // Later records replace earlier ones under the same key, as `collect` did.
        for record in records {
            match record {
                Record::Register(r) => {
                    context
                        .registers
                        .insert((r.provider.as_str(), r.register.as_str()), r);
                }
                Record::Table(t) => {
                    context.tables.insert(
                        (t.provider.as_str(), t.register.as_str(), t.table.as_str()),
                        t,
                    );
                }
                Record::Release(r) => {
                    context.releases.insert(
                        (
                            r.provider.as_str(),
                            r.register.as_str(),
                            r.table.as_str(),
                            r.release.as_str(),
                        ),
                        r,
                    );
                }
                _ => {}
            }
        }
        context
    }

    pub(crate) fn period(&self, row: &Occurrence) -> Option<Interval> {
        if let Some(release) = &row.release {
            return self
                .releases
                .get(&(
                    row.provider.as_str(),
                    row.register.as_str(),
                    row.table.as_str(),
                    release.as_str(),
                ))
                .copied()
                .and_then(placed);
        }
        let table = self.tables.get(&(
            row.provider.as_str(),
            row.register.as_str(),
            row.table.as_str(),
        ));
        let register = self
            .registers
            .get(&(row.provider.as_str(), row.register.as_str()));
        Some(bounds(
            row.from
                .as_deref()
                .or_else(|| table.and_then(|t| t.from.as_deref()))
                .or_else(|| register.and_then(|r| r.from.as_deref())),
            row.to
                .as_deref()
                .or_else(|| table.and_then(|t| t.to.as_deref()))
                .or_else(|| register.and_then(|r| r.to.as_deref())),
        ))
    }

    pub(crate) fn identity(&self, row: &Occurrence) -> OccurrenceIdentity {
        OccurrenceIdentity::new(row, self.period(row))
    }
}

#[derive(Debug)]
pub struct Resolved {
    /// The register, named: its handle when the source gives no name.
    pub register: Register,
    /// The register's public name: the ledger's `public`, else its handle. Handles key
    /// ledgers, links and locators; only published ids use this.
    pub public: String,
    /// The hull of its dated tables' coverage; open when every table is timeless.
    pub coverage: Interval,
    pub tables: Vec<ResolvedTable>,
    pub releases: Vec<ResolvedRelease>,
    pub variables: Vec<Variable>,
    pub occurrences: Vec<ResolvedOccurrence>,
    /// The losing listings the neighbouring-owner rule shadowed ([`owners`]): duplicates
    /// of the owner's column, not members of their variable.
    pub duplicates: BTreeSet<usize>,
    pub gaps: Vec<Gap>,
    pub findings: Vec<Finding>,
    /// Source keys for register-level F5 findings, without changing their published subject.
    pub finding_keys: BTreeMap<usize, String>,
    pub report: Report,
}

#[derive(Debug)]
pub struct ResolvedTable {
    /// The table, named: the implicit one by its register, an implied one by its handle.
    pub table: Table,
    /// Two of its placed primary releases share a day: its segments are held per release.
    pub concurrent: bool,
    /// The table's id segment; `None` for the implicit table, which takes the
    /// register's id.
    pub slug: Option<String>,
    pub timeless: bool,
    /// Coverage: ascending, disjoint inclusive intervals.
    pub spans: Vec<Interval>,
}

#[derive(Debug)]
pub struct ResolvedRelease {
    pub release: Release,
    /// Index into [`Resolved::tables`].
    pub table: usize,
    /// For a placed release, whether it is the primary edition of its period and
    /// qualifier; `None` when unplaced.
    pub primary: Option<bool>,
    /// A non-primary edition that differs from its primary on a key's spellings or type
    /// families (its F7 finding). Published: the order check reads it.
    pub edition_disagreement: bool,
}

#[derive(Debug)]
pub struct Variable {
    pub slug: String,
    pub sets: BTreeSet<String>,
    pub tags: BTreeSet<String>,
    pub facets: BTreeMap<String, reg_frame::statement::MemberFacet>,
    pub facets_at: Option<Locator>,
    /// One curated account of the variable's meaning, independent of source wording;
    /// else the default rule's folded provider wording ([`description_default`]).
    pub description: Option<String>,
    /// Whether `description` is the default rule's, not curated.
    pub default_description: bool,
    /// Curated; empty when none is stated.
    pub special_values: Vec<SpecialValue>,
    pub pinned: bool,
    pub source_key: String,
    pub fold: String,
    /// Every exact spelling the variable was documented under.
    pub spellings: BTreeSet<String>,
    pub label: String,
    pub definition: Option<String>,
    pub hull: Interval,
    pub segments: Vec<Segment>,
    pub texts: Vec<TextRun>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    /// Index into [`Resolved::tables`].
    pub table: usize,
    /// In a table with concurrent releases, the primary release (index into
    /// [`Resolved::releases`]) whose occurrences the segment holds; `None` elsewhere, and
    /// for occurrences no single primary release contains.
    pub release: Option<usize>,
    pub period: Interval,
    pub spelling: String,
    pub dtype: Option<String>,
    /// The one length the covering occurrences state, when they state exactly one.
    pub length: Option<i64>,
    /// The one encoding the covering occurrences that state one agree on.
    pub date_encoding: Option<Encoding>,
    pub valueset: Option<String>,
    pub classification: Option<String>,
    pub coded: &'static str,
    pub sensitive: Option<bool>,
    pub identifier: Option<bool>,
    pub role: &'static str,
    /// Curated on a covering occurrence (`set row_key = true`); never inferred.
    pub row_key: bool,
    /// `clear`, `ambiguous` or `preliminary`.
    pub state: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextRun {
    pub period: Interval,
    pub label: String,
    pub definition: Option<String>,
    pub operational_definition: Option<String>,
    pub unit: Option<String>,
    /// The provider's row texts of the fields the run states no single value of.
    pub row_texts: Vec<RowText>,
}

#[derive(Debug)]
pub struct ResolvedOccurrence {
    pub occurrence: Occurrence,
    /// Index into [`Resolved::tables`].
    pub table: usize,
    /// Index into [`Resolved::releases`].
    pub release: Option<usize>,
    /// `None` only when unplaced.
    pub period: Option<Interval>,
    /// The period before the T1 clamp, when the clamp changed it.
    pub stated: Option<Interval>,
    /// The type before the integer-code rule, when the rule changed it.
    pub stated_dtype: Option<String>,
    /// Stated by a release of a worse edition than its period's primary.
    pub preliminary: bool,
    pub variable: Option<usize>,
    /// Index into the variable's segments, when used.
    pub segment: Option<usize>,
    /// For one part of an occurrence split by classification windows, the whole
    /// occurrence's period.
    pub whole: Option<Interval>,
    /// `used`, `shadowed`, `rejected`, `withheld`, `gap_marker` or `unplaced`.
    pub status: &'static str,
}

impl ResolvedOccurrence {
    /// The period that identifies the source occurrence: before the T1 clamp, and whole
    /// for a part split by classification windows.
    #[must_use]
    pub fn source_period(&self) -> Option<Interval> {
        self.stated
            .clone()
            .or_else(|| self.whole.clone())
            .or_else(|| self.period.clone())
    }

    /// The occurrence cut at `cuts` (first days of new parts) inside its period, each part
    /// taking the version of the window that holds it, else the whole-occurrence binding.
    /// Each part keeps the source occurrence's identity (#2749).
    fn cut_at(self, cuts: &BTreeSet<String>) -> Vec<Self> {
        let whole = self.period.clone().expect("a used occurrence is placed");
        let mut starts: Vec<&String> = cuts
            .iter()
            .filter(|day| whole.0 < **day && **day <= whole.1)
            .collect();
        if starts.is_empty() && self.occurrence.classification_windows.is_empty() {
            return vec![self];
        }
        starts.insert(0, &whole.0);
        let mut ends: Vec<String> = starts[1..].iter().map(|day| prev_iso_day(day)).collect();
        ends.push(whole.1.clone());
        starts
            .iter()
            .zip(ends)
            .map(|(start, end)| {
                let period = ((*start).clone(), end);
                let mut occurrence = self.occurrence.clone();
                if let Some(window) = occurrence
                    .classification_windows
                    .iter()
                    .find(|w| covers(&w.period, &period))
                {
                    occurrence.classification = Some(window.version.clone());
                }
                occurrence.classification_windows.clear();
                Self {
                    occurrence,
                    table: self.table,
                    release: self.release,
                    period: Some(period),
                    stated: self.stated.clone(),
                    stated_dtype: self.stated_dtype.clone(),
                    preliminary: self.preliminary,
                    variable: self.variable,
                    segment: self.segment,
                    whole: Some(whole.clone()),
                    status: self.status,
                }
            })
            .collect()
    }
}

/// Split used occurrences with classification windows into parts (#2749). The parts of
/// one column must stay apart in its segments, so every used occurrence of the same
/// table, delivery ([`Deliveries::of`], the grouping segments use) and folded column that
/// overlaps them is cut at the same days, and at each other's bounds: a segment then
/// holds whole parts that agree or disagree on each day alone, and an overlapping
/// unbound listing does not join the editions into one unclassified segment.
fn split_classification_windows(
    resolved: Vec<ResolvedOccurrence>,
    delivered: &Deliveries,
    tables: &[ResolvedTable],
) -> Vec<ResolvedOccurrence> {
    let mut groups: BTreeMap<(usize, Option<usize>, String), Vec<usize>> = BTreeMap::new();
    for (i, r) in resolved.iter().enumerate() {
        if r.status == "used" {
            // The delivery segment construction groups by, so a listing it puts beside
            // a windowed one is cut with it.
            groups
                .entry((
                    r.table,
                    delivered.of(tables, r),
                    fold_identity(&r.occurrence.column),
                ))
                .or_default()
                .push(i);
        }
    }
    let mut cuts: BTreeMap<usize, BTreeSet<String>> = BTreeMap::new();
    for mut members in groups.into_values() {
        if members
            .iter()
            .all(|&i| resolved[i].occurrence.classification_windows.is_empty())
        {
            continue;
        }
        members.sort_by(|&a, &b| span(&resolved[a]).cmp(span(&resolved[b])));
        let mut component: Vec<usize> = Vec::new();
        let mut end = String::new();
        for i in members.into_iter().chain(std::iter::once(usize::MAX)) {
            if i != usize::MAX && !component.is_empty() && span(&resolved[i]).0 <= end {
                end = end.max(span(&resolved[i]).1.clone());
                component.push(i);
                continue;
            }
            if component
                .iter()
                .any(|&j| !resolved[j].occurrence.classification_windows.is_empty())
            {
                let mut days = BTreeSet::new();
                for &j in &component {
                    let r = &resolved[j];
                    let bounds = std::iter::once(span(r).clone()).chain(
                        r.occurrence
                            .classification_windows
                            .iter()
                            .map(|w| w.period.clone()),
                    );
                    for (start, last) in bounds {
                        // An open end has no next day to cut at.
                        let next = next_iso_day(&last);
                        if next != last {
                            days.insert(next);
                        }
                        days.insert(start);
                    }
                }
                for &j in &component {
                    cuts.insert(j, days.clone());
                }
            }
            if i == usize::MAX {
                break;
            }
            end.clone_from(&span(&resolved[i]).1);
            component = vec![i];
        }
    }
    resolved
        .into_iter()
        .enumerate()
        .flat_map(|(i, r)| match cuts.get(&i) {
            Some(days) => r.cut_at(days),
            None => vec![r],
        })
        .collect()
}

/// Days a subject is not covered inside its hull, with the reason (T5).
#[derive(Debug)]
pub struct Gap {
    /// `None` for a gap in the table's own coverage.
    pub variable: Option<usize>,
    pub table: usize,
    pub period: Interval,
    pub reason: &'static str,
}

#[derive(Debug)]
pub enum Subject {
    Register,
    Table(usize),
    Release(usize),
    Variable(usize),
    Segment(usize, usize),
    Occurrence(usize),
}

#[derive(Debug)]
pub struct Finding {
    pub code: &'static str,
    pub severity: &'static str,
    pub subject: Subject,
    pub period: Option<Interval>,
    pub message: String,
}

/// The register's line in the build report.
#[derive(Debug, Default, Serialize)]
pub struct Report {
    pub split_keys: usize,
    pub unminted: Vec<String>,
    pub unplaced_ids: Vec<String>,
    pub merged_ids: Vec<String>,
    /// Ledger ids whose anchors reach several variables; the first free one takes it.
    pub split_ids: Vec<String>,
}

/// Resolve one register from its records (the register, its tables, releases and
/// occurrences), its ledger and the frame's value sets by hash (F1 compares their codes).
///
/// # Errors
/// No register record or two, no occurrence, a release stated twice, an occurrence of
/// a release its table does not state, an occurrence documented to end before it
/// starts, an id that is not a slug, or a ledger variable id equal to a table id.
///
/// # Panics
/// Never: every variable is built from at least one used occurrence.
#[allow(clippy::too_many_lines)]
pub fn resolve(
    records: &[Record],
    ledger: &Ledger,
    valuesets: &BTreeMap<&str, &ValueSet>,
    assignments: &BTreeMap<OccurrenceKey, String>,
    classifications: &[curation::apply::Classification],
    claims: &[provenance::Claim],
    sentinels: &BTreeMap<String, BTreeSet<String>>,
) -> Result<Resolved, String> {
    resolve_located(
        records,
        ledger,
        valuesets,
        assignments,
        classifications,
        claims,
        sentinels,
        &mut BTreeSet::new(),
    )
}

#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub(crate) fn resolve_located(
    records: &[Record],
    ledger: &Ledger,
    valuesets: &BTreeMap<&str, &ValueSet>,
    assignments: &BTreeMap<OccurrenceKey, String>,
    classifications: &[curation::apply::Classification],
    claims: &[provenance::Claim],
    sentinels: &BTreeMap<String, BTreeSet<String>>,
    affected: &mut BTreeSet<OccurrenceKey>,
) -> Result<Resolved, String> {
    resolve_pass(
        records,
        ledger,
        valuesets,
        assignments,
        classifications,
        claims,
        sentinels,
        affected,
        true,
    )
}

/// Whether two segments of one table hold rows of the same days: their periods meet, and
/// they are not in two different releases.
fn share_rows(a: &Segment, b: &Segment) -> bool {
    (a.release.is_none() || b.release.is_none() || a.release == b.release)
        && intersect(&a.period, &b.period).is_some()
}

/// One pass; `owners` applies the neighbouring-owner rule ([`owners`]). The frozen
/// default pass skips it, so the final pass weighs the claimants curation leaves.
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
fn resolve_pass(
    records: &[Record],
    ledger: &Ledger,
    valuesets: &BTreeMap<&str, &ValueSet>,
    assignments: &BTreeMap<OccurrenceKey, String>,
    classifications: &[curation::apply::Classification],
    claims: &[provenance::Claim],
    sentinels: &BTreeMap<String, BTreeSet<String>>,
    affected: &mut BTreeSet<OccurrenceKey>,
    owners: bool,
) -> Result<Resolved, String> {
    let registers: Vec<&Register> = records
        .iter()
        .filter_map(|r| match r {
            Record::Register(r) => Some(r),
            _ => None,
        })
        .collect();
    let mut register = match registers[..] {
        [r] => r.clone(),
        [] => return Err("no register record".to_owned()),
        [a, b, ..] => {
            return Err(format!(
                "stated twice, at {}:{} and {}:{}",
                a.locator.input, a.locator.at, b.locator.input, b.locator.at
            ));
        }
    };
    // Freeze default identities, ledger ids and marker membership before changing rows.
    let defaults = if assignments.keys().any(|key| {
        key.identity.provider == register.provider && key.identity.register == register.register
    }) {
        Some(resolve_pass(
            records,
            ledger,
            valuesets,
            &BTreeMap::new(),
            classifications,
            claims,
            sentinels,
            &mut BTreeSet::new(),
            false,
        )?)
    } else {
        None
    };
    let mut report = Report::default();
    let mut findings = Vec::new();
    let occurrences: Vec<&Occurrence> = records
        .iter()
        .filter_map(|r| match r {
            Record::Occurrence(o) => Some(o),
            _ => None,
        })
        .collect();
    for o in &occurrences {
        if let Some(dtype) = &o.dtype
            && dtype_info(dtype).is_none()
        {
            return Err(format!(
                "{}:{}: unmapped dtype {dtype:?}",
                o.locator.input, o.locator.at
            ));
        }
    }
    let release_records: Vec<&Release> = records
        .iter()
        .filter_map(|r| match r {
            Record::Release(r) => Some(r),
            _ => None,
        })
        .collect();
    register
        .name
        .get_or_insert_with(|| register.register.clone());
    if occurrences.is_empty() {
        return Err(format!(
            "states no columns ({}:{})",
            register.locator.input, register.locator.at
        ));
    }

    // Tables: stated ones, then those only releases or occurrences name (the implicit
    // one included).
    let mut stated: BTreeMap<&str, &Table> = BTreeMap::new();
    for record in records {
        if let Record::Table(t) = record {
            stated.entry(t.table.as_str()).or_insert(t);
        }
    }
    let handles: BTreeSet<&str> = stated
        .keys()
        .copied()
        .chain(release_records.iter().map(|r| r.table.as_str()))
        .chain(occurrences.iter().map(|o| o.table.as_str()))
        .collect();
    let mut tables: Vec<ResolvedTable> = Vec::new();
    let mut table_index = BTreeMap::new();
    for handle in handles {
        let mut table = stated.get(handle).map_or_else(
            || Table {
                role: None,
                cumulative: None,
                provider: register.provider.clone(),
                register: register.register.clone(),
                table: handle.to_owned(),
                name: None,
                description: None,
                from: None,
                to: None,
                cadence: None,
                locator: register.locator.clone(),
            },
            |t| (*t).clone(),
        );
        table.name.get_or_insert_with(|| {
            if handle.is_empty() {
                register.name.clone().unwrap_or_default()
            } else {
                handle.to_owned()
            }
        });
        let slug = (!handle.is_empty()).then(|| ledger.table_slug(handle));
        table_index.insert(handle.to_owned(), tables.len());
        tables.push(ResolvedTable {
            table,
            concurrent: false,
            slug,
            timeless: false,
            spans: Vec::new(),
        });
    }

    // Releases and the primary edition (T2).
    let mut releases: Vec<ResolvedRelease> = Vec::new();
    let mut release_index: BTreeMap<(usize, &str), usize> = BTreeMap::new();
    for r in &release_records {
        let t = table_index[&r.table];
        if release_index
            .insert((t, r.release.as_str()), releases.len())
            .is_some()
        {
            return Err(format!(
                "{}:{}: release {} is stated twice",
                r.locator.input, r.locator.at, r.release
            ));
        }
        releases.push(ResolvedRelease {
            release: (*r).clone(),
            table: t,
            primary: None,
            edition_disagreement: false,
        });
    }
    let rank = |edition: &str| match edition {
        "final" => 0,
        "unstated" => 1,
        _ => 2,
    };
    let mut editions: BTreeMap<(usize, Interval, Option<String>), Vec<usize>> = BTreeMap::new();
    for (i, r) in releases.iter().enumerate() {
        if let Some(period) = placed(&r.release) {
            editions
                .entry((r.table, period, r.release.qualifier.clone()))
                .or_default()
                .push(i);
        } else {
            findings.push(Finding {
                code: "F9:unparsed-delivery",
                severity: "review",
                subject: Subject::Release(i),
                period: None,
                message: format!(
                    "delivery {:?} has no known period; its columns are not dated",
                    r.release.name
                ),
            });
        }
    }
    // A non-primary release → the primary of its period and qualifier.
    let mut primary_of: BTreeMap<usize, usize> = BTreeMap::new();
    for members in editions.values() {
        let primary = *members
            .iter()
            .min_by_key(|&&i| {
                (
                    rank(&releases[i].release.edition),
                    &releases[i].release.release,
                )
            })
            .expect("a group has a release");
        for &i in members {
            releases[i].primary = Some(i == primary);
            if i == primary {
                continue;
            }
            primary_of.insert(i, primary);
            if rank(&releases[i].release.edition) == rank(&releases[primary].release.edition) {
                findings.push(Finding {
                    code: "F8:release-collision",
                    severity: "review",
                    subject: Subject::Release(i),
                    period: placed(&releases[i].release),
                    message: format!(
                        "deliveries {:?} and {:?} claim the same period and release type",
                        releases[primary].release.name, releases[i].release.name
                    ),
                });
            }
        }
    }

    // Concurrent releases (T6): two placed primaries of one table share a day. Each keeps
    // its own segments, and an order names which serves a shared day.
    let mut primaries: Vec<Vec<(Interval, usize)>> = vec![Vec::new(); tables.len()];
    for (i, r) in releases.iter().enumerate() {
        if r.primary == Some(true)
            && let Some(period) = placed(&r.release)
        {
            primaries[r.table].push((period, i));
        }
    }
    for (t, own) in primaries.iter_mut().enumerate() {
        own.sort();
        let mut shared: Vec<(usize, usize)> = Vec::new();
        for (a, (p, x)) in own.iter().enumerate() {
            for (q, y) in &own[a + 1..] {
                // Sorted by start: no later release starts inside `p` once one starts after it.
                if q.0 > p.1 {
                    break;
                }
                if intersect(p, q).is_some() {
                    shared.push((*x, *y));
                }
            }
        }
        if let Some(&(x, y)) = shared.first() {
            tables[t].concurrent = true;
            findings.push(Finding {
                code: "T6:concurrent-releases",
                severity: "notice",
                subject: Subject::Table(t),
                period: None,
                message: format!(
                    "{} pair(s) of deliveries share days, first {:?} and {:?}; each keeps its \
                     own columns, and an order names which serves a shared day",
                    shared.len(),
                    releases[x].release.name,
                    releases[y].release.name
                ),
            });
        }
    }

    let delivered = Deliveries {
        primaries,
        primary_of,
    };

    // Periods and the T1 clamp.
    let bound = |table: &Table| -> Option<Interval> {
        let from = table.from.as_deref().or(register.from.as_deref());
        let to = table.to.as_deref().or(register.to.as_deref());
        (from.is_some() || to.is_some()).then(|| bounds(from, to))
    };
    let mut resolved: Vec<ResolvedOccurrence> = Vec::new();
    let mut dated = vec![false; tables.len()];
    for o in &occurrences {
        let t = table_index[&o.table];
        let release = match &o.release {
            None => None,
            Some(handle) => Some(*release_index.get(&(t, handle.as_str())).ok_or_else(|| {
                format!(
                    "{}:{}: release {handle} is not stated for table {:?}",
                    o.locator.input, o.locator.at, o.table
                )
            })?),
        };
        // An occurrence of a release states the release's bounds.
        let (from, to) = match release {
            Some(r) => (
                releases[r].release.from.clone(),
                releases[r].release.to.clone(),
            ),
            None => (o.from.clone(), o.to.clone()),
        };
        // A colliding twin of the primary's edition is not preliminary.
        let preliminary = release.is_some_and(|r| {
            delivered.primary_of.get(&r).is_some_and(|&p| {
                rank(&releases[r].release.edition) > rank(&releases[p].release.edition)
            })
        });
        let unplaced = release.is_some_and(|r| releases[r].primary.is_none());
        let mut entry = ResolvedOccurrence {
            occurrence: (*o).clone(),
            table: t,
            release,
            period: None,
            stated: None,
            stated_dtype: None,
            preliminary,
            variable: None,
            segment: None,
            whole: None,
            status: "used",
        };
        drop_unfit_encoding(&mut entry.occurrence);
        if unplaced {
            entry.status = "unplaced";
            resolved.push(entry);
            continue;
        }
        dated[t] |= from.is_some() || to.is_some();
        let limit = bound(&tables[t].table);
        let stated = bounds(from.as_deref(), to.as_deref());
        if stated.0 > stated.1 {
            return Err(format!(
                "{}:{}: {} is documented from {} to the earlier {}",
                o.locator.input, o.locator.at, o.column, stated.0, stated.1
            ));
        }
        let gap_marker = o.column.is_empty();
        let (period, stated_period, status) =
            match limit.as_ref().map(|l| (l, intersect(&stated, l))) {
                None => (stated, None, "used"),
                Some((_, None)) => (stated.clone(), Some(stated), "rejected"),
                // An unstated bound takes the table's; only a stated one is clamped.
                Some((l, Some(clamped))) => {
                    let inherited = (
                        from.clone().unwrap_or_else(|| l.0.clone()),
                        to.clone().unwrap_or_else(|| l.1.clone()),
                    );
                    if clamped == inherited {
                        (clamped, None, "used")
                    } else {
                        (clamped, Some(inherited), "used")
                    }
                }
            };
        if gap_marker {
            entry.period = Some(period);
            entry.status = "gap_marker";
        } else {
            entry.period = Some(period);
            entry.stated = stated_period;
            entry.status = status;
        }
        resolved.push(entry);
    }
    let mut resolved = split_classification_windows(resolved, &delivered, &tables);
    for (i, t) in tables.iter_mut().enumerate() {
        t.spans = match bound(&t.table) {
            Some(b) => vec![b],
            None => merge(
                resolved
                    .iter()
                    .filter(|r| r.table == i && r.status == "used")
                    .map(|r| span(r).clone())
                    .collect(),
            ),
        };
        t.timeless = bound(&t.table).is_none() && !dated[i];
        if t.spans.is_empty() {
            t.spans = vec![bounds(None, None)];
        }
    }

    // T2: shadowed occurrences, and editions that disagree (F7).
    // The keys each release documents with a column.
    let primary_keys: BTreeSet<(usize, &str)> = resolved
        .iter()
        .filter(|r| r.status == "used" && !r.preliminary)
        .filter_map(|r| Some((r.release?, r.occurrence.source_key.as_str())))
        .collect();
    let mut shadowed = Vec::new();
    for (i, r) in resolved.iter().enumerate() {
        let Some(&primary) = r.release.and_then(|x| delivered.primary_of.get(&x)) else {
            continue;
        };
        if r.status == "used" && primary_keys.contains(&(primary, r.occurrence.source_key.as_str()))
        {
            shadowed.push(i);
        }
    }
    for i in shadowed {
        resolved[i].status = "shadowed";
    }
    // Per release and key: the (fold, type) pairs it documents.
    let mut forms: BTreeMap<usize, Forms> = BTreeMap::new();
    for r in &resolved {
        if let Some(x) = r.release
            && !r.occurrence.column.is_empty()
            && matches!(r.status, "used" | "shadowed")
        {
            forms
                .entry(x)
                .or_default()
                .entry(r.occurrence.source_key.as_str())
                .or_default()
                .insert((
                    fold_identity(&r.occurrence.column),
                    family(r.occurrence.dtype.as_deref()),
                ));
        }
    }
    let empty = BTreeMap::new();
    for (&x, &primary) in &delivered.primary_of {
        let own = forms.get(&x).unwrap_or(&empty);
        let differ: Vec<&str> = own
            .iter()
            .filter(|(key, set)| {
                forms
                    .get(&primary)
                    .and_then(|f| f.get(*key))
                    .is_some_and(|other| edition_forms_differ(set, other))
            })
            .map(|(key, _)| *key)
            .collect();
        if !differ.is_empty() {
            releases[x].edition_disagreement = true;
            findings.push(Finding {
                code: "F7:edition-disagreement",
                severity: "review",
                subject: Subject::Release(x),
                period: placed(&releases[x].release),
                message: format!(
                    "delivery {:?} differs from the main release in the name or type of \
                     {} column(s): {}",
                    releases[x].release.name,
                    differ.len(),
                    differ
                        .iter()
                        .take(5)
                        .copied()
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            });
        }
    }

    let occurrence_context = OccurrenceContext::new(records);
    let assignment = |row: &Occurrence| -> Result<Option<&str>, String> {
        let values = std::iter::once(&row.locator)
            .chain(&row.also)
            .filter_map(|at| {
                assignments
                    .get(&OccurrenceKey::new(occurrence_context.identity(row), at))
                    .map(String::as_str)
            })
            .collect::<BTreeSet<_>>();
        if values.len() > 1 {
            return Err("conflicting variable assignments on one occurrence".into());
        }
        let value = values.into_iter().next();
        if let Some(value) = value
            && value != "none"
            && !ledger.variables.contains_key(value)
        {
            return Err(format!("variable {value:?} is not a ledger slug"));
        }
        Ok(value)
    };
    // Identity: a key splits by fold when two folds overlap anywhere in the register,
    // among used rows, except where the two are in different releases of one table
    // (`Deliveries::apart`, the test D-11 applies to a curated merge). Shadowing leaves a
    // worse edition's row only where the primary lacks its key, so a preliminary and a
    // final edition of one period never split it.
    let mut by_key: BTreeMap<&str, Vec<(String, &ResolvedOccurrence)>> = BTreeMap::new();
    for r in &resolved {
        if r.status == "used" {
            by_key
                .entry(r.occurrence.source_key.as_str())
                .or_default()
                .push((fold_identity(&r.occurrence.column), r));
        }
    }
    let mut split = BTreeSet::new();
    for (key, rows) in &by_key {
        // simplify: quadratic in one key's used occurrences (tens); sweep by start if a
        // key reaches thousands.
        let overlaps = rows.iter().enumerate().any(|(i, (fa, a))| {
            rows[i + 1..].iter().any(|(fb, b)| {
                fa != fb && intersect(span(a), span(b)).is_some() && !delivered.apart(&tables, a, b)
            })
        });
        if overlaps {
            split.insert((*key).to_owned());
        }
    }
    report.split_keys = split.len();
    let default_identity = |row: &ResolvedOccurrence| {
        let key = row.occurrence.source_key.clone();
        let sub = if split.contains(key.as_str()) {
            fold_identity(&row.occurrence.column)
        } else {
            String::new()
        };
        (key, sub)
    };
    // Re-derive ids only for partially selected default groups: an assignment can
    // remove the anchor that won in the default pass. A dated anchor still
    // identifies the remaining group beyond the anchor day.
    let mut inherited_ids = BTreeMap::new();
    if let Some(defaults) = &defaults {
        let mut selected_groups = BTreeSet::new();
        for (i, row) in defaults.occurrences.iter().enumerate() {
            if assignment(&resolved[i].occurrence)?.is_some()
                && let Some(v) = row.variable
            {
                selected_groups.insert(v);
            }
        }
        for (id, targets) in
            ledger::anchor_targets(&defaults.occurrences, &defaults.tables, ledger)?
        {
            // An id spanning several default groups is a ledger split, not an
            // instruction to merge those groups through an unrelated assignment.
            if targets
                .iter()
                .filter_map(|&i| defaults.occurrences[i].variable)
                .collect::<BTreeSet<_>>()
                .len()
                > 1
            {
                continue;
            }
            for i in targets {
                if assignment(&resolved[i].occurrence)?.is_none()
                    && let Some(v) = defaults.occurrences[i].variable
                    && selected_groups.contains(&v)
                {
                    inherited_ids.entry(v).or_insert(id);
                }
            }
        }
    }
    let mut variable_keys: BTreeMap<(String, String, bool), Vec<usize>> = BTreeMap::new();
    for (i, r) in resolved.iter_mut().enumerate() {
        let chosen = assignment(&r.occurrence)?;
        if chosen.is_none()
            && let Some(defaults) = &defaults
        {
            r.status = defaults.occurrences[i].status;
        }
        if !matches!(r.status, "used" | "shadowed" | "rejected") {
            continue;
        }
        let identity = if let Some(defaults) = &defaults {
            match chosen {
                Some("none") => {
                    r.status = "withheld";
                    continue;
                }
                Some(id) => (id.to_owned(), String::new(), true),
                None => {
                    let Some(v) = defaults.occurrences[i].variable else {
                        continue;
                    };
                    (
                        inherited_ids
                            .get(&v)
                            .copied()
                            .unwrap_or(&defaults.variables[v].slug)
                            .to_owned(),
                        String::new(),
                        true,
                    )
                }
            }
        } else {
            let (key, sub) = default_identity(r);
            (key, sub, false)
        };
        variable_keys.entry(identity).or_default().push(i);
    }
    if defaults.is_some()
        && variable_keys
            .values()
            .any(|members| !members.iter().any(|&i| resolved[i].status == "used"))
    {
        return Err("set variable would leave a variable without a used occurrence".into());
    }
    let mut duplicates = BTreeSet::new();
    if owners {
        let groups: Vec<&Vec<usize>> = variable_keys.values().collect();
        // A curated variable assignment is final: the rule never shadows it.
        let pinned = resolved
            .iter()
            .enumerate()
            .filter_map(|(i, r)| match assignment(&r.occurrence) {
                Ok(Some(v)) if v != "none" => Some(Ok(i)),
                Ok(_) => None,
                Err(e) => Some(Err(e)),
            })
            .collect::<Result<BTreeSet<usize>, String>>()?;
        duplicates = owners::apply(
            &mut resolved,
            &groups,
            &pinned,
            &tables,
            &delivered,
            &mut findings,
        );
    }
    // A variable needs a used occurrence. One documented only outside its tables'
    // coverage, or only as a losing duplicate listing, is withheld.
    variable_keys.retain(|_, members| {
        let keep = members.iter().any(|&i| resolved[i].status == "used");
        if !keep {
            for &i in members.iter() {
                resolved[i].status = "withheld";
            }
        }
        keep
    });

    // The release each used occurrence's segment belongs to (`Deliveries::of`).
    let deliveries: Vec<Option<usize>> = resolved
        .iter()
        .map(|r| {
            (r.status == "used")
                .then(|| delivered.of(&tables, r))
                .flatten()
        })
        .collect();

    // Variables and their segments.
    let mut variables: Vec<Variable> = Vec::new();
    let mut population_keys = BTreeSet::new();
    for (v, ((key, _, assigned), members)) in variable_keys.iter().enumerate() {
        for &i in members {
            resolved[i].variable = Some(v);
        }

        // A listing the neighbouring-owner rule shadowed is the owner's column: it gives
        // the variable no name, spelling (delivered alias) or table.
        let kept: Vec<usize> = members
            .iter()
            .copied()
            .filter(|i| !duplicates.contains(i))
            .collect();
        let last = latest(&resolved, &kept).expect("a variable has a used occurrence");
        let spellings: BTreeSet<String> = kept
            .iter()
            .map(|&i| resolved[i].occurrence.column.clone())
            .collect();
        let used: Vec<usize> = members
            .iter()
            .copied()
            .filter(|&i| resolved[i].status == "used")
            .collect();
        if members
            .iter()
            .any(|&i| !resolved[i].occurrence.population_valuesets.is_empty())
            && population_keys.insert(key.clone())
        {
            findings.push(Finding {
                code: "F6:source-conflict",
                severity: "review",
                subject: Subject::Variable(v),
                period: None,
                message: format!(
                    "{} states different value sets across its rows",
                    resolved[last].occurrence.column
                ),
            });
        }
        // Fields the key's merged source rows disagree on, and flags its covering
        // occurrences state differently (the segment keeps the max): one F6 per key.
        let mut conflicts: BTreeSet<String> = members
            .iter()
            .flat_map(|&i| resolved[i].occurrence.conflicts.iter().cloned())
            .collect();
        let tables_used: BTreeSet<usize> = kept.iter().map(|&i| resolved[i].table).collect();
        if tables_used.len() > 1 {
            let labels: BTreeSet<String> = kept
                .iter()
                .filter_map(|&i| resolved[i].occurrence.label.as_deref().map(label_key))
                .collect();
            if labels.len() > 1 {
                findings.push(Finding {
                    code: "F1:label-differs",
                    severity: "review",
                    subject: Subject::Variable(v),
                    period: None,
                    message: format!(
                        "{} is labelled differently in different tables",
                        resolved[last].occurrence.column
                    ),
                });
            }
        }
        let mut segments = Vec::new();
        for &t in &tables_used {
            // In a concurrent table each release holds its own segments, in release order;
            // occurrences no single primary contains form the `None` group, first.
            // Keyed by the release's (period, handle); each group is (release, its occurrences).
            type Groups<'a> = BTreeMap<Option<(Interval, &'a str)>, (Option<usize>, Vec<usize>)>;
            let mut groups: Groups = BTreeMap::new();
            for &i in used.iter().filter(|&&i| resolved[i].table == t) {
                let x = deliveries[i];
                let order = x.map(|x| {
                    (
                        placed(&releases[x].release).expect("a primary is placed"),
                        releases[x].release.release.as_str(),
                    )
                });
                groups.entry(order).or_insert((x, Vec::new())).1.push(i);
            }
            // Within one release a variable has one column; an occurrence of no release
            // cannot share a day with a different spelling in a release.
            if defaults.is_some()
                && let Some((_, loose)) = groups.get(&None)
            {
                for &a in loose {
                    for &b in groups
                        .values()
                        .filter(|(x, _)| x.is_some())
                        .flat_map(|(_, m)| m)
                    {
                        let left = fold_identity(&resolved[a].occurrence.column);
                        let right = fold_identity(&resolved[b].occurrence.column);
                        let Some(overlap) = (left != right)
                            .then(|| intersect(span(&resolved[a]), span(&resolved[b])))
                            .flatten()
                        else {
                            continue;
                        };
                        for i in [a, b] {
                            let row = &resolved[i].occurrence;
                            affected.extend(std::iter::once(&row.locator).chain(&row.also).map(
                                |at| OccurrenceKey::new(occurrence_context.identity(row), at),
                            ));
                        }
                        return Err(format!(
                            "D-11: set variable would give variable {key:?} the spelling {left:?} in no delivery and {right:?} in delivery {:?} of table {:?} over {}..{}; state the first per delivery or retain separate variables",
                            releases[deliveries[b].expect("a release group")]
                                .release
                                .name,
                            tables[t].table.table,
                            overlap.0,
                            overlap.1
                        ));
                    }
                }
            }
            for (release, own) in groups.into_values() {
                // A segment holds whole occurrences: the variable's occurrences that
                // overlap form one component, and adjacent components of one form join.
                let mut sorted = own.clone();
                sorted.sort_by(|&a, &b| span(&resolved[a]).cmp(span(&resolved[b])));
                let mut components: Vec<(Interval, Vec<usize>)> = Vec::new();
                for i in sorted {
                    let p = span(&resolved[i]).clone();
                    match components.last_mut() {
                        Some((span, members)) if p.0 <= span.1 => {
                            if p.1 > span.1 {
                                span.1 = p.1;
                            }
                            members.push(i);
                        }
                        _ => components.push((p, vec![i])),
                    }
                }
                let mut runs: Vec<Segment> = Vec::new();
                let mut last_same_family = true;
                for (period, covering) in components {
                    if defaults.is_some()
                        && covering
                            .iter()
                            .map(|&i| fold_identity(&resolved[i].occurrence.column))
                            .collect::<BTreeSet<_>>()
                            .len()
                            > 1
                    {
                        // simplify: quadratic within an overlap component; use an interval
                        // sweep if a component grows past a few thousand occurrences.
                        let overlap = covering.iter().enumerate().find_map(|(at, &a)| {
                            covering[at + 1..].iter().find_map(|&b| {
                                let left = fold_identity(&resolved[a].occurrence.column);
                                let right = fold_identity(&resolved[b].occurrence.column);
                                (left != right)
                                    .then(|| intersect(span(&resolved[a]), span(&resolved[b])))
                                    .flatten()
                                    .map(|period| (left, right, period))
                            })
                        });
                        let (left, right, overlap) = overlap
                        .expect("a connected overlap component with different folds has an overlapping different-fold pair");
                        for &i in &covering {
                            if intersect(span(&resolved[i]), &overlap).is_some() {
                                let row = &resolved[i].occurrence;
                                affected.extend(
                                    std::iter::once(&row.locator).chain(&row.also).map(|at| {
                                        OccurrenceKey::new(occurrence_context.identity(row), at)
                                    }),
                                );
                            }
                        }
                        let within = release.map_or_else(String::new, |x| {
                            format!(" delivery {:?} of", releases[x].release.name)
                        });
                        return Err(format!(
                            "D-11: set variable would merge concurrent folded spellings {left:?} and {right:?} in{within} table {:?} over {}..{} into variable {key:?}; retain separate variables",
                            tables[t].table.table, overlap.0, overlap.1
                        ));
                    }
                    let forms = agreement_forms(covering.iter().map(|&i| &resolved[i]));
                    let widest = widest_dtype(
                        covering
                            .iter()
                            .filter_map(|&i| resolved[i].occurrence.dtype.as_deref()),
                    );
                    let has_known = covering
                        .iter()
                        .any(|&i| family(resolved[i].occurrence.dtype.as_deref()).is_some());
                    let lengths: BTreeSet<i64> = covering
                        .iter()
                        .filter(|&&i| {
                            !has_known || family(resolved[i].occurrence.dtype.as_deref()).is_some()
                        })
                        .filter_map(|&i| resolved[i].occurrence.length)
                        .collect();
                    let same_family = forms
                        .iter()
                        .map(|f| &f.dtype)
                        .collect::<BTreeSet<_>>()
                        .len()
                        == 1;
                    let length = if same_family || lengths.len() == 1 {
                        lengths.last().copied()
                    } else {
                        None
                    };
                    let dtype = if same_family {
                        widest.map(str::to_owned)
                    } else {
                        None
                    };
                    // A silent occurrence does not contradict a stated encoding.
                    let encodings =
                        segment_encodings(&mut resolved, &covering, dtype.as_deref(), length);
                    if encodings.len() > 1 {
                        conflicts.insert("date_encoding".into());
                    }
                    let top = latest(&resolved, &covering).expect("a component has a member");
                    let o = &resolved[top].occurrence;
                    let classifications: BTreeSet<_> = covering
                        .iter()
                        .map(|&i| resolved[i].occurrence.classification.clone())
                        .collect();
                    let roles: BTreeSet<_> = covering
                        .iter()
                        .filter_map(|&i| resolved[i].occurrence.role.as_deref())
                        .collect();
                    if roles.len() > 1 {
                        conflicts.insert("role".into());
                    }
                    // A form field is stated only where every occurrence agrees on it.
                    let agreed = |field: fn(&Form) -> &Option<String>| {
                        let values: BTreeSet<&Option<String>> = forms.iter().map(field).collect();
                        match values.len() {
                            1 => values.into_iter().next().cloned().flatten(),
                            _ => None,
                        }
                    };
                    // Occurrences that disagree on form still place: the fields they disagree on
                    // stay unset (maintainer 2026-11-14).
                    let state = if covering.iter().all(|&i| resolved[i].preliminary) {
                        "preliminary"
                    } else {
                        "clear"
                    };
                    // Flags hold if any covering occurrence states them: under-flagging is the
                    // dangerous direction. A curated row key holds the same way.
                    let flag = |f: fn(&Occurrence) -> Option<bool>| {
                        covering
                            .iter()
                            .map(|&i| f(&resolved[i].occurrence))
                            .max()
                            .flatten()
                    };
                    for (name, f) in [
                        (
                            "sensitive",
                            (|o| o.sensitive) as fn(&Occurrence) -> Option<bool>,
                        ),
                        ("identifier", |o| o.identifier),
                    ] {
                        let stated: BTreeSet<bool> = covering
                            .iter()
                            .filter_map(|&i| f(&resolved[i].occurrence))
                            .collect();
                        if stated.len() > 1 {
                            conflicts.insert(name.to_owned());
                        }
                    }
                    let segment = Segment {
                        table: t,
                        release,
                        period,
                        spelling: o.column.clone(),
                        dtype,
                        length,
                        date_encoding: agreed_encoding(&encodings),
                        valueset: agreed(|f| &f.valueset),
                        classification: if classifications.len() == 1 {
                            classifications.into_iter().next().flatten()
                        } else {
                            None
                        },
                        coded: coded(o),
                        sensitive: flag(|o| o.sensitive),
                        identifier: flag(|o| o.identifier),
                        role: role(
                            covering
                                .iter()
                                .map(|&i| &resolved[i].occurrence)
                                .find(|o| o.role.is_some())
                                .unwrap_or(o),
                        ),
                        row_key: flag(|o| o.row_key) == Some(true),
                        state,
                    };
                    let index = match runs.last_mut() {
                        Some(prev)
                            if next_iso_day(&prev.period.1) == segment.period.0
                                && same_form(prev, &segment)
                                && ((same_family && last_same_family)
                                    || prev.length == segment.length) =>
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
                            last_same_family &= same_family;
                            runs.len() - 1
                        }
                        _ => {
                            last_same_family = same_family;
                            runs.push(segment);
                            runs.len() - 1
                        }
                    };
                    for i in covering {
                        resolved[i].segment = Some(segments.len() + index);
                    }
                }
                segments.extend(runs);
            }
        }
        if !conflicts.is_empty() {
            findings.push(Finding {
                code: "F6:source-conflict",
                severity: "review",
                subject: Subject::Variable(v),
                period: None,
                message: format!(
                    "{}: the provider's sources disagree on {}",
                    resolved[last].occurrence.column,
                    conflicts.into_iter().collect::<Vec<_>>().join(", ")
                ),
            });
        }

        // Descriptive text over time: the latest occurrence of each piece.
        let mut texts: Vec<TextRun> = Vec::new();
        let periods: Vec<Interval> = used.iter().map(|&i| span(&resolved[i]).clone()).collect();
        for piece in pieces(&periods) {
            let covering: Vec<usize> = used
                .iter()
                .copied()
                .filter(|&i| covers(span(&resolved[i]), &piece))
                .collect();
            let Some(top) = latest(&resolved, &covering) else {
                continue;
            };
            let o = &resolved[top].occurrence;
            // An asserted occurrence is silent where it states no text: each such field
            // keeps the earlier run's value. A source's null stays null.
            let earlier = texts.last().filter(|_| asserted(o));
            let keep = |own: &Option<String>, prev: fn(&TextRun) -> &Option<String>| {
                own.clone()
                    .or_else(|| earlier.and_then(|t| prev(t).clone()))
            };
            let operational_definition =
                keep(&o.operational_definition, |t| &t.operational_definition);
            let unit = keep(&o.unit, |t| &t.unit);
            // The row texts follow their fields: inherited with them, and left to the
            // occurrence's evidence where a curated value states the field.
            let row_texts = earlier
                .filter(|_| o.row_texts.is_empty())
                .map_or(&o.row_texts, |t| &t.row_texts)
                .iter()
                .map(|row| RowText {
                    operational_definition: row
                        .operational_definition
                        .clone()
                        .filter(|_| operational_definition.is_none()),
                    unit: row.unit.clone().filter(|_| unit.is_none()),
                })
                .filter(|row| row.operational_definition.is_some() || row.unit.is_some())
                .collect();
            let run = TextRun {
                period: piece,
                label: o
                    .label
                    .clone()
                    .or_else(|| earlier.map(|t| t.label.clone()))
                    .unwrap_or_else(|| o.column.clone()),
                definition: keep(&o.definition, |t| &t.definition),
                operational_definition,
                unit,
                row_texts,
            };
            match texts.last_mut() {
                Some(prev)
                    if next_iso_day(&prev.period.1) == run.period.0
                        && (
                            &prev.label,
                            &prev.definition,
                            &prev.operational_definition,
                            &prev.unit,
                            &prev.row_texts,
                        ) == (
                            &run.label,
                            &run.definition,
                            &run.operational_definition,
                            &run.unit,
                            &run.row_texts,
                        ) =>
                {
                    prev.period.1 = run.period.1;
                }
                _ => texts.push(run),
            }
        }

        let o = &resolved[last].occurrence;
        let hull = reg_core::hull(&periods).expect("a variable is used");
        variables.push(Variable {
            sets: BTreeSet::new(),
            facets: BTreeMap::new(),
            facets_at: None,
            tags: BTreeSet::new(),
            description: None,
            default_description: false,
            special_values: Vec::new(),
            slug: if *assigned {
                key.clone()
            } else {
                String::new()
            },
            pinned: *assigned,
            source_key: o.source_key.clone(),
            fold: fold_identity(&o.column),
            spellings,
            label: texts.last().map_or_else(
                || o.label.clone().unwrap_or_else(|| o.column.clone()),
                |t| t.label.clone(),
            ),
            definition: texts
                .last()
                .map_or_else(|| o.definition.clone(), |t| t.definition.clone()),
            hull,
            segments,
            texts,
        });
    }
    // Before any finding names a segment by index (it rejoins segments) and before F1,
    // so type changes compare the published segment types.
    integer_codes::apply(&mut variables, &mut resolved, valuesets, claims, sentinels);

    // Evaluate the exemption on final segments, after adjacent components have joined.
    // Assignments can merge keys; this exemption applies only within one source key.
    let mut segment_occurrences: BTreeMap<(usize, usize), Vec<&ResolvedOccurrence>> =
        BTreeMap::new();
    for r in resolved.iter().filter(|r| r.status == "used") {
        if let (Some(v), Some(s)) = (r.variable, r.segment) {
            segment_occurrences.entry((v, s)).or_default().push(r);
        }
    }
    let mut type_conflicts = BTreeSet::new();
    let mut forms_differ = BTreeSet::new();
    for ((v, s), own) in segment_occurrences {
        let segment = &variables[v].segments[s];
        let forms = agreement_forms(own.iter().copied());
        let classes: BTreeSet<_> = own.iter().map(|r| &r.occurrence.classification).collect();
        if forms.len() == 1 && classes.len() == 1 {
            continue;
        }
        let first = forms.first().expect("a segment has a used occurrence");
        if forms
            .iter()
            .filter_map(|f| f.dtype.as_ref())
            .collect::<BTreeSet<_>>()
            .len()
            > 1
            && forms
                .iter()
                .all(|f| f.label == first.label && f.valueset == first.valueset)
            && own.iter().all(|r| {
                r.occurrence.classification == own[0].occurrence.classification
                    && r.occurrence.source_key == own[0].occurrence.source_key
                    && fold_identity(&r.occurrence.column) == fold_identity(&segment.spelling)
            })
        {
            type_conflicts.insert((v, s));
        } else {
            forms_differ.insert((v, s));
        }
    }
    // Rival claimants: segments of two variables under one folded spelling, in one
    // table, that overlap are both ambiguous, unless they are in two different releases
    // (within one release a column has one variable). A segment of no release is in
    // every release its days meet, so it contests them all.
    let mut by_fold: BTreeMap<(usize, String), Vec<(usize, usize)>> = BTreeMap::new();
    for (v, variable) in variables.iter().enumerate() {
        for (s, segment) in variable.segments.iter().enumerate() {
            by_fold
                .entry((segment.table, fold_identity(&segment.spelling)))
                .or_default()
                .push((v, s));
        }
    }
    let mut contested = BTreeSet::new();
    for members in by_fold.values() {
        for (a, &(va, sa)) in members.iter().enumerate() {
            for &(vb, sb) in &members[a + 1..] {
                let (a, b) = (&variables[va].segments[sa], &variables[vb].segments[sb]);
                if va != vb && share_rows(a, b) {
                    contested.insert((va, sa));
                    contested.insert((vb, sb));
                }
            }
        }
    }
    for &(v, s) in &contested {
        variables[v].segments[s].state = "ambiguous";
    }
    for (v, variable) in variables.iter().enumerate() {
        let segments = &variable.segments;
        for (s, segment) in segments.iter().enumerate() {
            if type_conflicts.contains(&(v, s)) {
                findings.push(Finding {
                    code: "F6:source-conflict",
                    severity: "review",
                    subject: Subject::Segment(v, s),
                    period: Some(segment.period.clone()),
                    message: format!(
                        "{}: deliveries disagree on the type; type left blank",
                        segment.spelling
                    ),
                });
            }
            if segment.state == "ambiguous" {
                findings.push(Finding {
                    code: "F2:ambiguous",
                    severity: "review",
                    subject: Subject::Segment(v, s),
                    period: Some(segment.period.clone()),
                    message: format!(
                        "{} is claimed by another variable here, and no neighbouring \
                         release settles which",
                        segment.spelling
                    ),
                });
            } else if forms_differ.contains(&(v, s)) {
                findings.push(Finding {
                    code: "F2:forms-differ",
                    severity: "review",
                    subject: Subject::Segment(v, s),
                    period: Some(segment.period.clone()),
                    message: format!(
                        "{}: deliveries disagree on the label, type or codes; the fields \
                         they disagree on are left blank",
                        segment.spelling
                    ),
                });
            }
        }
    }

    f1::changes(
        &variables,
        &resolved,
        &tables,
        &releases,
        valuesets,
        classifications,
        &mut findings,
    );

    // Gap markers: on their key's variable when the key is one variable. A key
    // documented only without a column is no variable (F5).
    let mut key_variables: BTreeMap<&str, BTreeSet<usize>> = BTreeMap::new();
    for members in variable_keys.values() {
        for &i in members {
            key_variables
                .entry(resolved[i].occurrence.source_key.as_str())
                .or_default()
                .insert(resolved[i].variable.expect("assigned above"));
        }
    }
    let columned: BTreeSet<&str> = resolved
        .iter()
        .filter(|r| !r.occurrence.column.is_empty())
        .map(|r| r.occurrence.source_key.as_str())
        .collect();
    let mut markers: BTreeMap<String, Option<String>> = BTreeMap::new();
    let mut marker_variable = Vec::new();
    for (i, r) in resolved.iter().enumerate() {
        if r.status != "gap_marker" {
            continue;
        }
        let key = r.occurrence.source_key.as_str();
        if let Some(defaults) = &defaults {
            // A marker of a variable that curation or a neighbouring owner empties is
            // withheld explicitly (`<none>` with `variable = "none"`), never dropped.
            if assignment(&r.occurrence)? != Some("none")
                && let Some(v) = defaults.occurrences[i].variable
            {
                let slug = &defaults.variables[v].slug;
                let target = variables
                    .iter()
                    .position(|v| v.slug == *slug)
                    .ok_or_else(|| {
                        format!(
                            "variable {slug:?} has no column left but keeps a gap marker; withhold \
                         the marker (`<none>` with variable = \"none\") or keep a column"
                        )
                    })?;
                marker_variable.push((i, target));
            }
        } else if let Some(vs) = key_variables.get(key)
            && vs.len() == 1
        {
            marker_variable.push((i, *vs.first().expect("one")));
        }
        if !columned.contains(key) {
            markers
                .entry(key.to_owned())
                .or_insert_with(|| r.occurrence.label.clone());
        }
    }
    for (i, v) in marker_variable {
        resolved[i].variable = Some(v);
    }
    let mut finding_keys = BTreeMap::new();
    for (key, label) in markers {
        finding_keys.insert(findings.len(), key.clone());
        findings.push(Finding {
            code: "F5:documented-without-column",
            severity: "notice",
            subject: Subject::Register,
            period: None,
            message: format!(
                "key {key} ({}) is documented but never delivered as a column",
                label.unwrap_or_default()
            ),
        });
    }

    // T1 findings, one per source occurrence: on a split one, at its first part.
    for (i, r) in resolved.iter().enumerate() {
        if r.stated.is_some()
            && r.whole
                .as_ref()
                .is_none_or(|w| r.period.as_ref().is_some_and(|p| p.0 == w.0))
        {
            findings.push(Finding {
                code: "T1:clamp",
                severity: "notice",
                subject: Subject::Occurrence(i),
                period: r.whole.clone().or_else(|| r.period.clone()),
                message: if r.status == "used" {
                    "documented past its table's years; cut to them".to_owned()
                } else {
                    "documented only outside its table's years".to_owned()
                },
            });
        }
    }

    let gaps = gaps(&mut tables, &releases, &variables, &resolved);

    assign_ids(&mut variables, &resolved, &tables, ledger, &mut report)?;
    if let Some(defaults) = &defaults {
        for variable in &mut variables {
            if defaults.report.unminted.contains(&variable.slug) {
                variable.pinned = false;
                report.unminted.push(variable.slug.clone());
            }
        }
    }

    let coverage = reg_core::hull(tables.iter().filter(|t| !t.timeless).flat_map(|t| &t.spans))
        .unwrap_or_else(|| bounds(None, None));
    let public = match &ledger.public {
        Some(public) if !reg_core::is_slug(public) => {
            return Err(format!("ledger public name {public:?} is not a slug"));
        }
        _ => ledger.public_name(&register.register).to_owned(),
    };
    Ok(Resolved {
        public,
        register,
        coverage,
        tables,
        releases,
        variables,
        occurrences: resolved,
        duplicates,
        gaps,
        findings,
        finding_keys,
        report,
    })
}

/// The default coded state: `no` when the source says the column carries no codes,
/// `yes` when it binds codes or names a code system.
#[must_use]
pub fn coded(o: &Occurrence) -> &'static str {
    if o.coded == Some(false) {
        "no"
    } else if o.valueset.is_some() || !o.population_valuesets.is_empty() || o.code_system.is_some()
    {
        "yes"
    } else {
        "unknown"
    }
}

/// The published table and occurrence role vocabularies.
///
/// # Errors
/// The entity kind or role is outside the published vocabulary.
pub fn role_value(kind: &str, value: &str) -> Result<&'static str, String> {
    let allowed: &[&str] = match kind {
        "table" => &["data", "codelist"],
        "occurrence" => &[
            "time_start",
            "time_stop",
            "time_point",
            "measure",
            "code",
            "label",
        ],
        _ => return Err(format!("role is unsupported on {kind}")),
    };
    allowed
        .iter()
        .copied()
        .find(|&role| role == value)
        .ok_or_else(|| format!("set role requires one of {} on {kind}", allowed.join(", ")))
}

/// The default role: coded columns are codes, the rest measures. Being a row key is a
/// column's own curated property (`row_key`), not a role, and `identifier` never makes one.
///
/// # Panics
/// A curated role bypassed validation at the application boundary.
#[must_use]
pub fn role(o: &Occurrence) -> &'static str {
    if let Some(role) = o.role.as_deref() {
        role_value("occurrence", role).expect("curated role was validated at application")
    } else if o.valueset.is_some() || !o.population_valuesets.is_empty() {
        "code"
    } else {
        "measure"
    }
}

/// A placed release's period.
pub(crate) fn placed(r: &Release) -> Option<Interval> {
    Some((r.from.clone()?, r.to.clone()?))
}

/// The primary releases of each table with their periods, sorted (empty for a table with
/// no placed primary), and each non-primary release's primary.
pub(crate) struct Deliveries {
    pub(crate) primaries: Vec<Vec<(Interval, usize)>>,
    pub(crate) primary_of: BTreeMap<usize, usize>,
}

impl Deliveries {
    /// The release an occurrence is delivered in, in a table with concurrent releases:
    /// its own primary (a worse edition's is its period's primary), else, for an
    /// occurrence of no release, the one primary that contains it whole; `None`
    /// elsewhere. Its segment is that release's, and "within one release a variable has
    /// one column and a column has one variable" (crates/DESIGN.md, "Concurrent
    /// releases") is tested on it: default identity, D-11, ambiguity and owners.
    pub(crate) fn of(&self, tables: &[ResolvedTable], r: &ResolvedOccurrence) -> Option<usize> {
        if !tables[r.table].concurrent {
            return None;
        }
        if let Some(x) = r.release {
            return Some(self.primary_of.get(&x).copied().unwrap_or(x));
        }
        let mut containing = self.primaries[r.table]
            .iter()
            .filter(|(p, _)| covers(p, whole_span(r)))
            .map(|(_, x)| *x);
        match (containing.next(), containing.next()) {
            (Some(x), None) => Some(x),
            _ => None,
        }
    }

    /// Whether two overlapping occurrences may differ in folded spelling under one
    /// variable: they are in two different releases of one table.
    pub(crate) fn apart(
        &self,
        tables: &[ResolvedTable],
        a: &ResolvedOccurrence,
        b: &ResolvedOccurrence,
    ) -> bool {
        a.table == b.table
            && matches!(
                (self.of(tables, a), self.of(tables, b)),
                (Some(x), Some(y)) if x != y
            )
    }
}

/// The period of an occurrence that is placed.
pub(crate) fn span(r: &ResolvedOccurrence) -> &Interval {
    r.period.as_ref().expect("a placed occurrence")
}

/// A placed occurrence's period, whole for a classification-window part: rules that rank or
/// contest source occurrences see the occurrence, not its parts.
pub(crate) fn whole_span(r: &ResolvedOccurrence) -> &Interval {
    r.whole.as_ref().unwrap_or_else(|| span(r))
}

/// The latest of `set`, by [`order`].
fn latest(resolved: &[ResolvedOccurrence], set: &[usize]) -> Option<usize> {
    set.iter()
        .copied()
        .max_by(|&a, &b| order(&resolved[a]).cmp(&order(&resolved[b])))
}

/// Whether curation asserted the occurrence. An assertion's record keeps its statement's
/// locator, a register's `registers/<provider>/<dir>/curation.toml` under the curation
/// root; a reader's names a path in the inputs repository, which has no `registers/`.
/// The `stmt:` source key is no marker: a `key` guard replaces it.
fn asserted(o: &Occurrence) -> bool {
    o.locator.input.starts_with("registers/") && o.locator.input.ends_with("/curation.toml")
}

/// The ordering that makes an occurrence "latest": later start, then later end, then
/// its locator. A classification-window part ranks as its whole occurrence, so a split
/// changes no precedence.
fn order(r: &ResolvedOccurrence) -> (Option<&Interval>, &Locator) {
    (
        r.whole.as_ref().or(r.period.as_ref()),
        &r.occurrence.locator,
    )
}

/// Per key, the (fold, type) pairs a release documents.
type Forms<'a> = BTreeMap<&'a str, BTreeSet<(String, Option<&'a str>)>>;

/// What two overlapping occurrences of one variable must agree on.
fn form(r: &ResolvedOccurrence) -> Form {
    let o = &r.occurrence;
    Form::new(
        o.label.as_deref(),
        family(o.dtype.as_deref()),
        o.valueset.as_deref(),
    )
}

/// A native date states its form itself, and no column states an encoding it cannot hold.
fn drop_unfit_encoding(o: &mut Occurrence) {
    let dtype = published_dtype(o.dtype.as_deref());
    let length = o.length;
    o.date_encoding = o.date_encoding.filter(|e| e.fits(dtype, length));
}

/// The encodings a segment's occurrences state, after dropping from each what the
/// segment's storage cannot hold: it can be narrower than the occurrence's own.
fn segment_encodings(
    resolved: &mut [ResolvedOccurrence],
    covering: &[usize],
    dtype: Option<&str>,
    length: Option<i64>,
) -> BTreeSet<Encoding> {
    let dtype = published_dtype(dtype);
    covering
        .iter()
        .filter_map(|&i| {
            let o = &mut resolved[i].occurrence;
            o.date_encoding = o.date_encoding.filter(|e| e.fits(dtype, length));
            o.date_encoding
        })
        .collect()
}

/// The one encoding a segment serves: none when none or two are stated.
fn agreed_encoding(encodings: &BTreeSet<Encoding>) -> Option<Encoding> {
    encodings.first().copied().filter(|_| encodings.len() == 1)
}

/// The published name of a type.
fn published_dtype(dtype: Option<&str>) -> Option<&'static str> {
    dtype.and_then(|t| dtype_info(t)?.published)
}

/// Called only after the source/curated occurrences have passed dtype validation.
fn family(dtype: Option<&str>) -> Option<&'static str> {
    dtype.and_then(|t| dtype_info(t).expect("validated dtype").family)
}

/// Unknown type evidence does not disagree with the one known family, but cannot
/// conceal two known families. Labels and value sets retain their ordinary agreement.
fn agreement_forms<'a>(own: impl Iterator<Item = &'a ResolvedOccurrence>) -> BTreeSet<Form> {
    let forms: BTreeSet<Form> = own.map(form).collect();
    let known: BTreeSet<String> = forms.iter().filter_map(|f| f.dtype.clone()).collect();
    if known.len() == 1 {
        forms
            .into_iter()
            .map(|mut f| {
                if f.dtype.is_none() {
                    f.dtype = known.first().cloned();
                }
                f
            })
            .collect()
    } else {
        forms
    }
}

fn edition_forms_differ(
    a: &BTreeSet<(String, Option<&str>)>,
    b: &BTreeSet<(String, Option<&str>)>,
) -> bool {
    let folds = |forms: &BTreeSet<(String, Option<&str>)>| {
        forms
            .iter()
            .map(|(fold, _)| fold.clone())
            .collect::<BTreeSet<_>>()
    };
    let own = folds(a);
    if own != folds(b) {
        return true;
    }
    own.iter().any(|fold| {
        let known = |forms: &BTreeSet<(String, Option<&str>)>| {
            forms
                .iter()
                .filter(|(f, _)| f == fold)
                .filter_map(|(_, family)| family.map(str::to_owned))
                .collect::<BTreeSet<_>>()
        };
        let (a, b) = (known(a), known(b));
        !a.is_empty() && !b.is_empty() && a != b
    })
}

fn same_form(a: &Segment, b: &Segment) -> bool {
    a.release == b.release
        && fold_identity(&a.spelling) == fold_identity(&b.spelling)
        && (
            a.state,
            family(a.dtype.as_deref()),
            a.date_encoding,
            &a.valueset,
            &a.classification,
            a.coded,
            a.sensitive,
            a.identifier,
            a.role,
            a.row_key,
        ) == (
            b.state,
            family(b.dtype.as_deref()),
            b.date_encoding,
            &b.valueset,
            &b.classification,
            b.coded,
            b.sensitive,
            b.identifier,
            b.role,
            b.row_key,
        )
}

pub(crate) fn covers(p: &Interval, piece: &Interval) -> bool {
    p.0 <= piece.0 && piece.1 <= p.1
}

/// The elementary partition of `intervals`: the ascending pieces between every start
/// and every day after an end, each inside or outside every interval, keeping those
/// inside at least one.
pub(crate) fn pieces(intervals: &[Interval]) -> Vec<Interval> {
    let cuts: BTreeSet<String> = intervals
        .iter()
        .flat_map(|(lo, hi)| {
            let after = (hi.as_str() != OPEN_END).then(|| next_iso_day(hi));
            std::iter::once(lo.clone()).chain(after)
        })
        .collect();
    let cuts: Vec<String> = cuts.into_iter().collect();
    cuts.iter()
        .enumerate()
        .map(|(i, lo)| {
            let hi = cuts
                .get(i + 1)
                .map_or_else(|| OPEN_END.to_owned(), |next| prev_iso_day(next));
            (lo.clone(), hi)
        })
        .filter(|piece| intervals.iter().any(|p| covers(p, piece)))
        .collect()
}

/// A proposed id segment from a name: lowercase ASCII, `å`/`ä` as `a`, `ö` as `o`,
/// other runs of non-alphanumerics as one `-`, led by a letter.
#[must_use]
pub fn slugify(name: &str) -> String {
    let mut out = String::new();
    for c in name.to_lowercase().chars() {
        let c = match c {
            'å' | 'ä' | 'á' | 'à' => 'a',
            'ö' | 'ó' => 'o',
            'é' | 'è' => 'e',
            'ü' => 'u',
            c => c,
        };
        if c.is_ascii_alphanumeric() {
            out.push(c);
        } else if !out.is_empty() && !out.ends_with('-') {
            out.push('-');
        }
    }
    let out = out.trim_end_matches('-');
    if out.starts_with(|c: char| c.is_ascii_lowercase()) {
        out.to_owned()
    } else {
        format!("v{}{out}", if out.is_empty() { "" } else { "-" })
    }
}
