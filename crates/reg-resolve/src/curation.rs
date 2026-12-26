//! Resolve curation against source coordinates. The apply module prepares the
//! moved/asserted frame; other overrides never feed selector resolution. Selectors
//! and premises describe the source the curator reviewed.

pub mod apply;

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use reg_core::manifest::Encoding;
use reg_core::{Interval, SpecialValue, fold_identity, intersect};
use reg_frame::address::{Address, GuardField, PeriodSet};
use reg_frame::statement::{AssertFact, Statement};
use reg_frame::{Locator, Record, bounds};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Ledger;

/// The full source facts used for application and conflict detection, independent
/// of statement layout and input row order. Lock IO may record a narrower premise.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Premise {
    pub subjects: Vec<SourcePremise>,
    pub objects: Vec<SourcePremise>,
    /// The columns of a described set's member variables; empty for any other statement.
    pub members: Vec<SourcePremise>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourcePremise {
    pub locator: Locator,
    pub fields: Arc<BTreeMap<String, Value>>,
}

/// Variable-wide metadata setters depend on membership, not occurrence field values.
#[must_use]
pub fn variable_level_setter(statement: &Statement) -> Option<&str> {
    let Statement::Set {
        subject: Address::Variable(variable),
        fields,
        ..
    } = statement
    else {
        return None;
    };
    let fields = stated_fields(fields);
    (!fields.is_empty()
        && fields.keys().all(|field| {
            matches!(
                field.as_str(),
                "sets"
                    | "tags"
                    | "facets"
                    | "label"
                    | "description"
                    | "definition"
                    | "special_values"
                    | "code_spelling"
            )
        }))
    .then_some(variable)
}

/// What names a selected column, whatever input row states it.
pub const IDENTITY_FIELDS: [&str; 5] = ["table", "release", "key", "spelling", "period"];

/// The provider's texts on a row, which a variable's curated `label`, `definition` or
/// `description` replaces.
pub const PROVIDER_TEXT_FIELDS: [&str; 4] =
    ["label", "definition", "operational_definition", "row_texts"];

/// Where a source keeps the values a column-year's rows disagree on, by the field a
/// premise checks: they join every premise that checks it.
const ROW_VALUES: [(&str, &str, &str); 3] = [
    ("label", "label", "row_labels"),
    ("definition", "definition", "row_definitions"),
    ("dtype", "type", "row_types"),
];

/// Whether the statement replaces those texts for a variable: its premise then carries
/// them, so a provider rewording one reopens it.
#[must_use]
pub fn replaces_provider_text(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::Set {
            subject: Address::Variable(_),
            fields,
            ..
        } if fields.label.is_some() || fields.definition.is_some() || fields.description.is_some()
    )
}

#[derive(Debug)]
pub struct ResolvedStatement {
    pub premise: Premise,
    /// A set states only values already stated by all its source matches.
    pub redundant: bool,
    /// Indices into the supplied statements; the caller adds both authoring locations.
    pub conflicts: Vec<usize>,
}

#[derive(Clone)]
struct Source {
    fields: Arc<BTreeMap<String, Value>>,
    /// A value set's `items` field, kept typed rather than in `fields`: as JSON objects
    /// the real seed's items take ~5 GiB per phase (crates/DESIGN.md, "Builder memory").
    /// Read through `field` and `field_names`, which present it as part of `fields`.
    items: Option<Arc<[reg_frame::Item]>>,
    locators: Vec<Locator>,
    period: Option<Interval>,
}

impl Source {
    fn text(&self, name: &str) -> Option<&str> {
        self.fields.get(name).and_then(Value::as_str)
    }

    fn field(&self, name: &str) -> Option<Cow<'_, Value>> {
        match &self.items {
            Some(items) if name == "items" => Some(Cow::Owned(
                serde_json::to_value(&**items).expect("items serialize"),
            )),
            _ => self.fields.get(name).map(Cow::Borrowed),
        }
    }

    fn field_names(&self) -> impl Iterator<Item = &str> {
        self.fields
            .keys()
            .map(String::as_str)
            .chain(self.items.as_ref().map(|_| "items"))
    }
}

/// Shared value-set facts serialized once for an immutable application phase. Only the
/// serialized sources are kept: they carry each set's hash and items (#2196).
#[derive(Default)]
pub struct SharedSources {
    sources: Vec<Source>,
}

impl SharedSources {
    #[must_use]
    pub fn new(records: &[Record]) -> Self {
        let records = records
            .iter()
            .filter(|record| matches!(record, Record::ValueSet(_)))
            .cloned()
            .collect::<Vec<_>>();
        Self {
            sources: sources(&records, &Ledger::default()),
        }
    }
}

#[allow(clippy::too_many_lines)]
fn sources(records: &[Record], ledger: &Ledger) -> Vec<Source> {
    let context = crate::OccurrenceContext::new(records);
    let registers = &context.registers;
    let tables = &context.tables;
    let mut sources: Vec<_> = records
        .iter()
        .filter_map(|record| {
            let (mut locators, period) = match record {
                Record::Register(r) => (
                    vec![r.locator.clone()],
                    Some(bounds(r.from.as_deref(), r.to.as_deref())),
                ),
                Record::Table(t) => (
                    vec![t.locator.clone()],
                    Some(bounds(t.from.as_deref(), t.to.as_deref())),
                ),
                Record::Release(r) => (
                    vec![r.locator.clone()],
                    r.from
                        .as_ref()
                        .zip(r.to.as_ref())
                        .map(|(a, b)| (a.clone(), b.clone())),
                ),
                Record::Occurrence(o) => (o.locators().cloned().collect(), context.period(o)),
                Record::ValueSet(v) => (vec![v.locator.clone()], None),
                _ => return None,
            };
            locators.sort();
            locators.dedup();
            let Value::Object(value) =
                serde_json::to_value(record).expect("source record serializes")
            else {
                unreachable!("record is an object")
            };
            let mut fields: BTreeMap<_, _> = value.into_iter().collect();
            // No statement reads or writes a quality note or the source's own marking,
            // so no premise holds either.
            fields.remove("quality_note");
            fields.remove("source_sensitive");
            let items = match record {
                Record::ValueSet(v) => {
                    fields.remove("items");
                    Some(Arc::from(v.items.as_slice()))
                }
                _ => None,
            };
            if let Some(Value::Object(mut values)) = fields.remove("row_values") {
                for (stored, _, row) in ROW_VALUES {
                    if let Some(stated) = values.remove(stored) {
                        fields.insert(row.into(), stated);
                    }
                }
            }
            for (target, source) in reg_frame::statement::RENAMED_FIELDS
                .into_iter()
                .chain([("key", "source_key")])
            {
                if let Some(value) = fields.remove(source) {
                    fields.insert(target.into(), value);
                }
            }
            if let Some(handle) = fields.get("table").and_then(Value::as_str) {
                let register = fields
                    .get("provider")
                    .and_then(Value::as_str)
                    .zip(fields.get("register").and_then(Value::as_str))
                    .and_then(|key| registers.get(&key))
                    .copied();
                let slug = ledger.handle_slug(handle, register.map_or("", |r| &r.register));
                fields.insert("table_slug".into(), Value::String(slug));
            }
            // Positions in a release's population list order the frame only: a premise
            // names the population itself, or sorting would re-pair code lists.
            match record {
                Record::Release(r) if !r.populations.is_empty() => {
                    let mut populations = r.populations.clone();
                    populations.sort();
                    fields.insert("populations".into(), serde_json::json!(populations));
                }
                Record::Occurrence(o) if !o.population_valuesets.is_empty() => {
                    // Readers refuse an index its release does not state.
                    let release = context.releases[&(
                        o.provider.as_str(),
                        o.register.as_str(),
                        o.table.as_str(),
                        o.release
                            .as_deref()
                            .expect("populations come with a release"),
                    )];
                    let mut stated = o
                        .population_valuesets
                        .iter()
                        .map(|p| (&release.populations[p.population], &p.valueset))
                        .collect::<Vec<_>>();
                    stated.sort();
                    let stated = stated
                        .into_iter()
                        .map(|(population, valueset)| {
                            serde_json::json!({"population": population, "valueset": valueset})
                        })
                        .collect::<Vec<_>>();
                    fields.insert("population_valuesets".into(), stated.into());
                }
                _ => {}
            }
            fields.insert(
                "period".into(),
                period
                    .as_ref()
                    .map_or(Value::Null, |p| serde_json::json!([p.0, p.1])),
            );
            fields.insert(
                "coverage".into(),
                serde_json::json!(bounds(
                    fields.get("from").and_then(Value::as_str),
                    fields.get("to").and_then(Value::as_str),
                )),
            );
            Some(Source {
                fields: Arc::new(fields),
                items,
                locators,
                period,
            })
        })
        .collect();
    for register in registers.values() {
        if tables.contains_key(&(register.provider.as_str(),register.register.as_str(),"")) || !records.iter().any(|r| matches!(r,Record::Occurrence(o) if o.table.is_empty() && o.provider == register.provider && o.register == register.register)) { continue; }
        if let Some(source) = sources.iter().find(|s| {
            s.text("kind") == Some("register")
                && s.text("provider") == Some(register.provider.as_str())
                && s.text("register") == Some(register.register.as_str())
        }) {
            let mut fields = source.fields.as_ref().clone();
            fields.insert("kind".into(), Value::String("table".into()));
            fields.insert("table".into(), Value::String(String::new()));
            fields.insert(
                "table_slug".into(),
                Value::String(ledger.public_name(&register.register).to_owned()),
            );
            sources.push(Source {
                fields: Arc::new(fields),
                items: None,
                locators: source.locators.clone(),
                period: source.period.clone(),
            });
        }
    }
    sources
}

#[derive(Clone)]
struct Match {
    source: usize,
    /// Selector-clipped source periods, used only for conflict/ambiguity checks.
    spans: Vec<Interval>,
}

/// Candidate rows from one immutable phase snapshot. The selector still checks
/// guards and periods; indexes only remove rows that cannot match.
struct SelectorIndex {
    addresses: BTreeMap<(String, String, String), Vec<usize>>,
    variables: BTreeMap<String, Vec<usize>>,
    source_variables: Vec<Vec<String>>,
}

impl SelectorIndex {
    fn new(view: &[Source], variables: &BTreeMap<String, BTreeSet<crate::OccurrenceKey>>) -> Self {
        let mut addresses = BTreeMap::<_, Vec<_>>::new();
        let mut memberships = BTreeMap::<_, Vec<_>>::new();
        for (variable, members) in variables {
            for member in members {
                memberships.entry(member).or_default().push(variable);
            }
        }
        let mut selected_variables = BTreeMap::<String, Vec<usize>>::new();
        let mut source_variables = vec![Vec::new(); view.len()];
        for (index, source) in view.iter().enumerate() {
            let kind = source.text("kind").unwrap_or_default();
            let table = source.text("table_slug").unwrap_or_default();
            let detail = match kind {
                "occurrence" => match source.text("spelling").unwrap_or_default() {
                    "" => "<none>".into(),
                    spelling => fold_identity(spelling),
                },
                "release" => source.text("release").unwrap_or_default().into(),
                _ => String::new(),
            };
            addresses
                .entry((kind.into(), table.into(), detail))
                .or_default()
                .push(index);
            if !memberships.is_empty()
                && let Some(identity) = crate::OccurrenceIdentity::from_fields(&source.fields)
            {
                let mut names = BTreeSet::new();
                for at in &source.locators {
                    if let Some(variables) =
                        memberships.get(&crate::OccurrenceKey::new(identity.clone(), at))
                    {
                        names.extend(variables.iter().copied());
                    }
                }
                for name in names {
                    source_variables[index].push(name.clone());
                    selected_variables
                        .entry(name.clone())
                        .or_default()
                        .push(index);
                }
            }
        }
        Self {
            addresses,
            variables: selected_variables,
            source_variables,
        }
    }

    fn select(
        &self,
        address: &Address,
        view: &[Source],
        variables: &BTreeMap<String, BTreeSet<crate::OccurrenceKey>>,
    ) -> Vec<Match> {
        let mut candidates = Vec::new();
        let mut add = |kind: &str, table: &str, detail: &str| {
            if let Some(indices) = self
                .addresses
                .get(&(kind.into(), table.into(), detail.into()))
            {
                candidates.extend(indices.iter().copied());
            }
        };
        match address {
            Address::Occurrence {
                table, spellings, ..
            } => {
                for spelling in spellings {
                    add("occurrence", table, spelling);
                }
            }
            Address::Set(slug) => add("set", slug, ""),
            Address::Table(table) => add("table", table, ""),
            Address::Release { table, handle } => add("release", table, handle),
            Address::Variable(id) | Address::TableVariable { variable: id, .. } => {
                candidates.extend(self.variables.get(id).into_iter().flatten().copied());
            }
        }
        candidates.sort_unstable();
        candidates.dedup();
        select_from(address, view, variables, candidates.into_iter())
    }
}

fn select(
    address: &Address,
    view: &[Source],
    variables: &BTreeMap<String, BTreeSet<crate::OccurrenceKey>>,
) -> Vec<Match> {
    select_from(address, view, variables, 0..view.len())
}

fn select_from(
    address: &Address,
    view: &[Source],
    variables: &BTreeMap<String, BTreeSet<crate::OccurrenceKey>>,
    candidates: impl Iterator<Item = usize>,
) -> Vec<Match> {
    let scope = match address {
        Address::Occurrence {
            periods: Some(scope),
            ..
        } => Some(scope.intervals()),
        _ => None,
    };
    candidates
        .filter_map(|index| {
            let source = &view[index];
            let member = |id: &str| {
                variables.get(id).is_some_and(|members| {
                    crate::OccurrenceIdentity::from_fields(&source.fields).is_some_and(|identity| {
                        source.locators.iter().any(|at| {
                            members.contains(&crate::OccurrenceKey::new(identity.clone(), at))
                        })
                    })
                })
            };
            let selected = match address {
                Address::Occurrence {
                    table,
                    spellings,
                    guards,
                    ..
                } => {
                    source.text("kind") == Some("occurrence")
                        && source.text("table_slug") == Some(table)
                        && source.text("spelling").is_some_and(|s| {
                            spellings.contains(&if s.is_empty() {
                                "<none>".into()
                            } else {
                                fold_identity(s)
                            })
                        })
                        && guards.iter().all(|g| {
                            source
                                .text(g.field.name())
                                .is_some_and(|value| value == g.value)
                        })
                }
                Address::Set(slug) => {
                    source.text("kind") == Some("set") && source.text("table_slug") == Some(slug)
                }
                Address::Table(table) => {
                    source.text("kind") == Some("table") && source.text("table_slug") == Some(table)
                }
                Address::Release { table, handle } => {
                    source.text("kind") == Some("release")
                        && source.text("table_slug") == Some(table)
                        && source.text("release") == Some(handle)
                }
                Address::Variable(id) => member(id),
                Address::TableVariable { table, variable } => {
                    source.text("table_slug") == Some(table) && member(variable)
                }
            };
            if !selected {
                return None;
            }
            let spans = match (address, &source.period) {
                (
                    Address::Occurrence {
                        periods: Some(_), ..
                    },
                    Some(period),
                ) => scope
                    .as_ref()
                    .expect("scoped selector")
                    .iter()
                    .filter_map(|s| intersect(s, period))
                    .collect(),
                (
                    Address::Occurrence {
                        periods: Some(_), ..
                    },
                    None,
                ) => return None,
                (_, Some(period)) => vec![period.clone()],
                (_, None) => vec![bounds(None, None)],
            };
            (!spans.is_empty()).then_some(Match {
                source: index,
                spans,
            })
        })
        .collect()
}

fn whole_occurrences(matches: &[Match], view: &[Source]) -> Result<(), String> {
    for matched in matches {
        let source = &view[matched.source];
        if source.text("kind") == Some("occurrence")
            && let Some(period) = &source.period
            && !reg_core::gaps(std::slice::from_ref(period), matched.spans.clone()).is_empty()
        {
            return Err(format!(
                "selector period cuts occurrence {}:{}; select whole occurrences",
                source.locators[0].input, source.locators[0].at
            ));
        }
    }
    Ok(())
}

/// A `set classification` stated alone on a dated occurrence selector may bind a year
/// window inside an occurrence (#2749); every other statement selects whole occurrences.
pub(crate) fn classification_window_scope(statement: &Statement) -> Option<&PeriodSet> {
    match statement {
        Statement::Set {
            subject:
                Address::Occurrence {
                    periods: Some(scope),
                    ..
                },
            fields,
            ..
        } if fields.classification.is_some() && stated_fields(fields).len() == 1 => Some(scope),
        _ => None,
    }
}

/// Each selector period that meets a selected occurrence covers it whole (a binding of the
/// whole occurrence) or lies within it (a window); one that straddles its start or end
/// refuses.
fn windows_within(scope: &PeriodSet, matches: &[Match], view: &[Source]) -> Result<(), String> {
    for matched in matches {
        let source = &view[matched.source];
        let Some(period) = &source.period else {
            continue;
        };
        if let Some(window) = scope.intervals().iter().find(|s| {
            intersect(s, period).is_some() && !crate::covers(period, s) && !crate::covers(s, period)
        }) {
            return Err(format!(
                "classification-window-outside: selector period {}..{} reaches outside occurrence {}:{} ({}..{}); a classification window lies within its occurrence",
                window.0,
                window.1,
                source.locators[0].input,
                source.locators[0].at,
                period.0,
                period.1
            ));
        }
    }
    Ok(())
}

fn overlaps(a: &Match, b: &Match) -> bool {
    !reg_core::overlap(&a.spans, &b.spans).is_empty()
}

fn same_subject(a: &Source, b: &Source) -> bool {
    if a.text("kind") == Some("occurrence") || b.text("kind") == Some("occurrence") {
        return crate::OccurrenceIdentity::from_fields(&a.fields)
            .zip(crate::OccurrenceIdentity::from_fields(&b.fields))
            .is_some_and(|(a, b)| a == b)
            && a.locators.iter().any(|l| b.locators.contains(l));
    }
    a.text("kind") == b.text("kind")
        && ["provider", "register", "table", "release"]
            .iter()
            .all(|field| {
                a.fields
                    .get(*field)
                    .zip(b.fields.get(*field))
                    .is_none_or(|(a, b)| a == b)
            })
        && a.locators.iter().any(|l| b.locators.contains(l))
}

/// Two overlapping matches at one coordinate must agree on source key and label, or the
/// statement needs a `where` guard. The test is per release (maintainer ruling on #2515):
/// two matches in different releases of the table never meet in one delivery, so they
/// are not a choice; a releaseless match meets every release whose days it shares. The
/// other exception is a pair of different source keys that a curation `set variable`
/// placed on one variable: default identity splits by source key (`crate::resolve`), so
/// only that statement can join them, and once joined they are one variable rather than
/// a choice. Same-key pairs keep the check. Only statements that address the variable
/// (`var:` subjects, sets and tags) pass `source_variables`; the rest pass `&[]`, so an
/// occurrence selector still needs its guard, whatever other statements in the batch
/// load memberships. `guardable` is false where the subject cannot take a guard, and the
/// refusal then points at the occurrences instead.
fn ambiguity(
    matches: &[Match],
    view: &[Source],
    source_variables: &[Vec<String>],
    guardable: bool,
) -> Result<(), String> {
    let variables = |source: usize| source_variables.get(source).map_or(&[][..], Vec::as_slice);
    let mut candidates = BTreeSet::new();
    let mut ambiguous = false;
    let mut coordinates: BTreeMap<(&str, String), Vec<&Match>> = BTreeMap::new();
    for selected in matches {
        let source = &view[selected.source];
        if source.text("kind") == Some("occurrence") {
            coordinates
                .entry((
                    source.text("table").unwrap_or_default(),
                    fold_identity(source.text("spelling").unwrap_or_default()),
                ))
                .or_default()
                .push(selected);
        }
    }
    // simplify: pair scan within one spelling; use an interval sweep if a single
    // spelling routinely spans thousands of overlapping source records.
    for matches in coordinates.values() {
        for (i, a) in matches.iter().enumerate() {
            let a_source = &view[a.source];
            for b in &matches[i + 1..] {
                let b_source = &view[b.source];
                let keys_differ = a_source.fields.get("key") != b_source.fields.get("key");
                let merged = keys_differ
                    && variables(a.source)
                        .iter()
                        .any(|v| variables(b.source).contains(v));
                let other_release = a_source
                    .text("release")
                    .zip(b_source.text("release"))
                    .is_some_and(|(a, b)| a != b);
                if overlaps(a, b)
                    && !merged
                    && !other_release
                    && (keys_differ || a_source.fields.get("label") != b_source.fields.get("label"))
                {
                    ambiguous = true;
                    for source in [a_source, b_source] {
                        for field in ["label", "key", "release"] {
                            if let Some(value) = source.text(field)
                                && !value.contains(['\'', '\n', '\r'])
                            {
                                candidates.insert(format!("where {field} = '{value}'"));
                            }
                        }
                    }
                }
            }
        }
    }
    let candidates = candidates.into_iter().collect::<Vec<_>>().join(", ");
    if ambiguous && guardable {
        Err(format!(
            "ambiguous: add a `where` guard; candidates: {candidates}"
        ))
    } else if ambiguous {
        Err(format!(
            "ambiguous: this subject takes no `where` guard; make the occurrences agree on \
             label, or join their keys with `set variable`; they differ in: {candidates}"
        ))
    } else {
        Ok(())
    }
}

fn stated_fields(fields: &impl serde::Serialize) -> BTreeMap<String, Value> {
    let Value::Object(fields) = serde_json::to_value(fields).expect("fields serialize") else {
        unreachable!("fields object")
    };
    fields
        .into_iter()
        .filter(|(_, v)| !v.is_null())
        .map(|(field, mut value)| {
            if matches!(
                field.as_str(),
                "sets" | "tags" | "sentinels" | "value_set_drop"
            ) && let Some(values) = value.as_array_mut()
            {
                values.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
                values.dedup();
            }
            if field == "special_values"
                && let Some(values) = value.as_array_mut()
            {
                values.sort_by(|a, b| a["code"].as_str().cmp(&b["code"].as_str()));
            }
            (field, value)
        })
        .collect()
}

fn field_equal(source: &Source, field: &str, expected: &Value) -> bool {
    if matches!(field, "type" | "length")
        && source
            .fields
            .get("conflicts")
            .and_then(Value::as_array)
            .is_some_and(|conflicts| {
                conflicts.iter().any(|conflict| {
                    conflict.as_str().is_some_and(|conflict| {
                        conflict == field || (field == "type" && conflict == "dtype")
                    })
                })
            })
    {
        return false;
    }

    if matches!(field, "period" | "coverage") {
        expected
            .as_str()
            .and_then(|s| s.parse::<PeriodSet>().ok())
            .is_some_and(|p| {
                source
                    .period
                    .as_ref()
                    .is_some_and(|span| reg_core::merge(p.intervals()) == vec![span.clone()])
            })
    } else {
        source.field(field).as_deref().unwrap_or(&Value::Null) == expected
    }
}

type SourceSnapshots = BTreeMap<usize, Vec<(String, SourcePremise)>>;

/// Each immutable view shares snapshots for the exact field projection consumed by
/// a statement. Cache canonical ordering too: it includes potentially long source text.
#[derive(Default)]
struct PremiseSnapshots {
    projections: BTreeMap<BTreeSet<String>, SourceSnapshots>,
}

impl PremiseSnapshots {
    fn premise(
        &mut self,
        matches: &[Match],
        view: &[Source],
        fields: &BTreeSet<String>,
    ) -> Vec<SourcePremise> {
        if !self.projections.contains_key(fields) {
            self.projections.insert(fields.clone(), BTreeMap::new());
        }
        let snapshots = self
            .projections
            .get_mut(fields)
            .expect("projection inserted");
        for selected in matches {
            snapshots.entry(selected.source).or_insert_with(|| {
                let source = &view[selected.source];
                let mut projected = fields
                    .iter()
                    .filter_map(|f| {
                        let value = source.field(f).map(Cow::into_owned);
                        // `row_texts` and the row values join only where the source has
                        // them, so a premise over a source without them is unchanged.
                        if value.is_none()
                            && (f == "row_texts" || ROW_VALUES.iter().any(|(.., row)| f == row))
                        {
                            return None;
                        }
                        Some((f.clone(), value.unwrap_or(Value::Null)))
                    })
                    .collect::<BTreeMap<_, _>>();
                for (_, checked, row) in ROW_VALUES {
                    if fields.contains(checked)
                        && let Some(values) = source.field(row)
                    {
                        projected.insert(row.to_owned(), values.into_owned());
                    }
                }
                let fields = Arc::new(projected);
                source
                    .locators
                    .iter()
                    .map(|locator| {
                        let row = SourcePremise {
                            locator: locator.clone(),
                            fields: Arc::clone(&fields),
                        };
                        (reg_frame::canonical_line(&row), row)
                    })
                    .collect()
            });
        }
        let mut rows = matches
            .iter()
            .flat_map(|m| &snapshots[&m.source])
            .collect::<Vec<_>>();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows.dedup_by(|a, b| a.1 == b.1);
        rows.into_iter().map(|(_, row)| row.clone()).collect()
    }
}

fn dependency_fields(address: &Address, fields: &mut BTreeSet<String>) {
    if let Address::Occurrence { guards, .. } = address {
        fields.extend(guards.iter().map(|g| g.field.name().into()));
    }
}

/// Capture raw evidence behind a curated field, including defaults derived from
/// source facts. Keep derived values out of the source premise.
fn field_dependencies(fields: &mut BTreeSet<String>) {
    // A code list clears a source `coded = false` (curation/apply.rs). Asked before the
    // next step adds `value_set` for statements that state no list.
    if fields.contains("value_set") {
        fields.insert("coded".to_owned());
    }
    if fields.contains("coded")
        || fields.contains("value_set")
        || fields.contains("classification")
        || fields.contains("sentinels")
    {
        fields.extend(
            ["type", "code_system", "value_set", "population_valuesets"].map(str::to_owned),
        );
    }
    // A reviewed encoding is reopened by a changed type or length.
    if fields.contains("date_encoding") {
        fields.extend(["type", "length"].map(str::to_owned));
    }
    if fields.contains("role") {
        fields.extend(["identifier", "value_set", "population_valuesets"].map(str::to_owned));
    }
    if fields.contains("period") {
        fields.extend(["grain", "name", "from", "to"].map(str::to_owned));
    }
    if fields.contains("coverage") {
        fields.extend(["from", "to"].map(str::to_owned));
    }
    // A reviewed text stands against the provider's list of them.
    if fields.contains("operational_definition") || fields.contains("unit") {
        fields.insert("row_texts".to_owned());
    }
}

fn states_value_set(
    source: &Source,
    items: &[reg_frame::Item],
    records: &[Record],
    shared: &SharedSources,
) -> bool {
    let populations = source
        .fields
        .get("population_valuesets")
        .and_then(Value::as_array);
    let hashes = source.text("value_set").into_iter().chain(
        populations
            .into_iter()
            .flatten()
            .filter_map(|p| p.get("valueset").and_then(Value::as_str)),
    );
    let mut expected = items.to_vec();
    expected.sort();
    let states = |stated: &[reg_frame::Item]| {
        let mut stated = stated.to_vec();
        stated.sort();
        stated == expected
    };
    hashes.into_iter().any(|hash| {
        records.iter().any(|record| {
            matches!(record, Record::ValueSet(set) if set.hash == hash && states(&set.items))
        }) || shared.sources.iter().any(|source| {
            source.text("hash") == Some(hash)
                && states(source.items.as_deref().expect("a shared source is a value set"))
        })
    })
}

/// A `var:` `set` of `sensitive` and `identifier` alone. Every occurrence takes such a fact,
/// so which of two differently labelled ones it means is no question.
fn states_variable_flags(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::Set { subject: Address::Variable(_), fields, .. }
            if stated_fields(fields)
                .keys()
                .all(|field| matches!(field.as_str(), "sensitive" | "identifier"))
    )
}

/// An `assert` and a `var:` statement of one flag that say the same do not overlap: the
/// statement is about the variable, the asserted delivery one of its occurrences. Saying
/// the opposite, they do.
fn restates_asserted_flag(statement: &Statement, claim: &apply::Change) -> bool {
    let Statement::Set {
        subject: Address::Variable(_),
        fields,
        ..
    } = statement
    else {
        return false;
    };
    let stated = match claim.field.as_str() {
        "sensitive" => fields.sensitive,
        "identifier" => fields.identifier,
        _ => None,
    };
    !claim.by_set && stated.is_some_and(|flag| claim.value == Some(flag.to_string()))
}

fn effects(statement: &Statement) -> BTreeSet<String> {
    match statement {
        // Breaks add up like links: two on one subject overlap only with the same text.
        Statement::Set { fields, .. } if let Some(stated) = &fields.series_break => {
            BTreeSet::from([format!("series_break:{}", stated.text)])
        }
        // A dropped code changes the list, as `value_set` does, so the two overlap.
        Statement::Set { fields, .. } if fields.value_set_drop.is_some() => {
            BTreeSet::from(["value_set".into()])
        }
        Statement::Set { fields, .. } => stated_fields(fields).into_keys().collect(),
        Statement::Assert { fact, .. } => match fact {
            AssertFact::Occurrence { fields } | AssertFact::Table { fields } => {
                stated_fields(fields).into_keys().collect()
            }
            AssertFact::ValueSet { .. } => BTreeSet::from(["value_set".into()]),
            _ => BTreeSet::from(["assertion".into()]),
        },
        Statement::Link {
            relation, object, ..
        } => {
            let object = object
                .parse::<Address>()
                .map_or_else(|_| object.clone(), |a| a.to_string());
            BTreeSet::from([format!("relation:{relation:?}:{object}")])
        }
    }
}

fn moves_table(statement: &Statement) -> bool {
    matches!(statement, Statement::Set { fields, .. } if fields.table.is_some())
}

fn premise_source(premise: &SourcePremise) -> Source {
    let period = premise
        .fields
        .get("period")
        .and_then(Value::as_array)
        .and_then(|p| {
            p.first()
                .and_then(Value::as_str)
                .zip(p.get(1).and_then(Value::as_str))
                .map(|(a, b)| (a.to_owned(), b.to_owned()))
        });
    Source {
        fields: Arc::clone(&premise.fields),
        items: None,
        locators: vec![premise.locator.clone()],
        period,
    }
}

fn variable_membership_field(statement: &Statement) -> Option<&'static str> {
    let Statement::Set { fields, .. } = statement else {
        return None;
    };
    if fields.sets.is_some() {
        Some("sets")
    } else if fields.tags.is_some() {
        Some("tags")
    } else {
        None
    }
}

fn subject_spans(statement: &Statement, source: &Source) -> Vec<Interval> {
    let span = source.period.clone().unwrap_or_else(|| bounds(None, None));
    if variable_membership_field(statement).is_some() {
        return vec![span];
    }
    let mut selected = match subject(statement) {
        Address::Occurrence {
            periods: Some(scope),
            ..
        } => scope
            .intervals()
            .iter()
            .filter_map(|p| intersect(&span, p))
            .collect(),
        _ => vec![span],
    };
    if let Statement::Link {
        at: Some(scope), ..
    } = statement
    {
        selected = reg_core::overlap(&selected, &scope.intervals());
    }
    selected
}

/// `*_attached` are the rows a release move carries along with its release; they are
/// moved like subjects but are not part of its premise.
fn premise_overlap(
    left: &Statement,
    left_premise: &Premise,
    left_attached: &[Source],
    right: &Statement,
    right_premise: &Premise,
    right_attached: &[Source],
) -> bool {
    let overlaps = |left_rows: &[SourcePremise], right_rows: &[SourcePremise]| {
        left_rows.iter().any(|a| {
            let a = premise_source(a);
            right_rows.iter().any(|b| {
                let b = premise_source(b);
                same_subject(&a, &b)
                    && !reg_core::overlap(&subject_spans(left, &a), &subject_spans(right, &b))
                        .is_empty()
            })
        })
    };
    let selects_moved =
        |moving: &Statement, premise: &Premise, attached: &[Source], other: &Statement| {
            let Statement::Set { fields, .. } = moving else {
                return false;
            };
            let Some(table) = &fields.table else {
                return false;
            };
            let address = subject(other);
            premise
                .subjects
                .iter()
                .map(premise_source)
                .chain(attached.iter().cloned())
                .any(|mut source| {
                    Arc::make_mut(&mut source.fields)
                        .insert("table_slug".into(), Value::String(table.clone()));
                    // An occurrence move detaches dated release rows; a release guard no longer
                    // matches. A release move keeps its rows attached.
                    if !matches!(subject(moving), Address::Release { .. }) {
                        Arc::make_mut(&mut source.fields).insert("release".into(), Value::Null);
                    }
                    !select(address, &[source], &BTreeMap::new()).is_empty()
                })
        };
    // A release move takes every row of the release, so any other move of one of them
    // is a partial move of that release.
    let moves_release_of = |moving: &Statement, premise: &Premise, other: &Premise| {
        matches!(subject(moving), Address::Release { .. })
            && premise.subjects.iter().any(|release| {
                other.subjects.iter().any(|row| {
                    ["provider", "register", "table", "release"]
                        .iter()
                        .all(|f| release.fields.get(*f) == row.fields.get(*f))
                })
            })
    };
    overlaps(&left_premise.subjects, &right_premise.subjects)
        || (moves_table(left)
            && moves_table(right)
            && (selects_moved(left, left_premise, left_attached, right)
                || selects_moved(right, right_premise, right_attached, left)
                || moves_release_of(left, left_premise, right_premise)
                || moves_release_of(right, right_premise, left_premise)))
}

/// Find overlaps between already-applied source-shaped claims and evaluated
/// statements. Uses the same effects, source identity and interval overlap as the
/// register-local evaluator; the build boundary adds authoring locations. Each claim
/// pairs an applied change with the index of its statement in `statements`.
#[must_use]
pub fn applied_conflicts(
    statements: &[(&Statement, &Premise)],
    claims: &[(usize, &apply::Change)],
) -> Vec<(usize, usize)> {
    let mut conflicts = BTreeSet::new();
    let evaluated: Vec<_> = statements
        .iter()
        .map(|(statement, premise)| {
            (
                effects(statement),
                premise
                    .subjects
                    .iter()
                    .map(|row| {
                        let source = premise_source(row);
                        let spans = subject_spans(statement, &source);
                        (source, spans)
                    })
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    let mut by_locator = BTreeMap::<_, Vec<_>>::new();
    for (index, (_, sources)) in evaluated.iter().enumerate() {
        for (row, (source, _)) in sources.iter().enumerate() {
            for locator in &source.locators {
                by_locator.entry(locator).or_default().push((index, row));
            }
        }
    }
    for &(statement, claim) in claims {
        // Set-wide sentinel conflicts are checked globally by value-set hash.
        if claim.field == "sentinels" {
            continue;
        }
        let mut fields = BTreeMap::from([("kind".into(), Value::String(claim.kind.clone()))]);
        for (field, value) in [
            ("provider", claim.provider.as_deref()),
            ("register", claim.register.as_deref()),
            ("table", claim.table.as_deref()),
            ("release", claim.release.as_deref()),
        ] {
            if let Some(value) = value {
                fields.insert(field.into(), Value::String(value.into()));
            }
        }
        if let Some(identity) = &claim.identity {
            fields.insert("spelling".into(), Value::String(identity.column.clone()));
            fields.insert("key".into(), Value::String(identity.source_key.clone()));
            fields.insert("period".into(), serde_json::json!(identity.period));
        }
        let source = Source {
            fields: Arc::new(fields),
            items: None,
            locators: vec![claim.locator.clone()],
            period: claim.period.clone(),
        };
        let claimed = Match {
            source: 0,
            spans: vec![claim.period.clone().unwrap_or_else(|| bounds(None, None))],
        };
        let field = BTreeSet::from([claim.field.clone()]);
        for &(index, row) in by_locator.get(&claim.locator).into_iter().flatten() {
            let (effects, sources) = &evaluated[index];
            if index == statement
                || effects.is_disjoint(&field)
                || restates_asserted_flag(statements[index].0, claim)
            {
                continue;
            }
            let (selected, spans) = &sources[row];
            if same_subject(selected, &source)
                && overlaps(
                    &Match {
                        source: 0,
                        spans: spans.clone(),
                    },
                    &claimed,
                )
            {
                conflicts.insert((index.min(statement), index.max(statement)));
            }
        }
    }
    conflicts.into_iter().collect()
}

/// Classification versions of one family have distinct names; existence may overlap.
#[must_use]
pub fn classification_conflicts(classes: &[apply::Classification]) -> Vec<(usize, usize)> {
    let mut conflicts = Vec::new();
    for (a, left) in classes.iter().enumerate() {
        for (b, right) in classes.iter().enumerate().skip(a + 1) {
            if left.family == right.family && left.version == right.version {
                conflicts.push((a, b));
            }
        }
    }
    conflicts
}

fn subject(statement: &Statement) -> &Address {
    match statement {
        Statement::Assert { subject, .. }
        | Statement::Set { subject, .. }
        | Statement::Link { subject, .. } => subject,
    }
}

fn addresses_overlap(a: &Address, b: &Address) -> bool {
    match (a, b) {
        (
            Address::Occurrence {
                table: a_table,
                spellings: a_spellings,
                periods: a_periods,
                guards: a_guards,
            },
            Address::Occurrence {
                table: b_table,
                spellings: b_spellings,
                periods: b_periods,
                guards: b_guards,
            },
        ) => {
            a_table == b_table
                && a_spellings.iter().any(|s| b_spellings.contains(s))
                && !a_guards.iter().any(|a| {
                    b_guards
                        .iter()
                        .any(|b| a.field == b.field && a.value != b.value)
                })
                && match (a_periods, b_periods) {
                    (Some(a), Some(b)) => a
                        .intervals()
                        .iter()
                        .any(|a| b.intervals().iter().any(|b| intersect(a, b).is_some())),
                    _ => true,
                }
        }
        (a, b) => a == b,
    }
}

/// A resolver refusal and the source occurrences implicated in it. An empty set
/// means the existing register-wide assignment invariant has no narrower location.
pub struct AssignmentFailure {
    pub message: String,
    affected: BTreeSet<crate::OccurrenceKey>,
}

impl AssignmentFailure {
    /// Match the same occurrence identity and evidence holder as assignment application.
    #[must_use]
    pub fn affects(&self, premise: &Premise) -> bool {
        self.affected.is_empty()
            || premise.subjects.iter().any(|subject| {
                crate::OccurrenceIdentity::from_fields(&subject.fields).is_some_and(|identity| {
                    self.affected
                        .contains(&crate::OccurrenceKey::new(identity, &subject.locator))
                })
            })
    }
}

/// Validate the complete assignment phase with the same rules as catalog resolution.
///
/// # Errors
/// Assignments that cannot preserve valid occurrence membership.
pub fn validate_assignments(
    records: &[Record],
    ledger: &Ledger,
    assignments: &BTreeMap<crate::OccurrenceKey, String>,
) -> Result<(), AssignmentFailure> {
    let mut affected = BTreeSet::new();
    crate::resolve_pass(
        records,
        ledger,
        &BTreeMap::new(),
        assignments,
        &[],
        &[],
        &BTreeMap::new(),
        &mut affected,
        true,
    )
    .map(|_| ())
    .map_err(|message| AssignmentFailure { message, affected })
}

/// Resolve pinned variable memberships without changing the frame.
///
/// # Errors
/// The ordinary resolver cannot assign this register's source occurrences.
pub fn variable_members(
    records: &[Record],
    ledger: &Ledger,
    assignments: &BTreeMap<crate::OccurrenceKey, String>,
) -> Result<BTreeMap<String, BTreeSet<crate::OccurrenceKey>>, String> {
    let resolved = crate::resolve(
        records,
        ledger,
        &BTreeMap::new(),
        assignments,
        &[],
        &[],
        &BTreeMap::new(),
    )?;
    let mut variables: BTreeMap<String, BTreeSet<crate::OccurrenceKey>> = BTreeMap::new();
    let context = crate::OccurrenceContext::new(records);
    // A listing the neighbouring-owner rule shadowed is a duplicate, not a member:
    // freezing it would read as a curated assignment and keep the rule from it.
    for (i, occurrence) in resolved.occurrences.iter().enumerate() {
        if resolved.duplicates.contains(&i) {
            continue;
        }
        if let Some(index) = occurrence.variable {
            let variable = &resolved.variables[index];
            if variable.pinned {
                let members = variables.entry(variable.slug.clone()).or_default();
                members.extend(context.keys(&occurrence.occurrence));
            }
        }
    }
    Ok(variables)
}

/// The source facts behind a register or ledger variable link target. The build
/// boundary supplies these snapshots for external FQID objects; this module never reads
/// another register or resolves a class reference by guessing. Built once per source
/// register so many link objects into one register resolve it once (#2196).
pub struct ReferenceView {
    view: Vec<Source>,
    variables: Option<BTreeMap<String, BTreeSet<crate::OccurrenceKey>>>,
}

impl ReferenceView {
    #[must_use]
    pub fn new(records: &[Record], ledger: &Ledger, shared: &SharedSources) -> Self {
        let mut view = sources(records, ledger);
        view.extend(shared.sources.iter().cloned());
        Self {
            view,
            variables: None,
        }
    }

    /// Whether `premise` for a variable needs `with_variables` first.
    #[must_use]
    pub fn has_variables(&self) -> bool {
        self.variables.is_some()
    }

    /// Resolve the register's ledger variables, for variable targets.
    ///
    /// # Errors
    /// The register does not resolve under its ledger.
    pub fn with_variables(
        &mut self,
        records: &[Record],
        ledger: &Ledger,
        assignments: &BTreeMap<crate::OccurrenceKey, String>,
    ) -> Result<(), String> {
        if self.variables.is_none() {
            self.variables = Some(variable_members(records, ledger, assignments)?);
        }
        Ok(())
    }

    /// Snapshot the register (`variable` `None`) or one ledger variable.
    ///
    /// # Errors
    /// An unresolved ledger variable or an empty source target.
    ///
    /// # Panics
    /// A variable target before `with_variables`.
    pub fn premise(&self, variable: Option<&str>) -> Result<Vec<SourcePremise>, String> {
        let view = &self.view;
        let matches = if let Some(variable) = variable {
            let variables = self.variables.as_ref().expect("with_variables first");
            select(&Address::Variable(variable.to_owned()), view, variables)
        } else {
            view.iter()
                .enumerate()
                .filter(|(_, s)| s.text("kind") == Some("register"))
                .map(|(source, s)| Match {
                    source,
                    spans: vec![s.period.clone().unwrap_or_else(|| bounds(None, None))],
                })
                .collect()
        };
        if matches.is_empty() {
            return Err("unresolved source reference".into());
        }
        let fields = matches
            .iter()
            .flat_map(|m| {
                view[m.source]
                    .field_names()
                    .filter(|k| !matches!(*k, "locator" | "also"))
                    .map(str::to_owned)
            })
            .collect();
        Ok(PremiseSnapshots::default().premise(&matches, view, &fields))
    }
}

type DependencyCoordinate = (
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

fn coordinate(source: &Source, register: &str, table: Option<&str>) -> DependencyCoordinate {
    let kind = source.text("kind").unwrap_or_default();
    (
        kind.to_owned(),
        source.text("provider").unwrap_or_default().to_owned(),
        register.to_owned(),
        table.map(str::to_owned),
        if kind == "release" {
            source.text("release").map(str::to_owned)
        } else {
            None
        },
        if kind == "occurrence" {
            source.text("key").map(str::to_owned)
        } else {
            None
        },
        if kind == "occurrence" {
            source.text("spelling").map(fold_identity)
        } else {
            None
        },
    )
}

#[derive(Default)]
struct DependencyIndex {
    coordinates: BTreeMap<DependencyCoordinate, Vec<usize>>,
    table_occurrences: BTreeMap<(String, String, Option<String>), Vec<usize>>,
    sets: BTreeMap<String, Vec<usize>>,
}

impl DependencyIndex {
    fn new(view: &[Source]) -> Self {
        let mut out = Self::default();
        for (index, source) in view.iter().enumerate() {
            if let Some(register) = source.text("register") {
                out.coordinates
                    .entry(coordinate(source, register, source.text("table")))
                    .or_default()
                    .push(index);
                if source.text("kind") == Some("occurrence") {
                    out.table_occurrences
                        .entry((
                            source.text("provider").unwrap_or_default().to_owned(),
                            register.to_owned(),
                            source.text("table").map(str::to_owned),
                        ))
                        .or_default()
                        .push(index);
                }
            } else if source.text("kind") == Some("value_set")
                && let Some(hash) = source.text("hash")
            {
                out.sets.entry(hash.to_owned()).or_default().push(index);
            }
        }
        out
    }
}

/// Extra source facts consumed while applying a table move or assertion. Keep these out of
/// `subjects`: they are evidence, never additional rows selected for rewriting.
#[allow(clippy::too_many_lines)]
fn application_dependencies(
    records: &[Record],
    ledger: &Ledger,
    statement: &Statement,
    selected: &[Match],
    view: &[Source],
    index: &DependencyIndex,
    snapshots: &mut PremiseSnapshots,
) -> Result<Vec<SourcePremise>, String> {
    if !matches!(statement, Statement::Assert { .. } | Statement::Set { .. }) {
        return Ok(Vec::new());
    }
    let DependencyIndex {
        coordinates,
        table_occurrences,
        sets,
    } = index;
    let mut needed = BTreeSet::new();
    let mut contexts = BTreeSet::new();
    let mut hashes = BTreeSet::new();
    let context = |s: &Source| {
        s.text("provider").zip(s.text("register")).map(|(p, r)| {
            (
                p.to_owned(),
                r.to_owned(),
                s.text("table").map(str::to_owned),
                s.text("release").map(str::to_owned),
            )
        })
    };
    for matched in selected {
        if let Some(c) = context(&view[matched.source]) {
            contexts.insert(c);
        }
    }
    match statement {
        Statement::Set { fields, .. } if fields.table.is_some() => {
            let destination =
                apply::table_handle(records, ledger, fields.table.as_ref().expect("table set"))?;
            for matched in selected {
                let source = &view[matched.source];
                let Some((provider, register, table, release)) = context(source) else {
                    continue;
                };
                // A release move rewrites its attached occurrences and gap markers, so
                // their rows (and, below, their value sets) are part of its premise.
                if source.text("kind") == Some("release") {
                    needed.extend(
                        table_occurrences
                            .get(&(provider.clone(), register.clone(), table))
                            .into_iter()
                            .flatten()
                            .copied()
                            .filter(|&i| view[i].text("release") == release.as_deref()),
                    );
                }
                let target_register = register;
                let target_table = Some(destination.clone());
                contexts.insert((
                    provider.clone(),
                    target_register.clone(),
                    target_table.clone(),
                    release.clone(),
                ));
                for index in coordinates
                    .get(&coordinate(
                        source,
                        &target_register,
                        target_table.as_deref(),
                    ))
                    .into_iter()
                    .flatten()
                    .copied()
                {
                    let candidate = &view[index];
                    if source.text("kind") == Some("occurrence")
                        && candidate.period.as_ref().is_some_and(|p| {
                            !matched
                                .spans
                                .iter()
                                .any(|scope| intersect(p, scope).is_some())
                        })
                    {
                        continue;
                    }
                    needed.insert(index);
                    if let Some(c) = context(candidate) {
                        contexts.insert(c);
                    }
                }
            }
        }
        Statement::Assert { subject, .. } => {
            if let Some(register) = records.iter().find_map(|r| match r {
                Record::Register(r) => Some(r),
                _ => None,
            }) {
                let table = match subject {
                    Address::Occurrence { table, .. }
                    | Address::Release { table, .. }
                    | Address::Table(table) => Some(apply::table_handle(records, ledger, table)?),
                    Address::Variable(_) | Address::TableVariable { .. } | Address::Set(_) => None,
                };
                let release = match subject {
                    Address::Release { handle, .. } => Some(handle.clone()),
                    Address::Occurrence { guards, .. } => guards
                        .iter()
                        .find(|g| g.field == GuardField::Release)
                        .map(|g| g.value.clone()),
                    _ => None,
                };
                contexts.insert((
                    register.provider.clone(),
                    register.register.clone(),
                    table,
                    release,
                ));
            }
        }
        Statement::Set { fields, .. } => {
            if let Some(hash) = &fields.value_set {
                hashes.insert(hash.clone());
            }
        }
        Statement::Link { .. } => return Ok(Vec::new()),
    }
    for (provider, register, table, release) in &contexts {
        let key = |kind: &str, table: Option<String>, release: Option<String>| {
            (
                kind.to_owned(),
                provider.clone(),
                register.clone(),
                table,
                release,
                None,
                None,
            )
        };
        needed.extend(
            coordinates
                .get(&key("register", None, None))
                .into_iter()
                .flatten()
                .copied(),
        );
        let table_rows = coordinates.get(&key("table", table.clone(), None));
        needed.extend(table_rows.into_iter().flatten().copied());
        if table.is_some()
            && table_rows.is_none()
            && (moves_table(statement) || matches!(statement, Statement::Assert { .. }))
        {
            needed.extend(
                table_occurrences
                    .get(&(provider.clone(), register.clone(), table.clone()))
                    .into_iter()
                    .flatten()
                    .copied(),
            );
        }
        if release.is_some() {
            needed.extend(
                coordinates
                    .get(&key("release", table.clone(), release.clone()))
                    .into_iter()
                    .flatten()
                    .copied(),
            );
        }
    }
    let needs_codes = match statement {
        Statement::Set { fields, .. } => {
            fields.table.is_some()
                || fields.value_set.is_some()
                || fields.value_set_drop.is_some()
                || fields.coded.is_some()
                || fields.sentinels.is_some()
        }
        Statement::Assert { .. } => true,
        Statement::Link { .. } => false,
    };
    for index in selected
        .iter()
        .map(|m| m.source)
        .chain(needed.iter().copied())
    {
        if !needs_codes {
            continue;
        }
        let source = &view[index];
        if let Some(hash) = source.text("value_set") {
            hashes.insert(hash.to_owned());
        }
        if let Some(populations) = source
            .fields
            .get("population_valuesets")
            .and_then(Value::as_array)
        {
            hashes.extend(
                populations
                    .iter()
                    .filter_map(|p| p.get("valueset").and_then(Value::as_str))
                    .map(str::to_owned),
            );
        }
    }
    for hash in &hashes {
        needed.extend(sets.get(hash.as_str()).into_iter().flatten().copied());
    }
    let matches = needed
        .into_iter()
        .map(|source| Match {
            source,
            spans: Vec::new(),
        })
        .collect::<Vec<_>>();
    let fields = matches
        .iter()
        .flat_map(|m| view[m.source].field_names().map(str::to_owned))
        .collect();
    Ok(snapshots.premise(&matches, view, &fields))
}

fn conflict_candidates(
    statements: &[&Statement],
    premises: &[&Premise],
) -> BTreeSet<(usize, usize)> {
    let mut locators = BTreeMap::<_, BTreeSet<_>>::new();
    let mut assertions = BTreeMap::<_, BTreeSet<_>>::new();
    let mut moves = BTreeSet::new();
    for (index, (statement, premise)) in statements.iter().zip(premises).enumerate() {
        for row in &premise.subjects {
            locators.entry(&row.locator).or_default().insert(index);
        }
        if moves_table(statement) {
            moves.insert(index);
        }
        if !matches!(statement, Statement::Assert { .. }) {
            continue;
        }
        match subject(statement) {
            Address::Occurrence {
                table, spellings, ..
            } => {
                for spelling in spellings {
                    assertions
                        .entry((0, table.as_str(), spelling.as_str()))
                        .or_default()
                        .insert(index);
                }
            }
            Address::Table(table) => {
                assertions
                    .entry((1, table.as_str(), ""))
                    .or_default()
                    .insert(index);
            }
            Address::Release { table, handle } => {
                assertions
                    .entry((2, table.as_str(), handle.as_str()))
                    .or_default()
                    .insert(index);
            }
            Address::Set(slug) => {
                assertions
                    .entry((4, slug.as_str(), ""))
                    .or_default()
                    .insert(index);
            }
            Address::Variable(variable) => {
                assertions
                    .entry((3, variable.as_str(), ""))
                    .or_default()
                    .insert(index);
            }
            // Refused for assert in `apply`.
            Address::TableVariable { .. } => {}
        }
    }
    let mut candidates = BTreeSet::new();
    // A shared locator is necessary even when missing coordinates act as wildcards.
    // Assertions also conflict at empty addresses; chained moves can select new coordinates.
    // simplify: pair moves within a register; index destinations if thousands of moves accumulate.
    for bucket in locators
        .values()
        .chain(assertions.values())
        .chain(std::iter::once(&moves))
    {
        for &a in bucket {
            for &b in bucket.range((std::ops::Bound::Excluded(a), std::ops::Bound::Unbounded)) {
                candidates.insert((a, b));
            }
        }
    }
    candidates
}

/// Compute premises in statement order. This function performs no IO and applies no
/// statements. The caller supplies the immutable view for the current application
/// phase; ordinary selectors see the moved frame plus asserted facts.
///
/// Empty ordinary selectors, ambiguous source coordinates and source-redundant
/// assertions are refusals. Conflicts point to both statement indices on success.
///
/// # Panics
/// Only if the typed statement/source model gains content that JSON cannot serialize.
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn resolve(
    records: &[Record],
    ledger: &Ledger,
    statements: &[&Statement],
    references: &BTreeMap<String, Vec<SourcePremise>>,
    assignments: &BTreeMap<crate::OccurrenceKey, String>,
    shared: &SharedSources,
) -> Vec<Result<ResolvedStatement, String>> {
    if statements.is_empty() {
        return Vec::new();
    }
    let mut view = sources(records, ledger);
    view.extend(shared.sources.iter().cloned());
    // Sets are curated register-local entities. Their premise is the source register,
    // with the set slug distinguishing subjects for ordinary overlap checks.
    let set_names = statements
        .iter()
        .filter_map(|s| match subject(s) {
            Address::Set(slug) => Some(slug),
            _ => None,
        })
        .collect::<BTreeSet<_>>();
    let register_source = view
        .iter()
        .find(|s| s.text("kind") == Some("register"))
        .cloned();
    if let Some(register) = register_source {
        for slug in set_names {
            let mut source = register.clone();
            let fields = Arc::make_mut(&mut source.fields);
            for field in ["label", "name", "description"] {
                fields.remove(field);
            }
            fields.insert("kind".into(), Value::String("set".into()));
            fields.insert("table_slug".into(), Value::String(slug.clone()));
            fields.insert("table".into(), Value::String(slug.clone()));
            view.push(source);
        }
    }
    let needs_variables = statements.iter().any(|statement| {
        variable_membership_field(statement).is_some() || matches!(subject(statement), Address::Variable(_) | Address::TableVariable { .. }) || matches!(statement, Statement::Link { object, .. } if matches!(object.parse::<Address>(), Ok(Address::Variable(_))))
    });
    let variable_result = if needs_variables {
        variable_members(records, ledger, assignments)
    } else {
        Ok(BTreeMap::new())
    };
    let empty_variables = BTreeMap::new();
    let variables = variable_result.as_ref().unwrap_or(&empty_variables);
    let index = SelectorIndex::new(&view, variables);
    let dependencies = if statements
        .iter()
        .any(|s| matches!(s, Statement::Assert { .. } | Statement::Set { .. }))
    {
        DependencyIndex::new(&view)
    } else {
        DependencyIndex::default()
    };
    let all_fields: BTreeSet<_> = view
        .iter()
        .flat_map(|s| s.field_names().map(str::to_owned))
        .collect();
    let evidence_fields: BTreeSet<_> = all_fields
        .iter()
        .filter(|k| !matches!(k.as_str(), "locator" | "also"))
        .cloned()
        .collect();
    let statement_effects: Vec<_> = statements.iter().map(|s| effects(s)).collect();
    let mut out = Vec::new();
    let mut selected = Vec::new();
    let mut snapshots = PremiseSnapshots::default();
    // Every row of the variables the matched rows belong to.
    let whole_variables = |matches: &[Match]| {
        let names = matches
            .iter()
            .flat_map(|m| &index.source_variables[m.source])
            .collect::<BTreeSet<_>>();
        let mut rows = names
            .into_iter()
            .flat_map(|name| index.select(&Address::Variable(name.clone()), &view, variables))
            .collect::<Vec<_>>();
        rows.sort_by_key(|m| m.source);
        rows.dedup_by_key(|m| m.source);
        rows
    };
    // A column's identity and the provider's texts on it.
    let member_fields: BTreeSet<String> = IDENTITY_FIELDS
        .into_iter()
        .chain(["conflicts"])
        .chain(PROVIDER_TEXT_FIELDS)
        .map(str::to_owned)
        .collect();
    // The subjects of the `set sets` statements that name each set.
    let mut set_subjects = BTreeMap::<&str, Vec<&Address>>::new();
    for statement in statements {
        if let Statement::Set {
            subject, fields, ..
        } = statement
        {
            for set in fields.sets.iter().flatten() {
                set_subjects.entry(set).or_default().push(subject);
            }
        }
    }
    for (statement_index, statement) in statements.iter().enumerate() {
        let address = subject(statement);
        let mut matches = index.select(address, &view, variables);
        let whole = if let Some(scope) = classification_window_scope(statement) {
            windows_within(scope, &matches, &view)
        } else {
            whole_occurrences(&matches, &view)
        };
        if variable_membership_field(statement).is_some() {
            matches = whole_variables(&matches);
        }

        if let Statement::Link {
            at: Some(scope), ..
        } = statement
        {
            for selected in &mut matches {
                selected.spans = selected
                    .spans
                    .iter()
                    .flat_map(|span| {
                        scope
                            .intervals()
                            .iter()
                            .filter_map(|s| intersect(span, s))
                            .collect::<Vec<_>>()
                    })
                    .collect();
            }
            matches.retain(|m| !m.spans.is_empty());
        }
        selected.push(Premise {
            subjects: snapshots.premise(&matches, &view, &all_fields),
            objects: Vec::new(),
            members: Vec::new(),
        });
        let result = (|| {
            if matches!(
                address,
                Address::Variable(_) | Address::TableVariable { .. }
            ) && let Err(error) = &variable_result
            {
                return Err(format!("variable selector: {error}"));
            }
            if matches!(statement, Statement::Set { fields, .. } if fields.tags.is_some())
                && !matches!(address, Address::Variable(_) | Address::Occurrence { .. })
            {
                return Err("set tags requires a variable or occurrence selector".into());
            }
            if matches.is_empty() && !matches!(statement, Statement::Assert { .. }) {
                return Err("empty match".into());
            }
            if !matches!(
                statement,
                Statement::Link {
                    subject: Address::Variable(_),
                    ..
                }
            ) && !states_variable_flags(statement)
            {
                let addresses_variable = matches!(
                    address,
                    Address::Variable(_) | Address::TableVariable { .. }
                ) || variable_membership_field(statement).is_some();
                ambiguity(
                    &matches,
                    &view,
                    if addresses_variable {
                        &index.source_variables
                    } else {
                        &[]
                    },
                    matches!(address, Address::Occurrence { .. })
                        && variable_membership_field(statement).is_none(),
                )?;
            }
            whole?;
            let mut fields: BTreeSet<String> = [
                "kind",
                "provider",
                "register",
                "table",
                "table_slug",
                "spelling",
                "key",
                "label",
                "release",
                "period",
                "conflicts",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect();
            let mut affected = statement_effects[statement_index].clone();
            field_dependencies(&mut affected);
            fields.extend(affected);
            dependency_fields(address, &mut fields);
            if replaces_provider_text(statement) {
                fields.extend(PROVIDER_TEXT_FIELDS.map(str::to_owned));
            }
            let mut redundant = false;
            match statement {
                Statement::Set { fields: values, .. } => {
                    if (values.coverage.is_some()
                        || values.period.is_some()
                        || values.long_format.is_some())
                        && stated_fields(values).len() != 1
                    {
                        return Err(
                            "set coverage/period/long_format with other fields requires separate statements"
                                .into(),
                        );
                    }
                    if values.coverage.is_some() && !matches!(address, Address::Table(_)) {
                        return Err("set coverage requires a table selector".into());
                    }
                    if let Some(field) = variable_membership_field(statement)
                        && stated_fields(values).len() != 1
                    {
                        return Err(format!(
                            "set {field} with other fields requires separate statements"
                        ));
                    }
                    if values.sentinels.is_some() && stated_fields(values).len() != 1 {
                        return Err(
                            "set sentinels with other fields requires separate statements".into(),
                        );
                    }
                    if values.value_set_drop.is_some() && stated_fields(values).len() != 1 {
                        return Err(
                            "set value_set_drop with other fields requires separate statements"
                                .into(),
                        );
                    }
                    if (values.table.is_some() || values.variable.is_some())
                        && stated_fields(values)
                            .keys()
                            .any(|f| f != "table" && f != "variable")
                    {
                        return Err(
                            "set table/variable with other fields requires separate statements"
                                .into(),
                        );
                    }
                    if values.table.is_some() {
                        fields.extend(all_fields.iter().cloned());
                    }
                    if values.variable.is_some() {
                        fields.extend(
                            ["type", "value_set", "population_valuesets"].map(str::to_owned),
                        );
                    }
                    // A release subject moves the release with its attached occurrences.
                    if (values.table.is_some() || values.variable.is_some())
                        && !matches!(address, Address::Occurrence { .. })
                        && !(values.variable.is_none()
                            && matches!(address, Address::Release { .. }))
                    {
                        return Err(
                            "table and variable fields require an occurrence selector".into()
                        );
                    }
                    // A gap marker can only be withheld, with the variable it documents.
                    if values.variable.as_deref().is_some_and(|v| v != "none")
                        && matches
                            .iter()
                            .any(|m| view[m.source].text("spelling") == Some(""))
                    {
                        return Err("set variable on a gap marker can only be \"none\"".into());
                    }
                    if values.variable.as_deref().is_some_and(|v| v != "none")
                        && matches.iter().any(|m| view[m.source].period.is_none())
                    {
                        return Err("set variable cannot target an unplaced occurrence".into());
                    }
                    if let Some(variable) = &values.variable
                        && variable != "none"
                        && !ledger.variables.contains_key(variable)
                    {
                        return Err(format!("variable {variable:?} is not a ledger slug"));
                    }
                    let values = stated_fields(values);
                    // `type = "decimal"` over a source decimal pins it against the
                    // integer-code rule, so it states something.
                    redundant = !values.is_empty()
                        && values.get("type").and_then(Value::as_str) != Some("decimal")
                        && matches.iter().all(|m| {
                            values
                                .iter()
                                .all(|(f, v)| field_equal(&view[m.source], f, v))
                        });
                }
                Statement::Assert { fact, .. } => {
                    if matches!(
                        fact,
                        AssertFact::ValueSet { .. } | AssertFact::ClassificationVersion { .. }
                    ) {
                        fields.extend(
                            ["value_set", "population_valuesets", "code_system"].map(str::to_owned),
                        );
                    }
                    let values = match fact {
                        AssertFact::Occurrence { fields } | AssertFact::Table { fields } => {
                            stated_fields(fields)
                        }
                        AssertFact::Release { name, period } => BTreeMap::from([
                            ("name".into(), Value::String(name.clone())),
                            ("period".into(), Value::String(period.to_string())),
                        ]),
                        AssertFact::ValueSet { items }
                        | AssertFact::ClassificationVersion { items, .. } => BTreeMap::from([(
                            "items".into(),
                            serde_json::to_value(items).expect("items serialize"),
                        )]),
                    };
                    fields.extend(values.keys().cloned());
                    if let AssertFact::ValueSet { items } = fact
                        && matches
                            .iter()
                            .any(|m| states_value_set(&view[m.source], items, records, shared))
                    {
                        return Err("redundant assert: the source now states this value set".into());
                    }
                    if matches.iter().any(|m| {
                        values
                            .iter()
                            .all(|(f, v)| field_equal(&view[m.source], f, v))
                    }) {
                        return Err("redundant assert: the source now states this fact".into());
                    }
                }
                Statement::Link { .. } => {
                    fields.extend(evidence_fields.iter().cloned());
                }
            }
            let objects = if let Statement::Link { object, .. } = statement {
                if let Ok(address) = object.parse::<Address>() {
                    let objects = index.select(&address, &view, variables);
                    if objects.is_empty() {
                        return Err("empty match for link object".into());
                    }
                    if !matches!(address, Address::Variable(_)) {
                        ambiguity(
                            &objects,
                            &view,
                            &[],
                            matches!(address, Address::Occurrence { .. }),
                        )?;
                    }
                    whole_occurrences(&objects, &view)?;
                    dependency_fields(&address, &mut fields);
                    snapshots.premise(&objects, &view, &fields)
                } else {
                    references
                        .get(object)
                        .cloned()
                        .filter(|matches| !matches.is_empty())
                        .ok_or_else(|| {
                            format!("unresolved source reference for link object {object:?}")
                        })?
                }
            } else {
                application_dependencies(
                    records,
                    ledger,
                    statement,
                    &matches,
                    &view,
                    &dependencies,
                    &mut snapshots,
                )?
            };
            let mut objects = objects;
            if let Statement::Set { fields: values, .. } = statement
                && let Some(reference) = &values.classification
            {
                let facts = references
                    .get(reference)
                    .filter(|facts| !facts.is_empty())
                    .ok_or_else(|| {
                        format!("classification-reference-unresolved: classification {reference:?}")
                    })?;
                objects.extend(facts.iter().cloned());
            }
            // A `set sets` statement states nothing else, so it is in this stage.
            let members = match statement {
                Statement::Set {
                    subject: Address::Set(slug),
                    fields: values,
                    ..
                } if values.description.is_some() => {
                    let named = set_subjects
                        .get(slug.as_str())
                        .into_iter()
                        .flatten()
                        .flat_map(|subject| index.select(subject, &view, variables))
                        .collect::<Vec<_>>();
                    snapshots.premise(&whole_variables(&named), &view, &member_fields)
                }
                _ => Vec::new(),
            };
            Ok(ResolvedStatement {
                premise: Premise {
                    subjects: snapshots.premise(&matches, &view, &fields),
                    objects,
                    members,
                },
                redundant,
                conflicts: Vec::new(),
            })
        })();
        out.push(result);
    }
    drop(snapshots);
    let premises = out
        .iter()
        .zip(&selected)
        .map(|(result, fallback)| result.as_ref().map_or(fallback, |r| &r.premise))
        .collect::<Vec<_>>();
    let candidates = conflict_candidates(statements, &premises);
    // The occurrences and gap markers a release move carries, so a move out of its
    // destination is a chain like one after an occurrence move.
    let attached: Vec<Vec<Source>> = statements
        .iter()
        .zip(&premises)
        .map(|(statement, premise)| {
            let mut rows = Vec::new();
            if !(moves_table(statement) && matches!(subject(statement), Address::Release { .. })) {
                return rows;
            }
            for release in &premise.subjects {
                let text = |f: &str| release.fields.get(f).and_then(Value::as_str);
                let table = (
                    text("provider").unwrap_or_default().to_owned(),
                    text("register").unwrap_or_default().to_owned(),
                    text("table").map(str::to_owned),
                );
                for &i in dependencies
                    .table_occurrences
                    .get(&table)
                    .into_iter()
                    .flatten()
                {
                    if view[i].text("release") == text("release") {
                        rows.push(view[i].clone());
                    }
                }
            }
            rows
        })
        .collect();
    for (a, b) in candidates {
        if [a, b].into_iter().all(|i| matches!(statements[i], Statement::Set { fields, .. } if fields.sentinels.is_some())) {
            continue;
        }
        if statement_effects[a].is_disjoint(&statement_effects[b])
            || [a, b]
                .into_iter()
                .any(|i| out[i].as_ref().is_err_and(|error| error != "empty match"))
        {
            continue;
        }
        if premise_overlap(
            statements[a],
            out[a].as_ref().map_or(&selected[a], |r| &r.premise),
            &attached[a],
            statements[b],
            out[b].as_ref().map_or(&selected[b], |r| &r.premise),
            &attached[b],
        ) || (matches!(statements[a], Statement::Assert { .. })
            && matches!(statements[b], Statement::Assert { .. })
            && addresses_overlap(subject(statements[a]), subject(statements[b])))
        {
            for i in [a, b] {
                if out[i].is_err() {
                    out[i] = Ok(ResolvedStatement {
                        premise: selected[i].clone(),
                        redundant: false,
                        conflicts: Vec::new(),
                    });
                }
            }
            out[a]
                .as_mut()
                .expect("successful evaluation")
                .conflicts
                .push(b);
            out[b]
                .as_mut()
                .expect("successful evaluation")
                .conflicts
                .push(a);
        }
    }
    out
}

/// Resolve typed curation facts after occurrence identities and variable membership.
/// Provenance records the evidence for these facts; it is never an input to them.
///
/// # Errors
/// Different descriptions or special values reaching one final variable, naming both
/// authoring locations; a curated date encoding its column cannot hold; a special value
/// no date column of its variable can hold.
#[allow(clippy::too_many_lines)]
pub fn apply_metadata(
    resolved: &mut crate::Resolved,
    metadata: &[apply::Metadata],
) -> Result<(), String> {
    let mut by_occurrence = BTreeMap::<_, Vec<_>>::new();
    for decision in metadata.iter().filter(|m| {
        m.key.identity.provider == resolved.register.provider
            && m.key.identity.register == resolved.register.register
    }) {
        by_occurrence
            .entry(&decision.key)
            .or_default()
            .push(&decision.value);
    }
    if by_occurrence.is_empty() {
        return Ok(());
    }
    let mut descriptions = BTreeMap::<usize, (&str, &Locator)>::new();
    let mut special_values = BTreeMap::<usize, (&[SpecialValue], &Locator)>::new();
    for (index, occurrence) in resolved.occurrences.iter().enumerate() {
        let row = &occurrence.occurrence;
        let identity = crate::OccurrenceIdentity::new(row, occurrence.source_period());
        let mut notice = None;
        for at in row.locators() {
            let key = crate::OccurrenceKey::new(identity.clone(), at);
            for value in by_occurrence.get(&key).into_iter().flatten() {
                match value {
                    apply::MetadataValue::Sets(sets) => {
                        if let Some(variable) = occurrence.variable {
                            resolved.variables[variable].sets.clone_from(sets);
                        }
                    }
                    apply::MetadataValue::Facets { facets, at } => {
                        if let Some(variable) = occurrence.variable {
                            let target = &mut resolved.variables[variable];
                            if !target.facets.is_empty() && target.facets != *facets {
                                return Err(format!(
                                    "{}:{}: set-facet-conflict: different facets reach variable {:?}",
                                    at.input, at.at, target.slug
                                ));
                            }
                            target.facets.clone_from(facets);
                            target.facets_at = Some(at.clone());
                        }
                    }
                    apply::MetadataValue::Tags(tags) => {
                        if let Some(variable) = occurrence.variable {
                            resolved.variables[variable].tags.clone_from(tags);
                        }
                    }
                    apply::MetadataValue::Description { text, at } => {
                        if let Some(variable) = occurrence.variable {
                            one_per_variable(
                                &mut descriptions,
                                (variable, &resolved.variables[variable].slug),
                                (text.as_str(), at),
                                "variable-description-conflict",
                                "descriptions",
                            )?;
                            resolved.variables[variable].description = Some(text.clone());
                        }
                    }
                    apply::MetadataValue::DateEncoding { encoding, at } => {
                        // The resolver drops an encoding its column cannot hold.
                        if row.date_encoding.is_none() {
                            return Err(encoding_refusal(
                                &resolved.variables,
                                occurrence,
                                *encoding,
                                at,
                            ));
                        }
                    }
                    apply::MetadataValue::SpecialValues { values, at } => {
                        if let Some(variable) = occurrence.variable {
                            one_per_variable(
                                &mut special_values,
                                (variable, &resolved.variables[variable].slug),
                                (values.as_slice(), at),
                                "variable-special-values-conflict",
                                "special values",
                            )?;
                        }
                    }
                    apply::MetadataValue::CodeSpelling(spelling) => {
                        if let Some(variable) = occurrence.variable {
                            resolved.variables[variable].code_spelling = Some(*spelling);
                        }
                    }
                    apply::MetadataValue::Notice(message) => notice = Some((*message).clone()),
                }
            }
        }
        if let Some(message) = notice {
            resolved.findings.push(crate::Finding {
                code: "C0:curated-notice",
                severity: "notice",
                subject: crate::Subject::Occurrence(index),
                period: occurrence.period.clone(),
                message,
            });
        }
    }
    for (variable, (values, at)) in special_values {
        attach_special_values(resolved, variable, values, at)?;
    }
    Ok(())
}

/// Record a variable-level fact, refusing a second one that differs.
fn one_per_variable<'a, T: PartialEq + ?Sized>(
    seen: &mut BTreeMap<usize, (&'a T, &'a Locator)>,
    (variable, slug): (usize, &str),
    (value, at): (&'a T, &'a Locator),
    code: &str,
    what: &str,
) -> Result<(), String> {
    match seen.insert(variable, (value, at)) {
        Some((previous, first_at)) if previous != value => Err(format!(
            "{}:{}: {code}: variable {slug:?} has different {what}; first at {}:{}; different meanings require separate variables",
            at.input, at.at, first_at.input, first_at.at
        )),
        _ => Ok(()),
    }
}

/// The refusal for a curated encoding its column cannot hold. Where the row states no type
/// or length of its own, its segment's is what cannot hold it.
fn encoding_refusal(
    variables: &[crate::Variable],
    occurrence: &crate::ResolvedOccurrence,
    encoding: Encoding,
    at: &Locator,
) -> String {
    let row = &occurrence.occurrence;
    let segment = occurrence
        .variable
        .zip(occurrence.segment)
        .map(|(v, s)| &variables[v].segments[s]);
    let dtype = crate::published_dtype(row.dtype.as_deref())
        .or_else(|| crate::published_dtype(segment.and_then(|s| s.dtype.as_deref())));
    let length = row
        .length
        .or_else(|| segment.and_then(|s| s.length))
        .map_or_else(String::new, |l| format!(" and length {l}"));
    format!(
        "{}:{}: date-encoding-storage: column {:?} of type {}{length} cannot hold {}",
        at.input,
        at.at,
        row.column,
        dtype.unwrap_or("unknown"),
        encoding.as_str(),
    )
}

/// A variable's special values, each held by one of its date columns: a native date, or a
/// column with a stated encoding.
fn attach_special_values(
    resolved: &mut crate::Resolved,
    variable: usize,
    values: &[SpecialValue],
    at: &Locator,
) -> Result<(), String> {
    let columns: Vec<_> = resolved
        .occurrences
        .iter()
        .filter(|o| o.variable == Some(variable) && o.status == "used")
        .map(|o| &o.occurrence)
        .collect();
    if let Some(value) = values.iter().find(|value| {
        !columns.iter().any(|c| {
            let dtype = crate::published_dtype(c.dtype.as_deref());
            value.fits(dtype, c.length, c.date_encoding)
        })
    }) {
        return Err(format!(
            "{}:{}: special-value-storage: no date column of variable {:?} can hold {:?}; a text or number column needs a date encoding first",
            at.input, at.at, resolved.variables[variable].slug, value.code
        ));
    }
    resolved.variables[variable].special_values = values.to_vec();
    Ok(())
}

/// A presentation statement that cannot apply to the final variable memberships.
pub struct PresentationRefusal {
    pub at: Locator,
    pub message: String,
}

/// Check every presentation statement after all memberships and identities resolve.
/// The build boundary removes refused statements and reevaluates the remaining curation.
#[must_use]
pub fn validate_set_presentation(
    registers: &[crate::Resolved],
    sets: &[apply::SetPresentation],
) -> Vec<PresentationRefusal> {
    let mut refusals = Vec::new();
    for set in sets {
        let exists = registers.iter().any(|r| {
            r.register.provider == set.provider
                && r.register.register == set.register
                && r.variables.iter().any(|v| v.sets.contains(&set.slug))
        });
        if !exists {
            refusals.push(PresentationRefusal {
                at: set.at.clone(),
                message: format!(
                    "set-member-missing: set {:?} has no final members",
                    set.slug
                ),
            });
        }
    }
    for register in registers {
        for variable in &register.variables {
            let Some(at) = &variable.facets_at else {
                continue;
            };
            let mut memberships = variable.sets.iter();
            let name = match (memberships.next(), memberships.next()) {
                (Some(name), None) => name,
                (None, _) => {
                    refusals.push(PresentationRefusal {
                        at: at.clone(),
                        message: format!(
                            "set-facet-nonmember: variable {:?} is not a set member",
                            variable.slug
                        ),
                    });
                    continue;
                }
                (_, Some(_)) => {
                    refusals.push(PresentationRefusal {
                        at: at.clone(),
                        message: format!(
                            "set-facet-multiple-sets: facets require one set for variable {:?}",
                            variable.slug
                        ),
                    });
                    continue;
                }
            };
            let axes = sets
                .iter()
                .filter(|s| {
                    s.provider == register.register.provider
                        && s.register == register.register.register
                        && s.slug == *name
                })
                .flat_map(|s| &s.axes)
                .map(|a| a.id.as_str())
                .collect::<BTreeSet<_>>();
            if let Some(axis) = variable
                .facets
                .keys()
                .find(|axis| !axes.contains(axis.as_str()))
            {
                refusals.push(PresentationRefusal {
                    at: at.clone(),
                    message: format!("set-axis-undeclared: set {:?} does not declare axis {:?} for variable {:?}", name, axis, variable.slug),
                });
            }
        }
    }
    refusals
}
