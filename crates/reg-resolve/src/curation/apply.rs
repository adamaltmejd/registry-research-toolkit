//! Apply source-shaped curation before the ordinary resolver sees the frame.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use reg_core::manifest::{CodeSpelling, Encoding};
use reg_core::{Interval, SpecialValue};
use reg_frame::address::{Address, GuardField, PeriodSet};
use reg_frame::statement::{AssertFact, Statement, frame_field};
use reg_frame::{Locator, Occurrence, Record, ValueSet, bounds};
use serde_json::{Value, json};

use super::{Premise, stated_fields};
use crate::Ledger;

/// A curated winner, at the final frame coordinate, for the existing override table.
#[derive(Debug, Clone)]
pub struct Change {
    pub kind: String,
    pub locator: Locator,
    pub identity: Option<crate::OccurrenceIdentity>,
    pub provider: Option<String>,
    pub register: Option<String>,
    pub table: Option<String>,
    pub release: Option<String>,
    pub period: Option<Interval>,
    pub field: String,
    pub value: Option<String>,
    pub source_value: Option<String>,
    /// An adopted `set type = "decimal"`, which the integer-code rule leaves alone. An
    /// `assert` states a delivery, so its type is read like a source record's.
    pub pins_type: bool,
    /// A `set` statement's value for an occurrence, not a delivery an `assert` states.
    pub by_set: bool,
}

/// A classification family's served facts, read from its versions' entries.
pub struct FamilyFacts<'a> {
    pub name: &'a str,
    pub description: Option<&'a str>,
    pub publisher: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct Classification {
    pub family: String,
    pub version: String,
    pub valueset: String,
    pub locator: Locator,
    pub period: Interval,
    pub name: Option<String>,
    pub family_name: Option<String>,
    pub family_description: Option<String>,
    pub part: Option<String>,
    pub publisher: Option<String>,
    pub succeeds: Vec<String>,
    pub sentinel_codes: Option<BTreeSet<String>>,
}

impl Classification {
    /// Effective served family facts, shared by versions and inline assertions.
    #[must_use]
    pub fn family_facts<'a>(classes: &'a [Self], family: &'a str) -> FamilyFacts<'a> {
        let versions = || classes.iter().filter(|c| c.family == family);
        FamilyFacts {
            name: versions()
                .find_map(|c| c.family_name.as_deref())
                .unwrap_or(family),
            description: versions().find_map(|c| c.family_description.as_deref()),
            publisher: versions().find_map(|c| c.publisher.as_deref()),
        }
    }

    /// Facts emitted in classification tables and curated succession relations.
    #[must_use]
    pub fn facts(&self, classes: &[Self]) -> BTreeMap<String, Value> {
        let family = Self::family_facts(classes, &self.family);
        let mut facts = BTreeMap::from([
            ("family".into(), json!(self.family)),
            ("version".into(), json!(self.version)),
            ("valueset".into(), json!(self.valueset)),
            (
                "name".into(),
                json!(self.name.as_deref().unwrap_or(&self.version)),
            ),
            ("family_name".into(), json!(family.name)),
            ("family_description".into(), json!(family.description)),
            ("part".into(), json!(self.part)),
            ("publisher".into(), json!(family.publisher)),
            ("period".into(), json!(self.period)),
            ("succeeds".into(), json!(self.succeeds)),
        ]);
        if let Some(codes) = &self.sentinel_codes {
            facts.insert("sentinel_codes".into(), json!(codes));
        }
        facts
    }
}

/// Shared construction for hand-authored assertions and inventory reader references.
///
/// # Errors
/// The statement is not a classification assertion or has disjoint existence periods.
pub fn classification(statement: &Statement, at: &Locator) -> Result<Classification, String> {
    let Statement::Assert {
        subject,
        fact: AssertFact::ClassificationVersion {
            family, version, ..
        },
        ..
    } = statement
    else {
        return Err("classification construction requires assert classification-version".into());
    };
    let p = match subject {
        Address::Occurrence {
            periods: Some(p), ..
        } => p.intervals(),
        _ => vec![bounds(None, None)],
    };
    if p.len() != 1 {
        return Err("assert classification version requires one contiguous period".into());
    }
    let set = asserted_value_set(statement, at)
        .ok_or("classification construction requires asserted items")?;
    Ok(Classification {
        family: family.clone(),
        version: version.clone(),
        valueset: set.hash,
        locator: at.clone(),
        period: p[0].clone(),
        name: None,
        family_name: None,
        family_description: None,
        part: None,
        publisher: None,
        succeeds: Vec::new(),
        sentinel_codes: None,
    })
}

/// Typed curation facts that need the occurrence's resolved variable or subject.
#[derive(Debug, Clone)]
pub enum MetadataValue {
    Sets(BTreeSet<String>),
    Tags(BTreeSet<String>),
    Facets {
        facets: BTreeMap<String, reg_frame::statement::MemberFacet>,
        at: Locator,
    },
    Description {
        text: String,
        at: Locator,
    },
    /// A curated encoding, checked against the column once its type is final.
    DateEncoding {
        encoding: Encoding,
        at: Locator,
    },
    SpecialValues {
        values: Vec<SpecialValue>,
        at: Locator,
    },
    CodeSpelling(CodeSpelling),
    Notice(String),
}

#[derive(Debug, Clone)]
pub struct Metadata {
    pub key: crate::OccurrenceKey,
    pub value: MetadataValue,
}

/// Presentation attached to an ordinary locked set statement.
#[derive(Debug, Clone)]
pub struct SetPresentation {
    pub provider: String,
    pub register: String,
    pub slug: String,
    pub label: Option<String>,
    pub description: Option<String>,
    pub axes: Vec<reg_frame::statement::SetAxis>,
    pub at: Locator,
}

#[derive(Debug, Default)]
pub struct Applied {
    pub sets: Vec<SetPresentation>,
    /// The input records the statement replaces, by position, and the records it adds
    /// after them: the input is never copied whole.
    pub edits: BTreeMap<usize, Record>,
    pub appended: Vec<Record>,
    pub changes: Vec<Change>,
    pub classifications: Vec<Classification>,
    pub assignments: BTreeMap<crate::OccurrenceKey, String>,
    pub metadata: Vec<Metadata>,
    /// Complete sentinel declarations for shared value sets, without changing hashes.
    pub sentinels: BTreeMap<String, BTreeSet<String>>,
    /// Each code list `set value_set_drop` shortened, as (new hash, hash before): the new
    /// list keeps the names of the old one.
    pub shortened: BTreeSet<(String, String)>,
}

/// `records`, an application's input, with its `edits` in place.
pub fn edited<'a>(
    records: &'a [Record],
    edits: &'a BTreeMap<usize, Record>,
) -> impl Iterator<Item = &'a Record> {
    records
        .iter()
        .enumerate()
        .map(|(i, record)| edits.get(&i).unwrap_or(record))
}

/// Validate a set-wide sentinel declaration without changing the set's identity.
///
/// # Errors
/// A declared code is absent from the addressed value set.
pub fn validate_sentinels(
    hash: &str,
    items: &[reg_frame::Item],
    codes: &BTreeSet<String>,
) -> Result<(), String> {
    if let Some(code) = codes
        .iter()
        .find(|code| !items.iter().any(|item| &item.code == *code))
    {
        return Err(format!(
            "sentinel-code-missing: code {code:?} is not in value set {hash}"
        ));
    }
    Ok(())
}

/// Assign variables against one immutable phase snapshot without copying its facts.
pub struct AssignmentPhase<'a> {
    records: &'a [Record],
    context: crate::OccurrenceContext<'a>,
    locators: BTreeMap<&'a Locator, Vec<usize>>,
}

impl<'a> AssignmentPhase<'a> {
    #[must_use]
    pub fn new(records: &'a [Record]) -> Self {
        let mut locators = BTreeMap::<_, Vec<_>>::new();
        for (index, record) in records.iter().enumerate() {
            if let Record::Occurrence(row) = record {
                for at in row.locators() {
                    locators.entry(at).or_default().push(index);
                }
            }
        }
        Self {
            records,
            context: crate::OccurrenceContext::new(records),
            locators,
        }
    }

    /// Return assignment/provenance changes only; the source records stay unchanged.
    ///
    /// # Errors
    /// The statement is not a pure variable assignment or its source cannot serialize.
    ///
    /// # Panics
    /// Only if a typed frame record stops serializing to its declared JSON shape.
    pub fn apply(&self, statement: &Statement, premise: &Premise) -> Result<Applied, String> {
        let Statement::Set { fields, .. } = statement else {
            return Err("assignment phase requires set variable".into());
        };
        let Some(variable) = fields
            .variable
            .as_deref()
            .filter(|_| fields.table.is_none())
        else {
            return Err("assignment phase requires set variable without set table".into());
        };
        let candidates = premise
            .subjects
            .iter()
            .flat_map(|p| self.locators.get(&p.locator).into_iter().flatten().copied())
            .collect::<BTreeSet<_>>();
        let mut out = Applied::default();
        for index in candidates {
            let record = &self.records[index];
            let Record::Occurrence(row) = record else {
                unreachable!("locator index contains occurrences")
            };
            let value = tree(record);
            if premise.subjects.iter().any(|p| {
                matches_occurrence(
                    &p.fields,
                    std::slice::from_ref(&p.locator),
                    row,
                    &value,
                    &self.context,
                )
            }) {
                let period = span(&value, self.records, &self.context)?;
                assign(
                    &mut out.assignments,
                    &mut out.changes,
                    &self.context,
                    row,
                    &value,
                    variable,
                    period,
                )?;
            }
        }
        Ok(out)
    }
}

/// Define an asserted code list before applying occurrences that consume its hash.
/// Subject attachment and provenance remain part of the statement's application.
#[must_use]
pub fn asserted_value_set(statement: &Statement, at: &Locator) -> Option<ValueSet> {
    match statement {
        Statement::Assert {
            fact: AssertFact::ValueSet { items } | AssertFact::ClassificationVersion { items, .. },
            ..
        } => Some(ValueSet::new(items.clone(), None, at.clone())),
        _ => None,
    }
}

fn tree(record: &Record) -> Value {
    serde_json::to_value(record).expect("frame record serializes")
}

fn text<'a>(value: &'a Value, field: &str) -> Option<&'a str> {
    value.get(field).and_then(Value::as_str)
}

fn locator(value: &Value) -> Locator {
    serde_json::from_value(value["locator"].clone()).expect("frame locator")
}

/// Render a field for stored curation provenance.
#[must_use]
pub fn rendered(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        v => Some(v.to_string()),
    }
}

fn span(
    value: &Value,
    records: &[Record],
    context: &crate::OccurrenceContext<'_>,
) -> Result<Interval, String> {
    if let Record::Occurrence(row) = decode(value.clone())? {
        return Ok(context.period(&row).unwrap_or_else(|| bounds(None, None)));
    }
    let register = records.iter().find_map(|r| match r {
        Record::Register(r)
            if value["provider"] == r.provider && value["register"] == r.register =>
        {
            Some(r)
        }
        _ => None,
    });
    Ok(bounds(
        text(value, "from").or_else(|| register.and_then(|r| r.from.as_deref())),
        text(value, "to").or_else(|| register.and_then(|r| r.to.as_deref())),
    ))
}

fn matches_occurrence(
    fields: &BTreeMap<String, Value>,
    locators: &[Locator],
    row: &Occurrence,
    value: &Value,
    context: &crate::OccurrenceContext<'_>,
) -> bool {
    crate::OccurrenceIdentity::from_fields(fields)
        .is_some_and(|identity| identity == context.identity(row))
        && (locators.contains(&row.locator) || row.also.iter().any(|at| locators.contains(at)))
        && [("label", "label"), ("type", "dtype"), ("unit", "unit")]
            .iter()
            .all(|(field, raw)| {
                fields
                    .get(*field)
                    .is_none_or(|expected| expected == &value[*raw])
            })
}

fn change(
    context: &crate::OccurrenceContext<'_>,
    value: &Value,
    field: &str,
    winning: &Value,
    losing: &Value,
    period: Option<Interval>,
) -> Result<Change, String> {
    let kind = text(value, "kind").expect("record kind");
    let identity = if kind == "occurrence" {
        let Record::Occurrence(row) = decode(value.clone())? else {
            unreachable!()
        };
        Some(context.identity(&row))
    } else {
        None
    };
    Ok(Change {
        identity,
        kind: if kind == "value_set" {
            "valueset"
        } else {
            kind
        }
        .into(),
        locator: locator(value),
        provider: text(value, "provider").map(str::to_owned),
        register: text(value, "register").map(str::to_owned),
        table: text(value, "table").map(str::to_owned),
        release: text(value, "release").map(str::to_owned),
        period: if kind == "value_set" { None } else { period },
        field: reg_frame::statement::curation_field(field).into(),
        value: rendered(winning),
        source_value: rendered(losing),
        pins_type: false,
        by_set: false,
    })
}

fn assign(
    assignments: &mut BTreeMap<crate::OccurrenceKey, String>,
    changes: &mut Vec<Change>,
    context: &crate::OccurrenceContext<'_>,
    row: &Occurrence,
    value: &Value,
    variable: &str,
    period: Interval,
) -> Result<(), String> {
    assignments.insert(
        crate::OccurrenceKey::new(context.identity(row), &row.locator),
        variable.into(),
    );
    changes.push(change(
        context,
        value,
        "variable",
        &json!(variable),
        &Value::Null,
        Some(period),
    )?);
    Ok(())
}

fn decode(value: Value) -> Result<Record, String> {
    serde_json::from_value(value).map_err(|e| format!("asserted frame: {e}"))
}

fn table_handles(records: &[Record]) -> impl Iterator<Item = &str> {
    records.iter().filter_map(|record| match record {
        Record::Table(table) => Some(table.table.as_str()),
        Record::Occurrence(occurrence) => Some(occurrence.table.as_str()),
        Record::Release(release) => Some(release.table.as_str()),
        _ => None,
    })
}

pub(super) fn table_handle(
    records: &[Record],
    ledger: &Ledger,
    slug: &str,
) -> Result<String, String> {
    let register = records.iter().find_map(|r| match r {
        Record::Register(r) => Some(r.register.as_str()),
        _ => None,
    });
    let candidates: BTreeSet<_> = table_handles(records)
        .filter(|handle| ledger.handle_slug(handle, register.unwrap_or_default()) == slug)
        .map(str::to_owned)
        .collect();
    match candidates.len() {
        0 => Ok(slug.into()),
        1 => Ok(candidates.into_iter().next().expect("one handle")),
        _ => Err(format!("ambiguous table slug {slug:?}")),
    }
}

fn frame_guard_field(field: GuardField) -> &'static str {
    match field {
        GuardField::Key => "source_key",
        field => reg_frame::statement::frame_field(field.name()),
    }
}

fn assert_fields(
    fields: &reg_frame::statement::AssertFields,
    supported: &[&str],
) -> Result<BTreeMap<String, Value>, String> {
    let fields = stated_fields(fields);
    for field in fields.keys() {
        if !supported.contains(&field.as_str()) {
            return Err(format!(
                "assert {field:?} is not a source-shaped field for this entity"
            ));
        }
    }
    Ok(fields)
}

/// Apply one already-reviewed statement. This stage does no IO and never accepts a
/// premise; the caller supplies the lock-checked premise and statement location.
///
/// # Errors
/// Unsupported source shapes, missing parent coordinates or conflicting source facts.
///
/// # Panics
/// Only if a typed frame record stops serializing to its declared JSON shape.
#[allow(clippy::too_many_lines)]
pub fn apply(
    records: &[Record],
    ledger: &Ledger,
    statement: &Statement,
    at: &Locator,
    premise: &Premise,
) -> Result<Applied, String> {
    let context = crate::OccurrenceContext::new(records);
    let mut out = Applied::default();
    match statement {
        Statement::Set {
            subject: Address::Set(slug),
            fields,
            ..
        } => {
            let source = premise
                .subjects
                .first()
                .ok_or("set: statement requires an existing register")?;
            let provider = source
                .fields
                .get("provider")
                .and_then(Value::as_str)
                .ok_or("set provider missing")?
                .to_owned();
            let register = source
                .fields
                .get("register")
                .and_then(Value::as_str)
                .ok_or("set register missing")?
                .to_owned();
            out.sets.push(SetPresentation {
                provider: provider.clone(),
                register: register.clone(),
                slug: slug.clone(),
                label: fields.label.clone(),
                description: fields.description.clone(),
                axes: fields.axes.clone().unwrap_or_default(),
                at: at.clone(),
            });
            for (field, value) in stated_fields(fields) {
                out.changes.push(Change {
                    kind: "set".into(),
                    locator: source.locator.clone(),
                    identity: None,
                    provider: Some(provider.clone()),
                    register: Some(register.clone()),
                    table: Some(slug.clone()),
                    release: None,
                    period: None,
                    field,
                    value: rendered(&value),
                    source_value: None,
                    pins_type: false,
                    by_set: false,
                });
            }
        }
        Statement::Set {
            subject: Address::Release { .. },
            fields,
            ..
        } if fields.table.is_some() => {
            let target = table_handle(records, ledger, fields.table.as_ref().expect("table set"))?;
            if !table_handles(records).any(|handle| handle == target) {
                return Err("set table requires an existing table; assert the table first".into());
            }
            move_release(records, &target, premise, &mut out)?;
        }
        Statement::Set { fields, .. } if fields.table.is_some() || fields.variable.is_some() => {
            let target_handle = fields
                .table
                .as_ref()
                .map(|target| table_handle(records, ledger, target))
                .transpose()?;
            if let Some(target) = &target_handle
                && !table_handles(records).any(|handle| handle == target)
            {
                return Err("set table requires an existing table; assert the table first".into());
            }
            for (index, record) in records.iter().enumerate() {
                let Record::Occurrence(row) = record else {
                    continue;
                };
                let value = tree(record);
                let selected = premise.subjects.iter().any(|p| {
                    matches_occurrence(
                        &p.fields,
                        std::slice::from_ref(&p.locator),
                        row,
                        &value,
                        &context,
                    )
                });
                if !selected {
                    continue;
                }
                let period = span(&value, records, &context)?;
                let mut row = Cow::Borrowed(row);
                if let Some(target_handle) = &target_handle
                    && row.table != *target_handle
                {
                    let row = row.to_mut();
                    if let Some(handle) = &row.release {
                        let release = records
                            .iter()
                            .find_map(|r| match r {
                                Record::Release(r)
                                    if r.provider == row.provider
                                        && r.register == row.register
                                        && r.table == row.table
                                        && r.release == *handle =>
                                {
                                    Some(r)
                                }
                                _ => None,
                            })
                            .ok_or("set table occurrence names an unknown release")?;
                        if crate::placed(release).is_none() {
                            return Err(
                                "set table cannot detach an unplaced release; set its period first"
                                    .into(),
                            );
                        }
                        if !row.population_valuesets.is_empty() {
                            return Err("set table cannot detach population-specific value sets from their release".into());
                        }
                        row.release = None;
                    }
                    row.table.clone_from(target_handle);
                    row.from = Some(period.0.clone());
                    row.to = Some(period.1.clone());
                    let moved = tree(&Record::Occurrence(row.clone()));
                    check_table_coverage(&moved, &period, records)?;
                    let identity = context.identity(row);
                    if records.iter().any(|record| {
                        matches!(record, Record::Occurrence(existing)
                            if existing.locator == row.locator
                                && existing.label == row.label
                                && context.identity(existing) == identity)
                    }) {
                        return Err(format!(
                            "set table would collide with an existing occurrence in destination table {target_handle:?}"
                        ));
                    }
                    for field in ["table", "release"] {
                        if moved[field] != value[field] {
                            out.changes.push(change(
                                &context,
                                &moved,
                                field,
                                &moved[field],
                                &value[field],
                                Some(period.clone()),
                            )?);
                        }
                    }
                    if moved["from"] != value["from"] || moved["to"] != value["to"] {
                        out.changes.push(change(
                            &context,
                            &moved,
                            "period",
                            &json!(period),
                            &json!(period),
                            Some(period.clone()),
                        )?);
                    }
                }
                if let Some(variable) = &fields.variable {
                    let value = tree(&Record::Occurrence(row.as_ref().clone()));
                    assign(
                        &mut out.assignments,
                        &mut out.changes,
                        &context,
                        &row,
                        &value,
                        variable,
                        period,
                    )?;
                }
                if let Cow::Owned(row) = row {
                    out.edits.insert(index, Record::Occurrence(row));
                }
            }
        }
        Statement::Set { fields, .. } => {
            let window = super::classification_window_scope(statement);
            apply_fields(records, fields, window, at, premise, &context, &mut out)?;
        }
        Statement::Assert { subject, fact, .. } => {
            let register = records
                .iter()
                .find_map(|r| match r {
                    Record::Register(r) => Some(r),
                    _ => None,
                })
                .ok_or("assert requires an existing register")?;
            let (table, scope) = match subject {
                Address::Table(t) | Address::Release { table: t, .. } => {
                    (table_handle(records, ledger, t)?, None)
                }
                Address::Occurrence {
                    table, periods: p, ..
                } => (
                    table_handle(records, ledger, table)?,
                    p.as_ref().map(PeriodSet::intervals),
                ),
                Address::Variable(_) | Address::TableVariable { .. } | Address::Set(_) => {
                    return Err(
                        "assert requires a source table, release or occurrence address".into(),
                    );
                }
            };
            let mut value = match fact {
                AssertFact::Table { fields } => {
                    if !matches!(subject, Address::Table(_)) {
                        return Err("assert table requires a table address".into());
                    }
                    let fields = assert_fields(fields, &["name", "description", "coverage"])?;
                    let mut value = json!({"kind":"table","provider":register.provider,"register":register.register,"table":table,"name":null,"description":null,"from":null,"to":null,"cadence":null,"locator":at});
                    fill_fields(&mut value, fields)?;
                    value
                }
                AssertFact::Occurrence { fields } => {
                    let Address::Occurrence {
                        spellings, guards, ..
                    } = subject
                    else {
                        return Err("assert occurrence requires an occurrence address".into());
                    };
                    if spellings.len() != 1 {
                        return Err("assert occurrence requires one spelling".into());
                    }
                    let fields = assert_fields(
                        fields,
                        &[
                            "label",
                            "definition",
                            "unit",
                            "type",
                            "length",
                            "sensitive",
                            "identifier",
                            "spelling",
                        ],
                    )?;
                    let mut value = json!({"kind":"occurrence","provider":register.provider,"register":register.register,"table":table,"release":null,"column":if spellings[0] == "<none>" { "" } else { &spellings[0] },"source_key":format!("stmt:{}",statement.scoped_identity(&register.provider, &register.register)),"from":null,"to":null,"label":null,"definition":null,"operational_definition":null,"unit":null,"dtype":null,"length":null,"valueset":null,"population_valuesets":[],"coded":null,"code_system":null,"sensitive":null,"identifier":null,"locator":at,"also":[],"conflicts":[]});
                    for guard in guards {
                        let field = frame_guard_field(guard.field);
                        value[field] = json!(guard.value);
                    }
                    fill_fields(&mut value, fields)?;
                    let column = text(&value, "column").unwrap_or_default();
                    let spelling = if spellings[0] == "<none>" {
                        ""
                    } else {
                        &spellings[0]
                    };
                    // A stated `spelling` is the delivered form of the subject's fold, so it
                    // is never blank or `<none>` under a column subject.
                    if reg_core::fold_identity(column) != spelling {
                        return Err("assert occurrence spelling differs from its subject".into());
                    }
                    for guard in guards {
                        let field = frame_guard_field(guard.field);
                        if text(&value, field) != Some(guard.value.as_str()) {
                            return Err(
                                "assert occurrence fact contradicts its subject guard".into()
                            );
                        }
                    }
                    value
                }
                AssertFact::Release { name, period } => {
                    if !table_handles(records).any(|handle| handle == table) {
                        return Err(
                            "assert release requires an existing table; assert the table first"
                                .into(),
                        );
                    }
                    let Address::Release { handle, .. } = subject else {
                        return Err("assert release requires a release address".into());
                    };
                    if records.iter().any(|r| matches!(r,Record::Release(r) if r.table == table && r.release == *handle)) { return Err("assert release cannot replace a source release; use set".into()); }
                    let p = period.intervals();
                    if p.len() != 1 {
                        return Err("assert release requires one contiguous period".into());
                    }
                    json!({"kind":"release","provider":register.provider,"register":register.register,"table":table,"release":handle,"name":name,"description":null,"from":p[0].0,"to":p[0].1,"grain":"span","edition":"unstated","qualifier":null,"populations":[],"locator":at})
                }
                AssertFact::ValueSet { .. } | AssertFact::ClassificationVersion { .. } => {
                    let set = asserted_value_set(statement, at).expect("code-list assertion");
                    if let AssertFact::ClassificationVersion {
                        family, version, ..
                    } = fact
                    {
                        let class = classification(statement, at)?;
                        let p = [class.period.clone()];
                        out.classifications.push(class);
                        for (field, winning) in [
                            ("family", json!(family)),
                            ("version", json!(version)),
                            ("value_set", json!(set.hash)),
                            ("period", json!(p[0])),
                        ] {
                            out.changes.push(Change {
                                identity: None,
                                kind: "class_version".into(),
                                locator: at.clone(),
                                provider: None,
                                register: None,
                                table: None,
                                release: None,
                                period: Some(p[0].clone()),
                                field: field.into(),
                                value: rendered(&winning),
                                source_value: None,
                                pins_type: false,
                                by_set: false,
                            });
                        }
                    } else {
                        attach_valueset(records, &mut out, subject, ledger, &set.hash)?;
                    }
                    tree(&Record::ValueSet(set))
                }
            };
            let own_scope = if text(&value, "kind") == Some("occurrence")
                && value["from"].is_null()
                && value["to"].is_null()
            {
                scope.clone()
            } else {
                None
            };
            let spans = match own_scope {
                Some(spans) => spans,
                None => vec![span(&value, records, &context)?],
            };
            for p in spans {
                if text(&value, "kind") == Some("occurrence") {
                    if records.iter().any(|record| {
                        let Record::Occurrence(row) = record else {
                            return false;
                        };
                        context.period(row).is_some_and(|existing| {
                            !reg_core::overlap(&[existing], std::slice::from_ref(&p)).is_empty()
                        }) && premise.subjects.iter().any(|source| {
                            matches_occurrence(
                                &source.fields,
                                std::slice::from_ref(&source.locator),
                                row,
                                &tree(record),
                                &context,
                            )
                        })
                    }) {
                        return Err(
                            "assert occurrence cannot replace a source occurrence; use set".into(),
                        );
                    }
                    if !table_handles(records).any(|handle| handle == table) {
                        return Err(
                            "assert occurrence requires an existing table; assert the table first"
                                .into(),
                        );
                    }
                    if value["release"].is_null() {
                        value["from"] = json!(p.0);
                        value["to"] = json!(p.1);
                    } else {
                        let release = records
                            .iter()
                            .find_map(|r| match r {
                                Record::Release(r)
                                    if value["provider"] == r.provider
                                        && value["register"] == r.register
                                        && r.table == table
                                        && Some(r.release.as_str()) == text(&value, "release") =>
                                {
                                    Some(r)
                                }
                                _ => None,
                            })
                            .ok_or("assert occurrence names an unknown release")?;
                        let release_period = crate::placed(release);
                        if (scope.is_some() || !value["from"].is_null() || !value["to"].is_null())
                            && (release_period.as_ref() != Some(&p)
                                || text(&value, "from").is_some_and(|from| {
                                    release_period.as_ref().is_none_or(|p| from != p.0)
                                })
                                || text(&value, "to").is_some_and(|to| {
                                    release_period.as_ref().is_none_or(|p| to != p.1)
                                }))
                        {
                            return Err(
                                "assert occurrence period differs from its source release".into()
                            );
                        }
                        value["from"] = Value::Null;
                        value["to"] = Value::Null;
                    }
                    check_table_coverage(&value, &p, records)?;
                }
                if text(&value, "kind") == Some("table")
                    && let Some(index) = records.iter().position(|r| {
                        let existing = tree(r);
                        text(&existing, "kind") == Some("table")
                            && ["provider", "register", "table"]
                                .iter()
                                .all(|f| existing[*f] == value[*f])
                    })
                {
                    let mut existing = tree(&records[index]);
                    let previous_period = json!([existing["from"], existing["to"]]);
                    for (field, winning) in value.as_object().expect("table object") {
                        if winning.is_null()
                            || matches!(
                                field.as_str(),
                                "kind" | "locator" | "provider" | "register" | "table"
                            )
                        {
                            continue;
                        }
                        if existing[field] == *winning {
                            continue;
                        }
                        if !existing[field].is_null() {
                            return Err(format!(
                                "assert table cannot replace source {field}; use set"
                            ));
                        }
                        existing[field] = winning.clone();
                        if !matches!(field.as_str(), "from" | "to") {
                            out.changes.push(change(
                                &context,
                                &existing,
                                field,
                                winning,
                                &Value::Null,
                                Some(p.clone()),
                            )?);
                        }
                    }
                    let final_period = json!([existing["from"], existing["to"]]);
                    if final_period != previous_period {
                        out.changes.push(change(
                            &context,
                            &existing,
                            "period",
                            &final_period,
                            &previous_period,
                            Some(p.clone()),
                        )?);
                    }
                    out.edits.insert(index, decode(existing)?);
                    continue;
                }
                // A new source-shaped fact owns every stated field, including its
                // coordinates. Nulls state no value and therefore have no winner.
                for (field, winning) in value.as_object().expect("record object") {
                    if !winning.is_null()
                        && !matches!(
                            field.as_str(),
                            "kind" | "locator" | "also" | "conflicts" | "from" | "to"
                        )
                    {
                        out.changes.push(change(
                            &context,
                            &value,
                            field,
                            winning,
                            &Value::Null,
                            Some(p.clone()),
                        )?);
                    }
                }
                if !value["from"].is_null() || !value["to"].is_null() {
                    out.changes.push(change(
                        &context,
                        &value,
                        "period",
                        &json!(p),
                        &Value::Null,
                        Some(p.clone()),
                    )?);
                }
                let record = decode(value.clone())?;
                // The only edits made before this push are to occurrences, under a value
                // set assertion, so none can equal the record.
                if !records.contains(&record) && !out.appended.contains(&record) {
                    out.appended.push(record);
                }
            }
        }
        Statement::Link { .. } => {}
    }
    Ok(out)
}

/// Move a whole release, with every occurrence and gap marker attached to it, to
/// `target`. The rows stay attached, so editions, cadence and gaps follow the release.
fn move_release(
    records: &[Record],
    target: &str,
    premise: &Premise,
    out: &mut Applied,
) -> Result<(), String> {
    let [subject] = &premise.subjects[..] else {
        return Err("set table on a release selects exactly one release".into());
    };
    let index = records
        .iter()
        .position(|record| {
            matches!(record, Record::Release(_)) && selected_record_value(&tree(record), subject)
        })
        .ok_or("set table names an unknown release")?;
    let Record::Release(release) = &records[index] else {
        unreachable!("position matched a release")
    };
    // Already in place: no move, so the redundant-set check reports it.
    if release.table == target {
        return Ok(());
    }
    let period = crate::placed(release)
        .ok_or("set table cannot move an unplaced release; set its period first")?;
    if records.iter().any(|record| {
        matches!(record, Record::Release(r)
            if r.provider == release.provider
                && r.register == release.register
                && r.table == target
                && r.release == release.release)
    }) {
        return Err(format!(
            "set table would collide with release {:?} in destination table {target:?}",
            release.release
        ));
    }
    let attached = |row: &Occurrence| {
        row.provider == release.provider
            && row.register == release.register
            && row.table == release.table
            && row.release.as_deref() == Some(release.release.as_str())
    };
    let rows: Vec<usize> = records
        .iter()
        .enumerate()
        .filter(|&(i, record)| {
            i == index || matches!(record, Record::Occurrence(row) if attached(row))
        })
        .map(|(i, _)| i)
        .collect();
    for &i in &rows {
        let mut moved = records[i].clone();
        match &mut moved {
            Record::Release(row) => target.clone_into(&mut row.table),
            Record::Occurrence(row) => target.clone_into(&mut row.table),
            _ => unreachable!("rows are the release and its occurrences"),
        }
        out.edits.insert(i, moved);
    }
    check_table_coverage(&tree(&out.edits[&index]), &period, records)?;
    // Provenance names the rows at their new coordinate, with the moved release's period.
    let context = crate::OccurrenceContext::new(edited(records, &out.edits));
    for &i in &rows {
        let period = match &out.edits[&i] {
            Record::Occurrence(row) => context.period(row),
            _ => Some(period.clone()),
        };
        out.changes.push(change(
            &context,
            &tree(&out.edits[&i]),
            "table",
            &json!(target),
            &json!(release.table),
            period,
        )?);
    }
    Ok(())
}

/// A release `set table` moved: its source address before the move and its new table.
#[derive(Debug, Clone)]
pub struct ReleaseMove {
    provider: String,
    register: String,
    /// The register's name, folded as the link stage folds a `register_name` end.
    register_name: Option<String>,
    table: String,
    release: String,
    to: String,
}

impl ReleaseMove {
    fn names(&self, end: &reg_frame::Endpoint) -> bool {
        let register = names_register(end, &self.register, self.register_name.as_deref());
        // A release end names the release by key; an occurrence end (a variable end
        // with a column) names the release it sits in.
        let release = match end.kind.as_str() {
            "release" => end.key.as_deref(),
            "variable" if end.column.is_some() => end.release.as_deref(),
            _ => None,
        };
        end.provider == self.provider
            && register
            && end.table.as_deref() == Some(self.table.as_str())
            && release == Some(self.release.as_str())
    }
}

/// Whether `end` names the register `handle`, whose folded name is `name`.
fn names_register(end: &reg_frame::Endpoint, handle: &str, name: Option<&str>) -> bool {
    match (&end.register, &end.register_name) {
        (Some(stated), _) => stated == handle,
        (None, Some(stated)) => name == Some(&*reg_core::fold_identity(stated.trim())),
        (None, None) => false,
    }
}

/// The releases `after` holds in another table than `before`. A release keeps its
/// locator through a move.
#[must_use]
pub fn release_moves<'a>(
    before: &'a [Record],
    after: impl IntoIterator<Item = &'a Record>,
) -> Vec<ReleaseMove> {
    let placed: BTreeMap<_, _> = after
        .into_iter()
        .filter_map(|record| match record {
            Record::Release(r) => Some(((&r.provider, &r.register, &r.release, &r.locator), r)),
            _ => None,
        })
        .collect();
    before
        .iter()
        .filter_map(|record| {
            let Record::Release(old) = record else {
                return None;
            };
            let new = placed.get(&(&old.provider, &old.register, &old.release, &old.locator))?;
            (new.table != old.table).then(|| ReleaseMove {
                provider: old.provider.clone(),
                register: old.register.clone(),
                register_name: before.iter().find_map(|record| match record {
                    Record::Register(r)
                        if r.provider == old.provider && r.register == old.register =>
                    {
                        r.name
                            .as_deref()
                            .map(|name| reg_core::fold_identity(name.trim()))
                    }
                    _ => None,
                }),
                table: old.table.clone(),
                release: old.release.clone(),
                to: new.table.clone(),
            })
        })
        .collect()
}

/// Point source notices and document subjects that name a moved release, by register
/// handle or name, at its new table: they address it by table, so the link stage could
/// not resolve them.
pub fn follow_release_moves(moves: &[ReleaseMove], records: &mut [Record]) {
    if moves.is_empty() {
        return;
    }
    for record in records {
        let ends: Vec<&mut reg_frame::Endpoint> = match record {
            Record::Notice(notice) => vec![&mut notice.subject],
            Record::Doc(doc) => doc.subjects.iter_mut().map(|s| &mut s.endpoint).collect(),
            _ => continue,
        };
        for end in ends {
            if let Some(moved) = moves.iter().find(|moved| moved.names(end)) {
                end.table = Some(moved.to.clone());
            }
        }
    }
}

type TableKey<'a> = (&'a str, &'a str, &'a str);

/// Fold the stated tables `moves` emptied into the table their releases moved to: a table
/// whose releases all moved out and that no occurrence names is a merged variant, so it is
/// not published, and the source notices, documents and links that name it point at the
/// merged table instead (crates/DESIGN.md, "Merged variants"). A link that would then join
/// the merged table to itself is the merge, and is dropped. A table whose releases moved to
/// several tables is dropped without a destination: what names it stays unresolved. A
/// stated table that never had a release stays.
pub fn merge_emptied_tables(moves: &[ReleaseMove], records: &mut Vec<Record>) {
    let named: BTreeSet<(&str, &str, &str)> = records
        .iter()
        .filter_map(|record| match record {
            Record::Release(r) => Some((&*r.provider, &*r.register, &*r.table)),
            Record::Occurrence(o) => Some((&*o.provider, &*o.register, &*o.table)),
            _ => None,
        })
        .collect();
    // Per emptied table: its register's folded name and the tables its releases moved to.
    let mut emptied: BTreeMap<TableKey<'_>, (Option<&str>, BTreeSet<&str>)> = BTreeMap::new();
    for m in moves {
        let key = (&*m.provider, &*m.register, &*m.table);
        if !named.contains(&key) {
            let entry = emptied
                .entry(key)
                .or_insert_with(|| (m.register_name.as_deref(), BTreeSet::new()));
            entry.1.insert(&*m.to);
        }
    }
    if emptied.is_empty() {
        return;
    }
    let destination = |end: &reg_frame::Endpoint| -> Option<String> {
        let table = end.table.as_deref()?;
        emptied
            .iter()
            .find_map(|((provider, register, from), (name, to))| {
                let register = names_register(end, register, *name);
                (end.provider == *provider && register && table == *from && to.len() == 1)
                    .then(|| to.iter().next().map(|t| (*t).to_owned()))
                    .flatten()
            })
    };
    let redirect =
        |end: &mut reg_frame::Endpoint| destination(end).map(|to| end.table = Some(to)).is_some();
    let mut merges = BTreeSet::new();
    for (at, record) in records.iter_mut().enumerate() {
        match record {
            Record::Notice(notice) => {
                redirect(&mut notice.subject);
            }
            Record::Doc(doc) => doc.subjects.iter_mut().for_each(|s| {
                redirect(&mut s.endpoint);
            }),
            Record::Link(link) => {
                let redirected = redirect(&mut link.subject) | redirect(&mut link.object);
                if redirected && link.subject == link.object {
                    merges.insert(at);
                }
            }
            _ => {}
        }
    }
    let gone: BTreeSet<(String, String, String)> = emptied
        .keys()
        .map(|(p, r, t)| ((*p).to_owned(), (*r).to_owned(), (*t).to_owned()))
        .collect();
    let mut at = 0;
    records.retain(|record| {
        at += 1;
        match record {
            Record::Table(t) => {
                !gone.contains(&(t.provider.clone(), t.register.clone(), t.table.clone()))
            }
            _ => !merges.contains(&(at - 1)),
        }
    });
}

fn selected_record_value(value: &Value, source: &super::SourcePremise) -> bool {
    source.locator == locator(value)
        && ["kind", "provider", "register", "table", "release"]
            .iter()
            .all(|field| source.fields.get(*field).unwrap_or(&Value::Null) == &value[*field])
}

fn selected_record(
    record: &Record,
    value: &Value,
    premise: &Premise,
    context: &crate::OccurrenceContext<'_>,
) -> bool {
    premise.subjects.iter().any(|source| {
        if let Record::Occurrence(row) = record {
            return matches_occurrence(
                &source.fields,
                std::slice::from_ref(&source.locator),
                row,
                value,
                context,
            );
        }
        selected_record_value(value, source)
    })
}

fn source_period(record: &Record, context: &crate::OccurrenceContext<'_>) -> Option<Interval> {
    match record {
        Record::Occurrence(row) => context.period(row),
        Record::Release(row) => crate::placed(row),
        Record::Table(row) => Some(bounds(row.from.as_deref(), row.to.as_deref())),
        _ => None,
    }
}

/// The occurrence's code list without `codes`, and that list's hash. A code the list no
/// longer states refuses, so a corrected provider list cannot pass a relock silently.
fn without_codes(
    records: &[Record],
    row: &Occurrence,
    codes: &[String],
    at: &Locator,
) -> Result<(String, ValueSet), String> {
    let (Some(hash), true) = (&row.valueset, row.population_valuesets.is_empty()) else {
        return Err(
            "value-set-drop-no-list: set value_set_drop requires an occurrence with one code list"
                .into(),
        );
    };
    let old = records
        .iter()
        .find_map(|r| match r {
            Record::ValueSet(v) if &v.hash == hash => Some(v),
            _ => None,
        })
        .ok_or_else(|| format!("set value_set_drop has no reviewed value set {hash:?}"))?;
    if let Some(code) = codes
        .iter()
        .find(|code| !old.items.iter().any(|item| &item.code == *code))
    {
        return Err(format!(
            "value-set-drop-code-missing: code {code:?} is not in value set {hash}"
        ));
    }
    let items: Vec<_> = old
        .items
        .iter()
        .filter(|item| !codes.contains(&item.code))
        .cloned()
        .collect();
    if items.is_empty() {
        return Err(format!(
            "value-set-drop-empty: no code of value set {hash} would be left"
        ));
    }
    let mut set = ValueSet::new(items, None, at.clone());
    set.names.clone_from(&old.names);
    Ok((hash.clone(), set))
}

#[allow(clippy::too_many_lines)]
fn apply_fields(
    records: &[Record],
    fields: &reg_frame::statement::SetFields,
    window: Option<&PeriodSet>,
    at: &Locator,
    premise: &Premise,
    context: &crate::OccurrenceContext<'_>,
    out: &mut Applied,
) -> Result<(), String> {
    let metadata_fields = fields;
    let fields = stated_fields(fields);
    let mut selected = false;
    for (index, record) in records.iter().enumerate() {
        let before = tree(record);
        if !selected_record(record, &before, premise, context) {
            continue;
        }
        selected = true;
        let kind = text(&before, "kind").expect("record kind");
        // A curated code list replaces the placeholder that made the source column not
        // coded; a `coded` the statement states itself wins (crates/DESIGN.md).
        let mut fields = Cow::Borrowed(&fields);
        if fields.contains_key("value_set") && before["coded"] == false {
            fields
                .to_mut()
                .entry("coded".to_owned())
                .or_insert(Value::Bool(true));
        }
        for field in fields.keys() {
            let supported = match kind {
                "occurrence" => matches!(
                    field.as_str(),
                    "label"
                        | "definition"
                        | "description"
                        | "operational_definition"
                        | "unit"
                        | "value_set"
                        | "value_set_drop"
                        | "coded"
                        | "spelling"
                        | "identifier"
                        | "sensitive"
                        | "date_encoding"
                        | "special_values"
                        | "code_spelling"
                        | "type"
                        | "period"
                        | "sets"
                        | "tags"
                        | "facets"
                        | "sentinels"
                        | "role"
                        | "row_key"
                        | "classification"
                        | "notice"
                        | "long_format"
                ),
                "table" => matches!(
                    field.as_str(),
                    "name" | "description" | "coverage" | "role" | "cumulative"
                ),
                "release" => matches!(field.as_str(), "description" | "period"),
                _ => false,
            };
            if !supported {
                return Err(format!("set {field} is not supported on {kind}"));
            }
        }
        // A drop is a `value_set` of the occurrence's own list without those codes.
        if let Some(codes) = &metadata_fields.value_set_drop {
            let Record::Occurrence(row) = record else {
                unreachable!("value_set_drop is supported only on occurrences")
            };
            let (old, set) = without_codes(records, row, codes, at)?;
            let fields = fields.to_mut();
            fields.remove("value_set_drop");
            fields.insert("value_set".to_owned(), json!(set.hash));
            if out.shortened.insert((set.hash.clone(), old)) {
                out.appended.push(Record::ValueSet(set));
            }
        }
        let mut after = before.clone();
        // The parts of a dated selector inside the occurrence, when they are not all of it.
        let windows: Vec<Interval> = match (window, record) {
            (Some(scope), Record::Occurrence(_)) => {
                let whole = source_period(record, context).ok_or_else(|| {
                    "a classification window cannot select an unplaced occurrence".to_owned()
                })?;
                let parts: Vec<_> = scope
                    .intervals()
                    .iter()
                    .filter_map(|s| reg_core::intersect(s, &whole))
                    .collect();
                if parts == [whole] { Vec::new() } else { parts }
            }
            _ => Vec::new(),
        };
        for (field, winning) in fields.iter() {
            match field.as_str() {
                "classification" if !windows.is_empty() => {
                    let Record::Occurrence(row) = record else {
                        unreachable!("windows apply only to occurrences")
                    };
                    let mut bound = row.classification_windows.clone();
                    bound.extend(
                        windows
                            .iter()
                            .map(|period| reg_frame::ClassificationWindow {
                                period: period.clone(),
                                version: winning.as_str().expect("typed reference").to_owned(),
                            }),
                    );
                    bound.sort();
                    after["classification_windows"] = json!(bound);
                }
                "sets" | "tags" => {
                    if winning
                        .as_array()
                        .expect("typed membership list")
                        .iter()
                        .any(|value| {
                            !reg_core::is_slug(value.as_str().expect("typed membership slug"))
                        })
                    {
                        return Err(format!("set {field} requires catalog slugs"));
                    }
                }
                "role" => {
                    crate::role_value(kind, winning.as_str().expect("typed role"))?;
                    after["role"] = winning.clone();
                }
                "sentinels" => {
                    let Record::Occurrence(occurrence) = record else {
                        unreachable!("sentinels apply only to occurrences")
                    };
                    let hashes: BTreeSet<_> = occurrence
                        .valueset
                        .iter()
                        .chain(occurrence.population_valuesets.iter().map(|p| &p.valueset))
                        .collect();
                    if hashes.is_empty() {
                        return Err("set sentinels requires an occurrence with a value set".into());
                    }
                    let codes = metadata_fields
                        .sentinels
                        .as_ref()
                        .expect("typed sentinel list")
                        .iter()
                        .cloned()
                        .collect::<BTreeSet<_>>();
                    for hash in hashes {
                        let items = premise
                            .objects
                            .iter()
                            .find_map(|p| {
                                (p.fields.get("hash").and_then(Value::as_str) == Some(hash))
                                    .then(|| p.fields.get("items").and_then(Value::as_array))
                                    .flatten()
                            })
                            .ok_or_else(|| {
                                format!("set sentinels has no reviewed value set {hash:?}")
                            })?;
                        let items: Vec<reg_frame::Item> =
                            serde_json::from_value(Value::Array(items.clone()))
                                .map_err(|e| e.to_string())?;
                        validate_sentinels(hash, &items, &codes)?;
                        out.sentinels.insert(hash.clone(), codes.clone());
                    }
                }
                "facets" | "notice" | "special_values" | "code_spelling" => {}
                "description" if kind == "occurrence" => {}
                "period" | "coverage" => {
                    let period = winning
                        .as_str()
                        .expect("typed period")
                        .parse::<PeriodSet>()?;
                    let spans = period.intervals();
                    let [span] = &spans[..] else {
                        return Err(format!("set {field} requires one contiguous period"));
                    };
                    if source_period(record, context).as_ref() == Some(span) {
                        continue;
                    }
                    if field == "period" {
                        check_table_coverage(&before, span, records)?;
                    }
                    if kind == "occurrence" && !before["release"].is_null() {
                        if before["population_valuesets"]
                            .as_array()
                            .is_some_and(|v| !v.is_empty())
                        {
                            return Err("set period cannot detach population-specific value sets from their release".into());
                        }
                        after["release"] = Value::Null;
                    }
                    after["from"] = json!(span.0);
                    after["to"] = json!(span.1);
                    if kind == "release" {
                        after["grain"] = json!("span");
                    }
                }
                "spelling"
                    if winning
                        .as_str()
                        .is_none_or(|value| value.trim().is_empty() || value == "<none>") =>
                {
                    return Err("set spelling requires a nonblank delivered column spelling".into());
                }
                "value_set" => {
                    let hash = winning.as_str().expect("typed content hash");
                    if !records
                        .iter()
                        .chain(&out.appended)
                        .any(|r| matches!(r, Record::ValueSet(v) if v.hash == hash))
                    {
                        return Err(
                            "set value_set names an unknown value set; assert the code list first"
                                .into(),
                        );
                    }
                    after["valueset"] = winning.clone();
                }
                _ => after[frame_field(field)] = winning.clone(),
            }
        }
        if fields.get("coded") == Some(&Value::Bool(true))
            && after["valueset"].is_null()
            && after["code_system"].is_null()
            && after["population_valuesets"]
                .as_array()
                .is_none_or(Vec::is_empty)
        {
            return Err("set coded=true requires a known value set or source code system".into());
        }
        if let Some(conflicts) = after.get_mut("conflicts").and_then(Value::as_array_mut) {
            conflicts.retain(|field| {
                !matches!(field.as_str(), Some("type" | "dtype")) || !fields.contains_key("type")
            });
            conflicts
                .retain(|field| field.as_str() != Some("length") || !fields.contains_key("length"));
        }
        let after_record = decode(after.clone())?;
        let period = if matches!(record, Record::Occurrence(_) | Record::Release(_)) {
            source_period(&after_record, context)
        } else {
            Some(span(&after, records, context)?)
        };
        let first_change = out.changes.len();
        for (field, winning) in fields.iter() {
            if field == "classification" && !windows.is_empty() {
                for part in &windows {
                    out.changes.push(change(
                        context,
                        &after,
                        field,
                        winning,
                        &before["classification"],
                        Some(part.clone()),
                    )?);
                }
                continue;
            }
            let (winning, losing) = if field == "coverage" {
                (
                    json!([after["from"], after["to"]]),
                    json!([before["from"], before["to"]]),
                )
            } else if field == "period" {
                (
                    json!(period),
                    source_period(record, context).map_or(Value::Null, |p| json!(p)),
                )
            } else {
                (winning.clone(), before[frame_field(field)].clone())
            };
            let resolves_conflict = matches!(field.as_str(), "type" | "length")
                && before["conflicts"].as_array().is_some_and(|conflicts| {
                    conflicts.iter().any(|conflict| {
                        conflict.as_str().is_some_and(|conflict| {
                            conflict == field || conflict == frame_field(field)
                        })
                    })
                });
            // `decimal` pins a source decimal against the integer-code rule: its claim
            // is the only trace.
            let pins = field == "type" && winning == "decimal";
            if winning != losing || resolves_conflict || pins {
                let mut claim = change(context, &after, field, &winning, &losing, period.clone())?;
                claim.pins_type = pins;
                claim.by_set = true;
                out.changes.push(claim);
            }
        }
        if before["release"] != after["release"] {
            out.changes.push(change(
                context,
                &after,
                "release",
                &after["release"],
                &before["release"],
                period.clone(),
            )?);
        }
        if let Record::Occurrence(row) = record {
            let identity = context.identity(row);
            let key = crate::OccurrenceKey::new(identity.clone(), &row.locator);
            if let Some(sets) = &metadata_fields.sets {
                out.metadata.push(Metadata {
                    key: key.clone(),
                    value: MetadataValue::Sets(sets.iter().cloned().collect()),
                });
            }
            if let Some(facets) = &metadata_fields.facets {
                out.metadata.push(Metadata {
                    key: key.clone(),
                    value: MetadataValue::Facets {
                        facets: facets.clone(),
                        at: at.clone(),
                    },
                });
            }
            if let Some(tags) = &metadata_fields.tags {
                out.metadata.push(Metadata {
                    key: key.clone(),
                    value: MetadataValue::Tags(tags.iter().cloned().collect()),
                });
            }
            if let Some(description) = &metadata_fields.description {
                out.metadata.push(Metadata {
                    key: key.clone(),
                    value: MetadataValue::Description {
                        text: description.clone(),
                        at: at.clone(),
                    },
                });
            }
            if let Some(encoding) = metadata_fields.date_encoding {
                out.metadata.push(Metadata {
                    key: key.clone(),
                    value: MetadataValue::DateEncoding {
                        encoding,
                        at: at.clone(),
                    },
                });
            }
            if let Some(mut values) = metadata_fields.special_values.clone() {
                // Code order, so the order a statement lists them in states nothing.
                values.sort();
                out.metadata.push(Metadata {
                    key: key.clone(),
                    value: MetadataValue::SpecialValues {
                        values,
                        at: at.clone(),
                    },
                });
            }
            if let Some(spelling) = metadata_fields.code_spelling {
                out.metadata.push(Metadata {
                    key: key.clone(),
                    value: MetadataValue::CodeSpelling(spelling),
                });
            }
            if let Some(notice) = &metadata_fields.notice {
                out.metadata.push(Metadata {
                    key,
                    value: MetadataValue::Notice(notice.clone()),
                });
            }
            for claim in &mut out.changes[first_change..] {
                claim.identity = Some(identity.clone());
            }
        }
        out.edits.insert(index, after_record);
    }
    if !selected {
        return Err("set has no selected source-shaped entity".into());
    }
    Ok(())
}

/// An occurrence's identity and source rows before a phase changes coordinates.
#[derive(Debug, Clone)]
pub struct SourceKey {
    pub identity: crate::OccurrenceIdentity,
    /// The occurrence's locator, then the other rows stating it.
    pub locators: Vec<Locator>,
}

/// One entry per record, `Some` for an occurrence: what [`rekey`] needs from the
/// records before a phase, without keeping copies of them (#2196).
#[must_use]
pub fn source_keys(records: &[&Record]) -> Vec<Option<SourceKey>> {
    let context = crate::OccurrenceContext::new(records.iter().copied());
    records
        .iter()
        .map(|record| match record {
            Record::Occurrence(row) => Some(SourceKey {
                identity: context.identity(row),
                locators: row.locators().cloned().collect(),
            }),
            _ => None,
        })
        .collect()
}

/// Carry identity assignments and field provenance through a phase's coordinate
/// changes. Source values remain the evidence reviewed before application.
/// `before` is [`source_keys`] of the records before the phase.
///
/// # Errors
/// A field change collapses distinct source occurrences onto one occurrence key.
///
/// # Panics
/// The caller must preserve frame length and order when merging field changes.
pub fn rekey(
    before: &[Option<SourceKey>],
    after: &[&Record],
    assignments: &mut BTreeMap<crate::OccurrenceKey, String>,
    claims: &mut [crate::provenance::Claim],
    metadata: &mut [Metadata],
) -> Result<(), Locator> {
    assert_eq!(
        before.len(),
        after.len(),
        "field phase preserves record order"
    );
    let new_context = crate::OccurrenceContext::new(after.iter().copied());
    let releases: BTreeMap<_, _> = after
        .iter()
        .filter_map(|record| match record {
            Record::Release(release) => Some((
                (
                    Some(release.provider.as_str()),
                    Some(release.register.as_str()),
                    Some(release.release.as_str()),
                    &release.locator,
                ),
                (release.table.as_str(), crate::placed(release)),
            )),
            _ => None,
        })
        .collect();
    // Keys borrow these identities rather than cloning one per locator (#2196).
    let identities = before
        .iter()
        .zip(after)
        .filter_map(|(before, after)| match (before, after) {
            (Some(before), Record::Occurrence(after)) => {
                Some((before, new_context.identity(after)))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    let mut changed = BTreeMap::new();
    let mut owners = BTreeMap::new();
    let mut destinations = BTreeMap::new();
    for (before, new) in &identities {
        let old = &before.identity;
        for at in &before.locators {
            let old_key = (old, at);
            let new_key = (new, at);
            if destinations
                .insert(old_key, new_key)
                .is_some_and(|previous| previous != new_key)
            {
                return Err(at.clone());
            }
            if let Some(previous) = owners.insert(new_key, old_key)
                && previous != old_key
            {
                return Err(at.clone());
            }
            if old != new {
                changed.insert(old_key, new);
            }
        }
    }
    *assignments = std::mem::take(assignments)
        .into_iter()
        .map(|(mut key, value)| {
            if let Some(identity) = changed.get(&(&key.identity, &key.locator)) {
                key.identity = (*identity).clone();
            }
            (key, value)
        })
        .collect();
    for value in metadata {
        if let Some(identity) = changed.get(&(&value.key.identity, &value.key.locator)) {
            value.key.identity = (*identity).clone();
        }
    }
    for claim in claims.iter_mut().map(|claim| &mut claim.change) {
        // A release keeps its locator through a move; its claims follow it.
        if claim.kind == "release"
            && let Some((table, period)) = releases.get(&(
                claim.provider.as_deref(),
                claim.register.as_deref(),
                claim.release.as_deref(),
                &claim.locator,
            ))
        {
            claim.table = Some((*table).to_owned());
            claim.period.clone_from(period);
        }
        let Some(identity) = &claim.identity else {
            continue;
        };
        if let Some(&identity) = changed.get(&(identity, &claim.locator)) {
            claim.identity = Some(identity.clone());
            claim.table = Some(identity.table.clone());
            claim.release.clone_from(&identity.release);
            claim.period.clone_from(&identity.period);
        }
    }
    Ok(())
}

fn check_table_coverage(value: &Value, p: &Interval, records: &[Record]) -> Result<(), String> {
    let register = records.iter().find_map(|r| match r {
        Record::Register(r)
            if value["provider"] == r.provider && value["register"] == r.register =>
        {
            Some(r)
        }
        _ => None,
    });
    let table = records.iter().find_map(|r| match r {
        Record::Table(t)
            if value["provider"] == t.provider
                && value["register"] == t.register
                && value["table"] == t.table =>
        {
            Some(t)
        }
        _ => None,
    });
    let from = table
        .and_then(|t| t.from.as_ref())
        .or_else(|| register.and_then(|r| r.from.as_ref()));
    let to = table
        .and_then(|t| t.to.as_ref())
        .or_else(|| register.and_then(|r| r.to.as_ref()));
    if from.is_some_and(|from| p.0 < *from) || to.is_some_and(|to| p.1 > *to) {
        return Err("curated occurrence exceeds target table coverage; use set coverage".into());
    }
    Ok(())
}

fn fill_fields(value: &mut Value, fields: BTreeMap<String, Value>) -> Result<(), String> {
    for (field, v) in fields {
        if field == "coverage" {
            let set = v
                .as_str()
                .ok_or("period must be a string")?
                .parse::<PeriodSet>()?;
            let p = set.intervals();
            if p.len() != 1 {
                return Err("assert fact fields require one contiguous period".into());
            }
            value["from"] = json!(p[0].0);
            value["to"] = json!(p[0].1);
        } else {
            value[frame_field(&field)] = v;
        }
    }
    Ok(())
}

fn attach_valueset(
    records: &[Record],
    out: &mut Applied,
    subject: &Address,
    ledger: &Ledger,
    hash: &str,
) -> Result<(), String> {
    let context = crate::OccurrenceContext::new(records);
    let view = super::sources(records, ledger);
    let selected = super::select(subject, &view, &BTreeMap::new());
    let mut attached = false;
    for (index, record) in records.iter().enumerate() {
        let Record::Occurrence(o) = record else {
            continue;
        };
        let value = tree(record);
        let original = span(&value, records, &context)?;
        let matches = selected
            .iter()
            .filter(|m| {
                let source = &view[m.source];
                matches_occurrence(&source.fields, &source.locators, o, &value, &context)
            })
            .collect::<Vec<_>>();
        if matches.is_empty() {
            continue;
        }
        let spans = matches
            .iter()
            .flat_map(|m| m.spans.iter().cloned())
            .collect();
        if !reg_core::gaps(std::slice::from_ref(&original), spans).is_empty() {
            return Err(format!(
                "selector period cuts occurrence {}; select whole occurrences",
                o.column
            ));
        }
        if o.valueset.is_some() || !o.population_valuesets.is_empty() {
            return Err(
                "assert value set cannot replace a source-stated value set; use set".into(),
            );
        }
        let mut value = value;
        value["valueset"] = json!(hash);
        out.changes.push(change(
            &context,
            &value,
            "value_set",
            &value["valueset"],
            &Value::Null,
            Some(original.clone()),
        )?);
        // As `set value_set`: the code list replaces the source placeholder.
        if value["coded"] == false {
            value["coded"] = json!(true);
            out.changes.push(change(
                &context,
                &value,
                "coded",
                &value["coded"],
                &json!(false),
                Some(original),
            )?);
        }
        out.edits.insert(index, decode(value)?);
        attached = true;
    }
    if !attached {
        return Err("assert value set requires an existing occurrence subject".into());
    }
    Ok(())
}
