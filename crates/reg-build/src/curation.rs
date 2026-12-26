//! Premise lock IO and located diagnostics. Selector semantics live in reg-resolve.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

use crate::error::Result;
use reg_frame::Record;
use reg_readers::curation::LocatedStatement;
use reg_resolve::curation::{
    IDENTITY_FIELDS, PROVIDER_TEXT_FIELDS, Premise, SourcePremise, replaces_provider_text,
    variable_level_setter,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Lock {
    /// Checked before parsing (`previous`).
    #[serde(rename = "version")]
    _version: u32,
    objects: BTreeMap<String, LockedRow>,
    statements: BTreeMap<String, StoredPremise>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredPremise {
    subjects: LockedSubjects,
    objects: Vec<String>,
}

const LOCK: &str = "curation.lock";
/// The first hex digit of a key names its part of a split lock.
const DIGITS: &str = "0123456789abcdef";
/// A longer lock is written in 16 parts: GitHub refuses a file of 100 MiB.
const SPLIT_BYTES: usize = 16 << 20;

fn part(digit: char) -> String {
    format!("curation.{digit}.lock")
}

fn is_lock_file(name: &str) -> bool {
    name == LOCK || DIGITS.chars().any(|digit| name == part(digit))
}

/// A lock being recorded, held as canonical JSON text and filled as each statement is
/// evaluated. Kept as premises until the end, the real seed's locks outgrew the box:
/// every statement held its own copy of each value set it read (crates/DESIGN.md,
/// "Builder memory").
#[derive(Default)]
struct Recorded {
    /// Each object's canonical line by its digest.
    objects: BTreeMap<String, String>,
    /// Each statement's `StoredPremise` canonical line by identity.
    statements: BTreeMap<String, String>,
}

impl Recorded {
    /// `earlier` is the register's record from earlier stages, whose objects are not kept
    /// a second time.
    fn insert(&mut self, identity: String, premise: LockedPremise, earlier: Option<&Self>) {
        let mut keys = Vec::new();
        for object in &premise.objects {
            let line = reg_frame::canonical_line(object);
            let key = reg_core::sha256_hex(&line);
            if !earlier.is_some_and(|e| e.objects.contains_key(&key)) {
                self.objects.entry(key.clone()).or_insert(line);
            }
            keys.push(key);
        }
        keys.sort();
        let stored = StoredPremise {
            subjects: premise.subjects,
            objects: keys,
        };
        self.statements
            .insert(identity, reg_frame::canonical_line(&stored));
    }

    fn extend(&mut self, other: Self) {
        self.objects.extend(other.objects);
        self.statements.extend(other.statements);
    }

    /// The lock as (file name, text): `curation.lock`, or over `SPLIT_BYTES` all 16 parts,
    /// each holding the statements and objects whose key starts with its digit.
    fn into_files(self) -> Vec<(String, String)> {
        let whole = self.document(None);
        if whole.len() <= SPLIT_BYTES {
            return vec![(LOCK.to_owned(), whole)];
        }
        DIGITS
            .chars()
            .map(|digit| (part(digit), self.document(Some(digit))))
            .collect()
    }

    /// A version 5 lock with one record per line, assembled from the canonical lines
    /// already held. Statement identities are unique within a register, so every held
    /// object is referenced.
    fn document(&self, digit: Option<char>) -> String {
        let map = |entries: &BTreeMap<String, String>| {
            let lines = entries
                .iter()
                .filter(|(key, _)| digit.is_none_or(|digit| key.starts_with(digit)))
                .map(|(key, line)| {
                    serde_json::to_string(key).expect("a string serializes") + ":" + line
                })
                .collect::<Vec<_>>();
            if lines.is_empty() {
                "{}".to_owned()
            } else {
                format!("{{\n{}\n}}", lines.join(",\n"))
            }
        };
        format!(
            "{{\"objects\":{},\"statements\":{},\"version\":5}}\n",
            map(&self.objects),
            map(&self.statements)
        )
    }
}

/// A verified lock, held as canonical JSON text: parsed into `serde_json` maps, the
/// real seed's locks take about ten times their file size for the whole curation run
/// (#2196). A statement's premise is parsed back when that statement is checked.
#[derive(Default)]
struct Reviewed {
    objects: BTreeMap<String, String>,
    statements: BTreeMap<String, (String, Vec<String>)>,
}

impl Reviewed {
    /// Add one lock file; `digit` is the one every key of a part starts with.
    fn add(&mut self, lock: Lock, digit: Option<char>) -> Result<()> {
        let placed = |key: &str| {
            if digit.is_none_or(|digit| key.starts_with(digit)) {
                Ok(())
            } else {
                Err(format!("{key} is in the wrong part; run reg-build lock"))
            }
        };
        for (key, object) in lock.objects {
            placed(&key)?;
            let line = reg_frame::canonical_line(&object);
            if reg_core::sha256_hex(&line) != key {
                return Err(format!("object digest mismatch for {key}; run reg-build lock").into());
            }
            self.objects.insert(key, line);
        }
        for (identity, premise) in lock.statements {
            placed(&identity)?;
            self.statements.insert(
                identity,
                (
                    reg_frame::canonical_line(&premise.subjects),
                    premise.objects,
                ),
            );
        }
        Ok(())
    }

    /// A statement's objects may be in another part, so look once all files are added.
    fn missing_object(&self) -> Option<(&str, &str)> {
        self.statements.iter().find_map(|(identity, (_, keys))| {
            let key = keys.iter().find(|key| !self.objects.contains_key(*key))?;
            Some((identity.as_str(), key.as_str()))
        })
    }

    /// One statement's reviewed premise, as the lock stored it.
    fn premise(&self, identity: &str) -> Option<LockedPremise> {
        let (subjects, keys) = self.statements.get(identity)?;
        let mut lines = keys
            .iter()
            .map(|key| &self.objects[key])
            .collect::<Vec<_>>();
        // Digest order is only a storage convention. Restore the resolver's
        // canonical object order for unchanged field-level diagnostics.
        lines.sort();
        Some(LockedPremise {
            subjects: parse_line(subjects),
            objects: lines.into_iter().map(|line| parse_line(line)).collect(),
        })
    }
}

fn parse_line<T: serde::de::DeserializeOwned>(line: &str) -> T {
    serde_json::from_str(line).expect("a canonical lock line")
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct LockedPremise {
    subjects: LockedSubjects,
    objects: Vec<LockedRow>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged, deny_unknown_fields)]
enum LockedSubjects {
    Rows(Vec<LockedRow>),
    Variable {
        variable: String,
        count: usize,
        identities_sha256: String,
        /// The provider's texts on those rows, where the statement replaces them.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        texts_sha256: Option<String>,
    },
}

/// A premise row as the lock keeps it: its checked fields, without its place in the
/// inputs.
type LockedRow = Arc<BTreeMap<String, serde_json::Value>>;

impl LockedPremise {
    fn new(statement: &LocatedStatement, premise: &Premise) -> Self {
        let variable = variable_level_setter(&statement.statement);
        let subjects = if let Some(variable) = variable {
            let identities = premise
                .subjects
                .iter()
                .map(identity)
                .collect::<BTreeSet<_>>();
            LockedSubjects::Variable {
                variable: variable.to_owned(),
                count: identities.len(),
                identities_sha256: lines_sha256(identities),
                texts_sha256: replaces_provider_text(&statement.statement)
                    .then(|| lines_sha256(premise.subjects.iter().map(provider_texts).collect())),
            }
        } else {
            LockedSubjects::Rows(locked_rows(&premise.subjects))
        };
        let mut objects = locked_rows(&premise.objects);
        if variable.is_some() {
            objects.retain(|object| {
                !matches!(
                    object.get("kind").and_then(serde_json::Value::as_str),
                    Some("register" | "table" | "release")
                )
            });
        }
        if !premise.members.is_empty() {
            objects.push(members_row(&premise.members));
            objects.sort_by_cached_key(reg_frame::canonical_line);
        }
        Self { subjects, objects }
    }
}

/// A described set's members in one row: their number of columns, and one SHA-256 of
/// those columns' identities and provider texts.
fn members_row(members: &[SourcePremise]) -> LockedRow {
    let columns = members.iter().map(identity).collect::<BTreeSet<_>>().len();
    let sha256 = lines_sha256(members.iter().map(provider_texts).collect());
    Arc::new(BTreeMap::from([
        ("kind".into(), "members".into()),
        ("columns".into(), columns.into()),
        ("sha256".into(), sha256.into()),
    ]))
}

/// The rows in the order of their canonical lines, each distinct row once: rows merge
/// only when every checked field is the same.
fn locked_rows(rows: &[SourcePremise]) -> Vec<LockedRow> {
    let rows = rows
        .iter()
        .map(|row| {
            let row = locked_row(row);
            (reg_frame::canonical_line(&row), row)
        })
        .collect::<BTreeMap<_, _>>();
    rows.into_values().collect()
}

/// A value set is content-addressed, so its hash is all of it: never its items, which
/// inputs state it or the names they give it (#2471). A classification keeps every fact
/// but its items, which its `valueset` hash pins.
fn locked_row(row: &SourcePremise) -> LockedRow {
    let mut fields = row.fields.as_ref().clone();
    if fields.get("kind").is_some_and(|kind| kind == "value_set") {
        fields.retain(|name, _| name == "kind" || name == "hash");
    } else if row.locator.input == "classification" {
        fields.remove("items");
        fields.insert("kind".into(), "classification".into());
    } else {
        fields.remove("locator");
        fields.remove("also");
    }
    Arc::new(fields)
}

fn identity(row: &SourcePremise) -> String {
    reg_frame::canonical_line(&IDENTITY_FIELDS.map(|field| row.fields.get(field)))
}

/// One row's provider texts beside its identity: each text field, and whether the source
/// rows behind it disagree on one.
fn provider_texts(row: &SourcePremise) -> String {
    let conflicts = row
        .fields
        .get("conflicts")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter(|name| PROVIDER_TEXT_FIELDS.iter().any(|field| *name == field))
        .collect::<Vec<_>>();
    // `row_texts` also lists units, which no variable text replaces.
    let row_definitions = row
        .fields
        .get("row_texts")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|text| text.get("operational_definition")?.as_str())
        .collect::<BTreeSet<_>>();
    reg_frame::canonical_line(&(
        identity(row),
        [
            "label",
            "definition",
            "operational_definition",
            // The values the field's one value stands for, where the rows disagree.
            "row_labels",
            "row_definitions",
        ]
        .map(|field| row.fields.get(field)),
        row_definitions,
        conflicts,
    ))
}

fn lines_sha256(lines: BTreeSet<String>) -> String {
    reg_core::sha256_hex(
        lines
            .into_iter()
            .map(|line| line + "\n")
            .collect::<String>(),
    )
}

/// The content hashes of the code lists the premise rows name.
fn code_lists(premise: &LockedPremise) -> BTreeSet<&str> {
    let subjects = match &premise.subjects {
        LockedSubjects::Rows(rows) => rows.as_slice(),
        LockedSubjects::Variable { .. } => &[],
    };
    let mut hashes = BTreeSet::new();
    for row in subjects.iter().chain(&premise.objects) {
        let populations = row
            .get("population_valuesets")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|population| population.get("valueset"));
        // An occurrence's list, a list itself, or a classification's.
        let named = ["value_set", "hash", "valueset"]
            .into_iter()
            .filter_map(|field| row.get(field));
        hashes.extend(
            named
                .chain(populations)
                .filter_map(serde_json::Value::as_str),
        );
    }
    hashes
}

fn location(statement: &LocatedStatement) -> String {
    format!("{}:{}", statement.path.display(), statement.line)
}

/// Locks live inside a register; published statements and cross-register processing
/// need that same scope in their identity, independent of file paths and line numbers.
/// `Statement::scoped_identity` from the identity the loader already computed: the
/// statement is not re-serialized per call, which cost a large share of the Fields
/// stage (#2196).
fn publication_identity(statement: &LocatedStatement) -> String {
    reg_core::sha256_hex(reg_frame::canonical_line(&(
        &statement.provider,
        &statement.register,
        &statement.identity,
    )))
}

fn statement_locator(root: &Path, statement: &LocatedStatement) -> Result<reg_frame::Locator> {
    let file = statement.path.strip_prefix(root).map_err(|_| {
        format!(
            "{}: statement is outside curation root {}",
            statement.path.display(),
            root.display()
        )
    })?;
    Ok(reg_frame::Locator {
        input: file.to_string_lossy().into_owned(),
        at: format!("line={}", statement.line),
    })
}

/// A register-scoped record's provider, register handle and locator.
// simplify: reg-resolve matches the same four variants; move this to reg_frame::Record
// once a third crate needs it.
pub(crate) fn coordinates(record: &Record) -> Option<(&String, &String, &reg_frame::Locator)> {
    match record {
        Record::Register(r) => Some((&r.provider, &r.register, &r.locator)),
        Record::Table(r) => Some((&r.provider, &r.register, &r.locator)),
        Record::Release(r) => Some((&r.provider, &r.register, &r.locator)),
        Record::Occurrence(r) => Some((&r.provider, &r.register, &r.locator)),
        Record::ValueSet(_) | Record::Link(_) | Record::Notice(_) | Record::Doc(_) => None,
    }
}

fn belongs(record: &Record, provider: &str, register: &str) -> bool {
    match coordinates(record) {
        Some((p, r, _)) => p == provider && r == register,
        // Value-set assertions and source links may depend on shared source facts.
        None => !matches!(record, Record::Doc(_)),
    }
}

/// Each register's own records (those with its `coordinates`), in record order. Grouped in
/// one pass, not by scanning every record once per register (#2920).
type Registers<'a> = BTreeMap<(&'a String, &'a String), Vec<&'a Record>>;

fn by_register(records: &[Record]) -> Registers<'_> {
    let mut registers = Registers::new();
    for record in records {
        if let Some((provider, register, _)) = coordinates(record) {
            registers
                .entry((provider, register))
                .or_default()
                .push(record);
        }
    }
    registers
}

/// A copy of one register's records: the resolvers read a slice.
fn register_source(registers: &Registers, provider: &String, register: &String) -> Vec<Record> {
    registers
        .get(&(provider, register))
        .map_or_else(Vec::new, |own| own.iter().copied().cloned().collect())
}

/// A structural stage's records, indexed by what application reads: a statement's
/// register coordinates and its explicitly named code list. Other shared facts remain in
/// the frame without being copied for each statement. `take` moves a statement's records
/// out and `put` appends them back, leaving tombstones, so `into_records` keeps the order
/// of a `retain` then `extend` over the whole record list, without scanning it per
/// statement (#2196) or copying the register. A tombstone costs a whole `Record` slot, so
/// `put` compacts once tombstones outnumber live records: a large register with many
/// statements otherwise grows the list by gigabytes.
#[derive(Default)]
struct Slots {
    records: Vec<Option<Record>>,
    live: usize,
    coordinates: BTreeMap<(String, String), Vec<usize>>,
    value_sets: BTreeMap<String, Vec<usize>>,
}

impl Slots {
    fn new(records: Vec<Record>) -> Self {
        let mut slots = Self {
            records: Vec::with_capacity(records.len()),
            live: 0,
            coordinates: BTreeMap::new(),
            value_sets: BTreeMap::new(),
        };
        slots.extend(records);
        slots
    }

    fn extend(&mut self, records: Vec<Record>) {
        for record in records {
            let at = self.records.len();
            if let Some((provider, register, _)) = coordinates(&record) {
                self.at(provider, register).push(at);
            } else if let Record::ValueSet(v) = &record {
                self.value_sets.entry(v.hash.clone()).or_default().push(at);
            }
            self.records.push(Some(record));
            self.live += 1;
        }
    }

    fn at(&mut self, provider: &str, register: &str) -> &mut Vec<usize> {
        self.coordinates
            .entry((provider.to_owned(), register.to_owned()))
            .or_default()
    }

    /// Positions of the register's own records and the named code list, in record order.
    fn positions(&self, provider: &str, register: &str, hash: Option<&str>) -> Vec<usize> {
        let empty = Vec::new();
        let own = self
            .coordinates
            .get(&(provider.to_owned(), register.to_owned()))
            .unwrap_or(&empty);
        let set = hash.and_then(|h| self.value_sets.get(h)).unwrap_or(&empty);
        let mut positions = own.iter().chain(set).copied().collect::<Vec<_>>();
        positions.sort_unstable();
        positions
    }

    fn take(&mut self, provider: &str, register: &str, hash: Option<&str>) -> Vec<Record> {
        let records = self
            .positions(provider, register, hash)
            .into_iter()
            .map(|at| self.records[at].take().expect("a live position"))
            .collect::<Vec<_>>();
        self.live -= records.len();
        self.coordinates
            .remove(&(provider.to_owned(), register.to_owned()));
        if let Some(hash) = hash {
            self.value_sets.remove(hash);
        }
        records
    }

    fn put(&mut self, records: Vec<Record>) {
        self.extend(records);
        if self.records.len() - self.live > self.live {
            *self = Self::new(std::mem::take(self).into_records());
        }
    }

    fn into_records(self) -> Vec<Record> {
        self.records.into_iter().flatten().collect()
    }
}

fn ledger(
    root: &Path,
    provider: &str,
    register: &str,
    retired: &[crate::retired::Retired],
) -> Result<reg_resolve::Ledger> {
    let path = super::ledger_path(root, provider, register);
    let mut ledger: reg_resolve::Ledger = if path.is_file() {
        reg_readers::config(&path)?
    } else {
        reg_resolve::Ledger::default()
    };
    let prefix = format!("{provider}/{}/", ledger.public_name(register));
    ledger.retired.extend(
        retired
            .iter()
            .filter_map(|r| r.pid.strip_prefix(&prefix).map(str::to_owned)),
    );
    Ok(ledger)
}

/// One curation stage's reference lookups: each provider's source registers with their
/// ledgers, in record order, and the premises resolved from them. Valid while the
/// stage's records, shared sources and variable assignments stay unchanged (#2196).
#[derive(Default)]
struct ReferenceCache {
    ledgers: BTreeMap<String, Vec<(String, reg_resolve::Ledger)>>,
    premises: ReferencePremises,
}

type ReferencePremise = Result<Vec<reg_resolve::curation::SourcePremise>, String>;

/// Each resolved reference premise by source register and variable. Only the last source
/// register's view is kept: a view serializes the whole register, and the relations
/// stage references most registers, so keeping every view held gigabytes
/// (crates/DESIGN.md, "Builder memory").
#[derive(Default)]
struct ReferencePremises {
    view: Option<((String, String), reg_resolve::curation::ReferenceView)>,
    resolved: BTreeMap<(String, String, Option<String>), ReferencePremise>,
}

impl ReferencePremises {
    /// `own` is the source register's records.
    fn premise(
        &mut self,
        (provider, source): (&str, &str),
        variable: Option<&str>,
        own: impl Fn() -> Vec<Record>,
        ledger: &reg_resolve::Ledger,
        shared: &reg_resolve::curation::SharedSources,
        variables: &BTreeMap<reg_resolve::OccurrenceKey, String>,
    ) -> ReferencePremise {
        let key = (
            provider.to_owned(),
            source.to_owned(),
            variable.map(str::to_owned),
        );
        if let Some(premise) = self.resolved.get(&key) {
            return premise.clone();
        }
        let register = (key.0.clone(), key.1.clone());
        if self.view.as_ref().is_none_or(|(at, _)| *at != register) {
            self.view = None;
            let view = reg_resolve::curation::ReferenceView::new(&own(), ledger, shared);
            self.view = Some((register, view));
        }
        let (_, view) = self.view.as_mut().expect("the view just built");
        let premise = match variable {
            Some(_) if !view.has_variables() => view
                .with_variables(&own(), ledger, variables)
                .and_then(|()| view.premise(variable)),
            variable => view.premise(variable),
        };
        self.resolved.insert(key, premise.clone());
        premise
    }
}

/// Catalog references resolve through each register's ledger, then snapshot source
/// facts. Classes/providers without source entities cannot silently acquire a premise.
#[allow(clippy::too_many_arguments)]
fn references(
    cache: &mut ReferenceCache,
    root: &Path,
    records: &[Record],
    registers: &Registers,
    statements: &[&LocatedStatement],
    classifications: &[reg_resolve::curation::apply::Classification],
    variables: &BTreeMap<reg_resolve::OccurrenceKey, String>,
    shared: &reg_resolve::curation::SharedSources,
    retired: &[crate::retired::Retired],
    base: Option<&crate::external::Context>,
) -> Result<BTreeMap<String, Vec<reg_resolve::curation::SourcePremise>>> {
    let mut references = BTreeMap::new();
    let objects = statements
        .iter()
        .filter_map(|s| match &s.statement {
            reg_frame::statement::Statement::Link { object, .. } => Some(object),
            reg_frame::statement::Statement::Set { fields, .. } => fields.classification.as_ref(),
            reg_frame::statement::Statement::Assert { .. } => None,
        })
        .collect::<BTreeSet<_>>();
    for object in objects {
        if let Ok(reg_core::Fqid::ClassVersion { family, version }) = object.parse() {
            if let Some(class) = classifications
                .iter()
                .find(|c| c.family == family && c.version == version)
            {
                let mut fields = class.facts(classifications);
                fields.insert(
                    "items".into(),
                    records
                        .iter()
                        .find_map(|r| match r {
                            Record::ValueSet(v) if v.hash == class.valueset => {
                                Some(serde_json::json!(v.items))
                            }
                            _ => None,
                        })
                        .unwrap_or(serde_json::Value::Null),
                );
                // Addressed by its FQID, not its authoring line: an entry inserted above
                // it must not change the premise of statements that cite it (#2471).
                references.insert(
                    object.clone(),
                    vec![reg_resolve::curation::SourcePremise {
                        locator: reg_frame::Locator {
                            input: "classification".into(),
                            at: object.clone(),
                        },
                        fields: fields.into(),
                    }],
                );
            }
            continue;
        }
        let (provider, register, variable) = match object.parse::<reg_core::Fqid>() {
            Ok(reg_core::Fqid::Register { provider, register }) => (provider, register, None),
            Ok(reg_core::Fqid::Variable {
                provider,
                register,
                variable,
            }) => (provider, register, Some(variable)),
            _ => continue,
        };
        if !cache.ledgers.contains_key(&provider) {
            let mut ledgers = Vec::new();
            for source in records {
                let Record::Register(source) = source else {
                    continue;
                };
                if source.provider == provider {
                    ledgers.push((
                        source.register.clone(),
                        ledger(root, &provider, &source.register, retired)?,
                    ));
                }
            }
            cache.ledgers.insert(provider.clone(), ledgers);
        }
        let mut matches = Vec::new();
        for (source, ledger) in &cache.ledgers[&provider] {
            if ledger.public_name(source) != register {
                continue;
            }
            let own = || register_source(registers, &provider, source);
            matches.push(cache.premises.premise(
                (&provider, source),
                variable.as_deref(),
                own,
                ledger,
                shared,
                variables,
            ));
        }
        if let [Ok(premise)] = &matches[..] {
            references.insert(object.clone(), premise.clone());
        } else if let Some(base) = base
            && let Some(premise) = base.premise(object)?
        {
            references.insert(object.clone(), premise);
        }
    }
    Ok(references)
}

fn inventory_error(
    root: &Path,
    at: &reg_frame::Locator,
    message: impl std::fmt::Display,
) -> String {
    format!(
        "{}:{}: {message}",
        root.join(&at.input).display(),
        at.at.trim_prefix("line=")
    )
}

/// Resolve code-list references before register curation, through the same constructor
/// used by inline classification assertions. No applicability is inferred here.
#[allow(clippy::too_many_lines)]
fn inventory(root: &Path, records: &[Record]) -> Result<Applied> {
    use reg_frame::statement::{AssertFact, Statement};
    let mut out = Applied::default();
    let entries = reg_readers::curation::load_classifications(root)?;
    let mut families = BTreeMap::new();
    for entry in entries {
        let c = &entry.classification;
        let at = reg_frame::Locator {
            input: "classifications.toml".into(),
            at: format!("line={}", entry.line),
        };
        let located = |message: String| inventory_error(root, &at, message);
        for (field, value) in [
            ("family_name", &c.family_name),
            ("family_description", &c.family_description),
            ("publisher", &c.publisher),
        ] {
            if let Some(value) = value {
                let key = (c.family.clone(), field);
                if let Some((previous, line)) = families.get(&key)
                    && previous != value
                {
                    return Err(located(format!(
                        "classification-family-conflict: {field} conflicts with classifications.toml:{line}"
                    )).into());
                }
                families.insert(key, (value.clone(), entry.line));
            }
        }
        let sets = records
            .iter()
            .filter_map(|r| match r {
                Record::ValueSet(v) if v.locator.input == c.value_set => Some((v.hash.as_str(), v)),
                _ => None,
            })
            .collect::<BTreeMap<_, _>>();
        let [set] = sets.values().copied().collect::<Vec<_>>()[..] else {
            return Err(located(format!(
                "classification-reference-unresolved: value_set {:?} must name exactly one reader value set",
                c.value_set
            )).into());
        };
        let scope = c
            .period
            .as_ref()
            .map_or_else(String::new, |p| format!(" @{p}"));
        let statement = Statement::Assert {
            subject: format!("inventory: code{scope}").parse().map_err(located)?,
            fact: AssertFact::ClassificationVersion {
                family: c.family.clone(),
                version: c.version.clone(),
                items: set.items.clone(),
            },
            evidence: c.evidence.clone(),
            caveat: None,
        };
        statement.validate().map_err(located)?;
        let mut class =
            reg_resolve::curation::apply::classification(&statement, &at).map_err(located)?;
        class.name.clone_from(&c.name);
        class.family_name.clone_from(&c.family_name);
        class.family_description.clone_from(&c.family_description);
        class.part.clone_from(&c.part);
        class.publisher.clone_from(&c.publisher);
        class.succeeds.clone_from(&c.succeeds);
        class.sentinel_codes = c
            .sentinel_codes
            .as_ref()
            .map(|codes| codes.iter().cloned().collect());
        let hash = reg_core::sha256_hex(reg_frame::canonical_line(c));
        out.statements.push(crate::emit::StatementRow {
            hash: hash.clone(),
            kind: "assert".into(),
            file: at.input.clone(),
            line: entry.line,
            evidence: Some(c.evidence.clone()),
            caveat: None,
        });
        out.classifications.push(class);
    }
    let known = out
        .classifications
        .iter()
        .map(|c| format!("class/{}/{}", c.family, c.version))
        .collect::<BTreeSet<_>>();
    for class in &out.classifications {
        for target in &class.succeeds {
            if !known.contains(target) {
                return Err(inventory_error(
                    root,
                    &class.locator,
                    format!("classification-reference-unresolved: predecessor {target:?}"),
                )
                .into());
            }
        }
    }
    // A family's versions are grouped into parts on its page: a version with no part
    // in a family that has them would belong to no line. Fails fast here, located;
    // a register's inline version is checked against this list later.
    let mut parted = BTreeMap::<&str, (bool, &reg_frame::Locator)>::new();
    for class in &out.classifications {
        let has = class.part.is_some();
        match parted.get(class.family.as_str()) {
            Some((first, at)) if *first != has => {
                return Err(inventory_error(
                    root,
                    &class.locator,
                    format!(
                        "classification-part-partial: class/{} states part on some versions only (see {})",
                        class.family, at.at
                    ),
                )
                .into());
            }
            Some(_) => {}
            None => {
                parted.insert(&class.family, (has, &class.locator));
            }
        }
    }
    let predecessors = out
        .classifications
        .iter()
        .map(|c| {
            (
                format!("class/{}/{}", c.family, c.version),
                c.succeeds.clone(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    // simplify: repeat the per-version walk because post-write SQL checks cannot
    // locate inventory entries; remove this walk when verify reports source locations.
    for class in &out.classifications {
        let origin = format!("class/{}/{}", class.family, class.version);
        let mut pending = predecessors[&origin].clone();
        let mut visited = BTreeSet::new();
        while let Some(node) = pending.pop() {
            if node == origin {
                return Err(inventory_error(
                    root,
                    &class.locator,
                    format!("classification-succession-cycle: {origin}"),
                )
                .into());
            }
            if visited.insert(node.clone()) {
                pending.extend(predecessors[&node].iter().cloned());
            }
        }
    }
    for class in &out.classifications {
        let statement = crate::emit::StatementRow::for_locator(&out.statements, &class.locator)
            .expect("inventory classifications have statements");
        let facts = class.facts(&out.classifications);
        for (field, value) in facts {
            out.overrides.push(reg_resolve::provenance::Claim {
                change: reg_resolve::curation::apply::Change {
                    kind: "class_version".into(),
                    locator: class.locator.clone(),
                    identity: None,
                    provider: None,
                    register: None,
                    table: None,
                    release: None,
                    period: Some(class.period.clone()),
                    field,
                    value: reg_resolve::curation::apply::rendered(&value),
                    source_value: None,
                    pins_type: false,
                    by_set: false,
                },
                statement: statement.hash.clone(),
            });
        }
    }
    Ok(out)
}

/// Premise rows matched by what they name, so one added or removed row is reported as
/// that row rather than shifting every row after it: what kind of fact, where, and either
/// "added", "removed" or its changed fields.
fn row_changes(
    side: &str,
    old: &[LockedRow],
    new: &[LockedRow],
    out: &mut Vec<String>,
) -> Result<()> {
    fn by_name<'a>(
        rows: &'a [LockedRow],
        other: &[LockedRow],
    ) -> BTreeMap<String, Vec<&'a LockedRow>> {
        let other = other
            .iter()
            .map(reg_frame::canonical_line)
            .collect::<BTreeSet<_>>();
        let mut map = BTreeMap::<_, Vec<_>>::new();
        for row in rows {
            if !other.contains(&reg_frame::canonical_line(row)) {
                map.entry(row_name(row)).or_default().push(row);
            }
        }
        map
    }
    let (old, new) = (by_name(old, new), by_name(new, old));
    for name in old.keys().chain(new.keys()).collect::<BTreeSet<_>>() {
        let (before, after) = (
            old.get(name).map_or(&[][..], Vec::as_slice),
            new.get(name).map_or(&[][..], Vec::as_slice),
        );
        let name = format!("{side} {name}");
        // One row name can cover several periods, so an added or removed row gives its own.
        let mut one_sided = |rows: &[&LockedRow], what: &str| {
            for row in rows {
                let period = row
                    .get("period")
                    .filter(|period| !period.is_null())
                    .map_or_else(String::new, |period| format!(" period={period}"));
                out.push(format!("{name}{period}: {what}"));
            }
        };
        match (before, after) {
            ([], _) => one_sided(after, "added"),
            (_, []) => one_sided(before, "removed"),
            ([before], [after]) => changes(
                &serde_json::to_value(before)?,
                &serde_json::to_value(after)?,
                &name,
                out,
            ),
            _ => changes(
                &serde_json::to_value(before)?,
                &serde_json::to_value(after)?,
                &name,
                out,
            ),
        }
    }
    Ok(())
}

/// A premise row's kind and address, as a curator would look it up.
fn row_name(row: &LockedRow) -> String {
    let text = |name: &str| {
        row.get(name)
            .and_then(serde_json::Value::as_str)
            .filter(|text| !text.is_empty())
    };
    let kind = text("kind").unwrap_or("fact");
    let (label, fields): (_, &[&str]) = match kind {
        "value_set" => ("value set", &["hash"]),
        "classification" => (kind, &["family", "version"]),
        _ => (
            kind,
            &["pid", "register", "table", "release", "spelling", "key"],
        ),
    };
    fields
        .iter()
        .filter_map(|field| Some(format!(" {field}={}", text(field)?)))
        .fold(label.to_owned(), |name, part| name + &part)
}

/// Field-level old/new values, including additions and removals.
fn changes(old: &serde_json::Value, new: &serde_json::Value, path: &str, out: &mut Vec<String>) {
    if old == new {
        return;
    }
    match (old, new) {
        (serde_json::Value::Object(a), serde_json::Value::Object(b)) => {
            for key in a.keys().chain(b.keys()).collect::<BTreeSet<_>>() {
                changes(
                    a.get(key).unwrap_or(&serde_json::Value::Null),
                    b.get(key).unwrap_or(&serde_json::Value::Null),
                    &format!("{path}/{key}"),
                    out,
                );
            }
        }
        (serde_json::Value::Array(a), serde_json::Value::Array(b)) => {
            for i in 0..a.len().max(b.len()) {
                changes(
                    a.get(i).unwrap_or(&serde_json::Value::Null),
                    b.get(i).unwrap_or(&serde_json::Value::Null),
                    &format!("{path}/{i}"),
                    out,
                );
            }
        }
        _ => out.push(format!("{path}: {old} -> {new}")),
    }
}

pub(super) struct Sentinels {
    pub hash: String,
    pub codes: BTreeSet<String>,
    pub locator: reg_frame::Locator,
    pub statement: String,
    pub inventory: Option<reg_frame::Locator>,
}

/// Each value set by its hash; of several records with one hash the last stands.
fn value_sets(records: &[Record]) -> BTreeMap<&str, &reg_frame::ValueSet> {
    records
        .iter()
        .filter_map(|record| match record {
            Record::ValueSet(set) => Some((set.hash.as_str(), set)),
            _ => None,
        })
        .collect()
}

/// Classification exemptions describe observed column sets, never the canonical book.
fn bound_sentinels(records: &[Record], applied: &mut Applied) -> Result<Vec<String>> {
    let sets = value_sets(records);
    let mut bindings = BTreeMap::<_, BTreeSet<_>>::new();
    for claim in applied
        .overrides
        .iter()
        .filter(|claim| claim.change.kind == "occurrence" && claim.change.field == "classification")
    {
        if let Some(class) = claim.change.value.as_deref() {
            bindings
                .entry((&claim.change.locator, class))
                .or_default()
                .insert(claim.statement.as_str());
        }
    }
    let mut bound = BTreeMap::<_, BTreeSet<_>>::new();
    for record in records {
        let Record::Occurrence(occurrence) = record else {
            continue;
        };
        let classes = occurrence
            .classification
            .iter()
            .chain(occurrence.classification_windows.iter().map(|w| &w.version));
        for class in classes {
            let class = class.as_str();
            let statements = occurrence
                .locators()
                .filter_map(|at| bindings.get(&(at, class)))
                .flatten()
                .copied()
                .collect::<BTreeSet<_>>();
            for hash in occurrence
                .valueset
                .iter()
                .chain(occurrence.population_valuesets.iter().map(|p| &p.valueset))
            {
                if statements.is_empty() {
                    return Err(format!(
                    "{}:{}: classification-sentinel-binding-missing: {class} has no curated binding statement",
                    occurrence.locator.input, occurrence.locator.at
                ).into());
                }
                bound
                    .entry((class, hash.as_str()))
                    .or_default()
                    .extend(statements.iter().copied());
            }
        }
    }
    let rows = applied
        .statements
        .iter()
        .map(|statement| (statement.hash.as_str(), statement))
        .collect::<BTreeMap<_, _>>();
    let mut findings = Vec::new();
    for class in &applied.classifications {
        let fqid = format!("class/{}/{}", class.family, class.version);
        let declared = class.sentinel_codes.clone().unwrap_or_default();
        let mut used = BTreeSet::new();
        let mut n_sets = 0;
        for ((_, hash), statements) in bound.iter().filter(|((version, _), _)| *version == fqid) {
            let set = sets
                .get(hash)
                .ok_or_else(|| format!("classification-sentinel-valueset-missing: {hash}"))?;
            let codes = declared
                .iter()
                .filter(|code| set.items.iter().any(|item| &item.code == *code))
                .cloned()
                .collect::<BTreeSet<_>>();
            used.extend(codes.iter().cloned());
            n_sets += 1;
            for statement in statements {
                let row = rows.get(statement).ok_or_else(|| {
                    format!("classification-sentinel-binding-missing: {statement}")
                })?;
                applied.sentinels.push(Sentinels {
                    hash: (*hash).into(),
                    codes: codes.clone(),
                    locator: reg_frame::Locator {
                        input: row.file.clone(),
                        at: format!("line={}", row.line),
                    },
                    statement: (*statement).into(),
                    inventory: Some(class.locator.clone()),
                });
            }
        }
        let unused = declared.difference(&used).count();
        if unused > 0 {
            findings.push(format!("{}:{}: classification-sentinels-unused: {unused} declared codes absent from all bound value sets ({fqid}; {n_sets} bound sets)", class.locator.input, class.locator.at));
        }
    }
    Ok(findings)
}

/// Local setters are complete claims; classification lists are additive exemptions.
#[allow(clippy::too_many_lines)]
fn sentinel_conflicts(
    root: &Path,
    records: &[Record],
    applied: &Applied,
) -> Result<(BTreeSet<String>, Vec<String>)> {
    let sets = value_sets(records);
    let classes = applied
        .classifications
        .iter()
        .map(|class| (&class.locator, class))
        .collect::<BTreeMap<_, _>>();
    let mut canonical = BTreeMap::new();
    for (at, class) in &classes {
        let set = sets.get(class.valueset.as_str()).ok_or_else(|| {
            inventory_error(
                root,
                at,
                format!(
                    "classification-reference-unresolved: value set {}",
                    class.valueset
                ),
            )
        })?;
        canonical.insert(
            *at,
            set.items
                .iter()
                .map(|item| item.code.as_str())
                .collect::<BTreeSet<_>>(),
        );
    }
    let mut groups = BTreeMap::<&str, Vec<&Sentinels>>::new();
    for declaration in &applied.sentinels {
        groups
            .entry(&declaration.hash)
            .or_default()
            .push(declaration);
    }
    let mut conflicts = BTreeSet::new();
    let mut refusals = BTreeSet::new();
    let mut refuse = |declaration: &Sentinels, other: &Sentinels, detail: String| {
        conflicts.insert(declaration.statement.clone());
        refusals.insert(inventory_error(
            root,
            &declaration.locator,
            format!(
                "sentinel-conflict: shared value set {} {detail}; other binding {}:{}",
                declaration.hash,
                other.locator.input,
                other.locator.at.trim_prefix("line="),
            ),
        ));
    };
    for declarations in groups.values() {
        let local = declarations
            .iter()
            .copied()
            .filter(|d| d.inventory.is_none())
            .collect::<Vec<_>>();
        if let Some(first) = local.first()
            && let Some(rival) = local.iter().find(|d| d.codes != first.codes)
        {
            for declaration in &local {
                let other = if declaration.codes == first.codes {
                    *rival
                } else {
                    *first
                };
                refuse(
                    declaration,
                    other,
                    "has disagreeing local sentinel lists".into(),
                );
            }
        }
        let mut versions = BTreeMap::<_, Vec<_>>::new();
        for declaration in declarations {
            if let Some(at) = &declaration.inventory {
                versions.entry(at).or_default().push(*declaration);
            }
        }
        for (at, claims) in &versions {
            for (other_at, other_claims) in &versions {
                let (class, other) = (classes[at], classes[other_at]);
                let bad = claims[0]
                    .codes
                    .iter()
                    .filter(|code| canonical[other_at].contains(code.as_str()))
                    .collect::<Vec<_>>();
                if bad.is_empty() {
                    continue;
                }
                let detail = format!(
                    "lists codes {bad:?} from class/{}/{} that are canonical in class/{}/{} (inventory {}:{} and {}:{})",
                    class.family,
                    class.version,
                    other.family,
                    other.version,
                    at.input,
                    at.at.trim_prefix("line="),
                    other_at.input,
                    other_at.at.trim_prefix("line="),
                );
                for declaration in claims {
                    refuse(declaration, other_claims[0], detail.clone());
                }
                for declaration in other_claims {
                    refuse(declaration, claims[0], detail.clone());
                }
            }
        }
    }
    Ok((conflicts, refusals.into_iter().collect()))
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Refusal {
    pub register: Option<String>,
    pub message: String,
}

impl Refusal {
    fn scoped(statement: &LocatedStatement, message: String) -> Self {
        Self {
            register: Some(format!("{}/{}", statement.provider, statement.register)),
            message,
        }
    }
}

/// An error raised after refused statements were skipped may be their consequence: a
/// skipped move can leave a ledger anchor's source key unneeded. The refusals, the
/// likely cause, are reported before it (#2471).
pub(super) fn after_refusals(
    refusals: &[Refusal],
    error: crate::error::Error,
) -> crate::error::Error {
    if refusals.is_empty() {
        return error;
    }
    format!(
        "{} curation refusals, reported first; the error after them may follow from the skipped statements:\n  {}\nthen: {error}",
        refusals.len(),
        refusals
            .iter()
            .map(|r| r.message.replace('\n', "\n    "))
            .collect::<Vec<_>>()
            .join("\n  ")
    )
    .into()
}

fn refusal_findings(refusals: &[Refusal], record: bool) -> Result<Vec<String>> {
    if record && !refusals.is_empty() {
        return Err(refusals
            .iter()
            .map(|r| r.message.as_str())
            .collect::<Vec<_>>()
            .join("\n")
            .into());
    }
    Ok(refusals
        .iter()
        .map(|r| format!("{} (statement skipped)", r.message))
        .collect())
}

/// The accepted frame and its curated provenance. No reader output is mutated.
#[derive(Default)]
pub(super) struct Applied {
    pub sets: Vec<reg_resolve::curation::apply::SetPresentation>,
    pub records: Vec<Record>,
    pub findings: Vec<String>,
    pub refusals: Vec<Refusal>,
    pub statements: Vec<crate::emit::StatementRow>,
    pub overrides: Vec<reg_resolve::provenance::Claim>,
    pub classifications: Vec<reg_resolve::curation::apply::Classification>,
    pub variables: BTreeMap<reg_resolve::OccurrenceKey, String>,
    pub metadata: Vec<reg_resolve::curation::apply::Metadata>,
    pub sentinels: Vec<Sentinels>,
    /// Code lists `set value_set_drop` shortened, as (new hash, hash before).
    pub shortened: BTreeSet<(String, String)>,
    pub links: Vec<(LocatedStatement, Premise)>,
    pub linked: Option<crate::link::Curated>,
    /// The final records resolved, once computed: later checks and the build reuse it
    /// rather than resolving the whole catalog again (#2196).
    pub resolved: Option<Vec<reg_resolve::Resolved>>,
    /// Each release's delivered table name by its locator ([`delivered_names`]).
    pub delivered: BTreeMap<reg_frame::Locator, String>,
}

/// Each release's delivered table name, by its locator (kept through a move), as the
/// parent stage leaves the frame: the name of the table its reader placed it in, or the
/// table it was asserted into. An unnamed table's is its handle, or the register's name
/// for the implicit table, as resolve names it. Curated names come later and never count.
fn delivered_names(records: &[Record]) -> BTreeMap<reg_frame::Locator, String> {
    let mut tables = BTreeMap::new();
    let mut registers = BTreeMap::new();
    for record in records {
        match record {
            Record::Table(t) => {
                if let Some(name) = &t.name {
                    tables
                        .entry((&t.provider, &t.register, &t.table))
                        .or_insert(name);
                }
            }
            Record::Register(r) => {
                registers
                    .entry((&r.provider, &r.register))
                    .or_insert(r.name.as_ref().unwrap_or(&r.register));
            }
            _ => {}
        }
    }
    records
        .iter()
        .filter_map(|record| {
            let Record::Release(r) = record else {
                return None;
            };
            let named = tables.get(&(&r.provider, &r.register, &r.table)).copied();
            let implicit = || {
                r.table
                    .is_empty()
                    .then(|| registers.get(&(&r.provider, &r.register)).copied())
                    .flatten()
            };
            let name = named.or_else(implicit).unwrap_or(&r.table);
            Some((r.locator.clone(), name.clone()))
        })
        .collect()
}

/// Every curated sentinel code by value-set hash.
pub(super) fn sentinel_codes<'a>(
    declarations: impl IntoIterator<Item = &'a Sentinels>,
) -> BTreeMap<String, BTreeSet<String>> {
    let mut sets = BTreeMap::<_, BTreeSet<_>>::new();
    for declaration in declarations {
        sets.entry(declaration.hash.clone())
            .or_default()
            .extend(declaration.codes.iter().cloned());
    }
    sets
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Parents,
    Coverage,
    Periods,
    Moves,
    Facts,
    Variables,
    /// Ahead of `Fields`, so a `var:` statement reaches the columns a respelling moves
    /// into its variable (#3178).
    Spelling,
    Fields,
    Sentinels,
    Relations,
}

fn phase(statement: &reg_frame::statement::Statement) -> Phase {
    use reg_frame::statement::{AssertFact, Statement};
    match statement {
        Statement::Assert {
            fact: AssertFact::Table { .. } | AssertFact::Release { .. },
            ..
        } => Phase::Parents,
        Statement::Set { fields, .. } if fields.coverage.is_some() => Phase::Coverage,
        // `long_format` decides identity (the neighbouring-owner rule skips the column), so
        // it lands in a field stage before variables are resolved.
        Statement::Set { fields, .. }
            if fields.period.is_some() || fields.long_format.is_some() =>
        {
            Phase::Periods
        }
        Statement::Set { fields, .. } if fields.table.is_some() => Phase::Moves,
        Statement::Assert { .. } => Phase::Facts,
        Statement::Set { fields, .. } if fields.variable.is_some() => Phase::Variables,
        Statement::Set { fields, .. } if fields.spelling.is_some() => Phase::Spelling,
        Statement::Set { fields, .. } if fields.sentinels.is_some() => Phase::Sentinels,
        // A series break, like a link, is matched against the final entities.
        Statement::Link { .. } => Phase::Relations,
        Statement::Set { fields, .. } if fields.series_break.is_some() => Phase::Relations,
        Statement::Set { .. } => Phase::Fields,
    }
}

/// Keep field applications small and based on the same immutable phase evidence.
fn field_application(
    records: &[Record],
    statement: &LocatedStatement,
    ledger: &reg_resolve::Ledger,
    premise: &Premise,
    locators: &BTreeMap<&reg_frame::Locator, Vec<usize>>,
    root: &Path,
) -> Result<(
    Vec<usize>,
    Vec<FieldDelta>,
    reg_resolve::curation::apply::Applied,
)> {
    let indices = premise
        .subjects
        .iter()
        .chain(&premise.objects)
        .flat_map(|p| locators.get(&p.locator).into_iter().flatten().copied())
        .filter(|i| belongs(&records[*i], &statement.provider, &statement.register))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let source = indices
        .iter()
        .map(|i| records[*i].clone())
        .collect::<Vec<_>>();
    let at = statement_locator(root, statement)?;
    let mut applied =
        reg_resolve::curation::apply::apply(&source, ledger, &statement.statement, &at, premise)?;
    // Unchanged dependency records need no merge; retaining them repeats source text
    // once per setter. Keep metadata and provenance even when no record changed. A
    // changed record keeps only its changed fields, not both full copies (#2196).
    let mut changed_indices = Vec::new();
    let mut deltas = Vec::new();
    for (at, after) in std::mem::take(&mut applied.edits) {
        if source[at] != after {
            changed_indices.push(indices[at]);
            deltas.push(field_delta(&source[at], &after)?);
        }
    }
    Ok((changed_indices, deltas, applied))
}

/// The serialized fields of a set's output record that differ from its source record, in
/// the output's field order.
type FieldDelta = Vec<(String, serde_json::Value)>;

fn field_delta(before: &Record, after: &Record) -> Result<FieldDelta> {
    let before = serde_json::to_value(before)?;
    let after = serde_json::to_value(after)?;
    let serde_json::Value::Object(after) = after else {
        unreachable!("frame records serialize as objects");
    };
    Ok(after
        .into_iter()
        .filter(|(field, value)| before.get(field) != Some(value))
        .collect())
}

/// The subject fields that the checks after a field stage read: coordinate collisions,
/// assignment validation (`affects`) and applied conflicts (`same_subject`, spans).
/// Keep this list in step with those readers.
const COORDINATE_FIELDS: [&str; 8] = [
    "kind", "provider", "register", "table", "release", "spelling", "key", "period",
];

/// One shared map per distinct coordinate projection, by its canonical line.
type Coordinates = BTreeMap<String, std::sync::Arc<BTreeMap<String, serde_json::Value>>>;

/// A premise reduced to its subjects' locators and coordinate fields. Absent fields stay
/// absent, and equal projections share one map across statements (`interned`): field
/// stages accept ~150k statements over ~2M subjects on the real seed, mostly the same
/// occurrences (crates/DESIGN.md, "Builder memory").
fn coordinate_premise(premise: Premise, interned: &Mutex<Coordinates>) -> Premise {
    type Fields = std::sync::Arc<BTreeMap<String, serde_json::Value>>;
    // Keyed by the source map's address; the entry holds the source `Arc`, so that
    // address cannot be freed and reused while projecting.
    let mut projected =
        BTreeMap::<*const BTreeMap<String, serde_json::Value>, (Fields, Fields)>::new();
    let subjects = premise
        .subjects
        .into_iter()
        .map(|subject| {
            let (_, fields) = projected
                .entry(std::sync::Arc::as_ptr(&subject.fields))
                .or_insert_with(|| {
                    let fields = COORDINATE_FIELDS
                        .iter()
                        .filter_map(|&key| {
                            subject.fields.get(key).map(|v| (key.to_owned(), v.clone()))
                        })
                        .collect::<BTreeMap<_, _>>();
                    let line = reg_frame::canonical_line(&fields);
                    let shared = interned
                        .lock()
                        .expect("the shared coordinate maps")
                        .entry(line)
                        .or_insert_with(|| std::sync::Arc::new(fields))
                        .clone();
                    (subject.fields.clone(), shared)
                });
            reg_resolve::curation::SourcePremise {
                locator: subject.locator,
                fields: fields.clone(),
            }
        })
        .collect();
    Premise {
        subjects,
        objects: Vec::new(),
        members: Vec::new(),
    }
}

/// Independent fields merge as patches, never as whole-record replacements.
fn merge_fields(current: &Record, delta: &FieldDelta) -> Result<Record> {
    let mut current = serde_json::to_value(current)?;
    for (field, value) in delta {
        if field == "conflicts" {
            // Independent corrections remove markers from the same source snapshot.
            if let Some(conflicts) = current
                .get_mut(field)
                .and_then(serde_json::Value::as_array_mut)
            {
                conflicts.retain(|field| {
                    value
                        .as_array()
                        .expect("source conflict list")
                        .contains(field)
                });
            }
        } else if field == "classification_windows" {
            // Each window statement adds its windows to the same snapshot's list; overlapping
            // windows were already refused as conflicting statements.
            let mut windows: Vec<reg_frame::ClassificationWindow> =
                serde_json::from_value(current[field].take()).unwrap_or_default();
            windows.extend(serde_json::from_value::<Vec<_>>(value.clone())?);
            windows.sort();
            windows.dedup();
            current[field] = serde_json::to_value(windows)?;
        } else {
            current[field] = value.clone();
        }
    }
    Ok(serde_json::from_value(current)?)
}

/// The register's reviewed lock: `curation.lock` or its parts (`Recorded::into_files`).
fn previous(directory: &Path, record: bool) -> Result<Reviewed> {
    let mut reviewed = Reviewed::default();
    if record {
        return Ok(reviewed);
    }
    let mut files = Vec::new();
    for digit in std::iter::once(None).chain(DIGITS.chars().map(Some)) {
        let path = directory.join(digit.map_or_else(|| LOCK.to_owned(), part));
        if path.try_exists()? {
            files.push((digit, path));
        }
    }
    let split = files.iter().any(|(digit, _)| digit.is_some());
    if split {
        if files[0].0.is_none() {
            return Err(format!(
                "{}: both {LOCK} and its parts; run reg-build lock",
                directory.display()
            )
            .into());
        }
        // An empty part holds nothing whose absence the premise checks would notice.
        let missing = DIGITS
            .chars()
            .filter(|digit| !files.iter().any(|(found, _)| *found == Some(*digit)))
            .map(part)
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            return Err(format!(
                "{}: incomplete split lock, missing {}; run reg-build lock",
                directory.display(),
                missing.join(", ")
            )
            .into());
        }
    }
    for (digit, path) in &files {
        reviewed
            .add(read_lock(path)?, *digit)
            .map_err(|e| format!("{}: invalid premise lock: {e}", path.display()))?;
    }
    if let Some((identity, key)) = reviewed.missing_object() {
        let file = match identity.chars().next() {
            Some(digit) if split => part(digit),
            _ => LOCK.to_owned(),
        };
        return Err(format!(
            "{}: invalid premise lock: statement {identity}: missing object {key}; run reg-build lock",
            directory.join(file).display()
        )
        .into());
    }
    Ok(reviewed)
}

fn read_lock(path: &Path) -> Result<Lock> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let value: serde_json::Value = serde_json::from_str(&text)
        .map_err(|e| format!("{}: invalid premise lock: {e}", path.display()))?;
    if value["version"] != 5 {
        return Err(format!(
            "{}: unsupported premise lock version {}; run reg-build lock to re-lock with version 5",
            path.display(),
            value["version"]
        )
        .into());
    }
    Ok(serde_json::from_value(value)
        .map_err(|e| format!("{}: invalid premise lock: {e}", path.display()))?)
}

fn checked_premise(
    statement: &LocatedStatement,
    premise: &Premise,
    old: &Reviewed,
    directory: &Path,
) -> Result<()> {
    let premise = LockedPremise::new(statement, premise);
    match old.premise(&statement.identity).as_ref() {
        None => Err(format!(
            "premise-missing: no reviewed premise in {}; run reg-build lock",
            directory.display()
        )
        .into()),
        Some(previous) if previous != &premise => {
            let mut diff = Vec::new();
            if let (
                LockedSubjects::Variable {
                    count: old_count,
                    identities_sha256: old_identities,
                    texts_sha256: old_texts,
                    ..
                },
                LockedSubjects::Variable {
                    variable,
                    count,
                    identities_sha256,
                    texts_sha256,
                },
            ) = (&previous.subjects, &premise.subjects)
            {
                if old_identities != identities_sha256 {
                    diff.push(format!(
                        "var:{variable}: matched rows changed (old count {old_count}, new count {count})"
                    ));
                } else if old_texts != texts_sha256 {
                    diff.push(format!(
                        "var:{variable}: the provider's labels or definitions on the matched rows \
                         changed; the lock holds their hash, so compare the inputs of the last lock"
                    ));
                }
            }
            if let (LockedSubjects::Rows(old), LockedSubjects::Rows(new)) =
                (&previous.subjects, &premise.subjects)
            {
                row_changes("subject", old, new, &mut diff)?;
            } else {
                changes(
                    &serde_json::to_value(&previous.subjects)?,
                    &serde_json::to_value(&premise.subjects)?,
                    "subjects",
                    &mut diff,
                );
            }
            row_changes("object", &previous.objects, &premise.objects, &mut diff)?;
            let now = code_lists(&premise);
            let gone = code_lists(previous)
                .into_iter()
                .filter(|hash| !now.contains(hash))
                .collect::<Vec<_>>();
            if !gone.is_empty() {
                diff.push(format!(
                    "the last released catalog has the old code lists (valueset.hash, codes in \
                     vs_item): {}",
                    gone.join(", ")
                ));
            }
            Err(format!("premise-changed:\n  {}", diff.join("\n  ")).into())
        }
        Some(_) => Ok(()),
    }
}

/// One curation pass: the curated result, or the statements a refusal drops before the
/// next pass.
enum Pass {
    Done(Box<Applied>),
    Rerun {
        refused: BTreeSet<String>,
        refusals: Vec<Refusal>,
    },
}

/// The most threads that evaluate registers. More save little time and each holds its own
/// register copy and reference view (#2920).
const WORKERS: usize = 4;

/// One register's statements of one stage, and what they are checked against.
struct Work<'k, 's, 'l> {
    provider: &'k &'s String,
    register: &'k &'s String,
    statements: Vec<&'s LocatedStatement>,
    directory: &'l std::path::PathBuf,
    ledger: &'l reg_resolve::Ledger,
    old: &'l Reviewed,
}

/// What evaluating one register's statements contributes to its stage.
#[derive(Default)]
struct Evaluation<'a> {
    accepted: Vec<(&'a LocatedStatement, Premise)>,
    /// Field-stage applications by publication identity.
    applications: BTreeMap<
        String,
        (
            Vec<usize>,
            Vec<FieldDelta>,
            reg_resolve::curation::apply::Applied,
        ),
    >,
    refusals: Vec<Refusal>,
    findings: Vec<String>,
    /// The reviewed premises a `lock` pass records.
    premises: Recorded,
}

/// Curate the records `read` returns. Refused statements contribute neither facts nor
/// provenance: the stages run again without them, on records read again, carrying the
/// refusals and their skipped-statement findings. Each pass is dropped before the next
/// read, so a rerun holds one corpus, and curation keeps no untouched copy of the records
/// (crates/DESIGN.md, "Builder memory").
#[allow(clippy::too_many_arguments)]
pub(super) fn run(
    root: &Path,
    retired: &[crate::retired::Retired],
    statements: &[LocatedStatement],
    read: &mut dyn FnMut() -> Result<Vec<Record>>,
    record: bool,
    registers: &[String],
    base: Option<&crate::external::Context>,
) -> Result<Applied> {
    let mut statements = statements.iter().collect::<Vec<_>>();
    // Each rerun's skipped-statement findings and refusals, in pass order. An error in a
    // later pass reports the earlier refusals first.
    let mut reruns: Vec<(Vec<String>, Vec<Refusal>)> = Vec::new();
    let after = |reruns: &[(Vec<String>, Vec<Refusal>)], error| {
        reruns.iter().rev().fold(error, |error, (_, refusals)| {
            after_refusals(refusals, error)
        })
    };
    let mut applied = loop {
        let pass = read().and_then(|records| {
            run_selected(root, retired, &statements, records, record, registers, base)
        });
        match pass.map_err(|e| after(&reruns, e))? {
            Pass::Done(applied) => break *applied,
            Pass::Rerun { refused, refusals } => {
                let skipped = refusal_findings(&refusals, record).map_err(|e| after(&reruns, e))?;
                statements.retain(|s| !refused.contains(&publication_identity(s)));
                reruns.push((skipped, refusals));
            }
        }
    };
    for (skipped, refusals) in reruns.into_iter().rev() {
        applied.findings.extend(skipped);
        applied.refusals.extend(refusals);
    }
    applied.refusals.sort();
    applied.refusals.dedup();
    Ok(applied)
}

/// Apply parent, bound, period, move, fact, identity and field stages in order. Each phase
/// evaluates an immutable snapshot before applying accepted statements. Other kinds
/// see only that resulting source view. `record` is explicit review acceptance.
#[allow(clippy::too_many_lines)]
fn run_selected(
    root: &Path,
    retired: &[crate::retired::Retired],
    statements: &[&LocatedStatement],
    mut records: Vec<Record>,
    record: bool,
    registers: &[String],
    base: Option<&crate::external::Context>,
) -> Result<Pass> {
    let rerun_without =
        |refused: BTreeSet<String>, refusals: Vec<Refusal>| Ok(Pass::Rerun { refused, refusals });
    let t = std::time::Instant::now();
    let mut result = inventory(root, &records)?;
    crate::timing::done("curation inventory", t);
    let mut evaluated: Vec<(&LocatedStatement, Premise)> = Vec::new();
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for statement in statements {
        groups
            .entry((&statement.provider, &statement.register))
            .or_default()
            .push(*statement);
    }
    let mut selected = BTreeSet::new();
    let mut pending = Vec::new();
    let mut findings = Vec::new();
    let mut refusals = Vec::new();
    let mut conflicts = BTreeSet::new();
    let mut locks = BTreeMap::new();
    let mut premises = BTreeMap::<_, Recorded>::new();
    let t = std::time::Instant::now();
    for (provider, register) in groups.keys() {
        let name = format!("{provider}/{register}");
        selected.insert(name.clone());
        selected.insert((*register).clone());
        let directory = root.join("registers").join(provider).join(register);
        let ledger = ledger(root, provider, register, retired)?;
        let old = previous(&directory, record)?;
        locks.insert((provider, register), (directory, ledger, old));
    }
    crate::timing::done("curation ledgers and locks", t);
    // The claims as they stood before the respelling. The conflict check reads them beside
    // the final ones: earlier stages' statements matched the old coordinates.
    let mut unrespelled = Vec::new();
    let interned = Mutex::new(Coordinates::new());
    for stage in [
        Phase::Parents,
        Phase::Coverage,
        Phase::Periods,
        Phase::Moves,
        Phase::Facts,
        Phase::Variables,
        Phase::Spelling,
        Phase::Fields,
        Phase::Sentinels,
        Phase::Relations,
    ] {
        let fields_stage = matches!(
            stage,
            Phase::Coverage | Phase::Periods | Phase::Spelling | Phase::Fields | Phase::Sentinels
        );
        let structural_stage = matches!(stage, Phase::Parents | Phase::Moves | Phase::Facts);
        let mut field_snapshot = Vec::new();
        if !conflicts.is_empty() {
            break;
        }
        if stage == Phase::Coverage {
            result.delivered = delivered_names(&records);
        }
        let stage_start = std::time::Instant::now();
        let shared = if statements.iter().any(|s| phase(&s.statement) == stage) {
            reg_resolve::curation::SharedSources::new(&records)
        } else {
            reg_resolve::curation::SharedSources::default()
        };
        // Evaluate every register, even when recording only selected locks: linked
        // premises must see the same curated facts as an ordinary build.
        let mut accepted = Vec::new();
        let mut field_applications = BTreeMap::new();
        if fields_stage
            && statements.iter().any(|s| {
                matches!(s.statement, reg_frame::statement::Statement::Set { .. })
                    && phase(&s.statement) == stage
            })
        {
            field_snapshot = reg_resolve::curation::apply::source_keys(
                &records
                    .iter()
                    .filter(|r| coordinates(r).is_some())
                    .collect::<Vec<_>>(),
            );
        }
        // Borrowed from `records`, which the group loop below only reads.
        let registers = by_register(&records);
        let mut locators = BTreeMap::<_, Vec<_>>::new();
        if fields_stage {
            for (i, record) in records.iter().enumerate() {
                let at = match record {
                    Record::ValueSet(r) => Some(&r.locator),
                    _ => coordinates(record).map(|(.., at)| at),
                };
                if let Some(at) = at {
                    locators.entry(at).or_default().push(i);
                }
                if let Record::Occurrence(r) = record {
                    for at in &r.also {
                        locators.entry(at).or_default().push(i);
                    }
                }
            }
        }
        // Registers are evaluated against the same snapshot, on threads in the two stages
        // where that pays (#2920), and their results are merged in register order.
        let work = groups
            .iter()
            .filter_map(|((provider, register), group)| {
                let (directory, ledger, old) = locks.get(&(provider, register))?;
                let statements = group
                    .iter()
                    .copied()
                    .filter(|s| phase(&s.statement) == stage)
                    .collect::<Vec<_>>();
                (!statements.is_empty()).then_some(Work {
                    provider,
                    register,
                    statements,
                    directory,
                    ledger,
                    old,
                })
            })
            .collect::<Vec<_>>();
        let workers = match stage {
            Phase::Fields | Phase::Relations => crate::parallel::cores().min(WORKERS),
            _ => 1,
        };
        // Frozen ahead of the respelling too: a column it moves keeps the variable it had.
        if matches!(stage, Phase::Spelling | Phase::Fields | Phase::Sentinels) {
            // A register's members depend only on its own rows' assignments, so every
            // register's are resolved first and every statement then reads them all.
            let members =
                crate::parallel::map(
                    &work,
                    workers,
                    || (),
                    |(), work| -> Result<_> {
                        let mut members = BTreeMap::new();
                        if work.statements.iter().any(|s| {
                            matches!(s.statement, reg_frame::statement::Statement::Set { .. })
                        }) {
                            let source = register_source(&registers, work.provider, work.register);
                            members = reg_resolve::curation::variable_members(
                                &source,
                                work.ledger,
                                &result.variables,
                            )?;
                        }
                        Ok(members)
                    },
                );
            for register_members in members {
                for (variable, members) in register_members? {
                    for member in members {
                        result
                            .variables
                            .entry(member)
                            .or_insert_with(|| variable.clone());
                    }
                }
            }
        }
        let evaluations = crate::parallel::map(
            &work,
            workers,
            ReferenceCache::default,
            |reference_cache, work| -> Result<_> {
                let mut evaluation = Evaluation::default();
                let Work {
                    provider,
                    register,
                    ref statements,
                    directory,
                    ledger,
                    old,
                } = *work;
                let source = register_source(&registers, provider, register);
                let content = statements.iter().map(|s| &s.statement).collect::<Vec<_>>();
                let references = references(
                    reference_cache,
                    root,
                    &records,
                    &registers,
                    statements,
                    &result.classifications,
                    &result.variables,
                    &shared,
                    retired,
                    base,
                )?;
                let resolutions = reg_resolve::curation::resolve(
                    &source,
                    ledger,
                    &content,
                    &references,
                    &result.variables,
                    &shared,
                );
                for (statement, resolution) in statements.iter().copied().zip(resolutions) {
                    let at = location(statement);
                    let resolved = match resolution {
                        Ok(r) => r,
                        Err(e) => {
                            evaluation
                                .refusals
                                .push(Refusal::scoped(statement, format!("{at}: {e}")));
                            continue;
                        }
                    };
                    if fields_stage
                        && matches!(
                            statement.statement,
                            reg_frame::statement::Statement::Set { .. }
                        )
                    {
                        match field_application(
                            &records,
                            statement,
                            ledger,
                            &resolved.premise,
                            &locators,
                            root,
                        ) {
                            Ok(application) => {
                                evaluation
                                    .applications
                                    .insert(publication_identity(statement), application);
                            }
                            Err(error) => {
                                evaluation
                                    .refusals
                                    .push(Refusal::scoped(statement, format!("{at}: {error}")));
                                continue;
                            }
                        }
                    }
                    if !resolved.conflicts.is_empty() {
                        for other in &resolved.conflicts {
                            evaluation.refusals.push(Refusal::scoped(
                                statement,
                                format!(
                                    "{at}: curation-overlap: overlapping overrides with {}",
                                    location(statements[*other])
                                ),
                            ));
                        }
                        continue;
                    }
                    if !record
                        && let Err(e) =
                            checked_premise(statement, &resolved.premise, old, directory)
                    {
                        evaluation
                            .refusals
                            .push(Refusal::scoped(statement, format!("{at}: {e}")));
                        continue;
                    }
                    if resolved.redundant {
                        evaluation
                            .findings
                            .push(format!("{at}: redundant-set: set equals the source"));
                    }
                    // Only `lock` writes reviewed premises; a build keeps none (#2196).
                    // Recorded here, before the whole premise waits for its application: any
                    // later refusal reruns the pass and drops what it recorded.
                    if record {
                        evaluation.premises.insert(
                            statement.identity.clone(),
                            LockedPremise::new(statement, &resolved.premise),
                            premises.get(&(provider, register)),
                        );
                    }
                    // Field-stage statements apply from `applications`, so later readers
                    // need only each subject's coordinates (#2196).
                    let premise = if fields_stage {
                        coordinate_premise(resolved.premise, &interned)
                    } else {
                        resolved.premise
                    };
                    evaluation.accepted.push((statement, premise));
                }
                if stage == Phase::Fields {
                    crate::sets::memberships(
                        provider,
                        ledger.public_name(register),
                        &result.variables,
                        statements.iter().copied().flat_map(|statement| {
                            evaluation
                                .applications
                                .get(&publication_identity(statement))
                                .into_iter()
                                .flat_map(move |(_, _, applied)| {
                                    applied
                                        .metadata
                                        .iter()
                                        .map(move |metadata| (statement, metadata))
                                })
                        }),
                    )?;
                }
                drop((source, references));
                Ok(evaluation)
            },
        );
        for (work, outcome) in work.iter().zip(evaluations) {
            let evaluation = outcome?;
            let (provider, register) = (work.provider, work.register);
            accepted.extend(
                evaluation
                    .accepted
                    .into_iter()
                    .map(|(statement, premise)| (statement, premise, provider, register)),
            );
            field_applications.extend(evaluation.applications);
            refusals.extend(evaluation.refusals);
            findings.extend(evaluation.findings);
            // A register with nothing recorded gets no lock.
            if !evaluation.premises.statements.is_empty() {
                premises
                    .entry((provider, register))
                    .or_default()
                    .extend(evaluation.premises);
            }
        }
        // The evaluation indexes end with the group loop; the applications below can peak.
        drop((work, registers, locators, shared));
        accepted.sort_by_cached_key(|(s, ..)| {
            use reg_frame::statement::{AssertFact, Statement};
            let dependency = match &s.statement {
                Statement::Assert {
                    fact: AssertFact::Table { .. },
                    ..
                } => 0,
                Statement::Assert {
                    fact: AssertFact::Release { .. },
                    ..
                } => 1,
                Statement::Assert {
                    fact: AssertFact::ClassificationVersion { .. },
                    ..
                } => 2,
                Statement::Assert {
                    fact: AssertFact::Occurrence { .. },
                    ..
                } => 3,
                _ => 4,
            };
            (dependency, publication_identity(s))
        });
        if stage == Phase::Facts {
            // Code lists are definitions consumed by occurrence assertions. Their
            // subject attachment follows occurrences, including newly asserted ones.
            for (statement, ..) in &accepted {
                let at = statement_locator(root, statement)?;
                if let Some(set) =
                    reg_resolve::curation::apply::asserted_value_set(&statement.statement, &at)
                {
                    records.push(Record::ValueSet(set));
                }
            }
        }
        // Identity assignments share the phase snapshot and never rewrite facts.
        let mut assignments = BTreeMap::new();
        if stage == Phase::Variables {
            let registers = by_register(&records);
            for (provider, register) in groups.keys() {
                let group = accepted
                    .iter()
                    .filter(|(_, _, p, r)| *p == provider && *r == register)
                    .collect::<Vec<_>>();
                if group.is_empty() {
                    continue;
                }
                let source = register_source(&registers, provider, register);
                let phase = reg_resolve::curation::apply::AssignmentPhase::new(&source);
                for (statement, premise, _, _) in group {
                    assignments.insert(
                        publication_identity(statement),
                        phase.apply(&statement.statement, premise),
                    );
                }
            }
        }
        let mut slots = structural_stage.then(|| Slots::new(std::mem::take(&mut records)));
        let mut release_moves = Vec::new();
        for (statement, premise, provider, register) in accepted {
            let (_, ledger, _) = &locks[&(provider, register)];
            let locator = statement_locator(root, statement)?;
            let asserted =
                reg_resolve::curation::apply::asserted_value_set(&statement.statement, &locator);
            let hash = asserted.as_ref().map(|set| set.hash.as_str());
            // Moved out, not copied: a refusal drops the whole pass, these with it.
            let mut source = slots
                .as_mut()
                .map_or_else(Vec::new, |slots| slots.take(provider, register, hash));
            if stage == Phase::Relations {
                result.links.push(((*statement).clone(), premise.clone()));
            }
            let application = match stage {
                Phase::Variables => assignments
                    .remove(&publication_identity(statement))
                    .expect("evaluated assignment"),
                Phase::Relations => Ok(reg_resolve::curation::apply::Applied::default()),
                Phase::Coverage
                | Phase::Periods
                | Phase::Spelling
                | Phase::Fields
                | Phase::Sentinels => {
                    if let Some((indices, deltas, applied)) =
                        field_applications.remove(&publication_identity(statement))
                    {
                        for (index, delta) in indices.into_iter().zip(&deltas) {
                            records[index] = merge_fields(&records[index], delta)?;
                        }
                        Ok(applied)
                    } else {
                        Ok(reg_resolve::curation::apply::Applied::default())
                    }
                }
                _ => reg_resolve::curation::apply::apply(
                    &source,
                    ledger,
                    &statement.statement,
                    &locator,
                    &premise,
                ),
            };
            let application = application.and_then(|applied| {
                if stage == Phase::Moves {
                    reg_resolve::curation::apply::rekey(
                        &reg_resolve::curation::apply::source_keys(
                            &source.iter().collect::<Vec<_>>(),
                        ),
                        &reg_resolve::curation::apply::edited(&source, &applied.edits)
                            .collect::<Vec<_>>(),
                        &mut result.variables,
                        &mut result.overrides,
                        &mut result.metadata,
                    )
                    .map_err(|at| {
                        format!(
                            "curation-coordinate-collision: set coordinates collide at {}:{}",
                            at.input, at.at
                        )
                    })?;
                    release_moves.extend(reg_resolve::curation::apply::release_moves(
                        &source,
                        reg_resolve::curation::apply::edited(&source, &applied.edits),
                    ));
                }
                Ok(applied)
            });
            let mut applied = match application {
                Ok(a) => a,
                Err(e) => {
                    let refusal =
                        Refusal::scoped(statement, format!("{}: {e}", location(statement)));
                    refusals.push(refusal);
                    let refused = publication_identity(statement);
                    return rerun_without(BTreeSet::from([refused]), refusals);
                }
            };
            result.sets.extend(applied.sets);
            result.shortened.extend(applied.shortened);
            result.variables.extend(applied.assignments);
            result.metadata.extend(applied.metadata);
            result.sentinels.extend(
                applied
                    .sentinels
                    .into_iter()
                    .map(|(hash, codes)| Sentinels {
                        hash,
                        codes,
                        locator: locator.clone(),
                        statement: publication_identity(statement),
                        inventory: None,
                    }),
            );
            // Past this point curation reads only each subject's coordinates (the conflict,
            // collision and assignment checks), as for the field stages above.
            let premise = if fields_stage {
                premise
            } else {
                coordinate_premise(premise, &interned)
            };
            evaluated.push((statement, premise));
            if !applied.changes.is_empty() {
                result.statements.push(statement_row(root, statement)?);
                result
                    .overrides
                    .extend(
                        applied
                            .changes
                            .iter()
                            .map(|change| reg_resolve::provenance::Claim {
                                change: change.clone(),
                                statement: publication_identity(statement),
                            }),
                    );
                result
                    .classifications
                    .extend(applied.classifications.iter().cloned());
            }
            if let Some(slots) = &mut slots {
                for (at, record) in applied.edits {
                    source[at] = record;
                }
                source.append(&mut applied.appended);
                slots.put(source);
            } else {
                // A field stage adds only the lists `set value_set_drop` shortened.
                records.append(&mut applied.appended);
            }
        }
        if let Some(slots) = slots {
            records = slots.into_records();
        }
        reg_resolve::curation::apply::follow_release_moves(&release_moves, &mut records);
        reg_resolve::curation::apply::merge_emptied_tables(&release_moves, &mut records);
        if fields_stage && !field_snapshot.is_empty() {
            if stage == Phase::Spelling {
                unrespelled.clone_from(&result.overrides);
            }
            let final_coordinates = records
                .iter()
                .filter(|r| {
                    matches!(
                        r,
                        Record::Register(_)
                            | Record::Table(_)
                            | Record::Release(_)
                            | Record::Occurrence(_)
                    )
                })
                .collect::<Vec<_>>();
            if let Err(at) = reg_resolve::curation::apply::rekey(
                &field_snapshot,
                &final_coordinates,
                &mut result.variables,
                &mut result.overrides,
                &mut result.metadata,
            ) {
                for (statement, premise) in &evaluated {
                    let reg_frame::statement::Statement::Set { fields, .. } = &statement.statement
                    else {
                        continue;
                    };
                    if phase(&statement.statement) != stage {
                        continue;
                    }
                    let affected = premise.subjects.iter().any(|subject| {
                        if subject.locator == at {
                            return true;
                        }
                        let text =
                            |key| subject.fields.get(key).and_then(serde_json::Value::as_str);
                        field_snapshot.iter().flatten().any(|key| {
                            let row = &key.identity;
                            key.locators.contains(&at)
                                && text("provider") == Some(row.provider.as_str())
                                && text("register") == Some(row.register.as_str())
                                && text("table") == Some(row.table.as_str())
                                && ((fields.coverage.is_some() && text("kind") == Some("table"))
                                    || (fields.period.is_some()
                                        && text("kind") == Some("release")
                                        && text("release") == row.release.as_deref()))
                        })
                    });
                    if (fields.spelling.is_some()
                        || fields.period.is_some()
                        || fields.coverage.is_some())
                        && affected
                    {
                        conflicts.insert(publication_identity(statement));
                        refusals.push(Refusal::scoped(statement, format!(
                            "{}: curation-coordinate-collision: set coordinates collide at {}:{}",
                            location(statement),
                            at.input,
                            at.at
                        )));
                    }
                }
            }
        }
        if stage == Phase::Variables {
            let registers = by_register(&records);
            for ((provider, register), (_, ledger, _)) in &locks {
                let assignments = evaluated
                    .iter()
                    .filter(|(s, _)| {
                        s.provider.as_str() == provider.as_str()
                            && s.register.as_str() == register.as_str()
                            && matches!(&s.statement, reg_frame::statement::Statement::Set { fields, .. } if fields.variable.is_some())
                    })
                    .collect::<Vec<_>>();
                if assignments.is_empty() {
                    continue;
                }
                let source = register_source(&registers, provider, register);
                if let Err(error) =
                    reg_resolve::curation::validate_assignments(&source, ledger, &result.variables)
                {
                    for (statement, premise) in assignments {
                        if error.affects(premise) {
                            conflicts.insert(publication_identity(statement));
                            refusals.push(Refusal::scoped(
                                statement,
                                format!("{}: {}", location(statement), error.message),
                            ));
                        }
                    }
                }
            }
            if !conflicts.is_empty() {
                break;
            }
        }
        crate::timing::done(&format!("curation stage {stage:?}"), stage_start);
    }
    let t = std::time::Instant::now();
    if !result.links.is_empty() {
        let resolved = resolve_catalog(root, retired, &records, &result)
            .map_err(|e| after_refusals(&refusals, e))?;
        crate::timing::done("curation links: resolve catalog", t);
        let linked = crate::link::curate(root, &resolved, &records, &result.links, base)?;
        if !linked.refusals.is_empty() {
            let messages = linked
                .refusals
                .iter()
                .map(|(hash, message)| Refusal {
                    register: result
                        .links
                        .iter()
                        .find(|(statement, _)| publication_identity(statement) == *hash)
                        .map(|(statement, _)| {
                            format!("{}/{}", statement.provider, statement.register)
                        }),
                    message: message.clone(),
                })
                .collect::<Vec<_>>();
            refusal_findings(&messages, record)?;
            let refused = linked
                .refusals
                .iter()
                .map(|(hash, _)| hash.clone())
                .collect::<BTreeSet<_>>();
            refusals.extend(messages);
            return rerun_without(refused, refusals);
        }
        result.linked = Some(linked);
        result.resolved = Some(resolved);
    }
    let indices = evaluated
        .iter()
        .enumerate()
        .map(|(i, (s, _))| (publication_identity(s), i))
        .collect::<BTreeMap<_, _>>();
    let claims = result
        .overrides
        .iter()
        .chain(&unrespelled)
        // Shared inventory claims have no register evaluation index. Their version
        // identity conflicts are checked below; keep their claims for provenance.
        .filter(|claim| {
            !(claim.change.kind == "class_version"
                && claim.change.locator.input == "classifications.toml")
        })
        .map(|claim| (indices[claim.statement.as_str()], &claim.change))
        .collect::<Vec<_>>();
    let resolved = evaluated
        .iter()
        .map(|(s, p)| (&s.statement, p))
        .collect::<Vec<_>>();
    for (a, b) in reg_resolve::curation::applied_conflicts(&resolved, &claims) {
        let (left, right) = (evaluated[a].0, evaluated[b].0);
        conflicts.insert(publication_identity(left));
        conflicts.insert(publication_identity(right));
        refusals.push(Refusal::scoped(
            left,
            format!(
                "{}: curation-overlap: overlapping overrides with {}",
                location(left),
                location(right)
            ),
        ));
    }
    for (a, b) in reg_resolve::curation::classification_conflicts(&result.classifications) {
        let (left, right) = (&result.classifications[a], &result.classifications[b]);
        for class in [left, right] {
            if let Some(statement) =
                crate::emit::StatementRow::for_locator(&result.statements, &class.locator)
            {
                conflicts.insert(statement.hash.clone());
            }
        }
        refusals.push(Refusal {
            register: None,
            message: format!(
                "{}:{}: curation-overlap: classification version overlaps {}:{}",
                left.locator.input, left.locator.at, right.locator.input, right.locator.at
            ),
        });
    }
    // A register's inline `assert classification-version` states no part, so it may
    // break the part rule of a family classifications.toml gives parts. The inventory
    // comes first in the list and already holds the rule (`inventory`), so the
    // offending entry is always a register statement, which a rerun drops.
    let mut parted = BTreeMap::<&str, &reg_resolve::curation::apply::Classification>::new();
    for class in &result.classifications {
        let first = *parted.entry(class.family.as_str()).or_insert(class);
        if first.part.is_some() == class.part.is_some() {
            continue;
        }
        if let Some(statement) =
            crate::emit::StatementRow::for_locator(&result.statements, &class.locator)
        {
            conflicts.insert(statement.hash.clone());
        }
        refusals.push(Refusal {
            register: None,
            message: format!(
                "{}:{}: classification-part-partial: class/{} states part on some versions only (see {}:{})",
                class.locator.input,
                class.locator.at,
                class.family,
                first.locator.input,
                first.locator.at
            ),
        });
    }
    findings.extend(bound_sentinels(&records, &mut result)?);
    let (sentinel_conflicts, sentinel_refusals) = sentinel_conflicts(root, &records, &result)?;
    conflicts.extend(sentinel_conflicts);
    refusals.extend(sentinel_refusals.into_iter().map(|message| Refusal {
        register: None,
        message,
    }));
    crate::timing::done("curation links and conflicts", t);
    if !conflicts.is_empty() {
        eprintln!(
            "reg-build: timing curation rerun after {} conflicts",
            conflicts.len()
        );
        return rerun_without(conflicts, refusals);
    }

    if !result.sets.is_empty()
        || result.metadata.iter().any(|m| {
            matches!(
                m.value,
                reg_resolve::curation::apply::MetadataValue::Facets { .. }
            )
        })
    {
        let t = std::time::Instant::now();
        let resolved = match result.resolved.take() {
            Some(resolved) => resolved,
            None => resolve_catalog(root, retired, &records, &result)
                .map_err(|e| after_refusals(&refusals, e))?,
        };
        let invalid = reg_resolve::curation::validate_set_presentation(&resolved, &result.sets);
        result.resolved = Some(resolved);
        crate::timing::done("curation set presentation", t);
        if !invalid.is_empty() {
            let by_location = evaluated
                .iter()
                .map(|(statement, _)| statement_locator(root, statement).map(|at| (at, *statement)))
                .collect::<Result<BTreeMap<_, _>, _>>()?;
            let mut refused = BTreeSet::new();
            for error in invalid {
                let statement = by_location.get(&error.at).ok_or_else(|| {
                    format!(
                        "{}:{}: presentation refusal has no originating statement",
                        error.at.input, error.at.at
                    )
                })?;
                refused.insert(publication_identity(statement));
                refusals.push(Refusal::scoped(
                    statement,
                    format!("{}:{}: {}", error.at.input, error.at.at, error.message),
                ));
            }
            eprintln!(
                "reg-build: timing curation rerun after {} presentation refusals",
                refused.len()
            );
            return rerun_without(refused, refusals);
        }
    }
    // The set minimum, on the final memberships, and what a column can hold of a curated
    // date encoding or special value. They run here so that `lock` refuses before it
    // writes any lock (#2468). Without a resolved catalog from the stages above, only the
    // registers with such statements resolve: a register that does not resolve yet must
    // not block another register's lock.
    if let Some(resolved) = &result.resolved {
        crate::sets::final_members(resolved, statements)
            .map_err(|e| after_refusals(&refusals, e.into()))?;
    } else {
        let members = result
            .metadata
            .iter()
            .filter(|m| {
                matches!(
                    m.value,
                    reg_resolve::curation::apply::MetadataValue::Sets(_)
                        | reg_resolve::curation::apply::MetadataValue::DateEncoding { .. }
                        | reg_resolve::curation::apply::MetadataValue::SpecialValues { .. }
                )
            })
            .map(|m| (&m.key.identity.provider, &m.key.identity.register))
            .collect::<BTreeSet<_>>();
        if !members.is_empty() {
            let source = records
                .iter()
                .filter(|r| {
                    coordinates(r).is_none_or(|(provider, register, _)| {
                        members.contains(&(provider, register))
                    })
                })
                .cloned()
                .collect::<Vec<_>>();
            let resolved = resolve_catalog(root, retired, &source, &result)
                .map_err(|e| after_refusals(&refusals, e))?;
            crate::sets::final_members(&resolved, statements)
                .map_err(|e| after_refusals(&refusals, e.into()))?;
        }
    }
    for ((provider, register), (directory, _, _)) in locks {
        if !registers.is_empty()
            && !registers
                .iter()
                .any(|r| r == &format!("{provider}/{register}") || r == *register)
        {
            continue;
        }
        let Some(reviewed) = premises.remove(&(provider, register)) else {
            continue;
        };
        for (file, text) in reviewed.into_files() {
            pending.push((directory.join(file), text));
        }
    }
    if record {
        for register in registers {
            if !selected.contains(register) {
                // A register without statements still exists as a curation directory.
                let found = if let Some((provider, register)) = register.split_once('/') {
                    reg_core::is_slug(provider)
                        && reg_core::is_slug(register)
                        && root
                            .join("registers")
                            .join(provider)
                            .join(register)
                            .is_dir()
                } else {
                    std::fs::read_dir(root.join("registers"))?
                        .filter_map(Result::ok)
                        .any(|p| p.path().join(register).is_dir())
                };
                if !found {
                    return Err(format!("unknown curation register {register:?}").into());
                }
            }
        }
    }
    findings.extend(refusal_findings(&refusals, record)?);
    result.refusals = refusals;
    if record {
        // `pending` holds every serialization before any is written; a refused register
        // never causes a partial review update in another register.
        let mut existing = BTreeSet::new();
        if root.join("registers").is_dir() {
            super::tree(&root.join("registers"), "", &mut existing)?;
        }
        for file in existing {
            let Some((name, _)) = file.rsplit_once('/').filter(|(_, f)| is_lock_file(f)) else {
                continue;
            };
            let path = root.join("registers").join(&file);
            if (registers.is_empty()
                || registers
                    .iter()
                    .any(|r| r == name || name.rsplit('/').next() == Some(r)))
                && !pending.iter().any(|(p, _)| p == &path)
            {
                std::fs::remove_file(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            }
        }
        for (path, bytes) in pending {
            std::fs::write(&path, bytes).map_err(|e| format!("{}: {e}", path.display()))?;
        }
    }
    result.findings = findings;
    result.records = records;
    Ok(Pass::Done(Box::new(result)))
}

/// The complete review surface for publication.
pub(super) fn complete_findings(
    root: &Path,
    retired: &[crate::retired::Retired],
    applied: &mut Applied,
    base: Option<&crate::external::Context>,
) -> Result<Vec<reg_resolve::Resolved>> {
    let t = std::time::Instant::now();
    let precomputed = applied.resolved.take();
    let records = &applied.records;
    let mut resolved = match precomputed {
        Some(resolved) => resolved,
        None => resolve_catalog(root, retired, records, applied)?,
    };
    crate::timing::done("findings: resolve catalog", t);
    let t = std::time::Instant::now();
    let mut sets = BTreeMap::new();
    for record in records {
        if let Record::ValueSet(set) = record {
            sets.entry(set.hash.as_str()).or_insert(set);
        }
    }
    let mut linked = crate::link::resolve(&resolved, records, &[])?;
    crate::timing::done("findings: link", t);
    let t = std::time::Instant::now();
    // The curation run already curated these links against the same records.
    if let Some(curated) = &applied.linked {
        linked.relations.clone_from(&curated.relations);
    } else if !applied.links.is_empty() {
        linked.relations =
            crate::link::curate(root, &resolved, records, &applied.links, base)?.relations;
    }
    crate::timing::done("findings: curate links", t);
    let t = std::time::Instant::now();
    crate::proposals::generate(&mut resolved, &applied.classifications, &sets, &linked)?;
    crate::timing::done("findings: proposals", t);
    Ok(resolved)
}

/// Resolve the curated source snapshot for post-resolve curation validation.
pub(super) fn resolve_catalog(
    root: &Path,
    retired: &[crate::retired::Retired],
    records: &[Record],
    applied: &Applied,
) -> Result<Vec<reg_resolve::Resolved>> {
    let sets = value_sets(records);
    // `set sentinels` only: a classification's exemptions are bound after the first
    // resolve here, and its sets are never typed by the integer-code rule.
    let declared = sentinel_codes(applied.sentinels.iter().filter(|s| s.inventory.is_none()));
    // One register's copy at a time, not a second copy of every record.
    by_register(records)
        .into_iter()
        .map(|((provider, register), source)| {
            let source = source.into_iter().cloned().collect::<Vec<_>>();
            let ledger = ledger(root, provider, register, retired)?;
            let mut resolved = reg_resolve::resolve(
                &source,
                &ledger,
                &sets,
                &applied.variables,
                &applied.classifications,
                &applied.overrides,
                &declared,
            )?;
            reg_resolve::curation::apply_metadata(&mut resolved, &applied.metadata)?;
            reg_resolve::description_default::apply(&mut resolved);
            Ok(resolved)
        })
        .collect()
}

pub(super) fn statement_row(
    root: &Path,
    statement: &LocatedStatement,
) -> Result<crate::emit::StatementRow> {
    let value = serde_json::to_value(&statement.statement)?;
    Ok(crate::emit::StatementRow {
        hash: publication_identity(statement),
        kind: value["kind"].as_str().expect("statement kind").into(),
        file: statement_locator(root, statement)?.input,
        line: statement.line,
        evidence: value["evidence"].as_str().map(str::to_owned),
        caveat: value["caveat"].as_str().map(str::to_owned),
    })
}
