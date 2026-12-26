//! `reg-frame`: the source frame, the one record shape every reader produces
//! (`crates/DESIGN.md`, "The catalog builder").
//!
//! A frame states registers, tables, stated deliveries (releases), documented columns
//! (occurrences), value sets, and the links and notices the source states between and
//! about them, each with a locator back to its input. Nothing here names a provider or a
//! file format: provider coordinates survive only as opaque strings (source keys, handles,
//! locators). Dates are inclusive ISO days, the convention of `reg-core`'s interval
//! algebra; an absent bound is unstated, never invented.
//!
//! Frames serialize as canonical JSONL: one record per line, keys sorted, no floats,
//! records sorted. Two pins of one input give two diffable frames.

pub mod address;
pub mod statement;

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

/// The first and last day of open time: an unstated bound, once a stage must name one.
pub const OPEN_START: &str = "0001-01-01";
pub const OPEN_END: &str = "9999-12-31";

/// The interval of a stated `from`/`to`, open where a bound is unstated.
#[must_use]
pub fn bounds(from: Option<&str>, to: Option<&str>) -> reg_core::Interval {
    (
        from.unwrap_or(OPEN_START).to_owned(),
        to.unwrap_or(OPEN_END).to_owned(),
    )
}

/// Where a fact was stated: the input (a path relative to the inputs root) and a
/// position inside it, both opaque to everything but the reader that wrote them.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Locator {
    pub input: String,
    pub at: String,
}

/// A recognized neutral dtype, including unknown evidence with no family.
#[derive(Debug, Clone, Copy)]
pub struct Dtype {
    pub family: Option<&'static str>,
    pub widening: u8,
    /// The one name the catalog publishes for this dtype; `None` publishes unknown
    /// (NULL). Readers and curation may keep aliases (`int`, `char`); the catalog never
    /// does (#2071).
    pub published: Option<&'static str>,
}

/// The closed vocabulary and widening order of frame and curation dtypes.
#[must_use]
pub fn dtype_info(dtype: &str) -> Option<Dtype> {
    let (family, widening, published) = match dtype {
        "int" | "integer" => (Some("integer"), 0, Some("integer")),
        "decimal" => (Some("decimal"), 0, Some("decimal")),
        "char" | "text" => (Some("text"), 0, Some("text")),
        "date" => (Some("temporal"), 0, Some("date")),
        "datetime" => (Some("temporal"), 1, Some("datetime")),
        "boolean" => (Some("boolean"), 0, Some("boolean")),
        "geometry" => (Some("geometry"), 0, Some("geometry")),
        "uuid" => (Some("uuid"), 0, Some("uuid")),
        "binary" => (Some("binary"), 0, Some("binary")),
        "unspecified" => (None, 0, None),
        "identifier" => (Some("identifier"), 0, Some("identifier")),
        _ => return None,
    };
    Some(Dtype {
        family,
        widening,
        published,
    })
}

/// The widest compatible source dtype: known before unknown, then widening order,
/// then lexical alias order. Length is a separate maximum within the known family.
///
/// # Panics
/// An input dtype has not passed the closed-map validation at its read boundary.
#[must_use]
pub fn widest_dtype<'a>(dtypes: impl IntoIterator<Item = &'a str>) -> Option<&'a str> {
    dtypes.into_iter().max_by_key(|dtype| {
        let info = dtype_info(dtype).expect("validated dtype");
        (info.family.is_some(), info.widening, *dtype)
    })
}

/// A register as its source states it. `register` is the source handle; with no
/// `bind` statement it is also the catalog slug.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Register {
    pub provider: String,
    pub register: String,
    pub name: Option<String>,
    pub description: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub locator: Locator,
}

/// A table (a row shape) as its source states it. An empty `table` handle is the
/// register's one implicit table, used when the source states no tables.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Table {
    pub provider: String,
    pub register: String,
    pub table: String,
    pub name: Option<String>,
    pub description: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    /// `year`, `half`, `quarter`, `month`, `day` or `irregular`, from a stated
    /// frequency the reader's config recognises.
    pub cadence: Option<String>,
    pub locator: Locator,
    /// Curated table kind; source readers leave it unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// Curated: each delivery holds the table from its start to the delivery's own
    /// date (crates/DESIGN.md, "Cumulative tables"). Source readers leave it unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cumulative: Option<bool>,
}

/// A population a release states, in the source's order.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Population {
    pub name: String,
    pub definition: Option<String>,
    /// The stated reference day, when the source gives one day.
    pub day: Option<String>,
}

/// A delivery of one table as its source states it. Never synthesized. `release` is
/// the source handle. The reader's name grammar places `name` in time: `from`, `to`
/// and `grain` are all stated or, for a name it cannot place, all absent.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Release {
    pub provider: String,
    pub register: String,
    pub table: String,
    pub release: String,
    pub name: String,
    pub description: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    /// `year`, `half`, `quarter`, `month`, `day` or `span`.
    pub grain: Option<String>,
    /// `final`, `preliminary` or `unstated`.
    pub edition: String,
    /// Words of the name beside its period, which tell same-period deliveries apart.
    pub qualifier: Option<String>,
    #[serde(default)]
    pub populations: Vec<Population>,
    pub locator: Locator,
}

/// A value set an occurrence states for one of its release's populations, when its
/// rows disagree (`population` indexes [`Release::populations`]). Rows of one
/// population that name different sets give that population several, as alternatives.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PopulationValueSet {
    pub population: usize,
    pub valueset: String,
}

/// One column as documented over one stated period. `column` is the exact spelling;
/// empty, the source documents the variable in this period without a column (a gap
/// marker). `source_key` is the reader's opaque identity evidence: the provider's
/// variable id, else the folded name.
///
/// An occurrence of a release takes the release's period and states no bounds.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Occurrence {
    pub provider: String,
    pub register: String,
    pub table: String,
    pub release: Option<String>,
    pub column: String,
    pub source_key: String,
    pub from: Option<String>,
    pub to: Option<String>,
    pub label: Option<String>,
    pub definition: Option<String>,
    pub operational_definition: Option<String>,
    pub unit: Option<String>,
    /// The operational definitions and units of a column-year whose source rows
    /// disagree on them ([`Occurrence::state_row_texts`]), in the fields' place.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub row_texts: Vec<RowText>,
    /// Normalized by the reader's type table: `int`, `decimal`, `char`, `date`,
    /// `datetime`; the literal when the table has no entry.
    pub dtype: Option<String>,
    pub length: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub date_encoding: Option<reg_core::manifest::Encoding>,
    /// The content hash of a value set stated in the same frame.
    pub valueset: Option<String>,
    /// Exact curated version; readers leave this unset. Existence is checked by curation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub classification: Option<String>,
    /// Curated versions bound to year windows inside the occurrence, in time order and
    /// disjoint (#2749). Resolve publishes one part of the occurrence per window and per
    /// unbound remainder; readers leave this empty, and the frame reader refuses it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub classification_windows: Vec<ClassificationWindow>,
    /// Value sets that differ by population, in place of `valueset`.
    #[serde(default)]
    pub population_valuesets: Vec<PopulationValueSet>,
    /// `false` when the source states the column carries no codes (a number or free
    /// text); unstated otherwise.
    pub coded: Option<bool>,
    /// A code system the source names but the frame cannot resolve (a link, a
    /// classification name). Evidence only: classification references are curated.
    pub code_system: Option<String>,
    pub sensitive: Option<bool>,
    /// What the source's own metadata marks of the column, kept apart from `sensitive`,
    /// which curation sets: only the reader of such metadata writes it
    /// (`crates/DESIGN.md`, "Variable flags").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_sensitive: Option<bool>,
    pub identifier: Option<bool>,
    pub locator: Locator,
    /// Other input rows stating the same occurrence, sorted.
    #[serde(default)]
    pub also: Vec<Locator>,
    /// Fields on which those rows disagree, sorted; the first row's value stands as
    /// provisional (`operational_definition` and `unit` follow `row_texts` instead),
    /// and resolve reports a source conflict (F6).
    #[serde(default)]
    pub conflicts: Vec<String>,
    /// Every value the rows state for `label`, `definition` or `dtype`, for each of them in
    /// `conflicts`. Never published: a premise lock checks them, since only the first
    /// row's value stands in the field.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub row_values: BTreeMap<String, BTreeSet<Option<String>>>,
    /// Curated role; source readers leave this unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// Curated: the column is long format (a code column picks each row's variable), so
    /// the neighbouring-owner rule never places it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub long_format: Option<bool>,
    /// Curated: the column is one of its table's row keys. Source readers leave this
    /// unset; `identifier` never implies it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_key: Option<bool>,
    /// The provider's quality note on this row, verbatim (`crates/DESIGN.md`, "Quality
    /// notes"). Curation cannot set it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quality_note: Option<String>,
}

/// One entry of [`Occurrence::row_texts`]: what a source row states of the fields its
/// column-year's rows disagree on. A field they agree on is the occurrence's, not repeated.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowText {
    pub operational_definition: Option<String>,
    pub unit: Option<String>,
}

impl Occurrence {
    /// `locator`, then `also`: every input row that states the occurrence.
    pub fn locators(&self) -> impl Iterator<Item = &Locator> + Clone {
        std::iter::once(&self.locator).chain(&self.also)
    }

    /// States the operational definition and unit of a column-year from the values of its
    /// source `rows`, blanks already left out (`crates/DESIGN.md`, "Row texts"). Texts
    /// equal by [`reg_core::wording_key`] are one, spelled as the first of them by bytes.
    /// A field with one text left is the occurrence's; a field with several is empty there
    /// and listed per row in `row_texts`. The order of `rows` does not matter.
    pub fn state_row_texts(&mut self, rows: &[RowText]) {
        let definitions = distinct(rows.iter().map(|r| r.operational_definition.as_deref()));
        let units = distinct(rows.iter().map(|r| r.unit.as_deref()));
        let only = |texts: &BTreeMap<String, &str>| {
            (texts.len() == 1)
                .then(|| texts.values().next().map(|&t| t.to_owned()))
                .flatten()
        };
        let listed = |texts: &BTreeMap<String, &str>, own: Option<&str>| {
            (texts.len() > 1)
                .then(|| own.map(|t| texts[&text_key(t)].to_owned()))
                .flatten()
        };
        self.operational_definition = only(&definitions);
        self.unit = only(&units);
        self.row_texts = rows
            .iter()
            .map(|r| RowText {
                operational_definition: listed(&definitions, r.operational_definition.as_deref()),
                unit: listed(&units, r.unit.as_deref()),
            })
            .filter(|r| r.operational_definition.is_some() || r.unit.is_some())
            .collect();
        self.row_texts.sort_by(|a, b| {
            let (a_text, b_text) = (&a.operational_definition, &b.operational_definition);
            order(
                a_text.as_deref().map(text_key).as_deref(),
                b_text.as_deref().map(text_key).as_deref(),
            )
            .then_with(|| order(a_text.as_deref(), b_text.as_deref()))
            .then_with(|| order(a.unit.as_deref(), b.unit.as_deref()))
        });
        self.row_texts.dedup();
    }
}

/// The comparison key of a row's text: its wording key, or the text itself where that
/// leaves nothing (`%` and `‰` are punctuation only).
fn text_key(text: &str) -> String {
    let key = reg_core::wording_key(text);
    if key.is_empty() { text.to_owned() } else { key }
}

/// Each distinct text by [`text_key`], spelled as its first original by bytes.
fn distinct<'a>(texts: impl Iterator<Item = Option<&'a str>>) -> BTreeMap<String, &'a str> {
    let mut out = BTreeMap::new();
    for text in texts.flatten() {
        let kept = out.entry(text_key(text)).or_insert(text);
        *kept = text.min(*kept);
    }
    out
}

/// Number-aware order, a missing value first.
fn order(a: Option<&str>, b: Option<&str>) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) => reg_core::natural_cmp(a, b),
        _ => a.is_some().cmp(&b.is_some()),
    }
}

/// A classification version bound to the inclusive days `period` of an occurrence.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClassificationWindow {
    pub period: reg_core::Interval,
    pub version: String,
}

/// One code of a value set; `parent` is another item's code.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Item {
    pub code: String,
    pub label: Option<String>,
    pub parent: Option<String>,
}

/// A code list as stated, with the names the source gives it. Equal content is one
/// value set: [`ValueSet::hash`] is its address.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ValueSet {
    pub hash: String,
    pub items: Vec<Item>,
    #[serde(default)]
    pub names: BTreeSet<String>,
    pub locator: Locator,
}

impl ValueSet {
    /// The value set of `items` (sorted by code, the canonical order), addressed by
    /// the SHA-256 of their canonical JSON. Duplicate codes keep the first label. A
    /// parent that is not an item's code is dropped: the catalog holds a parent only as
    /// an item's ordinal, so the address must be of what the file can hold (a source
    /// naming a chapter code without listing it, e.g. ks87-p, loses that link).
    #[must_use]
    pub fn new(items: Vec<Item>, name: Option<String>, locator: Locator) -> Self {
        Self::counted(items, name, locator).0
    }

    /// [`ValueSet::new`], and how many items named a parent that was dropped, for a
    /// reader to report.
    #[must_use]
    pub fn counted(mut items: Vec<Item>, name: Option<String>, locator: Locator) -> (Self, usize) {
        items.sort_by(|a, b| a.code.cmp(&b.code));
        items.dedup_by(|b, a| a.code == b.code);
        let codes: BTreeSet<String> = items.iter().map(|i| i.code.clone()).collect();
        let mut dropped = 0;
        for item in &mut items {
            if item.parent.as_ref().is_some_and(|p| !codes.contains(p)) {
                item.parent = None;
                dropped += 1;
            }
        }
        let hash = reg_core::sha256_hex(canonical_line(&items));
        let set = Self {
            hash,
            items,
            names: name.into_iter().collect(),
            locator,
        };
        (set, dropped)
    }
}

/// One end of a source-stated link, in source coordinates: the link stage resolves it to a
/// public id. `kind` is `register`, `table`, `release` or `variable`. Exactly one of `register`
/// (a register handle) and `register_name` (a register *name* as the source writes it, matched
/// by fold) is set. `table` is a table handle (table and release ends); `key` a release handle
/// (release) or a source key (variable). A variable key `var:<local-ledger-slug>`
/// instead addresses exactly one resolved variable, for reviewed document attachment. A
/// variable end with `release` and `column` (and `table`) names one occurrence of its key:
/// the end is the one variable that occurrence resolves to, not every piece of the key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    pub kind: String,
    pub provider: String,
    pub register: Option<String>,
    pub register_name: Option<String>,
    pub table: Option<String>,
    pub key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
}

impl Endpoint {
    /// A `kind` end in `provider`, at the register handle `register` when given; set the
    /// other fields with struct update.
    #[must_use]
    pub fn new(kind: &str, provider: &str, register: Option<&str>) -> Self {
        Self {
            kind: kind.to_owned(),
            provider: provider.to_owned(),
            register: register.map(str::to_owned),
            register_name: None,
            table: None,
            key: None,
            release: None,
            column: None,
        }
    }
}

/// A relation the source states: `continues` (the subject takes over from the object, from
/// `at`) or `derived_from` (the subject is derived from the object).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Link {
    /// Serialized as `relation`: the record tag owns `kind`.
    #[serde(rename = "relation")]
    pub kind: String,
    pub subject: Endpoint,
    pub object: Endpoint,
    /// The first day the relation holds (inclusive ISO day), when stated.
    pub at: Option<String>,
    /// The source's own words about it.
    pub note: Option<String>,
    pub locator: Locator,
}

/// A notice the source states about one entity. A series break is published
/// (crates/DESIGN.md, "Series breaks"); any other notice (an end) is a build finding.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Notice {
    pub subject: Endpoint,
    #[serde(default)]
    pub series_break: bool,
    pub at: Option<String>,
    /// The source's words; `None` only for a series break the source says nothing about.
    pub text: Option<String>,
    pub locator: Locator,
}

/// One section of a parsed document.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DocSection {
    pub heading: Option<String>,
    pub page: Option<u32>,
    pub body: String,
}

/// What a document is about, as the source names it; `page` 0 is the whole document.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DocSubject {
    pub endpoint: Endpoint,
    pub page: u32,
}

/// A document the source publishes about its registers: a parsed text or a PDF.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Doc {
    /// SHA-256 (lowercase hex) of the original file's bytes.
    pub hash: String,
    /// `parsed` or `pdf`. Serialized as `doc_kind`: the record tag owns `kind`.
    #[serde(rename = "doc_kind")]
    pub kind: String,
    pub title: String,
    /// The title of the published document this text is taken from; a pdf's is its
    /// `title`. `None` when the source is unknown.
    #[serde(default)]
    pub document_title: Option<String>,
    pub licence: String,
    /// The original file's size.
    pub bytes: u64,
    /// Where the original is published, when it has a URL of its own.
    pub url: Option<String>,
    /// `parsed` only, in order. Empty for `pdf`.
    #[serde(default)]
    pub sections: Vec<DocSection>,
    /// `pdf` only: the bytes as lowercase hex ([`reg_core::hex`]), so the frame stays JSONL.
    pub content: Option<String>,
    #[serde(default)]
    pub subjects: Vec<DocSubject>,
    pub locator: Locator,
}

/// One frame record.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Record {
    Register(Register),
    Table(Table),
    Release(Release),
    ValueSet(ValueSet),
    Occurrence(Occurrence),
    Link(Link),
    Notice(Notice),
    Doc(Doc),
}

/// A reader's whole output for one input: its records, sorted.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Frame {
    pub records: Vec<Record>,
}

impl Frame {
    /// Records in canonical order, duplicates removed.
    #[must_use]
    pub fn new(mut records: Vec<Record>) -> Self {
        records.sort();
        records.dedup();
        Self { records }
    }

    /// The canonical JSONL text: one record per line, keys sorted.
    #[must_use]
    pub fn to_jsonl(&self) -> String {
        let mut out = String::new();
        for record in &self.records {
            out.push_str(&canonical_line(record));
            out.push('\n');
        }
        out
    }
}

/// `value` as one line of canonical JSON: object keys sorted, no insignificant
/// whitespace. Frame types hold no floats (`crates/DESIGN.md`).
///
/// # Panics
/// Never: frame types serialize to JSON.
#[must_use]
pub fn canonical_line<T: Serialize>(value: &T) -> String {
    let mut tree = serde_json::to_value(value).expect("frame records serialize");
    tree.sort_all_objects();
    tree.to_string()
}
