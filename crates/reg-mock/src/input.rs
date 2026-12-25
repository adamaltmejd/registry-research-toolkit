//! The saved catalog answers `compile` reads: HTTP API response documents (`{data,
//! meta}`) saved verbatim by `fetch`. Only the fields compile uses are read, and unknown
//! fields are ignored, since these are another contract's documents
//! (conformance/api/operations.toml), not this crate's.

use reg_core::SpecialValue;
use reg_core::issue::Period;
use reg_core::manifest::{CodeSpelling, Encoding};
use serde::Deserialize;

#[derive(Deserialize)]
pub struct Envelope<T> {
    pub data: T,
    pub meta: Meta,
}

#[derive(Deserialize)]
pub struct Meta {
    pub generation: String,
}

/// `POST /api/project/order`.
#[derive(Deserialize)]
pub struct LogicalOrder {
    pub project: ProjectRef,
    pub entries: Vec<Entry>,
    pub row_keys: Vec<RowKeys>,
    /// The tables of `entries` and `row_keys` whose years are school years.
    pub school_year_tables: Vec<String>,
}

#[derive(Deserialize)]
pub struct ProjectRef {
    pub project_hash: String,
}

#[derive(Deserialize)]
pub struct Entry {
    pub source: String,
    pub binding: usize,
    pub table: String,
    /// The release of a shared day (a concurrent table's); `None` elsewhere.
    pub release: Option<String>,
    pub variable: String,
    pub period: Period,
    pub spelling: String,
}

#[derive(Deserialize)]
pub struct RowKeys {
    pub source: String,
    pub table: String,
    pub release: Option<String>,
    pub period: Period,
    pub columns: Vec<RowKeyColumn>,
}

#[derive(Deserialize)]
pub struct RowKeyColumn {
    pub variable: String,
    pub spelling: String,
}

/// A page of `GET /api/segments/{table}?variable=…`.
#[derive(Deserialize)]
pub struct SegmentPage {
    pub items: Vec<Segment>,
    #[serde(default)]
    pub next_cursor: Option<String>,
}

#[derive(Deserialize)]
pub struct Segment {
    pub variable: String,
    pub table: String,
    /// The release it belongs to, in a table two of whose releases share days.
    #[serde(default)]
    pub release: Option<String>,
    pub period: Period,
    #[serde(rename = "type", default)]
    pub dtype: Option<String>,
    #[serde(default)]
    pub length: Option<i64>,
    /// How a date held as text or a number is written.
    #[serde(default)]
    pub date_encoding: Option<Encoding>,
    /// The variable's values in place of a date.
    #[serde(default)]
    pub special_values: Vec<SpecialValue>,
    /// How the delivery writes the variable's codes, where stated.
    #[serde(default)]
    pub code_spelling: Option<CodeSpelling>,
    #[serde(default)]
    pub value_set: Option<ValueSetRef>,
    /// The classification version the values belong to; no code list by itself.
    #[serde(default)]
    pub classification: Option<String>,
    /// `yes` or `no`; a `no` segment's value set is no code list for its values.
    #[serde(default)]
    pub coded: Option<String>,
    #[serde(default)]
    pub identifier: Option<bool>,
    /// The held file and column of a steward catalog's row; absent elsewhere.
    #[serde(default)]
    pub file: Option<String>,
    #[serde(default)]
    pub column: Option<String>,
}

#[derive(Deserialize)]
pub struct ValueSetRef {
    pub hash: String,
    /// The set's size, on a values page.
    #[serde(default)]
    pub n_items: Option<usize>,
    /// The classification version the set is, on a values page.
    #[serde(default)]
    pub classification: Option<String>,
}

/// A page of `GET /api/values?value_set=…`.
#[derive(Deserialize)]
pub struct ValuesPage {
    pub items: Vec<ValueItem>,
    pub value_set: ValueSetRef,
    #[serde(default)]
    pub next_cursor: Option<String>,
}

#[derive(Deserialize)]
pub struct ValueItem {
    pub code: String,
    pub label: Option<String>,
    pub sentinel: bool,
    /// The code one level up, in a hierarchical set.
    #[serde(default)]
    pub parent: Option<String>,
}
