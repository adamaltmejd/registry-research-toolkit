//! Curation statements: typed content only, without matching, precedence or locks.

use reg_core::SpecialValue;
use reg_core::manifest::{CodeSpelling, Encoding};
use serde::{Deserialize, Serialize};

use crate::address::{Address, PeriodSet};

/// One statement. Its identity is derived from content, never supplied by a curator.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Statement {
    Assert {
        subject: Address,
        fact: AssertFact,
        evidence: String,
        caveat: Option<String>,
    },
    Set {
        subject: Address,
        #[serde(default)]
        fields: Box<SetFields>,
        evidence: String,
        caveat: Option<String>,
    },
    Link {
        subject: Address,
        relation: Relation,
        object: String,
        at: Option<PeriodSet>,
        evidence: String,
        caveat: Option<String>,
    },
}

/// A curator may state facts without introducing opaque provider coordinates.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "entity", rename_all = "kebab-case", deny_unknown_fields)]
pub enum AssertFact {
    Occurrence {
        fields: Box<AssertFields>,
    },
    Release {
        name: String,
        period: PeriodSet,
    },
    Table {
        fields: Box<AssertFields>,
    },
    ValueSet {
        items: Vec<crate::Item>,
    },
    ClassificationVersion {
        family: String,
        version: String,
        items: Vec<crate::Item>,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Relation {
    Continues,
    DerivedFrom,
    LabelOf,
}

/// The closed schema of fields curation can override. Names describe catalog
/// facts; source handles and keys deliberately have no slot here. An unset field is left
/// out of the statement's hash, so adding or renaming one moves no other key.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetFields {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variable: Option<String>,
    /// A table's name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub definition: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operational_definition: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(rename = "type")]
    pub dtype: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub date_encoding: Option<Encoding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spelling: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub period: Option<PeriodSet>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value_set: Option<String>,
    /// Codes taken off the subject occurrences' own code list, stated alone.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value_set_drop: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coded: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sentinels: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub classification: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coverage: Option<PeriodSet>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notice: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sensitive: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identifier: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_key: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sets: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub axes: Option<Vec<SetAxis>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub facets: Option<std::collections::BTreeMap<String, MemberFacet>>,
    /// A series break on the subject (crates/DESIGN.md, "Series breaks"), stated alone.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub series_break: Option<SeriesBreak>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub long_format: Option<bool>,
    /// A table's cumulative deliveries (crates/DESIGN.md, "Cumulative tables"); only
    /// `true`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cumulative: Option<bool>,
    /// A date variable's special values (crates/DESIGN.md, "Date encodings").
    #[serde(skip_serializing_if = "Option::is_none")]
    pub special_values: Option<Vec<SpecialValue>>,
    /// How a delivery writes a variable's codes (crates/DESIGN.md, "Row filters by
    /// code").
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code_spelling: Option<CodeSpelling>,
}

/// A curated series break: the provider's text and, when the text states one, the break
/// day, the first day of `at`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeriesBreak {
    pub at: Option<PeriodSet>,
    pub text: String,
    /// Source breaks this dated break stands for although their text or subject differs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replaces: Vec<ReplacedBreak>,
}

/// A source break named by its exact text on `on` (a `var:`, `table:` or `release:`
/// address; the statement's subject when absent). A table covers its releases' breaks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplacedBreak {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on: Option<String>,
    pub text: String,
}

/// Ordered presentation dimensions declared by a register-local set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetAxis {
    pub id: String,
    pub label: String,
}

/// One coordinate in a set's declared axis. The value is the lexical sort key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberFacet {
    pub value: String,
    pub label: Option<String>,
}

/// Source-shaped facts for assertions, separate from field overrides.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssertFields {
    pub name: Option<String>,
    pub description: Option<String>,
    pub coverage: Option<PeriodSet>,
    pub label: Option<String>,
    pub definition: Option<String>,
    pub unit: Option<String>,
    #[serde(rename = "type")]
    pub dtype: Option<String>,
    pub length: Option<u64>,
    pub sensitive: Option<bool>,
    pub identifier: Option<bool>,
    /// An occurrence's delivered column spelling, where it differs from the fold the
    /// subject carries. Left out of the serialized form when unstated, so adding the
    /// field moved no existing statement identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spelling: Option<String>,
}

impl Statement {
    /// Validate content that serde's closed schemas cannot express.
    ///
    /// # Errors
    /// Missing evidence, an empty operation or an invalid catalog reference.
    pub fn validate(&self) -> Result<(), String> {
        let subject = match self {
            Self::Assert { subject, .. }
            | Self::Set { subject, .. }
            | Self::Link { subject, .. } => subject,
        };
        if matches!(subject, Address::Set(_)) && !matches!(self, Self::Set { .. }) {
            return Err("set-subject: set: subjects support only set statements".into());
        }
        if matches!(subject, Address::TableVariable { .. }) && !matches!(self, Self::Set { .. }) {
            return Err(
                "table-variable-subject: <table>: var: subjects support only set statements".into(),
            );
        }
        let (Self::Assert { evidence, .. }
        | Self::Set { evidence, .. }
        | Self::Link { evidence, .. }) = self;
        if evidence.trim().is_empty() {
            return Err("evidence must not be blank".into());
        }
        match self {
            Self::Set {
                subject, fields, ..
            } => {
                validate_fields(fields)?;
                published_type(fields.dtype.as_deref())?;
                fields.validate_references()?;
                fields.validate_subject(subject)?;
                if fields.cumulative.is_some()
                    && (fields.cumulative == Some(false) || !matches!(subject, Address::Table(_)))
                {
                    return Err(
                        "set-cumulative: cumulative = true requires a table: subject".into(),
                    );
                }
            }
            Self::Assert { fact, .. } => match fact {
                // An occurrence assertion may state no field: its address names the column, and
                // its text continues the earlier run.
                AssertFact::Occurrence { fields } => {
                    if fields.description.is_some() {
                        return Err("description-subject: an occurrence cannot assert a description; use set description on var:<id>".into());
                    }
                }
                AssertFact::Table { fields } => validate_fields(fields)?,
                AssertFact::Release { name, .. } if name.trim().is_empty() => {
                    return Err("asserted release name must not be blank".into());
                }
                AssertFact::ValueSet { items }
                | AssertFact::ClassificationVersion { items, .. } => {
                    let mut codes = std::collections::BTreeSet::new();
                    if items.iter().any(|item| !codes.insert(&item.code)) {
                        return Err("asserted value set contains a duplicate code".into());
                    }
                    if let AssertFact::ClassificationVersion {
                        family, version, ..
                    } = fact
                    {
                        format!("class/{family}/{version}")
                            .parse::<reg_core::Fqid>()
                            .map_err(|e| e.to_string())?;
                    }
                }
                AssertFact::Release { .. } => {}
            },
            Self::Link { object, .. } => {
                if matches!(object.parse::<Address>(), Ok(Address::Set(_)))
                    || matches!(
                        object.parse::<reg_core::Fqid>(),
                        Ok(reg_core::Fqid::Set { .. })
                    )
                {
                    return Err(
                        "set-subject: sets are presentation only and cannot be relation endpoints"
                            .into(),
                    );
                }
                if let Err(error) = object.parse::<Address>()
                    && object.parse::<reg_core::Fqid>().is_err()
                {
                    return Err(format!("invalid link object: {error}"));
                }
            }
        }
        Ok(())
    }

    /// Publication and synthetic source identities include the owning register.
    /// Local premise locks still use [`Self::identity`] within their register file.
    #[must_use]
    pub fn scoped_identity(&self, provider: &str, register: &str) -> String {
        reg_core::sha256_hex(crate::canonical_line(&(
            provider,
            register,
            self.identity(),
        )))
    }

    /// SHA-256 of normalized typed content, independent of TOML order and layout.
    /// `evidence` is left out: it is commentary on the statement, not a premise, so
    /// editing it never moves a lock key, an asserted occurrence's `stmt:` source key or
    /// an id anchor (maintainer ruling, 2026-11-04).
    ///
    /// # Panics
    /// Only if the typed model gains content that JSON cannot serialize.
    #[must_use]
    pub fn identity(&self) -> String {
        let mut normalized = self.clone();
        match &mut normalized {
            Self::Set { fields, .. } => fields.normalize(),
            Self::Assert { fact, .. } => match fact {
                AssertFact::ValueSet { items }
                | AssertFact::ClassificationVersion { items, .. } => {
                    items.sort();
                }
                AssertFact::Occurrence { .. }
                | AssertFact::Table { .. }
                | AssertFact::Release { .. } => {}
            },
            Self::Link { object, .. } => {
                if let Ok(address) = object.parse::<Address>() {
                    *object = address.to_string();
                }
            }
        }
        let mut tree = serde_json::to_value(&normalized).expect("statements serialize");
        tree.as_object_mut()
            .expect("a statement serializes as an object")
            .remove("evidence");
        reg_core::sha256_hex(crate::canonical_line(&tree))
    }
}

impl SetFields {
    fn validate_subject(&self, subject: &Address) -> Result<(), String> {
        // An unset field is not serialized, so the keys are the stated fields.
        let stated = serde_json::to_value(self).map_err(|e| e.to_string())?;
        let only = |fields: &[&str]| {
            stated
                .as_object()
                .into_iter()
                .flatten()
                .all(|(key, _)| fields.contains(&key.as_str()))
        };
        if matches!(subject, Address::Set(_)) {
            if !only(&["label", "description", "axes"]) {
                return Err(
                    "set-fields: a set: subject accepts only label, description and axes".into(),
                );
            }
            // Label, description and axes may each come from their own statement, with
            // its own evidence; a set without a curated label is named by its slug.
            if self.label.as_ref().is_some_and(|v| v.trim().is_empty()) {
                return Err("set-label: a set label must not be blank".into());
            }
        } else if self.axes.is_some() {
            return Err("set-axes-subject: axes require a set: subject".into());
        }
        if (self.sensitive.is_some() || self.identifier.is_some())
            && !matches!(subject, Address::Variable(_))
        {
            return Err(
                "set-flag-subject: sensitive and identifier are facts of a variable; state them on var:<id>"
                    .into(),
            );
        }
        // These apply before, or while, columns reach their variable (`set variable`, a
        // respelling), so a `var:` statement would silently miss some.
        if matches!(subject, Address::Variable(_))
            && (self.period.is_some()
                || self.long_format.is_some()
                || self.coverage.is_some()
                || self.table.is_some()
                || self.variable.is_some()
                || self.spelling.is_some())
        {
            return Err(
                "set-early-subject: period, long_format, coverage, table, variable and spelling do not take a var: subject; select the columns, release or table"
                    .into(),
            );
        }
        // A respelling applies in a stage of its own, ahead of the other fields.
        if self.spelling.is_some() && !only(&["spelling"]) {
            return Err("spelling-alone: a spelling is stated in a statement of its own".into());
        }
        if let Some(series_break) = &self.series_break {
            if !only(&["series_break"]) {
                return Err(
                    "series-break-alone: a series break is stated in a statement of its own".into(),
                );
            }
            series_break.validate()?;
        }
        // A row key belongs to a variable in a table, so it holds under every spelling and
        // source key that variable has there, including ones a later pin adds.
        if matches!(subject, Address::TableVariable { .. }) {
            if !only(&["row_key"]) {
                return Err("set-fields: a <table>: var: subject accepts only row_key".into());
            }
        } else if self.row_key.is_some() {
            return Err("set-row-key-subject: row_key requires a <table>: var:<id> subject".into());
        }
        if self.facets.is_some() && !matches!(subject, Address::Variable(_)) {
            return Err("set-facet-subject: facets require a var: subject".into());
        }
        if self.value_set_drop.as_ref().is_some_and(Vec::is_empty) {
            return Err("set-value-set-drop: list at least one code".into());
        }
        if let Some(values) = &self.special_values {
            validate_special_values(values, subject)?;
        }
        if self.code_spelling.is_some() && !matches!(subject, Address::Variable(_)) {
            return Err("set-code-spelling-subject: code_spelling requires a var: subject".into());
        }
        if self.description.is_some() && matches!(subject, Address::Occurrence { .. }) {
            return Err("description-subject: set description requires a var:, set:, table: or release: subject; occurrence descriptions are not supported".into());
        }
        if matches!(subject, Address::Variable(_) | Address::Set(_))
            && self
                .description
                .as_ref()
                .is_some_and(|text| text.trim().is_empty())
        {
            return Err(
                "description-empty: a variable or set description must not be blank".into(),
            );
        }
        Ok(())
    }

    fn validate_references(&self) -> Result<(), String> {
        if let Some(table) = &self.table {
            slug(table)?;
        }
        if let Some(variable) = &self.variable
            && variable != "none"
        {
            slug(variable)?;
        }
        for value in self.sets.iter().chain(&self.tags).flatten() {
            slug(value)?;
        }
        if let Some(reference) = &self.classification {
            match reference.parse::<reg_core::Fqid>() {
                Ok(reg_core::Fqid::ClassVersion { .. }) => {}
                _ => {
                    return Err(
                        "classification must be a class/<family>/<version> reference".into(),
                    );
                }
            }
        }
        let mut axes = std::collections::BTreeSet::new();
        for axis in self.axes.iter().flatten() {
            slug(&axis.id)?;
            if axis.label.trim().is_empty() || !axes.insert(&axis.id) {
                return Err("set-axis-invalid: axes require unique ids and nonblank labels".into());
            }
        }
        for (axis, facet) in self.facets.iter().flatten() {
            slug(axis)?;
            if facet.value.trim().is_empty()
                || facet.label.as_ref().is_some_and(|v| v.trim().is_empty())
            {
                return Err("set-facet-invalid: facet values and labels must not be blank".into());
            }
        }
        value_set_reference(self.value_set.as_deref())
    }

    fn normalize(&mut self) {
        for values in [
            &mut self.sentinels,
            &mut self.sets,
            &mut self.tags,
            &mut self.value_set_drop,
        ]
        .into_iter()
        .flatten()
        {
            values.sort();
            values.dedup();
        }
        if let Some(values) = &mut self.special_values {
            values.sort();
        }
    }
}

impl SeriesBreak {
    fn validate(&self) -> Result<(), String> {
        if self.text.trim().is_empty() {
            return Err("series-break-text: a series break's text must not be blank".into());
        }
        if let Some(at) = &self.at
            && !matches!(&at.intervals()[..], [(start, _)] if start != crate::OPEN_START)
        {
            return Err("series-break-at: a series break's at is one period with a first day (\"2022\", \"2009-05\")".into());
        }
        if !self.replaces.is_empty() && self.at.is_none() {
            return Err(
                "series-break-replaces: only a dated series break replaces source breaks".into(),
            );
        }
        for replaced in &self.replaces {
            if replaced.text.trim().is_empty() {
                return Err(
                    "series-break-replaces: a replaced break's text must not be blank".into(),
                );
            }
            if let Some(on) = &replaced.on
                && !matches!(
                    on.parse::<Address>(),
                    Ok(Address::Variable(_) | Address::Table(_) | Address::Release { .. })
                )
            {
                return Err(format!(
                    "series-break-replaces: on = {on:?} is not a var:, table: or release: address"
                ));
            }
        }
        Ok(())
    }
}

fn validate_special_values(values: &[SpecialValue], subject: &Address) -> Result<(), String> {
    if !matches!(subject, Address::Variable(_)) {
        return Err("set-special-values-subject: special_values require a var: subject".into());
    }
    let mut codes = std::collections::BTreeSet::new();
    if values.is_empty()
        || values.iter().any(|value| {
            !SpecialValue::is_code(&value.code)
                || !codes.insert(&value.code)
                || value.label.as_ref().is_some_and(|l| l.trim().is_empty())
        })
    {
        return Err("set-special-values: list distinct codes, each digits, YYYYMM00, YYYY0000 or YYYY00, with no blank label".into());
    }
    Ok(())
}

/// The frame fields curation names differently, as (curation, frame); every other
/// field has one name in both.
pub const RENAMED_FIELDS: [(&str, &str); 3] = [
    ("type", "dtype"),
    ("spelling", "column"),
    ("value_set", "valueset"),
];

/// The frame field a curation field name sets.
#[must_use]
pub fn frame_field(name: &str) -> &str {
    RENAMED_FIELDS
        .iter()
        .find(|(curation, _)| *curation == name)
        .map_or(name, |(_, frame)| frame)
}

/// The curation name of a frame field.
#[must_use]
pub fn curation_field(name: &str) -> &str {
    RENAMED_FIELDS
        .iter()
        .find(|(_, frame)| *frame == name)
        .map_or(name, |(curation, _)| curation)
}

fn validate_fields(fields: &impl Serialize) -> Result<(), String> {
    let value = serde_json::to_value(fields).expect("field values serialize without floats");
    if value
        .as_object()
        .expect("fields are an object")
        .values()
        .all(serde_json::Value::is_null)
    {
        return Err("fields must state at least one field".into());
    }
    Ok(())
}

/// A `set` states a type under its published name only (`integer`, `text`, ...), so an
/// override never reads as a reader alias such as `char`, which the integer-code rule
/// rewrites (#2071). An `assert` transcribes a delivery in reader vocabulary, so the rule
/// reads its `char` like a source record's.
fn published_type(dtype: Option<&str>) -> Result<(), String> {
    match dtype {
        Some(t) if reg_core::project::ColumnType::parse(t).is_none() => Err(format!(
            "type-name: type {t:?} is not a published type name (integer, decimal, text, date, datetime, boolean, geometry, uuid, binary, identifier)"
        )),
        _ => Ok(()),
    }
}

fn value_set_reference(hash: Option<&str>) -> Result<(), String> {
    if let Some(hash) = hash
        && !reg_core::is_sha256_hex(hash)
    {
        return Err("value_set must be a lowercase SHA-256 content hash".into());
    }
    Ok(())
}

fn slug(value: &str) -> Result<(), String> {
    if reg_core::is_slug(value) {
        Ok(())
    } else {
        Err(format!("{value:?} is not a catalog slug"))
    }
}
