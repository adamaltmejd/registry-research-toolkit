//! The `project_data.json` types and their two JSON encodings (`crates/reg-core/DESIGN.md`).
//!
//! The types keep the raw spelling of every value (an int year stays an int, `"2018"`
//! stays a string), and serialize every optional field present, absent as `null`, and
//! `panels` as `[]`. That shape is what [`project_hash`] hashes.
//!
//! [`ProjectData::from_value`] is the only way to build a project from JSON: it runs
//! [`crate::validate_structural`] first, which reports every problem and rejects
//! every shape the types would misread (serde reads a struct from a JSON array by
//! position), and deserializes only an accepted document.

use std::collections::BTreeMap;
use std::fmt;

use serde::de::{Deserializer, Error as _};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;

use crate::manifest::{Encoding, Storage, StorageFamily};
use crate::special::SpecialValue;
use crate::structural::validate_source_period;
use crate::{
    Interval, IssueLevel, Period, PeriodToken, ValidationIssue, ValidationResult, merge, quote,
    validate_structural,
};

/// The `project_data.json` contract this runtime reads, exactly.
pub const SCHEMA_VERSION: &str = "10.1.0";

/// The project in `raw`, or the issues that reject it without a catalog: the single
/// entry point the server's validate and order operations share.
///
/// The supported-version decision runs first and alone ([`version_issue`]); then the
/// structural validator, through [`ProjectData::from_value`]. Any JSON value is read:
/// a non-object root is the structural `invalid_root` issue.
///
/// # Errors
///
/// The rejecting result: the one `unsupported_schema_version` issue, or every
/// structural issue.
pub fn check(raw: &Value) -> Result<ProjectData, ValidationResult> {
    if let Some(issue) = version_issue(raw) {
        // Alone: every other check reads the document as the contract it rejects.
        return Err(ValidationResult {
            issues: vec![issue],
        });
    }
    ProjectData::from_value(raw)
}

/// The supported-version decision, taken before any other check reads the document
/// as this contract: a string `schema_version` other than [`SCHEMA_VERSION`] is one
/// `unsupported_schema_version` issue. An absent or non-string one is the structural
/// validator's to report.
fn version_issue(raw: &Value) -> Option<ValidationIssue> {
    let version = raw.get("schema_version")?.as_str()?;
    (version != SCHEMA_VERSION).then(|| ValidationIssue {
        level: IssueLevel::Error,
        code: "unsupported_schema_version",
        path: "/schema_version".into(),
        message: format!(
            "project schema_version {} is not supported: this build reads \
             project_data.json schema {SCHEMA_VERSION} exactly. Re-author the project \
             against the current schema; UPGRADING.md in the regkit plugin \
             (plugins/regkit/UPGRADING.md) says what to change. No tool converts it.",
            quote(version)
        ),
        successor_fqid: None,
    })
}

/// A closed string enum: one list of `(variant, wire name)` pairs gives the serde
/// encoding, the allowed values the validator reports and, with the `openapi`
/// feature, the schema enum.
pub(crate) trait StrEnum: Copy + 'static {
    const ALL: &'static [Self];
    fn as_str(self) -> &'static str;
    fn parse(s: &str) -> Option<Self>;
}

macro_rules! str_enum {
    ($(#[$meta:meta])* $name:ident { $($(#[$vmeta:meta])* $variant:ident = $wire:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum $name { $($(#[$vmeta])* $variant),+ }

        impl $name {
            /// Every value, in declaration order.
            pub(crate) const ALL: &[Self] = &[$(Self::$variant),+];

            /// The wire spelling.
            #[must_use]
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $wire),+ }
            }

            /// The value spelled `s`, if any.
            #[must_use]
            pub fn parse(s: &str) -> Option<Self> {
                Self::ALL.iter().copied().find(|v| v.as_str() == s)
            }
        }

        impl StrEnum for $name {
            const ALL: &'static [Self] = Self::ALL;
            fn as_str(self) -> &'static str {
                self.as_str()
            }
            fn parse(s: &str) -> Option<Self> {
                Self::parse(s)
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }

        /// The wire spellings, as the schema `Project<name>`.
        #[cfg(feature = "openapi")]
        impl utoipa::PartialSchema for $name {
            fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::schema::Schema> {
                utoipa::openapi::schema::ObjectBuilder::new()
                    .schema_type(utoipa::openapi::schema::Type::String)
                    .enum_values(Some([$($wire),+]))
                    .into()
            }
        }

        #[cfg(feature = "openapi")]
        impl utoipa::ToSchema for $name {
            fn name() -> std::borrow::Cow<'static, str> {
                concat!("Project", stringify!($name)).into()
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let s = String::deserialize(deserializer)?;
                Self::parse(&s).ok_or_else(|| D::Error::custom(format!("unknown {}: {s}", stringify!($name))))
            }
        }
    };
}

str_enum!(
    /// A binding's type override, in the catalog's published type names (the list
    /// `reg_frame::dtype_info` publishes; reg-core does not depend on reg-frame).
    ColumnType {
        Integer = "integer",
        Decimal = "decimal",
        Text = "text",
        Date = "date",
        Datetime = "datetime",
        Boolean = "boolean",
        Geometry = "geometry",
        Uuid = "uuid",
        Binary = "binary",
        Identifier = "identifier",
    }
);

impl ColumnType {
    /// The SQL storage family a column of this type is stored in, if it has one.
    #[must_use]
    pub fn storage_family(self) -> Option<StorageFamily> {
        match self {
            Self::Integer | Self::Boolean => Some(StorageFamily::Integer),
            Self::Decimal => Some(StorageFamily::Real),
            Self::Text | Self::Identifier => Some(StorageFamily::Text),
            Self::Date | Self::Datetime => Some(StorageFamily::Date),
            Self::Geometry | Self::Uuid | Self::Binary => None,
        }
    }
}

str_enum!(
    /// The file format of an order's extract files.
    ExtractFormat { Dta = "dta", Parquet = "parquet", Csv = "csv" }
);

str_enum!(
    /// What one row of a source describes.
    Unit {
        Person = "person",
        Firm = "firm",
    }
);

str_enum!(
    /// Override for the statistics class `describe_data.R` computes on a column.
    StatisticsClass {
        Code = "code",
        Number = "number",
        Date = "date",
    }
);

str_enum!(
    /// The physical storage type of a delivered column (`stored.type`).
    StoredType {
        Int32 = "int32",
        Int64 = "int64",
        Float32 = "float32",
        Float64 = "float64",
        Decimal = "decimal",
        Text = "text",
        Boolean = "boolean",
        Date = "date",
        Datetime = "datetime",
    }
);

impl StoredType {
    /// The equivalent SQL storage descriptor for mock generation.
    #[must_use]
    pub fn to_storage(self) -> Storage {
        match self {
            Self::Int32 => Storage {
                dtype: Some("int".to_owned()),
                length: None,
                precision: Some(10),
                scale: Some(0),
            },
            Self::Int64 => Storage {
                dtype: Some("bigint".to_owned()),
                length: None,
                precision: Some(19),
                scale: Some(0),
            },
            Self::Float32 => Storage {
                dtype: Some("real".to_owned()),
                length: None,
                precision: Some(24),
                scale: None,
            },
            Self::Float64 => Storage {
                dtype: Some("float".to_owned()),
                length: None,
                precision: Some(53),
                scale: None,
            },
            Self::Decimal => Storage {
                dtype: Some("decimal".to_owned()),
                length: None,
                precision: Some(18),
                scale: Some(0),
            },
            Self::Text => Storage {
                dtype: Some("varchar".to_owned()),
                length: None,
                precision: None,
                scale: None,
            },
            Self::Boolean => Storage {
                dtype: Some("bit".to_owned()),
                length: None,
                precision: None,
                scale: None,
            },
            Self::Date => Storage {
                dtype: Some("date".to_owned()),
                length: None,
                precision: None,
                scale: None,
            },
            Self::Datetime => Storage {
                dtype: Some("datetime2".to_owned()),
                length: None,
                precision: None,
                scale: None,
            },
        }
    }
}

str_enum!(
    /// File extension for a delimited text delivery.
    #[derive(Default)]
    TextExtension {
        #[default]
        Csv = "csv",
        Txt = "txt",
        Tsv = "tsv",
        Dat = "dat",
    }
);

str_enum!(
    /// Field delimiter for a delimited text delivery.
    #[derive(Default)]
    Separator {
        #[default]
        Comma = ",",
        Semicolon = ";",
        Tab = "\t",
        Pipe = "|",
    }
);

impl Separator {
    #[must_use]
    pub const fn as_char(self) -> char {
        match self {
            Self::Comma => ',',
            Self::Semicolon => ';',
            Self::Tab => '\t',
            Self::Pipe => '|',
        }
    }

    #[must_use]
    pub const fn as_byte(self) -> u8 {
        self.as_char() as u8
    }
}

str_enum!(
    /// Character encoding for a delimited text delivery.
    #[derive(Default)]
    TextEncoding {
        #[default]
        Utf8 = "utf-8",
        Windows1252 = "windows-1252",
    }
);

str_enum!(
    /// Line ending for a delimited text delivery.
    #[derive(Default)]
    LineEnd {
        #[default]
        Lf = "lf",
        Crlf = "crlf",
    }
);

impl LineEnd {
    #[must_use]
    pub const fn as_bytes(self) -> &'static [u8] {
        match self {
            Self::Lf => b"\n",
            Self::Crlf => b"\r\n",
        }
    }
}

str_enum!(
    /// Quoting rule for text fields in a delimited text delivery.
    #[derive(Default)]
    Quote {
        #[default]
        Needed = "needed",
        None = "none",
    }
);

str_enum!(
    /// Text written for a missing (NULL) cell in a delimited text delivery.
    #[derive(Default)]
    MissingText {
        #[default]
        Empty = "",
        Na = "NA",
        Dot = ".",
    }
);

impl MissingText {
    #[must_use]
    pub fn as_bytes(self) -> &'static [u8] {
        self.as_str().as_bytes()
    }
}

str_enum!(
    /// Decimal mark for real and decimal columns in a delimited text delivery.
    #[derive(Default)]
    DecimalMark {
        #[default]
        Dot = ".",
        Comma = ",",
    }
);

impl DecimalMark {
    #[must_use]
    pub const fn as_char(self) -> char {
        match self {
            Self::Dot => '.',
            Self::Comma => ',',
        }
    }
}

str_enum!(
    /// Date format for `date` columns in a delimited text delivery (datetimes stay ISO).
    #[derive(Default)]
    DateFormat {
        #[default]
        Iso = "iso",
        Yyyymmdd = "yyyymmdd",
    }
);

fn default_true() -> bool {
    true
}

/// Resolved delimited text layout options (every field defaulted to the extract
/// runner's CSV). Shared by `reg-mock`'s `mock_spec.json` and [`DeliveryLayout::resolve`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TextLayout {
    #[serde(default)]
    pub extension: TextExtension,
    #[serde(default)]
    pub separator: Separator,
    #[serde(default = "default_true")]
    pub header: bool,
    #[serde(default)]
    pub encoding: TextEncoding,
    #[serde(default)]
    pub line_end: LineEnd,
    #[serde(default)]
    pub quote: Quote,
    #[serde(default)]
    pub missing: MissingText,
    #[serde(default)]
    pub decimal: DecimalMark,
    #[serde(default)]
    pub date: DateFormat,
}

impl Default for TextLayout {
    fn default() -> Self {
        Self {
            extension: TextExtension::default(),
            separator: Separator::default(),
            header: true,
            encoding: TextEncoding::default(),
            line_end: LineEnd::default(),
            quote: Quote::default(),
            missing: MissingText::default(),
            decimal: DecimalMark::default(),
            date: DateFormat::default(),
        }
    }
}

/// Delimited text layout as recorded in `project_data.json` (`delivery.layout`):
/// every field is optional and defaults to the extract runner's CSV when resolved.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectDeliveryLayout))]
#[serde(deny_unknown_fields)]
pub struct DeliveryLayout {
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub extension: Option<TextExtension>,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub separator: Option<Separator>,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub header: Option<bool>,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub encoding: Option<TextEncoding>,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub line_end: Option<LineEnd>,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub quote: Option<Quote>,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub missing: Option<MissingText>,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub decimal: Option<DecimalMark>,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub date: Option<DateFormat>,
}

impl DeliveryLayout {
    /// Resolve absent fields to the extract runner's CSV defaults.
    #[must_use]
    pub fn resolve(&self) -> TextLayout {
        TextLayout {
            extension: self.extension.unwrap_or_default(),
            separator: self.separator.unwrap_or_default(),
            header: self.header.unwrap_or(true),
            encoding: self.encoding.unwrap_or_default(),
            line_end: self.line_end.unwrap_or_default(),
            quote: self.quote.unwrap_or_default(),
            missing: self.missing.unwrap_or_default(),
            decimal: self.decimal.unwrap_or_default(),
            date: self.date.unwrap_or_default(),
        }
    }
}

/// The period column, optional spell end column, and encoding of a delivered source
/// (`delivery.period`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectDeliveryPeriod))]
#[serde(deny_unknown_fields)]
pub struct DeliveryPeriod {
    /// The period column's stored name in the delivered file (for a spell table, the spell start).
    pub column: String,
    /// A spell table's end column's stored name, read in the same encoding.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub end_column: Option<String>,
    /// How the period column (and end column, if any) encodes dates or years.
    pub encoding: Encoding,
}

/// Delivery facts for a source (`source.delivery`): where its files sit inside the data
/// folder, their delivered stems, delimited text layout, and period columns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectDelivery))]
#[serde(deny_unknown_fields)]
pub struct Delivery {
    /// Subfolder path relative to the data folder (e.g. `"raw"` or `"scb/lisa"`).
    /// Absent: files sit directly in the data folder.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub path: Option<String>,
    /// Delivered file name without extension; `{year}` is replaced by the file's year
    /// for a dated source and forbidden for a timeless (`"_default"`) source.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub file: Option<String>,
    /// Delivered file names (without extension) keyed by 4-digit year, overriding `file`
    /// (or the standard name) for those years.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub files: Option<BTreeMap<String, String>>,
    /// Delimited text layout for this source's files, overriding `extract_format`.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub layout: Option<DeliveryLayout>,
    /// Period column, optional spell end column, and encoding.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub period: Option<DeliveryPeriod>,
}

/// Delivered storage facts for a catalog binding (`binding.stored`): the column name
/// and/or physical storage type in the delivered file, and what the delivery says about a
/// date it holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectStoredColumn))]
#[serde(deny_unknown_fields)]
pub struct StoredColumn {
    /// The column name as the delivery spells it.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub name: Option<String>,
    /// The column's physical storage type in the delivery.
    #[serde(rename = "type", default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub column_type: Option<StoredType>,
    /// How the delivery writes a date it holds as text or a number, over the catalog's
    /// `date_encoding`. Never on the period column, which `delivery.period.encoding`
    /// states, or on a native date.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub date_encoding: Option<Encoding>,
    /// The values the delivery holds in place of a date. They replace the catalog's list;
    /// an empty list says there are none.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub special_values: Option<Vec<SpecialValue>>,
}

/// Delivered physical storage type for a manual binding (`binding.stored`; its delivered
/// column name is already `manual.column`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectManualStored))]
#[serde(deny_unknown_fields)]
pub struct ManualStored {
    /// The column's physical storage type in the delivery.
    #[serde(rename = "type")]
    pub column_type: StoredType,
}

/// The top-level `project_data.json` document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectData))]
#[serde(deny_unknown_fields)]
pub struct ProjectData {
    pub schema_version: String,
    pub regkit_version: String,
    /// The catalog the project is drafted on and ordered from: `global`, or a steward
    /// id. `validate`, `order` and `materialize_order` refuse a document whose catalog
    /// is not the one serving them (`catalog_mismatch`).
    pub catalog: String,
    pub name: String,
    pub sources: Vec<Source>,
    #[serde(default)]
    pub panels: Vec<Panel>,
    // An explicit `null` is `invalid_field_type`: absent means no window.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub window: Option<StudyWindow>,
    /// The format each delivered file is written in. Required: no reader supplies one.
    pub extract_format: ExtractFormat,
    /// The steward database the order draws from. Required by a steward with more
    /// than one database; a steward with one needs none. An explicit `null` is
    /// `invalid_field_type`.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub linkage: Option<Linkage>,
}

/// Which of a steward's databases (its linkage spaces) an order draws from: the tables
/// of one database share a person key, so one order comes from one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectLinkage))]
#[serde(deny_unknown_fields)]
pub struct Linkage {
    /// A database id from the steward's `steward_config.spaces`.
    pub database: String,
}

/// [`ProjectData`]'s fields as deserialized, so that `ProjectData` has no public
/// `Deserialize` that skips validation.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fields {
    schema_version: String,
    regkit_version: String,
    catalog: String,
    name: String,
    sources: Vec<Source>,
    #[serde(default)]
    panels: Vec<Panel>,
    #[serde(default)]
    window: Option<StudyWindow>,
    extract_format: ExtractFormat,
    #[serde(default)]
    linkage: Option<Linkage>,
}

impl ProjectData {
    /// The catalog binding at `b` of source `s`, if both are catalog ones.
    #[must_use]
    pub fn catalog_binding(&self, s: usize, b: usize) -> Option<&CatalogBinding> {
        match self.sources.get(s)?.catalog()?.bindings.get(b)? {
            Binding::Catalog(binding) => Some(binding),
            Binding::Manual(_) => None,
        }
    }

    /// The project in `value`, or every structural issue that rejects it.
    ///
    /// # Errors
    ///
    /// The structural validation result, when it has an error.
    ///
    /// # Panics
    ///
    /// If an accepted document does not deserialize: a validator bug, which the
    /// corpora rule out for every accepted case.
    pub fn from_value(value: &Value) -> Result<Self, ValidationResult> {
        let result = validate_structural(value);
        if !result.ok() {
            return Err(result);
        }
        let f = Fields::deserialize(value).expect("an accepted project deserializes");
        Ok(Self {
            schema_version: f.schema_version,
            regkit_version: f.regkit_version,
            catalog: f.catalog,
            name: f.name,
            sources: f.sources,
            panels: f.panels,
            window: f.window,
            extract_format: f.extract_format,
            linkage: f.linkage,
        })
    }
}

/// A source: a catalog table, or data the catalog does not document, entered by hand.
//
// Untagged: `table` or `manual` is required and both structs refuse unknown fields, so
// the variants are disjoint; the validator's key-presence rule (`source_kind`) holds
// that for `null`s too.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectSource))]
#[serde(untagged)]
pub enum Source {
    Catalog(CatalogSource),
    Manual(ManualSource),
}

impl Source {
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Catalog(s) => &s.name,
            Self::Manual(s) => &s.name,
        }
    }

    #[must_use]
    pub fn period(&self) -> &SourcePeriod {
        match self {
            Self::Catalog(s) => &s.period,
            Self::Manual(s) => &s.period,
        }
    }

    /// The catalog source, if this is one.
    #[must_use]
    pub fn catalog(&self) -> Option<&CatalogSource> {
        match self {
            Self::Catalog(s) => Some(s),
            Self::Manual(_) => None,
        }
    }

    #[must_use]
    pub fn unit(&self) -> Option<Unit> {
        match self {
            Self::Catalog(s) => s.unit,
            Self::Manual(s) => s.unit,
        }
    }

    #[must_use]
    pub fn unit_key(&self) -> Option<&str> {
        match self {
            Self::Catalog(s) => s.unit_key.as_deref(),
            Self::Manual(s) => s.unit_key.as_deref(),
        }
    }

    #[must_use]
    pub fn delivery(&self) -> Option<&Delivery> {
        match self {
            Self::Catalog(s) => s.delivery.as_ref(),
            Self::Manual(s) => s.delivery.as_ref(),
        }
    }

    /// Every column entered by hand, with its binding's position in the source.
    pub fn manual_columns(&self) -> Box<dyn Iterator<Item = (usize, &ManualBinding)> + '_> {
        match self {
            Self::Catalog(s) => Box::new(s.bindings.iter().enumerate().filter_map(
                |(b, binding)| match binding {
                    Binding::Manual(m) => Some((b, m)),
                    Binding::Catalog(_) => None,
                },
            )),
            Self::Manual(s) => Box::new(s.bindings.iter().enumerate()),
        }
    }
}

/// One catalog table, a requested period and its columns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectCatalogSource))]
#[serde(deny_unknown_fields)]
pub struct CatalogSource {
    pub name: String,
    /// A table's public id: `<provider>/<register>` for a register's implicit table,
    /// else `<provider>/<register>/<table>`.
    pub table: String,
    pub period: SourcePeriod,
    /// The releases of the table that serve the days two of its primary releases share,
    /// by name as `show` lists them, matched under the identity fold. Days one release
    /// covers are served whether or not it is named. Absent: a shared day blocks the
    /// order (`release_ambiguous`). An explicit `null` is `invalid_field_type`.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub releases: Option<Vec<String>>,
    /// What one row of this source describes (`person` or `firm`).
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub unit: Option<Unit>,
    /// The stored column name of the unit's key in the delivered file.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub unit_key: Option<String>,
    /// Delivery facts (subfolder, delivered file names, text layout, period columns).
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub delivery: Option<Delivery>,
    /// At least one catalog binding; the others may be entered by hand.
    pub bindings: Vec<Binding>,
}

/// One project field on a catalog source that conflicts with a steward's order manifest
/// (`delivery_in_manifest`): its JSON pointer suffix under the source (e.g.
/// `"delivery/path"`, `"delivery/period"`, `"bindings/0/stored"`) and its message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StewardDeliveryConflict {
    pub field_path: String,
    pub message: &'static str,
}

impl CatalogSource {
    /// The catalog bindings with their positions in the source: a manual binding keeps
    /// its position and is skipped.
    pub fn catalog_bindings(&self) -> impl Iterator<Item = (usize, &CatalogBinding)> {
        self.bindings
            .iter()
            .enumerate()
            .filter_map(|(b, binding)| match binding {
                Binding::Catalog(c) => Some((b, c)),
                Binding::Manual(_) => None,
            })
    }

    /// Enumerate every `delivery` and `stored` field on this catalog source that a
    /// steward's order manifest already supplies (`delivery_in_manifest`).
    /// `has_row_filter` is true when any materialized file of this source carries a
    /// `row_filter`, in which case `delivery.period` also conflicts; without one,
    /// `delivery.period` supplements the unfiltered manifest.
    #[must_use]
    pub fn steward_delivery_conflicts(&self, has_row_filter: bool) -> Vec<StewardDeliveryConflict> {
        let mut conflicts = Vec::new();
        if let Some(delivery) = &self.delivery {
            if delivery.path.is_some() {
                conflicts.push(StewardDeliveryConflict {
                    field_path: "delivery/path".to_owned(),
                    message: "the steward's order file names this source's files: remove \
                              delivery.path",
                });
            }
            if delivery.file.is_some() {
                conflicts.push(StewardDeliveryConflict {
                    field_path: "delivery/file".to_owned(),
                    message: "the steward's order file names this source's files: remove \
                              delivery.file",
                });
            }
            if delivery.files.is_some() {
                conflicts.push(StewardDeliveryConflict {
                    field_path: "delivery/files".to_owned(),
                    message: "the steward's order file names this source's files: remove \
                              delivery.files",
                });
            }
            if delivery.layout.is_some() {
                conflicts.push(StewardDeliveryConflict {
                    field_path: "delivery/layout".to_owned(),
                    message: "the steward's extract runner writes files in extract_format: remove \
                              delivery.layout",
                });
            }
            if has_row_filter && delivery.period.is_some() {
                conflicts.push(StewardDeliveryConflict {
                    field_path: "delivery/period".to_owned(),
                    message: "the steward's order file already states this source's period column \
                              and encoding in row_filter: remove delivery.period",
                });
            }
        }
        for (b, binding) in self.bindings.iter().enumerate() {
            if binding.has_stored() {
                conflicts.push(StewardDeliveryConflict {
                    field_path: format!("bindings/{b}/stored"),
                    message: "the steward's order file already states this column's stored name \
                              and storage type: remove stored",
                });
            }
        }
        conflicts
    }
}

/// Data the catalog does not document, entered by hand: every column is manual.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectManualSource))]
#[serde(deny_unknown_fields)]
pub struct ManualSource {
    pub name: String,
    pub manual: ManualOrigin,
    pub period: SourcePeriod,
    /// What one row of this source describes (`person` or `firm`).
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub unit: Option<Unit>,
    /// The stored column name of the unit's key in the delivered file.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub unit_key: Option<String>,
    /// Delivery facts (subfolder, delivered file names, text layout, period columns).
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub delivery: Option<Delivery>,
    pub bindings: Vec<ManualBinding>,
}

/// Who delivers a manual source, as free-text names, not catalog ids.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectManualOrigin))]
#[serde(deny_unknown_fields)]
pub struct ManualOrigin {
    pub provider: String,
    pub register: String,
}

/// One column: a catalog variable, or a column entered by hand.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectBinding))]
#[serde(untagged)]
pub enum Binding {
    Catalog(CatalogBinding),
    Manual(ManualBinding),
}

impl Binding {
    /// Whether this binding records delivered storage facts (`stored`).
    #[must_use]
    pub fn has_stored(&self) -> bool {
        match self {
            Self::Catalog(b) => b.stored.is_some(),
            Self::Manual(b) => b.stored.is_some(),
        }
    }
}

/// One catalog variable to extract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectCatalogBinding))]
#[serde(deny_unknown_fields)]
pub struct CatalogBinding {
    /// The binding FQID `<provider>/<register>/<slug>`.
    pub variable: String,
    /// Follow the variable's continues successors after it ends; absent means false.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false, default = false))]
    pub follow_successor: Option<bool>,
    /// Overrides the catalog type for the whole binding; absent means the catalog type.
    /// An explicit `null` is `invalid_field_type`.
    #[serde(rename = "type", default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub column_type: Option<ColumnType>,
    #[serde(default)]
    pub display_name: Option<String>,
    /// A classification version's public id `class/<family>/<version>`.
    #[cfg_attr(
        feature = "openapi",
        schema(pattern = "^class/[A-Za-z0-9_-]+/[A-Za-z0-9_-]+$")
    )]
    #[serde(default)]
    pub classification: Option<String>,
    /// Keep only rows whose value is one of these codes; at most one binding of a
    /// source has one.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub filter: Option<CodeFilter>,
    /// Delivered column name and/or physical storage type.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub stored: Option<StoredColumn>,
    /// Override for `describe_data.R`'s statistics class (`code`, `number`, or `date`);
    /// refused beside `type = "identifier"`.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub statistics: Option<StatisticsClass>,
}

/// A binding's code filter: a row is kept when its value equals one of `codes` or
/// starts with one of `prefixes`. At least one entry; every entry printable ASCII.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectCodeFilter))]
#[serde(deny_unknown_fields)]
pub struct CodeFilter {
    #[serde(default)]
    pub codes: Vec<String>,
    #[serde(default)]
    pub prefixes: Vec<String>,
}

/// A column the catalog does not document, entered by hand.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectManualBinding))]
#[serde(deny_unknown_fields)]
pub struct ManualBinding {
    pub manual: ManualColumn,
    #[serde(default)]
    pub display_name: Option<String>,
    /// Delivered physical storage type (the delivered column name is `manual.column`).
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub stored: Option<ManualStored>,
    /// Override for `describe_data.R`'s statistics class (`code`, `number`, or `date`);
    /// refused beside `manual.type = "identifier"`.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub statistics: Option<StatisticsClass>,
}

/// What the tools need of a manual column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectManualColumn))]
#[serde(deny_unknown_fields)]
pub struct ManualColumn {
    /// The column name as the delivery spells it.
    pub column: String,
    #[serde(rename = "type")]
    pub column_type: ColumnType,
    /// The codes the column holds, from documentation; never on an identifier.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub codes: Option<Vec<ManualCode>>,
}

/// One code of a manual column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectManualCode))]
#[serde(deny_unknown_fields)]
pub struct ManualCode {
    pub code: String,
    #[serde(default)]
    pub label: Option<String>,
    /// A missing-value code (`uppgift saknas`); absent means false.
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(nullable = false, default = false))]
    pub sentinel: Option<bool>,
}

/// A period endpoint as written: an int year or a period-token string (`"_default"`
/// included, which only a scalar source period may hold).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectPeriodValue))]
#[serde(untagged)]
pub enum PeriodValue {
    Year(i64),
    Token(String),
}

/// The `{"from": ..., "to": ...}` range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectPeriodRange))]
#[serde(deny_unknown_fields)]
pub struct PeriodRange {
    pub r#from: PeriodValue,
    pub to: PeriodValue,
}

/// One contiguous piece of a source period.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectPeriodSegment))]
#[serde(untagged)]
pub enum PeriodSegment {
    Value(PeriodValue),
    Range(PeriodRange),
}

/// One period, or a sorted list of periods for an interrupted series.
//
// A list variant comes first in each untagged enum: serde also reads a struct from a
// JSON array, by position, so `["2018-01", "2018-04"]` would otherwise become a
// `PeriodRange`. (A plain comment: a doc comment here is the schema description.)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectSourcePeriod))]
#[serde(untagged)]
pub enum SourcePeriod {
    List(Vec<PeriodSegment>),
    Segment(PeriodSegment),
}

impl SourcePeriod {
    /// The period in `value`, or the issues that refuse it
    /// (the project check's period rule, on its own). An accepted period's [`Self::intervals`] and
    /// [`Self::year_spans`] never panic.
    ///
    /// # Errors
    ///
    /// The structural validation result, when it has an error.
    ///
    /// # Panics
    ///
    /// If an accepted period does not deserialize: a validator bug.
    pub fn from_value(value: &Value) -> Result<Self, ValidationResult> {
        let result = validate_source_period(value);
        if !result.ok() {
            return Err(result);
        }
        Ok(Self::deserialize(value).expect("an accepted period deserializes"))
    }

    /// The period a `?period` wire spells, shaped without validation (the SPA's
    /// catalog to project hand-off): comma-separated members become a list, a
    /// `from..to` member a range, and an endpoint that is a grammar year an int; any
    /// other text stays a string as written, trimmed, for the validator to report.
    /// A list with a blank member stays the whole trimmed string.
    #[must_use]
    pub fn from_wire(wire: &str) -> Self {
        let value = wire.trim();
        if value.contains(',') {
            let members: Vec<&str> = value.split(',').map(str::trim).collect();
            if !members.iter().any(|m| m.is_empty()) {
                return Self::List(members.into_iter().map(segment_from_wire).collect());
            }
            return Self::Segment(PeriodSegment::Value(PeriodValue::Token(value.to_owned())));
        }
        Self::Segment(segment_from_wire(value))
    }

    /// The period in `value` when it has a source period's shape, whatever its
    /// grammar: an int or a string, a `{"from", "to"}` object of those, or a list of
    /// those segments. `None` for any other shape, a nested list above all, which
    /// serde would read as a `{from, to}` range by position (`[[2018, 2019]]`).
    #[must_use]
    pub fn from_shape(value: &Value) -> Option<Self> {
        let endpoint = |v: &Value| v.is_i64() || v.is_string();
        let segment = |v: &Value| {
            endpoint(v)
                || v.as_object().is_some_and(|map| {
                    map.len() == 2
                        && map.get("from").is_some_and(endpoint)
                        && map.get("to").is_some_and(endpoint)
                })
        };
        let shaped = match value {
            Value::Array(list) => list.iter().all(segment),
            other => segment(other),
        };
        shaped.then(|| Self::deserialize(value).ok()).flatten()
    }

    /// The `?period` wire of the period ([`Display`](fmt::Display)), or `None` when
    /// it has none: a blank value or endpoint, an empty list, or a list member whose
    /// wire holds a comma.
    #[must_use]
    pub fn to_wire(&self) -> Option<String> {
        let segments = match self {
            Self::Segment(segment) => std::slice::from_ref(segment),
            Self::List(list) if list.is_empty() => return None,
            Self::List(list) => list.as_slice(),
        };
        let blank = |v: &PeriodValue| matches!(v, PeriodValue::Token(t) if t.trim().is_empty());
        let unusable = |s: &PeriodSegment| match s {
            PeriodSegment::Value(v) => blank(v),
            PeriodSegment::Range(PeriodRange { from, to }) => blank(from) || blank(to),
        };
        let listed = matches!(self, Self::List(_));
        if segments
            .iter()
            .any(|s| unusable(s) || (listed && s.to_string().contains(',')))
        {
            return None;
        }
        Some(self.to_string())
    }

    /// The calendar-year spans of the requested days ([`Self::intervals`]), when
    /// every endpoint is a year; `None` for any other token, `"_default"` or a
    /// period [`Self::intervals`] refuses. `2015..2017` and `2018` are one span.
    /// Never panics: every endpoint is a year before the days are read.
    #[must_use]
    pub fn year_spans(&self) -> Option<Vec<(u16, u16)>> {
        let segments = match self {
            Self::Segment(segment) => std::slice::from_ref(segment),
            Self::List(list) => list.as_slice(),
        };
        let year = |v: &PeriodValue| {
            matches!(
                PeriodToken::parse(&v.spelling()),
                Some(PeriodToken::Year(_))
            )
        };
        let years_only = segments.iter().all(|s| match s {
            PeriodSegment::Value(v) => year(v),
            PeriodSegment::Range(PeriodRange { from, to }) => year(from) && year(to),
        });
        if !years_only {
            return None;
        }
        let year_of = |day: &str| day.get(..4).and_then(|y| y.parse().ok());
        self.intervals()
            .ok()??
            .iter()
            .map(|(lo, hi)| Some((year_of(lo)?, year_of(hi)?)))
            .collect()
    }

    /// The requested days, merged ([`merge`]); `None` for `"_default"`, a
    /// year-independent selection.
    ///
    /// # Errors
    ///
    /// As [`Self::items`].
    pub fn intervals(&self) -> Result<Option<Vec<Interval>>, String> {
        Ok(self.items()?.map(merge))
    }

    /// The days of each period item, in document order and unmerged; `None` for
    /// `"_default"`.
    ///
    /// # Errors
    ///
    /// A scalar `{from, to}` whose start is after its end, which the structural
    /// validator accepts (it checks inversion in lists only): the reason the period
    /// is not orderable.
    ///
    /// # Panics
    ///
    /// On an endpoint outside the period grammar, which the structural validator
    /// refuses, so a [`ProjectData`] never holds one.
    pub fn items(&self) -> Result<Option<Vec<Interval>>, String> {
        let segments = match self {
            Self::Segment(PeriodSegment::Value(PeriodValue::Token(t))) if t == "_default" => {
                return Ok(None);
            }
            Self::Segment(segment) => std::slice::from_ref(segment),
            Self::List(list) => list.as_slice(),
        };
        let mut days = Vec::new();
        for segment in segments {
            days.push(match segment {
                PeriodSegment::Value(v) => Period::Token(v.token()).iso_bounds(),
                PeriodSegment::Range(PeriodRange { from, to }) => {
                    let (lo, hi) = Period::Range {
                        from: from.token(),
                        to: to.token(),
                    }
                    .iso_bounds();
                    if lo > hi {
                        return Err(format!(
                            "edition range 'from' is after 'to': {}..{}",
                            quote(&from.spelling()),
                            quote(&to.spelling())
                        ));
                    }
                    (lo, hi)
                }
            });
        }
        Ok(Some(days))
    }
}

impl PeriodValue {
    /// The value as a token string: an int year zero-padded to four digits.
    fn spelling(&self) -> String {
        match self {
            Self::Year(year) => format!("{year:04}"),
            Self::Token(token) => token.clone(),
        }
    }

    fn token(&self) -> PeriodToken {
        PeriodToken::parse(&self.spelling()).expect("an accepted project's periods parse")
    }
}

/// One wire endpoint: a grammar year as an int, any other text as the trimmed string.
fn endpoint_from_wire(text: &str) -> PeriodValue {
    let text = text.trim();
    match PeriodToken::parse(text) {
        Some(PeriodToken::Year(year)) => PeriodValue::Year(year.into()),
        _ => PeriodValue::Token(text.to_owned()),
    }
}

/// One wire member: `from..to` with exactly one separator is a range, anything else
/// a single value.
fn segment_from_wire(text: &str) -> PeriodSegment {
    match text.split("..").collect::<Vec<_>>()[..] {
        [value] => PeriodSegment::Value(endpoint_from_wire(value)),
        [from, to] => PeriodSegment::Range(PeriodRange {
            r#from: endpoint_from_wire(from),
            to: endpoint_from_wire(to),
        }),
        _ => PeriodSegment::Value(PeriodValue::Token(text.to_owned())),
    }
}

/// The wire spelling: an int year in decimal, a string trimmed.
impl fmt::Display for PeriodValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Year(year) => write!(f, "{year}"),
            Self::Token(token) => f.write_str(token.trim()),
        }
    }
}

/// The wire spelling: a value, or `from..to`.
impl fmt::Display for PeriodSegment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Value(value) => write!(f, "{value}"),
            Self::Range(PeriodRange { from, to }) => write!(f, "{from}..{to}"),
        }
    }
}

/// The `?period` wire: a segment, or the list's segments comma-joined. Total over
/// any value; [`SourcePeriod::to_wire`] says when the result is a usable wire.
impl fmt::Display for SourcePeriod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Segment(segment) => write!(f, "{segment}"),
            Self::List(list) => {
                for (i, segment) in list.iter().enumerate() {
                    if i > 0 {
                        f.write_str(",")?;
                    }
                    write!(f, "{segment}")?;
                }
                Ok(())
            }
        }
    }
}

/// A panel over sources.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectPanel))]
#[serde(deny_unknown_fields)]
pub struct Panel {
    pub panel_id: String,
    /// Source names.
    pub members: Vec<String>,
    #[serde(default)]
    pub comment: Option<String>,
}

/// The optional study window, in plain int years.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema), schema(as = ProjectStudyWindow))]
#[serde(deny_unknown_fields)]
pub struct StudyWindow {
    pub r#from: i64,
    pub to: i64,
}

impl StudyWindow {
    /// The days the window covers, January 1 of `from` through December 31 of `to`.
    /// Not held to the period grammar's 1900..=2099 (the window check accepts any
    /// int years); `None` when `to` is before `from` or a year has no four-digit ISO
    /// spelling (outside 0..=9999).
    #[must_use]
    pub fn interval(&self) -> Option<Interval> {
        let four_digit = 0..=9999;
        (four_digit.contains(&self.r#from)
            && four_digit.contains(&self.to)
            && self.r#from <= self.to)
            .then(|| {
                (
                    format!("{:04}-01-01", self.r#from),
                    format!("{:04}-12-31", self.to),
                )
            })
    }
}

/// `value` as a JSON tree with every object's keys sorted by code point, as Python's
/// `sort_keys=True` sorts them; struct field order never leaks.
fn tree<T: Serialize>(value: &T) -> Value {
    let mut tree = serde_json::to_value(value).expect("project and result types serialize to JSON");
    tree.sort_all_objects();
    tree
}

/// The project identity of an order manifest: SHA-256, as lowercase hex, of the
/// project's compact canonical JSON (sorted keys, no whitespace, non-ASCII as is).
#[must_use]
pub fn project_hash(project: &ProjectData) -> String {
    let canonical = tree(project).to_string();
    crate::sha256_hex(canonical)
}
