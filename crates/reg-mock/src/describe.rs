//! `reg-mock describe`: renders one self-contained `describe_data.R` with the project's
//! spec baked in from `project_data.json` and the saved catalog answers (`reg-mock fetch`).
//! Needs no `mock_rules.json` or compiled mock spec.

use std::collections::{BTreeMap, BTreeSet};

use reg_core::manifest::{Encoding, Manifest};
use reg_core::project::{ColumnType, DeliveryLayout, Source, StatisticsClass, Unit};
use serde::Serialize;
use serde_json::Value;

use crate::compile::{
    Answers, Built, CatalogSemanticClass, ColumnNames, Context, Order, Origin, apply_file_delivery,
    binding_statistics, check_answers_hash, check_file_uniqueness, check_project,
    check_steward_delivery, default_statistics_class, period_column_encoding,
};
use crate::dates;
use crate::generate::Kind;
use crate::spec::{Attribute, Layout, SpecProject};
use crate::{Refusal, Warning};

/// Baked spec schema version embedded inside `describe_data.R`.
pub const DESCRIBE_SPEC_VERSION: u32 = 2;

const TEMPLATE: &str = include_str!("describe_data.R");
const SPEC_PLACEHOLDER: &str = "\"__REG_DESCRIBE_SPEC_JSON__\"";

/// The statistics class `describe_data.R` computes on a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DescribeStatistics {
    Code,
    Number,
    Date,
    None,
}

impl From<StatisticsClass> for DescribeStatistics {
    fn from(value: StatisticsClass) -> Self {
        match value {
            StatisticsClass::Code => Self::Code,
            StatisticsClass::Number => Self::Number,
            StatisticsClass::Date => Self::Date,
        }
    }
}

/// Which files `describe_data.R` reads for figures (`--figures`, `--structure-only`).
/// Every other file gets its structure alone.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Figures {
    #[default]
    All,
    /// The sources by name, each with the years chosen; no year means all of its files.
    /// No source: structure only.
    Chosen(Vec<(String, BTreeSet<i32>)>),
}

impl Figures {
    /// Whether the file of `source` holding `year` alone (`None`: timeless or several
    /// years) is chosen.
    fn takes(&self, source: &str, year: Option<i32>) -> bool {
        match self {
            Self::All => true,
            Self::Chosen(chosen) => chosen.iter().any(|(name, years)| {
                name == source && (years.is_empty() || year.is_some_and(|y| years.contains(&y)))
            }),
        }
    }

    /// Refuse every name and year that chooses no file.
    fn check(&self, files: &[DescribeFile], refusals: &mut Vec<Refusal>) {
        let Self::Chosen(chosen) = self else { return };
        let mut held: BTreeMap<&str, BTreeSet<i32>> = BTreeMap::new();
        for file in files {
            for source in &file.sources {
                held.entry(&source.source).or_default().extend(file.year);
            }
        }
        for (name, years) in chosen {
            let Some(own) = held.get(name.as_str()) else {
                let names: Vec<&str> = held.keys().copied().collect();
                refusals.push(Refusal::new(
                    "figures_source_unknown",
                    format!("--figures {name}"),
                    format!(
                        "no source of this name has files. Those that do: {}",
                        names.join(", ")
                    ),
                ));
                continue;
            };
            let own_years: Vec<String> = own.iter().map(ToString::to_string).collect();
            for year in years.difference(own) {
                refusals.push(Refusal::new(
                    "figures_year_unknown",
                    format!("--figures {name}={year}"),
                    format!(
                        "no file of this source holds this year alone (years that have one: \
                         {}). A file of several years, or of none, is chosen by naming the \
                         source without years",
                        if own_years.is_empty() {
                            "none".to_owned()
                        } else {
                            own_years.join(", ")
                        }
                    ),
                ));
            }
        }
    }
}

/// The project spec baked into `describe_data.R`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DescribeSpec {
    pub version: u32,
    pub project: SpecProject,
    pub catalog_generation: String,
    pub files: Vec<DescribeFile>,
}

/// Delimited text layout options `delivery.layout` states: `describe_data.R` holds a file to
/// each and detects the rest, so a default must not pass for a statement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DescribeTextLayout {
    /// `true` publishes the first line.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub header: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missing: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote: Option<String>,
}

/// One expected delivered file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DescribeFile {
    /// Relative path inside the data folder, forward slashes.
    pub path: String,
    /// Project sources sharing this file.
    pub sources: Vec<DescribeFileSource>,
    /// File's single year, if yearly; `None` for timeless or multi-year pooled files.
    pub year: Option<i32>,
    /// Expected file format extension (`parquet`, `dta`, `csv`, `txt`, `tsv`, `dat`).
    pub format: String,
    /// Declared delimited text layout (`delivery.layout`), when present in `project_data.json`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layout: Option<DescribeTextLayout>,
}

/// One project source's expectations inside a delivered file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DescribeFileSource {
    pub source: String,
    /// Whether the file is read for this source's figures ([`Figures`]).
    pub figures: bool,
    pub unit: Option<Unit>,
    pub unit_key: Option<String>,
    pub columns: Vec<DescribeColumn>,
}

/// One expected column in a delivered file.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DescribeColumn {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stata_name: Option<String>,
    pub statistics: DescribeStatistics,
    pub integer: bool,
    pub key: bool,
    pub lopnr: bool,
    pub period: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub period_encoding: Option<Encoding>,
    /// A date column's stated special values, as the column writes them: counted by name
    /// and left out of its quantiles, mean and SD. The forms with an unknown part are
    /// counted on every date column, so none is listed.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub special_values: Vec<String>,
}

/// Output of [`describe`]: the rendered ASCII-only `describe_data.R`, its baked spec, and
/// any advisory warnings (such as `statistics` overrides).
pub struct DescribeOutput {
    pub spec: DescribeSpec,
    pub script: String,
    pub warnings: Vec<Warning>,
}

/// Whether a column's name alone marks it as an identifier: a delivered or catalog name
/// holding `lopnr`, `löpnr` or `personnr`. `describe` then gives structure only,
/// whatever the column's flag, type or `statistics` override (maintainer ruling
/// 2026-12-21). Only here, and only in this direction: catalog typing keeps exact names.
fn named_as_identifier(name: &str, stata_name: Option<&str>, origin: &Origin) -> bool {
    let slugs = origin
        .variables
        .values()
        .flatten()
        .filter_map(|v| v.rsplit('/').next());
    [Some(name), stata_name]
        .into_iter()
        .flatten()
        .chain(origin.spellings.iter().map(String::as_str))
        .chain(slugs)
        .any(|n| {
            let n = reg_core::fold_identity(n);
            ["lopnr", "löpnr", "personnr"].iter().any(|m| n.contains(m))
        })
}

/// Whether ordering a date delivered as a key, as a variable of `source`, frees it for
/// figures. The steward's order file then marks it `ordered` and drops the source's key
/// reference, and another source's need for the key does not protect a date; a
/// projection's own copy stays a key. (A global order keeps a row key however it is
/// ordered.)
fn ordering_frees(manifest: &Manifest, source: &Source, column: &str) -> bool {
    let Some(table) = source.catalog().map(|c| c.table.as_str()) else {
        return false;
    };
    manifest.files.iter().all(|file| {
        file.columns
            .iter()
            .filter(|c| reg_core::fold_identity(&c.name) == column)
            .all(|c| {
                c.refs
                    .iter()
                    .filter(|r| r.source == source.name())
                    .all(|r| file.projection.is_none() && r.binding.is_none() && r.table == table)
            })
    })
}

/// Build the describe spec and render `describe_data.R` from `project_data.json` and the
/// saved catalog answers.
///
/// # Errors
///
/// Every located refusal at once: invalid project, stale answers, steward delivery facts
/// repeated in the project, `statistics` override on an identifier, held löpnummer, key or
/// packed column, period binding to an identifier or key, colliding file paths or stored
/// column names (including Stata aliases), conflicting delivery facts, unknown
/// `unit_key` / `delivery.period` / `delivery.files` names, or a source or year in
/// `figures` that no file has.
#[allow(clippy::too_many_lines)]
pub fn describe(
    project: &Value,
    answers: &Answers,
    figures: &Figures,
) -> Result<DescribeOutput, Vec<Refusal>> {
    let mut refusals = Vec::new();
    let project = check_project(project)?;
    let hash = check_answers_hash(&project, answers).map_err(|r| vec![r])?;
    let format = project.extract_format;
    let ctx = Context {
        project: &project,
        answers,
        format,
        allow_unsupported_types: true,
    };
    let mut warnings: Vec<Warning> = Vec::new();
    let (layout, mut built) = match &answers.order {
        Order::Logical(order) => (
            Layout::Standard,
            ctx.standard_files(order, &mut refusals, &mut warnings),
        ),
        Order::Delivery(manifest) => (
            Layout::Delivery,
            ctx.delivery_files(manifest, &mut refusals, &mut warnings),
        ),
    };
    ctx.manual_files(layout, &mut built, &mut refusals);
    if layout == Layout::Delivery {
        check_steward_delivery(&project, &built, &mut refusals);
    }

    let source_by_name: BTreeMap<&str, &Source> =
        project.sources.iter().map(|s| (s.name(), s)).collect();
    let row_filtered_sources: BTreeSet<String> = built
        .iter()
        .filter(|b| b.has_row_filter)
        .flat_map(|b| b.column_sources.iter().flatten().cloned())
        .collect();
    let mut matched_unit_key: BTreeSet<String> = BTreeSet::new();
    let mut matched_delivery_files: BTreeSet<(String, String)> = BTreeSet::new();
    let mut matched_period_col: BTreeSet<String> = BTreeSet::new();
    let mut matched_period_end: BTreeSet<String> = BTreeSet::new();
    let mut runner_sources: BTreeSet<String> = BTreeSet::new();
    let mut seen_override_warnings: BTreeSet<(String, String)> = BTreeSet::new();
    let mut seen_name_guard: BTreeSet<(String, String)> = BTreeSet::new();
    let mut seen_id_refusals: BTreeSet<(String, usize)> = BTreeSet::new();
    let mut seen_packed_refusals: BTreeSet<(String, usize)> = BTreeSet::new();
    let mut seen_period_refusals: BTreeSet<(String, String)> = BTreeSet::new();
    // (source, column) → its first binding and whether it is packed; and the columns some
    // file of the source does read values of.
    let mut structure_only: BTreeMap<(String, String), (usize, bool)> = BTreeMap::new();
    let mut read_columns: BTreeSet<(String, String)> = BTreeSet::new();
    // (source, column) delivered as a key, identifiers aside → whether ordering it helps.
    let mut key_columns: BTreeMap<(String, String), bool> = BTreeMap::new();

    // Pass 1: apply delivery facts, compute file sources, and run compile's file and
    // physical-column uniqueness checks (including Stata aliases) before rendering.
    let mut file_sources_list: Vec<Vec<String>> = Vec::with_capacity(built.len());
    for b in &mut built {
        let orig_name = b.file.name.clone();
        let file_sources: Vec<String> = {
            let set: BTreeSet<&String> = b.column_sources.iter().flatten().collect();
            set.into_iter().cloned().collect()
        };
        if b.runner_file {
            for s in &file_sources {
                runner_sources.insert(s.clone());
            }
        }
        let project_sources: Vec<&Source> = file_sources
            .iter()
            .filter_map(|s| source_by_name.get(s.as_str()).copied())
            .collect();
        if !b.runner_file {
            apply_file_delivery(
                &mut b.file,
                &orig_name,
                &project_sources,
                &mut matched_delivery_files,
                &mut refusals,
            );
        }
        file_sources_list.push(file_sources);
    }

    let spec_files: Vec<_> = built.iter().map(|b| b.file.clone()).collect();
    check_file_uniqueness(&spec_files, format, &mut refusals);

    // Pass 2: propagate key/identifier protection across every physical column, source
    // sharing a file, and file belonging to a source.
    let names = ColumnNames::new(&built);
    let mut file_col_protected: Vec<Vec<bool>> = Vec::with_capacity(built.len());
    let mut protected_in_source: BTreeSet<(String, String)> = BTreeSet::new();
    let mut named_in_source: BTreeSet<(String, String)> = BTreeSet::new();
    let mut identifier_in_source: BTreeSet<(String, String)> = BTreeSet::new();
    for (file_idx, b) in built.iter().enumerate() {
        let file_sources = &file_sources_list[file_idx];
        let mut col_prot = vec![false; b.file.columns.len()];
        for (idx, col) in b.file.columns.iter().enumerate() {
            let meta = b.column_meta[idx];
            // Identifier evidence, apart from what only a key role says.
            let mut is_identifier = meta.identifier
                || col.identifier
                || col.lopnr
                || col.dtype == ColumnType::Identifier;
            let col_srcs = &b.column_sources[idx];
            let origin = &b.column_origins[idx];
            for src_name in file_sources {
                if !col_srcs.iter().any(|s| s == src_name) {
                    continue;
                }
                if let Some(&src) = source_by_name.get(src_name.as_str())
                    && src
                        .unit_key()
                        .is_some_and(|k| names.is(src_name, k, &col.name, origin))
                {
                    is_identifier = true;
                }
            }
            let is_prot = meta.protected || is_identifier;
            col_prot[idx] = is_prot;
            if named_as_identifier(&col.name, col.stata_name.as_deref(), origin) {
                for src_name in col_srcs {
                    named_in_source.insert((src_name.clone(), reg_core::fold_identity(&col.name)));
                }
            }
            if is_identifier {
                for src_name in col_srcs {
                    identifier_in_source
                        .insert((src_name.clone(), reg_core::fold_identity(&col.name)));
                }
            }
            if is_prot {
                let folded = reg_core::fold_identity(&col.name);
                let folded_stata = col.stata_name.as_deref().map(reg_core::fold_identity);
                for src_name in col_srcs {
                    protected_in_source.insert((src_name.clone(), folded.clone()));
                    if let Some(ref fs) = folded_stata {
                        protected_in_source.insert((src_name.clone(), fs.clone()));
                    }
                }
            }
        }
        file_col_protected.push(col_prot);
    }

    // Pass 3: classify each file's columns from its own authorized bindings, refusing
    // overrides and period bindings on protected columns.
    let mut files: Vec<DescribeFile> = Vec::with_capacity(built.len());
    for (file_idx, b) in built.into_iter().enumerate() {
        let Built {
            file,
            column_sources,
            column_refs,
            column_meta,
            column_origins,
            manual: _,
            runner_file: _,
            has_row_filter,
        } = b;
        let file_sources = &file_sources_list[file_idx];
        let ext = file.extension(format).to_owned();
        let file_format = file.effective_format(format);
        let rel_path = format!("{}.{ext}", file.display_stem());
        let year = match file.years.as_slice() {
            [y] => Some(*y),
            _ => None,
        };
        let text_layout = file.text.is_some().then(|| {
            let layouts: Vec<&DeliveryLayout> = file_sources
                .iter()
                .filter_map(|s| source_by_name.get(s.as_str())?.delivery()?.layout.as_ref())
                .collect();
            let missing = layouts.iter().find_map(|l| l.missing);
            let quote = layouts.iter().find_map(|l| l.quote);
            DescribeTextLayout {
                header: layouts.iter().find_map(|l| l.header),
                missing: missing.map(|m| m.as_str().to_owned()),
                quote: quote.map(|q| q.as_str().to_owned()),
            }
        });

        let mut describe_sources = Vec::with_capacity(file_sources.len());
        for src_name in file_sources {
            let Some(&src) = source_by_name.get(src_name.as_str()) else {
                continue;
            };
            let unit = src.unit();
            let unit_key = src.unit_key();
            let read = figures.takes(src_name, year);
            // The file's own name for it: describe_data.R looks it up exactly.
            let mut unit_key_column = None;
            let delivery_period = (!has_row_filter)
                .then(|| src.delivery().and_then(|d| d.period.as_ref()))
                .flatten();

            let mut columns = Vec::new();
            for (idx, col) in file.columns.iter().enumerate() {
                let col_srcs = &column_sources[idx];
                let unsourced_year = col_srcs.is_empty() && col.attribute == Some(Attribute::Year);
                if !unsourced_year && !col_srcs.iter().any(|s| s == src_name) {
                    continue;
                }
                let origin = &column_origins[idx];
                let is_column = |stated: &str| names.is(src_name, stated, &col.name, origin);
                let is_unit_key = unit_key.is_some_and(is_column);
                if is_unit_key {
                    matched_unit_key.insert(src_name.clone());
                    unit_key_column = Some(col.name.clone());
                }
                let folded_name = reg_core::fold_identity(&col.name);
                let marked = file_col_protected[file_idx][idx]
                    || is_unit_key
                    || protected_in_source.contains(&(src_name.clone(), folded_name.clone()))
                    || col.stata_name.as_deref().is_some_and(|sn| {
                        protected_in_source
                            .contains(&(src_name.clone(), reg_core::fold_identity(sn)))
                    });
                let name_only = !marked
                    && (named_as_identifier(&col.name, col.stata_name.as_deref(), origin)
                        || named_in_source.contains(&(src_name.clone(), folded_name)));
                if name_only && seen_name_guard.insert((src_name.clone(), col.name.clone())) {
                    warnings.push(Warning {
                        code: "identifier_flag_missing",
                        at: format!("/sources/{src_name}/{}", col.name),
                        message: format!(
                            "column {} of source {src_name} gets structure only because its \
                             name holds lopnr, löpnr or personnr, so it is taken for an \
                             identifier or a marker about one, and nothing marks it as an \
                             identifier. If it holds an identifier itself, its identifier \
                             flag is missing: report that to the catalog maintainer (a column \
                             entered by hand: set manual.type to identifier)",
                            col.name
                        ),
                    });
                }
                let is_key = marked || name_only;

                let mut is_period =
                    matches!(col.attribute, Some(Attribute::Year | Attribute::YearEnd));
                let mut period_encoding = is_period.then_some(col.encoding).flatten();
                if is_period && is_key {
                    let at = format!("{rel_path}/{}", col.name);
                    if seen_period_refusals.insert((src_name.clone(), at.clone())) {
                        refusals.push(Refusal::new(
                            "identifier_period",
                            at,
                            format!(
                                "{} is an identifier, lopnummer or key column and cannot be \
                                 used as a period column",
                                col.name
                            ),
                        ));
                    }
                    is_period = false;
                    period_encoding = None;
                }
                if let Some(dp) = delivery_period {
                    if column_meta[idx].stated_encoding
                        && (is_column(&dp.column)
                            || dp.end_column.as_deref().is_some_and(is_column))
                    {
                        let at = format!("{rel_path}/{}", col.name);
                        if seen_period_refusals.insert((src_name.clone(), at.clone())) {
                            refusals.push(period_column_encoding(at));
                        }
                    }
                    if is_column(&dp.column) {
                        matched_period_col.insert(src_name.clone());
                        if is_key {
                            let at = format!("/sources/{src_name}/delivery/period/column");
                            if seen_period_refusals.insert((src_name.clone(), at.clone())) {
                                refusals.push(Refusal::new(
                                    "identifier_period",
                                    at,
                                    format!(
                                        "{} is an identifier, lopnummer or key column and \
                                         cannot be used as delivery.period.column",
                                        col.name
                                    ),
                                ));
                            }
                        } else {
                            is_period = true;
                            period_encoding = Some(dp.encoding);
                        }
                    } else if dp.end_column.as_deref().is_some_and(is_column) {
                        matched_period_end.insert(src_name.clone());
                        if is_key {
                            let at = format!("/sources/{src_name}/delivery/period/end_column");
                            if seen_period_refusals.insert((src_name.clone(), at.clone())) {
                                refusals.push(Refusal::new(
                                    "identifier_period",
                                    at,
                                    format!(
                                        "{} is an identifier, lopnummer or key column and \
                                         cannot be used as delivery.period.end_column",
                                        col.name
                                    ),
                                ));
                            }
                        } else {
                            is_period = true;
                            period_encoding = Some(dp.encoding);
                        }
                    }
                }

                // Collect `statistics` overrides from bindings referencing this column in
                // this source.
                let mut overrides: Vec<(usize, StatisticsClass)> = Vec::new();
                for &(ref ref_src, binding_idx) in &column_refs[idx] {
                    if ref_src != src_name {
                        continue;
                    }
                    let Some(b) = binding_idx else {
                        continue;
                    };
                    if let Some(stat) = binding_statistics(&project, src_name, b) {
                        overrides.push((b, stat));
                    }
                }
                let distinct_overrides: Vec<StatisticsClass> = {
                    let mut v = Vec::new();
                    for &(_, s) in &overrides {
                        if !v.contains(&s) {
                            v.push(s);
                        }
                    }
                    v
                };
                if distinct_overrides.len() > 1 {
                    refusals.push(Refusal::new(
                        "column_statistics_disagree",
                        format!("{rel_path}/{}", col.name),
                        "the bindings delivering this column state different `statistics` \
                         overrides in project_data.json: give them the same",
                    ));
                }
                let meta = column_meta[idx];
                // The column's winning date encoding: the period's, else its own. The
                // runner's period column that places no variable stays structure only.
                let encoding = if col_srcs.is_empty() {
                    None
                } else if is_period {
                    period_encoding
                } else {
                    col.encoding
                };
                let statistics = if name_only {
                    DescribeStatistics::None
                } else if let Some(&override_class) = distinct_overrides.first() {
                    if is_key {
                        for &(b, _) in &overrides {
                            if seen_id_refusals.insert((src_name.clone(), b)) {
                                refusals.push(Refusal::new(
                                    "identifier_statistics",
                                    format!("/sources/{src_name}/bindings/{b}/statistics"),
                                    format!(
                                        "{} is an identifier, lopnummer or key column \
                                         and takes no statistics override: its values must \
                                         not be exported",
                                        col.name
                                    ),
                                ));
                            }
                        }
                        DescribeStatistics::None
                    } else if col.packed.is_some() {
                        for &(b, _) in &overrides {
                            if seen_packed_refusals.insert((src_name.clone(), b)) {
                                refusals.push(Refusal::new(
                                    "packed_statistics",
                                    format!("/sources/{src_name}/bindings/{b}/statistics"),
                                    format!(
                                        "{} is a packed column holding multiple codes in one \
                                         cell and takes no statistics override",
                                        col.name
                                    ),
                                ));
                            }
                        }
                        DescribeStatistics::None
                    } else {
                        if read
                            && seen_override_warnings.insert((src_name.clone(), col.name.clone()))
                        {
                            let exported = match override_class {
                                StatisticsClass::Code => "its values will appear as labels",
                                StatisticsClass::Number | StatisticsClass::Date => {
                                    "statistics and quantiles of its values will appear"
                                }
                            };
                            warnings.push(Warning {
                                code: "statistics_override",
                                at: format!("/sources/{src_name}/{}", col.name),
                                message: format!(
                                    "column {} of source {src_name} overrides statistics to \
                                     '{}': {exported} in the export",
                                    col.name,
                                    override_class.as_str()
                                ),
                            });
                        }
                        DescribeStatistics::from(override_class)
                    }
                } else {
                    default_statistics_class(meta, is_key, col.packed.is_some(), encoding)
                        .map_or(DescribeStatistics::None, DescribeStatistics::from)
                };

                let mut dated = col.clone();
                dated.encoding = encoding;
                let at = format!("{rel_path}/{}", col.name);
                if let Err(refusal) =
                    dates::settle_special_values(&mut dated, file_format, meta.stated_special, &at)
                    && !refusals.contains(&refusal)
                {
                    refusals.push(refusal);
                }
                let special_values = if statistics == DescribeStatistics::Date {
                    let native = Kind::of(&dated, file_format).is_ok_and(dates::native);
                    // A native date is stated as an ISO day.
                    let spelling = if native {
                        Some(Encoding::Date)
                    } else {
                        dated.encoding
                    };
                    dated
                        .special_values
                        .iter()
                        .filter(|code| code.bytes().all(|b| b.is_ascii_digit()))
                        .map(|code| dates::special_text(code, 0, spelling))
                        .collect()
                } else {
                    Vec::new()
                };

                // Only a person source with a unit_key gets value statistics at all.
                if read && unit == Some(Unit::Person) && unit_key.is_some() {
                    let at = (src_name.clone(), col.name.clone());
                    let folded = (src_name.clone(), reg_core::fold_identity(&col.name));
                    if !is_key {
                        if statistics != DescribeStatistics::None || is_period {
                            read_columns.insert(at);
                        } else if let Some(b) = column_refs[idx]
                            .iter()
                            .find_map(|(s, b)| b.filter(|_| s == src_name))
                        {
                            structure_only.entry(at).or_insert((b, false)).1 |=
                                col.packed.is_some();
                        }
                    } else if !is_unit_key
                        && !identifier_in_source.contains(&folded)
                        && !named_in_source.contains(&folded)
                    {
                        // Dates alone: any other key may be an id number nothing flags.
                        let frees = meta.catalog_type_class == Some(CatalogSemanticClass::Date)
                            && col.packed.is_none()
                            && matches!(&answers.order, Order::Delivery(manifest)
                                if ordering_frees(manifest, src, &folded.1));
                        *key_columns.entry(at).or_insert(true) &= frees;
                    }
                }

                columns.push(DescribeColumn {
                    name: col.name.clone(),
                    stata_name: col.stata_name.clone(),
                    statistics,
                    integer: meta.semantic_integer,
                    key: is_key,
                    lopnr: col.lopnr,
                    period: is_period,
                    period_encoding,
                    special_values,
                });
            }
            describe_sources.push(DescribeFileSource {
                source: src_name.clone(),
                figures: read,
                unit,
                unit_key: unit_key_column.or_else(|| unit_key.map(str::to_owned)),
                columns,
            });
        }

        files.push(DescribeFile {
            path: rel_path,
            sources: describe_sources,
            year,
            format: ext,
            layout: text_layout,
        });
    }

    figures.check(&files, &mut refusals);

    structure_only.retain(|at, _| !read_columns.contains(at));
    for ((source, column), (binding, packed)) in structure_only {
        let why = if packed {
            "it holds several codes in one cell, which no `statistics` override covers"
        } else {
            "it has no code list, and no number or date type in the catalog. Set \
             `statistics` (\"code\", \"number\" or \"date\") on its binding only if it is \
             known to hold non-identifying codes, numbers or dates that the user wants \
             exported. Free text (notes, names, addresses) stays structure only: never set \
             \"code\" on it"
        };
        warnings.push(Warning {
            code: "structure_only",
            at: format!("/sources/{source}/bindings/{binding}/statistics"),
            message: format!("column {column} of source {source} gets structure only: {why}"),
        });
    }

    for ((source, column), frees) in key_columns {
        let remedy = if frees {
            ". Order it as a variable to get figures"
        } else {
            ""
        };
        warnings.push(Warning {
            code: "structure_only",
            at: format!("/sources/{source}/{column}"),
            message: format!(
                "column {column} of source {source} gets structure only: the order delivers it \
                 as a key, and a key gets no figures{remedy}"
            ),
        });
    }

    for source in &project.sources {
        let name = source.name();
        // The header line is published in any run, so this holds whatever `figures` chooses.
        if source.delivery().and_then(|d| d.layout.as_ref()?.header) == Some(true) {
            warnings.push(Warning {
                code: "header_stated",
                at: format!("/sources/{name}/delivery/layout/header"),
                message: format!(
                    "source {name} states `header: true`: the first line of every file of this \
                     source will be published in the export"
                ),
            });
        }
        if source.unit() == Some(Unit::Person) && source.unit_key().is_none() {
            warnings.push(Warning {
                code: "unit_key_missing",
                at: format!("/sources/{name}"),
                message: format!(
                    "person source {name} has no unit_key in project_data.json: \
                     describe_data.R will report structure only until unit_key is set"
                ),
            });
        }
        if source.unit_key().is_some() && !matched_unit_key.contains(name) {
            refusals.push(Refusal::new(
                "unit_key_unknown",
                format!("/sources/{name}/unit_key"),
                "no file of this source has a column of this name",
            ));
        }
        if !runner_sources.contains(name)
            && let Some(map) = source.delivery().and_then(|d| d.files.as_ref())
        {
            for year in map.keys() {
                if !matched_delivery_files.contains(&(name.to_owned(), year.clone())) {
                    refusals.push(Refusal::new(
                        "delivery_file_unknown",
                        format!("/sources/{name}/delivery/files/{year}"),
                        "this source emits no file for this year",
                    ));
                }
            }
        }
        if !row_filtered_sources.contains(name)
            && let Some(period) = source.delivery().and_then(|d| d.period.as_ref())
        {
            if !matched_period_col.contains(name) {
                refusals.push(Refusal::new(
                    "delivery_period_column_unknown",
                    format!("/sources/{name}/delivery/period/column"),
                    "no file of this source has a column of this name",
                ));
            }
            if period.end_column.is_some() && !matched_period_end.contains(name) {
                refusals.push(Refusal::new(
                    "delivery_period_column_unknown",
                    format!("/sources/{name}/delivery/period/end_column"),
                    "no file of this source has a column of this name",
                ));
            }
        }
    }

    if !refusals.is_empty() {
        return Err(refusals);
    }

    let spec = DescribeSpec {
        version: DESCRIBE_SPEC_VERSION,
        project: SpecProject {
            name: project.name,
            hash,
        },
        catalog_generation: answers.generation.clone(),
        files,
    };
    let script = render_script(&spec);
    Ok(DescribeOutput {
        spec,
        script,
        warnings,
    })
}

/// Render `describe_data.R` with `spec` baked in as an ASCII-only R string literal.
fn render_script(spec: &DescribeSpec) -> String {
    let json = serde_json::to_string(spec).expect("describe spec serializes");
    let ascii_json = json_to_ascii(&json);
    let r_literal = r_string_literal(&ascii_json);
    let rendered = TEMPLATE.replacen(SPEC_PLACEHOLDER, &r_literal, 1);
    debug_assert!(
        rendered.is_ascii(),
        "describe_data.R must be strictly ASCII"
    );
    rendered
}

/// Escape every non-ASCII character in a JSON string as JSON `\uXXXX` (UTF-16 code units).
fn json_to_ascii(json: &str) -> String {
    let mut out = String::with_capacity(json.len());
    for ch in json.chars() {
        if ch.is_ascii() {
            out.push(ch);
        } else {
            let mut buf = [0u16; 2];
            for unit in ch.encode_utf16(&mut buf) {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{unit:04x}");
            }
        }
    }
    out
}

/// Format an ASCII string as an R double-quoted string literal.
fn r_string_literal(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 16);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}
