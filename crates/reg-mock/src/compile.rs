//! `compile`: project + saved catalog answers + rules → [`Spec`]. Pure apart from
//! [`load_answers`] and any project CSV lookup files referenced by `codes_from`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path};

use reg_core::days;
use reg_core::issue::Period;
use reg_core::manifest::{self, Encoding, Manifest, Storage, StorageFamily};
use reg_core::project::{
    Binding, ColumnType, ExtractFormat, ManualBinding, ManualColumn, ManualStored, ProjectData,
    Source, StatisticsClass, StoredColumn, StoredType,
};
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::dates;
use crate::distinct;
use crate::generate::{Kind, Zero, never_missing_by_default};
use crate::input::{Envelope, LogicalOrder, Segment, SegmentPage, ValuesPage};
use crate::rules::{
    CodesFrom, ColumnRules, DEFAULT_NULL_RATE, KeyPoolRules, PoolAttributeRules, Rules,
    check_version,
};
use crate::spec::{
    Attribute, Code, DecimalMark, Layout, OTHER_WEIGHT_KEY, Population, QuantileScale,
    SPEC_VERSION, Separator, Spec, SpecColumn, SpecFile, SpecKeyPool, SpecPoolAttribute,
    SpecProject, Unit,
};
use crate::{Refusal, Warning};

/// The order the saved answers describe: the logical order (any catalog), or the
/// steward's order file, which fixes file and column names.
pub enum Order {
    Logical(LogicalOrder),
    Delivery(Box<Manifest>),
}

/// The saved catalog answers, all from one catalog generation.
pub struct Answers {
    pub generation: String,
    pub order: Order,
    pub segments: Vec<Segment>,
    /// Value set hash → its codes, in the catalog's order.
    pub values: BTreeMap<String, Vec<Code>>,
    /// Classification version → the codes its saved searches found (`prefixes/`).
    pub classified: Classified,
    /// The project `fetch` sent for them ([`FETCHED_PROJECT`]); `None` for answers saved
    /// by hand.
    pub sent: Option<ProjectData>,
}

/// A classification's codes under the filter prefixes `fetch` searched for, by code.
pub type Classified = BTreeMap<String, BTreeMap<String, ClassCode>>;

pub struct ClassCode {
    pub label: Option<String>,
    pub sentinel: bool,
    /// The code one level up, in a hierarchical classification.
    pub parent: Option<String>,
}

/// The file beside the saved answers that holds the project they were fetched for.
pub(crate) const FETCHED_PROJECT: &str = "fetched_project.json";

/// Read a directory of saved answers: `order.json` (`POST /api/project/order`) or
/// `manifest.json` (`POST /api/project/materialize`), and every page under
/// `segments/`, `values/` and `prefixes/`.
///
/// # Errors
///
/// A located refusal for an unreadable file, a document that is not the answer it
/// should be, both or neither order file, an order file of another manifest version,
/// or answers from different generations.
pub fn load_answers(dir: &Path) -> Result<Answers, Refusal> {
    let mut generations = BTreeSet::new();
    let (logical, delivery) = (dir.join("order.json"), dir.join("manifest.json"));
    let order = match (logical.exists(), delivery.exists()) {
        (true, false) => Order::Logical(read_answer(&logical, &mut generations)?),
        (false, true) => Order::Delivery(Box::new(read_manifest(&delivery, &mut generations)?)),
        _ => {
            return Err(Refusal::new(
                "order_answer_missing",
                dir.display().to_string(),
                "save exactly one of order.json (the order answer) and manifest.json (the \
                 materialize answer)",
            ));
        }
    };
    let order_periods: Vec<&Period> = match &order {
        Order::Logical(o) => o
            .entries
            .iter()
            .map(|e| &e.period)
            .chain(o.row_keys.iter().map(|k| &k.period))
            .collect(),
        Order::Delivery(m) => m
            .files
            .iter()
            .flat_map(|f| &f.columns)
            .flat_map(|c| &c.refs)
            .map(|r| &r.period)
            .collect(),
    };
    let order_file = if logical.exists() {
        &logical
    } else {
        &delivery
    };
    check_periods(order_periods, order_file)?;
    let mut segments = Vec::new();
    for (path, page) in pages::<SegmentPage>(&dir.join("segments"), &mut generations, |p| {
        p.next_cursor.as_deref()
    })? {
        check_periods(page.items.iter().map(|s| &s.period), &path)?;
        segments.extend(page.items);
    }
    let mut values: BTreeMap<String, Vec<Code>> = BTreeMap::new();
    let mut sizes: BTreeMap<String, Option<usize>> = BTreeMap::new();
    for (_, page) in pages::<ValuesPage>(&dir.join("values"), &mut generations, |p| {
        p.next_cursor.as_deref()
    })? {
        sizes.insert(page.value_set.hash.clone(), page.value_set.n_items);
        values
            .entry(page.value_set.hash)
            .or_default()
            .extend(page.items.into_iter().map(|item| Code {
                code: item.code,
                label: item.label,
                sentinel: item.sentinel,
            }));
    }
    // A page missing or saved twice (or filtered with `q`, `level`, `parent`) would
    // give the mock a wrong code list.
    for (hash, codes) in &values {
        let distinct: BTreeSet<&str> = codes.iter().map(|c| c.code.as_str()).collect();
        if distinct.len() != codes.len() || sizes[hash].is_some_and(|n| n != codes.len()) {
            return Err(Refusal::new(
                "values_incomplete",
                format!("values/{hash}"),
                "the saved pages of this value set do not hold each code once: save every \
                 page of the unfiltered values answer, once each",
            ));
        }
    }
    let classified = load_classified(&dir.join("prefixes"), &mut generations)?;
    let mut generations = generations.into_iter();
    let generation = generations.next().unwrap_or_default();
    if generations.next().is_some() {
        return Err(Refusal::new(
            "mixed_generations",
            dir.display().to_string(),
            "the saved answers come from different catalog generations: save them all again",
        ));
    }
    Ok(Answers {
        generation,
        order,
        segments,
        values,
        classified,
        sent: read_sent(&dir.join(FETCHED_PROJECT)),
    })
}

/// The classification searches saved under `dir`, as one code list a classification.
fn load_classified(dir: &Path, generations: &mut BTreeSet<String>) -> Result<Classified, Refusal> {
    let mut classified = Classified::new();
    for (path, page) in pages::<ValuesPage>(dir, generations, |p| p.next_cursor.as_deref())? {
        let Some(classification) = page.value_set.classification else {
            return Err(Refusal::new(
                "answer_invalid",
                path.display().to_string(),
                "not a values answer for a classification; save the response document \
                 unchanged",
            ));
        };
        let codes = classified.entry(classification).or_default();
        for item in page.items {
            codes.insert(
                item.code,
                ClassCode {
                    label: item.label,
                    sentinel: item.sentinel,
                    parent: item.parent,
                },
            );
        }
    }
    Ok(classified)
}

/// The project `fetch` saved beside its answers. One that cannot be read leaves only the
/// order answer's own hash to match ([`check_answers_hash`]).
fn read_sent(path: &Path) -> Option<ProjectData> {
    let value = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
    reg_core::project::check(&value).ok()
}

/// Every bound an ISO day, so later reads of the periods cannot fail.
fn check_periods<'a>(
    periods: impl IntoIterator<Item = &'a Period>,
    path: &Path,
) -> Result<(), Refusal> {
    let iso = |d: &Option<String>| {
        d.as_deref()
            .is_none_or(|d| reg_core::iso_day_number(d).is_some())
    };
    if periods.into_iter().all(|p| iso(&p.start) && iso(&p.end)) {
        return Ok(());
    }
    Err(Refusal::new(
        "answer_invalid",
        path.display().to_string(),
        "a period bound is not an ISO day; save the response document unchanged",
    ))
}

/// Every saved page under `dir`, in page order. Each answer's pages are named
/// `<name>-0001.json`, `<name>-0002.json`, ... (as `fetch` writes them), so a
/// page left out or a last page that still points to a next one is refused rather
/// than compiled from part of an answer.
fn pages<T: DeserializeOwned>(
    dir: &Path,
    generations: &mut BTreeSet<String>,
    next: impl Fn(&T) -> Option<&str>,
) -> Result<Vec<(std::path::PathBuf, T)>, Refusal> {
    let mut answers: BTreeMap<String, Vec<(u32, std::path::PathBuf)>> = BTreeMap::new();
    for path in json_files(dir)? {
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        let numbered = stem
            .rsplit_once('-')
            .filter(|(_, n)| n.len() == 4)
            .and_then(|(name, n)| Some((name.to_owned(), n.parse::<u32>().ok()?)));
        let Some((name, number)) = numbered else {
            return Err(Refusal::new(
                "answer_invalid",
                path.display().to_string(),
                "name each saved page <answer>-NNNN.json, numbered from 0001",
            ));
        };
        answers.entry(name).or_default().push((number, path));
    }
    let mut out = Vec::new();
    for (name, mut numbered) in answers {
        numbered.sort();
        let count = numbered.len();
        for (i, (number, path)) in numbered.into_iter().enumerate() {
            let page: T = read_answer(&path, generations)?;
            let last = i + 1 == count;
            if usize::try_from(number).ok() != Some(i + 1) || next(&page).is_some() == last {
                return Err(Refusal::new(
                    "answers_incomplete",
                    format!("{}/{name}", dir.display()),
                    "a page of this answer is missing: save every page, following next_cursor \
                     until it is null",
                ));
            }
            out.push((path, page));
        }
    }
    Ok(out)
}

fn json_files(dir: &Path) -> Result<Vec<std::path::PathBuf>, Refusal> {
    let refuse = |e: std::io::Error| Refusal::io(dir, &e);
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(refuse)? {
        let path = entry.map_err(refuse)?.path();
        if path.extension().is_some_and(|e| e == "json") {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}

/// The materialize answer, its version checked before its shape.
fn read_manifest(path: &Path, generations: &mut BTreeSet<String>) -> Result<Manifest, Refusal> {
    /// Only the version; other fields are left to the full decode.
    #[derive(serde::Deserialize)]
    struct Versioned {
        version: Value,
    }
    let at = path.display().to_string();
    let bytes = read_bytes(path)?;
    // The version before the shape: another version's fields would fail the
    // decode as answer_invalid. The runner refuses any other version, so a
    // mock of it would not match. Both decodes read the file's bytes, so a
    // duplicate key stays answer_invalid.
    let Versioned { version } = decode_answer(&at, &bytes, generations)?;
    if version.as_u64() != Some(u64::from(manifest::MANIFEST_VERSION)) {
        return Err(Refusal::new(
            "manifest_version",
            at,
            format!(
                "the saved order file is version {version}, the runner reads version \
                 {}: save the materialize answer again",
                manifest::MANIFEST_VERSION
            ),
        ));
    }
    decode_answer(&at, &bytes, generations)
}

fn read_answer<T: DeserializeOwned>(
    path: &Path,
    generations: &mut BTreeSet<String>,
) -> Result<T, Refusal> {
    let bytes = read_bytes(path)?;
    decode_answer(&path.display().to_string(), &bytes, generations)
}

fn read_bytes(path: &Path) -> Result<Vec<u8>, Refusal> {
    std::fs::read(path).map_err(|e| Refusal::io(path, &e))
}

fn decode_answer<T: DeserializeOwned>(
    at: &str,
    bytes: &[u8],
    generations: &mut BTreeSet<String>,
) -> Result<T, Refusal> {
    let envelope: Envelope<T> = serde_json::from_slice(bytes).map_err(|e| {
        Refusal::new(
            "answer_invalid",
            at,
            format!("not a saved catalog answer of this kind ({e}); save the response document unchanged"),
        )
    })?;
    generations.insert(envelope.meta.generation);
    Ok(envelope.data)
}

/// Carry a packed column's separator onto its spec column; false (refused,
/// `packed_type`) when the project overrides it to a type not written as text (an
/// `identifier` is written as int64), which cannot be drawn as joined codes. A text
/// override keeps the held width. A löpnummer is written as int64 whatever its marks
/// (#2648), so its separator is dropped: no filter may use it.
fn packed(
    column: &manifest::Column,
    refs: &[Column<'_>],
    format: ExtractFormat,
    spec_column: &mut SpecColumn,
    refusals: &mut Vec<Refusal>,
) -> bool {
    if column.packed.is_none() || column.lopnr {
        return true;
    }
    spec_column.length = column.storage.length.or(spec_column.length);
    if !packed_text(spec_column, format) {
        let r = refs
            .iter()
            .find(|r| r.binding.is_some())
            .unwrap_or(&refs[0]);
        let fix = if column.role == manifest::Role::Manual {
            "set its `manual.type` to text"
        } else {
            "remove the binding's `type` override"
        };
        refusals.push(Refusal::new(
            "packed_type",
            format!("{}/{}", r.source, r.variable),
            format!(
                "{} holds several codes in one text value, so its type in project_data.json \
                 must be text: {fix}",
                column.name
            ),
        ));
        return false;
    }
    spec_column.packed.clone_from(&column.packed);
    true
}

/// Whether a packed column is written as text, the only kind joined codes are drawn in.
fn packed_text(column: &SpecColumn, format: ExtractFormat) -> bool {
    crate::generate::Kind::of(column, format) == Ok(crate::generate::Kind::Text)
}

/// The type a mock column is drawn and written in (#2071, G8/G10): the project's
/// binding override, else the held storage's type, else the catalog's. The `bool` is
/// whether the held storage still decides the written type (no override).
///
/// # Errors
///
/// `type_unknown` when no source states a type; `type_unsupported` for a type mocks
/// do not generate (geometry, uuid, binary, or a storage the runner cannot write).
pub fn resolve_type(
    binding_override: Option<ColumnType>,
    storage: Option<&Storage>,
    catalog: Option<&str>,
) -> Result<(ColumnType, bool), &'static str> {
    let (dtype, held) = if let Some(dtype) = binding_override {
        (dtype, false)
    } else if let Some(sql) = storage.and_then(|s| s.dtype.as_deref()) {
        (storage_type(sql).ok_or("type_unsupported")?, true)
    } else {
        let catalog = catalog.ok_or("type_unknown")?;
        (ColumnType::parse(catalog).ok_or("type_unknown")?, false)
    };
    match dtype {
        ColumnType::Geometry | ColumnType::Uuid | ColumnType::Binary => Err("type_unsupported"),
        _ => Ok((dtype, held)),
    }
}

/// The catalog type a SQL storage type holds: its [`StorageFamily`], split where the
/// family covers two catalog types.
fn storage_type(sql: &str) -> Option<ColumnType> {
    match sql.to_ascii_lowercase().as_str() {
        "bit" => Some(ColumnType::Boolean),
        "date" => Some(ColumnType::Date),
        "datetime" | "datetime2" | "smalldatetime" => Some(ColumnType::Datetime),
        // `time` and `datetimeoffset` are Date-family storage no format writes alike.
        "time" | "datetimeoffset" => None,
        _ => match StorageFamily::of(sql)? {
            StorageFamily::Integer => Some(ColumnType::Integer),
            StorageFamily::Real => Some(ColumnType::Decimal),
            StorageFamily::Text => Some(ColumnType::Text),
            StorageFamily::Date => None,
        },
    }
}

/// A file name when no delivery layout is known: the table's public id with `_` for
/// `/` and `-`, then the year (`scb/lsum/individer-sociala-agi-ku`, 2019 →
/// `scb_lsum_individer_sociala_agi_ku_2019`). Public ids are already lowercase ASCII
/// slugs, so no further normalization is needed. A release of a shared day (a concurrent
/// table's) delivers other rows than the table's other releases, so its file is its own,
/// suffixed by the release name's words in lowercase (`2003 - 2004` → `_2003_2004`).
#[must_use]
pub fn standard_file_name(table: &str, year: Option<i32>, release: Option<&str>) -> String {
    let mut name = table.replace(['/', '-'], "_");
    if let Some(year) = year {
        name = format!("{name}_{year}");
    }
    for word in release
        .into_iter()
        .flat_map(|r| r.split(|c: char| !c.is_alphanumeric()))
        .filter(|w| !w.is_empty())
    {
        name.push('_');
        name.push_str(&word.to_lowercase());
    }
    name
}

/// The month and day a year starts on: a school year (1 July to 30 June), named by its
/// first calendar year, or a calendar year.
fn year_starts(school: bool) -> &'static str {
    if school { "07-01" } else { "01-01" }
}

/// The years a period touches, or `None` for a timeless (all-open) period.
///
/// # Errors
///
/// A period open at one end only, which a served order never has.
fn years(period: &Period, school: bool) -> Result<Option<Vec<i32>>, ()> {
    let (start, end) = match (&period.start, &period.end) {
        (None, None) => return Ok(None),
        (Some(start), Some(end)) => (start, end),
        _ => return Err(()),
    };
    let year = |iso: &str| iso.get(..4).and_then(|y| y.parse::<i32>().ok()).ok_or(());
    let starts = year_starts(school);
    let first = year(start)? - i32::from(start.get(5..).is_some_and(|d| d < starts));
    // `end` is exclusive: a period ending as a year starts ends in the year before.
    let last = year(end)? - i32::from(end.get(5..).is_some_and(|d| d <= starts));
    Ok(Some((first..=last).collect()))
}

/// The years of the files one period item comes in, from its first and last day: a
/// school year (1 July to 30 June) is a file named by its first year, else each calendar
/// year it touches is one.
fn item_years(first: &str, last: &str) -> std::ops::RangeInclusive<i32> {
    let year = |iso: &str| iso[..4].parse::<i32>().expect("an ISO day");
    let school = first.ends_with("-07-01") && last.ends_with("-06-30");
    year(first)..=year(last) - i32::from(school)
}

/// A file's `delivery` spelling as the year and days of one year's file, `None` for a
/// delivery of several years.
///
/// # Errors
///
/// A spelling outside the period grammar.
fn one_year_delivery(delivery: &str) -> Result<Option<(i32, Vec<Period>)>, ()> {
    let items: Vec<(String, String)> = delivery
        .split(',')
        .map(|t| t.trim().parse().map(reg_core::Period::iso_bounds))
        .collect::<Result<_, _>>()
        .map_err(|_| ())?;
    let years: BTreeSet<i32> = items.iter().flat_map(|(a, b)| item_years(a, b)).collect();
    let (Some(&year), 1) = (years.first(), years.len()) else {
        return Ok(None);
    };
    let days = items
        .into_iter()
        .map(|(start, last)| Period {
            start: Some(start),
            end: Some(reg_core::next_iso_day(&last)),
        })
        .collect();
    Ok(Some((year, days)))
}

/// Whether the rows of an order file say their own year: it has a row filter, the
/// runner's period column (a row key placing no variable), or a column that its sources'
/// `delivery.period` names.
fn has_period_column(file: &manifest::File, project: &ProjectData) -> bool {
    file.row_filter.is_some()
        || file
            .columns
            .iter()
            .any(|c| c.role == manifest::Role::RowKey && c.refs.is_empty())
        || file
            .columns
            .iter()
            .flat_map(|c| &c.refs)
            .filter_map(|r| {
                let source = project.sources.iter().find(|s| s.name() == r.source)?;
                source.delivery()?.period.as_ref()
            })
            .flat_map(|p| std::iter::once(&p.column).chain(&p.end_column))
            .any(|stated| {
                let stated = reg_core::fold_identity(stated);
                file.columns
                    .iter()
                    .any(|c| reg_core::fold_identity(&c.name) == stated)
            })
}

/// Validate `project_data.json` structurally and return the parsed document.
pub(crate) fn check_project(project: &Value) -> Result<ProjectData, Vec<Refusal>> {
    reg_core::project::check(project).map_err(|result| {
        result
            .issues
            .into_iter()
            .map(|i| Refusal::new("project_invalid", i.path, i.message))
            .collect()
    })
}

/// `project`'s hash without what the catalog's answers never depend on: the facts about
/// the delivered files (`unit`, `unit_key`, `delivery`, `stored`) and the `statistics`
/// classes, which only `compile` and `describe` read. Any other field counts.
fn answer_basis(project: &ProjectData) -> String {
    let mut project = project.clone();
    for source in &mut project.sources {
        match source {
            Source::Catalog(source) => {
                (source.unit, source.unit_key, source.delivery) = (None, None, None);
                for binding in &mut source.bindings {
                    match binding {
                        Binding::Catalog(b) => (b.stored, b.statistics) = (None, None),
                        Binding::Manual(b) => (b.stored, b.statistics) = (None, None),
                    }
                }
            }
            Source::Manual(source) => {
                (source.unit, source.unit_key, source.delivery) = (None, None, None);
                for b in &mut source.bindings {
                    (b.stored, b.statistics) = (None, None);
                }
            }
        }
    }
    reg_core::project::project_hash(&project)
}

/// Compute `project_hash` and verify the saved order answer is for this project: its own
/// version, or one [`answer_basis`] cannot tell from it.
pub(crate) fn check_answers_hash(
    project: &ProjectData,
    answers: &Answers,
) -> Result<String, Refusal> {
    let hash = reg_core::project::project_hash(project);
    let answered = match &answers.order {
        Order::Logical(order) => &order.project.project_hash,
        Order::Delivery(manifest) => &manifest.provenance.project.project_hash,
    };
    let same_basis = || {
        answers.sent.as_ref().is_some_and(|sent| {
            reg_core::project::project_hash(sent) == *answered
                && answer_basis(sent) == answer_basis(project)
        })
    };
    if *answered != hash && !same_basis() {
        return Err(Refusal::new(
            "answers_stale",
            "order",
            "the saved order answer is for another version of the project: save the answers \
             again for this project_data.json",
        ));
    }
    Ok(hash)
}

/// Compile the spec. `rules_dir` is the directory containing `mock_rules.json`, which
/// `codes_from.file` paths are resolved relative to and confined inside.
///
/// # Errors
///
/// Every located refusal at once: an invalid project or rules file, a source or column
/// the rules name that the order lacks (or the reverse for sources), a column whose type
/// is unknown or unsupported, a missing segment or value set page, an outside or invalid
/// lookup file, a file name the runner would refuse or that two files share.
pub fn compile(
    project: &Value,
    rules: &Rules,
    rules_dir: &Path,
    answers: &Answers,
) -> Result<(Spec, Vec<Warning>), Vec<Refusal>> {
    compile_built(project, rules, rules_dir, answers).map(|(spec, warnings, ..)| (spec, warnings))
}

/// [`compile`], keeping the checked project and each file's column sources, which the spec
/// drops and `calibrate` needs.
#[allow(clippy::too_many_lines, clippy::type_complexity)]
pub(crate) fn compile_built(
    project: &Value,
    rules: &Rules,
    rules_dir: &Path,
    answers: &Answers,
) -> Result<(Spec, Vec<Warning>, Vec<Built>, ProjectData), Vec<Refusal>> {
    let mut refusals = Vec::new();
    let mut warnings = Vec::new();
    let project = check_project(project)?;
    check_version(rules.version.into()).map_err(|r| vec![r])?;
    check_rule_sources(&project, rules, &mut refusals);
    let hash = check_answers_hash(&project, answers).map_err(|r| vec![r])?;
    let format = project.extract_format;
    let ctx = Context {
        project: &project,
        answers,
        format,
        allow_unsupported_types: false,
    };
    let (layout, built) = match &answers.order {
        Order::Logical(order) => (
            Layout::Standard,
            ctx.standard_files(order, &mut refusals, &mut warnings),
        ),
        Order::Delivery(manifest) => (
            Layout::Delivery,
            ctx.delivery_files(manifest, &mut refusals, &mut warnings),
        ),
    };
    let mut built = built;
    ctx.manual_files(layout, &mut built, &mut refusals);
    if layout == Layout::Delivery {
        check_steward_delivery(&project, &built, &mut refusals);
    }
    let mut codes_cache = CodesCache::new();
    apply_rules(
        &mut built,
        &project,
        rules,
        rules_dir,
        format,
        &mut codes_cache,
        &answers.classified,
        &mut refusals,
        &mut warnings,
    );
    let files: Vec<SpecFile> = built.iter().map(|b| b.file.clone()).collect();
    let (keys, key_checks) = compile_keys(
        &rules.keys,
        &files,
        rules_dir,
        &mut codes_cache,
        &mut refusals,
    );
    check_undotted_pools(&built, &keys, &mut refusals);
    let null_rate = rules.null_rate.unwrap_or(DEFAULT_NULL_RATE);
    check_files(
        &keys,
        &files,
        layout,
        null_rate,
        format,
        &key_checks,
        &mut refusals,
    );
    if !refusals.is_empty() {
        return Err(refusals);
    }
    draw_warnings(&built, format, &mut warnings);
    row_key_warnings(&built, &keys, layout, format, &mut warnings);
    let spec = Spec {
        version: SPEC_VERSION,
        format,
        layout,
        project: SpecProject {
            name: project.name.clone(),
            hash,
        },
        catalog_generation: answers.generation.clone(),
        null_rate,
        keys,
        files,
    };
    Ok((spec, warnings, built, project))
}

/// A rules entry for each project source, and none for another.
fn check_rule_sources(project: &ProjectData, rules: &Rules, refusals: &mut Vec<Refusal>) {
    for source in &project.sources {
        if !rules.sources.contains_key(source.name()) {
            refusals.push(Refusal::new(
                "rules_source_missing",
                format!("/sources/{}", source.name()),
                "state the source's population and rows_per_unit in the rules",
            ));
        }
    }
    for name in rules.sources.keys() {
        if !project.sources.iter().any(|s| s.name() == name) {
            refusals.push(Refusal::new(
                "rules_source_unknown",
                format!("/sources/{name}"),
                "the project has no source of this name",
            ));
        }
    }
}

/// The sources some file of which carries a manifest `row_filter`.
pub(crate) fn row_filtered_sources(built: &[Built]) -> BTreeSet<String> {
    built
        .iter()
        .filter(|b| b.has_row_filter)
        .flat_map(|b| b.column_sources.iter().flatten().cloned())
        .collect()
}

/// A steward's order file already names every catalog source's files, format and stored
/// columns; refuse any `delivery` or `stored` fact the manifest also gives (including
/// `delivery.period` when any materialized file of the source carries a `row_filter`).
pub(crate) fn check_steward_delivery(
    project: &ProjectData,
    built: &[Built],
    refusals: &mut Vec<Refusal>,
) {
    let row_filtered = row_filtered_sources(built);
    for source in &project.sources {
        let Some(catalog) = source.catalog() else {
            continue;
        };
        let has_row_filter = row_filtered.contains(catalog.name.as_str());
        for conflict in catalog.steward_delivery_conflicts(has_row_filter) {
            refusals.push(Refusal::new(
                "delivery_in_manifest",
                format!("/sources/{}/{}", catalog.name, conflict.field_path),
                conflict.message,
            ));
        }
    }
}

pub(crate) struct Context<'a> {
    pub(crate) project: &'a ProjectData,
    pub(crate) answers: &'a Answers,
    pub(crate) format: ExtractFormat,
    /// When true (`describe`), types that mock generation does not synthesize (geometry,
    /// uuid, binary, unknown) are kept as structure-only rather than refused.
    pub(crate) allow_unsupported_types: bool,
}

/// A physical column's name and its references.
type NamedRefs<'a> = (&'a str, Vec<Column<'a>>);
/// A standard file: table, year (none for a timeless table) and release (a shared day's).
type FileKey<'a> = (&'a str, Option<i32>, Option<&'a str>);

/// One reference of a physical column: a variable in a table over a period.
#[derive(Clone)]
struct Column<'a> {
    name: &'a str,
    source: &'a str,
    binding: Option<usize>,
    table: &'a str,
    variable: &'a str,
    /// The catalog's column name.
    spelling: &'a str,
    /// The release of a shared day, in the standard layout: a file of its own.
    release: Option<&'a str>,
    period: &'a Period,
    /// The held file and column, in the delivery layout.
    placement: Option<(&'a str, &'a str)>,
    /// The periods the column covers, when not the reference's own: a standard file's
    /// year, each of a delivery file's years.
    year_periods: Vec<Period>,
}

impl<'a> Context<'a> {
    /// The name one column is delivered under: its references' `stored.name`, else
    /// `spelling`. `None`, refused, when they state different ones.
    fn stored_name(
        &self,
        file: &str,
        spelling: &'a str,
        refs: &[Column<'a>],
        refusals: &mut Vec<Refusal>,
    ) -> Option<&'a str> {
        let stored_names = distinct(
            refs.iter()
                .filter_map(|r| self.binding_stored(r)?.name.as_deref()),
        );
        if stored_names.len() > 1 {
            refusals.push(Refusal::new(
                "column_names_disagree",
                format!("{file}/{spelling}"),
                "the references to this column state different `stored.name` values in \
                 project_data.json: give them the same",
            ));
            return None;
        }
        Some(stored_names.first().copied().unwrap_or(spelling))
    }

    /// One file per table and year (or one for a timeless table): the source's
    /// requested columns, then the table's row keys, each name resolved once.
    pub(crate) fn standard_files(
        &self,
        order: &'a LogicalOrder,
        refusals: &mut Vec<Refusal>,
        warnings: &mut Vec<Warning>,
    ) -> Vec<Built> {
        // Keyed by table, not by file name: two tables whose names collide stay two
        // files, and check_files refuses the shared name.
        let mut files: BTreeMap<FileKey<'a>, Vec<NamedRefs<'a>>> = BTreeMap::new();
        let ordered = order.entries.iter().map(|e| Column {
            name: &e.spelling,
            source: &e.source,
            binding: Some(e.binding),
            table: &e.table,
            variable: &e.variable,
            spelling: &e.spelling,
            release: e.release.as_deref(),
            period: &e.period,
            placement: None,
            year_periods: Vec::new(),
        });
        let keys = order.row_keys.iter().flat_map(|k| {
            k.columns.iter().map(move |c| Column {
                name: &c.spelling,
                source: &k.source,
                binding: None,
                table: &k.table,
                variable: &c.variable,
                spelling: &c.spelling,
                release: k.release.as_deref(),
                period: &k.period,
                placement: None,
                year_periods: Vec::new(),
            })
        });
        // Group references by original physical column name (then join one variable's
        // case spellings, below) so distinct columns renamed to the same `stored.name`
        // stay separate (and fail `column_name_collision`) while an unbound row key
        // shares its stored facts with every bound reference to that physical column in
        // the same file.
        for column in ordered.chain(keys) {
            let school = order.school_year_tables.iter().any(|t| t == column.table);
            let Ok(years) = years(column.period, school) else {
                refusals.push(open_period(column.source, column.variable));
                continue;
            };
            let years: Vec<Option<i32>> = match years {
                Some(years) => years.into_iter().map(Some).collect(),
                None => vec![None],
            };
            for year in years {
                // The year within the ordered period: a value set or type can change
                // between and within years.
                let mut r = column.clone();
                r.year_periods = year
                    .map(|y| within(year_period(y, school), column.period))
                    .into_iter()
                    .collect();
                let refs = files
                    .entry((column.table, year, column.release))
                    .or_default();
                let at = refs.iter().position(|(name, _)| *name == column.name);
                let i = at.unwrap_or_else(|| {
                    refs.push((column.name, Vec::new()));
                    refs.len() - 1
                });
                refs[i].1.push(r);
            }
        }
        let mut built_files = Vec::new();
        for ((table, year, release), mut groups) in files {
            join_case_spellings(&mut groups);
            let name = standard_file_name(table, year, release);
            self.join_renamed(&name, &mut groups, warnings);
            let mut built = Built::new(name, year.into_iter().collect());
            let mut resolved_columns: Vec<NamedRefs<'a>> = Vec::with_capacity(groups.len());
            for (_, refs) in groups {
                let spelling = latest_spelling(&refs);
                let Some(resolved_name) =
                    self.stored_name(&built.file.name, spelling, &refs, refusals)
                else {
                    continue;
                };
                resolved_columns.push((resolved_name, refs));
            }
            built.file.code_filter =
                self.code_filter(&built.file.name, &resolved_columns, refusals);
            for (name, refs) in resolved_columns {
                if let Some((column, meta)) = self.resolve(
                    &built.file.name,
                    name,
                    &refs,
                    None,
                    false,
                    false,
                    refusals,
                    warnings,
                ) {
                    built.push_with(column, &refs, meta);
                }
            }
            built_files.push(built);
        }
        built_files
    }

    /// Join the columns of one variable in a standard file under the `stored.name` the
    /// project states for it: a variable renamed within the year (`KlBet`, then `Klass`)
    /// is one delivered column then. Without one they stay apart, with a warning, since
    /// the catalog cannot say which name the delivery used.
    fn join_renamed(
        &self,
        file: &str,
        groups: &mut Vec<NamedRefs<'a>>,
        warnings: &mut Vec<Warning>,
    ) {
        let only = |(_, refs): &NamedRefs<'a>| {
            let first = refs[0].variable;
            refs.iter().all(|r| r.variable == first).then_some(first)
        };
        let mut seen = BTreeSet::new();
        let mut i = 0;
        while i < groups.len() {
            let Some(variable) = only(&groups[i]).filter(|v| seen.insert(*v)) else {
                i += 1;
                continue;
            };
            let same: Vec<usize> = (i..groups.len())
                .filter(|&j| only(&groups[j]) == Some(variable))
                .collect();
            let stored: BTreeSet<&str> = same
                .iter()
                .flat_map(|&j| &groups[j].1)
                .filter_map(|r| self.binding_stored(r)?.name.as_deref())
                .collect();
            match (same.len(), stored.len()) {
                (1, _) => {}
                (_, 0) => {
                    let names: Vec<&str> = same
                        .iter()
                        .map(|&j| latest_spelling(&groups[j].1))
                        .collect();
                    warnings.push(Warning {
                        code: "column_renamed",
                        at: format!("{file}/{variable}"),
                        message: format!(
                            "{variable} is delivered under the names {} in this file, so it \
                             gets a column for each: if the delivery has one column, state its \
                             name as the binding's `stored.name` in project_data.json",
                            names.join(" and ")
                        ),
                    });
                }
                (_, 1) => {
                    // From the last, so the earlier indices still hold.
                    for &j in same[1..].iter().rev() {
                        let (_, refs) = groups.remove(j);
                        groups[i].1.extend(refs);
                    }
                }
                // Different stated names are different columns.
                _ => {}
            }
            i += 1;
        }
    }

    /// The order file's files and columns, as named; each column resolved once over
    /// the file's years, which the runner reads every column over.
    #[allow(clippy::too_many_lines)]
    pub(crate) fn delivery_files(
        &self,
        manifest: &'a Manifest,
        refusals: &mut Vec<Refusal>,
        warnings: &mut Vec<Warning>,
    ) -> Vec<Built> {
        let mut files = Vec::new();
        for file in &manifest.files {
            let mut built = Built::new(file.name.clone(), Vec::new());
            built.runner_file = true;
            built.has_row_filter = file.row_filter.is_some();
            built.file.code_filter.clone_from(&file.code_filter);
            // simplify: the runner extracts a file without a row filter over its whole
            // delivery, a spell table's spells reaching outside the request, and with
            // `keep_undated` also rows without a period, from before the stated start or
            // from a gap; the mock holds only the requested years, upgrade if a pipeline
            // reads rows it did not order.
            let mut years = BTreeSet::new();
            for r in file.columns.iter().flat_map(|c| &c.refs) {
                match self::years(&r.period, false) {
                    Ok(Some(ys)) => years.extend(ys),
                    Ok(None) => {}
                    Err(()) => refusals.push(open_period(
                        &r.source,
                        r.variable.as_deref().unwrap_or(&r.spelling),
                    )),
                }
            }
            // A spell table's rows start in their year (its start column), so a year after
            // every range, which a row key's period can bring, holds no kept spell.
            let spell = file.row_filter.as_ref().map_or_else(Vec::new, spell_ranges);
            years
                .retain(|&y| spell.is_empty() || crate::generate::spell_range(&spell, y).is_some());
            let delivery = file
                .delivery
                .as_deref()
                .map(one_year_delivery)
                .transpose()
                .unwrap_or_else(|()| {
                    refusals.push(Refusal::new(
                        "answer_invalid",
                        file.name.clone(),
                        "the order file's delivery is not a period: save the materialize \
                         answer again",
                    ));
                    None
                })
                .flatten();
            // Without a period column the runner extracts one delivery, whole: one of a
            // single year is that year, however the order spells the request.
            let own = delivery.filter(|_| !has_period_column(file, self.project));
            if let Some((year, _)) = &own {
                years = BTreeSet::from([*year]);
            }
            built.file.years = years.into_iter().collect();
            // Each file year, not their span: a gap year's value sets are not extracted.
            let file_years: Vec<Period> = own.map_or_else(
                || {
                    built
                        .file
                        .years
                        .iter()
                        .map(|&y| year_period(y, false))
                        .collect()
                },
                |(_, days)| days,
            );
            for column in &file.columns {
                let row_filter = file.row_filter.as_ref().filter(|f| f.column == column.name);
                // The runner's period column: a row key placing no variable. It has no
                // row filter when the order takes a whole delivery with no stated end.
                if column.refs.is_empty() {
                    if column.role == manifest::Role::RowKey {
                        match year_column(column, row_filter) {
                            Ok(year) => built.push_unsourced(year),
                            Err(code) => refusals.push(Refusal::new(
                                code,
                                format!("{}/{}", file.name, column.name),
                                "the order file's period column has no storage type mocks \
                                 write: save the materialize answer again",
                            )),
                        }
                    } else {
                        refusals.push(Refusal::new(
                            "column_unplaced",
                            format!("{}/{}", file.name, column.name),
                            "the order file has a column that places no variable and is not \
                             a row key: save the materialize answer again",
                        ));
                    }
                    continue;
                }
                let refs: Vec<Column<'_>> = column
                    .refs
                    .iter()
                    .map(|r| Column {
                        name: &column.name,
                        source: &r.source,
                        binding: r.binding,
                        table: &r.table,
                        variable: r.variable.as_deref().unwrap_or(&r.spelling),
                        spelling: &r.spelling,
                        // The order file names the files: a release's are its own.
                        release: None,
                        period: &r.period,
                        placement: Some((&file.table, &column.name)),
                        year_periods: file_years.clone(),
                    })
                    .collect();
                // The runner writes an SCB löpnummer (the order file's `lopnr`) as int64
                // whatever its storage or the project's types (#2648), so the mock writes it
                // as bigint storage.
                let bigint = Storage {
                    dtype: Some("bigint".to_owned()),
                    length: None,
                    precision: Some(19),
                    scale: Some(0),
                };
                let manual = column.role == manifest::Role::Manual;
                let role_key = matches!(
                    column.role,
                    manifest::Role::RowKey | manifest::Role::Carried
                );
                let resolved = if manual {
                    self.held_manual(&file.name, column, &bigint, refusals)
                        .map(|c| {
                            let meta = BuiltColumnMeta {
                                has_codes: !c.codes.is_empty(),
                                protected: c.identifier
                                    || c.dtype == ColumnType::Identifier
                                    || column.lopnr
                                    || role_key,
                                identifier: c.identifier
                                    || c.dtype == ColumnType::Identifier
                                    || column.lopnr,
                                catalog_type_class: None,
                                semantic_integer: !column.lopnr && c.dtype == ColumnType::Integer,
                                ..BuiltColumnMeta::default()
                            };
                            (c, meta)
                        })
                } else {
                    self.resolve(
                        &file.name,
                        &column.name,
                        &refs,
                        Some(if column.lopnr {
                            &bigint
                        } else {
                            &column.storage
                        }),
                        column.lopnr,
                        true,
                        refusals,
                        warnings,
                    )
                    .map(|(c, mut meta)| {
                        meta.protected |= role_key;
                        (c, meta)
                    })
                };
                let Some((mut spec_column, mut meta)) = resolved else {
                    continue;
                };
                meta.row_key = role_key;
                spec_column.stata_name.clone_from(&column.stata_name);
                if self.allow_unsupported_types {
                    if !column.lopnr {
                        spec_column.packed.clone_from(&column.packed);
                    }
                } else if !packed(column, &refs, self.format, &mut spec_column, refusals) {
                    continue;
                }
                spec_column.label = column.stata_name.as_ref().map(|_| column.name.clone());
                period_attribute(file, &mut spec_column);
                // Missing only in the file's years its placement holds no segment.
                let held = self.held_years(&file.table, &column.name);
                if !held.is_empty() {
                    spec_column.years = built
                        .file
                        .years
                        .iter()
                        .copied()
                        .filter(|y| held.contains(y))
                        .collect();
                    if spec_column.years == built.file.years {
                        spec_column.years.clear();
                    }
                }
                spec_column.lopnr = column.lopnr;
                if manual {
                    built.manual.push(column.name.clone());
                }
                built.push_with(spec_column, &refs, meta);
            }
            files.push(built);
        }
        files
    }

    /// A standard file's code filter: the union of its sources' filters, as the order
    /// file takes it (`manifest::CodeFilter::union`), each on the one column placing the
    /// filtered binding here. Refused as the materializer refuses it
    /// (`filter_column_missing`, `filter_column_split`, `filter_column_mixed`).
    fn code_filter(
        &self,
        file: &str,
        columns: &[NamedRefs<'_>],
        refusals: &mut Vec<Refusal>,
    ) -> Option<manifest::CodeFilter> {
        let sources: BTreeSet<&str> = columns
            .iter()
            .flat_map(|(_, refs)| refs)
            .filter(|r| r.binding.is_some())
            .map(|r| r.source)
            .collect();
        let mut own: Vec<Option<manifest::CodeFilter>> = Vec::new();
        let mut blocked = false;
        for source in sources {
            let Some((b, binding)) = self
                .project
                .sources
                .iter()
                .find(|s| s.name() == source)
                .and_then(Source::catalog)
                .and_then(|s| s.catalog_bindings().find(|(_, c)| c.filter.is_some()))
            else {
                own.push(None);
                continue;
            };
            let placing: Vec<&NamedRefs<'_>> = columns
                .iter()
                .filter(|(_, refs)| {
                    refs.iter()
                        .any(|r| r.source == source && r.binding == Some(b))
                })
                .collect();
            let (code, message) = match placing.as_slice() {
                [(name, refs)]
                    if refs.iter().all(|r| {
                        r.binding.is_none()
                            || refs.iter().any(|p| {
                                p.source == source
                                    && p.binding == Some(b)
                                    && p.variable == r.variable
                            })
                    }) =>
                {
                    let f = binding.filter.as_ref().expect("a filtered binding");
                    own.push(Some(manifest::CodeFilter::new(
                        name,
                        f.codes.iter().map(String::as_str),
                        f.prefixes.iter().map(String::as_str),
                    )));
                    continue;
                }
                [_] => (
                    "filter_column_mixed",
                    "the filtered variable's column holds another variable in some rows of \
                     this file: remove the filter or order the other variable separately",
                ),
                [] => (
                    "filter_column_missing",
                    "this file does not hold the filtered variable: narrow the period to \
                     the years that hold it",
                ),
                _ => (
                    "filter_column_split",
                    "this file holds the filtered variable in more than one column: narrow \
                     the period to the years one column covers",
                ),
            };
            refusals.push(Refusal::new(
                code,
                format!("{file}: /sources/{source}/bindings/{b}/filter"),
                message,
            ));
            blocked = true;
        }
        if blocked {
            return None;
        }
        manifest::CodeFilter::union(own.iter().map(Option::as_ref))
    }

    /// The years a held placement holds, from its segment rows; empty when the saved
    /// answers have none (no mask).
    fn held_years(&self, file: &str, column: &str) -> Vec<i32> {
        let mut held = BTreeSet::new();
        for segment in &self.answers.segments {
            if segment.file.as_deref() == Some(file) && segment.column.as_deref() == Some(column) {
                held.extend(
                    years(&segment.period, false)
                        .ok()
                        .flatten()
                        .unwrap_or_default(),
                );
            }
        }
        held.into_iter().collect()
    }

    /// One physical column from all its references (DESIGN.md, "Invariants", 2).
    #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
    fn resolve(
        &self,
        file: &str,
        name: &str,
        refs: &[Column<'_>],
        storage: Option<&Storage>,
        lopnr: bool,
        delivery_column: bool,
        refusals: &mut Vec<Refusal>,
        warnings: &mut Vec<Warning>,
    ) -> Option<(SpecColumn, BuiltColumnMeta)> {
        let at = format!("{file}/{name}");
        // None for an SCB löpnummer, whose `storage` the caller made bigint.
        let overrides = if lopnr {
            Vec::new()
        } else {
            self.binding_types(refs)
        };
        if overrides.len() > 1 {
            refusals.push(Refusal::new(
                "column_types_disagree",
                at,
                "the variables delivered in this column have different `type`s in \
                 project_data.json: give them the same",
            ));
            return None;
        }
        let stored_types = if delivery_column {
            Vec::new()
        } else {
            self.binding_stored_types(refs)
        };
        if stored_types.len() > 1 {
            refusals.push(Refusal::new(
                "column_types_disagree",
                at,
                "the variables delivered in this column have different `stored.type`s in \
                 project_data.json: give them the same",
            ));
            return None;
        }
        let stored_storage = stored_types.first().map(|st| st.to_storage());
        let effective_storage = storage.or(stored_storage.as_ref());
        let mut segments: Vec<&Segment> = Vec::new();
        for r in refs {
            let found = self.segments(r);
            if found.is_empty() {
                refusals.push(Refusal::new(
                    "segment_missing",
                    format!("{}/{}/{}", r.source, r.table, r.name),
                    format!(
                        "save the segments answer for {} with variable={} into segments/, \
                         or for a variable of another register its own answer \
                         (segments/{})",
                        r.table, r.variable, r.variable
                    ),
                ));
                return None;
            }
            segments.extend(found);
        }
        segments.sort_by_key(|s| s.period.days((i64::MIN, i64::MAX)));
        let primary = segments[0];
        // The catalog's type decides only without an override or storage; then
        // every segment's must resolve, and to the same type.
        let resolved = segments
            .iter()
            .map(|s| {
                resolve_type(
                    overrides.first().copied(),
                    effective_storage,
                    s.dtype.as_deref(),
                )
            })
            .try_fold(None, |seen: Option<(ColumnType, bool)>, r| {
                let r = r?;
                match seen {
                    Some(seen) if seen != r => Err("column_types_disagree"),
                    _ => Ok(Some(r)),
                }
            });
        let (dtype, held) = match resolved {
            Ok(resolved) => resolved.expect("a segment per reference"),
            Err(code) if self.allow_unsupported_types && code != "column_types_disagree" => {
                // Structure-only for unsupported or unknown catalog types when describing.
                let fallback = overrides
                    .first()
                    .copied()
                    .or_else(|| primary.dtype.as_deref().and_then(ColumnType::parse))
                    .unwrap_or(ColumnType::Text);
                (fallback, false)
            }
            Err(code) => {
                refusals.push(Refusal::new(
                    code,
                    at,
                    "state the column's type with the binding's `type` in project_data.json; \
                     mocks generate integer, decimal, text, date, datetime, boolean and \
                     identifier columns",
                ));
                return None;
            }
        };
        let mut codes: Vec<Code> = Vec::new();
        let mut seen = BTreeSet::new();
        // A value set on a `coded = no` segment names what some values stand for (a
        // weight's), so the column is classified by its type there.
        let hashes: BTreeSet<(&str, bool)> = segments
            .iter()
            .filter(|s| s.coded.as_deref() != Some("no"))
            .filter_map(|s| {
                Some((
                    s.value_set.as_ref()?.hash.as_str(),
                    s.code_spelling.is_some(),
                ))
            })
            .collect();
        let has_value_set = !hashes.is_empty();
        for (hash, stated) in hashes {
            let Some(set) = self.answers.values.get(hash) else {
                refusals.push(Refusal::new(
                    "values_missing",
                    at,
                    format!(
                        "save every page of the values answer for value_set={hash} into values/"
                    ),
                ));
                return None;
            };
            for code in set {
                let mut code = code.clone();
                // The mock writes a code as the delivery does.
                if stated {
                    code.code.retain(|c| c != '.');
                }
                if seen.insert(code.code.clone()) {
                    codes.push(code);
                }
            }
        }
        let stata_name = (self.format == ExtractFormat::Dta && !delivery_column)
            .then(|| manifest::stata_name(name))
            .flatten();
        // A binding's `stored.type` records the delivered physical storage, even when a
        // semantic `type` override is also present.
        let column_storage = if stored_storage.is_some() {
            stored_storage
        } else {
            held.then(|| storage.cloned()).flatten()
        };
        let any_identifier_flag = segments.iter().any(|s| s.identifier == Some(true));
        let any_identifier_type = segments
            .iter()
            .any(|s| s.dtype.as_deref() == Some("identifier"))
            || overrides.contains(&ColumnType::Identifier)
            || dtype == ColumnType::Identifier;
        let seg_types: Option<Vec<ColumnType>> = segments
            .iter()
            .map(|s| s.dtype.as_deref().and_then(ColumnType::parse))
            .collect();
        let (catalog_type_class, semantic_integer) = match seg_types {
            Some(ref types) if !types.is_empty() => {
                if types.iter().all(|&t| t == ColumnType::Integer) {
                    (Some(CatalogSemanticClass::Number), true)
                } else if types
                    .iter()
                    .all(|&t| matches!(t, ColumnType::Integer | ColumnType::Decimal))
                {
                    (Some(CatalogSemanticClass::Number), false)
                } else if types
                    .iter()
                    .all(|&t| matches!(t, ColumnType::Date | ColumnType::Datetime))
                {
                    (Some(CatalogSemanticClass::Date), false)
                } else {
                    (None, false)
                }
            }
            _ => (None, false),
        };
        // A reference without a binding is a source that needs the column as a key. In
        // the order file's layout another source sharing the file can order that column
        // as a value: a catalog date may then be described (a period column two tables
        // share), and anything else stays protected.
        let unbound_key = refs.iter().any(|r| r.binding.is_none())
            && !(delivery_column && catalog_type_class == Some(CatalogSemanticClass::Date));
        let links: BTreeSet<String> = segments
            .iter()
            .filter_map(|s| s.classification.clone())
            .collect();
        let says_coded =
            !links.is_empty() || segments.iter().any(|s| s.coded.as_deref() == Some("yes"));
        let mut meta = BuiltColumnMeta {
            has_codes: has_value_set,
            coded: says_coded.then_some(links),
            undotted: segments.iter().all(|s| s.code_spelling.is_some()),
            protected: any_identifier_flag || any_identifier_type || lopnr || unbound_key,
            identifier: any_identifier_flag || any_identifier_type || lopnr,
            catalog_type_class,
            semantic_integer,
            ..BuiltColumnMeta::default()
        };
        let mut column = SpecColumn {
            name: name.to_owned(),
            label: stata_name.as_ref().map(|_| name.to_owned()),
            stata_name,
            dtype,
            storage: column_storage,
            length: primary.length,
            codes,
            attribute: None,
            key: None,
            key_attribute: None,
            map: BTreeMap::new(),
            encoding: None,
            special_values: Vec::new(),
            spell: Vec::new(),
            years: Vec::new(),
            identifier: any_identifier_flag,
            protected: false,
            lopnr,
            project_codes: false,
            null_rate: None,
            zero_rate: None,
            weights: None,
            quantiles: None,
            min: None,
            quantile_scale: None,
            packed: None,
        };
        self.date_facts(
            &mut column,
            &mut meta,
            refs,
            &segments,
            &at,
            delivery_column,
            refusals,
            warnings,
        );
        Some((column, meta))
    }

    /// A column's date facts (crates/reg-mock/DESIGN.md, "Dates"): the encoding the
    /// project states (`stored.date_encoding`), else the one the catalog's segments
    /// state and the storage holds, and the special values. A period column's encoding
    /// overrides both later.
    #[allow(clippy::too_many_arguments)]
    fn date_facts(
        &self,
        column: &mut SpecColumn,
        meta: &mut BuiltColumnMeta,
        refs: &[Column<'_>],
        segments: &[&Segment],
        at: &str,
        delivery_column: bool,
        refusals: &mut Vec<Refusal>,
        warnings: &mut Vec<Warning>,
    ) {
        let stored: Vec<&StoredColumn> =
            refs.iter().filter_map(|r| self.binding_stored(r)).collect();
        let stated: BTreeSet<Encoding> = stored.iter().filter_map(|s| s.date_encoding).collect();
        let lists: BTreeSet<BTreeSet<&str>> = stored
            .iter()
            .filter_map(|s| s.special_values.as_ref())
            .map(|values| values.iter().map(|v| v.code.as_str()).collect())
            .collect();
        if stated.len() > 1 || lists.len() > 1 {
            refusals.push(Refusal::new(
                "column_types_disagree",
                at,
                "the variables delivered in this column have different \
                 `stored.date_encoding` or `stored.special_values` in project_data.json: \
                 give them the same",
            ));
            return;
        }
        if let Some(list) = lists.first() {
            meta.stated_special = true;
            column.special_values = list.iter().map(|&c| c.to_owned()).collect();
        } else {
            let listed: BTreeSet<&str> = segments
                .iter()
                .flat_map(|s| &s.special_values)
                .map(|v| v.code.as_str())
                .collect();
            column.special_values = listed.into_iter().map(str::to_owned).collect();
        }
        let catalog: BTreeSet<Encoding> = segments.iter().filter_map(|s| s.date_encoding).collect();
        meta.catalog_encoding = !catalog.is_empty();
        if stated.is_empty() && (catalog.is_empty() || !column.codes.is_empty() || meta.identifier)
        {
            return;
        }
        let Ok(kind) = Kind::of(column, self.format) else {
            return;
        };
        // Without a stated storage the catalog's width is the delivery's: the widest of
        // the segments', since a later year may write a longer date.
        if column.storage.is_none() {
            column.length = segments
                .iter()
                .try_fold(0, |widest, s| s.length.map(|l| l.max(widest)));
        }
        if let Some(&encoding) = stated.first() {
            meta.stated_encoding = true;
            if dates::encoding_holds(column, self.format, encoding) {
                column.encoding = Some(encoding);
            } else {
                refusals.push(Refusal::new(
                    "date_encoding_incompatible",
                    at,
                    format!(
                        "stored.date_encoding `{}` cannot be written to this column: a \
                         native date states none, and the storage must hold the value. Fix \
                         stored.date_encoding or state stored.type",
                        encoding.as_str()
                    ),
                ));
            }
        } else if !dates::native(kind) {
            // Segments that state different encodings state none for this column: which
            // one the storage holds says nothing about the delivery.
            let only = catalog.first().copied().filter(|_| catalog.len() == 1);
            if let Some(encoding) = only.filter(|&e| dates::encoding_holds(column, self.format, e))
            {
                column.encoding = Some(encoding);
            } else {
                let names: Vec<&str> = catalog.iter().map(|e| e.as_str()).collect();
                // `stored` is refused on a steward's catalog source.
                let advice = if delivery_column {
                    ""
                } else {
                    "; state the binding's stored.date_encoding (and stored.type) if the \
                     delivery writes one"
                };
                warnings.push(Warning {
                    code: "date_encoding_unused",
                    at: at.to_owned(),
                    message: format!(
                        "the catalog's date encoding ({}) is not used: the column's storage \
                         cannot hold it, or the years it covers differ. It is not drawn or \
                         described as a date{advice}",
                        names.join(", ")
                    ),
                });
            }
        }
    }

    /// The project's distinct `stored.type` values for the variables a column delivers.
    fn binding_stored_types(&self, refs: &[Column<'_>]) -> Vec<StoredType> {
        distinct(
            refs.iter()
                .filter_map(|r| self.binding_stored(r)?.column_type),
        )
    }

    /// The project's `stored` facts for the reference's binding, or for an unbound row
    /// key its source's binding of that variable.
    fn binding_stored(&self, r: &Column<'_>) -> Option<&'a StoredColumn> {
        let sources = &self.project.sources;
        let s = sources.iter().position(|s| s.name() == r.source)?;
        if let Some(b) = r.binding {
            return self.project.catalog_binding(s, b)?.stored.as_ref();
        }
        sources[s]
            .catalog()?
            .catalog_bindings()
            .filter(|(_, b)| b.variable == r.variable)
            .find_map(|(_, b)| b.stored.as_ref())
    }

    /// The project's distinct types for the variables a column delivers.
    fn binding_types(&self, refs: &[Column<'_>]) -> Vec<ColumnType> {
        distinct(refs.iter().filter_map(|r| self.binding_type(r)))
    }

    /// The project's `type` for the reference's variable: its own binding's, or for a
    /// reference without one (a row key, a carried copy) its source's binding of that
    /// variable, else any source's.
    fn binding_type(&self, r: &Column<'_>) -> Option<ColumnType> {
        let sources = &self.project.sources;
        let s = sources.iter().position(|s| s.name() == r.source);
        if let Some(b) = r.binding {
            return self.project.catalog_binding(s?, b)?.column_type;
        }
        let of = |source: &Source| {
            source
                .catalog()?
                .catalog_bindings()
                .filter(|(_, b)| b.variable == r.variable)
                .find_map(|(_, b)| b.column_type)
        };
        s.and_then(|s| of(&sources[s]))
            .or_else(|| sources.iter().find_map(of))
    }

    /// Columns entered by hand (crates/reg-mock/DESIGN.md, "Manual items"): in the
    /// standard layout a catalog source's join each of its files under their stated
    /// names (in the delivery layout the order file places them, [`Self::held_manual`]);
    /// a manual source gets files of its own, one per year of its period (one for
    /// `_default`), named after the source.
    pub(crate) fn manual_files(
        &self,
        layout: Layout,
        built: &mut Vec<Built>,
        refusals: &mut Vec<Refusal>,
    ) {
        for source in &self.project.sources {
            let name = source.name();
            match source {
                Source::Catalog(_) if layout == Layout::Delivery => {}
                Source::Catalog(catalog) => {
                    let manual: Vec<(usize, &ManualBinding)> = catalog
                        .bindings
                        .iter()
                        .enumerate()
                        .filter_map(|(idx, b)| match b {
                            Binding::Manual(m) => Some((idx, m)),
                            Binding::Catalog(_) => None,
                        })
                        .collect();
                    if manual.is_empty() {
                        continue;
                    }
                    for file in built
                        .iter_mut()
                        .filter(|f| f.column_sources.iter().flatten().any(|s| s == name))
                    {
                        for &(idx, binding) in &manual {
                            self.push_manual(file, name, idx, binding, refusals);
                        }
                    }
                }
                Source::Manual(manual) => {
                    let years: Vec<Option<i32>> = match manual.period.items() {
                        Some(items) => {
                            // Per item: merged, two items can lose a year of one.
                            let years: BTreeSet<i32> = items
                                .iter()
                                .flat_map(|(first, last)| item_years(first, last))
                                .collect();
                            years.into_iter().map(Some).collect()
                        }
                        None => vec![None],
                    };
                    for year in years {
                        let file_name = match year {
                            Some(year) => format!("{name}_{year}"),
                            None => name.to_owned(),
                        };
                        let mut file = Built::new(file_name, year.into_iter().collect());
                        file.file.manual = true;
                        for (idx, binding) in manual.bindings.iter().enumerate() {
                            self.push_manual(&mut file, name, idx, binding, refusals);
                        }
                        built.push(file);
                    }
                }
            }
        }
    }

    /// One column entered by hand into `file`. A name the file already has is refused,
    /// unless it is the same column entered by hand for another source sharing the file.
    fn push_manual(
        &self,
        file: &mut Built,
        source: &str,
        binding_idx: usize,
        binding: &ManualBinding,
        refusals: &mut Vec<Refusal>,
    ) {
        let manual = &binding.manual;
        let at = format!("{}/{}", file.file.name, manual.column);
        let Some(column) = self.manual_spec(
            source,
            &manual.column,
            manual,
            binding.stored.as_ref(),
            refusals,
        ) else {
            return;
        };
        // A delivery's column names are case-insensitive (SQL Server), so `lopnr` meets `LopNr`.
        let key = reg_core::fold_identity(&column.name);
        let existing = file
            .file
            .columns
            .iter()
            .position(|c| reg_core::fold_identity(&c.name) == key);
        match existing {
            None => {
                if file.file.source.is_empty() {
                    source.clone_into(&mut file.file.source);
                }
                let meta = BuiltColumnMeta {
                    has_codes: !column.codes.is_empty(),
                    protected: column.identifier || column.dtype == ColumnType::Identifier,
                    identifier: column.identifier || column.dtype == ColumnType::Identifier,
                    catalog_type_class: None,
                    semantic_integer: column.dtype == ColumnType::Integer,
                    ..BuiltColumnMeta::default()
                };
                file.column_sources.push(vec![source.to_owned()]);
                file.column_refs
                    .push(vec![(source.to_owned(), Some(binding_idx))]);
                file.column_meta.push(meta);
                file.column_origins.push(Origin {
                    variables: BTreeMap::from([(source.to_owned(), BTreeSet::from([key]))]),
                    spellings: BTreeSet::new(),
                });
                file.manual.push(column.name.clone());
                file.file.columns.push(column);
            }
            Some(i) if file.manual.contains(&file.file.columns[i].name) => {
                if file.file.columns[i] == column {
                    if !file.column_sources[i].iter().any(|s| s == source) {
                        file.column_sources[i].push(source.to_owned());
                    }
                    file.column_origins[i]
                        .variables
                        .entry(source.to_owned())
                        .or_default()
                        .insert(key);
                    file.column_refs[i].push((source.to_owned(), Some(binding_idx)));
                } else {
                    refusals.push(Refusal::new(
                        "column_types_disagree",
                        at,
                        "the sources sharing this file enter this column by hand with \
                         different types or codes: give them the same",
                    ));
                }
            }
            Some(_) => refusals.push(Refusal::new(
                "column_name_collision",
                at,
                "a column entered by hand has the name of a column the catalog already \
                 delivers in this file: rename it, or bind the catalog variable instead",
            )),
        }
    }

    /// A `manual` column of the order file, under the file's name for it, so a pipeline
    /// reads the mock and the real extract alike: the project's column entered by hand at
    /// each reference's binding, which must all state it alike (`column_types_disagree`).
    /// A löpnummer is drawn as an id and written as `bigint`, as the runner writes it
    /// whatever the stated type.
    fn held_manual(
        &self,
        file: &str,
        column: &manifest::Column,
        bigint: &Storage,
        refusals: &mut Vec<Refusal>,
    ) -> Option<SpecColumn> {
        let at = format!("{file}/{}", column.name);
        let mut spec: Option<SpecColumn> = None;
        for r in &column.refs {
            // The reference's own binding: a column entered by hand at that index of a
            // catalog source on the reference's table, stated under the reference's
            // spelling, which folds to the file's name for it. Anything else is a saved
            // answer for another project or another column.
            let stated = self
                .project
                .sources
                .iter()
                .find(|s| s.name() == r.source)
                .and_then(Source::catalog)
                .filter(|source| source.table == r.table)
                .and_then(|source| match source.bindings.get(r.binding?)? {
                    Binding::Manual(m) => Some(&m.manual),
                    Binding::Catalog(_) => None,
                })
                .filter(|manual| {
                    manual.column == r.spelling
                        && reg_core::fold_identity(&manual.column)
                            == reg_core::fold_identity(&column.name)
                });
            let Some(manual) = stated else {
                refusals.push(Refusal::new(
                    "column_unplaced",
                    at,
                    "the order file has a column entered by hand that the project does not \
                     enter at that place: save the materialize answer again",
                ));
                return None;
            };
            // A löpnummer is drawn as an id: a stated code would be drawn for every row
            // and join rows that are not the same person or unit.
            if column.lopnr && manual.codes.as_ref().is_some_and(|c| !c.is_empty()) {
                refusals.push(Refusal::new(
                    "identifier_codes",
                    format!(
                        "/sources/{}/bindings/{}/manual/codes",
                        r.source,
                        r.binding.unwrap_or_default()
                    ),
                    format!(
                        "{} is a person or unit number in the steward's data: remove its \
                         codes from project_data.json and state its type as identifier",
                        column.name
                    ),
                ));
                return None;
            }
            let this = self.manual_spec(&r.source, &column.name, manual, None, refusals)?;
            match &spec {
                Some(first) if *first != this => {
                    refusals.push(Refusal::new(
                        "column_types_disagree",
                        at,
                        "the sources sharing this file enter this column by hand with \
                         different types or codes: give them the same",
                    ));
                    return None;
                }
                Some(_) => {}
                None => spec = Some(this),
            }
        }
        let mut spec = spec?;
        if column.lopnr {
            spec.dtype = ColumnType::Integer;
            spec.storage = Some(bigint.clone());
            spec.identifier = true;
        }
        Some(spec)
    }

    /// The mock column of a column entered by hand, under `name`: its stated type and
    /// codes.
    fn manual_spec(
        &self,
        source: &str,
        name: &str,
        manual: &ManualColumn,
        stored: Option<&ManualStored>,
        refusals: &mut Vec<Refusal>,
    ) -> Option<SpecColumn> {
        let (dtype, _) = match resolve_type(Some(manual.column_type), None, None) {
            Ok(resolved) => resolved,
            Err(_) if self.allow_unsupported_types => (manual.column_type, false),
            Err(code) => {
                refusals.push(Refusal::new(
                    code,
                    format!("/sources/{source}/{}", manual.column),
                    "mocks generate integer, decimal, text, date, datetime, boolean and \
                     identifier columns",
                ));
                return None;
            }
        };
        let codes: Vec<Code> = manual
            .codes
            .iter()
            .flatten()
            .map(|c| Code {
                code: c.code.clone(),
                label: c.label.clone(),
                sentinel: c.sentinel == Some(true),
            })
            .collect();
        let stata_name = (self.format == ExtractFormat::Dta)
            .then(|| manifest::stata_name(name))
            .flatten();
        let project_codes = !codes.is_empty();
        let mut column = SpecColumn {
            name: name.to_owned(),
            label: stata_name.as_ref().map(|_| name.to_owned()),
            stata_name,
            dtype,
            storage: stored.map(|s| s.column_type.to_storage()),
            length: None,
            codes,
            attribute: None,
            key: None,
            key_attribute: None,
            map: BTreeMap::new(),
            encoding: None,
            special_values: Vec::new(),
            spell: Vec::new(),
            years: Vec::new(),
            // No segment states it: the stated type does.
            identifier: dtype == ColumnType::Identifier,
            protected: false,
            lopnr: false,
            project_codes,
            null_rate: None,
            zero_rate: None,
            weights: None,
            quantiles: None,
            min: None,
            quantile_scale: None,
            packed: None,
        };
        // A native date's code list of missing values alone names its special values, so
        // the column stays a date rather than a coded one.
        if matches!(Kind::of(&column, self.format), Ok(kind) if dates::native(kind))
            && !column.codes.is_empty()
            && column.codes.iter().all(|c| c.sentinel)
            && let Some(days) = column
                .codes
                .iter()
                .map(|c| dates::calendar_digits(&c.code))
                .collect::<Option<BTreeSet<String>>>()
        {
            column.special_values = days.into_iter().collect();
            column.codes.clear();
            column.project_codes = false;
        }
        Some(column)
    }

    /// The reference's segments over its period, earliest first: the held placement's
    /// rows (delivery layout), else its table's, else for a reference without a binding
    /// any table's, since a row key can be another register's variable (a person id
    /// carried into a steward table) whose segments are its own table's.
    fn segments(&self, r: &Column<'_>) -> Vec<&Segment> {
        let open = (i64::MIN, i64::MAX);
        let periods: Vec<(i64, i64)> = if r.year_periods.is_empty() {
            vec![r.period.days(open)]
        } else {
            r.year_periods.iter().map(|p| p.days(open)).collect()
        };
        let overlapping = || {
            let periods = &periods;
            self.answers
                .segments
                .iter()
                .filter(|s| s.variable == r.variable)
                .filter(move |s| {
                    let (s_start, s_end) = s.period.days(open);
                    periods
                        .iter()
                        .any(|&(start, end)| s_start < end && start < s_end)
                })
        };
        // Release shadowing, as the order applies it (`reg_core::days::shadow`): a
        // release's column reads its own segments, never another release's, and a
        // releaseless one only on the column's days they do not cover, so a shadowed
        // releaseless form adds no type or codes.
        let wanted = days::merge(periods.clone());
        let table: Vec<&Segment> = overlapping().filter(|s| s.table == r.table).collect();
        let spans: Vec<(usize, days::Span, Option<&str>)> = table
            .iter()
            .enumerate()
            .flat_map(|(i, s)| {
                days::overlap(&[s.period.days(open)], &wanted)
                    .into_iter()
                    .map(move |span| (i, span, s.release.as_deref()))
            })
            .collect();
        let kept = days::shadow(
            &spans
                .iter()
                .map(|&(_, span, release)| (span, release))
                .collect::<Vec<_>>(),
            r.release,
        );
        let serving: BTreeSet<usize> = spans
            .iter()
            .zip(kept)
            .filter(|(_, keep)| !keep.is_empty())
            .map(|(&(i, _, _), _)| i)
            .collect();
        let in_table = || {
            table
                .iter()
                .enumerate()
                .filter(|(i, _)| serving.contains(i))
                .map(|(_, s)| *s)
        };
        let mut found: Vec<&Segment> = match r.placement {
            Some((file, name)) => in_table()
                .filter(|s| s.file.as_deref() == Some(file) && s.column.as_deref() == Some(name))
                .collect(),
            None => Vec::new(),
        };
        if found.is_empty() {
            found = in_table().collect();
        }
        if found.is_empty() && r.binding.is_none() {
            found = overlapping().collect();
        }
        found.sort_by_key(|s| s.period.days(open));
        found
    }
}

/// Join a standard file's groups where one variable is spelled in two cases
/// (`reg_core::fold_identity`): a delivery's column names are case-insensitive. Two
/// variables whose names differ only by case stay two columns, which `check_files`
/// refuses.
fn join_case_spellings(groups: &mut Vec<NamedRefs<'_>>) {
    let mut i = 0;
    while i < groups.len() {
        let folded = reg_core::fold_identity(groups[i].0);
        let joins = |(name, refs): &NamedRefs<'_>| {
            reg_core::fold_identity(name) == folded
                && refs
                    .iter()
                    .any(|r| groups[i].1.iter().any(|g| g.variable == r.variable))
        };
        // One at a time: a joined group can bring a variable that joins another.
        match (i + 1..groups.len()).find(|&j| joins(&groups[j])) {
            Some(j) => {
                let (_, refs) = groups.remove(j);
                groups[i].1.extend(refs);
            }
            None => i += 1,
        }
    }
}

/// The spelling of the reference that reaches latest into the file's year (the ordered
/// period in a timeless file), whatever order the references came in.
fn latest_spelling<'a>(refs: &[Column<'a>]) -> &'a str {
    refs.iter()
        .max_by_key(|r| {
            let period = r.year_periods.first().unwrap_or(r.period);
            let (start, end) = period.days((i64::MIN, i64::MAX));
            (end, start, r.name)
        })
        .expect("a group holds a reference")
        .name
}

/// The one-year period from the start of `year` to the start of the next ([`year_starts`]).
fn year_period(year: i32, school: bool) -> Period {
    let starts = year_starts(school);
    Period {
        start: Some(format!("{year:04}-{starts}")),
        end: Some(format!("{:04}-{starts}", year + 1)),
    }
}

/// `period` cut to `bounds`; ISO days compare as text.
fn within(period: Period, bounds: &Period) -> Period {
    let later = |a: Option<String>, b: &Option<String>| match (a, b) {
        (Some(a), Some(b)) => Some(if *b > a { b.clone() } else { a }),
        (a, b) => a.or_else(|| b.clone()),
    };
    let earlier = |a: Option<String>, b: &Option<String>| match (a, b) {
        (Some(a), Some(b)) => Some(if *b < a { b.clone() } else { a }),
        (a, b) => a.or_else(|| b.clone()),
    };
    Period {
        start: later(period.start, &bounds.start),
        end: earlier(period.end, &bounds.end),
    }
}

/// A delivered column the row filter reads: its start as the row's year, a spell table's
/// end as the year's last day, both drawn against a spell table's ranges so a mock spell
/// ends on or after its start and passes the runner's overlap filter.
fn period_attribute(file: &manifest::File, spec_column: &mut SpecColumn) {
    let Some(filter) = &file.row_filter else {
        return;
    };
    spec_column.attribute = if filter.column == spec_column.name {
        Some(Attribute::Year)
    } else if filter.end_column.as_ref() == Some(&spec_column.name) {
        Some(Attribute::YearEnd)
    } else {
        return;
    };
    spec_column.encoding = Some(filter.encoding);
    spec_column.spell = spell_ranges(filter);
}

/// A spell table's row filter ranges, none for any other filter.
fn spell_ranges(filter: &manifest::RowFilter) -> Vec<manifest::Range> {
    if filter.end_column.is_some() {
        filter.ranges.clone()
    } else {
        Vec::new()
    }
}

/// The runner's period column, typed by its storage; without a row filter its
/// encoding is unknown and the year is written whole. A storage type that is missing or
/// one mocks do not write is refused, as for any column.
fn year_column(
    column: &manifest::Column,
    filter: Option<&manifest::RowFilter>,
) -> Result<SpecColumn, &'static str> {
    let (dtype, _) = resolve_type(None, Some(&column.storage), None)?;
    Ok(SpecColumn {
        name: column.name.clone(),
        stata_name: column.stata_name.clone(),
        label: column.stata_name.as_ref().map(|_| column.name.clone()),
        dtype,
        storage: Some(column.storage.clone()),
        length: column.storage.length,
        codes: Vec::new(),
        attribute: Some(Attribute::Year),
        key: None,
        key_attribute: None,
        map: BTreeMap::new(),
        encoding: filter.map(|f| f.encoding),
        special_values: Vec::new(),
        spell: filter.map_or_else(Vec::new, spell_ranges),
        years: Vec::new(),
        identifier: false,
        protected: false,
        lopnr: false,
        project_codes: false,
        null_rate: Some(0.0),
        zero_rate: None,
        weights: None,
        quantiles: None,
        min: None,
        quantile_scale: None,
        packed: None,
    })
}

fn open_period(source: &str, variable: &str) -> Refusal {
    Refusal::new(
        "period_open",
        format!("{source}/{variable}"),
        "the order answer holds a period open at one end; order a bounded period",
    )
}

/// Semantic default statistics class from catalog types alone, independent of storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CatalogSemanticClass {
    Number,
    Date,
}

/// Catalog semantic and key-provenance metadata per physical column, for `describe`.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Default)]
pub(crate) struct BuiltColumnMeta {
    /// True when the column has a catalog value set or explicit project codes.
    pub(crate) has_codes: bool,
    /// True when any serving segment, binding override, manual type, or key provenance
    /// (`order.row_keys`, a manifest column's `row_key` or `carried` role, a reference
    /// without a binding unless the order file's column is a catalog date, `lopnr`) marks
    /// this column as a key or identifier.
    pub(crate) protected: bool,
    /// The part of `protected` that says identifier or löpnummer, whatever keys say.
    pub(crate) identifier: bool,
    /// Semantic default statistics class from catalog types alone; `None` for manual,
    /// unsourced, text, unknown or disagreeing catalog types.
    pub(crate) catalog_type_class: Option<CatalogSemanticClass>,
    /// Semantic integer scale (catalog `integer` across all serving segments, or manual
    /// `integer`), independent of physical storage.
    pub(crate) semantic_integer: bool,
    /// The project states the column's `stored.date_encoding`.
    pub(crate) stated_encoding: bool,
    /// The project states the column's `stored.special_values`.
    pub(crate) stated_special: bool,
    /// The classification versions a serving segment links, when the catalog says the
    /// column is coded (a link, or `coded = yes`); `None` when it does not.
    pub(crate) coded: Option<BTreeSet<String>>,
    /// A serving segment states a date encoding.
    pub(crate) catalog_encoding: bool,
    /// Every segment served in the column states it is written without dots
    /// (`code_spelling`).
    pub(crate) undotted: bool,
    /// A reference reads the column as part of its table's row key, or a steward's order
    /// file marks it as a key (it marks none a binding orders).
    pub(crate) row_key: bool,
}

/// What a column's references say it holds, beside its name in the file.
#[derive(Debug, Clone, Default)]
pub(crate) struct Origin {
    /// The variables each source has in it; a column entered by hand is its own.
    pub(crate) variables: BTreeMap<String, BTreeSet<String>>,
    /// The catalog's names for it.
    pub(crate) spellings: BTreeSet<String>,
}

/// Which column a name in the project or the rules means: the column written so, and
/// also one differing only in case that holds the same variables for that source, since a
/// variable's spelling can change between a delivery's years.
pub(crate) struct ColumnNames(BTreeMap<(String, String), Vec<Written>>);

/// One column as a file writes it, and the variables one source has in it.
type Written = (String, BTreeSet<String>);

impl ColumnNames {
    pub(crate) fn new(built: &[Built]) -> Self {
        let mut columns: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for b in built {
            for ((column, sources), origin) in b
                .file
                .columns
                .iter()
                .zip(&b.column_sources)
                .zip(&b.column_origins)
            {
                for source in sources {
                    columns
                        .entry((source.clone(), reg_core::fold_identity(&column.name)))
                        .or_default()
                        .push((
                            column.name.clone(),
                            origin.variables.get(source).cloned().unwrap_or_default(),
                        ));
                }
            }
        }
        Self(columns)
    }

    /// Whether `stated`, as `source` writes it, names the column `name`. A `stated` that
    /// no column is written as names those differing in case only if they all hold one
    /// and the same variable.
    pub(crate) fn is(&self, source: &str, stated: &str, name: &str, origin: &Origin) -> bool {
        if stated == name {
            return true;
        }
        let folded = reg_core::fold_identity(stated);
        if folded != reg_core::fold_identity(name) {
            return false;
        }
        let (Some(columns), Some(own)) = (
            self.0.get(&(source.to_owned(), folded)),
            origin.variables.get(source),
        ) else {
            return false;
        };
        let same = |(_, variables): &Written| variables == own;
        if columns.iter().any(|(written, _)| written == stated) {
            columns.iter().filter(|(w, _)| w == stated).any(same)
        } else {
            own.len() == 1 && columns.iter().all(same)
        }
    }

    /// The columns of one file that are `source`'s `unit_key`, `stated`: those it names,
    /// else, since the catalog renames a column between years, those holding the variable
    /// of the column so named in other files.
    pub(crate) fn unit_key(
        &self,
        source: &str,
        stated: &str,
        columns: &[SpecColumn],
        origins: &[Origin],
    ) -> Vec<usize> {
        let named: Vec<usize> = (0..columns.len())
            .filter(|&i| self.is(source, stated, &columns[i].name, &origins[i]))
            .collect();
        if !named.is_empty() {
            return named;
        }
        let Some(written) = self
            .0
            .get(&(source.to_owned(), reg_core::fold_identity(stated)))
        else {
            return named;
        };
        // As `is` reads a name: the columns written so, else every one differing only in
        // case, when they all hold one and the same variable.
        let exact = written.iter().any(|(w, _)| w == stated);
        let variables: BTreeSet<&String> = written
            .iter()
            .filter(|(w, _)| !exact || w == stated)
            .flat_map(|(_, variables)| variables)
            .collect();
        if !exact && variables.len() > 1 {
            return named;
        }
        (0..columns.len())
            .filter(|&i| {
                origins[i]
                    .variables
                    .get(source)
                    .is_some_and(|own| own.iter().any(|v| variables.contains(v)))
            })
            .collect()
    }

    /// `source`'s rules for a column: the entry under its name, else every entry naming
    /// it in another case.
    fn rules<'r>(
        &self,
        rules: &'r Rules,
        source: &str,
        name: &str,
        origin: &Origin,
    ) -> Vec<(&'r String, &'r ColumnRules)> {
        let Some(columns) = rules.sources.get(source).map(|s| &s.columns) else {
            return Vec::new();
        };
        if let Some(entry) = columns.get_key_value(name) {
            return vec![entry];
        }
        columns
            .iter()
            .filter(|(stated, _)| self.is(source, stated, name, origin))
            .collect()
    }
}

/// A file under construction, with each column's project source.
pub(crate) struct Built {
    pub(crate) file: SpecFile,
    /// Each column's sources: several where sources share a column.
    pub(crate) column_sources: Vec<Vec<String>>,
    /// Each column's `(source, binding_index)` references.
    pub(crate) column_refs: Vec<Vec<(String, Option<usize>)>>,
    /// Per-column semantic and key provenance metadata for `describe`.
    pub(crate) column_meta: Vec<BuiltColumnMeta>,
    pub(crate) column_origins: Vec<Origin>,
    /// The names of the columns entered by hand.
    pub(crate) manual: Vec<String>,
    /// True for files materialized from a steward's order manifest.
    pub(crate) runner_file: bool,
    /// True when the steward's manifest file already carries a `row_filter`.
    pub(crate) has_row_filter: bool,
}

impl Built {
    fn new(name: String, years: Vec<i32>) -> Self {
        Self {
            file: SpecFile {
                path: None,
                name,
                source: String::new(),
                unit: Unit::Person,
                population: Population::default(),
                rows_per_unit: 1.0,
                per_key: None,
                years,
                columns: Vec::new(),
                code_filter: None,
                text: None,
                manual: false,
            },
            column_sources: Vec::new(),
            column_refs: Vec::new(),
            column_meta: Vec::new(),
            column_origins: Vec::new(),
            manual: Vec::new(),
            runner_file: false,
            has_row_filter: false,
        }
    }

    /// A column with the sources of its references.
    fn push_with(&mut self, column: SpecColumn, refs: &[Column<'_>], mut meta: BuiltColumnMeta) {
        meta.row_key |= refs.iter().any(|r| r.binding.is_none());
        let mut sources: Vec<String> = Vec::new();
        let mut col_refs: Vec<(String, Option<usize>)> = Vec::with_capacity(refs.len());
        for r in refs {
            if !sources.iter().any(|s| s == r.source) {
                sources.push(r.source.to_owned());
            }
            col_refs.push((r.source.to_owned(), r.binding));
        }
        if let (true, Some(first)) = (self.file.source.is_empty(), sources.first()) {
            self.file.source.clone_from(first);
        }
        self.column_sources.push(sources);
        self.column_refs.push(col_refs);
        self.column_meta.push(meta);
        let mut variables: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for r in refs {
            variables
                .entry(r.source.to_owned())
                .or_default()
                .insert(reg_core::fold_identity(r.variable));
        }
        self.column_origins.push(Origin {
            variables,
            spellings: refs.iter().map(|r| r.spelling.to_owned()).collect(),
        });
        self.file.columns.push(column);
    }

    /// A column no source names (the period column): no rules reach it.
    fn push_unsourced(&mut self, column: SpecColumn) {
        self.column_sources.push(Vec::new());
        self.column_refs.push(Vec::new());
        self.column_meta.push(BuiltColumnMeta {
            row_key: true,
            ..BuiltColumnMeta::default()
        });
        self.column_origins.push(Origin::default());
        self.file.columns.push(column);
    }
}

type RuleKey = (String, String);

/// Scan every matched `(source, column)` across all files before loading any lookup CSV,
/// so a conflict in a later yearly file (e.g. a column becoming an identifier or held
/// löpnummer) still refuses `codes_from` and suppresses loading in every file, with each
/// refusal reported once independently of rule-usage tracking. Returns the loaded lookup
/// codes for every unblocked `(source, column)` rule that specifies `codes_from`.
#[allow(clippy::too_many_lines)]
fn resolve_code_rules(
    built: &[Built],
    project: &ProjectData,
    rules: &Rules,
    rules_dir: &Path,
    cache: &mut CodesCache,
    refusals: &mut Vec<Refusal>,
) -> BTreeMap<RuleKey, Vec<Code>> {
    let mut both = BTreeSet::new();
    let mut manual_inline = BTreeSet::new();
    let mut manual_lookup = BTreeSet::new();
    let mut identifier = BTreeSet::new();
    let mut key_attr_codes = BTreeSet::new();
    let mut lookups: BTreeMap<RuleKey, &CodesFrom> = BTreeMap::new();
    let unit_keys: BTreeMap<&str, &str> = project
        .sources
        .iter()
        .filter_map(|s| Some((s.name(), s.unit_key()?)))
        .collect();
    let names = ColumnNames::new(built);
    for file in built {
        let unit_key_columns: BTreeMap<&str, Vec<usize>> = unit_keys
            .iter()
            .map(|(&source, &key)| {
                let found = names.unit_key(source, key, &file.file.columns, &file.column_origins);
                (source, found)
            })
            .collect();
        for (i, ((column, sources), origin)) in file
            .file
            .columns
            .iter()
            .zip(&file.column_sources)
            .zip(&file.column_origins)
            .enumerate()
        {
            let entered = file.manual.contains(&column.name);
            let column_is_id = column.is_id();
            let stated = sources.iter().flat_map(|source| {
                names
                    .rules(rules, source, &column.name, origin)
                    .into_iter()
                    .map(move |(_, r)| (source, r))
            });
            for (source, column_rules) in stated {
                let key = (source.clone(), column.name.clone());
                if column_rules.codes.is_some() && column_rules.codes_from.is_some() {
                    both.insert(key.clone());
                }
                if entered && column_rules.codes.is_some() {
                    manual_inline.insert(key.clone());
                }
                if column.project_codes && column_rules.codes_from.is_some() {
                    manual_lookup.insert(key.clone());
                }
                let is_unit_key = unit_key_columns
                    .get(source.as_str())
                    .is_some_and(|found| found.contains(&i));
                let key_attr = is_unit_key
                    || column_rules.key.is_some()
                    || column_rules.attribute.is_some_and(Attribute::is_key);
                if (column_is_id || key_attr) && column_rules.codes_from.is_some()
                    || (column_rules.key.is_some() && column_rules.codes.is_some())
                {
                    identifier.insert(key.clone());
                }
                if column_rules.key_attribute.is_some()
                    && (column_rules.codes.is_some() || column_rules.codes_from.is_some())
                {
                    key_attr_codes.insert(key.clone());
                }
                if let Some(from) = &column_rules.codes_from {
                    lookups.entry(key).or_insert(from);
                }
            }
        }
    }
    let at = |(source, name): &RuleKey| format!("/sources/{source}/columns/{name}");
    for key in &both {
        refusals.push(Refusal::new(
            "codes_both",
            at(key),
            "state either `codes` or `codes_from` on a column, not both",
        ));
    }
    // A column entered by hand takes inline codes from the project only, and `codes_from`
    // only when the project states no codes for it, so each fact has one home.
    for key in manual_inline.union(&manual_lookup) {
        refusals.push(Refusal::new(
            "codes_in_project",
            at(key),
            if manual_inline.contains(key) {
                "this column is entered by hand: state its codes in \
                 project_data.json (manual.codes), not in the rules"
            } else {
                "this column is entered by hand and already states codes in \
                 project_data.json (manual.codes): remove manual.codes or \
                 drop codes_from"
            },
        ));
    }
    for key in &identifier {
        refusals.push(Refusal::new(
            "identifier_codes",
            at(key),
            "an identifier or key column takes no codes or codes_from: drawing ids \
             from a code list would make unrelated units share an id",
        ));
    }
    for key in &key_attr_codes {
        refusals.push(Refusal::new(
            "key_column_conflict",
            at(key),
            "a column referencing a key pool attribute takes its codes from the pool \
             definition: state `codes` or `codes_from` under \
             /keys/<pool>/attributes/<attribute>, not on the column",
        ));
    }
    let mut resolved = BTreeMap::new();
    for (key, from) in lookups {
        if both.contains(&key)
            || manual_lookup.contains(&key)
            || identifier.contains(&key)
            || key_attr_codes.contains(&key)
        {
            continue;
        }
        match load_codes_from(from, rules_dir, cache) {
            Ok(codes) => {
                resolved.insert(key, codes.clone());
            }
            Err((code, message)) => refusals.push(Refusal::new(code, at(&key), message.clone())),
        }
    }
    resolved
}

/// Compile-time findings passed from `compile_keys` into `check_files`.
#[derive(Default)]
struct KeyCheckContext {
    /// `(pool, attr)` pairs whose code loading was refused or suppressed before CSV read,
    /// so `check_keys` does not emit a duplicate `key_attribute_no_codes`.
    skip_empty_codes: BTreeSet<(String, String)>,
    /// `(file_idx, column_name)` manual columns declaring `manual.codes` that reference a
    /// pool `code` attribute declaring its own `codes` or `codes_from`.
    manual_pool_override: BTreeSet<(usize, String)>,
}

/// Expand `delivery.file` for a file: `{year}` is required in a yearly file's pattern and
/// refused in a timeless file's pattern, and no other `{…}` placeholder is allowed.
fn expand_file_pattern(pattern: &str, years: &[i32]) -> Result<String, &'static str> {
    match years {
        [] => {
            if pattern.contains("{year}") {
                return Err("a timeless source's delivery.file pattern must not contain `{year}`");
            }
            if pattern.contains(['{', '}']) {
                return Err("delivery.file supports only the `{year}` placeholder");
            }
            Ok(pattern.to_owned())
        }
        [year] => {
            if !pattern.contains("{year}") {
                return Err("a yearly source's delivery.file pattern must contain `{year}`");
            }
            let expanded = pattern.replace("{year}", &year.to_string());
            if expanded.contains(['{', '}']) {
                return Err("delivery.file supports only the `{year}` placeholder");
            }
            Ok(expanded)
        }
        _ => Err("a multi-year file cannot use a `{year}` delivery.file pattern"),
    }
}

/// `unit_missing`, the refusal of [`compile`] that the project file alone decides, for
/// `order --operation validate` to warn of. Empty for a file that fails the structural
/// check, which the catalog reports itself.
#[must_use]
pub fn unit_refusals(project: &Value) -> Vec<Refusal> {
    let mut refusals = Vec::new();
    if let Ok(project) = check_project(project) {
        resolve_source_units(&project, &mut refusals);
    }
    refusals
}

/// Resolve each source's `Unit` from `project_data.json`; omitting `source.unit` is
/// refused (`unit_missing`).
fn resolve_source_units(
    project: &ProjectData,
    refusals: &mut Vec<Refusal>,
) -> BTreeMap<String, Unit> {
    let mut resolved = BTreeMap::new();
    for source in &project.sources {
        let name = source.name();
        match source.unit() {
            Some(u) => {
                resolved.insert(name.to_owned(), u);
            }
            None => {
                refusals.push(Refusal::new(
                    "unit_missing",
                    format!("/sources/{name}/unit"),
                    "state the source's unit ('person' or 'firm') in project_data.json",
                ));
            }
        }
    }
    resolved
}

/// Apply `delivery` (`path`, `file`, `files`, `layout`) from `project_data.json` to a
/// non-runner file (standard layout or manual source).
pub(crate) fn apply_file_delivery(
    file: &mut SpecFile,
    orig_name: &str,
    project_sources: &[&Source],
    matched_delivery_files: &mut BTreeSet<(String, String)>,
    refusals: &mut Vec<Refusal>,
) {
    let Some(&first) = project_sources.first() else {
        return;
    };
    let path = first.delivery().and_then(|d| d.path.as_deref());
    if project_sources
        .iter()
        .skip(1)
        .any(|s| s.delivery().and_then(|d| d.path.as_deref()) != path)
    {
        refusals.push(Refusal::new(
            "delivery_disagrees",
            orig_name.to_owned(),
            "the sources this file delivers state different delivery.path values: state the \
             same for each",
        ));
    }
    file.path = path.map(str::to_owned);

    let layout = first
        .delivery()
        .and_then(|d| d.layout.as_ref())
        .map(reg_core::project::DeliveryLayout::resolve);
    if project_sources.iter().skip(1).any(|s| {
        s.delivery()
            .and_then(|d| d.layout.as_ref())
            .map(reg_core::project::DeliveryLayout::resolve)
            != layout
    }) {
        refusals.push(Refusal::new(
            "layout_disagrees",
            orig_name.to_owned(),
            "the sources this file delivers state different delivery.layout values: state the \
             same for each",
        ));
    }
    if let Some(layout) = layout {
        file.text = Some(layout);
        for column in &mut file.columns {
            column.stata_name = None;
            column.label = None;
        }
    }

    let year_key = match file.years.as_slice() {
        [y] => Some(y.to_string()),
        _ => None,
    };
    let mut resolved_names: Vec<String> = Vec::with_capacity(project_sources.len());
    let mut pattern_failed = false;
    for source in project_sources {
        let delivery = source.delivery();
        if let (Some(yk), Some(map)) = (&year_key, delivery.and_then(|d| d.files.as_ref()))
            && let Some(stem) = map.get(yk)
        {
            matched_delivery_files.insert((source.name().to_owned(), yk.clone()));
            resolved_names.push(stem.clone());
            continue;
        }
        if let Some(pattern) = delivery.and_then(|d| d.file.as_deref()) {
            match expand_file_pattern(pattern, &file.years) {
                Ok(expanded) => resolved_names.push(expanded),
                Err(message) => {
                    refusals.push(Refusal::new(
                        "delivery_file_pattern",
                        orig_name.to_owned(),
                        message,
                    ));
                    pattern_failed = true;
                }
            }
        } else {
            resolved_names.push(orig_name.to_owned());
        }
    }
    if !pattern_failed && let Some(first_name) = resolved_names.first() {
        if resolved_names.iter().skip(1).any(|n| n != first_name) {
            refusals.push(Refusal::new(
                "delivery_disagrees",
                orig_name.to_owned(),
                "the sources this file delivers state different delivered file names: state the \
                 same for each",
            ));
        }
        file.name.clone_from(first_name);
    }
}

/// Apply each source's `unit`, `unit_key`, `delivery` (`path`, `file`, `files`, `layout`,
/// `period`) from `project_data.json` and its mock choices (`population`, `rows_per_unit`,
/// `columns`) from `mock_rules.json`.
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
fn apply_rules(
    built: &mut [Built],
    project: &ProjectData,
    rules: &Rules,
    rules_dir: &Path,
    format: ExtractFormat,
    codes_cache: &mut CodesCache,
    classified: &Classified,
    refusals: &mut Vec<Refusal>,
    warnings: &mut Vec<Warning>,
) {
    let lookup_codes = resolve_code_rules(built, project, rules, rules_dir, codes_cache, refusals);
    let names = ColumnNames::new(built);
    let source_by_name: BTreeMap<&str, &Source> =
        project.sources.iter().map(|s| (s.name(), s)).collect();
    let units = resolve_source_units(project, refusals);
    let row_filtered_sources = row_filtered_sources(built);
    // Propagate key/identifier protection across every file of a source (matching
    // `describe`), so a row-key component or carried key without an `identifier` flag
    // stays protected in `compile` and in the saved spec.
    let mut protected_in_source: BTreeSet<(String, String)> = BTreeSet::new();
    for b in built.iter() {
        for ((col, srcs), meta) in b
            .file
            .columns
            .iter()
            .zip(&b.column_sources)
            .zip(&b.column_meta)
        {
            if meta.protected || col.is_id() {
                let folded = reg_core::fold_identity(&col.name);
                for src in srcs {
                    protected_in_source.insert((src.clone(), folded.clone()));
                }
            }
        }
    }
    let mut used = BTreeSet::new();
    let mut dotted_rules = BTreeSet::new();
    // (source, column) → the prefixes any of its files draws as written.
    let mut unlisted_prefixes: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
    let mut matched_unit_key: BTreeSet<String> = BTreeSet::new();
    let mut matched_delivery_files: BTreeSet<(String, String)> = BTreeSet::new();
    let mut matched_period_col: BTreeSet<String> = BTreeSet::new();
    let mut matched_period_end: BTreeSet<String> = BTreeSet::new();
    let mut runner_sources: BTreeSet<String> = BTreeSet::new();
    for Built {
        file,
        column_sources,
        column_refs,
        column_meta,
        column_origins,
        manual,
        runner_file,
        has_row_filter,
    } in built
    {
        let orig_name = file.name.clone();
        let sources: BTreeSet<&String> = column_sources.iter().flatten().collect();
        if *runner_file {
            for s in &sources {
                runner_sources.insert((*s).clone());
            }
        }
        let project_sources: Vec<&Source> = sources
            .iter()
            .filter_map(|s| source_by_name.get(s.as_str()).copied())
            .collect();
        let stated: Vec<(&str, &crate::rules::SourceRules)> = sources
            .iter()
            .filter_map(|s| Some((s.as_str(), rules.sources.get(*s)?)))
            .collect();
        if let Some(&(first_name, first)) = stated.first() {
            let key = |name: &str, r: &crate::rules::SourceRules| {
                (
                    units.get(name).copied(),
                    r.population.clone(),
                    r.rows_per_unit.per_key.clone(),
                    r.rows_per_unit.mean.to_bits(),
                )
            };
            let first_key = key(first_name, first);
            if stated
                .iter()
                .skip(1)
                .any(|&(name, other)| key(name, other) != first_key)
            {
                refusals.push(Refusal::new(
                    "file_sources_disagree",
                    orig_name.clone(),
                    "the sources this file delivers state different units, populations or \
                     rows_per_unit: state the same for each",
                ));
            }
            if let Some(unit) = units.get(first_name).copied() {
                file.unit = unit;
            }
            file.population = first.population.clone();
            file.rows_per_unit = first.rows_per_unit.mean;
            file.per_key.clone_from(&first.rows_per_unit.per_key);
        }
        if !*runner_file {
            apply_file_delivery(
                file,
                &orig_name,
                &project_sources,
                &mut matched_delivery_files,
                refusals,
            );
        }
        // Apply `source.unit_key` from `project_data.json`.
        if let Some(&first_src) = project_sources.first() {
            let unit_key = first_src.unit_key();
            if project_sources
                .iter()
                .skip(1)
                .any(|s| s.unit_key() != unit_key)
            {
                refusals.push(Refusal::new(
                    "file_sources_disagree",
                    orig_name.clone(),
                    "the sources this file delivers state different unit_key columns: state the \
                     same for each",
                ));
            }
            if let Some(key_col) = unit_key {
                let file_at = file.display_stem();
                let key_attr = match file.unit {
                    Unit::Person => Attribute::PersonKey,
                    Unit::Firm => Attribute::FirmKey,
                };
                let keyed: BTreeSet<usize> = project_sources
                    .iter()
                    .flat_map(|s| names.unit_key(s.name(), key_col, &file.columns, column_origins))
                    .collect();
                for (i, column) in file.columns.iter_mut().enumerate() {
                    if keyed.contains(&i) {
                        if let Some(existing) = column.attribute
                            && existing != key_attr
                        {
                            refusals.push(Refusal::new(
                                "key_column_conflict",
                                format!("{file_at}/{}", column.name),
                                "unit_key column also has another attribute (such as \
                                 delivery.period)",
                            ));
                        } else {
                            column.attribute = Some(key_attr);
                        }
                        for s in &project_sources {
                            matched_unit_key.insert(s.name().to_owned());
                        }
                    }
                }
            }
        }
        let file_at = file.display_stem();
        let file_format = file.effective_format(format);
        for ((((column, sources), refs), meta), origin) in file
            .columns
            .iter_mut()
            .zip(column_sources.iter())
            .zip(column_refs.iter())
            .zip(column_meta.iter())
            .zip(column_origins.iter())
        {
            let folded_name = reg_core::fold_identity(&column.name);
            let col_protected = meta.protected
                || sources
                    .iter()
                    .any(|s| protected_in_source.contains(&(s.clone(), folded_name.clone())));
            if col_protected
                && !column.identifier
                && column.dtype != ColumnType::Identifier
                && !column.lopnr
            {
                column.protected = true;
            }
            let entered = manual.contains(&column.name);
            let mut loaded_codes: Option<&Vec<Code>> = None;
            let stated: Vec<(&str, &ColumnRules)> = sources
                .iter()
                .flat_map(|source| {
                    let found = names.rules(rules, source, &column.name, origin);
                    if !found.is_empty() && loaded_codes.is_none() {
                        loaded_codes = lookup_codes.get(&(source.clone(), column.name.clone()));
                    }
                    for (name, _) in &found {
                        used.insert((source.clone(), (*name).clone()));
                    }
                    found.into_iter().map(move |(_, r)| (source.as_str(), r))
                })
                .collect();
            let Some(&(first_source, column_rules)) = stated.first() else {
                continue;
            };
            if stated.iter().any(|(_, other)| *other != column_rules) {
                refusals.push(Refusal::new(
                    "column_rules_disagree",
                    format!("{file_at}/{}", column.name),
                    "the rules for this column differ (between the sources sharing it, or \
                     between names differing only in case): state the same for each",
                ));
            }
            if let Some(rule_attr) = column_rules.attribute {
                if let Some(existing) = column.attribute
                    && existing != rule_attr
                {
                    refusals.push(Refusal::new(
                        "key_column_conflict",
                        format!("/sources/{first_source}/columns/{}", column.name),
                        "column attribute in mock_rules.json conflicts with the attribute set \
                         by project_data.json (unit_key or delivery.period) or the order file",
                    ));
                } else {
                    column.attribute = Some(rule_attr);
                }
            }
            if column_rules.key.is_some() {
                column.key.clone_from(&column_rules.key);
            }
            if column_rules.key_attribute.is_some() {
                column.key_attribute.clone_from(&column_rules.key_attribute);
            }
            column.map.clone_from(&column_rules.map);
            column.null_rate = column_rules.null_rate;
            column.zero_rate = column_rules.zero_rate;
            column.weights.clone_from(&column_rules.weights);
            column.quantiles = column_rules.quantiles;
            if column_rules.quantiles.is_some() {
                resolve_column_quantiles(
                    project,
                    column,
                    refs,
                    meta,
                    file_format,
                    &file_at,
                    refusals,
                );
            }
            // Not beside refused quantiles, which would add a second refusal for `min`.
            column.min = column_rules
                .min
                .filter(|_| column.quantiles.is_some() || column_rules.quantiles.is_none());
            let stated_codes = if !entered
                && column_rules.key.is_none()
                && column_rules.key_attribute.is_none()
                && column_rules.codes_from.is_none()
                && let Some(codes) = &column_rules.codes
            {
                Some(codes)
            } else {
                loaded_codes
            };
            if let Some(codes) = stated_codes {
                if meta.undotted
                    && let Some(code) = codes.iter().find(|c| c.code.contains('.'))
                    && dotted_rules.insert((first_source.to_owned(), column.name.clone()))
                {
                    refusals.push(codes_dotted(
                        first_source,
                        &column.name,
                        &code.code,
                        "the rules' `codes` or `codes_from`",
                    ));
                }
                column.codes.clone_from(codes);
            }
        }
        // Apply `delivery.period` on unfiltered files after column rules so a compatible
        // key-pool date attribute stays the sole draw (validating encoding and endpoint
        // order against it) and Year/YearEnd is used only when no pool supplies the date.
        if !*has_row_filter {
            apply_unfiltered_period(
                file,
                column_meta,
                column_origins,
                &names,
                &orig_name,
                &project_sources,
                &row_filtered_sources,
                &rules.keys,
                &mut matched_period_col,
                &mut matched_period_end,
                refusals,
            );
        }
        let file_format = file.effective_format(format);
        if let Some(filter) = &file.code_filter
            && let Some(i) = file.columns.iter().position(|c| c.name == filter.column)
        {
            let column = &mut file.columns[i];
            let unlisted = admit(column, &column_meta[i], filter, file_format, classified);
            if !unlisted.is_empty() {
                for source in &column_sources[i] {
                    unlisted_prefixes
                        .entry((source.clone(), column.name.clone()))
                        .or_default()
                        .extend(unlisted.iter().cloned());
                }
            }
        }
        let file_at = file.display_stem();
        for (column, meta) in file.columns.iter_mut().zip(column_meta.iter()) {
            let at = format!("{file_at}/{}", column.name);
            // Text holds a code that spells an empty cell as written; no other type can.
            if Kind::of(column, file_format).is_ok_and(|kind| kind != Kind::Text) {
                for code in &mut column.codes {
                    code.sentinel |= spells_empty_cell(&code.code);
                }
            }
            if let Err(refusal) =
                dates::settle_special_values(column, file_format, meta.stated_special, &at)
            {
                refusals.push(refusal);
            }
            // A row key tells rows apart, so the spec's missing rate leaves it alone. A
            // date's special values are values, drawn on its missing draws, and stay.
            if meta.row_key
                && column.null_rate.is_none()
                && column.special_values.is_empty()
                && !never_missing_by_default(column)
            {
                column.null_rate = Some(0.0);
            }
        }
    }
    for ((source, column), prefixes) in &unlisted_prefixes {
        warnings.push(prefix_warning(source, column, prefixes));
    }
    for source in &project.sources {
        check_matched_source(
            source,
            &runner_sources,
            &row_filtered_sources,
            &matched_unit_key,
            &matched_delivery_files,
            &matched_period_col,
            &matched_period_end,
            refusals,
        );
    }
    for (source, source_rules) in &rules.sources {
        for name in source_rules.columns.keys() {
            if !used.contains(&(source.clone(), name.clone())) {
                refusals.push(Refusal::new(
                    "rules_column_unknown",
                    format!("/sources/{source}/columns/{name}"),
                    "no file of this source has a column of this name",
                ));
            }
        }
    }
}

/// Refuse the `unit_key` and `delivery` facts of `source` that no emitted file matched.
#[allow(clippy::too_many_arguments)]
pub(crate) fn check_matched_source(
    source: &Source,
    runner_sources: &BTreeSet<String>,
    row_filtered_sources: &BTreeSet<String>,
    matched_unit_key: &BTreeSet<String>,
    matched_delivery_files: &BTreeSet<(String, String)>,
    matched_period_col: &BTreeSet<String>,
    matched_period_end: &BTreeSet<String>,
    refusals: &mut Vec<Refusal>,
) {
    let name = source.name();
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

type CodesCache = BTreeMap<CodesFrom, Result<Vec<Code>, (&'static str, String)>>;

fn load_codes_from<'a>(
    from: &CodesFrom,
    rules_dir: &Path,
    cache: &'a mut CodesCache,
) -> &'a Result<Vec<Code>, (&'static str, String)> {
    cache
        .entry(from.clone())
        .or_insert_with(|| read_codes_csv(from, rules_dir))
}

fn is_outside_path(file: &str) -> bool {
    let bytes = file.as_bytes();
    let drive = bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':';
    if file.starts_with(['/', '\\']) || drive || Path::new(file).is_absolute() {
        return true;
    }
    if file.split(['/', '\\']).any(|part| part == "..") {
        return true;
    }
    Path::new(file).components().any(|c| {
        matches!(
            c,
            Component::ParentDir | Component::RootDir | Component::Prefix(_)
        )
    })
}

/// Resolve a `codes_from.file` path relative to `rules_dir`, refusing any path outside
/// `rules_dir` (absolute paths, `..`, or symlink escapes), and read its bytes.
fn read_codes_file(file: &str, rules_dir: &Path) -> Result<Vec<u8>, (&'static str, String)> {
    if is_outside_path(file) {
        return Err((
            "codes_file_outside",
            format!(
                "lookup file {file:?} must be a relative path inside the rules folder (no \
                 absolute path or `..`)"
            ),
        ));
    }
    let rel = Path::new(file);
    if !rel.components().any(|c| matches!(c, Component::Normal(_))) {
        return Err((
            "codes_file_invalid",
            format!("lookup file {file:?} must name a CSV file"),
        ));
    }
    let joined = rules_dir.join(rel);
    let base = std::fs::canonicalize(rules_dir)
        .map_err(|e| ("io", format!("{}: {e}", rules_dir.display())))?;
    let canonical =
        std::fs::canonicalize(&joined).map_err(|e| ("io", format!("{}: {e}", joined.display())))?;
    if !canonical.starts_with(&base) {
        return Err((
            "codes_file_outside",
            format!("lookup file {file:?} resolves outside the rules folder"),
        ));
    }
    if !canonical.is_file() {
        return Err((
            "codes_file_invalid",
            format!("lookup file {file:?} is not a regular file"),
        ));
    }
    std::fs::read(&canonical).map_err(|e| ("io", format!("{}: {e}", joined.display())))
}

/// Whether `text` ends inside a quoted CSV field or has stray text after a closing
/// quote before the field separator, which `csv::Reader` silently absorbs.
fn has_unterminated_quote(text: &str) -> bool {
    enum State {
        Start,
        Unquoted,
        Quoted,
        AfterQuote,
    }
    let mut state = State::Start;
    for b in text.bytes() {
        state = match (state, b) {
            (State::Start | State::AfterQuote, b'"') => State::Quoted,
            (State::Start | State::Unquoted | State::AfterQuote, b',' | b'\n' | b'\r') => {
                State::Start
            }
            (State::Start | State::Unquoted, _) => State::Unquoted,
            (State::Quoted, b'"') => State::AfterQuote,
            (State::Quoted, _) => State::Quoted,
            (State::AfterQuote, _) => return true,
        };
    }
    matches!(state, State::Quoted)
}

fn find_csv_column(
    headers: &csv::StringRecord,
    name: &str,
    role: &str,
    file: &str,
) -> Result<usize, (&'static str, String)> {
    let mut matches = headers
        .iter()
        .enumerate()
        .filter(|(_, h)| *h == name)
        .map(|(i, _)| i);
    let Some(idx) = matches.next() else {
        return Err((
            "codes_file_invalid",
            format!("{role} column {name:?} not found in {file:?}"),
        ));
    };
    if matches.next().is_some() {
        return Err((
            "codes_file_invalid",
            format!("{role} column {name:?} appears more than once in {file:?}"),
        ));
    }
    Ok(idx)
}

/// Read codes in file order from a UTF-8 CSV lookup file relative to `rules_dir`,
/// confined inside `rules_dir`.
fn read_codes_csv(from: &CodesFrom, rules_dir: &Path) -> Result<Vec<Code>, (&'static str, String)> {
    let bytes = read_codes_file(&from.file, rules_dir)?;
    if from.column.is_empty() || from.label.as_deref() == Some("") {
        return Err((
            "codes_file_invalid",
            "codes_from column name must not be empty".to_owned(),
        ));
    }
    let text = std::str::from_utf8(&bytes).map_err(|e| {
        (
            "codes_file_invalid",
            format!("lookup file {:?} is not valid UTF-8: {e}", from.file),
        )
    })?;
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    if has_unterminated_quote(text) {
        return Err((
            "codes_file_invalid",
            format!("lookup file {:?} has malformed CSV quoting", from.file),
        ));
    }
    let mut reader = csv::Reader::from_reader(text.as_bytes());
    let headers = reader.headers().map_err(|e| {
        (
            "codes_file_invalid",
            format!(
                "lookup file {:?} has an unreadable CSV header: {e}",
                from.file
            ),
        )
    })?;
    let code_idx = find_csv_column(headers, &from.column, "code", &from.file)?;
    let label_idx = match &from.label {
        Some(name) => Some(find_csv_column(headers, name, "label", &from.file)?),
        None => None,
    };
    let mut codes = Vec::new();
    let mut seen = BTreeSet::new();
    for (i, record) in reader.records().enumerate() {
        let row = i + 2;
        let record = record.map_err(|e| {
            (
                "codes_file_invalid",
                format!("lookup file {:?} row {row}: {e}", from.file),
            )
        })?;
        let code = record.get(code_idx).unwrap_or("");
        if code.trim().is_empty() {
            return Err((
                "codes_file_invalid",
                format!("lookup file {:?} row {row} has a blank code", from.file),
            ));
        }
        if code.contains(['\n', '\r', '"']) {
            return Err((
                "codes_file_invalid",
                format!(
                    "lookup file {:?} row {row} has a code containing a line break or quote",
                    from.file
                ),
            ));
        }
        if !seen.insert(code.to_owned()) {
            return Err((
                "codes_file_invalid",
                format!(
                    "lookup file {:?} row {row} repeats code {code:?}",
                    from.file
                ),
            ));
        }
        let label = label_idx
            .and_then(|idx| record.get(idx))
            .filter(|s| !s.trim().is_empty())
            .map(str::to_owned);
        codes.push(Code {
            code: code.to_owned(),
            label,
            sentinel: false,
        });
    }
    if codes.is_empty() {
        return Err((
            "codes_file_invalid",
            format!("lookup file {:?} has no codes", from.file),
        ));
    }
    Ok(codes)
}

/// Compile `rules.keys` into [`Spec::keys`], blocking pool `codes_from` loads before
/// reading any CSV whenever an identifier/löpnummer column or a manual column with
/// project-declared codes references a pool-supplied code attribute, and gathering
/// catalog/project codes from referencing columns for `code` attributes that state
/// neither `codes` nor `codes_from`.
#[allow(clippy::too_many_lines)]
fn compile_keys(
    rules_keys: &BTreeMap<String, KeyPoolRules>,
    files: &[SpecFile],
    rules_dir: &Path,
    cache: &mut CodesCache,
    refusals: &mut Vec<Refusal>,
) -> (BTreeMap<String, SpecKeyPool>, KeyCheckContext) {
    let mut ctx = KeyCheckContext::default();
    let mut blocked_csv: BTreeSet<(String, String)> = BTreeSet::new();
    for (file_idx, file) in files.iter().enumerate() {
        for column in &file.columns {
            let Some((pool_name, attr_name)) = column
                .key_attribute
                .as_deref()
                .and_then(parse_key_attribute)
            else {
                continue;
            };
            let Some(PoolAttributeRules::Code { codes, codes_from }) = rules_keys
                .get(pool_name)
                .and_then(|p| p.attributes.get(attr_name))
            else {
                continue;
            };
            let is_id = column.is_id();
            let key = (pool_name.to_owned(), attr_name.to_owned());
            if is_id {
                blocked_csv.insert(key.clone());
                ctx.skip_empty_codes.insert(key.clone());
            }
            if column.project_codes && (codes.is_some() || codes_from.is_some()) {
                ctx.manual_pool_override
                    .insert((file_idx, column.name.clone()));
                if codes_from.is_some() {
                    blocked_csv.insert(key.clone());
                    ctx.skip_empty_codes.insert(key);
                }
            }
        }
    }
    let mut keys = BTreeMap::new();
    for (pool_name, pool_rules) in rules_keys {
        let mut attributes = BTreeMap::new();
        for (attr_name, attr_rules) in &pool_rules.attributes {
            let at = format!("/keys/{pool_name}/attributes/{attr_name}");
            let key = (pool_name.clone(), attr_name.clone());
            let compiled = match attr_rules {
                PoolAttributeRules::Date { after } => SpecPoolAttribute::Date {
                    after: after.clone(),
                },
                PoolAttributeRules::Code { codes, codes_from } => {
                    if codes.is_some() && codes_from.is_some() {
                        refusals.push(Refusal::new(
                            "codes_both",
                            at,
                            "state either `codes` or `codes_from` on a pool attribute, not both",
                        ));
                        ctx.skip_empty_codes.insert(key);
                        SpecPoolAttribute::Code { codes: Vec::new() }
                    } else if let Some(inline) = codes {
                        SpecPoolAttribute::Code {
                            codes: inline.clone(),
                        }
                    } else if let Some(from) = codes_from {
                        if blocked_csv.contains(&key) {
                            SpecPoolAttribute::Code { codes: Vec::new() }
                        } else {
                            match load_codes_from(from, rules_dir, cache) {
                                Ok(loaded) => SpecPoolAttribute::Code {
                                    codes: loaded.clone(),
                                },
                                Err((code, message)) => {
                                    refusals.push(Refusal::new(code, at, message.clone()));
                                    ctx.skip_empty_codes.insert(key);
                                    SpecPoolAttribute::Code { codes: Vec::new() }
                                }
                            }
                        }
                    } else {
                        let target = format!("{pool_name}.{attr_name}");
                        let mut collected = Vec::new();
                        let mut seen = BTreeSet::new();
                        for file in files {
                            for column in &file.columns {
                                if column.key_attribute.as_deref() == Some(target.as_str()) {
                                    for code in &column.codes {
                                        if seen.insert(code.code.clone()) {
                                            collected.push(code.clone());
                                        }
                                    }
                                }
                            }
                        }
                        SpecPoolAttribute::Code { codes: collected }
                    }
                }
            };
            attributes.insert(attr_name.clone(), compiled);
        }
        keys.insert(
            pool_name.clone(),
            SpecKeyPool {
                unit: pool_rules.unit,
                mean: pool_rules.mean,
                attributes,
            },
        );
    }
    (keys, ctx)
}

/// The refusal of the dotted `value` a rule would put into a column written without dots.
fn codes_dotted(source: &str, column: &str, value: &str, remedy: &str) -> Refusal {
    Refusal::new(
        "codes_dotted",
        format!("/sources/{source}/columns/{column}"),
        format!(
            "this column is written without dots: write {:?}, not {value:?}, in {remedy}",
            value.replace('.', "")
        ),
    )
}

/// A key pool's code attribute writes its values, through the column's `map`, into the
/// columns that reference it: none may hold a dot where the column is written without
/// dots.
fn check_undotted_pools(
    built: &[Built],
    keys: &BTreeMap<String, SpecKeyPool>,
    refusals: &mut Vec<Refusal>,
) {
    let mut refused = BTreeSet::new();
    for b in built {
        let columns = b.file.columns.iter().zip(&b.column_sources);
        for ((column, sources), meta) in columns.zip(&b.column_meta) {
            let Some(SpecPoolAttribute::Code { codes }) = column
                .key_attribute
                .as_deref()
                .and_then(parse_key_attribute)
                .and_then(|(pool, attribute)| keys.get(pool)?.attributes.get(attribute))
            else {
                continue;
            };
            let dotted = crate::spec::drawable_codes(codes)
                .map(|c| column.map.get(c).map_or(c, String::as_str))
                .find(|value| value.contains('.'));
            if meta.undotted
                && let Some(value) = dotted
                && let Some(source) = sources.first()
                && refused.insert((source, &column.name))
            {
                refusals.push(codes_dotted(
                    source,
                    &column.name,
                    value,
                    "the pool attribute's `codes` or `codes_from`, or in the column's `map`",
                ));
            }
        }
    }
}

/// Split `<pool>.<attribute>` into its pool and attribute names. Both must be non-empty
/// and contain no `.`.
pub(crate) fn parse_key_attribute(reference: &str) -> Option<(&str, &str)> {
    let (pool, attr) = reference.split_once('.')?;
    if pool.is_empty() || attr.is_empty() || attr.contains('.') {
        return None;
    }
    Some((pool, attr))
}

/// Topological draw order of a pool's attributes (respecting `Date { after }`), plus
/// `(attr_name, reason)` for every invalid edge (at its own attribute) and every real
/// cycle (reported once at the cycle's smallest attribute name). Each attribute has at
/// most one predecessor.
pub(crate) fn pool_attribute_order(
    attributes: &BTreeMap<String, SpecPoolAttribute>,
) -> (Vec<&str>, Vec<(&str, String)>) {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum State {
        Unvisited,
        Visiting,
        Done,
    }
    let mut state: BTreeMap<&str, State> = attributes
        .keys()
        .map(|k| (k.as_str(), State::Unvisited))
        .collect();
    let mut order = Vec::with_capacity(attributes.len());
    let mut errors: Vec<(&str, String)> = Vec::new();
    for start in attributes.keys().map(String::as_str) {
        if state[start] != State::Unvisited {
            continue;
        }
        let mut path: Vec<&str> = Vec::new();
        let mut cur = start;
        loop {
            state.insert(cur, State::Visiting);
            path.push(cur);
            let SpecPoolAttribute::Date { after: Some(base) } = &attributes[cur] else {
                break;
            };
            let base = base.as_str();
            if base == cur {
                errors.push((
                    cur,
                    format!("date attribute {cur:?} cannot come after itself"),
                ));
                break;
            }
            match attributes.get(base) {
                None => {
                    errors.push((
                        cur,
                        format!("`after` names {base:?}, which is not an attribute of this pool"),
                    ));
                    break;
                }
                Some(SpecPoolAttribute::Code { .. }) => {
                    errors.push((
                        cur,
                        format!("`after` names {base:?}, which is a code attribute, not a date"),
                    ));
                    break;
                }
                Some(SpecPoolAttribute::Date { .. }) => match state[base] {
                    State::Unvisited => cur = base,
                    State::Done => break,
                    State::Visiting => {
                        let pos = path.iter().position(|&n| n == base).expect("in path");
                        let anchor = *path[pos..].iter().min().expect("non-empty cycle");
                        errors.push((
                            anchor,
                            "date attribute `after` references form a cycle".to_owned(),
                        ));
                        break;
                    }
                },
            }
        }
        while let Some(node) = path.pop() {
            state.insert(node, State::Done);
            order.push(node);
        }
    }
    (order, errors)
}

/// Whether a documented code is how its source spells an empty cell (`.` for SAS's
/// missing value, `blank` for a question not asked, `NULL`).
fn spells_empty_cell(code: &str) -> bool {
    [
        "", ".", "*", "**", "blank", "blankt", "[blank]", "null", "[null]",
    ]
    .iter()
    .any(|empty| code.trim().eq_ignore_ascii_case(empty))
}

/// The codes as a refusal names them: the first ten, and how many more.
fn named_codes(codes: &[&str]) -> String {
    let named: Vec<String> = codes.iter().take(10).map(|c| format!("{c:?}")).collect();
    let more = codes.len() - named.len();
    let tail = if more > 0 {
        format!(" and {more} more")
    } else {
        String::new()
    };
    format!("{}{tail}", named.join(", "))
}

/// Whether `attr`'s drawn values fit `column` in `format` without loss of precision:
/// `None` when they do, else the codes that do not (none for a date).
fn pool_attribute_misfits<'a>(
    column: &SpecColumn,
    attr: &'a SpecPoolAttribute,
    format: ExtractFormat,
) -> Option<Vec<&'a str>> {
    let Ok(kind) = Kind::of(column, format) else {
        return None;
    };
    let fits = match attr {
        SpecPoolAttribute::Date { .. } => match kind {
            Kind::Date | Kind::DateTime => true,
            Kind::Float32 | Kind::Float64 | Kind::Bool => false,
            Kind::Decimal(_, scale) if scale != 0 => false,
            _ => {
                let day = reg_core::iso_day_number("2020-12-31").expect("an ISO day");
                let encoding = column.encoding.unwrap_or(Encoding::Yyyymmdd);
                crate::generate::holds_exact(column, format, &dates::spell(day, encoding))
            }
        },
        SpecPoolAttribute::Code { codes } => {
            let misfits: Vec<&str> = crate::spec::drawable_codes(codes)
                .filter(|&code| {
                    let value = column.map.get(code).map_or(code, String::as_str);
                    !crate::generate::holds_exact(column, format, value)
                })
                .collect();
            return (!misfits.is_empty()).then_some(misfits);
        }
    };
    (!fits).then(Vec::new)
}

/// The checks compile makes on its output, for a spec read back from a file.
#[must_use]
pub fn check_spec(spec: &Spec) -> Vec<Refusal> {
    let mut refusals = Vec::new();
    let key_checks = KeyCheckContext::default();
    check_files(
        &spec.keys,
        &spec.files,
        spec.layout,
        spec.null_rate,
        spec.format,
        &key_checks,
        &mut refusals,
    );
    refusals
}

/// A packed column is written as text (`packed_type`), and none of its codes contains
/// its separator (`packed_code`), which would draw one code that a filter reads as two.
fn check_packed(
    file: &SpecFile,
    column: &SpecColumn,
    separator: &str,
    format: ExtractFormat,
    refusals: &mut Vec<Refusal>,
) {
    let at = || format!("{}/{}", file.display_stem(), column.name);
    if !packed_text(column, format) {
        refusals.push(Refusal::new(
            "packed_type",
            at(),
            "a packed column holds several codes in one text value: its type must be \
             written as text",
        ));
    }
    if let Some(code) = column.codes.iter().find(|c| c.code.contains(separator)) {
        refusals.push(Refusal::new(
            "packed_code",
            at(),
            format!(
                "the code {:?} contains the column's separator {separator:?}, so it would \
                 be read as several codes: correct the code list where it is declared (the \
                 rules' `codes` or `codes_from`, or `manual.codes` in project_data.json \
                 for a column entered by hand)",
                code.code
            ),
        ));
    }
}

/// `zero_rate` only on an amount (`zero_rate_not_amount`) and, when positive, on a coded
/// column only with a code 0 it may write (`zero_rate_no_zero`); `weights` only on a coded
/// column naming only its drawable codes (or `"(other)"`) with positive finite total weight;
/// `quantiles` only on an uncoded numeric or date column with monotone, in-range values; no
/// key written as Parquet float32 (`key_inexact`), which holds integers exactly only below
/// 2^24.
fn check_draws(
    file: &SpecFile,
    column: &SpecColumn,
    format: ExtractFormat,
    runner_file: bool,
    refusals: &mut Vec<Refusal>,
) {
    let at = || format!("{}/{}", file.display_stem(), column.name);
    if column.zero_rate.is_some() && !amount(column) {
        refusals.push(Refusal::new(
            "zero_rate_not_amount",
            at(),
            "zero_rate applies to an amount: an integer or decimal column that is not an \
             identifier, a unit attribute or a date with an encoding",
        ));
    } else if column.zero_rate.is_some_and(|r| r > 0.0)
        && matches!(crate::generate::zero_code(file, column, format), Zero::None)
    {
        refusals.push(Refusal::new(
            "zero_rate_no_zero",
            at(),
            "zero_rate draws the code 0, and this column's codes hold none that is not a \
             missing-value code, fits its storage and passes the file's code filter: drop \
             zero_rate, or add a code 0 to the column's codes (the rules' `codes` or \
             `codes_from`, or `manual.codes` in project_data.json for a column entered by \
             hand)",
        ));
    }
    check_weights(column, &at, refusals);
    check_quantiles(column, format, &at, refusals);
    let key = column.key.is_some() || column.attribute.is_some_and(Attribute::is_key);
    if key && format == ExtractFormat::Parquet && Kind::of(column, format) == Ok(Kind::Float32) {
        let message = if runner_file {
            "a key in `real` storage is written as Parquet float32, which cannot hold it \
             exactly, so a join would match another unit: give the binding an exact `type` \
             (identifier or integer) in project_data.json"
        } else {
            "a key with `stored.type` `float32` is written as Parquet float32, which cannot \
             hold it exactly, so a join would match another unit: change `stored.type` to an \
             exact type (`int64`, `int32` or `text`) or remove `stored.type` in project_data.json"
        };
        refusals.push(Refusal::new("key_inexact", at(), message));
    }
}

/// Whether a spec column is protected as an identifier, löpnummer, row-key component or
/// carried key: never eligible for `weights` or `quantiles`.
pub(crate) fn is_protected_column(column: &SpecColumn) -> bool {
    column.protected || column.is_id()
}

/// Whether `column` holds free values: no codes, and no role that fixes what it draws.
fn uncoded_plain(column: &SpecColumn) -> bool {
    !is_protected_column(column)
        && column.attribute.is_none()
        && column.key.is_none()
        && column.key_attribute.is_none()
        && column.packed.is_none()
        && column.codes.is_empty()
}

/// Optional `statistics` override on `(source_name, binding_idx)` in `project_data.json`.
pub(crate) fn binding_statistics(
    project: &ProjectData,
    source_name: &str,
    binding_idx: usize,
) -> Option<StatisticsClass> {
    let source = project.sources.iter().find(|s| s.name() == source_name)?;
    match source {
        Source::Catalog(c) => match c.bindings.get(binding_idx)? {
            Binding::Catalog(b) => b.statistics,
            Binding::Manual(b) => b.statistics,
        },
        Source::Manual(m) => m.bindings.get(binding_idx)?.statistics,
    }
}

/// Default statistics class `describe_data.R` assigns to a column without an explicit
/// `statistics` override: derived from catalog semantics, the key and packed flags and
/// the column's winning date `encoding` (a day-level one is a date), never from a
/// binding's `type` override or physical storage. Shared by `describe` and `compile`.
pub(crate) fn default_statistics_class(
    meta: &BuiltColumnMeta,
    is_protected: bool,
    is_packed: bool,
    encoding: Option<Encoding>,
) -> Option<StatisticsClass> {
    if is_protected || is_packed {
        None
    } else if meta.has_codes {
        Some(StatisticsClass::Code)
    } else if matches!(encoding, Some(Encoding::Date | Encoding::Yyyymmdd)) {
        Some(StatisticsClass::Date)
    } else {
        match meta.catalog_type_class {
            Some(CatalogSemanticClass::Number) => Some(StatisticsClass::Number),
            Some(CatalogSemanticClass::Date) => Some(StatisticsClass::Date),
            None => None,
        }
    }
}

/// Fallback quantile scale derived solely from `column.dtype` and `kind` (for manual
/// columns and hand-edited specs without `quantile_scale`).
pub(crate) fn default_quantile_scale(
    column: &SpecColumn,
    kind: Option<Kind>,
) -> Option<QuantileScale> {
    let int_storage = matches!(kind, Some(Kind::Int32 | Kind::Int64 | Kind::Decimal(_, 0)));
    match column.dtype {
        ColumnType::Date | ColumnType::Datetime => Some(QuantileScale::Date),
        ColumnType::Integer => Some(QuantileScale::Integer),
        ColumnType::Decimal => Some(if int_storage {
            QuantileScale::Integer
        } else {
            QuantileScale::Continuous
        }),
        _ => None,
    }
}

/// Whether `scale` can be written into `kind` (`None` means storage is unsupported and
/// refused elsewhere).
fn quantile_scale_fits_kind(scale: QuantileScale, kind: Option<Kind>) -> bool {
    matches!(
        (scale, kind),
        (
            QuantileScale::Integer | QuantileScale::Continuous,
            Some(Kind::Int32 | Kind::Int64 | Kind::Decimal(..) | Kind::Float64 | Kind::Float32)
                | None,
        ) | (
            QuantileScale::Date,
            Some(
                Kind::Date
                    | Kind::DateTime
                    | Kind::Int32
                    | Kind::Int64
                    | Kind::Float64
                    | Kind::Float32
                    | Kind::Decimal(..)
                    | Kind::Text
            ) | None,
        )
    )
}

/// Resolve `column.quantile_scale` from the same statistics class and integer flag
/// `describe` uses ([`default_statistics_class`]), so a binding `type` override (such as
/// `type: "integer"` on a catalog `YYYYMMDD` date or `type: "decimal"` on a catalog
/// integer) cannot change how published quantiles are interpreted. Refuses a true
/// conflict between the binding override and the catalog statistics class
/// (`quantiles_statistics_conflict`) with guidance to set `statistics` explicitly.
pub(crate) fn resolve_column_quantiles(
    project: &ProjectData,
    column: &mut SpecColumn,
    refs: &[(String, Option<usize>)],
    meta: &BuiltColumnMeta,
    format: ExtractFormat,
    file_at: &str,
    refusals: &mut Vec<Refusal>,
) {
    if !uncoded_plain(column) {
        return;
    }
    let at = format!("{file_at}/{}", column.name);
    let kind = Kind::of(column, format).ok();
    let int_storage = matches!(kind, Some(Kind::Int32 | Kind::Int64 | Kind::Decimal(_, 0)));
    let stat_overrides = distinct(
        refs.iter()
            .filter_map(|(src_name, b)| binding_statistics(project, src_name, (*b)?)),
    );
    if stat_overrides.len() > 1 {
        refusals.push(Refusal::new(
            "column_statistics_disagree",
            at,
            "the bindings delivering this column state different `statistics` overrides in \
             project_data.json: give them the same",
        ));
        column.quantiles = None;
        return;
    }
    let scale_for = |class: StatisticsClass| match class {
        StatisticsClass::Date => Some(QuantileScale::Date),
        StatisticsClass::Number => Some(if meta.semantic_integer || int_storage {
            QuantileScale::Integer
        } else {
            QuantileScale::Continuous
        }),
        StatisticsClass::Code => None,
    };
    if let Some(&stat) = stat_overrides.first() {
        if let Some(scale) = scale_for(stat) {
            column.quantile_scale = Some(scale);
        } else {
            refusals.push(Refusal::new(
                "quantiles_not_numeric",
                at,
                "quantiles cannot be used on a column whose `statistics` override is 'code'",
            ));
            column.quantiles = None;
        }
        return;
    }
    if let Some(class) = default_statistics_class(meta, false, false, column.encoding) {
        if let Some(scale) = scale_for(class) {
            if !quantile_scale_fits_kind(scale, kind) {
                refusals.push(Refusal::new(
                    "quantiles_statistics_conflict",
                    at,
                    format!(
                        "this column's type override conflicts with its catalog statistics class \
                         ('{}'): set `statistics` explicitly in project_data.json or remove the \
                         type override",
                        class.as_str()
                    ),
                ));
                column.quantiles = None;
                return;
            }
            column.quantile_scale = Some(scale);
        }
        return;
    }
    column.quantile_scale = default_quantile_scale(column, kind);
}

/// Validate per-column `weights`: coded column only (`weights_not_coded`), every listed
/// code in the column's non-sentinel codes (`weights_code_unknown`,
/// `weights_code_sentinel`), non-empty, finite non-negative weights, positive total, and
/// `"(other)" > 0` only when at least one non-sentinel code is unlisted
/// (`weights_invalid`).
fn check_weights(column: &SpecColumn, at: &dyn Fn() -> String, refusals: &mut Vec<Refusal>) {
    let Some(weights) = &column.weights else {
        return;
    };
    let coded = !column.codes.is_empty()
        && !is_protected_column(column)
        && column.attribute.is_none()
        && column.key.is_none()
        && column.key_attribute.is_none();
    if !coded {
        refusals.push(Refusal::new(
            "weights_not_coded",
            at(),
            "weights applies to a coded column that is neither an identifier, a key column, \
             a unit attribute nor a key pool column",
        ));
        return;
    }
    if weights.is_empty() {
        refusals.push(Refusal::new(
            "weights_invalid",
            at(),
            "weights must name at least one code with positive weight",
        ));
        return;
    }
    let all_codes: BTreeSet<&str> = column.codes.iter().map(|c| c.code.as_str()).collect();
    let non_sentinel: BTreeSet<&str> = crate::spec::non_sentinel_codes(&column.codes).collect();
    let (mut unknown, mut sentinels, mut bad_value) = (Vec::new(), Vec::new(), false);
    for (code, &w) in weights {
        bad_value |= !w.is_finite() || w < 0.0;
        if code != OTHER_WEIGHT_KEY {
            if !all_codes.contains(code.as_str()) {
                unknown.push(code.as_str());
            } else if !non_sentinel.contains(code.as_str()) {
                sentinels.push(code.as_str());
            }
        }
    }
    if !unknown.is_empty() {
        let fix = if column.project_codes {
            "add it to manual.codes in project_data.json first, or remove it from weights"
        } else {
            "add it to the rules' `codes` (or `manual.codes` in project_data.json for a manual \
             column) first, or remove it from weights"
        };
        let msg = format!(
            "weights names code(s) not in this column's codes ({}): {fix}",
            unknown.join(", ")
        );
        refusals.push(Refusal::new("weights_code_unknown", at(), msg));
    }
    if !sentinels.is_empty() {
        let msg = format!(
            "weights names missing-value sentinel code(s) ({}): control missingness with \
             `null_rate` instead of `weights`",
            sentinels.join(", ")
        );
        refusals.push(Refusal::new("weights_code_sentinel", at(), msg));
    }
    if bad_value {
        refusals.push(Refusal::new(
            "weights_invalid",
            at(),
            "every weight must be a finite non-negative number",
        ));
        return;
    }
    if unknown.is_empty() && sentinels.is_empty() {
        check_weights_totals(weights, &non_sentinel, at, refusals);
    }
}

fn check_weights_totals(
    weights: &BTreeMap<String, f64>,
    non_sentinel: &BTreeSet<&str>,
    at: &dyn Fn() -> String,
    refusals: &mut Vec<Refusal>,
) {
    let explicit = |c: &str| {
        (c != OTHER_WEIGHT_KEY)
            .then(|| weights.get(c).copied())
            .flatten()
    };
    let unlisted = non_sentinel
        .iter()
        .filter(|&&c| explicit(c).is_none())
        .count();
    let other = weights.get(OTHER_WEIGHT_KEY).copied().unwrap_or(0.0);
    if other > 0.0 && unlisted == 0 {
        refusals.push(Refusal::new(
            "weights_invalid",
            at(),
            "`(other)` has positive weight, but this column has no unlisted non-sentinel codes: \
             remove `(other)` or omit a non-sentinel code so `(other)` has codes to spread over",
        ));
        return;
    }
    let listed: f64 = non_sentinel.iter().filter_map(|&c| explicit(c)).sum();
    let total = listed + if unlisted > 0 { other } else { 0.0 };
    if !total.is_finite() || total <= 0.0 {
        refusals.push(Refusal::new(
            "weights_invalid",
            at(),
            "weights must assign positive finite total weight to at least one non-sentinel code",
        ));
    }
}

/// Validate per-column `quantiles`: uncoded numeric or date column (`quantiles_not_numeric`),
/// finite (`quantiles_invalid`), non-decreasing (`quantiles_non_monotone`), and within the
/// column's storage and output format bounds (`quantiles_invalid`).
pub(crate) fn check_quantiles(
    column: &SpecColumn,
    format: ExtractFormat,
    at: &dyn Fn() -> String,
    refusals: &mut Vec<Refusal>,
) {
    let Some(q) = column.quantiles else {
        if column.min.is_some() {
            refusals.push(Refusal::new(
                "quantiles_invalid",
                at(),
                "min requires quantiles on this column",
            ));
        }
        if column.quantile_scale.is_some() {
            refusals.push(Refusal::new(
                "quantiles_invalid",
                at(),
                "quantile_scale requires quantiles on this column",
            ));
        }
        return;
    };
    let kind = Kind::of(column, format).ok();
    let scale = column
        .quantile_scale
        .or_else(|| default_quantile_scale(column, kind));
    let type_matches = scale.is_some_and(|s| quantile_scale_fits_kind(s, kind));
    if !uncoded_plain(column) || !type_matches {
        refusals.push(Refusal::new(
            "quantiles_not_numeric",
            at(),
            "quantiles applies to an uncoded numeric or date column (integer, decimal, date \
             or datetime with compatible storage) that is neither an identifier, a key column, \
             a unit attribute nor a key pool column",
        ));
        return;
    }
    let values = q.as_array();
    if values.iter().any(|v| !v.is_finite()) {
        refusals.push(Refusal::new(
            "quantiles_invalid",
            at(),
            "every quantile (p10, p25, p50, p75, p90) must be a finite number",
        ));
        return;
    }
    if values.windows(2).any(|w| w[0] > w[1]) {
        refusals.push(Refusal::new(
            "quantiles_non_monotone",
            at(),
            "quantiles must be non-decreasing (p10 <= p25 <= p50 <= p75 <= p90)",
        ));
    }
    if let Some(kind) = kind {
        if let Some(min) = column.min
            && !(scale != Some(QuantileScale::Date) && min.is_finite() && min <= q.p10)
        {
            refusals.push(Refusal::new(
                "quantiles_invalid",
                at(),
                "min applies to numeric quantiles and is a finite number no greater than p10",
            ));
            return;
        }
        let values: Vec<f64> = values.iter().copied().chain(column.min).collect();
        check_quantile_bounds(column, kind, format, scale, &values, at, refusals);
    }
}

fn check_quantile_bounds(
    column: &SpecColumn,
    kind: Kind,
    format: ExtractFormat,
    scale: Option<QuantileScale>,
    values: &[f64],
    at: &dyn Fn() -> String,
    refusals: &mut Vec<Refusal>,
) {
    if scale == Some(QuantileScale::Date) {
        let encoding = column.encoding.unwrap_or(Encoding::Yyyymmdd);
        let latest = reg_core::iso_day_number("9999-12-31").expect("an ISO day");
        if !dates::native(kind)
            && !crate::generate::holds_exact(column, format, &dates::spell(latest, encoding))
        {
            refusals.push(Refusal::new(
                "quantiles_invalid",
                at(),
                format!(
                    "date quantiles write `{}` values, which this column's storage cannot \
                     hold accurately in `{}` format",
                    encoding.as_str(),
                    format.as_str()
                ),
            ));
        } else if !values
            .iter()
            .all(|&v| crate::generate::date_quantile_in_bounds(kind, v))
        {
            let range = if matches!(kind, Kind::Date | Kind::DateTime | Kind::Text) {
                "0001-01-01 to 9999-12-31"
            } else {
                "1000-01-01 to 9999-12-31"
            };
            refusals.push(Refusal::new(
                "quantiles_invalid",
                at(),
                format!(
                    "date quantiles must be calendar day numbers since 1970-01-01 ({range}), \
                     not YYYYMMDD integers: take them from a new describe_data.R export"
                ),
            ));
        }
    } else if !values
        .iter()
        .all(|&v| crate::generate::quantile_in_bounds(column, kind, format, v))
    {
        refusals.push(Refusal::new(
            "quantiles_invalid",
            at(),
            "every quantile must fit within this column's storage and output format range",
        ));
    }
}

/// A column drawn as a number from its type: what `zero_rate` applies to.
pub(crate) fn amount(column: &SpecColumn) -> bool {
    matches!(column.dtype, ColumnType::Integer | ColumnType::Decimal)
        && column.encoding.is_none()
        && !column.identifier
        && column.attribute.is_none()
        && column.key.is_none()
        && column.key_attribute.is_none()
}

/// Advisory warnings on columns the mock has no real value for though the catalog says
/// what they hold (`compile`, stdout, exit 0), one per source and column, where the rules
/// or the project go:
/// - `date_unstated`: a catalog date held as text or a number, with no date encoding;
/// - `codes_unstated`: a coded column with no code for a value, and a catalog date drawn
///   from missing-value codes alone.
fn draw_warnings(built: &[Built], format: ExtractFormat, warnings: &mut Vec<Warning>) {
    let mut seen = BTreeSet::new();
    for b in built {
        let file_format = b.file.effective_format(format);
        let file = b.file.display_stem();
        for ((column, sources), meta) in b
            .file
            .columns
            .iter()
            .zip(&b.column_sources)
            .zip(&b.column_meta)
        {
            // A role, or a code for a value, fixes what the column draws.
            if is_protected_column(column)
                || column.attribute.is_some()
                || column.key.is_some()
                || column.key_attribute.is_some()
                || crate::spec::non_sentinel_codes(&column.codes)
                    .next()
                    .is_some()
            {
                continue;
            }
            let Ok(kind) = Kind::of(column, file_format) else {
                continue;
            };
            let missing_only = crate::generate::draws_codes(&b.file, column, file_format);
            // Else an encoding or a native date draws days.
            if !missing_only && (column.encoding.is_some() || dates::native(kind)) {
                continue;
            }
            let name = &column.name;
            let catalog_date = meta.catalog_type_class == Some(CatalogSemanticClass::Date);
            let (code, message) = if catalog_date && !missing_only {
                // A boolean takes no encoding. An encoding the catalog states and the
                // column cannot use has its own warning; date quantiles draw dates
                // without one.
                if kind == Kind::Bool
                    || meta.catalog_encoding
                    || column.quantile_scale == Some(QuantileScale::Date)
                {
                    continue;
                }
                let (held, drawn) = if kind == Kind::Text {
                    ("text", "letters")
                } else {
                    ("a number", "amounts")
                };
                let advice = if b.runner_file {
                    "a steward's source takes no `stored.date_encoding`; `quantiles` in \
                     mock_rules.json (days since 1970-01-01) draws dates written YYYYMMDD"
                } else {
                    "if it writes `yyyymmdd`, `date` (YYYY-MM-DD), `yyyymm` or `year`, state \
                     that as the binding's `stored.date_encoding` in project_data.json"
                };
                (
                    "date_unstated",
                    format!(
                        "{name} is a date in the catalog, but the delivery holds it as {held} \
                         with no stated encoding, so the mock draws {drawn} (first in {file}): \
                         {advice}"
                    ),
                )
            } else if meta.coded.is_some() || catalog_date {
                let links: Vec<&str> = meta.coded.iter().flatten().map(String::as_str).collect();
                let linked = if links.is_empty() {
                    String::new()
                } else {
                    format!(" (linked to {})", links.join(", "))
                };
                let drawn = if missing_only {
                    "only its missing-value codes"
                } else {
                    "made-up values"
                };
                (
                    "codes_unstated",
                    format!(
                        "{name} is coded in the catalog{linked} but no code for a value is \
                         listed, so the mock draws {drawn} (first in {file}): state its codes \
                         with `codes` or `codes_from` in mock_rules.json, spelled as the \
                         delivery writes them, with `weights` for their shares"
                    ),
                )
            } else {
                continue;
            };
            for source in sources {
                if seen.insert((code, source, name)) {
                    warnings.push(Warning {
                        code,
                        at: format!("/sources/{source}/columns/{name}"),
                        message: message.clone(),
                    });
                }
            }
        }
    }
}

/// `row_key_repeats`: files in which the mock can write two rows with the same row key,
/// each column of it being drawn on its own, so a pipeline's uniqueness assertion fails
/// on the mock alone. A file is safe where one column of the key has a value on every row
/// and differs on each: an id drawn without repeats, the pool's id with a row per
/// instance, or the unit's id with a row per unit, the year being in the key where the
/// file holds several.
fn row_key_warnings(
    built: &[Built],
    keys: &BTreeMap<String, SpecKeyPool>,
    layout: Layout,
    format: ExtractFormat,
    warnings: &mut Vec<Warning>,
) {
    // (source, key columns) → the files.
    let mut repeating: BTreeMap<(&str, Vec<&str>), Vec<String>> = BTreeMap::new();
    for b in built {
        let file = &b.file;
        let unit_key = match file.unit {
            Unit::Person => Attribute::PersonKey,
            Unit::Firm => Attribute::FirmKey,
        };
        let mut key: Vec<&SpecColumn> = file
            .columns
            .iter()
            .zip(&b.column_meta)
            .filter(|(_, meta)| meta.row_key)
            .map(|(column, _)| column)
            .collect();
        // A steward's order file marks no key column a binding orders, the unit's id among
        // them; a manual source's files have no key. simplify: another ordered key column
        // goes unseen; read the order's row keys if the manifest ever states them.
        if layout == Layout::Delivery && !file.manual {
            for column in &file.columns {
                if column.attribute == Some(unit_key) && !key.iter().any(|k| k.name == column.name)
                {
                    key.push(column);
                }
            }
        }
        if key.is_empty() {
            continue;
        }
        // Only a column with a value on every row tells rows apart: one held in all the
        // file's years and left missing by no stated rate, which the row's year never is.
        let filled = |c: &SpecColumn| {
            c.years.is_empty()
                && (c.attribute == Some(Attribute::Year)
                    || c.null_rate.is_none_or(|rate| rate <= 0.0))
        };
        let format = file.effective_format(format);
        let per_instance = file.rows_per_unit <= 1.0;
        let per_unit = per_instance
            && file
                .per_key
                .as_deref()
                .and_then(|name| keys.get(name))
                .is_none_or(|pool| pool.mean <= 1.0);
        let one_year = file.years.len() <= 1
            || key.iter().any(|c| {
                filled(c) && matches!(c.attribute, Some(Attribute::Year | Attribute::YearEnd))
            });
        let unique = key.iter().filter(|c| filled(c)).any(|column| {
            crate::generate::draws_distinct_ids(file, column, format)
                || (per_instance && column.key.is_some() && column.key == file.per_key)
                || (per_unit && one_year && column.attribute == Some(unit_key))
        });
        if !unique {
            repeating
                .entry((
                    file.source.as_str(),
                    key.iter().map(|c| c.name.as_str()).collect(),
                ))
                .or_default()
                .push(file.display_stem());
        }
    }
    for ((source, columns), files) in repeating {
        let more = match files.len() {
            1 => String::new(),
            n => format!(" and {} more", n - 1),
        };
        warnings.push(Warning {
            code: "row_key_repeats",
            at: format!("/sources/{source}"),
            message: format!(
                "the mock can repeat the row key ({}) in {}{more}, drawing each of these \
                 columns on its own. Where the delivery has one row per unit and year, mark \
                 the unit's id (`unit_key`), state rows_per_unit mean at most 1 and no \
                 null_rate on the key; else assert this key on real data only. Dropping \
                 the repeats to pass would also \
                 hide real duplicates",
                columns.join(", "),
                files[0]
            ),
        });
    }
}

/// Advisory warnings on key markings (`compile`, stdout, exit 0):
/// - `person_keys`: a file with more than one `person_key` column writes the row's own
///   person id in each (#2816);
/// - `key_unmarked`: an unmarked column named like another file's `person_key` or
///   `firm_key` column (case ignored) draws a random value and will not join (#2961).
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn key_warnings(spec: &Spec) -> Vec<Warning> {
    let mut warnings: Vec<Warning> = spec
        .files
        .iter()
        .filter_map(|file| {
            let keys: Vec<&str> = file
                .columns
                .iter()
                .filter(|c| c.attribute == Some(Attribute::PersonKey))
                .map(|c| c.name.as_str())
                .collect();
            (keys.len() > 1).then(|| Warning {
                code: "person_keys",
                at: file.display_stem(),
                message: format!(
                    "{} are all person_key, so each holds the row's own person id: mark only \
                     the row's own id person_key, a parent's id mother_key or father_key, \
                     and any other person's id nothing (a random id)",
                    keys.join(", ")
                ),
            })
        })
        .collect();
    // (firm key, folded column name) → the files whose column of that name is that key.
    let mut key_files: BTreeMap<(bool, String), Vec<(usize, String)>> = BTreeMap::new();
    for (i, file) in spec.files.iter().enumerate() {
        let stem = file.display_stem();
        for column in &file.columns {
            let firm = match column.attribute {
                Some(Attribute::PersonKey) => false,
                Some(Attribute::FirmKey) => true,
                _ => continue,
            };
            key_files
                .entry((firm, reg_core::fold_identity(&column.name)))
                .or_default()
                .push((i, stem.clone()));
        }
    }
    for (i, file) in spec.files.iter().enumerate() {
        let stem = file.display_stem();
        for column in &file.columns {
            if column.attribute.is_some() || column.key.is_some() || column.key_attribute.is_some()
            {
                continue;
            }
            let folded = reg_core::fold_identity(&column.name);
            let elsewhere = |firm| {
                key_files
                    .get(&(firm, folded.clone()))
                    .and_then(|v| v.iter().find(|(other, _)| *other != i))
            };
            if let Some((_, other_file)) = elsewhere(false) {
                let message = if file.unit == Unit::Person {
                    format!(
                        "{} has the same name as a person_key column in {other_file} but is \
                         unmarked, so it draws a random value and will not join: set \
                         `unit_key` in project_data.json (or \"attribute\": \"person_key\" / \
                         \"mother_key\" / \"father_key\" in the rules) if it is a person id",
                        column.name
                    )
                } else {
                    format!(
                        "{} has the same name as a person_key column in {other_file} but is \
                         unmarked, and this file's unit is firm: check the source's `unit` in \
                         project_data.json, and set `unit_key` (or \"attribute\": \"person_key\" \
                         in the rules) if this source should be a person source",
                        column.name
                    )
                };
                warnings.push(Warning {
                    code: "key_unmarked",
                    at: format!("{stem}/{}", column.name),
                    message,
                });
            } else if let Some((_, other_file)) = elsewhere(true) {
                let message = if file.unit == Unit::Firm {
                    format!(
                        "{} has the same name as a firm_key column in {other_file} but is \
                         unmarked, so it draws a random value and will not join: set `unit_key` \
                         in project_data.json (or \"attribute\": \"firm_key\" in the rules) if \
                         it is a firm id",
                        column.name
                    )
                } else {
                    format!(
                        "{} has the same name as a firm_key column in {other_file} but is \
                         unmarked, so it draws a random value and will not join: set \
                         \"attribute\": \"firm_key\" in the rules if it is the person's \
                         employer id",
                        column.name
                    )
                };
                warnings.push(Warning {
                    code: "key_unmarked",
                    at: format!("{stem}/{}", column.name),
                    message,
                });
            }
        }
    }
    warnings
}

/// Validate key pool definitions (`keys`): non-empty names without `.` or `/`, positive
/// means, non-empty code lists on `code` attributes, and valid acyclic `after` references
/// on `date` attributes.
fn check_keys(
    keys: &BTreeMap<String, SpecKeyPool>,
    skip_empty_codes: &BTreeSet<(String, String)>,
    refusals: &mut Vec<Refusal>,
) {
    for (pool_name, pool) in keys {
        if pool_name.is_empty() || pool_name.contains(['.', '/']) {
            refusals.push(Refusal::new(
                "key_name_invalid",
                format!("/keys/{pool_name}"),
                "a key pool name must be non-empty and contain no `.` or `/`",
            ));
        }
        if pool.mean <= 0.0 || !pool.mean.is_finite() {
            refusals.push(Refusal::new(
                "rate_invalid",
                format!("/keys/{pool_name}"),
                "a key pool's mean must be above 0",
            ));
        }
        for (attr_name, attr) in &pool.attributes {
            let at = format!("/keys/{pool_name}/attributes/{attr_name}");
            if attr_name.is_empty() || attr_name.contains(['.', '/']) {
                refusals.push(Refusal::new(
                    "key_name_invalid",
                    at.clone(),
                    "a key pool attribute name must be non-empty and contain no `.` or `/`",
                ));
            }
            if let SpecPoolAttribute::Code { codes } = attr
                && codes.is_empty()
                && !skip_empty_codes.contains(&(pool_name.clone(), attr_name.clone()))
            {
                refusals.push(Refusal::new(
                    "key_attribute_no_codes",
                    at,
                    "a code pool attribute needs at least one code: state `codes` or \
                     `codes_from` on the pool attribute, or reference it from a column \
                     with catalog or project codes",
                ));
            }
        }
        let (_, after_errors) = pool_attribute_order(&pool.attributes);
        for (attr_name, message) in after_errors {
            refusals.push(Refusal::new(
                "key_attribute_after_invalid",
                format!("/keys/{pool_name}/attributes/{attr_name}"),
                message,
            ));
        }
    }
}

/// Resolve a column's pool reference once, checking `key_unknown` and `key_without_rows`.
fn resolve_pool_ref<'a>(
    file: &SpecFile,
    keys: &'a BTreeMap<String, SpecKeyPool>,
    pool_name: &str,
    at: &str,
    refusals: &mut Vec<Refusal>,
) -> Option<&'a SpecKeyPool> {
    let Some(pool) = keys.get(pool_name) else {
        refusals.push(Refusal::new(
            "key_unknown",
            at,
            format!("column references key pool {pool_name:?}, which is not defined under `keys`"),
        ));
        return None;
    };
    if file.per_key.as_deref() != Some(pool_name) {
        refusals.push(Refusal::new(
            "key_without_rows",
            at,
            format!(
                "column references key pool {pool_name:?}, so the source's rows_per_unit \
                 must set \"per_key\": {pool_name:?}"
            ),
        ));
    }
    Some(pool)
}

/// Check output paths, text layout decimal/separator compatibility, and per-file
/// physical column uniqueness (case-folded, including `.dta` Stata aliases). Shared by
/// `compile` and `describe`.
pub(crate) fn check_file_uniqueness(
    files: &[SpecFile],
    format: ExtractFormat,
    refusals: &mut Vec<Refusal>,
) {
    let output_entries: Vec<(Option<&str>, &str, &str)> = files
        .iter()
        .map(|file| {
            (
                file.path.as_deref(),
                file.name.as_str(),
                file.extension(format),
            )
        })
        .collect();
    crate::write::check_output_paths(&output_entries, refusals);
    for file in files {
        let file_at = file.display_stem();
        if let Some(text) = &file.text
            && text.decimal == DecimalMark::Comma
            && text.separator == Separator::Comma
        {
            refusals.push(Refusal::new(
                "layout_decimal_separator",
                file_at.clone(),
                "a comma decimal mark cannot be used with a comma separator: choose \
                 another separator or decimal mark",
            ));
        }
        let file_format = file.effective_format(format);
        let mut seen_cols = BTreeSet::new();
        let mut seen_stata = BTreeSet::new();
        for column in &file.columns {
            let col_at = format!("{file_at}/{}", column.name);
            if !seen_cols.insert(reg_core::fold_identity(&column.name)) {
                refusals.push(Refusal::new(
                    "column_name_collision",
                    col_at,
                    "two columns of this file share a name (case ignored)",
                ));
            } else if file_format == ExtractFormat::Dta {
                let effective = column.stata_name.as_deref().unwrap_or(&column.name);
                if !seen_stata.insert(reg_core::fold_identity(effective)) {
                    refusals.push(Refusal::new(
                        "column_name_collision",
                        col_at,
                        format!(
                            "two columns of this .dta file share the Stata variable name \
                             {effective:?} (case ignored): rename one in project_data.json"
                        ),
                    ));
                }
            }
        }
    }
}

/// File names the runner would accept, unique ignoring case; rates in `[0, 1]`, rows
/// per unit above 0, an age range not reversed, a value map only on an attribute, a
/// code filter on a column of its file, a packed column's type and codes; `zero_rate`
/// only on an amount; key pools and references valid.
#[allow(clippy::too_many_lines)]
fn check_files(
    keys: &BTreeMap<String, SpecKeyPool>,
    files: &[SpecFile],
    spec_layout: Layout,
    null_rate: f64,
    format: ExtractFormat,
    key_checks: &KeyCheckContext,
    refusals: &mut Vec<Refusal>,
) {
    let rate_ok = |rate: f64| (0.0..=1.0).contains(&rate);
    if !rate_ok(null_rate) {
        refusals.push(Refusal::new(
            "rate_invalid",
            "/null_rate",
            "a rate is between 0 and 1",
        ));
    }
    check_keys(keys, &key_checks.skip_empty_codes, refusals);
    check_file_uniqueness(files, format, refusals);
    let (_, last) = crate::spec::window(files);
    for (file_idx, file) in files.iter().enumerate() {
        let file_at = file.display_stem();
        let runner_file = spec_layout == Layout::Delivery && !file.manual;
        if runner_file {
            if file.text.is_some() {
                refusals.push(Refusal::new(
                    "layout_on_runner_files",
                    file_at.clone(),
                    "a steward's delivery layout uses the extract runner's files as \
                     materialized: remove `text` from the spec",
                ));
            }
            if file.path.is_some() {
                refusals.push(Refusal::new(
                    "path_on_runner_files",
                    file_at.clone(),
                    "a steward's delivery layout uses the extract runner's files as \
                     materialized: remove `path` from the spec",
                ));
            }
        }
        let file_format = file.effective_format(format);
        // JSON holds no NaN.
        if file.rows_per_unit <= 0.0 {
            refusals.push(Refusal::new(
                "rate_invalid",
                file_at.clone(),
                "rows_per_unit must be above 0",
            ));
        }
        if let Some(pool_name) = &file.per_key {
            match keys.get(pool_name) {
                None => refusals.push(Refusal::new(
                    "key_unknown",
                    file_at.clone(),
                    format!(
                        "rows_per_unit.per_key names key pool {pool_name:?}, which is not \
                         defined under `keys`"
                    ),
                )),
                Some(pool) if pool.unit != file.unit => refusals.push(Refusal::new(
                    "key_unit",
                    file_at.clone(),
                    format!(
                        "key pool {pool_name:?} is for a different unit than this file: give \
                         them the same unit"
                    ),
                )),
                Some(_) => {}
            }
        }
        if let (Some(min), Some(max)) = (file.population.age_min, file.population.age_max)
            && min > max
        {
            refusals.push(Refusal::new(
                "population_invalid",
                file_at.clone(),
                "age_min is above age_max",
            ));
        }
        if let Some(filter) = &file.code_filter {
            check_filter(file, filter, refusals);
            check_filter_storage(file, filter, refusals);
        }
        if let Some(filter) = &file.code_filter
            && !file.columns.iter().any(|c| c.name == filter.column)
        {
            refusals.push(Refusal::new(
                "filter_column_missing",
                file_at.clone(),
                format!(
                    "the code filter's column {} is not a column of the file",
                    filter.column
                ),
            ));
        }
        let emitted_years = crate::spec::file_years(file, last);
        for column in &file.columns {
            let at = format!("{file_at}/{}", column.name);
            if column.attribute.is_none()
                && column.key_attribute.is_none()
                && !column.map.is_empty()
            {
                refusals.push(Refusal::new(
                    "map_without_attribute",
                    at.clone(),
                    "a value map applies to a unit or code pool attribute: state the \
                     column's attribute or key_attribute",
                ));
            }
            let sources_count = usize::from(column.attribute.is_some())
                + usize::from(column.key.is_some())
                + usize::from(column.key_attribute.is_some());
            if sources_count > 1 {
                refusals.push(Refusal::new(
                    "key_column_conflict",
                    at.clone(),
                    "a column takes at most one of `attribute`, `key` and `key_attribute`",
                ));
            }
            if column.packed.is_some() && (column.key.is_some() || column.key_attribute.is_some()) {
                refusals.push(Refusal::new(
                    "key_column_conflict",
                    at.clone(),
                    "a packed column holds several codes and cannot reference a key pool or \
                     pool attribute",
                ));
            }
            if let Some(pool_name) = &column.key {
                let _ = resolve_pool_ref(file, keys, pool_name, &at, refusals);
                if !column.years.is_empty()
                    && emitted_years.iter().any(|y| !column.years.contains(y))
                {
                    refusals.push(Refusal::new(
                        "key_years_incomplete",
                        at.clone(),
                        "a key pool column must cover every year this file emits: narrow the \
                         source's period to the years the column is held, or drop the pool \
                         key reference",
                    ));
                }
            }
            if let Some(reference) = &column.key_attribute {
                if let Some((pool_name, attr_name)) = parse_key_attribute(reference) {
                    if let Some(pool) = resolve_pool_ref(file, keys, pool_name, &at, refusals) {
                        match pool.attributes.get(attr_name) {
                            None => refusals.push(Refusal::new(
                                "key_attribute_unknown",
                                at.clone(),
                                format!("key pool {pool_name:?} has no attribute {attr_name:?}"),
                            )),
                            Some(attr) => {
                                let is_id = column.is_id();
                                let mut blocked = false;
                                match attr {
                                    SpecPoolAttribute::Date { .. } if !column.map.is_empty() => {
                                        refusals.push(Refusal::new(
                                            "key_attribute_map",
                                            at.clone(),
                                            "a value map applies to a code pool attribute, not a \
                                             date pool attribute: remove `map`",
                                        ));
                                    }
                                    SpecPoolAttribute::Code { codes } => {
                                        if is_id {
                                            refusals.push(Refusal::new(
                                                "identifier_codes",
                                                at.clone(),
                                                "an identifier or key column cannot reference a \
                                                 code pool attribute: drawing ids from a code \
                                                 list would make unrelated units share an id",
                                            ));
                                            blocked = true;
                                        }
                                        if column.project_codes {
                                            let overridden = key_checks
                                                .manual_pool_override
                                                .contains(&(file_idx, column.name.clone()));
                                            let allowed: BTreeSet<&str> = column
                                                .codes
                                                .iter()
                                                .map(|c| c.code.as_str())
                                                .collect();
                                            let outside =
                                                crate::spec::drawable_codes(codes).any(|c| {
                                                    let v =
                                                        column.map.get(c).map_or(c, String::as_str);
                                                    !allowed.contains(v)
                                                });
                                            if overridden || outside {
                                                let message = if overridden {
                                                    "this column is entered by hand and already \
                                                     states codes in project_data.json \
                                                     (manual.codes): omit `codes` and \
                                                     `codes_from` on the pool attribute so it \
                                                     draws from the project's list, or remove \
                                                     manual.codes"
                                                } else {
                                                    "this column is entered by hand and already \
                                                     states codes in project_data.json \
                                                     (manual.codes): map the pool attribute's \
                                                     values into manual.codes, or remove \
                                                     manual.codes"
                                                };
                                                refusals.push(Refusal::new(
                                                    "codes_in_project",
                                                    at.clone(),
                                                    message,
                                                ));
                                                blocked = true;
                                            }
                                        }
                                    }
                                    SpecPoolAttribute::Date { .. } => {}
                                }
                                if !blocked
                                    && let Some(codes) =
                                        pool_attribute_misfits(column, attr, file_format)
                                {
                                    let named = if codes.is_empty() {
                                        String::new()
                                    } else {
                                        format!(": {}", named_codes(&codes))
                                    };
                                    refusals.push(Refusal::new(
                                        "key_attribute_type",
                                        at.clone(),
                                        format!(
                                            "key pool attribute {reference:?} does not fit this \
                                             column's type or storage precision{named}"
                                        ),
                                    ));
                                }
                            }
                        }
                    }
                } else {
                    refusals.push(Refusal::new(
                        "key_attribute_unknown",
                        at.clone(),
                        format!(
                            "key_attribute {reference:?} must have the form \
                             \"<pool>.<attribute>\""
                        ),
                    ));
                }
            }
            if [column.null_rate, column.zero_rate]
                .into_iter()
                .flatten()
                .any(|r| !rate_ok(r))
            {
                refusals.push(Refusal::new(
                    "rate_invalid",
                    at.clone(),
                    "a rate is between 0 and 1",
                ));
            }
            check_draws(file, column, file_format, runner_file, refusals);
            let unwritable =
                crate::generate::unwritable_codes(file, column, file_format, null_rate);
            if !unwritable.is_empty() {
                refusals.push(Refusal::new(
                    "code_invalid",
                    at.clone(),
                    format!(
                        "the column's type or storage cannot hold the code(s) {}: if they are \
                         categories, set the binding's `type` to `text` in project_data.json \
                         and fetch again; else correct them where they are declared (the rules' \
                         `codes`, `codes_from` or `map`, or `manual.codes`)",
                        named_codes(&unwritable)
                    ),
                ));
            }
            if !column.special_values.is_empty()
                && let Err(refusal) =
                    dates::settle_special_values(&mut column.clone(), file_format, true, &at)
            {
                refusals.push(refusal);
            }
            check_date_precision(
                file,
                column,
                keys,
                &emitted_years,
                file_format,
                runner_file,
                refusals,
            );
            if let Some(separator) = &column.packed {
                check_packed(file, column, separator, file_format, refusals);
            }
            if !column.spell.is_empty() {
                check_spell(file, column, refusals);
            }
        }
    }
}

/// Whether `column` draws from a `Date` attribute in `rules_keys` (and has no other draw).
fn pool_date_ref<'a>(
    column: &'a SpecColumn,
    rules_keys: &BTreeMap<String, KeyPoolRules>,
) -> Option<(&'a str, &'a str)> {
    if column.attribute.is_some() || column.key.is_some() {
        return None;
    }
    let (pool_name, attr_name) = column
        .key_attribute
        .as_deref()
        .and_then(parse_key_attribute)?;
    matches!(
        rules_keys
            .get(pool_name)
            .and_then(|p| p.attributes.get(attr_name)),
        Some(PoolAttributeRules::Date { .. })
    )
    .then_some((pool_name, attr_name))
}

/// Whether date attribute `end_attr` in `pool` is guaranteed to be drawn on or after
/// `start_attr` (either the same attribute, or transitively via `after` edges).
fn pool_date_on_or_after(pool: &KeyPoolRules, end_attr: &str, start_attr: &str) -> bool {
    let mut cur = end_attr;
    let mut seen = BTreeSet::new();
    while seen.insert(cur) {
        if cur == start_attr {
            return true;
        }
        match pool.attributes.get(cur) {
            Some(PoolAttributeRules::Date { after: Some(prev) }) => cur = prev.as_str(),
            _ => return false,
        }
    }
    false
}

/// Resolve and apply `delivery.period` on an unfiltered file among sources eligible to
/// supply it (excluding sources that have a manifest `row_filter` on another file). When
/// a period column already draws from a compatible key-pool `Date` attribute, keep that
/// pool attribute as its sole draw (recording `encoding` so `check_date_precision` checks
/// it at both compile and generate) and verify endpoint ordering when `end_column` is set.
#[allow(clippy::too_many_arguments)]
fn apply_unfiltered_period(
    file: &mut SpecFile,
    column_meta: &[BuiltColumnMeta],
    column_origins: &[Origin],
    names: &ColumnNames,
    orig_name: &str,
    project_sources: &[&Source],
    row_filtered_sources: &BTreeSet<String>,
    rules_keys: &BTreeMap<String, KeyPoolRules>,
    matched_period_col: &mut BTreeSet<String>,
    matched_period_end: &mut BTreeSet<String>,
    refusals: &mut Vec<Refusal>,
) {
    let period_sources: Vec<&Source> = project_sources
        .iter()
        .copied()
        .filter(|s| !row_filtered_sources.contains(s.name()))
        .collect();
    let Some(&first_src) = period_sources.first() else {
        return;
    };
    let period = first_src.delivery().and_then(|d| d.period.as_ref());
    if period_sources
        .iter()
        .skip(1)
        .any(|s| s.delivery().and_then(|d| d.period.as_ref()) != period)
    {
        refusals.push(Refusal::new(
            "delivery_period_disagrees",
            orig_name.to_owned(),
            "the sources this file delivers state different delivery.period values: state the \
             same for each",
        ));
    }
    let Some(period) = period else {
        return;
    };
    let file_at = file.display_stem();
    let mut start_pool: Option<(String, String)> = None;
    let mut end_pool: Option<(String, String, String)> = None;
    let mut has_start = false;
    for ((column, meta), origin) in file.columns.iter_mut().zip(column_meta).zip(column_origins) {
        let is_column = |stated: &str| {
            period_sources
                .iter()
                .any(|s| names.is(s.name(), stated, &column.name, origin))
        };
        let target = if is_column(&period.column) {
            for s in &period_sources {
                matched_period_col.insert(s.name().to_owned());
            }
            has_start = true;
            Attribute::Year
        } else if period.end_column.as_deref().is_some_and(is_column) {
            for s in &period_sources {
                matched_period_end.insert(s.name().to_owned());
            }
            Attribute::YearEnd
        } else {
            continue;
        };
        if meta.stated_encoding {
            refusals.push(period_column_encoding(format!("{file_at}/{}", column.name)));
        }
        if let Some((pool_name, attr_name)) = pool_date_ref(column, rules_keys) {
            let pair = (pool_name.to_owned(), attr_name.to_owned());
            if target == Attribute::Year {
                start_pool = Some(pair);
            } else {
                end_pool = Some((pair.0, pair.1, column.name.clone()));
            }
            column.encoding = Some(period.encoding);
            continue;
        }
        if let Some(existing) = column.attribute
            && existing != target
        {
            refusals.push(Refusal::new(
                "key_column_conflict",
                format!("{file_at}/{}", column.name),
                "delivery.period column also has another attribute (such as unit_key or a rule \
                 attribute)",
            ));
        } else {
            column.attribute = Some(target);
            column.encoding = Some(period.encoding);
        }
    }
    // Validate endpoint ordering when the end column draws from a key-pool date attribute:
    // the start column must draw from an earlier or equal date attribute of the same pool
    // (whereas `Attribute::YearEnd` always draws the last day of the year, >= any start in
    // that year).
    if has_start && let Some((end_pool_name, end_attr, end_col_name)) = end_pool {
        let ordered = start_pool
            .as_ref()
            .is_some_and(|(start_pool_name, start_attr)| {
                start_pool_name == &end_pool_name
                    && rules_keys
                        .get(&end_pool_name)
                        .is_some_and(|pool| pool_date_on_or_after(pool, &end_attr, start_attr))
            });
        if !ordered {
            refusals.push(Refusal::new(
                "period_order_invalid",
                format!("{file_at}/{end_col_name}"),
                format!(
                    "delivery.period end_column {end_col_name:?} draws from key pool attribute \
                     \"{end_pool_name}.{end_attr}\", which is not ordered on or after the start \
                     column's date: link it with `after` in the same pool, or remove the pool \
                     attribute from end_column"
                ),
            ));
        }
    }
}

/// `stored.date_encoding` on a column `delivery.period.encoding` states.
pub(crate) fn period_column_encoding(at: String) -> Refusal {
    Refusal::new(
        "date_encoding_period_column",
        at,
        "delivery.period.encoding states how the period column is written: remove the \
         binding's stored.date_encoding",
    )
}

/// Whether `key` in a period column's `map` can be produced for any year in `years`
/// under `encoding`.
fn period_key_reachable(key: &str, encoding: Option<Encoding>, years: &BTreeSet<i32>) -> bool {
    let year_ok = |s: &str| s.parse::<i32>().is_ok_and(|y| years.contains(&y));
    match encoding {
        Some(Encoding::Yyyymm) => {
            key.len() == 6
                && key.bytes().all(|b| b.is_ascii_digit())
                && year_ok(&key[..4])
                && matches!(key[4..6].parse::<u8>(), Ok(1..=12))
        }
        Some(Encoding::Yyyymmdd) => {
            key.len() == 8
                && key.bytes().all(|b| b.is_ascii_digit())
                && year_ok(&key[..4])
                && reg_core::iso_day_number(&format!("{}-{}-{}", &key[..4], &key[4..6], &key[6..8]))
                    .is_some()
        }
        Some(Encoding::Date) => reg_core::iso_day_number(key).is_some() && year_ok(&key[..4]),
        Some(Encoding::Year) | None => year_ok(key),
    }
}

/// Whether `column` in `format` can hold the dates of `years` written in `encoding`
/// accurately (independently of `column.map`); `native_ok`: a native date or datetime
/// column holds them too.
fn date_storage_holds(
    column: &SpecColumn,
    kind: Kind,
    years: &[i32],
    format: ExtractFormat,
    encoding: Encoding,
    native_ok: bool,
) -> bool {
    match kind {
        Kind::Date | Kind::DateTime => native_ok,
        Kind::Bool => false,
        _ => {
            (kind == Kind::Text || encoding != Encoding::Date)
                && years.iter().all(|&y| {
                    let last = dates::spell(crate::population::last_day(y), encoding);
                    crate::generate::holds_exact(column, format, &last)
                })
        }
    }
}

/// A period column's encoding, and every mapped value it can reach, against its storage.
fn check_period_precision(
    column: &SpecColumn,
    kind: Kind,
    years: &[i32],
    format: ExtractFormat,
    at: String,
    refusals: &mut Vec<Refusal>,
) {
    let storage_ok = date_storage_holds(
        column,
        kind,
        years,
        format,
        column.encoding.unwrap_or(Encoding::Year),
        matches!(column.encoding, None | Some(Encoding::Date)),
    );
    let map_ok =
        if !storage_ok || matches!(kind, Kind::Date | Kind::DateTime) || column.map.is_empty() {
            true
        } else {
            let mut reachable: BTreeSet<i32> = years.iter().copied().collect();
            for range in &column.spell {
                if let Some(y) = range
                    .from
                    .as_deref()
                    .and_then(|s| s.get(..4))
                    .and_then(|s| s.parse::<i32>().ok())
                {
                    reachable.insert(y);
                }
            }
            column
                .map
                .iter()
                .filter(|(k, _)| period_key_reachable(k, column.encoding, &reachable))
                .all(|(_, v)| crate::generate::holds_exact(column, format, v))
        };
    if !storage_ok || !map_ok {
        let encoding = column.encoding.map_or("year", Encoding::as_str);
        refusals.push(Refusal::new(
            "period_encoding_incompatible",
            at,
            format!(
                "period encoding `{encoding}` cannot be held accurately by this column's \
                 storage type in `{}` format: fix delivery.period.encoding or stored.type",
                format.as_str()
            ),
        ));
    }
}

/// Shared date/period precision check at both `compile` and `check_spec`:
/// - `Year` / `YearEnd`: checks encoding compatibility against storage independently of
///   `column.map`, plus every reachable mapped value (`period_encoding_incompatible`).
/// - `key_attribute` pointing to a `SpecPoolAttribute::Date` with `column.encoding`:
///   checks storage against `encoding` (`period_encoding_incompatible`).
/// - `BirthDate` / `DeathDate`: checks that native date or numeric/text storage holds
///   `column.encoding` (`YYYYMMDD` without one) accurately (`date_storage_incompatible`).
/// - A drawn date (an `encoding` and no other source of values): checks that the
///   storage holds it (`date_encoding_incompatible`).
fn check_date_precision(
    file: &SpecFile,
    column: &SpecColumn,
    keys: &BTreeMap<String, SpecKeyPool>,
    emitted_years: &[i32],
    format: ExtractFormat,
    runner_file: bool,
    refusals: &mut Vec<Refusal>,
) {
    let Ok(kind) = Kind::of(column, format) else {
        return;
    };
    let years = if column.years.is_empty() {
        emitted_years
    } else {
        &column.years
    };
    let at = || format!("{}/{}", file.display_stem(), column.name);

    if matches!(column.attribute, Some(Attribute::Year | Attribute::YearEnd)) {
        check_period_precision(column, kind, years, format, at(), refusals);
        return;
    }

    if matches!(
        column.attribute,
        Some(Attribute::BirthDate | Attribute::DeathDate)
    ) {
        let encoding = column.encoding.unwrap_or(Encoding::Yyyymmdd);
        if !date_storage_holds(column, kind, years, format, encoding, true) {
            let fix = if runner_file {
                "give the binding a compatible `type` override (e.g. `date`, `integer` or \
                 `text`) in project_data.json or choose a different column rule"
            } else {
                "change stored.type (e.g. `date`, `int32` or `text`) or remove stored.type"
            };
            refusals.push(Refusal::new(
                "date_storage_incompatible",
                at(),
                format!(
                    "date attribute cannot be held accurately as `{}` by this column's \
                     storage type in `{}` format: {fix}",
                    encoding.as_str(),
                    format.as_str()
                ),
            ));
        }
        return;
    }

    if let (Some(encoding), Some(reference)) = (column.encoding, column.key_attribute.as_deref())
        && let Some((pool_name, attr_name)) = parse_key_attribute(reference)
        && matches!(
            keys.get(pool_name)
                .and_then(|p| p.attributes.get(attr_name)),
            Some(SpecPoolAttribute::Date { .. })
        )
    {
        let native_ok = encoding == Encoding::Date;
        if !date_storage_holds(column, kind, years, format, encoding, native_ok) {
            refusals.push(Refusal::new(
                "period_encoding_incompatible",
                at(),
                format!(
                    "date encoding `{}` cannot be held accurately by key pool date attribute \
                     {reference:?} in this column's storage and `{}` format: fix \
                     delivery.period.encoding or stored.type",
                    encoding.as_str(),
                    format.as_str()
                ),
            ));
        }
        return;
    }

    if let Some(encoding) = column.encoding
        && column.key.is_none()
        && column.key_attribute.is_none()
        && column.attribute.is_none()
        && column.codes.is_empty()
        && !column.identifier
        && !dates::encoding_holds(column, format, encoding)
    {
        refusals.push(Refusal::new(
            "date_encoding_incompatible",
            at(),
            format!(
                "date encoding `{}` cannot be written to this column's storage in `{}` \
                 format",
                encoding.as_str(),
                format.as_str()
            ),
        ));
    }
}

/// A spell column's ranges bound valid days, `from` on or before `to`
/// (`spell_range_invalid`): a bound read as open would widen the range. Every file year
/// has a range a spell starting in it can overlap (`spell_year`).
fn check_spell(file: &SpecFile, column: &SpecColumn, refusals: &mut Vec<Refusal>) {
    let at = || format!("{}/{}", file.display_stem(), column.name);
    let day = |bound: &Option<String>| bound.as_deref().map(reg_core::iso_day_number);
    for range in &column.spell {
        let (from, to) = (day(&range.from), day(&range.to));
        let valid = from.is_none_or(|d| d.is_some()) && to.is_none_or(|d| d.is_some());
        if !valid || matches!((from, to), (Some(Some(f)), Some(Some(t))) if f > t) {
            refusals.push(Refusal::new(
                "spell_range_invalid",
                at(),
                format!(
                    "the spell range {} to {} is not two ISO days, the first on or before \
                     the second: save the materialize answer again and compile",
                    range.from.as_deref().unwrap_or("(open)"),
                    range.to.as_deref().unwrap_or("(open)"),
                ),
            ));
            return;
        }
    }
    if let Some(year) = file
        .years
        .iter()
        .find(|&&y| crate::generate::spell_range(&column.spell, y).is_none())
    {
        refusals.push(Refusal::new(
            "spell_year",
            at(),
            format!(
                "the file holds {year}, after every spell range: no spell starting then \
                 overlaps the request, so the runner delivers none; compile again"
            ),
        ));
    }
}

/// A spec's code filter has the shape the project validator requires of a binding's:
/// at least one entry, each well formed ([`manifest::CodeFilter::entry_ok`]).
fn check_filter(file: &SpecFile, filter: &manifest::CodeFilter, refusals: &mut Vec<Refusal>) {
    let file_at = file.display_stem();
    if filter.codes.is_empty() && filter.prefixes.is_empty() {
        refusals.push(Refusal::new(
            "filter_empty",
            file_at.clone(),
            "the code filter needs at least one code or prefix",
        ));
    }
    if let Some(entry) = filter
        .codes
        .iter()
        .chain(&filter.prefixes)
        .find(|e| !manifest::CodeFilter::entry_ok(e))
    {
        refusals.push(Refusal::new(
            "filter_entry_invalid",
            file_at,
            format!(
                "the code filter entry {entry:?} is not a non-blank string of at most \
                 {} printable ASCII characters",
                manifest::CODE_ENTRY_MAX
            ),
        ));
    }
}

/// The runner's `filter_storage`: a filtered column whose storage the filter cannot select
/// exactly is refused, not mocked with rows the extract would not hold.
fn check_filter_storage(
    file: &SpecFile,
    filter: &manifest::CodeFilter,
    refusals: &mut Vec<Refusal>,
) {
    let storage = file
        .columns
        .iter()
        .find(|c| c.name == filter.column)
        .and_then(|c| c.storage.as_ref()?.dtype.as_deref());
    if let Some(sql) = storage
        && !manifest::CodeFilter::selects(sql, &filter.codes, &filter.prefixes)
    {
        refusals.push(Refusal::new(
            "filter_storage",
            file.display_stem(),
            format!(
                "the column {} is stored as {sql}, which the code filter cannot select: \
                 remove the filter or the entries it cannot hold",
                filter.column
            ),
        ));
    }
}

/// A column under a code filter draws only codes the filter keeps, and is never
/// missing, so that few generated rows fail the filter (the generator drops those). A
/// documented list with no kept code stays as it is: none of its rows survive, as none
/// of the runner's would. Without a list (no value set), it draws the filter's codes as
/// written and, under each prefix, the linked classification's codes ([`codes_under`]),
/// those its storage holds (none of `999` in a `tinyint`); with none left it draws as
/// without a filter, every row then dropped. A prefix with no such code is drawn as
/// written and returned.
fn admit(
    column: &mut SpecColumn,
    meta: &BuiltColumnMeta,
    filter: &manifest::CodeFilter,
    format: ExtractFormat,
    classified: &Classified,
) -> Vec<String> {
    let mut unlisted = Vec::new();
    if column.codes.is_empty() {
        let plain = |code: &String| Code {
            code: code.clone(),
            label: None,
            sentinel: false,
        };
        let mut codes: Vec<Code> = filter.codes.iter().map(plain).collect();
        for prefix in &filter.prefixes {
            let found = codes_under(prefix, column, meta, format, classified);
            if found.is_empty() {
                codes.push(plain(prefix));
                // A role or a key, not the codes, fixes what such a column draws.
                if column.attribute.is_none()
                    && column.key.is_none()
                    && column.key_attribute.is_none()
                {
                    unlisted.push(prefix.clone());
                }
            } else {
                codes.extend(found);
            }
        }
        let mut seen = BTreeSet::new();
        codes.retain(|c| {
            crate::generate::holds(column, format, &c.code) && seen.insert(c.code.clone())
        });
        column.codes = codes;
    } else {
        let integer = integer_filtered(column);
        if column.codes.iter().any(|c| filter.admits(&c.code, integer)) {
            column.codes.retain(|c| filter.admits(&c.code, integer));
        }
    }
    column.null_rate = Some(0.0);
    unlisted
}

/// The most specific codes under `prefix` in the classifications the column links, as the
/// delivery writes them (without dots where the catalog says so), no longer than the
/// column's length, and that it holds. A code another of them extends, or names as its
/// parent, is a level, not a delivered value (`F32` over `F320`, a block `F30-F39`).
fn codes_under(
    prefix: &str,
    column: &SpecColumn,
    meta: &BuiltColumnMeta,
    format: ExtractFormat,
    classified: &Classified,
) -> Vec<Code> {
    let width = column
        .storage
        .as_ref()
        .and_then(|s| s.length)
        .or(column.length)
        .and_then(|w| usize::try_from(w).ok())
        .filter(|w| *w > 0);
    let mut out = BTreeMap::new();
    for codes in meta
        .coded
        .iter()
        .flatten()
        .filter_map(|c| classified.get(c))
    {
        let fitting: BTreeMap<String, (&str, &ClassCode)> = codes
            .iter()
            .filter_map(|(code, info)| {
                let mut written = code.clone();
                if meta.undotted {
                    written.retain(|c| c != '.');
                }
                let fits = !info.sentinel
                    && written.starts_with(prefix)
                    && width.is_none_or(|w| written.chars().count() <= w)
                    && crate::generate::holds(column, format, &written);
                fits.then_some((written, (code.as_str(), info)))
            })
            .collect();
        let parents: BTreeSet<&str> = fitting
            .values()
            .filter_map(|(_, info)| info.parent.as_deref())
            .collect();
        // In sorted order a code's extensions follow it directly.
        let mut sorted = fitting.iter().peekable();
        while let Some((written, (code, info))) = sorted.next() {
            let extended = sorted
                .peek()
                .is_some_and(|(next, _)| next.starts_with(written.as_str()));
            if !extended && !parents.contains(code) {
                out.insert(written.clone(), info.label.clone());
            }
        }
    }
    out.into_iter()
        .map(|(code, label)| Code {
            code,
            label,
            sentinel: false,
        })
        .collect()
}

/// The warning on a filtered column drawn as the prefixes themselves.
fn prefix_warning(source: &str, column: &str, prefixes: &BTreeSet<String>) -> Warning {
    Warning {
        code: "prefix_codes_unavailable",
        at: format!("/sources/{source}/columns/{column}"),
        message: format!(
            "no codes are available under the filter prefix(es) {} of {column} in some or all \
             of its files, so the mock \
             draws the prefix itself there and code that selects longer codes is not tested: run \
             `reg-mock fetch` again, or, where the catalog links no classification with \
             codes under them, state the delivery's codes with `codes` or `codes_from` in \
             mock_rules.json",
            prefixes
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// Whether a code filter on `column` compares numbers: on integer or float held storage, or
/// without one on an integer type. simplify: a project's type override hides the held
/// storage, so a text variable overridden to integer compares as numbers; carry the
/// held family into the spec if such a filter ever matters.
pub(crate) fn integer_filtered(column: &SpecColumn) -> bool {
    match column.storage.as_ref().and_then(|s| s.dtype.as_deref()) {
        Some(sql) => manifest::CodeFilter::storage(sql) == Some(StorageFamily::Integer),
        None => column.dtype == ColumnType::Integer,
    }
}

#[cfg(test)]
mod tests {
    use reg_core::manifest::Storage;
    use reg_core::project::ColumnType;

    use super::resolve_type;

    // The #2071 precedence (G8/G10): a regression that let the held storage or the
    // catalog beat the project's override, or the catalog beat the storage, or that
    // generated a type mocks refuse, fails here.
    #[test]
    fn override_beats_storage_beats_catalog() {
        let int = Storage {
            dtype: Some("int".into()),
            length: None,
            precision: Some(10),
            scale: Some(0),
        };
        assert_eq!(
            resolve_type(Some(ColumnType::Text), Some(&int), Some("decimal")),
            Ok((ColumnType::Text, false))
        );
        assert_eq!(
            resolve_type(None, Some(&int), Some("text")),
            Ok((ColumnType::Integer, true))
        );
        assert_eq!(
            resolve_type(None, None, Some("date")),
            Ok((ColumnType::Date, false))
        );
        assert_eq!(resolve_type(None, None, None), Err("type_unknown"));
        assert_eq!(
            resolve_type(None, None, Some("geometry")),
            Err("type_unsupported")
        );
    }
}
