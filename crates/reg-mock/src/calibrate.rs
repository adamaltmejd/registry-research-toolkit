//! `calibrate`: the figures of an approved, gated `describe_data.R` package (published
//! aggregates, never rows) laid over the compiled current rules, as a draft
//! `mock_rules.json` (DESIGN.md, "Calibrate"). A field is replaced only where the package
//! publishes the figure; nothing suppressed is reconstructed.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use reg_core::manifest::Encoding;
use reg_core::project::{ExtractFormat, ProjectData, Unit};
use serde_json::Value;

use crate::compile::{
    Answers, Built, BuiltColumnMeta, ColumnNames, Origin, amount, check_quantiles, compile,
    compile_built, is_protected_column, resolve_column_quantiles,
};
use crate::dates;
use crate::generate::{Kind, Zero, eligible, from_text, holds, zero_code};
use crate::population::{Demography, Population};
use crate::rules::{ColumnRules, Rules};
use crate::spec::{
    Code, OTHER_WEIGHT_KEY, QuantileScale, Quantiles, Spec, SpecColumn, SpecFile, file_years,
    non_sentinel_codes, window,
};
use crate::{Refusal, Warning};

/// The `aggregates` schema version the package must state.
const SCHEMA_VERSION: u64 = 5;
/// The `format` of the export gate's receipt.
const RECEIPT_FORMAT: &str = "reg-export-gate/receipt";
/// The persons simulated to count who is eligible, and their seed.
const PERSONS: u64 = 100_000;
const SEED: u64 = 1;
/// Rows per person up to which a file holds one row per person (counts are perturbed).
const ONE_ROW: f64 = 1.01;
/// The date forms with an unknown part that `describe_dates` counts by name, each with
/// the special value that states it.
const DATE_FORMS: [(&str, &str); 4] = [
    ("YYYYMM00", "YYYYMM00"),
    ("YYYY-MM-00", "YYYYMM00"),
    ("YYYY0000", "YYYY0000"),
    ("YYYY-00-00", "YYYY0000"),
];

/// What the delivery covers, as the person states it: the package does not say.
#[derive(Clone, Copy)]
pub enum Covers {
    EveryResident,
    /// This many persons, taken to have Sweden's age structure in every year.
    Persons(u64),
}

/// A draft of the rules, and what it did not carry over or cannot state.
pub struct Calibrated {
    pub rules: Rules,
    pub notes: Vec<Warning>,
}

/// Lay `package`'s published figures over `rules`. `rules_dir` holds them and will hold the
/// draft, which must compile there. Without `covers` no `rows_per_unit.mean` is changed.
///
/// # Errors
///
/// `package_invalid` for a folder that is not a gated `describe` package, else what
/// [`compile`] refuses in the current rules or the draft.
pub fn calibrate(
    project: &Value,
    rules: &Rules,
    rules_dir: &Path,
    answers: &Answers,
    package: &Path,
    covers: Option<Covers>,
) -> Result<Calibrated, Vec<Refusal>> {
    let package = Package::load(package).map_err(|r| vec![r])?;
    let (spec, _, built, checked) = compile_built(project, rules, rules_dir, answers)?;
    let mut draft = rules.clone();
    let mut notes = Vec::new();
    columns(&spec, &built, &checked, &package, &mut draft, &mut notes);
    rows_per_unit(
        &spec, &built, &checked, &package, covers, &mut draft, &mut notes,
    );
    compile(project, &draft, rules_dir, answers)?;
    Ok(Calibrated {
        rules: draft,
        notes,
    })
}

/// A published count; `None` where the gate suppressed it.
type Count = Option<i64>;

fn add<K: Ord>(counts: &mut BTreeMap<K, Count>, key: K, n: Count) {
    counts
        .entry(key)
        .and_modify(|held| *held = held.zip(n).map(|(a, b)| a + b))
        .or_insert(n);
}

/// One column's figures in one source, its years summed.
#[derive(Clone, Default, PartialEq)]
struct Figures {
    /// `describe_present`: rows `missing`, `zero`, `value` and, in a number column, `unread`.
    present: BTreeMap<String, Count>,
    /// `describe_codes`: rows by code, the rest as `(other)`.
    codes: BTreeMap<String, Count>,
    /// `describe_dates`: rows by special value, date form or encoding.
    dates: BTreeMap<String, Count>,
    /// `describe_coverage`: a period column's rows by year.
    coverage: BTreeMap<i32, Count>,
    /// `quantiles.parquet`: `p10`, `p25`, `p50`, `p75`, `p90`.
    quantiles: Vec<[Option<f64>; 5]>,
}

impl Figures {
    fn add(&mut self, other: &Self) {
        for (held, new) in [
            (&mut self.present, &other.present),
            (&mut self.codes, &other.codes),
            (&mut self.dates, &other.dates),
        ] {
            for (key, &n) in new {
                add(held, key.clone(), n);
            }
        }
        for (&year, &n) in &other.coverage {
            add(&mut self.coverage, year, n);
        }
        self.quantiles.extend(&other.quantiles);
    }
}

/// One `describe_files` row.
struct FileFigures {
    /// The one year the file holds, else `None`.
    year: Option<i32>,
    /// Why it has no figures.
    status: Option<String>,
    rows: Count,
    persons: Count,
}

struct Package {
    /// The folder's name, for the draft's reasons.
    name: String,
    /// By source.
    files: BTreeMap<String, Vec<FileFigures>>,
    /// By source and column.
    columns: BTreeMap<(String, String), Figures>,
}

fn invalid(path: &Path, message: impl Into<String>) -> Refusal {
    Refusal::new("package_invalid", path.display().to_string(), message)
}

fn batches(path: &Path) -> Result<Vec<RecordBatch>, Refusal> {
    let unreadable = |e: &dyn std::fmt::Display| invalid(path, format!("unreadable Parquet: {e}"));
    let file = std::fs::File::open(path).map_err(|e| unreadable(&e))?;
    ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| unreadable(&e))?
        .build()
        .map_err(|e| unreadable(&e))?
        .map(|batch| batch.map_err(|e| unreadable(&e)))
        .collect()
}

fn typed<'a, A: Array + 'static>(
    batch: &'a RecordBatch,
    name: &str,
    path: &Path,
) -> Result<&'a A, Refusal> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<A>())
        .ok_or_else(|| {
            invalid(
                path,
                format!("column {name} is missing or not of the schema's type"),
            )
        })
}

fn text(array: &StringArray, row: usize) -> Option<&str> {
    array.is_valid(row).then(|| array.value(row))
}

fn int(array: &Int64Array, row: usize) -> Count {
    array.is_valid(row).then(|| array.value(row))
}

impl Package {
    /// The package's figures. The import step checked its hashes against the receipt
    /// (the `project-data` skill), so only the receipt's format and schema are read here.
    fn load(dir: &Path) -> Result<Self, Refusal> {
        let receipt = dir.join("receipt.json");
        let stated: Value = std::fs::read(&receipt)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .ok_or_else(|| {
                invalid(
                    &receipt,
                    "no readable receipt.json: name the folder of a gated export",
                )
            })?;
        if stated["format"] != RECEIPT_FORMAT
            || stated["schema"]["name"] != "aggregates"
            || stated["schema"]["version"] != SCHEMA_VERSION
        {
            return Err(invalid(
                &receipt,
                format!(
                    "not the export gate's receipt for the `aggregates` schema, version \
                     {SCHEMA_VERSION}"
                ),
            ));
        }
        let mut package = Self {
            name: dir
                .file_name()
                .map_or_else(String::new, |n| n.to_string_lossy().into_owned()),
            files: BTreeMap::new(),
            columns: BTreeMap::new(),
        };
        let counts = dir.join("counts.parquet");
        package.counts(&counts)?;
        if package.files.is_empty() {
            return Err(invalid(
                &counts,
                "no describe tables: name the folder of a describe_data.R export",
            ));
        }
        package.quantiles(&dir.join("quantiles.parquet"))?;
        Ok(package)
    }

    fn column(&mut self, source: &str, column: &str) -> &mut Figures {
        self.columns
            .entry((source.to_owned(), column.to_owned()))
            .or_default()
    }

    fn counts(&mut self, path: &Path) -> Result<(), Refusal> {
        for batch in batches(path)? {
            let string = |name| typed::<StringArray>(&batch, name, path);
            let number = |name| typed::<Int64Array>(&batch, name, path);
            let (table, g1, g2) = (string("table")?, string("group_1")?, string("group_2")?);
            let (g3, g4) = (string("group_3")?, string("group_4")?);
            let (year, persons, units) =
                (number("year")?, number("n_persons")?, number("n_units")?);
            for row in 0..batch.num_rows() {
                let year = int(year, row).and_then(|y| i32::try_from(y).ok());
                let rows = int(units, row);
                match (
                    text(table, row),
                    text(g1, row),
                    text(g2, row),
                    text(g3, row),
                ) {
                    (Some("describe_files"), _, Some(source), _) => {
                        self.files
                            .entry(source.to_owned())
                            .or_default()
                            .push(FileFigures {
                                year,
                                status: text(g4, row).map(str::to_owned),
                                rows,
                                persons: int(persons, row),
                            });
                    }
                    (Some("describe_present"), Some(source), Some(column), Some(group)) => {
                        add(
                            &mut self.column(source, column).present,
                            group.to_owned(),
                            rows,
                        );
                    }
                    (Some("describe_codes"), Some(source), Some(column), Some(code)) => {
                        add(
                            &mut self.column(source, column).codes,
                            code.to_owned(),
                            rows,
                        );
                    }
                    (Some("describe_dates"), Some(source), Some(column), Some(group)) => {
                        add(
                            &mut self.column(source, column).dates,
                            group.to_owned(),
                            rows,
                        );
                    }
                    (Some("describe_coverage"), Some(source), Some(column), _) => {
                        if let Some(year) = year {
                            add(&mut self.column(source, column).coverage, year, rows);
                        }
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    fn quantiles(&mut self, path: &Path) -> Result<(), Refusal> {
        for batch in batches(path)? {
            let string = |name| typed::<StringArray>(&batch, name, path);
            let (table, g1) = (string("table")?, string("group_1")?);
            let variable = string("variable")?;
            let mut values = Vec::with_capacity(5);
            for name in ["p10", "p25", "p50", "p75", "p90"] {
                values.push(typed::<Float64Array>(&batch, name, path)?);
            }
            for row in 0..batch.num_rows() {
                if let (Some("describe"), Some(source), Some(column)) =
                    (text(table, row), text(g1, row), text(variable, row))
                {
                    let five = std::array::from_fn(|i| {
                        values[i].is_valid(row).then(|| values[i].value(row))
                    });
                    self.column(source, column).quantiles.push(five);
                }
            }
        }
        Ok(())
    }
}

/// One compiled column of one file.
#[derive(Clone, Copy)]
struct Held<'a> {
    file: &'a SpecFile,
    /// Its place among the files and in the file.
    at: (usize, usize),
    column: &'a SpecColumn,
    meta: &'a BuiltColumnMeta,
    refs: &'a [(String, Option<usize>)],
    /// Entered by hand: the project is the home of its codes.
    entered: bool,
    format: ExtractFormat,
}

/// A rules entry: a source and the column name the entry is written under.
type Slot = (String, String);

/// The columns that rules entries tie together: the entries that govern one column must
/// be equal, so they take one set of figures.
#[derive(Default)]
struct Group<'a> {
    /// Each `(source, column name)` and the name of its entry.
    names: BTreeMap<(String, String), String>,
    columns: Vec<Held<'a>>,
}

impl Group<'_> {
    fn slots(&self) -> BTreeSet<Slot> {
        self.names
            .iter()
            .map(|((source, _), key)| (source.clone(), key.clone()))
            .collect()
    }
}

/// The entry `source`'s rules govern `name` by: the one there is, else the one a column
/// of another case but the same variables already takes, else its own name.
fn entry_name(
    rules: &Rules,
    cases: &ColumnNames,
    taken: &BTreeSet<Slot>,
    source: &str,
    name: &str,
    origin: &Origin,
) -> String {
    let entries = rules.sources.get(source).map(|s| &s.columns);
    if entries.is_some_and(|e| e.contains_key(name)) {
        return name.to_owned();
    }
    let named = |stated: &&String| cases.is(source, stated, name, origin);
    entries
        .and_then(|e| e.keys().find(named))
        .or_else(|| {
            taken
                .iter()
                .filter(|(s, _)| s == source)
                .map(|(_, key)| key)
                .find(named)
        })
        .map_or_else(|| name.to_owned(), Clone::clone)
}

/// The groups, in the order of their first column. Also the `(source, column)` pairs of
/// the columns no source names (the runner's period column), which take no rules.
fn groups<'a>(
    spec: &Spec,
    built: &'a [Built],
    rules: &Rules,
) -> (Vec<Group<'a>>, BTreeSet<(String, String)>) {
    let cases = ColumnNames::new(built);
    let mut taken = BTreeSet::new();
    let mut groups: Vec<Group<'a>> = Vec::new();
    let mut unsourced = BTreeSet::new();
    for (f, b) in built.iter().enumerate() {
        let sources: BTreeSet<&String> = b.column_sources.iter().flatten().collect();
        for (c, column) in b.file.columns.iter().enumerate() {
            if b.column_sources[c].is_empty() {
                unsourced.extend(sources.iter().map(|&s| (s.clone(), column.name.clone())));
                continue;
            }
            let mut group = Group::default();
            for source in &b.column_sources[c] {
                let key = entry_name(
                    rules,
                    &cases,
                    &taken,
                    source,
                    &column.name,
                    &b.column_origins[c],
                );
                taken.insert((source.clone(), key.clone()));
                group
                    .names
                    .insert((source.clone(), column.name.clone()), key);
            }
            group.columns.push(Held {
                file: &b.file,
                at: (f, c),
                column,
                meta: &b.column_meta[c],
                refs: &b.column_refs[c],
                entered: b.manual.contains(&column.name),
                format: b.file.effective_format(spec.format),
            });
            let slots = group.slots();
            let (same, rest): (Vec<_>, Vec<_>) = groups
                .into_iter()
                .partition(|g| !g.slots().is_disjoint(&slots));
            for other in same {
                group.names.extend(other.names);
                group.columns.extend(other.columns);
            }
            groups = rest;
            groups.push(group);
        }
    }
    for group in &mut groups {
        group.columns.sort_by_key(|c| c.at);
    }
    groups.sort_by_key(|g| g.columns[0].at);
    (groups, unsourced)
}

/// The figures of a group's entries: `Err` when two entries' figures differ.
fn group_figures(group: &Group<'_>, package: &Package) -> Result<Figures, ()> {
    let mut by_slot: BTreeMap<Slot, Figures> = BTreeMap::new();
    for ((source, name), key) in &group.names {
        if let Some(figures) = package.columns.get(&(source.clone(), name.clone())) {
            by_slot
                .entry((source.clone(), key.clone()))
                .or_default()
                .add(figures);
        }
    }
    let mut all = by_slot.into_values();
    let first = all.next().unwrap_or_default();
    if all.any(|other| other != first) {
        return Err(());
    }
    Ok(first)
}

fn note(code: &'static str, at: impl Into<String>, message: impl Into<String>) -> Warning {
    Warning {
        code,
        at: at.into(),
        message: message.into(),
    }
}

/// Carry each column's figures into the draft's column rules.
fn columns(
    spec: &Spec,
    built: &[Built],
    project: &ProjectData,
    package: &Package,
    draft: &mut Rules,
    notes: &mut Vec<Warning>,
) {
    let current = draft.clone();
    let (groups, mut matched) = groups(spec, built, &current);
    let mut pooled = false;
    for group in &groups {
        matched.extend(group.names.keys().cloned());
        let slots = group.slots();
        let (source, key) = slots.first().expect("a sourced column");
        let at = format!("/sources/{source}/columns/{key}");
        let Ok(figures) = group_figures(group, package) else {
            notes.push(note(
                "not_carried",
                at,
                "the sources sharing this column's rules have different figures",
            ));
            continue;
        };
        if figures == Figures::default() {
            continue;
        }
        date_notes(group, &figures, &at, notes);
        if let Some(why) = not_drawn_by_rules(group) {
            notes.push(note("not_carried", at, why));
            continue;
        }
        let base = slots
            .iter()
            .find_map(|(s, k)| current.sources[s].columns.get(k))
            .cloned()
            .unwrap_or_default();
        let files = built
            .iter()
            .filter(|b| {
                b.column_sources
                    .iter()
                    .flatten()
                    .any(|s| slots.iter().any(|(own, _)| own == s))
            })
            .count();
        let carried = Carry {
            project,
            group,
            figures: &figures,
            files,
            at: &at,
            notes: &mut *notes,
        }
        .rules(&base);
        if carried != base {
            pooled |= carried.weights != base.weights || carried.quantiles != base.quantiles;
            for (source, key) in slots {
                draft
                    .sources
                    .get_mut(&source)
                    .expect("compile checked the sources")
                    .columns
                    .insert(key, carried.clone());
            }
        }
    }
    for (source, column) in package.columns.keys() {
        if !matched.contains(&(source.clone(), column.clone())) {
            notes.push(note(
                "not_carried",
                format!("/sources/{source}/columns/{column}"),
                "the package's column matches no compiled column",
            ));
        }
    }
    let years: BTreeSet<i32> = built.iter().flat_map(|b| b.file.years.clone()).collect();
    if pooled && years.len() > 1 {
        notes.push(note(
            "pooled_years",
            "/sources",
            "codes and number quantiles are the described years pooled: the mock draws them in \
             every year",
        ));
    }
}

/// Why no column rule shapes the group's values, when none does.
fn not_drawn_by_rules(group: &Group<'_>) -> Option<&'static str> {
    group.columns.iter().find_map(|held| {
        let column = held.column;
        if column.attribute.is_some() {
            Some("a unit attribute or period, set by the population and the row's year")
        } else if column.key.is_some() || column.key_attribute.is_some() {
            Some("drawn from a key pool")
        } else if column.packed.is_some() {
            Some("a packed column")
        } else if held.meta.protected || is_protected_column(column) {
            Some("an identifier or key column")
        } else {
            None
        }
    })
}

/// How `describe_dates` names the special values `held` states.
fn special_names(held: &Held<'_>) -> BTreeSet<String> {
    let native = Kind::of(held.column, held.format).is_ok_and(dates::native);
    let encoding = if native {
        Some(Encoding::Date)
    } else {
        held.column.encoding
    };
    let mut names = BTreeSet::new();
    for code in &held.column.special_values {
        if code.bytes().all(|b| b.is_ascii_digit()) {
            names.insert(dates::special_text(code, 0, encoding));
        }
        names.extend(
            DATE_FORMS
                .iter()
                .filter(|(_, value)| value == code)
                .map(|(form, _)| (*form).to_owned()),
        );
    }
    names
}

/// The dates the mock does not write as the delivery does: unread ones and forms with an
/// unknown part that nothing states.
fn date_notes(group: &Group<'_>, figures: &Figures, at: &str, notes: &mut Vec<Warning>) {
    // A share of a total with a suppressed cell in it would be overstated.
    let total: Option<i64> = figures.dates.values().copied().sum();
    let stated: BTreeSet<String> = group.columns.iter().flat_map(special_names).collect();
    for (name, &rows) in &figures.dates {
        let share = rows
            .zip(total)
            .map_or_else(|| "some".to_owned(), |(rows, total)| percent(rows, total));
        if name == "unread" {
            notes.push(note(
                "date_values",
                at,
                format!(
                    "{share} of its dates were unread: state the column's stored.date_encoding or \
                     stored.special_values in project_data.json"
                ),
            ));
        } else if let Some((_, value)) = DATE_FORMS.iter().find(|(form, _)| form == name)
            && !stated.contains(name)
        {
            notes.push(note(
                "date_values",
                at,
                format!(
                    "{share} of its dates are written {name}: add \"{value}\" to the column's \
                     stored.special_values in project_data.json"
                ),
            ));
        }
    }
}

#[allow(clippy::cast_precision_loss)]
fn percent(part: i64, total: i64) -> String {
    format!("{:.1}%", 100.0 * part as f64 / total as f64)
}

/// Four significant digits, as the gate rounds statistics.
fn significant(x: f64) -> f64 {
    format!("{x:.3e}").parse().expect("a formatted float")
}

/// The codes a group's published codes leave: the rows that are missing values, and how
/// many missing-value codes held them.
#[derive(Default)]
struct Missing {
    rows: i64,
    kinds: usize,
}

/// The catalog codes of a group's columns, one per value written, and where each value is.
fn merged_codes(
    columns: &[Held<'_>],
    value: &impl Fn(&str) -> String,
) -> (Vec<Code>, BTreeMap<String, usize>) {
    let mut list: Vec<Code> = Vec::new();
    let mut at_value: BTreeMap<String, usize> = BTreeMap::new();
    for code in columns.iter().flat_map(|c| &c.column.codes) {
        if let Some(&i) = at_value.get(&value(&code.code)) {
            list[i].sentinel |= code.sentinel;
        } else {
            at_value.insert(value(&code.code), list.len());
            list.push(code.clone());
        }
    }
    (list, at_value)
}

/// One group's figures, carried into its column rules.
struct Carry<'a> {
    project: &'a ProjectData,
    group: &'a Group<'a>,
    figures: &'a Figures,
    /// The files of the group's sources.
    files: usize,
    at: &'a str,
    notes: &'a mut Vec<Warning>,
}

impl Carry<'_> {
    fn note(&mut self, code: &'static str, message: impl Into<String>) {
        self.notes.push(note(code, self.at, message));
    }

    fn rules(mut self, base: &ColumnRules) -> ColumnRules {
        let mut rule = base.clone();
        let sentinels = self.codes(&mut rule);
        match sentinels {
            Some(sentinels) => self.rates(&mut rule, &sentinels),
            None => self.note(
                "not_carried",
                "a code count is suppressed: codes, weights and the missing rate are kept",
            ),
        }
        self.quantiles(&mut rule);
        rule
    }

    /// `weights`, and `codes` when a file of the column lacks a published code; returns
    /// the published rows of missing-value codes, `None` when a code's count is
    /// suppressed.
    #[allow(clippy::too_many_lines)]
    fn codes(&mut self, rule: &mut ColumnRules) -> Option<Missing> {
        let mut published = Vec::new();
        for (code, &rows) in &self.figures.codes {
            if code != OTHER_WEIGHT_KEY {
                published.push((code.as_str(), rows?));
            }
        }
        let columns = &self.group.columns;
        // A code is the value the column writes, so an integer column's `1` is the
        // catalog's `01`.
        let kind = Kind::of(columns[0].column, columns[0].format).ok();
        let value = |code: &str| {
            kind.and_then(|kind| from_text(code, kind))
                .map_or_else(|| format!("text {code}"), |cell| format!("{cell:?}"))
        };
        let held = |code: &str| columns.iter().all(|c| holds(c.column, c.format, code));
        let (mut list, mut at_value) = merged_codes(columns, &value);
        let mut chosen: Vec<(Code, i64)> = Vec::new();
        let mut unheld = Vec::new();
        for (code, rows) in published {
            let at = at_value.get(&value(code)).copied();
            let found = at.map_or_else(
                || Code {
                    code: code.to_owned(),
                    label: None,
                    sentinel: false,
                },
                |i| list[i].clone(),
            );
            if !held(&found.code) {
                unheld.push(code);
                continue;
            }
            if at.is_none() {
                at_value.insert(value(code), list.len());
                list.push(found.clone());
            }
            chosen.push((found, rows));
        }
        if !unheld.is_empty() {
            self.note(
                "not_carried",
                format!(
                    "the column's storage cannot hold the delivered codes {}",
                    unheld.join(", ")
                ),
            );
        }
        let mut missing = Missing::default();
        let mut weights: BTreeMap<String, i64> = BTreeMap::new();
        for (code, rows) in &chosen {
            if code.sentinel {
                missing.rows += rows;
                missing.kinds += 1;
            } else {
                *weights.entry(code.code.clone()).or_default() += rows;
            }
        }
        let complete = columns.iter().all(|c| {
            chosen
                .iter()
                .all(|(code, _)| c.column.codes.iter().any(|own| own.code == code.code))
        });
        if !complete {
            let lookup = rule.codes_from.as_ref();
            let home = lookup
                .map(|from| format!("the lookup file {}", from.file))
                .or_else(|| {
                    let entered = columns.iter().any(|c| c.entered);
                    entered.then(|| "manual.codes in project_data.json".to_owned())
                });
            if let Some(home) = home {
                let lacked: Vec<&str> = chosen
                    .iter()
                    .filter(|(code, _)| {
                        columns
                            .iter()
                            .any(|c| c.column.codes.iter().all(|own| own.code != code.code))
                    })
                    .map(|(code, _)| code.code.as_str())
                    .collect();
                self.note(
                    "not_carried",
                    format!(
                        "add these delivered codes to {home} and run again: {}",
                        lacked.join(", ")
                    ),
                );
                return Some(missing);
            }
            list.retain(|code| held(&code.code));
            rule.codes = Some(list);
            // A coded column takes no quantiles, and `min` only goes beside them.
            rule.quantiles = None;
            if let Some(min) = rule.min.take() {
                self.note(
                    "min_dropped",
                    format!("`min` {min} is dropped: the column is drawn from codes"),
                );
            }
        }
        match self.figures.codes.get(OTHER_WEIGHT_KEY) {
            // Absent is none; suppressed leaves every named code's share unknown.
            Some(None) => self.note(
                "not_carried",
                "the `(other)` count is suppressed: the weights are kept",
            ),
            other => self.weights(rule, &weights, other.copied().flatten()),
        }
        Some(missing)
    }

    /// The published rows by code as `weights`, with `(other)` where it can spread.
    fn weights(&mut self, rule: &mut ColumnRules, weights: &BTreeMap<String, i64>, other: Count) {
        let columns = &self.group.columns;
        #[allow(clippy::cast_precision_loss)]
        let mut shares: BTreeMap<String, f64> = weights
            .iter()
            .map(|(code, &rows)| (code.clone(), rows as f64))
            .collect();
        if let Some(other) = other {
            // `(other)` spreads over each file's codes that have no weight of their own.
            let unlisted =
                |codes: &[Code]| non_sentinel_codes(codes).any(|code| !weights.contains_key(code));
            let spreads = rule.codes.as_deref().map_or_else(
                || columns.iter().all(|c| unlisted(&c.column.codes)),
                unlisted,
            );
            if spreads {
                #[allow(clippy::cast_precision_loss)]
                shares.insert(OTHER_WEIGHT_KEY.to_owned(), other as f64);
            } else {
                let share = percent(other, other + weights.values().sum::<i64>());
                let so = if weights.is_empty() {
                    "its weights are kept"
                } else {
                    "the named codes are drawn that much too often"
                };
                self.note(
                    "dropped_share",
                    format!(
                        "{share} of its coded rows hold codes the package does not name, and the \
                         column has no other code to spread them over: {so}"
                    ),
                );
            }
        }
        if !shares.is_empty() {
            rule.weights = Some(shares);
            // A coded column's zeros are one of its weights.
            rule.zero_rate = None;
        }
    }

    /// How many of the columns' special values the dates hold, and their rows; `None` when
    /// one of those counts is suppressed.
    fn special_dates(&self) -> (usize, Option<i64>) {
        let columns = &self.group.columns;
        let names: BTreeSet<String> = columns.iter().flat_map(special_names).collect();
        let counts: Vec<Count> = names
            .iter()
            .filter_map(|name| self.figures.dates.get(name).copied())
            .collect();
        (counts.len(), counts.into_iter().sum())
    }

    /// Say how much of a number column `describe_present` could not read.
    fn unread_values(&mut self) {
        if let Some(&rows) = self.figures.present.get("unread") {
            // A share of a total with a suppressed cell in it would be overstated.
            let total: Option<i64> = self.figures.present.values().copied().sum();
            let share = rows
                .zip(total)
                .map_or_else(|| "some".to_owned(), |(rows, total)| percent(rows, total));
            self.note(
                "number_values",
                format!(
                    "{share} of its rows hold values that read as no number. The mock takes them \
                     for neither missing nor 0, and the quantiles leave them out. Where a text \
                     file writes a decimal comma, state delivery.layout.decimal (and separator) \
                     in project_data.json and describe again; else ask the data holder what the \
                     values are"
                ),
            );
        }
    }

    /// `null_rate` and `zero_rate` from `describe_present`, whose `missing` is SQL NULL
    /// alone: missing-value codes and special dates are missing too.
    fn rates(&mut self, rule: &mut ColumnRules, sentinels: &Missing) {
        if self.figures.present.is_empty() {
            return;
        }
        self.unread_values();
        let Some(counts) = self
            .figures
            .present
            .iter()
            .map(|(group, &rows)| Some((group.as_str(), rows?)))
            .collect::<Option<BTreeMap<_, _>>>()
        else {
            self.note(
                "not_carried",
                "a missing, zero or unread count is suppressed: null_rate and zero_rate are kept",
            );
            return;
        };
        let total: i64 = counts.values().sum();
        if total <= 0 {
            return;
        }
        let columns = &self.group.columns;
        let null = counts.get("missing").copied().unwrap_or(0);
        let mut zero = counts.get("zero").copied().unwrap_or(0);
        let (kinds, special) = self.special_dates();
        let kinds = sentinels.kinds + kinds;
        let mut missing = null + sentinels.rows;
        if zero > 0 && columns.iter().any(|c| c.column.encoding.is_some()) {
            if columns
                .iter()
                .all(|c| c.column.special_values.iter().any(|v| v == "0"))
            {
                missing += zero;
            } else {
                self.note(
                    "date_values",
                    format!(
                        "{} of its values are 0, which the mock does not write: add \"0\" to the \
                         column's stored.special_values in project_data.json",
                        percent(zero, total)
                    ),
                );
            }
            zero = 0;
        }
        #[allow(clippy::cast_precision_loss)]
        let share = |rows: i64| rows as f64 / total as f64;
        let mut zeros = 0.0;
        if zero > 0 {
            let drawn = columns.iter().all(|c| {
                let mut column = c.column.clone();
                if let Some(codes) = &rule.codes {
                    column.codes.clone_from(codes);
                }
                amount(&column) && !matches!(zero_code(c.file, &column, c.format), Zero::None)
            });
            if drawn {
                zeros = share(zero);
                rule.zero_rate = Some(significant(zeros));
            } else {
                self.note(
                    "not_carried",
                    format!(
                        "{} of its values are 0, and zero_rate does not apply to this column",
                        percent(zero, total)
                    ),
                );
            }
        } else if self.figures.codes.is_empty() {
            rule.zero_rate = None;
        }
        if let Some(special) = special {
            // `zero_rate` is drawn first, so the missing share is of the other rows.
            let rest = 1.0 - zeros;
            rule.null_rate = Some(if rest > 0.0 {
                significant((share(missing + special) / rest).min(1.0))
            } else {
                0.0
            });
        } else {
            self.note(
                "not_carried",
                "a special-date count is suppressed: null_rate is kept",
            );
        }
        if kinds > 0 && null > 0 {
            self.note(
                "missing_shape",
                "the delivery has both NULL and missing-value codes: the mock writes every \
                 missing draw as a code, never NULL",
            );
        }
        if kinds > 1 {
            self.note(
                "missing_shape",
                "the delivery has several missing-value codes: the mock draws them in equal \
                 shares",
            );
        }
    }

    fn quantiles(&mut self, rule: &mut ColumnRules) {
        let five = match self.figures.quantiles.as_slice() {
            [] => return,
            [five] => five,
            _ => {
                self.note(
                    "not_carried",
                    "the column's spellings have quantiles of their own: they are kept",
                );
                return;
            }
        };
        let [Some(p10), Some(p25), Some(p50), Some(p75), Some(p90)] = *five else {
            self.note(
                "not_carried",
                "a quantile is suppressed: the quantiles are kept",
            );
            return;
        };
        let quantiles = Quantiles {
            p10,
            p25,
            p50,
            p75,
            p90,
        };
        // A published p10 below `min` says the delivery goes lower than the rule did.
        let min = rule.min.filter(|&min| min <= p10);
        // What compile would refuse in any of the column's files.
        let mut refusals = Vec::new();
        let mut dated = false;
        for held in &self.group.columns {
            let mut column = held.column.clone();
            column.quantiles = Some(quantiles);
            column.min = min;
            column.quantile_scale = None;
            if let Some(codes) = &rule.codes {
                column.codes.clone_from(codes);
            }
            let at = held.file.display_stem();
            resolve_column_quantiles(
                self.project,
                &mut column,
                held.refs,
                held.meta,
                held.format,
                &at,
                &mut refusals,
            );
            check_quantiles(&column, held.format, &|| at.clone(), &mut refusals);
            dated |= column.quantile_scale == Some(QuantileScale::Date);
        }
        if let Some(refusal) = refusals.first() {
            let why = format!("quantiles are not carried: {}", refusal.message);
            self.note("not_carried", why);
        } else if dated && self.files > 1 {
            self.note(
                "not_carried",
                "date quantiles pool the described years, and the source has a file per year or \
                 part: each mock file draws days in its own year",
            );
        } else {
            rule.quantiles = Some(quantiles);
            if let (Some(old), None) = (rule.min, min) {
                self.note(
                    "min_dropped",
                    format!("`min` {old} is dropped: the published p10 {p10} is below it"),
                );
            }
            rule.min = min;
        }
    }
}

/// Who is eligible each year: a simulated population scaled to the persons the delivery
/// covers, SCB's yearly totals when that is every resident.
struct Eligibility {
    demography: Demography,
    population: Population,
    covers: Covers,
}

impl Eligibility {
    fn new(spec: &Spec, covers: Covers) -> Self {
        let demography = Demography::embedded();
        let (first, last) = window(&spec.files);
        let population = Population::simulate(&demography, SEED, PERSONS, first, last);
        Self {
            demography,
            population,
            covers,
        }
    }

    #[allow(clippy::cast_precision_loss)]
    fn persons(&self, file: &SpecFile, year: i32) -> f64 {
        let persons = &self.population.persons;
        let admitted = persons.iter().filter(|p| eligible(file, p, year)).count();
        let resident = persons.iter().filter(|p| p.resident(year)).count();
        let covered = match self.covers {
            Covers::EveryResident => self.demography.total(year),
            Covers::Persons(n) => n as f64,
        };
        admitted as f64 * covered / resident as f64
    }
}

/// A source's rows per eligible unit, and the sentence that shows it beside the
/// delivery's own figures.
struct Rows {
    mean: f64,
    reason: String,
    delivered: String,
}

fn rows_per_unit(
    spec: &Spec,
    built: &[Built],
    project: &ProjectData,
    package: &Package,
    covers: Option<Covers>,
    draft: &mut Rules,
    notes: &mut Vec<Warning>,
) {
    let eligibility = covers.map(|covers| Eligibility::new(spec, covers));
    let mut proposals: BTreeMap<&str, Result<Rows, String>> = project
        .sources
        .iter()
        .map(|source| {
            let name = source.name();
            let proposal = if draft.sources[name].rows_per_unit.per_key.is_some() {
                Err("its rows hang off a key pool, which the package does not count".to_owned())
            } else if source.unit() == Some(Unit::Firm) {
                Err("a firm source: the package does not say how many firms it covers".to_owned())
            } else if let Some(eligibility) = &eligibility {
                source_rows(spec, built, project, package, eligibility, name)
            } else {
                Err(
                    "what the delivery covers is not stated: run again with --persons national \
                     (every resident) or the number of persons it covers"
                        .to_owned(),
                )
            };
            (name, proposal)
        })
        .collect();
    // Sources that share a file share its rows, so compile takes one mean for them.
    let mut shared: Vec<BTreeSet<&str>> = Vec::new();
    for source in &project.sources {
        let mut group = BTreeSet::from([source.name()]);
        for b in built {
            let of_file: BTreeSet<&str> = b
                .column_sources
                .iter()
                .flatten()
                .map(String::as_str)
                .collect();
            if of_file.contains(source.name()) {
                group.extend(of_file);
            }
        }
        let (same, rest): (Vec<_>, Vec<_>) =
            shared.into_iter().partition(|g| !g.is_disjoint(&group));
        group.extend(same.into_iter().flatten());
        shared = rest;
        shared.push(group);
    }
    let mut carried = false;
    for group in shared {
        let means: BTreeSet<Option<u64>> = group
            .iter()
            .map(|s| proposals[s].as_ref().ok().map(|r| r.mean.to_bits()))
            .collect();
        let agree = means.len() == 1 && !means.contains(&None);
        for name in group {
            let at = format!("/sources/{name}/rows_per_unit");
            match proposals.remove(name).expect("a proposal per source") {
                Ok(rows) if agree => {
                    let stated = &mut draft
                        .sources
                        .get_mut(name)
                        .expect("compile checked the sources")
                        .rows_per_unit;
                    notes.push(note(
                        "rows_per_unit",
                        at,
                        format!("mean {} -> {}. {}", stated.mean, rows.mean, rows.delivered),
                    ));
                    stated.mean = rows.mean;
                    stated.reason = rows.reason;
                    carried = true;
                }
                Ok(_) => notes.push(note(
                    "not_carried",
                    at,
                    "it shares a file with a source whose mean differs or is unknown",
                )),
                Err(why) => notes.push(note("not_carried", at, why)),
            }
        }
    }
    if carried && let Some(Covers::Persons(n)) = covers {
        notes.push(note(
            "rows_per_unit",
            "/sources",
            format!(
                "the {n} persons are taken to have Sweden's age structure in every year: where \
                 they do not, as in a cohort of one age, set the means by hand"
            ),
        ));
    }
}

fn source_rows(
    spec: &Spec,
    built: &[Built],
    project: &ProjectData,
    package: &Package,
    eligibility: &Eligibility,
    source: &str,
) -> Result<Rows, String> {
    let described = package
        .files
        .get(source)
        .ok_or("the package has no describe_files row for it")?;
    if let Some(status) = described
        .iter()
        .filter_map(|f| f.status.as_deref())
        .find(|&s| s != "not_selected")
    {
        return Err(format!("a file of it has no figures ({status})"));
    }
    let chosen: Vec<&FileFigures> = described.iter().filter(|f| f.status.is_none()).collect();
    if chosen.is_empty() {
        return Err("none of its files was chosen for figures".to_owned());
    }
    let counted: Vec<(Option<i32>, i64, Count)> = chosen
        .iter()
        .map(|f| Some((f.year, f.rows?, f.persons)))
        .collect::<Option<_>>()
        .ok_or("a file of it has no published row count")?;

    let files: Vec<&Built> = built
        .iter()
        .filter(|b| b.column_sources.iter().flatten().any(|s| s == source))
        .collect();
    let last = window(&spec.files).1;
    let mut mock: Vec<(&SpecFile, i32)> = files
        .iter()
        .flat_map(|b| file_years(&b.file, last).into_iter().map(|y| (&b.file, y)))
        .collect();
    let (rows, basis) = if counted.iter().all(|(year, ..)| year.is_some()) {
        let held: BTreeSet<i32> = mock.iter().map(|&(_, y)| y).collect();
        let described: BTreeSet<i32> = counted
            .iter()
            .filter_map(|&(year, ..)| year)
            .filter(|y| held.contains(y))
            .collect();
        mock.retain(|(_, y)| described.contains(y));
        let rows = counted
            .iter()
            .filter(|(year, ..)| year.is_some_and(|y| described.contains(&y)))
            .map(|&(_, rows, _)| rows)
            .sum::<i64>();
        (rows, "")
    } else if let Some(coverage) = period_coverage(&files, project, package, source) {
        let years: BTreeSet<i32> = mock.iter().map(|&(_, y)| y).collect();
        let rows = years
            .iter()
            .map(|y| coverage.get(y).copied().flatten())
            .sum::<Option<i64>>()
            .ok_or("its period column's rows are not published for every year of the mock")?;
        (rows, ", rows by the year of its period column")
    } else {
        let rows = counted.iter().map(|&(_, rows, _)| rows).sum();
        (
            rows,
            ", taking every delivered row to fall in the mock's years",
        )
    };
    let person_years: f64 = mock
        .iter()
        .map(|&(file, year)| eligibility.persons(file, year))
        .sum();
    if rows <= 0 || person_years <= 0.0 {
        return Err("no delivered rows fall in the mock's years".to_owned());
    }
    #[allow(clippy::cast_precision_loss)]
    let mut mean = rows as f64 / person_years;
    #[allow(clippy::cast_precision_loss)]
    let one_row = counted
        .iter()
        .all(|&(_, rows, persons)| persons.is_some_and(|p| rows as f64 <= ONE_ROW * p as f64));
    if one_row {
        mean = mean.min(1.0);
    }
    let mean = significant(mean);
    let delivered = beside(&counted, &mock, eligibility, mean);
    let scaled = match eligibility.covers {
        Covers::EveryResident => "SCB's yearly totals".to_owned(),
        Covers::Persons(n) => format!("the {n} persons the delivery covers"),
    };
    Ok(Rows {
        mean,
        reason: format!(
            "calibrated from {}: {rows} delivered rows over {person_years:.0} eligible \
             person-years (a simulated population scaled to {scaled}){basis}",
            package.name
        ),
        delivered,
    })
}

/// The delivery's own rows per person and share of the eligible, beside the mock's.
fn beside(
    counted: &[(Option<i32>, i64, Count)],
    mock: &[(&SpecFile, i32)],
    eligibility: &Eligibility,
    mean: f64,
) -> String {
    let mut delivered = String::new();
    let persons: Option<i64> = counted.iter().map(|&(_, _, persons)| persons).sum();
    if let Some(persons) = persons.filter(|&p| p > 0) {
        let total: i64 = counted.iter().map(|&(_, rows, _)| rows).sum();
        #[allow(clippy::cast_precision_loss)]
        let each = total as f64 / persons as f64;
        delivered = format!("Delivered: {each:.2} rows per person with a row in a file");
        // A file's share of the eligible is of one year only.
        let shares: Vec<f64> = counted
            .iter()
            .filter_map(|&(year, _, persons)| {
                let &(file, _) = mock.iter().find(|&&(_, y)| Some(y) == year)?;
                #[allow(clippy::cast_precision_loss)]
                Some(persons? as f64 / eligibility.persons(file, year?))
            })
            .collect();
        if !shares.is_empty() {
            #[allow(clippy::cast_precision_loss)]
            let share = 100.0 * shares.iter().sum::<f64>() / shares.len() as f64;
            delivered = format!("{delivered}, {share:.1}% of the eligible in one");
        }
        delivered.push_str(". ");
    }
    format!(
        "{delivered}The mock: {:.1}% of the eligible with a row, {:.2} rows each",
        100.0 * mean.min(1.0),
        mean.max(1.0)
    )
}

/// The rows by year of the source's period column: the column that holds each row's
/// year, else `delivery.period`'s.
fn period_coverage<'a>(
    files: &[&Built],
    project: &ProjectData,
    package: &'a Package,
    source: &str,
) -> Option<&'a BTreeMap<i32, Count>> {
    let of = |name: &str| {
        package
            .columns
            .get(&(source.to_owned(), name.to_owned()))
            .map(|f| &f.coverage)
            .filter(|c| !c.is_empty())
    };
    files
        .iter()
        .flat_map(|b| &b.file.columns)
        .filter(|c| c.attribute == Some(crate::spec::Attribute::Year))
        .find_map(|c| of(&c.name))
        .or_else(|| {
            let source = project.sources.iter().find(|s| s.name() == source)?;
            of(&source.delivery()?.period.as_ref()?.column)
        })
}
