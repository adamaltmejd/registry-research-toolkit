//! The SCB metadata export: a zip of SCB's metadata tables as SQL Server `bcp -N`
//! native files (`<table>.bcp`), each with its XML format file (`<table>.xml`), read
//! from the archive as pinned. Row order carries nothing: SCB's exports reorder rows
//! between runs, and every table's first `OverforingsID` is a per-export row number,
//! not read.
//!
//! - `MonaMetaPlusReg`: one row per register version (a delivery), population
//!   and variable. A register (`RegisterId`) has variants (`RegVarID`, the tables) and
//!   versions (`RegVerID`, the releases); a version's name places it in time through
//!   the delivery-name grammar. Rows that differ only by population are one
//!   occurrence: the release lists its populations, the occurrence every row. A row
//!   with no `Kolumnnamn` documents the variable in that version without a column (a
//!   gap marker).
//! - `MonaMetaPlusVM`: the value sets, one row per (`CVID`, item); an item
//!   (`ItemId`) is a code and label of a value-set version (`Värdemängdsversion`) at a
//!   level. Each row of `MonaMetaPlusReg` names its `CVID`.
//! - `vMonaMetaPlusValueDates`: validity intervals per item. An item whose
//!   intervals are all closed, the latest `ValidTo` before its release's first day, is
//!   dropped (`ValidFrom` is ignored); undated items stay, and a set that would be
//!   left empty stands whole.
//! - `UnikaRegisterVariabler`: per register, variant, variable and column name,
//!   whether the column is sensitive (always or sometimes) and an identifier.
//! - `vMonaMetaPlusIdentifieringsvariabler`: the `VarId`s that are identifiers
//!   wherever they occur.
//! - `vMPTimeseries`: events (`Handelse`) on one entity (`Entitet`) named by `ID1`, and
//!   for a succession the entity `ID2` names. The config's `[timeseries]` maps each
//!   event to a series break, a notice or a succession and each entity to its endpoint
//!   kind; a
//!   succession becomes a `continues` link, or, where the config says so (between
//!   releases), a notice on the newer entity.
//!
//! A row's `VariabelRegister_Källa` names the register the variable is derived from:
//! one `derived_from` link to that register by name per (register, variable, text).
//!
//! An occurrence whose rows name different value sets states them per population, as
//! alternatives where one population's rows disagree; fields other rows disagree on are
//! recorded as conflicts. Where the rows state different operational definitions or
//! units, every one is kept ([`Occurrence::state_row_texts`]). A `CVID` holding only an uncoded marker (an item whose code,
//! version and level are one of the config's `uncoded` names) states that the column
//! carries no codes.
//!
//! Register handles are `r<RegisterId>`, release handles `r<RegVerID>`, table handles
//! the variant's name and source keys `v<VarId>`. A register's public name is a curated
//! `bind`, not reader config.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Read;
use std::path::Path;

use reg_frame::{
    Endpoint, Frame, Item, Link, Locator, Notice, Occurrence, Population, PopulationValueSet,
    Record, Register, Release, RowText, Table, ValueSet,
};
use serde::Deserialize;

use crate::names::Grammar;
use crate::{ReadError, ReadOutput, config, error, nonblank};

const REGISTERINFORMATION: &str = "MonaMetaPlusReg";
const VARDEMANGDER: &str = "MonaMetaPlusVM";
const UNIKA: &str = "UnikaRegisterVariabler";
const IDENTIFIERS: &str = "vMonaMetaPlusIdentifieringsvariabler";
const VALID_DATES: &str = "vMonaMetaPlusValueDates";
const TIMESERIES: &str = "vMPTimeseries";

/// `curation/readers/scb.toml`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// `Datatyp` → the frame's normalized type.
    pub types: BTreeMap<String, String>,
    /// Value-set versions that mark a column as carrying no codes (a number, free
    /// text) rather than listing any.
    pub uncoded: BTreeSet<String>,
    pub names: Grammar,
    pub timeseries: Timeseries,
}

/// `[timeseries]`: how a `vMPTimeseries` row reads. A row whose event or entity is
/// not mapped is left out and counted.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Timeseries {
    /// `Handelse` → what the row states.
    pub events: BTreeMap<String, Event>,
    /// `Entitet` → the entity its ids name.
    pub entities: BTreeMap<String, Entity>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Event {
    /// A notice on `ID1`'s entity: `<Handelse>: <Beskrivning>`.
    Notice,
    /// A series break on `ID1`'s entity: its `Beskrivning`, none where that only repeats
    /// the row's `Namn`.
    SeriesBreak,
    /// `ID1`'s entity takes over from `ID2`'s.
    Replaces,
    /// `ID2`'s entity takes over from `ID1`'s.
    ReplacedBy,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entity {
    /// The endpoint kind, which fixes the id space: `register` a `RegisterId`, `table`
    /// a `RegVarID`, `release` a `RegVerID`, `variable` a `VarId`.
    pub kind: Kind,
    /// What a succession between two such entities becomes.
    pub succession: Succession,
    /// The id is a `CVID` instead (a `variable` only): the variable of the one
    /// `MonaMetaPlusReg` row set that names it, in that row's register.
    #[serde(default)]
    pub cvid: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Register,
    Table,
    Release,
    Variable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Succession {
    /// A `continues` link from the newer entity to the older.
    Link,
    /// A notice on the newer entity: `continues <older entity's name>`, then the
    /// description after `: ` when stated.
    Notice,
}

impl Config {
    /// # Errors
    /// An unreadable or invalid config file.
    pub fn load(path: &Path) -> Result<Self, ReadError> {
        let config: Self = config(path)?;
        // A `CVID` names a variable in a release; read as anything else it would place
        // the event on an entity the id does not name.
        if let Some((name, _)) = config
            .timeseries
            .entities
            .iter()
            .find(|(_, e)| e.cvid && e.kind != Kind::Variable)
        {
            return Err(error(
                &path.display().to_string(),
                format!("[timeseries.entities] {name}: cvid needs kind = \"variable\""),
            ));
        }
        Ok(config)
    }
}

/// Read the export archive at `path` (named `name` in locators) of `provider`.
///
/// # Errors
/// An unreadable archive, a missing member or column, a format file this reader does not read, data that does not fit its format, or a
/// variant name two variants of one register share, each located at its member and
/// row.
///
/// # Panics
/// Never: every `CVID` row belongs to an occurrence read before it.
#[allow(clippy::too_many_lines)]
pub fn read(
    path: &Path,
    name: &str,
    provider: &str,
    config: &Config,
) -> Result<ReadOutput, ReadError> {
    let mut out = ReadOutput::default();
    let file = std::fs::File::open(path).map_err(|e| error(name, e.to_string()))?;
    let mut archive = zip::ZipArchive::new(file).map_err(|e| error(name, e.to_string()))?;
    let (mut reader, input) = open(&mut archive, name, REGISTERINFORMATION)?;
    let col = |c: &str| reader.column(c);
    out.files.push(input.clone());
    let register_id = col("RegisterId")?;
    let register_name = col("Registernamn")?;
    let register_purpose = col("Registersyfte")?;
    let variant_id = col("RegVarID")?;
    // SCB's `*namn` is the official long heading ("FEK Slutdata (lokal
    // verksamhetsenhet)"), `*rubrik` a short label ("FEK Slutdata (LVE)"). The table
    // is keyed and named by namn (maintainer ruling 2026-11-03); rubrik only fills in.
    let variant_name = col("Registervariantnamn")?;
    let variant_title = col("Registervariantrubrik")?;
    let variant_description = col("Registervariantbeskrivning")?;
    let version_id = col("RegVerID")?;
    let version_name = col("Registerversionnamn")?;
    let version_description = col("Registerversionbeskrivning")?;
    let population_name = col("Populationnamn")?;
    let population_definition = col("Populationdefinition")?;
    let population_day = col("Populationdatum")?;
    let var_id = col("VarId")?;
    let var_name = col("Variabelnamn")?;
    let var_definition = col("Variabeldefinition")?;
    let var_operational = col("VariabelOperationell_definition")?;
    let unit = col("Mattenhet")?;
    let column = col("Kolumnnamn")?;
    let dtype = col("Datatyp")?;
    let length = col("Datalängd")?;
    let source = col("VariabelRegister_Källa")?;

    let mut registers: BTreeMap<String, Register> = BTreeMap::new();
    // (RegisterId, RegVarID) → table; (RegisterId, folded variant name) → RegVarID.
    let mut tables: BTreeMap<(String, String), Table> = BTreeMap::new();
    let mut variant_names: BTreeMap<(String, String), String> = BTreeMap::new();
    let mut releases: BTreeMap<String, Release> = BTreeMap::new();
    let mut occurrences: BTreeMap<(String, String, String), Occurrence> = BTreeMap::new();
    // Each row's operational definition and unit, for the occurrences whose rows differ.
    let mut row_texts: BTreeMap<(String, String, String), Vec<RowText>> = BTreeMap::new();
    // The values of each field on which an occurrence's rows disagree.
    let mut row_values: BTreeMap<(String, String, String), BTreeMap<_, BTreeSet<_>>> =
        BTreeMap::new();
    let mut cvids: BTreeMap<(String, String, String), Rows> = BTreeMap::new();
    // (register handle, source key, source register text) → its first row.
    let mut derived: BTreeMap<(String, String, String), Locator> = BTreeMap::new();
    let cvid = col("CVID")?;
    while reader.next()? {
        let row = texts(&reader)?;
        let locator = Locator {
            input: input.clone(),
            at: format!("row={}", reader.row()),
        };
        let get = |c: usize| nonblank(&row[c]);
        let field = |c: usize, what: &str| {
            get(c).ok_or_else(|| error(&input, format!("{}: no {what}", locator.at)))
        };
        let rid = field(register_id, "RegisterId")?;
        let handle = format!("r{rid}");
        if !registers.contains_key(&rid) {
            registers.insert(
                rid.clone(),
                Register {
                    provider: provider.to_owned(),
                    register: handle.clone(),
                    name: get(register_name),
                    description: get(register_purpose),
                    from: None,
                    to: None,
                    locator: locator.clone(),
                },
            );
        }
        let vid = field(variant_id, "RegVarID")?;
        let table = get(variant_name).unwrap_or_else(|| vid.clone());
        let owner = variant_names
            .entry((rid.clone(), reg_core::fold_identity(&table)))
            .or_insert_with(|| vid.clone());
        if *owner != vid {
            return Err(error(
                &input,
                format!(
                    "{}: variants {owner} and {vid} of register {rid} share the name {table:?}",
                    locator.at
                ),
            ));
        }
        let stated = tables
            .entry((rid.clone(), vid.clone()))
            .or_insert_with(|| Table {
                role: None,
                cumulative: None,
                provider: provider.to_owned(),
                register: handle.clone(),
                table: table.clone(),
                name: get(variant_name).or_else(|| get(variant_title)),
                description: get(variant_description),
                from: None,
                to: None,
                cadence: None,
                locator: locator.clone(),
            });
        if reg_core::fold_identity(&stated.table) != reg_core::fold_identity(&table) {
            return Err(error(
                &input,
                format!(
                    "{}: variant {vid} of register {rid} is named {table:?} here and {:?} at {}",
                    locator.at, stated.table, stated.locator.at
                ),
            ));
        }
        let version = format!("r{}", field(version_id, "RegVerID")?);
        let release = releases.entry(version.clone()).or_insert_with(|| {
            let name = row[version_name].trim().to_owned();
            let parsed = config.names.parse(&name);
            let (from, to, grain) = match parsed.period {
                Some((from, to, grain)) => (Some(from), Some(to), Some(grain.to_owned())),
                None => (None, None, None),
            };
            Release {
                provider: provider.to_owned(),
                register: handle.clone(),
                table: table.clone(),
                release: version.clone(),
                name,
                description: get(version_description),
                from,
                to,
                grain,
                edition: parsed.edition.to_owned(),
                qualifier: parsed.qualifier,
                populations: Vec::new(),
                locator: locator.clone(),
            }
        });
        let population = get(population_name).map(|name| {
            let population = Population {
                name,
                definition: get(population_definition),
                // A range or no date states no one reference day.
                day: get(population_day).filter(|d| reg_core::iso_day_number(d).is_some()),
            };
            if let Some(i) = release.populations.iter().position(|p| *p == population) {
                i
            } else {
                release.populations.push(population);
                release.populations.len() - 1
            }
        });
        let key = format!("v{}", field(var_id, "VarId")?);
        if let Some(text) = get(source) {
            derived
                .entry((handle.clone(), key.clone(), text))
                .or_insert_with(|| locator.clone());
        }
        let spelling = row[column].trim().to_owned();
        let literal = get(dtype);
        let occurrence = Occurrence {
            role: None,
            long_format: None,
            row_key: None,
            provider: provider.to_owned(),
            register: handle,
            table,
            release: Some(version.clone()),
            column: spelling.clone(),
            source_key: key.clone(),
            from: None,
            to: None,
            label: get(var_name),
            definition: get(var_definition),
            operational_definition: get(var_operational),
            unit: get(unit),
            row_texts: Vec::new(),
            dtype: literal.map(|t| config.types.get(&t).cloned().unwrap_or(t)),
            // `-1` states no length.
            length: get(length)
                .and_then(|l| l.parse().ok())
                .filter(|&l: &i64| l > 0),
            date_encoding: None,
            valueset: None,
            classification: None,
            classification_windows: Vec::new(),
            population_valuesets: Vec::new(),
            coded: None,
            code_system: None,
            sensitive: None,
            source_sensitive: None,
            identifier: None,
            locator,
            also: Vec::new(),
            conflicts: Vec::new(),
            row_values: BTreeMap::new(),
            quality_note: None,
        };
        let family = |o: &Occurrence| {
            o.dtype
                .as_deref()
                .map(|t| {
                    reg_frame::dtype_info(t)
                        .map(|info| info.family)
                        .ok_or_else(|| {
                            error(
                                &o.locator.input,
                                format!("{}: unmapped dtype {t:?}", o.locator.at),
                            )
                        })
                })
                .transpose()
                .map(Option::flatten)
        };
        let occurrence_family = family(&occurrence)?;
        if let Some(c) = get(cvid) {
            let c = c
                .parse()
                .map_err(|_| error(&input, format!("{}: CVID {c:?}", occurrence.locator.at)))?;
            cvids
                .entry((version.clone(), key.clone(), spelling.clone()))
                .or_default()
                .push((population, c));
        }
        match occurrences.entry((version, key, spelling)) {
            std::collections::btree_map::Entry::Occupied(mut o) => {
                // Another row of the column-year: one occurrence. Text stays provisional;
                // compatible types widen and genuine disagreements are recorded.
                let text = |o: &Occurrence| RowText {
                    operational_definition: o.operational_definition.clone(),
                    unit: o.unit.clone(),
                };
                if text(o.get()) != text(&occurrence) {
                    row_texts
                        .entry(o.key().clone())
                        .or_insert_with(|| vec![text(o.get())])
                        .push(text(&occurrence));
                }
                // Before widening: the first differing row finds `first` as its row states it.
                for (field, first, next) in [
                    ("label", &o.get().label, &occurrence.label),
                    ("definition", &o.get().definition, &occurrence.definition),
                    ("dtype", &o.get().dtype, &occurrence.dtype),
                ] {
                    if first != next {
                        row_values
                            .entry(o.key().clone())
                            .or_default()
                            .entry(field)
                            .or_insert_with(|| BTreeSet::from([first.clone()]))
                            .insert(next.clone());
                    }
                }
                let first = o.get_mut();
                let first_family = family(first)?;
                let differs = [
                    ("label", first.label != occurrence.label),
                    ("definition", first.definition != occurrence.definition),
                    (
                        "operational_definition",
                        first.operational_definition != occurrence.operational_definition,
                    ),
                    ("unit", first.unit != occurrence.unit),
                    (
                        "dtype",
                        matches!((first_family, occurrence_family), (Some(a), Some(b)) if a != b),
                    ),
                ];
                for (field, differs) in differs {
                    if differs && !first.conflicts.iter().any(|f| f == field) {
                        first.conflicts.push(field.to_owned());
                    }
                }
                if first_family.is_none() && occurrence_family.is_some() {
                    first.dtype.clone_from(&occurrence.dtype);
                    first.length = occurrence.length;
                } else if first_family == occurrence_family {
                    first.dtype = reg_frame::widest_dtype(
                        first
                            .dtype
                            .as_deref()
                            .into_iter()
                            .chain(occurrence.dtype.as_deref()),
                    )
                    .map(str::to_owned);
                    first.length = first.length.max(occurrence.length);
                }
                first.conflicts.sort();
                first.also.push(occurrence.locator);
            }
            std::collections::btree_map::Entry::Vacant(v) => {
                v.insert(occurrence);
            }
        }
    }

    drop(reader);
    for (k, fields) in row_values {
        let o = occurrences.get_mut(&k).expect("rows of a read occurrence");
        // Dtypes of one family widen; only a disagreement is kept.
        o.row_values = fields
            .into_iter()
            .filter(|(field, _)| o.conflicts.iter().any(|c| c == field))
            .map(|(field, values)| (field.to_owned(), values))
            .collect();
    }
    for (k, rows) in row_texts {
        occurrences
            .get_mut(&k)
            .expect("rows of a read occurrence")
            .state_row_texts(&rows);
    }

    let needed: BTreeSet<u64> = cvids.values().flatten().map(|&(_, c)| c).collect();
    let validity = valid_dates(&mut archive, name)?;
    let lists = members(&mut archive, name, &needed, &mut out)?;
    let vs_input = format!("{name}/{VARDEMANGDER}");
    let mut sets: BTreeMap<Vec<u32>, Option<ValueSet>> = BTreeMap::new();
    let mut duplicated: BTreeSet<String> = BTreeSet::new();
    let mut expired = 0;
    // Cells holding a code and its label, and the value sets that had one.
    let mut merged: BTreeSet<String> = BTreeSet::new();
    let mut repaired: BTreeSet<String> = BTreeSet::new();
    for (k, rows) in &cvids {
        let release = &releases[&k.0];
        let period = release.from.as_ref().zip(release.to.as_ref());
        let mut hashes: Vec<(Option<usize>, Option<String>)> = Vec::new();
        let mut uncoded = true;
        for &(population, c) in rows {
            let members = lists.cvids.get(&c).map_or(&[][..], Vec::as_slice);
            let marks_no_codes = !members.is_empty()
                && members
                    .iter()
                    .all(|&m| lists.items[m as usize].uncoded(&config.uncoded));
            uncoded &= marks_no_codes;
            if marks_no_codes {
                hashes.push((population, None));
                continue;
            }
            // An item drops only when its validity has surely ended: it has dated
            // intervals, none open, and the latest ValidTo is before the release's
            // first day. ValidFrom is ignored (it often reads as the metadata entry
            // date); undated items stay.
            let mut valid: Vec<u32> = match period {
                Some((lo, _)) => members
                    .iter()
                    .copied()
                    .filter(|&m| {
                        let intervals = lists.items[m as usize]
                            .id
                            .and_then(|id| validity.get(&id))
                            .map_or(&[][..], Vec::as_slice);
                        let ends: Option<Vec<&str>> =
                            intervals.iter().map(Option::as_deref).collect();
                        ends.and_then(|ends| ends.into_iter().max())
                            .is_none_or(|latest| latest >= lo.as_str())
                    })
                    .collect(),
                None => members.to_vec(),
            };
            if valid.is_empty() && !members.is_empty() {
                expired += 1;
                valid = members.to_vec();
            }
            let set = sets.entry(valid.clone()).or_insert_with(|| {
                if valid.is_empty() {
                    return None;
                }
                let mut items: Vec<Item> = valid
                    .iter()
                    .map(|&m| {
                        let item = &lists.items[m as usize];
                        Item {
                            code: item.code.clone(),
                            label: item.label.clone(),
                            parent: None,
                        }
                    })
                    .collect();
                let split = split_merged_cells(&mut items, &mut merged);
                let codes: BTreeSet<&str> = items.iter().map(|i| i.code.as_str()).collect();
                let repeats = codes.len() < items.len();
                let mut set = ValueSet::new(
                    items,
                    None,
                    Locator {
                        input: vs_input.clone(),
                        at: format!("CVID={c}"),
                    },
                );
                // Every item's Värdemängdsversion is a name of the set.
                set.names = valid
                    .iter()
                    .map(|&m| lists.items[m as usize].version.clone())
                    .collect();
                if split {
                    repaired.insert(set.hash.clone());
                }
                if repeats {
                    duplicated.insert(set.hash.clone());
                }
                Some(set)
            });
            hashes.push((population, set.as_ref().map(|s| s.hash.clone())));
        }
        let o = occurrences
            .get_mut(k)
            .expect("every CVID row has its occurrence");
        if uncoded {
            o.coded = Some(false);
            continue;
        }
        // Rows that name different sets give their populations alternatives (F6),
        // a population with several rows possibly more than one.
        // Within one population, a marker row beside a coded row is not a second set.
        let coded: BTreeSet<Option<usize>> = hashes
            .iter()
            .filter(|(_, h)| h.is_some())
            .map(|(p, _)| *p)
            .collect();
        let pairs: BTreeSet<(Option<usize>, Option<String>)> = hashes
            .into_iter()
            .filter(|(p, h)| h.is_some() || !coded.contains(p))
            .collect();
        let distinct: BTreeSet<&Option<String>> = pairs.iter().map(|(_, h)| h).collect();
        if distinct.len() == 1 {
            o.valueset = pairs.into_iter().next().and_then(|(_, h)| h);
        } else {
            for (population, hash) in pairs {
                match (population, hash) {
                    (Some(population), Some(valueset)) => {
                        o.population_valuesets.push(PopulationValueSet {
                            population,
                            valueset,
                        });
                    }
                    (None, Some(_)) => out.warnings.push(format!(
                        "{}: {} names a value set for a row without a population; left out",
                        o.locator.at, o.column
                    )),
                    // A population whose rows name no codes has no value set.
                    (_, None) => {}
                }
            }
        }
    }
    // Index lists that differ can name equal content (equal codes and labels under
    // other ItemIds): one value set per hash.
    let mut by_hash: BTreeMap<String, ValueSet> = BTreeMap::new();
    for set in sets.into_values().flatten() {
        match by_hash.entry(set.hash.clone()) {
            std::collections::btree_map::Entry::Occupied(mut o) => {
                o.get_mut().names.extend(set.names);
            }
            std::collections::btree_map::Entry::Vacant(v) => {
                v.insert(set);
            }
        }
    }
    if expired > 0 {
        out.warnings.push(format!(
            "{vs_input}: {expired} rows name a value set with no item valid in their release's period; their whole set stands"
        ));
    }
    if !repaired.is_empty() {
        let cells: Vec<String> = merged.iter().map(|c| format!("{c:?}")).collect();
        out.warnings.push(format!(
            "{vs_input}: {} value sets hold a code and its label in one cell, split or dropped: {}",
            repaired.len(),
            cells.join(", ")
        ));
    }
    if !duplicated.is_empty() {
        out.warnings.push(format!(
            "{vs_input}: {} value sets repeat a code across levels; the first item of each code stands",
            duplicated.len()
        ));
    }
    out.files.push(vs_input);
    out.files.push(format!("{name}/{VALID_DATES}"));
    flags(&mut archive, name, &registers, &mut occurrences, &mut out)?;
    let surface = Surface::new(
        provider,
        &registers,
        &tables,
        &releases,
        &occurrences,
        &cvids,
    );
    let events = timeseries(&mut archive, name, &config.timeseries, &surface, &mut out)?;
    let links = derived.into_iter().map(|((register, key, text), locator)| {
        Record::Link(Link {
            kind: "derived_from".to_owned(),
            subject: Endpoint {
                key: Some(key),
                ..Endpoint::new("variable", provider, Some(&register))
            },
            object: Endpoint {
                register_name: Some(text),
                ..Endpoint::new("register", provider, None)
            },
            at: None,
            note: None,
            locator,
        })
    });

    let records = registers
        .into_values()
        .map(Record::Register)
        .chain(tables.into_values().map(Record::Table))
        .chain(releases.into_values().map(Record::Release))
        .chain(by_hash.into_values().map(Record::ValueSet))
        .chain(occurrences.into_values().map(Record::Occurrence))
        .chain(links)
        .chain(events)
        .collect();
    out.frame = Frame::new(records);
    Ok(out)
}

/// The sensitivity and identifier flags. `UnikaRegisterVariabler` states them per
/// register, variant, variable and column by name: a column is sensitive when it is
/// always or sometimes so. `vMonaMetaPlusIdentifieringsvariabler` adds its identifiers.
fn flags(
    archive: &mut zip::ZipArchive<std::fs::File>,
    name: &str,
    registers: &BTreeMap<String, Register>,
    occurrences: &mut BTreeMap<(String, String, String), Occurrence>,
    out: &mut ReadOutput,
) -> Result<(), ReadError> {
    type Key = (String, String, String, String);
    let names: BTreeMap<&str, &str> = registers
        .values()
        .filter_map(|r| Some((r.register.as_str(), r.name.as_deref()?)))
        .collect();
    let mut by_name: BTreeMap<Key, Vec<(String, String, String)>> = BTreeMap::new();
    for (k, o) in occurrences.iter() {
        if let (Some(&register), Some(label)) = (names.get(o.register.as_str()), &o.label) {
            let key = (
                register.to_owned(),
                reg_core::fold_identity(&o.table),
                label.clone(),
                reg_core::fold_identity(&o.column),
            );
            by_name.entry(key).or_default().push(k.clone());
        }
    }

    let (mut reader, input) = open(archive, name, UNIKA)?;
    let col = |c: &str| reader.column(c);
    let (register, variant, variable, column) = (
        col("Registernamn")?,
        col("Registervariantnamn")?,
        col("Variabelnamn")?,
        col("Kolumnnamn")?,
    );
    let (always, sometimes, identity) = (
        col("KansligVariabel")?,
        col("KansligVariabelIbland")?,
        col("Identitetsvariabel")?,
    );
    let mut unmatched = 0;
    while reader.next()? {
        let row = texts(&reader)?;
        let text = |c: usize| nonblank(&row[c]);
        let flag = |c: usize| {
            reader.int(c).map(|v| match v {
                Some(1) => Some(true),
                Some(0) => Some(false),
                _ => None,
            })
        };
        // `Option<bool>` orders None < Some(false) < Some(true): `max` lets a stated
        // flag win over an unstated one and `true` over `false`.
        let sensitive = flag(always)?.max(flag(sometimes)?);
        let identifier = flag(identity)?;
        let key = (
            text(register).unwrap_or_default(),
            reg_core::fold_identity(&text(variant).unwrap_or_default()),
            text(variable).unwrap_or_default(),
            reg_core::fold_identity(&text(column).unwrap_or_default()),
        );
        let Some(keys) = by_name.get(&key) else {
            unmatched += 1;
            continue;
        };
        for k in keys {
            let o = occurrences.get_mut(k).expect("indexed occurrence");
            // A column stated twice is flagged if either statement flags it.
            o.sensitive = o.sensitive.max(sensitive);
            o.source_sensitive = o.source_sensitive.max(sensitive);
            o.identifier = o.identifier.max(identifier);
        }
    }
    drop(reader);
    out.files.push(input.clone());
    if unmatched > 0 {
        out.warnings.push(format!(
            "{input}: {unmatched} rows name no documented column; their flags are left out"
        ));
    }

    identifiers(archive, name, occurrences, out)
}

/// `vMonaMetaPlusIdentifieringsvariabler`: the `VarId`s that are identifiers wherever they occur.
fn identifiers(
    archive: &mut zip::ZipArchive<std::fs::File>,
    name: &str,
    occurrences: &mut BTreeMap<(String, String, String), Occurrence>,
    out: &mut ReadOutput,
) -> Result<(), ReadError> {
    let (mut reader, input) = open(archive, name, IDENTIFIERS)?;
    let var = reader.column("VarID")?;
    let mut keys = BTreeSet::new();
    while reader.next()? {
        let id = id(&reader, var)?
            .ok_or_else(|| error(&input, format!("row={}: no VarID", reader.row())))?;
        keys.insert(format!("v{id}"));
    }
    let mut found = BTreeSet::new();
    for o in occurrences.values_mut() {
        if keys.contains(&o.source_key) {
            o.identifier = Some(true);
            found.insert(o.source_key.clone());
        }
    }
    out.files.push(input.clone());
    if found.len() < keys.len() {
        out.warnings.push(format!(
            "{input}: {} VarIDs {REGISTERINFORMATION} does not document",
            keys.len() - found.len()
        ));
    }
    Ok(())
}

/// An endpoint of `provider`'s register `register` (a handle).
fn endpoint(
    provider: &str,
    kind: &str,
    register: &str,
    table: Option<&str>,
    key: Option<&str>,
) -> Endpoint {
    Endpoint {
        table: table.map(str::to_owned),
        key: key.map(str::to_owned),
        ..Endpoint::new(kind, provider, Some(register))
    }
}

/// The export's entities by their ids, for `vMPTimeseries`. `RegVarID` and `RegVerID` are
/// unique across the export; a `VarId` is documented in each register that holds it.
struct Surface<'a> {
    provider: &'a str,
    /// `RegisterId` → register.
    registers: &'a BTreeMap<String, Register>,
    /// `RegVarID` → table.
    tables: BTreeMap<&'a str, &'a Table>,
    /// `r<RegVerID>` → release.
    releases: &'a BTreeMap<String, Release>,
    /// Source key → register handle → the first occurrence's label.
    variables: BTreeMap<&'a str, BTreeMap<&'a str, Option<&'a str>>>,
    /// `CVID` → the occurrences whose rows carry it: one for every `CVID` the export
    /// gives (its rows differ only in population).
    cvids: BTreeMap<u64, BTreeSet<&'a Occurrence>>,
}

impl<'a> Surface<'a> {
    fn new(
        provider: &'a str,
        registers: &'a BTreeMap<String, Register>,
        tables: &'a BTreeMap<(String, String), Table>,
        releases: &'a BTreeMap<String, Release>,
        occurrences: &'a BTreeMap<(String, String, String), Occurrence>,
        cvids: &BTreeMap<(String, String, String), Rows>,
    ) -> Self {
        let mut variables: BTreeMap<&str, BTreeMap<&str, Option<&str>>> = BTreeMap::new();
        for o in occurrences.values() {
            variables
                .entry(o.source_key.as_str())
                .or_default()
                .entry(o.register.as_str())
                .or_insert(o.label.as_deref());
        }
        let mut by_cvid: BTreeMap<u64, BTreeSet<&Occurrence>> = BTreeMap::new();
        for (key, rows) in cvids {
            let o = &occurrences[key];
            for &(_, c) in rows {
                by_cvid.entry(c).or_default().insert(o);
            }
        }
        Surface {
            provider,
            registers,
            tables: tables
                .iter()
                .map(|((_, vid), t)| (vid.as_str(), t))
                .collect(),
            releases,
            variables,
            cvids: by_cvid,
        }
    }

    /// The entities `id` names as `entity`: by `CVID` for an entity read that way, the
    /// one occurrence it names (none for a `CVID` the export does not give, or one whose
    /// rows name several occurrences), else by `ends`.
    fn named(&self, entity: Entity, id: &str) -> Vec<(Endpoint, String)> {
        if !entity.cvid {
            return self.ends(entity.kind, id);
        }
        let Some(found) = id.parse().ok().and_then(|c: u64| self.cvids.get(&c)) else {
            return vec![];
        };
        let [o] = found.iter().collect::<Vec<_>>()[..] else {
            return vec![];
        };
        let end = Endpoint {
            release: o.release.clone(),
            column: Some(o.column.clone()),
            ..endpoint(
                self.provider,
                "variable",
                &o.register,
                Some(&o.table),
                Some(&o.source_key),
            )
        };
        vec![(end, o.label.clone().unwrap_or_else(|| o.column.clone()))]
    }

    /// The entities `id` names as `kind`, each with its name: none for an id the export
    /// does not document, several for a `VarId` documented in several registers.
    fn ends(&self, kind: Kind, id: &str) -> Vec<(Endpoint, String)> {
        let p = self.provider;
        match kind {
            Kind::Register => self
                .registers
                .get(id)
                .map(|r| {
                    let name = r.name.clone().unwrap_or_else(|| r.register.clone());
                    (endpoint(p, "register", &r.register, None, None), name)
                })
                .into_iter()
                .collect(),
            Kind::Table => self
                .tables
                .get(id)
                .map(|t| {
                    let end = endpoint(p, "table", &t.register, Some(&t.table), None);
                    (end, t.table.clone())
                })
                .into_iter()
                .collect(),
            Kind::Release => self
                .releases
                .get(&format!("r{id}"))
                .map(|r| {
                    let end = endpoint(p, "release", &r.register, Some(&r.table), Some(&r.release));
                    (end, r.name.clone())
                })
                .into_iter()
                .collect(),
            Kind::Variable => {
                let key = format!("v{id}");
                self.variables
                    .get(key.as_str())
                    .into_iter()
                    .flatten()
                    .map(|(register, label)| {
                        let end = endpoint(p, "variable", register, None, Some(&key));
                        (end, label.map_or_else(|| key.clone(), str::to_owned))
                    })
                    .collect()
            }
        }
    }
}

/// `vMPTimeseries`: notices and successions, as `[timeseries]` maps them.
#[allow(clippy::too_many_lines)]
fn timeseries(
    archive: &mut zip::ZipArchive<std::fs::File>,
    name: &str,
    config: &Timeseries,
    surface: &Surface,
    out: &mut ReadOutput,
) -> Result<Vec<Record>, ReadError> {
    let (mut reader, input) = open(archive, name, TIMESERIES)?;
    let col = |c: &str| reader.column(c);
    let (named, event, description, entity, id1, id2) = (
        col("Namn")?,
        col("Handelse")?,
        col("Beskrivning")?,
        col("Entitet")?,
        col("ID1")?,
        col("ID2")?,
    );
    let mut records = Vec::new();
    let mut unmapped: BTreeMap<(&str, String), usize> = BTreeMap::new();
    let (mut unknown, mut unpaired) = (0, 0);
    while reader.next()? {
        let row = texts(&reader)?;
        let text = |c: usize| row[c].trim().to_owned();
        let locator = Locator {
            input: input.clone(),
            at: format!("row={}", reader.row()),
        };
        let (handelse, entitet) = (text(event), text(entity));
        let (Some(&ev), Some(&en)) = (config.events.get(&handelse), config.entities.get(&entitet))
        else {
            if !config.events.contains_key(&handelse) {
                *unmapped.entry(("Handelse", handelse)).or_default() += 1;
            }
            if !config.entities.contains_key(&entitet) {
                *unmapped.entry(("Entitet", entitet)).or_default() += 1;
            }
            continue;
        };
        let note = nonblank(&text(description));
        let first = surface.named(en, &text(id1));
        if first.is_empty() {
            unknown += 1;
            continue;
        }
        if ev == Event::SeriesBreak {
            let said = note
                .filter(|n| *n != text(named))
                .map(|n| n.replace("\r\n", "\n"));
            for (subject, _) in first {
                records.push(Record::Notice(Notice {
                    subject,
                    series_break: true,
                    at: None,
                    text: said.clone(),
                    locator: locator.clone(),
                }));
            }
            continue;
        }
        if ev == Event::Notice {
            let body = note.map_or_else(|| handelse.clone(), |n| format!("{handelse}: {n}"));
            for (subject, _) in first {
                records.push(Record::Notice(Notice {
                    subject,
                    series_break: false,
                    at: None,
                    text: Some(body.clone()),
                    locator: locator.clone(),
                }));
            }
            continue;
        }
        let second = surface.named(en, &text(id2));
        if second.is_empty() {
            unknown += 1;
            continue;
        }
        let (newer, older) = if ev == Event::Replaces {
            (first, second)
        } else {
            (second, first)
        };
        // One entity at each end pairs as stated; a `VarId` documented in several
        // registers pairs within each register that documents both.
        let pairs: Vec<_> = if newer.len() == 1 && older.len() == 1 {
            newer.into_iter().zip(older).collect()
        } else {
            newer
                .iter()
                .flat_map(|n| {
                    older
                        .iter()
                        .filter(|o| o.0.register == n.0.register)
                        .map(|o| (n.clone(), o.clone()))
                })
                .collect()
        };
        if pairs.is_empty() {
            unpaired += 1;
        }
        for ((subject, _), (object, older_name)) in pairs {
            records.push(match en.succession {
                Succession::Link => Record::Link(Link {
                    kind: "continues".to_owned(),
                    subject,
                    object,
                    at: None,
                    note: note.clone(),
                    locator: locator.clone(),
                }),
                Succession::Notice => Record::Notice(Notice {
                    subject,
                    series_break: false,
                    at: None,
                    text: Some(match &note {
                        Some(n) => format!("continues {older_name}: {n}"),
                        None => format!("continues {older_name}"),
                    }),
                    locator: locator.clone(),
                }),
            });
        }
    }
    drop(reader);
    out.files.push(input.clone());
    for ((column, value), n) in unmapped {
        out.warnings.push(format!(
            "{input}: {n} rows of {column} {value:?}, which [timeseries] does not map; left out"
        ));
    }
    if unknown > 0 {
        out.warnings.push(format!(
            "{input}: {unknown} rows name an id {REGISTERINFORMATION} does not document as their Entitet; left out"
        ));
    }
    if unpaired > 0 {
        out.warnings.push(format!(
            "{input}: {unpaired} successions name variables no register documents both of; left out"
        ));
    }
    Ok(records)
}

/// An item's validity end, unstated where blank: an inclusive ISO day.
type Validity = Option<String>;

/// An occurrence's rows: each one's population (an index into its release's) and CVID.
type Rows = Vec<(Option<usize>, u64)>;

type Member<'a> = crate::bcp::Table<zip::read::ZipFile<'a, std::fs::File>>;

/// The export table `table`: its format file `<table>.xml` read whole, its data
/// `<table>.bcp` streamed; and its input name for locators.
fn open<'a>(
    archive: &'a mut zip::ZipArchive<std::fs::File>,
    name: &str,
    table: &str,
) -> Result<(Member<'a>, String), ReadError> {
    let input = format!("{name}/{table}");
    let mut format = Vec::new();
    archive
        .by_name(&format!("{table}.xml"))
        .and_then(|mut m| Ok(m.read_to_end(&mut format)?))
        .map_err(|e| error(&input, format!("{table}.xml: {e}")))?;
    let data = archive
        .by_name(&format!("{table}.bcp"))
        .map_err(|e| error(&input, format!("{table}.bcp: {e}")))?;
    Ok((crate::bcp::Table::open(&format, data, &input)?, input))
}

/// The current row's columns as text, NULL as empty: the export's NULL and empty text
/// read alike everywhere this reader looks.
fn texts(reader: &Member<'_>) -> Result<Vec<String>, ReadError> {
    (0..reader.width())
        .map(|c| Ok(reader.text(c)?.map_or_else(String::new, |t| normalize(&t))))
        .collect()
}

/// Column `c` of the current row as a non-negative id; `None` for NULL.
fn id(reader: &Member<'_>, c: usize) -> Result<Option<u64>, ReadError> {
    reader
        .int(c)?
        .map(|v| {
            u64::try_from(v)
                .map_err(|_| error(reader.input(), format!("row={}: id {v}", reader.row())))
        })
        .transpose()
}

/// `ItemId` → its validity, unstated where NULL.
fn valid_dates(
    archive: &mut zip::ZipArchive<std::fs::File>,
    name: &str,
) -> Result<BTreeMap<u64, Vec<Validity>>, ReadError> {
    let (mut reader, input) = open(archive, name, VALID_DATES)?;
    let (item, to) = (reader.column("ItemID")?, reader.column("ValidTo")?);
    let mut dates = BTreeMap::new();
    while reader.next()? {
        let id = id(&reader, item)?
            .ok_or_else(|| error(&input, format!("row={}: no ItemID", reader.row())))?;
        dates
            .entry(id)
            .or_insert_with(Vec::new)
            .push(reader.date(to)?);
    }
    Ok(dates)
}

/// One value-set item, interned by its `ItemId` and text: the export reuses an `ItemId`
/// for different codes, even within one `CVID`.
struct ItemText {
    id: Option<u64>,
    version: String,
    level: String,
    code: String,
    label: Option<String>,
}

impl ItemText {
    fn uncoded(&self, names: &BTreeSet<String>) -> bool {
        self.code == self.version && self.code == self.level && names.contains(&self.code)
    }
}

/// The items of the needed `CVID`s, each kept once, and each `CVID`'s item indices.
struct Lists {
    items: Vec<ItemText>,
    cvids: BTreeMap<u64, Vec<u32>>,
}

/// Stream `MonaMetaPlusVM`, keeping the rows of the `needed` `CVID`s.
fn members(
    archive: &mut zip::ZipArchive<std::fs::File>,
    name: &str,
    needed: &BTreeSet<u64>,
    out: &mut ReadOutput,
) -> Result<Lists, ReadError> {
    let (mut reader, input) = open(archive, name, VARDEMANGDER)?;
    let col = |c: &str| reader.column(c);
    let (version, level, code, label, cvid, item) = (
        col("Värdemängdsversion")?,
        col("Värdemängdsnivå")?,
        col("Värdekod")?,
        col("Värdebenämning")?,
        col("CVID")?,
        col("ItemId")?,
    );
    let mut lists = Lists {
        items: Vec::new(),
        cvids: BTreeMap::new(),
    };
    // Keyed by the row's raw `ItemId` and text bytes (NULL as empty, as it reads), so
    // text is decoded once per spelling; spellings that read alike once trimmed are
    // one item.
    let mut index: HashMap<Vec<u8>, u32> = HashMap::new();
    let mut by_text: HashMap<(Option<u64>, [String; 4]), u32> = HashMap::new();
    let mut key = Vec::new();
    let mut without_id = 0;
    while reader.next()? {
        let c = id(&reader, cvid)?
            .ok_or_else(|| error(&input, format!("row={}: no CVID", reader.row())))?;
        if !needed.contains(&c) {
            continue;
        }
        let item_id = id(&reader, item)?;
        if item_id.is_none() {
            without_id += 1;
        }
        key.clear();
        for c in [item, version, level, code, label] {
            let raw = reader.raw(c).unwrap_or_default();
            let len = u32::try_from(raw.len()).expect("a field under 4 GiB");
            key.extend_from_slice(&len.to_le_bytes());
            key.extend_from_slice(raw);
        }
        let m = if let Some(&m) = index.get(key.as_slice()) {
            m
        } else {
            let text = |c: usize| -> Result<String, ReadError> {
                Ok(reader
                    .text(c)?
                    .map_or_else(String::new, |t| normalize(&t).trim().to_owned()))
            };
            let read = [text(version)?, text(level)?, text(code)?, text(label)?];
            let m = *by_text.entry((item_id, read.clone())).or_insert_with(|| {
                let [version, level, code, label] = read;
                lists.items.push(ItemText {
                    id: item_id,
                    version,
                    level,
                    code,
                    label: nonblank(&label),
                });
                u32::try_from(lists.items.len() - 1).expect("items fit in u32")
            });
            index.insert(key.clone(), m);
            m
        };
        lists.cvids.entry(c).or_default().push(m);
    }
    if without_id > 0 {
        out.warnings.push(format!(
            "{input}: {without_id} rows have no ItemId; their items are told apart by text and undated"
        ));
    }
    let missing = needed
        .iter()
        .filter(|c| !lists.cvids.contains_key(c))
        .count();
    if missing > 0 {
        out.warnings.push(format!(
            "{input}: {missing} CVIDs {REGISTERINFORMATION} names have no rows"
        ));
    }
    for members in lists.cvids.values_mut() {
        members.sort_unstable();
        members.dedup();
    }
    Ok(lists)
}

/// Repair the items where the export holds a code and its label in one cell, with no
/// label (`4 Ingen alls`): split the cell where the list has no such code, drop it where
/// that code's label holds the cell's words in order, and leave it otherwise
/// (crates/DESIGN.md, "SCB value sets"). The repaired cells go to `repaired`; the result
/// says whether there was one.
fn split_merged_cells(items: &mut Vec<Item>, repaired: &mut BTreeSet<String>) -> bool {
    let mut any = false;
    for at in (0..items.len()).rev() {
        let item = &items[at];
        let Some((code, text)) = item.code.split_once(' ') else {
            continue;
        };
        let digits = code.strip_prefix('-').unwrap_or(code);
        if item.label.is_some()
            || digits.is_empty()
            || !digits.bytes().all(|b| b.is_ascii_digit())
            || !text.chars().any(char::is_alphabetic)
        {
            continue;
        }
        let (code, text) = (code.to_owned(), text.to_owned());
        let cell = item.code.clone();
        match items.iter().find(|other| other.code == code) {
            None => {
                items[at].code = code;
                items[at].label = Some(text);
            }
            Some(other) => {
                let mut words = other.label.as_deref().unwrap_or("").split_whitespace();
                if !text.split_whitespace().all(|w| words.any(|l| l == w)) {
                    continue;
                }
                items.remove(at);
            }
        }
        repaired.insert(cell);
        any = true;
    }
    any
}

/// Export text as served. The undefined CP1252 bytes the server holds (DOS CP850
/// remnants) arrive as C1 code points and read as CP850. SCB's Windows line breaks
/// (`\r\n`, and a lone `\r`) become `\n`, so served text carries one line-break form.
fn normalize(text: &str) -> String {
    text.replace("\r\n", "\n")
        .chars()
        .map(|c| match c {
            '\u{81}' => 'ü',
            '\u{8D}' => 'ì',
            '\u{8F}' => 'Å',
            '\u{90}' => 'É',
            '\u{9D}' => 'Ø',
            '\r' => '\n',
            c => c,
        })
        .collect()
}
