//! `generate`: [`Spec`] + seed + size → one table of cells per file. Values come from
//! the unit (keys, sex, age, county, dates of birth and death, the row's year) or are
//! drawn from the column's documented codes, else from its type. Writing is
//! [`crate::write`].

use std::collections::{BTreeMap, BTreeSet};

use reg_core::manifest::{Encoding, Range};
use reg_core::project::{ColumnType, ExtractFormat};

use crate::Refusal;
use crate::dates::{self, spell};
use crate::population::{Demography, Exit, Population, day_in, last_day, year_of};
use crate::rng::Rng;
use crate::size::{self, Estimate};
use crate::spec::{
    Attribute, OTHER_WEIGHT_KEY, QuantileScale, Quantiles, Spec, SpecColumn, SpecFile,
    SpecPoolAttribute, Unit,
};
use crate::write::{STATA_MAX_DOUBLE, STATA_MAX_INT64, STATA_MAX_LONG};

/// The first synthetic key pool id: disjoint from persons (900M), firms (800M), and
/// random identifiers (700M), and fits in `int32` and Stata `long`.
const POOL_KEY_BASE: i64 = 100_000_000;
/// The random ids of identifier columns: disjoint from persons, firms and key pools.
const RANDOM_ID_BASE: i64 = 700_000_000;
const RANDOM_IDS: i64 = 10_000_000;

/// The default population size, and the size no run passes without `--allow-large`
/// (maintainer, 2026-11-05).
pub const DEFAULT_PERSONS: u64 = 10_000;
pub const MAX_PERSONS: u64 = 1_000_000;

/// One value. Days and milliseconds count from 1970-01-01 (UTC).
#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    Null,
    Int(i64),
    Real(f64),
    /// A decimal as an integer at its column's scale, so codes keep every digit.
    Decimal(i128),
    Text(String),
    Date(i64),
    DateTime(i64),
    Bool(bool),
}

/// How a column is written: the held SQL storage when known, else its type
/// (crates/reg-mock/DESIGN.md, "Write types").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Int32,
    Int64,
    /// Precision and scale.
    Decimal(u8, u8),
    Float64,
    Float32,
    Bool,
    Date,
    DateTime,
    Text,
}

impl Kind {
    /// # Errors
    ///
    /// The SQL type, when the runner writes no such storage.
    pub fn of(column: &SpecColumn, format: ExtractFormat) -> Result<Self, String> {
        let Some(storage) = &column.storage else {
            return Ok(match column.dtype {
                // An integer identifier may pass 2^31; a code or amount stays a long.
                ColumnType::Integer if column.identifier => Self::Int64,
                // A pseudonymised key (`lopnr`) is delivered as a number.
                ColumnType::Identifier => Self::Int64,
                ColumnType::Integer => Self::Int32,
                ColumnType::Decimal => Self::Float64,
                ColumnType::Boolean => Self::Bool,
                ColumnType::Date => Self::Date,
                ColumnType::Datetime => Self::DateTime,
                ColumnType::Text => Self::Text,
                // Refused by compile; an edited spec may still hold them.
                ColumnType::Geometry | ColumnType::Uuid | ColumnType::Binary => {
                    return Err(format!("{:?}", column.dtype).to_ascii_lowercase());
                }
            });
        };
        let sql = storage
            .dtype
            .as_deref()
            .unwrap_or_default()
            .to_ascii_lowercase();
        let digits =
            |n: Option<i64>, default: u8| n.and_then(|n| u8::try_from(n).ok()).unwrap_or(default);
        Ok(match sql.as_str() {
            "tinyint" | "smallint" | "int" => Self::Int32,
            "bigint" => Self::Int64,
            "decimal" | "numeric" => {
                let (precision, scale) = (digits(storage.precision, 18), digits(storage.scale, 0));
                // SQL Server's bounds, which Parquet's decimal128 shares.
                if !(1..=38).contains(&precision) || scale > precision {
                    return Err(format!("{sql}({precision}, {scale})"));
                }
                Self::Decimal(precision, scale)
            }
            // The runner writes money only as CSV text (its "Types per format").
            "money" if format == ExtractFormat::Csv => Self::Decimal(19, 4),
            "smallmoney" if format == ExtractFormat::Csv => Self::Decimal(10, 4),
            "float" => Self::Float64,
            "real" => Self::Float32,
            "bit" => Self::Bool,
            "date" => Self::Date,
            "datetime" | "datetime2" | "smalldatetime" => Self::DateTime,
            "char" | "nchar" | "varchar" | "nvarchar" | "text" | "ntext" => Self::Text,
            _ => return Err(sql),
        })
    }
}

/// A generated file: its columns' kinds and its rows.
pub struct Table {
    pub kinds: Vec<Kind>,
    pub rows: Vec<Vec<Cell>>,
}

/// The years a spec may hold.
const YEARS: (i32, i32) = (1900, 2100);

/// A run that passed its checks and is sized, not yet generated.
pub struct Plan<'a> {
    spec: &'a Spec,
    seed: u64,
    population: Population,
    last: i32,
    pub estimate: Estimate,
}

/// Generate every file of the spec.
///
/// # Errors
///
/// As [`plan`] and [`Plan::generate`].
pub fn generate(
    spec: &Spec,
    seed: u64,
    persons: u64,
    allow_large: bool,
) -> Result<Vec<(String, Table)>, Refusal> {
    plan(spec, seed, persons, allow_large)?.generate()
}

/// Check the spec and the size, simulate the population and estimate what the run would
/// write, so a caller can say it before generating.
///
/// # Errors
///
/// A refusal from [`crate::compile::check_spec`]; `size_too_large` past [`MAX_PERSONS`]
/// persons, or an estimated size past [`size::MAX_BYTES`], unless `allow_large`;
/// `year_invalid` for a year outside [`YEARS`].
pub fn plan(spec: &Spec, seed: u64, persons: u64, allow_large: bool) -> Result<Plan<'_>, Refusal> {
    // A spec is a file anyone can edit: check what compile checked.
    if let Some(refusal) = crate::compile::check_spec(spec).into_iter().next() {
        return Err(refusal);
    }
    if persons > MAX_PERSONS && !allow_large {
        return Err(Refusal::new(
            "size_too_large",
            "--persons",
            format!("more than {MAX_PERSONS} persons needs --allow-large"),
        ));
    }
    // The years the demography can be stretched to; outside them a spec is a typo.
    let years = spec.files.iter().flat_map(|f| {
        let stem = f.display_stem();
        f.years
            .iter()
            .map(move |y| (y, stem.clone()))
            .chain(f.columns.iter().flat_map(move |c| {
                let col_at = format!("{}/{}", f.display_stem(), c.name);
                c.years.iter().map(move |y| (y, col_at.clone()))
            }))
    });
    for (year, at) in years {
        if !(YEARS.0..=YEARS.1).contains(year) {
            return Err(Refusal::new(
                "year_invalid",
                at,
                format!("a year outside {}–{}", YEARS.0, YEARS.1),
            ));
        }
    }
    let (first, last) = crate::spec::window(&spec.files);
    let population = Population::simulate(&Demography::embedded(), seed, persons, first, last);
    let estimate = size::estimate(spec, &population, last);
    if estimate.total_bytes() > size::MAX_BYTES && !allow_large {
        return Err(Refusal::new(
            "size_too_large",
            "estimate",
            format!(
                "the run would write about {} (an estimate), above {}: lower --persons, order \
                 fewer years, or pass --allow-large\n{}",
                size::human(estimate.total_bytes()),
                size::human(size::MAX_BYTES),
                estimate.summary()
            ),
        ));
    }
    Ok(Plan {
        spec,
        seed,
        population,
        last,
        estimate,
    })
}

impl Plan<'_> {
    /// Generate every file of the spec the plan estimated, with its seed.
    ///
    /// # Errors
    ///
    /// `code_invalid` when a code does not fit its column's type; `storage_unsupported`
    /// for a type or storage the runner does not write in the format; `size_too_large`
    /// when a count or pool allocation overflows.
    pub fn generate(self) -> Result<Vec<(String, Table)>, Refusal> {
        tables(self.spec, self.seed, &self.population, self.last)
    }
}

#[derive(Clone, Copy)]
enum PoolValue<'a> {
    Date(i64),
    Code(&'a str),
}

struct PoolInstance<'a> {
    id: i64,
    values: Vec<PoolValue<'a>>,
}

struct DrawnPool<'a> {
    attr_index: BTreeMap<&'a str, usize>,
    instances: Vec<PoolInstance<'a>>,
    /// `year` → `unit_idx` → slice range into `instances`.
    by_year: BTreeMap<i32, Vec<std::ops::Range<usize>>>,
}

impl<'a> DrawnPool<'a> {
    fn instances(&self, year: i32, unit_idx: usize) -> &[PoolInstance<'a>] {
        let Some(units) = self.by_year.get(&year) else {
            return &[];
        };
        let Some(range) = units.get(unit_idx) else {
            return &[];
        };
        &self.instances[range.clone()]
    }
}

/// Draw all used key pools and their per-instance attributes once, each on its own stream
/// keyed by the pool's name (and each attribute on its own stream), so every file across
/// sources sees the same instances and attribute values. Pools no file uses are skipped;
/// a spec with no used pools touches no streams and returns an empty map.
#[allow(clippy::too_many_lines)]
fn draw_pools<'a>(
    spec: &'a Spec,
    population: &Population,
    last: i32,
    seed: u64,
) -> Result<BTreeMap<&'a str, DrawnPool<'a>>, Refusal> {
    enum AttrPlan<'a> {
        Date { after: Option<usize> },
        Code { codes: Vec<&'a str> },
    }
    let used = crate::spec::used_pool_years(spec, last);
    if used.is_empty() {
        return Ok(BTreeMap::new());
    }
    let overflow = |pool_name: &str| {
        Refusal::new(
            "size_too_large",
            format!("/keys/{pool_name}"),
            "key pool instance count overflows memory or id bounds: lower the pool's mean, \
             --persons, or the number of years",
        )
    };
    let mut next_id = POOL_KEY_BASE;
    let mut take_id = |pool_name: &str| -> Result<i64, Refusal> {
        next_id = next_id.checked_add(1).ok_or_else(|| overflow(pool_name))?;
        // Stay disjoint from random ids (700M), firms (800M) and persons (900M).
        if next_id == 700_000_000 {
            next_id = 1_000_000_001;
        }
        Ok(next_id)
    };
    let mut pools = BTreeMap::new();
    for (pool_name, years) in used {
        let pool_spec = &spec.keys[pool_name];
        let mut count_rng = Rng::new(seed, &format!("key/{pool_name}"));
        let (order, _) = crate::compile::pool_attribute_order(&pool_spec.attributes);
        let attr_index: BTreeMap<&'a str, usize> = order
            .iter()
            .enumerate()
            .map(|(slot, &name)| (name, slot))
            .collect();
        let plans: Vec<AttrPlan<'a>> = order
            .iter()
            .map(|&name| match &pool_spec.attributes[name] {
                SpecPoolAttribute::Date { after } => AttrPlan::Date {
                    after: after.as_deref().map(|base| attr_index[base]),
                },
                SpecPoolAttribute::Code { codes } => AttrPlan::Code {
                    codes: crate::spec::drawable_codes(codes).collect(),
                },
            })
            .collect();
        let mut attr_rngs: Vec<Rng> = order
            .iter()
            .map(|&name| Rng::new(seed, &format!("key/{pool_name}/{name}")))
            .collect();
        let unit_count = match pool_spec.unit {
            Unit::Person => population.persons.len(),
            Unit::Firm => population.firms.len(),
        };
        let mut instances = Vec::new();
        let mut by_year = BTreeMap::new();
        // simplify: one year per pool instance (a stay crossing New Year is two); give
        // pools multi-year spans if a pipeline joins one event across years.
        for year in years {
            let mut ranges = Vec::new();
            ranges
                .try_reserve_exact(unit_count)
                .map_err(|_| overflow(pool_name))?;
            ranges.resize(unit_count, 0..0);
            let end = last_day(year);
            for (unit_idx, slot_range) in ranges.iter_mut().enumerate() {
                if pool_spec.unit == Unit::Person && !population.persons[unit_idx].resident(year) {
                    continue;
                }
                let n = draw_count(&mut count_rng, pool_spec.mean)
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| overflow(pool_name))?;
                if instances.len().checked_add(n).is_none() || instances.try_reserve(n).is_err() {
                    return Err(overflow(pool_name));
                }
                let start = instances.len();
                for _ in 0..n {
                    let id = take_id(pool_name)?;
                    let mut values = Vec::with_capacity(plans.len());
                    for (plan, rng) in plans.iter().zip(&mut attr_rngs) {
                        let val = match plan {
                            AttrPlan::Date { after: None } => PoolValue::Date(day_in(year, rng)),
                            AttrPlan::Date { after: Some(base) } => {
                                let PoolValue::Date(base_day) = values[*base] else {
                                    unreachable!("validated date dependency")
                                };
                                let span = u64::try_from(end - base_day + 1).expect("positive");
                                let day = base_day + i64::try_from(rng.below(span)).expect("fits");
                                PoolValue::Date(day)
                            }
                            AttrPlan::Code { codes } => {
                                PoolValue::Code(codes[pick(rng, codes.len())])
                            }
                        };
                        values.push(val);
                    }
                    instances.push(PoolInstance { id, values });
                }
                *slot_range = start..instances.len();
            }
            by_year.insert(year, ranges);
        }
        pools.insert(
            pool_name,
            DrawnPool {
                attr_index,
                instances,
                by_year,
            },
        );
    }
    Ok(pools)
}

/// At most one below a mean of 1 (a share); one plus Poisson above it. Returns `None` on
/// count overflow.
fn draw_count(rng: &mut Rng, mean: f64) -> Option<u64> {
    if !mean.is_finite() {
        return None;
    }
    if mean <= 1.0 {
        return Some(u64::from(rng.chance(mean)));
    }
    let rest = mean - 1.0;
    #[allow(clippy::cast_precision_loss)]
    if !rest.is_finite() || rest >= (u64::MAX as f64) {
        return None;
    }
    1u64.checked_add(rng.poisson(rest))
}

fn tables(
    spec: &Spec,
    seed: u64,
    population: &Population,
    last: i32,
) -> Result<Vec<(String, Table)>, Refusal> {
    // Every municipality code the spec holds: a unit's municipality is drawn from them
    // once, so files whose value sets differ still agree on it.
    let mut municipalities: Vec<&str> = spec
        .files
        .iter()
        .flat_map(|f| &f.columns)
        .filter(|c| c.attribute == Some(Attribute::Municipality))
        .flat_map(|c| &c.codes)
        .filter(|c| !c.sentinel)
        .map(|c| c.code.as_str())
        .collect();
    municipalities.sort_unstable();
    municipalities.dedup();
    let key_pools = draw_pools(spec, population, last, seed)?;
    let mut tables = Vec::new();
    for file in &spec.files {
        let format = file.effective_format(spec.format);
        let kinds = file
            .columns
            .iter()
            .map(|c| {
                Kind::of(c, format).map_err(|sql| {
                    Refusal::new(
                        "storage_unsupported",
                        format!("{}/{}", file.display_stem(), c.name),
                        format!("the runner writes no {sql} column"),
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let rows = rows(
            spec,
            file,
            &kinds,
            population,
            &municipalities,
            &key_pools,
            seed,
            last,
        )?;
        tables.push((file.name.clone(), Table { kinds, rows }));
    }
    Ok(tables)
}

/// One unit's row in one year, with the key pool instance it hangs off when `per_key` is
/// set.
#[derive(Clone, Copy)]
struct Unit_<'a> {
    idx: usize,
    seed: u64,
    municipalities: &'a [&'a str],
    year: i32,
    person: Option<&'a crate::population::Person>,
    firm: Option<&'a crate::population::Firm>,
    instance: Option<(&'a DrawnPool<'a>, &'a PoolInstance<'a>)>,
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn rows(
    spec: &Spec,
    file: &SpecFile,
    kinds: &[Kind],
    population: &Population,
    municipalities: &[&str],
    key_pools: &BTreeMap<&str, DrawnPool<'_>>,
    seed: u64,
    last: i32,
) -> Result<Vec<Vec<Cell>>, Refusal> {
    let (mut rng, mut columns): (Rng, Vec<Rng>) = match &file.path {
        Some(rel) => {
            let rel_stem = format!("{rel}/{}", file.name);
            let file_rng = Rng::new(seed, &format!("file/{rel_stem}"));
            let col_rngs = file
                .columns
                .iter()
                .map(|c| {
                    Rng::new(
                        seed,
                        &format!("nested_column/{}:{rel_stem}/{}", rel_stem.len(), c.name),
                    )
                })
                .collect();
            (file_rng, col_rngs)
        }
        None => (
            Rng::new(seed, &format!("file/{}", file.name)),
            file.columns
                .iter()
                .map(|c| Rng::new(seed, &format!("column/{}/{}", file.name, c.name)))
                .collect(),
        ),
    };
    let format = file.effective_format(spec.format);
    let pools: Vec<Pool<'_>> = file
        .columns
        .iter()
        .map(|c| Pool::of(file, c, format))
        .collect();
    // The runner keeps only the rows its code filter admits; so does the mock.
    let filtered = file.code_filter.as_ref().and_then(|f| {
        file.columns
            .iter()
            .position(|c| c.name == f.column)
            .map(|i| (f, i, crate::compile::integer_filtered(&file.columns[i])))
    });
    let key_pool = file.per_key.as_deref().and_then(|name| key_pools.get(name));
    let years = crate::spec::file_years(file, last);
    let count_overflow = || {
        Refusal::new(
            "size_too_large",
            file.display_stem(),
            "row count overflows bounds: lower rows_per_unit",
        )
    };
    let mut rows = Vec::new();
    // The random ids each column of the file has drawn.
    let mut ids = vec![BTreeSet::new(); file.columns.len()];
    let mut emit_row =
        |unit: &Unit_<'_>, columns: &mut [Rng], rows: &mut Vec<Vec<Cell>>| -> Result<(), Refusal> {
            let mut row = Vec::with_capacity(kinds.len());
            let mut keep = true;
            for ((((column, kind), pool), crng), drawn_ids) in file
                .columns
                .iter()
                .zip(kinds)
                .zip(&pools)
                .zip(columns)
                .zip(&mut ids)
            {
                let (value, code) = cell(
                    file,
                    column,
                    *kind,
                    format,
                    pool,
                    unit,
                    spec.null_rate,
                    crng,
                    drawn_ids,
                )?;
                if !fits(column, &value) {
                    return Err(not_numeric(format!(
                        "{}/{}",
                        file.display_stem(),
                        column.name
                    )));
                }
                if let Some((filter, i, integer)) = filtered
                    && i == row.len()
                {
                    keep = admitted(filter, integer, column.packed.as_deref(), code, &value);
                }
                row.push(value);
            }
            if keep {
                rows.push(row);
            }
            Ok(())
        };
    for &year in &years {
        let units: Vec<Unit_<'_>> = match file.unit {
            Unit::Person => population
                .persons
                .iter()
                .enumerate()
                .filter(|(_, p)| eligible(file, p, year))
                .map(|(idx, p)| Unit_ {
                    idx,
                    seed,
                    municipalities,
                    year,
                    person: Some(p),
                    firm: Some(&population.firms[firm_of(p.key, population.firms.len())]),
                    instance: None,
                })
                .collect(),
            Unit::Firm => population
                .firms
                .iter()
                .enumerate()
                .map(|(idx, f)| Unit_ {
                    idx,
                    seed,
                    municipalities,
                    year,
                    person: None,
                    firm: Some(f),
                    instance: None,
                })
                .collect(),
        };
        for unit in &units {
            if let Some(drawn_pool) = key_pool {
                for instance in drawn_pool.instances(year, unit.idx) {
                    let n = draw_count(&mut rng, file.rows_per_unit).ok_or_else(count_overflow)?;
                    let row_unit = Unit_ {
                        instance: Some((drawn_pool, instance)),
                        ..*unit
                    };
                    for _ in 0..n {
                        emit_row(&row_unit, &mut columns, &mut rows)?;
                    }
                }
            } else {
                let n = draw_count(&mut rng, file.rows_per_unit).ok_or_else(count_overflow)?;
                for _ in 0..n {
                    emit_row(unit, &mut columns, &mut rows)?;
                }
            }
        }
    }
    Ok(rows)
}

pub(crate) fn eligible(file: &SpecFile, person: &crate::population::Person, year: i32) -> bool {
    let age = year - person.birth_year();
    let present = if file.population.include_departed {
        person.entered <= year && age >= 0
    } else {
        person.resident(year)
    };
    present
        && file
            .population
            .age_min
            .is_none_or(|min| age >= i32::from(min))
        && file
            .population
            .age_max
            .is_none_or(|max| age <= i32::from(max))
}

/// A person's employer: a fixed firm per person.
fn firm_of(person_key: i64, firms: usize) -> usize {
    // simplify: one employer for life; a job-spell model replaces it if analyses need
    // employer changes.
    usize::try_from(person_key.unsigned_abs() % firms as u64).expect("below firms")
}

/// A column's codes, split once per file: the codes drawn as values, optional cumulative
/// weights (when `column.weights` is set), and the sentinels drawn as missing.
struct Pool<'a> {
    codes: Vec<&'a str>,
    /// Positive-weight `(code, cumulative_prob)` entries when `column.weights` is set;
    /// empty for uniform draws (keeping the exact uniform RNG draw).
    weighted: Vec<(&'a str, f64)>,
    sentinels: Vec<&'a str>,
    /// What a forced zero is drawn as ([`zero_code`]).
    zero: Zero<'a>,
}

/// What a `zero_rate` draw writes.
#[derive(Clone, Copy)]
pub(crate) enum Zero<'a> {
    /// A plain 0: the column has no codes.
    Plain,
    /// The column's own spelling of 0.
    Code(&'a str),
    /// A coded column with no code 0 it may write.
    None,
}

/// A plain 0 on a column without codes; on a coded one, its first code that is a number
/// equal to 0, not a missing-value code, written exactly in its storage ([`holds`]), and admitted by the
/// file's code filter on the column, so the zero
/// stays in the value set and passes the filter as drawn, before any type conversion;
/// [`Zero::None`] when it has none, which `compile` refuses.
pub(crate) fn zero_code<'a>(
    file: &SpecFile,
    column: &'a SpecColumn,
    format: ExtractFormat,
) -> Zero<'a> {
    if column.codes.is_empty() {
        return Zero::Plain;
    }
    let filter = file
        .code_filter
        .as_ref()
        .filter(|f| f.column == column.name);
    let integer = crate::compile::integer_filtered(column);
    column
        .codes
        .iter()
        .find(|c| {
            !c.sentinel
                && exactly_zero(&c.code)
                && holds(column, format, &c.code)
                && filter.is_none_or(|f| f.admits(&c.code, integer))
        })
        .map_or(Zero::None, |c| Zero::Code(c.code.as_str()))
}

/// A decimal numeral of zero (`0`, `-0`, `0.00`): no other digit and no exponent, which
/// a float parse would read `1e-400` as.
fn exactly_zero(code: &str) -> bool {
    let digits = code.trim().trim_start_matches(['-', '+']);
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    !(whole.is_empty() && fraction.is_empty())
        && whole.bytes().chain(fraction.bytes()).all(|b| b == b'0')
}

/// The codes `column` could be asked to write that its type or storage cannot hold: those
/// it draws, its missing-value codes and its attribute's mapped values. A pool's codes are
/// checked with the pool.
pub(crate) fn unwritable_codes<'a>(
    file: &SpecFile,
    column: &'a SpecColumn,
    format: ExtractFormat,
    null_rate: f64,
) -> Vec<&'a str> {
    if Kind::of(column, format).is_err() {
        return Vec::new();
    }
    let pool = Pool::of(file, column, format);
    let mut written: Vec<&str> = match column.attribute {
        _ if column.key.is_some() || column.key_attribute.is_some() => Vec::new(),
        None if pool.weighted.is_empty() => pool.codes.clone(),
        None => pool.weighted.iter().map(|&(code, _)| code).collect(),
        Some(
            Attribute::Sex
            | Attribute::BirthYear
            | Attribute::Age
            | Attribute::County
            | Attribute::Municipality,
        ) => column.map.values().map(String::as_str).collect(),
        Some(_) => Vec::new(),
    };
    // As `cell` and `missing_cell` draw a missing value.
    if missing_rate(column, null_rate).is_some_and(|rate| rate > 0.0)
        && column.attribute != Some(Attribute::YearEnd)
        && column.special_values.is_empty()
    {
        written.extend(&pool.sentinels);
    }
    written.retain(|code| !holds(column, format, code));
    written
}

/// Whether `code` is a value of `kind`'s type at all, whatever the range or precision of
/// its storage: any number for a numeric kind.
fn of_type(code: &str, kind: Kind) -> bool {
    match kind {
        Kind::Int32 | Kind::Int64 | Kind::Decimal(..) | Kind::Float64 | Kind::Float32 => {
            code.trim().parse::<f64>().is_ok()
        }
        _ => from_text(code, kind).is_some(),
    }
}

/// Whether `column` draws its values from its code list: a list of missing-value codes
/// alone is drawn where the column's type holds them.
pub(crate) fn draws_codes(file: &SpecFile, column: &SpecColumn, format: ExtractFormat) -> bool {
    !Pool::of(file, column, format).codes.is_empty()
}

/// An identifier, a unit key, a pool reference or the row's year: missing only at a rate
/// the column states, never at the spec's.
pub(crate) fn never_missing_by_default(column: &SpecColumn) -> bool {
    column.identifier
        || column.key.is_some()
        || column.key_attribute.is_some()
        || column
            .attribute
            .is_some_and(|a| a.is_key() || a == Attribute::Year)
}

/// The share of a column's cells drawn missing, `None` where nothing is drawn: the row's
/// year, and a column [`never_missing_by_default`] without a rate of its own.
fn missing_rate(column: &SpecColumn, default: f64) -> Option<f64> {
    // simplify: the year is never missing, also in a `keep_undated` file, whose extract
    // keeps rows without one; draw them if a pipeline is to be tested on them.
    if column.attribute == Some(Attribute::Year) {
        None
    } else if never_missing_by_default(column) {
        column.null_rate.filter(|&rate| rate > 0.0)
    } else {
        Some(column.null_rate.unwrap_or(default))
    }
}

/// The ids a random identifier column draws from, as (first, count): those from
/// 700 000 001 where the column holds them, else from 1 to the largest whole number it
/// holds exactly. `None` where it holds none (a date, a boolean, a decimal without whole
/// digits): such a column is drawn from its type.
fn id_range(column: &SpecColumn, kind: Kind, format: ExtractFormat) -> Option<(i64, i64)> {
    let digits = |n: i64| {
        u32::try_from(n)
            .ok()
            .and_then(|n| 10i64.checked_pow(n))
            .map_or(i64::MAX, |p| p - 1)
    };
    let max = match kind {
        // The held storage's width is the delivery's; the catalog's otherwise.
        Kind::Text => column
            .storage
            .as_ref()
            .and_then(|s| s.length)
            .or(column.length)
            .filter(|&width| width > 0)
            .map_or(i64::MAX, digits),
        Kind::Int32 | Kind::Int64 => int_range(column).map_or(i64::MAX, |(_, max)| max),
        Kind::Decimal(precision, scale) => digits(i64::from(precision) - i64::from(scale)),
        // Past 2^24 a float32 skips whole numbers.
        Kind::Float32 if format == ExtractFormat::Parquet => 1 << 24,
        Kind::Float32 | Kind::Float64 => i64::MAX,
        Kind::Bool | Kind::Date | Kind::DateTime => 0,
    };
    if max >= RANDOM_ID_BASE + RANDOM_IDS {
        Some((RANDOM_ID_BASE + 1, RANDOM_IDS))
    } else {
        (max > 0).then(|| (1, max.min(RANDOM_IDS)))
    }
}

/// Whether `column` draws random ids that repeat only past [`RANDOM_IDS`] rows: an
/// identifier with nothing else to draw from, in a column wide enough.
pub(crate) fn draws_distinct_ids(
    file: &SpecFile,
    column: &SpecColumn,
    format: ExtractFormat,
) -> bool {
    column.identifier
        && column.attribute.is_none()
        && column.key.is_none()
        && column.key_attribute.is_none()
        && column.packed.is_none()
        && !draws_codes(file, column, format)
        && Kind::of(column, format)
            .ok()
            .and_then(|kind| id_range(column, kind, format))
            .is_some_and(|(_, count)| count == RANDOM_IDS)
}

impl<'a> Pool<'a> {
    fn of(file: &SpecFile, column: &'a SpecColumn, format: ExtractFormat) -> Self {
        let kind = Kind::of(column, format).ok();
        // A missing-value code that is no value of the type (`.` in a numeric column) is in
        // neither list, so a missing draw is another such code or NULL, even where the list
        // holds missing-value codes alone. A number the storage cannot hold stays, to be
        // refused.
        let null: BTreeSet<&str> = column
            .codes
            .iter()
            .filter(|c| c.sentinel && kind.is_some_and(|k| !of_type(&c.code, k)))
            .map(|c| c.code.as_str())
            .collect();
        let codes: Vec<&'a str> = crate::spec::drawable_codes(&column.codes)
            .filter(|code| !null.contains(code))
            .collect();
        let weighted = column.weights.as_ref().map_or_else(Vec::new, |weights| {
            let weightable: Vec<&'a str> = crate::spec::non_sentinel_codes(&column.codes).collect();
            build_weighted(&weightable, weights)
        });
        let sentinels = column
            .codes
            .iter()
            .filter(|c| c.sentinel)
            .map(|c| c.code.as_str())
            .filter(|code| !null.contains(code))
            .collect();
        Self {
            codes,
            weighted,
            sentinels,
            zero: zero_code(file, column, format),
        }
    }

    fn pick_code(&self, rng: &mut Rng) -> &'a str {
        if self.weighted.is_empty() {
            return self.codes[pick(rng, self.codes.len())];
        }
        let u = rng.unit();
        let idx = self
            .weighted
            .partition_point(|&(_, hi)| hi <= u)
            .min(self.weighted.len() - 1);
        self.weighted[idx].0
    }
}

/// Build the normalized cumulative-probability table over distinct drawable codes in
/// `codes` order. `"(other)"`'s share is spread evenly over drawable codes not named in
/// `weights`; codes with zero effective weight are omitted so `u == 0.0` never picks them.
fn build_weighted<'a>(codes: &[&'a str], weights: &BTreeMap<String, f64>) -> Vec<(&'a str, f64)> {
    let mut seen = BTreeSet::new();
    let unique: Vec<&'a str> = codes.iter().copied().filter(|&c| seen.insert(c)).collect();
    let explicit = |code: &str| {
        (code != OTHER_WEIGHT_KEY)
            .then(|| weights.get(code).copied())
            .flatten()
    };
    let unlisted = unique.iter().filter(|&&c| explicit(c).is_none()).count();
    let other = weights.get(OTHER_WEIGHT_KEY).copied().unwrap_or(0.0);
    #[allow(clippy::cast_precision_loss)]
    let per_unlisted = if unlisted > 0 {
        other / unlisted as f64
    } else {
        0.0
    };
    let entries: Vec<(&'a str, f64)> = unique
        .into_iter()
        .filter_map(|c| {
            let w = explicit(c).unwrap_or(per_unlisted);
            (w > 0.0 && w.is_finite()).then_some((c, w))
        })
        .collect();
    let total: f64 = entries.iter().map(|&(_, w)| w).sum();
    if !total.is_finite() || total <= 0.0 {
        return Vec::new();
    }
    let mut acc = 0.0;
    let mut out: Vec<(&'a str, f64)> = entries
        .into_iter()
        .map(|(c, w)| {
            acc += w;
            (c, acc / total)
        })
        .collect();
    if let Some(last) = out.last_mut() {
        last.1 = 1.0;
    }
    out
}

/// Whether a code filter keeps a row holding `value`. The runner filters the held
/// storage, before a project's type override converts the value, so a drawn `code` is
/// compared as drawn; an attribute's value (no code) as written; a packed column's
/// value by any of its codes. A missing value is never kept.
fn admitted(
    filter: &reg_core::manifest::CodeFilter,
    integer: bool,
    packed: Option<&str>,
    code: Option<&str>,
    value: &Cell,
) -> bool {
    if let (Some(separator), Cell::Text(text)) = (packed, value) {
        return text.split(separator).any(|c| filter.admits(c, false));
    }
    match (code, value) {
        (Some(code), _) => filter.admits(code, integer),
        (None, Cell::Int(n)) => filter.admits(&n.to_string(), true),
        (None, Cell::Real(x)) => filter.admits(&x.to_string(), integer),
        (None, Cell::Text(text)) => filter.admits(text, integer),
        _ => false,
    }
}

/// The width of a synthetic code in a packed column without a code list.
pub(crate) const PACKED_TOKEN: usize = 4;

/// A packed column's held width: the storage's, else (under a text override) the
/// width compile kept from it.
pub(crate) fn packed_width(column: &SpecColumn) -> Option<usize> {
    column
        .storage
        .as_ref()
        .and_then(|s| s.length)
        .or(column.length)
        .filter(|w| *w > 0)
        .and_then(|w| usize::try_from(w).ok())
}

/// A packed column's value: one to three codes joined by its separator, as many as its
/// held width holds (one at least). The codes come from its list, or without one are
/// synthetic letter codes no wider than [`PACKED_TOKEN`]. `None` when a code from the
/// list is itself wider than the held width.
fn packed_value(
    column: &SpecColumn,
    separator: &str,
    pool: &Pool<'_>,
    rng: &mut Rng,
) -> Option<String> {
    let width = packed_width(column).unwrap_or(usize::MAX);
    let code = |rng: &mut Rng| -> String {
        if pool.codes.is_empty() {
            (0..PACKED_TOKEN.min(width))
                .map(|_| char::from(b'A' + u8::try_from(rng.below(26)).expect("below 26")))
                .collect()
        } else {
            pool.pick_code(rng).to_owned()
        }
    };
    let chars = |s: &str| s.chars().count();
    let n = 1 + pick(rng, 3);
    let mut value = code(rng);
    if chars(&value) > width {
        return None;
    }
    for _ in 1..n {
        let next = code(rng);
        if chars(&value) + chars(separator) + chars(&next) > width {
            break;
        }
        value.push_str(separator);
        value.push_str(&next);
    }
    Some(value)
}

/// A cell and, when it was drawn as one of the column's codes, that code.
#[allow(clippy::too_many_arguments)]
fn cell<'a>(
    file: &SpecFile,
    column: &'a SpecColumn,
    kind: Kind,
    format: ExtractFormat,
    pool: &Pool<'a>,
    unit: &Unit_<'a>,
    null_rate: f64,
    rng: &mut Rng,
    ids: &mut BTreeSet<i64>,
) -> Result<(Cell, Option<&'a str>), Refusal> {
    let at = || format!("{}/{}", file.display_stem(), column.name);
    if !column.years.is_empty() && !column.years.contains(&unit.year) {
        return Ok((Cell::Null, None));
    }
    let missing = |rng: &mut Rng| missing_rate(column, null_rate).is_some_and(|r| rng.chance(r));
    // Pool keys and pool attributes copy the instance, so referencing columns across files
    // agree: only a rate the column states itself leaves one missing.
    let pooled = column.key.is_some() || column.key_attribute.is_some();
    if pooled && missing(rng) {
        return missing_cell(column, kind, pool, unit, rng).ok_or_else(|| not_numeric(at()));
    }
    if column.key.is_some() {
        let (_, instance) = unit.instance.ok_or_else(|| not_numeric(at()))?;
        return Ok((
            from_int(instance.id, kind).ok_or_else(|| not_numeric(at()))?,
            None,
        ));
    }
    if let Some(reference) = &column.key_attribute {
        let (_, attr_name) =
            crate::compile::parse_key_attribute(reference).ok_or_else(|| not_numeric(at()))?;
        let (drawn_pool, instance) = unit.instance.ok_or_else(|| not_numeric(at()))?;
        let &slot = drawn_pool
            .attr_index
            .get(attr_name)
            .ok_or_else(|| not_numeric(at()))?;
        let (value, code) = match instance.values[slot] {
            PoolValue::Date(day) => (date_cell(day, kind, column.encoding), None),
            PoolValue::Code(raw) => {
                let mapped = column.map.get(raw).map_or(raw, String::as_str);
                (from_text(mapped, kind), Some(mapped))
            }
        };
        return Ok((value.ok_or_else(|| not_numeric(at()))?, code));
    }
    if column.zero_rate.is_some_and(|rate| rng.chance(rate)) {
        let (value, code) = match pool.zero {
            Zero::Plain => (from_int(0, kind), None),
            Zero::Code(code) => (from_text(code, kind), Some(code)),
            // Refused by compile; an edited spec may still hold it.
            Zero::None => (None, None),
        };
        return Ok((value.ok_or_else(|| not_numeric(at()))?, code));
    }
    if missing(rng) {
        return missing_cell(column, kind, pool, unit, rng).ok_or_else(|| not_numeric(at()));
    }
    if let Some(attribute) = column.attribute {
        let value =
            attribute_cell(column, kind, attribute, unit, rng).ok_or_else(|| not_numeric(at()))?;
        return Ok((value, None));
    }
    if let Some(separator) = &column.packed {
        let value = packed_value(column, separator, pool, rng).ok_or_else(|| not_numeric(at()))?;
        return Ok((
            from_text(&value, kind).ok_or_else(|| not_numeric(at()))?,
            None,
        ));
    }
    if !pool.codes.is_empty() {
        let code = pool.pick_code(rng);
        return Ok((
            from_text(code, kind).ok_or_else(|| not_numeric(at()))?,
            Some(code),
        ));
    }
    // A key of its own kind, not joinable to persons or firms.
    if column.identifier
        && let Some((first, count)) = id_range(column, kind, format)
    {
        // No id repeats until the column has held every one it can.
        // simplify: redraws until a new id, slow only near a range's last ids; permute the
        // range if runs of millions of rows are ordinary. `compile`, which has no row
        // count, takes a full-range id as unique, so past `RANDOM_IDS` rows in a file it
        // repeats with no `row_key_repeats` warning; warn here if such files are wanted.
        if i64::try_from(ids.len()).expect("fits") >= count {
            ids.clear();
        }
        let key = loop {
            let below = rng.below(u64::try_from(count).expect("positive"));
            let key = first + i64::try_from(below).expect("fits");
            if ids.insert(key) {
                break key;
            }
        };
        return Ok((from_int(key, kind).ok_or_else(|| not_numeric(at()))?, None));
    }
    if let Some(quantiles) = column.quantiles {
        return Ok((draw_quantiles(column, kind, format, quantiles, rng), None));
    }
    if column.encoding.is_some() {
        let value = date_cell(day_in(unit.year, rng), kind, column.encoding);
        return Ok((value.ok_or_else(|| not_numeric(at()))?, None));
    }
    // The held storage's width is the delivery's; the catalog's otherwise.
    let length = column
        .storage
        .as_ref()
        .and_then(|s| s.length)
        .or(column.length);
    // A narrow integer storage keeps the delivery's range, though it is written as int32.
    #[allow(clippy::cast_precision_loss)]
    let ceiling = int_range(column).map_or(2_000_000_000.0, |(_, max)| max as f64);
    Ok((drawn(kind, length, ceiling, unit.year, rng), None))
}

/// Whether a supplied code or mapped value is within the held storage: an integer in
/// its range, a text no wider.
fn fits(column: &SpecColumn, value: &Cell) -> bool {
    if let (Cell::Int(n), Some((min, max))) = (value, int_range(column)) {
        return (min..=max).contains(n);
    }
    // A packed column's width also holds under a text override, and covers its sentinels.
    let width = if column.packed.is_some() {
        packed_width(column)
    } else {
        column
            .storage
            .as_ref()
            .and_then(|s| s.length)
            .filter(|w| *w > 0)
            .and_then(|w| usize::try_from(w).ok())
    };
    if let (Cell::Text(text), Some(width)) = (value, width) {
        return text.chars().count() <= width;
    }
    true
}

/// Whether `code` can be written to `column`: a value of its kind that its storage holds.
pub(crate) fn holds(column: &SpecColumn, format: ExtractFormat, code: &str) -> bool {
    Kind::of(column, format)
        .ok()
        .and_then(|kind| {
            let value = from_text(code, kind)?;
            // An int32 output holds no wider integer, whatever the storage.
            match (kind, &value) {
                (Kind::Int32, Cell::Int(n)) if i32::try_from(*n).is_err() => None,
                _ => Some(value),
            }
        })
        .is_some_and(|value| fits(column, &value))
}

/// Whether `code` survives writing to `column` in `format` without loss of precision
/// (e.g., `f32` narrowing for Parquet `real`, Stata's `long` and `double` integer bounds).
pub(crate) fn holds_exact(column: &SpecColumn, format: ExtractFormat, code: &str) -> bool {
    if !holds(column, format, code) {
        return false;
    }
    let Ok(kind) = Kind::of(column, format) else {
        return false;
    };
    // simplify: precision checks assume plain integer spellings up to 2^53 and do not
    // catch rounding of decimal/exponent spellings past 2^53 or CSV's 15-significant-digit
    // formatting of fractional floats; compare parsed decimal values against formatted
    // output if a delivery ever uses such codes.
    let trimmed = code.trim();
    match kind {
        Kind::Float32 if format == ExtractFormat::Parquet => {
            let Ok(x) = trimmed.parse::<f64>() else {
                return false;
            };
            #[allow(clippy::cast_possible_truncation)]
            let y = x as f32;
            #[allow(clippy::float_cmp)]
            if !x.is_finite() || !y.is_finite() || f64::from(y) != x {
                return false;
            }
            if let Ok(n) = trimmed.parse::<i128>() {
                #[allow(clippy::cast_possible_truncation)]
                return (y as i128) == n;
            }
            true
        }
        Kind::Float64 | Kind::Float32 => {
            let Ok(x) = trimmed.parse::<f64>() else {
                return false;
            };
            if !x.is_finite() || (format == ExtractFormat::Dta && x.abs() > STATA_MAX_DOUBLE) {
                return false;
            }
            if let Ok(n) = trimmed.parse::<i128>() {
                #[allow(clippy::cast_possible_truncation)]
                return (x as i128) == n;
            }
            true
        }
        Kind::Int32 if format == ExtractFormat::Dta => {
            trimmed.parse::<i64>().is_ok_and(|n| n <= STATA_MAX_LONG)
        }
        Kind::Int64 if format == ExtractFormat::Dta => trimmed
            .parse::<i64>()
            .is_ok_and(|n| n.unsigned_abs() <= STATA_MAX_INT64.unsigned_abs()),
        Kind::Text if format == ExtractFormat::Dta => code.len() <= 2045,
        _ => true,
    }
}

/// The held integer storage's range, which the runner writes as int32 or int64.
fn int_range(column: &SpecColumn) -> Option<(i64, i64)> {
    let sql = column
        .storage
        .as_ref()?
        .dtype
        .as_deref()?
        .to_ascii_lowercase();
    Some(match sql.as_str() {
        "tinyint" => (0, 255),
        "smallint" => (i64::from(i16::MIN), i64::from(i16::MAX)),
        "int" => (i64::from(i32::MIN), i64::from(i32::MAX)),
        _ => return None,
    })
}

fn not_numeric(at: String) -> Refusal {
    Refusal::new(
        "code_invalid",
        at,
        "a code or mapped value does not fit the column's type (a number, a calendar date, a boolean, \
         the storage's precision or width): fix the codes or the map in the rules, or the column's type",
    )
}

fn pick(rng: &mut Rng, n: usize) -> usize {
    usize::try_from(rng.below(n as u64)).expect("below n")
}

/// A missing value: a date's special value, else one of the column's missing codes,
/// else NULL. `None` when the storage cannot hold the drawn code.
fn missing_cell<'a>(
    column: &SpecColumn,
    kind: Kind,
    pool: &Pool<'a>,
    unit: &Unit_<'a>,
    rng: &mut Rng,
) -> Option<(Cell, Option<&'a str>)> {
    // A spell's end is missing as NULL, an open spell the runner keeps: a missing
    // code (`19000101`) reads as a day before the request and drops the row.
    // simplify: no end column's missing codes; draw those the runner keeps if a
    // pipeline handles them.
    if column.attribute == Some(Attribute::YearEnd) {
        return Some((Cell::Null, None));
    }
    // A form's known part is drawn in the row's year.
    if !column.special_values.is_empty() {
        let code = &column.special_values[pick(rng, column.special_values.len())];
        let day = day_in(unit.year, rng);
        let text = crate::dates::special_text(code, day, column.encoding);
        return Some((from_text(&text, kind)?, None));
    }
    if pool.sentinels.is_empty() {
        return Some((Cell::Null, None));
    }
    let code = pool.sentinels[pick(rng, pool.sentinels.len())];
    Some((from_text(code, kind)?, Some(code)))
}

/// A calendar day (days since 1970-01-01) written in `kind`: native date/datetime, else
/// in the column's `encoding` (`YYYYMMDD` without one) parsed as `kind`.
fn date_cell(day: i64, kind: Kind, encoding: Option<Encoding>) -> Option<Cell> {
    match kind {
        Kind::Date => Some(Cell::Date(day)),
        Kind::DateTime => Some(Cell::DateTime(day * 86_400_000)),
        _ => from_text(&spell(day, encoding.unwrap_or(Encoding::Yyyymmdd)), kind),
    }
}

/// The unit's value for an attribute, in the column's kind and code map.
fn attribute_cell(
    column: &SpecColumn,
    kind: Kind,
    attribute: Attribute,
    unit: &Unit_<'_>,
    rng: &mut Rng,
) -> Option<Cell> {
    let person = unit.person;
    let mapped = |value: &str| {
        column
            .map
            .get(value)
            .map_or(value, String::as_str)
            .to_owned()
    };
    let date = |day: i64| date_cell(day, kind, column.encoding);
    Some(match attribute {
        Attribute::PersonKey => from_int(person?.key, kind)?,
        Attribute::MotherKey => match person?.mother {
            Some(key) => from_int(key, kind)?,
            None => Cell::Null,
        },
        Attribute::FatherKey => match person?.father {
            Some(key) => from_int(key, kind)?,
            None => Cell::Null,
        },
        Attribute::FirmKey => from_int(unit.firm?.key, kind)?,
        Attribute::Sex => {
            let sex = if person?.sex == 1 { "male" } else { "female" };
            let code = column
                .map
                .get(sex)
                .cloned()
                .unwrap_or_else(|| person.map_or(1, |p| p.sex).to_string());
            from_text(&code, kind)?
        }
        Attribute::BirthYear => from_text(&mapped(&person?.birth_year().to_string()), kind)?,
        Attribute::BirthDate => date(person?.birth)?,
        Attribute::Age => from_text(
            &mapped(&(unit.year - person?.birth_year()).to_string()),
            kind,
        )?,
        Attribute::County => {
            let county = person.map_or_else(
                || unit.firm.map(|f| f.county.as_str()),
                |p| Some(p.county.as_str()),
            )?;
            from_text(&mapped(county), kind)?
        }
        Attribute::Municipality => {
            let county = person.map_or_else(
                || unit.firm.map(|f| f.county.as_str()),
                |p| Some(p.county.as_str()),
            )?;
            // A code of the person's county (its first two digits), else any code, from
            // every municipality code in the spec, so each file agrees; a column may then
            // hold a code its own value set lacks. simplify: filtered per row; key the
            // pool by county if 1M-person runs slow.
            let codes = unit.municipalities;
            let local: Vec<&str> = codes
                .iter()
                .copied()
                .filter(|c| c.len() == 4 && c.starts_with(county))
                .collect();
            let pool = if local.is_empty() {
                codes.to_vec()
            } else {
                local
            };
            if pool.is_empty() {
                // simplify: without a value set, the county seat (`<county>80` in every
                // county); embed SCB's municipality list if analyses need the spread.
                return from_text(&mapped(&format!("{county}80")), kind);
            }
            // One municipality per unit, the same in every file: drawn from the unit's
            // own stream, not the column's. simplify: a stream per row, cache it per
            // unit if --allow-large runs past the 1M cap get slow.
            let key = person.map_or_else(|| unit.firm.map(|f| f.key), |p| Some(p.key))?;
            let mut stable = Rng::new(unit.seed, &format!("municipality/{key}"));
            from_text(&mapped(pool[pick(&mut stable, pool.len())]), kind)?
        }
        Attribute::DeathDate => match person?.exit {
            Some((day, Exit::Death)) if year_of(day) <= unit.year => date(day)?,
            _ => Cell::Null,
        },
        Attribute::Year => {
            let mut day = day_in(unit.year, rng);
            if let Some(to) = spell_range(&column.spell, unit.year).and_then(|r| r.1) {
                day = day.min(to);
            }
            year_cell(column.encoding, kind, day, &mapped)?
        }
        Attribute::YearEnd => {
            let mut day = last_day(unit.year);
            if let Some(from) = spell_range(&column.spell, unit.year).and_then(|r| r.0) {
                day = day.max(from);
            }
            year_cell(column.encoding, kind, day, &mapped)?
        }
    })
}

/// The spell range a row of `year` is drawn against, as (from, to) day numbers: the
/// first that does not end before the year. A start in the year on or before its `to`
/// and an end on or after both its `from` and the year's last day overlap it, so the
/// runner keeps the spell. `None` for a file that is not a spell table's, and for a year
/// after every range, in which no kept spell starts: compile holds no such year, and
/// `check_spec` refuses one (`spell_year`), as it refuses a bound that is no day.
pub(crate) fn spell_range(ranges: &[Range], year: i32) -> Option<(Option<i64>, Option<i64>)> {
    let day = |iso: &Option<String>| iso.as_deref().and_then(reg_core::iso_day_number);
    let first = last_day(year - 1) + 1;
    let range = ranges
        .iter()
        .find(|r| day(&r.to).is_none_or(|to| to >= first))?;
    Some((day(&range.from), day(&range.to)))
}

/// The row's year in the period column's encoding: a whole year, or `day` (a day of it)
/// or its month.
fn year_cell(
    encoding: Option<Encoding>,
    kind: Kind,
    day: i64,
    mapped: &dyn Fn(&str) -> String,
) -> Option<Cell> {
    match kind {
        Kind::Date => Some(Cell::Date(day)),
        Kind::DateTime => Some(Cell::DateTime(day * 86_400_000)),
        _ => from_text(
            &mapped(&spell(day, encoding.unwrap_or(Encoding::Year))),
            kind,
        ),
    }
}

/// An integer in the column's kind, or `None` when the kind cannot hold it: a decimal
/// storage too narrow, a boolean other than 0 or 1, a date.
fn from_int(n: i64, kind: Kind) -> Option<Cell> {
    Some(match kind {
        Kind::Text => Cell::Text(n.to_string()),
        #[allow(clippy::cast_precision_loss)]
        Kind::Float64 | Kind::Float32 => Cell::Real(n as f64),
        Kind::Decimal(precision, scale) => Cell::Decimal(
            i128::from(n)
                .checked_mul(10i128.checked_pow(u32::from(scale))?)
                .filter(|v| v.unsigned_abs() < 10u128.pow(u32::from(precision)))?,
        ),
        Kind::Bool => match n {
            0 => Cell::Bool(false),
            1 => Cell::Bool(true),
            _ => return None,
        },
        Kind::Int32 | Kind::Int64 => Cell::Int(n),
        Kind::Date | Kind::DateTime => return None,
    })
}

/// A code in the column's kind, or `None` when a numeric kind's code is not a number.
pub(crate) fn from_text(code: &str, kind: Kind) -> Option<Cell> {
    Some(match kind {
        Kind::Text => Cell::Text(code.to_owned()),
        Kind::Int32 | Kind::Int64 => Cell::Int(code.trim().parse().ok()?),
        Kind::Float64 | Kind::Float32 => Cell::Real(code.trim().parse().ok()?),
        Kind::Decimal(precision, scale) => Cell::Decimal(
            scaled(code.trim(), scale)
                .filter(|v| v.unsigned_abs() < 10u128.pow(u32::from(precision)))?,
        ),
        Kind::Bool => match code.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "j" | "ja" | "y" | "yes" => Cell::Bool(true),
            "0" | "false" | "n" | "nej" | "no" => Cell::Bool(false),
            _ => return None,
        },
        Kind::Date | Kind::DateTime => temporal(code.trim(), kind)?,
    })
}

/// A date code (`YYYY-MM-DD` or `YYYYMMDD`), with a time (` HH:MM:SS` or `T…`) in a
/// datetime column; `None` for anything else, such as a day the calendar lacks.
fn temporal(code: &str, kind: Kind) -> Option<Cell> {
    let (date, time) = code
        .split_once([' ', 'T'])
        .map_or((code, None), |(d, t)| (d, Some(t)));
    let day = reg_core::iso_day_number(&dates::to_iso(date))?;
    if kind == Kind::Date {
        return time.is_none().then_some(Cell::Date(day));
    }
    let seconds = match time {
        None => 0,
        Some(time) => {
            let mut parts = time.split(':').map(|p| p.parse::<i64>().ok());
            let (h, m, s) = (
                parts.next()??,
                parts.next()??,
                parts.next().unwrap_or(Some(0))?,
            );
            if parts.next().is_some()
                || !(0..24).contains(&h)
                || !(0..60).contains(&m)
                || !(0..60).contains(&s)
            {
                return None;
            }
            h * 3600 + m * 60 + s
        }
    };
    Some(Cell::DateTime(day * 86_400_000 + seconds * 1000))
}

/// A decimal code as an integer at `scale`, or `None` when it is not a decimal or has
/// more fractional digits than the scale.
fn scaled(code: &str, scale: u8) -> Option<i128> {
    let (negative, digits) = code.strip_prefix('-').map_or((false, code), |d| (true, d));
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let all_digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if whole.is_empty() && fraction.is_empty()
        || !all_digits(whole)
        || !all_digits(fraction)
        || fraction.len() > usize::from(scale)
    {
        return None;
    }
    let padded = format!("{whole}{fraction:0<width$}", width = usize::from(scale));
    let value: i128 = padded.parse().ok()?;
    Some(if negative { -value } else { value })
}

/// Proleptic Gregorian calendar bounds `0001-01-01`..=`9999-12-31` as days since
/// 1970-01-01: valid 4-digit ISO dates that also fit Parquet `Date32`/`Timestamp` and
/// Stata `%td`/`%tc`.
const MIN_DAY: f64 = -719_162.0;
/// Lower bound `1000-01-01` for numeric `YYYYMMDD` date storage so every formatted
/// integer keeps all 8 digits (`10000101`..=`99991231`).
const MIN_NUMERIC_DATE_DAY: f64 = -354_285.0;
const MAX_DAY: f64 = 2_932_896.0;

/// Largest `f64` strictly below `2^63`, so `x as i64` cannot overflow.
const MAX_I64_F64: f64 = 9_223_372_036_854_774_784.0;
/// Valid `[min, max]` range for quantiles and drawn values of `column` in `format`, or
/// `None` for non-numeric, non-date kinds.
fn quantile_bounds(column: &SpecColumn, kind: Kind, format: ExtractFormat) -> Option<(f64, f64)> {
    Some(match kind {
        Kind::Int32 => {
            let (lo, mut hi) =
                int_range(column).unwrap_or((i64::from(i32::MIN), i64::from(i32::MAX)));
            let lo = lo.max(i64::from(i32::MIN));
            hi = hi.min(i64::from(i32::MAX));
            if format == ExtractFormat::Dta {
                hi = hi.min(STATA_MAX_LONG);
            }
            #[allow(clippy::cast_precision_loss)]
            (lo as f64, hi as f64)
        }
        Kind::Int64 => {
            if let Some((mut lo, mut hi)) = int_range(column) {
                if format == ExtractFormat::Dta {
                    lo = lo.max(-STATA_MAX_INT64);
                    hi = hi.min(STATA_MAX_INT64);
                }
                #[allow(clippy::cast_precision_loss)]
                (lo as f64, hi as f64)
            } else if format == ExtractFormat::Dta {
                #[allow(clippy::cast_precision_loss)]
                ((-STATA_MAX_INT64) as f64, STATA_MAX_INT64 as f64)
            } else {
                #[allow(clippy::cast_precision_loss)]
                (i64::MIN as f64, MAX_I64_F64)
            }
        }
        Kind::Decimal(precision, scale) => {
            let max_units = 10i128.pow(u32::from(precision)) - 1;
            #[allow(clippy::cast_precision_loss)]
            let max = (max_units as f64) / 10f64.powi(i32::from(scale));
            (-max, max)
        }
        Kind::Float32 if format == ExtractFormat::Parquet => {
            (-f64::from(f32::MAX), f64::from(f32::MAX))
        }
        Kind::Float64 | Kind::Float32 => {
            if format == ExtractFormat::Dta {
                (-STATA_MAX_DOUBLE, STATA_MAX_DOUBLE)
            } else {
                (-f64::MAX, f64::MAX)
            }
        }
        Kind::Date | Kind::DateTime => (MIN_DAY, MAX_DAY),
        Kind::Text | Kind::Bool => return None,
    })
}

/// Whether a finite quantile value `v` fits inside `column`'s storage and output format
/// range.
pub(crate) fn quantile_in_bounds(
    column: &SpecColumn,
    kind: Kind,
    format: ExtractFormat,
    v: f64,
) -> bool {
    if !v.is_finite() {
        return false;
    }
    if let Kind::Decimal(precision, scale) = kind
        && precision > 15
    {
        return v.abs() < 10f64.powi(i32::from(precision) - i32::from(scale));
    }
    quantile_bounds(column, kind, format).is_some_and(|(lo, hi)| v >= lo && v <= hi)
}

/// Whether a finite day-number quantile `v` fits inside the valid calendar bounds for
/// `kind` (`0001-01-01..=9999-12-31` for native dates and text, `1000-01-01..=9999-12-31`
/// for 8-digit numeric `YYYYMMDD`).
pub(crate) fn date_quantile_in_bounds(kind: Kind, v: f64) -> bool {
    v.is_finite() && v >= min_day(kind) && v <= MAX_DAY
}

/// The first day a date column of `kind` can hold.
fn min_day(kind: Kind) -> f64 {
    if matches!(kind, Kind::Date | Kind::DateTime | Kind::Text) {
        MIN_DAY
    } else {
        MIN_NUMERIC_DATE_DAY
    }
}

/// Draw one value from `quantiles` (piecewise-linear with extended tails, a numeric one
/// not below the column's `min`, or 0 when no quantile is), rounding
/// integer-scale and date columns to whole numbers, writing non-native date columns in
/// their encoding via [`date_cell`], and clamping extended tails to the column's storage and
/// output format bounds.
fn draw_quantiles(
    column: &SpecColumn,
    kind: Kind,
    format: ExtractFormat,
    quantiles: Quantiles,
    rng: &mut Rng,
) -> Cell {
    let scale = column
        .quantile_scale
        .or_else(|| crate::compile::default_quantile_scale(column, Some(kind)))
        .expect("validated by check_quantiles");
    if scale == QuantileScale::Date {
        #[allow(clippy::cast_possible_truncation)]
        let day = quantiles
            .sample(rng.unit())
            .round()
            .clamp(min_day(kind), MAX_DAY) as i64;
        return match kind {
            Kind::Date => Cell::Date(day),
            Kind::DateTime => {
                let ms = i64::try_from(rng.below(86_400)).expect("fits") * 1000;
                Cell::DateTime(day * 86_400_000 + ms)
            }
            _ => date_cell(day, kind, column.encoding).expect("validated date storage"),
        };
    }
    let integer_scale = scale == QuantileScale::Integer
        || matches!(kind, Kind::Int32 | Kind::Int64 | Kind::Decimal(_, 0));
    // The extended lower tail must not turn a day count or another amount negative.
    let floor = column.min.or((quantiles.p10 >= 0.0).then_some(0.0));
    // Rounding must not take a draw back under a fractional floor.
    let floor = floor.map(|f| if integer_scale { f.ceil() } else { f });
    let raw = quantiles.sample(rng.unit());
    let raw = floor.map_or(raw, |floor| raw.max(floor));
    let val = if integer_scale { raw.round() } else { raw };
    match kind {
        Kind::Int32 | Kind::Int64 => {
            let (lo, hi) = quantile_bounds(column, kind, format).expect("numeric bounds");
            #[allow(clippy::cast_possible_truncation)]
            Cell::Int(val.clamp(lo, hi) as i64)
        }
        Kind::Decimal(precision, scale) => {
            let units = if integer_scale {
                // Clamp integer-scale draws to the largest whole number the decimal
                // storage holds (e.g. `decimal(4, 2)` clamps to 99.00, not 99.99).
                let unit_scale = 10i128.pow(u32::from(scale));
                let max_whole = 10i128.pow(u32::from(precision - scale)) - 1;
                #[allow(clippy::cast_precision_loss)]
                let max_whole_f = max_whole as f64;
                let whole = if val >= max_whole_f {
                    max_whole
                } else if val <= -max_whole_f {
                    -max_whole
                } else {
                    #[allow(clippy::cast_possible_truncation)]
                    (val as i128).clamp(-max_whole, max_whole)
                };
                whole * unit_scale
            } else {
                let max_units = 10i128.pow(u32::from(precision)) - 1;
                let unit_scale = 10f64.powi(i32::from(scale));
                let mut scaled = (val * unit_scale).round();
                // A floor with more decimals than the storage rounds up.
                if floor.is_some_and(|f| scaled / unit_scale < f) {
                    scaled += 1.0;
                }
                #[allow(clippy::cast_precision_loss)]
                let max_f = max_units as f64;
                if scaled >= max_f {
                    max_units
                } else if scaled <= -max_f {
                    -max_units
                } else {
                    #[allow(clippy::cast_possible_truncation)]
                    (scaled as i128).clamp(-max_units, max_units)
                }
            };
            Cell::Decimal(units)
        }
        Kind::Float64 | Kind::Float32 => {
            let (lo, hi) = quantile_bounds(column, kind, format).expect("float bounds");
            let clamped = val.clamp(lo, hi);
            // Avoid writing `-0` in CSV.
            Cell::Real(if clamped == 0.0 { 0.0 } else { clamped })
        }
        Kind::Date | Kind::DateTime | Kind::Text | Kind::Bool => {
            unreachable!("validated by check_quantiles")
        }
    }
}

/// A value from the type alone: an amount, a short text, a day or time in the year.
fn drawn(kind: Kind, length: Option<i64>, ceiling: f64, year: i32, rng: &mut Rng) -> Cell {
    // A skewed amount (median about 150), as most uncoded register numbers are.
    let mut amount = || (5.0 + 1.5 * rng.normal()).exp();
    match kind {
        #[allow(clippy::cast_possible_truncation)]
        Kind::Int32 | Kind::Int64 => Cell::Int(amount().round().min(ceiling) as i64),
        Kind::Decimal(precision, scale) => {
            // The largest value is one scaled unit below 10^(p - s): 0.999 for (3, 3).
            let max = 10i128.pow(u32::from(precision)) - 1;
            #[allow(clippy::cast_possible_truncation)]
            let units = (amount() * 10f64.powi(i32::from(scale))).round() as i128;
            Cell::Decimal(units.min(max))
        }
        Kind::Float64 | Kind::Float32 => Cell::Real(amount()),
        Kind::Bool => Cell::Bool(rng.chance(0.5)),
        Kind::Date => Cell::Date(day_in(year, rng)),
        Kind::DateTime => {
            let ms = i64::try_from(rng.below(86_400)).expect("fits") * 1000;
            Cell::DateTime(day_in(year, rng) * 86_400_000 + ms)
        }
        Kind::Text => {
            let len = length
                .and_then(|l| usize::try_from(l).ok())
                .unwrap_or(8)
                .clamp(1, 8);
            let text = (0..len)
                .map(|_| char::from(b'A' + u8::try_from(rng.below(26)).expect("below 26")))
                .collect();
            Cell::Text(text)
        }
    }
}
