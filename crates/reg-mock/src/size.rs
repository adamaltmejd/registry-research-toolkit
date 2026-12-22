//! What a run writes, estimated before it writes anything: rows and bytes per file from
//! the spec and the simulated population (`generate`), and the sources whose rows per
//! person across all their years are too many (`compile`). The bytes are an estimate
//! from each column's kind, not the writers' exact output.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use crate::Warning;
use crate::generate::Kind;
use crate::population::Population;
use crate::spec::{Attribute, Spec, SpecColumn, SpecKeyPool, SpecPoolAttribute, Unit};
use crate::write::{DtaStorage, dta_storage};
use reg_core::project::ExtractFormat;

/// A run estimated above this many bytes needs `--allow-large` (COS ruling, 2026-11-24;
/// a 10 000-person run of a trial project's spec wrote 915 MB, #2651).
pub const MAX_BYTES: u64 = 2 << 30;

/// Rows per person across a source's years above which `compile` warns.
pub const MAX_ROWS_PER_PERSON: f64 = 50.0;

/// The expected size of one file.
#[derive(Debug, Clone, PartialEq)]
pub struct FileSize {
    pub name: String,
    pub rows: u64,
    pub bytes: u64,
}

/// The expected size of a run, from [`estimate`].
#[derive(Debug, Clone, PartialEq)]
pub struct Estimate {
    pub files: Vec<FileSize>,
    /// Estimated in-memory bytes for materialized key pools (instances and indices).
    pub pool_bytes: u64,
}

impl Estimate {
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.files
            .iter()
            .fold(self.pool_bytes, |n, f| u64::saturating_add(n, f.bytes))
    }

    #[must_use]
    pub fn total_rows(&self) -> u64 {
        self.files
            .iter()
            .fold(0, |n, f| u64::saturating_add(n, f.rows))
    }

    /// The estimate as the lines `generate` prints: the total, then the largest files.
    #[must_use]
    pub fn summary(&self) -> String {
        let mut largest: Vec<&FileSize> = self.files.iter().collect();
        largest.sort_by(|a, b| b.bytes.cmp(&a.bytes).then_with(|| a.name.cmp(&b.name)));
        let mut text = format!(
            "estimated size: {} rows, {} in {} files",
            self.total_rows(),
            human(self.total_bytes()),
            self.files.len()
        );
        if self.pool_bytes > 0 {
            let _ = write!(text, "\n  key pools: {}", human(self.pool_bytes));
        }
        for f in largest.iter().take(5) {
            let _ = write!(text, "\n  {}: {} rows, {}", f.name, f.rows, human(f.bytes));
        }
        text
    }
}

/// Expected in-memory bytes for used key pools (per-year unit index slices plus
/// materialized instances and their attribute slots). Unused pools are skipped.
fn pool_memory_bytes(spec: &Spec, population: &Population, last: i32) -> u64 {
    let used = crate::spec::used_pool_years(spec, last);
    let mut total: u64 = 0;
    for (pool_name, years) in used {
        let pool = &spec.keys[pool_name];
        let unit_count = match pool.unit {
            Unit::Person => population.persons.len() as u64,
            Unit::Firm => population.firms.len() as u64,
        };
        let index_bytes = (years.len() as u64)
            .saturating_mul(unit_count)
            .saturating_mul(std::mem::size_of::<std::ops::Range<usize>>() as u64);
        let resident_units: u64 = match pool.unit {
            Unit::Person => years
                .iter()
                .map(|&year| {
                    population
                        .persons
                        .iter()
                        .filter(|p| p.resident(year))
                        .count() as u64
                })
                .fold(0, u64::saturating_add),
            Unit::Firm => (years.len() as u64).saturating_mul(unit_count),
        };
        #[allow(clippy::cast_precision_loss)]
        let expected = (resident_units as f64) * pool.mean;
        #[allow(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss
        )]
        let instances = if !expected.is_finite() || expected >= (u64::MAX as f64) {
            u64::MAX
        } else {
            expected.round() as u64
        };
        // PoolInstance header (id + Vec) plus one 16-byte PoolValue slot per attribute.
        let instance_bytes =
            32u64.saturating_add((pool.attributes.len() as u64).saturating_mul(16));
        total = total
            .saturating_add(index_bytes)
            .saturating_add(instances.saturating_mul(instance_bytes));
    }
    total
}

/// Expected rows and bytes per file for `persons` simulated into `population`.
/// `last` is the window's last year, where a timeless file is drawn.
#[must_use]
pub fn estimate(spec: &Spec, population: &Population, last: i32) -> Estimate {
    let files = spec
        .files
        .iter()
        .map(|file| {
            let units: u64 = crate::spec::file_years(file, last)
                .iter()
                .map(|&year| match file.unit {
                    Unit::Person => population
                        .persons
                        .iter()
                        .filter(|p| {
                            crate::generate::eligible(file, p, year)
                                && (file.per_key.is_none() || p.resident(year))
                        })
                        .count() as u64,
                    Unit::Firm => population.firms.len() as u64,
                })
                .fold(0, u64::saturating_add);
            let pool_mean = file
                .per_key
                .as_deref()
                .and_then(|name| spec.keys.get(name))
                .map_or(1.0, |p| p.mean);
            #[allow(clippy::cast_precision_loss)]
            let units = units as f64;
            // The mean is the rate itself at or below 1, else 1 plus a Poisson of rate - 1.
            // A float cast saturates, so a huge rate is a huge estimate, not a wrap.
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            let rows = (units * pool_mean * file.rows_per_unit).round() as u64;
            let format = file.effective_format(spec.format);
            let row_bytes: u64 = file.columns.iter().fold(0, |n, c| {
                u64::saturating_add(n, column_bytes(c, &spec.keys, format))
            });
            FileSize {
                name: file.display_stem(),
                rows,
                bytes: rows.saturating_mul(row_bytes),
            }
        })
        .collect();
    let pool_bytes = pool_memory_bytes(spec, population, last);
    Estimate { files, pool_bytes }
}

/// A column's bytes in one row of the format.
fn column_bytes(
    column: &SpecColumn,
    keys: &BTreeMap<String, SpecKeyPool>,
    format: ExtractFormat,
) -> u64 {
    let Ok(kind) = Kind::of(column, format) else {
        return 0;
    };
    let text = || {
        let longest = if let Some((pool_name, attr_name)) = column
            .key_attribute
            .as_deref()
            .and_then(crate::compile::parse_key_attribute)
            && let Some(SpecPoolAttribute::Code { codes }) = keys
                .get(pool_name)
                .and_then(|pool| pool.attributes.get(attr_name))
        {
            crate::spec::drawable_codes(codes)
                .map(|c| column.map.get(c).map_or(c, String::as_str).len())
                .max()
        } else {
            column.codes.iter().map(|c| c.code.len()).max()
        };
        let width = column
            .storage
            .as_ref()
            .and_then(|s| s.length)
            .or(column.length)
            .and_then(|l| u64::try_from(l).ok())
            .map_or(8, |l| l.clamp(1, 8));
        let one = longest.map_or(width, |l| l as u64).max(1);
        // A packed value joins up to three codes (`generate::packed_value`), within its
        // held width.
        match (&column.packed, crate::generate::packed_width(column)) {
            (Some(_), held) => {
                let token = longest.map_or(crate::generate::PACKED_TOKEN as u64, |l| l as u64);
                let joined = 3 * token.max(1) + 2;
                held.map_or(joined, |w| joined.min(w as u64))
            }
            (None, _) => one,
        }
    };
    match format {
        // Digits and a delimiter.
        ExtractFormat::Csv => match kind {
            Kind::Int32 | Kind::Float32 => 7,
            Kind::Int64 | Kind::Decimal(..) | Kind::Float64 => 10,
            Kind::Bool => 2,
            Kind::Date => 11,
            Kind::DateTime => 20,
            Kind::Text => text() + 1,
        },
        // Dictionary and Snappy compression: measured at about half the fixed widths.
        ExtractFormat::Parquet => match kind {
            Kind::Int32 | Kind::Float32 | Kind::Date => 2,
            Kind::Int64 | Kind::Float64 | Kind::DateTime => 3,
            Kind::Decimal(..) => 5,
            Kind::Bool => 1,
            Kind::Text => text() + 1,
        },
        // Fixed width, as the writer stores the kind.
        ExtractFormat::Dta => match dta_storage(kind) {
            DtaStorage::Long => 4,
            DtaStorage::Double => 8,
            DtaStorage::Str => match kind {
                Kind::Decimal(precision, _) => u64::from(precision) + 2,
                _ => text(),
            },
        },
    }
}

/// `1.4 GiB`, `915 MiB`, `12 KiB`.
#[must_use]
pub fn human(bytes: u64) -> String {
    const UNITS: [(&str, u64); 3] = [("GiB", 1 << 30), ("MiB", 1 << 20), ("KiB", 1 << 10)];
    for (unit, size) in UNITS {
        if bytes >= size {
            #[allow(clippy::cast_precision_loss)]
            return format!("{:.1} {unit}", bytes as f64 / size as f64);
        }
    }
    format!("{bytes} B")
}

/// Person sources whose expected rows per person across all their years, summed over the
/// source's files, pass [`MAX_ROWS_PER_PERSON`].
#[must_use]
pub fn row_warnings(spec: &Spec) -> Vec<Warning> {
    #[derive(Default)]
    struct Source {
        rows_per_unit: f64,
        years: BTreeSet<Option<i32>>,
        admitted: u32,
        year_column: bool,
    }
    let mut sources: BTreeMap<&str, Source> = BTreeMap::new();
    for file in spec.files.iter().filter(|f| f.unit == Unit::Person) {
        let source = sources.entry(file.source.as_str()).or_default();
        let pool_mean = file
            .per_key
            .as_deref()
            .and_then(|name| spec.keys.get(name))
            .map_or(1.0, |p| p.mean);
        source.rows_per_unit = source.rows_per_unit.max(pool_mean * file.rows_per_unit);
        // A timeless file counts as one year.
        if file.years.is_empty() {
            source.years.insert(None);
        }
        source.years.extend(file.years.iter().map(|&y| Some(y)));
        // A person is in the register for the years its age bounds admit, at most.
        let admitted = u32::from(file.population.age_max.unwrap_or(100))
            .saturating_sub(u32::from(file.population.age_min.unwrap_or(0)))
            + 1;
        source.admitted = source.admitted.max(admitted);
        source.year_column |= file
            .columns
            .iter()
            .any(|c| c.attribute == Some(Attribute::Year));
    }
    let mut warnings = Vec::new();
    for (name, source) in sources {
        let years = source.years.len().min(source.admitted as usize);
        #[allow(clippy::cast_precision_loss)]
        let per_person = source.rows_per_unit * years as f64;
        if per_person <= MAX_ROWS_PER_PERSON {
            continue;
        }
        let cause = if source.year_column {
            format!("the source holds {years} years")
        } else {
            // Nothing in the files names the year, so the yearly rate repeats over every
            // year the source is held.
            format!(
                "its files have no year column, so its rate of {} rows per person and year repeats over {years} years",
                source.rows_per_unit
            )
        };
        warnings.push(Warning {
            code: "rows_per_person",
            at: name.to_owned(),
            message: format!(
                "expected {per_person:.0} rows per person ({cause}): order fewer years, or lower the \
                 source's rows_per_unit in the rules; generate refuses a run estimated above {} \
                 without --allow-large",
                human(MAX_BYTES)
            ),
        });
    }
    warnings
}
