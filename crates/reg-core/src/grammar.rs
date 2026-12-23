//! The FQID and period grammars (`crates/DESIGN.md`, "FQID grammar").
//!
//! FQIDs follow `crates/DESIGN.md` "FQID grammar"; periods take the seven token forms
//! listed there plus a `from..to` range. Each grammar has exactly one spelling per
//! value, so `Display` gives back the parsed string. The oracle is
//! `conformance/cases/grammar/`.

use std::fmt;
use std::str::FromStr;

/// A grammar refusal: which of the two grammars refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrammarError {
    InvalidRef,
    InvalidPeriod,
}

impl fmt::Display for GrammarError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidRef => {
                "not an FQID: provider, provider/register, provider/register/variable or \
                 set/provider/register/slug or class/classification, each slug lowercase ASCII kebab-case"
            }
            Self::InvalidPeriod => {
                "not a period: YYYY, YYYY-MM, YYYY-MM-DD, HTYYYY, VTYYYY, LAYYYY, YYYY-Q[1-4], \
                 YYYY-H[12] (years 1900-2099), or from..to with from not after to"
            }
        })
    }
}

impl std::error::Error for GrammarError {}

/// The discriminator of classification FQIDs, reserved as a slug everywhere.
const CLASSIFICATION_PREFIX: &str = "class";

/// The first segment of group refs (`conformance/api/operations.toml`, `show`), so no
/// provider may take it.
const GROUP_PREFIX: &str = "group";

/// The reserved leading segment for register-local presentation sets.
const SET_PREFIX: &str = "set";

/// A fully qualified identifier. The kind follows from the segment count and the
/// leading `class/` or `set/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fqid {
    Provider {
        provider: String,
    },
    Register {
        provider: String,
        register: String,
    },
    Variable {
        provider: String,
        register: String,
        variable: String,
    },
    /// A register-local presentation set, never a binding or order key.
    Set {
        provider: String,
        register: String,
        set: String,
    },
    Classification {
        classification: String,
    },
    /// `class/<family>/<version>`: a classification version (the catalog's
    /// `class_version.pid`).
    ClassVersion {
        family: String,
        version: String,
    },
}

/// The slug grammar: `^[a-z](?:-?[a-z0-9])*$` and not `class`.
#[must_use]
pub fn is_slug(s: &str) -> bool {
    let b = s.as_bytes();
    s != CLASSIFICATION_PREFIX
        && b.first().is_some_and(u8::is_ascii_lowercase)
        && b.last() != Some(&b'-')
        && !s.contains("--")
        && b.iter()
            .all(|&c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
}

/// The class-version segment: `^[a-z0-9][a-z0-9-]*$`. Versions are years and editions
/// (`2020`, `2007`), so a digit may lead.
fn is_version_slug(s: &str) -> bool {
    s.as_bytes()
        .first()
        .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        && s.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
}

impl FromStr for Fqid {
    type Err = GrammarError;

    fn from_str(s: &str) -> Result<Self, GrammarError> {
        let segs: Vec<&str> = s.split('/').collect();
        if segs[0] == CLASSIFICATION_PREFIX {
            return match segs[..] {
                [_, slug] if is_slug(slug) => Ok(Self::Classification {
                    classification: slug.to_owned(),
                }),
                [_, family, version] if is_slug(family) && is_version_slug(version) => {
                    Ok(Self::ClassVersion {
                        family: family.to_owned(),
                        version: version.to_owned(),
                    })
                }
                _ => Err(GrammarError::InvalidRef),
            };
        }
        if segs[0] == SET_PREFIX {
            return match segs[..] {
                [_, provider, register, set]
                    if is_slug(provider)
                        && !matches!(provider, GROUP_PREFIX | SET_PREFIX)
                        && is_slug(register)
                        && is_slug(set) =>
                {
                    Ok(Self::Set {
                        provider: provider.to_owned(),
                        register: register.to_owned(),
                        set: set.to_owned(),
                    })
                }
                _ => Err(GrammarError::InvalidRef),
            };
        }
        if segs[0] == GROUP_PREFIX || !segs.iter().all(|seg| is_slug(seg)) {
            return Err(GrammarError::InvalidRef);
        }
        match segs[..] {
            [p] => Ok(Self::Provider {
                provider: p.to_owned(),
            }),
            [p, r] => Ok(Self::Register {
                provider: p.to_owned(),
                register: r.to_owned(),
            }),
            [p, r, v] => Ok(Self::Variable {
                provider: p.to_owned(),
                register: r.to_owned(),
                variable: v.to_owned(),
            }),
            _ => Err(GrammarError::InvalidRef),
        }
    }
}

impl fmt::Display for Fqid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Provider { provider } => write!(f, "{provider}"),
            Self::Register { provider, register } => write!(f, "{provider}/{register}"),
            Self::Variable {
                provider,
                register,
                variable,
            } => write!(f, "{provider}/{register}/{variable}"),
            Self::Set {
                provider,
                register,
                set,
            } => write!(f, "{SET_PREFIX}/{provider}/{register}/{set}"),
            Self::Classification { classification } => {
                write!(f, "{CLASSIFICATION_PREFIX}/{classification}")
            }
            Self::ClassVersion { family, version } => {
                write!(f, "{CLASSIFICATION_PREFIX}/{family}/{version}")
            }
        }
    }
}

/// A Swedish school term: `HT` (autumn, July to December) or `VT` (spring, January to
/// June).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Term {
    Ht,
    Vt,
}

/// One period token. Years are 1900..=2099; months, quarters, halves and days are
/// calendar-valid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeriodToken {
    /// `YYYY`
    Year(u16),
    /// `YYYY-MM`
    Month { year: u16, month: u8 },
    /// `YYYY-MM-DD`
    Day { year: u16, month: u8, day: u8 },
    /// `HTYYYY`, `VTYYYY`
    Term { term: Term, year: u16 },
    /// `LAYYYY`: July `YYYY` through June `YYYY+1`.
    SchoolYear(u16),
    /// `YYYY-Q[1-4]`
    Quarter { year: u16, quarter: u8 },
    /// `YYYY-H[12]`
    Half { year: u16, half: u8 },
}

/// A `period` parameter: one token, or an inclusive `from..to` range whose start is
/// not after its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Period {
    Token(PeriodToken),
    Range { from: PeriodToken, to: PeriodToken },
}

pub(crate) type Date = (u16, u8, u8);

fn last_day(year: u16, month: u8) -> u8 {
    match month {
        2 if year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400)) => {
            29
        }
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Exactly `n` ASCII digits.
fn digits(s: &str, n: usize) -> Option<u16> {
    (s.len() == n && s.bytes().all(|b| b.is_ascii_digit()))
        .then(|| s.parse().ok())
        .flatten()
}

fn year(s: &str) -> Option<u16> {
    digits(s, 4).filter(|y| (1900..=2099).contains(y))
}

/// Exactly `n` ASCII digits with a value in `1..=max`.
fn ordinal(s: &str, n: usize, max: u8) -> Option<u8> {
    digits(s, n)
        .and_then(|v| u8::try_from(v).ok())
        .filter(|v| (1..=max).contains(v))
}

impl PeriodToken {
    pub(crate) fn parse(s: &str) -> Option<Self> {
        if let Some(y) = s.strip_prefix("LA") {
            return year(y).map(Self::SchoolYear);
        }
        for (prefix, term) in [("HT", Term::Ht), ("VT", Term::Vt)] {
            if let Some(y) = s.strip_prefix(prefix) {
                return year(y).map(|year| Self::Term { term, year });
            }
        }
        let y = year(s.get(..4)?)?;
        let rest = &s[4..];
        if rest.is_empty() {
            return Some(Self::Year(y));
        }
        let rest = rest.strip_prefix('-')?;
        if let Some(q) = rest.strip_prefix('Q') {
            return ordinal(q, 1, 4).map(|quarter| Self::Quarter { year: y, quarter });
        }
        if let Some(h) = rest.strip_prefix('H') {
            return ordinal(h, 1, 2).map(|half| Self::Half { year: y, half });
        }
        let month = ordinal(rest.get(..2)?, 2, 12)?;
        match &rest[2..] {
            "" => Some(Self::Month { year: y, month }),
            d => {
                let day = ordinal(d.strip_prefix('-')?, 2, last_day(y, month))?;
                Some(Self::Day {
                    year: y,
                    month,
                    day,
                })
            }
        }
    }

    /// The first and last day the token covers.
    pub(crate) fn bounds(self) -> (Date, Date) {
        let months = |y: u16, lo: u8, hi: u8| ((y, lo, 1), (y, hi, last_day(y, hi)));
        match self {
            Self::Year(y) => months(y, 1, 12),
            Self::Month { year, month } => months(year, month, month),
            Self::Day { year, month, day } => ((year, month, day), (year, month, day)),
            Self::Term {
                term: Term::Vt,
                year,
            } => months(year, 1, 6),
            Self::Term {
                term: Term::Ht,
                year,
            } => months(year, 7, 12),
            Self::SchoolYear(y) => ((y, 7, 1), (y + 1, 6, 30)),
            Self::Quarter { year, quarter } => months(year, 3 * quarter - 2, 3 * quarter),
            Self::Half { year, half } => months(year, 6 * half - 5, 6 * half),
        }
    }
}

impl Period {
    /// The first and last day the period covers, as ISO dates (`2019-02` is
    /// `2019-02-01` to `2019-02-28`).
    #[must_use]
    pub fn iso_bounds(self) -> (String, String) {
        let (from, to) = match self {
            Self::Token(t) => (t, t),
            Self::Range { from, to } => (from, to),
        };
        (iso(from.bounds().0), iso(to.bounds().1))
    }
}

pub(crate) fn iso((y, m, d): Date) -> String {
    format!("{y:04}-{m:02}-{d:02}")
}

/// `YYYY-MM-DD` as a calendar date: the day is checked against its month, so
/// `2019-02-29` is not a date.
fn iso_date(text: &str) -> Option<Date> {
    let bytes = text.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    let year = digits(&text[..4], 4)?;
    let month = ordinal(&text[5..7], 2, 12)?;
    let day = ordinal(&text[8..], 2, last_day(year, month))?;
    Some((year, month, day))
}

/// Days from 1970-01-01 to an ISO date (negative before it), the catalog's day number
/// (`crates/DESIGN.md`, "The catalog builder"); `None` for a string that is not a
/// calendar date. The builder computes over inclusive ISO intervals and writes
/// half-open day numbers: `start` as is, `end` as the day after.
#[must_use]
pub fn iso_day_number(s: &str) -> Option<i64> {
    let (y, m, d) = iso_date(s)?;
    Some(days_from_civil(y.into(), m.into(), d.into()))
}

/// Days from 1970-01-01 to a proleptic Gregorian date (Howard Hinnant's
/// `days_from_civil`, with March as the first month of the year). `month` is 1 to 12;
/// the date is not checked against its month.
#[must_use]
pub fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (i64::from(month) + 9) % 12;
    let doy = (153 * mp + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The `(year, month, day)` of a day number: the inverse of [`days_from_civil`].
///
/// # Panics
///
/// Never: a month is 1 to 12 and a day 1 to 31.
#[must_use]
pub fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let part = |v: i64| u32::try_from(v).expect("a month or a day");
    (year, part(month), part(day))
}

/// The day after an inclusive ISO upper bound. The open-ended `9999-12-31` and a
/// string that is not a calendar date are returned as is.
#[must_use]
pub fn next_iso_day(s: &str) -> String {
    match iso_date(s) {
        Some((9999, 12, 31)) | None => s.to_owned(),
        Some((y, 12, 31)) => iso((y + 1, 1, 1)),
        Some((y, m, d)) if d == last_day(y, m) => iso((y, m + 1, 1)),
        Some((y, m, d)) => iso((y, m, d + 1)),
    }
}

/// The ISO date `months` calendar months after `s`. The day is kept, clamped to the
/// target month, and a month's last day maps to the target month's last day. `None` for
/// a string that is not a calendar date or a result past year 9999.
#[must_use]
pub fn add_iso_months(s: &str, months: u32) -> Option<String> {
    let (y, m, d) = iso_date(s)?;
    let total = (u32::from(y) * 12 + u32::from(m) - 1).checked_add(months)?;
    let year = u16::try_from(total / 12).ok().filter(|&y| y <= 9999)?;
    let month = u8::try_from(total % 12 + 1).ok()?;
    let last = last_day(year, month);
    let day = if d == last_day(y, m) {
        last
    } else {
        d.min(last)
    };
    Some(iso((year, month, day)))
}

/// The day before an ISO date; a string that is not a calendar date is returned as
/// is.
#[must_use]
pub fn prev_iso_day(s: &str) -> String {
    match iso_date(s) {
        None => s.to_owned(),
        Some((y, 1, 1)) => iso((y.saturating_sub(1), 12, 31)),
        Some((y, m, 1)) => iso((y, m - 1, last_day(y, m - 1))),
        Some((y, m, d)) => iso((y, m, d - 1)),
    }
}

/// The coarsest period token whose bounds are exactly `lo..hi` (ISO dates), else the
/// explicit `lo..hi`. A term wins over the half-year it equals. Only the school year
/// and the day are held to the grammar's years.
#[must_use]
pub fn period_token_for_bounds(lo: &str, hi: &str) -> String {
    let explicit = || format!("{lo}..{hi}");
    let (Some(l), Some(h)) = (iso_date(lo), iso_date(hi)) else {
        return explicit();
    };
    let (y, in_grammar) = (l.0, (1900..=2099).contains(&l.0));
    let mut candidates = Vec::new();
    if in_grammar {
        candidates.push(PeriodToken::SchoolYear(y));
    }
    if h.0 == y {
        candidates.extend([
            PeriodToken::Year(y),
            PeriodToken::Term {
                term: Term::Vt,
                year: y,
            },
            PeriodToken::Term {
                term: Term::Ht,
                year: y,
            },
            PeriodToken::Month {
                year: y,
                month: l.1,
            },
        ]);
        candidates.extend((1..=4).map(|quarter| PeriodToken::Quarter { year: y, quarter }));
    }
    if l == h && in_grammar {
        candidates.push(PeriodToken::Day {
            year: y,
            month: l.1,
            day: l.2,
        });
    }
    candidates
        .into_iter()
        .find(|t| t.bounds() == (l, h))
        .map_or_else(explicit, |t| t.to_string())
}

impl FromStr for Period {
    type Err = GrammarError;

    fn from_str(s: &str) -> Result<Self, GrammarError> {
        let token = |t: &str| PeriodToken::parse(t).ok_or(GrammarError::InvalidPeriod);
        let Some((from, to)) = s.split_once("..") else {
            return token(s).map(Self::Token);
        };
        let (from, to) = (token(from)?, token(to)?);
        if from.bounds().0 > to.bounds().1 {
            return Err(GrammarError::InvalidPeriod);
        }
        Ok(Self::Range { from, to })
    }
}

impl fmt::Display for PeriodToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Year(y) => write!(f, "{y}"),
            Self::Month { year, month } => write!(f, "{year}-{month:02}"),
            Self::Day { year, month, day } => write!(f, "{year}-{month:02}-{day:02}"),
            Self::Term {
                term: Term::Ht,
                year,
            } => write!(f, "HT{year}"),
            Self::Term {
                term: Term::Vt,
                year,
            } => write!(f, "VT{year}"),
            Self::SchoolYear(y) => write!(f, "LA{y}"),
            Self::Quarter { year, quarter } => write!(f, "{year}-Q{quarter}"),
            Self::Half { year, half } => write!(f, "{year}-H{half}"),
        }
    }
}

impl fmt::Display for Period {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Token(t) => write!(f, "{t}"),
            Self::Range { from, to } => write!(f, "{from}..{to}"),
        }
    }
}
