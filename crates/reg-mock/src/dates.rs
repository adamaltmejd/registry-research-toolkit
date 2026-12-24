//! A column's date encoding and special values (crates/reg-mock/DESIGN.md, "Dates"):
//! how a day and a special value are written, and what a column's storage can hold.

use reg_core::SpecialValue;
use reg_core::manifest::Encoding;
use reg_core::project::ExtractFormat;

use crate::Refusal;
use crate::generate::{Kind, holds_exact};
use crate::spec::SpecColumn;

/// A day standing for any a column may draw, where only the written width and digits
/// matter: an odd number past 2^24, which a `real` column does not hold.
const SAMPLE_DAY: &str = "2099-12-31";

/// `day` (days since 1970-01-01) written in `encoding`.
pub(crate) fn spell(day: i64, encoding: Encoding) -> String {
    let mut iso = reg_core::issue::iso_day(day);
    match encoding {
        Encoding::Date => {}
        Encoding::Year => iso.truncate(4),
        Encoding::Yyyymm => {
            iso.truncate(7);
            iso.remove(4);
        }
        Encoding::Yyyymmdd => iso.retain(|c| c != '-'),
    }
    iso
}

/// A special value as a column of `encoding` writes it: a form filled from `day`, and
/// eight digits hyphenated under `date`. Without an encoding (a native date), as stated.
pub(crate) fn special_text(code: &str, day: i64, encoding: Option<Encoding>) -> String {
    let digits = spell(day, Encoding::Yyyymmdd);
    let text = match code {
        "YYYYMM00" => format!("{}00", &digits[..6]),
        "YYYY0000" => format!("{}0000", &digits[..4]),
        "YYYY00" => format!("{}00", &digits[..4]),
        exact => exact.to_owned(),
    };
    match encoding {
        Some(Encoding::Date) if text.len() == 8 => {
            format!("{}-{}-{}", &text[..4], &text[4..6], &text[6..])
        }
        _ => text,
    }
}

/// Whether `column` is written as a native date, which states no encoding.
pub(crate) fn native(kind: Kind) -> bool {
    matches!(kind, Kind::Date | Kind::DateTime)
}

/// The published type `kind` is written as, for [`Encoding::fits`].
fn dtype_of(kind: Kind) -> Option<&'static str> {
    Some(match kind {
        Kind::Text => "text",
        Kind::Int32 | Kind::Int64 => "integer",
        Kind::Decimal(..) | Kind::Float64 | Kind::Float32 => "decimal",
        Kind::Date => "date",
        Kind::DateTime => "datetime",
        Kind::Bool => return None,
    })
}

/// The column's text width: the storage's where the storage is stated, else the
/// catalog's. A length of -1 (`varchar(max)`) is no limit.
fn width(column: &SpecColumn) -> Option<i64> {
    column
        .storage
        .as_ref()
        .map_or(column.length, |s| s.length)
        .filter(|length| *length > 0)
}

/// Whether `column` in `format` can hold a date written in `encoding`. A native date
/// column cannot: its type already says how it is written.
pub(crate) fn encoding_holds(
    column: &SpecColumn,
    format: ExtractFormat,
    encoding: Encoding,
) -> bool {
    let Ok(kind) = Kind::of(column, format) else {
        return false;
    };
    let sample = reg_core::iso_day_number(SAMPLE_DAY).expect("an ISO day");
    dtype_of(kind).is_some_and(|dtype| encoding.fits(Some(dtype), width(column)))
        && holds_exact(column, format, &spell(sample, encoding))
}

/// Keep the special values a date column can hold, and none on any other column: one
/// that is coded, or holds a date neither natively nor in an encoding. `stated`: the
/// project states them (`stored.special_values`), so what does not fit is refused.
pub(crate) fn settle_special_values(
    column: &mut SpecColumn,
    format: ExtractFormat,
    stated: bool,
    at: &str,
) -> Result<(), Refusal> {
    let Ok(kind) = Kind::of(column, format) else {
        column.special_values.clear();
        return Ok(());
    };
    if !column.codes.is_empty()
        || column.packed.is_some()
        || !(native(kind) || column.encoding.is_some())
    {
        column.special_values.clear();
        return if stated {
            Err(Refusal::new(
                "special_values_not_date",
                at,
                "stored.special_values applies to a date column: a native date, or one \
                 with a date encoding and no code list. Remove it, or state \
                 stored.date_encoding",
            ))
        } else {
            Ok(())
        };
    }
    let sample = reg_core::iso_day_number(SAMPLE_DAY).expect("an ISO day");
    let encoding = column.encoding.filter(|_| !native(kind));
    let fits = |code: &String| {
        let value = SpecialValue {
            code: code.clone(),
            label: None,
        };
        SpecialValue::is_code(code)
            && value.fits(dtype_of(kind), width(column), encoding)
            && holds_exact(column, format, &special_text(code, sample, encoding))
    };
    if stated && let Some(code) = column.special_values.iter().find(|c| !fits(c)) {
        let refusal = Refusal::new(
            "special_value_incompatible",
            at,
            format!(
                "the special value {code:?} cannot be written to this column's storage and \
                 date encoding: fix stored.special_values, stored.date_encoding or \
                 stored.type"
            ),
        );
        // Dropped, so the check of the built spec does not refuse the column again.
        column.special_values.clear();
        return Err(refusal);
    }
    let kept: Vec<String> = column
        .special_values
        .iter()
        .filter(|c| fits(c))
        .cloned()
        .collect();
    column.special_values = kept;
    Ok(())
}

/// Eight digits `YYYYMMDD` as `YYYY-MM-DD`; other text as it is.
pub(crate) fn to_iso(text: &str) -> String {
    if text.len() == 8 && text.bytes().all(|b| b.is_ascii_digit()) {
        format!("{}-{}-{}", &text[..4], &text[4..6], &text[6..])
    } else {
        text.to_owned()
    }
}

/// A calendar day written `YYYY-MM-DD` or `YYYYMMDD`, as its eight digits.
pub(crate) fn calendar_digits(code: &str) -> Option<String> {
    let iso = to_iso(code);
    reg_core::iso_day_number(&iso)?;
    Some(iso.replace('-', ""))
}
