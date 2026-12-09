//! Backstop: no published value, text or number, has a personnummer or
//! samordningsnummer shape ([`reg_core::identifier_shape`]). A backstop only:
//! a pattern scan cannot establish safety, and organisationsnummer share the
//! shape and also match. It scans what the gate publishes, its counts and
//! rounded figures included; check-only and review-flag columns are never
//! exported, so they are not scanned.

use arrow_array::ArrayRef;
use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type, Int64Type};
use reg_core::identifier_shape;

use crate::disclosure::Published;
use crate::{Code, ColumnType, Finding, Refusal};

/// A column's cells as the scan reads them: strings as written, integers in
/// full, dates as their day number, doubles by the whole-number part of a
/// finite value (an identifier stored as a number is whole; the digits of a
/// fraction would match by chance). Booleans are not scanned. A published
/// integer is an `int64`.
fn texts(array: &ArrayRef, ty: ColumnType) -> Vec<String> {
    match ty {
        ColumnType::String => array
            .as_string::<i32>()
            .iter()
            .flatten()
            .map(str::to_owned)
            .collect(),
        ColumnType::Integer => array
            .as_primitive::<Int64Type>()
            .iter()
            .flatten()
            .map(|v| v.to_string())
            .collect(),
        ColumnType::Date => array
            .as_primitive::<Date32Type>()
            .iter()
            .flatten()
            .map(|v| v.to_string())
            .collect(),
        ColumnType::Double => array
            .as_primitive::<Float64Type>()
            .iter()
            .flatten()
            .filter(|v| v.is_finite())
            .map(|v| format!("{:.0}", v.trunc()))
            .collect(),
        ColumnType::Boolean => Vec::new(),
    }
}

pub(crate) fn check(published: &[Published]) -> Result<(), Refusal> {
    let mut findings = Vec::new();
    for file in published {
        for (col, array) in file.spec.columns.iter().zip(&file.columns) {
            if texts(array, col.ty).iter().any(|t| identifier_shape(t)) {
                findings.push(Finding::column(
                    "identifier_pattern",
                    &file.spec.name,
                    &col.name,
                ));
            }
        }
    }
    if findings.is_empty() {
        Ok(())
    } else {
        Err(Refusal {
            code: Code::Backstop,
            findings,
        })
    }
}
