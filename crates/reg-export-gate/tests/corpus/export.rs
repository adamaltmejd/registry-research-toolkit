//! `expect.export`: the values the gate wrote, decoded from the export.

use bytes::Bytes;
use serde_json::Value;

use crate::{Failures, Run};

/// An exported column's values as JSON: an integer as a JSON integer, a double
/// as a JSON number, null as null.
fn column_values(bytes: Vec<u8>, column: &str) -> Option<Vec<Value>> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float64Type, Int64Type};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
        .ok()?
        .build()
        .ok()?;
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.ok()?;
        let array = batch.column_by_name(column)?;
        match array.data_type() {
            arrow_schema::DataType::Int64 => out.extend(
                array
                    .as_primitive::<Int64Type>()
                    .iter()
                    .map(|v| v.map_or(Value::Null, Value::from)),
            ),
            arrow_schema::DataType::Float64 => out.extend(
                array
                    .as_primitive::<Float64Type>()
                    .iter()
                    .map(|v| v.map_or(Value::Null, Value::from)),
            ),
            _ => return None,
        }
    }
    Some(out)
}

/// An expected value as the double it names: a JSON number, or `"0x"` and 16 hex
/// digits for exactly those IEEE 754 bits (a value JSON text would need a
/// correctly rounded parser for).
fn expected_double(v: &Value) -> Option<f64> {
    v.as_str()
        .and_then(|s| s.strip_prefix("0x"))
        .and_then(|hex| u64::from_str_radix(hex, 16).ok())
        .map(f64::from_bits)
        .or_else(|| v.as_f64())
}

/// The values the gate wrote: per file and column in `expect.export`, exactly
/// those values (a double compared by its bits).
pub(crate) fn expect_export(f: &mut Failures, case: &Value, run: &Run) {
    let same = |got: &Value, want: &Value| match (got.as_i64(), want.as_i64()) {
        (Some(x), Some(y)) => x == y,
        _ => {
            got.is_null() == want.is_null()
                && got.as_f64().map(f64::to_bits) == expected_double(want).map(f64::to_bits)
        }
    };
    for (file, columns) in case["expect"]["export"].as_object().into_iter().flatten() {
        for (column, want) in columns.as_object().into_iter().flatten() {
            let want = want.as_array().expect("expected values");
            let got = std::fs::read(run.output.join(file))
                .ok()
                .and_then(|b| column_values(b, column));
            let ok = got.as_ref().is_some_and(|got| {
                got.len() == want.len() && got.iter().zip(want).all(|(g, w)| same(g, w))
            });
            f.check(ok, || format!("{file} {column}: {got:?}, not {want:?}"));
        }
    }
}
