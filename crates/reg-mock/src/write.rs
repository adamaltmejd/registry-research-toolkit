//! Write a generated [`Table`] the way `reg_mona_runner` writes the real file
//! (`reg_mona_runner/DESIGN.md`, "CSV" and "Types per format"), so analysis code reads
//! mock and real files alike. Every file says it is synthetic inside (a `.dta` dataset
//! label, Parquet key-value metadata); CSV has no place for it, so `mock_manifest.json`
//! beside the files says it for all.

use std::io::{Seek, Write};
use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder, Float64Builder, Int32Builder,
    Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use dta::stata::dta::byte_order::ByteOrder;
use dta::stata::dta::dta_writer::DtaWriter;
use dta::stata::dta::header::Header;
use dta::stata::dta::release::Release;
use dta::stata::dta::schema::Schema as DtaSchema;
use dta::stata::dta::value::Value;
use dta::stata::dta::variable::Variable;
use dta::stata::dta::variable_type::VariableType;
use dta::stata::missing_value::MissingValue;
use dta::stata::stata_double::StataDouble;
use dta::stata::stata_long::StataLong;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::basic::Compression;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;

use std::path::Path;

use reg_core::project::ExtractFormat;

use crate::Refusal;
use crate::generate::{Cell, Kind, Table};
use crate::spec::{DateFormat, DecimalMark, Quote, Spec, SpecColumn, TextEncoding, TextLayout};

/// The marker every mock file carries.
pub const MARKER: &str = "Synthetic mock data from reg-mock: not real records";

/// Stata dates count days from 1960-01-01; this crate's from 1970-01-01.
const STATA_EPOCH_DAYS: i64 = 3653;

/// The longest `str` a `.dta` file holds; longer text would be a `strL`, which mocks
/// never draw.
const MAX_STR: usize = 2045;

/// Record every directory prefix of `rel`, refusing two spellings of the same folder that
/// differ only by case.
fn record_folder_prefixes(
    rel: &str,
    dir_spellings: &mut std::collections::BTreeMap<Vec<String>, String>,
    case_conflicts: &mut std::collections::BTreeSet<(Vec<String>, String)>,
    refusals: &mut Vec<Refusal>,
) {
    let parts: Vec<&str> = rel.split('/').collect();
    for depth in 1..=parts.len() {
        let exact = parts[..depth].join("/");
        let folded: Vec<String> = parts[..depth].iter().map(|p| p.to_lowercase()).collect();
        match dir_spellings.get(&folded) {
            Some(existing) if existing != &exact => {
                if case_conflicts.insert((folded.clone(), exact.clone())) {
                    refusals.push(Refusal::new(
                        "file_path_conflict",
                        exact.clone(),
                        format!(
                            "folder {exact:?} differs from {existing:?} only by case, which \
                             would collide on a case-insensitive filesystem: use one spelling"
                        ),
                    ));
                }
            }
            None => {
                dir_spellings.insert(folded, exact);
            }
            Some(_) => {}
        }
    }
}

/// Validate every output file's folder path, stem, folder casing (one spelling per
/// case-insensitive directory so a case-insensitive filesystem never overwrites one
/// `mock_manifest.json` with another), and file/folder/manifest path collisions before
/// creating any output.
pub(crate) fn check_output_paths(
    entries: &[(Option<&str>, &str, &str)],
    refusals: &mut Vec<Refusal>,
) {
    let mut seen_stems: std::collections::BTreeSet<(Vec<String>, String)> =
        std::collections::BTreeSet::new();
    let mut dir_spellings: std::collections::BTreeMap<Vec<String>, String> =
        std::collections::BTreeMap::new();
    let mut case_conflicts: std::collections::BTreeSet<(Vec<String>, String)> =
        std::collections::BTreeSet::new();
    let mut folders_with_files: std::collections::BTreeSet<Vec<String>> =
        std::collections::BTreeSet::new();
    let mut folder_display: std::collections::BTreeMap<Vec<String>, String> =
        std::collections::BTreeMap::new();
    let mut data_files: Vec<(Vec<String>, String)> = Vec::new();

    for &(rel_opt, name, ext) in entries {
        let mut path_ok = true;
        if let Some(rel) = rel_opt
            && let Err(reason) = reg_core::manifest::safe_relative_path(rel)
        {
            refusals.push(Refusal::new("delivery_path_invalid", name, reason));
            path_ok = false;
        }
        let display_stem = match rel_opt {
            Some(rel) if path_ok => format!("{rel}/{name}"),
            _ => name.to_owned(),
        };
        let name_ok = match reg_core::manifest::safe_file_name(name) {
            Ok(()) => true,
            Err(reason) => {
                refusals.push(Refusal::new("file_name_invalid", &display_stem, reason));
                false
            }
        };
        let folded_dir: Vec<String> = if path_ok {
            rel_opt.map_or_default(|r| r.split('/').map(str::to_lowercase).collect())
        } else {
            Vec::new()
        };
        if path_ok && let Some(rel) = rel_opt {
            record_folder_prefixes(rel, &mut dir_spellings, &mut case_conflicts, refusals);
            folder_display
                .entry(folded_dir.clone())
                .or_insert_with(|| rel.to_owned());
        }
        if path_ok && name_ok {
            if !seen_stems.insert((folded_dir.clone(), name.to_lowercase())) {
                refusals.push(Refusal::new(
                    "file_name_collision",
                    &display_stem,
                    "two files would share this name (case ignored)",
                ));
            }
            folders_with_files.insert(folded_dir.clone());
            let mut folded_data = folded_dir;
            folded_data.push(format!("{name}.{ext}").to_lowercase());
            let display = match rel_opt {
                Some(rel) => format!("{rel}/{name}.{ext}"),
                None => format!("{name}.{ext}"),
            };
            data_files.push((folded_data, display));
        }
    }
    if entries.is_empty() {
        folders_with_files.insert(Vec::new());
    }
    for (folded_data, display) in data_files {
        if dir_spellings.contains_key(&folded_data) {
            refusals.push(Refusal::new(
                "file_path_conflict",
                display,
                "output file path collides with a delivery.path folder (case ignored)",
            ));
        } else if folded_data.last().map(String::as_str) == Some("mock_manifest.json") {
            refusals.push(Refusal::new(
                "file_path_conflict",
                display,
                "output file path collides with mock_manifest.json (case ignored)",
            ));
        }
    }
    for folded_dir in folders_with_files {
        let mut folded_manifest = folded_dir.clone();
        folded_manifest.push("mock_manifest.json".to_owned());
        if dir_spellings.contains_key(&folded_manifest) {
            let display = match folder_display.get(&folded_dir) {
                Some(dir_name) => format!("{dir_name}/mock_manifest.json"),
                None => "mock_manifest.json".to_owned(),
            };
            refusals.push(Refusal::new(
                "file_path_conflict",
                display,
                "mock_manifest.json collides with a delivery.path folder (case ignored)",
            ));
        }
    }
}

/// Write every table into `dir` in its format (the file's text layout when it states
/// one, else the spec's format), then `mock_manifest.json`.
///
/// # Panics
///
/// Never: the manifest is plain JSON.
///
/// # Errors
///
/// A located refusal for an I/O error or a value the format cannot hold.
pub fn write_all(
    spec: &Spec,
    tables: &[(String, Table)],
    dir: &Path,
    seed: u64,
    persons: u64,
) -> Result<(), Refusal> {
    let default_layout = TextLayout::default();
    // Validate every file path, name, folder casing, file/folder/manifest conflict and
    // text layout before creating or truncating any output, so a refusal in a later file
    // leaves no earlier or partial file behind.
    let entries: Vec<(Option<&str>, &str, &str)> = spec
        .files
        .iter()
        .zip(tables)
        .map(|(file, (name, _))| {
            (
                file.path.as_deref(),
                name.as_str(),
                file.extension(spec.format),
            )
        })
        .collect();
    let mut path_refusals = Vec::new();
    check_output_paths(&entries, &mut path_refusals);
    if let Some(refusal) = path_refusals.into_iter().next() {
        return Err(refusal);
    }
    for (file, (_, table)) in spec.files.iter().zip(tables) {
        let text_layout = file
            .text
            .as_ref()
            .or((spec.format == ExtractFormat::Csv).then_some(&default_layout));
        if let Some(layout) = text_layout {
            validate_csv(&file.display_stem(), &file.columns, table, layout)?;
        }
    }
    std::fs::create_dir_all(dir)
        .map_err(|e| Refusal::new("io", dir.display().to_string(), e.to_string()))?;
    let mut by_folder: std::collections::BTreeMap<Option<&str>, Vec<serde_json::Value>> =
        std::collections::BTreeMap::new();
    for (file, (name, table)) in spec.files.iter().zip(tables) {
        let folder = match &file.path {
            Some(rel) => dir.join(rel),
            None => dir.to_path_buf(),
        };
        std::fs::create_dir_all(&folder)
            .map_err(|e| Refusal::new("io", folder.display().to_string(), e.to_string()))?;
        let extension = file.extension(spec.format);
        let path = folder.join(format!("{name}.{extension}"));
        let at = path.display().to_string();
        let mut out = std::io::BufWriter::new(
            std::fs::File::create(&path)
                .map_err(|e| Refusal::new("io", at.clone(), e.to_string()))?,
        );
        let display_stem = file.display_stem();
        let result = match &file.text {
            Some(layout) => csv(&mut out, &display_stem, &file.columns, table, layout),
            None => match spec.format {
                ExtractFormat::Csv => csv(
                    &mut out,
                    &display_stem,
                    &file.columns,
                    table,
                    &default_layout,
                ),
                ExtractFormat::Parquet => parquet(&mut out, &file.columns, table)
                    .map_err(|message| Refusal::new("write_failed", at.clone(), message)),
                ExtractFormat::Dta => dta(&mut out, &file.columns, table)
                    .map_err(|message| Refusal::new("write_failed", at.clone(), message)),
            },
        }
        .and_then(|()| {
            out.flush()
                .map_err(|e| Refusal::new("write_failed", at.clone(), e.to_string()))
        });
        if let Err(mut refusal) = result {
            drop(out);
            if let Err(cleanup) = std::fs::remove_file(&path) {
                refusal.message = format!(
                    "{}; also failed to remove partial file {}: {cleanup}",
                    refusal.message,
                    path.display()
                );
            }
            return Err(refusal);
        }
        by_folder.entry(file.path.as_deref()).or_default().push(
            serde_json::json!({"file": format!("{name}.{extension}"), "rows": table.rows.len()}),
        );
    }
    write_manifests(spec, dir, seed, persons, by_folder)
}

fn write_manifests(
    spec: &Spec,
    dir: &Path,
    seed: u64,
    persons: u64,
    mut by_folder: std::collections::BTreeMap<Option<&str>, Vec<serde_json::Value>>,
) -> Result<(), Refusal> {
    if by_folder.is_empty() {
        by_folder.insert(None, Vec::new());
    }
    for (rel, written) in by_folder {
        let folder = match rel {
            Some(rel) => dir.join(rel),
            None => dir.to_path_buf(),
        };
        let manifest = serde_json::json!({
            "note": MARKER,
            "project": spec.project.name,
            "seed": seed,
            "persons": persons,
            "files": written,
        });
        let mut text = serde_json::to_string_pretty(&manifest).expect("serializes");
        text.push('\n');
        let path = folder.join("mock_manifest.json");
        std::fs::write(&path, text)
            .map_err(|e| Refusal::new("io", path.display().to_string(), e.to_string()))?;
    }
    Ok(())
}

/// Validate every header and text cell against `layout` (quoting, missing-marker
/// collisions, encoding) without writing anything.
fn validate_csv(
    file_name: &str,
    columns: &[SpecColumn],
    table: &Table,
    layout: &TextLayout,
) -> Result<(), Refusal> {
    if layout.encoding == TextEncoding::Utf8 && layout.quote == Quote::Needed {
        return Ok(());
    }
    let mut scratch = Vec::new();
    if layout.header {
        for column in columns {
            scratch.clear();
            let field = format_field(&column.name, layout, false).map_err(|message| {
                Refusal::new(
                    "code_invalid",
                    format!("{file_name}/{}", column.name),
                    message,
                )
            })?;
            push_encoded(&mut scratch, &field, layout.encoding).map_err(|message| {
                Refusal::new(
                    "code_invalid",
                    format!("{file_name}/{}", column.name),
                    message,
                )
            })?;
        }
    }
    for row in &table.rows {
        for (cell, column) in row.iter().zip(columns) {
            if let Cell::Text(s) = cell {
                scratch.clear();
                let field = format_field(s, layout, true).map_err(|message| {
                    Refusal::new(
                        "code_invalid",
                        format!("{file_name}/{}", column.name),
                        message,
                    )
                })?;
                push_encoded(&mut scratch, &field, layout.encoding).map_err(|message| {
                    Refusal::new(
                        "code_invalid",
                        format!("{file_name}/{}", column.name),
                        message,
                    )
                })?;
            }
        }
    }
    Ok(())
}

/// Write a delimited text table in `layout`. With [`TextLayout::default`], the bytes
/// match the extract runner's CSV.
///
/// # Errors
///
/// `code_invalid` when a character cannot be encoded in `layout.encoding`, a text value
/// needs quoting under `quote: none`, or a text value collides with `layout.missing`
/// under `quote: none`; `write_failed` on an I/O error.
pub fn csv(
    out: &mut impl Write,
    file_name: &str,
    columns: &[SpecColumn],
    table: &Table,
    layout: &TextLayout,
) -> Result<(), Refusal> {
    let sep = layout.separator.as_byte();
    let line_end = layout.line_end.as_bytes();
    let missing = layout.missing.as_bytes();
    let io_err = |e: std::io::Error| Refusal::new("write_failed", file_name, e.to_string());
    let mut line = Vec::new();
    if layout.header {
        for (i, column) in columns.iter().enumerate() {
            if i > 0 {
                line.push(sep);
            }
            let field = format_field(&column.name, layout, false).map_err(|message| {
                Refusal::new(
                    "code_invalid",
                    format!("{file_name}/{}", column.name),
                    message,
                )
            })?;
            push_encoded(&mut line, &field, layout.encoding).map_err(|message| {
                Refusal::new(
                    "code_invalid",
                    format!("{file_name}/{}", column.name),
                    message,
                )
            })?;
        }
        line.extend_from_slice(line_end);
        out.write_all(&line).map_err(io_err)?;
    }
    for row in &table.rows {
        line.clear();
        for (i, ((cell, kind), column)) in row.iter().zip(&table.kinds).zip(columns).enumerate() {
            if i > 0 {
                line.push(sep);
            }
            match cell {
                Cell::Null => line.extend_from_slice(missing),
                Cell::Int(n) => write!(line, "{n}").expect("a Vec<u8>"),
                Cell::Real(x) => line.extend_from_slice(real_with(*x, layout.decimal).as_bytes()),
                Cell::Decimal(v) => {
                    line.extend_from_slice(decimal_with(*v, *kind, layout.decimal).as_bytes());
                }
                Cell::Text(s) => {
                    let field = format_field(s, layout, true).map_err(|message| {
                        Refusal::new(
                            "code_invalid",
                            format!("{file_name}/{}", column.name),
                            message,
                        )
                    })?;
                    push_encoded(&mut line, &field, layout.encoding).map_err(|message| {
                        Refusal::new(
                            "code_invalid",
                            format!("{file_name}/{}", column.name),
                            message,
                        )
                    })?;
                }
                Cell::Date(day) => {
                    line.extend_from_slice(format_date(*day, layout.date).as_bytes());
                }
                Cell::DateTime(ms) => line.extend_from_slice(date_time(*ms).as_bytes()),
                Cell::Bool(b) => line.push(if *b { b'1' } else { b'0' }),
            }
        }
        line.extend_from_slice(line_end);
        out.write_all(&line).map_err(io_err)?;
    }
    Ok(())
}

/// Format a text field according to `layout.quote`, `layout.separator` and (for data
/// cells) `layout.missing`. Under `Quote::Needed`: quoted when empty, equal to the
/// missing marker (data cells), or holding a quote, the separator, a line break or edge
/// whitespace. Under `Quote::None`: refused when equal to the missing marker (data
/// cells) or holding the separator, a quote or a line break.
fn format_field(s: &str, layout: &TextLayout, is_data: bool) -> Result<String, &'static str> {
    let sep = layout.separator.as_char();
    let collides_missing = is_data && s == layout.missing.as_str();
    match layout.quote {
        Quote::Needed => {
            let must = s.is_empty()
                || collides_missing
                || s.contains(['"', sep, '\n', '\r'])
                || s.starts_with(char::is_whitespace)
                || s.ends_with(char::is_whitespace);
            if must {
                Ok(format!("\"{}\"", s.replace('"', "\"\"")))
            } else {
                Ok(s.to_owned())
            }
        }
        Quote::None => {
            if collides_missing {
                return Err(
                    "a text value equals the missing marker and cannot be written unambiguously \
                     with quote: none: set quote to needed, choose another missing marker, or \
                     fix the codes/rules",
                );
            }
            if s.contains(['"', sep, '\n', '\r']) {
                return Err(
                    "a text value contains the separator, a quote or a line break and cannot \
                     be written with quote: none: set quote to needed or fix the codes/rules",
                );
            }
            Ok(s.to_owned())
        }
    }
}

fn push_encoded(out: &mut Vec<u8>, text: &str, encoding: TextEncoding) -> Result<(), &'static str> {
    match encoding {
        TextEncoding::Utf8 => {
            out.extend_from_slice(text.as_bytes());
            Ok(())
        }
        TextEncoding::Windows1252 => {
            let (bytes, _, had_unmappable) = encoding_rs::WINDOWS_1252.encode(text);
            if had_unmappable {
                return Err(
                    "a text value contains a character that windows-1252 cannot encode: \
                     change encoding to utf-8 or fix the codes/rules",
                );
            }
            out.extend_from_slice(&bytes);
            Ok(())
        }
    }
}

fn format_date(day: i64, format: DateFormat) -> String {
    let iso = reg_core::issue::iso_day(day);
    match format {
        DateFormat::Iso => iso,
        DateFormat::Yyyymmdd => iso.replace('-', ""),
    }
}

/// A decimal's exact digits at its column's scale.
fn decimal(units: i128, kind: Kind) -> String {
    decimal_with(units, kind, DecimalMark::Dot)
}

fn decimal_with(units: i128, kind: Kind, mark: DecimalMark) -> String {
    let Kind::Decimal(_, scale) = kind else {
        return units.to_string();
    };
    let scale = usize::from(scale);
    let digits = format!("{:0>width$}", units.unsigned_abs(), width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    let sign = if units < 0 { "-" } else { "" };
    if scale == 0 {
        format!("{sign}{whole}")
    } else {
        format!("{sign}{whole}{}{fraction}", mark.as_char())
    }
}

fn real_with(x: f64, mark: DecimalMark) -> String {
    let text = real(x);
    match mark {
        DecimalMark::Dot => text,
        DecimalMark::Comma => text.replace('.', ","),
    }
}

/// A float to 15 significant digits, never in exponent form.
fn real(x: f64) -> String {
    {
        let digits = if x == 0.0 {
            0
        } else {
            #[allow(clippy::cast_possible_truncation)]
            let magnitude = x.abs().log10().floor() as i32;
            usize::try_from((14 - magnitude).max(0)).unwrap_or(0)
        };
        let fixed = format!("{x:.digits$}");
        if fixed.contains('.') {
            fixed.trim_end_matches('0').trim_end_matches('.').to_owned()
        } else {
            fixed
        }
    }
}

fn date_time(ms: i64) -> String {
    let (day, rest) = (ms.div_euclid(86_400_000), ms.rem_euclid(86_400_000) / 1000);
    format!(
        "{} {:02}:{:02}:{:02}",
        reg_core::issue::iso_day(day),
        rest / 3600,
        rest / 60 % 60,
        rest % 60
    )
}

/// # Errors
///
/// An Arrow or Parquet error.
pub fn parquet(
    out: &mut (impl Write + Send),
    columns: &[SpecColumn],
    table: &Table,
) -> Result<(), String> {
    let err = |e: &dyn std::fmt::Display| e.to_string();
    let mut fields = Vec::new();
    let mut arrays: Vec<ArrayRef> = Vec::new();
    for (i, (column, kind)) in columns.iter().zip(&table.kinds).enumerate() {
        let (data_type, array) = arrow_column(*kind, table.rows.iter().map(|r| &r[i]))?;
        fields.push(Field::new(&column.name, data_type, true));
        arrays.push(array);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), arrays).map_err(|e| err(&e))?;
    let properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_created_by("reg-mock".to_owned())
        .set_key_value_metadata(Some(vec![KeyValue::new(
            "reg_mock".to_owned(),
            MARKER.to_owned(),
        )]))
        .build();
    let options = ArrowWriterOptions::new().with_properties(properties);
    let mut writer =
        ArrowWriter::try_new_with_options(out, schema, options).map_err(|e| err(&e))?;
    writer.write(&batch).map_err(|e| err(&e))?;
    writer.close().map_err(|e| err(&e))?;
    Ok(())
}

/// One column's Arrow type and values.
fn arrow_column<'a>(
    kind: Kind,
    cells: impl Iterator<Item = &'a Cell>,
) -> Result<(DataType, ArrayRef), String> {
    let err = |e: &dyn std::fmt::Display| e.to_string();
    Ok(match kind {
        Kind::Int32 => {
            let mut b = Int32Builder::new();
            for c in cells {
                let n = int(c)
                    .map(i32::try_from)
                    .transpose()
                    .map_err(|_| "an integer past int32 in an int column")?;
                b.append_option(n);
            }
            (DataType::Int32, Arc::new(b.finish()))
        }
        Kind::Int64 => {
            let mut b = Int64Builder::new();
            cells.for_each(|c| b.append_option(int(c)));
            (DataType::Int64, Arc::new(b.finish()))
        }
        Kind::Decimal(p, s) => {
            let mut b = Decimal128Builder::new();
            for c in cells {
                b.append_option(match c {
                    Cell::Decimal(v) => Some(*v),
                    _ => None,
                });
            }
            let array = b
                .finish()
                .with_precision_and_scale(p, i8::try_from(s).map_err(|e| err(&e))?)
                .map_err(|e| err(&e))?;
            (
                DataType::Decimal128(p, i8::try_from(s).map_err(|e| err(&e))?),
                Arc::new(array),
            )
        }
        Kind::Float64 => {
            let mut b = Float64Builder::new();
            cells.for_each(|c| b.append_option(float(c)));
            (DataType::Float64, Arc::new(b.finish()))
        }
        Kind::Float32 => {
            let mut b = Float32Builder::new();
            for c in cells {
                #[allow(clippy::cast_possible_truncation)]
                let x = float(c).map(|x| x as f32);
                if x.is_some_and(|x| !x.is_finite()) {
                    return Err("a value past real's range in a real column".into());
                }
                b.append_option(x);
            }
            (DataType::Float32, Arc::new(b.finish()))
        }
        Kind::Bool => {
            let mut b = BooleanBuilder::new();
            cells.for_each(|c| {
                b.append_option(if let Cell::Bool(v) = c {
                    Some(*v)
                } else {
                    None
                });
            });
            (DataType::Boolean, Arc::new(b.finish()))
        }
        Kind::Date => {
            let mut b = Date32Builder::new();
            for c in cells {
                b.append_option(day(c).map(|d| i32::try_from(d).unwrap_or(i32::MAX)));
            }
            (DataType::Date32, Arc::new(b.finish()))
        }
        Kind::DateTime => {
            let mut b = TimestampMicrosecondBuilder::new().with_timezone("UTC");
            cells.for_each(|c| b.append_option(ms(c).map(|m| m * 1000)));
            (
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                Arc::new(b.finish()),
            )
        }
        Kind::Text => {
            let mut b = StringBuilder::new();
            cells.for_each(|c| {
                b.append_option(if let Cell::Text(s) = c { Some(s) } else { None });
            });
            (DataType::Utf8, Arc::new(b.finish()))
        }
    })
}

/// Stata 14+ (format 118), as haven writes it: per the runner's type table, `int` a
/// long, `bigint` and decimals of up to 15 digits a double, wider decimals text, days
/// `%td`, times `%tc`, text `str` with NULL as `""`. A column is named its `stata_name`
/// when it has one, labelled with the full name.
///
/// # Errors
///
/// An I/O or format error, or a value Stata cannot hold exactly (as the runner refuses).
pub fn dta(out: impl Write + Seek, columns: &[SpecColumn], table: &Table) -> Result<(), String> {
    let err = |e: &dyn std::fmt::Display| e.to_string();
    let mut schema = DtaSchema::builder();
    let mut seen_names = std::collections::BTreeSet::new();
    for (i, (column, kind)) in columns.iter().zip(&table.kinds).enumerate() {
        let variable_type = match dta_storage(*kind) {
            DtaStorage::Long => VariableType::Long,
            DtaStorage::Double => VariableType::Double,
            DtaStorage::Str => VariableType::FixedString(str_width(table, i, *kind)?),
        };
        let format = match (variable_type, *kind) {
            (VariableType::FixedString(w), _) => format!("%-{w}s"),
            (_, Kind::Int32 | Kind::Bool) => "%12.0g".to_owned(),
            (_, Kind::Int64 | Kind::Decimal(..)) => "%20.0g".to_owned(),
            (_, Kind::Float64 | Kind::Float32) => "%10.0g".to_owned(),
            (_, Kind::Date) => "%td".to_owned(),
            _ => "%tc".to_owned(),
        };
        let name = column.stata_name.as_deref().unwrap_or(&column.name);
        if !seen_names.insert(reg_core::fold_identity(name)) {
            return Err(format!(
                "two columns share the Stata variable name {name:?} (case ignored)"
            ));
        }
        let mut variable = Variable::builder(variable_type, name).format(format);
        if let Some(label) = &column.label {
            variable = variable.label(label.clone());
        }
        schema = schema.add_variable(variable);
    }
    let header = Header::builder(Release::V118, ByteOrder::LittleEndian)
        .dataset_label(MARKER)
        .build();
    let mut records = DtaWriter::new()
        .from_writer(out)
        .write_header(header)
        .map_err(|e| err(&e))?
        .write_schema(schema.build().map_err(|e| err(&e))?)
        .map_err(|e| err(&e))?
        .into_record_writer()
        .map_err(|e| err(&e))?;
    for row in &table.rows {
        let values = row
            .iter()
            .zip(&table.kinds)
            .map(|(cell, kind)| stata_value(*kind, cell))
            .collect::<Result<Vec<_>, _>>()?;
        records.write_record(&values).map_err(|e| err(&e))?;
    }
    records
        .into_long_string_writer()
        .map_err(|e| err(&e))?
        .into_value_label_writer()
        .map_err(|e| err(&e))?
        .finish()
        .map_err(|e| err(&e))?;
    Ok(())
}

/// How a `.dta` file stores a kind: the writer and the size estimate share it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DtaStorage {
    /// A 4-byte long.
    Long,
    /// An 8-byte double.
    Double,
    /// A fixed-width string.
    Str,
}

pub(crate) fn dta_storage(kind: Kind) -> DtaStorage {
    match kind {
        Kind::Int32 | Kind::Bool | Kind::Date => DtaStorage::Long,
        Kind::Decimal(p, _) if p > 15 => DtaStorage::Str,
        Kind::Text => DtaStorage::Str,
        Kind::Int64 | Kind::Decimal(..) | Kind::Float64 | Kind::Float32 | Kind::DateTime => {
            DtaStorage::Double
        }
    }
}

/// One cell as Stata holds it, or why it cannot (as the runner refuses it).
fn stata_value(kind: Kind, cell: &Cell) -> Result<Value<'_>, String> {
    Ok(match (kind, cell) {
        (Kind::Decimal(p, _), Cell::Decimal(v)) if p > 15 => {
            Value::String(decimal(*v, kind).into())
        }
        (Kind::Decimal(_, s), Cell::Decimal(v)) => {
            #[allow(clippy::cast_precision_loss)]
            let x = *v as f64 / 10f64.powi(i32::from(s));
            Value::Double(StataDouble::Present(x))
        }
        (Kind::Text, Cell::Null) => Value::string(""),
        (Kind::Decimal(p, _), Cell::Null) if p > 15 => Value::string(""),
        (Kind::Text, Cell::Text(s)) => Value::String(s.as_str().into()),
        (Kind::Int32 | Kind::Date | Kind::Bool, Cell::Null) => {
            Value::Long(StataLong::Missing(MissingValue::System))
        }
        (_, Cell::Null) => Value::Double(StataDouble::Missing(MissingValue::System)),
        (Kind::Int32, Cell::Int(n)) => {
            // Stata reserves the longs above 2147483620 for missing values.
            let n = i32::try_from(*n)
                .ok()
                .filter(|n| *n <= 2_147_483_620)
                .ok_or("a long past Stata's range: order it as Parquet or CSV")?;
            Value::Long(StataLong::Present(n))
        }
        (Kind::Bool, Cell::Bool(b)) => Value::Long(StataLong::Present(i32::from(*b))),
        (Kind::Date, Cell::Date(d)) => Value::Long(StataLong::Present(
            i32::try_from(d + STATA_EPOCH_DAYS).map_err(|e| e.to_string())?,
        )),
        (Kind::DateTime, Cell::DateTime(m)) => {
            #[allow(clippy::cast_precision_loss)]
            let stata_ms = (m + STATA_EPOCH_DAYS * 86_400_000) as f64;
            Value::Double(StataDouble::Present(stata_ms))
        }
        (_, Cell::Int(n)) => {
            if n.unsigned_abs() >= 1 << 53 {
                return Err("an integer at or past 2^53: order it as Parquet or CSV".into());
            }
            #[allow(clippy::cast_precision_loss)]
            Value::Double(StataDouble::Present(*n as f64))
        }
        (_, Cell::Real(x)) => {
            // Stata's largest double; above it the value reads back as missing.
            if x.abs() > 8.988_465_674_311_579e307 {
                return Err("a value past Stata's double range: order it as Parquet or CSV".into());
            }
            Value::Double(StataDouble::Present(*x))
        }
        (kind, cell) => return Err(format!("a {cell:?} in a {kind:?} column")),
    })
}

/// The widest value in bytes, at least 1, as haven sizes a `str`.
fn str_width(table: &Table, i: usize, kind: Kind) -> Result<u16, String> {
    let width = table
        .rows
        .iter()
        .map(|r| match &r[i] {
            Cell::Text(s) => s.len(),
            Cell::Real(x) => real(*x).len(),
            Cell::Decimal(v) => decimal(*v, kind).len(),
            _ => 0,
        })
        .max()
        .unwrap_or(0)
        .max(1);
    if width > MAX_STR {
        return Err(format!("a text longer than {MAX_STR} bytes"));
    }
    u16::try_from(width).map_err(|e| e.to_string())
}

fn int(cell: &Cell) -> Option<i64> {
    match cell {
        Cell::Int(n) => Some(*n),
        _ => None,
    }
}

fn float(cell: &Cell) -> Option<f64> {
    match cell {
        Cell::Real(x) => Some(*x),
        #[allow(clippy::cast_precision_loss)]
        Cell::Int(n) => Some(*n as f64),
        _ => None,
    }
}

fn day(cell: &Cell) -> Option<i64> {
    match cell {
        Cell::Date(d) => Some(*d),
        _ => None,
    }
}

fn ms(cell: &Cell) -> Option<i64> {
    match cell {
        Cell::DateTime(m) => Some(*m),
        _ => None,
    }
}
