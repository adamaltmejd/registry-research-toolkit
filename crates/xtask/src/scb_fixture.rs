//! `cargo xtask scb-fixture`: write the build fixture's SCB export,
//! `crates/reg-build/fixture/assets/fixture/scb.zip`, from its readable source in
//! `crates/reg-build/fixture/scb-export/`, and print the sha256 its pin in
//! `crates/reg-build/fixture/curation/inputs.toml` must carry.
//!
//! The archive is in the shape SCB delivers (`bcp -N`): per table, an XML format file
//! `<table>.xml` (UTF-16LE with a byte order mark) and the native data `<table>.bcp`.
//! The source is one `<table>.csv` per table: UTF-8, `|`-delimited, double-quoted where
//! needed, a header of `Name:SQLTYPE` cells, and `\N` for NULL. Text is `NCharPrefix`;
//! an integer or smalldatetime column is `NativeFixed` when the source has no NULL in
//! it, else `NativePrefix`, as SQL Server writes NOT NULL and nullable columns. Dates
//! are ISO days at midnight. The archive is stored uncompressed with fixed timestamps,
//! so it is byte-identical on every run. Exit 1 on a refused source, 2 on a usage error.

use std::fmt::Write as _;
use std::io::Write as _;
use std::path::Path;

const EXIT_REFUSED: u8 = 1;
const EXIT_USAGE: u8 = 2;

pub const SOURCE: &str = "crates/reg-build/fixture/scb-export";
pub const ARCHIVE: &str = "crates/reg-build/fixture/assets/fixture/scb.zip";

const NULL: &str = "\\N";

#[must_use]
pub fn main(args: &[String]) -> u8 {
    if !args.is_empty() {
        eprintln!("usage: cargo xtask scb-fixture");
        return EXIT_USAGE;
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    match archive(&root.join(SOURCE)) {
        Ok(bytes) => {
            if let Err(e) = std::fs::write(root.join(ARCHIVE), &bytes) {
                eprintln!("error: {ARCHIVE}: {e}");
                return EXIT_REFUSED;
            }
            println!("wrote {ARCHIVE}, sha256 {}", reg_core::sha256_hex(&bytes));
            0
        }
        Err(message) => {
            eprintln!("error: {message}");
            EXIT_REFUSED
        }
    }
}

/// The archive's bytes from the source directory `source`.
///
/// # Errors
/// An unreadable source, or a cell that does not fit its column's type.
pub fn archive(source: &Path) -> Result<Vec<u8>, String> {
    let mut tables = Vec::new();
    for entry in std::fs::read_dir(source).map_err(|e| format!("{}: {e}", source.display()))? {
        let path = entry.map_err(|e| e.to_string())?.path();
        if path.extension().is_some_and(|e| e == "csv") {
            tables.push(path);
        }
    }
    tables.sort();
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Stored)
        .last_modified_time(
            zip::DateTime::from_date_and_time(2026, 1, 1, 0, 0, 0).map_err(|e| e.to_string())?,
        );
    for path in tables {
        let table = path.file_stem().unwrap_or_default().to_string_lossy();
        let (format, data) = encode(&path).map_err(|m| format!("{}: {m}", path.display()))?;
        for (name, bytes) in [
            (format!("{table}.xml"), format),
            (format!("{table}.bcp"), data),
        ] {
            zip.start_file(name, options).map_err(|e| e.to_string())?;
            zip.write_all(&bytes).map_err(|e| e.to_string())?;
        }
    }
    Ok(zip.finish().map_err(|e| e.to_string())?.into_inner())
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Text,
    Int(usize),
    Date,
}

/// One source table as its format file and data file.
fn encode(path: &Path) -> Result<(Vec<u8>, Vec<u8>), String> {
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(b'|')
        .from_path(path)
        .map_err(|e| e.to_string())?;
    let mut columns = Vec::new();
    for cell in reader.headers().map_err(|e| e.to_string())? {
        let (name, sql) = cell
            .split_once(':')
            .ok_or_else(|| format!("header {cell:?} is not Name:SQLTYPE"))?;
        let kind = match sql {
            "SQLVARYCHAR" => Kind::Text,
            "SQLSMALLINT" => Kind::Int(2),
            "SQLINT" => Kind::Int(4),
            "SQLBIGINT" => Kind::Int(8),
            "SQLDATETIM4" => Kind::Date,
            other => return Err(format!("{name}: SQL type {other}")),
        };
        columns.push((name.to_owned(), sql.to_owned(), kind));
    }
    let rows: Vec<csv::StringRecord> = reader
        .records()
        .collect::<Result<_, _>>()
        .map_err(|e| e.to_string())?;
    let nullable: Vec<bool> = (0..columns.len())
        .map(|c| rows.iter().any(|r| &r[c] == NULL))
        .collect();

    let mut data = Vec::new();
    for (i, row) in rows.iter().enumerate() {
        for (c, (name, _, kind)) in columns.iter().enumerate() {
            let cell = &row[c];
            let at = || format!("row {}: {name}: {cell:?}", i + 1);
            let value = match (*kind, cell == NULL) {
                (_, true) => None,
                (Kind::Text, false) => Some(
                    cell.encode_utf16()
                        .flat_map(u16::to_le_bytes)
                        .collect::<Vec<u8>>(),
                ),
                (Kind::Int(n), false) => {
                    let v: i64 = cell.parse().map_err(|_| at())?;
                    let bytes = match n {
                        2 => i16::try_from(v).map_err(|_| at())?.to_le_bytes().to_vec(),
                        4 => i32::try_from(v).map_err(|_| at())?.to_le_bytes().to_vec(),
                        _ => v.to_le_bytes().to_vec(),
                    };
                    Some(bytes)
                }
                (Kind::Date, false) => {
                    let day = reg_core::iso_day_number(cell).ok_or_else(at)? + 25_567;
                    let day = u16::try_from(day).map_err(|_| at())?;
                    Some([day.to_le_bytes(), [0, 0]].concat())
                }
            };
            match (kind, value) {
                (Kind::Text, None) => data.extend_from_slice(&[0xFF, 0xFF]),
                (Kind::Text, Some(v)) => {
                    let len = u16::try_from(v.len()).map_err(|_| at())?;
                    data.extend_from_slice(&len.to_le_bytes());
                    data.extend_from_slice(&v);
                }
                (_, None) => data.push(0xFF),
                (_, Some(v)) => {
                    if nullable[c] {
                        data.push(u8::try_from(v.len()).expect("at most 8 bytes"));
                    }
                    data.extend_from_slice(&v);
                }
            }
        }
    }

    let mut xml = String::from(
        "<?xml version=\"1.0\"?>\r\n<BCPFORMAT xmlns=\"http://schemas.microsoft.com/sqlserver/2004/bulkload/format\" xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\">\r\n <RECORD>\r\n",
    );
    for (c, (_, _, kind)) in columns.iter().enumerate() {
        let id = c + 1;
        let field = match kind {
            Kind::Text => "xsi:type=\"NCharPrefix\" PREFIX_LENGTH=\"2\" MAX_LENGTH=\"10000\" COLLATION=\"Finnish_Swedish_CI_AS\"".to_owned(),
            _ if nullable[c] => "xsi:type=\"NativePrefix\" PREFIX_LENGTH=\"1\"".to_owned(),
            Kind::Int(n) => format!("xsi:type=\"NativeFixed\" LENGTH=\"{n}\""),
            Kind::Date => "xsi:type=\"NativeFixed\" LENGTH=\"4\"".to_owned(),
        };
        writeln!(xml, "  <FIELD ID=\"{id}\" {field}/>\r").expect("writing to a String");
    }
    xml.push_str(" </RECORD>\r\n <ROW>\r\n");
    for (c, (name, sql, _)) in columns.iter().enumerate() {
        writeln!(
            xml,
            "  <COLUMN SOURCE=\"{}\" NAME=\"{name}\" xsi:type=\"{sql}\"/>\r",
            c + 1
        )
        .expect("writing to a String");
    }
    xml.push_str(" </ROW>\r\n</BCPFORMAT>\r\n");
    let format = [0xFF, 0xFE]
        .into_iter()
        .chain(xml.encode_utf16().flat_map(u16::to_le_bytes))
        .collect();
    Ok((format, data))
}
