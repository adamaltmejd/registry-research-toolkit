//! SQL Server `bcp` native files in Unicode mode (`bcp -N`), each read through its XML
//! format file (`bcp format -x`), which names the columns and gives each field's
//! encoding and SQL type. The data file has no header and no row separator: a row is its
//! fields in order.
//!
//! Field encodings: `NativePrefix` (a one-byte length, `0xFF` for NULL, then the native
//! value), `NativeFixed` (the native value, never NULL) and `NCharPrefix` (a two-byte
//! length in bytes, `0xFFFF` for NULL, then UTF-16LE text). SQL types: `SQLINT`,
//! `SQLBIGINT` and `SQLSMALLINT` (little-endian two's complement), `SQLDATETIM4`
//! (smalldatetime: days since 1900-01-01, then minutes of the day, two little-endian
//! `u16`s) and `SQLVARYCHAR`/`SQLNVARCHAR` (text). Anything else is refused when the
//! format file is read, so an export in another shape fails before its data does.

use std::io::{BufRead, BufReader, Read};

use quick_xml::events::Event;

use crate::{ReadError, error};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Encoding {
    /// A length prefix of this many bytes before a native value.
    NativePrefix,
    /// A native value of this many bytes, never NULL.
    NativeFixed(usize),
    /// A two-byte length prefix before UTF-16LE text.
    NCharPrefix,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Text,
    Int(usize),
    SmallDateTime,
}

/// A table in `bcp -N` form, streamed one row at a time.
pub struct Table<R> {
    input: String,
    data: BufReader<R>,
    names: Vec<String>,
    fields: Vec<(Encoding, Kind)>,
    /// The current row's field bytes, and each field's span in them (`None` for NULL).
    buf: Vec<u8>,
    spans: Vec<Option<(usize, usize)>>,
    row: u64,
}

impl<R: Read> Table<R> {
    /// The table whose format file is `format` (the XML as delivered, UTF-16 with a byte
    /// order mark or UTF-8) and whose rows are `data`; `input` locates errors.
    ///
    /// # Errors
    /// A format file that is not a bcp XML format, or one with a field encoding, SQL
    /// type or prefix length this module does not read.
    pub fn open(format: &[u8], data: R, input: &str) -> Result<Self, ReadError> {
        let xml =
            text_of(format).ok_or_else(|| error(input, "format file: not UTF-16 or UTF-8"))?;
        let (fields, columns) =
            parse_format(&xml).map_err(|m| error(input, format!("format file: {m}")))?;
        if fields.len() != columns.len()
            || columns
                .iter()
                .enumerate()
                .any(|(i, (source, _, _))| *source != i + 1)
        {
            return Err(error(
                input,
                "format file: columns must map one to one, in order, onto the fields",
            ));
        }
        let mut names = Vec::new();
        let mut typed = Vec::new();
        for ((id, encoding), (_, name, sql)) in fields.into_iter().zip(columns) {
            let kind = match sql.as_str() {
                "SQLVARYCHAR" | "SQLNVARCHAR" => Kind::Text,
                "SQLINT" => Kind::Int(4),
                "SQLBIGINT" => Kind::Int(8),
                "SQLSMALLINT" => Kind::Int(2),
                "SQLDATETIM4" => Kind::SmallDateTime,
                other => {
                    return Err(error(
                        input,
                        format!("format file: {name}: SQL type {other}"),
                    ));
                }
            };
            let fits = match (encoding, kind) {
                (Encoding::NCharPrefix, Kind::Text)
                | (Encoding::NativePrefix, Kind::Int(_) | Kind::SmallDateTime) => true,
                (Encoding::NativeFixed(n), Kind::Int(m)) => n == m,
                (Encoding::NativeFixed(n), Kind::SmallDateTime) => n == 4,
                _ => false,
            };
            if !fits {
                return Err(error(
                    input,
                    format!("format file: field {id} ({name}) is {encoding:?} for {sql}"),
                ));
            }
            names.push(name);
            typed.push((encoding, kind));
        }
        Ok(Table {
            input: input.to_owned(),
            data: BufReader::with_capacity(1 << 20, data),
            spans: vec![None; names.len()],
            names,
            fields: typed,
            buf: Vec::new(),
            row: 0,
        })
    }

    /// The index of the column `name`.
    ///
    /// # Errors
    /// No such column.
    pub fn column(&self, name: &str) -> Result<usize, ReadError> {
        self.names
            .iter()
            .position(|n| n == name)
            .ok_or_else(|| error(&self.input, format!("no column {name:?}")))
    }

    /// The number of columns.
    pub fn width(&self) -> usize {
        self.names.len()
    }

    /// The input name errors are located at.
    pub fn input(&self) -> &str {
        &self.input
    }

    /// The current row's number, from 1.
    pub fn row(&self) -> u64 {
        self.row
    }

    /// Read the next row; `false` at the end of the data.
    ///
    /// # Errors
    /// An unreadable stream, or data that ends inside a row or does not fit a field.
    pub fn next(&mut self) -> Result<bool, ReadError> {
        let at_end = match self.data.fill_buf() {
            Ok(rest) => rest.is_empty(),
            Err(e) => return Err(self.fail(e.to_string())),
        };
        if at_end {
            return Ok(false);
        }
        self.row += 1;
        self.buf.clear();
        for i in 0..self.fields.len() {
            let (encoding, kind) = self.fields[i];
            let len = match encoding {
                Encoding::NativeFixed(n) => Some(n),
                Encoding::NativePrefix => {
                    let [n] = self.take::<1>()?;
                    let want = match kind {
                        Kind::Int(m) => m,
                        _ => 4,
                    };
                    match n {
                        0xFF => None,
                        n if usize::from(n) == want => Some(want),
                        n => return Err(self.fail(format!("{}: {n}-byte value", self.names[i]))),
                    }
                }
                Encoding::NCharPrefix => match u16::from_le_bytes(self.take::<2>()?) {
                    0xFFFF => None,
                    n if n % 2 == 0 => Some(usize::from(n)),
                    n => return Err(self.fail(format!("{}: odd text length {n}", self.names[i]))),
                },
            };
            self.spans[i] = match len {
                None => None,
                Some(n) => {
                    let start = self.buf.len();
                    self.buf.resize(start + n, 0);
                    self.data
                        .read_exact(&mut self.buf[start..])
                        .map_err(|e| self.fail(format!("{}: {e}", self.names[i])))?;
                    Some((start, start + n))
                }
            };
        }
        Ok(true)
    }

    /// The current row's bytes of column `c` as stored; `None` for NULL.
    pub fn raw(&self, c: usize) -> Option<&[u8]> {
        self.spans[c].map(|(a, b)| &self.buf[a..b])
    }

    /// Column `c` of the current row as text: text decoded, an integer in decimal, a
    /// smalldatetime as its ISO day (the time of day is dropped); `None` for NULL.
    ///
    /// # Errors
    /// Text that is not valid UTF-16.
    pub fn text(&self, c: usize) -> Result<Option<String>, ReadError> {
        let Some(bytes) = self.raw(c) else {
            return Ok(None);
        };
        Ok(Some(match self.fields[c].1 {
            Kind::Text => utf16(bytes)
                .ok_or_else(|| self.fail(format!("{}: invalid UTF-16", self.names[c])))?,
            Kind::Int(_) => int(bytes).to_string(),
            Kind::SmallDateTime => {
                let days = i64::from(u16::from_le_bytes([bytes[0], bytes[1]]));
                // 1900-01-01 is day -25,567 of the catalog's day numbers.
                reg_core::issue::iso_day(days - 25_567)
            }
        }))
    }

    /// Column `c` of the current row as its ISO day (the time of day is dropped); `None`
    /// for NULL.
    ///
    /// # Errors
    /// A column that is not a smalldatetime.
    pub fn date(&self, c: usize) -> Result<Option<String>, ReadError> {
        if self.fields[c].1 != Kind::SmallDateTime {
            return Err(error(
                &self.input,
                format!("{} is not a smalldatetime", self.names[c]),
            ));
        }
        self.text(c)
    }

    /// Column `c` of the current row as an integer; `None` for NULL.
    ///
    /// # Errors
    /// A column that is not an integer.
    pub fn int(&self, c: usize) -> Result<Option<i64>, ReadError> {
        if !matches!(self.fields[c].1, Kind::Int(_)) {
            return Err(error(
                &self.input,
                format!("{} is not an integer", self.names[c]),
            ));
        }
        Ok(self.raw(c).map(int))
    }

    fn take<const N: usize>(&mut self) -> Result<[u8; N], ReadError> {
        let mut bytes = [0; N];
        self.data
            .read_exact(&mut bytes)
            .map_err(|e| self.fail(e.to_string()))?;
        Ok(bytes)
    }

    fn fail(&self, message: impl std::fmt::Display) -> ReadError {
        error(&self.input, format!("row={}: {message}", self.row))
    }
}

/// A little-endian two's complement integer of 2, 4 or 8 bytes.
fn int(bytes: &[u8]) -> i64 {
    match *bytes {
        [a, b] => i64::from(i16::from_le_bytes([a, b])),
        [a, b, c, d] => i64::from(i32::from_le_bytes([a, b, c, d])),
        _ => i64::from_le_bytes(bytes.try_into().expect("an 8-byte integer")),
    }
}

/// A format file's text: UTF-16LE after its byte order mark (as `bcp` writes it), else
/// UTF-8.
fn text_of(bytes: &[u8]) -> Option<String> {
    match bytes {
        [0xFF, 0xFE, rest @ ..] => utf16(rest),
        _ => String::from_utf8(bytes.to_vec()).ok(),
    }
}

type Fields = Vec<(usize, Encoding)>;
type Columns = Vec<(usize, String, String)>;

/// The `<FIELD>`s (id, encoding) and `<COLUMN>`s (source field, name, SQL type) of a
/// format file, in document order.
fn parse_format(xml: &str) -> Result<(Fields, Columns), String> {
    let mut reader = quick_xml::Reader::from_str(xml);
    let (mut fields, mut columns) = (Vec::new(), Vec::new());
    let mut root = false;
    loop {
        let element = match reader.read_event().map_err(|e| e.to_string())? {
            Event::Eof => break,
            Event::Empty(e) | Event::Start(e) => e,
            _ => continue,
        };
        let tag = element.name().as_ref().to_owned();
        if !root {
            if tag != "BCPFORMAT" {
                return Err("root element is not BCPFORMAT".to_owned());
            }
            root = true;
            continue;
        }
        if tag != "FIELD" && tag != "COLUMN" {
            continue;
        }
        let mut attr = std::collections::BTreeMap::new();
        for a in element.attributes() {
            let a = a.map_err(|e| e.to_string())?;
            let key = a.key.as_ref().to_owned();
            attr.insert(
                key,
                a.normalized_value(quick_xml::XmlVersion::Implicit1_0)
                    .map_err(|e| e.to_string())?
                    .into_owned(),
            );
        }
        let get = |k: &str| {
            attr.get(k)
                .cloned()
                .ok_or_else(|| format!("an element without {k}"))
        };
        let number = |k: &str| {
            get(k)?
                .parse::<usize>()
                .map_err(|_| format!("{k} is not a number"))
        };
        if tag == "FIELD" {
            // A terminator would sit between fields, which this reader never consumes.
            if attr.get("TERMINATOR").is_some_and(|t| !t.is_empty()) {
                return Err(format!("field {} has a TERMINATOR", get("ID")?));
            }
            let encoding = match get("xsi:type")?.as_str() {
                kind @ ("NativePrefix" | "NCharPrefix") => match (kind, number("PREFIX_LENGTH")?) {
                    ("NativePrefix", 1) => Encoding::NativePrefix,
                    ("NCharPrefix", 2) => Encoding::NCharPrefix,
                    (_, n) => return Err(format!("field encoding {kind} with PREFIX_LENGTH {n}")),
                },
                "NativeFixed" => Encoding::NativeFixed(number("LENGTH")?),
                other => return Err(format!("field encoding {other}")),
            };
            fields.push((number("ID")?, encoding));
        } else {
            columns.push((number("SOURCE")?, get("NAME")?, get("xsi:type")?));
        }
    }
    if fields.is_empty() {
        return Err("no fields".to_owned());
    }
    if fields.iter().enumerate().any(|(i, (id, _))| *id != i + 1) {
        return Err("fields must be numbered 1, 2, … in order".to_owned());
    }
    Ok((fields, columns))
}

/// UTF-16LE text; `None` for an odd byte count or an unpaired surrogate.
fn utf16(bytes: &[u8]) -> Option<String> {
    let (units, []) = bytes.as_chunks::<2>() else {
        return None;
    };
    let units: Vec<u16> = units.iter().map(|&p| u16::from_le_bytes(p)).collect();
    String::from_utf16(&units).ok()
}
