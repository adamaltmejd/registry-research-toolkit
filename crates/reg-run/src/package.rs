//! The release package (DESIGN.md, "Release"): the sealed files as one uncompressed
//! tar, entries in receipt order then `receipt.json`, fixed mode and no times, so
//! the same package gives the same bytes. Written and read here, with no tar crate:
//! the package is flat files with plain names, and every header field is fixed.

const BLOCK: usize = 512;
/// The longest name a ustar header holds without its prefix field.
const MAX_NAME: usize = 100;
/// No sealed file or receipt is larger (the gate's ceiling and record cap, 64 MiB
/// each), and it fits 11 octal digits.
const MAX_SIZE: usize = 64 << 20;

fn octal(field: &mut [u8], value: usize) {
    // Zero-padded octal digits, then a NUL.
    let digits = field.len() - 1;
    let text = format!("{value:0digits$o}");
    field[..digits].copy_from_slice(text.as_bytes());
    field[digits] = 0;
}

fn header(name: &str, size: usize) -> [u8; BLOCK] {
    let mut h = [0u8; BLOCK];
    h[..name.len()].copy_from_slice(name.as_bytes());
    octal(&mut h[100..108], 0o444);
    octal(&mut h[108..116], 0);
    octal(&mut h[116..124], 0);
    octal(&mut h[124..136], size);
    octal(&mut h[136..148], 0);
    h[156] = b'0';
    h[257..263].copy_from_slice(b"ustar\0");
    h[263..265].copy_from_slice(b"00");
    // The checksum counts its own field as spaces.
    h[148..156].copy_from_slice(b"        ");
    let sum: usize = h.iter().map(|&b| usize::from(b)).sum();
    let text = format!("{sum:06o}\0 ");
    h[148..156].copy_from_slice(text.as_bytes());
    h
}

/// The package of `files`, in the order given.
///
/// # Errors
/// When a name is not a plain file name a header holds, or a file is too large.
pub fn write(files: &[(String, Vec<u8>)]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    for (name, bytes) in files {
        if !plain(name) || name.len() > MAX_NAME {
            return Err(format!("not a package file name: {name:?}"));
        }
        if bytes.len() > MAX_SIZE {
            return Err(format!("{name} is too large for a package"));
        }
        out.extend_from_slice(&header(name, bytes.len()));
        out.extend_from_slice(bytes);
        out.resize(out.len().next_multiple_of(BLOCK), 0);
    }
    out.resize(out.len() + 2 * BLOCK, 0);
    Ok(out)
}

/// Whether a package can hold a file of this name: a plain file name (no folder,
/// no dot file, printable ASCII) a ustar header holds.
#[must_use]
pub fn packageable(name: &str) -> bool {
    plain(name) && name.len() <= MAX_NAME
}

fn plain(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_graphic() && b != b'/' && b != b'\\')
}

fn field_octal(field: &[u8]) -> Option<usize> {
    let text = std::str::from_utf8(field).ok()?;
    let text = text.trim_end_matches(['\0', ' ']);
    usize::from_str_radix(text, 8).ok()
}

/// The files of a package [`write`] made, in order. Anything else is refused:
/// another entry type, a name with a folder, a bad checksum, a short archive.
///
/// # Errors
/// What is wrong with the bytes.
pub fn read(bytes: &[u8]) -> Result<Vec<(String, Vec<u8>)>, String> {
    let mut files = Vec::new();
    let mut at = 0;
    loop {
        let h = bytes
            .get(at..at + BLOCK)
            .ok_or("the package is cut short")?;
        if h.iter().all(|&b| b == 0) {
            return Ok(files);
        }
        let mut blank = [0u8; BLOCK];
        blank.copy_from_slice(h);
        blank[148..156].copy_from_slice(b"        ");
        let sum: usize = blank.iter().map(|&b| usize::from(b)).sum();
        if field_octal(&h[148..156]) != Some(sum) {
            return Err("a package header's checksum is wrong".into());
        }
        if h[156] != b'0' || &h[257..263] != b"ustar\0" {
            return Err("a package entry is not a plain file".into());
        }
        let end = h[..MAX_NAME]
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(MAX_NAME);
        let name = std::str::from_utf8(&h[..end]).map_err(|_| "a package name is not UTF-8")?;
        if !plain(name) || h[345..500].iter().any(|&b| b != 0) {
            return Err(format!("not a package file name: {name:?}"));
        }
        let size = field_octal(&h[124..136]).ok_or("a package size is unreadable")?;
        if size > MAX_SIZE {
            return Err(format!("{name} is too large for a package"));
        }
        at += BLOCK;
        let body = bytes.get(at..at + size).ok_or("the package is cut short")?;
        files.push((name.to_owned(), body.to_vec()));
        at += size.next_multiple_of(BLOCK);
    }
}

/// The receipt fields the runner reads; the gate owns the format.
#[derive(serde::Deserialize)]
pub(crate) struct Receipt {
    pub gate: ReceiptGate,
    pub schema: ReceiptPin,
    pub policy: ReceiptPin,
    pub files: Vec<ReceiptFile>,
}

#[derive(serde::Deserialize)]
pub(crate) struct ReceiptGate {
    pub version: String,
}

#[derive(serde::Deserialize)]
pub(crate) struct ReceiptPin {
    pub sha256: String,
}

#[derive(serde::Deserialize)]
pub(crate) struct ReceiptFile {
    pub name: String,
    pub sha256: String,
}

/// The receipt file's name, last in a package.
pub const RECEIPT: &str = "receipt.json";

/// Whether `files` is the package `receipt_sha256` names: `receipt.json` last and
/// of that digest, and before it exactly the files it lists, in its order, each
/// of the digest it gives.
///
/// # Errors
/// What differs.
pub fn check(files: &[(String, Vec<u8>)], receipt_sha256: &str) -> Result<(), String> {
    let Some(((last, receipt_bytes), listed)) = files.split_last() else {
        return Err("an empty package".into());
    };
    if last != RECEIPT || reg_core::sha256_hex(receipt_bytes) != receipt_sha256 {
        return Err("the receipt is not the approved one".into());
    }
    let receipt: Receipt =
        serde_json::from_slice(receipt_bytes).map_err(|e| format!("the receipt: {e}"))?;
    if receipt.files.len() != listed.len() {
        return Err("the files are not the ones the receipt lists".into());
    }
    for (file, (name, bytes)) in receipt.files.iter().zip(listed) {
        if file.name != *name || reg_core::sha256_hex(bytes) != file.sha256 {
            return Err(format!("{name} is not the file the receipt lists"));
        }
    }
    Ok(())
}
