//! Socialstyrelsen workbook reading, from sheets to catalog file (`cases/sos-workbook`).

use std::fmt::Write as _;
use std::fs;
use std::io::Write as _;
use std::path::Path;
use std::time::Duration;

use reg_conformance::{Scratch, cases, copy_tree, repo};
use serde_json::{Value, json};

use crate::common::cli::{column, curated};
use crate::common::client::request;
use crate::common::read_json;
use crate::common::server::server;

#[test]
fn occurrences_hold_their_rows_code_lists_and_quality_notes() {
    // Fails if a variable's list mixes the codes of several periods, a blank period cell
    // means every period, a period form or a `Från`/`Till` pair is not read, a named
    // sheet is not bound, a text that is no code is published as one, `2-3` is not read as
    // two codes or a longer range is, a comma-separated
    // cell is dropped, or a code with two labels or a skipped cell goes unreported; or if
    // `show` loses a quality note or its line break, repeats one for each table, or cuts
    // a row's period where its code lists do.
    let case = cases().join("sos-workbook");
    let expected = read_json(&case.join("expected.json")).unwrap();
    let dir = Scratch::new("sos-workbook").unwrap();
    let (inputs, curation) = (dir.path().join("inputs"), dir.path().join("curation"));
    fs::create_dir_all(&inputs).unwrap();
    copy_tree(&case.join("curation"), &curation).unwrap();
    fs::create_dir_all(curation.join("readers")).unwrap();
    fs::copy(
        repo().join("curation/readers/sos-workbook.toml"),
        curation.join("readers/sos-workbook.toml"),
    )
    .unwrap();
    write_xlsx(&case.join("workbook.toml"), &inputs.join("reg.xlsx"));
    let (catalog, report) = (
        dir.path().join("reg_meta.db"),
        dir.path().join("report.json"),
    );
    curated(
        "build",
        &inputs,
        &curation,
        &[
            "--out".as_ref(),
            catalog.as_os_str(),
            "--report".as_ref(),
            report.as_os_str(),
        ],
    )
    .ok();

    let occurrences: Vec<Value> = column(
        &catalog,
        "SELECT json_array(s.exact, date(o.start * 86400, 'unixepoch'), \
         date(o.end * 86400, 'unixepoch'), (SELECT group_concat(c.body || '=' || l.body, '; ' \
         ORDER BY i.ord) FROM vs_item i JOIN text c ON c.id = i.code_text \
         JOIN text l ON l.id = i.label_text WHERE i.valueset_id = o.valueset_id)) \
         FROM occurrence o JOIN spelling s ON s.id = o.spelling_id ORDER BY s.exact, o.start",
    )
    .iter()
    .map(|row| serde_json::from_str(row).unwrap())
    .collect();
    assert_eq!(json!(occurrences), expected["occurrences"]);
    let server = server(dir.path()).unwrap();
    for (variable, notes) in expected["quality_notes"].as_object().unwrap() {
        let path = format!("/api/catalog/demo/reg/{variable}");
        let response = request(
            server.port,
            "GET",
            &path,
            &[],
            None,
            Duration::from_secs(60),
        )
        .unwrap();
        let body: Value = serde_json::from_slice(&response.content).unwrap();
        assert_eq!(&body["data"]["quality_notes"], notes, "{body}");
    }
    let report = read_json(&report).unwrap();
    let warnings: Vec<&str> = report["warnings"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|w| w.as_str().unwrap().strip_prefix("reg.xlsx: "))
        .collect();
    assert_eq!(json!(warnings), expected["warnings"]);
}

/// The sheets of `source` as the workbook `target`, every cell an inline string.
fn write_xlsx(source: &Path, target: &Path) {
    let source: toml::Table = fs::read_to_string(source).unwrap().parse().unwrap();
    let escape = |text: &str| {
        text.replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('"', "&quot;")
    };
    let mut zip = zip::ZipWriter::new(fs::File::create(target).unwrap());
    let mut part = |name: &str, xml: &str| {
        zip.start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(xml.as_bytes()).unwrap();
    };
    let (mut sheets, mut relations) = (String::new(), String::new());
    for (n, sheet) in source["sheet"].as_array().unwrap().iter().enumerate() {
        let n = n + 1;
        let name = escape(sheet["name"].as_str().unwrap());
        write!(
            sheets,
            r#"<sheet name="{name}" sheetId="{n}" r:id="r{n}"/>"#
        )
        .unwrap();
        write!(
            relations,
            r#"<Relationship Id="r{n}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet{n}.xml"/>"#
        )
        .unwrap();
        let mut data = String::new();
        for (row, cells) in sheet["rows"].as_array().unwrap().iter().enumerate() {
            let row = row + 1;
            write!(data, r#"<row r="{row}">"#).unwrap();
            for (column, cell) in ('A'..).zip(cells.as_array().unwrap()) {
                let text = escape(cell.as_str().unwrap());
                if !text.is_empty() {
                    write!(
                        data,
                        r#"<c r="{column}{row}" t="inlineStr"><is><t>{text}</t></is></c>"#
                    )
                    .unwrap();
                }
            }
            data.push_str("</row>");
        }
        part(
            &format!("xl/worksheets/sheet{n}.xml"),
            &format!("<worksheet><sheetData>{data}</sheetData></worksheet>"),
        );
    }
    part(
        "xl/workbook.xml",
        &format!(
            r#"<workbook xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets>{sheets}</sheets></workbook>"#
        ),
    );
    part(
        "xl/_rels/workbook.xml.rels",
        &format!("<Relationships>{relations}</Relationships>"),
    );
    part(
        "_rels/.rels",
        r#"<Relationships><Relationship Id="r1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>"#,
    );
    zip.finish().unwrap();
}
