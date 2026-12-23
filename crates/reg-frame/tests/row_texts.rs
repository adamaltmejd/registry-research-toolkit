//! `Occurrence::state_row_texts`: what a column-year keeps of its source rows' operational
//! definitions and units (crates/DESIGN.md, "Row texts"). No golden reads an SCB export,
//! so the fold is pinned here.

use reg_frame::{Occurrence, RowText};
use serde_json::{Value, json};

fn stated(rows: &[(Option<&str>, Option<&str>)]) -> Value {
    let mut occurrence: Occurrence = serde_json::from_value(json!({
        "provider": "demo", "register": "r1", "table": "t", "column": "c", "source_key": "v1",
        "locator": {"input": "i", "at": "row=1"},
    }))
    .expect("a minimal occurrence");
    let rows: Vec<RowText> = rows
        .iter()
        .map(|&(definition, unit)| RowText {
            operational_definition: definition.map(str::to_owned),
            unit: unit.map(str::to_owned),
        })
        .collect();
    occurrence.state_row_texts(&rows);
    json!({
        "operational_definition": occurrence.operational_definition,
        "unit": occurrence.unit,
        "row_texts": occurrence.row_texts.iter()
            .map(|r| json!([r.operational_definition, r.unit]))
            .collect::<Vec<_>>(),
    })
}

/// Fails if a text another contains is dropped, a punctuation or case variant is listed
/// twice or spelled by row order, a blank row becomes an entry, a unit leaves its text or
/// is repeated where the rows agree, or two punctuation-only units fold into one.
#[test]
fn a_column_year_keeps_every_text_its_rows_state() {
    let mut rows = vec![
        (Some("Persons."), Some("kr")),
        (Some("Persons aged 16 and over"), Some("%")),
        (None, None),
        (Some("persons"), Some("kr")),
    ];
    let expected = json!({
        "operational_definition": null,
        "unit": null,
        "row_texts": [["Persons.", "kr"], ["Persons aged 16 and over", "%"]],
    });
    assert_eq!(stated(&rows), expected);
    rows.reverse();
    assert_eq!(stated(&rows), expected, "row order carries nothing");

    // Fields are folded on their own: one text beside a blank is the occurrence's.
    assert_eq!(
        stated(&[
            (None, Some("%")),
            (Some("Rate"), Some("‰")),
            (Some("Rate."), None)
        ]),
        json!({
            "operational_definition": "Rate",
            "unit": null,
            "row_texts": [[null, "%"], [null, "‰"]],
        })
    );
}
