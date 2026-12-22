//! Provider text cleaning, from source frame to catalog file (`cases/text-cleaning`).

use std::fs;

use reg_conformance::{Scratch, cases, copy_tree};

use crate::common::cli::{column, curated, reg_build};

#[test]
fn listed_texts_are_cleaned_before_storage() {
    // Fails if a listed definition or value label is stored (also as a value set whose
    // address no longer matches its items, which verify refuses), or if an entry that
    // matches nothing is let through or quoted.
    let fixture = cases().join("text-cleaning");
    let dir = Scratch::new("text-cleaning").unwrap();
    let (inputs, curation) = (dir.path().join("inputs"), fixture.join("curation"));
    copy_tree(&fixture.join("inputs"), &inputs).unwrap();
    let catalog = dir.path().join("catalog.db");
    let build = || {
        curated(
            "build",
            &inputs,
            &curation,
            &["--out".as_ref(), catalog.as_os_str()],
        )
    };
    build().ok();
    reg_build(["verify".as_ref(), catalog.as_os_str()]).ok();
    assert_eq!(
        column(
            &catalog,
            "SELECT count(*) FROM text WHERE instr(body, 'draft') > 0",
        ),
        ["0"]
    );
    assert_eq!(
        column(
            &catalog,
            "SELECT c.body || '=' || l.body FROM vs_item i JOIN text c ON c.id = i.code_text \
             JOIN text l ON l.id = i.label_text ORDER BY i.ord",
        ),
        ["1=North school", "2=South pool"]
    );
    assert_eq!(
        column(
            &catalog,
            "SELECT t.body FROM variable_text v JOIN text t ON t.id = v.definition_text",
        ),
        ["Unit of the pupil.\nFrom 2010."]
    );

    let list = inputs.join("text-cleaning.toml");
    let mut text = fs::read_to_string(&list).unwrap();
    text.push_str("\n[[clean]]\ntext = \"Absent text\"\nreplacement = \"gone\"\n");
    fs::write(&list, text).unwrap();
    let refused = build();
    assert!(
        !refused.stderr.contains("Absent text"),
        "{}",
        refused.stderr
    );
    refused.refused(&["text-cleaning.toml:9: cleaning-unused"]);
}
