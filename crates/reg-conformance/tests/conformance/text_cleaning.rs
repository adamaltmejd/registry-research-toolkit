//! Provider text cleaning, from source frame to catalog file (`cases/text-cleaning`).

use std::fs;

use reg_conformance::{Scratch, cases, copy_tree};

use crate::common::cli::{column, curated, reg_build};
use crate::common::steward::edit;

#[test]
fn listed_texts_are_cleaned_before_storage() {
    // Fails if a listed definition, value label, or label of an occurrence with no column
    // is stored (also as a value set whose address no longer matches its items, which
    // verify refuses), or if an entry that matches nothing is let through or quoted. Fails
    // too if a dropped quality note is stored, or a dropped note that none states passes.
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
            "SELECT t.body FROM variable_text v JOIN text t ON t.id = v.definition_text \
             ORDER BY v.start",
        ),
        ["Unit of the pupil.\nFrom 2010.", "Unit of the pupil."]
    );

    // "Delete this" is listed to be dropped; the other row's note stays.
    assert_eq!(
        column(
            &catalog,
            "SELECT t.body FROM occurrence o JOIN text t ON t.id = o.quality_note_text",
        ),
        ["South pool"]
    );

    // The longer definition is also the variable's default description, and one row has a
    // quality note. Against a catalog of the uncleaned texts, the text diff names both
    // changes and prints none of the texts.
    let raw = dir.path().join("raw");
    copy_tree(&curation, &raw).unwrap();
    edit(
        &raw.join("inputs.toml"),
        "text_cleaning = \"text-cleaning.toml\"\n",
        "",
        false,
    )
    .unwrap();
    let old = dir.path().join("old.db");
    curated("build", &inputs, &raw, &["--out".as_ref(), old.as_os_str()]).ok();
    let diff = reg_build(["diff".as_ref(), old.as_os_str(), catalog.as_os_str()]);
    assert!(
        diff.stdout.contains("description: changed")
            && diff.stdout.contains("quality notes: 1 removed, 1 added")
            && !diff.stdout.contains("(draft)"),
        "{}",
        diff.stdout
    );

    edit(
        &raw.join("inputs.toml"),
        "[\"Delete this\"]",
        "[\"Delete this\", \"Absent note\"]",
        false,
    )
    .unwrap();
    curated("build", &inputs, &raw, &["--out".as_ref(), old.as_os_str()])
        .refused(&["quality-note-drop-unused", "Absent note"]);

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
    refused.refused(&["text-cleaning.toml:13: cleaning-unused"]);
}
