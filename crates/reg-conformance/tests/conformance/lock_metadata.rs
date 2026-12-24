//! `reg-build lock` refusals of curated facts about a variable or its columns, checked
//! on the resolved catalog before any lock is written.

use reg_conformance::cases;

use crate::common::cli::curated;
use crate::common::read_json;
use crate::common::steward::edit;
use crate::common::steward::{read, write};
use crate::lock::{curation_copy, occurrences, scratch};

#[test]
fn set_facets_refuse_invalid_membership() {
    // Regression: publish facets on an undeclared axis or on a nonmember. The HTTP
    // show-set case covers the allowed twin with two ordered axes; lock must locate
    // the offending variable statement.
    let fixture = cases().join("fixtures/webapp-dev");
    let expected = read_json(&cases().join("lock/set-facets/expected.json")).unwrap();
    for (scenario, from, to) in [
        (
            "undeclared",
            "fields.facets = { measure =",
            "fields.facets = { undeclared =",
        ),
        (
            "nonmember",
            "fields.sets = [\"inkomst\"]",
            "fields.label = \"Inkomst före skatt\"",
        ),
    ] {
        let dir = scratch("set-facets");
        let curation = curation_copy(&fixture, dir.path());
        let inputs = fixture.join("inputs");
        curated("lock", &inputs, &curation, &[]).ok();
        let statements = curation.join("registers/demo/bas/curation.toml");
        edit(&statements, from, to, false).unwrap();
        let want = &expected[scenario];
        curated("lock", &inputs, &curation, &[]).refused(&[&format!(
            "registers/demo/bas/curation.toml:line={}: {}:",
            want["line"],
            want["code"].as_str().unwrap()
        )]);
    }
}

#[test]
fn date_encoding_refuses_a_column_too_narrow() {
    // Regression: a curated encoding wider than its text column is published, or dropped
    // without a word. The fixture states `date` on the 10-character 2018 column; the same
    // statement on the 8-character 2019 column must refuse at its line.
    let fixture = cases().join("fixtures/segments");
    let dir = scratch("date-encoding");
    let curation = curation_copy(&fixture, dir.path());
    let statements = curation.join("registers/demo/enc/curation.toml");
    edit(&statements, "start @2018", "start @2019", false).unwrap();
    curated("lock", &fixture.join("inputs"), &curation, &[])
        .refused(&["registers/demo/enc/curation.toml:line=7: date-encoding-storage:"]);
}

#[test]
fn dropped_codes_leave_the_occurrences_own_list() {
    // Regression: `set value_set_drop` publishes the source list, shortens it on the
    // unselected year too, loses the list's name, or overlaps `set value_set` unrefused;
    // or it accepts a code the list no longer states (a corrected list would pass a
    // relock), a column without a list, or a drop that leaves nothing.
    let case = cases().join("lock/value-set-drop");
    let expected = read_json(&case.join("expected.json")).unwrap();
    let dir = scratch("value-set-drop");
    let curation = curation_copy(&case, dir.path());
    let inputs = case.join("inputs");
    curated("lock", &inputs, &curation, &[]).ok();
    let catalog = dir.path().join("catalog.db");
    curated(
        "build",
        &inputs,
        &curation,
        &["--release".as_ref(), "--out".as_ref(), catalog.as_os_str()],
    )
    .ok();
    let list = "(SELECT group_concat(c.body) || ' (' || (SELECT group_concat(t.body) FROM \
                (SELECT name_text FROM valueset_name WHERE valueset_id = o.valueset_id) n \
                JOIN text t ON t.id = n.name_text) || ')' \
                FROM vs_item i JOIN text c ON c.id = i.code_text \
                WHERE i.valueset_id = o.valueset_id)";
    assert_eq!(
        occurrences(&catalog, list, "v.pid, o.start"),
        expected["occurrences"]
    );

    let statements = curation.join("registers/demo/r/curation.toml");
    let refused = read(&case.join("refused.toml")).unwrap();
    write(&statements, &(read(&statements).unwrap() + &refused)).unwrap();
    let located: Vec<&str> = expected["refused"]
        .as_array()
        .unwrap()
        .iter()
        .map(|line| line.as_str().unwrap())
        .collect();
    curated("lock", &inputs, &curation, &[]).refused(&located);
}
