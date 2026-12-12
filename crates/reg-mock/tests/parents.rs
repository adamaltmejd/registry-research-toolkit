//! Parent links (#2816): a `mother_key` or `father_key` column holds the key of another
//! person of the population, a woman or a man 15–45 years older. A regression that
//! writes the row's own key, swaps the sexes or draws parents of any age fails here, as
//! an analysis joining children to parents would on mock data.

use std::collections::BTreeMap;
use std::path::Path;

use reg_mock::generate::{self, Cell};
use reg_mock::spec::Spec;

#[test]
fn parents_are_older_persons_of_their_sex() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/every_type.spec.json");
    let mut spec: Spec =
        serde_json::from_slice(&std::fs::read(fixture).expect("fixture")).expect("a spec");
    // Every sex and birth year written, to compare parent with child.
    spec.null_rate = 0.0;
    let tables = generate::generate(&spec, 3, 2000, false).expect("generates");
    let (_, persons) = &tables[0];
    let at = |name: &str| {
        spec.files[0]
            .columns
            .iter()
            .position(|c| c.name == name)
            .expect("a fixture column")
    };
    let (key, mother, father, sex, born) = (
        at("LopNr"),
        at("LopNrMor"),
        at("LopNrFar"),
        at("Kon"),
        at("FodelseAr"),
    );
    let int = |cell: &Cell| match cell {
        Cell::Int(n) => Some(*n),
        _ => None,
    };
    // Each person's sex and birth year, from any row of theirs.
    let people: BTreeMap<i64, (String, i64)> = persons
        .rows
        .iter()
        .filter_map(|row| {
            let Cell::Text(sex) = &row[sex] else {
                return None;
            };
            Some((int(&row[key])?, (sex.clone(), int(&row[born])?)))
        })
        .collect();
    let (mut found, mut rows) = (0, 0);
    for row in &persons.rows {
        let child = int(&row[key]).expect("a key");
        let child_born = people[&child].1;
        rows += 1;
        for (column, sex) in [(mother, "2"), (father, "1")] {
            let Some(parent) = int(&row[column]) else {
                continue;
            };
            // A parent who died or emigrated before the file's years is not in it.
            let Some((parent_sex, parent_born)) = people.get(&parent) else {
                continue;
            };
            found += 1;
            assert_ne!(parent, child);
            assert_eq!(parent_sex, sex, "{parent} as a parent of {child}");
            // 15–45 whole years at the birth: 15–46 apart in birth years.
            assert!(
                (15..=46).contains(&(child_born - parent_born)),
                "{parent} born {parent_born}, a parent of {child} born {child_born}"
            );
        }
    }
    // Most parent slots (two a row) hold a person of the file: links to nobody would
    // pass the loop.
    assert!(found > rows, "{found} parents found in {rows} rows");
}
