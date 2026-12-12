//! Parent links (#2816), read back from the written file as a pipeline reads them: a
//! `mother_key` or `father_key` holds the key of a woman or a man of the file who was
//! 15–45 completed years old at the child's birth, and a child born in the window has
//! both, all but the few left unknown. A regression that writes the row's own key, swaps
//! the sexes, draws parents of any age, drops links for births in the window or changes a
//! key on writing fails here.

use std::collections::BTreeMap;
use std::path::Path;

use reg_mock::spec::Spec;
use reg_mock::{generate, write};

#[test]
fn parents_are_persons_of_their_sex_15_to_45_at_the_birth() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/family.spec.json");
    let spec: Spec = serde_json::from_slice(&std::fs::read(dir).expect("fixture")).expect("a spec");
    let out = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-parents");
    let _ = std::fs::remove_dir_all(&out);
    let tables = generate::generate(&spec, 7, 5000, false).expect("generates");
    write::write_all(&spec, &tables, &out, 7, 5000).expect("writes");
    let csv = std::fs::read_to_string(out.join("family.csv")).expect("written");
    let mut lines = csv.lines();
    assert_eq!(
        lines.next(),
        Some("LopNr,LopNrMor,LopNrFar,Kon,FodelseDatum")
    );
    let rows: Vec<Vec<&str>> = lines.map(|l| l.split(',').collect()).collect();
    // Each person's sex and birth date (YYYY-MM-DD).
    let people: BTreeMap<&str, (&str, &str)> = rows.iter().map(|r| (r[0], (r[3], r[4]))).collect();
    let date = |iso: &str| -> (i32, i32, i32) {
        let part = |i: usize| {
            iso.split('-')
                .nth(i)
                .expect("a date")
                .parse()
                .expect("a number")
        };
        (part(0), part(1), part(2))
    };
    // Each child born in the window, once (a row per year), and whether both parents link.
    let mut births: BTreeMap<&str, bool> = BTreeMap::new();
    for row in &rows {
        let (child, born) = (row[0], date(row[4]));
        let newborn = born.0 >= 2019;
        let mut both = true;
        for (column, sex) in [(1, "2"), (2, "1")] {
            if row[column].is_empty() {
                both = false;
                continue;
            }
            let Some(&(parent_sex, parent_born)) = people.get(row[column]) else {
                // Alive and resident at a birth in the window, so in the file that year.
                assert!(
                    !newborn,
                    "{child}'s parent {} is not in the file",
                    row[column]
                );
                continue;
            };
            assert_ne!(row[column], child);
            assert_eq!(parent_sex, sex, "{} as a parent of {child}", row[column]);
            let p = date(parent_born);
            let age = born.0 - p.0 - i32::from((born.1, born.2) < (p.1, p.2));
            assert!(
                (15..=45).contains(&age),
                "{child}'s parent was {age} at the birth"
            );
        }
        if newborn {
            births.insert(child, both);
        }
    }
    // Each parent is unknown at 2%: about 96% of births have both.
    let (births, linked) = (births.len(), births.values().filter(|b| **b).count());
    assert!(births > 50, "{births} births");
    assert!(
        linked * 100 >= births * 90,
        "{linked} of {births} births have both parents"
    );
}
