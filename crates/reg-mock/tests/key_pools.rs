//! Key pools (#2961 part 1), read back from the written CSV files as a pipeline reads
//! them: every child key appears in its parent file, the parent holds keys without
//! children, and the same instance shows the same attribute values (dates including
//! `after` ordering, and codes) across files including two sources. A regression that
//! draws pool keys or attributes per file or per column, scopes a pool to one source,
//! emits child keys missing from the parent, omits parent-only keys, or breaks `after`
//! date ordering fails here.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use reg_mock::spec::Spec;
use reg_mock::{generate, write};

fn read_csv(path: &Path) -> Vec<Vec<String>> {
    let text = std::fs::read_to_string(path).expect("written csv");
    text.lines()
        .skip(1)
        .map(|l| l.split(',').map(str::to_owned).collect())
        .collect()
}

#[test]
fn key_pools_join_parent_child_and_share_attributes_across_sources() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/key_pools.spec.json");
    let spec: Spec =
        serde_json::from_slice(&std::fs::read(fixture).expect("fixture")).expect("a spec");
    let out = Path::new(env!("CARGO_TARGET_TMPDIR")).join("reg-mock-key-pools");
    let _ = std::fs::remove_dir_all(&out);

    let tables = generate::generate(&spec, 7, 1000, false).expect("generates");
    write::write_all(&spec, &tables, &out, 7, 1000).expect("writes");

    let visits = read_csv(&out.join("visits.csv"));
    let diagnoses = read_csv(&out.join("diagnoses.csv"));
    let labs = read_csv(&out.join("lab_events.csv"));

    assert!(!visits.is_empty(), "visits has stays");
    assert!(!diagnoses.is_empty(), "diagnoses has child rows");
    assert!(!labs.is_empty(), "lab_events has cross-source rows");

    // Parent file (`visits`, source `par_sluten`): key → (person, admission, discharge, ward).
    let mut parent: BTreeMap<String, (String, String, String, String)> = BTreeMap::new();
    for row in &visits {
        let stay_id: i64 = row[1].parse().expect("numeric stay id");
        assert!(
            (100_000_001..700_000_000).contains(&stay_id),
            "stay id {stay_id} must be disjoint from random/firm/person ranges"
        );
        assert!(
            row[2] <= row[3],
            "discharge {} precedes admission {}",
            row[3],
            row[2]
        );
        assert_eq!(
            &row[2][..4],
            &row[3][..4],
            "instance dates stay within one year"
        );
        let prev = parent.insert(
            row[1].clone(),
            (
                row[0].clone(),
                row[2].clone(),
                row[3].clone(),
                row[4].clone(),
            ),
        );
        assert!(prev.is_none(), "parent stay id {} repeated", row[1]);
    }

    // Child file (`diagnoses`, same source, mean 0.6): every key is in parent with
    // matching person and attributes, and parent holds keys without children.
    let mut diag_keys = BTreeSet::new();
    for row in &diagnoses {
        let (person, adm, _, ward) = parent
            .get(&row[1])
            .unwrap_or_else(|| panic!("child stay {} missing from parent", row[1]));
        assert_eq!(&row[0], person, "person mismatch for stay {}", row[1]);
        assert_eq!(&row[2], adm, "admission_date mismatch for stay {}", row[1]);
        assert_eq!(&row[3], ward, "ward mismatch for stay {}", row[1]);
        diag_keys.insert(row[1].clone());
    }
    assert!(
        parent.len() > diag_keys.len(),
        "parent ({}) must hold keys without children ({})",
        parent.len(),
        diag_keys.len()
    );

    // Second source (`lab_events`, source `lab`, mean 1.5): every key joins parent and
    // carries the exact same admission_date, discharge_date and ward across sources.
    for row in &labs {
        let (person, adm, dis, ward) = parent
            .get(&row[1])
            .unwrap_or_else(|| panic!("cross-source stay {} missing from parent", row[1]));
        assert_eq!(&row[0], person, "cross-source person mismatch");
        assert_eq!(&row[2], adm, "cross-source admission_date mismatch");
        assert_eq!(&row[3], dis, "cross-source discharge_date mismatch");
        assert_eq!(&row[4], ward, "cross-source ward mismatch");
    }
}
