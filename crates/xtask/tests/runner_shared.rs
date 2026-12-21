//! Each shared R block (`shared.R`, `facts.R`) has one authored source; every
//! consumer script carries it verbatim between its `<name>: begin` and
//! `<name>: end` marker lines, since each script is uploaded alone. Fails when
//! any copy differs. Regenerate the copies with
//! `REG_META_BLESS=1 cargo test -p xtask --test runner_shared`.

use std::path::Path;

const BLOCKS: &[(&str, &[&str])] = &[
    (
        "reg_mona_runner/shared.R",
        &["reg_mona_runner/extract.R", "reg_mona_runner/census.R"],
    ),
    (
        "reg_mona_runner/facts.R",
        &[
            "reg_mona_runner/extract.R",
            "reg_mona_runner/census.R",
            "crates/reg-mock/src/describe_data.R",
        ],
    ),
];

#[test]
fn runner_scripts_carry_shared_blocks_verbatim() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    for &(block, consumers) in BLOCKS {
        let name = Path::new(block)
            .file_name()
            .and_then(|s| s.to_str())
            .expect("block filename");
        let begin_marker = format!("# ---- {name}: begin ");
        let end_marker = format!("# ---- {name}: end ");
        let source = std::fs::read_to_string(root.join(block)).unwrap();
        for &consumer in consumers {
            let path = root.join(consumer);
            let text = std::fs::read_to_string(&path).unwrap();
            let begin = text
                .find(&begin_marker)
                .and_then(|at| text[at..].find('\n').map(|n| at + n + 1));
            let end = text.find(&end_marker);
            let (Some(begin), Some(end)) = (begin, end) else {
                panic!("{consumer} lacks the {name} marker lines");
            };
            assert!(begin <= end, "{consumer}: {name} markers out of order");
            let rendered = format!("{}{source}{}", &text[..begin], &text[end..]);
            if std::env::var_os("REG_META_BLESS").is_some() {
                std::fs::write(&path, &rendered).unwrap();
            }
            let committed = std::fs::read_to_string(&path).unwrap();
            assert!(
                committed == rendered,
                "{consumer} differs from {block} between its markers; regenerate with REG_META_BLESS=1 cargo test -p xtask --test runner_shared"
            );
        }
    }
}
