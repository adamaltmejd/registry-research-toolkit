//! `reg_mona_runner/shared.R` is the one authored copy of the helpers and rules
//! `extract.R` and `census.R` share; each script carries it verbatim between its
//! `shared.R: begin` and `shared.R: end` marker lines, since each is uploaded to MONA
//! alone. Fails when a copy differs. Regenerate the copies with
//! `REG_META_BLESS=1 cargo test -p xtask --test runner_shared`.

use std::path::Path;

const BEGIN: &str = "# ---- shared.R: begin ";
const END: &str = "# ---- shared.R: end ";

#[test]
fn runner_scripts_carry_shared_r_verbatim() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../reg_mona_runner");
    let shared = std::fs::read_to_string(dir.join("shared.R")).unwrap();
    for script in ["extract.R", "census.R"] {
        let path = dir.join(script);
        let text = std::fs::read_to_string(&path).unwrap();
        let begin = text
            .find(BEGIN)
            .and_then(|at| text[at..].find('\n').map(|n| at + n + 1));
        let end = text.find(END);
        let (Some(begin), Some(end)) = (begin, end) else {
            panic!("{script} lacks the shared.R marker lines");
        };
        assert!(begin <= end, "{script}: shared.R markers out of order");
        let rendered = format!("{}{shared}{}", &text[..begin], &text[end..]);
        if std::env::var_os("REG_META_BLESS").is_some() {
            std::fs::write(&path, &rendered).unwrap();
        }
        let committed = std::fs::read_to_string(&path).unwrap();
        assert!(
            committed == rendered,
            "{script} differs from reg_mona_runner/shared.R between its markers; regenerate with REG_META_BLESS=1 cargo test -p xtask --test runner_shared"
        );
    }
}
