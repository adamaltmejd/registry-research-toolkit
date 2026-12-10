//! The committed `openapi.json` is the agent API's contract (DESIGN.md, "Agents"):
//! it equals the document the crate builds.
//!
//! Regenerate with `REG_META_BLESS=1 cargo test -p reg-run --test openapi_snapshot`.

use std::path::Path;

/// Fails when a request, answer or status code changes without the snapshot.
#[test]
fn openapi_snapshot_is_current() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("openapi.json");
    let rendered = reg_run::api::openapi().to_pretty_json().unwrap() + "\n";
    if std::env::var_os("REG_META_BLESS").is_some() {
        std::fs::write(&path, &rendered).unwrap();
    }
    let committed = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        committed == rendered,
        "{} is stale; regenerate it with REG_META_BLESS=1 cargo test -p reg-run --test openapi_snapshot",
        path.display()
    );
}
