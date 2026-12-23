//! The runner protocol (DESIGN.md, "Versions"): one number for everything a laptop or
//! box `reg-run` and the server's must agree on: the human and agent APIs, the release
//! package, `reg-run tunnel`'s preamble and streams, and `packages`. A mismatch is
//! refused, never retried; `reg-run update` is exempt.

/// Bumped on any change the other side's `reg-run` would misread.
pub const RUNNER_PROTOCOL: u32 = 9;

/// The toolkit release this binary ships in.
pub const VERSION: &str = env!("REG_META_VERSION");

/// Request and response headers: the sender's protocol and release.
pub const PROTOCOL_HEADER: &str = "reg-run-protocol";
pub const VERSION_HEADER: &str = "reg-run-version";
/// The approved receipt's SHA-256 on a release.
pub const RECEIPT_HEADER: &str = "reg-run-receipt-sha256";
/// The approved run's job and commit on a release, as the release index gives
/// them: `reg-run wait` records them in `results/manifest.json`.
pub const JOB_HEADER: &str = "reg-run-job";
pub const COMMIT_HEADER: &str = "reg-run-commit";

/// How the reg-run tools on a laptop or a box are updated.
pub(crate) const UPGRADE: &str =
    "`brew upgrade regkit`, or the plugin's scripts/install.sh without Homebrew";

/// What a human reads when the two sides differ: both releases, and which to update.
#[must_use]
pub fn mismatch(theirs: Option<u32>, their_version: Option<&str>) -> String {
    let theirs_shown = match (theirs, their_version) {
        (Some(p), Some(v)) => format!("reg-run {v} (runner protocol {p})"),
        (Some(p), None) => format!("runner protocol {p}"),
        // A runner from before the protocol check.
        _ => "a reg-run older than the runner protocol".to_owned(),
    };
    let update = if theirs.is_some_and(|p| p > RUNNER_PROTOCOL) {
        format!("update reg-run here ({UPGRADE})")
    } else {
        "update the server: `reg-run update <server>` on the laptop".to_owned()
    };
    format!(
        "version_mismatch: this is reg-run {VERSION} (runner protocol {RUNNER_PROTOCOL}), \
         the server runs {theirs_shown}: {update}"
    )
}
