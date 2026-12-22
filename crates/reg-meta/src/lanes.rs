//! The bound on concurrent operations: each one runs in a lane holding one of its
//! permits, and waits for a permit when the lane is full. There are two lanes so that
//! a quick read does not queue behind large answers. A request dropped while it waits
//! never runs.

use tokio::sync::Semaphore;

/// `show` of a provider or a classification, whose answer grows with the catalog.
static LARGE: Semaphore = Semaphore::const_new(1);
/// Every other operation and download.
pub static QUICK: Semaphore = Semaphore::const_new(4);

/// The lane of operation `op` asked with `query`. A ref without a `/` is a provider or
/// a bare name, which may name a classification, so it takes the large lane whatever it
/// resolves to; `class`, the short list of classifications, is neither.
pub fn of(op: &str, query: &[(String, String)]) -> &'static Semaphore {
    let large = op == "show"
        && query.iter().any(|(name, value)| {
            name == "ref"
                && value != "class"
                && (!value.contains('/') || value.starts_with("class/"))
        });
    if large { &LARGE } else { &QUICK }
}
