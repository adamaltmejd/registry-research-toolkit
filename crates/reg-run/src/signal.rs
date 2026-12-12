//! A flag the given signals set, for the commands that must stop what they started
//! before they exit: `reg-run local` (the job's process group) and `reg-run connect`
//! (its ssh child).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::signal::unix::{SignalKind, signal};

/// A flag set once any of `kinds` arrives. The handlers are in place when this
/// returns, so no signal after it takes its default action.
///
/// # Panics
/// When the signal runtime or a handler cannot be set up, which only resource
/// exhaustion causes.
#[must_use]
pub fn flag_on(kinds: &[SignalKind]) -> Arc<AtomicBool> {
    let flag = Arc::new(AtomicBool::new(false));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a signal runtime");
    let streams: Vec<_> = {
        let _context = runtime.enter();
        kinds
            .iter()
            .map(|&kind| signal(kind).expect("a signal handler"))
            .collect()
    };
    let set = flag.clone();
    std::thread::spawn(move || {
        runtime.block_on(async move {
            let mut waits = tokio::task::JoinSet::new();
            for mut stream in streams {
                let set = set.clone();
                waits.spawn(async move {
                    while stream.recv().await.is_some() {
                        set.store(true, Ordering::Relaxed);
                    }
                });
            }
            waits.join_all().await;
        });
    });
    flag
}
