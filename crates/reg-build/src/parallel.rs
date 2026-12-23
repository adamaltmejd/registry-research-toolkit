//! Independent work on scoped threads, with results in input order.

use std::sync::atomic::{AtomicUsize, Ordering};

pub(crate) fn cores() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZero::get)
}

/// `f` of every item, on at most `workers` threads that each keep one `state` over the
/// items they take. The results keep item order, so what the caller does with them does
/// not depend on the schedule. One worker runs on the calling thread.
pub(crate) fn map<I: Sync, S, T: Send>(
    items: &[I],
    workers: usize,
    state: impl Fn() -> S + Sync,
    f: impl Fn(&mut S, &I) -> T + Sync,
) -> Vec<T> {
    if workers <= 1 {
        let mut own = state();
        return items.iter().map(|item| f(&mut own, item)).collect();
    }
    let next = AtomicUsize::new(0);
    let mut slots: Vec<Option<T>> = (0..items.len()).map(|_| None).collect();
    std::thread::scope(|scope| {
        let handles = (0..workers.min(items.len()))
            .map(|_| {
                scope.spawn(|| {
                    let mut own = state();
                    let mut done = Vec::new();
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        let Some(item) = items.get(i) else {
                            return done;
                        };
                        done.push((i, f(&mut own, item)));
                    }
                })
            })
            .collect::<Vec<_>>();
        for handle in handles {
            let done = handle
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
            for (i, result) in done {
                slots[i] = Some(result);
            }
        }
    });
    slots
        .into_iter()
        .map(|slot| slot.expect("every item taken"))
        .collect()
}
