//! How a long read or write of a store tells that it advances.
//!
//! The time a store takes to open grows with what it holds and with the
//! medium under it: no fixed time tells a slow start from a stuck one. The
//! store counts each step it completes; whoever waits looks at the count.

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// The steps completed by the stores a thread works on, while it is watched.
#[derive(Clone, Debug, Default)]
pub struct Progress(Arc<AtomicU64>);

thread_local! {
    static WATCHED: RefCell<Option<Progress>> = const { RefCell::new(None) };
}

impl Progress {
    /// The steps counted so far: a waiter compares it with what it last read.
    #[must_use]
    pub fn steps(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    /// Runs `work`, counting the steps the stores of this thread complete
    /// in it.
    pub fn watch<T>(&self, work: impl FnOnce() -> T) -> T {
        struct Restore(Option<Progress>);
        impl Drop for Restore {
            fn drop(&mut self) {
                WATCHED.set(self.0.take());
            }
        }
        let _restore = Restore(WATCHED.replace(Some(self.clone())));
        work()
    }
}

/// A store completed one step: it validated a row or replayed a record.
/// Costs a look at a thread-local value when nobody watches.
pub fn advance() {
    WATCHED.with_borrow(|watched| {
        if let Some(progress) = watched {
            progress.0.fetch_add(1, Ordering::Relaxed);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_steps_of_a_watched_thread_are_counted() {
        let progress = Progress::default();
        advance();
        assert_eq!(progress.steps(), 0);
        progress.watch(|| {
            advance();
            let inner = Progress::default();
            inner.watch(advance);
            assert_eq!(inner.steps(), 1);
            std::thread::spawn(advance).join().unwrap();
            advance();
        });
        advance();
        assert_eq!(progress.steps(), 2);
    }
}
