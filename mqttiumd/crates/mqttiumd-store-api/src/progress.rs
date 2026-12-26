//! How a long work of a store (its opening, its last image) tells that it
//! advances, and hears that it must stop.
//!
//! The time it takes grows with what the store holds and with the medium
//! under it: no fixed time tells a slow work from a stuck one. The store
//! counts each step it completes; whoever waits looks at the count. At each
//! step the store also learns whether it is still waited for.

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// The steps completed by the stores a thread works on, while it is watched.
#[derive(Clone, Debug, Default)]
pub struct Progress(Arc<Watched>);

#[derive(Debug, Default)]
struct Watched {
    steps: AtomicU64,
    stop: Arc<AtomicBool>,
    gave_up: AtomicBool,
    told: Told,
}

/// Whom each step is told, on the thread that works.
#[derive(Default)]
struct Told(Option<Box<dyn Fn() + Send + Sync>>);

impl std::fmt::Debug for Told {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Told").field(&self.0.is_some()).finish()
    }
}

thread_local! {
    static WATCHED: RefCell<Option<Progress>> = const { RefCell::new(None) };
}

impl Progress {
    /// A work that gives up at its next step once `stop` is set.
    #[must_use]
    pub fn until(stop: Arc<AtomicBool>) -> Self {
        Self(Arc::new(Watched {
            stop,
            ..Watched::default()
        }))
    }

    /// The same, and each step calls `told`: for a work done by the thread
    /// that others wait for.
    #[must_use]
    pub fn telling(stop: Arc<AtomicBool>, told: impl Fn() + Send + Sync + 'static) -> Self {
        Self(Arc::new(Watched {
            stop,
            told: Told(Some(Box::new(told))),
            ..Watched::default()
        }))
    }

    /// The steps counted so far: a waiter compares it with what it last read.
    #[must_use]
    pub fn steps(&self) -> u64 {
        self.0.steps.load(Ordering::Relaxed)
    }

    /// Whether a step was told not to go on: the error the work then ended
    /// with says nothing of the store.
    #[must_use]
    pub fn gave_up(&self) -> bool {
        self.0.gave_up.load(Ordering::Relaxed)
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

    /// One step completed by a work that counts its own.
    pub fn completed(&self) {
        self.0.steps.fetch_add(1, Ordering::Relaxed);
    }

    fn step(&self) -> bool {
        self.0.steps.fetch_add(1, Ordering::Relaxed);
        if let Some(told) = &self.0.told.0 {
            told();
        }
        let go_on = !self.0.stop.load(Ordering::Relaxed);
        if !go_on {
            self.0.gave_up.store(true, Ordering::Relaxed);
        }
        go_on
    }
}

/// Whether the work of this thread was told not to go on: the error it ends
/// with then says nothing of the store.
#[must_use]
pub fn given_up() -> bool {
    WATCHED.with_borrow(|watched| watched.as_ref().is_some_and(Progress::gave_up))
}

/// Whether the work of this thread is watched.
#[must_use]
pub fn watched() -> bool {
    WATCHED.with_borrow(Option::is_some)
}

/// A store completed one step: SQLite ran a few more of its own, a row was
/// copied or a record replayed. Whether the work goes on; it always does
/// when nobody watches.
#[must_use]
pub fn advance() -> bool {
    WATCHED.with_borrow(|watched| watched.as_ref().is_none_or(Progress::step))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_steps_of_a_watched_thread_are_counted() {
        let progress = Progress::default();
        assert!(!watched() && advance());
        assert_eq!(progress.steps(), 0);
        progress.watch(|| {
            assert!(watched() && advance());
            let inner = Progress::default();
            assert!(inner.watch(advance));
            assert_eq!(inner.steps(), 1);
            assert!(std::thread::spawn(advance).join().unwrap());
            assert!(advance());
        });
        assert!(advance());
        assert_eq!(progress.steps(), 2);
    }

    #[test]
    fn each_step_is_told_until_the_stop_and_with_it() {
        let stop = Arc::new(AtomicBool::new(false));
        let heard = Arc::new(AtomicU64::new(0));
        let progress = Progress::telling(Arc::clone(&stop), {
            let heard = Arc::clone(&heard);
            move || {
                heard.fetch_add(1, Ordering::Relaxed);
            }
        });
        assert!(progress.watch(|| advance() && advance()));
        stop.store(true, Ordering::Relaxed);
        assert!(!progress.watch(advance));
        assert_eq!((heard.load(Ordering::Relaxed), progress.steps()), (3, 3));
    }

    #[test]
    fn a_step_after_the_stop_does_not_go_on() {
        let stop = Arc::new(AtomicBool::new(false));
        let progress = Progress::until(Arc::clone(&stop));
        assert!(progress.watch(advance));
        stop.store(true, Ordering::Relaxed);
        assert!(!progress.gave_up(), "no step yet");
        assert!(!progress.watch(advance));
        assert!(progress.gave_up());
        assert!(advance(), "nobody watches");
    }
}
