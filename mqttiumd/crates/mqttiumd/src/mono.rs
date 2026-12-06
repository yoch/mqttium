//! The monotonic clock of the coordinator, the writer and the delivery
//! shards: every deadline, time-out and age these three actors decide on
//! is read here.
//!
//! In the product it is `Instant::now()`, inlined. Under `cfg(test)` a test
//! may freeze the clock of its own thread at a virtual instant and move it
//! by hand (`Frozen`): a replay that runs every actor on that thread then
//! decides when each time-out is reached. Every other thread, and a test
//! thread that froze nothing, reads the real clock. The transport (`net`),
//! start-up and shutdown read the real clock directly, and the waits of the
//! actors' threads are real waits.
use std::time::{Duration, Instant};

/// The current instant of this actor's clock.
#[cfg(not(test))]
#[inline(always)]
pub(crate) fn now() -> Instant {
    Instant::now()
}

/// The current instant of this actor's clock: the virtual instant of this
/// thread when one is frozen, the real one otherwise.
#[cfg(test)]
pub(crate) fn now() -> Instant {
    READS.with(|reads| reads.set(reads.get() + 1));
    VIRTUAL
        .with(std::cell::Cell::get)
        .unwrap_or_else(Instant::now)
}

/// The readings of this clock made on this thread so far, frozen or not
/// (tests: what a pass of the coordinator reads).
#[cfg(test)]
pub(crate) fn reads() -> u64 {
    READS.with(std::cell::Cell::get)
}

/// The time since `earlier` on this clock, zero if `earlier` is later:
/// `earlier.elapsed()` read on this clock.
#[inline(always)]
pub(crate) fn since(earlier: Instant) -> Duration {
    now().saturating_duration_since(earlier)
}

/// Whether this thread's clock is frozen (tests): its time is the test's,
/// and no host timer measures it.
#[cfg(test)]
pub(crate) fn frozen() -> bool {
    VIRTUAL.with(|clock| clock.get().is_some())
}

#[cfg(test)]
thread_local! {
    /// The frozen instant of this thread, if a test froze one.
    static VIRTUAL: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
    /// The readings of `now` on this thread.
    static READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The clock of this thread frozen at a virtual instant until the guard is
/// dropped, on return or on unwind; it then reads what it read before.
#[cfg(test)]
pub(crate) struct Frozen {
    previous: Option<Instant>,
    /// The guard belongs to the thread whose clock it froze.
    _thread: std::marker::PhantomData<*const ()>,
}

#[cfg(test)]
impl Frozen {
    /// Freezes this thread's clock at `base`.
    pub(crate) fn at(base: Instant) -> Self {
        Self {
            previous: VIRTUAL.with(|clock| clock.replace(Some(base))),
            _thread: std::marker::PhantomData,
        }
    }

    /// Moves the frozen clock forward by `by`.
    pub(crate) fn advance(&self, by: Duration) {
        VIRTUAL.with(|clock| {
            let at = clock.get().expect("a frozen clock");
            clock.set(Some(at.checked_add(by).expect("a representable instant")));
        });
    }

    /// The frozen instant.
    pub(crate) fn now(&self) -> Instant {
        VIRTUAL.with(std::cell::Cell::get).expect("a frozen clock")
    }
}

#[cfg(test)]
impl Drop for Frozen {
    fn drop(&mut self) {
        VIRTUAL.with(|clock| clock.set(self.previous));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unfrozen_clock_is_the_real_clock() {
        let before = Instant::now();
        let read = now();
        let after = Instant::now();
        assert!(before <= read && read <= after);
    }

    #[test]
    fn a_frozen_clock_moves_only_when_advanced() {
        let base = Instant::now();
        let frozen = Frozen::at(base);
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(now(), base, "real time does not move it");
        frozen.advance(Duration::from_millis(1500));
        assert_eq!(now(), base + Duration::from_millis(1500));
        assert_eq!(frozen.now(), now());
        assert_eq!(since(base), Duration::from_millis(1500));
        assert_eq!(since(now() + Duration::from_secs(1)), Duration::ZERO);
    }

    #[test]
    fn another_thread_reads_the_real_clock() {
        let base = Instant::now() + Duration::from_secs(3600);
        let _frozen = Frozen::at(base);
        let other = std::thread::spawn(now).join().unwrap();
        assert!(other < base, "the frozen clock is this thread's only");
    }

    #[test]
    fn the_previous_clock_returns_on_drop_and_on_unwind() {
        let outer = Instant::now() + Duration::from_secs(60);
        let frozen = Frozen::at(outer);
        {
            let _inner = Frozen::at(outer + Duration::from_secs(1));
            assert_eq!(now(), outer + Duration::from_secs(1));
        }
        assert_eq!(now(), outer, "the inner guard restored the outer clock");
        let unwound = std::panic::catch_unwind(|| {
            let _inner = Frozen::at(outer + Duration::from_secs(2));
            panic!("a replay fails");
        });
        assert!(unwound.is_err());
        assert_eq!(now(), outer, "unwinding restored the outer clock");
        drop(frozen);
        let real = Instant::now();
        assert!(now() >= real, "no clock is frozen any more");
    }
}
