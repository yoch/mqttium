//! Connection timing on elapsed nanoseconds. Only the adapter reads a clock.
use core::time::Duration;

pub const GRACE_NS: u64 = 5_000_000_000;
pub const STEP_NS: u64 = 20_000_000;
pub const GRID_NS: u32 = 100_000_000;

#[inline]
#[must_use]
pub fn keep_alive_ms(seconds: u16) -> u64 {
    u64::from(seconds) * 1500
}

pub const CLOSE_FLUSH_FALLBACK: Duration = Duration::from_secs(2);

/// The transport owns the deadline until ready. Only an admitted takeover
/// gets time for the incumbent to flush. Recompute from the original budget.
#[inline]
#[must_use]
pub fn connect_span(
    budget: Duration,
    arriving: bool,
    taken: bool,
    takeover_begun: impl FnOnce() -> bool,
) -> Option<Duration> {
    if arriving {
        return None;
    }
    Some(if taken && takeover_begun() {
        budget.saturating_add(CLOSE_FLUSH_FALLBACK)
    } else {
        budget
    })
}

/// Delay to the first representable nanosecond satisfying the check.
#[inline]
#[must_use]
pub fn fire_after(span: Duration, strict: bool) -> Option<Duration> {
    if strict {
        span.checked_add(Duration::from_nanos(1))
    } else {
        Some(span)
    }
}

/// Count tenths since startup. Unrepresentable cells clamp to the last one.
#[inline]
#[must_use]
pub fn grid_cell(since: Duration) -> u64 {
    since
        .as_secs()
        .saturating_mul(10)
        .saturating_add(u64::from(since.subsec_nanos() / GRID_NS))
}

#[inline]
#[must_use]
pub fn same_cell(a: Duration, b: Duration) -> bool {
    grid_cell(a) == grid_cell(b)
}

/// A deadline charged to the peer deferred to read what it sent
/// in nanoseconds since the broker started.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadDeferral {
    /// The instant the deferred deadline runs from; `u64::MAX` for none.
    pub basis: u64,
    /// The first deferral past it, from which the grace runs. `u64::MAX`: the
    /// system of the peer is asked whether it is there, until `recheck`,
    /// whatever is heard meanwhile.
    pub first: u64,
    /// The instant the deadline is judged again: later than the last
    /// deferral, and never earlier than before it.
    pub recheck: u64,
}

impl ReadDeferral {
    pub const NONE: Self = Self {
        basis: u64::MAX,
        first: 0,
        recheck: 0,
    };

    #[must_use]
    pub const fn asks(self) -> bool {
        self.first == u64::MAX
    }

    /// A transport query has its own wake. On a changed basis the caller
    /// cancels it and checks the ordinary deadline again before closing.
    #[inline]
    pub fn stale_ask(self, unread: bool, basis: impl FnOnce() -> u64) -> bool {
        self.asks() && !(unread && self.basis == basis())
    }

    /// Select a wake without converting the absolute instants to u64.
    #[inline]
    pub fn judgment<T: Ord>(self, basis: impl FnOnce() -> u64, fire: T, recheck: T) -> T {
        if self.asks() {
            return recheck;
        }
        if self.basis == u64::MAX || self.basis != basis() {
            return fire;
        }
        fire.max(recheck)
    }

    /// A new basis gets a fresh reading. Later checks use the pass time.
    #[inline]
    pub fn read_grace(&mut self, basis: u64, now: u64, sample: impl FnOnce() -> u64) -> bool {
        let mut from = now;
        if self.basis != basis {
            from = now.max(sample());
            *self = ReadDeferral {
                basis,
                first: from,
                recheck: from,
            };
        }
        let grace_end = self.first.saturating_add(GRACE_NS).saturating_add(1);
        let step = from.saturating_add(STEP_NS);
        let within = now < grace_end;
        let recheck = if within { step.min(grace_end) } else { step };
        self.recheck = self.recheck.max(recheck);
        within
    }

    #[inline]
    #[must_use]
    pub fn after_read(basis: u64, from: u64, after: u64, asks: bool) -> Self {
        let recheck = from.saturating_add(after);
        Self {
            basis,
            first: if asks { u64::MAX } else { recheck },
            recheck,
        }
    }
}
