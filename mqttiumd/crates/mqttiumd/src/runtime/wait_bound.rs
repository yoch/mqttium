//! The bound of a wait of the coordinator (`Runtime::wait_bound`): the
//! instant at which a wait after a pass ends without a signal, the
//! earliest of every source of a deadline.
//!
//! Under load the coordinator waits about once per delivery, so a wait
//! reads stored instants instead of computing each source again:
//!
//! - the instants each kept at its own place, tightened by every write
//!   that can bring them forward and read as they are: the earliest core
//!   timer (`Timers::earliest`, tightened by `Timers::insert`), the
//!   earliest entry of the connection-deadline index (`PeerDeadlines`, a
//!   heap: every entry goes in through `PeerDeadlines::push`), the
//!   counters summary (`counters_due`, written only by
//!   `Runtime::counters_at`) and a parked page's row expiry
//!   (`parked_page_due`, written only by `arm_parked_page_expiry` and
//!   `unpark_pages`);
//! - the part computed from several of the coordinator's fields, kept
//!   here (`WaitBound`): the message-expiry sweep, and the receipt
//!   maintenance and the Will barriers while none is owed (then neither
//!   has an instant). Every write of an input of the sweep discards it
//!   (`Runtime::scalars_moved`), and so does nothing else: an owed
//!   maintenance or Will barrier also reads the control lane, the owner's
//!   receipt window or the connections, so that while one is owed
//!   (`maintenance_needed`, `will_connects`, two fields read at each
//!   wait) the part is computed again at every wait;
//! - read at each wait, because what brings them forward is a change
//!   this coordinator does not make or cannot list with certainty: the
//!   sessions' expiry and the clock checkpoint (`session_wait_until`, a
//!   projection of the session clock onto the coordinator's, which a
//!   suspend moves), the tick and the boot-time timer's fallback
//!   (`tick_bound`, relative to `now`; the timer's task ends on its own
//!   thread), the Will discovery (the owner's Will inventory, changed
//!   inside its steps), the direct store's snapshot (its dirty flag,
//!   changed by every mutation of the store) and whether an empty sweep
//!   is skipped (the owner's and the store's expiring messages; the
//!   threaded writer's flag changes under the coordinator). Each costs a
//!   few loads when it owes nothing.
//!
//! A test build and the `test-hooks` feature check the bound at every
//! wait (`Runtime::check_scalar_bound`).
use super::Runtime;
use std::time::Instant;

/// The part of a wait's bound computed from several of the coordinator's
/// fields, kept between waits (module documentation).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct WaitBound {
    /// The earliest of the receipt maintenance and the Will barriers
    /// (none while none is owed, the only state in which this is kept)
    /// and of the message-expiry sweep when its instant does not depend
    /// on whether an empty sweep is skipped.
    pub(super) at: Option<Instant>,
    /// The instant of a fresh sweep, which a skipped empty sweep (read at
    /// each wait) withholds.
    pub(super) fresh_sweep: Option<Instant>,
    /// Whether the next wait may take it as it is: false once an input
    /// changed (`Runtime::scalars_moved`), and while maintenance or a
    /// Will barrier is owed.
    pub(super) valid: bool,
}

/// The earliest of two optional instants, `None` counting as never.
#[inline]
pub(super) fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

impl Runtime<'_> {
    /// The instant a wait after a pass at `now` ends without a signal:
    /// the earliest core deadline, connection deadline, session expiry,
    /// clock checkpoint, counters summary or scalar obligation
    /// (`scalar_deadlines`), and the tick while it applies.
    #[inline]
    pub(super) fn wait_bound(&self, now: Instant) -> Option<Instant> {
        let scalar = self.scalar_bound(now);
        let due = earliest(
            earliest(
                earliest(self.timers_due(now), self.peer_deadlines.earliest()),
                earliest(self.counters_due, self.session_wait_until(now)),
            ),
            scalar,
        );
        earliest(due, self.tick_bound(now))
    }

    /// The scalar obligations' part of the bound: the kept part, computed
    /// again when an input changed, when one of its instants is due, or
    /// while maintenance or a Will barrier is owed; and the instants read
    /// at each wait.
    #[inline]
    pub(super) fn scalar_bound(&self, now: Instant) -> Option<Instant> {
        #[cfg(any(test, feature = "test-hooks"))]
        super::scalar_deadlines::forget_store_read();
        // A defect planted in an obligation's instant (tests) is the
        // bound's.
        #[cfg(test)]
        if super::scalar_deadlines::PLANTED.with(std::cell::Cell::get)
            != super::scalar_deadlines::Planted::None
        {
            return self.scalar_due_recomputed(now);
        }
        let kept = !self.maintenance_needed && self.will_connects.is_empty();
        let mut stored = self.wait_bound.get();
        if !(kept
            && stored.valid
            && stored.at.is_none_or(|at| now < at)
            && stored.fresh_sweep.is_none_or(|at| now < at))
        {
            stored = self.recompute_wait_bound(now, kept);
        }
        let sweep = stored.fresh_sweep.filter(|_| !self.empty_sweep_skipped());
        let due = earliest(
            earliest(stored.at, sweep),
            earliest(
                earliest(self.will_discovery_due(), self.writer.next_snapshot_due()),
                self.parked_page_due,
            ),
        );
        #[cfg(any(test, feature = "test-hooks"))]
        self.check_scalar_bound(now, due);
        due
    }

    /// Computes the kept part of the bound again, and keeps it for the
    /// next waits when `kept` (nothing owed reads more than the
    /// coordinator's fields).
    #[inline(never)]
    fn recompute_wait_bound(&self, now: Instant, kept: bool) -> WaitBound {
        let (sweep, fresh_sweep) = self.message_expiry_parts(now);
        let bound = WaitBound {
            at: earliest(
                earliest(self.maintenance_due(now), self.will_barrier_due(now)),
                sweep,
            ),
            fresh_sweep,
            valid: kept,
        };
        self.wait_bound.set(bound);
        bound
    }

    /// `wait_bound` (tests).
    #[cfg(test)]
    pub(super) fn wait_until(&self, now: Instant) -> Option<Instant> {
        self.wait_bound(now)
    }

    /// `scalar_bound` (tests).
    #[cfg(test)]
    pub(super) fn scalar_due(&self, now: Instant) -> Option<Instant> {
        self.scalar_bound(now)
    }

    /// One of the inputs of the kept part of the bound changed: the next
    /// wait computes it again.
    #[inline]
    pub(super) fn scalars_moved(&self) {
        self.wait_bound.set(WaitBound::default());
    }
}
