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
//!   `Runtime::counters_at`), a parked page's row expiry
//!   (`parked_page_due`, written only by `arm_parked_page_expiry` and
//!   `unpark_pages`) and the earliest pending count of copies the queue
//!   bound dropped (`QueueDroppedJournal::due`, written only with the
//!   counts, by `Runtime::write_queue_dropped`);
//! - the part computed from several of the coordinator's fields, kept
//!   here (`WaitBound`): the message-expiry sweep, and the Will barriers
//!   while none is owed (then they have no instant). Every write of an
//!   input of the sweep discards it (`Runtime::scalars_moved`), and so
//!   does nothing else: an owed Will barrier also reads the connections,
//!   so that while one is owed (`will_connects`, read at each wait) the
//!   part is computed again at every wait;
//! - the receipt maintenance, beside the kept part: nothing while none is
//!   owed (`maintenance_needed`, read at each wait), else computed at each
//!   wait, as it also reads the control lane and the owner's receipt
//!   window. Under a steady QoS 1 load it is owed at most waits, from soon
//!   after each flush until the next, and kept in the part it would
//!   discard it at each of them;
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
//! A test build and the `test-hooks` feature compute the whole bound
//! again at every wait, from every source (the core timers by a scan of
//! the map), and require the same instant (`Runtime::check_wait_bound`):
//! a stored instant later than it would sleep past a deadline, an earlier
//! one would make a spurious pass. The sources read at each wait whose
//! reading may change between two reads made at once (the sessions'
//! projection of the session clock, the boot-time timer's task, the
//! threaded writer's expiring flag) are replayed as the wait read them.
use super::Runtime;
use std::time::Instant;

/// A source of a wait's bound (tests: a defect planted in its reading).
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Source {
    Timers,
    Peers,
    Counters,
    Sessions,
    Tick,
    WillDiscovery,
    Snapshot,
    ParkedPage,
    SkippedSweep,
}

/// A defect a test plants in the wait's bound, to show that the oracle
/// catches it.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Planted {
    None,
    /// The source is read as it was at the first wait after the plant: a
    /// write that brought it forward is missed.
    Stale(Source),
    /// The kept part is taken as it is while a Will barrier is owed, and
    /// the maintenance owed is not read beside it.
    OwedKept,
    /// A removed core timer stays the earliest kept
    /// (`Timers::remove`): the bound is early.
    RemovedTimerKept,
}

#[cfg(test)]
thread_local! {
    pub(crate) static PLANTED: std::cell::Cell<Planted> =
        const { std::cell::Cell::new(Planted::None) };
    /// The reading of the stale source, taken at the first wait after
    /// the plant.
    static STALE: std::cell::Cell<Option<Option<Instant>>> =
        const { std::cell::Cell::new(None) };
}

/// `live`, the reading of `source`, or its reading at the first wait
/// after the plant when a stale reading of it is planted (tests).
#[cfg(test)]
fn planted(source: Source, live: Option<Instant>) -> Option<Instant> {
    let planted = PLANTED.with(std::cell::Cell::get);
    if planted == Planted::None {
        STALE.with(|stale| stale.set(None));
    }
    if planted != Planted::Stale(source) {
        return live;
    }
    STALE.with(|stale| {
        let read = stale.get().unwrap_or(live);
        stale.set(Some(read));
        read
    })
}

/// The sessions' and the tick's parts of the bound as the last wait read
/// them (tests): the oracle replays them.
#[cfg(any(test, feature = "test-hooks"))]
type LiveReads = Option<(Option<Instant>, Option<Instant>)>;

#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    static LIVE_READS: std::cell::Cell<LiveReads> = const { std::cell::Cell::new(None) };
}

/// The part of a wait's bound computed from several of the coordinator's
/// fields, kept between waits (module documentation).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct WaitBound {
    /// The earliest of the Will barriers (none while none is owed, the
    /// only state in which this is kept) and of the message-expiry sweep
    /// when its instant does not depend on whether an empty sweep is
    /// skipped.
    pub(super) at: Option<Instant>,
    /// The instant of a fresh sweep, which a skipped empty sweep (read at
    /// each wait) withholds.
    pub(super) fresh_sweep: Option<Instant>,
    /// Whether the next wait may take it as it is: false once an input
    /// changed (`Runtime::scalars_moved`), and while a Will barrier is
    /// owed.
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
        let timers = self.timers_due(now);
        let peers = self.peer_deadlines.earliest();
        let counters = earliest(self.counters_due, self.queue_dropped.due);
        let sessions = self.session_wait_until(now);
        let tick = self.tick_bound(now);
        #[cfg(any(test, feature = "test-hooks"))]
        LIVE_READS.with(|reads| reads.set(Some((sessions, tick))));
        #[cfg(test)]
        let (timers, peers, counters, sessions, tick) = (
            planted(Source::Timers, timers),
            planted(Source::Peers, peers),
            planted(Source::Counters, counters),
            planted(Source::Sessions, sessions),
            planted(Source::Tick, tick),
        );
        let bound = earliest(
            earliest(
                earliest(earliest(timers, peers), earliest(counters, sessions)),
                scalar,
            ),
            tick,
        );
        #[cfg(any(test, feature = "test-hooks"))]
        self.check_wait_bound(now, bound, scalar);
        bound
    }

    /// The oracle of the bound, at every wait of a test build and with the
    /// `test-hooks` feature: the bound computed again from every source,
    /// the core timers by a scan of their map and the kept part from its
    /// inputs, with the sessions, the tick and the store's expiring flag
    /// as the wait read them, is the same instant (an instant at or before
    /// `now` counts as `now`, `None` as never). Later, a deadline would be
    /// slept past (a missed write of a source); earlier, a pass would find
    /// nothing due. The scalar obligations' part the wait read,
    /// `kept_scalar`, is also compared on its own with the same part
    /// computed again: an earlier source (the tick, a core timer) would
    /// hide it from the whole bound.
    #[cfg(any(test, feature = "test-hooks"))]
    fn check_wait_bound(&self, now: Instant, bound: Option<Instant>, kept_scalar: Option<Instant>) {
        let store = super::scalar_deadlines::store_read();
        let (sessions, tick) = LIVE_READS
            .with(std::cell::Cell::take)
            .unwrap_or_else(|| (self.session_wait_until(now), self.tick_bound(now)));
        let scalar = {
            let _replay = store.map(super::scalar_deadlines::ReplayStoreSkips::of);
            self.scalar_due_recomputed(now)
        };
        // The scalar oracle after the wait judges it on the same reading.
        if let Some(store) = store {
            super::scalar_deadlines::ReplayStoreSkips::record(store);
        }
        let timers = self
            .timers
            .values()
            .min()
            .and_then(|earliest| self.timers_due_from(*earliest, now));
        let peers = self.peer_deadlines.earliest();
        let counters = earliest(self.counters_due, self.queue_dropped.due_recomputed());
        let exact = earliest(
            earliest(
                earliest(earliest(timers, peers), earliest(counters, sessions)),
                scalar,
            ),
            tick,
        );
        let at = |instant: Option<Instant>| instant.map(|instant| instant.max(now));
        let late = match (at(bound), at(exact)) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some(bound), Some(exact)) => bound > exact,
        };
        let from_now = |instant: Option<Instant>| {
            instant.map(|instant| instant.saturating_duration_since(now))
        };
        assert!(
            !late,
            "the stored wait bound is late: it ends in {:?}, the sources give {:?} (timers {:?}, connections {:?}, counters {:?}, sessions {:?}, scalar {:?}, tick {:?}); kept {:?}",
            from_now(bound),
            from_now(exact),
            from_now(timers),
            from_now(peers),
            from_now(counters),
            from_now(sessions),
            from_now(scalar),
            from_now(tick),
            self.wait_bound.get(),
        );
        assert!(
            at(bound) == at(exact),
            "the stored wait bound is early: it ends in {:?}, the sources give {:?}; kept {:?}",
            from_now(bound),
            from_now(exact),
            self.wait_bound.get(),
        );
        assert!(
            at(kept_scalar) == at(scalar),
            "the stored scalar bound ends in {:?}, the obligations give {:?}; kept {:?}",
            from_now(kept_scalar),
            from_now(scalar),
            self.wait_bound.get(),
        );
    }

    /// The scalar obligations' part of the bound: the kept part, computed
    /// again when an input changed, when one of its instants is due, or
    /// while a Will barrier is owed; and the instants read at each wait,
    /// the receipt maintenance owed among them.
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
        let kept = self.will_connects.is_empty();
        #[cfg(test)]
        let owed_kept = PLANTED.with(std::cell::Cell::get) == Planted::OwedKept;
        #[cfg(test)]
        let kept = kept || owed_kept;
        let mut stored = self.wait_bound.get();
        if !(kept
            && stored.valid
            && stored.at.is_none_or(|at| now < at)
            && stored.fresh_sweep.is_none_or(|at| now < at))
        {
            stored = self.recompute_wait_bound(now, kept);
        }
        // Receipt maintenance is read beside the kept part, not in it: owed
        // for most of the waits of a steady QoS 1 load (from soon after
        // each flush until the next, a tick later), it would otherwise
        // discard the part at almost every wait.
        let maintenance = if self.maintenance_needed {
            self.maintenance_due(now)
        } else {
            None
        };
        #[cfg(test)]
        let maintenance = maintenance.filter(|_| !owed_kept);
        let sweep = stored.fresh_sweep.filter(|_| !self.empty_sweep_skipped());
        let discovery = self.will_discovery_due();
        let snapshot = self.writer.next_snapshot_due();
        // A parked page's row expiry, and a reload's deferred page.
        let parked = earliest(self.parked_page_due, self.reload_due());
        #[cfg(test)]
        let (sweep, discovery, snapshot, parked) = (
            planted(Source::SkippedSweep, sweep),
            planted(Source::WillDiscovery, discovery),
            planted(Source::Snapshot, snapshot),
            planted(Source::ParkedPage, parked),
        );
        earliest(
            earliest(earliest(stored.at, maintenance), sweep),
            earliest(earliest(discovery, snapshot), parked),
        )
    }

    /// Computes the kept part of the bound again, and keeps it for the
    /// next waits when `kept` (no Will barrier is owed, whose instant also
    /// reads the connections).
    #[inline(never)]
    fn recompute_wait_bound(&self, now: Instant, kept: bool) -> WaitBound {
        let (sweep, fresh_sweep) = self.message_expiry_parts(now);
        let bound = WaitBound {
            at: earliest(self.will_barrier_due(now), sweep),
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
