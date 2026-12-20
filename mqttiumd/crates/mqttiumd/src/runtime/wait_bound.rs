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
//!
//! Every instant the coordinator owes comes from one of the sources
//! `DeadlineSource` enumerates, once: the wait reads each into its own
//! field (`HotBound`), the oracles and the wake census read each again
//! through one dispatch (`Runtime::deadline_of`), and both are exhaustive
//! matches over the enumeration, so that a source added to it is
//! counted by both or by neither (a build error). An owed instant kept in
//! a field of the coordinator has the type `OwedInstant`, bound to its
//! source; any other instant held by the coordinator's types is
//! classified in `NON_DEADLINE_INSTANTS`, and a test of every field of
//! those types refuses one that is neither.
use super::Runtime;
use std::time::Instant;

macro_rules! deadline_sources {
    ($($(#[doc = $doc:literal])* $source:ident => $name:literal,)*) => {
        /// A source of an instant the coordinator owes: the instant at
        /// which a wait after a pass must end for a step to act.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[repr(u8)]
        pub(crate) enum DeadlineSource {
            $($(#[doc = $doc])* $source,)*
        }

        impl DeadlineSource {
            /// How many sources there are.
            pub(crate) const COUNT: usize = [$(DeadlineSource::$source),*].len();
            /// Every source, generated with the enumeration itself.
            #[cfg(any(test, feature = "test-hooks"))]
            pub(crate) const ALL: [DeadlineSource; DeadlineSource::COUNT] =
                [$(DeadlineSource::$source),*];

            /// The source's name in the wake census.
            #[cfg(test)]
            pub(crate) const fn name(self) -> &'static str {
                match self {
                    $(Self::$source => $name,)*
                }
            }
        }
    };
}

deadline_sources! {
    /// The core's timers (`Runtime::timers`).
    CoreTimers => "timer",
    /// The connections' deadlines (`Runtime::peer_deadlines`).
    PeerDeadlines => "peers",
    /// The counters summary (`Runtime::counters_due`).
    CountersSummary => "counters",
    /// The counts of copies the queue bound dropped
    /// (`QueueDroppedJournal::due`).
    QueueDropped => "queue-dropped",
    /// The sessions' expiry and the clock checkpoint
    /// (`Runtime::session_wait_until`).
    SessionExpiry => "session",
    /// The tick and the boot-time timer's fallback (`Runtime::tick_bound`).
    Tick => "tick",
    /// Receipt maintenance (`Runtime::maintenance_due`).
    Maintenance => "maintenance",
    /// The Will discovery (`Runtime::will_discovery_due`).
    WillDiscovery => "will-discovery",
    /// The Will barriers (`Runtime::will_barrier_due`).
    WillBarrier => "will-barrier",
    /// A direct store's snapshot (`DirectWriter::next_snapshot_due`).
    DirectSnapshot => "direct-snapshot",
    /// The message-expiry sweep (`Runtime::message_expiry_parts`).
    MessageExpiry => "message-expiry",
    /// A parked page's row expiry (`Runtime::parked_page_due`).
    ParkedPage => "parked-page",
    /// A policy reload's deferred page (`Runtime::reload_due`).
    PolicyReload => "policy-reload",
}

impl DeadlineSource {
    /// Whether the source is one of the scalar obligations
    /// (`scalar_deadlines`), checked by `Runtime::check_scalar_deadlines`.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) const fn scalar(self) -> bool {
        match self {
            Self::CoreTimers
            | Self::PeerDeadlines
            | Self::CountersSummary
            | Self::QueueDropped
            | Self::SessionExpiry
            | Self::Tick => false,
            Self::Maintenance
            | Self::WillDiscovery
            | Self::WillBarrier
            | Self::DirectSnapshot
            | Self::MessageExpiry
            | Self::ParkedPage
            | Self::PolicyReload => true,
        }
    }
}

/// An instant the coordinator owes, kept in a field: `None` while nothing
/// is owed. `SOURCE` is the `DeadlineSource` that reads it (as `u8`), so
/// that the field's type names the source it is counted by; the layout is
/// the `Option<Instant>`'s.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct OwedInstant<const SOURCE: u8>(Option<Instant>);

impl<const SOURCE: u8> OwedInstant<SOURCE> {
    /// `SOURCE` names a source.
    const BOUND: () = assert!((SOURCE as usize) < DeadlineSource::COUNT);
    /// Nothing owed.
    pub(crate) const NONE: Self = {
        let () = Self::BOUND;
        Self(None)
    };

    /// The instant owed, if any.
    #[inline(always)]
    pub(crate) const fn get(self) -> Option<Instant> {
        self.0
    }

    /// Owes `at`, or nothing.
    #[inline(always)]
    pub(crate) fn set(&mut self, at: Option<Instant>) {
        self.0 = at;
    }

    /// Owes `at`, to which a step judged at `now` deferred or re-armed its
    /// obligation (tests: the wait after the pass requires `at` later than
    /// the pass's instant, `Runtime::check_deferrals`).
    #[inline(always)]
    pub(crate) fn defer(&mut self, now: Instant, at: Instant) {
        #[cfg(any(test, feature = "test-hooks"))]
        deferred(Deferral::Owed(source_of(SOURCE), now, at));
        #[cfg(not(any(test, feature = "test-hooks")))]
        let _ = now;
        self.0 = Some(at);
    }
}

/// The source `SOURCE` names (tests).
#[cfg(any(test, feature = "test-hooks"))]
const fn source_of(source: u8) -> DeadlineSource {
    DeadlineSource::ALL[source as usize]
}

/// An obligation a step deferred or re-armed, with the instant it judged
/// it at (tests).
#[cfg(any(test, feature = "test-hooks"))]
#[derive(Clone, Copy)]
pub(super) enum Deferral {
    /// An owed instant of the coordinator, armed at the last instant.
    Owed(DeadlineSource, Instant, Instant),
    /// A connection's deadline deferred for its transport to read.
    Peer(
        mqttiumd_contract::ids::ConnectionGeneration,
        super::peer_deadlines::PeerDeadline,
        Instant,
    ),
}

#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    /// The deferrals since the last wait.
    static DEFERRALS: std::cell::RefCell<Vec<Deferral>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Records `deferral` for the check of the next wait (tests).
#[cfg(any(test, feature = "test-hooks"))]
pub(super) fn deferred(deferral: Deferral) {
    DEFERRALS.with(|deferrals| deferrals.borrow_mut().push(deferral));
}

/// What an instant held by the coordinator that is not an `OwedInstant`
/// is (`NON_DEADLINE_INSTANTS`).
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InstantRole {
    /// The origin of the coordinator's clock.
    ClockOrigin,
    /// The instant from which the source computes the instant it owes.
    Basis(DeadlineSource),
    /// An entry of the source's own index of the instants it owes.
    Indexed(DeadlineSource),
    /// The kept part of a wait's bound (`WaitBound`), computed from the
    /// scalar sources.
    KeptBound,
    /// The wait's reading of the source (`HotBound`).
    Reading(DeadlineSource),
    /// A reading kept for a step or a report, which owes nothing.
    Record,
}

/// Every field of the coordinator's types (`runtime.rs` and the modules
/// under `runtime/`) that holds an `Instant` and is not an `OwedInstant`:
/// `(file, type, field, role)`. The test of the registry
/// (`runtime_tests/wait_bound_registry.rs`) refuses any other such field,
/// and any row naming none.
#[cfg(test)]
pub(crate) const NON_DEADLINE_INSTANTS: &[(&str, &str, &str, InstantRole)] = {
    use DeadlineSource as S;
    use InstantRole::{Basis, ClockOrigin, Indexed, KeptBound, Reading, Record};
    &[
        (
            "runtime.rs",
            "QueueDroppedJournal",
            "pending",
            Indexed(S::QueueDropped),
        ),
        (
            "runtime.rs",
            "CloseFacts",
            "decided",
            Basis(S::PeerDeadlines),
        ),
        (
            "runtime.rs",
            "PeerCold",
            "capacity_wait",
            Basis(S::PeerDeadlines),
        ),
        (
            "runtime.rs",
            "DeferredPublish",
            "since",
            Basis(S::PeerDeadlines),
        ),
        (
            "runtime.rs",
            "PendingWillConnect",
            "retry_at",
            Indexed(S::WillBarrier),
        ),
        (
            "runtime.rs",
            "Runtime",
            "message_expiry_scan",
            Basis(S::MessageExpiry),
        ),
        ("runtime.rs", "Runtime", "pass_now", Record),
        ("runtime.rs", "Runtime", "last_message_clock_sync", Record),
        ("runtime.rs", "Runtime", "clock_checkpoint", Record),
        (
            "runtime.rs",
            "Runtime",
            "last_clock_checkpoint",
            Basis(S::SessionExpiry),
        ),
        (
            "runtime.rs",
            "Runtime",
            "credit_progress",
            Basis(S::PeerDeadlines),
        ),
        // The rescan and the barriers of the test hooks, judged under the
        // 1 ms tick of their directory.
        ("runtime.rs", "Runtime", "last_work_scan", Basis(S::Tick)),
        ("runtime.rs", "Runtime", "deferred_ack", Basis(S::Tick)),
        (
            "runtime.rs",
            "Runtime",
            "deferred_outgoing_written",
            Basis(S::Tick),
        ),
        ("runtime.rs", "HeldEmission", "since", Basis(S::Tick)),
        (
            "runtime.rs",
            "Runtime",
            "last_will_scan",
            Basis(S::WillDiscovery),
        ),
        (
            "runtime.rs",
            "Runtime",
            "last_maintenance_flush",
            Basis(S::Maintenance),
        ),
        ("runtime.rs", "Runtime", "started", ClockOrigin),
        (
            "peer_deadlines.rs",
            "Settled",
            "at",
            Indexed(S::PeerDeadlines),
        ),
        (
            "peer_deadlines.rs",
            "Settled",
            "head",
            Indexed(S::PeerDeadlines),
        ),
        (
            "peer_deadlines.rs",
            "PeerDeadlines",
            "heap",
            Indexed(S::PeerDeadlines),
        ),
        (
            "peer_deadlines.rs",
            "PeerDeadlines",
            "scratch",
            Indexed(S::PeerDeadlines),
        ),
        ("timers.rs", "Timers", "map", Indexed(S::CoreTimers)),
        ("timers.rs", "Timers", "earliest", Indexed(S::CoreTimers)),
        ("wait_bound.rs", "WaitBound", "at", KeptBound),
        ("wait_bound.rs", "WaitBound", "fresh_sweep", KeptBound),
        // The bound of a pass's wait.
        ("runtime.rs", "PassEnd::WaitUntil", "0", Record),
        // The registry's own slot, and the wait's readings.
        ("wait_bound.rs", "OwedInstant", "0", Record),
        (
            "wait_bound.rs",
            "HotBound",
            "core_timers",
            Reading(S::CoreTimers),
        ),
        (
            "wait_bound.rs",
            "HotBound",
            "peer_deadlines",
            Reading(S::PeerDeadlines),
        ),
        (
            "wait_bound.rs",
            "HotBound",
            "counters_summary",
            Reading(S::CountersSummary),
        ),
        (
            "wait_bound.rs",
            "HotBound",
            "queue_dropped",
            Reading(S::QueueDropped),
        ),
        (
            "wait_bound.rs",
            "HotBound",
            "session_expiry",
            Reading(S::SessionExpiry),
        ),
        ("wait_bound.rs", "HotBound", "tick", Reading(S::Tick)),
        (
            "wait_bound.rs",
            "HotScalars",
            "kept",
            Reading(S::WillBarrier),
        ),
        (
            "wait_bound.rs",
            "HotScalars",
            "maintenance",
            Reading(S::Maintenance),
        ),
        (
            "wait_bound.rs",
            "HotScalars",
            "sweep",
            Reading(S::MessageExpiry),
        ),
        (
            "wait_bound.rs",
            "HotScalars",
            "will_discovery",
            Reading(S::WillDiscovery),
        ),
        (
            "wait_bound.rs",
            "HotScalars",
            "direct_snapshot",
            Reading(S::DirectSnapshot),
        ),
        (
            "wait_bound.rs",
            "HotScalars",
            "parked_page",
            Reading(S::ParkedPage),
        ),
        (
            "wait_bound.rs",
            "HotScalars",
            "policy_reload",
            Reading(S::PolicyReload),
        ),
        // The oracle's replay of the wait's readings, and the deferrals it
        // checks (tests).
        ("wait_bound.rs", "type", "LiveReads", Record),
        ("wait_bound.rs", "Deferral::Owed", "1", Record),
        ("wait_bound.rs", "Deferral::Owed", "2", Record),
        ("wait_bound.rs", "Deferral::Peer", "2", Record),
    ]
};

/// A defect a test plants in the wait's bound, to show that the oracle
/// catches it.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Planted {
    None,
    /// The source is read as it was at the first wait after the plant: a
    /// write that brought it forward is missed.
    Stale(DeadlineSource),
    /// The source is left out of the wait: it never bounds it.
    Missing(DeadlineSource),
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

/// The wait's reading of `source`, `live` (tests: or its reading at the
/// first wait after the plant when a stale reading of it is planted).
#[inline(always)]
fn read_source(source: DeadlineSource, live: Option<Instant>) -> Option<Instant> {
    #[cfg(not(test))]
    let _ = source;
    #[cfg(test)]
    {
        let planted = PLANTED.with(std::cell::Cell::get);
        if planted == Planted::None {
            STALE.with(|stale| stale.set(None));
        }
        if planted == Planted::Missing(source) {
            return None;
        }
        if planted == Planted::Stale(source) {
            return STALE.with(|stale| {
                let read = stale.get().unwrap_or(live);
                stale.set(Some(read));
                read
            });
        }
    }
    live
}

/// The readings a wait's bound is the earliest of, one field each: the
/// wait (`Runtime::wait_bound`) fills every field, and each source maps to
/// the field that carries it (`HotBound::of`), both without a wildcard.
#[derive(Clone, Copy, Debug)]
pub(super) struct HotBound {
    core_timers: Option<Instant>,
    peer_deadlines: Option<Instant>,
    counters_summary: Option<Instant>,
    queue_dropped: Option<Instant>,
    session_expiry: Option<Instant>,
    tick: Option<Instant>,
    scalars: HotScalars,
}

/// The scalar obligations' readings (`Runtime::scalar_reads`).
#[derive(Clone, Copy, Debug)]
pub(super) struct HotScalars {
    /// The kept part: the Will barriers, and the message-expiry sweep's
    /// instant that does not depend on whether an empty sweep is skipped.
    kept: Option<Instant>,
    maintenance: Option<Instant>,
    /// A fresh message-expiry sweep, unless an empty one is skipped.
    sweep: Option<Instant>,
    will_discovery: Option<Instant>,
    direct_snapshot: Option<Instant>,
    parked_page: Option<Instant>,
    policy_reload: Option<Instant>,
}

impl HotScalars {
    #[inline(always)]
    fn earliest(self) -> Option<Instant> {
        let Self {
            kept,
            maintenance,
            sweep,
            will_discovery,
            direct_snapshot,
            parked_page,
            policy_reload,
        } = self;
        earliest(
            earliest(earliest(kept, maintenance), sweep),
            earliest(
                earliest(will_discovery, direct_snapshot),
                earliest(parked_page, policy_reload),
            ),
        )
    }
}

impl HotBound {
    #[inline(always)]
    fn earliest(self) -> Option<Instant> {
        let Self {
            core_timers,
            peer_deadlines,
            counters_summary,
            queue_dropped,
            session_expiry,
            tick,
            scalars,
        } = self;
        earliest(
            earliest(
                earliest(
                    earliest(core_timers, peer_deadlines),
                    earliest(counters_summary, queue_dropped),
                ),
                earliest(session_expiry, scalars.earliest()),
            ),
            tick,
        )
    }

    /// The reading of the wait that carries `source`: the kept part
    /// carries the Will barriers and part of the sweep.
    #[cfg(any(test, feature = "test-hooks"))]
    fn of(&self, source: DeadlineSource) -> Option<Instant> {
        let scalars = &self.scalars;
        match source {
            DeadlineSource::CoreTimers => self.core_timers,
            DeadlineSource::PeerDeadlines => self.peer_deadlines,
            DeadlineSource::CountersSummary => self.counters_summary,
            DeadlineSource::QueueDropped => self.queue_dropped,
            DeadlineSource::SessionExpiry => self.session_expiry,
            DeadlineSource::Tick => self.tick,
            DeadlineSource::Maintenance => scalars.maintenance,
            DeadlineSource::WillDiscovery => scalars.will_discovery,
            DeadlineSource::WillBarrier => scalars.kept,
            DeadlineSource::DirectSnapshot => scalars.direct_snapshot,
            DeadlineSource::MessageExpiry => earliest(scalars.kept, scalars.sweep),
            DeadlineSource::ParkedPage => scalars.parked_page,
            DeadlineSource::PolicyReload => scalars.policy_reload,
        }
    }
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
    /// the earliest instant of every source (`DeadlineSource`), each read
    /// into its own field.
    #[inline]
    pub(super) fn wait_bound(&self, now: Instant) -> Option<Instant> {
        let scalars = self.scalar_reads(now);
        let sessions = self.session_wait_until(now);
        let tick = self.tick_bound(now);
        #[cfg(any(test, feature = "test-hooks"))]
        LIVE_READS.with(|reads| reads.set(Some((sessions, tick))));
        let hot = HotBound {
            core_timers: read_source(DeadlineSource::CoreTimers, self.timers_due(now)),
            peer_deadlines: read_source(
                DeadlineSource::PeerDeadlines,
                self.peer_deadlines.earliest(),
            ),
            counters_summary: read_source(DeadlineSource::CountersSummary, self.counters_due.get()),
            queue_dropped: read_source(DeadlineSource::QueueDropped, self.queue_dropped.due.get()),
            session_expiry: read_source(DeadlineSource::SessionExpiry, sessions),
            tick: read_source(DeadlineSource::Tick, tick),
            scalars,
        };
        let bound = hot.earliest();
        #[cfg(any(test, feature = "test-hooks"))]
        self.check_wait_bound(now, bound, &hot);
        bound
    }

    /// The instant `source` owes after a pass at `now`, read again from
    /// the state its step reads (the oracles and the wake census): the
    /// core timers by a scan of their map, the dropped-copies counts from
    /// their table, a scalar obligation from its inputs (with a defect a
    /// test planted in it).
    #[cfg(any(test, feature = "test-hooks"))]
    pub(super) fn deadline_of(&self, source: DeadlineSource, now: Instant) -> Option<Instant> {
        #[cfg(test)]
        if let Some(planted) = self.planted_scalar(source) {
            return planted;
        }
        match source {
            DeadlineSource::CoreTimers => self
                .timers
                .values()
                .min()
                .and_then(|earliest| self.timers_due_from(*earliest, now)),
            DeadlineSource::PeerDeadlines => self.peer_deadlines.earliest(),
            DeadlineSource::CountersSummary => self.counters_due.get(),
            DeadlineSource::QueueDropped => self.queue_dropped.due_recomputed(),
            DeadlineSource::SessionExpiry => self.session_wait_until(now),
            DeadlineSource::Tick => self.tick_bound(now),
            DeadlineSource::Maintenance => self.maintenance_due(now),
            DeadlineSource::WillDiscovery => self.will_discovery_due(now),
            DeadlineSource::WillBarrier => self.will_barrier_due(now),
            DeadlineSource::DirectSnapshot => self.writer.next_snapshot_due(),
            DeadlineSource::MessageExpiry => self.message_expiry_due(now),
            // `take_up_expired_parked_pages`, at the start of a drain.
            DeadlineSource::ParkedPage => self.parked_page_due.get(),
            // `reload_progress`, which sends the deferred page again.
            DeadlineSource::PolicyReload => self.reload_due(),
        }
    }

    /// The oracle of the bound, at every wait of a test build and with the
    /// `test-hooks` feature: the bound computed again from every source
    /// (`deadline_of`), with the sessions, the tick and the store's
    /// expiring flag as the wait read them, is the same instant (an
    /// instant at or before `now` counts as `now`, `None` as never).
    /// Later, a deadline would be slept past (a missed write of a source);
    /// earlier, a pass would find nothing due. The scalar obligations'
    /// part the wait read is also compared on its own with the same part
    /// computed again, and each source's reading with the instant it owes
    /// (no later): an earlier source (the tick, a core timer) would hide
    /// it from the whole bound.
    #[cfg(any(test, feature = "test-hooks"))]
    fn check_wait_bound(&self, now: Instant, bound: Option<Instant>, hot: &HotBound) {
        let store = super::scalar_deadlines::store_read();
        let (sessions, tick) = LIVE_READS
            .with(std::cell::Cell::take)
            .unwrap_or_else(|| (self.session_wait_until(now), self.tick_bound(now)));
        let owed = {
            let _replay = store.map(super::scalar_deadlines::ReplayStoreSkips::of);
            DeadlineSource::ALL.map(|source| match source {
                DeadlineSource::SessionExpiry => sessions,
                DeadlineSource::Tick => tick,
                source => self.deadline_of(source, now),
            })
        };
        // The scalar oracle after the wait judges it on the same reading.
        if let Some(store) = store {
            super::scalar_deadlines::ReplayStoreSkips::record(store);
        }
        let exact = owed.into_iter().fold(None, earliest);
        let scalar = DeadlineSource::ALL
            .into_iter()
            .zip(owed)
            .filter(|(source, _)| source.scalar())
            .fold(None, |scalar, (_, at)| earliest(scalar, at));
        let at = |instant: Option<Instant>| instant.map(|instant| instant.max(now));
        let from_now = |instant: Option<Instant>| {
            instant.map(|instant| instant.saturating_duration_since(now))
        };
        let late = |read: Option<Instant>, owed: Option<Instant>| match (at(read), at(owed)) {
            (_, None) => false,
            (None, Some(_)) => true,
            (Some(read), Some(owed)) => read > owed,
        };
        assert!(
            !late(bound, exact),
            "the stored wait bound is late: it ends in {:?}, the sources give {:?} ({:?}); kept {:?}",
            from_now(bound),
            from_now(exact),
            DeadlineSource::ALL
                .into_iter()
                .zip(owed)
                .filter_map(|(source, at)| at.map(|at| (source, at.saturating_duration_since(now))))
                .collect::<Vec<_>>(),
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
            at(hot.scalars.earliest()) == at(scalar),
            "the stored scalar bound ends in {:?}, the obligations give {:?}; kept {:?}",
            from_now(hot.scalars.earliest()),
            from_now(scalar),
            self.wait_bound.get(),
        );
        for (source, owed) in DeadlineSource::ALL.into_iter().zip(owed) {
            assert!(
                !late(hot.of(source), owed),
                "the wait reads {source:?} in {:?}, and it owes an instant in {:?}",
                from_now(hot.of(source)),
                from_now(owed),
            );
        }
        self.check_deferrals(now);
    }

    /// The dual of the bound's oracle, at the same waits: no zero-time
    /// spin. Every obligation a step of the pass at `now` deferred or
    /// re-armed is armed strictly later than `now`, so that the wait does
    /// not end at once on the obligation the pass has just put off. A
    /// connection's deadline deferred for its transport to read is read as
    /// the index arms it (`Peer::keep_alive_at`, `Peer::connect_at`).
    /// Deferrals judged before `now` were made by an earlier pass.
    #[cfg(any(test, feature = "test-hooks"))]
    fn check_deferrals(&self, now: Instant) {
        let deferrals = DEFERRALS.with(std::cell::RefCell::take);
        for deferral in deferrals {
            let (what, judged, armed) = match deferral {
                Deferral::Owed(source, judged, at) => (format!("{source:?}"), judged, Some(at)),
                Deferral::Peer(generation, kind, judged) => {
                    let Some(peer) = self.peers.get(&generation) else {
                        continue;
                    };
                    let armed = match kind {
                        super::peer_deadlines::PeerDeadline::KeepAlive => peer
                            .keep_alive_at(peer.last_heard_or_packet(self.started), self.started),
                        _ => peer.connect_at(self.started, self.limits.settings.bounds.connect),
                    };
                    (format!("{kind:?} of {generation:?}"), judged, armed)
                }
            };
            if judged < now {
                continue;
            }
            assert!(
                armed.is_none_or(|armed| armed > now),
                "the pass at {now:?} deferred {what} to {:?}, not past it: the coordinator would wait zero for it",
                armed.map(|armed| armed.saturating_duration_since(now)),
            );
        }
    }

    /// The scalar obligations' part of the bound, as the wait folds it
    /// (`HotScalars::earliest`), for the tests that read it alone.
    #[cfg(test)]
    pub(super) fn scalar_bound(&self, now: Instant) -> Option<Instant> {
        self.scalar_reads(now).earliest()
    }

    /// The scalar obligations' readings: the kept part, computed again
    /// when an input changed, when one of its instants is due, or while a
    /// Will barrier is owed; and the instants read at each wait, the
    /// receipt maintenance owed among them.
    #[inline]
    fn scalar_reads(&self, now: Instant) -> HotScalars {
        #[cfg(any(test, feature = "test-hooks"))]
        super::scalar_deadlines::forget_store_read();
        // A defect planted in an obligation's instant (tests) is the
        // wait's.
        #[cfg(test)]
        if super::scalar_deadlines::PLANTED.with(std::cell::Cell::get)
            != super::scalar_deadlines::Planted::None
        {
            return HotScalars {
                kept: self.deadline_of(DeadlineSource::WillBarrier, now),
                maintenance: self.deadline_of(DeadlineSource::Maintenance, now),
                sweep: self.deadline_of(DeadlineSource::MessageExpiry, now),
                will_discovery: self.deadline_of(DeadlineSource::WillDiscovery, now),
                direct_snapshot: self.deadline_of(DeadlineSource::DirectSnapshot, now),
                parked_page: self.deadline_of(DeadlineSource::ParkedPage, now),
                policy_reload: self.deadline_of(DeadlineSource::PolicyReload, now),
            };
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
        HotScalars {
            kept: read_source(DeadlineSource::WillBarrier, stored.at),
            maintenance: read_source(DeadlineSource::Maintenance, maintenance),
            sweep: read_source(
                DeadlineSource::MessageExpiry,
                stored.fresh_sweep.filter(|_| !self.empty_sweep_skipped()),
            ),
            will_discovery: read_source(
                DeadlineSource::WillDiscovery,
                self.will_discovery_due(now),
            ),
            direct_snapshot: read_source(
                DeadlineSource::DirectSnapshot,
                self.writer.next_snapshot_due(),
            ),
            parked_page: read_source(DeadlineSource::ParkedPage, self.parked_page_due.get()),
            policy_reload: read_source(DeadlineSource::PolicyReload, self.reload_due()),
        }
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

    /// The sources whose instant is `until` after a pass at `now`, by name
    /// (tests: the wake census, and the deadlines tied at a wait's bound).
    #[cfg(test)]
    pub(super) fn wait_sources(&self, now: Instant, until: Instant) -> Vec<&'static str> {
        DeadlineSource::ALL
            .into_iter()
            .filter(|source| self.deadline_of(*source, now) == Some(until))
            .map(DeadlineSource::name)
            .collect()
    }

    /// Which source of `wait_bound` sets `until` (tests: the wake census).
    #[cfg(test)]
    pub(super) fn wait_source(&self, now: Instant, until: Instant) -> &'static str {
        DeadlineSource::ALL
            .into_iter()
            .find(|source| self.deadline_of(*source, now) == Some(until))
            .map_or("other", DeadlineSource::name)
    }

    /// One of the inputs of the kept part of the bound changed: the next
    /// wait computes it again.
    #[inline]
    pub(super) fn scalars_moved(&self) {
        self.wait_bound.set(WaitBound::default());
    }
}
