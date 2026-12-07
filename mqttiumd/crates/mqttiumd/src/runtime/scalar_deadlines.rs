//! The coordinator's obligations that hold at most one instant each, the
//! scalar ones: receipt maintenance, the Will discovery, the retries of
//! the Will barriers, the snapshot of a direct volatile store, the
//! message-expiry sweep and the expiry of a parked page's row. Each instant is computed from the fields the
//! step that acts on it reads, so the wait after a pass ends when that
//! step would act (`Runtime::wait_until`), and no tick has to find it.
//!
//! An obligation that is due but whose submission a full lane refused
//! counts no instant: it waits for a place, which the lane signals to the
//! coordinator's `Wake` (the writer's control lane after a refusal, or
//! the core's own control lane, whose inputs are then untried and make
//! another pass at once). It keeps its identity (the request, the page
//! cursor, the pending barrier) and is offered again by the next pass.
//!
//! A test build checks every wait against an independent reading of the
//! same state (`Runtime::check_scalar_deadlines`), the oracle of these
//! instants: no finite instant may be missing, and no wait may be zero
//! while nothing is due.
//!
//! A wait does not compute every instant again: the obligations whose
//! inputs only the coordinator's own fields hold keep their earliest
//! instant (`StoredScalars`), which a change of one of those inputs
//! discards (`Runtime::scalars_moved`). The others are read at each wait:
//! the Will discovery (the owner's Will inventory), the direct store's
//! snapshot (its dirty flag), the parked page's expiry (a field already),
//! and whether an empty sweep is skipped (the owner's and the store's
//! expiring messages). Receipt maintenance and the Will barriers are kept
//! only while none is owed: an owed one also reads the control lane, the
//! owner's receipt window or the connections, and is computed again. A
//! test build (and the `test-hooks` feature) computes the bound again
//! the old way at every wait and requires the same instant
//! (`Runtime::check_scalar_bound`).
use super::{IDLE_TICK, Input, Runtime};
use std::time::{Duration, Instant};

/// How long after the last Will inventory read the next may be asked.
pub(super) const WILL_DISCOVERY_THROTTLE: Duration = Duration::from_millis(100);
/// How long after the last message-expiry sweep the next is asked.
pub(super) const MESSAGE_EXPIRY_SWEEP: Duration = Duration::from_millis(100);

/// A scalar obligation of the coordinator.
#[cfg(any(test, feature = "test-hooks"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Scalar {
    Maintenance,
    WillDiscovery,
    WillBarrier,
    DirectSnapshot,
    MessageExpiry,
    ParkedPage,
}

#[cfg(any(test, feature = "test-hooks"))]
impl Scalar {
    pub(crate) const ALL: [Self; 6] = [
        Self::Maintenance,
        Self::WillDiscovery,
        Self::WillBarrier,
        Self::DirectSnapshot,
        Self::MessageExpiry,
        Self::ParkedPage,
    ];
}

/// A defect a test plants in the instants of one obligation, to show that
/// the oracle catches it.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Planted {
    None,
    /// The obligation never bounds a wait.
    Missing(Scalar),
    /// The obligation's instant ignores whether it is owed at all.
    Unguarded(Scalar),
}

#[cfg(test)]
thread_local! {
    pub(crate) static PLANTED: std::cell::Cell<Planted> =
        const { std::cell::Cell::new(Planted::None) };
}

#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    /// Whether the writer's store held nothing that can expire, as the
    /// last computation of the wait read it: the threaded writer's mirror
    /// changes under the coordinator, and the oracle judges the wait on
    /// the value the wait read.
    static STORE_SKIPS_READ: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
    /// The value the oracle replays in place of a reading of the store.
    static STORE_SKIPS_REPLAYED: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
}

/// Replays one reading of the store in place of new ones until dropped
/// (tests).
#[cfg(any(test, feature = "test-hooks"))]
struct ReplayStoreSkips;

#[cfg(any(test, feature = "test-hooks"))]
impl ReplayStoreSkips {
    fn of(skips: bool) -> Self {
        STORE_SKIPS_REPLAYED.with(|replayed| replayed.set(Some(skips)));
        Self
    }
}

#[cfg(any(test, feature = "test-hooks"))]
impl Drop for ReplayStoreSkips {
    fn drop(&mut self) {
        STORE_SKIPS_REPLAYED.with(|replayed| replayed.set(None));
    }
}

/// The earliest instant of the scalar obligations whose inputs only the
/// coordinator's fields hold, as last computed (`Runtime::scalar_due`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct StoredScalars {
    /// The earliest of the receipt maintenance (none, as none is owed
    /// while it is kept), the Will barriers (none, likewise) and the
    /// message-expiry sweep when its instant does not depend on whether
    /// an empty sweep is skipped.
    at: Option<Instant>,
    /// The instant of a fresh sweep, which a skipped empty sweep (read
    /// at each wait) withholds.
    fresh_sweep: Option<Instant>,
}

impl Runtime<'_> {
    /// The earliest instant at which a pass acts on one of the scalar
    /// obligations, if any is owed and not blocked.
    pub(super) fn scalar_due(&self, now: Instant) -> Option<Instant> {
        #[cfg(any(test, feature = "test-hooks"))]
        STORE_SKIPS_READ.with(|read| read.set(None));
        let due = self.scalar_due_stored(now);
        #[cfg(any(test, feature = "test-hooks"))]
        self.check_scalar_bound(now, due);
        due
    }

    /// One of the inputs of the stored scalar instants changed: the next
    /// wait computes them again.
    #[inline]
    pub(super) fn scalars_moved(&self) {
        self.scalar_bound.set(None);
    }

    /// `scalar_due` from the stored instants, computed again when an input
    /// changed, when one is due, or while maintenance or a Will barrier is
    /// owed (whose inputs are not only the coordinator's fields).
    #[inline]
    fn scalar_due_stored(&self, now: Instant) -> Option<Instant> {
        #[cfg(test)]
        if PLANTED.with(std::cell::Cell::get) != Planted::None {
            return self.scalar_due_recomputed(now);
        }
        let kept = !self.maintenance_needed && self.will_connects.is_empty();
        let stored = match self.scalar_bound.get() {
            Some(stored)
                if kept
                    && stored.at.is_none_or(|at| at > now)
                    && stored.fresh_sweep.is_none_or(|at| at > now) =>
            {
                stored
            }
            _ => {
                let (sweep, fresh_sweep) = self.message_expiry_parts(now);
                let stored = StoredScalars {
                    at: [self.maintenance_due(now), self.will_barrier_due(now), sweep]
                        .into_iter()
                        .flatten()
                        .min(),
                    fresh_sweep,
                };
                self.scalar_bound.set(kept.then_some(stored));
                stored
            }
        };
        let sweep = stored.fresh_sweep.filter(|_| !self.empty_sweep_skipped());
        [
            stored.at,
            sweep,
            self.will_discovery_due(),
            self.writer.next_snapshot_due(),
            self.parked_page_due,
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// `scalar_due` computed from every obligation (the oracle of the
    /// stored instants, and the planted defects of the tests).
    #[cfg(any(test, feature = "test-hooks"))]
    fn scalar_due_recomputed(&self, now: Instant) -> Option<Instant> {
        Scalar::ALL
            .into_iter()
            .filter_map(|kind| self.scalar_due_of(kind, now))
            .min()
    }

    /// The oracle of the stored instants, at every wait of a test build:
    /// the bound computed again from every obligation, reading the store
    /// as the wait read it, is the same instant (an instant at or before
    /// `now` counts as `now`). A stored instant later than it would delay
    /// an obligation; an earlier one would make a spurious pass.
    #[cfg(any(test, feature = "test-hooks"))]
    fn check_scalar_bound(&self, now: Instant, due: Option<Instant>) {
        let read = STORE_SKIPS_READ.with(std::cell::Cell::get);
        let recomputed = {
            let _replay = read.map(ReplayStoreSkips::of);
            self.scalar_due_recomputed(now)
        };
        STORE_SKIPS_READ.with(|cell| cell.set(read.or(cell.get())));
        assert!(
            due.map(|at| at.max(now)) == recomputed.map(|at| at.max(now)),
            "the stored scalar bound is {:?} from now and the obligations give {:?}: stored {:?}",
            due.map(|at| at.saturating_duration_since(now)),
            recomputed.map(|at| at.saturating_duration_since(now)),
            self.scalar_bound.get(),
        );
    }

    /// The scalar obligation whose instant is `until` (tests: the wake
    /// census).
    #[cfg(test)]
    pub(super) fn scalar_source(&self, now: Instant, until: Instant) -> &'static str {
        self.scalar_sources(now, until)
            .first()
            .copied()
            .unwrap_or("scalar")
    }

    /// Every scalar obligation whose instant is `until`, by the names of
    /// `scalar_source` (tests: the deadlines tied at a wait's bound).
    #[cfg(test)]
    pub(super) fn scalar_sources(&self, now: Instant, until: Instant) -> Vec<&'static str> {
        Scalar::ALL
            .into_iter()
            .filter(|kind| self.scalar_due_of(*kind, now) == Some(until))
            .map(|kind| match kind {
                Scalar::Maintenance => "maintenance",
                Scalar::WillDiscovery => "will-discovery",
                Scalar::WillBarrier => "will-barrier",
                Scalar::DirectSnapshot => "direct-snapshot",
                Scalar::MessageExpiry => "message-expiry",
                Scalar::ParkedPage => "parked-page",
            })
            .collect()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    fn scalar_due_of(&self, kind: Scalar, now: Instant) -> Option<Instant> {
        #[cfg(test)]
        match PLANTED.with(std::cell::Cell::get) {
            Planted::Missing(planted) if planted == kind => return None,
            Planted::Unguarded(planted) if planted == kind => return self.unguarded(kind),
            _ => {}
        }
        match kind {
            Scalar::Maintenance => self.maintenance_due(now),
            Scalar::WillDiscovery => self.will_discovery_due(),
            Scalar::WillBarrier => self.will_barrier_due(now),
            Scalar::DirectSnapshot => self.writer.next_snapshot_due(),
            Scalar::MessageExpiry => self.message_expiry_due(now),
            // `take_up_expired_parked_pages`, at the start of a drain.
            Scalar::ParkedPage => self.parked_page_due,
        }
    }

    /// The instant `kind` would have if it were always owed (tests).
    #[cfg(test)]
    fn unguarded(&self, kind: Scalar) -> Option<Instant> {
        match kind {
            Scalar::Maintenance => self.last_maintenance_flush.checked_add(IDLE_TICK),
            Scalar::WillDiscovery => self.last_will_scan.checked_add(WILL_DISCOVERY_THROTTLE),
            Scalar::WillBarrier => self
                .will_connects
                .values()
                .map(|pending| pending.retry_at)
                .min(),
            Scalar::DirectSnapshot => self
                .writer
                .snapshot_state()
                .and_then(|(last, interval, _)| last.checked_add(interval)),
            Scalar::MessageExpiry => self.message_expiry_scan.checked_add(MESSAGE_EXPIRY_SWEEP),
            Scalar::ParkedPage => self.parked_page_due.or(Some(self.last_message_clock_sync)),
        }
    }

    /// When `schedule_maintenance` queues the receipt maintenance owed:
    /// at once when it is urgent (receipts refused for their window, a
    /// full collection span, or a build that does not throttle it), else
    /// one tick after the last flush. Nothing while none is owed, while
    /// one is queued, or while the control lane has no room (its untried
    /// inputs make another pass at once).
    pub(super) fn maintenance_due(&self, now: Instant) -> Option<Instant> {
        if !self.maintenance_needed
            || self.control_room() == 0
            || self
                .control_inputs
                .iter()
                .any(|input| matches!(input, Input::MaintainReceipts))
        {
            return None;
        }
        let urgent = !super::throttles_maintenance()
            || self.receipt_pressure_blocked
            || self.owner.receipt_status().is_some_and(|(_, span, _)| {
                span >= usize::from(mqttiumd_contract::receipts::MAX_COLLECTION_ROWS)
            });
        if urgent {
            Some(now)
        } else {
            self.last_maintenance_flush.checked_add(IDLE_TICK)
        }
    }

    /// When `discover_work_at` queues the Will inventory read owed: its
    /// throttle after the last. Nothing while none can start (none owed,
    /// or the owner would discard it: `will_discovery_startable`), while
    /// one is queued, or while the control lane has no room.
    fn will_discovery_due(&self) -> Option<Instant> {
        if !self.will_discovery_startable()
            || self.control_room() == 0
            || self
                .control_inputs
                .iter()
                .chain(self.inputs.all())
                .any(|input| matches!(input, Input::DiscoverWills))
        {
            return None;
        }
        self.last_will_scan.checked_add(WILL_DISCOVERY_THROTTLE)
    }

    /// When `pump_will_connects` sends a barrier: the earliest retry of a
    /// barrier not sent whose incumbent connection is gone. A barrier due
    /// at `now` that the writer's control lane refused waits for a place.
    fn will_barrier_due(&self, now: Instant) -> Option<Instant> {
        self.will_connects
            .values()
            .filter(|pending| {
                !pending.awaiting
                    && pending
                        .previous
                        .is_none_or(|old| !self.peers.contains_key(&old))
                    && !(self.will_barrier_blocked && pending.retry_at <= now)
            })
            .map(|pending| pending.retry_at)
            .min()
    }

    /// When `expire_messages_at` submits a sweep: at once for a retry of
    /// a page whose answer was unknown or for the next page of a sweep,
    /// else the sweep interval after the last, unless nothing can expire
    /// and the build skips an empty sweep. Nothing while a request is in
    /// flight or its answer waits as an input, and nothing while the
    /// writer's control lane refused the submission.
    #[cfg(any(test, feature = "test-hooks"))]
    fn message_expiry_due(&self, now: Instant) -> Option<Instant> {
        if self.message_expiry_blocked {
            return None;
        }
        if self.message_expiry_request.is_some() {
            return self.message_expiry_retry.then_some(now);
        }
        if self.message_expiry_input.is_some() {
            return None;
        }
        if self.message_expiry_after.is_some() {
            return Some(now);
        }
        if self.empty_sweep_skipped() {
            return None;
        }
        self.message_expiry_scan.checked_add(MESSAGE_EXPIRY_SWEEP)
    }

    /// `message_expiry_due` in two parts: the instant that only the
    /// coordinator's fields set, and the instant of a fresh sweep, owed
    /// unless an empty sweep is skipped (`empty_sweep_skipped`, which
    /// also reads the owner and the store).
    fn message_expiry_parts(&self, now: Instant) -> (Option<Instant>, Option<Instant>) {
        if self.message_expiry_blocked {
            return (None, None);
        }
        if self.message_expiry_request.is_some() {
            return (self.message_expiry_retry.then_some(now), None);
        }
        if self.message_expiry_input.is_some() {
            return (None, None);
        }
        if self.message_expiry_after.is_some() {
            return (Some(now), None);
        }
        (
            None,
            self.message_expiry_scan.checked_add(MESSAGE_EXPIRY_SWEEP),
        )
    }

    /// Whether the next fresh sweep would be skipped: the build skips an
    /// empty one, the last observation of the message clock is in the
    /// anchor's domain, and neither the owner nor the store holds
    /// anything that can expire.
    fn empty_sweep_skipped(&self) -> bool {
        super::skips_empty_message_expiry_sweeps()
            && self
                .message_expiry_observation
                .is_some_and(|observed| observed.domain == self.clock_anchor.reading.domain)
            && !self.owner.has_expiring_messages()
            && self.store_skips_empty_sweep()
    }

    /// Whether the writer's store holds nothing that can expire. A test
    /// build keeps the value read for its oracle (`STORE_SKIPS_READ`).
    fn store_skips_empty_sweep(&self) -> bool {
        #[cfg(any(test, feature = "test-hooks"))]
        if let Some(replayed) = STORE_SKIPS_REPLAYED.with(std::cell::Cell::get) {
            return replayed;
        }
        let skips = self.writer.skip_empty_message_expiry_sweep();
        #[cfg(any(test, feature = "test-hooks"))]
        STORE_SKIPS_READ.with(|read| read.set(Some(skips)));
        skips
    }
}

/// The oracle of the scalar instants (tests).
#[cfg(test)]
impl Runtime<'_> {
    /// At a point where the coordinator is about to wait after a pass at
    /// `now` until `until`: reads the state each scalar obligation's step
    /// reads, as those steps read it, and finds the instant each owes.
    /// The wait must end no later than each finite instant owed (none
    /// missing), and may end at or before `now` only when something is
    /// due (a genuinely idle broker does not wait zero). Each obligation
    /// the wait counts has the instant found for it, and none other: an
    /// instant left out stays caught when an earlier one ends the wait.
    /// The store's expiry state is the one value the wait read. The
    /// blocked flags of the Will barriers and of the sweep are taken as
    /// read: the separate space witnesses establish that a refusal
    /// registers the wake that ends the wait.
    pub(super) fn check_scalar_deadlines(&self, now: Instant, until: Option<Instant>) {
        let store_skips = STORE_SKIPS_READ
            .with(std::cell::Cell::take)
            .unwrap_or_else(|| self.writer.skip_empty_message_expiry_sweep());
        let owed = self.owed_scalars(now, store_skips);
        for (kind, at) in &owed {
            assert!(
                until.is_some_and(|until| until <= (*at).max(now)),
                "the coordinator owes {kind:?} in {:?} and waits until {:?}",
                at.saturating_duration_since(now),
                until.map(|until| until.saturating_duration_since(now)),
            );
        }
        if until.is_some_and(|until| until <= now) {
            let due = owed.iter().any(|(_, at)| *at <= now)
                || self.timers.values().any(|at| *at <= now)
                || self.peer_deadlines.earliest().is_some_and(|at| at <= now)
                || self.session_wait_until(now).is_some_and(|at| at <= now)
                || self.counters_due.is_some_and(|at| at <= now);
            assert!(
                due,
                "nothing is due, yet the coordinator would wait zero: {:?}",
                self.scalar_states(now, store_skips)
            );
        }
        let _replay = ReplayStoreSkips::of(store_skips);
        for kind in Scalar::ALL {
            let found = owed
                .iter()
                .filter(|(owed, _)| *owed == kind)
                .map(|(_, at)| (*at).max(now))
                .min();
            let counted = self.scalar_due_of(kind, now).map(|at| at.max(now));
            assert!(
                counted == found,
                "the coordinator owes {kind:?} in {:?} and its wait counts it in {:?}: {}",
                found.map(|at| at.saturating_duration_since(now)),
                counted.map(|at| at.saturating_duration_since(now)),
                self.scalar_states(now, store_skips)
            );
        }
    }

    /// Each scalar obligation owed, with its instant.
    fn owed_scalars(&self, now: Instant, store_skips: bool) -> Vec<(Scalar, Instant)> {
        let mut owed = Vec::new();
        // The untried control inputs that take control room: an answer of
        // the store holds the room its permit reserved.
        let control_taken = self
            .control_inputs
            .iter()
            .take(self.control_inputs.untried())
            .filter(|input| {
                !matches!(
                    input,
                    Input::StoreResult { .. } | Input::ReceiptsCollected { .. }
                )
            })
            .count();
        // Receipt maintenance: `schedule_maintenance`.
        let maintenance_queued = self
            .control_inputs
            .iter()
            .any(|input| matches!(input, Input::MaintainReceipts));
        if self.maintenance_needed
            && !maintenance_queued
            && crate::writer::CONTROL_QUEUE > control_taken
        {
            let span = self.owner.receipt_status().map_or(0, |(_, span, _)| span);
            let urgent = !super::throttles_maintenance()
                || self.receipt_pressure_blocked
                || span >= usize::from(mqttiumd_contract::receipts::MAX_COLLECTION_ROWS);
            owed.push((
                Scalar::Maintenance,
                if urgent {
                    now
                } else {
                    self.last_maintenance_flush + IDLE_TICK
                },
            ));
        }
        // The Will discovery: `discover_work_at`.
        let discovery_queued = self
            .control_inputs
            .iter()
            .chain(self.inputs.all())
            .any(|input| matches!(input, Input::DiscoverWills));
        if self.will_discovery_startable()
            && !discovery_queued
            && crate::writer::CONTROL_QUEUE > control_taken
        {
            owed.push((
                Scalar::WillDiscovery,
                self.last_will_scan + Duration::from_millis(100),
            ));
        }
        // The Will barriers: `pump_will_connects`, of which a barrier the
        // writer's lane refused waits for a place.
        for pending in self.will_connects.values() {
            let previous_gone = match pending.previous {
                Some(old) => !self.peers.contains_key(&old),
                None => true,
            };
            let refused = self.will_barrier_blocked && pending.retry_at <= now;
            if !pending.awaiting && previous_gone && !refused {
                owed.push((Scalar::WillBarrier, pending.retry_at));
            }
        }
        // The direct store's snapshot: `DirectWriter::maybe_periodic_snapshot`.
        if let Some((last, interval, true)) = self.writer.snapshot_state() {
            owed.push((Scalar::DirectSnapshot, last + interval));
        }
        // The message-expiry sweep: `expire_messages_at`.
        if !self.message_expiry_blocked {
            match (
                self.message_expiry_request,
                &self.message_expiry_input,
                self.message_expiry_after,
            ) {
                (Some(_), _, _) => {
                    if self.message_expiry_retry {
                        owed.push((Scalar::MessageExpiry, now));
                    }
                }
                (None, Some(_), _) => {}
                (None, None, Some(_)) => owed.push((Scalar::MessageExpiry, now)),
                (None, None, None) => {
                    let skipped = super::skips_empty_message_expiry_sweeps()
                        && self.message_expiry_observation.map(|o| o.domain)
                            == Some(self.clock_anchor.reading.domain)
                        && !self.owner.has_expiring_messages()
                        && store_skips;
                    if !skipped {
                        owed.push((
                            Scalar::MessageExpiry,
                            self.message_expiry_scan + Duration::from_millis(100),
                        ));
                    }
                }
            }
        }
        // The expiry of a parked page's row: a page holding an unclaimed
        // row that the owner's message clock has not seen expire owes it.
        let judged = self.owner_message_time;
        let expiring_row = self
            .parked_pages
            .iter()
            .filter_map(|page| match page {
                Input::WorkPage { items, .. } => Some(items.as_slice()),
                _ => None,
            })
            .flatten()
            .any(|item| {
                item.claim.is_none()
                    && item.expiry.is_some_and(|expiry| {
                        judged.is_some_and(|judged| {
                            expiry.observed.domain == judged.domain
                                && expiry.state(judged).is_ok_and(|state| {
                                    !matches!(
                                        state,
                                        mqttiumd_contract::message_expiry::ExpiryState::Expired
                                    )
                                })
                        })
                    })
            });
        if expiring_row {
            owed.push((Scalar::ParkedPage, self.parked_page_due.unwrap_or(now)));
        }
        owed
    }

    /// The state the oracle read, for its report.
    fn scalar_states(&self, now: Instant, store_skips: bool) -> String {
        format!(
            "owed={:?} maintenance_needed={} will_connects={} snapshot={:?} expiry_request={:?} expiry_blocked={} timers_due={}",
            self.owed_scalars(now, store_skips)
                .iter()
                .map(|(kind, at)| (kind, at.saturating_duration_since(now)))
                .collect::<Vec<_>>(),
            self.maintenance_needed,
            self.will_connects.len(),
            self.writer.snapshot_state().map(|(last, interval, dirty)| (
                now.saturating_duration_since(last),
                interval,
                dirty
            )),
            self.message_expiry_request.is_some(),
            self.message_expiry_blocked,
            self.timers.values().filter(|at| **at <= now).count(),
        )
    }
}
