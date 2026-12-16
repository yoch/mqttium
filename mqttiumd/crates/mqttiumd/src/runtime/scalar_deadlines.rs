//! The coordinator's obligations that hold at most one instant each, the
//! scalar ones: receipt maintenance, the Will discovery, the retries of
//! the Will barriers, the snapshot of a direct volatile store, the
//! message-expiry sweep, the expiry of a parked page's row and the page of
//! a policy reload the store deferred. Each instant is computed from the fields the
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
//! snapshot (its dirty flag), the parked page's expiry and the reload's
//! deferred page (fields already),
//! and whether an empty sweep is skipped (the owner's and the store's
//! expiring messages), and the receipt maintenance owed (it also reads the
//! control lane and the owner's receipt window). The Will barriers are kept
//! only while none is owed: an owed one also reads the connections, and is
//! computed again. A test build (and the `test-hooks` feature) computes the whole bound
//! again at every wait and requires the same instant
//! (`Runtime::check_wait_bound`).
use super::{IDLE_TICK, Input, Runtime};
use std::time::{Duration, Instant};

/// How long after the last Will inventory read the next may be asked.
pub(super) const WILL_DISCOVERY_THROTTLE: Duration = Duration::from_millis(100);
/// How long after the last message-expiry sweep the next is asked.
pub(super) const MESSAGE_EXPIRY_SWEEP: Duration = Duration::from_millis(100);
// `maintenance_due` reads an empty control lane as one with room.
const _: () = assert!(crate::writer::CONTROL_QUEUE > 0);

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
    PolicyReload,
}

#[cfg(any(test, feature = "test-hooks"))]
impl Scalar {
    pub(crate) const ALL: [Self; 7] = [
        Self::Maintenance,
        Self::WillDiscovery,
        Self::WillBarrier,
        Self::DirectSnapshot,
        Self::MessageExpiry,
        Self::ParkedPage,
        Self::PolicyReload,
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

/// Forgets the reading of the store the last wait made (tests): the
/// next wait records its own.
#[cfg(any(test, feature = "test-hooks"))]
pub(super) fn forget_store_read() {
    STORE_SKIPS_READ.with(|read| read.set(None));
}

/// The reading of the store the wait made, if any (tests).
#[cfg(any(test, feature = "test-hooks"))]
pub(super) fn store_read() -> Option<bool> {
    STORE_SKIPS_READ.with(std::cell::Cell::get)
}

/// Replays one reading of the store in place of new ones until dropped
/// (tests).
#[cfg(any(test, feature = "test-hooks"))]
pub(super) struct ReplayStoreSkips;

#[cfg(any(test, feature = "test-hooks"))]
impl ReplayStoreSkips {
    pub(super) fn of(skips: bool) -> Self {
        STORE_SKIPS_REPLAYED.with(|replayed| replayed.set(Some(skips)));
        Self
    }
}

#[cfg(any(test, feature = "test-hooks"))]
impl ReplayStoreSkips {
    /// Records `skips` as the reading of the store the wait made.
    pub(super) fn record(skips: bool) {
        STORE_SKIPS_READ.with(|read| read.set(Some(skips)));
    }
}

#[cfg(any(test, feature = "test-hooks"))]
impl Drop for ReplayStoreSkips {
    fn drop(&mut self) {
        STORE_SKIPS_REPLAYED.with(|replayed| replayed.set(None));
    }
}

impl Runtime<'_> {
    /// The scalar obligations' part of the bound computed from every
    /// obligation (the oracle of the stored instants, and the planted
    /// defects of the tests).
    #[cfg(any(test, feature = "test-hooks"))]
    pub(super) fn scalar_due_recomputed(&self, now: Instant) -> Option<Instant> {
        Scalar::ALL
            .into_iter()
            .filter_map(|kind| self.scalar_due_of(kind, now))
            .min()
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
                Scalar::PolicyReload => "policy-reload",
            })
            .collect()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(super) fn scalar_due_of(&self, kind: Scalar, now: Instant) -> Option<Instant> {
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
            // `reload_progress`, which sends the deferred page again.
            Scalar::PolicyReload => self.reload_due(),
        }
    }

    /// The instant `kind` would have if it were always owed (tests).
    #[cfg(test)]
    fn unguarded(&self, kind: Scalar) -> Option<Instant> {
        match kind {
            Scalar::Maintenance => self.last_maintenance_flush.checked_add(IDLE_TICK),
            Scalar::WillDiscovery if self.will_read_prompt() => Some(self.last_will_scan),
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
            Scalar::PolicyReload => self
                .reload
                .event
                .as_deref()
                .and_then(|event| event.retry_at),
        }
    }

    /// When `schedule_maintenance` queues the receipt maintenance owed:
    /// at once when it is urgent (receipts refused for their window, a
    /// full collection span, or a build that does not throttle it), else
    /// one tick after the last flush. Nothing while none is owed, while
    /// one is queued, or while the control lane has no room (its untried
    /// inputs make another pass at once).
    pub(super) fn maintenance_due(&self, now: Instant) -> Option<Instant> {
        // An empty control lane has room and holds no maintenance: the
        // lane is read only when it holds something.
        if !self.maintenance_needed
            || (!self.control_inputs.is_empty()
                && (self.control_room() == 0
                    || self
                        .control_inputs
                        .iter()
                        .any(|input| matches!(input, Input::MaintainReceipts))))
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
    pub(super) fn will_discovery_due(&self) -> Option<Instant> {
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
        // A CONNECT waiting for its Will has the read asked for at once
        // after a lifecycle answer (`discover_work_at`).
        if self.will_read_prompt() {
            return Some(self.last_will_scan);
        }
        self.last_will_scan.checked_add(WILL_DISCOVERY_THROTTLE)
    }

    /// When `pump_will_connects` has work: the earliest retry of a pending
    /// CONNECT whose barrier nothing blocks (`takeover_blocked_by`), or
    /// whose incumbent is still open and not yet closing, which the pump
    /// closes (`will_connect_due`). While something else blocks it, nothing
    /// is due: the answer of what it waits for wakes the coordinator. A
    /// barrier due at `now` that the writer's control lane refused waits
    /// for a place.
    pub(super) fn will_barrier_due(&self, now: Instant) -> Option<Instant> {
        self.will_connects
            .iter()
            .filter_map(|(connection, pending)| self.will_connect_due(*connection, pending, now))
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
            return self
                .message_expiry_retry
                .then(|| self.message_expiry_retry_at(now));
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

    /// When a page to send again is due: at once, or once the pause after
    /// the store deferred it ends.
    fn message_expiry_retry_at(&self, now: Instant) -> Instant {
        self.message_expiry_deferred
            .map_or(now, |deferred| deferred.max(now))
    }

    /// `message_expiry_due` in two parts: the instant that only the
    /// coordinator's fields set, and the instant of a fresh sweep, owed
    /// unless an empty sweep is skipped (`empty_sweep_skipped`, which
    /// also reads the owner and the store).
    pub(super) fn message_expiry_parts(&self, now: Instant) -> (Option<Instant>, Option<Instant>) {
        if self.message_expiry_blocked {
            return (None, None);
        }
        if self.message_expiry_request.is_some() {
            return (
                self.message_expiry_retry
                    .then(|| self.message_expiry_retry_at(now)),
                None,
            );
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
    pub(super) fn empty_sweep_skipped(&self) -> bool {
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
                if self.will_read_prompt() {
                    self.last_will_scan
                } else {
                    self.last_will_scan + Duration::from_millis(100)
                },
            ));
        }
        // The Will barriers: `pump_will_connects`, which closes an
        // incumbent still open for a pending CONNECT, and sends a barrier
        // nothing blocks, of which one the writer's lane refused waits for
        // a place.
        for (connection, pending) in &self.will_connects {
            if pending.awaiting {
                continue;
            }
            let client = pending.connect.client_id.as_slice();
            let open_incumbent = self
                .live_incumbent(client, *connection)
                .map(|old| self.peers[&old].closing().is_none());
            let owed_now = match open_incumbent {
                Some(not_closing) => not_closing,
                None => {
                    !(self.will_barrier_blocked && pending.retry_at <= now)
                        && self.takeover_blocked_by(client, *connection).is_none()
                }
            };
            if owed_now {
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
                        let at = self
                            .message_expiry_deferred
                            .map_or(now, |deferred| deferred.max(now));
                        owed.push((Scalar::MessageExpiry, at));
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
        // The page of a policy reload the store deferred: sent again by
        // `reload_progress` at its instant, unless a page is out, the
        // purge is done, or the writer's lane refused it (its next answer
        // wakes the coordinator).
        if let Some(event) = self.reload.event.as_deref()
            && !(event.page_out || event.purge_done || event.page_blocked)
            && let Some(at) = event.retry_at
        {
            owed.push((Scalar::PolicyReload, at));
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
