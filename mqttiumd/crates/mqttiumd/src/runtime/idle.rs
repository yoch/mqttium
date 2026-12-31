//! How long the coordinator may wait once nothing is left to do.
use super::*;

/// The periodic wait cap restored by comparison tests.
pub(super) const IDLE_TICK: Duration = Duration::from_millis(20);

/// Upper bound of a wait while a session deadline owed on
/// `CLOCK_BOOTTIME` has no live boot-time timer armed at it
/// (`SessionDeadlines::fallback`): a suspend may bring it forward with
/// nothing to signal the coordinator, which then checks it this often.
pub(super) const TIMER_FALLBACK_RECHECK: Duration = Duration::from_millis(20);

impl Runtime<'_> {
    /// The earliest instant of a core deadline a pass can queue: a token
    /// already due at `now` whose lane has no room for it stays among the
    /// timers and waits for that room, not for its past instant. The room
    /// comes when one of the deadline inputs queued leaves its lane, by a
    /// step that makes the pass productive, so that the next pass queues
    /// the token (`due_deadlines_at`).
    #[inline]
    pub(super) fn timers_due(&self, now: Instant) -> Option<Instant> {
        self.timers_due_from(self.timers.earliest()?, now)
    }

    /// `timers_due` from the earliest instant armed, `earliest`.
    #[inline]
    pub(super) fn timers_due_from(&self, earliest: Instant, now: Instant) -> Option<Instant> {
        if earliest > now {
            return Some(earliest);
        }
        let ordinary_full = self.inputs.deadlines() >= DEADLINE_INPUTS;
        let control_full = self.control_room() == 0;
        self.timers
            .iter()
            .find(|&(token, at)| {
                at > now
                    || !if self.maintenance_input(&Input::Deadline {
                        token,
                        now: LogicalTime::new(0),
                    }) {
                        control_full
                    } else {
                        ordinary_full
                    }
            })
            .map(|(_, at)| at)
    }

    /// The instant a wait after a pass at `now` ends for the detached
    /// sessions and the durable clock checkpoint: the earliest expiry, on
    /// the coordinator's clock, and the checkpoint's thresholds.
    pub(super) fn session_wait_until(&self, now: Instant) -> Option<Instant> {
        let expiry = self
            .session_deadlines
            .earliest()
            .and_then(|due| self.expiry_instant(due, now));
        match (expiry, self.anchor_due()) {
            (Some(expiry), Some(checkpoint)) => Some(expiry.min(checkpoint)),
            (expiry, checkpoint) => expiry.or(checkpoint),
        }
    }

    /// The instant of the coordinator's clock at which the session clock
    /// reaches the logical instant `due`: `now` when it already has, or
    /// when it cannot be read (the next pass reports that). The
    /// coordinator's clock is read before the session clock, so that the
    /// instant is never later than the one the session clock gives.
    fn expiry_instant(&self, due: u64, now: Instant) -> Option<Instant> {
        let at = crate::mono::now();
        let Ok(logical) = self.session_now() else {
            return Some(now);
        };
        if due <= logical {
            return Some(now);
        }
        at.checked_add(Duration::from_nanos(due - logical))
    }

    /// The bound of a wait for the work only a tick of the clock finds:
    /// the file-polled test controls (1 ms), the 20 ms tick while it
    /// applies (`ticked`), and otherwise the boot-time timer's fallback
    /// (`TIMER_FALLBACK_RECHECK`) while a session deadline or a parked
    /// page's expiry owed on a clock a suspend advances has no live timer
    /// armed at it. Every other obligation is armed at its instant: the
    /// connections' deadlines (`peer_deadlines`), the sessions' expiry and
    /// the clock checkpoint (`session_deadlines`) and the scalar
    /// obligations (`scalar_deadlines`).
    pub(super) fn tick_bound(&self, now: Instant) -> Option<Instant> {
        #[cfg(feature = "test-hooks")]
        if self.hooks.directory.is_some() {
            return now.checked_add(Duration::from_millis(1));
        }
        if self.ticked() {
            return now.checked_add(IDLE_TICK);
        }
        self.session_deadlines
            .fallback(&self.clock)
            .and_then(|_| now.checked_add(TIMER_FALLBACK_RECHECK))
    }

    /// Only comparison tests cap all waits at 20 ms.
    #[inline]
    pub(super) fn ticked(&self) -> bool {
        #[cfg(test)]
        if !UNCAPPED_IDLE.with(std::cell::Cell::get) {
            return true;
        }
        false
    }

    /// The first live obligation of `tick_obligations`, by name.
    #[cfg(test)]
    pub(super) fn tick_obligation(&self) -> Option<&'static str> {
        self.tick_obligations(crate::mono::now())
            .first()
            .map(|(name, _)| *name)
    }

    /// The live obligations of the coordinator that only a bounded wait
    /// discovers, each with the instant a pass would act on it: one
    /// re-check interval from `now` (a session's expiry in the boot-time timer's fallback,
    /// `SessionDeadlines::fallback`). Empty when every
    /// wait is for an event, a core deadline (`Runtime::timers`), a
    /// connection's deadline (`Runtime::peer_deadlines`, checked against a
    /// scan of every connection by `check_peer_deadlines`), a session's
    /// expiry or a clock checkpoint's threshold
    /// (`Runtime::session_deadlines`, checked by
    /// `check_session_deadlines`) or a scalar obligation
    /// (`scalar_deadlines`: receipt maintenance, the Will discovery and
    /// barriers, a direct store's snapshot and the message-expiry sweep,
    /// checked by `check_scalar_deadlines`). Left out: the counters
    /// summary (`COUNTERS_INTERVAL`, a record), and the message clock's
    /// refresh (read before the step that needs it).
    #[cfg(test)]
    pub(super) fn tick_obligations(&self, now: Instant) -> Vec<(&'static str, Instant)> {
        let tick = now + TIMER_FALLBACK_RECHECK;
        let mut live = Vec::new();
        // A session deadline owed on a clock that a suspend advances, with no
        // boot-time timer armed for it.
        if self.session_deadlines.needs_tick(&self.clock) {
            live.push(("session_expiry", tick));
        }
        live
    }

    /// The oracle of the sessions' deadline index and of the checkpoint's
    /// selector, at a point where the coordinator is about to wait after a
    /// pass at `now` (tests). Independently of the index, every expiry
    /// timer is read against the session clock as the scan of every timer
    /// read it (`session_now`), and the checkpoint's age as
    /// `expire_sessions` checks it. The earliest `(deadline, session)` the
    /// scan finds is the index's earliest entry; a deadline already passed
    /// when the wait is asked makes it zero; the wait ends no later than
    /// each finite deadline still to come (none missing), and may be at or
    /// before `now` only when a session, a Will or a checkpoint threshold is
    /// due (a genuinely idle broker does not wait zero). The next Will is read
    /// from the owner as a session is. The boot-time timer's arm
    /// is checked against the scan's earliest deadline
    /// (`SessionDeadlines::check_boot_arm`).
    #[cfg(test)]
    pub(super) fn check_session_deadlines(&self, now: Instant) {
        // Read before the index's: a deadline passed at this reading is
        // passed at the index's.
        let Ok(asked) = self.session_now() else {
            return;
        };
        let used = self.anchor_is_used();
        let until = self.session_wait_until(now);
        if self.anchor_is_used() != used {
            // The writer just removed the last message that could expire.
            return;
        }
        let Ok(logical) = self.session_now() else {
            return;
        };
        // Read after the session clock: no earlier than the instant the
        // index projects.
        let at = crate::mono::now();
        let mut due = false;
        let mut owed: Vec<(String, Instant)> = Vec::new();
        let mut earliest: Option<(u64, SessionId)> = None;
        for (session, timer) in self.session_deadlines.timers() {
            let Some(deadline) = timer.detached.deadline.filter(|_| !timer.queued) else {
                continue;
            };
            if earliest.is_none_or(|first| (deadline, *session) < first) {
                earliest = Some((deadline, *session));
            }
            if logical >= deadline {
                due = true;
            } else if let Some(instant) = at.checked_add(Duration::from_nanos(deadline - logical)) {
                owed.push((format!("session {}", session.get()), instant));
            }
        }
        let next_will = self.owner.next_will();
        if let Some(will) = next_will {
            if logical >= will {
                due = true;
            } else if let Some(instant) = at.checked_add(Duration::from_nanos(will - logical)) {
                owed.push(("the next Will".to_owned(), instant));
            }
        }
        if used {
            let age = now.saturating_duration_since(self.anchor.written);
            if !self.anchor.asked() && !self.anchor.refused {
                let at = self.anchor.written + Duration::from_secs(30);
                let at = self
                    .anchor
                    .deferred()
                    .map_or(at, |deferred| at.max(deferred));
                if age >= Duration::from_secs(30) && now >= at {
                    due = true;
                } else {
                    owed.push(("the checkpoint".to_owned(), at));
                }
            }
            if !self.anchor.late {
                if age > Duration::from_secs(31) {
                    due = true;
                } else {
                    owed.push((
                        "the checkpoint's degradation".to_owned(),
                        self.anchor.written + Duration::from_secs(31) + Duration::from_nanos(1),
                    ));
                }
            }
        }
        for (what, instant) in owed {
            assert!(
                until.is_some_and(|until| until <= instant),
                "{what} owes a deadline in {:?} that the index waits for at {:?}",
                instant.saturating_duration_since(now),
                until.map(|until| until.saturating_duration_since(now)),
            );
        }
        if let Some(until) = until {
            assert!(
                until > now || due,
                "no session or checkpoint is due, yet the index would wait zero"
            );
        }
        if let Some((deadline, session)) = earliest
            && deadline <= asked
        {
            assert!(
                until.is_some_and(|until| until <= now),
                "session {} is overdue, yet the index waits until {:?}",
                session.get(),
                until.map(|until| until.saturating_duration_since(now)),
            );
        }
        if next_will.is_some_and(|will| will <= asked) {
            assert!(
                until.is_some_and(|until| until <= now),
                "a Will is overdue, yet the index waits until {:?}",
                until.map(|until| until.saturating_duration_since(now)),
            );
        }
        let first = self.session_deadlines.first();
        assert_eq!(
            first, earliest,
            "the index's earliest deadline {first:?} is not the scan's {earliest:?}"
        );
        self.session_deadlines.check_owed();
        self.session_deadlines.check_boot_arm(&self.clock);
    }

    /// The oracle of the connections' deadline index, at a point where the
    /// coordinator is about to wait after a pass at `now` (tests): an
    /// independent scan of every connection, with the checks of
    /// `peer_deadline_check`, of the TLS grace and of the wire progress
    /// retry, finds each deadline a connection owes, by kind, those past
    /// included. The index must hold, for every connection and kind owed,
    /// an entry no later than the deadline (none missing, none masked by
    /// an entry of another kind), and an entry at or before `now` that the
    /// pass revalidated only for a deadline of its connection and kind that
    /// is due (a genuinely idle broker does not wait zero; an entry that
    /// fell due after the pass is a lower bound the next pass meets). It
    /// holds no entry but those the connections have armed. The one-shot
    /// kind is observed apart from the flag the index keeps: the grace from
    /// its entry (`PeerCold::grace_entered`).
    #[cfg(test)]
    pub(super) fn check_peer_deadlines(&self, now: Instant) {
        self.peer_deadlines.check_held(&self.peers);
        let mut indexed: BTreeMap<(ConnectionGeneration, PeerDeadline), Instant> = BTreeMap::new();
        for (at, generation, kind) in self.peer_deadlines.entries(self.started) {
            let earliest = indexed.entry((generation, kind)).or_insert(at);
            *earliest = (*earliest).min(at);
        }
        let mut due = BTreeSet::new();
        let mut owed = Vec::new();
        for (&generation, peer) in self.peers.iter() {
            owed.clear();
            self.scan_peer_deadlines(peer, &mut owed);
            for &(kind, at) in &owed {
                let entry = indexed.get(&(generation, kind)).copied();
                assert!(
                    entry.is_some_and(|entry| entry <= at),
                    "connection {} owes a deadline ({kind:?}) at {} {:?} that the index holds at {:?}",
                    generation.get(),
                    if at > now { "now +" } else { "now -" },
                    if at > now {
                        at.saturating_duration_since(now)
                    } else {
                        now.saturating_duration_since(at)
                    },
                    entry.map(|entry| entry.saturating_duration_since(now)),
                );
                if at <= now {
                    due.insert((generation, kind));
                }
            }
        }
        let revalidated = self
            .peer_deadlines
            .revalidated
            .map_or(now, |revalidated| revalidated.min(now));
        for (&(generation, kind), &at) in &indexed {
            assert!(
                at > revalidated || due.contains(&(generation, kind)),
                "connection {} is not due for {kind:?}, yet the index would wait zero",
                generation.get(),
            );
        }
        // The wait ends at the earliest entry: an idle shrink there, once
        // the wait settled the index at `now` (`PeerDeadlines::settle`,
        // nothing visited or armed since), is armed at the instant it is
        // due or less than a cell of `SETTLE_GRID` before it, not at an
        // earlier one at which the coordinator would wake only to arm it
        // again.
        if let Some((at, generation, PeerDeadline::IdleShrink)) = self.peer_deadlines.first()
            && self.peer_deadlines.settled == Some(now)
            && at > revalidated
            && let Some(peer) = self.peers.get(&generation)
        {
            owed.clear();
            self.scan_peer_deadlines(peer, &mut owed);
            let due = owed
                .iter()
                .find(|(kind, _)| *kind == PeerDeadline::IdleShrink)
                .map(|(_, due)| *due);
            assert!(
                due.is_none_or(|due| due <= at || peer_deadlines::same_cell(self.started, at, due)),
                "connection {} owes its idle shrink at now + {:?}, yet the wait ends earlier, at now + {:?}",
                generation.get(),
                due.map(|due| due.saturating_duration_since(now)),
                at.saturating_duration_since(now),
            );
        }
    }

    /// Each deadline `peer` owes, by kind, past ones included, by the
    /// checks that act on it (tests).
    #[cfg(test)]
    pub(super) fn scan_peer_deadlines(&self, peer: &Peer, owed: &mut Vec<(PeerDeadline, Instant)>) {
        use peer_deadlines::{end_instant, fire_instant};
        let cold = peer.cold.as_deref();
        let mut owe = |kind, at: Option<Instant>| {
            if let Some(at) = at {
                owed.push((kind, at));
            }
        };
        if let Some(wait) = cold
            .filter(|c| c.closing().is_none() || c.retires())
            .and_then(|c| c.end_wait.as_ref())
        {
            owe(
                PeerDeadline::CapacityWait,
                wait.limit(self.progress_at.line),
            );
        }
        if cold.is_some_and(|c| c.retires()) {
            return;
        }
        if let Some((_, since)) = peer.closing() {
            owe(
                PeerDeadline::CloseFlush,
                end_instant(since, CLOSE_FLUSH_FALLBACK, true),
            );
            if cold.is_some_and(|c| c.grace_entered) {
                owe(
                    PeerDeadline::TlsGrace,
                    end_instant(since, peer_deadlines::TLS_TERMINAL_GRACE, false),
                );
            }
            return;
        }
        if !peer.served() {
            owe(
                PeerDeadline::Connect,
                peer.connect_at(self.started, self.limits.settings.bounds.connect),
            );
        }
        if let Some(since) = cold.and_then(|c| c.capacity_wait) {
            owe(
                PeerDeadline::CapacityWait,
                end_instant(
                    since.max(self.progress_at.credit),
                    self.limits.settings.bounds.credit,
                    true,
                ),
            );
        }
        owe(
            PeerDeadline::Takeover,
            cold.and_then(PeerCold::takes_over_at),
        );
        owe(
            PeerDeadline::KeepAlive,
            peer.keep_alive_at(peer.last_heard_or_packet(self.started), self.started),
        );
        if peer.shrink_listed && peer.served() && cold.is_none() {
            owe(
                PeerDeadline::IdleShrink,
                fire_instant(
                    peer.idle_since(self.started),
                    peer_deadlines::IDLE_SHRINK,
                    false,
                ),
            );
        }
    }

    /// What the coordinator holds at rest, for the report of a replay that
    /// found nothing enabled: its lanes, its outbox and retained output,
    /// the connections it keeps visiting, its timers, the end its last
    /// pass would take and each connection's state. Tests.
    #[cfg(test)]
    pub(crate) fn rest_report(&self) -> String {
        let now = crate::mono::now();
        let peers: Vec<String> = self
            .peers
            .iter()
            .map(|(generation, peer)| {
                format!(
                    "{}: connected={} pending={} closing={:?} cold={} incoming={} outgoing={:?} session={:?}",
                    generation.get(),
                    peer.connected,
                    peer.pending,
                    peer.closing().map(|(code, _)| code),
                    peer.cold.is_some(),
                    peer.io.has_pending_incoming(),
                    peer.io.queued_first_bytes(),
                    peer.session.map(|session| session.get()),
                )
            })
            .collect();
        format!(
            "inputs={:?} acks={:?} control={:?} closing={:?} terminal={:?} lifecycle={:?} message_expiry={:?} deferred={:?} aside={:?} retries={} requested_releases={} pending_work={:?} outbox={} retained_output_empty={} pending_peers={:?} will_connects={} results_pending={} timers={:?} untried={} end={:?} tick={:?} peers=[{}]",
            self.inputs,
            self.ack_inputs,
            self.control_inputs,
            self.closing_inputs,
            self.terminal_inputs,
            self.lifecycle.all().map(|w| &w.input).collect::<Vec<_>>(),
            self.message_sweep.removed,
            *self.deferred_inputs,
            self.deferred_inputs.aside().collect::<Vec<_>>(),
            self.deferred_inputs.retries(),
            self.owner.releases_requested(),
            self.pending_work,
            self.owner.outbox().len(),
            self.retained_output.is_empty(),
            self.pending_peers
                .iter()
                .map(|g| g.get())
                .collect::<Vec<_>>(),
            self.will_connects.len(),
            self.writer.results_pending(),
            self.timers
                .iter()
                .map(|(_, due)| due.saturating_duration_since(now))
                .collect::<Vec<_>>(),
            self.untried_inputs(),
            self.after_pass(true, true, now),
            self.tick_obligation(),
            peers.join("; "),
        )
    }

    /// Until when the single-owner loop's `epoll_wait` may block after a
    /// pass at `now` that left nothing to poll: the end of the wait of
    /// `after_pass`, `None` for a wait only a signal ends.
    pub(super) fn idle_until(&self, now: Instant) -> Option<Instant> {
        #[cfg(test)]
        self.check_peer_deadlines(now);
        #[cfg(test)]
        self.check_session_deadlines(now);
        let until = self.wait_bound(now);
        #[cfg(test)]
        self.check_scalar_deadlines(now, until);
        until
    }
}
