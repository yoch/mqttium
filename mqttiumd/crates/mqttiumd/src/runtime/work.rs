//! The turns of the sessions that have work: who is told of it, who waits for one.
use super::*;

impl Runtime<'_> {
    pub(super) fn notify_work(&mut self, session: SessionId) -> Result<(), Failure> {
        #[cfg(feature = "test-hooks")]
        if self
            .hooks
            .directory
            .as_ref()
            .is_some_and(|d| d.join("drop-work-notifications").exists())
        {
            self.events
                .emit(
                    "work_notification_dropped",
                    json!({"details":{"session":session.get().to_string()}}),
                )
                .map_err(event_failure)?;
            return Ok(());
        }
        self.queue_work(session);
        Ok(())
    }

    /// In front, so before the next packet is taken: a new message for a client
    /// that has just been read to its end goes the direct way only if the
    /// messages kept before it have their claims with the store
    /// (`plan_inline_claim_target`).
    #[inline]
    pub(super) fn rearm_ready_work(&mut self, session: SessionId, initial: bool) {
        if self.queued_work_sessions.contains(&session) {
            return;
        }
        let generation = if initial {
            self.owner.connection_of(session)
        } else {
            self.owner.ready_work_generation(session)
        };
        if let Some(generation) = generation
            && self
                .peers
                .get(&generation)
                .is_some_and(|p| p.served() && p.closing().is_none())
        {
            self.queue_work_front(session);
        }
    }

    /// The invariant of liveness beside "no invisible obligation": a
    /// connected session whose work is ready has a work turn queued or a
    /// wake pending (a turn deferred for room, a read of its work in
    /// flight, a page waiting). The first session that breaks it, with its
    /// connection and its first queued row.
    ///
    /// A turn is read where it waits (a lane, `pending_work`), never from
    /// the once-only flag `queued_work_sessions`: a flag left set with no
    /// turn behind it is the stranding itself (model `MReadyWork`,
    /// `TurnForReadyWork`).
    #[cfg(test)]
    pub(crate) fn stranded_work(&self) -> Option<String> {
        for session in self.sessions.values().map(|s| s.id) {
            let Some(generation) = self.owner.connection_of(session) else {
                continue;
            };
            if !self
                .peers
                .get(&generation)
                .is_some_and(|p| p.served() && p.closing().is_none())
                || !self.owner.has_ready_work(session)
            {
                continue;
            }
            #[cfg(feature = "test-hooks")]
            let held_page = self.held_for_hooks.deferred_work.iter().any(
                |r| matches!(r, Response::Work { session: s, .. } if s.get() == session.get()),
            );
            #[cfg(not(feature = "test-hooks"))]
            let held_page = false;
            let woken = held_page
                || self.pending_work.contains(&session)
                || self.stored_reads.line.contains(&session)
                || self.stored_reads.in_flight.values().any(|s| *s == session)
                || self
                    .inputs
                    .all()
                    .chain(self.deferred_inputs.iter())
                    .any(|input| {
                        matches!(input, Input::WorkPage { session: s, .. } | Input::WorkAvailable { session: s } if *s == session)
                    });
            if !woken {
                return Some(format!(
                    "session {} on connection {} has ready work (first queued row {:?}) and no work turn or wake",
                    session.get(),
                    generation.get(),
                    self.owner.first_queued_row(session),
                ));
            }
        }
        None
    }

    /// Whether a session named now has its turn in the ordinary lane: no
    /// session waits before it, and there is room for one more turn.
    #[inline]
    fn takes_turn_now(&self) -> bool {
        self.pending_work.is_empty() && turn_room(self.ordinary_room(), &self.queued_work_sessions)
    }

    pub(super) fn queue_work_front(&mut self, session: SessionId) {
        if self.takes_turn_now() {
            if self.queued_work_sessions.insert(session) {
                self.inputs.push_front(Input::WorkAvailable { session });
            }
        } else if self.pending_work.len() < self.limits.capacities().sessions() {
            self.pending_work.push_back(session);
        }
    }

    /// Without a connection a session has nothing to do in a turn. The step
    /// that stores a message for it names it, if it has come back by then.
    pub(super) fn queue_work(&mut self, session: SessionId) {
        if self.owner.connection_of(session).is_none() {
            return;
        }
        if self.takes_turn_now() {
            if self.queued_work_sessions.insert(session) {
                self.inputs.push_back(Input::WorkAvailable { session });
            }
        } else if self.pending_work.len() < self.limits.capacities().sessions() {
            self.pending_work.push_back(session);
        }
    }

    /// Closes the connections that keep the room that a read of stored work, a
    /// QoS 0 message or a message in memory lacks, and hardly advance.
    #[inline]
    pub(super) fn look_for_room(&mut self) {
        (self.room).look(&mut self.owner, &self.stored_reads.line, &self.peers);
    }

    #[inline]
    pub(super) fn drain_pending_work(&mut self) {
        if !self.pending_work.is_empty() {
            self.drain_pending_work_listed();
        }
    }

    fn drain_pending_work_listed(&mut self) {
        while turn_room(self.ordinary_room(), &self.queued_work_sessions) {
            let Some(session) = self.pending_work.pop_front() else {
                break;
            };
            if self.queued_work_sessions.insert(session) {
                self.inputs.push_back(Input::WorkAvailable { session });
            }
        }
    }

    #[cfg(test)]
    pub(super) fn discover_work(&mut self) {
        self.discover_work_at(crate::mono::now());
    }

    /// Whether a read of the Will inventory is owed and the owner would
    /// start it (`Owner::will_discovery_startable`): not while a read or an
    /// admission of a Will is in flight. Asking
    /// meanwhile is discarded, and its throttle would make the coordinator
    /// pass every 100 ms for nothing until that ends; the pass that takes
    /// its answer finds the throttle's instant due again.
    pub(super) fn will_discovery_startable(&self) -> bool {
        self.owner.will_discovery_startable()
    }

    pub(super) fn discover_work_at(&mut self, now: Instant) {
        // A read of the Will inventory is asked for only while one is owed
        // (`will_discovery_owed`): an idle broker reads none. The throttle
        // separates two passes over the Wills (`will_read_at_once`).
        if (now.saturating_duration_since(self.last_will_scan) >= WILL_DISCOVERY_THROTTLE
            || self.owner.will_read_at_once())
            && self.will_discovery_startable()
            && self.control_room() != 0
            && !self.will_read_asked()
        {
            self.last_will_scan = now;
            self.ask_for_wills();
        }
        #[cfg(feature = "test-hooks")]
        if MUTANT_NOTIFICATIONS_ONLY {
            return;
        }
        // Work notifications are lossless: `queue_work` retains sessions in
        // `pending_work` whenever the ordinary input lane is full and
        // `drain_pending_work` re-enqueues them as soon as space opens. Only
        // keep the 100 ms full-session rescan when the test hook deliberately
        // drops work notifications.
        #[cfg(not(feature = "test-hooks"))]
        let rescan_all = false;
        #[cfg(feature = "test-hooks")]
        let rescan_all = self
            .hooks
            .directory
            .as_ref()
            .is_some_and(|d| d.join("drop-work-notifications").exists());
        if !self.pending_work.is_empty() {
            self.drain_pending_work();
        }
        if !rescan_all {
            return;
        }
        if now.saturating_duration_since(self.last_work_scan) < Duration::from_millis(100) {
            return;
        }
        self.last_work_scan = now;
        let sessions: Vec<_> = self
            .sessions
            .values()
            .filter(|s| self.owner.connection_of(s.id).is_some())
            .map(|s| s.id)
            .collect();
        for session in sessions {
            self.queue_work(session);
        }
    }
}
