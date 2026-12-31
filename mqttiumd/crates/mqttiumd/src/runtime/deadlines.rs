//! The deadlines that fall due: those of the core, and those of a connection.
use super::*;

/// How long a deadline charged to the peer and deferred to read what the
/// peer sent waits before it is judged again (`Peer::read_grace`): the
/// coordinator's passes for one such deadline are bounded by one per step
/// over its grace, and a packet recorded meanwhile is served at the
/// signal of its lane, not at the step.
pub(crate) const READ_DEFER_STEP: Duration = Duration::from_nanos(times::STEP_NS);

/// How long a deadline charged to the peer, past its instant, may wait
/// for the transport to read what the peer sent (`Peer::read_grace`),
/// from its first deferral. Fixed, and independent of the partial-packet
/// timeout (`mqttiumd_partial_packet_timeout`, up to an hour): tied to it,
/// it would let a peer hold an unauthenticated connection, or one past its
/// Keep Alive, that long past its deadline.
#[cfg(test)]
pub(crate) const READ_DEFER_GRACE: Duration = Duration::from_nanos(times::GRACE_NS);

/// Bounded fallback deadline for retiring a closing peer whose terminal
/// `DISCONNECT` / refusal `CONNACK` frame cannot flush onto a genuinely
/// stalled socket; healthy sockets retire immediately upon that frame's own
/// `Written::Complete` receipt.
pub(crate) const CLOSE_FLUSH_FALLBACK: Duration = times::CLOSE_FLUSH_FALLBACK;

/// How long a maintenance request the store deferred (a `log` store at the
/// cap of its second segment while the checkpoint image is written, or a
/// medium with no room) waits before it is sent again.
pub(crate) const MAINTENANCE_DEFERRED: Duration = Duration::from_millis(100);

/// How long the owner waits for the answer to a session open before its
/// one prompt resolution (ADR 0071): a third of [`crate::settings::CONNECT_DEADLINE`], so a
/// resolution answered at once still reaches the client in time.
#[cfg(test)]
pub(crate) const OPEN_RESOLUTION_DELAY: Duration =
    Duration::from_millis(CONNECT_DEADLINE.as_millis() as u64 / 3);

/// [`OPEN_RESOLUTION_DELAY`] as the owner counts it, in milliseconds.
#[cfg(test)]
pub(crate) fn open_resolution_delay() -> LogicalDuration {
    LogicalDuration::new(u64::try_from(OPEN_RESOLUTION_DELAY.as_millis()).unwrap_or(u64::MAX))
}

/// How long the owner waits for a store answer before it resolves the
/// operation (`OwnerConfig::resolution_delay`), in milliseconds: fixed.
pub(crate) const RESOLUTION_DELAY: LogicalDuration = LogicalDuration::new(10_000);

/// The delay before the one prompt resolution of a session open under a
/// CONNECT deadline of `connect` (`mqttiumd_connect_timeout`): a third of
/// it, so a resolution answered at once still reaches the client in time
/// (one second under the default [`crate::settings::CONNECT_DEADLINE`]), and never longer
/// than [`RESOLUTION_DELAY`], so that the prompt resolution never comes
/// after the fallback it precedes, whatever the CONNECT timeout.
pub(crate) fn open_resolution_delay_for(connect: Duration) -> LogicalDuration {
    let third = u64::try_from(connect.as_millis() / 3).unwrap_or(u64::MAX);
    LogicalDuration::new(third.min(RESOLUTION_DELAY.get()))
}

/// One and a half Keep Alive, in milliseconds: the silence after which a
/// connection is closed (MQTT-3.1.2-22, with the client's value per
/// MQTT-3.2.2-22).
#[inline]
pub(super) fn keep_alive_ms(keep_alive: u16) -> u64 {
    #[cfg(feature = "mutants")]
    if crate::mutant::active(crate::mutant::Mutant::KeepAliveFactorDoubled) {
        return u64::from(keep_alive) * 3000;
    }
    times::keep_alive_ms(keep_alive)
}

impl Runtime<'_> {
    pub(super) fn due_deadlines(&mut self) -> Result<(), Failure> {
        self.due_deadlines_at(crate::mono::now())
    }

    pub(super) fn due_deadlines_at(&mut self, now: Instant) -> Result<(), Failure> {
        if self.timers.is_empty() {
            return Ok(());
        }
        let due: Vec<_> = self
            .timers
            .iter()
            .take_while(|(_, due)| *due <= now)
            .collect();
        for (token, at) in due {
            let input = Input::Deadline {
                token,
                now: LogicalTime::new(
                    crate::mono::since(self.started)
                        .as_millis()
                        .try_into()
                        .map_err(|_| Failure::plain("clock_exhausted"))?,
                ),
            };
            let room = if self.maintenance_input(&input) {
                self.control_room() != 0
            } else {
                self.inputs.deadlines() < DEADLINE_INPUTS
            };
            if !room {
                continue;
            } // The exact token remains among the bounded timers.
            self.queue(input)?;
            self.timers.remove(token, at);
        }
        Ok(())
    }

    /// The timers whose deadline ended go (`Timers::drop_ended`).
    pub(super) fn drop_ended_timers(&mut self) {
        self.timers_dirty = false;
        let owner = &self.owner;
        self.timers
            .drop_ended(self.limits.timers, |token| owner.deadline_is_live(token));
    }

    /// The deadlines of a connection: its close timeout, the CONNECT
    /// deadline, a capacity wait and keep alive, then idle shrinking on a
    /// sweep (cold: a sweep every 100 ms, or a connection not yet plain).
    #[cold]
    #[inline(never)]
    pub(super) fn peer_deadline_check(
        &mut self,
        generation: ConnectionGeneration,
        now: Instant,
        deadline_sweep: bool,
        active: bool,
    ) -> Result<(), Failure> {
        let Some(p) = self.peers.get_mut(&generation) else {
            return Ok(());
        };
        let closing = p.closing();
        if closing.is_none()
            && let Some(until) = p.cold.as_deref().and_then(PeerCold::takes_over_at)
            && (now >= until || !p.io.may_hold_input())
        {
            return self.take_over(generation);
        }
        let capacity_wait = p.cold.as_deref().and_then(|c| c.capacity_wait);
        // Read before the instant Keep Alive runs from: a packet recorded
        // after it defers the judgment.
        let heard_mark = p.io.heard_mark();
        let last_heard_or_pkt = p.last_heard_or_packet(self.started);
        let expired = if let Some((code, since)) = closing {
            peer_deadlines::end_instant(since, CLOSE_FLUSH_FALLBACK, true)
                .is_some_and(|at| now >= at)
                .then_some(code)
        } else if !p.served()
            && p.connect_at(self.started, self.limits.settings.bounds.connect)
                .is_some_and(|at| now >= at)
        {
            Some("connect_deadline")
        } else if capacity_wait
            .and_then(|since| {
                let since = since.max(self.progress_at.credit);
                peer_deadlines::end_instant(since, self.limits.settings.bounds.credit, true)
            })
            .is_some_and(|at| now >= at)
        {
            Some("input_capacity")
        } else if p
            // The clock runs from the last complete packet the transport
            // received, taken by the core or not: a peer the broker keeps
            // hearing is not silent, a packet the broker holds does not
            // stop the clock, and taking an old packet does not restart
            // it. The time the core took a packet stands in only for a
            // transport that has reported no reception.
            .keep_alive_at(last_heard_or_pkt, self.started)
            .is_some_and(|at| now >= at)
        {
            Some("keep_alive")
        } else {
            if deadline_sweep
                && !active
                && p.served()
                && p.cold.is_none()
                && now.saturating_duration_since(p.idle_since(self.started))
                    >= peer_deadlines::IDLE_SHRINK
            {
                p.arrived.shrink();
                let _released = p.io.shrink_idle_queues();
                #[cfg(test)]
                start::census_shrink(_released);
                // A queue whose lock was held is left grown: the shrink is
                // retried once the connection has been idle that long again.
                p.shrink_listed = p.io.queues_grown();
                if p.shrink_listed {
                    p.active_ns =
                        u64::try_from(now.saturating_duration_since(self.started).as_nanos())
                            .unwrap_or(u64::MAX);
                }
                if p.receiving.as_ref().is_some_and(|w| w.is_empty()) {
                    p.receiving = None;
                }
            }
            None
        };
        // Keep Alive is judged only once what the peer sent has been read
        // and recorded: bytes still in its socket are read first (the
        // transport is asked to run), bytes its transport took and has not
        // recorded yet, or a packet recorded since `heard_mark`, defer the
        // judgment to a later pass (`Connection::may_have_heard_since`).
        // The deferral lets the broker read; it lasts the grace of
        // `Peer::read_grace` unless a packet is recorded: bytes that frame
        // no packet (TLS records without application data) do not hold it.
        // A transport that has stopped reading may take longer: while bytes wait
        // there (`Connection::leaves_unread`), only the broker has not looked at
        // them, so the grace has not begun. When they came, and whether more
        // could have, the system says (`Connection::judge_unread`).
        // A deferred deadline is judged again a step later
        // (`READ_DEFER_STEP`), not at the next pass: its instant, the same
        // here and in the index (`Peer::keep_alive_at`, `Peer::connect_at`),
        // moves past `now`, and the coordinator waits for it or for a
        // signal, such as the lane's of a packet the peer sent meanwhile.
        // Until the coordinator takes the CONNECT, the CONNECT deadline is
        // the peer's and is judged the same way; a packet the transport
        // has recorded heard is the CONNECT, received, and defers it too,
        // in the input lane or about to be. Once taken, the deadline is
        // the broker's budget from the take, deferred by nothing.
        let started = self.started;
        #[cfg(any(test, feature = "test-hooks"))]
        let judged = expired;
        let expired = expired.filter(|&code| match code {
            "keep_alive" => !self
                .peers
                .get_mut(&generation)
                .is_some_and(|p| p.keep_alive_waits(last_heard_or_pkt, heard_mark, now, started)),
            "connect_deadline" => !self.peers.get_mut(&generation).is_some_and(|p| {
                !p.connect_taken()
                    && (heard_mark != 0 || p.io.may_have_heard_since(heard_mark))
                    && (p.read_grace(p.created_instant(started), now, started)
                        || p.io.heard_mark() != heard_mark)
            }),
            _ => true,
        });
        // A deadline deferred for the transport to read is armed past
        // `now` (tests: `Runtime::check_deferrals`).
        #[cfg(any(test, feature = "test-hooks"))]
        if expired.is_none()
            && let Some(code) = judged
        {
            let kind = if code == "keep_alive" {
                PeerDeadline::KeepAlive
            } else {
                PeerDeadline::Connect
            };
            wait_bound::deferred(wait_bound::Deferral::Peer(generation, kind, now));
        }
        // A CONNECT taken is decided at the start of the turn its budget
        // ends in (`expire_overdue_connects`); a direct call decides it the
        // same way, both phases at once.
        if expired == Some("connect_deadline")
            && self.peers.get(&generation).is_some_and(Peer::connect_taken)
        {
            let after = self.expire_taken_connect(generation, now)?;
            return self.after_connect_expiry(after.into_iter().collect());
        }
        if let Some(code) = expired {
            self.close_decided(generation, code)?;
        }
        Ok(())
    }
}
