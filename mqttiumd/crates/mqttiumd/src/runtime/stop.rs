//! How long the stop waits: as long as it advances.
//!
//! The stop is a sequence of phases, each of which waits for something: the
//! accept threads, the clients, their transports, and the writer. What it takes grows with the clients and with the medium, so no
//! total tells a long stop from a stuck one. Every phase asks the same
//! question here (`StopWait::goes_on`): was a step completed in the last
//! `mqttiumd_stop_timeout`?
//!
//! A step is something that cannot happen twice in one stop: a connection
//! left the table, a command was answered by a commit, 16 MiB of the last
//! image reached the medium. The coordinator's own `progress` counter is
//! not one: it moves on refusals too, and on each retry of an undecided
//! answer, so a store that refuses everything would hold the stop for
//! ever. The steps of a stop are finite, so it always ends.

use super::*;
use crate::service_manager::ServiceManager;
use crate::wake::StopWaiter;
use mqttiumd_store_api::progress::Progress;

/// The time between two `shutdown_progress` records.
const REPORT_INTERVAL: Duration = Duration::from_secs(5);

/// What a phase is given when there is nothing more to wait for: enough for
/// a thread that is not held to end.
const LOOK: Duration = Duration::from_secs(1);

/// What the stop waits for, in this order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StopPhase {
    /// The accept threads.
    Listeners,
    /// The connections to leave the table, and the ends of sessions and the
    /// commands already accepted to be committed.
    Clients,
    /// The transports of the connections closed, and the boot-time timer.
    Transports,
    /// The writer: what it accepted, then its last image.
    Writer,
}

impl StopPhase {
    const fn name(self) -> &'static str {
        match self {
            Self::Listeners => "listeners",
            Self::Clients => "clients",
            Self::Transports => "transports",
            Self::Writer => "writer",
        }
    }
}

/// The one wait of a stop, handed from phase to phase.
pub(crate) struct StopWait {
    bound: Duration,
    events: Events,
    manager: ServiceManager,
    asked: StopWaiter,
    /// The requests to stop already answered: those of before the first
    /// phase by the stop itself, the others by a report.
    answered: u64,
    /// The first phase has begun.
    stopping: bool,
    phase: StopPhase,
    steps: u64,
    last_step: Instant,
    reported: Instant,
    /// What the writer completes from the signal on, whatever the phase
    /// waits for (`Writer::ending`).
    store: Progress,
    /// Its steps when the phase began or last advanced.
    store_then: u64,
    /// The store is stuck as long as its steps are these.
    stuck_at: Option<u64>,
    /// How long the service manager was last told to wait.
    told: Duration,
    given_up: bool,
}

impl StopWait {
    /// The wait of a run that began to stop: `asked` counts the requests to
    /// stop it receives.
    pub(crate) fn new(
        bound: Duration,
        events: Events,
        manager: ServiceManager,
        asked: StopWaiter,
    ) -> Self {
        let now = Instant::now();
        Self {
            bound,
            events,
            manager,
            answered: 0,
            asked,
            stopping: false,
            phase: StopPhase::Listeners,
            steps: 0,
            last_step: now,
            reported: now,
            store: Progress::default(),
            store_then: 0,
            stuck_at: None,
            told: Duration::ZERO,
            given_up: false,
        }
    }

    /// The wait of a run nobody else stops.
    #[cfg(test)]
    pub(crate) fn for_test(events: &Events, bound: Duration) -> Self {
        Self::new(
            bound,
            events.clone(),
            ServiceManager::default(),
            StopWaiter::default(),
        )
    }

    /// The requests to stop signal `wake` from now on.
    pub(super) fn install(&self, wake: &crate::wake::Wake) {
        self.asked.install(wake);
    }

    /// The steps of the run's store are those of `writer`. The store of the
    /// coordinator's own thread has none: it cannot be silent.
    pub(super) fn follow(&mut self, writer: &StoreHandle<'_>) {
        if let StoreHandle::Threaded(writer) = writer {
            self.store = writer.ending.clone();
        }
    }

    /// The steps of the store counted so far.
    #[cfg(test)]
    pub(crate) fn store_steps(&self) -> u64 {
        self.store.steps()
    }

    pub(super) fn manager(&self) -> &ServiceManager {
        &self.manager
    }

    /// `phase` begins, with a whole bound: a transport that hangs does not
    /// cost the writer its image.
    pub(crate) fn enter(&mut self, phase: StopPhase) {
        self.enter_at(phase, Instant::now());
    }

    fn enter_at(&mut self, phase: StopPhase, now: Instant) {
        if !self.stopping {
            self.stopping = true;
            self.answered = self.asked.asked();
            self.manager.stopping();
        }
        self.phase = phase;
        self.steps = 0;
        self.reported = now;
        self.advanced_at(now);
    }

    /// The phase waits a whole bound from `now`, and the manager is told.
    fn advanced_at(&mut self, now: Instant) {
        self.last_step = now;
        self.store_then = self.store.steps();
        self.tell();
    }

    fn tell(&mut self) {
        self.told = self.allowed();
        self.manager.extend(self.told);
    }

    /// The phase was given up while it waited for the store. A dead medium
    /// costs one bound: the phases that wait for it as well are given a
    /// look, as long as the writer completes nothing more than it had when
    /// this one last advanced. A writer that refused everything, or that
    /// moves again, is not stuck, and they have their whole bound.
    pub(crate) fn store_is_silent(&mut self) {
        self.stuck_at = Some(self.store_then);
    }

    /// A phase ended with something left that the journal reports unknown:
    /// the stop goes on, and is not a clean one whatever the next do.
    pub(crate) fn given_up(&mut self) {
        self.given_up = true;
    }

    /// Whether no phase was given up so far.
    pub(super) fn is_clean(&self) -> bool {
        !self.given_up
    }

    fn allowed(&self) -> Duration {
        let look = match self.phase {
            // An accept thread waits for the one connection that ends it,
            // and holds nothing of a client or of the store.
            StopPhase::Listeners => true,
            StopPhase::Clients | StopPhase::Transports => false,
            StopPhase::Writer => self.stuck_at == Some(self.store.steps()),
        };
        if look {
            self.bound.min(LOOK)
        } else {
            self.bound
        }
    }

    /// Whether the phase still waits. `steps` is how many it completed so
    /// far, `left` how much it still waits for, which the operator reads.
    pub(crate) fn goes_on(&mut self, steps: u64, left: usize) -> bool {
        self.goes_on_at(steps, left, Instant::now())
    }

    fn goes_on_at(&mut self, steps: u64, left: usize, now: Instant) -> bool {
        if steps > self.steps {
            self.steps = steps;
            self.advanced_at(now);
        } else if self.allowed() > self.told {
            // The store moves again.
            self.tell();
        }
        let quiet = now.saturating_duration_since(self.last_step);
        let asked = self.asked.asked();
        // Another request to stop shortens nothing: it is often the same
        // one, delivered twice. It is answered by a report at once.
        if asked > self.answered || now.saturating_duration_since(self.reported) >= REPORT_INTERVAL
        {
            self.answered = self.answered.max(asked);
            self.reported = now;
            let _ = self.events.emit(
                "shutdown_progress",
                json!({"details": {
                    "phase": self.phase.name(),
                    "left": left,
                    "steps": self.steps,
                    "since_last_step_ms": u64::try_from(quiet.as_millis()).unwrap_or(u64::MAX),
                }}),
            );
        }
        quiet < self.allowed()
    }
}

/// What a stop still waits for from the clients: the connections in the
/// table, and everything their closes left to do.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LeftAtStop {
    peers: usize,
    /// Each thing to do counts once, wherever it is on its way.
    things: usize,
    /// What goes with one of these for a time: the deadline of a command, what
    /// the core keeps of it, its effects, the request of a CONNECT.
    beside: usize,
}

impl LeftAtStop {
    pub(crate) fn total(self) -> usize {
        self.peers + self.things + self.beside
    }

    /// Whether the connections are all that is left.
    fn only_peers(self) -> bool {
        self.things + self.beside == 0
    }

    /// What a step makes fewer. One thing becomes another on its way (a
    /// connection an end, an end a command), so only their sum tells what is
    /// done; and it may bring several beside it, which must not hide that
    /// another is.
    pub(crate) fn steps(self) -> [usize; 3] {
        [self.peers, self.peers + self.things, self.total()]
    }
}

/// The steps of a phase counted by what is left of each thing it waits for:
/// one when there is less of any of them than there ever was. What comes
/// back (an end refused and issued again) counts at most once.
#[derive(Debug)]
pub(crate) struct Fewest<const N: usize> {
    fewest: [usize; N],
    steps: u64,
}

impl<const N: usize> Fewest<N> {
    pub(crate) const fn new() -> Self {
        Self {
            fewest: [usize::MAX; N],
            steps: 0,
        }
    }

    /// The steps so far, with `left` now.
    pub(crate) fn steps(&mut self, left: [usize; N]) -> u64 {
        let mut fewer = false;
        for (fewest, left) in self.fewest.iter_mut().zip(left) {
            if left < *fewest {
                *fewest = left;
                fewer = true;
            }
        }
        self.steps += u64::from(fewer);
        self.steps
    }
}

impl Runtime<'_> {
    /// Orderly process shutdown closes the transports first, then commits
    /// the ends the next start could not find by itself and the commands
    /// already accepted, for as long as it advances (`StopWait`). An
    /// unresolved command remains uncertain; startup has its durable policy.
    pub(super) fn shutdown_sessions(&mut self, wait: &mut StopWait) -> Result<(), Failure> {
        let closed = self.close_sessions(wait);
        // Whatever ended the phase, ends may be left uncommitted.
        if closed.is_err() {
            wait.given_up();
        }
        closed
    }

    pub(super) fn close_sessions(&mut self, wait: &mut StopWait) -> Result<(), Failure> {
        if self.owner.is_recovering() {
            return Ok(());
        }
        wait.enter(StopPhase::Clients);
        let mut fewest = Fewest::new();
        self.stopping = true;
        self.anchor.forget_deferral();
        self.leave_waiting_ends();
        // The next start publishes the Wills, armed and pending: a page
        // already asked for is the last one read.
        self.owner.set_will_gated(true);
        let mut generations: Vec<_> = self.peers.keys().copied().collect();
        generations.sort_unstable();
        // Before the first close, which may drain the inputs: every
        // CONNECT taken and unanswered, past its budget or not, is latched
        // terminal: by a decoded packet of its prefix when one decides the
        // close (record 0076: a DISCONNECT's expiry and Will decision kept),
        // otherwise with the stop's own facts, closed `shutdown`. The stop
        // offers nothing: no busy answer, no CONNACK from a drain nested in
        // a close; the budget's cutoff belongs to serving turns. A
        // committed open is reconciled as at any close (record 0071).
        for &generation in &generations {
            if self
                .peers
                .get(&generation)
                .is_some_and(|peer| peer.connect_taken() && !peer.served())
                && !self.peer_terminal(generation)
            {
                match self.decoded_prefix_decision(generation) {
                    Some((_, decision)) => self.latch_prefix_decision(generation, decision)?,
                    None => self
                        .latch_close_facts(generation, "shutdown", None)
                        .map(drop)?,
                }
            }
        }
        for generation in generations {
            self.close_decided(generation, "shutdown")?;
        }
        // Completion also needs the answer of a control-lane barrier sent
        // while everything else was complete and that stayed so: the writer
        // answers the lane in order, so every lifecycle answer to a request
        // queued before it (a resolution still executing included) has then
        // reached the owner, which absorbed it or stopped on it. Its target
        // count of barrier answers, and whether it is still valid.
        let mut barrier: Option<(u64, bool)> = None;
        let mut barriers_sent = self.control_barriers_answered;
        let mut peers_reported = false;
        loop {
            self.writer_results()?;
            self.connections()?;
            self.due_deadlines()?;
            self.drain_inputs()?;
            self.dispatch()?;
            // A peer still in the table has not finished its close: its
            // session end (a DISCONNECT's expiry override included) is
            // queued only when it does. Completion waits for it.
            let left = self.left_at_stop();
            let settled = left.only_peers();
            if settled && !self.peers.is_empty() && !peers_reported {
                peers_reported = true;
                self.events
                    .emit(
                        "shutdown_peers_retiring",
                        json!({"details": {"peers": self.peers.len()}}),
                    )
                    .map_err(event_failure)?;
            }
            let complete = left.total() == 0;
            let answered =
                barrier.is_some_and(|(target, _)| self.control_barriers_answered >= target);
            let mut barrier_holds = false;
            if !complete {
                match &mut barrier {
                    Some(_) if answered => barrier = None,
                    Some((_, valid)) => *valid = false,
                    None => {}
                }
            } else {
                match barrier {
                    Some((_, true)) if answered => barrier_holds = true,
                    Some(_) if answered => barrier = None,
                    Some(_) => {}
                    None if self.anchor_the_stop()? => {}
                    None => match self.writer.try_send_control(ControlRequest::Barrier) {
                        Ok(()) => {
                            barriers_sent += 1;
                            barrier = Some((barriers_sent, true));
                            self.events
                                .emit(
                                    "shutdown_control_barrier",
                                    json!({"details": {"barrier": barriers_sent}}),
                                )
                                .map_err(event_failure)?;
                        }
                        Err(TrySendError::Full(_)) => {}
                        Err(TrySendError::Disconnected(_)) => {
                            return Err(Failure::plain("writer_control_disconnected"));
                        }
                    },
                }
            }
            if complete && barrier_holds {
                // Every answer to a request before the barrier was read and
                // its input disposed of: every reply permit is back.
                #[cfg(test)]
                assert!(
                    self.reply_permits_all_free(),
                    "reply permits held at a completed shutdown"
                );
                self.events
                    .emit(
                        "session_shutdown_completed",
                        json!({
                            "details": {
                                "persistent_sessions": self
                                    .sessions
                                    .values()
                                    .filter(|held| held.expiry != SessionExpiry::OnDisconnect)
                                    .count(),
                                "owner_bindings": self.owner.session_status().bindings,
                            },
                        }),
                    )
                    .map_err(event_failure)?;
                return Ok(());
            }
            if !wait.goes_on(fewest.steps(left.steps()), left.total()) {
                // The store of this thread answers when it is asked.
                if !self.writer.is_direct()
                    && (barrier.is_some()
                        || !self.inflight.is_empty()
                        || !self.lifecycle_inflight.is_empty()
                        || !self.stored_reads.in_flight.is_empty()
                        || self.will_reads.is_some()
                        || self.anchor.asked())
                {
                    wait.store_is_silent();
                }
                let status = self.owner.session_status();
                let mut fields = json!({
                    "details": {
                        "code": "pending_or_unknown",
                        "phase": "Shutdown",
                        "lifecycle_pending": status.lifecycle_pending,
                        "retired_flights": status.retired_flights,
                        "in_flight": self.inflight.len()+self.lifecycle_inflight.len(),
                        "closing_inputs": self.closing_inputs.len() + self.lifecycle.closes_waiting(),
                        "control_barrier_pending": barrier.is_some(),
                        "peers": self.peers.len(),
                    },
                });
                if let Some((pending, _)) = self.owner.lifecycle_dispatch() {
                    fields["operation"] = operation(pending);
                }
                self.events
                    .emit("shutdown_incomplete", fields)
                    .map_err(event_failure)?;
                return Err(Failure::plain("shutdown_incomplete"));
            }
            // The single-owner mode drives partial writes, terminal
            // receipts and closes meanwhile.
            crate::net::pause(Duration::from_millis(1));
        }
    }

    /// The clients' phase of a stop that waits `bound` for a step.
    #[cfg(test)]
    pub(crate) fn shutdown_within(&mut self, bound: Duration) -> Result<(), Failure> {
        self.shutdown_sessions(&mut self.stop_wait(bound))
    }

    /// A stop that waits `bound` for a step, those of the writer included.
    #[cfg(test)]
    pub(crate) fn stop_wait(&self, bound: Duration) -> StopWait {
        let mut stop = StopWait::for_test(&self.events, bound);
        stop.follow(&self.writer);
        stop
    }

    /// What the stop waits for from the clients: it is done once nothing is
    /// left.
    pub(super) fn left_at_stop(&self) -> LeftAtStop {
        let status = self.owner.session_status();
        // The Wills that wait to be read again are the next start's.
        let retry = self.owner.will_retry();
        let timers = self
            .timers
            .iter()
            .filter(|(token, _)| Some(*token) != retry);
        let things = self.sessions.unsettled()
            + self.inputs.total()
            + self.pending_work.len()
            + self.ack_inputs.len()
            + self.deferred_packets()
            + self.closing_inputs.len()
            + self.terminal_inputs.len()
            + self.control_inputs.len()
            + self.lifecycle.len()
            + self.lifecycle_inflight.len()
            + self.inflight.len()
            + self.stored_reads.in_flight.len()
            + usize::from(self.will_reads.is_some())
            + usize::from(self.anchor.asked())
            + self.frames.len();
        let beside = usize::from(status.lifecycle_pending)
            + status.retired_flights
            + self.owner.releases_requested()
            + self.owner.outbox().len()
            + self.session_requests.len()
            + timers.count();
        LeftAtStop {
            peers: self.peers.len(),
            things,
            beside,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    const BOUND: Duration = Duration::from_secs(60);
    const INSTANT: Duration = Duration::from_millis(1);

    struct Stopping {
        wait: StopWait,
        asked: StopWaiter,
        journal: std::path::PathBuf,
        now: Instant,
    }

    fn stopping(name: &str) -> Stopping {
        let journal =
            std::env::temp_dir().join(format!("mqttiumd-stop-{name}-{}", std::process::id()));
        let _ = std::fs::remove_file(&journal);
        let asked = StopWaiter::default();
        asked.stop(&AtomicBool::new(false));
        let wait = StopWait::new(
            BOUND,
            Events::open(&journal).unwrap(),
            ServiceManager::default(),
            asked.clone(),
        );
        Stopping {
            wait,
            asked,
            journal,
            now: Instant::now(),
        }
    }

    impl Stopping {
        fn enter(&mut self, phase: StopPhase) {
            self.wait.enter_at(phase, self.now);
        }

        fn goes_on_after(&mut self, time: Duration, steps: u64) -> bool {
            self.now += time;
            self.wait.goes_on_at(steps, 7, self.now)
        }

        fn reports(&self) -> Vec<serde_json::Value> {
            std::fs::read_to_string(&self.journal)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|record| record["kind"] == "shutdown_progress")
                .map(|record| record["details"].clone())
                .collect()
        }
    }

    impl Drop for Stopping {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.journal);
        }
    }

    /// Ten bounds long, and it goes on: a step came just before each. Then
    /// none, and it is given up at the bound, not before.
    #[test]
    fn a_phase_goes_on_as_long_as_it_advances() {
        let mut stop = stopping("advances");
        stop.enter(StopPhase::Clients);
        for step in 1..=10 {
            assert!(stop.goes_on_after(BOUND - INSTANT, step), "step {step}");
        }
        assert!(stop.goes_on_after(BOUND - INSTANT, 10));
        assert!(!stop.goes_on_after(INSTANT, 10));
        // The next phase starts with a whole bound.
        stop.enter(StopPhase::Transports);
        assert!(stop.goes_on_after(BOUND - INSTANT, 0));
        assert!(!stop.goes_on_after(INSTANT, 0));
    }

    /// A store that completed no step for a bound costs one bound: the
    /// phases that wait for it as well are given a look, renewed by a step
    /// of their own, and the transports, which do not wait for it, keep
    /// theirs. Once it completes something, they have their bound again.
    #[test]
    fn a_stuck_store_costs_one_bound() {
        let mut stop = stopping("stuck");
        let store = Progress::default();
        stop.wait.store = store.clone();
        store.completed();
        stop.enter(StopPhase::Clients);
        assert!(!stop.goes_on_after(BOUND, 0));
        stop.wait.store_is_silent();
        stop.enter(StopPhase::Transports);
        assert!(stop.goes_on_after(BOUND - INSTANT, 0));
        stop.enter(StopPhase::Writer);
        assert!(stop.goes_on_after(LOOK - INSTANT, 0));
        assert!(stop.goes_on_after(LOOK - INSTANT, 1), "a step of its own");
        assert!(!stop.goes_on_after(LOOK, 1));
        stop.enter(StopPhase::Writer);
        assert!(stop.goes_on_after(LOOK - INSTANT, 0));
        store.completed();
        assert!(stop.goes_on_after(BOUND - LOOK, 0), "it moves again");
        assert!(!stop.goes_on_after(INSTANT, 0), "a bound from the start");
    }

    /// A phase given up while the writer answered, by refusals only for
    /// instance, says nothing of the medium: the next phases have their
    /// bound.
    #[test]
    fn a_store_that_answers_is_not_stuck() {
        let mut stop = stopping("answers");
        let store = Progress::default();
        stop.wait.store = store.clone();
        stop.enter(StopPhase::Clients);
        assert!(stop.goes_on_after(BOUND - INSTANT, 0));
        store.completed();
        assert!(!stop.goes_on_after(INSTANT, 0));
        stop.wait.store_is_silent();
        stop.enter(StopPhase::Writer);
        assert!(stop.goes_on_after(BOUND - INSTANT, 0));
        assert!(!stop.goes_on_after(INSTANT, 0));
    }

    /// The operator reads where the stop is every five seconds, and at once
    /// when another signal asks; that signal shortens nothing.
    #[test]
    fn a_second_signal_is_answered_and_shortens_nothing() {
        let mut stop = stopping("asked");
        stop.enter(StopPhase::Writer);
        assert!(stop.goes_on_after(REPORT_INTERVAL - INSTANT, 0));
        assert!(stop.reports().is_empty(), "the first signal is the stop");
        stop.asked.stop(&AtomicBool::new(true));
        stop.asked.stop(&AtomicBool::new(true));
        assert!(stop.goes_on_after(Duration::ZERO, 3));
        assert!(stop.goes_on_after(Duration::ZERO, 3));
        assert_eq!(
            stop.reports(),
            [json!({"phase": "writer", "left": 7, "steps": 3, "since_last_step_ms": 0})]
        );
        assert!(stop.goes_on_after(REPORT_INTERVAL, 3));
        assert_eq!(stop.reports().len(), 2);
        assert_eq!(stop.reports()[1]["since_last_step_ms"], 5_000);
        assert!(stop.goes_on_after(BOUND - REPORT_INTERVAL - INSTANT, 3));
        assert!(!stop.goes_on_after(INSTANT, 3));
    }

    /// Ends refused and issued again for ever are no progress.
    #[test]
    fn what_comes_back_is_counted_at_most_once() {
        let mut fewest = Fewest::new();
        assert_eq!(fewest.steps([4, 9]), 1, "what the phase starts with");
        for _ in 0..100 {
            fewest.steps([3, 9]);
            fewest.steps([4, 9]);
        }
        assert_eq!(fewest.steps([4, 9]), 2);
        assert_eq!(fewest.steps([4, 8]), 3);
        assert_eq!(fewest.steps([0, 0]), 4);
    }
}
