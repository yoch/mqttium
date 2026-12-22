//! One seed of a campaign: its run, the oracles, the reopen, the
//! transitions it reached; and the campaigns themselves.
use super::*;
use mqttiumd_store_api::{DurableState, SessionState};

/// A defect planted for a whole seed: each oracle is shown to bite on one.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(in super::super) enum Mutant {
    None,
    /// An undecided lifecycle answer is applied as a refusal.
    UndecidedAsRefused,
    /// The journal's `stopped` record fails to be written.
    StoppedWriteFails,
    /// The first QoS 1 PUBLISH handed to a transport is lost on the wire
    /// while reported written.
    LoseQos1Publish,
    /// Every PUBLISH is written with DUP cleared, a redelivery included.
    ClearDup,
    /// The first QoS 1 PUBLISH is written after the next one.
    ReorderQos1,
    /// The first QoS 1 PUBLISH is written twice in a row.
    DoubleQos1,
    /// A copy of the first QoS 1 PUBLISH follows the next CONNACK.
    MisrouteQos1,
    /// The hand-over of a QoS 1 PUBLISH panics.
    PanicOnQos1,
    /// In the reopen run only, the first QoS 1 PUBLISH is lost on the
    /// wire while reported written.
    LoseQos1AtReopen,
    /// Every retained message sent to a new subscription is lost on the
    /// wire while reported written.
    LoseRetained,
    /// The broker's session clock stands still while the schedule moves
    /// it: no session or message ever expires.
    SessionClockStopped,
    /// The pop of a work turn leaves its session's once-only flag set
    /// (model `MReadyWork`, `mut-keep-flag-after-pop`).
    KeepWorkFlagAfterPop,
}

/// The named transitions a campaign records per seed.
pub(super) const TRANSITIONS: [&str; 38] = [
    "group of more than one committed",
    "undecided answer",
    "resolution applied",
    "connect deadline fired",
    "session present",
    "takeover",
    "will published",
    "redelivery after resume",
    "qos1 delivered",
    "no matching subscribers",
    "stored at stop",
    "capacity refusal applied",
    "ack routed to a shard",
    "shard panic reported",
    "time advanced while serving",
    "reopen resumed a session",
    "redelivered with DUP",
    "held input released",
    "packet lost with its connection",
    "publication sent before the last one's answer",
    "publication sent, a subscriber's quota full",
    "delivery read, a later one waiting for the quota",
    "refused admission result, a later publication sent",
    "inline claims held",
    "publication sent behind a held inline claim",
    "held inline claim released",
    "delivery read while an inline claim is held",
    "acknowledged, then left",
    "resumed after an acknowledgement known to the broker",
    "qos2 delivered",
    "left owing a PUBACK or PUBREC",
    "left owing a PUBCOMP",
    "PUBREL sent again on resume",
    "publisher resumed before its PUBREC",
    "publisher resumed after its PUBREC",
    "packet id reused after its exchange completed",
    "a resolution's answer lost",
    "retained value read on subscribe",
];

/// What one seed did.
pub(super) struct SeedOutcome {
    pub(super) seed: u64,
    /// The schedules executed: the run, then its reopen if it ran.
    pub(super) executed: Vec<String>,
    /// For each run, who set each actor's wake around each executed line
    /// (`World::wake_notes`): what a divergence of two runs is read with.
    pub(super) wakes: Vec<Vec<String>>,
    /// The first failed line, a panic or an oracle's violation.
    pub(super) failures: Vec<String>,
    pub(super) transitions: BTreeSet<&'static str>,
    pub(super) faults: Vec<String>,
    /// What the store held at the stop, before the reopen: the payloads
    /// of each client id's obligations, and the payloads of those claimed
    /// (sent, or whose PUBREL is due).
    pub(super) stored_at_stop: BTreeMap<String, Vec<String>>,
    pub(super) claimed_at_stop: BTreeSet<String>,
}

/// Clears what a seed planted on this thread.
struct Planted;

impl Drop for Planted {
    fn drop(&mut self) {
        LIFECYCLE_FAULT.with(|planted| planted.borrow_mut().take());
        STORE_FAULT.with(|planted| planted.borrow_mut().take());
        STORE_FAULT_FIRED.with(|fired| fired.borrow_mut().clear());
        WRITER_STEPS.with(|seam| seam.borrow_mut().take());
        super::super::super::UNDECIDED_LIFECYCLE_AS_REFUSED.with(|planted| planted.set(false));
        crate::net::LOSE_NEXT_QOS1_PUBLISH.with(|planted| planted.set(false));
        crate::net::CLEAR_DUP.with(|planted| planted.set(false));
        crate::net::LOSE_RETAINED_PUBLISH.with(|planted| planted.set(false));
        crate::net::REORDER_QOS1.with(|planted| planted.set(false));
        crate::net::DOUBLE_QOS1.with(|planted| planted.set(false));
        crate::net::MISROUTE_QOS1.with(|planted| planted.set(false));
        crate::net::PANIC_ON_QOS1.with(|planted| planted.set(false));
        crate::net::HELD_QOS1.with(|held| held.borrow_mut().take());
        super::SESSION_CLOCK.with(|clock| clock.borrow_mut().take());
        super::SESSION_CLOCK_STOPPED.with(|stopped| stopped.set(false));
        crate::runtime::KEEP_WORK_FLAG_AFTER_POP.with(|planted| planted.set(false));
        crate::writer::GROUP_OF_ONE.with(|single| single.set(false));
    }
}

fn plant(mutant: Mutant, world: &Shared) {
    match mutant {
        Mutant::None | Mutant::LoseQos1AtReopen => {}
        Mutant::SessionClockStopped => super::SESSION_CLOCK_STOPPED.with(|s| s.set(true)),
        Mutant::KeepWorkFlagAfterPop => {
            crate::runtime::KEEP_WORK_FLAG_AFTER_POP.with(|planted| planted.set(true));
        }
        Mutant::ReorderQos1 => crate::net::REORDER_QOS1.with(|planted| planted.set(true)),
        Mutant::DoubleQos1 => crate::net::DOUBLE_QOS1.with(|planted| planted.set(true)),
        Mutant::MisrouteQos1 => crate::net::MISROUTE_QOS1.with(|planted| planted.set(true)),
        Mutant::PanicOnQos1 => crate::net::PANIC_ON_QOS1.with(|planted| planted.set(true)),
        Mutant::UndecidedAsRefused => {
            super::super::super::UNDECIDED_LIFECYCLE_AS_REFUSED.with(|planted| planted.set(true));
        }
        Mutant::StoppedWriteFails => world.borrow().events.fail_next_write_for_test("stopped"),
        Mutant::ClearDup => crate::net::CLEAR_DUP.with(|planted| planted.set(true)),
        Mutant::LoseRetained => {
            crate::net::LOSE_RETAINED_PUBLISH.with(|planted| planted.set(true));
        }
        Mutant::LoseQos1Publish => {
            crate::net::LOSE_NEXT_QOS1_PUBLISH.with(|planted| planted.set(true))
        }
    }
}

/// One run, generated from `seed` or, given `kept`, replayed from it.
struct Run {
    world: Shared,
    wire: SharedWire,
    result: Result<(), String>,
    executed: String,
    wakes: Vec<String>,
}

fn one_run(
    dir: &Path,
    spec: Spec,
    seed: u64,
    kept: Option<&str>,
    (reopen, carried): (&[String], Wire),
    mutant: Mutant,
) -> Run {
    let wire: SharedWire = Rc::new(RefCell::new(carried));
    let header = Generator::header(&spec, seed);
    let schedule = kept.unwrap_or(&header).to_owned();
    let world = world(dir, &schedule);
    watch_commits(&wire);
    plant(mutant, &world);
    if kept.is_none() {
        world.borrow_mut().feed = Some(feed(Generator::new(spec, seed, &wire, reopen)));
    }
    let actions = actions(&wire);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        try_run(&world, &schedule, &actions)
    }))
    .unwrap_or_else(|panic| {
        let text = panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_default();
        Err(format!("panic: {text}"))
    });
    world.borrow_mut().feed = None;
    // A lifecycle fault fires once, in the run that planted it, or never.
    let unfired = LIFECYCLE_FAULT.with(|planted| planted.borrow_mut().take());
    STORE_FAULT.with(|planted| planted.borrow_mut().take());
    {
        let mut wire = wire.borrow_mut();
        wire.store_fired = STORE_FAULT_FIRED
            .with(|fired| std::mem::take(&mut *fired.borrow_mut()))
            .into_iter()
            .map(|(fired, _)| fired)
            .collect();
        let planted: Vec<String> = wire
            .planted
            .iter()
            .filter(|p| p.starts_with("lose-answer") || p.starts_with("withhold"))
            .cloned()
            .collect();
        if unfired.is_none() {
            wire.fired.extend(planted);
        }
    }
    let executed = world.borrow().executed_text();
    let wakes = world.borrow().wake_notes();
    Run {
        world,
        wire,
        result,
        executed,
        wakes,
    }
}

/// The seed of the reopen run of `seed`.
fn reopen_seed(seed: u64) -> u64 {
    seed ^ 0x5eed_0f2e_0e4e
}

/// Runs `seed` of `spec` with `mutant`: the generated run, its oracles,
/// then, when it stopped cleanly, the reopen of its store and the oracles
/// of that run.
pub(super) fn run_seed(spec: Spec, seed: u64, mutant: Mutant) -> SeedOutcome {
    let _planted = Planted;
    if spec.family == Family::Expiry {
        super::install_session_clock();
    }
    crate::writer::GROUP_OF_ONE.with(|single| single.set(spec.single));
    let dir = Directory::new("campaign");
    let mut outcome = SeedOutcome {
        seed,
        executed: Vec::new(),
        wakes: Vec::new(),
        failures: Vec::new(),
        transitions: BTreeSet::new(),
        faults: Vec::new(),
        stored_at_stop: BTreeMap::new(),
        claimed_at_stop: BTreeSet::new(),
    };
    let run = one_run(&dir.0, spec, seed, None, (&[], Wire::default()), mutant);
    outcome.executed.push(run.executed.clone());
    outcome.wakes.push(run.wakes.clone());
    judge(&run, &dir.0, &mut outcome);
    // A probe's copy of the journal of the run.
    if let Some(path) = std::env::var_os("MQTTIUMD_CAMPAIGN_JOURNAL") {
        let _ = std::fs::copy(dir.0.join("events.jsonl"), path);
    }
    let stopped_clean = run.result.is_ok() && run.world.borrow().stop_result.is_some();
    let early_stop = run.wire.borrow().early_stop;
    let mut carried = run.wire.borrow().carried();
    // The replay's stop is crash-like: it leaves out the product's
    // `shutdown_sessions`, whose orderly stop reports itself incomplete
    // while a session end is owed (ADR 0071 section 4). A session end not
    // committed by an early stop, its answer undecided or its command not
    // yet issued, is lost; the reopen re-detaches the session (ADR 0030).
    carried.stopped_end_undecided |= early_stop && end_uncommitted(&journal(&dir.0));
    drop(run);
    if !stopped_clean {
        return outcome;
    }
    // Session time passes while the broker is stopped: none, a little,
    // or more than every interval of the run.
    if spec.family == Family::Expiry {
        let seconds = [0, 3, 100_000][Rng::new(reopen_seed(seed)).below(3)];
        if let Err(error) = downtime(&mut carried, seconds) {
            outcome.failures.push(error);
            return outcome;
        }
    }
    // The reopen: each persistent session the store holds resumes.
    let Ok(state) = mqttiumd_store_sqlite::SqliteStore::inspect(&dir.0.join("store.sqlite")) else {
        outcome
            .failures
            .push("the store cannot be inspected after the stop".into());
        return outcome;
    };
    outcome.stored_at_stop = stored_payloads(&state);
    outcome.claimed_at_stop = state
        .outbound
        .keys()
        .filter_map(|delivery| {
            let publication = state.publications.get(&delivery.publication)?;
            let payload = state.payloads.get(&publication.payload)?;
            Some(String::from_utf8_lossy(payload.bytes.as_slice()).into_owned())
        })
        .collect();
    // The expiry family resumes some of its sessions, maybe none: the
    // others stay offline through the reopen, which must end them.
    let ids = if spec.family == Family::Expiry {
        let mut draw = Rng::new(reopen_seed(seed) ^ 0x1d5);
        active_ids(&state)
            .into_iter()
            .filter(|_| draw.chance(1, 2))
            .collect()
    } else {
        persistent_ids(&state)
    };
    if ids.is_empty() && spec.family != Family::Expiry {
        return outcome;
    }
    let reopen = Spec {
        family: Family::Reopen,
        k: spec.k,
        faults: false,
        undecided: false,
        stops: false,
        single: spec.single,
    };
    let _planted_again = Planted;
    crate::writer::GROUP_OF_ONE.with(|single| single.set(spec.single));
    if mutant == Mutant::LoseQos1AtReopen {
        crate::net::LOSE_NEXT_QOS1_PUBLISH.with(|planted| planted.set(true));
    }
    let run = one_run(
        &dir.0,
        reopen,
        reopen_seed(seed),
        None,
        (&ids, carried),
        Mutant::None,
    );
    outcome.executed.push(run.executed.clone());
    outcome.wakes.push(run.wakes.clone());
    judge(&run, &dir.0, &mut outcome);
    judge_reopen(&run, &state, &mut outcome);
    if spec.family == Family::Expiry {
        expired_left_oracle(&run, &dir.0, &mut outcome);
    }
    outcome
}

/// Moves the session clock `seconds` between a run and its reopen, as a
/// line of the run would.
fn downtime(carried: &mut Wire, seconds: u64) -> Result<(), String> {
    if seconds == 0 {
        return Ok(());
    }
    super::advance_session_clock(seconds)?;
    carried.event += 1;
    carried.advances.push((carried.event, seconds));
    Ok(())
}

/// The client ids of the active sessions, whatever their expiry.
fn active_ids(state: &DurableState) -> Vec<String> {
    state
        .sessions
        .values()
        .filter(|session| {
            session.state == SessionState::Active
                && session.expiry != mqttiumd_contract::session::SessionExpiry::OnDisconnect
        })
        .map(|session| String::from_utf8_lossy(&session.client_id).into_owned())
        .collect()
}

/// Whether the session of `client_id` may have ended by its expiry: one
/// of its connections ended with a finite interval in force (from its
/// CONNECT, or its DISCONNECT) and the session clock moved at least that
/// much after.
pub(super) fn may_have_expired(wire: &Wire, client_id: &str) -> bool {
    handles_of(wire, client_id).iter().any(|(_, handle)| {
        // Ended: left, or ended by the broker (a takeover, a deadline) at
        // any point since its open.
        if handle.left.is_none() && !handle.eof {
            return false;
        }
        let (ended, _) = ended_between(wire, handle);
        let passed = |interval: u32| wire.time_end() - ended >= u64::from(interval);
        // A DISCONNECT of the broker (a takeover) may precede the
        // client's: its interval override is then not taken, and the
        // CONNECT's interval stays in force.
        let ended_by_broker = handle
            .frames
            .iter()
            .any(|(_, frame)| matches!(frame, Frame::Disconnect { .. }));
        match (handle.leave_expiry, handle.finite) {
            (Some(left), Some(finite)) if ended_by_broker => passed(left) || passed(finite),
            (left, finite) => left.or(finite).is_some_and(passed),
        }
    })
}

/// Whether the publication of `payload` may have expired: it has an
/// interval and the session clock moved at least that much after it.
pub(super) fn message_may_have_expired(wire: &Wire, payload: &str) -> bool {
    wire.publications.iter().any(|p| {
        p.payload == payload
            && p.expiry.is_some_and(|interval| {
                wire.time_end() - wire.time_at(p.sent) >= u64::from(interval)
            })
    })
}

/// The bounds, in seconds of the session clock, of when the broker
/// observed the end of `handle`'s connection: from the client's leave
/// (or its open, for an end the broker chose), to the step at which the
/// connection was seen gone from the coordinator.
fn ended_between(wire: &Wire, handle: &Handle) -> (u64, Option<u64>) {
    let opened = handle.open.map(|(_, _, at)| at).unwrap_or_default();
    // A leave stamped after the end read is the reopen's carried stop.
    let from = match (handle.left, handle.eof_at) {
        (Some(left), Some(eof)) if left > eof => opened,
        (Some(left), _) => left,
        (None, _) => opened,
    };
    (
        wire.time_at(from),
        handle.gone_at.map(|at| wire.time_at(at)),
    )
}

/// Session and message expiry (MQTT-3.1.2-23, MQTT-3.3.2-5, MQTT-3.3.2-6;
/// ADR 0030, ADR 0033), on the wire, the session clock's moves known:
/// - a resume certainly past the deadline of the session it would resume
///   gets Session Present 0, one certainly before it gets 1;
/// - a connection that got Session Present 0 reads no PUBLISH it did not
///   subscribe for itself;
/// - a PUBLISH carries a Message Expiry Interval if and only if its
///   publication did, never larger than what is left of it nor smaller,
///   and a new PUBLISH is never written once its message expired.
pub(super) fn expiry_oracle(
    wire: &Wire,
    violations: &mut Vec<String>,
    reached: &mut BTreeSet<&'static str>,
) {
    for (name, handle) in &wire.handles {
        let (Some((clean, _, opened)), Some((0, present, answered))) =
            (handle.open, handle.connack)
        else {
            continue;
        };
        let handles = handles_of(wire, &handle.client_id);
        let earlier: Vec<_> = handles
            .iter()
            .filter(|(_, h)| h.open.is_some_and(|(_, _, at)| at < opened))
            .collect();
        // The connection just before it, answered 0x00, with a finite
        // interval in force at its end; no other open between them.
        let Some((prev_name, prev)) = earlier.last() else {
            continue;
        };
        if clean || prev.connack.is_none_or(|(r, _, _)| r != 0) {
            continue;
        }
        let Some(interval) = prev.leave_expiry.or(prev.finite) else {
            continue;
        };
        if prev.leave_expiry.is_some() {
            reached.insert("expiry override in DISCONNECT");
        }
        let interval = u64::from(interval);
        let (ended_from, ended_by) = ended_between(wire, prev);
        let (now_from, now_by) = (wire.time_at(opened), wire.time_at(answered));
        // Certainly expired: the end was observed before the open was
        // sent (else the open may take the session over while attached)
        // and the interval passed by then.
        if let Some(ended_by) = ended_by
            && prev.gone_at.is_some_and(|gone| gone < opened)
            && now_from >= ended_by + interval
        {
            if present
                && wire.stopped_end_undecided
                && handle
                    .open
                    .is_some_and(|(_, _, at)| at > prev.left.unwrap_or_default())
                && name.starts_with('R')
            {
                // Legitimate: the session's end was not committed by the
                // crash-like stop; the reopen re-detaches the session
                // attached at the stop, which can only delay its expiry
                // (ADR 0030, ADR 0071 section 4: the retry intent is
                // volatile, and an orderly stop that still owes the end
                // reports itself incomplete).
                reached.insert("reopen resumed a session whose end was lost at a crash-like stop");
            } else if present {
                violations.push(format!(
                    "{name} resumed {} with Session Present, its session ended by {ended_by}s and expired {interval}s after (open at {now_from}s; {prev_name} before it)",
                    handle.client_id
                ));
            } else {
                reached.insert("session expired before its resume");
            }
        } else if now_by < ended_from + interval && prev.leave_expiry != Some(0) {
            if !present {
                violations.push(format!(
                    "{name} resumed {} without Session Present, its session ended at {ended_from}s or later and expires {interval}s after (answered at {now_by}s; {prev_name} before it)",
                    handle.client_id
                ));
            } else if now_by > ended_from {
                reached.insert("session resumed before its deadline, time moved");
            }
        }
        // A session that expired gives nothing of its own.
        if !present {
            for (read_at, frame) in &handle.frames {
                if let Frame::Publish {
                    payload,
                    retain: false,
                    ..
                } = frame
                    && !wire
                        .subscriptions
                        .iter()
                        .any(|s| &s.handle == name && s.sent < *read_at)
                {
                    violations.push(format!(
                        "{name} got Session Present 0 and read {payload}, subscribed by an earlier session of {}",
                        handle.client_id
                    ));
                }
            }
        }
    }
    for (name, handle) in &wire.handles {
        let opened = handle.open.map(|(_, _, at)| at).unwrap_or_default();
        for (read_at, frame) in &handle.frames {
            let Frame::Publish {
                topic,
                payload,
                dup,
                expiry: remaining,
                ..
            } = frame
            else {
                continue;
            };
            let Some(publication) = wire
                .publications
                .iter()
                .find(|p| &p.payload == payload && &p.topic == topic)
            else {
                continue;
            };
            let Some(interval) = publication.expiry else {
                if remaining.is_some() {
                    violations.push(format!(
                        "{name} read {payload} with a Message Expiry Interval its publisher did not give"
                    ));
                }
                continue;
            };
            let Some(remaining) = *remaining else {
                violations.push(format!(
                    "{name} read {payload} without the Message Expiry Interval {interval} its publisher gave"
                ));
                continue;
            };
            let interval = u64::from(interval);
            let remaining = u64::from(remaining);
            // The reception: after the PUBLISH was sent, before its answer
            // was read or the copy read. The write: after the reception and
            // this connection's open, before the read.
            let received_from = wire.time_at(publication.sent);
            let received_by = wire.time_at(
                publication
                    .acked
                    .map_or(*read_at, |(_, at)| at.min(*read_at)),
            );
            let written_from = received_from.max(wire.time_at(opened));
            let written_by = wire.time_at(*read_at);
            let least_elapsed = written_from.saturating_sub(received_by);
            let most_elapsed = written_by - received_from;
            if remaining > interval.saturating_sub(least_elapsed) {
                violations.push(format!(
                    "{name} read {payload} with {remaining}s of its {interval}s left, though {least_elapsed}s or more had passed (event {read_at})"
                ));
            }
            if remaining < interval.saturating_sub(most_elapsed) {
                violations.push(format!(
                    "{name} read {payload} with {remaining}s of its {interval}s left, though {most_elapsed}s or less had passed (event {read_at})"
                ));
            }
            if !dup && (remaining == 0 || least_elapsed >= interval) {
                violations.push(format!(
                    "{name} read {payload}, a new PUBLISH of a message expired ({least_elapsed}s or more of its {interval}s passed, {remaining}s said left; event {read_at})"
                ));
            }
            if remaining < interval {
                reached.insert("message delivered with less of its interval left");
            }
        }
    }
    // Coverage: a message that may have expired before a subscriber that
    // held a subscription for it read it.
    for publication in &wire.publications {
        if message_may_have_expired(wire, &publication.payload)
            && publication.acked.is_some_and(|(r, _)| r == 0)
        {
            reached.insert("message acknowledged, then its interval passed");
            if publication.retain {
                reached.insert("retained message whose interval passed");
            }
        }
    }
}

/// Nothing stays in the store for ever after its expiry: once the reopen
/// drained, no offline session past its deadline is active, and no
/// retained value or unclaimed copy of a message past its interval is
/// held (ADR 0030, ADR 0033).
fn expired_left_oracle(run: &Run, dir: &Path, outcome: &mut SeedOutcome) {
    if run.result.is_err() || run.world.borrow().stop_result.is_none() {
        return;
    }
    let Ok(state) = mqttiumd_store_sqlite::SqliteStore::inspect(&dir.join("store.sqlite")) else {
        outcome
            .failures
            .push("the store cannot be inspected after the reopen".into());
        return;
    };
    // Now, as the schedule moved the session clock.
    let tick = super::SESSION_TICK0 + run.wire.borrow().time_end() * 1_000_000_000;
    let Some(anchor) = state.session_clock else {
        return;
    };
    let logical = anchor.logical + tick.saturating_sub(anchor.reading.tick);
    for session in state.sessions.values() {
        if session.state == SessionState::Active
            && let Some(deadline) = session.detached.and_then(|d| d.deadline)
            && deadline <= logical
        {
            outcome.failures.push(format!(
                "reopen: the session of {} is active {}s after its deadline",
                String::from_utf8_lossy(&session.client_id),
                (logical - deadline) / 1_000_000_000
            ));
        }
        if session.state == SessionState::Active && session.detached.is_some() {
            outcome
                .transitions
                .insert("offline session left at the reopen's end");
        }
    }
    let expired = |publication: &mqttiumd_store_api::PublicationRecord| {
        publication
            .expiry
            .and_then(|e| e.deadline().ok())
            .is_some_and(|deadline| deadline <= tick)
    };
    for (topic, retained) in &state.retained {
        if state
            .publications
            .get(&retained.publication)
            .is_some_and(expired)
        {
            outcome.failures.push(format!(
                "reopen: the retained value of {} is held past its interval",
                String::from_utf8_lossy(topic)
            ));
        }
    }
    for delivery in state.obligations.keys() {
        if !state.outbound.contains_key(delivery)
            && state
                .publications
                .get(&delivery.publication)
                .is_some_and(expired)
        {
            outcome.failures.push(format!(
                "reopen: an unclaimed copy of publication {:?} is held past its interval",
                delivery.publication
            ));
        }
    }
}

/// Replays kept schedules (a run and its reopen) on a fresh store, with no
/// generator: each must execute to its own text.
pub(super) fn replay_kept(
    spec: Spec,
    seed: u64,
    kept: &[String],
) -> Vec<(Result<(), String>, String)> {
    let _planted = Planted;
    if spec.family == Family::Expiry {
        super::install_session_clock();
    }
    crate::writer::GROUP_OF_ONE.with(|single| single.set(spec.single));
    let dir = Directory::new("campaign-kept");
    let mut done = Vec::new();
    let mut carried = Wire::default();
    let expiry = spec.family == Family::Expiry;
    for (index, text) in kept.iter().enumerate() {
        let spec = if index == 0 {
            spec
        } else {
            Spec {
                family: Family::Reopen,
                k: spec.k,
                faults: false,
                undecided: false,
                stops: false,
                single: spec.single,
            }
        };
        let run = one_run(&dir.0, spec, seed, Some(text), (&[], carried), Mutant::None);
        carried = run.wire.borrow().carried();
        if index == 0 && expiry {
            let seconds = [0, 3, 100_000][Rng::new(reopen_seed(seed)).below(3)];
            if let Err(error) = downtime(&mut carried, seconds) {
                done.push((Err(error), String::new()));
                return done;
            }
        }
        done.push((run.result.clone(), run.executed.clone()));
    }
    done
}

/// The client ids of the active sessions that never expire.
fn persistent_ids(state: &DurableState) -> Vec<String> {
    state
        .sessions
        .values()
        .filter(|session| {
            session.state == SessionState::Active
                && session.expiry == mqttiumd_contract::session::SessionExpiry::Never
        })
        .map(|session| String::from_utf8_lossy(&session.client_id).into_owned())
        .collect()
}

/// The payloads the store holds obligations of, by client id.
fn stored_payloads(state: &DurableState) -> BTreeMap<String, Vec<String>> {
    let mut stored: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (delivery, obligation) in &state.obligations {
        let Some(session) = state.sessions.get(&obligation.target) else {
            continue;
        };
        let Some(payload) = state
            .publications
            .get(&delivery.publication)
            .and_then(|publication| state.payloads.get(&publication.payload))
        else {
            continue;
        };
        stored
            .entry(String::from_utf8_lossy(&session.client_id).into_owned())
            .or_default()
            .push(String::from_utf8_lossy(payload.bytes.as_slice()).into_owned());
    }
    stored
}

/// Whether the journal shows a connection of a session closed with no end
/// of that session committed after it (`session_changed` other than
/// `Opened`, or the session opened again by a later connection).
fn end_uncommitted(journal: &[serde_json::Value]) -> bool {
    let mut sessions: BTreeMap<String, String> = BTreeMap::new();
    let mut owed: BTreeSet<String> = BTreeSet::new();
    for row in journal {
        let session = || row["details"]["session"].as_str().map(str::to_owned);
        match row["kind"].as_str() {
            Some("session_changed") => {
                let Some(session) = session() else { continue };
                if row["details"]["action"] == "Opened"
                    && let Some(connection) = row["connection"].as_str()
                {
                    sessions.insert(connection.to_owned(), session.clone());
                }
                owed.remove(&session);
            }
            Some("connection_closed") => {
                if let Some(session) = row["connection"].as_str().and_then(|c| sessions.get(c)) {
                    owed.insert(session.clone());
                }
            }
            _ => {}
        }
    }
    !owed.is_empty()
}

fn journal(dir: &Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(dir.join("events.jsonl"))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

/// The oracles of one run, and the transitions it reached.
fn judge(run: &Run, dir: &Path, outcome: &mut SeedOutcome) {
    if let Err(reason) = &run.result {
        outcome.failures.push(format!("run: {reason}"));
    }
    let world = run.world.borrow();
    let wire = run.wire.borrow();
    outcome.faults.extend(wire.planted.iter().cloned());
    outcome
        .faults
        .extend(wire.fired.iter().map(|fired| format!("fired {fired}")));
    let journal = journal(dir);
    transitions(&world, &wire, &journal, &run.executed, outcome);
    if run.result.is_err() {
        return;
    }
    let state = match mqttiumd_store_sqlite::SqliteStore::inspect(&dir.join("store.sqlite")) {
        Ok(state) => state,
        Err(error) => {
            outcome
                .failures
                .push(format!("store unreadable: {error:?}"));
            return;
        }
    };
    let stored = stored_payloads(&state);
    if !stored.is_empty() {
        outcome.transitions.insert("stored at stop");
    }
    let mut violations = wire.violations.clone();
    for (client_id, payloads) in &stored {
        let mut seen = BTreeSet::new();
        for payload in payloads {
            // Each SUBSCRIBE owes the retained values again (MQTT-3.3.1-9):
            // a retained payload may be owed once per subscription.
            let retained = wire
                .publications
                .iter()
                .any(|p| p.retain && p.payload == *payload);
            if !seen.insert(payload) && !retained {
                violations.push(format!(
                    "the store holds two obligations of {payload} for {client_id}"
                ));
            }
        }
    }
    order_oracle(&wire, &mut violations);
    resume_oracle(&wire, &mut violations, &mut outcome.transitions);
    acknowledged_oracle(&wire, &mut violations, &mut outcome.transitions);
    connack_oracle(&wire, &state, &mut violations);
    delivery_oracle(&wire, &stored, &mut violations);
    if !wire.early_stop {
        obligation_oracle(&wire, &stored, &mut violations);
    }
    refused_oracle(&wire, &mut violations);
    retained_oracle(&wire, &state, &mut violations);
    expiry_oracle(&wire, &mut violations, &mut outcome.transitions);
    if wire.early_stop {
        outcome.transitions.insert("stopped while the scripts ran");
        if !wire.store_fired.is_empty()
            && wire
                .store_fired
                .iter()
                .any(|f| f.resolutions.iter().all(|a| *a == "lost"))
        {
            outcome
                .transitions
                .insert("stopped with a store answer undecided");
        }
    }
    foreign_oracle(&wire, &mut violations);
    store_oracle(&wire, &state, &mut violations);
    if let Some(Err(left)) = &wire.quiescence {
        violations.push(format!("quiescence: {left}"));
    }
    shutdown_oracle(&world, &wire, &journal, &mut violations);
    outcome.failures.extend(violations);
}

/// The handles of `client_id`, in the order of their CONNECTs.
fn handles_of<'w>(wire: &'w Wire, client_id: &str) -> Vec<(&'w String, &'w Handle)> {
    let mut handles: Vec<_> = wire
        .handles
        .iter()
        .filter(|(_, handle)| handle.client_id == client_id && handle.open.is_some())
        .collect();
    handles.sort_by_key(|(_, handle)| handle.open.map(|(_, _, at)| at));
    handles
}

/// Session Present and refusals against what the client ids did and what
/// the store holds.
fn connack_oracle(wire: &Wire, state: &DurableState, violations: &mut Vec<String>) {
    for (name, handle) in &wire.handles {
        let (Some((clean, persistent, opened)), Some((reason, present, _))) =
            (handle.open, handle.connack)
        else {
            continue;
        };
        let earlier: Vec<&Handle> = handles_of(wire, &handle.client_id)
            .into_iter()
            .map(|(_, other)| other)
            .filter(|other| other.open.is_some_and(|(_, _, at)| at < opened))
            .collect();
        if reason != 0 {
            let stored = state.sessions.values().any(|session| {
                session.state == SessionState::Active
                    && session.client_id == handle.client_id.as_bytes()
            });
            // Another open of the client id answered 0x00, or left with no
            // answer (it may have committed: ADR 0071), explains the session.
            let answered_elsewhere = handles_of(wire, &handle.client_id)
                .iter()
                .any(|(other, h)| *other != name && h.connack.is_none_or(|(r, _, _)| r == 0));
            if persistent && stored && !answered_elsewhere {
                violations.push(format!(
                    "{name} was refused ({reason:#04x}) but the store holds the session of {}",
                    handle.client_id
                ));
            }
            continue;
        }
        if present && clean {
            violations.push(format!(
                "{name} asked a clean start and got Session Present"
            ));
        }
        if present
            && !earlier
                .iter()
                .any(|other| other.open.is_some_and(|(_, p, _)| p))
        {
            violations.push(format!(
                "{name} got Session Present with no earlier persistent open"
            ));
        }
        // A session that a persistent open created and no clean start
        // ended must be found again.
        let mut kept = false;
        for other in &earlier {
            let (other_clean, other_persistent, _) = other.open.unwrap();
            if other_clean && !other_persistent {
                kept = false;
            }
            if other.connack.is_some_and(|(r, _, _)| r == 0) {
                kept = other_persistent;
            }
        }
        if !present && !clean && kept && !may_have_expired(wire, &handle.client_id) {
            violations.push(format!(
                "{name} resumed {} without Session Present though its session was kept",
                handle.client_id
            ));
        }
    }
}

/// Whether the subscription `s` held for its session at client event `at`.
fn held_at(wire: &Wire, s: &Subscription, at: u64) -> bool {
    let Some((reason, granted)) = s.granted else {
        return false;
    };
    if reason >= 0x80 || granted >= at {
        return false;
    }
    let handle = &wire.handles[&s.handle];
    let (_, persistent, _) = handle.open.unwrap_or_default();
    // A later open of the client id sent before the publication: a clean
    // start ends the session, any open ends a session that lives with its
    // connection; until its CONNACK, whether it came first is undecided.
    let opened_at = handle.open.map(|(_, _, at)| at).unwrap_or_default();
    let reopened = handles_of(wire, &s.client_id)
        .into_iter()
        .any(|(name, other)| {
            name != &s.handle
                && other.open.is_some_and(|(clean, _, opened)| {
                    opened > opened_at && opened < at && (clean || !persistent)
                })
        });
    if reopened {
        return false;
    }
    persistent || handle.left.is_none_or(|left| left > at)
}

/// Every QoS 1 publication acknowledged to its publisher, and every Will
/// of a lost connection, reaches each subscription that held when it was
/// sent: read by the client, or stored for its session.
fn delivery_oracle(
    wire: &Wire,
    stored: &BTreeMap<String, Vec<String>>,
    violations: &mut Vec<String>,
) {
    let delivered = |client_id: &str, payload: &str| {
        handles_of(wire, client_id).iter().any(|(_, handle)| {
            handle.frames.iter().any(
                |(_, frame)| matches!(frame, Frame::Publish { payload: p, .. } if p == payload),
            )
        })
    };
    for publication in &wire.publications {
        // A stop while the scripts ran may come before the broker took
        // the loss of a connection with a Will.
        if publication.will && wire.early_stop {
            continue;
        }
        // What may have expired is judged by `expiry_oracle`.
        if message_may_have_expired(wire, &publication.payload) {
            continue;
        }
        let sent = if publication.will {
            // A Will is published when its connection, once established,
            // is lost without a DISCONNECT: the generator loses it by
            // `shut` only.
            let handle = &wire.handles[&publication.handle];
            match handle.left {
                Some(left)
                    if shut_by_client(wire, &publication.handle)
                        && handle.connack.is_some_and(|(r, _, _)| r == 0) =>
                {
                    left
                }
                _ => continue,
            }
        } else {
            match publication.acked {
                Some((0x00 | 0x10, _)) if publication.qos >= 1 => publication.sent,
                _ => continue,
            }
        };
        for subscription in &wire.subscriptions {
            if !matches(&subscription.filter, &publication.topic)
                || !held_at(wire, subscription, sent)
                || may_have_expired(wire, &subscription.client_id)
            {
                continue;
            }
            // An UNSUBSCRIBE sent before the publication was acknowledged
            // may have been applied first.
            if let Some((unsubscribed, _)) = subscription.unsubscribed
                && (publication.will
                    || publication
                        .acked
                        .is_none_or(|(_, acked)| acked >= unsubscribed))
            {
                continue;
            }
            let client_id = &subscription.client_id;
            let handle = &wire.handles[&subscription.handle];
            let persistent = handle.open.is_some_and(|(_, p, _)| p);
            // A clean start after the publication discards what was kept.
            let discarded = handles_of(wire, client_id).iter().any(|(_, other)| {
                other
                    .open
                    .is_some_and(|(clean, _, opened)| clean && opened > sent)
            });
            if discarded || delivered(client_id, &publication.payload) {
                continue;
            }
            let kept = stored
                .get(client_id)
                .is_some_and(|payloads| payloads.contains(&publication.payload));
            let connected = handle.left.is_none() && !handle.eof;
            // A persistent session's last connection, open at the end of
            // the drain, that resumed it (or created it) with an answer:
            // what it holds is sent to it, not only kept (MQTT-4.5.0-1).
            let resumed_and_open = persistent
                && handles_of(wire, client_id).last().is_some_and(|(_, last)| {
                    last.left.is_none()
                        && !last.eof
                        && last.connack.is_some_and(|(r, _, _)| r == 0)
                        && last.open.is_some_and(|(clean, p, _)| !clean && p)
                });
            if persistent && !kept {
                violations.push(format!(
                    "{} ({}) to {client_id}: neither delivered nor stored",
                    publication.payload, publication.topic
                ));
            } else if wire.early_stop {
                // No drain came before the stop: kept is enough.
            } else if resumed_and_open {
                violations.push(format!(
                    "{} ({}) to {client_id}, resumed and connected: kept but not delivered after the drain",
                    publication.payload, publication.topic
                ));
            } else if !persistent && connected {
                violations.push(format!(
                    "{} ({}) to the connected {client_id}: not delivered after the drain",
                    publication.payload, publication.topic
                ));
            }
            if publication.acked.is_some_and(|(reason, _)| reason == 0x10) {
                violations.push(format!(
                    "{} acknowledged as matching no subscriber, {client_id} subscribed",
                    publication.payload
                ));
            }
        }
    }
}

/// No invisible obligation: what the store holds, after the quiet drain,
/// for a client id whose last connection resumed or created its session
/// and is still open was sent on that connection (MQTT-4.5.0-1, MQTT-4.3.3-2).
fn obligation_oracle(
    wire: &Wire,
    stored: &BTreeMap<String, Vec<String>>,
    violations: &mut Vec<String>,
) {
    for (client_id, payloads) in stored {
        let Some((name, last)) = handles_of(wire, client_id).last().copied() else {
            continue;
        };
        if last.left.is_some() || last.eof || last.connack.is_none_or(|(reason, _, _)| reason != 0)
        {
            continue;
        }
        for payload in payloads {
            if message_may_have_expired(wire, payload) {
                continue;
            }
            let sent = last.frames.iter().any(|(_, frame)| match frame {
                Frame::Publish { payload: p, .. } => p == payload,
                Frame::Pubrel { pid } => wire
                    .inbound2
                    .get(&(client_id.clone(), payload.clone()))
                    .is_some_and(|(exchange, _, _)| exchange == pid),
                _ => false,
            });
            if !sent {
                violations.push(format!(
                    "the store holds {payload} for {client_id}, whose connection {name} is open, and it was not sent there after the drain"
                ));
            }
        }
    }
}

/// A publication refused to its publisher (a PUBACK or PUBREC of reason
/// 0x80 or more) is not delivered: the broker did not accept it
/// (MQTT-3.4.2.1, MQTT-3.5.2.1).
fn refused_oracle(wire: &Wire, violations: &mut Vec<String>) {
    for publication in &wire.publications {
        let Some((reason, _)) = publication.acked else {
            continue;
        };
        if reason < 0x80 || publication.payload.is_empty() {
            continue;
        }
        for (name, handle) in &wire.handles {
            if handle.frames.iter().any(
                |(_, f)| matches!(f, Frame::Publish { payload: p, .. } if *p == publication.payload),
            ) {
                violations.push(format!(
                    "{name} read {}, refused to its publisher with {reason:#04x}",
                    publication.payload
                ));
            }
        }
    }
}

/// Whether a publication's processing by the broker is known to precede
/// client event `at`: its answer read before `at`, or a later
/// publication's of the same connection.
fn processed_before(wire: &Wire, index: usize, at: u64) -> bool {
    let publication = &wire.publications[index];
    wire.publications[index..].iter().any(|later| {
        later.handle == publication.handle
            && !later.will
            && later.acked.is_some_and(|(_, acked)| acked < at)
    })
}

/// The retained value a subscription finds (MQTT-3.3.1-9, MQTT-3.3.1-10):
/// a connection that subscribed and is still open reads, with RETAIN
/// set, the value its topic held when the SUBSCRIBE was sent, when no
/// other retained publication of that topic was in flight around it.
/// The store, at the stop, holds the last value of each topic acknowledged
/// to its publisher.
fn retained_oracle(wire: &Wire, state: &DurableState, violations: &mut Vec<String>) {
    retained_read_oracle(wire, violations);
    let topics = retained_topics(wire);
    for topic in &topics {
        let Some(last) = wire
            .publications
            .iter()
            .rfind(|p| p.retain && p.topic == *topic)
        else {
            continue;
        };
        let Some((reason, _)) = last.acked else {
            continue;
        };
        if reason >= 0x80 {
            continue;
        }
        let held = state.retained.get(topic.as_bytes()).and_then(|record| {
            let publication = state.publications.get(&record.publication)?;
            let payload = state.payloads.get(&publication.payload)?;
            Some(String::from_utf8_lossy(payload.bytes.as_slice()).into_owned())
        });
        let expected = (!last.payload.is_empty()).then(|| last.payload.clone());
        if held != expected && !(held.is_none() && message_may_have_expired(wire, &last.payload)) {
            violations.push(format!(
                "the store retains {held:?} on {topic}, {expected:?} acknowledged last"
            ));
        }
    }
}

fn retained_topics(wire: &Wire) -> BTreeSet<&str> {
    wire.publications
        .iter()
        .filter(|p| p.retain)
        .map(|p| p.topic.as_str())
        .collect()
}

/// The part of `retained_oracle` that judges what each subscription read.
pub(super) fn retained_read_oracle(wire: &Wire, violations: &mut Vec<String>) {
    let topics = retained_topics(wire);
    for subscription in &wire.subscriptions {
        let Some((reason, granted)) = subscription.granted else {
            continue;
        };
        let handle = &wire.handles[&subscription.handle];
        if reason >= 0x80 || handle.left.is_some() || handle.eof || wire.early_stop {
            continue;
        }
        if subscription
            .unsubscribed
            .is_some_and(|(at, _)| at < granted)
        {
            continue;
        }
        for topic in &topics {
            if !matches(&subscription.filter, topic) {
                continue;
            }
            let mut value = None;
            let mut ambiguous = false;
            for (index, publication) in wire.publications.iter().enumerate() {
                if !publication.retain || publication.topic != *topic || publication.sent > granted
                {
                    continue;
                }
                // A QoS 0 retained publication whose store command was
                // withheld may be issued again after the stop, or never:
                // it has no answer to say so. The fault names its command
                // by topic and payload length; any other publication is
                // judged on its own.
                let maybe_dropped = publication.qos == 0
                    && wire.store_fired.iter().any(|fired| {
                        fired.label == "retained0"
                            && fired.fault == LifecycleFault::Withhold
                            && fired.retained0.as_ref().is_some_and(|(topic, length)| {
                                topic.as_slice() == publication.topic.as_bytes()
                                    && *length == publication.payload.len() as u64
                            })
                    });
                if maybe_dropped {
                    ambiguous = true;
                } else if processed_before(wire, index, subscription.sent) {
                    value = Some(publication);
                } else {
                    ambiguous = true;
                }
            }
            let Some(value) = value.filter(|_| !ambiguous) else {
                continue;
            };
            if value.payload.is_empty()
                || value.acked.is_some_and(|(r, _)| r >= 0x80)
                || message_may_have_expired(wire, &value.payload)
            {
                continue;
            }
            let read = handle.frames.iter().any(|(_, f)| {
                matches!(f, Frame::Publish { payload: p, retain: true, .. } if *p == value.payload)
            });
            if !read {
                violations.push(format!(
                    "{} subscribed to {} after {} was retained on {topic} and did not read it",
                    subscription.handle, subscription.filter, value.payload
                ));
            }
        }
    }
}

/// MQTT-4.6.0-5 and MQTT-4.6.0-6: the QoS 1 messages one client
/// published on one topic reach each subscriber in the order the broker
/// received them. A redelivery may repeat an earlier message, but no
/// message is read for the first time before an earlier one of its
/// stream that the subscriber also reads.
fn order_oracle(wire: &Wire, violations: &mut Vec<String>) {
    // The first read of each payload by each client id: the client
    // event, then the place among the frames of its connection.
    let mut first: BTreeMap<(&str, &str), (u64, usize)> = BTreeMap::new();
    for handle in wire.handles.values() {
        for (index, (at, frame)) in handle.frames.iter().enumerate() {
            if let Frame::Publish { payload, qos, .. } = frame
                && *qos > 0
            {
                let place = first
                    .entry((handle.client_id.as_str(), payload.as_str()))
                    .or_insert((*at, index));
                *place = (*place).min((*at, index));
            }
        }
    }
    let readers: BTreeSet<&str> = wire
        .handles
        .values()
        .map(|h| h.client_id.as_str())
        .collect();
    let publisher = |p: &Publication| wire.handles[&p.handle].client_id.as_str();
    for (index, earlier) in wire.publications.iter().enumerate() {
        if earlier.will || earlier.qos == 0 {
            continue;
        }
        for later in &wire.publications[index + 1..] {
            if later.will
                || later.qos != earlier.qos
                || later.topic != earlier.topic
                || publisher(later) != publisher(earlier)
            {
                continue;
            }
            for reader in &readers {
                if let (Some(a), Some(b)) = (
                    first.get(&(*reader, earlier.payload.as_str())),
                    first.get(&(*reader, later.payload.as_str())),
                ) && b < a
                {
                    violations.push(format!(
                        "{reader} read {} before {}, which {} published before it on {}",
                        later.payload,
                        earlier.payload,
                        publisher(earlier),
                        earlier.topic
                    ));
                }
            }
        }
    }
}

/// MQTT-4.4.0-1: what a connection left unanswered is sent again to the
/// next connection that resumes its session and stays: a QoS 1 or QoS 2
/// PUBLISH the client did not answer, again; a PUBREL it did not answer
/// with a PUBCOMP, again.
fn resume_oracle(wire: &Wire, violations: &mut Vec<String>, reached: &mut BTreeSet<&'static str>) {
    for (name, handle) in &wire.handles {
        if handle.left.is_none() && !handle.eof {
            continue;
        }
        let opened = handle.open.map(|(_, _, at)| at).unwrap_or_default();
        if handle.owed.iter().any(|(_, kind)| matches!(kind, 4 | 5)) {
            reached.insert("left owing a PUBACK or PUBREC");
        }
        if handle.owed.iter().any(|(_, kind)| *kind == 7) {
            reached.insert("left owing a PUBCOMP");
        }
        // The next connection of the client id that the broker took: it
        // must have resumed the session and still be open.
        let Some((next_name, next)) =
            handles_of(wire, &handle.client_id)
                .into_iter()
                .find(|(other, h)| {
                    *other != name
                        && h.open.is_some_and(|(_, _, at)| at > opened)
                        && h.connack.is_some_and(|(r, _, _)| r == 0)
                })
        else {
            continue;
        };
        // A clean start sent between them, answered or not (a stop may
        // have overtaken its CONNACK), may have discarded the session.
        let next_opened = next.open.map(|(_, _, at)| at).unwrap_or_default();
        let cleaned = handles_of(wire, &handle.client_id).iter().any(|(_, h)| {
            h.open
                .is_some_and(|(clean, _, at)| clean && at > opened && at < next_opened)
        });
        if cleaned
            || next.connack.is_none_or(|(_, present, _)| !present)
            || next.left.is_some()
            || next.eof
            || next.open.is_some_and(|(clean, _, _)| clean)
        {
            continue;
        }
        for (pid, kind) in &handle.owed {
            let payload = handle
                .outstanding
                .get(pid)
                .or_else(|| handle.releasing.get(pid));
            let again = match kind {
                4 | 5 => payload.is_some_and(|payload| {
                    next.frames.iter().any(|(_, f)| {
                        matches!(f, Frame::Publish { payload: p, dup: true, .. } if p == payload)
                    })
                }),
                7 => next
                    .frames
                    .iter()
                    .any(|(_, f)| matches!(f, Frame::Pubrel { pid: p } if p == pid)),
                _ => true,
            };
            if !again {
                violations.push(format!(
                    "{next_name} resumed the session of {} and was not sent again the {} {pid}{} {name} left unanswered",
                    handle.client_id,
                    if *kind == 7 { "PUBREL" } else { "PUBLISH" },
                    payload.map(|p| format!(" ({p})")).unwrap_or_default()
                ));
            }
        }
    }
}

/// MQTT-4.4.0-1: a delivery whose PUBACK the broker is known to have
/// received is not sent again. Known: the client's DISCONNECT, sent after
/// the PUBACK on the same connection, was taken; or, with Receive Maximum
/// 1, another new QoS 1 delivery was read on that connection after it.
fn acknowledged_oracle(
    wire: &Wire,
    violations: &mut Vec<String>,
    reached: &mut BTreeSet<&'static str>,
) {
    for (name, handle) in &wire.handles {
        for (payload, acked_at, seen) in &handle.acks {
            if *seen && (wire.shut.contains(name) || wire.disconnected.contains(name)) {
                reached.insert("acknowledged, then left");
            }
            // A stop while the scripts ran may come before the broker
            // applied a DISCONNECT its transport queued.
            let known = if *seen && wire.disconnected.contains(name) && !wire.early_stop {
                handle.left
            } else if handle.receive_max == Some(1) {
                handle
                    .frames
                    .iter()
                    .find(|(at, frame)| {
                        *at > *acked_at
                            && matches!(frame, Frame::Publish { qos, dup: false, payload: p, .. }
                                if *qos > 0 && p != payload)
                    })
                    .map(|(at, _)| *at)
            } else {
                None
            };
            let Some(known) = known else {
                continue;
            };
            for (other_name, other) in handles_of(wire, &handle.client_id) {
                if other_name == name || other.open.is_none_or(|(_, _, opened)| opened <= known) {
                    continue;
                }
                if other
                    .connack
                    .is_some_and(|(r, present, _)| r == 0 && present)
                {
                    reached.insert("resumed after an acknowledgement known to the broker");
                }
                if other.frames.iter().any(
                    |(_, frame)| matches!(frame, Frame::Publish { payload: p, .. } if p == payload),
                ) {
                    violations.push(format!(
                        "{other_name} read {payload} again, though {name} acknowledged it at event {acked_at} and the broker had that PUBACK by event {known}"
                    ));
                }
            }
        }
    }
}

fn shut_by_client(wire: &Wire, name: &str) -> bool {
    wire.shut.contains(name)
}

/// No client reads a publication it did not subscribe to, one that was
/// never published, or the Will of a client that disconnected normally;
/// a QoS 1 publication read again by a client id is marked DUP.
///
/// "Again" is judged in the order the broker wrote, never by when a client
/// read: a connection's frames are in the order of its stream, and the
/// connections of a client id in the order they were opened (a handle is
/// one connection), since the broker serves a session on one connection at
/// a time. A connection taken over can still hold, unread, the first
/// delivery the broker wrote to it before its successor's DUP copies.
pub(super) fn foreign_oracle(wire: &Wire, violations: &mut Vec<String>) {
    let mut seen: BTreeSet<(String, String)> = BTreeSet::new();
    let mut reads: Vec<(u64, usize, &String, &Handle, &Frame)> = wire
        .handles
        .iter()
        .flat_map(|(name, h)| {
            let opened = h.open.map_or(0, |(_, _, at)| at);
            h.frames
                .iter()
                .enumerate()
                .map(move |(index, (_, f))| (opened, index, name, h, f))
        })
        .collect();
    reads.sort_by_key(|(opened, index, name, _, _)| (*opened, *index, (*name).clone()));
    for (_, _, name, handle, frame) in reads {
        if let Frame::Publish {
            payload,
            qos,
            dup,
            retain: false,
            ..
        } = frame
            && *qos >= 1
            && !seen.insert((handle.client_id.clone(), payload.clone()))
            && !dup
        {
            violations.push(format!("{name} read {payload} again without DUP"));
        }
    }
    for (name, handle) in &wire.handles {
        for (read_at, frame) in &handle.frames {
            let Frame::Publish { topic, payload, .. } = frame else {
                continue;
            };
            let Some(publication) = wire
                .publications
                .iter()
                .find(|p| &p.payload == payload && &p.topic == topic)
            else {
                violations.push(format!("{name} read {payload} on {topic}, never published"));
                continue;
            };
            if publication.will && wire.disconnected.contains(&publication.handle) {
                violations.push(format!(
                    "{name} read the Will {payload} of a client whose DISCONNECT the broker took"
                ));
            }
            let subscribed = wire.subscriptions.iter().any(|s| {
                s.client_id == handle.client_id && s.sent < *read_at && matches(&s.filter, topic)
            });
            if !subscribed {
                violations.push(format!(
                    "{name} ({}) read {payload} on {topic} with no subscription",
                    handle.client_id
                ));
            }
        }
    }
}

/// The store, after the stop, holds what the wire promised: the session
/// of each client id whose last answered open was persistent, and its
/// granted subscriptions.
fn store_oracle(wire: &Wire, state: &DurableState, violations: &mut Vec<String>) {
    let ids: BTreeSet<&String> = wire.handles.values().map(|h| &h.client_id).collect();
    for client_id in ids {
        let handles = handles_of(wire, client_id);
        let Some((_, last)) = handles
            .iter()
            .rev()
            .find(|(_, h)| h.connack.is_some_and(|(r, _, _)| r == 0))
        else {
            continue;
        };
        if !last.open.is_some_and(|(_, persistent, _)| persistent)
            || may_have_expired(wire, client_id)
        {
            continue;
        }
        // An open sent after the last answered one may have changed it.
        let last_open = last.open.map(|(_, _, at)| at);
        if handles
            .iter()
            .any(|(_, h)| h.open.map(|(_, _, at)| at) > last_open)
        {
            continue;
        }
        let Some((session_id, _)) = state.sessions.iter().find(|(_, session)| {
            session.state == SessionState::Active && session.client_id == client_id.as_bytes()
        }) else {
            violations.push(format!("the store lost the session of {client_id}"));
            continue;
        };
        for subscription in &wire.subscriptions {
            // A clean start not answered before the subscription was sent
            // may have been applied after it, and ended it.
            let cleaned = handles.iter().any(|(_, h)| {
                h.open.is_some_and(|(clean, _, _)| clean)
                    && h.connack.is_none_or(|(_, _, at)| at > subscription.sent)
            });
            if &subscription.client_id != client_id
                || subscription.unsubscribed.is_some()
                || !subscription
                    .granted
                    .is_some_and(|(reason, _)| reason < 0x80)
                || cleaned
            {
                continue;
            }
            let routed = state
                .routes
                .get(subscription.filter.as_bytes())
                .is_some_and(|targets| targets.iter().any(|t| t.session == *session_id));
            if !routed {
                violations.push(format!(
                    "the store lost the subscription {} of {client_id}",
                    subscription.filter
                ));
            }
        }
    }
}

/// The shutdown is named, and clean when nothing failed.
fn shutdown_oracle(
    world: &World,
    wire: &Wire,
    journal: &[serde_json::Value],
    violations: &mut Vec<String>,
) {
    let Some(stopped) = &world.stop_result else {
        violations.push("the run did not reach its stop".into());
        return;
    };
    let code = stopped.as_ref().err().map(|failure| failure.code);
    if wire.panicked.is_empty() {
        if let Some(code) = code {
            violations.push(format!("a run with no failure stopped with {code}"));
        }
        if let Some(Err(failure)) = &world.coord_exit {
            violations.push(format!("the coordinator failed: {}", failure.code));
        }
        if code.is_none() && !journal.iter().any(|row| row["kind"] == "stopped") {
            violations.push("a clean stop journalled no stopped record".into());
        }
    } else if code != Some("delivery_shard_panicked") {
        violations.push(format!("a shard panicked and the stop reported {code:?}"));
    }
}

/// The reopen gives each persistent session back with Session Present and
/// redelivers what the store kept for it.
fn judge_reopen(run: &Run, before: &DurableState, outcome: &mut SeedOutcome) {
    if run.result.is_err() {
        return;
    }
    let wire = run.wire.borrow();
    let stored = stored_payloads(before);
    // The reopen's own clients: those carried from the run are not.
    for (_, handle) in wire
        .handles
        .iter()
        .filter(|(name, _)| name.starts_with('R'))
    {
        // A session that may have expired is judged by `expiry_oracle`.
        if may_have_expired(&wire, &handle.client_id) {
            continue;
        }
        match handle.connack {
            Some((0, true, _)) => {
                outcome.transitions.insert("reopen resumed a session");
            }
            other => outcome.failures.push(format!(
                "reopen: {} answered {other:?}, not Session Present",
                handle.client_id
            )),
        }
        for payload in stored.get(&handle.client_id).into_iter().flatten() {
            if message_may_have_expired(&wire, payload) {
                continue;
            }
            // A QoS 2 delivery whose PUBREC the broker had is released
            // again, not published again.
            let exchange = wire
                .inbound2
                .get(&(handle.client_id.clone(), payload.clone()))
                .map(|(pid, _, _)| *pid);
            let read = handle.frames.iter().any(|(_, frame)| match frame {
                Frame::Publish { payload: p, .. } => p == payload,
                Frame::Pubrel { pid } => exchange == Some(*pid),
                _ => false,
            });
            if !read {
                outcome.failures.push(format!(
                    "reopen: {payload} kept for {} was not redelivered",
                    handle.client_id
                ));
            }
        }
    }
}

fn transitions(
    world: &World,
    wire: &Wire,
    journal: &[serde_json::Value],
    executed: &str,
    outcome: &mut SeedOutcome,
) {
    let reached = &mut outcome.transitions;
    for row in journal {
        match row["kind"].as_str() {
            Some("store_group") if row["details"]["commands"].as_u64().is_some_and(|n| n > 1) => {
                reached.insert("group of more than one committed");
            }
            Some("store_result_undecided") => {
                reached.insert("undecided answer");
            }
            Some("store_resolved") => {
                reached.insert("resolution applied");
            }
            Some("connection_closed") if row["details"]["code"] == "connect_deadline" => {
                reached.insert("connect deadline fired");
            }
            _ => {}
        }
    }
    for (name, handle) in &wire.handles {
        if handle
            .connack
            .is_some_and(|(r, present, _)| r == 0 && present)
        {
            reached.insert("session present");
        }
        let opened = handle.open.map(|(_, _, at)| at).unwrap_or_default();
        let taken_over = handles_of(wire, &handle.client_id)
            .iter()
            .any(|(other, h)| {
                *other != name
                    && h.open.is_some_and(|(_, _, at)| at > opened)
                    && handle.left.is_none()
                    && (handle.eof
                        || handle
                            .frames
                            .iter()
                            .any(|(_, f)| matches!(f, Frame::Disconnect { reason: 0x8e })))
            });
        if taken_over {
            reached.insert("takeover");
        }
        for (_, frame) in &handle.frames {
            let Frame::Publish { payload, qos, .. } = frame else {
                continue;
            };
            if wire
                .publications
                .iter()
                .any(|p| p.will && &p.payload == payload)
            {
                reached.insert("will published");
            }
            if *qos == 1 {
                reached.insert("qos1 delivered");
            }
            if matches!(frame, Frame::Publish { dup: true, .. }) {
                reached.insert("redelivered with DUP");
            }
            if matches!(frame, Frame::Publish { retain: true, .. }) {
                reached.insert("retained value read on subscribe");
            }
            let published_before_open = wire
                .publications
                .iter()
                .any(|p| &p.payload == payload && p.sent < opened);
            if handle.connack.is_some_and(|(_, present, _)| present) && published_before_open {
                reached.insert("redelivery after resume");
            }
        }
    }
    if wire
        .publications
        .iter()
        .any(|p| p.acked.is_some_and(|(r, _)| r == 0x10))
    {
        reached.insert("no matching subscribers");
    }
    for fired in &wire.store_fired {
        let mode = match fired.fault {
            LifecycleFault::LoseAnswer => "lost",
            LifecycleFault::Withhold => "withheld",
        };
        reached.insert(intern(format!("undecided {} ({mode})", fired.label)));
        if let Some(answer) = fired.resolutions.iter().rfind(|a| **a != "lost") {
            reached.insert(intern(format!(
                "undecided {} ({mode}) resolved {answer}",
                fired.label
            )));
        }
        if fired.resolutions.contains(&"lost") {
            reached.insert("a resolution's answer lost");
        }
    }
    if wire.fired.iter().any(|f| f.starts_with("refuse-result")) {
        reached.insert("capacity refusal applied");
    }
    if wire.routed_acks > 0 {
        reached.insert("ack routed to a shard");
    }
    reached.extend(wire.reached.iter().copied());
    if !wire.inbound2.is_empty() {
        reached.insert("qos2 delivered");
    }
    for handle in wire.handles.values() {
        let fresh: BTreeSet<u16> = handle
            .frames
            .iter()
            .filter_map(|(_, f)| match f {
                Frame::Publish { pid, qos: 2, .. } => Some(*pid),
                _ => None,
            })
            .collect();
        if handle.connack.is_some_and(|(_, present, _)| present)
            && handle
                .frames
                .iter()
                .any(|(_, f)| matches!(f, Frame::Pubrel { pid } if !fresh.contains(pid)))
        {
            reached.insert("PUBREL sent again on resume");
        }
    }
    if executed.lines().any(|l| l.starts_with("republish ")) {
        reached.insert("publisher resumed before its PUBREC");
    }
    // QoS 2 publications by client id and packet id; the packet ids each
    // connection published.
    let mut published: BTreeMap<(String, String), usize> = BTreeMap::new();
    let mut own: BTreeSet<(String, String)> = BTreeSet::new();
    for line in executed.lines() {
        let words: Vec<&str> = line
            .split('#')
            .next()
            .unwrap_or_default()
            .split_whitespace()
            .collect();
        let client_id = |name: &str| {
            wire.handles
                .get(name)
                .map(|h| h.client_id.clone())
                .unwrap_or_default()
        };
        match words.as_slice() {
            ["publish", name, pid, _, "2", ..] => {
                let count = published
                    .entry((client_id(name), (*pid).to_owned()))
                    .or_default();
                *count += 1;
                if *count > 1 {
                    reached.insert("packet id reused after its exchange completed");
                }
                own.insert(((*name).to_owned(), (*pid).to_owned()));
            }
            ["republish", name, pid] => {
                own.insert(((*name).to_owned(), (*pid).to_owned()));
            }
            ["pubrel", name, pid] if !own.contains(&((*name).to_owned(), (*pid).to_owned())) => {
                reached.insert("publisher resumed after its PUBREC");
            }
            _ => {}
        }
    }
    if executed.lines().any(|l| l.starts_with("fault hold-inline")) {
        reached.insert("inline claims held");
    }
    if matches!(&world.coord_exit, Some(Err(f)) if f.code == "delivery_shard_panicked") {
        reached.insert("shard panic reported");
    }
    if executed.lines().any(|l| l.starts_with("release-input ")) {
        reached.insert("held input released");
    }
    if executed
        .lines()
        .any(|l| l.starts_with("expect queued") && l.contains(" lost: "))
    {
        reached.insert("packet lost with its connection");
    }
    let mut serving = false;
    for line in executed.lines() {
        if line.contains("listening") {
            serving = true;
        }
        if serving && line.starts_with("advance ") && !line.contains("stop") {
            reached.insert("time advanced while serving");
            break;
        }
    }
}

/// A transition name built at run time, kept for the coverage table.
fn intern(name: String) -> &'static str {
    thread_local! {
        static NAMES: RefCell<BTreeSet<&'static str>> = const { RefCell::new(BTreeSet::new()) };
    }
    NAMES.with(|names| {
        let mut names = names.borrow_mut();
        if let Some(known) = names.get(name.as_str()) {
            return *known;
        }
        let leaked: &'static str = Box::leak(name.into_boxed_str());
        names.insert(leaked);
        leaked
    })
}

// ---- campaigns ------------------------------------------------------------

/// Where a failing seed's schedules are written: `MQTTIUMD_CAMPAIGN_DIR`,
/// else the test's temporary directory.
fn failure_dir() -> PathBuf {
    std::env::var_os("MQTTIUMD_CAMPAIGN_DIR").map_or_else(
        || std::env::temp_dir().join("mqttiumd-campaigns"),
        PathBuf::from,
    )
}

/// Writes a failing seed's schedules, faults and scheduler version, and
/// returns how to replay it.
fn persist(spec: &Spec, outcome: &SeedOutcome) -> String {
    let dir = failure_dir();
    let _ = std::fs::create_dir_all(&dir);
    let name = format!(
        "{}{}{}{}{}-k{}-seed{}.replay",
        spec.family.name(),
        if spec.faults { "-faults" } else { "" },
        if spec.undecided { "-undecided" } else { "" },
        if spec.stops { "-stops" } else { "" },
        if spec.single { "-single" } else { "" },
        spec.k,
        outcome.seed
    );
    let path = dir.join(&name);
    let mut text = format!(
        "# scheduler {SCHEDULER}, family {}, k {}, faults {}, seed {}\n# faults: {}\n# failures:\n",
        spec.family.name(),
        spec.k,
        spec.faults,
        outcome.seed,
        outcome.faults.join("; ")
    );
    for failure in &outcome.failures {
        text.push_str(&format!("#   {failure}\n"));
    }
    for (index, executed) in outcome.executed.iter().enumerate() {
        text.push_str(&format!("# --- run {index} ---\n{executed}"));
    }
    let _ = std::fs::write(&path, text);
    format!(
        "{} written; replay: MQTTIUMD_CAMPAIGN_SEEDS={}..{} with the family and k of the file, or keep its runs as constants for replay_kept",
        path.display(),
        outcome.seed,
        outcome.seed + 1
    )
}

/// A failing seed: its number, its failures and where it was written.
pub(super) type Failing = (u64, Vec<String>, String);

/// The seeds that reached each transition.
pub(super) type Coverage = BTreeMap<&'static str, Vec<u64>>;

/// Runs `seeds` of `spec`; prints the coverage table; returns the failing
/// seeds, each with where it was written.
pub(super) fn campaign(spec: Spec, seeds: std::ops::Range<u64>) -> (Vec<Failing>, Coverage) {
    let mut coverage: BTreeMap<&'static str, Vec<u64>> =
        TRANSITIONS.iter().map(|t| (*t, Vec::new())).collect();
    let mut failing = Vec::new();
    let started = Instant::now();
    let count = seeds.end - seeds.start;
    for seed in seeds.clone() {
        let outcome = run_seed(spec, seed, Mutant::None);
        for transition in &outcome.transitions {
            coverage.entry(transition).or_default().push(seed);
        }
        if std::env::var_os("MQTTIUMD_CAMPAIGN_KEEP_ALL").is_some() {
            persist(&spec, &outcome);
        }
        if !outcome.failures.is_empty() {
            let written = persist(&spec, &outcome);
            eprintln!("seed {seed} FAILED: {:?}\n  {written}", outcome.failures);
            failing.push((seed, outcome.failures.clone(), written));
        }
    }
    eprintln!(
        "campaign {} k={} faults={} undecided={} seeds {}..{}: {} failing, {:.1}s",
        spec.family.name(),
        spec.k,
        spec.faults,
        spec.undecided,
        seeds.start,
        seeds.end,
        failing.len(),
        started.elapsed().as_secs_f64()
    );
    for (transition, seeds) in &coverage {
        eprintln!(
            "  {transition:<36} {:>5} of {count}{}",
            seeds.len(),
            if seeds.is_empty() {
                "  NEVER REACHED"
            } else {
                ""
            }
        );
    }
    (failing, coverage)
}
