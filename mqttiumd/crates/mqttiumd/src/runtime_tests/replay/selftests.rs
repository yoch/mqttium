//! The scheduler refuses what it cannot take: a step of an actor that is
//! not enabled, an unknown action or version. It enables a waiting actor
//! at its time-out on the virtual clock and not before, by a kick and not
//! by a quiet enqueue, and a blocked receiver when its lane loses its
//! sender.
use super::*;
use crate::runtime::wait_bound::DeadlineSource;

/// The writer opens the store, the coordinator recovers from it and
/// registers its own receipts: its first registration pass asks, the
/// writer answers, a later pass applies the answer, and the next finds the
/// owner's collection ready and listens. Then its first served passes:
/// the answer of its registration left its wake signalled (its pauses
/// were not waits on it), and the first consumes the signal, so the
/// second waits until its time-out.
const START_UP: &str = "
mqttiumd-replay/v1 scenario=start-up k=0 store=sqlite
writer
coord
coord
writer
writer
coord
coord
writer
advance 1
coord
advance 1
coord
coord
coord
";

/// What `START_UP` does, step by step, kept with the 20 ms tick (the
/// coordinator's first served waits; `as_executed_in_this_mode`).
const START_UP_OUTCOMES: [&str; 14] = [
    "writer # boot offered",
    "coord # booted",
    "coord # recovery asked",
    "writer # again",
    "writer # wait",
    "coord # recovered",
    "coord # registration asked; registering; pause 1ms",
    "writer # by signal; wait",
    "advance 1 # virtual +1ms",
    "coord # registering; pause 1ms",
    "advance 1 # virtual +1ms",
    "coord # registered; listening",
    "coord # again",
    "coord # wait 20ms",
];

fn started(name: &str, extra: &str) -> (Directory, Shared, Result<(), String>) {
    let dir = Directory::new(name);
    let schedule = format!("{START_UP}{extra}");
    let world = world(&dir.0, &schedule);
    let result = try_run(&world, &schedule, &no_actions());
    (dir, world, result)
}

#[test]
fn start_up_is_scheduled_one_step_at_a_time() {
    let dir = Directory::new("start-up");
    let world = world(&dir.0, START_UP);
    run(&world, START_UP, &no_actions());
    let expected = as_executed_in_this_mode(&START_UP_OUTCOMES.join("\n"));
    assert_eq!(world.borrow().outcomes().join("\n"), expected);
    // The start-up waits' deadline without the tick: the Will discovery
    // and the message-expiry sweep, both due at start-up + 100 ms, two
    // virtual milliseconds of registration after the start; no other
    // deadline is due there or before.
    let world = world.borrow();
    let runtime = world.runtime.as_ref().unwrap();
    let now = crate::mono::now();
    let until = now + Duration::from_millis(98);
    assert_eq!(runtime.wait_sources(now, until), START_UP_SOURCES);
    assert_eq!(runtime.scalar_due(now), Some(until));
    for source in DeadlineSource::ALL {
        let due = runtime.deadline_of(source, now);
        assert!(
            source == DeadlineSource::Tick
                || START_UP_SOURCES.contains(&source.name())
                || due.is_none_or(|due| due > until),
            "{source:?} due in {:?}, not after the start-up waits' bound",
            due.map(|due| due.saturating_duration_since(now))
        );
    }
    if uncapped() {
        assert_eq!(world.coord_state, State::Waiting { until: Some(until) });
    }
}

/// The served loop consumes a signal raised during a pass before it
/// decides whether the pass waits, and the replay makes the same decision:
/// the first served pass after the registration, runnable while the
/// answer of the registration left the wake signalled, consumes the
/// signal; the next pass, idle, waits, and only its time-out ends that
/// wait. The old signal is not credited with a pass of its own.
#[test]
fn a_signal_left_on_a_runnable_pass_is_consumed_and_the_next_idle_pass_waits() {
    // `START_UP` up to "registered; listening", then two served passes.
    let mut lines = START_UP.trim_start().lines();
    let header = lines.next().expect("a header");
    let listening: Vec<&str> = lines.take(12).collect();
    assert_eq!(listening.last(), Some(&"coord"));
    let schedule = format!("{header}\n{}\ncoord\ncoord\n", listening.join("\n"));
    let dir = Directory::new("signal-taken");
    let world = world(&dir.0, &schedule);
    run(&world, &schedule, &no_actions());
    let world = world.borrow();
    let outcomes = world.outcomes();
    assert_eq!(
        outcomes[outcomes.len() - 3..outcomes.len() - 1],
        ["coord # registered; listening", "coord # again"]
    );
    assert!(
        outcomes[outcomes.len() - 1].starts_with("coord # wait "),
        "{outcomes:?}"
    );
    let runtime = world.runtime.as_ref().unwrap();
    assert!(
        !runtime.wake.is_pending(),
        "the signal left on the runnable pass is still pending"
    );
    assert!(
        !world.enabled(Actor::Coord),
        "the idle pass's wait ends before its time-out"
    );
}

/// A transport accepted while the close credit it needs is not there
/// waits in the acceptor's lane, as the served loop leaves it
/// (`start::accept_some`): the replay's pass neither takes nor refuses it,
/// and a pass after the credit returned takes it. The credit is short here
/// because the test lowers the closing lane's bound, which stands for
/// queued closing facts holding its places.
#[test]
fn a_transport_waiting_for_close_credit_stays_in_the_acceptors_lane() {
    let (_dir, world, result) = started("close-credit", "connect a\nacceptor\n");
    result.unwrap();
    let mut world = world.borrow_mut();
    let bound = {
        let runtime = world.runtime.as_mut().unwrap();
        let bound = runtime.limits.closing_inputs;
        runtime.limits.closing_inputs = 1;
        assert!(runtime.accept_waits_for_close_credit());
        bound
    };
    assert!(world.enabled(Actor::Coord), "the acceptor's signal");
    let outcome = world.step(Actor::Coord).unwrap();
    assert!(!outcome.contains("accepted a"), "{outcome}");
    assert_eq!(world.accepted.len(), 1, "the lane lost the transport");
    // The credit returns; the pass that returns it asks for the next one.
    let runtime = world.runtime.as_mut().unwrap();
    runtime.limits.closing_inputs = bound;
    assert!(!runtime.accept_waits_for_close_credit());
    runtime.wake.wake();
    let outcome = world.step(Actor::Coord).unwrap();
    assert!(outcome.contains("accepted a as "), "{outcome}");
    assert!(!outcome.contains("accepted a as 0;"), "refused: {outcome}");
    assert!(world.accepted.is_empty());
}

#[test]
fn a_step_of_an_actor_that_is_not_enabled_fails_the_replay() {
    let dir = Directory::new("not-enabled");
    let schedule = "mqttiumd-replay/v1 scenario=not-enabled k=0 store=sqlite\ncoord\n";
    let world = world(&dir.0, schedule);
    let refused = try_run(&world, schedule, &no_actions()).unwrap_err();
    assert!(
        refused.contains("choice not enabled: coord"),
        "the coordinator cannot boot before the writer offers it: {refused}"
    );
    // Waiting with no signal and its time-out not reached.
    let (_dir, _world, result) = started("waiting", "coord\n");
    let refused = result.unwrap_err();
    assert!(refused.contains("choice not enabled: coord"), "{refused}");
}

#[test]
fn an_unknown_action_or_version_is_refused() {
    for (schedule, reason) in [
        (
            "mqttiumd-replay/v2 scenario=x k=0 store=sqlite\nwriter\n",
            "not a mqttiumd-replay/v1 schedule",
        ),
        (
            "mqttiumd-replay/v1 scenario=x k=0 store=memory\nwriter\n",
            "unknown header field",
        ),
        (
            "mqttiumd-replay/v1 scenario=x k=0 store=sqlite\nwriter\nlinger\n",
            "unknown action: \"linger\"",
        ),
        (
            "mqttiumd-replay/v1 scenario=x k=0 store=sqlite\nshard 0\n",
            "no shard 0 in a k=0 replay",
        ),
    ] {
        let dir = Directory::new("refused");
        let world = world(&dir.0, schedule);
        let refused = try_run(&world, schedule, &no_actions()).unwrap_err();
        assert!(refused.contains(reason), "{schedule:?}: {refused}");
    }
}

#[test]
fn an_actor_is_enabled_at_its_time_out_and_not_just_before() {
    let (_dir, world, result) = started("time-out", "");
    result.unwrap();
    let mut world = world.borrow_mut();
    // The wait's bound: the 20 ms tick, or without it the next obligation.
    let State::Waiting { until: Some(until) } = world.coord_state else {
        panic!("the coordinator does not wait until an instant");
    };
    let to_go = until.saturating_duration_since(crate::mono::now());
    assert!(to_go >= Duration::from_millis(2), "{to_go:?} to go");
    assert!(!world.enabled(Actor::Coord), "{to_go:?} to go");
    world.clock.advance(to_go - Duration::from_millis(1));
    assert!(!world.enabled(Actor::Coord), "1 ms to go");
    world.clock.advance(Duration::from_millis(1));
    assert!(world.enabled(Actor::Coord), "at expiry");
    let outcome = world.step(Actor::Coord).unwrap();
    assert!(outcome.starts_with("by time-out; "), "{outcome}");
    // The writer, idle on a durable store, waits for a signal only: time
    // alone never enables it. (Without the tick, the coordinator's step
    // above was due for a message-expiry sweep, which signals it.)
    world.clock.advance(Duration::from_secs(3600));
    assert!(
        matches!(world.writer_state, State::Waiting { until: None }),
        "the writer waits until an instant: {:?}",
        world.writer_state
    );
    let signalled = world.wake_of(Actor::Writer).is_some_and(Wake::is_pending);
    assert!(
        signalled || !world.enabled(Actor::Writer),
        "time alone enabled a writer that waits for a signal"
    );
}

/// The coordinator's scenario actions of the next test: a request put on
/// the writer's lane without its signal, then the signal.
fn enqueue_actions() -> Actions {
    Rc::new(RefCell::new(|world: &mut World, words: &[&str]| {
        let runtime = world.runtime.as_mut()?;
        let sender = &runtime.writer.threaded_mut().sender;
        match words {
            ["quiet-enqueue"] => Some(
                sender
                    .try_send_quiet(Request::Recovery(None))
                    .map(|()| "enqueued, no signal".into())
                    .map_err(|_| "the lane refused".into()),
            ),
            ["kick"] => {
                sender.wake();
                Some(Ok("signalled".into()))
            }
            _ => None,
        }
    }))
}

#[test]
fn a_quiet_enqueue_leaves_the_writer_asleep_and_its_kick_enables_it() {
    let dir = Directory::new("quiet");
    let schedule = format!("{START_UP}quiet-enqueue\n");
    let world = world(&dir.0, &schedule);
    try_run(&world, &schedule, &enqueue_actions()).unwrap();
    {
        let world = world.borrow();
        assert_eq!(
            world
                .outcomes()
                .iter()
                .rfind(|outcome| outcome.starts_with("writer"))
                .unwrap(),
            "writer # by signal; wait",
            "the writer took its last signal and sleeps"
        );
        assert!(
            !world.enabled(Actor::Writer),
            "a quiet enqueue wakes no one"
        );
    }
    let more = "mqttiumd-replay/v1 scenario=quiet k=0 store=sqlite\nwriter\n";
    let refused = try_run(&world, more, &enqueue_actions()).unwrap_err();
    assert!(refused.contains("choice not enabled: writer"), "{refused}");
    let more = "mqttiumd-replay/v1 scenario=quiet k=0 store=sqlite\nkick\nwriter\n";
    try_run(&world, more, &enqueue_actions()).unwrap();
    assert_eq!(
        world.borrow().outcomes().last().unwrap(),
        "writer # by signal; again",
        "the kick enabled the writer, which served the request"
    );
}

/// The writer's thread ends with the coordinator blocked on its reply lane.
fn thread_end_actions() -> Actions {
    Rc::new(RefCell::new(
        |world: &mut World, words: &[&str]| match words {
            ["writer-thread-ends"] => {
                world.writer_loop = None;
                world.writer_state = State::Exited;
                Some(Ok("its lanes' ends dropped".into()))
            }
            _ => None,
        },
    ))
}

#[test]
fn a_lane_that_loses_its_sender_enables_its_blocked_receiver() {
    let dir = Directory::new("closure");
    let schedule = "
mqttiumd-replay/v1 scenario=closure k=0 store=sqlite
writer
coord
coord
";
    let world = world(&dir.0, schedule);
    try_run(&world, schedule, &thread_end_actions()).unwrap();
    assert!(
        !world.borrow().enabled(Actor::Coord),
        "the coordinator waits for the recovery page"
    );
    let more = "
mqttiumd-replay/v1 scenario=closure k=0 store=sqlite
writer-thread-ends
coord
";
    try_run(&world, more, &thread_end_actions()).unwrap();
    assert_eq!(
        world.borrow().outcomes().last().unwrap(),
        "coord # exit err writer_disconnected",
        "the closed lane released the coordinator's receive"
    );
}

/// Two shards register between writer passes and the coordinator takes
/// their readiness; then the coordinator's stop path stops them and the
/// writer, reading their recorded exits while its waits poll.
const K2_START_AND_STOP: &str = "
mqttiumd-replay/v1 scenario=k2-start-stop k=2 store=sqlite
writer
coord
coord
writer
writer
coord
coord
writer
advance 1
coord
advance 1
coord
shard 0
shard 1
writer
shard 0
shard 1
coord
coord
stop-run
shard 0
shard 1
poll
writer
writer
poll
";

/// What `K2_START_AND_STOP` does, step by step.
const K2_START_AND_STOP_OUTCOMES: [&str; 26] = [
    "writer # boot offered",
    "coord # booted",
    "coord # recovery asked",
    "writer # again",
    "writer # wait",
    "coord # recovered",
    "coord # registration asked; registering; pause 1ms",
    "writer # by signal; wait",
    "advance 1 # virtual +1ms",
    "coord # registering; pause 1ms",
    "advance 1 # virtual +1ms",
    "coord # registered; 2 shards built",
    "shard 0 # registering; wait 2ms",
    "shard 1 # registering; wait 2ms",
    "writer # by signal; wait",
    "shard 0 # by signal; registered; readiness sent",
    "shard 1 # by signal; registered; readiness sent",
    "coord # shards ready; listening",
    "coord # again",
    "stop-run # stop path exit ok",
    "shard 0 # exit ok",
    "shard 1 # exit ok",
    "poll # the stop wait polls again",
    "writer # by signal; again",
    "writer # exit ok; 1 unread by the coordinator",
    "poll # the stop wait polls again",
];

#[test]
fn shards_start_and_stop_on_the_coordinators_real_stop_path() {
    let dir = Directory::new("k2-start-stop");
    let world = world(&dir.0, K2_START_AND_STOP);
    try_run(&world, K2_START_AND_STOP, &no_actions()).unwrap();
    let world = world.borrow();
    assert_eq!(world.outcomes(), K2_START_AND_STOP_OUTCOMES);
    assert!(matches!(world.shard_exit(0), Some(Ok(()))));
    assert!(matches!(world.shard_exit(1), Some(Ok(()))));
    assert!(matches!(world.stop_result, Some(Ok(()))));
    let journal = std::fs::read_to_string(dir.0.join("events.jsonl")).unwrap();
    assert!(
        journal
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .any(|row| row["kind"] == "stopped"),
        "a clean stop is journalled"
    );
}

/// The start-up up to the coordinator's first registration pass: it asked
/// the writer to register its receipts and pauses.
const TO_REGISTRATION: &str = "
mqttiumd-replay/v1 scenario=held-registration k=0 store=sqlite
writer
coord
coord
writer
writer
coord
coord
";

/// The scenario actions of the start-up witnesses: what the coordinator's
/// registration stands at.
fn registration_actions() -> Actions {
    Rc::new(RefCell::new(|world: &mut World, words: &[&str]| {
        let runtime = world.runtime.as_ref()?;
        match words {
            ["check-unregistered"] => Some(
                if world.coord_phase == CoordPhase::Register
                    && !runtime.owner.collection_ready()
                    && threaded(runtime).control_sender.queued() == 1
                {
                    Ok("registering, its request unanswered on the writer's lane".into())
                } else {
                    Err(format!(
                        "{:?}, ready {}, {} queued",
                        world.coord_phase,
                        runtime.owner.collection_ready(),
                        threaded(runtime).control_sender.queued()
                    ))
                },
            ),
            _ => None,
        }
    }))
}

/// With the answer to its own receipt registration held (the writer is not
/// stepped), the coordinator passes again and again and never listens: no
/// client can connect. Once the writer answers, it listens.
#[test]
fn the_coordinator_does_not_listen_before_its_registration_is_answered() {
    let dir = Directory::new("held-registration");
    let world = world(&dir.0, TO_REGISTRATION);
    try_run(&world, TO_REGISTRATION, &registration_actions()).unwrap();
    let held = "
mqttiumd-replay/v1 scenario=held-registration k=0 store=sqlite
advance 1
coord
advance 1
coord
advance 1000
coord
check-unregistered
";
    try_run(&world, held, &registration_actions()).unwrap();
    let refused = "mqttiumd-replay/v1 scenario=held-registration k=0 store=sqlite\nconnect A\n";
    let refused = try_run(&world, refused, &registration_actions()).unwrap_err();
    assert_eq!(
        refused,
        "A cannot connect: the run does not listen (Register)"
    );
    let answered = "
mqttiumd-replay/v1 scenario=held-registration k=0 store=sqlite
writer
advance 1
coord
advance 1
coord
connect A
acceptor
";
    try_run(&world, answered, &registration_actions()).unwrap();
    assert_eq!(
        world.borrow().outcomes(),
        HELD_REGISTRATION_OUTCOMES,
        "{}",
        world.borrow().executed_text()
    );
}

/// What the held registration does, step by step.
const HELD_REGISTRATION_OUTCOMES: [&str; 22] = [
    "writer # boot offered",
    "coord # booted",
    "coord # recovery asked",
    "writer # again",
    "writer # wait",
    "coord # recovered",
    "coord # registration asked; registering; pause 1ms",
    "advance 1 # virtual +1ms",
    "coord # registering; pause 1ms",
    "advance 1 # virtual +1ms",
    "coord # registering; pause 1ms",
    "advance 1000 # virtual +1000ms",
    "coord # registering; pause 1ms",
    "check-unregistered # registering, its request unanswered on the writer's lane",
    "connect A # FAILED: A cannot connect: the run does not listen (Register)",
    "writer # by signal; wait",
    "advance 1 # virtual +1ms",
    "coord # registering; pause 1ms",
    "advance 1 # virtual +1ms",
    "coord # registered; listening",
    "connect A # connected; in the listener's backlog",
    "acceptor # took A",
];

/// A client opens a session that expires 600 s after it detaches, and
/// detaches by DISCONNECT; the run stops.
const DETACH: &str = "
connect C
acceptor
coord
send C connect r1-c expiry 600
expect incoming C connect
coord
writer
coord
writer
coord
expect connack C 0x00
send C disconnect
expect incoming C disconnect
coord
writer
coord
expect closed C
stop-run
writer
writer
poll
";

/// The scenario actions of the reopen witness: the revision and the
/// expiry timer of the session of a client id in the reopened runtime,
/// against the store's row.
fn reopen_actions(seen: &Rc<RefCell<Vec<String>>>) -> Actions {
    let seen = Rc::clone(seen);
    Rc::new(RefCell::new(
        move |world: &mut World, words: &[&str]| match words {
            ["check-recovered", client] => {
                let runtime = world.runtime.as_ref()?;
                let session = runtime.sessions.get(client.as_bytes())?;
                let revision = runtime.session_revisions.get(&session.id).copied();
                let timer = runtime
                    .expiry_timers
                    .get(&session.id)
                    .map(|timer| (timer.detached, timer.guard.opened_by));
                seen.borrow_mut().push(format!(
                    "{client}: session {} revision {revision:?} timer {timer:?}",
                    session.id.get()
                ));
                Some(Ok(format!("{client}'s session read")))
            }
            _ => None,
        },
    ))
}

/// On reopen, the runtime the replay builds holds each recovered session's
/// revision and each detached session's expiry timer, as the store has
/// them: those of `runtime_on_boot`, which `run_inner` builds.
#[test]
fn a_reopened_runtime_holds_the_recovered_revision_and_expiry_timer() {
    let dir = Directory::new("reopen-state");
    let first = format!("{START_UP}{DETACH}");
    let world1 = world(&dir.0, &first);
    run(&world1, &first, &no_actions());
    drop(world1);
    let stored = mqttiumd_store_sqlite::SqliteStore::inspect(&dir.0.join("store.sqlite"))
        .unwrap()
        .sessions;
    let (id, row) = stored
        .iter()
        .find(|(_, row)| row.client_id.as_slice() == b"r1-c")
        .expect("C's session is stored");
    let detached = row.detached.expect("C's session is detached");
    assert!(detached.deadline.is_some(), "it expires: {detached:?}");
    let second = format!("{START_UP}check-recovered r1-c\n");
    let seen: Rc<RefCell<Vec<String>>> = Rc::default();
    let world2 = world(&dir.0, &second);
    run(&world2, &second, &reopen_actions(&seen));
    assert_eq!(
        *seen.borrow(),
        [format!(
            "r1-c: session {} revision {:?} timer {:?}",
            id.get(),
            Some(row.revision),
            Some((detached, row.opened_by))
        )]
    );
}

/// The coordinator's scenario action of the next test: its thread ends
/// with a failure, which the run's outcome records.
fn failing_actions() -> Actions {
    Rc::new(RefCell::new(
        |world: &mut World, words: &[&str]| match words {
            ["coord-fails", code] => {
                let code: &'static str = match *code {
                    "injected_failure" => "injected_failure",
                    _ => return Some(Err(format!("unknown failure {code}"))),
                };
                Some(world.coord_fails(Failure::plain(code)))
            }
            _ => None,
        },
    ))
}

/// The coordinator fails while serving; then the shards and the writer
/// stop cleanly. The stop path reports the coordinator's failure, not a
/// clean stop, as `run_outcome` and `finish_threaded` do in `run_inner`.
#[test]
fn a_coordinator_failure_outlives_clean_worker_exits() {
    let dir = Directory::new("coordinator-failure");
    let schedule =
        K2_START_AND_STOP.replace("stop-run\n", "coord-fails injected_failure\nstop-run\n");
    let world = world(&dir.0, &schedule);
    try_run(&world, &schedule, &failing_actions()).unwrap();
    let world = world.borrow();
    assert!(matches!(world.shard_exit(0), Some(Ok(()))));
    assert!(matches!(world.shard_exit(1), Some(Ok(()))));
    assert!(
        matches!(world.writer_exit, Some(Ok(()))),
        "the writer stopped cleanly"
    );
    assert!(
        matches!(&world.stop_result, Some(Err(failure)) if failure.code == "injected_failure"),
        "{}",
        world.executed_text()
    );
    assert!(
        world
            .outcomes()
            .contains(&"stop-run # stop path exit err injected_failure".to_owned()),
        "{}",
        world.executed_text()
    );
    let journal = std::fs::read_to_string(dir.0.join("events.jsonl")).unwrap();
    assert!(
        journal
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .any(|row| row["kind"] == "startup_or_runtime_refused"
                && row["details"]["code"] == "injected_failure"),
        "the failure is journalled"
    );
}

/// The scenario action of the next test: a write that expired before its
/// first byte, published to the coordinator as the transport publishes a
/// write receipt.
fn expired_actions() -> Actions {
    Rc::new(RefCell::new(
        |world: &mut World, words: &[&str]| match words {
            ["publish-expired", client] => {
                let generation = match world.generation(client) {
                    Ok(generation) => generation,
                    Err(reason) => return Some(Err(reason)),
                };
                let runtime = world.runtime.as_ref()?;
                let io = &runtime.peers.get(&generation)?.io;
                io.publish_written_for_test(net::Written::NotStarted { correlation: None });
                // What the expectation read before it named the write: a
                // pending receipt of a ready connection.
                Some(
                    if io.has_pending_written() && runtime.ready_peers.holds(generation.get()) {
                        Ok("an expired write published".into())
                    } else {
                        Err("the receipt is not pending".into())
                    },
                )
            }
            _ => None,
        },
    ))
}

/// An expired write is not a completed one: `expect written` does not
/// take its receipt, though the lane holds a receipt and the connection
/// is ready.
#[test]
fn an_expired_write_does_not_satisfy_expect_written() {
    let dir = Directory::new("expired-write");
    let schedule = format!(
        "{START_UP}connect B\nacceptor\ncoord\npublish-expired B\npatience 300\nexpect written B 5\n"
    );
    let world = world(&dir.0, &schedule);
    let refused = try_run(&world, &schedule, &expired_actions()).unwrap_err();
    assert_eq!(
        refused,
        "completed write of 5 bytes of B did not happen within 300ms"
    );
}

/// A transport that closes with no completed write publishes its end, and
/// with it the pending bits: `expect written` and `expect incoming` fail
/// at once, as what they name can no longer come.
#[test]
fn a_closed_transport_fails_named_expectations_at_once() {
    for (expectation, reason) in [
        (
            "expect written C 5",
            "completed write of 5 bytes of C can no longer come",
        ),
        (
            "expect incoming C connect",
            "connect of C can no longer come",
        ),
    ] {
        let dir = Directory::new("closed-transport");
        let schedule = format!("{START_UP}connect C\nacceptor\ncoord\nclose C\n{expectation}\n");
        let world = world(&dir.0, &schedule);
        let started = Instant::now();
        let refused = try_run(&world, &schedule, &no_actions()).unwrap_err();
        assert_eq!(refused, reason);
        assert!(started.elapsed() < PATIENCE, "it did not wait for the fact");
    }
}

/// The scenario action of the next test: from a thread of its own, the
/// client writes its last packet and closes its socket at once, while the
/// schedule goes on to its expectation.
fn last_packet_actions(client: Rc<RefCell<Option<thread::JoinHandle<()>>>>) -> Actions {
    Rc::new(RefCell::new(
        move |world: &mut World, words: &[&str]| match words {
            ["send-and-close", name] => {
                let socket = match world.clients.get(*name) {
                    Some(entry) => entry.socket.try_clone().unwrap(),
                    None => return Some(Err(format!("no client {name}"))),
                };
                let packet = connect_v5(name.as_bytes(), None);
                *client.borrow_mut() = Some(thread::spawn(move || {
                    let mut socket = socket;
                    socket.write_all(&packet).unwrap();
                    socket.shutdown(std::net::Shutdown::Both).unwrap();
                }));
                Some(Ok("writing, then closing".into()))
            }
            _ => None,
        },
    ))
}

/// A client's last packet followed at once by its close, written while the
/// expectation polls: the transport queues the packet, then ends its
/// publications. The packet and the end are read together, so however the
/// reactor's two publications fall between the expectation's polls, it
/// finds the packet; it never reports a packet already queued as one that
/// can no longer come. Played 200 times, each on a fresh run.
#[test]
fn a_last_packet_followed_by_the_close_satisfies_expect_incoming() {
    for round in 0..200 {
        let dir = Directory::new("last-packet");
        let schedule = format!(
            "{START_UP}connect C\nacceptor\ncoord\nsend-and-close C\nexpect incoming C connect\n"
        );
        let world = world(&dir.0, &schedule);
        let client = Rc::new(RefCell::new(None));
        let result = try_run(&world, &schedule, &last_packet_actions(Rc::clone(&client)));
        if let Some(handle) = client.borrow_mut().take() {
            handle.join().unwrap();
        }
        if let Err(reason) = result {
            panic!("round {round}: {reason}");
        }
    }
}

/// The acceptor runs only once the run listens, and holds at most four
/// transports the coordinator has not taken.
#[test]
fn the_acceptor_publishes_only_while_listening_and_four_at_most() {
    let dir = Directory::new("acceptor");
    let early = "mqttiumd-replay/v1 scenario=acceptor k=0 store=sqlite\nacceptor\n";
    let world1 = world(&dir.0, early);
    let refused = try_run(&world1, early, &no_actions()).unwrap_err();
    assert_eq!(refused, "choice not enabled: the acceptor does not run");
    drop(world1);
    let dir = Directory::new("acceptor");
    let schedule = format!(
        "{START_UP}connect A\nconnect B\nconnect C\nconnect D\nconnect E\n\
         acceptor\nacceptor\nacceptor\nacceptor\n"
    );
    let world = world(&dir.0, &schedule);
    try_run(&world, &schedule, &no_actions()).unwrap();
    let more = "mqttiumd-replay/v1 scenario=acceptor k=0 store=sqlite\nacceptor\n";
    let refused = try_run(&world, more, &no_actions()).unwrap_err();
    assert_eq!(refused, "choice not enabled: the acceptor's lane holds 4");
    let more = "mqttiumd-replay/v1 scenario=acceptor k=0 store=sqlite\ncoord\nacceptor\n";
    try_run(&world, more, &no_actions()).unwrap();
    let outcomes = world.borrow().outcomes();
    assert_eq!(
        &outcomes[outcomes.len() - 2..],
        [
            "coord # by signal; accepted A as 1; accepted B as 2; accepted C as 3; accepted D as 4; again",
            "acceptor # took E",
        ]
    );
}

/// Two shards are built; shard 0 fails its registration while shard 1 is
/// never scheduled. The coordinator, awaiting the readiness in shard order,
/// takes shard 0's failure: a later shard held does not hide it.
#[test]
fn an_earlier_shard_failure_is_taken_while_a_later_shard_is_held() {
    let dir = Directory::new("shard-failure");
    let schedule = "
mqttiumd-replay/v1 scenario=shard-failure k=2 store=sqlite
writer
coord
coord
writer
writer
coord
coord
writer
advance 1
coord
advance 1
coord
shard 0
advance 60000
shard 0
coord
";
    let world = world(&dir.0, schedule);
    try_run(&world, schedule, &no_actions()).unwrap();
    let world = world.borrow();
    let outcomes = world.outcomes();
    assert_eq!(
        &outcomes[outcomes.len() - 3..],
        [
            "advance 60000 # virtual +60000ms",
            "shard 0 # by time-out; exit err shard_receipt_registration_deadline",
            "coord # exit err shard_receipt_registration_deadline",
        ],
        "{}",
        world.executed_text()
    );
}

/// The kinds of the journal's records, in order.
fn journal_kinds(dir: &Path) -> Vec<String> {
    std::fs::read_to_string(dir.join("events.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter_map(|row| row["kind"].as_str().map(str::to_owned))
        .collect()
}

/// Whether the journal records the run refused for `code`.
fn journals_refusal(dir: &Path, code: &str) -> bool {
    std::fs::read_to_string(dir.join("events.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .any(|row| row["kind"] == "startup_or_runtime_refused" && row["details"]["code"] == code)
}

/// The coordinator waits for the writer's first recovery page, which the
/// writer, never stepped, does not publish. The cancel flag is set 15 ms
/// into the wait: as `startup_reply` checks it every 10 ms, the
/// coordinator returns at the 20 ms poll, not before and not at the
/// wait's 10 s deadline, and fails with `startup_cancelled`, which the
/// stop path journals; no clock was announced.
#[test]
fn a_cancel_during_a_start_up_wait_is_seen_at_the_next_poll() {
    let dir = Directory::new("cancel-recovery");
    let schedule = "
mqttiumd-replay/v1 scenario=cancel-recovery k=0 store=sqlite
writer
coord
coord
advance 15
cancel
";
    let world = world(&dir.0, schedule);
    try_run(&world, schedule, &no_actions()).unwrap();
    {
        let world = world.borrow();
        assert!(!world.enabled(Actor::Coord), "5 ms to the next poll");
        world.clock.advance(Duration::from_millis(4));
        assert!(!world.enabled(Actor::Coord), "1 ms to the next poll");
        world.clock.advance(Duration::from_millis(1));
        assert!(world.enabled(Actor::Coord), "at the 20 ms poll");
    }
    let rest = "
mqttiumd-replay/v1 scenario=cancel-recovery k=0 store=sqlite
coord
stop-run
writer
writer
writer
poll
";
    try_run(&world, rest, &no_actions()).unwrap();
    let world = world.borrow();
    let outcomes = world.outcomes();
    assert_eq!(
        outcomes[3..],
        [
            "advance 15 # virtual +15ms",
            "cancel # cancel set",
            "coord # at a poll, cancelled; exit err startup_cancelled",
            "stop-run # stop path exit err startup_cancelled",
            "writer # again",
            "writer # again",
            "writer # exit ok; 2 unread by the coordinator",
            "poll # the stop wait polls again",
        ],
        "{}",
        world.executed_text()
    );
    assert!(
        matches!(&world.stop_result, Some(Err(failure)) if failure.code == "startup_cancelled")
    );
    assert!(journals_refusal(&dir.0, "startup_cancelled"));
    let kinds = journal_kinds(&dir.0);
    assert!(
        !kinds
            .iter()
            .any(|kind| kind == "message_expiry_clock" || kind == "receipt_policy"),
        "{kinds:?}"
    );
}

/// The cancel flag is set once the coordinator's registration is
/// answered and applied: as in `run_inner`, the clocks and the receipt
/// policy are announced, then the check before the listener's binding
/// fails with `startup_cancelled`, which the stop path journals after
/// them. No client can connect.
#[test]
fn a_cancel_after_the_registration_is_seen_after_the_clocks_are_announced() {
    let dir = Directory::new("cancel-registered");
    let schedule = "
mqttiumd-replay/v1 scenario=cancel-registered k=0 store=sqlite
writer
coord
coord
writer
writer
coord
coord
writer
advance 1
coord
cancel
advance 1
coord
connect A
";
    let world = world(&dir.0, schedule);
    let refused = try_run(&world, schedule, &no_actions()).unwrap_err();
    assert_eq!(
        refused,
        "A cannot connect: the run does not listen (Register)"
    );
    let rest = "
mqttiumd-replay/v1 scenario=cancel-registered k=0 store=sqlite
stop-run
writer
writer
poll
";
    try_run(&world, rest, &no_actions()).unwrap();
    let world = world.borrow();
    let outcomes = world.outcomes();
    assert_eq!(
        outcomes[9..],
        [
            "coord # registering; pause 1ms",
            "cancel # cancel set",
            "advance 1 # virtual +1ms",
            "coord # registered; exit err startup_cancelled",
            "connect A # FAILED: A cannot connect: the run does not listen (Register)",
            "stop-run # stop path exit err startup_cancelled",
            "writer # by signal; again",
            "writer # exit ok; 1 unread by the coordinator",
            "poll # the stop wait polls again",
        ],
        "{}",
        world.executed_text()
    );
    assert!(
        matches!(&world.stop_result, Some(Err(failure)) if failure.code == "startup_cancelled")
    );
    let kinds = journal_kinds(&dir.0);
    let at = |wanted: &str| kinds.iter().position(|kind| kind == wanted);
    let refused = kinds
        .iter()
        .position(|kind| kind == "startup_or_runtime_refused")
        .expect("the cancellation is journalled");
    assert!(journals_refusal(&dir.0, "startup_cancelled"));
    for announced in ["message_expiry_clock", "receipt_policy"] {
        assert!(
            at(announced).is_some_and(|at| at < refused),
            "{announced} precedes the refusal: {kinds:?}"
        );
    }
}
