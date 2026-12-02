//! The scheduler refuses what it cannot take: a step of an actor that is
//! not enabled, an unknown action or version. It enables a waiting actor
//! at its time-out on the virtual clock and not before, by a kick and not
//! by a quiet enqueue, and a blocked receiver when its lane loses its
//! sender.
use super::*;

/// The writer opens the store, the coordinator recovers from it, then the
/// coordinator's first passes: the publication of the recovery page left
/// its signal pending, so the second pass resumes by signal.
const START_UP: &str = "
mqttiumd-replay/v1 scenario=start-up k=0 store=sqlite
writer
coord
coord
writer
writer
coord
coord
coord
";

/// What `START_UP` does, step by step.
const START_UP_OUTCOMES: [&str; 8] = [
    "writer # boot offered",
    "coord # booted",
    "coord # recovery asked",
    "writer # again",
    "writer # wait 100ms",
    "coord # recovered",
    "coord # wait 20ms",
    "coord # by signal; wait 20ms",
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
    assert_eq!(world.borrow().outcomes(), START_UP_OUTCOMES);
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
            "mqttiumd-replay/v1 scenario=x k=0 store=sqlite\nwriter\nsettle\n",
            "unknown action: \"settle\"",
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
    assert!(!world.enabled(Actor::Coord), "20 ms to go");
    world.clock.advance(Duration::from_millis(19));
    assert!(!world.enabled(Actor::Coord), "1 ms to go");
    world.clock.advance(Duration::from_millis(1));
    assert!(world.enabled(Actor::Coord), "at expiry");
    let outcome = world.step(Actor::Coord).unwrap();
    assert!(outcome.starts_with("by time-out; "), "{outcome}");
    // The writer waits 100 ms from its last pass, 20 ms ago, and the
    // publication's kick of its request lane was consumed... by nothing:
    // its wake is still pending from the recovery request.
    assert!(world.enabled(Actor::Writer));
    let outcome = world.step(Actor::Writer).unwrap();
    assert_eq!(outcome, "by signal; wait 100ms");
    world.clock.advance(Duration::from_millis(99));
    assert!(!world.enabled(Actor::Writer), "1 ms to go");
    world.clock.advance(Duration::from_millis(1));
    assert!(world.enabled(Actor::Writer), "at expiry");
    assert_eq!(
        world.step(Actor::Writer).unwrap(),
        "by time-out; wait 100ms"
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
    let schedule = format!("{START_UP}writer\nquiet-enqueue\n");
    let world = world(&dir.0, &schedule);
    try_run(&world, &schedule, &enqueue_actions()).unwrap();
    {
        let world = world.borrow();
        assert_eq!(
            world.outcomes()[8],
            "writer # by signal; wait 100ms",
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
const K2_START_AND_STOP_OUTCOMES: [&str; 21] = [
    "writer # boot offered",
    "coord # booted",
    "coord # recovery asked",
    "writer # again",
    "writer # wait 100ms",
    "coord # recovered",
    "coord # 2 shards built",
    "shard 0 # registering; wait 2ms",
    "shard 1 # registering; wait 2ms",
    "writer # by signal; wait 100ms",
    "shard 0 # by signal; registered; readiness sent",
    "shard 1 # by signal; registered; readiness sent",
    "coord # shards ready",
    "coord # wait 20ms",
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
