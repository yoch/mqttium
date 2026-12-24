//! Schedules against the wiring of the lifecycle choice (record 0069):
//! admissions outside the plan, a hold kept after what it read changed,
//! the scan of the waiting operations, the settling of closes, a set's
//! dispatch, the refusal latch and the bound of a drain.
use super::*;
use crate::session_time::testing::FakeClock;

fn sample(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: [71; 32],
        tick,
        civil: 0,
    }
}

fn quiet_connect(client: &[u8]) -> codec::Connect {
    let mut connect = connect_packet(client);
    connect.keep_alive = 0;
    connect
}

fn read_will_checks(runtime: &mut Runtime<'_>) {
    settings_applied(runtime);
    let deadline = Instant::now() + PATIENCE;
    while runtime.will_connects.values().any(|w| w.awaiting) && Instant::now() < deadline {
        runtime.writer_results().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        runtime.will_connects.values().all(|w| !w.awaiting),
        "a Will check did not come"
    );
}

/// Every effect handed on and every lifecycle answer read, then one drain.
fn group(runtime: &mut Runtime<'_>) {
    let deadline = Instant::now() + PATIENCE;
    loop {
        runtime.connections().unwrap();
        runtime.dispatch().unwrap();
        runtime.writer_results().unwrap();
        if runtime.lifecycle_inflight.is_empty() && runtime.owner.outbox_is_empty() {
            break;
        }
        assert!(Instant::now() < deadline, "a lifecycle answer did not come");
        thread::sleep(Duration::from_millis(1));
    }
    runtime.drain_inputs().unwrap();
}

fn settle(runtime: &mut Runtime<'_>) {
    until(runtime, |r| {
        !r.owner.session_status().lifecycle_pending
            && r.lifecycle.is_empty()
            && r.closing_facts() == 0
            && r.lifecycle_inflight.is_empty()
    });
}

/// `client` connected with `expiry`, its CONNACK read.
fn connected(
    runtime: &mut Runtime<'_>,
    client: &[u8],
    expiry: SessionExpiry,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket) = peer(runtime);
    let mut connect = quiet_connect(client);
    connect.expiry = expiry;
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut socket).0, 0x20);
    (generation, socket)
}

/// `count` sessions named `prefix-n` of `seconds` expiry, detached by
/// their transport's loss.
fn detached(runtime: &mut Runtime<'_>, prefix: &str, count: usize, seconds: u32) {
    for n in 0..count {
        let (generation, _socket) = connected(
            runtime,
            format!("{prefix}-{n}").as_bytes(),
            SessionExpiry::After(seconds),
        );
        runtime.close(generation, "test_lost").unwrap();
        settle(runtime);
    }
}

/// `generation`'s transport lost, its close finished (its close facts
/// queued), nothing drained.
fn lose(runtime: &mut Runtime<'_>, generation: ConnectionGeneration) {
    runtime.close(generation, "test_lost").unwrap();
    let deadline = Instant::now() + PATIENCE;
    while runtime.peers.contains_key(&generation) {
        assert!(Instant::now() < deadline, "{}", runtime.rest_report());
        runtime.connections().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
}

fn expiry_live(runtime: &Runtime<'_>) -> bool {
    let mut ops = Vec::new();
    runtime.owner.copy_lifecycle_ops(&mut ops);
    ops.iter().any(|op| {
        matches!(
            runtime.owner.lifecycle_action_of(*op),
            Some(SessionAction::Expire { .. })
        )
    })
}

/// Property: a transport's close is no way into the lifecycle. A session
/// that ends at disconnect without a Will has its end queued as a close
/// intent; its transport's close, applied first, would end the session
/// itself, an admission the choice never made (and whose reason is the
/// transport's loss even after a DISCONNECT). With an expiry owed the
/// next group, the transport's close waits for the intent, and the
/// expiry leads the group the drain forms.
#[test]
fn a_transport_close_admits_no_lifecycle_operation_outside_the_plan() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached(runtime, "due", 1, 1);
        let (ephemeral, socket) = connected(runtime, b"ephemeral", SessionExpiry::OnDisconnect);
        runtime.hold_effects = true;
        drop(socket);
        lose(runtime, ephemeral);
        assert!(
            runtime.closing_inputs.iter().any(
                |input| matches!(input, Input::ConnectionClosed { connection } if *connection == ephemeral)
            ),
            "the transport's close is not queued; {}",
            runtime.rest_report()
        );
        clock.set(sample(1_000_000_000));
        while runtime.lifecycle.expiries_waiting() == 0 {
            runtime.expire_sessions().unwrap();
        }
        // The background is owed the next group.
        runtime.lifecycle.turn.bg_next = true;
        runtime.drain_inputs().unwrap();
        assert!(
            expiry_live(runtime),
            "the expiry owed the group is not admitted; {}",
            runtime.rest_report()
        );
        runtime.hold_effects = false;
        settle(runtime);
    });
}

/// The groups a due expiry waits while sessions that end at disconnect
/// lose their transports, `per_group` before every group.
fn expiry_behind_ephemeral_disconnects(per_group: usize) -> usize {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut waited = 0;
    with_runtime_sessions(
        128,
        256,
        TestWriter::Single(clock.clone()),
        Hooks::default(),
        |runtime, _| {
            runtime.set_limits(Limits::new(128));
            detached(runtime, "due", 1, 1);
            let mut ephemeral: Vec<_> = (0..4 * per_group)
                .map(|n| {
                    connected(
                        runtime,
                        format!("ephemeral-{n}").as_bytes(),
                        SessionExpiry::OnDisconnect,
                    )
                })
                .collect();
            clock.set(sample(1_000_000_000));
            while runtime.lifecycle.expiries_waiting() == 0 {
                runtime.expire_sessions().unwrap();
            }
            for _ in 0..4 {
                for _ in 0..per_group {
                    if let Some((generation, socket)) = ephemeral.pop() {
                        drop(socket);
                        lose(runtime, generation);
                    }
                }
                runtime.drain_inputs().unwrap();
                if expiry_live(runtime) || runtime.lifecycle.expiries_waiting() == 0 {
                    break;
                }
                group(runtime);
                waited += 1;
            }
            settle(runtime);
        },
    );
    waited
}

/// Property: a stream of disconnects of sessions that end at disconnect
/// does not hold an expiry back: it is admitted within one group.
#[test]
fn an_expiry_is_not_held_back_by_a_stream_of_ephemeral_disconnects() {
    let found: Vec<usize> = [1, 4, 16]
        .iter()
        .map(|&n| expiry_behind_ephemeral_disconnects(n))
        .collect();
    println!("TABLE expiry behind ephemeral disconnects: per group [1, 4, 16] groups {found:?}");
    assert!(found.iter().all(|g| *g <= 1), "groups waited: {found:?}");
}

/// Property: a hold is kept only while nothing it read changes. A
/// reconnect of a session whose previous transport is lost but not yet
/// unbound in the owner is an exclusive open, held beside a live open of
/// another client; the transport's close then unbinds the session, which
/// makes the reconnect a resume that may join: the choice is made again
/// and admits it.
#[test]
fn a_hold_is_made_again_when_the_session_it_read_is_unbound() {
    with_runtime(128, |runtime, _| {
        let (first, socket) = connected(runtime, b"rebinding", SessionExpiry::Never);
        runtime.hold_effects = true;
        let (other, _other_socket) = peer(runtime);
        runtime.connect(other, quiet_connect(b"other")).unwrap();
        read_will_checks(runtime);
        runtime.drain_inputs().unwrap();
        assert!(runtime.owner.lifecycle_op_for_connection(other).is_some());
        drop(socket);
        lose(runtime, first);
        // The transport's close waits.
        let closed = runtime
            .closing_inputs
            .pop_front()
            .expect("the transport's close is queued");
        assert!(matches!(closed, Input::ConnectionClosed { connection } if connection == first));
        let (second, _second_socket) = peer(runtime);
        runtime
            .connect(second, quiet_connect(b"rebinding"))
            .unwrap();
        read_will_checks(runtime);
        runtime.drain_inputs().unwrap();
        assert!(
            runtime.owner.lifecycle_op_for_connection(second).is_none(),
            "the reconnect joined while the session was bound"
        );
        runtime.closing_inputs.push_back(closed);
        runtime.drain_inputs().unwrap();
        runtime.drain_inputs().unwrap();
        assert!(
            runtime.owner.lifecycle_op_for_connection(second).is_some(),
            "the reconnect was not admitted after the unbind; {}",
            runtime.rest_report()
        );
        runtime.hold_effects = false;
        settle(runtime);
    });
}

/// `count` sessions of one second's expiry, resumed just before it while
/// effects are held, their expiries falling due while the resumes are
/// live.
fn resumes_crossing_their_expiry(
    runtime: &mut Runtime<'_>,
    clock: &FakeClock,
    count: usize,
) -> Vec<(ConnectionGeneration, TcpStream)> {
    detached(runtime, "crossing", count, 1);
    clock.set(sample(900_000_000));
    runtime.hold_effects = true;
    let mut sockets = Vec::new();
    for n in 0..count {
        let (generation, socket) = peer(runtime);
        runtime
            .connect(
                generation,
                quiet_connect(format!("crossing-{n}").as_bytes()),
            )
            .unwrap();
        sockets.push((generation, socket));
    }
    read_will_checks(runtime);
    runtime.drain_inputs().unwrap();
    assert_eq!(runtime.owner.lifecycle_count(), count);
    clock.set(sample(1_000_000_000));
    for _ in 0..count {
        runtime.expire_sessions().unwrap();
    }
    assert_eq!(runtime.lifecycle.expiries_waiting(), count);
    sockets
}

/// Property: the expiry of a session resumed while it was queued leaves
/// the queue with the session's timer: nothing of it is left waiting, and
/// expiries of one session cannot accumulate. The resumed client loses
/// its transport before its resume commits: its detach, queued, parks the
/// expiry, which the resume's commit leaves without a timer.
#[test]
fn the_expiry_of_a_resumed_session_leaves_the_queue() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let mut resumed = resumes_crossing_their_expiry(runtime, &clock, 1);
        let (generation, socket) = resumed.pop().unwrap();
        drop(socket);
        lose(runtime, generation);
        runtime.hold_effects = false;
        group(runtime);
        group(runtime);
        assert_eq!(
            runtime.lifecycle.expiries_waiting(),
            0,
            "a stale expiry is left; {}",
            runtime.rest_report()
        );
    });
}

/// Property: with operations live, a decision walks the class that does
/// not lead once: twelve resumes live, the expiries of their sessions
/// waiting (each skipped), nothing else.
#[test]
fn a_decision_beside_live_flights_walks_the_other_class_once() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let _resumed = resumes_crossing_their_expiry(runtime, &clock, 12);
        runtime.lifecycle.walked = (0, 0);
        runtime.drain_inputs().unwrap();
        let walked = runtime.lifecycle.walked.1;
        assert!(
            walked <= 12,
            "a decision inspected {walked} entries for 12 waiting"
        );
        runtime.hold_effects = false;
        settle(runtime);
    });
}

/// Property: the unsettled closes are looked at again only after a
/// release that may settle them, not at every plan. A close whose
/// generation still has an undisposed input waits unsettled through ten
/// drains with no release.
#[test]
fn an_unsettled_close_is_not_looked_at_again_without_a_release() {
    with_runtime(128, |runtime, _| {
        let generation = ConnectionGeneration::new(9_000);
        runtime.closing_generations.insert(
            generation,
            ClosingGeneration {
                session: None,
                close_intent: None,
                undisposed_inputs: 1,
                suppressed_pubrels: BTreeMap::new(),
                opening: false,
                intent_queued: false,
                settled: std::cell::Cell::new(false),
            },
        );
        runtime.queue_lifecycle_close(Input::DetachSession {
            connection: ConnectionKey {
                session: SessionId::new(9_000),
                generation,
            },
            opened_by: None,
            expiry: SessionExpiry::Never,
            observed_at: 0,
        });
        runtime.drain_inputs().unwrap();
        let first = runtime.lifecycle.settle_walks;
        for _ in 0..10 {
            runtime.drain_inputs().unwrap();
        }
        let walks = runtime.lifecycle.settle_walks - first;
        assert_eq!(
            walks, 0,
            "{walks} walks of the unsettled closes with no release"
        );
        runtime.closing_generations.remove(&generation);
        runtime.closes_may_settle();
        runtime.drain_inputs().unwrap();
        settle(runtime);
    });
}

/// Property: an open found blocked by its takeover when its step comes
/// (an incumbent still connected) leaves the planned set before the
/// takeover's close is started, which may drain the inputs again.
#[test]
fn an_open_blocked_again_leaves_the_set_before_its_incumbent_is_closed() {
    with_runtime(128, |runtime, _| {
        let (incumbent, mut socket) = connected(runtime, b"blocked", SessionExpiry::Never);
        // A decoded prefix of the incumbent: its close takes it up first.
        runtime
            .packet(incumbent, 0x30, vec![0, 1, b't', b'x'])
            .unwrap();
        let (successor, _successor_socket) = peer(runtime);
        runtime
            .queue(Input::OpenSessionWillAt {
                owner: None,
                now: runtime.session_now().unwrap(),
                connection: successor,
                client_id: SharedBytes::copy_from(b"blocked", 23).unwrap(),
                clean_start: false,
                expiry: SessionExpiry::Never,
                will: None,
            })
            .unwrap();
        runtime.drain_inputs().unwrap();
        assert!(runtime.lifecycle.planned_len() == 0);
        runtime.lifecycle.check_consistent();
        assert!(
            runtime.will_connects.contains_key(&successor)
                || runtime
                    .owner
                    .lifecycle_op_for_connection(successor)
                    .is_some(),
            "the successor's open is lost"
        );
        let _ = served_frame(runtime, &mut socket);
    });
}

/// Property: a set is dispatched at its end, whatever its members: two
/// fresh opens (steps of the fast batch) admitted as one set, a PINGREQ
/// queued behind them: the trace shows the two opens, one dispatch, then
/// the inputs behind them.
#[test]
fn a_set_is_dispatched_at_its_end_before_any_other_input() {
    with_runtime(128, |runtime, _| {
        let (pinger, _ping_socket) = connected(runtime, b"pinger", SessionExpiry::Never);
        let mut sockets = Vec::new();
        let mut opens = Vec::new();
        for n in 0..2 {
            let (generation, socket) = peer(runtime);
            runtime
                .connect(generation, quiet_connect(format!("fresh-{n}").as_bytes()))
                .unwrap();
            sockets.push(socket);
            opens.push(generation);
        }
        read_will_checks(runtime);
        runtime.packet(pinger, 0xc0, vec![]).unwrap();
        runtime.selection_trace = Some(Vec::new());
        runtime.drain_inputs().unwrap();
        let trace: Vec<String> = runtime
            .selection_trace
            .take()
            .unwrap_or_default()
            .into_iter()
            .filter(|line| !line.starts_with("state"))
            .collect();
        let opened: Vec<usize> = trace
            .iter()
            .enumerate()
            .filter(|(_, line)| line.contains("OpenSessionWillAt"))
            .map(|(at, _)| at)
            .collect();
        assert_eq!(opened.len(), 2, "{trace:#?}");
        assert_eq!(opened[1], opened[0] + 1, "{trace:#?}");
        assert!(
            trace[opened[1] + 1].starts_with("dispatch"),
            "no dispatch at the end of the set: {trace:#?}"
        );
        // One dispatch, then the next input: the set went to the writer
        // whole, before anything else stepped.
        assert!(trace[opened[1] + 2].starts_with("select"), "{trace:#?}");
        settle(runtime);
    });
}

/// Property: a member refused for want of a resource is admitted again
/// after a real answer that releases it, with no hand on the latch: the
/// expiries are refused for result slots, then a publication's answer
/// (with the refusal lifted) releases the choice.
#[test]
fn a_refused_member_is_admitted_after_a_real_answer() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (publisher, mut publishing) = connected(runtime, b"publisher", SessionExpiry::Never);
        detached(runtime, "due", 3, 1);
        clock.set(sample(1_000_000_000));
        while runtime.lifecycle.expiries_waiting() < 3 {
            runtime.expire_sessions().unwrap();
        }
        runtime.force_result_slots = Some(|input| matches!(input, Input::ExpireSession { .. }));
        runtime.drain_inputs().unwrap();
        assert!(runtime.lifecycle.latched());
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.owner.lifecycle_count(), 0);
        runtime.force_result_slots = None;
        runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !expiry_live(runtime) && runtime.lifecycle.expiries_waiting() != 0 {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            runtime.connections().unwrap();
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            runtime.writer_results().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
        settle(runtime);
    });
}

/// Property: a drain is bounded with the lifecycle's sets in it: on a
/// direct writer, 24 due expiries and a publication queued: one drain
/// takes the publication, and the steps it takes stay within the drain's
/// bound plus the rest of a set.
#[test]
fn a_drain_with_lifecycle_sets_stays_within_its_bound() {
    super::settled_wait::with_settling_runtime(Limits::BOUNDED, |runtime, clock| {
        let (publisher, _publishing) =
            super::settled_wait::connected(runtime, b"publisher", SessionExpiry::Never);
        for n in 0..24 {
            let (generation, _socket) = super::settled_wait::connected(
                runtime,
                format!("due-{n}").as_bytes(),
                SessionExpiry::After(1),
            );
            runtime.close(generation, "test_lost").unwrap();
            until(runtime, |r| {
                !r.owner.session_status().lifecycle_pending
                    && r.closing_facts() == 0
                    && r.lifecycle_inflight.is_empty()
            });
        }
        super::settled_wait::quiesce(runtime);
        clock.set(SessionClockReading {
            tick: super::settled_wait::START.tick + 1_000_000_000_000,
            ..super::settled_wait::START
        });
        while runtime.lifecycle.expiries_waiting() < 24 {
            runtime.expire_sessions().unwrap();
        }
        runtime
            .packet(publisher, 0x30, vec![0, 1, b't', b'x'])
            .unwrap();
        runtime.lifecycle_plans.clear();
        runtime.drain_inputs().unwrap();
        let admitted: usize = runtime
            .lifecycle_plans
            .iter()
            .map(|decision| match decision {
                lifecycle_queue::waiting::Decision::Admit(members) => members.len(),
                _ => 0,
            })
            .sum();
        let (first, last) = DRAIN_BUDGET.with(std::cell::Cell::get);
        println!("one drain: {admitted} expiries admitted, budget {first} to {last}");
        assert!(
            runtime.inputs.is_empty(),
            "the publication waited for the next drain"
        );
        assert!(last <= runtime.limits.drain_steps + 15, "budget {last}");
        super::settled_wait::quiesce(runtime);
    });
}
