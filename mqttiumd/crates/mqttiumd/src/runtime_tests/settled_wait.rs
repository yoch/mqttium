//! The decision that ends a pass of the served loop (`Runtime::after_pass`).
//!
//! A pass may end in a wait of positive duration only when everything left
//! is announced by a producer: whatever is published after the pass read
//! its source sets the wake's pending flag, and the wait returns at once
//! (model `MWake`, rule of record in `models/reactor-wake/README.md`). Work
//! that no producer announces must be taken by another pass first, or it
//! waits for the 20 ms tick. Each case below leaves such work after a
//! productive pass, clears the wake's pending flag before every decision,
//! as if no producer had signalled, and requires that the first wait of
//! positive duration finds the work done:
//!
//! - a peer whose queued input the ordinary lane's budget cut short
//!   (`pending_peers`);
//! - a fifth due session, beyond the four a pass queues for expiry;
//! - a message-expiry scan whose page left a cursor to the next page.
//!
//! The runtime is the real one on the direct (volatile) store, the only
//! store with which a productive pass may wait at once.
use super::ends_take_their_turn::at_its_limit;
use super::*;
use crate::session_time::testing::FakeClock;
use crate::writer::{TEST_CLOCK, TEST_CLOCK_READING};

pub(super) const START: SessionClockReading = SessionClockReading {
    domain: [0x6b; 32],
    tick: 1_000_000_000,
    civil: 0,
};

/// A recovered direct runtime that judges `settled` on its state, with the
/// fixed session clock of its store.
pub(super) fn with_settling_runtime(
    limits: Limits,
    test: impl FnOnce(&mut Runtime<'_>, &FakeClock),
) {
    with_settling_store(
        limits,
        crate::stored_memory::StorageMode::Volatile {
            snapshot_interval: None,
        },
        test,
    );
}

/// `with_settling_runtime` on a direct store of this mode. Its receipt
/// window is not registered: a test queues `MaintainReceipts` for that.
pub(super) fn with_settling_store(
    limits: Limits,
    mode: crate::stored_memory::StorageMode,
    test: impl FnOnce(&mut Runtime<'_>, &FakeClock),
) {
    with_settling_store_exchanges(limits, mode, 128, test);
}

/// `with_settling_store` whose owner has `max_exchanges` exchange slots.
pub(super) fn with_settling_store_exchanges(
    limits: Limits,
    mode: crate::stored_memory::StorageMode,
    max_exchanges: u32,
    test: impl FnOnce(&mut Runtime<'_>, &FakeClock),
) {
    with_settling_store_in(limits, mode, max_exchanges, |runtime, clock, _| {
        test(runtime, clock);
    });
}

/// `with_settling_store_exchanges` that also hands the test the directory
/// of its store and journal: a durable store (`store.sqlite`) can then be
/// inspected while the runtime runs, as with the threaded writer.
pub(super) fn with_settling_store_in(
    limits: Limits,
    mode: crate::stored_memory::StorageMode,
    max_exchanges: u32,
    test: impl FnOnce(&mut Runtime<'_>, &FakeClock, &Path),
) {
    let directory = Directory::new();
    TEST_CLOCK_READING.with(|c| c.set(Some(START)));
    let events = Events::open(&directory.0.join("events.jsonl")).unwrap();
    let opened = DirectWriter::open(
        &mqttiumd_store_api::progress::Progress::default(),
        directory.0.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        Arc::new(AtomicBool::new(false)),
        None,
        false,
        mode,
        crate::writer::limits(crate::writer::STORED_BYTES).into(),
        crate::session_time::ClockStart::DEFAULT,
    );
    TEST_CLOCK_READING.with(|c| c.set(None));
    let clock = TEST_CLOCK
        .with(|c| c.borrow_mut().take())
        .expect("fixed clock");
    let (mut direct, boot) = opened.unwrap();
    let mut runtime = direct_runtime(&mut direct, boot, events, 128, max_exchanges, limits);
    SETTLES_IN_TESTS.with(|s| s.set(true));
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        test(&mut runtime, &clock, &directory.0);
    }));
    SETTLES_IN_TESTS.with(|s| s.set(false));
    for (_, peer) in std::mem::take(&mut runtime.peers) {
        peer.io.close();
        runtime.retiring.push(peer.io);
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    for mut connection in std::mem::take(&mut runtime.retiring) {
        while !connection.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        let _ = connection.join_finished();
    }
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
}

/// One pass of the served loop, then its decision with the wake's pending
/// flag clear: whether it waits for a positive duration.
pub(super) fn pass_then_waits(runtime: &mut Runtime<'_>) -> bool {
    let before = runtime.progress;
    runtime.turn_at(Instant::now()).unwrap();
    let idle = runtime.progress == before;
    let _ = runtime.wake.take();
    let now = Instant::now();
    runtime
        .after_pass(idle, true, now)
        .timeout(now)
        .is_some_and(|timeout| !timeout.is_zero())
}

/// Passes until the first wait of positive duration; the number of passes.
#[track_caller]
pub(super) fn passes_until_wait(runtime: &mut Runtime<'_>) -> usize {
    for passes in 1..=64 {
        if pass_then_waits(runtime) {
            return passes;
        }
    }
    panic!("64 passes without a wait");
}

/// The end of `generation` has waited for its whole limit: passes until the
/// connection is gone, then until the first wait; the number of these.
#[track_caller]
pub(super) fn passes_until_gone(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
) -> usize {
    at_its_limit(runtime, generation);
    let deadline = Instant::now() + PATIENCE;
    while runtime.peers.contains_key(&generation) {
        assert!(Instant::now() < deadline, "its limit never came");
        thread::sleep(Duration::from_millis(1));
        passes_until_wait(runtime);
    }
    passes_until_wait(runtime)
}

/// Lets the transports and the store finish what the set-up started, the
/// first read of the Wills included, then restarts the periodic scans so that
/// none falls due during the passes a case observes.
#[track_caller]
pub(super) fn quiesce(runtime: &mut Runtime<'_>) {
    let deadline = Instant::now() + PATIENCE;
    let mut quiet = 0;
    while quiet < 5 || !runtime.retiring.is_empty() || runtime.will_discovery_startable() {
        assert!(Instant::now() < deadline, "the set-up did not settle");
        let before = runtime.progress;
        runtime.turn_at(Instant::now()).unwrap();
        quiet = if runtime.progress == before {
            quiet + 1
        } else {
            0
        };
        thread::sleep(Duration::from_millis(2));
    }
    let now = Instant::now();
    runtime.last_will_scan = now;
    runtime.last_work_scan = now;
    runtime.message_sweep.last = now;
    let _ = runtime.wake.take();
}

pub(super) fn connected(
    runtime: &mut Runtime<'_>,
    client: &[u8],
    expiry: SessionExpiry,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket) = peer(runtime);
    let mut connect = connect_packet(client);
    connect.expiry = expiry;
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut socket).0, 0x20);
    (generation, socket)
}

/// An MQTT 5 QoS 0 publication that matches no subscription: input that
/// makes a pass productive and writes nothing back.
pub(super) fn unmatched_publication(sequence: u8) -> Vec<u8> {
    vec![0, 6, b'n', b'o', b'b', b'o', b'd', b'y', 0, sequence]
}

#[test]
fn a_peer_cut_short_by_the_lane_budget_is_served_before_a_wait() {
    const BURST: usize = 24;
    // An ordinary lane of eight places takes a few packets per pass; the
    // others stay queued at the transport, which announced them once.
    let limits = Limits {
        ordinary_inputs: 8,
        ..Limits::BOUNDED
    };
    with_settling_runtime(limits, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"lane-budget"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        quiesce(runtime);
        let mut burst = Vec::new();
        for sequence in 0..BURST {
            let body = unmatched_publication(sequence as u8);
            burst.push(0x30);
            burst.push(body.len() as u8);
            burst.extend_from_slice(&body);
        }
        client.write_all(&burst).unwrap();
        // Every packet is queued, and announced, before the first pass.
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers[&generation].io.queued_incoming() < BURST {
            assert!(
                Instant::now() < deadline,
                "the transport did not read the burst"
            );
            thread::sleep(Duration::from_millis(1));
        }
        let passes = passes_until_wait(runtime);
        assert_eq!(
            runtime.peers[&generation].io.queued_incoming(),
            0,
            "a wait after {passes} passes left queued input that nothing announces again"
        );
        assert!(passes > 1, "the lane budget did not cut the burst");
    });
}

/// A client whose every packet was read is not one that found no room, though its
/// last packet took the last place: the next pass begins with the client that
/// found none.
#[test]
fn a_client_read_whole_leaves_its_turn_to_the_one_that_found_no_room() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (first, mut one) = connected(runtime, b"first", SessionExpiry::After(60));
        let (second, mut other) = connected(runtime, b"second", SessionExpiry::After(60));
        assert!(first < second);
        quiesce(runtime);
        runtime.limits.ordinary_inputs = 2;
        let mut pings = |runtime: &Runtime<'_>, both: bool| {
            one.write_all(&[0xc0, 0]).unwrap();
            if both {
                other.write_all(&[0xc0, 0]).unwrap();
            }
            let deadline = Instant::now() + PATIENCE;
            while runtime.peers[&first].io.queued_incoming() == 0
                || runtime.peers[&second].io.queued_incoming() == 0
            {
                assert!(Instant::now() < deadline, "a PINGREQ was not read");
                thread::sleep(Duration::from_millis(1));
            }
        };
        let waiting = |runtime: &Runtime<'_>| {
            [first, second].map(|client| runtime.peers[&client].io.queued_incoming())
        };
        pings(runtime, true);
        runtime.visits.begin_with_the_oldest();
        runtime.connections().unwrap();
        assert_eq!(waiting(runtime), [0, 1], "one place, for the first");
        runtime.drain_inputs().unwrap();
        // The first client goes on at once.
        pings(runtime, false);
        runtime.connections().unwrap();
        assert_eq!(waiting(runtime), [1, 0], "the turn of the second");
    });
}

#[test]
fn a_fifth_due_session_is_queued_for_expiry_before_a_wait() {
    const SESSIONS: usize = 5;
    with_settling_runtime(Limits::BOUNDED, |runtime, clock| {
        for n in 0..SESSIONS {
            let (generation, _socket) = connected(
                runtime,
                format!("due-{n}").as_bytes(),
                SessionExpiry::After(1),
            );
            detach(runtime, generation);
        }
        quiesce(runtime);
        assert_eq!(runtime.session_deadlines.timers().len(), SESSIONS);
        clock.set(SessionClockReading {
            tick: START.tick + 1_000_000_000_000,
            ..START
        });
        let passes = passes_until_wait(runtime);
        // Every due session is expired, or its expiry is queued: neither
        // has a producer that would end the wait.
        assert!(
            runtime.session_deadlines.timers().is_empty()
                && runtime.lifecycle.expiries_waiting() == 0,
            "a wait after {passes} passes left {} session(s) alive, {} expiry input(s) queued",
            runtime.session_deadlines.timers().len(),
            runtime.lifecycle.expiries_waiting()
        );
    });
}

#[test]
fn a_message_expiry_page_left_eligible_is_started_before_a_wait() {
    with_settling_runtime(Limits::BOUNDED, |runtime, clock| {
        let (publisher, _socket) = connected(runtime, b"expiry-pages", SessionExpiry::Never);
        // Five retained publications that expire after a second: a page of
        // the scan takes four, and leaves a cursor to the fifth.
        for suffix in b'0'..=b'4' {
            runtime
                .packet(
                    publisher,
                    0x31,
                    vec![0, 2, b't', suffix, 5, 2, 0, 0, 0, 1, b'v'],
                )
                .unwrap();
            until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        }
        quiesce(runtime);
        clock.set(SessionClockReading {
            tick: START.tick + 1_000_000_000_000,
            ..START
        });
        runtime.message_sweep.last = Instant::now() - Duration::from_millis(101);
        // Input of the same pass: the drain that applies it also takes the
        // store's answer to the page, which removes no delivery.
        runtime
            .packet(publisher, 0x30, unmatched_publication(0))
            .unwrap();
        let passes = passes_until_wait(runtime);
        assert!(
            runtime.message_sweep.cursor().is_none() && runtime.message_sweep.request().is_none(),
            "a wait after {passes} passes left the scan at a cursor: after={:?} request={:?}",
            runtime.message_sweep.cursor(),
            runtime.message_sweep.request()
        );
        assert!(
            runtime.writer.skip_empty_message_expiry_sweep(),
            "an expired publication is still stored"
        );
    });
}

#[test]
fn a_connect_with_a_will_is_opened_before_a_wait() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        quiesce(runtime);
        // The Will's barrier is a read of the store, asked by a pass that
        // may have nothing else to do; its answer has no signal.
        runtime
            .connect(
                generation,
                will_connect(b"will-barrier", SessionExpiry::OnDisconnect),
            )
            .unwrap();
        let passes = passes_until_wait(runtime);
        assert!(
            runtime.will_connects.is_empty()
                && runtime.session_requests.is_empty()
                && runtime.peers[&generation].connected,
            "a wait after {passes} passes left the CONNECT unanswered: will_connects={} requests={}",
            runtime.will_connects.len(),
            runtime.session_requests.len()
        );
        assert_eq!(read_frame(&mut client).0, 0x20);
    });
}

/// A packet refused for want of receipt slots asks for receipt maintenance
/// in a pass that applied nothing: the pass queues `MaintainReceipts` after
/// its drain. Nothing announces that input, so the pass must be followed
/// by another, not by a wait: with the tick, maintenance came a tick late;
/// without it, never.
#[test]
fn maintenance_queued_by_a_pass_without_progress_is_taken_before_a_wait() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        quiesce(runtime);
        runtime.receipt_pressure_blocked = true;
        runtime.maintenance_needed = true;
        let before = runtime.progress;
        let now = Instant::now();
        runtime.turn_at(now).unwrap();
        assert_eq!(runtime.progress, before, "the pass applied nothing");
        assert!(
            runtime
                .control_inputs
                .iter()
                .any(|input| matches!(input, Input::MaintainReceipts)),
            "the pass queued the maintenance"
        );
        let end = runtime.after_pass(true, true, now);
        assert!(
            matches!(end, PassEnd::Again(_)),
            "a queued maintenance waits for a signal nothing raises: {end:?}"
        );
    });
}

/// A packet refused for want of receipt slots, at the start of a pass with
/// nothing else to do: the pass queues `MaintainReceipts` after its drain.
/// The refusal of the packet, which waits in the deferred lane for a retry
/// its release grants, says nothing of that maintenance, which no attempt
/// refused: the pass is followed by another, which takes it, with no
/// signal and no clock advance in between.
#[test]
fn maintenance_asked_by_a_refused_packet_is_taken_before_a_wait() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (generation, _socket) = connected(runtime, b"receipts", SessionExpiry::Never);
        quiesce(runtime);
        runtime.test_controls.force_packet_capacity = Some((generation, Resource::ReceiptSlots));
        runtime
            .packet(generation, 0x30, unmatched_publication(0))
            .unwrap();
        let now = Instant::now();
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        let idle = runtime.progress == before;
        assert_eq!(runtime.deferred_inputs.len(), 1, "the packet was refused");
        assert!(
            runtime
                .control_inputs
                .iter()
                .any(|input| matches!(input, Input::MaintainReceipts)),
            "the refusal asked for receipt maintenance"
        );
        let _ = runtime.wake.take();
        let end = runtime.after_pass(idle, true, now);
        assert!(
            matches!(end, PassEnd::Again(_)),
            "the maintenance no attempt refused waits for a signal nothing raises: {end:?}"
        );
        // The next pass takes it first. This store keeps no receipts, so
        // its core would refuse the maintenance as a fault: it is taken
        // out here instead.
        assert_eq!(runtime.control_inputs.untried(), 1);
        assert!(matches!(
            runtime.control_inputs.pop_front(),
            Some(Input::MaintainReceipts)
        ));
        runtime.test_controls.force_packet_capacity = None;
    });
}

/// A close behind a packet of its connection that then needs a store
/// result: the close waits for it, and the passes come to a wait, which ends
/// at the limit of an end (`EndWait`). Then the packet is given up, the close
/// is taken (it never overtakes the packet), and the passes come to a wait
/// with neither left.
#[test]
fn a_close_behind_a_packet_refused_after_the_seal_goes_once_it_is_discarded() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (generation, _socket) = connected(runtime, b"close-behind", SessionExpiry::Never);
        let (_other, _other_socket) = connected(runtime, b"unrelated", SessionExpiry::Never);
        quiesce(runtime);
        runtime.test_controls.force_packet_capacity = Some((generation, Resource::ResultSlots));
        // The packet is queued, then its transport ends; the packet is
        // refused afterwards.
        runtime.test_controls.selection_trace = Some(Vec::new());
        runtime
            .packet(generation, 0x30, unmatched_publication(0))
            .unwrap();
        runtime.close(generation, "test_lost").unwrap();
        passes_until_wait(runtime);
        assert!(
            runtime.peers.contains_key(&generation) && runtime.deferred_inputs.len() == 1,
            "the close did not wait for the packet: {}",
            runtime.rest_report()
        );
        let passes = passes_until_gone(runtime, generation);
        let trace = runtime
            .test_controls
            .selection_trace
            .take()
            .unwrap_or_default();
        assert!(
            runtime.closing_facts() == 0 && runtime.deferred_inputs.is_empty(),
            "a wait after {passes} passes left the packet or the close: {}",
            runtime.rest_report()
        );
        assert!(runtime.closing_generations.is_empty(), "not retired");
        runtime.test_controls.force_packet_capacity = None;
        let selected = |what: &str| {
            trace
                .iter()
                .position(|line| line.starts_with(&format!("select {what}")))
                .unwrap_or_else(|| panic!("{what} never selected: {trace:?}"))
        };
        assert!(
            selected("Packet") < selected("ConnectionClosed"),
            "the close overtook the packet: {trace:?}"
        );
    });
}

/// A pass that crosses the deadline it ends with: the wait of the served
/// loop, the wake clear, does not block. A wait computed from the pass's
/// start would sleep the whole interval again after the deadline.
#[test]
fn a_wait_after_a_pass_that_crossed_its_deadline_does_not_block() {
    let wake = crate::wake::Wake::new();
    let start = Instant::now();
    let end = PassEnd::WaitUntil(Some(start + Duration::from_millis(30)));
    // The pass takes longer than the time left to its deadline.
    thread::sleep(Duration::from_millis(40));
    let _ = wake.take_waits_for_test();
    let before = Instant::now();
    super::start::served_wait(&wake, end);
    let waited = before.elapsed();
    let waits = wake.take_waits_for_test();
    assert_eq!(
        waits.first().and_then(|wait| wait.bound),
        Some(Duration::ZERO),
        "the first wait after a crossed deadline was not zero ({waited:?})"
    );
    assert!(waited < Duration::from_millis(10), "waited {waited:?}");
}

/// The single-owner loop decides as the threaded one: a step that applied
/// nothing but left an input no attempt refused (the maintenance a refused
/// packet asked for), with no transport turn and no signal, is followed by
/// another step of the same pass, not by a blocking poll.
#[test]
fn a_single_owner_step_that_left_an_untried_input_is_followed_by_another() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (generation, _socket) = connected(runtime, b"owner-step", SessionExpiry::Never);
        quiesce(runtime);
        runtime.test_controls.force_packet_capacity = Some((generation, Resource::ReceiptSlots));
        runtime
            .packet(generation, 0x30, unmatched_publication(0))
            .unwrap();
        let now = Instant::now();
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        let _ = runtime.wake.take();
        assert_eq!(runtime.deferred_inputs.len(), 1, "the packet was refused");
        let step = super::start::OwnerStep {
            turned: runtime.progress != before,
            drove: false,
            wrote_only: false,
            signalled: false,
            steps: 1,
        };
        assert_eq!(
            super::start::owner_step_end(runtime, step, now),
            super::start::OwnerStepEnd::Again,
            "the single-owner pass ends with the maintenance untried"
        );
        let _ = runtime.control_inputs.pop_front();
        runtime.test_controls.force_packet_capacity = None;
    });
}

/// A threaded writer with empty lanes is not a remainder: the pass that
/// left nothing else waits until its instant, not for writer replies.
#[test]
fn an_idle_threaded_writer_leaves_nothing_to_wait_for() {
    with_runtime(128, |runtime, _| {
        quiesce(runtime);
        let now = Instant::now();
        let end = runtime.after_pass(true, true, now);
        assert!(matches!(end, PassEnd::WaitUntil(_)), "{end:?}");
    });
}

/// A control lane full of inputs the core refused does not keep out the
/// store's answer that may release them: the next read of the writer's
/// replies takes it, with no other publication.
#[test]
fn a_control_lane_full_of_refused_inputs_still_reads_the_releasing_answer() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        quiesce(runtime);
        for _ in 0..crate::writer::CONTROL_QUEUE {
            runtime.control_inputs.refuse_back(Input::DiscoverWills);
        }
        let StoreHandle::Direct(direct) = &mut runtime.writer else {
            panic!("a direct store");
        };
        direct.push_control_response_for_test(ControlResponse::Barrier);
        let (answered, progress) = (runtime.control_barriers_answered, runtime.progress);
        runtime.writer_results().unwrap();
        let read = runtime.control_barriers_answered != answered && runtime.progress != progress;
        runtime.control_inputs.clear();
        assert!(read, "the answer waits behind refused inputs");
    });
}

/// A subscriber's PUBACK refused for want of a receipt slot (the window is
/// full while its oldest operation's result is outstanding) does not win
/// every selection of a round: the ordinary input queued with it, which
/// in the product is the result that releases the window, is stepped by
/// the same passes, with no new traffic and no clock advance.
#[test]
fn a_refused_acknowledgement_leaves_the_ordinary_input_its_turn() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (subscriber, _socket) = connected(runtime, b"ack-refused", SessionExpiry::Never);
        let (other, _other_socket) = connected(runtime, b"ack-other", SessionExpiry::Never);
        quiesce(runtime);
        let session = runtime
            .owner
            .connections()
            .find_map(|(session, generation)| (generation == subscriber).then_some(session))
            .expect("the subscriber's session");
        runtime.test_controls.force_ack_capacity = Some(subscriber);
        runtime.ack_inputs.push_back(Input::ObservedPuback {
            connection: ConnectionKey {
                session,
                generation: subscriber,
            },
            packet_id: OutboundPacketId::new(1).unwrap(),
            reason: 0,
            target: None,
        });
        runtime
            .packet(other, 0x30, unmatched_publication(0))
            .unwrap();
        assert_eq!(runtime.inputs.len(), 1, "the ordinary input is queued");
        let now = Instant::now();
        runtime.turn_at(now).unwrap();
        let stepped = runtime.inputs.is_empty();
        let end = runtime.after_pass(false, true, now);
        runtime.test_controls.force_ack_capacity = None;
        let _ = runtime.ack_inputs.pop_front();
        assert!(
            stepped,
            "the refused acknowledgement took every selection: {end:?}, {}",
            runtime.rest_report()
        );
    });
}

/// A live lifecycle result refused for want of an effect slot goes back to
/// the control lane, not to the head of the ordinary lane: it is no FIFO
/// barrier for the ordinary inputs, which no attempt tried. The pass is
/// followed by another, or has stepped them, before a wait.
#[test]
fn a_refused_lifecycle_result_does_not_mark_the_ordinary_lane_tried() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (other, _other_socket) = connected(runtime, b"ordinary", SessionExpiry::Never);
        let (generation, _client) = peer(runtime);
        quiesce(runtime);
        // One step per pass: the session open's answer is read into the
        // control lane by the pass that sent its request, and stepped by
        // the next.
        runtime.limits.drain_steps = 1;
        runtime
            .connect(generation, connect_packet(b"lifecycle-refused"))
            .unwrap();
        let lifecycle = |r: &Runtime<'_>| {
            r.control_inputs.iter().find_map(|input| match input {
                Input::StoreResult { operation, .. } => Some(*operation),
                _ => None,
            })
        };
        let deadline = Instant::now() + PATIENCE;
        let operation = loop {
            if let Some(operation) = lifecycle(runtime) {
                break operation;
            }
            assert!(Instant::now() < deadline, "no lifecycle result was read");
            runtime.turn_at(Instant::now()).unwrap();
        };
        assert!(runtime.owner.lifecycle_operation_is_live(operation));
        runtime.test_controls.force_result_capacity = Some(operation);
        runtime
            .packet(other, 0x30, unmatched_publication(0))
            .unwrap();
        let now = Instant::now();
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        assert!(
            runtime.test_controls.force_result_capacity.is_none(),
            "the lifecycle result was not refused"
        );
        let idle = runtime.progress == before;
        let _ = runtime.wake.take();
        let end = runtime.after_pass(idle, true, now);
        let ordinary_left = !runtime.inputs.is_empty();
        runtime.limits.drain_steps = Limits::BOUNDED.drain_steps;
        assert!(
            !ordinary_left || matches!(end, PassEnd::Again(_)),
            "the untried ordinary input waits behind a control result: {end:?}, {}",
            runtime.rest_report()
        );
    });
}

/// A lifecycle answer of the store for an operation no longer known, as the
/// writer returns it. Tests.
fn stale_lifecycle_answer(sequence: u64) -> ControlResponse {
    ControlResponse::Lifecycle {
        effect: EffectId {
            epoch: RunEpoch::new(1),
            owner: LogicalOwnerId::new(0),
            sequence: mqttiumd_contract::ids::EffectSeq::new(u64::MAX - sequence),
        },
        operation: OperationId::new(
            mqttiumd_contract::ids::StoreIncarnation::new(u64::MAX),
            RunEpoch::new(1),
            LogicalOwnerId::new(0),
            mqttiumd_contract::ids::OperationSeq::new(u64::MAX - sequence),
        ),
        reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
        permit: crate::writer::ReplyPermit::none(),
    }
}

/// Two answers of the store behind a control lane full of refused inputs:
/// the first queued makes every input of the lane untried again, and the
/// read of the second waits for room instead of failing the run after
/// taking it. Each read is admitted against the room left at that read.
#[test]
fn two_answers_behind_a_full_refused_control_lane_are_read_without_a_fault() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        quiesce(runtime);
        for _ in 0..crate::writer::CONTROL_QUEUE {
            runtime.control_inputs.refuse_back(Input::DiscoverWills);
        }
        let StoreHandle::Direct(direct) = &mut runtime.writer else {
            panic!("a direct store");
        };
        direct.push_control_response_for_test(stale_lifecycle_answer(1));
        direct.push_control_response_for_test(stale_lifecycle_answer(2));
        let read = runtime.writer_results();
        let queued = runtime.control_inputs.len();
        runtime.control_inputs.clear();
        runtime.answer_permits.clear();
        let StoreHandle::Direct(direct) = &mut runtime.writer else {
            unreachable!()
        };
        while direct.try_recv_control().is_ok() {}
        assert!(read.is_ok(), "{read:?} with {queued} control inputs");
    });
}

/// The answers of the store the control lane retains are bounded however
/// often its inputs are refused: each answer of a request holds the permit
/// reserved for it, and answers with none (only injected, as here) take
/// the bounded duplicate pool; past it the run stops, the lane neither
/// growing nor left unread.
#[test]
fn the_answers_a_refused_control_lane_retains_are_bounded() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        quiesce(runtime);
        for _ in 0..crate::writer::CONTROL_QUEUE {
            runtime.control_inputs.refuse_back(Input::DiscoverWills);
        }
        let duplicates = crate::writer::permits::Pool::Duplicate.total();
        let StoreHandle::Direct(direct) = &mut runtime.writer else {
            panic!("a direct store");
        };
        for sequence in 0..=duplicates {
            direct.push_control_response_for_test(stale_lifecycle_answer(sequence as u64));
        }
        let outcome = runtime.writer_results();
        let retained = runtime.control_answers();
        runtime.control_inputs.clear();
        runtime.answer_permits.clear();
        let StoreHandle::Direct(direct) = &mut runtime.writer else {
            unreachable!()
        };
        while direct.try_recv_control().is_ok() {}
        assert_eq!(
            outcome.map_err(|failure| failure.code),
            Err("control_duplicate_budget")
        );
        assert_eq!(retained, duplicates, "answers retained");
    });
}
