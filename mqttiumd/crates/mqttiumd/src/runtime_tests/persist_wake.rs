//! Witnesses for pass-coalesced ordinary `Effect::Persist` writer wakes.
//!
//! Each witness leaves the stepped writer asleep (`WriterTurn::Wait`), queues
//! ordinary `Persist` work through a distinct flush boundary, and asserts both
//! coalescing (one wake per pass across multiple `Persist`s) and that the
//! sleeping writer's `requests` wake is pending on exit. Removing the flush at
//! any of these sites leaves the writer asleep with a queued `Persist`.

use super::*;
use crate::writer::{StorageMode, WriterLoop, WriterTurn};

fn step_writer_until_wait(writer_loop: &mut WriterLoop) {
    for _ in 0..64 {
        let _ = writer_loop.requests().take();
        match writer_loop.turn() {
            WriterTurn::Again => continue,
            WriterTurn::Wait { .. } => return,
            WriterTurn::Exit(res) => panic!("stepped writer exited unexpectedly: {res:?}"),
        }
    }
    panic!("stepped writer did not reach WriterTurn::Wait");
}

fn qos1_publish_input(connection: ConnectionGeneration, packet_id: u16, payload: &[u8]) -> Input {
    Input::Packet {
        connection,
        ingress_order: u64::from(packet_id),
        packet: InboundPacket::Publish {
            topic: SharedBytes::copy_from(b"t", 256).unwrap(),
            qos: Qos::AtLeastOnce,
            retain: false,
            dup: false,
            packet_id: Some(InboundPacketId::new(packet_id).unwrap()),
            expiry: None,
            properties: None,
            payload: SharedBytes::copy_from(payload, 256).unwrap(),
        },
    }
}

fn with_stepped_connected_publisher(
    body: impl FnOnce(&mut Runtime<'_>, &mut WriterLoop, ConnectionGeneration, &mut TcpStream),
) {
    let dir = Directory::new();
    let events = Events::open(&dir.0.join("events.jsonl")).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let clock: Arc<dyn crate::session_time::SessionClock> =
        Arc::new(crate::session_time::SystemClock::new().unwrap());
    let (mut writer, start) = Writer::stepped(
        dir.0.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        Arc::clone(&cancel),
        clock,
        None,
        false,
        StorageMode::Durable,
        0,
    )
    .unwrap();
    let mut writer_loop = start.boot().expect("stepped store boots");
    let boot = writer.boot.try_recv().unwrap().unwrap();
    let wake = writer.wake.clone();
    let mut runtime = super::super::start::runtime_on_boot(
        StoreHandle::Threaded(&mut writer),
        boot,
        wake,
        Hooks::default(),
        &events,
        None,
        Limits::BOUNDED,
        0,
    )
    .unwrap();

    // Complete initial recovery on the stepped writer so the owner enters Serving.
    let mut cursor = None;
    loop {
        runtime.writer.try_send(Request::Recovery(cursor)).unwrap();
        step_writer_until_wait(&mut writer_loop);
        let Response::Recovery(page) = runtime.writer.threaded_mut().receiver.try_recv().unwrap()
        else {
            panic!("recovery response");
        };
        let page = page.unwrap();
        cursor = page.next;
        runtime
            .queue(Input::Recovery {
                facts: page.facts,
                last: cursor.is_none(),
            })
            .unwrap();
        runtime.drain_inputs().unwrap();
        if cursor.is_none() {
            break;
        }
    }
    assert!(!runtime.owner.is_recovering());

    // Connect one publisher and drive its session open, initial work/will
    // discovery, and all follow-up turns until both coordinator and writer are
    // completely settled and idle.
    let (generation, mut client) = peer(&mut runtime);
    let mut connect = connect_packet(b"persist-wake-pub");
    connect.keep_alive = 0;
    runtime.connect(generation, connect).unwrap();
    for _ in 0..64 {
        step_writer_until_wait(&mut writer_loop);
        runtime.turn_at(Instant::now()).unwrap();
        if runtime.session_requests.is_empty()
            && runtime.inflight.is_empty()
            && runtime.lifecycle_inflight.is_empty()
            && runtime.inputs.is_empty()
            && runtime.control_inputs.is_empty()
            && runtime.work_reads.is_empty()
            && runtime.will_reads.is_none()
            && !runtime.owner.will_discovery_owed()
            && runtime.owner.outbox_is_empty()
            && runtime.writer.threaded_mut().sender.queued() == 0
        {
            break;
        }
    }
    assert!(runtime.session_requests.is_empty());
    assert!(runtime.inputs.is_empty());
    assert!(runtime.control_inputs.is_empty());
    assert!(runtime.owner.outbox_is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20, "CONNACK");
    step_writer_until_wait(&mut writer_loop);

    // Ensure the writer is asleep with no pending wake or queued requests, and
    // postpone periodic scans so tests control pass triggers explicitly.
    let now = Instant::now();
    runtime.message_expiry_scan = now;
    runtime.last_work_scan = now;
    runtime.last_will_scan = now;
    let _ = writer_loop.requests().take();
    let _ = writer_loop.requests().take_sets_for_test();
    assert!(!writer_loop.requests().is_pending());
    assert_eq!(runtime.writer.threaded_mut().sender.queued(), 0);

    body(&mut runtime, &mut writer_loop, generation, &mut client);
}

#[test]
fn normal_pass_coalesces_ordinary_persists_into_one_writer_wake() {
    with_stepped_connected_publisher(|runtime, writer_loop, conn, client| {
        runtime.inputs.push_back(qos1_publish_input(conn, 1, b"m1"));
        runtime.inputs.push_back(qos1_publish_input(conn, 2, b"m2"));

        runtime.turn_at(Instant::now()).unwrap();

        assert_eq!(runtime.writer.threaded_mut().sender.queued(), 2);
        let sets = writer_loop.requests().take_sets_for_test();
        assert_eq!(
            sets.len(),
            1,
            "two ordinary Persists in one pass must coalesce into one writer wake"
        );
        assert!(
            writer_loop.requests().is_pending(),
            "normal exit of turn_at must flush the deferred writer wake"
        );

        // Waking the sleeping writer commits both Persists and delivers both PUBACKs.
        step_writer_until_wait(writer_loop);
        runtime.turn_at(Instant::now()).unwrap();
        assert_eq!(read_frame(client).0, 0x40, "PUBACK 1");
        assert_eq!(read_frame(client).0, 0x40, "PUBACK 2");
    });
}

#[test]
fn budget_exit_pass_flushes_deferred_persist_wake() {
    with_stepped_connected_publisher(|runtime, writer_loop, conn, client| {
        runtime.limits.drain_steps = 1;
        runtime.inputs.push_back(qos1_publish_input(conn, 1, b"b1"));
        runtime.inputs.push_back(qos1_publish_input(conn, 2, b"b2"));

        runtime.turn_at(Instant::now()).unwrap();

        assert_eq!(
            runtime.inputs.len(),
            1,
            "second input must remain queued to prove budget exit"
        );
        assert_eq!(runtime.writer.threaded_mut().sender.queued(), 1);
        let sets = writer_loop.requests().take_sets_for_test();
        assert_eq!(sets.len(), 1);
        assert!(
            writer_loop.requests().is_pending(),
            "budget exit of turn_at must flush the deferred writer wake"
        );

        step_writer_until_wait(writer_loop);
        runtime.limits.drain_steps = Limits::BOUNDED.drain_steps;
        runtime.turn_at(Instant::now()).unwrap();
        assert_eq!(read_frame(client).0, 0x40, "PUBACK 1");
    });
}

#[test]
fn error_exit_pass_flushes_deferred_persist_wake() {
    with_stepped_connected_publisher(|runtime, writer_loop, conn, _client| {
        // Stage an ordinary Persist in the owner's outbox so turn_from's top
        // dispatch() queues it quietly before expire_messages_at() fails.
        let outcome = runtime.owner.step(
            qos1_publish_input(conn, 1, b"err"),
            TurnGrant {
                work_limit: WorkUnits::new(65536),
            },
        );
        assert!(matches!(outcome, StepOutcome::Applied { .. }));
        assert!(!runtime.owner.outbox_is_empty());

        // Force expire_messages_at() inside turn_from() to fail with clock
        // regression right after the initial dispatch() queued the Persist.
        runtime.message_last_time = Some(MessageTime {
            domain: runtime.clock_anchor.reading.domain,
            tick: u64::MAX,
        });
        runtime.message_expiry_scan = Instant::now() - Duration::from_secs(1);

        let err = runtime
            .turn_at(Instant::now())
            .expect_err("clock regression must abort turn_at with Err");
        assert_eq!(err.code, "message_clock_regressed");

        assert_eq!(runtime.writer.threaded_mut().sender.queued(), 1);
        let sets = writer_loop.requests().take_sets_for_test();
        assert_eq!(sets.len(), 1);
        assert!(
            writer_loop.requests().is_pending(),
            "error exit of turn_at must flush the deferred writer wake"
        );

        // The sleeping writer can still drain and commit the queued Persist.
        step_writer_until_wait(writer_loop);
        assert_eq!(runtime.writer.threaded_mut().sender.queued(), 0);
    });
}

#[test]
fn direct_drain_inputs_and_dispatch_flush_deferred_persist_wake() {
    with_stepped_connected_publisher(|runtime, writer_loop, conn, _client| {
        // 1. Direct drain_inputs() outside turn_at (recovery / shutdown / tests).
        runtime.inputs.push_back(qos1_publish_input(conn, 1, b"d1"));
        runtime.inputs.push_back(qos1_publish_input(conn, 2, b"d2"));
        runtime.drain_inputs().unwrap();

        assert_eq!(runtime.writer.threaded_mut().sender.queued(), 2);
        assert_eq!(writer_loop.requests().take_sets_for_test().len(), 1);
        assert!(
            writer_loop.requests().is_pending(),
            "direct drain_inputs() must flush the deferred writer wake"
        );

        step_writer_until_wait(writer_loop);
        runtime.writer_results().unwrap();
        runtime.drain_inputs().unwrap();
        step_writer_until_wait(writer_loop);
        assert_eq!(runtime.writer.threaded_mut().sender.queued(), 0);
        let _ = writer_loop.requests().take();
        let _ = writer_loop.requests().take_sets_for_test();

        // 2. Direct dispatch() outside turn_at and drain_inputs().
        for (pid, body) in [(3u16, b"p3".as_slice()), (4u16, b"p4".as_slice())] {
            let outcome = runtime.owner.step(
                qos1_publish_input(conn, pid, body),
                TurnGrant {
                    work_limit: WorkUnits::new(65536),
                },
            );
            assert!(matches!(outcome, StepOutcome::Applied { .. }));
        }
        runtime.dispatch().unwrap();

        assert_eq!(runtime.writer.threaded_mut().sender.queued(), 2);
        assert_eq!(writer_loop.requests().take_sets_for_test().len(), 1);
        assert!(
            writer_loop.requests().is_pending(),
            "direct dispatch() must flush the deferred writer wake"
        );
    });
}

#[test]
fn control_and_non_persist_requests_wake_immediately_during_held_pass() {
    with_stepped_connected_publisher(|runtime, writer_loop, _conn, _client| {
        runtime.writer.hold_persist_wake();

        runtime
            .writer
            .try_send_control(ControlRequest::Barrier)
            .unwrap();
        assert!(
            writer_loop.requests().is_pending(),
            "control requests must signal immediately even inside a held pass"
        );
        assert!(writer_loop.requests().take());
        let _ = writer_loop.requests().take_sets_for_test();

        runtime.writer.try_send(Request::Recovery(None)).unwrap();
        assert!(
            writer_loop.requests().is_pending(),
            "non-Persist requests must signal immediately even inside a held pass"
        );
        assert!(writer_loop.requests().take());
        let _ = writer_loop.requests().take_sets_for_test();

        runtime.writer.release_persist_wake();
        assert!(
            !writer_loop.requests().is_pending(),
            "release must not emit a spurious wake when no ordinary Persist is pending"
        );
    });
}
