//! A committed delivery whose commit the runtime learns only from a
//! resolution reaches its subscriber, connected and silent, with no other
//! client packet: nothing periodic rescans a session (MQTT-4.5.0-1,
//! MQTT-3.3.1-6, MQTT-3.8.4-4).
#![cfg(feature = "test-hooks")]
use super::fenced_retained::{fence_pending_retained, step_retained};
use super::*;

/// A layout: its name, and the writer that builds it.
type Layout = (&'static str, fn() -> TestWriter);

/// The single-owner layout.
fn layouts() -> [Layout; 1] {
    [("K=0", || {
        TestWriter::Single(Arc::new(crate::session_time::SystemClock::new().unwrap()))
    })]
}

/// Runs `test` once per layout, each with a control directory of its own.
fn each_layout(test: impl Fn(&str, &mut Runtime<'_>, &Path, &Path) + Sync) {
    std::thread::scope(|cases| {
        for (name, writer) in layouts() {
            let test = &test;
            cases.spawn(move || {
                let controls = Directory::new();
                let hooks = Hooks {
                    directory: Some(controls.0.clone()),
                    pause: vec![],
                };
                with_runtime_layout(128, writer(), hooks, |runtime, directory| {
                    test(name, runtime, directory, &controls.0);
                });
            });
        }
    });
}

fn resolved(directory: &Path) -> bool {
    super::journal_file_text(directory.join("events.jsonl"))
        .lines()
        .any(|line| line.contains("\"store_resolved\""))
}

/// The frames `client` reads while whole turns run, until `done` holds of
/// them, the connection ends, or `within` has passed. Whole turns fire the
/// deadlines that resolve an unknown outcome; they queue no periodic work.
fn frames_turning(
    runtime: &mut Runtime<'_>,
    client: &mut TcpStream,
    within: Duration,
    done: impl Fn(&[(u8, Vec<u8>)]) -> bool,
) -> Vec<(u8, Vec<u8>)> {
    let deadline = Instant::now() + within;
    let mut read = Vec::new();
    let mut first = [0u8; 1];
    while !done(&read) && Instant::now() < deadline {
        runtime.turn_at(Instant::now()).unwrap();
        client
            .set_read_timeout(Some(Duration::from_millis(2)))
            .unwrap();
        match client.peek(&mut first) {
            Ok(0) => break,
            Ok(_) => {
                client.set_read_timeout(Some(PATIENCE)).unwrap();
                read.push(read_frame(client));
            }
            Err(_) => {}
        }
    }
    read
}

/// Whole turns until the store has dropped the answer that `control` asks it
/// to drop, then one after the delay of its resolution.
fn dropped_then_resolved(runtime: &mut Runtime<'_>, control: &Path) {
    let deadline = Instant::now() + PATIENCE;
    while control.exists() {
        assert!(Instant::now() < deadline, "no answer was dropped");
        runtime.turn_at(Instant::now()).unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    resolve_what_is_unknown(runtime);
}

/// A client connected with no Keep Alive: its silence ends nothing.
fn silent(runtime: &mut Runtime<'_>, client_id: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..connect_packet(client_id)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    (generation, client)
}

/// A subscriber of `t` at QoS 1 whose initial scan is over, and a
/// publisher.
fn idle_subscriber(
    runtime: &mut Runtime<'_>,
    case: &str,
) -> (
    ConnectionGeneration,
    TcpStream,
    ConnectionGeneration,
    TcpStream,
) {
    let (subscriber, mut subscribed) = silent(runtime, b"debt-subscriber");
    let (publisher, publishing) = silent(runtime, b"debt-publisher");
    runtime
        .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
        .unwrap();
    assert_eq!(
        served_frame(runtime, &mut subscribed),
        (0x90, vec![0, 1, 0, 1]),
        "{case}"
    );
    let quiet = frames_turning(runtime, &mut subscribed, Duration::from_millis(300), |_| {
        false
    });
    assert!(quiet.is_empty(), "{case}: {quiet:x?}");
    (subscriber, subscribed, publisher, publishing)
}

/// A retained QoS 0 publication whose commit the runtime learns from the
/// resolution of an unknown answer is delivered to the subscriber that was
/// absent when it was published and came back, idle, before its command,
/// fenced, was issued again: the resolution names no target.
#[test]
fn a_retained_qos0_publication_committed_by_a_resolution_reaches_an_idle_subscriber() {
    each_layout(|case, runtime, directory, controls| {
        let (subscriber, _, publisher, _publishing) = idle_subscriber(runtime, case);
        runtime.packet(subscriber, 0xe0, Vec::new()).unwrap();
        until(runtime, |r| {
            !r.peers.contains_key(&subscriber)
                && r.owner.session_for_connection(subscriber).is_none()
        });
        step_retained(runtime, publisher, b"t", b"R");
        fence_pending_retained(runtime);
        let (_, mut subscribed) = silent(runtime, b"debt-subscriber");
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        let control = controls.join("drop-next-retainedqos0-result");
        std::fs::write(&control, []).unwrap();
        dropped_then_resolved(runtime, &control);
        let read = frames_turning(runtime, &mut subscribed, PATIENCE, |read| !read.is_empty());
        assert!(
            resolved(directory),
            "{case}: the outcome was never resolved"
        );
        assert_eq!(
            read.first()
                .map(|(kind, body)| (*kind & 0xf0, body.last().copied())),
            Some((0x30, Some(b'R'))),
            "{case}: the committed retained publication was not delivered: {read:x?}"
        );
    });
}

/// A SUBSCRIBE whose commit the runtime learns from the resolution of an
/// unknown answer is acknowledged, then the retained value of its filter
/// follows on the subscriber, attached and idle, with no other packet:
/// the resolution names no target.
#[test]
fn a_subscription_committed_by_a_resolution_sends_its_retained_value_after_its_suback() {
    each_layout(|case, runtime, directory, controls| {
        let (subscriber, mut subscribed) = silent(runtime, b"debt-subscriber");
        let (publisher, mut publishing) = silent(runtime, b"debt-publisher");
        runtime
            .packet(publisher, 0x33, vec![0, 1, b't', 0, 1, 0, b'R'])
            .unwrap();
        let (kind, body) = served_frame(runtime, &mut publishing);
        assert_eq!((kind, &body[..2]), (0x40, &[0, 1][..]), "{case}");
        let quiet = frames_turning(runtime, &mut subscribed, Duration::from_millis(300), |_| {
            false
        });
        assert!(quiet.is_empty(), "{case}: {quiet:x?}");
        let control = controls.join("drop-next-subscriptions-result");
        std::fs::write(&control, []).unwrap();
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        dropped_then_resolved(runtime, &control);
        let read = frames_turning(runtime, &mut subscribed, PATIENCE, |read| read.len() >= 2);
        assert!(
            resolved(directory),
            "{case}: the outcome was never resolved"
        );
        let kinds: Vec<_> = read
            .iter()
            .map(|(kind, body)| (*kind & 0xf0, body.last().copied()))
            .collect();
        assert_eq!(
            kinds,
            [(0x90, Some(1)), (0x30, Some(b'R'))],
            "{case}: SUBACK, then the retained value: {read:x?}"
        );
    });
}

/// An UNSUBSCRIBE arms no notification: only a SUBACK consumes one, and an
/// UNSUBACK leaves none behind.
#[test]
fn an_unsubscribe_leaves_no_suback_notification_pending() {
    each_layout(|case, runtime, _directory, _controls| {
        let (subscriber, mut subscribed) = silent(runtime, b"debt-unsubscriber");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        let read = frames_turning(runtime, &mut subscribed, PATIENCE, |read| !read.is_empty());
        assert_eq!(
            read.first().map(|(kind, _)| *kind & 0xf0),
            Some(0x90),
            "{case}"
        );
        runtime
            .packet(subscriber, 0xa2, vec![0, 2, 0, 0, 1, b't'])
            .unwrap();
        let read = frames_turning(runtime, &mut subscribed, PATIENCE, |read| !read.is_empty());
        assert_eq!(
            read.first().map(|(kind, _)| *kind & 0xf0),
            Some(0xb0),
            "{case}"
        );
    });
}

/// The reads of the work of sessions the store has served so far, while
/// `journal-work-reads` exists.
fn work_reads(directory: &Path) -> usize {
    super::journal_file_text(directory.join("events.jsonl"))
        .lines()
        .filter(|line| line.contains("\"work_read\""))
        .count()
}

/// A subscriber at QoS 2 answers PUBREC for m0 and m1; the answer of m0's
/// PUBREL-ready command stays unknown to the core until its resolution
/// (`hold-pubrel-ready-result`), m1's is committed, so m1's PUBREL waits
/// behind m0's (MQTT-4.6.0-4); m2 is claimed (its PUBLISH may wait behind
/// m1's PUBREL, as the coordinator orders them). Nothing new is committed
/// for the session: until the resolution, nothing reads its work again.
/// Then the PUBRELs leave in the order of the PUBRECs, and m2 once.
#[test]
fn a_session_waiting_for_an_unknown_pubrel_ready_answer_reads_nothing() {
    each_layout(|case, runtime, directory, controls| {
        let (subscriber, mut subscribed) = silent(runtime, b"rest-subscriber");
        let (publisher, mut publishing) = silent(runtime, b"rest-publisher");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 2])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut subscribed).0, 0x90, "{case}");
        let mut publish = |runtime: &mut Runtime<'_>, id: u8, payload: u8| {
            runtime
                .packet(publisher, 0x34, vec![0, 1, b't', 0, id, 0, payload])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut publishing).0, 0x50, "{case}");
            runtime.packet(publisher, 0x62, vec![0, id]).unwrap();
            assert_eq!(served_frame(runtime, &mut publishing).0, 0x70, "{case}");
        };
        let mut delivered = Vec::new();
        for (id, payload) in [(7u8, b'A'), (8, b'B')] {
            publish(runtime, id, payload);
            let (kind, body) = served_frame(runtime, &mut subscribed);
            assert_eq!(kind & 0xf6, 0x34, "{case}: a QoS 2 PUBLISH");
            assert_eq!(*body.last().unwrap(), payload, "{case}");
            delivered.push(vec![body[3], body[4]]);
        }
        std::fs::write(controls.join("hold-pubrel-ready-result"), []).unwrap();
        // On the wire: the owner reads the subscriber's acknowledgements.
        for id in &delivered {
            subscribed.write_all(&[0x50, 2, id[0], id[1]]).unwrap();
        }
        publish(runtime, 9, b'C');
        // Long enough for m1's preparation and m2's claim to be answered.
        let mut read = frames_turning(runtime, &mut subscribed, Duration::from_millis(400), |_| {
            false
        });
        std::fs::write(controls.join("journal-work-reads"), []).unwrap();
        read.extend(frames_turning(
            runtime,
            &mut subscribed,
            Duration::from_millis(400),
            |_| false,
        ));
        let reads = work_reads(directory);
        std::fs::remove_file(controls.join("journal-work-reads")).unwrap();
        assert!(
            read.iter().all(|(kind, _)| *kind != 0x62),
            "{case}: a PUBREL left before m0's was known: {read:x?}"
        );
        assert_eq!(
            reads, 0,
            "{case}: reads of the session's work with nothing committed for it"
        );

        std::fs::remove_file(controls.join("hold-pubrel-ready-result")).unwrap();
        resolve_what_is_unknown(runtime);
        let published = |read: &[(u8, Vec<u8>)]| read.iter().any(|(kind, _)| kind & 0xf0 == 0x30);
        let released =
            |read: &[(u8, Vec<u8>)]| read.iter().filter(|(kind, _)| *kind == 0x62).count();
        let more = frames_turning(runtime, &mut subscribed, PATIENCE, |more| {
            released(more) >= 2 && (published(more) || published(&read))
        });
        read.extend(more);
        assert!(
            resolved(directory),
            "{case}: the outcome was never resolved: {read:x?}"
        );
        let order: Vec<_> = read
            .iter()
            .map(|(kind, body)| {
                if *kind == 0x62 {
                    (0x62, body[..2].to_vec())
                } else {
                    (
                        *kind & 0xf0,
                        body.last().map(|b| vec![*b]).unwrap_or_default(),
                    )
                }
            })
            .collect();
        let pubrels: Vec<_> = order.iter().filter(|(kind, _)| *kind == 0x62).collect();
        assert_eq!(
            pubrels,
            [&(0x62, delivered[0].clone()), &(0x62, delivered[1].clone())],
            "{case}: the PUBRELs in the order of the PUBRECs: {order:x?}"
        );
        assert_eq!(
            order
                .iter()
                .filter(|frame| **frame == (0x30, vec![b'C']))
                .count(),
            1,
            "{case}: m2 once: {order:x?}"
        );
    });
}

/// A read of stored work that finds no room for its
/// page takes the bytes a session offline holds, and is offered again. A's
/// QoS 1 delivery, which its connection never wrote, holds eleven of the
/// sixteen bytes for the stored messages, and A goes offline. A's bytes give
/// way (the store holds them), and B receives its delivery with no other
/// packet.
#[test]
fn a_read_without_room_is_offered_again_after_an_eviction() {
    OUTGOING_BYTES.with(|bytes| bytes.set(Some(16)));
    with_runtime(128, |runtime, _| {
        let (a, mut a_client) = silent(runtime, b"evict-a");
        let (b, mut b_client) = silent(runtime, b"evict-b");
        let (publisher, mut publishing) = silent(runtime, b"evict-publisher");
        for (session, client, topic) in [(a, &mut a_client, b'a'), (b, &mut b_client, b'b')] {
            runtime
                .packet(session, 0x82, vec![0, 1, 0, 0, 1, topic, 1])
                .unwrap();
            assert_eq!(served_frame(runtime, client).0, 0x90);
        }
        let mut publish = |runtime: &mut Runtime<'_>, id: u8, topic: u8| {
            let body = [&[0, 1, topic, 0, id, 0][..], b"0123456789"].concat();
            runtime.packet(publisher, 0x32, body).unwrap();
            assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
        };
        runtime.peers[&a].io.hold_output(true);
        publish(runtime, 1, b'a');
        runtime.close(a, "test_lost").unwrap();
        until(runtime, |r| {
            !r.peers.contains_key(&a) && r.closing_facts() == 0 && r.lifecycle_inflight.is_empty()
        });
        drop(a_client);
        publish(runtime, 2, b'b');
        let read = frames_turning(runtime, &mut b_client, PATIENCE, |read| !read.is_empty());
        assert_eq!(
            read.first()
                .map(|(kind, body)| (*kind & 0xf6, body.last().copied())),
            Some((0x32, Some(b'9'))),
            "B's delivery while A is offline: {read:x?}"
        );
    });
    OUTGOING_BYTES.with(|bytes| bytes.set(None));
}

/// A read of stored work that finds no room for its
/// page waits for a release, not for the next pass. A's delivery of eleven
/// bytes, which its connection has not written, holds more than half of the
/// sixteen bytes for the stored messages, and may not give way. No pass
/// offers B its work until it is written: then B receives its delivery, A
/// having acknowledged nothing.
#[test]
fn a_read_without_room_waits_for_a_release() {
    OUTGOING_BYTES.with(|bytes| bytes.set(Some(16)));
    with_runtime(128, |runtime, _| {
        let (a, mut a_client) = silent(runtime, b"room-a");
        let (b, mut b_client) = silent(runtime, b"room-b");
        let (publisher, mut publishing) = silent(runtime, b"room-publisher");
        for (session, client, topic) in [(a, &mut a_client, b'a'), (b, &mut b_client, b'b')] {
            runtime
                .packet(session, 0x82, vec![0, 1, 0, 0, 1, topic, 1])
                .unwrap();
            assert_eq!(served_frame(runtime, client).0, 0x90);
        }
        let mut publish = |runtime: &mut Runtime<'_>, id: u8, topic: u8| {
            let body = [&[0, 1, topic, 0, id, 0][..], b"0123456789"].concat();
            runtime.packet(publisher, 0x32, body).unwrap();
            assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
        };
        runtime.peers[&a].io.hold_output(true);
        publish(runtime, 1, b'a');
        publish(runtime, 2, b'b');
        until(runtime, |r| !r.stored_reads.line.is_empty());
        let mut passes = 0;
        let mut retried = 0;
        let deadline = Instant::now() + Duration::from_millis(300);
        while Instant::now() < deadline {
            runtime.turn_at(Instant::now()).unwrap();
            passes += 1;
            if runtime
                .inputs
                .iter()
                .any(|input| matches!(input, Input::WorkAvailable { .. }))
            {
                retried += 1;
            }
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            retried, 0,
            "passes that offered B its work again, of {passes}"
        );
        runtime.peers[&a].io.hold_output(false);
        let read = frames_turning(runtime, &mut b_client, PATIENCE, |read| !read.is_empty());
        assert_eq!(
            read.first()
                .map(|(kind, body)| (*kind & 0xf6, body.last().copied())),
            Some((0x32, Some(b'9'))),
            "B's delivery once A's is written: {read:x?}"
        );
    });
    OUTGOING_BYTES.with(|bytes| bytes.set(None));
}

/// With room for two reads of work: a scan waits in
/// the line before its read is emitted, never in the outbox ahead of the
/// command that makes room. On the threaded writer, without the coordinator's
/// tick (`page_admission::six_subscribers_wait_to_read`).
#[test]
fn the_reads_that_wait_are_not_emitted() {
    super::page_admission::six_subscribers_wait_to_read(super::page_admission::Writers::Threaded);
}

/// `the_reads_that_wait_are_not_emitted` on the direct store.
#[test]
fn the_reads_that_wait_are_not_emitted_on_the_direct_store() {
    super::page_admission::six_subscribers_wait_to_read(super::page_admission::Writers::Direct);
}
