//! The command of a Will names its receivers and the revision of the routes.
//! A session with subscriptions that ends at the same time changes them, by
//! another lane to the store: the Will waits for the one that went before it,
//! and the one that comes after it waits for its answer. The store refuses the
//! Will otherwise, and it is late by the ten seconds of its retry. On the real
//! writer and store.
use super::*;

const TOPIC: &[u8] = b"atelier/sensor/status";

/// `name`, subscribed to the topic of the Will; its session ends with its
/// connection.
pub(super) fn receiver(
    runtime: &mut Runtime<'_>,
    name: &[u8],
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let connect = codec::Connect {
        expiry: SessionExpiry::OnDisconnect,
        ..connect_packet(name)
    };
    runtime.connect(generation, connect).unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x20);
    let mut subscribe = vec![0, 1, 0, 0, TOPIC.len() as u8];
    subscribe.extend_from_slice(TOPIC);
    subscribe.push(1);
    runtime.packet(generation, 0x82, subscribe).unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x90);
    (generation, client)
}

/// One of two receivers of a Will leaves around the instant the page of the
/// Will reaches the owner, as `meet` plays it: the other gets the Will, not
/// ten seconds later. The store answers nothing from the closing of its gate
/// to the end of `meet`.
fn a_receiver_leaves(meet: impl FnOnce(&mut Runtime<'_>, ConnectionGeneration, &TurnGate)) {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        let (_staying, mut receiving) = receiver(runtime, b"staying");
        let (leaving, _left) = receiver(runtime, b"leaving");
        let (dying, mut dying_client) = peer(runtime);
        let connect = codec::Connect {
            keep_alive: 0,
            ..will_connect(b"sensor", SessionExpiry::After(600))
        };
        runtime.connect(dying, connect).unwrap();
        assert_eq!(served_frame(runtime, &mut dying_client).0, 0x20);
        runtime.close(dying, "test_close").unwrap();
        runtime.test_controls.hold_will_page = true;
        until(runtime, |r| {
            !r.test_controls.held_results.is_empty()
                && r.lifecycle_inflight.is_empty()
                && r.inflight.is_empty()
        });
        meet(runtime, leaving, &gate);
        gate.free();
        until(runtime, |r| {
            let status = r.owner.will_status();
            !r.owner.will_discovery_owed() && !status.reading && !status.admission_pending
        });
        assert!(
            runtime.owner.will_retry().is_none(),
            "the Will was refused for the receiver that left"
        );
        let (first, body) = served_frame(runtime, &mut receiving);
        assert_eq!((first >> 4, &body[2..2 + TOPIC.len()]), (3, TOPIC));
    });
}

/// The page held reaches the owner.
fn give_the_page(runtime: &mut Runtime<'_>) {
    let page = runtime
        .test_controls
        .held_results
        .pop()
        .expect("a page held");
    runtime.inputs.push_back(page);
}

#[test]
fn a_will_waits_for_the_session_that_ended_while_it_was_read() {
    a_receiver_leaves(|runtime, leaving, gate| {
        gate.close();
        runtime.close(leaving, "test_close").unwrap();
        until(runtime, |r| !r.lifecycle_inflight.is_empty());
        give_the_page(runtime);
        pump(runtime);
    });
}

/// A message is with the store, and the Will behind it: the session that ends
/// meanwhile does not go ahead of the Will.
#[test]
fn a_session_that_ends_goes_behind_the_will_that_waits_for_a_message() {
    a_receiver_leaves(|runtime, leaving, gate| {
        let (sender, _sending) = connected(runtime, b"sender");
        gate.close();
        runtime.packet(sender, 0x33, publish_body(1)).unwrap();
        until(runtime, |r| !r.inflight.is_empty());
        give_the_page(runtime);
        until(runtime, |r| r.owner.will_status().admission_pending);
        runtime.close(leaving, "test_close").unwrap();
        until(runtime, |r| {
            !r.lifecycle.is_empty() || r.owner.lifecycle_count() != 0
        });
        pump(runtime);
    });
}
