//! MQTT 5: a publication past the Receive Maximum waits while a place of the
//! window comes free without the client. Once every place waits for a PUBREL
//! it is refused with 0x93.
use super::*;

/// The client of `all_but_the_last_qos2`, without a Keep Alive.
fn connected(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..connect_packet(b"flow-new-id")
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    (generation, client)
}

/// Three windows of publications at QoS 1 in one write: each is answered, in
/// their order.
#[test]
fn publications_at_qos_1_past_the_receive_maximum_are_all_served_in_order() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = connected(runtime);
        let mut burst = Vec::new();
        for id in 1..=3 * LAST {
            let body = publish_body(id);
            burst.extend_from_slice(&[0x32, body.len() as u8]);
            burst.extend_from_slice(&body);
        }
        client.write_all(&burst).unwrap();
        for id in 1..=3 * LAST {
            assert_eq!(served_frame(runtime, &mut client), (0x40, unmatched(id)));
        }
        assert!(runtime.peers[&generation].closing().is_none());
    });
}

/// The answers that free the places take two seconds to leave: the
/// publication that waits for them is served then.
#[test]
fn a_publication_waits_for_an_answer_that_is_slow_to_leave() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = connected(runtime);
        runtime.peers[&generation].io.hold_output(true);
        for id in 1..=OVER {
            runtime.packet(generation, 0x32, publish_body(id)).unwrap();
        }
        until(runtime, |r| {
            let acknowledged = r.frames.values().filter(|p| p.kind == FrameKind::Puback);
            acknowledged.count() == usize::from(LAST)
        });
        clock.advance(Duration::from_secs(2));
        for _ in 0..3 {
            runtime.connections_at(clock.now()).unwrap();
        }
        let peer = &runtime.peers[&generation];
        assert_eq!(peer.closing().map(|v| v.0), None);
        assert!(peer.deferred_publish().is_some(), "it has no place yet");
        peer.io.hold_output(false);
        for id in 1..=OVER {
            assert_eq!(served_frame(runtime, &mut client), (0x40, unmatched(id)));
        }
    });
}

/// One place at QoS 1 among exchanges that wait for their PUBREL: the next
/// publication waits for it and takes it, at QoS 2. The one after that finds
/// no place that comes free without the client, and is refused.
#[test]
fn a_publication_is_refused_once_every_place_waits_for_a_pubrel() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = connected(runtime);
        all_but_the_last_qos2(runtime, generation, &mut client);
        runtime.peers[&generation].io.hold_output(true);
        runtime
            .packet(generation, 0x32, publish_body(LAST))
            .unwrap();
        runtime
            .packet(generation, 0x34, publish_body(OVER))
            .unwrap();
        let peer = &runtime.peers[&generation];
        assert!(peer.deferred_publish().is_some(), "it has a place");
        peer.io.hold_output(false);
        assert_eq!(served_frame(runtime, &mut client), (0x40, unmatched(LAST)));
        assert_eq!(
            served_frame(runtime, &mut client),
            (0x50, OVER.to_be_bytes().to_vec())
        );
        runtime
            .packet(generation, 0x32, publish_body(OVER + 1))
            .unwrap();
        assert_eq!(
            runtime.peers[&generation].closing().map(|v| v.0),
            Some("receive_maximum")
        );
        assert_eq!(served_frame(runtime, &mut client), (0xe0, vec![0x93, 0]));
    });
}
