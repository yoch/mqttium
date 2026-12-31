//! A CONNECT that waits for the Will of its client asks the store once, and
//! again when that Will went: as many clients may wait as Wills are to be
//! published, and the store answers their questions beside the Wills.
use super::*;
use crate::session_time::testing::FakeClock;

const CLIENT: &[u8] = b"presence";

/// The client, connected with a Will.
fn with_a_will(
    runtime: &mut Runtime<'_>,
    expiry: SessionExpiry,
) -> (ConnectionGeneration, TcpStream) {
    with_a_will_that_waits(runtime, expiry, 0)
}

/// The same with a Will that waits for `delay` seconds.
fn with_a_will_that_waits(
    runtime: &mut Runtime<'_>,
    expiry: SessionExpiry,
    delay: u32,
) -> (ConnectionGeneration, TcpStream) {
    let (connection, mut client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        expiry,
        will: Some(mqttiumd_contract::will::WillSpec {
            retain: false,
            qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
            topic: SharedBytes::copy_from(b"will", 1024).unwrap(),
            payload: SharedBytes::copy_from(b"offline", 1024).unwrap(),
            properties: mqttiumd_contract::will::WillProperties {
                delay,
                ..Default::default()
            },
        }),
        ..connect_packet(CLIENT)
    };
    runtime.connect(connection, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    (connection, client)
}

/// The client returns: its CONNECT has the answer that it still has a Will.
fn returned(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let (again, client) = peer(runtime);
    runtime.connect(again, connect_packet(CLIENT)).unwrap();
    until(runtime, |r| {
        (r.will_connects.get(&again)).is_some_and(|w| w.reported_pending && !w.awaiting)
    });
    (again, client)
}

/// The client is lost, its Will is held back, and it returns.
fn returned_after_a_loss(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let (lost, _client) = with_a_will(runtime, SessionExpiry::Never);
    runtime.owner.set_will_gated(true);
    runtime.close(lost, "test_close").unwrap();
    until(runtime, |r| {
        r.closing_facts() == 0 && r.lifecycle_inflight.is_empty() && r.owner.will_discovery_owed()
    });
    returned(runtime)
}

fn accepted(runtime: &mut Runtime<'_>, client: &mut TcpStream) {
    until(runtime, |r| {
        r.will_connects.is_empty() && r.session_requests.is_empty()
    });
    assert_eq!(read_frame(client).0, 0x20);
}

/// Whether a question to the store is due, now or later.
fn due(runtime: &Runtime<'_>) -> bool {
    runtime.will_barrier_due(runtime.clock_now()).is_some()
}

#[test]
fn a_connect_behind_its_will_asks_again_when_the_will_goes() {
    with_runtime(128, |runtime, _| {
        let (_, mut client) = returned_after_a_loss(runtime);
        assert!(!due(runtime), "it asks again while the Will is there");
        runtime.owner.set_will_gated(false);
        accepted(runtime, &mut client);
    });
}

/// The client leaves with a DISCONNECT and returns before the end of its
/// session has reached the store: that end takes its Will away, which nobody
/// publishes.
#[test]
fn a_connect_behind_a_will_that_the_end_of_its_session_takes_away_asks_again() {
    with_runtime(128, |runtime, _| {
        let (left, _client) = with_a_will(runtime, SessionExpiry::OnDisconnect);
        runtime.test_controls.hold_effects = true;
        runtime.packet(left, 0xe0, Vec::new()).unwrap();
        let (_, mut client) = returned(runtime);
        assert!(!due(runtime), "it asks again while the Will is there");
        runtime.test_controls.hold_effects = false;
        accepted(runtime, &mut client);
    });
}

/// The Will goes after the store answered and before the answer is read.
#[test]
fn a_connect_whose_will_goes_during_the_answer_asks_again() {
    with_runtime(128, |runtime, _| {
        let (again, _client) = returned_after_a_loss(runtime);
        for (gone, asks) in [(&b"other"[..], false), (CLIENT, true)] {
            runtime.will_connects.get_mut(&again).unwrap().awaiting = true;
            let gone = SharedBytes::copy_from(gone, 1024).unwrap();
            runtime.will_went(Some(&gone));
            let answer = ControlResponse::WillBarrier {
                connection: again,
                result: Ok(Some((
                    SessionId::new(1),
                    mqttiumd_contract::will::WillState::Due(0),
                ))),
            };
            runtime.apply_control_response(answer).unwrap();
            assert_eq!(due(runtime), asks);
        }
    });
}

/// The client is back in time to take its Will back, by the answer of the
/// store, and the Will comes due before its open is taken: the open waits for
/// the Will, which is published, then resumes the session.
#[test]
fn a_connect_too_late_to_take_its_will_back_waits_for_it() {
    let second = |tick: u64| SessionClockReading {
        domain: [73; 32],
        tick: tick * 1_000_000_000,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(second(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (witness, mut seen) = peer(runtime);
        runtime
            .connect(witness, connect_packet(b"witness"))
            .unwrap();
        assert_eq!(served_frame(runtime, &mut seen).0, 0x20);
        let subscribe = vec![0, 1, 0, 0, 4, b'w', b'i', b'l', b'l', 0];
        runtime.packet(witness, 0x82, subscribe).unwrap();
        assert_eq!(served_frame(runtime, &mut seen).0, 0x90);

        let (lost, _client) = with_a_will_that_waits(runtime, SessionExpiry::Never, 10);
        detach(runtime, lost);
        let (again, mut client) = peer(runtime);
        let connect = codec::Connect {
            clean_start: false,
            ..connect_packet(CLIENT)
        };
        runtime.connect(again, connect).unwrap();
        // Its settings are known, and the store has answered: its open is next.
        let deadline = Instant::now() + PATIENCE;
        runtime.drain_inputs().unwrap();
        while runtime.will_connects.contains_key(&again) {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            runtime.connections().unwrap();
            runtime.dispatch().unwrap();
            runtime.writer_results().unwrap();
        }
        let request = runtime.session_requests.of(again).unwrap();
        assert_eq!(request.takes_back_before, Some(10_000_000_000));

        clock.set(second(10));
        pump(runtime);
        assert!(
            runtime.will_connects.contains_key(&again),
            "it did not wait"
        );
        let (accepted, answer) = served_frame(runtime, &mut client);
        assert_eq!((accepted, &answer[..2]), (0x20, &[1, 0][..]));
        let (first, message) = served_frame(runtime, &mut seen);
        assert_eq!((first, &message[2..6]), (0x30, &b"will"[..]));
    });
}
