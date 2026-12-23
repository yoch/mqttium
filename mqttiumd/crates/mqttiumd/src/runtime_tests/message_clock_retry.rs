//! A packet held for capacity is taken up again by a retry the release
//! grants. When that retry is the only work of a pass after an idle
//! interval, it is the first step that depends on the message clock: the
//! clock is read before it, as before any other input.
use super::*;
use crate::session_time::testing::FakeClock;

fn sample(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: [0x6d; 32],
        tick,
        civil: 0,
    }
}

/// A client with no Keep Alive, connected.
fn client(runtime: &mut Runtime<'_>, id: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..connect_packet(id)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut socket).0, 0x20);
    (generation, socket)
}

/// A QoS 0 publication with a Message Expiry Interval of one second waits
/// for capacity; two seconds pass; the release's retry is the only work
/// of the next pass, which reads the message clock before stepping it.
/// The publication has expired: the subscriber receives the next
/// publication, not it (MQTT-3.3.2-5).
#[test]
fn a_held_publication_whose_expiry_passed_is_not_delivered_by_its_retry() {
    let session_clock = Arc::new(FakeClock::new(sample(1_000_000_000)));
    with_runtime_clock(128, session_clock.clone(), |runtime, _| {
        let (subscriber, mut subscribed) = client(runtime, b"clock-subscriber");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 0])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut subscribed).0, 0x90, "SUBACK");
        let (publisher, _published) = client(runtime, b"clock-publisher");
        for _ in 0..3 {
            pump(runtime);
        }
        runtime
            .packet(publisher, 0x30, vec![0, 1, b't', 5, 2, 0, 0, 0, 1, b'v'])
            .unwrap();
        assert_eq!(runtime.inputs.len(), 1, "the publication is not queued");
        // Held for capacity, as a refused step leaves it.
        let held = runtime.inputs.pop_front().unwrap();
        runtime.push_deferred_back(held);
        assert!(runtime.inputs.is_empty() && runtime.control_inputs.is_empty());
        session_clock.set(sample(3_000_000_000));
        // The release: its retry is the only work.
        runtime.deferred_retries = runtime.deferred_inputs.len();
        let clock = crate::mono::Frozen::at(Instant::now() + Duration::from_secs(2));
        // Nothing else is queued: a pass's other sources (timers, scans)
        // would read the clock for their own inputs.
        assert!(
            runtime.queued_inputs() == 0 && runtime.deferred_inputs.len() == 1,
            "other work is queued"
        );
        runtime.drain_inputs().unwrap();
        assert!(runtime.deferred_inputs.is_empty(), "the retry did not run");
        assert_eq!(
            runtime.last_message_clock_sync,
            clock.now(),
            "the retry was stepped on the message clock of before the idle interval"
        );
        drop(clock);
        for _ in 0..3 {
            pump(runtime);
        }
        runtime
            .packet(publisher, 0x30, vec![0, 1, b't', 0, b'w'])
            .unwrap();
        let (first, body) = served_frame(runtime, &mut subscribed);
        assert_eq!(first & 0xf0, 0x30, "PUBLISH");
        assert_eq!(
            body.last(),
            Some(&b'w'),
            "the publication that expired while held was delivered"
        );
    });
}

/// On the direct store, the retry may be granted inside the drain: no
/// lane holds an input and no retry is granted when it starts, then its
/// dispatch has an effect accepted (transport space appeared), which
/// grants the retry of the packet held for an effect slot, and its next
/// round steps that packet. The message clock is read before that step,
/// not on the reading of before the idle interval: the publication,
/// expired while held, is not delivered (MQTT-3.3.2-5).
#[test]
fn a_retry_granted_by_the_drains_own_dispatch_steps_on_a_fresh_message_clock() {
    use super::settled_wait::with_settling_runtime;
    with_settling_runtime(Limits::BOUNDED, |runtime, session_clock| {
        let start = session_clock.read().unwrap();
        let (subscriber, mut subscribed) = client(runtime, b"dispatch-subscriber");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 0])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut subscribed).0, 0x90, "SUBACK");
        let (publisher, _published) = client(runtime, b"dispatch-publisher");
        for _ in 0..3 {
            pump(runtime);
        }
        // QoS 0, Message Expiry Interval one second.
        runtime
            .packet(publisher, 0x30, vec![0, 1, b't', 5, 2, 0, 0, 0, 1, b'v'])
            .unwrap();
        assert_eq!(runtime.inputs.len(), 1, "the publication is not queued");
        // Held for an effect slot, as a step refused for one leaves it.
        let held = runtime.inputs.pop_front().unwrap();
        runtime.push_deferred_back(held);
        runtime.effects_awaited = true;
        // An effect waits in the box for transport space: the PINGRESP of
        // a PINGREQ stepped on the owner and not yet dispatched.
        let source = runtime.peers.get_mut(&subscriber).unwrap();
        source.ingress += 1;
        let ping = Input::Packet {
            connection: subscriber,
            ingress_order: source.ingress,
            packet: InboundPacket::Pingreq,
        };
        assert!(matches!(
            runtime.owner.step(
                ping,
                TurnGrant {
                    work_limit: WorkUnits::new(65536)
                }
            ),
            StepOutcome::Applied { .. }
        ));
        assert!(!runtime.owner.outbox_is_empty(), "no effect waits");
        // Two seconds pass, idle.
        session_clock.set(SessionClockReading {
            domain: start.domain,
            tick: start.tick + 2_000_000_000,
            civil: 0,
        });
        let clock = crate::mono::Frozen::at(Instant::now() + Duration::from_secs(2));
        assert!(
            runtime.queued_inputs() == 0
                && runtime.control_inputs.is_empty()
                && runtime.deferred_retries == 0
                && runtime.deferred_inputs.len() == 1,
            "the drain does not start with every lane empty and no retry granted"
        );
        runtime.drain_inputs().unwrap();
        assert!(
            runtime.deferred_inputs.is_empty(),
            "the retry was not granted and stepped inside the drain"
        );
        assert_eq!(
            runtime.last_message_clock_sync,
            clock.now(),
            "the retry was stepped on the message clock of before the idle interval"
        );
        drop(clock);
        assert_eq!(served_frame(runtime, &mut subscribed).0, 0xd0, "PINGRESP");
        for _ in 0..3 {
            pump(runtime);
        }
        runtime
            .packet(publisher, 0x30, vec![0, 1, b't', 0, b'w'])
            .unwrap();
        let (first, body) = served_frame(runtime, &mut subscribed);
        assert_eq!(first & 0xf0, 0x30, "PUBLISH");
        assert_eq!(
            body.last(),
            Some(&b'w'),
            "the publication that expired while held was delivered"
        );
    });
}
