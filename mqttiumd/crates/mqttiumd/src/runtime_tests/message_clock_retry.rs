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
