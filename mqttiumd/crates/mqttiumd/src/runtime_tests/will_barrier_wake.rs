//! A Will CONNECT's existence barrier is enqueued without a signal
//! (`Runtime::pump_will_connects`): the writer is signalled once for the
//! barriers of a pump, on every exit of the pump, an error included.
use super::*;

/// Two ready Will CONNECTs: the first enqueues its barrier quietly; the
/// second finds its session held by a live MQTT 3.1.1 connection, whose
/// close reads a failing session clock, and the pump returns that error.
/// The writer, waiting for a signal only, must still serve the first
/// barrier with no further action of the runtime.
#[test]
fn a_quiet_will_barrier_is_signalled_when_a_later_takeover_fails() {
    use crate::session_time::{TimeError, testing::FakeClock};
    let sample = |tick| SessionClockReading {
        domain: [87; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(100)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let legacy = codec::Connect {
            version: codec::Version::V311,
            keep_alive: 0,
            ..connect_packet(b"barrier-wake-held")
        };
        let (old, mut client) = peer(runtime);
        runtime.connect(old, legacy.clone()).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        let session = runtime.sessions[legacy.client_id.as_slice()].id;
        assert_eq!(runtime.owner.connection_of(session), Some(old));
        // The writer's last pass is over and it waits for a signal.
        std::thread::sleep(Duration::from_millis(50));
        let pending = |connect| PendingWillConnect {
            connect,
            awaiting: false,
            answered: false,
            reported_pending: false,
            retry_at: Some(crate::mono::now()),
        };
        let (first, second) = (
            ConnectionGeneration::new(1_000),
            ConnectionGeneration::new(1_001),
        );
        runtime
            .will_connects
            .insert(first, pending(connect_packet(b"barrier-wake-free")));
        runtime.will_connects.insert(second, pending(legacy));
        clock.fail(TimeError::ClockUnavailable);
        let error = runtime
            .pump_will_connects()
            .expect_err("the takeover's close reads the failing clock");
        assert_eq!(error.code, "session_clock_unavailable");
        assert!(
            runtime.will_connects[&first].awaiting,
            "the first barrier was enqueued"
        );
        clock.set(sample(200));
        let reply = runtime
            .writer
            .threaded_mut()
            .control_receiver
            .recv_timeout(Duration::from_secs(5));
        assert!(
            matches!(
                reply,
                Ok(ControlResponse::WillBarrier { connection, .. }) if connection == first
            ),
            "the enqueued barrier was left without a signal to the writer"
        );
    });
}
