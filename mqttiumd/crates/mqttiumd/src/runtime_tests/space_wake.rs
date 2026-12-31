//! Resources an input of the coordinator waits for signal the
//! coordinator's `Wake` when they are released (model `MDeadlineWait`,
//! repaired decision, assumption 2): a pass refused by one may end in a
//! wait that no tick bounds.
//!
//! A connection's output queue: a frame the coordinator offers to a full
//! queue is refused (`TransportBackpressure`) and waits in the outbox. The
//! transport's write frees a place; the frames it wrote may report no
//! completion (`WriteReport::None`: a PUBLISH whose write no record or
//! expiry follows, an assembled SUBACK), so the place itself must signal.
use super::*;

/// A PINGRESP that reports nothing when it is written.
fn unreported() -> net::Write {
    net::Write {
        expiry: None,
        correlation: None,
        bytes: net::FrameBytes::from(vec![0xd0, 0]),
        payload: None,
        report: net::WriteReport::None,
        live: None,
    }
}

#[test]
fn a_place_freed_in_a_full_output_queue_signals_the_refused_coordinator() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = connected(runtime, b"space-wake");
        let io = &runtime.peers[&generation].io;
        io.hold_output(true);
        for _ in 0..net::OUTPUT_SLOTS {
            io.try_send_outgoing(unreported()).unwrap();
        }
        assert!(
            matches!(
                io.try_send_outgoing(unreported()),
                Err(TrySendError::Full(_))
            ),
            "the queue is full"
        );
        let _ = runtime.wake.take();
        io.hold_output(false);
        // The client reads what the transport writes; nothing else runs.
        let mut read = 0;
        let mut byte = [0u8; 2];
        while read < net::OUTPUT_SLOTS {
            client.read_exact(&mut byte).unwrap();
            assert_eq!(byte, [0xd0, 0]);
            read += 1;
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while !runtime.wake.is_pending() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime.wake.is_pending(),
            "the places freed in the output queue left the refused coordinator unsignalled"
        );
    });
}
