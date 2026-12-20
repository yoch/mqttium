//! The CONNECT deadline of the connections the tests make (`peer`): a
//! connection whose CONNECT is part of a case's set-up meets the test's
//! `PATIENCE`, not the product's three seconds of real time, which a store
//! slowed by a busy machine can outlast before the CONNACK; a connection
//! accepted at the product's instant (`accepted_peer`), for the cases
//! whose subject is that deadline, meets the product's.
//!
//! The store's answer to the Open is held, the writer never seeing the
//! request, and the coordinator's clock is frozen and moved by hand past
//! the product's deadline, which runs from the take of the CONNECT.
use super::*;

/// Whether `generation` is gone, retiring, or closing after its answer (a
/// CONNECT waiting for its Will lookup is answered busy at its deadline).
fn ended(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .peers
        .get(&generation)
        .is_none_or(|peer| peer.retire_code().is_some() || peer.closing().is_some())
}

/// A connection made by `make` sends its CONNECT; the Open's request is
/// held from the writer; the frozen clock passes the product's CONNECT
/// deadline by one nanosecond, then, if the connection is still open, the
/// test's patience. Returns whether it ended past each.
fn open_held_past_the_deadlines(
    make: fn(&mut Runtime<'_>) -> (ConnectionGeneration, TcpStream),
) -> (bool, bool) {
    let mut ended_at = (false, false);
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _client) = make(runtime);
        let requests = crate::wake::Wake::new();
        let (held, lane) = crate::wake::signalled_with_space(
            crate::writer::CONTROL_QUEUE,
            &requests,
            &runtime.wake.clone(),
        );
        let writers = std::mem::replace(&mut runtime.writer.threaded_mut().control_sender, held);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let taken = clock.now();
            runtime
                .connect(generation, connect_packet(b"held-open"))
                .unwrap();
            for _ in 0..3 {
                runtime.turn_at(clock.now()).unwrap();
            }
            assert!(
                lane.ready_to_receive(),
                "the Open's first step did not reach the held lane"
            );
            clock.advance(taken + CONNECT_DEADLINE + Duration::from_nanos(1) - clock.now());
            runtime.turn_at(clock.now()).unwrap();
            ended_at.0 = ended(runtime, generation);
            if !ended_at.0 {
                clock.advance(taken + PATIENCE + Duration::from_nanos(1) - clock.now());
                runtime.turn_at(clock.now()).unwrap();
                ended_at.1 = ended(runtime, generation);
            }
        }));
        runtime.writer.threaded_mut().control_sender = writers;
        if let Err(payload) = outcome {
            std::panic::resume_unwind(payload);
        }
    });
    ended_at
}

/// A set-up connection whose Open the store has not answered three
/// seconds after the take of its CONNECT is still open, and closed past the
/// test's patience.
#[test]
fn a_set_up_connection_outlives_an_open_held_past_three_seconds() {
    assert_eq!(
        open_held_past_the_deadlines(peer),
        (false, true),
        "(closed past CONNECT_DEADLINE, closed past PATIENCE)"
    );
}

/// A connection accepted at the product's instant whose Open the store has
/// not answered is closed one nanosecond past three seconds from the take
/// of its CONNECT.
#[test]
fn an_accepted_connection_still_meets_the_products_connect_deadline() {
    assert_eq!(
        open_held_past_the_deadlines(accepted_peer),
        (true, false),
        "(closed past CONNECT_DEADLINE, closed past PATIENCE)"
    );
}
