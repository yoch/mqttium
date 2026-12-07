//! The in-flight limit of business requests is a global refusal of the
//! sink (`SubmitBlock::InFlightLimit`) that the writer alone releases: by
//! answering the request in flight. Without the 20 ms tick, the answer
//! must wake the coordinator from an actual wait, and the refused head of
//! the box must then be submitted.
use super::external_release::{QUIET, Release, arrived, connected, released_from_a_wait};
use super::*;

/// The in-flight limit is one. The coordinator's business lane, built as
/// the writer builds it (`writer::owner_request_lanes`, signalling the
/// coordinator's `Wake` for space) with room for four requests, is read by
/// the test, not by the writer: a publisher's first QoS 1 `Persist` is in
/// flight there, unanswered, and the second, refused for the limit, stands
/// at the head of the box with another connection's PINGRESPs behind it.
/// Once the coordinator waits with the refusal standing, the releasing
/// thread takes the request from the lane (a lane that never refused a
/// request owes no space signal: nothing wakes the coordinator) and hands
/// it alone to the writer, whose answer must wake the
/// coordinator (a signal, before any instant of its wait) and release the
/// head: both PUBACKs and every PINGRESP arrive. The later requests, which
/// the limit holds back until that answer is read, are forwarded as they
/// come.
#[test]
fn the_first_writer_answer_alone_releases_the_in_flight_limit() {
    with_runtime(128, |runtime, _| {
        let (publisher, mut publisher_client) =
            connected(runtime, b"limit-publisher", SessionExpiry::Never);
        let (pinger, mut pinger_client) = connected(runtime, b"limit-pinger", SessionExpiry::Never);
        let requests = crate::wake::Wake::new();
        let ((held, lane), _control) =
            crate::writer::owner_request_lanes(4, 1, &requests, &runtime.wake);
        let original = std::mem::replace(&mut runtime.writer.threaded_mut().sender, held);
        runtime.limits.in_flight = 1;
        for id in 1..=2u8 {
            runtime
                .packet(publisher, 0x32, vec![0, 1, b'i', 0, id, 0, b'v'])
                .unwrap();
        }
        let pings = 3;
        for _ in 0..pings {
            runtime.packet(pinger, 0xc0, Vec::new()).unwrap();
        }
        let writer = original.clone();
        let (mut pubacks, mut pingresps) = (Vec::new(), Vec::new());
        released_from_a_wait(
            runtime,
            "in-flight limit",
            QUIET,
            |r| {
                r.inflight.len() == 1
                    && r.owner
                        .outbox()
                        .pending()
                        .any(|effect| matches!(effect.effect(), Effect::Persist { .. }))
            },
            move |release: Release| {
                // No refusal of the lane: taking the request owes no signal.
                let first = lane
                    .try_recv()
                    .expect("the lane holds the request in flight");
                release.released();
                let forward = |mut request| loop {
                    match writer.try_send(request) {
                        Ok(()) => return true,
                        Err(TrySendError::Full(back)) => {
                            request = back;
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(TrySendError::Disconnected(_)) => return false,
                    }
                };
                if !forward(first) {
                    return;
                }
                while !release.over() {
                    while let Ok(request) = lane.try_recv() {
                        if !forward(request) {
                            return;
                        }
                    }
                    thread::sleep(Duration::from_millis(1));
                }
            },
            |_| {
                arrived(&mut publisher_client, &mut pubacks, 0x40, 2)
                    & arrived(&mut pinger_client, &mut pingresps, 0xd0, pings)
            },
        );
        runtime.writer.threaded_mut().sender = original;
    });
}
