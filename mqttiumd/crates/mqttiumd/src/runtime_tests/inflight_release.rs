//! The in-flight limit of business requests is a global refusal of the
//! sink (`SubmitBlock::InFlightLimit`) that the writer alone releases: by
//! answering the request in flight. Without the 20 ms tick, the answer
//! must wake the coordinator from an actual wait, and the refused head of
//! the box must then be submitted.
use super::external_release::{QUIET, Release, arrived, connected, released_from_a_wait};
use super::*;
use std::sync::atomic::AtomicBool;

/// The in-flight limit is one. The coordinator's business lane, built as
/// the writer builds it (`writer::owner_request_lanes`, signalling the
/// coordinator's `Wake` for space) with room for four requests, is read by
/// the test, not by the writer: until the release, a forwarding thread
/// hands the writer every request but the publications, so that a read of
/// stored work is answered; a publisher's first QoS 1 `Persist` is in
/// flight in the test's hands, unanswered, and the second, refused for the
/// limit, stands at the head of the box with another connection's
/// PINGRESPs behind it. The case starts once the writer owes this lane
/// nothing but that request (no read of stored work, no Will read). At
/// the release the forwarding stops and the request alone goes to the
/// writer (taking it from a lane that never refused a send owes no space
/// signal). Every wait after the release must end by a signal, and the
/// writer's own announcement of a flush that transferred this request's
/// answer (`answer_flush`, the request named) must be seen: an older
/// reply's announcement, arriving late, credits nothing; every later
/// request is withheld until it was seen. Both PUBACKs and every PINGRESP
/// then arrive.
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
        let forward = {
            let writer = original.clone();
            move |mut request| loop {
                match writer.try_send(request) {
                    Ok(()) => return true,
                    Err(TrySendError::Full(back)) => {
                        request = back;
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(TrySendError::Disconnected(_)) => return false,
                }
            }
        };
        // Until the release: the publications are kept, the rest goes on.
        let started = Arc::new(AtomicBool::new(false));
        let forwarder = {
            let (started, forward) = (started.clone(), forward.clone());
            thread::spawn(move || {
                let mut kept = std::collections::VecDeque::new();
                while !started.load(Ordering::SeqCst) {
                    while let Ok(request) = lane.try_recv() {
                        match &request {
                            crate::writer::Request::Effect(effect)
                                if matches!(effect.effect(), Effect::Persist { .. }) =>
                            {
                                kept.push_back(request);
                            }
                            _ => {
                                forward(request);
                            }
                        }
                    }
                    thread::sleep(Duration::from_millis(1));
                }
                (lane, kept)
            })
        };
        runtime.set_in_flight_limit(1);
        for id in 1..=2u8 {
            runtime
                .packet(publisher, 0x33, vec![0, 1, b'i', 0, id, 0, b'v'])
                .unwrap();
        }
        let pings = 3;
        for _ in 0..pings {
            runtime.packet(pinger, 0xc0, Vec::new()).unwrap();
        }
        let releasing = started.clone();
        let (mut pubacks, mut pingresps) = (Vec::new(), Vec::new());
        released_from_a_wait(
            runtime,
            "in-flight limit",
            QUIET,
            super::external_release::answer_flush(),
            |r| {
                r.inflight.len() == 1
                    && (started.load(Ordering::SeqCst)
                        || (r.stored_reads.in_flight.is_empty() && r.will_reads.is_none()))
                    && r.owner
                        .outbox()
                        .pending()
                        .any(|effect| matches!(effect.effect(), Effect::Persist { .. }))
            },
            move |release: Release| {
                releasing.store(true, Ordering::SeqCst);
                let (lane, mut kept) = forwarder.join().unwrap();
                let first = kept.pop_front().expect("the request in flight");
                if let crate::writer::Request::Effect(effect) = &first {
                    release.answered_by(effect.id());
                }
                release.released();
                if !forward(first) {
                    return;
                }
                // The later requests wait until the first answer's own wake
                // was seen: no later answer can be credited for it.
                while !release.credited() && !release.over() {
                    thread::sleep(Duration::from_millis(1));
                }
                while let Some(request) = kept.pop_front() {
                    if !forward(request) {
                        return;
                    }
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
