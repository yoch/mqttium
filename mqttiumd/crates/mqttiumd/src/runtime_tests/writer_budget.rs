//! The writer's answers are read under the writer-input budget
//! (`Runtime::writer_results`): with inputs queued, a pass reads at most
//! `WRITER_INPUTS` less the answers already queued as inputs. Without the
//! 20 ms tick, an answer the budget left unread would have no signal of
//! its own: the writer rang the coordinator's `Wake` when it answered, and
//! the pass that consumed that wake did not read it. What forbids it is
//! the accounting of admission: an ordinary business request or a Will
//! read is emitted only when the answers queued and those it waits for fit
//! (`Sink::writer_reply_room`), the reads of stored work own a reserved
//! share (`page_quota`, prepaid by page permits), and lifecycle and
//! control answers enter a lane of their own. So the answers queued plus
//! every answer still owed by the writer never exceed the budget, and a
//! full budget leaves no place charged to an unread ordinary answer.
//!
//! Each case runs on the threaded writer and on the direct store, served
//! as the product's loop serves it, without the tick, the inequality
//! checked after every pass.
use super::external_release::{QUIET, released_from_a_wait};
use super::page_admission::{Writers, publications, received, subscriber, with_writers};
use super::will_barrier_quiet::quiet_passes;
use super::*;

/// The writer-input accounting after a pass: the answers queued as
/// inputs plus those the writer still owes (business requests and Will
/// read in flight, reads of stored work at the writer) fit the budget;
/// the ordinary answers fit beside the whole page share; and the page
/// share holds every page queued or still read. Returns the
/// answers queued (pages, others).
fn budget_holds(runtime: &Runtime<'_>, what: &str) -> (usize, usize) {
    let queued = runtime.inputs.of_writer();
    let pages = runtime
        .inputs
        .all()
        .filter(|input| matches!(input, Input::WorkPage { .. }))
        .count();
    let will = usize::from(runtime.will_reads.is_some());
    let owed = runtime.inflight.len() + will + runtime.stored_reads.in_flight.len();
    let share = page_quota(runtime.limits.in_flight);
    let state = || {
        format!(
            "{what}: {queued} answers queued ({pages} pages), {} business requests and {will} Will read in flight, {} reads at the writer, page share {share}; {}",
            runtime.inflight.len(),
            runtime.stored_reads.in_flight.len(),
            runtime.rest_report()
        )
    };
    assert!(queued + owed <= WRITER_INPUTS, "{}", state());
    assert!(
        queued - pages + runtime.inflight.len() + will + share <= WRITER_INPUTS,
        "{}",
        state()
    );
    assert!(
        pages + runtime.stored_reads.in_flight.len() <= share,
        "{}",
        state()
    );
    (pages, queued - pages)
}

/// The publications of each publisher of the case: within the
/// broker's Receive Maximum, unacknowledged.
const PUBLICATIONS: u8 = 6;

/// Two subscribers of `b` (the stored messages have eight bytes, so their
/// deliveries are read as pages of stored work) and three publishers; a pinger
/// whose output the test holds takes the only frame the coordinator may
/// have in flight, and the effect box is lowered to sixteen places.
/// Six QoS 1 publications of each publisher are then received: their PUBACKs and
/// deliveries wait in the box for a frame, the box fills, and the
/// business answers of the writer behind it are refused and stay queued
/// as inputs, or the packets behind them wait for the box. The coordinator must then wait quietly (no wait for an
/// instant already reached, a few passes in two seconds, the earlier wake
/// of the writer consumed); the transport's completion, once the pinger's
/// output is released, must wake it, and every PUBACK and delivery must
/// arrive. The accounting holds after every pass; in the course of the
/// run business answers are seen queued, and pages charged on the threaded
/// writer: the direct store answers a read in the pass that asks for it.
fn answers_behind_a_full_box(writers: Writers) {
    with_writers(writers, 8, 4, |runtime| {
        let mut subscribers: Vec<_> = [&b"budget-s1"[..], b"budget-s2"]
            .into_iter()
            .map(|id| {
                let (generation, client) = subscriber(runtime, id, 64, SessionExpiry::Never, b'b');
                (generation, client, Vec::new())
            })
            .collect();
        let mut publishers: Vec<_> = [
            &b"budget-publisher-1"[..],
            b"budget-publisher-2",
            b"budget-publisher-3",
        ]
        .into_iter()
        .map(|id| {
            let (generation, client) = subscriber(runtime, id, 8, SessionExpiry::Never, b'p');
            (generation, client, Vec::new())
        })
        .collect();
        let (pinger, mut pinger_client) =
            subscriber(runtime, b"budget-pinger", 8, SessionExpiry::Never, b'q');
        until(runtime, |r| r.frames.is_empty());
        let renewed = runtime.owner.renew_box(
            &mut runtime._authority,
            NonZeroUsize::new(16).unwrap(),
            NonZeroU32::new(65_536).unwrap(),
        );
        assert!(renewed.is_ok(), "{writers:?}: {renewed:?}");
        runtime.limits.frames = 1;
        // No room comes back while the test holds the frame: a packet of the
        // publishers waits as long as the test does.
        runtime.limits.settings.bounds.credit = PATIENCE;
        runtime.peer_deadlines.bounds.credit = PATIENCE;
        let output = runtime.peers[&pinger].io.wire_pause();
        output.hold_output(true);
        runtime.packet(pinger, 0xc0, Vec::new()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while runtime.frames.len() != 1 {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            super::external_release::round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        for (publisher, _, _) in &publishers {
            for id in 1..=PUBLICATIONS {
                runtime
                    .packet(*publisher, 0x32, vec![0, 1, b'b', 0, id, 0, b'9'])
                    .unwrap();
            }
        }
        let what = format!("{writers:?}");
        let seen = std::cell::Cell::new((0, 0));
        // Pages charged (queued or at the writer), answers queued.
        let observe = |r: &Runtime<'_>| {
            let (pages, others) = budget_holds(r, &what);
            let charged = pages + r.stored_reads.in_flight.len();
            let (most_pages, most_others) = seen.get();
            seen.set((most_pages.max(charged), most_others.max(others)));
            others
        };
        // Behind the held frame, answers of the writer or packets wait.
        let standing = |r: &Runtime<'_>| {
            let queued = observe(r);
            r.frames.len() == 1 && (queued > 0 || !r.deferred_inputs.is_empty())
        };
        // The refusal reached, with nothing more to come from the writer and
        // a pass that changes nothing, then the wait it leaves measured.
        let mut progress = runtime.progress;
        let (reached, end) = super::page_admission::served(runtime, PATIENCE, |r| {
            let idle = std::mem::replace(&mut progress, r.progress) == r.progress;
            let answered = r.inflight.is_empty()
                && r.stored_reads.in_flight.is_empty()
                && r.will_reads.is_none();
            standing(r) && idle && answered
        });
        assert!(
            reached,
            "{what}: no business answer queued behind the full box, {end:?}; {}",
            runtime.rest_report()
        );
        // The reads that wait for room look for it every 100 ms while a client
        // is asked for its own: 20 passes in 2 s, and a few signals. The tick
        // would make a hundred.
        let quiet = quiet_passes(runtime, &what, Duration::from_secs(2), standing);
        assert!(
            quiet.spins == 0 && quiet.ticked == 0 && quiet.passes <= 30,
            "{what}: the coordinator does not wait quietly with the box full: {quiet:?}"
        );
        // Without the next look, a signal alone ends the wait: the release
        // must not count on it.
        runtime.room.look_at(Instant::now() + 2 * PATIENCE);
        released_from_a_wait(
            runtime,
            &what,
            QUIET,
            super::external_release::write_completion(),
            standing,
            move |release| {
                release.released();
                output.hold_output(false);
            },
            |r| {
                observe(r);
                for (_, client, frames) in &mut publishers {
                    frames.extend(received(client));
                }
                for (generation, client, frames) in &mut subscribers {
                    for (kind, body) in received(client) {
                        if kind & 0xf6 == 0x32 {
                            r.packet(*generation, 0x40, body[3..5].to_vec()).unwrap();
                        }
                        frames.push((kind, body));
                    }
                }
                publishers.iter().all(|(_, _, frames)| {
                    frames.iter().filter(|(kind, _)| *kind == 0x40).count()
                        == usize::from(PUBLICATIONS)
                }) && subscribers.iter().all(|(_, _, frames)| {
                    publications(frames, b'9') == publishers.len() * usize::from(PUBLICATIONS)
                })
            },
        );
        assert!(
            !received(&mut pinger_client).is_empty(),
            "{what}: no PINGRESP"
        );
        let pages_seen = seen.get().0 > 0 || matches!(writers, Writers::Direct);
        assert!(
            pages_seen && seen.get().1 > 0,
            "{what}: no page was charged or no business answer queued: {:?}",
            seen.get()
        );
    });
}

#[test]
fn threaded_answers_behind_a_full_box_respect_the_writer_budget() {
    answers_behind_a_full_box(Writers::Threaded);
}

#[test]
fn direct_answers_behind_a_full_box_respect_the_writer_budget() {
    answers_behind_a_full_box(Writers::Direct);
}

/// The admission boundary of an ordinary request at equality, held by the
/// core: a business answer's room is reserved before its request is
/// emitted (`Owner::set_reply_room`, record 0074), so the excess waits as
/// inputs before the core, and the sink's budget (`Sink::writer_reply_room`)
/// is the second bound behind that reservation. The in-flight limit is
/// `WRITER_INPUTS - 1`, so the page share reserved whole (`page_quota`) is
/// `WRITER_INPUTS - 1` places and the ordinary answers have one. The
/// coordinator's business lane, built by the writer's own constructor, is
/// read by the test. A publisher's three QoS 1 publications are received:
/// the first `Persist` is emitted and held in the lane, unanswered, which
/// fills the budget exactly; the other two publications wait, deferred, in
/// their order, and no `Persist` of theirs is in the box. Each answer
/// disposed of, and only its disposition, lets exactly the next one
/// through, to the end of the three: each acknowledged, in order.
#[test]
fn the_excess_waits_before_the_core_at_the_budget_and_one_goes_per_answer_disposed() {
    with_runtime(128, |runtime, _| {
        let (publisher, mut client) =
            super::external_release::connected(runtime, b"edge-publisher", SessionExpiry::Never);
        let requests = crate::wake::Wake::new();
        let ((held, lane), _control) =
            crate::writer::owner_request_lanes(8, 1, &requests, &runtime.wake);
        let original = std::mem::replace(&mut runtime.writer.threaded_mut().sender, held);
        runtime.set_in_flight_limit(WRITER_INPUTS - 1);
        let share = page_quota(runtime.limits.in_flight);
        assert_eq!(share, WRITER_INPUTS - 1);
        for id in 1..=3u8 {
            runtime
                .packet(publisher, 0x33, vec![0, 1, b'e', 0, id, 0, b'v'])
                .unwrap();
        }
        let persists = |r: &Runtime<'_>| {
            r.owner
                .outbox()
                .pending()
                .filter(|effect| matches!(effect.effect(), Effect::Persist { .. }))
                .count()
        };
        // The identifiers of the publisher's publications waiting, deferred,
        // in their order; and those waiting anywhere else as inputs.
        let waiting = |r: &Runtime<'_>| {
            let id = |input: &Input| match input {
                Input::Packet {
                    connection,
                    packet:
                        InboundPacket::Publish {
                            packet_id: Some(id),
                            ..
                        },
                    ..
                } if *connection == publisher => Some(id.get()),
                _ => None,
            };
            let deferred: Vec<u16> = r.deferred_inputs.iter().filter_map(id).collect();
            let elsewhere = r.inputs.all().filter_map(id).count();
            (deferred, elsewhere)
        };
        let forward = |request| {
            let mut request = Some(request);
            while let Some(sent) = request.take() {
                if let Err(TrySendError::Full(back)) = original.try_send(sent) {
                    request = Some(back);
                    thread::sleep(Duration::from_millis(1));
                }
            }
        };
        // Business publications stay in the lane's place of the test; any
        // other request (a Will read, say) goes to the writer.
        let mut held_persists = std::collections::VecDeque::new();
        let collect = |held_persists: &mut std::collections::VecDeque<_>| {
            while let Ok(request) = lane.try_recv() {
                match &request {
                    crate::writer::Request::Effect(effect)
                        if matches!(effect.effect(), Effect::Persist { .. }) =>
                    {
                        held_persists.push_back(request);
                    }
                    _ => forward(request),
                }
            }
        };
        let deadline = Instant::now() + PATIENCE;
        while !(runtime.inflight.len() == 1
            && waiting(runtime).0.len() == 2
            && runtime.will_reads.is_none()
            && runtime.stored_reads.in_flight.is_empty())
        {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            super::external_release::round(runtime, Instant::now());
            collect(&mut held_persists);
            thread::sleep(Duration::from_millis(1));
        }
        for _ in 0..4 {
            super::external_release::round(runtime, Instant::now());
            collect(&mut held_persists);
        }
        assert_eq!(
            (
                runtime.inflight.len(),
                persists(runtime),
                held_persists.len()
            ),
            (1, 0, 1),
            "at equality the core emitted another request; {}",
            runtime.rest_report()
        );
        assert_eq!(
            waiting(runtime),
            (vec![2, 3], 0),
            "the excess does not wait deferred in its order; {}",
            runtime.rest_report()
        );
        assert!(runtime.will_reads.is_none() && runtime.stored_reads.in_flight.is_empty());
        assert_eq!(
            runtime.inputs.of_writer() + runtime.inflight.len() + share,
            WRITER_INPUTS,
            "the budget is not filled exactly"
        );
        // Each request alone goes to the writer; its answer is read, then
        // disposed of.
        for next in [Some(3u16), None] {
            forward(held_persists.pop_front().expect("the request in flight"));
            let deadline = Instant::now() + PATIENCE;
            while runtime.inputs.of_writer() == 0 {
                assert!(Instant::now() < deadline, "{}", runtime.rest_report());
                runtime.writer_results().unwrap();
                thread::sleep(Duration::from_millis(1));
            }
            assert_eq!((runtime.inputs.of_writer(), runtime.inflight.len()), (1, 0));
            runtime.dispatch().unwrap();
            collect(&mut held_persists);
            assert_eq!(
                (
                    runtime.inflight.len(),
                    persists(runtime),
                    held_persists.len()
                ),
                (0, 0, 0),
                "a request was emitted while the answer was queued; {}",
                runtime.rest_report()
            );
            let before = waiting(runtime).0;
            // The disposition returns the place; the deferred packets are
            // tried again from the oldest in the passes that follow.
            for _ in 0..4 {
                runtime.drain_inputs().unwrap();
                runtime.dispatch().unwrap();
                collect(&mut held_persists);
            }
            assert_eq!(
                (
                    runtime.inputs.of_writer(),
                    runtime.inflight.len(),
                    persists(runtime),
                    held_persists.len()
                ),
                (0, 1, 0, 1),
                "one answer disposed of lets exactly one request through; {}",
                runtime.rest_report()
            );
            assert_eq!(
                waiting(runtime),
                (next.into_iter().collect::<Vec<_>>(), 0),
                "the request let through is not the oldest waiting ({before:?}); {}",
                runtime.rest_report()
            );
        }
        // The last goes to the writer as it comes; the three are
        // acknowledged, in their order.
        runtime.writer.threaded_mut().sender = original.clone();
        while let Some(request) = held_persists.pop_front() {
            forward(request);
        }
        collect(&mut held_persists);
        let mut acks = Vec::new();
        let deadline = Instant::now() + PATIENCE;
        while acks.len() < 3 && Instant::now() < deadline {
            super::external_release::round(runtime, Instant::now());
            while let Ok(request) = lane.try_recv() {
                forward(request);
            }
            acks.extend(
                received(&mut client)
                    .into_iter()
                    .filter(|(first, _)| *first == 0x40)
                    .map(|(_, body)| u16::from_be_bytes([body[0], body[1]])),
            );
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(acks, vec![1, 2, 3], "{}", runtime.rest_report());
    });
}
