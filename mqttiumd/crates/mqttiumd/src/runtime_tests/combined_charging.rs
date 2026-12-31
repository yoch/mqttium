//! The reservations made before a request is emitted, at their limits
//! together: the Persist permits of lifecycle `Persist`s
//! (`permits::Pool::Persist`), the business places of the writer's
//! reply storage (`reply_room`) and the room for the stored messages, which
//! a read takes with its page permit (`Pool::Page`). Each was brought to its
//! limit alone (`reply_permits`, `business_room`, `page_admission`); here all
//! are, with the effect box full, and then only wire capacity is released.
//! Every pending operation must complete, while `check_reservations`,
//! `check_reply_permits` and `check_page_permits` run at every dispatch.
//!
//! One limit (`Limits::in_flight`) sets both the pages' share of the reply
//! storage (`page_quota`, reserved whole) and
//! the business requests in flight, the business places being the rest of
//! the storage's `WRITER_INPUTS`. In the 4 096-connection profile
//! (`in_flight` 512) traffic reaches both limits; with the sessions of a
//! unit test it cannot, the page limit needing `in_flight` small and the
//! business limit a storage nearly used up. The test therefore models a
//! smaller reply storage: of `WRITER_INPUTS` places it takes all but the
//! pages' share and `ROOM` business places (`REPLY_STORAGE_TAKEN`), which
//! the runtime counts wherever it counts the share: an overcharge, never
//! an undercharge.
use super::page_admission::{received, subscriber};
use super::reply_permits::{held_will_page, leaving, will_decided};
use super::*;
use crate::writer::permits::Pool;
use std::cell::Cell;

thread_local! {
    /// Whether the lifecycle results of this thread's runtime are refused.
    static REFUSED: Cell<bool> = const { Cell::new(false) };
}

/// A lifecycle result the core refuses for result slots while `REFUSED`
/// is set; the answer of a release is not refused.
fn refused_result(input: &Input) -> bool {
    REFUSED.with(Cell::get)
        && matches!(input, Input::StoreResult { .. })
        && !matches!(
            input,
            Input::StoreResult {
                reply: StoreReply::Outcome(StoreOutcome::Committed(
                    CommitFacts::InboundReleased { .. }
                )),
                ..
            }
        )
}

/// The two writers a case runs on.
#[derive(Clone, Copy, Debug)]
enum Mode {
    Direct,
    Threaded,
}

/// The reads of stored work admitted at once: the page limit.
const READS: usize = 2;
/// The business places the modelled reply storage leaves: as many as the
/// business requests in flight (`Limits::in_flight`, `READS`), so that the
/// requests that take them are all at the writer, none in the box.
const ROOM: usize = READS;
/// The QoS 2 exchanges whose PUBRELs ask for the business places, one
/// more than there are.
const RELEASES: [u8; ROOM + 1] = [21, 22, 23];
/// The session commands whose answers hold every Persist permit: an end, for
/// which the Will waits, and opens.
const COMMANDS: usize = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;

/// Runs `test` on `mode`'s writer, with sixteen bytes for the stored
/// messages, `READS` reads of work admitted at once, and a reply storage of
/// `page_quota(READS) + ROOM` places.
fn with_mode(mode: Mode, test: impl FnOnce(&mut Runtime<'_>)) {
    with_stored_room(mode, 16, test);
}

/// The same, with `bytes` for the stored messages.
fn with_stored_room(mode: Mode, bytes: u64, test: impl FnOnce(&mut Runtime<'_>)) {
    REFUSED.with(|r| r.set(false));
    let _uncapped = super::peer_deadlines::Uncapped::on();
    OUTGOING_BYTES.with(|limit| limit.set(Some(bytes)));
    let test = |runtime: &mut Runtime<'_>| {
        runtime.set_in_flight_limit(READS);
        test(runtime);
    };
    match mode {
        Mode::Direct => super::settled_wait::with_settling_store(
            Limits::BOUNDED,
            crate::stored_memory::StorageMode::Durable,
            |runtime, _| test(runtime),
        ),
        Mode::Threaded => with_runtime(128, |runtime, _| test(runtime)),
    }
    OUTGOING_BYTES.with(|bytes| bytes.set(None));
    REPLY_STORAGE_TAKEN.with(|taken| taken.set(0));
    REFUSED.with(|r| r.set(false));
}

/// One served round of the coordinator.
fn round(runtime: &mut Runtime<'_>) {
    runtime.writer_results().unwrap();
    runtime.connections().unwrap();
    runtime.due_deadlines_at(Instant::now()).unwrap();
    runtime.drain_inputs().unwrap();
    runtime.dispatch().unwrap();
}

/// Rounds until `condition` holds or `within` has passed; whether it held.
fn rounds_until(
    runtime: &mut Runtime<'_>,
    within: Duration,
    mut condition: impl FnMut(&mut Runtime<'_>) -> bool,
) -> bool {
    let deadline = Instant::now() + within;
    while !condition(runtime) {
        if Instant::now() >= deadline {
            return false;
        }
        round(runtime);
        thread::sleep(Duration::from_millis(1));
    }
    true
}

/// A frame that reports nothing when it is written (a PINGRESP), to fill
/// a connection's output queue.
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

/// The occupancy of the three reservations, read at once.
#[derive(Debug, PartialEq, Eq)]
struct Occupancy {
    /// Persist permits taken and lifecycle or Will `Persist`s queued in
    /// the box (which take one at their dispatch), of
    /// `Pool::Persist.total()`.
    persist: usize,
    /// Page permits held, of `page_quota(in_flight)`.
    pages: usize,
    /// Sessions waiting to read stored work.
    readers: usize,
    /// Business places free in the reply storage.
    business_free: usize,
    /// Effects in the box, of its sixteen places.
    boxed: usize,
}

fn occupancy(runtime: &Runtime<'_>) -> Occupancy {
    Occupancy {
        persist: Pool::Persist.total() - runtime.reply_pools.free(Pool::Persist)
            + runtime.owner.outbox().control_persists(),
        pages: Pool::Page.total() - runtime.reply_pools.free(Pool::Page),
        readers: runtime.stored_reads.line.len(),
        business_free: runtime.reply_room(),
        boxed: runtime.owner.outbox().len(),
    }
}

/// The kinds of the effects in the box, in order, for the reports.
fn box_kinds(runtime: &Runtime<'_>) -> Vec<String> {
    runtime
        .owner
        .outbox()
        .pending()
        .map(|effect| {
            let text = format!("{:?}", effect.effect());
            text.chars().take(48).collect()
        })
        .collect()
}

/// The combined case. Three subscribers of `b` and one of `a` (A); a
/// publication of ten bytes to A, which its connection has not written, holds
/// eleven of the sixteen bytes for the stored messages, then one of ten bytes
/// to `b`: the three subscribers wait to read it, without a permit.
/// A business connection brings `ROOM + 1` QoS 2 exchanges to PUBREC (a
/// publication would wait behind the lifecycle operations below: the
/// core's route barrier). The Will of a lost connection is read and its
/// page held back; opens whose answers the core refuses
/// (`REFUSED`) take every Persist permit, then the Will's page is taken
/// up behind them: its `Persist` waits for a permit. The reply storage is
/// brought to `ROOM` business places. A connection whose output queue is
/// full (the wire) then gets PINGREQs queued behind the business
/// connection's `ROOM + 1` PUBRELs, before any is served, and more until
/// one waits with the box full: the releases take the business places,
/// the last finds none, the PINGRESPs fill the box, and the answers of the
/// releases wait for a place for their PUBCOMP. The refusals of the open
/// answers end then: they need places of the box. At that moment the two
/// reservations and the room are at their limits, and nothing else is held.
/// Only the wire capacity is released, A's too, which makes room: every CONNACK, the Will's decision, every PUBCOMP, every
/// PINGRESP and the three deliveries of `b` follow, each subscriber
/// acknowledging what it receives.
fn the_reservations_at_their_limits_release_with_the_wire(mode: Mode) {
    with_mode(mode, |runtime| {
        // Room for the connections of all the session commands.
        runtime.set_limits(Limits {
            connections: 2 * COMMANDS,
            ..runtime.limits
        });
        let (a, _a_client) = subscriber(runtime, b"combined-a", 8, SessionExpiry::Never, b'a');
        let mut readers = Vec::new();
        for id in [&b"combined-b1"[..], b"combined-b2", b"combined-b3"] {
            readers.push(subscriber(runtime, id, 8, SessionExpiry::Never, b'b'));
        }
        let (publisher, mut publisher_client) = subscriber(
            runtime,
            b"combined-publisher",
            8,
            SessionExpiry::Never,
            b'p',
        );
        let (business, mut business_client) =
            subscriber(runtime, b"combined-business", 8, SessionExpiry::Never, b'q');
        let (wire, mut wire_client) =
            subscriber(runtime, b"combined-wire", 8, SessionExpiry::Never, b'w');
        let (ending, _ending_client) = leaving(runtime, b"combined-end");
        // A's delivery leaves no room: the subscribers of `b` wait.
        runtime.peers[&a].io.hold_output(true);
        runtime
            .packet(
                publisher,
                0x32,
                vec![0, 1, b'a', 0, 1, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, b'a'],
            )
            .unwrap();
        let mut publisher_frames = Vec::new();
        runtime
            .packet(
                publisher,
                0x32,
                vec![0, 1, b'b', 0, 2, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, b'9'],
            )
            .unwrap();
        let wait = rounds_until(runtime, Duration::from_secs(5), |r| {
            publisher_frames.extend(received(&mut publisher_client));
            r.stored_reads.line.len() == readers.len()
        });
        assert!(
            wait,
            "{mode:?}: the subscribers of `b` do not all wait: {}; {}",
            runtime.stored_reads.line.len(),
            runtime.rest_report()
        );
        // The business connection's QoS 2 exchanges reach PUBREC: their
        // PUBRELs will be the business load.
        let mut business_frames = Vec::new();
        for id in RELEASES {
            runtime
                .packet(business, 0x34, vec![0, 1, b'r', 0, id, 0, b'v'])
                .unwrap();
            let pubrec = rounds_until(runtime, Duration::from_secs(5), |_| {
                business_frames.extend(received(&mut business_client));
                business_frames
                    .iter()
                    .any(|(kind, body)| *kind == 0x50 && body[..2] == [0, id])
            });
            assert!(pubrec, "{mode:?}: PUBREC {id}");
        }
        // The Will of a lost connection, its page held back. It waits for the
        // end of `ending`, which moves the routes.
        let (page, _will_client) = held_will_page(runtime);
        runtime.test_controls.held_results.push(page);
        let renewed = runtime.owner.renew_box(
            &mut runtime._authority,
            NonZeroUsize::new(16).unwrap(),
            NonZeroU32::new(65_536).unwrap(),
        );
        assert!(renewed.is_ok(), "{mode:?}: {renewed:?}");
        // The Persist limit: session commands, their answers refused.
        runtime.test_controls.force_result_slots = Some(refused_result);
        REFUSED.with(|r| r.set(true));
        runtime.close(ending, "test_close").unwrap();
        let mut clients = Vec::new();
        for index in 1..COMMANDS {
            let (generation, client) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                ..connect_packet(format!("combined-open-{index}").as_bytes())
            };
            runtime.connect(generation, connect).unwrap();
            clients.push(client);
        }
        let retained = rounds_until(runtime, Duration::from_secs(5), |r| {
            r.control_answers() >= COMMANDS
        });
        assert!(
            retained,
            "{mode:?}: the answers were not retained: {:?}; {}",
            occupancy(runtime),
            runtime.rest_report()
        );
        // The Will's page is taken up behind them.
        let index = runtime
            .test_controls
            .held_results
            .iter()
            .position(|input| matches!(input, Input::WillPage { .. }))
            .expect("the page the test holds");
        let page = runtime.test_controls.held_results.remove(index);
        runtime.inputs.push_back(page);
        round(runtime);
        // The business limit: a reply storage of the pages' share and
        // `ROOM` business places.
        let share = page_quota(runtime.limits.in_flight);
        REPLY_STORAGE_TAKEN.with(|taken| taken.set(WRITER_INPUTS - share - ROOM));
        // The wire is full. The PUBRELs, then PINGREQs, are queued before
        // any is served: the releases take the business places, the last
        // finds none, and the PINGRESPs fill the box.
        let io = &runtime.peers[&wire].io;
        io.hold_output(true);
        while io.try_send_outgoing(unreported()).is_ok() {}
        for id in RELEASES {
            runtime.packet(business, 0x62, vec![0, id]).unwrap();
        }
        for _ in 0..16 {
            runtime.packet(wire, 0xc0, Vec::new()).unwrap();
        }
        // The box is full when a PINGREQ of the wire waits, deferred or
        // in its lane, with every place taken.
        let ping_waits = |runtime: &Runtime<'_>| {
            runtime.owner.outbox().len() == 16
                && runtime
                    .deferred_inputs
                    .iter()
                    .chain(runtime.inputs.all())
                    .any(|input| {
                        matches!(input, Input::Packet { connection, packet: InboundPacket::Pingreq, .. } if *connection == wire)
                    })
        };
        let mut pings = 16;
        round(runtime);
        while !ping_waits(runtime) && pings < 64 {
            runtime.packet(wire, 0xc0, Vec::new()).unwrap();
            round(runtime);
            pings += 1;
        }
        let filled = ping_waits(runtime);
        // The end of the refusals: the answers need places.
        REFUSED.with(|r| r.set(false));
        runtime.test_controls.force_result_slots = None;
        for _ in 0..16 {
            round(runtime);
        }
        let at_release = occupancy(runtime);
        eprintln!(
            "{mode:?} at the release: {at_release:?}; Persist permits taken {}, Persists queued {}; business requests in flight {}, business answers queued {}; deferred {}, {} PINGREQs",
            Pool::Persist.total() - runtime.reply_pools.free(Pool::Persist),
            runtime.owner.outbox().control_persists(),
            runtime.inflight.len(),
            runtime.inputs.replies(),
            runtime.deferred_inputs.len(),
            pings
        );
        let box_at_release = box_kinds(runtime);
        let held = runtime.session_requests.len();
        let outstanding = (
            runtime.test_controls.held_results.len(),
            runtime.test_controls.hold_delivery_claimed,
            runtime.test_controls.hold_inbound_released,
            runtime.test_controls.hold_receipts_collected,
            runtime.test_controls.hold_will_page,
        );
        let report = |runtime: &Runtime<'_>| {
            format!(
                "{mode:?}: at the release {at_release:?} box {box_at_release:?}; now {:?}, {} opens unanswered, Will {:?}, {} deferred; {}",
                occupancy(runtime),
                runtime.session_requests.len(),
                runtime.owner.will_status(),
                runtime.deferred_inputs.len(),
                runtime.rest_report()
            )
        };
        assert!(
            filled,
            "{mode:?}: the PINGRESPs did not fill the box: {}",
            report(runtime)
        );
        assert_eq!(
            at_release,
            Occupancy {
                persist: Pool::Persist.total(),
                pages: 0,
                readers: readers.len(),
                business_free: 0,
                boxed: 16,
            },
            "{}",
            report(runtime)
        );
        assert!(
            held > 0,
            "{mode:?}: the opens went through before the release"
        );
        // Nothing the test holds is outstanding: only the wire is.
        assert_eq!(outstanding, (0, false, false, false, false), "{mode:?}");
        // Only the wire capacity is released.
        runtime.peers[&wire].io.hold_output(false);
        runtime.peers[&a].io.hold_output(false);
        let mut delivered = vec![0; readers.len()];
        let mut pingresps = 0;
        let done = rounds_until(runtime, PATIENCE, |r| {
            publisher_frames.extend(received(&mut publisher_client));
            business_frames.extend(received(&mut business_client));
            pingresps += received(&mut wire_client)
                .iter()
                .filter(|(kind, _)| *kind == 0xd0)
                .count();
            for (count, (generation, client)) in delivered.iter_mut().zip(readers.iter_mut()) {
                for (kind, body) in received(client) {
                    if kind & 0xf6 == 0x32 && body.last() == Some(&b'9') {
                        *count += 1;
                        r.packet(*generation, 0x40, body[3..5].to_vec()).unwrap();
                    }
                }
            }
            r.session_requests.is_empty()
                && will_decided(r)
                && publisher_frames
                    .iter()
                    .filter(|(kind, _)| *kind == 0x40)
                    .count()
                    == 2
                && RELEASES.iter().all(|id| {
                    business_frames
                        .iter()
                        .any(|(kind, body)| *kind == 0x70 && body[..2] == [0, *id])
                })
                && pingresps >= pings
                && delivered.iter().all(|count| *count == 1)
        });
        assert!(
            done,
            "{}; PUBACKs {}, PUBCOMPs {}, PINGRESPs {pingresps} of {pings}, deliveries {delivered:?}",
            report(runtime),
            publisher_frames
                .iter()
                .filter(|(kind, _)| *kind == 0x40)
                .count(),
            business_frames
                .iter()
                .filter(|(kind, _)| *kind == 0x70)
                .count()
        );
        for client in &mut clients {
            assert_eq!(served_frame(runtime, client).0, 0x20, "{mode:?}: CONNACK");
        }
    });
}

#[test]
fn direct_the_reservations_at_their_limits_release_with_the_wire() {
    the_reservations_at_their_limits_release_with_the_wire(Mode::Direct);
}

#[test]
fn threaded_the_reservations_at_their_limits_release_with_the_wire() {
    the_reservations_at_their_limits_release_with_the_wire(Mode::Threaded);
}

/// A client whose output is held has all the room, and two others wait to
/// read. Its write ends while the reply storage has no place left: the first
/// of the two reads its message, and the claim of it is refused for want of a
/// place for its answer. Its session must not wait behind the other read,
/// which lacks the room of that message: the claim is made once an answer has
/// given a place back, and both messages go out.
fn a_claim_refused_for_its_answer_is_made_again(mode: Mode) {
    with_mode(mode, |runtime| {
        let mut client = |id: &[u8], topic| subscriber(runtime, id, 8, SessionExpiry::Never, topic);
        let (holder, _holder_client) = client(b"claim-holder", b'a');
        let mut readers = [client(b"claim-first", b'b'), client(b"claim-next", b'c')];
        let (publisher, _publisher_client) = client(b"claim-publisher", b'p');
        runtime.peers[&holder].io.hold_output(true);
        for (id, topic) in [(1, b'a'), (2, b'b'), (3, b'c')] {
            let message = [&[0, 1, topic, 0, id, 0][..], b"0123456789"].concat();
            runtime.packet(publisher, 0x32, message).unwrap();
        }
        let both = rounds_until(runtime, PATIENCE, |r| r.stored_reads.line.len() == 2);
        assert!(both, "{mode:?}: both wait; {}", runtime.rest_report());
        // Until every answer is applied, the message of the held client's read
        // included, the storage is not full: that claim is not the one refused.
        let quiet = rounds_until(runtime, PATIENCE, |r| {
            r.stored_reads.in_flight.is_empty()
                && r.inflight.is_empty()
                && r.inputs.is_empty()
                && r.owner.outbox_is_empty()
        });
        assert!(quiet, "{mode:?}: at rest; {}", runtime.rest_report());
        let share = page_quota(runtime.limits.in_flight);
        REPLY_STORAGE_TAKEN.with(|taken| taken.set(WRITER_INPUTS - share));
        runtime.reply_room_waits = false;
        runtime.peers[&holder].io.hold_output(false);
        let refused = rounds_until(runtime, PATIENCE, |r| {
            r.reply_room_waits && r.stored_reads.line.len() == 1
        });
        assert!(
            refused,
            "{mode:?}: the claim waits for a place, not to read; {}",
            runtime.rest_report()
        );
        // Another command has its answer: a place is back.
        REPLY_STORAGE_TAKEN.with(|taken| taken.set(0));
        runtime
            .packet(publisher, 0x33, vec![0, 1, b'x', 0, 4, 0, b'm'])
            .unwrap();
        let mut delivered = [0; 2];
        let done = rounds_until(runtime, PATIENCE, |r| {
            for (count, (generation, client)) in delivered.iter_mut().zip(&mut readers) {
                for (kind, body) in received(client) {
                    if kind & 0xf6 == 0x32 {
                        *count += 1;
                        r.packet(*generation, 0x40, body[3..5].to_vec()).unwrap();
                    }
                }
            }
            delivered == [1, 1]
        });
        assert!(done, "{mode:?}: {delivered:?}; {}", runtime.rest_report());
    });
}

#[test]
fn direct_a_claim_refused_for_its_answer_is_made_again() {
    a_claim_refused_for_its_answer_is_made_again(Mode::Direct);
}

#[test]
fn threaded_a_claim_refused_for_its_answer_is_made_again() {
    a_claim_refused_for_its_answer_is_made_again(Mode::Threaded);
}

/// What a client sends before it reads.
#[derive(Clone, Copy, Debug)]
enum Sent {
    /// So many packets that the broker, which has no place for the answers,
    /// stops reading it.
    Burst,
    /// One long message, slowly: the broker reads it all along.
    Slowly,
}

/// Two clients whose sockets take nothing hold all the room, and a third waits
/// to read. The first of the two sends, and reads once it is over. It is not
/// the silent one: the other is closed, and the third gets its message.
fn a_client_that_sends_is_not_the_silent_one(mode: Mode, what: Sent) {
    with_stored_room(mode, 2_500, |runtime| {
        let mut client = |id: &[u8], topic| subscriber(runtime, id, 8, SessionExpiry::Never, topic);
        let mut clients = [client(b"unread-one", b'a'), client(b"unread-two", b'b')];
        let (_, mut reader_client) = client(b"unread-reader", b'c');
        let (publisher, _publisher_client) = client(b"unread-publisher", b'p');
        for (generation, _) in &clients {
            let blocked = [net::ScriptedWrite::WouldBlock; 10_000];
            runtime.peers[generation].io.script_writes(&blocked);
        }
        for (id, topic) in [(1, b'a'), (2, b'b')] {
            let message = [&[0, 1, topic, 0, id, 0][..], &[b'm'; 1_000]].concat();
            runtime.packet(publisher, 0x32, message).unwrap();
        }
        let both = rounds_until(runtime, PATIENCE, |r| r.owner.page_holders().len() == 2);
        assert!(both, "{mode:?}: both hold; {}", runtime.rest_report());
        let first = runtime.owner.page_holders()[0].connection.generation;
        if clients[1].0 == first {
            clients.swap(0, 1);
        }
        let [(sending, sender_client), (silent, _silent_client)] = &mut clients;
        let begun = match what {
            // More than its queue of frames, the lane and the transport hold.
            Sent::Burst => [0xc0, 0].repeat(net::OUTPUT_SLOTS + 2 * net::INPUT_SLOTS),
            // A PUBLISH of 1,000,000 bytes.
            Sent::Slowly => vec![0x32, 0xc0, 0x84, 0x3d, 0, 1, b'x', 0, 9, 0],
        };
        sender_client.write_all(&begun).unwrap();
        // The burst goes on while the queues fill, then moves no more.
        let mut last = (0, 0);
        let sends = rounds_until(runtime, PATIENCE, |r| {
            let progress = r.peers[sending].io.output_progress();
            let still = progress.received == last.0;
            last = (progress.received, if still { last.1 + 1 } else { 0 });
            match what {
                Sent::Burst => progress.input_changes % 2 == 1 && last.1 >= 50,
                Sent::Slowly => progress.received > 0,
            }
        });
        assert!(sends, "{mode:?}, {what:?}: {}", runtime.rest_report());
        let message = [&[0, 1, b'c', 0, 3, 0][..], &[b'm'; 1_000]].concat();
        runtime.packet(publisher, 0x32, message).unwrap();
        let mut sent = Instant::now();
        let served = rounds_until(runtime, PATIENCE, |_| {
            // The long message lasts 4 s at least.
            if matches!(what, Sent::Slowly) && sent.elapsed() >= Duration::from_millis(20) {
                sender_client.write_all(&[b'm'; 4_096]).unwrap();
                sent = Instant::now();
            }
            (received(&mut reader_client).iter()).any(|(kind, _)| kind & 0xf6 == 0x32)
        });
        assert!(
            served,
            "{mode:?}: the third reads; {}",
            runtime.rest_report()
        );
        let ended = |r: &Runtime<'_>, generation| {
            (r.peers.get(generation)).is_none_or(|peer| peer.io.terminal_reason().is_some())
        };
        assert!(ended(runtime, silent), "{mode:?}: the silent one is closed");
        assert!(!ended(runtime, sending), "{mode:?}: the other one is not");
    });
}

#[test]
fn direct_a_client_left_unread_is_not_the_silent_one() {
    a_client_that_sends_is_not_the_silent_one(Mode::Direct, Sent::Burst);
}

#[test]
fn threaded_a_client_left_unread_is_not_the_silent_one() {
    a_client_that_sends_is_not_the_silent_one(Mode::Threaded, Sent::Burst);
}

#[test]
fn direct_a_client_that_sends_slowly_is_not_the_silent_one() {
    a_client_that_sends_is_not_the_silent_one(Mode::Direct, Sent::Slowly);
}

#[test]
fn threaded_a_client_that_sends_slowly_is_not_the_silent_one() {
    a_client_that_sends_is_not_the_silent_one(Mode::Threaded, Sent::Slowly);
}
