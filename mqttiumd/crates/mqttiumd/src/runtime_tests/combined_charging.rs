//! The three reservations made before a request is emitted, at their
//! limits together: the Persist permits of lifecycle and Will `Persist`s
//! (`permits::Pool::Persist`, sixteen), the page permits of the reads of
//! stored work (`Pool::Page`, `page_quota` of them admitted at once) and
//! the business places of the writer's reply storage (`reply_room`). Each
//! was brought to its limit alone (`reply_permits`, `page_admission`,
//! `business_room`); here all three are, with the effect box full, and
//! then only wire capacity is released. Every pending operation must
//! complete, while `check_reservations`, `check_reply_permits` and
//! `check_page_permits` run at every dispatch.
//!
//! Without delivery shards one limit (`Limits::in_flight`) sets both the
//! pages' share of the reply storage (`page_quota`, reserved whole) and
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
use super::reply_permits::{held_will_page, will_decided};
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
/// The opens whose answers hold every Persist permit.
const OPENS: usize = 16;

/// Runs `test` on `mode`'s writer, the payload cache holding sixteen
/// bytes, `READS` reads of work admitted at once, and a reply storage of
/// `page_quota(READS) + ROOM` places.
fn with_mode(mode: Mode, test: impl FnOnce(&mut Runtime<'_>)) {
    REFUSED.with(|r| r.set(false));
    let _uncapped = super::peer_deadlines::Uncapped::on();
    PAYLOAD_BYTES.with(|bytes| bytes.set(Some(16)));
    let test = |runtime: &mut Runtime<'_>| {
        runtime.set_in_flight_limit(READS);
        test(runtime);
    };
    match mode {
        Mode::Direct => super::settled_wait::with_settling_store(
            Limits::BOUNDED,
            crate::writer::StorageMode::Durable,
            |runtime, _| test(runtime),
        ),
        Mode::Threaded => with_runtime(128, |runtime, _| test(runtime)),
    }
    PAYLOAD_BYTES.with(|bytes| bytes.set(None));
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
    /// Sessions waiting for a page permit.
    page_waiters: usize,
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
        page_waiters: runtime.page_waiters.len(),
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
/// publication of ten bytes to A, unacknowledged, holds ten of the sixteen
/// bytes of the payload cache, then one of ten bytes to `b`: two pages are
/// parked with the two page permits, the third subscriber waits for one.
/// A business connection brings `ROOM + 1` QoS 2 exchanges to PUBREC (a
/// publication would wait behind the lifecycle operations below: the
/// core's route barrier). The Will of a lost connection is read and its
/// page held back; sixteen opens whose answers the core refuses
/// (`REFUSED`) take every Persist permit, then the Will's page is taken
/// up behind them: its `Persist` waits for a permit. The reply storage is
/// brought to `ROOM` business places. A connection whose output queue is
/// full (the wire) then gets PINGREQs queued behind the business
/// connection's `ROOM + 1` PUBRELs, before any is served, and more until
/// one waits with the box full: the releases take the business places,
/// the last finds none, the PINGRESPs fill the box, and the answers of the
/// releases wait for a place for their PUBCOMP. A's PUBACK, which frees
/// the cache, is read then, and the refusals of the open answers end:
/// both need places of the box. At that moment all three reservations are
/// at their limits, and nothing else is held. Only the wire capacity is
/// released: every CONNACK, the Will's decision, every PUBCOMP, every
/// PINGRESP and the three deliveries of `b` follow, each subscriber
/// acknowledging what it receives.
fn the_three_reservations_at_their_limits_release_with_the_wire(mode: Mode) {
    with_mode(mode, |runtime| {
        let (a, mut a_client) = subscriber(runtime, b"combined-a", 8, SessionExpiry::Never, b'a');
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
        // The page limit: A's delivery holds the cache, the pages of `b`
        // are parked with every permit, a subscriber waits.
        runtime
            .packet(
                publisher,
                0x32,
                vec![0, 1, b'a', 0, 1, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, b'a'],
            )
            .unwrap();
        let mut publisher_frames = Vec::new();
        let (kind, body) = served_frame(runtime, &mut a_client);
        assert_eq!(kind & 0xf6, 0x32, "{mode:?}: A's QoS 1 PUBLISH");
        let a_packet_id = body[3..5].to_vec();
        runtime
            .packet(
                publisher,
                0x32,
                vec![0, 1, b'b', 0, 2, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, b'9'],
            )
            .unwrap();
        let parked = rounds_until(runtime, Duration::from_secs(5), |r| {
            publisher_frames.extend(received(&mut publisher_client));
            r.parked_pages.len() == READS && !r.page_waiters.is_empty()
        });
        assert!(
            parked,
            "{mode:?}: the pages of `b` were not parked: {} parked, {} waiting; {}",
            runtime.parked_pages.len(),
            runtime.page_waiters.len(),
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
        // The Will of a lost connection, its page held back.
        let (page, _will_client) = held_will_page(runtime);
        runtime.held_results.push(page);
        let renewed = runtime.owner.renew_box(
            &mut runtime._authority,
            NonZeroUsize::new(16).unwrap(),
            NonZeroU32::new(65_536).unwrap(),
        );
        assert!(renewed.is_ok(), "{mode:?}: {renewed:?}");
        // The Persist limit: sixteen opens, their answers refused.
        runtime.force_result_slots = Some(refused_result);
        REFUSED.with(|r| r.set(true));
        let mut clients = Vec::new();
        for index in 0..OPENS {
            let (generation, client) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                ..connect_packet(format!("combined-open-{index}").as_bytes())
            };
            runtime.connect(generation, connect).unwrap();
            clients.push(client);
        }
        let retained = rounds_until(runtime, Duration::from_secs(5), |r| {
            r.control_answers() >= OPENS
        });
        assert!(
            retained,
            "{mode:?}: the open answers were not retained: {:?}; {}",
            occupancy(runtime),
            runtime.rest_report()
        );
        // The Will's page is taken up behind them.
        let index = runtime
            .held_results
            .iter()
            .position(|input| matches!(input, Input::WillPage { .. }))
            .expect("the page the test holds");
        let page = runtime.held_results.remove(index);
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
        // A's PUBACK, and the end of the refusals: both need places.
        runtime.packet(a, 0x40, a_packet_id).unwrap();
        REFUSED.with(|r| r.set(false));
        runtime.force_result_slots = None;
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
            runtime.held_results.len(),
            runtime.hold_delivery_started,
            runtime.hold_inbound_released,
            runtime.hold_receipts_collected,
            runtime.hold_will_page,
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
                pages: share,
                page_waiters: at_release.page_waiters,
                business_free: 0,
                boxed: 16,
            },
            "{}",
            report(runtime)
        );
        assert!(
            at_release.page_waiters > 0,
            "{mode:?}: no session waits for a page permit: {}",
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
        let mut delivered = vec![0; readers.len()];
        let mut pingresps = 0;
        let done = rounds_until(runtime, PATIENCE, |r| {
            publisher_frames.extend(received(&mut publisher_client));
            business_frames.extend(received(&mut business_client));
            pingresps += received(&mut wire_client)
                .iter()
                .filter(|(kind, _)| *kind == 0xd0)
                .count();
            // Each subscriber acknowledges what it receives: its delivery
            // then leaves the payload cache to the next page.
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
fn direct_the_three_reservations_at_their_limits_release_with_the_wire() {
    the_three_reservations_at_their_limits_release_with_the_wire(Mode::Direct);
}

#[test]
fn threaded_the_three_reservations_at_their_limits_release_with_the_wire() {
    the_three_reservations_at_their_limits_release_with_the_wire(Mode::Threaded);
}
