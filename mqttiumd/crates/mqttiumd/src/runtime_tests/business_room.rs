//! The answers of business commands (publications, claims, finishes, their
//! resolutions) and of Will reads share the writer's reply storage
//! (`WRITER_INPUTS`) with the pages of stored work. A command whose answer
//! finds no room must not fence the effect box ahead of the answers whose
//! disposition returns that room.
//!
//! Each case runs on the direct store and on the threaded writer. The
//! reply storage left to business answers is lowered by raising the
//! in-flight limit, whose page share is reserved whole without delivery
//! shards (`page_quota`): the arithmetic of the 4 096-connection profile
//! (512 business answers beside 512 pages) at four answers.
use super::settled_wait::with_settling_store_exchanges;
use super::*;

/// The two writers a case runs on.
#[derive(Clone, Copy, Debug)]
pub(super) enum Mode {
    Direct,
    Threaded,
}

pub(super) fn with_mode(mode: Mode, test: impl FnOnce(&mut Runtime<'_>)) {
    with_exchanges(mode, 128, test);
}

/// `with_mode` whose owner has `max_exchanges` exchange slots.
pub(super) fn with_exchanges(mode: Mode, max_exchanges: u32, test: impl FnOnce(&mut Runtime<'_>)) {
    match mode {
        Mode::Direct => with_settling_store_exchanges(
            Limits::BOUNDED,
            crate::writer::StorageMode::Durable,
            max_exchanges,
            |runtime, _| test(runtime),
        ),
        Mode::Threaded => with_runtime(max_exchanges, |runtime, _| test(runtime)),
    }
}

/// One served round of the coordinator, its deadlines due at `now`.
pub(super) fn round(runtime: &mut Runtime<'_>, now: Instant) {
    runtime.writer_results().unwrap();
    runtime.connections().unwrap();
    runtime.due_deadlines_at(now).unwrap();
    runtime.drain_inputs().unwrap();
    runtime.dispatch().unwrap();
}

/// The business answers the writer's reply storage keeps room for in
/// these cases.
const ROOM: usize = 4;

/// The frames of `kind` (first byte) `client` reads within the patience,
/// the runtime served between reads, until `count` arrived.
fn frames_of(runtime: &mut Runtime<'_>, client: &mut TcpStream, kind: u8, count: usize) -> usize {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut seen = 0;
    while seen < count && Instant::now() < deadline {
        round(runtime, Instant::now());
        for (first, _) in super::page_admission::received(client) {
            seen += usize::from(first == kind);
        }
        thread::sleep(Duration::from_millis(1));
    }
    seen
}

/// Major B: the reply room of business answers fences its own
/// disposition. In an effect box of sixteen places, with room for four
/// business answers, a publisher's five QoS 1 publications are queued,
/// then sixteen PINGREQs of another connection, before any is served. The
/// four first publications take the room; the fifth one's `Persist` finds
/// none. Their answers come back behind the PINGREQs, whose PINGRESPs fill
/// the box. Each answer then needs a place for its PUBACK. Nothing else is
/// released: the five PUBACKs and the sixteen PINGRESPs must arrive.
fn a_business_answer_without_room_does_not_fence_its_release(mode: Mode) {
    with_mode(mode, |runtime| {
        let renewed = runtime.owner.renew_box(
            &mut runtime._authority,
            NonZeroUsize::new(16).unwrap(),
            NonZeroU32::new(65_536).unwrap(),
        );
        assert!(renewed.is_ok(), "{mode:?}: {renewed:?}");
        runtime.limits.in_flight = WRITER_INPUTS - ROOM;
        assert_eq!(page_quota(runtime.limits.in_flight), WRITER_INPUTS - ROOM);
        let (publisher, mut publisher_client) = connected(runtime, b"room-publisher");
        let (pinger, mut pinger_client) = connected(runtime, b"room-pinger");
        for id in 1..=ROOM as u8 + 1 {
            runtime
                .packet(publisher, 0x32, vec![0, 1, b'r', 0, id, 0, b'v'])
                .unwrap();
        }
        for _ in 0..16 {
            runtime.packet(pinger, 0xc0, Vec::new()).unwrap();
        }
        let pubacks = frames_of(runtime, &mut publisher_client, 0x40, ROOM + 1);
        let pingresps = frames_of(runtime, &mut pinger_client, 0xd0, 16);
        let report = format!(
            "{mode:?}: {pubacks} PUBACKs, {pingresps} PINGRESPs; {} effects in the box, {} in flight, {} deferred; {}",
            runtime.owner.outbox().len(),
            runtime.inflight.len(),
            runtime.deferred_inputs.len(),
            runtime.rest_report()
        );
        assert_eq!(pubacks, ROOM + 1, "{report}");
        assert_eq!(pingresps, 16, "{report}");
    });
}

#[test]
fn direct_a_business_answer_without_room_does_not_fence_its_release() {
    a_business_answer_without_room_does_not_fence_its_release(Mode::Direct);
}

#[test]
fn threaded_a_business_answer_without_room_does_not_fence_its_release() {
    a_business_answer_without_room_does_not_fence_its_release(Mode::Threaded);
}

/// A client connected with no Keep Alive: a long case does not close it.
fn connected_without_keep_alive(
    runtime: &mut Runtime<'_>,
    client_id: &[u8],
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..connect_packet(client_id)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    (generation, client)
}

/// The deliveries one subscriber held awaiting PUBACK in the shipped
/// 16-connection profile when its binding table had 128 places.
const HELD: usize = 128;

/// The packet identifier of a QoS 1 or 2 PUBLISH frame (MQTT 5) and its
/// last payload byte.
fn publish_id(body: &[u8]) -> (u16, Option<u8>) {
    let topic = usize::from(u16::from_be_bytes([body[0], body[1]]));
    (
        u16::from_be_bytes([body[2 + topic], body[3 + topic]]),
        body.last().copied(),
    )
}

/// Major C: the outgoing binding limit fences the acknowledgement that
/// would free a binding. In the 16-connection profile, in an effect box of
/// sixteen places, a subscriber with a Receive Maximum of 256 holds
/// `HELD` QoS 1 deliveries awaiting PUBACK, then a publication past them
/// is queued for it. Another connection's PINGRESPs fill the box until one
/// of its PINGREQs waits. The subscriber acknowledges its first delivery:
/// that PUBACK's finish needs a place in the box. Nothing else is
/// released: the last publication and every PINGRESP must arrive.
fn a_delivery_past_the_bindings_does_not_fence_the_acknowledgement_that_frees_one(mode: Mode) {
    // Exchange slots beyond the held deliveries: the core claims the
    // publication past them.
    with_exchanges(mode, 512, |runtime| {
        let (subscriber, mut subscriber_client) = super::page_admission::subscriber(
            runtime,
            b"bound-subscriber",
            256,
            SessionExpiry::Never,
            b'c',
        );
        let (publisher, mut publisher_client) =
            connected_without_keep_alive(runtime, b"bound-publisher");
        let (pinger, mut pinger_client) = connected_without_keep_alive(runtime, b"bound-pinger");
        for n in 1..=HELD as u16 {
            let [high, low] = n.to_be_bytes();
            runtime
                .packet(publisher, 0x32, vec![0, 1, b'c', high, low, 0, 1])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut publisher_client).0, 0x40);
        }
        let mut first = None;
        let mut delivered = 0;
        let deadline = Instant::now() + Duration::from_secs(5);
        while delivered < HELD && Instant::now() < deadline {
            round(runtime, Instant::now());
            for (kind, body) in super::page_admission::received(&mut subscriber_client) {
                if kind & 0xf6 == 0x32 {
                    delivered += 1;
                    first.get_or_insert(publish_id(&body).0);
                }
            }
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(delivered, HELD, "{mode:?}: the held deliveries");
        let renewed = runtime.owner.renew_box(
            &mut runtime._authority,
            NonZeroUsize::new(16).unwrap(),
            NonZeroU32::new(65_536).unwrap(),
        );
        assert!(renewed.is_ok(), "{mode:?}: {renewed:?}");
        // The publication past the held deliveries, its PUBACK not awaited.
        let [high, low] = (HELD as u16 + 1).to_be_bytes();
        runtime
            .packet(publisher, 0x32, vec![0, 1, b'c', high, low, 0, 2])
            .unwrap();
        // Its claim commits and its PUBLISH waits in the box, or is bound.
        let deadline = Instant::now() + Duration::from_secs(5);
        while !runtime
            .owner
            .outbox()
            .pending()
            .any(|effect| matches!(effect.effect(), Effect::EmitPublish { .. }))
            && runtime.outgoing_bindings.len() <= HELD
            && Instant::now() < deadline
        {
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        let mut pings = 0;
        while runtime.deferred_inputs.is_empty() && pings < 64 {
            runtime.packet(pinger, 0xc0, Vec::new()).unwrap();
            round(runtime, Instant::now());
            pings += 1;
        }
        let filled = !runtime.deferred_inputs.is_empty();
        let bindings = runtime.outgoing_bindings.len();
        let [high, low] = first.expect("a first delivery").to_be_bytes();
        runtime.packet(subscriber, 0x40, vec![high, low]).unwrap();
        let mut last = 0;
        let mut pingresps = 0;
        let deadline = Instant::now() + Duration::from_secs(5);
        while (last == 0 || pingresps < pings) && Instant::now() < deadline {
            round(runtime, Instant::now());
            for (kind, body) in super::page_admission::received(&mut subscriber_client) {
                if kind & 0xf6 == 0x32 && publish_id(&body).1 == Some(2) {
                    last += 1;
                }
            }
            for (kind, _) in super::page_admission::received(&mut pinger_client) {
                pingresps += usize::from(kind == 0xd0);
            }
            thread::sleep(Duration::from_millis(1));
        }
        let report = format!(
            "{mode:?}: last publication {last}, {pingresps} of {pings} PINGRESPs (box filled: {filled}); {bindings} bindings at the PUBACK, {} now, bound {}; {} effects in the box, {} deferred; {}",
            runtime.outgoing_bindings.len(),
            runtime.limits.outgoing_bindings,
            runtime.owner.outbox().len(),
            runtime.deferred_inputs.len(),
            runtime.rest_report()
        );
        assert_eq!(last, 1, "{report}");
        assert_eq!(pingresps, pings, "{report}");
    });
}

#[test]
fn direct_a_delivery_past_the_bindings_does_not_fence_the_acknowledgement_that_frees_one() {
    a_delivery_past_the_bindings_does_not_fence_the_acknowledgement_that_frees_one(Mode::Direct);
}

#[test]
fn threaded_a_delivery_past_the_bindings_does_not_fence_the_acknowledgement_that_frees_one() {
    a_delivery_past_the_bindings_does_not_fence_the_acknowledgement_that_frees_one(Mode::Threaded);
}
