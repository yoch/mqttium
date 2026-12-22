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
    frames_within(runtime, client, kind, count, Duration::from_secs(5))
}

/// `frames_of` within `budget`: for frames that must all arrive, the
/// budget is a watchdog only.
fn frames_within(
    runtime: &mut Runtime<'_>,
    client: &mut TcpStream,
    kind: u8,
    count: usize,
    budget: Duration,
) -> usize {
    let deadline = Instant::now() + budget;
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
        runtime.set_in_flight_limit(WRITER_INPUTS - ROOM);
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

/// The frames `client` reads within the patience, the runtime served
/// between reads, until `done` holds for the frames read so far.
fn frames_until(
    runtime: &mut Runtime<'_>,
    client: &mut TcpStream,
    frames: &mut Vec<(u8, Vec<u8>)>,
    done: impl Fn(&[(u8, Vec<u8>)]) -> bool,
) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done(frames) {
        if Instant::now() >= deadline {
            return false;
        }
        round(runtime, Instant::now());
        frames.extend(super::page_admission::received(client));
        thread::sleep(Duration::from_millis(1));
    }
    true
}

/// The QoS 1 PUBLISH frames among `frames`: their packet identifiers and
/// last payload bytes.
fn publications_of(frames: &[(u8, Vec<u8>)]) -> Vec<(u16, Option<u8>)> {
    frames
        .iter()
        .filter(|(kind, _)| kind & 0xf6 == 0x32)
        .map(|(_, body)| publish_id(body))
        .collect()
}

/// The binding table is never what refuses a delivery: it holds a binding
/// per delivery row of the owner. With three connections, each
/// subscribed with a Receive Maximum of 256, one of them publishing 256
/// QoS 1 messages, every connection holds 256 deliveries awaiting PUBACK:
/// every delivery was emitted and bound. A 257th
/// publication waits in the core for a window, not at the table. One
/// subscriber leaves and comes back: its generation's bindings retire with
/// its connection, the new generation rebinds the 256 it is sent again.
/// Its PUBACK of one then lets the 257th through.
#[test]
fn the_binding_table_holds_every_connections_window() {
    use mqttiumd_core::owner::MAX_OUTGOING_WINDOW;
    let window = usize::from(MAX_OUTGOING_WINDOW);
    with_settling_store_exchanges(
        Limits::new(3),
        crate::writer::StorageMode::Durable,
        4 * MAX_OUTGOING_WINDOW as u32,
        |runtime, _| {
            assert_eq!(runtime.limits.outgoing_bindings, OWNER_DELIVERY_ROWS);
            let mut clients = Vec::new();
            for name in [&b"window-a"[..], b"window-b", b"window-publisher"] {
                clients.push(super::page_admission::subscriber(
                    runtime,
                    name,
                    MAX_OUTGOING_WINDOW,
                    SessionExpiry::Never,
                    b'w',
                ));
            }
            let publisher = clients[2].0;
            let mut frames: Vec<Vec<(u8, Vec<u8>)>> = vec![Vec::new(); 3];
            for n in 1..=window as u16 {
                let [high, low] = n.to_be_bytes();
                runtime
                    .packet(publisher, 0x32, vec![0, 1, b'w', high, low, 0, 1])
                    .unwrap();
                let acked = frames_until(runtime, &mut clients[2].1, &mut frames[2], |f| {
                    f.iter().filter(|(kind, _)| *kind == 0x40).count() == usize::from(n)
                });
                assert!(acked, "PUBACK {n}");
            }
            for (index, (_, client)) in clients.iter_mut().enumerate() {
                let all = frames_until(runtime, client, &mut frames[index], |f| {
                    publications_of(f).len() == window
                });
                assert!(
                    all,
                    "connection {index}: {} deliveries",
                    publications_of(&frames[index]).len()
                );
            }
            assert_eq!(runtime.outgoing_bindings.len(), 3 * window);
            // A publication past every window waits in the core.
            let [high, low] = (window as u16 + 1).to_be_bytes();
            runtime
                .packet(publisher, 0x32, vec![0, 1, b'w', high, low, 0, 2])
                .unwrap();
            for _ in 0..16 {
                round(runtime, Instant::now());
            }
            assert!(
                runtime.owner.outbox().is_empty(),
                "{}",
                runtime.rest_report()
            );
            assert_eq!(runtime.outgoing_bindings.len(), 3 * window);
            // B leaves; its bindings retire with its connection.
            let (old_b, client_b) = clients.remove(1);
            runtime.close(old_b, "test_close").unwrap();
            drop(client_b);
            for _ in 0..16 {
                round(runtime, Instant::now());
            }
            assert!(
                runtime
                    .outgoing_bindings
                    .keys()
                    .all(|(connection, _)| connection.generation != old_b),
                "the closed generation's bindings retired"
            );
            assert_eq!(runtime.outgoing_bindings.len(), 2 * window);
            // B comes back: its 256 deliveries are sent again and bound to
            // its new generation, within the bound.
            let (new_b, mut client_b) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                receive_maximum: MAX_OUTGOING_WINDOW,
                ..connect_packet(b"window-b")
            };
            runtime.connect(new_b, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client_b).0, 0x20);
            let mut again = Vec::new();
            let resent = frames_until(runtime, &mut client_b, &mut again, |f| {
                publications_of(f).len() >= window
            });
            assert!(resent, "{} sent again", publications_of(&again).len());
            assert_eq!(runtime.outgoing_bindings.len(), 3 * window);
            assert_eq!(
                runtime
                    .outgoing_bindings
                    .keys()
                    .filter(|(connection, _)| connection.generation == new_b)
                    .count(),
                window
            );
            // A's PUBACK of its first delivery lets the 257th through to A.
            let (a, client_a) = &mut clients[0];
            let [high, low] = publications_of(&frames[0])[0].0.to_be_bytes();
            runtime.packet(*a, 0x40, vec![high, low]).unwrap();
            let mut last = Vec::new();
            let through = frames_until(runtime, client_a, &mut last, |f| {
                publications_of(f)
                    .iter()
                    .any(|(_, payload)| *payload == Some(2))
            });
            assert!(through, "{}", runtime.rest_report());
            assert!(runtime.outgoing_bindings.len() <= runtime.limits.outgoing_bindings);
        },
    );
}

/// The in-flight limit of business requests is released by the writer
/// alone (`Runtime::check_reservations`, the classification of the
/// sink's refusals). The writer is held on the business requests it reads
/// (`hold-ordinary`) and the in-flight limit is one: a publisher's first
/// QoS 1 publication is in flight, the second one's `Persist` waits at the
/// head of the box, and another connection's PINGRESPs fill the box
/// behind it. The coordinator is served until nothing moves; then only the
/// writer is released: both PUBACKs and every PINGRESP must arrive.
#[cfg(feature = "test-hooks")]
#[test]
fn the_writer_alone_releases_the_in_flight_limit() {
    let directory = Directory::new();
    let controls = directory.0.join("controls");
    std::fs::create_dir(&controls).unwrap();
    let hooks = Hooks {
        directory: Some(controls.clone()),
        pause: vec![],
    };
    let clock = Arc::new(crate::session_time::SystemClock::new().unwrap());
    with_runtime_clock_hooks(128, clock, hooks, |runtime, _| {
        let renewed = runtime.owner.renew_box(
            &mut runtime._authority,
            NonZeroUsize::new(16).unwrap(),
            NonZeroU32::new(65_536).unwrap(),
        );
        assert!(renewed.is_ok(), "{renewed:?}");
        let (publisher, mut publisher_client) =
            connected_without_keep_alive(runtime, b"held-publisher");
        let (pinger, mut pinger_client) = connected_without_keep_alive(runtime, b"held-pinger");
        std::fs::write(controls.join("hold-ordinary"), b"").unwrap();
        runtime.set_in_flight_limit(1);
        for id in 1..=2u8 {
            runtime
                .packet(publisher, 0x32, vec![0, 1, b'h', 0, id, 0, b'v'])
                .unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while !(controls.join("held-ordinary").exists()
            && runtime
                .owner
                .outbox()
                .pending()
                .any(|effect| matches!(effect.effect(), Effect::Persist { .. })))
            && Instant::now() < deadline
        {
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(runtime.inflight.len(), 1, "{}", runtime.rest_report());
        let mut pings = 0;
        while runtime.deferred_inputs.is_empty() && pings < 64 {
            runtime.packet(pinger, 0xc0, Vec::new()).unwrap();
            round(runtime, Instant::now());
            pings += 1;
        }
        assert!(!runtime.deferred_inputs.is_empty(), "the box is not full");
        // Quiescence: nothing moves while the writer is held.
        for _ in 0..16 {
            round(runtime, Instant::now());
        }
        assert!(super::page_admission::received(&mut publisher_client).is_empty());
        assert!(super::page_admission::received(&mut pinger_client).is_empty());
        // Only the writer is released.
        std::fs::remove_file(controls.join("hold-ordinary")).unwrap();
        let pubacks = frames_of(runtime, &mut publisher_client, 0x40, 2);
        let pingresps = frames_of(runtime, &mut pinger_client, 0xd0, pings);
        assert_eq!(
            (pubacks, pingresps),
            (2, pings),
            "{}",
            runtime.rest_report()
        );
    });
}

/// A PUBREL refused for reply room waits for that room and is served on
/// its own connection. In the four-place profile above, a second client
/// holds a QoS 2 exchange at PUBREC. The publisher's four QoS 1
/// publications take the four places, then the PUBREL is queued behind
/// them, before any is served: its `ReleaseInbound` finds no room for its
/// answer. Only the store's answers release that room: the four PUBACKs
/// and the PUBCOMP must arrive, the PUBCOMP on the connection that sent
/// the PUBREL.
fn a_pubrel_without_reply_room_waits_on_its_connection(mode: Mode) {
    with_mode(mode, |runtime| {
        let renewed = runtime.owner.renew_box(
            &mut runtime._authority,
            NonZeroUsize::new(16).unwrap(),
            NonZeroU32::new(65_536).unwrap(),
        );
        assert!(renewed.is_ok(), "{mode:?}: {renewed:?}");
        runtime.set_in_flight_limit(WRITER_INPUTS - ROOM);
        let (publisher, mut publisher_client) = connected(runtime, b"room-publisher");
        let (releaser, mut releaser_client) = connected(runtime, b"room-releaser");
        // The releaser's exchange reaches PUBREC.
        runtime
            .packet(releaser, 0x34, vec![0, 1, b'q', 0, 9, 0, b'v'])
            .unwrap();
        assert_eq!(frames_of(runtime, &mut releaser_client, 0x50, 1), 1);
        for id in 1..=ROOM as u8 {
            runtime
                .packet(publisher, 0x32, vec![0, 1, b'r', 0, id, 0, b'v'])
                .unwrap();
        }
        runtime.packet(releaser, 0x62, vec![0, 9]).unwrap();
        let pubacks = frames_of(runtime, &mut publisher_client, 0x40, ROOM);
        let pubcomps = frames_of(runtime, &mut releaser_client, 0x70, 1);
        let report = format!(
            "{mode:?}: {pubacks} PUBACKs, {pubcomps} PUBCOMPs, releaser a peer: {}; {} effects in the box, {} in flight, {} deferred; {}",
            runtime.peers.contains_key(&releaser),
            runtime.owner.outbox().len(),
            runtime.inflight.len(),
            runtime.deferred_inputs.len(),
            runtime.rest_report()
        );
        assert_eq!(pubacks, ROOM, "{report}");
        assert_eq!(pubcomps, 1, "{report}");
        assert!(runtime.peers.contains_key(&releaser), "{report}");
    });
}

#[test]
fn direct_a_pubrel_without_reply_room_waits_on_its_connection() {
    a_pubrel_without_reply_room_waits_on_its_connection(Mode::Direct);
}

#[test]
fn threaded_a_pubrel_without_reply_room_waits_on_its_connection() {
    a_pubrel_without_reply_room_waits_on_its_connection(Mode::Threaded);
}

/// The QoS 2 PUBLISH frames among `frames`: their packet identifiers and
/// last payload bytes.
fn qos2_publications_of(frames: &[(u8, Vec<u8>)]) -> Vec<(u16, Option<u8>)> {
    frames
        .iter()
        .filter(|(kind, _)| kind & 0xf6 == 0x34)
        .map(|(_, body)| publish_id(body))
        .collect()
}

/// The PUBREL frames among `frames`: their packet identifiers.
fn pubrels_of(frames: &[(u8, Vec<u8>)]) -> Vec<u16> {
    frames
        .iter()
        .filter(|(kind, _)| *kind == 0x62)
        .map(|(_, body)| u16::from_be_bytes([body[0], body[1]]))
        .collect()
}

/// Major C after a session resume: the PUBRELs sent again take no place of
/// the new connection's PUBLISH window. With one configured connection, a
/// persistent subscriber with a Receive Maximum of 256 publishes 256 QoS 2
/// messages to itself, answers each delivery with PUBREC and withholds
/// every PUBCOMP: 256 deliveries await PUBCOMP. It leaves and resumes; the
/// broker sends the 256 PUBRELs again, then a fresh publication must reach
/// it as well, its PUBCOMPs still withheld: 257 bindings of one generation.
fn a_resumed_session_awaiting_pubcomps_still_receives_a_fresh_publication(
    runtime: &mut Runtime<'_>,
) {
    use mqttiumd_core::owner::MAX_OUTGOING_WINDOW;
    let window = usize::from(MAX_OUTGOING_WINDOW);
    {
        {
            let subscribe = |runtime: &mut Runtime<'_>, generation, client: &mut TcpStream| {
                runtime
                    .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b'z', 2])
                    .unwrap();
                assert_eq!(served_frame(runtime, client).0, 0x90);
            };
            let resume = |runtime: &mut Runtime<'_>| {
                let (generation, mut client) = peer(runtime);
                let connect = codec::Connect {
                    keep_alive: 0,
                    receive_maximum: MAX_OUTGOING_WINDOW,
                    expiry: SessionExpiry::Never,
                    ..connect_packet(b"resumed-subscriber")
                };
                runtime.connect(generation, connect).unwrap();
                until(runtime, |r| r.session_requests.is_empty());
                assert_eq!(read_frame(&mut client).0, 0x20);
                (generation, client)
            };
            let (subscriber, mut client) = resume(runtime);
            subscribe(runtime, subscriber, &mut client);
            // One QoS 2 exchange `n` of the subscriber as a publisher, its
            // deliveries answered with PUBREC as they arrive.
            let mut frames = Vec::new();
            let mut answered = 0;
            let publish = |runtime: &mut Runtime<'_>,
                           generation,
                           client: &mut TcpStream,
                           frames: &mut Vec<(u8, Vec<u8>)>,
                           n: u16,
                           last: u8| {
                let [high, low] = n.to_be_bytes();
                runtime
                    .packet(generation, 0x34, vec![0, 1, b'z', high, low, 0, last])
                    .unwrap();
                let recs = |f: &[(u8, Vec<u8>)]| {
                    f.iter()
                        .filter(|(kind, body)| *kind == 0x50 && body[..2] == [high, low])
                        .count()
                };
                let before = recs(frames);
                assert!(
                    frames_until(runtime, client, frames, |f| recs(f) > before),
                    "PUBREC {n}"
                );
                runtime.packet(generation, 0x62, vec![high, low]).unwrap();
                let comps = |f: &[(u8, Vec<u8>)]| {
                    f.iter()
                        .filter(|(kind, body)| *kind == 0x70 && body[..2] == [high, low])
                        .count()
                };
                let before = comps(frames);
                assert!(
                    frames_until(runtime, client, frames, |f| comps(f) > before),
                    "PUBCOMP {n}"
                );
            };
            // The PUBRECs go through the socket, as with delivery shards
            // they must: the shard holds the bindings they resolve.
            let answer =
                |client: &mut TcpStream, frames: &[(u8, Vec<u8>)], answered: &mut usize| {
                    let deliveries = qos2_publications_of(frames);
                    for (id, _) in &deliveries[*answered..] {
                        let [high, low] = id.to_be_bytes();
                        client.write_all(&[0x50, 2, high, low]).unwrap();
                    }
                    *answered = deliveries.len();
                };
            for n in 1..=window as u16 {
                publish(runtime, subscriber, &mut client, &mut frames, n, 1);
                answer(&mut client, &frames, &mut answered);
            }
            let deadline = Instant::now() + Duration::from_secs(10);
            while answered < window && Instant::now() < deadline {
                round(runtime, Instant::now());
                frames.extend(super::page_admission::received(&mut client));
                answer(&mut client, &frames, &mut answered);
                thread::sleep(Duration::from_millis(1));
            }
            assert!(
                frames_until(runtime, &mut client, &mut frames, |f| {
                    pubrels_of(f).len() >= window
                }),
                "{} deliveries, {} PUBRELs; {}",
                qos2_publications_of(&frames).len(),
                pubrels_of(&frames).len(),
                runtime.rest_report()
            );
            // It leaves, its PUBCOMPs withheld, and resumes.
            runtime.close(subscriber, "test_close").unwrap();
            drop(client);
            for _ in 0..16 {
                round(runtime, Instant::now());
            }
            let (resumed, mut client) = resume(runtime);
            let mut again = Vec::new();
            assert!(
                frames_until(runtime, &mut client, &mut again, |f| {
                    pubrels_of(f).len() >= window
                }),
                "{} PUBRELs sent again; {}",
                pubrels_of(&again).len(),
                runtime.rest_report()
            );
            // A fresh publication, every PUBCOMP still withheld.
            publish(
                runtime,
                resumed,
                &mut client,
                &mut again,
                window as u16 + 1,
                2,
            );
            let fresh = frames_until(runtime, &mut client, &mut again, |f| {
                qos2_publications_of(f)
                    .iter()
                    .any(|(_, payload)| *payload == Some(2))
            });
            assert!(
                fresh,
                "{} bindings, bound {}; {} effects in the box; {}",
                runtime.outgoing_bindings.len(),
                runtime.limits.outgoing_bindings,
                runtime.owner.outbox().len(),
                runtime.rest_report()
            );
        }
    }
}

#[test]
fn direct_a_resumed_session_awaiting_pubcomps_still_receives_a_fresh_publication() {
    with_settling_store_exchanges(
        Limits::new(1),
        crate::writer::StorageMode::Durable,
        4 * u32::from(mqttiumd_core::owner::MAX_OUTGOING_WINDOW),
        |runtime, _| {
            a_resumed_session_awaiting_pubcomps_still_receives_a_fresh_publication(runtime)
        },
    );
}

/// The same with one delivery shard: the resumed session reattaches to
/// the shard, which sends the PUBRELs again and binds them in its own
/// table.
#[test]
fn sharded_a_resumed_session_awaiting_pubcomps_still_receives_a_fresh_publication() {
    with_runtime_layout(
        4 * u32::from(mqttiumd_core::owner::MAX_OUTGOING_WINDOW),
        TestWriter::Sharded(NonZeroUsize::new(1).unwrap()),
        Hooks::default(),
        |runtime, _| {
            a_resumed_session_awaiting_pubcomps_still_receives_a_fresh_publication(runtime)
        },
    );
}

/// The binding table at its bound (`OWNER_DELIVERY_ROWS`), filled with the
/// bindings of 256 connections, each at its window: a segmented table of one
/// optional entry per slot. What it costs when every delivery row of the
/// owner is bound, resize transients excluded (the old and the new slots of
/// a segment live together while it grows).
#[test]
fn the_binding_table_at_its_bound() {
    let window = usize::from(mqttiumd_core::owner::MAX_OUTGOING_WINDOW);
    let mut table = SegmentedMap::with_limit(OWNER_DELIVERY_ROWS);
    for row in 0..OWNER_DELIVERY_ROWS {
        let peer = (row / window) as u64 + 1;
        let connection = ConnectionKey {
            session: SessionId::new(peer),
            generation: ConnectionGeneration::new(peer),
        };
        let packet = OutboundPacketId::new((row % window) as u16 + 1).unwrap();
        assert!(table.insert((connection, packet), ()).is_none());
    }
    assert_eq!(table.len(), OWNER_DELIVERY_ROWS);
    let slot = std::mem::size_of::<Option<((ConnectionKey, OutboundPacketId), PubackTarget)>>();
    let slots = table.slots();
    let bytes = slot * slots;
    println!(
        "binding table: {OWNER_DELIVERY_ROWS} bindings, {slots} slots of {slot} bytes, {bytes} bytes"
    );
    assert_eq!(OWNER_DELIVERY_ROWS, 65_536);
    assert!(bytes <= 16 << 20, "{bytes} bytes");
}

/// A CONNACK at the head of the box with no ordinary place left: its work
/// notification waits with the others for a place (`pending_work`), and the
/// CONNACK does not wait for the lane, whose packets may wait for the box
/// it holds. A persistent subscriber left with one stored publication
/// connects again; each pass of steps and dispatch finds the ordinary lane
/// without a place (the transports are read with it); the socket is
/// writable and no answer of the store is outstanding: the CONNACK must
/// arrive while its session waits in `pending_work`, and once places
/// return the notification is served: the stored publication arrives.
/// Every wait is for a frame that must come; its bound is a watchdog.
fn a_connack_takes_no_ordinary_place(mode: Mode) {
    with_mode(mode, |runtime| {
        let (left, _) =
            super::page_admission::subscriber(runtime, b"placeless", 8, SessionExpiry::Never, b'p');
        let session = runtime.sessions[b"placeless".as_slice()].id;
        runtime.packet(left, 0xe0, Vec::new()).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers.contains_key(&left) && Instant::now() < deadline {
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !runtime.peers.contains_key(&left),
            "{mode:?}: the subscriber left"
        );
        let (publisher, mut publisher_client) = connected_without_keep_alive(runtime, b"storing");
        runtime
            .packet(publisher, 0x32, vec![0, 1, b'p', 0, 1, 0, b'v'])
            .unwrap();
        assert_eq!(
            frames_within(runtime, &mut publisher_client, 0x40, 1, PATIENCE),
            1
        );
        let (generation, mut client) = peer(runtime);
        let connect = codec::Connect {
            keep_alive: 0,
            ..connect_packet(b"placeless")
        };
        runtime.connect(generation, connect).unwrap();
        let places = runtime.limits.ordinary_inputs;
        let mut frames = Vec::new();
        let deadline = Instant::now() + PATIENCE;
        while !frames.iter().any(|(kind, _)| *kind == 0x20) && Instant::now() < deadline {
            runtime.writer_results().unwrap();
            runtime.connections().unwrap();
            runtime.due_deadlines_at(Instant::now()).unwrap();
            runtime.limits.ordinary_inputs = 0;
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            runtime.limits.ordinary_inputs = places;
            frames.extend(super::page_admission::received(&mut client));
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            frames.iter().any(|(kind, _)| *kind == 0x20),
            "{mode:?}: {} effects in the box; {}",
            runtime.owner.outbox().len(),
            runtime.rest_report()
        );
        // The notification waits for a place, with the others.
        assert!(
            runtime.pending_work_set.contains(&session) && runtime.pending_work.contains(&session),
            "{mode:?}: the CONNACK's notification is not waiting; {}",
            runtime.rest_report()
        );
        // Places return: the notification is served, and the stored
        // publication is read and delivered.
        let mut delivered = super::page_admission::publications(&frames, b'v');
        let deadline = Instant::now() + PATIENCE;
        while delivered == 0 && Instant::now() < deadline {
            round(runtime, Instant::now());
            delivered += super::page_admission::publications(
                &super::page_admission::received(&mut client),
                b'v',
            );
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(delivered, 1, "{mode:?}: {}", runtime.rest_report());
        assert!(runtime.pending_work.is_empty(), "{}", runtime.rest_report());
    });
}

#[test]
fn direct_a_connack_takes_no_ordinary_place() {
    a_connack_takes_no_ordinary_place(Mode::Direct);
}

#[test]
fn threaded_a_connack_takes_no_ordinary_place() {
    a_connack_takes_no_ordinary_place(Mode::Threaded);
}

/// A `Continue` at the head of the box with no ordinary place left: it
/// keeps a place of its own. A QoS 0 publication is queued for a
/// subscriber, then the ordinary lane is given no place at all; its step
/// asks for the continuation that serves the subscriber. The socket is
/// writable and no answer of the store is outstanding: the delivery must
/// arrive.
fn a_continuation_takes_no_ordinary_place(mode: Mode) {
    with_mode(mode, |runtime| {
        let (_, mut subscriber) =
            super::page_admission::subscriber(runtime, b"continued", 8, SessionExpiry::Never, b'k');
        let (publisher, _publisher_client) = connected_without_keep_alive(runtime, b"continuing");
        runtime
            .packet(publisher, 0x30, vec![0, 1, b'k', 0, b'v'])
            .unwrap();
        runtime.limits.ordinary_inputs = 0;
        let delivered = frames_of(runtime, &mut subscriber, 0x30, 1);
        assert_eq!(
            delivered,
            1,
            "{mode:?}: {} effects in the box; {}",
            runtime.owner.outbox().len(),
            runtime.rest_report()
        );
    });
}

#[test]
fn direct_a_continuation_takes_no_ordinary_place() {
    a_continuation_takes_no_ordinary_place(Mode::Direct);
}

#[test]
fn threaded_a_continuation_takes_no_ordinary_place() {
    a_continuation_takes_no_ordinary_place(Mode::Threaded);
}

/// An answer a test holds back keeps its charge: four places, one taken
/// by a delivery's start answer the test holds (`hold_delivery_started`),
/// then four QoS 1 publications are offered: three places are left to
/// them while the answer is held. Every PUBACK arrives, the held answer
/// put back in its lane, and the dispatch check (`check_reservations`)
/// holds throughout.
fn a_held_answer_keeps_its_charge(mode: Mode) {
    with_mode(mode, |runtime| {
        let renewed = runtime.owner.renew_box(
            &mut runtime._authority,
            NonZeroUsize::new(16).unwrap(),
            NonZeroU32::new(65_536).unwrap(),
        );
        assert!(renewed.is_ok(), "{mode:?}: {renewed:?}");
        runtime.set_in_flight_limit(WRITER_INPUTS - ROOM);
        let (_, mut subscriber) = super::page_admission::subscriber(
            runtime,
            b"held-subscriber",
            8,
            SessionExpiry::Never,
            b'r',
        );
        let (publisher, mut publisher_client) = connected(runtime, b"held-publisher");
        // A publication that expires: its delivery's start is stored, and
        // the answer of that command is held back.
        runtime.hold_delivery_started = true;
        runtime
            .packet(
                publisher,
                0x32,
                vec![0, 1, b'r', 0, 1, 5, 0x02, 0, 0, 0, 60, b'v'],
            )
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while runtime.held_results.is_empty() && Instant::now() < deadline {
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            runtime.held_results.len(),
            1,
            "{mode:?}: no start answer held"
        );
        let first = frames_of(runtime, &mut publisher_client, 0x40, 1);
        for id in 2..=ROOM as u8 + 1 {
            runtime
                .packet(publisher, 0x32, vec![0, 1, b'x', 0, id, 0, b'v'])
                .unwrap();
        }
        let before = frames_of(runtime, &mut publisher_client, 0x40, ROOM);
        for held in std::mem::take(&mut runtime.held_results) {
            runtime.queue(held).unwrap();
        }
        let after = frames_of(runtime, &mut publisher_client, 0x40, ROOM - before);
        let delivered = frames_of(runtime, &mut subscriber, 0x32, 1);
        assert_eq!(
            (first, before + after, delivered),
            (1, ROOM, 1),
            "{mode:?}: {}",
            runtime.rest_report()
        );
    });
}

#[test]
fn direct_a_held_answer_keeps_its_charge() {
    a_held_answer_keeps_its_charge(Mode::Direct);
}

#[test]
fn threaded_a_held_answer_keeps_its_charge() {
    a_held_answer_keeps_its_charge(Mode::Threaded);
}

/// The reservation check runs where the steps submit their effects inline,
/// not only at the dispatch of the box: the runtime is made to announce
/// unbounded reply room (`FORCE_REPLY_ROOM`), a deliberate undercharge,
/// and five QoS 1 publications are queued for the four places before any
/// is served. The fifth `Persist` is offered inline beyond the quota, and
/// the check at that submission reports it. Without the `test-hooks`
/// feature only: with it, the steps never dispatch inline.
#[cfg(not(feature = "test-hooks"))]
#[test]
#[should_panic(expected = "inline dispatch: Reply")]
fn an_undercharged_inline_effect_trips_the_check_at_its_submission() {
    with_mode(Mode::Direct, |runtime| {
        runtime.set_in_flight_limit(WRITER_INPUTS - ROOM);
        let (publisher, _client) = connected(runtime, b"undercharged");
        FORCE_REPLY_ROOM.with(|room| room.set(Some(usize::MAX)));
        for id in 1..=ROOM as u8 + 1 {
            runtime
                .packet(publisher, 0x32, vec![0, 1, b'u', 0, id, 0, b'v'])
                .unwrap();
        }
        round(runtime, Instant::now());
        FORCE_REPLY_ROOM.with(|room| room.set(None));
    });
}
