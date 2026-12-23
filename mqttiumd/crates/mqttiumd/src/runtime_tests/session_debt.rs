//! A committed delivery whose commit the runtime learns only from a
//! resolution reaches its subscriber, connected and silent, with no other
//! client packet: nothing periodic rescans a session (MQTT-4.5.0-1,
//! MQTT-3.3.1-6, MQTT-3.8.4-4). Each case runs without delivery shards and
//! with two.
#![cfg(feature = "test-hooks")]
use super::fenced_retained::{fence_pending_retained, step_retained};
use super::*;

/// A layout: its name, and the writer that builds it.
type Layout = (&'static str, fn() -> TestWriter);

/// The two layouts: the coordinator delivers, or two delivery shards do.
fn layouts() -> [Layout; 2] {
    [
        ("K=0", || {
            TestWriter::Single(Arc::new(crate::session_time::SystemClock::new().unwrap()))
        }),
        ("K=2", || TestWriter::Sharded(NonZeroUsize::new(2).unwrap())),
    ]
}

/// Runs `test` once per layout, each with a control directory of its own.
fn each_layout(test: impl Fn(&str, &mut Runtime<'_>, &Path, &Path) + Sync) {
    std::thread::scope(|cases| {
        for (name, writer) in layouts() {
            let test = &test;
            cases.spawn(move || {
                let controls = Directory::new();
                let hooks = Hooks {
                    directory: Some(controls.0.clone()),
                    pause: vec![],
                };
                with_runtime_layout(128, writer(), hooks, |runtime, directory| {
                    test(name, runtime, directory, &controls.0);
                });
            });
        }
    });
}

fn resolved(directory: &Path) -> bool {
    super::journal_file_text(directory.join("events.jsonl"))
        .lines()
        .any(|line| line.contains("\"store_resolved\""))
}

/// The frames `client` reads while whole turns run, until `done` holds of
/// them, the connection ends, or `within` has passed. Whole turns fire the
/// deadlines that resolve an unknown outcome; they queue no periodic work.
fn frames_turning(
    runtime: &mut Runtime<'_>,
    client: &mut TcpStream,
    within: Duration,
    done: impl Fn(&[(u8, Vec<u8>)]) -> bool,
) -> Vec<(u8, Vec<u8>)> {
    let deadline = Instant::now() + within;
    let mut read = Vec::new();
    let mut first = [0u8; 1];
    while !done(&read) && Instant::now() < deadline {
        runtime.turn_at(Instant::now()).unwrap();
        client
            .set_read_timeout(Some(Duration::from_millis(2)))
            .unwrap();
        match client.peek(&mut first) {
            Ok(0) => break,
            Ok(_) => {
                client.set_read_timeout(Some(PATIENCE)).unwrap();
                read.push(read_frame(client));
            }
            Err(_) => {}
        }
    }
    read
}

/// A client connected with no Keep Alive: its silence ends nothing.
fn silent(runtime: &mut Runtime<'_>, client_id: &[u8]) -> (ConnectionGeneration, TcpStream) {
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

/// A subscriber of `t` at QoS 1 whose initial scan is over, and a
/// publisher.
fn idle_subscriber(
    runtime: &mut Runtime<'_>,
    case: &str,
) -> (
    ConnectionGeneration,
    TcpStream,
    ConnectionGeneration,
    TcpStream,
) {
    let (subscriber, mut subscribed) = silent(runtime, b"debt-subscriber");
    let (publisher, publishing) = silent(runtime, b"debt-publisher");
    runtime
        .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
        .unwrap();
    assert_eq!(
        served_frame(runtime, &mut subscribed),
        (0x90, vec![0, 1, 0, 1]),
        "{case}"
    );
    let quiet = frames_turning(runtime, &mut subscribed, Duration::from_millis(300), |_| {
        false
    });
    assert!(quiet.is_empty(), "{case}: {quiet:x?}");
    (subscriber, subscribed, publisher, publishing)
}

/// A retained QoS 0 publication whose commit the runtime learns from the
/// resolution of an unknown answer is delivered to the subscriber that was
/// absent when it was published and came back, idle, before its command,
/// fenced, was issued again: the resolution names no target.
#[test]
fn a_retained_qos0_publication_committed_by_a_resolution_reaches_an_idle_subscriber() {
    each_layout(|case, runtime, directory, controls| {
        let (subscriber, _, publisher, _publishing) = idle_subscriber(runtime, case);
        runtime.packet(subscriber, 0xe0, Vec::new()).unwrap();
        until(runtime, |r| {
            !r.peers.contains_key(&subscriber)
                && r.owner.session_for_connection(subscriber).is_none()
        });
        step_retained(runtime, publisher, b"t", b"R");
        fence_pending_retained(runtime);
        let (_, mut subscribed) = silent(runtime, b"debt-subscriber");
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        std::fs::write(controls.join("drop-next-retainedqos0-result"), []).unwrap();
        let read = frames_turning(runtime, &mut subscribed, PATIENCE, |read| !read.is_empty());
        assert!(
            resolved(directory),
            "{case}: the outcome was never resolved"
        );
        assert_eq!(
            read.first()
                .map(|(kind, body)| (*kind & 0xf0, body.last().copied())),
            Some((0x30, Some(b'R'))),
            "{case}: the committed retained publication was not delivered: {read:x?}"
        );
    });
}

/// A SUBSCRIBE whose commit the runtime learns from the resolution of an
/// unknown answer is acknowledged, then the retained value of its filter
/// follows on the subscriber, attached and idle, with no other packet:
/// the resolution names no target.
#[test]
fn a_subscription_committed_by_a_resolution_sends_its_retained_value_after_its_suback() {
    each_layout(|case, runtime, directory, controls| {
        let (subscriber, mut subscribed) = silent(runtime, b"debt-subscriber");
        let (publisher, mut publishing) = silent(runtime, b"debt-publisher");
        runtime
            .packet(publisher, 0x33, vec![0, 1, b't', 0, 1, 0, b'R'])
            .unwrap();
        let (kind, body) = served_frame(runtime, &mut publishing);
        assert_eq!((kind, &body[..2]), (0x40, &[0, 1][..]), "{case}");
        let quiet = frames_turning(runtime, &mut subscribed, Duration::from_millis(300), |_| {
            false
        });
        assert!(quiet.is_empty(), "{case}: {quiet:x?}");
        std::fs::write(controls.join("drop-next-subscriptions-result"), []).unwrap();
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        let read = frames_turning(runtime, &mut subscribed, PATIENCE, |read| read.len() >= 2);
        assert!(
            resolved(directory),
            "{case}: the outcome was never resolved"
        );
        let kinds: Vec<_> = read
            .iter()
            .map(|(kind, body)| (*kind & 0xf0, body.last().copied()))
            .collect();
        assert_eq!(
            kinds,
            [(0x90, Some(1)), (0x30, Some(b'R'))],
            "{case}: SUBACK, then the retained value: {read:x?}"
        );
    });
}

/// An UNSUBSCRIBE arms no notification: only a SUBACK consumes one, and an
/// UNSUBACK leaves none behind.
#[test]
fn an_unsubscribe_leaves_no_suback_notification_pending() {
    each_layout(|case, runtime, _directory, _controls| {
        let (subscriber, mut subscribed) = silent(runtime, b"debt-unsubscriber");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        let read = frames_turning(runtime, &mut subscribed, PATIENCE, |read| !read.is_empty());
        assert_eq!(
            read.first().map(|(kind, _)| *kind & 0xf0),
            Some(0x90),
            "{case}"
        );
        assert!(runtime.pending_suback_notify.is_empty(), "{case}");
        runtime
            .packet(subscriber, 0xa2, vec![0, 2, 0, 0, 1, b't'])
            .unwrap();
        let read = frames_turning(runtime, &mut subscribed, PATIENCE, |read| !read.is_empty());
        assert_eq!(
            read.first().map(|(kind, _)| *kind & 0xf0),
            Some(0xb0),
            "{case}"
        );
        assert!(
            runtime.pending_suback_notify.is_empty(),
            "{case}: the UNSUBACK left a SUBACK notification pending: {:?}",
            runtime.pending_suback_notify
        );
    });
}

/// The reads of the work of sessions the store has served so far, while
/// `journal-work-reads` exists.
fn work_reads(directory: &Path) -> usize {
    super::journal_file_text(directory.join("events.jsonl"))
        .lines()
        .filter(|line| line.contains("\"work_read\""))
        .count()
}

/// A subscriber at QoS 2 answers PUBREC for m0 and m1; the answer of m0's
/// PUBREL-ready command stays unknown to the core until its resolution
/// (`hold-pubrel-ready-result`), m1's is committed, so m1's PUBREL waits
/// behind m0's (MQTT-4.6.0-4); m2 is claimed (its PUBLISH may wait behind
/// m1's PUBREL, as the coordinator orders them). Nothing new is committed
/// for the session: until the resolution, nothing reads its work again.
/// Then the PUBRELs leave in the order of the PUBRECs, and m2 once.
#[test]
fn a_session_waiting_for_an_unknown_pubrel_ready_answer_reads_nothing() {
    each_layout(|case, runtime, directory, controls| {
        let (subscriber, mut subscribed) = silent(runtime, b"rest-subscriber");
        let (publisher, mut publishing) = silent(runtime, b"rest-publisher");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 2])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut subscribed).0, 0x90, "{case}");
        let mut publish = |runtime: &mut Runtime<'_>, id: u8, payload: u8| {
            runtime
                .packet(publisher, 0x34, vec![0, 1, b't', 0, id, 0, payload])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut publishing).0, 0x50, "{case}");
            runtime.packet(publisher, 0x62, vec![0, id]).unwrap();
            assert_eq!(served_frame(runtime, &mut publishing).0, 0x70, "{case}");
        };
        let mut delivered = Vec::new();
        for (id, payload) in [(7u8, b'A'), (8, b'B')] {
            publish(runtime, id, payload);
            let (kind, body) = served_frame(runtime, &mut subscribed);
            assert_eq!(kind & 0xf6, 0x34, "{case}: a QoS 2 PUBLISH");
            assert_eq!(*body.last().unwrap(), payload, "{case}");
            delivered.push(vec![body[3], body[4]]);
        }
        std::fs::write(controls.join("hold-pubrel-ready-result"), []).unwrap();
        // On the wire: with delivery shards, the shard that owns the
        // subscriber reads its acknowledgements.
        for id in &delivered {
            subscribed.write_all(&[0x50, 2, id[0], id[1]]).unwrap();
        }
        publish(runtime, 9, b'C');
        // Long enough for m1's preparation and m2's claim to be answered.
        let mut read = frames_turning(runtime, &mut subscribed, Duration::from_millis(400), |_| {
            false
        });
        std::fs::write(controls.join("journal-work-reads"), []).unwrap();
        read.extend(frames_turning(
            runtime,
            &mut subscribed,
            Duration::from_millis(400),
            |_| false,
        ));
        let reads = work_reads(directory);
        std::fs::remove_file(controls.join("journal-work-reads")).unwrap();
        assert!(
            read.iter().all(|(kind, _)| *kind != 0x62),
            "{case}: a PUBREL left before m0's was known: {read:x?}"
        );
        assert_eq!(
            reads, 0,
            "{case}: reads of the session's work with nothing committed for it"
        );

        std::fs::remove_file(controls.join("hold-pubrel-ready-result")).unwrap();
        let published = |read: &[(u8, Vec<u8>)]| read.iter().any(|(kind, _)| kind & 0xf0 == 0x30);
        let released =
            |read: &[(u8, Vec<u8>)]| read.iter().filter(|(kind, _)| *kind == 0x62).count();
        let more = frames_turning(runtime, &mut subscribed, PATIENCE, |more| {
            released(more) >= 2 && (published(more) || published(&read))
        });
        read.extend(more);
        assert!(
            resolved(directory),
            "{case}: the outcome was never resolved: {read:x?}"
        );
        let order: Vec<_> = read
            .iter()
            .map(|(kind, body)| {
                if *kind == 0x62 {
                    (0x62, body[..2].to_vec())
                } else {
                    (
                        *kind & 0xf0,
                        body.last().map(|b| vec![*b]).unwrap_or_default(),
                    )
                }
            })
            .collect();
        let pubrels: Vec<_> = order.iter().filter(|(kind, _)| *kind == 0x62).collect();
        assert_eq!(
            pubrels,
            [&(0x62, delivered[0].clone()), &(0x62, delivered[1].clone())],
            "{case}: the PUBRELs in the order of the PUBRECs: {order:x?}"
        );
        assert_eq!(
            order
                .iter()
                .filter(|frame| **frame == (0x30, vec![b'C']))
                .count(),
            1,
            "{case}: m2 once: {order:x?}"
        );
    });
}

/// Without delivery shards, a page of work that does not fit the payload
/// cache evicts the bytes a session offline holds, and the page, queued
/// again, is stepped. A's QoS 1 delivery of ten bytes, sent and not
/// acknowledged, holds ten of the sixteen bytes of the cache, and A goes
/// offline: no finish will release them. B's page of ten bytes is refused,
/// A's bytes give way (the store holds them), and B receives its delivery
/// with no other packet.
#[test]
fn a_page_refused_for_the_payload_cache_is_stepped_after_an_eviction() {
    PAYLOAD_BYTES.with(|bytes| bytes.set(Some(16)));
    with_runtime(128, |runtime, _| {
        let (a, mut a_client) = silent(runtime, b"evict-a");
        let (b, mut b_client) = silent(runtime, b"evict-b");
        let (publisher, mut publishing) = silent(runtime, b"evict-publisher");
        for (session, client, topic) in [(a, &mut a_client, b'a'), (b, &mut b_client, b'b')] {
            runtime
                .packet(session, 0x82, vec![0, 1, 0, 0, 1, topic, 1])
                .unwrap();
            assert_eq!(served_frame(runtime, client).0, 0x90);
        }
        let mut publish = |runtime: &mut Runtime<'_>, id: u8, topic: u8| {
            let body = [&[0, 1, topic, 0, id, 0][..], b"0123456789"].concat();
            runtime.packet(publisher, 0x32, body).unwrap();
            assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
        };
        publish(runtime, 1, b'a');
        let (kind, _) = served_frame(runtime, &mut a_client);
        assert_eq!(kind & 0xf6, 0x32, "A's QoS 1 PUBLISH");
        runtime.close(a, "test_lost").unwrap();
        until(runtime, |r| {
            !r.peers.contains_key(&a) && r.closing_facts() == 0 && r.lifecycle_inflight.is_empty()
        });
        drop(a_client);
        publish(runtime, 2, b'b');
        let read = frames_turning(runtime, &mut b_client, PATIENCE, |read| !read.is_empty());
        assert_eq!(
            read.first()
                .map(|(kind, body)| (*kind & 0xf6, body.last().copied())),
            Some((0x32, Some(b'9'))),
            "B's delivery while A is offline: {read:x?}"
        );
    });
    PAYLOAD_BYTES.with(|bytes| bytes.set(None));
}

/// Without delivery shards, a page of work refused for the payload cache
/// becomes admissible when one of its rows expires: an unclaimed row
/// whose Message Expiry Interval has passed costs neither a row nor a
/// byte. A's QoS 1 delivery of ten bytes, sent and not acknowledged,
/// holds ten of the sixteen bytes of the cache; B's page holds one row of
/// ten bytes that expires after one second, and is refused. The session
/// clock passes the row's expiry, and nothing else happens: the page is
/// taken up again at that instant and disposed of, with the cache's
/// occupancy unchanged, A still connected, and nothing sent to B
/// (MQTT-3.3.2-5).
#[test]
fn a_page_refused_for_the_payload_cache_is_taken_up_at_its_rows_expiry() {
    with_a_page_parked_with_an_expiring_row(|runtime, clock, start, page| {
        let room = runtime.owner.work_page_room();
        clock.set(SessionClockReading {
            domain: start.domain,
            tick: start.tick + 2_000_000_000,
        });
        let deadline = Instant::now() + Duration::from_secs(3);
        while !runtime.parked_pages.is_empty() && Instant::now() < deadline {
            runtime.turn_at(Instant::now()).unwrap();
            runtime.wake.wait(Duration::from_millis(1));
        }
        let parked = runtime.parked_pages.len();
        let room_after = runtime.owner.work_page_room();
        let a_connected = runtime.peers.contains_key(&page.a);
        let read = frames_turning(
            runtime,
            &mut page.b_client,
            Duration::from_millis(50),
            |read| !read.is_empty(),
        );
        assert_eq!(
            parked, 0,
            "the page waits for the occupancy to fall or a connection to end"
        );
        assert_eq!(room_after, room, "the occupancy of the cache changed");
        assert!(a_connected, "A's connection ended");
        assert!(
            read.iter().all(|(kind, _)| kind & 0xf0 != 0x30),
            "B received the expired publication: {read:x?}"
        );
    });
}

/// The wait after a pass that leaves a page parked with a row that can
/// expire ends at that expiry: the oracle of the scalar instants catches
/// the instant left out of the wait.
#[test]
fn the_oracle_catches_a_parked_pages_expiry_missing_from_the_wait() {
    use crate::runtime::scalar_deadlines::{PLANTED, Planted};
    use crate::runtime::wait_bound::DeadlineSource;
    with_a_page_parked_with_an_expiring_row(|runtime, _, _, _| {
        let now = Instant::now();
        let due = runtime.parked_page_due.get();
        PLANTED.with(|p| p.set(Planted::Missing(DeadlineSource::ParkedPage)));
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.after_pass(true, true, now);
        }))
        .err()
        .and_then(|payload| payload.downcast_ref::<String>().cloned());
        PLANTED.with(|p| p.set(Planted::None));
        runtime.after_pass(true, true, now);
        assert!(due.is_some(), "the parked page's expiry is not armed");
        assert!(
            caught.is_some_and(|message| message.contains("owes ParkedPage")),
            "a missing expiry of a parked page passed the oracle"
        );
    });
}

/// The clients of `with_a_page_parked_with_an_expiring_row`.
struct ExpiringPage {
    a: ConnectionGeneration,
    _a_client: TcpStream,
    b_client: TcpStream,
    _publishing: TcpStream,
}

/// Without delivery shards, on an injected session clock: A's QoS 1
/// delivery of ten bytes, sent and not acknowledged, holds ten of the
/// sixteen bytes of the payload cache, and B's page, one row of ten bytes
/// that expires one second after its publication, is parked for want of
/// room.
fn with_a_page_parked_with_an_expiring_row(
    test: impl FnOnce(
        &mut Runtime<'_>,
        &crate::session_time::testing::FakeClock,
        SessionClockReading,
        &mut ExpiringPage,
    ),
) {
    PAYLOAD_BYTES.with(|bytes| bytes.set(Some(16)));
    let start = SessionClockReading {
        domain: [0x7e; 32],
        tick: 1_000_000_000,
    };
    let clock = Arc::new(crate::session_time::testing::FakeClock::new(start));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let mut page = park_an_expiring_page(runtime);
        test(runtime, &clock, start, &mut page);
    });
    PAYLOAD_BYTES.with(|bytes| bytes.set(None));
}

/// The set-up of `with_a_page_parked_with_an_expiring_row`, on the session
/// clock of `runtime`, whose payload cache holds sixteen bytes.
fn park_an_expiring_page(runtime: &mut Runtime<'_>) -> ExpiringPage {
    let (a, mut a_client) = silent(runtime, b"expiry-room-a");
    let (b, mut b_client) = silent(runtime, b"expiry-room-b");
    let (publisher, mut publishing) = silent(runtime, b"expiry-room-publisher");
    for (session, client, topic) in [(a, &mut a_client, b'a'), (b, &mut b_client, b'b')] {
        runtime
            .packet(session, 0x82, vec![0, 1, 0, 0, 1, topic, 1])
            .unwrap();
        assert_eq!(served_frame(runtime, client).0, 0x90);
    }
    let mut publish = |runtime: &mut Runtime<'_>, id: u8, topic: u8, properties: &[u8]| {
        let body = [&[0, 1, topic, 0, id][..], properties, b"0123456789"].concat();
        runtime.packet(publisher, 0x32, body).unwrap();
        assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
    };
    publish(runtime, 1, b'a', &[0]);
    let (kind, _) = served_frame(runtime, &mut a_client);
    assert_eq!(kind & 0xf6, 0x32, "A's QoS 1 PUBLISH");
    publish(runtime, 2, b'b', &[5, 0x02, 0, 0, 0, 1]);
    until(runtime, |r| !r.parked_pages.is_empty());
    ExpiringPage {
        a,
        _a_client: a_client,
        b_client,
        _publishing: publishing,
    }
}

/// Whether `page` received no publication, the parked page's row having
/// expired: the frames B reads while turns run for 50 ms.
fn no_publication_to_b(runtime: &mut Runtime<'_>, page: &mut ExpiringPage) -> Vec<(u8, Vec<u8>)> {
    let read = frames_turning(
        runtime,
        &mut page.b_client,
        Duration::from_millis(50),
        |read| !read.is_empty(),
    );
    read.into_iter()
        .filter(|(kind, _)| kind & 0xf0 == 0x30)
        .collect()
}

/// Without delivery shards, on the system clock, with no detached session:
/// a page parked for the payload cache with a row that expires arms the
/// boot-time timer at that expiry. A waiter parked on the timer's own
/// `Wake`, which nothing else signals, is signalled when the row expires
/// on the session clock while the coordinator's clock stands still, as
/// across a suspend of the host; the pass after the signal, at the same
/// instant of the coordinator's clock, takes the page up and disposes of
/// the expired row (MQTT-3.3.2-5).
#[test]
fn a_parked_pages_expiry_is_armed_on_the_boot_time_clock() {
    PAYLOAD_BYTES.with(|bytes| bytes.set(Some(16)));
    with_runtime(128, |runtime, _| {
        let isolated = crate::wake::Wake::new();
        runtime
            .session_deadlines
            .open_boot_timer_on(crate::net::reactor::Reactors::shared().unwrap(), &isolated);
        let mut page = park_an_expiring_page(runtime);
        assert!(runtime.expiry_timers.is_empty(), "a detached session");
        let frozen = crate::mono::Frozen::at(Instant::now());
        runtime.turn_at(frozen.now()).unwrap();
        let parked_before = runtime.parked_pages.len();
        let bound = Instant::now() + Duration::from_secs(5);
        let signalled = loop {
            if isolated.wait_until(Some(bound)) {
                break true;
            }
            if Instant::now() >= bound {
                break false;
            }
        };
        runtime.turn_at(frozen.now()).unwrap();
        let parked_after = runtime.parked_pages.len();
        drop(frozen);
        let published = no_publication_to_b(runtime, &mut page);
        assert_eq!(parked_before, 1, "the page was taken up before its expiry");
        assert!(
            signalled,
            "no signal of the boot-time timer at the row's expiry"
        );
        assert_eq!(
            parked_after, 0,
            "the pass after the expiry, its instant unchanged, left the page parked"
        );
        assert!(
            published.is_empty(),
            "B received the expired publication: {published:x?}"
        );
    });
    PAYLOAD_BYTES.with(|bytes| bytes.set(None));
}

/// Passes at `now` until one makes no progress and decides a wait, then
/// the signals they left drained: nothing unrelated to the boot-time timer
/// is left to wake the coordinator.
fn quiet(runtime: &mut Runtime<'_>, now: Instant) {
    for _ in 0..1_000 {
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        if runtime.progress == before && runtime.after_pass(true, true, now).wait_until().is_some()
        {
            let _ = runtime.wake.take();
            let _ = crate::wake::take_owner_signal();
            return;
        }
        thread::sleep(Duration::from_millis(1));
    }
    panic!("the coordinator never settled: {}", runtime.rest_report());
}

/// The coordinator's own wait for a parked page's expiry, on the
/// boot-time timer bound to the runtime's `Wake`: the coordinator's clock
/// stands still, so its projection of the expiry never ends a wait, and
/// the test's wait bound lies beyond the timer's real fire. In the
/// threaded mode the wait on the runtime's `Wake` returns by signal once
/// the timer fired, and the pass after it, at the same instant of the
/// coordinator's clock, disposes of the expired row (MQTT-3.3.2-5); with
/// the signal omitted after the timer's task read the expiration
/// (`silence_boot_timer`), the fire is counted and the wait runs to the
/// test's guard. In the single-owner mode the timer is a task of the
/// owner's own poll: its descriptor's readiness ends the poll before the
/// guard, and the pass after it disposes of the row.
#[test]
fn the_coordinators_wait_for_a_parked_pages_expiry_ends_by_the_timers_signal() {
    for (owner, silent) in [(false, false), (false, true), (true, false)] {
        PAYLOAD_BYTES.with(|bytes| bytes.set(Some(16)));
        with_runtime(128, |runtime, _| {
            let wake = runtime.wake.clone();
            let inline = owner.then(crate::net::reactor::Reactors::inline_for_test);
            match &inline {
                Some(pool) => {
                    runtime.session_deadlines.open_boot_timer_on(&pool.0, &wake);
                    // The registration is taken by the owner's first pass.
                    pool.pass(Duration::ZERO);
                }
                None => runtime
                    .session_deadlines
                    .open_boot_timer_on(crate::net::reactor::Reactors::shared().unwrap(), &wake),
            }
            if silent {
                runtime.session_deadlines.silence_boot_timer();
            }
            let mut page = park_an_expiring_page(runtime);
            assert!(runtime.expiry_timers.is_empty(), "a detached session");
            let frozen = crate::mono::Frozen::at(Instant::now());
            quiet(runtime, frozen.now());
            assert_eq!(runtime.parked_pages.len(), 1, "the page was taken up");
            let fired = runtime.session_deadlines.boot_timer_fired();
            assert_eq!(fired, 0, "the timer fired before the row's expiry");
            // The row expires one second after its publication.
            let guard = Instant::now() + Duration::from_secs(3);
            let ended_by_signal = loop {
                let ended = match &inline {
                    Some(pool) => {
                        pool.pass(guard.saturating_duration_since(Instant::now()));
                        Instant::now() < guard
                    }
                    None => runtime.wake.wait_until(Some(guard)),
                };
                // A wait ended before the fire was not the timer's.
                let fired_now = runtime.session_deadlines.boot_timer_fired() > fired;
                if (ended && fired_now) || Instant::now() >= guard {
                    break ended;
                }
            };
            let fired = runtime.session_deadlines.boot_timer_fired() > fired;
            if silent {
                assert!(fired, "the silent timer did not fire before the guard");
                assert!(!ended_by_signal, "a silent timer signalled the coordinator");
            } else {
                assert!(
                    ended_by_signal && fired,
                    "owner {owner}: the wait was not ended by the timer's fire"
                );
                runtime.turn_at(frozen.now()).unwrap();
                assert_eq!(
                    runtime.parked_pages.len(),
                    0,
                    "owner {owner}: the pass after the fire left the page parked"
                );
            }
            drop(frozen);
            let published = no_publication_to_b(runtime, &mut page);
            assert!(
                silent || published.is_empty(),
                "B received the expired publication: {published:x?}"
            );
            drop(inline);
        });
        PAYLOAD_BYTES.with(|bytes| bytes.set(None));
    }
}

/// A session clock that stops one nanosecond before a parked page's row
/// expires, the coordinator asleep for each wait it decides: the
/// projection of the expiry onto the coordinator's clock, missed, is not
/// taken again at once (no two successive instants the page's wait is
/// projected to are less than a millisecond apart, the first miss
/// aside), and the page stays parked.
///
/// The measure is the page's own projected instant (`parked_page_due`),
/// not the length of each wait: the passes also wait for other
/// obligations of their own instants, the message-expiry sweep every
/// 100 ms, whose grid starts at a real instant of the set-up, and the
/// idle connections' deadlines, stamped at real instants. The frozen
/// clock, moved by each wait, meets them at offsets from the projection
/// that the machine's load sets: a sweep that falls within a millisecond
/// before a projected instant makes a short wait every 100 ms, each one
/// for a different obligation.
#[test]
fn a_session_clock_stopped_before_a_parked_rows_expiry_makes_no_short_waits() {
    let _uncapped = super::peer_deadlines::Uncapped::on();
    with_a_page_parked_with_an_expiring_row(|runtime, clock, start, _| {
        clock.set(SessionClockReading {
            domain: start.domain,
            tick: start.tick + 1_000_000_000 - 1,
        });
        let frozen = crate::mono::Frozen::at(Instant::now());
        let origin = frozen.now();
        let mut projected: Vec<Instant> = Vec::new();
        // Each pass, for the report of a failure: its instant, the wait
        // it decided, the projection and the tick's obligations then.
        let mut passes: Vec<String> = Vec::new();
        for _ in 0..200 {
            let now = frozen.now();
            let before = runtime.progress;
            runtime.turn_at(now).unwrap();
            let idle = runtime.progress == before;
            let _ = runtime.wake.take();
            let end = runtime.after_pass(idle, true, now).wait_until();
            let since = |at: Instant| at.saturating_duration_since(origin);
            passes.push(format!(
                "at {:?}: idle {idle}, wait until {:?}, projection {:?}, parked {}, obligations {:?}",
                since(now),
                end.map(|until| until.map(since)),
                runtime.parked_page_due.get().map(since),
                runtime.parked_pages.len(),
                runtime
                    .tick_obligations(now)
                    .into_iter()
                    .map(|(name, at)| (name, since(at)))
                    .collect::<Vec<_>>()
            ));
            if let Some(due) = runtime.parked_page_due.get()
                && projected.last() != Some(&due)
            {
                projected.push(due);
            }
            match end {
                None => {}
                Some(None) => break,
                Some(Some(until)) => frozen.advance(until.saturating_duration_since(now)),
            }
        }
        drop(frozen);
        assert_eq!(runtime.parked_pages.len(), 1, "the page was taken up");
        let short = projected
            .windows(2)
            .filter(|pair| pair[1].saturating_duration_since(pair[0]) < Duration::from_millis(1))
            .count();
        assert!(
            projected.len() > 2,
            "the projection was not taken again: {projected:?}"
        );
        assert!(
            short <= 1,
            "{short} of {} projections of the expiry came less than a millisecond after the previous; \
             the passes:\n{}",
            projected.len(),
            passes.join("\n")
        );
    });
}

/// A change of the session clock's domain reconsiders every parked page,
/// also one whose rows yield no deadline in the domain the owner last
/// judged. B's page is parked in the domain of its row; the clock moves to
/// another domain, where the row's expiry is uncertain and the page still
/// does not fit; it moves back past the row's expiry: the page is taken
/// up, and the expired row is disposed of (MQTT-3.3.2-5).
#[test]
fn a_change_of_clock_domain_reconsiders_every_parked_page() {
    with_a_page_parked_with_an_expiring_row(|runtime, clock, start, page| {
        let elsewhere = SessionClockReading {
            domain: [0x7f; 32],
            tick: 5_000_000_000,
        };
        // The store's message-expiry sweep would refuse a reading of
        // another domain: none falls due during these passes.
        let pass_with_work = |runtime: &mut Runtime<'_>, a: ConnectionGeneration| {
            runtime.message_expiry_scan = Instant::now();
            runtime.packet(a, 0xc0, Vec::new()).unwrap();
            for _ in 0..4 {
                runtime.turn_at(Instant::now()).unwrap();
            }
        };
        clock.set(elsewhere);
        pass_with_work(runtime, page.a);
        let parked_elsewhere = runtime.parked_pages.len();
        clock.set(SessionClockReading {
            domain: start.domain,
            tick: start.tick + 2_000_000_000,
        });
        pass_with_work(runtime, page.a);
        let parked_back = runtime.parked_pages.len();
        let published = no_publication_to_b(runtime, page);
        assert_eq!(
            parked_elsewhere, 1,
            "the page fits in a domain where its row's expiry is uncertain"
        );
        assert_eq!(
            parked_back, 0,
            "back in its row's domain past the expiry, the page stays parked"
        );
        assert!(
            published.is_empty(),
            "B received the expired publication: {published:x?}"
        );
    });
}

/// Without delivery shards, a page of work that does not fit the payload
/// cache waits for a release, not for the next pass. A's QoS 1 delivery
/// of ten bytes, sent and not acknowledged, holds ten of the sixteen bytes
/// of the cache; B's page of ten bytes is refused, and A, connected, has no
/// bytes that may give way. No pass takes the page up again until A's
/// PUBACK releases the bytes; then B receives its delivery.
#[test]
fn a_page_refused_for_the_payload_cache_waits_for_a_release() {
    PAYLOAD_BYTES.with(|bytes| bytes.set(Some(16)));
    with_runtime(128, |runtime, _| {
        let (a, mut a_client) = silent(runtime, b"room-a");
        let (b, mut b_client) = silent(runtime, b"room-b");
        let (publisher, mut publishing) = silent(runtime, b"room-publisher");
        for (session, client, topic) in [(a, &mut a_client, b'a'), (b, &mut b_client, b'b')] {
            runtime
                .packet(session, 0x82, vec![0, 1, 0, 0, 1, topic, 1])
                .unwrap();
            assert_eq!(served_frame(runtime, client).0, 0x90);
        }
        let mut publish = |runtime: &mut Runtime<'_>, id: u8, topic: u8| {
            let body = [&[0, 1, topic, 0, id, 0][..], b"0123456789"].concat();
            runtime.packet(publisher, 0x32, body).unwrap();
            assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
        };
        publish(runtime, 1, b'a');
        let (kind, body) = served_frame(runtime, &mut a_client);
        assert_eq!(kind & 0xf6, 0x32, "A's QoS 1 PUBLISH");
        let a_packet_id = [body[3], body[4]];
        publish(runtime, 2, b'b');
        let mut passes = 0;
        let mut retried = 0;
        let deadline = Instant::now() + Duration::from_millis(300);
        while Instant::now() < deadline {
            runtime.turn_at(Instant::now()).unwrap();
            passes += 1;
            if runtime
                .inputs
                .iter()
                .any(|input| matches!(input, Input::WorkPage { .. }))
            {
                retried += 1;
            }
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            retried, 0,
            "passes that left B's refused page to the next pass, of {passes}"
        );
        a_client
            .write_all(&[0x40, 2, a_packet_id[0], a_packet_id[1]])
            .unwrap();
        let read = frames_turning(runtime, &mut b_client, PATIENCE, |read| !read.is_empty());
        assert_eq!(
            read.first()
                .map(|(kind, body)| (*kind & 0xf6, body.last().copied())),
            Some((0x32, Some(b'9'))),
            "B's delivery after A's PUBACK: {read:x?}"
        );
    });
    PAYLOAD_BYTES.with(|bytes| bytes.set(None));
}

/// Without delivery shards, with room for two reads of work: a page
/// parked for the payload cache keeps the permit of its read until it is
/// disposed of, and a later scan waits for a permit before its read is
/// emitted, never in the outbox ahead of the command that frees the
/// cache. On the threaded writer, without the coordinator's tick
/// (`page_admission::six_subscribers_wait_for_page_permits`).
#[test]
fn a_parked_page_keeps_the_charge_of_its_read() {
    super::page_admission::six_subscribers_wait_for_page_permits(
        super::page_admission::Writers::Threaded,
    );
}

/// `a_parked_page_keeps_the_charge_of_its_read` on the direct store.
#[test]
fn a_parked_page_keeps_the_charge_of_its_read_on_the_direct_store() {
    super::page_admission::six_subscribers_wait_for_page_permits(
        super::page_admission::Writers::Direct,
    );
}
