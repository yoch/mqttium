//! A committed delivery whose commit the runtime learns only from a
//! resolution reaches its subscriber, connected and silent, with no other
//! client packet: nothing periodic rescans a session (MQTT-4.5.0-1,
//! MQTT-3.3.1-6, MQTT-3.8.4-4). Each case runs without delivery shards and
//! with two.
#![cfg(feature = "test-hooks")]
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
    std::fs::read_to_string(directory.join("events.jsonl"))
        .unwrap()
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
/// resolution of an unknown answer is delivered to the subscriber that
/// was connected and idle all along: the resolution names no target.
#[test]
fn a_retained_qos0_publication_committed_by_a_resolution_reaches_an_idle_subscriber() {
    each_layout(|case, runtime, directory, controls| {
        let (_, mut subscribed, publisher, _publishing) = idle_subscriber(runtime, case);
        std::fs::write(controls.join("drop-next-retainedqos0-result"), []).unwrap();
        runtime
            .packet(publisher, 0x31, vec![0, 1, b't', 0, b'R'])
            .unwrap();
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
