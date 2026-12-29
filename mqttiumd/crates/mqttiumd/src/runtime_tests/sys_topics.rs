//! The topics of the broker as its clients read them (`runtime::sys_tree`).
use super::qos0_order::{both_modes, client};
use super::settled_wait::with_settling_store_in;
use super::sys_tree::SysTree;
use super::*;

/// The topics of the broker, all of them.
const ALL: usize = 51;

/// `runtime` publishes its topics from now on.
fn publishes(runtime: &mut Runtime<'_>) {
    runtime.sys = SysTree::new(10, Instant::now());
    runtime.owner.publish_broker_topics();
}

fn subscribe(runtime: &mut Runtime<'_>, from: ConnectionGeneration, filter: &str, options: u8) {
    let mut body = vec![0, 1, 0, 0, u8::try_from(filter.len()).unwrap()];
    body.extend_from_slice(filter.as_bytes());
    body.push(options);
    runtime.packet(from, 0x82, body).unwrap();
}

/// The next frame of `socket`, if one comes in `time`: the runtime is served
/// meanwhile.
fn frame(
    runtime: &mut Runtime<'_>,
    socket: &mut TcpStream,
    time: Duration,
) -> Option<(u8, Vec<u8>)> {
    let until = Instant::now() + time;
    let mut first = [0u8; 1];
    socket
        .set_read_timeout(Some(Duration::from_millis(1)))
        .unwrap();
    while !matches!(socket.peek(&mut first), Ok(1)) {
        if Instant::now() >= until {
            return None;
        }
        runtime.turn_at(Instant::now()).unwrap();
    }
    socket.set_read_timeout(Some(PATIENCE)).unwrap();
    Some(read_frame(socket))
}

/// The next `count` messages, each with its header: topic and value.
fn messages(
    runtime: &mut Runtime<'_>,
    socket: &mut TcpStream,
    count: usize,
) -> Vec<(u8, String, String)> {
    (0..count)
        .map(|read| {
            let (header, body) = frame(runtime, socket, PATIENCE)
                .unwrap_or_else(|| panic!("{read} messages of {count}"));
            let topic = 2 + usize::from(u16::from_be_bytes([body[0], body[1]]));
            assert_eq!(body[topic], 0, "no property");
            let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
            (header, text(&body[2..topic]), text(&body[topic + 1..]))
        })
        .collect()
}

#[track_caller]
fn nothing_comes(runtime: &mut Runtime<'_>, socket: &mut TcpStream, mode: &str) {
    let read = frame(runtime, socket, Duration::from_millis(100));
    assert_eq!(read, None, "{mode}");
}

/// The values come after the SUBACK with RETAIN 1, then those that change, with
/// RETAIN 0. Nothing comes between two readings.
#[test]
fn a_subscriber_reads_the_values_then_what_changes() {
    both_modes(|mode, runtime, _| {
        publishes(runtime);
        let (reader, mut socket) = client(runtime, b"reader", 8);
        subscribe(runtime, reader, "$SYS/broker/#", 0);
        assert_eq!(frame(runtime, &mut socket, PATIENCE).unwrap().0, 0x90);
        let present = messages(runtime, &mut socket, ALL);
        assert!(present.iter().all(|(header, ..)| *header == 0x31), "{mode}");
        let mut topics: Vec<_> = present.into_iter().map(|(_, topic, _)| topic).collect();
        topics.dedup();
        assert_eq!(topics.len(), ALL, "{mode}");
        nothing_comes(runtime, &mut socket, mode);

        runtime.sys.passes(Duration::from_secs(100));
        let uptime = "$SYS/broker/uptime".to_owned();
        loop {
            let (header, topic, value) = messages(runtime, &mut socket, 1).remove(0);
            assert_eq!(header, 0x30, "{mode}: {topic}");
            if topic == uptime {
                assert!(value.ends_with(" seconds") && value.len() == 11, "{value}");
                break;
            }
        }
        while frame(runtime, &mut socket, Duration::from_millis(100)).is_some() {}

        runtime.sys.passes(Duration::from_secs(10));
        let changed = messages(runtime, &mut socket, 1);
        assert_eq!(changed[0].0, 0x30);
    });
}

/// MQTT-4.7.2-1, and `sys_interval 0`.
#[test]
fn a_wildcard_first_and_a_broker_without_topics_give_nothing() {
    both_modes(|mode, runtime, _| {
        let (reader, mut socket) = client(runtime, b"off", 8);
        subscribe(runtime, reader, "$SYS/#", 0);
        assert_eq!(frame(runtime, &mut socket, PATIENCE).unwrap().0, 0x90);
        nothing_comes(runtime, &mut socket, mode);

        publishes(runtime);
        let (reader, mut socket) = client(runtime, b"wild", 8);
        for filter in ["#", "+/broker/uptime"] {
            subscribe(runtime, reader, filter, 0);
            assert_eq!(frame(runtime, &mut socket, PATIENCE).unwrap().0, 0x90);
        }
        runtime.sys.passes(Duration::from_secs(10));
        nothing_comes(runtime, &mut socket, mode);
    });
}

/// The next reading ends a wait while a client subscribes to a topic of the
/// broker, and not otherwise: a broker whose topics nobody reads sleeps.
#[test]
fn the_next_reading_ends_a_wait_only_for_a_subscriber() {
    with_runtime(128, |runtime, _| {
        publishes(runtime);
        let (reader, mut socket) = client(runtime, b"reader", 8);
        let now = Instant::now();
        runtime.turn_at(now).unwrap();
        assert_eq!(runtime.sys_topics_due(), None);
        subscribe(runtime, reader, "$SYS/broker/uptime", 0);
        assert_eq!(frame(runtime, &mut socket, PATIENCE).unwrap().0, 0x90);
        let read = messages(runtime, &mut socket, 1);
        assert_eq!(
            (read[0].0, read[0].1.as_str()),
            (0x31, "$SYS/broker/uptime")
        );
        let due = runtime.sys_topics_due().expect("a reading is due");
        assert!(due > now && due <= Instant::now() + Duration::from_secs(10));
        let filter = b"$SYS/broker/uptime";
        let mut body = vec![0, 2, 0, 0, filter.len() as u8];
        body.extend_from_slice(filter);
        runtime.packet(reader, 0xa2, body).unwrap();
        assert_eq!(frame(runtime, &mut socket, PATIENCE).unwrap().0, 0xb0);
        assert_eq!(runtime.sys_topics_due(), None);
    });
}

/// Neither a reading nor what it gives to a client asks anything of the store.
#[test]
fn the_topics_of_the_broker_are_not_stored() {
    with_settling_store_in(
        Limits::BOUNDED,
        crate::stored_memory::StorageMode::Volatile {
            snapshot_interval: None,
        },
        128,
        |runtime, _, _| {
            publishes(runtime);
            let (reader, mut socket) = client(runtime, b"reader", 8);
            subscribe(runtime, reader, "$SYS/broker/#", 0x20);
            assert_eq!(frame(runtime, &mut socket, PATIENCE).unwrap().0, 0x90);
            nothing_comes(runtime, &mut socket, "Retain Handling 2");
            let store = |runtime: &mut Runtime<'_>| {
                let store = runtime.writer.direct_mut();
                (store.executions.len(), store.stored())
            };
            let before = store(runtime);
            runtime.sys.passes(Duration::from_secs(10));
            messages(runtime, &mut socket, 1);
            while frame(runtime, &mut socket, Duration::from_millis(100)).is_some() {}
            assert_eq!(store(runtime), before);
        },
    );
}

/// The figures the coordinator and the store make, read by a client. A message
/// is counted once however many wait for it, whether the store has it, or the
/// memory, or both.
#[test]
fn the_figures_follow_the_broker() {
    both_modes(|mode, runtime, _| {
        publishes(runtime);
        let (reader, mut socket) = client(runtime, b"reader", 8);
        let (publisher, _publishing) = client(runtime, b"publisher", 8);
        // Two topics retained by three messages of one byte each.
        for (topic, body) in [(b'a', b'1'), (b'b', b'2'), (b'a', b'3')] {
            super::qos0_order::publish(runtime, publisher, 0x33, topic, body);
        }
        // Two clients take one message and acknowledge it not: two more wait
        // for them in memory, and one for the first and in the store.
        let kept = SessionExpiry::Never;
        let (away, _) = super::settled_wait::connected(runtime, b"away", kept);
        super::qos0_order::subscribe(runtime, away, b'd', 1);
        runtime.close(away, "test_close").unwrap();
        let mut takes_one = |client_id| {
            let (generation, mut socket) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                receive_maximum: 1,
                expiry: SessionExpiry::OnDisconnect,
                ..connect_packet(client_id)
            };
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut socket).0, 0x20);
            (generation, socket)
        };
        let (first, _first) = takes_one(b"first");
        let (second, _second) = takes_one(b"second");
        for (reader, topic) in [(first, b'c'), (second, b'c'), (first, b'd')] {
            super::qos0_order::subscribe(runtime, reader, topic, 1);
        }
        super::qos0_order::settle(runtime);
        for (topic, body) in [(b'c', b'4'), (b'c', b'5'), (b'c', b'6'), (b'd', b'7')] {
            super::qos0_order::publish(runtime, publisher, 0x32, topic, body);
        }
        super::qos0_order::settle(runtime);
        until(runtime, |r| r.owner.memory_lines_taken().messages == 2);
        runtime.turn_at(Instant::now()).unwrap();
        subscribe(runtime, reader, "$SYS/broker/#", 0);
        assert_eq!(frame(runtime, &mut socket, PATIENCE).unwrap().0, 0x90);
        let present = messages(runtime, &mut socket, ALL);
        for (topic, expected) in [
            ("retained messages/count", "2"),
            ("messages/stored", "5"),
            ("store/messages/bytes", "5"),
            ("publish/messages/received", "7"),
            ("publish/bytes/received", "7"),
            ("clients/connected", "4"),
            ("clients/expired", "0"),
        ] {
            let name = format!("$SYS/broker/{topic}");
            let read = present.iter().find(|(_, topic, _)| *topic == name);
            let value = read.map(|(_, _, value)| value.as_str());
            assert_eq!(value, Some(expected), "{mode}: {topic}");
        }
    });
}

/// A client that subscribes again and again before its turn comes has every
/// value then, and no more waits for it than for one that asked twice.
#[test]
fn subscribing_again_and_again_makes_no_more_wait() {
    with_runtime(1_024, |runtime, _| {
        publishes(runtime);
        let (reader, mut socket) = client(runtime, b"reader", 8);
        subscribe(runtime, reader, "$SYS/#", 0);
        assert_eq!(frame(runtime, &mut socket, PATIENCE).unwrap().0, 0x90);
        messages(runtime, &mut socket, ALL);
        let session = runtime.owner.session_for_connection(reader).unwrap();
        let filter = SharedBytes::copy_from(b"$SYS/#", 6).unwrap();
        for _ in 0..1_000 {
            runtime.owe_present_values(vec![(session, filter.clone())]);
            assert!(runtime.sys.readers.len() <= 2);
        }
        let mut read = std::collections::BTreeSet::new();
        while let Some((header, body)) = frame(runtime, &mut socket, Duration::from_millis(200)) {
            assert_eq!(header, 0x31);
            read.insert(body[2..2 + usize::from(body[1])].to_vec());
        }
        assert_eq!(read.len(), ALL);
        assert!(runtime.sys.readers.is_empty());
    });
}

/// A subscription that ended while its values waited gets none of them.
#[test]
fn a_subscription_that_ended_is_owed_nothing() {
    both_modes(|mode, runtime, _| {
        publishes(runtime);
        let (reader, mut socket) = client(runtime, b"reader", 8);
        subscribe(runtime, reader, "$SYS/broker/uptime", 0);
        assert_eq!(frame(runtime, &mut socket, PATIENCE).unwrap().0, 0x90);
        messages(runtime, &mut socket, 1);
        let session = runtime.owner.session_for_connection(reader).unwrap();
        let ended = SharedBytes::copy_from(b"$SYS/broker/version", 19).unwrap();
        runtime.owe_present_values(vec![(session, ended)]);
        nothing_comes(runtime, &mut socket, mode);
        assert!(runtime.sys.readers.is_empty(), "{mode}");
    });
}
