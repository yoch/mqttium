//! The retained replay of a SUBSCRIBE that matches more messages than one
//! page: the store serves them a page at a time, as the client reads.
use super::*;
use crate::writer::INLINE_REPLAYS;
use mqttiumd_contract::replay_page::InlineBounds;

/// Two full pages and a third.
const MESSAGES: usize = 150;
/// The filter of their topics.
const REPLAYED: &[u8] = b"r/+";
/// Every store this thread opens leaves to pages what the format says.
struct Pages;

impl Pages {
    fn on() -> Self {
        INLINE_REPLAYS.set(InlineBounds::FORMAT);
        Self
    }
}

impl Drop for Pages {
    fn drop(&mut self) {
        INLINE_REPLAYS.set(InlineBounds::default());
    }
}

fn at(directory: &Path, shards: usize, test: impl FnOnce(&mut Runtime<'_>, &Path)) {
    let writer = match NonZeroUsize::new(shards) {
        None => TestWriter::Single(Arc::new(crate::session_time::SystemClock::new().unwrap())),
        Some(count) => TestWriter::Sharded(count),
    };
    with_runtime_at(directory, 128, 128, writer, Hooks::default(), test);
}

fn topic(message: usize) -> Vec<u8> {
    format!("r/{message:03}").into_bytes()
}

/// A string with its length, as a packet has it.
fn text(value: &[u8]) -> Vec<u8> {
    [&[0, value.len() as u8][..], value].concat()
}

fn publish(runtime: &mut Runtime<'_>, from: ConnectionGeneration, header: u8, topic: &[u8]) {
    let mut body = text(topic);
    if header & 0x06 != 0 {
        body.extend_from_slice(&[0, 1]);
    }
    body.extend_from_slice(b"\0v");
    runtime.packet(from, header, body).unwrap();
}

/// Stores the retained messages, at QoS 1, every other one at QoS 0 if
/// `mixed`.
fn fill(runtime: &mut Runtime<'_>, mixed: bool) -> (ConnectionGeneration, TcpStream) {
    let (publisher, mut socket) = connected(runtime, b"publisher");
    for message in 0..MESSAGES {
        let qos0 = mixed && message % 2 == 0;
        let header = if qos0 { 0x31 } else { 0x33 };
        publish(runtime, publisher, header, &topic(message));
        if !qos0 {
            assert_eq!(served_frame(runtime, &mut socket).0, 0x40);
        }
    }
    (publisher, socket)
}

/// At QoS 1. A request that comes before the answer to another has its own
/// identifier.
fn subscribe(runtime: &mut Runtime<'_>, from: ConnectionGeneration, id: u8, filter: &[u8]) {
    let body = [&[0, id, 0][..], &text(filter), &[1]].concat();
    runtime.packet(from, 0x82, body).unwrap();
}

/// The first byte and the topic of the next `count` PUBLISH packets, those at
/// QoS 1 acknowledged.
#[track_caller]
fn read(runtime: &mut Runtime<'_>, socket: &mut TcpStream, count: usize) -> Vec<(u8, Vec<u8>)> {
    let deadline = Instant::now() + PATIENCE;
    let mut read = Vec::new();
    let mut first = [0u8; 1];
    while read.len() < count {
        assert!(
            Instant::now() < deadline,
            "{} messages of {count}, then none; ready work without a turn: {:?}",
            read.len(),
            runtime.stranded_work(),
        );
        runtime.turn_at(Instant::now()).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_millis(2)))
            .unwrap();
        if !matches!(socket.peek(&mut first), Ok(1)) {
            continue;
        }
        socket.set_read_timeout(Some(PATIENCE)).unwrap();
        let (kind, body) = read_frame(socket);
        if kind & 0xf0 != 0x30 {
            continue;
        }
        let end = 2 + usize::from(body[1]);
        if kind & 0x06 != 0 {
            socket
                .write_all(&[0x40, 2, body[end], body[end + 1]])
                .unwrap();
        }
        read.push((kind, body[2..end].to_vec()));
    }
    read
}

fn everything() -> Vec<Vec<u8>> {
    (0..MESSAGES).map(topic).collect()
}

/// Every message comes once, whoever delivers, and a live message at QoS 0
/// comes after the last of them published at QoS 0 (MQTT-4.6.0-5).
#[test]
fn a_long_replay_comes_whole_before_the_live_messages() {
    let _pages = Pages::on();
    for shards in 0..=2 {
        let directory = Directory::new();
        at(&directory.0, shards, |runtime, directory| {
            let (publisher, _publishing) = fill(runtime, true);
            let (reader, mut socket) = connected(runtime, b"reader");
            subscribe(runtime, reader, 1, REPLAYED);
            assert_eq!(served_frame(runtime, &mut socket).0, 0x90);
            publish(runtime, publisher, 0x30, b"r/live");
            let read = read(runtime, &mut socket, MESSAGES + 1);
            let live = read
                .iter()
                .position(|(kind, _)| kind & 0x01 == 0)
                .expect("the live message");
            assert!(
                read[live..].iter().all(|(kind, _)| kind & 0x07 != 0x01),
                "{shards} shards: a copy at QoS 0 comes after the live message"
            );
            let mut topics: Vec<_> = read.into_iter().map(|(_, topic)| topic).collect();
            assert_eq!(topics.remove(live), b"r/live", "{shards} shards");
            topics.sort();
            assert_eq!(topics, everything(), "{shards} shards");
            let served = super::journal_file_text(directory.join("events.jsonl"))
                .lines()
                .filter(|line| {
                    line.contains("\"store_result\"") && line.contains("\"Subscriptions\"")
                })
                .count();
            assert!(served > 2, "{shards} shards: the replay was not paged");
        });
    }
}

/// An UNSUBSCRIBE ends a replay after its first page, whose 64 copies are
/// stored. The messages that the replay hid come behind them.
#[test]
fn a_long_replay_that_is_ended_hides_no_message() {
    let _pages = Pages::on();
    for shards in 0..=2 {
        let directory = Directory::new();
        at(&directory.0, shards, |runtime, _| {
            let (publisher, _publishing) = fill(runtime, false);
            let (reader, mut socket) = connected(runtime, b"reader");
            subscribe(runtime, reader, 1, b"live");
            subscribe(runtime, reader, 2, REPLAYED);
            // Too few to ask for the next page.
            read(runtime, &mut socket, 10);
            publish(runtime, publisher, 0x32, b"live");
            publish(runtime, publisher, 0x30, b"live");
            let body = [&[0, 3, 0][..], &text(REPLAYED)].concat();
            runtime.packet(reader, 0xa2, body).unwrap();
            until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
            let mut rest = read(runtime, &mut socket, 54 + 2);
            let at_qos0 = rest.iter().position(|(kind, _)| kind & 0x06 == 0);
            assert_eq!(rest.remove(at_qos0.unwrap()).1, b"live");
            // Those at QoS 1 come in their order.
            assert_eq!(rest.pop().unwrap().1, b"live", "{shards} shards");
            assert!(rest.iter().all(|(_, topic)| topic.starts_with(b"r/")));
        });
    }
}

/// The rest of a replay comes to the next connection of its session: only what
/// was in flight when the last one ended is sent again.
fn rest(before: Vec<(u8, Vec<u8>)>, runtime: &mut Runtime<'_>, shards: usize) {
    let (_, mut socket) = connected(runtime, b"reader");
    let mut seen: BTreeSet<_> = before.into_iter().map(|(_, topic)| topic).collect();
    let mut repeated = 0;
    while seen.len() < MESSAGES {
        let (_, topic) = read(runtime, &mut socket, 1).remove(0);
        repeated += usize::from(!seen.insert(topic));
    }
    assert!(seen.into_iter().eq(everything()), "{shards} shards");
    assert!(
        repeated <= 8,
        "{shards} shards: {repeated} repeated messages are more than were in flight"
    );
}

#[test]
fn a_long_replay_goes_on_with_the_next_connection() {
    let _pages = Pages::on();
    for shards in 0..=2 {
        let directory = Directory::new();
        at(&directory.0, shards, |runtime, _| {
            let (_, _publishing) = fill(runtime, false);
            let (reader, mut socket) = connected(runtime, b"reader");
            subscribe(runtime, reader, 1, REPLAYED);
            let before = read(runtime, &mut socket, 10);
            socket.shutdown(std::net::Shutdown::Both).unwrap();
            until(runtime, |r| {
                !r.peers.contains_key(&reader)
                    && r.closing_facts() == 0
                    && r.lifecycle_inflight.is_empty()
                    && !r.owner.session_status().lifecycle_pending
            });
            rest(before, runtime, shards);
        });
    }
}

#[test]
fn a_long_replay_goes_on_after_a_restart() {
    let _pages = Pages::on();
    for shards in 0..=2 {
        let directory = Directory::new();
        let mut before = Vec::new();
        at(&directory.0, shards, |runtime, _| {
            let (_, _publishing) = fill(runtime, false);
            let (reader, mut socket) = connected(runtime, b"reader");
            subscribe(runtime, reader, 1, REPLAYED);
            before = read(runtime, &mut socket, 10);
        });
        at(&directory.0, shards, |runtime, _| {
            rest(before, runtime, shards);
        });
    }
}
