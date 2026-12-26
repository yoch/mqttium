//! The retained replay of a SUBSCRIBE that matches more messages than one
//! page: the store serves them a page at a time, as the client reads.
use super::fenced_retained::{delays_end, refuse_retained, step_retained, step_subscribe};
use super::*;
use crate::delivery_shard::ShardToCoord;
use crate::writer::INLINE_REPLAYS;
use mqttiumd_contract::outcome::RejectReason;
use mqttiumd_contract::replay_page::{InlineBounds, PAGE_SIZE};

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

/// The next PUBLISH packet, which is not acknowledged.
#[track_caller]
fn next_body(runtime: &mut Runtime<'_>, socket: &mut TcpStream) -> (u8, Vec<u8>) {
    let deadline = Instant::now() + PATIENCE;
    let mut first = [0u8; 1];
    loop {
        assert!(
            Instant::now() < deadline,
            "no message comes; ready work without a turn: {:?}",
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
        if kind & 0xf0 == 0x30 {
            return (kind, body);
        }
    }
}

/// Its first byte and its topic.
#[track_caller]
fn next(runtime: &mut Runtime<'_>, socket: &mut TcpStream) -> (u8, Vec<u8>) {
    let (kind, body) = next_body(runtime, socket);
    (kind, body[2..2 + usize::from(body[1])].to_vec())
}

/// The first byte and the topic of the next `count` PUBLISH packets, those at
/// QoS 1 acknowledged.
#[track_caller]
fn read(runtime: &mut Runtime<'_>, socket: &mut TcpStream, count: usize) -> Vec<(u8, Vec<u8>)> {
    (0..count)
        .map(|_| {
            let (kind, topic, _) = next_read(runtime, socket);
            (kind, topic)
        })
        .collect()
}

/// The first byte, the topic and the last byte of the next PUBLISH packet,
/// acknowledged if it is at QoS 1.
#[track_caller]
fn next_read(runtime: &mut Runtime<'_>, socket: &mut TcpStream) -> (u8, Vec<u8>, u8) {
    let (kind, body) = next_body(runtime, socket);
    let end = 2 + usize::from(body[1]);
    if kind & 0x06 != 0 {
        socket
            .write_all(&[0x40, 2, body[end], body[end + 1]])
            .unwrap();
    }
    (kind, body[2..end].to_vec(), *body.last().unwrap())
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

/// The SUBSCRIBE of a long replay goes to the store behind a new value of one
/// of its topics, which is then fenced. The value goes again while the pages
/// are served, or once the client has read them all. The client reads it last,
/// after the value before it or without that one.
#[test]
fn a_fenced_message_that_a_long_replay_crosses_is_read_last() {
    let _pages = Pages::on();
    for shards in [0, 2] {
        for replay_first in [false, true] {
            let directory = Directory::new();
            at(&directory.0, shards, |runtime, _| {
                let label = format!("{shards} shards, replay first {replay_first}");
                let (publisher, _publishing) = fill(runtime, true);
                let (reader, mut socket) = connected(runtime, b"reader");
                // On the last page, at QoS 0 as the new value.
                let crossed = topic(MESSAGES - 2);
                step_retained(runtime, publisher, &crossed, b"n");
                step_subscribe(runtime, reader, REPLAYED);
                refuse_retained(runtime, 0, RejectReason::Fenced);
                assert_eq!(served_frame(runtime, &mut socket).0, 0x90);
                let mut values = Vec::new();
                let mut note = |(kind, topic, value): (u8, Vec<u8>, u8)| {
                    if topic == crossed {
                        values.push((kind, char::from(value)));
                    }
                    topic != b"r/live"
                };
                if replay_first {
                    for _ in 0..MESSAGES {
                        note(next_read(runtime, &mut socket));
                    }
                }
                delays_end(runtime);
                publish(runtime, publisher, 0x30, b"r/live");
                while note(next_read(runtime, &mut socket)) {}
                assert_eq!(values.pop(), Some((0x31, 'n')), "{label}");
                if replay_first || !values.is_empty() {
                    assert_eq!(values.pop(), Some((0x31, 'v')), "{label}");
                }
                assert!(values.is_empty(), "{label}: {values:?}");
            });
        }
    }
}

/// An UNSUBSCRIBE ends a replay while its client has a whole page that it has
/// not acknowledged, and room for more. The messages that the replay hid come
/// at once: a delivery shard had read all it could see, and nothing else tells
/// it to read again.
#[test]
fn a_long_replay_that_is_ended_hides_no_message() {
    let _pages = Pages::on();
    for shards in 0..=2 {
        let directory = Directory::new();
        at(&directory.0, shards, |runtime, _| {
            let (publisher, mut publishing) = fill(runtime, false);
            let (reader, mut socket) = peer(runtime);
            let connect = codec::Connect {
                receive_maximum: 2 * PAGE_SIZE,
                ..connect_packet(b"reader")
            };
            runtime.connect(reader, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            subscribe(runtime, reader, 1, b"live");
            subscribe(runtime, reader, 2, REPLAYED);
            for _ in 0..PAGE_SIZE {
                let (_, topic) = next(runtime, &mut socket);
                assert!(topic.starts_with(b"r/"), "{shards} shards");
            }
            publish(runtime, publisher, 0x32, b"live");
            publish(runtime, publisher, 0x30, b"live");
            assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
            // The time to look for them, and find them hidden.
            let looked = Instant::now() + Duration::from_millis(200);
            while Instant::now() < looked {
                runtime.turn_at(Instant::now()).unwrap();
                std::thread::sleep(Duration::from_millis(1));
            }
            let body = [&[0, 3, 0][..], &text(REPLAYED)].concat();
            runtime.packet(reader, 0xa2, body).unwrap();
            let mut live = [(); 2].map(|()| next(runtime, &mut socket));
            live.sort();
            let expected = [0x30, 0x32].map(|kind| (kind, b"live".to_vec()));
            assert_eq!(live, expected, "{shards} shards");
        });
    }
}

/// The connection of `reader` is lost, and its session goes on without one.
fn leave(runtime: &mut Runtime<'_>, reader: ConnectionGeneration, socket: &TcpStream) {
    socket.shutdown(std::net::Shutdown::Both).unwrap();
    let deadline = Instant::now() + PATIENCE;
    // Read before any answer of the store that waits.
    while (runtime.peers.get(&reader)).is_some_and(|peer| peer.closing().is_none()) {
        assert!(Instant::now() < deadline, "the connection stays");
        runtime.connections().unwrap();
        std::thread::sleep(Duration::from_millis(1));
    }
    until(runtime, |r| {
        !r.peers.contains_key(&reader)
            && r.closing_facts() == 0
            && r.lifecycle_inflight.is_empty()
            && !r.owner.session_status().lifecycle_pending
    });
}

/// The rest of a replay comes to the next connection of its session: only what
/// was in flight when the last one ended is sent again.
fn rest(before: Vec<(u8, Vec<u8>)>, runtime: &mut Runtime<'_>, shards: usize) {
    let (_, socket) = connected(runtime, b"reader");
    rest_to(socket, before, runtime, shards);
}

fn rest_to(
    mut socket: TcpStream,
    before: Vec<(u8, Vec<u8>)>,
    runtime: &mut Runtime<'_>,
    shards: usize,
) {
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
            leave(runtime, reader, &socket);
            rest(before, runtime, shards);
        });
    }
}

/// The client leaves before the coordinator has read that its shard has room
/// for the next page. None is asked for a client that is away: it is once its
/// next connection is there, and nothing else would ask for it. So it is when
/// the settings of that connection come `late`.
#[test]
fn a_page_due_while_the_client_is_away_is_asked_when_it_returns() {
    let _pages = Pages::on();
    for late in [false, true] {
        let directory = Directory::new();
        at(&directory.0, 1, |runtime, _| {
            let (_, _publishing) = fill(runtime, false);
            let (reader, mut socket) = connected(runtime, b"reader");
            subscribe(runtime, reader, 1, REPLAYED);
            assert_eq!(served_frame(runtime, &mut socket).0, 0x90);
            let mut notices = Vec::new();
            let deadline = Instant::now() + PATIENCE;
            while notices.is_empty() {
                assert!(Instant::now() < deadline, "the shard gives no room");
                pump(runtime);
                let shards = runtime.shards.as_mut().expect("a shard");
                shards.drain_notices(&mut notices).unwrap();
                std::thread::sleep(Duration::from_millis(1));
            }
            let Some(ShardToCoord::ReplayRoom { session }) = notices.pop() else {
                panic!("the shard says something else");
            };
            leave(runtime, reader, &socket);
            runtime.owner.replay_room_given(session);
            assert!(!runtime.owner.has_ready_work(session));
            let socket = if late {
                late_settings::connected(runtime, connect_packet(b"reader")).1
            } else {
                connected(runtime, b"reader").1
            };
            rest_to(socket, Vec::new(), runtime, 1);
        });
    }
}

/// The client leaves before the store has answered its SUBSCRIBE. The shard
/// was to learn of the replay after the SUBACK, which will not come: the next
/// connection tells it, and nothing else would.
#[test]
fn a_long_replay_begins_without_the_suback_of_a_lost_connection() {
    let _pages = Pages::on();
    let directory = Directory::new();
    at(&directory.0, 1, |runtime, _| {
        let (_, _publishing) = fill(runtime, false);
        let (reader, socket) = connected(runtime, b"reader");
        subscribe(runtime, reader, 1, REPLAYED);
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        assert!(!runtime.inflight.is_empty(), "the store has the SUBSCRIBE");
        leave(runtime, reader, &socket);
        until(runtime, |r| r.inflight.is_empty());
        assert!(!runtime.pending_suback_notify.is_empty(), "no SUBACK went");
        rest(Vec::new(), runtime, 1);
    });
}

/// `reader` subscribes, and is back on a new connection before the answer of
/// the store comes; no SUBACK goes. Its new connection.
fn back_before_the_answer(runtime: &mut Runtime<'_>, filter: &[u8]) -> TcpStream {
    let (reader, socket) = connected(runtime, b"reader");
    subscribe(runtime, reader, 1, filter);
    runtime.drain_inputs().unwrap();
    runtime.dispatch().unwrap();
    // The answer, held back as by a store that is late.
    let deadline = Instant::now() + PATIENCE;
    let answer = loop {
        assert!(Instant::now() < deadline, "the store does not answer");
        runtime.writer_results().unwrap();
        let committed = |input: &Input| {
            matches!(
                input,
                Input::StoreResult {
                    reply: StoreReply::Outcome(StoreOutcome::Committed(
                        CommitFacts::SubscriptionsChanged { .. }
                    )),
                    ..
                }
            )
        };
        if let Some(at) = runtime.inputs.iter().position(committed) {
            break runtime.inputs.remove(at).unwrap();
        }
        std::thread::sleep(Duration::from_millis(1));
    };
    leave(runtime, reader, &socket);
    let (_, back) = connected(runtime, b"reader");
    // The time for its shard to look for work, and rest.
    let looked = Instant::now() + Duration::from_millis(200);
    while Instant::now() < looked {
        runtime.turn_at(Instant::now()).unwrap();
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(runtime.owner.changes_in_flight() != ChangesInFlight::None);
    runtime.queue(answer).unwrap();
    back
}

/// The client is back before the store has answered its SUBSCRIBE: the
/// connection that asked gets no SUBACK, and the new one, which has found
/// nothing to do, is told of the replay all the same.
#[test]
fn a_long_replay_begins_on_a_connection_older_than_the_answer() {
    let _pages = Pages::on();
    for shards in 0..=2 {
        let directory = Directory::new();
        at(&directory.0, shards, |runtime, _| {
            let label = format!("{shards} shards");
            let (_, _publishing) = fill(runtime, false);
            let socket = back_before_the_answer(runtime, REPLAYED);
            rest_to(socket, Vec::new(), runtime, shards);
            assert!(runtime.pending_suback_notify.is_empty(), "{label}");
        });
    }
}

/// So it is of retained messages served with the SUBSCRIBE: they come, and the
/// live messages at QoS 0 after them.
#[test]
fn live_messages_go_on_after_a_connection_older_than_the_answer() {
    for shards in 0..=2 {
        let directory = Directory::new();
        at(&directory.0, shards, |runtime, _| {
            let label = format!("{shards} shards");
            let (publisher, _publishing) = connected(runtime, b"publisher");
            publish(runtime, publisher, 0x31, b"r/kept");
            let mut socket = back_before_the_answer(runtime, REPLAYED);
            until(runtime, |r| {
                r.owner.changes_in_flight() == ChangesInFlight::None
            });
            publish(runtime, publisher, 0x30, b"r/live");
            let topics = read(runtime, &mut socket, 2).into_iter().map(|read| read.1);
            assert!(topics.eq([b"r/kept", b"r/live"]), "{label}");
            assert!(runtime.pending_suback_notify.is_empty(), "{label}");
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
