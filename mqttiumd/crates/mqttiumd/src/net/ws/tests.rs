//! A WebSocket connection on a socket: its packets come and go as those of
//! plain TCP do, and what WebSocket adds keeps its own rules.

use super::super::framing::LAST_BYTES_TIMEOUT;
use super::super::intake_tests::{connect, limits, limits_for, whole};
use super::super::room::{Holder, OWN};
use super::super::tests::{Driver, reading, socket_pair, timed_frame};
use super::super::turn_tests::{PLENTY, arrived, pair};
use super::super::window_tests::message;
use super::super::*;
use super::test_fixture::{ANSWER, EXAMPLE, frame};
use super::{Framed, HEADER_BYTES, Stage, WebSocket};
use crate::session_time::testing::{FakeClock, system, ticks_of};
use mqttiumd_contract::packet::Qos;

pub(super) const PATIENCE: Duration = Duration::from_secs(10);

pub(super) const BINARY: u8 = 0x82;
pub(super) const PING: u8 = 0x89;
pub(super) const PONG: u8 = 0x8a;
pub(super) const CLOSE: u8 = 0x88;

pub(super) fn settings() -> Arc<WebSocket> {
    Arc::new(WebSocket {
        request_bytes: 4_096,
        origins: Vec::new(),
    })
}

/// A connection whose task the test runs turn by turn, and its client.
struct Bench {
    connection: Connection,
    task: Task<Framed>,
    client: TcpStream,
    scratch: ReactorScratch,
}

impl Bench {
    fn on((server, client): (TcpStream, TcpStream), clock: Arc<BrokerClock>) -> Self {
        let opened = open_with(
            Reactors::shared().unwrap(),
            server,
            Wake::new(),
            None,
            Wire::WebSocket,
            &TransportLimits::writing(TEST_WRITE_TIMEOUT),
        )
        .unwrap();
        Self::of(opened, client, clock)
    }

    /// One whose packets share a room.
    fn in_room(limits: &TransportLimits) -> Self {
        let (server, client) = pair();
        let pool = Reactors::shared().unwrap();
        let opened = open_with(pool, server, Wake::new(), None, Wire::WebSocket, limits).unwrap();
        Self::of(opened, client, system())
    }

    fn of(
        (core, connection): (Arc<ConnCore>, Connection),
        client: TcpStream,
        clock: Arc<BrokerClock>,
    ) -> Self {
        client.set_read_timeout(Some(PATIENCE)).unwrap();
        let connection = connection.opened();
        let task = Task {
            core,
            framing: Framed::new(settings()),
            clock,
            leftover: None,
            parser: Parser::default(),
            stalled: None,
            active: None,
            read_owed: true,
            short_rests: true,
            may_hold_wakes: false,
            watermark: Watermark::default(),
            paused: None,
        };
        Self {
            connection,
            task,
            client,
            scratch: ReactorScratch::new(),
        }
    }

    /// One whose client has had the answer to its request.
    fn opened() -> Self {
        Self::on(socket_pair(), system()).open()
    }

    fn open(mut self) -> Self {
        self.say(EXAMPLE);
        self.run().unwrap();
        assert_eq!(self.hears(ANSWER.len()), ANSWER.as_bytes());
        // As when the core has opened its session.
        self.connection.open_input(0);
        self
    }

    /// The client sends `bytes`, which have all come.
    fn say(&mut self, bytes: impl AsRef<[u8]>) {
        let bytes = bytes.as_ref();
        self.client.write_all(bytes).unwrap();
        arrived(&self.connection.core.stream, bytes.len());
        self.task.readable(false);
    }

    fn turn(&mut self) -> Result<Turn, &'static str> {
        self.task.turn(&mut self.scratch)
    }

    /// Takes turns until one moves nothing.
    fn run(&mut self) -> Result<(), &'static str> {
        while self.turn()?.progress {}
        Ok(())
    }

    /// The next `count` bytes that the client reads.
    fn hears(&mut self, count: usize) -> Vec<u8> {
        let mut bytes = vec![0; count];
        self.client.read_exact(&mut bytes).unwrap();
        bytes
    }

    fn give(&self, bytes: &[u8]) {
        self.connection
            .try_send_outgoing(write(FrameBytes::from_slice(bytes), None))
            .unwrap();
    }

    /// The task ends as its reactor ends it, and the client reads to the end.
    fn end(mut self, code: &'static str) -> (Connection, Vec<u8>) {
        Box::new(self.task).finish(code);
        let mut rest = Vec::new();
        self.client.read_to_end(&mut rest).unwrap();
        (self.connection, rest)
    }

    /// What the core was given: each packet by its first byte, and the end.
    fn given(&self) -> Vec<String> {
        given(&self.connection)
    }
}

fn given(connection: &Connection) -> Vec<String> {
    let mut incoming = VecDeque::new();
    connection.drain_incoming(&mut incoming, usize::MAX);
    let text = |item| match item {
        Incoming::Packet { first, .. } => format!("{first:#04x}"),
        Incoming::InputEnded { code } => code.to_owned(),
        other => format!("{other:?}"),
    };
    incoming.into_iter().map(text).collect()
}

pub(super) fn write(bytes: FrameBytes, payload: Option<&[u8]>) -> Write {
    Write {
        correlation: None,
        bytes,
        payload: payload.map(|p| SharedBytes::copy_from(p, p.len()).unwrap()),
        expiry: None,
        report: WriteReport::Complete,
        live: None,
    }
}

/// A packet with a body of `length` bytes, each other than its neighbours.
pub(super) fn packet(first: u8, length: usize) -> Vec<u8> {
    let mut packet = vec![first];
    let mut rest = length;
    while {
        let more = if rest > 0x7f { 0x80 } else { 0 };
        packet.push((rest & 0x7f) as u8 | more);
        rest >>= 7;
        rest > 0
    } {}
    packet.extend((0..length).map(|at| (at % 251) as u8));
    packet
}

/// The frames of a server: the first byte and the payload of each.
pub(super) fn frames(mut bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut frames = Vec::new();
    while let [first, length, rest @ ..] = bytes {
        let (length, rest) = match *length {
            126 => (
                usize::from(u16::from_be_bytes([rest[0], rest[1]])),
                &rest[2..],
            ),
            127 => (
                u64::from_be_bytes(*rest.first_chunk().unwrap()) as usize,
                &rest[8..],
            ),
            short => (usize::from(short), rest),
        };
        let (payload, rest) = rest.split_at(length);
        frames.push((*first, payload.to_vec()));
        bytes = rest;
    }
    assert!(bytes.is_empty(), "a part of a frame: {bytes:02x?}");
    frames
}

/// `data` in frames of these lengths, in turn: messages of three frames, with
/// a Ping between two of them.
pub(super) fn in_frames(data: &[u8], lengths: &[usize]) -> Vec<u8> {
    let (mut rest, mut bytes) = (data, Vec::new());
    for (at, length) in lengths.iter().cycle().enumerate() {
        let (part, after) = rest.split_at(rest.len().min(*length));
        let last = at % 3 == 2 || after.is_empty();
        let first = if at % 3 == 0 { 0x02 } else { 0x00 } | u8::from(last) << 7;
        bytes.extend(frame(first, part));
        bytes.extend(frame(PING, &at.to_be_bytes()));
        rest = after;
        if rest.is_empty() {
            break;
        }
    }
    bytes
}

/// The Pings that `in_frames` puts between the frames of `left` bytes.
fn pings(mut left: usize, lengths: &[usize]) -> usize {
    let mut count = 0;
    for length in lengths.iter().cycle() {
        count += 1;
        left = left.saturating_sub(*length);
        if left == 0 {
            break;
        }
    }
    count
}

/// The packets of a client are those it sent, wherever the frames and the
/// writes cut them (MQTT-6.0.0-2), a body that is read straight into its
/// packet included; the answer to its request is before any other byte.
#[test]
fn the_packets_are_taken_whatever_the_frames_and_the_writes() {
    let bodies = [0, 1, 29, 30, 31, 200, 5_000, 32_768, 300_000, 2, 70_000, 0];
    let sent = bodies.map(|length| packet(0x30, length));
    let stream = sent.concat();
    for driver in Driver::both() {
        for lengths in [&[usize::MAX][..], &[1_000], &[7, 40_000, 1], &[100_000, 2]] {
            for write in [usize::MAX, 4_097] {
                let case = format!("{}, {lengths:?}, {write}", driver.name());
                let (server, mut client) = socket_pair();
                client.set_read_timeout(Some(PATIENCE)).unwrap();
                let connection = spawn_plain_on_pool(
                    driver.pool(),
                    server,
                    system(),
                    Wake::new(),
                    None,
                    true,
                    true,
                    TransportLimits::DEFAULT,
                    Framed::new(settings()),
                )
                .unwrap();
                let mut bytes = EXAMPLE.as_bytes().to_vec();
                bytes.extend(in_frames(&stream, lengths));
                let mut output = client.try_clone().unwrap();
                let sender = std::thread::spawn(move || {
                    for part in bytes.chunks(write) {
                        output.write_all(part).unwrap();
                    }
                });
                let mut incoming = VecDeque::new();
                let all = driver.until(PATIENCE, || {
                    connection.drain_incoming(&mut incoming, INPUT_SLOTS);
                    incoming.len() >= sent.len()
                });
                assert!(all, "{case}: {} packets", incoming.len());
                sender.join().unwrap();
                for (item, sent) in incoming.iter().zip(&sent) {
                    let Incoming::Packet { first, body, .. } = item else {
                        panic!("{case}: {item:?}");
                    };
                    assert_eq!(*first, sent[0], "{case}");
                    assert!(sent.ends_with(body), "{case}: another body");
                    assert_eq!(body.len(), packet_body(sent), "{case}");
                }
                assert_eq!(incoming.len(), sent.len(), "{case}");
                // The last Ping has its Pong: nothing is left to write.
                let last_pong = (pings(stream.len(), lengths) - 1).to_be_bytes();
                let mut heard = Vec::new();
                client.set_nonblocking(true).unwrap();
                let answered = driver.until(PATIENCE, || {
                    let mut part = [0; 256];
                    while let Ok(length @ 1..) = client.read(&mut part) {
                        heard.extend_from_slice(&part[..length]);
                    }
                    heard.ends_with(&last_pong)
                });
                assert!(answered, "{case}: {heard:?}");
                client.set_nonblocking(false).unwrap();
                let pongs = heard.split_off(ANSWER.len());
                assert_eq!(heard, ANSWER.as_bytes(), "{case}");
                connection.close();
                assert!(
                    driver.until(PATIENCE, || connection.is_finished()),
                    "{case}"
                );
                let mut heard = pongs;
                client.read_to_end(&mut heard).unwrap();
                let mut heard = frames(&heard);
                assert_eq!(heard.pop(), Some((CLOSE, vec![0x03, 0xe8])), "{case}");
                assert!(heard.iter().all(|(first, _)| *first == PONG), "{case}");
            }
        }
    }
}

/// The length of the body of `packet`.
fn packet_body(packet: &[u8]) -> usize {
    let header = codec::header(&packet[..packet.len().min(5)], MAX_PACKET_BYTES);
    header.unwrap().unwrap().remaining
}

/// The client reads each packet whole, in binary frames, whatever part of
/// each the socket takes: small ones together, a long one from where it
/// stands, one that expires with the time that it has left.
#[test]
fn the_client_reads_the_packets_in_frames_whatever_the_socket_takes() {
    let long = vec![b'x'; 100_000];
    for most in (1..=12).chain([usize::MAX]) {
        let clock = ticks_of(Arc::new(FakeClock::new(reading(100))));
        let mut bench = Bench::on(socket_pair(), clock).open();
        let (timed, expiry) = timed_frame();
        let mut expected = Vec::new();
        let mut give = |frame: Write| {
            frame.append_to_vec(&mut expected);
            bench.connection.try_send_outgoing(frame).unwrap();
        };
        for payload in [None, None, Some(&long[..900])] {
            give(write(FrameBytes::from_slice(&[0xd0, 0]), payload));
        }
        give(Write {
            expiry: Some(Box::new(expiry)),
            ..write(FrameBytes::from(timed), None)
        });
        for head in [&[0x30, 1, 2][..], &long[..200]] {
            for payload in [5_000, 100_000] {
                let head = FrameBytes::from_slice(head);
                give(write(head, Some(&long[..payload])));
            }
        }
        give(write(FrameBytes::from_slice(&[0xd0, 0]), None));
        bench
            .connection
            .script_writes(&[ScriptedWrite::AtMost(most); 40]);
        let mut client = bench.client.try_clone().unwrap();
        let count = expected.len();
        let reader = std::thread::spawn(move || {
            let mut heard = Vec::new();
            while (frames_so_far(&heard)) < count {
                let mut part = vec![0; 65_536];
                let count = client.read(&mut part).unwrap();
                assert_ne!(count, 0, "the connection ended");
                heard.extend(&part[..count]);
            }
            heard
        });
        let deadline = Instant::now() + PATIENCE;
        while !reader.is_finished() {
            assert!(Instant::now() < deadline, "{most}: packets are missing");
            if !bench.turn().unwrap().progress {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        let heard = frames(&reader.join().unwrap());
        assert!(heard.iter().all(|(first, _)| *first == BINARY), "{most}");
        let data: Vec<_> = heard.iter().flat_map(|(_, data)| data).copied().collect();
        assert!(data == expected, "{most}: another stream");
        // The first three together, and the others alone.
        assert_eq!(heard[0].1.len(), 2 + 2 + 902, "{most}");
        assert_eq!(heard.len(), 7, "{most}");
    }
}

/// The longest packet that the broker sends fits in its frame.
#[test]
fn the_longest_packet_goes_out() {
    let mut bench = Bench::opened();
    let payload = vec![b'x'; MAX_PACKET_BYTES - 5];
    let packet = write(FrameBytes::from_slice(&[0x30, 1, 2, 3, 4]), Some(&payload));
    bench.connection.try_send_outgoing(packet).unwrap();
    let mut client = bench.client.try_clone().unwrap();
    let reader = std::thread::spawn(move || {
        let mut heard = vec![0; HEADER_BYTES + MAX_PACKET_BYTES];
        client.read_exact(&mut heard).unwrap();
        heard
    });
    let deadline = Instant::now() + PATIENCE;
    while !reader.is_finished() {
        assert!(Instant::now() < deadline, "the packet is cut");
        if !bench.turn().unwrap().progress {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let heard = frames(&reader.join().unwrap());
    assert_eq!((heard.len(), heard[0].1.len()), (1, MAX_PACKET_BYTES));
}

/// How many bytes of data are in the whole frames that `bytes` begins with.
fn frames_so_far(mut bytes: &[u8]) -> usize {
    let mut data = 0;
    while let [_, length, rest @ ..] = bytes {
        let (length, head) = match (*length, rest) {
            (126, [a, b, ..]) => (usize::from(u16::from_be_bytes([*a, *b])), 2),
            (127, _) if rest.len() >= 8 => {
                let length = u64::from_be_bytes(*rest.first_chunk().unwrap());
                (length as usize, 8)
            }
            (126 | 127, _) => break,
            (short, _) => (usize::from(short), 0),
        };
        if rest.len() < head + length {
            break;
        }
        data += length;
        bytes = &rest[head + length..];
    }
    data
}

/// A packet that a write in part has not taken to its last byte is not said
/// written: the header of the frame is no byte of it.
#[test]
fn a_packet_is_said_written_with_its_last_byte() {
    // The header has two bytes, and each packet four.
    for (taken, whole) in [(1, 0), (2, 0), (5, 0), (6, 1), (9, 1)] {
        let mut bench = Bench::opened();
        bench.give(&[0x40, 2, 0, 1]);
        bench.give(&[0x40, 2, 0, 2]);
        bench
            .connection
            .script_writes(&[ScriptedWrite::AtMost(taken), ScriptedWrite::WouldBlock]);
        bench.turn().unwrap();
        let (connection, heard) = bench.end("cancelled");
        assert_eq!(heard.len(), taken, "nothing follows a part of a frame");
        let mut written = Vec::new();
        connection.drain_written(&mut written, 8);
        let said: Vec<_> = written
            .iter()
            .map(|w| matches!(w, Written::Complete { bytes: 4, .. }))
            .collect();
        assert_eq!(said, [whole > 0, false], "{taken} bytes: {written:?}");
    }
}

/// The broker counts what it carries of MQTT: neither the frames, nor the
/// request and its answer, nor a Ping and its Pong.
#[test]
fn the_traffic_is_that_of_the_packets() {
    let mut bench = Bench::opened();
    assert_eq!(bench.scratch.traffic, Traffic::default());
    let received = [packet(0x30, 200), packet(0xc0, 0), packet(0x30, 5_000)].concat();
    let (first, rest) = received.split_at(7);
    bench.say([frame(0x02, first), frame(PING, b"ping"), frame(0x80, rest)].concat());
    bench.run().unwrap();
    let mut traffic = Traffic {
        bytes_received: received.len() as u64,
        packets_received: 3,
        ..Traffic::default()
    };
    assert_eq!(frames(&bench.hears(6)), [(PONG, b"ping".to_vec())]);
    assert_eq!(bench.scratch.traffic, traffic);
    // Alone, each behind a header of another length; then in one frame.
    let long = vec![b'x'; 70_000];
    for (packets, header) in [
        (&[(4, 0)][..], 2),
        (&[(5, 100)], 2),
        (&[(5, 5_000)], 4),
        (&[(6, 70_000)], 10),
        (&[(4, 0), (5, 100), (5, 200)], 4),
    ] {
        let mut all = 0;
        for &(head, payload) in packets {
            let mut bytes = vec![0; head];
            bytes[0] = if payload > 0 { 0x30 } else { 0x40 };
            let payload = (payload > 0).then(|| &long[..payload]);
            let frame = write(FrameBytes::from(bytes), payload);
            all += frame.total_len();
            traffic.sent(frame.total_len(), payload.map(<[u8]>::len));
            bench.connection.try_send_outgoing(frame).unwrap();
        }
        bench.run().unwrap();
        let heard = bench.hears(header + all);
        assert_eq!(frames(&heard).len(), 1, "{packets:?}");
        assert_eq!(bench.scratch.traffic, traffic, "{packets:?}");
    }
}

/// A message that expires before the first byte of its frame leaves nothing
/// on the wire, not even the header.
#[test]
fn a_message_that_expires_first_leaves_no_byte() {
    let clock = ticks_of(Arc::new(FakeClock::new(reading(5_000_000_000))));
    let mut bench = Bench::on(socket_pair(), clock).open();
    let (timed, expiry) = timed_frame();
    bench
        .connection
        .try_send_outgoing(Write {
            expiry: Some(Box::new(expiry)),
            ..write(FrameBytes::from(timed), None)
        })
        .unwrap();
    bench.give(&[0xd0, 0]);
    bench.run().unwrap();
    let mut written = Vec::new();
    bench.connection.drain_written(&mut written, 8);
    assert!(
        matches!(
            written[..],
            [Written::NotStarted { .. }, Written::Complete { .. }]
        ),
        "{written:?}"
    );
    assert_eq!(bench.hears(4), [BINARY, 2, 0xd0, 0]);
}

/// A message at QoS 1 that expires before its first byte gives its Packet
/// Identifier to the next one, whatever header was before it.
#[test]
fn an_exchange_that_expires_first_frees_its_identifier() {
    for topic in [1, 200, 65_535] {
        let clock = ticks_of(Arc::new(FakeClock::new(reading(5_000_000_000))));
        let mut bench = Bench::on(socket_pair(), clock).open();
        bench.connection.run_exchanges(codec::Version::V5, 1);
        for message in [
            message(1, Qos::AtLeastOnce, topic, true),
            message(2, Qos::AtLeastOnce, 1, false),
        ] {
            bench.connection.try_send_outgoing(message).unwrap();
        }
        bench.run().unwrap();
        let next = b"\x82\x0c\x32\x0a\x00\x01t\x00\x01\x00\x00\x00\x00\x02";
        assert_eq!(bench.hears(next.len()), next, "a topic of {topic} bytes");
    }
}

/// The Pong waits for the end of the packet in progress and goes before the
/// next one. The last Ping has its answer; those before it, whose Pong had
/// not left, need none (RFC 6455, section 5.5.3). The output lane counts its
/// own frames only.
#[test]
fn a_pong_goes_between_two_packets_and_only_the_last_one_waits() {
    let mut bench = Bench::opened();
    bench.give(&[0x40, 2, 0, 1]);
    bench.connection.script_writes(&[
        ScriptedWrite::AtMost(3),
        ScriptedWrite::WouldBlock,
        ScriptedWrite::WouldBlock,
    ]);
    bench.turn().unwrap();
    bench.say([frame(PING, b"first"), frame(PING, b"last")].concat());
    bench.turn().unwrap();
    bench.give(&[0x40, 2, 0, 2]);
    assert_eq!(bench.connection.output_progress().written, 0);
    // The rest of the packet leaves, and one byte of the Pong.
    bench.connection.script_writes(&[
        ScriptedWrite::AtMost(3),
        ScriptedWrite::AtMost(1),
        ScriptedWrite::WouldBlock,
    ]);
    let turn = bench.turn().unwrap();
    assert!(!turn.settled, "{turn:?}");
    assert_eq!(bench.connection.output_progress().written, 1);
    bench.run().unwrap();
    assert_eq!(bench.connection.output_progress().written, 2);
    let heard = bench.hears(6 + 6 + 6);
    let expected = [
        (BINARY, vec![0x40, 2, 0, 1]),
        (PONG, b"last".to_vec()),
        (BINARY, vec![0x40, 2, 0, 2]),
    ];
    assert_eq!(frames(&heard), expected);
}

/// The end of a connection in the middle of a Pong reports no packet lost.
#[test]
fn a_pong_that_has_not_left_is_nobodys_loss() {
    let mut bench = Bench::opened();
    bench.say(frame(PING, b"ping"));
    bench
        .connection
        .script_writes(&[ScriptedWrite::AtMost(1), ScriptedWrite::WouldBlock]);
    // One turn reads the Ping, and the next one begins to answer it.
    bench.turn().unwrap();
    bench.turn().unwrap();
    let (connection, heard) = bench.end("cancelled");
    assert_eq!(heard, [PONG]);
    let mut written = Vec::new();
    connection.drain_written(&mut written, 8);
    assert!(written.is_empty(), "{written:?}");
}

/// A Ping that a turn left behind its last packet is answered with no other
/// byte from the client.
#[test]
fn a_ping_behind_the_last_packet_of_a_turn_is_answered() {
    let mut bench = Bench::opened();
    let packets = packet(0xc0, 0).repeat(INPUT_SLOTS);
    bench.say([frame(BINARY, &packets), frame(PING, b"ping")].concat());
    assert!(bench.turn().unwrap().progress);
    assert_eq!(bench.given().len(), INPUT_SLOTS);
    assert!(bench.task.leftover.is_some(), "set-up: the Ping was read");
    let turn = bench.turn().unwrap();
    assert!(turn.progress && !turn.settled, "{turn:?}");
    bench.run().unwrap();
    assert_eq!(frames(&bench.hears(6)), [(PONG, b"ping".to_vec())]);
}

/// The Close of the client ends its input, behind the packets that came
/// before it. What the core still has to say goes out, then the answer: the
/// same status, and nothing after it.
#[test]
fn a_close_ends_the_input_and_is_answered_last() {
    for (close, answer) in [
        (&b"\x03\xe9going"[..], vec![0x03, 0xe9]),
        (&[][..], Vec::new()),
    ] {
        let mut bench = Bench::opened();
        let disconnect = frame(BINARY, &[0xe0, 0]);
        bench.say([disconnect, frame(CLOSE, close), frame(BINARY, &[0xc0, 0])].concat());
        bench.run().unwrap();
        assert_eq!(bench.given(), ["0xe0", "ws_close"]);
        bench.give(&[0x40, 2, 0, 1]);
        bench.run().unwrap();
        let (_, heard) = bench.end("cancelled");
        let expected = [(BINARY, vec![0x40, 2, 0, 1]), (CLOSE, answer)];
        assert_eq!(frames(&heard), expected);
    }
}

/// A Close in the middle of a packet cuts it, as the end of the stream does.
#[test]
fn a_close_inside_a_packet_cuts_it() {
    let mut bench = Bench::opened();
    bench.say([frame(BINARY, &[0x30, 9, 0]), frame(CLOSE, b"")].concat());
    bench.run().unwrap();
    assert_eq!(bench.given(), ["truncated_packet"]);
}

/// The broker says a normal end when it ends the connection with all its
/// packets written, and nothing else in any other case: the client then sees
/// a connection that broke.
#[test]
fn the_broker_says_a_normal_end_only_when_all_has_left() {
    let normal = [(CLOSE, vec![0x03, 0xe8])];
    let (_, heard) = Bench::opened().end("cancelled");
    assert_eq!(frames(&heard), normal);
    let (_, heard) = Bench::opened().end("write_timeout");
    assert!(heard.is_empty(), "{heard:02x?}");
    let bench = Bench::opened();
    bench.give(&[0xd0, 0]);
    let (_, heard) = bench.end("cancelled");
    assert!(heard.is_empty(), "a packet had not left: {heard:02x?}");
    let mut bench = Bench::on(socket_pair(), system());
    bench.say(EXAMPLE);
    bench.turn().unwrap();
    let (_, heard) = bench.end("cancelled");
    assert!(heard.is_empty(), "the answer had not left: {heard:02x?}");
    let (_, heard) = Bench::on(socket_pair(), system()).end("cancelled");
    assert!(heard.is_empty(), "no request came: {heard:02x?}");
}

/// The last bytes that the socket does not take at once leave when it takes
/// more, whichever side closes first.
#[test]
fn a_close_that_the_socket_takes_in_parts_is_read_whole() {
    use ScriptedWrite::{AtMost, Interrupted, WouldBlock};
    for client_closes in [true, false] {
        for script in [
            &[Interrupted][..],
            &[WouldBlock],
            &[AtMost(1), WouldBlock],
            &[AtMost(3), Interrupted, WouldBlock],
        ] {
            let mut bench = Bench::opened();
            if client_closes {
                bench.say(frame(CLOSE, &1001_u16.to_be_bytes()));
                bench.run().unwrap();
            }
            bench.connection.script_writes(script);
            bench.connection.close();
            let waits = script.iter().any(|write| matches!(write, WouldBlock));
            if waits {
                let turn = bench.turn().unwrap();
                assert!(!turn.progress && turn.deadline.is_some(), "{turn:?}");
            }
            assert_eq!(bench.turn().unwrap_err(), "cancelled");
            let (_, heard) = bench.end("cancelled");
            let status: u16 = if client_closes { 1001 } else { 1000 };
            let close = (CLOSE, status.to_be_bytes().to_vec());
            assert_eq!(frames(&heard), [close], "{script:?}");
        }
    }
}

/// They have a time, and what the socket has not taken then is never sent.
#[test]
fn a_close_that_the_socket_does_not_take_has_a_time() {
    let mut bench = Bench::opened();
    let mut script = vec![ScriptedWrite::WouldBlock; 3];
    script[0] = ScriptedWrite::AtMost(1);
    bench.connection.script_writes(&script);
    let began = Instant::now();
    bench.connection.close();
    let until = bench.turn().unwrap().deadline.unwrap();
    assert!(until >= began + LAST_BYTES_TIMEOUT);
    assert!(until <= Instant::now() + LAST_BYTES_TIMEOUT);
    std::thread::sleep(until.saturating_duration_since(Instant::now()));
    assert_eq!(bench.turn().unwrap_err(), "cancelled");
    let (_, heard) = bench.end("cancelled");
    assert_eq!(heard.len(), 1);
}

/// A frame that the protocol does not allow ends the connection, with the
/// status that says why, behind the packets that came before it. Text ends it
/// too: MQTT is in binary frames only (MQTT-6.0.0-1).
#[test]
fn a_fault_ends_the_connection_with_its_status() {
    for (fault, code, status) in [
        (frame(0x81, &[0xc0, 0]), "ws_text_frame", 1003_u16),
        (vec![BINARY, 2, 0xc0, 0], "ws_unmasked_frame", 1002),
        (frame(0xc2, &[0xc0, 0]), "ws_protocol_error", 1002),
        (
            vec![BINARY, 0xfe, 0, 2, 0, 0, 0, 0, 0xc0, 0],
            "ws_invalid_length",
            1002,
        ),
    ] {
        let mut bench = Bench::opened();
        bench.say([frame(BINARY, &[0x30, 0]), fault].concat());
        assert_eq!(bench.run(), Err(code));
        assert_eq!(bench.given(), ["0x30"], "{code}");
        let (_, heard) = bench.end(code);
        assert_eq!(frames(&heard), [(CLOSE, status.to_be_bytes().to_vec())]);
    }
}

/// A request that is refused has its answer, whole, and then the end. The core
/// is given nothing.
#[test]
fn a_request_that_is_refused_is_answered_and_ended() {
    let mut bench = Bench::on(socket_pair(), system());
    bench.say(EXAMPLE.replace(": mqtt\r\n", ": mqttv3.1\r\n"));
    assert_eq!(bench.run(), Err("ws_subprotocol"));
    assert_eq!(bench.given(), [""; 0]);
    let (_, heard) = bench.end("ws_subprotocol");
    let heard = String::from_utf8(heard).unwrap();
    assert!(heard.starts_with("HTTP/1.1 400 Bad Request\r\n"), "{heard}");
    assert!(heard.ends_with("offer the WebSocket subprotocol mqtt.\r\n"));
}

/// The transport hears a client by its packets. Neither its request nor a
/// Ping is one: a client that sends only Pings is silent, and its Keep Alive
/// ends it (MQTT-3.1.2-22).
#[test]
fn a_ping_is_not_heard() {
    let mut bench = Bench::opened();
    let silent = bench.connection.heard_mark();
    assert_eq!(silent, 0);
    bench.say(frame(PING, b"here"));
    bench.run().unwrap();
    assert_eq!(bench.connection.heard_mark(), silent);
    bench.say(frame(BINARY, &[0xc0, 0]));
    bench.run().unwrap();
    assert_ne!(bench.connection.heard_mark(), silent);
}

/// Nor is it once the broker, late, has stopped reading: only the bytes of
/// packets give a client its time again.
#[test]
fn a_ping_behind_a_stopped_input_is_not_heard() {
    let (ping, pingreq) = (frame(PING, b"here"), frame(BINARY, &[0xc0, 0]));
    for (said, is_heard) in [
        (ping.clone(), false),
        (pingreq.clone(), true),
        ([ping, pingreq].concat(), true),
    ] {
        let mut bench = Bench::opened();
        bench.say(frame(BINARY, &[0xc0, 0].repeat(INPUT_SLOTS + 1)));
        bench.run().unwrap();
        assert!(bench.connection.leaves_unread(), "set-up");
        assert!(bench.task.leftover.is_none(), "set-up: all is framed");
        let before = bench.connection.heard_mark();
        bench.say(&said);
        bench.run().unwrap();
        assert_eq!(bench.connection.heard_mark(), before);
        assert_eq!(bench.given().len(), INPUT_SLOTS);
        bench.run().unwrap();
        assert!(!bench.connection.leaves_unread());
        assert!(!bench.connection.may_hold_input(), "all is read");
        let heard = bench.connection.heard_mark() != before;
        assert_eq!(heard, is_heard, "{said:02x?}");
    }
}

/// A turn that reads only frames with nothing in them ends as another does,
/// for their headers are what the socket gave, and its task comes back.
#[test]
fn empty_frames_end_a_turn_as_packets_do() {
    let mut bench = Bench::on(pair(), system()).open();
    let empty = frame(BINARY, &[]);
    let flood = empty.repeat(PLENTY / empty.len());
    let before = bench.connection.output_progress().received;
    let mut client = bench.client.try_clone().unwrap();
    let sent = flood.clone();
    let sender = std::thread::spawn(move || client.write_all(&sent).unwrap());
    arrived(&bench.connection.core.stream, flood.len());
    sender.join().unwrap();
    bench.task.readable(false);
    let turn = bench.turn().unwrap();
    assert!(turn.progress && !turn.settled, "{turn:?}");
    let read = (bench.connection.output_progress().received - before) as usize;
    // No packet is in progress: nothing asks for more than one read.
    assert_eq!(read, READ_BUFFER);
    bench.run().unwrap();
    let read = (bench.connection.output_progress().received - before) as usize;
    assert_eq!(read, flood.len());
    bench.say(frame(BINARY, &[0xc0, 0]));
    bench.run().unwrap();
    assert_eq!(bench.given(), ["0xc0"]);
}

/// A client that stops in the header of a frame leaves its connection at rest,
/// without a byte of memory of its own and without a time: it holds what a
/// silent client of plain TCP holds. Its Keep Alive ends it, if it has one.
#[test]
fn a_part_of_a_header_holds_no_more_than_a_silent_client() {
    let mut bench = Bench::opened();
    let long = frame(BINARY, &[0; 70_000]);
    // Every byte of the header but the last.
    for byte in &long[..13] {
        bench.say([*byte]);
        bench.run().unwrap();
        // The turn that finds the socket empty.
        let turn = bench.turn().unwrap();
        assert!(turn.settled && turn.deadline.is_none(), "{turn:?}");
        let task = &bench.task;
        assert!(task.leftover.is_none() && task.parser.partial.is_none());
        let framing = &task.framing;
        assert!(
            matches!(framing.stage, Stage::Open(_)),
            "it keeps no request"
        );
        assert!(framing.answer.is_none() && framing.pong.is_none() && framing.last.is_none());
    }
    // What the connection has for it, at rest or not.
    assert!(size_of::<Framed>() <= 128, "{}", size_of::<Framed>());
}

/// A connection of plain MQTT has nothing for another framing.
#[test]
fn a_plain_connection_pays_nothing_for_frames() {
    assert_eq!(size_of::<Plain>(), 0);
}

/// `packet` in frames of `length` bytes of data, each with its header.
pub(super) fn cut(packet: &[u8], length: usize) -> Vec<u8> {
    (packet.chunks(length))
        .flat_map(|part| frame(BINARY, part))
        .collect()
}

/// The headers of the frames count while the broker holds them, and take no
/// memory after: whatever the frames, a packet waits for room as another one
/// does, and comes to its end once it has some.
#[test]
fn a_packet_in_small_frames_waits_for_room_and_comes_to_its_end() {
    const LENGTH: usize = 40_000;
    for data in [1, 4, 100] {
        let (limits, room) = limits(50_000);
        let [mut full, mut waits] = [(); 2].map(|()| Bench::in_room(&limits).open());
        full.say(frame(BINARY, &whole(45_000)));
        full.run().unwrap();
        waits.say(cut(&whole(LENGTH), data));
        waits.run().unwrap();
        assert!(room.is_short());
        // It has read ahead, for nobody waited yet.
        let held = waits.task.core.held();
        assert!(
            held.read <= READ_BUFFER && held.room == 0,
            "{data}: {held:?}"
        );
        assert_eq!(waits.task.parser.deadline(), None, "{data}");
        assert_eq!(waits.given(), [""; 0], "{data}");

        full.connection.settle_input(45_004, Owes::Nothing);
        assert_eq!(waits.task.core.held().room, LENGTH + 4, "{data}");
        let mut turns = 0;
        while waits.turn().unwrap().progress {
            let held = waits.task.core.held();
            assert!(held.read <= LENGTH + READ_BUFFER, "{data}: {held:?}");
            turns += 1;
        }
        assert!(turns < 1_000, "{data}: {turns} turns");
        assert_eq!(waits.given(), ["0x30"], "{data}");
        assert_eq!(room.count(), LENGTH + 4 - OWN, "{data}");
    }
}

/// While the room is short, a client that cuts its packets into small frames
/// reads ahead no further than another one, headers included, and still has its
/// short packets read.
#[test]
fn small_frames_take_no_more_than_their_own_while_the_room_is_short() {
    let (limits, room) = limits(50_000);
    let [mut full, mut waits, mut long, mut short] =
        [(); 4].map(|()| Bench::in_room(&limits).open());
    full.say(frame(BINARY, &whole(45_000)));
    full.run().unwrap();
    waits.say(frame(BINARY, &whole(40_000)));
    waits.run().unwrap();
    assert!(room.is_short());
    let before = room.count();
    long.say(cut(&whole(10_000), 1));
    long.run().unwrap();
    let held = long.task.core.held();
    assert!(held.read <= OWN && held.room == 0, "{held:?}");
    short.say(cut(&whole(1_500), 1));
    short.run().unwrap();
    assert_eq!(short.given(), ["0x30"]);
    assert_eq!(room.count(), before);
    for none in [&waits, &long] {
        assert_eq!(none.given(), [""; 0]);
    }
}

/// The request holds memory before the CONNECT: it takes the room of the
/// CONNECTs as one of them does, and whoever would pass it is closed.
#[test]
fn a_request_takes_the_room_of_a_connect() {
    const HELD: usize = 4_096 - OWN;
    let lines = "Cookie: x\r\n".repeat(270);
    let request = EXAMPLE.replacen("\r\n", &format!("\r\n{lines}"), 1);
    assert!((OWN + 1..4_096).contains(&request.len()));
    let (begun, rest) = request.split_at(OWN + 1);
    // Two of the longest packets, that is less than three of these requests.
    let (limits, room) = limits_for(20_000, 3_000);
    let [mut one, mut two, mut last] = [(); 3].map(|()| Bench::in_room(&limits));
    for (begins, before) in [(&mut one, 0), (&mut two, HELD)] {
        begins.say(begun);
        begins.run().unwrap();
        assert_eq!(room.connects(), before + HELD);
    }
    last.say(begun);
    assert_eq!(last.run(), Err("connect_room_full"));
    last.end("connect_room_full");
    assert_eq!(room.connects(), 2 * HELD);

    // Answered, it holds nothing; what it had is there for the CONNECT.
    one.say(rest);
    one.run().unwrap();
    assert_eq!(one.hears(ANSWER.len()), ANSWER.as_bytes());
    one.say(frame(BINARY, &connect(100)));
    one.run().unwrap();
    assert_eq!(one.given(), ["0x10"]);
    one.connection.open_input(102);
    assert_eq!(room.connects(), HELD);
    two.end("cancelled");
    assert_eq!(room.connects(), 0);
}
