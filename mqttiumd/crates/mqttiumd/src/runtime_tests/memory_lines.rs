//! The messages at QoS 1 and 2 of sessions that end with their connection, kept
//! in memory (`Owner::set_memory_lines`), from a client to the others.
use super::*;
use crate::auth::acl::{AclPolicy, AclRules};
use crate::mono::Frozen;
use crate::net::reactor::{InlinePool, Reactors};
use mqttiumd_contract::live::Held;
use std::io::ErrorKind;
use std::net::{Shutdown, TcpStream};

/// What a client is sent before it acknowledges some.
const WINDOW: u16 = 8;
/// The room of the messages, but where a test wants less.
const ROOM: u64 = 1 << 20;
const TOPIC: u8 = b'a';

trait Stream: Read + Write {}
impl<T: Read + Write> Stream for T {}

/// How the broker serves the connections of a test.
enum Served {
    /// The I/O threads that the process shares.
    Threads,
    /// The thread of the coordinator, which is that of the test.
    Owner(InlinePool),
    Tls,
}

struct Client {
    generation: ConnectionGeneration,
    stream: Box<dyn Stream>,
    socket: TcpStream,
    /// What it has read and is not a whole packet yet.
    read: Vec<u8>,
    /// The packets that it has read and not looked at yet.
    packets: VecDeque<(u8, Vec<u8>)>,
    published: u16,
}

struct Bench<'a, 'b> {
    runtime: &'a mut Runtime<'b>,
    directory: &'a Path,
    served: Served,
}

fn with_bench(served: Served, room: u64, test: impl FnOnce(&mut Bench<'_, '_>)) {
    with_runtime(1024, |runtime, directory| {
        runtime.owner.set_memory_lines(room);
        test(&mut Bench {
            runtime,
            directory,
            served,
        });
    });
}

impl Bench<'_, '_> {
    fn turn(&mut self) {
        pump(self.runtime);
        self.runtime.look_for_room();
        if let Served::Owner(pool) = &self.served {
            pool.pass(Duration::ZERO);
        }
    }

    /// `time` passes for the coordinator, which goes on, while the transports do
    /// all that they can.
    fn passes(&mut self, clock: &Frozen, time: Duration) {
        const STEP: Duration = Duration::from_millis(100);
        for _ in 0..time.div_duration_f32(STEP) as u32 {
            clock.advance(STEP);
            self.turn();
            self.until(|bench| {
                let mut peers = bench.runtime.peers.values();
                peers.all(|peer| peer.io.sleeps_for_test())
            });
        }
    }

    /// How many packets wait for the memory of the messages.
    fn waiting(&self) -> usize {
        self.runtime.deferred_inputs.publisher_packets()
    }

    fn until(&mut self, condition: impl Fn(&Self) -> bool) {
        let deadline = Instant::now() + PATIENCE;
        while !condition(self) {
            assert!(Instant::now() < deadline, "{}", self.runtime.rest_report());
            self.turn();
        }
    }

    /// A new client of a session that ends as `expiry` says.
    fn client(&mut self, name: &[u8], expiry: SessionExpiry) -> Client {
        let runtime = &mut *self.runtime;
        let (generation, stream, socket): (_, Box<dyn Stream>, _) = match &self.served {
            Served::Threads => {
                let (generation, stream) = peer(runtime);
                let socket = stream.try_clone().unwrap();
                (generation, Box::new(stream), socket)
            }
            Served::Owner(pool) => {
                let (generation, _) = peer(runtime);
                let (stream, server) = test_connection();
                let io = net::spawn_with_ready_on(
                    &pool.0,
                    server,
                    runtime.clock.clone(),
                    runtime.wake.clone(),
                    (runtime.ready_peers.clone(), generation.get()),
                    runtime.system_clock,
                )
                .unwrap();
                let peer = runtime.peers.get_mut(&generation).unwrap();
                let before = std::mem::replace(&mut peer.io, io);
                before.close();
                runtime.retiring.push(before);
                let socket = stream.try_clone().unwrap();
                (generation, Box::new(stream), socket)
            }
            Served::Tls => {
                let (generation, stream) = tls_test_peer(runtime, self.directory);
                let socket = stream.sock.try_clone().unwrap();
                (generation, Box::new(stream), socket)
            }
        };
        let connect = codec::Connect {
            clean_start: true,
            expiry,
            receive_maximum: WINDOW,
            keep_alive: 0,
            ..connect_packet(name)
        };
        runtime.connect(generation, connect).unwrap();
        (socket.set_read_timeout(Some(Duration::from_millis(1)))).unwrap();
        let mut client = Client {
            generation,
            stream,
            socket,
            read: Vec::new(),
            packets: VecDeque::new(),
            published: 0,
        };
        client.reads(self, 0x20);
        client
    }

    /// The same, subscribed to `TOPIC` at `qos`.
    fn reader(&mut self, name: &[u8], expiry: SessionExpiry, qos: u8) -> Client {
        let mut client = self.client(name, expiry);
        client.sends(&[0x82, 7, 0, 1, 0, 0, 1, TOPIC, qos]);
        client.reads(self, 0x90);
        client
    }

    /// The details of the records of `kind`.
    fn records(&self, kind: &str) -> Vec<serde_json::Value> {
        let records = journal_records(self.directory).into_iter();
        records
            .filter(|record| record["kind"] == kind)
            .map(|record| record["details"].clone())
            .collect()
    }
}

impl Client {
    fn sends(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
        self.stream.flush().unwrap();
    }

    /// The next packet of `kind`.
    fn reads(&mut self, bench: &mut Bench<'_, '_>, kind: u8) -> Vec<u8> {
        let deadline = Instant::now() + PATIENCE;
        loop {
            if let Some(at) = self.packets.iter().position(|one| one.0 == kind) {
                return self.packets.remove(at).unwrap().1;
            }
            assert!(
                Instant::now() < deadline,
                "no packet {kind:x}; {}",
                bench.runtime.rest_report()
            );
            bench.turn();
            self.takes_what_is_there();
        }
    }

    fn takes_what_is_there(&mut self) {
        let mut some = [0; 4096];
        match self.stream.read(&mut some) {
            Ok(0) => panic!("the broker closed the connection"),
            Ok(count) => self.read.extend(&some[..count]),
            Err(error) => assert!(matches!(
                error.kind(),
                ErrorKind::WouldBlock | ErrorKind::TimedOut
            )),
        }
        while let Some((head, length)) = self.header()
            && let Some(body) = self.read.get(head..head + length)
        {
            let packet = (self.read[0], body.to_vec());
            self.read.drain(..head + length);
            self.packets.push_back(packet);
        }
    }

    /// The bytes of the fixed header of what it has read, and its Remaining Length.
    fn header(&self) -> Option<(usize, usize)> {
        let mut length = 0;
        for at in 1..5 {
            let byte = usize::from(*self.read.get(at)?);
            length |= (byte & 0x7f) << (7 * (at - 1));
            if byte < 0x80 {
                return Some((at + 1, length));
            }
        }
        panic!("a Remaining Length has 4 bytes at most")
    }

    /// Sends its next message, whose payload begins with its number. Returns its
    /// Packet Identifier.
    fn sends_next(&mut self, qos: u8, length: usize) -> [u8; 2] {
        self.published += 1;
        let id = self.published.to_be_bytes();
        let mut payload = vec![0; length];
        payload[..2].copy_from_slice(&id);
        let head = [
            0x30 | qos << 1,
            6 + length as u8,
            0,
            1,
            TOPIC,
            id[0],
            id[1],
            0,
        ];
        self.sends(&[&head[..], &payload].concat());
        id
    }

    /// Publishes its next message, and goes on once it is acknowledged.
    fn publishes(&mut self, bench: &mut Bench<'_, '_>, qos: u8, length: usize) {
        let id = self.sends_next(qos, length);
        if qos == 1 {
            assert_eq!(self.reads(bench, 0x40)[..2], id);
        } else {
            assert_eq!(self.reads(bench, 0x50)[..2], id);
            self.sends(&[0x62, 2, id[0], id[1]]);
            assert_eq!(self.reads(bench, 0x70)[..2], id);
        }
    }

    /// Publishes until a message of its own waits for memory.
    fn fills(&mut self, bench: &mut Bench<'_, '_>) {
        let before = bench.waiting();
        while bench.waiting() == before {
            assert!(self.published < 60, "the memory is never full");
            let id = self.sends_next(1, 100);
            let deadline = Instant::now() + PATIENCE;
            while bench.waiting() == before && self.packets.is_empty() {
                assert!(Instant::now() < deadline, "{}", bench.runtime.rest_report());
                bench.turn();
                self.takes_what_is_there();
            }
            if let Some((_, puback)) = self.packets.pop_front() {
                assert_eq!(puback[..2], id);
            }
        }
    }

    /// The broker has taken all that it sent before, but what waits.
    fn pings(&mut self, bench: &mut Bench<'_, '_>) {
        self.sends(&[0xc0, 0]);
        self.reads(bench, 0xd0);
    }

    /// Reads the next message, sent at `qos`, and ends its exchange. Returns its
    /// number.
    fn takes(&mut self, bench: &mut Bench<'_, '_>, qos: u8) -> u16 {
        let body = self.reads(bench, 0x30 | qos << 1);
        let id = [body[3], body[4]];
        if qos == 1 {
            self.sends(&[0x40, 2, id[0], id[1]]);
        } else {
            self.sends(&[0x50, 2, id[0], id[1]]);
            assert_eq!(self.reads(bench, 0x62)[..2], id);
            self.sends(&[0x70, 2, id[0], id[1]]);
        }
        u16::from_be_bytes([body[6], body[7]])
    }
}

const ENDS: SessionExpiry = SessionExpiry::OnDisconnect;

/// More messages than the readers have a window for, and than their connections
/// are given ahead: each reader has a window full of them, then all, in their
/// order. One whose session lasts has them from the store meanwhile.
fn messages_reach_their_readers(served: Served, lasting: bool) {
    const COUNT: u16 = 130;
    with_bench(served, ROOM, |bench| {
        let mut readers = vec![
            (bench.reader(b"once", ENDS, 1), 1),
            (bench.reader(b"twice", ENDS, 2), 2),
        ];
        if lasting {
            readers.push((bench.reader(b"lasting", SessionExpiry::Never, 1), 1));
        }
        for (at, (reader, _)) in readers.iter().enumerate() {
            let runs = bench.runtime.owner.runs_exchanges(reader.generation);
            assert_eq!(runs, (at < 2).then_some(WINDOW));
        }
        let mut publisher = bench.client(b"publisher", ENDS);
        for _ in 0..COUNT {
            publisher.publishes(bench, 2, 2);
        }
        for (reader, qos) in &mut readers {
            for number in 1..=COUNT {
                assert_eq!(reader.takes(bench, *qos), number);
            }
        }
        bench.until(|bench| bench.runtime.owner.memory_lines_taken() == Held::default());
        let written = |bench: &Bench<'_, '_>| {
            let mut written = bench.records("frame_written");
            written.retain(|record| record["packet_kind"] == "PUBLISH");
            written
        };
        let all = readers.len() * usize::from(COUNT);
        bench.until(|bench| written(bench).len() == all);
        assert!((written(bench).iter()).all(|record| record["qos"].is_null()));
        assert!(bench.records("qos0_dropped").is_empty());
        assert!(bench.records("session_queue_dropped").is_empty());
    });
}

#[test]
fn messages_in_memory_reach_their_readers_through_the_io_threads() {
    messages_reach_their_readers(Served::Threads, false);
}

#[test]
fn messages_in_memory_reach_their_readers_from_the_coordinator() {
    messages_reach_their_readers(Served::Owner(Reactors::inline_for_test()), false);
}

#[test]
fn messages_in_memory_reach_their_readers_under_tls() {
    messages_reach_their_readers(Served::Tls, false);
}

#[test]
fn messages_in_memory_reach_their_readers_beside_a_session_that_lasts() {
    messages_reach_their_readers(Served::Threads, true);
}

/// The copies that a SUBSCRIBE makes come from the store, at the QoS of their
/// message, before what is published after it.
#[test]
fn the_copies_of_retained_messages_come_before_what_follows() {
    with_bench(Served::Threads, ROOM, |bench| {
        let mut publisher = bench.client(b"publisher", ENDS);
        let mut reader = bench.client(b"reader", ENDS);
        for (qos, name) in [(1, b'b'), (0, b'c'), (2, b'd')] {
            let id: &[u8] = if qos == 0 { &[] } else { &[0, 9] };
            let head = [0x31 | qos << 1, 5 + id.len() as u8, 0, 1, name];
            publisher.sends(&[&head[..], id, &[0, name]].concat());
            if qos == 1 {
                publisher.reads(bench, 0x40);
            } else if qos == 2 {
                publisher.reads(bench, 0x50);
                publisher.sends(&[0x62, 2, 0, 9]);
                publisher.reads(bench, 0x70);
            }
        }
        reader.sends(&[0x82, 7, 0, 1, 0, 0, 1, b'#', 2]);
        reader.reads(bench, 0x90);
        for _ in 0..40 {
            publisher.publishes(bench, 1, 2);
        }
        // With RETAIN, at QoS 1 and 2, then those that follow.
        let one = reader.reads(bench, 0x33);
        assert_eq!((one[2], &one[6..]), (b'b', &b"b"[..]));
        let two = reader.reads(bench, 0x35);
        assert_eq!((two[2], &two[6..]), (b'd', &b"d"[..]));
        // Its connection runs the exchanges of both kinds, in one window.
        let mut ids = vec![one[3..5].to_vec(), two[3..5].to_vec()];
        for number in 1..=WINDOW - 2 {
            let live = reader.reads(bench, 0x32);
            assert_eq!(live[6..], number.to_be_bytes());
            ids.push(live[3..5].to_vec());
        }
        for (at, id) in ids.iter().enumerate() {
            assert!(!ids[..at].contains(id), "{ids:?}");
            let kind = if at == 1 { 0x50 } else { 0x40 };
            reader.sends(&[kind, 2, id[0], id[1]]);
        }
        reader.reads(bench, 0x62);
        reader.sends(&[0x70, 2, two[3], two[4]]);
        for number in WINDOW - 1..=40 {
            assert_eq!(reader.takes(bench, 1), number);
        }
        let zero = reader.reads(bench, 0x31);
        assert_eq!((zero[2], &zero[4..]), (b'c', &b"c"[..]));
        bench.until(|bench| bench.runtime.owner.memory_lines_taken() == Held::default());
    });
}

/// A client loses the right to read: it has the messages that it was sent, and
/// one record says how many of the others it lost, those that its connection had
/// and those that waited behind.
#[test]
fn a_client_that_may_no_longer_read_loses_what_it_was_not_sent() {
    with_bench(Served::Threads, ROOM, |bench| {
        let mut reader = bench.reader(b"reader", ENDS, 1);
        let mut publisher = bench.client(b"publisher", ENDS);
        for _ in 0..130 {
            publisher.publishes(bench, 1, 2);
        }
        let rules = AclRules::parse(b"topic write a\n").unwrap();
        bench.runtime.swap_access(Arc::new(AclPolicy::new(rules)));
        for number in 1..=WINDOW {
            assert_eq!(reader.takes(bench, 1), number);
        }
        bench.until(|bench| bench.runtime.owner.memory_lines_taken() == Held::default());
        reader.pings(bench);
        assert!(reader.packets.is_empty(), "{:?}", reader.packets);
        let lost = bench.records("delivery_discarded");
        let count = |record: &serde_json::Value| {
            assert_eq!(record["reason"], "access_revoked");
            record["messages"].as_str().unwrap().parse::<u16>().unwrap()
        };
        assert_eq!(lost.iter().map(count).sum::<u16>(), 130 - WINDOW);
    });
}

/// Room for a few messages of 100 bytes more than the window of a client.
const FULL: u64 = 6 << 10;
/// The time that a client has to take something, and a little more.
const LONG: Duration = Duration::from_millis(2_500);

/// A reader that acknowledges nothing gives up what it was not sent once a
/// message has waited for memory, and is told so, though no `max_queued_messages`
/// is set. It keeps its connection, and has the others.
#[test]
fn a_reader_that_acknowledges_nothing_misses_messages_when_memory_lacks() {
    let clock = Frozen::at(Instant::now());
    with_bench(Served::Threads, FULL, |bench| {
        let mut reader = bench.reader(b"reader", ENDS, 1);
        let mut publisher = bench.client(b"publisher", ENDS);
        publisher.fills(bench);
        bench.passes(&clock, LONG / 2);
        assert_eq!(bench.waiting(), 1);
        bench.passes(&clock, LONG);
        publisher.reads(bench, 0x40);
        bench.runtime.flush_queue_dropped().unwrap();
        let records = bench.records("session_queue_dropped");
        let dropped = records.iter().map(|record| record["dropped"].as_u64());
        let lost = publisher.published - 1 - WINDOW;
        assert_eq!(dropped.map(Option::unwrap).sum::<u64>(), u64::from(lost));
        for number in (1..=WINDOW).chain([publisher.published]) {
            assert_eq!(reader.takes(bench, 1), number);
        }
        reader.pings(bench);
        bench.until(|bench| bench.runtime.owner.memory_lines_taken() == Held::default());
    });
}

/// A reader publishes too, and its own message waits for memory. What it
/// acknowledges meanwhile passes: it is not taken for silent, though it is slow,
/// and gets all. Nobody is refused for having waited long.
#[test]
fn puback_passes_a_room_waiting_publish_without_false_silence_drop() {
    let clock = Frozen::at(Instant::now());
    with_bench(Served::Threads, FULL, |bench| {
        let mut reader = bench.reader(b"reader", ENDS, 1);
        let mut publisher = bench.client(b"publisher", ENDS);
        publisher.fills(bench);
        reader.sends_next(1, 100);
        bench.until(|bench| bench.waiting() == 2);
        publisher.pings(bench);
        reader.pings(bench);
        assert_eq!(bench.waiting(), 2);
        for number in (1..=publisher.published).chain([1]) {
            assert_eq!(reader.takes(bench, 1), number);
            reader.pings(bench);
            bench.passes(&clock, LONG / 2);
        }
        for client in [&mut reader, &mut publisher] {
            client.reads(bench, 0x40);
        }
        bench.runtime.flush_queue_dropped().unwrap();
        assert!(bench.records("session_queue_dropped").is_empty());
        bench.until(|bench| bench.runtime.owner.memory_lines_taken() == Held::default());
    });
}

/// A reader reads nothing, and what it was sent takes all the memory: it is
/// closed, not before it had time to read twice. The message then goes to the
/// other one.
#[test]
fn silent_non_reading_receiver_holding_room_is_closed_after_warning() {
    for taken_late in [0, 1 << 20] {
        the_reader_is_closed(taken_late);
    }
}

/// The system may take some bytes more for a reader that reads nothing, at any
/// time, and what is taken gives it more time: `taken_late` bytes are, shortly
/// before it would be closed.
fn the_reader_is_closed(taken_late: usize) {
    let clock = Frozen::at(Instant::now());
    // Its window, and no message more.
    with_bench(Served::Threads, 3_700, |bench| {
        let mut other = bench.reader(b"other", ENDS, 1);
        let mut reader = bench.reader(b"reader", ENDS, 1);
        let generation = reader.generation;
        let io = &bench.runtime.peers[&generation].io;
        // More than the socket buffers of both ends take.
        for _ in 0..16 {
            io.try_send_outgoing(net::Write {
                expiry: None,
                correlation: None,
                bytes: net::FrameBytes::from(vec![0x30; 1 << 20]),
                payload: None,
                report: net::WriteReport::None,
                live: None,
            })
            .unwrap();
        }
        let mut publisher = bench.client(b"publisher", ENDS);
        for number in 1..=WINDOW {
            publisher.publishes(bench, 1, 100);
            assert_eq!(other.takes(bench, 1), number);
        }
        other.pings(bench);
        publisher.sends_next(1, 100);
        bench.until(|bench| bench.waiting() == 1);
        let open = |bench: &Bench<'_, '_>| {
            let peer = bench.runtime.peers.get(&generation);
            peer.is_some_and(|peer| peer.closing().is_none())
        };
        bench.passes(&clock, LONG);
        assert!(open(bench) && bench.waiting() == 1);
        bench.passes(&clock, LONG / 5);
        reader.stream.read_exact(&mut vec![0; taken_late]).unwrap();
        for _ in 0..4 {
            if open(bench) {
                bench.passes(&clock, LONG);
            }
        }
        bench.until(|bench| !open(bench));
        publisher.reads(bench, 0x40);
        assert_eq!(other.takes(bench, 1), WINDOW + 1);
        let closed = bench.records("connection_closed");
        assert_eq!(closed.last().unwrap()["code"], "write_room_needed");
        assert!(bench.records("session_queue_dropped").is_empty());
        bench.until(|bench| bench.runtime.owner.memory_lines_taken() == Held::default());
    });
}

/// The connection of a publisher ends while its message waits: the message is
/// not taken, and holds nobody.
#[test]
fn a_message_that_waits_goes_with_its_publisher() {
    with_bench(Served::Threads, FULL, |bench| {
        let credit = Duration::from_millis(50);
        bench.runtime.limits.settings.bounds.credit = credit;
        bench.runtime.peer_deadlines.bounds.credit = credit;
        let mut reader = bench.reader(b"reader", ENDS, 1);
        let mut publisher = bench.client(b"publisher", ENDS);
        publisher.fills(bench);
        publisher.sends(&[0xe0, 0]);
        bench.until(|bench| !bench.runtime.peers.contains_key(&publisher.generation));
        assert_eq!(bench.waiting(), 0);
        for number in 1..publisher.published {
            assert_eq!(reader.takes(bench, 1), number);
        }
        let mut next = bench.client(b"next", ENDS);
        next.publishes(bench, 1, 100);
        assert_eq!(reader.takes(bench, 1), 1);
    });
}

/// The end of a connection waits for the messages that its client sent before. The
/// last one is long, and waits for memory. What was kept for that client, at its
/// connection or in the core, gives its memory back when the end begins: else the
/// end waits for itself. No time passes here, so nothing that waits is ended by a
/// limit.
#[test]
fn a_client_that_leaves_gives_back_the_memory_that_its_own_message_waits_for() {
    // Its connection is given 100 messages ahead, of 421 bytes each, and has sent
    // 8. More than half of the room is there, or in the core.
    for (kept, room) in [(50, 30_000), (218, 90_000)] {
        for (last, closed) in [(&[][..], false), (&[], true), (&[0xe0, 0], true)] {
            with_bench(Served::Threads, room, |bench| {
                let _clock = Frozen::at(Instant::now());
                let mut other = bench.client(b"other", ENDS);
                other.sends(&[0x82, 7, 0, 1, 0, 0, 1, b'o', 1]);
                other.reads(bench, 0x90);
                let mut both = bench.reader(b"both", ENDS, 1);
                let generation = both.generation;
                for _ in 0..kept {
                    both.sends_next(1, 100);
                    both.reads(bench, 0x40);
                }
                // A payload of 50,000 bytes.
                both.sends(&[0x32, 0xd6, 0x86, 3, 0, 1, b'o', 0xff, 0xff, 0]);
                both.sends(&[7; 50_000]);
                bench.until(|bench| bench.waiting() == 1);
                both.sends(last);
                both.socket.shutdown(Shutdown::Write).unwrap();
                let _open = (!closed).then_some(both);
                bench.until(|bench| !bench.runtime.peers.contains_key(&generation));
                assert_eq!(other.reads(bench, 0x32).len(), 50_006);
                bench.until(|bench| bench.runtime.owner.memory_lines_taken() == Held::default());
            });
        }
    }
}
