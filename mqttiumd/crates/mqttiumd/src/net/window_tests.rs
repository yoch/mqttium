//! The exchanges that a connection runs (`window`): what its client is sent, and
//! what the core hears of it. A client and a connection, turn by turn.

use super::live_tests::{Bench, KEY, ORIGIN, alone, effect, whole};
use super::*;
use mqttiumd_contract::live::{Freed, Held, LiveContent, LiveMessage};
use mqttiumd_contract::message_expiry::{MessageExpiry, MessageTime, NANOS_PER_SECOND};
use mqttiumd_contract::packet::Qos;
use mqttiumd_contract::properties::CopyProperties;
use mqttiumd_contract::window::MOST_SENT;
use std::collections::BTreeMap;
use std::io::Read as _;

/// What three messages of `bytes` give back.
fn three(bytes: u64) -> Held {
    Held {
        bytes: 3 * bytes,
        messages: 3,
        payload: 3 * 4,
    }
}

/// The message `number`, on a topic of `topic` letters. It is received at 100 and
/// expires two seconds later if `expires`.
pub(super) fn message(number: u32, qos: Qos, topic: usize, expires: bool) -> Write {
    let text = "t".repeat(topic);
    let topic = SharedBytes::copy_from(text.as_bytes(), topic).unwrap();
    let payload = SharedBytes::copy_from(&number.to_be_bytes(), 4).unwrap();
    let encoded = codec::encode_live_segments(
        codec::Version::V5,
        qos,
        &topic,
        &payload,
        false,
        expires.then_some(2),
        None,
    )
    .unwrap();
    let live = match qos {
        Qos::AtMostOnce => alone(whole(4)),
        _ => {
            let message = LiveMessage {
                access_revision: 0,
                origin: ORIGIN,
                topic,
                payload: payload.clone(),
                expiry: None,
                properties: CopyProperties::default(),
            };
            LiveFrame::Shared(Arc::new(LiveContent::of_exchanges(message, false)))
        }
    };
    Write {
        correlation: Some((effect(number.into()), KEY)),
        bytes: encoded.header,
        payload: Some(payload),
        expiry: expires.then(|| {
            Box::new(WriteExpiry {
                expiry: MessageExpiry {
                    observed: MessageTime { logical: 100 },
                    interval: 2,
                },
                value_offset: encoded.expiry_value_offset,
                started: false,
            })
        }),
        report: WriteReport::None,
        live: Some(live),
    }
}

/// What the client reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Read {
    Message { number: u32, qos: Qos, id: u16 },
    Pubrel(u16),
}

fn at(number: u32, qos: Qos, id: u16) -> Read {
    Read::Message { number, qos, id }
}

struct Side {
    bench: Bench,
    /// The bytes that the client has read, and those that it has sent.
    read: u64,
    said: u64,
}

impl Side {
    /// A connection that runs the exchanges of a client that takes `size`.
    fn new(size: u16, now: u64) -> Self {
        let bench = Bench::new(now);
        // What it says is in the socket when the write returns.
        bench.peer.set_nodelay(true).unwrap();
        bench.connection.run_exchanges(codec::Version::V5, size);
        Self {
            bench,
            read: 0,
            said: 0,
        }
    }

    fn give(&self, frames: impl IntoIterator<Item = Write>) {
        self.bench.give(frames);
    }

    /// The transport goes on until it has nothing to do, and has read all that
    /// the client has said.
    fn turns(&mut self) {
        while self.bench.turn().unwrap().progress {}
        let received = self.bench.connection.output_progress().received;
        assert_eq!(received, self.said);
    }

    /// What the client is sent, turn after turn.
    fn reads(&mut self) -> Vec<Read> {
        self.turns();
        let sent = self.bench.connection.core.sent.load(Ordering::Relaxed);
        let mut bytes = vec![0; (sent - self.read) as usize];
        self.read = sent;
        self.bench.peer.read_exact(&mut bytes).unwrap();
        let (mut left, mut packets) = (bytes.as_slice(), Vec::new());
        while !left.is_empty() {
            let (first, mut length, mut head) = (left[0], 0usize, 1);
            loop {
                length |= usize::from(left[head] & 0x7f) << (7 * (head - 1));
                head += 1;
                if left[head - 1] & 0x80 == 0 {
                    break;
                }
            }
            let (body, rest) = left[head..].split_at(length);
            packets.push(packet(first, body));
            left = rest;
        }
        packets
    }

    /// How many messages of exchanges have left.
    fn gone(&self) -> u16 {
        self.bench.connection.core.exchanges_gone.gone().messages()
    }

    fn says(&mut self, packet: &[u8]) {
        self.bench.peer.write_all(packet).unwrap();
        self.bench.task.readable(false);
        self.said += packet.len() as u64;
    }

    /// An acknowledgement of `id`, without a reason.
    fn acknowledges(&mut self, first: u8, id: u16) {
        let [high, low] = id.to_be_bytes();
        self.says(&[first, 2, high, low]);
    }

    /// The packets that the core is given.
    fn core_hears(&self) -> Vec<u8> {
        let mut state = self.bench.connection.core.to_core.lock().unwrap();
        (state.incoming.drain(..))
            .map(|item| match item {
                Incoming::Packet { first, .. } => first,
                other => panic!("{other:?}"),
            })
            .collect()
    }
}

fn packet(first: u8, body: &[u8]) -> Read {
    let short = |at: usize| u16::from_be_bytes([body[at], body[at + 1]]);
    if first == 0x62 {
        return Read::Pubrel(short(0));
    }
    assert_eq!(first >> 4, 3, "a PUBLISH");
    let topic = usize::from(short(0));
    assert!(body[2..2 + topic].iter().all(|letter| *letter == b't'));
    let (qos, id) = match first & 0x0f {
        0 => (Qos::AtMostOnce, 0),
        2 => (Qos::AtLeastOnce, short(2 + topic)),
        4 => (Qos::ExactlyOnce, short(2 + topic)),
        other => panic!("{other}"),
    };
    let number = body[body.len() - 4..].try_into().unwrap();
    at(u32::from_be_bytes(number), qos, id)
}

const PUBACK: u8 = 0x40;
const PUBREC: u8 = 0x50;
const PUBCOMP: u8 = 0x70;

/// The client gets as many messages as it takes at a time, and one more for each
/// that it acknowledges, with the identifier that it has given back. The core
/// hears nothing of it.
#[test]
fn a_client_gets_one_message_more_for_each_that_it_acknowledges() {
    for size in [1, 5, MOST_SENT] {
        let mut side = Side::new(size, 100);
        let (size, all) = (u32::from(size), u32::from(size) + 3);
        side.give((0..all).map(|number| message(number, Qos::AtLeastOnce, 1, false)));
        let first: Vec<_> = (0..size)
            .map(|number| at(number, Qos::AtLeastOnce, number as u16 + 1))
            .collect();
        assert_eq!(side.reads(), first);
        for number in size..all {
            let id = (1 + 7 * number % size) as u16;
            side.acknowledges(PUBACK, id);
            assert_eq!(side.reads(), [at(number, Qos::AtLeastOnce, id)]);
        }
        assert_eq!(side.core_hears(), Vec::<u8>::new());
        assert_eq!(side.gone(), all as u16);
    }
}

/// A message at QoS 0 waits for no acknowledgement.
#[test]
fn a_message_at_qos_0_passes_those_that_wait_for_the_client() {
    let mut side = Side::new(1, 100);
    side.give([
        message(1, Qos::AtLeastOnce, 1, false),
        message(2, Qos::ExactlyOnce, 1, false),
        message(3, Qos::AtMostOnce, 1, false),
    ]);
    let passed = [at(1, Qos::AtLeastOnce, 1), at(3, Qos::AtMostOnce, 0)];
    assert_eq!(side.reads(), passed);
    side.acknowledges(PUBACK, 1);
    assert_eq!(side.reads(), [at(2, Qos::ExactlyOnce, 1)]);
}

/// An exchange at QoS 2 keeps its identifier until its PUBCOMP. A PUBREC that
/// comes again asks for its PUBREL again, and one that refuses the message ends
/// the exchange.
#[test]
fn an_exchange_at_qos_2_ends_with_its_pubcomp_or_a_refusal() {
    let mut side = Side::new(1, 100);
    side.give((1..=3).map(|number| message(number, Qos::ExactlyOnce, 200, false)));
    assert_eq!(side.reads(), [at(1, Qos::ExactlyOnce, 1)]);
    for _ in 0..2 {
        side.acknowledges(PUBREC, 1);
        assert_eq!(side.reads(), [Read::Pubrel(1)]);
    }
    side.acknowledges(PUBCOMP, 1);
    assert_eq!(side.reads(), [at(2, Qos::ExactlyOnce, 1)]);
    // With a reason, and an empty list of properties.
    side.says(&[PUBREC, 4, 0, 1, 0x97, 0]);
    assert_eq!(side.reads(), [at(3, Qos::ExactlyOnce, 1)]);
    assert_eq!(side.core_hears(), Vec::<u8>::new());
}

/// The core judges what says nothing of a message of the connection, in its
/// place among the other packets.
#[test]
fn an_acknowledgement_of_no_message_goes_to_the_core() {
    let mut side = Side::new(2, 100);
    side.give([message(1, Qos::AtLeastOnce, 1, false)]);
    assert_eq!(side.reads(), [at(1, Qos::AtLeastOnce, 1)]);
    for (first, id) in [(PUBREC, 1), (PUBACK, 2), (PUBCOMP, 1), (PUBACK, 1)] {
        side.acknowledges(first, id);
    }
    side.says(&[0xc0, 0]);
    // A reason that the protocol does not know.
    side.says(&[PUBACK, 3, 0, 1, 0x42]);
    assert_eq!(side.reads(), []);
    assert_eq!(side.core_hears(), [PUBREC, PUBACK, PUBCOMP, 0xc0, PUBACK]);
}

/// A message that expires before its first byte gives its identifier back: its
/// client has nothing to acknowledge. So does one that expired while it waited.
#[test]
fn a_message_that_expires_frees_its_identifier() {
    let mut side = Side::new(1, 100 + 2 * NANOS_PER_SECOND);
    side.give([
        message(1, Qos::AtLeastOnce, 1, true),
        message(2, Qos::ExactlyOnce, 1, true),
        message(3, Qos::AtLeastOnce, 1, false),
        message(4, Qos::ExactlyOnce, 1, true),
        message(5, Qos::AtLeastOnce, 1, false),
    ]);
    assert_eq!(side.reads(), [at(3, Qos::AtLeastOnce, 1)]);
    assert_eq!(side.gone(), 3);
    side.acknowledges(PUBACK, 1);
    assert_eq!(side.reads(), [at(5, Qos::AtLeastOnce, 1)]);
    assert_eq!(side.gone(), 5);
    assert_eq!(side.bench.reports().len(), 3, "those of the lost ones");
}

/// What waits for a client that ends is lost, with one report each, and gives its
/// memory back.
#[test]
fn what_waits_ends_with_its_connection() {
    let mut side = Side::new(1, 100);
    side.give((1..=3).map(|number| message(number, Qos::AtLeastOnce, 1, false)));
    assert_eq!(side.reads(), [at(1, Qos::AtLeastOnce, 1)]);
    let bench = side.bench;
    bench.connection.close();
    bench.task.finish("cancelled");
    let freed = Freed {
        exchanges: three(whole(4)),
        ..Freed::default()
    };
    assert_eq!(bench.ready.live.freed(), freed);
    assert_eq!(bench.connection.core.exchanges_gone.gone().messages(), 3);
    let mut lost = Vec::new();
    bench.connection.drain_written(&mut lost, 16);
    assert_eq!(lost.len(), 2);
}

/// The rights to read change while messages wait for the client: those that it
/// may no longer read do not come, and give their memory back at once. Those that
/// had an identifier come. The output counts them all in the end, as the core
/// does.
#[test]
fn a_client_gets_nothing_that_waited_and_that_it_may_no_longer_read() {
    let mut side = Side::new(1, 100);
    let topic = |number: u32| 1 + (number as usize) % 2;
    side.give((1..=6).map(|number| message(number, Qos::AtLeastOnce, topic(number), false)));
    assert_eq!(side.reads(), [at(1, Qos::AtLeastOnce, 1)]);
    let connection = &side.bench.connection;
    assert_eq!(connection.judge_exchanges(|_| true), 0);
    assert_eq!(connection.judge_exchanges(|topic| topic == b"t"), 2);
    // The one that was sent and the two others have a topic of two letters.
    let freed = Freed {
        exchanges: three(whole(4) + 1),
        ..Freed::default()
    };
    assert_eq!(side.bench.ready.live.freed(), freed);
    for number in [2, 4, 6] {
        side.acknowledges(PUBACK, 1);
        assert_eq!(side.reads(), [at(number, Qos::AtLeastOnce, 1)]);
    }
    assert_eq!(side.gone(), 6);
}

/// The messages of the exchanges take no place in the output that others need:
/// they have the window of their client.
#[test]
fn the_messages_of_exchanges_leave_the_output_to_others() {
    let mut side = Side::new(2, 100);
    side.bench.connection.hold_output(true);
    side.give([1, 2].map(|number| message(number, Qos::AtLeastOnce, 1, false)));
    let many = OUTPUT_SLOTS as u32;
    side.give((10..10 + many).map(|number| message(number, Qos::AtMostOnce, 1, false)));
    side.bench.connection.hold_output(false);
    assert_eq!(side.reads().len(), OUTPUT_SLOTS + 2);
}

/// They enter a full output. A PUBREL waits for a place, and is sent once for all
/// the PUBRECs of a message.
#[test]
fn a_full_output_keeps_what_the_client_asks_for() {
    let mut side = Side::new(2, 100);
    side.give([
        message(1, Qos::ExactlyOnce, 1, false),
        message(2, Qos::AtLeastOnce, 1, false),
        message(3, Qos::AtLeastOnce, 1, false),
    ]);
    assert_eq!(side.reads().len(), 2);
    side.bench.connection.hold_output(true);
    let many = OUTPUT_SLOTS as u32;
    side.give((10..10 + many).map(|number| message(number, Qos::AtMostOnce, 1, false)));
    for (first, id) in [(PUBREC, 1), (PUBACK, 2), (PUBREC, 1)] {
        side.acknowledges(first, id);
    }
    // Its turn is after the third one.
    side.give([message(4, Qos::ExactlyOnce, 1, false)]);
    side.turns();
    side.bench.connection.hold_output(false);
    let read = side.reads();
    let (before, after) = read.split_at(many as usize);
    assert!(before.iter().all(|read| matches!(
        read,
        Read::Message {
            qos: Qos::AtMostOnce,
            ..
        }
    )));
    assert_eq!(after, [at(3, Qos::AtLeastOnce, 2), Read::Pubrel(1)]);
    side.acknowledges(PUBCOMP, 1);
    assert_eq!(side.reads(), [at(4, Qos::ExactlyOnce, 1)]);
}

/// Whatever the client does and in whatever order, each message comes once, in
/// its order among those at its level, and never more at a time than the client
/// takes.
#[test]
fn whatever_a_client_does_each_message_comes_once_and_in_order() {
    let mut held_back = 0;
    for seed in 1..=60u32 {
        let mut state = seed.wrapping_mul(0x9e37_79b9);
        let mut below = |limit: u32| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state % limit
        };
        let size = [1, 2, 7][below(3) as usize];
        let mut side = Side::new(size, 100);
        let mut given: [Vec<u32>; 2] = Default::default();
        let mut come: [Vec<u32>; 2] = Default::default();
        // The answer that the client owes for each identifier.
        let mut owed: BTreeMap<u16, u8> = BTreeMap::new();
        let mut number = 0;
        for step in 0..1_000 {
            // Then no more messages, and every answer.
            if step < 80 {
                for _ in 0..below(6) {
                    number += 1;
                    let qos = [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce];
                    let qos = qos[below(3) as usize];
                    given[usize::from(qos != Qos::AtMostOnce)].push(number);
                    side.give([message(number, qos, 1 + below(140) as usize, false)]);
                }
            }
            for read in side.reads() {
                match read {
                    Read::Message { number, qos, id } => {
                        come[usize::from(qos != Qos::AtMostOnce)].push(number);
                        let answer = match qos {
                            Qos::AtMostOnce => continue,
                            Qos::AtLeastOnce => PUBACK,
                            Qos::ExactlyOnce => PUBREC,
                        };
                        assert_eq!(owed.insert(id, answer), None, "{id} is in use");
                    }
                    Read::Pubrel(id) => assert_eq!(owed.insert(id, PUBCOMP), None),
                }
            }
            assert!(owed.len() <= usize::from(size));
            if step >= 80 && come == given && owed.is_empty() {
                break;
            }
            // A reload that takes nothing away, and looks at the line.
            assert_eq!(side.bench.connection.judge_exchanges(|_| true), 0);
            held_back += usize::from(come[1].len() < given[1].len());
            let answers: Vec<u16> = owed.keys().copied().collect();
            for id in answers {
                if step >= 80 || below(2) == 0 {
                    let answer = owed.remove(&id).unwrap();
                    side.acknowledges(answer, id);
                }
            }
        }
        assert_eq!(come, given, "seed {seed}");
        assert_eq!(side.core_hears(), Vec::<u8>::new());
        let exchanges = &side
            .bench
            .connection
            .core
            .outgoing
            .lock()
            .unwrap()
            .exchanges;
        assert!(exchanges.as_deref().unwrap().is_idle(), "seed {seed}");
    }
    assert!(held_back > 1_000, "{held_back} steps with a message behind");
}

/// The next packet that a client reads.
fn next_packet(client: &mut impl io::Read) -> Read {
    let mut head = [0; 2];
    client.read_exact(&mut head).unwrap();
    let mut body = vec![0; head[1].into()];
    client.read_exact(&mut body).unwrap();
    packet(head[0], &body)
}

/// A client that takes five messages at a time acknowledges them while others
/// are given to its connection, whose transport runs on its own thread. It gets
/// them all, once and in order, and the core hears of none.
pub(super) fn a_client_is_served(
    connection: &Connection,
    client: &mut (impl io::Read + io::Write + Send),
) {
    const ALL: u32 = 200;
    connection.run_exchanges(codec::Version::V5, 5);
    connection.drain_incoming(&mut VecDeque::new(), INPUT_SLOTS);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let (mut come, mut owed) = (0, 0);
            while come < ALL || owed != 0 {
                let (answer, id) = match next_packet(client) {
                    Read::Message { number, qos, id } => {
                        assert_eq!(number, come);
                        (come, owed) = (come + 1, owed + 1);
                        let exact = usize::from(qos == Qos::ExactlyOnce);
                        ([PUBACK, PUBREC][exact], id)
                    }
                    Read::Pubrel(id) => (PUBCOMP, id),
                };
                assert!(owed <= 5);
                let [high, low] = id.to_be_bytes();
                client.write_all(&[answer, 2, high, low]).unwrap();
                owed -= u32::from(answer != PUBREC);
            }
        });
        for number in 0..ALL {
            let qos = [Qos::AtLeastOnce, Qos::ExactlyOnce][number as usize % 2];
            let frame = message(number, qos, 1, false);
            connection.try_send_outgoing(frame).unwrap();
        }
    });
    tls::tests::within("an exchange never ended", || {
        let state = connection.core.outgoing.lock().unwrap();
        state.exchanges.as_deref().unwrap().is_idle()
    });
    assert_eq!(connection.queued_incoming(), 0);
}

#[test]
fn a_client_is_served_by_an_io_thread() {
    let pool = Reactors::new(1).unwrap();
    let (server, mut client) = tests::socket_pair();
    let time = Some(Duration::from_secs(30));
    client.set_read_timeout(time).unwrap();
    let clock = crate::session_time::testing::system();
    let connection = tests::spawn_plain_on(&pool, server, clock);
    a_client_is_served(&connection, &mut client);
}

/// The line that a slow client has made gives its memory back.
#[test]
fn an_empty_line_gives_its_memory_back() {
    let mut side = Side::new(1, 100);
    side.give((1..=40).map(|number| message(number, Qos::AtLeastOnce, 1, false)));
    for number in 1..=40 {
        assert_eq!(side.reads(), [at(number, Qos::AtLeastOnce, 1)]);
        side.acknowledges(PUBACK, 1);
    }
    side.turns();
    assert!(side.bench.connection.queues_grown());
    assert!(side.bench.connection.shrink_idle_queues() >= 39 * std::mem::size_of::<Write>());
    assert!(!side.bench.connection.queues_grown());
}
