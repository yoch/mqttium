//! A client that fell behind, while the publishers give the store more than it
//! takes: their messages wait in a line that is never empty.
use super::page_admission::{received, subscriber};
use super::*;

/// With all their messages, more than the store and the box of the owner take.
const PUBLISHERS: u8 = 40;
/// The publications that each one has unanswered. With all of them, the broker
/// still takes the packets that it is given at once.
const UNANSWERED: usize = 8;
/// The topic of the messages. A publisher subscribes to its own name, and none
/// has this one.
const TOPIC: u8 = b'0';

struct Publisher {
    generation: ConnectionGeneration,
    socket: TcpStream,
    next: u16,
    unanswered: usize,
}

/// The commands that the broker gives to the store, read from its journal while
/// it runs.
struct Commands {
    journal: std::fs::File,
    unread: Vec<u8>,
    kinds: Vec<String>,
}

impl Commands {
    fn of(directory: &Path) -> Self {
        Self {
            journal: std::fs::File::open(directory.join("events.jsonl")).unwrap(),
            unread: Vec::new(),
            kinds: Vec::new(),
        }
    }

    /// Those of one kind. A `Claim` is that of a message which was admitted
    /// without its claim.
    fn count(&self, kind: &str) -> usize {
        self.kinds.iter().filter(|of| *of == kind).count()
    }

    fn read(&mut self) {
        self.journal.read_to_end(&mut self.unread).unwrap();
        let whole = self.unread.iter().rposition(|byte| *byte == b'\n');
        let lines: Vec<_> = self
            .unread
            .drain(..whole.map_or(0, |end| end + 1))
            .collect();
        let lines = String::from_utf8(lines).unwrap();
        for line in lines
            .lines()
            .filter(|l| l.contains("\"command_submitted\""))
        {
            let (_, kind) = line.split_once("\"command_kind\":\"").unwrap();
            self.kinds.push(kind.split_once('"').unwrap().0.to_owned());
        }
    }
}

/// The messages of the line would take each place that the answers of the store
/// free, and a client that fell behind would get nothing as long as one waits
/// there: what ends the work of a message has some places of its own. The
/// client answers nothing until it has messages that were stored without their
/// claim, and for five turns of the writer more. Then it answers at once. Each
/// message arrives once, those of a publisher in their order.
#[test]
fn a_client_that_is_behind_is_served_while_a_line_waits() {
    is_served(0, 100);
}

/// The same where the broker keeps no more answers of the store than the store
/// takes commands, as with the default settings: none waits in the box. Of the
/// sixteen commands, two are left to what is no message.
#[test]
fn a_client_is_served_while_nothing_waits_in_the_box() {
    is_served(
        WRITER_INPUTS - 2 * page_quota(Limits::BOUNDED.in_flight),
        25,
    );
}

/// `taken` places for the answers of the store are not there. The client has
/// received `least` messages at least after fifty turns of the writer.
fn is_served(taken: usize, least: usize) {
    const WINDOW: u16 = 32;
    const TURNS: usize = 50;
    REPLY_STORAGE_TAKEN.with(|places| places.set(taken));
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        1024,
        TestWriter::DurableGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, directory| {
            let never = SessionExpiry::Never;
            let (_, mut client) = subscriber(runtime, b"client", WINDOW, never, TOPIC);
            let mut publishers: Vec<_> = (0..PUBLISHERS)
                .map(|index| {
                    let name = b'A' + index;
                    let (generation, socket) = subscriber(runtime, &[name], 100, never, name);
                    Publisher {
                        generation,
                        socket,
                        next: 0,
                        unanswered: 0,
                    }
                })
                .collect();
            gate.close();
            let mut commands = Commands::of(directory);
            let (mut silent, mut arrived) = (5, Vec::new());
            let mut by_turn = Vec::new();
            let mut serve = |answers: bool, arrived: &mut Vec<(u8, u16)>, held: &mut Vec<u8>| {
                for (kind, body) in received(&mut client) {
                    assert_eq!(kind & 0xf6, 0x32);
                    arrived.push((body[6], u16::from_be_bytes([body[7], body[8]])));
                    held.extend([0x40, 2, body[3], body[4]]);
                }
                if answers {
                    client.write_all(held).unwrap();
                    held.clear();
                }
            };
            let mut held = Vec::new();
            for turn in 0..TURNS {
                // The answers that are on their way leave their places to other
                // messages. All together, these are more than the store takes.
                let deadline = Instant::now() + PATIENCE;
                let mut before = 0;
                loop {
                    let mut answered = false;
                    for (index, publisher) in (0..).zip(&mut publishers) {
                        for (kind, body) in received(&mut publisher.socket) {
                            assert_eq!(kind, 0x40, "{body:?}");
                            publisher.unanswered -= 1;
                            answered = true;
                        }
                        if publisher.unanswered == UNANSWERED {
                            continue;
                        }
                        while publisher.unanswered < UNANSWERED {
                            publisher.unanswered += 1;
                            publisher.next += 1;
                            let [high, low] = publisher.next.to_be_bytes();
                            let body = vec![0, 1, TOPIC, high, low, 0, index, high, low];
                            runtime.packet(publisher.generation, 0x32, body).unwrap();
                        }
                        pump(runtime);
                    }
                    let line = runtime.inputs.len() + runtime.deferred_inputs.len();
                    if line > 0 && line == before && !answered {
                        break;
                    }
                    before = line;
                    assert!(Instant::now() < deadline, "turn {turn}, no line");
                    pump(runtime);
                }
                gate.grant();
                pump(runtime);
                commands.read();
                silent -= usize::from(silent > 0 && commands.count("Claim") > 0);
                serve(silent == 0, &mut arrived, &mut held);
                by_turn.push(arrived.len());
            }
            assert!(arrived.len() >= least, "{by_turn:?}");
            gate.free();
            let all: usize = publishers.iter().map(|p| usize::from(p.next)).sum();
            let deadline = Instant::now() + PATIENCE;
            while arrived.len() < all {
                assert!(Instant::now() < deadline, "{} of {all}", arrived.len());
                pump(runtime);
                serve(true, &mut arrived, &mut held);
            }
            for (index, publisher) in (0..).zip(&publishers) {
                let own = arrived.iter().filter(|(from, _)| *from == index);
                let own: Vec<_> = own.map(|(_, number)| *number).collect();
                assert_eq!(own, (1..=publisher.next).collect::<Vec<_>>());
            }
        },
    );
    REPLY_STORAGE_TAKEN.with(|places| places.set(0));
}
