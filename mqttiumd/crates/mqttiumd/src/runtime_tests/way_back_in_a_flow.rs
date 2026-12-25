//! A client that fell behind, while the publishers give the store more than it
//! takes: their messages wait in a line that is never empty.
use super::page_admission::{received, subscriber};
use super::*;

/// With all their messages, more than the box of the owner takes.
const PUBLISHERS: u8 = 58;
/// The publications that each one has unanswered. With all of them, the broker
/// still takes the packets that it is given at once.
const UNANSWERED: usize = 8;
/// The places of the box that a packet leaves to the maintenance: with no more
/// than these, those of the line wait for an answer of the store.
const MARGIN: usize = 2;
/// The topic of the messages. A publisher subscribes to its own name, and none
/// has this one.
const TOPIC: u8 = b'0';

struct Publisher {
    generation: ConnectionGeneration,
    socket: TcpStream,
    next: u16,
    unanswered: usize,
}

/// Whether each message given to the store after the first `read` bytes of the
/// journal was claimed with its admission.
fn claimed(directory: &Path, read: &mut usize) -> Vec<bool> {
    let journal = journal_file_text(directory.join("events.jsonl"));
    let new = &journal[*read..];
    *read = journal.len();
    let submitted = |line: &&str| line.contains("\"command_submitted\"");
    (new.lines().filter(submitted))
        .filter_map(|line| {
            let claimed = line.contains("\"ClaimedPublication\"");
            (claimed || line.contains("\"AdmitPublication\"")).then_some(claimed)
        })
        .collect()
}

/// A place that an answer of the store frees is taken by a message of the line
/// before the client has its turn. The client answers nothing until a message is
/// stored without its claim, and for five turns of the writer more. Then it
/// answers at once: the claims come with the admission again, though something
/// waits in the line before each turn of the writer. Each message arrives once,
/// those of a publisher in their order.
#[test]
fn a_client_comes_back_to_the_direct_way_while_a_line_waits() {
    const WINDOW: u16 = 32;
    const LAST: usize = 48;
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
            let mut read = 0;
            claimed(directory, &mut read);
            let (mut ways, mut silent, mut arrived) = (Vec::new(), 5, Vec::new());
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
            for round in 0.. {
                assert!(round < 600, "the client never came back: {ways:?}");
                // The answers that are on their way leave their places to other
                // messages. All together, these fill the store and the box.
                let deadline = Instant::now() + PATIENCE;
                loop {
                    for (index, publisher) in (0..).zip(&mut publishers) {
                        for (kind, body) in received(&mut publisher.socket) {
                            assert_eq!(kind, 0x40, "{body:?}");
                            publisher.unanswered -= 1;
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
                    if line > 0 && runtime.owner.outbox().free_slots() <= MARGIN {
                        break;
                    }
                    assert!(
                        Instant::now() < deadline,
                        "round {round}, no line: {} new, {} waiting, {} in the box, {} with the store",
                        runtime.inputs.len(),
                        runtime.deferred_inputs.len(),
                        runtime.owner.outbox().len(),
                        runtime.inflight.len()
                    );
                    pump(runtime);
                }
                gate.grant();
                pump(runtime);
                ways.extend(claimed(directory, &mut read));
                silent -= usize::from(silent > 0 && ways.contains(&false));
                serve(silent == 0, &mut arrived, &mut held);
                let last = &ways[ways.len().saturating_sub(LAST)..];
                if silent == 0 && last.iter().all(|claimed| *claimed) {
                    break;
                }
            }
            let last = ways.iter().rposition(|claimed| !claimed);
            eprintln!(
                "{} messages, the last kept {last:?}, {} wait",
                ways.len(),
                runtime.inputs.len() + runtime.deferred_inputs.len()
            );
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
}
