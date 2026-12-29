//! The direct store reads a page at once and answers it at the next pass over
//! its answers, while the end of a message is answered in the pass that asks
//! for it: an end goes before a page that was read earlier. The core accepts
//! them in any order.
use super::page_admission::{received, served, subscriber};
use super::*;
use std::collections::BTreeMap;

/// What the client has unanswered, the most there is: enough for its answers, all
/// at once, to go on after a read that the first of them opened.
const WINDOW: u16 = 256;
/// The messages claimed with their admission that wait for a place.
const WAITING: u16 = 9;
/// The message published once the client is back.
const NEXT: u16 = WINDOW + WAITING + 1;

/// The number and the packet identifier of a publication received.
fn publication(kind: u8, body: &[u8]) -> Option<(u16, [u8; 2])> {
    (kind & 0xf0 == 0x30).then(|| {
        let number = u16::from_be_bytes([body[6], body[7]]);
        (number, [body[3], body[4]])
    })
}

/// Answers each publication that `client` receives, which `times` counts, until
/// nothing has come for a while. Returns whether it is still connected.
fn answered(
    runtime: &mut Runtime<'_>,
    connection: ConnectionGeneration,
    client: &mut TcpStream,
    times: &mut BTreeMap<u16, usize>,
) -> bool {
    let mut quiet = Instant::now();
    served(runtime, PATIENCE, |runtime| {
        for (kind, body) in received(client) {
            if let Some((number, [high, low])) = publication(kind, &body) {
                *times.entry(number).or_insert(0) += 1;
                let _ = client.write_all(&[0x40, 2, high, low]);
                quiet = Instant::now();
            }
        }
        !runtime.peers.contains_key(&connection) || quiet.elapsed() > Duration::from_millis(500)
    });
    runtime.peers.contains_key(&connection)
}

/// A client has a full window, and messages wait behind it, claimed with their
/// admission as those of the window. Their content gives way to the reads of
/// another client, twice. Then it acknowledges its whole window at once: the
/// first ends open a read, the next ones pass its page, which shows their
/// messages.
/// It receives each message once, and stays connected. When it comes back it
/// receives the next message, and that one only.
#[test]
fn an_end_that_passes_a_page_keeps_its_message_ended() {
    let _uncapped = super::peer_deadlines::Uncapped::on();
    OUTGOING_BYTES.with(|bytes| bytes.set(Some(16 << 10)));
    let mode = crate::stored_memory::StorageMode::Volatile {
        snapshot_interval: None,
    };
    super::settled_wait::with_settling_store_exchanges(
        Limits::BOUNDED,
        mode,
        1024,
        |runtime, _| {
            let never = SessionExpiry::Never;
            let (window, mut client) = subscriber(runtime, b"window", WINDOW, never, b's');
            let (_, mut beside) = subscriber(runtime, b"beside", 1, never, b'b');
            let (publisher, mut publishing) = subscriber(runtime, b"publisher", 8, never, b'p');
            let mut publish = |runtime: &mut Runtime<'_>, topic: u8, number: u16, more: usize| {
                let [high, low] = number.to_be_bytes();
                let mut body = vec![0, 1, topic, 0, 1, 0, high, low];
                body.resize(body.len() + more, b'.');
                runtime.packet(publisher, 0x32, body).unwrap();
                assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
            };
            for number in 1..=WINDOW {
                publish(runtime, b's', number, 0);
            }
            let mut times = BTreeMap::new();
            let mut unanswered = Vec::new();
            let (full, _) = served(runtime, PATIENCE, |_| {
                for (kind, body) in received(&mut client) {
                    let (number, id) = publication(kind, &body).expect("a publication");
                    *times.entry(number).or_insert(0) += 1;
                    unanswered.push(id);
                }
                unanswered.len() == usize::from(WINDOW)
            });
            assert!(full, "the window is not full: {}", unanswered.len());
            publish(runtime, b's', WINDOW + 1, 15 << 10);
            // The last message of the other client is read from the store: what
            // waits for the first one has to give way.
            let mut others = 0;
            let mut read_beside = |runtime: &mut Runtime<'_>| {
                others += 3;
                let mut arrived = others - 3;
                let (read, _) = served(runtime, PATIENCE, |_| {
                    for (kind, body) in received(&mut beside) {
                        let (_, [high, low]) = publication(kind, &body).expect("a publication");
                        beside.write_all(&[0x40, 2, high, low]).unwrap();
                        arrived += 1;
                    }
                    arrived == others
                });
                assert!(read, "the other client received {arrived} of {others}");
            };
            for number in 1..=3 {
                publish(runtime, b'b', number, 0);
            }
            read_beside(runtime);
            // One answer: what gave way is read, and nothing is left to read.
            let [high, low] = unanswered.remove(0);
            client.write_all(&[0x40, 2, high, low]).unwrap();
            let (read, _) = served(runtime, PATIENCE, |_| {
                for (kind, body) in received(&mut client) {
                    let (number, id) = publication(kind, &body).expect("a publication");
                    *times.entry(number).or_insert(0) += 1;
                    unanswered.push(id);
                }
                unanswered.len() == usize::from(WINDOW)
            });
            assert!(read, "the message after the window was not read");
            for number in 2..=WAITING {
                publish(runtime, b's', WINDOW + number, 2048);
            }
            for number in 1..=3 {
                publish(runtime, b'b', number, 0);
            }
            read_beside(runtime);

            let all: Vec<u8> = (unanswered.iter())
                .flat_map(|&[high, low]| [0x40, 2, high, low])
                .collect();
            client.write_all(&all).unwrap();
            // The transport has them all before the pass that takes them.
            thread::sleep(Duration::from_millis(100));
            let first = answered(runtime, window, &mut client, &mut times);
            let again: Vec<_> = (times.iter().filter(|(_, times)| **times > 1))
                .map(|(number, _)| *number)
                .collect();
            // It leaves, and comes back.
            let _ = client.write_all(&[0xe0, 0]);
            let (gone, _) = served(runtime, PATIENCE, |r| !r.peers.contains_key(&window));
            assert!(gone);
            let (next, mut client) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                receive_maximum: WINDOW,
                ..connect_packet(b"window")
            };
            runtime.connect(next, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(served_frame(runtime, &mut client).0, 0x20);
            publish(runtime, b's', NEXT, 0);
            let mut later = BTreeMap::new();
            let second = answered(runtime, next, &mut client, &mut later);
            assert!(
                again.is_empty() && first && second && later == BTreeMap::from([(NEXT, 1)]),
                "received {} of {}, sent again: {again:?}, still connected: {first}; to the next connection: {later:?}, still connected: {second}",
                times.len(),
                WINDOW + WAITING
            );
            assert_eq!(times.len(), usize::from(WINDOW + WAITING));
        },
    );
    OUTGOING_BYTES.with(|bytes| bytes.set(None));
}
