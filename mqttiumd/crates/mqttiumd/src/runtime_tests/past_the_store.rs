//! The end of a session with subscriptions waits in the box for the answer to
//! every publication that the store has. Everything behind it leaves meanwhile.
//! On the real writer and durable store.
use super::ended_session::close_in_box;
use super::*;

/// How long a client waits for an answer that the broker has.
const SOON: Duration = Duration::from_secs(2);

struct Waiting<'a, 'r> {
    runtime: &'a mut Runtime<'r>,
    publisher: (ConnectionGeneration, TcpStream),
    /// The store has kept the first message of the publisher: its answer.
    stored: Input,
    reader: (ConnectionGeneration, TcpStream),
}

/// A pass that reads no answer of the store.
fn pass(runtime: &mut Runtime<'_>) {
    runtime.connections().unwrap();
    runtime.discover_work();
    runtime.drain_inputs().unwrap();
    runtime.dispatch().unwrap();
}

/// The publisher sends two messages. The first is stored, the broker has not
/// read the answer to the second, and a session with a subscription ends. The
/// reader has a message that it has not acknowledged.
fn while_an_end_waits(test: impl FnOnce(Waiting<'_, '_>)) {
    with_runtime(128, |runtime, _| {
        // As the broker does: a stored message is sent with its answer.
        runtime.owner.enable_inline_claims();
        let (reader, mut reading) = connected(runtime, b"reader");
        let subscribe = vec![0, 1, 0, 0, 1, b't', 1];
        runtime.packet(reader, 0x82, subscribe).unwrap();
        assert_eq!(served_frame(runtime, &mut reading).0, 0x90);
        let (sender, mut publisher) = connected(runtime, b"publisher");
        runtime.packet(sender, 0x32, publish_body(1)).unwrap();
        assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        assert_eq!(served_frame(runtime, &mut reading).0 >> 4, 3);

        let (leaving, mut client) = peer(runtime);
        let connect = codec::Connect {
            version: codec::Version::V311,
            clean_start: true,
            expiry: SessionExpiry::OnDisconnect,
            ..connect_packet(b"leaving")
        };
        runtime.connect(leaving, connect).unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x20);
        let subscribe = vec![0, 1, 0, 1, b'o', 1];
        runtime.packet(leaving, 0x82, subscribe).unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x90);
        until(runtime, |r| {
            r.inflight.is_empty() && r.inputs.is_empty() && r.owner.outbox_is_empty()
        });

        runtime.packet(sender, 0x32, publish_body(2)).unwrap();
        pass(runtime);
        let deadline = Instant::now() + PATIENCE;
        let stored = loop {
            runtime.writer_results().unwrap();
            let answer = (runtime.inputs.iter())
                .position(|input| matches!(input, Input::StoreResult { .. }));
            if let Some(answer) = answer.and_then(|at| runtime.inputs.remove(at)) {
                break answer;
            }
            assert!(Instant::now() < deadline, "the store did not answer");
            thread::sleep(Duration::from_millis(1));
        };
        runtime.packet(sender, 0x32, publish_body(3)).unwrap();
        pass(runtime);
        assert_eq!(runtime.inflight.len(), 1, "the store has the last message");
        runtime.packet(leaving, 0xe0, vec![]).unwrap();
        while !close_in_box(runtime) {
            assert!(Instant::now() < deadline, "the session does not end");
            pass(runtime);
        }
        test(Waiting {
            runtime,
            publisher: (sender, publisher),
            stored,
            reader: (reader, reading),
        });
    });
}

/// The PUBACK of a stored message, this message to its reader, and a PINGRESP.
#[test]
fn answers_leave_while_the_end_of_a_session_waits() {
    while_an_end_waits(|waiting| {
        let Waiting {
            runtime,
            publisher: (_, mut publisher),
            stored,
            reader: (reader, mut reading),
        } = waiting;
        runtime.queue(stored).unwrap();
        runtime.packet(reader, 0xc0, vec![]).unwrap();
        pass(runtime);
        for client in [&mut publisher, &mut reading] {
            client.set_read_timeout(Some(SOON)).unwrap();
        }
        assert_eq!(read_frame(&mut publisher), (0x40, vec![0, 2]));
        let had = [(); 2].map(|()| read_frame(&mut reading).0);
        assert_eq!(had, [0x32, 0xd0]);
        assert!(close_in_box(runtime), "the end waits for the last message");

        assert_eq!(served_frame(runtime, &mut publisher), (0x40, vec![0, 3]));
        until(runtime, |r| r.owner.outbox_is_empty());
    });
}

/// The publisher sends a message at QoS 0, which waits until the store has the
/// one before it: it is not in the box, and does not leave with the answers.
#[test]
fn a_message_that_waits_for_a_command_does_not_leave_with_the_answers() {
    while_an_end_waits(|held| {
        let Waiting {
            runtime,
            publisher: (sender, _publisher),
            stored,
            reader: (reader, mut reading),
        } = held;
        runtime.queue(stored).unwrap();
        let last = vec![0, 1, b't', 0, b'w'];
        runtime.packet(sender, 0x30, last).unwrap();
        pass(runtime);
        runtime.packet(reader, 0xc0, vec![]).unwrap();
        pass(runtime);
        reading.set_read_timeout(Some(SOON)).unwrap();
        let mut had = Vec::new();
        loop {
            match read_frame(&mut reading).0 {
                0xd0 => break,
                publish => had.push(publish),
            }
        }
        assert!(!had.contains(&0x30), "it left before the one it waits for");
        assert!(close_in_box(runtime), "the end waits for the last message");
        while had.last() != Some(&0x30) {
            had.push(served_frame(runtime, &mut reading).0);
        }
        assert_eq!(had, [0x32, 0x32, 0x30]);
    });
}

/// The reader acknowledges its message: this command does not wait behind the
/// end.
#[test]
fn a_command_goes_past_the_end_of_a_session_that_waits() {
    while_an_end_waits(|held| {
        let Waiting {
            runtime,
            stored,
            reader: (reader, _reading),
            ..
        } = held;
        runtime.packet(reader, 0x40, vec![0, 1]).unwrap();
        pass(runtime);
        assert_eq!(runtime.inflight.len(), 2, "the acknowledgement waits");
        assert!(close_in_box(runtime), "the end waits for the last message");
        runtime.queue(stored).unwrap();
        until(runtime, |r| {
            r.owner.outbox_is_empty() && r.inflight.is_empty() && r.lifecycle_inflight.is_empty()
        });
    });
}
