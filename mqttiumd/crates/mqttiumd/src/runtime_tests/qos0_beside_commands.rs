//! A message at QoS 0 without RETAIN while the store holds a command of
//! another client: it leaves at once, and is not lost if its client leaves.
//! It waits only for an open change of the subscriptions of its publisher or
//! of one of its receivers.
use super::qos0_order::{KEPT, PLAIN, TOPIC, client, payloads, publish, quiet, settle, subscribe};
use super::*;

pub(super) const AT_LEAST_ONCE: u8 = 0x32;
pub(super) const DISCONNECT: u8 = 0xe0;
const UNSUBSCRIBE: u8 = 0xa2;
/// What the other client reads.
const OTHER_TOPIC: u8 = b'o';

pub(super) struct World<'r, 'w> {
    pub(super) runtime: &'r mut Runtime<'w>,
    pub(super) directory: &'r Path,
    pub(super) gate: Arc<TurnGate>,
    pub(super) reader: (ConnectionGeneration, TcpStream),
    pub(super) publisher: (ConnectionGeneration, TcpStream),
    pub(super) other: (ConnectionGeneration, TcpStream),
}

/// A client whose session ends with its connection: the store has a command
/// for both.
pub(super) fn passing(client_id: &[u8]) -> codec::Connect {
    codec::Connect {
        keep_alive: 0,
        clean_start: true,
        expiry: SessionExpiry::OnDisconnect,
        ..connect_packet(client_id)
    }
}

pub(super) fn passes(
    runtime: &mut Runtime<'_>,
    connect: codec::Connect,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket) = peer(runtime);
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut socket).0, 0x20);
    (generation, socket)
}

/// Lets the store go on when a test ends, a failed one too.
pub(super) struct Held(pub(super) Arc<TurnGate>);

impl Drop for Held {
    fn drop(&mut self) {
        self.0.free();
    }
}

/// A reader of `TOPIC` at QoS 0, a publisher and a client that reads another
/// topic, on a store that takes nothing more.
fn with_held_store(test: impl FnOnce(World<'_, '_>)) {
    with_held_store_on(0, test);
}

/// The same with `shards` delivery shards.
pub(super) fn with_held_store_on(shards: usize, test: impl FnOnce(World<'_, '_>)) {
    let gate = Arc::new(TurnGate::default());
    let writer = match NonZeroUsize::new(shards) {
        Some(shards) => TestWriter::ShardedLogGated(shards, Arc::clone(&gate)),
        None => TestWriter::LogGated(Arc::clone(&gate)),
    };
    with_runtime_layout(128, writer, Hooks::default(), |runtime, directory| {
        let mut reader = client(runtime, b"reader", 20);
        subscribe(runtime, reader.0, TOPIC, 0);
        assert_eq!(served_frame(runtime, &mut reader.1).0, 0x90);
        let publisher = passes(runtime, passing(b"publisher"));
        // Its end changes the routes: a message at QoS 1 waits for it.
        let mut other = passes(runtime, passing(b"other"));
        subscribe(runtime, other.0, OTHER_TOPIC, 0);
        assert_eq!(served_frame(runtime, &mut other.1).0, 0x90);
        settle(runtime);
        gate.close();
        let _held = Held(Arc::clone(&gate));
        test(World {
            runtime,
            directory,
            gate: Arc::clone(&gate),
            reader,
            publisher,
            other,
        });
    });
}

impl World<'_, '_> {
    /// Serves the runtime until the store has a command it does not answer.
    pub(super) fn given(&mut self) {
        until(self.runtime, |r| {
            !r.inflight.is_empty() || !r.lifecycle_inflight.is_empty()
        });
    }

    pub(super) fn publishes(&mut self, header: u8, body: u8) {
        publish(self.runtime, self.publisher.0, header, TOPIC, body);
    }

    /// What the reader has while the store is held.
    pub(super) fn reads(&mut self) -> String {
        quiet(self.runtime);
        let mut read = String::new();
        self.reader.1.set_nonblocking(true).unwrap();
        while matches!(self.reader.1.peek(&mut [0]), Ok(1)) {
            self.reader.1.set_nonblocking(false).unwrap();
            read.push(char::from(
                *read_frame(&mut self.reader.1).1.last().unwrap(),
            ));
            self.reader.1.set_nonblocking(true).unwrap();
        }
        self.reader.1.set_nonblocking(false).unwrap();
        read
    }
}

#[test]
fn a_message_goes_while_another_client_leaves_or_arrives() {
    with_held_store(|mut world| {
        world.runtime.close(world.other.0, "test_close").unwrap();
        world.given();
        world.publishes(PLAIN, b'a');
        assert_eq!(world.reads(), "a", "beside the end of a session");
    });
    with_held_store(|mut world| {
        let (arriving, _socket) = peer(world.runtime);
        world
            .runtime
            .connect(arriving, passing(b"arriving"))
            .unwrap();
        // The store answers the read of its Will, then holds the open.
        until(world.runtime, |r| {
            r.will_connects.values().any(|waiting| waiting.awaiting)
        });
        world.gate.grant();
        world.given();
        world.publishes(PLAIN, b'a');
        assert_eq!(world.reads(), "a", "beside the open of a session");
    });
}

/// One that was put aside for want of room is tried again as soon as there is
/// some, and not when the session command has its answer.
#[test]
fn a_message_put_aside_does_not_wait_for_a_session_command() {
    with_held_store(|mut world| {
        world.runtime.close(world.other.0, "test_close").unwrap();
        world.given();
        world.runtime.force_packet_capacity = Some((world.publisher.0, Resource::ResultSlots));
        world.publishes(PLAIN, b'a');
        world.runtime.drain_inputs().unwrap();
        assert_eq!(world.runtime.deferred_inputs.len(), 1);
        world.runtime.force_packet_capacity = None;
        world.runtime.retry_deferred();
        assert_eq!(world.runtime.owner.lifecycle_count(), 1);
        assert_eq!(world.reads(), "a");
    });
}

/// `mosquitto_pub`, among other clients that come and go.
#[test]
fn a_message_is_not_lost_when_its_client_leaves_at_once() {
    with_held_store(|mut world| {
        world.runtime.close(world.other.0, "test_close").unwrap();
        world.given();
        world.publishes(PLAIN, b'a');
        world
            .runtime
            .packet(world.publisher.0, DISCONNECT, Vec::new())
            .unwrap();
        assert_eq!(world.reads(), "a");
    });
}

#[test]
fn a_message_goes_while_a_client_that_does_not_get_it_subscribes() {
    with_held_store(|mut world| {
        subscribe(world.runtime, world.other.0, TOPIC, 0);
        world.given();
        world.publishes(PLAIN, b'a');
        assert_eq!(world.reads(), "a");
    });
}

/// MQTT-3.10.4-2: from the moment the broker takes up an UNSUBSCRIBE, no new
/// message goes to its client.
#[test]
fn a_message_waits_for_the_open_change_of_its_receiver() {
    with_held_store(|mut world| {
        world
            .runtime
            .packet(world.reader.0, UNSUBSCRIBE, vec![0, 2, 0, 0, 1, TOPIC])
            .unwrap();
        world.given();
        world.publishes(PLAIN, b'a');
        assert_eq!(world.reads(), "", "the UNSUBSCRIBE was taken first");
        world.gate.free();
        let answer = served_frame(world.runtime, &mut world.reader.1);
        assert_eq!(answer.0, 0xb0, "the UNSUBACK, and no message before it");
        settle(world.runtime);
        assert_eq!(world.reads(), "");
    });
}

/// The copy of the older value that a SUBSCRIBE brings goes before a message
/// received after it (`MQos0Hold-mut-live-beside-its-subscribe`).
#[test]
fn a_message_goes_behind_the_copies_of_an_earlier_subscribe() {
    with_held_store(|mut world| {
        world.gate.free();
        world.publishes(KEPT, b'v');
        assert_eq!(
            payloads(world.runtime, &mut world.reader.1, 1, false),
            "v",
            "the value the store keeps"
        );
        settle(world.runtime);
        world.gate.close();
        subscribe(world.runtime, world.reader.0, TOPIC, 0);
        world.given();
        world.publishes(PLAIN, b'a');
        assert_eq!(world.reads(), "", "the SUBSCRIBE was received first");
        world.gate.free();
        assert_eq!(payloads(world.runtime, &mut world.reader.1, 2, false), "va");
    });
}

#[test]
fn a_message_waits_for_the_open_change_of_its_publisher() {
    with_held_store(|mut world| {
        subscribe(world.runtime, world.publisher.0, TOPIC, 0);
        world.given();
        world.publishes(PLAIN, b'a');
        assert_eq!(world.reads(), "");
        world.gate.free();
        let answer = served_frame(world.runtime, &mut world.publisher.1);
        assert_eq!(answer.0, 0x90);
        let own = payloads(world.runtime, &mut world.publisher.1, 1, false);
        assert_eq!(own, "a", "its own message, sent after its SUBSCRIBE");
    });
}

/// The messages that the store commits wait as before, and those behind them
/// on their connection keep their place.
#[test]
fn a_message_stays_behind_one_of_its_publisher_that_waits() {
    for before in [AT_LEAST_ONCE, KEPT] {
        with_held_store(|mut world| {
            world.runtime.close(world.other.0, "test_close").unwrap();
            world.given();
            world.publishes(before, b'a');
            world.publishes(PLAIN, b'b');
            assert_eq!(world.reads(), "", "after {before:#x}");
            world.gate.free();
            let read = payloads(world.runtime, &mut world.reader.1, 2, false);
            // The order is due between messages of one QoS (MQTT-4.6.0-6).
            if before == KEPT {
                assert_eq!(read, "ab");
            } else {
                assert!(read == "ab" || read == "ba", "{read}");
            }
        });
    }
}
