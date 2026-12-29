//! The messages at QoS 1 and 2 of the sessions that end with their connection
//! (`owner/lines.rs`): the producer on `CONN` keeps its session, and the
//! outputs of the readers write when a test says so.
use super::*;
use crate::contract::access::AccessCheck;
use crate::contract::live::{Held, LivePlace, RECEIVER_BYTES};
use crate::contract::pubsub::DeliveryDiscardReason;
use crate::owner::exchange::Event;
use crate::owner::lines::AHEAD;
use std::sync::atomic::{AtomicUsize, Ordering};

mod shortage;

/// The memory of their messages, but where a test wants less.
pub(super) const ROOM: u64 = 1 << 20;

pub(super) fn key(session: u64, connection: u64) -> ConnectionKey {
    ConnectionKey {
        session: SessionId::new(session),
        generation: ConnectionGeneration::new(connection),
    }
}

/// `session` is what an Open would have made of it on `connection`.
pub(super) fn in_memory(flow: &mut Flow, session: u64, connection: u64) {
    let owner = &mut flow.world.owner;
    let to = key(session, connection);
    let &index = owner.session_by_id.get(&to.session).expect("a session");
    owner.sessions.as_mut_slice()[index].in_memory = true;
    owner.begin_line(to.session, to.generation);
}

/// What the client on `connection` has said of itself.
pub(super) fn settles(
    flow: &mut Flow,
    connection: u64,
    receive_maximum: u16,
    maximum_packet_size: u32,
) {
    let connections = &mut flow.world.owner.pubsub;
    let at = connections.connection(ConnectionGeneration::new(connection));
    let row = &mut connections.connections.as_mut_slice()[at.expect("it is open")];
    (row.receive_maximum, row.maximum_packet_size) = (receive_maximum, maximum_packet_size);
}

/// Sessions 2 and 3 are in memory.
pub(super) fn readers(room: u64) -> Flow {
    readers_of(room, |_| {})
}

/// The same, whose connections begin `with` what they are told.
fn readers_of(room: u64, with: impl FnOnce(&mut Flow)) -> Flow {
    let mut flow = Flow::new();
    flow.world.owner.set_memory_lines(room);
    with(&mut flow);
    in_memory(&mut flow, 2, 11);
    in_memory(&mut flow, 3, 12);
    flow
}

/// The reader on `connection` writes `count` messages. Returns them.
fn writes(flow: &mut Flow, connection: u64, count: usize) -> Vec<Vec<u8>> {
    let session = connection - 9;
    let written = flow.world.wire.writes(key(session, connection), count);
    let values = |place: &LivePlace| place.content.message().payload.as_slice().to_vec();
    let values = written.iter().map(values).collect();
    flow.world.wire.frees(written);
    flow.world.owner.live_freed(flow.world.wire.freed());
    flow.take(None);
    values
}

/// The same until nothing is left.
pub(super) fn writes_all(flow: &mut Flow, connection: u64) -> Vec<Vec<u8>> {
    let mut all = Vec::new();
    loop {
        let some = writes(flow, connection, usize::MAX);
        if some.is_empty() {
            return all;
        }
        all.extend(some);
    }
}

pub(super) fn taken(flow: &Flow) -> u64 {
    let taken = flow.world.owner.memory_lines_taken();
    assert!(taken.bytes > 0 || taken == Held::default(), "{taken:?}");
    taken.bytes
}

/// The producer sends the values of `range`, and the readers on `connections`
/// write each of them at once.
fn sends(flow: &mut Flow, range: std::ops::Range<u16>, connections: &[u64]) {
    for value in range {
        let value = value.to_be_bytes();
        assert!(
            flow.send(Qos::AtLeastOnce, false, TOPIC, &value),
            "it waits"
        );
        for &connection in connections {
            assert_eq!(writes_all(flow, connection), [value]);
        }
    }
}

fn values(range: std::ops::Range<u16>) -> Vec<Vec<u8>> {
    range.map(|value| value.to_be_bytes().to_vec()).collect()
}

fn puback(packet: u16, reason: PubackReason) -> OutboundFrame {
    OutboundFrame::Puback {
        packet_id: packet_id(packet),
        reason,
    }
}

/// The store is asked for nothing. The message is in memory once, until its last
/// receiver has written it.
#[test]
fn a_message_for_sessions_in_memory_has_no_command() {
    let mut flow = readers(ROOM);
    assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, b"value"));
    assert!(flow.lane.is_empty());
    assert_eq!(flow.answers, [puback(1, PubackReason::Success)]);
    let part = RECEIVER_BYTES + TOPIC.len() as u64;
    assert_eq!(taken(&flow), 2 * part + 5);
    assert_eq!(writes(&mut flow, 11, 9), [b"value"]);
    assert_eq!(taken(&flow), part + 5);
    assert_eq!(writes(&mut flow, 12, 9), [b"value"]);
    assert_eq!(taken(&flow), 0);

    assert!(flow.send(Qos::AtLeastOnce, false, b"p1/nobody", b"value"));
    assert!(flow.lane.is_empty());
    let unmatched = puback(2, PubackReason::NoMatchingSubscribers);
    assert_eq!(flow.answers[1..], [unmatched]);
    assert_eq!(flow.world.owner.slots.len(), 0);
    // Its PUBACK is written: no work became ready for that.
    assert!(!flow.world.owner.last_step_may_unblock_work());
}

/// At QoS 2 a publisher that can come back needs the store for its exchange, and
/// the readers get the message after that commit. One whose session is in memory
/// needs nothing, and its message is sent once however often it repeats it.
#[test]
fn the_exchange_of_a_publisher_in_memory_stays_there() {
    let pubrec = |packet| OutboundFrame::Pubrec {
        packet_id: packet_id(packet),
        reason: AckReason::Success,
    };
    let pubcomp = OutboundFrame::Pubcomp {
        packet_id: packet_id(1),
        reason: AckReason::Success,
    };
    let releases = |flow: &mut Flow| {
        flow.order += 1;
        let pubrel = Input::Packet {
            connection: ConnectionGeneration::new(CONN),
            ingress_order: flow.order,
            packet: InboundPacket::Pubrel {
                packet_id: packet_id(1),
            },
        };
        assert!(flow.offer(pubrel, None));
    };
    let mut flow = readers(ROOM);
    assert!(flow.send(Qos::ExactlyOnce, false, TOPIC, b"kept"));
    assert_eq!(flow.lane.len(), 1);
    assert_eq!(writes_all(&mut flow, 11), [b""; 0]);
    flow.commit();
    assert_eq!(flow.answers, [pubrec(1)]);
    assert_eq!(writes_all(&mut flow, 11), [b"kept"]);

    let mut flow = readers(ROOM);
    in_memory(&mut flow, 1, CONN);
    for _ in 0..2 {
        flow.packets = 0;
        assert!(flow.send(Qos::ExactlyOnce, false, TOPIC, b"light"));
    }
    assert_eq!(flow.answers, [pubrec(1), pubrec(1)]);
    releases(&mut flow);
    assert_eq!(flow.answers[2..], [pubcomp]);
    assert!(flow.lane.is_empty());
    assert_eq!(flow.world.owner.slots.len(), 0);
    assert_eq!(writes_all(&mut flow, 11), [b"light"]);

    // The PUBCOMP goes where the PUBREL comes from, wherever the message came.
    flow.packets = 0;
    assert!(flow.send(Qos::ExactlyOnce, false, TOPIC, b"light"));
    let elsewhere = Event::PublishAgain((ConnectionGeneration::new(CONN + 90), 1));
    let slots = &mut flow.world.owner.slots;
    let row = slots.find(SessionId::new(1), packet_id(1)).expect("open");
    slots.apply(row, elsewhere).expect("a copy");
    flow.answers.clear();
    releases(&mut flow);
    assert_eq!(flow.answers, [pubcomp]);
}

/// A message that needs the store is given after its commit, and the later ones
/// of its publisher on its topic wait for it, though they need nothing. Those of
/// another topic do not. The answers keep the order of the publications.
#[test]
fn a_message_without_a_command_waits_behind_one_that_has_one() {
    let mut flow = readers(ROOM);
    asks(&mut flow, 2);
    flow.commit();
    assert!(flow.publish(Qos::AtLeastOnce, TOPIC, b"value"));
    assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, b"second"));
    assert!(flow.send(Qos::AtMostOnce, false, TOPIC, b"third"));
    assert!(flow.send(Qos::AtLeastOnce, false, ASKED, b"apart"));
    assert_eq!(flow.lane.len(), 1);
    flow.answers
        .retain(|answer| matches!(answer, OutboundFrame::Puback { .. }));
    assert!(flow.answers.is_empty() && flow.frames.is_empty());
    assert_eq!(writes_all(&mut flow, 11), [b""; 0]);
    assert_eq!(writes_all(&mut flow, 12), [b"apart"]);
    assert!(taken(&flow) > 0);
    flow.commit();
    let answers = [1, 2, 4].map(|packet| puback(packet, PubackReason::Success));
    assert_eq!(flow.answers, answers);
    for reader in [11, 12] {
        assert_eq!(writes_all(&mut flow, reader), [&b"value"[..], b"second"]);
        assert!(flow.frames.contains(&(reader, b"third".to_vec(), false)));
    }
    assert_eq!(taken(&flow), 0);
    assert!(flow.world.owner.qos0_queues.is_settled());
}

/// Counts the rights to read that are asked: one for each receiver selected.
#[derive(Default)]
struct Asked(AtomicUsize);

impl AccessCheck for Asked {
    fn can_read(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        self.0.fetch_add(1, Ordering::Relaxed);
        true
    }
    fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        true
    }
    fn covers(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        false
    }
}

/// While the store has all the messages that it may have, one that needs no
/// command goes. One that needs one waits, for one selection of its receivers
/// however often it is tried again.
#[test]
fn a_message_without_a_command_does_not_wait_for_the_store() {
    let mut flow = readers(ROOM);
    flow.world.owner.set_messages_in_flight(1);
    let asked = std::sync::Arc::new(Asked::default());
    flow.world
        .owner
        .set_access(std::sync::Arc::<Asked>::clone(&asked));
    assert!(flow.publish(Qos::AtLeastOnce, TOPIC, b"value"));
    assert!(flow.send(Qos::AtLeastOnce, false, ASKED, b"apart"));
    assert!(!flow.send(Qos::ExactlyOnce, false, ASKED, b"its exchange"));
    in_memory(&mut flow, 1, CONN);
    let kept = SessionId::new(3);
    let &index = flow.world.owner.session_by_id.get(&kept).expect("open");
    flow.world.owner.sessions.as_mut_slice()[index].in_memory = false;
    let (order, packets) = (flow.order, flow.packets);
    let tried = |flow: &mut Flow| {
        (flow.order, flow.packets) = (order, packets);
        let before = asked.0.load(Ordering::Relaxed);
        let goes = flow.send(Qos::AtLeastOnce, false, TOPIC, b"for one that is kept");
        (goes, asked.0.load(Ordering::Relaxed) - before)
    };
    assert_eq!(tried(&mut flow), (false, 2));
    assert_eq!(tried(&mut flow), (false, 0));
    flow.commit();
    assert_eq!(tried(&mut flow), (true, 2));
    assert_eq!(flow.lane.len(), 1);
}

/// Its publisher goes meanwhile: what was accepted reaches the readers.
#[test]
fn what_waits_behind_the_store_outlives_its_publisher() {
    let mut flow = readers(ROOM);
    assert!(flow.publish(Qos::AtLeastOnce, TOPIC, b"value"));
    assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, b"second"));
    flow.closes(CONN);
    flow.commit_all();
    for reader in [11, 12] {
        assert_eq!(writes_all(&mut flow, reader), [&b"value"[..], b"second"]);
    }
    assert_eq!(taken(&flow), 0);
}

/// A refused message goes to nobody, and what it took comes back.
#[test]
fn a_refused_message_gives_its_memory_back() {
    let mut flow = readers(ROOM);
    assert!(flow.publish(Qos::AtLeastOnce, TOPIC, b"refused"));
    assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, b"second"));
    flow.refuse();
    for reader in [11, 12] {
        assert_eq!(writes_all(&mut flow, reader), [b"second"]);
    }
    assert_eq!(taken(&flow), 0);
}

/// A connection is given a few messages ahead of what it has written. The others
/// follow in their order, whether it writes them one by one or together.
#[test]
fn a_connection_is_given_a_few_messages_ahead() {
    for one_by_one in [false, true] {
        let mut flow = readers(ROOM);
        sends(&mut flow, 0..350, &[12]);
        let mut all = Vec::new();
        if one_by_one {
            while let [one] = &writes(&mut flow, 11, 1)[..] {
                all.push(one.clone());
            }
        } else {
            all = writes(&mut flow, 11, usize::MAX);
            assert_eq!(all, values(0..AHEAD));
            all.extend(writes_all(&mut flow, 11));
        }
        assert_eq!(all, values(0..350));
        assert_eq!(taken(&flow), 0);
    }
}

/// A message longer than all that a connection may be given ahead goes alone,
/// and those behind it follow.
#[test]
fn a_long_message_does_not_stop_a_line() {
    let mut flow = readers(ROOM);
    let long = vec![7; 1 << 19];
    assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, b"first"));
    assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, &long));
    assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, b"last"));
    assert_eq!(writes(&mut flow, 11, 9), [&b"first"[..], &long]);
    assert_eq!(writes(&mut flow, 11, 9), [b"last"]);
    assert_eq!(writes(&mut flow, 12, 1), [b"first"]);
    assert_eq!(writes(&mut flow, 12, 1), [&long[..]]);
    assert_eq!(writes(&mut flow, 12, 1), [b"last"]);
}

/// Past `max_queued_messages` and twice its window, a reader that writes nothing
/// loses the next ones, and the other gets them all.
#[test]
fn a_reader_at_its_bound_loses_the_next_messages() {
    let mut flow = Flow::new();
    flow.world.owner.set_memory_lines(ROOM);
    flow.world.owner.set_queue_limit(5);
    in_memory(&mut flow, 2, 11);
    in_memory(&mut flow, 3, 12);
    let bound = 5 + 2 * 8;
    let mut got = Vec::new();
    for value in 0..60_u16 {
        assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, &value.to_be_bytes()));
        got.extend(writes(&mut flow, 12, 9));
    }
    assert_eq!(got, values(0..60));
    let mut dropped = Vec::new();
    flow.world.owner.take_queue_dropped(&mut dropped);
    assert_eq!(dropped, [(SessionId::new(2), u64::from(60 - bound))]);
    assert_eq!(writes_all(&mut flow, 11), values(0..bound));
    assert_eq!(taken(&flow), 0);
}

/// What waits behind the store counts for that bound. What the store refuses
/// counts no more.
#[test]
fn what_waits_behind_the_store_counts_for_the_bound() {
    let mut flow = readers_of(ROOM, |flow| flow.world.owner.set_queue_limit(5));
    let bound = 5 + 2 * 8;
    assert!(flow.publish(Qos::AtLeastOnce, TOPIC, b"refused"));
    flow.refuse();
    for first in [0, 100_u16] {
        assert!(flow.publish(Qos::AtLeastOnce, TOPIC, &first.to_be_bytes()));
        for value in first + 1..first + 60 {
            assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, &value.to_be_bytes()));
        }
        flow.commit();
        for reader in [11, 12] {
            let got = writes_all(&mut flow, reader);
            // The first ones may count until the core hears that they have gone.
            let short = if first == 0 { 0 } else { bound / 4 };
            assert!(got.len() >= usize::from(bound - short), "{}", got.len());
            assert_eq!(got, values(first..first + bound)[..got.len()]);
        }
    }
    assert_eq!(taken(&flow), 0);
}

/// Everybody reads what he likes, except the client of session 2 on `TOPIC`.
pub(super) struct NotSessionTwo;

impl AccessCheck for NotSessionTwo {
    fn can_read(&self, _: Option<&[u8]>, client: &[u8], topic: &[u8]) -> bool {
        client != b"p1-b" || topic != TOPIC
    }
    fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        true
    }
    fn covers(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        false
    }
}

/// A client that has lost the right to a topic gets no more than what its
/// connection was given: neither what waits for it, nor what waits for the store.
#[test]
fn what_waits_is_for_who_may_still_read_it() {
    let mut flow = readers(ROOM);
    sends(&mut flow, 0..150, &[12]);
    assert!(flow.publish(Qos::AtLeastOnce, TOPIC, &150_u16.to_be_bytes()));
    let policy = std::sync::Arc::new(NotSessionTwo);
    flow.world.owner.set_access(policy);
    flow.commit();
    assert_eq!(writes_all(&mut flow, 11), values(0..AHEAD));
    assert_eq!(writes_all(&mut flow, 12), values(150..151));
    let lost = flow.world.owner.take_lines_lost();
    let revoked = (SessionId::new(2), DeliveryDiscardReason::AccessRevoked);
    assert_eq!(lost.into_iter().collect::<Vec<_>>(), [(revoked, 51)]);
    assert_eq!(taken(&flow), 0);
}

/// A PUBLISH longer than its client takes is not sent to it.
#[test]
fn a_message_longer_than_a_client_takes_is_not_sent_to_it() {
    let mut flow = Flow::new();
    flow.world.owner.set_memory_lines(ROOM);
    // The fixed header, the length of the topic, the identifier and, in this
    // version, the length of the properties.
    let longest = 2 + 2 + TOPIC.len() + 2 + 1 + 10;
    settles(&mut flow, 11, 8, u32::try_from(longest).unwrap());
    in_memory(&mut flow, 2, 11);
    in_memory(&mut flow, 3, 12);
    assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, &[1; 10]));
    assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, &[2; 11]));
    assert_eq!(writes_all(&mut flow, 11), [[1; 10]]);
    assert_eq!(writes_all(&mut flow, 12), [&[1; 10][..], &[2; 11]]);
    let lost = flow.world.owner.take_lines_lost();
    let long = (SessionId::new(2), DeliveryDiscardReason::PacketTooLarge);
    assert_eq!(lost.into_iter().collect::<Vec<_>>(), [(long, 1)]);
}

/// Each reader has the identifier of its own subscription. It counts in the
/// length of the PUBLISH, and the longest one in the memory of each copy.
#[test]
fn a_message_in_memory_has_the_identifier_of_each_reader() {
    let mut flow = Flow::new();
    flow.world.owner.set_memory_lines(ROOM);
    asks_identified(&mut flow, 11, 200);
    asks_identified(&mut flow, 12, 7);
    // As above, and the identifier 200: its property and two bytes.
    let longest = 2 + 2 + ASKED.len() + 2 + 1 + 3 + 10;
    settles(&mut flow, 11, 8, u32::try_from(longest).unwrap());
    in_memory(&mut flow, 2, 11);
    in_memory(&mut flow, 3, 12);
    let reads = |flow: &mut Flow, session| {
        let places = flow
            .world
            .wire
            .writes(key(session, session + 9), usize::MAX);
        let read = |place: &LivePlace| {
            let message = place.content.message();
            let own = message.properties.of(SessionId::new(session));
            let ids = own.and_then(|own| own.subscription_ids.clone());
            let ids = numbers(&ids.expect("an identifier"));
            (message.payload.as_slice().to_vec(), ids)
        };
        let read: Vec<_> = places.iter().map(read).collect();
        flow.world.wire.frees(places);
        flow.world.owner.live_freed(flow.world.wire.freed());
        flow.take(None);
        read
    };
    for qos in [Qos::AtLeastOnce, Qos::ExactlyOnce] {
        assert!(flow.send(qos, false, ASKED, &[1; 10]));
        flow.commit_all();
        let least = 2 * (RECEIVER_BYTES + ASKED.len() as u64 + 3) + 10;
        assert!(taken(&flow) >= least, "{} of {least}", taken(&flow));
        assert!(flow.send(qos, false, ASKED, &[2; 11]));
        flow.commit_all();
        assert_eq!(reads(&mut flow, 2), [(vec![1; 10], vec![200])]);
        let both = [(vec![1; 10], vec![7]), (vec![2; 11], vec![7])];
        assert_eq!(reads(&mut flow, 3), both);
        assert_eq!(taken(&flow), 0);
        let lost = flow.world.owner.take_lines_lost();
        let long = (SessionId::new(2), DeliveryDiscardReason::PacketTooLarge);
        assert_eq!(lost.into_iter().collect::<Vec<_>>(), [(long, 1)]);
    }
}

/// What waits for a connection ends with it, and so does what waits for the store
/// for it. The other reader gets all.
#[test]
fn the_messages_of_a_connection_end_with_it() {
    let mut flow = readers(ROOM);
    sends(&mut flow, 0..150, &[12]);
    assert!(flow.publish(Qos::AtLeastOnce, TOPIC, &150_u16.to_be_bytes()));
    // The transport frees what it was given.
    let given = flow.world.wire.writes(key(2, 11), usize::MAX);
    assert_eq!(given.len(), usize::from(AHEAD));
    flow.world.wire.frees(given);
    flow.closes(11);
    // Its session is still there, and has no connection.
    assert!(flow.send(Qos::AtLeastOnce, false, TOPIC, &151_u16.to_be_bytes()));
    flow.commit_all();
    assert_eq!(writes_all(&mut flow, 12), values(150..152));
    assert_eq!(writes_all(&mut flow, 11), values(0..0));
    assert_eq!(taken(&flow), 0);
    assert!(flow.rows.is_empty());
}

/// Two PUBRELs of a publisher in memory find no room for their answer. A wake
/// serves the first one, and another wake can be asked for the second.
#[test]
fn a_release_that_waited_leaves_the_wake_to_the_next_one() {
    let mut flow = readers(ROOM);
    in_memory(&mut flow, 1, CONN);
    for value in [b"first", b"other"] {
        assert!(flow.send(Qos::ExactlyOnce, false, TOPIC, value));
    }
    flow.answers.clear();
    let packet = |order, packet| Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: order,
        packet,
    };
    // The adapter takes nothing: the answers fill the box.
    let mut order = flow.order;
    while {
        order += 1;
        let ping = flow.step(packet(order, InboundPacket::Pingreq));
        matches!(ping, StepOutcome::Applied { .. })
    } {}
    for (order, id) in (order..).zip([1, 2]) {
        let packet_id = packet_id(id);
        flow.applied(packet(order, InboundPacket::Pubrel { packet_id }));
    }
    assert_eq!(flow.world.owner.releases_requested(), 2);
    flow.take(None);
    flow.answers.clear();
    for _ in 0..2 {
        assert!(flow.world.owner.release_wake_owed());
        assert!(flow.offer(Input::MaintainReceipts, None));
    }
    let pubcomp = |id| OutboundFrame::Pubcomp {
        packet_id: packet_id(id),
        reason: AckReason::Success,
    };
    assert_eq!(flow.answers, [pubcomp(1), pubcomp(2)]);
    assert_eq!(flow.world.owner.slots.len(), 0);
}

/// The same random history twice: the readers have rows, then their messages stay
/// in memory. Each gets the same messages, those of a QoS in the same order,
/// however late the store is and however slow the readers.
#[test]
fn a_reader_gets_the_same_messages_with_rows_and_in_memory() {
    /// What each reader got at QoS 0, then at QoS 1.
    type Got = [[Vec<Vec<u8>>; 2]; 2];
    fn history(seed: u64, lines: [bool; 2], met: &mut [u32; 3]) -> Got {
        let mut random = Random(seed);
        let mut flow = Flow::new();
        flow.acknowledges = true;
        flow.world.owner.set_memory_lines(ROOM);
        for (of, connection) in lines.into_iter().zip([11, 12]) {
            if of {
                in_memory(&mut flow, connection - 9, connection);
            }
        }
        let mut written: [Vec<Vec<u8>>; 2] = Default::default();
        for step in 0..120_u16 {
            // What is drawn does not depend on what the owner did.
            let [act, how, size] = [10, 4, 700].map(|bound| random.below(bound));
            let mut writes_some = |flow: &mut Flow, reader: usize, count| {
                let some = writes(flow, 11 + reader as u64, count);
                written[reader].extend(some);
            };
            match act {
                0..=4 => {
                    // The last byte is the QoS.
                    let qos = [Qos::AtMostOnce, Qos::AtLeastOnce][usize::from(how > 0)];
                    let mut value = step.to_be_bytes().to_vec();
                    value.resize(2 + size, 0);
                    value.push(u8::from(how > 0));
                    let lane = flow.lane.len();
                    let topic = [TOPIC, b"p1/other"][usize::from(size % 5 == 0)];
                    assert!(flow.send(qos, act == 0, topic, &value), "it waits");
                    let alone = flow.lane.len() == lane;
                    met[0] += u32::from(qos == Qos::AtLeastOnce && alone);
                    met[1] += u32::from(flow.lane.len() > lane);
                }
                5 if !flow.lane.is_empty() => {
                    flow.commit();
                }
                6 => flow.read(),
                7 => writes_some(&mut flow, how % 2, [1, 3, usize::MAX][size % 3]),
                _ => {}
            }
            met[2] = met[2].max(u32::from(taken(&flow) > 0));
        }
        while {
            flow.read();
            !flow.lane.is_empty()
        } {
            flow.commit_all();
        }
        let mut got: Got = Default::default();
        for (reader, connection) in [(0, 11), (1, 12)] {
            written[reader].extend(writes_all(&mut flow, connection));
            let sent = flow.frames.iter().filter(|frame| frame.0 == connection);
            let of_frames = sent.map(|frame| frame.1.clone());
            for value in of_frames.chain(written[reader].iter().cloned()) {
                got[reader][usize::from(*value.last().expect("its QoS"))].push(value);
            }
        }
        assert_eq!(taken(&flow), 0, "seed {seed}");
        assert!(flow.world.owner.qos0_queues.is_settled(), "seed {seed}");
        got
    }
    let mut met = [0_u32; 3];
    for seed in 0..12 {
        let rows = history(seed, [false, false], &mut [0; 3]);
        for lines in [[true, true], [true, false]] {
            assert_eq!(history(seed, lines, &mut met), rows, "seed {seed}");
        }
    }
    assert!(met.iter().all(|&times| times > 0), "{met:?}");
}

/// Random histories of two readers in memory. Whatever the store refuses, each
/// gets every message that was accepted, once and in the order of their
/// publication, and all the memory comes back.
#[test]
fn whatever_the_store_refuses_a_reader_gets_the_others_in_order() {
    let (mut accepted, mut refusals) = (0, 0);
    for seed in 0..100 {
        let mut random = Random(seed);
        let mut flow = readers(ROOM);
        let mut sent: Vec<Vec<u8>> = Vec::new();
        let mut refused: Vec<Vec<u8>> = Vec::new();
        let mut got = [Vec::new(), Vec::new()];
        for step in 0..120_u16 {
            match random.below(10) {
                0..=4 => {
                    let value = step.to_be_bytes().to_vec();
                    let retained = random.below(4) == 0;
                    assert!(flow.send(Qos::AtLeastOnce, retained, TOPIC, &value));
                    sent.push(value);
                }
                5 if !flow.lane.is_empty() => {
                    if random.below(4) == 0 {
                        let (_, command) = flow.lane.front().expect("a command");
                        let payload = command.payload.as_ref().expect("a payload");
                        refused.push(payload.as_slice().to_vec());
                        flow.refuse();
                    } else {
                        flow.commit();
                    }
                }
                _ => {
                    let reader = random.below(2);
                    let count = [1, 3, usize::MAX][random.below(3)];
                    let some = writes(&mut flow, 11 + reader as u64, count);
                    got[reader].extend(some);
                }
            }
        }
        flow.commit_all();
        sent.retain(|value| !refused.contains(value));
        for (got, connection) in got.iter_mut().zip([11, 12]) {
            got.extend(writes_all(&mut flow, connection));
            assert_eq!(*got, sent, "seed {seed}");
        }
        assert_eq!(taken(&flow), 0, "seed {seed}");
        assert!(flow.world.owner.qos0_queues.is_settled(), "seed {seed}");
        accepted += sent.len();
        refusals += refused.len();
    }
    assert!(accepted > 1_000 && refusals > 50, "{accepted} {refusals}");
}
