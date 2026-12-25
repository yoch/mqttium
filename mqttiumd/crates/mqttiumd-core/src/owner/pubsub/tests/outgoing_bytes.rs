//! What the messages on their way out count (`LiveMessage::bytes`,
//! `carried_bytes`), and the bound on it.
use super::*;
use crate::owner::connections::PAGE_BYTES;

/// A message to a topic of `topic` bytes, with a payload of `payload`.
fn message(order: u64, topic: usize, payload: usize) -> LiveMessage {
    LiveMessage {
        access_revision: 0,
        origin: LiveOrigin::Volatile {
            publication: VolatilePublicationId {
                source: ConnectionKey {
                    session: SessionId::new(1),
                    generation: ConnectionGeneration::new(1),
                },
                ingress_order: order,
            },
        },
        topic: SharedBytes::copy_from(&vec![b't'; topic], topic).unwrap(),
        payload: SharedBytes::copy_from(&vec![b'p'; payload], payload).unwrap(),
        expiry: None,
        properties: None,
    }
}

fn connection(receiver: u64) -> ConnectionKey {
    ConnectionKey {
        session: SessionId::new(receiver),
        generation: ConnectionGeneration::new(receiver),
    }
}

/// `message` for each of `receivers`.
fn places(message: LiveMessage, receivers: impl IntoIterator<Item = u64>) -> Vec<Volatile> {
    let shared = alloc::sync::Arc::new(LiveContent::from(message));
    let place = |receiver| Volatile {
        shared: shared.clone(),
        target: SessionId::new(receiver),
        connection: Some(connection(receiver)),
        retain: false,
    };
    receivers.into_iter().map(place).collect()
}

/// What `places` count: a part each, and once the payload of each message.
fn recount<'a>(places: impl Iterator<Item = &'a alloc::sync::Arc<LiveContent>>) -> u64 {
    let mut seen = Vec::new();
    let mut bytes = 0;
    for shared in places {
        bytes += shared.message().bytes(1);
        if seen.contains(&alloc::sync::Arc::as_ptr(shared)) {
            bytes -= shared.message().payload.len() as u64;
        }
        seen.push(alloc::sync::Arc::as_ptr(shared));
    }
    bytes
}

/// A queue, and the outputs of its connections: they hold the frames that it
/// gives, and count those that have left.
struct Outputs {
    queue: VolatileQueue,
    frames: Vec<(ConnectionKey, LiveFrame)>,
    gone: BTreeMap<ConnectionKey, OutputMark>,
    freed: Freed,
}

impl core::ops::Deref for Outputs {
    type Target = VolatileQueue;
    fn deref(&self) -> &VolatileQueue {
        &self.queue
    }
}
impl core::ops::DerefMut for Outputs {
    fn deref_mut(&mut self) -> &mut VolatileQueue {
        &mut self.queue
    }
}

impl Outputs {
    fn new(capacity: usize) -> Self {
        Self {
            queue: VolatileQueue::new(capacity, 16),
            frames: Vec::new(),
            gone: BTreeMap::new(),
            freed: Freed::default(),
        }
    }

    /// `message` comes for `receivers`.
    fn comes(&mut self, message: LiveMessage, receivers: impl IntoIterator<Item = u64>) {
        let items = places(message, receivers);
        self.queue.admit(items.into_iter()).unwrap();
    }

    fn holds(&mut self, item: &Volatile) {
        let frame = LiveFrame::Shared(item.shared.clone());
        self.frames.push((item.connection.unwrap(), frame));
    }

    /// The oldest pending one leaves at once.
    fn give(&mut self) {
        let item = self.queue.front_pending().unwrap().clone();
        self.queue.give_front_pending().unwrap();
        self.holds(&item);
    }

    /// The lane served next gives its oldest one, or drops it.
    fn serve(&mut self, sent: bool) {
        let item = self.queue.front_ready().unwrap().1.clone();
        if sent {
            self.queue.serve_ready(true).unwrap();
            self.holds(&item);
        } else {
            drop(item);
            self.queue.serve_ready(false).unwrap();
        }
    }

    /// The lane served next asks its output for the point that it waits for.
    fn asks(&mut self) {
        let (client, _) = self.queue.front_ready().unwrap();
        let point = self.queue.awaits(client, 1 << 24).unwrap_or_default();
        self.queue.ask(point).unwrap();
    }

    /// The frame `n` has left. Its lane learns it if it is `told`.
    fn leaves(&mut self, n: usize, told: bool) {
        let (connection, frame) = self.frames.remove(n);
        let gone = self.gone.entry(connection).or_default();
        *gone = gone.plus(1, frame.carried());
        self.freed += frame.end();
        self.queue.freed(self.freed);
        if told {
            (self.queue).output_gone(connection.generation, *gone, true);
        }
    }

    fn check(&self) {
        let queue = &self.queue;
        let parked = || {
            let lanes = queue.lanes.values();
            lanes.flat_map(|lane| lane.parked.iter().map(|item| &item.shared))
        };
        let shared = || {
            self.frames.iter().filter_map(|(_, frame)| match frame {
                LiveFrame::Shared(shared) => Some(shared),
                LiveFrame::Whole { .. } => None,
            })
        };
        let whole = self.frames.iter().map(|(_, frame)| match frame {
            LiveFrame::Whole { bytes, .. } => *bytes,
            LiveFrame::Shared(_) => 0,
        });
        let whole: u64 = whole.sum();
        let pending = || queue.pending.iter().map(|item| &item.shared);
        let stays: BTreeSet<_> = pending()
            .chain(shared())
            .map(alloc::sync::Arc::as_ptr)
            .collect();
        assert_eq!(
            queue.bytes,
            whole + recount(pending().chain(parked()).chain(shared()))
        );
        assert_eq!(queue.writing, whole + recount(shared()));
        let (kept, last): (Vec<_>, Vec<_>) =
            parked().partition(|shared| stays.contains(&alloc::sync::Arc::as_ptr(shared)));
        let parts: u64 = kept.iter().map(|shared| shared.place(false)).sum();
        assert_eq!(queue.loose(), parts + recount(last.into_iter()));
        assert_eq!(queue.parked_len, parked().count());
        let each: u64 = parked().map(|shared| shared.place(true)).sum();
        assert_eq!(queue.parked_bytes, each);
        for (to, sent) in queue.sent.iter() {
            let to = ConnectionKey {
                session: sent.session,
                generation: *to,
            };
            let gone = self.gone.get(&to).copied().unwrap_or_default();
            let frames = || (self.frames.iter()).filter(|(connection, _)| *connection == to);
            let writing: u64 = frames().map(|(_, share)| share.carried()).sum();
            let (messages, bytes) = sent.given.since(gone);
            assert_eq!((usize::from(messages), bytes), (frames().count(), writing));
            assert!(
                gone.reaches(sent.gone),
                "it knows of none that has not left"
            );
        }
        for lane in queue.lanes.values() {
            let waiting: u64 = lane.parked.iter().map(|item| item.shared.carried()).sum();
            assert_eq!(lane.waiting, waiting);
            assert!(!lane.ready || !lane.parked.is_empty());
            // What waits is looked at, or waits for something. A lane with
            // nothing does too, or may have more in flight than a client at rest.
            assert!(lane.ready || lane.asked.is_some() || lane.held || lane.grown > 0);
            assert!(lane.parked.is_empty() || lane.ready || lane.asked.is_some() || lane.held);
        }
    }
}

/// Whatever the places of the queue do, its totals and those of its lanes are
/// what a recount of its records gives, and nothing is left when they are all
/// gone.
#[test]
fn the_queue_counts_what_its_records_hold() {
    let mut queue = Outputs::new(512);
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut draw = |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        usize::try_from(state % below as u64).unwrap()
    };
    let mut seen = [0usize; 9];
    for order in 0..4_000 {
        let what = draw(9);
        match what {
            0 if queue.len() < 400 => {
                let message = message(order, draw(40), draw(300));
                queue.comes(message, 0..=draw(8) as u64);
            }
            1 if queue.has_pending() => queue.give(),
            2 if queue.has_pending() => queue.drop_front_pending().unwrap(),
            3 if queue.has_pending() => queue.park_front_pending().unwrap(),
            4 if !queue.frames.is_empty() => {
                let (n, told) = (draw(queue.frames.len()), draw(3) == 0);
                queue.leaves(n, told);
            }
            5 if queue.front_ready().is_some() => queue.serve(draw(3) > 0),
            6 if queue.frames.len() < 400 => {
                let message = message(order, draw(40), draw(300));
                let (to, bytes) = (connection(draw(8) as u64), message.bytes(1));
                queue.give_whole(to, bytes).unwrap();
                let publication = VolatilePublicationId {
                    source: to,
                    ingress_order: order,
                };
                let frame = LiveFrame::Whole { publication, bytes };
                queue.frames.push((to, frame));
            }
            7 if queue.parked_len > 0 => {
                let limit = queue.taken_bytes();
                let waiting = queue.parked_len;
                let bytes = 1 + draw(300) as u64;
                let enough = queue.loose() >= bytes;
                queue.give_way(1, bytes, bytes, limit).unwrap();
                let lost: usize = queue
                    .lost
                    .drain(..)
                    .map(|lost| lost.receivers as usize)
                    .sum();
                assert_eq!(lost > 0, enough);
                assert_eq!(queue.parked_len + lost, waiting);
            }
            8 if queue.front_ready().is_some() => queue.asks(),
            _ => continue,
        }
        seen[what] += 1;
        queue.check();
    }
    assert!(seen.iter().all(|&times| times >= 20), "{seen:?}");
    while queue.has_pending() {
        queue.drop_front_pending().unwrap();
    }
    while !queue.frames.is_empty() {
        queue.leaves(0, true);
    }
    while queue.front_ready().is_some() {
        queue.serve(false);
        queue.check();
    }
    assert_eq!((queue.len(), queue.taken_bytes()), (0, 0));
    assert_eq!(queue.writing, 0);
}

/// The connections that hold the most give their room first, each its oldest
/// message, and a payload that they share comes back with its last place.
#[test]
fn what_waits_at_the_connections_that_hold_the_most_leaves_first() {
    let mut queue = Outputs::new(512);
    let mut park = |order, payload, receivers: &[u64]| {
        queue.comes(message(order, 0, payload), receivers.iter().copied());
        for _ in receivers {
            queue.park_front_pending().unwrap();
        }
    };
    park(1, 10_000, &[1, 2]);
    park(2, 20_000, &[2]);
    park(3, 15_000, &[1]);
    park(4, 9_000, &[3]);
    let limit = queue.bytes;
    let mut give = |bytes| {
        queue.give_way(1, bytes, bytes, limit).unwrap();
        queue.check();
        [1, 2, 3].map(|receiver| queue.parked(ConnectionGeneration::new(receiver)))
    };
    // The second holds 30,000 and the first 25,000: message 1 leaves both.
    // Then the second has 20,000 and the first 15,000.
    assert_eq!(give(9_000), [1, 1, 1]);
    assert_eq!(give(20_000), [1, 0, 1]);
    assert_eq!(queue.lost.len(), 1);
    assert_eq!((queue.lost[0].receivers, queue.lost[0].target), (3, None));
}

/// A client that was given more has nothing left while its lane is closed: it
/// begins again at 256 KiB when the lane opens.
#[test]
fn a_closed_lane_with_nothing_left_begins_again() {
    const LIMIT: u64 = 1 << 24;
    let client = ConnectionGeneration::new(1);
    let mut queue = Outputs::new(512);
    let wait = |queue: &mut Outputs, order| queue.comes(message(order, 0, 300 << 10), [1]);
    let takes = |queue: &Outputs| queue.awaits(client, LIMIT).is_none();
    wait(&mut queue, 1);
    queue.give();
    wait(&mut queue, 2);
    queue.park_front_pending().unwrap();
    assert!(!takes(&queue));
    queue.asks();
    queue.leaves(0, true);
    queue.serve(true);
    assert!(queue.lanes.get(&client).unwrap().grown > QOS0_BYTES);
    queue.hold(client);
    queue.leaves(0, true);
    wait(&mut queue, 3);
    queue.park_front_pending().unwrap();
    queue.release(client);
    queue.serve(true);
    wait(&mut queue, 4);
    queue.park_front_pending().unwrap();
    assert!(!takes(&queue));
    queue.check();
}

/// The last messages that wait at a client that was given more are lost for
/// want of room: nobody asks for its output to be empty then, so it is a client
/// at rest at once.
#[test]
fn a_client_that_loses_all_that_waited_begins_again() {
    let client = ConnectionGeneration::new(1);
    let mut queue = Outputs::new(512);
    for order in 1..=3 {
        queue.comes(message(order, 0, 300 << 10), [1]);
        if order == 1 {
            queue.give();
        } else {
            queue.park_front_pending().unwrap();
        }
    }
    queue.asks();
    queue.leaves(0, true);
    queue.serve(true);
    assert!(queue.lanes.get(&client).unwrap().grown > QOS0_BYTES);
    let limit = queue.taken_bytes();
    queue.give_way(1, 1, 1, limit).unwrap();
    assert_eq!((queue.parked_len, queue.writing > 0), (0, true));
    assert!(queue.lanes.is_empty());
    queue.check();
}

/// The connection of a client that was given more ends while messages wait:
/// they are dropped, and its output, which is over, is asked nothing.
#[test]
fn the_output_of_a_connection_that_ended_is_asked_nothing() {
    const LIMIT: u64 = 1 << 24;
    let client = ConnectionGeneration::new(1);
    let mut queue = Outputs::new(512);
    for order in 1..=4 {
        queue.comes(message(order, 0, 300 << 10), [1]);
        if order == 1 {
            queue.give();
        } else {
            queue.park_front_pending().unwrap();
        }
    }
    queue.asks();
    queue.leaves(0, true);
    queue.serve(true);
    assert!(queue.rests_at(client, None, None).is_some());
    queue.end(client);
    for left in [1, 0] {
        assert!(queue.awaits(client, LIMIT).is_none());
        assert!(queue.rests_at(client, None, None).is_none());
        queue.serve(false);
        assert_eq!(queue.parked(client), left);
    }
    assert!(queue.lanes.is_empty());
    queue.check();
}

/// Nothing that waits is lost for a message that would have no room all the
/// same, and one longer than half of the queue asks for its own length.
#[test]
fn what_waits_is_lost_only_if_it_makes_room() {
    let mut queue = Outputs::new(512);
    let part = message(1, 0, 60_000).part();
    queue.comes(message(1, 0, 60_000), [1]);
    queue.give();
    queue.comes(message(2, 0, 10_000), [2]);
    queue.park_front_pending().unwrap();
    let limit = 100_000;
    let mut give = |payload| {
        let (places, bytes) = queue.asked(1, payload, part, limit);
        let one = payload + part;
        queue.give_way(places, bytes, one, limit).unwrap();
        queue.check();
        queue.parked_len
    };
    assert_eq!(give(20_000), 1, "it has room");
    assert_eq!(give(60_000), 1, "what waits is not enough for it");
    assert_eq!(give(39_000), 0);

    let (places, bytes) = queue.asked(5_000, 80_000, part, limit);
    assert_eq!((places, bytes), (256, 80_000 + part));
    let (_, bytes) = queue.asked(5_000, 1_000, part, limit);
    assert_eq!(bytes, limit / 2);
}

/// A connection that loses all that waited for it is not to be served any
/// more: it would keep the others from being served.
#[test]
fn a_connection_that_loses_all_that_waits_leaves_its_turn() {
    let mut queue = Outputs::new(512);
    for (receiver, waits) in [(1, 30_000), (2, 10_000)] {
        queue.comes(message(receiver, 0, waits), [receiver]);
        queue.park_front_pending().unwrap();
    }
    let served = |queue: &VolatileQueue| queue.front_ready().map(|(next, _)| next);
    assert_eq!(served(&queue), Some(ConnectionGeneration::new(1)));
    let limit = queue.bytes;
    queue.give_way(1, 20_000, 20_000, limit).unwrap();
    assert_eq!(served(&queue), Some(ConnectionGeneration::new(2)));
    queue.check();
}

/// The payload that a connection writes stays: the copies that wait for the
/// others are not lost for a message that needs its room. They are once it has
/// been written, whether their lanes know it or not.
#[test]
fn a_payload_that_is_being_written_makes_no_room() {
    let mut queue = Outputs::new(512);
    queue.comes(message(1, 0, 60_000), [1, 2, 3]);
    queue.give();
    for _ in [2, 3] {
        queue.park_front_pending().unwrap();
    }
    let one = 50_000 + message(1, 0, 0).part();
    queue.give_way(1, one, one, 100_000).unwrap();
    assert_eq!((queue.parked_len, queue.lost.len()), (2, 0));
    queue.leaves(0, false);
    queue.give_way(1, one, one, 100_000).unwrap();
    assert_eq!((queue.parked_len, queue.lost[0].receivers), (0, 2));
    queue.check();
}

/// What a lane says is being written is that or more. A message waits there
/// only until the output has answered, and one that has left makes room for
/// another before its lane knows it.
#[test]
fn a_message_written_leaves_memory_before_the_core_looks() {
    let mut queue = Outputs::new(512);
    let client = ConnectionGeneration::new(1);
    queue.comes(message(1, 0, 256 << 10), [1]);
    queue.give();
    let taken = queue.taken_bytes();
    assert!(!queue.fits(1, 1, taken));
    queue.leaves(0, false);
    assert_eq!((queue.taken_bytes(), queue.writing), (0, 0));
    assert!(!queue.open(client), "the lane has not asked its output");
    let gone = queue.gone[&connection(1)];
    queue.output_gone(client, gone, false);
    assert!(queue.open(client));
    queue.check();
}

/// The point that a lane waits for is where half of what is being written has
/// left, by number and by bytes. A few long messages reach it though they are
/// far from half of the window.
#[test]
fn a_few_long_messages_wake_the_core_when_half_have_left() {
    const LIMIT: u64 = 1 << 24;
    let mut queue = Outputs::new(512);
    for order in 1..=5 {
        queue.comes(message(order, 0, 64 << 10), [1]);
        if order < 5 {
            queue.give();
        } else {
            queue.park_front_pending().unwrap();
        }
    }
    let point = queue.awaits(ConnectionGeneration::new(1), LIMIT).unwrap();
    let reached = |queue: &Outputs| queue.gone[&connection(1)].reaches(point);
    queue.leaves(0, false);
    assert!(!reached(&queue));
    queue.leaves(0, false);
    assert!(reached(&queue));
}

/// A lane waits until half of a large window has left, and the memory of the
/// others grows. When it is pressed, the first place of its smaller window is
/// farther: it does not ask for that one, for its output may have reached the
/// first already, and nobody would say so.
#[test]
fn a_lane_that_is_pressed_never_waits_for_a_farther_point() {
    const LIMIT: u64 = 1 << 24;
    let client = ConnectionGeneration::new(1);
    let mut queue = Outputs::new(2 * QOS0_PARKED);
    let waits = |queue: &mut Outputs, order, bytes| {
        queue.comes(message(order, 0, bytes), [1]);
        queue.park_front_pending().unwrap();
    };
    // It took all that it was given while it waited: it is given more.
    queue.comes(message(1, 0, 300 << 10), [1]);
    queue.give();
    waits(&mut queue, 2, 300 << 10);
    queue.asks();
    queue.leaves(0, true);
    queue.serve(true);
    waits(&mut queue, 3, 300 << 10);
    assert!(queue.awaits(client, LIMIT).is_none(), "two of them at once");
    queue.serve(true);
    waits(&mut queue, 4, 1);
    let half = queue.awaits(client, LIMIT).expect("a full window");
    queue.asks();
    for order in 5..QOS0_PRESSED as u64 + 2 {
        waits(&mut queue, order, 1);
        assert!(queue.presses(client, LIMIT).is_none(), "not pressed yet");
    }
    waits(&mut queue, QOS0_PRESSED as u64 + 2, 1);
    let nearer = queue.presses(client, LIMIT).expect("a nearer point");
    assert!(half.reaches(nearer) && nearer != half);
    // No memory is free any more.
    let limit = queue.taken_bytes();
    let farther = queue.sent.get(&client).unwrap().first_place(QOS0_BYTES);
    assert!(!half.reaches(farther), "the case of this test");
    assert_eq!(queue.presses(client, limit), None);
    queue.check();
}

/// A message that its output refused is not being written, and the point that
/// the lane waited for may be beyond the last one: it asks again.
#[test]
fn a_lane_asks_again_once_its_output_refused_a_message() {
    const LIMIT: u64 = 1 << 24;
    let client = ConnectionGeneration::new(1);
    let mut queue = Outputs::new(512);
    for order in 1..=3 {
        queue.comes(message(order, 0, 300 << 10), [1]);
        if order < 3 {
            queue.give();
        } else {
            queue.park_front_pending().unwrap();
        }
    }
    let first = queue.awaits(client, LIMIT).unwrap();
    queue.asks();
    assert!(queue.front_ready().is_none());
    let (_, share) = queue.frames.pop().unwrap();
    let bytes = share.carried();
    queue.freed += share.end();
    let freed = queue.freed;
    queue.queue.freed(freed);
    queue.refused(client, bytes);
    queue.check();
    assert!(queue.front_ready().is_some(), "it is looked at again");
    let point = queue.awaits(client, LIMIT).unwrap();
    assert!(first.reaches(point));
    queue.asks();
    queue.leaves(0, true);
    queue.check();
    assert!(queue.awaits(client, LIMIT).is_none());
}

/// The room of a queue: the payload once, a part for each receiver, and
/// one receiver at least when it is empty.
#[test]
fn a_queue_has_room_for_as_many_receivers_as_its_bytes_hold() {
    let mut queue = Outputs::new(30);
    let one = message(1, 44, 1_000);
    let (payload, part) = (1_000, RECEIVER_BYTES + 44);
    assert_eq!(one.bytes(3), payload + 3 * part);
    let limit = payload + 24 * part;
    assert_eq!(queue.room(100, payload, part, limit), 24);
    assert_eq!(queue.room(100, payload + 1, part, limit), 23);
    assert_eq!(queue.room(4, payload, part, limit), 4);
    assert_eq!(queue.room(100, limit, part, limit), 1, "an empty queue");
    assert_eq!(queue.room(0, limit, part, limit), 0);
    queue.comes(one, [2]);
    assert_eq!(queue.bytes, payload + part);
    assert_eq!(queue.room(100, 9 * part, part, limit), 14);
    assert_eq!(queue.room(100, limit, part, limit), 0);
}

/// A stored QoS 0 message that its connection still writes when its session
/// ends counts what it did, until the end of the write.
#[test]
fn a_message_being_written_counts_after_its_session() {
    let mut owner = world();
    let mut copy = Delivery::metadata(
        WorkCursor::unordered(delivery(0)),
        TARGET,
        Revision::new(1),
        Qos::AtMostOnce,
        None,
    );
    copy.cause = DeliveryCause::RetainedReplay;
    copy.topic = Some(bytes(b"topic"));
    copy.payload = Some(bytes(b"payload"));
    owner.pubsub.deliveries.push(copy).unwrap();
    let loaded = owner.pubsub.loaded_bytes();
    assert_eq!(loaded, b"topicpayload".len() as u64);
    let consumed = apply(&mut owner, Input::WorkAvailable { session: TARGET });
    let (effect, command) = consumed
        .iter()
        .find_map(|(effect, asked)| match asked {
            Effect::Persist { command } => Some((*effect, command.clone())),
            _ => None,
        })
        .unwrap();
    let sent = known(&mut owner, effect, &command);
    let [(effect, Effect::EmitQos0 { connection, .. })] = sent.as_slice() else {
        panic!("the message is sent: {sent:?}");
    };
    owner.pubsub.retire_session(TARGET);
    assert_eq!(owner.pubsub.loaded_bytes(), loaded);
    apply(
        &mut owner,
        Input::FrameResult {
            effect: *effect,
            connection: *connection,
            progress: FrameProgress::Written {
                confirmed: 20,
                total: 20,
            },
        },
    );
    assert_eq!(owner.pubsub.loaded_bytes(), 0);
}

/// The records of one receiver fit in the half of what it counts; the
/// other half is for its connection and the start of its packet.
#[test]
fn the_part_of_a_receiver_covers_its_records() {
    let records = size_of::<Volatile>();
    assert!(
        2 * records as u64 <= RECEIVER_BYTES,
        "{records} bytes of records"
    );
}

/// A read of stored work takes the room of its page before it is asked for:
/// beside at most half of the limit, or within it. It holds it until its page
/// has come.
#[test]
fn a_read_takes_the_room_of_its_page_before_it_is_asked_for() {
    // The limit, what is loaded already, and whether the read has room.
    for (limit, beside, room) in [
        (1, 0, true),
        (1, 1, false),
        (PAGE_BYTES, PAGE_BYTES / 2, true),
        (PAGE_BYTES, PAGE_BYTES / 2 + 1, false),
        (3 * PAGE_BYTES, 2 * PAGE_BYTES, true),
        (3 * PAGE_BYTES, 2 * PAGE_BYTES + 1, false),
    ] {
        let case = (limit, beside);
        let mut owner = world();
        owner.pubsub.outgoing_limit = limit;
        if beside > 0 {
            let mut other = Delivery::metadata(
                WorkCursor::unordered(delivery(100)),
                OTHER,
                Revision::new(1),
                Qos::AtLeastOnce,
                None,
            );
            other.topic = Some(bytes(b""));
            let payload = vec![b'q'; beside as usize];
            other.payload = Some(SharedBytes::copy_from(&payload, payload.len()).unwrap());
            owner.pubsub.deliveries.push(other).unwrap();
        }
        assert_eq!(owner.pubsub.loaded_bytes(), beside, "{case:?}");
        owner.mark_session_dirty(TARGET, true);
        owner.pubsub.rebuild_indices();
        let refused = match owner.step_checked(Input::WorkAvailable { session: TARGET }, TURN) {
            StepOutcome::NeedCapacity { need, .. } => {
                assert_eq!(
                    (need.resource, need.amount),
                    (Resource::PayloadBytes, PAGE_BYTES),
                    "{case:?}"
                );
                true
            }
            StepOutcome::Applied { .. } => {
                assert_eq!(owner.pubsub.taken_bytes(), beside + PAGE_BYTES, "{case:?}");
                false
            }
            other => panic!("{case:?}: {other:?}"),
        };
        assert_eq!(refused, !room, "{case:?}");
    }
    // One session, one read, then its page.
    let mut owner = world();
    owner.mark_session_dirty(TARGET, true);
    let (_, read) = run(&mut owner, Vec::new());
    assert_eq!(owner.pubsub.taken_bytes(), PAGE_BYTES);
    let (_, item) = recovered(0, Qos::AtLeastOnce, None, b"payload");
    page(&mut owner, read.unwrap().0, core::slice::from_ref(&item));
    assert_eq!(owner.pubsub.taken_bytes(), carried(&item));
}

/// A read whose connection ended holds the room of its page until the page has
/// come: the store may still be reading it.
#[test]
fn a_page_holds_its_room_after_its_connection() {
    let mut owner = world();
    owner.mark_session_dirty(TARGET, true);
    let read = run(&mut owner, Vec::new()).1.unwrap().0;
    apply(
        &mut owner,
        Input::ConnectionClosed {
            connection: CONNECTION,
        },
    );
    assert_eq!(owner.pubsub.taken_bytes(), PAGE_BYTES);
    page(&mut owner, read, &[]);
    owner.page_gone(read);
    assert_eq!(owner.pubsub.taken_bytes(), 0);
}

/// A page that is empty because its first message weighs more than it was to
/// carry is asked for again from the same place, for the weight of that
/// message if half of the room is not free for more, once: the next read is for
/// an ordinary page.
#[test]
fn a_message_longer_than_a_page_is_read_alone() {
    let mut owner = world();
    owner.pubsub.outgoing_limit = 6 * PAGE_BYTES;
    owner.mark_session_dirty(TARGET, true);
    let ask = |owner: &mut Owner| {
        owner.pubsub.rebuild_indices();
        let read = apply(owner, Input::WorkAvailable { session: TARGET });
        let [(effect, Effect::LoadWork { after, bytes, .. })] = read.as_slice() else {
            panic!("a read: {read:?}");
        };
        (*effect, *after, *bytes)
    };
    let (effect, after, bytes) = ask(&mut owner);
    assert_eq!((after, bytes), (None, PAGE_BYTES));
    let weight = 3 * PAGE_BYTES;
    let answer = |effect, items: &[WorkItem], next, left_out| Input::WorkPage {
        effect,
        session: TARGET,
        items: BoundedVec::from_slice(items, items.len()).unwrap(),
        next,
        left_out,
        frontier: None,
        read_rev: Revision::new(99),
    };
    apply(&mut owner, answer(effect, &[], None, weight));
    assert_eq!(owner.pubsub.taken_bytes(), 0);
    let (effect, after, bytes) = ask(&mut owner);
    assert_eq!((after, bytes), (None, weight));
    assert_eq!(owner.pubsub.taken_bytes(), weight);
    let (_, item) = recovered(0, Qos::AtLeastOnce, None, b"payload");
    let next = Some(item.cursor());
    apply(&mut owner, answer(effect, &[item], next, 0));
    assert_eq!(
        owner.pubsub.connections.page_bytes(CONNECTION),
        PAGE_BYTES,
        "the weight was for one read"
    );
}

/// What `item` counts once it is loaded.
fn carried(item: &WorkItem) -> u64 {
    carried_bytes(&item.topic, &item.payload, item.properties.as_deref())
}

/// The PUBLISH of `item` is written, up to its last byte or not.
fn written(owner: &mut Owner, item: &WorkItem, whole: bool) {
    let slot = owner.pubsub.delivery(item.delivery).unwrap();
    let (effect, connection) = owner.pubsub.deliveries.row(slot).frame.unwrap();
    let said = apply(
        owner,
        Input::FrameResult {
            effect,
            connection,
            progress: FrameProgress::Written {
                confirmed: 20 - u64::from(!whole),
                total: 20,
            },
        },
    );
    assert!(said.is_empty(), "{said:?}");
}

/// A stored message gives its content back once the transport has its last
/// byte, not before; its row stays until the acknowledgement. The next
/// connection reads the content again and is sent the same PUBLISH.
#[test]
fn a_written_message_gives_its_content_back() {
    let mut owner = world();
    let (packet_id, store) = sent_and_next(&mut owner);
    let loaded = owner.pubsub.loaded_bytes();
    assert!(loaded > 0);
    written(&mut owner, &store[0], false);
    assert_eq!(owner.pubsub.loaded_bytes(), loaded);
    written(&mut owner, &store[0], true);
    assert_eq!(owner.pubsub.loaded_bytes(), 0);
    apply(
        &mut owner,
        Input::ConnectionClosed {
            connection: CONNECTION,
        },
    );
    resume(&mut owner, ConnectionGeneration::new(11));
    let connack = apply(&mut owner, Input::WorkAvailable { session: TARGET });
    let mut resent = Vec::new();
    run_resumed(&mut owner, connack, &store[..1], &mut resent);
    let [
        Resent::Publish {
            packet_id: again,
            dup: true,
            payload,
            ..
        },
    ] = resent.as_slice()
    else {
        panic!("the PUBLISH is sent again, once: {resent:?}");
    };
    assert_eq!(
        (*again, payload.as_slice()),
        (packet_id.get(), &b"payload"[..])
    );
}

/// A page that shows again a message written on this connection, and not
/// acknowledged yet, does not load its content; nor that of a message
/// that awaits its PUBCOMP, whose PUBREL needs none.
#[test]
fn a_page_loads_no_content_that_is_not_to_be_sent() {
    let mut owner = world();
    let (_, store) = sent_and_next(&mut owner);
    written(&mut owner, &store[0], true);
    owner.mark_session_dirty(TARGET, true);
    owner.pubsub.rebuild_indices();
    let read = apply(&mut owner, Input::WorkAvailable { session: TARGET });
    let [(effect, Effect::LoadWork { .. })] = read.as_slice() else {
        panic!("a read: {read:?}");
    };
    let released = WorkItem {
        qos: Qos::ExactlyOnce,
        claim: Some(DeliveryClaim {
            operation: OperationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(1),
                LogicalOwnerId::new(4),
                OperationSeq::new(77),
            ),
            packet_id: OutboundPacketId::new(77).unwrap(),
            await_pubcomp: true,
        }),
        ..recovered(2, Qos::ExactlyOnce, None, b"released").1
    };
    let items = [store[0].clone(), store[1].clone(), released];
    apply(
        &mut owner,
        Input::WorkPage {
            effect: *effect,
            session: TARGET,
            items: BoundedVec::from_slice(&items, 3).unwrap(),
            next: None,
            left_out: 0,
            frontier: None,
            read_rev: Revision::new(99),
        },
    );
    assert_eq!(owner.pubsub.deliveries.len(), 3);
    assert_eq!(owner.pubsub.loaded_bytes(), carried(&store[1]));
}

/// A message at QoS 2 whose PUBREC came needs its content no more, whatever
/// was said of its write: it is given back, and no page brings it again while
/// its PUBREL waits for the store.
#[test]
fn a_received_message_holds_no_content() {
    let connection = ConnectionKey {
        session: TARGET,
        generation: CONNECTION,
    };
    for dropped in [false, true] {
        let mut owner = world();
        queued(&mut owner, 0);
        owner.pubsub.deliveries.row_mut(0).qos = Qos::ExactlyOnce;
        let claim = apply(&mut owner, Input::WorkAvailable { session: TARGET });
        let (effect, Effect::Persist { command }) = &claim[0] else {
            panic!("a claim: {claim:?}");
        };
        let sent = known(&mut owner, *effect, command);
        let (_, Effect::EmitPublish { packet_id, .. }) = sent[0] else {
            panic!("the message is sent: {sent:?}");
        };
        let target = owner.qos2_ack_target(connection, packet_id, Qos2Ack::Pubrec);
        let received = apply(
            &mut owner,
            Input::ObservedQos2Ack {
                connection,
                kind: Qos2Ack::Pubrec,
                packet_id,
                reason: 0,
                target,
            },
        );
        let (effect, Effect::Persist { command }) = &received[0] else {
            panic!("a PUBREL to prepare: {received:?}");
        };
        if dropped {
            owner.pubsub.deliveries.drop_content(0);
        }
        let row = owner.pubsub.deliveries.row(0);
        assert!(!row.wants_content(ConnectionGeneration::new(11)));
        assert!(!owner.pubsub.deliveries.lacks_content(TARGET));
        known(&mut owner, *effect, command);
        assert_eq!(owner.pubsub.loaded_bytes(), 0);
    }
}

/// The connection that OTHER opens (`other_resumes`).
const OTHER_CONNECTION: ConnectionGeneration = ConnectionGeneration::new(12);

fn other_resumes(owner: &mut Owner) {
    let connection = OTHER_CONNECTION;
    let client_id = bytes(b"other");
    for input in [
        Input::Packet {
            connection,
            ingress_order: 0,
            packet: InboundPacket::ConnectResume { client_id },
        },
        Input::ConnectionSettings {
            connection,
            receive_maximum: 8,
            maximum_packet_size: 65536,
        },
    ] {
        apply(owner, input);
    }
}

/// A payload of `kib` KiB.
fn payload(kib: usize) -> SharedBytes {
    SharedBytes::copy_from(&vec![b'p'; kib << 10], kib << 10).unwrap()
}

/// What a message of `kib` KiB counts.
fn weight(kib: usize) -> u64 {
    carried_bytes(&bytes(b"topic"), &payload(kib), None)
}

/// A shard learns the message `index` of `kib` KiB, claimed for `session`, and
/// gives it to its connection: its frame, and whether its end is reported.
/// None if it is kept, with its content or not.
fn given(
    owner: &mut Owner,
    session: SessionId,
    index: u8,
    kib: usize,
) -> Option<(EffectId, ConnectionKey, bool)> {
    given_payload(owner, session, index, payload(kib))
}

/// The same with `payload`.
fn given_payload(
    owner: &mut Owner,
    session: SessionId,
    index: u8,
    payload: SharedBytes,
) -> Option<(EffectId, ConnectionKey, bool)> {
    let claim = super::super::super::shard::DelegatedClaim {
        delivery: delivery(u32::from(index)),
        target: session,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        retain: false,
        claim_operation: claimed(index).claim.unwrap().operation,
        packet_id: claimed(index).claim.unwrap().packet_id,
        generation: owner.connection_of(session).unwrap(),
    };
    let outcome =
        owner.step_shard_inline_committed(&claim, bytes(b"topic"), payload, None, None, None);
    assert!(matches!(outcome, ShardStepOutcome::Applied { .. }));
    match drain(owner).pop() {
        Some((
            effect,
            Effect::EmitPublish {
                connection, report, ..
            },
        )) => Some((effect, connection, report)),
        None => None,
        other => panic!("{other:?}"),
    }
}

/// Below half of the room, one write in 32 KiB is reported, and its report is
/// that of those before it, even if its own message was acknowledged first.
#[test]
fn one_report_covers_the_writes_before_it() {
    for early in [false, true] {
        let mut owner = world();
        let frames: Vec<_> = (0..4)
            .map(|index| given(&mut owner, TARGET, index, 12).unwrap())
            .collect();
        let reported: Vec<_> = frames.iter().map(|frame| frame.2).collect();
        assert_eq!(reported, [false, false, true, false]);
        if early {
            let finish = acknowledged(&mut owner, 1, &claimed(2));
            let [(effect, Effect::Persist { command }), ..] = finish.as_slice() else {
                panic!("a finish: {finish:?}");
            };
            known(&mut owner, *effect, command);
            assert_eq!(owner.pubsub.deliveries.len(), 3);
        }
        whole(&mut owner, frames[2].0, frames[2].1);
        assert_eq!(owner.pubsub.loaded_bytes(), weight(12), "the last one");
    }
}

/// So is any other word of the transport on that frame, which has passed those
/// before it: here that the frame itself is not to be written.
#[test]
fn a_frame_that_is_not_written_covers_the_writes_before_it() {
    let mut owner = world();
    let frames: Vec<_> = (0..3)
        .map(|index| given(&mut owner, TARGET, index, 12).unwrap())
        .collect();
    let (effect, connection, true) = frames[2] else {
        panic!("a report: {frames:?}");
    };
    apply(
        &mut owner,
        Input::FrameResult {
            effect,
            connection,
            progress: FrameProgress::Expired,
        },
    );
    assert_eq!(owner.pubsub.loaded_bytes(), weight(12), "its own content");
}

/// A message that brings the room above its half is reported once written:
/// what no report tells fills half of it at most.
#[test]
fn every_write_is_reported_above_half_of_the_room() {
    let mut owner = world();
    owner.pubsub.outgoing_limit = 4 * weight(1);
    let reported: Vec<_> = (0..4)
        .map(|index| given(&mut owner, TARGET, index, 1).unwrap().2)
        .collect();
    assert_eq!(reported, [false, false, true, true]);
}

/// A client that wrote all it was given is read for again, without an
/// acknowledgement, even if the others came to wait for room meanwhile: what no
/// report tells is less than its first limit. Only the writes that are to be
/// reported are. Four messages weigh that limit to the byte, or nine weigh more.
#[test]
fn a_client_that_wrote_all_it_was_given_is_read_for() {
    let quarter = (16 << 10) - b"topic".len();
    for (count, length) in [(4, quarter), (9, 31 << 10)] {
        let mut owner = world_with_exchanges(16);
        owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 16;
        let frames: Vec<_> = (0..count)
            .map(|index| {
                let payload = SharedBytes::copy_from(&vec![b'p'; length], length).unwrap();
                given_payload(&mut owner, TARGET, index, payload).unwrap()
            })
            .collect();
        assert!(owner.pubsub.loaded_bytes() >= CLIENT_BYTES);
        owner.mark_session_dirty(TARGET, true);
        owner.pubsub.rebuild_indices();
        owner.set_page_reads_wait(true);
        assert!(!owner.has_ready_work(TARGET));
        for (effect, connection, _) in frames.into_iter().filter(|frame| frame.2) {
            whole(&mut owner, effect, connection);
        }
        assert!(owner.has_ready_work(TARGET), "{count} messages");
        assert_eq!(owner.last_inline_ready_target(), Some(TARGET));
    }
}

/// TARGET's turns until it has nothing to do, its store holding `store`: each
/// claim commits, a page holds what the read asked for, and nothing is
/// written. Returns the frames it was given.
fn unwritten(owner: &mut Owner, store: &[WorkItem]) -> Vec<(EffectId, ConnectionKey)> {
    let mut frames = Vec::new();
    let mut effects = Vec::new();
    for _ in 0..64 {
        while !effects.is_empty() {
            let (effect, asked) = effects.remove(0);
            effects.extend(match asked {
                Effect::Persist { command } => known(owner, effect, &command),
                Effect::LoadWork {
                    after,
                    bytes,
                    limit,
                    ..
                } => {
                    let mut room = bytes;
                    let rest: Vec<_> = (store.iter())
                        .filter(|item| after.is_none_or(|after| item.cursor() > after))
                        .cloned()
                        .collect();
                    let fit = (rest.iter())
                        .take(limit as usize)
                        .take_while(|item| {
                            let left = room.checked_sub(carried(item));
                            room = left.unwrap_or(0);
                            left.is_some()
                        })
                        .count();
                    let next = (0 < fit && fit < rest.len()).then(|| rest[fit - 1].cursor());
                    let short = fit < rest.len().min(limit as usize);
                    let left_out = if short { carried(&rest[fit]) } else { 0 };
                    apply(
                        owner,
                        Input::WorkPage {
                            effect,
                            session: TARGET,
                            items: BoundedVec::from_slice(&rest[..fit], fit).unwrap(),
                            next,
                            left_out,
                            frontier: None,
                            read_rev: Revision::new(99),
                        },
                    )
                }
                Effect::EmitPublish { connection, .. } => {
                    frames.push((effect, connection));
                    Vec::new()
                }
                _ => Vec::new(),
            });
        }
        if !owner.has_ready_work(TARGET) {
            return frames;
        }
        effects = apply(owner, Input::WorkAvailable { session: TARGET });
    }
    panic!("the session never went idle");
}

/// `count` messages of `kib` KiB for TARGET, as the store holds them.
fn stored(count: u32, kib: usize) -> Vec<WorkItem> {
    (0..count)
        .map(|index| WorkItem {
            payload: payload(kib),
            ..recovered(index, Qos::AtLeastOnce, None, b"").1
        })
        .collect()
}

/// A connection writes in a turn of the runtime what it holds, no more: up to
/// 1 MiB of long messages, read by whole pages, where half of the room is free.
#[test]
fn a_client_that_reads_gets_long_stored_messages_in_few_turns() {
    let store = stored(48, 60);
    let mut owner = world_with_exchanges(64);
    owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 256;
    owner.mark_session_dirty(TARGET, true);
    let mut turns = Vec::new();
    loop {
        let frames = unwritten(&mut owner, &store);
        if frames.is_empty() {
            break;
        }
        turns.push(frames.len());
        for (effect, connection) in frames {
            whole(&mut owner, effect, connection);
        }
    }
    assert_eq!(turns, [18, 18, 12]);
}

/// A read that finds no row waits for the room of the least page, not for that
/// of the long one that it would ask for.
#[test]
fn a_read_without_a_row_waits_for_the_least_page() {
    let store = stored(2, 40);
    let mut owner = world();
    owner.mark_session_dirty(TARGET, true);
    let read = run(&mut owner, Vec::new()).1.unwrap().0;
    let mut effects = apply(
        &mut owner,
        Input::WorkPage {
            effect: read,
            session: TARGET,
            items: BoundedVec::from_slice(&store[..1], 1).unwrap(),
            next: Some(store[0].cursor()),
            left_out: carried(&store[1]),
            frontier: None,
            read_rev: Revision::new(99),
        },
    );
    let mut others = 100..;
    while owner.pubsub.free_rows() > 0 {
        let row = Delivery::metadata(
            WorkCursor::unordered(delivery(others.next().unwrap())),
            OTHER,
            Revision::new(1),
            Qos::AtLeastOnce,
            None,
        );
        owner.pubsub.deliveries.push(row).unwrap();
    }
    // The message is claimed and sent, then the next page is wanted.
    loop {
        let Some((effect, asked)) = effects.pop() else {
            owner.pubsub.rebuild_indices();
            match owner.step_checked(Input::WorkAvailable { session: TARGET }, TURN) {
                StepOutcome::Applied { .. } => effects = drain(&mut owner),
                StepOutcome::NeedCapacity { need, .. } => {
                    assert_eq!(need.amount, PAGE_BYTES);
                    return;
                }
                other => panic!("{other:?}"),
            }
            assert!(!effects.is_empty(), "nothing is asked for");
            continue;
        };
        if let Effect::Persist { command } = asked {
            effects.extend(known(&mut owner, effect, &command));
        }
    }
}

/// What a client holds past 64 KiB stays within half of the room, beside which
/// a message of any length has some: it makes nobody wait.
#[test]
fn what_a_client_holds_past_its_first_limit_leaves_half_of_the_room() {
    let store = stored(48, 40);
    let mut owner = world_with_exchanges(64);
    let limit = 16 * weight(40);
    owner.pubsub.outgoing_limit = limit;
    owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 256;
    owner.mark_session_dirty(TARGET, true);
    assert_eq!(unwritten(&mut owner, &store).len(), 8);
    let taken = owner.pubsub.taken_bytes();
    assert!(taken <= limit / 2, "{taken} of {limit}");
    assert!(owner.pubsub.has_room(taken, limit));
}

/// The limit of a client moves with what the others hold. One that was held by
/// it is read for after its next write, even if the others made it room
/// between two of its own.
#[test]
fn a_client_is_read_for_when_another_one_has_moved_its_limit() {
    let store = stored(16, 40);
    let mut owner = world_with_exchanges(64);
    owner.pubsub.outgoing_limit = 12 * weight(40);
    owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 256;
    other_resumes(&mut owner);
    owner.mark_session_dirty(TARGET, true);
    let frames = unwritten(&mut owner, &store);
    assert_eq!(frames.len(), 6);
    let (effect, other, _) = given(&mut owner, OTHER, 60, 40).unwrap();
    for (effect, connection) in &frames[..2] {
        whole(&mut owner, *effect, *connection);
    }
    assert!(!owner.has_ready_work(TARGET), "the other one has its room");
    whole(&mut owner, effect, other);
    assert_ne!(owner.last_inline_ready_target(), Some(TARGET));
    whole(&mut owner, frames[2].0, frames[2].1);
    assert_eq!(owner.last_inline_ready_target(), Some(TARGET));
}

/// While others wait for room, or for their turn to read, a client has no more
/// than its first limit: it does not wait among them for the rest.
#[test]
fn a_client_does_not_wait_with_the_others_past_its_first_limit() {
    for (count, reads) in [(1, true), (2, false)] {
        let mut owner = world();
        for index in 0..count {
            given(&mut owner, TARGET, index, 40).unwrap();
        }
        owner.mark_session_dirty(TARGET, true);
        owner.pubsub.rebuild_indices();
        assert!(owner.has_ready_work(TARGET), "half of the room is free");
        owner.set_page_reads_wait(true);
        assert_eq!(owner.has_ready_work(TARGET), reads, "{count} messages");
    }
}

/// The report of a written message may be left unread, except while a session
/// with something to read, and room in its window, has no read in flight.
#[test]
fn a_session_may_wait_for_room_while_it_could_read_and_does_not() {
    let mut owner = world();
    assert!(!owner.reads_may_wait(), "nothing to read");
    owner.mark_session_dirty(TARGET, true);
    owner.pubsub.rebuild_indices();
    assert!(owner.reads_may_wait());
    let read = run(&mut owner, Vec::new()).1.unwrap().0;
    assert!(!owner.reads_may_wait(), "its read is in flight");
    page(&mut owner, read, &[]);
    assert!(!owner.reads_may_wait(), "it has read all");
    owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 1;
    given(&mut owner, TARGET, 0, 1).unwrap();
    owner.mark_session_dirty(TARGET, true);
    assert!(!owner.reads_may_wait(), "only an acknowledgement helps it");
}

/// Past half of the room, nothing is read for a client that holds 64 KiB, and
/// no message is claimed for it with its content: it goes on once it wrote
/// enough of them.
#[test]
fn a_client_that_holds_enough_is_read_for_once_it_wrote() {
    let store = stored(8, 30);
    let mut owner = world();
    owner.pubsub.outgoing_limit = 8 * weight(30);
    owner.enable_inline_claims();
    owner.mark_session_dirty(TARGET, true);
    // Two pages of two messages: the first leaves it below its share.
    let frames = unwritten(&mut owner, &store);
    assert_eq!(frames.len(), 4);
    whole(&mut owner, frames[0].0, frames[0].1);
    assert!(!owner.has_ready_work(TARGET), "it holds 90 KiB");
    whole(&mut owner, frames[1].0, frames[1].1);
    assert!(owner.has_ready_work(TARGET));
    assert_eq!(owner.last_inline_ready_target(), Some(TARGET));
    assert_eq!(unwritten(&mut owner, &store).len(), 2);
}

#[test]
fn a_client_that_holds_enough_is_given_no_claimed_content() {
    let mut owner = world();
    owner.pubsub.outgoing_limit = 4 * weight(40);
    owner.enable_inline_claims();
    owner.mark_session_dirty(TARGET, true);
    let read = run(&mut owner, Vec::new()).1.unwrap().0;
    page(&mut owner, read, &[]);
    let claimed = |owner: &Owner| {
        let target = super::super::super::routing::Selected {
            session: TARGET,
            revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            rap: false,
        };
        let taken = owner.pubsub.taken_bytes();
        (owner.plan_inline_claim_target(target, (taken, weight(1)), false)).is_some()
    };
    let first = given(&mut owner, TARGET, 0, 40).unwrap();
    assert!(claimed(&owner));
    assert!(given(&mut owner, TARGET, 1, 40).is_some());
    assert!(!claimed(&owner));
    // A shard that learns such a claim keeps it without its content.
    assert!(given(&mut owner, TARGET, 2, 1).is_none());
    assert_eq!(owner.pubsub.loaded_bytes(), 2 * weight(40));
    assert!(!owner.has_ready_work(TARGET));
    whole(&mut owner, first.0, first.1);
    assert!(owner.has_ready_work(TARGET), "the third is read");
}

/// What waits for a place of the window counts as well: acknowledgements that
/// come together would give it all to the connection.
#[test]
fn what_waits_for_the_window_counts_for_a_client() {
    let mut owner = world();
    owner.pubsub.outgoing_limit = 4 * weight(40);
    owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 2;
    for index in [0, 1] {
        assert!(given(&mut owner, TARGET, index, 1).is_some());
    }
    for index in [2, 3, 4] {
        assert!(given(&mut owner, TARGET, index, 40).is_none());
    }
    let full = 2 * weight(1) + 2 * weight(40);
    assert_eq!(owner.pubsub.loaded_bytes(), full, "the last is not kept");
}

/// While a read waits for room, a message is not claimed with its admission:
/// its content would take the room before the read.
#[test]
fn no_message_is_claimed_while_a_read_waits() {
    let mut owner = world();
    owner.enable_inline_claims();
    owner.mark_session_dirty(TARGET, true);
    let read = run(&mut owner, Vec::new()).1.unwrap().0;
    page(&mut owner, read, &[]);
    for waits in [false, true] {
        owner.set_page_reads_wait(waits);
        let target = super::super::super::routing::Selected {
            session: TARGET,
            revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            rap: false,
        };
        assert_eq!(owner.plan_inline_claim(target, 1, false).is_none(), waits);
    }
}

/// What waits behind a message without its content does not keep it from being
/// read, whatever it weighs: it leaves after it.
#[test]
fn a_client_is_read_for_whatever_waits_behind_the_message_it_lacks() {
    let mut owner = world();
    // The two that wait fill half of the room.
    owner.pubsub.outgoing_limit = 4 * weight(40);
    owner.set_page_reads_wait(true);
    assert!(given(&mut owner, TARGET, 0, 1).is_none());
    owner.set_page_reads_wait(false);
    for index in [1, 2] {
        assert!(given(&mut owner, TARGET, index, 40).is_none());
    }
    assert_eq!(owner.pubsub.loaded_bytes(), 2 * weight(40));
    assert!(owner.has_ready_work(TARGET));
}

/// What a session holds is what its connection may still be sent. A message of
/// the last one that was acknowledged, and that the store has still to know,
/// hides nothing. One that was not is read again first: what waits behind it
/// does not count.
#[test]
fn a_message_of_the_last_connection_is_waited_for_unless_it_is_over() {
    for over in [true, false] {
        let mut owner = world();
        let (effect, last, _) = given(&mut owner, TARGET, 0, 1).unwrap();
        whole(&mut owner, effect, last);
        if over {
            let finish = acknowledged(&mut owner, 1, &claimed(0));
            assert!(matches!(finish[..], [(_, Effect::Persist { .. }), ..]));
        }
        apply(
            &mut owner,
            Input::ConnectionClosed {
                connection: CONNECTION,
            },
        );
        let connection = ConnectionGeneration::new(11);
        resume(&mut owner, connection);
        for index in [1, 2] {
            assert_eq!(given(&mut owner, TARGET, index, 40).is_some(), over);
        }
        assert_eq!(owner.pubsub.loaded_bytes(), 2 * weight(40));
        let held = owner.pubsub.deliveries.held(TARGET, connection);
        assert_eq!(held, if over { 2 * weight(40) } else { 0 });
    }
}

/// A read that finds no room is told how much it lacks, with a sixteenth more,
/// and who holds it: the connections that have something to write, with all
/// that their sessions hold. One that wrote what it was given is not there.
#[test]
fn a_read_that_lacks_room_knows_who_holds_it() {
    let mut owner = world();
    other_resumes(&mut owner);
    let (effect, target, _) = given(&mut owner, TARGET, 0, 40).unwrap();
    let (_, other, _) = given(&mut owner, OTHER, 1, 60).unwrap();
    // Its end is not reported: another, whose end is, tells it.
    given(&mut owner, OTHER, 2, 1).unwrap();
    let holder = |connection, bytes| Holder {
        connection,
        room: Room { bytes, places: 0 },
    };
    let both = [
        holder(target, weight(40)),
        holder(other, weight(60) + weight(1)),
    ];
    let mut holders = owner.page_holders();
    holders.sort_by_key(|holder| holder.connection.generation);
    assert_eq!(holders, both);

    let taken = weight(40) + weight(60) + weight(1);
    owner.pubsub.outgoing_limit = taken + PAGE_BYTES;
    assert_eq!(owner.page_lack(PAGE_BYTES), None);
    owner.pubsub.outgoing_limit = taken;
    let missing = |bytes| Some(Room { bytes, places: 0 });
    assert_eq!(owner.page_lack(100), missing(100 + taken / 16));
    // Below half of its part a read has room, whatever it takes.
    let over_half = taken - taken / 2;
    assert_eq!(owner.page_lack(1 << 20), missing(over_half + taken / 16));

    whole(&mut owner, effect, target);
    assert_eq!(owner.page_holders(), both[1..]);
}

/// A page of `items`, the last of TARGET's work, answers `read`.
fn page(owner: &mut Owner, read: EffectId, items: &[WorkItem]) -> Vec<(EffectId, Effect)> {
    apply(
        owner,
        Input::WorkPage {
            effect: read,
            session: TARGET,
            items: BoundedVec::from_slice(items, items.len()).unwrap(),
            next: None,
            left_out: 0,
            frontier: None,
            read_rev: Revision::new(99),
        },
    )
}

/// The frame of `effect` is written to its end.
fn whole(
    owner: &mut Owner,
    effect: EffectId,
    connection: ConnectionKey,
) -> Vec<(EffectId, Effect)> {
    apply(
        owner,
        Input::FrameResult {
            effect,
            connection,
            progress: FrameProgress::Written {
                confirmed: 20,
                total: 20,
            },
        },
    )
}

/// TARGET's turns until it has nothing to do: each claim commits, each
/// PUBLISH is written to its end. Returns the packet identifiers sent, and
/// the read asked for, with what it starts after.
fn run(
    owner: &mut Owner,
    mut effects: Vec<(EffectId, Effect)>,
) -> (
    Vec<OutboundPacketId>,
    Option<(EffectId, Option<WorkCursor>)>,
) {
    let mut sent = Vec::new();
    for _ in 0..64 {
        while !effects.is_empty() {
            match effects.remove(0) {
                (effect, Effect::Persist { command }) => {
                    effects.extend(known(owner, effect, &command));
                }
                (
                    effect,
                    Effect::EmitPublish {
                        connection,
                        packet_id,
                        ..
                    },
                ) => {
                    sent.push(packet_id);
                    effects.extend(whole(owner, effect, connection));
                }
                (effect, Effect::EmitQos0 { connection, .. }) => {
                    effects.extend(whole(owner, effect, connection));
                }
                (effect, Effect::LoadWork { after, .. }) => return (sent, Some((effect, after))),
                _ => {}
            }
        }
        if !owner.has_ready_work(TARGET) {
            return (sent, None);
        }
        effects = apply(owner, Input::WorkAvailable { session: TARGET });
    }
    panic!("the session never went idle");
}

/// A client that does not acknowledge holds no room: what its window has no
/// place for gives its content back to a page that needs it. It causes no
/// read while it stays silent; its first acknowledgement causes one, from
/// the first message that lost its content, and the messages follow in
/// order.
#[test]
fn a_silent_client_gives_its_room_and_reads_nothing_until_it_acknowledges() {
    let mut owner = world();
    owner.enable_inline_claims();
    owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 2;
    let store: Vec<_> = (0..4)
        .map(|index| recovered(index, Qos::AtLeastOnce, None, b"payload").1)
        .collect();
    let one = carried(&store[0]);
    owner.mark_session_dirty(TARGET, true);
    let (_, read) = run(&mut owner, Vec::new());
    let loaded = page(&mut owner, read.unwrap().0, &store);
    // Two messages fill the window, and the two others wait, loaded.
    let (sent, read) = run(&mut owner, loaded);
    assert_eq!((sent.len(), read), (2, None));
    assert_eq!(owner.pubsub.loaded_bytes(), 2 * one);
    owner.pubsub.outgoing_limit = 2 * one;
    assert_eq!(owner.evict_unsendable_payloads(one), 2 * one);
    assert_eq!(owner.pubsub.loaded_bytes(), 0);
    // Silent: nothing to do, whatever is asked of it.
    for _ in 0..3 {
        assert_eq!(run(&mut owner, Vec::new()), (Vec::new(), None));
        assert!(apply(&mut owner, Input::WorkAvailable { session: TARGET }).is_empty());
        assert_eq!(owner.evict_unsendable_payloads(one), 0);
    }
    // One acknowledgement, one read, with the revision of the second message.
    let acked = apply(
        &mut owner,
        Input::Packet {
            connection: CONNECTION,
            ingress_order: 1,
            packet: InboundPacket::Puback {
                packet_id: sent[0],
                reason: 0,
            },
        },
    );
    let (sent, read) = run(&mut owner, acked);
    assert!(sent.is_empty());
    let (read, after) = read.expect("the acknowledgement opens a read");
    assert_eq!(after.map(|row| row.order_rev), Some(store[1].order_rev));
    let loaded = page(&mut owner, read, &store[1..]);
    let (sent, read) = run(&mut owner, loaded);
    assert_eq!((sent.len(), read), (1, None));
    let third = owner.pubsub.delivery(store[2].delivery).unwrap();
    assert!(owner.pubsub.deliveries.row(third).frame.is_some());
}

/// A session whose window was full waits in no line: the end of the exchange
/// that gives it a place names it, or nobody would read what it gave back.
#[test]
fn an_acknowledgement_that_opens_the_window_names_its_session() {
    let mut owner = world();
    owner.enable_inline_claims();
    owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 1;
    let store = [0, 1].map(|index| recovered(index, Qos::AtLeastOnce, None, b"payload").1);
    let one = carried(&store[0]);
    owner.mark_session_dirty(TARGET, true);
    let (_, read) = run(&mut owner, Vec::new());
    let loaded = page(&mut owner, read.unwrap().0, &store);
    let (sent, _) = run(&mut owner, loaded);
    owner.pubsub.outgoing_limit = one;
    assert_eq!(owner.evict_unsendable_payloads(one), one);
    let acked = apply(
        &mut owner,
        Input::Packet {
            connection: CONNECTION,
            ingress_order: 1,
            packet: InboundPacket::Puback {
                packet_id: sent[0],
                reason: 0,
            },
        },
    );
    let (effect, command) = acked
        .into_iter()
        .find_map(|(effect, asked)| match asked {
            Effect::Persist { command } => Some((effect, command)),
            _ => None,
        })
        .expect("the end of the exchange");
    assert!(!owner.has_ready_work(TARGET));
    known(&mut owner, effect, &command);
    assert!(owner.has_ready_work(TARGET) && reported_ready(&owner, TARGET));
}

/// A stored message to be sent at QoS 0 takes no place of a window, but does
/// not go before what waits for one: it gives its content back with it, and is
/// read and sent after it. A session without a connection gives all of them.
#[test]
fn a_stored_qos0_message_behind_a_full_window_gives_its_content_back() {
    let stored = |index, qos| recovered(index, qos, None, b"payload").1;
    let mut owner = world();
    owner.enable_inline_claims();
    owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 1;
    let store = [
        stored(0, Qos::AtLeastOnce),
        stored(1, Qos::AtLeastOnce),
        stored(2, Qos::AtMostOnce),
        stored(3, Qos::AtMostOnce),
    ];
    let one = carried(&store[0]);
    owner.mark_session_dirty(TARGET, true);
    let (_, read) = run(&mut owner, Vec::new());
    let loaded = page(&mut owner, read.unwrap().0, &store);
    let (sent, read) = run(&mut owner, loaded);
    assert_eq!((sent.len(), read), (1, None));
    owner.pubsub.outgoing_limit = 3 * one;
    // For one byte, all that waits behind the first is given back: what is
    // left never waits for a content that is not there.
    assert_eq!(owner.evict_unsendable_payloads(1), 3 * one);
    assert_eq!(owner.pubsub.loaded_bytes(), 0);
    assert_eq!(run(&mut owner, Vec::new()), (Vec::new(), None));
    let acked = apply(
        &mut owner,
        Input::Packet {
            connection: CONNECTION,
            ingress_order: 1,
            packet: InboundPacket::Puback {
                packet_id: sent[0],
                reason: 0,
            },
        },
    );
    let (read, after) = run(&mut owner, acked).1.expect("a read");
    assert_eq!(after.map(|row| row.order_rev), Some(store[0].order_rev));
    let loaded = page(&mut owner, read, &store[1..]);
    // The three are sent: the second waits for its PUBACK, the others left.
    assert_eq!(run(&mut owner, loaded).0.len(), 1);
    assert_eq!(owner.pubsub.deliveries.len(), 1);

    // First in the queue of a connection, it is sent at once and keeps its
    // content; of a session that has none, it gives it back.
    let mut owner = world();
    owner.mark_session_dirty(TARGET, true);
    let (_, read) = run(&mut owner, Vec::new());
    page(&mut owner, read.unwrap().0, &store[2..]);
    owner.pubsub.outgoing_limit = 2 * one;
    assert_eq!(owner.evict_unsendable_payloads(1), 0);
    apply(
        &mut owner,
        Input::ConnectionClosed {
            connection: CONNECTION,
        },
    );
    assert_eq!(owner.pubsub.loaded_bytes(), 0);
}

/// While the first read waits for room, a session gives back at once what it
/// cannot send, without another refusal: when a page brings it. When its
/// connection ends, and when a claim ends after its connection, it does so
/// whether a read waits or not.
#[test]
fn nothing_that_cannot_be_sent_stays_while_a_read_waits() {
    let store: Vec<_> = (0..4)
        .map(|index| recovered(index, Qos::AtLeastOnce, None, b"payload").1)
        .collect();
    let one = carried(&store[0]);
    for waits in [true, false] {
        let mut owner = world();
        owner.enable_inline_claims();
        owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 2;
        owner.mark_session_dirty(TARGET, true);
        let read = run(&mut owner, Vec::new()).1.unwrap().0;
        owner.set_page_reads_wait(waits);
        let mut effects = page(&mut owner, read, &store);
        let kept = if waits { 2 } else { 4 };
        assert_eq!(
            owner.pubsub.loaded_bytes(),
            kept * one,
            "the window has two"
        );

        // A claim is under way when the connection ends.
        if effects.is_empty() {
            effects = apply(&mut owner, Input::WorkAvailable { session: TARGET });
        }
        let (effect, command) = effects
            .into_iter()
            .find_map(|(effect, asked)| match asked {
                Effect::Persist { command } => Some((effect, command)),
                _ => None,
            })
            .expect("a claim");
        apply(
            &mut owner,
            Input::ConnectionClosed {
                connection: CONNECTION,
            },
        );
        assert_eq!(owner.pubsub.loaded_bytes(), one, "that of the claim");
        known(&mut owner, effect, &command);
        assert_eq!(owner.pubsub.loaded_bytes(), 0);
    }
}

/// The claims that reach a shard do not wait for the room that silent clients
/// hold: one that has no room is taken without its content, which its session
/// reads in its turn.
#[test]
fn a_claim_of_a_shard_does_not_wait_for_room() {
    let mut owner = world();
    other_resumes(&mut owner);
    owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 1;
    queued(&mut owner, 0);
    queued(&mut owner, 1);
    owner.pubsub.outgoing_limit = owner.pubsub.loaded_bytes();
    let claim = super::super::super::shard::DelegatedClaim {
        delivery: delivery(9),
        target: OTHER,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        retain: false,
        claim_operation: OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(4),
            OperationSeq::new(77),
        ),
        packet_id: OutboundPacketId::new(1).unwrap(),
        generation: OTHER_CONNECTION,
    };
    let outcome = owner.step_shard_inline_committed(
        &claim,
        bytes(b"topic"),
        bytes(b"payload"),
        None,
        None,
        None,
    );
    assert!(
        matches!(outcome, ShardStepOutcome::Applied { .. }),
        "the claims behind it would wait too: {outcome:?}"
    );
    let row = owner.pubsub.delivery(claim.delivery).unwrap();
    assert!(owner.pubsub.deliveries.row(row).payload.is_none());

    // The same claim again brings its content to the row, if it has room, and
    // no read waits for that room.
    let loaded = owner.pubsub.loaded_bytes();
    for (limit, wait, brought) in [
        (loaded, false, false),
        (4 * loaded, true, false),
        (4 * loaded, false, true),
    ] {
        owner.pubsub.outgoing_limit = limit;
        owner.set_page_reads_wait(wait);
        owner.step_shard_inline_committed(
            &claim,
            bytes(b"topic"),
            bytes(b"payload"),
            None,
            None,
            None,
        );
        let content = owner.pubsub.deliveries.row(row).payload.is_some();
        assert_eq!(content, brought, "{limit} {wait}");
        assert_eq!(owner.pubsub.loaded_bytes() > loaded, brought);
    }
}

/// A shard whose session is read to its end and has its lease published.
fn leased() -> Owner {
    let mut owner = world();
    owner.enable_inline_claims();
    owner.mark_session_dirty(TARGET, true);
    let read = run(&mut owner, Vec::new()).1.unwrap().0;
    page(&mut owner, read, &[]);
    owner.shard_lease_published(TARGET);
    assert!(!owner.has_ready_work(TARGET));
    owner
}

/// A message that its coordinator claimed as the store holds it: its payload
/// is its number.
fn claimed(index: u8) -> WorkItem {
    let claim = DeliveryClaim {
        operation: OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(4),
            OperationSeq::new(70 + u64::from(index)),
        ),
        packet_id: OutboundPacketId::new(1 + u16::from(index)).unwrap(),
        await_pubcomp: false,
    };
    recovered(u32::from(index), Qos::AtLeastOnce, Some(claim), &[index]).1
}

/// The message of the coordinator that tells the claim of `item`.
fn claim_arrives(owner: &mut Owner, item: &WorkItem) -> Vec<(EffectId, Effect)> {
    let claim = item.claim.unwrap();
    let claim = super::super::super::shard::DelegatedClaim {
        delivery: item.delivery,
        target: TARGET,
        target_revision: item.target_revision,
        qos: item.qos,
        retain: false,
        claim_operation: claim.operation,
        packet_id: claim.packet_id,
        generation: CONNECTION,
    };
    let (topic, payload) = (item.topic.clone(), item.payload.clone());
    let outcome = owner.step_shard_inline_committed(&claim, topic, payload, None, None, None);
    assert!(matches!(outcome, ShardStepOutcome::Applied { .. }));
    drain(owner)
}

/// The client acknowledges `item`, in its `order`th packet.
fn acknowledged(owner: &mut Owner, order: u64, item: &WorkItem) -> Vec<(EffectId, Effect)> {
    apply(
        owner,
        Input::Packet {
            connection: CONNECTION,
            ingress_order: order,
            packet: InboundPacket::Puback {
                packet_id: item.claim.unwrap().packet_id,
                reason: 0,
            },
        },
    )
}

/// While the lease of a session is published, its coordinator commits claims
/// that the shard learns after. A message that lost its content, or came when
/// there was no room for it, is read then, and the read does not bring a claim
/// whose message is still on its way: that message would deliver it a second
/// time, once the first is acknowledged.
#[test]
fn a_read_under_a_lease_only_gives_contents_back() {
    let store: Vec<_> = (0..4).map(claimed).collect();
    for came_without_room in [true, false] {
        let mut owner = leased();
        owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 2;
        let mut arrived = Vec::new();
        for item in &store[..2] {
            let effects = claim_arrives(&mut owner, item);
            deliver(&mut owner, effects, &store, &mut arrived);
        }
        assert_eq!(arrived, [0, 1]);
        // The third has no content, for want of room or for want of a place.
        owner.set_page_reads_wait(came_without_room);
        let effects = claim_arrives(&mut owner, &store[2]);
        deliver(&mut owner, effects, &store, &mut arrived);
        owner.set_page_reads_wait(false);
        if !came_without_room {
            owner.pubsub.outgoing_limit = 1;
            assert!(owner.evict_unsendable_payloads(1) > 0);
        }
        assert_eq!(owner.pubsub.loaded_bytes(), 0);

        // Two places: the third message is read and sent, the last is not.
        for (order, item) in (1..).zip(&store[..2]) {
            let effects = acknowledged(&mut owner, order, item);
            deliver(&mut owner, effects, &store[2..], &mut arrived);
        }
        assert_eq!(arrived, [0, 1, 2], "came without room: {came_without_room}");
        assert!(!owner.has_ready_work(TARGET));
        let effects = claim_arrives(&mut owner, &store[3]);
        deliver(&mut owner, effects, &store[3..], &mut arrived);
        assert_eq!(arrived, [0, 1, 2, 3]);
    }
}

/// The lease is withdrawn after such a read was asked for, and before its page
/// comes: the claim that the page holds and that the shard does not know is
/// still told by its own message.
#[test]
fn a_read_asked_for_under_a_lease_stays_one_when_the_lease_ends() {
    let store = [claimed(0), claimed(1)];
    let mut owner = leased();
    let mut arrived = Vec::new();
    owner.set_page_reads_wait(true);
    let effects = claim_arrives(&mut owner, &store[0]);
    owner.set_page_reads_wait(false);
    let read = run(&mut owner, effects).1.expect("it came without room").0;

    // The claims already told are applied before another read.
    owner.shard_notify_dirty(TARGET, false);
    owner.shard_fence_scans(TARGET, true);
    let effects = page(&mut owner, read, &store);
    deliver(&mut owner, effects, &[], &mut arrived);
    assert_eq!(arrived, [0]);
    let effects = claim_arrives(&mut owner, &store[1]);
    owner.shard_fence_scans(TARGET, false);
    deliver(&mut owner, effects, &store, &mut arrived);
    for (order, item) in (1..).zip(&store) {
        let effects = acknowledged(&mut owner, order, item);
        deliver(&mut owner, effects, &[], &mut arrived);
    }
    assert_eq!(arrived, [0, 1]);
}

/// TARGET's turns until it has nothing to do: `store` answers its reads, each
/// PUBLISH is written to its end. `arrived` gets the first byte of each
/// payload; returns the packet identifier of the last one that has one.
fn deliver(
    owner: &mut Owner,
    mut effects: Vec<(EffectId, Effect)>,
    store: &[WorkItem],
    arrived: &mut Vec<u8>,
) -> Option<OutboundPacketId> {
    let mut last = None;
    for _ in 0..64 {
        while !effects.is_empty() {
            let (effect, asked) = effects.remove(0);
            effects.extend(match asked {
                Effect::Persist { command } => known(owner, effect, &command),
                Effect::LoadWork { after, .. } => {
                    let rest = store
                        .iter()
                        .filter(|item| after.is_none_or(|after| item.cursor() > after));
                    page(owner, effect, &rest.cloned().collect::<Vec<_>>())
                }
                Effect::EmitPublish {
                    connection,
                    packet_id,
                    payload,
                    ..
                } => {
                    arrived.push(payload.as_slice()[0]);
                    last = Some(packet_id);
                    whole(owner, effect, connection)
                }
                Effect::EmitQos0 {
                    connection,
                    payload,
                    ..
                } => {
                    arrived.push(payload.as_slice()[0]);
                    whole(owner, effect, connection)
                }
                _ => Vec::new(),
            });
        }
        if !owner.has_ready_work(TARGET) {
            return last;
        }
        effects = apply(owner, Input::WorkAvailable { session: TARGET });
    }
    panic!("the session never went idle");
}

/// A message that gave its content back finds room for it again, whatever
/// waits behind it: a QoS 0 message that fills most of the room, which is not
/// sent before it, would keep it out for good. The client acknowledges, and
/// all arrive in order.
#[test]
fn a_message_finds_room_again_whatever_waits_behind_it() {
    let store = [
        (Qos::AtLeastOnce, 8),
        (Qos::AtLeastOnce, 8),
        (Qos::AtMostOnce, 40),
        (Qos::AtMostOnce, 2),
    ];
    let store: Vec<_> = (0u8..)
        .zip(store)
        .map(|(index, (qos, kib))| {
            let mut item = recovered(u32::from(index), qos, None, b"").1;
            item.payload = SharedBytes::copy_from(&vec![index; kib << 10], kib << 10).unwrap();
            item
        })
        .collect();
    let mut owner = world();
    owner.enable_inline_claims();
    owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 1;
    owner.pubsub.outgoing_limit = 47 << 10;
    owner.mark_session_dirty(TARGET, true);
    let mut arrived = Vec::new();
    let mut last = deliver(&mut owner, Vec::new(), &store, &mut arrived);
    assert_eq!(arrived, [0]);
    // The read of another session finds no room.
    assert!(owner.evict_unsendable_payloads(16 << 10) > 0);
    while let Some(packet_id) = last {
        let acked = apply(
            &mut owner,
            Input::Packet {
                connection: CONNECTION,
                ingress_order: 1 + arrived.len() as u64,
                packet: InboundPacket::Puback {
                    packet_id,
                    reason: 0,
                },
            },
        );
        // What has ended is no longer stored.
        let stored = &store[arrived.len()..];
        last = deliver(&mut owner, acked, stored, &mut arrived);
    }
    assert_eq!(arrived, [0, 1, 2, 3]);
}

/// What a window still has places for keeps its content.
#[test]
fn a_page_takes_no_content_that_is_to_be_sent_next() {
    let mut owner = world();
    owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 2;
    let store: Vec<_> = (0..4)
        .map(|index| recovered(index, Qos::AtLeastOnce, None, b"payload").1)
        .collect();
    let one = carried(&store[0]);
    owner.mark_session_dirty(TARGET, true);
    let (_, read) = run(&mut owner, Vec::new());
    page(&mut owner, read.unwrap().0, &store);
    owner.pubsub.outgoing_limit = 4 * one;
    assert_eq!(owner.evict_unsendable_payloads(one), 2 * one);
    for (index, item) in store.iter().enumerate() {
        let slot = owner.pubsub.delivery(item.delivery).unwrap();
        let kept = owner.pubsub.deliveries.row(slot).payload.is_some();
        assert_eq!(kept, index < 2, "{index}");
    }
}

/// What follows a message without content is not sent before it: it gives way
/// too, whatever places the window has, and both are read again.
#[test]
fn a_page_takes_the_content_that_waits_behind_a_message_without_it() {
    let mut owner = world();
    owner.enable_inline_claims();
    owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 8;
    let store: Vec<_> = (0..4)
        .map(|index| recovered(index, Qos::AtLeastOnce, None, b"payload").1)
        .collect();
    let one = carried(&store[0]);
    owner.mark_session_dirty(TARGET, true);
    let (_, read) = run(&mut owner, Vec::new());
    page(&mut owner, read.unwrap().0, &store);
    let second = owner.pubsub.delivery(store[1].delivery).unwrap();
    owner.pubsub.deliveries.rewrite(second, |row| {
        row.topic = None;
        row.payload = None;
    });
    owner.pubsub.outgoing_limit = 3 * one;
    assert_eq!(owner.evict_unsendable_payloads(one), 2 * one);
    assert_eq!(owner.pubsub.loaded_bytes(), one);
    let (sent, read) = run(&mut owner, Vec::new());
    let (read, after) = read.expect("the others are read again");
    assert_eq!(sent.len(), 1);
    assert_eq!(after.map(|row| row.order_rev), Some(store[0].order_rev));
    let loaded = page(&mut owner, read, &store[1..]);
    assert_eq!(run(&mut owner, loaded).0.len(), 3);
}
