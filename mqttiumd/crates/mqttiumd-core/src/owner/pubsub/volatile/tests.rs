//! What the queue counts, whatever its places do.
use super::*;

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
        properties: CopyProperties::default(),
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
        group: None,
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

/// What one session loses names it, however many messages it loses. What
/// several lose names none, and goes on so.
#[test]
fn what_one_session_loses_names_it() {
    let mut queue = Outputs::new(512);
    let mut lose = |order, session| {
        queue.lose(Lost {
            origin: Qos0Origin::Live(message(order, 0, 0).origin),
            target: Some(SessionId::new(session)),
            receivers: 1,
            reason: Qos0DropReason::OutputSaturated,
        });
        (queue.lost[0].receivers, queue.lost[0].target)
    };
    assert_eq!(lose(1, 7), (1, Some(SessionId::new(7))));
    assert_eq!(lose(2, 7), (2, Some(SessionId::new(7))));
    assert_eq!(lose(3, 8), (3, None));
    assert_eq!(lose(4, 7), (4, None));
    assert_eq!(queue.lost.len(), 1);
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
