//! Who waits for the memory of the lines, and who gives some back
//! (`owner/lines/shortage.rs`), with the rules of the model
//! `models/memory-room`. The producer and both readers publish; the readers are
//! on `TOPIC`, and that of session 3 on `ASKED` too.
use super::*;

const FULL: u64 = 4 << 10;
/// Two of them do not fit.
const LONG: [u8; 1_500] = [1; 1_500];

/// Room for more than a connection is given ahead.
const MORE: u64 = 64 << 10;

fn few(room: u64) -> Flow {
    let mut flow = readers(room);
    asks(&mut flow, 2);
    flow.commit();
    flow
}

/// More messages for session 3 than its connection is given ahead.
fn waits_in_the_core(flow: &mut Flow) {
    for _ in 0..AHEAD + 50 {
        goes(flow, CONN, ASKED, b".");
    }
}

/// The next message of the client on `from`.
fn message(flow: &mut Flow, from: u64, topic: &[u8], value: &[u8]) -> Input {
    flow.from = from;
    flow.message(Qos::AtLeastOnce, false, topic, value)
}

/// The core tries `input`. Returns it if it waits for room.
fn tries(flow: &mut Flow, input: Input) -> Option<Input> {
    match flow.step(input) {
        StepOutcome::Applied { .. } => {
            flow.take(None);
            None
        }
        StepOutcome::NeedCapacity { input, need, .. } => {
            assert_eq!(need.wake, WakeCondition::ReceiversReady);
            Some(input)
        }
        other => panic!("{other:?}"),
    }
}

fn goes(flow: &mut Flow, from: u64, topic: &[u8], value: &[u8]) {
    let input = message(flow, from, topic, value);
    assert!(tries(flow, input).is_none(), "it waits");
}

fn waits(flow: &mut Flow, from: u64, topic: &[u8], value: &[u8]) -> Input {
    let input = message(flow, from, topic, value);
    tries(flow, input).expect("it waits")
}

/// The connection whose message is to be tried again.
fn woken(flow: &mut Flow) -> Option<u64> {
    let publisher = flow.world.owner.next_woken_publisher();
    publisher.map(ConnectionGeneration::get)
}

/// `publisher` alone is woken, and its message goes.
fn wakes(flow: &mut Flow, publisher: u64, input: Input) {
    assert_eq!(woken(flow), Some(publisher));
    assert_eq!(woken(flow), None);
    assert!(tries(flow, input).is_none(), "it still waits");
}

/// The readers on `silent` are those that take nothing. Returns whether they
/// gave something up.
fn are_silent(flow: &mut Flow, silent: &[u64]) -> bool {
    let silent = silent.iter().map(|&one| ConnectionGeneration::new(one));
    let wire = &mut flow.world.wire;
    let given = (flow.world.owner).lines_are_silent(silent.collect(), |one| {
        wire.gives_up(key(one.get() - 9, one.get()))
    });
    flow.world.owner.live_freed(flow.world.wire.freed());
    given
}

/// Those that keep the room though they are silent.
fn keep_the_room(flow: &mut Flow) -> Vec<u64> {
    let wire = &flow.world.wire;
    let shortage = (flow.world.owner).line_shortage(|connection| wire.exchanges_left(connection));
    let holders = shortage.map_or_else(Vec::new, |(missing, holders)| {
        assert!(missing.bytes > 0 && missing.places == 0);
        holders
    });
    let of = |holder: &Holder| holder.connection.generation.get();
    holders.iter().map(of).collect()
}

/// What each session is told to have lost since this was last asked.
fn lost(flow: &mut Flow) -> Vec<(u64, u64)> {
    let mut lost = Vec::new();
    flow.world.owner.take_queue_dropped(&mut lost);
    let of = |(to, count): (SessionId, _)| (to.get(), count);
    lost.into_iter().map(of).collect()
}

/// The connection of a reader is over, with all that it held.
fn ends(flow: &mut Flow, connection: u64) {
    let of = key(connection - 9, connection);
    let held = flow.world.wire.writes(of, usize::MAX);
    flow.world.wire.frees(held);
    flow.closes(connection);
    flow.world.owner.live_freed(flow.world.wire.freed());
}

/// A message longer than all the room enters when half of it is free. The later
/// ones wait behind it, though they would fit.
#[test]
fn short_publishes_do_not_pass_a_waiting_large_publish_in_room_line() {
    let mut flow = few(FULL);
    goes(&mut flow, CONN, TOPIC, &LONG);
    goes(&mut flow, 11, TOPIC, b"short");
    let longer = [2; 5_000];
    let first = waits(&mut flow, CONN, TOPIC, &longer);
    let second = waits(&mut flow, 11, TOPIC, b"fits");
    let third = waits(&mut flow, 12, ASKED, b"fits too");
    // The last reader to write the long one gives its bytes back.
    assert_eq!(writes(&mut flow, 11, 1), [LONG]);
    assert_eq!(woken(&mut flow), None);
    assert_eq!(writes(&mut flow, 12, 1), [LONG]);
    wakes(&mut flow, CONN, first);
    // It has just come first: it is tried, and waits.
    assert_eq!(woken(&mut flow), Some(11));
    let second = tries(&mut flow, second).expect("there is no room");
    assert_eq!(writes_all(&mut flow, 11), [&b"short"[..], &longer]);
    assert_eq!(writes_all(&mut flow, 12), [&b"short"[..], &longer]);
    wakes(&mut flow, 11, second);
    wakes(&mut flow, 12, third);
    assert_eq!(writes_all(&mut flow, 11), [b"fits"]);
    assert_eq!(writes_all(&mut flow, 12), [&b"fits"[..], b"fits too"]);
    assert_eq!(taken(&flow), 0);
    assert_eq!(flow.world.owner.lines_lack_room(), None);
}

/// While room lacks, a reader that takes nothing gives up all that it was not
/// sent, and is told so. The message that it is written stays.
#[test]
fn silent_non_acking_receiver_gives_up_unsent_queue_under_shortage() {
    let mut flow = few(FULL);
    for value in [&[1; 1_100][..], b"second", b"third"] {
        goes(&mut flow, CONN, ASKED, value);
    }
    let long = [2; 2_200];
    let input = waits(&mut flow, CONN, TOPIC, &long);
    assert!(flow.world.owner.lines_lack_room().is_some());
    assert!(!are_silent(&mut flow, &[]));
    assert_eq!(woken(&mut flow), None);
    assert!(are_silent(&mut flow, &[12]));
    assert_eq!(lost(&mut flow), [(3, 2)]);
    wakes(&mut flow, CONN, input);
    assert_eq!(writes_all(&mut flow, 11), [long]);
    assert_eq!(writes_all(&mut flow, 12), [&[1; 1_100][..], &long]);
    assert_eq!(taken(&flow), 0);
}

/// What waits in the core for a silent reader is given up too: more than its
/// connection is given ahead, and what is held behind the copies of a SUBSCRIBE.
#[test]
fn a_silent_reader_gives_up_what_waits_in_the_core() {
    let mut flow = few(MORE);
    let ahead = u64::from(AHEAD);
    for _ in 0..ahead + 20 {
        goes(&mut flow, CONN, ASKED, b".");
    }
    let generation = ConnectionGeneration::new(12);
    let owner = &mut flow.world.owner;
    owner.lines.holds(generation, Some(Revision::new(u64::MAX)));
    goes(&mut flow, CONN, ASKED, b"held");
    let left = MORE - taken(&flow);
    let input = waits(&mut flow, CONN, TOPIC, &vec![2; left as usize]);
    assert!(are_silent(&mut flow, &[12]));
    assert_eq!(lost(&mut flow), [(3, ahead + 20)]);
    // The one that it is written stays.
    assert_eq!(taken(&flow), RECEIVER_BYTES + ASKED.len() as u64 + 1);
    wakes(&mut flow, CONN, input);
}

/// A write gives back what the first message lacks.
#[test]
fn write_freeing_memory_room_wakes_the_waiting_room_line() {
    let mut flow = few(FULL);
    goes(&mut flow, CONN, ASKED, &LONG);
    goes(&mut flow, CONN, ASKED, &LONG);
    let input = waits(&mut flow, CONN, TOPIC, &LONG);
    assert_eq!(woken(&mut flow), None);
    writes(&mut flow, 12, 1);
    wakes(&mut flow, CONN, input);
}

/// All the receivers of a message have become silent: nobody waits for them, and
/// they lose it.
#[test]
fn marking_a_receiver_silent_wakes_the_waiting_room_line() {
    let mut flow = few(FULL);
    goes(&mut flow, CONN, ASKED, &[1; 3_500]);
    let input = waits(&mut flow, CONN, ASKED, &[2; 3_500]);
    // It has nothing to give up.
    assert!(!are_silent(&mut flow, &[12]));
    wakes(&mut flow, CONN, input);
    assert_eq!(lost(&mut flow), [(3, 1)]);
    // Nobody waits any more, and it is not held to be silent for ever.
    waits(&mut flow, CONN, ASKED, &[3; 3_500]);
    assert_eq!(woken(&mut flow), None);
    assert_eq!(writes_all(&mut flow, 12), [[1; 3_500]]);
}

/// So does a message for them that comes first later.
#[test]
fn whoever_comes_first_is_tried_at_once() {
    let mut flow = few(FULL);
    for _ in 0..2 {
        goes(&mut flow, CONN, ASKED, &LONG);
    }
    let first = waits(&mut flow, CONN, TOPIC, &LONG);
    let second = waits(&mut flow, 11, ASKED, &[2; 3_500]);
    assert!(are_silent(&mut flow, &[12]));
    assert_eq!(lost(&mut flow), [(3, 1)]);
    wakes(&mut flow, CONN, first);
    wakes(&mut flow, 11, second);
    assert_eq!(lost(&mut flow), [(3, 1)]);
}

/// The end of a connection gives back what it held. The end of a publisher that
/// waits leaves its place to the next one.
#[test]
fn closing_a_receiver_freeing_memory_room_wakes_the_waiting_room_line() {
    let mut flow = few(MORE);
    waits_in_the_core(&mut flow);
    let first = waits(&mut flow, 11, TOPIC, &[2; 40_000]);
    let second = waits(&mut flow, CONN, TOPIC, &LONG);
    ends(&mut flow, 12);
    assert_eq!(taken(&flow), 0);
    wakes(&mut flow, 11, first);
    // Both messages are for the other reader alone.
    wakes(&mut flow, CONN, second);
    assert_eq!(writes_all(&mut flow, 11), [&[2; 40_000][..], &LONG]);

    let mut flow = few(FULL);
    goes(&mut flow, CONN, TOPIC, &[1; 3_000]);
    waits(&mut flow, 11, TOPIC, &LONG);
    let next = waits(&mut flow, CONN, TOPIC, b"next");
    ends(&mut flow, 11);
    wakes(&mut flow, CONN, next);
    assert_eq!(writes_all(&mut flow, 12), [&[1; 3_000][..], b"next"]);
    assert_eq!(taken(&flow), 0);
}

/// The end of a connection waits for the messages that came on it before. When it
/// begins, what waits for its client gives its memory back: one of these messages
/// may wait for it. Nothing more goes to that client.
#[test]
fn a_reader_that_leaves_wakes_its_own_waiting_message() {
    let mut flow = few(MORE);
    waits_in_the_core(&mut flow);
    let input = waits(&mut flow, 12, TOPIC, &[2; 20_000]);
    (flow.world.owner).connection_leaves(ConnectionGeneration::new(12));
    wakes(&mut flow, 12, input);
    assert_eq!(writes_all(&mut flow, 11), [&[2; 20_000][..]]);
    goes(&mut flow, CONN, ASKED, b"to nobody");
    writes_all(&mut flow, 12);
    assert_eq!(taken(&flow), 0);
    ends(&mut flow, 12);
    assert_eq!(taken(&flow), 0);
    assert_eq!(lost(&mut flow), []);
}

/// A client may leave before its session is open. Its line then begins closed.
#[test]
fn a_line_that_begins_after_its_client_left_takes_nothing() {
    let leaving = ConnectionGeneration::new(12);
    let mut flow = readers_of(MORE, |flow| flow.world.owner.connection_leaves(leaving));
    goes(&mut flow, CONN, TOPIC, b"to the other one");
    assert_eq!(writes_all(&mut flow, 11), [b"to the other one"]);
    assert_eq!(taken(&flow), 0);
    assert_eq!(writes_all(&mut flow, 12), Vec::<Vec<u8>>::new());
    assert_eq!(lost(&mut flow), []);
}

/// What waited in the core for a silent reader makes room at once.
#[test]
fn silent_drop_waiting_reply_wakes_the_waiting_room_line() {
    let mut flow = few(MORE);
    waits_in_the_core(&mut flow);
    let left = MORE - taken(&flow);
    let input = waits(&mut flow, CONN, TOPIC, &vec![2; left as usize]);
    // Its connection has nothing to give up.
    let silent = ConnectionGeneration::new(12);
    let owner = &mut flow.world.owner;
    assert!(owner.lines_are_silent([silent].into(), |_| 0));
    wakes(&mut flow, CONN, input);
    assert_eq!(lost(&mut flow), [(3, 50)]);
}

/// Access withdrawn from one reader gives back what waits for it.
#[test]
fn acl_reload_withdrawing_waiting_exchanges_releases_memory_room_bytes() {
    let mut flow = few(ROOM);
    sends(&mut flow, 0..150, &[12]);
    let before = taken(&flow);
    let ahead = u64::from(AHEAD);
    let policy = std::sync::Arc::new(NotSessionTwo);
    flow.world.owner.set_access(policy);
    // Those that its connection has are its own to give up.
    assert_eq!(taken(&flow), before / 150 * ahead);
    writes_all(&mut flow, 11);
    assert_eq!(taken(&flow), 0);
}

/// So the message of another client goes. One whose receivers have all lost the
/// right to it goes too, and waits for nothing.
#[test]
fn acl_reload_freeing_memory_room_wakes_the_waiting_room_line() {
    for room_comes_back in [false, true] {
        let mut flow = few(MORE);
        let count = if room_comes_back { 150 } else { 1 };
        for _ in 0..count {
            goes(&mut flow, CONN, TOPIC, b".");
            writes_all(&mut flow, 12);
        }
        let left = MORE - taken(&flow);
        // It lacks what the messages that wait in the core for session 2 take,
        // or more than all the others.
        let topic = [TOPIC, ASKED][usize::from(room_comes_back)];
        let input = if room_comes_back {
            waits(&mut flow, CONN, topic, &vec![2; left as usize])
        } else {
            unsubscribes(&mut flow);
            goes(&mut flow, CONN, ASKED, &vec![1; left as usize - 400]);
            waits(&mut flow, CONN, topic, &LONG)
        };
        assert_eq!(woken(&mut flow), None);
        flow.world
            .owner
            .set_access(std::sync::Arc::new(NotSessionTwo));
        wakes(&mut flow, CONN, input);
    }
}

/// Session 2 alone stays on `TOPIC`.
fn unsubscribes(flow: &mut Flow) {
    assert!(flow.offer(unsubscribe(12, 9, TOPIC), None));
    flow.commit();
}

/// A silent reader keeps the room, and has nothing to give up. What it publishes
/// itself passes, one message past the limit; the next one waits. Its end gives
/// the room back.
#[test]
fn warned_single_threaded_holder_passes_one_message_past_room_limit() {
    let mut flow = few(FULL);
    let long = [1; 3_000];
    goes(&mut flow, CONN, ASKED, &long);
    let input = waits(&mut flow, CONN, TOPIC, &long);
    let own = waits(&mut flow, 12, TOPIC, &long);
    // Nobody is known to be silent: the room comes back by itself.
    assert_eq!(keep_the_room(&mut flow), []);
    assert_eq!(woken(&mut flow), None);
    assert!(!are_silent(&mut flow, &[12]));
    assert_eq!(woken(&mut flow), Some(CONN));
    let input = tries(&mut flow, input).expect("the other reader has no room");
    assert_eq!(keep_the_room(&mut flow), [12]);
    wakes(&mut flow, 12, own);
    assert!(taken(&flow) > FULL);
    let next = waits(&mut flow, 12, TOPIC, b"one at a time");
    assert_eq!(keep_the_room(&mut flow), [12]);
    assert_eq!(woken(&mut flow), None);
    // It reads one of the two: the memory is within its limit again.
    assert_eq!(writes_all(&mut flow, 11), [long]);
    assert_eq!(writes(&mut flow, 12, 1), [long]);
    assert_eq!(keep_the_room(&mut flow), [12]);
    wakes(&mut flow, 12, next);
    ends(&mut flow, 12);
    wakes(&mut flow, CONN, input);
    assert_eq!(writes_all(&mut flow, 11), [&b"one at a time"[..], &long]);
    assert_eq!(taken(&flow), 0);
}

/// The publishers, each with its message that waits.
type Waiting = [(u64, Option<Input>); 3];

/// The messages that the core names are tried again. Returns whether there was
/// one.
fn tries_again(flow: &mut Flow, waiting: &mut Waiting) -> bool {
    let mut some = false;
    while let Some(publisher) = woken(flow) {
        let one = waiting.iter_mut().find(|one| one.0 == publisher);
        let one = one.expect("a publisher");
        let input = one.1.take().expect("it is woken, and does not wait");
        one.1 = tries(flow, input);
        some = true;
    }
    some
}

/// Random histories of three publishers and two readers, in rooms of several
/// sizes; one of the readers may stop for ever. Whoever waits goes in the end.
/// The reader that goes on gets those of each publisher in their order, but for
/// those that it is told to have lost.
#[test]
fn whoever_waits_goes_in_the_end() {
    // The steps with somebody waiting, the messages lost, the readers closed.
    let mut met = [0; 3];
    for seed in 0..100 {
        let mut random = Random(seed);
        let mut flow = few([2 << 10, 4 << 10, 9 << 10][random.below(3)]);
        let stops = random.below(2) == 0;
        let mut waiting: Waiting = [CONN, 11, 12].map(|publisher| (publisher, None));
        let (mut open, mut sent) = (true, 0);
        let mut got: Vec<Vec<u8>> = Vec::new();
        let mut step = 0_u8;
        // Then nobody publishes any more.
        while step < 160 || waiting.iter().any(|one| one.1.is_some()) {
            step = step.checked_add(1).expect("somebody waits for ever");
            tries_again(&mut flow, &mut waiting);
            got.extend(writes(&mut flow, 11, random.below(3)));
            if open && !stops {
                writes(&mut flow, 12, random.below(3));
            }
            let n = random.below(2 + usize::from(open));
            if step < 160 && waiting[n].1.is_none() {
                let mut value = vec![n as u8, step];
                value.resize(2 + random.below(2_500), 0);
                let topic = [TOPIC, ASKED][random.below(2)];
                sent += usize::from(topic == TOPIC);
                let input = message(&mut flow, waiting[n].0, topic, &value);
                waiting[n].1 = tries(&mut flow, input);
            }
            if flow.world.owner.lines_lack_room().is_none() {
                continue;
            }
            met[0] += 1;
            // The time of the one that has stopped is over.
            if stops && open && random.below(3) == 0 && !are_silent(&mut flow, &[12]) {
                let holders = keep_the_room(&mut flow);
                if !holders.is_empty() && random.below(3) == 0 {
                    assert_eq!(holders, [12], "seed {seed}");
                    ends(&mut flow, 12);
                    (open, waiting[2].1) = (false, None);
                    met[2] += 1;
                }
            }
        }
        assert_eq!(flow.world.owner.lines_lack_room(), None, "seed {seed}");
        got.extend(writes_all(&mut flow, 11));
        if open {
            writes_all(&mut flow, 12);
        }
        assert_eq!(taken(&flow), 0, "seed {seed}");
        let lost = lost(&mut flow);
        assert!(lost.iter().all(|one| one.0 == 3), "seed {seed}");
        met[1] += lost.iter().map(|one| one.1).sum::<u64>();
        // A message of the reader that was closed may have waited.
        assert!(sent - got.len() <= usize::from(!open), "seed {seed}");
        for n in 0..3 {
            let of_one: Vec<_> = got.iter().filter(|value| value[0] == n).collect();
            assert!(of_one.is_sorted_by(|a, b| a[1] < b[1]), "seed {seed}");
        }
    }
    assert!(met.iter().all(|&times| times > 4), "{met:?}");
}
