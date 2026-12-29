//! Copies of retained messages that leave the store for a session in memory,
//! while what is published meanwhile waits for them (`MemoryLine::held`). The
//! rules and the faults are those of the model `models/held-live`. The reader is
//! on 11.
use super::memory::{ROOM, in_memory, readers, taken, writes_all};
use super::*;
use crate::contract::pubsub::DeliveryDiscardReason;

const A: &[u8] = b"p1/a";
const B: &[u8] = b"p1/b";
const ALL: &[u8] = b"p1/#";

/// A replay gives what is retained at its own QoS. Some commits have gone before.
fn copies(room: u64) -> Flow {
    let mut flow = readers(room);
    (flow.in_pages, flow.at_their_qos) = (true, true);
    flow.applied(Input::MessageClock {
        now: MessageTime { logical: 1 },
    });
    flow
}

fn retains(flow: &mut Flow, qos: Qos, topic: &[u8], value: &[u8]) {
    assert!(flow.publish(qos, topic, value));
    flow.commit_all();
}

fn live(flow: &mut Flow, topic: &[u8], value: &[u8]) {
    assert!(flow.send(Qos::AtLeastOnce, false, topic, value));
}

/// The reader subscribes, and the store has done it.
fn subscribes(flow: &mut Flow, filter: &[u8]) {
    flow.packets += 1;
    assert!(flow.offer(subscribe(11, flow.packets, filter), None));
    flow.commit();
}

/// The replays under way end: their pages are asked for and served.
fn pages_end(flow: &mut Flow) {
    pages_end_until(flow, 0);
}

/// They end but the last `left`.
fn pages_end_until(flow: &mut Flow, left: usize) {
    while flow.replays.len() > left {
        flow.read();
        let (_, command) = flow.lane.front().expect("a page is asked for");
        assert!(matches!(command.recipe.get(), Recipe::ReplayPage(_)));
        flow.commit();
    }
}

/// All that the reader was given, in its order, once nothing is left to do.
fn sent(flow: &mut Flow) -> Vec<String> {
    writes_all(flow, 12);
    for _ in 0..2 {
        flow.run();
        writes_all(flow, 11);
    }
    assert_eq!(taken(flow), 0);
    assert!(flow.rows.is_empty());
    given(flow)
}

/// The same so far.
fn given(flow: &Flow) -> Vec<String> {
    let all = flow.world.wire.sent.iter();
    let to_it = all.filter(|(connection, _)| connection.get() == 11);
    to_it
        .map(|(_, value)| String::from_utf8(value.as_slice().to_vec()).expect("a name"))
        .collect()
}

/// What is published between two SUBSCRIBEs stands between their copies, though
/// a copy of the second one replaces the value of the first.
#[test]
fn overlapping_subscribes_with_qos0_retain_between_them_keep_order() {
    let mut flow = copies(ROOM);
    retains(&mut flow, Qos::AtLeastOnce, A, b"old");
    subscribes(&mut flow, A);
    live(&mut flow, A, b"between");
    retains(&mut flow, Qos::AtMostOnce, A, b"new");
    subscribes(&mut flow, ALL);
    live(&mut flow, A, b"after");
    // The last "new" is the message itself, at QoS 0: it waits for the end of
    // the replays, and stands in no order with what is above QoS 0.
    let all = ["old", "between", "new", "after", "new"];
    assert_eq!(sent(&mut flow), all);
}

#[test]
fn live_copy_is_stamped_with_store_commit_revision_not_route_revision() {
    let mut flow = copies(ROOM);
    for _ in 0..8 {
        retains(&mut flow, Qos::AtLeastOnce, A, b"copy");
    }
    assert!(flow.commits > flow.routes.get() + 1);
    subscribes(&mut flow, A);
    live(&mut flow, A, b"live");
    assert_eq!(sent(&mut flow), ["copy", "live"]);
}

#[test]
fn qos0_retained_replay_raises_live_mark_for_following_qos1_live_copies() {
    let mut flow = copies(ROOM);
    retains(&mut flow, Qos::AtMostOnce, A, b"copy");
    subscribes(&mut flow, A);
    live(&mut flow, A, b"live");
    assert_eq!(sent(&mut flow), ["copy", "live"]);
}

/// The copies of the second SUBSCRIBE are stored before the last one of the first
/// has left. They stay in the store until what is held before them has gone.
#[test]
fn ready_held_live_copies_flush_before_consuming_later_subscribe_row() {
    let mut flow = copies(ROOM);
    retains(&mut flow, Qos::AtLeastOnce, A, b"a");
    retains(&mut flow, Qos::AtLeastOnce, B, b"b");
    subscribes(&mut flow, ALL);
    live(&mut flow, A, b"between");
    subscribes(&mut flow, ALL);
    while !flow.replays.is_empty() {
        flow.read();
        flow.commit();
    }
    let stored: Vec<_> = flow.rows.iter().map(|row| row.order_rev).collect();
    assert!(stored.first() < stored.last(), "both at once: {stored:?}");
    assert_eq!(sent(&mut flow), ["a", "b", "between", "a", "b"]);
}

/// What is held fills the memory of the lines, and the copy that it waits for
/// leaves the store all the same.
#[test]
fn retained_consume_proceeds_when_held_live_fills_memory_room() {
    let mut flow = copies(1 << 10);
    retains(&mut flow, Qos::AtLeastOnce, A, b"copy");
    subscribes(&mut flow, A);
    live(&mut flow, A, &[b'x'; 2_000]);
    assert!(!flow.send(Qos::AtLeastOnce, false, A, b"waits for room"));
    let all = sent(&mut flow);
    assert_eq!(all, [String::from("copy"), "x".repeat(2_000)]);
}

/// While the replay of the second SUBSCRIBE goes on, what was held for the first
/// one leaves, and what came after the second waits for all its pages.
#[test]
fn held_live_waits_behind_open_replay_stream_frontier_and_flushes_earlier_rev() {
    let mut flow = copies(ROOM);
    retains(&mut flow, Qos::AtLeastOnce, A, b"a");
    subscribes(&mut flow, A);
    live(&mut flow, A, b"between");
    retains(&mut flow, Qos::AtLeastOnce, B, b"b");
    subscribes(&mut flow, ALL);
    live(&mut flow, A, b"after");
    // The store ends the first replay, and serves no page of the second one.
    pages_end_until(&mut flow, 1);
    let mut pages = VecDeque::new();
    while {
        flow.read();
        !flow.lane.is_empty()
    } {
        if let Some((_, command)) = flow.lane.front()
            && matches!(command.recipe.get(), Recipe::ReplayPage(_))
        {
            pages.extend(flow.lane.pop_front());
        } else {
            flow.commit();
        }
    }
    assert_eq!(given(&flow), ["a", "between"]);
    flow.lane = pages;
    assert_eq!(sent(&mut flow), ["a", "between", "a", "b", "after"]);
}

/// The pages that wait come, the oldest `count`.
fn pages_come(flow: &mut Flow, count: usize) {
    let late = flow.late_pages.as_mut().expect("they wait");
    let pages: Vec<_> = late.drain(..count.min(late.len())).collect();
    for page in pages {
        flow.page_comes(page);
    }
    flow.take(None);
}

/// A page ends between two copies of one SUBSCRIBE, and the first one has left
/// before the next page comes.
#[test]
fn partial_work_page_does_not_flush_live_before_second_row_at_same_order_rev() {
    let mut flow = copies(ROOM);
    flow.longest_page = 1;
    retains(&mut flow, Qos::AtLeastOnce, A, b"a");
    retains(&mut flow, Qos::AtLeastOnce, B, b"b");
    subscribes(&mut flow, ALL);
    pages_end(&mut flow);
    flow.late_pages = Some(VecDeque::new());
    live(&mut flow, A, b"live");
    flow.read();
    pages_come(&mut flow, 1);
    flow.read();
    flow.commit_all();
    flow.read();
    assert_eq!(given(&flow), ["a"]);
    pages_come(&mut flow, usize::MAX);
    flow.late_pages = None;
    assert_eq!(sent(&mut flow), ["a", "b", "live"]);
}

/// A page made before the second SUBSCRIBE says nothing of its copies.
#[test]
fn work_page_started_before_subscribe_cannot_release_held_live() {
    let mut flow = copies(ROOM);
    retains(&mut flow, Qos::AtLeastOnce, A, b"a");
    retains(&mut flow, Qos::AtLeastOnce, B, b"b");
    subscribes(&mut flow, A);
    pages_end(&mut flow);
    flow.late_pages = Some(VecDeque::new());
    flow.read();
    subscribes(&mut flow, ALL);
    live(&mut flow, A, b"live");
    pages_come(&mut flow, 1);
    flow.read();
    flow.commit_all();
    flow.read();
    assert_eq!(given(&flow), ["a"]);
    pages_come(&mut flow, usize::MAX);
    flow.late_pages = None;
    assert_eq!(sent(&mut flow), ["a", "a", "b", "live"]);
}

/// The store no longer has the copy: it had expired. The step that says so names
/// the session, which has something to send.
#[test]
fn expired_retained_row_precondition_failed_releases_held_live() {
    let mut flow = copies(ROOM);
    retains(&mut flow, Qos::AtLeastOnce, A, b"copy");
    subscribes(&mut flow, A);
    pages_end(&mut flow);
    live(&mut flow, A, b"live");
    flow.read();
    flow.rows.clear();
    flow.refuse();
    let named = flow.world.owner.last_inline_ready_target();
    assert_eq!(named, Some(SessionId::new(2)));
    assert_eq!(sent(&mut flow), ["live"]);
}

/// The client reads the SUBACK of a SUBSCRIBE that is served as several requests
/// before any message.
#[test]
fn what_comes_before_a_suback_that_is_owed_waits_for_it() {
    let mut flow = readers(ROOM);
    flow.world.owner.owe_suback(SessionId::new(2), true);
    live(&mut flow, TOPIC, b"live");
    flow.read();
    assert_eq!(given(&flow), [""; 0]);
    flow.world.owner.owe_suback(SessionId::new(2), false);
    assert_eq!(sent(&mut flow), ["live"]);
}

/// What is held goes to nobody once its client may no longer read it, or has
/// gone. A copy longer than its client takes is lost, and what is held behind it
/// is not.
#[test]
fn what_is_held_gives_its_memory_back() {
    let begins = |longest| {
        let mut flow = Flow::new();
        flow.world.owner.set_memory_lines(ROOM);
        memory::settles(&mut flow, 11, 8, longest);
        in_memory(&mut flow, 2, 11);
        (flow.in_pages, flow.at_their_qos) = (true, true);
        flow.applied(Input::MessageClock {
            now: MessageTime { logical: 1 },
        });
        retains(&mut flow, Qos::AtLeastOnce, TOPIC, b"a long copy");
        // The message itself, which its reader had.
        writes_all(&mut flow, 11);
        flow.world.wire.sent.clear();
        flow.world.owner.take_lines_lost().clear();
        subscribes(&mut flow, TOPIC);
        live(&mut flow, TOPIC, b"live");
        flow.commit_all();
        assert!(taken(&flow) > 0);
        flow
    };
    let lost = |flow: &mut Flow| {
        let lost = flow.world.owner.take_lines_lost().into_iter();
        lost.map(|((_, reason), count)| (reason, count))
            .collect::<Vec<_>>()
    };

    let mut flow = begins(1 << 20);
    let policy = std::sync::Arc::new(memory::NotSessionTwo);
    flow.world.owner.set_access(policy);
    assert_eq!(taken(&flow), 0);
    assert_eq!(lost(&mut flow), [(DeliveryDiscardReason::AccessRevoked, 1)]);

    let mut flow = begins(1 << 20);
    flow.closes(11);
    assert_eq!(taken(&flow), 0);

    let mut flow = begins(2 + 2 + TOPIC.len() as u32 + 2 + 1 + 10);
    assert_eq!(sent(&mut flow), ["live"]);
    assert_eq!(
        lost(&mut flow),
        [(DeliveryDiscardReason::PacketTooLarge, 1)]
    );
}
