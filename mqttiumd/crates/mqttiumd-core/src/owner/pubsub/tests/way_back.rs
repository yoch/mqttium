//! A session returns to the claims made with the admission, after messages of
//! it went through the store: those published meanwhile stay in memory too
//! (`Owner::plan_keep`).
use super::any_order::World;
use super::order::{PUBLISHER, item, stored};
use super::*;
use crate::credits::Credits;
use crate::leases::LeaseTable;

/// A message is always under way to the store when the next one comes. The
/// client had one gap to read: what comes during the read stays in memory, the
/// read ends there, and the claims come with the admission again. The read shows
/// what was missing, and no more.
#[test]
fn a_client_comes_back_to_the_direct_way_under_a_publisher_that_never_pauses() {
    let mut world = World::new(Qos::AtLeastOnce, 16);
    world.publish_unclaimed();
    for _ in 0..24 {
        world.publish();
        world.stored(1);
        world.serve(1);
    }
    let claimed: Vec<bool> = (world.published.iter().map(|(_, claimed)| *claimed)).collect();
    let first = claimed.iter().position(|&claimed| claimed);
    assert!(first.is_some_and(|first| first < 8), "{claimed:?}");
    assert!(claimed[first.unwrap()..].iter().all(|&claimed| claimed));
    assert_eq!(world.shown, 1, "the one that memory lacked");
    world.settle();
    world.all_arrived();
}

/// The client does not answer: its window fills, then what may be claimed beside
/// it, then the store. It answers again, and catches up with the publisher. From
/// then on a message is always under way to the store when the next one comes:
/// no message is read any more, and the claims come with the admission. The
/// shortest window is no exception.
#[test]
fn a_window_that_was_full_is_left_behind() {
    for window in [1, 2, 8] {
        let mut world = World::new(Qos::AtLeastOnce, window);
        for _ in 0..2 * window + 9 {
            world.publish();
            world.stored(1);
        }
        assert!(!world.published.last().unwrap().1, "{window}: no gap");
        let mut shown = Vec::new();
        for round in 0..4 * window + 40 {
            shown.push(world.shown);
            world.publish();
            for _ in 0..2 {
                world.stored(usize::from(round >= 2 * window + 20));
                world.serve(1);
            }
        }
        let last = &world.published[world.published.len() - 4..];
        assert_eq!(world.shown, shown[shown.len() - 4], "{window}: {last:?}");
        assert!(
            last.iter().all(|(_, claimed)| *claimed),
            "{window}: {last:?}"
        );
        world.settle();
        world.all_arrived();
    }
}

/// More messages wait than the store has places. A message takes each place that
/// an answer frees before the session has its turn, so the claims of the session
/// always come after new messages. The client had stopped answering, and answers
/// again: once it has read what memory lacked, the claims come with the
/// admission.
#[test]
fn a_client_comes_back_while_more_messages_wait_than_the_store_takes() {
    for (window, places) in [(2, 1), (8, 4), (8, 6), (32, 16)] {
        let mut world = World::new(Qos::AtLeastOnce, window);
        (world.turns, world.checked) = (false, false);
        // What the pages had shown when each message came.
        let mut shown = Vec::new();
        for round in 0..150 {
            for _ in 0..places.min(world.commands.len()) {
                world.store();
            }
            loop {
                if world.commands.len() < places {
                    world.publish();
                    shown.push(world.shown);
                }
                if world.answers.is_empty() {
                    break;
                }
                world.answer();
            }
            world.work();
            world.serve(if round < 10 { 0 } else { window.into() });
            world.work();
            while !world.reads.is_empty() && world.reads[0].behind <= world.done {
                world.read();
                world.page();
                world.work();
            }
        }
        let read = shown.iter().filter(|rows| **rows < world.shown).count();
        let kept = (world.published.iter())
            .rposition(|(_, claimed)| !claimed)
            .expect("a client that fell behind");
        let all = world.published.len();
        let case = format!("window {window}, places {places}: {read} {kept} {all}");
        assert!(read > 0 && kept <= read + 1, "{case}");
        assert!(all > kept + 50, "{case}");
        world.settle();
        world.all_arrived();
    }
}

/// Without a gap before it, a message that cannot be claimed with its admission
/// stays in memory in its place: no read shows it.
#[test]
fn a_message_stored_without_a_gap_before_it_is_not_read() {
    let mut world = World::new(Qos::AtLeastOnce, 8);
    world.publish_unclaimed();
    world.store();
    world.answer();
    world.turns = false;
    world.read();
    world.page();
    for _ in 0..3 {
        assert!(!world.publish(), "one before it is not claimed");
    }
    assert_eq!(
        (world.behind(), world.owner.pubsub.deliveries.len()),
        (0, 4)
    );
    world.settle();
    assert_eq!(world.shown, 1);
    world.all_arrived();
}

/// The window is full, and stays so. What was kept is claimed all the same, as
/// far as that may go: the next message would wait for these claims.
#[test]
fn the_claims_of_the_messages_kept_do_not_wait_for_the_window() {
    let mut world = World::new(Qos::AtLeastOnce, 2);
    assert!(world.publish());
    world.publish_unclaimed();
    for _ in 0..2 {
        assert!(!world.publish());
    }
    while !world.commands.is_empty() {
        world.store();
        world.answer();
    }
    world.stored(0);
    // The read shows the first one too: no page went past it.
    assert_eq!((world.shown, world.unanswered.len()), (2, 2));
    assert_eq!(world.rows.len(), 4);
    assert!(world.rows.iter().all(|row| row.claim.is_some()));
    world.serve(1);
    world.stored(0);
    assert!(world.publish(), "the direct way again");
    world.settle();
    world.all_arrived();
}

/// The window is full, and stays so. A message that expires is claimed as it
/// takes its place there, not before: after a restart a claimed one is sent
/// whatever its age, though it never was. Those that do not expire are claimed.
#[test]
fn a_message_that_expires_is_claimed_only_with_its_place_in_the_window() {
    for (expires, window, claimed) in [(true, 1, 1), (true, 3, 3), (false, 1, 8)] {
        let mut world = World::new(Qos::AtLeastOnce, window);
        world.wait(10);
        for number in 1..=8 {
            let place = WorkCursor {
                order_rev: Revision::new(number),
                delivery: stored(number),
            };
            world.revision = number;
            world.published.push((place.delivery.publication, false));
            world.rows.push(WorkItem {
                payload: world.payload(number as u16),
                expiry: expires.then(|| MessageExpiry {
                    interval: 3_600,
                    ..message_expiry()
                }),
                ..item(place)
            });
        }
        world.owner.mark_session_dirty(TARGET, true);
        world.work();
        world.read();
        world.page();
        assert_eq!(world.commands.len(), claimed, "claims under way at once");
        for left in (0..8).rev() {
            world.stored(0);
            let now = world.rows.iter().filter(|row| row.claim.is_some()).count();
            assert_eq!(now, claimed.min(left + 1), "{expires} {window}");
            world.serve(1);
        }
        world.settle();
        world.all_arrived();
    }
}

/// A SUBACK goes before the messages, and one that expires waits for it
/// unclaimed.
#[test]
fn a_message_that_expires_is_not_claimed_before_a_suback() {
    for expires in [true, false] {
        let mut world = World::new(Qos::AtLeastOnce, 8);
        world.wait(1);
        world.interval = expires.then_some(3_600);
        world.owner.owe_suback(TARGET, true);
        assert_eq!(world.publish(), !expires);
        world.owner.owe_suback(TARGET, false);
        world.work();
        world.settle();
        world.all_arrived();
    }
}

/// The first message kept behind a gap is removed from the store by a reload of
/// the access policy, and the read of the gap does not meet it. The core hears
/// of it after the next one is committed: a read is asked for that ends there.
#[test]
fn the_end_of_a_gap_removed_by_a_reload_leaves_it_to_the_next_one() {
    let mut world = World::new(Qos::AtLeastOnce, 8);
    world.turns = false;
    world.publish_unclaimed();
    assert!(!world.publish());
    for _ in 0..2 {
        world.store();
        world.answer();
    }
    world.turns = true;
    world.work();
    assert_eq!((world.reads.len(), world.behind()), (1, 1));
    // The read is under way when the next one comes.
    assert!(!world.publish());
    let removed = crate::contract::message_expiry::ExpiredDelivery {
        payload_len: 0,
        qos: world.qos,
        delivery: world.rows.remove(1).delivery,
        target: TARGET,
    };
    world.refused.insert(2);
    world.read();
    world.page();
    assert_eq!((world.shown, world.behind()), (1, 2));
    world.store();
    world.answer();
    assert!(world.reads.is_empty());
    world.step(Input::MessagesExpired {
        deliveries: BoundedVec::from_slice(&[removed], 1).unwrap(),
    });
    world.settle();
    world.all_arrived();
}

/// The time of the first message kept behind a gap is over. The store has removed
/// it, the read of the gap does not meet it, and the word of the store is lost: the
/// core sees the time go by, after the next one is committed.
#[test]
fn the_end_of_a_gap_whose_time_is_over_leaves_it_to_the_next_one() {
    let mut world = World::new(Qos::AtLeastOnce, 8);
    world.wait(10);
    world.turns = false;
    world.publish_unclaimed();
    world.interval = Some(2);
    assert!(!world.publish());
    world.interval = None;
    for _ in 0..2 {
        world.store();
        world.answer();
    }
    world.turns = true;
    world.work();
    assert_eq!((world.reads.len(), world.behind()), (1, 1));
    assert!(!world.publish());
    world.now += 2;
    world.sweep();
    world.answers.clear();
    world.swept = 0;
    world.read();
    world.page();
    assert_eq!((world.shown, world.behind()), (1, 2));
    world.store();
    world.answer();
    assert!(world.reads.is_empty());
    world.wait(0);
    assert_eq!((world.reads.len(), world.behind()), (1, 1));
    world.settle();
    world.all_arrived();
}

/// A read of the gap comes to the message that it was to end at, and this one is
/// over before the page comes: the core sees the time go by, or the store says
/// it. It was the last one kept, and another is stored behind it, which the page
/// says nothing of.
#[test]
fn a_message_that_is_over_when_its_page_comes_hides_nothing_behind_it() {
    for told in [false, true] {
        let mut world = World::new(Qos::AtLeastOnce, 8);
        world.wait(10);
        world.turns = false;
        world.publish_unclaimed();
        world.interval = Some(2);
        assert!(!world.publish());
        world.interval = None;
        world.publish_unclaimed();
        for _ in 0..3 {
            world.store();
            world.answer();
        }
        world.turns = true;
        world.work();
        assert_eq!((world.reads.len(), world.behind()), (1, 1));
        world.now += 2;
        world.read();
        if told {
            world.sweep();
            world.answer();
        } else {
            world.wait(0);
        }
        assert_eq!((world.pages.len(), world.behind()), (1, 0));
        world.page();
        world.sweep();
        world.settle();
        world.all_arrived();
    }
}

/// Behind a gap nothing is claimed and nothing is sent before the gap was read.
#[test]
fn nothing_is_claimed_behind_a_message_that_memory_lacks() {
    let mut world = World::new(Qos::AtLeastOnce, 8);
    world.publish_unclaimed();
    for _ in 0..3 {
        assert!(!world.publish());
    }
    assert_eq!(world.behind(), 3);
    while !world.commands.is_empty() {
        world.store();
        world.answer();
    }
    assert_eq!(world.rows.len(), 4);
    assert!(world.rows.iter().all(|row| row.claim.is_none()));
    assert!(world.sent.is_empty());
    world.read();
    world.page();
    assert_eq!((world.behind(), world.shown), (0, 1));
    world.settle();
    world.all_arrived();
}

/// Nothing is kept behind a second gap: a read says where the first one ends.
#[test]
fn nothing_is_kept_behind_a_second_gap() {
    let mut world = World::new(Qos::AtLeastOnce, 8);
    world.publish_unclaimed();
    assert!(!world.publish());
    world.publish_unclaimed();
    assert_eq!(world.behind(), 1);
    assert!(!world.publish());
    assert_eq!(world.behind(), 1, "it comes behind the second gap");
    world.settle();
    world.all_arrived();
    assert!(world.publish(), "the direct way again");
    world.settle();
    world.all_arrived();
}

/// The store refuses one of the messages kept, or all, or the one that lacks:
/// it leaves memory, and the gap ends at the next one. A read that was to end at
/// a refused one shows what is stored behind it too.
#[test]
fn a_message_kept_that_the_store_refuses_leaves_the_memory() {
    for (refused, shown) in [
        (&[1][..], 0),
        (&[2], 3),
        (&[3], 1),
        (&[4], 1),
        (&[2, 3], 2),
        (&[2, 3, 4], 1),
        (&[1, 2, 3, 4], 0),
    ] {
        let mut world = World::new(Qos::AtLeastOnce, 8);
        world.refused.extend(refused);
        world.publish_unclaimed();
        for _ in 0..3 {
            world.publish();
        }
        world.settle();
        world.all_arrived();
        assert_eq!(world.shown, shown, "{refused:?}");
        for _ in 0..3 {
            world.publish();
            world.stored(0);
        }
        world.settle();
        world.all_arrived();
        assert!(
            world.published[6].1,
            "the direct way again after {refused:?}"
        );
    }
}

/// A message kept is refused while its claim is under way, and so is the claim,
/// whichever answer comes first: the message ends alone, and the connection goes
/// on.
#[test]
fn a_message_refused_with_its_claim_under_way_ends_alone() {
    for refused in [2, 3, 4] {
        for late in [false, true] {
            let mut world = World::new(Qos::AtLeastOnce, 8);
            world.refused.insert(refused);
            world.publish_unclaimed();
            world.store();
            world.answer();
            world.turns = false;
            world.read();
            world.page();
            for _ in 0..3 {
                world.publish();
            }
            world.turns = true;
            world.work();
            if late {
                // The store answers for its claim before it does for the message.
                while !world.commands.is_empty() {
                    world.store();
                }
                for _ in 2..refused {
                    world.answer();
                }
                world.doubt();
            }
            world.settle();
            world.all_arrived();
        }
    }
}

/// Whether a message kept is stored is not known for a while. It stays in memory
/// in its place, claimed or not, and nothing passes it.
#[test]
fn a_message_kept_whose_answer_is_late_keeps_its_place() {
    for late in 1..=4 {
        for gap in [false, true] {
            let mut world = World::new(Qos::AtLeastOnce, 8);
            if gap {
                world.publish_unclaimed();
            } else {
                assert!(world.publish());
            }
            for _ in 0..3 {
                world.publish();
            }
            while !world.commands.is_empty() {
                world.store();
            }
            for _ in 1..late {
                world.answer();
            }
            world.doubt();
            world.read();
            world.page();
            for _ in late..4 {
                world.answer();
                world.serve(1);
            }
            world.publish();
            world.settle();
            world.all_arrived();
            world.is_direct_again();
        }
    }
}

/// A read that did not find the first message kept, not stored yet, does not say
/// that nothing else lacks. The next one does. A store that does its commands in
/// order shows no such page, but the owner does not count on it.
#[test]
fn a_page_that_has_not_met_its_end_does_not_close_the_gap() {
    let mut world = World::new(Qos::AtLeastOnce, 8);
    world.publish_unclaimed();
    assert!(!world.publish());
    world.store();
    world.answer();
    world.reads[0].behind = 0;
    world.read();
    world.page();
    assert_eq!((world.behind(), world.shown), (1, 1));
    assert!(!world.publish(), "nothing is claimed with its admission");
    assert_eq!(world.behind(), 2);
    world.settle();
    assert_eq!(world.shown, 1);
    world.all_arrived();
}

/// Nor does an empty one: a SUBSCRIBE asks for a read before the store has the
/// message of the gap.
#[test]
fn an_empty_page_does_not_close_the_gap() {
    let mut world = World::new(Qos::AtLeastOnce, 8);
    world.publish_unclaimed();
    assert!(!world.publish());
    world.owner.read_from_the_start(TARGET);
    world.work();
    world.reads[0].behind = 0;
    world.read();
    world.page();
    assert_eq!((world.behind(), world.shown), (1, 0));
    world.settle();
    world.all_arrived();
}

/// Messages are kept after the read was asked for, and one more is stored that
/// is not. The page shows them all: it ends the gap at the first one kept,
/// enters none of them twice, and nothing of it is read again.
#[test]
fn a_page_that_shows_a_message_kept_ends_the_gap() {
    for not_kept in [0, 1] {
        let mut world = World::new(Qos::AtLeastOnce, 8);
        world.publish_unclaimed();
        world.store();
        world.answer();
        assert!(world.reads[0].until.is_none());
        for _ in 0..3 {
            assert!(!world.publish());
        }
        for _ in 0..not_kept {
            world.publish_unclaimed();
        }
        while !world.commands.is_empty() {
            world.store();
            world.answer();
        }
        world.read();
        world.page();
        let all = 4 + not_kept;
        assert_eq!(world.owner.pubsub.deliveries.len(), all);
        assert_eq!((world.behind(), world.shown), (0, all));
        world.settle();
        world.all_arrived();
        assert_eq!(world.shown, all);
    }
}

/// Two messages lack, and two are kept: those that the page brings are sent
/// first.
#[test]
fn what_a_page_reads_goes_in_front_of_those_kept() {
    let mut world = World::new(Qos::AtLeastOnce, 8);
    world.publish_unclaimed();
    world.publish_unclaimed();
    for _ in 0..2 {
        assert!(!world.publish());
    }
    world.stored(0);
    assert_eq!(world.shown, 2);
    let stored: Vec<_> = world.rows.iter().map(|row| row.delivery).collect();
    assert_eq!(world.sent, stored);
    world.settle();
    world.all_arrived();
}

/// The read is done when only the first of the two messages that lack is
/// stored, in a store that keeps no order. Its page is not full, and the second
/// one still lacks.
#[test]
fn a_message_stored_since_the_read_is_still_lacking() {
    let mut world = World::new(Qos::AtLeastOnce, 8);
    world.publish_unclaimed();
    world.publish_unclaimed();
    assert!(!world.publish());
    world.store();
    world.answer();
    world.reads[0].behind = 0;
    world.read();
    while !world.commands.is_empty() {
        world.store();
        world.answer();
    }
    world.page();
    assert_eq!((world.behind(), world.shown), (1, 1));
    world.settle();
    assert_eq!(world.shown, 2);
    world.all_arrived();
}

/// The message where the read ends leaves memory before its page comes: it lacks
/// too, and is read.
#[test]
fn an_end_given_up_does_not_end_the_gap() {
    let mut world = World::new(Qos::AtLeastOnce, 8);
    world.publish_unclaimed();
    assert!(!world.publish());
    let end = world.owner.pubsub.loaded_bytes();
    while !world.commands.is_empty() {
        world.store();
        world.answer();
    }
    world.read();
    assert_eq!(world.need(end), end);
    world.page();
    assert!(
        !world.publish(),
        "nothing is claimed before the one that left"
    );
    world.settle();
    world.all_arrived();
}

/// The message where the read ends is stored, and leaves memory before the page
/// comes and before the answer to its commit. The next read shows it, before the
/// one stored behind it, whether the page showed a message or none.
#[test]
fn an_end_given_up_before_its_answer_is_read_next() {
    for empty in [true, false] {
        let mut world = World::new(Qos::AtLeastOnce, 8);
        if empty {
            world.refused.insert(1);
        }
        world.turns = false;
        world.publish_unclaimed();
        assert!(!world.publish());
        world.store();
        world.answer();
        world.store();
        if empty {
            // As a SUBSCRIBE asks for.
            world.owner.read_from_the_start(TARGET);
        }
        world.turns = true;
        world.work();
        assert!(world.reads[0].until.is_some());
        world.read();
        assert_eq!(world.shown, usize::from(!empty));
        assert!(world.need(1) > 0);
        assert_eq!(world.behind(), 0);
        world.early_page();
        world.publish_unclaimed();
        while !world.commands.is_empty() {
            world.store();
        }
        assert_eq!(world.reads.len(), 1, "{empty}");
        // The answer is late still.
        world.read();
        world.early_page();
        while !world.commands.is_empty() {
            world.store();
        }
        world.settle();
        world.all_arrived();
    }
}

/// The first message is answered and ends while a page that shows it is under
/// way: it does not come back.
#[test]
fn a_page_under_way_does_not_bring_back_a_message_that_ended() {
    let mut world = World::new(Qos::AtLeastOnce, 8);
    assert!(world.publish());
    world.publish_unclaimed();
    assert!(!world.publish());
    while !world.commands.is_empty() {
        world.store();
        world.answer();
    }
    world.read();
    world.serve(1);
    world.stored(0);
    world.settle();
    world.all_arrived();
}

/// The messages kept give their room when it is needed: they leave from the last
/// one on, whole, and are read back.
#[test]
fn the_messages_kept_give_their_room_to_the_read_of_the_gap() {
    for during_the_read in [false, true] {
        let mut world = World::new(Qos::AtLeastOnce, 8);
        world.publish_unclaimed();
        for _ in 0..4 {
            world.publish();
        }
        for _ in 0..3 {
            world.store();
            world.answer();
        }
        if during_the_read {
            world.read();
        }
        let one = world.owner.pubsub.loaded_bytes() / 4;
        assert_eq!(world.need(2 * one), 2 * one);
        assert_eq!(world.behind(), 2);
        assert!(!world.publish());
        assert_eq!(world.behind(), 2, "those that left are a gap too");
        assert_eq!(world.need(2 * one), 2 * one);
        assert_eq!((world.behind(), world.owner.pubsub.loaded_bytes()), (0, 0));
        world.settle();
        world.all_arrived();
        assert!(world.publish(), "the direct way again");
        world.settle();
        world.all_arrived();
    }
}

/// The Will of a client that is gone is kept behind the gap of its receiver as a
/// message is, in its order: it is not read, and leaves with the others.
#[test]
fn a_will_is_kept_behind_a_gap_as_a_message_is() {
    for qos in [Qos::AtLeastOnce, Qos::ExactlyOnce] {
        let mut world = World::new(qos, 8);
        world.publish_unclaimed();
        assert!(!world.publish());
        assert_eq!(world.will(), Some(false));
        assert!(!world.publish());
        assert_eq!(world.behind(), 3);
        world.settle();
        assert_eq!(world.shown, 1, "the one that memory lacked");
        world.all_arrived();
        assert_eq!(world.will(), Some(true), "the direct way again");
        world.settle();
        world.all_arrived();
    }
}

/// A Will kept that the store refuses leaves the memory of its receiver, and
/// ends no gap.
#[test]
fn a_will_kept_that_the_store_refuses_leaves_the_memory() {
    for (refused, shown) in [(&[2][..], 3), (&[1, 2], 0), (&[2, 3], 2)] {
        let mut world = World::new(Qos::AtLeastOnce, 8);
        world.refused.extend(refused);
        world.publish_unclaimed();
        assert_eq!(world.will(), Some(false));
        for _ in 0..2 {
            world.publish();
        }
        assert_eq!(world.behind(), 3);
        world.settle();
        world.all_arrived();
        assert_eq!(world.shown, shown, "{refused:?}");
        assert!(world.publish(), "the direct way again after {refused:?}");
        world.settle();
        world.all_arrived();
    }
}

/// A message or a Will kept gives its room before the store has done its command,
/// of which it cannot tell anything yet. It is read once it is stored, and
/// nothing is claimed before it meanwhile, though the reads have ended.
#[test]
fn what_gave_its_room_is_read_once_it_is_stored() {
    for will in [false, true] {
        let mut world = World::new(Qos::AtLeastOnce, 8);
        world.publish_unclaimed();
        world.store();
        world.answer();
        if will {
            assert_eq!(world.will(), Some(false));
        } else {
            assert!(!world.publish());
        }
        assert_eq!(world.behind(), 1);
        assert!(world.need(1) > 0);
        assert_eq!(world.behind(), 0);
        world.read_before_the_first_command();
        assert!(
            !world.publish(),
            "{will}: the one before it has not been read"
        );
        world.settle();
        world.all_arrived();
        assert!(world.publish(), "{will}: the direct way again");
        world.settle();
        world.all_arrived();
    }
}

/// Another client changes its subscriptions while the last page is under way. That
/// adds no message for this one: it has caught up.
#[test]
fn the_subscribe_of_another_client_does_not_hold_the_way_back() {
    let mut world = World::new(Qos::AtLeastOnce, 8);
    world.publish_unclaimed();
    world.commit();
    let filter = crate::contract::pubsub::SubscriptionFilter {
        filter: bytes(b"another/topic"),
        qos: Qos::AtLeastOnce,
        options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
        identifier: None,
    };
    world.step(Input::ConnectionSettings {
        connection: PUBLISHER,
        receive_maximum: 8,
        maximum_packet_size: 65536,
    });
    world.orders += 1;
    world.step(Input::Packet {
        connection: PUBLISHER,
        ingress_order: world.orders,
        packet: InboundPacket::Subscribe {
            packet_id: InboundPacketId::new(1).unwrap(),
            filters: crate::contract::pubsub::FilterList::copy_from(&[filter]).unwrap(),
            denied: 0,
        },
    });
    assert_eq!(world.commands.len(), 1, "the change is with the store");
    world.read();
    world.page();
    world.commit();
    assert!(world.publish(), "the direct way");
    world.settle();
    world.all_arrived();
    assert_eq!(world.shown, 1);
}

/// Messages of `length` bytes for a client of `window`, and what each takes.
fn long_messages(window: u16, length: usize) -> (World, u64) {
    let mut world = World::new(Qos::AtLeastOnce, window);
    world.length = length;
    let limits = world.owner.limits.as_mut().unwrap();
    limits.max_payload_bytes = PayloadBytes::new(length as u64);
    let publishers = Credits::new(PayloadBytes::new(1 << 20), ExchangeSlots::new(64));
    let account = AccountId::new(1);
    world.owner.slots.leases = LeaseTable::new(account, publishers, nonzero(64)).unwrap();
    let one = carried_bytes(&bytes(b"t/order"), &world.payload(1), None);
    (world, one)
}

/// The room is full of what is kept behind the gap: the read goes on.
#[test]
fn a_gap_is_read_though_those_kept_fill_the_room() {
    let (mut world, one) = long_messages(8, 32 * 1024);
    world.publish_unclaimed();
    for _ in 0..6 {
        world.publish();
    }
    assert_eq!(world.owner.pubsub.loaded_bytes(), 6 * one);
    world.owner.pubsub.outgoing_limit = 6 * one;
    world.settle();
    world.all_arrived();
}

/// The page has as many messages as one may hold, and was asked for before any was
/// kept: it does not say that nothing lacks behind it. The room is full. The next
/// read asks without any, finds nothing, and those kept stay.
#[test]
fn a_read_that_finds_nothing_takes_no_room_from_those_kept() {
    let (mut world, one) = long_messages(16, 4096);
    world.turns = false;
    for _ in 0..WORK_PAGE_LIMIT {
        world.publish_unclaimed();
    }
    world.commit();
    world.turns = true;
    world.work();
    for _ in 0..4 {
        assert!(!world.publish());
    }
    let all = (u64::from(WORK_PAGE_LIMIT) + 4) * one;
    world.owner.pubsub.outgoing_limit = all;
    world.read();
    world.page();
    assert_eq!((world.shown, world.behind()), (8, 4));
    assert_eq!(world.owner.pubsub.loaded_bytes(), all);
    world.commit();
    world.read();
    world.page();
    assert_eq!((world.shown, world.behind()), (8, 0));
    assert_eq!(world.owner.pubsub.loaded_bytes(), all);
    world.settle();
    world.all_arrived();
}

/// The session ends while messages are kept: behind a gap, at their place, or
/// claimed already. Nothing of them stays in memory, whatever the store answers
/// later.
#[test]
fn the_end_of_a_session_takes_what_was_kept() {
    for kept in ["behind a gap", "at their place", "claimed"] {
        for done in 0..5 {
            let mut world = World::new(Qos::AtLeastOnce, 8);
            world.publish_unclaimed();
            if kept != "behind a gap" {
                world.commit();
                world.turns = false;
                world.read();
                world.page();
            }
            for _ in 0..4 {
                assert!(!world.publish());
            }
            world.turns = true;
            if kept == "claimed" {
                world.work();
            }
            for _ in 0..done {
                world.store();
                world.answer();
            }
            world.read();
            world.owner.retire_session(TARGET).unwrap();
            world.commit();
            world.page();
            assert_eq!(world.owner.pubsub.deliveries.len(), 0, "{kept}, {done}");
            assert_eq!(world.owner.pubsub.loaded_bytes(), 0, "{kept}, {done}");
            assert!(!world.owner.has_ready_work(TARGET), "{kept}, {done}");
        }
    }
}

/// The connection ends while messages are kept. Those whose place is known stay
/// until they are stored; those behind a gap leave. The next connection gets
/// them all.
#[test]
fn a_client_that_comes_back_gets_what_was_kept() {
    for gap in [false, true] {
        for done in 0..8 {
            let mut world = World::new(Qos::AtLeastOnce, 1);
            if gap {
                world.publish_unclaimed();
            }
            for _ in 0..5 {
                world.publish();
            }
            for _ in 0..done {
                world.store();
                world.answer();
                world.read();
            }
            world.arrived.clear();
            world.come_back();
            assert_eq!(world.behind(), 0);
            world.settle();
            world.all_arrived();
            world.is_direct_again();
            world.settle();
            world.all_arrived();
        }
    }
}
