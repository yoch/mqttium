//! Several Wills on a page. Each is planned by a step of its own, and has its
//! own command and its own answer: one that cannot go holds none of the others.

use super::super::*;
use super::capacity_wake::{
    CONN, WHOLE, applied, bytes, collect, deferred_for_receipts, register, taken, world,
};
use super::route_wake::subscribed;
use super::unanswered::{Effects, FENCED, PUMP, Sent, delay, given, of, receiver, three};
use super::{MAX_UNANSWERED, MAX_WILLS_READ, WillDeferredReason};
use crate::contract::ids::LogicalTime;
use crate::contract::pubsub::{FilterList, SubscriptionFilter, SubscriptionOptions};
use crate::contract::will::WillIntent;
use alloc::vec::Vec;

const NO_RECEIPT: StoreOutcome =
    StoreOutcome::RejectedCertain(RejectReason::CapacityExceeded(Resource::ReceiptSlots));

/// The owner asks for a page: where it begins, and how many Wills it takes.
fn asked(owner: &mut Owner) -> (EffectId, Option<OperationId>, usize) {
    let load = applied(owner, Input::DiscoverWills);
    let [(effect, Effect::LoadWills { after, limit })] = load.as_slice() else {
        panic!("no read of the inventory: {load:?}");
    };
    (*effect, *after, *limit as usize)
}

/// The page that the owner asks for, of the Wills of `stored`.
fn page(owner: &mut Owner, stored: &[WillIntent]) -> Option<Input> {
    let (effect, after, limit) = asked(owner);
    let due: Vec<_> = (stored.iter())
        .filter(|item| after.is_none_or(|after| item.id > after))
        .cloned()
        .collect();
    let items = &due[..due.len().min(limit)];
    Some(Input::WillPage {
        effect,
        next: (items.last())
            .filter(|_| items.len() < due.len())
            .map(|item| item.id),
        items: BoundedVec::from_slice(items, limit).expect("within the limit"),
    })
}

/// Plans the next Will of `page`.
fn step(owner: &mut Owner, page: &mut Option<Input>) -> Effects {
    let result = owner.step_in_place(page, WHOLE);
    assert!(matches!(result, StepResult::Applied { .. }), "{result:?}");
    taken(owner)
}

fn sent(owner: &mut Owner, page: &mut Option<Input>) -> Sent {
    Sent::of(&step(owner, page))
}

/// Several clients died together, two of them with a retained Will on one
/// topic: one page has their Wills, and the next read waits for the first answer
/// to each.
#[test]
fn the_wills_of_a_page_go_together() {
    let mut stored = three();
    stored[1].spec.topic = bytes(PUMP);
    let mut owner = world();
    let mut page = page(&mut owner, &stored);
    let mut all = Vec::new();
    while page.is_some() {
        all.push(sent(&mut owner, &mut page));
    }
    let wills: Vec<_> = all.iter().map(Sent::will).collect();
    assert_eq!(wills, stored.iter().map(|item| item.id).collect::<Vec<_>>());
    owner.wills.rescan = true;
    for sent in all {
        assert!(!owner.will_discovery_startable());
        sent.stored(&mut owner);
    }
    assert!(owner.will_discovery_startable());
}

/// The Wills of `count` clients that died together, none of them retained.
fn many(count: u64) -> Vec<WillIntent> {
    (0..count)
        .map(|n| {
            let mut value = of(9 + n, alloc::format!("client-{n}").as_bytes(), PUMP);
            value.spec.retain = false;
            value
        })
        .collect()
}

/// More Wills came due than a page has: the pass goes on with the next page at
/// once. The delay between two passes comes after its last page, not before.
#[test]
fn the_next_page_of_a_pass_is_read_at_once() {
    let stored = many(u64::from(MAX_WILLS_READ) + 1);
    let mut owner = world();
    owner.wills.due = true;
    for (wills, goes_on) in [(MAX_WILLS_READ, true), (1, false)] {
        let mut page = page(&mut owner, &stored);
        for _ in 0..wills {
            sent(&mut owner, &mut page).stored(&mut owner);
        }
        assert!(page.is_none());
        assert_eq!(owner.will_read_at_once(), goes_on);
    }
}

/// A page has 32 Wills at most, and no more than the table has places.
#[test]
fn a_page_has_no_more_wills_than_the_table_has_places() {
    let stored = many(100);
    let mut owner = world();
    let mut sizes = Vec::new();
    while owner.will_discovery_startable() {
        let mut page = page(&mut owner, &stored);
        let mut size = 0;
        while page.is_some() {
            // Only the first page is answered for good.
            let sent = sent(&mut owner, &mut page);
            size += 1;
            if sizes.is_empty() && size % 2 == 0 {
                sent.stored(&mut owner);
            } else {
                sent.unknown(&mut owner);
            }
        }
        sizes.push(size);
    }
    let most = MAX_WILLS_READ as usize;
    assert_eq!(sizes, [most, most, MAX_UNANSWERED - most - most / 2]);
}

/// A Will that is put off, or that the store refuses, does not hold those
/// behind it, and comes back alone.
#[test]
fn one_refused_will_does_not_end_its_page() {
    let mut stored = three();
    // Five sessions receive what is sent to `atelier/#`, one too many.
    let mut owner = subscribed(b"cave/pump");
    stored[1].spec.topic = bytes(b"cave/valve");
    stored[2].spec.topic = bytes(b"cave/lamp");
    let mut first_page = page(&mut owner, &stored);
    let retry = delay(&step(&mut owner, &mut first_page));
    assert_eq!(
        owner.will_status().deferred,
        Some((stored[0].id, WillDeferredReason::Fanout))
    );
    let refused = sent(&mut owner, &mut first_page);
    let last = sent(&mut owner, &mut first_page);
    assert_eq!(
        (refused.will(), last.will()),
        (stored[1].id, stored[2].id),
        "the page ends with the one put off"
    );
    let effects = refused.answered(&mut owner, FENCED);
    assert!(effects.is_empty(), "the delay runs already: {effects:?}");
    last.stored(&mut owner);
    stored.pop();
    assert!(!owner.will_discovery_owed(), "it is read for nothing");
    let now = LogicalTime::new(10_000);
    applied(&mut owner, Input::Deadline { token: retry, now });
    let mut next_page = page(&mut owner, &stored);
    step(&mut owner, &mut next_page);
    assert_eq!(sent(&mut owner, &mut next_page).will(), stored[1].id);
}

/// One receipt is left: the first Will of a page takes it, the page ends
/// there, and the next read begins with the second.
#[test]
fn the_rest_of_a_page_without_receipt_keeps_its_place() {
    let stored = three();
    let mut owner = world();
    let token = deferred_for_receipts(&mut owner, 1);
    collect(&mut owner);
    let mut first_page = page(&mut owner, &stored);
    let first = sent(&mut owner, &mut first_page);
    step(&mut owner, &mut first_page);
    assert!(first_page.is_none(), "the page goes on without a receipt");
    assert_eq!(
        owner.will_status().deferred,
        Some((stored[1].id, WillDeferredReason::ReceiptCapacity))
    );
    first.stored(&mut owner);
    assert!(!owner.will_discovery_startable());
    let now = LogicalTime::new(10_000);
    applied(&mut owner, Input::Deadline { token, now });
    let (_, after, _) = asked(&mut owner);
    assert_eq!(after, Some(stored[0].id));
}

/// A subscription change goes to the store while a page is under way: the rest
/// of the page waits for its answer, and goes on where it was.
#[test]
fn the_rest_of_a_page_that_waits_goes_on_where_it_was() {
    let stored = three();
    let mut owner = world();
    let mut page = page(&mut owner, &stored);
    let first = sent(&mut owner, &mut page);
    let change = applied(
        &mut owner,
        Input::Packet {
            connection: CONN,
            ingress_order: 1,
            packet: InboundPacket::Subscribe {
                denied: 0,
                packet_id: InboundPacketId::new(1).expect("non-zero"),
                filters: FilterList::copy_from(&[SubscriptionFilter {
                    filter: bytes(PUMP),
                    qos: Qos::AtMostOnce,
                    options: SubscriptionOptions::DEFAULT,
                }])
                .expect("one"),
            },
        },
    );
    for _ in 0..2 {
        let result = owner.step_in_place(&mut page, WHOLE);
        assert!(
            matches!(result, StepResult::NeedCapacity { .. }),
            "{result:?}"
        );
        assert!(page.is_some());
    }
    first.stored(&mut owner);
    super::capacity_wake::commit(&mut owner, &change, |_| CommitFacts::SubscriptionsChanged {
        session: SessionId::new(1),
        route_revision: Revision::new(2),
        replayed: 0,
        replayed_qos0: 0,
        replay_order: mqttiumd_contract::outcome::ReplayOrder::None,
    });
    assert_eq!(sent(&mut owner, &mut page).will(), stored[1].id);
    assert_eq!(sent(&mut owner, &mut page).will(), stored[2].id);
    assert!(page.is_none());
}

/// The page keeps the room of its answer while Wills are behind the one that
/// goes: they do not take it.
#[test]
fn a_page_keeps_the_room_of_its_answer_until_its_last_will() {
    let stored = &three()[..2];
    let mut owner = world();
    let mut page = page(&mut owner, stored);
    owner.set_reply_room(ReplyRoom { free: 1 });
    let result = owner.step_in_place(&mut page, WHOLE);
    assert!(
        matches!(result, StepResult::NeedCapacity { need, .. } if need.resource == Resource::ResultSlots),
        "{result:?}"
    );
    owner.set_reply_room(ReplyRoom { free: 2 });
    sent(&mut owner, &mut page);
    owner.set_reply_room(ReplyRoom { free: 1 });
    sent(&mut owner, &mut page);
    assert!(page.is_none());
}

/// A reload begins while a page is under way: the rest is read again once it
/// is done, and judged under the new rules.
#[test]
fn a_reload_leaves_the_rest_of_a_page_for_another_read() {
    let stored = three();
    let mut owner = world();
    let mut first_page = page(&mut owner, &stored);
    let first = sent(&mut owner, &mut first_page);
    owner.set_will_gated(true);
    let effects = step(&mut owner, &mut first_page);
    assert!(effects.is_empty(), "judged by the old rules: {effects:?}");
    assert!(first_page.is_none(), "the page goes on");
    first.stored(&mut owner);
    assert!(!owner.will_discovery_startable());
    owner.set_will_gated(false);
    let mut next_page = page(&mut owner, &stored);
    assert_eq!(sent(&mut owner, &mut next_page).will(), stored[1].id);
}

/// A page has a Will of unknown outcome, and its receipt says "stored" before
/// its turn. It has a command for nothing: the store refuses it, nobody gets the
/// Will twice, and the pass after the delay no longer finds it.
#[test]
fn a_will_found_stored_after_its_page_was_read_is_given_once() {
    let stored = &mut three()[..2];
    stored[0].spec.topic = bytes(PUMP);
    stored[0].spec.qos = Qos::AtMostOnce;
    let mut owner = receiver();
    let mut first_page = page(&mut owner, stored);
    let first = sent(&mut owner, &mut first_page).unknown(&mut owner);
    sent(&mut owner, &mut first_page).stored(&mut owner);
    owner.wills.rescan = true;
    let mut second_page = page(&mut owner, &stored[..1]);
    let effects = first.receipt(&mut owner, StoreOutcome::Committed(first.facts));
    assert_eq!(given(&mut owner, &effects), 1, "{effects:?}");
    let again = sent(&mut owner, &mut second_page);
    assert_eq!(again.will(), stored[0].id);
    let refused = StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed);
    let effects = again.answered(&mut owner, refused);
    assert_eq!(given(&mut owner, &effects), 0, "{effects:?}");
    let token = delay(&effects);
    let now = LogicalTime::new(10_000);
    applied(&mut owner, Input::Deadline { token, now });
    let mut last_page = page(&mut owner, &[]);
    assert!(step(&mut owner, &mut last_page).is_empty());
    assert_eq!(owner.will_status().deferred, None);
    assert!(!owner.will_discovery_owed());
}

/// Receipts come back between two Wills of a page, and the store has refused
/// one of them for want of one. If it is the first, there may be one now, and
/// it is read again at once. The second was planned after they came back.
#[test]
fn each_will_of_a_page_knows_what_came_back_since_it_was_planned() {
    for first_is_refused in [true, false] {
        let stored = &three()[..2];
        let mut owner = world();
        register(&mut owner);
        let mut page = page(&mut owner, stored);
        let first = sent(&mut owner, &mut page);
        collect(&mut owner);
        let second = sent(&mut owner, &mut page);
        let (refused, stored) = if first_is_refused {
            (first, second)
        } else {
            (second, first)
        };
        stored.stored(&mut owner);
        refused.answered(&mut owner, NO_RECEIPT);
        assert_eq!(owner.will_discovery_owed(), first_is_refused);
    }
}
