//! A read of the inventory from its start begins a pass over the Wills
//! there were then: a flow of newer ones does not keep the pass going, and
//! a Will that becomes pending behind its cursor is read by the next.

use super::super::*;
use super::capacity_wake::{admission, applied, will, world};
use crate::contract::will::WillIntent;
use alloc::vec::Vec;

/// The Will of a client that connected during the run, after every
/// operation the owner drew.
fn newer(sequence: u64) -> WillIntent {
    let mut intent = will(9);
    intent.id = OperationId::new(
        StoreIncarnation::new(1),
        RunEpoch::new(2),
        LogicalOwnerId::new(4),
        OperationSeq::new(1_000 + sequence),
    );
    intent
}

/// The session of `intent` ended: its Will is pending.
fn dies(owner: &mut Owner, pending: &mut Vec<WillIntent>, intent: WillIntent) {
    pending.push(intent);
    pending.sort_by_key(|intent| intent.id);
    owner.wills.rescan = true;
}

/// The owner reads the inventory once, and the store publishes the Will it
/// answers with, or refuses it if it is `full`.
fn turn(owner: &mut Owner, pending: &mut Vec<WillIntent>, full: Option<OperationId>) {
    let load = applied(owner, Input::DiscoverWills);
    let [(effect, Effect::LoadWills { after, .. })] = load.as_slice() else {
        panic!("no read of the inventory: {load:?}");
    };
    let mut left = pending.iter().filter(|intent| Some(intent.id) > *after);
    let read = left.next().cloned();
    let input = Input::WillPage {
        effect: *effect,
        next: left.next().and(read.as_ref()).map(|intent| intent.id),
        items: BoundedVec::from_slice(read.as_slice(), 1).expect("one"),
        next_due: None,
    };
    let effects = applied(owner, input);
    let Some(read) = read else {
        return;
    };
    let (effect, operation, facts) = admission(&effects);
    let outcome = if full == Some(read.id) {
        StoreOutcome::RejectedCertain(RejectReason::CapacityExceeded(Resource::References))
    } else {
        pending.retain(|intent| intent.id != read.id);
        StoreOutcome::Committed(facts)
    };
    let reply = StoreReply::Outcome(outcome);
    let input = Input::StoreResult {
        effect,
        operation,
        reply,
    };
    applied(owner, input);
}

/// The turns until the Will of a client connected long ago goes, if it dies
/// behind the cursor while a newer client dies at each turn.
fn turns_behind_newer_ones(full: Option<OperationId>) -> Option<u64> {
    let mut owner = world();
    let mut pending = Vec::new();
    dies(&mut owner, &mut pending, will(9));
    dies(&mut owner, &mut pending, newer(0));
    turn(&mut owner, &mut pending, full);
    dies(&mut owner, &mut pending, will(3));
    (1..=8).find(|&sequence| {
        dies(&mut owner, &mut pending, newer(sequence));
        turn(&mut owner, &mut pending, full);
        pending.iter().all(|intent| intent.id != will(3).id)
    })
}

#[test]
fn a_will_behind_the_cursor_does_not_wait_for_the_end_of_newer_ones() {
    assert_eq!(turns_behind_newer_ones(None), Some(2));
}

/// The cursor stays behind a Will put off, which is not read at each turn.
#[test]
fn nor_does_it_while_another_will_is_put_off() {
    assert_eq!(turns_behind_newer_ones(Some(will(9).id)), Some(2));
}
