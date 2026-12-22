//! The start-up collection of the receipts of earlier runs
//! (`ClosedCollector`): asked again until the store holds none, given up for
//! lack of progress and never for the number of its passes.
use super::super::start::{ClosedCollector, CollectionStep};
use super::*;
use crate::writer::ControlResponse;
use mqttiumd_contract::ids::{LogicalOwnerId, OperationSeq, RunEpoch};
use mqttiumd_contract::receipts::{
    ClosedReceiptCollection, ClosedReceiptReply, MAX_COLLECTION_ROWS, ReceiptClosure,
    ReceiptCollection, ReceiptCollectionReply, ReceiptOrigin,
};
use mqttiumd_store_api::DurableStore;
use mqttiumd_store_volatile::VolatileHandle;

const BOUND: Duration = Duration::from_secs(10);
const RECEIPTS: u64 = 128 * 128;
/// The passes that collect them, then the one that takes the origin.
const PASSES: usize = 16_384 / MAX_COLLECTION_ROWS as usize + 1;

fn journal() -> (Directory, Events) {
    let directory = Directory::new();
    let events = Events::open(&directory.0.join("events.jsonl")).unwrap();
    (directory, events)
}

fn answer(collection: ClosedReceiptCollection, reply: ClosedReceiptReply) -> ControlResponse {
    ControlResponse::Closed {
        collection,
        result: Ok(reply),
    }
}

fn applied(removed: u16, removed_origins: u16, more: bool) -> ClosedReceiptReply {
    ClosedReceiptReply::Applied {
        through: RunEpoch::new(1),
        removed,
        removed_origins,
        retained: 0,
        more,
    }
}

/// Collects everything from `store`, its first 128 answers lost, and
/// returns the passes that removed something.
fn collect(store: &mut impl DurableStore, epoch: RunEpoch) -> usize {
    let (_directory, events) = journal();
    let now = Instant::now();
    let mut collector = ClosedCollector::new(epoch, BOUND, now).unwrap();
    let mut undecided = 0;
    let mut passes = 0;
    loop {
        let (collection, _) = collector.ask(now).unwrap();
        let reply = if undecided < 128 {
            undecided += 1;
            ClosedReceiptReply::PendingOrUnknown
        } else {
            passes += 1;
            store.collect_closed_receipts(collection).unwrap()
        };
        let step = collector.answered(&events, answer(collection, reply), now);
        if step.unwrap() == CollectionStep::Complete {
            return passes;
        }
    }
}

/// An image with `RECEIPTS` receipts and one origin of an earlier run, and
/// the epoch after it.
fn filled(path: &Path) -> (VolatileHandle, RunEpoch) {
    let incarnation = mqttiumd_contract::ids::StoreIncarnation::new(7);
    let mut store = VolatileHandle::open_or_create(
        path,
        incarnation,
        crate::writer::limits(crate::writer::STORED_BYTES),
        None,
        false,
    )
    .unwrap();
    let old = RunEpoch::new(1);
    let operation =
        |owner, sequence| OperationId::new(incarnation, old, owner, OperationSeq::new(sequence));
    let origin = ReceiptOrigin::of(operation(LogicalOwnerId::new(1), 1));
    open_epoch(&mut *store, 1);
    assert!(matches!(
        store.collect_receipts(ReceiptCollection {
            closure: ReceiptClosure::empty(origin),
            limit: 1,
        }),
        Ok(ReceiptCollectionReply::Applied { .. })
    ));
    for sequence in 1..=RECEIPTS {
        let id = operation(LogicalOwnerId::new(0), sequence);
        assert!(store.resolve_and_fence(id).fenced_now);
    }
    let epoch = open_epoch(&mut *store, 2);
    store.save_snapshot().unwrap();
    (store, epoch)
}

fn open_epoch(store: &mut impl DurableStore, run: u8) -> RunEpoch {
    use mqttiumd_contract::command::{OpenEpoch, OpeningAttempt, OpeningTicket, StartupNonce};
    use mqttiumd_contract::outcome::OpeningOutcome;
    let ledger = store.ledger().unwrap();
    let opened = store.open_epoch(&OpenEpoch {
        attempt: OpeningAttempt {
            startup: StartupNonce::new([run; 16]),
            ticket: OpeningTicket::new(1),
        },
        incarnation: ledger.incarnation(),
        after: ledger.last_opened(),
    });
    match opened.unwrap() {
        OpeningOutcome::Committed(opened) => opened.epoch,
        other => panic!("{other:?}"),
    }
}

#[test]
fn every_receipt_of_earlier_runs_is_collected_from_both_stores() {
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let (mut volatile, epoch) = filled(&path);
    assert_eq!(collect(&mut *volatile, epoch), PASSES);
    assert_eq!(volatile.snapshot().unwrap().accounts.receipt_slots.get(), 0);
    drop(volatile);
    let mut durable = mqttiumd_store_sqlite::SqliteStore::open(&path).unwrap();
    assert_eq!(collect(&mut durable, epoch), PASSES);
    assert_eq!(durable.snapshot().unwrap().accounts.receipt_slots.get(), 0);
}

#[test]
fn a_pass_that_removes_nothing_and_leaves_more_is_refused() {
    let (_directory, events) = journal();
    let now = Instant::now();
    let mut collector = ClosedCollector::new(RunEpoch::new(2), BOUND, now).unwrap();
    let (collection, _) = collector.ask(now).unwrap();
    let stalled = collector.answered(&events, answer(collection, applied(0, 0, true)), now);
    assert_eq!(stalled.unwrap_err().code, "startup_collection_stalled");
}

/// Only a pass that removed something moves the deadline.
#[test]
fn the_collection_is_given_up_a_bound_after_its_last_progress() {
    let (_directory, events) = journal();
    let start = Instant::now();
    let mut collector = ClosedCollector::new(RunEpoch::new(2), BOUND, start).unwrap();
    let last = start + BOUND - Duration::from_secs(1);
    let (collection, _) = collector.ask(last).unwrap();
    let mut answered = |reply, now| {
        collector
            .answered(&events, answer(collection, reply), now)
            .unwrap()
    };
    assert_eq!(answered(applied(0, 1, true), last), CollectionStep::More);
    let undecided = answered(ClosedReceiptReply::PendingOrUnknown, last + BOUND / 2);
    assert_eq!(undecided, CollectionStep::Undecided);
    assert!(
        collector
            .ask(last + BOUND - Duration::from_millis(1))
            .is_ok()
    );
    let given_up = collector.ask(last + BOUND).unwrap_err();
    assert_eq!(given_up.code, "startup_collection_deadline");
}
