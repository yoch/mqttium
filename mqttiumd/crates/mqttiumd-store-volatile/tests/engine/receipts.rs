//! The receipts of a store: closed and collected by pages, and read back.
use mqttiumd_contract::ids::{OperationSeq, PayloadSeq, PublicationSeq};
use mqttiumd_contract::receipts::ReceiptOrigin;
use mqttiumd_lab::store::conformance::a_maximum_product_subscription_prefix_fits_the_collection_budget;

use super::*;

/// The closure of the first `count` operations of a world and of what they
/// published.
fn closed(epoch: RunEpoch, count: u64) -> ReceiptClosure {
    ReceiptClosure {
        through: OperationSeq::new(count),
        publication_through: PublicationSeq::new(count),
        payload_through: PayloadSeq::new(count),
        ..ReceiptClosure::empty(ReceiptOrigin::of(operation_id(epoch, 1)))
    }
}

/// A store and the reference with `messages` receipts, and none closed.
fn with_receipts(case: Case, messages: u64) -> Twin {
    let limits = Limits {
        receipt_slots: ReceiptLimit::of(2048),
        ..fixture_limits()
    };
    let mut twin = Twin::new(case, limits);
    twin.collect(closed(twin.model.epoch, 0));
    for sequence in 1..=messages {
        let message = qos1(&twin.model.admission(sequence, 7, b"payload", &[]));
        assert!(twin.apply(&message).committed_now());
    }
    twin
}

/// The pages of a collection take each receipt once, whatever is lost: an
/// answer, the process, or the medium for a time.
#[test]
fn partial_collections_count_each_receipt_once() {
    each_case(|case| {
        let mut twin = with_receipts(case, 4);
        let epoch = twin.model.epoch;
        let closure = closed(epoch, 4);
        let page = |closure| ReceiptCollection { closure, limit: 1 };
        let collect =
            |twin: &mut Twin, closure| twin.each(|store| store.collect_receipts(page(closure)));
        collect(&mut twin, closure).expect("a page");
        let before = twin.state();
        twin.durability(Durability::Failing);
        assert_eq!(
            collect(&mut twin, closure),
            Ok(ReceiptCollectionReply::PendingOrUnknown)
        );
        assert_eq!(twin.state(), before);
        twin.durability(Durability::Available);
        collect(&mut twin, closure).expect("a page whose answer is lost");

        let mut twin = twin.reopen();
        let frontier = twin.each(|store| store.receipt_frontier(closure.origin));
        assert_eq!(frontier, Ok(Some(closure)));
        for sequence in 1..=4 {
            let old = qos1(&twin.model.admission(sequence, 7, b"payload", &[]));
            assert_eq!(
                twin.apply(&old).reply(),
                StoreReply::Outcome(StoreOutcome::RetiredOutcomeUnavailable)
            );
        }
        // An old request goes on with the same collection, to its end.
        for remaining in [1, 0] {
            collect(&mut twin, closed(epoch, 0)).expect("a page");
            assert_eq!(twin.state().accounts.receipt_slots.get(), remaining);
        }
        let stable = twin.state();
        assert_eq!(
            collect(&mut twin, closed(epoch, 0)),
            Ok(ReceiptCollectionReply::Applied {
                closure,
                removed: 0,
                retained: 0,
                more: false
            })
        );
        assert_eq!(twin.state(), stable);
    });
}

/// A fence above what was seen, and the closure of the receipts below, are
/// seen by the next command.
#[test]
fn a_fence_and_a_collection_are_seen_by_the_next_command() {
    each_case(|case| {
        let mut twin = with_receipts(case, 1);
        let epoch = twin.model.epoch;
        assert!(twin.resolve(operation_id(epoch, 5)).fenced_now);
        let fenced = twin.apply(&twin.model.admission(5, 5, b"e", &[twin.model.b]));
        assert_eq!(fenced.reply(), rejected(RejectReason::Fenced));
        assert!(!fenced.wrote());
        twin.collect(closed(epoch, 1));
        let retired = twin.apply(&qos1(&twin.model.admission(1, 7, b"payload", &[])));
        assert_eq!(
            retired.reply(),
            StoreReply::Outcome(StoreOutcome::RetiredOutcomeUnavailable)
        );
    });
}

/// What a store says that it holds is what is there: in its state, and in its
/// files once it is closed.
#[test]
fn what_is_counted_is_what_is_held() {
    each_case(|case| {
        let mut twin = Twin::new(case, roomy());
        let counted = |twin: &mut Twin, messages| {
            let state = twin.state();
            assert_eq!(state.payloads.len(), messages);
            for store in [&twin.grouped.store, &twin.sequential.store] {
                let (accounts, limits) = store.store().usage();
                assert_eq!((accounts, limits), (state.accounts, state.limits));
                let filed = LogStore::inspect(&twin_path(twin, store)).expect("its files");
                assert_eq!(filed.accounts, accounts);
            }
        };
        counted(&mut twin, 0);
        let b = twin.model.b;
        twin.apply(&twin.model.admission(1, 1, b"p1", &[b]));
        counted(&mut twin, 1);
        let refused = twin.model.release(3, 99, 99);
        twin.compare(&[twin.model.admission(2, 2, b"p2", &[b]), refused]);
        counted(&mut twin, 2);
        assert_eq!(twin.state().operations.len(), 3);
        for through in [0, 1] {
            twin.collect(closed(twin.model.epoch, through));
        }
        assert_eq!(twin.state().operations.len(), 2);
        counted(&mut twin, 2);
        twin.each(|store| store.admin(AdminCommand::DeleteSession { session: b }))
            .expect("deleted");
        counted(&mut twin, 0);
        counted(&mut twin.reopen(), 0);
    });
}

fn twin_path(twin: &Twin, store: &LogStore) -> PathBuf {
    let first = std::ptr::eq(store, &twin.grouped.store);
    twin.files[usize::from(!first)].path()
}

/// The longest legal subscriptions, as many as one pass collects.
#[test]
fn the_longest_subscriptions_fit_the_budget_of_a_collection() {
    each_case(|case| {
        let files = Files::new(case);
        a_maximum_product_subscription_prefix_fits_the_collection_budget(&|incarnation, limits| {
            files.create(incarnation, limits)
        });
    });
}

/// The files have the state before a collection until it is synced, and the
/// state after it from then on: it leaves no receipt of its own.
#[cfg(feature = "log-write-points")]
#[test]
fn a_collection_is_whole_in_the_files_or_not_there() {
    use mqttiumd_store_volatile::log::LogWritePoint;
    use std::sync::{Arc, Mutex};
    each_case(|case| {
        let mut twin = with_receipts(case, 1);
        let (before, path) = (twin.state(), twin.files[0].path());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let found = Arc::clone(&seen);
        (twin.grouped.store).set_write_hook(Some(Box::new(move |point| {
            let state = LogStore::inspect(&path).expect("its files");
            found.lock().expect("not poisoned").push((point, state));
        })));
        twin.collect(closed(twin.model.epoch, 1));
        let after = twin.state();
        assert_eq!((before.operations.len(), after.operations.len()), (1, 0));
        twin.grouped.store.set_write_hook(None);
        let seen = std::mem::take(&mut *seen.lock().expect("not poisoned"));
        let at = |wanted| {
            let mut states = seen.iter().filter(|(point, _)| *point == wanted);
            let state = &states.next().expect("the point was passed").1;
            assert!(states.next().is_none(), "one frame");
            state
        };
        assert_eq!(at(LogWritePoint::BeforeAppend), &before);
        assert_eq!(at(LogWritePoint::AfterSync), &after);
    });
}
