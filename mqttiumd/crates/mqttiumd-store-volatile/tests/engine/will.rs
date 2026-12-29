//! A Will: what holds it once its session ended, and its message.
use mqttiumd_contract::capacity::{PayloadBytes, ReceiptSlots};
use mqttiumd_contract::command::{Costs, DeliveryCause, PayloadRef, Target};
use mqttiumd_contract::ids::{OperationSeq, PayloadId, PayloadSeq, PublicationSeq};
use mqttiumd_contract::receipts::ReceiptOrigin;
use mqttiumd_contract::session::{SessionAction, SessionExpiry, SessionGuard, SessionLifecycle};
use mqttiumd_contract::will::{WillPublication, WillSpec, WillState};
use mqttiumd_lab::store::account_conformance::end_will;
use mqttiumd_lab::store::ownership_conformance::opened;
use mqttiumd_store_api::{AdminDone, OpenReceipts, ReadBudget};

use super::*;

const LAST: &[u8] = b"offline";
const SHORT: SessionExpiry = SessionExpiry::OnDisconnect;

/// The opening of a session of `client` that leaves this Will.
fn opening(
    operation: OperationId,
    client: &str,
    expiry: SessionExpiry,
    payload: &SharedBytes,
    retain: bool,
) -> Command {
    command(Recipe::SessionLifecycle(SessionLifecycle {
        operation,
        action: SessionAction::OpenWillAt {
            owner: None,
            client_id: SharedBytes::copy_from(client.as_bytes(), 64).expect("fits"),
            expected: None,
            clean_start: false,
            expiry,
            now: 0,
            will: Some(WillSpec {
                retain,
                qos: Qos::AtLeastOnce,
                topic: SharedBytes::copy_from(TOPIC, 256).expect("fits"),
                payload: payload.clone(),
                properties: Default::default(),
            }),
        },
    }))
}

/// Opens the session, and gives its Will too.
fn open_with_will(
    twin: &mut Twin,
    sequence: u64,
    expiry: SessionExpiry,
    retain: bool,
) -> (SessionGuard, OperationId) {
    let epoch = twin.model.epoch;
    let operation = operation_id(epoch, sequence);
    let payload = SharedBytes::copy_from(LAST, 64).expect("fits");
    let open = opening(operation, "will-source", expiry, &payload, retain);
    let guard = opened(twin.apply(&open).reply(), epoch, sequence);
    (guard, operation)
}

/// The message of the Will, under these identities. If the Will is retained,
/// `retain` says which receivers get it as such.
fn message(
    twin: &Twin,
    sequence: u64,
    will: OperationId,
    (publication, content): (u64, u64),
    targets: &[SessionId],
    retain: Option<u16>,
) -> Command {
    let epoch = twin.model.epoch;
    let operation = operation_id(epoch, sequence);
    let publication = publication_id(epoch, publication);
    let length = PayloadBytes::new(LAST.len() as u64);
    let targets: Vec<_> = (0..)
        .zip(targets)
        .map(|(index, &session)| Target {
            session,
            session_revision: Revision::new(1),
            delivery: DeliveryId { publication, index },
            effective_qos: Qos::AtLeastOnce,
            cause: DeliveryCause::LiveExact,
        })
        .collect();
    Command {
        payload: Some(SharedBytes::copy_from(LAST, 64).expect("fits")),
        ..command(Recipe::WillPublication(WillPublication {
            live_retain: retain.map(RetainMask::from_u16),
            operation,
            will,
            publication,
            route_revision: twin.state().route_revision,
            topic: SharedBytes::copy_from(TOPIC, 256).expect("fits"),
            payload: PayloadRef {
                id: PayloadId::new(
                    INCARNATION,
                    epoch,
                    operation.owner(),
                    PayloadSeq::new(content),
                ),
                length,
            },
            costs: Costs {
                payload_bytes: length,
                references: References::new(targets.len() as u64 + u64::from(retain.is_some())),
                exchange_slots: ExchangeSlots::ZERO,
                receipt_slots: ReceiptSlots::new(1),
            },
            targets: BoundedVec::from_slice(&targets, 2).expect("fits"),
            now: Default::default(),
        }))
    }
}

/// The receipts from `first` on, up to this operation, publication and content.
fn closed(first: OperationId, operation: u64, message: u64) -> ReceiptClosure {
    ReceiptClosure {
        origin: ReceiptOrigin::of(first),
        through: OperationSeq::new(operation),
        publication_through: PublicationSeq::new(message),
        payload_through: PayloadSeq::new(message),
    }
}

const RETIRED: StoreReply = StoreReply::Outcome(StoreOutcome::RetiredOutcomeUnavailable);

#[test]
fn a_retained_will_stays_after_its_session_its_copies_and_its_receipts() {
    each_case(|case| {
        let mut twin = Twin::new(case, fixture_limits());
        let (epoch, b, c) = (twin.model.epoch, twin.model.b, twin.model.c);
        let (guard, will) = open_with_will(&mut twin, 1, SHORT, true);
        let end = end_will(operation_id(epoch, 2), guard, SHORT, true);
        assert!(twin.apply(&end).committed_now());
        let mut twin = twin.reopen();
        let pending = twin.state();
        assert!(!pending.sessions.contains_key(&guard.session));
        assert!(pending.wills[&will].spec.retain);
        let admission = message(&twin, 3, will, (3, 3), &[b, c], Some(0b10));
        let first = twin.apply(&admission);
        assert!(first.committed_now());
        let state = twin.state();
        let retained = &state.retained[TOPIC];
        assert_eq!(retained.publication, publication_id(epoch, 3));
        assert_eq!(retained.producer_client_id, b"will-source");
        assert!(state.wills.is_empty());
        assert_eq!(state.accounts.references, References::new(3));
        let flags: Vec<_> = state.obligations.values().map(|copy| copy.retain).collect();
        assert_eq!(flags, [false, true]);
        assert_eq!(twin.apply(&admission).reply(), first.reply());
        assert_eq!(twin.state(), state);
        for session in [b, c] {
            let deleted = twin.each(|store| store.admin(AdminCommand::DeleteSession { session }));
            assert_eq!(deleted, Ok(AdminDone::SessionDeleted));
        }
        twin.collect(closed(will, 3, 3));
        let mut twin = twin.reopen();
        let alone = twin.state();
        assert_eq!(alone.retained, state.retained);
        assert_eq!(alone.accounts.references, References::new(1));
        assert_eq!(twin.apply(&admission).reply(), RETIRED);
        assert_eq!(twin.state(), alone);
    });
}

/// From the session that ends to the last copy, each holder leaves without
/// the others, and nothing that was used is used again.
#[test]
fn a_will_outlives_its_session_and_is_published_once() {
    each_case(|case| {
        let mut twin = Twin::new(case, roomy());
        let (epoch, b, c) = (twin.model.epoch, twin.model.b, twin.model.c);
        let (guard, will) = open_with_will(&mut twin, 1, SHORT, false);
        let armed = twin.state();
        assert_eq!(armed.wills.len(), 1);
        assert_eq!(armed.wills[&will].state, WillState::Armed);
        let due = twin.each(|store| store.read_wills(None, 0, 4, ReadBudget::PAGE));
        assert!(due.expect("healthy").items.is_empty());
        let end = end_will(operation_id(epoch, 2), guard, SHORT, true);
        assert!(twin.apply(&end).committed_now());
        let pending = twin.state();
        assert!(!pending.sessions.contains_key(&guard.session));
        assert_eq!(pending.wills[&will].state, WillState::Due(0));

        let publish = message(&twin, 3, will, (3, 3), &[b, c], None);
        let first = twin.apply(&publish);
        assert!(first.committed_now());
        let mut twin = twin.reopen();
        let admitted = twin.state();
        assert!(admitted.wills.is_empty());
        assert_eq!(admitted.obligations.len(), 2);
        assert_eq!(twin.apply(&publish).reply(), first.reply());
        assert_eq!(twin.state(), admitted, "the lost answer is given again");
        let again = message(&twin, 4, will, (4, 4), &[b, c], None);
        assert!(!twin.apply(&again).committed_now(), "the Will was used");
        assert_eq!(twin.state().obligations.len(), 2);

        let deleted = twin.each(|store| store.admin(AdminCommand::DeleteSession { session: b }));
        assert_eq!(deleted, Ok(AdminDone::SessionDeleted));
        let held = twin.state();
        assert_eq!(held.obligations.len(), 1, "that of the other receiver");
        assert_eq!(held.accounts.references, References::new(1));
        let copy = delivery(epoch, 3, 1);
        let last = finish(epoch, 6, copy, c, 1, 5);
        for command in [&claim(epoch, 5, copy, c, 1), &last] {
            assert!(twin.apply(command).committed_now());
        }
        let ended = twin.state();
        assert!(ended.obligations.is_empty() && ended.payloads.is_empty());
        assert!(!twin.apply(&last).committed_now());
        assert_eq!(twin.state(), ended);

        twin.collect(closed(will, 6, 3));
        let mut twin = twin.reopen();
        let collected = twin.state();
        assert!(collected.operations.is_empty());
        assert_eq!(twin.apply(&publish).reply(), RETIRED);
        assert_eq!(twin.state(), collected);
        let (guard, newer) = open_with_will(&mut twin, 7, SHORT, false);
        let end = end_will(operation_id(epoch, 8), guard, SHORT, true);
        assert!(twin.apply(&end).committed_now());
        // The identities of the message whose receipt was collected.
        for (sequence, used) in [(9, (3, 9)), (10, (10, 3))] {
            let reused = message(&twin, sequence, newer, used, &[], None);
            assert!(!twin.apply(&reused).committed_now());
        }
        assert!(twin.state().wills.contains_key(&newer));
        let fresh = message(&twin, 11, newer, (11, 11), &[], None);
        assert!(twin.apply(&fresh).committed_now());
    });
}

#[test]
fn a_restart_publishes_the_will_and_a_normal_end_drops_it() {
    each_case(|case| {
        let mut twin = Twin::new(case, fixture_limits());
        let (guard, will) = open_with_will(&mut twin, 10, SHORT, false);
        let mut twin = twin.reopen();
        twin.model.epoch = twin.open_epoch();
        let (epoch, b, c) = (twin.model.epoch, twin.model.b, twin.model.c);
        let pending = twin.state();
        assert!(!pending.sessions.contains_key(&guard.session));
        assert_eq!(pending.wills[&will].state, WillState::Due(0));
        let publish = message(&twin, 1, will, (1, 1), &[b, c], None);
        assert!(twin.apply(&publish).committed_now());
        let never = SessionExpiry::Never;
        let (guard, _) = open_with_will(&mut twin, 2, never, false);
        let end = end_will(operation_id(epoch, 3), guard, never, false);
        assert!(twin.apply(&end).committed_now());
        assert!(twin.reopen().state().wills.is_empty());
    });
}

/// Large openings fill the room of their receipts: the next one has no
/// answer, and its fence is still written.
#[test]
fn a_fence_is_written_when_the_receipts_of_large_openings_are_full() {
    let limits = Limits {
        budget: Budget::of(64 << 20),
        max_payload_bytes: 32_768,
        receipt_slots: ReceiptLimit::of(8_192),
        max_sessions: 128,
        ..fixture_limits()
    };
    full_receipts(MemoryStore::create(INCARNATION, limits));
    for contents in [Contents::InMemory, Contents::OnFile] {
        let files = Files::new(Case {
            contents,
            checkpointed: false,
        });
        full_receipts(files.create(INCARNATION, limits));
    }
}

fn full_receipts(mut store: impl DurableStore) {
    let epoch = open(&mut store);
    let payload = SharedBytes::copy_from(&[b'x'; 32_768], 32_768).expect("fits");
    let mut held = 0;
    let mut accepted = 0;
    let blocked = loop {
        let sequence = 2 * accepted + 1;
        let operation = operation_id(epoch, sequence);
        let client = format!("pressure-{accepted}");
        let open = opening(operation, &client, SHORT, &payload, false);
        let mut canonical = Vec::new();
        let recipe = open.recipe.get();
        recipe
            .encode_canonical(&mut canonical)
            .expect("well formed");
        held += canonical.len() as u64;
        let reply = store.apply(&open);
        if held > OpenReceipts::MAX_BYTES {
            let unknown = StoreReply::Outcome(StoreOutcome::PendingOrUnknown);
            assert_eq!((reply.reply(), reply.wrote()), (unknown, false));
            break operation;
        }
        let guard = opened(reply.reply(), epoch, sequence);
        let end = end_will(operation_id(epoch, sequence + 1), guard, SHORT, false);
        assert!(store.apply(&end).committed_now());
        accepted += 1;
    };
    assert!((500..512).contains(&accepted), "{accepted}");
    assert!(matches!(
        store.resolve_and_fence(blocked).outcome,
        StoreOutcome::RejectedCertain(_)
    ));
    let state = store.snapshot().expect("healthy");
    assert!(state.wills.is_empty() && state.sessions.is_empty());
    assert_eq!(state.accounts.payload_bytes, PayloadBytes::ZERO);
    assert_eq!(state.accounts.references, References::ZERO);
}
