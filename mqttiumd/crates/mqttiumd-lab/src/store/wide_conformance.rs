//! The publications to more targets than a recipe lists one by one, compared
//! with those of the reference store.
use super::account_conformance::end_will;
use super::conformance::{
    TOPIC, World, accounts_match_what_is_held, create_session, operation_id, publication_id, wide,
    wide_from, wide_to,
};
use super::durable::*;
use super::ownership_conformance::{open_command, opened};
use super::retained_conformance::expiry::{at, claim, clock, expiring, lifetime};
use super::retained_conformance::{admitted, commit, frozen};
use mqttiumd_contract::capacity::{References, Resource};
use mqttiumd_contract::command::{Command, LAST_KIND, Recipe};
use mqttiumd_contract::ids::{DeliveryId, Revision, SessionId};
use mqttiumd_contract::message_expiry::ExpiringAdmission;
use mqttiumd_contract::outcome::{
    CommitFacts, RejectReason, StoreOutcome, StoreReply, StoreViolation,
};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::session::SessionExpiry;
use mqttiumd_contract::wide::{MIN_WIDE_TARGETS, Wide, WideTarget, WideTargets};
use mqttiumd_contract::wide_receipt::WideReceipt;
use mqttiumd_contract::will::WillSpec;

/// Opens a store that holds a given state.
type Open<'a, S> = &'a dyn Fn(&DurableState) -> S;

/// The operation of every command, after which comes that of the Will.
pub const SEQUENCE: u64 = 1;

/// As many sessions as targets, one of which left the Will that is published,
/// and a clock for the messages that expire.
pub fn world() -> World<MemoryStore> {
    let recipients = 4 * MIN_WIDE_TARGETS as u64;
    let limits = Limits {
        budget: Budget::of(4 * recipients * RECIPIENT_BYTES),
        references: Shares::of(recipients),
        max_sessions: MIN_WIDE_TARGETS,
        max_targets_per_admission: MIN_WIDE_TARGETS,
        max_payload_bytes: 8_192,
        ..super::conformance::fixture_limits()
    };
    let mut w = World::with_limits(&MemoryStore::create, limits);
    clock(&mut w.store, at(0));
    let will = WillSpec {
        retain: false,
        qos: Qos::AtLeastOnce,
        topic: SharedBytes::copy_from(TOPIC, 256).expect("fits"),
        payload: SharedBytes::copy_from(b"wide", 4).expect("fits"),
        properties: Default::default(),
    };
    let open = open_command(w.epoch, SEQUENCE + 1, b"will", None, None, true, Some(will));
    let guard = opened(w.store.apply(&open).reply(), w.epoch, SEQUENCE + 1);
    let end = operation_id(w.epoch, SEQUENCE + 2);
    let end = end_will(end, guard, SessionExpiry::Never, true);
    assert!(w.store.apply(&end).committed_now());
    for number in guard.session.get()..MIN_WIDE_TARGETS as u64 {
        create_session(&mut w.store, &number.to_be_bytes());
    }
    w
}

fn snapshot<S: DurableStore>(store: &S) -> DurableState {
    store.snapshot().expect("healthy durable snapshot")
}

/// Every kind, in every wrapper, does what the reference does, and so does a
/// message with two copies for each session; asked for again it answers the same
/// and changes nothing, also once the store was closed; with other targets it is
/// not the same command.
pub fn a_wide_publication_goes_to_every_target<S: DurableStore>(open: Open<'_, S>) {
    let w = world();
    let before = snapshot(&w.store);
    let others = wide_from(&w, SEQUENCE, SessionId::new(2));
    let twice = (1..).flat_map(|session| [session; 2]);
    let twice = wide_to(&w, SEQUENCE, twice).swap_remove(0);
    let commands = wide(&w, SEQUENCE);
    let commands = commands.iter().zip(&others);
    for (command, other) in commands.chain([(&twice, &others[0])]) {
        let mut reference = MemoryStore::reopen(before.clone());
        let expected = reference.apply(command);
        assert!(expected.committed_now(), "{expected:?}");
        let after = snapshot(&reference);
        reaches_everyone(&after, command);

        let mut store = open(&before);
        assert_eq!(store.apply(command), expected);
        for reopened in [false, true] {
            if reopened {
                store = open(&snapshot(&store));
            }
            let again = store.apply(command);
            assert_eq!(again.reply(), expected.reply());
            assert!(!again.wrote());
            assert_eq!(
                store.apply(other).reply(),
                StoreReply::Violation(StoreViolation::RecipeMismatch)
            );
            assert_eq!(snapshot(&store), after);
        }
    }
}

/// Each session has its copy, in the order of the targets, and the receipt
/// does not hold them.
fn reaches_everyone(state: &DurableState, command: &Command) {
    let wide = command.recipe.get().wide().expect("a wide publication");
    let copies: Vec<_> = state
        .obligations
        .iter()
        .filter(|(delivery, _)| delivery.publication == wide.publication())
        .map(|(delivery, copy)| (delivery.index, copy))
        .collect();
    let targets = &wide.message().targets;
    assert_eq!(copies.len(), targets.len());
    for ((index, copy), (place, target)) in copies.iter().zip((0..).zip(targets.iter())) {
        assert_eq!(*index, place);
        assert_eq!(
            (copy.target, copy.qos, copy.retain),
            (target.session, target.effective_qos, target.retain)
        );
        assert_eq!(copy.order_rev.get(), state.revision);
    }
    let asked = command.recipe.get().identifiers();
    let of_place = |place| asked.and_then(|ids| ids.of(place));
    for (index, _) in copies {
        let copy = DeliveryId {
            publication: wide.publication(),
            index,
        };
        assert_eq!(state.identifiers.get(&copy), of_place(index).as_ref());
    }
    accounts_match_what_is_held(state).expect("every copy is charged");
    let receipt = &state.operations[&command.recipe.operation()].recipe;
    assert!(WideReceipt::begins(receipt));
    assert!(receipt.len() < targets.as_bytes().len());
}

/// A target the store does not have, one target more than it admits or than
/// it has room for: nobody receives anything, and the refusal is remembered.
/// For want of room, a message at QoS 0 is not refused (the next test).
pub fn a_refused_wide_publication_reaches_nobody<S: DurableStore>(open: Open<'_, S>) {
    let w = world();
    let state = snapshot(&w.store);
    let refused = |state: &DurableState, command: &Command, reason| {
        let mut reference = MemoryStore::reopen(state.clone());
        let expected = reference.apply(command);
        assert_eq!(
            expected.reply(),
            StoreReply::Outcome(StoreOutcome::RejectedCertain(reason))
        );
        let mut store = open(state);
        assert_eq!(store.apply(command), expected);
        assert_eq!(store.apply(command).reply(), expected.reply());
        let after = snapshot(&store);
        assert_eq!(after, snapshot(&reference));
        assert_eq!(after.obligations, state.obligations);
        assert_eq!(after.identifiers, state.identifiers);
        assert_eq!(after.publications, state.publications);
        assert_eq!(after.wills, state.wills);
    };
    let mut narrow = state.clone();
    narrow.limits.max_targets_per_admission -= 1;
    let mut full = state.clone();
    full.limits.references = Shares::of(MIN_WIDE_TARGETS as u64 - 1);
    let commands = wide(&w, SEQUENCE);
    let others = wide_from(&w, SEQUENCE, SessionId::new(2));
    for (command, other) in commands.iter().zip(&others) {
        refused(&state, other, RejectReason::PreconditionFailed);
        refused(&narrow, command, RejectReason::PreconditionFailed);
        if !is_qos0(command) {
            let no_room = RejectReason::CapacityExceeded(Resource::References);
            refused(&full, command, no_room);
        }
    }
}

fn is_qos0(command: &Command) -> bool {
    matches!(command.recipe.get().wide(), Some(Wide::RetainedQos0(_)))
}

/// A retained message at QoS 0 that the store has no room for loses its
/// copies, then its value, and the value before it is never left. The answer
/// stays the same, also once the store was closed.
pub fn a_wide_qos0_message_loses_its_copies_then_its_value<S: DurableStore>(open: Open<'_, S>) {
    let mut w = world();
    let retained = |w: &World<_>, sequence, topic, payload: &[u8]| {
        admitted(w, sequence, topic, payload, Qos::AtMostOnce, &[])
    };
    // The Will takes less than the eighth of twice the second one.
    for (sequence, topic, payload) in [(3, TOPIC, &b"old"[..]), (4, b"other", &[b'x'; 8_192])] {
        let value = retained(&w, SEQUENCE + sequence, topic, payload);
        assert!(w.store.apply(&value).committed_now());
    }
    let mut few_recipients = snapshot(&w.store);
    let mut few_bytes = few_recipients.clone();
    few_recipients.limits.references = Shares::of(MIN_WIDE_TARGETS as u64 - 1);
    // Half of them are for the retained messages: they are all taken.
    let taken = few_bytes.accounts.retained_share(&few_bytes.limits.budget);
    few_bytes.limits.budget = Budget::of(2 * taken);
    let clear = retained(&w, SEQUENCE + 5, TOPIC, b"");
    let commands = wide(&w, SEQUENCE);
    for command in commands.iter().filter(|command| is_qos0(command)) {
        let publication = command.recipe.get().wide().expect("wide").publication();
        for (before, value) in [(&few_recipients, true), (&few_bytes, false)] {
            let facts = CommitFacts::RetainedQos0Short { publication, value };
            let expected = Applied::committed(facts);
            let mut reference = MemoryStore::reopen(before.clone());
            assert_eq!(reference.apply(command), expected);
            let after = snapshot(&reference);
            accounts_match_what_is_held(&after).expect("the value is charged");
            assert_eq!(after.obligations, before.obligations);
            assert_eq!(after.identifiers, before.identifiers);
            let kept = after.retained.get(TOPIC).map(|value| value.publication);
            assert_eq!(kept, value.then_some(publication));

            let mut store = open(before);
            assert_eq!(store.apply(command), expected);
            assert_eq!(snapshot(&store), after);
            store = open(&after);
            let again = store.apply(command);
            assert_eq!((again.reply(), again.wrote()), (expected.reply(), false));
            // Its receipt is read, and believed.
            assert!(store.apply(&clear).committed_now());
        }
    }
}

/// More copies than two pages of a sweep visit.
const MANY: usize = 2 * MESSAGE_EXPIRY_SWEEP_DELIVERIES + 100;

/// A world that holds a message to [`MANY`] sessions, which expires after two
/// seconds, and one to two sessions, which expires after one. Both are
/// retained. Of the first, the copies 0 and 3 are claimed, and so is the
/// first copy of its second page.
pub fn world_with_a_wide_message_that_expires() -> World<MemoryStore> {
    let mut w = world();
    let mut state = snapshot(&w.store);
    let limits = &mut state.limits;
    limits.budget = Budget::of(4 * MANY as u64 * RECIPIENT_BYTES);
    limits.references = Shares::of(4 * MANY as u64);
    limits.receipt_slots = ReceiptLimit::of(1 << 12);
    limits.max_sessions = MANY;
    limits.max_targets_per_admission = MANY;
    let session = state.sessions[&w.b].clone();
    for number in state.next_session.get()..=MANY as u64 {
        let client_id = number.to_be_bytes().to_vec();
        let session = SessionRecord {
            client_id,
            ..session.clone()
        };
        state.sessions.insert(SessionId::new(number), session);
    }
    state.next_session = SessionId::new(MANY as u64 + 1);
    w.store = MemoryStore::reopen(state);

    let is_wide = |command: &Command| {
        matches!(command.recipe.get(), Recipe::ExpiringPublication(message)
            if matches!(message.admission, ExpiringAdmission::WideQos12(_)))
    };
    let command = wide(&w, SEQUENCE).into_iter().find(is_wide);
    let Command {
        recipe,
        payload,
        digest: _,
    } = command.expect("a wide message that expires");
    let bytes = recipe.to_canonical_bytes();
    let recipe = Recipe::decode_up_to(LAST_KIND, &bytes, MIN_WIDE_TARGETS, 256);
    let Ok(Recipe::ExpiringPublication(mut message)) = recipe else {
        unreachable!("a message that expires")
    };
    message.expiry = lifetime(2);
    let ExpiringAdmission::WideQos12(admit) = &mut message.admission else {
        unreachable!("a wide message")
    };
    let everyone = (1..=MANY as u64).map(|session| WideTarget {
        session: SessionId::new(session),
        session_revision: Revision::new(1),
        effective_qos: Qos::AtLeastOnce,
        retain: false,
    });
    admit.message.targets = WideTargets::pack(everyone).expect("in order");
    admit.message.costs.references = References::new(MANY as u64 + 1);
    let message = Command {
        payload,
        ..frozen(Recipe::ExpiringPublication(message), None)
    };
    commit(&mut w.store, &message);
    let (seq, two) = (SEQUENCE + 3, [w.b, w.c]);
    let small = admitted(&w, seq, b"small", b"small", Qos::AtLeastOnce, &two);
    commit(&mut w.store, &expiring(small, lifetime(1)));

    let page = MESSAGE_EXPIRY_SWEEP_DELIVERIES as u32;
    for (sequence, index) in (SEQUENCE + 4..).step_by(2).zip([0, 3, page]) {
        let copy = copy_of(&w, SEQUENCE, index);
        let target = SessionId::new(u64::from(index) + 1);
        claim(&mut w, sequence, copy, target, 1);
    }
    w
}

/// The copy `index` of the publication of the operation `sequence`.
fn copy_of<S>(w: &World<S>, sequence: u64, index: u32) -> DeliveryId {
    DeliveryId {
        publication: publication_id(w.epoch, sequence),
        index,
    }
}

/// A page visits a bounded number of copies, and the next one goes on from
/// there. The retained value of the message goes with its last copies.
pub fn a_wide_message_expires_in_slices<S: DurableStore>(open: Open<'_, S>) {
    let w = world_with_a_wide_message_that_expires();
    let state = snapshot(&w.store);
    let within = |sequence, index| ExpiryCursor::WithinPublication(copy_of(&w, sequence, index));
    // The page after `after` is that of the reference, and so is its effect.
    let page = |state: &DurableState, now, after| {
        let mut reference = MemoryStore::reopen(state.clone());
        let expected = reference.expire_messages(now, after, 4).expect("a page");
        let after_it = snapshot(&reference);
        accounts_match_what_is_held(&after_it).expect("what has left is given back");
        let mut store = open(state);
        let swept = store.expire_messages(now, after, 4);
        assert_eq!(swept.as_ref(), Ok(&expected));
        assert_eq!(snapshot(&store), after_it);
        assert_eq!(expected.more, expected.next.is_some());
        let removed = expected.removed.len();
        let counted = (removed, expected.retained_removed);
        (after_it, counted, expected.next)
    };
    let most = MESSAGE_EXPIRY_SWEEP_DELIVERIES;

    // One that has not expired is passed over, however many copies it has.
    let (left, counted, next) = page(&state, at(1), None);
    assert_eq!((counted, next), ((2, 1), None));
    assert_eq!(left.obligations.len(), MANY);

    let (left, counted, next) = page(&state, at(2), None);
    let stop = within(SEQUENCE, most as u32 - 1);
    assert_eq!((counted, next), ((most - 2, 0), Some(stop)));
    let (left, counted, next) = page(&left, at(2), next);
    let stop = within(SEQUENCE, 2 * most as u32 - 1);
    assert_eq!((counted, next), ((most - 1, 0), Some(stop)));
    assert_eq!(left.retained.len(), 2);
    let (left, counted, next) = page(&left, at(2), next);
    assert_eq!((counted, next), ((102, 2), None));
    let claimed = [0, 3, most as u32].map(|index| copy_of(&w, SEQUENCE, index));
    assert!(left.obligations.keys().eq(&claimed));
    assert_eq!((left.publications.len(), left.retained.len()), (1, 0));

    // What stood where a page stopped may have left since: the last copies of
    // the message, or the message.
    let (left, counted, next) = page(&state, at(2), Some(within(SEQUENCE, u32::MAX)));
    assert_eq!((counted, next), ((2, 2), None));
    assert_eq!(left.obligations.len(), MANY);
    let (_, counted, next) = page(&state, at(2), Some(within(SEQUENCE + 1, 7)));
    assert_eq!((counted, next), ((2, 1), None));
}

/// A receipt that does not say what its operation did is damage.
pub fn a_damaged_receipt_of_a_wide_publication_is_seen<S: DurableStore>(open: Open<'_, S>) {
    let mut w = world();
    let command = &wide(&w, SEQUENCE)[0];
    assert!(w.store.apply(command).committed_now());
    let state = snapshot(&w.store);
    let next = w.admission(SEQUENCE + 3, 8, b"payload", &[w.b]);
    assert!(open(&state).apply(&next).committed_now());

    let operation = command.recipe.operation();
    let wide = command.recipe.get().wide().expect("a wide publication");
    let publication = wide.publication();
    let damaged = |damage: &dyn Fn(&mut OperationRecord)| {
        let mut state = state.clone();
        damage(state.operations.get_mut(&operation).expect("a receipt"));
        assert_eq!(
            open(&state).apply(&next),
            Applied::unknown(UnknownCause::Read(ReadError::InvalidData))
        );
    };
    damaged(&|record| {
        record.recipe.pop();
    });
    // Another publication than the one that was admitted.
    damaged(&|record| {
        let publication = publication.to_be_bytes();
        let recipe = &mut record.recipe;
        let place = recipe
            .windows(publication.len())
            .position(|bytes| bytes == publication)
            .expect("the receipt names its publication");
        recipe[place + publication.len() - 1] ^= 1;
    });
    // The facts of another kind.
    damaged(&|record| {
        record.decision = Decision::Committed(CommitFacts::RetainedQos0Stored { publication });
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference(state: &DurableState) -> MemoryStore {
        MemoryStore::reopen(state.clone())
    }

    #[test]
    fn the_reference_admits_wide_publications() {
        a_wide_publication_goes_to_every_target(&reference);
        a_refused_wide_publication_reaches_nobody(&reference);
        a_wide_qos0_message_loses_its_copies_then_its_value(&reference);
        a_damaged_receipt_of_a_wide_publication_is_seen(&reference);
        a_wide_message_expires_in_slices(&reference);
    }
}
