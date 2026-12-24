//! The Wills without a last answer (record 0071). One whose outcome is
//! unknown has no other command until its receipt is known. It holds its
//! topic, if it is retained, and its client: the other Wills go on.

use super::super::*;
use super::capacity_wake::{CONN, admission, applied, bytes, will, world};
use super::{MAX_UNANSWERED, WillDeferredReason};
use crate::contract::ids::LogicalTime;
use crate::contract::pubsub::{FilterList, SubscriptionFilter, SubscriptionOptions};
use crate::contract::will::WillIntent;
use alloc::vec::Vec;

type Effects = Vec<(EffectId, Effect)>;

const PUMP: &[u8] = b"atelier/pump";
const VALVE: &[u8] = b"atelier/valve";
const FENCED: StoreOutcome = StoreOutcome::RejectedCertain(RejectReason::Fenced);

/// The Will `sequence` of a client of its own, retained on `topic`.
fn of(sequence: u64, client: &[u8], topic: &[u8]) -> WillIntent {
    let mut value = will(sequence);
    value.client_id = bytes(client);
    value.spec.topic = bytes(topic);
    value
}

/// Three clients that died together, each with a topic of its own.
fn three() -> Vec<WillIntent> {
    alloc::vec![
        of(9, b"pump", PUMP),
        of(10, b"valve", VALVE),
        of(11, b"lamp", b"atelier/lamp"),
    ]
}

/// The owner reads the next Will among `stored`, which the store has: what
/// it asks of the store for it.
fn read_on(owner: &mut Owner, stored: &[WillIntent]) -> Effects {
    let load = applied(owner, Input::DiscoverWills);
    let [(effect, Effect::LoadWills { after, limit: 1 })] = load.as_slice() else {
        panic!("no read of the inventory: {load:?}");
    };
    let mut due = (stored.iter()).filter(|item| after.is_none_or(|after| item.id > after));
    let item = due.next().cloned();
    let more = due.next().is_some();
    applied(
        owner,
        Input::WillPage {
            effect: *effect,
            next: item.as_ref().filter(|_| more).map(|item| item.id),
            items: BoundedVec::from_slice(item.as_slice(), 1).expect("one"),
        },
    )
}

/// A Will with the store.
struct Sent {
    effect: EffectId,
    operation: OperationId,
    facts: CommitFacts,
    /// When its receipt is asked for.
    deadline: DeadlineToken,
}

impl Sent {
    /// The next Will of `stored` goes.
    fn next(owner: &mut Owner, stored: &[WillIntent]) -> Self {
        let effects = read_on(owner, stored);
        let (effect, operation, facts) = admission(&effects);
        Self {
            effect,
            operation,
            facts,
            deadline: delay(&effects[1..]),
        }
    }

    fn answered(&self, owner: &mut Owner, outcome: StoreOutcome) -> Effects {
        answered(owner, self.effect, self.operation, outcome)
    }

    fn stored(&self, owner: &mut Owner) {
        self.answered(owner, StoreOutcome::Committed(self.facts));
    }

    fn unknown(self, owner: &mut Owner) -> Self {
        assert!(
            self.answered(owner, StoreOutcome::PendingOrUnknown)
                .is_empty()
        );
        self
    }

    /// Its delay is over: its receipt is asked for, and says `outcome`.
    fn receipt(&self, owner: &mut Owner, outcome: StoreOutcome) -> Effects {
        let effects = ends(owner, self.deadline);
        let Some((question, Effect::ResolveAndFence { operation })) = effects.first() else {
            panic!("no question: {effects:?}");
        };
        assert_eq!(*operation, self.operation, "the receipt of another Will");
        answered(owner, *question, self.operation, outcome)
    }
}

fn answered(
    owner: &mut Owner,
    effect: EffectId,
    operation: OperationId,
    outcome: StoreOutcome,
) -> Effects {
    let reply = StoreReply::Outcome(outcome);
    applied(
        owner,
        Input::StoreResult {
            effect,
            operation,
            reply,
        },
    )
}

/// The delay that `effects` start, alone.
fn delay(effects: &[(EffectId, Effect)]) -> DeadlineToken {
    let [(_, Effect::ArmDeadline { token, .. })] = effects else {
        panic!("no delay: {effects:?}");
    };
    *token
}

fn ends(owner: &mut Owner, token: DeadlineToken) -> Effects {
    let now = LogicalTime::new(100);
    applied(owner, Input::Deadline { token, now })
}

/// The messages that the connections get from `effects` and what follows them.
fn given(owner: &mut Owner, effects: &Effects) -> usize {
    (effects.iter())
        .map(|(_, effect)| match effect {
            Effect::EmitFrame { .. } | Effect::EmitQos0 { .. } => 1,
            Effect::Continue { continuation } => {
                let next = Input::Continue {
                    continuation: *continuation,
                    budget: WorkUnits::new(65536),
                };
                let effects = applied(owner, next);
                given(owner, &effects)
            }
            _ => 0,
        })
        .sum()
}

/// The next Will is read once the last one has a first answer, be its outcome
/// unknown.
#[test]
fn the_next_page_waits_for_the_first_answers_only() {
    let stored = three();
    let mut owner = world();
    let first = Sent::next(&mut owner, &stored);
    assert!(!owner.will_discovery_startable());
    assert!(applied(&mut owner, Input::DiscoverWills).is_empty());
    first.unknown(&mut owner);
    assert!(owner.will_discovery_startable());
    Sent::next(&mut owner, &stored);
}

/// The outcome of the first of three Wills stays unknown: the two others go,
/// and their clients are free.
#[test]
fn the_others_go_beside_a_will_of_unknown_outcome() {
    let stored = three();
    let mut owner = world();
    let first = Sent::next(&mut owner, &stored).unknown(&mut owner);
    for other in &stored[1..] {
        let sent = Sent::next(&mut owner, &stored);
        assert!(owner.holds_will_of(&other.client_id));
        sent.stored(&mut owner);
        assert!(!owner.holds_will_of(&other.client_id));
    }
    assert!(!owner.will_discovery_owed(), "an idle inventory is read");
    assert!(owner.holds_will_of(&bytes(b"pump")));
    first.receipt(&mut owner, StoreOutcome::Committed(first.facts));
    assert!(!owner.holds_will_of(&bytes(b"pump")));
}

/// The client of a Will is free at its last answer, whatever this says and
/// whether it comes first or by the receipt; not while the outcome is unknown.
#[test]
fn every_last_answer_of_a_will_frees_its_client() {
    let stored = &three()[..1];
    let pump = bytes(b"pump");
    for refusal in [
        None,
        Some(RejectReason::Fenced),
        Some(RejectReason::PreconditionFailed),
        Some(RejectReason::CapacityExceeded(Resource::PayloadBytes)),
        Some(RejectReason::CapacityExceeded(Resource::ReceiptSlots)),
    ] {
        for late in [false, true] {
            let mut owner = world();
            let sent = Sent::next(&mut owner, stored);
            let outcome = refusal.map_or(
                StoreOutcome::Committed(sent.facts),
                StoreOutcome::RejectedCertain,
            );
            if late {
                let sent = sent.unknown(&mut owner);
                assert!(owner.holds_will_of(&pump));
                assert_eq!(owner.take_freed_client(), None, "{outcome:?}");
                sent.receipt(&mut owner, outcome);
            } else {
                sent.answered(&mut owner, outcome);
            }
            assert!(!owner.holds_will_of(&pump));
            let freed = owner.take_freed_client();
            assert_eq!(freed.as_ref(), Some(&pump), "{outcome:?}, late {late}");
            assert_eq!(owner.take_freed_client(), None);
        }
    }
}

/// While the outcome of a Will is unknown, its row may still be there: a pass
/// that finds it goes on after it.
#[test]
fn a_will_whose_row_is_still_there_has_one_command() {
    let mut stored = three();
    stored.truncate(2);
    // Not held by the rule of its topic.
    stored[0].spec.retain = false;
    let stored = &stored[..];
    let mut owner = world();
    Sent::next(&mut owner, stored).unknown(&mut owner);
    let second = Sent::next(&mut owner, stored);
    // Its delay starts another pass, from the first one.
    let again = delay(&second.answered(&mut owner, FENCED));
    ends(&mut owner, again);
    let effects = read_on(&mut owner, stored);
    assert!(effects.is_empty(), "it has another command: {effects:?}");
    assert_ne!(
        Sent::next(&mut owner, stored).operation,
        second.operation,
        "the pass ended there"
    );
}

/// The outcomes of two Wills are unknown together. Each has its own receipt,
/// whichever comes first: one that was stored is over, one that the store
/// fenced is read again after a delay.
#[test]
fn a_will_of_unknown_outcome_is_not_lost() {
    let stored = &three()[..2];
    let mut owner = world();
    let first = Sent::next(&mut owner, stored).unknown(&mut owner);
    let second = Sent::next(&mut owner, stored).unknown(&mut owner);
    assert!(
        second
            .receipt(&mut owner, StoreOutcome::Committed(second.facts))
            .is_empty()
    );
    assert!(owner.will_operation_is_live(first.operation));
    let again = delay(&first.receipt(&mut owner, FENCED));
    assert!(!owner.will_discovery_owed(), "it is read before its delay");
    ends(&mut owner, again);
    let last = Sent::next(&mut owner, &stored[..1]);
    last.stored(&mut owner);
    assert!(!owner.will_discovery_owed());
    assert!(!owner.wills.has_flight());
}

/// Two retained Wills of a topic, and the outcome of the first is unknown: it
/// may be given after its receipt. The second waits for that, and for nothing
/// else; a Will of another topic goes meanwhile.
#[test]
fn a_will_put_off_for_its_topic_is_read_once_it_is_free() {
    for outcome in [None, Some(FENCED)] {
        let mut stored = three();
        stored[1].spec.topic = bytes(PUMP);
        let mut owner = world();
        let first = Sent::next(&mut owner, &stored).unknown(&mut owner);
        let effects = read_on(&mut owner, &stored);
        assert!(effects.is_empty(), "it goes behind the first: {effects:?}");
        assert_eq!(
            owner.will_status().deferred,
            Some((stored[1].id, WillDeferredReason::Topic))
        );
        Sent::next(&mut owner, &stored).stored(&mut owner);
        assert!(!owner.will_discovery_owed(), "it is read for nothing");
        first.receipt(
            &mut owner,
            outcome.unwrap_or(StoreOutcome::Committed(first.facts)),
        );
        assert!(owner.will_discovery_owed(), "the Will put off is forgotten");
        if outcome.is_none() {
            stored.remove(0);
        }
        Sent::next(&mut owner, &stored).stored(&mut owner);
    }
}

/// A Will that is not retained waits for no other of its topic: it leaves no
/// value there.
#[test]
fn a_will_that_is_not_retained_waits_for_no_other_of_its_topic() {
    let mut stored = three();
    stored[1].spec.topic = bytes(PUMP);
    stored[1].spec.retain = false;
    let mut owner = world();
    Sent::next(&mut owner, &stored).unknown(&mut owner);
    Sent::next(&mut owner, &stored);
}

/// The Wills of unknown outcome take all the places that there are: no other
/// is read until one leaves.
#[test]
fn no_will_is_read_while_the_table_is_full() {
    let count = MAX_UNANSWERED as u64;
    let stored: Vec<_> = (0..=count)
        .map(|n| {
            let mut value = of(9 + n, alloc::format!("client-{n}").as_bytes(), PUMP);
            value.spec.retain = false;
            value
        })
        .collect();
    let mut owner = world();
    let first = Sent::next(&mut owner, &stored).unknown(&mut owner);
    for _ in 1..count {
        assert!(owner.will_discovery_startable());
        Sent::next(&mut owner, &stored).unknown(&mut owner);
    }
    assert!(owner.will_discovery_owed());
    assert!(!owner.will_discovery_startable());
    first.receipt(&mut owner, StoreOutcome::Committed(first.facts));
    Sent::next(&mut owner, &stored);
}

/// A connected receiver gets a Will at QoS 0 by its connection, once the Will
/// is stored: not when it is sent, nor when the store refuses it.
#[test]
fn a_will_that_is_not_stored_is_given_once() {
    let mut owner = world();
    let asked = applied(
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
    super::capacity_wake::commit(&mut owner, &asked, |_| CommitFacts::SubscriptionsChanged {
        session: SessionId::new(1),
        route_revision: Revision::new(2),
        replayed: 0,
        replayed_qos0: 0,
        cutoff_rev: None,
    });
    let mut value = of(9, b"pump", PUMP);
    value.spec.qos = Qos::AtMostOnce;
    let stored = [value];
    let effects = read_on(&mut owner, &stored);
    assert_eq!(given(&mut owner, &effects), 0, "{effects:?}");
    let (effect, operation, _) = admission(&effects);
    let effects = answered(&mut owner, effect, operation, FENCED);
    assert_eq!(given(&mut owner, &effects), 0, "{effects:?}");
    ends(&mut owner, delay(&effects));
    let effects = read_on(&mut owner, &stored);
    let (effect, operation, facts) = admission(&effects);
    let effects = answered(
        &mut owner,
        effect,
        operation,
        StoreOutcome::Committed(facts),
    );
    assert_eq!(given(&mut owner, &effects), 1, "{effects:?}");
}
