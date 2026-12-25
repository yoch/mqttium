//! The Wills without a last answer (record 0071). One whose outcome is
//! unknown has no other command until its receipt is known. It holds its
//! client, and on its topic only the copies at QoS 0: the other Wills go on.

use super::super::*;
use super::capacity_wake::{CONN, admission, applied, bytes, will, world};
use super::{MAX_UNANSWERED, MAX_UNANSWERED_RECEIVERS, WillDeferredReason};
use crate::contract::ids::LogicalTime;
use crate::contract::pubsub::{FilterList, SubscriptionFilter, SubscriptionOptions};
use crate::contract::will::WillIntent;
use alloc::vec::Vec;

pub(super) type Effects = Vec<(EffectId, Effect)>;

pub(super) const PUMP: &[u8] = b"atelier/pump";
const VALVE: &[u8] = b"atelier/valve";
pub(super) const FENCED: StoreOutcome = StoreOutcome::RejectedCertain(RejectReason::Fenced);

/// The Will `sequence` of a client of its own, retained on `topic`.
pub(super) fn of(sequence: u64, client: &[u8], topic: &[u8]) -> WillIntent {
    let mut value = will(sequence);
    value.client_id = bytes(client);
    value.spec.topic = bytes(topic);
    value
}

/// Three clients that died together, each with a topic of its own.
pub(super) fn three() -> Vec<WillIntent> {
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
    let [(effect, Effect::LoadWills { after, .. })] = load.as_slice() else {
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
pub(super) struct Sent {
    effect: EffectId,
    operation: OperationId,
    pub(super) facts: CommitFacts,
    /// When its receipt is asked for.
    deadline: DeadlineToken,
}

impl Sent {
    /// The next Will of `stored` goes.
    pub(super) fn next(owner: &mut Owner, stored: &[WillIntent]) -> Self {
        Self::of(&read_on(owner, stored))
    }

    /// The Will that `effects` give to the store.
    pub(super) fn of(effects: &Effects) -> Self {
        let (effect, operation, facts) = admission(effects);
        Self {
            effect,
            operation,
            facts,
            deadline: delay(&effects[1..]),
        }
    }

    pub(super) fn will(&self) -> OperationId {
        let CommitFacts::WillPublished { will, .. } = self.facts else {
            panic!("not a Will: {:?}", self.facts);
        };
        will
    }

    pub(super) fn answered(&self, owner: &mut Owner, outcome: StoreOutcome) -> Effects {
        answered(owner, self.effect, self.operation, outcome)
    }

    pub(super) fn stored(&self, owner: &mut Owner) {
        self.answered(owner, StoreOutcome::Committed(self.facts));
    }

    pub(super) fn unknown(self, owner: &mut Owner) -> Self {
        assert!(
            self.answered(owner, StoreOutcome::PendingOrUnknown)
                .is_empty()
        );
        self
    }

    /// Its delay is over: its receipt is asked for, and says `outcome`.
    pub(super) fn receipt(&self, owner: &mut Owner, outcome: StoreOutcome) -> Effects {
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
pub(super) fn delay(effects: &[(EffectId, Effect)]) -> DeadlineToken {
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
pub(super) fn given(owner: &mut Owner, effects: &Effects) -> usize {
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

/// A deadline that passes is no answer: the command may still be on its way to
/// the store. The next Will waits, and the changes of the routes, until the
/// store says something of it, be it that it does not know.
#[test]
fn a_deadline_that_passes_is_no_answer() {
    for asked_again in [1, 2] {
        let stored = three();
        let mut owner = world();
        let first = Sent::next(&mut owner, &stored);
        let mut deadline = first.deadline;
        for _ in 0..asked_again {
            let effects = ends(&mut owner, deadline);
            assert!(matches!(effects[0].1, Effect::ResolveAndFence { .. }));
            deadline = delay(&effects[1..]);
            assert!(!owner.will_discovery_startable());
            assert!(owner.has_pending_route_admissions());
        }
        first.unknown(&mut owner);
        assert!(!owner.has_pending_route_admissions());
        Sent::next(&mut owner, &stored);
    }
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

/// Two retained Wills of a topic, and the outcome of the first is unknown: the
/// second goes all the same. If the first was not stored, it goes again, after
/// the second.
#[test]
fn a_retained_will_waits_for_no_other_of_its_topic() {
    let mut stored = three();
    stored[1].spec.topic = bytes(PUMP);
    let stored = &stored[..2];
    let mut owner = world();
    let first = Sent::next(&mut owner, stored).unknown(&mut owner);
    Sent::next(&mut owner, stored).stored(&mut owner);
    assert!(!owner.will_discovery_owed(), "it is read for nothing");
    let again = delay(&first.receipt(&mut owner, FENCED));
    ends(&mut owner, again);
    Sent::next(&mut owner, &stored[..1]).stored(&mut owner);
    assert!(!owner.will_discovery_owed());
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

/// The passes go on until a Will is sent, which they say, or until none is owed.
fn passes(owner: &mut Owner, stored: &[WillIntent]) -> Option<Effects> {
    while owner.will_discovery_startable() {
        let effects = read_on(owner, stored);
        if !effects.is_empty() {
            return Some(effects);
        }
    }
    None
}

/// The Wills of unknown outcome have as many receivers together as one message
/// may have, or as an ordinary one lists. One more to as many is passed over, one
/// to a few is not, and it goes after the next last answer. One alone goes
/// whatever its receivers.
#[test]
fn the_receivers_of_the_unanswered_wills_are_bounded_together() {
    let half = MAX_UNANSWERED_RECEIVERS / 2 - 1;
    for (receivers, most, together) in [(half, 512, 2), (2_000, 4_096, 2), (3_000, 3_000, 1)] {
        let mut owner = wide_commands::world(receivers);
        owner.limits.as_mut().expect("recovered").max_targets = most;
        let mut stored: Vec<_> = (0..=together)
            .map(|n| of(9 + n, alloc::format!("client-{n}").as_bytes(), b"a"))
            .collect();
        stored.push(of(100, b"client-to-one", b"b"));
        for value in &mut stored {
            value.spec.retain = false;
        }
        let mut sent: Vec<_> = (0..together)
            .map(|_| Sent::next(&mut owner, &stored).unknown(&mut owner))
            .collect();
        let mut last = &stored[together as usize + 1];
        let one_goes = passes(&mut owner, &stored);
        assert_eq!(one_goes.is_some(), together == 2, "{receivers}");
        if let Some(effects) = one_goes {
            let (effect, operation, facts) = admission(&effects);
            assert!(owner.holds_will_of(&bytes(b"client-to-one")));
            answered(
                &mut owner,
                effect,
                operation,
                StoreOutcome::Committed(facts),
            );
            assert!(passes(&mut owner, &stored[..=together as usize]).is_none());
            last = &stored[together as usize];
        }
        let reason = WillDeferredReason::Unanswered;
        assert_eq!(owner.will_status().deferred, Some((last.id, reason)));
        assert!(!owner.will_discovery_owed(), "it is read for nothing");
        let first = sent.remove(0);
        first.receipt(&mut owner, StoreOutcome::Committed(first.facts));
        assert!(owner.will_read_at_once());
        assert!(passes(&mut owner, &stored[1..]).is_some(), "{receivers}");
        assert!(owner.holds_will_of(&stored[together as usize].client_id));
    }
}

/// The world, where the connected client receives at QoS 0 what is sent to
/// [`PUMP`].
pub(super) fn receiver() -> Owner {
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
    owner
}

/// A connected receiver gets a Will at QoS 0 by its connection, once the Will
/// is stored: not when it is sent, nor when the store refuses it.
#[test]
fn a_will_that_is_not_stored_is_given_once() {
    let mut owner = receiver();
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
