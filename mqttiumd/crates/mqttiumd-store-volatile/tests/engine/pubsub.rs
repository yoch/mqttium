//! The routes of a client and its deliveries, claimed, finished or consumed,
//! across reopenings and a medium that fails.
use mqttiumd_contract::capacity::Resource;
use mqttiumd_contract::command::{ConsumeDelivery, DeliveryCause};
use mqttiumd_contract::effects::RecoveredFact;
use mqttiumd_contract::ids::{OperationSeq, PayloadSeq, PublicationSeq};
use mqttiumd_contract::outcome::{CommitFacts, Knowledge, StoreViolation};
use mqttiumd_contract::receipts::ReceiptOrigin;
use mqttiumd_lab::store::conformance::a_never_started_claim_is_ended_once_by_its_guarded_finish;

use super::*;

fn many_receipts() -> Limits {
    Limits {
        receipt_slots: ReceiptLimit::of(8192),
        ..fixture_limits()
    }
}

/// A finished delivery never comes back, a claimed one does with its claim,
/// and its end in the next run takes the last of the message with it.
#[test]
fn subscriptions_claims_and_the_last_copy_survive_a_reopening() {
    each_case(|case| {
        let mut twin = Twin::new(case, fixture_limits());
        let (old, b, c) = (twin.model.epoch, twin.model.b, twin.model.c);
        for command in [
            twin.model.admission(1, 7, b"payload", &[b, c]),
            twin.model.release(2, 7, 1),
            claim(old, 3, delivery(old, 1, 0), b, 7),
            claim(old, 4, delivery(old, 1, 1), c, 7),
            finish(old, 5, delivery(old, 1, 0), b, 7, 3),
            route(old, 6, b, twin.model.route_revision, false),
        ] {
            assert!(twin.apply(&command).committed_now());
        }
        let held = twin.state();
        assert_eq!((held.obligations.len(), held.outbound.len()), (1, 1));
        let mut twin = twin.reopen();
        assert!(work(&mut twin, b).is_empty(), "finished once and for all");
        let kept = delivery(old, 1, 1);
        let waiting = work(&mut twin, c);
        assert_eq!(waiting.len(), 1);
        assert_eq!(waiting[0].delivery, kept);
        let claimed = waiting[0].claim.expect("it was claimed");
        assert_eq!(claimed.operation, operation_id(old, 4));
        assert_eq!(claimed.packet_id.get(), 7);

        let epoch = twin.open_epoch();
        let fact = RecoveredFact::OutboundDelivery {
            expiry: None,
            delivery: kept,
            target: c,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            claim: Some(claimed),
            cause: DeliveryCause::LiveExact,
            order_rev: twin.state().obligations[&kept].order_rev,
        };
        assert!(recovered(&mut twin, 64).contains(&fact));

        // The claim is that of the run before.
        let last = finished_by(epoch, 7, kept, c, 7, operation_id(old, 4));
        assert!(twin.apply(&last).committed_now());
        let state = twin.state();
        assert!(state.outbound.is_empty() && state.obligations.is_empty());
        assert!(state.publications.is_empty() && state.payloads.is_empty());
        let mut twin = twin.reopen();
        assert!(!twin.apply(&last).committed_now());
        assert_eq!(twin.state(), state);
    });
}

fn work(twin: &mut Twin, target: SessionId) -> Vec<WorkItem> {
    let page = twin.each(|store| store.read_work(target, None, 8));
    page.expect("healthy").items.as_slice().to_vec()
}

/// What a run that starts reads, by pages of `limit` facts.
fn recovered(twin: &mut Twin, limit: usize) -> Vec<RecoveredFact> {
    let (mut cursor, mut facts) = (None, Vec::new());
    loop {
        let page = (twin.each(|store| store.recover(cursor, limit))).expect("healthy");
        facts.extend_from_slice(page.facts.as_slice());
        cursor = page.next;
        if cursor.is_none() {
            return facts;
        }
    }
}

/// While the medium fails, a new command of each kind has no certain answer
/// and changes nothing, and neither has a fence; then the same operation is
/// decided, once.
#[test]
fn a_command_without_an_answer_is_reconciled_under_its_identity() {
    each_case(|case| {
        let mut twin = Twin::new(case, fixture_limits());
        let (epoch, b) = (twin.model.epoch, twin.model.b);
        let routes = twin.model.route_revision;
        let mut message = qos1(&twin.model.admission(2, 7, b"payload", &[b]));
        message = altered(&message, |admit| {
            admit.route_revision = routes.checked_next().expect("a revision");
        });
        let first = delivery(epoch, 2, 0);
        for command in [
            route(epoch, 1, b, routes, true),
            message,
            claim(epoch, 3, first, b, 7),
            finish(epoch, 4, first, b, 7, 3),
        ] {
            let operation = operation(&command);
            let before = twin.state();
            twin.durability(Durability::Failing);
            assert_eq!(
                twin.apply(&command).reply(),
                StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
            );
            assert_eq!(established(&mut twin, operation), None);
            twin.resolve(operation);
            assert_eq!(twin.state(), before, "no fence was written either");
            twin.durability(Durability::Available);
            let answer = twin.apply(&command);
            assert!(answer.committed_now());
            let StoreReply::Outcome(outcome) = answer.reply() else {
                panic!("{answer:?}");
            };
            assert_eq!(established(&mut twin, operation), Some(outcome));
            let after = twin.state();
            assert!(!twin.apply(&command).committed_now());
            assert_eq!(twin.state(), after);
        }
        assert!(twin.state().payloads.is_empty());
    });
}

fn established(twin: &mut Twin, operation: OperationId) -> Option<StoreOutcome> {
    twin.each(|store| store.established(operation))
        .expect("healthy")
}

/// The work of a client has its deliveries at QoS 0 and at QoS 2, not
/// claimed.
#[test]
fn work_has_what_waits_at_qos_0_and_2() {
    each_case(|case| {
        for qos in [Qos::AtMostOnce, Qos::ExactlyOnce] {
            let mut twin = Twin::new(case, fixture_limits());
            let b = twin.model.b;
            let message = altered(&twin.model.admission(1, 7, b"payload", &[b]), |admit| {
                admit.targets.as_mut_slice()[0].effective_qos = qos;
            });
            assert!(twin.apply(&message).committed_now());
            let mut twin = twin.reopen();
            let waiting = work(&mut twin, b);
            assert_eq!(waiting.len(), 1);
            assert_eq!((waiting[0].qos, waiting[0].claim), (qos, None));
        }
    });
}

/// A delivery at QoS 0 is consumed without a claim. If the answer is lost,
/// the operation is found by its identity, also after a reopening, and the
/// receipt brings no delivery back.
#[test]
fn a_consumed_qos0_delivery_survives_lost_answers_and_a_reopening() {
    each_case(|case| {
        let mut twin = Twin::new(case, fixture_limits());
        let (epoch, b) = (twin.model.epoch, twin.model.b);
        let message = altered(&twin.model.admission(1, 7, b"payload", &[b]), |admit| {
            admit.targets.as_mut_slice()[0].effective_qos = Qos::AtMostOnce;
        });
        twin.apply(&message);
        twin.apply(&twin.model.release(2, 7, 1));
        let first = delivery(epoch, 1, 0);
        let consume = command(Recipe::ConsumeDelivery(ConsumeDelivery {
            operation: operation_id(epoch, 3),
            delivery: first,
            target: b,
            target_revision: Revision::new(1),
        }));
        let before = twin.state();
        assert!(before.outbound.is_empty());
        assert_eq!(before.accounts.exchange_slots, ExchangeSlots::ZERO);
        twin.durability(Durability::Failing);
        assert_eq!(
            twin.apply(&consume).reply(),
            StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
        );
        twin.resolve(operation(&consume));
        assert_eq!(twin.state(), before);
        twin.durability(Durability::Available);
        twin.apply(&consume);
        let facts = CommitFacts::DeliveryConsumed {
            delivery: first,
            target: b,
        };
        let outcome = StoreOutcome::Committed(facts);
        assert_eq!(twin.resolve(operation(&consume)).outcome, outcome);
        let after = twin.state();
        assert!(after.obligations.is_empty() && after.outbound.is_empty());
        assert!(after.publications.is_empty() && after.payloads.is_empty());

        let mut twin = twin.reopen();
        assert_eq!(established(&mut twin, operation(&consume)), Some(outcome));
        assert!(!twin.apply(&consume).committed_now());
        assert_eq!(twin.state(), after);
        assert!(work(&mut twin, b).is_empty());
        twin.open_epoch();
        let facts_read = recovered(&mut twin, 64);
        assert!(
            !(facts_read.iter()).any(|fact| matches!(fact, RecoveredFact::OutboundDelivery { .. }))
        );
        assert!(facts_read.iter().any(|fact| matches!(
            fact,
            RecoveredFact::Operation { knowledge: Knowledge::Committed(found), .. }
                if *found == facts
        )));
    });
}

#[test]
fn a_never_started_claim_is_ended_once_across_reopenings() {
    each_case(|case| {
        for qos in [Qos::AtLeastOnce, Qos::ExactlyOnce] {
            for timed in [false, true] {
                let files = Files::new(case);
                a_never_started_claim_is_ended_once_by_its_guarded_finish(
                    &|incarnation, limits| files.create(incarnation, limits),
                    &|store| files.reopen(store),
                    qos,
                    timed,
                );
            }
        }
    });
}

/// Without a place left for an exchange, a free delivery is refused for want
/// of room, and one that is claimed, or whose packet number is, for that.
#[test]
fn a_claim_without_room_is_refused_for_what_it_claims_first() {
    each_case(|case| {
        let limits = Limits {
            exchange_slots: ExchangeSlots::new(1),
            receipt_slots: ReceiptLimit::of(64),
            ..fixture_limits()
        };
        let mut twin = Twin::new(case, limits);
        let (epoch, b, c) = (twin.model.epoch, twin.model.b, twin.model.c);
        let first = delivery(epoch, 1, 0);
        for command in [
            qos1(&twin.model.admission(1, 1, b"p1", &[b, c])),
            qos1(&twin.model.admission(2, 2, b"p2", &[b])),
            claim(epoch, 3, first, b, 1),
        ] {
            assert!(twin.apply(&command).committed_now());
        }
        let full = RejectReason::CapacityExceeded(Resource::ExchangeSlots);
        for (command, reason) in [
            (claim(epoch, 4, delivery(epoch, 1, 1), c, 2), full),
            (
                claim(epoch, 5, first, b, 9),
                RejectReason::PreconditionFailed,
            ),
            (
                claim(epoch, 6, delivery(epoch, 2, 0), b, 1),
                RejectReason::PreconditionFailed,
            ),
        ] {
            let answer = twin.apply(&command);
            assert_eq!(answer.reply(), rejected(reason));
            assert!(answer.wrote());
        }
    });
}

/// A claim whose receipt was collected still holds its packet number in the
/// next run, whatever the pages of the recovery, until its own end is
/// written; an end that has no answer frees nothing.
#[test]
fn a_recovered_claim_holds_its_packet_number_until_its_end() {
    each_case(|case| {
        let mut twin = Twin::new(case, many_receipts());
        let (old, b) = (twin.model.epoch, twin.model.b);
        let empty = ReceiptClosure::empty(ReceiptOrigin::of(operation_id(old, 1)));
        twin.collect(empty);
        for sequence in 1..=2 {
            twin.apply(&qos1(&twin.model.admission(sequence, 1, b"numbered", &[b])));
        }
        let (first, second) = (delivery(old, 1, 0), delivery(old, 2, 0));
        twin.apply(&claim(old, 3, first, b, 1));
        twin.collect(ReceiptClosure {
            through: OperationSeq::new(3),
            publication_through: PublicationSeq::new(2),
            payload_through: PayloadSeq::new(2),
            ..empty
        });
        assert!(twin.state().operations.is_empty());

        let mut twin = twin.reopen();
        let epoch = twin.open_epoch();
        let held = operation_id(old, 3);
        let claims: Vec<_> = recovered(&mut twin, 1)
            .into_iter()
            .filter_map(|fact| match fact {
                RecoveredFact::OutboundDelivery {
                    delivery, claim, ..
                } => Some((delivery, claim.map(|at| (at.operation, at.packet_id.get())))),
                _ => None,
            })
            .collect();
        assert_eq!(claims.len(), 2);
        assert!(claims.contains(&(first, Some((held, 1)))) && claims.contains(&(second, None)));
        // The second is read alone: the first still has the number.
        let place = twin.state().obligations[&first].place(first);
        let page = (twin.each(|store| store.read_work(b, Some(place), 1))).expect("healthy");
        assert_eq!(page.items.as_slice()[0].delivery, second);
        assert_eq!(page.items.as_slice()[0].claim, None);

        let end = finished_by(epoch, 2, first, b, 1, held);
        for sequence in [1, 3] {
            if sequence == 3 {
                let before = twin.state();
                twin.durability(Durability::Failing);
                assert_eq!(
                    twin.apply(&end).reply(),
                    StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
                );
                assert_eq!(twin.state(), before);
                twin.durability(Durability::Available);
            }
            let blocked = twin.apply(&claim(epoch, sequence, second, b, 1));
            assert_eq!(blocked.reply(), rejected(RejectReason::PreconditionFailed));
            assert_eq!(twin.state().outbound[&first].claim, held);
        }
        twin.apply(&end);
        let resolved = twin.resolve(operation(&end));
        assert!(!resolved.fenced_now);
        assert!(matches!(
            resolved.outcome,
            StoreOutcome::Committed(CommitFacts::DeliveryFinished { claim, .. }) if claim == held
        ));
        assert!(twin.apply(&claim(epoch, 4, second, b, 1)).committed_now());
        let reused = twin.state();
        assert_eq!(reused.outbound[&second].claim, operation_id(epoch, 4));
        // Neither the first end again nor one that names its claim takes it.
        assert!(!twin.apply(&end).committed_now());
        assert_eq!(twin.state(), reused);
        twin.apply(&finished_by(epoch, 5, second, b, 1, held));
        assert_eq!(twin.state().outbound, reused.outbound);
        twin.apply(&finish(epoch, 6, second, b, 1, 4));
        let state = twin.state();
        assert!(state.outbound.is_empty() && state.obligations.is_empty());
        assert!(state.publications.is_empty() && state.payloads.is_empty());
        assert_eq!(state.accounts.exchange_slots, ExchangeSlots::ZERO);
    });
}

/// `session` subscribes to `filter`, at this QoS and with these options.
fn granted(
    twin: &Twin,
    sequence: u64,
    session: SessionId,
    filter: &[u8],
    (qos, options): (Qos, u8),
) -> Command {
    let change = GrantedSubscriptionChange {
        topic: SharedBytes::copy_from(filter, 256).expect("fits"),
        granted: Some(qos),
        options: SubscriptionOptions::from_bits(options).expect("known"),
        identifier: None,
    };
    command(Recipe::UpdateSubscriptions(UpdateSubscriptions {
        operation: operation_id(twin.model.epoch, sequence),
        session,
        session_revision: Revision::new(1),
        route_revision: twin.state().route_revision,
        changes: BoundedVec::from_slice(&[change], 1).expect("fits"),
    }))
}

/// The QoS and the options of the route of `session` on `filter`.
fn options(state: &DurableState, filter: &[u8], session: SessionId) -> (Qos, u8) {
    let mut targets = state.routes[filter].iter();
    let target = targets.find(|target| target.session == session);
    let target = target.expect("subscribed");
    (target.qos, target.options.bits())
}

#[test]
fn the_options_of_a_subscription_are_the_last_ones_given() {
    each_case(|case| {
        let mut twin = Twin::new(case, many_receipts());
        let (b, filter) = (twin.model.b, b"sensor/+".as_slice());
        let first = (Qos::AtLeastOnce, 4);
        let subscribe = granted(&twin, 1, b, filter, first);
        assert!(twin.apply(&subscribe).committed_now());
        let mut twin = twin.reopen();
        assert_eq!(options(&twin.state(), filter, b), first);
        let found = recovered(&mut twin, 8).iter().any(|fact| {
            matches!(fact, RecoveredFact::Route { topic, options, .. }
                if topic.as_slice() == filter && options.bits() == 4)
        });
        assert!(found, "a run that starts reads them");
        assert!(!twin.apply(&subscribe).committed_now());
        let next = [
            (Qos::AtMostOnce, 44),
            (Qos::AtLeastOnce, 0),
            (Qos::AtLeastOnce, 20),
        ];
        for (sequence, given) in (2..).zip(next) {
            let subscribe = granted(&twin, sequence, b, filter, given);
            assert!(twin.apply(&subscribe).committed_now());
            let state = twin.state();
            assert_eq!(state.routes[filter].len(), 1);
            assert_eq!(options(&state, filter, b), given);
        }
        twin.reopen();
    });
}

/// What was routed under the options before stays as it was, and neither
/// command is decided again.
#[test]
fn new_options_leave_the_messages_already_routed() {
    each_case(|case| {
        let mut twin = Twin::new(case, many_receipts());
        let (b, c) = (twin.model.b, twin.model.c);
        let message = twin.model.admission(1, 7, b"before", &[b, c]);
        assert!(twin.apply(&message).committed_now());
        let before = twin.state();
        let given = (Qos::AtMostOnce, 4);
        let change = granted(&twin, 2, b, TOPIC, given);
        // Another change under the same operation.
        let other = granted(&twin, 2, b, TOPIC, (Qos::AtMostOnce, 8));
        assert!(twin.apply(&change).committed_now());
        let mut twin = twin.reopen();
        let known = twin.resolve(operation(&change)).outcome;
        assert_eq!(twin.apply(&change).reply(), StoreReply::Outcome(known));
        let after = twin.state();
        assert_eq!(options(&after, TOPIC, b), given);
        assert_eq!(after.obligations, before.obligations);
        assert_eq!(after.payloads, before.payloads);
        assert_eq!(after.publications, before.publications);
        assert_eq!(after.inbound, before.inbound);
        assert_eq!(after.outbound, before.outbound);
        let mismatch = StoreReply::Violation(StoreViolation::RecipeMismatch);
        assert_eq!(twin.apply(&other).reply(), mismatch);
        assert!(!twin.apply(&message).committed_now());
        assert_eq!(twin.state(), after);
    });
}
