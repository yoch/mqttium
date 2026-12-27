//! The subscription changes of several clients are with the store together:
//! what each names, who waits for whom, and what the answers leave, in any
//! order. The rules are those of the models of `models/changes-together`.

use super::route_work::{
    WHOLE, at, bytes, client, connect, emitted, named, recovered, subscribe, unsubscribe,
};
use super::*;
use crate::contract::command::UpdateSubscriptions;
use crate::contract::ids::LogicalTime;
use alloc::vec::Vec;

/// The number of all the subscriptions that the fixtures recover.
const HELD: u64 = 1;

/// `sessions` clients, each on the connection of its number, that hold
/// nothing, in a table of `max_routes`.
fn clients(sessions: u64, max_routes: u32) -> Owner {
    let mut owner = recovered(&[], 0, sessions, max_routes);
    for n in 1..=sessions {
        connect(&mut owner, n, client(n));
    }
    owner
}

fn from(client: u64, order: u64, packet: InboundPacket) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(client),
        ingress_order: order,
        packet,
    }
}

fn to(filters: &[&str], order: u64) -> InboundPacket {
    let filters: Vec<_> = (filters.iter())
        .map(|filter| at(bytes(filter.as_bytes()), Qos::AtLeastOnce))
        .collect();
    subscribe(&filters, order)
}

fn publish(topic: &[u8], qos: Qos, order: u64) -> InboundPacket {
    let packet_id = InboundPacketId::new(u16::try_from(order).expect("small"));
    InboundPacket::Publish {
        topic: bytes(topic),
        qos,
        retain: false,
        dup: false,
        packet_id: packet_id.filter(|_| qos != Qos::AtMostOnce),
        expiry: None,
        properties: None,
        payload: bytes(b"payload"),
    }
}

/// Whether the owner takes `input`, and what it emits. What it does not take
/// it hands back, and changes nothing.
fn offered(owner: &mut Owner, input: Input) -> Option<Vec<Effect>> {
    match owner.step_checked(input, WHOLE) {
        StepOutcome::Applied { .. } => {}
        StepOutcome::NeedCapacity { .. } => return None,
        other => panic!("{other:?}"),
    }
    let effects = emitted(owner).into_iter();
    Some(effects.map(|(_, effect)| effect).collect())
}

/// The number that the change among `effects` names.
fn names(effects: &[Effect]) -> u64 {
    let updates = effects.iter().filter_map(|effect| match effect {
        Effect::Persist { command } => match command.recipe.get() {
            Recipe::UpdateSubscriptions(update) => Some(update),
            Recipe::ReplaySubscriptions(replay) => Some(&replay.update),
            _ => None,
        },
        _ => None,
    });
    let numbers: Vec<u64> = updates
        .map(|update: &UpdateSubscriptions| update.route_revision.get())
        .collect();
    let [number] = numbers[..] else {
        panic!("one change, and not {numbers:?}");
    };
    number
}

fn kept(client: u64, number: u64) -> StoreOutcome {
    StoreOutcome::Committed(CommitFacts::SubscriptionsChanged {
        session: SessionId::new(client),
        route_revision: Revision::new(number),
        replayed: 0,
        replayed_qos0: 0,
        replay_order: mqttiumd_contract::outcome::ReplayOrder::None,
    })
}

/// The answer of the store to the change of `client`.
fn answer(owner: &Owner, client: u64, outcome: StoreOutcome) -> Input {
    let change = owner.pubsub.changes.of(SessionId::new(client));
    let flight = &change.expect("in flight").in_flight;
    Input::StoreResult {
        effect: flight.answers.persist_id(),
        operation: flight.operation,
        reply: StoreReply::Outcome(outcome),
    }
}

fn answered(owner: &mut Owner, client: u64, outcome: StoreOutcome) -> Vec<Effect> {
    let input = answer(owner, client, outcome);
    offered(owner, input).expect("an answer is taken")
}

fn number(owner: &Owner) -> u64 {
    owner.route_revision.expect("recovered").get()
}

fn holds(owner: &Owner, client: u64, filter: &str) -> bool {
    let key = (SessionId::new(client), bytes(filter.as_bytes()));
    owner.route_by_key.contains_key(&key)
}

/// Sixty-four clients have a change with the store, and all of them name the
/// number that the owner held. The next one waits for a place, and that stops
/// nobody.
#[test]
fn the_changes_of_sixty_four_clients_go_together() {
    let most = MAX_CHANGES_TOGETHER as u64;
    let mut owner = clients(most + 1, 1_024);
    for n in 1..=most {
        let sent = offered(&mut owner, from(n, 1, to(&["shared", "own"], 1)));
        assert_eq!(names(&sent.expect("goes at once")), HELD);
    }
    assert_eq!(
        offered(&mut owner, from(most + 1, 1, to(&["shared"], 1))),
        None
    );
    assert_eq!(owner.changes_in_flight(), ChangesInFlight::Open);
    for n in 1..=most {
        answered(&mut owner, n, kept(n, HELD + n));
        assert_eq!(number(&owner), HELD + n);
        if n == 1 {
            let sent = offered(&mut owner, from(most + 1, 1, to(&["shared"], 1)));
            assert_eq!(names(&sent.expect("has a place")), HELD + 1);
        }
    }
    answered(&mut owner, most + 1, kept(most + 1, HELD + most + 1));
    assert_eq!(owner.changes_in_flight(), ChangesInFlight::None);
    assert_eq!(owner.routes.len(), 2 * MAX_CHANGES_TOGETHER + 1);
}

/// The second change of a client waits for the first, and stops nobody else.
#[test]
fn a_client_has_one_change_with_the_store_at_a_time() {
    let mut owner = clients(2, 64);
    let _ = offered(&mut owner, from(1, 1, to(&["a"], 1))).expect("goes");
    let second = || from(1, 2, unsubscribe(&[bytes(b"a")], 2));
    assert_eq!(offered(&mut owner, second()), None);
    let _ = offered(&mut owner, from(2, 1, to(&["a"], 1))).expect("goes beside it");
    answered(&mut owner, 1, kept(1, HELD + 1));
    let sent = offered(&mut owner, second()).expect("its turn");
    assert_eq!(names(&sent), HELD + 1);
    answered(&mut owner, 2, kept(2, HELD + 2));
    answered(&mut owner, 1, kept(1, HELD + 3));
    assert!(!holds(&owner, 1, "a") && holds(&owner, 2, "a"));
}

/// What names the present number, or may move it, waits for the changes in
/// flight. No other joins them from then on, and it goes first.
#[test]
fn a_group_closes_for_what_waits_for_its_end() {
    let retained = || {
        let mut packet = publish(b"a", Qos::AtMostOnce, 1);
        if let InboundPacket::Publish { retain, .. } = &mut packet {
            *retain = true;
        }
        from(4, 1, packet)
    };
    // It ends a session that has a subscription.
    let opens = || Input::OpenSession {
        connection: ConnectionGeneration::new(9),
        client_id: client(5),
        clean_start: true,
        expiry: crate::contract::session::SessionExpiry::Never,
    };
    let waits: [&dyn Fn() -> Input; 4] = [
        &|| from(4, 1, publish(b"a", Qos::AtLeastOnce, 1)),
        &retained,
        &opens,
        // To a client whose change is in flight.
        &|| from(4, 1, publish(b"held", Qos::AtMostOnce, 1)),
    ];
    for (case, wait) in waits.into_iter().enumerate() {
        let mut owner = clients(5, 64);
        for (n, filter, number) in [(1, "held", HELD + 1), (5, "own", HELD + 2)] {
            let _ = offered(&mut owner, from(n, 1, to(&[filter], 1))).expect("goes");
            answered(&mut owner, n, kept(n, number));
        }
        owner.lifecycle_enabled = true;
        for n in [1, 2] {
            let _ = offered(&mut owner, from(n, 2, to(&["a"], 2))).expect("goes");
        }
        assert_eq!(owner.changes_in_flight(), ChangesInFlight::Open);
        assert_eq!(offered(&mut owner, wait()), None, "case {case}");
        assert_eq!(owner.changes_in_flight(), ChangesInFlight::Closed);
        let third = || from(3, 1, to(&["a"], 1));
        assert_eq!(offered(&mut owner, third()), None, "case {case}");
        answered(&mut owner, 2, kept(2, HELD + 3));
        assert_eq!(offered(&mut owner, third()), None, "one is still in flight");
        // "Unknown" ends no change: only the last answer does.
        answered(&mut owner, 1, StoreOutcome::PendingOrUnknown);
        assert_eq!(offered(&mut owner, wait()), None, "case {case}");
        answered(&mut owner, 1, kept(1, HELD + 4));
        assert_eq!(owner.changes_in_flight(), ChangesInFlight::None);
        assert!(offered(&mut owner, wait()).is_some(), "case {case}");
    }
}

/// A message at QoS 0 waits for the changes of its publisher and of its
/// receivers, and for no other.
#[test]
fn a_message_at_qos0_passes_the_changes_of_others() {
    let mut owner = clients(3, 64);
    let _ = offered(&mut owner, from(1, 1, to(&["held"], 1))).expect("goes");
    answered(&mut owner, 1, kept(1, HELD + 1));
    let _ = offered(&mut owner, from(2, 1, to(&["held"], 1))).expect("goes");
    let message = |publisher| from(publisher, 9, publish(b"held", Qos::AtMostOnce, 9));
    assert!(offered(&mut owner, message(3)).is_some());
    assert_eq!(owner.changes_in_flight(), ChangesInFlight::Open);
    assert_eq!(offered(&mut owner, message(2)), None);
    assert_eq!(owner.changes_in_flight(), ChangesInFlight::Closed);
}

/// The outcome of a change is unknown, and those of later ones come first. Its
/// own answer is an older number: it is true, and the highest one is kept.
#[test]
fn an_older_answer_moves_no_number_back() {
    let mut owner = clients(3, 64);
    for n in 1..=3 {
        let _ = offered(&mut owner, from(n, 1, to(&["a"], 1))).expect("goes");
    }
    answered(&mut owner, 3, kept(3, HELD + 3));
    answered(&mut owner, 1, kept(1, HELD + 1));
    assert_eq!(number(&owner), HELD + 3);
    answered(&mut owner, 2, kept(2, HELD + 2));
    assert_eq!(number(&owner), HELD + 3);
    assert!((1..=3).all(|n| holds(&owner, n, "a")));
}

/// The outcome of a commit of three changes is unknown. Each one is asked for
/// by its own name, the last one first, and a change that was never executed
/// stops none of the others.
#[test]
fn each_change_of_a_commit_without_answer_is_asked_for() {
    let mut owner = clients(3, 64);
    for n in 1..=3 {
        let _ = offered(&mut owner, from(n, 1, to(&["a"], 1))).expect("goes");
    }
    for n in 1..=3 {
        answered(&mut owner, n, StoreOutcome::PendingOrUnknown);
    }
    let outcomes = [
        (3, kept(3, HELD + 2)),
        (2, StoreOutcome::RejectedCertain(RejectReason::Fenced)),
        (1, kept(1, HELD + 1)),
    ];
    for (n, outcome) in outcomes {
        let change = owner.pubsub.changes.of(SessionId::new(n));
        let flight = &change.expect("in flight").in_flight;
        let operation = flight.operation;
        let deadline = Input::Deadline {
            token: flight.deadline().expect("its receipt is asked for later"),
            now: LogicalTime::new(1),
        };
        assert!(matches!(
            owner.step_checked(deadline, WHOLE),
            StepOutcome::Applied { .. }
        ));
        let effects = emitted(&mut owner).into_iter();
        let asked: Vec<_> = effects
            .filter_map(|(id, effect)| match effect {
                Effect::ResolveAndFence { operation } => Some((id, operation)),
                _ => None,
            })
            .collect();
        let [(effect, of)] = asked[..] else {
            panic!("one question, and not {asked:?}");
        };
        assert_eq!(of, operation);
        let answer = Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(outcome),
        };
        offered(&mut owner, answer).expect("an answer is taken");
    }
    assert_eq!(owner.changes_in_flight(), ChangesInFlight::None);
    assert_eq!(number(&owner), HELD + 2);
    assert!(holds(&owner, 1, "a") && !holds(&owner, 2, "a") && holds(&owner, 3, "a"));
}

/// The number that a change leaves is above the one that it names, and above
/// the present one by no more than the changes in flight. Another number is no
/// answer to it.
#[test]
fn a_number_that_no_change_can_leave_is_a_contradiction() {
    for (wrong, right) in [(HELD, HELD + 1), (HELD + 3, HELD + 2)] {
        let mut owner = clients(2, 64);
        for n in 1..=2 {
            let _ = offered(&mut owner, from(n, 1, to(&["a"], 1))).expect("goes");
        }
        let input = answer(&owner, 1, kept(1, wrong));
        let outcome = owner.step_checked(input, WHOLE);
        assert!(
            matches!(
                outcome,
                StepOutcome::Fatal(CoreFault::ContradictoryOutcome { .. })
            ),
            "{wrong}: {outcome:?}"
        );
        answered(&mut owner, 1, kept(1, right));
    }
}

/// The table has two rows left. A change that needs both goes, and one that
/// needs another waits for it: if the first is refused, there is room again.
/// With nothing in flight, what does not fit is refused.
#[test]
fn a_change_that_does_not_fit_beside_the_others_waits() {
    let mine: Vec<_> = (0..6).map(|n| named("mine/", n)).collect();
    for first_is_kept in [true, false] {
        let mut owner = recovered(&mine, 0, 3, 8);
        for n in 1..=3 {
            connect(&mut owner, n, client(n));
        }
        let _ = offered(&mut owner, from(2, 1, to(&["a", "b"], 1))).expect("goes");
        let waiting = || from(3, 1, to(&["a"], 1));
        assert_eq!(offered(&mut owner, waiting()), None);
        assert_eq!(owner.changes_in_flight(), ChangesInFlight::Closed);
        let outcome = if first_is_kept {
            kept(2, HELD + 1)
        } else {
            StoreOutcome::RejectedCertain(RejectReason::CapacityExceeded(Resource::References))
        };
        answered(&mut owner, 2, outcome);
        let effects = offered(&mut owner, waiting()).expect("nothing is in flight");
        if first_is_kept {
            let refused = effects.iter().any(|effect| {
                matches!(effect, Effect::EmitFrame { frame: OutboundFrame::Suback { results, .. }, .. }
                    if results.codes[0] == 0x97)
            });
            assert!(refused, "{effects:?}");
            assert_eq!(owner.routes.len(), 8);
        } else {
            assert_eq!(names(&effects), HELD);
        }
    }
}

/// A row that a change in flight frees is not counted: the answer to the one
/// that takes it could come first. The owner waits, and refuses nobody.
#[test]
fn a_row_about_to_be_free_is_waited_for() {
    let mine: Vec<_> = (0..4).map(|n| named("mine/", n)).collect();
    let mut owner = recovered(&mine, 0, 2, 4);
    for n in 1..=2 {
        connect(&mut owner, n, client(n));
    }
    let _ = offered(&mut owner, from(1, 1, unsubscribe(&mine[..1], 1))).expect("goes");
    let waiting = || from(2, 1, to(&["a"], 1));
    assert_eq!(offered(&mut owner, waiting()), None);
    answered(&mut owner, 1, kept(1, HELD + 1));
    let _ = offered(&mut owner, waiting()).expect("there is a row");
    answered(&mut owner, 2, kept(2, HELD + 2));
    assert!(holds(&owner, 2, "a"));
    assert_eq!(owner.routes.len(), 4);
}
