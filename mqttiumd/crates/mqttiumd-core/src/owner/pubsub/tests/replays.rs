//! Retained replays that come in pages (`Owner::replays`).
use super::order::{at, claimable, is_claimed, item, persisted, publish, scan, stored};
use super::*;
use crate::contract::pubsub::{FilterList, SubscriptionFilter, SubscriptionOptions};

/// The answer to the read `effect` of the target's stored work: `items`, the
/// last ones it can see behind `frontier`.
fn page(owner: &mut Owner, effect: EffectId, items: &[WorkItem], frontier: Option<u64>) {
    let effects = apply(owner, work_page(effect, items, frontier));
    assert!(effects.is_empty(), "{effects:?}");
}

fn work_page(effect: EffectId, items: &[WorkItem], frontier: Option<u64>) -> Input {
    Input::WorkPage {
        effect,
        session: TARGET,
        items: BoundedVec::from_slice(items, items.len()).unwrap(),
        next: None,
        frontier: frontier.map(Revision::new),
    }
}

/// While a replay lasts, the read of the stored work stops at its frontier:
/// what it has not shown may stand before what it has. It has not reached the
/// end, so a message is not claimed with its admission, and the next read
/// starts from the first row again.
#[test]
fn a_page_under_a_frontier_moves_no_cursor() {
    for frontier in [None, Some(3)] {
        let mut owner = claimable(world());
        owner.mark_session_dirty(TARGET, true);
        let (read, _) = scan(&mut owner);
        page(&mut owner, read, &[], frontier);
        let (_, command) = publish(&mut owner, 2);
        assert_eq!(is_claimed(&command), frontier.is_none());

        let mut owner = claimable(world());
        owner.mark_session_dirty(TARGET, true);
        let (read, _) = scan(&mut owner);
        let last = at(3, stored(1));
        page(&mut owner, read, &[item(last)], frontier);
        let known = owner.pubsub.connections.known_through_of(CONNECTION);
        assert_eq!(known, frontier.is_none().then_some(last));
    }
}

/// A row beyond the frontier of its page breaks the promise of the store.
#[test]
fn a_page_shows_nothing_beyond_its_frontier() {
    let mut owner = claimable(world());
    owner.mark_session_dirty(TARGET, true);
    let (read, _) = scan(&mut owner);
    let beyond = work_page(read, &[item(at(4, stored(1)))], Some(3));
    let result = owner.step_checked(beyond, TURN);
    assert!(
        matches!(result, StepOutcome::Fatal(CoreFault::ImpossibleInput)),
        "{result:?}"
    );
}

/// The target subscribes to `filters` at QoS 1, each with its Retain Handling.
fn subscribe(filters: &[(&[u8], u8)]) -> InboundPacket {
    let filters: Vec<_> = filters
        .iter()
        .map(|&(filter, handling)| SubscriptionFilter {
            filter: bytes(filter),
            qos: Qos::AtLeastOnce,
            options: SubscriptionOptions::from_bits(handling << 4).unwrap(),
        })
        .collect();
    InboundPacket::Subscribe {
        packet_id: InboundPacketId::new(1).unwrap(),
        filters: FilterList::copy_from(&filters).unwrap(),
        denied: 0,
    }
}

fn unsubscribe(filter: &[u8]) -> InboundPacket {
    InboundPacket::Unsubscribe {
        packet_id: InboundPacketId::new(1).unwrap(),
        filters: FilterList::copy_from(&[bytes(filter)]).unwrap(),
    }
}

/// `packet` of the target, which the store commits. The retained messages it
/// asks for come in pages from `cutoff`, or are all in the commit.
fn change(owner: &mut Owner, packet: InboundPacket, cutoff: Option<u64>) {
    let revision = owner.route_revision.unwrap().checked_next().unwrap();
    let effects = apply(
        owner,
        Input::Packet {
            connection: CONNECTION,
            ingress_order: 1,
            packet,
        },
    );
    let (effect, command) = persisted(effects);
    let _ = apply(
        owner,
        Input::StoreResult {
            effect,
            operation: command.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::Committed(
                CommitFacts::SubscriptionsChanged {
                    session: TARGET,
                    route_revision: revision,
                    replayed: 0,
                    replayed_qos0: 0,
                    cutoff_rev: cutoff.map(Revision::new),
                },
            )),
        },
    );
}

/// The replays of the target, in the order in which they are served.
fn replays(owner: &Owner) -> Vec<(u64, SharedBytes)> {
    owner.replays_of(TARGET)
}

/// A replay starts, starts again or ends with each change of its filter that
/// the store has committed, as in the store.
#[test]
fn the_replays_follow_the_subscriptions() {
    let mut owner = world();
    let (a, b): (&[u8], &[u8]) = (b"a", b"b");
    let steps = [
        (subscribe(&[(a, 0), (b, 2)]), Some(5), vec![(5, a)]),
        (subscribe(&[(b, 0)]), Some(7), vec![(5, a), (7, b)]),
        // No replay is asked: the one under way goes on.
        (subscribe(&[(a, 2)]), None, vec![(5, a), (7, b)]),
        (subscribe(&[(a, 1)]), None, vec![(5, a), (7, b)]),
        // It starts again, behind the other.
        (subscribe(&[(a, 0)]), Some(9), vec![(7, b), (9, a)]),
        // Nothing retained matches any more.
        (subscribe(&[(b, 0)]), None, vec![(9, a)]),
        (unsubscribe(a), None, vec![]),
        // The session does not hold the filter any more.
        (subscribe(&[(a, 1), (a, 2)]), Some(11), vec![(11, a)]),
    ];
    for (packet, cutoff, expected) in steps {
        change(&mut owner, packet, cutoff);
        let frontier = expected.first().map(|(cutoff, _)| *cutoff);
        let expected: Vec<_> = expected.iter().map(|(c, f)| (*c, bytes(f))).collect();
        assert_eq!(replays(&owner), expected);
        assert_eq!(owner.replaying(TARGET), !expected.is_empty());
        let (read, after) = scan(&mut owner);
        assert_eq!(after, None, "read from the first row");
        page(&mut owner, read, &[], frontier);
    }
    owner.retire_session(TARGET).unwrap();
    assert!(!owner.replaying(TARGET));
}

/// The store may have committed the last copies of a replay before the owner
/// learns it: the read that follows reaches the end, but it began before them.
/// Until the answer, no message is claimed with its admission.
#[test]
fn a_replay_without_its_last_answer_refuses_claims() {
    let mut owner = claimable(world());
    change(&mut owner, subscribe(&[(b"b", 0)]), Some(5));
    let (read, _) = scan(&mut owner);
    page(&mut owner, read, &[], None);
    assert!(!is_claimed(&publish(&mut owner, 2).1));

    let mut owner = claimable(world());
    change(&mut owner, subscribe(&[(b"b", 0)]), Some(5));
    change(&mut owner, unsubscribe(b"b"), None);
    let (read, _) = scan(&mut owner);
    page(&mut owner, read, &[], None);
    assert!(is_claimed(&publish(&mut owner, 2).1));
}

/// A cut-off without a filter to replay is an answer to another command.
#[test]
fn a_cutoff_needs_a_filter_to_replay() {
    let mut owner = world();
    let effects = apply(
        &mut owner,
        Input::Packet {
            connection: CONNECTION,
            ingress_order: 1,
            packet: subscribe(&[(b"a", 2)]),
        },
    );
    let (effect, command) = persisted(effects);
    let operation = command.recipe.operation();
    let result = owner.step_checked(
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(
                CommitFacts::SubscriptionsChanged {
                    session: TARGET,
                    route_revision: Revision::new(1),
                    replayed: 0,
                    replayed_qos0: 0,
                    cutoff_rev: Some(Revision::new(5)),
                },
            )),
        },
        TURN,
    );
    let contradiction = CoreFault::ContradictoryOutcome { operation };
    assert!(
        matches!(&result, StepOutcome::Fatal(fault) if *fault == contradiction),
        "{result:?}"
    );
}

/// The facts of a store whose target holds the filters `routes`, and has the
/// replays `replays` under way.
fn with_replays(routes: &[&[u8]], replays: &[(u64, &[u8])]) -> (Owner, Input) {
    let (owner, mut facts) = recovering(8, 8);
    let routes = routes.iter().map(|filter| RecoveredFact::Route {
        topic: bytes(filter),
        target: TARGET,
        target_revision: Revision::new(1),
        max_qos: Qos::AtLeastOnce,
        options: SubscriptionOptions::DEFAULT,
    });
    let first_session = facts.len() - 2;
    facts.splice(first_session..first_session, routes);
    facts.extend(
        replays
            .iter()
            .map(|(cutoff, filter)| RecoveredFact::ReplayStream {
                session: TARGET,
                filter: bytes(filter),
                cutoff_rev: Revision::new(*cutoff),
            }),
    );
    let facts = BoundedVec::from_slice(&facts, facts.len()).unwrap();
    (owner, Input::Recovery { facts, last: true })
}

/// After a restart each replay goes on. One without its route, or twice the
/// same, is refused.
#[test]
fn a_recovery_brings_the_replays_back() {
    let (mut owner, facts) = with_replays(&[b"a", b"b"], &[(3, b"b"), (5, b"a")]);
    assert!(apply(&mut owner, facts).is_empty());
    assert_eq!(replays(&owner), [(3, bytes(b"b")), (5, bytes(b"a"))]);

    let refused: [(&[&[u8]], &[(u64, &[u8])]); 2] =
        [(&[b"a"], &[(3, b"b")]), (&[b"a"], &[(3, b"a"), (5, b"a")])];
    for (routes, replays) in refused {
        let (mut owner, facts) = with_replays(routes, replays);
        let result = owner.step_checked(facts, TURN);
        assert!(
            matches!(result, StepOutcome::Fatal(CoreFault::ImpossibleInput)),
            "{result:?}"
        );
    }
}
