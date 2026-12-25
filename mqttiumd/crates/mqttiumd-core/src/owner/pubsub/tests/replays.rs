//! Retained replays that come in pages (`Owner::replays`).
use super::order::{PUBLISHER, at, claimable, is_claimed, item, persisted, publish, scan, stored};
use super::*;
use crate::contract::live::Qos0Frame;
use crate::contract::message_expiry::ExpiredDelivery;
use crate::contract::pubsub::{
    FilterList, LiveOrigin, Qos0Origin, SubscriptionFilter, SubscriptionOptions,
};
use crate::contract::replay_page::{PAGE_SIZE, ReplayPage};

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
        left_out: 0,
        frontier: frontier.map(Revision::new),
        read_rev: Revision::new(99),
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
pub(super) fn subscribe(filters: &[(&[u8], u8)]) -> InboundPacket {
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

pub(super) fn unsubscribe(filter: &[u8]) -> InboundPacket {
    InboundPacket::Unsubscribe {
        packet_id: InboundPacketId::new(1).unwrap(),
        filters: FilterList::copy_from(&[bytes(filter)]).unwrap(),
    }
}

/// `packet` of the target, which the store commits. The retained messages it
/// asks for come in pages from `cutoff`, or are all in the commit.
pub(super) fn change(owner: &mut Owner, packet: InboundPacket, cutoff: Option<u64>) {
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

/// A replay under way holds the text its SUBSCRIBE came with, and lets it go
/// when it ends, before its subscription or with it.
#[test]
fn the_text_of_a_filter_goes_with_its_replay_and_its_route() {
    for ends_first in [true, false] {
        let mut owner = replaying(&[]);
        let filter = bytes(b"a/+");
        let packet = InboundPacket::Subscribe {
            packet_id: InboundPacketId::new(1).unwrap(),
            filters: FilterList::copy_from(&[SubscriptionFilter {
                filter: filter.clone(),
                qos: Qos::AtLeastOnce,
                options: SubscriptionOptions::DEFAULT,
            }])
            .unwrap(),
            denied: 0,
        };
        change(&mut owner, packet, Some(5));
        // The row and the key of its route, and the replay.
        assert_eq!(filter.holders(), 1 + 2 + 1);
        if ends_first {
            let asked = asks(&mut owner, Some(5)).expect("a page");
            asked.answered(&mut owner, served(0, true));
            drop(asked);
            assert!(!owner.replaying(TARGET));
            assert_eq!(filter.holders(), 1 + 2);
        }
        change(&mut owner, unsubscribe(b"a/+"), None);
        assert_eq!(filter.holders(), 1);
    }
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
    for (_, filter) in replays(&owner) {
        let mut routes = owner.routes.as_slice().iter();
        let shared = |route: &Route| core::ptr::eq(route.topic.as_slice(), filter.as_slice());
        assert!(routes.any(shared), "one text for the route and its replay");
    }

    let refused: [&[(u64, &[u8])]; 2] = [&[(3, b"b")], &[(3, b"a"), (5, b"a")]];
    for replays in refused {
        let (mut owner, facts) = with_replays(&[b"a"], replays);
        let result = owner.step_checked(facts, TURN);
        assert!(
            matches!(result, StepOutcome::Fatal(CoreFault::ImpossibleInput)),
            "{result:?}"
        );
    }
}

/// The page a work turn of the target asks for, if it asks for one.
struct Asked {
    effect: EffectId,
    command: Command,
}

impl Asked {
    fn page(&self) -> &ReplayPage {
        let Recipe::ReplayPage(page) = self.command.recipe.get() else {
            panic!("a page: {:?}", self.command);
        };
        page
    }

    /// The filter and the cut-off of its replay.
    fn replay(&self) -> (u64, SharedBytes) {
        let page = self.page();
        (page.expected_cutoff_rev.get(), page.filter.clone())
    }

    fn answered(&self, owner: &mut Owner, outcome: StoreOutcome) -> Vec<(EffectId, Effect)> {
        self.answered_as(owner, self.effect, outcome)
    }

    fn answered_as(
        &self,
        owner: &mut Owner,
        effect: EffectId,
        outcome: StoreOutcome,
    ) -> Vec<(EffectId, Effect)> {
        let operation = self.command.recipe.operation();
        let reply = StoreReply::Outcome(outcome);
        apply(
            owner,
            Input::StoreResult {
                effect,
                operation,
                reply,
            },
        )
    }
}

/// A page of `served` copies at QoS 1.
fn served(served: u32, exhausted: bool) -> StoreOutcome {
    StoreOutcome::Committed(CommitFacts::ReplayPageServed {
        session: TARGET,
        served,
        replayed: served,
        exhausted,
    })
}

fn refused(reason: RejectReason) -> StoreOutcome {
    StoreOutcome::RejectedCertain(reason)
}

/// Offers the target its work, all it has stored being read behind `frontier`,
/// until it asks for a page or has nothing left to do.
fn asks(owner: &mut Owner, frontier: Option<u64>) -> Option<Asked> {
    while owner.has_ready_work(TARGET) {
        let held = owner.pubsub.qos0_holds.contains_key(&TARGET);
        let effects = apply(owner, Input::WorkAvailable { session: TARGET });
        let Some((effect, value)) = effects.into_iter().next() else {
            // The lane of its live messages opens, and has none.
            let opens = held && !owner.pubsub.qos0_holds.contains_key(&TARGET);
            assert!(opens, "ready work does something");
            continue;
        };
        match value {
            Effect::LoadWork { .. } => page(owner, effect, &[], frontier),
            Effect::Persist { command } => return Some(Asked { effect, command }),
            other => panic!("{other:?}"),
        }
    }
    None
}

/// A target with the replays `cutoffs` under way, and a clock.
fn replaying(cutoffs: &[(&[u8], u64)]) -> Owner {
    replaying_in(world(), cutoffs)
}

fn replaying_in(mut owner: Owner, cutoffs: &[(&[u8], u64)]) -> Owner {
    message_clock(&mut owner, 10);
    for (filter, cutoff) in cutoffs {
        change(&mut owner, subscribe(&[(filter, 0)]), Some(*cutoff));
    }
    owner
}

/// The copy that a page stores at `place`.
fn copy(place: WorkCursor) -> WorkItem {
    WorkItem {
        cause: DeliveryCause::RetainedReplay,
        retain: true,
        ..item(place)
    }
}

/// The pages of a replay are asked one after the other, those of the lowest
/// cut-off first: the messages of the next one show only when it has ended.
#[test]
fn a_replay_is_served_after_the_ones_before_it() {
    let mut owner = replaying(&[(b"b", 5), (b"a", 7)]);
    let mut reserved = Vec::new();
    for (cutoff, filter, exhausted) in [
        (5, b"b", false),
        (5, b"b", true),
        (7, b"a", false),
        (7, b"a", true),
    ] {
        let asked = asks(&mut owner, Some(cutoff)).expect("a page");
        assert_eq!(asked.replay(), (cutoff, bytes(filter)));
        assert_eq!(asked.page().limit, PAGE_SIZE);
        reserved.push(asked.page().first_publication.sequence().get());
        assert!(asks(&mut owner, Some(cutoff)).is_none(), "one at a time");
        asked.answered(&mut owner, served(1, exhausted));
        assert!(reported_ready(&owner, TARGET));
    }
    assert!(asks(&mut owner, None).is_none());
    assert!(!owner.replaying(TARGET));
    let step = u64::from(PAGE_SIZE);
    assert!(reserved.windows(2).all(|pair| pair[1] - pair[0] == step));
}

/// The copies of a page stand at the cut-off, perhaps before what the target
/// has read. The end of a replay shows the messages that it hid, up to the
/// cut-off of the next one: it too is read from the first row, though its page
/// holds nothing.
#[test]
fn the_end_of_a_stream_reads_from_the_start() {
    let mut owner = replaying(&[(b"a", 5), (b"b", 9)]);
    for (cutoff, messages, exhausted, reads) in [
        (5, 1, false, true),
        (5, 0, false, false),
        (5, 0, true, true),
        (9, 0, false, false),
        (9, 0, true, true),
    ] {
        let asked = asks(&mut owner, Some(cutoff)).expect("a page");
        assert_eq!(asked.replay().0, cutoff);
        asked.answered(&mut owner, served(messages, exhausted));
        assert_eq!(owner.pubsub.connections.known_through_of(CONNECTION), None);
        assert_eq!(settings(&owner).rescan_needed, reads);
    }
    assert_eq!(scan(&mut owner).1, None);
}

fn settings(owner: &Owner) -> Connection {
    owner.pubsub.connections.as_slice()[0]
}

/// The last page has ended the replay, and its copy waits in the store, then
/// in memory: no message passes it.
#[test]
fn no_claim_before_the_last_copy_is_sent() {
    let mut owner = claimable(world());
    message_clock(&mut owner, 10);
    change(&mut owner, subscribe(&[(b"a", 0)]), Some(5));
    let asked = asks(&mut owner, Some(5)).expect("a page");
    asked.answered(&mut owner, served(1, true));
    assert!(!is_claimed(&publish(&mut owner, 2).1), "in the store");

    let (read, _) = scan(&mut owner);
    let last = copy(at(5, stored(1)));
    page(&mut owner, read, core::slice::from_ref(&last), None);
    assert!(!is_claimed(&publish(&mut owner, 3).1), "in memory");
}

/// The live message `order` at QoS 0 for the target.
fn live(order: u64) -> Input {
    Input::Packet {
        connection: PUBLISHER,
        ingress_order: order,
        packet: InboundPacket::Publish {
            topic: bytes(b"t/order"),
            qos: Qos::AtMostOnce,
            retain: false,
            dup: false,
            packet_id: None,
            expiry: None,
            properties: None,
            payload: bytes(b""),
        },
    }
}

/// What becomes of the live messages at QoS 0: those sent, those dropped.
fn sent_and_dropped(
    owner: &mut Owner,
    mut effects: Vec<(EffectId, Effect)>,
) -> (Vec<u64>, Vec<u64>) {
    let (mut sent, mut dropped) = (Vec::new(), Vec::new());
    while !effects.is_empty() {
        for (_, effect) in core::mem::take(&mut effects) {
            match effect {
                Effect::Continue { continuation } => effects.extend(apply(
                    owner,
                    Input::Continue {
                        continuation,
                        budget: WorkUnits::new(65_536),
                    },
                )),
                Effect::EmitQos0 {
                    frame: Qos0Frame::Live(live),
                    ..
                } => match live.origin() {
                    LiveOrigin::Volatile { publication } => sent.push(publication.ingress_order),
                    will => panic!("{will:?}"),
                },
                Effect::Qos0Dropped {
                    origin: Qos0Origin::Live(LiveOrigin::Volatile { publication }),
                    ..
                } => dropped.push(publication.ingress_order),
                // Its window is full: nothing is written here.
                Effect::AwaitOutput { .. } => {}
                other => panic!("{other:?}"),
            }
        }
    }
    (sent, dropped)
}

/// The copies of a replay are older than the live messages at QoS 0, which
/// wait in the lane of their receiver from the start of the replay until the
/// last copy is sent. A slow receiver fills its lane: the oldest of the live
/// messages is dropped, never a copy, which the subscription is owed.
#[test]
fn live_qos0_waits_for_the_copies() {
    const KEPT: u64 = QOS0_PARKED as u64;
    let mut owner = claimable(world_with_exchanges(2 * QOS0_PARKED as u32));
    let settings = Input::ConnectionSettings {
        connection: PUBLISHER,
        receive_maximum: 8,
        maximum_packet_size: 65_536,
    };
    assert!(apply(&mut owner, settings).is_empty());
    message_clock(&mut owner, 10);
    change(&mut owner, subscribe(&[(b"a", 0)]), Some(5));
    let mut asked = asks(&mut owner, Some(5)).expect("a page");
    for (place, exhausted) in [(1, false), (2, true)] {
        asked.answered(&mut owner, served(1, exhausted));
        // Half of what the lane keeps, and too many the second time.
        let most = KEPT / 2 * place;
        let more = if exhausted { 3 } else { 0 };
        let effects: Vec<_> = (most - KEPT / 2 + 1..=most + more)
            .flat_map(|order| apply(&mut owner, live(order)))
            .collect();
        let expected = (1..=more).collect();
        assert_eq!(sent_and_dropped(&mut owner, effects), (vec![], expected));

        let (read, _) = scan(&mut owner);
        let stored = WorkItem {
            qos: Qos::AtMostOnce,
            ..copy(at(5, stored(place)))
        };
        let frontier = (!exhausted).then_some(5);
        page(&mut owner, read, core::slice::from_ref(&stored), frontier);
        if !exhausted {
            // With one copy left, the next page is asked before it is sent.
            asked = asks(&mut owner, frontier).expect("the next page");
        }
        let (effect, consume) =
            persisted(apply(&mut owner, Input::WorkAvailable { session: TARGET }));
        let effects = known(&mut owner, effect, &consume);
        assert!(
            matches!(&effects[..], [(_, Effect::EmitQos0 { retain: true, .. })]),
            "{effects:?}"
        );
    }
    assert!(owner.has_ready_work(TARGET), "the lane opens");
    let effects = apply(&mut owner, Input::WorkAvailable { session: TARGET });
    let (sent, dropped) = sent_and_dropped(&mut owner, effects);
    assert_eq!(sent, (4..=3 + QOS0_WINDOW as u64).collect::<Vec<_>>());
    assert!(dropped.is_empty());
}

/// A session comes back in the middle of a replay, and is owed no read: the
/// last one stopped at the replay and left nothing behind. Its live messages
/// wait all the same for the copies to come.
#[test]
fn live_qos0_waits_for_the_copies_after_a_return() {
    let mut owner = claimable(world());
    let settings = Input::ConnectionSettings {
        connection: PUBLISHER,
        receive_maximum: 8,
        maximum_packet_size: 65_536,
    };
    assert!(apply(&mut owner, settings).is_empty());
    message_clock(&mut owner, 10);
    change(&mut owner, subscribe(&[(b"a", 0)]), Some(5));
    let asked = asks(&mut owner, Some(5)).expect("a page");
    let connection = CONNECTION;
    assert!(!owner.pubsub.connections.discovery_unfinished(connection));
    apply(&mut owner, Input::ConnectionClosed { connection });
    resume(&mut owner, ConnectionGeneration::new(12));
    let effects = apply(&mut owner, live(1));
    assert_eq!(sent_and_dropped(&mut owner, effects), (vec![], vec![]));
    assert!(!owner.has_ready_work(TARGET), "the lane opens");
    asked.answered(&mut owner, served(0, true));
    let (read, _) = scan(&mut owner);
    page(&mut owner, read, &[], None);
    let effects = apply(&mut owner, Input::WorkAvailable { session: TARGET });
    assert_eq!(sent_and_dropped(&mut owner, effects), (vec![1], vec![]));
}

/// The store may have committed the SUBSCRIBE of a replay before the owner
/// learns it. A read that stops at the frontier of this replay has not passed
/// a row stored at QoS 0 behind it: the live messages wait for the next read.
#[test]
fn a_read_that_a_replay_stops_opens_no_lane() {
    let mut owner = claimable(world());
    let settings = Input::ConnectionSettings {
        connection: PUBLISHER,
        receive_maximum: 8,
        maximum_packet_size: 65_536,
    };
    assert!(apply(&mut owner, settings).is_empty());
    message_clock(&mut owner, 10);
    owner.hold_qos0(TARGET, true);
    let effects = apply(&mut owner, live(1));
    assert_eq!(sent_and_dropped(&mut owner, effects), (vec![], vec![]));
    for (frontier, opens) in [(Some(5), false), (None, true)] {
        owner.mark_session_dirty(TARGET, true);
        let (read, _) = scan(&mut owner);
        page(&mut owner, read, &[], frontier);
        assert_eq!(owner.has_ready_work(TARGET), opens, "{frontier:?}");
    }
    let effects = apply(&mut owner, Input::WorkAvailable { session: TARGET });
    assert_eq!(sent_and_dropped(&mut owner, effects), (vec![1], vec![]));
}

/// A page answered after its replay has ended, or has started again, says
/// nothing of the one under way: only the cut-off tells them apart.
#[test]
fn a_late_page_leaves_the_replay_that_follows_it() {
    for outcome in [
        served(1, true),
        served(1, false),
        refused(RejectReason::PreconditionFailed),
    ] {
        let mut owner = replaying(&[(b"a", 5)]);
        let late = asks(&mut owner, Some(5)).expect("a page");
        change(&mut owner, subscribe(&[(b"a", 0)]), Some(9));
        assert!(asks(&mut owner, Some(9)).is_none(), "one at a time");
        late.answered(&mut owner, outcome);
        assert_eq!(replays(&owner), [(9, bytes(b"a"))]);
        let asked = asks(&mut owner, Some(9)).expect("the page of the new one");
        assert_eq!(asked.replay(), (9, bytes(b"a")));

        let mut owner = replaying(&[(b"a", 5)]);
        let late = asks(&mut owner, Some(5)).expect("a page");
        change(&mut owner, unsubscribe(b"a"), None);
        late.answered(&mut owner, outcome);
        assert!(!owner.replaying(TARGET));
        assert!(asks(&mut owner, None).is_none());
    }
}

/// The store has no such replay any more: the target asks no further, and
/// reads what the replay hid.
#[test]
fn a_replay_the_store_has_ended_is_forgotten() {
    let mut owner = replaying(&[(b"a", 5)]);
    let asked = asks(&mut owner, Some(5)).expect("a page");
    asked.answered(&mut owner, refused(RejectReason::PreconditionFailed));
    assert!(!owner.replaying(TARGET));
    assert!(settings(&owner).rescan_needed);
}

/// The store refuses a page as well when the session has changed since it was
/// asked. The replay goes on, with the new revision.
#[test]
fn a_page_of_an_older_session_revision_is_asked_again() {
    let mut owner = replaying(&[(b"a", 5)]);
    let asked = asks(&mut owner, Some(5)).expect("a page");
    owner.sessions.as_mut_slice()[0].revision = Revision::new(2);
    asked.answered(&mut owner, refused(RejectReason::PreconditionFailed));
    let again = asks(&mut owner, Some(5)).expect("the page again");
    assert_eq!(again.replay(), asked.replay());
    assert_eq!(again.page().session_revision, Revision::new(2));
}

/// The refusal comes before the answer that ends or changes the session: it
/// does not tell which of the two has failed, so the replay stays.
#[test]
fn a_page_refused_while_the_session_changes_ends_nothing() {
    let mut owner = replaying(&[(b"a", 5)]);
    let asked = asks(&mut owner, Some(5)).expect("a page");
    let _ = apply(
        &mut owner,
        Input::EndSession {
            connection: ConnectionKey {
                session: TARGET,
                generation: CONNECTION,
            },
            opened_by: None,
            reason: crate::contract::session::SessionEndReason::Disconnect,
        },
    );
    assert!(owner.session_is_changing(TARGET));
    asked.answered(&mut owner, refused(RejectReason::PreconditionFailed));
    assert!(owner.replaying(TARGET));
}

/// A page without an answer may have been committed, and have been the last.
/// Its outcome is asked for, across a disconnection, before another page is.
#[test]
fn a_page_without_an_answer_is_resolved_first() {
    let mut owner = replaying(&[(b"a", 5)]);
    let asked = asks(&mut owner, Some(5)).expect("a page");
    let armed = asked.answered(&mut owner, StoreOutcome::PendingOrUnknown);
    assert!(armed.is_empty(), "its deadline is armed already");
    let closed = Input::ConnectionClosed {
        connection: CONNECTION,
    };
    let _ = apply(&mut owner, closed);
    resume(&mut owner, ConnectionGeneration::new(11));
    assert!(asks(&mut owner, Some(5)).is_none());

    let operation = asked.command.recipe.operation();
    let page = owner.replays.page(operation).unwrap();
    let token = page.in_flight.deadline().unwrap();
    assert!(owner.deadline_is_live(token));
    let now = crate::contract::ids::LogicalTime::new(10);
    let effects = apply(&mut owner, Input::Deadline { token, now });
    let (
        resolution,
        Effect::ResolveAndFence {
            operation: asked_again,
        },
    ) = effects[0]
    else {
        panic!("{effects:?}");
    };
    assert_eq!(asked_again, operation);
    assert!(!owner.deadline_is_live(token));
    asked.answered_as(&mut owner, resolution, served(1, false));
    let next = asks(&mut owner, Some(5)).expect("the page after it");
    assert!(next.page().first_publication > asked.page().first_publication);
}

/// The page of a session that ends stays until its outcome is known, and
/// changes nothing then.
#[test]
fn a_page_outlives_its_session() {
    let mut owner = replaying(&[(b"a", 5)]);
    let asked = asks(&mut owner, Some(5)).expect("a page");
    owner.retire_session(TARGET).unwrap();
    assert_eq!(owner.session_status().retired_flights, 1);
    asked.answered(&mut owner, served(1, true));
    assert_eq!(owner.session_status().retired_flights, 0);
    assert!(!owner.replaying(TARGET) && !owner.has_ready_work(TARGET));
}

/// A replay with its next page to ask for, `copies` of the ones before being
/// in memory, still to be sent.
fn with_copies(copies: u64, expiry: Option<MessageExpiry>) -> Owner {
    let mut owner = replaying_in(world_with_exchanges(64), &[(b"a", 5)]);
    let (read, _) = scan(&mut owner);
    page(&mut owner, read, &[], Some(5));
    hold_copies(&mut owner, copies, expiry);
    owner
}

fn hold_copies(owner: &mut Owner, copies: u64, expiry: Option<MessageExpiry>) {
    for seq in 1..=copies {
        let place = at(5, stored(seq));
        let revision = Revision::new(1);
        let mut row = Delivery::metadata(place, TARGET, revision, Qos::AtLeastOnce, None);
        row.cause = DeliveryCause::RetainedReplay;
        row.expiry = expiry.map(alloc::boxed::Box::new);
        row.topic = Some(bytes(b"a"));
        row.payload = Some(bytes(b"1"));
        owner.pubsub.deliveries.push(row).unwrap();
    }
}

/// The target claims a copy, sends it and has it acknowledged.
fn deliver_one(owner: &mut Owner) {
    let effects = apply(owner, Input::WorkAvailable { session: TARGET });
    let (effect, command) = persisted(effects);
    let effects = known(owner, effect, &command);
    let Some((_, Effect::EmitPublish { packet_id, .. })) = effects.first() else {
        panic!("{effects:?}");
    };
    let acknowledged = Input::Packet {
        connection: CONNECTION,
        ingress_order: 1,
        packet: InboundPacket::Puback {
            packet_id: *packet_id,
            reason: 0,
        },
    };
    let (effect, command) = persisted(apply(owner, acknowledged));
    let _ = known(owner, effect, &command);
}

/// The next page waits until fewer than 32 copies are left to send, those sent
/// and not acknowledged included. The one that makes it 31 names the target.
#[test]
fn a_page_waits_until_few_copies_are_left() {
    assert_eq!(
        with_copies(31, None).replay_page_due(TARGET),
        Some(PAGE_SIZE)
    );
    let mut owner = with_copies(32, None);
    assert_eq!(owner.replay_page_due(TARGET), None);
    deliver_one(&mut owner);
    assert!(reported_ready(&owner, TARGET));
    assert_eq!(owner.replay_page_due(TARGET), Some(PAGE_SIZE));
}

const FULL: RejectReason = RejectReason::CapacityExceeded(Resource::References);

/// The store has no room for a page. It takes one copy, whoever fills it, once
/// the target has none left to send; before, it would refuse it again.
#[test]
fn a_refused_page_is_asked_again_with_one_copy() {
    let mut owner = with_copies(2, None);
    let effects = apply(&mut owner, Input::WorkAvailable { session: TARGET });
    let (effect, command) = persisted(effects);
    Asked { effect, command }.answered(&mut owner, refused(FULL));
    for _ in 0..2 {
        assert_eq!(owner.replay_page_due(TARGET), None);
        deliver_one(&mut owner);
    }
    assert!(reported_ready(&owner, TARGET));
    let asked = asks(&mut owner, Some(5)).expect("a page");
    assert_eq!(asked.page().limit, 1);
}

/// A copy that expires leaves the owner at once, and the store later, which
/// takes no other for the target until then. The target asks for its page when
/// the store says that it has removed the copy, not before: it would be refused
/// again and again. That may be said before the refusal is known.
#[test]
fn a_page_waits_until_an_expired_copy_is_removed() {
    let removed = ExpiredDelivery {
        delivery: stored(1),
        target: TARGET,
        payload_len: 1,
        qos: Qos::AtLeastOnce,
    };
    let removal = || Input::MessagesExpired {
        deliveries: BoundedVec::from_slice(&[removed], 1).unwrap(),
    };
    for said_before in [false, true] {
        let expiry = MessageExpiry {
            observed: message_time(10),
            interval: 60,
        };
        let mut owner = with_copies(1, Some(expiry));
        let asked = asks(&mut owner, Some(5)).expect("a page");
        asked.answered(&mut owner, refused(FULL));
        assert_eq!(owner.replay_page_due(TARGET), None);
        message_clock(&mut owner, 80);
        assert_eq!(owner.pubsub.deliveries.len(), 0);

        let asked = asks(&mut owner, Some(5)).expect("a page of one");
        assert_eq!(asked.page().limit, 1);
        if said_before {
            apply(&mut owner, removal());
        }
        asked.answered(&mut owner, refused(FULL));
        if !said_before {
            assert!(asks(&mut owner, Some(5)).is_none());
            apply(&mut owner, removal());
        }
        assert!(reported_ready(&owner, TARGET));
        let asked = asks(&mut owner, Some(5)).expect("the page again");
        assert_eq!(asked.page().limit, 1);
    }
}

/// A copy that was claimed, and expired before it was sent, is not let go: the
/// page waits for its end.
#[test]
fn a_claimed_copy_that_expires_is_still_a_copy() {
    let expiry = MessageExpiry {
        observed: message_time(10),
        interval: 60,
    };
    let mut row = Delivery::metadata(
        at(5, stored(1)),
        TARGET,
        Revision::new(1),
        Qos::AtLeastOnce,
        Some(DeliveryClaim {
            operation: operation(100),
            packet_id: OutboundPacketId::new(1).unwrap(),
            await_pubcomp: false,
        }),
    );
    row.cause = DeliveryCause::RetainedReplay;
    row.expiry = Some(alloc::boxed::Box::new(expiry));
    let mut owner = with_copies(0, None);
    owner.pubsub.deliveries.push(row).unwrap();
    message_clock(&mut owner, 80);
    assert!((owner.pubsub.deliveries).has_more_copies_than(0, TARGET));
}

/// In a store that stays full, one page in 65 is refused: the owner tries a
/// whole one again only after as many copies as it would have held.
#[test]
fn a_full_store_refuses_few_pages() {
    let mut owner = replaying(&[(b"a", 5)]);
    let (mut copies, mut refusals) = (0, 0);
    while let Some(asked) = asks(&mut owner, Some(5)) {
        let outcome = if asked.page().limit > 1 {
            refusals += 1;
            assert!(refusals <= 4, "a refused page is asked for again");
            refused(FULL)
        } else {
            copies += 1;
            served(1, copies == 200)
        };
        asked.answered(&mut owner, outcome);
    }
    assert_eq!((copies, refusals), (200, 4));
}

/// A copy recovered while it awaits its PUBCOMP needs no bytes, so no read
/// brings it back. It is still one of the copies left.
#[test]
fn a_recovered_copy_is_still_a_copy() {
    let claim = DeliveryClaim {
        operation: OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(4),
            OperationSeq::new(1),
        ),
        packet_id: OutboundPacketId::new(1).unwrap(),
        await_pubcomp: true,
    };
    let fact = RecoveredFact::OutboundDelivery {
        delivery: delivery(0),
        target: TARGET,
        target_revision: Revision::new(1),
        qos: Qos::ExactlyOnce,
        claim: Some(claim),
        expiry: None,
        cause: DeliveryCause::RetainedReplay,
        order_rev: Revision::new(5),
    };
    let owner = world_recovered(8, &[fact]);
    assert!((owner.pubsub.deliveries).has_more_copies_than(0, TARGET));
}

/// With no receipt left for new work the target does the rest of its work, and
/// asks for its page once a collection has given one back: nothing of its own
/// would tell it.
#[test]
fn a_page_waits_for_a_receipt() {
    let mut owner = world();
    message_register_receipts(&mut owner);
    let mut owner = replaying_in(owner, &[(b"a", 5)]);
    owner.receipts.test_fill_window(usize::MAX);
    let window = crate::contract::receipts::RECEIPT_WINDOW as u64;
    owner.counters.operation = Some(OperationSeq::new(window + 1));
    assert!(asks(&mut owner, Some(5)).is_none());

    let mut collections = 0;
    while !owner.has_ready_work(TARGET) {
        message_register_receipts(&mut owner);
        collections += 1;
        assert!(collections < 8);
    }
    assert!(reported_ready(&owner, TARGET));
    assert!(asks(&mut owner, Some(5)).is_some());
}

/// An owner whose deliveries are those of shards, the target having the replay
/// of `a` under way.
fn with_shards() -> Owner {
    let mut owner = world();
    owner.enable_delegated_deliveries();
    let mut owner = replaying_in(owner, &[(b"a", 5)]);
    gives_room(&mut owner, 31);
    owner
}

/// The shard of the target is told once to give the room back when it has at
/// most `most_left` copies, and gives it. Until then no page is asked.
fn gives_room(owner: &mut Owner, most_left: usize) {
    assert!(asks(owner, None).is_none());
    // It has not been told yet: this is not its answer.
    owner.replay_room_given(TARGET);
    assert!(asks(owner, None).is_none());
    assert_eq!(owner.take_replay_room_request(TARGET), Some(most_left));
    assert_eq!(owner.take_replay_room_request(TARGET), None);
    assert!(asks(owner, None).is_none());
    owner.replay_room_given(TARGET);
}

/// With shards, one page is asked for each room that the shard gives back,
/// whatever became of the page before. The outcome names the target, or the
/// shard would not be told.
#[test]
fn a_page_waits_for_the_room_of_the_shard() {
    let mut owner = with_shards();
    let steps = [
        (64, served(64, false), Some(31)),
        (64, refused(FULL), Some(0)),
        (1, served(1, false), Some(0)),
        (1, refused(RejectReason::Fenced), Some(0)),
        // The next replay asks for the room.
        (1, served(1, true), None),
    ];
    for (limit, outcome, most_left) in steps {
        let asked = asks(&mut owner, None).expect("a page");
        assert_eq!(asked.page().limit, limit);
        asked.answered(&mut owner, outcome);
        assert!(reported_ready(&owner, TARGET));
        match most_left {
            Some(most_left) => gives_room(&mut owner, most_left),
            None => assert_eq!(owner.take_replay_room_request(TARGET), None),
        }
    }
    assert!(!owner.replaying(TARGET));
}

/// A session comes back in the middle of a replay, whose next page waits until
/// the shard is told of the connection: the attach wakes it.
#[test]
fn a_page_waits_for_the_attach_of_its_connection() {
    let mut owner = with_shards();
    let connection = CONNECTION;
    apply(&mut owner, Input::ConnectionClosed { connection });
    let generation = ConnectionGeneration::new(11);
    resume(&mut owner, generation);
    assert!(asks(&mut owner, None).is_none());
    owner.shard_attached(ConnectionKey {
        session: TARGET,
        generation,
    });
    assert!(asks(&mut owner, None).is_some());
}

/// The shard of a session is told when a replay starts, so that the live
/// messages at QoS 0 wait, and when it ends: the copies that a read begun
/// before did not show may be there. A page between the two tells it nothing.
#[test]
fn a_shard_is_told_when_a_replay_starts_and_ends() {
    let mut owner = with_shards();
    let told = |owner: &mut Owner| {
        let mut told = owner.pubsub.qos0_holds_told.drain(..);
        told.any(|(session, stored, _)| session == TARGET && stored)
    };
    assert!(told(&mut owner));
    for exhausted in [false, true] {
        let asked = asks(&mut owner, None).expect("a page");
        asked.answered(&mut owner, served(1, exhausted));
        assert_eq!(told(&mut owner), exhausted);
        if !exhausted {
            gives_room(&mut owner, 31);
        }
    }
}

/// A replay that an UNSUBSCRIBE ends hides no message any more: the step names
/// the session, or its shard would not read them. A SUBSCRIBE that starts one
/// again does not name it: the shard would send before the SUBACK.
#[test]
fn an_unsubscribe_that_ends_a_replay_names_the_session() {
    let mut owner = world();
    owner.enable_delegated_deliveries();
    let mut owner = replaying_in(owner, &[(b"a", 5), (b"b", 9)]);
    change(&mut owner, subscribe(&[(b"a", 0)]), Some(12));
    assert!(!reported_ready(&owner, TARGET));
    for filter in [b"a", b"b"] {
        change(&mut owner, unsubscribe(filter), None);
        assert!(reported_ready(&owner, TARGET));
    }
    assert!(!owner.replaying(TARGET));
}

/// The last page of a replay has copies too: the first page of the next one
/// waits for them. It is so for the first replay after a restart, which does
/// not know whether there are any. A replay that starts while a page of another
/// is under way waits for its answer first, whatever it is, then for the copies.
#[test]
fn a_new_replay_waits_for_the_room_of_the_last_one() {
    let over = refused(RejectReason::PreconditionFailed);
    for late in [None, Some(served(64, false)), Some(over)] {
        let mut owner = with_shards();
        let asked = asks(&mut owner, None).expect("a page");
        if let Some(outcome) = late {
            change(&mut owner, unsubscribe(b"a"), None);
            change(&mut owner, subscribe(&[(b"b", 0)]), Some(9));
            assert_eq!(owner.take_replay_room_request(TARGET), None);
            asked.answered(&mut owner, outcome);
        } else {
            asked.answered(&mut owner, served(64, true));
            change(&mut owner, subscribe(&[(b"b", 0)]), Some(9));
        }
        gives_room(&mut owner, 31);
        let asked = asks(&mut owner, None).expect("a page");
        assert_eq!(asked.replay(), (9, bytes(b"b")));
    }
}

/// A replay that starts while the shard has the room asks for no other: there
/// is one, and the next page is asked once it is given back.
#[test]
fn a_replay_that_starts_asks_for_no_second_room() {
    let mut owner = with_shards();
    let asked = asks(&mut owner, None).expect("a page");
    asked.answered(&mut owner, served(64, false));
    assert_eq!(owner.take_replay_room_request(TARGET), Some(31));
    change(&mut owner, subscribe(&[(b"b", 0)]), Some(9));
    assert_eq!(owner.take_replay_room_request(TARGET), None);
    assert!(asks(&mut owner, None).is_none());
    owner.replay_room_given(TARGET);
    assert!(asks(&mut owner, None).is_some());
}

/// A replay that goes on after a restart waits for the copies left of its last
/// page, like a new one.
#[test]
fn a_recovered_replay_waits_for_its_shard() {
    for shards in [false, true] {
        let (mut owner, facts) = with_replays(&[b"a"], &[(3, b"a")]);
        if shards {
            owner.enable_delegated_deliveries();
        }
        assert!(apply(&mut owner, facts).is_empty());
        let request = owner.take_replay_room_request(TARGET);
        assert_eq!(request, shards.then_some(31));
    }
}

/// The room of a session that has ended goes with it, on both sides, and the
/// outcome of its last page brings none back.
#[test]
fn a_room_does_not_outlive_its_session() {
    let mut owner = with_shards();
    let asked = asks(&mut owner, None).expect("a page");
    owner.retire_session(TARGET).unwrap();
    asked.answered(&mut owner, served(64, false));
    assert_eq!(owner.take_replay_room_request(TARGET), None);

    let mut shard = world();
    shard.shard_request_replay_room(TARGET, 0);
    shard.shard_retire_session(TARGET).unwrap();
    assert!(shard.replays.has_no_room());
}

/// A shard gives the room back once a read begun after it was told has ended
/// and few enough copies are left: 31, or none if the store was full. The
/// step that comes to it names the session. It is given once.
#[test]
fn a_shard_gives_the_room_when_few_copies_are_left() {
    for most_left in [31, 0] {
        let mut shard = world_with_exchanges(64);
        message_clock(&mut shard, 10);
        let (before, _) = scan(&mut shard);
        shard.shard_request_replay_room(TARGET, most_left);
        shard.shard_notify_dirty(TARGET, true);
        // This read began before the copies were stored.
        page(&mut shard, before, &[], None);
        assert!(!shard.shard_take_replay_room(TARGET));
        let (read, _) = scan(&mut shard);
        assert!(!shard.shard_take_replay_room(TARGET));
        page(&mut shard, read, &[], Some(5));
        hold_copies(&mut shard, most_left as u64 + 1, None);
        assert!(!shard.shard_take_replay_room(TARGET));
        deliver_one(&mut shard);
        assert!(reported_ready(&shard, TARGET));
        assert!(shard.shard_take_replay_room(TARGET));
        assert!(!shard.shard_take_replay_room(TARGET));
    }
}

/// However the last copy leaves, the step names the session: its shard has the
/// room to give back, and nothing else may come to say so. One sent at QoS 0
/// leaves when it is written.
#[test]
fn a_shard_gives_the_room_however_the_last_copy_leaves() {
    let expiry = MessageExpiry {
        observed: message_time(10),
        interval: 60,
    };
    for end in ["sent", "expired", "removed", "refused"] {
        let mut shard = world_with_exchanges(64);
        message_clock(&mut shard, 10);
        shard.shard_request_replay_room(TARGET, 0);
        shard.shard_notify_dirty(TARGET, true);
        let (read, _) = scan(&mut shard);
        let last = WorkItem {
            qos: match end {
                "sent" => Qos::AtMostOnce,
                _ => Qos::AtLeastOnce,
            },
            expiry: Some(expiry),
            ..copy(at(5, stored(1)))
        };
        page(&mut shard, read, core::slice::from_ref(&last), None);
        assert!(!shard.shard_take_replay_room(TARGET), "{end}");
        match end {
            "expired" => message_clock(&mut shard, 80),
            "removed" => {
                let removed = ExpiredDelivery {
                    delivery: stored(1),
                    target: TARGET,
                    payload_len: 1,
                    qos: last.qos,
                };
                let deliveries = BoundedVec::from_slice(&[removed], 1).unwrap();
                let _ = apply(&mut shard, Input::MessagesExpired { deliveries });
            }
            _ => {
                let turn = Input::WorkAvailable { session: TARGET };
                let (effect, command) = persisted(apply(&mut shard, turn));
                assert!(!shard.shard_take_replay_room(TARGET), "{end}");
                if end == "sent" {
                    let effects = known(&mut shard, effect, &command);
                    let [(frame, Effect::EmitQos0 { connection, .. })] = effects[..] else {
                        panic!("{effects:?}");
                    };
                    assert!(!shard.shard_take_replay_room(TARGET), "{end}");
                    let written = FrameProgress::Written {
                        confirmed: 5,
                        total: 5,
                    };
                    let _ = message_progress(&mut shard, frame, connection, written);
                } else {
                    message_clock(&mut shard, 80);
                    assert!(!shard.shard_take_replay_room(TARGET), "{end}");
                    let gone = Input::StoreResult {
                        effect,
                        operation: command.recipe.operation(),
                        reply: StoreReply::Outcome(refused(RejectReason::PreconditionFailed)),
                    };
                    let _ = apply(&mut shard, gone);
                }
            }
        }
        assert!(reported_ready(&shard, TARGET), "{end}");
        assert!(shard.shard_take_replay_room(TARGET), "{end}");
    }
}
