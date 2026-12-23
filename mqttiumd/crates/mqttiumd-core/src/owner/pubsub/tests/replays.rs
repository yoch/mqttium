//! Retained replays that come in pages (`Owner::replays`).
use super::order::{at, claimable, is_claimed, item, persisted, publish, scan, stored};
use super::*;
use crate::contract::pubsub::{FilterList, SubscriptionFilter, SubscriptionOptions};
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
        let effects = apply(owner, Input::WorkAvailable { session: TARGET });
        let (effect, value) = effects
            .into_iter()
            .next()
            .expect("ready work does something");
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
    let mut owner = world();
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
/// has read. The end of a replay shows what was committed since it started: it
/// too is read from the first row, though its page holds nothing.
#[test]
fn the_end_of_a_stream_reads_from_the_start() {
    let mut owner = replaying(&[(b"a", 5)]);
    for (messages, exhausted, reads) in [(1, false, true), (0, false, false), (0, true, true)] {
        let asked = asks(&mut owner, Some(5)).expect("a page");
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
