//! The retained replays served in pages. A store given to these checks lets a
//! SUBSCRIBE serve itself what `InlineBounds::FORMAT` allows.
use super::conformance::{World, budget_for, operation_id, publication_id};
use super::durable::*;
use super::ownership_conformance::DenyTopic;
use super::retained_conformance::expiry::{at, clock, retained_value};
use super::retained_conformance::{admitted, bytes, commit, consume, frozen, limits, subscribe};
use mqttiumd_contract::capacity::{BoundedVec, References, Resource};
use mqttiumd_contract::command::{Command, DeliveryCause, Recipe, UpdateSubscriptions};
use mqttiumd_contract::effects::RecoveredFact;
use mqttiumd_contract::ids::{Revision, SessionId, StoreIncarnation};
use mqttiumd_contract::message_expiry::MessageTime;
use mqttiumd_contract::outcome::{CommitFacts, RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::Qos;
use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions};
use mqttiumd_contract::replay_page::{PAGE_SIZE, ReplayPage};

type Make<'a, S> = &'a dyn Fn(StoreIncarnation, Limits) -> S;

/// The options of a subscription that changes and asks for no replay.
const NO_REPLAY: u8 = 2 << 4;

/// What a page answered.
#[derive(PartialEq, Eq, Debug)]
struct Served {
    served: u32,
    replayed: u32,
    exhausted: bool,
}

struct Replays<S> {
    w: World<S>,
    seq: u64,
    now: MessageTime,
}

impl<S: DurableStore> Replays<S> {
    fn new(make: Make<'_, S>, limits: Limits) -> Self {
        let mut w = World::with_limits(make, limits);
        clock(&mut w.store, at(0));
        Self {
            w,
            seq: 0,
            now: at(0),
        }
    }

    /// The number of a command, and of the message it brings.
    fn next(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn state(&self) -> DurableState {
        self.w.store.snapshot().expect("healthy durable snapshot")
    }

    fn retain(&mut self, topic: &[u8], targets: &[SessionId]) {
        let seq = self.next();
        let command = admitted(&self.w, seq, topic, b"value", Qos::AtLeastOnce, targets);
        commit(&mut self.w.store, &command);
    }

    /// Has the messages of `session` take the room that is left in the part of
    /// `resource` that messages have, `most`.
    fn fill(&mut self, session: SessionId, resource: Resource, most: u64) {
        let held = |r: &Self| match resource {
            Resource::References => r.state().accounts.references.get(),
            _ => r.state().accounts.message_share(),
        };
        let mut admit = |r: &mut Self, payload: usize| {
            let seq = r.next();
            r.w.route_revision = r.state().route_revision;
            let live =
                r.w.admission(seq, seq as u16, &vec![0; payload], &[session]);
            commit(&mut r.w.store, &live);
        };
        if resource == Resource::References {
            while held(self) < most {
                admit(self, 1);
            }
        } else {
            let before = held(self);
            admit(self, 1);
            let with_none = held(self) - before - 1;
            let left = most - held(self) - with_none;
            admit(self, usize::try_from(left).expect("a payload"));
        }
        assert_eq!(held(self), most);
    }

    /// Retains `count` topics below `parent`, and gives their names.
    fn retain_below(&mut self, parent: &str, count: usize) -> Vec<Vec<u8>> {
        let topics: Vec<_> = (0..count)
            .map(|number| format!("{parent}/{number:03}").into_bytes())
            .collect();
        for topic in &topics {
            self.retain(topic, &[]);
        }
        topics
    }

    /// Subscribes, and gives the cut-off of the replays it starts.
    fn subscribe(&mut self, session: SessionId, filters: &[(&[u8], Qos, u8)]) -> Option<Revision> {
        let seq = self.next();
        let command = subscribe(&self.w, seq, session, seq * 1_000_000, filters);
        let facts = commit(&mut self.w.store, &command);
        let CommitFacts::SubscriptionsChanged { cutoff_rev, .. } = facts else {
            panic!("not a subscription change: {facts:?}");
        };
        let state = self.state();
        assert!(cutoff_rev.is_none_or(|cutoff| cutoff.get() == state.revision));
        cutoff_rev
    }

    fn unsubscribe(&mut self, session: SessionId, filter: &[u8]) {
        let seq = self.next();
        let removal = GrantedSubscriptionChange {
            topic: bytes(filter),
            granted: None,
            options: SubscriptionOptions::DEFAULT,
        };
        let update = Recipe::UpdateSubscriptions(UpdateSubscriptions {
            operation: operation_id(self.w.epoch, seq),
            session,
            session_revision: Revision::new(1),
            route_revision: self.state().route_revision,
            changes: BoundedVec::from_slice(&[removal], 1).expect("one change"),
        });
        commit(&mut self.w.store, &frozen(update, None));
    }

    fn page(&mut self, session: SessionId, filter: &[u8], cutoff: Revision, limit: u16) -> Command {
        let seq = self.next();
        self.page_from(session, filter, cutoff, limit, seq * 1_000_000)
    }

    fn page_from(
        &mut self,
        session: SessionId,
        filter: &[u8],
        cutoff: Revision,
        limit: u16,
        first: u64,
    ) -> Command {
        let seq = self.next();
        let page = Recipe::ReplayPage(ReplayPage {
            operation: operation_id(self.w.epoch, seq),
            session,
            session_revision: Revision::new(1),
            filter: bytes(filter),
            expected_cutoff_rev: cutoff,
            first_publication: publication_id(self.w.epoch, first),
            limit,
            observed: self.now,
        });
        frozen(page, None)
    }

    fn serve(&mut self, page: &Command) -> Result<Served, RejectReason> {
        match self.w.store.apply(page).reply() {
            StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::ReplayPageServed {
                served,
                replayed,
                exhausted,
                ..
            })) => Ok(Served {
                served,
                replayed,
                exhausted,
            }),
            StoreReply::Outcome(StoreOutcome::RejectedCertain(reason)) => Err(reason),
            other => panic!("not a decision on a page: {other:?}"),
        }
    }

    /// The replay of `session` that is served next: that of the lowest
    /// cut-off.
    fn next_replay(&self, session: SessionId) -> Option<(Vec<u8>, Revision)> {
        let streams = self.state().replay_streams;
        streams
            .into_iter()
            .filter(|((of, _), _)| *of == session)
            .map(|((_, filter), stream)| (filter, stream.cutoff_rev))
            .min_by_key(|(filter, cutoff)| (*cutoff, filter.clone()))
    }

    /// The topics that `session` has to send, in order, each with whether it
    /// is a replay. Those replayed at QoS 0 are sent.
    fn send(&mut self, session: SessionId) -> Vec<(Vec<u8>, bool)> {
        let frontier = self.next_replay(session).map(|(_, cutoff)| cutoff);
        let mut sent = Vec::new();
        let mut after = None;
        loop {
            let page = self.w.store.read_work(session, after, 16).expect("work");
            assert_eq!(page.frontier, frontier);
            for item in page.items.as_slice() {
                assert!(frontier.is_none_or(|frontier| item.order_rev <= frontier));
                let replay = item.cause == DeliveryCause::RetainedReplay;
                assert_eq!(item.retain, replay);
                sent.push((item.topic.as_slice().to_vec(), replay));
                if replay && item.qos == Qos::AtMostOnce {
                    let seq = self.next();
                    consume(&mut self.w, seq, item.delivery, session);
                }
            }
            after = page.next;
            if after.is_none() {
                return sent;
            }
        }
    }

    /// Serves and sends every replay of `session`, a page at a time, as their
    /// owner does: the lowest cut-off first, and one message alone when the
    /// store has no room for more.
    fn serve_all(&mut self, session: SessionId) -> Vec<Vec<u8>> {
        let mut sent = Vec::new();
        let mut limit = PAGE_SIZE;
        while let Some((filter, cutoff)) = self.next_replay(session) {
            let page = self.page(session, &filter, cutoff, limit);
            limit = match self.serve(&page) {
                Ok(_) => PAGE_SIZE,
                Err(RejectReason::CapacityExceeded(_)) if limit > 1 => 1,
                Err(reason) => panic!("the replay of {filter:?} does not end: {reason:?}"),
            };
            let copies = self.send(session).into_iter().filter(|(_, replay)| *replay);
            sent.extend(copies.map(|(topic, _)| topic));
        }
        sent
    }
}

fn roomy() -> Limits {
    Limits {
        references: References::new(4_096),
        ..limits()
    }
}

/// A replay of more than 64 messages comes in pages, in the order of the
/// levels of the topics, before every message committed after its SUBSCRIBE,
/// and goes on after a restart. A value retained since comes once, as the
/// message it is.
pub fn a_large_replay_comes_in_pages<S: DurableStore>(make: Make<'_, S>, reopen: &dyn Fn(S) -> S) {
    let mut r = Replays::new(make, roomy());
    let b = r.w.b;
    let mut topics = r.retain_below("a/c", 150);
    for topic in ["a", "a/b", "a!", "z"] {
        r.retain(topic.as_bytes(), &[]);
        topics.push(topic.into());
    }
    topics.sort_by(|a, b| a.split(|c| *c == b'/').cmp(b.split(|c| *c == b'/')));
    let cutoff = r
        .subscribe(b, &[(b"#", Qos::AtMostOnce, 0)])
        .expect("pages");
    assert!(r.state().obligations.is_empty());
    r.retain(b"a/b", &[b]);
    r.retain(b"a/new", &[]);
    topics.retain(|topic| topic != b"a/b");

    let mut replayed = Vec::new();
    for (served, exhausted) in [(64, false), (64, false), (25, true)] {
        let page = r.page(b, b"#", cutoff, PAGE_SIZE);
        assert_eq!(
            r.serve(&page),
            Ok(Served {
                served,
                replayed: 0,
                exhausted
            })
        );
        let Replays { w, seq, now } = r;
        let store = reopen(w.store);
        r = Replays {
            w: World { store, ..w },
            seq,
            now,
        };
        let state = r.state();
        for obligation in state.obligations.values() {
            assert!(
                obligation.cause != DeliveryCause::RetainedReplay || obligation.order_rev == cutoff
            );
        }
        let mut sent = r.send(b);
        if exhausted {
            assert_eq!(sent.pop(), Some((b"a/b".to_vec(), false)));
        }
        assert!(sent.iter().all(|(_, replay)| *replay));
        replayed.extend(sent.into_iter().map(|(topic, _)| topic));
    }
    assert!(r.state().replay_streams.is_empty());
    assert_eq!(replayed, topics);
}

/// A page serves the replay it was asked for: not one that has ended, nor one
/// that a later SUBSCRIBE has started again from its first topic. A repeated
/// page answers the same, and a refused one keeps its identities.
pub fn a_page_serves_the_replay_it_was_asked_for<S: DurableStore>(make: Make<'_, S>) {
    let failed = Err(RejectReason::PreconditionFailed);
    let mut r = Replays::new(make, roomy());
    let b = r.w.b;
    let topics = r.retain_below("a", 70);
    let first = r
        .subscribe(b, &[(b"a/#", Qos::AtMostOnce, 0)])
        .expect("pages");
    let page = r.page(b, b"a/#", first, 10);
    let answer = r.serve(&page);
    assert!(answer.as_ref().is_ok_and(|page| page.served == 10));
    let once = r.state();
    assert_eq!(r.serve(&page), answer);
    assert_eq!(r.state(), once);
    assert_eq!(r.send(b).len(), 10);

    let second = r
        .subscribe(b, &[(b"a/#", Qos::AtMostOnce, 0)])
        .expect("pages");
    assert!(second > first);
    let stream = |after_topic| ReplayStreamRecord {
        cutoff_rev: second,
        after_topic,
    };
    let key = (b, b"a/#".to_vec());
    assert_eq!(r.state().replay_streams[&key], stream(None));
    let stale = r.page_from(b, b"a/#", first, 10, 500);
    assert_eq!(r.serve(&stale), failed);
    assert_eq!(r.state().replay_streams[&key], stream(None));
    for (first, taken) in [(491, true), (509, true), (519, false)] {
        let page = r.page_from(b, b"a/#", second, 10, first);
        assert_eq!(r.serve(&page).is_err(), taken, "{first}");
    }
    let last = Some(topics[9].clone());
    assert_eq!(r.state().replay_streams[&key], stream(last));
    let other = r.page(b, b"a/+", second, 10);
    assert_eq!(r.serve(&other), failed);

    let late = r.page(b, b"a/#", second, 10);
    r.unsubscribe(b, b"a/#");
    assert!(r.state().replay_streams.is_empty());
    assert_eq!(r.serve(&late), failed);
    assert_eq!(r.send(b).len(), 10);
}

/// A small SUBSCRIBE during a replay is served after it: its messages would
/// wait in the store for the end of that replay, which waits itself, on a full
/// store, until there is none to send.
pub fn a_small_subscription_during_a_replay_comes_after_it<S: DurableStore>(make: Make<'_, S>) {
    for (small, full) in [(40, false), (1, false), (40, true), (1, true)] {
        let held = 70 + small as u64;
        let references = if full { budget_for(held) } else { 4_096 };
        let mut r = Replays::new(
            make,
            Limits {
                references: References::new(references),
                ..limits()
            },
        );
        let b = r.w.b;
        let mut topics = r.retain_below("large", 70);
        topics.extend(r.retain_below("small", small));
        let large = r.subscribe(b, &[(b"large/#", Qos::AtMostOnce, 0)]);
        let after = r.subscribe(b, &[(b"small/#", Qos::AtMostOnce, 0)]);
        assert!(large.is_some() && after > large);
        // One with nothing to serve waits for nothing.
        assert_eq!(r.subscribe(b, &[(b"none/#", Qos::AtMostOnce, 0)]), None);
        assert_eq!(r.state().replay_streams.len(), 2);
        assert!(r.state().obligations.is_empty());
        assert_eq!(r.serve_all(b), topics);
        // Without a replay under way, it is served at once.
        assert!(
            full || r
                .subscribe(b, &[(b"small/#", Qos::AtMostOnce, 0)])
                .is_none()
        );
    }
}

/// One asked for again when it has nothing left to serve has ended.
pub fn a_replay_asked_for_again_without_a_topic_ends<S: DurableStore>(make: Make<'_, S>) {
    let mut r = Replays::new(make, roomy());
    let b = r.w.b;
    let topics = r.retain_below("a", 65);
    assert!(r.subscribe(b, &[(b"a/#", Qos::AtMostOnce, 0)]).is_some());
    for topic in &topics {
        let seq = r.next();
        let clear = admitted(&r.w, seq, topic, b"", Qos::AtLeastOnce, &[]);
        commit(&mut r.w.store, &clear);
    }
    assert_eq!(r.state().replay_streams.len(), 1);
    assert_eq!(r.subscribe(b, &[(b"a/#", Qos::AtMostOnce, 0)]), None);
    assert!(r.state().replay_streams.is_empty());
}

/// On a store that others have filled, in number or in memory, a page of
/// several messages is refused as a whole, and a page of one is served to a
/// session with no copy to send: it takes the store above its limit by that
/// copy. A copy that has expired is not one to send.
pub fn a_full_store_serves_one_message_at_a_time<S: DurableStore>(make: Make<'_, S>) {
    for resource in [Resource::References, Resource::PayloadBytes] {
        let most = match resource {
            Resource::References => 80,
            _ => 40_000,
        };
        let mut limits = roomy();
        match resource {
            Resource::References => limits.references = References::new(budget_for(most)),
            _ => limits.stored_bytes = budget_for(most),
        }
        let mut r = Replays::new(make, limits);
        let (b, c) = (r.w.b, r.w.c);
        let seq = r.next();
        let brief = retained_value(&r.w, seq, b"a", 5);
        commit(&mut r.w.store, &brief);
        r.retain_below("a", 70);
        let cutoff = r
            .subscribe(b, &[(b"a/#", Qos::AtMostOnce, 0)])
            .expect("pages");
        r.fill(c, resource, most);
        let full = Err(RejectReason::CapacityExceeded(resource));
        let one = Ok(Served {
            served: 1,
            replayed: 0,
            exhausted: false,
        });
        let before = r.state();
        let page = r.page(b, b"a/#", cutoff, 64);
        assert_eq!(r.serve(&page), full);
        assert_eq!(r.state().replay_streams, before.replay_streams);
        let page = r.page(b, b"a/#", cutoff, 1);
        assert_eq!(r.serve(&page), one);
        let above = r.state().accounts;
        assert_eq!(above.references.get(), before.accounts.references.get() + 1);

        // That copy is to be sent first, until it expires.
        let page = r.page(b, b"a/#", cutoff, 1);
        assert_eq!(r.serve(&page), full);
        r.now = at(5);
        let page = r.page(b, b"a/#", cutoff, 1);
        assert_eq!(r.serve(&page), one);
        let page = r.page(b, b"a/#", cutoff, 1);
        assert_eq!(r.serve(&page), full);
        r.send(b);
        let page = r.page(b, b"a/#", cutoff, 1);
        assert_eq!(r.serve(&page), one);
    }
}

/// A page follows the subscription, the rights and the clock of its own
/// moment.
pub fn a_page_follows_what_holds_when_it_is_served<S: DurableStore>(make: Make<'_, S>) {
    let mut r = Replays::new(make, roomy());
    let b = r.w.b;
    r.retain_below("a", 70);
    let seq = r.next();
    let brief = retained_value(&r.w, seq, b"a/999", 5);
    commit(&mut r.w.store, &brief);
    let cutoff = r
        .subscribe(b, &[(b"a/#", Qos::AtMostOnce, 0)])
        .expect("pages");
    let page = r.page(b, b"a/#", cutoff, 10);
    let served = |served, replayed, exhausted| {
        Ok(Served {
            served,
            replayed,
            exhausted,
        })
    };
    assert_eq!(r.serve(&page), served(10, 0, false));
    assert_eq!(r.send(b).len(), 10);

    let change = [(b"a/#".as_slice(), Qos::AtLeastOnce, NO_REPLAY)];
    assert_eq!(r.subscribe(b, &change), None);
    let page = r.page(b, b"a/#", cutoff, 10);
    assert_eq!(r.serve(&page), served(10, 10, false));

    r.w.store
        .set_access_policy(std::sync::Arc::new(DenyTopic(b"a/020")));
    r.now = at(5);
    let page = r.page(b, b"a/#", cutoff, PAGE_SIZE);
    assert_eq!(r.serve(&page), served(49, 49, true));
    let sent = r.send(b);
    assert_eq!(sent.len(), 59);
    assert!(
        sent.iter()
            .all(|(topic, _)| topic != b"a/020" && topic != b"a/999")
    );
}

/// The end of a session ends its replays, and no other's.
pub fn the_end_of_a_session_ends_its_replays<S: DurableStore>(make: Make<'_, S>) {
    let mut r = Replays::new(make, roomy());
    let (b, c) = (r.w.b, r.w.c);
    r.retain_below("a", 70);
    for session in [b, c] {
        assert!(
            r.subscribe(session, &[(b"a/#", Qos::AtMostOnce, 0)])
                .is_some()
        );
    }
    let done = r.w.store.admin(AdminCommand::DeleteSession { session: b });
    assert!(done.is_ok(), "{done:?}");
    let left: Vec<_> = r.state().replay_streams.into_keys().collect();
    assert_eq!(left, [(c, b"a/#".to_vec())]);
}

/// A recovery lists the replays under way after the sessions, each session's
/// in the order they are served.
pub fn a_recovery_lists_the_replays_under_way<S: DurableStore>(make: Make<'_, S>) {
    let mut r = Replays::new(make, roomy());
    let (b, c) = (r.w.b, r.w.c);
    for parent in ["a", "z"] {
        r.retain_below(parent, 70);
    }
    let mut expected = Vec::new();
    let steps: [(SessionId, &[&[u8]]); 3] = [(b, &[b"z/#"]), (c, &[b"a/#"]), (b, &[b"a/#", b"#"])];
    for (session, filters) in steps {
        let asked: Vec<_> = filters.iter().map(|f| (*f, Qos::AtMostOnce, 0)).collect();
        let cutoff = r.subscribe(session, &asked).expect("pages");
        expected.extend(filters.iter().map(|f| (session, cutoff, f.to_vec())));
    }
    expected.sort();
    for limit in [1, 2, 1_000] {
        let mut facts = Vec::new();
        let mut cursor = None;
        loop {
            let page = r.w.store.recover(cursor, limit).expect("a page");
            facts.extend_from_slice(page.facts.as_slice());
            cursor = page.next;
            if cursor.is_none() {
                break;
            }
        }
        assert!(facts.is_sorted_by_key(RecoveredFact::rank));
        let listed: Vec<_> = facts
            .into_iter()
            .filter_map(|fact| match fact {
                RecoveredFact::ReplayStream {
                    session,
                    filter,
                    cutoff_rev,
                } => Some((session, cutoff_rev, filter.as_slice().to_vec())),
                _ => None,
            })
            .collect();
        assert_eq!(listed, expected);
    }
}
