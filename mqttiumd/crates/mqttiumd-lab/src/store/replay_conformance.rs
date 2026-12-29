//! The replays of retained messages, served in pages.
use std::cell::Cell;

use super::account_conformance::{Random, finish_of};
use super::conformance::{
    World, accounts_match_what_is_held, budget_for, on_every_processor, operation_id,
    publication_id,
};
use super::durable::*;
use super::identifiers_conformance::{asking, identified, read};
use super::ownership_conformance::DenyTopic;
use super::retained_conformance::expiry::{at, clock, expiring, lifetime, retained_value};
use super::retained_conformance::{
    admitted, admitted_under, bytes, commit, consume, frozen, limits, subscribe,
};
use mqttiumd_contract::capacity::{BoundedVec, Resource};
use mqttiumd_contract::command::{
    ClaimDelivery, Command, ConsumeDelivery, DeliveryCause, Recipe, UpdateSubscriptions,
};
use mqttiumd_contract::effects::RecoveredFact;
use mqttiumd_contract::ids::{OutboundPacketId, PayloadSeq, Revision, SessionId, StoreIncarnation};
use mqttiumd_contract::message_expiry::MessageTime;
use mqttiumd_contract::outcome::{
    CommitFacts, OpenedReplays, RejectReason, StoreOutcome, StoreReply,
};
use mqttiumd_contract::packet::Qos;
use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions, WORK_PAGE_LIMIT};
use mqttiumd_contract::receipts::{
    ReceiptClosure, ReceiptCollection, ReceiptCollectionReply, ReceiptOrigin,
};
use mqttiumd_contract::replay_page::{PAGE_SIZE, ReplayPage};
use mqttiumd_contract::subscription_id::MAX_SUBSCRIPTION_ID;

type Make<'a, S> = &'a dyn Fn(StoreIncarnation, Limits) -> S;

/// A replay of a session: its cut-off, and the change of its SUBSCRIBE that
/// opened it.
type Key = (Revision, u8);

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

    /// The same, once its store has been closed and opened again.
    fn reopened(self, reopen: &dyn Fn(S) -> S) -> Self {
        let Replays { w, seq, now } = self;
        let store = reopen(w.store);
        Replays {
            w: World { store, ..w },
            seq,
            now,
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

    /// Removes every message that has expired and that nobody has claimed.
    fn sweep(&mut self) {
        let mut after = None;
        loop {
            let page = self.w.store.expire_messages(self.now, after, 4);
            after = page.expect("a page of the sweep").next;
            if after.is_none() {
                return;
            }
        }
    }

    fn retain(&mut self, topic: &[u8], targets: &[SessionId]) {
        let seq = self.next();
        let command = self.admitted(seq, topic, b"value", Qos::AtLeastOnce, targets);
        commit(&mut self.w.store, &command);
    }

    fn admitted(
        &self,
        seq: u64,
        topic: &[u8],
        payload: &[u8],
        qos: Qos,
        targets: &[SessionId],
    ) -> Command {
        let routes = self.w.route_revision;
        admitted_under(routes, &self.w, seq, topic, payload, qos, targets)
    }

    /// Has the messages of `session` take the room that is left in the part of
    /// `resource` that messages have, `most`.
    fn fill(&mut self, session: SessionId, resource: Resource, most: u64) {
        let held = |r: &Self| {
            let state = r.state();
            match resource {
                Resource::References => state.accounts.references.get(),
                _ => state.accounts.message_share(&state.limits.budget),
            }
        };
        let admit = |r: &mut Self, payload: usize| {
            let seq = r.next();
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

    /// Subscribes, and gives the cut-off of the replays it opens.
    fn subscribe(&mut self, session: SessionId, filters: &[(&[u8], Qos, u8)]) -> Option<Revision> {
        self.subscribe_with(session, filters, &[])
    }

    /// The same, the filters with the identifiers `ids`.
    fn subscribe_with(
        &mut self,
        session: SessionId,
        filters: &[(&[u8], Qos, u8)],
        ids: &[u32],
    ) -> Option<Revision> {
        let seq = self.next();
        let command = asking(&subscribe(&self.w, seq, session, filters), ids);
        let facts = commit(&mut self.w.store, &command);
        let CommitFacts::SubscriptionsChanged {
            replays,
            route_revision,
            ..
        } = facts
        else {
            panic!("not a subscription change: {facts:?}");
        };
        self.w.route_revision = route_revision;
        let cutoff = replays?.cutoff;
        let state = self.state();
        assert_eq!(cutoff.get(), state.revision);
        let mut opened = 0u8;
        for (of, at, change) in state.replay_streams.keys() {
            if (*of, *at) == (session, cutoff) {
                opened |= 1 << change;
            }
        }
        assert_eq!(replays.map(|replays| replays.changes), Some(opened));
        Some(cutoff)
    }

    fn unsubscribe(&mut self, session: SessionId, filter: &[u8]) {
        let seq = self.next();
        let removal = GrantedSubscriptionChange {
            topic: bytes(filter),
            granted: None,
            options: SubscriptionOptions::DEFAULT,
            identifier: None,
        };
        let update = Recipe::UpdateSubscriptions(UpdateSubscriptions {
            operation: operation_id(self.w.epoch, seq),
            session,
            session_revision: Revision::new(1),
            route_revision: self.state().route_revision,
            changes: BoundedVec::from_slice(&[removal], 1).expect("one change"),
        });
        let reply = self.apply(&frozen(update, None));
        assert!(
            matches!(reply, StoreReply::Outcome(StoreOutcome::Committed(_))),
            "{reply:?}"
        );
    }

    fn page(&mut self, session: SessionId, key: Key, limit: u16) -> Command {
        let seq = self.next();
        self.page_from(session, key, limit, seq * 1_000_000)
    }

    fn page_from(
        &mut self,
        session: SessionId,
        (cutoff, change): Key,
        limit: u16,
        first: u64,
    ) -> Command {
        let seq = self.next();
        let page = Recipe::ReplayPage(ReplayPage {
            operation: operation_id(self.w.epoch, seq),
            session,
            session_revision: Revision::new(1),
            cutoff,
            change,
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
    fn next_replay(&self, session: SessionId) -> Option<Key> {
        first_replay(&self.state(), session)
    }

    /// Everything that `session` has to send, in the pages that are read. A
    /// store that refuses to be read fails the check.
    fn work(&self, session: SessionId) -> Vec<WorkPage> {
        let read = |after| {
            let page = self
                .w
                .store
                .read_work(session, after, WORK_PAGE_LIMIT as usize);
            page.expect("work")
        };
        let next = |page: &WorkPage| page.next.map(|next| read(Some(next)));
        std::iter::successors(Some(read(None)), next).collect()
    }

    /// The topics that `session` has to send, in order, each with whether it
    /// is a replay. Those replayed at QoS 0 are sent.
    fn send(&mut self, session: SessionId) -> Vec<(Vec<u8>, bool)> {
        let frontier = self.next_replay(session).map(|(cutoff, _)| cutoff);
        let mut sent = Vec::new();
        for page in self.work(session) {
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
        }
        sent
    }

    /// Serves and sends every replay of `session`, a page at a time, as their
    /// owner does: the lowest cut-off first, and one message alone when the
    /// store has no room for more.
    fn serve_all(&mut self, session: SessionId) -> Vec<Vec<u8>> {
        let mut sent = Vec::new();
        let mut limit = PAGE_SIZE;
        while let Some(replay) = self.next_replay(session) {
            let page = self.page(session, replay, limit);
            limit = match self.serve(&page) {
                Ok(_) => PAGE_SIZE,
                Err(RejectReason::CapacityExceeded(_)) if limit > 1 => 1,
                Err(reason) => panic!("the replay {replay:?} does not end: {reason:?}"),
            };
            let copies = self.send(session).into_iter().filter(|(_, replay)| *replay);
            sent.extend(copies.map(|(topic, _)| topic));
        }
        sent
    }
}

/// The first replay of `session` in `state`.
fn first_replay(state: &DurableState, session: SessionId) -> Option<Key> {
    let mut own = (state.replay_streams.keys()).filter(|(of, ..)| *of == session);
    own.next().map(|(_, cutoff, change)| (*cutoff, *change))
}

fn roomy() -> Limits {
    Limits {
        references: Shares::of(4_096),
        max_payload_bytes: 128 * 1024,
        ..limits()
    }
}

/// A SUBSCRIBE copies nothing. Its receipt says which replays it opened, and
/// every copy that they make comes at the revision of its commit.
pub fn replay_order<S: DurableStore>(make: Make<'_, S>, reopen: &dyn Fn(S) -> S) {
    for (count, qos) in [
        (0, Qos::AtLeastOnce),
        (1, Qos::AtMostOnce),
        (1, Qos::AtLeastOnce),
        (150, Qos::AtLeastOnce),
    ] {
        let mut r = Replays::new(make, roomy());
        let b = r.w.b;
        r.retain_below("copies", count);
        let seq = r.next();
        let command = subscribe(&r.w, seq, b, &[(b"copies/#", qos, 0)]);
        let facts = commit(&mut r.w.store, &command);
        let CommitFacts::SubscriptionsChanged {
            replays,
            route_revision,
            ..
        } = facts
        else {
            panic!("subscription")
        };
        let cutoff = Revision::new(r.state().revision);
        assert_ne!(cutoff, route_revision);
        let opened = OpenedReplays { cutoff, changes: 1 };
        assert_eq!(replays, (count != 0).then_some(opened));
        r = r.reopened(reopen);
        let retry = r.w.store.apply(&command);
        assert!(!retry.committed_now());
        assert_eq!(
            retry.reply(),
            StoreReply::Outcome(StoreOutcome::Committed(facts))
        );
        assert!(r.state().obligations.is_empty());
        while let Some(replay) = r.next_replay(b) {
            let page = r.page(b, replay, PAGE_SIZE);
            assert!(r.serve(&page).is_ok());
        }
        r = r.reopened(reopen);
        let pages = r.work(b);
        let rows: Vec<_> = pages
            .iter()
            .flat_map(|page| page.items.as_slice())
            .collect();
        assert_eq!(rows.len(), count);
        for row in rows {
            assert_eq!(row.cause, DeliveryCause::RetainedReplay);
            assert_eq!(row.qos, qos);
            assert_eq!(row.order_rev, cutoff);
        }
    }
}

/// A replay of more than 64 messages comes in several pages, in the order of the
/// levels of the topics, before every message committed after its SUBSCRIBE,
/// and goes on after a restart. A topic with a new value since comes twice: the
/// value that the SUBSCRIBE found, then the message it is.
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

    let mut replayed = Vec::new();
    for (served, exhausted) in [(64, false), (64, false), (26, true)] {
        let page = r.page(b, (cutoff, 0), PAGE_SIZE);
        assert_eq!(
            r.serve(&page),
            Ok(Served {
                served,
                replayed: 0,
                exhausted
            })
        );
        r = r.reopened(reopen);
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

/// A page serves the replay it was asked for: not one that has ended, nor the
/// one that a later SUBSCRIBE has opened for the same filter, which waits for
/// the end of the first. A repeated page answers the same, and a refused one
/// keeps its identities.
pub fn a_page_serves_the_replay_it_was_asked_for<S: DurableStore>(make: Make<'_, S>) {
    let failed = Err(RejectReason::PreconditionFailed);
    let mut r = Replays::new(make, roomy());
    let b = r.w.b;
    let topics = r.retain_below("a", 70);
    let filter: (&[u8], _, _) = (b"a/#", Qos::AtMostOnce, 0);
    let first = (r.subscribe(b, &[filter]).expect("pages"), 0);
    let page = r.page(b, first, 10);
    let answer = r.serve(&page);
    assert!(answer.as_ref().is_ok_and(|page| page.served == 10));
    let once = r.state();
    assert_eq!(r.serve(&page), answer);
    assert_eq!(r.state(), once);
    assert_eq!(r.send(b).len(), 10);

    let second = (r.subscribe(b, &[filter]).expect("pages"), 0);
    assert!(second > first);
    let come = |r: &Replays<S>, (cutoff, change): Key| {
        let streams = r.state().replay_streams;
        streams[&(b, cutoff, change)].after_topic.clone()
    };
    assert_eq!(come(&r, first), Some(topics[9].clone()));
    assert_eq!(come(&r, second), None);
    let early = r.page_from(b, second, 10, 500);
    assert_eq!(r.serve(&early), failed);
    assert_eq!(come(&r, second), None);
    for (number, taken) in [(491, true), (509, true), (519, false)] {
        let page = r.page_from(b, first, 10, number);
        assert_eq!(r.serve(&page).is_err(), taken, "{number}");
    }
    assert_eq!(come(&r, first), Some(topics[19].clone()));
    let other = r.page(b, (first.0, 1), 10);
    assert_eq!(r.serve(&other), failed);

    let late = r.page(b, first, 10);
    r.unsubscribe(b, b"a/#");
    assert!(r.state().replay_streams.is_empty());
    assert_eq!(r.serve(&late), failed);
    assert_eq!(r.send(b).len(), 10);
}

/// The receipt of a page is removed only once every identity given to the page
/// is closed, those it did not use included: a later message cannot take one.
pub fn the_identities_of_a_page_are_closed_with_its_receipt<S: DurableStore>(make: Make<'_, S>) {
    let mut r = Replays::new(make, roomy());
    let b = r.w.b;
    r.retain_below("a", 65);
    let cutoff = r
        .subscribe(b, &[(b"a/#", Qos::AtMostOnce, 0)])
        .expect("pages");
    for (first, served) in [(500_000_000, 64), (500_000_100, 1)] {
        let page = r.page_from(b, (cutoff, 0), PAGE_SIZE, first);
        assert!(r.serve(&page).is_ok_and(|page| page.served == served));
    }
    let last = 500_000_100 + u64::from(PAGE_SIZE) - 1;
    let page = operation_id(r.w.epoch, r.seq);
    let mut close = |publication| {
        let collection = ReceiptCollection {
            closure: ReceiptClosure {
                origin: ReceiptOrigin::of(page),
                through: page.sequence(),
                publication_through: publication_id(r.w.epoch, publication).sequence(),
                payload_through: PayloadSeq::new(r.seq),
            },
            limit: 128,
        };
        r.w.store.collect_receipts(collection).expect("an answer")
    };
    assert!(matches!(
        close(last - 1),
        ReceiptCollectionReply::Refused(_)
    ));
    assert!(matches!(
        close(last),
        ReceiptCollectionReply::Applied { .. }
    ));
}

/// The replays of a session are served one after the other, the oldest first,
/// then as their SUBSCRIBE has them: a page of another one is refused, and none but the
/// first has gone on from its beginning. A message committed between the start
/// of two of them is shown when the first has ended.
pub fn a_page_is_for_the_first_replay_of_its_session<S: DurableStore>(make: Make<'_, S>) {
    let failed = Err(RejectReason::PreconditionFailed);
    let mut r = Replays::new(make, roomy());
    let b = r.w.b;
    for parent in ["a", "b", "c"] {
        r.retain_below(parent, 65);
    }
    let filters: [&[u8]; 3] = [b"c/#", b"a/#", b"b/#"];
    let first = r.subscribe(b, &[(filters[0], Qos::AtMostOnce, 0)]);
    r.retain(b"c/live", &[b]);
    let both = filters[1..].iter().map(|f| (*f, Qos::AtMostOnce, 0));
    let second = r.subscribe(b, &both.collect::<Vec<_>>());
    let cutoffs = [first, second].map(|cutoff| cutoff.expect("pages"));
    let replays = [(cutoffs[0], 0), (cutoffs[1], 0), (cutoffs[1], 1)];
    for (index, replay) in replays.into_iter().enumerate() {
        for later in replays.into_iter().skip(index + 1) {
            let before = r.state().replay_streams;
            let page = r.page(b, later, 1);
            assert_eq!(r.serve(&page), failed);
            assert_eq!(r.state().replay_streams, before);
        }
        for served in [64, 1] {
            let page = r.page(b, replay, PAGE_SIZE);
            assert!(r.serve(&page).is_ok_and(|page| page.served == served));
            let live = r.send(b).iter().any(|(_, replay)| !replay);
            assert_eq!(live, index > 0 || served == 1);
        }
    }
    assert!(r.state().replay_streams.is_empty());
}

/// How far a replay has come takes its part of the memory of the stored
/// messages, and gives it back when the replay ends: a client chooses the
/// length of the topics.
pub fn the_place_of_a_replay_is_counted<S: DurableStore>(make: Make<'_, S>) {
    let mut r = Replays::new(make, roomy());
    let b = r.w.b;
    let long = "t".repeat(200);
    let mut topics = r.retain_below("a", 10);
    topics.extend(r.retain_below(&long, 60));
    let none = r.state().accounts.publication_bytes;
    let asked: [(&[u8], Qos, u8); 1] = [(b"#", Qos::AtMostOnce, 0)];
    let ends: [fn(&mut Replays<S>); 3] = [
        |r| r.unsubscribe(r.w.b, b"#"),
        |r| {
            r.serve_all(r.w.b);
        },
        |r| {
            let done = (r.w.store).admin(AdminCommand::DeleteSession { session: r.w.b });
            assert!(done.is_ok(), "{done:?}");
        },
    ];
    for end in ends {
        let cutoff = r.subscribe(b, &asked).expect("pages");
        for visited in [5, 15, 25] {
            let page = r.page(b, (cutoff, 0), if visited == 5 { 5 } else { 10 });
            assert!(r.serve(&page).is_ok());
            r.send(b);
            let place = topics[visited - 1].len() as u64;
            assert_eq!(r.state().accounts.publication_bytes, none + place);
        }
        end(&mut r);
        assert_eq!(r.state().accounts.publication_bytes, none);
    }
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
                references: Shares::of(references),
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
    }
}

/// A replay gives what was retained at its SUBSCRIBE, whatever its topics have
/// become since: cleared, or replaced once or twice, even by a page that is
/// asked for late. A later SUBSCRIBE finds what is retained then, and none of
/// the values is kept once both have ended.
pub fn a_replay_gives_what_was_retained_at_its_subscribe<S: DurableStore>(
    make: Make<'_, S>,
    reopen: &dyn Fn(S) -> S,
) {
    let mut r = Replays::new(make, roomy());
    let b = r.w.b;
    let admit = |r: &mut Replays<S>, topic: &[u8], payload: &[u8]| {
        let seq = r.next();
        let command = admitted(&r.w, seq, topic, payload, Qos::AtLeastOnce, &[]);
        commit(&mut r.w.store, &command);
    };
    let topics: Vec<_> = (0..65).map(|n| format!("a/{n:03}").into_bytes()).collect();
    for topic in &topics {
        admit(&mut r, topic, b"first");
    }
    let filter: (&[u8], _, _) = (b"a/#", Qos::AtMostOnce, 0);
    let first = (r.subscribe(b, &[filter]).expect("pages"), 0);
    let page = r.page(b, first, 1);
    assert!(r.serve(&page).is_ok_and(|page| page.served == 1));
    admit(&mut r, &topics[0], b"second");
    admit(&mut r, &topics[1], b"second");
    let second = (r.subscribe(b, &[filter]).expect("pages"), 0);
    admit(&mut r, &topics[1], b"third");
    for topic in &topics[2..] {
        admit(&mut r, topic, b"");
    }
    assert_eq!(r.subscribe(b, &[(b"a/064", Qos::AtMostOnce, 0)]), None);
    let state = settled(&r.state());
    assert_eq!(state.retained.len(), 2);
    // Both of the topic that changed twice, and one of each that changed once.
    assert_eq!(state.kept.len(), topics.len() + 1);
    r = r.reopened(reopen);

    let mut found = Vec::new();
    for replay in [first, second] {
        while r.next_replay(b) == Some(replay) {
            let page = r.page(b, replay, PAGE_SIZE);
            assert!(r.serve(&page).is_ok());
            r = r.reopened(reopen);
        }
        for page in r.work(b) {
            for item in page.items.as_slice() {
                let value = item.payload.as_slice().to_vec();
                found.push((replay == first, item.topic.as_slice().to_vec(), value));
                let seq = r.next();
                consume(&mut r.w, seq, item.delivery, b);
            }
        }
    }
    let mut expected: Vec<_> = (topics.iter())
        .map(|topic| (true, topic.clone(), b"first".to_vec()))
        .collect();
    expected.push((false, topics[0].clone(), b"second".to_vec()));
    expected.push((false, topics[1].clone(), b"second".to_vec()));
    expected.extend((topics[2..].iter()).map(|topic| (false, topic.clone(), b"first".to_vec())));
    assert_eq!(found, expected);
    let state = settled(&r.state());
    assert!(state.kept.is_empty() && state.replay_streams.is_empty());
    assert_eq!((state.publications.len(), state.payloads.len()), (2, 2));
}

/// A replay gives its copies at the QoS that its SUBSCRIBE was granted, though
/// the client has subscribed again at another one before the end.
pub fn a_replay_keeps_the_grant_of_its_subscribe<S: DurableStore>(make: Make<'_, S>) {
    let mut r = Replays::new(make, roomy());
    let b = r.w.b;
    for topic in [b"a/1", b"a/2", b"a/3"] {
        let seq = r.next();
        let command = admitted(&r.w, seq, topic, b"value", Qos::AtLeastOnce, &[]);
        commit(&mut r.w.store, &command);
    }
    let grants = [Qos::AtLeastOnce, Qos::AtMostOnce];
    let mut replays = Vec::new();
    for qos in grants {
        let cutoff = r.subscribe(b, &[(b"a/#", qos, 0)]);
        replays.push((cutoff.expect("pages"), 0));
        let page = r.page(b, replays[0], 1);
        assert!(r.serve(&page).is_ok_and(|page| page.served == 1));
    }
    for replay in replays {
        let page = r.page(b, replay, PAGE_SIZE);
        assert!(r.serve(&page).is_ok_and(|page| page.exhausted));
    }
    let work = r.work(b);
    let items = work.iter().flat_map(|page| page.items.as_slice());
    let given: Vec<_> = items.map(|item| item.qos).collect();
    assert_eq!(given, [[grants[0]; 3], [grants[1]; 3]].concat());
}

/// A value that has expired is not kept, and one that expires while it is kept
/// is not served.
pub fn a_replay_gives_nothing_that_has_expired<S: DurableStore>(make: Make<'_, S>) {
    let mut r = Replays::new(make, roomy());
    let b = r.w.b;
    for (topic, seconds) in [(b"a/1", 5), (b"a/2", 5), (b"a/3", 50)] {
        let seq = r.next();
        let brief = retained_value(&r.w, seq, topic, seconds);
        commit(&mut r.w.store, &brief);
    }
    let cutoff = r.subscribe(b, &[(b"a/#", Qos::AtMostOnce, 0)]);
    let replay = (cutoff.expect("pages"), 0);
    r.retain(b"a/2", &[]);
    r.retain(b"a/3", &[]);
    r.now = at(5);
    r.sweep();
    let state = r.state();
    assert_eq!(state.retained.len(), 2, "a/1 has expired");
    assert_eq!(state.kept.len(), 2);
    let page = r.page(b, replay, PAGE_SIZE);
    let served = r.serve(&page);
    assert!(served.is_ok_and(|page| page.served == 1 && page.exhausted));
    assert_eq!(r.send(b), [(b"a/3".to_vec(), true)]);
}

/// The values kept for the replays take an eighth of the stored messages at
/// most, in number and in memory: past it the oldest ones leave, no publisher
/// is refused, and a replay passes over what it has lost.
pub fn the_values_kept_have_a_share<S: DurableStore>(make: Make<'_, S>) {
    for resource in [Resource::References, Resource::PayloadBytes] {
        let mut limits = roomy();
        // What a value takes: its topic, its payload and its producer.
        let value = MESSAGE_BYTES + 5 + 5 + 11;
        match resource {
            Resource::References => limits.references = Shares::of(8 * 20),
            _ => limits.budget = Budget::of(8 * 20 * value),
        }
        let mut r = Replays::new(make, limits);
        let b = r.w.b;
        let topics = r.retain_below("a", 50);
        let cutoff = r.subscribe(b, &[(b"a/#", Qos::AtMostOnce, 0)]);
        let replay = (cutoff.expect("pages"), 0);
        for (number, topic) in topics.iter().enumerate() {
            r.retain(topic, &[]);
            let kept = settled(&r.state()).kept.len();
            assert_eq!(kept, (number + 1).min(20), "{resource:?}");
        }
        let page = r.page(b, replay, PAGE_SIZE);
        let served = r.serve(&page);
        assert!(served.is_ok_and(|page| page.served == 20 && page.exhausted));
        let sent = r.send(b).into_iter().map(|(topic, _)| topic);
        assert!(sent.eq(topics[30..].iter().cloned()));
    }
}

/// Past the share, the values that no replay owes any more leave first, however
/// many are still to look at: one that a replay owes stays for it.
pub fn a_value_still_owed_leaves_after_the_others<S: DurableStore>(make: Make<'_, S>) {
    // More than two commits look at.
    const OWED: usize = 520;
    const SHARE: u64 = 1 + 20 + OWED as u64;
    let mut limits = roomy();
    limits.references = Shares::of(8 * SHARE);
    let mut r = Replays::new(make, limits);
    let (b, c) = (r.w.b, r.w.c);
    let topics = r.retain_below("a", OWED + 3);
    r.subscribe(b, &[(b"a/#", Qos::AtMostOnce, 0)]);
    // The oldest of the values kept, which the first replay alone owes, then
    // those of the second one alone, then those of both.
    let others = r.retain_below("n", 20);
    r.retain(&topics[0], &[]);
    r.subscribe(c, &[(b"#", Qos::AtMostOnce, 0)]);
    for topic in others.iter().chain(&topics[1..=OWED]) {
        r.retain(topic, &[]);
    }
    assert_eq!(settled(&r.state()).kept.len() as u64, SHARE);
    r.unsubscribe(c, b"#");
    for topic in &topics[OWED + 1..] {
        r.retain(topic, &[]);
    }
    assert_eq!(r.serve_all(b), topics);
}

/// A session has no more replays than it may have subscriptions, and all of them
/// together no more than all of the subscriptions: a client that asks again and
/// again without reading is refused.
pub fn the_replays_have_a_limit<S: DurableStore>(make: Make<'_, S>) {
    let mut limits = roomy();
    limits.max_subscriptions_per_session = 3;
    limits.max_subscriptions = 5;
    let mut r = Replays::new(make, limits);
    let (b, c) = (r.w.b, r.w.c);
    r.retain(b"a", &[]);
    let filter: (&[u8], _, _) = (b"a", Qos::AtMostOnce, 0);
    let refused = |r: &mut Replays<S>, session| {
        let seq = r.next();
        let command = subscribe(&r.w, seq, session, &[filter]);
        let full = RejectReason::CapacityExceeded(Resource::References);
        let answer = r.w.store.apply(&command).reply();
        answer == StoreReply::Outcome(StoreOutcome::RejectedCertain(full))
    };
    for _ in 0..3 {
        assert!(r.subscribe(b, &[filter]).is_some());
    }
    assert!(refused(&mut r, b));
    for _ in 0..2 {
        assert!(r.subscribe(c, &[filter]).is_some());
    }
    assert!(refused(&mut r, c));
    assert_eq!(r.serve_all(b).len(), 3);
    assert!(r.subscribe(c, &[filter]).is_some());
    assert!(r.subscribe(b, &[filter]).is_some());
}

/// On a store that others have filled, in number or in memory, a page of
/// several messages is refused as a whole, and a page of one is served to a
/// session that has no copy: it takes the store above its limit by that copy
/// and no other, for one that has expired counts until it is removed. While the
/// store is above, that copy is sent, and claimed first at QoS 1.
pub fn a_full_store_serves_one_message_at_a_time<S: DurableStore>(make: Make<'_, S>) {
    for (resource, qos) in [
        (Resource::References, Qos::AtMostOnce),
        (Resource::References, Qos::AtLeastOnce),
        (Resource::PayloadBytes, Qos::AtMostOnce),
        (Resource::PayloadBytes, Qos::AtLeastOnce),
    ] {
        // The 71 retained messages take less than half of the memory, the most
        // they may.
        let most = match resource {
            Resource::References => 80,
            _ => 150 * MESSAGE_BYTES,
        };
        let mut limits = roomy();
        match resource {
            Resource::References => limits.references = Shares::of(budget_for(most)),
            _ => limits.budget = Budget::of(budget_for(most)),
        }
        let mut r = Replays::new(make, limits);
        let (b, c) = (r.w.b, r.w.c);
        let seq = r.next();
        let brief = retained_value(&r.w, seq, b"a", 5);
        commit(&mut r.w.store, &brief);
        r.retain_below("a", 70);
        let cutoff = r.subscribe(b, &[(b"a/#", qos, 0)]).expect("pages");
        r.fill(c, resource, most);
        let full = Err(RejectReason::CapacityExceeded(resource));
        let one = Ok(Served {
            served: 1,
            replayed: u32::from(qos != Qos::AtMostOnce),
            exhausted: false,
        });
        let before = r.state();
        let page = r.page(b, (cutoff, 0), 64);
        assert_eq!(r.serve(&page), full);
        assert_eq!(r.state().replay_streams, before.replay_streams);
        let page = r.page(b, (cutoff, 0), 1);
        assert_eq!(r.serve(&page), one);
        let above = |accounts: Accounts| {
            let held = before.accounts.references.get();
            assert_eq!(accounts.references.get(), held + 1);
        };
        let taken = r.state().accounts;
        above(taken);

        // That copy leaves first, expired or not.
        for seconds in [0, 5] {
            r.now = at(seconds);
            let page = r.page(b, (cutoff, 0), 1);
            assert_eq!(r.serve(&page), full);
            assert_eq!(
                r.state().accounts,
                Accounts {
                    receipt_slots: r.state().accounts.receipt_slots,
                    ..taken
                }
            );
        }
        r.sweep();
        // As much as the retained message that has expired with its copy held,
        // but for how far the replay has come.
        let seq = r.next();
        let other = admitted(&r.w, seq, b"b", b"four", Qos::AtLeastOnce, &[]);
        commit(&mut r.w.store, &other);
        for sent in [true, false] {
            let page = r.page(b, (cutoff, 0), 1);
            assert_eq!(r.serve(&page), one);
            above(r.state().accounts);
            let page = r.page(b, (cutoff, 0), 1);
            assert_eq!(r.serve(&page), full);
            if sent {
                let answers = r.send_some(b, 1, true);
                let expected = if qos == Qos::AtMostOnce { 1 } else { 2 };
                assert_eq!(answers.len(), expected, "consumed, or claimed and finished");
                for answer in answers {
                    let StoreReply::Outcome(StoreOutcome::Committed(_)) = answer else {
                        panic!("{answer:?}");
                    };
                }
            }
        }
    }
}

/// A page follows the rights and the clock of its own moment, and the
/// subscription as it was granted.
pub fn a_page_follows_what_holds_when_it_is_served<S: DurableStore>(make: Make<'_, S>) {
    let mut r = Replays::new(make, roomy());
    let b = r.w.b;
    r.retain_below("a", 70);
    let seq = r.next();
    let brief = retained_value(&r.w, seq, b"a/999", 5);
    commit(&mut r.w.store, &brief);
    let cutoff = r
        .subscribe_with(b, &[(b"a/#", Qos::AtMostOnce, 0)], &[3])
        .expect("pages");
    let page = r.page(b, (cutoff, 0), 10);
    let served = |served, replayed, exhausted| {
        Ok(Served {
            served,
            replayed,
            exhausted,
        })
    };
    assert_eq!(r.serve(&page), served(10, 0, false));
    assert_eq!(read(&r.w.store, b), vec![vec![3]; 10]);
    assert_eq!(r.send(b).len(), 10);

    let change = [(b"a/#".as_slice(), Qos::AtLeastOnce, NO_REPLAY)];
    assert_eq!(r.subscribe_with(b, &change, &[4_000]), None);
    let page = r.page(b, (cutoff, 0), 10);
    assert_eq!(r.serve(&page), served(10, 0, false));
    assert_eq!(read(&r.w.store, b), vec![vec![3]; 10]);

    r.w.store
        .set_access_policy(std::sync::Arc::new(DenyTopic(b"a/020")));
    r.now = at(5);
    let page = r.page(b, (cutoff, 0), PAGE_SIZE);
    assert_eq!(r.serve(&page), served(49, 0, true));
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
    let left = r.state().replay_streams;
    assert!(left.keys().map(|(of, ..)| *of).eq([c]));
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
        let replays = (0u8..).zip(filters);
        expected.extend(replays.map(|(at, f)| (session, cutoff, at, f.to_vec())));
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
                    cutoff,
                    change,
                    filter,
                } => Some((session, cutoff, change, filter.as_slice().to_vec())),
                _ => None,
            })
            .collect();
        assert_eq!(listed, expected);
    }
}

/// What a history does, on the reference and on the store it is compared with.
#[derive(Debug)]
enum Step {
    /// Retains a message of `length` bytes, none to clear the topic. It
    /// expires if `seconds` says when.
    Retain {
        topic: Vec<u8>,
        qos: Qos,
        length: usize,
        seconds: Option<u32>,
        to: Vec<SessionId>,
    },
    /// The filters, and the identifier of each: 0 for none.
    Subscribe(SessionId, Vec<(&'static [u8], Qos, u8)>, Vec<u32>),
    Unsubscribe(SessionId, &'static [u8]),
    Page(SessionId, Key, u16),
    /// A message that is not retained, with some identifiers or none.
    Live(SessionId, usize, Vec<(u32, u32)>),
    /// Sends the first messages of a session, as many as said; it waits for
    /// the acknowledgement of those above QoS 0, or leaves them claimed.
    Send(SessionId, usize, bool),
    Later,
    /// The messages that have expired are removed.
    Sweep,
}

/// The topics of the histories: one level after another, one that is the
/// beginning of others, and names whose order is not that of their bytes.
const PARENTS: [&str; 5] = ["a", "a!", "a/7", "b//c", "$s"];
const BELOW: usize = 40;
const FILTERS: [&[u8]; 15] = [
    b"#", b"+/#", b"+/+", b"a/#", b"a/+/+", b"a!/#", b"+/7/#", b"b/+/c/+", b"$s/#", b"none/#",
    b"a", b"a/3", b"a/7", b"a!/5", b"$s/1",
];

impl<S: DurableStore> Replays<S> {
    fn apply(&mut self, command: &Command) -> StoreReply {
        let reply = self.w.store.apply(command).reply();
        if let StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SubscriptionsChanged {
            route_revision,
            ..
        })) = reply
        {
            self.w.route_revision = route_revision;
        }
        reply
    }

    /// The commands of `step`, and what they answered.
    fn take(&mut self, step: &Step) -> Vec<StoreReply> {
        let command = match step {
            Step::Later => {
                self.now.logical += 1_000_000_000;
                return Vec::new();
            }
            Step::Sweep => {
                self.sweep();
                return Vec::new();
            }
            Step::Send(session, count, acknowledged) => {
                return self.send_some(*session, *count, *acknowledged);
            }
            Step::Unsubscribe(session, filter) => {
                self.unsubscribe(*session, filter);
                return Vec::new();
            }
            Step::Page(session, replay, limit) => self.page(*session, *replay, *limit),
            Step::Retain {
                topic,
                qos,
                length,
                seconds,
                to,
            } => {
                let seq = self.next();
                let command = self.admitted(seq, topic, &vec![b'v'; *length], *qos, to);
                match seconds {
                    Some(seconds) => expiring(command, lifetime(*seconds)),
                    None => command,
                }
            }
            Step::Subscribe(session, filters, ids) => {
                let seq = self.next();
                asking(&subscribe(&self.w, seq, *session, filters), ids)
            }
            Step::Live(session, length, ids) => {
                let seq = self.next();
                let payload = vec![b'l'; *length];
                let command = (self.w).admission(seq, seq as u16, &payload, &[*session]);
                identified(command, ids)
            }
        };
        vec![self.apply(&command)]
    }

    fn send_some(
        &mut self,
        session: SessionId,
        count: usize,
        acknowledged: bool,
    ) -> Vec<StoreReply> {
        let mut answers = Vec::new();
        let work = self.work(session);
        let items = work.iter().flat_map(|page| page.items.as_slice());
        for item in items.take(count) {
            let (delivery, target_revision) = (item.delivery, item.target_revision);
            if item.qos == Qos::AtMostOnce {
                let seq = self.next();
                let consume = Recipe::ConsumeDelivery(ConsumeDelivery {
                    operation: operation_id(self.w.epoch, seq),
                    delivery,
                    target: session,
                    target_revision,
                });
                answers.push(self.apply(&frozen(consume, None)));
                continue;
            }
            let mut claimed = item.claim.map(|held| (held.packet_id, held.operation));
            if claimed.is_none() {
                let seq = self.next();
                let packet_id = OutboundPacketId::new(seq as u16).expect("a packet");
                let operation = operation_id(self.w.epoch, seq);
                let claim = Recipe::ClaimDelivery(ClaimDelivery {
                    operation,
                    delivery,
                    target: session,
                    target_revision,
                    packet_id,
                });
                let answer = self.apply(&frozen(claim, None));
                let holds = matches!(answer, StoreReply::Outcome(StoreOutcome::Committed(_)));
                claimed = holds.then_some((packet_id, operation));
                answers.push(answer);
            }
            let Some((packet_id, claim)) = claimed else {
                continue;
            };
            let claimed = OutboundRecord {
                target: session,
                target_revision,
                packet_id,
                claim,
            };
            if acknowledged {
                let operation = operation_id(self.w.epoch, self.next());
                answers.push(self.apply(&finish_of(operation, delivery, &claimed)));
            }
        }
        answers
    }
}

/// How often the histories met what they are there to meet.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
struct Met {
    replays: u32,
    /// Pages of several messages refused for want of room, the next one of a
    /// single message served.
    one_after_a_refusal: u32,
    /// Pages that took above its limits a store that others had filled.
    above_the_limits: u32,
    /// Pages served while the store kept values that their topics had, and
    /// steps after which these had more than their share.
    values_kept: u32,
    too_many_kept: u32,
    /// Times that both stores gave the same work for a session, in several
    /// pages.
    work_in_pages: u32,
}

impl Met {
    /// What two histories met.
    fn and(self, other: Self) -> Self {
        Self {
            replays: self.replays + other.replays,
            one_after_a_refusal: self.one_after_a_refusal + other.one_after_a_refusal,
            above_the_limits: self.above_the_limits + other.above_the_limits,
            values_kept: self.values_kept + other.values_kept,
            too_many_kept: self.too_many_kept + other.too_many_kept,
            work_in_pages: self.work_in_pages + other.work_in_pages,
        }
    }
}

/// The reference, the store it is compared with, and what comes next.
struct Compared<'a, S> {
    reference: Replays<MemoryStore>,
    /// Its state after the last step.
    state: DurableState,
    store: Replays<S>,
    random: Random,
    /// For each session, whether its last page was refused for want of room.
    refused: [bool; 2],
    reopen: &'a dyn Fn(S) -> S,
    met: Met,
}

impl<S: DurableStore> Compared<'_, S> {
    fn sessions(&self) -> [SessionId; 2] {
        [self.reference.w.b, self.reference.w.c]
    }

    /// Takes `step` on both: the same answers, the same state and the same
    /// work for each session.
    fn take(&mut self, step: &Step) -> Vec<StoreReply> {
        let answers = self.reference.take(step);
        assert_eq!(self.store.take(step), answers, "{step:?}");
        let state = self.reference.state();
        assert_eq!(settled(&self.store.state()), settled(&state), "{step:?}");
        self.met.too_many_kept += u32::from(state.accounts.too_many_kept(&state.limits));
        assert_eq!(accounts_match_what_is_held(&state), Ok(()), "{step:?}");
        self.state = state;
        for session in self.sessions() {
            let work = self.store.work(session);
            assert_eq!(work, self.reference.work(session), "{step:?}");
            self.met.work_in_pages += u32::from(work.len() > 1);
        }
        answers
    }

    /// Asks for the next page of a session as its owner does: the lowest
    /// cut-off, and one message alone after a refusal for want of room.
    /// Returns whether it has a replay under way.
    fn page(&mut self, index: usize) -> bool {
        let session = self.sessions()[index];
        let Some(replay) = first_replay(&self.state, session) else {
            self.refused[index] = false;
            return false;
        };
        let limit = if self.refused[index] {
            1
        } else {
            [2, 7, PAGE_SIZE][self.random.below(3)]
        };
        let kept = u32::from(!self.state.kept.is_empty());
        let answers = self.take(&Step::Page(session, replay, limit));
        let state = &self.state;
        match &answers[..] {
            [
                StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::ReplayPageServed {
                    ..
                })),
            ] => {
                self.met.one_after_a_refusal += u32::from(self.refused[index]);
                self.met.values_kept += kept;
                let Limits {
                    budget, references, ..
                } = state.limits;
                let above = state.accounts.references.get() > references.messages()
                    || state.accounts.message_share(&budget) > budget.messages();
                self.met.above_the_limits += u32::from(above);
                self.refused[index] = false;
            }
            [
                StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::CapacityExceeded(
                    _,
                ))),
            ] => self.refused[index] = true,
            other => panic!("not a decision on a page: {other:?}"),
        }
        true
    }

    /// That of a subscription, 0 for none.
    fn identifier(&mut self) -> u32 {
        [0, 0, 1, 128, MAX_SUBSCRIPTION_ID][self.random.below(5)]
    }

    fn subscribe(&mut self, session: SessionId) {
        let count = 1 + self.random.below(3);
        let filters: Vec<_> = (0..count)
            .map(|_| {
                let filter = FILTERS[self.random.below(FILTERS.len())];
                let qos = [Qos::AtMostOnce, Qos::AtLeastOnce][self.random.below(2)];
                // Retain Handling 0 mostly, 1 or 2, and No Local.
                let options = [0, 0, 0, 1 << 4, NO_REPLAY, 1 << 2][self.random.below(6)];
                (filter, qos, options)
            })
            .collect();
        let ids = filters.iter().map(|_| self.identifier()).collect();
        let answers = self.take(&Step::Subscribe(session, filters, ids));
        if let [
            StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SubscriptionsChanged {
                replays: Some(_),
                ..
            })),
        ] = &answers[..]
        {
            self.met.replays += 1;
        }
    }

    fn retain(&mut self, fresh: bool) {
        let parent = PARENTS[self.random.below(PARENTS.len())];
        let topic = match self.random.below(BELOW) {
            0 => parent.to_owned(),
            number => format!("{parent}/{number}"),
        };
        let to = match self.random.below(4) {
            0 if !fresh => vec![self.sessions()[self.random.below(2)]],
            _ => Vec::new(),
        };
        let cleared = !fresh && self.random.below(3) == 0;
        let step = Step::Retain {
            topic: topic.into_bytes(),
            qos: [Qos::AtMostOnce, Qos::AtLeastOnce][self.random.below(2)],
            length: if cleared {
                0
            } else {
                1 + self.random.below(40)
            },
            seconds: (!cleared && self.random.below(5) == 0)
                .then(|| 1 + self.random.below(9) as u32),
            to,
        };
        self.take(&step);
    }

    fn step(&mut self) {
        let index = self.random.below(2);
        let session = self.sessions()[index];
        match self.random.below(24) {
            0..=2 => self.subscribe(session),
            3 => {
                let filter = FILTERS[self.random.below(FILTERS.len())];
                self.take(&Step::Unsubscribe(session, filter));
            }
            4..=9 => {
                self.page(index);
            }
            10..=12 => {
                let count = 1 + self.random.below(16);
                let acknowledged = self.random.below(4) > 0;
                self.take(&Step::Send(session, count, acknowledged));
            }
            13..=18 => {
                let length = 1 + self.random.below(400);
                let ids = (0..self.random.below(3)).map(|_| self.identifier());
                let ids = ids.filter(|id| *id > 0).map(|id| (0, id)).collect();
                self.take(&Step::Live(session, length, ids));
            }
            19..=21 => {
                let times = if self.random.below(4) == 0 { 30 } else { 1 };
                for _ in 0..times {
                    self.retain(false);
                }
            }
            22 => {
                self.take(&Step::Sweep);
            }
            _ => {
                self.take(&Step::Later);
            }
        }
    }

    /// Both stores are closed and opened again. The reference goes on from the
    /// state of the other one, which may have more of the values kept.
    fn restarted(self) -> Self {
        let store = self.store.reopened(self.reopen);
        let state = store.state();
        assert_same_after_a_restart(&self.state, &state);
        let reference = (self.reference).reopened(&|_| MemoryStore::reopen(state.clone()));
        Self {
            reference,
            state,
            store,
            ..self
        }
    }

    /// Every replay ends, whatever fills the store, when each session sends
    /// what it can and what has expired is removed.
    fn end(&mut self) {
        for _ in 0..2_000 {
            let mut left = false;
            for index in 0..2 {
                left |= self.page(index);
                self.take(&Step::Send(self.sessions()[index], 16, true));
            }
            self.take(&Step::Sweep);
            if !left {
                return;
            }
        }
        panic!("the replays do not end: {:?}", self.state.replay_streams);
    }
}

/// A restart changes nothing of the state `before` it, but that the store may
/// have more of the values kept for the replays: those that had left since what
/// it starts from was written.
pub(super) fn assert_same_after_a_restart(before: &DurableState, after: &DurableState) {
    assert_eq!(without_kept(after), without_kept(before));
    for (end, row) in &settled(before).kept {
        assert_eq!(after.kept.get(end), Some(row), "{end:?}");
        let id = row.value.publication;
        let payload = before.publications[&id].payload;
        assert_eq!(after.publications.get(&id), before.publications.get(&id));
        assert_eq!(
            after.payloads[&payload].bytes,
            before.payloads[&payload].bytes
        );
    }
}

/// Random histories of two sessions, on a store that the messages of the other
/// one can fill: the store that `with_a_store` gives has the answers of the
/// reference, comes to the same state and has the same work for each session at
/// every step, and every replay ends. The histories share nothing.
pub fn a_store_replays_as_the_reference_does<S: DurableStore>(
    with_a_store: impl Fn(&dyn Fn(Make<'_, S>, &dyn Fn(S) -> S)) + Sync,
) {
    let met = on_every_processor(8, |seed| {
        let met = Cell::new(Met::default());
        with_a_store(&|make, reopen| met.set(a_history(seed as u64, make, reopen)));
        met.get()
    });
    let met = met.into_iter().fold(Met::default(), Met::and);
    assert!(
        met.replays > 20
            && met.one_after_a_refusal > 0
            && met.above_the_limits > 0
            && met.values_kept > 0
            && met.too_many_kept > 0
            && met.work_in_pages > 0,
        "{met:?}"
    );
}

/// The history of `seed`, and what it met.
fn a_history<S: DurableStore>(seed: u64, make: Make<'_, S>, reopen: &dyn Fn(S) -> S) -> Met {
    let mut limits = roomy();
    if seed.is_multiple_of(2) {
        limits.references = Shares::of(budget_for(130));
    } else {
        limits.budget = Budget::of(budget_for(200 * MESSAGE_BYTES));
    }
    let reference = Replays::new(&MemoryStore::create, limits);
    let mut c = Compared {
        state: reference.state(),
        reference,
        store: Replays::new(make, limits),
        random: Random(seed),
        refused: [false; 2],
        reopen,
        met: Met::default(),
    };
    for _ in 0..110 {
        c.retain(true);
    }
    for _ in 0..200 {
        if c.random.below(24) == 0 {
            c = c.restarted();
        } else {
            c.step();
        }
    }
    c.end();
    c.met
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_order_memory() {
        replay_order(&MemoryStore::create, &|store| {
            MemoryStore::reopen(store.snapshot().unwrap())
        });
    }
    #[test]
    fn the_reference_serves_replays_in_pages() {
        let make = &MemoryStore::create;
        a_large_replay_comes_in_pages(make, &|store| {
            MemoryStore::reopen(store.snapshot().expect("snapshot"))
        });
        a_page_serves_the_replay_it_was_asked_for(make);
        the_identities_of_a_page_are_closed_with_its_receipt(make);
        a_page_is_for_the_first_replay_of_its_session(make);
        the_place_of_a_replay_is_counted(make);
        a_small_subscription_during_a_replay_comes_after_it(make);
        let reopen = &|store: MemoryStore| MemoryStore::reopen(store.snapshot().expect("state"));
        a_replay_gives_what_was_retained_at_its_subscribe(make, reopen);
        a_replay_gives_nothing_that_has_expired(make);
        the_values_kept_have_a_share(make);
        a_value_still_owed_leaves_after_the_others(make);
        the_replays_have_a_limit(make);
        a_full_store_serves_one_message_at_a_time(make);
        a_page_follows_what_holds_when_it_is_served(make);
        the_end_of_a_session_ends_its_replays(make);
        a_recovery_lists_the_replays_under_way(make);
    }
}
