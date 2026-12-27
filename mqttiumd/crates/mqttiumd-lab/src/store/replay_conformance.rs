//! The retained replays served in pages. A store given to these checks lets a
//! SUBSCRIBE serve itself what `InlineBounds::FORMAT` allows.
use super::account_conformance::{Random, finish_of};
use super::conformance::{
    World, accounts_match_what_is_held, budget_for, operation_id, publication_id,
};
use super::durable::*;
use super::ownership_conformance::DenyTopic;
use super::retained_conformance::expiry::{at, clock, expiring, lifetime, retained_value, timed};
use super::retained_conformance::{admitted, bytes, commit, consume, frozen, limits, subscribe};
use mqttiumd_contract::capacity::{BoundedVec, Resource};
use mqttiumd_contract::command::{
    ClaimDelivery, Command, ConsumeDelivery, DeliveryCause, Recipe, UpdateSubscriptions,
};
use mqttiumd_contract::effects::RecoveredFact;
use mqttiumd_contract::ids::{OutboundPacketId, PayloadSeq, Revision, SessionId, StoreIncarnation};
use mqttiumd_contract::message_expiry::MessageTime;
use mqttiumd_contract::outcome::{CommitFacts, RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::Qos;
use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions, WORK_PAGE_LIMIT};
use mqttiumd_contract::receipts::{
    ReceiptClosure, ReceiptCollection, ReceiptCollectionReply, ReceiptOrigin,
};
use mqttiumd_contract::replay_page::{InlineBounds, PAGE_SIZE, ReplayPage};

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
        let command = admitted(&self.w, seq, topic, b"value", Qos::AtLeastOnce, targets);
        commit(&mut self.w.store, &command);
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
        let CommitFacts::SubscriptionsChanged { replay_order, .. } = facts else {
            panic!("not a subscription change: {facts:?}");
        };
        let state = self.state();
        let cutoff_rev = replay_order.cutoff_rev();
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
        let frontier = self.next_replay(session).map(|(_, cutoff)| cutoff);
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
        references: Shares::of(4_096),
        max_payload_bytes: 128 * 1024,
        ..limits()
    }
}

/// The subscription receipt and every row it gives rise to must agree,
/// even when a later command materializes the rows.
pub fn replay_order<S: DurableStore>(make: Make<'_, S>, reopen: &dyn Fn(S) -> S) {
    for (count, qos, paged) in [
        (0, Qos::AtLeastOnce, false),
        (1, Qos::AtMostOnce, false),
        (1, Qos::AtLeastOnce, false),
        (150, Qos::AtLeastOnce, true),
    ] {
        let mut r = Replays::new(make, roomy());
        let b = r.w.b;
        r.retain_below("copies", count);
        let seq = r.next();
        let command = subscribe(&r.w, seq, b, seq * 1_000_000, &[(b"copies/#", qos, 0)]);
        let facts = commit(&mut r.w.store, &command);
        let CommitFacts::SubscriptionsChanged {
            replay_order,
            route_revision,
            ..
        } = facts
        else {
            panic!("subscription")
        };
        let revision = Revision::new(r.state().revision);
        assert_ne!(revision, route_revision);
        assert_eq!(replay_order.order_rev(), (count != 0).then_some(revision));
        assert_eq!(replay_order.cutoff_rev(), paged.then_some(revision));
        r = r.reopened(reopen);
        let retry = r.w.store.apply(&command);
        assert!(!retry.committed_now());
        assert_eq!(
            retry.reply(),
            StoreReply::Outcome(StoreOutcome::Committed(facts))
        );
        if paged {
            assert!(r.state().obligations.is_empty());
            loop {
                let page = r.page(b, b"copies/#", revision, PAGE_SIZE);
                if r.serve(&page).unwrap().exhausted {
                    break;
                }
            }
            r = r.reopened(reopen);
        }
        let pages = r.work(b);
        let rows: Vec<_> = pages
            .iter()
            .flat_map(|page| page.items.as_slice())
            .collect();
        assert_eq!(rows.len(), count);
        for row in rows {
            assert_eq!(row.cause, DeliveryCause::RetainedReplay);
            assert_eq!(row.qos, qos);
            assert_eq!(Some(row.order_rev), replay_order.order_rev());
        }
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
        let page = r.page_from(b, b"a/#", cutoff, PAGE_SIZE, first);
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
/// then by their filters: a page of another one is refused, and none but the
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
    let cutoffs = [first, second, second].map(|cutoff| cutoff.expect("pages"));
    for (index, (filter, cutoff)) in filters.into_iter().zip(cutoffs).enumerate() {
        for (later, cutoff) in filters.into_iter().zip(cutoffs).skip(index + 1) {
            let before = r.state().replay_streams;
            let page = r.page(b, later, cutoff, 1);
            assert_eq!(r.serve(&page), failed);
            assert_eq!(r.state().replay_streams, before);
        }
        for served in [64, 1] {
            let page = r.page(b, filter, cutoff, PAGE_SIZE);
            assert!(r.serve(&page).is_ok_and(|page| page.served == served));
            let live = r.send(b).iter().any(|(_, replay)| !replay);
            assert_eq!(live, index > 0 || served == 1);
        }
    }
    assert!(r.state().replay_streams.is_empty());
}

/// How far a replay has come takes its part of the memory of the stored
/// messages, and gives it back when the replay starts again or ends: a client
/// chooses the length of the topics.
pub fn the_place_of_a_replay_is_counted<S: DurableStore>(make: Make<'_, S>) {
    let mut r = Replays::new(make, roomy());
    let b = r.w.b;
    let long = "t".repeat(200);
    let mut topics = r.retain_below("a", 10);
    topics.extend(r.retain_below(&long, 60));
    let none = r.state().accounts.publication_bytes;
    let asked: [(&[u8], Qos, u8); 1] = [(b"#", Qos::AtMostOnce, 0)];
    let ends: [fn(&mut Replays<S>); 4] = [
        |r| _ = r.subscribe(r.w.b, &[(b"#", Qos::AtMostOnce, 0)]),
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
            let page = r.page(b, b"#", cutoff, if visited == 5 { 5 } else { 10 });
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
        let page = r.page(b, b"a/#", cutoff, 64);
        assert_eq!(r.serve(&page), full);
        assert_eq!(r.state().replay_streams, before.replay_streams);
        let page = r.page(b, b"a/#", cutoff, 1);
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
            let page = r.page(b, b"a/#", cutoff, 1);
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
            let page = r.page(b, b"a/#", cutoff, 1);
            assert_eq!(r.serve(&page), one);
            above(r.state().accounts);
            let page = r.page(b, b"a/#", cutoff, 1);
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
    Subscribe(SessionId, Vec<(&'static [u8], Qos, u8)>),
    Unsubscribe(SessionId, &'static [u8]),
    Page(SessionId, Vec<u8>, Revision, u16),
    /// A message that is not retained.
    Live(SessionId, usize),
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
        self.w.route_revision = self.state().route_revision;
        self.w.store.apply(command).reply()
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
            Step::Page(session, filter, cutoff, limit) => {
                self.page(*session, filter, *cutoff, *limit)
            }
            Step::Retain {
                topic,
                qos,
                length,
                seconds,
                to,
            } => {
                let seq = self.next();
                let command = admitted(&self.w, seq, topic, &vec![b'v'; *length], *qos, to);
                match seconds {
                    Some(seconds) => expiring(command, lifetime(*seconds)),
                    None => command,
                }
            }
            Step::Subscribe(session, filters) => {
                let seq = self.next();
                let command = subscribe(&self.w, seq, *session, seq * 1_000_000, filters);
                timed(command, self.now)
            }
            Step::Live(session, length) => {
                let seq = self.next();
                self.w.route_revision = self.state().route_revision;
                self.w
                    .admission(seq, seq as u16, &vec![b'l'; *length], &[*session])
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
            if item.claim.is_none() {
                let seq = self.next();
                let claim = Recipe::ClaimDelivery(ClaimDelivery {
                    operation: operation_id(self.w.epoch, seq),
                    delivery,
                    target: session,
                    target_revision,
                    packet_id: OutboundPacketId::new(seq as u16).expect("a packet"),
                });
                answers.push(self.apply(&frozen(claim, None)));
            }
            let Some(claimed) = self.state().outbound.get(&delivery).copied() else {
                continue;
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
    /// Subscriptions to at most three topics served in pages: a replay was
    /// under way.
    small_during_a_replay: u32,
    /// Times that both stores gave the same work for a session, in several
    /// pages.
    work_in_pages: u32,
}

/// The reference, the store it is compared with, and what comes next.
struct Compared<'a, S> {
    reference: Replays<MemoryStore>,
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
        assert_eq!(self.store.state(), state, "{step:?}");
        assert_eq!(accounts_match_what_is_held(&state), Ok(()), "{step:?}");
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
        let Some((filter, cutoff)) = self.reference.next_replay(session) else {
            self.refused[index] = false;
            return false;
        };
        let limit = if self.refused[index] {
            1
        } else {
            [2, 7, PAGE_SIZE][self.random.below(3)]
        };
        let answers = self.take(&Step::Page(session, filter, cutoff, limit));
        let state = self.reference.state();
        match &answers[..] {
            [
                StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::ReplayPageServed {
                    ..
                })),
            ] => {
                self.met.one_after_a_refusal += u32::from(self.refused[index]);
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
        let small = filters.iter().all(|(filter, ..)| {
            let wildcard = |byte: &u8| matches!(byte, b'+' | b'#');
            !filter.iter().any(wildcard)
        });
        let answers = self.take(&Step::Subscribe(session, filters));
        if let [
            StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SubscriptionsChanged {
                replay_order: mqttiumd_contract::outcome::ReplayOrder::Pages(_),
                ..
            })),
        ] = &answers[..]
        {
            self.met.replays += 1;
            self.met.small_during_a_replay += u32::from(small);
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
                self.take(&Step::Live(session, length));
            }
            19..=21 => self.retain(false),
            22 => {
                self.take(&Step::Sweep);
            }
            _ => {
                self.take(&Step::Later);
            }
        }
    }

    /// Both stores are closed and opened again.
    fn restarted(self) -> Self {
        let reference = self.reference.reopened(&|store| {
            let mut again = MemoryStore::reopen(store.snapshot().expect("snapshot"));
            again.set_inline_replays(InlineBounds::FORMAT);
            again
        });
        let store = self.store.reopened(self.reopen);
        assert_eq!(store.state(), reference.state());
        Self {
            reference,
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
        panic!(
            "the replays do not end: {:?}",
            self.reference.state().replay_streams
        );
    }
}

fn paged_reference(incarnation: StoreIncarnation, limits: Limits) -> MemoryStore {
    let mut store = MemoryStore::create(incarnation, limits);
    store.set_inline_replays(InlineBounds::FORMAT);
    store
}

/// Random histories of two sessions, on a store that the messages of the other
/// one can fill: the store of `make` gives the answers of the reference, comes
/// to the same state and has the same work for each session at every step, and
/// every replay ends.
pub fn a_store_replays_as_the_reference_does<S: DurableStore>(
    make: Make<'_, S>,
    reopen: &dyn Fn(S) -> S,
) {
    let mut met = Met::default();
    for seed in 0..8 {
        let mut limits = roomy();
        if seed % 2 == 0 {
            limits.references = Shares::of(budget_for(130));
        } else {
            limits.budget = Budget::of(budget_for(200 * MESSAGE_BYTES));
        }
        let mut c = Compared {
            reference: Replays::new(&paged_reference, limits),
            store: Replays::new(make, limits),
            random: Random(seed),
            refused: [false; 2],
            reopen,
            met,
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
        met = c.met;
    }
    assert!(
        met.replays > 20
            && met.one_after_a_refusal > 0
            && met.above_the_limits > 0
            && met.small_during_a_replay > 0
            && met.work_in_pages > 0,
        "{met:?}"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_order_memory() {
        replay_order(&paged_reference, &|store| {
            MemoryStore::reopen(store.snapshot().unwrap())
        });
    }
    #[test]
    fn the_reference_serves_replays_in_pages() {
        let make = &paged_reference;
        a_large_replay_comes_in_pages(make, &|store| {
            MemoryStore::reopen(store.snapshot().expect("snapshot"))
        });
        a_page_serves_the_replay_it_was_asked_for(make);
        the_identities_of_a_page_are_closed_with_its_receipt(make);
        a_page_is_for_the_first_replay_of_its_session(make);
        the_place_of_a_replay_is_counted(make);
        a_small_subscription_during_a_replay_comes_after_it(make);
        a_replay_asked_for_again_without_a_topic_ends(make);
        a_full_store_serves_one_message_at_a_time(make);
        a_page_follows_what_holds_when_it_is_served(make);
        the_end_of_a_session_ends_its_replays(make);
        a_recovery_lists_the_replays_under_way(make);
    }
}
