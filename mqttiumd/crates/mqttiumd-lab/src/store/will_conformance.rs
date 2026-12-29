//! A Will that waits, and the properties of its message: when it is due, who
//! takes it back, and what it becomes. The same for every store, and on random
//! histories the same as the reference.
use std::sync::Arc;

use super::account_conformance::{Random, will_message};
use super::conformance::{World, fixture_limits, open, operation_id, publication_id};
use super::durable::*;
use super::ownership_conformance::{lifecycle, opened, will};
use super::retained_conformance::expiry::{at, clock};
use mqttiumd_contract::command::{Command, FrozenRecipe, Recipe};
use mqttiumd_contract::ids::{OperationId, SessionId, StoreIncarnation};
use mqttiumd_contract::message_expiry::{MessageExpiry, MessageTime};
use mqttiumd_contract::outcome::{CommitFacts, RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::properties::PublishProperties;
use mqttiumd_contract::session::{
    SessionAction, SessionChange, SessionEndReason, SessionExpiry, SessionGuard,
};
use mqttiumd_contract::will::{AT_ONCE, WillProperties, WillSpec, WillState};

/// Makes a store.
type Make<'a, S> = &'a dyn Fn(StoreIncarnation, Limits) -> S;

const CLIENT: &[u8] = b"will-source";

/// Room for some Wills, and for the receipts of a history.
fn limits() -> Limits {
    Limits {
        budget: Budget::of(1 << 20),
        references: Shares::of(128),
        receipt_slots: ReceiptLimit::of(4_096),
        max_sessions: 16,
        ..fixture_limits()
    }
}

/// A store, and the time of the broker.
struct Wills<S> {
    w: World<S>,
    sequence: u64,
    now: u64,
}

/// A Will that waits for `delay` seconds, on `topic`.
fn waits(topic: &[u8], delay: u32) -> WillSpec {
    WillSpec {
        properties: WillProperties {
            delay,
            ..WillProperties::default()
        },
        ..will(topic, Qos::AtLeastOnce, false)
    }
}

fn seconds(seconds: u64) -> u64 {
    at(seconds).logical
}

impl<S: DurableStore> Wills<S> {
    fn new(make: Make<'_, S>, limits: Limits) -> Self {
        let mut w = World::with_limits(make, limits);
        clock(&mut w.store, at(0));
        Self {
            w,
            sequence: 0,
            now: 0,
        }
    }

    fn state(&self) -> DurableState {
        self.w.store.snapshot().expect("a healthy store")
    }

    /// The number of the next command.
    fn next(&mut self) -> u64 {
        self.sequence += 1;
        self.sequence
    }

    fn act(&mut self, action: SessionAction) -> StoreReply {
        let operation = operation_id(self.w.epoch, self.next());
        self.w.store.apply(&lifecycle(operation, action)).reply()
    }

    /// The CONNECT of `client` now.
    fn connect(
        &mut self,
        client: &[u8],
        clean_start: bool,
        expiry: SessionExpiry,
        will: Option<WillSpec>,
    ) -> StoreReply {
        let expected = self.guard_of(client);
        let now = self.now;
        self.act(SessionAction::OpenWillAt {
            owner: None,
            client_id: SharedBytes::copy_from(client, 64).expect("fits"),
            expected,
            clean_start,
            expiry,
            now,
            will,
        })
    }

    fn guard_of(&self, client: &[u8]) -> Option<SessionGuard> {
        let state = self.state();
        let mut sessions = state.sessions.iter();
        let is_its = |(_, row): &(&SessionId, &SessionRecord)| {
            row.state == SessionState::Active && row.client_id == client
        };
        let (session, row) = sessions.find(is_its)?;
        Some(SessionGuard {
            session: *session,
            opened_by: row.opened_by,
        })
    }

    /// The connection of `client`, which has this Will, is lost now.
    fn lose(&mut self, client: &[u8], expiry: SessionExpiry, publish: bool) -> StoreReply {
        let guard = self.guard_of(client).expect("a session");
        let observed_at = self.now;
        self.act(SessionAction::EndWill {
            guard,
            expiry,
            observed_at,
            publish,
        })
    }

    /// `CLIENT` had this Will, and is gone since `at(10)`.
    fn gone(&mut self, expiry: SessionExpiry, will: WillSpec) -> OperationId {
        let reply = self.connect(CLIENT, false, expiry, Some(will));
        let guard = opened(reply, self.w.epoch, self.sequence);
        self.now = seconds(10);
        assert!(is_committed(self.lose(CLIENT, expiry, true)));
        guard.opened_by.expect("its opening")
    }

    /// The Wills to publish now, and when the next one is due.
    fn due(&mut self) -> (Vec<OperationId>, Option<u64>) {
        let page = self
            .w
            .store
            .read_wills(None, self.now, 64, ReadBudget::PAGE);
        let page = page.expect("a page");
        let ids = page.items.as_slice().iter().map(|will| will.id);
        (ids.collect(), page.next_due)
    }

    /// The message of the Will `id` published now for `targets`.
    fn message(&mut self, id: OperationId, targets: &[SessionId]) -> Command {
        let sequence = self.next();
        let command = will_message(&self.state(), self.w.epoch, sequence, id, targets);
        published_at(command, self.now)
    }

    /// The broker starts again, `later` seconds after its last instant.
    fn restarted(self, reopen: &dyn Fn(S) -> S, later: u64) -> Self {
        let Self { w, now, .. } = self;
        let now = now + seconds(later);
        let mut store = reopen(w.store);
        clock(&mut store, MessageTime { logical: now });
        let epoch = open(&mut store);
        Self {
            w: World { store, epoch, ..w },
            sequence: 0,
            now,
        }
    }
}

/// `command`, the message of a Will, published at `now`.
fn published_at(command: Command, now: u64) -> Command {
    let mut canonical = Vec::new();
    let recipe = command.recipe.get();
    recipe
        .encode_canonical(&mut canonical)
        .expect("well formed");
    let decoded = Recipe::decode_canonical(&canonical, 64, 65_535).expect("the same");
    let Recipe::WillPublication(mut message) = decoded else {
        panic!("not the message of a Will");
    };
    message.now = MessageTime { logical: now };
    Command {
        recipe: FrozenRecipe::freeze(Recipe::WillPublication(message)).expect("well formed"),
        ..command
    }
}

fn is_committed(reply: StoreReply) -> bool {
    matches!(reply, StoreReply::Outcome(StoreOutcome::Committed(_)))
}

const REFUSED: StoreReply = StoreReply::Outcome(StoreOutcome::RejectedCertain(
    RejectReason::PreconditionFailed,
));

/// It is due when its delay has passed or its session ends, whichever comes
/// first. A read does not give it before, and says when to come back.
pub fn a_will_waits_for_its_delay_or_the_end_of_its_session<S: DurableStore>(make: Make<'_, S>) {
    for (delay, expiry, due) in [
        (0, SessionExpiry::Never, seconds(10)),
        (5, SessionExpiry::Never, seconds(15)),
        (5, SessionExpiry::After(60), seconds(15)),
        (60, SessionExpiry::After(5), seconds(15)),
        (
            u32::MAX,
            SessionExpiry::Never,
            seconds(10 + u64::from(u32::MAX)),
        ),
        (60, SessionExpiry::OnDisconnect, AT_ONCE),
    ] {
        let mut w = Wills::new(make, limits());
        let id = w.gone(expiry, waits(b"w", delay));
        assert_eq!(w.state().wills[&id].state, WillState::Due(due));
        if due > w.now {
            assert_eq!(w.due(), (vec![], Some(due)), "{delay} {expiry:?}");
            let early = w.message(id, &[]);
            assert_eq!(w.w.store.apply(&early).reply(), REFUSED);
            w.now = due - 1;
            assert_eq!(w.due(), (vec![], Some(due)));
            w.now = due;
        }
        assert_eq!(w.due(), (vec![id], None), "{delay} {expiry:?}");
        let message = w.message(id, &[]);
        assert!(w.w.store.apply(&message).committed_now());
        assert_eq!(w.due(), (vec![], None));
        assert_eq!(w.state().accounts.wills, 0);
    }
}

/// A client that resumes its session before that time takes its Will back
/// (MQTT-3.1.3-9), and may leave another one in its place. Any other CONNECT
/// waits until the Will is published.
pub fn a_session_resumed_in_time_takes_its_will_back<S: DurableStore>(make: Make<'_, S>) {
    let mut limits = limits();
    limits.references.wills = 1;
    let gone = |expiry| {
        let mut w = Wills::new(make, limits);
        let id = w.gone(expiry, waits(b"w", 5));
        (w, id)
    };
    let never = SessionExpiry::Never;
    for next in [None, Some(waits(b"other", 7))] {
        let (mut w, id) = gone(never);
        w.now = seconds(15) - 1;
        let session = w.state().wills[&id].session;
        let reply = w.connect(CLIENT, false, never, next.clone());
        let StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
            SessionChange::Opened {
                session: resumed,
                session_present: true,
                ..
            },
        ))) = reply
        else {
            panic!("{reply:?}");
        };
        assert_eq!(resumed, session);
        let state = w.state();
        let held: Vec<_> = state.wills.values().map(|held| held.spec.clone()).collect();
        assert_eq!(held, Vec::from_iter(next));
        assert!(!state.wills.contains_key(&id));
        w.now = seconds(100);
        assert_eq!(w.due(), (vec![], None), "the Will is published by nobody");
    }
    // Too late.
    let (mut w, id) = gone(never);
    w.now = seconds(15);
    assert_eq!(w.connect(CLIENT, false, never, None), REFUSED);
    assert_eq!(w.due(), (vec![id], None));
    // It does not resume the session.
    let (mut w, id) = gone(never);
    assert_eq!(w.connect(CLIENT, true, never, None), REFUSED);
    assert_eq!(w.due(), (vec![], Some(seconds(15))));
    // The session ends first: its Will is due at once, and of no other session.
    let guard = w.guard_of(CLIENT).expect("the session");
    let reason = SessionEndReason::Replaced;
    assert!(is_committed(w.act(SessionAction::Close { guard, reason })));
    assert_eq!(w.state().wills[&id].state, WillState::Due(AT_ONCE));
    assert_eq!(w.connect(CLIENT, false, never, None), REFUSED);
    assert_eq!(w.due(), (vec![id], None));
    let message = w.message(id, &[]);
    assert!(w.w.store.apply(&message).committed_now());
    assert!(is_committed(w.connect(CLIENT, false, never, None)));
    // The session has ended, though nobody has said so yet.
    let (mut w, _) = gone(SessionExpiry::After(5));
    w.now = seconds(15);
    assert_eq!(w.connect(CLIENT, false, never, None), REFUSED);
}

/// Nothing is published of a user who may not connect any more, not even what
/// waits.
pub fn a_will_that_waits_goes_with_its_user<S: DurableStore>(make: Make<'_, S>) {
    let mut w = Wills::new(make, limits());
    w.gone(SessionExpiry::Never, waits(b"w", 5));
    let other = b"other";
    let reply = w.connect(other, false, SessionExpiry::Never, None);
    let guard = opened(reply, w.w.epoch, w.sequence);
    let reason = SessionEndReason::PolicyRevoked;
    assert!(is_committed(w.act(SessionAction::Close { guard, reason })));
    assert!(w.state().wills.is_empty());
    assert_eq!(w.due(), (vec![], None));
}

/// A start takes the connections for lost at its first instant. What was due at
/// some instant stays so, however long the broker was stopped.
pub fn a_restart_does_not_count_a_delay_again<S: DurableStore>(
    make: Make<'_, S>,
    reopen: &dyn Fn(S) -> S,
) {
    let mut w = Wills::new(make, limits());
    let gone = w.gone(SessionExpiry::Never, waits(b"w", 50));
    for (client, expiry) in [
        (&b"never"[..], SessionExpiry::Never),
        (b"short", SessionExpiry::After(3)),
        (b"none", SessionExpiry::OnDisconnect),
    ] {
        assert!(is_committed(w.connect(
            client,
            false,
            expiry,
            Some(waits(client, 5))
        )));
    }
    let due = |w: &Wills<S>| -> Vec<_> {
        let state = w.state();
        let wills = state.wills.values();
        wills.map(|held| held.state).collect()
    };
    let mut w = w.restarted(reopen, 20);
    let first = [
        WillState::Due(seconds(60)),
        WillState::Due(seconds(35)),
        WillState::Due(seconds(33)),
        WillState::Due(AT_ONCE),
    ];
    assert_eq!(due(&w), first);
    assert_eq!(w.due().1, Some(seconds(33)));
    let mut w = w.restarted(reopen, 25);
    // The session of the third one has ended.
    let second = [first[0], first[1], first[3], first[3]];
    assert_eq!(due(&w), second);
    let (ids, next) = w.due();
    assert_eq!((ids.len(), next), (3, Some(seconds(60))));
    assert!(!ids.contains(&gone));
}

/// The message of a Will has the properties that its client gave it, and its
/// lifetime begins when it is published (MQTT-3.1.3-10).
pub fn a_will_is_published_as_it_was_asked<S: DurableStore>(
    make: Make<'_, S>,
    reopen: &dyn Fn(S) -> S,
) {
    let message = Arc::new(PublishProperties {
        payload_format_indicator: Some(1),
        content_type: Some(SharedBytes::copy_from(b"text", 8).expect("fits")),
        ..PublishProperties::default()
    });
    let spec = WillSpec {
        properties: WillProperties {
            delay: 5,
            expiry: Some(60),
            message: Some(message.clone()),
        },
        ..will(b"w", Qos::AtLeastOnce, true)
    };
    let mut w = Wills::new(make, limits());
    let id = w.gone(SessionExpiry::Never, spec.clone());
    let mut w = w.restarted(reopen, 100);
    assert_eq!(w.state().wills[&id].spec, spec);
    let target = w.w.b;
    let command = w.message(id, &[target]);
    assert!(w.w.store.apply(&command).committed_now());
    let publication = publication_id(w.w.epoch, w.sequence);
    let state = w.state();
    let row = &state.publications[&publication];
    let lifetime = MessageExpiry {
        observed: at(110),
        interval: 60,
    };
    assert_eq!(row.expiry, Some(lifetime));
    assert_eq!(row.properties, Some(message));
    assert_eq!(state.retained[&b"w"[..]].publication, publication);
}

/// A Will may go because its session ends: the broker's time is then no earlier
/// than that end, whatever the clocks say at the next start. The session is not
/// there any more.
pub fn the_time_of_a_published_will_is_not_forgotten<S: DurableStore>(
    make: Make<'_, S>,
    reopen: &dyn Fn(S) -> S,
) {
    let mut w = Wills::new(make, limits());
    let id = w.gone(SessionExpiry::After(5), waits(b"w", 60));
    w.now = seconds(15);
    let message = w.message(id, &[]);
    assert!(w.w.store.apply(&message).committed_now());
    let anchor = w.state().session_clock.expect("a clock");
    assert_eq!(anchor.logical, seconds(15));
    let mut store = reopen(w.w.store);
    open(&mut store);
    let state = store.snapshot().expect("a healthy store");
    let rows = state.sessions.values();
    assert!(!rows.clone().any(|row| row.client_id == CLIENT));
}

/// The clients of a history.
const CLIENTS: [&[u8]; 4] = [b"c-0", b"c-1", b"c-2", b"c-3"];

/// How often a history met each thing it is there to meet.
#[derive(Debug, Default)]
struct Met {
    taken_back: u32,
    refused: u32,
    waited: u32,
    published: u32,
    restarts: u32,
}

/// Clients that connect with a Will or without, leave, come back in time or too
/// late, sessions that end, and starts: a store answers and holds what the
/// reference does, and gives the same Wills at each instant.
pub fn a_store_keeps_wills_as_the_reference_does<S: DurableStore>(
    make: Make<'_, S>,
    reopen: &dyn Fn(S) -> S,
) {
    let mut met = Met::default();
    for seed in 0..12 {
        let mut limits = limits();
        limits.references.wills = 3;
        let mut random = Random(seed);
        let mut reference = Wills::new(&MemoryStore::create, limits);
        let mut store = Wills::new(make, limits);
        for _ in 0..250 {
            let client = CLIENTS[random.below(CLIENTS.len())];
            let expiry = [
                SessionExpiry::Never,
                SessionExpiry::After(1 + random.below(12) as u32),
                SessionExpiry::OnDisconnect,
            ][random.below(3)];
            let state = reference.state();
            let step = random.below(20);
            if step == 0 {
                let later = random.below(9) as u64;
                let as_it_was = |_| MemoryStore::reopen(state.clone());
                reference = reference.restarted(&as_it_was, later);
                store = store.restarted(reopen, later);
                met.restarts += 1;
            }
            let later = seconds(1) * random.below(4) as u64 / 2;
            for w in [&mut reference.now, &mut store.now] {
                *w += later;
            }
            let guard = reference.guard_of(client);
            let row = guard.map(|guard| state.sessions[&guard.session].clone());
            let connected = row.as_ref().is_some_and(|row| {
                row.detached.is_none()
                    && row
                        .opened_by
                        .is_some_and(|id| id.epoch() == reference.w.epoch)
            });
            let answers = match step {
                1..=7 if !connected => {
                    let clean = random.below(4) == 0;
                    let will = (random.below(4) != 0).then(|| {
                        let mut will = waits(client, random.below(10) as u32);
                        will.properties.expiry = (random.below(2) == 0).then_some(30);
                        will.retain = random.below(3) == 0;
                        will
                    });
                    let of_it = |w: &DurableState| {
                        w.wills
                            .values()
                            .any(|held| held.client_id.as_slice() == client)
                    };
                    let left = of_it(&state);
                    let answers = (
                        reference.connect(client, clean, expiry, will.clone()),
                        store.connect(client, clean, expiry, will),
                    );
                    met.taken_back += u32::from(left && is_committed(answers.0));
                    met.refused += u32::from(left && answers.0 == REFUSED);
                    Some(answers)
                }
                8..=13 if connected => {
                    let publish = random.below(5) != 0;
                    Some((
                        reference.lose(client, expiry, publish),
                        store.lose(client, expiry, publish),
                    ))
                }
                14 | 15 => guard.map(|guard| {
                    let reason = [SessionEndReason::Replaced, SessionEndReason::PolicyRevoked]
                        [random.below(2)];
                    let close = SessionAction::Close { guard, reason };
                    (reference.act(close.clone()), store.act(close))
                }),
                _ => None,
            };
            if let Some((expected, found)) = answers {
                assert_eq!(found, expected, "seed {seed}");
            }
            let expected = reference.due();
            assert_eq!(store.due(), expected, "seed {seed}");
            met.waited += u32::from(expected.1.is_some());
            if step >= 16
                && let Some(id) = random.one_of(&expected.0)
            {
                let targets = [reference.w.b];
                let retained = state.wills.get(&id).is_some_and(|will| will.spec.retain);
                let targets = if retained { &[][..] } else { &targets[..] };
                let message = reference.message(id, targets);
                store.sequence = reference.sequence;
                let answer = reference.w.store.apply(&message);
                assert_eq!(store.w.store.apply(&message), answer);
                met.published += u32::from(answer.committed_now());
            }
            assert_eq!(store.state(), reference.state(), "seed {seed}");
        }
    }
    let Met {
        taken_back,
        refused,
        waited,
        published,
        restarts,
    } = met;
    let least = [taken_back, refused, waited, published, restarts];
    assert!(least.iter().all(|times| *times > 20), "{met:?}");
}

pub fn all<S: DurableStore>(make: Make<'_, S>, reopen: &dyn Fn(S) -> S) {
    a_will_waits_for_its_delay_or_the_end_of_its_session(make);
    a_session_resumed_in_time_takes_its_will_back(make);
    a_will_that_waits_goes_with_its_user(make);
    a_restart_does_not_count_a_delay_again(make, reopen);
    a_will_is_published_as_it_was_asked(make, reopen);
    the_time_of_a_published_will_is_not_forgotten(make, reopen);
    a_store_keeps_wills_as_the_reference_does(make, reopen);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reference_keeps_a_will_until_it_is_due() {
        all(&MemoryStore::create, &|store| {
            MemoryStore::reopen(store.snapshot().expect("a healthy store"))
        });
    }
}
