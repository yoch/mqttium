//! A store opened under other limits than those it was made with: what it
//! holds decides, not the limits it had. One generic body; each store runs
//! the same one.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::account_conformance::{self, Reopen, finish_of};
use super::conformance::{
    TOPIC, World, accounts_match_what_is_held, admission_in, altered, budget_for, fixture_limits,
    message_bytes, open, operation_id, publication_id,
};
use super::durable::*;
use super::ownership_conformance::{claim_of, open_command, opened, will};
use super::retained_conformance::admitted;
use mqttiumd_contract::capacity::{BoundedVec, ExchangeSlots, Resource};
use mqttiumd_contract::command::{
    ChangeSubscriptions, Command, FinishDelivery, FrozenRecipe, Recipe,
};
use mqttiumd_contract::ids::{DeliveryId, OutboundPacketId, Revision, StoreIncarnation};
use mqttiumd_contract::outcome::{RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::SubscriptionChange;
use mqttiumd_contract::receipts::{
    ReceiptClosure, ReceiptCollection, ReceiptCollectionReply, ReceiptOrigin,
};
use mqttiumd_contract::session::{SessionAction, SessionEndReason, SessionGuard, SessionLifecycle};
use mqttiumd_contract::will::WillSpec;

const PAYLOAD: [u8; 100] = [7; 100];

/// Every file under `dir` that holds something, with what it holds: what a
/// refused start leaves as it was. Beside a file that was only read there may
/// be the lock of its writer and an empty write-ahead log, and the memory the
/// connections of SQLite share, which hold nothing of the store.
pub fn every_file(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut directories = vec![dir.to_path_buf()];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                directories.push(path);
                continue;
            }
            let held = std::fs::read(&path).unwrap();
            if !(held.is_empty() || path.to_string_lossy().ends_with("-shm")) {
                files.insert(path, held);
            }
        }
    }
    files
}

/// A store that holds something of all that a limit bounds: two messages, a
/// delivery under way, a filter of two subscribers.
fn filled<S: DurableStore>(make: &dyn Fn(StoreIncarnation, Limits) -> S) -> World<S> {
    let mut w = World::new(make);
    for (sequence, targets) in [(1, vec![w.b, w.c]), (2, vec![w.b])] {
        let command = w.admission(sequence, sequence as u16, &PAYLOAD, &targets);
        assert!(w.store.apply(&command).committed_now());
    }
    let delivery = *w
        .store
        .snapshot()
        .unwrap()
        .obligations
        .keys()
        .next()
        .unwrap();
    let claim = claim_of(&w, 3, delivery, w.b, 1);
    assert!(w.store.apply(&claim).committed_now());
    w
}

/// The same with something in each share of the budget, retained messages and a
/// Will, and a session with several filters.
fn of_every_share<S: DurableStore>(make: &dyn Fn(StoreIncarnation, Limits) -> S) -> World<S> {
    let mut w = filled(make);
    for (sequence, topic) in [(4, b"kept/a"), (5, b"kept/b")] {
        let message = admitted(&w, sequence, topic, &[7; 1_000], Qos::AtLeastOnce, &[]);
        assert!(w.store.apply(&message).committed_now());
    }
    let will = WillSpec {
        payload: SharedBytes::copy_from(&PAYLOAD, 256).expect("fits"),
        ..will(TOPIC, Qos::AtLeastOnce, false)
    };
    let open = open_command(w.epoch, 6, b"p1-will", None, None, true, Some(will));
    assert!(w.store.apply(&open).committed_now());
    // One session has more filters than any filter has subscribers.
    for filter in [b"more/a", b"more/b"] {
        let route = AdminCommand::AddRoute {
            topic: filter.to_vec(),
            session: w.b,
            qos: Qos::AtLeastOnce,
        };
        w.store.admin(route).expect("the filter is added");
    }
    w
}

/// The lowest limits under which a store that holds `held` opens.
fn tight(limits: Limits, held: &Held) -> Limits {
    let budget = &limits.budget;
    let retained = 2 * held.accounts.retained_share(budget);
    let wills = 8 * held.accounts.will_share(budget);
    Limits {
        budget: Budget::of(held.accounts.stored_bytes(budget).max(retained).max(wills)),
        references: Shares::of(held.accounts.references.get() + held.accounts.wills),
        exchange_slots: held.accounts.exchange_slots,
        receipt_slots: ReceiptLimit::of(held.accounts.receipt_slots.get()),
        max_sessions: held.sessions as usize,
        max_subscriptions: held.subscriptions as usize,
        max_subscriptions_per_session: held.session_subscriptions as usize,
        max_route_targets: held.route_targets as usize,
        max_retained_topics: held.accounts.retained as usize,
        max_wills: held.accounts.wills as usize,
        ..limits
    }
}

/// Each limit one below what the store holds refuses it by its name, and
/// leaves it as it was; those that are just enough become its own.
pub fn a_limit_below_what_is_held_is_refused_by_name<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: Reopen<'_, S>,
) {
    let mut store = of_every_share(make).store;
    let before = store.snapshot().unwrap();
    let held = Held::of(&before);
    let tight = tight(before.limits, &held);
    let budget = |budget| Limits { budget, ..tight };
    let stored = held.accounts.stored_bytes(&tight.budget);
    let retained = held.accounts.retained_share(&tight.budget);
    let wills = held.accounts.will_share(&tight.budget);
    let bounded = [
        (
            "max_sessions",
            held.sessions,
            Limits {
                max_sessions: tight.max_sessions - 1,
                ..tight
            },
        ),
        (
            "max_subscriptions",
            held.subscriptions,
            Limits {
                max_subscriptions: tight.max_subscriptions - 1,
                ..tight
            },
        ),
        (
            "max_subscriptions_per_session",
            held.session_subscriptions,
            Limits {
                max_subscriptions_per_session: tight.max_subscriptions_per_session - 1,
                ..tight
            },
        ),
        (
            "max_route_targets",
            held.route_targets,
            Limits {
                max_route_targets: tight.max_route_targets - 1,
                ..tight
            },
        ),
        (
            "max_retained_topics",
            held.accounts.retained,
            Limits {
                max_retained_topics: tight.max_retained_topics - 1,
                ..tight
            },
        ),
        (
            "max_wills",
            held.accounts.wills,
            Limits {
                max_wills: tight.max_wills - 1,
                ..tight
            },
        ),
        (
            "references",
            tight.references.whole,
            Limits {
                references: Shares::of(tight.references.whole - 1),
                ..tight
            },
        ),
        (
            "exchange_slots",
            tight.exchange_slots.get(),
            Limits {
                exchange_slots: ExchangeSlots::new(tight.exchange_slots.get() - 1),
                ..tight
            },
        ),
        (
            "receipt_slots",
            tight.receipt_slots.slots,
            Limits {
                receipt_slots: ReceiptLimit::of(tight.receipt_slots.slots - 1),
                ..tight
            },
        ),
        ("stored_bytes", stored, budget(Budget::of(stored - 1))),
        (
            "retained_bytes",
            retained,
            budget(Budget {
                retained: retained - 1,
                ..tight.budget
            }),
        ),
        (
            "will_bytes",
            wills,
            budget(Budget {
                wills: wills - 1,
                ..tight.budget
            }),
        ),
    ];
    for (limit, held, limits) in bounded {
        assert!(held > 0, "the store holds something of {limit}");
        let refused = reopen(Some(store), limits.into()).err();
        assert_eq!(
            refused,
            Some(OverLimit {
                limit,
                held,
                allowed: held - 1
            })
        );
        store = reopen(None, before.limits.into()).expect("under the limits it had");
        assert_eq!(store.snapshot().unwrap(), before, "after {limit}");
    }
    let mut store = reopen(Some(store), tight.into()).expect("what it holds fits");
    open(&mut store);
    let after = store.snapshot().unwrap();
    assert_eq!(after.limits, tight);
    assert_eq!(Held::of(&after), held);
}

/// A budget calculated lower than what the store holds refuses no start: the
/// store opens as it was, takes no new message, and takes some again once
/// enough is released. It starts too with the same budget written as an
/// amount: only a lower one refuses it.
pub fn a_calculated_budget_refuses_no_start<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: Reopen<'_, S>,
) {
    let mut w = filled(make);
    let before = w.store.snapshot().unwrap();
    let held = before.accounts.stored_bytes(&before.limits.budget);
    let limits = Limits {
        budget: Budget::of(held - 1),
        ..before.limits
    };
    let calculated = RunLimits {
        limits,
        calculated: true,
        calculated_count: false,
    };
    let full = RejectReason::CapacityExceeded(Resource::PayloadBytes);
    let content = |state: DurableState| (state.payloads, state.obligations, state.outbound);
    let kept = content(before);
    // The second run finds the store over the limits it has already.
    for sequence in [10, 11] {
        w.store = reopen(Some(w.store), calculated).expect("it starts");
        w.epoch = open(&mut w.store);
        let message = w.admission(sequence, sequence as u16, &PAYLOAD, &[w.b]);
        assert!(is_refused(w.store.apply(&message).reply(), full));
        let state = w.store.snapshot().unwrap();
        assert_eq!(state.limits, limits);
        assert_eq!(content(state), kept);
    }
    let lower = Limits {
        budget: Budget::of(held - 2),
        ..limits
    };
    let refused = reopen(Some(w.store), lower.into()).err();
    assert_eq!(
        refused,
        Some(OverLimit {
            limit: "stored_bytes",
            held,
            allowed: lower.budget.stored,
        })
    );
    w.store = reopen(None, limits.into()).expect("it starts");
    w.epoch = open(&mut w.store);
    for session in [w.b, w.c] {
        let deleted = w.store.admin(AdminCommand::DeleteSession { session });
        assert!(deleted.is_ok(), "{deleted:?}");
    }
    w.route_revision = w.store.snapshot().unwrap().route_revision;
    let message = w.admission(12, 12, &PAYLOAD, &[w.producer]);
    assert!(w.store.apply(&message).committed_now());
}

/// A store over a limit takes a group of commands as it takes them one by one:
/// each is compared with what the one before it left, not with what the group
/// found. `from` makes a store of a state, `group` applies commands together.
pub fn a_group_over_a_limit_only_goes_down<S: DurableStore>(
    from: &dyn Fn(&DurableState) -> S,
    group: &dyn Fn(&mut S, &[&Command]) -> Vec<Applied>,
) {
    let mut w = World::with_limits(&MemoryStore::create, account_conformance::limits());
    for sequence in 1..=3 {
        let message = w.admission(sequence, sequence as u16, &PAYLOAD, &[w.b]);
        assert!(w.store.apply(&message).committed_now());
    }
    let queue: Vec<_> = w
        .store
        .snapshot()
        .unwrap()
        .obligations
        .into_keys()
        .collect();
    for (sequence, delivery) in (4..).zip(&queue[..2]) {
        let claim = claim_of(&w, sequence, *delivery, w.b, sequence as u16);
        assert!(w.store.apply(&claim).committed_now());
    }
    let mut state = w.store.snapshot().unwrap();
    // Over by what a message leaves when it ends: its topic stays with its
    // exchange. The next is smaller, and there is no room for it before the
    // second has ended too.
    let released = message_bytes(1, PAYLOAD.len() as u64);
    state.limits.budget = Budget::of(budget_for(
        state.accounts.message_share(&state.limits.budget) - released,
    ));
    let end = |sequence, delivery| {
        let claimed = &state.outbound[&delivery];
        finish_of(operation_id(w.epoch, sequence), delivery, claimed)
    };
    let another = |sequence| w.admission(sequence, sequence as u16, b"smaller", &[w.b]);
    let commands = [end(6, queue[0]), another(7), end(8, queue[1]), another(9)];

    let mut one_by_one = from(&state);
    let expected: Vec<_> = commands.iter().map(|one| one_by_one.apply(one)).collect();
    let taken: Vec<_> = expected.iter().map(Applied::committed_now).collect();
    assert_eq!(taken, [true, false, true, true]);
    let mut together = from(&state);
    let commands: Vec<&Command> = commands.iter().collect();
    assert_eq!(group(&mut together, &commands), expected);
    let after = together.snapshot().unwrap();
    assert_eq!(accounts_match_what_is_held(&after), Ok(()));
    assert_eq!(after, one_by_one.snapshot().unwrap());
}

/// The bounds of one message are those of the messages to come: what is
/// stored is recovered, read and ended whatever they are.
pub fn a_bound_of_one_message_applies_to_the_next_ones<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: Reopen<'_, S>,
) {
    let w = filled(make);
    let before = w.store.snapshot().unwrap();
    let (revision, producer, b) = (w.route_revision, w.producer, w.b);
    let admission = |epoch, sequence: u64, length: usize| {
        let payload = &PAYLOAD[..length];
        admission_in(
            epoch,
            revision,
            producer,
            sequence,
            sequence as u16,
            payload,
            &[b],
        )
    };
    let least = Limits {
        max_targets_per_admission: 1,
        max_topic_bytes: 1,
        max_payload_bytes: 1,
        ..before.limits
    };
    let mut store = reopen(Some(w.store), least.into()).expect("one message is not compared");
    let epoch = open(&mut store);
    let state = store.snapshot().unwrap();
    assert_eq!(
        (&state.publications, &state.payloads),
        (&before.publications, &before.payloads)
    );
    assert_eq!(state.operations, before.operations);
    let page = store.read_work(b, None, 8).expect("the queue is read");
    assert_eq!(page.items.len(), 2);
    assert!(
        page.items
            .as_slice()
            .iter()
            .all(|item| item.payload.as_slice() == PAYLOAD)
    );
    let mut cursor = None;
    loop {
        let page = store.recover(cursor, 4).expect("the state is recovered");
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    let refused = StoreReply::Outcome(StoreOutcome::RejectedCertain(
        RejectReason::PreconditionFailed,
    ));
    // Its topic is longer than one byte.
    assert_eq!(store.apply(&admission(epoch, 4, 1)).reply(), refused);

    let shorter = Limits {
        max_payload_bytes: 99,
        ..before.limits
    };
    let mut store = reopen(Some(store), shorter.into()).expect("one message is not compared");
    let epoch = open(&mut store);
    assert_eq!(store.apply(&admission(epoch, 5, 100)).reply(), refused);
    assert!(store.apply(&admission(epoch, 6, 99)).committed_now());
}

/// A command that the limits of its run refused, among others that they did
/// not, and limits under which it would have been accepted.
pub struct Refusal<S> {
    pub world: World<S>,
    pub refused: Command,
    pub roomier: Limits,
}

impl<S: DurableStore> Refusal<S> {
    /// The state its run left, the command it refused and the limits that
    /// would have accepted it.
    pub fn left(self) -> (DurableState, Command, Limits) {
        let state = self.world.store.snapshot().expect("the state");
        (state, self.refused, self.roomier)
    }
}

fn frozen(recipe: Recipe) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(recipe).expect("well formed"),
        payload: None,
        digest: None,
    }
}

fn is_refused(reply: StoreReply, reason: RejectReason) -> bool {
    reply == StoreReply::Outcome(StoreOutcome::RejectedCertain(reason))
}

/// A subscription one receiver too many for its filter, then two messages. A
/// replay that accepted it would refuse them: they were matched before the
/// change of the subscriptions it makes.
pub fn a_refused_subscription<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) -> Refusal<S> {
    let roomier = fixture_limits();
    let limits = Limits {
        max_route_targets: 2,
        ..roomier
    };
    let mut w = World::with_limits(make, limits);
    let change = SubscriptionChange {
        topic: SharedBytes::copy_from(TOPIC, 256).expect("fits"),
        subscribe: true,
    };
    let refused = frozen(Recipe::ChangeSubscriptions(ChangeSubscriptions {
        operation: operation_id(w.epoch, 1),
        session: w.producer,
        session_revision: Revision::new(1),
        route_revision: w.route_revision,
        changes: BoundedVec::from_slice(&[change], 1).expect("fits"),
    }));
    assert!(is_refused(
        w.store.apply(&refused).reply(),
        RejectReason::CapacityExceeded(Resource::References)
    ));
    for sequence in [2, 3] {
        let command = w.admission(sequence, sequence as u16, &PAYLOAD, &[w.b, w.c]);
        assert!(w.store.apply(&command).committed_now());
    }
    Refusal {
        world: w,
        refused,
        roomier,
    }
}

/// A message one too many for the budget, then one delivered, and another in
/// its place.
pub fn a_refused_message<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) -> Refusal<S> {
    let each = message_bytes(1, (PAYLOAD.len() + TOPIC.len()) as u64);
    refused_message_under(make, Budget::of(budget_for(2 * each)))
}

/// The same in a store of a program that shares the budget in other parts and
/// counts less beside the content of a message: this one would have refused
/// the second message too.
pub fn a_refused_message_counted_otherwise<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) -> Refusal<S> {
    let messages = 2 * (PAYLOAD.len() + TOPIC.len() + 64) as u64;
    let budget = Budget {
        stored: 2 * messages,
        retained: messages / 2,
        wills: messages,
        message: 64,
        recipient: 16,
    };
    refused_message_under(make, budget)
}

/// `budget` has room for two of the messages.
fn refused_message_under<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    budget: Budget,
) -> Refusal<S> {
    let roomier = fixture_limits();
    let limits = Limits { budget, ..roomier };
    let mut w = World::with_limits(make, limits);
    let message = |n: u16| w.admission(n.into(), n, &PAYLOAD, &[w.b]);
    let messages = [1, 2, 3, 4].map(message);
    for command in &messages[..2] {
        assert!(w.store.apply(command).committed_now());
    }
    assert!(is_refused(
        w.store.apply(&messages[2]).reply(),
        RejectReason::CapacityExceeded(Resource::PayloadBytes)
    ));
    let delivery = DeliveryId {
        publication: publication_id(w.epoch, 1),
        index: 0,
    };
    let claim = claim_of(&w, 5, delivery, w.b, 1);
    let finish = frozen(Recipe::FinishDelivery(FinishDelivery {
        operation: operation_id(w.epoch, 6),
        delivery,
        target: w.b,
        target_revision: Revision::new(1),
        packet_id: OutboundPacketId::new(1).expect("non-zero"),
        claim: operation_id(w.epoch, 5),
    }));
    // The first exchange keeps its topic until its release.
    let release = w.release(7, 1, 1);
    for command in [&claim, &finish, &release, &messages[3]] {
        assert!(w.store.apply(command).committed_now(), "{command:?}");
    }
    let [_, _, refused, _] = messages;
    Refusal {
        world: w,
        refused,
        roomier,
    }
}

/// A message one too many for their number, in a store of a program that keeps
/// no place for the Wills, nor any receipt for what ends a message once it
/// collects them: this one would have refused the last message it took for the
/// one reason, and each of them for the other.
pub fn a_refused_message_shared_otherwise<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) -> Refusal<S> {
    const MESSAGES: u16 = 8;
    let roomier = Limits {
        exchange_slots: ExchangeSlots::new(32),
        receipt_slots: ReceiptLimit::of(1_024),
        ..fixture_limits()
    };
    let limits = Limits {
        references: Shares {
            whole: MESSAGES.into(),
            wills: 0,
        },
        receipt_slots: ReceiptLimit {
            slots: 64,
            control: 0,
        },
        ..roomier
    };
    let mut w = World::with_limits(make, limits);
    let collected = w.store.collect_receipts(ReceiptCollection {
        closure: ReceiptClosure::empty(ReceiptOrigin::of(operation_id(w.epoch, 1))),
        limit: 1,
    });
    assert!(matches!(
        collected,
        Ok(ReceiptCollectionReply::Applied { .. })
    ));
    let message = |w: &World<S>, n: u16| w.admission(n.into(), n, &PAYLOAD, &[w.b]);
    for n in 1..=MESSAGES {
        let command = message(&w, n);
        assert!(w.store.apply(&command).committed_now(), "{n}");
    }
    let refused = message(&w, MESSAGES + 1);
    assert!(is_refused(
        w.store.apply(&refused).reply(),
        RejectReason::CapacityExceeded(Resource::References)
    ));
    Refusal {
        world: w,
        refused,
        roomier,
    }
}

/// A store filled by a program that counted less for each message holds more
/// than its limit as this one counts it. The same limit refuses neither this
/// start nor the next: the store takes no new message, and takes some again
/// once enough is acknowledged. A lower one refuses it.
pub fn the_same_budget_counted_otherwise_refuses_no_start<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: Reopen<'_, S>,
) {
    const MESSAGES: u16 = 8;
    let content = (PAYLOAD.len() + TOPIC.len()) as u64;
    let limits = Limits {
        budget: Budget::of(budget_for(u64::from(MESSAGES) * (1_024 + content))),
        ..account_conformance::limits()
    };
    let last = Limits {
        budget: Budget {
            message: 1_024,
            recipient: 256,
            ..limits.budget
        },
        ..limits
    };
    let full = RejectReason::CapacityExceeded(Resource::PayloadBytes);
    let message = |w: &World<S>, n: u16| {
        altered(&w.admission(n.into(), n, &PAYLOAD, &[w.b]), |admit| {
            admit.qos = Qos::AtLeastOnce;
            admit.costs.exchange_slots = ExchangeSlots::ZERO;
        })
    };
    let mut w = World::with_limits(make, last);
    for n in 1..=MESSAGES {
        assert!(w.store.apply(&message(&w, n)).committed_now(), "{n}");
    }
    let refused = w.store.apply(&message(&w, MESSAGES + 1)).reply();
    assert!(is_refused(refused, full));

    let lower = Limits {
        budget: Budget::of(limits.budget.stored - 1),
        ..limits
    };
    assert_eq!(
        reopen(Some(w.store), lower.into()).err(),
        Some(OverLimit {
            limit: "stored_bytes",
            held: message_bytes(MESSAGES.into(), u64::from(MESSAGES) * content),
            allowed: lower.budget.stored,
        })
    );
    // The second run finds the store over a limit counted as its own.
    let mut closed = None;
    for _ in 0..2 {
        let mut store = reopen(closed, limits.into()).expect("the same limit");
        w.epoch = open(&mut store);
        w.store = store;
        assert!(is_refused(w.store.apply(&message(&w, 1)).reply(), full));
        let state = w.store.snapshot().unwrap();
        assert_eq!(state.limits, limits);
        assert_eq!(state.payloads.len(), usize::from(MESSAGES));
        closed = Some(w.store);
    }
    w.store = closed.expect("it is open");
    let queue = w.store.snapshot().unwrap().obligations.into_keys();
    let accepted: Vec<_> = (0..3)
        .zip(queue)
        .map(|(n, delivery)| {
            let sequence = 2 + 3 * n;
            let claim = claim_of(&w, sequence, delivery, w.b, sequence as u16);
            assert!(w.store.apply(&claim).committed_now());
            let state = w.store.snapshot().unwrap();
            let acknowledged = finish_of(
                operation_id(w.epoch, sequence + 1),
                delivery,
                &state.outbound[&delivery],
            );
            assert!(w.store.apply(&acknowledged).committed_now());
            let next = message(&w, sequence as u16 + 2);
            w.store.apply(&next).committed_now()
        })
        .collect();
    assert_eq!(accepted, [false, false, true]);
}

/// A store records how its budget was shared and counted. Another program
/// compares what it holds as itself counts it: a lower amount refuses the
/// store and leaves it as it was, and a higher one becomes its own, with all
/// that the store answered.
pub fn a_budget_counted_otherwise_is_read<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: Reopen<'_, S>,
) {
    let Refusal {
        world,
        refused,
        roomier,
    } = a_refused_message_counted_otherwise(make);
    let full = RejectReason::CapacityExceeded(Resource::PayloadBytes);
    let before = world.store.snapshot().unwrap();
    let held = before.accounts.stored_bytes(&roomier.budget);
    assert!(held > before.limits.budget.stored);
    let roomier = Limits {
        exchange_slots: ExchangeSlots::new(32),
        receipt_slots: ReceiptLimit::of(64),
        ..roomier
    };
    let under = |stored| Limits {
        budget: Budget::of(stored),
        ..roomier
    };
    let over = Some(OverLimit {
        limit: "stored_bytes",
        held,
        allowed: before.limits.budget.stored - 1,
    });
    let lower = under(before.limits.budget.stored - 1);
    assert_eq!(reopen(Some(world.store), lower.into()).err(), over);
    let store = reopen(None, before.limits.into()).expect("the program that wrote it");
    assert_eq!(store.snapshot().unwrap(), before);

    // Just enough: it opens, and has no room.
    let mut store = reopen(Some(store), under(held).into()).expect("what it holds fits");
    let message = |epoch, sequence: u16| {
        let (routes, sender, to) = (before.route_revision, world.producer, [world.b]);
        admission_in(
            epoch,
            routes,
            sender,
            sequence.into(),
            sequence,
            &PAYLOAD,
            &to,
        )
    };
    let epoch = open(&mut store);
    assert!(is_refused(store.apply(&message(epoch, 8)).reply(), full));
    assert_eq!(store.snapshot().unwrap().limits, under(held));

    // What it takes under the budget of this program is there in the next
    // run: nothing is decided again under the one that the store had first.
    let mut store = reopen(Some(store), roomier.into()).expect("there is room");
    let epoch = open(&mut store);
    for sequence in 9..13 {
        assert!(store.apply(&message(epoch, sequence)).committed_now());
    }
    let last = store.snapshot().unwrap();
    assert_eq!(last.limits, roomier);
    assert_eq!(last.payloads.len(), before.payloads.len() + 4);
    let mut store = reopen(Some(store), roomier.into()).expect("its own limits");
    let after = store.snapshot().unwrap();
    assert_eq!(after.limits, roomier);
    assert_eq!(content(after, &last), last);
    assert!(is_refused(store.apply(&refused).reply(), full));
}

/// A session one too many, then one that ends, another in its place, and a
/// message to it. A replay that accepted the first would give it the identity
/// of the second, and its message.
pub fn a_refused_session<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) -> Refusal<S> {
    let roomier = fixture_limits();
    let limits = Limits {
        max_sessions: 3,
        ..roomier
    };
    let mut w = World::with_limits(make, limits);
    let refused = open_command(w.epoch, 1, b"late", None, None, true, None);
    assert!(is_refused(
        w.store.apply(&refused).reply(),
        RejectReason::SessionCapacityExceeded
    ));
    let end = frozen(Recipe::SessionLifecycle(SessionLifecycle {
        operation: operation_id(w.epoch, 2),
        action: SessionAction::Close {
            guard: SessionGuard {
                session: w.c,
                opened_by: None,
            },
            reason: SessionEndReason::Disconnect,
        },
    }));
    assert!(w.store.apply(&end).committed_now());
    let next = open_command(w.epoch, 3, b"next", None, None, true, None);
    let next = opened(w.store.apply(&next).reply(), w.epoch, 3).session;
    let routes = w.store.snapshot().unwrap().route_revision;
    let message = admission_in(w.epoch, routes, w.producer, 4, 4, &PAYLOAD, &[next]);
    assert!(w.store.apply(&message).committed_now());
    Refusal {
        world: w,
        refused,
        roomier,
    }
}

/// What a store holds, but for the limits it is under and for its revision,
/// which their change moves.
fn content(state: DurableState, like: &DurableState) -> DurableState {
    DurableState {
        limits: like.limits,
        revision: like.revision,
        ..state
    }
}

/// What the limits of a run refused stays refused in the next one, whatever
/// room it has, and all it acknowledged is there.
fn stays_refused<S: DurableStore>(refusal: Refusal<S>, reopen: Reopen<'_, S>) {
    let Refusal {
        world,
        refused,
        roomier,
    } = refusal;
    let before = world.store.snapshot().unwrap();
    let answer = before.operations[&refused.recipe.operation()].decision;
    assert!(matches!(answer, Decision::Rejected(_)));
    let mut store = reopen(Some(world.store), roomier.into()).expect("it holds less");
    assert_eq!(content(store.snapshot().unwrap(), &before), before);
    open(&mut store);
    let after = store.snapshot().unwrap();
    assert_eq!(after.limits, roomier);
    assert_eq!(after.operations, before.operations);
    let Decision::Rejected(reason) = answer else {
        unreachable!()
    };
    assert!(is_refused(store.apply(&refused).reply(), reason));
    assert_eq!(store.snapshot().unwrap(), after);
    // Under the limits of this run from here on.
    let mut store = reopen(Some(store), roomier.into()).expect("under its own limits");
    assert_eq!(store.snapshot().unwrap(), after);
    assert!(is_refused(store.apply(&refused).reply(), reason));
}

pub fn a_refused_subscription_stays_refused<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: Reopen<'_, S>,
) {
    stays_refused(a_refused_subscription(make), reopen);
}

pub fn a_refused_message_stays_refused<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: Reopen<'_, S>,
) {
    stays_refused(a_refused_message(make), reopen);
}

pub fn a_refused_message_shared_otherwise_stays_refused<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: Reopen<'_, S>,
) {
    stays_refused(a_refused_message_shared_otherwise(make), reopen);
}

pub fn a_refused_session_stays_refused<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: Reopen<'_, S>,
) {
    stays_refused(a_refused_session(make), reopen);
}
