//! Several commands in one group are answered, and leave the state, as if
//! they came one after the other.
use mqttiumd_contract::capacity::{ExchangeSlots, PayloadBytes, Resource};
use mqttiumd_contract::ids::{Revision, RunEpoch, SessionId};
use mqttiumd_contract::outcome::{CommitFacts, StoreViolation};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::session::{
    SessionAction, SessionChange, SessionEndReason, SessionExpiry, SessionGuard, SessionLifecycle,
};
use mqttiumd_contract::will::WillSpec;
use mqttiumd_lab::store::conformance::{
    TOPIC, admission_in, altered, budget_for, message_bytes, operation_id, publication_id,
};
use mqttiumd_store_api::{Decision, UnknownCause};
use mqttiumd_store_volatile::{GroupRefused, LOG_MAX_GROUP};

use super::*;

/// One admission towards `b` and `c` and its release, numbered `n`.
pub(super) fn pair<S>(world: &World<S>, n: u64) -> [Command; 2] {
    let packet = u16::try_from(n).expect("fits");
    [
        world.admission(2 * n, packet, b"payload", &[world.b, world.c]),
        world.release(2 * n + 1, packet, 2 * n),
    ]
}

pub(super) fn pairs<S>(world: &World<S>, numbers: std::ops::RangeInclusive<u64>) -> Vec<Command> {
    numbers.flat_map(|n| pair(world, n)).collect()
}

#[test]
fn admissions_with_fan_out_and_their_releases_commit_as_one_group() {
    each_case(|case| {
        let mut twin = Twin::new(case, roomy());
        let before = twin.state().revision;
        let commands = pairs(&twin.sequential, 1..=4);
        let replies = twin.compare(&commands);
        assert_eq!(committed_now(&replies), [true; 8]);
        assert_eq!(wrote(&replies), [true; 8]);
        let state = twin.state();
        assert_eq!(state.revision, before + 8, "one revision for each member");
        assert_eq!(state.obligations.len(), 8, "two destinations each");
        assert!(state.inbound.is_empty(), "each release ended its exchange");
        // A second group continues from the state the first one left.
        let more = pairs(&twin.sequential, 5..=7);
        assert_eq!(committed_now(&twin.compare(&more)), [true; 6]);
        // Presented again after the store was closed, every member is answered
        // from its durable record.
        let held = twin.state();
        let mut twin = twin.reopen();
        let again = twin.compare(&commands);
        assert!(again.iter().all(|applied| matches!(
            applied.reply(),
            StoreReply::Outcome(StoreOutcome::Committed(_))
        ) && !applied.committed_now()
            && !applied.wrote()));
        assert_eq!(twin.state(), held);
    });
}

#[test]
fn claims_finishes_and_subscription_changes_see_the_earlier_members() {
    each_case(|case| {
        let mut twin = Twin::new(case, roomy());
        let world = &twin.sequential;
        let epoch = world.epoch;
        let first =
            |sequence, target, index| claim(epoch, sequence, delivery(epoch, 1, index), target, 7);
        let last = |sequence, target, index, claimed_as| {
            let delivery = delivery(epoch, 1, index);
            finish(epoch, sequence, delivery, target, 7, claimed_as)
        };
        let remove = route(epoch, 6, world.b, world.route_revision, false);
        // Each member needs what the one before it wrote: the claim its
        // obligation, the finish its claim.
        let commands = [
            world.admission(1, 7, b"payload", &[world.b, world.c]),
            world.release(2, 7, 1),
            first(3, world.b, 0),
            first(4, world.c, 1),
            last(5, world.b, 0, 3),
            remove,
        ];
        let replies = twin.compare(&commands);
        assert_eq!(committed_now(&replies), [true; 6]);
        let state = twin.state();
        assert_eq!(state.obligations.len(), 1);
        assert_eq!(state.outbound.len(), 1);
        // The next group finishes what the first one claimed.
        let replies = twin.compare(&[last(7, twin.sequential.c, 1, 4)]);
        assert_eq!(committed_now(&replies), [true]);
        let state = twin.state();
        assert!(state.obligations.is_empty() && state.outbound.is_empty());
    });
}

/// An admission with a guard that fails after rows were prepared: its second
/// receiver is of another revision.
pub(super) fn with_a_stale_receiver<S>(world: &World<S>, sequence: u64, packet: u16) -> Command {
    altered(
        &world.admission(sequence, packet, b"payload", &[world.b, world.c]),
        |admit| admit.targets.as_mut_slice()[1].session_revision = Revision::new(9),
    )
}

/// The admission `sequence` as a retained publication on its own topic.
fn retained<S>(world: &World<S>, sequence: u64, payload: &[u8]) -> Command {
    let packet = u16::try_from(sequence).expect("fits");
    kept(&world.admission(sequence, packet, payload, &[]), None)
}

#[test]
fn retained_publications_and_their_replay_commit_as_one_group() {
    each_case(|case| {
        let limits = Limits {
            references: Shares::of(128),
            receipt_slots: ReceiptLimit::of(8192),
            budget: Budget::of(4 * 1024 * 1024),
            ..fixture_limits()
        };
        let mut twin = Twin::new(case, limits);
        let world = &twin.sequential;
        let (routes, qos) = (world.route_revision, Qos::AtMostOnce);
        let replay = replay(world.epoch, 2, world.b, routes, qos, &[TOPIC]);
        // The second member replaces the value the first one retained, and the
        // replay gives what the two members before it left.
        let commands = [
            retained(world, 1, b"frozen"),
            retained(world, 3, b"newer"),
            replay,
        ];
        let replies = twin.compare(&commands);
        assert_eq!(committed_now(&replies), [true; 3]);
        let state = twin.state();
        assert_eq!(state.retained.len(), 1);
        let kept = state.retained.values().next().expect("one retained value");
        assert_eq!(kept.publication, publication_id(twin.sequential.epoch, 3));
        let b = twin.model.b;
        twin.serve(b, 4, 1000);
        let page = twin.each(|store| store.read_work(b, None, 8));
        let page = page.expect("healthy");
        let [copy] = page.items.as_slice() else {
            panic!("one copy: {page:?}");
        };
        assert_eq!(copy.payload.as_slice(), b"newer");
    });
}

/// A page in a group behind another change, or before one, serves what it would
/// alone, and the log gives back the same state after each group: the page is
/// not read again there. One behind the UNSUBSCRIBE of its own session serves
/// nothing.
#[test]
fn a_page_in_a_group_comes_back_as_it_was_served() {
    const QOS1: Qos = Qos::AtLeastOnce;
    let topics: [&[u8]; 3] = [b"a/1", b"a/2", b"a/3"];
    let filter: &[u8] = b"a/#";
    each_case(|case| {
        let limits = Limits {
            exchange_slots: ExchangeSlots::new(256),
            ..roomy()
        };
        let mut twin = Twin::new(case, limits);
        let (epoch, b) = (twin.model.epoch, twin.model.b);
        let value = |twin: &Twin, sequence, topic: &[u8], payload: &[u8]| {
            let routes = twin.state().route_revision;
            super::retained::value(twin, routes, sequence, topic, payload, QOS1, &[])
        };
        let first: Vec<_> = (1..)
            .zip(topics)
            .map(|(sequence, topic)| value(&twin, sequence, topic, b"first"))
            .collect();
        assert_eq!(committed_now(&twin.compare(&first)), [true; 3]);
        let routes = twin.state().route_revision;
        let asks = replay(epoch, 4, b, routes, Qos::AtMostOnce, &[filter]);
        assert!(twin.apply(&asks).committed_now());

        let page = |twin: &Twin, sequence| {
            let numbers = (sequence, 1000 * sequence);
            let page = pages(&twin.state(), epoch, b, numbers, at(0)).remove(0);
            let Recipe::ReplayPage(page) = page.recipe.get() else {
                panic!("a page");
            };
            command(Recipe::ReplayPage(ReplayPage {
                limit: 1,
                ..page.clone()
            }))
        };
        let ends = |twin: &Twin, sequence| {
            command(Recipe::UpdateSubscriptions(UpdateSubscriptions {
                operation: operation_id(epoch, sequence),
                session: b,
                session_revision: Revision::new(1),
                route_revision: twin.state().route_revision,
                changes: BoundedVec::from_slice(
                    &[GrantedSubscriptionChange {
                        topic: SharedBytes::copy_from(filter, 256).expect("fits"),
                        granted: None,
                        options: SubscriptionOptions::DEFAULT,
                        identifier: None,
                    }],
                    1,
                )
                .expect("fits"),
            }))
        };
        let group = [value(&twin, 5, topics[0], b"new"), page(&twin, 6)];
        assert_eq!(committed_now(&twin.compare(&group)), [true; 2]);
        let mut twin = twin.reopen();
        let group = [page(&twin, 7), value(&twin, 8, topics[2], b"")];
        assert_eq!(committed_now(&twin.compare(&group)), [true; 2]);
        let mut twin = twin.reopen();
        let given = |twin: &mut Twin| super::retained::waiting(twin, b);
        let served = |count| -> Vec<_> {
            let topics = topics[..count].iter();
            topics
                .map(|topic| (topic.to_vec(), b"first".to_vec()))
                .collect()
        };
        assert_eq!(given(&mut twin), served(2));
        let group = [ends(&twin, 9), page(&twin, 10)];
        assert_eq!(committed_now(&twin.compare(&group)), [true, false]);
        let mut twin = twin.reopen();
        assert!(twin.state().replay_streams.is_empty());
        assert_eq!(given(&mut twin), served(2));
    });
}

pub(super) fn lifecycle<S>(world: &World<S>, sequence: u64, replace: bool) -> Command {
    let guard = SessionGuard {
        session: world.b,
        opened_by: None,
    };
    let action = if replace {
        SessionAction::Open {
            client_id: SharedBytes::copy_from(b"p1-b", 1024).expect("fits"),
            expected: Some(guard),
            clean_start: true,
            expiry: SessionExpiry::Never,
        }
    } else {
        SessionAction::Close {
            guard,
            reason: SessionEndReason::Disconnect,
        }
    };
    command(Recipe::SessionLifecycle(SessionLifecycle {
        operation: operation_id(world.epoch, sequence),
        action,
    }))
}

/// The session `b` as a producer of its own, numbered 8, and as the receiver
/// of a delivery that it claims, numbered 9, of the message 2.
pub(super) fn own_message_and_claim<S>(world: &World<S>) -> [Command; 2] {
    let own = altered(
        &world.admission(8, 19, b"B-produced-for-C", &[world.c]),
        |admit| {
            admit.source.session = world.b;
            admit.source.exchange.session = world.b;
        },
    );
    [
        own,
        claim(world.epoch, 9, delivery(world.epoch, 2, 0), world.b, 7),
    ]
}

#[test]
fn the_end_of_a_session_in_a_group_cancels_what_the_earlier_members_wrote() {
    for replace in [false, true] {
        each_case(|case| {
            let mut twin = Twin::new(case, roomy());
            let prefix = pairs(&twin.sequential, 1..=3);
            assert_eq!(committed_now(&twin.compare(&prefix)), [true; 6]);
            let world = &twin.sequential;
            // After the lifecycle command the old incarnation of `b` is gone: an
            // admission that still names it is refused inside the same group.
            let late = world.admission(11, 21, b"too late", &[world.b]);
            let [own, claimed] = own_message_and_claim(world);
            let commands = [own, claimed, lifecycle(world, 10, replace), late];
            let replies = twin.compare(&commands);
            assert_eq!(committed_now(&replies), [true, true, true, false]);
            assert_eq!(
                replies[3].reply(),
                rejected(RejectReason::PreconditionFailed),
                "the last member saw the lifecycle command before it"
            );
            assert!(replies[3].wrote(), "its refusal is recorded");
            let state = twin.state();
            assert!(!state.sessions.contains_key(&twin.sequential.b));
        })
    }
}

/// The first connection of `client`, numbered `sequence`: an Open that
/// carries the time of the session clock, with a Will or without one.
fn first_open<S>(world: &World<S>, sequence: u64, client: &[u8], will: bool) -> Command {
    let bytes = |value: &[u8]| SharedBytes::copy_from(value, 1024).expect("fits");
    command(Recipe::SessionLifecycle(SessionLifecycle {
        operation: operation_id(world.epoch, sequence),
        action: SessionAction::OpenWillAt {
            owner: None,
            client_id: bytes(client),
            expected: None,
            clean_start: true,
            expiry: SessionExpiry::OnDisconnect,
            now: 0,
            will: will.then(|| WillSpec {
                retain: false,
                qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
                topic: bytes(b"p1/will"),
                payload: bytes(b"gone"),
                properties: Default::default(),
            }),
        },
    }))
}

/// A member that installs a Will writes a session the stored metadata does
/// not count yet: the metadata of a group is written once, before its
/// commit. The members after it read every Will to refuse a client that
/// still has one, and must judge those rows against the metadata of the
/// group, as `apply` judges them against what the member before committed.
#[test]
fn opens_after_a_member_that_installs_a_will_commit_in_the_same_group() {
    each_case(|case| {
        let mut twin = Twin::new(case, roomy());
        let world = &twin.sequential;
        let plain = command(Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation_id(world.epoch, 24),
            action: SessionAction::Open {
                client_id: SharedBytes::copy_from(b"after-wills-plain", 1024).expect("fits"),
                expected: None,
                clean_start: true,
                expiry: SessionExpiry::Never,
            },
        }));
        let commands = [
            first_open(world, 21, b"will-first", true),
            first_open(world, 22, b"will-second", true),
            first_open(world, 23, b"after-wills-timed", false),
            plain,
        ];
        let replies = twin.compare(&commands);
        assert_eq!(committed_now(&replies), [true; 4]);
        assert_eq!(wrote(&replies), [true; 4]);
        for client in [b"will-first".as_slice(), b"will-second"] {
            assert!(matches!(
                twin.grouped.store.read_will_of(client),
                Ok(Some(_))
            ));
        }
        // A client that still has a Will is refused in a group as outside it,
        // and by its Will alone: each reopening names the exact session it
        // replaces, so the guard of the session lets both through, and the
        // one of a client without a Will is committed. Both come after a
        // member that installs a Will.
        let opened = |reply: &Applied| match reply.reply() {
            StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                SessionChange::Opened { session, .. },
            ))) => session,
            other => panic!("not opened: {other:?}"),
        };
        let world = &twin.sequential;
        let reopening = |sequence: u64, client: &[u8], first: &Applied, opened_by: u64| {
            command(Recipe::SessionLifecycle(SessionLifecycle {
                operation: operation_id(world.epoch, sequence),
                action: SessionAction::OpenWillAt {
                    owner: None,
                    client_id: SharedBytes::copy_from(client, 1024).expect("fits"),
                    expected: Some(SessionGuard {
                        session: opened(first),
                        opened_by: Some(operation_id(world.epoch, opened_by)),
                    }),
                    clean_start: true,
                    expiry: SessionExpiry::OnDisconnect,
                    now: 0,
                    will: None,
                },
            }))
        };
        let again = [
            first_open(world, 25, b"will-third", true),
            reopening(26, b"will-first", &replies[0], 21),
            reopening(27, b"after-wills-timed", &replies[2], 23),
        ];
        let replies = twin.compare(&again);
        assert_eq!(committed_now(&replies), [true, false, true]);
        assert_eq!(
            replies[1].reply(),
            rejected(RejectReason::PreconditionFailed),
            "the Will of the client refuses its reopening"
        );
    });
}

#[test]
fn an_operation_presented_twice_in_one_group_is_decided_once() {
    each_case(|case| {
        let mut twin = Twin::new(case, roomy());
        let world = &twin.sequential;
        let admission = world.admission(1, 7, b"payload", &[world.b, world.c]);
        // The same identity under another recipe.
        let other = altered(&admission, |admit| admit.retain = true);
        let release = world.release(2, 7, 1);
        let commands = [
            admission.clone(),
            admission.clone(),
            other,
            release.clone(),
            release,
            admission,
        ];
        let replies = twin.compare(&commands);
        assert_eq!(
            committed_now(&replies),
            [true, false, false, true, false, false]
        );
        assert_eq!(wrote(&replies), [true, false, false, true, false, false]);
        assert_eq!(replies[1].reply(), replies[0].reply(), "the repetition");
        assert_eq!(
            replies[2].reply(),
            StoreReply::Violation(StoreViolation::RecipeMismatch)
        );
        assert_eq!(replies[4].reply(), replies[3].reply());
        assert_eq!(replies[5].reply(), replies[0].reply());
        let state = twin.state();
        assert_eq!(state.operations.len(), 2);
        assert_eq!(state.publications.len(), 1);
    });
}

/// A group with refusals of every kind in its middle: a guard that fails
/// after rows were prepared, an identity of an epoch that is not open, a
/// full account.
fn refusals<S>(world: &World<S>) -> Vec<Command> {
    let stale = with_a_stale_receiver(world, 2, 8);
    let early = admission_in(
        RunEpoch::new(world.epoch.get() + 1),
        world.route_revision,
        world.producer,
        1,
        30,
        b"payload",
        &[world.b],
    );
    vec![
        world.admission(1, 7, b"payload", &[world.b, world.c]),
        stale.clone(),
        // The inbound slot of packet 7 is taken by the first member.
        world.admission(3, 7, b"payload", &[world.b, world.c]),
        world.admission(4, 9, b"payload", &[world.c]),
        early,
        world.release(5, 7, 1),
        // A refusal presented again is answered from its receipt.
        stale,
        world.admission(6, 10, b"payload", &[world.b]),
        world.admission(7, 11, b"payload", &[world.b]),
        world.admission(8, 12, b"payload", &[world.b]),
        // The fifth open exchange: the account of four is full.
        world.admission(9, 13, b"payload", &[world.b]),
        world.release(10, 9, 4),
        world.admission(11, 14, b"payload", &[world.b]),
    ]
}

#[test]
fn a_refused_member_is_recorded_and_its_neighbours_still_apply() {
    each_case(|case| {
        let mut twin = Twin::new(case, roomy());
        let commands = refusals(&twin.sequential);
        let replies = twin.compare(&commands);
        let precondition = rejected(RejectReason::PreconditionFailed);
        let full = rejected(RejectReason::CapacityExceeded(Resource::ExchangeSlots));
        assert_eq!(
            committed_now(&replies),
            [
                true, false, false, true, false, true, false, true, true, true, false, true, true
            ]
        );
        for refused in [1, 2, 4] {
            assert_eq!(replies[refused].reply(), precondition, "member {refused}");
            assert!(replies[refused].wrote(), "member {refused} left a receipt");
        }
        assert_eq!(replies[6].reply(), precondition);
        assert!(!replies[6].wrote(), "answered from the receipt of member 1");
        assert_eq!(replies[10].reply(), full);
        assert!(replies[10].wrote());

        // The receipts are durable with the group: they are there after the
        // store is closed and opened again, beside what the members committed.
        let epoch = twin.sequential.epoch;
        let twin = twin.reopen();
        let state = twin.state();
        let decision = |command: &Command| state.operations[&operation(command)].decision;
        assert_eq!(
            decision(&commands[1]),
            Decision::Rejected(RejectReason::PreconditionFailed)
        );
        assert_eq!(
            decision(&commands[2]),
            Decision::Rejected(RejectReason::PreconditionFailed)
        );
        assert_eq!(
            decision(&commands[4]),
            Decision::Rejected(RejectReason::PreconditionFailed)
        );
        assert_eq!(
            decision(&commands[10]),
            Decision::Rejected(RejectReason::CapacityExceeded(Resource::ExchangeSlots))
        );
        assert!(matches!(decision(&commands[0]), Decision::Committed(_)));
        assert!(matches!(decision(&commands[12]), Decision::Committed(_)));
        // Nothing of a refused member but its receipt: no publication of it.
        for refused in [2, 3, 9] {
            assert!(
                !state
                    .publications
                    .contains_key(&publication_id(epoch, refused))
            );
        }
        assert_eq!(state.operations.len(), 12, "one receipt for each identity");
        assert_eq!(
            twin.grouped.store.established(operation(&commands[1])),
            Ok(Some(StoreOutcome::RejectedCertain(
                RejectReason::PreconditionFailed
            )))
        );
    });
}

#[test]
fn a_member_without_a_receipt_slot_is_unknown_inside_a_group_too() {
    each_case(|case| {
        // Three receipts fit. The fourth member cannot be recorded, neither
        // its effect nor a rejection of it: nothing certain is said about it.
        let limits = Limits {
            receipt_slots: ReceiptLimit::of(3),
            ..fixture_limits()
        };
        let mut twin = Twin::new(case, limits);
        let world = &twin.sequential;
        let stale = with_a_stale_receiver(world, 6, 12);
        let commands = [
            world.admission(1, 7, b"payload", &[world.b]),
            world.release(2, 7, 1),
            world.admission(3, 8, b"payload", &[world.b]),
            world.release(4, 8, 3),
            world.admission(5, 9, b"payload", &[world.b]),
            stale,
            world.admission(1, 7, b"payload", &[world.b]),
        ];
        let replies = twin.compare(&commands);
        assert_eq!(
            committed_now(&replies),
            [true, true, true, false, false, false, false]
        );
        for unknown in [3, 4, 5] {
            assert_eq!(
                replies[unknown],
                Applied::unknown(UnknownCause::NoReceiptRoom),
                "member {unknown}"
            );
        }
        assert!(matches!(
            replies[6].reply(),
            StoreReply::Outcome(StoreOutcome::Committed(_))
        ));
        for absent in [3, 4, 5] {
            assert_eq!(
                twin.grouped.store.established(operation(&commands[absent])),
                Ok(None),
                "nothing is established about member {absent}"
            );
        }
    });
}

/// A small deterministic generator: the sequences do not need to be
/// random, only varied and reproducible.
struct Sequence(u64);

impl Sequence {
    fn next(&mut self, below: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % below
    }
}

/// A session the varied generator saw opened: its client, the guard that
/// names it, and whether it was opened with a Will.
struct Attached {
    client: SharedBytes,
    guard: SessionGuard,
    will: bool,
}

/// An Open of `client` numbered `sequence` that carries the time of the
/// session clock: a first one, or one that replaces the session `expected`
/// names; with a Will or without one.
fn open_with<S>(
    world: &World<S>,
    sequence: u64,
    client: &SharedBytes,
    expected: Option<SessionGuard>,
    will: bool,
) -> Command {
    let bytes = |value: &[u8]| SharedBytes::copy_from(value, 1024).expect("fits");
    command(Recipe::SessionLifecycle(SessionLifecycle {
        operation: operation_id(world.epoch, sequence),
        action: SessionAction::OpenWillAt {
            owner: None,
            client_id: client.clone(),
            expected,
            clean_start: true,
            expiry: SessionExpiry::OnDisconnect,
            now: 0,
            will: will.then(|| WillSpec {
                retain: false,
                qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
                topic: bytes(b"varied/will"),
                payload: bytes(b"gone"),
                properties: Default::default(),
            }),
        },
    }))
}

/// A session lifecycle command of the varied generator, numbered
/// `sequence`: the first open of a new client, with a Will or without one;
/// the reopening of a session seen opened, which replaces it, with a Will or
/// without one (a client that still has a Will is refused); or the close of
/// such a session, through its Will when it has one. A session it reopens or
/// closes leaves `attached`; what was opened comes back after the group.
fn varied_lifecycle<S>(
    world: &World<S>,
    choice: &mut Sequence,
    sequence: u64,
    attached: &mut Vec<Attached>,
) -> Command {
    let will = choice.next(3) != 0;
    if attached.is_empty() || choice.next(5) < 3 {
        let client =
            SharedBytes::copy_from(format!("varied-{sequence}").as_bytes(), 1024).expect("fits");
        return open_with(world, sequence, &client, None, will);
    }
    let session = attached.remove(choice.next(attached.len() as u64) as usize);
    if choice.next(2) == 0 {
        return open_with(world, sequence, &session.client, Some(session.guard), will);
    }
    let action = if session.will {
        SessionAction::EndWill {
            guard: session.guard,
            expiry: SessionExpiry::OnDisconnect,
            observed_at: 1,
            publish: choice.next(2) == 0,
        }
    } else {
        SessionAction::Close {
            guard: session.guard,
            reason: SessionEndReason::Disconnect,
        }
    };
    command(Recipe::SessionLifecycle(SessionLifecycle {
        operation: operation_id(world.epoch, sequence),
        action,
    }))
}

/// The Open a command carries: its client and whether it brings a Will.
fn opening(command: &Command) -> Option<(&SharedBytes, bool)> {
    match command.recipe.get() {
        Recipe::SessionLifecycle(SessionLifecycle {
            action: SessionAction::OpenWillAt {
                client_id, will, ..
            },
            ..
        }) => Some((client_id, will.is_some())),
        _ => None,
    }
}

/// The session this reply says was opened by its own application.
fn opened_now(reply: &Applied) -> Option<SessionId> {
    match reply.reply() {
        StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
            SessionChange::Opened { session, .. },
        ))) if reply.committed_now() => Some(session),
        _ => None,
    }
}

#[test]
fn varied_groups_equal_their_sequential_application() {
    each_case(|case| {
        // Groups in which a member installed a Will and a later member opened
        // another session: the members that read every Will after an install
        // the stored metadata does not count yet.
        let mut opens_after_a_will = 0;
        for seed in 1..=6u64 {
            let limits = Limits {
                receipt_slots: ReceiptLimit::of(40),
                max_sessions: 64,
                ..roomy()
            };
            let mut twin = Twin::new(case, limits);
            let mut sequence = Sequence(seed);
            let mut history: Vec<Command> = Vec::new();
            let mut next = 1u64;
            let mut open: Vec<(u64, u16)> = Vec::new();
            let mut attached: Vec<Attached> = Vec::new();
            for _ in 0..8 {
                let size = 2 + sequence.next(9) as usize;
                let mut group = Vec::with_capacity(size);
                for _ in 0..size {
                    let world = &twin.sequential;
                    let packet = u16::try_from(1 + next % 60).expect("fits");
                    let command = match sequence.next(10) {
                        // An open, a replacement or a close, with Wills.
                        8 | 9 => {
                            next += 1;
                            varied_lifecycle(world, &mut sequence, next, &mut attached)
                        }
                        // An earlier command again, whatever it was.
                        0 | 1 if !history.is_empty() => {
                            history[sequence.next(history.len() as u64) as usize].clone()
                        }
                        // The release of an exchange that may be open.
                        2 | 3 if !open.is_empty() => {
                            let (admitted, packet) =
                                open.remove(sequence.next(open.len() as u64) as usize);
                            next += 1;
                            world.release(next, packet, admitted)
                        }
                        // A guard that fails after rows were prepared.
                        4 => {
                            next += 1;
                            altered(
                                &world.admission(next, packet, b"stale", &[world.b, world.c]),
                                |admit| {
                                    admit.targets.as_mut_slice()[1].session_revision =
                                        Revision::new(9);
                                },
                            )
                        }
                        // An admission, towards one destination or two.
                        kind => {
                            next += 1;
                            open.push((next, packet));
                            let targets: &[_] = if kind % 2 == 0 {
                                &[world.b, world.c]
                            } else {
                                &[world.c]
                            };
                            world.admission(next, packet, b"payload", targets)
                        }
                    };
                    history.push(command.clone());
                    group.push(command);
                }
                let replies = twin.compare(&group);
                let mut will_installed = false;
                let mut open_after_a_will = false;
                for (command, reply) in group.iter().zip(&replies) {
                    let Some((client, will)) = opening(command) else {
                        continue;
                    };
                    let Some(session) = opened_now(reply) else {
                        continue;
                    };
                    open_after_a_will |= will_installed;
                    will_installed |= will;
                    attached.push(Attached {
                        client: client.clone(),
                        guard: SessionGuard {
                            session,
                            opened_by: Some(operation(command)),
                        },
                        will,
                    });
                }
                opens_after_a_will += usize::from(open_after_a_will);
            }
            let state = twin.state();
            assert!(
                state
                    .operations
                    .values()
                    .any(|record| matches!(record.decision, Decision::Rejected(_))),
                "seed {seed} exercised a refusal"
            );
            assert!(
                state.operations.len() > 8,
                "seed {seed} committed something"
            );
        }
        println!("groups with an open committed after a Will install: {opens_after_a_will}");
        assert!(
            opens_after_a_will > 0,
            "no group committed an open after a member that installed a Will"
        );
    });
}

#[test]
fn an_empty_group_commits_nothing() {
    each_case(|case| {
        let mut twin = Twin::new(case, roomy());
        let before = twin.state();
        assert_eq!(twin.compare(&[]), []);
        assert_eq!(twin.state(), before);
    });
}

#[test]
fn a_group_of_one_equals_apply() {
    each_case(|case| {
        let mut twin = Twin::new(case, roomy());
        let world = &twin.sequential;
        let admission = world.admission(1, 7, b"payload", &[world.b, world.c]);
        let stale = with_a_stale_receiver(world, 2, 8);
        let release = world.release(3, 7, 1);
        let mut replies = Vec::new();
        for command in [&admission, &admission, &stale, &stale, &release] {
            replies.extend(twin.compare(std::slice::from_ref(command)));
        }
        assert_eq!(committed_now(&replies), [true, false, false, false, true]);
        assert_eq!(wrote(&replies), [true, false, true, false, true]);
        // The medium fails: a committed identity is still recognised, a new
        // one is unknown, exactly as `apply` answers.
        twin.durability(Durability::Failing);
        let fresh = twin
            .sequential
            .admission(4, 9, b"payload", &[twin.sequential.b]);
        let replies = [
            twin.compare(std::slice::from_ref(&admission)),
            twin.compare(std::slice::from_ref(&fresh)),
        ]
        .concat();
        assert!(matches!(
            replies[0].reply(),
            StoreReply::Outcome(StoreOutcome::Committed(_))
        ));
        assert_eq!(replies[1], Applied::unknown(UnknownCause::FailingMedium));
    });
}

#[test]
fn a_group_over_the_bound_is_refused_without_any_durable_change() {
    each_case(|case| {
        let mut twin = Twin::new(case, roomy());
        let commands = pairs(&twin.sequential, 1..=LOG_MAX_GROUP as u64 / 2 + 1);
        assert_eq!(commands.len(), LOG_MAX_GROUP + 2);
        let before = twin.state();
        for over in [LOG_MAX_GROUP + 1, LOG_MAX_GROUP + 2] {
            let members: Vec<&Command> = commands[..over].iter().collect();
            assert_eq!(
                twin.grouped.store.apply_group(&members),
                Err(GroupRefused::TooLarge {
                    commands: over,
                    max: LOG_MAX_GROUP
                })
            );
            assert_eq!(twin.state(), before);
            for command in &commands[..over] {
                assert_eq!(twin.grouped.store.established(operation(command)), Ok(None));
            }
        }
        // The largest group is accepted, and equals its sequential twin.
        let replies = twin.compare(&commands[..LOG_MAX_GROUP]);
        assert_eq!(committed_now(&replies), [true; LOG_MAX_GROUP]);
    });
}

#[test]
fn a_group_on_a_failing_medium_leaves_nothing_and_says_nothing_certain() {
    each_case(|case| {
        let mut twin = Twin::new(case, roomy());
        let prefix = pairs(&twin.sequential, 1..=1);
        twin.compare(&prefix);
        let before = twin.state();
        let world = &twin.sequential;
        let stale = with_a_stale_receiver(world, 8, 20);
        // New members, one that a healthy medium would refuse and record, and
        // one already committed before the group.
        let mut commands = pairs(world, 2..=3);
        commands.push(stale);
        commands.push(prefix[0].clone());
        let members: Vec<&Command> = commands.iter().collect();

        twin.durability(Durability::Failing);
        let replies = twin
            .grouped
            .store
            .apply_group(&members)
            .expect("within the bound");
        assert_eq!(
            replies,
            [Applied::unknown(UnknownCause::FailingMedium); 6],
            "no member of a group that was not committed is answered"
        );
        // A failed `apply` says the same of every member that had to write.
        let sequential = twin.one_by_one(&commands);
        assert_eq!(
            sequential[..5],
            [Applied::unknown(UnknownCause::FailingMedium); 5]
        );
        assert_eq!(twin.state(), before);
        // A group that has nothing to write reads what is durable, as `apply`
        // does while the medium fails.
        let durable = [prefix[0].clone(), prefix[1].clone()];
        let recognised = twin.compare(&durable);
        assert!(recognised.iter().all(|applied| matches!(
            applied.reply(),
            StoreReply::Outcome(StoreOutcome::Committed(_))
        ) && !applied.wrote()));

        twin.durability(Durability::Available);
        // Nothing is established about a member of the failed group, the one
        // that would have been refused included: absence is not rejection.
        for command in &commands[..5] {
            let established = twin.each(|store| store.established(operation(command)));
            assert_eq!(established, Ok(None));
        }
        // Resolving one of them fences it, as after a failed `apply`.
        let fenced = Resolved {
            outcome: StoreOutcome::RejectedCertain(RejectReason::Fenced),
            fenced_now: true,
        };
        let first = operation(&commands[0]);
        assert_eq!(twin.resolve(first), fenced);
        // Presented again on a healthy medium, the group is decided as its
        // sequential twin decides it: the fenced member stays refused.
        let replies = twin.compare(&commands);
        assert_eq!(replies[0].reply(), rejected(RejectReason::Fenced));
        assert_eq!(
            committed_now(&replies),
            [false, false, true, true, false, false]
        );
        assert_eq!(
            replies[4].reply(),
            rejected(RejectReason::PreconditionFailed)
        );
    });
}

/// The bytes of a group are bounded by its members, not by a limit of its
/// own: at most `LOG_MAX_GROUP` commands, each within the limits of
/// the store. The largest group of the largest admissions commits as its
/// sequential application does, and the payload account refuses the one
/// member that does not fit without touching its neighbours.
#[test]
fn the_largest_group_of_the_largest_admissions_is_bounded_by_the_accounts() {
    each_case(|case| {
        // The largest payload of the fixture; the product's is 32 768 bytes.
        const PAYLOAD: usize = 1024;
        let limits = Limits {
            budget: Budget::of(budget_for(
                message_bytes(
                    LOG_MAX_GROUP as u64,
                    (LOG_MAX_GROUP * (PAYLOAD + TOPIC.len())) as u64,
                ) - 1,
            )),
            exchange_slots: ExchangeSlots::new(LOG_MAX_GROUP as u64),
            ..roomy()
        };
        assert_eq!(limits.max_payload_bytes, PAYLOAD);
        let mut twin = Twin::new(case, limits);
        let world = &twin.sequential;
        let payload = vec![0x5a; PAYLOAD];
        let commands: Vec<Command> = (1..=LOG_MAX_GROUP as u64)
            .map(|n| world.admission(n, u16::try_from(n).expect("fits"), &payload, &[world.c]))
            .collect();
        let replies = twin.compare(&commands);
        let mut expected = [true; LOG_MAX_GROUP];
        expected[LOG_MAX_GROUP - 1] = false;
        assert_eq!(committed_now(&replies), expected);
        assert_eq!(
            replies[LOG_MAX_GROUP - 1].reply(),
            rejected(RejectReason::CapacityExceeded(Resource::PayloadBytes))
        );
        let state = twin.state();
        assert_eq!(
            state.accounts.payload_bytes,
            PayloadBytes::new(((LOG_MAX_GROUP - 1) * PAYLOAD) as u64)
        );
    });
}

/// A command presented again beside its first time in the same group, refused
/// or not, is answered from the first; and a session that a member ends, or
/// that was deleted, receives nothing any more.
#[test]
fn a_member_sees_the_receipts_and_the_sessions_as_the_one_before_it_left_them() {
    each_case(|case| {
        let mut twin = Twin::new(case, roomy());
        let refused = rejected(RejectReason::PreconditionFailed);
        let world = &twin.sequential;
        let first = world.admission(1, 1, b"p1", &[world.b]);
        let no_exchange = world.release(2, 99, 99);
        let group = [first.clone(), first, no_exchange.clone(), no_exchange];
        let replies = twin.compare(&group);
        assert_eq!(committed_now(&replies), [true, false, false, false]);
        assert_eq!(wrote(&replies), [true, false, true, false]);
        assert_eq!(replies[1].reply(), replies[0].reply());
        assert_eq!(replies[2].reply(), refused);
        assert_eq!(replies[3].reply(), refused);

        // The end of a session takes its route: the message is of the routes
        // that follow.
        let close = lifecycle(&twin.sequential, 3, false);
        let ends = |twin: &mut Twin| {
            let next = twin.sequential.route_revision.checked_next();
            twin.sequential.route_revision = next.expect("a revision");
        };
        ends(&mut twin);
        let world = &twin.sequential;
        let late = world.admission(4, 4, b"b", &[world.b]);
        let replies = twin.compare(&[close, late]);
        assert_eq!(committed_now(&replies), [true, false]);
        assert_eq!(replies[1].reply(), refused);

        let world = &twin.sequential;
        let (c, message) = (world.c, world.admission(5, 5, b"c", &[world.c]));
        assert!(twin.apply(&message).committed_now());
        twin.each(|store| store.admin(AdminCommand::DeleteSession { session: c }))
            .expect("deleted");
        ends(&mut twin);
        let late = twin.sequential.admission(6, 6, b"d", &[c]);
        assert_eq!(twin.apply(&late).reply(), refused);

        // The refused end of a session that is not there hides no other.
        let missing = command(Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation_id(twin.sequential.epoch, 7),
            action: SessionAction::Close {
                guard: SessionGuard {
                    session: SessionId::new(999),
                    opened_by: None,
                },
                reason: SessionEndReason::Disconnect,
            },
        }));
        let nobody = twin.sequential.admission(8, 8, b"e", &[]);
        let replies = twin.compare(&[missing, nobody]);
        assert_eq!(replies[0].reply(), refused);
        assert!(replies[1].committed_now());
    });
}

/// The answers of a committed group can be lost on their way: the caller then
/// resolves each member by its identity. A member that committed is found with
/// its outcome and is not fenced, one that was refused is found refused, and
/// the group presented again is recognised, without a second effect.
#[test]
fn a_committed_group_whose_answers_were_lost_is_found_again_by_identity() {
    each_case(|case| {
        let mut twin = Twin::new(case, roomy());
        let world = &twin.sequential;
        let stale = with_a_stale_receiver(world, 8, 20);
        let mut commands = pairs(world, 1..=3);
        commands.insert(3, stale);
        let lost = twin.compare(&commands);
        assert_eq!(
            committed_now(&lost),
            [true, true, true, false, true, true, true]
        );
        let committed = twin.state();

        for (command, applied) in commands.iter().zip(&lost) {
            let StoreReply::Outcome(outcome) = &applied.reply() else {
                panic!("a member of this group has an outcome: {applied:?}");
            };
            assert_eq!(
                twin.resolve(operation(command)),
                Resolved {
                    outcome: *outcome,
                    fenced_now: false,
                },
                "what the lost answer said"
            );
        }
        assert_eq!(
            twin.state(),
            committed,
            "a resolution of what is decided writes nothing"
        );

        let again = twin.compare(&commands);
        assert_eq!(wrote(&again), [false; 7]);
        assert_eq!(committed_now(&again), [false; 7]);
        for (again, lost) in again.iter().zip(&lost) {
            assert_eq!(again.reply(), lost.reply());
        }
        assert_eq!(twin.state(), committed);
    });
}
