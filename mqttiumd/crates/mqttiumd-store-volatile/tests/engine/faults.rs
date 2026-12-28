//! A sync that reports a failure for bytes that are durable.
//!
//! Every command of the frame is then without an answer. The store cuts the
//! frame, and the same commands are decided when they come again. If the cut
//! fails too and the process dies, the store that opens finds the frame, and
//! recognises the commands. Either way they are decided once.
use mqttiumd_contract::outcome::CommitFacts;
use mqttiumd_contract::session::{
    SessionAction, SessionChange, SessionExpiry, SessionGuard, SessionLifecycle,
};
use mqttiumd_lab::store::retained_conformance::expiry::{at, reading};
use mqttiumd_store_api::UnknownCause;
use mqttiumd_store_volatile::log::StorePoint;
use std::sync::{Arc, Mutex};

use super::group::{pairs, with_a_stale_receiver};
use super::*;

/// The points that report a failure, once each.
type Failing = Arc<Mutex<Vec<StorePoint>>>;

fn scripted(files: &Files, limits: Limits, failing: &Failing) -> LogStore {
    let script = Arc::clone(failing);
    let hook = move |point: StorePoint| {
        let mut failing = script.lock().expect("not poisoned");
        match failing.iter().position(|one| *one == point) {
            None => Ok(()),
            Some(place) => {
                failing.remove(place);
                Err(std::io::ErrorKind::Other.into())
            }
        }
    };
    let (path, contents) = (files.path(), files.case.contents);
    LogStore::open_with_contents_and_store_hook(
        &path,
        INCARNATION,
        limits,
        contents,
        Box::new(hook),
    )
    .expect("opens")
}

/// What was answered.
fn outcome(applied: &Applied) -> StoreOutcome {
    match applied.reply() {
        StoreReply::Outcome(outcome) => outcome,
        StoreReply::Violation(violation) => panic!("{violation:?}"),
    }
}

/// `commands` in one group and one by one, their frames cut or not, the
/// process alive or not: `answers` checks what the reference answers, and
/// `then` goes on with the store.
fn decided_once(
    limits: Limits,
    commands: impl Fn(&World<()>) -> Vec<Command>,
    answers: impl Fn(&[Applied]),
    then: impl Fn(&mut dyn DurableStore),
) {
    each_case(|case| {
        for variant in 0..8 {
            let [cut, dies, grouped] = [1, 2, 4].map(|bit| variant & bit != 0);
            println!("cut: {cut}, dies: {dies}, grouped: {grouped}");
            let files = Files::new(case);
            let mut log = files.world(limits).store;
            let mut made = None;
            let world =
                World::with_limits(&MemoryStore::create, limits).wrap(|store| made = Some(store));
            let mut model = made.expect("a store");
            for store in [&mut log as &mut dyn DurableStore, &mut model] {
                let set = store.checkpoint_session_clock(None, reading(at(0)));
                set.expect("a clock");
            }
            files.checkpoint(&mut log);
            drop(log);
            let failing = Failing::default();
            let mut log = scripted(&files, limits, &failing);
            let commands = commands(&world);
            let size = if grouped { commands.len() } else { 1 };
            let mut decided = Vec::new();
            for frame in commands.chunks(size) {
                let members: Vec<_> = frame.iter().collect();
                let held = log.snapshot().expect("healthy");
                *failing.lock().expect("not poisoned") = if cut {
                    vec![StorePoint::FrameSynced]
                } else {
                    vec![StorePoint::FrameSynced, StorePoint::FrameCut]
                };
                let unknown = vec![Applied::unknown(UnknownCause::Commit); frame.len()];
                assert_eq!(log.apply_group(&members), Ok(unknown));
                assert!(failing.lock().expect("not poisoned").is_empty());
                assert_eq!(log.snapshot().expect("healthy"), held);

                let decide = |model: &mut MemoryStore| -> Vec<_> {
                    frame.iter().map(|command| model.apply(command)).collect()
                };
                let first = decide(&mut model);
                let after = model.snapshot().expect("healthy");
                if dies {
                    drop(log);
                    log = scripted(&files, limits, &failing);
                    let found = log.snapshot().expect("healthy");
                    assert_eq!(found, if cut { held } else { after.clone() });
                }
                if cut || !dies {
                    assert_eq!(log.apply_group(&members), Ok(first.clone()));
                }
                // Decided, and only recognised from now on.
                let again = decide(&mut model);
                assert!(again.iter().all(|answer| !answer.wrote()));
                assert_eq!(log.apply_group(&members), Ok(again));
                for command in frame {
                    let operation = operation(command);
                    assert_eq!(log.established(operation), model.established(operation));
                    let resolved = log.resolve_and_fence(operation);
                    assert_eq!(resolved, model.resolve_and_fence(operation));
                    assert!(!resolved.fenced_now);
                }
                assert_eq!(log.snapshot().expect("healthy"), after);
                decided.extend(first);
            }
            answers(&decided);
            let mut log = files.reopen(log);
            for step in [false, true] {
                if step {
                    then(&mut log);
                    then(&mut model);
                }
                let state = log.snapshot().expect("healthy");
                assert_eq!(state, model.snapshot().expect("healthy"));
                assert_eq!(accounts_match_what_is_held(&state), Ok(()));
            }
        }
    });
}

/// Admissions, their releases and a refusal.
#[test]
fn messages_are_decided_once() {
    decided_once(
        roomy(),
        |world| {
            let mut commands = pairs(world, 2..=2);
            commands.push(with_a_stale_receiver(world, 8, 50));
            commands.extend(pairs(world, 3..=3));
            commands
        },
        |answers| {
            assert_eq!(committed_now(answers), [true, true, false, true, true]);
            assert_eq!(wrote(answers), [true; 5]);
        },
        |_| {},
    );
}

/// An opening that finds no room and one that finds its session.
#[test]
fn openings_are_decided_once() {
    let opening = |world: &World<()>, sequence, client: &[u8], expected| {
        command(Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation_id(world.epoch, sequence),
            action: SessionAction::Open {
                client_id: SharedBytes::copy_from(client, 1024).expect("fits"),
                expected,
                clean_start: false,
                expiry: SessionExpiry::Never,
            },
        }))
    };
    decided_once(
        Limits {
            max_sessions: 3,
            ..fixture_limits()
        },
        |world| {
            let detached = SessionGuard {
                session: world.b,
                opened_by: None,
            };
            vec![
                opening(world, 101, b"fresh", None),
                opening(world, 102, b"p1-b", Some(detached)),
            ]
        },
        |answers| {
            let full = rejected(RejectReason::SessionCapacityExceeded);
            assert_eq!((answers[0].reply(), answers[0].wrote()), (full, true));
            assert!(answers[1].committed_now());
            let StoreOutcome::Committed(CommitFacts::SessionLifecycle(SessionChange::Opened {
                session_present,
                retired,
                ..
            })) = outcome(&answers[1])
            else {
                panic!("not opened: {answers:?}");
            };
            assert!(session_present && retired.is_none());
        },
        |store| assert_eq!(store.snapshot().expect("healthy").sessions.len(), 3),
    );
}

/// A message with a lifetime is swept at its end.
#[test]
fn a_message_that_expires_is_decided_once_and_swept() {
    decided_once(
        fixture_limits(),
        |world| {
            let message = world.admission(1, 1, b"payload", &[]);
            let expiry = MessageExpiry {
                observed: at(0),
                interval: 1,
            };
            let other = world.admission(2, 2, b"payload", &[world.b]);
            vec![kept(&message, Some(expiry)), other]
        },
        |answers| assert_eq!(committed_now(answers), [true; 2]),
        |store| {
            let page = store.expire_messages(at(1), None, 4).expect("healthy");
            assert_eq!((page.retained_removed, page.removed.len()), (1, 0));
        },
    );
}
