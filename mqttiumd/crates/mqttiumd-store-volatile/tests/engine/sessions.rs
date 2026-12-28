//! The lives of a session: opened, attached again, replaced, detached with a
//! deadline, expired and ended, with what is its own and what it shares.
use mqttiumd_contract::ids::OperationSeq;
use mqttiumd_contract::outcome::{CommitFacts, StoreViolation};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::receipts::{ReceiptClosure, ReceiptOrigin};
use mqttiumd_contract::session::{
    SessionAction, SessionCancellations, SessionChange, SessionDetachment, SessionEndReason,
    SessionExpiry, SessionGuard, SessionLifecycle,
};
use mqttiumd_lab::store::conformance::{altered, open, opening_command};
use mqttiumd_store_api::{
    AdminDone, ReadBudget, ReadError, SessionClockAnchor, SessionClockReading,
};
use mqttiumd_store_volatile::StoragePolicy;

use super::*;

fn many_sessions() -> Limits {
    Limits {
        max_sessions: 128,
        receipt_slots: ReceiptLimit::of(8192),
        ..fixture_limits()
    }
}

/// Four times as many sessions as the quota, one after the other, leave none:
/// neither a row nor a place taken.
#[test]
fn sessions_that_ended_leave_nothing() {
    const CYCLES: u64 = 512;
    each_case(|case| {
        let mut p = Twin::new(case, many_sessions());
        let first = p.state().next_session.get();
        p.each(|store| {
            for number in 0..CYCLES {
                let client_id = format!("ephemeral-{number:04}").into_bytes();
                let Ok(AdminDone::SessionCreated { session, .. }) =
                    store.admin(AdminCommand::CreateSession { client_id })
                else {
                    panic!("the quota has room for cycle {number}");
                };
                assert_eq!(session.get(), first + number, "never the same number");
                let deleted = store.admin(AdminCommand::DeleteSession { session });
                assert_eq!(deleted, Ok(AdminDone::SessionDeleted));
            }
        });
        let p = p.reopen();
        let state = p.state();
        assert_eq!(state.sessions.len(), 3, "those of the fixture");
        assert_eq!(state.next_session.get(), first + CYCLES);
        let bounded = p.grouped.store.snapshot_with_budget(ReadBudget {
            max_rows: 129,
            max_bytes: 8 * 1024,
            max_field_bytes: 1024,
        });
        assert_eq!(bounded, Ok(state));
    });
}

fn lifecycle(operation: OperationId, action: SessionAction) -> Command {
    command(Recipe::SessionLifecycle(SessionLifecycle {
        operation,
        action,
    }))
}

fn opening(
    operation: OperationId,
    name: &[u8],
    expected: Option<SessionGuard>,
    clean_start: bool,
    expiry: SessionExpiry,
) -> Command {
    lifecycle(
        operation,
        SessionAction::Open {
            client_id: SharedBytes::copy_from(name, name.len()).unwrap(),
            expected,
            clean_start,
            expiry,
        },
    )
}

fn closing(operation: OperationId, guard: SessionGuard, reason: SessionEndReason) -> Command {
    lifecycle(operation, SessionAction::Close { guard, reason })
}

fn expect_open(applied: Applied) -> (SessionId, bool) {
    let StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
        SessionChange::Opened {
            session,
            session_present,
            ..
        },
    ))) = applied.reply()
    else {
        panic!("open did not commit: {applied:?}");
    };
    (session, session_present)
}

fn refused(applied: Applied, reason: RejectReason) {
    assert_eq!(applied.reply(), rejected(reason));
    assert!(!applied.committed_now());
}

#[test]
fn lifecycle_replay_and_attachment_cas_preserve_business_state() {
    each_case(|case| {
        let mut p = Twin::new(case, many_sessions());
        let op = |n| operation_id(p.model.epoch, n);
        let first_op = op(1);
        let first = opening(first_op, b"new", None, false, SessionExpiry::Never);
        let (session, present) = expect_open(p.apply(&first));
        assert!(!present);
        let replay = p.apply(&first);
        assert!(!replay.committed_now() && !replay.wrote());
        let mismatch = opening(first_op, b"different", None, false, SessionExpiry::Never);
        assert_eq!(
            p.apply(&mismatch).reply(),
            StoreReply::Violation(StoreViolation::RecipeMismatch)
        );
        let old = SessionGuard {
            session,
            opened_by: Some(first_op),
        };
        let resume_op = operation_id(p.model.epoch, 2);
        let (resumed, present) = expect_open(p.apply(&opening(
            resume_op,
            b"new",
            Some(old),
            false,
            SessionExpiry::OnDisconnect,
        )));
        assert_eq!(resumed, session);
        assert!(
            present,
            "zero expiry changes retention after resuming existing state"
        );
        let state = p.state();
        assert_eq!(state.sessions[&session].revision, Revision::new(1));
        assert_eq!(state.sessions[&session].expiry, SessionExpiry::OnDisconnect);
        assert_eq!(state.sessions[&session].opened_by, Some(resume_op));
        refused(
            p.apply(&closing(
                operation_id(p.model.epoch, 3),
                old,
                SessionEndReason::TransportLost,
            )),
            RejectReason::PreconditionFailed,
        );
        assert!(
            p.state().sessions.contains_key(&session),
            "old transport cannot close a newer attachment"
        );
        let current = SessionGuard {
            session,
            opened_by: Some(resume_op),
        };
        assert!(
            p.apply(&closing(
                operation_id(p.model.epoch, 4),
                current,
                SessionEndReason::TransportLost
            ))
            .committed_now()
        );
        assert!(!p.state().sessions.contains_key(&session));
        let (next, present) = expect_open(p.apply(&opening(
            operation_id(p.model.epoch, 5),
            b"new",
            None,
            false,
            SessionExpiry::Never,
        )));
        assert!(next > session && !present);
        let guard = SessionGuard {
            session: next,
            opened_by: Some(operation_id(p.model.epoch, 5)),
        };
        refused(
            p.apply(&closing(
                operation_id(p.model.epoch, 6),
                guard,
                SessionEndReason::TransportLost,
            )),
            RejectReason::PreconditionFailed,
        );
        assert!(
            p.apply(&closing(
                operation_id(p.model.epoch, 7),
                guard,
                SessionEndReason::Disconnect
            ))
            .committed_now()
        );
        p.reopen();
    });
}

#[test]
fn replacement_at_the_full_session_quota_reuses_only_its_own_slot() {
    each_case(|case| {
        let mut p = Twin::new(case, many_sessions());
        for n in 3..128 {
            let client_id = format!("full-{n}").into_bytes();
            p.each(|store| {
                store.admin(AdminCommand::CreateSession {
                    client_id: client_id.clone(),
                })
            })
            .expect("within the quota");
        }
        assert_eq!(p.state().sessions.len(), 128);
        let denied = opening(
            operation_id(p.model.epoch, 1),
            b"overflow",
            None,
            false,
            SessionExpiry::Never,
        );
        refused(p.apply(&denied), RejectReason::SessionCapacityExceeded);
        let old_b = p.model.b;
        let old = SessionGuard {
            session: old_b,
            opened_by: None,
        };
        let replace_op = operation_id(p.model.epoch, 2);
        let replacement = opening(replace_op, b"p1-b", Some(old), true, SessionExpiry::Never);
        let (new_b, present) = expect_open(p.apply(&replacement));
        assert!(!present && new_b > old_b);
        assert_eq!(p.state().sessions.len(), 128);
        assert!(!p.state().sessions.contains_key(&old_b));
        // The other offline destination and its exact route are conserved.
        assert!(p.state().sessions.contains_key(&p.model.c));
        assert!(
            p.state()
                .routes
                .values()
                .any(|targets| targets.iter().any(|target| target.session == p.model.c))
        );
        assert!(
            p.apply(&closing(
                operation_id(p.model.epoch, 3),
                SessionGuard {
                    session: new_b,
                    opened_by: Some(replace_op)
                },
                SessionEndReason::Disconnect
            ))
            .committed_now()
        );
        let (admitted, _) = expect_open(p.apply(&opening(
            operation_id(p.model.epoch, 4),
            b"after-slot-free",
            None,
            false,
            SessionExpiry::Never,
        )));
        assert!(admitted > new_b);
        refused(p.apply(&denied), RejectReason::SessionCapacityExceeded);
        assert_eq!(p.state().sessions.len(), 128);
        p.reopen();
    });
}

/// The end of a session, or its expiry, takes what is its own and nothing of
/// the other receivers of its messages.
#[test]
fn the_end_of_a_loaded_session_keeps_what_it_shared() {
    each_case(|case| {
        loaded_termination(case, false);
        loaded_termination(case, true);
    });
}

fn loaded_termination(case: Case, finite: bool) {
    let mut p = Twin::new(case, many_sessions());
    let attachment = operation_id(p.model.epoch, 20);
    if finite {
        clock(&mut p, 8, 0);
        let previous = SessionGuard {
            session: p.model.b,
            opened_by: None,
        };
        let (same, present) =
            expect_open(p.apply(&finite_open(attachment, b"p1-b", Some(previous), 1, 0)));
        assert_eq!(same, p.model.b);
        assert!(present);
    }
    let first = p.model.admission(1, 7, b"shared", &[p.model.b, p.model.c]);
    assert!(p.apply(&first).committed_now());
    let first = delivery(p.model.epoch, 1, 0);
    let claimed = claim(p.model.epoch, 2, first, p.model.b, 7);
    assert!(p.apply(&claimed).committed_now());
    let produced_by_b = altered(
        &p.model.admission(3, 8, b"producer-survives", &[p.model.c]),
        |admit| {
            admit.source.session = p.model.b;
            admit.source.exchange.session = p.model.b;
        },
    );
    assert!(p.apply(&produced_by_b).committed_now());
    let close = if finite {
        let guard = SessionGuard {
            session: p.model.b,
            opened_by: Some(attachment),
        };
        let detach = lifecycle(
            operation_id(p.model.epoch, 21),
            SessionAction::Detach {
                guard,
                expiry: SessionExpiry::After(1),
                observed_at: 0,
            },
        );
        assert!(p.apply(&detach).committed_now());
        let detached = p.state().sessions[&p.model.b].detached.unwrap();
        lifecycle(
            operation_id(p.model.epoch, 4),
            SessionAction::Expire {
                guard,
                detached,
                now: 1_000_000_000,
            },
        )
    } else {
        closing(
            operation_id(p.model.epoch, 4),
            SessionGuard {
                session: p.model.b,
                opened_by: None,
            },
            SessionEndReason::Disconnect,
        )
    };
    let closed = p.apply(&close);
    assert_eq!(
        closed.reply(),
        StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
            SessionChange::Closed {
                session: p.model.b,
                route_revision: Revision::new(3),
                cancelled: SessionCancellations {
                    inbound: 1,
                    deliveries: 1,
                    routes: 1
                },
            }
        )))
    );
    let state = p.state();
    assert_eq!(state.obligations.len(), 2);
    assert!(
        state
            .obligations
            .values()
            .all(|obligation| obligation.target == p.model.c)
    );
    assert!(state.outbound.is_empty());
    assert_eq!(
        state.inbound.len(),
        1,
        "the other producer's exchange remains"
    );
    assert_eq!(state.payloads.len(), 2);
    assert!(
        state
            .payloads
            .values()
            .all(|payload| payload.references == 1)
    );
    let c = p.model.c;
    let work = p
        .each(|store| store.read_work(c, None, 8))
        .expect("healthy");
    assert_eq!(work.items.len(), 2);
    let replay = p.apply(&claimed);
    assert!(
        !replay.committed_now(),
        "historical claim receipt cannot recreate a cancelled responsibility"
    );
    let stale = altered(
        &p.model.admission(5, 9, b"must-not-admit", &[p.model.c]),
        |admit| {
            admit.source.session = p.model.b;
            admit.source.exchange.session = p.model.b;
        },
    );
    refused(p.apply(&stale), RejectReason::PreconditionFailed);
    p = p.reopen();
    for (claim_sequence, finish_sequence, admitted_as, index) in [(6, 7, 1, 1), (8, 9, 3, 0)] {
        let (epoch, c) = (p.model.epoch, p.model.c);
        let delivery = delivery(epoch, admitted_as, index);
        let claimed = claim(epoch, claim_sequence, delivery, c, 7);
        assert!(p.apply(&claimed).committed_now());
        let finished = finish(epoch, finish_sequence, delivery, c, 7, claim_sequence);
        assert!(p.apply(&finished).committed_now());
    }
    assert!(p.apply(&p.model.release(10, 7, 1)).committed_now());
    let drained = p.state();
    assert!(
        drained.obligations.is_empty() && drained.outbound.is_empty() && drained.inbound.is_empty()
    );
    assert!(drained.publications.is_empty() && drained.payloads.is_empty());
    assert_eq!(drained.accounts.payload_bytes.get(), 0);
    assert_eq!(drained.accounts.references.get(), 0);
    assert_eq!(drained.accounts.exchange_slots.get(), 0);
}

#[test]
fn only_an_actual_epoch_open_expires_zero_sessions_and_commit_failure_is_atomic() {
    each_case(|case| {
        let mut p = Twin::new(case, many_sessions());
        let policy = opening(
            operation_id(p.model.epoch, 1),
            b"p1-b",
            Some(SessionGuard {
                session: p.model.b,
                opened_by: None,
            }),
            false,
            SessionExpiry::OnDisconnect,
        );
        let (b, present) = expect_open(p.apply(&policy));
        assert!(present && b == p.model.b);
        assert!(
            p.apply(&p.model.admission(2, 7, b"shared", &[p.model.b, p.model.c]))
                .committed_now()
        );
        let previous = p.state();
        p.durability(Durability::Failing);
        let epoch_opening = opening_command(&p.model.store);
        p.each(|store| store.open_epoch(&epoch_opening))
            .expect("healthy");
        assert_eq!(
            p.state(),
            previous,
            "failed startup cannot partly erase an ephemeral destination"
        );
        p.durability(Durability::Available);
        p.open_epoch();
        let state = p.state();
        assert!(!state.sessions.contains_key(&p.model.b));
        assert_eq!(state.obligations.len(), 1);
        assert_eq!(state.obligations.values().next().unwrap().target, p.model.c);
        let epoch = state.ledger.last_opened();
        let new = opening(
            operation_id(epoch, 1),
            b"new-zero",
            None,
            false,
            SessionExpiry::OnDisconnect,
        );
        let (new_zero, _) = expect_open(p.apply(&new));
        p.each(|store| store.open_epoch(&epoch_opening))
            .expect("healthy");
        assert!(
            p.state().sessions.contains_key(&new_zero),
            "AlreadyOpened is not a second startup cleanup"
        );
        p.reopen();
    });
}

#[test]
fn receipted_ephemeral_cycles_collect_without_reusing_session_or_attachment_identities() {
    each_case(|case| {
        let mut p = Twin::new(case, many_sessions());
        let origin = ReceiptOrigin::of(operation_id(p.model.epoch, 1));
        let mut closure = ReceiptClosure::empty(origin);
        p.collect(closure);
        let first = opening(
            operation_id(p.model.epoch, 1),
            b"cycle-1",
            None,
            false,
            SessionExpiry::OnDisconnect,
        );
        for number in 1..=96 {
            let open_op = operation_id(p.model.epoch, number * 2 - 1);
            let open = if number == 1 {
                first.clone()
            } else {
                opening(
                    open_op,
                    format!("cycle-{number}").as_bytes(),
                    None,
                    false,
                    SessionExpiry::OnDisconnect,
                )
            };
            let (session, present) = expect_open(p.apply(&open));
            assert!(!present);
            assert_eq!(session.get(), number + 3);
            assert!(
                p.apply(&closing(
                    operation_id(p.model.epoch, number * 2),
                    SessionGuard {
                        session,
                        opened_by: Some(open_op)
                    },
                    SessionEndReason::TransportLost
                ))
                .committed_now()
            );
            if number % 32 == 0 {
                closure.through = OperationSeq::new(number * 2);
                p.collect(closure);
                let state = p.state();
                assert_eq!(state.sessions.len(), 3);
                assert!(state.operations.is_empty());
                assert_eq!(state.accounts.receipt_slots.get(), 0);
                assert_eq!(state.receipt_frontiers.len(), 1);
            }
        }
        assert_eq!(p.state().next_session.get(), 100);
        p = p.reopen();
        assert_eq!(
            p.apply(&first).reply(),
            StoreReply::Outcome(StoreOutcome::RetiredOutcomeUnavailable)
        );
        let altered_identity = opening(
            operation_id(p.model.epoch, 1),
            b"not-the-old-client",
            None,
            true,
            SessionExpiry::Never,
        );
        assert_eq!(
            p.apply(&altered_identity).reply(),
            StoreReply::Outcome(StoreOutcome::RetiredOutcomeUnavailable)
        );
        refused(
            p.apply(&closing(
                operation_id(p.model.epoch, 193),
                SessionGuard {
                    session: SessionId::new(4),
                    opened_by: Some(operation_id(p.model.epoch, 1)),
                },
                SessionEndReason::Disconnect,
            )),
            RejectReason::PreconditionFailed,
        );
        assert_eq!(p.state().sessions.len(), 3);
    });
}

/// The session clock goes to this reading; that of the machine has no part.
fn clock(p: &mut Twin, domain: u8, tick: u64) -> SessionClockAnchor {
    let expected = p.state().session_clock;
    let reading = reading(domain, tick, tick);
    p.each(|store| store.checkpoint_session_clock(expected, reading))
        .expect("the clock goes on")
}

fn reading(domain: u8, tick: u64, civil: u64) -> SessionClockReading {
    SessionClockReading {
        domain: [domain; 32],
        tick,
        civil,
    }
}

fn finite_open(
    operation: OperationId,
    name: &[u8],
    expected: Option<SessionGuard>,
    seconds: u32,
    now: u64,
) -> Command {
    lifecycle(
        operation,
        SessionAction::OpenAt {
            client_id: SharedBytes::copy_from(name, 1024).unwrap(),
            expected,
            clean_start: false,
            expiry: SessionExpiry::After(seconds),
            now,
        },
    )
}

#[test]
fn finite_detach_keeps_the_captured_deadline_and_expire_checks_the_exact_occurrence() {
    each_case(|case| {
        let mut p = Twin::new(case, many_sessions());
        clock(&mut p, 7, 100);
        let epoch = p.model.epoch;
        let opening = operation_id(epoch, 1);
        let (session, _) = expect_open(p.apply(&finite_open(opening, b"finite", None, 1, 0)));
        let guard = SessionGuard {
            session,
            opened_by: Some(opening),
        };
        let detaching = operation_id(epoch, 2);
        let detach = lifecycle(
            detaching,
            SessionAction::Detach {
                guard,
                expiry: SessionExpiry::After(1),
                observed_at: 10,
            },
        );
        // The command's observation precedes its eventual commit. Advancing the
        // global checkpoint in between must not move this captured deadline.
        clock(&mut p, 7, 800_000_100);
        let applied = p.apply(&detach);
        let detached = SessionDetachment {
            operation: detaching,
            deadline: Some(1_000_000_010),
        };
        assert_eq!(
            applied.reply(),
            StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                SessionChange::Detached {
                    session,
                    expiry: SessionExpiry::After(1),
                    detached
                }
            )))
        );
        clock(&mut p, 7, 900_000_100);
        assert_eq!(
            p.apply(&detach).reply(),
            applied.reply(),
            "same-operation resolve cannot rearm at commit or result time"
        );
        refused(
            p.apply(&lifecycle(
                operation_id(epoch, 3),
                SessionAction::Detach {
                    guard,
                    expiry: SessionExpiry::After(1),
                    observed_at: 900_000_000,
                },
            )),
            RejectReason::PreconditionFailed,
        );
        refused(
            p.apply(&lifecycle(
                operation_id(epoch, 4),
                SessionAction::Expire {
                    guard,
                    detached,
                    now: 1_000_000_009,
                },
            )),
            RejectReason::PreconditionFailed,
        );
        let expired = p.apply(&lifecycle(
            operation_id(epoch, 5),
            SessionAction::Expire {
                guard,
                detached,
                now: 1_000_000_010,
            },
        ));
        assert!(
            matches!(expired.reply(),StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(SessionChange::Closed {session:ended,..}))) if ended==session)
        );
        assert!(!p.state().sessions.contains_key(&session));
    });
}

#[test]
fn open_at_the_deadline_does_not_depend_on_a_timer_pass() {
    each_case(|case| {
        let mut p = Twin::new(case, many_sessions());
        clock(&mut p, 2, 0);
        let epoch = p.model.epoch;
        let first = operation_id(epoch, 1);
        let (session, _) = expect_open(p.apply(&finite_open(first, b"deadline-open", None, 2, 0)));
        let guard = SessionGuard {
            session,
            opened_by: Some(first),
        };
        p.apply(&lifecycle(
            operation_id(epoch, 2),
            SessionAction::Detach {
                guard,
                expiry: SessionExpiry::After(2),
                observed_at: 1,
            },
        ));
        let resume = operation_id(epoch, 3);
        let (resumed, present) = expect_open(p.apply(&finite_open(
            resume,
            b"deadline-open",
            Some(guard),
            2,
            2_000_000_000,
        )));
        assert!(present);
        assert_eq!(resumed, session);
        let nextguard = SessionGuard {
            session,
            opened_by: Some(resume),
        };
        let detaching = operation_id(epoch, 4);
        p.apply(&lifecycle(
            detaching,
            SessionAction::Detach {
                guard: nextguard,
                expiry: SessionExpiry::After(2),
                observed_at: 2_000_000_000,
            },
        ));
        let old = p.state().sessions[&session].detached.unwrap();
        let (new, present) = expect_open(p.apply(&finite_open(
            operation_id(epoch, 5),
            b"deadline-open",
            Some(nextguard),
            2,
            4_000_000_000,
        )));
        assert!(!present);
        assert_ne!(new, session);
        refused(
            p.apply(&lifecycle(
                operation_id(epoch, 6),
                SessionAction::Expire {
                    guard: nextguard,
                    detached: old,
                    now: 5_000_000_000,
                },
            )),
            RejectReason::PreconditionFailed,
        );
        assert!(
            p.state().sessions.contains_key(&new),
            "old timer cannot delete a ClientID's new incarnation"
        );
    });
}

#[test]
fn a_checkpoint_moves_the_one_anchor_once_and_leaves_no_receipt() {
    each_case(|case| {
        let mut p = Twin::new(case, many_sessions());
        let initial = clock(&mut p, 1, 100);
        assert_eq!(initial.logical, 0);
        let advanced = clock(&mut p, 1, 900);
        assert_eq!(advanced.logical, 800);
        let before = p.state();
        let late =
            p.each(|store| store.checkpoint_session_clock(Some(initial), reading(1, 950, 950)));
        assert_eq!(late, Ok(advanced));
        assert_eq!(
            p.state(),
            before,
            "stale or lost checkpoint replies cannot advance twice"
        );
        assert_eq!(
            clock(&mut p, 2, 1).logical,
            800,
            "a civil clock behind the anchor takes nothing back"
        );
        let mut p = p.reopen();
        assert_eq!(clock(&mut p, 2, 101).logical, 900);
        assert_eq!(
            clock(&mut p, 3, 151).logical,
            950,
            "another origin counts by the civil clock"
        );
        assert_eq!(
            p.state().accounts.receipt_slots,
            before.accounts.receipt_slots,
            "clock maintenance has no receipt chain"
        );
    });
}

#[test]
fn startup_detaches_attached_finite_once_but_never_rearms_an_existing_deadline() {
    each_case(|case| {
        let mut p = Twin::new(case, many_sessions());
        clock(&mut p, 3, 0);
        let epoch = p.model.epoch;
        let op = operation_id(epoch, 1);
        let (session, _) = expect_open(p.apply(&finite_open(op, b"attached-crash", None, 3, 0)));
        clock(&mut p, 3, 1_000_000_000);
        let mut p = p.reopen();
        p.open_epoch();
        let first = p.state().sessions[&session].detached.unwrap();
        assert_eq!(first.deadline, Some(4_000_000_000));
        assert_eq!(
            first.operation, op,
            "startup detachment retains the unique lost attachment"
        );
        clock(&mut p, 3, 2_000_000_000);
        let mut p = p.reopen();
        p.open_epoch();
        assert_eq!(p.state().sessions[&session].detached, Some(first));
        clock(&mut p, 3, 4_000_000_000);
        let mut p = p.reopen();
        p.open_epoch();
        assert!(
            !p.state().sessions.contains_key(&session),
            "continuous boot time expires across repeated process lifetimes"
        );
    });
}

#[test]
fn old_detachment_results_and_timers_cannot_rebind_a_resumed_attachment() {
    each_case(|case| {
        let mut p = Twin::new(case, many_sessions());
        clock(&mut p, 4, 0);
        let epoch = p.model.epoch;
        let first = operation_id(epoch, 1);
        let (session, _) = expect_open(p.apply(&finite_open(first, b"old-detachment", None, 1, 0)));
        let original = SessionGuard {
            session,
            opened_by: Some(first),
        };
        let detaching = operation_id(epoch, 2);
        let command = lifecycle(
            detaching,
            SessionAction::Detach {
                guard: original,
                expiry: SessionExpiry::After(1),
                observed_at: 10,
            },
        );
        let old_reply = p.apply(&command).reply();
        let old = p.state().sessions[&session].detached.unwrap();
        let resumed = operation_id(epoch, 3);
        let (same, present) = expect_open(p.apply(&finite_open(
            resumed,
            b"old-detachment",
            Some(original),
            1,
            20,
        )));
        assert!(present);
        assert_eq!(same, session);
        let before = p.state();
        assert_eq!(
            p.apply(&command).reply(),
            old_reply,
            "a historical reply keeps its original detachment identity"
        );
        assert_eq!(
            p.state(),
            before,
            "idempotent old commands cannot detach the new attachment"
        );
        refused(
            p.apply(&lifecycle(
                operation_id(epoch, 4),
                SessionAction::Expire {
                    guard: original,
                    detached: old,
                    now: 2_000_000_000,
                },
            )),
            RejectReason::PreconditionFailed,
        );
        let latest = SessionGuard {
            session,
            opened_by: Some(resumed),
        };
        p.apply(&lifecycle(
            operation_id(epoch, 5),
            SessionAction::Detach {
                guard: latest,
                expiry: SessionExpiry::Never,
                observed_at: 30,
            },
        ));
        let never = p.state().sessions[&session].detached.unwrap();
        assert_eq!(never.deadline, None);
        refused(
            p.apply(&lifecycle(
                operation_id(epoch, 6),
                SessionAction::Expire {
                    guard: latest,
                    detached: never,
                    now: u64::MAX,
                },
            )),
            RejectReason::PreconditionFailed,
        );
        assert_eq!(p.state().sessions[&session].expiry, SessionExpiry::Never);
        // Legacy fixture sessions have no confirmed transport attachment. They
        // must first pass through Open before a product detachment is meaningful.
        refused(
            p.apply(&lifecycle(
                operation_id(epoch, 7),
                SessionAction::Detach {
                    guard: SessionGuard {
                        session: p.model.b,
                        opened_by: None,
                    },
                    expiry: SessionExpiry::After(1),
                    observed_at: 0,
                },
            )),
            RejectReason::PreconditionFailed,
        );
    });
}

#[test]
fn a_detachment_commit_preserves_observed_progress_even_before_the_periodic_checkpoint() {
    each_case(|case| {
        let mut p = Twin::new(case, many_sessions());
        clock(&mut p, 5, 100);
        let epoch = p.model.epoch;
        let op = operation_id(epoch, 1);
        let (session, _) = expect_open(p.apply(&finite_open(op, b"coalesced-time", None, 5, 0)));
        p.apply(&lifecycle(
            operation_id(epoch, 2),
            SessionAction::Detach {
                guard: SessionGuard {
                    session,
                    opened_by: Some(op),
                },
                expiry: SessionExpiry::After(5),
                observed_at: 2_000_000_000,
            },
        ));
        let before = p.state();
        assert_eq!(
            before.session_clock.unwrap().logical,
            2_000_000_000,
            "engaged_temporal_progress_was_lost"
        );
        assert_eq!(before.session_clock.unwrap().reading.tick, 2_000_000_100);
        let original_deadline = before.sessions[&session].detached.unwrap();
        let changed = clock(&mut p, 6, 1);
        assert_eq!(
            changed.logical, 2_000_000_000,
            "changed domain retains progress already proved by Detach"
        );
        assert_eq!(
            p.state().sessions[&session].detached,
            Some(original_deadline)
        );
        assert_eq!(clock(&mut p, 6, 1_000_000_001).logical, 3_000_000_000);
    });
}

#[test]
fn the_largest_finite_interval_and_clock_overflow_have_checked_boundaries() {
    each_case(|case| {
        let mut p = Twin::new(case, many_sessions());
        clock(&mut p, 10, 0);
        let epoch = p.model.epoch;
        let operation = operation_id(epoch, 1);
        let (session, _) = expect_open(p.apply(&finite_open(
            operation,
            b"largest-finite",
            None,
            u32::MAX - 1,
            0,
        )));
        let guard = SessionGuard {
            session,
            opened_by: Some(operation),
        };
        p.apply(&lifecycle(
            operation_id(epoch, 2),
            SessionAction::Detach {
                guard,
                expiry: SessionExpiry::After(u32::MAX - 1),
                observed_at: 1,
            },
        ));
        assert_eq!(
            p.state().sessions[&session].detached.unwrap().deadline,
            Some(4_294_967_294_000_000_001)
        );
        let advanced = clock(&mut p, 11, 1);
        assert_eq!(advanced.logical, 1);
        let before = p.state();
        // logical1 + (MAX - tick1) exactly fits MAX; the next same-domain reading
        // cannot move backwards or invent a wrapped logical deadline.
        let furthest = reading(11, u64::MAX, 0);
        let last = p
            .each(|store| store.checkpoint_session_clock(Some(advanced), furthest))
            .expect("it fits");
        assert_eq!(last.logical, u64::MAX);
        let changed = clock(&mut p, 12, 0);
        assert_eq!(changed.logical, u64::MAX);
        let stable = p.state();
        let beyond = reading(12, 1, 0);
        assert_eq!(
            p.each(|store| store.checkpoint_session_clock(Some(changed), beyond)),
            Err(ReadError::InvalidData)
        );
        assert_eq!(p.state(), stable);
        assert_eq!(
            p.state().sessions[&session].detached,
            before.sessions[&session].detached
        );
    });
}

#[test]
fn continuous_domain_progress_prevents_expired_session_resurrection() {
    each_case(|case| {
        let mut p = Twin::new(case, many_sessions());
        clock(&mut p, 33, 0);
        let epoch = p.model.epoch;
        let operation = operation_id(epoch, 1);
        let (session, _) =
            expect_open(p.apply(&finite_open(operation, b"continuous-domain", None, 3, 0)));
        p.apply(&lifecycle(
            operation_id(epoch, 2),
            SessionAction::Detach {
                guard: SessionGuard {
                    session,
                    opened_by: Some(operation),
                },
                expiry: SessionExpiry::After(3),
                observed_at: 0,
            },
        ));
        for tick in [1_000_000_000, 2_000_000_000, 4_000_000_000] {
            clock(&mut p, 33, tick);
            p = p.reopen();
            p.open_epoch();
        }
        assert!(
            !p.state().sessions.contains_key(&session),
            "continuous_domain_progress_lost"
        );
    });
}

/// The clients of the registry of a secured store open, the one with the
/// longest name too, and are there after the store was closed.
#[test]
fn a_secured_store_opens_the_clients_it_has_an_owner_for() {
    let policy = StoragePolicy {
        fingerprint: [7; 32],
        owners: [&b"owned"[..], &[b'c'; 65_535]]
            .map(|id| (id.to_vec(), "sensor".to_owned()))
            .into(),
    };
    each_case(|case| {
        let files = Files::new(case);
        let open_store = |existing| {
            settle();
            let (path, policy) = (files.path(), Some(policy.clone()));
            let (limits, contents) = (fixture_limits(), case.contents);
            LogStore::open_with_contents(&path, INCARNATION, limits, policy, existing, contents)
                .expect("a secured store")
        };
        let mut store = open_store(false);
        let epoch = open(&mut store);
        for (sequence, owned) in (1..).zip(policy.owners.keys()) {
            let operation = operation_id(epoch, sequence);
            let (_, present) = expect_open(store.apply(&opening(
                operation,
                owned,
                None,
                true,
                SessionExpiry::Never,
            )));
            assert!(!present);
        }
        let held = store.snapshot();
        files.checkpoint(&mut store);
        drop(store);
        assert_eq!(open_store(true).snapshot(), held);
    });
}
