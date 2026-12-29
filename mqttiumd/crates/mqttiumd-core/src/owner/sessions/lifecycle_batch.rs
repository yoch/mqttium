//! Lifecycle operations of disjoint sessions share the live flights
//! (ADR 0069): the deterministic replays of the counterexamples of
//! `models/lifecycle-batch/MLifecycleBatch.tla`, one per safeguard.

use super::super::*;
use super::MAX_CONCURRENT_SESSION_OPENS;
use crate::contract::effects::{OwnerAuthority, SubmitBlock, SubmitResult};
use crate::contract::ids::LogicalTime;
use crate::contract::opening::{
    EpochOpened, EpochOpening, OpeningOutcome, OpeningReply, StartupNonce,
};
use crate::contract::session::{
    SessionAction, SessionCancellations, SessionChange, SessionDetachment, SessionEndReason,
    SessionExpiry, SessionGuard,
};
use alloc::vec::Vec;

const TURN: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(u64::MAX),
};
const DELAY: u64 = 10_000;
const EXPIRY: SessionExpiry = SessionExpiry::After(100);

struct Taking(Vec<OwnedEffect>);
impl EffectSink for Taking {
    fn offer<'o>(
        &mut self,
        offer: crate::contract::effects::EffectOffer<'o>,
    ) -> crate::contract::effects::SubmitDecision<'o> {
        offer.submit_with(|effect: OwnedEffect| -> SubmitResult {
            self.0.push(effect);
            SubmitResult::Accepted
        })
    }
}

fn bound(n: u32) -> NonZeroU32 {
    NonZeroU32::new(n).unwrap()
}
fn bytes(value: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(value, 128).unwrap()
}
fn drain(owner: &mut Owner) -> Vec<(EffectId, Effect)> {
    let mut sink = Taking(Vec::new());
    owner.dispatch(&mut sink);
    sink.0.into_iter().map(OwnedEffect::into_parts).collect()
}
fn apply(owner: &mut Owner, input: Input) -> Vec<(EffectId, Effect)> {
    let result = owner.step_checked(input, TURN);
    assert!(
        matches!(result, StepOutcome::Applied { .. }),
        "lifecycle_step_not_applied: {result:?}"
    );
    drain(owner)
}
/// Whether the owner admits `input` now; a refused input changes nothing.
fn admitted(owner: &mut Owner, input: Input) -> Option<Vec<(EffectId, Effect)>> {
    match owner.step_checked(input, TURN) {
        StepOutcome::Applied { .. } => Some(drain(owner)),
        StepOutcome::NeedCapacity { .. } => None,
        other => panic!("lifecycle_step_neither_applied_nor_waiting: {other:?}"),
    }
}

/// A recovered owner of `sessions` sessions, the route table at revision 0.
fn world(sessions: u32) -> Owner {
    let incarnation = StoreIncarnation::new(1);
    let epoch = RunEpoch::new(2);
    let mut opening = EpochOpening::new(incarnation, StartupNonce::new([7; 16]));
    let command = opening.submit(RunEpoch::new(1)).unwrap();
    let _ = opening
        .observe(OpeningReply {
            command,
            outcome: OpeningOutcome::Committed(EpochOpened { incarnation, epoch }),
        })
        .unwrap();
    let mut authority = OwnerAuthority::from_grant(opening.hand_over().unwrap(), bound(1)).unwrap();
    let outbox = authority
        .create_outbox(
            LogicalOwnerId::new(4),
            NonZeroUsize::new(256).unwrap(),
            bound(64),
        )
        .unwrap();
    let mut owner = Owner::new(
        OwnerConfig {
            max_sessions: bound(sessions),
            max_routes: bound(4),
            max_exchanges: bound(8),
            max_deliveries: bound(8),
            session_qos2_exchanges: NonZeroU32::MAX,
            account: AccountId::new(1),
            outgoing_bytes: 1 << 26,
            payload_bytes: PayloadBytes::new(1024),
            resolution_delay: LogicalDuration::new(DELAY),
            retained_operations: bound(64),
            remembered_connections: bound(32),
            filter_key: FilterKey::new([7; 16]),
        },
        outbox,
    )
    .unwrap();
    let facts = [
        RecoveredFact::Epoch {
            incarnation: owner.incarnation,
            epoch: owner.epoch,
        },
        RecoveredFact::Limits {
            max_targets_per_admission: 2,
            max_topic_bytes: 128,
            max_payload_bytes: PayloadBytes::new(128),
        },
        RecoveredFact::RouteTable {
            revision: Revision::new(0),
        },
    ];
    assert!(
        apply(
            &mut owner,
            Input::Recovery {
                facts: BoundedVec::from_slice(&facts, facts.len()).unwrap(),
                last: true,
            },
        )
        .is_empty()
    );
    owner
}

/// Session `n` has a subscription.
fn subscribe(owner: &mut Owner, n: u64) {
    owner
        .push_route(super::super::Route {
            topic: bytes(b"atelier"),
            target: SessionId::new(n),
            target_revision: Revision::new(1),
            max_qos: crate::contract::packet::Qos::AtLeastOnce,
            options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
            identifier: None,
            fully_covered: true,
        })
        .unwrap();
}

/// The `Persist` of one lifecycle operation among `effects`.
fn persist(effects: &[(EffectId, Effect)]) -> (EffectId, OperationId) {
    effects
        .iter()
        .find_map(|(effect, item)| match item {
            Effect::Persist { command } => Some((*effect, command.recipe.operation())),
            _ => None,
        })
        .expect("a lifecycle command")
}
fn answer(
    owner: &mut Owner,
    submitted: (EffectId, OperationId),
    outcome: StoreOutcome,
) -> StepOutcome {
    let (effect, operation) = submitted;
    let result = owner.step_checked(
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(outcome),
        },
        TURN,
    );
    drain(owner);
    result
}
fn committed(change: SessionChange) -> StoreOutcome {
    StoreOutcome::Committed(CommitFacts::SessionLifecycle(change))
}
fn opened(session: u64, expiry: SessionExpiry, route_revision: u64) -> SessionChange {
    SessionChange::Opened {
        session: SessionId::new(session),
        revision: Revision::new(1),
        session_present: false,
        expiry,
        retired: None,
        route_revision: Revision::new(route_revision),
        cancelled: SessionCancellations::default(),
    }
}
/// The end of `session` erased a subscription.
fn closed(session: u64, route_revision: u64) -> SessionChange {
    SessionChange::Closed {
        session: SessionId::new(session),
        route_revision: Revision::new(route_revision),
        cancelled: SessionCancellations {
            routes: 1,
            ..SessionCancellations::default()
        },
    }
}
fn open_input(generation: u64, client: &[u8], expiry: SessionExpiry) -> Input {
    Input::OpenSessionAt {
        connection: ConnectionGeneration::new(generation),
        client_id: bytes(client),
        clean_start: false,
        expiry,
        now: 10,
    }
}
/// Opens session `n` for client `[n]` on connection `n`, committed.
fn open_session(owner: &mut Owner, n: u64, expiry: SessionExpiry) -> OperationId {
    let effects = apply(owner, open_input(n, &[n as u8], expiry));
    let submitted = persist(&effects);
    assert!(matches!(
        answer(owner, submitted, committed(opened(n, expiry, 0))),
        StepOutcome::Applied { .. }
    ));
    submitted.1
}
fn key(n: u64) -> ConnectionKey {
    ConnectionKey {
        session: SessionId::new(n),
        generation: ConnectionGeneration::new(n),
    }
}
fn detach_input(n: u64, opened_by: OperationId) -> Input {
    Input::DetachSession {
        connection: key(n),
        opened_by: Some(opened_by),
        expiry: EXPIRY,
        observed_at: 20,
    }
}
fn end_input(n: u64, opened_by: OperationId) -> Input {
    Input::EndSession {
        connection: key(n),
        opened_by: Some(opened_by),
        reason: SessionEndReason::TransportLost,
    }
}
/// Detaches session `n`, committed; returns its detachment.
fn detach_session(owner: &mut Owner, n: u64, opened_by: OperationId) -> SessionDetachment {
    let effects = apply(owner, detach_input(n, opened_by));
    let submitted = persist(&effects);
    let detached = SessionDetachment {
        operation: submitted.1,
        deadline: EXPIRY.deadline(20).unwrap(),
    };
    assert!(matches!(
        answer(
            owner,
            submitted,
            committed(SessionChange::Detached {
                session: SessionId::new(n),
                expiry: EXPIRY,
                detached,
            }),
        ),
        StepOutcome::Applied { .. }
    ));
    detached
}
fn expire_input(n: u64, opened_by: OperationId, detached: SessionDetachment) -> Input {
    Input::ExpireSession {
        guard: SessionGuard {
            session: SessionId::new(n),
            opened_by: Some(opened_by),
        },
        detached,
        now: detached.deadline.unwrap(),
    }
}

/// `mut-no-disjointness`: two operations of one client never share the
/// live flights; operations of other clients join them.
#[test]
fn lifecycle_batch_admits_one_flight_per_client() {
    let mut owner = world(8);
    let by1 = open_session(&mut owner, 1, EXPIRY);
    let by2 = open_session(&mut owner, 2, EXPIRY);
    let detached1 = detach_session(&mut owner, 1, by1);

    // The expiry of session 1 in flight.
    assert!(admitted(&mut owner, expire_input(1, by1, detached1)).is_some());
    // An open of its client waits, whatever its connection.
    assert!(admitted(&mut owner, open_input(7, &[1], EXPIRY)).is_none());
    // The detachment of another client's session joins.
    assert!(admitted(&mut owner, detach_input(2, by2)).is_some());
    // The end of that same session, on that same connection, waits.
    assert!(admitted(&mut owner, end_input(2, by2)).is_none());
    // A fresh open of a third client joins.
    assert!(admitted(&mut owner, open_input(3, &[3], EXPIRY)).is_some());
    // A second open of that client, on another connection, waits.
    assert!(admitted(&mut owner, open_input(4, &[3], EXPIRY)).is_none());
    // An open of a fourth client on the third client's connection waits.
    assert!(admitted(&mut owner, open_input(3, &[4], EXPIRY)).is_none());
    assert_eq!(owner.lifecycle_count(), 3);
    let clients: Vec<_> = owner
        .lifecycle
        .iter()
        .map(|f| f.client_id.clone())
        .collect();
    for (i, a) in clients.iter().enumerate() {
        assert!(
            clients[i + 1..].iter().all(|b| b != a),
            "two flights of one client"
        );
    }
}

/// `mut-expiry-counts-free`: an uncommitted close frees no session slot.
/// With the store full and a close in flight, a fresh open waits; the
/// close's answer applied, it is admitted. Alone at capacity, a fresh open
/// is admitted and its refusal answered with 0x97.
#[test]
fn lifecycle_batch_fresh_open_does_not_count_an_uncommitted_close_as_free() {
    let mut owner = world(2);
    let by1 = open_session(&mut owner, 1, EXPIRY);
    let by2 = open_session(&mut owner, 2, EXPIRY);

    // Alone at capacity: admitted, refused by the store with 0x97.
    let effects = admitted(&mut owner, open_input(9, &[9], EXPIRY)).expect("alone at capacity");
    let submitted = persist(&effects);
    let _ = owner.step_checked(
        Input::StoreResult {
            effect: submitted.0,
            operation: submitted.1,
            reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                RejectReason::SessionCapacityExceeded,
            )),
        },
        TURN,
    );
    let refused = drain(&mut owner);
    assert!(
        refused
            .iter()
            .any(|(_, e)| matches!(e, Effect::SessionRefused { reason: 0x97, .. }))
    );
    assert_eq!(owner.lifecycle_count(), 0);

    let close = admitted(&mut owner, end_input(1, by1)).expect("the close is admitted");
    let close = persist(&close);
    // The fresh open waits: the close is not committed.
    assert!(admitted(&mut owner, open_input(3, &[3], EXPIRY)).is_none());
    // An operation that takes no slot joins the close.
    assert!(admitted(&mut owner, detach_input(2, by2)).is_some());
    assert_eq!(owner.lifecycle_count(), 2);
    assert!(matches!(
        answer(&mut owner, close, committed(closed(1, 1))),
        StepOutcome::Applied { .. }
    ));
    // The close applied, its slot is free.
    assert!(admitted(&mut owner, open_input(3, &[3], EXPIRY)).is_some());
    assert_eq!(owner.lifecycle_count(), 2);
}

/// A fresh open (route revision 0) and the close of another session
/// (revision 1) in flight together; the close is answered first.
fn open_and_close_answered_out_of_order() -> (Owner, StepOutcome, Vec<(EffectId, Effect)>) {
    let mut owner = world(4);
    let by1 = open_session(&mut owner, 1, EXPIRY);
    let open = admitted(&mut owner, open_input(2, &[2], EXPIRY)).expect("the open is admitted");
    let open = persist(&open);
    let close = admitted(&mut owner, end_input(1, by1)).expect("the close joins the open");
    let close = persist(&close);
    assert_eq!(owner.lifecycle_count(), 2);
    assert!(matches!(
        answer(&mut owner, close, committed(closed(1, 1))),
        StepOutcome::Applied { .. }
    ));
    assert_eq!(owner.route_revision, Some(Revision::new(1)));
    let (effect, operation) = open;
    let result = owner.step_checked(
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(committed(opened(2, EXPIRY, 0))),
        },
        TURN,
    );
    let effects = drain(&mut owner);
    (owner, result, effects)
}

/// `mut-overwrite-revision`: the owner keeps the highest route revision
/// of the answers it applied, in whatever order they come.
#[test]
fn lifecycle_batch_out_of_order_answers_keep_the_highest_route_revision() {
    let (owner, result, _) = open_and_close_answered_out_of_order();
    assert!(matches!(result, StepOutcome::Applied { .. }), "{result:?}");
    assert_eq!(owner.route_revision, Some(Revision::new(1)));
}

/// `mut-current-revision-check`: an answer carrying a revision below one
/// applied before it, but not below the revision held at its submission,
/// is a true answer, not a contradiction.
#[test]
fn lifecycle_batch_an_earlier_revision_answered_after_a_later_one_is_no_contradiction() {
    let (owner, result, effects) = open_and_close_answered_out_of_order();
    assert!(
        !matches!(
            result,
            StepOutcome::Fatal(CoreFault::ContradictoryOutcome { .. })
        ),
        "{result:?}"
    );
    assert!(effects.iter().any(|(_, e)| matches!(
        e,
        Effect::EmitFrame {
            frame: OutboundFrame::Connack {
                session_present: false
            },
            ..
        }
    )));
    assert_eq!(owner.session_status().sessions, 1);
    assert_eq!(owner.lifecycle_count(), 0);
}

/// Fences the end `submitted` of the live flights: an undecided answer,
/// its deadline, a resolution answered fenced.
fn fence(owner: &mut Owner, submitted: (EffectId, OperationId)) {
    assert!(matches!(
        answer(owner, submitted, StoreOutcome::PendingOrUnknown),
        StepOutcome::Applied { .. }
    ));
    let token = owner
        .lifecycle
        .iter()
        .find(|f| f.in_flight.operation == submitted.1)
        .and_then(|f| f.in_flight.deadline())
        .expect("armed");
    let resolve = apply(
        owner,
        Input::Deadline {
            token,
            now: LogicalTime::new(DELAY),
        },
    );
    let effect = resolve
        .iter()
        .find_map(|(id, e)| match e {
            Effect::ResolveAndFence { operation } if *operation == submitted.1 => Some(*id),
            _ => None,
        })
        .expect("resolved");
    assert!(matches!(
        answer(
            owner,
            (effect, submitted.1),
            StoreOutcome::RejectedCertain(RejectReason::Fenced),
        ),
        StepOutcome::Applied { .. }
    ));
}

/// `mut-no-fenced-bound`: the live operations that may leave a fenced end
/// count against the bound of the fenced ends, so that all of them fenced
/// never take it over. An open that leaves none is not held by them.
#[test]
fn lifecycle_batch_fenced_ends_stay_within_their_bound() {
    let bound = MAX_CONCURRENT_SESSION_OPENS as u64;
    let mut owner = world(64);
    let mut by = Vec::new();
    for n in 1..=bound + 1 {
        by.push(open_session(&mut owner, n, EXPIRY));
    }
    // All but one place taken by fenced ends.
    for n in 1..bound {
        let effects = apply(&mut owner, detach_input(n, by[n as usize - 1]));
        fence(&mut owner, persist(&effects));
    }
    assert_eq!(owner.fenced_ends.len(), MAX_CONCURRENT_SESSION_OPENS - 1);
    assert_eq!(owner.lifecycle_count(), 0);
    // One end is admitted; a second would take the bound over if both
    // were fenced: it waits.
    assert!(admitted(&mut owner, detach_input(bound, by[bound as usize - 1])).is_some());
    assert!(admitted(&mut owner, detach_input(bound + 1, by[bound as usize])).is_none());
    // A fresh open that cannot leave a fenced end joins.
    assert!(admitted(&mut owner, open_input(40, &[40], EXPIRY)).is_some());
    assert_eq!(owner.lifecycle_count(), 2);
    let end = owner
        .lifecycle
        .iter()
        .find(|f| matches!(f.command.action, SessionAction::Detach { .. }))
        .map(|f| (f.in_flight.answers.persist_id(), f.in_flight.operation))
        .unwrap();
    fence(&mut owner, end);
    assert_eq!(owner.fenced_ends.len(), MAX_CONCURRENT_SESSION_OPENS);
}

/// `mut-no-fenced-bound`, for an open: an open with expiry on disconnect
/// and no Will may leave a fenced end, its close follow-up joining without
/// an admission when its transport closes in flight. It counts against the
/// bound like an end: with the fenced ends and the live ones one short of
/// it, a second such open waits, and the first one's follow-up fenced
/// beside the live end leaves the table at the bound, not above.
#[test]
fn lifecycle_batch_an_open_that_may_leave_a_fenced_end_counts_against_their_bound() {
    let bound = MAX_CONCURRENT_SESSION_OPENS as u64;
    let mut owner = world(64);
    let mut by = Vec::new();
    for n in 1..=bound - 1 {
        by.push(open_session(&mut owner, n, EXPIRY));
    }
    for n in 1..bound - 1 {
        let effects = apply(&mut owner, detach_input(n, by[n as usize - 1]));
        fence(&mut owner, persist(&effects));
    }
    assert_eq!(owner.fenced_ends.len(), MAX_CONCURRENT_SESSION_OPENS - 2);
    // A live end and an open that may leave one: the bound is reached.
    let end = persist(
        &admitted(&mut owner, detach_input(bound - 1, by[bound as usize - 2]))
            .expect("an end is admitted"),
    );
    let open = persist(
        &admitted(
            &mut owner,
            open_input(40, &[40], SessionExpiry::OnDisconnect),
        )
        .expect("an open on disconnect is admitted"),
    );
    assert!(
        admitted(
            &mut owner,
            open_input(41, &[41], SessionExpiry::OnDisconnect)
        )
        .is_none(),
        "a second open on disconnect joined beyond the bound of the fenced ends"
    );
    // An open that can leave no fenced end still joins.
    assert!(admitted(&mut owner, open_input(42, &[42], EXPIRY)).is_some());
    // The first one's transport closes in flight; its commit brings its
    // close follow-up, which joins without an admission.
    let _ = admitted(
        &mut owner,
        Input::ConnectionClosed {
            connection: ConnectionGeneration::new(40),
        },
    );
    assert!(matches!(
        answer(
            &mut owner,
            open,
            committed(opened(40, SessionExpiry::OnDisconnect, 0))
        ),
        StepOutcome::Applied { .. }
    ));
    let follow_up = owner
        .lifecycle
        .iter()
        .find(|f| {
            matches!(f.command.action,
                SessionAction::Close { guard, .. } if guard.session == SessionId::new(40))
        })
        .map(|f| (f.in_flight.answers.persist_id(), f.in_flight.operation))
        .expect("the close follow-up");
    // Their group rolls back: the end and the follow-up are both fenced.
    fence(&mut owner, end);
    fence(&mut owner, follow_up);
    assert_eq!(owner.fenced_ends.len(), MAX_CONCURRENT_SESSION_OPENS);
}

/// `mut-replacement-not-counted`: a client starts anew over its session, which
/// ends with its connection. If this open is refused, the end of that session
/// follows, without an admission: it counts against the bound like an end.
#[test]
fn lifecycle_batch_an_open_that_replaces_a_session_counts_against_the_bound() {
    let bound = MAX_CONCURRENT_SESSION_OPENS as u64;
    let mut owner = world(64);
    let mut by = Vec::new();
    for n in 1..=bound - 1 {
        by.push(open_session(&mut owner, n, EXPIRY));
    }
    for n in 40..=41 {
        open_session(&mut owner, n, SessionExpiry::OnDisconnect);
    }
    for n in 1..bound - 1 {
        let effects = apply(&mut owner, detach_input(n, by[n as usize - 1]));
        fence(&mut owner, persist(&effects));
    }
    assert_eq!(owner.fenced_ends.len(), MAX_CONCURRENT_SESSION_OPENS - 2);
    let start_anew = |generation: u64, client: u8| Input::OpenSessionAt {
        connection: ConnectionGeneration::new(generation),
        client_id: bytes(&[client]),
        clean_start: true,
        expiry: EXPIRY,
        now: 10,
    };
    let end = persist(
        &admitted(&mut owner, detach_input(bound - 1, by[bound as usize - 2]))
            .expect("an end is admitted"),
    );
    let open =
        persist(&admitted(&mut owner, start_anew(50, 40)).expect("a replacement is admitted"));
    assert!(
        admitted(&mut owner, start_anew(51, 41)).is_none(),
        "a second replacement joined beyond the bound of the fenced ends"
    );
    // Their group rolls back, then the end that follows the refused open.
    fence(&mut owner, open);
    let follow_up = owner
        .lifecycle
        .iter()
        .find(|f| {
            matches!(f.command.action,
                SessionAction::Close { guard, .. } if guard.session == SessionId::new(40))
        })
        .map(|f| (f.in_flight.answers.persist_id(), f.in_flight.operation))
        .expect("the end that follows");
    fence(&mut owner, end);
    fence(&mut owner, follow_up);
    assert_eq!(owner.fenced_ends.len(), MAX_CONCURRENT_SESSION_OPENS);
}

/// `reach-followup-grouped`: an open with expiry on disconnect whose
/// transport closes in flight joins other operations, and its close
/// follow-up takes its place beside them.
#[test]
fn an_open_closed_in_flight_has_its_close_follow_up_batched_beside_other_operations() {
    let mut owner = world(4);
    let by2 = open_session(&mut owner, 2, EXPIRY);
    let open = apply(&mut owner, open_input(1, &[1], SessionExpiry::OnDisconnect));
    let open = persist(&open);
    assert!(admitted(&mut owner, detach_input(2, by2)).is_some());
    assert_eq!(owner.lifecycle_count(), 2);
    let _ = admitted(
        &mut owner,
        Input::ConnectionClosed {
            connection: ConnectionGeneration::new(1),
        },
    );
    assert!(matches!(
        answer(
            &mut owner,
            open,
            committed(opened(1, SessionExpiry::OnDisconnect, 0))
        ),
        StepOutcome::Applied { .. }
    ));
    assert_eq!(owner.lifecycle_count(), 2);
    assert!(owner.lifecycle.iter().any(|f| matches!(
        f.command.action,
        SessionAction::Close { guard, .. } if guard.session == SessionId::new(1)
    )));
    assert!(
        owner
            .lifecycle
            .iter()
            .any(|f| matches!(f.command.action, SessionAction::Detach { .. }))
    );
}

/// `progress-batched-full-budget`, `progress-batched-barrier-without-reserve`:
/// expiries offered while every place is free take at most the places
/// left by those kept for opens; an unrelated open joins them.
#[test]
fn lifecycle_batch_leaves_places_to_opens() {
    let places = MAX_CONCURRENT_SESSION_OPENS as u64;
    let mut owner = world(64);
    let mut due = Vec::new();
    for n in 1..=places {
        let by = open_session(&mut owner, n, EXPIRY);
        let detached = detach_session(&mut owner, n, by);
        due.push(expire_input(n, by, detached));
    }
    let mut admitted_expiries = 0;
    for input in due {
        if admitted(&mut owner, input).is_some() {
            admitted_expiries += 1;
        }
    }
    assert_eq!(
        admitted_expiries,
        MAX_CONCURRENT_SESSION_OPENS - super::LIFECYCLE_OPEN_RESERVE
    );
    for n in 0..super::LIFECYCLE_OPEN_RESERVE as u64 {
        assert!(admitted(&mut owner, open_input(100 + n, &[100 + n as u8], EXPIRY)).is_some());
    }
    assert_eq!(owner.lifecycle_count(), MAX_CONCURRENT_SESSION_OPENS);
}

/// `progress-batched-reserve-without-barrier`: with the drain barrier
/// raised nothing joins a live lifecycle; an idle lifecycle still admits
/// one operation. The runtime lowers it for the others of a set that it
/// chose on an idle lifecycle.
#[test]
fn lifecycle_batch_drain_barrier_admits_nothing_beside_a_live_lifecycle() {
    let mut owner = world(8);
    let by1 = open_session(&mut owner, 1, EXPIRY);
    let by2 = open_session(&mut owner, 2, EXPIRY);
    owner.set_lifecycle_barrier(LifecycleBarrier::Raised);
    let detach = admitted(&mut owner, detach_input(1, by1)).expect("an idle lifecycle admits one");
    assert!(admitted(&mut owner, detach_input(2, by2)).is_none());
    assert!(admitted(&mut owner, open_input(3, &[3], EXPIRY)).is_none());
    let detach = persist(&detach);
    assert!(matches!(
        answer(
            &mut owner,
            detach,
            committed(SessionChange::Detached {
                session: SessionId::new(1),
                expiry: EXPIRY,
                detached: SessionDetachment {
                    operation: detach.1,
                    deadline: EXPIRY.deadline(20).unwrap(),
                },
            }),
        ),
        StepOutcome::Applied { .. }
    ));
    assert_eq!(owner.lifecycle_count(), 0);
    owner.set_lifecycle_barrier(LifecycleBarrier::Down);
    assert!(admitted(&mut owner, detach_input(2, by2)).is_some());
    assert!(admitted(&mut owner, open_input(3, &[3], EXPIRY)).is_some());
    assert_eq!(owner.lifecycle_count(), 2);
}

/// What waits for the ends that change the routes lets no other one join
/// them. The other operations go on.
#[test]
fn a_packet_that_waits_holds_only_the_ends_that_change_the_routes() {
    let mut owner = world(8);
    let by: Vec<_> = (1..=3)
        .map(|n| open_session(&mut owner, n, EXPIRY))
        .collect();
    subscribe(&mut owner, 1);
    subscribe(&mut owner, 2);
    owner.set_lifecycle_barrier(LifecycleBarrier::RouteChanges);
    assert!(admitted(&mut owner, end_input(3, by[2])).is_some());
    let first = admitted(&mut owner, end_input(1, by[0])).expect("none is live");
    assert!(admitted(&mut owner, end_input(2, by[1])).is_none());
    assert!(admitted(&mut owner, open_input(4, &[4], EXPIRY)).is_some());
    let first = persist(&first);
    let _ = answer(&mut owner, first, committed(closed(1, 1)));
    assert!(admitted(&mut owner, end_input(2, by[1])).is_some());
}

mod owed_will_turn;

/// The store has no place for the command of a session. The answer to a client
/// that asked for nothing of the store leaves; the command and its deadline
/// stay, and go first once there is a place.
#[test]
fn an_answer_leaves_while_the_command_of_a_session_waits() {
    struct StoreFull(Vec<OwnedEffect>);
    impl EffectSink for StoreFull {
        fn offer<'o>(
            &mut self,
            offer: crate::contract::effects::EffectOffer<'o>,
        ) -> crate::contract::effects::SubmitDecision<'o> {
            offer.submit_with(|effect| {
                if matches!(effect.effect(), Effect::Persist { .. }) {
                    return SubmitResult::NotSubmitted {
                        effect,
                        reason: SubmitBlock::InFlightLimit,
                    };
                }
                self.0.push(effect);
                SubmitResult::Accepted
            })
        }
    }

    let mut owner = world(2);
    open_session(&mut owner, 1, SessionExpiry::Never);
    let ping = Input::Packet {
        connection: ConnectionGeneration::new(1),
        ingress_order: 0,
        packet: InboundPacket::Pingreq,
    };
    for input in [open_input(2, &[2], SessionExpiry::Never), ping] {
        let result = owner.step_checked(input, TURN);
        assert!(matches!(result, StepOutcome::Applied { .. }), "{result:?}");
    }
    let mut sink = StoreFull(Vec::new());
    let report = owner.dispatch(&mut sink);
    assert_eq!(report.blocked, Some(SubmitBlock::InFlightLimit));
    assert!(
        matches!(
            sink.0.iter().map(OwnedEffect::effect).collect::<Vec<_>>()[..],
            [Effect::EmitFrame {
                frame: OutboundFrame::Pingresp,
                ..
            }]
        ),
        "{:?}",
        sink.0
    );
    let rest = drain(&mut owner);
    assert!(
        matches!(
            rest[..],
            [(_, Effect::Persist { .. }), (_, Effect::ArmDeadline { .. })]
        ),
        "{rest:?}"
    );
}
