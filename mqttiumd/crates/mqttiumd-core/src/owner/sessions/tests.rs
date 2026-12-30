
use super::super::*;
use crate::contract::effects::{OwnerAuthority, SubmitResult};
use crate::contract::ids::LogicalTime;
use crate::contract::opening::{
    EpochOpened, EpochOpening, OpeningOutcome, OpeningReply, StartupNonce,
};
use crate::contract::session::{
    SessionAction, SessionCancellations, SessionChange, SessionDetachment, SessionEndReason,
    SessionExpiry, SessionGuard, SessionLifecycle,
};
use alloc::string::ToString;
use alloc::vec::Vec;

const TURN: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(u64::MAX),
};
struct Taking(Vec<OwnedEffect>);
impl EffectSink for Taking {
    fn offer<'o>(
        &mut self,
        offer: crate::contract::effects::EffectOffer<'o>,
    ) -> crate::contract::effects::SubmitDecision<'o> {
        offer.submit_with(|effect: crate::contract::effects::OwnedEffect| -> crate::contract::effects::SubmitResult {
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
        "session_lifecycle_not_applied: {result:?}"
    );
    drain(owner)
}
fn world() -> Owner {
    world_with_outbox(32)
}
fn fresh_outbox(capacity: usize) -> Outbox {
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
    authority
        .create_outbox(
            LogicalOwnerId::new(4),
            NonZeroUsize::new(capacity).unwrap(),
            bound(8),
        )
        .unwrap()
}
fn recovering_world_with_outbox(capacity: usize) -> Owner {
    let outbox = fresh_outbox(capacity);
    Owner::new(
        OwnerConfig {
            max_sessions: bound(1),
            max_routes: bound(4),
            max_exchanges: bound(8),
            max_deliveries: bound(8),
            session_qos2_exchanges: NonZeroU32::MAX,
            account: AccountId::new(1),
            outgoing_bytes: 1 << 26,
            payload_bytes: PayloadBytes::new(1024),
            resolution_delay: LogicalDuration::new(1),
            retained_operations: bound(16),
            remembered_connections: bound(4),
            filter_key: FilterKey::new([7; 16]),
        },
        outbox,
    )
    .unwrap()
}
fn world_with_outbox(capacity: usize) -> Owner {
    let owner = recovering_world_with_outbox(capacity);
    recovered(owner)
}
/// The resolution delays of the prompt-resolution tests: an open is
/// resolved first after `OPEN_DELAY`, every other time after `DELAY`.
const DELAY: u64 = 10_000;
const OPEN_DELAY: u64 = 1_000;
/// A recovered owner of `sessions` sessions whose two resolution
/// delays differ.
fn prompt_world(sessions: u32) -> Owner {
    let outbox = fresh_outbox(64);
    let config = OwnerConfig {
        max_sessions: bound(sessions),
        max_routes: bound(4),
        max_exchanges: bound(8),
        max_deliveries: bound(8),
        session_qos2_exchanges: NonZeroU32::MAX,
        account: AccountId::new(1),
        outgoing_bytes: 1 << 26,
        payload_bytes: PayloadBytes::new(1024),
        resolution_delay: LogicalDuration::new(DELAY),
        retained_operations: bound(16),
        remembered_connections: bound(4),
        filter_key: FilterKey::new([7; 16]),
    };
    let mut owner = Owner::new(config, outbox).unwrap();
    owner.set_open_resolution_delay(LogicalDuration::new(OPEN_DELAY));
    recovered(owner)
}
fn recovered(mut owner: Owner) -> Owner {
    let incarnation = owner.incarnation;
    let epoch = owner.epoch;
    let facts = [
        RecoveredFact::Epoch { incarnation, epoch },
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
                last: true
            }
        )
        .is_empty()
    );
    owner
}
fn known(
    owner: &mut Owner,
    effects: &[(EffectId, Effect)],
    change: SessionChange,
) -> (OperationId, Vec<(EffectId, Effect)>) {
    let (effect, command) = effects
        .iter()
        .find_map(|(effect, item)| match item {
            Effect::Persist { command } => Some((*effect, command)),
            _ => None,
        })
        .expect("a canonical session command");
    let operation = command.recipe.operation();
    (
        operation,
        apply(
            owner,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    change,
                ))),
            },
        ),
    )
}
fn opened(session: u64, expiry: SessionExpiry) -> SessionChange {
    SessionChange::Opened {
        session: SessionId::new(session),
        revision: Revision::new(1),
        session_present: false,
        expiry,
        retired: None,
        route_revision: Revision::new(0),
        cancelled: SessionCancellations::default(),
    }
}
fn submit(
    owner: &mut Owner,
    connection: u64,
    client_id: &[u8],
    expiry: SessionExpiry,
) -> Vec<(EffectId, Effect)> {
    apply(
        owner,
        Input::OpenSession {
            connection: ConnectionGeneration::new(connection),
            client_id: bytes(client_id),
            clean_start: false,
            expiry,
        },
    )
}
fn closed(session: u64) -> SessionChange {
    SessionChange::Closed {
        session: SessionId::new(session),
        route_revision: Revision::new(0),
        cancelled: SessionCancellations::default(),
    }
}
fn answer(owner: &mut Owner, reply: StoreOutcome) -> Vec<(EffectId, Effect)> {
    let flight = owner.lifecycle.first().unwrap();
    let input = Input::StoreResult {
        effect: flight.in_flight.answers.persist_id(),
        operation: flight.command.operation,
        reply: StoreReply::Outcome(reply),
    };
    apply(owner, input)
}
#[test]
fn five_hundred_twelve_ephemeral_lifecycles_leave_only_bounded_rings() {
    let mut owner = world();
    for sid in 1..=512 {
        let first = submit(
            &mut owner,
            sid,
            sid.to_string().as_bytes(),
            SessionExpiry::OnDisconnect,
        );
        known(&mut owner, &first, opened(sid, SessionExpiry::OnDisconnect));
        let close = apply(
            &mut owner,
            Input::ConnectionClosed {
                connection: ConnectionGeneration::new(sid),
            },
        );
        known(&mut owner, &close, closed(sid));
        let status = owner.session_status();
        assert_eq!(
            (
                status.sessions,
                status.bindings,
                status.inbound,
                status.outgoing,
                status.retired_flights
            ),
            (0, 0, 0, 0, 0)
        );
        assert!(!status.lifecycle_pending);
        assert!(status.closed_generations <= 4);
        assert!(owner.finished.len() <= 16);
    }
    assert!(owner.routes.is_empty());
}
#[test]
fn full_capacity_refuses_a_new_name_but_clean_start_replaces_in_one_slot() {
    let mut owner = world();
    let first = submit(&mut owner, 1, b"persistent", SessionExpiry::Never);
    known(&mut owner, &first, opened(1, SessionExpiry::Never));
    submit(&mut owner, 2, b"other", SessionExpiry::Never);
    let refusal = answer(
        &mut owner,
        StoreOutcome::RejectedCertain(RejectReason::SessionCapacityExceeded),
    );
    assert!(
        refusal
            .iter()
            .any(|(_, e)| matches!(e, Effect::SessionRefused { reason: 0x97, .. }))
    );
    assert_eq!(owner.sessions.as_slice()[0].id, SessionId::new(1));
    let replacement = apply(
        &mut owner,
        Input::OpenSession {
            connection: ConnectionGeneration::new(3),
            client_id: bytes(b"persistent"),
            clean_start: true,
            expiry: SessionExpiry::Never,
        },
    );
    let mut facts = opened(2, SessionExpiry::Never);
    if let SessionChange::Opened { retired, .. } = &mut facts {
        *retired = Some(SessionId::new(1));
    }
    known(&mut owner, &replacement, facts);
    assert_eq!(owner.sessions.len(), 1);
    assert_eq!(
        owner.connection_of(SessionId::new(2)),
        Some(ConnectionGeneration::new(3))
    );
    assert!(owner.connection_of(SessionId::new(1)).is_none());
}
#[test]
fn closing_an_unknown_open_survives_eviction_from_the_closed_generation_ring() {
    let mut owner = world();
    let opening = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
    let original = owner.lifecycle.first().unwrap().clone();
    answer(&mut owner, StoreOutcome::PendingOrUnknown);
    apply(
        &mut owner,
        Input::ConnectionClosed {
            connection: ConnectionGeneration::new(1),
        },
    );
    for generation in 2..=10 {
        apply(
            &mut owner,
            Input::ConnectionClosed {
                connection: ConnectionGeneration::new(generation),
            },
        );
    }
    assert!(
        !owner
            .closed
            .iter()
            .any(|g| *g == ConnectionGeneration::new(1))
    );
    assert_eq!(
        owner.opening_connection(),
        Some(ConnectionGeneration::new(1))
    );
    let (operation, followup) = known(&mut owner, &opening, opened(1, SessionExpiry::OnDisconnect));
    assert!(!followup.iter().any(|(_, e)| matches!(
        e,
        Effect::EmitFrame {
            frame: OutboundFrame::Connack { .. },
            ..
        }
    )));
    assert!(
        matches!(owner.lifecycle.first().unwrap().command.action, SessionAction::Close { guard, .. } if guard.session == SessionId::new(1) && guard.opened_by == Some(operation))
    );
    known(&mut owner, &followup, closed(1));
    let effects = apply(
        &mut owner,
        Input::StoreResult {
            effect: original.in_flight.answers.persist_id(),
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                opened(1, SessionExpiry::OnDisconnect),
            ))),
        },
    );
    assert!(effects.is_empty());
    assert_eq!(owner.session_status().sessions, 0);
}
#[test]
fn resuming_an_infinite_session_with_zero_expiry_rebinds_before_later_closure() {
    let mut owner = world();
    let first = submit(&mut owner, 1, b"persistent", SessionExpiry::Never);
    let (old_token, _) = known(&mut owner, &first, opened(1, SessionExpiry::Never));
    owner
        .push_route(Route {
            fully_covered: true,
            topic: bytes(b"kept"),
            target: SessionId::new(1),
            target_revision: Revision::new(1),
            max_qos: Qos::AtLeastOnce,
            options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
            identifier: None,
        })
        .unwrap();
    let resume = submit(&mut owner, 2, b"persistent", SessionExpiry::OnDisconnect);
    let mut facts = opened(1, SessionExpiry::OnDisconnect);
    if let SessionChange::Opened {
        session_present, ..
    } = &mut facts
    {
        *session_present = true;
    }
    let (new_token, frames) = known(&mut owner, &resume, facts);
    assert!(frames.iter().any(|(_, e)| matches!(
        e,
        Effect::EmitFrame {
            frame: OutboundFrame::Connack {
                session_present: true
            },
            ..
        }
    )));
    assert_eq!(
        owner.routes.len(),
        1,
        "zero expiry applies on closure, not on resume"
    );
    assert!(
        apply(
            &mut owner,
            Input::EndSession {
                connection: ConnectionKey {
                    session: SessionId::new(1),
                    generation: ConnectionGeneration::new(1)
                },
                opened_by: Some(old_token),
                reason: SessionEndReason::Disconnect,
            }
        )
        .is_empty(),
        "old_session_close_rebound"
    );
    assert_eq!(
        owner.connection_of(SessionId::new(1)),
        Some(ConnectionGeneration::new(2))
    );
    let close = apply(
        &mut owner,
        Input::ConnectionClosed {
            connection: ConnectionGeneration::new(2),
        },
    );
    assert!(
        matches!(owner.lifecycle.first().unwrap().command.action, SessionAction::Close { guard, .. } if guard.opened_by == Some(new_token))
    );
    known(&mut owner, &close, closed(1));
    assert!(owner.routes.is_empty());
}
#[test]
fn unknown_closure_keeps_capacity_and_resolves_the_same_operation() {
    let mut owner = world();
    let first = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
    known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
    apply(
        &mut owner,
        Input::ConnectionClosed {
            connection: ConnectionGeneration::new(1),
        },
    );
    let original = owner.lifecycle.first().unwrap().clone();
    answer(&mut owner, StoreOutcome::PendingOrUnknown);
    assert_eq!(
        owner.sessions.len(),
        1,
        "session_capacity_released_before_close_commit"
    );
    let result = owner.step(
        Input::OpenSession {
            connection: ConnectionGeneration::new(2),
            client_id: bytes(b"other"),
            clean_start: false,
            expiry: SessionExpiry::Never,
        },
        TURN,
    );
    assert!(matches!(result, StepOutcome::NeedCapacity { .. }));
    let resolve = apply(
        &mut owner,
        Input::Deadline {
            token: original.in_flight.deadline().expect("armed"),
            now: LogicalTime::new(100),
        },
    );
    let (effect, operation) = resolve
        .iter()
        .find_map(|(id, e)| match e {
            Effect::ResolveAndFence { operation } => Some((*id, *operation)),
            _ => None,
        })
        .unwrap();
    assert_eq!(operation, original.command.operation);
    apply(
        &mut owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                closed(1),
            ))),
        },
    );
    assert_eq!(owner.sessions.len(), 0);
    assert!(
        apply(
            &mut owner,
            Input::StoreResult {
                effect: original.in_flight.answers.persist_id(),
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    closed(1)
                )))
            }
        )
        .is_empty()
    );
    assert_eq!(owner.sessions.len(), 0);
}
#[test]
fn a_two_slot_legacy_outbox_refuses_a_three_effect_takeover_without_mutation() {
    let mut owner = world_with_outbox(2);
    let first = submit(&mut owner, 1, b"persistent", SessionExpiry::Never);
    known(&mut owner, &first, opened(1, SessionExpiry::Never));
    let before = owner.sessions.as_slice().to_vec();
    let counters = owner.counters;
    let result = owner.step(
        Input::OpenSession {
            connection: ConnectionGeneration::new(2),
            client_id: bytes(b"persistent"),
            clean_start: true,
            expiry: SessionExpiry::Never,
        },
        TURN,
    );
    assert!(
        matches!(
            result,
            StepOutcome::Fatal(CoreFault::BoxTooSmall {
                requested: 3,
                capacity: 2
            })
        ),
        "{result:?}"
    );
    assert_eq!(owner.sessions.as_slice(), before.as_slice());
    assert_eq!(owner.counters, counters);
    assert!(!owner.session_status().lifecycle_pending);
    assert!(drain(&mut owner).is_empty());
}
#[test]
fn reused_client_id_does_not_retarget_old_lifecycle_or_transport_facts() {
    let mut owner = world();
    let first = submit(&mut owner, 1, b"reusable", SessionExpiry::OnDisconnect);
    let original = owner.lifecycle.first().unwrap().clone();
    let (old_token, _) = known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
    let close = apply(
        &mut owner,
        Input::ConnectionClosed {
            connection: ConnectionGeneration::new(1),
        },
    );
    let old_close = owner.lifecycle.first().unwrap().clone();
    known(&mut owner, &close, closed(1));
    let next = submit(&mut owner, 2, b"reusable", SessionExpiry::Never);
    let (new_token, _) = known(&mut owner, &next, opened(2, SessionExpiry::Never));
    let old_inputs = [
        Input::EndSession {
            connection: ConnectionKey {
                session: SessionId::new(1),
                generation: ConnectionGeneration::new(1),
            },
            opened_by: Some(old_token),
            reason: SessionEndReason::Disconnect,
        },
        Input::ConnectionClosed {
            connection: ConnectionGeneration::new(1),
        },
        Input::StoreResult {
            effect: original.in_flight.answers.persist_id(),
            operation: old_token,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                opened(1, SessionExpiry::OnDisconnect),
            ))),
        },
        Input::StoreResult {
            effect: old_close.in_flight.answers.persist_id(),
            operation: old_close.command.operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                closed(1),
            ))),
        },
    ];
    for input in old_inputs {
        assert!(
            apply(&mut owner, input).is_empty(),
            "old_incarnation_fact_retargeted"
        );
        assert_eq!(owner.sessions.len(), 1);
        assert_eq!(owner.sessions.as_slice()[0].id, SessionId::new(2));
        assert_eq!(owner.sessions.as_slice()[0].opened_by, Some(new_token));
        assert_eq!(
            owner.sessions.as_slice()[0].connection,
            Some(ConnectionGeneration::new(2))
        );
        assert!(owner.lifecycle.is_empty());
    }
}
#[test]
fn refused_takeover_still_closes_the_disconnected_ephemeral_incarnation() {
    let mut owner = world();
    let first = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
    let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
    let takeover = submit(&mut owner, 2, b"ephemeral", SessionExpiry::Never);
    assert!(takeover.iter().any(|(_, e)| matches!(e, Effect::CloseConnection { connection, .. } if *connection == ConnectionGeneration::new(1))));
    let flight = owner.lifecycle.first().unwrap().clone();
    let effects = apply(
        &mut owner,
        Input::StoreResult {
            effect: flight.in_flight.answers.persist_id(),
            operation: flight.command.operation,
            reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced)),
        },
    );
    assert!(effects.iter().any(|(_, e)| matches!(e, Effect::SessionRefused { connection, .. } if *connection == ConnectionGeneration::new(2))));
    assert!(effects.iter().any(|(_, e)| matches!(e, Effect::Persist { command } if matches!(command.recipe.get(), Recipe::SessionLifecycle(SessionLifecycle { action: SessionAction::Close { guard, .. }, .. }) if guard.session == SessionId::new(1) && guard.opened_by == Some(opened_by)))), "disconnected_ephemeral_takeover_refusal_leaks_capacity");
}
#[test]
fn impossible_committed_creation_at_full_capacity_is_refused_before_mutation() {
    let mut owner = world();
    let first = submit(&mut owner, 1, b"persistent", SessionExpiry::Never);
    known(&mut owner, &first, opened(1, SessionExpiry::Never));
    submit(&mut owner, 2, b"other", SessionExpiry::Never);
    let flight = owner.lifecycle.first().unwrap().clone();
    let previous = owner.sessions.as_slice().to_vec();
    let input = Input::StoreResult {
        effect: flight.in_flight.answers.persist_id(),
        operation: flight.command.operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
            opened(2, SessionExpiry::Never),
        ))),
    };
    assert!(
        matches!(
            owner.step(input, TURN),
            StepOutcome::Fatal(CoreFault::ContradictoryOutcome { .. })
        ),
        "committed_creation_exceeds_owner_capacity"
    );
    assert_eq!(owner.sessions.as_slice(), previous.as_slice());
    assert_eq!(owner.lifecycle.as_slice(), &[flight]);
    assert!(drain(&mut owner).is_empty());
}
fn wide_world(max_routes: u32) -> Owner {
    Owner::new(
        OwnerConfig {
            max_sessions: bound(4),
            max_routes: bound(max_routes),
            max_exchanges: bound(8),
            max_deliveries: bound(8),
            session_qos2_exchanges: NonZeroU32::MAX,
            account: AccountId::new(1),
            outgoing_bytes: 1 << 26,
            payload_bytes: PayloadBytes::new(1024),
            resolution_delay: LogicalDuration::new(1),
            retained_operations: bound(16),
            remembered_connections: bound(4),
            filter_key: FilterKey::new([7; 16]),
        },
        fresh_outbox(32),
    )
    .unwrap()
}
/// The bytes of `prefix` followed by `n`, a name of a fixture.
fn named(prefix: &str, n: u32) -> Vec<u8> {
    use core::fmt::Write;
    let mut name = alloc::string::String::new();
    write!(name, "{prefix}{n}").unwrap();
    name.into_bytes()
}
fn route_of(topic: &[u8], target: u64) -> Route {
    Route {
        fully_covered: true,
        topic: bytes(topic),
        target: SessionId::new(target),
        target_revision: Revision::new(1),
        max_qos: Qos::AtLeastOnce,
        options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
        identifier: None,
    }
}
/// Retiring a session reads its own routes and moves one route for each
/// at most, whatever the number of routes of the others; the end of a
/// session without a route reads none.
#[test]
fn retiring_a_session_reads_its_own_routes_only() {
    for others in [16, 16_000] {
        let mut owner = wide_world(others + 8);
        for n in 0..8 {
            owner.push_route(route_of(&named("mine/", n), 3)).unwrap();
        }
        for n in 0..others {
            owner.push_route(route_of(&named("other/", n), 2)).unwrap();
        }
        use crate::work::Work;
        let counts = super::super::close_work::Counts::watch(&mut owner);
        let mut retire = |session: u64| {
            owner.retire_session(SessionId::new(session)).unwrap();
            [Work::RouteInspected, Work::RouteMoved].map(|work| counts.take(work))
        };
        assert_eq!(retire(1), [0, 0], "publisher: read, moved");
        assert_eq!(retire(3), [8, 8], "subscriber: read, moved");
        assert_eq!(owner.routes.len(), others as usize);
        assert!(
            owner
                .routes
                .as_slice()
                .iter()
                .all(|route| route.target == SessionId::new(2))
        );
    }
}
/// A lifecycle `Persist` is emitted only with room for its answer
/// (`PersistRoom`), beside those already waiting in the box: an open
/// that finds none is handed back, nothing drawn, and waits for the
/// disposition of an answer.
#[test]
fn a_lifecycle_persist_is_emitted_only_with_room_for_its_answer() {
    let mut owner = prompt_world(4);
    let open = |n: u64, name: &[u8]| Input::OpenSession {
        connection: ConnectionGeneration::new(n),
        client_id: bytes(name),
        clean_start: false,
        expiry: SessionExpiry::Never,
    };
    owner.set_persist_room(PersistRoom { free: 0 });
    let counters = owner.counters;
    let outcome = owner.step_checked(open(1, b"first"), TURN);
    let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(
        (need.resource, need.wake),
        (Resource::ResultSlots, WakeCondition::ResourceReleased)
    );
    assert_eq!(owner.counters, counters, "persist_refusal_drew_an_identity");
    assert!(owner.lifecycle.is_empty() && owner.outbox.is_empty());
    // Room for one answer: the open is emitted; a second one, batch-safe,
    // waits while the first's `Persist` waits in the box.
    owner.set_persist_room(PersistRoom { free: 1 });
    let outcome = owner.step_checked(input, TURN);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    assert_eq!(owner.outbox.control_persists(), 1);
    let outcome = owner.step_checked(open(2, b"second"), TURN);
    assert!(
        matches!(outcome, StepOutcome::NeedCapacity { need, .. } if need.wake == WakeCondition::ResourceReleased),
        "{outcome:?}"
    );
    owner.set_persist_room(PersistRoom { free: 2 });
    let outcome = owner.step_checked(open(2, b"second"), TURN);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    assert_eq!(owner.outbox.control_persists(), 2);
}
/// The follow-up of a refused takeover, the close of the disconnected
/// ephemeral session, reuses the room its own answer's disposition
/// returns: with that room alone, which the adapter counts for the step
/// of that answer, the answer is applied and the close emitted; with
/// none, the answer is handed back and nothing is applied.
#[test]
fn a_refused_takeovers_close_reuses_the_room_of_its_own_answer() {
    let mut owner = world();
    let first = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
    let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
    let _ = submit(&mut owner, 2, b"ephemeral", SessionExpiry::Never);
    let flight = owner.lifecycle.first().unwrap().clone();
    let refusal = || Input::StoreResult {
        effect: flight.in_flight.answers.persist_id(),
        operation: flight.command.operation,
        reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced)),
    };
    owner.set_persist_room(PersistRoom { free: 0 });
    let outcome = owner.step_checked(refusal(), TURN);
    assert!(
        matches!(outcome, StepOutcome::NeedCapacity { need, .. } if need.wake == WakeCondition::ResourceReleased),
        "{outcome:?}"
    );
    assert_eq!(owner.lifecycle.len(), 1);
    assert_eq!(
        owner.lifecycle[0].command.operation,
        flight.command.operation
    );
    owner.set_persist_room(PersistRoom { free: 1 });
    let effects = apply(&mut owner, refusal());
    assert!(effects.iter().any(|(_, e)| matches!(e, Effect::Persist { command } if matches!(command.recipe.get(), Recipe::SessionLifecycle(SessionLifecycle { action: SessionAction::Close { guard, .. }, .. }) if guard.session == SessionId::new(1) && guard.opened_by == Some(opened_by)))), "refused_takeover_close_not_emitted");
}
/// The follow-up of an ephemeral open whose transport closed before its
/// answer, the close of the session it opened, reuses the room of that
/// answer in the same way.
#[test]
fn a_closed_opens_close_reuses_the_room_of_its_own_answer() {
    let mut owner = world();
    let _ = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
    let _ = apply(
        &mut owner,
        Input::ConnectionClosed {
            connection: ConnectionGeneration::new(1),
        },
    );
    let flight = owner.lifecycle.first().unwrap().clone();
    assert!(flight.connection_closed);
    let committed = || Input::StoreResult {
        effect: flight.in_flight.answers.persist_id(),
        operation: flight.command.operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
            opened(1, SessionExpiry::OnDisconnect),
        ))),
    };
    owner.set_persist_room(PersistRoom { free: 0 });
    let outcome = owner.step_checked(committed(), TURN);
    assert!(
        matches!(outcome, StepOutcome::NeedCapacity { need, .. } if need.wake == WakeCondition::ResourceReleased),
        "{outcome:?}"
    );
    assert!(owner.sessions.is_empty(), "the refused answer was applied");
    owner.set_persist_room(PersistRoom { free: 1 });
    let effects = apply(&mut owner, committed());
    assert!(effects.iter().any(|(_, e)| matches!(e, Effect::Persist { command } if matches!(command.recipe.get(), Recipe::SessionLifecycle(SessionLifecycle { action: SessionAction::Close { guard, .. }, .. }) if guard.session == SessionId::new(1) && guard.opened_by == Some(flight.command.operation)))), "closed_open_close_not_emitted");
}
#[test]
fn a_new_ephemeral_session_ends_and_releases_the_owner_slot() {
    let mut owner = world();
    let connection = ConnectionGeneration::new(1);
    let opened = apply(
        &mut owner,
        Input::OpenSession {
            connection,
            client_id: bytes(b"ephemeral"),
            clean_start: false,
            expiry: SessionExpiry::OnDisconnect,
        },
    );
    assert_eq!(
        owner.sessions.len(),
        0,
        "creation is not known at submission"
    );
    let (_, frames) = known(
        &mut owner,
        &opened,
        SessionChange::Opened {
            session: SessionId::new(1),
            revision: Revision::new(1),
            session_present: false,
            expiry: SessionExpiry::OnDisconnect,
            retired: None,
            route_revision: Revision::new(0),
            cancelled: SessionCancellations::default(),
        },
    );
    assert!(
        frames.iter().any(|(_, effect)| matches!(
            effect,
            Effect::EmitFrame {
                frame: OutboundFrame::Connack {
                    session_present: false
                },
                ..
            }
        )),
        "known durable creation must precede CONNACK"
    );
    let close = apply(&mut owner, Input::ConnectionClosed { connection });
    assert_eq!(
        owner.sessions.len(),
        1,
        "closure is not known at submission"
    );
    known(
        &mut owner,
        &close,
        SessionChange::Closed {
            session: SessionId::new(1),
            route_revision: Revision::new(0),
            cancelled: SessionCancellations::default(),
        },
    );
    assert!(
        owner.sessions.is_empty(),
        "terminal_session_owner_history_retained"
    );
    assert!(owner.slots.is_empty());
}
fn submit_at(
    owner: &mut Owner,
    generation: u64,
    name: &[u8],
    expiry: SessionExpiry,
    now: u64,
) -> Vec<(EffectId, Effect)> {
    apply(
        owner,
        Input::OpenSessionAt {
            connection: ConnectionGeneration::new(generation),
            client_id: bytes(name),
            clean_start: false,
            expiry,
            now,
        },
    )
}
fn detach_at(
    owner: &mut Owner,
    generation: u64,
    opened_by: OperationId,
    expiry: SessionExpiry,
    observed_at: u64,
) -> SessionDetachment {
    let effects = apply(
        owner,
        Input::DetachSession {
            connection: ConnectionKey {
                session: SessionId::new(1),
                generation: ConnectionGeneration::new(generation),
            },
            opened_by: Some(opened_by),
            expiry,
            observed_at,
        },
    );
    let detached = SessionDetachment {
        operation: owner.lifecycle.first().unwrap().command.operation,
        deadline: expiry.deadline(observed_at).unwrap(),
    };
    let (_, emitted) = known(
        owner,
        &effects,
        SessionChange::Detached {
            session: SessionId::new(1),
            expiry,
            detached,
        },
    );
    assert!(
        emitted
            .iter()
            .all(|(_, e)| matches!(e, Effect::SessionChanged { .. }))
    );
    detached
}
#[test]
fn finite_open_retains_the_admissible_time_in_its_canonical_recipe() {
    let mut owner = world();
    let effects = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(7), 42);
    assert!(effects.iter().any(|(_, e)| matches!(e, Effect::Persist { command } if matches!(command.recipe.get(), Recipe::SessionLifecycle(SessionLifecycle { action: SessionAction::OpenAt { expiry: SessionExpiry::After(7), now: 42, .. }, .. })))), "finite_open_lost_authoritative_observation");
    known(&mut owner, &effects, opened(1, SessionExpiry::After(7)));
    assert_eq!(
        owner.connection_of(SessionId::new(1)),
        Some(ConnectionGeneration::new(1))
    );
}
#[test]
fn finite_detachment_unknown_result_keeps_the_original_deadline_and_operation() {
    let mut owner = world();
    let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 9);
    let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
    apply(
        &mut owner,
        Input::DetachSession {
            connection: ConnectionKey {
                session: SessionId::new(1),
                generation: ConnectionGeneration::new(1),
            },
            opened_by: Some(opened_by),
            expiry: SessionExpiry::After(1),
            observed_at: 123,
        },
    );
    let original = owner.lifecycle.first().unwrap().clone();
    assert!(matches!(
        original.command.action,
        SessionAction::Detach {
            observed_at: 123,
            ..
        }
    ));
    answer(&mut owner, StoreOutcome::PendingOrUnknown);
    assert!(owner.sessions.as_slice()[0].detached.is_none());
    assert_eq!(
        owner.sessions.len(),
        1,
        "detach_unknown_freed_session_capacity"
    );
    let resolution = apply(
        &mut owner,
        Input::Deadline {
            token: original.in_flight.deadline().expect("armed"),
            now: LogicalTime::new(10_000),
        },
    );
    let (effect, operation) = resolution
        .iter()
        .find_map(|(id, e)| match e {
            Effect::ResolveAndFence { operation } => Some((*id, *operation)),
            _ => None,
        })
        .unwrap();
    assert_eq!(operation, original.command.operation);
    assert_eq!(owner.lifecycle.first().unwrap().command, original.command);
    let detached = SessionDetachment {
        operation,
        deadline: Some(1_000_000_123),
    };
    apply(
        &mut owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                SessionChange::Detached {
                    session: SessionId::new(1),
                    expiry: SessionExpiry::After(1),
                    detached,
                },
            ))),
        },
    );
    assert_eq!(owner.sessions.as_slice()[0].detached(), Some(detached));
    assert!(
        apply(
            &mut owner,
            Input::ExpireSession {
                guard: SessionGuard {
                    session: SessionId::new(1),
                    opened_by: Some(opened_by)
                },
                detached,
                now: 1_000_000_122
            }
        )
        .is_empty()
    );
    let expiry = apply(
        &mut owner,
        Input::ExpireSession {
            guard: SessionGuard {
                session: SessionId::new(1),
                opened_by: Some(opened_by),
            },
            detached,
            now: 1_000_000_123,
        },
    );
    let (_, emitted) = known(&mut owner, &expiry, closed(1));
    assert!(
        matches!(
            emitted.as_slice(),
            [(
                _,
                Effect::SessionChanged {
                    connection: None,
                    ..
                }
            )]
        ),
        "transportless_expiry_exposed_a_phantom_generation"
    );
    assert!(owner.sessions.is_empty());
}
#[test]
fn time_aware_open_decides_expiry_even_when_the_timer_has_not_run() {
    for now in [999_999_999, 1_000_000_000, 1_000_000_001] {
        let mut owner = world();
        let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
        let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
        let detached = detach_at(&mut owner, 1, opened_by, SessionExpiry::After(1), 0);
        let next = submit_at(&mut owner, 2, b"finite", SessionExpiry::After(1), now);
        let resumes = now < 1_000_000_000;
        let mut change = opened(if resumes { 1 } else { 2 }, SessionExpiry::After(1));
        if let SessionChange::Opened {
            session_present,
            retired,
            ..
        } = &mut change
        {
            *session_present = resumes;
            *retired = (!resumes).then_some(SessionId::new(1));
        }
        let (_, frames) = known(&mut owner, &next, change);
        assert!(frames.iter().any(|(_, e)| matches!(e, Effect::EmitFrame { frame: OutboundFrame::Connack { session_present }, .. } if *session_present == resumes)), "resume_after_deadline_depended_on_timer_delivery");
        assert!(owner.sessions.as_slice()[0].detached.is_none());
        assert!(
            apply(
                &mut owner,
                Input::ExpireSession {
                    guard: SessionGuard {
                        session: SessionId::new(1),
                        opened_by: Some(opened_by)
                    },
                    detached,
                    now: u64::MAX
                }
            )
            .is_empty(),
            "old_timer_rebound_after_open"
        );
        assert_eq!(owner.sessions.len(), 1);
        assert_eq!(
            owner.sessions.as_slice()[0].connection,
            Some(ConnectionGeneration::new(2))
        );
    }
}
#[test]
fn a_detachment_and_timer_cannot_rearm_or_terminate_a_new_occurrence() {
    let mut owner = world();
    let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
    let (old_open, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
    let old_detached = detach_at(&mut owner, 1, old_open, SessionExpiry::After(1), 0);
    assert!(
        apply(
            &mut owner,
            Input::DetachSession {
                connection: ConnectionKey {
                    session: SessionId::new(1),
                    generation: ConnectionGeneration::new(1)
                },
                opened_by: Some(old_open),
                expiry: SessionExpiry::After(7),
                observed_at: 17
            }
        )
        .is_empty(),
        "duplicate_detachment_rearmed_deadline"
    );
    let resume = submit_at(&mut owner, 2, b"finite", SessionExpiry::After(1), 1);
    let mut resumed = opened(1, SessionExpiry::After(1));
    if let SessionChange::Opened {
        session_present, ..
    } = &mut resumed
    {
        *session_present = true;
    }
    let (new_open, _) = known(&mut owner, &resume, resumed);
    let current_detached = detach_at(&mut owner, 2, new_open, SessionExpiry::After(1), 100);
    assert_ne!(old_detached.operation, current_detached.operation);
    assert!(
        apply(
            &mut owner,
            Input::ExpireSession {
                guard: SessionGuard {
                    session: SessionId::new(1),
                    opened_by: Some(old_open)
                },
                detached: old_detached,
                now: u64::MAX
            }
        )
        .is_empty()
    );
    assert_eq!(
        owner.sessions.as_slice()[0].detached(),
        Some(current_detached)
    );
    let expiry = apply(
        &mut owner,
        Input::ExpireSession {
            guard: SessionGuard {
                session: SessionId::new(1),
                opened_by: Some(new_open),
            },
            detached: current_detached,
            now: 1_000_000_100,
        },
    );
    known(&mut owner, &expiry, closed(1));
    assert!(owner.sessions.is_empty());
}
#[test]
fn finite_open_on_a_lost_transport_never_invents_a_later_close_instant() {
    let mut owner = world();
    let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
    apply(
        &mut owner,
        Input::ConnectionClosed {
            connection: ConnectionGeneration::new(1),
        },
    );
    answer(&mut owner, StoreOutcome::PendingOrUnknown);
    let (opened_by, effects) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
    assert!(
        effects
            .iter()
            .all(|(_, e)| matches!(e, Effect::SessionChanged { .. })),
        "closed_open_recomputed_a_detachment_instant"
    );
    assert!(owner.connection_of(SessionId::new(1)).is_none());
    assert!(owner.sessions.as_slice()[0].detached.is_none());
    let detached = detach_at(&mut owner, 1, opened_by, SessionExpiry::After(1), 123);
    assert_eq!(detached.deadline, Some(1_000_000_123));
}
#[test]
fn an_active_finite_session_cannot_be_expired_and_never_override_has_no_deadline() {
    let mut owner = world();
    let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
    let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
    let invented = SessionDetachment {
        operation: opened_by,
        deadline: Some(1),
    };
    assert!(
        apply(
            &mut owner,
            Input::ExpireSession {
                guard: SessionGuard {
                    session: SessionId::new(1),
                    opened_by: Some(opened_by)
                },
                detached: invented,
                now: u64::MAX
            }
        )
        .is_empty(),
        "active_session_expired"
    );
    let detached = detach_at(&mut owner, 1, opened_by, SessionExpiry::Never, 3);
    assert_eq!(detached.deadline, None);
    assert!(
        apply(
            &mut owner,
            Input::ExpireSession {
                guard: SessionGuard {
                    session: SessionId::new(1),
                    opened_by: Some(opened_by)
                },
                detached,
                now: u64::MAX
            }
        )
        .is_empty()
    );
    let next = submit_at(&mut owner, 2, b"finite", SessionExpiry::Never, u64::MAX);
    let mut resumed = opened(1, SessionExpiry::Never);
    if let SessionChange::Opened {
        session_present, ..
    } = &mut resumed
    {
        *session_present = true;
    }
    known(&mut owner, &next, resumed);
    assert!(owner.sessions.as_slice()[0].detached.is_none());
    assert_eq!(owner.sessions.as_slice()[0].expiry, SessionExpiry::Never);
}
#[test]
fn repeated_finite_rearms_keep_only_the_live_session_and_bounded_rings() {
    let mut owner = world();
    let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
    let (mut token, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
    for generation in 1..=64 {
        let detached = detach_at(
            &mut owner,
            generation,
            token,
            SessionExpiry::After(1),
            generation,
        );
        let next = submit_at(
            &mut owner,
            generation + 1,
            b"finite",
            SessionExpiry::After(1),
            generation + 1,
        );
        let mut resumed = opened(1, SessionExpiry::After(1));
        if let SessionChange::Opened {
            session_present, ..
        } = &mut resumed
        {
            *session_present = true;
        }
        let (new_token, _) = known(&mut owner, &next, resumed);
        assert!(
            apply(
                &mut owner,
                Input::ExpireSession {
                    guard: SessionGuard {
                        session: SessionId::new(1),
                        opened_by: Some(token)
                    },
                    detached,
                    now: u64::MAX
                }
            )
            .is_empty()
        );
        token = new_token;
        assert_eq!(owner.sessions.len(), 1);
        assert!(owner.finished.len() <= 16);
        assert!(owner.closed.len() <= 4);
        assert!(!owner.session_status().lifecycle_pending);
    }
}

#[test]
fn a_contradictory_detachment_deadline_cannot_become_durable_knowledge() {
    let mut owner = world();
    let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
    let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
    apply(
        &mut owner,
        Input::DetachSession {
            connection: ConnectionKey {
                session: SessionId::new(1),
                generation: ConnectionGeneration::new(1),
            },
            opened_by: Some(opened_by),
            expiry: SessionExpiry::After(1),
            observed_at: 123,
        },
    );
    let flight = owner.lifecycle.first().unwrap().clone();
    let outcome = owner.step(
        Input::StoreResult {
            effect: flight.in_flight.answers.persist_id(),
            operation: flight.command.operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                SessionChange::Detached {
                    session: SessionId::new(1),
                    expiry: SessionExpiry::After(1),
                    detached: SessionDetachment {
                        operation: flight.command.operation,
                        deadline: Some(1_000_000_124),
                    },
                },
            ))),
        },
        TURN,
    );
    assert!(
        matches!(outcome, StepOutcome::Fatal(CoreFault::ContradictoryOutcome { operation }) if operation == flight.command.operation),
        "detach_result_recalculated_deadline"
    );
    assert!(owner.sessions.as_slice()[0].detached.is_none());
    assert_eq!(owner.lifecycle.first().unwrap().command, flight.command);
}

#[test]
fn expiry_unknown_result_keeps_capacity_until_the_original_operation_resolves() {
    let mut owner = world();
    let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
    let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
    let detached = detach_at(&mut owner, 1, opened_by, SessionExpiry::After(1), 0);
    apply(
        &mut owner,
        Input::ExpireSession {
            guard: SessionGuard {
                session: SessionId::new(1),
                opened_by: Some(opened_by),
            },
            detached,
            now: 1_000_000_000,
        },
    );
    let flight = owner.lifecycle.first().unwrap().clone();
    answer(&mut owner, StoreOutcome::PendingOrUnknown);
    assert_eq!(
        owner.sessions.len(),
        1,
        "expiry_unknown_freed_session_capacity"
    );
    assert_eq!(owner.sessions.as_slice()[0].detached(), Some(detached));
    let resolution = apply(
        &mut owner,
        Input::Deadline {
            token: flight.in_flight.deadline().expect("armed"),
            now: LogicalTime::new(10_000),
        },
    );
    let (effect, operation) = resolution
        .iter()
        .find_map(|(effect, e)| match e {
            Effect::ResolveAndFence { operation } => Some((*effect, *operation)),
            _ => None,
        })
        .unwrap();
    assert_eq!(operation, flight.command.operation);
    apply(
        &mut owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                closed(1),
            ))),
        },
    );
    assert!(owner.sessions.is_empty());
    let next = submit_at(
        &mut owner,
        2,
        b"replacement",
        SessionExpiry::Never,
        2_000_000_000,
    );
    known(&mut owner, &next, opened(2, SessionExpiry::Never));
    assert!(
        apply(
            &mut owner,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    closed(1)
                )))
            }
        )
        .is_empty(),
        "old_expiry_result_ended_a_new_incarnation"
    );
    assert_eq!(
        owner.connection_of(SessionId::new(2)),
        Some(ConnectionGeneration::new(2))
    );
}

/// A revocation ends a detached session whatever its expiry, as a
/// transportless close with the revoked reason; it does nothing to a
/// session a connection is bound to, nor to another incarnation.
#[test]
fn a_revocation_closes_only_the_detached_session_it_names() {
    let mut owner = world();
    let first = submit_at(&mut owner, 1, b"kept", SessionExpiry::Never, 0);
    let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::Never));
    let guard = SessionGuard {
        session: SessionId::new(1),
        opened_by: Some(opened_by),
    };
    // Bound to its connection: nothing.
    assert!(
        apply(
            &mut owner,
            Input::EndAbsentSession {
                guard,
                reason: SessionEndReason::PolicyRevoked
            }
        )
        .is_empty()
    );
    assert!(owner.lifecycle.is_empty(), "revoked_a_live_session");
    detach_at(&mut owner, 1, opened_by, SessionExpiry::Never, 0);
    // Another incarnation: nothing.
    let stale = SessionGuard {
        session: SessionId::new(1),
        opened_by: None,
    };
    assert!(
        apply(
            &mut owner,
            Input::EndAbsentSession {
                guard: stale,
                reason: SessionEndReason::PolicyRevoked
            }
        )
        .is_empty()
    );
    assert!(owner.lifecycle.is_empty(), "revoked_another_incarnation");
    apply(
        &mut owner,
        Input::EndAbsentSession {
            guard,
            reason: SessionEndReason::PolicyRevoked,
        },
    );
    let flight = owner.lifecycle.first().expect("a revocation flight");
    assert_eq!(
        flight.command.action,
        SessionAction::Close {
            guard,
            reason: SessionEndReason::PolicyRevoked,
        }
    );
    let effects = answer(
        &mut owner,
        StoreOutcome::Committed(CommitFacts::SessionLifecycle(closed(1))),
    );
    assert!(
        effects.iter().any(|(_, e)| matches!(
            e,
            Effect::SessionChanged {
                connection: None,
                change: SessionChange::Closed { .. },
                ..
            }
        )),
        "revocation_named_a_connection: {effects:?}"
    );
    assert!(owner.sessions.is_empty());
}

/// A revocation is in flight from its submission to the store's
/// answer: committed, the session ends; refused, it is held and may be
/// revoked again; fenced, its end stays owed and in flight.
#[test]
fn a_revocation_is_in_flight_until_the_store_answers_it() {
    for (label, outcome, held, in_flight) in [
        (
            "committed",
            StoreOutcome::Committed(CommitFacts::SessionLifecycle(closed(1))),
            false,
            false,
        ),
        (
            "refused",
            StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed),
            true,
            false,
        ),
        (
            "fenced",
            StoreOutcome::RejectedCertain(RejectReason::Fenced),
            true,
            true,
        ),
    ] {
        let mut owner = world();
        let first = submit_at(&mut owner, 1, b"kept", SessionExpiry::Never, 0);
        let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::Never));
        let guard = SessionGuard {
            session: SessionId::new(1),
            opened_by: Some(opened_by),
        };
        detach_at(&mut owner, 1, opened_by, SessionExpiry::Never, 0);
        assert!(
            !owner.session_operation_in_flight(guard),
            "before the revocation"
        );
        apply(
            &mut owner,
            Input::EndAbsentSession {
                guard,
                reason: SessionEndReason::PolicyRevoked,
            },
        );
        assert!(owner.session_operation_in_flight(guard), "submitted");
        answer(&mut owner, outcome);
        assert_eq!(owner.sessions.is_empty(), !held, "{label}");
        assert_eq!(
            owner.session_operation_in_flight(guard),
            in_flight,
            "{label}"
        );
        // Another incarnation of the session is not held back.
        let other = SessionGuard {
            session: guard.session,
            opened_by: None,
        };
        assert!(
            !owner.session_operation_in_flight(other),
            "{label}: another incarnation"
        );
    }
}
#[test]
fn an_expired_open_cannot_claim_session_present_because_the_timer_was_delayed() {
    let mut owner = world();
    let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
    let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
    detach_at(&mut owner, 1, opened_by, SessionExpiry::After(1), 0);
    submit_at(
        &mut owner,
        2,
        b"finite",
        SessionExpiry::After(1),
        1_000_000_000,
    );
    let flight = owner.lifecycle.first().unwrap().clone();
    let mut wrong = opened(1, SessionExpiry::After(1));
    if let SessionChange::Opened {
        session_present, ..
    } = &mut wrong
    {
        *session_present = true;
    }
    let outcome = owner.step(
        Input::StoreResult {
            effect: flight.in_flight.answers.persist_id(),
            operation: flight.command.operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                wrong,
            ))),
        },
        TURN,
    );
    assert!(
        matches!(outcome, StepOutcome::Fatal(CoreFault::ContradictoryOutcome { operation }) if operation == flight.command.operation),
        "expired_open_resumed_without_timer"
    );
    assert!(owner.sessions.as_slice()[0].detached.is_some());
}
#[test]
fn recovery_refuses_a_finite_deadline_earlier_than_its_minimum_interval() {
    for seconds in [1, u32::MAX - 1] {
        let minimum = u64::from(seconds) * 1_000_000_000;
        for deadline in [0, minimum - 1, minimum, minimum + 1] {
            let mut owner = recovering_world_with_outbox(32);
            let operation = OperationId::new(
                owner.incarnation,
                RunEpoch::new(1),
                LogicalOwnerId::new(4),
                OperationSeq::new(1),
            );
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
                RecoveredFact::Session {
                    session: SessionId::new(1),
                    client_id: bytes(b"finite"),
                    revision: Revision::new(1),
                    expiry: SessionExpiry::After(seconds),
                    opened_by: Some(operation),
                    detached: Some(SessionDetachment {
                        operation,
                        deadline: Some(deadline),
                    }),
                    owner: None,
                },
            ];
            let outcome = owner.step(
                Input::Recovery {
                    facts: BoundedVec::from_slice(&facts, facts.len()).unwrap(),
                    last: true,
                },
                TURN,
            );
            if deadline < minimum {
                assert!(
                    matches!(outcome, StepOutcome::Fatal(CoreFault::ImpossibleInput)),
                    "finite_recovery_accepted_impossible_deadline"
                );
                assert!(owner.is_recovering());
                assert!(owner.sessions.is_empty());
            } else {
                assert!(matches!(outcome, StepOutcome::Applied { .. }));
                assert!(!owner.is_recovering());
                assert_eq!(
                    owner.sessions.as_slice()[0].detached().unwrap().deadline,
                    Some(deadline)
                );
            }
        }
    }
}

/// Replays `models/session-open-batch/MSessionOpenBatch.tla`:
/// concurrent distinct opens pipeline up to headroom, same-client /
/// same-connection / capacity-overflow transitions serialize cleanly, and
/// out-of-order commits preserve owner/store consistency.
#[test]
fn concurrent_distinct_opens_pipeline_and_serialize_conflicts() {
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
            NonZeroUsize::new(64).unwrap(),
            bound(8),
        )
        .unwrap();
    let mut owner = Owner::new(
        OwnerConfig {
            max_sessions: bound(3),
            max_routes: bound(4),
            max_exchanges: bound(8),
            max_deliveries: bound(8),
            session_qos2_exchanges: NonZeroU32::MAX,
            account: AccountId::new(1),
            outgoing_bytes: 1 << 26,
            payload_bytes: PayloadBytes::new(1024),
            resolution_delay: LogicalDuration::new(1),
            retained_operations: bound(16),
            remembered_connections: bound(8),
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

    let open_will = |owner: &mut Owner,
                     generation: u64,
                     client_id: &[u8],
                     clean_start: bool,
                     expiry: SessionExpiry,
                     now: u64| {
        owner.step(
            Input::OpenSessionWillAt {
                owner: None,
                connection: ConnectionGeneration::new(generation),
                client_id: bytes(client_id),
                clean_start,
                expiry,
                now,
                will: None,
            },
            TURN,
        )
    };

    // 1. Concurrent distinct opens pipeline (replays NeverBatched witness).
    assert!(matches!(
        open_will(&mut owner, 1, b"c1", false, SessionExpiry::OnDisconnect, 1),
        StepOutcome::Applied { .. }
    ));
    let e1 = drain(&mut owner);
    assert!(matches!(
        open_will(&mut owner, 2, b"c2", false, SessionExpiry::Never, 2),
        StepOutcome::Applied { .. }
    ));
    let e2 = drain(&mut owner);
    assert_eq!(owner.lifecycle_count(), 2);

    // 2. Same-client and same-connection opens serialize (replays mut-same-client).
    assert!(matches!(
        open_will(&mut owner, 3, b"c1", false, SessionExpiry::Never, 3),
        StepOutcome::NeedCapacity { .. }
    ));
    assert!(matches!(
        open_will(&mut owner, 1, b"c3", false, SessionExpiry::Never, 3),
        StepOutcome::NeedCapacity { .. }
    ));

    // 3. Third distinct open fits max_sessions=3; fourth is refused until capacity frees
    // (replays mut-no-capacity).
    assert!(matches!(
        open_will(&mut owner, 4, b"c3", false, SessionExpiry::Never, 4),
        StepOutcome::Applied { .. }
    ));
    let e3 = drain(&mut owner);
    assert_eq!(owner.lifecycle_count(), 3);
    assert!(matches!(
        open_will(&mut owner, 5, b"c4", false, SessionExpiry::Never, 5),
        StepOutcome::NeedCapacity { .. }
    ));

    // 4. Out-of-order commits (c2, then c3, then c1) deliver each peer its own CONNACK.
    let (op2, f2) = known(&mut owner, &e2, opened(2, SessionExpiry::Never));
    assert!(f2.iter().any(|(_, e)| matches!(
        e,
        Effect::EmitFrame {
            connection,
            frame: OutboundFrame::Connack { session_present: false },
            ..
        } if connection.generation == ConnectionGeneration::new(2)
    )));
    let (op3, f3) = known(&mut owner, &e3, opened(3, SessionExpiry::Never));
    assert!(f3.iter().any(|(_, e)| matches!(
        e,
        Effect::EmitFrame {
            connection,
            frame: OutboundFrame::Connack { session_present: false },
            ..
        } if connection.generation == ConnectionGeneration::new(4)
    )));
    let (op1, f1) = known(&mut owner, &e1, opened(1, SessionExpiry::OnDisconnect));
    assert!(f1.iter().any(|(_, e)| matches!(
        e,
        Effect::EmitFrame {
            connection,
            frame: OutboundFrame::Connack { session_present: false },
            ..
        } if connection.generation == ConnectionGeneration::new(1)
    )));
    assert_eq!(owner.lifecycle_count(), 0);
    assert_eq!(owner.sessions.len(), 3);

    // 5. Detach c2, then start a non-destructive resume of c2.
    let detach_c2 = apply(
        &mut owner,
        Input::EndSessionWill {
            connection: ConnectionKey {
                session: SessionId::new(2),
                generation: ConnectionGeneration::new(2),
            },
            opened_by: Some(op2),
            expiry: SessionExpiry::Never,
            observed_at: 10,
            publish: false,
        },
    );
    let detach_op = owner.lifecycle.first().unwrap().command.operation;
    known(
        &mut owner,
        &detach_c2,
        SessionChange::Detached {
            session: SessionId::new(2),
            expiry: SessionExpiry::Never,
            detached: SessionDetachment {
                operation: detach_op,
                deadline: None,
            },
        },
    );
    assert!(matches!(
        open_will(&mut owner, 6, b"c2", false, SessionExpiry::Never, 20),
        StepOutcome::Applied { .. }
    ));
    let e2_resume = drain(&mut owner);
    assert_eq!(owner.lifecycle_count(), 1);
    // The end of c1, another session, joins the resume (ADR 0069,
    // section 3; replays MLifecycleBatch's reach-mixed-group).
    let close_c1 = apply(
        &mut owner,
        Input::EndSessionWill {
            connection: ConnectionKey {
                session: SessionId::new(1),
                generation: ConnectionGeneration::new(1),
            },
            opened_by: Some(op1),
            expiry: SessionExpiry::OnDisconnect,
            observed_at: 21,
            publish: false,
        },
    );
    assert_eq!(owner.lifecycle_count(), 2);
    // 6. The sessions are full: a fresh open of c4 finds no slot in
    // c1's uncommitted close (replays mut-expiry-counts-free).
    assert!(matches!(
        open_will(&mut owner, 8, b"c4", false, SessionExpiry::Never, 31),
        StepOutcome::NeedCapacity { .. }
    ));
    let mut resumed = opened(2, SessionExpiry::Never);
    if let SessionChange::Opened {
        session_present, ..
    } = &mut resumed
    {
        *session_present = true;
    }
    known(&mut owner, &e2_resume, resumed);
    known(&mut owner, &close_c1, closed(1));
    assert_eq!(owner.lifecycle_count(), 0);
    assert_eq!(owner.sessions.len(), 2);

    // With c1 retired, c4 opens cleanly and c3's binding remained untouched.
    assert!(matches!(
        open_will(&mut owner, 8, b"c4", false, SessionExpiry::Never, 32),
        StepOutcome::Applied { .. }
    ));
    let e4 = drain(&mut owner);
    known(&mut owner, &e4, opened(4, SessionExpiry::Never));
    assert_eq!(owner.sessions.len(), 3);
    assert_eq!(
        owner.connection_of(SessionId::new(3)),
        Some(ConnectionGeneration::new(4))
    );
    let _ = op3;
}

/// A recovered owner whose session table is full (`max_sessions = 2`):
/// `detached-1` (session 1, no connection) and `active-2` (session 2).
fn mixed_capacity_owner() -> Owner {
    let incarnation = StoreIncarnation::new(1);
    let epoch = RunEpoch::new(2);
    let mut opening = EpochOpening::new(incarnation, StartupNonce::new([9; 16]));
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
            NonZeroUsize::new(64).unwrap(),
            bound(8),
        )
        .unwrap();
    let mut owner = Owner::new(
        OwnerConfig {
            max_sessions: bound(2),
            max_routes: bound(4),
            max_exchanges: bound(8),
            max_deliveries: bound(8),
            session_qos2_exchanges: NonZeroU32::MAX,
            account: AccountId::new(1),
            outgoing_bytes: 1 << 26,
            payload_bytes: PayloadBytes::new(1024),
            resolution_delay: LogicalDuration::new(1),
            retained_operations: bound(16),
            remembered_connections: bound(8),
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
        RecoveredFact::Session {
            session: SessionId::new(1),
            client_id: bytes(b"detached-1"),
            revision: Revision::new(1),
            expiry: SessionExpiry::Never,
            opened_by: None,
            detached: None,
            owner: None,
        },
        RecoveredFact::Session {
            session: SessionId::new(2),
            client_id: bytes(b"active-2"),
            revision: Revision::new(1),
            expiry: SessionExpiry::Never,
            opened_by: None,
            detached: None,
            owner: None,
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
    assert_eq!(owner.sessions.len(), 2);
    owner
}

/// Mirrors `MSessionOpenBatch-reach-mixed-capacity.cfg`: with a full
/// session table (`max_sessions = 2`) and no active flights, a fresh
/// opening is marked batch-safe and a distinct detached session can resume
/// alongside it in the same batch. The store refuses the fresh open for
/// capacity and commits the detached resume (`session_present: true`).
#[test]
fn mixed_capacity_batch_refuses_fresh_open_and_commits_detached_resume() {
    for refuse_first in [true, false] {
        let mut owner = mixed_capacity_owner();

        // 1. Fresh client at capacity is admitted with batch_safe = true when idle.
        assert!(matches!(
            owner.step(
                Input::OpenSessionWillAt {
                    owner: None,
                    connection: ConnectionGeneration::new(10),
                    client_id: bytes(b"fresh-3"),
                    clean_start: false,
                    expiry: SessionExpiry::Never,
                    now: 1,
                    will: None,
                },
                TURN,
            ),
            StepOutcome::Applied { .. }
        ));
        let fresh_effects = drain(&mut owner);
        let (fresh_eid, fresh_op) = fresh_effects
            .iter()
            .find_map(|(id, e)| match e {
                Effect::Persist { command } => Some((*id, command.recipe.operation())),
                _ => None,
            })
            .expect("fresh Persist");

        // 2. Distinct detached session resumes alongside it in the same batch.
        assert!(matches!(
            owner.step(
                Input::OpenSessionWillAt {
                    owner: None,
                    connection: ConnectionGeneration::new(11),
                    client_id: bytes(b"detached-1"),
                    clean_start: false,
                    expiry: SessionExpiry::Never,
                    now: 2,
                    will: None,
                },
                TURN,
            ),
            StepOutcome::Applied { .. }
        ));
        let resume_effects = drain(&mut owner);
        assert_eq!(owner.lifecycle_count(), 2);

        let apply_refusal = |owner: &mut Owner| {
            let out = apply(
                owner,
                Input::StoreResult {
                    effect: fresh_eid,
                    operation: fresh_op,
                    reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                        RejectReason::SessionCapacityExceeded,
                    )),
                },
            );
            assert!(
                out.iter().any(|(_, e)| matches!(
                    e,
                    Effect::SessionRefused {
                        connection,
                        reason: 0x97,
                    } if *connection == ConnectionGeneration::new(10)
                )),
                "fresh open at capacity must emit SessionRefused(0x97) (refuse_first={refuse_first}): {out:?}"
            );
            assert!(
                !out.iter()
                    .any(|(_, e)| matches!(e, Effect::EmitFrame { .. })),
                "refused fresh open must not emit CONNACK"
            );
        };

        let apply_resume = |owner: &mut Owner| {
            let mut change = opened(1, SessionExpiry::Never);
            if let SessionChange::Opened {
                session_present, ..
            } = &mut change
            {
                *session_present = true;
            }
            let (_, out) = known(owner, &resume_effects, change);
            assert!(
                out.iter().any(|(_, e)| matches!(
                    e,
                    Effect::EmitFrame {
                        connection,
                        frame: OutboundFrame::Connack { session_present: true },
                        ..
                    } if connection.generation == ConnectionGeneration::new(11)
                )),
                "detached resume must emit CONNACK with session_present=true (refuse_first={refuse_first}): {out:?}"
            );
        };

        if refuse_first {
            apply_refusal(&mut owner);
            apply_resume(&mut owner);
        } else {
            apply_resume(&mut owner);
            apply_refusal(&mut owner);
        }

        assert_eq!(owner.lifecycle_count(), 0);
        assert_eq!(owner.sessions.len(), 2);
        assert_eq!(
            owner.connection_of(SessionId::new(1)),
            Some(ConnectionGeneration::new(11))
        );
        assert_eq!(owner.connection_of(SessionId::new(3)), None);
    }
}

/// Lot 14, slice 2: the mixed batch of `mixed_capacity_owner` whose
/// group commit was durable while both answers were lost
/// (`PendingOrUnknown`, a logged commit whose call failed). The owner
/// knows nothing yet and keeps both flights; each is resolved by its
/// own `ResolveAndFence`, answered from its receipt as the store answers
/// it (`openings_are_decided_once` of `mqttiumd-store-volatile`):
/// the fresh open refused at capacity, the resume committed. The owner
/// then holds what the store holds, in either order of resolution.
#[test]
fn a_mixed_batch_answered_unknown_is_resolved_from_each_receipt() {
    for refuse_first in [true, false] {
        let mut owner = mixed_capacity_owner();
        for (connection, client_id) in [(10, b"fresh-3".as_slice()), (11, b"detached-1")] {
            apply(
                &mut owner,
                Input::OpenSessionWillAt {
                    owner: None,
                    connection: ConnectionGeneration::new(connection),
                    client_id: bytes(client_id),
                    clean_start: false,
                    expiry: SessionExpiry::Never,
                    now: connection,
                    will: None,
                },
            );
        }
        let flights = owner.lifecycle.as_slice().to_vec();
        assert_eq!(flights.len(), 2, "both opens are in flight together");
        // Each undecided answer spends the open's prompt resolution at
        // once (ADR 0071).
        let mut prompt = Vec::new();
        for flight in &flights {
            let out = apply(
                &mut owner,
                Input::StoreResult {
                    effect: flight.in_flight.answers.persist_id(),
                    operation: flight.command.operation,
                    reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
                },
            );
            assert!(
                !out.iter().any(|(_, e)| matches!(
                    e,
                    Effect::EmitFrame { .. } | Effect::SessionRefused { .. }
                )),
                "an unknown answer is neither a CONNACK nor a refusal: {out:?}"
            );
            prompt.extend(out.iter().filter_map(|(id, e)| match e {
                Effect::ResolveAndFence { operation } => Some((*id, *operation)),
                _ => None,
            }));
        }
        assert_eq!(owner.lifecycle_count(), 2, "nothing is guessed");
        assert_eq!(owner.connection_of(SessionId::new(1)), None);

        // The receipt of each operation, as the store returns it.
        let receipt = |connection: ConnectionGeneration| {
            if connection == ConnectionGeneration::new(10) {
                StoreOutcome::RejectedCertain(RejectReason::SessionCapacityExceeded)
            } else {
                let mut change = opened(1, SessionExpiry::Never);
                if let SessionChange::Opened {
                    session_present, ..
                } = &mut change
                {
                    *session_present = true;
                }
                StoreOutcome::Committed(CommitFacts::SessionLifecycle(change))
            }
        };
        let mut order = flights.clone();
        if !refuse_first {
            order.reverse();
        }
        let mut refused = false;
        let mut connack = false;
        for flight in &order {
            let (effect, operation) = prompt
                .iter()
                .copied()
                .find(|(_, operation)| *operation == flight.command.operation)
                .expect("the undecided open is resolved by the store");
            assert!(
                apply(
                    &mut owner,
                    Input::Deadline {
                        token: flight.in_flight.deadline,
                        now: LogicalTime::new(10_000),
                    },
                )
                .is_empty(),
                "its first deadline no longer resolves it"
            );
            let out = apply(
                &mut owner,
                Input::StoreResult {
                    effect,
                    operation,
                    reply: StoreReply::Outcome(receipt(flight.connection)),
                },
            );
            refused |= out.iter().any(|(_, e)| {
                matches!(
                    e,
                    Effect::SessionRefused {
                        connection,
                        reason: 0x97,
                    } if *connection == ConnectionGeneration::new(10)
                )
            });
            connack |= out.iter().any(|(_, e)| {
                matches!(
                    e,
                    Effect::EmitFrame {
                        connection,
                        frame: OutboundFrame::Connack { session_present: true },
                        ..
                    } if connection.generation == ConnectionGeneration::new(11)
                )
            });
        }
        assert!(refused, "the fresh open is refused from its receipt");
        assert!(connack, "the resume is acknowledged from its receipt");
        assert_eq!(owner.lifecycle_count(), 0);
        assert_eq!(owner.sessions.len(), 2, "what the store holds");
        assert_eq!(
            owner.connection_of(SessionId::new(1)),
            Some(ConnectionGeneration::new(11))
        );
        assert_eq!(owner.connection_of(SessionId::new(3)), None);
    }
}

/// ADR 0071: one prompt resolution per session open, spent by its
/// first deadline (after the open resolution delay) or by an undecided
/// answer, whichever comes first; never a second one.
mod prompt_resolution {
    use super::super::{Flight, MAX_CONCURRENT_SESSION_OPENS, PROMPT_OPEN_RESOLUTIONS, Prompt};
    use super::*;

    fn open(owner: &mut Owner, connection: u64, client: &[u8]) -> Vec<(EffectId, Effect)> {
        submit(owner, connection, client, SessionExpiry::Never)
    }
    fn flight_of(owner: &Owner, connection: u64) -> &Flight {
        owner
            .lifecycle
            .iter()
            .find(|f| f.connection == ConnectionGeneration::new(connection))
            .expect("the open is in flight")
    }
    fn armed(effects: &[(EffectId, Effect)]) -> Vec<u64> {
        effects
            .iter()
            .filter_map(|(_, e)| match e {
                Effect::ArmDeadline { after, .. } => Some(after.get()),
                _ => None,
            })
            .collect()
    }
    fn resolutions(effects: &[(EffectId, Effect)]) -> Vec<(EffectId, OperationId)> {
        effects
            .iter()
            .filter_map(|(id, e)| match e {
                Effect::ResolveAndFence { operation } => Some((*id, *operation)),
                _ => None,
            })
            .collect()
    }
    fn deadline(owner: &mut Owner, token: DeadlineToken) -> Vec<(EffectId, Effect)> {
        apply(
            owner,
            Input::Deadline {
                token,
                now: LogicalTime::new(100),
            },
        )
    }
    fn reply(
        owner: &mut Owner,
        effect: EffectId,
        operation: OperationId,
        outcome: StoreOutcome,
    ) -> Vec<(EffectId, Effect)> {
        apply(
            owner,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(outcome),
            },
        )
    }
    fn connack(effects: &[(EffectId, Effect)], connection: u64) -> bool {
        effects.iter().any(|(_, e)| {
            matches!(
                e,
                Effect::EmitFrame {
                    connection: key,
                    frame: OutboundFrame::Connack { .. },
                    ..
                } if key.generation == ConnectionGeneration::new(connection)
            )
        })
    }
    fn refusal(effects: &[(EffectId, Effect)]) -> Option<u8> {
        effects.iter().find_map(|(_, e)| match e {
            Effect::SessionRefused { reason, .. } => Some(*reason),
            _ => None,
        })
    }

    /// Trigger 1: no answer at all. The first deadline of the open
    /// falls after the open delay and resolves it; the next waits the
    /// full delay. A late undecided answer of the open then asks for
    /// nothing more, and the committed resolution acknowledges it.
    #[test]
    fn a_lost_open_answer_is_resolved_once_after_the_open_delay() {
        let mut owner = prompt_world(2);
        let submitted = open(&mut owner, 1, b"lost");
        assert_eq!(
            armed(&submitted),
            [OPEN_DELAY],
            "the first deadline of an open"
        );
        let flight = flight_of(&owner, 1).clone();
        let operation = flight.command.operation;
        let token = flight.in_flight.deadline().expect("armed");
        let probe = deadline(&mut owner, token);
        let [(effect, resolved)] = resolutions(&probe)[..] else {
            panic!("one prompt resolution: {probe:?}");
        };
        assert_eq!(resolved, operation);
        assert_eq!(armed(&probe), [DELAY], "every later resolution waits");
        assert!(deadline(&mut owner, token).is_empty(), "a deadline once");
        let late = reply(
            &mut owner,
            flight.in_flight.answers.persist_id(),
            operation,
            StoreOutcome::PendingOrUnknown,
        );
        assert!(resolutions(&late).is_empty(), "no second prompt resolution");
        assert!(armed(&late).is_empty());
        let committed = reply(
            &mut owner,
            effect,
            operation,
            StoreOutcome::Committed(CommitFacts::SessionLifecycle(opened(
                1,
                SessionExpiry::Never,
            ))),
        );
        assert!(connack(&committed, 1), "{committed:?}");
        assert_eq!(owner.lifecycle_count(), 0);
    }

    /// Trigger 2: an undecided answer resolves the open at once, in
    /// place of its deadline, which no longer resolves anything. The
    /// resolution proves the open fenced: Server unavailable.
    #[test]
    fn an_undecided_open_answer_is_resolved_at_once_and_its_deadline_goes_stale() {
        let mut owner = prompt_world(2);
        open(&mut owner, 1, b"undecided");
        let flight = flight_of(&owner, 1).clone();
        let operation = flight.command.operation;
        let first = flight.in_flight.deadline().expect("armed");
        let probe = reply(
            &mut owner,
            flight.in_flight.answers.persist_id(),
            operation,
            StoreOutcome::PendingOrUnknown,
        );
        let [(effect, resolved)] = resolutions(&probe)[..] else {
            panic!("one prompt resolution: {probe:?}");
        };
        assert_eq!(resolved, operation);
        assert_eq!(armed(&probe), [DELAY]);
        assert_ne!(flight_of(&owner, 1).in_flight.deadline(), Some(first));
        assert!(
            deadline(&mut owner, first).is_empty(),
            "the open deadline armed first resolves nothing"
        );
        let fenced = reply(
            &mut owner,
            effect,
            operation,
            StoreOutcome::RejectedCertain(RejectReason::Fenced),
        );
        assert_eq!(refusal(&fenced), Some(0x88), "{fenced:?}");
        assert!(!connack(&fenced, 1));
        assert_eq!(owner.lifecycle_count(), 0);
    }

    /// A prompt resolution left undecided spends the permission: the
    /// open is resolved again only after the full delay, and again
    /// after each.
    #[test]
    fn a_still_undecided_open_is_resolved_again_only_after_the_full_delay() {
        let mut owner = prompt_world(2);
        open(&mut owner, 1, b"persistent");
        let flight = flight_of(&owner, 1).clone();
        let operation = flight.command.operation;
        let probe = reply(
            &mut owner,
            flight.in_flight.answers.persist_id(),
            operation,
            StoreOutcome::PendingOrUnknown,
        );
        let [(effect, _)] = resolutions(&probe)[..] else {
            panic!("one prompt resolution: {probe:?}");
        };
        let undecided = reply(
            &mut owner,
            effect,
            operation,
            StoreOutcome::PendingOrUnknown,
        );
        assert!(
            undecided.is_empty(),
            "nothing before the full delay: {undecided:?}"
        );
        assert_eq!(flight_of(&owner, 1).prompt, Prompt::Spent);
        for _ in 0..2 {
            let token = flight_of(&owner, 1).in_flight.deadline().expect("armed");
            let retry = deadline(&mut owner, token);
            let [(effect, _)] = resolutions(&retry)[..] else {
                panic!("one resolution per deadline: {retry:?}");
            };
            assert_eq!(armed(&retry), [DELAY]);
            let again = reply(
                &mut owner,
                effect,
                operation,
                StoreOutcome::PendingOrUnknown,
            );
            assert!(again.is_empty(), "{again:?}");
        }
        assert_eq!(owner.lifecycle_count(), 1, "reconciled in the background");
    }

    /// An undecided answer of an open already undecided, that spends
    /// no prompt, is a self-transition changing no deadline, no
    /// resolution and no prompt: it is absorbed. The undecided answer
    /// of the prompt resolution itself still spends the prompt.
    #[test]
    fn a_repeated_undecided_open_answer_is_absorbed() {
        let mut owner = prompt_world(2);
        open(&mut owner, 1, b"repeated");
        let flight = flight_of(&owner, 1).clone();
        let operation = flight.command.operation;
        let persist = flight.in_flight.answers.persist_id();
        let probe = reply(
            &mut owner,
            persist,
            operation,
            StoreOutcome::PendingOrUnknown,
        );
        let [(effect, _)] = resolutions(&probe)[..] else {
            panic!("one prompt resolution: {probe:?}");
        };
        assert!(!owner.last_step_absorbed());
        let undecided = flight_of(&owner, 1).clone();
        let again = reply(
            &mut owner,
            persist,
            operation,
            StoreOutcome::PendingOrUnknown,
        );
        assert!(again.is_empty(), "{again:?}");
        assert!(owner.last_step_absorbed(), "the copy changes nothing");
        assert!(!owner.last_step_may_unblock_work());
        assert_eq!(flight_of(&owner, 1), &undecided);

        let spent = reply(
            &mut owner,
            effect,
            operation,
            StoreOutcome::PendingOrUnknown,
        );
        assert!(spent.is_empty(), "{spent:?}");
        assert!(!owner.last_step_absorbed(), "the prompt is spent");
        assert_eq!(flight_of(&owner, 1).prompt, Prompt::Spent);
        let spent_flight = flight_of(&owner, 1).clone();
        reply(
            &mut owner,
            effect,
            operation,
            StoreOutcome::PendingOrUnknown,
        );
        assert!(owner.last_step_absorbed(), "a spent prompt is spent once");
        assert_eq!(flight_of(&owner, 1), &spent_flight);
    }

    /// A fenced open is refused as Server unavailable, one without room
    /// for its session or its Will as Quota exceeded, one without a
    /// receipt, which there is in a moment, as Server busy, and any other
    /// lifecycle rejection is 0x80.
    #[test]
    fn each_refused_open_keeps_its_own_reason() {
        for (reason, code) in [
            (RejectReason::Fenced, 0x88),
            (RejectReason::SessionCapacityExceeded, 0x97),
            (RejectReason::CapacityExceeded(Resource::PayloadBytes), 0x97),
            (RejectReason::CapacityExceeded(Resource::ReceiptSlots), 0x89),
            (RejectReason::PreconditionFailed, 0x80),
            (RejectReason::EpochClosed, 0x80),
        ] {
            let mut owner = prompt_world(2);
            open(&mut owner, 1, b"refused");
            let refused = answer(&mut owner, StoreOutcome::RejectedCertain(reason));
            assert_eq!(refusal(&refused), Some(code), "{reason:?}");
        }
    }

    /// Sixteen opens in flight, each answered undecided as a failed
    /// group commit answers them, and the prompt resolutions those
    /// answers asked for, with the deadline each open armed.
    fn failed_group(owner: &mut Owner) -> (Vec<Flight>, Vec<(EffectId, OperationId)>) {
        let opens = u64::try_from(MAX_CONCURRENT_SESSION_OPENS).unwrap();
        for connection in 1..=opens {
            open(owner, connection, connection.to_string().as_bytes());
        }
        assert_eq!(owner.lifecycle_count(), MAX_CONCURRENT_SESSION_OPENS);
        let flights: Vec<Flight> = owner.lifecycle.to_vec();
        let mut prompt = Vec::new();
        for flight in &flights {
            let out = reply(
                owner,
                flight.in_flight.answers.persist_id(),
                flight.command.operation,
                StoreOutcome::PendingOrUnknown,
            );
            let probes = resolutions(&out);
            // A probing open waits the full delay; one that found no
            // place tries again after the open delay.
            let expected = if probes.is_empty() { OPEN_DELAY } else { DELAY };
            assert_eq!(armed(&out), [expected]);
            prompt.extend(probes);
            assert!(probing(owner) <= PROMPT_OPEN_RESOLUTIONS);
        }
        assert_eq!(prompt.len(), PROMPT_OPEN_RESOLUTIONS);
        for flight in &flights {
            let token = flight.in_flight.deadline().expect("armed");
            assert!(deadline(owner, token).is_empty(), "stale");
        }
        (flights, prompt)
    }
    fn probing(owner: &Owner) -> usize {
        owner
            .lifecycle
            .iter()
            .filter(|f| matches!(f.prompt, Prompt::Probing(_)))
            .count()
    }
    /// Fires the deadline each waiting open (`Allowed`) holds now, and
    /// returns the prompt resolutions it emitted.
    fn waiting_deadlines(owner: &mut Owner) -> Vec<(EffectId, OperationId)> {
        let waiting: Vec<DeadlineToken> = owner
            .lifecycle
            .iter()
            .filter(|f| f.prompt == Prompt::Allowed)
            .map(|f| f.in_flight.deadline().expect("armed"))
            .collect();
        let mut probes = Vec::new();
        for token in waiting {
            let out = deadline(owner, token);
            let emitted = resolutions(&out);
            let expected = if emitted.is_empty() {
                OPEN_DELAY
            } else {
                DELAY
            };
            assert_eq!(armed(&out), [expected]);
            probes.extend(emitted);
            assert!(probing(owner) <= PROMPT_OPEN_RESOLUTIONS);
        }
        probes
    }

    /// A transient failure of a group of sixteen opens: four prompt
    /// resolutions at once, the others as their answers free places,
    /// at the open delay. Every open gets exactly one, none is lost,
    /// never more than `PROMPT_OPEN_RESOLUTIONS` are unanswered, and
    /// all are answered within four open delays.
    #[test]
    fn a_failed_group_of_opens_gets_every_prompt_resolution_a_few_at_a_time() {
        let mut owner = prompt_world(32);
        let (flights, mut pending) = failed_group(&mut owner);
        let mut per_open = BTreeMap::<OperationId, usize>::new();
        let mut rounds = 0;
        while !pending.is_empty() {
            rounds += 1;
            for (effect, operation) in core::mem::take(&mut pending) {
                *per_open.entry(operation).or_default() += 1;
                let fenced = reply(
                    &mut owner,
                    effect,
                    operation,
                    StoreOutcome::RejectedCertain(RejectReason::Fenced),
                );
                assert_eq!(refusal(&fenced), Some(0x88));
            }
            pending = waiting_deadlines(&mut owner);
        }
        assert_eq!(
            rounds,
            MAX_CONCURRENT_SESSION_OPENS / PROMPT_OPEN_RESOLUTIONS
        );
        assert_eq!(owner.lifecycle_count(), 0, "every open answered");
        assert_eq!(per_open.len(), flights.len());
        assert!(per_open.values().all(|count| *count == 1), "{per_open:?}");
    }

    /// The prompt resolutions stay unanswered: the waiting opens try
    /// again at each open delay and emit nothing while no place frees.
    /// The full delay frees the four places (their opens resolved again
    /// as every later time); the waiting opens then get theirs.
    #[test]
    fn opens_wait_for_a_place_while_the_prompt_resolutions_stay_unanswered() {
        let mut owner = prompt_world(32);
        let (_, first) = failed_group(&mut owner);
        for _ in 0..3 {
            assert!(waiting_deadlines(&mut owner).is_empty());
        }
        let waiting = MAX_CONCURRENT_SESSION_OPENS - PROMPT_OPEN_RESOLUTIONS;
        let allowed = || {
            owner
                .lifecycle
                .iter()
                .filter(|f| f.prompt == Prompt::Allowed)
                .count()
        };
        assert_eq!(allowed(), waiting);
        for (_, operation) in &first {
            let token = owner
                .lifecycle
                .iter()
                .find(|f| f.in_flight.operation == *operation)
                .and_then(|f| f.in_flight.deadline())
                .expect("armed");
            let retry = deadline(&mut owner, token);
            assert_eq!(resolutions(&retry).len(), 1, "a later resolution");
            assert_eq!(armed(&retry), [DELAY]);
        }
        assert_eq!(probing(&owner), 0, "the places are free");
        let second = waiting_deadlines(&mut owner);
        assert_eq!(second.len(), PROMPT_OPEN_RESOLUTIONS);
        assert!(second.iter().all(|probe| !first.contains(probe)));
        assert!(
            second
                .iter()
                .all(|(_, op)| first.iter().all(|(_, earlier)| earlier != op)),
            "an open gets one prompt resolution"
        );
    }

    /// The deadline of a close, or of any lifecycle command that is not
    /// an open, keeps the full delay and never resolves promptly.
    #[test]
    fn a_lifecycle_command_other_than_an_open_keeps_the_full_delay() {
        let mut owner = prompt_world(2);
        let first = submit(&mut owner, 1, b"closing", SessionExpiry::OnDisconnect);
        known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
        let close = apply(
            &mut owner,
            Input::ConnectionClosed {
                connection: ConnectionGeneration::new(1),
            },
        );
        assert_eq!(armed(&close), [DELAY]);
        assert_eq!(owner.lifecycle.first().unwrap().prompt, Prompt::Never);
        let undecided = answer(&mut owner, StoreOutcome::PendingOrUnknown);
        assert!(resolutions(&undecided).is_empty(), "{undecided:?}");
    }
}

/// A session end fenced by its resolution never executed, but the end
/// itself is still owed: the owner keeps it and issues it again, under
/// a fresh operation and with the exact disposition, after the
/// resolution delay (the medium that left it undecided may still be
/// failing).
mod fenced_end {
    use super::super::Flight;
    use super::*;

    fn fenced(owner: &mut Owner) -> (Flight, Vec<(EffectId, Effect)>) {
        let flight = owner.lifecycle.first().unwrap().clone();
        let effects = answer(owner, StoreOutcome::PendingOrUnknown);
        assert!(effects.is_empty(), "{effects:?}");
        let resolve = apply(
            owner,
            Input::Deadline {
                token: flight.in_flight.deadline().expect("armed"),
                now: LogicalTime::new(DELAY),
            },
        );
        let effect = resolve
            .iter()
            .find_map(|(id, e)| match e {
                Effect::ResolveAndFence { operation } if *operation == flight.command.operation => {
                    Some(*id)
                }
                _ => None,
            })
            .expect("the original operation is resolved");
        let effects = apply(
            owner,
            Input::StoreResult {
                effect,
                operation: flight.command.operation,
                reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced)),
            },
        );
        (flight, effects)
    }

    /// Fences the end in flight and returns the one issued again in
    /// its place: not at once, after the full resolution delay, under
    /// a fresh operation, with the same action.
    fn issued_again(owner: &mut Owner) -> Flight {
        let (original, effects) = fenced(owner);
        assert!(
            !effects
                .iter()
                .any(|(_, e)| matches!(e, Effect::Persist { .. })),
            "a fenced end is issued again at once: {effects:?}"
        );
        let token = effects
            .iter()
            .find_map(|(_, e)| match e {
                Effect::ArmDeadline { token, after } if after.get() == DELAY => Some(*token),
                _ => None,
            })
            .expect("fenced_session_end_forgotten");
        let effects = apply(
            owner,
            Input::Deadline {
                token,
                now: LogicalTime::new(2 * DELAY),
            },
        );
        let command = effects
            .iter()
            .find_map(|(_, e)| match e {
                Effect::Persist { command } => match command.recipe.get() {
                    Recipe::SessionLifecycle(command) => Some(command.clone()),
                    _ => None,
                },
                _ => None,
            })
            .expect("the fenced end is issued again");
        assert_ne!(command.operation, original.command.operation);
        assert!(command.operation > original.command.operation);
        assert_eq!(
            command.action, original.command.action,
            "the disposition is kept"
        );
        let flight = owner.lifecycle.first().unwrap().clone();
        assert_eq!(flight.command, command);
        assert_eq!(flight.connection, original.connection);
        assert_eq!(owner.lifecycle.len(), 1);
        flight
    }

    fn will_session(owner: &mut Owner, expiry: SessionExpiry) -> OperationId {
        let effects = apply(
            owner,
            Input::OpenSessionWillAt {
                owner: None,
                connection: ConnectionGeneration::new(1),
                client_id: bytes(b"w"),
                clean_start: false,
                expiry,
                now: 10,
                will: None,
            },
        );
        known(owner, &effects, opened(1, expiry)).0
    }

    fn end_will(owner: &mut Owner, opened_by: OperationId, expiry: SessionExpiry, publish: bool) {
        let effects = apply(
            owner,
            Input::EndSessionWill {
                connection: ConnectionKey {
                    session: SessionId::new(1),
                    generation: ConnectionGeneration::new(1),
                },
                opened_by: Some(opened_by),
                expiry,
                observed_at: 11,
                publish,
            },
        );
        assert!(
            effects
                .iter()
                .any(|(_, e)| matches!(e, Effect::Persist { .. }))
        );
    }

    #[test]
    fn a_fenced_will_end_on_loss_is_issued_again_and_publishes_once() {
        let mut owner = prompt_world(2);
        let opened_by = will_session(&mut owner, SessionExpiry::OnDisconnect);
        end_will(&mut owner, opened_by, SessionExpiry::OnDisconnect, true);
        let again = issued_again(&mut owner);
        assert!(matches!(
            again.command.action,
            SessionAction::EndWill { publish: true, observed_at: 11, guard, .. }
                if guard.opened_by == Some(opened_by)
        ));
        let effects = answer(
            &mut owner,
            StoreOutcome::Committed(CommitFacts::SessionLifecycle(closed(1))),
        );
        assert!(effects.iter().any(|(_, e)| matches!(
            e,
            Effect::SessionChanged { operation, .. } if *operation == again.command.operation
        )));
        assert!(owner.sessions.is_empty());
        assert!(owner.lifecycle.is_empty());
    }

    #[test]
    fn a_fenced_normal_disconnect_keeps_the_cancellation_and_the_expiry_override() {
        let mut owner = prompt_world(2);
        let opened_by = will_session(&mut owner, SessionExpiry::Never);
        end_will(&mut owner, opened_by, SessionExpiry::After(5), false);
        let again = issued_again(&mut owner);
        assert!(matches!(
            again.command.action,
            SessionAction::EndWill {
                publish: false,
                expiry: SessionExpiry::After(5),
                observed_at: 11,
                ..
            }
        ));
    }

    #[test]
    fn a_fenced_close_of_an_ephemeral_session_is_issued_again() {
        let mut owner = prompt_world(2);
        let first = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
        let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
        apply(
            &mut owner,
            Input::ConnectionClosed {
                connection: ConnectionGeneration::new(1),
            },
        );
        let again = issued_again(&mut owner);
        assert!(matches!(
            again.command.action,
            SessionAction::Close { guard, reason: SessionEndReason::TransportLost }
                if guard.opened_by == Some(opened_by)
        ));
        assert_eq!(
            owner.sessions.len(),
            1,
            "nothing is guessed before the commit"
        );
    }

    #[test]
    fn a_fenced_detach_keeps_its_observation_time_and_expiry() {
        let mut owner = prompt_world(2);
        let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 9);
        let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
        apply(
            &mut owner,
            Input::DetachSession {
                connection: ConnectionKey {
                    session: SessionId::new(1),
                    generation: ConnectionGeneration::new(1),
                },
                opened_by: Some(opened_by),
                expiry: SessionExpiry::After(7),
                observed_at: 123,
            },
        );
        let again = issued_again(&mut owner);
        assert!(matches!(
            again.command.action,
            SessionAction::Detach {
                expiry: SessionExpiry::After(7),
                observed_at: 123,
                ..
            }
        ));
    }

    #[test]
    fn a_fenced_expiry_is_issued_again_for_the_same_detachment() {
        let mut owner = prompt_world(2);
        let first = submit_at(&mut owner, 1, b"finite", SessionExpiry::After(1), 0);
        let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::After(1)));
        let detached = detach_at(&mut owner, 1, opened_by, SessionExpiry::After(1), 0);
        apply(
            &mut owner,
            Input::ExpireSession {
                guard: SessionGuard {
                    session: SessionId::new(1),
                    opened_by: Some(opened_by),
                },
                detached,
                now: 1_000_000_000,
            },
        );
        let again = issued_again(&mut owner);
        assert!(matches!(
            again.command.action,
            SessionAction::Expire { detached: d, now: 1_000_000_000, .. } if d == detached
        ));
    }

    #[test]
    fn a_fenced_close_after_a_refused_takeover_is_issued_again() {
        let mut owner = prompt_world(2);
        let first = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
        let (opened_by, _) = known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
        submit(&mut owner, 2, b"ephemeral", SessionExpiry::Never);
        let refused = answer(
            &mut owner,
            StoreOutcome::RejectedCertain(RejectReason::Fenced),
        );
        assert!(
            refused
                .iter()
                .any(|(_, e)| matches!(e, Effect::SessionRefused { .. }))
        );
        let again = issued_again(&mut owner);
        assert!(matches!(
            again.command.action,
            SessionAction::Close { guard, .. } if guard.opened_by == Some(opened_by)
        ));
    }

    /// Two fences in a row, then a commit: one end committed, its
    /// disposition unchanged; meanwhile a successor waits, and the
    /// original operation's late answers are absorbed.
    #[test]
    fn two_fences_then_a_commit_end_the_session_once_before_a_successor_opens() {
        let mut owner = prompt_world(2);
        let opened_by = will_session(&mut owner, SessionExpiry::OnDisconnect);
        end_will(&mut owner, opened_by, SessionExpiry::OnDisconnect, true);
        let original = owner.lifecycle.first().unwrap().clone();
        let first = issued_again(&mut owner);
        // A successor of the same client waits for the old disposition.
        let successor = owner.step(
            Input::OpenSessionWillAt {
                owner: None,
                connection: ConnectionGeneration::new(2),
                client_id: bytes(b"w"),
                clean_start: false,
                expiry: SessionExpiry::OnDisconnect,
                now: 30_000,
                will: None,
            },
            TURN,
        );
        assert!(
            matches!(successor, StepOutcome::NeedCapacity { .. }),
            "{successor:?}"
        );
        let second = issued_again(&mut owner);
        assert!(second.command.operation > first.command.operation);
        assert_eq!(second.command.action, original.command.action);
        // A late repeat of the first fence changes nothing.
        assert!(
            apply(
                &mut owner,
                Input::StoreResult {
                    effect: original.in_flight.answers.persist_id(),
                    operation: original.command.operation,
                    reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced)),
                },
            )
            .is_empty()
        );
        let effects = answer(
            &mut owner,
            StoreOutcome::Committed(CommitFacts::SessionLifecycle(closed(1))),
        );
        let ends = effects
            .iter()
            .filter(|(_, e)| {
                matches!(
                    e,
                    Effect::SessionChanged {
                        change: SessionChange::Closed { .. },
                        ..
                    }
                )
            })
            .count();
        assert_eq!(ends, 1);
        assert!(owner.sessions.is_empty());
        assert!(owner.lifecycle.is_empty());
        let successor = apply(
            &mut owner,
            Input::OpenSessionWillAt {
                owner: None,
                connection: ConnectionGeneration::new(2),
                client_id: bytes(b"w"),
                clean_start: false,
                expiry: SessionExpiry::OnDisconnect,
                now: 30_000,
                will: None,
            },
        );
        assert!(
            successor
                .iter()
                .any(|(_, e)| matches!(e, Effect::Persist { .. }))
        );
    }

    /// An end issued again and left undecided is resolved under its own
    /// operation, never the fenced one.
    #[test]
    fn an_undecided_reissue_is_resolved_under_its_own_operation() {
        let mut owner = prompt_world(2);
        let opened_by = will_session(&mut owner, SessionExpiry::OnDisconnect);
        end_will(&mut owner, opened_by, SessionExpiry::OnDisconnect, true);
        let again = issued_again(&mut owner);
        answer(&mut owner, StoreOutcome::PendingOrUnknown);
        let resolve = apply(
            &mut owner,
            Input::Deadline {
                token: again.in_flight.deadline().expect("armed"),
                now: LogicalTime::new(3 * DELAY),
            },
        );
        assert!(resolve.iter().any(|(_, e)| matches!(
            e,
            Effect::ResolveAndFence { operation } if *operation == again.command.operation
        )));
    }

    /// A refusal other than a fence is the store's decision: the end is
    /// not issued again.
    #[test]
    fn a_refusal_other_than_a_fence_is_not_issued_again() {
        let mut owner = prompt_world(2);
        let first = submit(&mut owner, 1, b"ephemeral", SessionExpiry::OnDisconnect);
        known(&mut owner, &first, opened(1, SessionExpiry::OnDisconnect));
        apply(
            &mut owner,
            Input::ConnectionClosed {
                connection: ConnectionGeneration::new(1),
            },
        );
        let effects = answer(
            &mut owner,
            StoreOutcome::RejectedCertain(RejectReason::SessionCapacityExceeded),
        );
        assert!(
            !effects
                .iter()
                .any(|(_, e)| matches!(e, Effect::ArmDeadline { .. }))
        );
        assert!(owner.lifecycle.is_empty());
    }
}
