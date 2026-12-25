//! The requested release (record 0074) at its edges: a box of the smallest
//! size receipts allow, the shared continuation that serves every requested
//! release and every fenced retry, the capacity that selects submission, and
//! late results judged against the terminal history the owner retains.
//! Fixtures from `release_requested.rs`.

use super::release_requested::{
    WHOLE, applied, commit, kinds, phase, publish, pubrel, resumed_with,
};
use super::*;
use alloc::vec::Vec;

/// Commits the admission among `effects`, the `Persist` of `raw`'s
/// PUBLISH, with the facts its recipe names.
pub(super) fn admit(
    owner: &mut Owner,
    effects: &[(EffectId, Effect)],
    raw: u16,
) -> Vec<(EffectId, Effect)> {
    let (effect, operation, facts) = admission(effects, raw);
    applied(
        owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
        },
    )
}

/// The admission among `effects` for `raw`: its effect, its operation and
/// the facts of its commit.
pub(super) fn admission(
    effects: &[(EffectId, Effect)],
    raw: u16,
) -> (EffectId, OperationId, CommitFacts) {
    effects
        .iter()
        .find_map(|(effect, taken)| match taken {
            Effect::Persist { command } => match command.recipe.get() {
                Recipe::AdmitPublication(admit) if admit.source.packet_id.get() == raw => Some((
                    *effect,
                    admit.operation,
                    CommitFacts::PublicationAdmitted {
                        publication: admit.publication,
                        exchange: admit.source.exchange,
                    },
                )),
                _ => None,
            },
            _ => None,
        })
        .expect("the admission's Persist")
}

/// The continuation a wake asks for: `MaintainReceipts` draws it.
fn asked_wake(owner: &mut Owner) -> ContinuationId {
    applied(owner, Input::MaintainReceipts)
        .iter()
        .find_map(|(_, effect)| match effect {
            Effect::Continue { continuation } => Some(*continuation),
            _ => None,
        })
        .expect("a wake")
}

fn step_wake(continuation: ContinuationId) -> Input {
    Input::Continue {
        continuation,
        budget: WorkUnits::new(64),
    }
}

/// The packet identifiers of the releases among `effects`, in order.
fn releases(effects: &[(EffectId, Effect)]) -> Vec<u16> {
    effects
        .iter()
        .filter_map(|(_, effect)| match effect {
            Effect::Persist { command } => match command.recipe.get() {
                Recipe::ReleaseInbound(release) => Some(release.packet_id.get()),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// The smallest box receipts allow has four places: a release, its
/// deadline and the two receipt maintenance keeps. A PUBREL that serves a
/// held repeated PUBREC while another held answer becomes eligible must not
/// plan that answer beside its release: the plan would need five places,
/// which the box never has, and the release would wait for ever, even with
/// the box empty. Frame reports are withheld: no write receipt releases
/// the answer. The release is submitted once, and the answers follow in
/// order.
#[test]
fn a_four_slot_box_submits_the_release_of_a_held_repeat_and_the_answers_follow() {
    let mut owner = resumed_with(4, 1);
    // Y and C are new publications, A (1) is recovered awaiting PUBREL and
    // received again behind them, B comes last.
    let y = applied(&mut owner, publish(20, 1));
    assert_eq!(kinds(&y), ["Persist", "ArmDeadline"]);
    let c = applied(&mut owner, publish(21, 2));
    assert!(
        applied(&mut owner, publish(1, 3)).is_empty(),
        "A's PUBREC waits"
    );
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::AnswerHeld));
    let b = applied(&mut owner, publish(22, 4));
    assert!(
        admit(&mut owner, &c, 21).is_empty(),
        "C's PUBREC waits for Y"
    );
    assert!(admit(&mut owner, &b, 22).is_empty(), "B's PUBREC waits");
    // Y's commit answers Y and releases C's PUBREC; A's repeated PUBREC is
    // now eligible but still held, B's waits behind it.
    assert_eq!(kinds(&admit(&mut owner, &y, 20)), ["PUBREC", "PUBREC"]);
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::AnswerHeld));
    assert_eq!(phase(&owner, 22), Some(ExchangePhase::AnswerHeld));
    // A's PUBREL: its release fits the box only without B's answer.
    let mut submitted = applied(&mut owner, pubrel(1, 5));
    if submitted.is_empty() {
        // Recorded: a wake must submit it once the box is empty.
        assert_eq!(phase(&owner, 1), Some(ExchangePhase::ReleaseRequested));
        assert_eq!(owner.outbox().len(), 0, "the box is empty");
        let continuation = asked_wake(&mut owner);
        let outcome = owner.step_checked(step_wake(continuation), WHOLE);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "an empty box of four places refuses the wake: {outcome:?}"
        );
        submitted = super::release_requested::taken(&mut owner);
    }
    assert_eq!(releases(&submitted), [1], "exactly one release");
    assert_eq!(kinds(&submitted), ["ReleaseInbound", "ArmDeadline"]);
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::ReleasePending));
    assert_eq!(phase(&owner, 22), Some(ExchangePhase::AnswerHeld));
    // The commit answers A, then releases B's PUBREC.
    let answered = commit(&mut owner, &submitted, 1);
    assert_eq!(kinds(&answered), ["PUBCOMP", "PUBREC"]);
    assert_eq!(phase(&owner, 1), None);
    assert_eq!(phase(&owner, 22), Some(ExchangePhase::AwaitPubrel));
    assert_eq!(owner.releases_requested(), 0);
}

// The wake is one continuation the owner shares between every deferred
// release: it selects what it serves when it is stepped, not when it is
// drawn.

/// An owner whose box has 64 places and whose sessions, recovered from
/// `sessions` (identifier, client identifier, expiry), each hold one QoS 2
/// exchange awaiting its PUBREL (identifier 1); session `n` is connected
/// again on connection `n`, and the first receipt collection is answered.
fn sessions_resumed(sessions: &[(u64, &[u8], crate::contract::session::SessionExpiry)]) -> Owner {
    use crate::contract::command::StartupNonce;
    use crate::contract::effects::{InboundPhase, OwnerAuthority};
    use crate::contract::outcome::{EpochOpened, EpochOpening, OpeningOutcome, OpeningReply};
    use crate::contract::receipts::ReceiptCollectionReply;
    let bound = |count: u32| NonZeroU32::new(count).expect("at least one");
    let incarnation = StoreIncarnation::new(1);
    let epoch = RunEpoch::new(2);
    let mut opening = EpochOpening::new(incarnation, StartupNonce::new([9; 16]));
    let command = opening.submit(RunEpoch::new(1)).expect("first");
    let reply = OpeningReply {
        command,
        outcome: OpeningOutcome::Committed(EpochOpened { incarnation, epoch }),
    };
    assert!(opening.observe(reply).is_ok());
    let grant = opening.hand_over().expect("committed");
    let mut authority = OwnerAuthority::from_grant(grant, bound(1)).expect("small");
    let outbox = authority
        .create_outbox(
            LogicalOwnerId::new(0),
            NonZeroUsize::new(64).unwrap(),
            bound(64),
        )
        .expect("first box");
    let config = OwnerConfig {
        max_sessions: bound(4),
        max_routes: bound(4),
        max_exchanges: bound(16),
        max_deliveries: bound(16),
        session_qos2_exchanges: bound(8),
        account: AccountId::new(1),
        outgoing_bytes: 1 << 26,
        payload_bytes: PayloadBytes::new(1024 * 1024),
        resolution_delay: LogicalDuration::new(10_000),
        retained_operations: bound(16),
        remembered_connections: bound(8),
        filter_key: FilterKey::new([7; 16]),
    };
    let mut owner = Owner::new(config, outbox).expect("large enough");
    let mut facts = alloc::vec![
        RecoveredFact::Epoch { incarnation, epoch },
        RecoveredFact::Limits {
            max_targets_per_admission: routing::DEFAULT_TARGETS as u32,
            max_topic_bytes: 64,
            max_payload_bytes: PayloadBytes::new(32_768),
        },
        RecoveredFact::RouteTable {
            revision: Revision::new(1),
        },
    ];
    for (session, client, expiry) in sessions {
        facts.push(RecoveredFact::Session {
            session: SessionId::new(*session),
            client_id: super::release_requested::bytes(client),
            revision: Revision::new(1),
            expiry: *expiry,
            opened_by: None,
            detached: None,
            owner: None,
        });
    }
    for (session, _, _) in sessions {
        facts.push(RecoveredFact::InboundExchange {
            exchange: exchange_of(*session),
            packet_id: super::release_requested::id(1),
            publication: PublicationId::new(
                incarnation,
                RunEpoch::new(1),
                LogicalOwnerId::new(0),
                PublicationSeq::new(*session),
            ),
            phase: InboundPhase::AwaitPubrel,
            digest: crate::contract::message_digest::MessageDigest::from_be_bytes([0; 8]),
        });
    }
    let page = Input::Recovery {
        facts: BoundedVec::from_slice(&facts, facts.len()).expect("fits"),
        last: true,
    };
    assert!(applied(&mut owner, page).is_empty());
    for (session, client, _) in sessions {
        applied(
            &mut owner,
            Input::Packet {
                connection: ConnectionGeneration::new(*session),
                ingress_order: 0,
                packet: InboundPacket::ConnectResume {
                    client_id: super::release_requested::bytes(client),
                },
            },
        );
    }
    let effects = applied(&mut owner, Input::MaintainReceipts);
    let (effect, collection) = effects
        .iter()
        .find_map(|(effect, taken)| match taken {
            Effect::CollectReceipts { collection } => Some((*effect, *collection)),
            _ => None,
        })
        .expect("the collection");
    applied(
        &mut owner,
        Input::ReceiptsCollected {
            effect,
            collection,
            reply: ReceiptCollectionReply::Applied {
                closure: collection.closure,
                removed: 0,
                retained: 0,
                more: false,
            },
        },
    );
    assert!(owner.collection_ready());
    owner
}

fn exchange_of(session: u64) -> ExchangeId {
    ExchangeId {
        session: SessionId::new(session),
        generation: ExchangeGeneration::new(session),
    }
}

/// The PUBREL of the exchange of `session`, on its connection.
fn pubrel_of(session: u64, order: u64) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(session),
        ingress_order: order,
        packet: InboundPacket::Pubrel {
            packet_id: super::release_requested::id(1),
        },
    }
}

fn phase_of(owner: &Owner, session: u64) -> Option<ExchangePhase> {
    owner
        .exchange(SessionId::new(session), super::release_requested::id(1))
        .map(|(_, phase)| phase)
}

/// The sessions whose releases are among `effects`, in order.
fn released_sessions(effects: &[(EffectId, Effect)]) -> Vec<u64> {
    effects
        .iter()
        .filter_map(|(_, effect)| match effect {
            Effect::Persist { command } => match command.recipe.get() {
                Recipe::ReleaseInbound(release) => Some(release.source_session.get()),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// Two requested releases share one wake. The exchange the wake would have
/// served first ends with its session before the wake is stepped: the wake
/// then submits the other one. A wake is not addressed to an exchange.
#[test]
fn a_shared_wake_submits_a_surviving_request_after_another_one_ended() {
    use crate::contract::session::{SessionCancellations, SessionChange, SessionExpiry};
    let mut owner = sessions_resumed(&[
        (1, b"1", SessionExpiry::OnDisconnect),
        (2, b"2", SessionExpiry::Never),
    ]);
    owner.set_reply_room(ReplyRoom { free: 0 });
    assert!(applied(&mut owner, pubrel_of(1, 1)).is_empty());
    assert!(applied(&mut owner, pubrel_of(2, 1)).is_empty());
    assert_eq!(phase_of(&owner, 1), Some(ExchangePhase::ReleaseRequested));
    assert_eq!(phase_of(&owner, 2), Some(ExchangePhase::ReleaseRequested));
    owner.set_reply_room(ReplyRoom::UNBOUNDED);
    let continuation = asked_wake(&mut owner);
    // Session 1 ends with its connection: its requested release goes.
    let close = applied(
        &mut owner,
        Input::ConnectionClosed {
            connection: ConnectionGeneration::new(1),
        },
    );
    let (effect, operation) = close
        .iter()
        .find_map(|(effect, taken)| match taken {
            Effect::Persist { command } => Some((*effect, command.recipe.operation())),
            _ => None,
        })
        .expect("the close of session 1");
    applied(
        &mut owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                SessionChange::Closed {
                    session: SessionId::new(1),
                    route_revision: Revision::new(1),
                    cancelled: SessionCancellations::default(),
                },
            ))),
        },
    );
    assert_eq!(phase_of(&owner, 1), None, "the exchange of session 1 ended");
    assert_eq!(owner.releases_requested(), 1);
    // The wake, stepped, serves the request that survives.
    let submitted = applied(&mut owner, step_wake(continuation));
    assert_eq!(released_sessions(&submitted), [2]);
    assert_eq!(kinds(&submitted), ["ReleaseInbound", "ArmDeadline"]);
    assert_eq!(phase_of(&owner, 2), Some(ExchangePhase::ReleasePending));
    assert_eq!(owner.releases_requested(), 0);
}

/// A known fenced release awaiting its fresh preparation takes precedence
/// over a requested release when the shared wake is stepped: the wake
/// prepares the fenced one again, the request stays and owes a new wake,
/// which submits it.
#[test]
fn a_fenced_retry_takes_precedence_over_a_requested_release() {
    use crate::contract::receipts::{MAX_COLLECTION_ROWS, RECEIPT_WINDOW};
    use crate::contract::session::SessionExpiry;
    let mut owner = sessions_resumed(&[
        (1, b"1", SessionExpiry::Never),
        (2, b"2", SessionExpiry::Never),
    ]);
    // Session 2's release is submitted, then refused as fenced while no
    // control receipt is left: its fresh preparation is deferred.
    let release = applied(&mut owner, pubrel_of(2, 1));
    assert_eq!(released_sessions(&release), [2]);
    let (effect, operation) = release
        .iter()
        .find_map(|(effect, taken)| match taken {
            Effect::Persist { command } => Some((*effect, command.recipe.operation())),
            _ => None,
        })
        .expect("the release");
    // Session 1's PUBREL finds no room for its answer: requested.
    owner.set_reply_room(ReplyRoom { free: 0 });
    assert!(applied(&mut owner, pubrel_of(1, 1)).is_empty());
    owner.set_reply_room(ReplyRoom::UNBOUNDED);
    assert_eq!(phase_of(&owner, 1), Some(ExchangePhase::ReleaseRequested));
    owner.receipts.test_fill_window(usize::MAX);
    owner.counters.operation = Some(OperationSeq::new(RECEIPT_WINDOW as u64 + 1));
    let kept = applied(
        &mut owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced)),
        },
    );
    let Some((_, Effect::ArmDeadline { token, .. })) = kept.first() else {
        panic!("the deadline of the reissue: {kept:?}")
    };
    assert!(
        applied(
            &mut owner,
            Input::Deadline {
                token: *token,
                now: crate::contract::ids::LogicalTime::new(100),
            },
        )
        .is_empty(),
        "the reissue waits for a control receipt"
    );
    assert_eq!(phase_of(&owner, 2), Some(ExchangePhase::ReleasePending));
    // The shared wake is drawn for the request, then the collection frees
    // the control receipts.
    let continuation = asked_wake(&mut owner);
    let maintenance = applied(&mut owner, Input::MaintainReceipts);
    let (effect, collection) = maintenance
        .iter()
        .find_map(|(effect, taken)| match taken {
            Effect::CollectReceipts { collection } => Some((*effect, *collection)),
            _ => None,
        })
        .expect("a collection");
    let removed = MAX_COLLECTION_ROWS;
    applied(
        &mut owner,
        Input::ReceiptsCollected {
            effect,
            collection,
            reply: crate::contract::receipts::ReceiptCollectionReply::Applied {
                closure: collection.closure,
                removed,
                retained: RECEIPT_WINDOW as u64 - u64::from(removed),
                more: false,
            },
        },
    );
    // Stepped, the wake prepares the fenced release again first.
    let retry = applied(&mut owner, step_wake(continuation));
    assert_eq!(released_sessions(&retry), [2], "the fenced retry first");
    assert_eq!(phase_of(&owner, 1), Some(ExchangePhase::ReleaseRequested));
    assert!(owner.release_wake_owed());
    let continuation = asked_wake(&mut owner);
    let submitted = applied(&mut owner, step_wake(continuation));
    assert_eq!(released_sessions(&submitted), [1]);
    assert_eq!(phase_of(&owner, 1), Some(ExchangePhase::ReleasePending));
}

// The capacity that selects submission or a request: everything the
// release consumes, receipts included (`rule_pubrel_request_receipts_short`
// in `release_requested.rs`). A PUBLISH meets first the guard every PUBLISH
// meets: it waits while a control result is pending.

/// A SUBSCRIBE of `filter` on `CONN`, its own packet identifier `raw`.
pub(super) fn subscribe(raw: u16, order: u64) -> Input {
    use crate::contract::pubsub::{FilterList, SubscriptionFilter, SubscriptionOptions};
    let filters = [SubscriptionFilter {
        filter: super::release_requested::bytes(b"p1/other"),
        qos: Qos::AtLeastOnce,
        options: SubscriptionOptions::DEFAULT,
    }];
    Input::Packet {
        connection: ConnectionGeneration::new(super::release_requested::CONN),
        ingress_order: order,
        packet: InboundPacket::Subscribe {
            denied: 0,
            packet_id: super::release_requested::id(raw),
            filters: FilterList::copy_from(&filters).expect("one"),
        },
    }
}

/// Record 0074, as amended: a PUBLISH of the identifier of a requested
/// release is the protocol error it is at ReleasePending, past the guard
/// every PUBLISH meets first. While an unrelated SUBSCRIBE waits for its
/// result, the PUBLISH waits for that result and is handed back intact,
/// with room to close: the connection stays open and the request is kept.
/// With no control result pending, it closes the connection.
#[test]
fn a_publish_of_a_requested_identifier_waits_behind_a_pending_control_then_closes() {
    let mut owner = super::release_requested::resumed(64);
    owner.set_reply_room(ReplyRoom { free: 0 });
    assert!(applied(&mut owner, pubrel(3, 1)).is_empty());
    owner.set_reply_room(ReplyRoom::UNBOUNDED);
    applied(
        &mut owner,
        Input::ConnectionSettings {
            connection: ConnectionGeneration::new(super::release_requested::CONN),
            receive_maximum: 8,
            maximum_packet_size: 65536,
        },
    );
    let subscribed = applied(&mut owner, subscribe(40, 2));
    assert!(kinds(&subscribed).contains(&"Persist"), "{subscribed:?}");
    let counters = owner.counters;
    let outcome = owner.step_checked(publish(3, 3), WHOLE);
    let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(input, publish(3, 3), "handed back intact");
    assert_eq!(need.resource, Resource::ResultSlots);
    assert_eq!(need.wake, WakeCondition::ResultDelivered);
    assert_eq!(owner.counters, counters, "nothing drawn");
    assert_eq!(owner.outbox().len(), 0, "nothing emitted: no close");
    assert_eq!(phase(&owner, 3), Some(ExchangePhase::ReleaseRequested));
    assert_eq!(owner.releases_requested(), 1);

    let mut owner = super::release_requested::resumed(64);
    owner.set_reply_room(ReplyRoom { free: 0 });
    assert!(applied(&mut owner, pubrel(3, 1)).is_empty());
    owner.set_reply_room(ReplyRoom::UNBOUNDED);
    assert_eq!(
        kinds(&applied(&mut owner, publish(3, 2))),
        ["CloseConnection"]
    );
    assert_eq!(phase(&owner, 3), Some(ExchangePhase::ReleaseRequested));
}

// Late admission results are judged against the terminal history the owner
// retains for the operation they name before anything else: a stale
// identity does not make a contradiction harmless.

/// An admission's answer: its effect, its operation and the facts of its
/// commit.
pub(super) type Admission = (EffectId, OperationId, CommitFacts);

/// The identifier 5 refused once, then reused: the second admission is
/// committed and, at `at`, its PUBREL recorded (ReleaseRequested), its
/// release submitted (ReleasePending), or not yet received (AwaitPubrel).
fn reused(at: ExchangePhase) -> (Owner, Admission, Admission) {
    let mut owner = resumed_with(64, 0);
    let effects = applied(&mut owner, publish(5, 1));
    let first = admission(&effects, 5);
    let refused = applied(
        &mut owner,
        Input::StoreResult {
            effect: first.0,
            operation: first.1,
            reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                RejectReason::CapacityExceeded(Resource::PayloadBytes),
            )),
        },
    );
    assert_eq!(kinds(&refused), ["PUBREC"], "a refusing PUBREC");
    assert_eq!(phase(&owner, 5), None, "the refused exchange ended");
    let effects = applied(&mut owner, publish(5, 2));
    let second = admission(&effects, 5);
    assert_eq!(kinds(&admit(&mut owner, &effects, 5)), ["PUBREC"]);
    match at {
        ExchangePhase::AwaitPubrel => {}
        ExchangePhase::ReleaseRequested => {
            owner.set_reply_room(ReplyRoom { free: 0 });
            assert!(applied(&mut owner, pubrel(5, 3)).is_empty());
            owner.set_reply_room(ReplyRoom::UNBOUNDED);
        }
        ExchangePhase::ReleasePending => {
            assert_eq!(
                kinds(&applied(&mut owner, pubrel(5, 3))),
                ["ReleaseInbound", "ArmDeadline"]
            );
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(phase(&owner, 5), Some(at));
    (owner, first, second)
}

pub(super) fn late(owner: &mut Owner, answer: &Admission, outcome: StoreOutcome) -> StepOutcome {
    owner.step_checked(
        Input::StoreResult {
            effect: answer.0,
            operation: answer.1,
            reply: StoreReply::Outcome(outcome),
        },
        WHOLE,
    )
}

/// The first admission of a reused identifier was refused for good and its
/// history is retained; the second was committed and its release requested.
/// A late refusal of the first, as it ended, is absorbed; a late commit of
/// the first, with its actual effect and facts, contradicts its history and
/// is a fault, stale as its identity is. A repeated commit of the second is
/// absorbed when its facts agree and a fault when they differ. AwaitPubrel
/// and ReleasePending, the neighbouring states, judge the same way.
#[test]
fn a_late_admission_result_is_judged_against_the_history_it_names() {
    let contradiction =
        |operation| StepOutcome::Fatal(CoreFault::ContradictoryOutcome { operation });
    for at in [
        ExchangePhase::ReleaseRequested,
        ExchangePhase::AwaitPubrel,
        ExchangePhase::ReleasePending,
    ] {
        let (mut owner, first, second) = reused(at);
        let refused =
            StoreOutcome::RejectedCertain(RejectReason::CapacityExceeded(Resource::PayloadBytes));
        let outcome = late(&mut owner, &first, refused);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{at:?}: {outcome:?}"
        );
        assert!(
            super::release_requested::taken(&mut owner).is_empty(),
            "{at:?}"
        );
        let outcome = late(&mut owner, &second, StoreOutcome::Committed(second.2));
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{at:?}: {outcome:?}"
        );
        assert!(
            super::release_requested::taken(&mut owner).is_empty(),
            "{at:?}"
        );
        assert_eq!(phase(&owner, 5), Some(at));

        let (mut owner, first, _) = reused(at);
        let outcome = late(&mut owner, &first, StoreOutcome::Committed(first.2));
        assert_eq!(
            outcome,
            contradiction(first.1),
            "{at:?}: the first's commit"
        );

        let (mut owner, _, second) = reused(at);
        let CommitFacts::PublicationAdmitted { exchange, .. } = second.2 else {
            panic!("an admission")
        };
        let other = CommitFacts::PublicationAdmitted {
            publication: PublicationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(2),
                LogicalOwnerId::new(0),
                PublicationSeq::new(999),
            ),
            exchange,
        };
        let outcome = late(&mut owner, &second, StoreOutcome::Committed(other));
        assert_eq!(outcome, contradiction(second.1), "{at:?}: other facts");
    }
}

// Record 0074 with receipt collection never asked for (the S0 profile):
// `MaintainReceipts` there only asks for the release wake once the first
// operation is drawn. Asked again while the continuation is outstanding it
// is coalesced (`release_continuation.outstanding.asked.coalesced`); asked
// with nothing selected it does nothing
// (`release_continuation.idle.asked.nothing`).

/// The S0 owner after PUBLISH(1), its admission committed, PUBREL(1)
/// stepped with the box full (a requested release), and the wake asked
/// for: the continuation it drew.
fn s0_requested() -> (Owner, ContinuationId) {
    let mut owner = super::release_requested::recovered_with(6, 0);
    let admission = applied(&mut owner, publish(1, 1));
    assert_eq!(kinds(&admit(&mut owner, &admission, 1)), ["PUBREC"]);
    let free = owner.outbox().free_slots();
    for order in 0..free {
        let outcome =
            owner.step_checked(super::release_requested::pingreq(2 + order as u64), WHOLE);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
    }
    let outcome = owner.step_checked(pubrel(1, 2 + free as u64), WHOLE);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::ReleaseRequested));
    super::release_requested::taken(&mut owner);
    assert!(owner.release_wake_owed());
    let continuation = asked_wake(&mut owner);
    (owner, continuation)
}

#[test]
fn without_receipts_a_wake_asked_while_its_continuation_is_outstanding_is_coalesced() {
    let (mut owner, continuation) = s0_requested();
    let counters = owner.counters;
    assert!(applied(&mut owner, Input::MaintainReceipts).is_empty());
    assert_eq!(owner.counters, counters, "nothing drawn");
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::ReleaseRequested));
    assert!(!owner.release_wake_owed(), "still outstanding");
    let submitted = applied(&mut owner, step_wake(continuation));
    assert_eq!(releases(&submitted), [1]);
}

#[test]
fn without_receipts_a_wake_asked_with_nothing_selected_does_nothing() {
    let (mut owner, continuation) = s0_requested();
    let submitted = applied(&mut owner, step_wake(continuation));
    assert_eq!(releases(&submitted), [1]);
    assert!(!owner.release_wake_owed());
    let counters = owner.counters;
    assert!(applied(&mut owner, Input::MaintainReceipts).is_empty());
    assert_eq!(owner.counters, counters, "nothing drawn");
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::ReleasePending));
}
