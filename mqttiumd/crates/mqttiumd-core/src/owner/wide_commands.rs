//! The command of a message to more receivers than the listed kinds hold.

use super::*;
use crate::contract::command::StartupNonce;
use crate::contract::effects::{EffectSink, OwnerAuthority, SubmitResult};
use crate::contract::ids::LogicalTime;
use crate::contract::message_expiry::{ExpiredDelivery, MessageExpiry, MessageTime};
use crate::contract::outcome::{EpochOpened, EpochOpening, OpeningOutcome, OpeningReply};
use crate::contract::properties::PublishProperties;
use crate::contract::pubsub::SubscriptionOptions;
use crate::contract::session::SessionExpiry;
use crate::contract::wide::{MIN_WIDE_TARGETS, Wide, WideTarget};
use crate::contract::will::{WillIntent, WillSpec, WillState};
use alloc::collections::BTreeSet;
use alloc::sync::Arc;
use alloc::vec::Vec;

const CONN: u64 = 10_000;
const UNBOUNDED: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(u64::MAX),
};
const INCARNATION: StoreIncarnation = StoreIncarnation::new(1);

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

fn bound(count: u32) -> NonZeroU32 {
    NonZeroU32::new(count).expect("at least one")
}

fn bytes(content: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(content, 64).expect("short")
}

fn applied(owner: &mut Owner, input: Input) -> Vec<(EffectId, Effect)> {
    let outcome = owner.step_checked(input, UNBOUNDED);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    let mut sink = Taking(Vec::new());
    let _ = owner.dispatch(&mut sink);
    sink.0.into_iter().map(OwnedEffect::into_parts).collect()
}

fn connect(owner: &mut Owner, session: u64) {
    let connection = ConnectionGeneration::new(CONN + session);
    applied(
        owner,
        Input::Packet {
            connection,
            ingress_order: 0,
            packet: InboundPacket::ConnectResume {
                client_id: bytes(&session.to_be_bytes()),
            },
        },
    );
    applied(
        owner,
        Input::ConnectionSettings {
            connection,
            receive_maximum: 8,
            maximum_packet_size: 65_536,
        },
    );
}

/// An owner whose sessions 2 to `receivers + 1` subscribe to `a` at QoS 2, the
/// even ones with Retain As Published, and session 2 to `b` too. Session 1,
/// which publishes, is connected.
fn world(receivers: usize) -> Owner {
    let epoch = RunEpoch::new(2);
    let mut opening = EpochOpening::new(INCARNATION, StartupNonce::new([8; 16]));
    let command = opening.submit(RunEpoch::new(1)).expect("first");
    let outcome = OpeningOutcome::Committed(EpochOpened {
        incarnation: INCARNATION,
        epoch,
    });
    assert!(opening.observe(OpeningReply { command, outcome }).is_ok());
    let grant = opening.hand_over().expect("committed");
    let mut authority = OwnerAuthority::from_grant(grant, bound(1)).expect("small");
    let outbox = authority
        .create_outbox(
            LogicalOwnerId::new(4),
            NonZeroUsize::new(64).unwrap(),
            bound(16),
        )
        .expect("first box");
    let most = receivers as u32 + 1;
    let config = OwnerConfig {
        max_sessions: bound(most),
        max_routes: bound(most + 1),
        max_exchanges: bound(4 * most),
        max_deliveries: bound(4 * most),
        session_qos2_exchanges: bound(16),
        account: AccountId::new(1),
        payload_bytes: PayloadBytes::new(1 << 24),
        outgoing_bytes: 1 << 26,
        resolution_delay: LogicalDuration::new(10),
        retained_operations: bound(16),
        remembered_connections: bound(8),
        filter_key: FilterKey::new([7; 16]),
    };
    let mut owner = Owner::new(config, outbox).expect("large enough");
    owner.enable_session_lifecycle();
    owner.enable_inline_claims();
    let mut facts = alloc::vec![
        RecoveredFact::Epoch {
            incarnation: INCARNATION,
            epoch,
        },
        RecoveredFact::Limits {
            max_targets_per_admission: 4_096,
            max_topic_bytes: 64,
            max_payload_bytes: PayloadBytes::new(1_024),
        },
        RecoveredFact::RouteTable {
            revision: Revision::new(1),
        },
    ];
    let routes = (2..=u64::from(most)).map(|session| (b"a", session));
    facts.extend(routes.chain([(b"b", 2)]).map(|(topic, session)| {
        RecoveredFact::Route {
            topic: bytes(topic),
            target: SessionId::new(session),
            target_revision: Revision::new(1),
            max_qos: Qos::ExactlyOnce,
            options: SubscriptionOptions::from_bits(if session % 2 == 0 { 8 } else { 0 })
                .expect("Retain As Published alone"),
        }
    }));
    facts.extend((1..=u64::from(most)).map(|session| RecoveredFact::Session {
        session: SessionId::new(session),
        client_id: bytes(&session.to_be_bytes()),
        revision: Revision::new(1),
        expiry: SessionExpiry::Never,
        opened_by: None,
        detached: None,
        owner: None,
    }));
    let page = Input::Recovery {
        facts: BoundedVec::from_slice(&facts, facts.len()).expect("fits"),
        last: true,
    };
    assert!(applied(&mut owner, page).is_empty());
    connect(&mut owner, 1);
    owner
}

fn publish(
    order: u64,
    qos: Qos,
    retain: bool,
    properties: Option<Arc<PublishProperties>>,
) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(CONN + 1),
        ingress_order: order,
        packet: InboundPacket::Publish {
            topic: bytes(b"a"),
            qos,
            retain,
            dup: false,
            packet_id: (qos != Qos::AtMostOnce)
                .then(|| InboundPacketId::new(order as u16).unwrap()),
            expiry: None,
            properties,
            payload: bytes(b"p"),
        },
    }
}

fn command(effects: &[(EffectId, Effect)]) -> (EffectId, &Command) {
    let mut commands = effects.iter().filter_map(|(id, effect)| match effect {
        Effect::Persist { command } => Some((*id, command)),
        _ => None,
    });
    let only = commands.next().expect("a command");
    assert!(commands.next().is_none(), "one command");
    only
}

/// The receivers of a wide command are the sessions from `first`, in order.
fn names(targets: impl Iterator<Item = WideTarget>, first: u64, qos: Qos, retain: bool) -> usize {
    let mut count = 0;
    for (target, session) in targets.zip(first..) {
        assert_eq!(
            target,
            WideTarget {
                session: SessionId::new(session),
                session_revision: Revision::new(1),
                effective_qos: qos,
                retain: retain && session % 2 == 0,
            }
        );
        count += 1;
    }
    count
}

fn some_properties() -> Arc<PublishProperties> {
    Arc::new(PublishProperties {
        content_type: Some(bytes(b"text")),
        ..PublishProperties::default()
    })
}

/// One more receiver than the listed kinds hold, and the command is wide, with
/// no copy claimed; each receiver reads its own once it is committed.
#[test]
fn a_message_to_1025_receivers_is_one_wide_command() {
    for (receivers, is_wide) in [(MIN_WIDE_TARGETS - 1, false), (MIN_WIDE_TARGETS, true)] {
        for qos in [Qos::AtLeastOnce, Qos::ExactlyOnce] {
            for (retain, properties) in [(false, None), (true, Some(some_properties()))] {
                let mut owner = world(receivers);
                connect(&mut owner, 2);
                let effects = applied(&mut owner, publish(1, qos, retain, properties.clone()));
                let (effect, command) = command(&effects);
                let recipe = command.recipe.get();
                assert_eq!(recipe.is_wide(), is_wide, "{receivers} at {qos:?}");
                assert_eq!(recipe.properties().cloned(), properties);
                assert_eq!(command.payload.as_ref().map(SharedBytes::len), Some(1));
                let Some(wide) = recipe.wide() else { continue };
                let Wide::Admit(admission) = wide else {
                    panic!("a publication at QoS 1 or 2: {wide:?}")
                };
                assert_eq!((admission.qos, admission.retain), (qos, retain));
                let targets = &wide.message().targets;
                assert_eq!(names(targets.iter(), 2, qos, retain), receivers);
                let facts = CommitFacts::PublicationAdmitted {
                    publication: admission.publication,
                    exchange: admission.source.exchange,
                };
                let answers = applied(
                    &mut owner,
                    Input::StoreResult {
                        effect,
                        operation: admission.operation,
                        reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
                    },
                );
                let answered = answers.iter().any(|(_, effect)| {
                    matches!(
                        effect,
                        Effect::EmitFrame {
                            frame: OutboundFrame::Puback { .. } | OutboundFrame::Pubrec { .. },
                            ..
                        }
                    )
                });
                assert!(answered, "{answers:?}");
                assert_eq!(owner.last_inline_ready_extra().len() + 1, receivers);
            }
        }
    }
}

/// The connected receivers of a retained message at QoS 0 get it by their
/// lanes, and do not count.
#[test]
fn a_retained_qos0_message_is_wide_by_its_absent_receivers_only() {
    let mut owner = world(MIN_WIDE_TARGETS + 1);
    let first = |owner: &mut Owner, order| {
        owner.set_wide_place(WidePlace::Anyone);
        let effects = applied(owner, publish(order, Qos::AtMostOnce, true, None));
        let (effect, command) = command(&effects);
        let (wide, publication) = match command.recipe.get().wide() {
            Some(wide) => {
                assert!(matches!(wide, Wide::RetainedQos0(_)));
                let targets = &wide.message().targets;
                let count = names(targets.iter(), order + 1, Qos::AtMostOnce, true);
                (Some(count), wide.publication())
            }
            None => {
                let listed = command
                    .recipe
                    .get()
                    .retained_qos0()
                    .expect("the listed form");
                assert_eq!(listed.targets.len(), MIN_WIDE_TARGETS - 1);
                (None, listed.publication)
            }
        };
        let operation = command.recipe.get().operation();
        let facts = CommitFacts::RetainedQos0Stored { publication };
        applied(
            owner,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
            },
        );
        wide
    };
    assert_eq!(first(&mut owner, 1), Some(MIN_WIDE_TARGETS + 1));
    connect(&mut owner, 2);
    assert_eq!(first(&mut owner, 2), Some(MIN_WIDE_TARGETS));
    connect(&mut owner, 3);
    assert_eq!(first(&mut owner, 3), None);
}

#[test]
fn a_will_to_1025_receivers_is_a_wide_will() {
    for (receivers, is_wide) in [(MIN_WIDE_TARGETS - 1, false), (MIN_WIDE_TARGETS, true)] {
        for retain in [false, true] {
            let mut owner = world(receivers);
            let intent = WillIntent {
                id: OperationId::new(
                    INCARNATION,
                    RunEpoch::new(1),
                    LogicalOwnerId::new(4),
                    OperationSeq::new(9),
                ),
                session: SessionId::new(99_999),
                client_id: bytes(b"gone"),
                owner: None,
                spec: WillSpec {
                    retain,
                    qos: Qos::AtLeastOnce,
                    topic: bytes(b"a"),
                    payload: bytes(b"p"),
                },
                state: WillState::Pending,
            };
            let read = applied(&mut owner, Input::DiscoverWills);
            let page = Input::WillPage {
                effect: read[0].0,
                items: BoundedVec::from_slice(core::slice::from_ref(&intent), 1).unwrap(),
                next: None,
            };
            let outcome = owner.step_checked(page, UNBOUNDED);
            assert!(
                matches!(outcome, StepOutcome::Applied { .. }),
                "{outcome:?}"
            );
            // It goes by the lane of the Wills, before the session commands.
            let mut sink = Taking(Vec::new());
            owner.outbox.dispatch_will_controls(&mut sink, None);
            let effects: Vec<_> = sink.0.into_iter().map(OwnedEffect::into_parts).collect();
            let (_, command) = command(&effects);
            let recipe = command.recipe.get();
            assert!(recipe.is_will());
            assert_eq!(recipe.is_wide(), is_wide, "{receivers}");
            if let Some(wide) = recipe.wide() {
                let Wide::Will(will) = wide else {
                    panic!("a Will: {wide:?}")
                };
                assert_eq!((will.will, will.retain), (intent.id, retain));
                let targets = &wide.message().targets;
                assert_eq!(
                    names(targets.iter(), 2, Qos::AtLeastOnce, retain),
                    receivers
                );
            }
        }
    }
}

/// The answer to a wide publication at QoS 1 or 2.
fn reply(effects: &[(EffectId, Effect)], unknown: bool) -> Input {
    let (effect, command) = command(effects);
    let Some(Wide::Admit(admission)) = command.recipe.get().wide() else {
        panic!("a wide publication: {command:?}")
    };
    let facts = CommitFacts::PublicationAdmitted {
        publication: admission.publication,
        exchange: admission.source.exchange,
    };
    Input::StoreResult {
        effect,
        operation: admission.operation,
        reply: StoreReply::Outcome(if unknown {
            StoreOutcome::PendingOrUnknown
        } else {
            StoreOutcome::Committed(facts)
        }),
    }
}

/// One wide command is in flight at a time, whatever the kind of its message.
#[test]
fn the_second_wide_command_waits_for_the_answer() {
    let mut owner = world(MIN_WIDE_TARGETS);
    let waits = |owner: &mut Owner, qos, retain| {
        assert!(owner.wide_commands_full());
        let outcome = owner.step_checked(publish(9, qos, retain, None), UNBOUNDED);
        let StepOutcome::NeedCapacity { need, .. } = outcome else {
            panic!("{outcome:?}")
        };
        assert_eq!(need.resource, Resource::References);
        assert_eq!(need.wake, WakeCondition::WidePlaceFree);
    };
    let first = applied(&mut owner, publish(1, Qos::AtLeastOnce, false, None));
    waits(&mut owner, Qos::AtLeastOnce, false);
    waits(&mut owner, Qos::ExactlyOnce, false);
    waits(&mut owner, Qos::AtMostOnce, true);
    applied(&mut owner, reply(&first, false));
    assert!(!owner.wide_commands_full());
    assert_eq!(owner.wide_commands(), 1);

    owner.set_wide_place(WidePlace::Anyone);
    let second = applied(&mut owner, publish(2, Qos::AtMostOnce, true, None));
    waits(&mut owner, Qos::AtLeastOnce, false);
    waits(&mut owner, Qos::AtMostOnce, true);
    let (effect, command) = command(&second);
    let recipe = command.recipe.get();
    let publication = recipe.wide().expect("absent receivers").publication();
    let facts = CommitFacts::RetainedQos0Stored { publication };
    let answer = Input::StoreResult {
        effect,
        operation: recipe.operation(),
        reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
    };
    applied(&mut owner, answer);
    assert!(!owner.wide_commands_full());
    assert_eq!(owner.wide_commands(), 2);

    owner.set_wide_place(WidePlace::Anyone);
    applied(&mut owner, publish(3, Qos::ExactlyOnce, false, None));
    waits(&mut owner, Qos::AtMostOnce, true);
}

/// With none in flight, a wide command still waits for its turn; an ordinary
/// one never does.
#[test]
fn a_wide_command_goes_in_its_turn() {
    let mut owner = world(MIN_WIDE_TARGETS);
    let other = ConnectionGeneration::new(CONN + 2);
    for place in [WidePlace::Nobody, WidePlace::Only(other)] {
        owner.set_wide_place(place);
        for (qos, retain) in [(Qos::AtLeastOnce, false), (Qos::AtMostOnce, true)] {
            let outcome = owner.step_checked(publish(9, qos, retain, None), UNBOUNDED);
            let StepOutcome::NeedCapacity { need, .. } = outcome else {
                panic!("{outcome:?}")
            };
            assert_eq!(need.wake, WakeCondition::WidePlaceFree);
        }
    }
    // Those that had the place used it: the next one waits until it is given
    // again.
    for (place, qos, retain) in [
        (
            WidePlace::Only(ConnectionGeneration::new(CONN + 1)),
            Qos::AtLeastOnce,
            false,
        ),
        (WidePlace::Anyone, Qos::AtMostOnce, true),
    ] {
        let mut owner = world(MIN_WIDE_TARGETS);
        owner.set_wide_place(place);
        applied(&mut owner, publish(9, qos, retain, None));
        assert_eq!(owner.wide_place, WidePlace::Nobody);
    }

    let mut owner = world(MIN_WIDE_TARGETS - 1);
    owner.set_wide_place(WidePlace::Nobody);
    applied(&mut owner, publish(9, Qos::AtLeastOnce, false, None));
}

/// While the outcome of a wide command is not known, it may be stored: its
/// receivers stay counted, and no later message passes it.
#[test]
fn an_unknown_wide_keeps_its_reservations() {
    let mut owner = world(MIN_WIDE_TARGETS);
    owner.set_queue_limit(4);
    let sessions = || (2..).map(SessionId::new).take(MIN_WIDE_TARGETS);
    let reserved = |owner: &Owner| {
        sessions().all(|session| {
            owner.queued_count(session) == Some(1) && !owner.session_claimable(session)
        })
    };
    let effects = applied(&mut owner, publish(1, Qos::AtLeastOnce, false, None));
    let token = effects.iter().find_map(|(_, effect)| match effect {
        Effect::ArmDeadline { token, .. } => Some(*token),
        _ => None,
    });
    assert!(reserved(&owner));
    applied(&mut owner, reply(&effects, true));
    assert!(reserved(&owner));
    assert_eq!(owner.wide_admissions, 1);

    let due = Input::Deadline {
        token: token.expect("a deadline for the answer"),
        now: LogicalTime::new(100),
    };
    let asked = applied(&mut owner, due);
    let resolution = asked
        .iter()
        .find_map(|(id, effect)| matches!(effect, Effect::ResolveAndFence { .. }).then_some(*id));
    assert!(reserved(&owner));
    let Input::StoreResult {
        operation, reply, ..
    } = reply(&effects, false)
    else {
        unreachable!("an answer")
    };
    let known = Input::StoreResult {
        effect: resolution.expect("the outcome is asked for"),
        operation,
        reply,
    };
    applied(&mut owner, known);
    assert_eq!(owner.wide_admissions, 0);
    assert!(sessions().all(|session| owner.session_claimable(session)));
    assert!(sessions().all(|session| owner.queued_count(session) == Some(1)));
}

/// The leases of the shards: a claim is given to the sessions that have one.
struct Leases(BTreeSet<SessionId>);

impl InlineClaimOracle for Leases {
    fn try_reserve(
        &mut self,
        session: SessionId,
        _: Qos,
        _: u64,
    ) -> Option<(ConnectionGeneration, OutboundPacketId)> {
        let connection = ConnectionGeneration::new(CONN + session.get());
        let packet_id = OutboundPacketId::new(1)?;
        self.0.contains(&session).then_some((connection, packet_id))
    }

    fn mark_ineligible(&mut self, session: SessionId) {
        self.0.remove(&session);
    }

    fn rollback(&mut self, _: SessionId, _: OutboundPacketId) {}

    fn hold_qos0(&mut self, _: SessionId, _: bool, _: bool) {}
}

/// With delivery shards, the next message of a receiver would go by its lease
/// before its copy of the wide one, which its shard has not read. The command
/// takes the lease back; the shard may give it again before the commit, with
/// nothing to read: no claim is given while the command is in flight, and its
/// answer takes the lease back once more, until the shard has read the store.
#[test]
fn no_lease_survives_a_wide_commit() {
    let mut owner = world(MIN_WIDE_TARGETS);
    owner.enable_delegated_deliveries();
    connect(&mut owner, 2);
    let receiver = SessionId::new(2);
    let mut leases = Leases(BTreeSet::from([receiver]));
    let mut stepped = |leases: &mut Leases, input| {
        let outcome = owner.step_with_oracle(input, UNBOUNDED, leases);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
        let mut sink = Taking(Vec::new());
        let _ = owner.dispatch(&mut sink);
        let effects: Vec<_> = sink.0.into_iter().map(OwnedEffect::into_parts).collect();
        (effects, owner.session_claimable(receiver))
    };
    let (wide, claimable) = stepped(&mut leases, publish(1, Qos::AtLeastOnce, false, None));
    assert!(!claimable, "a claim while the command is in flight");
    assert!(leases.0.is_empty());
    leases.0.insert(receiver);
    let (_, claimable) = stepped(&mut leases, reply(&wide, false));
    assert!(claimable, "nothing is in flight any more");

    // The first is stored behind the copy; the second, published once the
    // shard has given the lease again, is claimed.
    for (order, again) in [(2, false), (3, true)] {
        if again {
            leases.0.insert(receiver);
        }
        let mut input = publish(order, Qos::AtLeastOnce, false, None);
        if let Input::Packet {
            packet: InboundPacket::Publish { topic, .. },
            ..
        } = &mut input
        {
            *topic = bytes(b"b");
        }
        let (effects, _) = stepped(&mut leases, input);
        let (effect, command) = command(&effects);
        let recipe = command.recipe.get();
        let claimed = matches!(recipe, Recipe::ClaimedPublication(_));
        assert_eq!(claimed, again, "{recipe:?}");
        let admission = recipe.admission().expect("a publication");
        let facts = CommitFacts::PublicationAdmitted {
            publication: admission.publication,
            exchange: admission.source.exchange,
        };
        let answer = Input::StoreResult {
            effect,
            operation: admission.operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
        };
        stepped(&mut leases, answer);
    }
}

/// The sweep removes the expired copies of a wide message a page at a time,
/// and the removal of some may be known before the answer to the command that
/// stored them. Each gives one place back to its receiver, whichever is first.
#[test]
fn an_expired_wide_copy_is_released_once() {
    for answered_first in [true, false] {
        let mut owner = world(MIN_WIDE_TARGETS);
        owner.set_queue_limit(4);
        let kept = applied(&mut owner, publish(1, Qos::AtLeastOnce, false, None));
        applied(&mut owner, reply(&kept, false));
        owner.set_wide_place(WidePlace::Anyone);
        let mut input = publish(2, Qos::ExactlyOnce, false, None);
        if let Input::Packet {
            packet: InboundPacket::Publish { expiry, .. },
            ..
        } = &mut input
        {
            *expiry = Some(MessageExpiry {
                observed: MessageTime { logical: 0 },
                interval: 60,
            });
        }
        let expiring = applied(&mut owner, input);
        let publication = {
            let (_, command) = command(&expiring);
            command.recipe.get().wide().expect("wide").publication()
        };
        let removed: Vec<_> = (2..)
            .zip(0..MIN_WIDE_TARGETS as u32)
            .map(|(session, index)| ExpiredDelivery {
                delivery: DeliveryId { publication, index },
                target: SessionId::new(session),
                payload_len: 1,
                qos: Qos::ExactlyOnce,
            })
            .collect();
        let counts = |owner: &Owner, count| {
            (2..)
                .take(MIN_WIDE_TARGETS)
                .filter(|session| owner.queued_count(SessionId::new(*session)) == Some(count))
                .count()
        };
        assert_eq!(counts(&owner, 2), MIN_WIDE_TARGETS);

        let (first, second) = removed.split_at(MIN_WIDE_TARGETS / 2);
        let sweep = |owner: &mut Owner, page: &[ExpiredDelivery]| {
            let deliveries = BoundedVec::from_slice(page, page.len()).expect("fits");
            applied(owner, Input::MessagesExpired { deliveries });
        };
        if answered_first {
            applied(&mut owner, reply(&expiring, false));
        }
        sweep(&mut owner, first);
        assert_eq!(counts(&owner, 1), first.len());
        assert_eq!(counts(&owner, 2), second.len());
        if !answered_first {
            applied(&mut owner, reply(&expiring, false));
        }
        assert_eq!(counts(&owner, 1), first.len());
        sweep(&mut owner, second);
        assert_eq!(counts(&owner, 1), MIN_WIDE_TARGETS);
    }
}
