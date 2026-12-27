//! What session commands wait for (record 0069). An end waits for the store's
//! first answer to the messages that name its session. It is held in the box
//! meanwhile, and holds nothing there. A command that changes no route waits
//! for no other client, and no other client waits for it.

use super::*;
use crate::contract::session::{
    SessionCancellations, SessionChange, SessionEndReason, SessionExpiry,
};

/// The client that subscribes to the topic of the messages.
const SUBSCRIBER: u64 = 2;
/// One that subscribes to nothing, as the producer.
const OTHER: u64 = 3;

fn world() -> World {
    world_with(&[])
}

/// `world`, with the subscriptions of more sessions to that topic.
fn world_with(subscribers: &[u64]) -> World {
    let config = OwnerConfig {
        max_sessions: bound(4),
        max_routes: bound(4),
        ..config()
    };
    let mut world = World::with(config, EPOCH, CAPACITY);
    let mut facts = vec![
        epoch_fact(EPOCH),
        LIMITS,
        RecoveredFact::RouteTable {
            revision: Revision::new(3),
        },
        route_fact(b"p1/example", SUBSCRIBER),
    ];
    facts.extend((subscribers.iter()).map(|session| route_fact(b"p1/example", *session)));
    facts.extend([
        session_fact(PRODUCER, b"p1-producer"),
        session_fact(SUBSCRIBER, b"p1-b"),
        session_fact(OTHER, b"p1-c"),
    ]);
    world.applied(page(&facts, true));
    world.applied(connect(CONN, b"p1-producer"));
    world.applied(product_settings(CONN, 8));
    world.owner.lifecycle_enabled = true;
    world.drain();
    world
}

/// A step with room for the work of a subscription.
fn step(world: &mut World, input: Input) -> StepOutcome {
    let grant = TurnGrant {
        work_limit: WorkUnits::new(1 << 16),
    };
    world.owner.step_checked(input, grant)
}

fn applied(world: &mut World, input: Input) {
    let outcome = step(world, input);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
}

/// A message goes to the store.
fn submit(world: &mut World, message: Input) -> Flight {
    applied(world, message);
    world.submitted()
}

fn end(session: u64, generation: u64, opened_by: Option<OperationId>) -> Input {
    Input::EndSession {
        connection: ConnectionKey {
            session: SessionId::new(session),
            generation: ConnectionGeneration::new(generation),
        },
        opened_by,
        reason: SessionEndReason::Disconnect,
    }
}

/// What `effects` ask of the store, in order.
fn commands(effects: &[(EffectId, Effect)]) -> Vec<&'static str> {
    (effects.iter())
        .filter_map(|(_, effect)| match effect {
            Effect::Persist { command } => Some(match command.recipe.get() {
                Recipe::SessionLifecycle(_) => "session",
                Recipe::ReleaseInbound(_) => "release",
                Recipe::UpdateSubscriptions(_) => "subscribe",
                _ => "message",
            }),
            Effect::ResolveAndFence { .. } => Some("question"),
            _ => None,
        })
        .collect()
}

fn sent(world: &mut World, input: Input) -> Vec<&'static str> {
    applied(world, input);
    commands(&world.drain())
}

/// The end of a session with subscriptions waits for a message on its way to
/// the store, and the PUBREL of another client does not wait for that end.
#[test]
fn an_end_that_waits_holds_nothing_else() {
    let mut world = world();
    let first = submit(&mut world, publish(7));
    applied(&mut world, committed(&first));
    world.drain();
    let second = submit(&mut world, publish(8));
    assert!(sent(&mut world, end(SUBSCRIBER, 9, None)).is_empty());
    assert_eq!(sent(&mut world, pubrel(7)), ["release"]);
    assert_eq!(sent(&mut world, committed(&second)), ["session"]);
}

/// Its deadline stays with it: it runs from when the store gets the command.
#[test]
fn the_deadline_of_an_end_that_waits_does_not_run() {
    let mut world = world();
    let message = submit(&mut world, publish(7));
    applied(&mut world, end(SUBSCRIBER, 9, None));
    assert!(world.drain().is_empty());
    applied(&mut world, committed(&message));
    let effects = world.drain();
    let of_the_end = (effects.iter())
        .filter(|(_, effect)| matches!(effect, Effect::Persist { .. } | Effect::ArmDeadline { .. }))
        .count();
    assert_eq!(of_the_end, 2, "{effects:?}");
}

/// A session without subscriptions receives nothing: its end does not wait
/// for the messages of others.
#[test]
fn an_end_without_subscriptions_waits_for_no_other_client() {
    let mut world = world();
    submit(&mut world, publish(7));
    assert_eq!(sent(&mut world, end(OTHER, 9, None)), ["session"]);
}

/// An end waits for the messages that its client sent before it, whatever its
/// subscriptions. A deadline that passes is no answer. "Unknown" is one: the
/// command is no longer on its way.
#[test]
fn an_end_waits_for_the_first_answer_to_the_messages_of_its_client() {
    for (qos, retain) in [
        (Qos::AtMostOnce, true),
        (Qos::AtLeastOnce, false),
        (Qos::ExactlyOnce, false),
    ] {
        let mut world = world();
        let mut message = publish_with(CONN, 7, qos, b"payload");
        if let Input::Packet {
            ingress_order,
            packet:
                InboundPacket::Publish {
                    packet_id,
                    retain: kept,
                    ..
                },
            ..
        } = &mut message
        {
            *ingress_order = 1;
            *kept = retain;
            *packet_id = packet_id.filter(|_| qos != Qos::AtMostOnce);
        }
        applied(&mut world, message);
        let effects = world.drain();
        let [
            (effect, Effect::Persist { command }),
            (_, Effect::ArmDeadline { token, .. }),
        ] = &effects[..]
        else {
            panic!("{effects:?}")
        };
        assert!(sent(&mut world, end(PRODUCER, CONN, None)).is_empty());
        assert_eq!(sent(&mut world, deadline(*token)), ["question"]);
        let unknown = Input::StoreResult {
            effect: *effect,
            operation: command.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
        };
        assert_eq!(sent(&mut world, unknown), ["session"], "{qos:?}");
    }
}

/// The subscriptions of a session that a client comes back to are those it
/// had: its end waits for the messages that name it.
#[test]
fn a_session_that_is_resumed_keeps_its_subscriptions_for_its_end() {
    let mut world = world();
    applied(
        &mut world,
        Input::OpenSession {
            connection: ConnectionGeneration::new(9),
            client_id: bytes(b"p1-b"),
            clean_start: false,
            expiry: SessionExpiry::OnDisconnect,
        },
    );
    let effects = world.drain();
    let Some((effect, Effect::Persist { command })) = effects.first() else {
        panic!("{effects:?}")
    };
    let opened_by = command.recipe.operation();
    applied(
        &mut world,
        Input::StoreResult {
            effect: *effect,
            operation: opened_by,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                SessionChange::Opened {
                    session: SessionId::new(SUBSCRIBER),
                    revision: Revision::new(SUBSCRIBER + 10),
                    session_present: true,
                    expiry: SessionExpiry::OnDisconnect,
                    retired: None,
                    route_revision: Revision::new(3),
                    cancelled: SessionCancellations::default(),
                },
            ))),
        },
    );
    world.drain();
    let message = submit(&mut world, publish(7));
    assert!(sent(&mut world, end(SUBSCRIBER, 9, Some(opened_by))).is_empty());
    assert_eq!(sent(&mut world, committed(&message)), ["session"]);
}

/// The one command that `effects` give the store.
fn command(effects: &[(EffectId, Effect)]) -> (EffectId, OperationId) {
    let mut commands = effects.iter().filter_map(|(id, effect)| match effect {
        Effect::Persist { command } => Some((*id, command.recipe.operation())),
        _ => None,
    });
    let command = commands.next().expect("a command");
    assert!(commands.next().is_none(), "{effects:?}");
    command
}

fn asked(world: &mut World, input: Input) -> (EffectId, OperationId) {
    applied(world, input);
    command(&world.drain())
}

fn answer((effect, operation): (EffectId, OperationId), outcome: StoreOutcome) -> Input {
    Input::StoreResult {
        effect,
        operation,
        reply: StoreReply::Outcome(outcome),
    }
}

fn waits(world: &mut World, input: Input) {
    let outcome = step(world, input);
    assert!(
        matches!(&outcome, StepOutcome::NeedCapacity { need, .. } if need.resource != Resource::Work),
        "{outcome:?}"
    );
}

fn open(connection: u64, client: &[u8], expiry: SessionExpiry) -> Input {
    Input::OpenSession {
        connection: ConnectionGeneration::new(connection),
        client_id: bytes(client),
        clean_start: false,
        expiry,
    }
}

fn opened(session: u64, session_present: bool, expiry: SessionExpiry) -> StoreOutcome {
    StoreOutcome::Committed(CommitFacts::SessionLifecycle(SessionChange::Opened {
        session: SessionId::new(session),
        revision: Revision::new(if session_present { session + 10 } else { 1 }),
        session_present,
        expiry,
        retired: None,
        route_revision: Revision::new(3),
        cancelled: SessionCancellations::default(),
    }))
}

/// The client comes back to nothing of what it had.
fn start_anew(connection: u64, client: &[u8]) -> Input {
    Input::OpenSession {
        connection: ConnectionGeneration::new(connection),
        client_id: bytes(client),
        clean_start: true,
        expiry: SessionExpiry::Never,
    }
}

/// `session` replaces `retired`, which had `routes`.
fn replaced(session: u64, retired: u64, routes: u32, revision: u64) -> StoreOutcome {
    StoreOutcome::Committed(CommitFacts::SessionLifecycle(SessionChange::Opened {
        session: SessionId::new(session),
        revision: Revision::new(1),
        session_present: false,
        expiry: SessionExpiry::Never,
        retired: Some(SessionId::new(retired)),
        route_revision: Revision::new(revision),
        cancelled: SessionCancellations {
            routes,
            ..SessionCancellations::default()
        },
    }))
}

/// The end of `session` erased `routes`, and the routes are at `revision`.
fn closed(session: u64, routes: u32, revision: u64) -> StoreOutcome {
    StoreOutcome::Committed(CommitFacts::SessionLifecycle(SessionChange::Closed {
        session: SessionId::new(session),
        route_revision: Revision::new(revision),
        cancelled: SessionCancellations {
            routes,
            ..SessionCancellations::default()
        },
    }))
}

/// The producer subscribes.
fn subscribe(raw: u16) -> Input {
    let filter = crate::contract::pubsub::SubscriptionFilter {
        filter: bytes(b"p1/other"),
        qos: Qos::AtLeastOnce,
        options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
    };
    Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: 0,
        packet: InboundPacket::Subscribe {
            denied: 0,
            packet_id: packet_id(raw),
            filters: crate::contract::pubsub::FilterList::copy_from(&[filter]).expect("one"),
        },
    }
}

fn subscribed(revision: u64) -> StoreOutcome {
    StoreOutcome::Committed(CommitFacts::SubscriptionsChanged {
        session: SessionId::new(PRODUCER),
        route_revision: Revision::new(revision),
        replayed: 0,
        replayed_qos0: 0,
        replay_order: mqttiumd_contract::outcome::ReplayOrder::None,
    })
}

/// Messages and subscription changes start while a client connects and one
/// without subscriptions leaves.
#[test]
fn a_command_that_changes_no_route_holds_no_other_client() {
    for packet in [publish(7), subscribe(7)] {
        let mut world = world();
        asked(&mut world, end(OTHER, 9, None));
        asked(&mut world, open(11, b"p1-b", SessionExpiry::Never));
        asked(&mut world, packet);
    }
}

/// And the other way round.
#[test]
fn a_command_that_changes_no_route_waits_for_no_other_client() {
    for packet in [publish(7), subscribe(7)] {
        let mut world = world();
        asked(&mut world, packet);
        asked(&mut world, end(OTHER, 9, None));
        asked(&mut world, open(11, b"p1-b", SessionExpiry::Never));
    }
}

/// The end of a session with subscriptions: what names the routes waits for
/// its answer, and it waits for the subscription change of another.
#[test]
fn an_end_with_subscriptions_and_what_names_the_routes_exclude_each_other() {
    for packet in [publish as fn(u16) -> Input, subscribe] {
        let mut world = world();
        let ends = asked(&mut world, end(SUBSCRIBER, 9, None));
        waits(&mut world, packet(7));
        applied(&mut world, answer(ends, closed(SUBSCRIBER, 1, 4)));
        world.drain();
        asked(&mut world, packet(7));
    }
    let mut world = world();
    let change = asked(&mut world, subscribe(7));
    waits(&mut world, end(SUBSCRIBER, 9, None));
    applied(&mut world, answer(change, subscribed(4)));
    world.drain();
    asked(&mut world, end(SUBSCRIBER, 9, None));
}

/// The store committed a subscription change, then the end of a session that
/// had none, and the end is answered first. It carries the revision of that
/// change, which this owner does not know yet: it is not taken from there.
#[test]
fn an_end_without_subscriptions_does_not_move_the_revision_of_the_routes() {
    let mut world = world();
    let change = asked(&mut world, subscribe(7));
    let ends = asked(&mut world, end(OTHER, 9, None));
    applied(&mut world, answer(ends, closed(OTHER, 0, 4)));
    assert_eq!(world.owner.route_revision, Some(Revision::new(3)));
    applied(&mut world, answer(change, subscribed(4)));
    assert_eq!(world.owner.route_revision, Some(Revision::new(4)));
}

/// A client subscribes for the first time and leaves. "Unknown" does not say
/// whether its session has subscriptions: its end waits for the last answer.
#[test]
fn an_end_waits_for_the_last_answer_to_the_subscription_of_its_client() {
    let mut world = world();
    let change = asked(&mut world, subscribe(7));
    waits(&mut world, end(PRODUCER, CONN, None));
    applied(&mut world, answer(change, StoreOutcome::PendingOrUnknown));
    world.drain();
    waits(&mut world, end(PRODUCER, CONN, None));
    applied(&mut world, answer(change, subscribed(4)));
    world.drain();
    let ends = asked(&mut world, end(PRODUCER, CONN, None));
    applied(&mut world, answer(ends, closed(PRODUCER, 1, 5)));
    assert_eq!(world.owner.route_revision, Some(Revision::new(5)));
}

/// A client comes back for the time of its connection, which is lost before
/// the answer. The end that follows was no choice of the adapter. It changes
/// the routes, so it waits for the message that was admitted beside the
/// opening.
#[test]
fn the_end_that_follows_an_opening_waits_for_what_was_admitted_beside_it() {
    let mut world = world();
    let expiry = SessionExpiry::OnDisconnect;
    let opening = asked(&mut world, open(9, b"p1-b", expiry));
    let message = submit(&mut world, publish(7));
    applied(&mut world, transport_closed(9));
    let effects = {
        applied(
            &mut world,
            answer(opening, opened(SUBSCRIBER, true, expiry)),
        );
        world.drain()
    };
    assert!(commands(&effects).is_empty(), "{effects:?}");
    waits(&mut world, publish(8));
    assert_eq!(sent(&mut world, committed(&message)), ["session"]);
}

/// Clients that start anew go to the store together, with others, whatever
/// subscriptions they leave. The answers come in any order: the revision of the
/// routes is that of the last of them in the store.
#[test]
fn clients_that_start_anew_go_together() {
    for routes in [0, 1] {
        let mut world = world_with(&[OTHER][..routes as usize]);
        let first = asked(&mut world, start_anew(9, b"p1-c"));
        let next = asked(&mut world, start_anew(11, b"p1-b"));
        asked(&mut world, open(12, b"p1-new", SessionExpiry::Never));
        assert_eq!(world.owner.lifecycle_count(), 3);
        let after = 3 + u64::from(routes);
        applied(
            &mut world,
            answer(next, replaced(21, SUBSCRIBER, 1, after + 1)),
        );
        applied(
            &mut world,
            answer(first, replaced(22, OTHER, routes, after)),
        );
        assert_eq!(world.owner.route_revision, Some(Revision::new(after + 1)));
        for (session, connection) in [(21, 11), (22, 9)] {
            let connection = ConnectionGeneration::new(connection);
            let session = SessionId::new(session);
            assert_eq!(world.owner.connection_of(session), Some(connection));
        }
        assert!(world.owner.route_by_key.is_empty());
    }
}

/// A session has its messages in memory from its opening to its end, or never:
/// it ends with its connection, nothing of an earlier one was resumed, and the
/// switch was on then.
#[test]
fn a_session_is_in_memory_from_its_opening_or_never() {
    let expiries = [SessionExpiry::OnDisconnect, SessionExpiry::Never];
    for (on, present, expiry) in [false, true].into_iter().flat_map(|on| {
        [false, true]
            .into_iter()
            .flat_map(move |present| expiries.map(|expiry| (on, present, expiry)))
    }) {
        let mut world = world();
        if on {
            world.owner.set_memory_lines(1 << 20);
        }
        let generation = ConnectionGeneration::new(11);
        applied(&mut world, product_settings(11, 5));
        let client = if present { &b"p1-c"[..] } else { b"p1-new" };
        let opens = asked(&mut world, open(11, client, expiry));
        let session = if present { OTHER } else { 9 };
        applied(&mut world, answer(opens, opened(session, present, expiry)));
        let in_memory = on && !present && expiry == SessionExpiry::OnDisconnect;
        let window = world.owner.runs_exchanges(generation);
        assert_eq!(window, in_memory.then_some(5), "{on} {present} {expiry:?}");
        world.owner.set_memory_lines(1 << 20);
        assert_eq!(world.owner.runs_exchanges(generation), window);
    }
}
