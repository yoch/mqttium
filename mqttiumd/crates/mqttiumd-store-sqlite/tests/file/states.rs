//! The states whose files the tests read.

use mqttiumd_contract::capacity::{BoundedVec, References};
use mqttiumd_contract::command::{
    ChangeSubscriptions, Command, FrozenRecipe, Recipe, UpdateSubscriptions,
};
use mqttiumd_contract::ids::Revision;
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::{
    GrantedSubscriptionChange, SubscriptionChange, SubscriptionOptions,
};
use mqttiumd_contract::replay_page::{PAGE_SIZE, ReplayPage};
use mqttiumd_contract::retained::{RetainMask, RetainedPublication};
use mqttiumd_contract::session::{SessionAction, SessionExpiry, SessionLifecycle};
use mqttiumd_contract::subscription_id::SubscriptionId;
use mqttiumd_contract::will::WillSpec;
use mqttiumd_lab::store::conformance::{
    TOPIC, World, altered, fixture_limits, operation_id, publication_id,
};
use mqttiumd_lab::store::durable::MemoryStore;
use mqttiumd_lab::store::retained_conformance::expiry::at;
use mqttiumd_store_api::{Budget, DurableState, DurableStore, Limits, ReceiptLimit, Shares};

pub fn limits() -> Limits {
    Limits {
        budget: Budget::of(4 << 20),
        references: Shares::of(128),
        receipt_slots: ReceiptLimit::of(8_192),
        ..fixture_limits()
    }
}

fn world() -> World<MemoryStore> {
    World::with_limits(&MemoryStore::create, limits())
}

fn command(recipe: Recipe) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(recipe).expect("well formed"),
        payload: None,
        digest: None,
    }
}

fn state(world: &World<MemoryStore>) -> DurableState {
    world.store.snapshot().expect("a sound state")
}

/// Three sessions, two of them with a route.
pub fn sessions() -> DurableState {
    state(&world())
}

/// A message, with a copy for each of `copies` sessions.
pub fn message(copies: usize) -> DurableState {
    let mut world = world();
    let targets = [world.b, world.c];
    let command = world.admission(1, 7, b"payload", &targets[..copies]);
    assert!(world.store.apply(&command).committed_now());
    state(&world)
}

/// `command` with its message to retain.
fn kept(message: &Command, references: u64) -> Command {
    let message = altered(message, |admission| {
        admission.retain = true;
        admission.costs.references = References::new(references);
    });
    let mut bytes = Vec::new();
    let recipe = message.recipe.get();
    recipe.encode_canonical(&mut bytes).expect("well formed");
    let Ok(Recipe::AdmitPublication(admission)) = Recipe::decode_canonical(&bytes, 64, 1024) else {
        panic!("an admission");
    };
    Command {
        payload: message.payload,
        ..command(Recipe::RetainedPublication(RetainedPublication {
            admission,
            retain_targets: RetainMask::EMPTY,
        }))
    }
}

/// Two messages, each with its content: a copy waits for the first, the second
/// is retained.
pub fn copy_and_retained() -> DurableState {
    let mut world = world();
    let copy = world.admission(1, 1, b"copy", &[world.b]);
    let retained = kept(&world.admission(2, 2, b"kept", &[]), 1);
    for command in [copy, retained] {
        assert!(world.store.apply(&command).committed_now());
    }
    state(&world)
}

/// Two messages with a copy each.
pub fn two_messages() -> DurableState {
    let mut world = world();
    for (sequence, payload) in [(1, b"first"), (2, b"other")] {
        let packet = u16::try_from(sequence).expect("small");
        let message = world.admission(sequence, packet, payload, &[world.b]);
        assert!(world.store.apply(&message).committed_now());
    }
    state(&world)
}

/// A retained message, and its replay to a session that subscribed after it.
pub fn replayed() -> DurableState {
    let (mut world, cutoff) = subscribed_to_retained();
    let page = command(Recipe::ReplayPage(ReplayPage {
        operation: operation_id(world.epoch, 3),
        session: world.b,
        session_revision: Revision::new(1),
        cutoff,
        change: 0,
        first_publication: publication_id(world.epoch, 1000),
        limit: PAGE_SIZE,
        observed: at(0),
    }));
    assert!(world.store.apply(&page).committed_now());
    state(&world)
}

/// A replay that has not begun, and the message it owes, which another has
/// replaced.
pub fn owed() -> DurableState {
    let (mut world, _) = subscribed_to_retained();
    world.route_revision = state(&world).route_revision;
    let newer = kept(&world.admission(3, 2, b"newer", &[]), 1);
    assert!(world.store.apply(&newer).committed_now());
    let state = state(&world);
    assert_eq!((state.replay_streams.len(), state.kept.len()), (1, 1));
    state
}

/// A message is retained, then a session subscribes, at the revision given.
fn subscribed_to_retained() -> (World<MemoryStore>, Revision) {
    let mut world = world();
    let retained = kept(&world.admission(1, 1, b"frozen", &[]), 1);
    assert!(world.store.apply(&retained).committed_now());
    let change = GrantedSubscriptionChange {
        topic: SharedBytes::copy_from(TOPIC, 256).expect("a topic"),
        granted: Some(Qos::AtMostOnce),
        options: SubscriptionOptions::DEFAULT,
        identifier: SubscriptionId::new(200),
    };
    let subscribe = command(Recipe::UpdateSubscriptions(UpdateSubscriptions {
        operation: operation_id(world.epoch, 2),
        session: world.b,
        session_revision: Revision::new(1),
        route_revision: world.route_revision,
        changes: BoundedVec::from_slice(&[change], 8).expect("one change"),
    }));
    assert!(world.store.apply(&subscribe).committed_now());
    let cutoff = Revision::new(state(&world).revision);
    (world, cutoff)
}

/// The receipt of a change of subscriptions, whose facts have a code of their
/// own.
pub fn subscribed() -> DurableState {
    let mut world = world();
    let change = SubscriptionChange {
        topic: SharedBytes::copy_from(TOPIC, 256).expect("a topic"),
        subscribe: true,
    };
    let subscribe = command(Recipe::ChangeSubscriptions(ChangeSubscriptions {
        operation: operation_id(world.epoch, 1),
        session: world.b,
        session_revision: Revision::new(1),
        route_revision: world.route_revision,
        changes: BoundedVec::from_slice(&[change], 8).expect("one change"),
    }));
    assert!(world.store.apply(&subscribe).committed_now());
    state(&world)
}

/// A session whose client is connected and has a Will.
pub fn will() -> DurableState {
    let mut world = world();
    let bytes = |bytes: &[u8]| SharedBytes::copy_from(bytes, bytes.len()).expect("short");
    let open = command(Recipe::SessionLifecycle(SessionLifecycle {
        operation: operation_id(world.epoch, 10),
        action: SessionAction::OpenWillAt {
            owner: None,
            client_id: bytes(b"will-source"),
            expected: None,
            clean_start: false,
            expiry: SessionExpiry::Never,
            now: 0,
            will: Some(WillSpec {
                retain: true,
                qos: Qos::AtLeastOnce,
                topic: bytes(b"p1/topic"),
                payload: bytes(b"offline"),
                properties: Default::default(),
            }),
        },
    }));
    assert!(world.store.apply(&open).committed_now());
    state(&world)
}
