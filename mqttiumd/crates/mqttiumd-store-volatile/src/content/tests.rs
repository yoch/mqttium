use std::sync::Arc;

use mqttiumd_contract::command::{ClaimDelivery, Command, FinishDelivery, FrozenRecipe, Recipe};
use mqttiumd_contract::ids::{DeliveryId, OutboundPacketId, Revision};
use mqttiumd_contract::outcome::RejectReason;
use mqttiumd_contract::packet::Qos;
use mqttiumd_lab::store::conformance::{TOPIC, World, altered, operation_id, publication_id};
use mqttiumd_lab::store::ownership_conformance::DenyTopic;
use mqttiumd_store_api::{
    AdminCommand, Applied, DurableStore, MessageExpirySweep, PurgeScope, UnknownCause,
};

use super::*;
use crate::Ruling;

const PACKET: OutboundPacketId = OutboundPacketId::new(1).unwrap();

/// Two messages for `b` and `c`, the first at QoS 2 for `b`, of which nothing
/// that the file has is in memory, and no file to read.
fn away() -> World<VolatileStore> {
    let mut world = World::new(&VolatileStore::create);
    let first = world.admission(1, 1, b"first", &[world.b, world.c]);
    let first = altered(&first, |admit| {
        admit.targets.as_mut_slice()[0].effective_qos = Qos::ExactlyOnce;
    });
    let second = world.admission(2, 2, b"second", &[world.b, world.c]);
    for (sequence, message) in [(1, first), (2, second)] {
        assert!(world.store.apply(&message).committed_now());
        let id = publication_id(world.epoch, sequence);
        world.store.leave_memory(id);
        assert!(world.store.messages.get(&id).unwrap().rest().is_none());
    }
    world
}

fn copy(world: &World<VolatileStore>, publication: u64, index: u32) -> DeliveryId {
    DeliveryId {
        publication: publication_id(world.epoch, publication),
        index,
    }
}

fn apply(world: &mut World<VolatileStore>, recipe: Recipe) -> Applied {
    world.store.apply(&Command {
        recipe: FrozenRecipe::freeze(recipe).unwrap(),
        payload: None,
        digest: None,
    })
}

fn claim(world: &World<VolatileStore>, sequence: u64, delivery: DeliveryId) -> Recipe {
    Recipe::ClaimDelivery(ClaimDelivery {
        operation: operation_id(world.epoch, sequence),
        delivery,
        target: world.b,
        target_revision: Revision::new(1),
        packet_id: PACKET,
    })
}

/// A correct end needs nothing that has left: the file may be gone.
#[test]
fn nothing_is_read_to_end_a_delivery() {
    let mut world = away();
    let unread = world.store.read_work(world.b, None, 1);
    assert_eq!(unread, Err(ReadError::Unavailable));
    let delivery = copy(&world, 1, 0);
    let claimed = claim(&world, 3, delivery);
    assert!(apply(&mut world, claimed).committed_now());
    let step = |world: &World<VolatileStore>, sequence| FinishDelivery {
        operation: operation_id(world.epoch, sequence),
        delivery,
        target: world.b,
        target_revision: Revision::new(1),
        packet_id: PACKET,
        claim: operation_id(world.epoch, 3),
    };
    let pubrel = Recipe::PreparePubrel(step(&world, 4));
    assert!(apply(&mut world, pubrel).committed_now());
    let end = Recipe::FinishDelivery(step(&world, 5));
    assert!(apply(&mut world, end).committed_now());
    let now = mqttiumd_contract::message_expiry::MessageTime { logical: 9 };
    let swept = world.store.expire_messages(now, None, 2);
    assert_eq!(swept, Ok(MessageExpirySweep::default()));
    for session in [world.b, world.c] {
        let end = AdminCommand::DeleteSession { session };
        assert!(world.store.admin(end).is_ok());
    }
    let release = |world: &World<VolatileStore>, sequence, message| {
        world.release(sequence, message as u16, message)
    };
    for (sequence, message) in [(6, 1), (7, 2)] {
        assert_eq!(world.store.messages.len() as u64, 3 - message);
        let release = release(&world, sequence, message);
        assert!(world.store.apply(&release).committed_now());
    }
    let left = world.store.accounts;
    assert_eq!((left.payloads, left.payload_bytes.get()), (0, 0));
    assert_eq!((left.publication_bytes, left.references.get()), (0, 0));
}

/// While a purge goes on, a claim needs the topic of its message. Where the
/// file does not give it, nothing is decided.
#[test]
fn a_claim_under_a_purge_without_the_file_is_not_decided() {
    let mut world = away();
    world.store.set_access_policy(Arc::new(DenyTopic(TOPIC)));
    world.store.begin_policy_purge();
    let revision = world.store.revision;
    let unread = UnknownCause::Read(ReadError::Unavailable);
    let delivery = copy(&world, 1, 0);
    let recipe = claim(&world, 3, delivery);
    assert_eq!(world.store.fenced_by_purge(&recipe), Err(unread));
    assert!(world.store.may_be_fenced(&recipe));
    assert_eq!(apply(&mut world, recipe), Applied::unknown(unread));
    let page = (world.store).purge_unreadable(&DenyTopic(TOPIC), &PurgeScope::All, None, 8);
    assert_eq!(page, Err(ReadError::Unavailable));
    assert_eq!(world.store.revision, revision);
    // One that is ruled on is in the log: nothing is asked again.
    let ruled = Command {
        recipe: FrozenRecipe::freeze(claim(&world, 3, copy(&world, 2, 0))).unwrap(),
        payload: None,
        digest: None,
    };
    let ruled = world.store.apply_ruled(&ruled, Ruling::AsIs);
    assert!(ruled.committed_now());
    // What the rows refuse is refused first.
    let gone = claim(&world, 4, copy(&world, 9, 0));
    assert_eq!(world.store.fenced_by_purge(&gone), Ok(false));
    let reply = apply(&mut world, gone);
    assert_eq!(
        reply,
        Applied::rejection_recorded(RejectReason::PreconditionFailed)
    );
}
