use std::collections::BTreeMap;

use mqttiumd_contract::ids::{LogicalOwnerId, PublicationSeq, RunEpoch, StoreIncarnation};

use super::*;

fn publication(epoch: u64, sequence: u64) -> PublicationId {
    let (store, owner) = (StoreIncarnation::new(1), LogicalOwnerId::new(0));
    PublicationId::new(
        store,
        RunEpoch::new(epoch),
        owner,
        PublicationSeq::new(sequence),
    )
}

/// The message `id` of the commit 9, stored by the operation 4 of the run
/// `epoch` with the payload 5 of that run.
fn message(id: PublicationId, epoch: u64) -> Message {
    let scope = publication(epoch, 0).scope();
    let operation = OperationId::from_parts(scope, OperationSeq::new(4));
    let payload = PayloadId::from_parts(scope, PayloadSeq::new(5));
    let topic = SharedBytes::copy_from(b"t", 1).unwrap();
    let mut message = Message::new(
        id,
        (operation, payload),
        SessionId::new(1),
        topic.clone(),
        (Qos::AtLeastOnce, false),
        Revision::new(9),
    );
    assert_eq!(
        (message.operation(id), message.payload(id)),
        (operation, payload)
    );
    message.content = Content::Held(topic);
    message
}

fn delivery(target: u32) -> Delivery {
    Delivery {
        target,
        packet_id: None,
        stage: Stage::AtLeastOnce,
        retain: false,
    }
}

/// What a message that waits takes: its row, and that of each delivery after
/// the first.
#[test]
fn the_rows_are_small() {
    assert_eq!(size_of::<Message>(), 96);
    assert_eq!(size_of::<(u32, Delivery)>(), 12);
}

/// The deliveries of a message are found, read in order from any place and
/// ended whatever the order they came in.
#[test]
fn the_deliveries_of_a_message_are_in_the_order_of_their_indexes() {
    for indexes in [&[7][..], &[0, 1, 2], &[200, 3, u32::MAX, 64, 0]] {
        let mut message = message(publication(1, 1), 1);
        let mut held = BTreeMap::new();
        for (target, index) in (0..).zip(indexes) {
            message.add_delivery(*index, delivery(target));
            held.insert(*index, target);
        }
        for ended in indexes {
            assert_eq!(message.count(), held.len());
            for after in [None, Some(0), Some(3), Some(100), Some(u32::MAX)] {
                let rows = message.deliveries_after(after);
                let rows: Vec<_> = rows.map(|(index, row)| (index, row.target)).collect();
                let held = held.iter().map(|(index, target)| (*index, *target));
                let expected: Vec<_> = held.filter(|(index, _)| Some(*index) > after).collect();
                assert_eq!(rows, expected);
            }
            let target = held.remove(ended);
            assert_eq!(message.delivery(*ended).map(|row| row.target), target);
            assert_eq!(message.end_delivery(*ended).map(|row| row.target), target);
            assert!(message.delivery(*ended).is_none() && message.end_delivery(*ended).is_none());
        }
        assert_eq!(message.count(), 0);
    }
}

/// A claim is by the operation of the message, or by the one that is noted.
#[test]
fn a_claim_names_the_operation_that_made_it() {
    let id = publication(1, 1);
    let mut message = message(id, 1);
    message.add_delivery(0, delivery(0));
    let place = DeliveryId {
        publication: id,
        index: 0,
    };
    let mut claims = Claims::new();
    assert_eq!(message.claimant(place, &claims), message.operation(id));
    let later = OperationId::from_parts(publication(2, 0).scope(), OperationSeq::new(1));
    claims.insert(place, later);
    assert_eq!(message.claimant(place, &claims), later);
}

/// The number of a content is the commit of its message, or the one that an
/// older build gave it. The names of another run are kept whole.
#[test]
fn what_is_not_of_the_commit_of_a_message_is_kept() {
    for epoch in [1, 2] {
        let id = publication(1, 1);
        let mut message = message(id, epoch);
        let names = (message.operation(id), message.payload(id));
        message.add_delivery(0, delivery(0));
        assert_eq!(message.own_content().map(|own| own.number), Some(9));
        message.set_order_rev(id, Revision::new(30));
        assert_eq!(message.own_content().map(|own| own.number), Some(9));
        let copy = message.copy(publication(1, 2), names.0, id, Revision::new(31));
        assert_eq!(copy.payload(publication(1, 2)), names.1);
        assert_eq!(copy.cause(), DeliveryCause::RetainedReplay);
        message.set_retained_version(id, publication(1, 3));
        assert_eq!((message.operation(id), message.payload(id)), names);
    }
}
