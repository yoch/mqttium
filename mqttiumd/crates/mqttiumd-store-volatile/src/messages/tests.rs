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

fn operation(epoch: u64, sequence: u64) -> OperationId {
    OperationId::from_parts(publication(epoch, 0).scope(), OperationSeq::new(sequence))
}

/// The message `id` of the commit 9, stored by the operation 4 of the run
/// `epoch` with the payload 5 of that run.
fn message(id: PublicationId, epoch: u64, retain: bool) -> Message {
    let payload = PayloadId::from_parts(publication(epoch, 0).scope(), PayloadSeq::new(5));
    let text = SharedBytes::copy_from(b"t", 1).unwrap();
    let mut rest = Rest::new(
        id,
        (operation(epoch, 4), payload),
        SessionId::new(1),
        text.clone(),
        None,
        (Qos::AtLeastOnce, retain),
    );
    assert_eq!(
        (rest.operation(id), rest.payload(id)),
        (operation(epoch, 4), payload)
    );
    rest.content = (!retain).then_some(text);
    Message::new(Revision::new(9), rest, 1)
}

impl Message {
    pub(crate) fn change_rest(&mut self, change: impl FnOnce(&mut Rest)) {
        let rest = Arc::make_mut(self.rest.as_mut().unwrap());
        change(rest);
        self.own = u32::try_from(rest.own_bytes()).unwrap();
    }
}

fn delivery(target: u32) -> Delivery {
    Delivery {
        target,
        packet_id: None,
        stage: Stage::AtLeastOnce,
        retain: false,
    }
}

/// What a message that waits takes at most: its row, that of each delivery after the
/// first, and its rest until the file alone has it.
#[test]
fn the_rows_are_small() {
    assert!(size_of::<Message>() <= 40);
    assert!(size_of::<Rest>() <= 88);
    assert!(size_of::<More>() <= 96);
    assert!(size_of::<(u32, Delivery)>() <= 12);
}

/// The deliveries of a message are found, read in order from any place and
/// ended whatever the order they came in.
#[test]
fn the_deliveries_of_a_message_are_in_the_order_of_their_indexes() {
    for indexes in [&[7][..], &[0, 1, 2], &[200, 3, u32::MAX, 64, 0]] {
        let mut message = message(publication(1, 1), 1, false);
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
/// The first is noted when the message leaves the memory.
#[test]
fn a_claim_names_the_operation_that_made_it() {
    let id = publication(1, 1);
    let mut message = message(id, 1, false);
    let mut claims = Claims::new();
    let place = |index| DeliveryId {
        publication: id,
        index,
    };
    for index in 0..4 {
        let packet_id = OutboundPacketId::new(1).filter(|_| index != 3);
        let delivery = Delivery {
            packet_id,
            ..delivery(index)
        };
        message.add_delivery(index, delivery);
    }
    claims.insert(place(1), operation(2, 1));
    let expected = [operation(1, 4), operation(2, 1), operation(1, 4)];
    for _ in 0..2 {
        for (index, claimant) in (0..).zip(expected) {
            assert_eq!(message.claimant(place(index), &claims), Some(claimant));
        }
        message.leave_memory(id, false, &mut claims);
        assert!(message.rest().is_none());
    }
    assert_eq!(
        message.claimant(place(3), &claims),
        None,
        "it is not claimed"
    );
}

/// The number of a content is the commit of its message, or the one that an
/// older build gave it. What tells a content stays when the message leaves the
/// memory.
#[test]
fn a_message_out_of_memory_still_names_its_content() {
    for (epoch, retain) in [(1, false), (2, false), (1, true), (2, true)] {
        let id = publication(1, 1);
        let mut message = message(id, epoch, retain);
        let payload = message.rest().unwrap().payload(id);
        message.add_delivery(0, delivery(0));
        assert_eq!(message.number(), 9);
        message.set_order_rev(Revision::new(30));
        let copied = message.copy(publication(1, 2), operation(1, 6), id, Revision::new(31));
        let mut copy = copied.unwrap();
        for _ in 0..2 {
            assert_eq!(copy.shared_payload(publication(1, 2)), Some(payload));
            assert_eq!(copy.cause(), DeliveryCause::RetainedReplay);
            assert_eq!(message.shared_payload(id), retain.then_some(payload));
            assert_eq!((message.retain(), copy.retain()), (retain, true));
            assert_eq!((message.own_bytes(), copy.own_bytes()), (1, 1));
            let own = message.own_content().map(|own| (own.number, own.length));
            assert_eq!(own, (!retain).then_some((9, 1)));
            message.leave_memory(id, false, &mut Claims::new());
            copy.leave_memory(publication(1, 2), false, &mut Claims::new());
            assert_eq!((message.topic(), copy.topic()), (None, None));
        }
    }
}

/// The retained value of a topic keeps the topic as long as it is that, and
/// has the same bytes when the rest is there again.
#[test]
fn a_retained_value_out_of_memory_keeps_its_topic() {
    let id = publication(1, 1);
    let mut message = message(id, 1, true);
    let rest = message.rest().unwrap().clone();
    let topic = message.topic().unwrap().clone();
    let bytes = |message: &Message| message.topic().map(|topic| topic.as_slice().as_ptr());
    let of_the_file = SharedBytes::copy_from(topic.as_slice(), topic.len()).unwrap();
    for is_retained in [true, true, false] {
        message.leave_memory(id, is_retained, &mut Claims::new());
        assert!(message.rest().is_none());
        let kept = is_retained.then_some(topic.as_slice().as_ptr());
        assert_eq!(bytes(&message), kept);
        let copied = message.copy(publication(1, 2), operation(1, 6), id, Revision::new(31));
        assert!(copied.is_none(), "it has nothing to share");
        if is_retained {
            message.come_back(Rest {
                topic: of_the_file.clone(),
                ..rest.clone()
            });
            assert_eq!(bytes(&message), kept);
            let copied = message.copy(publication(1, 2), operation(1, 6), id, Revision::new(31));
            assert_eq!(bytes(&copied.unwrap()), kept);
        }
    }
}
