//! Who reads the topics of the broker (`Owner::broker_message`).
use super::replays::{change, subscribe, unsubscribe};
use super::*;
use crate::contract::access::AccessCheck;
use crate::contract::pubsub::{FilterList, SubscriptionFilter, SubscriptionOptions};
use crate::contract::subscription_id::SubscriptionId;

const VERSION: &[u8] = b"$SYS/broker/version";
const UPTIME: &[u8] = b"$SYS/broker/uptime";

/// The RETAIN bit of the frame of each receiver.
fn receivers(batch: Option<crate::owner::LiveQos0Batch>) -> Vec<(SessionId, bool)> {
    let batch = batch.into_iter().flat_map(|batch| {
        assert!(matches!(
            batch.message.origin,
            super::LiveOrigin::Broker { .. }
        ));
        batch.targets
    });
    batch
        .map(|to| {
            assert!(to.connection.is_some());
            (to.target, to.retain)
        })
        .collect()
}

fn given(owner: &mut Owner, topic: &[u8]) -> Vec<(SessionId, bool)> {
    receivers(owner.broker_message(&bytes(topic), &bytes(b"v")).unwrap())
}

/// The filters whose values the target is owed.
fn owed(owner: &mut Owner) -> Vec<SharedBytes> {
    (owner.take_new_broker_readers().into_iter())
        .map(|(session, filter)| {
            assert_eq!(session, TARGET);
            filter
        })
        .collect()
}

/// The present values go to a subscription that would have the retained
/// messages: with Retain Handling 1 if it is new, with 2 never.
#[test]
fn a_subscription_is_owed_the_values_as_retained_messages() {
    let mut owner = world();
    owner.publish_broker_topics();
    let (all, plain) = (b"$SYS/#".as_slice(), b"a".as_slice());
    for (filters, expected) in [
        (vec![(all, 1), (plain, 0)], vec![all]),
        (vec![(all, 1)], vec![]),
        (vec![(all, 0)], vec![all]),
        (vec![(all, 2)], vec![]),
        (vec![(plain, 0)], vec![]),
    ] {
        change(&mut owner, subscribe(&filters), None);
        let expected: Vec<_> = expected.into_iter().map(bytes).collect();
        assert_eq!(owed(&mut owner), expected, "{filters:?}");
        assert!(owed(&mut owner).is_empty());
    }
    assert_eq!(owner.broker_subscriptions(), 1);
    change(&mut owner, unsubscribe(all), None);
    assert_eq!(owner.broker_subscriptions(), 0);
    change(&mut owner, subscribe(&[(VERSION, 2)]), None);
    assert!(owed(&mut owner).is_empty());
}

/// Where nobody publishes these topics, nothing is kept of who asks for them.
#[test]
fn nothing_is_owed_where_the_topics_are_off() {
    let mut owner = world();
    change(&mut owner, subscribe(&[(b"$SYS/#", 0)]), None);
    assert!(owed(&mut owner).is_empty());
    owner.publish_broker_topics();
    assert!(owed(&mut owner).is_empty());
}

/// MQTT-4.7.2-1: a filter that begins with a wildcard matches none of them.
#[test]
fn a_wildcard_first_reads_no_topic_of_the_broker() {
    let mut owner = world();
    owner.publish_broker_topics();
    let filters: [(&[u8], u8); 2] = [(b"#", 0), (b"+/broker/version", 0)];
    change(&mut owner, subscribe(&filters), None);
    assert!(owed(&mut owner).is_empty());
    assert_eq!(owner.broker_subscriptions(), 0);
    assert!(given(&mut owner, VERSION).is_empty());
}

/// A new value has RETAIN 0, or 1 where Retain As Published asks for it; the
/// present one, after a SUBSCRIBE, has RETAIN 1. Each has the identifiers of the
/// subscriptions that it is for: all those that match, or the new one. A client
/// that has left is given neither.
#[test]
fn a_value_goes_to_the_connected_readers_of_its_topic() {
    for as_published in [false, true] {
        let mut owner = world();
        let options = SubscriptionOptions::from_bits(u8::from(as_published) << 3).unwrap();
        for (filter, id) in [(VERSION, 200), (b"$SYS/#", 7)] {
            let filter = SubscriptionFilter {
                filter: bytes(filter),
                qos: Qos::AtLeastOnce,
                options,
                identifier: SubscriptionId::new(id),
            };
            let packet = InboundPacket::Subscribe {
                packet_id: InboundPacketId::new(1).unwrap(),
                filters: FilterList::copy_from(&[filter]).unwrap(),
                denied: 0,
            };
            change(&mut owner, packet, None);
        }
        assert_eq!(given(&mut owner, VERSION), [(TARGET, as_published)]);
        assert_eq!(given(&mut owner, UPTIME), [(TARGET, as_published)]);
        let present = |owner: &Owner| {
            let reader = (TARGET, &bytes(VERSION));
            owner.broker_message_to(reader, &bytes(VERSION), &bytes(b"v"))
        };
        let identifiers = |batch: &crate::owner::LiveQos0Batch| {
            let own = batch.message.properties.of(TARGET);
            let ids = own.and_then(|own| own.subscription_ids.clone());
            let ids = ids.expect("it has some");
            ids.iter().map(SubscriptionId::get).collect::<Vec<_>>()
        };
        let origin = |batch: &crate::owner::LiveQos0Batch| {
            crate::contract::pubsub::Qos0Origin::Live(batch.message.origin).is_present_value()
        };
        assert!(present(&owner).as_ref().is_some_and(origin));
        let new = owner.broker_message(&bytes(VERSION), &bytes(b"v")).unwrap();
        assert!(!new.as_ref().is_some_and(origin));
        assert_eq!(new.as_ref().map(identifiers), Some(vec![7, 200]));
        assert_eq!(present(&owner).as_ref().map(identifiers), Some(vec![200]));
        assert_eq!(receivers(present(&owner)), [(TARGET, true)]);
        let _ = apply(
            &mut owner,
            Input::ConnectionClosed {
                connection: CONNECTION,
            },
        );
        assert!(given(&mut owner, VERSION).is_empty());
        assert!(present(&owner).is_none());
    }
}

/// Reads all but the uptime.
struct NoUptime;

impl AccessCheck for NoUptime {
    fn can_read(&self, _: Option<&[u8]>, _: &[u8], topic: &[u8]) -> bool {
        topic != UPTIME
    }
    fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        false
    }
    fn covers(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        false
    }
}

/// The access rules say who reads each topic, as for any other.
#[test]
fn a_client_is_given_the_values_it_may_read() {
    let mut owner = world();
    change(&mut owner, subscribe(&[(b"$SYS/#", 0)]), None);
    owner.set_access(alloc::sync::Arc::new(NoUptime));
    for (topic, may) in [(VERSION, true), (UPTIME, false)] {
        assert_eq!(!given(&mut owner, topic).is_empty(), may);
        let reader = (TARGET, &bytes(b"$SYS/#"));
        let present = owner.broker_message_to(reader, &bytes(topic), &bytes(b"v"));
        assert_eq!(present.is_some(), may);
    }
}
