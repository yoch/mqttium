use mqttiumd_contract::{
    capacity::*, command::*, ids::*, packet::SharedBytes, properties::PublishProperties,
    receipts::ReceiptClass, session::*, will::*,
};
use std::sync::Arc;
fn op(n: u64) -> OperationId {
    OperationId::new(
        StoreIncarnation::new(1),
        RunEpoch::new(2),
        LogicalOwnerId::new(3),
        OperationSeq::new(n),
    )
}
fn bytes(value: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(value, 32768).unwrap()
}
#[test]
fn will_open_end_and_publication_have_distinct_strict_roundtrips() {
    let spec = WillSpec {
        retain: false,
        qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
        topic: bytes(b"atelier/capteur/status"),
        payload: bytes(b"offline"),
        properties: Default::default(),
    };
    let guard = SessionGuard {
        session: SessionId::new(4),
        opened_by: Some(op(1)),
    };
    let mut recipes = vec![
        Recipe::SessionLifecycle(SessionLifecycle {
            operation: op(1),
            action: SessionAction::OpenWillAt {
                owner: None,
                client_id: bytes(b"capteur"),
                expected: None,
                clean_start: false,
                expiry: SessionExpiry::OnDisconnect,
                now: 0,
                will: Some(spec.clone()),
            },
        }),
        Recipe::SessionLifecycle(SessionLifecycle {
            operation: op(2),
            action: SessionAction::EndWill {
                guard,
                expiry: SessionExpiry::OnDisconnect,
                observed_at: 5,
                publish: true,
            },
        }),
    ];
    recipes.push(Recipe::WillPublication(WillPublication {
        live_retain: None,
        operation: op(3),
        will: op(1),
        publication: PublicationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(2),
            LogicalOwnerId::new(3),
            PublicationSeq::new(1),
        ),
        route_revision: Revision::new(1),
        topic: spec.topic.clone(),
        payload: PayloadRef {
            id: PayloadId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(2),
                LogicalOwnerId::new(3),
                PayloadSeq::new(1),
            ),
            length: PayloadBytes::new(7),
        },
        costs: Costs {
            payload_bytes: PayloadBytes::new(0),
            references: References::new(0),
            exchange_slots: ExchangeSlots::new(0),
            receipt_slots: ReceiptSlots::new(1),
        },
        targets: BoundedVec::with_capacity(0).unwrap(),
        now: Default::default(),
    }));
    for (i, recipe) in recipes.iter().enumerate() {
        let mut raw = vec![];
        recipe.encode_canonical(&mut raw).unwrap();
        assert_eq!(raw[6], if i == 2 { 17 } else { 8 });
        assert_eq!(Recipe::decode_canonical(&raw, 16, 1024).unwrap(), *recipe);
        if i == 0 {
            assert_eq!(raw[39], 5);
            raw[39] = 7;
            let retained = Recipe::decode_canonical(&raw, 16, 1024).unwrap();
            assert!(
                matches!(&retained, Recipe::SessionLifecycle(SessionLifecycle {
                action: SessionAction::OpenWillAt { will: Some(value), .. }, ..
            }) if value.retain)
            );
            let mut encoded = vec![];
            retained.encode_canonical(&mut encoded).unwrap();
            assert_eq!(raw, encoded);
        } else if i == 2 {
            raw[6] = 18;
            raw.extend_from_slice(&[0, 0]);
            let retained = Recipe::decode_canonical(&raw, 16, 1024).unwrap();
            assert!(
                matches!(&retained, Recipe::WillPublication(value) if value.live_retain == Some(mqttiumd_contract::retained::RetainMask::EMPTY))
            );
            let mut encoded = vec![];
            retained.encode_canonical(&mut encoded).unwrap();
            assert_eq!(raw, encoded);
            *raw.last_mut().unwrap() = 1;
            assert_eq!(
                Recipe::decode_canonical(&raw, 16, 1024),
                Err(RecipeError::InvalidField("will_live_retain"))
            );
            *raw.last_mut().unwrap() = 0;
        }
        for n in 0..raw.len() {
            assert!(Recipe::decode_canonical(&raw[..n], 16, 1024).is_err());
        }
        assert_eq!(
            ReceiptClass::of(recipe),
            if i == 0 {
                ReceiptClass::Open
            } else {
                ReceiptClass::Control
            }
        );
    }
    let debug = format!("{spec:?}");
    assert!(!debug.contains("offline"));
    assert!(!debug.contains("atelier"));
}
/// The Open of a Will with these `properties`, without a user.
fn open_with(properties: WillProperties) -> Recipe {
    Recipe::SessionLifecycle(SessionLifecycle {
        operation: op(8),
        action: SessionAction::OpenWillAt {
            owner: None,
            client_id: bytes(b"c"),
            expected: None,
            clean_start: false,
            expiry: SessionExpiry::Never,
            now: 100,
            will: Some(WillSpec {
                retain: true,
                qos: mqttiumd_contract::packet::Qos::AtMostOnce,
                topic: bytes(b"t"),
                payload: bytes(b"off"),
                properties,
            }),
        },
    })
}

/// The bytes that the independent reader of the formats is given too
/// (`tests/oracle/tests/test_will_formats.py`): the delay, whether there is an
/// expiry and which, whether the message has properties, their length and they.
#[test]
fn the_properties_of_a_will_follow_its_payload() {
    let decode = |bytes: &[u8]| Recipe::decode_canonical(bytes, 16, 1024);
    let before = [
        b"MQDR\0\x01\x08".as_slice(),
        &op(8).to_be_bytes(),
        &[9, 0, 1, 0, 0, 1, b'c'],
        &100u64.to_be_bytes(),
        &[0, 1, 1, 0, 0, 1, b't', 0, 0, 0, 3, b'o', b'f', b'f'],
    ]
    .concat();
    let format = Some(1);
    let message = Some(Arc::new(PublishProperties {
        payload_format_indicator: format,
        content_type: Some(bytes(b"text")),
        ..Default::default()
    }));
    let most = message.clone().map(|message| {
        Arc::new(PublishProperties {
            content_type: Some(SharedBytes::copy_from(&[b'x'; 65_530], 65_535).unwrap()),
            ..Arc::unwrap_or_clone(message)
        })
    });
    for (delay, expiry, message, after) in [
        (
            258,
            None,
            None,
            vec![0, 0, 1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
        ),
        (
            0,
            Some(0),
            None,
            vec![0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0],
        ),
        (
            9,
            Some(7),
            message,
            [
                &[0, 0, 0, 9, 1, 0, 0, 0, 7, 1, 0, 0, 0, 8, 3, 1, 0, 4][..],
                b"text",
            ]
            .concat(),
        ),
    ] {
        let properties = WillProperties {
            delay,
            expiry,
            message,
        };
        let recipe = open_with(properties);
        let mut encoded = Vec::new();
        recipe.encode_canonical(&mut encoded).unwrap();
        assert_eq!(encoded, [&before[..], &after].concat());
        assert_eq!(decode(&encoded), Ok(recipe));
        // No byte less, and none of them in another way.
        for length in before.len()..encoded.len() {
            assert!(decode(&encoded[..length]).is_err(), "{length}");
        }
        for (at, byte) in [(4, 2), (9, 2), (9, after[9] ^ 1)] {
            let mut other = encoded.clone();
            other[before.len() + at] = byte;
            assert!(decode(&other).is_err(), "{at} {byte}");
        }
    }
    // Without properties, it is written without them.
    let mut plain = Vec::new();
    open_with(WillProperties::default())
        .encode_canonical(&mut plain)
        .unwrap();
    assert_eq!(plain[39], 8);
    let none = [&before[..], &[0; 14]].concat();
    assert!(decode(&none).is_err());
    // As many bytes as a payload, in the packet: 2 and 3 + 65,530.
    let within = |message| {
        let properties = WillProperties {
            message,
            ..Default::default()
        };
        open_with(properties).encode_canonical(&mut Vec::new())
    };
    assert_eq!(within(most.clone()), Ok(()));
    let over = most.map(|message| {
        Arc::new(PublishProperties {
            response_topic: Some(bytes(b"a")),
            ..Arc::unwrap_or_clone(message)
        })
    });
    let refused = Err(RecipeError::InvalidField("will_properties"));
    assert_eq!(within(over), refused);
}

/// A session has a target for each of its copies, one after the other, and the
/// sessions come in ascending order.
#[test]
fn a_will_may_have_several_copies_for_a_session() {
    let id = PublicationId::new(
        StoreIncarnation::new(1),
        RunEpoch::new(2),
        LogicalOwnerId::new(3),
        PublicationSeq::new(1),
    );
    let will_to = |sessions: &[u64]| {
        let target = |(session, index): (&u64, u32)| Target {
            session: SessionId::new(*session),
            session_revision: Revision::new(1),
            delivery: DeliveryId {
                publication: id,
                index,
            },
            effective_qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
            cause: DeliveryCause::LiveExact,
        };
        let targets: Vec<_> = sessions.iter().zip(0..).map(target).collect();
        FrozenRecipe::freeze(Recipe::WillPublication(WillPublication {
            live_retain: None,
            operation: op(3),
            will: op(1),
            publication: id,
            route_revision: Revision::new(1),
            topic: bytes(b"t"),
            payload: PayloadRef {
                id: PayloadId::new(
                    StoreIncarnation::new(1),
                    RunEpoch::new(2),
                    LogicalOwnerId::new(3),
                    PayloadSeq::new(1),
                ),
                length: PayloadBytes::new(7),
            },
            costs: Costs {
                payload_bytes: PayloadBytes::new(7),
                references: References::new(sessions.len() as u64),
                exchange_slots: ExchangeSlots::ZERO,
                receipt_slots: ReceiptSlots::new(1),
            },
            targets: BoundedVec::from_slice(&targets, targets.len()).unwrap(),
            now: Default::default(),
        }))
    };
    let several = will_to(&[5, 5, 5, 6]).expect("ascending");
    let raw = several.to_canonical_bytes();
    assert_eq!(
        Recipe::decode_canonical(&raw, 16, 1024).as_ref(),
        Ok(several.get())
    );
    for sessions in [&[6, 5][..], &[5, 6, 5]] {
        let refused = will_to(sessions).map(|_| ());
        assert_eq!(refused, Err(RecipeError::InvalidField("will_targets")));
    }
}
#[test]
fn invalid_will_is_rejected_before_encoding() {
    for topic in [b"".as_slice(), b"a/+", b"a/#", b"a\0b", b"\xff"] {
        assert!(
            WillSpec {
                retain: false,
                qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
                topic: bytes(topic),
                payload: bytes(b"secret"),
                properties: Default::default(),
            }
            .check()
            .is_err()
        );
    }
    let payload = vec![1; MAX_WILL_PAYLOAD_BYTES + 1];
    assert!(
        WillSpec {
            retain: false,
            qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
            topic: bytes(b"t"),
            payload: SharedBytes::copy_from(&payload, payload.len()).unwrap(),
            properties: Default::default(),
        }
        .check()
        .is_err()
    );
}
