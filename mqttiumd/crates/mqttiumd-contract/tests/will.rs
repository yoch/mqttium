use mqttiumd_contract::{
    capacity::*, command::*, ids::*, packet::SharedBytes, receipts::ReceiptClass, session::*,
    will::*,
};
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
