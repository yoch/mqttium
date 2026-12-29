//! Independent byte expectations for the versioned subscription recipe.
use mqttiumd_contract::capacity::BoundedVec;
use mqttiumd_contract::command::{LAST_KIND, Recipe, RecipeError, UpdateSubscriptions};
use mqttiumd_contract::ids::{
    LogicalOwnerId, OperationId, OperationSeq, Revision, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions};
use mqttiumd_contract::subscription_id::SubscriptionId;

fn recipe(options: SubscriptionOptions, granted: Option<Qos>) -> Recipe {
    Recipe::UpdateSubscriptions(update(options, granted, None))
}
fn update(
    options: SubscriptionOptions,
    granted: Option<Qos>,
    identifier: Option<SubscriptionId>,
) -> UpdateSubscriptions {
    let mut changes = BoundedVec::with_capacity(1).unwrap();
    changes
        .try_push(GrantedSubscriptionChange {
            topic: SharedBytes::copy_from(b"a/#", 3).unwrap(),
            granted,
            options,
            identifier,
        })
        .unwrap();
    UpdateSubscriptions {
        operation: OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(2),
            LogicalOwnerId::new(3),
            OperationSeq::new(4),
        ),
        session: SessionId::new(5),
        session_revision: Revision::new(6),
        route_revision: Revision::new(7),
        changes,
    }
}
fn encode(recipe: &Recipe) -> Vec<u8> {
    let mut bytes = Vec::new();
    recipe.encode_canonical(&mut bytes).unwrap();
    bytes
}
#[test]
fn default_kind7_is_unchanged_and_nondefault_kind9_has_one_explicit_byte() {
    let legacy = encode(&recipe(
        SubscriptionOptions::DEFAULT,
        Some(Qos::AtLeastOnce),
    ));
    let mut expected = b"MQDR\0\x01\x07".to_vec();
    for value in [1u64, 2, 3, 4, 5, 6, 7] {
        expected.extend_from_slice(&value.to_be_bytes());
    }
    expected.extend_from_slice(&[1, 2, 0, 3, b'a', b'/', b'#']);
    assert_eq!(legacy, expected, "legacy_subscription_bytes_changed");
    for bits in [4, 8, 12, 16, 20, 24, 28, 32, 36, 40, 44] {
        let command = recipe(
            SubscriptionOptions::from_bits(bits).unwrap(),
            Some(Qos::AtLeastOnce),
        );
        let bytes = encode(&command);
        let mut expected = legacy.clone();
        expected[6] = 9;
        expected.insert(65, bits);
        assert_eq!(bytes, expected, "options_byte_layout_changed");
        assert_eq!(Recipe::decode_canonical(&bytes, 16, 1024).unwrap(), command);
        let mut invalid = bytes.clone();
        invalid[65] = 0;
        assert!(
            Recipe::decode_canonical(&invalid, 16, 1024).is_err(),
            "all_default_kind9_not_canonical"
        );
        for bad in [1, 2, 3, 0x30, 0x40, 0x80, 0xff] {
            invalid[65] = bad;
            assert!(
                Recipe::decode_canonical(&invalid, 16, 1024).is_err(),
                "invalid_options_accepted"
            );
        }
    }
}
#[test]
fn removal_does_not_carry_ignored_subscription_options() {
    assert!(
        recipe(SubscriptionOptions::from_bits(4).unwrap(), None)
            .check()
            .is_err()
    );
    assert!(recipe(SubscriptionOptions::DEFAULT, None).check().is_ok());
}

/// Kind 32 is kind 9 with the identifier of each filter after its options, and
/// says something of one of them at least.
#[test]
fn the_identifiers_of_subscriptions_have_a_kind_of_their_own() {
    let id = SubscriptionId::new(0x0102_0304);
    let qos1 = Some(Qos::AtLeastOnce);
    let decode = |bytes: &[u8]| Recipe::decode_up_to(LAST_KIND, bytes, 16, 1024);
    let mut value = update(SubscriptionOptions::DEFAULT, qos1, id);
    let another = GrantedSubscriptionChange {
        topic: SharedBytes::copy_from(b"b", 1).unwrap(),
        granted: qos1,
        options: SubscriptionOptions::from_bits(4).unwrap(),
        identifier: None,
    };
    let both = [value.changes.as_slice()[0].clone(), another];
    value.changes = BoundedVec::from_slice(&both, 2).unwrap();
    let recipe = Recipe::UpdateSubscriptions(value);
    let bytes = encode(&recipe);
    let mut expected = b"MQDR\0\x01\x20".to_vec();
    for value in [1u64, 2, 3, 4, 5, 6, 7] {
        expected.extend_from_slice(&value.to_be_bytes());
    }
    expected.extend_from_slice(&[2, 2, 0, 1, 2, 3, 4, 0, 3, b'a', b'/', b'#']);
    expected.extend_from_slice(&[2, 4, 0, 0, 0, 0, 0, 1, b'b']);
    assert_eq!(bytes, expected);
    assert!(bytes.len() <= recipe.receipt_most());
    assert_eq!(decode(&bytes).as_ref(), Ok(&recipe));
    assert!((0..bytes.len()).all(|cut| decode(&bytes[..cut]).is_err()));
    // Kind 9 says the same without an identifier, and no identifier is above
    // 268,435,455.
    for wrong in [[0; 4], [0x10, 0, 0, 0]] {
        let mut bytes = bytes.clone();
        bytes[66..70].copy_from_slice(&wrong);
        assert!(decode(&bytes).is_err(), "{wrong:?}");
    }
    let removed = update(SubscriptionOptions::DEFAULT, None, id);
    assert!(Recipe::UpdateSubscriptions(removed).check().is_err());
    let older = Recipe::decode_up_to(LAST_KIND - 1, &bytes, 16, 1024);
    assert_eq!(older, Err(RecipeError::UnknownKind(LAST_KIND)));
}
