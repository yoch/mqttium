//! Byte-level and adversarial checks of the publications to more than 1,024
//! targets, alone and within the wrappers of kinds 13 and 23.
use std::sync::Arc;

use mqttiumd_contract::capacity::{ExchangeSlots, PayloadBytes, ReceiptSlots, References};
use mqttiumd_contract::command::{
    AnnotatedPublication, Costs, ExpiringAdmission, ExpiringPublication, FrozenRecipe, LAST_KIND,
    PayloadRef, Recipe, RecipeError, Source, WithIdentifiers,
};
use mqttiumd_contract::ids::{
    ConnectionGeneration, ExchangeGeneration, ExchangeId, InboundPacketId, LogicalOwnerId,
    OperationId, OperationSeq, PayloadId, PayloadSeq, PublicationId, PublicationSeq, RequestId,
    RequestSeq, Revision, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::{MessageExpiry, MessageTime};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::properties::{MAX_PROPERTY_BYTES, PublishProperties, UserProperties};
use mqttiumd_contract::receipts::ReceiptClass;
use mqttiumd_contract::subscription_id::{ReceiverIds, SubscriptionId};
use mqttiumd_contract::wide::{
    FORMAT_MAX_PAYLOAD_BYTES, FORMAT_MAX_TARGETS, MIN_WIDE_TARGETS, Wide, WideAdmit, WideMessage,
    WideRetainedQos0, WideTarget, WideTargets, WideWill,
};
use mqttiumd_contract::wide_receipt::{WideReceipt, WideSource};

const INCARNATION: StoreIncarnation = StoreIncarnation::new(1);
const EPOCH: RunEpoch = RunEpoch::new(2);
const OWNER: LogicalOwnerId = LogicalOwnerId::new(3);
const MAX_TOPIC: usize = 2_000;

fn operation(n: u64) -> OperationId {
    OperationId::new(INCARNATION, EPOCH, OWNER, OperationSeq::new(n))
}
fn request(n: u64) -> RequestId {
    RequestId::new(INCARNATION, EPOCH, OWNER, RequestSeq::new(n))
}
fn publication(n: u64) -> PublicationId {
    PublicationId::new(INCARNATION, EPOCH, OWNER, PublicationSeq::new(n))
}
fn text(bytes: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(bytes, bytes.len()).unwrap()
}

/// The targets of the examples: sessions 100, 101 and so on at revision 9,
/// the second one with `second`, the others at QoS 0 without RETAIN.
fn targets(count: usize, second: (Qos, bool)) -> impl Iterator<Item = WideTarget> {
    (0..count).map(move |index| WideTarget {
        session: SessionId::new(100 + index as u64),
        session_revision: Revision::new(9),
        effective_qos: if index == 1 {
            second.0
        } else {
            Qos::AtMostOnce
        },
        retain: index == 1 && second.1,
    })
}

/// "a/b", a payload of 5 bytes, 1,025 targets.
fn message(second: (Qos, bool), retained: bool, exchanges: u64) -> WideMessage {
    WideMessage {
        topic: text(b"a/b"),
        payload: PayloadRef {
            id: PayloadId::new(INCARNATION, EPOCH, OWNER, PayloadSeq::new(7)),
            length: PayloadBytes::new(5),
        },
        costs: Costs {
            payload_bytes: PayloadBytes::new(5),
            references: References::new(1_025 + u64::from(retained)),
            exchange_slots: ExchangeSlots::new(exchanges),
            receipt_slots: ReceiptSlots::new(1),
        },
        targets: WideTargets::pack(targets(1_025, second)).unwrap(),
    }
}
fn admit() -> WideAdmit {
    WideAdmit {
        operation: operation(4),
        request: request(5),
        publication: publication(6),
        source: Source {
            session: SessionId::new(8),
            session_revision: Revision::new(10),
            packet_id: InboundPacketId::new(11).unwrap(),
            exchange: ExchangeId {
                session: SessionId::new(8),
                generation: ExchangeGeneration::new(12),
            },
        },
        route_revision: Revision::new(13),
        qos: Qos::ExactlyOnce,
        retain: true,
        message: message((Qos::ExactlyOnce, true), true, 1),
    }
}
fn qos0() -> WideRetainedQos0 {
    WideRetainedQos0 {
        operation: operation(4),
        request: request(5),
        publication: publication(6),
        session: SessionId::new(8),
        session_revision: Revision::new(10),
        connection: ConnectionGeneration::new(14),
        ingress_order: 15,
        route_revision: Revision::new(13),
        message: message((Qos::AtMostOnce, true), true, 0),
    }
}
fn will() -> WideWill {
    WideWill {
        operation: operation(4),
        will: operation(3),
        publication: publication(6),
        route_revision: Revision::new(13),
        retain: false,
        message: message((Qos::AtLeastOnce, false), false, 0),
        now: MessageTime { logical: 16 },
    }
}
fn expiry() -> MessageExpiry {
    MessageExpiry {
        observed: MessageTime { logical: 100 },
        interval: 2,
    }
}
fn expiring(admission: ExpiringAdmission) -> Recipe {
    Recipe::ExpiringPublication(ExpiringPublication {
        admission,
        expiry: expiry(),
    })
}
fn annotated(inner: Recipe) -> Recipe {
    Recipe::AnnotatedPublication(AnnotatedPublication {
        inner: Box::new(inner),
        properties: Arc::new(PublishProperties {
            content_type: Some(text(b"x")),
            ..PublishProperties::default()
        }),
    })
}

fn encode(recipe: &Recipe) -> Vec<u8> {
    let mut bytes = Vec::new();
    recipe.encode_canonical(&mut bytes).unwrap();
    bytes
}
fn decode(bytes: &[u8]) -> Result<Recipe, RecipeError> {
    Recipe::decode_up_to(LAST_KIND, bytes, FORMAT_MAX_TARGETS, MAX_TOPIC)
}
/// Eight bytes for each number.
fn numbers(out: &mut Vec<u8>, values: &[u64]) {
    for value in values {
        out.extend_from_slice(&value.to_be_bytes());
    }
}

/// The receipt of `recipe`, with [9; 32] for a digest of exactly what the
/// format says it covers.
fn receipt(recipe: &Recipe) -> Vec<u8> {
    let wide = recipe.wide().unwrap();
    let kind = match wide {
        Wide::Admit(_) => 26,
        Wide::RetainedQos0(_) => 27,
        Wide::Will(_) => 28,
    };
    let targets = wide.message().targets.as_bytes();
    let covered = [
        b"mqttiumd-wide-targets-v1\0".as_slice(),
        &[kind, 0, 0, 4, 1],
        targets,
    ]
    .concat();
    let sha256 = |parts: &[&[u8]]| {
        assert!(parts.concat() == covered);
        [9; 32]
    };
    recipe.wide_receipt(sha256).unwrap().unwrap()
}

const HEADER: usize = 7;
/// Where the message begins in each kind.
const ADMIT_MESSAGE: usize = HEADER + 96 + 8 + 8 + 2 + 8 + 8 + 1 + 1;
const QOS0_MESSAGE: usize = HEADER + 96 + 40;
const WILL_MESSAGE: usize = HEADER + 96 + 8 + 8 + 1;
/// Where its fields are in the message of the examples.
const TOPIC: usize = 2;
const LENGTH: usize = TOPIC + 3 + 32;
const COSTS: usize = LENGTH + 8;
const COUNT: usize = COSTS + 32;
const TARGETS: usize = COUNT + 4;

/// The message of the examples, written from the layout.
fn message_bytes(out: &mut Vec<u8>, references: u64, exchanges: u64, second_flags: u8) {
    out.extend_from_slice(&[0, 3, b'a', b'/', b'b']);
    numbers(out, &[1, 2, 3, 7, 5]);
    numbers(out, &[5, references, exchanges, 1]);
    out.extend_from_slice(&[0, 0, 4, 1]);
    for index in 0..1_025 {
        numbers(out, &[100 + index, 9]);
        out.push(if index == 1 { second_flags } else { 0 });
    }
}

#[test]
fn each_kind_has_the_bytes_of_its_layout() {
    let mut bytes = b"MQDR\0\x01\x1a".to_vec();
    numbers(&mut bytes, &[1, 2, 3, 4, 1, 2, 3, 5, 1, 2, 3, 6]);
    numbers(&mut bytes, &[8, 10]);
    bytes.extend_from_slice(&[0, 11]);
    numbers(&mut bytes, &[12, 13]);
    bytes.extend_from_slice(&[2, 1]);
    message_bytes(&mut bytes, 1_026, 1, 0b110);
    assert_eq!(encode(&Recipe::WideAdmit(admit())), bytes);
    let admit_bytes = bytes;

    let mut bytes = b"MQDR\0\x01\x1b".to_vec();
    numbers(&mut bytes, &[1, 2, 3, 4, 1, 2, 3, 5, 1, 2, 3, 6]);
    numbers(&mut bytes, &[8, 10, 14, 15, 13]);
    message_bytes(&mut bytes, 1_026, 0, 0b100);
    assert_eq!(encode(&Recipe::WideRetainedQos0(qos0())), bytes);

    let mut bytes = b"MQDR\0\x01\x1c".to_vec();
    numbers(&mut bytes, &[1, 2, 3, 4, 1, 2, 3, 3, 16, 1, 2, 3, 6]);
    numbers(&mut bytes, &[13]);
    bytes.push(0);
    message_bytes(&mut bytes, 1_025, 0, 0b001);
    assert_eq!(encode(&Recipe::WideWill(will())), bytes);

    // Kind 13 around kind 26, and kind 23 around both.
    let mut bytes = b"MQDR\0\x01\x0d".to_vec();
    bytes.extend_from_slice(&(admit_bytes.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&admit_bytes);
    bytes.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 100, 0, 0, 0, 2]);
    let timed = expiring(ExpiringAdmission::WideQos12(admit()));
    assert_eq!(encode(&timed), bytes);
    let timed_bytes = bytes;

    let mut bytes = b"MQDR\0\x01\x17".to_vec();
    bytes.extend_from_slice(&[0, 0, 0, 4, 0x02, 0, 1, b'x']);
    bytes.extend_from_slice(&(timed_bytes.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&timed_bytes);
    assert_eq!(encode(&annotated(timed)), bytes);
}

/// Every form a wide publication can take.
fn forms() -> Vec<Recipe> {
    vec![
        Recipe::WideAdmit(admit()),
        Recipe::WideRetainedQos0(qos0()),
        Recipe::WideWill(will()),
        expiring(ExpiringAdmission::WideQos12(admit())),
        expiring(ExpiringAdmission::WideQos0(qos0())),
        annotated(Recipe::WideAdmit(admit())),
        annotated(Recipe::WideRetainedQos0(qos0())),
        annotated(expiring(ExpiringAdmission::WideQos12(admit()))),
        annotated(expiring(ExpiringAdmission::WideQos0(qos0()))),
    ]
}

#[test]
fn no_part_of_an_encoding_and_nothing_longer_is_one() {
    for recipe in forms() {
        let bytes = encode(&recipe);
        for cut in 0..bytes.len() {
            assert!(decode(&bytes[..cut]).is_err(), "accepted prefix {cut}");
        }
        let mut longer = bytes;
        longer.push(0);
        assert_eq!(decode(&longer), Err(RecipeError::TrailingBytes));
    }
}

#[test]
fn a_form_keeps_its_operation_and_its_receipt_class() {
    for recipe in forms() {
        assert_eq!(recipe.operation(), operation(4));
        let class = if matches!(recipe, Recipe::WideWill(_)) {
            ReceiptClass::Control
        } else {
            ReceiptClass::Business
        };
        assert_eq!(ReceiptClass::of(&recipe), class);
    }
}

struct Random(u64);
impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1);
        self.0 >> 33
    }
    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
    fn message(&mut self, qos: Qos, retain: bool, exchanges: u64) -> WideMessage {
        let mut session = self.next();
        let list: Vec<WideTarget> = (0..MIN_WIDE_TARGETS as u64 + self.below(500))
            .map(|_| {
                session += 1 + self.below(1 << 40);
                WideTarget {
                    session: SessionId::new(session),
                    session_revision: Revision::new(self.next()),
                    effective_qos: Qos::from_wire(self.below(3) as u8).unwrap().min(qos),
                    retain: retain && self.below(2) == 0,
                }
            })
            .collect();
        let length = PayloadBytes::new(self.below(3) * 1_000);
        let topic = vec![b'a' + self.below(26) as u8; 1 + self.below(1_000) as usize];
        WideMessage {
            topic: text(&topic),
            payload: PayloadRef {
                id: PayloadId::new(INCARNATION, EPOCH, OWNER, PayloadSeq::new(self.next())),
                length,
            },
            costs: Costs {
                payload_bytes: length,
                references: References::new(
                    list.len() as u64 + u64::from(retain && length != PayloadBytes::ZERO),
                ),
                exchange_slots: ExchangeSlots::new(exchanges),
                receipt_slots: ReceiptSlots::new(1),
            },
            targets: WideTargets::pack(list).unwrap(),
        }
    }
    fn recipe(&mut self) -> Recipe {
        let retain = self.below(2) == 0;
        let qos = [Qos::AtLeastOnce, Qos::ExactlyOnce][self.below(2) as usize];
        let timed = self.below(2) == 0;
        let inner = match self.below(3) {
            0 => {
                let value = WideAdmit {
                    operation: operation(self.next()),
                    qos,
                    retain,
                    message: self.message(qos, retain, u64::from(qos == Qos::ExactlyOnce)),
                    ..admit()
                };
                if timed {
                    expiring(ExpiringAdmission::WideQos12(value))
                } else {
                    Recipe::WideAdmit(value)
                }
            }
            1 => {
                let value = WideRetainedQos0 {
                    ingress_order: 1 + self.next(),
                    message: self.message(Qos::AtMostOnce, true, 0),
                    ..qos0()
                };
                if timed {
                    expiring(ExpiringAdmission::WideQos0(value))
                } else {
                    Recipe::WideRetainedQos0(value)
                }
            }
            _ => {
                return Recipe::WideWill(WideWill {
                    retain,
                    message: self.message(Qos::ExactlyOnce, retain, 0),
                    ..will()
                });
            }
        };
        if self.below(2) == 0 {
            annotated(inner)
        } else {
            inner
        }
    }
}

#[test]
fn generated_recipes_round_trip() {
    let mut random = Random(0x9e37_79b9);
    for _ in 0..200 {
        let recipe = random.recipe();
        let bytes = encode(&recipe);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, recipe);
        let frozen = FrozenRecipe::freeze(decoded).unwrap();
        assert_eq!(frozen.to_canonical_bytes(), bytes);
        assert_eq!(&*frozen.canonical_arc(), bytes);
        assert_eq!(frozen.canonical_len(), bytes.len());
    }
}

#[test]
fn a_packed_list_gives_back_its_targets() {
    let list: Vec<WideTarget> = targets(2_000, (Qos::ExactlyOnce, true)).collect();
    let packed = WideTargets::pack(list.iter().copied()).unwrap();
    assert_eq!(packed.len(), 2_000);
    assert_eq!(packed.as_bytes().len(), 2_000 * 17);
    assert!(packed.iter().eq(list.iter().copied()));
    assert_eq!(packed.get(1), Some(list[1]));
    assert_eq!(packed.get(2_000), None);
}

/// A session has a target for its own subscriptions and one for each group that
/// chose it, even all alike: each is a copy of its own.
#[test]
fn a_session_may_come_several_times_in_a_row() {
    let mut list: Vec<WideTarget> = targets(1_025, (Qos::ExactlyOnce, true)).collect();
    list.splice(1..2, [list[1]; 3]);
    list[2].effective_qos = Qos::AtLeastOnce;
    let packed = WideTargets::pack(list.iter().copied()).unwrap();
    assert!(packed.iter().eq(list.iter().copied()));
}

#[test]
fn a_list_outside_its_bounds_or_its_order_cannot_be_packed() {
    let plain = (Qos::AtMostOnce, false);
    assert_eq!(
        WideTargets::pack(targets(1_024, plain)),
        Err(RecipeError::InvalidField("noncanonical_wide_targets"))
    );
    assert!(WideTargets::pack(targets(FORMAT_MAX_TARGETS, plain)).is_ok());
    assert_eq!(
        WideTargets::pack(targets(FORMAT_MAX_TARGETS + 1, plain)),
        Err(RecipeError::TooManyTargets {
            count: FORMAT_MAX_TARGETS + 1,
            max: FORMAT_MAX_TARGETS
        })
    );
    assert_eq!(
        WideTargets::pack(targets(1_025, plain).chain(targets(1, plain))),
        Err(RecipeError::InvalidField("wide_target_order"))
    );
}

/// The refusal of `recipe` once `bytes` are written over its encoding at `at`.
fn refusal(recipe: &Recipe, at: usize, bytes: &[u8]) -> RecipeError {
    let mut encoded = encode(recipe);
    encoded[at..at + bytes.len()].copy_from_slice(bytes);
    decode(&encoded).unwrap_err()
}

#[test]
fn the_message_of_each_kind_is_refused_for_the_same_reasons() {
    let field = RecipeError::InvalidField;
    for (recipe, message) in [
        (Recipe::WideAdmit(admit()), ADMIT_MESSAGE),
        (Recipe::WideRetainedQos0(qos0()), QOS0_MESSAGE),
        (Recipe::WideWill(will()), WILL_MESSAGE),
    ] {
        for (at, bytes, expected) in [
            (TOPIC, b"a/+".as_slice(), field("topic_name")),
            (TOPIC, b"a/#", field("topic_name")),
            (TOPIC, b"a\0b", field("topic_name")),
            (TOPIC, b"a/\xff", field("topic_name")),
            // The payload and its cost differ.
            (LENGTH + 7, &[6], field("wide_costs")),
            (COSTS + 7, &[6], field("wide_costs")),
            (COSTS + 15, &[3], field("wide_costs")),
            (COSTS + 23, &[2], field("wide_costs")),
            (COSTS + 31, &[0], field("wide_costs")),
            (COSTS + 31, &[2], field("wide_costs")),
            // 1,024 targets belong to the other kinds.
            (COUNT, &[0, 0, 4, 0], field("noncanonical_wide_targets")),
            (COUNT, &[0, 0, 0, 0], field("noncanonical_wide_targets")),
            // The count is refused, or found not to be there, before any
            // room is made for it.
            (
                COUNT,
                &1_000_001u32.to_be_bytes(),
                RecipeError::TooManyTargets {
                    count: 1_000_001,
                    max: 1_000_000,
                },
            ),
            (COUNT, &1_000_000u32.to_be_bytes(), RecipeError::Truncated),
            // The third session comes before the second.
            (TARGETS + 2 * 17 + 7, &[99], field("wide_target_order")),
            (TARGETS + 16, &[0b011], field("wide_target_flags")),
            (TARGETS + 16, &[0b1000], field("wide_target_flags")),
            (TARGETS + 16, &[0b1000_0000], field("wide_target_flags")),
        ] {
            assert_eq!(refusal(&recipe, message + at, bytes), expected);
        }
        let bytes = encode(&recipe);
        assert_eq!(
            Recipe::decode_up_to(LAST_KIND, &bytes, 1_024, MAX_TOPIC),
            Err(RecipeError::TooManyTargets {
                count: 1_025,
                max: 1_024
            })
        );
        assert_eq!(
            Recipe::decode_up_to(LAST_KIND, &bytes, 1_025, 2),
            Err(RecipeError::TopicTooLong(3))
        );
        let mut without_topic = bytes;
        without_topic.splice(message..message + 5, [0, 0]);
        assert_eq!(decode(&without_topic), Err(field("topic_name")));
    }
}

#[test]
fn a_reader_that_does_not_know_the_kinds_refuses_them_within_a_wrapper_too() {
    use ExpiringAdmission::{WideQos0, WideQos12};
    for (recipe, kind) in [
        (Recipe::WideAdmit(admit()), 26),
        (Recipe::WideRetainedQos0(qos0()), 27),
        (Recipe::WideWill(will()), 28),
        (expiring(WideQos12(admit())), 26),
        (expiring(WideQos0(qos0())), 27),
        (annotated(Recipe::WideAdmit(admit())), 26),
        (annotated(Recipe::WideRetainedQos0(qos0())), 27),
        (annotated(expiring(WideQos12(admit()))), 26),
        (annotated(expiring(WideQos0(qos0()))), 27),
    ] {
        assert!(recipe.is_wide());
        assert_eq!(
            Recipe::decode_canonical(&encode(&recipe), FORMAT_MAX_TARGETS, MAX_TOPIC),
            Err(RecipeError::UnknownKind(kind))
        );
    }
}

#[test]
fn an_admission_is_refused_outside_its_domain() {
    let field = RecipeError::InvalidField;
    let recipe = Recipe::WideAdmit(admit());
    let packet_id = HEADER + 96 + 16;
    let qos = ADMIT_MESSAGE - 2;
    for (at, bytes, expected) in [
        (packet_id, [0, 0].as_slice(), field("packet_id")),
        (qos, &[0], field("wide_admit_qos")),
        (qos, &[3], field("qos")),
        // The second target is at QoS 2.
        (qos, &[1], field("effective_qos")),
        (qos + 1, &[2], field("retain")),
        // The second target has RETAIN.
        (qos + 1, &[0], field("final_retain")),
    ] {
        assert_eq!(refusal(&recipe, at, bytes), expected);
    }
    let mut foreign = admit();
    foreign.source.exchange.session = SessionId::new(9);
    assert_eq!(
        FrozenRecipe::freeze(Recipe::WideAdmit(foreign)),
        Err(RecipeError::ForeignExchange)
    );
}

/// Only an admission at QoS 2 opens an exchange.
#[test]
fn the_exchange_of_a_publication_is_counted_once_and_only_at_qos2() {
    let costs = Err(RecipeError::InvalidField("wide_costs"));
    for (qos, exchanges, expected) in [
        (Qos::ExactlyOnce, 1, Ok(())),
        (Qos::ExactlyOnce, 0, costs),
        (Qos::AtLeastOnce, 0, Ok(())),
        (Qos::AtLeastOnce, 1, costs),
    ] {
        let message = message((qos, true), true, exchanges);
        let value = WideAdmit {
            qos,
            message,
            ..admit()
        };
        assert_eq!(Recipe::WideAdmit(value).check(), expected);
    }
    let mut value = qos0();
    value.message.costs.exchange_slots = ExchangeSlots::new(1);
    assert_eq!(Recipe::WideRetainedQos0(value).check(), costs);
    let mut value = will();
    value.message.costs.exchange_slots = ExchangeSlots::new(1);
    assert_eq!(Recipe::WideWill(value).check(), costs);
}

#[test]
fn a_payload_is_no_longer_than_the_format_allows() {
    let costs = Err(RecipeError::InvalidField("wide_costs"));
    for (length, expected) in [
        (FORMAT_MAX_PAYLOAD_BYTES, Ok(())),
        (FORMAT_MAX_PAYLOAD_BYTES + 1, costs),
    ] {
        let length = PayloadBytes::new(length);
        let (mut admit, mut qos0) = (admit(), qos0());
        for message in [&mut admit.message, &mut qos0.message] {
            message.payload.length = length;
            message.costs.payload_bytes = length;
        }
        assert_eq!(Recipe::WideAdmit(admit).check(), expected);
        assert_eq!(Recipe::WideRetainedQos0(qos0).check(), expected);
    }
}

#[test]
fn a_retained_qos0_publication_is_refused_outside_its_domain() {
    let field = RecipeError::InvalidField;
    let recipe = Recipe::WideRetainedQos0(qos0());
    assert_eq!(
        refusal(&recipe, QOS0_MESSAGE - 16, &[0; 8]),
        field("ingress_order")
    );
    assert_eq!(
        refusal(&recipe, QOS0_MESSAGE + TARGETS + 16, &[0b101]),
        field("effective_qos")
    );
}

#[test]
fn a_will_is_refused_outside_its_domain() {
    let field = RecipeError::InvalidField;
    let recipe = Recipe::WideWill(will());
    assert_eq!(refusal(&recipe, WILL_MESSAGE - 1, &[2]), field("retain"));
    assert_eq!(
        refusal(&recipe, WILL_MESSAGE + TARGETS + 16, &[0b100]),
        field("final_retain")
    );
    let with = |topic: usize, payload: u64| {
        let mut value = will();
        value.message.topic = text(&vec![b'a'; topic]);
        value.message.payload.length = PayloadBytes::new(payload);
        value.message.costs.payload_bytes = PayloadBytes::new(payload);
        Recipe::WideWill(value)
    };
    let widest = with(MAX_TOPIC, 65_535);
    assert_eq!(decode(&encode(&widest)), Ok(widest));
    assert_eq!(with(65_536, 1).check(), Err(field("will_topic")));
    assert_eq!(with(1, 65_536).check(), Err(field("will_payload")));
    let long = encode(&with(MAX_TOPIC + 1, 1));
    assert_eq!(decode(&long), Err(RecipeError::TopicTooLong(MAX_TOPIC + 1)));
}

#[test]
fn an_empty_retained_payload_is_not_referred_to() {
    let mut value = qos0();
    value.message.payload.length = PayloadBytes::ZERO;
    value.message.costs.payload_bytes = PayloadBytes::ZERO;
    value.message.costs.references = References::new(1_025);
    let recipe = Recipe::WideRetainedQos0(value);
    assert_eq!(decode(&encode(&recipe)), Ok(recipe));
}

#[test]
fn a_will_has_neither_expiry_nor_properties() {
    let will = Recipe::WideWill(will());
    assert_eq!(
        annotated(Recipe::WideWill(self::will())).check(),
        Err(RecipeError::InvalidField(
            "annotated_publication_inner_kind"
        ))
    );
    let nested = encode(&will);
    let mut timed = b"MQDR\0\x01\x0d".to_vec();
    timed.extend_from_slice(&(nested.len() as u32).to_be_bytes());
    timed.extend_from_slice(&nested);
    timed.extend_from_slice(&[7; 44]);
    assert_eq!(
        decode(&timed),
        Err(RecipeError::InvalidField("message_expiry_nested_kind"))
    );
    let mut with_properties = b"MQDR\0\x01\x17\0\0\0\x04\x02\0\x01x".to_vec();
    with_properties.extend_from_slice(&(nested.len() as u32).to_be_bytes());
    with_properties.extend_from_slice(&nested);
    assert_eq!(
        decode(&with_properties),
        Err(RecipeError::InvalidField(
            "annotated_publication_inner_kind"
        ))
    );
}

/// The longest wide recipe takes no more than the length a store reads it
/// with.
#[test]
fn the_longest_recipe_is_within_the_canonical_length() {
    let mut value = admit();
    value.message.topic = text(&[b'a'; MAX_TOPIC]);
    const PAIRS: usize = 64;
    // Its identifier and its two lengths, its name, its value.
    let pair = MAX_PROPERTY_BYTES / PAIRS;
    let recipe = Recipe::AnnotatedPublication(AnnotatedPublication {
        inner: Box::new(expiring(ExpiringAdmission::WideQos12(value))),
        properties: Arc::new(PublishProperties {
            user_properties: UserProperties::from_pairs(
                (0..PAIRS).map(|_| (text(b"n"), text(&vec![b'v'; pair - 6]))),
            )
            .unwrap(),
            ..PublishProperties::default()
        }),
    });
    let length = encode(&recipe).len();
    assert!(length <= Recipe::max_canonical_len(1_025, MAX_TOPIC));
    // Its receipt lists none of the receivers, of 17 bytes each.
    assert!(length - 1_025 * 17 <= recipe.receipt_most());
}

#[test]
fn a_receipt_holds_the_recipe_without_its_targets() {
    use ExpiringAdmission::{WideQos0, WideQos12};
    let exchange = WideSource::Exchange(admit().source.exchange);
    let bare = |inner: Recipe| encode(&inner)[6..].to_vec();
    let expiry = [100u64.to_be_bytes().as_slice(), &2u32.to_be_bytes()].concat();
    let mut properties = Vec::new();
    let annotation = annotated(Recipe::WideAdmit(admit()));
    let annotation = annotation.properties().unwrap();
    annotation.encode_canonical(&mut properties).unwrap();
    let properties_len = (properties.len() as u32).to_be_bytes();
    let properties = [properties_len.as_slice(), &properties].concat();
    for (recipe, wrappers, before, inner, source) in [
        (
            Recipe::WideAdmit(admit()),
            0,
            Vec::new(),
            bare(Recipe::WideAdmit(admit())),
            exchange,
        ),
        (
            Recipe::WideRetainedQos0(qos0()),
            0,
            Vec::new(),
            bare(Recipe::WideRetainedQos0(qos0())),
            WideSource::RetainedQos0,
        ),
        (
            Recipe::WideWill(will()),
            0,
            Vec::new(),
            bare(Recipe::WideWill(will())),
            WideSource::Will(operation(3)),
        ),
        (
            annotated(Recipe::WideRetainedQos0(qos0())),
            1,
            properties.clone(),
            bare(Recipe::WideRetainedQos0(qos0())),
            WideSource::RetainedQos0,
        ),
        (
            expiring(WideQos0(qos0())),
            2,
            expiry.clone(),
            bare(Recipe::WideRetainedQos0(qos0())),
            WideSource::RetainedQos0,
        ),
        (
            annotated(expiring(WideQos12(admit()))),
            3,
            [properties, expiry].concat(),
            bare(Recipe::WideAdmit(admit())),
            exchange,
        ),
    ] {
        let without_targets = &inner[..inner.len() - 1_025 * 17];
        let expected = [
            b"MQDD\0\x01".as_slice(),
            &[wrappers],
            &before,
            without_targets,
            &[9; 32],
        ]
        .concat();
        let bytes = receipt(&recipe);
        assert_eq!(bytes, expected);
        assert!(WideReceipt::begins(&bytes) && !WideReceipt::begins(&encode(&recipe)));
        assert_eq!(
            WideReceipt::decode(&bytes, 3),
            Ok(WideReceipt {
                operation: operation(4),
                publication: publication(6),
                payload: message((Qos::AtMostOnce, false), false, 0).payload.id,
                source,
            })
        );
        assert_eq!(
            WideReceipt::decode(&bytes, 2),
            Err(RecipeError::TopicTooLong(3))
        );
        for len in 0..bytes.len() {
            assert!(WideReceipt::decode(&bytes[..len], 3).is_err(), "{len}");
        }
        let longer = [&*bytes, &[0]].concat();
        assert_eq!(
            WideReceipt::decode(&longer, 3),
            Err(RecipeError::TrailingBytes)
        );
    }
    let narrow = Recipe::ReplayPage(mqttiumd_contract::replay_page::ReplayPage {
        operation: operation(1),
        session: SessionId::new(1),
        session_revision: Revision::new(1),
        cutoff: Revision::new(1),
        change: 0,
        first_publication: publication(1),
        limit: 1,
        observed: self::expiry().observed,
    });
    assert_eq!(narrow.wide_receipt(|_| unreachable!()), Ok(None));
}

/// The identifiers of the receivers are not in the receipt: its digest is that of
/// the receivers with theirs.
#[test]
fn a_receipt_says_that_the_receivers_have_identifiers() {
    let identified = |inner: Recipe, id: u32| {
        let ids = vec![(1_024, SubscriptionId::new(id).unwrap())];
        Recipe::WithIdentifiers(WithIdentifiers {
            inner: Box::new(inner),
            identifiers: ReceiverIds::new(ids).unwrap().unwrap(),
        })
    };
    let forms: [(fn() -> Recipe, u8); 3] = [
        (|| Recipe::WideAdmit(admit()), 4),
        (|| Recipe::WideWill(will()), 4),
        (
            || annotated(expiring(ExpiringAdmission::WideQos0(qos0()))),
            7,
        ),
    ];
    for (inner, wrappers) in forms {
        let recipe = identified(inner(), 5);
        assert_eq!(decode(&encode(&recipe)).as_ref(), Ok(&recipe));
        assert_eq!(ReceiptClass::of(&recipe), ReceiptClass::of(&inner()));
        let hashed = std::cell::RefCell::new(Vec::new());
        let receipt = |recipe: &Recipe| {
            let sha256 = |parts: &[&[u8]]| {
                *hashed.borrow_mut() = parts.concat();
                [9; 32]
            };
            recipe.wide_receipt(sha256).unwrap().unwrap()
        };
        let alone = (receipt(&inner()), hashed.take());
        let with = (receipt(&recipe), hashed.take());
        let mut expected = alone.0.clone();
        expected[6] = wrappers;
        assert_eq!(with.0, expected);
        assert!(with.0.len() <= recipe.receipt_most());
        let ids = [0, 0, 0, 1, 0, 0, 4, 0, 0, 2, 0x0b, 5];
        assert_eq!(with.1, [alone.1.as_slice(), &ids].concat());
        let read = |bytes: &[u8]| WideReceipt::decode(bytes, MAX_TOPIC);
        assert_eq!(read(&with.0), read(&alone.0));
        assert!(read(&with.0).is_ok());
    }
}

#[test]
fn a_damaged_receipt_of_a_wide_publication_is_refused() {
    let field = RecipeError::InvalidField;
    let costs = ADMIT_MESSAGE + 2 + 3 + 32 + 8;
    let admit = receipt(&Recipe::WideAdmit(admit()));
    let qos0 = receipt(&Recipe::WideRetainedQos0(qos0()));
    let will = receipt(&Recipe::WideWill(will()));
    // The kind of a receipt without a wrapper follows its seventh byte.
    let kind = HEADER;
    for (bytes, at, with, expected) in [
        (&admit, 3, b"R".as_slice(), RecipeError::BadMagic),
        (&admit, 5, &[2], RecipeError::UnknownFormat(2)),
        (&admit, 6, &[8], field("wide_receipt_wrappers")),
        (&admit, kind, &[25], RecipeError::UnknownKind(25)),
        (&admit, kind, &[29], RecipeError::UnknownKind(29)),
        (&admit, ADMIT_MESSAGE + 1 - 2, &[0], field("wide_admit_qos")),
        (&admit, ADMIT_MESSAGE + 1 - 1, &[2], field("retain")),
        (&admit, ADMIT_MESSAGE + 1 + 2, b"+", field("topic_name")),
        // One reference less than there are targets and a retained value.
        (&admit, costs + 1 + 15, &[1], field("wide_costs")),
        (&admit, costs + 1 + 23, &[0], field("wide_costs")),
        // 1,024 targets.
        (
            &admit,
            costs + 1 + 32,
            &[0, 0, 4, 0],
            field("noncanonical_wide_targets"),
        ),
        (&qos0, QOS0_MESSAGE + 1 - 9, &[0], field("ingress_order")),
        (&will, will.len() - 37, &[2], field("wide_costs")),
    ] {
        let mut bytes = bytes.clone();
        bytes[at..at + with.len()].copy_from_slice(with);
        assert_eq!(WideReceipt::decode(&bytes, 3), Err(expected), "{at}");
    }
    // A Will has neither properties nor an expiry of its own.
    let mut wrapped = will;
    wrapped.splice(6..7, [[2].as_slice(), &[0; 8], &[0, 0, 0, 1]].concat());
    assert_eq!(
        WideReceipt::decode(&wrapped, 3),
        Err(RecipeError::UnknownKind(28))
    );
}
