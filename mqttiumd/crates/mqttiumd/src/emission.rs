//! The payload of a PUBLISH emission moves into its wire frame instead of
//! being shared with it: the effect is dropped once the frame is queued, so
//! a second reference would only be counted up and down again. A frame the
//! transport refuses comes back whole (`TrySendError` hands it back), and
//! the effect gets its payload back from it, as it was offered.

use std::sync::Arc;

use mqttiumd_contract::command::DeliveryCause;
use mqttiumd_contract::effects::{Effect, OwnedEffect};
use mqttiumd_contract::ids::{ConnectionKey, DeliveryId, EffectId, OperationId, OutboundPacketId};
use mqttiumd_contract::live::{LiveFrame, Qos0Frame};
use mqttiumd_contract::message_expiry::MessageExpiry;
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::properties::PublishProperties;

/// What a frame takes of its emission, and gives back if it is refused.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Taken {
    /// The payload segment, `None` for an empty payload (the encoder's
    /// convention).
    pub(crate) payload: Option<SharedBytes>,
    /// The live message, with what it holds of the memory.
    pub(crate) live: Option<LiveFrame>,
}

/// A refused frame gives back what it took.
impl From<crate::net::Write> for Taken {
    fn from(frame: crate::net::Write) -> Self {
        Self {
            payload: frame.payload,
            live: frame.live,
        }
    }
}

/// An `EmitQos0` or `EmitPublish` whose payload is on its way to the wire.
pub(crate) struct Lent {
    id: EffectId,
    rest: Rest,
    /// An empty payload travels as no segment at all: it stays here.
    empty: Option<SharedBytes>,
}

/// Every field of the emission that its frame does not take.
enum Rest {
    Qos0 {
        connection: ConnectionKey,
        /// None: it left with the frame.
        stored: Option<Qos0Frame>,
        cause: DeliveryCause,
        retain: bool,
        expiry: Option<Box<MessageExpiry>>,
        properties: Option<Arc<PublishProperties>>,
        topic: SharedBytes,
    },
    Publish {
        connection: ConnectionKey,
        delivery: DeliveryId,
        cause: DeliveryCause,
        qos: Qos,
        packet_id: OutboundPacketId,
        claim: OperationId,
        topic: SharedBytes,
        dup: bool,
        retain: bool,
        expiry: Option<Box<MessageExpiry>>,
        properties: Option<Arc<PublishProperties>>,
        report: bool,
    },
}

impl Lent {
    /// Takes out of an emission what its frame takes. Any other effect comes
    /// back unchanged.
    #[expect(
        clippy::result_large_err,
        reason = "an effect that is not an emission is handed back by value"
    )]
    pub(crate) fn take(effect: OwnedEffect) -> Result<(Self, Taken), OwnedEffect> {
        let (id, effect) = effect.into_parts();
        let (rest, payload, live) = match effect {
            Effect::EmitQos0 {
                connection,
                frame,
                cause,
                retain,
                expiry,
                properties,
                topic,
                payload,
            } => {
                let (stored, live) = match frame {
                    Qos0Frame::Live(live) => (None, Some(live)),
                    stored @ Qos0Frame::Stored { .. } => (Some(stored), None),
                };
                let rest = Rest::Qos0 {
                    connection,
                    stored,
                    cause,
                    retain,
                    expiry,
                    properties,
                    topic,
                };
                (rest, payload, live)
            }
            Effect::EmitPublish {
                connection,
                delivery,
                cause,
                qos,
                packet_id,
                claim,
                topic,
                payload,
                dup,
                retain,
                expiry,
                properties,
                report,
            } => (
                Rest::Publish {
                    connection,
                    delivery,
                    cause,
                    qos,
                    packet_id,
                    claim,
                    topic,
                    dup,
                    retain,
                    expiry,
                    properties,
                    report,
                },
                payload,
                None,
            ),
            other => return Err(OwnedEffect::new(id, other)),
        };
        let (empty, payload) = if payload.is_empty() {
            (Some(payload), None)
        } else {
            (None, Some(payload))
        };
        Ok((Self { id, rest, empty }, Taken { payload, live }))
    }

    /// The effect as it was offered, given what its refused frame took.
    ///
    /// # Panics
    ///
    /// When the frame lost what it was given: a refused frame comes
    /// back as it was sent (only the planted faults of the transport's own
    /// tests rewrite a frame before it is refused).
    pub(crate) fn restore(self, taken: Taken) -> OwnedEffect {
        let live = taken.live.map(Qos0Frame::Live);
        let Some(payload) = self.empty.or(taken.payload) else {
            panic!("a refused frame comes back with its payload");
        };
        let effect = match self.rest {
            Rest::Qos0 {
                connection,
                stored,
                cause,
                retain,
                expiry,
                properties,
                topic,
            } => Effect::EmitQos0 {
                connection,
                frame: match stored.or(live) {
                    Some(frame) => frame,
                    None => panic!("a refused frame comes back with its message"),
                },
                cause,
                retain,
                expiry,
                properties,
                topic,
                payload,
            },
            Rest::Publish {
                connection,
                delivery,
                cause,
                qos,
                packet_id,
                claim,
                topic,
                dup,
                retain,
                expiry,
                properties,
                report,
            } => Effect::EmitPublish {
                connection,
                delivery,
                cause,
                qos,
                packet_id,
                claim,
                topic,
                payload,
                dup,
                retain,
                expiry,
                properties,
                report,
            },
        };
        OwnedEffect::new(self.id, effect)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mqttiumd_contract::ids::{
        ConnectionGeneration, ContinuationId, EffectSeq, LogicalOwnerId, RunEpoch, SessionId,
    };

    fn id(sequence: u64) -> EffectId {
        EffectId {
            epoch: RunEpoch::new(1),
            owner: LogicalOwnerId::new(0),
            sequence: EffectSeq::new(sequence),
        }
    }

    fn bytes(content: &[u8]) -> SharedBytes {
        SharedBytes::copy_from(content, 64).expect("small")
    }

    fn qos0(payload: &[u8]) -> OwnedEffect {
        let connection = ConnectionKey {
            session: SessionId::new(3),
            generation: ConnectionGeneration::new(4),
        };
        OwnedEffect::new(
            id(7),
            Effect::EmitQos0 {
                connection,
                frame: Qos0Frame::Live(LiveFrame::Whole {
                    publication: mqttiumd_contract::pubsub::VolatilePublicationId {
                        source: connection,
                        ingress_order: 5,
                    },
                    bytes: 500,
                }),
                cause: DeliveryCause::RetainedReplay,
                retain: true,
                expiry: None,
                properties: None,
                topic: bytes(b"t/1"),
                payload: bytes(payload),
            },
        )
    }

    /// A QoS 2 emission whose every field differs from its default: DUP and
    /// RETAIN set, an expiry and properties present.
    fn publish(payload: &[u8]) -> OwnedEffect {
        let (incarnation, epoch, owner) = (
            mqttiumd_contract::ids::StoreIncarnation::new(2),
            RunEpoch::new(3),
            LogicalOwnerId::new(4),
        );
        OwnedEffect::new(
            id(11),
            Effect::EmitPublish {
                connection: ConnectionKey {
                    session: SessionId::new(5),
                    generation: ConnectionGeneration::new(6),
                },
                delivery: DeliveryId {
                    publication: mqttiumd_contract::ids::PublicationId::new(
                        incarnation,
                        epoch,
                        owner,
                        mqttiumd_contract::ids::PublicationSeq::new(7),
                    ),
                    index: 8,
                },
                cause: DeliveryCause::RetainedReplay,
                qos: Qos::ExactlyOnce,
                packet_id: OutboundPacketId::new(9).expect("non-zero"),
                claim: OperationId::new(
                    incarnation,
                    epoch,
                    owner,
                    mqttiumd_contract::ids::OperationSeq::new(10),
                ),
                topic: bytes(b"t/2"),
                payload: bytes(payload),
                dup: true,
                retain: true,
                expiry: Some(Box::new(MessageExpiry {
                    observed: mqttiumd_contract::message_expiry::MessageTime { logical: 13 },
                    interval: 14,
                })),
                properties: Some(Arc::new(PublishProperties {
                    payload_format_indicator: Some(1),
                    content_type: Some(bytes(b"text/plain")),
                    response_topic: Some(bytes(b"r/1")),
                    correlation_data: Some(bytes(b"c")),
                    user_properties: mqttiumd_contract::properties::UserProperties::from_pairs([(
                        bytes(b"k"),
                        bytes(b"v"),
                    )])
                    .unwrap(),
                    subscription_ids: None,
                })),
                report: true,
            },
        )
    }

    /// The whole effect, its identity included, comes back from the
    /// segment of its refused frame, with an empty payload (no segment) and
    /// with a non-empty one.
    #[test]
    fn a_refused_frame_gives_the_emission_back_as_it_was_offered() {
        for make in [qos0 as fn(&[u8]) -> OwnedEffect, publish] {
            for payload in [&b"payload"[..], &b""[..]] {
                let Ok((lent, taken)) = Lent::take(make(payload)) else {
                    panic!("an emission");
                };
                assert_eq!(
                    taken.payload.as_ref().map(SharedBytes::as_slice),
                    (!payload.is_empty()).then_some(payload)
                );
                assert_eq!(lent.restore(taken), make(payload));
            }
        }
    }

    #[test]
    fn any_other_effect_comes_back_unchanged() {
        let other = OwnedEffect::new(
            id(8),
            Effect::Continue {
                continuation: ContinuationId::new(9),
            },
        );
        let Err(back) = Lent::take(other) else {
            panic!("not an emission");
        };
        assert!(matches!(back.effect(), Effect::Continue { .. }));
    }
}
