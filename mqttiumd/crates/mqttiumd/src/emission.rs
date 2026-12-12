//! The payload of a PUBLISH emission moves into its wire frame instead of
//! being shared with it: the effect is dropped once the frame is queued, so
//! a second reference would only be counted up and down again. A frame the
//! transport refuses comes back whole (`TrySendError` hands it back), and
//! the effect gets its payload back from it, as it was offered.

use std::sync::Arc;

use mqttiumd_contract::command::DeliveryCause;
use mqttiumd_contract::effects::{Effect, OwnedEffect};
use mqttiumd_contract::ids::{ConnectionKey, DeliveryId, EffectId, OperationId, OutboundPacketId};
use mqttiumd_contract::message_expiry::MessageExpiry;
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::properties::PublishProperties;
use mqttiumd_contract::pubsub::Qos0Origin;

/// An `EmitQos0` or `EmitPublish` whose payload is on its way to the wire.
pub(crate) struct Lent {
    id: EffectId,
    rest: Rest,
    /// An empty payload travels as no segment at all: it stays here.
    empty: Option<SharedBytes>,
}

/// Every field of the emission but its payload.
enum Rest {
    Qos0 {
        connection: ConnectionKey,
        origin: Qos0Origin,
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
        started: bool,
    },
}

impl Lent {
    /// Takes the payload out of an emission: the frame's payload segment,
    /// `None` for an empty payload (the encoder's convention). Any other
    /// effect comes back unchanged.
    #[expect(
        clippy::result_large_err,
        reason = "an effect that is not an emission is handed back by value"
    )]
    pub(crate) fn take(effect: OwnedEffect) -> Result<(Self, Option<SharedBytes>), OwnedEffect> {
        let (id, effect) = effect.into_parts();
        let (rest, payload) = match effect {
            Effect::EmitQos0 {
                connection,
                origin,
                cause,
                retain,
                expiry,
                properties,
                topic,
                payload,
            } => (
                Rest::Qos0 {
                    connection,
                    origin,
                    cause,
                    retain,
                    expiry,
                    properties,
                    topic,
                },
                payload,
            ),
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
                started,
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
                    started,
                },
                payload,
            ),
            other => return Err(OwnedEffect::new(id, other)),
        };
        let (empty, segment) = if payload.is_empty() {
            (Some(payload), None)
        } else {
            (None, Some(payload))
        };
        Ok((Self { id, rest, empty }, segment))
    }

    /// The effect as it was offered, given the payload segment of its
    /// refused frame.
    ///
    /// # Panics
    ///
    /// When the frame lost a payload it was given: a refused frame comes
    /// back as it was sent (only the planted faults of the transport's own
    /// tests rewrite a frame before it is refused).
    pub(crate) fn restore(self, segment: Option<SharedBytes>) -> OwnedEffect {
        let Some(payload) = self.empty.or(segment) else {
            panic!("a refused frame comes back with its payload");
        };
        let effect = match self.rest {
            Rest::Qos0 {
                connection,
                origin,
                cause,
                retain,
                expiry,
                properties,
                topic,
            } => Effect::EmitQos0 {
                connection,
                origin,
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
                started,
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
                started,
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
                origin: Qos0Origin::Volatile {
                    publication: mqttiumd_contract::pubsub::VolatilePublicationId {
                        source: connection,
                        ingress_order: 5,
                    },
                },
                cause: DeliveryCause::RetainedReplay,
                retain: true,
                expiry: None,
                properties: None,
                topic: bytes(b"t/1"),
                payload: bytes(payload),
            },
        )
    }

    #[test]
    fn a_refused_frame_gives_the_emission_back_as_it_was_offered() {
        for payload in [&b"payload"[..], &b""[..]] {
            let Ok((lent, segment)) = Lent::take(qos0(payload)) else {
                panic!("an emission");
            };
            assert_eq!(segment.is_some(), !payload.is_empty());
            assert_eq!(lent.restore(segment), qos0(payload));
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
