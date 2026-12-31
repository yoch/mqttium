//! How the journal names what the coordinator handles.
use super::*;

pub(super) fn puback_fields(
    connection: ConnectionKey,
    packet_id: OutboundPacketId,
    reason: u8,
    target: Option<PubackTarget>,
    observation: Option<u64>,
    code: &str,
) -> serde_json::Value {
    let target = target.map(|target| {
        json!({
            "delivery_id": {
                "publication_id": {
                    "incarnation": target.delivery.publication.incarnation().get().to_string(),
                    "epoch": target.delivery.publication.epoch().get().to_string(),
                    "owner": target.delivery.publication.owner().get().to_string(),
                    "sequence": target.delivery.publication.sequence().get().to_string(),
                },
                "index": target.delivery.index,
            },
            "claim_operation_id": operation(target.claim),
            "frame_effect_id": {
                "epoch": target.frame.epoch.get().to_string(),
                "owner": target.frame.owner.get().to_string(),
                "sequence": target.frame.sequence.get().to_string(),
            },
        })
    });
    let mut puback = json!({
        "connection": {
            "session": connection.session.get().to_string(),
            "generation": connection.generation.get().to_string(),
        },
        "packet_id": packet_id.get(),
        "reason_code": reason,
        "target": target,
    });
    if let Some(sequence) = observation {
        puback["source_observation_sequence"] = json!(sequence.to_string());
    }
    json!({
        "connection": connection.generation.get().to_string(),
        "puback": puback,
        "details": {"authority": "reader_dequeue", "code": code},
    })
}

/// The kind of an outgoing frame the runtime tracks until its write is
/// reported. `Publish0` is a QoS 0 PUBLISH, which has no packet identifier.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum FrameKind {
    Connack,
    Pingresp,
    Puback,
    Pubrec,
    Pubcomp,
    Pubrel,
    Suback,
    Unsuback,
    Publish,
    Publish0,
}

impl FrameKind {
    /// The name the event journal gives the frame.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Connack => "CONNACK",
            Self::Pingresp => "PINGRESP",
            Self::Puback => "PUBACK",
            Self::Pubrec => "PUBREC",
            Self::Pubcomp => "PUBCOMP",
            Self::Pubrel => "PUBREL",
            Self::Suback => "SUBACK",
            Self::Unsuback => "UNSUBACK",
            Self::Publish => "PUBLISH",
            Self::Publish0 => "PUBLISH0",
        }
    }
}

pub(super) fn frame_info(frame: OutboundFrame) -> (FrameKind, Option<u16>) {
    match frame {
        OutboundFrame::Connack { .. } => (FrameKind::Connack, None),
        OutboundFrame::Pingresp => (FrameKind::Pingresp, None),
        OutboundFrame::Puback { packet_id, .. } => (FrameKind::Puback, Some(packet_id.get())),
        OutboundFrame::Pubrec { packet_id, .. } => (FrameKind::Pubrec, Some(packet_id.get())),
        OutboundFrame::Pubcomp { packet_id, .. } => (FrameKind::Pubcomp, Some(packet_id.get())),
        OutboundFrame::Pubrel { packet_id } => (FrameKind::Pubrel, Some(packet_id.get())),
        OutboundFrame::Suback { packet_id, .. } => (FrameKind::Suback, Some(packet_id.get())),
        OutboundFrame::Unsuback { packet_id, .. } => (FrameKind::Unsuback, Some(packet_id.get())),
    }
}

pub(super) fn hex_domain(domain: [u8; 32]) -> String {
    domain.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub(super) fn expiry_json(expiry: SessionExpiry) -> serde_json::Value {
    match expiry {
        SessionExpiry::OnDisconnect => json!("OnDisconnect"),
        SessionExpiry::Never => json!("Never"),
        SessionExpiry::After(seconds) => json!({"After":seconds}),
    }
}

pub(super) fn recipe_details(recipe: &Recipe) -> serde_json::Value {
    let recipe = recipe.inner_publication();
    if let Recipe::ExpiringPublication(value) = recipe {
        let (publication, topic) = match &value.admission {
            mqttiumd_contract::message_expiry::ExpiringAdmission::Qos12(v) => {
                (v.admission.publication, &v.admission.topic)
            }
            mqttiumd_contract::message_expiry::ExpiringAdmission::Qos0(v) => {
                (v.publication, &v.topic)
            }
            mqttiumd_contract::message_expiry::ExpiringAdmission::WideQos12(v) => {
                (v.publication, &v.message.topic)
            }
            mqttiumd_contract::message_expiry::ExpiringAdmission::WideQos0(v) => {
                (v.publication, &v.message.topic)
            }
        };
        let mut details = json!({
            "publication": format!("{:?}",publication),
            "message_expiry_from": value.expiry.observed.logical.to_string(),
            "message_expiry_interval": value.expiry.interval,
        });
        let topic = String::from_utf8_lossy(topic.as_slice());
        crate::events::insert_text(&mut details, "topic", &topic);
        return details;
    }
    match recipe {
        Recipe::WillPublication(value) => {
            json!({
                "will": operation_text(value.will),
                "publication": format!("{:?}",value.publication),
                "destinations": value.targets.len(),
                "topic_bytes": value.topic.len(),
                "payload_bytes": value.payload.length.get(),
            })
        }
        Recipe::WideWill(value) => {
            json!({
                "will": operation_text(value.will),
                "publication": format!("{:?}",value.publication),
                "destinations": value.message.targets.len(),
                "topic_bytes": value.message.topic.len(),
                "payload_bytes": value.message.payload.length.get(),
            })
        }
        Recipe::SessionLifecycle(lifecycle) => match &lifecycle.action {
            SessionAction::Open {
                expected,
                clean_start,
                expiry,
                ..
            }
            | SessionAction::OpenWillAt {
                expected,
                clean_start,
                expiry,
                ..
            }
            | SessionAction::OpenAt {
                expected,
                clean_start,
                expiry,
                ..
            } => {
                json!({
                    "action": "Open",
                    "clean_start": clean_start,
                    "expiry": expiry_json(*expiry),
                    "expected_session": expected.map(|g|g.session.get().to_string()),
                })
            }
            SessionAction::EndWill {
                guard,
                expiry,
                observed_at,
                publish,
            } => {
                json!({
                    "action": "EndWill",
                    "session": guard.session.get().to_string(),
                    "opened_by": guard.opened_by.map(operation_text),
                    "expiry": expiry_json(*expiry),
                    "observed_at": observed_at.to_string(),
                    "publish": publish,
                })
            }
            SessionAction::Detach {
                guard,
                expiry,
                observed_at,
            } => {
                json!({
                    "action": "Detach",
                    "session": guard.session.get().to_string(),
                    "expiry": expiry_json(*expiry),
                    "observed_at": observed_at.to_string(),
                })
            }
            SessionAction::Expire {
                guard,
                detached,
                now,
            } => {
                json!({
                    "action": "Expire",
                    "session": guard.session.get().to_string(),
                    "detached_by": operation(detached.operation),
                    "deadline": detached.deadline.map(|n|n.to_string()),
                    "now": now.to_string(),
                })
            }
            SessionAction::Close { guard, reason } => {
                json!({
                    "action": "Close",
                    "session": guard.session.get().to_string(),
                    "opened_by": guard.opened_by.map(operation_text).unwrap_or_default(),
                    "reason": format!("{reason:?}"),
                })
            }
        },
        Recipe::ConsumeDelivery(c) => {
            json!({"delivery":delivery_text(c.delivery),"target":c.target.get().to_string()})
        }
        Recipe::ClaimDelivery(c) => {
            json!({
                "delivery": delivery_text(c.delivery),
                "target": c.target.get().to_string(),
                "packet_id": c.packet_id.get(),
            })
        }
        Recipe::FinishDelivery(c) => {
            json!({
                "delivery": delivery_text(c.delivery),
                "target": c.target.get().to_string(),
                "packet_id": c.packet_id.get(),
                "claim": operation_text(c.claim),
            })
        }
        _ => json!({}),
    }
}

pub(super) fn effect_text(id: EffectId) -> String {
    format!(
        "{}/{}/{}",
        id.epoch.get(),
        id.owner.get(),
        id.sequence.get()
    )
}
