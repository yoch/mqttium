//! The answer to a PUBLISH refused for want of the write right (record
//! 0081) or for its size (`message_size_limit`), on the wire: MQTT 5 carries
//! 0x87 or 0x97 in the PUBACK or the PUBREC, which ends a QoS 2 exchange;
//! MQTT 3.1.1 has no reason code, so the answer is the plain one and the
//! QoS 2 flow goes on to its PUBCOMP, as Mosquitto 2.1.4 answers.

use mqttiumd_contract::ids::InboundPacketId;
use mqttiumd_contract::packet::{AckReason, OutboundFrame, PubackReason};
use mqttiumd_wire::codec::{self, Version};

fn id() -> InboundPacketId {
    InboundPacketId::new(0x0102).unwrap()
}

fn wire(version: Version, frame: OutboundFrame) -> Vec<u8> {
    codec::encode_for(version, frame).expect("encodable")
}

#[test]
fn mqtt5_refusal_carries_not_authorized() {
    let puback = OutboundFrame::Puback {
        packet_id: id(),
        reason: PubackReason::NotAuthorized,
    };
    let pubrec = OutboundFrame::Pubrec {
        packet_id: id(),
        reason: AckReason::NotAuthorized,
    };
    assert_eq!(wire(Version::V5, puback), [0x40, 3, 1, 2, 0x87]);
    assert_eq!(wire(Version::V5, pubrec), [0x50, 3, 1, 2, 0x87]);
}

#[test]
fn mqtt311_refusal_is_the_plain_flow() {
    let puback = OutboundFrame::Puback {
        packet_id: id(),
        reason: PubackReason::NotAuthorized,
    };
    let pubrec = OutboundFrame::Pubrec {
        packet_id: id(),
        reason: AckReason::NotAuthorized,
    };
    assert_eq!(wire(Version::V311, puback), [0x40, 2, 1, 2]);
    assert_eq!(wire(Version::V311, pubrec), [0x50, 2, 1, 2]);
    // The exchange ended at the PUBREC: the client's PUBREL finds no
    // identifier in use and is answered with the plain PUBCOMP.
    let pubcomp = OutboundFrame::Pubcomp {
        packet_id: id(),
        reason: AckReason::PacketIdentifierNotFound,
    };
    assert_eq!(wire(Version::V311, pubcomp), [0x70, 2, 1, 2]);
}

#[test]
fn a_message_over_the_size_limit_is_told_in_mqtt5_and_plain_in_mqtt311() {
    let puback = OutboundFrame::Puback {
        packet_id: id(),
        reason: PubackReason::OverSizeLimit,
    };
    let pubrec = OutboundFrame::Pubrec {
        packet_id: id(),
        reason: AckReason::OverSizeLimit,
    };
    assert_eq!(wire(Version::V5, puback), [0x40, 3, 1, 2, 0x97]);
    assert_eq!(wire(Version::V5, pubrec), [0x50, 3, 1, 2, 0x97]);
    assert_eq!(wire(Version::V311, puback), [0x40, 2, 1, 2]);
    assert_eq!(wire(Version::V311, pubrec), [0x50, 2, 1, 2]);
}
