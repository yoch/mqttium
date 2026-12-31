//! What a packet decides of its connection, before anything of it is applied.
//!
//! One judgement for the two moments when a packet is judged: in its turn, just
//! before it is applied (`Runtime::packet_at`), and ahead, while it waits behind
//! another or its connection is about to close (`prefix::Judge`). Nothing here
//! changes anything, nor reads the core or the store. The receive window is
//! apart: in its turn a publication takes its place, ahead it takes that of a
//! copy (`prefix::ShadowWindow`).
use crate::codec::{self, Packet, Version};
use crate::security::{Policy, Principal};
use crate::settings::Applied;
use mqttiumd_contract::packet::InboundPacket;
use mqttiumd_contract::session::SessionExpiry;

/// Why a packet ends its connection. It holds all that its answer needs
/// (`Runtime::refuse`): no packet is decoded a second time for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    SecondConnect,
    /// Over the Maximum Packet Size of the CONNACK.
    TooLarge,
    Malformed(codec::Error),
    /// A listener that takes the user from the certificate, without one.
    NoPrincipal,
    /// The stage that the journal names.
    NotAuthorized(&'static str),
    BeforeConnack,
    /// Its acknowledgement is longer than what the client takes.
    AnswerTooLong,
    /// A DISCONNECT that raises a Session Expiry Interval of zero.
    ExpiryForbidden,
    ReceiveMaximum,
}

impl Refusal {
    /// The code of the close.
    pub(super) const fn code(self) -> &'static str {
        match self {
            Self::SecondConnect => "second_connect",
            Self::TooLarge => "packet_too_large",
            Self::Malformed(_) | Self::ExpiryForbidden => "packet_refused",
            Self::NoPrincipal => "tls_principal_missing",
            Self::NotAuthorized(_) => "not_authorized",
            Self::BeforeConnack => "packet_before_connack",
            Self::AnswerTooLong => "outgoing_packet_limit",
            Self::ReceiveMaximum => "receive_maximum",
        }
    }
}

/// What is known of a packet before it is decoded. `version` is that of the
/// CONNECT of its connection, if it was read.
#[inline]
pub(super) fn before_decoding(
    settings: &Applied,
    version: Option<Version>,
    first: u8,
    length: usize,
) -> Option<Refusal> {
    if first >> 4 == 1 && version.is_some() {
        return Some(Refusal::SecondConnect);
    }
    // The Maximum Packet Size of the CONNACK binds every later packet
    // of an MQTT 5 client, not only a PUBLISH whose payload is too
    // large (MQTT-3.2.2-15). The CONNECT came before any announcement.
    settings
        .packet_too_large(version == Some(Version::V5), codec::wire_size(length))
        .then_some(Refusal::TooLarge)
}

/// The rights of the client. A SUBSCRIBE is refused by filter, not whole
/// (`Policy::denied_filters`).
pub(super) fn rights(
    policy: &Policy,
    principal: Option<Principal>,
    packet: &Packet,
    body: &[u8],
) -> Option<Refusal> {
    if !matches!(
        packet,
        Packet::Core(_) | Packet::TimedPublish { .. } | Packet::Requests(_)
    ) {
        return None;
    }
    let Some(principal) = principal else {
        return Some(Refusal::NoPrincipal);
    };
    let (allowed, stage) = match packet {
        Packet::Core(InboundPacket::Subscribe { .. }) => return None,
        Packet::Core(packet) | Packet::TimedPublish { packet, .. } => (
            policy.allows_packet(principal, packet),
            if matches!(packet, InboundPacket::Publish { .. }) {
                "publish"
            } else {
                "unsubscribe"
            },
        ),
        // The unit requests of a SUBSCRIBE are authorized as they
        // are served (`Runtime::serve_requests`).
        Packet::Requests(requests) => (
            !requests.unsubscribe
                || requests
                    .stored(body)
                    .all(|filter| policy.allows_filter(principal, filter)),
            "unsubscribe",
        ),
        _ => return None,
    };
    (!allowed).then_some(Refusal::NotAuthorized(stage))
}

/// What a decoded packet is refused for on a connection whose client takes
/// packets of `max_packet` bytes, and asked for `connect_expiry`.
#[inline]
pub(super) fn after_decoding(
    packet: &Packet,
    connected: bool,
    max_packet: u32,
    connect_expiry: SessionExpiry,
) -> Option<Refusal> {
    match packet {
        Packet::Core(_) | Packet::Requests(_) if !connected => Some(Refusal::BeforeConnack),
        // Known before the first of its requests, which the store keeps.
        Packet::Requests(requests) => {
            (requests.answer_len() > max_packet as usize).then_some(Refusal::AnswerTooLong)
        }
        // A protocol error.
        Packet::Disconnect {
            expiry: Some(expiry),
            ..
        } => (connect_expiry == SessionExpiry::OnDisconnect
            && *expiry != SessionExpiry::OnDisconnect)
            .then_some(Refusal::ExpiryForbidden),
        _ => None,
    }
}
