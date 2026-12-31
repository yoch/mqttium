//! What the packets that a transport decoded, read next in order without
//! admitting any, decide of their connection (`Runtime::judge_prefix`).
//!
//! The checks are those of `Runtime::packet_at` that need no state of the core
//! nor of the store. Nothing here changes the connection: the window is a
//! copy, and so are the aliases that the caller gives.
use super::behind;
use crate::codec::{self, Bounds};
use crate::receiving::{Terminal, Window};
use crate::security::{Policy, Principal};
use crate::settings::Applied;
use crate::topic_aliases::TopicAliases;
use mqttiumd_contract::packet::{InboundPacket, Qos};
use mqttiumd_contract::session::SessionExpiry;

/// What ends a connection in the packets read ahead.
#[derive(Clone, Copy)]
pub(super) enum PrefixDecision {
    /// The client's valid DISCONNECT: its Session Expiry Interval and its
    /// Will decision.
    Disconnect(Option<SessionExpiry>, bool),
    /// A protocol error the broker establishes, by its close code.
    Refused(&'static str),
}

impl PrefixDecision {
    pub(super) fn code(self) -> &'static str {
        match self {
            Self::Disconnect(..) => "client_disconnect",
            Self::Refused(code) => code,
        }
    }
}

/// The receive window as reading a prefix would leave it. A publication over
/// it takes the place of an occurrence whose terminal answer may be written
/// (`Runtime::window_releases`), or that comes free without the client
/// (`Window::frees_a_place`), that occurrence leaving: what
/// `Runtime::packet_at` does when it defers such a publication until the
/// place is free, then admits it. With none left, it is a Receive
/// Maximum violation. Of MQTT 5 only: MQTT 3.1.1 announces no maximum, a burst
/// beyond the window is pressure.
pub(super) struct ShadowWindow {
    pub(super) window: Window,
    pub(super) releases: Vec<(u16, Option<u64>, Terminal)>,
}

impl ShadowWindow {
    /// Reads a publication of `id` at `qos`: whether it is admissible.
    pub(super) fn admit(&mut self, id: u16, qos: Qos) -> bool {
        if self.window.publish_qos(id, 0, qos).is_ok() {
            return true;
        }
        while let Some((left, serial, terminal)) = self.releases.pop() {
            if self.window.complete_frame(left, serial, terminal) {
                return self.window.publish_qos(id, 0, qos).is_ok();
            }
        }
        self.window.free_a_place() && self.window.publish_qos(id, 0, qos).is_ok()
    }
}

/// What the packets of a connection are judged with.
pub(super) struct Judge<'a> {
    pub(super) version: codec::Version,
    pub(super) bounds: Bounds,
    pub(super) settings: &'a Applied,
    /// The Session Expiry Interval of its CONNECT.
    pub(super) connect_expiry: SessionExpiry,
    /// The authorization policy, and who the client is. As `packet_at`
    /// applies it, whether the session is open or its Open pending: a
    /// judgement of the packet and the transport's principal, no store state.
    pub(super) policy: Option<(&'a Policy, Option<Principal>)>,
}

impl Judge<'_> {
    /// The first protocol error the broker establishes in `packets`, else the
    /// first valid DISCONNECT, else nothing, and the place of that packet. The
    /// first `judged` of them were judged before and end nothing: they only
    /// take their places in the `window`, if there is one to fill. `aliases`
    /// are those that these leave, and then those that all of them do.
    pub(super) fn first_decision<'b>(
        &self,
        mut window: Option<ShadowWindow>,
        judged: usize,
        aliases: &mut TopicAliases,
        packets: impl Iterator<Item = &'b behind::Packet>,
    ) -> Option<(usize, PrefixDecision)> {
        // Without a window to fill, those judged before are not read again.
        let from = if window.is_some() { 0 } else { judged };
        for (index, (first, body, _)) in packets.enumerate().skip(from) {
            if index >= judged
                && let Some(decision) = self.decision(*first, body, aliases)
            {
                return Some((index, decision));
            }
            if let Some(window) = &mut window
                && first >> 4 == 3
                && let Some(id) = raw_publish_id(*first, body)
                && let Some(qos) = Qos::from_wire((first >> 1) & 3)
                && !window.admit(id, qos)
            {
                return Some((index, PrefixDecision::Refused("receive_maximum")));
            }
        }
        None
    }

    /// What one packet decides, the window apart.
    fn decision(
        &self,
        first: u8,
        body: &[u8],
        aliases: &mut TopicAliases,
    ) -> Option<PrefixDecision> {
        let refused = |code| Some(PrefixDecision::Refused(code));
        if first >> 4 == 1 {
            return refused("second_connect");
        }
        if (self.settings).packet_too_large(
            self.version == codec::Version::V5,
            codec::wire_size(body.len()),
        ) {
            return refused("packet_too_large");
        }
        // A PUBLISH is decoded only when the policy needs its packet:
        // its payload is not copied otherwise.
        let decoded = if first >> 4 == 3 && self.policy.is_none() {
            if !codec::well_formed(self.version, first, body, self.bounds, aliases) {
                return refused("packet_refused");
            }
            None
        } else {
            match codec::decode_for_with(
                self.version,
                first,
                body,
                self.bounds,
                None,
                Some(aliases),
            ) {
                Err(_) => return refused("packet_refused"),
                Ok(codec::Packet::Disconnect {
                    expiry,
                    publish_will,
                }) => {
                    return if disconnect_expiry_forbidden(self.connect_expiry, expiry) {
                        refused("packet_refused")
                    } else {
                        Some(PrefixDecision::Disconnect(expiry, publish_will))
                    };
                }
                Ok(packet) => Some(packet),
            }
        };
        if let Some((policy, principal)) = self.policy
            && let Some(packet) = &decoded
        {
            let Some(principal) = principal else {
                return refused("tls_principal_missing");
            };
            let allowed = match packet {
                // A SUBSCRIBE is refused by filter, not whole.
                codec::Packet::Core(InboundPacket::Subscribe { .. }) => true,
                codec::Packet::Core(packet) | codec::Packet::TimedPublish { packet, .. } => {
                    policy.allows_packet(principal, packet)
                }
                codec::Packet::Requests(requests) => {
                    !requests.unsubscribe
                        || requests
                            .stored(body)
                            .all(|filter| policy.allows_filter(principal, filter))
                }
                _ => true,
            };
            if !allowed {
                return refused("not_authorized");
            }
        }
        None
    }
}

/// A DISCONNECT may not raise a Session Expiry Interval of zero set by the
/// CONNECT: a protocol error.
pub(super) fn disconnect_expiry_forbidden(
    connect: SessionExpiry,
    disconnect: Option<SessionExpiry>,
) -> bool {
    connect == SessionExpiry::OnDisconnect
        && disconnect.is_some_and(|value| value != SessionExpiry::OnDisconnect)
}

/// The Packet Identifier of a raw PUBLISH above QoS 0. A packet too short
/// to hold one has none: the codec refuses it when its turn comes.
pub(super) fn raw_publish_id(first: u8, body: &[u8]) -> Option<u16> {
    if first >> 4 != 3 || first & 0x06 == 0 {
        return None;
    }
    let topic = usize::from(u16::from_be_bytes([*body.first()?, *body.get(1)?]));
    Some(u16::from_be_bytes([
        *body.get(2 + topic)?,
        *body.get(3 + topic)?,
    ]))
}
