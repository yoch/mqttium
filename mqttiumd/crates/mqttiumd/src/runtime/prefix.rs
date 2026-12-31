//! What the packets that a transport decoded, read next in order without
//! admitting any, decide of their connection (`Runtime::judge_prefix`).
//!
//! Each is judged as in its turn (`verdict`). Nothing here changes the
//! connection: the window is a copy, and so are the aliases that the caller gives.
use super::behind;
use super::verdict::{self, Refusal};
use crate::codec::{self, Bounds};
use crate::receiving::{Terminal, Window};
use crate::security::{Policy, Principal};
use crate::settings::Applied;
use crate::topic_aliases::TopicAliases;
use mqttiumd_contract::packet::Qos;
use mqttiumd_contract::session::SessionExpiry;

#[cfg(test)]
thread_local! {
    /// How many judgements of packets ahead of their turn decided something.
    pub(super) static DECIDED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// What ends a connection in the packets read ahead.
#[derive(Clone, Copy)]
pub(super) enum PrefixDecision {
    /// The client's valid DISCONNECT: its Session Expiry Interval and its
    /// Will decision.
    Disconnect(Option<SessionExpiry>, bool),
    /// A packet that the broker refuses.
    Refused(Refusal),
}

impl PrefixDecision {
    pub(super) fn code(self) -> &'static str {
        match self {
            Self::Disconnect(..) => "client_disconnect",
            Self::Refused(refusal) => refusal.code(),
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
    /// The longest packet that the client takes.
    pub(super) max_packet: u32,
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
                return Some((index, PrefixDecision::Refused(Refusal::ReceiveMaximum)));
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
        let refused = |refusal| Some(PrefixDecision::Refused(refusal));
        if let Some(refusal) =
            verdict::before_decoding(self.settings, Some(self.version), first, body.len())
        {
            return refused(refusal);
        }
        // A PUBLISH is decoded only when the policy needs its packet:
        // its payload is not copied otherwise.
        if first >> 4 == 3 && self.policy.is_none() {
            return codec::well_formed(self.version, first, body, self.bounds, aliases)
                .map_or_else(|error| refused(Refusal::Malformed(error)), |()| None);
        }
        let packet = match codec::decode_for_with(
            self.version,
            first,
            body,
            self.bounds,
            None,
            Some(aliases),
        ) {
            Ok(packet) => packet,
            Err(error) => return refused(Refusal::Malformed(error)),
        };
        let refusal = self
            .policy
            .and_then(|(policy, principal)| verdict::rights(policy, principal, &packet, body))
            .or_else(|| {
                verdict::after_decoding(&packet, true, self.max_packet, self.connect_expiry)
            });
        match (refusal, packet) {
            (Some(refusal), _) => refused(refusal),
            (
                None,
                codec::Packet::Disconnect {
                    expiry,
                    publish_will,
                },
            ) => Some(PrefixDecision::Disconnect(expiry, publish_will)),
            _ => None,
        }
    }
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
