//! `Effect::GiveLive`: a message at QoS 1 or 2 goes to the connections of the
//! sessions that end with them. Its header is made once for all those that read
//! the same bytes, and each connection writes its own Packet Identifier.

use super::*;
use mqttiumd_contract::live::{Line, LiveContent, LiveFrame, LivePlace};
use mqttiumd_contract::pubsub::LiveOrigin;
use mqttiumd_contract::subscription_id::SubscriptionIds;

/// The version, the QoS and RETAIN, and the Subscription Identifiers.
type HeaderOf = (Version, Qos, bool, Option<SubscriptionIds>);

/// The headers of the last message, by what they differ in. One at most has
/// identifiers, the last made: receivers often have the same.
///
/// It is known by its address, which no other message of the effect has. The
/// content itself is not held: whoever drops it last says what it gives back,
/// and that is a connection.
#[derive(Default)]
struct Headers {
    of: Option<*const LiveContent>,
    made: Vec<(HeaderOf, Option<codec::EncodedSegments>)>,
}

impl Headers {
    /// That of `place` for the client of `peer`, if the packet can be written.
    fn of(&mut self, place: &LivePlace, peer: &Peer) -> Option<&codec::EncodedSegments> {
        if self.of.replace(Arc::as_ptr(&place.content)) != Some(Arc::as_ptr(&place.content)) {
            self.made.clear();
        }
        let version = peer.version.unwrap_or_default();
        let copy = matches!(place.content.message().origin, LiveOrigin::Copy { .. });
        let retain = place.retain && peer.is_told_retain(copy);
        let message = place.content.message();
        let receiver = (place.connection.session, place.group);
        let ids = message.properties.identifiers_of(receiver.0, receiver.1);
        let key = (version, place.qos, retain, ids);
        let at = self.made.iter().position(|(made, _)| *made == key);
        let at = at.unwrap_or_else(|| {
            if key.3.is_some() {
                self.made.retain(|(made, _)| made.3.is_none());
            }
            let encoded = codec::encode_live_segments(
                version,
                place.qos,
                &message.topic,
                &message.payload,
                retain,
                message.expiry.map(|expiry| expiry.interval),
                (message.properties.of_copy(receiver.0, receiver.1)).as_deref(),
            );
            self.made.push((key, encoded.ok()));
            self.made.len() - 1
        });
        self.made[at].1.as_ref()
    }
}

impl Sink<'_, '_> {
    /// Each connection takes its message, or its content comes back.
    pub(super) fn give_live(&mut self, effect: EffectId, places: Vec<LivePlace>) {
        let mut headers = Headers::default();
        let report = if self.events.records("frame_written") {
            net::WriteReport::Complete
        } else {
            net::WriteReport::None
        };
        for place in places {
            let LivePlace {
                connection, tell, ..
            } = place;
            let generation = connection.generation;
            let peer = self.peers.get_mut(&generation);
            let peer = peer.filter(|peer| peer.closing().is_none());
            let header = (peer.as_deref()).and_then(|peer| headers.of(&place, peer));
            let (Some(peer), Some(header)) = (peer, header) else {
                self.live.add(LiveFrame::Shared(place.content).end());
                continue;
            };
            let message = place.content.message();
            let write_expiry = message.expiry.map(|expiry| {
                Box::new(net::WriteExpiry {
                    expiry,
                    value_offset: header.expiry_value_offset,
                    started: false,
                })
            });
            let payload = (!message.payload.is_empty()).then(|| message.payload.clone());
            let origin = message.origin;
            let sent = peer.io.try_send_outgoing(net::Write {
                expiry: write_expiry,
                correlation: Some((effect, connection)),
                bytes: header.header.clone(),
                payload,
                report,
                live: Some(LiveFrame::Shared(place.content)),
            });
            match sent {
                Ok(()) => {
                    peer.live_given = true;
                    let recorded = self.events.emit_with("frame_queued", || {
                        json!({
                            "connection": generation.get().to_string(),
                            "details": {
                                "packet_kind": "PUBLISH",
                                "qos": place.qos as u8,
                                "origin": qos0_origin(Qos0Origin::Live(origin)),
                                "effect": effect_text(effect),
                            },
                        })
                    });
                    if recorded.is_err() {
                        self.error = Some(Failure::plain("events_unavailable"));
                    }
                }
                // It has just ended, and says so itself.
                Err(TrySendError::Full(frame) | TrySendError::Disconnected(frame)) => {
                    if let Some(live) = frame.live {
                        self.live.add(live.end());
                    }
                    continue;
                }
            }
            if let Some(gone) = tell.and_then(|point| peer.io.await_output(Line::Exchanges, point))
            {
                self.push_terminal(Input::ExchangesGone { connection, gone });
            }
        }
    }
}
