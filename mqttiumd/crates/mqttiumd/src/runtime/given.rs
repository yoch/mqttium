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
    made: Vec<(HeaderOf, Option<Header>)>,
}

/// The bytes before the payload, and where the expiry is among them.
type Header = (net::FrameBytes, Option<usize>);

/// The header of `place`, if the packet can be written.
fn encode(place: &LivePlace, version: Version, retain: bool) -> Option<Header> {
    let message = place.content.message();
    let encoded = codec::encode_live_segments(
        version,
        place.qos,
        &message.topic,
        &message.payload,
        retain,
        message.expiry.map(|expiry| expiry.interval),
        (message.properties)
            .of_copy(place.connection.session, place.group)
            .as_deref(),
    );
    let encoded = encoded.ok()?;
    Some((encoded.header, encoded.expiry_value_offset))
}

/// The version of the client of `peer`, and whether `place` tells it RETAIN.
fn told(place: &LivePlace, peer: &Peer) -> (Version, bool) {
    let copy = matches!(place.content.message().origin, LiveOrigin::Copy { .. });
    let retain = place.retain && peer.is_told_retain(copy);
    (peer.version.unwrap_or_default(), retain)
}

impl Headers {
    /// That of `place` for the client of `peer`, if the packet can be written.
    fn of(&mut self, place: &LivePlace, peer: &Peer) -> Option<Header> {
        if self.of.replace(Arc::as_ptr(&place.content)) != Some(Arc::as_ptr(&place.content)) {
            self.made.clear();
        }
        let (version, retain) = told(place, peer);
        let properties = &place.content.message().properties;
        let ids = properties.identifiers_of(place.connection.session, place.group);
        let key = (version, place.qos, retain, ids);
        if let Some((_, header)) = self.made.iter().find(|(made, _)| *made == key) {
            return header.clone();
        }
        if key.3.is_some() {
            self.made.retain(|(made, _)| made.3.is_none());
        }
        let header = encode(place, version, retain);
        self.made.push((key, header.clone()));
        header
    }
}

impl Sink<'_, '_> {
    /// Each connection takes its message, or its content comes back.
    pub(super) fn give_live(&mut self, effect: EffectId, places: Vec<LivePlace>) {
        let mut headers = Headers::default();
        // The header of a single one is kept for nobody.
        let alone = places.len() == 1;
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
            let header = (peer.as_deref()).and_then(|peer| {
                if alone {
                    let (version, retain) = told(&place, peer);
                    encode(&place, version, retain)
                } else {
                    headers.of(&place, peer)
                }
            });
            let (Some(peer), Some((bytes, value_offset))) = (peer, header) else {
                self.live.add(LiveFrame::Shared(place.content).end());
                continue;
            };
            let message = place.content.message();
            let write_expiry = message.expiry.map(|expiry| {
                Box::new(net::WriteExpiry {
                    expiry,
                    value_offset,
                    started: false,
                })
            });
            let payload = (!message.payload.is_empty()).then(|| message.payload.clone());
            let origin = message.origin;
            let sent = peer.io.try_send_outgoing(net::Write {
                expiry: write_expiry,
                correlation: Some((effect, connection)),
                bytes,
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
