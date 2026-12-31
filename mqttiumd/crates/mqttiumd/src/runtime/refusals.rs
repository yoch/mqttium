//! What a client is told of a refusal, and its journal.
use super::*;

impl Runtime<'_> {
    /// Ends a connection on a packet of its client that is refused, and says why
    /// to the client where the protocol has a packet for it.
    #[cold]
    #[inline(never)]
    pub(super) fn refuse(
        &mut self,
        generation: ConnectionGeneration,
        first: u8,
        body: &[u8],
        refusal: Refusal,
    ) -> Result<(), Failure> {
        match refusal {
            Refusal::TooLarge => self.header_refused(generation, refusal.code()),
            Refusal::Malformed(error) => {
                let version = self.peers.get(&generation).and_then(|peer| peer.version);
                let version = version
                    .or_else(|| {
                        (first >> 4 == 1)
                            .then(|| codec::connect_response_version(body))
                            .flatten()
                    })
                    .unwrap_or_default();
                #[cfg(feature = "mutants")]
                let error = crate::mutant::malformed_connect_answered(first, body, error);
                self.packet_refused(generation, version, error)
            }
            Refusal::NotAuthorized(stage) => self.authorization_refusal(generation, stage, None),
            Refusal::ExpiryForbidden => {
                let told = ("SessionExpiryIncreaseForbidden", 0x82);
                self.close_told(generation, told, refusal.code())
            }
            Refusal::ReceiveMaximum => self.disconnect_with(generation, 0x93, refusal.code()),
            Refusal::SecondConnect
            | Refusal::NoPrincipal
            | Refusal::BeforeConnack
            | Refusal::AnswerTooLong => self.close(generation, refusal.code()),
        }
    }

    /// A packet that the codec, or a check of what it read, refuses with `error`:
    /// the journal has why, and so has the client when the protocol has a packet
    /// for it and the output takes it, a CONNACK before its own, a DISCONNECT
    /// after it. Then the closing flush.
    pub(super) fn packet_refused(
        &mut self,
        generation: ConnectionGeneration,
        version: Version,
        error: codec::Error,
    ) -> Result<(), Failure> {
        self.events
            .emit(
                "packet_refused",
                json!({
                    "connection": generation.get().to_string(),
                    "details": {"code": error.code(), "reason": error.reason_code()},
                }),
            )
            .map_err(event_failure)?;
        if let Some(peer) = self.peers.get(&generation) {
            let connected = peer.connected;
            let most = if connected {
                Some(peer.max_packet)
            } else {
                error.peer_maximum()
            };
            if let Some(most) = most
                && let Some(bytes) = codec::refusal_for(version, error, !connected)
                && peer.tell_last(bytes, most as usize)
            {
                #[cfg(feature = "mutants")]
                if crate::mutant::told_refusal_kept_open(version, connected, error) {
                    self.pending_peers.insert(generation);
                    return Ok(());
                }
                return self.closing_reply(generation, "packet_refused");
            }
        }
        self.close(generation, "packet_refused")
    }

    /// Ends a connection with `code`; an MQTT 5 client is told `reason` in a
    /// DISCONNECT first, when it takes a packet of that size and the output it.
    fn disconnect_with(
        &mut self,
        generation: ConnectionGeneration,
        reason: u8,
        code: &'static str,
    ) -> Result<(), Failure> {
        let told = (self.peers.get(&generation))
            .is_some_and(|peer| peer.closing().is_none() && peer.tell_disconnect(reason));
        if told {
            return self.closing_reply(generation, code);
        }
        self.close(generation, code)
    }

    pub(super) fn authorization_refusal(
        &mut self,
        generation: ConnectionGeneration,
        stage: &'static str,
        before_connack: Option<usize>,
    ) -> Result<(), Failure> {
        self.events
            .emit(
                "authorization_refused",
                json!({"connection":generation.get().to_string(),
            "details":{"stage":stage,"reason":0x87}}),
            )
            .map_err(event_failure)?;
        if let Some(peer) = self.peers.get_mut(&generation) {
            let version = peer.version.unwrap_or_default();
            let told = if let Some(limit) = before_connack {
                let bytes = codec::session_refusal_for(version, 0x87)
                    .map_err(|_| Failure::plain("connack_authorization_reason"))?;
                peer.tell_last(bytes, limit)
            } else {
                peer.tell_disconnect(0x87)
            };
            if told {
                #[cfg(feature = "mutants")]
                let kept_open = before_connack.is_some()
                    && version == Version::V5
                    && crate::mutant::active(crate::mutant::Mutant::AuthorizationRefusalKeptOpen);
                #[cfg(feature = "mutants")]
                if kept_open {
                    self.pending_peers.insert(generation);
                    return Ok(());
                }
                return self.closing_reply(generation, "not_authorized");
            }
        }
        self.close(generation, "not_authorized")
    }

    /// The core refused a PUBLISH before any admission. A client of MQTT 3.1.1
    /// is not told, nor is any at QoS 0: the journal is.
    #[cold]
    pub(super) fn journal_publish_refused(&self, refused: &RefusedPublish) -> Result<(), Failure> {
        self.counted()
            .emit_with("publish_refused", || {
                let mut details = json!({"qos": refused.qos.to_wire()});
                let topic = String::from_utf8_lossy(refused.topic.as_slice());
                crate::events::insert_text(&mut details, "topic", &topic);
                details["cause"] = match refused.refusal {
                    PublishRefusal::NotAuthorized => "not_authorized",
                    PublishRefusal::OverSizeLimit => {
                        let limit = self.limits.settings.message_size_limit.unwrap_or_default();
                        details["payload_bytes"] = refused.payload_bytes.to_string().into();
                        details["limit_bytes"] = limit.to_string().into();
                        "message_size_limit"
                    }
                }
                .into();
                json!({"connection": refused.connection.get().to_string(), "details": details})
            })
            .map_err(event_failure)
    }

    /// A fixed header the transport refused: the transport reads no
    /// further packet. An MQTT 5 client that holds its CONNACK is told why
    /// before the close (`close_told`).
    pub(super) fn header_refused(
        &mut self,
        generation: ConnectionGeneration,
        code: &'static str,
    ) -> Result<(), Failure> {
        let told = if code == "packet_too_large" {
            ("PacketTooLarge", 0x95)
        } else {
            ("MalformedHeader", 0x81)
        };
        self.close_told(generation, told, code)
    }

    /// Ends a connection with `code`. The journal has why, and so has an MQTT 5
    /// client that holds its CONNACK: a DISCONNECT with the reason, when it
    /// takes it. An output that no CONNACK opened takes no DISCONNECT, and
    /// MQTT 3.1.1 has none.
    pub(super) fn close_told(
        &mut self,
        generation: ConnectionGeneration,
        (name, reason): (&'static str, u8),
        code: &'static str,
    ) -> Result<(), Failure> {
        self.events
            .emit(
                "packet_refused",
                json!({"connection":generation.get().to_string(),
                    "details":{"code":name,"reason":reason}}),
            )
            .map_err(event_failure)?;
        self.disconnect_with(generation, reason, code)
    }
}
