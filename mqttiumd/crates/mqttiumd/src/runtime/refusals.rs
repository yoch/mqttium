//! What a client is told of a refusal, and its journal.
use super::*;

impl Runtime<'_> {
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
                bytes.len() <= limit
                    && (peer.io)
                        .try_send_outgoing(net::Write {
                            correlation: None,
                            bytes: net::FrameBytes::from(bytes),
                            payload: None,
                            expiry: None,
                            report: net::WriteReport::Complete,
                            live: None,
                        })
                        .is_ok()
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
    /// before the close. A refused first header names no protocol version
    /// to answer in, and MQTT 3.1.1 has no packet for it.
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
    /// client that holds its CONNACK: a DISCONNECT with the reason, when it takes it.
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
        if let Some(p) = self.peers.get_mut(&generation)
            && p.closing().is_none()
            && p.tell_disconnect(reason)
        {
            return self.closing_reply(generation, code);
        }
        self.close(generation, code)
    }
}
