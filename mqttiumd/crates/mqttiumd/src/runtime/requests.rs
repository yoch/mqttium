//! A SUBSCRIBE or an UNSUBSCRIBE of several filters, served in parts.
use super::*;

impl Runtime<'_> {
    /// Advances a SUBSCRIBE or UNSUBSCRIBE served as several requests of
    /// the core: gives the core the next unit request once the previous one
    /// is answered, then sends the one acknowledgement of the whole. What
    /// cannot be done now (no room in the lane, a full output lane) is done
    /// on a later turn.
    pub(super) fn serve_requests(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<(), Failure> {
        let room = self.ordinary_room();
        let Some(p) = self.peers.get_mut(&generation) else {
            return Ok(());
        };
        let Some(cold) = p.cold.as_mut() else {
            return Ok(());
        };
        if cold.closing().is_some() {
            return Ok(());
        }
        let Some(requests) = cold.requests.as_mut() else {
            return Ok(());
        };
        if requests.awaiting {
            return Ok(());
        }
        if !requests.left.is_read(&requests.body) && room < 2 {
            return Ok(());
        }
        if let Some(mut packet) = requests
            .left
            .next_request(&requests.body, &mut requests.codes)
            .map_err(|error| Failure::plain(error.code()))?
        {
            // Each unit request is authorized as a request of its own. An
            // UNSUBSCRIBE was, whole, when it came (`packet_at`).
            if let Some(security) = &self.security
                && let InboundPacket::Subscribe {
                    filters, denied, ..
                } = &mut packet
            {
                let Some(principal) = p.io.principal() else {
                    return self.close(generation, "tls_principal_missing");
                };
                *denied = security.policy.denied_filters(principal, filters);
                if *denied != 0 && !std::mem::replace(&mut requests.denied, true) {
                    self.events
                        .emit("authorization_refused", subscribe_denied(generation))
                        .map_err(event_failure)?;
                }
            }
            requests.awaiting = true;
            p.ingress = p
                .ingress
                .checked_add(1)
                .ok_or_else(|| Failure::plain("ingress_exhausted"))?;
            let ingress_order = p.ingress;
            self.progress = self.progress.wrapping_add(1);
            self.note_end_progress(generation);
            return self.queue(Input::Packet {
                connection: generation,
                ingress_order,
                packet,
            });
        }
        // Every unit request is answered: one code per filter, in the order
        // of the request.
        let version = p.version.unwrap_or_default();
        let unsubscribe = requests.left.unsubscribe;
        let silent = unsubscribe && version == codec::Version::V311;
        if !silent && requests.codes.len() != requests.left.filters {
            return Err(Failure::plain("requests_answers_mismatch"));
        }
        let Ok(bytes) = codec::encode_filter_ack(
            version,
            requests.left.packet_id,
            unsubscribe,
            &requests.codes,
        ) else {
            return self.close(generation, "failure_without_wire_ack");
        };
        #[cfg(feature = "mutants")]
        let bytes = crate::mutant::assembled_suback(version, unsubscribe, bytes);
        let length = requests.length;
        let kept = Arrived::kept(length, bytes.len());
        let write = net::Write {
            expiry: None,
            correlation: None,
            bytes: net::FrameBytes::from(bytes),
            payload: None,
            report: if kept > 0 {
                net::WriteReport::Complete
            } else {
                net::WriteReport::None
            },
            live: None,
        };
        let sent = p.io.try_send_outgoing(write);
        if sent.is_ok() {
            let notify_session = (!unsubscribe).then_some(p.session).flatten();
            cold.requests = None;
            p.arrived.answered(length, kept);
            p.gc_cold();
            self.progress = self.progress.wrapping_add(1);
            if let Some(session) = notify_session {
                self.owner.owe_suback(session, false);
                self.notify_work(session)?;
            }
        }
        Ok(())
    }
}
