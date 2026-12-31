//! The packets in the bytes that a client sends.

use super::*;

pub(super) struct PartialParse {
    prefix: [u8; 5],
    prefix_len: u8,
    pub(super) header: Option<codec::Header>,
    /// What has arrived of the body, with room for as much again at most
    /// (`body_room`).
    pub(super) body: FrameBytes,
    pub(super) offset: usize,
    pub(super) wait: Option<Wait>,
}

/// A packet in progress that has found no more bytes to read.
pub(super) struct Wait {
    /// Since when no byte of it has arrived.
    pub(super) since: Instant,
    /// The bytes the parser had read then.
    pub(super) consumed: usize,
}

pub(super) struct ParserCold {
    pub(super) refused: Option<&'static str>,
    /// The peer ended its input: the transport reads no more.
    pub(super) ended: bool,
}

/// Whether a read that ended with `code` is a clean end of the peer's input
/// (`Incoming::InputEnded`) rather than a failure of the transport.
pub(super) fn input_end(code: &'static str) -> bool {
    matches!(
        code,
        "eof"
            | "truncated_packet"
            | "partial_packet_timeout"
            | ROOM_NEEDED
            | "tls_eof"
            | "tls_close_notify"
            | "ws_close"
    )
}

/// Incremental MQTT framing within the time of the packet in progress.
/// Idle connections keep `partial == None` and `cold == None` (zero heap bytes).
pub(super) struct Parser {
    pub(super) partial: Option<Box<PartialParse>>,
    pub(super) cold: Option<Box<ParserCold>>,
    pub(super) consumed: usize,
    /// How long a packet in progress may wait without a byte arriving
    /// (`mqttiumd_partial_packet_timeout`), in milliseconds.
    timeout_ms: u32,
    pub(super) reading: intake::Reading,
}

impl Default for Parser {
    fn default() -> Self {
        Self {
            partial: None,
            cold: None,
            consumed: 0,
            timeout_ms: PARTIAL_PACKET_TIMEOUT.as_millis() as u32,
            reading: intake::Reading::default(),
        }
    }
}

impl Parser {
    /// A parser whose packets in progress may wait for `timeout`.
    pub(super) fn with_partial_timeout(timeout: Duration) -> Self {
        Self {
            timeout_ms: u32::try_from(timeout.as_millis()).unwrap_or(u32::MAX),
            ..Self::default()
        }
    }

    /// The instant at which the partial packet times out (`packet`), if
    /// one is waiting for its bytes.
    #[inline]
    pub(super) fn deadline(&self) -> Option<Instant> {
        self.partial
            .as_ref()
            .and_then(|p| p.wait.as_ref())
            .map(|wait| wait.since + self.timeout())
    }

    /// `timeout_ms`.
    pub(super) fn timeout(&self) -> Duration {
        Duration::from_millis(u64::from(self.timeout_ms))
    }

    /// The packet in progress.
    pub(super) fn coming(&self) -> intake::Coming {
        let Some(partial) = self.partial.as_deref() else {
            return intake::Coming::default();
        };
        let prefix = usize::from(partial.prefix_len);
        let header = partial.header.as_ref();
        intake::Coming {
            arrived: prefix + partial.offset,
            length: header.map_or(0, |header| header.encoded_len + header.remaining),
            memory: prefix + partial.offset.max(partial.body.room()),
            counts: header.is_some_and(|header| {
                counted(header.remaining).is_some() && header.first >> 4 != 6
            }),
        }
    }

    /// Ends framing: no packet has a deadline any more, the runtime owns
    /// the one of the closing connection.
    fn refuse(&mut self, code: &'static str) -> Incoming {
        self.partial = None;
        self.cold
            .get_or_insert_with(|| {
                Box::new(ParserCold {
                    refused: None,
                    ended: false,
                })
            })
            .refused = Some(code);
        Incoming::Refused { code }
    }

    /// Ends framing on the peer's end of input (`input_end`): no packet has
    /// a deadline any more. The item that reports it to the runtime, none
    /// after a refused header, which already ended its reading of packets.
    pub(super) fn end(&mut self, code: &'static str) -> Option<Incoming> {
        self.partial = None;
        let cold = self.cold.get_or_insert_with(|| {
            Box::new(ParserCold {
                refused: None,
                ended: false,
            })
        });
        cold.ended = true;
        cold.refused
            .is_none()
            .then_some(Incoming::InputEnded { code })
    }

    /// Whether the peer ended its input (`end`).
    #[inline]
    pub(super) fn input_ended(&self) -> bool {
        self.cold.as_ref().is_some_and(|c| c.ended)
    }

    #[inline]
    pub(super) fn is_idle(&self) -> bool {
        self.partial.is_none()
            && self
                .cold
                .as_ref()
                .is_none_or(|c| c.ended || c.refused.is_none())
    }

    /// The next packet, or none until more bytes come. One that is whole in
    /// the bytes at hand is taken at once: its header is read in one look, and
    /// nothing is kept for a packet in progress.
    pub(super) fn packet(
        &mut self,
        source: &mut impl Source,
        clock: &BrokerClock,
        observed: &mut Option<FrameObservation>,
    ) -> Result<Option<Incoming>, &'static str> {
        if self.partial.is_none() && self.cold.as_ref().is_none_or(|c| c.refused.is_none()) {
            let ahead = source.ahead(observed)?;
            if ahead.is_empty() {
                return Ok(None);
            }
            // A header that is refused is so below.
            if let Ok(Some(header)) = codec::header(&ahead[..ahead.len().min(5)], MAX_PACKET_BYTES)
                && ahead.len() >= header.encoded_len + header.remaining
            {
                let total = header.encoded_len + header.remaining;
                let mut body = FrameBytes::try_with_capacity(header.remaining)
                    .map_err(|_| "allocation_failed")?;
                body.extend_from_slice(&ahead[header.encoded_len..total]);
                #[cfg(feature = "mutants")]
                let total = if ahead.len() > total && crate::mutant::drop_concatenated_tail() {
                    ahead.len()
                } else {
                    total
                };
                source.pass(total);
                self.consumed = self.consumed.wrapping_add(total);
                return Ok(Some(Incoming::Packet {
                    first: header.first,
                    body,
                    observed: *observed.get_or_insert_with(|| clock.now()),
                }));
            }
        }
        self.packet_in_parts(source, clock, observed)
    }

    /// A packet that is not whole in the bytes at hand, taken as they come.
    fn packet_in_parts(
        &mut self,
        source: &mut impl Source,
        clock: &BrokerClock,
        observed: &mut Option<FrameObservation>,
    ) -> Result<Option<Incoming>, &'static str> {
        if let Some(code) = self.cold.as_ref().and_then(|c| c.refused) {
            let mut dropped = [0u8; 512];
            // The peer's end of input after the refused header is no
            // failure: the transport still writes the runtime's answer.
            let count = source
                .pull(&mut dropped, false)
                .map_err(|error| if input_end(error) { error } else { code })?;
            self.consumed = self.consumed.wrapping_add(count);
            return Ok(None);
        }
        // The partial packet times out only once every byte available has
        // been read (`starved`): bytes that arrived in time and were read
        // late, after a stall of the reading thread, complete the packet.
        if self.partial.is_none() {
            let mut first_byte = [0u8; 1];
            if source.pull(&mut first_byte, false)? == 0 {
                return Ok(None);
            }
            self.consumed = self.consumed.wrapping_add(1);
            let mut prefix = [0u8; 5];
            prefix[0] = first_byte[0];
            match codec::header(&prefix[..1], MAX_PACKET_BYTES) {
                Ok(header) => {
                    self.partial = Some(Box::new(PartialParse {
                        prefix,
                        prefix_len: 1,
                        header,
                        body: FrameBytes::empty(),
                        offset: 0,
                        wait: None,
                    }));
                }
                Err(error) if error.kind() == ErrorKind::Oversized => {
                    return Ok(Some(self.refuse("packet_too_large")));
                }
                Err(_) => return Ok(Some(self.refuse("malformed_header"))),
            }
        }
        let state = self.partial.as_mut().expect("partial allocated above");
        while state.header.is_none() {
            let plen = usize::from(state.prefix_len);
            if plen == state.prefix.len() {
                return Ok(Some(self.refuse("malformed_header")));
            }
            let next = &mut state.prefix[plen..plen + 1];
            let partial = plen > 0 || state.wait.is_some();
            if source.pull(next, partial)? == 0 {
                if plen > 0 && !source.turn_ends() {
                    return starved(&mut state.wait, self.consumed, self.timeout_ms);
                }
                return Ok(None);
            }
            self.consumed = self.consumed.wrapping_add(1);
            state.prefix_len += 1;
            match codec::header(
                &state.prefix[..usize::from(state.prefix_len)],
                MAX_PACKET_BYTES,
            ) {
                Ok(header) => state.header = header,
                Err(error) if error.kind() == ErrorKind::Oversized => {
                    return Ok(Some(self.refuse("packet_too_large")));
                }
                Err(_) => return Ok(Some(self.refuse("malformed_header"))),
            }
        }
        let header = state.header.expect("header checked");
        let Some(room) = source.room_for(header, state.offset) else {
            // It is the client that waits: its time starts again with the room.
            state.wait = None;
            return Ok(None);
        };
        let body = &mut state.body;
        // What is counted for it is taken in one step, and the rest as it comes
        // (`grow_body`).
        body.try_grow(room).map_err(|_| "allocation_failed")?;
        while state.offset < header.remaining {
            let count = source.pull_body(body, state.offset, header.remaining, true)?;
            if count == 0 {
                #[cfg(feature = "mutants")]
                if state.offset > 0
                    && state.offset + 1 < header.remaining
                    && crate::mutant::lose_split_byte()
                {
                    state.offset += 1;
                }
                if source.turn_ends() {
                    return Ok(None);
                }
                return starved(&mut state.wait, self.consumed, self.timeout_ms);
            }
            self.consumed = self.consumed.wrapping_add(count);
            state.offset += count;
        }
        let finished = self.partial.take().expect("partial finished");
        let observed = *observed.get_or_insert_with(|| clock.now());
        Ok(Some(Incoming::Packet {
            first: header.first,
            body: finished.body,
            observed,
        }))
    }
}

/// A packet in progress found no more bytes to read, the parser having read
/// `consumed` in all: its time starts now if it has not, and starts again if
/// bytes arrived since the last such time. Past its end, it is refused:
/// judged only here, once the bytes available were read, so that a packet
/// the peer completed in time is never refused for the broker's lateness.
pub(super) fn starved(
    wait: &mut Option<Wait>,
    consumed: usize,
    timeout_ms: u32,
) -> Result<Option<Incoming>, &'static str> {
    let now = Instant::now();
    let wait = wait.get_or_insert(Wait {
        since: now,
        consumed,
    });
    if wait.consumed != consumed {
        (wait.since, wait.consumed) = (now, consumed);
    }
    if now >= wait.since + Duration::from_millis(u64::from(timeout_ms)) {
        return Err("partial_packet_timeout");
    }
    Ok(None)
}
