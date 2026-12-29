//! MQTT over WebSocket (MQTT 5.0 and 3.1.1, section 6): the request that
//! opens the connection, then the packets in binary frames.
//!
//! `Framed` is the framing of such a connection (`Framing`), on plain TCP and
//! on TLS. The rest of the task is that of MQTT alone: the parser takes the
//! packets out of the data of the frames, wherever they are cut, and the limits
//! on what a client sends, and on its time, are those of its packets. A frame
//! that is no data is not a packet: a Ping does not keep a silent client
//! (MQTT-3.1.2-22).

use super::framing::{Ending, Framing, ending_turn};
use super::{
    COALESCE_BYTES, ConnCore, FrameBytes, FrameObservation, READ_BUFFER, ScratchSource,
    Source as _, Turn, Wire, Write, WriteReport, grow_body, tls,
};
use crate::codec;
use crate::security::WebSocket;
pub(super) use mqttiumd_wire::ws::frame::HEADER_BYTES;
use mqttiumd_wire::ws::frame::{Control, Event, Header, Reader};
use mqttiumd_wire::ws::handshake::Request;
use std::ops::Range;
use std::sync::Arc;

#[cfg(test)]
mod test_fixture {
    const KEY: [u8; 4] = [0x37, 0xfa, 0x21, 0x3d];
    const MASK: u8 = 0x80;

    pub(crate) const EXAMPLE: &str = "GET /chat HTTP/1.1\r\n\
         Host: server.example.com\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Origin: http://example.com\r\n\
         Sec-WebSocket-Protocol: mqtt\r\n\
         Sec-WebSocket-Version: 13\r\n\r\n";

    pub(crate) const ANSWER: &str = "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\
         Sec-WebSocket-Protocol: mqtt\r\n\r\n";

    pub(crate) fn frame(first: u8, payload: &[u8]) -> Vec<u8> {
        let mut frame = vec![first];
        match payload.len() {
            length @ 0..126 => frame.push(MASK | length as u8),
            length @ 126..65_536 => {
                frame.push(MASK | 126);
                frame.extend((length as u16).to_be_bytes());
            }
            length => {
                frame.push(MASK | 127);
                frame.extend((length as u64).to_be_bytes());
            }
        }
        frame.extend(KEY);
        frame.extend((0..).zip(payload).map(|(i, byte)| byte ^ KEY[i % 4]));
        frame
    }
}

#[cfg(test)]
pub(crate) use {test_fixture::EXAMPLE as REQUEST, test_fixture::frame as client_frame};

/// The status of a Close that ends a connection as MQTT ends it.
const NORMAL: u16 = 1000;

pub(super) struct Framed {
    stage: Stage,
    /// How many of the bytes at hand, from the first, are data: unmasked,
    /// where they stand.
    data: usize,
    /// The answer to the request, until it goes out.
    answer: Option<String>,
    /// The Pong for the last Ping, until it goes out.
    pong: Option<Box<Control>>,
    /// What the client is told when the connection ends, if it is known.
    last: Option<Last>,
    /// The last bytes, while they leave.
    ending: Option<Box<Ending>>,
    writes_own: bool,
}

enum Stage {
    Opening(Box<Opening>),
    Open(Reader),
}

struct Opening {
    request: Request,
    settings: Arc<WebSocket>,
}

enum Last {
    /// The answer to a request that is refused.
    Refusal(&'static str),
    Close(Box<Control>),
}

impl Framed {
    pub(super) fn new(settings: Arc<WebSocket>) -> Self {
        Self {
            stage: Stage::Opening(Box::new(Opening {
                request: Request::default(),
                settings,
            })),
            data: 0,
            answer: None,
            pong: None,
            last: None,
            ending: None,
            writes_own: false,
        }
    }

    /// Reads `bytes` up to the next ones that are data, if any, and gives how
    /// many come before them.
    fn read(&mut self, bytes: &mut [u8]) -> Result<usize, &'static str> {
        let reader = match &mut self.stage {
            Stage::Open(reader) => reader,
            Stage::Opening(opening) => {
                let WebSocket {
                    request_bytes,
                    origins,
                } = &*opening.settings;
                return match opening.request.read(bytes, *request_bytes, origins) {
                    Ok(None) => Ok(bytes.len()),
                    Ok(Some(granted)) => {
                        self.stage = Stage::Open(Reader::default());
                        self.answer = Some(granted.answer);
                        Ok(granted.taken)
                    }
                    Err(refusal) => {
                        self.last = Some(Last::Refusal(refusal.answer()));
                        Err(refusal.code())
                    }
                };
            }
        };
        match reader.read(bytes) {
            Ok((taken, Event::More)) => Ok(taken),
            Ok((taken, Event::Data(count))) => {
                self.data = count;
                Ok(taken - count)
            }
            Ok((taken, Event::Ping(pong))) => {
                self.pong = Some(pong);
                Ok(taken)
            }
            Ok((_, Event::Close(close))) => {
                self.last = Some(Last::Close(close));
                Err("ws_close")
            }
            Err(fault) => {
                self.last = Some(Last::Close(Control::close(fault.status())));
                Err(fault.code())
            }
        }
    }
}

impl Framing for Framed {
    const HEADER: usize = HEADER_BYTES;
    const WIRE: Wire = Wire::WebSocket;

    type Source<'a> = Source<'a, ScratchSource<'a>>;

    type Opened<'a> = Source<'a, tls::Copied<'a>>;

    fn source<'a>(&'a mut self, socket: ScratchSource<'a>) -> Self::Source<'a> {
        Source::new(self, socket)
    }

    fn opened<'a>(
        &'a mut self,
        plain: tls::Plaintext<'a>,
        copy: &'a mut [u8],
        at: &'a mut Range<usize>,
    ) -> Self::Opened<'a> {
        Source::new(self, tls::Copied { plain, copy, at })
    }

    fn rest(&mut self) {
        if let Stage::Open(reader) = &mut self.stage {
            reader.come_again(std::mem::take(&mut self.data));
        }
    }

    fn socket<'s, 'a>(source: &'s mut Self::Source<'a>) -> &'s mut ScratchSource<'a> {
        &mut source.bytes
    }

    fn moved(source: &Self::Source<'_>) -> bool {
        source.moved
    }

    /// The request, until it is answered: what a client sends before its
    /// CONNECT takes its room as the CONNECT does.
    fn holds(&self) -> usize {
        match &self.stage {
            Stage::Opening(opening) => opening.request.holds(),
            Stage::Open(_) => 0,
        }
    }

    fn own(&mut self) -> Option<Write> {
        let bytes = match self.answer.take() {
            Some(answer) => Some(FrameBytes::from(answer.into_bytes())),
            None => (self.pong.take()).map(|pong| FrameBytes::from_slice(pong.as_bytes())),
        };
        self.writes_own = bytes.is_some();
        bytes.map(|bytes| Write {
            correlation: None,
            bytes,
            payload: None,
            expiry: None,
            report: WriteReport::None,
            live: None,
        })
    }

    fn writes_own(&self) -> bool {
        self.writes_own
    }

    fn owes(&self) -> bool {
        self.answer.is_some() || self.pong.is_some()
    }

    /// A small one is, as in a batch: its header costs no write of its own,
    /// and no memory.
    fn copies(frame: &Write) -> bool {
        frame.can_coalesce(COALESCE_BYTES)
    }

    /// The header leaves with the first byte of the packet, and counts as a
    /// part of it: a message that expires before leaves nothing on the wire.
    fn wrap(frame: &mut Write) {
        let header = Header::binary(frame.total_len());
        let header = header.as_bytes();
        let field = frame.expiry.as_mut().and_then(|e| e.value_offset.as_mut());
        if let Some(at) = field {
            *at += header.len();
        }
        let mut bytes = FrameBytes::from_slice(header);
        bytes.extend_from_slice(&frame.bytes);
        frame.bytes = bytes;
    }

    /// The answer to the request and the control frames hold no packet. No packet
    /// of a server begins as one of them does, nor as a frame of data.
    fn before(frame: &Write) -> Option<usize> {
        match frame.bytes[..] {
            [b'H', ..] | [0x88..=0x8f, ..] => None,
            [0x80..=0x87, length, ..] => Some(match length {
                126 => 4,
                127 => 10,
                _ => 2,
            }),
            _ => Some(0),
        }
    }

    /// One frame holds the whole batch.
    fn begin(batch: &[Write], out: &mut Vec<u8>) {
        let header = Header::binary(batch.iter().map(Write::total_len).sum());
        out.extend_from_slice(header.as_bytes());
    }

    /// A client that has not had the answer to its request can read nothing
    /// else. A Close that nothing asked for says that all has left: as a TLS
    /// connection, one that ends with packets unsent just ends.
    fn end(&mut self, core: &ConnCore, code: &'static str) -> Option<FrameBytes> {
        if self.answer.is_some() {
            return None;
        }
        let ends_well =
            code == "cancelled" && matches!(self.stage, Stage::Open(_)) && core.outgoing_is_empty();
        match self.last.take() {
            Some(Last::Refusal(answer)) => Some(FrameBytes::from_slice(answer.as_bytes())),
            Some(Last::Close(close)) => Some(FrameBytes::from_slice(close.as_bytes())),
            None => ends_well.then(|| FrameBytes::from_slice(Control::close(NORMAL).as_bytes())),
        }
    }

    fn ends(&mut self, ending: Ending) {
        self.ending = Some(Box::new(ending));
    }

    fn ending(&mut self, core: &ConnCore) -> Option<Result<Turn, &'static str>> {
        ending_turn(&mut self.ending, core)
    }

    fn is_ending(&self) -> bool {
        self.ending.is_some()
    }
}

/// The bytes of the client, as its frames need them.
pub(super) trait Bytes {
    /// Those at hand, which may be changed where they stand.
    fn at_hand(&mut self) -> &mut [u8];

    /// Asks for more once none is at hand; how many came.
    fn refill(&mut self, partial: bool) -> Result<usize, &'static str>;

    /// Takes `count` of those at hand.
    fn take(&mut self, count: usize);

    /// Reads straight into `into` once none is at hand.
    fn read_into(&mut self, partial: bool, into: &mut [u8]) -> Result<usize, &'static str>;

    /// `Allowance::room_for`, `came` bytes of the packet having been taken: those
    /// at hand count too.
    fn room_for(&mut self, header: codec::Header, came: usize) -> Option<usize>;

    /// `net::Source::turn_ends`.
    fn all_read(&self) -> bool;
}

impl Bytes for ScratchSource<'_> {
    fn at_hand(&mut self) -> &mut [u8] {
        self.in_scratch()
    }

    fn refill(&mut self, partial: bool) -> Result<usize, &'static str> {
        self.refill_scratch(partial)
    }

    fn take(&mut self, count: usize) {
        self.pass(count);
    }

    fn read_into(&mut self, partial: bool, into: &mut [u8]) -> Result<usize, &'static str> {
        self.read(partial, Some(into))
    }

    fn room_for(&mut self, header: codec::Header, came: usize) -> Option<usize> {
        let buffered = self.buffered();
        self.allowed.room_for(header, came + buffered)
    }

    fn all_read(&self) -> bool {
        self.turn_ends()
    }
}

/// The data of the frames among `bytes`.
pub(super) struct Source<'a, B> {
    bytes: B,
    framed: &'a mut Framed,
    /// Bytes were taken that belong to no packet.
    moved: bool,
}

impl<'a, B: Bytes> Source<'a, B> {
    fn new(framed: &'a mut Framed, bytes: B) -> Self {
        Self {
            bytes,
            framed,
            moved: false,
        }
    }

    /// Reads until data is at hand, or no more bytes come now; whether some
    /// came.
    fn fill(&mut self, partial: bool) -> Result<bool, &'static str> {
        let mut came = false;
        while self.framed.data == 0 {
            if self.bytes.at_hand().is_empty() {
                if self.bytes.refill(partial)? == 0 {
                    break;
                }
                came = true;
            }
            let read = self.framed.read(self.bytes.at_hand());
            let taken = read.map_err(|code| match code {
                "ws_close" if partial => "truncated_packet",
                _ => code,
            })?;
            self.bytes.take(taken);
            self.moved = true;
            #[cfg(feature = "mutants")]
            if partial
                && self.framed.data > 0
                && crate::mutant::active(crate::mutant::Mutant::LegacyWebsocketPacketCutRefused)
            {
                return Err("ws_protocol_error");
            }
        }
        Ok(came)
    }

    /// How many of the next `most` bytes that come are data, if none is at
    /// hand.
    fn data_ahead(&mut self, most: usize) -> usize {
        match &self.framed.stage {
            Stage::Open(reader) if self.bytes.at_hand().is_empty() => reader.data_ahead(most),
            _ => 0,
        }
    }
}

impl<B: Bytes> super::Source for Source<'_, B> {
    fn ahead(&mut self, observed: &mut Option<FrameObservation>) -> Result<&[u8], &'static str> {
        if self.fill(false)? {
            *observed = None;
        }
        Ok(&self.bytes.at_hand()[..self.framed.data])
    }

    fn pass(&mut self, count: usize) {
        #[cfg(feature = "mutants")]
        let count = if self.framed.data > count
            && crate::mutant::active(crate::mutant::Mutant::WebsocketFrameTailDropped)
        {
            self.framed.data
        } else {
            count
        };
        self.framed.data -= count;
        self.bytes.take(count);
    }

    fn pull(&mut self, into: &mut [u8], partial: bool) -> Result<usize, &'static str> {
        self.fill(partial)?;
        let count = self.framed.data.min(into.len());
        into[..count].copy_from_slice(&self.bytes.at_hand()[..count]);
        self.pass(count);
        Ok(count)
    }

    fn turn_ends(&self) -> bool {
        self.bytes.all_read()
    }

    /// What is at hand counts with the headers of its frames, for they take the
    /// same memory: a client that cuts its packets into small frames asks for
    /// room sooner, not later.
    fn room_for(&mut self, header: codec::Header, arrived: usize) -> Option<usize> {
        if header.remaining - arrived <= self.framed.data {
            return Some(header.remaining);
        }
        self.bytes.room_for(header, header.encoded_len + arrived)
    }

    /// As for MQTT alone, the bytes at hand are appended to the body, and a
    /// large one is read straight into its packet, where it is unmasked.
    fn pull_body(
        &mut self,
        body: &mut FrameBytes,
        filled: usize,
        total: usize,
        partial: bool,
    ) -> Result<usize, &'static str> {
        let ahead = self.data_ahead(total - filled);
        if filled.min(ahead) >= READ_BUFFER {
            if body.len() <= filled {
                grow_body(body, filled, total)?;
                body.zero_to(body.room().min(total));
            }
            let into = &mut body[filled..];
            let most = into.len().min(ahead);
            let count = self.bytes.read_into(partial, &mut into[..most])?;
            if let Stage::Open(reader) = &mut self.framed.stage {
                reader.unmask(&mut into[..count]);
            }
            return Ok(count);
        }
        if body.len() > filled {
            return self.pull(&mut body[filled..], partial);
        }
        self.fill(partial)?;
        let count = self.framed.data.min(total - filled);
        if count > 0 {
            grow_body(body, filled + count, total)?;
            body.extend_from_slice(&self.bytes.at_hand()[..count]);
            self.pass(count);
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tls_tests;
