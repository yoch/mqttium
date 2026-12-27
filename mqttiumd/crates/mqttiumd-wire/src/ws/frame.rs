//! The frames of a WebSocket connection, as the server reads and writes them
//! (RFC 6455, section 5).
//!
//! MQTT takes the bytes of the binary frames as one stream: a frame may hold
//! several packets, or a part of one (MQTT-6.0.0-2). So nothing waits for the
//! end of a frame or of a message, and the length that a frame announces is
//! only counted down.

const CONTINUATION: u8 = 0x0;
const TEXT: u8 = 0x1;
const BINARY: u8 = 0x2;
const CLOSE: u8 = 0x8;
const PING: u8 = 0x9;
const PONG: u8 = 0xA;

/// The last frame of its message.
const FIN: u8 = 0x80;
/// The payload is masked; the seven other bits are the length.
const MASK: u8 = 0x80;
/// The most payload of a control frame, and of a frame whose length has no
/// further bytes.
const SHORT: usize = 125;
/// The length is in the two bytes that follow, or in the eight.
const LENGTH_16: u8 = 126;
const LENGTH_64: u8 = 127;

/// Why the frames of a client end its connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// A text frame: MQTT is in binary frames only (MQTT-6.0.0-1).
    Text,
    /// A client masks every frame.
    Unmasked,
    /// A length that is not in the fewest bytes, or of 2^63 or more.
    Length,
    /// Any other frame that the protocol does not allow where it stands.
    Protocol,
}

impl Fault {
    /// The reason that the end of the connection is given.
    pub fn code(self) -> &'static str {
        match self {
            Self::Text => "ws_text_frame",
            Self::Unmasked => "ws_unmasked_frame",
            Self::Length => "ws_invalid_length",
            Self::Protocol => "ws_protocol_error",
        }
    }

    /// The status of the Close frame that answers it.
    pub fn status(self) -> u16 {
        match self {
            Self::Text => 1003,
            Self::Unmasked | Self::Length | Self::Protocol => 1002,
        }
    }
}

/// What the bytes of a client hold.
#[derive(Debug)]
pub enum Event {
    /// Nothing to hand over, and no bytes are left.
    More,
    /// The last bytes taken, as many as this, are data: unmasked, where they
    /// stand.
    Data(usize),
    /// A Ping, with the Pong to send. One that has not left when the next Ping
    /// comes may be dropped for its Pong (section 5.5.3).
    Ping(Box<Control>),
    /// The client closes, with the Close to send. What follows is not read.
    Close(Box<Control>),
}

/// The frames of a client, whatever the cuts between its bytes.
#[derive(Default)]
pub struct Reader {
    /// The header of the frame that begins, then of the one in progress.
    header: [u8; 14],
    /// The bytes of the header that have come; none from its last one on.
    have: u8,
    /// The mask, from the byte that the next one of the payload takes.
    mask: [u8; 4],
    /// The bytes of the payload that have not come.
    left: u64,
    /// A message has begun and its last frame has not.
    in_message: bool,
    /// The answer to a Ping or a Close, with what has come of its payload.
    control: Option<Box<Control>>,
}

impl Reader {
    /// Reads `bytes` up to the first event, and gives how many it took. After
    /// a fault or a Close, the reader is of no more use.
    pub fn read(&mut self, bytes: &mut [u8]) -> Result<(usize, Event), Fault> {
        let mut taken = 0;
        while taken < bytes.len() {
            if self.left == 0 {
                let whole = self.header_byte(bytes[taken])?;
                taken += 1;
                if !whole {
                    continue;
                }
            } else {
                let count = self.of_payload(bytes.len() - taken);
                let part = &mut bytes[taken..taken + count];
                self.unmask(part);
                taken += count;
                #[cfg(feature = "mutants")]
                if self.opcode() == TEXT
                    && crate::mutant::active(crate::mutant::Mutant::LegacyWebsocketTextSkipped)
                {
                    return Ok((taken, Event::Ping(Control::new(PONG))));
                }
                match self.opcode() {
                    PING | CLOSE => self.control.iter_mut().for_each(|c| c.push(part)),
                    PONG => {}
                    _ => return Ok((taken, Event::Data(count))),
                }
            }
            if self.left == 0
                && let Some(answer) = self.control.take()
            {
                let event = if self.opcode() == PING {
                    Event::Ping(answer)
                } else {
                    Event::Close(answer.close_answer()?)
                };
                return Ok((taken, event));
            }
        }
        Ok((taken, Event::More))
    }

    /// How many of the next `most` bytes are data of the frame in progress.
    /// They may be read from the socket straight to where they go, and
    /// unmasked there.
    pub fn data_ahead(&self, most: usize) -> usize {
        match self.opcode() {
            PING | PONG | CLOSE => 0,
            _ => self.of_payload(most),
        }
    }

    /// Unmasks the next `bytes` of the payload, where they stand.
    pub fn unmask(&mut self, bytes: &mut [u8]) {
        let mask = u64::from(u32::from_ne_bytes(self.mask)) * 0x1_0000_0001;
        let (words, rest) = bytes.as_chunks_mut::<8>();
        for word in words {
            *word = (u64::from_ne_bytes(*word) ^ mask).to_ne_bytes();
        }
        for (i, byte) in rest.iter_mut().enumerate() {
            *byte ^= self.mask[i & 3];
        }
        self.mask = u32::from_be_bytes(self.mask)
            .rotate_left(((bytes.len() & 3) as u32) * 8)
            .to_be_bytes();
        self.left -= bytes.len() as u64;
    }

    /// The last `count` bytes unmasked, all of one frame, will come again as
    /// the client sent them.
    pub fn come_again(&mut self, count: usize) {
        self.mask = u32::from_be_bytes(self.mask)
            .rotate_right(((count & 3) as u32) * 8)
            .to_be_bytes();
        self.left += count as u64;
    }

    fn of_payload(&self, most: usize) -> usize {
        usize::try_from(self.left).map_or(most, |left| left.min(most))
    }

    fn opcode(&self) -> u8 {
        self.header[0] & 0x0F
    }

    /// Takes a byte of a header; whether it is the last one.
    fn header_byte(&mut self, byte: u8) -> Result<bool, Fault> {
        self.header[usize::from(self.have)] = byte;
        self.have += 1;
        match usize::from(self.have) {
            1 => self.begins(byte)?,
            2 if byte & MASK == 0 => return Err(Fault::Unmasked),
            2 if self.opcode() >= CLOSE && usize::from(byte & !MASK) > SHORT => {
                return Err(Fault::Protocol);
            }
            have if have == self.header_len() => {
                self.have = 0;
                self.header_ends()?;
                return Ok(true);
            }
            _ => {}
        }
        Ok(false)
    }

    /// The length of the header, whose first two bytes have come.
    fn header_len(&self) -> usize {
        let length = match self.header[1] & !MASK {
            LENGTH_16 => 2,
            LENGTH_64 => 8,
            _ => 0,
        };
        2 + length + 4
    }

    fn begins(&mut self, first: u8) -> Result<(), Fault> {
        let last = first & FIN != 0;
        if first & 0x70 != 0 {
            return Err(Fault::Protocol);
        }
        #[cfg(feature = "mutants")]
        if self.opcode() == TEXT
            && (crate::mutant::active(crate::mutant::Mutant::WebsocketTextRead)
                || crate::mutant::active(crate::mutant::Mutant::LegacyWebsocketTextSkipped))
        {
            return Ok(());
        }
        match self.opcode() {
            TEXT => return Err(Fault::Text),
            CONTINUATION if self.in_message => self.in_message = !last,
            BINARY if !self.in_message => self.in_message = !last,
            CLOSE | PING | PONG if last => {}
            _ => return Err(Fault::Protocol),
        }
        Ok(())
    }

    fn header_ends(&mut self) -> Result<(), Fault> {
        let [_, second, a, b, c, d, e, f, g, h, ..] = self.header;
        let (length, fewest) = match second & !MASK {
            LENGTH_16 => (u16::from_be_bytes([a, b]).into(), SHORT as u64 + 1),
            LENGTH_64 => (u64::from_be_bytes([a, b, c, d, e, f, g, h]), 1 << 16),
            short => (short.into(), 0),
        };
        if length < fewest || length >> 63 != 0 {
            return Err(Fault::Length);
        }
        let end = self.header_len();
        self.mask.copy_from_slice(&self.header[end - 4..end]);
        self.left = length;
        self.control = match self.opcode() {
            PING => Some(Control::new(PONG)),
            CLOSE => Some(Control::new(CLOSE)),
            _ => None,
        };
        Ok(())
    }
}

/// A Pong or a Close of the server, as it goes out.
#[derive(Debug)]
pub struct Control([u8; 2 + SHORT]);

impl Control {
    fn new(opcode: u8) -> Box<Self> {
        let mut bytes = [0; 2 + SHORT];
        bytes[0] = FIN | opcode;
        Box::new(Self(bytes))
    }

    /// The Close that ends a connection with this `status`.
    pub fn close(status: u16) -> Box<Self> {
        let mut close = Self::new(CLOSE);
        close.push(&status.to_be_bytes());
        close
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0[..self.end()]
    }

    fn end(&self) -> usize {
        2 + usize::from(self.0[1])
    }

    fn push(&mut self, payload: &[u8]) {
        let end = self.end();
        self.0[end..end + payload.len()].copy_from_slice(payload);
        self.0[1] += payload.len() as u8;
    }

    /// The answer to a Close with this payload: its status alone.
    fn close_answer(mut self: Box<Self>) -> Result<Box<Self>, Fault> {
        match &self.as_bytes()[2..] {
            [] => {}
            [a, b, reason @ ..] if may_close(u16::from_be_bytes([*a, *b])) => {
                if std::str::from_utf8(reason).is_err() {
                    return Err(Fault::Protocol);
                }
                self.0[1] = 2;
            }
            _ => return Err(Fault::Protocol),
        }
        Ok(self)
    }
}

/// Whether a Close may carry this status (RFC 6455, section 7.4): one that is
/// defined for it, or one of the libraries and of the applications. Those from
/// 1016 to 2999 are for later versions and for extensions, and there is none
/// here.
fn may_close(status: u16) -> bool {
    matches!(status, 1000..=1003 | 1007..=1014 | 3000..=4999)
}

/// The longest header of a frame of the server.
pub const HEADER_BYTES: usize = 10;

/// The header of a binary frame of the server, which masks nothing: its
/// payload follows as it is.
pub struct Header([u8; HEADER_BYTES]);

impl Header {
    pub fn binary(length: usize) -> Self {
        let mut bytes = [0; HEADER_BYTES];
        bytes[0] = FIN | BINARY;
        #[cfg(feature = "mutants")]
        {
            bytes[0] = crate::mutant::websocket_frame(bytes[0]);
        }
        if length <= SHORT {
            bytes[1] = length as u8;
        } else if let Ok(length) = u16::try_from(length) {
            bytes[1] = LENGTH_16;
            bytes[2..4].copy_from_slice(&length.to_be_bytes());
        } else {
            bytes[1] = LENGTH_64;
            bytes[2..].copy_from_slice(&(length as u64).to_be_bytes());
        }
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8] {
        let end = match self.0[1] {
            LENGTH_16 => 4,
            LENGTH_64 => HEADER_BYTES,
            _ => 2,
        };
        &self.0[..end]
    }
}

#[cfg(test)]
pub(super) mod tests;
