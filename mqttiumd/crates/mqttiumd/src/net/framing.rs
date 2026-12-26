//! How MQTT packets stand on a connection: as they are (`Plain`), or in the
//! frames of another protocol (`ws::Framed`).
//!
//! `net::Task` and `tls::Task` are compiled for each: a connection has no
//! field and makes no test for a framing that is not its own.

use super::{ConnCore, FrameBytes, ScratchSource, Source, Turn, Wire, Write, tls};
use std::io;
use std::ops::Range;
use std::time::{Duration, Instant};

/// The time of the last bytes of a connection, from their first attempt: a
/// client that does not take them then sees a connection that broke.
pub(super) const LAST_BYTES_TIMEOUT: Duration =
    Duration::from_millis(if cfg!(test) { 250 } else { 1_000 });

/// The last bytes of a connection, while they leave. Its task does nothing
/// else.
pub(super) struct Ending {
    /// Why it ends.
    code: &'static str,
    bytes: Vec<u8>,
    sent: usize,
    until: Instant,
}

impl Ending {
    pub(super) fn new(code: &'static str, bytes: Vec<u8>) -> Self {
        Self {
            code,
            bytes,
            sent: 0,
            until: Instant::now() + LAST_BYTES_TIMEOUT,
        }
    }

    /// Writes what the socket takes. The rest waits until the socket takes more,
    /// or for a last attempt at the end of its time. An error, the reason of the
    /// end, once nothing more is to be done.
    fn turn(&mut self, core: &ConnCore) -> Result<Turn, &'static str> {
        while self.sent < self.bytes.len() {
            match core.write_socket(&self.bytes[self.sent..], &[]) {
                Ok(count) if count > 0 => self.sent += count,
                Err(error) if super::retryable(&error) && Instant::now() < self.until => {
                    if error.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    return Ok(Turn {
                        progress: false,
                        deadline: Some(self.until),
                        settled: false,
                    });
                }
                _ => break,
            }
        }
        Err(self.code)
    }
}

/// `Framing::ending` of a framing that keeps it in `slot`.
pub(super) fn ending_turn(
    slot: &mut Option<Box<Ending>>,
    core: &ConnCore,
) -> Option<Result<Turn, &'static str>> {
    slot.as_mut().map(|ending| ending.turn(core))
}

/// What the task of a connection asks of the framing of its packets.
pub(super) trait Framing: Send + 'static {
    /// The most bytes that `wrap` or `begin` puts before packets.
    const HEADER: usize;

    /// What a connection has with it on plain TCP.
    const WIRE: Wire;

    /// Where the parser takes the bytes of the packets.
    type Source<'a>: Source;

    /// The same on a TLS connection.
    type Opened<'a>: Source;

    /// The bytes of the packets among those of `socket`, for one turn.
    fn source<'a>(&'a mut self, socket: ScratchSource<'a>) -> Self::Source<'a>;

    /// The socket behind `source`: what the turn may read, and has read.
    fn socket<'s, 'a>(source: &'s mut Self::Source<'a>) -> &'s mut ScratchSource<'a>;

    /// Whether `source` took bytes that belong to no packet.
    fn moved(source: &Self::Source<'_>) -> bool;

    /// The memory of the bytes that the framing itself keeps of what has come:
    /// it counts as that of the packet that they come before.
    fn holds(&self) -> usize;

    /// The bytes of the packets among those of `plain`, which the TLS state keeps
    /// until they are taken. A framing that changes them does it in
    /// `copy`, where those `at` hold until the turn ends, with `rest`.
    fn opened<'a>(
        &'a mut self,
        plain: tls::Plaintext<'a>,
        copy: &'a mut [u8],
        at: &'a mut Range<usize>,
    ) -> Self::Opened<'a>;

    /// Nothing holds in the copy any more: what was not taken will be read
    /// again.
    fn rest(&mut self);

    /// The next bytes that the framing itself has to send, taken when no
    /// write is in progress: they go out before the next packet.
    fn own(&mut self) -> Option<Write>;

    /// Whether the write in progress is one that `own` gave. The output lane
    /// did not count it.
    fn writes_own(&self) -> bool;

    /// Whether `own` has something to give.
    fn owes(&self) -> bool;

    /// Whether `frame`, which leaves alone, is written from the buffer of the
    /// batches too, behind what `begin` puts there.
    fn copies(frame: &Write) -> bool;

    /// Puts before `frame`, which is written from where it stands, what goes
    /// before a packet.
    fn wrap(frame: &mut Write);

    /// How many bytes stand before the packet of `frame`, which left alone.
    /// `None`: it holds none, but what the framing had to send.
    fn before(frame: &Write) -> Option<usize>;

    /// Puts in `out` what goes before the packets of `batch`.
    fn begin(batch: &[Write], out: &mut Vec<u8>);

    /// The connection ends with `code`, and no write is in progress: its last
    /// bytes, if the client can read them.
    fn end(&mut self, core: &ConnCore, code: &'static str) -> Option<FrameBytes>;

    /// From now on, the turns of the task are those of `ending`.
    fn ends(&mut self, ending: Ending);

    /// A turn of the last bytes, if the connection is at them.
    fn ending(&mut self, core: &ConnCore) -> Option<Result<Turn, &'static str>>;

    /// Whether the connection is at its last bytes.
    fn is_ending(&self) -> bool;
}

/// The packets as they are, on a listener of MQTT.
pub(super) struct Plain;

impl Framing for Plain {
    const HEADER: usize = 0;
    const WIRE: Wire = Wire::Tcp;

    type Source<'a> = ScratchSource<'a>;

    type Opened<'a> = tls::Plaintext<'a>;

    #[inline(always)]
    fn source<'a>(&'a mut self, socket: ScratchSource<'a>) -> ScratchSource<'a> {
        socket
    }

    #[inline(always)]
    fn socket<'s, 'a>(source: &'s mut Self::Source<'a>) -> &'s mut ScratchSource<'a> {
        source
    }

    #[inline(always)]
    fn moved(_: &ScratchSource<'_>) -> bool {
        false
    }

    #[inline(always)]
    fn holds(&self) -> usize {
        0
    }

    #[inline(always)]
    fn opened<'a>(
        &'a mut self,
        plain: tls::Plaintext<'a>,
        _: &'a mut [u8],
        _: &'a mut Range<usize>,
    ) -> tls::Plaintext<'a> {
        plain
    }

    #[inline(always)]
    fn rest(&mut self) {}

    #[inline(always)]
    fn own(&mut self) -> Option<Write> {
        None
    }

    #[inline(always)]
    fn writes_own(&self) -> bool {
        false
    }

    #[inline(always)]
    fn owes(&self) -> bool {
        false
    }

    #[inline(always)]
    fn copies(_: &Write) -> bool {
        false
    }

    #[inline(always)]
    fn wrap(_: &mut Write) {}

    #[inline(always)]
    fn before(_: &Write) -> Option<usize> {
        Some(0)
    }

    #[inline(always)]
    fn begin(_: &[Write], _: &mut Vec<u8>) {}

    #[inline(always)]
    fn end(&mut self, _: &ConnCore, _: &'static str) -> Option<FrameBytes> {
        None
    }

    #[inline(always)]
    fn ends(&mut self, _: Ending) {}

    #[inline(always)]
    fn ending(&mut self, _: &ConnCore) -> Option<Result<Turn, &'static str>> {
        None
    }

    #[inline(always)]
    fn is_ending(&self) -> bool {
        false
    }
}
