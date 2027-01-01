//! One rustls connection and one bounded non-blocking task per secure transport.

use super::arrival::Place;
use super::input_turn::{InputSide, Opening, Stop, Took, read_what_came};
use super::intake::{Allowance, Behind};
use super::*;
use crate::security::HANDSHAKE_BYTES;
use crate::settings::HANDSHAKE_TIMEOUT;
use rustls::{CertificateError, Error, HandshakeKind, ProtocolVersion, ServerConnection};
use std::io::BufRead as _;
use std::ops::Range;

const TLS: SendCodes = SendCodes {
    zero: "tls_write_zero",
    io: "tls_write_io",
};
const READ_CHUNK: usize = 16 * 1024;
/// What rustls reads at a time, and all its buffer holds between two records.
/// Before each read it gives the buffer room for as much behind the record that
/// has begun, and its size doubles.
const TLS_READ: usize = 4096;
/// What that buffer may hold without being counted: half of what the default
/// limit of connections has for each one with TLS (`connection_limit`).
const BUFFER_OWN: usize = 2 * TLS_READ;
/// The most that it holds beside: a record of 16 KiB makes it 32 KiB.
pub(super) const RECORD_ROOM: usize = 32 * 1024 - BUFFER_OWN;
/// The longest record that never waits for room: that of eight acknowledgements
/// without a property. The place of each in the lane bounds what comes so.
const SHORT_RECORD: usize = 64;
// In the pinned ring TLS 1.3 provider, a record is a five byte header,
// 16-byte AEAD tag and one inner content-type byte beyond its plaintext.
const RECORD_OVERHEAD: usize = 22;
// The most plaintext a record carries, and what a connection seals ahead of
// its socket: a longer frame is sealed by records, each once the socket has
// taken the one before.
const RECORD_BODY: usize = 16 * 1024;

pub(super) struct Task<F = Plain> {
    pub core: Arc<ConnCore>,
    pub state: ServerConnection,
    pub framing: F,
    pub clock: Arc<BrokerClock>,
    /// The pinned-certificate policy that names the principal; None on a
    /// listener without client certificates (no principal).
    pub policy: Option<Arc<Policy>>,
    /// The lowest TLS version the listener accepts.
    pub min_version: ProtocolVersion,
    pub stalled: Option<Box<StalledState>>,
    pub machine: Machine,
    #[cfg(feature = "test-hooks")]
    pub trace: (crate::writer::Hooks, crate::events::Events),
}

enum Phase {
    Handshake { start: Instant, received: usize },
    Active,
}

/// What the task carries from one turn to the next.
pub(super) struct Machine {
    phase: Phase,
    parser: Parser,
    output: Option<Box<Encoded>>,
    /// When the peer last took a byte of the control output that waits; its
    /// first attempt, before that.
    control_pending: Option<Instant>,
    /// Frame correlations taken from the lane that could not be sealed.
    unsealed: Vec<Kept>,
    /// The frames taken from the output lane and the watermark published
    /// (`net::Watermark`).
    watermark: super::Watermark,
    /// The transport reported its end; the TLS state names the reason.
    eof: bool,
    /// The TLS state met a fatal error, the peer's alert or its own: no
    /// close_notify may follow (RFC 8446 §6.2).
    tls_failed: bool,
    eof_reported: bool,
    /// Readiness to read is owed (`net::Task::read_owed`): an active turn
    /// calls `recv` only while it is set; EAGAIN clears it, a readiness
    /// report of the reactor sets it.
    read_owed: bool,
    /// A short ciphertext read with nothing left in the TLS state ends the
    /// read debt (`input_turn`), as for a freshly accepted plain-TCP socket
    /// (`net::Task::short_rests`): every TLS transport is one. An edge that
    /// reported the end of the stream, an error or TCP urgent data clears it
    /// for the rest of the task's life (`Driven::readable`).
    short_rests: bool,
    /// The records of the peer, as far as the socket was read.
    records: Records,
    /// When the wait for more bytes of the record begun started: once every
    /// byte available was read, and again after each read that brings some.
    record_since: Option<Instant>,
    /// The size of the buffer of the TLS state, as its last read showed. Above
    /// `TLS_READ`, it is given back between two records
    /// (`Task::release_buffer`).
    buffer: usize,
    /// The time the handshake may take (`mqttiumd_tls_handshake_timeout`).
    handshake_timeout: Duration,
    /// Its place among the handshakes of its listener, until it ends.
    place: Option<Place>,
}

impl Machine {
    /// The handshake budget starts here.
    pub fn new() -> Self {
        Self {
            phase: Phase::Handshake {
                start: Instant::now(),
                received: 0,
            },
            parser: Parser::default(),
            output: None,
            control_pending: None,
            unsealed: Vec::new(),
            watermark: super::Watermark::default(),
            read_owed: true,
            short_rests: super::SHORT_RESTS_SUPPORTED,
            eof: false,
            tls_failed: false,
            eof_reported: false,
            records: Records::default(),
            record_since: None,
            buffer: 0,
            handshake_timeout: HANDSHAKE_TIMEOUT,
            place: None,
        }
    }

    /// This machine in `place`, after a wait whose edges asked for reads up
    /// to EAGAIN or not (`Driven::readable`).
    #[must_use]
    pub fn with_place(mut self, place: Place, must_drain: bool) -> Self {
        self.place = Some(place);
        self.short_rests &= !must_drain;
        self
    }

    /// This machine, its started packets given `timeout`.
    #[must_use]
    pub fn with_partial_timeout(mut self, timeout: Duration) -> Self {
        self.parser = Parser::with_partial_timeout(timeout);
        self
    }

    /// The instant at which the record begun times out, or the packet in
    /// progress. While a record is begun, only its own bytes can come: they
    /// have the time of a packet, and that of the packet is judged once the
    /// record is whole.
    fn input_deadline(&self) -> Option<Instant> {
        match self.record_since {
            Some(since) => Some(since + self.parser.timeout()),
            None => self.parser.deadline(),
        }
    }

    /// Why the input ends, if what a turn found no more bytes of has waited too
    /// long: the record begun, or else the packet in progress, as the parser
    /// said (`late`).
    fn waited(&mut self, late: Option<&'static str>) -> Option<&'static str> {
        if self.records.between() {
            return late;
        }
        let since = *self.record_since.get_or_insert_with(Instant::now);
        (since.elapsed() >= self.parser.timeout()).then_some("partial_packet_timeout")
    }

    /// Whether the record begun, if there is one, has room to be read to its end
    /// (`Allowance::room_for_record`). It needs what its buffer takes, or its own
    /// length, which its plaintext takes next. The parser has taken all the
    /// plaintext before it.
    fn record_has_room(&self, allowed: &mut Allowance) -> bool {
        let Some(length) = self.records.begun() else {
            return true;
        };
        if length <= SHORT_RECORD && self.buffer <= BUFFER_OWN {
            return true;
        }
        let buffer = (length + TLS_READ - 1).next_power_of_two();
        let buffer = buffer.min(BUFFER_OWN + RECORD_ROOM).max(self.buffer);
        let memory = length.max(buffer.saturating_sub(BUFFER_OWN));
        allowed.room_for_record(self.parser.coming().arrived + memory)
    }

    /// This machine, its handshake given `timeout`.
    #[must_use]
    pub fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }
}

/// The plaintext rustls already decrypted.
pub(super) struct Plaintext<'a> {
    tls: &'a mut ServerConnection,
    allowed: &'a mut Allowance,
}

/// How much plaintext `tls` holds that no packet has taken: rustls alone counts
/// it. Its answer comes with a look for a record in what was read, which finds
/// none: the last read has opened them all.
fn held(tls: &mut ServerConnection) -> usize {
    tls.process_new_packets()
        .map_or(0, |state| state.plaintext_bytes_to_read())
}

/// The memory of what `tls` holds so. rustls keeps a record until its last byte
/// is taken, and does not tell what has been taken of the first one: this one
/// counts as the `longest` of the last read.
fn memory(tls: &mut ServerConnection, longest: usize) -> usize {
    let held = held(tls);
    let first = tls.reader().into_first_chunk().map_or(0, <[u8]>::len);
    if first == 0 {
        return held;
    }
    held + longest.saturating_sub(first)
}

impl Source for Plaintext<'_> {
    /// The first of the records opened: a turn reads the socket itself, and
    /// ends the time of the read before.
    fn ahead(&mut self, _observed: &mut Option<FrameObservation>) -> Result<&[u8], &'static str> {
        match self.tls.reader().into_first_chunk() {
            Ok(bytes) => plain_ended(Ok(bytes.len()), false).map(|_| bytes),
            Err(error) => plain_ended(Err(error), false).map(|_| &[][..]),
        }
    }

    fn pass(&mut self, count: usize) {
        self.tls.reader().consume(count);
    }

    fn pull(&mut self, into: &mut [u8], partial: bool) -> Result<usize, &'static str> {
        read_plain(self.tls, into, partial)
    }

    fn room_for(&mut self, header: codec::Header, arrived: usize) -> Option<usize> {
        let held = held(self.tls);
        if header.remaining - arrived <= held {
            return Some(header.remaining);
        }
        (self.allowed).room_for(header, header.encoded_len + arrived + held)
    }

    /// The bytes that rustls holds are appended to the body: no room is
    /// zeroed for them.
    fn pull_body(
        &mut self,
        body: &mut FrameBytes,
        filled: usize,
        total: usize,
        partial: bool,
    ) -> Result<usize, &'static str> {
        let mut reader = self.tls.reader();
        let held = match reader.fill_buf() {
            Ok(held) => held,
            Err(error) => return plain_ended(Err(error), partial),
        };
        let count = held.len().min(total - filled);
        grow_body(body, filled + count, total)?;
        body.extend_from_slice(&held[..count]);
        reader.consume(count);
        plain_ended(Ok(count), partial)
    }
}

/// The same, for a framing that changes it: rustls only lends it to be read.
/// `at` says where the first of what it still holds stands in `copy`.
pub(super) struct Copied<'a> {
    pub plain: Plaintext<'a>,
    pub copy: &'a mut [u8],
    pub at: &'a mut Range<usize>,
}

impl super::ws::Bytes for Copied<'_> {
    fn at_hand(&mut self) -> &mut [u8] {
        &mut self.copy[self.at.clone()]
    }

    fn refill(&mut self, partial: bool) -> Result<usize, &'static str> {
        let mut reader = self.plain.tls.reader();
        let count = reader.fill_buf().map(|held| {
            let count = held.len().min(self.copy.len());
            self.copy[..count].copy_from_slice(&held[..count]);
            count
        });
        let count = plain_ended(count, partial)?;
        *self.at = 0..count;
        Ok(count)
    }

    fn take(&mut self, count: usize) {
        self.plain.tls.reader().consume(count);
        self.at.start += count;
    }

    fn read_into(&mut self, partial: bool, into: &mut [u8]) -> Result<usize, &'static str> {
        read_plain(self.plain.tls, into, partial)
    }

    fn room_for(&mut self, header: codec::Header, came: usize) -> Option<usize> {
        let held = held(self.plain.tls);
        self.plain.allowed.room_for(header, came + held)
    }

    /// As for `Plaintext`: the reads of the socket end a turn, not these.
    fn all_read(&self) -> bool {
        false
    }
}

fn read_plain(
    tls: &mut ServerConnection,
    into: &mut [u8],
    partial: bool,
) -> Result<usize, &'static str> {
    plain_ended(tls.reader().read(into), partial)
}

/// What a read of plaintext gave the parser: bytes, none now, or the end of
/// the peer's input.
fn plain_ended(read: io::Result<usize>, partial: bool) -> Result<usize, &'static str> {
    match read {
        Ok(0) => Err(if partial {
            "truncated_packet"
        } else {
            "tls_close_notify"
        }),
        Ok(count) => Ok(count),
        Err(error) if retryable(&error) => Ok(0),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Err(if partial {
            "truncated_packet"
        } else {
            "tls_eof"
        }),
        Err(_) => Err("tls_plaintext_read"),
    }
}

/// Where the bytes read from the socket stand in the records that carry them.
#[derive(Default)]
struct Records {
    /// The header of the record being read, and how much of it has come.
    header: ([u8; 5], usize),
    /// Its length, header included, once that has come.
    length: usize,
    /// What is still to come of its body.
    missing: usize,
    /// One has ended since `Records::ended`.
    ended: bool,
    /// The length of the longest that the last read has ended.
    longest: usize,
}

impl Records {
    /// No record has begun that is not whole.
    const fn between(&self) -> bool {
        self.header.1 == 0 && self.missing == 0
    }

    /// The length of the one that has begun, once its header has come.
    fn begun(&self) -> Option<usize> {
        (self.missing > 0).then_some(self.length)
    }

    /// The bytes that have come of the one that has begun.
    fn came(&self) -> usize {
        match self.begun() {
            Some(length) => length - self.missing,
            None => self.header.1,
        }
    }

    /// Those that are to come, as far as is known.
    const fn rest(&self) -> usize {
        if self.header.1 > 0 {
            self.header.0.len() - self.header.1
        } else {
            self.missing
        }
    }

    /// Whether one has ended since the last time.
    fn ended(&mut self) -> bool {
        std::mem::take(&mut self.ended)
    }

    fn follow(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let (header, came) = &mut self.header;
            let take;
            if self.missing > 0 {
                take = bytes.len().min(self.missing);
                self.missing -= take;
                if self.missing == 0 {
                    self.ended = true;
                    self.longest = self.longest.max(self.length);
                }
            } else {
                take = bytes.len().min(header.len() - *came);
                header[*came..*came + take].copy_from_slice(&bytes[..take]);
                *came += take;
                if *came == header.len() {
                    *came = 0;
                    self.missing = usize::from(u16::from_be_bytes([header[3], header[4]]));
                    self.length = header.len() + self.missing;
                    self.ended |= self.missing == 0;
                }
            }
            bytes = &bytes[take..];
        }
    }
}

/// The socket as rustls reads it. `short` notes a read that returned data
/// but less than it asked for: the socket held no more at that instant.
struct Ciphertext<'a> {
    core: &'a ConnCore,
    records: &'a mut Records,
    /// `Machine::buffer`.
    buffer: &'a mut usize,
    at_most: usize,
    short: bool,
}

impl io::Read for Ciphertext<'_> {
    /// One socket `recv`. An `Interrupted` or one-shot `TimedOut` error is
    /// returned to `read_ciphertext` so the turn yields to the reactor's
    /// `TURNS` / `BURST_TIME` bounds rather than looping unboundedly inside
    /// one turn.
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        let buffer = (self.records.came() + into.len()).next_power_of_two();
        #[cfg(test)]
        if buffer < *self.buffer {
            self.core.probes.tls_buffers.lock().unwrap().push(buffer);
        }
        *self.buffer = buffer;
        let at_most = into.len().min(self.at_most);
        let into = &mut into[..at_most];
        #[cfg(test)]
        let mut asked = into.len();
        #[cfg(not(test))]
        let asked = into.len();
        #[cfg(test)]
        self.core
            .probes
            .socket_reads
            .fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        let result = match self.core.probes.scripted_reads.lock().unwrap().pop_front() {
            Some(super::ScriptedRead::Interrupted) => {
                Err(io::Error::from(io::ErrorKind::Interrupted))
            }
            Some(super::ScriptedRead::TimedOut) => Err(io::Error::from(io::ErrorKind::TimedOut)),
            Some(super::ScriptedRead::AtMost(most)) => {
                asked = most.min(asked);
                (&self.core.stream).read(&mut into[..asked])
            }
            None => {
                if let Some((reached, release)) = self.core.probes.read_hold.lock().unwrap().take()
                {
                    let _ = reached.send(());
                    let _ = release.recv();
                }
                (&self.core.stream).read(into)
            }
        };
        #[cfg(not(test))]
        let result = (&self.core.stream).read(into);
        let count = result?;
        self.short = count != 0 && count < asked;
        self.core.note_received(count);
        self.records.follow(&into[..count]);
        Ok(count)
    }
}

/// A read that brings nothing and asks the system nothing: it notes the
/// room it was offered, if it was.
struct Nothing(Option<usize>);

impl io::Read for Nothing {
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        self.0 = Some(into.len());
        Err(io::ErrorKind::WouldBlock.into())
    }
}

/// The socket as rustls writes its control records to it: one socket
/// write per call. An interruption by a signal is returned to the turn,
/// which is runnable again at once (`Flush::Interrupted`).
struct CiphertextOut<'a> {
    core: &'a ConnCore,
}

impl io::Write for CiphertextOut<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.core.write_socket(bytes, &[])
    }

    fn write_vectored(&mut self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        #[cfg(test)]
        if let Some(result) = self.core.test_write(
            bufs.iter()
                .find(|buf| !buf.is_empty())
                .map_or(&[], |buf| buf),
        ) {
            return result;
        }
        (&self.core.stream).write_vectored(bufs)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn tls_failure(error: &Error) -> &'static str {
    match error {
        Error::NoCertificatesPresented => "tls_client_certificate_missing",
        Error::InvalidCertificate(CertificateError::ApplicationVerificationFailure) => {
            "tls_identity_not_allowed"
        }
        Error::InvalidCertificate(
            CertificateError::Expired
            | CertificateError::NotValidYet
            | CertificateError::ExpiredContext { .. }
            | CertificateError::NotValidYetContext { .. },
        ) => "tls_certificate_time",
        Error::InvalidCertificate(_) => "tls_certificate_invalid",
        Error::PeerIncompatible(_) => "tls_protocol_incompatible",
        Error::FailedToGetCurrentTime => "tls_certificate_clock",
        _ => "tls_protocol_error",
    }
}

/// What one attempt to read TLS ciphertext produced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CipherRead {
    /// `count` bytes read (0 on EOF after recording `machine.eof`) and whether
    /// the socket returned fewer bytes than asked.
    Bytes { count: usize, short: bool },
    /// `WouldBlock` (`EAGAIN`) or rustls wants no read right now.
    Drained,
    /// `Interrupted` or one-shot `TimedOut`: read debt stays owed; the task
    /// yields with `progress = true` so the next bounded reactor turn retries.
    Retry,
}

/// What one attempt at the control records left.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flush {
    /// The socket took this many bytes: zero when it took none or nothing
    /// was queued.
    Sent(usize),
    /// A signal interrupted the write: nothing left, and the socket's room
    /// is unknown. The task is runnable at once, behind the other ready
    /// tasks of its reactor; waiting for writability would rest it on an
    /// edge the socket may never raise.
    Interrupted,
}

/// A frame, or a coalesced batch, whose records leave.
struct Encoded {
    frame: Write,
    batch: Vec<Kept>,
    /// The record in progress.
    ciphertext: Vec<u8>,
    /// What the socket has taken of it.
    offset: usize,
    /// The bytes of `frame` sealed so far, this record included: none of a
    /// frame with message expiry until the socket takes a byte of it
    /// (`Task::begin`).
    sealed: usize,
    /// When the peer last took a byte of it; its beginning, before the first.
    advanced: Instant,
    /// Its last attempt; its beginning, before the first.
    tried: Instant,
}

impl Encoded {
    fn into_kept(self) -> Vec<Kept> {
        if self.batch.is_empty() {
            vec![self.frame.into()]
        } else {
            self.batch
        }
    }

    fn frame_count(&self) -> usize {
        self.batch.len().max(1)
    }
}

/// What `Task::begin` made of a frame with message expiry.
enum Begun {
    /// The socket took a byte of its first record, sealed.
    Sealed,
    /// The socket took nothing; whether to ask it again at once.
    Waits(bool),
    /// It expired before its first byte, and is reported.
    Expired,
}

/// What `Task::next_write` made of the output lane.
enum Next {
    /// No frame; whether the attempt advanced anything all the same.
    Idle(bool),
    /// A frame beyond one record, its first record sealed, or a frame with
    /// message expiry, nothing of it sealed (`Task::begin`), boxed with the
    /// time of its write.
    Boxed(Box<Encoded>),
    /// One record in `ReactorScratch::ciphertext` sealing the frames left
    /// in `ReactorScratch::write_batch`: one frame without message expiry,
    /// or a coalesced batch, and the time of its write, read before sealing
    /// as for a boxed frame. Boxed only if its first write does not take it
    /// whole (`Task::write_sealed`).
    Sealed(Instant),
}

/// The frames of a record sealed into the scratch that its first write did
/// not take whole, boxed with what remains and the time of their write.
#[cold]
#[inline(never)]
fn spill(scratch: &mut ReactorScratch, offset: usize, advanced: Instant) -> Box<Encoded> {
    let (frame, batch) = if scratch.write_batch.len() == 1 {
        (scratch.write_batch.pop().expect("len == 1"), Vec::new())
    } else {
        let batch = scratch.write_batch.drain(..).map(Kept::from).collect();
        let frame = Write {
            correlation: None,
            bytes: FrameBytes::empty(),
            payload: None,
            expiry: None,
            report: WriteReport::None,
            live: None,
        };
        (frame, batch)
    };
    Box::new(Encoded {
        sealed: frame.total_len(),
        frame,
        batch,
        ciphertext: std::mem::take(&mut scratch.ciphertext),
        offset,
        advanced,
        tried: advanced,
    })
}

/// The bytes a record adds around its plaintext under the negotiated
/// suite: TLS 1.3, header, content type and tag (22); TLS 1.2 AES-GCM,
/// header, explicit nonce and tag (29); TLS 1.2 ChaCha20-Poly1305, header
/// and tag (21). Any other suite is refused (none is offered).
fn record_overhead(tls: &ServerConnection) -> Result<usize, &'static str> {
    use rustls::CipherSuite as Suite;
    match tls.negotiated_cipher_suite().map(|suite| suite.suite()) {
        Some(
            Suite::TLS13_AES_128_GCM_SHA256
            | Suite::TLS13_AES_256_GCM_SHA384
            | Suite::TLS13_CHACHA20_POLY1305_SHA256,
        ) => Ok(RECORD_OVERHEAD),
        Some(
            Suite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256
            | Suite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
            | Suite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256
            | Suite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
        ) => Ok(29),
        Some(
            Suite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256
            | Suite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
        ) => Ok(21),
        _ => Err("tls_application_boundary"),
    }
}

/// The header of the record that seals `body` bytes.
fn record_header(tls: &ServerConnection, body: usize) -> Result<[u8; 5], &'static str> {
    let length = u16::try_from(body + record_overhead(tls)? - 5)
        .map_err(|_| "tls_application_boundary")?
        .to_be_bytes();
    Ok([0x17, 3, 3, length[0], length[1]])
}

/// Seals into `ciphertext` the record of `frame` that follows its first
/// `sealed` bytes: `RECORD_BODY` bytes, or what is left. Returns the bytes
/// of the frame sealed with it.
fn seal_next(
    tls: &mut ServerConnection,
    frame: &Write,
    sealed: usize,
    ciphertext: &mut Vec<u8>,
) -> Result<usize, &'static str> {
    let total = frame.total_len();
    if total > MAX_WRITE_BYTES {
        return Err("tls_application_boundary");
    }
    let end = total.min(sealed + RECORD_BODY);
    let head = frame.bytes.as_slice();
    let payload = frame
        .payload
        .as_ref()
        .map_or(&[][..], SharedBytes::as_slice);
    let of_head = &head[sealed.min(head.len())..end.min(head.len())];
    let of_payload = &payload[sealed.saturating_sub(head.len())..end.saturating_sub(head.len())];
    if of_head.is_empty() {
        seal_record(tls, of_payload, &[], ciphertext)?;
    } else {
        seal_record(tls, of_head, of_payload, ciphertext)?;
    }
    Ok(end)
}

/// Seals `header` then `payload`, `RECORD_BODY` bytes at most, as one
/// record into `ciphertext`, which it clears first.
fn seal_record(
    tls: &mut ServerConnection,
    header: &[u8],
    payload: &[u8],
    ciphertext: &mut Vec<u8>,
) -> Result<(), &'static str> {
    let total = header.len() + payload.len();
    if total == 0 || total > RECORD_BODY || tls.wants_write() {
        return Err("tls_application_boundary");
    }
    let expected = total + record_overhead(tls)?;
    ciphertext.clear();
    ciphertext
        .try_reserve_exact(expected)
        .map_err(|_| "allocation_failed")?;
    // Control output was drained. Seal exactly these bytes and verify their
    // ciphertext extent before letting any record near the transport.
    // An unexpected key-update/alert insertion fails closed at this boundary.
    // Header and payload share the record: the two slices of one vectored
    // write are sealed together, without a copy that joins them. A short
    // pair is joined on the stack: a vectored write allocates its list.
    let mut writer = tls.writer();
    let written = if payload.is_empty() {
        writer.write(header)
    } else if total <= 2048 {
        let mut stack = [0u8; 2048];
        stack[..header.len()].copy_from_slice(header);
        stack[header.len()..total].copy_from_slice(payload);
        writer.write(&stack[..total])
    } else {
        writer.write_vectored(&[io::IoSlice::new(header), io::IoSlice::new(payload)])
    };
    if written.map_err(|_| "tls_application_encode")? != total {
        return Err("tls_application_buffer");
    }
    // The default Write::write_vectored accepts only its first nonempty
    // slice: this extracts one record, within the bound.
    let mut sink = BoundedCiphertext {
        bytes: ciphertext,
        limit: expected,
    };
    tls.write_tls(&mut sink)
        .map_err(|_| "tls_application_encode")?;
    if tls.wants_write() || ciphertext.len() != expected {
        return Err("tls_application_boundary");
    }
    Ok(())
}

/// Cap the extraction sink even if the upstream representation changes.
struct BoundedCiphertext<'a> {
    bytes: &'a mut Vec<u8>,
    limit: usize,
}
impl io::Write for BoundedCiphertext<'_> {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        if input.len() > self.limit - self.bytes.len() {
            return Err(io::Error::other(
                "TLS frame ciphertext exceeds expected extent",
            ));
        }
        self.bytes.extend_from_slice(input);
        Ok(input.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<F: Framing> Task<F> {
    #[cfg(feature = "test-hooks")]
    fn armed(&self, name: &str) -> bool {
        self.trace
            .0
            .directory
            .as_ref()
            .is_some_and(|dir| std::fs::remove_file(dir.join(name)).is_ok())
    }

    /// A test run can hold an ending task before its last act: while
    /// `hold-tls-finish` exists the task marks `held-tls-finish` and waits,
    /// whatever cancelled it, for at most 30 s. Test builds only; it keeps
    /// this reactor thread.
    #[cfg(feature = "test-hooks")]
    fn hold_finish(&self) {
        let Some(directory) = self.trace.0.directory.as_ref() else {
            return;
        };
        let held = directory.join("held-tls-finish");
        let start = std::time::Instant::now();
        while directory.join("hold-tls-finish").exists()
            && start.elapsed() < std::time::Duration::from_secs(30)
        {
            let _ = std::fs::write(&held, b"");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let _ = std::fs::remove_file(&held);
    }

    #[cfg(feature = "test-hooks")]
    fn observe_boundary(
        &self,
        point: &'static str,
        frame: &Write,
        sent: usize,
    ) -> Result<(), &'static str> {
        let (effect, connection) = frame.correlation.ok_or("tls_hook_missing_frame")?;
        self.trace.0.barrier_fields(point, serde_json::json!({
            "point": point,
            "connection": connection.generation.get().to_string(),
            "details": {
                "effect": format!("{}/{}/{}",effect.epoch.get(),effect.owner.get(),effect.sequence.get()),
                "ciphertext_bytes_sent": sent,
            },
        }), &self.trace.1, &self.core.cancelled)
            .map_err(|_| "tls_hook_failed")
    }

    /// One read of ciphertext into the TLS state (`Ciphertext`).
    fn read_ciphertext(
        &mut self,
        limit: usize,
        handshake: bool,
    ) -> Result<CipherRead, &'static str> {
        if !self.state.wants_read() || (!handshake && !self.machine.read_owed) {
            return Ok(CipherRead::Drained);
        }
        // It reads only once all the plaintext has been taken.
        self.machine.records.longest = 0;
        let mut reader = Ciphertext {
            core: &self.core,
            records: &mut self.machine.records,
            buffer: &mut self.machine.buffer,
            at_most: limit.min(READ_CHUNK),
            short: false,
        };
        let read = self.state.read_tls(&mut reader);
        let short = reader.short;
        if handshake {
            // One of its messages may be in several records, which stay there.
            self.machine.buffer = self.machine.buffer.max(BUFFER_OWN);
        }
        match read {
            Ok(0) if handshake => Err("tls_handshake_eof"),
            Ok(count) => {
                self.machine.eof |= count == 0;
                if let Err(error) = self.state.process_new_packets() {
                    self.machine.tls_failed = true;
                    // A best-effort fatal alert carries no application data.
                    if handshake {
                        let mut writer = &self.core.stream;
                        let _ = self.state.write_tls(&mut writer);
                    }
                    return Err(tls_failure(&error));
                }
                Ok(CipherRead::Bytes { count, short })
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => Ok(CipherRead::Retry),
            Err(error) if retryable(&error) => {
                // Only EAGAIN proves the socket drained (`net::read_some`).
                if super::clears_read_debt(&error) {
                    self.machine.read_owed = false;
                    Ok(CipherRead::Drained)
                } else {
                    Ok(CipherRead::Retry)
                }
            }
            Err(_) => Err("tls_read_io"),
        }
    }

    /// Gives back what the buffer of the TLS state took for a long record, up
    /// to 32 KiB that a client at rest would keep: it has `TLS_READ` again
    /// once a read finds it empty, even one that brings nothing. The TLS state
    /// reads nothing while it holds more than 16 KiB of plaintext, nor after the
    /// goodbye of the client: the buffer stays then, and counts.
    fn release_buffer(&mut self) {
        if self.machine.buffer > TLS_READ && self.machine.records.between() {
            let mut offered = Nothing(None);
            let _ = self.state.read_tls(&mut offered);
            if let Some(buffer) = offered.0 {
                self.machine.buffer = buffer;
                #[cfg(test)]
                self.core.probes.tls_buffers.lock().unwrap().push(buffer);
            }
        }
    }

    /// One attempt at the queued control records.
    fn send_control(&mut self) -> Result<Flush, &'static str> {
        let mut writer = CiphertextOut { core: &self.core };
        // Only its records know how many bytes they are: none counts as the last.
        match Sent::of(self.state.write_tls(&mut writer), usize::MAX, &TLS) {
            Sent::Failed(code) => Err(code),
            Sent::Interrupted => Ok(Flush::Interrupted),
            sent => Ok(Flush::Sent(sent.count())),
        }
    }

    /// `send_control`, between two frames. Once active, a control output has
    /// the limit of a write (`Machine::control_pending`, from its first
    /// attempt), judged only after an attempt that leaves some of it. The
    /// handshake's deadline bounds its own (`handshake_turn`).
    fn flush_control(&mut self) -> Result<Flush, &'static str> {
        if !self.state.wants_write() {
            return Ok(Flush::Sent(0));
        }
        if !matches!(self.machine.phase, Phase::Active) {
            return self.send_control();
        }
        let mut advanced = match self.machine.control_pending {
            Some(advanced) => advanced,
            None => self.core.write_now(),
        };
        self.machine.control_pending = Some(advanced);
        let flushed = self.send_control()?;
        if !self.state.wants_write() {
            self.machine.control_pending = None;
            return Ok(flushed);
        }
        let now = self.core.write_now();
        if matches!(flushed, Flush::Sent(count) if count > 0) {
            advanced = now;
        }
        if now >= self.core.write_limit(advanced) {
            return Err("tls_control_write_timeout");
        }
        self.machine.control_pending = Some(advanced);
        Ok(flushed)
    }

    /// RFC 8446 §6.1: close_notify precedes the end of the write side unless
    /// an error alert was sent. Only the close the core decided says it
    /// (`cancelled`: a DISCONNECT, a refusal after its reply, Keep Alive, a
    /// take-over, the shutdown), the peer's end of input included: the
    /// transport stays open for output past that end (`Incoming::InputEnded`)
    /// and every reply owed has left through the output turn before the core
    /// closes it. No alert on a TLS state that met a fatal error, a sealed
    /// frame that did not leave whole or was never written (the alert would
    /// not decrypt), a frame left in the lane (unknown when the lane is
    /// poisoned), or a control record past its limit: the peer then sees a
    /// truncated stream. The attempts never wait, and each first checks that
    /// limit: a peer that does not read gets the end of the transport alone.
    /// The end that the framing says has the alert behind it (`last_words`).
    fn close_notify(&mut self, code: &'static str) {
        let control_expired = |machine: &Machine| {
            machine
                .control_pending
                .is_some_and(|advanced| advanced.elapsed() >= SHORT_WRITE_TIMEOUT)
        };
        let all_said = code == "cancelled" && self.core.outgoing_is_empty();
        if !all_said
            || !self.between_records()
            || (self.state.wants_write() && control_expired(&self.machine))
        {
            return;
        }
        self.state.send_close_notify();
        // The control record left of an earlier turn, if any, then the
        // alert: a few records, a bounded number of attempts.
        for _ in 0..8 {
            if !self.state.wants_write() || control_expired(&self.machine) {
                break;
            }
            let mut writer = &self.core.stream;
            if !matches!(self.state.write_tls(&mut writer), Ok(count) if count != 0) {
                break;
            }
        }
    }

    /// Whether what follows can be read: the handshake is over, no error ended
    /// the TLS state, and every record sealed has left whole.
    fn between_records(&self) -> bool {
        matches!(self.machine.phase, Phase::Active)
            && !self.machine.tls_failed
            && self.machine.output.is_none()
            && self.machine.unsealed.is_empty()
    }

    /// The last bytes of the framing, as they leave: what the TLS state still had
    /// to send, their record, then the close_notify alert. `None` when it has none
    /// to send, or the client could not read them.
    fn last_words(&mut self, code: &'static str) -> Option<Vec<u8>> {
        if !self.between_records() {
            return None;
        }
        let last = self.framing.end(&self.core, code)?;
        // The answer to a key update leaves before a record is sealed.
        let _ = self.state.writer().write(&[]);
        let mut bytes = Vec::new();
        self.take_control(&mut bytes)?;
        let mut record = Vec::new();
        seal_record(&mut self.state, &last, &[], &mut record).ok()?;
        bytes.append(&mut record);
        self.state.send_close_notify();
        self.take_control(&mut bytes)?;
        Some(bytes)
    }

    /// Puts in `bytes` the control records that the TLS state has to send.
    fn take_control(&mut self, bytes: &mut Vec<u8>) -> Option<()> {
        while self.state.wants_write() {
            self.state.write_tls(bytes).ok()?;
        }
        Some(())
    }

    /// One turn of the handshake. Its reads may take the client's last
    /// flight and, behind it, the records of its first packets (its
    /// CONNECT), which the TLS state decrypts and only the first input turn
    /// of the active phase frames and records heard: from its first read
    /// the turn counts as reading (`Connection::may_have_heard_since`), and
    /// it still does when it ends the handshake with plaintext waiting: the
    /// turn that frames it clears it at its end (`ConnCore::note_input`).
    /// Every other end of the turn clears it: one waiting
    /// for the client, a failure (the transport then ends), or the switch
    /// to the active phase with nothing decrypted.
    fn handshake_turn(&mut self, start: Instant, received: usize) -> Result<Turn, &'static str> {
        let turn = self.handshake_steps(start, received);
        let carried =
            turn.is_ok() && matches!(self.machine.phase, Phase::Active) && !self.state.wants_read();
        if !carried {
            self.core.reading.store(NOT_READING, Ordering::Release);
        }
        #[cfg(test)]
        if turn.is_ok() && matches!(self.machine.phase, Phase::Active) {
            probes::play(&self.core.probes.after_read_turn);
        }
        turn
    }

    fn handshake_steps(
        &mut self,
        start: Instant,
        mut received: usize,
    ) -> Result<Turn, &'static str> {
        let mut progress = false;
        // The deadline is judged once the bytes available have been read
        // (`sent == 0 && read == 0` below): a handshake whose bytes arrived
        // in time and are read late, after a stall of the broker, goes on.
        let end = crate::gaps::judged_at(start, start + self.machine.handshake_timeout);
        while self.state.is_handshaking() || self.state.wants_write() {
            if received >= HANDSHAKE_BYTES {
                return Err("tls_handshake_bytes");
            }
            let sent = match self.flush_control()? {
                Flush::Sent(sent) => sent,
                // Runnable at once: the next turn checks the deadline
                // first, after the other ready tasks of the reactor.
                Flush::Interrupted => {
                    return Ok(Turn {
                        progress: true,
                        deadline: Some(end),
                        settled: false,
                    });
                }
            };
            self.core.reading.store(READING, Ordering::SeqCst);
            let read = match self.read_ciphertext(HANDSHAKE_BYTES - received, true)? {
                CipherRead::Bytes { count, .. } => count,
                CipherRead::Drained => 0,
                // Runnable at once: yield the turn so the next turn checks the
                // handshake deadline and lets other ready tasks run.
                CipherRead::Retry => {
                    return Ok(Turn {
                        progress: true,
                        deadline: Some(end),
                        settled: false,
                    });
                }
            };
            received += read;
            self.machine.phase = Phase::Handshake { start, received };
            if sent == 0 && read == 0 {
                if Instant::now() >= end {
                    return Err("tls_handshake_deadline");
                }
                return Ok(Turn {
                    progress,
                    deadline: Some(end),
                    settled: false,
                });
            }
            progress = true;
        }
        if self
            .state
            .protocol_version()
            .is_none_or(|version| u16::from(version) < u16::from(self.min_version))
            || !matches!(
                self.state.handshake_kind(),
                Some(HandshakeKind::Full | HandshakeKind::FullWithHelloRetryRequest)
            )
        {
            return Err("tls_handshake_profile");
        }
        let at = Instant::now();
        let elapsed = at.saturating_duration_since(start);
        if let Some(policy) = &self.policy {
            let principal = self
                .state
                .peer_certificates()
                .and_then(|chain| chain.first())
                .and_then(|leaf| policy.certificate(leaf))
                .ok_or("tls_identity_not_allowed")?;
            self.core
                .principal
                .as_deref()
                .ok_or("tls_duplicate_authentication")?
                .set(principal)
                .map_err(|_| "tls_duplicate_authentication")?;
        }
        self.machine.place = None;
        if self
            .core
            .push_incoming_one(Incoming::Authenticated { at, elapsed })
            .map_err(|_| "tls_authentication_receipt")?
            .is_some()
        {
            return Err("tls_authentication_receipt");
        }
        self.machine.phase = Phase::Active;
        // Handshake reads ignore the read debt: the last of them may have
        // taken application records after an earlier one saw EAGAIN, and no
        // edge will report them. The first active turn owes a read.
        self.machine.read_owed = true;
        // Application data may already be decrypted: the next turn reads it.
        Ok(Turn {
            progress: true,
            deadline: None,
            settled: false,
        })
    }

    /// The next frame, sealed.
    fn next_write(&mut self, scratch: &mut ReactorScratch) -> Result<Next, &'static str> {
        // Empty plaintext flushes a queued peer KeyUpdate response into the
        // control lane without creating an application record.
        let _ = self
            .state
            .writer()
            .write(&[])
            .map_err(|_| "tls_control_encode")?;
        if self.state.wants_write() {
            return Ok(Next::Idle(self.flush_control()? != Flush::Sent(0)));
        }
        let own = self.framing.own();
        let of_framing = own.is_some();
        scratch.write_batch.extend(own);
        if !of_framing {
            if self.stalled.as_ref().is_some_and(|s| !s.reports.is_empty()) {
                return Ok(Next::Idle(false));
            }
            self.core
                .pop_outgoing_batch(
                    &mut scratch.write_batch,
                    true,
                    const { RECORD_BODY - F::HEADER },
                    MAX_COALESCE_FRAMES,
                )
                .map_err(|()| "output_producer_closed")?;
            if scratch.write_batch.is_empty() {
                return Ok(Next::Idle(false));
            }
            self.machine.watermark.took(scratch.write_batch.len());
        }
        // A coalesced batch, or one frame without expiry within one record:
        // sealed into the scratch, with no box unless its first write leaves
        // some of it (`write_sealed`). The time of its write starts here,
        // before sealing, as a boxed frame's does.
        if scratch.write_batch.len() > 1
            || (scratch.write_batch[0].expiry.is_none()
                && scratch.write_batch[0].total_len() <= const { RECORD_BODY - F::HEADER })
        {
            let time = self.core.write_now();
            let sealed = if let [frame] = scratch.write_batch.as_mut_slice()
                && (of_framing || !F::copies(frame))
            {
                if !of_framing {
                    F::wrap(frame);
                }
                seal_record(
                    &mut self.state,
                    &frame.bytes,
                    frame
                        .payload
                        .as_ref()
                        .map_or(&[][..], SharedBytes::as_slice),
                    &mut scratch.ciphertext,
                )
            } else {
                scratch.coalesce_bytes.clear();
                F::begin(&scratch.write_batch, &mut scratch.coalesce_bytes);
                for f in &scratch.write_batch {
                    f.append_to_vec(&mut scratch.coalesce_bytes);
                }
                seal_record(
                    &mut self.state,
                    &scratch.coalesce_bytes,
                    &[],
                    &mut scratch.ciphertext,
                )
            };
            if let Err(code) = sealed {
                self.machine
                    .unsealed
                    .extend(scratch.write_batch.drain(..).map(Kept::from));
                return Err(code);
            }
            return Ok(Next::Sealed(time));
        }
        let time = self.core.write_now();
        let mut frame = scratch.write_batch.pop().expect("len == 1");
        F::wrap(&mut frame);
        let mut ciphertext = Vec::new();
        let sealed = if frame.expiry.is_some() {
            0
        } else {
            match seal_next(&mut self.state, &frame, 0, &mut ciphertext) {
                Ok(sealed) => sealed,
                Err(code) => {
                    self.machine.unsealed.push(frame.into());
                    return Err(code);
                }
            }
        };
        Ok(Next::Boxed(Box::new(Encoded {
            frame,
            batch: Vec::new(),
            ciphertext,
            offset: 0,
            sealed,
            advanced: time,
            tried: time,
        })))
    }

    /// The first write of a record sealed into the scratch (`Next::Sealed`).
    /// Taken whole, it completes its frames and nothing was boxed, whatever
    /// the clock reads. Otherwise its frames are boxed with what remains and
    /// the same time (`spill`), judged after this attempt as a boxed frame's
    /// is (`unfinished`).
    fn write_sealed(
        &mut self,
        output: &mut Option<Box<Encoded>>,
        scratch: &mut ReactorScratch,
        time: Instant,
    ) -> Result<bool, &'static str> {
        let sent = self.core.send_bytes(&scratch.ciphertext, &[]);
        let sent = Sent::of(sent, scratch.ciphertext.len(), &TLS);
        match sent {
            Sent::Whole => {
                for kept in (scratch.write_batch.drain(..)).filter_map(Kept::alone::<F>) {
                    kept.written(
                        &mut scratch.reports_batch,
                        &mut scratch.left,
                        &mut scratch.traffic,
                    );
                }
                return Ok(true);
            }
            Sent::Failed(code) => {
                *output = Some(spill(scratch, 0, time));
                return Err(code);
            }
            Sent::Part(_) | Sent::Interrupted | Sent::Full => {}
        }
        let count = sent.count();
        self.unfinished(output.insert(spill(scratch, count, time)), count > 0)?;
        Ok(!matches!(sent, Sent::Full))
    }

    /// After an attempt that left ciphertext outstanding, whether the socket
    /// took a byte (`advanced`): the time of the write is judged here only,
    /// never before an attempt nor once every byte left, so an overdue write
    /// gets at most one attempt.
    fn unfinished(&self, encoded: &mut Encoded, advanced: bool) -> Result<(), &'static str> {
        let now = self.core.write_now();
        encoded.tried = now;
        if advanced {
            encoded.advanced = now;
        }
        if now >= self.core.write_limit(encoded.advanced) {
            return Err("tls_write_timeout");
        }
        Ok(())
    }

    /// Before a record of a frame is sealed: the answer to a key update the
    /// peer asked for since the last one leaves first. `None`: none is left;
    /// otherwise it has not left whole, and whether the attempt advanced.
    fn answer_first(&mut self, encoded: &mut Encoded) -> Result<Option<bool>, &'static str> {
        let _ = self
            .state
            .writer()
            .write(&[])
            .map_err(|_| "tls_control_encode")?;
        if self.state.wants_write() {
            let flushed = self.send_control()?;
            if self.state.wants_write() {
                self.unfinished(encoded, matches!(flushed, Flush::Sent(count) if count > 0))?;
                return Ok(Some(flushed != Flush::Sent(0)));
            }
        }
        Ok(None)
    }

    /// Begins a frame with message expiry. Its first record carries the
    /// lifetime left, and a sealed record can be neither changed nor skipped.
    /// So the header of that record, known from its length alone, leaves
    /// first, and the record is sealed once the socket has taken a byte of
    /// it. Until then the lifetime is counted again at each attempt, and a
    /// frame that expires is dropped, nothing of it sealed.
    fn begin(&mut self, encoded: &mut Encoded, expiry: WriteExpiry) -> Result<Begun, &'static str> {
        #[cfg(feature = "test-hooks")]
        let fragment = encoded.frame.correlation.is_some() && {
            // A held barrier keeps this reactor thread: test builds only.
            if self.armed("hold-next-tls-frame") {
                self.observe_boundary("tls.frame.sealed", &encoded.frame, 0)?;
                if self.core.is_cancelled() {
                    return Err("cancelled");
                }
                encoded.advanced = self.core.write_now();
            }
            self.armed("fragment-next-tls-publish")
        };
        match prepare_expiry(&mut encoded.frame.bytes, expiry, self.clock.as_ref()) {
            Ok(()) => {}
            Err(WriteFailure::NotStarted) => return Ok(Begun::Expired),
            Err(WriteFailure::Failed(code)) => return Err(code),
        }
        let header = record_header(&self.state, encoded.frame.total_len().min(RECORD_BODY))?;
        #[cfg(feature = "test-hooks")]
        let first = if fragment { &header[..3] } else { &header[..] };
        #[cfg(not(feature = "test-hooks"))]
        let first = &header[..];
        let sent = Sent::of(self.core.send_first(first), first.len(), &TLS);
        let count = match sent {
            Sent::Whole => first.len(),
            Sent::Part(count) => count,
            Sent::Interrupted | Sent::Full => {
                self.unfinished(encoded, false)?;
                return Ok(Begun::Waits(matches!(sent, Sent::Interrupted)));
            }
            Sent::Failed(code) => return Err(code),
        };
        encoded.sealed = seal_next(&mut self.state, &encoded.frame, 0, &mut encoded.ciphertext)?;
        if !encoded.ciphertext.starts_with(&header) {
            return Err("tls_application_boundary");
        }
        encoded.offset = count;
        #[cfg(feature = "test-hooks")]
        if fragment {
            self.observe_boundary("tls.frame.first_bytes", &encoded.frame, count)?;
            if self.core.is_cancelled() {
                return Err("cancelled");
            }
        }
        Ok(Begun::Sealed)
    }

    /// One attempt at the output: the control records, or the next
    /// ciphertext of a sealed frame. A cancellation is checked before each
    /// attempt, as the turn checks it before its first: an interrupted
    /// attempt is followed by another in the same burst.
    fn output_turn(
        &mut self,
        output: &mut Option<Box<Encoded>>,
        scratch: &mut ReactorScratch,
    ) -> Result<bool, &'static str> {
        if self.core.is_cancelled() {
            return Err("cancelled");
        }
        if output.is_none() {
            match self.next_write(scratch)? {
                Next::Idle(advanced) => return Ok(advanced),
                Next::Boxed(next) => *output = Some(next),
                Next::Sealed(time) => return self.write_sealed(output, scratch, time),
            }
        }
        let Some(encoded) = output.as_mut() else {
            return Ok(false);
        };
        let mut begun = false;
        if encoded.offset == encoded.ciphertext.len() {
            if let Some(advanced) = self.answer_first(encoded)? {
                return Ok(advanced);
            }
            if encoded.sealed == 0
                && let Some(expiry) = encoded.frame.expiry.as_deref().copied()
            {
                match self.begin(encoded, expiry)? {
                    Begun::Sealed => begun = true,
                    Begun::Waits(again) => return Ok(again),
                    Begun::Expired => {
                        let mut encoded = output.take().expect("the frame begun");
                        self.core.exchange_did_not_begin::<F>(&mut encoded.frame);
                        let expired = Kept::from(encoded.frame).expired(&mut scratch.left);
                        scratch.reports_batch.push(Report::Written(expired));
                        return Ok(true);
                    }
                }
            } else {
                encoded.sealed = seal_next(
                    &mut self.state,
                    &encoded.frame,
                    encoded.sealed,
                    &mut encoded.ciphertext,
                )?;
                encoded.offset = 0;
            }
        }
        let ciphertext = &encoded.ciphertext[encoded.offset..];
        let left = ciphertext.len();
        let sent = Sent::of(self.core.send_bytes(ciphertext, &[]), left, &TLS);
        encoded.offset += match sent {
            Sent::Whole => left,
            Sent::Part(count) => count,
            Sent::Interrupted | Sent::Full => {
                self.unfinished(encoded, begun)?;
                return Ok(matches!(sent, Sent::Interrupted));
            }
            Sent::Failed(code) => return Err(code),
        };
        if encoded.offset < encoded.ciphertext.len() || encoded.sealed < encoded.frame.total_len() {
            self.unfinished(encoded, true)?;
            return Ok(true);
        }
        let Encoded { frame, batch, .. } = *output.take().expect("the frame written");
        let alone = batch.is_empty().then(|| Kept::alone::<F>(frame));
        for kept in batch.into_iter().chain(alone.flatten()) {
            kept.written(
                &mut scratch.reports_batch,
                &mut scratch.left,
                &mut scratch.traffic,
            );
        }
        Ok(true)
    }

    fn input<'a>(&'a mut self, batch: &'a mut Vec<Incoming>) -> InputSide<'a> {
        InputSide {
            core: &self.core,
            parser: &mut self.machine.parser,
            owed: &mut self.machine.read_owed,
            stalled: &mut self.stalled,
            batch,
            failure: "tls_read_io",
        }
    }

    fn input_turn(&mut self, scratch: &mut ReactorScratch) -> Result<bool, &'static str> {
        let mut took = Took::default();
        let due = self.machine.input_deadline();
        let empty = self.state.wants_read() && !self.machine.eof;
        let input = self.input(&mut scratch.incoming_batch);
        let limit = match input.open(&mut took, due, empty)? {
            Opening::Reads(limit) => limit,
            Opening::Rests => return Ok(took.moved),
            Opening::Ended => {
                self.machine.record_since = None;
                return Ok(took.moved);
            }
            Opening::Waits => {
                // Its client has the time of a record again once it is read.
                self.machine.record_since = None;
                // A record is longer than the plaintext that it brings.
                let held = held(&mut self.state) + self.machine.records.came();
                let rest = self.machine.records.rest();
                let input = self.input(&mut scratch.incoming_batch);
                input.cut_short(&mut took, (held, rest))?;
                return Ok(took.moved);
            }
        };
        let reading = self.machine.read_owed;
        let in_hand = !self.state.wants_read();
        let mut observed: Option<FrameObservation> = None;
        let mut failed: Option<&'static str> = None;
        let mut iterations = 0usize;
        // A read that returned less than it asked for took what the socket
        // held: the turn reads no more. Once the parser has taken every byte
        // of plaintext, that read ends the read debt (`Machine::short_rests`)
        // and the task may rest without a confirming EAGAIN; otherwise the
        // next turn reads again.
        let mut short = false;
        let mut late = None;
        let consumed = self.machine.parser.consumed;
        let mut allowed = self.core.allowance(&self.machine.parser);
        allowed.records = RECORD_ROOM;
        let mut at = 0..0;
        while scratch.incoming_batch.len() < limit {
            late = None;
            let framing = &mut self.framing;
            let parsed = self.machine.parser.packet(
                &mut framing.opened(
                    Plaintext {
                        tls: &mut self.state,
                        allowed: &mut allowed,
                    },
                    &mut scratch.read_buf,
                    &mut at,
                ),
                self.clock.as_ref(),
                &mut observed,
            );
            match parsed {
                Ok(Some(packet)) => {
                    took.packet(
                        packet,
                        &mut scratch.incoming_batch,
                        &mut allowed,
                        &mut scratch.traffic,
                    );
                    continue;
                }
                Ok(None) => {}
                // Judged after the last read of the turn (`Machine::waited`).
                Err(code @ "partial_packet_timeout") => late = Some(code),
                Err(code) => {
                    failed = Some(code);
                    break;
                }
            }
            if short {
                // The parser stopped for want of plaintext, and the TLS state
                // holds none (`wants_read`: no plaintext and no close_notify).
                // What it may hold is the start of a record, which only more
                // ciphertext completes: the short read proves the socket held
                // none at that instant (Linux, default `SO_RCVLOWAT`, no
                // urgent mark, end or error reported, `Machine::short_rests`),
                // so its arrival raises a new edge.
                if self.machine.short_rests && self.state.wants_read() {
                    self.machine.read_owed = false;
                }
                break;
            }
            // At most `BURST` reads a turn, each followed by the parser:
            // what the last one decrypted is framed, and recorded heard,
            // before the turn ends.
            // A record opens only whole: one that has begun is read to its end,
            // once it has room.
            let rest = self.machine.records.rest();
            if iterations == BURST
                || allowed.asks_room()
                || allowed.is_spent() && rest == 0
                || !self.machine.record_has_room(&mut allowed)
            {
                break;
            }
            iterations += 1;
            let at_most = allowed.left.max(rest);
            match self.read_ciphertext(at_most, false) {
                Ok(CipherRead::Drained) => {}
                Ok(CipherRead::Retry) => {
                    took.moved = true;
                    break;
                }
                Ok(CipherRead::Bytes { count: 0, .. }) => {}
                Ok(CipherRead::Bytes { count, short: less }) => {
                    allowed.takes(count);
                    if self.machine.records.ended() {
                        allowed.record_opens();
                    }
                    self.machine.record_since = None;
                    short = less;
                    observed = None;
                    took.moved = true;
                    continue;
                }
                Err(code) => {
                    failed = Some(code);
                    break;
                }
            }
            if !self.machine.eof {
                break;
            }
            // After the end of the transport the TLS state refuses the next
            // plaintext read with the reason; one more pass obtains it.
            if self.machine.eof_reported {
                failed = Some("tls_eof");
                break;
            }
            self.machine.eof_reported = true;
            took.moved = true;
        }
        self.framing.rest();
        if reading && !self.machine.read_owed && failed.is_none() {
            failed = self.machine.waited(late);
        }
        self.release_buffer();
        let parsed = self.machine.parser.consumed != consumed;
        (self.core).record_read::<F>(took.heard, parsed, in_hand, &allowed);
        #[cfg(test)]
        if reading {
            probes::play(&self.core.probes.after_read_turn);
        }
        // An end on a healthy session only: the next output turn sends the
        // answer to a key update read with it.
        let stop = match failed {
            Some(code) if self.machine.tls_failed => Stop::Failed(code),
            failed => failed.into(),
        };
        let behind = if matches!(stop, Stop::Ended(_)) {
            self.machine.record_since = None;
            Behind::default()
        } else {
            let machine = &self.machine;
            Behind {
                held: memory(&mut self.state, machine.records.longest)
                    + machine.buffer.saturating_sub(BUFFER_OWN)
                    + self.framing.holds(),
                record: machine.records.came(),
            }
        };
        self.input(&mut scratch.incoming_batch)
            .close(took, stop, allowed, behind)
    }

    /// What an active turn does for the output. Whether anything moved.
    fn output_side(&mut self, scratch: &mut ReactorScratch) -> Result<bool, &'static str> {
        scratch.reports_batch.clear();
        let mut progress = self
            .core
            .flush_reports(&mut scratch.reports_batch, &mut self.stalled)?;
        let mut output = self.machine.output.take();
        let mut written = Ok(());
        for _ in 0..BURST {
            match self.output_turn(&mut output, scratch) {
                Ok(true) => progress = true,
                Ok(false) => break,
                Err(code) => {
                    written = Err(code);
                    break;
                }
            }
            if !scratch.reports_batch.is_empty()
                && let Err(code) = self
                    .core
                    .flush_reports(&mut scratch.reports_batch, &mut self.stalled)
            {
                written = Err(code);
                break;
            }
        }
        if !scratch.reports_batch.is_empty()
            && let Err(code) = self
                .core
                .flush_reports(&mut scratch.reports_batch, &mut self.stalled)
        {
            written = written.and(Err(code));
        }
        self.core.say_left(&mut scratch.left);
        // A frame in progress stays visible to the terminal facts.
        self.machine.output = output;
        written?;
        let in_progress = match &self.machine.output {
            Some(encoded) if !self.framing.writes_own() => encoded.frame_count(),
            _ => 0,
        };
        let held = self.stalled.as_ref().is_some_and(|s| !s.reports.is_empty());
        self.machine
            .watermark
            .advance(&self.core, in_progress, held);
        // The time of a control output starts at its first attempt and is
        // judged after each (`flush_control`), not at the end of a burst:
        // an answer still queued is attempted by the next turn, which its
        // timer (`deadline`) or an unsettled turn brings.
        if self.machine.output.is_some() || !self.state.wants_write() {
            self.machine.control_pending = None;
        }
        // A control output that waits keeps the frames behind it.
        let waits = self.machine.output.is_some() || self.machine.control_pending.is_some();
        self.core.note_output(waits && !held);
        if waits && !held {
            self.core.give_room()?;
        }
        Ok(progress)
    }

    /// `input_turn`, its bytes counted.
    fn input_side(&mut self, scratch: &mut ReactorScratch) -> Result<bool, &'static str> {
        let before = self.machine.parser.consumed;
        let turned = self.input_turn(scratch);
        (scratch.traffic).read(before, self.machine.parser.consumed);
        turned
    }

    fn active_turn(&mut self, scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
        let mut progress = match self.output_side(scratch) {
            Ok(moved) => moved,
            Err(code) => {
                self.machine.read_owed = true;
                read_what_came(|| self.input_side(scratch));
                return Err(code);
            }
        };
        let owed = self.framing.owes();
        progress |= self.input_side(scratch)?;
        // What the framing now has to send leaves with the next turn.
        progress |= !owed && self.framing.owes();
        // Nothing a follow-up turn could act on without an event: the read
        // debt is paid (EAGAIN or a short rest), the TLS state holds no
        // plaintext (`wants_read`, checked whatever ended the turn), no frame or control record is pending, no lane is
        // stalled, no packet is partial and the lane has no frame queued.
        // Past the peer's end of input only a readiness report (`probe`)
        // is owed to the input side.
        let input_settled = if self.machine.parser.input_ended() {
            !self.machine.read_owed
        } else {
            !self.machine.read_owed && self.state.wants_read() && !self.machine.eof
        };
        let mut settled = input_settled
            && self.machine.output.is_none()
            && self.machine.control_pending.is_none()
            && self.stalled.is_none()
            && self.machine.parser.is_idle()
            && !self.framing.owes()
            && !self.core.outgoing_pending.load(Ordering::Acquire);
        if settled {
            // A key update the peer asked for in what was just read waits
            // inside the TLS state until the next write: queue its answer
            // as a control record (`next_write`), which the next turn sends.
            let _ = self
                .state
                .writer()
                .write(&[])
                .map_err(|_| "tls_control_encode")?;
            settled = !self.state.wants_write();
        }
        let holding = !self.machine.parser.input_ended() && !self.state.wants_read();
        let input_open =
            (self.core).note_input(&self.machine.parser, self.stalled.as_deref(), holding);
        Ok(Turn {
            progress,
            deadline: self.deadline(input_open),
            settled,
        })
    }

    /// The earliest instant at which an active turn fires a timer of the
    /// task: the next attempt of the sealed frame, at its limit at the
    /// latest, and, while none of its ciphertext has left, its message expiry
    /// (`output_turn`), the control
    /// output's (`active_turn`), the wait of refused receipts
    /// (`ConnCore::flush_reports`) and, while the input turn reaches the
    /// parser, that of the record begun or of the partial packet
    /// (`Machine::input_deadline`).
    fn deadline(&self, input_open: bool) -> Option<Instant> {
        let output = self.machine.output.as_ref().map(|encoded| {
            let limit = self.core.next_attempt(encoded.advanced, encoded.tried);
            let expiry = (encoded.sealed == 0)
                .then(|| encoded.frame.expiry.as_deref().copied())
                .flatten()
                .and_then(|expiry| super::first_byte_expiry(expiry, self.clock.as_ref()));
            expiry.map_or(limit, |expiry| expiry.min(limit))
        });
        earliest([
            output,
            self.machine
                .control_pending
                .map(|advanced| self.core.write_limit(advanced)),
            self.stalled.as_ref().and_then(|s| s.reports_deadline()),
            input_open.then(|| self.machine.input_deadline()).flatten(),
            self.machine.parser.reading.looks_at,
        ])
    }
}

impl<F: Framing> Driven for Task<F> {
    fn descriptor(&self) -> RawFd {
        self.core.stream.as_raw_fd()
    }

    fn readable(&mut self, must_drain: bool) {
        self.machine.read_owed = true;
        // The edge carried the end of the stream, an error or TCP urgent
        // data: a short read can stop ahead of queued bytes or the end with
        // no further edge, so the task drains to EAGAIN for life.
        if must_drain {
            self.machine.short_rests = false;
        }
    }

    fn input_closed(&mut self) {
        self.core.input_closed.store(true, Ordering::Relaxed);
    }

    // TLS turns may execute handshake or record crypto; never keep earlier
    // plain-TCP coordinator wakes held across a TLS turn.
    fn may_hold_core_wakes(&self) -> bool {
        false
    }

    // A task that rests on short reads needs `EPOLLPRI`: an urgent mark
    // stops a read short with ordinary bytes queued behind it.
    fn wants_priority_events(&self) -> bool {
        self.machine.short_rests
    }

    fn turn(&mut self, scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
        if let Some(turn) = self.framing.ending(&self.core) {
            return turn;
        }
        let served = if self.core.is_cancelled() {
            Err("cancelled")
        } else {
            match self.machine.phase {
                Phase::Handshake { start, received } => self.handshake_turn(start, received),
                Phase::Active => self.active_turn(scratch),
            }
        };
        served.or_else(|code| {
            if let Some(last) = self.last_words(code) {
                self.framing.ends(Ending::new(code, last));
            }
            self.framing.ending(&self.core).unwrap_or(Err(code))
        })
    }

    #[cfg(test)]
    fn finish_hold(&self) -> Option<super::FinishHold> {
        self.core.probes.finish_hold.lock().ok()?.take()
    }

    fn finish(self: Box<Self>, code: &'static str) {
        let mut task = *self;
        #[cfg(feature = "test-hooks")]
        task.hold_finish();
        if !task.framing.is_ending() {
            // Its reactor stops, and it had no turn for its last bytes (`turn`).
            match task.last_words(code) {
                // One attempt, which never waits.
                Some(last) => drop(task.core.write_socket(&last, &[])),
                None => task.close_notify(code),
            }
        }
        task.core.stop(code);
        task.core.end_reading(&mut task.machine.parser.reading);
        let of_framing = task.framing.writes_own();
        let active = task
            .machine
            .output
            .map(|e| e.into_kept())
            .unwrap_or_default()
            .into_iter()
            .chain(task.machine.unsealed)
            .filter(|_| !of_framing);
        task.core.finish_task(task.stalled, code, active);
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::net::intake_tests::whole;
    use crate::net::room::{Holder, OWN, Verdict};
    use crate::security::{Security, TlsFiles};
    use crate::session_time::testing::{system, ticks_of};
    use std::net::TcpListener;
    use std::path::{Path, PathBuf};

    /// Demo credentials made for one test, removed with it.
    pub(in crate::net) struct Pki(pub(in crate::net) PathBuf);

    impl Drop for Pki {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    pub(in crate::net) fn pki() -> Pki {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-tls-deadline-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let status = crate::child_spawns::output(
            std::process::Command::new("python3")
                .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/pki/demo-pki.py"))
                .arg(&path),
        )
        .expect("local demo credential generator");
        assert!(
            status.status.success(),
            "local TLS fixture generation failed: {}",
            String::from_utf8_lossy(&status.stderr)
        );
        Pki(path)
    }

    pub(in crate::net) fn socket_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        (server, peer)
    }

    /// The time of every transport of these tests.
    pub(in crate::net) fn shared_clock() -> Arc<BrokerClock> {
        static CLOCK: std::sync::OnceLock<Arc<BrokerClock>> = std::sync::OnceLock::new();
        Arc::clone(CLOCK.get_or_init(system))
    }

    /// A TLS transport of `pool` on `server`, as `spawn_tls` makes one.
    fn spawn_on(pool: &Reactors, pki: &Pki, server: TcpStream) -> Connection {
        spawn_on_with_clock(pool, pki, server, shared_clock())
    }

    /// As `spawn_on`, with the message clock `clock`.
    fn spawn_on_with_clock(
        pool: &Reactors,
        pki: &Pki,
        server: TcpStream,
        clock: Arc<BrokerClock>,
    ) -> Connection {
        spawn_with_machine(pool, pki, server, clock, Machine::new())
    }

    /// The patience of a case's set-up: the bound of `within` and of the
    /// client's reads.
    const SET_UP: Duration = Duration::from_secs(5);

    /// A TLS transport of `pool` on `server` whose task starts as `machine`.
    fn spawn_with_machine(
        pool: &Reactors,
        pki: &Pki,
        server: TcpStream,
        clock: Arc<BrokerClock>,
        machine: Machine,
    ) -> Connection {
        let security = Security::load(&TlsFiles {
            cert: pki.0.join("server.crt"),
            key: pki.0.join("server.key"),
            client_ca: pki.0.join("ca.crt"),
            identities: pki.0.join("identities.json"),
        })
        .unwrap();
        let (core, connection) = open_on(pool, server, Wake::new(), None, true).unwrap();
        let mut task = Task {
            core: Arc::clone(&core),
            state: ServerConnection::new(security.tls).unwrap(),
            framing: Plain,
            clock,
            policy: Some(security.policy),
            min_version: ProtocolVersion::TLSv1_3,
            stalled: None,
            machine,
            #[cfg(feature = "test-hooks")]
            trace: (
                crate::writer::Hooks::default(),
                // One event file per transport: a file has one writer.
                crate::events::Events::open(&pki.0.join(format!("events-{}.jsonl", {
                    static NEXT: AtomicUsize = AtomicUsize::new(0);
                    NEXT.fetch_add(1, Ordering::Relaxed)
                })))
                .unwrap(),
            ),
        };
        task.state
            .set_buffer_limit(Some(crate::security::TLS_BUFFER_BYTES));
        pool.register(&core.link, Box::new(task));
        connection
    }

    /// A client of the demo credentials past its handshake with the
    /// transport of `pool`, which has authenticated it.
    fn established(
        pool: &Reactors,
        pki: &Pki,
    ) -> (
        Connection,
        rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
    ) {
        established_with_clock(pool, pki, shared_clock())
    }

    /// As `established`, with the message clock `clock`.
    fn established_with_clock(
        pool: &Reactors,
        pki: &Pki,
        clock: Arc<BrokerClock>,
    ) -> (
        Connection,
        rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
    ) {
        established_as(pool, pki, clock, client(pki))
    }

    /// As `established_with_clock`, with `client`.
    fn established_as(
        pool: &Reactors,
        pki: &Pki,
        clock: Arc<BrokerClock>,
        client: rustls::ClientConnection,
    ) -> (
        Connection,
        rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
    ) {
        let (server, socket) = socket_pair();
        socket.set_read_timeout(Some(SET_UP)).unwrap();
        let connection = spawn_on_with_clock(pool, pki, server, clock);
        let mut client = rustls::StreamOwned::new(client, socket);
        while client.conn.is_handshaking() {
            client.conn.complete_io(&mut client.sock).unwrap();
        }
        within("the transport never authenticated the client", || {
            connection.queued_incoming() != 0
        });
        (connection, client)
    }

    /// A client of the demo credentials, before its handshake.
    pub(in crate::net) fn client(pki: &Pki) -> rustls::ClientConnection {
        client_with(pki, rustls::crypto::ring::default_provider())
    }

    fn client_with(
        pki: &Pki,
        provider: rustls::crypto::CryptoProvider,
    ) -> rustls::ClientConnection {
        let certs = |name: &str| {
            rustls_pemfile::certs(&mut std::io::Cursor::new(
                std::fs::read(pki.0.join(name)).unwrap(),
            ))
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
        };
        let mut roots = rustls::RootCertStore::empty();
        for certificate in certs("ca.crt") {
            roots.add(certificate).unwrap();
        }
        let key = rustls_pemfile::private_key(&mut std::io::Cursor::new(
            std::fs::read(pki.0.join("sensor.key")).unwrap(),
        ))
        .unwrap()
        .unwrap();
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_client_auth_cert(certs("sensor.crt"), key)
            .unwrap();
        rustls::ClientConnection::new(Arc::new(config), "127.0.0.1".try_into().unwrap()).unwrap()
    }

    /// A group of keys that a client prefers and that the broker has not.
    #[derive(Debug)]
    struct Unknown;

    impl rustls::crypto::SupportedKxGroup for Unknown {
        fn start(&self) -> Result<Box<dyn rustls::crypto::ActiveKeyExchange>, Error> {
            Ok(Box::new(Self))
        }
        fn name(&self) -> rustls::NamedGroup {
            rustls::NamedGroup::secp521r1
        }
    }

    impl rustls::crypto::ActiveKeyExchange for Unknown {
        fn complete(self: Box<Self>, _: &[u8]) -> Result<rustls::crypto::SharedSecret, Error> {
            Err(Error::General("nobody has this group".into()))
        }
        fn pub_key(&self) -> &[u8] {
            &[4; 133]
        }
        fn group(&self) -> rustls::NamedGroup {
            rustls::NamedGroup::secp521r1
        }
    }

    /// A client whose first key is of a group that the broker has not is asked
    /// for another one (RFC 8446, section 4.1.4), and is served as any other.
    #[test]
    fn a_client_asked_for_another_key_is_served() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let mut provider = rustls::crypto::ring::default_provider();
        provider.kx_groups.insert(0, &Unknown);
        let (connection, mut client) =
            established_as(&pool, &pki, shared_clock(), client_with(&pki, provider));
        assert_eq!(
            client.conn.handshake_kind(),
            Some(HandshakeKind::FullWithHelloRetryRequest)
        );
        connection.try_send_outgoing(pingresp()).unwrap();
        let mut heard = [0; 2];
        client.read_exact(&mut heard).unwrap();
        assert_eq!(heard, [0xd0, 0]);
    }

    /// A PINGRESP, which a transport writes as it is.
    fn pingresp() -> Write {
        Write {
            correlation: None,
            bytes: FrameBytes::from_slice(&[0xd0, 0]),
            payload: None,
            expiry: None,
            report: WriteReport::Complete,
            live: None,
        }
    }

    /// What the interruption hook of a transport whose every socket write
    /// a signal interrupts saw: the instant of its first interrupted write,
    /// how many it made while a frame queued for another transport of the
    /// same reactor waited for that reactor, and how many it made once the
    /// hook had held its write until a budget after the first (`expire`).
    #[derive(Default)]
    struct Interruptions {
        first: Mutex<Option<Instant>>,
        waiting: Mutex<Option<Weak<ConnCore>>>,
        while_waiting: AtomicUsize,
        expire: AtomicBool,
        expired: AtomicBool,
        after_budget: AtomicUsize,
    }

    impl Interruptions {
        /// Interrupts every socket write of `connection` from now on.
        fn watch(connection: &Connection) -> Arc<Self> {
            let seen = Arc::new(Self::default());
            let hook = Arc::clone(&seen);
            connection.interrupt_writes(usize::MAX);
            connection.on_interrupted_write(move || hook.saw());
            seen
        }

        fn saw(&self) {
            let now = Instant::now();
            let first = *self.first.lock().unwrap().get_or_insert(now);
            if self
                .waiting
                .lock()
                .unwrap()
                .as_ref()
                .and_then(Weak::upgrade)
                .is_some_and(|other| !other.outgoing.lock().unwrap().queue.is_empty())
            {
                self.while_waiting.fetch_add(1, Ordering::SeqCst);
            }
            if self.expired.load(Ordering::SeqCst) {
                self.after_budget.fetch_add(1, Ordering::SeqCst);
            } else if self.expire.load(Ordering::SeqCst) {
                // The transport's budget began at or before its first
                // attempt, so before `first`: held here until a budget
                // after `first`, every later attempt is past it.
                std::thread::sleep((first + TEST_WRITE_TIMEOUT).saturating_duration_since(now));
                self.expired.store(true, Ordering::SeqCst);
            }
        }

        /// Once a write was interrupted, queues a frame for `other` and
        /// waits for its reactor to take it; returns the interrupted writes
        /// made meanwhile.
        fn behind(&self, other: &Connection) -> usize {
            within("no write was interrupted", || {
                self.first.lock().unwrap().is_some()
            });
            *self.waiting.lock().unwrap() = Some(Arc::downgrade(&other.core));
            other.try_send_outgoing(pingresp()).unwrap();
            within("the other transport's frame was never taken", || {
                other.core.outgoing.lock().unwrap().queue.is_empty()
            });
            *self.waiting.lock().unwrap() = None;
            self.while_waiting.load(Ordering::SeqCst)
        }

        /// Holds the next interrupted write until one write budget after
        /// the first has passed, and counts the interrupted writes made
        /// after it (`after_budget`).
        fn expire(&self) {
            self.expire.store(true, Ordering::SeqCst);
        }

        /// The interrupted writes made after a budget from the first.
        fn after_budget(&self) -> usize {
            self.after_budget.load(Ordering::SeqCst)
        }
    }

    /// The interrupted writes a transport may make, in two bounded bursts
    /// of its reactor (`reactor::TURNS` turns of `BURST` attempts), before
    /// that reactor runs another ready transport.
    const TWO_BURSTS: usize = 2 * super::reactor::TURNS * BURST;

    /// Fills the socket of `connection` towards a peer that reads nothing,
    /// until it takes no more bytes. The bytes are no TLS records: the peer
    /// never reads them.
    /// Returns how many bytes it wrote.
    fn fill(connection: &Connection) -> usize {
        let chunk = vec![0u8; 64 * 1024];
        let mut quiet = 0;
        let mut total = 0usize;
        while quiet < 3 {
            let mut took = 0usize;
            loop {
                match (&connection.core.stream).write(&chunk) {
                    Ok(count) => took += count,
                    Err(error) if retryable(&error) => break,
                    Err(error) => panic!("filling the socket: {error}"),
                }
            }
            total += took;
            quiet = if took == 0 { quiet + 1 } else { 0 };
            std::thread::sleep(Duration::from_millis(20));
        }
        total
    }

    pub(in crate::net) fn within(what: &str, mut done: impl FnMut() -> bool) {
        let end = Instant::now() + Duration::from_secs(5);
        while !done() {
            assert!(Instant::now() < end, "{what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Waits for the end of `connection` and returns its reason, the time
    /// since `started` and the timed wake-ups of `pool` since `before`.
    pub(in crate::net) fn ended(
        pool: &Reactors,
        connection: &Connection,
        started: Instant,
        before: usize,
    ) -> (Option<&'static str>, Duration, usize) {
        within("the transport never ended", || connection.is_finished());
        (
            connection.terminal_reason(),
            started.elapsed(),
            pool.timed_wakes_for_test() - before,
        )
    }

    /// A client that sends nothing is closed at the end of its time,
    /// `mqttiumd_tls_handshake_timeout`, and the reactor is seldom woken for it
    /// before.
    #[test]
    fn a_silent_handshake_ends_at_its_deadline_and_is_seldom_woken_for_before() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (server, _client) = socket_pair();
        let timeout = Duration::from_secs(2);
        let before = pool.timed_wakes_for_test();
        let started = Instant::now();
        let machine = Machine::new().with_handshake_timeout(timeout);
        let connection = spawn_with_machine(&pool, &pki, server, shared_clock(), machine);
        let (reason, took, timed) = ended(&pool, &connection, started, before);
        assert_eq!(reason, Some("tls_handshake_deadline"));
        assert!(
            took >= timeout && took < timeout + Duration::from_secs(1),
            "closed after {took:?}"
        );
        assert!(
            timed <= crate::gaps::sleeps(timeout) + 1,
            "{timed} timed wake-ups for one handshake deadline"
        );
    }

    /// A key update the peer asks for, whose answer the socket does not
    /// take, ends the transport at the control output's deadline, and the
    /// reactor is not woken for it before.
    #[test]
    fn a_stalled_control_write_ends_at_its_deadline_and_is_not_woken_for_before() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = established(&pool, &pki);
        fill(&connection);
        let before = pool.timed_wakes_for_test();
        let started = Instant::now();
        client.conn.refresh_traffic_keys().unwrap();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut client.sock).unwrap();
        }
        let (reason, took, timed) = ended(&pool, &connection, started, before);
        assert_eq!(reason, Some("tls_control_write_timeout"));
        assert!(
            took >= TEST_WRITE_TIMEOUT && took < Duration::from_secs(1),
            "closed after {took:?}"
        );
        assert!(
            timed <= 2,
            "{timed} timed wake-ups for one control deadline"
        );
    }

    /// A QoS 0 PUBLISH correlated 1, received at `observed` with an interval
    /// of one second.
    fn brief(observed: MessageTime) -> Write {
        let encoded = crate::codec::encode_qos0_expiring(
            &SharedBytes::copy_from(b"t", 1).unwrap(),
            &SharedBytes::copy_from(b"payload", 7).unwrap(),
            false,
            Some(1),
        )
        .unwrap();
        Write {
            correlation: correlation(1),
            bytes: FrameBytes::from(encoded.bytes),
            payload: None,
            expiry: Some(Box::new(WriteExpiry {
                expiry: MessageExpiry {
                    observed,
                    interval: 1,
                },
                value_offset: encoded.expiry_value_offset,
                started: false,
            })),
            report: WriteReport::Complete,
            live: None,
        }
    }

    /// The frame of `brief` is reported expired, and the transport goes on:
    /// the client reads the frame that follows.
    fn expired_alone(
        connection: &Connection,
        client: &mut rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
        filled: usize,
    ) {
        let names = std::cell::RefCell::new(Vec::new());
        within("the frame never expired", || {
            names.borrow_mut().extend(receipt_names(connection));
            !names.borrow().is_empty()
        });
        assert_eq!(names.into_inner(), ["NotStarted 1"]);
        client.sock.read_exact(&mut vec![0; filled]).unwrap();
        connection.try_send_outgoing(pingresp()).unwrap();
        let mut next = [0; 2];
        client.read_exact(&mut next).unwrap();
        assert_eq!(next, [0xd0, 0]);
        assert_eq!(connection.terminal_reason(), None);
    }

    /// A frame with 40 ms of lifetime left, whose first byte a full socket
    /// does not take, is dropped when it expires, not at the write deadline.
    /// Nothing of it was sealed: the transport goes on.
    #[test]
    fn a_frame_that_expires_behind_a_full_socket_is_dropped_alone() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = established(&pool, &pki);
        let filled = fill(&connection);
        let now = shared_clock().now().unwrap();
        connection
            .try_send_outgoing(brief(MessageTime {
                logical: now.logical - 960_000_000,
            }))
            .unwrap();
        expired_alone(&connection, &mut client, filled);
    }

    /// The same frame as a live message, then one that leaves: each counts
    /// once in the output, and only the lost one has a report.
    #[test]
    fn a_live_message_counts_in_the_output_whatever_its_end() {
        use mqttiumd_contract::live::{OutputMark, RECEIVER_BYTES};
        use mqttiumd_contract::pubsub::VolatilePublicationId;
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = established(&pool, &pki);
        let filled = fill(&connection);
        let now = shared_clock().now().unwrap();
        let (_, source) = correlation(1).unwrap();
        let live = |mut frame: Write, bytes| {
            frame.report = WriteReport::None;
            frame.live = Some(LiveFrame::Whole {
                publication: VolatilePublicationId {
                    source,
                    ingress_order: 7,
                },
                bytes: RECEIVER_BYTES + bytes,
            });
            frame
        };
        let expires = brief(MessageTime {
            logical: now.logical - 960_000_000,
        });
        (connection.try_send_outgoing(live(expires, 8))).unwrap();
        let mut lost = Vec::new();
        within("the frame never expired", || {
            connection.drain_written(&mut lost, 8);
            !lost.is_empty()
        });
        client.sock.read_exact(&mut vec![0; filled]).unwrap();
        (connection.try_send_outgoing(live(pingresp(), 2))).unwrap();
        let mut next = [0; 2];
        client.read_exact(&mut next).unwrap();
        within("the second one is not counted", || {
            connection.core.output.gone() == OutputMark::new(2, 8 + 2)
        });
        connection.drain_written(&mut lost, 8);
        assert!(
            matches!(lost.as_slice(), [Written::Live(end)] if end.end == FrameEnd::Expired),
            "{lost:?}"
        );
    }

    #[test]
    fn a_client_under_tls_is_served_the_exchanges_of_its_connection() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = established(&pool, &pki);
        crate::net::window_tests::a_client_is_served(&connection, &mut client);
    }

    /// A message at QoS 1 that expires before its first byte gives its Packet
    /// Identifier to the next one: its client has nothing to acknowledge.
    #[test]
    fn an_exchange_that_expires_before_its_first_byte_frees_its_identifier() {
        use crate::net::window_tests::message;
        use mqttiumd_contract::packet::Qos;
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = established(&pool, &pki);
        connection.run_exchanges(crate::codec::Version::V5, 1);
        let filled = fill(&connection);
        let mut expires = message(1, Qos::AtLeastOnce, 1, true);
        let now = shared_clock().now().unwrap();
        expires.expiry.as_mut().unwrap().expiry = MessageExpiry {
            observed: MessageTime {
                logical: now.logical - 960_000_000,
            },
            interval: 1,
        };
        connection.try_send_outgoing(expires).unwrap();
        (connection.try_send_outgoing(message(2, Qos::AtLeastOnce, 1, false))).unwrap();
        let mut lost = Vec::new();
        within("the frame never expired", || {
            connection.drain_written(&mut lost, 8);
            !lost.is_empty()
        });
        client.sock.read_exact(&mut vec![0; filled]).unwrap();
        let mut next = [0; 12];
        client.read_exact(&mut next).unwrap();
        assert_eq!(&next, b"\x32\x0a\x00\x01t\x00\x01\x00\x00\x00\x00\x02");
    }

    /// The same frame, whose first write a signal interrupts, the message
    /// clock passing its expiry meanwhile.
    #[test]
    fn a_frame_that_expires_while_its_first_write_is_interrupted_is_dropped_alone() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let start = mqttiumd_store_api::SessionClockReading {
            domain: [7; 32],
            tick: 10_000_000_000,
            civil: 0,
        };
        let fake = Arc::new(crate::session_time::testing::FakeClock::new(start));
        let (connection, mut client) = established_with_clock(&pool, &pki, ticks_of(fake.clone()));
        connection.interrupt_writes(1);
        connection.on_interrupted_write(move || {
            fake.set(mqttiumd_store_api::SessionClockReading {
                tick: start.tick + 1_000_000_000,
                ..start
            });
        });
        connection
            .try_send_outgoing(brief(MessageTime {
                logical: start.tick - 960_000_000,
            }))
            .unwrap();
        expired_alone(&connection, &mut client, 0);
    }

    /// The lifetime a client reads is the one left when the socket takes the
    /// first byte of the frame, however long it refused it before and
    /// whatever time the rest takes.
    #[test]
    fn a_lifetime_is_the_one_left_at_the_first_byte() {
        let pki = pki();
        let (mut task, connection, mut client, mut scratch) = direct(&pki);
        let frame = timed(1);
        let (length, observed, at) = {
            let expiry = frame.expiry.as_deref().unwrap();
            (
                frame.bytes.len(),
                expiry.expiry.observed,
                expiry.value_offset.unwrap(),
            )
        };
        let after = |seconds: u64| mqttiumd_store_api::SessionClockReading {
            domain: [7; 32],
            tick: observed.logical + seconds * 1_000_000_000,
            civil: 0,
        };
        let fake = Arc::new(crate::session_time::testing::FakeClock::new(after(0)));
        task.clock = ticks_of(fake.clone());
        connection.set_write_clock(&[Instant::now()]);
        connection.try_send_outgoing(frame).unwrap();
        for (seconds, taken) in [(0, None), (5, None), (10, Some(2)), (20, Some(1))] {
            fake.set(after(seconds));
            let mut script = vec![super::ScriptedWrite::WouldBlock];
            script.splice(..0, taken.map(super::ScriptedWrite::AtMost));
            connection.script_writes(&script);
            task.turn(&mut scratch).unwrap();
            let sealed = task.machine.output.as_ref().unwrap().sealed;
            assert_eq!(sealed, if taken.is_some() { length } else { 0 });
        }
        fake.set(after(30));
        task.turn(&mut scratch).unwrap();
        let mut received = vec![0; length];
        client.read_exact(&mut received).unwrap();
        assert_eq!(received[at..at + 4], 3590u32.to_be_bytes());
        assert_eq!(receipt_names(&connection), ["Complete 1"]);
    }

    /// A ciphertext write, then a control record's, interrupted by a
    /// signal: with no other edge to come, each leaves well within its
    /// budget and the transport goes on.
    #[test]
    fn an_interrupted_ciphertext_or_control_write_is_retried_without_another_edge() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = established(&pool, &pki);
        connection.interrupt_writes(1);
        let started = Instant::now();
        connection
            .try_send_outgoing(Write {
                correlation: None,
                bytes: FrameBytes::from_slice(&[0xd0, 0]),
                payload: None,
                expiry: None,
                report: WriteReport::Complete,
                live: None,
            })
            .unwrap();
        let mut pingresp = [0u8; 2];
        if let Err(error) = client.read_exact(&mut pingresp) {
            std::thread::sleep(Duration::from_millis(50));
            panic!("{error}: {:?}", connection.terminal_reason());
        }
        assert_eq!(pingresp, [0xd0, 0]);
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "the frame left after {:?}",
            started.elapsed()
        );
        // The answer to a key update is a control record.
        connection.interrupt_writes(1);
        let started = Instant::now();
        client.conn.refresh_traffic_keys().unwrap();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut client.sock).unwrap();
        }
        connection
            .try_send_outgoing(Write {
                correlation: None,
                bytes: FrameBytes::from_slice(&[0xd0, 0]),
                payload: None,
                expiry: None,
                report: WriteReport::Complete,
                live: None,
            })
            .unwrap();
        client.read_exact(&mut pingresp).unwrap();
        assert_eq!(pingresp, [0xd0, 0]);
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "the frame after the key update left after {:?}",
            started.elapsed()
        );
        assert!(
            !connection.is_finished(),
            "{:?}",
            connection.terminal_reason()
        );
    }

    /// A sealed frame the socket does not take ends the transport at its
    /// write deadline, and the reactor is not woken for it before.
    #[test]
    fn a_stalled_ciphertext_write_ends_at_its_deadline_and_is_not_woken_for_before() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, _client) = established(&pool, &pki);
        fill(&connection);
        let before = pool.timed_wakes_for_test();
        let started = Instant::now();
        connection
            .try_send_outgoing(Write {
                correlation: None,
                bytes: FrameBytes::from_slice(&[0xd0, 0]),
                payload: None,
                expiry: None,
                report: WriteReport::Complete,
                live: None,
            })
            .unwrap();
        let (reason, took, timed) = ended(&pool, &connection, started, before);
        assert_eq!(reason, Some("tls_write_timeout"));
        assert!(
            took >= TEST_WRITE_TIMEOUT && took < Duration::from_secs(1),
            "closed after {took:?}"
        );
        assert!(timed <= 2, "{timed} timed wake-ups for one write deadline");
    }

    /// The answer to a key update, whose every write a signal interrupts:
    /// its transport does not keep its reactor from another transport's
    /// frame for more than two bounded bursts, and it ends at one control
    /// write budget counted from its first attempt, not at a second one:
    /// once a write is held until a budget after the first interrupted
    /// one, no write follows. The budget is counted on the transport's own
    /// readings, which precede the hook's, so the count holds whatever the
    /// scheduler does between them.
    #[test]
    fn a_control_write_interrupted_at_every_attempt_shares_its_reactor_within_one_budget() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (other, _other_client) = established(&pool, &pki);
        let (connection, mut client) = established(&pool, &pki);
        let seen = Interruptions::watch(&connection);
        client.conn.refresh_traffic_keys().unwrap();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut client.sock).unwrap();
        }
        let behind = seen.behind(&other);
        seen.expire();
        let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
        assert!(
            behind <= TWO_BURSTS,
            "{behind} interrupted writes while the other frame waited"
        );
        assert_eq!(
            seen.after_budget(),
            0,
            "interrupted writes after a budget from the first"
        );
        assert_eq!(reason, Some("tls_control_write_timeout"));
        assert!(!other.is_finished(), "{:?}", other.terminal_reason());
    }

    /// A handshake flight whose every write a signal interrupts does not
    /// keep its reactor from another transport's frame for more than two
    /// bounded bursts.
    #[test]
    fn a_handshake_write_interrupted_at_every_attempt_shares_its_reactor() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (other, _other_client) = established(&pool, &pki);
        let (server, mut socket) = socket_pair();
        let connection = spawn_on(&pool, &pki, server);
        let seen = Interruptions::watch(&connection);
        let mut client = client(&pki);
        while client.wants_write() {
            client.write_tls(&mut socket).unwrap();
        }
        let behind = seen.behind(&other);
        assert!(
            behind <= TWO_BURSTS,
            "{behind} interrupted writes while the other frame waited"
        );
        assert!(!other.is_finished(), "{:?}", other.terminal_reason());
    }

    /// A frame whose first ciphertext write a signal interrupts, the
    /// connection being closed meanwhile: nothing leaves after the close,
    /// neither the frame nor a close_notify that its sealed records would
    /// make undecryptable.
    #[test]
    fn a_close_during_an_interrupted_ciphertext_write_sends_nothing_after_it() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = established(&pool, &pki);
        let core = Arc::downgrade(&connection.core);
        connection.interrupt_writes(1);
        connection.on_interrupted_write(move || {
            if let Some(core) = core.upgrade() {
                core.cancelled.store(true, Ordering::Release);
            }
        });
        connection.try_send_outgoing(pingresp()).unwrap();
        let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
        client
            .sock
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        let mut ciphertext = [0u8; 256];
        let read = client.sock.read(&mut ciphertext);
        assert!(
            !matches!(read, Ok(count) if count != 0),
            "the peer read {read:?} after the close"
        );
        assert_eq!(reason, Some("cancelled"));
    }

    /// When a plain-TCP task publishes under the per-pass wake hold and a TLS
    /// task runs its handshake turn next in the same pass, task 1's ReadyQueue
    /// ID and coordinator Wake must already be visible while the TLS handshake
    /// turn is in progress.
    #[test]
    fn core_wake_flushes_before_tls_handshake_turn_runs() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let gate = Arc::new(reactor::StepGate::default());
        reactor::gate_new_links_for_test(Arc::clone(&gate));

        // Plain-TCP task 1 (ID 31).
        let (s1, mut peer1) = socket_pair();
        let (core1, conn1) = open_on(
            &pool,
            s1,
            wake.clone(),
            Some((Arc::clone(&ready), 31)),
            false,
        )
        .unwrap();
        pool.register(
            &core1.link,
            Box::new(super::super::Task {
                core: Arc::clone(&core1),
                framing: crate::net::Plain,
                clock: shared_clock(),
                leftover: None,
                parser: Parser::default(),
                stalled: None,
                active: None,
                read_owed: true,
                short_rests: true,
                may_hold_wakes: true,
                watermark: super::super::Watermark::default(),
                paused: None,
            }),
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while !conn1.core.link.rests() {
            assert!(Instant::now() < deadline, "plain conn1 did not rest");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(pool.blocked_bound_for_test(0), None);
        let mut drained = Vec::new();
        ready.drain_into(&mut drained);
        let _ = conn1.take_activity();
        let _ = wake.take();

        gate.close();
        peer1.write_all(&[0xc0, 0]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while gate.deferred_count() < 1 {
            assert!(Instant::now() < deadline, "plain conn1 not deferred");
            std::thread::sleep(Duration::from_millis(1));
        }

        // TLS task 2 (ID 32), paused inside `handshake_turn` -> `Ciphertext::read`.
        let security = Security::load(&TlsFiles {
            cert: pki.0.join("server.crt"),
            key: pki.0.join("server.key"),
            client_ca: pki.0.join("ca.crt"),
            identities: pki.0.join("identities.json"),
        })
        .unwrap();
        let (s2, _peer2) = socket_pair();
        let (core2, conn2) = open_on(
            &pool,
            s2,
            wake.clone(),
            Some((Arc::clone(&ready), 32)),
            true,
        )
        .unwrap();
        reactor::ungate_new_links_for_test(&gate);
        let (reached, at_handshake) = std::sync::mpsc::sync_channel(1);
        let (release, held) = std::sync::mpsc::sync_channel(1);
        *core2.probes.read_hold.lock().unwrap() = Some((reached, held));
        let mut tls_task = Task {
            core: Arc::clone(&core2),
            state: ServerConnection::new(security.tls).unwrap(),
            framing: Plain,
            clock: shared_clock(),
            policy: Some(security.policy),
            min_version: ProtocolVersion::TLSv1_3,
            stalled: None,
            machine: Machine::new(),
            #[cfg(feature = "test-hooks")]
            trace: (
                crate::writer::Hooks::default(),
                crate::events::Events::open(&pki.0.join("events-core-wake-tls.jsonl")).unwrap(),
            ),
        };
        tls_task
            .state
            .set_buffer_limit(Some(crate::security::TLS_BUFFER_BYTES));
        pool.register(&core2.link, Box::new(tls_task));
        let deadline = Instant::now() + Duration::from_secs(5);
        while gate.deferred_count() < 2 {
            assert!(Instant::now() < deadline, "tls conn2 not deferred");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(pool.blocked_bound_for_test(0), None);

        {
            let _hold = pool.hold();
            gate.open();
        }

        at_handshake
            .recv_timeout(Duration::from_secs(5))
            .expect("TLS task never entered handshake_turn read");
        assert!(
            ready.holds(31),
            "plain-TCP task 1 ID must be visible in ReadyQueue before TLS handshake turn runs"
        );
        assert!(
            wake.is_pending(),
            "plain-TCP task 1 wake must be visible before TLS handshake turn runs"
        );

        release.send(()).unwrap();
        conn1.close();
        conn2.close();
        let _ = ended(&pool, &conn1, Instant::now(), 0);
        let _ = ended(&pool, &conn2, Instant::now(), 0);
    }

    /// Repeated `Interrupted` ciphertext reads must yield after one socket
    /// read per turn rather than looping unboundedly inside `Ciphertext::read`.
    #[test]
    fn tls_interrupted_reads_yield_across_turns() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let security = Security::load(&TlsFiles {
            cert: pki.0.join("server.crt"),
            key: pki.0.join("server.key"),
            client_ca: pki.0.join("ca.crt"),
            identities: pki.0.join("identities.json"),
        })
        .unwrap();
        let (server, _peer) = socket_pair();
        let (core, connection) = open_on(&pool, server, Wake::new(), None, true).unwrap();
        let mut task = Task {
            core: Arc::clone(&core),
            state: ServerConnection::new(security.tls).unwrap(),
            framing: Plain,
            clock: shared_clock(),
            policy: Some(security.policy),
            min_version: ProtocolVersion::TLSv1_3,
            stalled: None,
            machine: Machine::new(),
            #[cfg(feature = "test-hooks")]
            trace: (
                crate::writer::Hooks::default(),
                crate::events::Events::open(&pki.0.join("events-tls-eintr.jsonl")).unwrap(),
            ),
        };
        task.state
            .set_buffer_limit(Some(crate::security::TLS_BUFFER_BYTES));
        connection.script_reads(&[
            super::ScriptedRead::Interrupted,
            super::ScriptedRead::Interrupted,
        ]);
        let mut scratch = ReactorScratch::new();
        let turn = task.turn(&mut scratch).unwrap();
        assert_eq!(
            connection.socket_reads(),
            1,
            "one TLS turn must attempt at most one interrupted recv rather than looping"
        );
        assert!(
            turn.progress && !turn.settled && turn.deadline.is_some(),
            "interrupted TLS handshake read must yield with progress and deadline: {turn:?}"
        );
    }

    /// A one-shot `TimedOut` ciphertext read followed by peer EOF under one
    /// readiness event must retry and retire with `"tls_eof"`.
    #[test]
    fn tls_timed_out_read_followed_by_eof_retires_under_one_readiness_event() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, client) = established(&pool, &pki);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !connection.core.link.rests() {
            assert!(Instant::now() < deadline, "TLS connection did not rest");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(pool.blocked_bound_for_test(0), None);

        connection.script_reads(&[super::ScriptedRead::TimedOut]);
        client.sock.shutdown(std::net::Shutdown::Write).unwrap();

        let mut incoming = VecDeque::new();
        let deadline = Instant::now() + Duration::from_secs(2);
        while incoming.len() < 2 && Instant::now() < deadline {
            connection.drain_incoming(&mut incoming, 8);
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            matches!(
                incoming.back(),
                Some(Incoming::InputEnded { code: "tls_eof" })
            ),
            "TLS connection hung after one-shot TimedOut + EOF under one readiness event: {incoming:?}"
        );
        assert!(!connection.is_finished());
    }

    /// A pure-TLS multi-task pass must never activate `CoreWakeHold` (the hold
    /// is entered lazily only on a task that may hold wakes).
    #[test]
    fn pure_tls_multi_task_pass_never_activates_core_wake_hold() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let gate = Arc::new(reactor::StepGate::default());
        reactor::gate_new_links_for_test(Arc::clone(&gate));
        let (conn1, mut client1) = established(&pool, &pki);
        let (conn2, mut client2) = established(&pool, &pki);
        reactor::ungate_new_links_for_test(&gate);

        let deadline = Instant::now() + Duration::from_secs(5);
        while !conn1.core.link.rests() || !conn2.core.link.rests() {
            assert!(Instant::now() < deadline, "TLS conns did not rest");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(pool.blocked_bound_for_test(0), None);
        // Drain the initial handshake `Incoming::Authenticated` markers so the
        // assertions below observe only the post-gate PINGREQ packets.
        let mut init = VecDeque::new();
        conn1.drain_incoming(&mut init, 8);
        init.clear();
        conn2.drain_incoming(&mut init, 8);

        gate.close();
        client1.write_all(&[0xc0, 0]).unwrap();
        client1.flush().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while gate.deferred_count() < 1 {
            assert!(Instant::now() < deadline, "TLS conn1 not deferred");
            std::thread::sleep(Duration::from_millis(1));
        }
        client2.write_all(&[0xc0, 0]).unwrap();
        client2.flush().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while gate.deferred_count() < 2 {
            assert!(Instant::now() < deadline, "TLS conn2 not deferred");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(pool.blocked_bound_for_test(0), None);

        let (reached, at_pre_flush) = std::sync::mpsc::sync_channel(1);
        let (release, held) = std::sync::mpsc::sync_channel(1);
        pool.set_pre_core_flush_hold_for_test(0, reached, held);

        {
            let _hold = pool.hold();
            gate.open();
        }

        let mut in1 = VecDeque::new();
        let mut in2 = VecDeque::new();
        let deadline = Instant::now() + Duration::from_secs(2);
        while (in1.is_empty() || in2.is_empty()) && Instant::now() < deadline {
            if at_pre_flush.try_recv().is_ok() {
                let _ = release.send(());
                panic!("pure-TLS multi-task pass unexpectedly activated CoreWakeHold");
            }
            conn1.drain_incoming(&mut in1, 8);
            conn2.drain_incoming(&mut in2, 8);
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(
            at_pre_flush.try_recv().is_err(),
            "pure-TLS multi-task pass unexpectedly activated CoreWakeHold"
        );
        assert_eq!(in1.len(), 1);
        assert_eq!(in2.len(), 1);
        conn1.close();
        conn2.close();
        let _ = ended(&pool, &conn1, Instant::now(), 0);
        let _ = ended(&pool, &conn2, Instant::now(), 0);
    }

    /// Waits until the task of `connection` rests.
    fn rested(connection: &Connection, what: &str) {
        within(what, || connection.core.link.rests());
    }

    /// Takes the packets of `connection` until `count` PINGREQs came, and
    /// fails on anything else.
    fn pings(connection: &Connection, count: usize, what: &str) {
        let mut seen = 0;
        let mut incoming = VecDeque::new();
        let end = Instant::now() + Duration::from_secs(5);
        while seen < count {
            assert!(Instant::now() < end, "{what}: {seen} of {count}");
            connection.drain_incoming(&mut incoming, 64);
            for packet in incoming.drain(..) {
                assert!(
                    matches!(packet, Incoming::Packet { first: 0xc0, .. }),
                    "{what}: unexpected {packet:?}"
                );
                seen += 1;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(seen, count, "{what}");
    }

    /// The records `plaintext` makes, sealed by `client` and not sent.
    fn sealed(
        client: &mut rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
        plaintext: &[u8],
    ) -> Vec<u8> {
        client.conn.writer().write_all(plaintext).unwrap();
        let mut records = Vec::new();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut records).unwrap();
        }
        records
    }

    /// A task that holds the only thread of `pool` until the sender returned
    /// is sent to (or dropped), so that what arrives meanwhile is reported
    /// by one poll; the socket returned is its descriptor's peer.
    fn hold_reactor(pool: &Reactors) -> (std::sync::mpsc::SyncSender<()>, TcpStream) {
        struct Barrier {
            stream: TcpStream,
            hold: Option<super::FinishHold>,
        }
        impl Driven for Barrier {
            fn descriptor(&self) -> RawFd {
                self.stream.as_raw_fd()
            }
            fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
                if let Some((reached, release)) = self.hold.take() {
                    let _ = reached.send(());
                    let _ = release.recv();
                }
                Err("barrier_done")
            }
            fn finish(self: Box<Self>, _code: &'static str) {}
        }
        let (other, peer) = socket_pair();
        other.set_nonblocking(true).unwrap();
        let (reached, at_barrier) = std::sync::mpsc::sync_channel(1);
        let (release, held) = std::sync::mpsc::sync_channel(1);
        let link = pool.link(Wake::new());
        pool.register(
            &link,
            Box::new(Barrier {
                stream: other,
                hold: Some((reached, held)),
            }),
        );
        at_barrier
            .recv_timeout(Duration::from_secs(5))
            .expect("the reactor never reached the barrier");
        (release, peer)
    }

    /// Whether the peer's end of stream (`EPOLLRDHUP`) reaches the socket of
    /// `connection` within `limit`, observed on a poll instance of the test
    /// alone, which reads nothing from the socket.
    fn read_closed_within(connection: &Connection, limit: Duration) -> bool {
        use mio::unix::SourceFd;
        let mut poll = mio::Poll::new().unwrap();
        let descriptor = connection.core.stream.as_raw_fd();
        poll.registry()
            .register(
                &mut SourceFd(&descriptor),
                mio::Token(0),
                mio::Interest::READABLE,
            )
            .unwrap();
        let mut events = mio::Events::with_capacity(4);
        let end = Instant::now() + limit;
        loop {
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            match poll.poll(&mut events, Some(left)) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => panic!("polling the server socket: {error}"),
            }
            if events.iter().any(mio::event::Event::is_read_closed) {
                return true;
            }
        }
    }

    /// An established transport past its authentication: its receipt taken
    /// and its task at rest.
    fn quiet(
        pool: &Reactors,
        pki: &Pki,
    ) -> (
        Connection,
        rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
    ) {
        let (connection, client) = established(pool, pki);
        let mut init = VecDeque::new();
        connection.drain_incoming(&mut init, 8);
        assert!(
            matches!(init.front(), Some(Incoming::Authenticated { .. })),
            "{init:?}"
        );
        rested(
            &connection,
            "the transport never rested after its handshake",
        );
        (connection, client)
    }

    /// A record that arrives whole is read by one `recv`: the read is short,
    /// the TLS state holds no plaintext once the parser took the packet, and
    /// the task rests without a second turn whose only result is EAGAIN. The
    /// next record raises a new edge and costs one `recv` again.
    #[test]
    fn a_short_tls_read_rests_without_a_confirming_eagain() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        let before = connection.socket_reads();
        client.write_all(&[0xc0, 0]).unwrap();
        client.flush().unwrap();
        pings(&connection, 1, "the first PINGREQ never came");
        rested(
            &connection,
            "the transport never rested after the first record",
        );
        assert_eq!(
            connection.socket_reads() - before,
            1,
            "a short TLS read made a confirming EAGAIN recv"
        );
        client.write_all(&[0xc0, 0]).unwrap();
        client.flush().unwrap();
        pings(&connection, 1, "the record after the rest was never read");
        rested(
            &connection,
            "the transport never rested after the second record",
        );
        assert_eq!(connection.socket_reads() - before, 2);
        connection.close();
        let _ = ended(&pool, &connection, Instant::now(), 0);
    }

    /// One record carrying more packets than one turn takes leaves plaintext
    /// in the TLS state after a short read: the task does not rest on it,
    /// and every packet comes without another arrival. A rest on any short
    /// read would strand the rest of the record until the next edge.
    #[test]
    fn a_short_tls_read_does_not_rest_on_plaintext_left_in_the_session() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        const PINGS: usize = 3000;
        let records = sealed(&mut client, &[0xc0, 0].repeat(PINGS));
        assert_eq!(records.len(), 2 * PINGS + RECORD_OVERHEAD, "one record");
        client.sock.write_all(&records).unwrap();
        pings(&connection, PINGS, "packets of the record were stranded");
        rested(&connection, "the transport never rested");
        connection.close();
        let _ = ended(&pool, &connection, Instant::now(), 0);
    }

    /// The buffer that a long record took is given back once the record is
    /// whole, before its packets are taken and without another read of the
    /// socket; not while the record waits for its last byte.
    #[test]
    fn the_buffer_of_a_long_record_is_given_back_once_it_is_whole() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        let released = || std::mem::take(&mut *connection.core.probes.tls_buffers.lock().unwrap());
        within("the buffer of the handshake was kept", || {
            released().last() == Some(&TLS_READ)
        });
        const PINGS: usize = RECORD_BODY / 2;
        let record = sealed(&mut client, &[0xc0, 0].repeat(PINGS));
        assert_eq!(record.len(), RECORD_BODY + RECORD_OVERHEAD, "one record");
        let (last, begun) = record.split_last().unwrap();
        let received = || connection.output_progress().received;
        let read = received() + begun.len() as u64;
        client.sock.write_all(begun).unwrap();
        // It has a time to come whole, which the transport waits for.
        within("the record was not read", || {
            received() == read && connection.core.link.sleeps()
        });
        assert_eq!(released(), [0; 0], "a record that is not whole");
        client.sock.write_all(&[*last]).unwrap();
        let buffers = std::cell::RefCell::new(Vec::new());
        within("the buffer was kept", || {
            buffers.borrow_mut().extend(released());
            !buffers.borrow().is_empty()
        });
        assert_eq!(buffers.into_inner(), [TLS_READ]);
        pings(&connection, PINGS, "packets of the record were stranded");
        connection.close();
        let _ = ended(&pool, &connection, Instant::now(), 0);
    }

    /// The bytes of a record count as they come, once each, before it is whole:
    /// a client that sends a long one slowly is not silent.
    #[test]
    fn the_bytes_of_a_record_count_before_it_is_whole() {
        const PINGS: usize = RECORD_BODY / 2;
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        let received = || connection.output_progress().received;
        let record = sealed(&mut client, &[0xc0, 0].repeat(PINGS));
        assert_eq!(record.len(), RECORD_BODY + RECORD_OVERHEAD, "one record");
        let mut sent = received();
        assert!(sent > 0, "its handshake");
        let (last, begun) = record.split_last().unwrap();
        for part in begun.chunks(5_000) {
            client.sock.write_all(part).unwrap();
            sent += part.len() as u64;
            within("the bytes of a record begun do not count", || {
                received() == sent
            });
        }
        client.sock.write_all(&[*last]).unwrap();
        pings(&connection, PINGS, "packets of the record were stranded");
        assert_eq!(received(), sent + 1);
        connection.close();
        let _ = ended(&pool, &connection, Instant::now(), 0);
    }

    /// Wherever the reads cut them, the headers tell when no record is begun.
    #[test]
    fn records_are_followed_across_any_cut() {
        let mut stream = Vec::new();
        let mut ends = Vec::new();
        for body in [0u16, 1, 300, 5] {
            stream.extend([0x17, 3, 3]);
            stream.extend(body.to_be_bytes());
            stream.resize(stream.len() + usize::from(body), 0xff);
            ends.push(stream.len());
        }
        for size in 1..=stream.len() {
            let (mut records, mut read) = (Records::default(), 0);
            for piece in stream.chunks(size) {
                records.follow(piece);
                read += piece.len();
                assert_eq!(records.between(), ends.contains(&read), "{read} by {size}");
                let start = *ends.iter().rfind(|end| **end <= read).unwrap_or(&0);
                let end = *ends.iter().find(|end| **end > read).unwrap_or(&read);
                assert_eq!(records.came(), read - start, "{read} by {size}");
                assert_eq!(records.ended(), start > read - piece.len());
                let header = read > start && read < start + 5;
                assert_eq!(
                    records.begun(),
                    (read > start && !header).then_some(end - start)
                );
                let known = if header { start + 5 } else { end };
                assert_eq!(records.rest(), if read > start { known - read } else { 0 });
            }
        }
    }

    /// A last record and the end of the stream behind one edge, after the
    /// task rested: the reactor is held until both are queued, so one poll
    /// reports them. The short read that takes the record does not prove
    /// the socket drained, since that edge reported the end; the end is
    /// read, and the transport ends, with no further edge.
    #[test]
    fn a_last_tls_record_and_the_end_behind_one_edge_end_the_transport() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        let records = sealed(&mut client, &[0xc0, 0]);
        let (release, _other) = hold_reactor(&pool);
        client.sock.write_all(&records).unwrap();
        client.sock.shutdown(std::net::Shutdown::Write).unwrap();
        // The end has reached the server socket before the reactor runs
        // again: both are reported by the edge of its next pass.
        assert!(
            read_closed_within(&connection, Duration::from_secs(5)),
            "set-up: the server socket never received the end"
        );
        release.send(()).unwrap();
        within("the end behind the last record was never read", || {
            connection.queued_incoming() >= 2
        });
        let mut incoming = VecDeque::new();
        connection.drain_incoming(&mut incoming, 8);
        assert!(
            matches!(incoming.front(), Some(Incoming::Packet { first: 0xc0, .. })),
            "the last PINGREQ was not read: {incoming:?}"
        );
        assert!(
            matches!(
                incoming.get(1),
                Some(Incoming::InputEnded { code: "tls_eof" })
            ),
            "{incoming:?}"
        );
        assert!(!connection.is_finished());
    }

    /// A short read stops at a TCP urgent mark with ordinary bytes queued
    /// behind it under the same edge. The transport that rests on short
    /// reads asks for `EPOLLPRI`, whose report makes it drain to EAGAIN:
    /// the record behind the mark is read with no further arrival.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn a_tls_record_behind_a_tcp_urgent_mark_is_read_without_another_arrival() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        let first = sealed(&mut client, &[0xc0, 0]);
        let second = sealed(&mut client, &[0xc0, 0]);
        // The reactor waits inside another task while the record, the
        // urgent byte and the next record queue behind one edge.
        let (release, _other) = hold_reactor(&pool);
        client.sock.write_all(&first).unwrap();
        socket2::SockRef::from(&client.sock)
            .send_out_of_band(&[0xff])
            .unwrap();
        client.sock.write_all(&second).unwrap();
        std::thread::sleep(Duration::from_millis(20));
        release.send(()).unwrap();
        pings(
            &connection,
            2,
            "the record behind the urgent mark was stranded",
        );
        assert!(!connection.is_finished());
        connection.close();
        let _ = ended(&pool, &connection, Instant::now(), 0);
    }

    /// Packets that arrive with the client's last handshake flight, read
    /// by a handshake turn after an earlier one saw EAGAIN and with no
    /// readiness reported since, are all taken without another edge: the
    /// task does not rest while the session holds their plaintext, though
    /// the first active turn ends at its packet bound on a packet boundary.
    #[test]
    fn packets_read_with_the_last_handshake_flight_all_come_without_another_edge() {
        const PINGS: usize = 200;
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let security = Security::load(&TlsFiles {
            cert: pki.0.join("server.crt"),
            key: pki.0.join("server.key"),
            client_ca: pki.0.join("ca.crt"),
            identities: pki.0.join("identities.json"),
        })
        .unwrap();
        let (server, socket) = socket_pair();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let (core, connection) = open_on(&pool, server, Wake::new(), None, true).unwrap();
        let mut task = Task {
            core: Arc::clone(&core),
            state: ServerConnection::new(security.tls).unwrap(),
            framing: Plain,
            clock: shared_clock(),
            policy: Some(security.policy),
            min_version: ProtocolVersion::TLSv1_3,
            stalled: None,
            machine: Machine::new(),
            #[cfg(feature = "test-hooks")]
            trace: (
                crate::writer::Hooks::default(),
                crate::events::Events::open(&pki.0.join("events-tls-flight.jsonl")).unwrap(),
            ),
        };
        task.state
            .set_buffer_limit(Some(crate::security::TLS_BUFFER_BYTES));
        let mut scratch = ReactorScratch::new();
        let mut client = rustls::StreamOwned::new(client(&pki), socket);
        while client.conn.wants_write() {
            client.conn.write_tls(&mut client.sock).unwrap();
        }
        std::thread::sleep(Duration::from_millis(20));
        // The server's flight, then EAGAIN: the read debt is paid.
        task.turn(&mut scratch).unwrap();
        assert!(
            !task.machine.read_owed,
            "the handshake turn never saw EAGAIN"
        );
        while client.conn.is_handshaking() {
            client.conn.read_tls(&mut client.sock).unwrap();
            client.conn.process_new_packets().unwrap();
        }
        let flight = sealed(&mut client, &[0xc0, 0].repeat(PINGS));
        client.sock.write_all(&flight).unwrap();
        std::thread::sleep(Duration::from_millis(20));
        // No readiness is reported: the turns run as the reactor runs them,
        // until one neither advances nor leaves work behind.
        let (mut pings, mut incoming) = (0, VecDeque::new());
        for _ in 0..4 * super::reactor::TURNS {
            let turn = task.turn(&mut scratch).unwrap();
            connection.drain_incoming(&mut incoming, 64);
            pings += incoming
                .drain(..)
                .filter(|packet| matches!(packet, Incoming::Packet { first: 0xc0, .. }))
                .count();
            if !turn.progress || turn.settled {
                break;
            }
        }
        assert_eq!(
            pings, PINGS,
            "packets read with the handshake were stranded"
        );
    }

    /// A first ciphertext write that a signal interrupts after it held the
    /// thread past the write budget: the budget counts from before the
    /// frame was sealed, so the retry finds it spent; the transport ends at
    /// the write deadline and no byte of the frame leaves.
    #[test]
    fn a_first_ciphertext_write_interrupted_past_its_budget_ends_without_a_second_budget() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        connection.interrupt_writes(1);
        connection.on_interrupted_write(|| {
            std::thread::sleep(TEST_WRITE_TIMEOUT + Duration::from_millis(50))
        });
        connection.try_send_outgoing(pingresp()).unwrap();
        let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
        assert_eq!(reason, Some("tls_write_timeout"));
        client
            .sock
            .set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        let mut bytes = Vec::new();
        let _ = client.sock.read_to_end(&mut bytes);
        assert!(
            bytes.is_empty(),
            "{} bytes left after the deadline",
            bytes.len()
        );
    }

    /// One nanosecond of the writes' monotonic clock.
    const NS: Duration = Duration::from_nanos(1);

    /// The task, its connection, the client, the turns' scratch.
    type Direct = (
        Task,
        Connection,
        rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
        ReactorScratch,
    );

    /// A TLS transport whose turns this thread runs, as the single-owner
    /// pass runs them, past its handshake with a client of the demo
    /// credentials and settled.
    fn direct(pki: &Pki) -> Direct {
        direct_writing(pki, TEST_WRITE_TIMEOUT)
    }

    /// `direct`, `write` being the time of a write.
    fn direct_writing(pki: &Pki, write: Duration) -> Direct {
        direct_with(pki, &TransportLimits::writing(write))
    }

    /// `direct`, with these limits.
    fn direct_with(pki: &Pki, limits: &TransportLimits) -> Direct {
        let security = Security::load(&TlsFiles {
            cert: pki.0.join("server.crt"),
            key: pki.0.join("server.key"),
            client_ca: pki.0.join("ca.crt"),
            identities: pki.0.join("identities.json"),
        })
        .unwrap();
        let (server, socket) = socket_pair();
        let pool = Reactors::shared().unwrap();
        let (core, connection) = open_with(
            pool,
            server,
            Wake::new(),
            None,
            crate::net::Wire::Tls,
            limits,
        )
        .unwrap();
        let connection = connection.opened();
        let mut task = Task {
            core,
            state: ServerConnection::new(security.tls).unwrap(),
            framing: Plain,
            clock: shared_clock(),
            policy: Some(security.policy),
            min_version: ProtocolVersion::TLSv1_3,
            stalled: None,
            machine: Machine::new().with_handshake_timeout(SET_UP),
            #[cfg(feature = "test-hooks")]
            trace: (
                crate::writer::Hooks::default(),
                crate::events::Events::open(&pki.0.join(format!("events-direct-{}.jsonl", {
                    static NEXT: AtomicUsize = AtomicUsize::new(0);
                    NEXT.fetch_add(1, Ordering::Relaxed)
                })))
                .unwrap(),
            ),
        };
        task.state
            .set_buffer_limit(Some(crate::security::TLS_BUFFER_BYTES));
        let mut scratch = ReactorScratch::new();
        socket
            .set_read_timeout(Some(Duration::from_millis(2)))
            .unwrap();
        let mut client = rustls::StreamOwned::new(client(pki), socket);
        let end = Instant::now() + SET_UP;
        loop {
            assert!(Instant::now() < end, "the handshake did not end");
            while client.conn.wants_write() {
                client.conn.write_tls(&mut client.sock).unwrap();
            }
            let turn = task.turn(&mut scratch).unwrap();
            match client.conn.read_tls(&mut client.sock) {
                Ok(_) => {
                    client.conn.process_new_packets().unwrap();
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    if matches!(task.machine.phase, Phase::Active)
                        && !client.conn.is_handshaking()
                        && !client.conn.wants_write()
                        && !turn.progress
                    {
                        break;
                    }
                }
                Err(error) => panic!("{error}"),
            }
        }
        client.sock.set_read_timeout(Some(SET_UP)).unwrap();
        let mut init = VecDeque::new();
        connection.drain_incoming(&mut init, 8);
        assert!(
            matches!(init.front(), Some(Incoming::Authenticated { .. })),
            "{init:?}"
        );
        assert!(!task.state.wants_write() && task.machine.control_pending.is_none());
        (task, connection, client, scratch)
    }

    /// The memory of a long packet is counted on TLS too
    /// (`the_memory_of_a_long_packet_is_counted`).
    #[test]
    fn the_memory_of_a_long_encrypted_packet_is_counted() {
        use crate::net::tests::{arrived, counted_whole, in_pieces, whole};
        const TOTAL: usize = 1 << 20;
        let pki = pki();
        let (mut task, connection, mut client, mut scratch) = direct(&pki);
        connection.open_input(0);
        let (bytes, pieces) = in_pieces(TOTAL);
        let header = bytes.len() - TOTAL;
        let mut sent = 0;
        for piece in pieces {
            let part = &bytes[sent..sent + piece];
            sent += piece;
            std::thread::scope(|scope| {
                scope.spawn(|| client.write_all(part).unwrap());
                let end = Instant::now() + SET_UP;
                while !arrived(&task.machine.parser, sent - header)
                    && connection.queued_incoming() == 0
                {
                    assert!(Instant::now() < end, "{sent} bytes sent, not read");
                    task.readable(false);
                    task.turn(&mut scratch).unwrap();
                    counted_whole(&task.core, &task.machine.parser);
                }
            });
        }
        whole(&connection, &bytes[header..]);
        let held = crate::net::room::Holder::held(&*task.core);
        assert_eq!(held.whole, bytes.len());
    }

    /// A record is kept until its last byte is taken, and counts until then
    /// (`a_read_counts_until_its_last_byte_is_taken`).
    #[test]
    fn a_record_counts_until_its_last_byte_is_taken() {
        use crate::net::intake_tests::{BEHIND, stopped_behind};
        let pki = pki();
        let (mut task, connection, mut client, mut scratch) = direct(&pki);
        connection.open_input(0);
        let bytes = stopped_behind(10_000);
        client.write_all(&bytes).unwrap();
        for (left, kept) in [(BEHIND, bytes.len() + RECORD_OVERHEAD), (0, 0)] {
            let end = Instant::now() + SET_UP;
            while held(&mut task.state) != left {
                assert!(Instant::now() < end, "{left} bytes are not left");
                task.readable(false);
                task.turn(&mut scratch).unwrap();
            }
            let held = crate::net::room::Holder::held(&*task.core);
            assert_eq!(held.read, kept);
            let mut lane = VecDeque::new();
            connection.drain_incoming(&mut lane, crate::net::INPUT_SLOTS);
        }
    }

    /// Runs `task` on the bytes that `client` sends, until it has read them.
    fn takes(
        task: &mut Task,
        client: &rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
        scratch: &mut ReactorScratch,
        bytes: &[u8],
    ) -> Option<Instant> {
        let before = task.core.received.load(Ordering::Relaxed);
        (&client.sock).write_all(bytes).unwrap();
        let end = Instant::now() + SET_UP;
        loop {
            assert!(Instant::now() < end, "{} bytes sent, not read", bytes.len());
            task.readable(false);
            let deadline = task.turn(scratch).unwrap().deadline;
            let read = task.core.received.load(Ordering::Relaxed) - before;
            if read == bytes.len() as u64 && !task.machine.read_owed {
                return deadline;
            }
        }
    }

    /// The code of the end of its input that `task` told the core.
    fn input_ended(connection: &Connection) -> Option<&'static str> {
        let mut incoming = VecDeque::new();
        connection.drain_incoming(&mut incoming, 8);
        incoming.iter().find_map(|item| match item {
            Incoming::InputEnded { code } => Some(*code),
            _ => None,
        })
    }

    /// A record that a client begins has the time of a packet, 60 s without a
    /// byte, though no packet shows before it is whole: each of its bytes
    /// starts it again, and it is judged once those that came were read.
    #[test]
    fn a_record_begun_has_the_time_of_a_packet() {
        for must_drain in [false, true] {
            has_the_time_of_a_packet(must_drain);
        }
    }

    /// `must_drain`: each read is followed by one that finds nothing.
    fn has_the_time_of_a_packet(must_drain: bool) {
        const NEARLY: Duration = Duration::from_secs(50);
        let waited = |task: &mut Task, time| {
            *task.machine.record_since.as_mut().unwrap() -= time;
        };
        let pki = pki();
        let (mut task, connection, mut client, mut scratch) = direct(&pki);
        task.readable(must_drain);
        let record = sealed(&mut client, &[0xc0, 0]);
        let start = Instant::now();
        for byte in &record[..3] {
            let deadline = takes(&mut task, &client, &mut scratch, &[*byte]);
            assert!(deadline.unwrap() >= start + PARTIAL_PACKET_TIMEOUT);
            waited(&mut task, NEARLY);
            let deadline = task.turn(&mut scratch).unwrap().deadline;
            assert!(deadline.unwrap() < Instant::now() + Duration::from_secs(11));
        }
        // Read late, a byte that came still counts.
        waited(&mut task, NEARLY);
        takes(&mut task, &client, &mut scratch, &record[3..4]);
        assert_eq!(input_ended(&connection), None);
        waited(&mut task, PARTIAL_PACKET_TIMEOUT);
        task.turn(&mut scratch).unwrap();
        assert_eq!(input_ended(&connection), Some("partial_packet_timeout"));

        let (mut task, connection, mut client, mut scratch) = direct(&pki);
        let record = sealed(&mut client, &[0xc0, 0]);
        let (last, begun) = record.split_last().unwrap();
        takes(&mut task, &client, &mut scratch, begun);
        waited(&mut task, NEARLY);
        assert_eq!(takes(&mut task, &client, &mut scratch, &[*last]), None);
        assert_eq!(connection.queued_incoming(), 1, "the PINGREQ");
    }

    /// A record that brings nothing to the packet in progress, here a new key,
    /// does not start its time again: once the record is whole, the packet
    /// ends if its own time is over, and not before.
    #[test]
    fn a_record_that_brings_nothing_leaves_the_packet_its_time() {
        for (waited, ends) in [(50, false), (61, true)] {
            let pki = pki();
            let (mut task, connection, mut client, mut scratch) = direct(&pki);
            let packet = sealed(&mut client, &[0x30, 9, 0]);
            let deadline = takes(&mut task, &client, &mut scratch, &packet).unwrap();
            client.conn.refresh_traffic_keys().unwrap();
            let mut key = Vec::new();
            while client.conn.wants_write() {
                client.conn.write_tls(&mut key).unwrap();
            }
            let (last, begun) = key.split_last().unwrap();
            takes(&mut task, &client, &mut scratch, begun);
            let partial = task.machine.parser.partial.as_mut().unwrap();
            partial.wait.as_mut().unwrap().since -= Duration::from_secs(waited);
            let during = task.turn(&mut scratch).unwrap().deadline;
            assert!(during.unwrap() >= deadline, "the record has its own time");
            assert_eq!(input_ended(&connection), None, "{waited} s");
            takes(&mut task, &client, &mut scratch, &[*last]);
            let code = ends.then_some("partial_packet_timeout");
            assert_eq!(input_ended(&connection), code, "{waited} s");
        }
    }

    /// A packet whose rest came in time and is read late completes on TLS too.
    #[test]
    fn an_encrypted_packet_read_late_completes() {
        let pki = pki();
        let (mut task, connection, mut client, mut scratch) = direct(&pki);
        let first = sealed(&mut client, &[0x30, 4, 0]);
        takes(&mut task, &client, &mut scratch, &first);
        let partial = task.machine.parser.partial.as_mut().unwrap();
        partial.wait.as_mut().unwrap().since -= 2 * PARTIAL_PACKET_TIMEOUT;
        let rest = sealed(&mut client, &[1, b't', b'x']);
        takes(&mut task, &client, &mut scratch, &rest);
        assert_eq!(connection.queued_incoming(), 1);
        assert_eq!(input_ended(&connection), None);
    }

    /// The plaintext, for packets that are never taken in parts.
    struct InOneLook<'a>(Plaintext<'a>);

    impl Source for InOneLook<'_> {
        fn ahead(
            &mut self,
            observed: &mut Option<FrameObservation>,
        ) -> Result<&[u8], &'static str> {
            self.0.ahead(observed)
        }

        fn pass(&mut self, count: usize) {
            self.0.pass(count);
        }

        fn pull(&mut self, _into: &mut [u8], _partial: bool) -> Result<usize, &'static str> {
            panic!("taken in parts");
        }
    }

    /// What `room` counts for `connection` alone.
    #[track_caller]
    fn takes_of(room: &InputRoom, connection: &Connection, held: usize) {
        assert_eq!(connection.held_input(), held);
        assert_eq!(room.count(), held.saturating_sub(OWN));
    }

    /// A long record that a client begins takes the buffer that it needs, once
    /// its header has come. Its buffer goes back when it opens, and the packet
    /// that it held counts alone.
    #[test]
    fn a_record_begun_takes_the_room_of_its_buffer_until_it_opens() {
        let pki = pki();
        let room = Arc::new(InputRoom::new(60_000, PACKET_ROOM));
        let limits = TransportLimits {
            room: Some(Arc::clone(&room)),
            ..TransportLimits::DEFAULT
        };
        let (mut task, connection, mut client, mut scratch) = direct_with(&pki, &limits);
        connection.open_input(0);
        let packet = whole(16_000);
        let record = sealed(&mut client, &packet);
        let (last, begun) = record.split_last().unwrap();
        // All of it in what the connection has: its header is not whole.
        takes(&mut task, &client, &mut scratch, &begun[..4]);
        takes_of(&room, &connection, 0);
        takes(&mut task, &client, &mut scratch, &begun[4..5_000]);
        takes_of(&room, &connection, RECORD_ROOM);
        assert_eq!(connection.core.held().came, 5_000);
        takes(&mut task, &client, &mut scratch, &begun[5_000..]);
        assert_eq!(task.machine.buffer, BUFFER_OWN + RECORD_ROOM);
        takes_of(&room, &connection, RECORD_ROOM);
        takes(&mut task, &client, &mut scratch, &[*last]);
        assert_eq!(task.machine.buffer, TLS_READ);
        takes_of(&room, &connection, packet.len());
        assert_eq!(connection.core.held().came, packet.len() as u64);
        connection.settle_input(packet.len() as u32, Owes::Nothing);
        takes_of(&room, &connection, 0);
        // A packet of several records asks once, for all of them.
        let packet = whole(30_000);
        let records = sealed(&mut client, &packet);
        let (last, begun) = records.split_last().unwrap();
        for part in begun.chunks(9_000) {
            takes(&mut task, &client, &mut scratch, part);
        }
        takes_of(&room, &connection, packet.len() + RECORD_ROOM);
        takes(&mut task, &client, &mut scratch, &[*last]);
        takes_of(&room, &connection, packet.len());
        connection.settle_input(packet.len() as u32, Owes::Nothing);
        // The start of the next record keeps the buffer, which counts, though
        // nobody knows yet what to ask for.
        let packet = whole(16_000);
        let mut records = sealed(&mut client, &packet);
        records.extend(&sealed(&mut client, &[0xc0, 0])[..3]);
        takes(&mut task, &client, &mut scratch, &records);
        assert!(task.machine.buffer > BUFFER_OWN);
        let buffer = task.machine.buffer - BUFFER_OWN;
        takes_of(&room, &connection, packet.len() + buffer);
    }

    /// The last read of a long record may bring others behind it, or the goodbye
    /// of the client, when a turn takes fewer packets than they hold. The TLS
    /// state then offers no buffer: the one that it has counts, until a later
    /// turn gives it back or the connection ends.
    #[test]
    fn a_long_record_and_what_follows_it_hold_more_packets_than_a_turn_takes() {
        for goodbye in [false, true] {
            let pki = pki();
            let room = Arc::new(InputRoom::new(60_000, PACKET_ROOM));
            let limits = TransportLimits {
                room: Some(Arc::clone(&room)),
                ..TransportLimits::DEFAULT
            };
            let (mut task, connection, mut client, mut scratch) = direct_with(&pki, &limits);
            connection.open_input(0);
            let mut bytes = sealed(&mut client, &[0xc0, 0].repeat(8_192));
            let mut pings = 8_192;
            if goodbye {
                client.conn.send_close_notify();
                client.conn.write_tls(&mut bytes).unwrap();
            } else {
                bytes.extend(sealed(&mut client, &[0xc0, 0].repeat(500)));
                pings += 500;
            }
            (&client.sock).write_all(&bytes).unwrap();
            let (end, mut lane) = (Instant::now() + SET_UP, VecDeque::new());
            let packets = |lane: &VecDeque<Incoming>| {
                let packets = lane
                    .iter()
                    .filter(|one| matches!(one, Incoming::Packet { .. }));
                packets.count()
            };
            while packets(&lane) < pings {
                assert!(Instant::now() < end, "{} of {pings}", packets(&lane));
                task.readable(false);
                task.turn(&mut scratch).unwrap();
                assert!(room.count() <= 2 * pings + RECORD_ROOM);
                connection.drain_incoming(&mut lane, INPUT_SLOTS);
            }
            task.turn(&mut scratch).unwrap();
            if !goodbye {
                assert_eq!(task.machine.buffer, TLS_READ);
                takes_of(&room, &connection, 0);
            }
        }
    }

    /// The room knows a client whose socket takes no more, as long as it takes no
    /// more. It ends the connection at once then, as when its input has ended.
    #[test]
    fn a_client_that_does_not_read_ends_at_once_for_room_as_one_that_sends_no_more() {
        for ended in [false, true] {
            let pki = pki();
            let limits = TransportLimits {
                room: Some(Arc::new(InputRoom::new(50_000, PACKET_ROOM))),
                ..TransportLimits::DEFAULT
            };
            let (mut task, connection, mut client, mut scratch) = direct_with(&pki, &limits);
            connection.open_input(0);
            let packet = sealed(&mut client, &whole(4_000));
            takes(&mut task, &client, &mut scratch, &packet);
            connection.settle_input(0, Owes::Reading);
            assert!(!task.core.held().stuck);
            if ended {
                client.sock.shutdown(std::net::Shutdown::Write).unwrap();
                task.readable(true);
                while task.turn(&mut scratch).unwrap().progress {}
                assert!(connection.input_ended());
            } else {
                connection.script_writes(&[super::ScriptedWrite::WouldBlock]);
                connection.try_send_outgoing(pingresp()).unwrap();
                task.turn(&mut scratch).unwrap();
                assert!(task.core.held().stuck);
                // It reads.
                while task.turn(&mut scratch).unwrap().progress {}
                assert!(!task.core.held().stuck);
                connection.script_writes(&[super::ScriptedWrite::WouldBlock; 2]);
                connection.try_send_outgoing(pingresp()).unwrap();
                task.turn(&mut scratch).unwrap();
            }
            task.core.tell(Verdict::Over);
            let end = task.turn(&mut scratch);
            assert_eq!(end.err(), Some(crate::net::ROOM_NEEDED), "{ended}");
        }
    }

    /// Without room, a record that has begun is read no further than what the
    /// buffer of its connection has, for as long as it takes. A short one, that
    /// may bring acknowledgements, never waits.
    #[test]
    fn a_record_without_room_waits_in_the_line_and_a_short_one_passes() {
        let pki = pki();
        let room = Arc::new(InputRoom::new(50_000, PACKET_ROOM));
        let limits = TransportLimits {
            room: Some(Arc::clone(&room)),
            ..TransportLimits::DEFAULT
        };
        // The socket may have the bytes a little after they are sent.
        let runs = |task: &mut Task, scratch: &mut ReactorScratch, done: &dyn Fn(&Task) -> bool| {
            let end = Instant::now() + SET_UP;
            while !done(task) {
                assert!(Instant::now() < end, "not done: {:?}", task.core.held());
                task.readable(false);
                while task.turn(scratch).unwrap().progress {}
            }
        };
        let in_line = |task: &Task| task.machine.parser.reading.waits();
        let packet = whole(16_000);
        let (mut full, holds, mut holder, mut scratch) = direct_with(&pki, &limits);
        let (mut task, waits, mut waiter, _) = direct_with(&pki, &limits);
        holds.open_input(0);
        waits.open_input(0);
        // The core has not admitted them yet: the room comes back without them.
        for _ in 0..2 {
            let record = sealed(&mut holder, &packet);
            takes(&mut full, &holder, &mut scratch, &record);
        }

        let record = sealed(&mut waiter, &packet);
        let before = task.core.received.load(Ordering::Relaxed);
        (&waiter.sock).write_all(&record).unwrap();
        runs(&mut task, &mut scratch, &in_line);
        let read = task.core.received.load(Ordering::Relaxed) - before;
        assert_eq!(read, TLS_READ as u64);
        assert!(!task.turn(&mut scratch).unwrap().progress);
        assert_eq!(task.machine.record_since, None, "its time runs");

        let pubrels: Vec<u8> = (1..=8).flat_map(|id| [0x62, 2, 0, id]).collect();
        let record = sealed(&mut holder, &pubrels);
        assert!(record.len() <= SHORT_RECORD);
        takes(&mut full, &holder, &mut scratch, &record);
        assert_eq!(holds.queued_incoming(), 10, "a PUBREL waits for room");
        let record = sealed(&mut holder, &[0xc0, 0].repeat(10 * SHORT_RECORD));
        (&holder.sock).write_all(&record).unwrap();
        runs(&mut full, &mut scratch, &in_line);
        assert_eq!(holds.queued_incoming(), 10);

        holds.settle_input(2 * packet.len() as u32, Owes::Nothing);
        runs(&mut task, &mut scratch, &|_| waits.queued_incoming() == 1);
        runs(&mut full, &mut scratch, &|_| holds.queued_incoming() > 10);
    }

    /// A client that ends while it waits for room is known at once if what came
    /// of its packet, or of the record that it began, can never be whole
    /// (`intake_tests::a_client_that_ends_in_a_packet_without_room_does_not_wait_for_it`).
    /// A record that is whole may bring the last packets of the client: it is
    /// opened once it has room, and what follows it is known then.
    #[test]
    fn a_client_that_ends_in_a_record_without_room_does_not_wait_for_it() {
        let pki = pki();
        // The packet, the bytes that never come of its records, and whether the
        // first of them is whole.
        for (length, lacks, opens) in [
            (16_000, 1, false),
            (30_000, 16_000, false),
            (30_000, 1, true),
            (30_000, 0, true),
        ] {
            let room = Arc::new(InputRoom::new(50_000, PACKET_ROOM));
            let limits = TransportLimits {
                room: Some(Arc::clone(&room)),
                ..TransportLimits::DEFAULT
            };
            let (mut full, holds, mut holder, mut scratch) = direct_with(&pki, &limits);
            let (mut task, waits, mut waiter, _) = direct_with(&pki, &limits);
            holds.open_input(0);
            waits.open_input(0);
            let packet = whole(9_000);
            for _ in 0..4 {
                let record = sealed(&mut holder, &packet);
                takes(&mut full, &holder, &mut scratch, &record);
            }
            let held = room.count();
            let records = sealed(&mut waiter, &whole(length));
            let sent = &records[..records.len() - lacks];
            (&waiter.sock).write_all(sent).unwrap();
            waiter.sock.shutdown(std::net::Shutdown::Write).unwrap();
            let runs = |task: &mut Task, scratch: &mut ReactorScratch, done: &dyn Fn() -> bool| {
                let end = Instant::now() + SET_UP;
                while !done() {
                    assert!(Instant::now() < end, "{length}, {lacks}");
                    task.readable(true);
                    task.input_closed();
                    while task.turn(scratch).unwrap().progress {}
                }
            };
            if opens {
                runs(&mut task, &mut scratch, &|| room.is_short());
                assert!(!task.turn(&mut scratch).unwrap().progress);
                assert!(!waits.input_ended());
                holds.settle_input(4 * packet.len() as u32, Owes::Nothing);
            }
            runs(&mut task, &mut scratch, &|| waits.input_ended());
            assert!(!room.is_short());
            if lacks == 0 {
                assert_eq!(waits.queued_incoming(), 2, "the packet, and the end");
                continue;
            }
            assert_eq!(room.count(), if opens { 0 } else { held });
            assert_eq!(input_ended(&waits), Some("truncated_packet"));
        }
    }

    /// Each byte counts once, whether the parser takes a packet in one look, in
    /// the record that holds it whole, or as the bytes of two records come; and
    /// so do those that wait behind it
    /// (`intake_tests::each_byte_counts_once_however_its_packet_is_taken`).
    #[test]
    fn each_encrypted_byte_counts_once_however_its_packet_is_taken() {
        use crate::net::intake_tests::{COUNTED_ONCE, counts_each_byte_once};
        let pki = pki();
        for cut in COUNTED_ONCE {
            let (mut task, connection, mut client, mut scratch) = direct(&pki);
            connection.open_input(0);
            counts_each_byte_once(&connection, cut, |bytes| {
                let record = sealed(&mut client, bytes);
                takes(&mut task, &client, &mut scratch, &record);
            });
        }
    }

    /// What a TLS connection reads and writes counts in the budget of a pass of
    /// its thread, as what a plain one does (`reactor::note_bytes`).
    #[test]
    fn encrypted_bytes_count_in_the_budget_of_a_pass() {
        reactor::count_reads_for_test();
        let pki = pki();
        let (mut task, connection, mut client, mut scratch) = direct(&pki);
        connection.open_input(0);
        let start = reactor::moved_bytes();
        let record = sealed(&mut client, &[0xc0, 0]);
        takes(&mut task, &client, &mut scratch, &record);
        assert_eq!(reactor::moved_bytes() - start, record.len() as u64);
        assert_eq!(connection.queued_incoming(), 1);
        let sent = task.core.taken();
        connection.try_send_outgoing(pingresp()).unwrap();
        while task.turn(&mut scratch).unwrap().progress {}
        let wrote = task.core.taken() - sent;
        assert!(wrote > 2, "a record of two bytes takes more: {wrote}");
        assert_eq!(reactor::moved_bytes() - start, record.len() as u64 + wrote);
    }

    /// A packet cut anywhere between two records completes, and the one that
    /// follows it in the second is read behind it. One that is whole in a
    /// record is never in progress.
    #[test]
    fn a_packet_cut_anywhere_between_two_records_completes() {
        let pki = pki();
        let (mut task, connection, mut client, mut scratch) = direct(&pki);
        connection.open_input(0);
        let mut packet = vec![0x30, 0xc8, 1, 0, 1, b't'];
        packet.extend(0..197);
        let next = [0xc0, 0];
        for cut in 1..packet.len() {
            let (first, rest) = packet.split_at(cut);
            let first = sealed(&mut client, first);
            takes(&mut task, &client, &mut scratch, &first);
            assert_eq!(connection.queued_incoming(), 0, "cut at {cut}");
            let rest = sealed(&mut client, &[rest, &next].concat());
            takes(&mut task, &client, &mut scratch, &rest);
            let mut incoming = VecDeque::new();
            connection.drain_incoming(&mut incoming, 8);
            let packets: Vec<_> = (incoming.iter())
                .map(|item| match item {
                    Incoming::Packet { first, body, .. } => (*first, &body[..]),
                    _ => panic!("cut at {cut}: no packet"),
                })
                .collect();
            assert_eq!(
                packets,
                [(0x30, &packet[3..]), (0xc0, &packet[..0])],
                "cut at {cut}"
            );
        }
        let whole = sealed(&mut client, &packet);
        client.sock.write_all(&whole).unwrap();
        let mut parser = Parser::default();
        let clock = shared_clock();
        let taken = loop {
            task.readable(false);
            task.read_ciphertext(READ_CHUNK, false).unwrap();
            let mut plaintext = InOneLook(Plaintext {
                tls: &mut task.state,
                allowed: &mut task.core.allowance(&parser),
            });
            let taken = parser.packet(&mut plaintext, &clock, &mut None).unwrap();
            if let Some(taken) = taken {
                break taken;
            }
        };
        assert!(matches!(taken, Incoming::Packet { body, .. } if body[..] == packet[3..]));
    }

    /// A frame with an hour of message expiry left, correlated `sequence`:
    /// boxed with the time of its write (`Next::Boxed`), and sealed once the
    /// socket has taken a byte of its header.
    fn timed(sequence: u64) -> Write {
        let now = shared_clock().now().unwrap();
        let encoded = crate::codec::encode_qos0_expiring(
            &SharedBytes::copy_from(b"t", 1).unwrap(),
            &SharedBytes::copy_from(b"payload", 7).unwrap(),
            false,
            Some(3600),
        )
        .unwrap();
        Write {
            correlation: correlation(sequence),
            bytes: FrameBytes::from(encoded.bytes),
            payload: None,
            expiry: Some(Box::new(WriteExpiry {
                expiry: MessageExpiry {
                    observed: MessageTime {
                        logical: now.logical,
                    },
                    interval: 3600,
                },
                value_offset: encoded.expiry_value_offset,
                started: false,
            })),
            report: WriteReport::Complete,
            live: None,
        }
    }

    /// The receipts of `connection` as text, each with its correlation's
    /// sequence.
    fn receipt_names(connection: &Connection) -> Vec<String> {
        receipts(connection)
            .iter()
            .map(|receipt| match receipt {
                Written::Complete { correlation, .. } => {
                    format!("Complete {}", correlation.unwrap().0.sequence.get())
                }
                Written::Failed { correlation, code } => {
                    format!("Failed {} {code}", correlation.unwrap().0.sequence.get())
                }
                Written::NotStarted { correlation } => {
                    format!("NotStarted {}", correlation.unwrap().0.sequence.get())
                }
                Written::Live(end) => unreachable!("no live message here: {end:?}"),
            })
            .collect()
    }

    /// What reaches the peer's socket until the end of the stream.
    fn raw_to_end(
        client: &mut rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
    ) -> Vec<u8> {
        let mut bytes = Vec::new();
        client.sock.read_to_end(&mut bytes).unwrap();
        bytes
    }

    /// The socket reads of the transport `task` runs.
    fn connection_reads(task: &Task) -> usize {
        task.core.probes.socket_reads.load(Ordering::Relaxed)
    }

    /// The answer to a key update the client asks for, queued in the TLS
    /// state of `task` and not attempted yet.
    fn queue_key_update_answer(
        task: &mut Task,
        client: &mut rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
        scratch: &mut ReactorScratch,
    ) {
        client.conn.refresh_traffic_keys().unwrap();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut client.sock).unwrap();
        }
        let (reads, end) = (connection_reads(task), Instant::now() + SET_UP);
        while !task.state.wants_write() {
            assert!(
                Instant::now() < end,
                "no answer queued after {} reads",
                connection_reads(task) - reads
            );
            std::thread::sleep(Duration::from_millis(2));
            // Readiness, as the reactor reports it.
            task.machine.read_owed = true;
            task.turn(scratch).unwrap();
            // A write queues it, as the next output turn's does (`next_write`).
            let _ = task.state.writer().write(&[]).unwrap();
        }
        assert!(task.machine.control_pending.is_none());
    }

    /// The time of an encrypted frame's write, read before sealing, is
    /// judged only after an attempt that leaves ciphertext outstanding. Overdue,
    /// the socket taking it whole, it completes and the transport goes on.
    /// At the deadline, a refused or interrupted first write ends the
    /// transport after that one write. A short one starts the time again: a
    /// write refused at that later deadline ends the transport, and no alert
    /// follows the record cut short. One nanosecond before the deadline, the
    /// refused frame waits and the next attempt writes it.
    #[test]
    fn an_encrypted_write_is_judged_after_its_attempt() {
        let pki = pki();
        for boxed in [false, true] {
            for case in ["writable", "blocked", "short", "interrupted", "early"] {
                let what = format!("boxed {boxed}, {case}");
                let (mut task, connection, mut client, mut scratch) = direct(&pki);
                let frame = if boxed {
                    timed(1)
                } else {
                    Write {
                        correlation: correlation(1),
                        ..pingresp()
                    }
                };
                let plaintext = frame.bytes.to_vec();
                let start = Instant::now();
                let deadline = start + TEST_WRITE_TIMEOUT;
                let (script, after) = match case {
                    "writable" => (None, deadline + NS),
                    "blocked" => (Some(super::ScriptedWrite::WouldBlock), deadline),
                    // Its writes are scripted below.
                    "short" => (None, deadline),
                    "interrupted" => (Some(super::ScriptedWrite::Interrupted), deadline),
                    _ => (Some(super::ScriptedWrite::WouldBlock), deadline - NS),
                };
                connection.script_writes(script.as_slice());
                // The budget's origin, then every later reading.
                connection.set_write_clock(&[start, after]);
                connection.try_send_outgoing(frame).unwrap();
                let before = connection.socket_writes();
                if case == "short" {
                    // The bytes taken start the time again, and the socket
                    // refuses the attempt that follows.
                    connection.script_writes(&[
                        super::ScriptedWrite::AtMost(5),
                        super::ScriptedWrite::WouldBlock,
                    ]);
                    let turn = task.turn(&mut scratch).unwrap();
                    assert_eq!(turn.deadline, Some(deadline + TEST_WRITE_TIMEOUT), "{what}");
                    connection.set_write_clock(&[deadline + TEST_WRITE_TIMEOUT]);
                    connection.script_writes(&[super::ScriptedWrite::WouldBlock]);
                    let code = task.turn(&mut scratch).expect_err(&what);
                    Box::new(task).finish(code);
                    assert_eq!(
                        receipt_names(&connection),
                        ["Failed 1 tls_write_timeout"],
                        "{what}"
                    );
                    assert_eq!(raw_to_end(&mut client).len(), 5, "{what}");
                    continue;
                }
                let turn = task.turn(&mut scratch);
                // Of a frame with message expiry, the header leaves first.
                let whole = if boxed { 2 } else { 1 };
                let writes = if case == "writable" { whole } else { 1 };
                assert_eq!(connection.socket_writes() - before, writes, "{what}");
                match case {
                    "writable" | "early" => {
                        assert!(turn.is_ok(), "{what}: {turn:?}");
                        if case == "early" {
                            assert!(task.machine.output.is_some(), "{what}");
                            assert!(receipt_names(&connection).is_empty(), "{what}");
                            task.turn(&mut scratch).unwrap();
                            assert_eq!(connection.socket_writes() - before, 1 + whole, "{what}");
                        }
                        assert!(task.machine.output.is_none(), "{what}");
                        let mut received = vec![0u8; plaintext.len()];
                        client.read_exact(&mut received).unwrap();
                        assert_eq!(received.len(), plaintext.len(), "{what}");
                        assert_eq!(receipt_names(&connection), ["Complete 1"], "{what}");
                        // The transport goes on: the next frame leaves.
                        connection.try_send_outgoing(pingresp()).unwrap();
                        task.turn(&mut scratch).unwrap();
                        let mut next = [0u8; 2];
                        client.read_exact(&mut next).unwrap();
                        assert_eq!(next, [0xd0, 0], "{what}");
                    }
                    _ => {
                        let code = turn.expect_err(&what);
                        assert_eq!(code, "tls_write_timeout", "{what}");
                        Box::new(task).finish(code);
                        assert_eq!(
                            receipt_names(&connection),
                            ["Failed 1 tls_write_timeout"],
                            "{what}"
                        );
                        assert_eq!(raw_to_end(&mut client).len(), 0, "{what}");
                    }
                }
            }
        }
    }

    /// A peer that ended its input, told by the poll, has the short time
    /// without a byte, as on a plain transport.
    #[test]
    fn an_input_that_ends_shortens_the_write() {
        let pki = pki();
        let (mut task, connection, _client, mut scratch) = direct(&pki);
        connection.try_send_outgoing(pingresp()).unwrap();
        let now = Instant::now();
        connection.set_write_clock(&[now]);
        connection.script_writes(&[super::ScriptedWrite::WouldBlock]);
        let turn = task.turn(&mut scratch).unwrap();
        assert_eq!(turn.deadline, Some(now + TEST_WRITE_TIMEOUT));
        task.input_closed();
        connection.script_writes(&[super::ScriptedWrite::WouldBlock]);
        let turn = task.turn(&mut scratch).unwrap();
        assert_eq!(turn.deadline, Some(now + SHORT_WRITE_TIMEOUT));
    }

    /// A client whose room is needed with a record cut short gets the end of
    /// the stream after it, no alert, and the bytes it took are those of the
    /// record.
    #[test]
    fn a_connection_ended_for_its_room_gets_no_alert_after_a_record_cut_short() {
        let pki = pki();
        let (mut task, connection, mut client, mut scratch) = direct(&pki);
        connection.set_write_clock(&[Instant::now()]);
        connection.try_send_outgoing(timed(1)).unwrap();
        connection.script_writes(&[
            super::ScriptedWrite::AtMost(5),
            super::ScriptedWrite::WouldBlock,
        ]);
        task.turn(&mut scratch).unwrap();
        let progress = connection.output_progress();
        assert_eq!(
            (progress.queued, progress.written, progress.taken),
            (1, 0, 5)
        );
        for (spared_at, ends) in [(5, false), (6, true)] {
            connection.end_for_room(progress.queued, spared_at);
            connection.script_writes(&[super::ScriptedWrite::WouldBlock]);
            assert_eq!(task.turn(&mut scratch).is_err(), ends);
        }
        let code = "write_room_needed";
        Box::new(task).finish(code);
        assert_eq!(connection.terminal_reason(), Some("write_room_needed"));
        assert_eq!(raw_to_end(&mut client).len(), 5);
    }

    /// A PUBLISH of `payload` bytes, each its position, correlated 1.
    fn long(payload: usize) -> (Write, Vec<u8>) {
        let body: Vec<u8> = (0..payload).map(|at| (at % 251) as u8).collect();
        let header = vec![0x30; 7];
        let whole = [header.as_slice(), &body].concat();
        let frame = Write {
            correlation: correlation(1),
            bytes: FrameBytes::from(header),
            payload: Some(SharedBytes::copy_from(&body, payload).unwrap()),
            expiry: None,
            report: WriteReport::Complete,
            live: None,
        };
        (frame, whole)
    }

    /// What a full record takes once sealed.
    const SEALED: usize = RECORD_BODY + RECORD_OVERHEAD;

    /// A long frame is sealed by records, each once the socket has taken
    /// the one before: whatever its length, no more than one is kept
    /// encrypted. The client reads the frame whole, and it is reported
    /// once. Lengths on each side of a record among them.
    #[test]
    fn a_long_frame_keeps_one_record_encrypted_at_most() {
        let pki = pki();
        for payload in [
            RECORD_BODY - 8,
            RECORD_BODY - 7,
            RECORD_BODY - 6,
            3 * RECORD_BODY + 5,
            1 << 20,
        ] {
            let (mut task, connection, mut client, mut scratch) = direct(&pki);
            let (frame, whole) = long(payload);
            connection.try_send_outgoing(frame).unwrap();
            let mut received = Vec::new();
            let end = Instant::now() + SET_UP;
            while received.len() < whole.len() {
                assert!(Instant::now() < end, "{payload}: {} bytes", received.len());
                // The socket takes a part of a record at each attempt.
                connection.script_writes(&[super::ScriptedWrite::AtMost(10_000); 3]);
                task.turn(&mut scratch).unwrap();
                if let Some(encoded) = &task.machine.output {
                    assert!(
                        encoded.ciphertext.capacity() <= SEALED,
                        "{payload}: {} bytes kept encrypted",
                        encoded.ciphertext.capacity()
                    );
                }
                let mut part = vec![0u8; 1 << 20];
                match client.read(&mut part) {
                    Ok(count) => received.extend_from_slice(&part[..count]),
                    Err(error) if retryable(&error) => {}
                    Err(error) => panic!("{payload}: {error}"),
                }
            }
            assert!(
                received == whole,
                "{payload}: the client read another frame"
            );
            task.turn(&mut scratch).unwrap();
            assert!(task.machine.output.is_none(), "{payload}");
            assert_eq!(receipt_names(&connection), ["Complete 1"], "{payload}");
        }
    }

    /// The first bytes of a PUBLISH have left when the lifetime of its message
    /// ends. The rest leaves, its later records with it and its value as it
    /// was, though nothing tells the time any more; and the PUBACK is received.
    #[test]
    fn a_publish_begun_within_its_lifetime_is_finished_after_it_and_acknowledged() {
        let pki = pki();
        for payload in [7, 2 * RECORD_BODY] {
            let (mut task, connection, mut client, mut scratch) = direct(&pki);
            let start = mqttiumd_store_api::SessionClockReading {
                domain: [7; 32],
                tick: 10_000_000_000,
                civil: 0,
            };
            let fake = Arc::new(crate::session_time::testing::FakeClock::new(start));
            task.clock = ticks_of(fake.clone());
            let encoded = crate::codec::encode_publish_expiring(
                mqttiumd_contract::ids::OutboundPacketId::new(7).unwrap(),
                &SharedBytes::copy_from(b"t", 1).unwrap(),
                &SharedBytes::copy_from(&vec![b'p'; payload], payload).unwrap(),
                false,
                false,
                Some(1),
            )
            .unwrap();
            let whole = encoded.bytes.clone();
            connection
                .try_send_outgoing(Write {
                    correlation: correlation(1),
                    bytes: FrameBytes::from(encoded.bytes),
                    payload: None,
                    expiry: Some(Box::new(WriteExpiry {
                        expiry: MessageExpiry {
                            observed: MessageTime {
                                logical: start.tick,
                            },
                            interval: 1,
                        },
                        value_offset: encoded.expiry_value_offset,
                        started: false,
                    })),
                    report: WriteReport::Complete,
                    live: None,
                })
                .unwrap();
            connection.script_writes(&[
                super::ScriptedWrite::AtMost(3),
                super::ScriptedWrite::WouldBlock,
            ]);
            task.turn(&mut scratch).unwrap();
            assert_eq!(connection.output_progress().taken, 3);
            fake.fail(crate::session_time::TimeError::ClockUnavailable);
            let mut received = Vec::new();
            let end = Instant::now() + SET_UP;
            while received.len() < whole.len() {
                assert!(Instant::now() < end, "{} bytes", received.len());
                task.turn(&mut scratch).unwrap();
                let mut part = vec![0u8; 1 << 16];
                match client.read(&mut part) {
                    Ok(count) => received.extend_from_slice(&part[..count]),
                    Err(error) if retryable(&error) => {}
                    Err(error) => panic!("{error}"),
                }
            }
            assert!(received == whole, "the client read another frame");
            assert_eq!(receipt_names(&connection), ["Complete 1"]);
            fake.set(mqttiumd_store_api::SessionClockReading {
                tick: start.tick + 2_000_000_000,
                ..start
            });
            client.write_all(&[0x40, 2, 0, 7]).unwrap();
            client.flush().unwrap();
            let mut incoming = VecDeque::new();
            while incoming.is_empty() {
                assert!(Instant::now() < end, "no PUBACK");
                task.machine.read_owed = true;
                task.turn(&mut scratch).unwrap();
                connection.drain_incoming(&mut incoming, 1);
            }
            assert!(
                matches!(&incoming[0], Incoming::Packet { first: 0x40, body, .. } if body[..] == [0, 7]),
                "{incoming:?}"
            );
        }
    }

    /// As on a plain connection: the last bytes the system takes are taken
    /// soon after the output stopped, and do not start the time of a write
    /// again at its limit.
    #[test]
    fn the_last_bytes_of_a_record_start_the_time_again_soon_not_at_the_limit() {
        use super::ScriptedWrite::{AtMost, WouldBlock};
        let pki = pki();
        let (mut task, connection, _client, mut scratch) = direct_writing(&pki, 10 * SOON);
        let mut at = |now: Instant, writes: &[super::ScriptedWrite]| {
            connection.script_writes(writes);
            connection.set_write_clock(&[now]);
            task.turn(&mut scratch).map(|turn| turn.deadline)
        };
        connection.try_send_outgoing(pingresp()).unwrap();
        let began = Instant::now();
        let soon = began + SOON;
        assert_eq!(at(began, &[WouldBlock]), Ok(Some(soon)));
        let again = Ok(Some(soon + SOON));
        assert_eq!(at(soon, &[AtMost(1), WouldBlock]), again);
        let limit = soon + 10 * SOON;
        assert_eq!(at(soon + SOON, &[WouldBlock]), Ok(Some(limit)));
        assert_eq!(at(limit, &[WouldBlock]), Err("tls_write_timeout"));
    }

    /// A key update the client asks for while a long frame leaves is
    /// answered before the next record, which is sealed under the new keys:
    /// the client reads the frame whole. An answer the socket does not take
    /// counts in the time of the frame's write.
    #[test]
    fn a_key_update_asked_for_in_the_middle_of_a_long_frame_is_answered_between_two_records() {
        let pki = pki();
        for refused in [false, true] {
            let (mut task, connection, mut client, mut scratch) = direct(&pki);
            let (frame, whole) = long(3 * RECORD_BODY);
            connection.try_send_outgoing(frame).unwrap();
            // The first record leaves but for its last byte.
            connection.script_writes(&[
                super::ScriptedWrite::AtMost(SEALED - 1),
                super::ScriptedWrite::WouldBlock,
            ]);
            task.turn(&mut scratch).unwrap();
            client.conn.refresh_traffic_keys().unwrap();
            while client.conn.wants_write() {
                client.conn.write_tls(&mut client.sock).unwrap();
            }
            // The request is read while the frame is in progress.
            for _ in 0..3 {
                std::thread::sleep(Duration::from_millis(2));
                task.machine.read_owed = true;
                connection.script_writes(&[super::ScriptedWrite::WouldBlock]);
                task.turn(&mut scratch).unwrap();
            }
            assert_eq!(task.machine.output.as_ref().unwrap().sealed, RECORD_BODY);
            if refused {
                // The record's last byte leaves; the answer does not.
                let now = Instant::now();
                connection.script_writes(&[
                    super::ScriptedWrite::AtMost(1),
                    super::ScriptedWrite::WouldBlock,
                ]);
                connection.set_write_clock(&[now]);
                let turn = task.turn(&mut scratch).unwrap();
                assert!(task.state.wants_write(), "no answer waits");
                assert_eq!(task.machine.output.as_ref().unwrap().sealed, RECORD_BODY);
                assert_eq!(turn.deadline, Some(now + TEST_WRITE_TIMEOUT));
                connection.script_writes(&[super::ScriptedWrite::WouldBlock]);
                connection.set_write_clock(&[now + TEST_WRITE_TIMEOUT]);
                assert_eq!(task.turn(&mut scratch), Err("tls_write_timeout"));
                continue;
            }
            let mut received = Vec::new();
            let end = Instant::now() + SET_UP;
            while received.len() < whole.len() {
                assert!(Instant::now() < end, "{} bytes", received.len());
                task.turn(&mut scratch).unwrap();
                let mut part = vec![0u8; 1 << 20];
                match client.read(&mut part) {
                    Ok(count) => received.extend_from_slice(&part[..count]),
                    Err(error) if retryable(&error) => {}
                    Err(error) => panic!("{error}"),
                }
            }
            assert!(received == whole, "the client read another frame");
            assert_eq!(receipt_names(&connection), ["Complete 1"]);
        }
    }

    /// A key update the client asks for while a frame with message expiry
    /// waits for the socket is answered before the frame, sealed under the new
    /// keys.
    #[test]
    fn a_key_update_asked_for_before_a_frame_with_a_lifetime_is_answered_first() {
        let pki = pki();
        let (mut task, connection, mut client, mut scratch) = direct(&pki);
        let frame = timed(1);
        let whole = frame.bytes.to_vec();
        connection.set_write_clock(&[Instant::now()]);
        connection.try_send_outgoing(frame).unwrap();
        connection.script_writes(&[super::ScriptedWrite::WouldBlock]);
        task.turn(&mut scratch).unwrap();
        assert_eq!(task.machine.output.as_ref().unwrap().sealed, 0);
        client.conn.refresh_traffic_keys().unwrap();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut client.sock).unwrap();
        }
        // The request is read while the frame waits, and its answer waits too.
        let end = Instant::now() + SET_UP;
        while !task.state.wants_write() {
            assert!(Instant::now() < end, "no answer queued");
            std::thread::sleep(Duration::from_millis(2));
            task.machine.read_owed = true;
            connection.script_writes(&[super::ScriptedWrite::WouldBlock]);
            task.turn(&mut scratch).unwrap();
            let _ = task.state.writer().write(&[]).unwrap();
        }
        connection.script_writes(&[super::ScriptedWrite::WouldBlock]);
        task.turn(&mut scratch).unwrap();
        assert!(task.state.wants_write());
        assert_eq!(task.machine.output.as_ref().unwrap().sealed, 0);
        task.turn(&mut scratch).unwrap();
        let mut received = vec![0; whole.len()];
        client.read_exact(&mut received).unwrap();
        assert_eq!(received.len(), whole.len());
        assert_eq!(receipt_names(&connection), ["Complete 1"]);
    }

    /// The answer to a key update has the limit of a write, from its first
    /// attempt and again from each byte taken, judged only after an attempt
    /// that leaves it outstanding.
    /// Refused at once, it keeps the transport's timer at that limit with
    /// no readiness to come. Drained by an attempt past its deadline, it
    /// completes: the transport goes on and its pending state is cleared,
    /// so a second answer has a time of its own. Still outstanding after an
    /// attempt at its deadline that took no byte (refused, interrupted), it
    /// ends the transport after that attempt. An answer whose last attempt of a
    /// burst was judged in time is not failed at the end of the burst.
    #[test]
    fn a_key_update_answer_has_the_limit_of_a_write_judged_after_its_attempts() {
        use super::ScriptedWrite::{AtMost, Interrupted, WouldBlock};
        let pki = pki();
        // Refused, then drained past its deadline.
        let (mut task, connection, mut client, mut scratch) = direct(&pki);
        queue_key_update_answer(&mut task, &mut client, &mut scratch);
        let start = Instant::now();
        let deadline = start + TEST_WRITE_TIMEOUT;
        connection.script_writes(&[WouldBlock]);
        // The origin and the attempt's judgment, then past the deadline.
        connection.set_write_clock(&[start, start, deadline + NS]);
        let turn = task.turn(&mut scratch).unwrap();
        assert_eq!(task.machine.control_pending, Some(start));
        assert!(!turn.settled && turn.deadline == Some(deadline), "{turn:?}");
        let before = connection.socket_writes();
        task.turn(&mut scratch).unwrap();
        assert_eq!(connection.socket_writes() - before, 1);
        assert!(!task.state.wants_write(), "the answer is still queued");
        // It is no byte of a frame.
        assert_eq!(connection.output_progress().taken, 0);
        assert_eq!(task.machine.control_pending, None);
        // The client reads the frames sealed under the transport's new keys.
        connection.try_send_outgoing(pingresp()).unwrap();
        task.turn(&mut scratch).unwrap();
        let mut frame = [0u8; 2];
        client.read_exact(&mut frame).unwrap();
        assert_eq!(frame, [0xd0, 0]);
        // A second answer, much later, has its own time.
        queue_key_update_answer(&mut task, &mut client, &mut scratch);
        let later = start + 10 * TEST_WRITE_TIMEOUT;
        connection.script_writes(&[WouldBlock]);
        connection.set_write_clock(&[later]);
        task.turn(&mut scratch).unwrap();
        assert_eq!(task.machine.control_pending, Some(later));
        // Still outstanding after an attempt at its deadline.
        for (kind, after, ends) in [
            (WouldBlock, deadline - NS, false),
            (WouldBlock, deadline, true),
            (AtMost(1), deadline, false),
            (Interrupted, deadline, true),
            (Interrupted, deadline + NS, true),
        ] {
            let what = format!("{kind:?} at {after:?} for {deadline:?}");
            let (mut task, connection, mut client, mut scratch) = direct(&pki);
            queue_key_update_answer(&mut task, &mut client, &mut scratch);
            connection.script_writes(&[WouldBlock, kind]);
            let short = matches!(kind, AtMost(_));
            if short {
                // The attempt that follows a byte taken is refused.
                connection.script_writes(&[WouldBlock, kind, WouldBlock]);
            }
            connection.set_write_clock(&[start, start, after]);
            task.turn(&mut scratch).unwrap();
            let before = connection.socket_writes();
            let turn = task.turn(&mut scratch);
            let attempts = 1 + usize::from(short);
            assert_eq!(connection.socket_writes() - before, attempts, "{what}");
            if ends {
                assert_eq!(turn.unwrap_err(), "tls_control_write_timeout", "{what}");
            } else {
                assert!(turn.is_ok(), "{what}: {turn:?}");
                let advanced = if short { after } else { start };
                assert_eq!(task.machine.control_pending, Some(advanced), "{what}");
            }
        }
        // A burst whose attempts were each judged in time: one refused, then
        // a short write and a refusal. Its end reads the clock past the
        // deadline; the answer waits for its next attempt, which drains it.
        let (mut task, connection, mut client, mut scratch) = direct(&pki);
        queue_key_update_answer(&mut task, &mut client, &mut scratch);
        connection.script_writes(&[WouldBlock]);
        connection.set_write_clock(&[start, start, start, start, deadline]);
        task.turn(&mut scratch).unwrap();
        connection.script_writes(&[AtMost(1), WouldBlock]);
        let before = connection.socket_writes();
        let turn = task.turn(&mut scratch);
        assert_eq!(connection.socket_writes() - before, 2);
        assert!(turn.is_ok(), "{turn:?}");
        assert!(task.state.wants_write());
        assert_eq!(task.machine.control_pending, Some(start));
        task.turn(&mut scratch).unwrap();
        assert!(!task.state.wants_write());
        assert_eq!(task.machine.control_pending, None);
    }

    /// A close while an encrypted frame waits overdue with part of its
    /// ciphertext gone: the transport attempts no further write, the frame
    /// fails with the close's reason, which stays the transport's, and no
    /// alert follows the incomplete ciphertext.
    #[test]
    fn a_close_makes_no_attempt_at_an_overdue_encrypted_write() {
        let pki = pki();
        let (mut task, connection, mut client, mut scratch) = direct(&pki);
        let start = Instant::now();
        connection.script_writes(&[
            super::ScriptedWrite::AtMost(5),
            super::ScriptedWrite::WouldBlock,
        ]);
        connection.set_write_clock(&[start]);
        connection.try_send_outgoing(timed(1)).unwrap();
        task.turn(&mut scratch).unwrap();
        assert_eq!(
            task.machine.output.as_ref().map(|encoded| encoded.offset),
            Some(5)
        );
        connection.set_write_clock(&[start + TEST_WRITE_TIMEOUT + NS]);
        connection.close();
        let before = connection.socket_writes();
        let code = task.turn(&mut scratch).unwrap_err();
        assert_eq!(
            (code, connection.socket_writes() - before),
            ("cancelled", 0)
        );
        Box::new(task).finish(code);
        assert_eq!(receipt_names(&connection), ["Failed 1 cancelled"]);
        assert_eq!(connection.terminal_reason(), Some("cancelled"));
        assert_eq!(raw_to_end(&mut client).len(), 5);
    }

    /// A TLS transport of `pool` on `server` with the test hooks `hooks`,
    /// its events written to `events`.
    #[cfg(feature = "test-hooks")]
    fn spawn_with_hooks(
        pool: &Reactors,
        pki: &Pki,
        server: TcpStream,
        hooks: crate::writer::Hooks,
        events: &Path,
    ) -> Connection {
        let security = Security::load(&TlsFiles {
            cert: pki.0.join("server.crt"),
            key: pki.0.join("server.key"),
            client_ca: pki.0.join("ca.crt"),
            identities: pki.0.join("identities.json"),
        })
        .unwrap();
        let (core, connection) = open_on(pool, server, Wake::new(), None, true).unwrap();
        let mut task = Task {
            core: Arc::clone(&core),
            state: ServerConnection::new(security.tls).unwrap(),
            framing: Plain,
            clock: shared_clock(),
            policy: Some(security.policy),
            min_version: ProtocolVersion::TLSv1_3,
            stalled: None,
            machine: Machine::new(),
            trace: (hooks, crate::events::Events::open(events).unwrap()),
        };
        task.state
            .set_buffer_limit(Some(crate::security::TLS_BUFFER_BYTES));
        pool.register(&core.link, Box::new(task));
        connection
    }

    /// What the peer reads to the end of the stream: `Ok` with the
    /// plaintext when a close_notify alert came and then the end of the TCP
    /// stream, in that order and nothing between them; `Err` when the stream
    /// ended without the alert, a record did not decrypt, a byte followed
    /// the alert, or the stream did not end. The records are given to the
    /// TLS state one at a time: given several at once, it would discard what
    /// follows the alert unseen.
    fn read_to_clean_end(
        client: &mut rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
    ) -> Result<Vec<u8>, String> {
        records_to_clean_end(&mut client.conn, &mut client.sock)
    }

    fn records_to_clean_end(
        tls: &mut rustls::ClientConnection,
        socket: &mut TcpStream,
    ) -> Result<Vec<u8>, String> {
        let mut plaintext = Vec::new();
        let first = tls.process_new_packets().map_err(|e| format!("{e:?}"))?;
        if first.peer_has_closed() {
            return Err("the alert was read before the record-wise reading".into());
        }
        let mut pending = vec![0u8; first.plaintext_bytes_to_read()];
        tls.reader().read_exact(&mut pending).unwrap();
        plaintext.extend_from_slice(&pending);
        let mut raw = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            while raw.len() >= 5 {
                let length = 5 + usize::from(u16::from_be_bytes([raw[3], raw[4]]));
                if raw.len() < length {
                    break;
                }
                let record: Vec<u8> = raw.drain(..length).collect();
                let mut slice = &record[..];
                while !slice.is_empty() {
                    tls.read_tls(&mut slice).map_err(|e| format!("{e:?}"))?;
                }
                let state = tls
                    .process_new_packets()
                    .map_err(|e| format!("{e:?} after {plaintext:02x?}"))?;
                let mut more = vec![0u8; state.plaintext_bytes_to_read()];
                tls.reader().read_exact(&mut more).unwrap();
                plaintext.extend_from_slice(&more);
                if state.peer_has_closed() {
                    if !raw.is_empty() {
                        return Err(format!("{raw:02x?} after the close_notify"));
                    }
                    return match socket.read(&mut chunk) {
                        Ok(0) => Ok(plaintext),
                        other => Err(format!("after the close_notify: {other:?}")),
                    };
                }
            }
            match socket.read(&mut chunk) {
                Ok(0) => {
                    return Err(format!(
                        "the end without close_notify after {plaintext:02x?} and {raw:02x?}"
                    ));
                }
                Ok(count) => raw.extend_from_slice(&chunk[..count]),
                Err(error) => return Err(format!("{error:?} after {plaintext:02x?}")),
            }
        }
    }

    /// Writes `bytes` as application data of `client`.
    fn send_plain(
        client: &mut rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
        bytes: &[u8],
    ) {
        client.write_all(bytes).unwrap();
        client.flush().unwrap();
    }

    /// Sends the close_notify alert of `client`.
    fn send_close_notify(client: &mut rustls::StreamOwned<rustls::ClientConnection, TcpStream>) {
        client.conn.send_close_notify();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut client.sock).unwrap();
        }
    }

    /// The length of a TLS 1.3 record of `plaintext` bytes, as the peer
    /// reads it: one alert is a record of two.
    const fn record(plaintext: usize) -> usize {
        plaintext + RECORD_OVERHEAD
    }

    /// A correlated frame of these tests.
    fn correlation(sequence: u64) -> Option<(EffectId, ConnectionKey)> {
        use mqttiumd_contract::ids::{EffectSeq, LogicalOwnerId, RunEpoch, SessionId};
        Some((
            EffectId {
                epoch: RunEpoch::new(1),
                owner: LogicalOwnerId::new(1),
                sequence: EffectSeq::new(sequence),
            },
            ConnectionKey {
                session: SessionId::new(1),
                generation: ConnectionGeneration::new(1),
            },
        ))
    }

    /// A server DISCONNECT of reason `reason`.
    fn disconnect(reason: u8, correlation: Option<(EffectId, ConnectionKey)>) -> Write {
        Write {
            correlation,
            bytes: FrameBytes::from_slice(&[0xe0, 2, reason, 0]),
            payload: None,
            expiry: None,
            report: WriteReport::Complete,
            live: None,
        }
    }

    /// The write receipts `connection` published.
    fn receipts(connection: &Connection) -> Vec<Written> {
        let mut written = Vec::new();
        let _ = connection.drain_written(&mut written, 64);
        written
    }

    /// The next item of the lane towards the core, as text: a packet by
    /// its first byte, any other item by its form.
    fn next_item(connection: &Connection) -> String {
        match connection.incoming.recv_timeout(Duration::from_secs(5)) {
            Ok(Incoming::Packet { first, .. }) => format!("Packet {first:#04x}"),
            Ok(other) => format!("{other:?}"),
            Err(error) => format!("nothing ({error:?})"),
        }
    }

    /// Holds the next socket read of `connection`: the receiver hears the
    /// read reached, the sender releases it.
    fn hold_next_read(
        connection: &Connection,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (reached, at_read) = std::sync::mpsc::sync_channel(1);
        let (release, held) = std::sync::mpsc::sync_channel(1);
        *connection.core.probes.read_hold.lock().unwrap() = Some((reached, held));
        (at_read, release)
    }

    /// RFC 8446 §6.1: a close the core decided (`cancelled`: a client or
    /// server DISCONNECT, Keep Alive, a take-over, a refused CONNECT, the
    /// shutdown) ends with a close_notify after the last frame and then the
    /// end of the stream.
    #[test]
    fn a_close_the_core_decides_sends_close_notify_after_the_last_frame_then_ends() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = established(&pool, &pki);
        connection.try_send_outgoing(pingresp()).unwrap();
        let mut frame = [0u8; 2];
        client.read_exact(&mut frame).unwrap();
        assert_eq!(frame, [0xd0, 0]);
        connection.close();
        let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
        assert_eq!(reason, Some("cancelled"));
        assert_eq!(read_to_clean_end(&mut client), Ok(Vec::new()));
    }

    /// The peer's DISCONNECT then the end of its write side without the
    /// alert, as libmosquitto sends them (`shutdown(SHUT_WR)`): the
    /// transport reports the packet, then the end, and stays open until the
    /// core closes it, which then ends its own direction with the alert.
    #[test]
    fn the_peers_end_after_its_disconnect_leaves_the_transport_open_until_the_close() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        send_plain(&mut client, &[0xe0, 0]);
        client.sock.shutdown(std::net::Shutdown::Write).unwrap();
        assert_eq!(next_item(&connection), "Packet 0xe0");
        assert_eq!(
            next_item(&connection),
            r#"InputEnded { code: "tls_eof" }"#,
            "the transport retired on the peer's end"
        );
        assert!(
            !connection.is_finished(),
            "{:?}",
            connection.terminal_reason()
        );
        connection.close();
        let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
        assert_eq!(reason, Some("cancelled"));
        assert_eq!(read_to_clean_end(&mut client), Ok(Vec::new()));
    }

    /// The peer's own close_notify, a packet left partial by the end of
    /// the stream or by the alert, and a header the transport refused whose
    /// stream the peer then ends: the transport reports the end and stays
    /// open; the core's close ends its direction with the alert.
    #[test]
    fn every_end_of_the_peers_input_is_answered_by_close_notify_at_the_close() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        for (bytes, alert, item) in [
            (&[][..], true, r#"InputEnded { code: "tls_close_notify" }"#),
            (
                &[0xc0][..],
                false,
                r#"InputEnded { code: "truncated_packet" }"#,
            ),
            (
                &[0xc0][..],
                true,
                r#"InputEnded { code: "truncated_packet" }"#,
            ),
            (
                &[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff][..],
                false,
                r#"Refused { code: "malformed_header" }"#,
            ),
        ] {
            let (connection, mut client) = quiet(&pool, &pki);
            if !bytes.is_empty() {
                send_plain(&mut client, bytes);
            }
            if alert {
                send_close_notify(&mut client);
            } else {
                client.sock.shutdown(std::net::Shutdown::Write).unwrap();
            }
            assert_eq!(next_item(&connection), item, "{bytes:02x?}, alert {alert}");
            // The transport meets the end after a refused header too.
            std::thread::sleep(Duration::from_millis(50));
            assert!(
                !connection.is_finished(),
                "{bytes:02x?}, alert {alert}: the transport retired on the peer's end ({:?})",
                connection.terminal_reason()
            );
            connection.close();
            let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
            assert_eq!(reason, Some("cancelled"), "{bytes:02x?}, alert {alert}");
            assert_eq!(
                read_to_clean_end(&mut client),
                Ok(Vec::new()),
                "{bytes:02x?}, alert {alert}"
            );
        }
    }

    /// A header the transport refuses, then the peer's end, both read
    /// before the core queues its DISCONNECT (the core is late): the
    /// DISCONNECT is written, its receipt is complete, and the close sends
    /// the alert after it.
    #[test]
    fn a_reply_queued_after_a_refused_header_and_the_end_precedes_close_notify() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        send_plain(&mut client, &[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff]);
        client.sock.shutdown(std::net::Shutdown::Write).unwrap();
        assert_eq!(
            next_item(&connection),
            r#"Refused { code: "malformed_header" }"#
        );
        // The transport meets the end while the core has yet to answer.
        std::thread::sleep(Duration::from_millis(100));
        connection
            .try_send_outgoing(disconnect(0x81, None))
            .expect("the transport refused the reply: it retired on the peer's end");
        within("the reply was never written", || {
            receipts(&connection)
                .iter()
                .any(|w| matches!(w, Written::Complete { bytes: 4, .. }))
        });
        connection.close();
        let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
        assert_eq!(reason, Some("cancelled"));
        assert_eq!(read_to_clean_end(&mut client), Ok(vec![0xe0, 2, 0x81, 0]));
    }

    /// A DISCONNECT queued while the turn that meets the peer's end reads
    /// it (a take-over's 0x8E racing the peer's end): it is written whole
    /// after the end, with its receipt, and the close sends the alert after
    /// it.
    #[test]
    fn a_reply_queued_as_the_turn_meets_the_peers_end_precedes_close_notify() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        let (at_read, release) = hold_next_read(&connection);
        client.sock.shutdown(std::net::Shutdown::Write).unwrap();
        at_read
            .recv_timeout(Duration::from_secs(5))
            .expect("set-up: the transport never read the end");
        connection
            .try_send_outgoing(disconnect(0x8e, correlation(7)))
            .unwrap();
        release.send(()).unwrap();
        assert_eq!(
            next_item(&connection),
            r#"InputEnded { code: "tls_eof" }"#,
            "the transport retired on the peer's end"
        );
        within("the reply has no receipt", || {
            connection.has_pending_written()
        });
        let written = receipts(&connection);
        assert!(
            matches!(
                written.as_slice(),
                [Written::Complete { correlation: c, bytes: 4 }] if *c == correlation(7)
            ),
            "{written:?}"
        );
        connection.close();
        let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
        assert_eq!(reason, Some("cancelled"));
        assert_eq!(read_to_clean_end(&mut client), Ok(vec![0xe0, 2, 0x8e, 0]));
    }

    /// The peer asks for a key update and ends its stream, and a reply is
    /// queued as the transport reads both: the answer to the key update,
    /// then the reply, then at the close the alert, all decryptable.
    #[test]
    fn a_key_update_and_the_peers_end_are_answered_before_the_reply_and_close_notify() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        let (at_read, release) = hold_next_read(&connection);
        client.conn.refresh_traffic_keys().unwrap();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut client.sock).unwrap();
        }
        client.sock.shutdown(std::net::Shutdown::Write).unwrap();
        at_read
            .recv_timeout(Duration::from_secs(5))
            .expect("set-up: the transport never read the key update");
        connection
            .try_send_outgoing(disconnect(0x8e, correlation(5)))
            .unwrap();
        release.send(()).unwrap();
        assert_eq!(
            next_item(&connection),
            r#"InputEnded { code: "tls_eof" }"#,
            "the transport retired on the peer's end"
        );
        within("the reply has no receipt", || {
            connection.has_pending_written()
        });
        connection.close();
        let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
        assert_eq!(reason, Some("cancelled"));
        assert_eq!(read_to_clean_end(&mut client), Ok(vec![0xe0, 2, 0x8e, 0]));
    }

    /// A peer that ends its stream and reads nothing, a reply owed to it:
    /// the transport keeps it no longer than the reply's write budget, and
    /// no alert follows what left of the reply; its receipt is a failure.
    #[test]
    fn a_peer_that_ends_and_reads_nothing_holds_the_transport_no_longer_than_a_write_budget() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        let filled = fill(&connection);
        let (at_read, release) = hold_next_read(&connection);
        client.sock.shutdown(std::net::Shutdown::Write).unwrap();
        at_read
            .recv_timeout(Duration::from_secs(5))
            .expect("set-up: the transport never read the end");
        connection
            .try_send_outgoing(disconnect(0x8e, correlation(8)))
            .unwrap();
        let started = Instant::now();
        release.send(()).unwrap();
        assert_eq!(
            next_item(&connection),
            r#"InputEnded { code: "tls_eof" }"#,
            "the transport retired on the peer's end"
        );
        let (reason, took, _) = ended(&pool, &connection, started, 0);
        assert_eq!(reason, Some("tls_write_timeout"));
        assert!(
            took < TEST_WRITE_TIMEOUT + Duration::from_millis(500),
            "ended after {took:?}"
        );
        let mut bytes = Vec::new();
        client.sock.read_to_end(&mut bytes).unwrap();
        assert!(
            bytes.len() - filled < record(4),
            "{} bytes after the filler",
            bytes.len() - filled
        );
        let written = receipts(&connection);
        assert!(
            matches!(
                written.as_slice(),
                [Written::Failed { correlation: c, .. }] if *c == correlation(8)
            ),
            "{written:?}"
        );
    }

    /// A peer that reads nothing does not hold the core's close: the alert
    /// is one attempt that never waits, and the transport ends at once.
    #[test]
    fn a_peer_that_reads_nothing_does_not_hold_the_close() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = established(&pool, &pki);
        let filled = fill(&connection);
        let started = Instant::now();
        connection.close();
        let (reason, took, _) = ended(&pool, &connection, started, 0);
        assert_eq!(reason, Some("cancelled"));
        assert!(took < TEST_WRITE_TIMEOUT, "closed after {took:?}");
        let mut bytes = Vec::new();
        client.sock.read_to_end(&mut bytes).unwrap();
        assert!(
            bytes.len() - filled <= record(2),
            "{} bytes after the filler",
            bytes.len() - filled
        );
    }

    /// A transport that met the peer's end rests: no read and no run
    /// without an event, frames written meanwhile included.
    #[test]
    fn a_transport_past_the_peers_end_rests_without_reading() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        client.sock.shutdown(std::net::Shutdown::Write).unwrap();
        assert_eq!(
            next_item(&connection),
            r#"InputEnded { code: "tls_eof" }"#,
            "the transport retired on the peer's end"
        );
        rested(&connection, "the transport never rested after the end");
        let reads = connection.socket_reads();
        let before = pool.timed_wakes_for_test();
        for _ in 0..3 {
            connection.try_send_outgoing(pingresp()).unwrap();
            let mut frame = [0u8; 2];
            client.read_exact(&mut frame).unwrap();
            assert_eq!(frame, [0xd0, 0]);
            rested(&connection, "the transport never rested after a write");
        }
        std::thread::sleep(Duration::from_millis(100));
        assert!(connection.core.link.rests(), "the transport kept running");
        assert_eq!(connection.socket_reads(), reads, "the transport read again");
        assert_eq!(pool.timed_wakes_for_test(), before, "timed wake-ups");
        connection.close();
        let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
        assert_eq!(reason, Some("cancelled"));
    }

    /// A peer that resets its connection after its end: the transport,
    /// which no longer reads, ends on the error at once, with no alert.
    #[test]
    fn a_reset_after_the_peers_end_ends_the_transport() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, client) = quiet(&pool, &pki);
        client.sock.shutdown(std::net::Shutdown::Write).unwrap();
        assert_eq!(
            next_item(&connection),
            r#"InputEnded { code: "tls_eof" }"#,
            "the transport retired on the peer's end"
        );
        rested(&connection, "the transport never rested after the end");
        socket2::SockRef::from(&client.sock)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);
        let started = Instant::now();
        let (reason, took, _) = ended(&pool, &connection, started, 0);
        assert_eq!(reason, Some("tls_read_io"));
        assert!(took < Duration::from_secs(1), "ended after {took:?}");
    }

    /// The peer's end and a reset of its socket arrive together, reported by
    /// one edge: the read meets the end, the error the reset left pending
    /// raises no further edge. The transport asks for it as it enters the
    /// end, and ends on it at once, with no alert.
    #[test]
    fn a_reset_reported_with_the_peers_end_ends_the_transport() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, client) = quiet(&pool, &pki);
        let (release, _other) = hold_reactor(&pool);
        client.sock.shutdown(std::net::Shutdown::Write).unwrap();
        assert!(
            read_closed_within(&connection, Duration::from_secs(5)),
            "set-up: the server socket never received the end"
        );
        socket2::SockRef::from(&client.sock)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);
        std::thread::sleep(Duration::from_millis(50));
        let started = Instant::now();
        release.send(()).unwrap();
        let (reason, took, _) = ended(&pool, &connection, started, 0);
        assert_eq!(reason, Some("tls_read_io"));
        assert!(took < Duration::from_secs(1), "ended after {took:?}");
    }

    /// A client says goodbye and leaves without reading what it was sent: the
    /// next write fails, and the goodbye is read all the same.
    #[test]
    fn what_a_client_sent_before_a_write_failed_is_read() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        let (release, _other) = hold_reactor(&pool);
        client.sock.set_nodelay(true).unwrap();
        client.write_all(&[0xe0, 0]).unwrap();
        client.flush().unwrap();
        socket2::SockRef::from(&client.sock)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);
        std::thread::sleep(Duration::from_millis(50));
        connection.try_send_outgoing(pingresp()).unwrap();
        let started = Instant::now();
        release.send(()).unwrap();
        let (reason, ..) = ended(&pool, &connection, started, 0);
        assert_eq!(reason, Some("tls_write_io"));
        let mut lane = std::collections::VecDeque::new();
        let _ = connection.drain_incoming(&mut lane, INPUT_SLOTS);
        assert!(
            matches!(lane.pop_front(), Some(Incoming::Packet { first: 0xe0, .. })),
            "the goodbye is lost"
        );
    }

    /// The core knows when a transport leaves its input unread, the lane
    /// towards it being full, and when it goes on.
    #[test]
    fn an_input_left_unread_is_told_to_the_core() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        let changes = || connection.output_progress().input_changes;
        assert_eq!(changes(), 0);
        let total = INPUT_SLOTS + 4;
        client.write_all(&[0xc0, 0].repeat(total)).unwrap();
        client.flush().unwrap();
        within("the transport never stopped reading", || changes() == 1);
        let taken = std::cell::RefCell::new(std::collections::VecDeque::new());
        within("the rest was never read", || {
            connection.drain_incoming(&mut taken.borrow_mut(), INPUT_SLOTS);
            taken.borrow().len() == total
        });
        within("the transport never went on", || changes() == 2);
    }

    /// The lane towards the core is full: the peer's end waits in the task
    /// behind it. The end lifts the wait of a blocked output in the core,
    /// so a core that consumed its last wake-up is woken by the end itself.
    #[test]
    fn the_peers_end_held_behind_a_full_lane_wakes_the_core() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, client) = quiet(&pool, &pki);
        let mut filler: Vec<Incoming> = (0..=INPUT_SLOTS)
            .map(|_| Incoming::Packet {
                first: 0xc0,
                body: FrameBytes::default(),
                observed: Ok(MessageTime { logical: 1 }),
            })
            .collect();
        let mut kept = None;
        connection
            .core
            .push_incoming_batch(&mut filler, &mut kept)
            .unwrap();
        assert!(kept.is_some(), "set-up: the lane towards the core has room");
        // The core consumed its last wake-up of this connection.
        connection.core.activity.store(false, Ordering::SeqCst);
        client.sock.shutdown(std::net::Shutdown::Write).unwrap();
        within("the transport never met the end", || {
            connection.input_ended()
        });
        rested(&connection, "the transport never rested after the end");
        assert!(
            connection.core.activity.load(Ordering::SeqCst),
            "the end held behind a full lane woke no one"
        );
        drop(client);
    }

    /// A header the transport refuses, in the lane towards the core, whose
    /// wake-up the core consumed; the peer's end comes later and adds no
    /// item. The end lifts the core's wait on a blocked output, so the end
    /// itself wakes the core.
    #[test]
    fn the_peers_end_after_a_queued_refusal_wakes_the_core() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        client
            .write_all(&[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff])
            .unwrap();
        client.flush().unwrap();
        assert_eq!(
            next_item(&connection),
            r#"Refused { code: "malformed_header" }"#
        );
        rested(&connection, "the transport never rested after the refusal");
        assert!(
            !connection.input_ended(),
            "set-up: the end came with the refusal"
        );
        // The core consumed its last wake-up of this connection.
        connection.core.activity.store(false, Ordering::SeqCst);
        client.sock.shutdown(std::net::Shutdown::Write).unwrap();
        within("the transport never met the end", || {
            connection.input_ended()
        });
        rested(&connection, "the transport never rested after the end");
        assert!(
            connection.core.activity.load(Ordering::SeqCst),
            "the end after a queued refusal woke no one"
        );
        drop(client);
    }

    /// A record the peer sealed wrong ends the transport on a TLS error:
    /// no close_notify follows it, and nothing else.
    #[test]
    fn a_tls_error_ends_the_transport_with_nothing_written_after_it() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = established(&pool, &pki);
        let mut forged = vec![0x17, 0x03, 0x03, 0x00, 0x20];
        forged.extend_from_slice(&[0u8; 32]);
        client.sock.write_all(&forged).unwrap();
        let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
        assert_eq!(reason, Some("tls_protocol_error"));
        let mut bytes = Vec::new();
        client.sock.read_to_end(&mut bytes).unwrap();
        assert!(bytes.is_empty(), "the peer read {bytes:02x?}");
    }

    /// A frame the socket does not take ends the transport at its write
    /// deadline: what left of its record is all the peer reads after the
    /// filler, with no close_notify after it.
    #[test]
    fn a_write_timeout_ends_the_transport_with_no_close_notify_after_it() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = established(&pool, &pki);
        let filled = fill(&connection);
        connection.try_send_outgoing(pingresp()).unwrap();
        let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
        assert_eq!(reason, Some("tls_write_timeout"));
        let mut bytes = Vec::new();
        client.sock.read_to_end(&mut bytes).unwrap();
        assert!(
            bytes.len() - filled < record(2),
            "{} bytes after the filler",
            bytes.len() - filled
        );
    }

    /// A packet read in the turn that then reads a record the peer sealed
    /// wrong, the input lane being closed: the transport ends on the TLS
    /// error, not on the lane, and writes nothing after it (RFC 8446 §6.2:
    /// no close_notify once a fatal error was met).
    #[test]
    fn a_tls_error_behind_a_packet_the_closed_input_lane_refuses_ends_on_the_tls_error() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        let mut bytes = sealed(&mut client, &[0xc0, 0]);
        assert_eq!(bytes.len(), record(2));
        bytes.extend_from_slice(&[0x17, 0x03, 0x03, 0x00, 0x20]);
        bytes.extend_from_slice(&[0u8; 32]);
        // The first read takes the PINGREQ record alone, without being
        // short: the same turn reads the forged record next.
        connection.script_reads(&[super::ScriptedRead::AtMost(record(2))]);
        connection.core.to_core.lock().unwrap().alive &= !super::ALIVE_IN_RX;
        let (release, _other) = hold_reactor(&pool);
        client.sock.write_all(&bytes).unwrap();
        release.send(()).unwrap();
        let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
        let mut after = Vec::new();
        client.sock.read_to_end(&mut after).unwrap();
        assert!(after.is_empty(), "the peer read {after:02x?} ({reason:?})");
        assert_eq!(reason, Some("tls_protocol_error"));
    }

    /// The answer to a key update that a full socket did not take, past
    /// its write budget when the core closes the transport: the close
    /// writes neither its remainder nor an alert.
    #[test]
    fn a_control_record_past_its_budget_is_not_flushed_at_the_close() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let (connection, mut client) = quiet(&pool, &pki);
        let filled = fill(&connection);
        client.conn.refresh_traffic_keys().unwrap();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut client.sock).unwrap();
        }
        // The transport reads the request and queues its answer, which the
        // full socket does not take.
        std::thread::sleep(Duration::from_millis(50));
        let (release, _other) = hold_reactor(&pool);
        std::thread::sleep(TEST_WRITE_TIMEOUT + Duration::from_millis(50));
        let mut filler = vec![0u8; filled];
        client.sock.read_exact(&mut filler).unwrap();
        connection.close();
        release.send(()).unwrap();
        let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
        assert_eq!(reason, Some("cancelled"), "set-up");
        let mut after = Vec::new();
        client.sock.read_to_end(&mut after).unwrap();
        assert!(after.is_empty(), "the peer read {after:02x?}");
    }

    /// A frame held at the `tls.frame.sealed` barrier, before its first byte,
    /// whose connection is closed there: nothing of it leaves, no alert
    /// follows, and its receipt is a failure.
    #[cfg(feature = "test-hooks")]
    #[test]
    fn a_frame_held_at_a_barrier_and_closed_there_is_followed_by_no_alert() {
        let pki = pki();
        let pool = Reactors::new(1).unwrap();
        let hooks = pki.0.join("hooks");
        std::fs::create_dir_all(&hooks).unwrap();
        let (server, socket) = socket_pair();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let events = pki.0.join("barrier-events.jsonl");
        let connection = spawn_with_hooks(
            &pool,
            &pki,
            server,
            crate::writer::Hooks {
                directory: Some(hooks.clone()),
                pause: vec!["tls.frame.sealed".into()],
            },
            &events,
        );
        let mut client = rustls::StreamOwned::new(client(&pki), socket);
        while client.conn.is_handshaking() {
            client.conn.complete_io(&mut client.sock).unwrap();
        }
        let now = shared_clock().now().unwrap();
        let encoded = crate::codec::encode_qos0_expiring(
            &SharedBytes::copy_from(b"t", 1).unwrap(),
            &SharedBytes::copy_from(b"payload", 7).unwrap(),
            false,
            Some(60),
        )
        .unwrap();
        std::fs::write(hooks.join("hold-next-tls-frame"), b"").unwrap();
        connection
            .try_send_outgoing(Write {
                correlation: correlation(9),
                bytes: FrameBytes::from(encoded.bytes),
                payload: None,
                expiry: Some(Box::new(WriteExpiry {
                    expiry: MessageExpiry {
                        observed: MessageTime {
                            logical: now.logical,
                        },
                        interval: 60,
                    },
                    value_offset: encoded.expiry_value_offset,
                    started: false,
                })),
                report: WriteReport::Complete,
                live: None,
            })
            .unwrap();
        within("set-up: the frame never reached its barrier", || {
            std::fs::read_to_string(&events).is_ok_and(|text| text.contains("barrier_hit"))
        });
        connection.close();
        let (reason, _, _) = ended(&pool, &connection, Instant::now(), 0);
        assert_eq!(reason, Some("cancelled"));
        let mut after = Vec::new();
        client.sock.read_to_end(&mut after).unwrap();
        assert!(after.is_empty(), "the peer read {after:02x?}");
        let written = receipts(&connection);
        assert!(
            written.iter().any(
                |w| matches!(w, Written::Failed { correlation: c, .. } if *c == correlation(9))
            ),
            "{written:?}"
        );
    }

    /// The reader of these tests sees a byte that follows close_notify in
    /// the same socket read, which a stream reader of the TLS state does
    /// not: given both at once, the state discards it and reports a clean
    /// end, and the end of the TCP stream follows.
    #[test]
    fn the_record_wise_reader_sees_a_byte_after_close_notify() {
        let pki = pki();
        let security = Security::load(&TlsFiles {
            cert: pki.0.join("server.crt"),
            key: pki.0.join("server.key"),
            client_ca: pki.0.join("ca.crt"),
            identities: pki.0.join("identities.json"),
        })
        .unwrap();
        // A client past its handshake with an in-memory server, and a
        // socket that carries the server's close_notify, one byte more,
        // then the end.
        let closed_then_byte = || {
            let mut server = ServerConnection::new(Arc::clone(&security.tls)).unwrap();
            let mut tls = client(&pki);
            while tls.is_handshaking() || server.is_handshaking() {
                let mut flight = Vec::new();
                while tls.wants_write() {
                    tls.write_tls(&mut flight).unwrap();
                }
                server.read_tls(&mut &flight[..]).unwrap();
                server.process_new_packets().unwrap();
                let mut answer = Vec::new();
                while server.wants_write() {
                    server.write_tls(&mut answer).unwrap();
                }
                tls.read_tls(&mut &answer[..]).unwrap();
                tls.process_new_packets().unwrap();
            }
            server.send_close_notify();
            let mut bytes = Vec::new();
            while server.wants_write() {
                server.write_tls(&mut bytes).unwrap();
            }
            bytes.push(0x17);
            let (mut near, far) = socket_pair();
            far.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            near.write_all(&bytes).unwrap();
            near.shutdown(std::net::Shutdown::Both).unwrap();
            // The bytes are in the peer's receive queue before it reads.
            std::thread::sleep(Duration::from_millis(20));
            rustls::StreamOwned::new(tls, far)
        };
        let mut stream = closed_then_byte();
        let mut chunk = [0u8; 64];
        assert_eq!(stream.read(&mut chunk).unwrap(), 0);
        assert_eq!(stream.sock.read(&mut chunk).unwrap(), 0);
        let mut records = closed_then_byte();
        let read = read_to_clean_end(&mut records);
        assert!(
            read.as_ref()
                .is_err_and(|e| e.contains("after the close_notify")),
            "{read:?}"
        );
    }
}
