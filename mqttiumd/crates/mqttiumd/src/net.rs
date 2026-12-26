//! Bounded socket tasks for the product adapter. No durable operation runs here.
//!
//! A connection is one non-blocking task driven by a reactor thread
//! (ADR 0044). The core keeps the same four bounded lanes it always had;
//! their handles tell the reactor when the core published a frame or took
//! a value from a lane the task had found full.

use std::collections::{HashMap, VecDeque};
use std::io::{self, IoSlice, Read, Write as _};
use std::net::{Shutdown, TcpStream};
use std::os::fd::{AsRawFd, RawFd};
#[cfg(test)]
use std::sync::Condvar;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::TrySendError;
#[cfg(test)]
use std::sync::mpsc::{Receiver, RecvTimeoutError, SendError, SyncSender, TryRecvError};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use mqttiumd_contract::ids::{ConnectionGeneration, ConnectionKey, EffectId, LogicalOwnerId};
use mqttiumd_contract::live::{LiveFrame, OutputMark};
use mqttiumd_contract::message_expiry::{ExpiryState, MessageExpiry, MessageTime};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::pubsub::LiveOrigin;

use crate::codec::{self, ErrorKind};
use crate::security::{Policy, Principal};
use crate::session_time::{BrokerClock, SystemClock, TimeError};
use crate::wake::Wake;

#[cfg(all(loom, test))]
mod activity_loom_tests;
mod arrival;
#[cfg(target_os = "linux")]
pub(crate) mod diag;
mod framing;
#[cfg(test)]
mod half_close_tests;
mod intake;
#[cfg(test)]
mod intake_tests;
mod live;
#[cfg(all(loom, test))]
mod live_loom_tests;
#[cfg(test)]
mod live_tests;
#[cfg(all(loom, test))]
mod loom_tests;
pub(crate) mod reactor;
mod room;
#[cfg(all(loom, test))]
mod room_loom_tests;
#[cfg(all(test, not(loom)))]
mod room_tests;
mod tls;
mod traffic;
#[cfg(test)]
mod turn_tests;
mod unread;
mod ws;

pub(crate) use arrival::{Listener as SecureListener, Places};
use framing::{Ending, Framing, Plain};
pub(crate) use intake::{Owes, ROOM_NEEDED, connect_own, counted};
pub(crate) use unread::JudgedAgain;

use crate::config::WebSocket;
use intake::Reads;
use reactor::{Driven, Link, Reactors, Turn};
pub(crate) use traffic::Traffic;
#[cfg(test)]
pub(crate) use ws::{REQUEST, client_frame};

pub const INPUT_SLOTS: usize = 32;
pub const OUTPUT_SLOTS: usize = 256;
pub const QOS0_OUTPUT_RESERVE: usize = 32;
const _: () = assert!(mqttiumd_core::owner::QOS0_WINDOW + QOS0_OUTPUT_RESERVE == OUTPUT_SLOTS);
/// A PUBLISH with the longest payload and the longest topic, and what stands
/// around them.
pub const MAX_PACKET_BYTES: usize = 1_048_576 + 65_536 + 1_024;
const _: () = assert!(crate::writer::MAX_PAYLOAD + crate::writer::MAX_TOPIC < MAX_PACKET_BYTES);
// The properties of a PUBLISH have no bound but that of their packet.
const _: () = assert!(MAX_PACKET_BYTES <= mqttiumd_contract::properties::MAX_PROPERTY_BYTES);
/// The longest write of one packet, with what its framing puts before it.
const MAX_WRITE_BYTES: usize = MAX_PACKET_BYTES + ws::HEADER_BYTES;
// A correlated frame publishes one receipt, its end: queued writes, one active
// write and eight more. This is a receipt bound; it grants no additional
// outgoing-frame admission capacity.
pub const WRITTEN_SLOTS: usize = OUTPUT_SLOTS + 1 + 8;
// Queued writes, one active write and eight terminal receipts. Wire
// progress is an independent bounded lane, not the core's receipt lane.
const WIRE_PROGRESS_SLOTS: usize = OUTPUT_SLOTS + 1 + 8;
#[cfg(test)]
const POLL: Duration = Duration::from_millis(20);
/// How long a transport keeps a receipt the lane of the core has no room for.
/// It writes nothing more meanwhile and goes on once the core takes some: a
/// core that a loaded machine keeps away for a while costs no client its
/// connection. One that takes none for so long is a fault, and ends it.
const RESULT_WAIT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 60 });
/// How long a packet in progress may wait without a byte arriving, unless
/// `mqttiumd_partial_packet_timeout` says otherwise: each byte that arrives
/// starts it again.
pub(crate) const PARTIAL_PACKET_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a write may wait without the peer taking a byte, unless
/// `mqttiumd_write_timeout` says otherwise: each byte taken starts it again.
pub(crate) const WRITE_TIMEOUT: Duration = Duration::from_secs(60);
/// The time without a byte once the core has decided to close the
/// connection, or the peer has ended its input, unless the general one is
/// shorter. A socket takes bytes in lumps: a client that never stops reading
/// at 1 Mbit/s may leave it a second without one. The unit tests wait for it
/// on real sockets: shorter there.
const SHORT_WRITE_TIMEOUT: Duration = Duration::from_millis(if cfg!(test) { 250 } else { 2_000 });
/// The wait before the output that the socket stopped is attempted once more
/// (`ConnCore::next_attempt`).
const SOON: Duration = Duration::from_secs(1);

/// The room that the packets that arrive share.
pub(crate) type InputRoom = room::Room<ConnCore>;
/// The most that is taken of it for one packet: the record that begins it, then
/// all its bytes and the records that bring them.
pub(crate) const PACKET_ROOM: usize = MAX_PACKET_BYTES + 2 * tls::RECORD_ROOM;

/// How long a transport waits for its peer, and the room it shares with the
/// others.
#[derive(Clone)]
pub(crate) struct TransportLimits {
    /// The time a packet in progress may wait without a byte arriving.
    pub partial_packet: Duration,
    /// The time a write may wait without a byte taken.
    pub write: Duration,
    /// Where the packets that arrive are counted; `None`: nowhere (tests).
    pub room: Option<Arc<InputRoom>>,
}

impl TransportLimits {
    pub(crate) const DEFAULT: Self = Self {
        partial_packet: PARTIAL_PACKET_TIMEOUT,
        write: WRITE_TIMEOUT,
        room: None,
    };

    /// Those of a test: the time of a write, and room for every packet.
    #[cfg(test)]
    fn writing(write: Duration) -> Self {
        Self {
            write,
            room: Some(Arc::new(InputRoom::new(usize::MAX, PACKET_ROOM))),
            ..Self::DEFAULT
        }
    }
}

/// How far the output of a connection has gone, and its input
/// (`Connection::output_progress`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct OutputProgress {
    /// The frames queued so far, counted in their order of admission.
    pub queued: u64,
    /// Those that finished on the wire, all of them before the others.
    pub written: u64,
    /// The bytes of frames that the peer took so far (`ConnCore::taken`).
    pub taken: u64,
    /// The bytes that the peer sent so far, as the transport read them.
    pub received: u64,
    /// How many times its input has stopped or gone on: odd while the
    /// transport leaves it unread, for want of room towards the core
    /// (`ConnCore::note_input`).
    pub input_changes: u32,
}

/// Bytes one reactor thread scratch read buffer holds per turn.
pub(crate) const READ_BUFFER: usize = 32_768;
/// Packets or frames one turn may move before other tasks are served.
pub(crate) const BURST: usize = 64;
/// Bytes one turn writes before it ends, and bytes it reads: 64 frames of
/// 64 KiB cost one turn 18 ms on the reference x86 host, which every other
/// task of the thread waited for. The turn reports progress and the reactor
/// runs the task again while its pass has time.
///
/// One limit for both directions: tasks take their turns one after the other.
/// If a turn read eight times what a turn writes, a client that reads as fast
/// as another sends would get one byte in eight.
pub(crate) const TURN_BYTES: usize = 256 * 1024;
/// Maximum bytes and frames opportunistically coalesced into one write/TLS record.
const COALESCE_BYTES: usize = 16_384;
const MAX_COALESCE_FRAMES: usize = 32;
/// Payloads above this threshold bypass coalescing and stream zero-copy via `writev` / TLS slices.
const SEGMENTED_PAYLOAD_THRESHOLD: usize = 1_024;

#[derive(Debug)]
pub enum Incoming {
    Authenticated {
        /// The instant the handshake began, from which the CONNECT is
        /// waited for too.
        since: Instant,
        elapsed: Duration,
    },
    Packet {
        first: u8,
        body: FrameBytes,
        /// Frozen when the complete frame leaves the socket reader, before
        /// bounded channel or pending-CONNECT residence can age it.
        observed: FrameObservation,
    },
    /// The peer sent a fixed header the broker refuses. The transport reads
    /// no further packet and drops what follows, but still writes: the
    /// runtime may name the cause before it closes the connection.
    Refused {
        code: &'static str,
    },
    /// The peer ended its input direction cleanly (`eof`, `truncated_packet`,
    /// `partial_packet_timeout`, `tls_eof`, `tls_close_notify`, `ws_close`),
    /// behind every packet read before. The transport reads no more but still writes:
    /// it ends when the runtime closes it, or on a failure of its socket.
    InputEnded {
        code: &'static str,
    },
    Closed {
        code: &'static str,
    },
}

pub type FrameObservation = Result<MessageTime, TimeError>;

/// The capacity a connection's queues keep when idle (incoming packets,
/// write receipts, outgoing frames): one element, what one exchange (a
/// PINGREQ, its PINGRESP and that write's receipt) puts in each. A queue
/// above it is shrunk once its connection is idle
/// (`Connection::queues_grown`); one at it is not, so that a ping
/// allocates nothing and arms no shrink.
pub const IDLE_QUEUE_CAPACITY: usize = 1;

/// Queues `item`, giving a queue that holds no backing array one of
/// `IDLE_QUEUE_CAPACITY` elements, not the four `push_back` would.
#[inline]
fn push_kept<T>(queue: &mut VecDeque<T>, item: T) {
    if queue.capacity() == 0 {
        queue.reserve_exact(IDLE_QUEUE_CAPACITY);
    }
    queue.push_back(item);
}

/// Inline byte buffer for small MQTT control frames, incoming bodies, and
/// PUBLISH headers (PUBACK = 4 B, PUBREC/PUBREL/PUBCOMP = 4 B, PINGRESP = 2 B,
/// CONNACK = 24 B, short PUBLISH headers <= 30 B). Choosing 30 keeps
/// `size_of::<FrameBytes>() == 32` (matching `Vec<u8>` + tag) while avoiding
/// heap allocations on control and short PUBLISH frames.
pub const INLINE_FRAME_CAP: usize = 30;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrameBytes {
    Inline {
        buf: [u8; INLINE_FRAME_CAP],
        len: u8,
    },
    Heap(Vec<u8>),
}

impl FrameBytes {
    /// Lengthens the content to `len` with zeros, in the room reserved by
    /// [`Self::try_with_capacity`] or [`Self::try_grow`]; a shorter or equal
    /// `len` changes nothing.
    #[inline]
    pub fn zero_to(&mut self, len: usize) {
        match self {
            Self::Inline { buf, len: cur } => {
                let cur_len = usize::from(*cur);
                if len > cur_len {
                    buf[cur_len..len].fill(0);
                    *cur = len as u8;
                }
            }
            Self::Heap(vec) => {
                if len > vec.len() {
                    vec.resize(len, 0);
                }
            }
        }
    }

    #[inline]
    #[must_use]
    pub const fn empty() -> Self {
        Self::Inline {
            buf: [0u8; INLINE_FRAME_CAP],
            len: 0,
        }
    }

    #[inline]
    #[must_use]
    pub fn from_slice(bytes: &[u8]) -> Self {
        if bytes.len() <= INLINE_FRAME_CAP {
            let mut buf = [0u8; INLINE_FRAME_CAP];
            buf[..bytes.len()].copy_from_slice(bytes);
            Self::Inline {
                buf,
                len: bytes.len() as u8,
            }
        } else {
            Self::Heap(bytes.to_vec())
        }
    }

    #[inline]
    pub fn try_with_capacity(cap: usize) -> Result<Self, std::collections::TryReserveError> {
        if cap <= INLINE_FRAME_CAP {
            Ok(Self::empty())
        } else {
            let mut vec = Vec::new();
            vec.try_reserve_exact(cap)?;
            Ok(Self::Heap(vec))
        }
    }

    /// The bytes of content it holds without another allocation.
    #[inline]
    fn room(&self) -> usize {
        match self {
            Self::Inline { .. } => INLINE_FRAME_CAP,
            Self::Heap(vec) => vec.capacity(),
        }
    }

    /// Reserves room for `cap` bytes of content in all, no more, unless
    /// there is as much already.
    #[inline]
    fn try_grow(&mut self, cap: usize) -> Result<(), std::collections::TryReserveError> {
        match self {
            Self::Inline { .. } if cap <= INLINE_FRAME_CAP => Ok(()),
            Self::Inline { buf, len } => {
                let mut vec = Vec::new();
                vec.try_reserve_exact(cap)?;
                vec.extend_from_slice(&buf[..usize::from(*len)]);
                *self = Self::Heap(vec);
                Ok(())
            }
            Self::Heap(vec) => vec.try_reserve_exact(cap.saturating_sub(vec.len())),
        }
    }

    #[inline]
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { buf, len } => &buf[..usize::from(*len)],
            Self::Heap(vec) => vec.as_slice(),
        }
    }

    #[inline]
    #[must_use]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        match self {
            Self::Inline { buf, len } => &mut buf[..usize::from(*len)],
            Self::Heap(vec) => vec.as_mut_slice(),
        }
    }

    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => usize::from(*len),
            Self::Heap(vec) => vec.len(),
        }
    }

    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn push(&mut self, byte: u8) {
        match self {
            Self::Inline { buf, len } if usize::from(*len) < INLINE_FRAME_CAP => {
                buf[usize::from(*len)] = byte;
                *len += 1;
            }
            Self::Inline { buf, len } => {
                let mut vec = Vec::with_capacity(usize::from(*len) + 16);
                vec.extend_from_slice(&buf[..usize::from(*len)]);
                vec.push(byte);
                *self = Self::Heap(vec);
            }
            Self::Heap(vec) => vec.push(byte),
        }
    }

    #[inline]
    pub fn extend_from_slice(&mut self, slice: &[u8]) {
        if slice.is_empty() {
            return;
        }
        match self {
            Self::Inline { buf, len } => {
                let cur = usize::from(*len);
                let new_len = cur + slice.len();
                if new_len <= INLINE_FRAME_CAP {
                    buf[cur..new_len].copy_from_slice(slice);
                    *len = new_len as u8;
                    return;
                }
            }
            Self::Heap(_) => {}
        }
        self.extend_from_slice_slow(slice);
    }

    /// The bytes do not fit the inline buffer: the frame moves to, or is
    /// already on, the heap.
    #[cold]
    #[inline(never)]
    fn extend_from_slice_slow(&mut self, slice: &[u8]) {
        match self {
            Self::Inline { buf, len } => {
                let cur = usize::from(*len);
                let mut vec = Vec::with_capacity((cur + slice.len()).max(64));
                vec.extend_from_slice(&buf[..cur]);
                vec.extend_from_slice(slice);
                *self = Self::Heap(vec);
            }
            Self::Heap(vec) => vec.extend_from_slice(slice),
        }
    }
}

impl Default for FrameBytes {
    #[inline]
    fn default() -> Self {
        Self::empty()
    }
}

impl From<Vec<u8>> for FrameBytes {
    #[inline]
    fn from(vec: Vec<u8>) -> Self {
        Self::Heap(vec)
    }
}

impl PartialEq<[u8]> for FrameBytes {
    #[inline]
    fn eq(&self, other: &[u8]) -> bool {
        self.as_slice() == other
    }
}

impl<const N: usize> PartialEq<[u8; N]> for FrameBytes {
    #[inline]
    fn eq(&self, other: &[u8; N]) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl std::ops::Deref for FrameBytes {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl std::ops::DerefMut for FrameBytes {
    #[inline]
    fn deref_mut(&mut self) -> &mut [u8] {
        self.as_mut_slice()
    }
}

pub use live::{FrameEnd, LiveEnd};
pub(crate) use live::{Left, LiveTotals};

/// Which completion signals the socket task emits after writing a frame.
/// Failure receipts (`Written::Failed`) are always emitted on transport error.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WriteReport {
    /// Emit neither `WireProgress` nor `Written::Complete` on success.
    None,
    /// As `Complete`, for a message whose content the core drops once it is
    /// written: the report wakes the core only if something waits for the room
    /// it gives back (`ReadyQueue::wanted`). It is read with the next signal
    /// otherwise.
    Room,
    /// Emit `Written::Complete` on success, but no separate `WireProgress`.
    Complete,
    /// Emit both `WireProgress` (when correlated) and `Written::Complete`.
    #[default]
    CompleteAndWireProgress,
}

#[derive(Debug)]
pub struct Write {
    pub correlation: Option<(EffectId, ConnectionKey)>,
    pub bytes: FrameBytes,
    pub payload: Option<SharedBytes>,
    pub expiry: Option<Box<WriteExpiry>>,
    pub report: WriteReport,
    /// A live QoS 0 message. Nothing says that it has left but how far its
    /// output has got, unless its `report` is asked for.
    pub live: Option<LiveFrame>,
}

/// What is kept of a frame whose bytes are in a write: whom its end is told
/// to, and how.
#[derive(Debug)]
pub(crate) struct Kept {
    correlation: Option<(EffectId, ConnectionKey)>,
    report: WriteReport,
    bytes: usize,
    /// Of a PUBLISH: the bytes of its payload.
    payload: Option<usize>,
    live: Option<LiveFrame>,
}

impl From<Write> for Kept {
    #[inline]
    fn from(frame: Write) -> Self {
        Self::behind(frame, 0)
    }
}

impl Kept {
    /// `frame`, which left alone; `None` if it holds no packet: nobody is told of
    /// its end, and it does not count.
    #[inline]
    fn alone<F: Framing>(frame: Write) -> Option<Self> {
        let before = F::before(&frame)?;
        Some(Self::behind(frame, before))
    }

    /// The packet that stands `before` bytes after the beginning of `frame`.
    #[inline]
    fn behind(frame: Write, before: usize) -> Self {
        Self {
            bytes: frame.total_len() - before,
            payload: frame.published(before),
            correlation: frame.correlation,
            report: frame.report,
            live: frame.live,
        }
    }

    /// Every byte of the frame left.
    #[inline]
    fn written(self, reports: &mut Vec<Report>, left: &mut Left, traffic: &mut Traffic) {
        let (correlation, bytes) = (self.correlation, self.bytes);
        traffic.sent(bytes, self.payload);
        if let Some(live) = self.live {
            let recorded = self.report != WriteReport::None;
            let origin = live.origin();
            left.ends(live, !recorded);
            if recorded {
                let end = FrameEnd::Written { bytes };
                reports.extend(Written::live(correlation, origin, end).map(Report::Written));
            }
            return;
        }
        if self.report == WriteReport::CompleteAndWireProgress
            && let Some((effect, connection)) = correlation
        {
            reports.push(Report::Progress(WireProgress { effect, connection }));
        }
        let written = Written::Complete { correlation, bytes };
        match self.report {
            WriteReport::None => {}
            WriteReport::Room => reports.push(Report::Room(written)),
            WriteReport::Complete | WriteReport::CompleteAndWireProgress => {
                reports.push(Report::Written(written));
            }
        }
    }

    /// The message expired before the first byte of the frame left.
    fn expired(self, left: &mut Left) -> Written {
        self.lost(left, FrameEnd::Expired, |correlation| Written::NotStarted {
            correlation,
        })
    }

    /// The write of the frame failed, or never began.
    fn failed(self, code: &'static str, left: &mut Left) -> Written {
        self.lost(left, FrameEnd::Failed { code }, |correlation| {
            Written::Failed { correlation, code }
        })
    }

    fn lost(
        self,
        left: &mut Left,
        end: FrameEnd,
        other: impl FnOnce(Option<(EffectId, ConnectionKey)>) -> Written,
    ) -> Written {
        let live = self.live.and_then(|live| {
            let origin = live.origin();
            left.ends(live, false);
            Written::live(self.correlation, origin, end)
        });
        live.unwrap_or_else(|| other(self.correlation))
    }
}

impl Write {
    #[inline]
    #[must_use]
    pub fn total_len(&self) -> usize {
        self.bytes.len() + self.payload.as_ref().map_or(0, SharedBytes::len)
    }

    /// Of a PUBLISH, the length of its payload, which is never in `bytes`. The
    /// packet stands `before` bytes after their beginning.
    #[inline]
    fn published(&self, before: usize) -> Option<usize> {
        let publish = self.bytes.get(before).is_some_and(|first| first >> 4 == 3);
        publish.then(|| self.payload.as_ref().map_or(0, SharedBytes::len))
    }

    #[inline]
    fn can_coalesce(&self, limit: usize) -> bool {
        self.expiry.is_none()
            && self.total_len() <= limit
            && self
                .payload
                .as_ref()
                .is_none_or(|p| p.len() <= SEGMENTED_PAYLOAD_THRESHOLD)
    }

    #[inline]
    fn append_to_vec(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.bytes);
        if let Some(payload) = &self.payload {
            out.extend_from_slice(payload.as_slice());
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct WriteExpiry {
    pub expiry: MessageExpiry,
    /// MQTT 5 has four bytes to update. Legacy writes still check the deadline.
    pub value_offset: Option<usize>,
    /// An existing exchange may finish after its original message lifetime.
    pub started: bool,
}

#[derive(Debug)]
pub enum Written {
    /// The message expired before the first byte of its frame left.
    NotStarted {
        correlation: Option<(EffectId, ConnectionKey)>,
    },
    Complete {
        correlation: Option<(EffectId, ConnectionKey)>,
        bytes: usize,
    },
    Failed {
        correlation: Option<(EffectId, ConnectionKey)>,
        code: &'static str,
    },
    /// The end of a live message. Boxed: a loss is rare.
    Live(Box<LiveEnd>),
}

impl Written {
    fn live(
        correlation: Option<(EffectId, ConnectionKey)>,
        origin: LiveOrigin,
        end: FrameEnd,
    ) -> Option<Self> {
        let (effect, connection) = correlation?;
        Some(Self::Live(Box::new(LiveEnd {
            effect,
            connection,
            origin,
            end,
        })))
    }

    #[inline]
    pub(crate) fn correlation(&self) -> Option<(EffectId, ConnectionKey)> {
        match self {
            Self::NotStarted { correlation }
            | Self::Complete { correlation, .. }
            | Self::Failed { correlation, .. } => *correlation,
            Self::Live(live) => Some((live.effect, live.connection)),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct WireProgress {
    pub effect: EffectId,
    pub connection: ConnectionKey,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrainStatus {
    Empty,
    More,
    Disconnected,
}

/// Reusable per-reactor-thread buffers shared across all registered connections
/// so idle connections hold zero heap memory for reads, coalescing, or batches.
pub(crate) struct ReactorScratch {
    pub(crate) read_buf: Box<[u8]>,
    pub(crate) incoming_batch: Vec<Incoming>,
    pub(crate) write_batch: Vec<Write>,
    pub(crate) coalesce_bytes: Vec<u8>,
    pub(crate) reports_batch: Vec<Report>,
    /// What this turn has done of the live messages (`ConnCore::say_left`).
    pub(crate) left: Left,
    /// What the thread has carried (`traffic`).
    pub(crate) traffic: Traffic,
    /// The record a TLS transport sealed, before its first write: at most
    /// one record (`tls::Next::Sealed`).
    pub(crate) ciphertext: Vec<u8>,
}

impl ReactorScratch {
    pub(crate) fn new() -> Self {
        Self {
            read_buf: vec![0u8; READ_BUFFER].into_boxed_slice(),
            incoming_batch: Vec::with_capacity(INPUT_SLOTS),
            write_batch: Vec::with_capacity(MAX_COALESCE_FRAMES),
            coalesce_bytes: Vec::with_capacity(COALESCE_BYTES),
            reports_batch: Vec::with_capacity(BURST),
            left: Left::default(),
            traffic: Traffic::default(),
            ciphertext: Vec::new(),
        }
    }
}

const ALIVE_IN_RX: u8 = 1 << 0;
const ALIVE_IN_TX: u8 = 1 << 1;
const ALIVE_WRITTEN_RX: u8 = 1 << 2;
const ALIVE_WRITTEN_TX: u8 = 1 << 3;
const ALIVE_PROG_RX: u8 = 1 << 4;
const ALIVE_PROG_TX: u8 = 1 << 5;
const ALIVE_ALL: u8 =
    ALIVE_IN_RX | ALIVE_IN_TX | ALIVE_WRITTEN_RX | ALIVE_WRITTEN_TX | ALIVE_PROG_RX | ALIVE_PROG_TX;

/// `model-trace`: a frame's identity in a record of the family
/// `transport-credit`, `<epoch>:<owner>:<sequence>@<session>:<generation>`.
#[cfg(feature = "model-trace")]
fn frame_id(correlation: Option<(EffectId, ConnectionKey)>) -> String {
    correlation.map_or_else(
        || "none".to_owned(),
        |(effect, key)| {
            format!(
                "{}:{}:{}@{}:{}",
                effect.epoch.get(),
                effect.owner.get(),
                effect.sequence.get(),
                key.session.get(),
                key.generation.get()
            )
        },
    )
}

/// `model-trace`: a receipt in a record, `[frame, kind]`.
#[cfg(feature = "model-trace")]
fn receipt_entry(written: &Written) -> serde_json::Value {
    let kind = match written {
        Written::NotStarted { .. } => "NotStarted",
        Written::Complete { .. } => "Complete",
        Written::Failed { .. } => "Failed",
        Written::Live(live) => live.end.name(),
    };
    serde_json::json!([frame_id(written.correlation()), kind])
}

/// `model-trace`: a receipt of `takeover`, `[frame, kind]` of a correlated
/// frame that is Complete or Failed: MTakeoverInFlight has no other.
#[cfg(feature = "model-trace")]
fn takeover_receipt(entry: &serde_json::Value) -> bool {
    entry[0] != "none" && (entry[1] == "Complete" || entry[1] == "Failed")
}

/// `model-trace`: whether an input of the task is a DISCONNECT.
#[cfg(feature = "model-trace")]
fn is_disconnect(item: &Incoming) -> bool {
    matches!(item, Incoming::Packet { first: 0xe0, .. })
}

/// `model-trace`: a frame's identity, if it has one.
#[cfg(feature = "model-trace")]
fn credit_frame_some(frame: &str) -> Option<&str> {
    (frame != "none").then_some(frame)
}

#[cfg(feature = "model-trace")]
fn credit_record(action: &'static str, obs: serde_json::Value) -> crate::model_trace::Record {
    crate::model_trace::Record::new(crate::model_trace::Actor::Thread, action, obs)
}

struct ToCoreState {
    incoming: VecDeque<Incoming>,
    written: VecDeque<Written>,
    #[allow(
        clippy::box_collection,
        reason = "keeps ToCoreState 24 B smaller for idle connections that never emit wire progress"
    )]
    wire_progress: Option<Box<VecDeque<WireProgress>>>,
    terminal: Option<Terminal>,
    alive: u8,
    /// Saturating count of drained incoming packets; while `< 3` (CONNECT
    /// handshake / idle phase) an empty queue frees its backing buffer
    /// immediately so idle connections retain zero queue heap.
    incoming_seen: u8,
    /// Saturating count of drained write receipts; while `< 3` an empty
    /// written queue frees its backing buffer immediately.
    written_seen: u8,
    /// Write receipts the task published (tests).
    #[cfg(test)]
    written_published: usize,
    /// `model-trace`: the holdings of this lock its recorded holders
    /// counted (a section `rl:<n>` of a record).
    #[cfg(feature = "model-trace")]
    sections: u64,
}

#[cfg(feature = "model-trace")]
impl ToCoreState {
    fn section(&mut self) -> String {
        self.sections += 1;
        format!("rl:{}", self.sections)
    }
}

#[cfg(test)]
#[derive(Default)]
struct HeldOutput {
    refused: Option<(u8, LogicalOwnerId)>,
}

struct OutgoingState {
    #[cfg(test)]
    held: Option<HeldOutput>,
    queue: VecDeque<Write>,
    /// Frames ever admitted, of every producer and every report mode: the
    /// sequence number of the last one (`enqueue`, the only writer).
    admitted: u64,
    tx_alive: bool,
    accepting_frames: bool,
    /// Saturating count of popped outgoing frames; while `< 3` (CONNACK
    /// handshake / idle phase) an empty queue frees its backing buffer.
    sent_seen: u8,
    /// SUBSCRIBE packets of this connection the coordinator has read and
    /// whose SUBACK it has not queued yet. A delivery shard queues nothing
    /// while it is not zero: the store may answer the shard's read of the
    /// session after the subscription committed, and the frames the single
    /// owner emits after that commit follow its SUBACK. The input lane of a
    /// connection bounds it far below its saturation.
    subacks_owed: u16,
    /// The coordinator found no room for a SUBACK. Until it is queued, no live
    /// message takes the room that comes back.
    suback_refused: bool,
    /// `model-trace`: the holdings of this lock its recorded holders
    /// counted (a section `ol:<n>` of a record).
    #[cfg(feature = "model-trace")]
    sections: u64,
}

#[cfg(feature = "model-trace")]
impl OutgoingState {
    fn section(&mut self) -> String {
        self.sections += 1;
        format!("ol:{}", self.sections)
    }
}

/// Who queues a frame on a connection, for the order of a SUBACK.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Producer {
    Coordinator,
    /// The coordinator's SUBACK: queuing it pays one SUBACK owed.
    CoordinatorSuback,
    /// A delivery shard, which waits for every SUBACK owed.
    Shard,
    /// A delivery shard, for a message that no SUBACK goes before
    /// (`OutgoingHandle::try_send_live`).
    ShardLive,
}

impl Producer {
    fn of_shard(self) -> bool {
        matches!(self, Self::Shard | Self::ShardLive)
    }
}

impl OutgoingState {
    fn enqueue(&mut self, frame: Write) {
        // MQTT-3.14.4-1: admit DISCONNECT and seal the FIFO under the same
        // lock for every producer. The socket task still drains the queue.
        #[cfg(feature = "mutants")]
        let seal = !crate::mutant::active(crate::mutant::Mutant::DisconnectBeforeConnack);
        #[cfg(not(feature = "mutants"))]
        let seal = true;
        if seal && frame.bytes.first() == Some(&0xe0) {
            self.accepting_frames = false;
        }
        self.admitted += 1;
        push_kept(&mut self.queue, frame);
    }
}

/// Direct I/O event delivered from an I/O reactor task straight to a resident
/// `DeliveryShard` worker, bypassing the Coordinator thread completely.
#[derive(Debug)]
pub enum ShardIoEvent {
    AckPacket {
        credit: ShardAckCredit,
        connection: ConnectionKey,
        first: u8,
        body: FrameBytes,
    },
    Written {
        _credit: ShardWrittenCredit,
        generation: ConnectionGeneration,
        written: Written,
    },
}

/// Slots are reserved before parsing a turn. Unused slots are returned together.
struct ShardAckBudget {
    available: AtomicUsize,
    waiting: AtomicBool,
    readers: Mutex<Vec<Weak<Link>>>,
}

impl ShardAckBudget {
    fn take(&self, limit: usize) -> usize {
        let old = self
            .available
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |free| {
                (free != 0).then(|| free.saturating_sub(limit))
            });
        old.map_or(0, |free| free.min(limit))
    }

    fn reserve(&self, limit: usize, link: &Arc<Link>) -> usize {
        let n = self.take(limit);
        if n != 0 {
            return n;
        }
        // Register under the same lock used on release, then recheck. Credit
        // may have become available before the producer registered its wake.
        let mut readers = self.readers.lock().expect("shard credit readers");
        self.waiting.store(true, Ordering::SeqCst);
        let n = self.take(limit);
        if n == 0 {
            let weak = Arc::downgrade(link);
            if !readers.iter().any(|old| old.ptr_eq(&weak)) {
                readers.retain(|old| old.strong_count() != 0);
                readers.push(weak);
            }
        } else if readers.is_empty() {
            self.waiting.store(false, Ordering::SeqCst);
        }
        n
    }

    fn release(&self, slots: usize) {
        if slots == 0 {
            return;
        }
        self.available.fetch_add(slots, Ordering::SeqCst);
        if self.waiting.load(Ordering::SeqCst) {
            let mut readers = self.readers.lock().expect("shard credit readers");
            self.waiting.store(false, Ordering::SeqCst);
            for reader in readers.drain(..).filter_map(|weak| weak.upgrade()) {
                reader.notify();
            }
        }
    }
}

struct RouteAcks {
    pending: AtomicUsize,
    budget: Arc<ShardAckBudget>,
}

pub(super) struct ShardAckBatch {
    acks: Arc<RouteAcks>,
    remaining: usize,
}

impl ShardAckBatch {
    fn take(&mut self) -> ShardAckCredit {
        self.remaining = self.remaining.checked_sub(1).expect("reserved shard ACK");
        self.acks.pending.fetch_add(1, Ordering::Release);
        ShardAckCredit(Arc::clone(&self.acks))
    }
}

impl Drop for ShardAckBatch {
    fn drop(&mut self) {
        self.acks.budget.release(self.remaining);
    }
}

/// Follows the packet through the mailbox and the worker's retry queue.
pub struct ShardAckCredit(Arc<RouteAcks>);

impl std::fmt::Debug for ShardAckCredit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ShardAckCredit")
    }
}
impl Drop for ShardAckCredit {
    fn drop(&mut self) {
        self.0.pending.fetch_sub(1, Ordering::Release);
        self.0.budget.release(1);
    }
}

#[derive(Debug)]
struct WriteSlot(Arc<AtomicUsize>);
impl Drop for WriteSlot {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Release);
    }
}

#[derive(Debug)]
pub struct ShardWrittenCredit {
    queued: Arc<AtomicUsize>,
    _slot: WriteSlot,
}
impl Drop for ShardWrittenCredit {
    fn drop(&mut self) {
        self.queued.fetch_sub(1, Ordering::Release);
    }
}

/// Shared bounded inbox fed directly by I/O reactor threads for one
/// `DeliveryShard` worker.
pub struct ShardInbox {
    pending: AtomicBool,
    queue: Mutex<VecDeque<ShardIoEvent>>,
    acks: Arc<ShardAckBudget>,
    write_slots: Arc<AtomicUsize>,
    wake: Wake,
}

impl ShardInbox {
    pub fn new(wake: Wake, ack_slots: usize, write_slots: usize) -> Arc<Self> {
        Arc::new(Self {
            pending: AtomicBool::new(false),
            queue: Mutex::new(VecDeque::new()),
            acks: Arc::new(ShardAckBudget {
                available: AtomicUsize::new(ack_slots),
                waiting: AtomicBool::new(false),
                readers: Mutex::new(Vec::new()),
            }),
            write_slots: Arc::new(AtomicUsize::new(write_slots)),
            wake,
        })
    }

    #[inline]
    pub fn has_pending(&self) -> bool {
        self.pending.load(Ordering::Acquire)
    }

    #[inline]
    #[cfg_attr(test, track_caller)]
    pub fn wake(&self) {
        self.wake.wake();
    }

    #[cfg_attr(test, track_caller)]
    fn push_batch(&self, items: &mut Vec<ShardIoEvent>) {
        if items.is_empty() {
            return;
        }
        let mut queue = self.queue.lock().expect("shard inbox");
        queue.extend(items.drain(..));
        self.pending.store(true, Ordering::Release);
        drop(queue);
        self.wake.wake();
    }

    /// Whether the end of a write waits in it.
    #[cfg(test)]
    pub fn holds_an_ended_write(&self) -> bool {
        let queue = self.queue.lock().expect("shard inbox");
        (queue.iter()).any(|event| matches!(event, ShardIoEvent::Written { .. }))
    }

    pub fn drain_into(&self, out: &mut VecDeque<ShardIoEvent>, limit: usize) -> usize {
        if !self.pending.load(Ordering::Acquire) {
            return 0;
        }
        let Ok(mut queue) = self.queue.lock() else {
            return 0;
        };
        let mut taken = 0usize;
        while taken < limit
            && let Some(ev) = queue.pop_front()
        {
            out.push_back(ev);
            taken += 1;
        }
        self.pending.store(!queue.is_empty(), Ordering::Release);
        taken
    }
}

/// Per-connection direct routing descriptor installed once after CONNACK is
/// queued, steering subscriber ACKs (`PUBACK`/`PUBREC`/`PUBCOMP`) and
/// shard-owned `Written` receipts straight to the owning `DeliveryShard`.
pub struct ShardIoRoute {
    pub owner_id: LogicalOwnerId,
    pub connection: ConnectionKey,
    pub inbox: Arc<ShardInbox>,
    acks: Arc<RouteAcks>,
    writes: Mutex<HashMap<EffectId, WriteSlot>>,
    written_pending: Arc<AtomicUsize>,
}

impl ShardIoRoute {
    pub(crate) fn new(
        owner_id: LogicalOwnerId,
        connection: ConnectionKey,
        inbox: Arc<ShardInbox>,
    ) -> Self {
        Self {
            owner_id,
            connection,
            acks: Arc::new(RouteAcks {
                pending: AtomicUsize::new(0),
                budget: Arc::clone(&inbox.acks),
            }),
            writes: Mutex::new(HashMap::new()),
            written_pending: Arc::new(AtomicUsize::new(0)),
            inbox,
        }
    }

    fn reserve_write(&self, effect: EffectId) -> bool {
        let slots = &self.inbox.write_slots;
        if slots
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .is_err()
        {
            return false;
        }
        let old = self
            .writes
            .lock()
            .expect("shard writes")
            .insert(effect, WriteSlot(Arc::clone(slots)));
        debug_assert!(old.is_none());
        true
    }

    fn written_event(&self, written: Written) -> Option<ShardIoEvent> {
        let id = written_effect(&written)?;
        let slot = self.writes.lock().expect("shard writes").remove(&id)?;
        Some(self.count_written(written, slot))
    }

    fn count_written(&self, written: Written, slot: WriteSlot) -> ShardIoEvent {
        self.written_pending.fetch_add(1, Ordering::Release);
        ShardIoEvent::Written {
            _credit: ShardWrittenCredit {
                queued: Arc::clone(&self.written_pending),
                _slot: slot,
            },
            generation: self.connection.generation,
            written,
        }
    }
}

/// Cloneable write-only handle allowing a resident `DeliveryShard` thread to
/// enqueue framed MQTT packets directly onto a subscriber's socket queue.
#[derive(Clone)]
pub struct OutgoingHandle {
    core: Arc<ConnCore>,
}

#[cfg(feature = "model-trace")]
impl OutgoingHandle {
    /// Whether this connection is recorded for the lifecycle family of
    /// `component`.
    pub(crate) fn traced(&self, component: &str) -> bool {
        self.core.traced(component)
    }

    /// `ConnCore::family_run`.
    pub(crate) fn family_run(&self) -> u64 {
        self.core.family_run()
    }

    /// `ConnCore::trace_family`.
    pub(crate) fn trace_family(
        &self,
        component: &'static str,
        thread: &'static str,
        record: impl FnOnce() -> crate::model_trace::Record,
    ) {
        self.core.trace_family(component, thread, record);
    }

    /// The task published its terminal facts and left its reactor, as a
    /// load of `Link::finished` by the caller.
    pub(crate) fn link_finished(&self) -> bool {
        self.core.link.is_finished()
    }

    /// `shard-detach`: the completion of this connection's detach, which
    /// the coordinator loads where it removes the peer
    /// (`ConnCore::trace_removed`).
    pub(crate) fn trace_detach_completion(&self, completed: Arc<AtomicBool>) {
        let _ = self.core.family_detach.set(completed);
    }

    /// `shard-detach`: the store whose durable state the shard reads at
    /// its detach of this connection.
    pub(crate) fn family_store(&self) -> Option<&std::path::Path> {
        self.core
            .family_store
            .get()
            .map(std::path::PathBuf::as_path)
    }

    /// `takeover`: whether `finish_close` removed this connection's peer
    /// (`ConnCore::trace_removed`) and its close was not recorded yet.
    pub(crate) fn removed(&self) -> bool {
        self.core.removed.load(Ordering::Relaxed)
    }

    /// `takeover`: the close of the removal is recorded.
    pub(crate) fn take_removed(&self) -> bool {
        self.core.removed.swap(false, Ordering::Relaxed)
    }

    /// `shard-detach`: the store of the run (`family_store`).
    #[cfg(test)]
    pub(crate) fn trace_store(&self, path: std::path::PathBuf) {
        let _ = self.core.family_store.set(path);
    }

    /// The planted defect `detach-before-finished` of `shard-detach`
    /// (`ConnCore::planted_finished_early`), with a hold of `retire` before
    /// it sets `finished`: the receiver says the reactor reached the hold,
    /// the sender releases it.
    #[cfg(test)]
    pub(crate) fn plant_finished_early(
        &self,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (reached, at_hold) = std::sync::mpsc::sync_channel(1);
        let (release, held) = std::sync::mpsc::sync_channel(1);
        *self.core.finish_hold.lock().unwrap() = Some((reached, held));
        self.core
            .planted_finished_early
            .store(true, Ordering::Relaxed);
        (at_hold, release)
    }

    /// The planted defect of `takeover`: this connection's `stop` records
    /// the reason first (`ConnCore::planted_record_first`).
    #[cfg(test)]
    pub(crate) fn plant_record_first(&self) {
        self.core
            .planted_record_first
            .store(true, Ordering::Relaxed);
    }

    /// Records this connection's steps for the lifecycle family of
    /// `component` (`detach`, `takeover`) in the run `run`, its task's
    /// thread named `thread` (`FAMILIES`).
    #[cfg(test)]
    pub(crate) fn record_family(&self, run: u64, component: &str, thread: &str) {
        let family = FAMILIES
            .iter()
            .position(|known| *known == (component, thread))
            .expect("a lifecycle family");
        self.core
            .family
            .store(u8::try_from(family).unwrap(), Ordering::Relaxed);
        self.core.family_run.store(run, Ordering::Relaxed);
    }
}

impl OutgoingHandle {
    /// Queues a frame of the shard, after every SUBACK the coordinator owes
    /// this connection: until then the frame is refused as `Full`, and the
    /// shard keeps it as it keeps any frame refused for want of room.
    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    #[inline]
    pub fn try_send_outgoing(&self, frame: Write) -> Result<(), TrySendError<Write>> {
        self.core.try_send(frame, Producer::Shard)
    }

    /// Queues a live message at QoS 0, whatever SUBACK is owed: it would be lost
    /// otherwise, though the client reads. It comes from a subscription that the
    /// client had before. While a SUBSCRIBE is with the store the core takes no
    /// message for its session, and the next one comes after the SUBACK. If the
    /// SUBSCRIBE takes several requests, the lane of the session is closed until
    /// the SUBACK (`Owner::owe_suback`). A SUBACK that found no room goes first.
    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    #[inline]
    pub fn try_send_live(&self, frame: Write) -> Result<(), TrySendError<Write>> {
        self.core.try_send(frame, Producer::ShardLive)
    }

    /// `Connection::output_progress`.
    pub(crate) fn output_progress(&self) -> OutputProgress {
        self.core.output_progress()
    }

    /// `Connection::try_output`.
    pub(crate) fn try_output(&self) {
        self.core.link.notify();
    }

    /// `Connection::end_for_room`.
    pub(crate) fn end_for_room(&self, queued: u64, taken: u64) {
        self.core.end_for_room(queued, taken);
    }

    /// Only the owning shard admits its correlated writes. I/O threads can
    /// return credit between this check and admission but cannot consume it.
    pub(crate) fn has_write_receipt_credit(&self) -> bool {
        self.core
            .shard_route
            .get()
            .is_some_and(|route| route.inbox.write_slots.load(Ordering::Acquire) != 0)
    }

    pub(crate) fn pending_shard_acks(&self) -> usize {
        self.core
            .shard_route
            .get()
            .map_or(0, |route| route.acks.pending.load(Ordering::Acquire))
    }

    pub(crate) fn pending_shard_written(&self) -> usize {
        self.core
            .shard_route
            .get()
            .map_or(0, |route| route.written_pending.load(Ordering::Acquire))
    }

    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.core.is_cancelled()
    }

    #[inline]
    pub fn is_closing(&self) -> bool {
        self.core.is_closing()
    }

    #[inline]
    pub fn mark_closing(&self) {
        self.core.mark_closing();
    }

    /// `Connection::mark_leaving` was said.
    #[inline]
    pub fn is_leaving(&self) -> bool {
        self.core.is_leaving()
    }
}

/// What `ConnCore::reading` says.
const NOT_READING: u8 = 0;
const READING: u8 = 1;
const HOLDING: u8 = 2;

/// Single shared allocation holding all cross-thread connection state: socket,
/// reactor link, control flags, optional TLS principal, and both directional
/// bounded queues (replacing 7 separate `Arc` allocations per connection).
pub(super) struct ConnCore {
    pub(super) stream: TcpStream,
    send_buffer: u32,
    write_timeout_ms: u32,
    pub(super) link: Arc<Link>,
    wake: Wake,
    ready: Option<(Arc<ReadyQueue>, u64)>,
    pub(super) heard: crate::sync::AtomicU64,
    /// Whether the transport may have taken bytes from the socket whose packets
    /// are not yet recorded in `heard`, or not yet in the lane: `READING` from
    /// before a turn that may read, then `HOLDING` as long as its end leaves such
    /// bytes in its hands (`note_input`, `Connection::may_have_heard_since`), and
    /// `NOT_READING`.
    pub(super) reading: crate::sync::AtomicU8,
    /// The watermark: every frame admitted up to this sequence number
    /// (`OutgoingState::admitted`) finished on the wire, written or expired
    /// before its first byte, and the receipt it asked for is in its
    /// owner's lane. Written by the task only (`advance_published_seq`).
    published_seq: AtomicU64,
    /// The bytes of frames that the socket took. Written by the task only.
    sent: AtomicU64,
    output: live::Output,
    /// The target of the core's closing flush (`arm_flush`), 0 for none:
    /// the watermark reaching it wakes the core.
    flush_target: AtomicU64,
    intake: intake::Intake,
    pub(super) cancelled: AtomicBool,
    closing: AtomicBool,
    /// Its client no longer reads, and the connection is to end.
    leaving: AtomicBool,
    outgoing_waiter: AtomicBool,
    /// The coordinator offered a frame to the full output queue: the next
    /// take that leaves a place signals it (`mark_active`), whether or not
    /// the frames taken report their write.
    coordinator_waiter: AtomicBool,
    activity: crate::sync::AtomicBool,
    /// A queue's backing array is above `IDLE_QUEUE_CAPACITY`: set by
    /// the producer that grew it, cleared by the shrink that releases it.
    grown: AtomicBool,
    in_pending: AtomicBool,
    /// The peer ended its input (`Incoming::InputEnded`, or its end after a
    /// refused header): the transport reads no more and only writes.
    input_ended: AtomicBool,
    /// The socket's input has an end, which the transport may not have read
    /// yet (`reactor::Driven::input_closed`): the connection is going to
    /// close. Only the transport's task writes it.
    input_closed: AtomicBool,
    /// The frames and the bytes of `end_for_room`: zero frames, nothing is
    /// asked.
    room_queued: AtomicU64,
    room_taken: AtomicU64,
    /// Those of `OutputProgress`. Only the transport's task writes them.
    received: AtomicU64,
    input_changes: AtomicU32,
    /// When the transport last went on reading, or left the line of those that
    /// wait for room (`epoch_mark`). Only its task writes it.
    read_again: AtomicU64,
    // Slots held by the coordinator until it consumes or returns the batch.
    incoming_borrowed: AtomicU8,
    written_pending: AtomicBool,
    progress_pending: AtomicBool,
    outgoing_pending: AtomicBool,
    shard_route_active: AtomicBool,
    /// Boxed: a connection without shards pays a pointer, not the route.
    shard_route: OnceLock<Box<ShardIoRoute>>,
    pub(super) principal: Option<Box<OnceLock<Principal>>>,
    /// Its task has last bytes of its own to send when the core closes it
    /// (`Connection::close`).
    says_end: bool,
    /// How far a TLS transport has come towards its handshake.
    stage: arrival::Stage,
    to_core: Mutex<ToCoreState>,
    outgoing: Mutex<OutgoingState>,
    #[cfg(test)]
    changed: Condvar,
    #[cfg(test)]
    pause_progress: AtomicBool,
    /// A test holds the task's reading of the socket (`hold_input_for_test`).
    #[cfg(test)]
    input_held: AtomicBool,
    #[cfg(test)]
    progress_waiting: AtomicBool,
    /// A test has a closing flush armed only once the task wrote every
    /// frame admitted before it (`Connection::write_before_arm`).
    #[cfg(test)]
    written_before_arm: AtomicBool,
    /// `recv` calls on the socket, counted for the tests of the read turn.
    #[cfg(test)]
    socket_reads: AtomicUsize,
    /// The buffer of the TLS state each time it has become smaller.
    #[cfg(test)]
    tls_buffers: Mutex<Vec<usize>>,
    /// Results the next TLS `recv` calls give instead of, or before, the
    /// socket's, for the tests of the read turn.
    #[cfg(test)]
    scripted_reads: Mutex<VecDeque<ScriptedRead>>,
    /// Errors the next peeks of the socket (`ConnCore::peek`) give instead
    /// of the socket's answer, for the tests of the read deferral.
    #[cfg(test)]
    scripted_peeks: Mutex<VecDeque<io::ErrorKind>>,
    /// What the system says from now on (`look`).
    #[cfg(test)]
    scripted_look: Mutex<Option<unread::Look>>,
    /// How many of the next socket writes fail with `Interrupted`, writing
    /// nothing, for the tests of the write turn.
    #[cfg(test)]
    interrupted_writes: AtomicUsize,
    /// Socket writes attempted, counted for the tests of the write turn.
    #[cfg(test)]
    socket_writes: AtomicUsize,
    /// Results the next socket writes give instead of the socket's, for
    /// the tests of the write turn.
    #[cfg(test)]
    scripted_writes: Mutex<VecDeque<ScriptedWrite>>,
    /// The readings of the writes' clock a test gives
    /// (`ConnCore::write_now`): each read takes the first, the last stays.
    #[cfg(test)]
    write_clock: Mutex<VecDeque<Instant>>,
    /// What a test does at each interrupted write, before the next
    /// attempt (a scripted clock advanced past an expiry).
    #[cfg(test)]
    on_interrupted_write: Mutex<Option<Box<dyn Fn() + Send>>>,
    /// What a test does once, in the next plain input turn that framed a
    /// packet, after its reads and before the packet is recorded heard.
    #[cfg(test)]
    before_heard: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// What a test does once, at the end of the next TLS input turn that
    /// may read, once the turn no longer counts as reading, or at the end
    /// of the handshake turn that completes the handshake.
    #[cfg(test)]
    after_read_turn: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// `model-trace`: the run this connection's steps are recorded for
    /// (`transport-credit`), 0 for none.
    #[cfg(feature = "model-trace")]
    pub(super) trace_run: AtomicU64,
    /// The planted defect of the `transport-credit` trace check (the
    /// model's FinishedFirst): `retire` sets `finished` before the task
    /// publishes its terminal facts.
    #[cfg(test)]
    pub(super) planted_finished_first: AtomicBool,
    /// `model-trace`: the run of a lifecycle family (`shard-detach`,
    /// `takeover`) this connection's steps are recorded for, 0 for none,
    /// and the component of that family and the name of its task's thread
    /// (`FAMILIES`).
    #[cfg(feature = "model-trace")]
    family_run: AtomicU64,
    #[cfg(feature = "model-trace")]
    family: AtomicU8,
    /// The planted defect of the `takeover` trace check (the model's
    /// RecordBeforeShutdown): `stop` records the reason before it cancels
    /// the task and shuts the socket.
    #[cfg(test)]
    pub(super) planted_record_first: AtomicBool,
    /// `model-trace`: the core recorded its stop of this connection; a
    /// later `stop` of the core changes nothing and is not recorded.
    #[cfg(feature = "model-trace")]
    core_stopped: AtomicBool,
    /// `model-trace`: the completion of this connection's shard detach
    /// (`shard-detach`), the store of the run, and whether `finish_close`
    /// removed its peer (`takeover`, until its close is recorded).
    #[cfg(feature = "model-trace")]
    family_detach: OnceLock<Arc<AtomicBool>>,
    #[cfg(feature = "model-trace")]
    family_store: OnceLock<std::path::PathBuf>,
    #[cfg(feature = "model-trace")]
    removed: AtomicBool,
    /// The planted defect `detach-before-finished` of the `shard-detach`
    /// trace check: once the connection is closing,
    /// `Connection::is_finished` answers true while its task runs.
    #[cfg(test)]
    pub(super) planted_finished_early: AtomicBool,
    /// A hold of `retire` before it sets `finished`: the reactor says it
    /// reached it, then waits for the release.
    #[cfg(test)]
    pub(super) finish_hold: Mutex<Option<FinishHold>>,
    /// A hold of a transport that ended, once it has said what has left and
    /// before its last reports.
    #[cfg(test)]
    pub(super) report_hold: Mutex<Option<FinishHold>>,
    /// A one-shot hold inside a socket read (`Ciphertext::read` / `read_some`):
    /// the reactor says it entered the read, then waits for the release.
    #[cfg(test)]
    pub(super) read_hold: Mutex<Option<FinishHold>>,
}

/// `ConnCore::finish_hold`: the reactor's signal that it reached the hold,
/// and the release it waits for.
#[cfg(test)]
pub(crate) type FinishHold = (
    std::sync::mpsc::SyncSender<()>,
    std::sync::mpsc::Receiver<()>,
);

/// `model-trace`: the lifecycle families a connection may be recorded
/// for, by `ConnCore::family`: the component and the name of the task's
/// thread (`takeover`: the connection taken over, `old`, and the one that
/// takes it over, `new`).
#[cfg(feature = "model-trace")]
const FAMILIES: [(&str, &str); 4] = [
    ("", ""),
    ("detach", "io"),
    ("takeover", "old"),
    ("takeover", "new"),
];

#[cfg(feature = "model-trace")]
impl ConnCore {
    /// Whether this connection is recorded for the lifecycle family of
    /// `component`.
    pub(crate) fn traced(&self, component: &str) -> bool {
        self.family_run.load(Ordering::Relaxed) != 0
            && FAMILIES[usize::from(self.family.load(Ordering::Relaxed))].0 == component
    }

    /// The name of this connection's role in `takeover` (`old`, `new`),
    /// which its task's thread carries.
    fn role(&self) -> &'static str {
        FAMILIES[usize::from(self.family.load(Ordering::Relaxed))].1
    }

    /// Records a step of the core (the test thread of a `takeover` run)
    /// on this connection, if it is recorded for `takeover`.
    fn trace_core(&self, record: impl FnOnce() -> crate::model_trace::Record) {
        if self.traced("takeover") {
            crate::model_trace::emit_in("takeover-core", record);
        }
    }

    /// The `n`-th holding of lock `lock` (`o`: the output, `r`: the lanes
    /// towards the core) as a `takeover` record names it, one lock name
    /// per role.
    fn takeover_section(&self, lock: char, sections: &mut u64) -> String {
        *sections += 1;
        let name = match (lock, self.role()) {
            ('o', "old") => "ol",
            ('o', _) => "on",
            ('r', "old") => "rl",
            _ => "rn",
        };
        format!("{name}:{sections}")
    }

    /// The `takeover` records of a frame list: its correlated frames.
    fn takeover_frames(
        frames: impl IntoIterator<Item = Option<(EffectId, ConnectionKey)>>,
    ) -> Vec<String> {
        frames
            .into_iter()
            .flatten()
            .map(|correlation| frame_id(Some(correlation)))
            .collect()
    }

    /// Records a step of this connection for the lifecycle family of
    /// `component`, if it is recorded for it, on `thread`.
    pub(crate) fn trace_family(
        &self,
        component: &'static str,
        thread: &'static str,
        record: impl FnOnce() -> crate::model_trace::Record,
    ) {
        if self.traced(component) {
            crate::model_trace::emit_product(
                self.family_run.load(Ordering::Relaxed),
                component,
                thread,
                record,
            );
        }
    }

    /// This connection as a record of `shard-detach` names it,
    /// `<session>:<generation>` of its route to its shard.
    fn family_conn(&self) -> String {
        self.shard_route.get().map_or_else(
            || "none".to_owned(),
            |route| {
                format!(
                    "{}:{}",
                    route.connection.session.get(),
                    route.connection.generation.get()
                )
            },
        )
    }

    /// The records of the events this task is about to publish into its
    /// shard's inbox (`shard-detach`), each the cause its shard receives:
    /// built before the push, emitted after it.
    fn trace_shard_events(&self, events: &[ShardIoEvent]) -> Vec<crate::model_trace::Record> {
        if !self.traced("detach") {
            return Vec::new();
        }
        let Some(route) = self.shard_route.get() else {
            return Vec::new();
        };
        let conn = self.family_conn();
        events
            .iter()
            .map(|event| match event {
                ShardIoEvent::AckPacket { body, .. } => {
                    let pid = body
                        .as_slice()
                        .get(..2)
                        .map_or(0, |id| u16::from_be_bytes([id[0], id[1]]));
                    credit_record(
                        "IoAck",
                        serde_json::json!({
                            "conn": conn,
                            "packet_id": pid,
                            "acks": route.acks.pending.load(Ordering::Acquire),
                        }),
                    )
                    .send(crate::model_trace::Cause::Named(format!("ack:{pid}")))
                }
                ShardIoEvent::Written { written, .. } => {
                    let frame = written_effect(written)
                        .map_or_else(|| "none".to_owned(), crate::model_trace::effect);
                    credit_record(
                        "IoWritten",
                        serde_json::json!({
                            "conn": conn,
                            "frame": frame,
                            "written": route.written_pending.load(Ordering::Acquire),
                        }),
                    )
                    .send(crate::model_trace::Cause::Named(format!("written:{frame}")))
                    .recv(crate::model_trace::Cause::Named(format!("queued:{frame}")))
                }
            })
            .collect()
    }

    /// `finish_close` removed this connection's peer (its only call of
    /// `Connection::terminal_observed_ns` follows the removal):
    /// `shard-detach` records the detach's completion loaded here,
    /// `takeover` the close the removal begins.
    fn trace_removed(&self) {
        if let Some(completed) = self.family_detach.get() {
            let detached = completed.load(Ordering::Acquire);
            self.trace_family("detach", "coord", || {
                let record = credit_record(
                    "PeerRemoved",
                    serde_json::json!({ "conn": self.family_conn(), "detached": detached }),
                );
                if detached {
                    record.recv(crate::model_trace::Cause::Named("detached".to_owned()))
                } else {
                    record
                }
            });
        }
        if self.traced("takeover") {
            self.removed.store(true, Ordering::Relaxed);
        }
    }

    /// A step `action` of this task on the frame of `correlation`
    /// (`takeover`): `Check`, `cancelled` read false before its write, or
    /// `Write`, its bytes written whole.
    fn trace_takeover_task(
        &self,
        action: &'static str,
        correlation: Option<(EffectId, ConnectionKey)>,
    ) {
        if correlation.is_some() {
            self.trace_family("takeover", self.role(), || {
                credit_record(
                    action,
                    serde_json::json!({ "conn": self.role(), "frame": frame_id(correlation) }),
                )
            });
        }
    }

    /// Hands over this connection's recorder of its lifecycle family on
    /// this thread (its role's name), not another connection's of the run.
    pub(super) fn hand_over_family(&self) {
        crate::model_trace::hand_over_thread(self.family_run.load(Ordering::Relaxed), self.role());
    }

    /// The run this connection is recorded for in a lifecycle family, 0
    /// for none.
    pub(crate) fn family_run(&self) -> u64 {
        self.family_run.load(Ordering::Relaxed)
    }

    /// `retire` set `finished` (`shard-detach`): the task's end, after
    /// the coordinator's `closing` this thread read before it ended.
    pub(super) fn trace_retired(&self, closing: bool) {
        self.trace_family("takeover", self.role(), || {
            credit_record("Flag", serde_json::json!({ "conn": self.role() })).send(
                crate::model_trace::Cause::Named(format!("finished:{}", self.role())),
            )
        });
        self.trace_family("detach", "io", || {
            let record = credit_record(
                "IoFinish",
                serde_json::json!({ "conn": self.family_conn(), "closing": closing }),
            )
            .send(crate::model_trace::Cause::Named("finished".to_owned()));
            if closing {
                record.recv(crate::model_trace::Cause::Named("closing".to_owned()))
            } else {
                record
            }
        });
    }

    /// Records a step of this connection, if it is recorded, on `thread`
    /// (`core` or `task`).
    fn trace(&self, thread: &'static str, record: impl FnOnce() -> crate::model_trace::Record) {
        crate::model_trace::emit_product(
            self.trace_run.load(Ordering::Relaxed),
            "credit",
            thread,
            record,
        );
    }
}

/// One scripted socket `recv` (`ConnCore::scripted_reads`).
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
pub(crate) enum ScriptedRead {
    /// Reads from the socket, at most this many bytes.
    AtMost(usize),
    /// Fails with `Interrupted`, reading nothing.
    Interrupted,
    /// Fails with `TimedOut`, reading nothing.
    TimedOut,
}

/// One scripted socket write (`ConnCore::scripted_writes`).
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
pub(crate) enum ScriptedWrite {
    /// Writes to the socket at most this many bytes of the first buffer.
    AtMost(usize),
    /// Fails with `WouldBlock`, writing nothing.
    WouldBlock,
    /// Fails with `Interrupted`, writing nothing.
    Interrupted,
}

/// One coordinator turn can inspect batches until it encounters backpressure.
/// The producer counts the inspected packets against its input capacity until
/// the coordinator returns the ordered suffix and releases consumed slots.
pub(super) struct IncomingBatch {
    core: Arc<ConnCore>,
    taken: usize,
}

impl IncomingBatch {
    pub(super) fn take(&mut self, out: &mut VecDeque<Incoming>, limit: usize) -> DrainStatus {
        debug_assert!(out.is_empty() && self.taken == 0);
        let status = self.core.drain_incoming(out, limit, true);
        self.taken = out.len();
        status
    }

    pub(super) fn finish(&mut self, remaining: &mut VecDeque<Incoming>) {
        let restored = remaining.len();
        if restored != 0 {
            let mut state = self.core.to_core.lock().expect("input queue lock");
            while let Some(packet) = remaining.pop_back() {
                state.incoming.push_front(packet);
            }
            self.core.in_pending.store(true, Ordering::Release);
            // Restored packets and their reservation change together under the
            // producer's queue lock. A fully consumed batch needs no lock here.
            self.core.incoming_borrowed.store(0, Ordering::SeqCst);
        } else if self.taken != 0 {
            self.core.incoming_borrowed.store(0, Ordering::SeqCst);
        }
        // Publishing the new room and testing the wake debt must be ordered
        // against the producer registering debt and rechecking room.
        if self.taken > restored {
            self.core.input_consumed();
        }
        self.taken = 0;
    }
}

impl Drop for IncomingBatch {
    fn drop(&mut self) {
        // An early error ends this coordinator turn and drops its local packets.
        if self.taken != 0 {
            self.core.incoming_borrowed.store(0, Ordering::SeqCst);
            self.core.input_consumed();
        }
    }
}

impl ConnCore {
    /// Whether a test made this socket write fail with `Interrupted`.
    #[cfg(test)]
    fn write_interrupted(&self) -> bool {
        let interrupted = self
            .interrupted_writes
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        if interrupted && let Some(hook) = self.on_interrupted_write.lock().unwrap().as_ref() {
            hook();
        }
        interrupted
    }

    /// What a test makes of this socket write of `head` first: counted,
    /// then interrupted (`interrupt_writes`) or scripted (`script_writes`);
    /// `None` leaves it to the socket.
    #[cfg(test)]
    fn test_write(&self, head: &[u8]) -> Option<io::Result<usize>> {
        self.socket_writes.fetch_add(1, Ordering::SeqCst);
        if self.write_interrupted() {
            return Some(Err(io::Error::from(io::ErrorKind::Interrupted)));
        }
        let scripted = self.scripted_writes.lock().unwrap().pop_front()?;
        Some(match scripted {
            ScriptedWrite::AtMost(most) => (&self.stream).write(&head[..most.min(head.len())]),
            ScriptedWrite::WouldBlock => Err(io::Error::from(io::ErrorKind::WouldBlock)),
            ScriptedWrite::Interrupted => Err(io::Error::from(io::ErrorKind::Interrupted)),
        })
    }

    /// The bytes of frames that the peer took so far: those the socket took.
    fn taken(&self) -> u64 {
        self.sent.load(Ordering::Relaxed)
    }

    /// `Connection::output_progress`.
    fn output_progress(&self) -> OutputProgress {
        let written = self.published_seq.load(Ordering::SeqCst);
        let queued = (self.outgoing.lock()).map_or(written, |state| state.admitted);
        OutputProgress {
            queued,
            written,
            taken: self.taken(),
            received: self.received.load(Ordering::Relaxed),
            input_changes: self.input_changes.load(Ordering::Relaxed),
        }
    }

    /// The socket gave `count` more bytes of the peer. They count as they
    /// come, on TLS too: a client that sends a long record slowly is not
    /// silent.
    #[inline]
    fn note_received(&self, count: usize) {
        let before = self.received.load(Ordering::Relaxed);
        (self.received).store(before.wrapping_add(count as u64), Ordering::Relaxed);
    }

    /// At the end of a turn: tells the core when the input stops or goes on.
    /// Returns whether the next turn reads the socket, as
    /// `StalledState::input_open` says, unless the next packet of `parser`
    /// waits for room. `holding`: the turn leaves bytes that it has taken and
    /// not framed. `reading` says so last: who finds it clear sees the packets
    /// of the turn in the lane, and the input stopped if some did not go there.
    fn note_input(&self, parser: &Parser, stalled: Option<&StalledState>, holding: bool) -> bool {
        let in_line = parser.reading.waits();
        let open = stalled.is_none_or(StalledState::input_open) && !in_line;
        let changes = self.input_changes.load(Ordering::Relaxed);
        let was_open = changes.is_multiple_of(2);
        let leaves_line = self.intake.in_line(in_line) && !in_line;
        if leaves_line || (open && !was_open) {
            self.read_again.store(epoch_mark(), Ordering::Relaxed);
        }
        if open != was_open {
            (self.input_changes).store(changes.wrapping_add(1), Ordering::Release);
        }
        let left = if holding { HOLDING } else { NOT_READING };
        if self.reading.load(Ordering::Relaxed) != left {
            self.reading.store(left, Ordering::Release);
        }
        open
    }

    /// Whether the input is stopped, for want of room.
    #[inline]
    fn input_unread(&self) -> bool {
        !(self.input_changes.load(Ordering::Acquire)).is_multiple_of(2)
    }

    /// Since when at least the peer has its time to take what is written to it.
    /// It has none while the transport leaves unread what it sends, since it may
    /// be blocked there; unless that waits for the peer.
    fn peer_reads_since(&self) -> Option<Instant> {
        let again = self.read_again.load(Ordering::Relaxed);
        if !self.input_unread() {
            return instant_of(again);
        }
        match self.intake.waits_for_peer() {
            Some(since) => instant_of(again.max(since)),
            None => Some(Instant::now()),
        }
    }

    /// `Connection::end_for_room`.
    fn end_for_room(&self, queued: u64, taken: u64) {
        self.room_taken.store(taken, Ordering::Relaxed);
        self.room_queued.store(queued, Ordering::Release);
        self.link.notify();
    }

    /// At the end of an output turn that has left some of a write, its last
    /// attempt being just made: ends the connection as `end_for_room` asks.
    fn give_room(&self) -> Result<(), &'static str> {
        let queued = self.room_queued.load(Ordering::Acquire);
        if self.published_seq.load(Ordering::Relaxed) < queued
            && self.taken() < self.room_taken.load(Ordering::Relaxed)
        {
            return Err("write_room_needed");
        }
        Ok(())
    }

    /// The instant from which an attempt that leaves bytes ends the
    /// connection, the peer having last taken one at `advanced`.
    fn write_limit(&self, advanced: Instant) -> Instant {
        let general = Duration::from_millis(u64::from(self.write_timeout_ms));
        let ends = self.is_closing() || self.input_closed.load(Ordering::Relaxed);
        if ends {
            return advanced + general.min(SHORT_WRITE_TIMEOUT);
        }
        let since = self.peer_reads_since();
        since.map_or(advanced, |since| since.max(advanced)) + general
    }

    /// When a write is attempted again if the socket does not say before that
    /// it takes more: its peer last took a byte at `advanced`, as far as is
    /// known, and its last attempt is of `tried`. The system can have room
    /// for a few bytes more without a word. One attempt soon after the output
    /// stops takes that room, so that a peer that reads nothing any longer
    /// does not have its time (`write_limit`) from the end of it.
    fn next_attempt(&self, advanced: Instant, tried: Instant) -> Instant {
        let limit = self.write_limit(advanced);
        let soon = advanced + SOON;
        if tried < soon { soon.min(limit) } else { limit }
    }

    /// The monotonic reading the time of a write is counted on
    /// (`write_limit`); a test may give its readings (`set_write_clock`).
    #[inline]
    fn write_now(&self) -> Instant {
        #[cfg(test)]
        {
            let mut readings = self.write_clock.lock().unwrap();
            let reading = if readings.len() > 1 {
                readings.pop_front()
            } else {
                readings.front().copied()
            };
            if let Some(reading) = reading {
                return reading;
            }
        }
        Instant::now()
    }

    /// One socket write of the bytes of frames, `head` then `tail`, counted
    /// (`taken`). An interruption by a signal is returned: the frame's
    /// attempt asks again at once, after its expiry and deadline checks
    /// (`Attempt::Interrupted`).
    #[inline]
    fn send_bytes(&self, head: &[u8], tail: &[u8]) -> io::Result<usize> {
        let count = self.write_socket(head, tail)?;
        self.count_sent(count);
        Ok(count)
    }

    /// `send_bytes` of bytes that others follow at once: the system may keep
    /// them for the same segment (`MSG_MORE`).
    fn send_first(&self, head: &[u8]) -> io::Result<usize> {
        #[cfg(test)]
        if let Some(result) = self.test_write(head) {
            return result.inspect(|count| self.count_sent(*count));
        }
        // Without `MSG_MORE` these few bytes would leave in a packet of their own.
        let count = socket2::SockRef::from(&self.stream)
            .send_with_flags(head, nix::libc::MSG_MORE | nix::libc::MSG_NOSIGNAL)?;
        self.count_sent(count);
        Ok(count)
    }

    #[inline]
    fn count_sent(&self, count: usize) {
        let sent = self.sent.load(Ordering::Relaxed);
        self.sent.store(sent + count as u64, Ordering::Relaxed);
    }

    /// One socket write of `head`, then `tail`.
    #[inline]
    fn write_socket(&self, head: &[u8], tail: &[u8]) -> io::Result<usize> {
        #[cfg(test)]
        if let Some(result) = self.test_write(head) {
            return result;
        }
        if tail.is_empty() {
            (&self.stream).write(head)
        } else {
            (&self.stream).write_vectored(&[IoSlice::new(head), IoSlice::new(tail)])
        }
    }

    fn new(
        stream: TcpStream,
        send_buffer: u32,
        limits: &TransportLimits,
        link: Arc<Link>,
        wake: Wake,
        ready: Option<(Arc<ReadyQueue>, u64)>,
        wire: Wire,
    ) -> Arc<Self> {
        let is_tls = wire == Wire::Tls;
        let initial_activity = ready.is_none();
        Arc::new(Self {
            stream,
            send_buffer,
            write_timeout_ms: u32::try_from(limits.write.as_millis()).unwrap_or(u32::MAX),
            link,
            wake,
            ready,
            heard: crate::sync::AtomicU64::new(0),
            reading: crate::sync::AtomicU8::new(NOT_READING),
            published_seq: AtomicU64::new(0),
            sent: AtomicU64::new(0),
            output: live::Output::new(),
            flush_target: AtomicU64::new(0),
            intake: intake::Intake::new(limits.room.clone()),
            cancelled: AtomicBool::new(false),
            closing: AtomicBool::new(false),
            leaving: AtomicBool::new(false),
            outgoing_waiter: AtomicBool::new(false),
            coordinator_waiter: AtomicBool::new(false),
            activity: crate::sync::AtomicBool::new(initial_activity),
            grown: AtomicBool::new(false),
            in_pending: AtomicBool::new(false),
            input_ended: AtomicBool::new(false),
            input_closed: AtomicBool::new(false),
            room_queued: AtomicU64::new(0),
            room_taken: AtomicU64::new(0),
            received: AtomicU64::new(0),
            input_changes: AtomicU32::new(0),
            read_again: AtomicU64::new(0),
            incoming_borrowed: AtomicU8::new(0),
            written_pending: AtomicBool::new(false),
            progress_pending: AtomicBool::new(false),
            outgoing_pending: AtomicBool::new(false),
            shard_route_active: AtomicBool::new(false),
            shard_route: OnceLock::new(),
            principal: is_tls.then(|| Box::new(OnceLock::new())),
            says_end: wire != Wire::Tcp,
            stage: arrival::Stage::new(is_tls),
            to_core: Mutex::new(ToCoreState {
                incoming: VecDeque::new(),
                written: VecDeque::new(),
                wire_progress: None,
                terminal: None,
                alive: ALIVE_ALL,
                incoming_seen: 0,
                written_seen: 0,
                #[cfg(test)]
                written_published: 0,
                #[cfg(feature = "model-trace")]
                sections: 0,
            }),
            outgoing: Mutex::new(OutgoingState {
                #[cfg(test)]
                held: None,
                queue: VecDeque::new(),
                admitted: 0,
                tx_alive: true,
                accepting_frames: true,
                sent_seen: 0,
                subacks_owed: 0,
                suback_refused: false,
                #[cfg(feature = "model-trace")]
                sections: 0,
            }),
            #[cfg(test)]
            changed: Condvar::new(),
            #[cfg(test)]
            pause_progress: AtomicBool::new(false),
            #[cfg(test)]
            input_held: AtomicBool::new(false),
            #[cfg(test)]
            progress_waiting: AtomicBool::new(false),
            #[cfg(test)]
            written_before_arm: AtomicBool::new(false),
            #[cfg(test)]
            socket_reads: AtomicUsize::new(0),
            #[cfg(test)]
            tls_buffers: Mutex::default(),
            #[cfg(test)]
            scripted_reads: Mutex::new(VecDeque::new()),
            #[cfg(test)]
            scripted_peeks: Mutex::new(VecDeque::new()),
            #[cfg(test)]
            scripted_look: Mutex::new(None),
            #[cfg(test)]
            interrupted_writes: AtomicUsize::new(0),
            #[cfg(test)]
            socket_writes: AtomicUsize::new(0),
            #[cfg(test)]
            scripted_writes: Mutex::new(VecDeque::new()),
            #[cfg(test)]
            write_clock: Mutex::new(VecDeque::new()),
            #[cfg(test)]
            on_interrupted_write: Mutex::new(None),
            #[cfg(test)]
            before_heard: Mutex::new(None),
            #[cfg(test)]
            after_read_turn: Mutex::new(None),
            #[cfg(feature = "model-trace")]
            trace_run: AtomicU64::new(0),
            #[cfg(test)]
            planted_finished_first: AtomicBool::new(false),
            #[cfg(feature = "model-trace")]
            family_run: AtomicU64::new(0),
            #[cfg(feature = "model-trace")]
            family: AtomicU8::new(0),
            #[cfg(test)]
            planted_record_first: AtomicBool::new(false),
            #[cfg(feature = "model-trace")]
            core_stopped: AtomicBool::new(false),
            #[cfg(feature = "model-trace")]
            family_detach: OnceLock::new(),
            #[cfg(feature = "model-trace")]
            family_store: OnceLock::new(),
            #[cfg(feature = "model-trace")]
            removed: AtomicBool::new(false),
            #[cfg(test)]
            planted_finished_early: AtomicBool::new(false),
            #[cfg(test)]
            finish_hold: Mutex::new(None),
            #[cfg(test)]
            report_hold: Mutex::new(None),
            #[cfg(test)]
            read_hold: Mutex::new(None),
        })
    }

    #[inline]
    pub(super) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn is_closing(&self) -> bool {
        self.closing.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn is_leaving(&self) -> bool {
        self.leaving.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn mark_leaving(&self) {
        self.leaving.store(true, Ordering::Release);
    }

    #[inline]
    pub(super) fn mark_closing(&self) {
        #[cfg(feature = "model-trace")]
        let first = !self.closing.load(Ordering::Relaxed);
        self.closing.store(true, Ordering::Release);
        #[cfg(feature = "model-trace")]
        if first {
            self.trace_family("detach", "coord", || {
                credit_record(
                    "MarkClosing",
                    serde_json::json!({ "conn": self.family_conn() }),
                )
                .send(crate::model_trace::Cause::Named("closing".to_owned()))
            });
        }
    }

    #[inline]
    #[cfg_attr(test, track_caller)]
    pub(super) fn mark_active(&self) {
        let push_ready = if raise_activity(&self.activity) {
            self.ready.as_ref()
        } else {
            None
        };
        if HOLDING_CORE_WAKES.get() {
            self.buffer_core_wake(push_ready);
            return;
        }
        if let Some((ready, id)) = push_ready {
            ready.push(*id);
        }
        self.wake.wake();
    }

    /// `mark_active` for reports that only give room back: the connection is
    /// listed as ready, and the core woken only if something waits for that
    /// room (`ReadyQueue::wanted`). A connection that is listed already takes
    /// no wake: whatever listed it woke the core, the core finds it before it
    /// waits, or this thread still holds it back (`CoreWakeBatch`), and asks
    /// when it publishes it. So what a connection reports aloud comes from the
    /// thread that may hold it back: a wake from another one would find no
    /// connection listed. The core's own `Connection::close` is the exception,
    /// and the end of the task follows it.
    #[cfg_attr(test, track_caller)]
    fn mark_room(&self) {
        let Some((ready, id)) = self.ready.as_ref() else {
            return self.mark_active();
        };
        if !raise_activity(&self.activity) {
            return;
        }
        if HOLDING_CORE_WAKES.get() {
            HAS_HELD_WAKES.set(true);
            CORE_WAKES.with(|cell| {
                let mut batch = cell.borrow_mut();
                batch.list(ready, *id);
                if !(batch.rooms.iter()).any(|(_, wake)| wake.same_as(&self.wake)) {
                    batch.rooms.push((Arc::clone(ready), self.wake.clone()));
                }
            });
            return;
        }
        ready.push(*id);
        if ready.wanted() {
            self.wake.wake();
        }
    }

    #[inline(never)]
    fn buffer_core_wake(&self, push_ready: Option<&(Arc<ReadyQueue>, u64)>) {
        HAS_HELD_WAKES.set(true);
        // The single owner signalling itself only raises a flag of its own
        // thread, which it reads after the pass: nothing to hold.
        let own = self.wake.signals_its_owner();
        CORE_WAKES.with(|cell| {
            let mut batch = cell.borrow_mut();
            if let Some((ready, id)) = push_ready {
                batch.list(ready, *id);
            }
            if !own && !batch.wakes.iter().any(|w| w.same_as(&self.wake)) {
                batch.wakes.push(self.wake.clone());
            }
        });
        if own {
            self.wake.wake();
        }
    }

    /// With `model-trace`, `record_traced`.
    #[cfg(not(feature = "model-trace"))]
    fn record(&self, code: &'static str) {
        if let Ok(mut state) = self.to_core.lock() {
            state.terminal.get_or_insert_with(|| Terminal {
                code,
                observed_ns: crate::events::monotonic_ns(),
            });
        }
        self.mark_active();
    }

    /// `record`, and `trace` under the lock of the lanes with whether this
    /// call installed the terminal reason and that lock's section counter.
    #[cfg(feature = "model-trace")]
    fn record_traced(&self, code: &'static str, trace: impl FnOnce(bool, &mut u64)) {
        if let Ok(mut state) = self.to_core.lock() {
            let inserted = state.terminal.is_none();
            state.terminal.get_or_insert_with(|| Terminal {
                code,
                observed_ns: crate::events::monotonic_ns(),
            });
            trace(inserted, &mut state.sections);
        }
        self.mark_active();
    }

    /// `takeover`: the core's `StopRecord` (when `core`) or the task's
    /// `End`, built under the lock of the lanes where the reason is
    /// installed.
    #[cfg(feature = "model-trace")]
    fn trace_reason(&self, core: bool, code: &'static str, inserted: bool, sections: &mut u64) {
        let role = self.role();
        if core {
            self.trace_core(|| {
                credit_record(
                    "StopRecord",
                    serde_json::json!({ "conn": role, "inserted": inserted }),
                )
                .sync(self.takeover_section('r', sections))
            });
        } else {
            self.trace_family("takeover", role, || {
                let record = credit_record(
                    "End",
                    serde_json::json!({ "conn": role, "code": code, "inserted": inserted }),
                )
                .sync(self.takeover_section('r', sections));
                // The task ended on its read of `cancelled`.
                if code == "cancelled" {
                    record.recv(crate::model_trace::Cause::Named(format!("cancel:{role}")))
                } else {
                    record
                }
            });
        }
    }

    /// The socket is shut before the reason is recorded: once a reader of
    /// the reason sees it, no byte can leave any more.
    pub(super) fn stop(&self, code: &'static str) {
        // The core's first stop of a connection recorded for `takeover`
        // (the task's own stop and the core's later ones are not).
        #[cfg(feature = "model-trace")]
        let traced = self.traced("takeover")
            && crate::model_trace::records("takeover-core")
            && !self.core_stopped.swap(true, Ordering::Relaxed);
        // The task's own stop, at its end: its `End`.
        #[cfg(feature = "model-trace")]
        let task = self.traced("takeover") && !crate::model_trace::records("takeover-core");
        #[cfg(test)]
        let planted = self.planted_record_first.load(Ordering::Relaxed);
        #[cfg(all(test, not(feature = "model-trace")))]
        if planted {
            self.record(code);
        }
        #[cfg(all(test, feature = "model-trace"))]
        if planted {
            self.record_traced(code, |inserted, sections| {
                if traced {
                    self.trace_reason(true, code, inserted, sections);
                }
            });
        }
        self.cancelled.store(true, Ordering::Release);
        #[cfg(feature = "model-trace")]
        if traced {
            self.trace_core(|| {
                credit_record("StopCancel", serde_json::json!({ "conn": self.role() })).send(
                    crate::model_trace::Cause::Named(format!("cancel:{}", self.role())),
                )
            });
        }
        #[cfg(feature = "model-trace")]
        let shut = self.stream.shutdown(Shutdown::Both).is_ok();
        #[cfg(not(feature = "model-trace"))]
        let _ = self.stream.shutdown(Shutdown::Both);
        #[cfg(feature = "model-trace")]
        if traced {
            self.trace_core(|| {
                credit_record(
                    "StopShut",
                    serde_json::json!({ "conn": self.role(), "shut": shut }),
                )
            });
        }
        #[cfg(not(feature = "model-trace"))]
        self.record(code);
        #[cfg(all(test, feature = "model-trace"))]
        let recorded_first = planted;
        #[cfg(all(not(test), feature = "model-trace"))]
        let recorded_first = false;
        #[cfg(feature = "model-trace")]
        self.record_traced(code, |inserted, sections| {
            if traced && !recorded_first {
                self.trace_reason(true, code, inserted, sections);
            } else if task {
                self.trace_reason(false, code, inserted, sections);
            }
        });
    }

    #[inline]
    pub(super) fn has_pending_incoming(&self) -> bool {
        self.in_pending.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn has_pending_written(&self) -> bool {
        self.written_pending.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn has_pending_wire_progress(&self) -> bool {
        self.progress_pending.load(Ordering::Acquire)
    }

    /// What the system says of the socket, if it does.
    fn look(&self) -> Option<unread::Look> {
        #[cfg(test)]
        if let Some(look) = *self.scripted_look.lock().unwrap() {
            return Some(look);
        }
        #[cfg(target_os = "linux")]
        return diag::look(&self.stream);
        #[cfg(not(target_os = "linux"))]
        None
    }

    /// One non-blocking peek of the socket: how many bytes it holds, at
    /// most one. Tests may script its failures (`scripted_peeks`).
    #[inline]
    fn peek(&self) -> io::Result<usize> {
        #[cfg(test)]
        if let Some(kind) = self.scripted_peeks.lock().unwrap().pop_front() {
            return Err(kind.into());
        }
        self.stream.peek(&mut [0u8; 1])
    }

    /// Records what the input turn heard, before it clears `reading`: a
    /// `packet`, or any byte once the broker is late, the input having been
    /// stopped or the turn having read all that it may. It took its bytes from
    /// its hands (`held`) or from the socket (`allowed`). The clock of a client
    /// that waited for the broker starts again from there. In the frames of
    /// WebSocket, only the bytes of packets count: the parser has `parsed` some.
    #[inline]
    fn record_read<F: Framing>(
        &self,
        packet: bool,
        parsed: bool,
        held: bool,
        allowed: &intake::Allowance,
    ) {
        let late = self.input_unread() || allowed.taken >= TURN_BYTES;
        let came = if F::WIRE == Wire::WebSocket {
            parsed
        } else {
            held || allowed.taken > 0
        };
        if packet || late && came {
            record_heard(self);
        }
    }

    #[inline]
    pub(super) fn incoming_free_slots(&self) -> usize {
        if !self.in_pending.load(Ordering::Acquire) {
            return INPUT_SLOTS - usize::from(self.incoming_borrowed.load(Ordering::Acquire));
        }
        self.to_core.lock().map_or(0, |s| self.incoming_room(&s))
    }

    #[inline]
    fn incoming_room(&self, state: &ToCoreState) -> usize {
        INPUT_SLOTS
            - state.incoming.len()
            - usize::from(self.incoming_borrowed.load(Ordering::SeqCst))
    }

    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    pub(super) fn try_send_outgoing(&self, frame: Write) -> Result<(), TrySendError<Write>> {
        self.try_send(frame, Producer::Coordinator)
    }

    /// Records a SUBSCRIBE read by the coordinator, whose SUBACK frames of
    /// a delivery shard will wait for.
    pub(super) fn owe_suback(&self) {
        if let Ok(mut state) = self.outgoing.lock() {
            state.subacks_owed = state.subacks_owed.saturating_add(1);
        }
    }

    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    fn try_send(&self, frame: Write, producer: Producer) -> Result<(), TrySendError<Write>> {
        #[cfg(test)]
        let frame = misplace_qos1_publish(lose_qos1_publish(frame));
        let mut state = match self.outgoing.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(TrySendError::Disconnected(frame)),
        };
        #[cfg(feature = "model-trace")]
        let traced = trace_queue_frame(producer, &frame.bytes);
        if !state.accepting_frames || (producer.of_shard() && self.closing.load(Ordering::Acquire))
        {
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| {
                let label = if state.accepting_frames {
                    "RefusedClosing"
                } else {
                    "Refused"
                };
                trace_queue_record(traced, label, state.queue.len())
            });
            return Err(TrySendError::Disconnected(frame));
        }
        if state.queue.len() >= OUTPUT_SLOTS
            || (producer == Producer::Shard && state.subacks_owed != 0)
            || (producer == Producer::ShardLive && state.suback_refused)
        {
            state.suback_refused |= producer == Producer::CoordinatorSuback;
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| {
                trace_queue_record(traced, "RefusedFull", state.queue.len())
            });
            if producer.of_shard() {
                self.outgoing_waiter.store(true, Ordering::Release);
            } else {
                self.coordinator_waiter.store(true, Ordering::Release);
            }
            #[cfg(test)]
            if let Some(held) = state.held.as_mut()
                && let Some((id, _)) = frame.correlation
                && let Some(&first) = frame.bytes.first()
            {
                held.refused = Some((first, id.owner));
            }
            return Err(TrySendError::Full(frame));
        }
        // Closing takes this same lock before collecting unfinished writes.
        // Only an admitted frame may own a reservation or a terminal receipt.
        if let Some((effect, _)) = frame.correlation
            && let Some(route) = self.shard_route.get()
            && effect.owner == route.owner_id
            && !route.reserve_write(effect)
        {
            if producer.of_shard() {
                self.outgoing_waiter.store(true, Ordering::Release);
            }
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| {
                trace_queue_record(traced, "RefusedFull", state.queue.len())
            });
            return Err(TrySendError::Full(frame));
        }
        #[cfg(feature = "model-trace")]
        let credit_frame = frame_id(frame.correlation);
        #[cfg(feature = "model-trace")]
        let credit_bytes = frame.total_len();
        #[cfg(feature = "model-trace")]
        let family_frame = frame
            .correlation
            .map(|(effect, _)| crate::model_trace::effect(effect));
        state.enqueue(frame);
        self.note_capacity(state.queue.capacity());
        // The planted defect of the trace check of `MDisconnectQueue`
        // (`mut-no-seal`): admission stays open after a DISCONNECT.
        #[cfg(test)]
        if NO_SEAL.with(std::cell::Cell::get) {
            state.accepting_frames = true;
        }
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit(|| trace_queue_record(traced, "Admit", state.queue.len()));
        #[cfg(feature = "model-trace")]
        if !producer.of_shard()
            && let Some(frame) = credit_frame_some(&credit_frame)
        {
            self.trace_core(|| {
                let queued = state.queue.len();
                let section = self.takeover_section('o', &mut state.sections);
                credit_record(
                    "Submit",
                    serde_json::json!({ "conn": self.role(), "frame": frame, "queued": queued }),
                )
                .sync(section)
            });
        }
        #[cfg(feature = "model-trace")]
        if producer.of_shard() {
            self.trace_family("detach", "shard1", || {
                let frame = family_frame.unwrap_or_else(|| "none".to_owned());
                credit_record(
                    "Write",
                    serde_json::json!({ "conn": self.family_conn(), "frame": frame }),
                )
                .send(crate::model_trace::Cause::Named(format!("queued:{frame}")))
            });
        }
        #[cfg(feature = "model-trace")]
        self.trace("core", || {
            let queued = state.queue.len();
            credit_record(
                "Submit",
                serde_json::json!({
                    "frame": credit_frame,
                    "queued": queued,
                    "bytes": credit_bytes,
                }),
            )
            .sync(state.section())
        });
        self.outgoing_pending.store(true, Ordering::Release);
        let mut wake_shard = false;
        if producer == Producer::CoordinatorSuback {
            // Queued under the lock a shard takes before it reads the
            // count: a frame of the shard that sees it paid follows it.
            state.suback_refused = false;
            state.subacks_owed = state.subacks_owed.saturating_sub(1);
            if state.subacks_owed == 0
                && state.queue.len() < OUTPUT_SLOTS
                && self.outgoing_waiter.load(Ordering::Acquire)
                && self.outgoing_waiter.swap(false, Ordering::AcqRel)
            {
                wake_shard = true;
            }
        }
        drop(state);
        if wake_shard && let Some(route) = self.shard_route.get() {
            route.inbox.wake();
        }
        #[cfg(test)]
        self.changed.notify_all();
        self.link.notify();
        Ok(())
    }

    #[cfg(test)]
    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    fn send_outgoing(&self, frame: Write) -> Result<(), SendError<Write>> {
        let mut state = match self.outgoing.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(SendError(frame)),
        };
        while state.accepting_frames && state.queue.len() >= OUTPUT_SLOTS {
            state = match self.changed.wait(state) {
                Ok(guard) => guard,
                Err(_) => return Err(SendError(frame)),
            };
        }
        if !state.accepting_frames {
            return Err(SendError(frame));
        }
        state.enqueue(frame);
        self.note_capacity(state.queue.capacity());
        self.outgoing_pending.store(true, Ordering::Release);
        drop(state);
        self.changed.notify_all();
        self.link.notify();
        Ok(())
    }

    /// Pops one frame or an opportunistically coalesced batch of up to
    /// `max_frames` non-expiring frames under a single mutex acquisition.
    /// Non-coalescable frames stay in `queue` without needing a peek slot.
    #[inline]
    pub(super) fn pop_outgoing_batch(
        &self,
        out: &mut Vec<Write>,
        allow_coalesce: bool,
        max_bytes: usize,
        max_frames: usize,
    ) -> Result<(), ()> {
        out.clear();
        if !self.outgoing_pending.load(Ordering::Acquire) {
            return Ok(());
        }
        self.pop_outgoing_batch_locked(out, allow_coalesce, max_bytes, max_frames)
    }

    #[inline(never)]
    fn pop_outgoing_batch_locked(
        &self,
        out: &mut Vec<Write>,
        allow_coalesce: bool,
        max_bytes: usize,
        max_frames: usize,
    ) -> Result<(), ()> {
        let mut state = match self.outgoing.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(()),
        };
        #[cfg(test)]
        if state.held.is_some() {
            return Ok(());
        }
        let Some(first) = state.queue.pop_front() else {
            if !state.tx_alive {
                return Err(());
            }
            self.outgoing_pending.store(false, Ordering::Release);
            return Ok(());
        };
        let coalesce = allow_coalesce && first.can_coalesce(max_bytes);
        let mut total = first.total_len();
        out.push(first);
        if coalesce {
            while out.len() < max_frames {
                let Some(front) = state.queue.front() else {
                    break;
                };
                let next_len = front.total_len();
                if front.can_coalesce(max_bytes) && total + next_len <= max_bytes {
                    let next = state.queue.pop_front().expect("checked front");
                    total += next_len;
                    out.push(next);
                } else {
                    break;
                }
            }
        }
        #[cfg(feature = "model-trace")]
        self.trace("task", || {
            let frames: Vec<String> = out
                .iter()
                .map(|frame| frame_id(frame.correlation))
                .collect();
            let sizes: Vec<usize> = out.iter().map(Write::total_len).collect();
            let queued = state.queue.len();
            credit_record(
                "Take",
                serde_json::json!({ "frames": frames, "queued": queued, "sizes": sizes }),
            )
            .sync(state.section())
        });
        // `takeover`: the correlated frames the task took, under the lock.
        #[cfg(feature = "model-trace")]
        if self.traced("takeover") {
            let frames = Self::takeover_frames(out.iter().map(|frame| frame.correlation));
            if !frames.is_empty() {
                self.trace_family("takeover", self.role(), || {
                    let section = self.takeover_section('o', &mut state.sections);
                    credit_record(
                        "Take",
                        serde_json::json!({ "conn": self.role(), "frames": frames }),
                    )
                    .sync(section)
                });
            }
        }
        state.sent_seen = state.sent_seen.saturating_add(out.len().min(8) as u8);
        if state.queue.is_empty() {
            if state.sent_seen < 3 {
                state.queue = VecDeque::new();
            } else {
                state.queue.clear();
            }
        }
        self.outgoing_pending.store(
            !state.queue.is_empty() || !state.tx_alive,
            Ordering::Release,
        );
        let wake_shard = state.subacks_owed == 0
            && state.queue.len() < OUTPUT_SLOTS
            && self.outgoing_waiter.load(Ordering::Acquire)
            && self.outgoing_waiter.swap(false, Ordering::AcqRel);
        let wake_coordinator = state.queue.len() < OUTPUT_SLOTS
            && self.coordinator_waiter.load(Ordering::Acquire)
            && self.coordinator_waiter.swap(false, Ordering::AcqRel);
        drop(state);
        if wake_shard && let Some(route) = self.shard_route.get() {
            route.inbox.wake();
        }
        if wake_coordinator {
            self.mark_active();
        }
        #[cfg(test)]
        self.changed.notify_one();
        Ok(())
    }

    pub(super) fn push_incoming_one(
        &self,
        value: Incoming,
    ) -> Result<Option<Incoming>, &'static str> {
        for attempt in 0..2 {
            let mut state = self.to_core.lock().map_err(|_| "input_consumer_closed")?;
            if state.alive & ALIVE_IN_RX == 0 {
                return Err("input_consumer_closed");
            }
            if self.incoming_room(&state) > 0 {
                push_kept(&mut state.incoming, value);
                self.note_capacity(state.incoming.capacity());
                self.in_pending.store(true, Ordering::Release);
                drop(state);
                #[cfg(test)]
                self.changed.notify_one();
                self.mark_active();
                return Ok(None);
            }
            drop(state);
            if attempt == 0 {
                self.link.owe();
            }
        }
        Ok(Some(value))
    }

    fn reserve_shard_read(&self, limit: usize) -> Option<ShardAckBatch> {
        // This reactor is also the sole socket writer. If a route is installed
        // during an unsharded input turn, its first outbound delivery can
        // reach the peer only on a subsequent turn with the route installed.
        let route = self.shard_route.get()?;
        let remaining = route.acks.budget.reserve(limit, &self.link);
        Some(ShardAckBatch {
            acks: Arc::clone(&route.acks),
            remaining,
        })
    }

    /// Plans a read turn into `batch`: the shard credit it holds, how many
    /// packets it parses, and whether it reads without credit. A turn of a
    /// connection routed to a shard reserves credit first, since a packet's
    /// kind is known only once parsed. Without credit it still reads one
    /// packet: one that needs no credit goes on (PINGREQ, DISCONNECT, a
    /// PUBLISH), an acknowledgement is kept by `park_unpaid_ack` until credit
    /// returns, and nothing behind it is read meanwhile. `None`: nothing may
    /// be read now.
    pub(super) fn plan_read(
        &self,
        stalled: &mut Option<Box<StalledState>>,
        batch: &mut Vec<Incoming>,
    ) -> Option<(Option<ShardAckBatch>, usize, bool)> {
        let limit = self.incoming_free_slots().clamp(1, BURST);
        let Some(credit) = self.reserve_shard_read(limit) else {
            return Some((None, limit, false));
        };
        let remaining = credit.remaining;
        if let Some(st) = stalled.as_mut()
            && let Some(ack) = st.unpaid_ack.take()
        {
            if remaining == 0 {
                st.unpaid_ack = Some(ack);
                return None;
            }
            if st.is_empty() {
                *stalled = None;
            }
            batch.push(ack);
            return Some((Some(credit), remaining - 1, false));
        }
        if remaining == 0 {
            return Some((Some(credit), 1, true));
        }
        Some((Some(credit), remaining, false))
    }

    /// After a read without credit: an acknowledgement it read waits in the
    /// task for credit, the next `plan_read` sends it.
    pub(super) fn park_unpaid_ack(
        stalled: &mut Option<Box<StalledState>>,
        batch: &mut Vec<Incoming>,
        without_credit: bool,
    ) {
        if without_credit && batch.last().is_some_and(is_shard_ack) {
            let ack = batch.pop().expect("an acknowledgement was read");
            stalled.get_or_insert_with(Default::default).unpaid_ack = Some(ack);
        }
    }

    /// Pushes a batch of newly framed packets (plus any previously held
    /// packets in strict order) under a single mutex acquisition and wake.
    /// When a `ShardIoRoute` is installed, subscriber ACKs
    /// (`PUBACK`/`PUBREC`/`PUBCOMP`) bypass the Coordinator queue and route
    /// directly to the owning `DeliveryShard` inbox.
    fn push_incoming_batch(
        &self,
        batch: &mut Vec<Incoming>,
        stalled: &mut Option<Box<StalledState>>,
        mut reservation: Option<ShardAckBatch>,
    ) -> Result<bool, &'static str> {
        if let Some(reservation) = reservation.as_mut()
            && batch.iter().any(is_shard_ack)
        {
            // Routes are installed once and the reservation belongs to this connection.
            let route = self.shard_route.get().expect("reserved shard route");
            let mut shard_acks = Vec::new();
            for item in std::mem::take(batch) {
                match item {
                    Incoming::Packet { first, body, .. } if matches!(first >> 4, 4 | 5 | 7) => {
                        shard_acks.push(ShardIoEvent::AckPacket {
                            credit: reservation.take(),
                            connection: route.connection,
                            first,
                            body,
                        });
                    }
                    other => batch.push(other),
                }
            }
            if !shard_acks.is_empty() {
                #[cfg(feature = "model-trace")]
                let traced = self.trace_shard_events(&shard_acks);
                route.inbox.push_batch(&mut shard_acks);
                #[cfg(feature = "model-trace")]
                for record in traced {
                    self.trace_family("detach", "io", || record);
                }
            }
        }
        if let Some(st) = stalled.as_mut()
            && !st.held.is_empty()
        {
            st.held.extend(batch.drain(..));
            let ok = self.flush_held_incoming(st)?;
            if st.is_empty() {
                *stalled = None;
            }
            return Ok(ok);
        }
        if batch.is_empty() {
            return Ok(true);
        }
        let mut cursor = 0usize;
        for attempt in 0..2 {
            let mut state = self.to_core.lock().map_err(|_| "input_consumer_closed")?;
            if state.alive & ALIVE_IN_RX == 0 {
                return Err("input_consumer_closed");
            }
            let room = self.incoming_room(&state);
            let take = room.min(batch.len() - cursor);
            if take > 0 {
                // `shard-detach`: the DISCONNECT pushed towards the
                // coordinator, after the task's ACKs went to the shard.
                #[cfg(feature = "model-trace")]
                if self.traced("detach") && batch[cursor..cursor + take].iter().any(is_disconnect) {
                    self.trace_family("detach", "io", || {
                        state.sections += 1;
                        credit_record(
                            "IoIncoming",
                            serde_json::json!({ "conn": self.family_conn() }),
                        )
                        .sync(format!("rd:{}", state.sections))
                    });
                }
                if state.incoming.capacity() == 0 {
                    state.incoming.reserve_exact(take);
                }
                for item in batch.drain(cursor..cursor + take) {
                    state.incoming.push_back(item);
                }
                self.note_capacity(state.incoming.capacity());
                reactor::note_read(take);
                self.in_pending.store(true, Ordering::Release);
                drop(state);
                #[cfg(test)]
                self.changed.notify_one();
                self.mark_active();
                if batch.is_empty() {
                    return Ok(true);
                }
            } else {
                drop(state);
            }
            if attempt == 0 {
                self.link.owe();
            }
            cursor = 0;
        }
        if !batch.is_empty() {
            stalled
                .get_or_insert_with(Default::default)
                .held
                .extend(batch.drain(..));
            return Ok(false);
        }
        Ok(true)
    }

    /// The core begins its closing flush: under the lock that admits a
    /// frame, the connection becomes `closing`, which refuses every frame
    /// of a delivery shard from now on, and the target is every frame
    /// admitted so far. Then the target is published for the task and the
    /// watermark read: whichever of the two stores comes first, either the
    /// task sees the target and wakes the core (`advance_published_seq`),
    /// or this load sees the watermark at the target. `(target, watermark)`;
    /// a poisoned lane gives `(0, 0)`, a flush done at once.
    pub(super) fn arm_flush(&self) -> (u64, u64) {
        #[cfg(test)]
        self.await_written_before_arm();
        let target = match self.outgoing.lock() {
            Ok(state) => {
                self.mark_closing();
                state.admitted
            }
            Err(_) => {
                self.mark_closing();
                return (0, 0);
            }
        };
        if target == 0 {
            return (0, 0);
        }
        self.flush_target.store(target, Ordering::SeqCst);
        let published = self.published_seq.load(Ordering::SeqCst);
        if published < target {
            // A write in progress has less time from now on (`write_limit`):
            // its task may sleep until the general limit.
            self.link.notify();
        }
        (target, published)
    }

    /// A test's schedule (`Connection::write_before_arm`): the task writes
    /// every frame admitted so far, and publishes its watermark, before the
    /// flush is armed. A set-up: it fails the test if the watermark misses
    /// its five-second deadline.
    #[cfg(test)]
    fn await_written_before_arm(&self) {
        if !self.written_before_arm.load(Ordering::Acquire) {
            return;
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let admitted = self.outgoing.lock().map_or(0, |state| state.admitted);
            let published = self.published_seq.load(Ordering::SeqCst);
            if published >= admitted {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "set-up: the watermark never reached what was admitted before the arm \
                 ({published} of {admitted})"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// The task's one write of the watermark, at the end of an output turn
    /// whose frames finished on the wire while it holds no receipt: every
    /// frame up to `seq` is written (or expired before its first byte) and
    /// its receipt is in its owner's lane. A flush whose target it reaches
    /// wakes the core.
    #[inline]
    pub(super) fn advance_published_seq(&self, seq: u64) {
        self.published_seq.store(seq, Ordering::SeqCst);
        let target = self.flush_target.load(Ordering::SeqCst);
        if target != 0 && seq >= target {
            #[cfg(test)]
            self.changed.notify_one();
            self.mark_active();
        }
    }

    /// The task has just met the end of its peer's input. The edge that
    /// reported the end may have reported a socket error with it, which
    /// raises no further edge: the socket is asked for it now, and one
    /// pending ends the transport as `failure`. The end sets a limit to what
    /// the core waits for (`Connection::input_ended`): its first setting
    /// wakes the core, whatever the lane took (the end may add no item,
    /// after a refused header, or wait behind a full lane).
    pub(super) fn enter_input_end(&self, failure: &'static str) -> Result<(), &'static str> {
        if !matches!(self.stream.take_error(), Ok(None)) {
            return Err(failure);
        }
        if !self.input_ended.swap(true, Ordering::AcqRel) {
            #[cfg(test)]
            self.changed.notify_one();
            self.mark_active();
        }
        Ok(())
    }

    /// The one router of a write receipt: a receipt of a frame the shard
    /// owns goes to its events (`ShardIoRoute::written_event`, which ends
    /// the frame's reservation with its terminal receipt); any other is
    /// the coordinator's, handed back.
    fn route_written(
        route: Option<&ShardIoRoute>,
        written: Written,
        shard_events: &mut Vec<ShardIoEvent>,
    ) -> Option<Written> {
        match route {
            Some(route) if written_effect(&written).map(|id| id.owner) == Some(route.owner_id) => {
                shard_events.extend(route.written_event(written));
                None
            }
            _ => Some(written),
        }
    }

    /// An input turn of a transport whose peer ended its input: it reads no
    /// more, delivers what it holds for the runtime, and, after a readiness
    /// report (`probe`: the end, a reset, an error), asks the socket for a
    /// pending error, which ends the transport as `failure`. Without a
    /// report it does nothing: no event, no turn, no spin.
    pub(super) fn ended_input_turn(
        &self,
        stalled: &mut Option<Box<StalledState>>,
        probe: bool,
        failure: &'static str,
    ) -> Result<bool, &'static str> {
        let mut progressed = false;
        if let Some(st) = stalled.as_mut()
            && !st.held.is_empty()
        {
            let before = st.held.len();
            self.flush_held_incoming(st)?;
            progressed = st.held.len() < before;
            if st.is_empty() {
                *stalled = None;
            }
        }
        if probe && !matches!(self.stream.take_error(), Ok(None)) {
            return Err(failure);
        }
        Ok(progressed)
    }

    /// Whether the outgoing lane holds no frame. A poisoned lane holds
    /// frames nobody can account for: not empty.
    pub(super) fn outgoing_is_empty(&self) -> bool {
        self.outgoing.lock().is_ok_and(|out| out.queue.is_empty())
    }

    pub(super) fn flush_held_incoming(&self, st: &mut StalledState) -> Result<bool, &'static str> {
        if st.held.is_empty() {
            return Ok(true);
        }
        for attempt in 0..2 {
            let mut state = self.to_core.lock().map_err(|_| "input_consumer_closed")?;
            if state.alive & ALIVE_IN_RX == 0 {
                return Err("input_consumer_closed");
            }
            let take = self.incoming_room(&state).min(st.held.len());
            state.incoming.extend(st.held.drain(..take));
            let pushed = take != 0;
            if pushed {
                self.in_pending.store(true, Ordering::Release);
                reactor::note_read(take);
            }
            drop(state);
            if pushed {
                #[cfg(test)]
                self.changed.notify_one();
                self.mark_active();
            }
            if st.held.is_empty() {
                return Ok(true);
            }
            if attempt == 0 {
                self.link.owe();
            }
        }
        Ok(false)
    }

    /// Publishes pending write receipts and wire-progress notifications:
    /// a delivery shard's to its inbox, then the coordinator's in strict
    /// order under a single mutex acquisition and wake. Each owner's
    /// receipts keep their order; receipts of different owners are not
    /// ordered with one another (no consumer compares them).
    pub(super) fn flush_reports(
        &self,
        fresh: &mut Vec<Report>,
        stalled: &mut Option<Box<StalledState>>,
    ) -> Result<bool, &'static str> {
        let mut shard_moved = false;
        if self.shard_route_active.load(Ordering::Acquire)
            && let Some(route) = self.shard_route.get()
            && fresh.iter().any(
                |r| matches!(r, Report::Written(w) if written_effect(w).map(|id| id.owner) == Some(route.owner_id)),
            )
        {
            let mut shard_written = Vec::new();
            for report in std::mem::take(fresh) {
                match report {
                    Report::Written(written) => {
                        if let Some(written) =
                            Self::route_written(Some(route), written, &mut shard_written)
                        {
                            fresh.push(Report::Written(written));
                        }
                    }
                    other => fresh.push(other),
                }
            }
            if !shard_written.is_empty() {
                #[cfg(feature = "model-trace")]
                let traced = self.trace_shard_events(&shard_written);
                route.inbox.push_batch(&mut shard_written);
                #[cfg(feature = "model-trace")]
                for record in traced {
                    self.trace_family("detach", "io", || record);
                }
                shard_moved = true;
            }
        }
        let has_stalled = stalled.as_ref().is_some_and(|s| !s.reports.is_empty());
        if !has_stalled && fresh.is_empty() {
            return Ok(shard_moved);
        }
        let mut fresh = fresh.drain(..);
        let mut moved = false;
        let mut full_code: Option<&'static str> = None;
        for attempt in 0..2 {
            let mut state = match self.to_core.lock() {
                Ok(guard) => guard,
                Err(_) => return Err("write_result_queue_full"),
            };
            let mut pushed_written = false;
            let mut pushed_progress = false;
            // Whether one of them wakes the core, whatever waits.
            let mut wakes = false;
            full_code = None;
            #[cfg(feature = "model-trace")]
            let mut published: Vec<serde_json::Value> = Vec::new();
            // Older receipts lead. A retained input packet is independent of
            // this stream and must never hide the current write's receipts.
            while let Some(report) = stalled
                .as_mut()
                .and_then(|st| st.reports.pop_front())
                .or_else(|| fresh.next())
            {
                let room = matches!(report, Report::Room(_));
                match report {
                    Report::Written(w) | Report::Room(w) => {
                        if state.alive & ALIVE_WRITTEN_RX == 0 {
                            return Err("write_result_queue_full");
                        }
                        if state.written.len() >= WRITTEN_SLOTS {
                            stalled
                                .get_or_insert_with(Default::default)
                                .reports
                                .push_front(if room {
                                    Report::Room(w)
                                } else {
                                    Report::Written(w)
                                });
                            full_code = Some("write_result_queue_full");
                            break;
                        }
                        #[cfg(feature = "model-trace")]
                        published.push(receipt_entry(&w));
                        push_kept(&mut state.written, w);
                        #[cfg(test)]
                        {
                            state.written_published += 1;
                        }
                        self.note_capacity(state.written.capacity());
                        pushed_written = true;
                        // The lane never fills while the core sleeps.
                        wakes |= !room || state.written.len() >= WRITTEN_SLOTS / 2;
                    }
                    Report::Progress(p) => {
                        if state.alive & ALIVE_PROG_RX == 0 {
                            return Err("wire_progress_unavailable");
                        }
                        let len = state.wire_progress.as_deref().map_or(0, VecDeque::len);
                        if len >= WIRE_PROGRESS_SLOTS {
                            stalled
                                .get_or_insert_with(Default::default)
                                .reports
                                .push_front(Report::Progress(p));
                            full_code = Some("wire_progress_unavailable");
                            break;
                        }
                        state
                            .wire_progress
                            .get_or_insert_with(Default::default)
                            .push_back(p);
                        pushed_progress = true;
                        wakes = true;
                    }
                }
            }
            // `takeover`: a running task's Complete receipts published.
            #[cfg(feature = "model-trace")]
            if self.traced("takeover") {
                let completes: Vec<&serde_json::Value> = published
                    .iter()
                    .filter(|entry| entry[0] != "none" && entry[1] == "Complete")
                    .collect();
                if !completes.is_empty() {
                    self.trace_family("takeover", self.role(), || {
                        let section = self.takeover_section('r', &mut state.sections);
                        credit_record(
                            "Report",
                            serde_json::json!({ "conn": self.role(), "published": completes }),
                        )
                        .sync(section)
                    });
                }
            }
            #[cfg(feature = "model-trace")]
            self.trace("task", || {
                let held = stalled.as_ref().map_or(0, |st| st.reports.len()) + fresh.len();
                credit_record(
                    "Flush",
                    serde_json::json!({
                        "published": published,
                        "progress": pushed_progress,
                        "held": held,
                    }),
                )
                .sync(state.section())
            });
            if pushed_written {
                self.written_pending.store(true, Ordering::Release);
            }
            if pushed_progress {
                self.progress_pending.store(true, Ordering::Release);
            }
            drop(state);
            if pushed_written || pushed_progress {
                moved = true;
                if let Some(st) = stalled.as_mut() {
                    st.stalled_since = None;
                }
                #[cfg(test)]
                self.changed.notify_one();
                if wakes {
                    self.mark_active();
                } else {
                    self.mark_room();
                }
            }
            if full_code.is_none() {
                if stalled.as_ref().is_some_and(|s| s.is_empty()) {
                    *stalled = None;
                }
                return Ok(moved || shard_moved);
            }
            if attempt == 0 {
                self.link.owe();
            }
        }
        if let Some(code) = full_code {
            let st = stalled.as_mut().expect("first blocked report retained");
            st.reports.extend(fresh);
            let since = *st.stalled_since.get_or_insert_with(Instant::now);
            if Instant::now() >= given_up_at(since) {
                return Err(code);
            }
        }
        Ok(moved || shard_moved)
    }

    fn drain_incoming(
        &self,
        out: &mut VecDeque<Incoming>,
        limit: usize,
        borrow: bool,
    ) -> DrainStatus {
        if !self.in_pending.load(Ordering::Acquire) {
            return DrainStatus::Empty;
        }
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return DrainStatus::Disconnected,
        };
        let mut taken = 0usize;
        while taken < limit
            && let Some(item) = state.incoming.pop_front()
        {
            out.push_back(item);
            taken += 1;
        }
        // `shard-detach`: the coordinator took the task's DISCONNECT.
        #[cfg(feature = "model-trace")]
        if self.traced("detach") && out.iter().rev().take(taken).any(is_disconnect) {
            self.trace_family("detach", "coord", || {
                state.sections += 1;
                credit_record(
                    "IncomingTaken",
                    serde_json::json!({ "conn": self.family_conn() }),
                )
                .sync(format!("rd:{}", state.sections))
            });
        }
        state.incoming_seen = state.incoming_seen.saturating_add(taken.min(8) as u8);
        if state.incoming.is_empty() {
            if state.incoming_seen < 3 {
                state.incoming = VecDeque::new();
            } else {
                state.incoming.clear();
            }
        }
        let tx_alive = state.alive & ALIVE_IN_TX != 0;
        if borrow && taken > 0 {
            debug_assert_eq!(self.incoming_borrowed.load(Ordering::Relaxed), 0);
            self.incoming_borrowed.store(
                u8::try_from(taken).expect("bounded input batch"),
                Ordering::Release,
            );
        }
        let more = !state.incoming.is_empty();
        self.in_pending.store(more || !tx_alive, Ordering::Release);
        drop(state);
        if taken > 0 {
            if !borrow {
                self.input_consumed();
            }
            if more {
                DrainStatus::More
            } else {
                DrainStatus::Empty
            }
        } else if !tx_alive {
            DrainStatus::Disconnected
        } else {
            DrainStatus::Empty
        }
    }

    fn input_consumed(&self) {
        #[cfg(test)]
        self.changed.notify_one();
        self.link.consumed();
    }

    pub(super) fn drain_written(&self, out: &mut Vec<Written>, limit: usize) -> DrainStatus {
        if !self.written_pending.load(Ordering::Acquire) {
            return DrainStatus::Empty;
        }
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return DrainStatus::Disconnected,
        };
        let mut taken = 0usize;
        while taken < limit
            && let Some(item) = state.written.pop_front()
        {
            out.push(item);
            taken += 1;
        }
        // `takeover`: the receipts the core took from the lane, in order;
        // the core's step of each is recorded where it applies it
        // (`Runtime::collect_written`).
        #[cfg(feature = "model-trace")]
        if taken > 0 {
            let receipts: Vec<serde_json::Value> = out[out.len() - taken..]
                .iter()
                .map(receipt_entry)
                .filter(takeover_receipt)
                .collect();
            if !receipts.is_empty() {
                self.trace_core(|| {
                    let section = self.takeover_section('r', &mut state.sections);
                    credit_record(
                        "Drain",
                        serde_json::json!({ "conn": self.role(), "receipts": receipts }),
                    )
                    .sync(section)
                });
            }
        }
        #[cfg(feature = "model-trace")]
        if taken > 0 && self.trace_run.load(Ordering::Relaxed) != 0 {
            let section = state.section();
            for receipt in &out[out.len() - taken..] {
                self.trace("core", || {
                    credit_record(
                        "Collect",
                        serde_json::json!({ "receipt": receipt_entry(receipt), "taken": taken }),
                    )
                    .sync(section.clone())
                });
            }
        }
        state.written_seen = state.written_seen.saturating_add(taken.min(8) as u8);
        if state.written.is_empty() {
            if state.written_seen < 3 {
                state.written = VecDeque::new();
            } else {
                state.written.clear();
            }
        }
        let tx_alive = state.alive & ALIVE_WRITTEN_TX != 0;
        let more = !state.written.is_empty();
        self.written_pending
            .store(more || !tx_alive, Ordering::Release);
        // The lane read empty and closed: the core learns the task ended.
        #[cfg(feature = "model-trace")]
        if taken == 0 && !tx_alive && self.trace_run.load(Ordering::Relaxed) != 0 {
            let section = state.section();
            self.trace("core", || {
                credit_record("Ended", serde_json::json!({})).sync(section)
            });
        }
        drop(state);
        if taken > 0 {
            #[cfg(test)]
            self.changed.notify_one();
            self.link.consumed();
            if more {
                DrainStatus::More
            } else {
                DrainStatus::Empty
            }
        } else if !tx_alive {
            DrainStatus::Disconnected
        } else {
            DrainStatus::Empty
        }
    }

    pub(super) fn drain_wire_progress(&self, out: &mut Vec<WireProgress>, limit: usize) {
        if !self.progress_pending.load(Ordering::Acquire) {
            return;
        }
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return,
        };
        let mut taken = 0usize;
        let mut more = false;
        if let Some(queue) = state.wire_progress.as_mut() {
            while taken < limit
                && let Some(item) = queue.pop_front()
            {
                out.push(item);
                taken += 1;
            }
            more = !queue.is_empty();
            if !more {
                state.wire_progress = None;
            }
        }
        let tx_alive = state.alive & ALIVE_PROG_TX != 0;
        self.progress_pending
            .store(more || !tx_alive, Ordering::Release);
        drop(state);
        if taken > 0 {
            #[cfg(test)]
            self.changed.notify_one();
            self.link.consumed();
        }
    }

    /// Records that a producer left a queue with `capacity`: above the
    /// idle capacity, the connection's queues are shrunk once it is idle.
    #[inline]
    fn note_capacity(&self, capacity: usize) {
        if capacity > IDLE_QUEUE_CAPACITY && !self.grown.load(Ordering::Relaxed) {
            self.grown.store(true, Ordering::Release);
        }
    }

    /// Reclaims the empty queue backing arrays above the idle capacity on
    /// idle connections without allocating or contending with active
    /// traffic. Returns the bytes of backing array released. A queue left
    /// above its idle capacity (not empty, or its lock held) keeps the
    /// connection marked grown; a producer that grows one meanwhile marks
    /// it again.
    pub(super) fn shrink_idle_queues(&self) -> usize {
        fn bytes<T>(queue: &VecDeque<T>) -> usize {
            queue.capacity() * std::mem::size_of::<T>()
        }
        fn above<T>(queue: &VecDeque<T>) -> bool {
            queue.capacity() > IDLE_QUEUE_CAPACITY
        }
        self.grown.store(false, Ordering::Release);
        let mut released = 0;
        let mut left = false;
        if !self.in_pending.load(Ordering::Acquire)
            && !self.written_pending.load(Ordering::Acquire)
            && !self.progress_pending.load(Ordering::Acquire)
            && let Ok(mut state) = self.to_core.try_lock()
        {
            if above(&state.incoming) {
                if state.incoming.is_empty() {
                    released += bytes(&state.incoming);
                    state.incoming = VecDeque::new();
                } else {
                    left = true;
                }
            }
            if above(&state.written) {
                if state.written.is_empty() {
                    released += bytes(&state.written);
                    state.written = VecDeque::new();
                } else {
                    left = true;
                }
            }
            if let Some(progress) = state
                .wire_progress
                .as_deref()
                .filter(|progress| progress.is_empty())
            {
                released += bytes(progress);
                state.wire_progress = None;
            }
        } else {
            left = true;
        }
        match self.outgoing.try_lock() {
            Ok(mut out) if above(&out.queue) => {
                if out.queue.is_empty() {
                    released += bytes(&out.queue);
                    out.queue = VecDeque::new();
                } else {
                    left = true;
                }
            }
            Ok(_) => {}
            Err(_) => left = true,
        }
        if left {
            self.grown.store(true, Ordering::Release);
        }
        released
    }

    #[cfg(test)]
    fn try_recv_incoming_one(&self) -> Result<Incoming, TryRecvError> {
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(TryRecvError::Disconnected),
        };
        if let Some(item) = state.incoming.pop_front() {
            let tx_alive = state.alive & ALIVE_IN_TX != 0;
            self.in_pending
                .store(!state.incoming.is_empty() || !tx_alive, Ordering::Release);
            drop(state);
            self.changed.notify_one();
            self.link.consumed();
            return Ok(item);
        }
        if state.alive & ALIVE_IN_TX == 0 {
            self.in_pending.store(true, Ordering::Release);
            Err(TryRecvError::Disconnected)
        } else {
            self.in_pending.store(false, Ordering::Release);
            Err(TryRecvError::Empty)
        }
    }

    #[cfg(test)]
    fn try_recv_written_one(&self) -> Result<Written, TryRecvError> {
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(TryRecvError::Disconnected),
        };
        if let Some(item) = state.written.pop_front() {
            let tx_alive = state.alive & ALIVE_WRITTEN_TX != 0;
            self.written_pending
                .store(!state.written.is_empty() || !tx_alive, Ordering::Release);
            drop(state);
            self.changed.notify_one();
            self.link.consumed();
            return Ok(item);
        }
        if state.alive & ALIVE_WRITTEN_TX == 0 {
            self.written_pending.store(true, Ordering::Release);
            Err(TryRecvError::Disconnected)
        } else {
            self.written_pending.store(false, Ordering::Release);
            Err(TryRecvError::Empty)
        }
    }

    #[cfg(test)]
    fn try_recv_progress_one(&self) -> Result<WireProgress, TryRecvError> {
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(TryRecvError::Disconnected),
        };
        if let Some(queue) = state.wire_progress.as_mut()
            && let Some(item) = queue.pop_front()
        {
            let empty = queue.is_empty();
            if empty {
                state.wire_progress = None;
            }
            let tx_alive = state.alive & ALIVE_PROG_TX != 0;
            self.progress_pending
                .store(!empty || !tx_alive, Ordering::Release);
            drop(state);
            self.changed.notify_one();
            self.link.consumed();
            return Ok(item);
        }
        if state.alive & ALIVE_PROG_TX == 0 {
            self.progress_pending.store(true, Ordering::Release);
            Err(TryRecvError::Disconnected)
        } else {
            self.progress_pending.store(false, Ordering::Release);
            Err(TryRecvError::Empty)
        }
    }

    #[cfg(test)]
    fn recv_timeout_incoming(&self, timeout: Duration) -> Result<Incoming, RecvTimeoutError> {
        let deadline = Instant::now().checked_add(timeout);
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(RecvTimeoutError::Disconnected),
        };
        loop {
            if let Some(item) = state.incoming.pop_front() {
                let tx_alive = state.alive & ALIVE_IN_TX != 0;
                self.in_pending
                    .store(!state.incoming.is_empty() || !tx_alive, Ordering::Release);
                drop(state);
                self.changed.notify_one();
                self.link.consumed();
                return Ok(item);
            }
            if state.alive & ALIVE_IN_TX == 0 {
                self.in_pending.store(true, Ordering::Release);
                return Err(RecvTimeoutError::Disconnected);
            }
            self.in_pending.store(false, Ordering::Release);
            let remaining =
                deadline.map_or(timeout, |d| d.saturating_duration_since(Instant::now()));
            if remaining.is_zero() {
                return Err(RecvTimeoutError::Timeout);
            }
            state = match self.changed.wait_timeout(state, remaining) {
                Ok((guard, _)) => guard,
                Err(_) => return Err(RecvTimeoutError::Disconnected),
            };
        }
    }

    #[cfg(test)]
    fn recv_timeout_written(&self, timeout: Duration) -> Result<Written, RecvTimeoutError> {
        let deadline = Instant::now().checked_add(timeout);
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(RecvTimeoutError::Disconnected),
        };
        loop {
            if let Some(item) = state.written.pop_front() {
                let tx_alive = state.alive & ALIVE_WRITTEN_TX != 0;
                self.written_pending
                    .store(!state.written.is_empty() || !tx_alive, Ordering::Release);
                drop(state);
                self.changed.notify_one();
                self.link.consumed();
                return Ok(item);
            }
            if state.alive & ALIVE_WRITTEN_TX == 0 {
                self.written_pending.store(true, Ordering::Release);
                return Err(RecvTimeoutError::Disconnected);
            }
            self.written_pending.store(false, Ordering::Release);
            let remaining =
                deadline.map_or(timeout, |d| d.saturating_duration_since(Instant::now()));
            if remaining.is_zero() {
                return Err(RecvTimeoutError::Timeout);
            }
            state = match self.changed.wait_timeout(state, remaining) {
                Ok((guard, _)) => guard,
                Err(_) => return Err(RecvTimeoutError::Disconnected),
            };
        }
    }

    #[cfg(test)]
    fn recv_timeout_progress(&self, timeout: Duration) -> Result<WireProgress, RecvTimeoutError> {
        let deadline = Instant::now().checked_add(timeout);
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(RecvTimeoutError::Disconnected),
        };
        loop {
            if let Some(queue) = state.wire_progress.as_mut()
                && let Some(item) = queue.pop_front()
            {
                let empty = queue.is_empty();
                if empty {
                    state.wire_progress = None;
                }
                let tx_alive = state.alive & ALIVE_PROG_TX != 0;
                self.progress_pending
                    .store(!empty || !tx_alive, Ordering::Release);
                drop(state);
                self.changed.notify_one();
                self.link.consumed();
                return Ok(item);
            }
            if state.alive & ALIVE_PROG_TX == 0 {
                self.progress_pending.store(true, Ordering::Release);
                return Err(RecvTimeoutError::Disconnected);
            }
            self.progress_pending.store(false, Ordering::Release);
            let remaining =
                deadline.map_or(timeout, |d| d.saturating_duration_since(Instant::now()));
            if remaining.is_zero() {
                return Err(RecvTimeoutError::Timeout);
            }
            state = match self.changed.wait_timeout(state, remaining) {
                Ok((guard, _)) => guard,
                Err(_) => return Err(RecvTimeoutError::Disconnected),
            };
        }
    }

    /// Publishes the terminal facts, without waiting, and closes all
    /// task-side lanes. The receipts the task held (`stalled`), then those
    /// `Task::finish` retired from a batch the socket took in part
    /// (`retired`), in order, then a failure for each frame in progress
    /// (`active`) or left in the outgoing lane: each through the one router
    /// of its owner (`route_written`), a delivery shard's to its inbox, the
    /// coordinator's to its lanes. Nothing follows them, so the
    /// coordinator's go past the slot bounds of a lane the core has not
    /// emptied: a completion of bytes already written reaches the core,
    /// and so does each failure. What goes past is bounded by the receipts
    /// the task held (those of one output turn: it takes no frame while one
    /// waits), one failure per frame of the outgoing lane and the frames in
    /// flight; it stays in the lanes of `ConnCore` until the core collects
    /// it or drops the connection.
    pub(super) fn finish_task(
        &self,
        stalled: Option<Box<StalledState>>,
        code: &'static str,
        active: impl IntoIterator<Item = Kept>,
    ) {
        self.finish_task_retired(stalled, Vec::new(), Left::default(), code, active);
    }

    /// `finish_task`, with the receipts `Task::finish` retired from a
    /// batch the socket took in part, which follow those the task held.
    pub(super) fn finish_task_retired(
        &self,
        stalled: Option<Box<StalledState>>,
        retired: Vec<Report>,
        mut left: Left,
        code: &'static str,
        active: impl IntoIterator<Item = Kept>,
    ) {
        let queued: Vec<Kept> = match self.outgoing.lock() {
            Ok(mut out) => {
                out.accepting_frames = false;
                let queued: Vec<_> = out.queue.drain(..).map(Kept::from).collect();
                #[cfg(feature = "model-trace")]
                self.trace("task", || {
                    let ids = queued.iter().map(|kept| frame_id(kept.correlation));
                    let frames: Vec<String> = ids.collect();
                    credit_record(
                        "Seal",
                        serde_json::json!({ "frames": frames, "accepting": out.accepting_frames }),
                    )
                    .sync(out.section())
                });
                #[cfg(feature = "model-trace")]
                self.trace_family("takeover", self.role(), || {
                    let frames = Self::takeover_frames(queued.iter().map(|kept| kept.correlation));
                    let section = self.takeover_section('o', &mut out.sections);
                    credit_record(
                        "Seal",
                        serde_json::json!({ "conn": self.role(), "frames": frames }),
                    )
                    .sync(section)
                });
                queued
            }
            Err(_) => Vec::new(),
        };
        let route = self
            .shard_route_active
            .load(Ordering::Acquire)
            .then(|| self.shard_route.get())
            .flatten()
            .map(|route| &**route);
        let mut shard_events = Vec::new();
        let mut reports: Vec<Report> = Vec::new();
        for report in stalled.into_iter().flat_map(|st| st.reports).chain(retired) {
            match report {
                Report::Written(w) | Report::Room(w) => {
                    if let Some(w) = Self::route_written(route, w, &mut shard_events) {
                        reports.push(Report::Written(w));
                    }
                }
                progress @ Report::Progress(_) => reports.push(progress),
            }
        }
        for kept in active.into_iter().chain(queued) {
            let failed = kept.failed(code, &mut left);
            if let Some(w) = Self::route_written(route, failed, &mut shard_events) {
                reports.push(Report::Written(w));
            }
        }
        self.say_left(&mut left);
        #[cfg(test)]
        if let Some((reached, held)) = self.report_hold.lock().unwrap().take() {
            let _ = reached.send(());
            let _ = held.recv();
        }
        if let Some(route) = route {
            // Every reservation belongs to a frame routed above; one left
            // is a frame a poisoned outgoing lane hid: it fails.
            let mut remaining = route.writes.lock().expect("shard writes");
            for (effect, slot) in remaining.drain() {
                shard_events.push(route.count_written(
                    Written::Failed {
                        correlation: Some((effect, route.connection)),
                        code,
                    },
                    slot,
                ));
            }
            drop(remaining);
            #[cfg(feature = "model-trace")]
            let traced = self.trace_shard_events(&shard_events);
            route.inbox.push_batch(&mut shard_events);
            #[cfg(feature = "model-trace")]
            for record in traced {
                self.trace_family("detach", "io", || record);
            }
        }
        if let Ok(mut state) = self.to_core.lock() {
            #[cfg(feature = "model-trace")]
            let mut published: Vec<serde_json::Value> = Vec::new();
            #[cfg(feature = "model-trace")]
            let mut progress = false;
            for report in reports {
                match report {
                    Report::Written(w) | Report::Room(w) => {
                        if state.alive & ALIVE_WRITTEN_RX == 0 {
                            continue;
                        }
                        #[cfg(feature = "model-trace")]
                        published.push(receipt_entry(&w));
                        push_kept(&mut state.written, w);
                        #[cfg(test)]
                        {
                            state.written_published += 1;
                        }
                        self.note_capacity(state.written.capacity());
                    }
                    Report::Progress(p) => {
                        if state.alive & ALIVE_PROG_RX == 0 {
                            continue;
                        }
                        #[cfg(feature = "model-trace")]
                        {
                            progress = true;
                        }
                        state
                            .wire_progress
                            .get_or_insert_with(Default::default)
                            .push_back(p);
                    }
                }
            }
            if state.alive & ALIVE_IN_RX != 0 && self.incoming_room(&state) > 0 {
                state.incoming.push_back(Incoming::Closed { code });
            }
            state.alive &= !(ALIVE_IN_TX | ALIVE_WRITTEN_TX | ALIVE_PROG_TX);
            self.in_pending.store(true, Ordering::Release);
            self.written_pending.store(true, Ordering::Release);
            self.progress_pending.store(true, Ordering::Release);
            #[cfg(feature = "model-trace")]
            self.trace_family("takeover", self.role(), || {
                let receipts: Vec<&serde_json::Value> = published
                    .iter()
                    .filter(|entry| takeover_receipt(entry))
                    .collect();
                let section = self.takeover_section('r', &mut state.sections);
                credit_record(
                    "Publish",
                    serde_json::json!({ "conn": self.role(), "published": receipts }),
                )
                .sync(section)
            });
            #[cfg(feature = "model-trace")]
            self.trace("task", || {
                credit_record(
                    "Publish",
                    serde_json::json!({ "published": published, "progress": progress }),
                )
                .sync(state.section())
            });
        }
        #[cfg(test)]
        self.changed.notify_all();
        self.mark_active();
    }
}

#[cfg(test)]
#[derive(Clone, Copy)]
enum LaneKind {
    Incoming,
    Written,
    WireProgress,
}

/// Test-only lane handle allowing unit tests to swap an individual lane with an
/// `mpsc` channel while non-swapped lanes run the exact production `ConnCore`.
#[cfg(test)]
pub struct Inbound<T> {
    receiver: InboundRx<T>,
}

#[cfg(test)]
enum InboundRx<T> {
    Shared(Arc<ConnCore>, LaneKind),
    Std(Receiver<T>),
}

#[cfg(test)]
impl<T> Drop for Inbound<T> {
    fn drop(&mut self) {
        if let InboundRx::Shared(core, kind) = &self.receiver {
            if let Ok(mut state) = core.to_core.lock() {
                let bit = match kind {
                    LaneKind::Incoming => ALIVE_IN_RX,
                    LaneKind::Written => ALIVE_WRITTEN_RX,
                    LaneKind::WireProgress => ALIVE_PROG_RX,
                };
                state.alive &= !bit;
            }
            core.changed.notify_all();
        }
    }
}

#[cfg(test)]
impl Inbound<Incoming> {
    #[inline]
    pub fn has_pending(&self) -> bool {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.has_pending_incoming(),
            InboundRx::Std(_) => true,
        }
    }

    pub fn try_recv(&self) -> Result<Incoming, TryRecvError> {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.try_recv_incoming_one(),
            InboundRx::Std(rx) => rx.try_recv(),
        }
    }

    pub fn recv_timeout(&self, timeout: Duration) -> Result<Incoming, RecvTimeoutError> {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.recv_timeout_incoming(timeout),
            InboundRx::Std(rx) => rx.recv_timeout(timeout),
        }
    }
}

#[cfg(test)]
impl Inbound<Written> {
    #[inline]
    pub fn has_pending(&self) -> bool {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.has_pending_written(),
            InboundRx::Std(_) => true,
        }
    }

    pub fn try_recv(&self) -> Result<Written, TryRecvError> {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.try_recv_written_one(),
            InboundRx::Std(rx) => rx.try_recv(),
        }
    }

    pub fn recv_timeout(&self, timeout: Duration) -> Result<Written, RecvTimeoutError> {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.recv_timeout_written(timeout),
            InboundRx::Std(rx) => rx.recv_timeout(timeout),
        }
    }

    pub fn try_iter(&self) -> impl Iterator<Item = Written> + '_ {
        std::iter::from_fn(|| self.try_recv().ok())
    }
}

#[cfg(test)]
impl Inbound<WireProgress> {
    #[inline]
    pub fn has_pending(&self) -> bool {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.has_pending_wire_progress(),
            InboundRx::Std(_) => true,
        }
    }

    pub fn try_recv(&self) -> Result<WireProgress, TryRecvError> {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.try_recv_progress_one(),
            InboundRx::Std(rx) => rx.try_recv(),
        }
    }

    pub fn recv_timeout(&self, timeout: Duration) -> Result<WireProgress, RecvTimeoutError> {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.recv_timeout_progress(timeout),
            InboundRx::Std(rx) => rx.recv_timeout(timeout),
        }
    }
}

#[cfg(test)]
impl<T> From<Receiver<T>> for Inbound<T> {
    fn from(receiver: Receiver<T>) -> Self {
        Self {
            receiver: InboundRx::Std(receiver),
        }
    }
}

#[cfg(test)]
pub struct Outbound {
    sender: OutboundTx,
}

#[cfg(test)]
enum OutboundTx {
    Shared(Arc<ConnCore>),
    Std(SyncSender<Write>),
}

#[cfg(test)]
impl Drop for Outbound {
    fn drop(&mut self) {
        if let OutboundTx::Shared(core) = &self.sender {
            if let Ok(mut out) = core.outgoing.lock() {
                out.tx_alive = false;
                core.outgoing_pending.store(true, Ordering::Release);
            }
            core.changed.notify_all();
            core.link.notify();
        }
    }
}

#[cfg(test)]
impl Outbound {
    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    pub fn try_send(&self, frame: Write) -> Result<(), TrySendError<Write>> {
        match &self.sender {
            OutboundTx::Shared(core) => core.try_send_outgoing(frame),
            OutboundTx::Std(tx) => tx.try_send(frame),
        }
    }

    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    pub fn send(&self, frame: Write) -> Result<(), SendError<Write>> {
        match &self.sender {
            OutboundTx::Shared(core) => core.send_outgoing(frame),
            OutboundTx::Std(tx) => tx.send(frame),
        }
    }
}

#[cfg(test)]
impl From<SyncSender<Write>> for Outbound {
    fn from(sender: SyncSender<Write>) -> Self {
        Self {
            sender: OutboundTx::Std(sender),
        }
    }
}

/// Bounded-cardinality active-peer notification list shared between I/O
/// reactors and the core thread. Each peer pushes its generation at most once
/// per `activity: false -> true` transition, turning core polling from
/// O(total connections) into O(active connections).
pub(crate) struct ReadyQueue {
    has_pending: crate::sync::AtomicBool,
    queue: crate::sync::Mutex<Vec<u64>>,
    /// Whether something waits for the room that written messages give back
    /// (`want_room`).
    wanted: crate::sync::AtomicBool,
    pub(crate) live: live::LiveTotals,
    /// Tests: the publications that took `queue`'s lock.
    #[cfg(test)]
    publications: AtomicUsize,
}

impl ReadyQueue {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            has_pending: crate::sync::AtomicBool::new(false),
            queue: crate::sync::Mutex::new(Vec::new()),
            wanted: crate::sync::AtomicBool::new(true),
            live: live::LiveTotals::new(),
            #[cfg(test)]
            publications: AtomicUsize::new(0),
        })
    }

    #[inline]
    fn push(&self, id: u64) {
        if let Ok(mut queue) = self.queue.lock() {
            #[cfg(test)]
            self.publications.fetch_add(1, Ordering::Relaxed);
            queue.push(id);
            self.has_pending.store(true, Ordering::Release);
        }
    }

    #[inline]
    fn push_batch(&self, ids: &mut Vec<u64>) {
        if ids.is_empty() {
            return;
        }
        if let Ok(mut queue) = self.queue.lock() {
            #[cfg(test)]
            self.publications.fetch_add(1, Ordering::Relaxed);
            queue.extend(ids.drain(..));
            self.has_pending.store(true, Ordering::Release);
        } else {
            ids.clear();
        }
    }

    /// Whether something waits for the room of written messages, as the core
    /// said before it slept: a report of one wakes it then. Read once the
    /// connection is listed.
    #[inline]
    fn wanted(&self) -> bool {
        self.wanted.load(Ordering::SeqCst)
    }

    /// The core says, before it sleeps, whether something waits for the room
    /// of written messages. Returns whether a connection is listed: its
    /// report may have come before this, and woke nobody.
    ///
    /// Under the lock that lists a connection: either this finds it, or its
    /// transport reads what is said here.
    pub(crate) fn want_room(&self, wanted: bool) -> bool {
        self.queue.lock().is_ok_and(|queue| {
            self.wanted.store(wanted, Ordering::SeqCst);
            !queue.is_empty()
        })
    }

    /// Tests: the publications that took the lock since the last call.
    #[cfg(test)]
    pub(crate) fn take_publications_for_test(&self) -> usize {
        self.publications.swap(0, Ordering::Relaxed)
    }

    /// Whether the connection `id` is queued as ready, without taking it.
    #[cfg(test)]
    pub(crate) fn holds(&self, id: u64) -> bool {
        self.queue.lock().is_ok_and(|queue| queue.contains(&id))
    }

    pub(crate) fn drain_into(&self, out: &mut Vec<u64>) {
        if !self.has_pending.load(Ordering::Acquire) {
            return;
        }
        if let Ok(mut queue) = self.queue.lock() {
            if out.is_empty() {
                std::mem::swap(&mut *queue, out);
            } else if !queue.is_empty() {
                out.append(&mut queue);
            }
            self.has_pending.store(false, Ordering::Release);
        }
    }
}

/// Per-reactor-thread buffer holding coordinator ready-queue publications and
/// wake signals across a multi-task `Loop::run_ready` pass so multiple
/// connections in the same pass pay one `ReadyQueue` lock and one `Wake::wake`.
/// `ready` is the thread's list, kept with its array across passes; the IDs
/// it holds are those of the pass.
#[derive(Default)]
struct CoreWakeBatch {
    ready: Option<(Arc<ReadyQueue>, Vec<u64>)>,
    extra_ready: Vec<(Arc<ReadyQueue>, Vec<u64>)>,
    wakes: Vec<Wake>,
    /// Signalled once the IDs are published, if room is wanted then
    /// (`ConnCore::mark_room`).
    rooms: Vec<(Arc<ReadyQueue>, Wake)>,
}

impl CoreWakeBatch {
    /// The connection `id` is to be published into `ready`.
    fn list(&mut self, ready: &Arc<ReadyQueue>, id: u64) {
        match &mut self.ready {
            Some((kept, ids)) if Arc::ptr_eq(kept, ready) => ids.push(id),
            // The list kept from an earlier pass holds nothing.
            Some((kept, ids)) if ids.is_empty() => {
                *kept = Arc::clone(ready);
                ids.push(id);
            }
            None => self.ready = Some((Arc::clone(ready), vec![id])),
            Some(_) => {
                let extra = &mut self.extra_ready;
                match extra.iter_mut().find(|(kept, _)| Arc::ptr_eq(kept, ready)) {
                    Some((_, ids)) => ids.push(id),
                    None => extra.push((Arc::clone(ready), vec![id])),
                }
            }
        }
    }
}

thread_local! {
    /// Fast-path flag checked by `ConnCore::mark_active` without touching the
    /// `RefCell` when a pass has at most one ready task or runs unheld.
    static HOLDING_CORE_WAKES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether any publication or wake was buffered into `CORE_WAKES` since
    /// the last flush, letting `flush_core_wakes` skip `RefCell` borrows on
    /// empty flushes (such as pure-TLS or non-publishing turns).
    static HAS_HELD_WAKES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static CORE_WAKES: std::cell::RefCell<CoreWakeBatch> =
        std::cell::RefCell::new(CoreWakeBatch::default());
}

/// Publishes every buffered connection ID into its `ReadyQueue` strictly
/// BEFORE signalling any buffered coordinator `Wake`.
#[inline]
pub(super) fn flush_core_wakes() {
    if !HAS_HELD_WAKES.replace(false) {
        return;
    }
    flush_core_wakes_slow();
}

#[inline(never)]
fn flush_core_wakes_slow() {
    let (extra, wakes, rooms) = CORE_WAKES.with(|cell| {
        let mut batch = cell.borrow_mut();
        // The thread's ready list and its array stay for the next pass:
        // no reference count to take and drop per pass.
        if let Some((ready, ids)) = batch.ready.as_mut() {
            ready.push_batch(ids);
        }
        (
            std::mem::take(&mut batch.extra_ready),
            std::mem::take(&mut batch.wakes),
            std::mem::take(&mut batch.rooms),
        )
    });
    for (ready, mut ids) in extra {
        ready.push_batch(&mut ids);
    }
    for wake in wakes {
        wake.wake();
    }
    for (ready, wake) in rooms {
        if ready.wanted() {
            wake.wake();
        }
    }
}

/// RAII guard for one multi-task threaded reactor `run_ready` pass. Dropping
/// it (at the end of the pass, on a `BURST_TIME`/`TURNS` yield, or during
/// panic unwind) restores the hold flag and flushes every buffered
/// `ReadyQueue` ID before waking each coordinator `Wake`.
pub(super) struct CoreWakeHold {
    outer: bool,
    _not_send: std::marker::PhantomData<*const ()>,
}

#[inline(never)]
pub(super) fn hold_core_wakes() -> CoreWakeHold {
    let outer = HOLDING_CORE_WAKES.replace(true);
    CoreWakeHold {
        outer,
        _not_send: std::marker::PhantomData,
    }
}

#[inline(never)]
fn drop_core_wake_hold(outer: bool) {
    HOLDING_CORE_WAKES.set(outer);
    if !outer {
        flush_core_wakes();
    }
}

impl Drop for CoreWakeHold {
    #[inline]
    fn drop(&mut self) {
        drop_core_wake_hold(self.outer);
    }
}

/// Debug/test invariant check: no hold or buffered coordinator wake may
/// remain active when a reactor enters `wait_with`.
#[cfg(any(test, debug_assertions))]
pub(super) fn has_held_core_wakes() -> bool {
    HOLDING_CORE_WAKES.get()
        || HAS_HELD_WAKES.get()
        || CORE_WAKES.with(|cell| {
            let batch = cell.borrow();
            batch.ready.as_ref().is_some_and(|(_, ids)| !ids.is_empty())
                || !batch.extra_ready.is_empty()
                || !batch.wakes.is_empty()
                || !batch.rooms.is_empty()
        })
}

#[derive(Clone, Copy)]
struct Terminal {
    code: &'static str,
    observed_ns: Option<u64>,
}

/// The owner's handle on a connection's bounded lanes and transport lifecycle.
/// In release builds this is a single 8-byte `Arc<ConnCore>`.
pub struct Connection {
    core: Arc<ConnCore>,
    #[cfg(test)]
    pub incoming: Inbound<Incoming>,
    #[cfg(test)]
    pub outgoing: Outbound,
    #[cfg(test)]
    pub written: Inbound<Written>,
    #[cfg(test)]
    pub wire_progress: Inbound<WireProgress>,
}

/// A handle on a transport's output, for another thread than the
/// coordinator's (`Connection::wire_pause`, tests).
#[cfg(test)]
pub struct WirePause(Arc<ConnCore>);

#[cfg(test)]
impl WirePause {
    /// `Connection::close`, of a plain transport.
    pub fn close(&self) {
        self.0.stop("cancelled");
        self.0.link.notify();
    }

    /// Holds the transport's output, or lets it go
    /// (`Connection::hold_output`).
    pub fn hold_output(&self, hold: bool) {
        self.0.outgoing.lock().unwrap().held = hold.then(HeldOutput::default);
        if !hold {
            self.0.outgoing_pending.store(true, Ordering::Release);
        }
        self.0.link.notify();
    }

    /// The transport's task, once it has ended, waits before it reads
    /// finished: the receiver says it reached the hold, the sender (or its
    /// drop) releases it.
    pub fn hold_finish(
        &self,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        Self::hold(&self.0.finish_hold)
    }

    /// The same of its last reports: it has said what has left.
    pub fn hold_reports(
        &self,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        Self::hold(&self.0.report_hold)
    }

    fn hold(
        at: &Mutex<Option<FinishHold>>,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (reached, at_hold) = std::sync::mpsc::sync_channel(1);
        let (release, held) = std::sync::mpsc::sync_channel(1);
        *at.lock().unwrap() = Some((reached, held));
        (at_hold, release)
    }

    /// Holds the lock of the queue of packets for the coordinator on
    /// another thread until the returned sender sends or is dropped;
    /// returns once the lock is held.
    pub fn hold_incoming_lock(&self) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
        let core = Arc::clone(&self.0);
        let (held, is_held) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let _guard = core.to_core.lock().unwrap();
            held.send(()).unwrap();
            let _ = released.recv();
        });
        is_held.recv().unwrap();
        (release, holder)
    }
}

/// Configures the I/O reactor thread pool size prior to first socket spawn.
pub fn configure_io_threads(threads: usize) {
    reactor::configure_threads(threads);
}

/// Selects the single-owner mode: no reactor thread; the coordinator owns
/// the poll and runs the socket turns. The executable selects it for a
/// plain TCP listener without delivery shards unless the I/O threads are
/// set, and on `--io-threads 0`.
pub fn configure_single_owner() {
    reactor::configure_inline();
}

/// Why the serving mode was chosen, as the readiness line states it.
static IO_MODE_REASON: std::sync::OnceLock<&'static str> = std::sync::OnceLock::new();

/// Records why the serving mode was chosen; the first record holds.
pub fn configure_io_mode_reason(reason: &'static str) {
    let _ = IO_MODE_REASON.set(reason);
}

/// Why the serving mode was chosen: `set` when no reason was recorded (an
/// explicit setting, or a library caller).
#[must_use]
pub fn io_mode_reason() -> &'static str {
    IO_MODE_REASON.get().copied().unwrap_or("set")
}

/// Whether the single-owner mode was selected.
#[must_use]
pub fn single_owner() -> bool {
    reactor::inline_configured()
}

/// The polls of the serving mode chosen: one of the single owner, or one
/// for each reactor thread.
pub(crate) fn polls() -> usize {
    if reactor::inline_configured() {
        1
    } else {
        reactor::threads()
    }
}

pub(crate) use reactor::{
    inline_drive, inline_has_work, inline_pass_start, inline_poll_now, inline_wait, install_inline,
    pause, read_bytes,
};

/// What the connections of the process have carried.
pub(crate) fn carried() -> Traffic {
    Reactors::shared()
        .map(Reactors::traffic)
        .unwrap_or_default()
}

/// Defers the wake-ups of the reactor threads until the guard is dropped.
/// A caller that serves many lanes in one pass pays one wake-up per thread
/// instead of one per lane. A deferred wake-up is late, never lost.
pub(crate) fn hold_wakes() -> Option<reactor::Held<'static>> {
    // The single-owner mode has no reactor thread to wake: the owner takes
    // what the pass queued in its own next transport step.
    if reactor::inline_configured() {
        return None;
    }
    Reactors::shared().ok().map(Reactors::hold)
}

/// Whether Linux/Android edge-triggered `EPOLLRDHUP` + `EPOLLPRI` semantics
/// are available to let plain-TCP tasks rest after a short read without a
/// confirming `EAGAIN` `recv`.
const SHORT_RESTS_SUPPORTED: bool = cfg!(any(target_os = "linux", target_os = "android"));

/// Spawns a plain-TCP connection on the shared reactor pool, whose time is
/// the system's monotonic clock.
///
/// Precondition: `stream` must keep the OS default 1-byte `SO_RCVLOWAT`
/// receive low-water mark; raising `SO_RCVLOWAT` can suppress edge-triggered
/// readiness for arrivals smaller than the watermark.
pub fn spawn(stream: TcpStream) -> io::Result<Connection> {
    let clock = SystemClock::new().map_err(io::Error::other)?;
    spawn_with_clock(stream, Arc::new(BrokerClock::from_ticks(Arc::new(clock))))
}

/// Spawns a plain-TCP connection on the shared reactor pool with a custom
/// `clock`.
///
/// Precondition: `stream` must keep the OS default 1-byte `SO_RCVLOWAT`
/// receive low-water mark.
pub fn spawn_with_clock(stream: TcpStream, clock: Arc<BrokerClock>) -> io::Result<Connection> {
    spawn_with_wake(stream, clock, Wake::new())
}

/// The write timeout of the transports that `open` and `open_on` make: not
/// `SHORT_WRITE_TIMEOUT`, so that a test tells which of the two ended a write.
#[cfg(test)]
const TEST_WRITE_TIMEOUT: Duration = Duration::from_millis(300);

/// `open_with` on the shared reactors (tests).
#[cfg(test)]
fn open(
    stream: TcpStream,
    wake: Wake,
    ready: Option<(Arc<ReadyQueue>, u64)>,
    is_tls: bool,
) -> io::Result<(Arc<ConnCore>, Connection)> {
    open_on(Reactors::shared()?, stream, wake, ready, is_tls)
}

/// `open_with`, its write timeout `TEST_WRITE_TIMEOUT` (tests).
#[cfg(test)]
fn open_on(
    pool: &Reactors,
    stream: TcpStream,
    wake: Wake,
    ready: Option<(Arc<ReadyQueue>, u64)>,
    is_tls: bool,
) -> io::Result<(Arc<ConnCore>, Connection)> {
    let limits = TransportLimits::writing(TEST_WRITE_TIMEOUT);
    let wire = if is_tls { Wire::Tls } else { Wire::Tcp };
    open_with(pool, stream, wake, ready, wire, &limits)
}

/// What stands between the packets of a connection and its socket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wire {
    Tcp,
    /// The frames of WebSocket, on plain TCP.
    WebSocket,
    /// The records of TLS, the frames of WebSocket in them or not.
    Tls,
}

/// The shared core of one connection of `pool` and the socket settings both
/// transports share.
///
/// Preserves caller socket options other than `TCP_NODELAY` and non-blocking
/// mode; callers must leave `SO_RCVLOWAT` at its OS default (1 byte).
fn open_with(
    pool: &Reactors,
    stream: TcpStream,
    wake: Wake,
    ready: Option<(Arc<ReadyQueue>, u64)>,
    wire: Wire,
    limits: &TransportLimits,
) -> io::Result<(Arc<ConnCore>, Connection)> {
    stream.set_nodelay(true)?;
    stream.set_nonblocking(true)?;
    let socket = socket2::SockRef::from(&stream);
    let send_buffer = u32::try_from(socket.send_buffer_size()?).unwrap_or(u32::MAX);
    let link = pool.link(wake.clone());
    let core = ConnCore::new(stream, send_buffer, limits, link, wake, ready, wire);
    let connection = Connection {
        #[cfg(test)]
        incoming: Inbound {
            receiver: InboundRx::Shared(core.clone(), LaneKind::Incoming),
        },
        #[cfg(test)]
        outgoing: Outbound {
            sender: OutboundTx::Shared(core.clone()),
        },
        #[cfg(test)]
        written: Inbound {
            receiver: InboundRx::Shared(core.clone(), LaneKind::Written),
        },
        #[cfg(test)]
        wire_progress: Inbound {
            receiver: InboundRx::Shared(core.clone(), LaneKind::WireProgress),
        },
        core: core.clone(),
    };
    Ok((core, connection))
}

/// `wake` is signalled whenever the task publishes towards the core.
///
/// Precondition: `stream` must keep the OS default 1-byte `SO_RCVLOWAT`
/// receive low-water mark.
///
/// Publicly adopted streams keep confirming `EAGAIN` reads (`short_rests: false`)
/// because a prior owner may have consumed TCP out-of-band data while leaving
/// ordinary bytes queued before the urgent mark, and disable coordinator wake
/// holding (`may_hold_wakes: false`) because `clock` may be caller-supplied.
pub fn spawn_with_wake(
    stream: TcpStream,
    clock: Arc<BrokerClock>,
    wake: Wake,
) -> io::Result<Connection> {
    spawn_with_wake_on(Reactors::shared()?, stream, clock, wake)
}

fn spawn_with_wake_on(
    pool: &Reactors,
    stream: TcpStream,
    clock: Arc<BrokerClock>,
    wake: Wake,
) -> io::Result<Connection> {
    spawn_plain_on_pool(
        pool,
        stream,
        clock,
        wake,
        None,
        false,
        false,
        TransportLimits::DEFAULT,
        Plain,
    )
}

/// Spawns a freshly broker-accepted plain-TCP connection on the shared reactor
/// pool. `system_clock` is `true` only when the broker proved `clock` is the
/// host `SystemClock` (never a caller-supplied `SessionClock`).
pub(crate) fn spawn_with_ready(
    stream: TcpStream,
    clock: Arc<BrokerClock>,
    wake: Wake,
    ready: (Arc<ReadyQueue>, u64),
    system_clock: bool,
    limits: TransportLimits,
) -> io::Result<Connection> {
    spawn_plain_on_pool(
        Reactors::shared()?,
        stream,
        clock,
        wake,
        Some(ready),
        SHORT_RESTS_SUPPORTED,
        system_clock,
        limits,
        Plain,
    )
}

/// `spawn_with_ready` for a listener whose clients speak MQTT over WebSocket,
/// as `settings` says.
pub(crate) fn spawn_websocket(
    stream: TcpStream,
    clock: Arc<BrokerClock>,
    wake: Wake,
    ready: (Arc<ReadyQueue>, u64),
    system_clock: bool,
    limits: TransportLimits,
    settings: Arc<WebSocket>,
) -> io::Result<Connection> {
    spawn_plain_on_pool(
        Reactors::shared()?,
        stream,
        clock,
        wake,
        Some(ready),
        SHORT_RESTS_SUPPORTED,
        system_clock,
        limits,
        ws::Framed::new(settings),
    )
}

/// `spawn_with_ready` on `pool` (tests): a test that stops the task in a
/// hook stops a thread of a pool of its own, not one another test's
/// connections share.
#[cfg(test)]
pub(crate) fn spawn_with_ready_on(
    pool: &Reactors,
    stream: TcpStream,
    clock: Arc<BrokerClock>,
    wake: Wake,
    ready: (Arc<ReadyQueue>, u64),
    system_clock: bool,
) -> io::Result<Connection> {
    spawn_plain_on_pool(
        pool,
        stream,
        clock,
        wake,
        Some(ready),
        SHORT_RESTS_SUPPORTED,
        system_clock,
        TransportLimits::DEFAULT,
        Plain,
    )
}

#[allow(clippy::too_many_arguments)]
fn spawn_plain_on_pool<F: Framing>(
    pool: &Reactors,
    stream: TcpStream,
    clock: Arc<BrokerClock>,
    wake: Wake,
    ready: Option<(Arc<ReadyQueue>, u64)>,
    short_rests: bool,
    may_hold_wakes: bool,
    limits: TransportLimits,
    framing: F,
) -> io::Result<Connection> {
    let (core, connection) = open_with(pool, stream, wake, ready, F::WIRE, &limits)?;
    let task = Task {
        core: core.clone(),
        framing,
        clock,
        leftover: None,
        parser: Parser::with_partial_timeout(limits.partial_packet),
        stalled: None,
        active: None,
        read_owed: true,
        short_rests,
        may_hold_wakes,
        watermark: Watermark::default(),
        #[cfg(test)]
        paused: None,
    };
    pool.register(&core.link, Box::new(task));
    Ok(connection)
}

/// A connection a TLS listener accepted: it waits for its client, then for
/// one of the places of `listener`, before it has a TLS state (`arrival`).
pub(crate) fn spawn_tls(
    stream: TcpStream,
    listener: SecureListener,
    wake: Wake,
    ready: Option<(Arc<ReadyQueue>, u64)>,
) -> io::Result<Connection> {
    spawn_tls_on(Reactors::shared()?, stream, listener, wake, ready)
}

/// `spawn_tls` on `pool`: a test that stops the task in a hook stops a thread
/// of a pool of its own, not one another test's connections share.
pub(crate) fn spawn_tls_on(
    pool: &Reactors,
    stream: TcpStream,
    listener: SecureListener,
    wake: Wake,
    ready: Option<(Arc<ReadyQueue>, u64)>,
) -> io::Result<Connection> {
    let (core, connection) = open_with(pool, stream, wake, ready, Wire::Tls, &listener.limits)?;
    let task: Box<dyn Driven> = match listener.websocket.clone() {
        Some(settings) => arrival::driven(core.clone(), listener, ws::Framed::new(settings)),
        None => arrival::driven(core.clone(), listener, Plain),
    };
    pool.register(&core.link, task);
    Ok(connection)
}

impl Connection {
    /// `recv` calls the transport made on this socket so far.
    #[cfg(test)]
    pub(crate) fn socket_reads(&self) -> usize {
        self.core.socket_reads.load(Ordering::Relaxed)
    }

    /// Whether nothing was ever handed to this transport for writing: no
    /// frame queued and none taken by the reactor.
    #[cfg(test)]
    pub(crate) fn outgoing_untouched(&self) -> bool {
        let outgoing = self.core.outgoing.lock().unwrap();
        outgoing.queue.is_empty() && outgoing.sent_seen == 0
    }

    /// Packets the transport has queued for the coordinator.
    #[cfg(test)]
    pub(crate) fn queued_incoming(&self) -> usize {
        self.core.to_core.lock().unwrap().incoming.len()
    }

    /// What the transport has queued for the coordinator, read under one
    /// hold of its lock and nothing taken: the first byte of each packet
    /// and the byte count of each completed write receipt (started,
    /// unstarted and failed writes are not among them), each in order, and
    /// whether it has ended its input: the peer's end of input is queued
    /// (`Incoming::InputEnded`, the transport still writes) or the task has
    /// ended its publications. No packet can be queued any more. Read
    /// together, a fact queued just before the end is never taken for
    /// absent beside that end.
    #[cfg(test)]
    pub(crate) fn queued_for_core(&self) -> (Vec<u8>, Vec<usize>, bool) {
        let state = self.core.to_core.lock().unwrap();
        let packets = state
            .incoming
            .iter()
            .filter_map(|incoming| match incoming {
                Incoming::Packet { first, .. } => Some(*first),
                _ => None,
            })
            .collect();
        let writes = state
            .written
            .iter()
            .filter_map(|written| match written {
                Written::Complete { bytes, .. } => Some(*bytes),
                _ => None,
            })
            .collect();
        let ended = state.alive & (ALIVE_IN_TX | ALIVE_WRITTEN_TX) == 0
            || state
                .incoming
                .iter()
                .any(|incoming| matches!(incoming, Incoming::InputEnded { .. }));
        (packets, writes, ended)
    }

    /// The acknowledgements this transport routed to its shard and the
    /// shard has not taken.
    #[cfg(test)]
    pub(crate) fn pending_shard_acks(&self) -> usize {
        self.core
            .shard_route
            .get()
            .map_or(0, |route| route.acks.pending.load(Ordering::Acquire))
    }

    /// Waits, at most `patience`, until this transport rests or has
    /// ended: no run of its task asked for, queued or in progress, the
    /// last one ended idle, and no frame waits in its output queue unless
    /// a test holds it there; or its task finished and its reactor
    /// signalled the core after it, the last thing it does for the task
    /// (`finished` alone is set before that signal). It asks nothing of
    /// the reactor, drains no lane and wakes nobody: a frame left queued
    /// with no run asked for keeps it from resting, as it keeps the peer
    /// from reading it.
    #[cfg(test)]
    pub(crate) fn settle_for_test(&self, patience: Duration) -> Result<(), String> {
        let started = Instant::now();
        loop {
            if self.core.link.ended_for_test() {
                return Ok(());
            }
            if self.core.link.rests() {
                let outgoing = self.core.outgoing.lock().unwrap();
                if outgoing.queue.is_empty() || outgoing.held.is_some() {
                    return Ok(());
                }
            }
            if started.elapsed() > patience {
                let queued = self.core.outgoing.lock().unwrap().queue.len();
                return Err(format!(
                    "the transport did not rest within {patience:?} ({queued} frames queued)"
                ));
            }
            std::thread::sleep(Duration::from_micros(100));
        }
    }

    /// Holds this transport's reading of its socket while `hold`: what the
    /// peer sends stays in the kernel. Released, the task is asked to run,
    /// as the readiness it did not serve would run it.
    #[cfg(test)]
    pub(crate) fn hold_input_for_test(&self, hold: bool) {
        self.core.input_held.store(hold, Ordering::SeqCst);
        if !hold {
            self.core.link.notify();
        }
    }

    /// Publishes `written` to the coordinator as the transport publishes a
    /// write receipt: queued, the lane marked pending, the connection
    /// marked ready and the coordinator signalled.
    #[cfg(test)]
    pub(crate) fn publish_written_for_test(&self, written: Written) {
        self.core.to_core.lock().unwrap().written.push_back(written);
        self.core.written_pending.store(true, Ordering::Release);
        self.core.mark_active();
    }

    /// The next `count` socket writes of this transport fail with
    /// `Interrupted`, writing nothing.
    #[cfg(test)]
    pub(crate) fn interrupt_writes(&self, count: usize) {
        self.core.interrupted_writes.store(count, Ordering::SeqCst);
    }

    /// Runs `hook` at each socket write interrupted by `interrupt_writes`.
    #[cfg(test)]
    pub(crate) fn on_interrupted_write(&self, hook: impl Fn() + Send + 'static) {
        *self.core.on_interrupted_write.lock().unwrap() = Some(Box::new(hook));
    }

    /// Scripts the next socket writes of this transport, after those
    /// `interrupt_writes` interrupts.
    #[cfg(test)]
    pub(crate) fn script_writes(&self, writes: &[ScriptedWrite]) {
        self.core
            .scripted_writes
            .lock()
            .unwrap()
            .extend(writes.iter().copied());
    }

    /// Socket writes this transport attempted so far.
    #[cfg(test)]
    pub(crate) fn socket_writes(&self) -> usize {
        self.core.socket_writes.load(Ordering::SeqCst)
    }

    /// The readings the time of this transport's writes takes from now on,
    /// in order, the last one staying; none: the monotonic clock.
    #[cfg(test)]
    pub(crate) fn set_write_clock(&self, readings: &[Instant]) {
        *self.core.write_clock.lock().unwrap() = readings.iter().copied().collect();
    }

    /// Runs `hook` once on the transport's thread, in its next plain input
    /// turn that frames a packet, after the turn's reads and before the
    /// packet is recorded heard.
    #[cfg(test)]
    pub(crate) fn before_heard(&self, hook: impl FnOnce() + Send + 'static) {
        *self.core.before_heard.lock().unwrap() = Some(Box::new(hook));
    }

    /// Runs `hook` once on the transport's thread, at the end of its next
    /// TLS input turn that may read, or at the end of the handshake turn that
    /// completes the handshake; on a plain transport, at the end of its next
    /// input turn that frames a packet. In both, after the record, and before
    /// what the turn framed is offered to the coordinator's input lane:
    /// `reading` is still set.
    #[cfg(test)]
    pub(crate) fn after_read_turn(&self, hook: impl FnOnce() + Send + 'static) {
        *self.core.after_read_turn.lock().unwrap() = Some(Box::new(hook));
    }

    /// Scripts the next peeks of this transport's socket
    /// (`Connection::may_have_heard_since`): each fails with its kind.
    #[cfg(test)]
    pub(crate) fn script_peeks(&self, peeks: &[io::ErrorKind]) {
        self.core
            .scripted_peeks
            .lock()
            .unwrap()
            .extend(peeks.iter().copied());
    }

    /// Scripts the next TLS `recv` calls of this transport.
    #[cfg(test)]
    pub(crate) fn script_reads(&self, reads: &[ScriptedRead]) {
        self.core
            .scripted_reads
            .lock()
            .unwrap()
            .extend(reads.iter().copied());
    }

    #[inline]
    pub fn is_tls(&self) -> bool {
        self.core.principal.is_some()
    }

    #[inline]
    pub fn principal(&self) -> Option<Principal> {
        self.core.principal.as_deref()?.get().copied()
    }

    /// Consumes and reports whether the transport task published any new
    /// incoming packet, write receipt, wire progress, or terminal state since
    /// the last check.
    #[inline]
    pub fn take_activity(&self) -> bool {
        let active = take_activity_flag(&self.core.activity);
        active || self.has_pending()
    }

    #[cfg(test)]
    pub(crate) fn uses_std_channel(&self) -> bool {
        matches!(self.incoming.receiver, InboundRx::Std(_))
            || matches!(self.written.receiver, InboundRx::Std(_))
            || matches!(self.wire_progress.receiver, InboundRx::Std(_))
    }

    /// The capacities of its incoming, written and outgoing queues
    /// (tests).
    #[cfg(test)]
    pub(crate) fn queue_capacities(&self) -> [usize; 3] {
        let state = self.core.to_core.lock().unwrap();
        let out = self.core.outgoing.lock().unwrap();
        [
            state.incoming.capacity(),
            state.written.capacity(),
            out.queue.capacity(),
        ]
    }

    /// The write receipts its task published so far.
    #[cfg(test)]
    pub(crate) fn written_published(&self) -> usize {
        self.core.to_core.lock().unwrap().written_published
    }

    /// The packets its task framed that wait for the coordinator.
    #[cfg(test)]
    pub(crate) fn framed_waiting(&self) -> usize {
        self.core
            .to_core
            .lock()
            .map_or(0, |state| state.incoming.len())
    }

    #[inline]
    pub fn has_pending_incoming(&self) -> bool {
        #[cfg(test)]
        {
            self.incoming.has_pending()
        }
        #[cfg(not(test))]
        {
            self.core.has_pending_incoming()
        }
    }

    /// `Effect::AwaitOutput`: the core waits for `point`. Returns how far the
    /// output has got with the live messages if it is there already; else
    /// `output_passed` says it, once.
    pub(crate) fn await_output(&self, point: OutputMark) -> Option<OutputMark> {
        self.core.output.ask(point)
    }

    /// How far the output has got, once it has reached the point that the core
    /// waited for.
    #[inline]
    pub(crate) fn output_passed(&self) -> Option<OutputMark> {
        self.core.output.passed()
    }

    /// How far the output has got with the live messages.
    pub(crate) fn live_gone(&self) -> OutputMark {
        self.core.output.gone()
    }

    #[inline]
    pub fn has_pending_written(&self) -> bool {
        #[cfg(test)]
        {
            self.written.has_pending()
        }
        #[cfg(not(test))]
        {
            self.core.has_pending_written()
        }
    }

    #[inline]
    pub fn has_pending_wire_progress(&self) -> bool {
        #[cfg(test)]
        {
            self.wire_progress.has_pending()
        }
        #[cfg(not(test))]
        {
            self.core.has_pending_wire_progress()
        }
    }

    #[inline]
    pub fn has_pending(&self) -> bool {
        self.has_pending_incoming()
            || self.has_pending_written()
            || self.has_pending_wire_progress()
    }

    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    #[inline]
    pub fn try_send_outgoing(&self, frame: Write) -> Result<(), TrySendError<Write>> {
        #[cfg(test)]
        {
            self.outgoing.try_send(frame)
        }
        #[cfg(not(test))]
        {
            self.core.try_send_outgoing(frame)
        }
    }

    /// Begins the closing flush (`ConnCore::arm_flush`): the target, every
    /// frame admitted so far, and the watermark read after it is armed.
    pub fn arm_flush(&self) -> (u64, u64) {
        self.core.arm_flush()
    }

    /// How far the output of this connection has gone. Two readings say what
    /// the peer took between them, and whether a frame queued at the first
    /// has not left.
    pub(crate) fn output_progress(&self) -> OutputProgress {
        self.core.output_progress()
    }

    /// The task tries the write that waits once more, whether the system says
    /// that the socket takes bytes again or not.
    pub(crate) fn try_output(&self) {
        self.core.link.notify();
    }

    /// Others need the room this connection holds. Its task tries the write
    /// that waits once more, then ends (`write_room_needed`) unless its first
    /// `queued` frames have left or the socket has taken `taken` bytes in all.
    /// A TLS client gets no alert, which a frame cut short forbids.
    pub(crate) fn end_for_room(&self, queued: u64, taken: u64) {
        self.core.end_for_room(queued, taken);
    }

    /// A test's schedule: a closing flush of this transport is armed only
    /// once its task wrote every frame admitted before it.
    #[cfg(test)]
    pub fn write_before_arm(&self, first: bool) {
        self.core.written_before_arm.store(first, Ordering::Release);
    }

    /// Whether every frame up to `target` finished on the wire and its
    /// receipt is in its owner's lane (the watermark).
    #[inline]
    pub fn flush_complete(&self, target: u64) -> bool {
        self.core.published_seq.load(Ordering::Acquire) >= target
    }

    /// Records a SUBSCRIBE read on this connection: frames of a delivery
    /// shard wait until its SUBACK is queued by `try_send_suback`.
    pub fn owe_suback(&self) {
        self.core.owe_suback();
    }

    /// Queues the SUBACK of a SUBSCRIBE recorded by `owe_suback`.
    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    pub fn try_send_suback(&self, frame: Write) -> Result<(), TrySendError<Write>> {
        #[cfg(test)]
        if let OutboundTx::Std(_) = &self.outgoing.sender {
            return self.outgoing.try_send(frame);
        }
        self.core.try_send(frame, Producer::CoordinatorSuback)
    }

    #[inline]
    pub fn drain_incoming(&self, out: &mut VecDeque<Incoming>, limit: usize) -> DrainStatus {
        #[cfg(test)]
        {
            match &self.incoming.receiver {
                InboundRx::Shared(core, _) => core.drain_incoming(out, limit, false),
                InboundRx::Std(rx) => {
                    // For test-injected std channels, drain one item at a time so
                    // backpressure/pending tests never over-read past a barrier.
                    let cap = limit.min(1);
                    if cap == 0 {
                        return DrainStatus::Empty;
                    }
                    match rx.try_recv() {
                        Ok(item) => {
                            out.push_back(item);
                            DrainStatus::More
                        }
                        Err(TryRecvError::Empty) => DrainStatus::Empty,
                        Err(TryRecvError::Disconnected) => DrainStatus::Disconnected,
                    }
                }
            }
        }
        #[cfg(not(test))]
        {
            self.core.drain_incoming(out, limit, false)
        }
    }

    #[inline]
    pub(super) fn incoming_batch(&self) -> Option<IncomingBatch> {
        #[cfg(test)]
        if matches!(self.incoming.receiver, InboundRx::Std(_)) {
            return None;
        }
        Some(IncomingBatch {
            core: Arc::clone(&self.core),
            taken: 0,
        })
    }

    #[inline]
    pub fn drain_written(&self, out: &mut Vec<Written>, limit: usize) -> DrainStatus {
        #[cfg(test)]
        {
            match &self.written.receiver {
                InboundRx::Shared(core, _) => core.drain_written(out, limit),
                InboundRx::Std(rx) => {
                    let mut taken = 0;
                    while taken < limit {
                        match rx.try_recv() {
                            Ok(item) => {
                                out.push(item);
                                taken += 1;
                            }
                            Err(TryRecvError::Empty) => return DrainStatus::Empty,
                            Err(TryRecvError::Disconnected) => {
                                return if taken > 0 {
                                    DrainStatus::More
                                } else {
                                    DrainStatus::Disconnected
                                };
                            }
                        }
                    }
                    DrainStatus::More
                }
            }
        }
        #[cfg(not(test))]
        {
            self.core.drain_written(out, limit)
        }
    }

    #[inline]
    pub fn drain_wire_progress(&self, out: &mut Vec<WireProgress>, limit: usize) {
        #[cfg(test)]
        {
            match &self.wire_progress.receiver {
                InboundRx::Shared(core, _) => core.drain_wire_progress(out, limit),
                InboundRx::Std(rx) => {
                    for _ in 0..limit {
                        match rx.try_recv() {
                            Ok(item) => out.push(item),
                            Err(_) => break,
                        }
                    }
                }
            }
        }
        #[cfg(not(test))]
        {
            self.core.drain_wire_progress(out, limit);
        }
    }

    /// Releases the backing arrays of the empty queues above their idle
    /// capacity; returns their bytes.
    #[inline]
    pub fn shrink_idle_queues(&self) -> usize {
        self.core.shrink_idle_queues()
    }

    /// Whether a queue of this connection grew above its idle capacity
    /// since its last shrink: only then is a shrink owed.
    #[inline]
    pub fn queues_grown(&self) -> bool {
        self.core.grown.load(Ordering::Acquire)
    }

    /// Re-arms the activity flag when the core could not drain a lane fully
    /// (for example due to ordinary-input backpressure).
    #[inline]
    pub fn mark_activity(&self) {
        if !self.core.activity.load(Ordering::SeqCst)
            && !self.core.activity.swap(true, Ordering::SeqCst)
            && let Some((ready, id)) = &self.core.ready
        {
            ready.push(*id);
        }
    }

    /// Keep real frames in this connection's output FIFO until the test
    /// releases them. A blocked reader then does not depend on TCP buffers.
    #[cfg(test)]
    pub fn hold_output(&self, hold: bool) {
        self.core.outgoing.lock().unwrap().held = hold.then(HeldOutput::default);
        if !hold {
            self.core.outgoing_pending.store(true, Ordering::Release);
        }
        self.core.link.notify();
    }

    #[cfg(test)]
    pub fn held_output_refusal(&self) -> Option<(u8, LogicalOwnerId)> {
        self.core.outgoing.lock().unwrap().held.as_ref()?.refused
    }

    /// Whether a SUBACK waits for room in the output queue.
    #[cfg(test)]
    pub fn suback_refused(&self) -> bool {
        self.core.outgoing.lock().unwrap().suback_refused
    }

    /// The first byte of each frame waiting in the output queue, in order.
    #[cfg(test)]
    pub fn queued_first_bytes(&self) -> Vec<u8> {
        let state = self.core.outgoing.lock().unwrap();
        state
            .queue
            .iter()
            .filter_map(|frame| frame.bytes.first().copied())
            .collect()
    }

    /// The payload of each frame waiting in the output queue, in order.
    #[cfg(test)]
    pub fn queued_payloads(&self) -> Vec<Vec<u8>> {
        let state = self.core.outgoing.lock().unwrap();
        state
            .queue
            .iter()
            .map(|frame| {
                frame
                    .payload
                    .as_ref()
                    .map_or_else(Vec::new, |p| p.as_slice().to_vec())
            })
            .collect()
    }

    /// A handle on this transport's output, for another thread (tests).
    #[cfg(test)]
    pub fn wire_pause(&self) -> WirePause {
        WirePause(self.core.clone())
    }

    #[cfg(test)]
    pub fn pause_wire_progress(&self, pause: bool) {
        self.core.pause_progress.store(pause, Ordering::Release);
        if !pause {
            self.core.link.notify();
        }
    }

    #[cfg(test)]
    pub fn wire_progress_is_waiting(&self) -> bool {
        self.core.progress_waiting.load(Ordering::Acquire)
    }

    /// Records `at` as the instant the transport heard its last packet,
    /// as a read does, and publishes nothing to the coordinator: an
    /// acknowledgement read without credit and parked in the task
    /// (`ConnCore::park_unpaid_ack`). Tests.
    #[cfg(test)]
    pub fn heard_at(&self, at: Instant) {
        let since =
            u64::try_from(at.saturating_duration_since(epoch()).as_nanos()).unwrap_or(u64::MAX - 1);
        self.core.heard.store(since + 1, Ordering::Relaxed);
    }

    /// A mark of what the transport has heard: it changes whenever the
    /// transport hears a packet (`last_heard`), whether or not anything
    /// is published to the coordinator. One load.
    #[inline]
    pub fn heard_mark(&self) -> u64 {
        self.core.heard.load(Ordering::Relaxed)
    }

    /// When the transport received its last complete packet, whether or
    /// not the core has taken it. Keep Alive runs from this instant: what
    /// the peer sent counts when the broker hears it, and a packet the
    /// broker holds does not stop the clock.
    #[inline]
    pub fn last_heard(&self) -> Option<Instant> {
        instant_of(self.core.heard.load(Ordering::Relaxed))
    }

    /// Whether the transport may have heard the peer since `mark`, a
    /// `heard_mark` read before: the peer's socket holds bytes the
    /// transport has not read (one non-blocking peek; the transport is then
    /// asked to run), an input turn is between a read and the record of
    /// what it framed, or a packet was recorded heard since `mark`. Keep
    /// Alive is judged only when none holds: a broker that stalled hears
    /// what arrived in time before it judges the peer silent, including
    /// bytes its transport, running on another thread, has just taken
    /// from the socket. Packets already framed count from the instant they
    /// were read (`last_heard`), taken by the core or not.
    ///
    /// The order makes the answer exact: bytes taken from the socket
    /// before the peek were taken by a turn that had set `reading`, and
    /// clears it only after its record in `heard`. A peek proves the
    /// socket empty only when it finds no byte (`peeked_or_heard_since`).
    pub fn may_have_heard_since(&self, mark: u64) -> bool {
        peeked_or_heard_since(
            || self.core.peek(),
            || self.core.link.notify(),
            &self.core.reading,
            &self.core.heard,
            mark,
        )
    }

    /// Whether something that the peer sent may still be on its way to the lane:
    /// in the socket, in the hands of the transport, or kept behind a full lane.
    /// A take-over is decided when nothing is. Keep Alive asks less: a packet
    /// kept behind the lane was heard, and its client may be silent since.
    pub fn may_hold_input(&self) -> bool {
        self.may_have_heard_since(self.heard_mark()) || self.leaves_unread()
    }

    /// Whether the transport leaves unread what the peer sends, for want of
    /// room. With bytes that wait (`may_have_heard_since`),
    /// the peer has spoken and the broker has not listened.
    pub fn leaves_unread(&self) -> bool {
        self.core.input_unread()
    }

    /// Whether the connection says that it ends, in bytes of its own: the
    /// close_notify alert of TLS (RFC 8446 §6.1), the Close of WebSocket
    /// (RFC 6455, section 7.1.1).
    #[inline]
    pub fn says_end(&self) -> bool {
        self.core.says_end
    }

    /// Ends the connection. The task of one that has nothing to say is stopped
    /// here: its socket is shut on this thread. The task of another owns what
    /// makes its last bytes (`says_end`), so it is only cancelled here: it
    /// sends them, shuts the socket and records the reason on its own thread
    /// when it ends. The owner of such a connection waits for `is_finished`
    /// before it treats the socket as shut.
    pub fn close(&self) {
        if self.says_end() {
            self.core.cancelled.store(true, Ordering::Release);
        } else {
            self.core.stop("cancelled");
        }
        self.core.link.notify();
    }

    /// The task published its terminal facts and left its reactor.
    #[inline]
    pub fn is_finished(&self) -> bool {
        #[cfg(test)]
        if self.core.planted_finished_early.load(Ordering::Relaxed) && self.core.is_closing() {
            return true;
        }
        self.core.link.is_finished()
    }

    /// Returns false while the task runs. Nothing is left to reap after it.
    #[inline]
    pub fn join_finished(&mut self) -> bool {
        self.is_finished()
    }

    /// Whether the peer ended its input while the transport still writes:
    /// what it sent is all in the lane towards the core.
    pub fn input_ended(&self) -> bool {
        self.core.input_ended.load(Ordering::Acquire)
    }

    /// Whether the output queue refused a frame of the core for want of
    /// room and has written none since (the flag that wakes the core).
    #[inline]
    pub fn output_refused(&self) -> bool {
        #[cfg(test)]
        if let OutboundTx::Std(_) = &self.outgoing.sender {
            return false;
        }
        self.core.coordinator_waiter.load(Ordering::Acquire)
    }

    /// Whether its packets count in the room of those that arrive, until the
    /// core gives their bytes back (`settle_input`).
    #[inline]
    pub fn counts_input(&self) -> bool {
        #[cfg(test)]
        if self.uses_std_channel() {
            return false;
        }
        self.core.counts_input()
    }

    /// The bytes that it holds of the packets that arrive.
    #[cfg(test)]
    pub(crate) fn held_input(&self) -> usize {
        room::Holder::held(&*self.core).all()
    }

    /// Those of them that are of whole packets, which the core has not admitted.
    #[cfg(test)]
    pub(crate) fn whole_input(&self) -> usize {
        room::Holder::held(&*self.core).whole
    }

    /// `ConnCore::open_input`.
    pub fn open_input(&self, own: u32) {
        self.core.open_input(own);
    }

    /// `ConnCore::settle_input`.
    #[cfg(test)]
    pub(crate) fn settle_input(&self, bytes: u32, owed: Owes) {
        self.core.settle_input(bytes, owed);
    }

    /// `ConnCore::settle_answers`.
    #[inline]
    pub(crate) fn settle_answers(&self, bytes: i32, unread: u32, owed: Owes) {
        self.core.settle_answers(bytes, unread, owed);
    }

    /// The frames the output queue can take now, read under its lock;
    /// `None` for a test's own channel, whose room is not known.
    pub fn output_room(&self) -> Option<usize> {
        #[cfg(test)]
        if let OutboundTx::Std(_) = &self.outgoing.sender {
            return None;
        }
        self.core
            .outgoing
            .lock()
            .ok()
            .map(|state| OUTPUT_SLOTS.saturating_sub(state.queue.len()))
    }

    pub fn terminal_reason(&self) -> Option<&'static str> {
        self.core
            .to_core
            .lock()
            .ok()
            .and_then(|state| state.terminal)
            .map(|end| end.code)
    }

    pub fn terminal_observed_ns(&self) -> Option<u64> {
        #[cfg(feature = "model-trace")]
        self.core.trace_removed();
        self.core
            .to_core
            .lock()
            .ok()
            .and_then(|state| state.terminal)?
            .observed_ns
    }

    #[inline]
    pub fn send_buffer_bytes(&self) -> usize {
        self.core.send_buffer as usize
    }

    /// Returns a cloneable write-only handle for a resident `DeliveryShard`.
    #[inline]
    pub fn outgoing_handle(&self) -> OutgoingHandle {
        OutgoingHandle {
            core: self.core.clone(),
        }
    }

    /// The client no longer reads: the delivery shard of its session, which
    /// still knows the connection, is to take no stored message for it.
    pub fn mark_leaving(&self) {
        self.core.mark_leaving();
    }

    /// `mark_leaving` was said.
    pub fn is_leaving(&self) -> bool {
        self.core.is_leaving()
    }

    /// Marks the connection closing so routed delivery shards stop enqueueing
    /// frames while the coordinator flushes a terminal DISCONNECT (D7).
    #[inline]
    pub fn mark_closing(&self) {
        self.core.mark_closing();
    }

    /// Installs the direct I/O route for this connection once `CONNACK` has
    /// been queued so subscriber ACKs and shard-owned `Written` receipts bypass
    /// the Coordinator thread.
    /// Installs the route of this connection to its shard. A connection
    /// has one route: false when one was installed already, which is kept.
    #[must_use]
    pub fn install_shard_route(&self, route: ShardIoRoute) -> bool {
        if self.core.shard_route.set(Box::new(route)).is_err() {
            return false;
        }
        self.core.shard_route_active.store(true, Ordering::Release);
        true
    }
}

#[inline]
fn written_effect(written: &Written) -> Option<EffectId> {
    written.correlation().map(|(effect, _)| effect)
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.close();
        self.core.drop_input();
        #[cfg(not(test))]
        {
            if let Ok(mut state) = self.core.to_core.lock() {
                state.alive &= !(ALIVE_IN_RX | ALIVE_WRITTEN_RX | ALIVE_PROG_RX);
            }
            if let Ok(mut out) = self.core.outgoing.lock() {
                out.tx_alive = false;
                self.core.outgoing_pending.store(true, Ordering::Release);
            }
            self.core.link.notify();
        }
    }
}

/// One instant all the transports of the process count from.
fn epoch() -> Instant {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    *EPOCH.get_or_init(Instant::now)
}

#[inline]
fn record_heard(core: &ConnCore) {
    store_heard(&core.heard, epoch_mark() - 1);
}

/// This instant: its nanoseconds after `epoch`, and one, since 0 is none.
fn epoch_mark() -> u64 {
    u64::try_from(epoch().elapsed().as_nanos()).unwrap_or(u64::MAX - 1) + 1
}

/// The instant of `mark`, if it is one.
fn instant_of(mark: u64) -> Option<Instant> {
    epoch().checked_add(Duration::from_nanos(mark.checked_sub(1)?))
}

/// Records in `heard` a packet heard `since` nanoseconds after `epoch`:
/// `since + 1`, or the previous mark + 1 when that is larger, so that the
/// mark changes at every record (`Connection::heard_mark`), two records in
/// one tick of the clock among them. The load and the store are not one
/// atomic step: the transport's input turn is the only writer outside
/// the tests' `Connection::heard_at` (`ConnCore::record_read` is called only
/// from the input turns of `Task` and `tls::Task`, which hold their task by
/// `&mut self`).
///
/// Relaxed is enough: the record is sequenced before the turn's clear of
/// `reading` (`Release`), and the coordinator reads `heard` after a load of
/// `reading` (`reading_or_heard_since`) that sees either that clear, which
/// orders the record before its read of `heard`, or a set, which defers
/// the judgment without reading `heard`. A record of its own publishes no
/// other data: Release here and Acquire in `heard_mark` would order
/// nothing the coordinator reads (the Loom harnesses of `net::loom_tests`
/// pass with this store and the coordinator's loads of `heard` all
/// Relaxed, and fail once the clear or the load of `reading` is).
#[inline]
fn store_heard(heard: &crate::sync::AtomicU64, since: u64) {
    let next = (since + 1).max(heard.load(Ordering::Relaxed).saturating_add(1));
    heard.store(next, Ordering::Relaxed);
}

/// What `Connection::may_have_heard_since` answers once its peek found the
/// socket empty: a turn that took bytes before the peek set `reading`
/// before its read and clears it only after its record, so either the
/// load sees it reading, or it sees the clear (`Release`, read here with
/// at least Acquire), and with it the record.
#[inline]
fn reading_or_heard_since(
    reading: &crate::sync::AtomicU8,
    heard: &crate::sync::AtomicU64,
    mark: u64,
) -> bool {
    reading.load(Ordering::SeqCst) != NOT_READING || heard.load(Ordering::Acquire) != mark
}

/// Whether a turn may have taken bytes that `heard` does not say yet. For a look at the
/// socket that finds its window open: if a turn has opened it, the load sees that turn,
/// or its end, and with it the record.
#[inline]
fn turn_under_way(reading: &crate::sync::AtomicU8) -> bool {
    reading.load(Ordering::SeqCst) == READING
}

/// The peeks of a socket `peeked_or_heard_since` makes while each is
/// interrupted, before it answers that the peer may have been heard.
const PEEK_ATTEMPTS: u32 = 4;

/// What `Connection::may_have_heard_since` answers after its `peek` of the
/// socket. A byte found, the peer may have been heard, and `notify` asks
/// the transport to run. A peek interrupted by a signal (`Interrupted`)
/// says nothing of the socket: it is peeked again, and after
/// `PEEK_ATTEMPTS` interrupted peeks the answer is that the peer may have
/// been heard, the transport asked to run, as for a byte found (the
/// deferral's grace bounds the wait). Any other answer of the peek is the
/// socket found empty: "would block", the end of the peer's input (no
/// byte), or the socket's error (reset, not connected), which the kernel
/// reports only when the receive queue holds no byte, and which the
/// transport reports itself. The answer is then `reading_or_heard_since`.
#[inline]
fn peeked_or_heard_since(
    mut peek: impl FnMut() -> io::Result<usize>,
    notify: impl FnOnce(),
    reading: &crate::sync::AtomicU8,
    heard: &crate::sync::AtomicU64,
    mark: u64,
) -> bool {
    let mut attempts = 1;
    let held = loop {
        match peek() {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                if attempts == PEEK_ATTEMPTS {
                    break true;
                }
                attempts += 1;
            }
            peeked => break matches!(peeked, Ok(count) if count > 0),
        }
    };
    if held {
        notify();
        return true;
    }
    reading_or_heard_since(reading, heard, mark)
}

/// Whether a retryable read error proves the socket drained (EAGAIN).
fn clears_read_debt(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::WouldBlock
}

fn retryable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut | io::ErrorKind::Interrupted
    )
}

pub(super) enum Report {
    Written(Written),
    /// `WriteReport::Room`.
    Room(Written),
    Progress(WireProgress),
}

/// Cold backpressure state for a transport task, allocated only when a lane
/// towards the core refuses an item or an acknowledgement waits for the
/// shard's credit. Idle and steady-state tasks keep `None`.
#[derive(Default)]
pub(super) struct StalledState {
    pub(super) held: VecDeque<Incoming>,
    pub(super) reports: VecDeque<Report>,
    pub(super) stalled_since: Option<Instant>,
    /// An acknowledgement for the shard read without credit
    /// (`ConnCore::plan_read`). Nothing is read after it until it is sent.
    pub(super) unpaid_ack: Option<Incoming>,
}

/// When the receipts that the core has not taken since `since` are given up.
fn given_up_at(since: Instant) -> Instant {
    crate::gaps::judged_at(since, since + RESULT_WAIT)
}

impl StalledState {
    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.held.is_empty() && self.reports.is_empty() && self.unpaid_ack.is_none()
    }

    /// The instant at which `ConnCore::flush_reports` gives up the refused
    /// receipts, if some wait.
    #[inline]
    fn reports_deadline(&self) -> Option<Instant> {
        if self.reports.is_empty() {
            return None;
        }
        self.stalled_since.map(given_up_at)
    }

    /// Whether the next input turn reaches the parser: no packet waits for
    /// room in the lane towards the core (`ConnCore::consumed` runs the
    /// task) and no acknowledgement for credit (its return runs it).
    #[inline]
    fn input_open(&self) -> bool {
        self.held.is_empty() && self.unpaid_ack.is_none()
    }
}

/// `ConnCore::mark_active`'s side of `activity`: whether this publication
/// raises the flag, and then queues the connection for the coordinator.
#[inline]
fn raise_activity(activity: &crate::sync::AtomicBool) -> bool {
    // The publication rule of `Wake::wake`, enforced here and by the
    // coordinator's fence after it took the flag (`take_activity_flag`):
    // for every publication P of the transport made before this call and
    // every visit of the coordinator that follows its take of the flag,
    // either this fence comes first and the visit reads P, or the
    // coordinator's comes first and the load below reads the flag cleared
    // or raised again after it: the connection is queued for another
    // visit.
    crate::wake::publication_fence();
    !activity.load(Ordering::Relaxed) && !activity.swap(true, Ordering::SeqCst)
}

/// `Connection::take_activity`'s side of `activity`: whether a publication
/// raised it since the last take.
#[inline]
fn take_activity_flag(activity: &crate::sync::AtomicBool) -> bool {
    // Acquire-release: the fence that follows a taken flag orders it.
    let taken = activity.load(Ordering::SeqCst) && activity.swap(false, Ordering::AcqRel);
    if taken {
        crate::wake::publication_fence();
    }
    taken
}

/// The deadlines of a turn: the earliest one it reports.
#[inline]
fn earliest(deadlines: impl IntoIterator<Item = Option<Instant>>) -> Option<Instant> {
    deadlines.into_iter().flatten().min()
}

/// Whether `item` goes to the shard of a routed connection: a subscriber's
/// PUBACK, PUBREC or PUBCOMP.
#[inline]
fn is_shard_ack(item: &Incoming) -> bool {
    matches!(item, Incoming::Packet { first, .. } if matches!(first >> 4, 4 | 5 | 7))
}

/// Where a parser takes its bytes. Zero means none is available now; the
/// end of the stream is an error named by the source.
trait Source {
    /// The bytes at hand that stand together, without taking them, for a
    /// packet that begins. Without any, one read asks for more: the time that
    /// `observed` holds, of the read before, ends with it. Empty: none now.
    fn ahead(&mut self, observed: &mut Option<FrameObservation>) -> Result<&[u8], &'static str>;

    /// Takes `count` of the bytes `ahead` gave.
    fn pass(&mut self, count: usize);

    fn pull(&mut self, into: &mut [u8], partial: bool) -> Result<usize, &'static str>;

    /// Whether it gave its last zero for the end of the turn, not for want of
    /// bytes: the client of a packet in progress is not silent (`starved`).
    fn turn_ends(&self) -> bool {
        false
    }

    /// How much of its body the packet of `header` has room for, `arrived`
    /// bytes of which have been pulled: all of it if the others are there.
    /// `None`: it waits for room. This default counts nothing.
    fn room_for(&mut self, header: codec::Header, _arrived: usize) -> Option<usize> {
        Some(header.remaining)
    }

    /// Pulls bytes of a packet body that has `filled` of its `total` bytes.
    /// `body.len()` is `filled`, or more when room was zeroed for a read
    /// straight into the body, which is then used first. This default always
    /// reads so.
    fn pull_body(
        &mut self,
        body: &mut FrameBytes,
        filled: usize,
        total: usize,
        partial: bool,
    ) -> Result<usize, &'static str> {
        if body.len() <= filled {
            grow_body(body, filled, total)?;
            body.zero_to(body.room().min(total));
        }
        self.pull(&mut body[filled..], partial)
    }
}

/// The room for a packet body of `total` bytes of which `arrived` have: as
/// much again, never more than the packet. What a peer only announces takes
/// no memory.
#[inline]
fn body_room(arrived: usize, total: usize) -> usize {
    total.min((2 * arrived).max(64))
}

/// Gives `body` room for `arrived` bytes, and for more until they are its
/// `total`: that of `body_room`, when what it has is full.
#[inline]
fn grow_body(body: &mut FrameBytes, arrived: usize, total: usize) -> Result<(), &'static str> {
    let room = body.room();
    if arrived < room || room >= total {
        return Ok(());
    }
    body.try_grow(body_room(arrived, total))
        .map_err(|_| "allocation_failed")
}

/// Unread partial-packet tail bytes stashed between reactor turns. All of them
/// are kept until the last one is taken.
struct Leftover {
    bytes: Vec<u8>,
    start: usize,
}

impl Leftover {
    fn len(&self) -> usize {
        self.bytes.len() - self.start
    }
}

struct ScratchSource<'a> {
    core: &'a ConnCore,
    leftover: &'a mut Option<Box<Leftover>>,
    scratch: &'a mut [u8],
    scratch_start: usize,
    scratch_end: usize,
    /// A read of this turn returned data but less than it asked for: the
    /// socket held no more at that instant, and the turn reads no more.
    /// Its task reports progress, so the reactor runs it again (`run`,
    /// `Turn::progress`) and that turn's read sees EAGAIN before the task
    /// rests: the task never rests on readiness it has not drained, as
    /// edge-triggered polling requires.
    short: bool,
    /// The task owes a read (`Task::read_owed`); without it the source
    /// reads its leftover only and never calls `recv`.
    may_read: bool,
    /// What the turn may read. Once it has read all that, the read stays owed
    /// and the turn reports progress: the reactor runs the task again, though
    /// the socket has no new event to give.
    allowed: intake::Allowance,
    /// A read of this turn returned EAGAIN: the socket is drained.
    drained: bool,
    /// A read of this turn hit `Interrupted` or a one-shot `TimedOut`: read
    /// debt remains owed and the task must retry on the next reactor turn.
    retry: bool,
}

impl ScratchSource<'_> {
    /// The bytes read that no packet has taken.
    #[inline]
    fn buffered(&self) -> usize {
        let leftover = self.leftover.as_deref();
        leftover.map_or(0, Leftover::len) + self.scratch_end - self.scratch_start
    }

    /// The bytes at hand, which may be changed where they stand.
    #[inline]
    fn in_scratch(&mut self) -> &mut [u8] {
        match self.leftover.as_deref_mut() {
            Some(left) => &mut left.bytes[left.start..],
            None => &mut self.scratch[self.scratch_start..self.scratch_end],
        }
    }

    #[inline]
    fn refill_scratch(&mut self, partial: bool) -> Result<usize, &'static str> {
        self.scratch_start = 0;
        self.scratch_end = self.read(partial, None)?;
        Ok(self.scratch_end)
    }

    /// One read into the scratch buffer, or into `direct` for a large body,
    /// unless an earlier read of this turn was short or needs a retry, or the
    /// turn has read all that it may.
    #[inline]
    fn read(&mut self, partial: bool, direct: Option<&mut [u8]>) -> Result<usize, &'static str> {
        if self.short || self.retry || !self.may_read || self.allowed.left == 0 {
            return Ok(0);
        }
        let into = match direct {
            Some(into) => into,
            None => &mut *self.scratch,
        };
        let asked = into.len().min(self.allowed.left);
        match read_some(self.core, &mut into[..asked], partial)? {
            ReadSome::Bytes(count) => {
                self.short = count < asked;
                self.allowed.takes(count);
                Ok(count)
            }
            ReadSome::Drained => {
                self.drained = true;
                Ok(0)
            }
            ReadSome::Retry => {
                self.retry = true;
                Ok(0)
            }
        }
    }
}

impl Drop for ScratchSource<'_> {
    fn drop(&mut self) {
        let rem = self.scratch_end - self.scratch_start;
        if rem > 0 {
            let slice = &self.scratch[self.scratch_start..self.scratch_end];
            if let Some(left) = self.leftover.as_mut() {
                debug_assert_eq!(left.start, left.bytes.len());
                left.bytes.clear();
                left.bytes.extend_from_slice(slice);
                left.start = 0;
            } else {
                *self.leftover = Some(Box::new(Leftover {
                    bytes: slice.to_vec(),
                    start: 0,
                }));
            }
        } else if self
            .leftover
            .as_ref()
            .is_some_and(|l| l.start >= l.bytes.len())
        {
            *self.leftover = None;
        }
    }
}

/// Result of one non-blocking socket `recv`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadSome {
    /// `count > 0` bytes read from the socket.
    Bytes(usize),
    /// `WouldBlock` (`EAGAIN`): the socket is drained, clearing `read_owed`.
    Drained,
    /// `Interrupted` or one-shot `TimedOut`: nothing read, read debt remains
    /// owed, and the task reports progress so the reactor runs the next turn
    /// within `TURNS` / `BURST_TIME` (observing EOF behind `TimedOut` without
    /// a new readiness edge and never spinning unboundedly inside one turn).
    Retry,
}

/// One `recv` on a non-blocking socket. Only `WouldBlock` (`EAGAIN`) proves the
/// socket drained (`ReadSome::Drained`). Both `Interrupted` and a one-shot
/// `TimedOut` (which a kernel-timed-out connection reports once before EOF)
/// return `ReadSome::Retry` so the next bounded reactor turn retries without
/// waiting for a new readiness edge (`read_owed_is_cleared_by_eagain_only`).
fn read_some(core: &ConnCore, into: &mut [u8], partial: bool) -> Result<ReadSome, &'static str> {
    #[cfg(test)]
    core.socket_reads.fetch_add(1, Ordering::Relaxed);
    #[cfg(test)]
    let result = match core.scripted_reads.lock().unwrap().pop_front() {
        Some(ScriptedRead::Interrupted) => Err(io::Error::from(io::ErrorKind::Interrupted)),
        Some(ScriptedRead::TimedOut) => Err(io::Error::from(io::ErrorKind::TimedOut)),
        Some(ScriptedRead::AtMost(most)) => {
            let cap = most.min(into.len());
            (&core.stream).read(&mut into[..cap])
        }
        None => {
            if let Some((reached, release)) = core.read_hold.lock().unwrap().take() {
                let _ = reached.send(());
                let _ = release.recv();
            }
            (&core.stream).read(into)
        }
    };
    #[cfg(not(test))]
    let result = (&core.stream).read(into);
    match result {
        Ok(0) => Err(if partial { "truncated_packet" } else { "eof" }),
        Ok(count) => {
            core.note_received(count);
            reactor::note_bytes(count);
            Ok(ReadSome::Bytes(count))
        }
        Err(error) if error.kind() == io::ErrorKind::Interrupted => Ok(ReadSome::Retry),
        Err(error) if retryable(&error) => Ok(if clears_read_debt(&error) {
            ReadSome::Drained
        } else {
            ReadSome::Retry
        }),
        Err(_) => Err("read_io"),
    }
}

impl Source for ScratchSource<'_> {
    #[inline]
    fn ahead(&mut self, observed: &mut Option<FrameObservation>) -> Result<&[u8], &'static str> {
        if self.leftover.is_none()
            && self.scratch_start == self.scratch_end
            && self.refill_scratch(false)? > 0
        {
            *observed = None;
        }
        Ok(match self.leftover.as_deref() {
            Some(left) => &left.bytes[left.start..],
            None => &self.scratch[self.scratch_start..self.scratch_end],
        })
    }

    #[inline]
    fn pass(&mut self, count: usize) {
        let Some(left) = self.leftover.as_deref_mut() else {
            self.scratch_start += count;
            return;
        };
        left.start += count;
        if left.start == left.bytes.len() {
            *self.leftover = None;
        }
    }

    #[inline]
    fn room_for(&mut self, header: codec::Header, arrived: usize) -> Option<usize> {
        let buffered = self.buffered();
        if header.remaining - arrived <= buffered {
            return Some(header.remaining);
        }
        (self.allowed).room_for(header, header.encoded_len + arrived + buffered)
    }

    fn pull(&mut self, into: &mut [u8], partial: bool) -> Result<usize, &'static str> {
        if let Some(left) = self.leftover.as_mut()
            && left.start < left.bytes.len()
        {
            let avail = left.bytes.len() - left.start;
            let count = into.len().min(avail);
            into[..count].copy_from_slice(&left.bytes[left.start..left.start + count]);
            left.start += count;
            if left.start == left.bytes.len() {
                *self.leftover = None;
            }
            return Ok(count);
        }
        if self.scratch_start == self.scratch_end {
            // A large body is read straight into its packet.
            if into.len() >= self.scratch.len() {
                return self.read(partial, Some(into));
            }
            self.scratch_start = 0;
            self.scratch_end = self.read(partial, None)?;
            if self.scratch_end == 0 {
                return Ok(0);
            }
        }
        let count = into.len().min(self.scratch_end - self.scratch_start);
        into[..count]
            .copy_from_slice(&self.scratch[self.scratch_start..self.scratch_start + count]);
        self.scratch_start += count;
        Ok(count)
    }

    fn turn_ends(&self) -> bool {
        self.allowed.is_spent()
    }

    /// Bytes already in the leftover or the scratch buffer are appended to
    /// the body: only a read straight into the packet needs room zeroed, and
    /// there is one only once the packet has as many bytes as the scratch
    /// buffer holds.
    fn pull_body(
        &mut self,
        body: &mut FrameBytes,
        filled: usize,
        total: usize,
        partial: bool,
    ) -> Result<usize, &'static str> {
        if body.len() == filled {
            let count = self.append_buffered(body, total)?;
            if count > 0 {
                return Ok(count);
            }
            if filled.min(total - filled) < self.scratch.len() {
                if self.refill_scratch(partial)? == 0 {
                    return Ok(0);
                }
                return self.append_buffered(body, total);
            }
        }
        if body.len() <= filled {
            grow_body(body, filled, total)?;
            body.zero_to(body.room().min(total));
        }
        self.pull(&mut body[filled..], partial)
    }
}

impl ScratchSource<'_> {
    /// Appends to `body`, up to its `total` bytes, those of the leftover, or
    /// else of the scratch buffer; zero when neither holds any.
    fn append_buffered(
        &mut self,
        body: &mut FrameBytes,
        total: usize,
    ) -> Result<usize, &'static str> {
        let want = total - body.len();
        if let Some(left) = self.leftover.as_mut()
            && left.start < left.bytes.len()
        {
            let count = want.min(left.bytes.len() - left.start);
            let arrived = body.len() + count;
            grow_body(body, arrived, total)?;
            body.extend_from_slice(&left.bytes[left.start..left.start + count]);
            left.start += count;
            if left.start == left.bytes.len() {
                *self.leftover = None;
            }
            return Ok(count);
        }
        let count = want.min(self.scratch_end - self.scratch_start);
        let arrived = body.len() + count;
        grow_body(body, arrived, total)?;
        body.extend_from_slice(&self.scratch[self.scratch_start..self.scratch_start + count]);
        self.scratch_start += count;
        Ok(count)
    }
}

struct PartialParse {
    prefix: [u8; 5],
    prefix_len: u8,
    header: Option<codec::Header>,
    /// What has arrived of the body, with room for as much again at most
    /// (`body_room`).
    body: FrameBytes,
    offset: usize,
    wait: Option<Wait>,
}

/// A packet in progress that has found no more bytes to read.
struct Wait {
    /// Since when no byte of it has arrived.
    since: Instant,
    /// The bytes the parser had read then.
    consumed: usize,
}

struct ParserCold {
    refused: Option<&'static str>,
    /// The peer ended its input: the transport reads no more.
    ended: bool,
}

/// Whether a read that ended with `code` is a clean end of the peer's input
/// (`Incoming::InputEnded`) rather than a failure of the transport.
fn input_end(code: &'static str) -> bool {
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
struct Parser {
    partial: Option<Box<PartialParse>>,
    cold: Option<Box<ParserCold>>,
    consumed: usize,
    /// How long a packet in progress may wait without a byte arriving
    /// (`mqttiumd_partial_packet_timeout`), in milliseconds.
    timeout_ms: u32,
    reading: intake::Reading,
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
    fn with_partial_timeout(timeout: Duration) -> Self {
        Self {
            timeout_ms: u32::try_from(timeout.as_millis()).unwrap_or(u32::MAX),
            ..Self::default()
        }
    }

    /// The instant at which the partial packet times out (`packet`), if
    /// one is waiting for its bytes.
    #[inline]
    fn deadline(&self) -> Option<Instant> {
        self.partial
            .as_ref()
            .and_then(|p| p.wait.as_ref())
            .map(|wait| wait.since + self.timeout())
    }

    /// `timeout_ms`.
    fn timeout(&self) -> Duration {
        Duration::from_millis(u64::from(self.timeout_ms))
    }

    /// The packet in progress.
    fn coming(&self) -> intake::Coming {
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
    fn end(&mut self, code: &'static str) -> Option<Incoming> {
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
    fn input_ended(&self) -> bool {
        self.cold.as_ref().is_some_and(|c| c.ended)
    }

    #[inline]
    fn is_idle(&self) -> bool {
        self.partial.is_none()
            && self
                .cold
                .as_ref()
                .is_none_or(|c| c.ended || c.refused.is_none())
    }

    /// The next packet, or none until more bytes come. One that is whole in
    /// the bytes at hand is taken at once: its header is read in one look, and
    /// nothing is kept for a packet in progress.
    fn packet(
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
fn starved(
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

#[derive(Debug, PartialEq, Eq)]
enum WriteFailure {
    /// The message expired, and no byte of it left.
    NotStarted,
    Failed(&'static str),
}

fn prepare_expiry(
    bytes: &mut [u8],
    expiry: WriteExpiry,
    clock: &BrokerClock,
) -> Result<(), WriteFailure> {
    let field = expiry
        .value_offset
        .map(|at| {
            let end = at
                .checked_add(4)
                .ok_or(WriteFailure::Failed("output_expiry_offset"))?;
            bytes
                .get_mut(at..end)
                .ok_or(WriteFailure::Failed("output_expiry_offset"))
        })
        .transpose()?;
    let now = clock
        .now()
        .map_err(|error| WriteFailure::Failed(error.code()))?;
    let remaining = match expiry.expiry.state(now) {
        ExpiryState::Fresh { remaining } => remaining,
        ExpiryState::Expired if expiry.started => 0,
        ExpiryState::Expired => return Err(WriteFailure::NotStarted),
    };
    #[cfg(feature = "mutants")]
    let remaining = if field.is_some()
        && crate::mutant::active(crate::mutant::Mutant::MessageExpiryAsReceived)
    {
        expiry.expiry.interval
    } else {
        remaining
    };
    if let Some(field) = field {
        field.copy_from_slice(&remaining.to_be_bytes());
    }
    Ok(())
}

/// The instant at which a frame no byte of which has left must be
/// checked again for its message expiry (`prepare_expiry`): its expiry
/// instant, and never for a frame of an exchange already started, which goes
/// out after its lifetime. The message clock's interval is read against this thread's monotonic clock
/// now; the check at that instant reads the message clock again.
fn first_byte_expiry(expiry: WriteExpiry, clock: &BrokerClock) -> Option<Instant> {
    if expiry.started {
        return None;
    }
    let now = Instant::now();
    match clock.now() {
        Ok(at) => now.checked_add(Duration::from_nanos(
            expiry.expiry.deadline().saturating_sub(at.logical),
        )),
        // The check at that instant reports the clock.
        Err(_) => Some(now),
    }
}

/// What one write attempt on a frame decided.
#[derive(Debug, PartialEq, Eq)]
enum Attempt {
    /// Every byte was accepted.
    Done,
    /// Bytes were accepted and some remain.
    Advanced,
    /// The transport accepted nothing now.
    Blocked,
    /// A signal interrupted the write: nothing was accepted, and the
    /// socket's room is unknown. The next attempt is made at once.
    Interrupted,
}

/// A frame (or coalesced batch of non-expiring frames) taken from the output
/// lane and the time of its write. Boxed on `Task` only when a socket write
/// cannot complete in one non-blocking syscall or carries message expiry.
struct Active {
    frame: Write,
    batch: Vec<Kept>,
    offset: usize,
    /// When the peer last took a byte of it; its beginning, before the first.
    advanced: Instant,
    /// Its last attempt; its beginning, before the first.
    tried: Instant,
    /// Every byte left in time; only the receipts remain.
    written: bool,
}

impl Active {
    fn new(frame: Write) -> Self {
        let now = Instant::now();
        Self {
            frame,
            batch: Vec::new(),
            offset: 0,
            advanced: now,
            tried: now,
            written: false,
        }
    }

    /// Moves into `reports`, in order, the receipts of the frames of this
    /// write whose every byte left: they were written, whatever happens to
    /// the rest (SO3). For a coalesced batch the frames left are the
    /// unwritten ones; a single frame is retired when its last byte left.
    /// Returns the frames of the write that are left unwritten.
    fn retire_written(self, reports: &mut Vec<Report>, left: &mut Left) -> Vec<Kept> {
        let (offset, total) = (self.offset, self.frame.total_len());
        let mut kept = self.into_kept();
        // What the framing put before the first frame of a batch leaves with it.
        let mut end = total - kept.iter().map(|kept| kept.bytes).sum::<usize>();
        let whole = kept.iter().take_while(|kept| {
            end += kept.bytes;
            end <= offset
        });
        let whole = whole.count();
        for kept in kept.drain(..whole) {
            // The connection has ended: the sums of the thread are not here.
            kept.written(reports, left, &mut Traffic::default());
        }
        kept
    }

    /// `model-trace`: the frames of this write.
    #[cfg(feature = "model-trace")]
    fn frames(&self) -> Vec<String> {
        if self.batch.is_empty() {
            vec![frame_id(self.frame.correlation)]
        } else {
            let batch = self.batch.iter();
            batch.map(|kept| frame_id(kept.correlation)).collect()
        }
    }

    fn into_kept(self) -> Vec<Kept> {
        if self.batch.is_empty() {
            vec![self.frame.into()]
        } else {
            self.batch
        }
    }
}

/// One attempt to write the rest of a frame. Cancellation, and expiry while
/// no byte has left, are checked immediately before each attempt: an
/// unsuccessful attempt may consume the rest of the lifetime. The time of the
/// write is judged (`limit`) only immediately after an attempt that leaves
/// bytes outstanding, never before an attempt and never once every byte left:
/// an overdue write gets at most this one attempt, and a write the transport
/// takes whole is complete whatever the clock reads.
fn write_attempt(
    active: &mut Active,
    cancelled: &AtomicBool,
    clock: &BrokerClock,
    now: &impl Fn() -> Instant,
    limit: &impl Fn(Instant) -> Instant,
    write: &mut impl FnMut(&[u8], &[u8]) -> io::Result<usize>,
) -> Result<Attempt, WriteFailure> {
    let total = active.frame.total_len();
    if total > MAX_WRITE_BYTES {
        return Err(WriteFailure::Failed("output_packet_too_large"));
    }
    if active.offset < total {
        if cancelled.load(Ordering::Acquire) {
            return Err(WriteFailure::Failed("cancelled"));
        }
        // A frame that expired before its first byte left is not started,
        // whatever the time of its write: the connection keeps going.
        if active.offset == 0
            && let Some(expiry) = active.frame.expiry.as_deref().copied()
        {
            prepare_expiry(&mut active.frame.bytes, expiry, clock)?;
        }
        let hdr_len = active.frame.bytes.len();
        let (first_part, second_part): (&[u8], &[u8]) = if active.offset < hdr_len {
            (
                &active.frame.bytes[active.offset..],
                active
                    .frame
                    .payload
                    .as_ref()
                    .map_or(&[], SharedBytes::as_slice),
            )
        } else {
            let pay = active
                .frame
                .payload
                .as_ref()
                .map_or(&[][..], SharedBytes::as_slice);
            (&pay[active.offset - hdr_len..], &[])
        };
        let attempt = match write(first_part, second_part) {
            Ok(0) => return Err(WriteFailure::Failed("write_zero")),
            Ok(count) => {
                if count > total - active.offset {
                    return Err(WriteFailure::Failed("invalid_write_progress"));
                }
                active.offset += count;
                if active.offset == total {
                    return Ok(Attempt::Done);
                }
                Attempt::Advanced
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => Attempt::Interrupted,
            Err(error) if retryable(&error) => Attempt::Blocked,
            Err(_) => return Err(WriteFailure::Failed("write_io")),
        };
        let now = now();
        active.tried = now;
        if attempt == Attempt::Advanced {
            active.advanced = now;
        }
        if now >= limit(active.advanced) {
            return Err(WriteFailure::Failed("write_timeout"));
        }
        return Ok(attempt);
    }
    Ok(Attempt::Done)
}

/// Writes one frame with a transport that waits by itself, as a connection
/// that is closing: `SHORT_WRITE_TIMEOUT` without a byte taken ends it. The
/// task makes the same attempts across its turns.
#[cfg(test)]
fn write_attempts(
    bytes: &mut [u8],
    expiry: Option<WriteExpiry>,
    cancelled: &AtomicBool,
    clock: &BrokerClock,
    mut write: impl FnMut(&[u8], Duration) -> io::Result<usize>,
) -> Result<(), WriteFailure> {
    let mut active = Active::new(Write {
        correlation: None,
        bytes: FrameBytes::from_slice(bytes),
        payload: None,
        expiry: expiry.map(Box::new),
        report: WriteReport::CompleteAndWireProgress,
        live: None,
    });
    let limit = |advanced: Instant| advanced + SHORT_WRITE_TIMEOUT;
    let result = loop {
        let at = limit(active.advanced);
        let mut bounded = |part: &[u8], _tail: &[u8]| {
            write(part, at.saturating_duration_since(Instant::now()).min(POLL))
        };
        match write_attempt(
            &mut active,
            cancelled,
            clock,
            &Instant::now,
            &limit,
            &mut bounded,
        ) {
            Ok(Attempt::Done) => break Ok(()),
            Ok(_) => {}
            Err(failure) => break Err(failure),
        }
    };
    bytes.copy_from_slice(&active.frame.bytes);
    result
}

/// One plain TCP connection task (~80 bytes when idle, zero heap buffers),
/// whose packets stand on the socket in `F`.
struct Task<F = Plain> {
    core: Arc<ConnCore>,
    framing: F,
    clock: Arc<BrokerClock>,
    leftover: Option<Box<Leftover>>,
    parser: Parser,
    stalled: Option<Box<StalledState>>,
    active: Option<Box<Active>>,
    /// Readiness to read is owed: set when the task starts and whenever its
    /// reactor reports the socket readable (`Driven::readable`), cleared
    /// when a read returns EAGAIN. A turn run for another reason (a frame
    /// to write, a returned credit with nothing left unread, a deadline)
    /// does not call `recv` on a socket it already drained.
    read_owed: bool,
    /// A short read ends the read debt (`input_turn`), in both threaded and
    /// single-owner modes for freshly accepted broker sockets, since both drive
    /// plain TCP tasks through `Loop::wait_with` -> `Driven::readable(must_drain)`.
    /// Sound while no edge reported the end of the stream, an error, or TCP
    /// urgent data (`EPOLLRDHUP`, `EPOLLHUP`, `EPOLLERR`, `EPOLLPRI`), which
    /// clears this rule for the rest of the task's life (`Driven::readable`).
    /// Disabled on publicly adopted streams whose prior owner could have
    /// consumed `MSG_OOB` and cleared `EPOLLPRI` ahead of queued ordinary bytes.
    short_rests: bool,
    /// Whether this task may run under a reactor pass's `CoreWakeHold`. True
    /// only when the broker proved `clock` is the host `SystemClock`, so turn 0
    /// cannot invoke a caller-supplied `SessionClock` that might wait for a
    /// coordinator wake held from an earlier peer.
    may_hold_wakes: bool,
    /// The frames taken from the output lane and the watermark published.
    watermark: Watermark,
    #[cfg(test)]
    paused: Option<Instant>,
}

/// What a task counts for the watermark (`ConnCore::published_seq`): the
/// frames it took from the output lane, in their order of admission, and
/// the watermark it last published. The frames taken and no longer in
/// progress finished on the wire: written whole, or expired before their
/// first byte, since a frame that fails ends the task.
#[derive(Default)]
pub(super) struct Watermark {
    taken: u64,
    published: u64,
}

impl Watermark {
    /// Frames taken from the output lane.
    #[inline]
    pub(super) fn took(&mut self, frames: usize) {
        self.taken += frames as u64;
    }

    /// The frames that finished, `in_progress` of those taken left out: the
    /// frames in progress follow them.
    #[inline]
    fn finished(&self, in_progress: usize) -> u64 {
        self.taken - in_progress as u64
    }

    /// At the end of an output turn: publishes the frames that finished on
    /// the wire, all but `in_progress` of those taken, once the task holds
    /// no receipt (`held`), when that number moved.
    #[inline]
    pub(super) fn advance(&mut self, core: &ConnCore, in_progress: usize, held: bool) {
        let done = self.finished(in_progress);
        if done != self.published && !held {
            self.published = done;
            core.advance_published_seq(done);
        }
    }
}

impl<F: Framing> Task<F> {
    /// Holds the completion of a correlated frame while a test asks for it.
    #[cfg(test)]
    fn held_by_test(&mut self) -> bool {
        if self.core.pause_progress.load(Ordering::Acquire)
            && self.paused.get_or_insert_with(Instant::now).elapsed() <= Duration::from_secs(2)
        {
            self.core.progress_waiting.store(true, Ordering::Release);
            return true;
        }
        self.paused = None;
        self.core.progress_waiting.store(false, Ordering::Release);
        false
    }

    /// The earliest instant at which a turn fires a timer of the task: the next
    /// attempt of an unfinished frame, at its limit at the latest, and, while
    /// none of its bytes has left, its message expiry (`write_attempt`), the
    /// wait of refused receipts (`ConnCore::flush_reports`) and, while the
    /// input turn reaches the parser, the partial packet's (`Parser::packet`).
    fn deadline(&self, input_open: bool) -> Option<Instant> {
        let unfinished = self.active.as_ref().filter(|active| !active.written);
        let write = unfinished.map(|active| {
            let limit = self.core.next_attempt(active.advanced, active.tried);
            let expiry = (active.offset == 0)
                .then(|| active.frame.expiry.as_deref().copied())
                .flatten()
                .and_then(|expiry| first_byte_expiry(expiry, self.clock.as_ref()));
            expiry.map_or(limit, |expiry| expiry.min(limit))
        });
        // A completion a test holds is released after two seconds.
        #[cfg(test)]
        let write = write.or_else(|| {
            self.active
                .as_ref()
                .filter(|active| active.written)
                .and(self.paused)
                .map(|paused| paused + Duration::from_secs(2) + Duration::from_millis(1))
        });
        earliest([
            write,
            self.stalled.as_ref().and_then(|s| s.reports_deadline()),
            input_open.then(|| self.parser.deadline()).flatten(),
            self.parser.reading.looks_at,
        ])
    }

    #[inline]
    fn has_stalled_reports(&self) -> bool {
        self.stalled.as_ref().is_some_and(|s| !s.reports.is_empty())
    }

    fn output_turn(&mut self, scratch: &mut ReactorScratch) -> Result<bool, &'static str> {
        let mut progressed = false;
        let mut written = 0usize;
        scratch.reports_batch.clear();
        for _ in 0..BURST {
            if written >= TURN_BYTES {
                break;
            }
            if self.active.is_none()
                && let Some(own) = self.framing.own()
            {
                self.active = Some(Box::new(Active::new(own)));
            }
            if self.active.is_none() {
                if self.has_stalled_reports() {
                    break;
                }
                #[cfg(test)]
                let allow_coalesce = !self.core.pause_progress.load(Ordering::Acquire);
                #[cfg(not(test))]
                let allow_coalesce = true;
                self.core
                    .pop_outgoing_batch(
                        &mut scratch.write_batch,
                        allow_coalesce,
                        COALESCE_BYTES,
                        MAX_COALESCE_FRAMES,
                    )
                    .map_err(|()| "output_producer_closed")?;
                if scratch.write_batch.is_empty() {
                    break;
                }
                self.watermark.took(scratch.write_batch.len());
                if scratch.write_batch.len() == 1 && !F::copies(&scratch.write_batch[0]) {
                    let mut frame = scratch.write_batch.pop().expect("len == 1");
                    F::wrap(&mut frame);
                    // Fast path: non-expiring single frame completing in one non-blocking write.
                    if frame.expiry.is_none() {
                        let total = frame.total_len();
                        if total > MAX_WRITE_BYTES {
                            self.active = Some(Box::new(Active::new(frame)));
                            return Err("output_packet_too_large");
                        }
                        if self.core.is_cancelled() {
                            self.active = Some(Box::new(Active::new(frame)));
                            return Err("cancelled");
                        }
                        #[cfg(feature = "model-trace")]
                        self.core.trace_takeover_task("Check", frame.correlation);
                        let write_res = self.core.send_bytes(
                            &frame.bytes,
                            frame.payload.as_ref().map_or(&[], SharedBytes::as_slice),
                        );
                        if let Ok(count) = &write_res {
                            reactor::note_bytes(*count);
                        }
                        #[cfg(feature = "model-trace")]
                        if let Ok(count) = &write_res
                            && *count > 0
                            && *count <= total
                        {
                            self.core.trace("task", || {
                                credit_record(
                                    "Start",
                                    serde_json::json!({
                                        "frames": [frame_id(frame.correlation)],
                                    }),
                                )
                            });
                        }
                        match write_res {
                            Ok(count) if count == total => {
                                #[cfg(feature = "model-trace")]
                                self.core.trace_takeover_task("Write", frame.correlation);
                                progressed = true;
                                written += total;
                                #[cfg(test)]
                                if frame.correlation.is_some()
                                    && (frame.report != WriteReport::None || frame.live.is_some())
                                    && self.held_by_test()
                                {
                                    let mut act = Active::new(frame);
                                    act.offset = total;
                                    act.written = true;
                                    self.active = Some(Box::new(act));
                                    break;
                                }
                                #[cfg(feature = "model-trace")]
                                self.core.trace("task", || {
                                    credit_record(
                                        "Complete",
                                        serde_json::json!({ "frames": [frame_id(frame.correlation)] }),
                                    )
                                });
                                if let Some(kept) = Kept::alone::<F>(frame) {
                                    kept.written(
                                        &mut scratch.reports_batch,
                                        &mut scratch.left,
                                        &mut scratch.traffic,
                                    );
                                }
                                if scratch.reports_batch.len() >= BURST {
                                    self.core.flush_reports(
                                        &mut scratch.reports_batch,
                                        &mut self.stalled,
                                    )?;
                                }
                                continue;
                            }
                            Ok(0) => {
                                self.active = Some(Box::new(Active::new(frame)));
                                return Err("write_zero");
                            }
                            Ok(count) if count > total => {
                                self.active = Some(Box::new(Active::new(frame)));
                                return Err("invalid_write_progress");
                            }
                            Ok(count) => {
                                let mut act = Active::new(frame);
                                act.offset = count;
                                self.active = Some(Box::new(act));
                                progressed = true;
                                continue;
                            }
                            // A signal: nothing left, and the socket's room
                            // is unknown. The time of the write starts now,
                            // and the attempt below asks again at once.
                            Err(err) if err.kind() == io::ErrorKind::Interrupted => {
                                self.active = Some(Box::new(Active::new(frame)));
                                progressed = true;
                                continue;
                            }
                            Err(err) if retryable(&err) => {
                                self.active = Some(Box::new(Active::new(frame)));
                                break;
                            }
                            Err(_) => {
                                self.active = Some(Box::new(Active::new(frame)));
                                return Err("write_io");
                            }
                        }
                    } else {
                        self.active = Some(Box::new(Active::new(frame)));
                        progressed = true;
                    }
                } else {
                    // Coalesced batch fast path: flatten into reusable scratch bytes
                    // (zero heap allocation when the single write succeeds).
                    scratch.coalesce_bytes.clear();
                    F::begin(&scratch.write_batch, &mut scratch.coalesce_bytes);
                    for f in &scratch.write_batch {
                        f.append_to_vec(&mut scratch.coalesce_bytes);
                    }
                    let total = scratch.coalesce_bytes.len();
                    let materialize =
                        |batch: &mut Vec<Write>, bytes: &[u8], offset: usize| -> Box<Active> {
                            let mut act = Active::new(Write {
                                correlation: None,
                                bytes: FrameBytes::from(bytes.to_vec()),
                                payload: None,
                                expiry: None,
                                report: WriteReport::None,
                                live: None,
                            });
                            act.batch = batch.drain(..).map(Kept::from).collect();
                            act.offset = offset;
                            Box::new(act)
                        };
                    if self.core.is_cancelled() {
                        self.active = Some(materialize(
                            &mut scratch.write_batch,
                            &scratch.coalesce_bytes,
                            0,
                        ));
                        return Err("cancelled");
                    }
                    let coalesced = self.core.send_bytes(&scratch.coalesce_bytes, &[]);
                    if let Ok(count) = &coalesced {
                        reactor::note_bytes(*count);
                    }
                    #[cfg(feature = "model-trace")]
                    if let Ok(count) = &coalesced
                        && *count > 0
                        && *count <= total
                    {
                        let frames: Vec<String> = scratch
                            .write_batch
                            .iter()
                            .map(|frame| frame_id(frame.correlation))
                            .collect();
                        self.core.trace("task", || {
                            credit_record("Start", serde_json::json!({ "frames": frames }))
                        });
                        if *count == total {
                            self.core.trace("task", || {
                                credit_record("Complete", serde_json::json!({ "frames": frames }))
                            });
                        }
                    }
                    match coalesced {
                        Ok(count) if count == total => {
                            progressed = true;
                            written += total;
                            for frame in scratch.write_batch.drain(..) {
                                Kept::from(frame).written(
                                    &mut scratch.reports_batch,
                                    &mut scratch.left,
                                    &mut scratch.traffic,
                                );
                            }
                            if scratch.reports_batch.len() >= BURST {
                                self.core
                                    .flush_reports(&mut scratch.reports_batch, &mut self.stalled)?;
                            }
                            continue;
                        }
                        Ok(0) => {
                            self.active = Some(materialize(
                                &mut scratch.write_batch,
                                &scratch.coalesce_bytes,
                                0,
                            ));
                            return Err("write_zero");
                        }
                        Ok(count) if count > total => {
                            self.active = Some(materialize(
                                &mut scratch.write_batch,
                                &scratch.coalesce_bytes,
                                0,
                            ));
                            return Err("invalid_write_progress");
                        }
                        Ok(count) => {
                            self.active = Some(materialize(
                                &mut scratch.write_batch,
                                &scratch.coalesce_bytes,
                                count,
                            ));
                            progressed = true;
                            continue;
                        }
                        // As for a single frame: its time starts now.
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => {
                            self.active = Some(materialize(
                                &mut scratch.write_batch,
                                &scratch.coalesce_bytes,
                                0,
                            ));
                            progressed = true;
                            continue;
                        }
                        Err(err) if retryable(&err) => {
                            self.active = Some(materialize(
                                &mut scratch.write_batch,
                                &scratch.coalesce_bytes,
                                0,
                            ));
                            break;
                        }
                        Err(_) => {
                            self.active = Some(materialize(
                                &mut scratch.write_batch,
                                &scratch.coalesce_bytes,
                                0,
                            ));
                            return Err("write_io");
                        }
                    }
                }
            }
            let active = self.active.as_mut().expect("frame taken above");
            if !active.written {
                #[cfg(feature = "model-trace")]
                let correlation = active.frame.correlation;
                let sender = &self.core;
                #[cfg(feature = "model-trace")]
                let unstarted = active.offset == 0;
                let attempt = write_attempt(
                    active,
                    &self.core.cancelled,
                    self.clock.as_ref(),
                    &|| sender.write_now(),
                    &|advanced| sender.write_limit(advanced),
                    &mut |head, tail| {
                        let written = sender.send_bytes(head, tail);
                        if let Ok(count) = &written {
                            reactor::note_bytes(*count);
                        }
                        written
                    },
                );
                #[cfg(feature = "model-trace")]
                if unstarted && active.offset > 0 {
                    self.core.trace("task", || {
                        credit_record("Start", serde_json::json!({ "frames": active.frames() }))
                    });
                }
                match attempt {
                    Ok(Attempt::Done) => active.written = true,
                    Ok(Attempt::Advanced) => {
                        progressed = true;
                        continue;
                    }
                    Ok(Attempt::Blocked) => break,
                    // Runnable at once, within its limit (judged after this
                    // attempt): the next attempt of this turn checks expiry
                    // first. The turn's burst bounds the attempts, and its
                    // progress has the reactor run the task again behind the
                    // other ready ones.
                    Ok(Attempt::Interrupted) => {
                        progressed = true;
                        continue;
                    }
                    Err(WriteFailure::NotStarted) => {
                        #[cfg(feature = "model-trace")]
                        self.core.trace("task", || {
                            credit_record(
                                "NotStarted",
                                serde_json::json!({ "frames": [frame_id(correlation)] }),
                            )
                        });
                        let active = self.active.take().expect("frame judged above");
                        let expired = Kept::from(active.frame).expired(&mut scratch.left);
                        scratch.reports_batch.push(Report::Written(expired));
                        progressed = true;
                        self.core
                            .flush_reports(&mut scratch.reports_batch, &mut self.stalled)?;
                        continue;
                    }
                    Err(WriteFailure::Failed(code)) => return Err(code),
                }
            }
            let active = self.active.as_ref().expect("frame written above");
            #[cfg(feature = "model-trace")]
            let frames = active.frames();
            if active.batch.is_empty() {
                #[cfg(test)]
                if active.frame.correlation.is_some() {
                    let told =
                        active.frame.report != WriteReport::None || active.frame.live.is_some();
                    if told && self.held_by_test() {
                        if !scratch.reports_batch.is_empty() {
                            self.core
                                .flush_reports(&mut scratch.reports_batch, &mut self.stalled)?;
                        }
                        break;
                    }
                }
                #[cfg(feature = "model-trace")]
                self.core.trace("task", || {
                    credit_record("Complete", serde_json::json!({ "frames": frames }))
                });
                let active = self.active.take().expect("frame written above");
                if let Some(kept) = Kept::alone::<F>(active.frame) {
                    kept.written(
                        &mut scratch.reports_batch,
                        &mut scratch.left,
                        &mut scratch.traffic,
                    );
                }
            } else {
                #[cfg(feature = "model-trace")]
                self.core.trace("task", || {
                    credit_record("Complete", serde_json::json!({ "frames": frames }))
                });
                let completed = self.active.take().expect("active batch");
                for kept in completed.batch {
                    kept.written(
                        &mut scratch.reports_batch,
                        &mut scratch.left,
                        &mut scratch.traffic,
                    );
                }
            }
            progressed = true;
            if !scratch.reports_batch.is_empty() {
                self.core
                    .flush_reports(&mut scratch.reports_batch, &mut self.stalled)?;
            }
        }
        if !scratch.reports_batch.is_empty() {
            self.core
                .flush_reports(&mut scratch.reports_batch, &mut self.stalled)?;
        }
        Ok(progressed)
    }

    fn input_turn(&mut self, scratch: &mut ReactorScratch) -> Result<bool, &'static str> {
        let reads = self.core.reads(&mut self.parser.reading);
        if reads == Reads::Over {
            self.leftover = None;
            self.read_owed = false;
            return self.core.end_input_for_room(
                &mut self.parser,
                &mut scratch.incoming_batch,
                &mut self.stalled,
                "read_io",
            );
        }
        if self.parser.input_ended() {
            let probe = std::mem::take(&mut self.read_owed);
            return self
                .core
                .ended_input_turn(&mut self.stalled, probe, "read_io");
        }
        // A partial packet at its deadline is judged only after a read: the
        // rest may be in the socket with no readiness reported to this turn
        // (a poll interrupted by a stop and continue of the process returns
        // no event, and its deadline still runs the task). One read, at the
        // deadline only.
        if !self.read_owed
            && self
                .parser
                .deadline()
                .is_some_and(|at| at <= Instant::now())
        {
            self.read_owed = true;
        }
        if !self.read_owed
            && self.leftover.is_none()
            && self.stalled.is_none()
            && self.parser.is_idle()
        {
            return Ok(false);
        }
        let mut progressed = false;
        if let Some(st) = self.stalled.as_mut()
            && !st.held.is_empty()
        {
            let before = st.held.len();
            let drained = self.core.flush_held_incoming(st)?;
            progressed |= st.held.len() < before;
            if st.is_empty() {
                self.stalled = None;
            }
            if !drained {
                return Ok(progressed);
            }
        }
        if reads == Reads::Not {
            if self.core.input_closed.load(Ordering::Relaxed) {
                let held = self.leftover.as_deref().map_or(0, Leftover::len);
                let ended = self.core.end_input_cut_short(
                    &mut self.parser,
                    &mut scratch.incoming_batch,
                    &mut self.stalled,
                    (held, 0),
                    "read_io",
                )?;
                if ended {
                    self.leftover = None;
                    self.read_owed = false;
                }
                progressed |= ended;
            }
            return Ok(progressed);
        }
        scratch.incoming_batch.clear();
        let Some((credit, limit, without_credit)) = self
            .core
            .plan_read(&mut self.stalled, &mut scratch.incoming_batch)
        else {
            return Ok(progressed);
        };
        progressed |= !scratch.incoming_batch.is_empty();
        // Bytes this turn takes from the socket are not yet recorded heard,
        // nor their packets in the lane (`Connection::may_have_heard_since`).
        if self.read_owed {
            self.core.reading.store(READING, Ordering::SeqCst);
        }
        let mut heard_packet = false;
        // The packets of one read were received together.
        let mut observed: Option<FrameObservation> = None;
        let held = self.leftover.is_some();
        let consumed = self.parser.consumed;
        let mut source = self.framing.source(ScratchSource {
            core: &self.core,
            leftover: &mut self.leftover,
            scratch: &mut scratch.read_buf,
            scratch_start: 0,
            scratch_end: 0,
            short: false,
            may_read: self.read_owed,
            allowed: self.core.allowance(&self.parser),
            drained: false,
            retry: false,
        });
        let mut parse_err: Option<&'static str> = None;
        for _ in 0..limit {
            let before = self.parser.consumed;
            let parsed = self
                .parser
                .packet(&mut source, self.clock.as_ref(), &mut observed);
            match parsed {
                Ok(Some(packet)) => {
                    if matches!(packet, Incoming::Packet { .. }) {
                        heard_packet = true;
                        scratch.traffic.packets_received += 1;
                    }
                    let to_core = credit.is_none() || !is_shard_ack(&packet);
                    F::socket(&mut source).allowed.ends(&packet, to_core);
                    scratch.incoming_batch.push(packet);
                    progressed = true;
                }
                Ok(None) => {
                    progressed |= self.parser.consumed != before;
                    break;
                }
                Err(code) => {
                    parse_err = Some(code);
                    break;
                }
            }
        }
        let moved = F::moved(&source);
        let &mut ScratchSource {
            short,
            retry,
            drained,
            allowed,
            ..
        } = F::socket(&mut source);
        drop(source);
        progressed |= moved || short || retry;
        // On Linux/Android with default 1-byte SO_RCVLOWAT, a short read proves
        // the receive queue held no more at that instant unless an edge also
        // reported EOF, error, or TCP urgent data (`short_rests`).
        if drained || (short && self.short_rests && !retry) {
            self.read_owed = false;
        }
        #[cfg(test)]
        if heard_packet {
            let hook = self.core.before_heard.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        let parsed = self.parser.consumed != consumed;
        (self.core).record_read::<F>(heard_packet, parsed, held, &allowed);
        #[cfg(test)]
        if heard_packet {
            let hook = self.core.after_read_turn.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        ConnCore::park_unpaid_ack(
            &mut self.stalled,
            &mut scratch.incoming_batch,
            without_credit,
        );
        // The peer ended its input: reported behind the packets read
        // before, and the transport goes on writing (`Parser::end`).
        let mut ended = false;
        if let Some(code) = parse_err.filter(|code| input_end(code)) {
            parse_err = None;
            self.leftover = None;
            self.read_owed = false;
            scratch.incoming_batch.extend(self.parser.end(code));
            progressed = true;
            ended = true;
        }
        let behind = intake::Behind {
            held: (self.leftover.as_deref()).map_or(0, |left| left.bytes.capacity())
                + self.framing.holds(),
            record: 0,
        };
        progressed |= (self.core).count_input(&mut self.parser, behind, allowed)?;
        if !scratch.incoming_batch.is_empty() {
            self.core.push_incoming_batch(
                &mut scratch.incoming_batch,
                &mut self.stalled,
                credit,
            )?;
        }
        if ended {
            self.core.enter_input_end("read_io")?;
        }
        if let Some(code) = parse_err {
            return Err(code);
        }
        Ok(progressed)
    }

    /// A turn of a connection that goes on.
    fn serve(&mut self, scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
        if self.core.is_cancelled() {
            return Err("cancelled");
        }
        scratch.reports_batch.clear();
        let mut progress = self
            .core
            .flush_reports(&mut scratch.reports_batch, &mut self.stalled)?;
        let turned = self.output_turn(scratch);
        self.core.say_left(&mut scratch.left);
        match turned {
            Ok(moved) => {
                progress |= moved;
                let in_progress = match &self.active {
                    Some(active) if !self.framing.writes_own() => active.batch.len().max(1),
                    _ => 0,
                };
                let held = self.has_stalled_reports();
                self.watermark.advance(&self.core, in_progress, held);
                let leaves = self.active.is_some() && !held;
                self.core.note_output(leaves);
                if leaves {
                    self.core.give_room()?;
                }
            }
            Err(code) => {
                // A successful write can precede this failure in the same
                // turn. Publish its evidence before finish_task emits
                // failures for the remaining correlated writes.
                if !scratch.reports_batch.is_empty() {
                    let _ = self
                        .core
                        .flush_reports(&mut scratch.reports_batch, &mut self.stalled);
                }
                return Err(code);
            }
        }
        #[cfg(test)]
        let input_held = self.core.input_held.load(Ordering::SeqCst);
        #[cfg(not(test))]
        let input_held = false;
        if !input_held {
            let before = self.parser.consumed;
            let turned = self.input_turn(scratch);
            scratch.traffic.read(before, self.parser.consumed);
            progress |= turned?;
        }
        let settled = !input_held
            && !self.read_owed
            && self.leftover.is_none()
            && self.active.is_none()
            && !self.framing.owes()
            && self.stalled.is_none()
            && self.parser.is_idle()
            && !self.core.outgoing_pending.load(Ordering::Acquire);
        let input_open = (self.core).note_input(
            &self.parser,
            self.stalled.as_deref(),
            self.leftover.is_some(),
        ) && !input_held;
        Ok(Turn {
            progress,
            deadline: self.deadline(input_open),
            settled,
        })
    }
}

impl<F: Framing> Driven for Task<F> {
    fn descriptor(&self) -> RawFd {
        self.core.stream.as_raw_fd()
    }

    fn readable(&mut self, must_drain: bool) {
        self.read_owed = true;
        // The edge carried EOF, an error, or TCP urgent data (`EPOLLPRI`): a
        // short read can stop ahead of queued ordinary bytes or EOF with no
        // further edge, so the task falls back to confirming reads for life.
        if must_drain {
            self.short_rests = false;
        }
    }

    fn input_closed(&mut self) {
        self.core.input_closed.store(true, Ordering::Relaxed);
    }

    fn wants_priority_events(&self) -> bool {
        self.short_rests
    }

    fn may_hold_core_wakes(&self) -> bool {
        self.may_hold_wakes
    }

    fn turn(&mut self, scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
        if let Some(turn) = self.framing.ending(&self.core) {
            return turn;
        }
        self.serve(scratch).or_else(|code| {
            // Inside a frame, the client would take more bytes for a part of it.
            if self.active.is_none()
                && let Some(last) = self.framing.end(&self.core, code)
            {
                self.framing.ends(Ending::new(code, last.to_vec()));
            }
            self.framing.ending(&self.core).unwrap_or(Err(code))
        })
    }

    fn finish(self: Box<Self>, code: &'static str) {
        let mut task = *self;
        #[cfg(feature = "model-trace")]
        task.core.trace("task", || {
            credit_record("End", serde_json::json!({ "code": code }))
        });
        // Its reactor stops, and it had no turn for its last bytes (`turn`).
        if !task.framing.is_ending()
            && task.active.is_none()
            && let Some(last) = task.framing.end(&task.core, code)
        {
            // One attempt, which never waits.
            let _ = task.core.write_socket(&last, &[]);
        }
        // `takeover` records the task's `End` in `stop`, where it installs
        // its terminal reason.
        task.core.stop(code);
        task.core.end_reading(&mut task.parser.reading);
        #[cfg(feature = "model-trace")]
        let mut retired: Vec<String> = Vec::new();
        #[cfg(feature = "model-trace")]
        let offset = task.active.as_ref().map_or(0, |act| act.offset);
        // The whole frames of the write in progress are reported written,
        // before the failures of the rest, each to its owner: those of a
        // batch the socket took in part, or a single frame whose last byte
        // left before the task ended.
        let (mut written, mut left) = (Vec::new(), Left::default());
        let active = match task.active.take() {
            Some(act) if !task.framing.writes_own() => {
                let unwritten = act.retire_written(&mut written, &mut left);
                #[cfg(feature = "model-trace")]
                retired.extend(written.iter().filter_map(|report| match report {
                    Report::Written(Written::Complete { correlation, .. })
                    | Report::Room(Written::Complete { correlation, .. }) => {
                        Some(frame_id(*correlation))
                    }
                    _ => None,
                }));
                unwritten
            }
            _ => Vec::new(),
        };
        #[cfg(feature = "model-trace")]
        task.core.trace("task", || {
            credit_record(
                "Retire",
                serde_json::json!({ "frames": retired, "offset": offset }),
            )
        });
        task.core
            .finish_task_retired(task.stalled, written, left, code, active);
    }

    #[cfg(feature = "model-trace")]
    fn trace_run(&self) -> u64 {
        self.core.trace_run.load(Ordering::Relaxed)
    }

    #[cfg(feature = "model-trace")]
    fn family_core(&self) -> Option<Arc<ConnCore>> {
        (self.core.family_run.load(Ordering::Relaxed) != 0).then(|| Arc::clone(&self.core))
    }

    #[cfg(test)]
    fn planted_finished_first(&self) -> bool {
        self.core.planted_finished_first.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn finish_hold(&self) -> Option<FinishHold> {
        self.core.finish_hold.lock().ok()?.take()
    }
}

#[cfg(test)]
thread_local! {
    /// A defect a test plants in the transports its thread hands frames
    /// to: the next QoS 1 PUBLISH is written as a PINGRESP, with its
    /// correlation and its receipt, so the delivery is lost on the wire
    /// while reported written.
    pub(crate) static LOSE_NEXT_QOS1_PUBLISH: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// A defect a test plants in the same transports: every PUBLISH with
    /// RETAIN set, a retained message sent to a new subscription, is
    /// written as a PINGRESP: lost on the wire while reported written.
    pub(crate) static LOSE_RETAINED_PUBLISH: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// A defect a test plants in the same transports: every PUBLISH is
    /// written with its DUP flag cleared, a redelivery included.
    pub(crate) static CLEAR_DUP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// A defect a test plants in the same transports: the first QoS 1
    /// PUBLISH is held back (a PINGRESP takes its place) and written just
    /// after the next one, once.
    pub(crate) static REORDER_QOS1: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// A defect a test plants in the same transports: a copy of the first
    /// QoS 1 PUBLISH is written after the next CONNACK, on whatever
    /// connection that is, once.
    pub(crate) static MISROUTE_QOS1: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// A defect a test plants in the same transports: the hand-over of a
    /// QoS 1 PUBLISH panics.
    pub(crate) static PANIC_ON_QOS1: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// A defect a test plants in the same transports: the first QoS 1
    /// PUBLISH is written twice in a row, once.
    pub(crate) static DOUBLE_QOS1: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The PUBLISH `REORDER_QOS1` or `MISROUTE_QOS1` holds.
    pub(crate) static HELD_QOS1: std::cell::RefCell<Option<Vec<u8>>> =
        const { std::cell::RefCell::new(None) };
}

/// The whole bytes of `frame`.
#[cfg(test)]
fn whole_frame(frame: &Write) -> Vec<u8> {
    let mut bytes = frame.bytes.to_vec();
    if let Some(payload) = &frame.payload {
        bytes.extend_from_slice(payload.as_slice());
    }
    bytes
}

/// The planted `DOUBLE_QOS1`, `REORDER_QOS1`, `MISROUTE_QOS1` and
/// `PANIC_ON_QOS1`.
#[cfg(test)]
fn misplace_qos1_publish(mut frame: Write) -> Write {
    let first = frame.bytes.first().copied().unwrap_or_default();
    let qos1_publish = first >> 4 == 3 && (first >> 1) & 3 == 1;
    if qos1_publish && PANIC_ON_QOS1.with(std::cell::Cell::get) {
        panic!("a planted panic at the hand-over of a QoS 1 PUBLISH");
    }
    if qos1_publish && DOUBLE_QOS1.with(|planted| planted.replace(false)) {
        let mut bytes = whole_frame(&frame);
        bytes.extend_from_within(..);
        frame.bytes = FrameBytes::from(bytes);
        frame.payload = None;
    }
    if qos1_publish && REORDER_QOS1.with(std::cell::Cell::get) {
        match HELD_QOS1.with(|held| held.borrow_mut().take()) {
            None => {
                HELD_QOS1.with(|held| *held.borrow_mut() = Some(whole_frame(&frame)));
                frame.bytes = FrameBytes::from(vec![0xd0, 0x00]);
                frame.payload = None;
            }
            Some(held) => {
                REORDER_QOS1.with(|planted| planted.set(false));
                let mut bytes = whole_frame(&frame);
                bytes.extend_from_slice(&held);
                frame.bytes = FrameBytes::from(bytes);
                frame.payload = None;
            }
        }
    }
    if MISROUTE_QOS1.with(std::cell::Cell::get) {
        let held = HELD_QOS1.with(|held| held.borrow().is_some());
        if qos1_publish && !held {
            HELD_QOS1.with(|held| *held.borrow_mut() = Some(whole_frame(&frame)));
        } else if first >> 4 == 2 && held {
            MISROUTE_QOS1.with(|planted| planted.set(false));
            let copy = HELD_QOS1
                .with(|held| held.borrow_mut().take())
                .unwrap_or_default();
            let mut bytes = whole_frame(&frame);
            bytes.extend_from_slice(&copy);
            frame.bytes = FrameBytes::from(bytes);
            frame.payload = None;
        }
    }
    frame
}

/// The planted `LOSE_NEXT_QOS1_PUBLISH`, taken once, `LOSE_RETAINED_PUBLISH`
/// and `CLEAR_DUP`.
#[cfg(test)]
fn lose_qos1_publish(mut frame: Write) -> Write {
    let qos1_publish = frame
        .bytes
        .first()
        .is_some_and(|first| first >> 4 == 3 && (first >> 1) & 3 == 1);
    if qos1_publish && LOSE_NEXT_QOS1_PUBLISH.with(|planted| planted.replace(false)) {
        frame.bytes = FrameBytes::from(vec![0xd0, 0x00]);
        frame.payload = None;
    }
    let publish = frame.bytes.first().is_some_and(|first| first >> 4 == 3);
    if publish && frame.bytes[0] & 1 == 1 && LOSE_RETAINED_PUBLISH.with(std::cell::Cell::get) {
        frame.bytes = FrameBytes::from(vec![0xd0, 0x00]);
        frame.payload = None;
        return frame;
    }
    if publish && CLEAR_DUP.with(std::cell::Cell::get) {
        frame.bytes[0] &= !0x08;
    }
    frame
}

#[cfg(test)]
thread_local! {
    /// The planted defect of `MDisconnectQueue`'s trace check, on this
    /// thread's submissions: a DISCONNECT does not seal admission.
    static NO_SEAL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The family of the order of one connection's output once a DISCONNECT is
/// queued (MDisconnectQueue): its sites record only in its recordings.
#[cfg(feature = "model-trace")]
const DISCONNECT_QUEUE: &str = "disconnect-queue";

/// A frame submitted to a connection's output, as its records name it
/// (`DISCONNECT`, `PUBLISH:<topic>`, or its first byte), with its producer;
/// `None` unless this thread records `disconnect-queue`.
#[cfg(feature = "model-trace")]
fn trace_queue_frame(producer: Producer, bytes: &[u8]) -> Option<(bool, String)> {
    if !crate::model_trace::recording(DISCONNECT_QUEUE) {
        return None;
    }
    let name = match bytes.first() {
        Some(0xe0) => "DISCONNECT".to_owned(),
        Some(first) if first >> 4 == 3 && bytes.len() >= 4 => {
            let len = usize::from(u16::from_be_bytes([bytes[2], bytes[3]]));
            let topic = bytes.get(4..4 + len).unwrap_or_default();
            format!("PUBLISH:{}", String::from_utf8_lossy(topic))
        }
        first => format!("0x{:02x}", first.copied().unwrap_or(0)),
    };
    Some((producer.of_shard(), name))
}

/// The record of a submission's admission or refusal, with the queue's
/// length after it (`Admit`, `Refused`... and `Shard...` for the shard).
#[cfg(feature = "model-trace")]
fn trace_queue_record(
    traced: Option<(bool, String)>,
    label: &'static str,
    queued: usize,
) -> Option<crate::model_trace::Record> {
    let (shard, frame) = traced?;
    let obs = serde_json::json!({"frame": frame, "queued": queued});
    Some(if shard {
        let label = match label {
            "Admit" => "ShardAdmit",
            "Refused" => "ShardRefused",
            "RefusedClosing" => "ShardRefusedClosing",
            _ => "ShardRefusedFull",
        };
        crate::model_trace::Record::new(crate::model_trace::Actor::Shard(1), label, obs).shard(1)
    } else {
        crate::model_trace::Record::new(crate::model_trace::Actor::Coord, label, obs)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session_time::testing::{FakeClock, system, ticks_of};
    use crate::session_time::{SessionClock, TimeError};
    use mqttiumd_contract::ids::{
        ConnectionGeneration, EffectSeq, LogicalOwnerId, RunEpoch, SessionId,
    };
    use mqttiumd_contract::packet::SharedBytes;
    use mqttiumd_store_api::SessionClockReading;
    use std::cell::Cell;
    use std::net::{Shutdown, TcpListener};
    use std::thread;
    use std::time::{Duration, Instant};

    fn pair() -> (Connection, TcpStream) {
        pair_with_clock(system())
    }

    pub(super) fn socket_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        (server, peer)
    }

    fn pair_with_clock(clock: Arc<BrokerClock>) -> (Connection, TcpStream) {
        let (server, peer) = socket_pair();
        (spawn_with_clock(server, clock).unwrap(), peer)
    }

    fn manual_pair() -> (Connection, TcpStream) {
        // Only the test drives this connection and reserves its I/O credits.
        let (server, peer) = socket_pair();
        let (_, connection) = open(server, Wake::new(), None, false).unwrap();
        (connection, peer)
    }

    /// The mark changes at every record (`Connection::heard_mark`), two
    /// records read on a frozen clock, at the same instant, among them.
    #[test]
    fn two_records_at_one_instant_give_two_marks() {
        let heard = crate::sync::AtomicU64::new(0);
        store_heard(&heard, 41);
        let first = heard.load(Ordering::Relaxed);
        store_heard(&heard, 41);
        let second = heard.load(Ordering::Relaxed);
        assert_ne!(second, first, "two records left the mark unchanged");
        assert_eq!(first, 42, "the first record stores its instant");
    }

    /// Every connection keeps the place of a shard route, whatever the
    /// number of shards. Without shards it pays a pointer for it, not the
    /// route itself.
    #[test]
    fn a_connection_pays_one_pointer_for_the_place_of_its_shard_route() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let connection = spawn(listener.accept().unwrap().0).unwrap();
        let place = std::mem::size_of_val(&connection.core.shard_route);
        assert!(
            place <= 2 * std::mem::size_of::<usize>(),
            "the place of the shard route takes {place} bytes in each connection"
        );
        connection.close();
    }

    #[test]
    fn a_borrowed_ingress_batch_keeps_capacity_for_its_unconsumed_suffix() {
        let (connection, _peer) = pair();
        let packet = |id: u8| Incoming::Packet {
            first: 0x30,
            body: FrameBytes::from_slice(&[id]),
            observed: Ok(MessageTime { logical: 1 }),
        };
        let core = &connection.core;
        let mut fresh: Vec<_> = (0..INPUT_SLOTS as u8).map(packet).collect();
        let mut stalled = None;
        assert!(
            core.push_incoming_batch(&mut fresh, &mut stalled, None)
                .unwrap()
        );
        let mut batch = VecDeque::new();
        let mut loan = connection.incoming_batch().unwrap();
        loan.take(&mut batch, 8);
        assert_eq!(batch.len(), 8);
        // The producer runs again before the coordinator knows how much of
        // this batch it can consume. It must retain the new packet itself.
        assert_eq!(core.incoming_free_slots(), 0);
        let new = core.push_incoming_one(packet(INPUT_SLOTS as u8)).unwrap();
        assert!(new.is_some());
        batch.pop_front().unwrap();
        loan.finish(&mut batch);
        assert_eq!(core.incoming_free_slots(), 1);
        assert!(core.push_incoming_one(new.unwrap()).unwrap().is_none());
        let mut all = VecDeque::new();
        connection.drain_incoming(&mut all, INPUT_SLOTS);
        let ids: Vec<_> = all
            .into_iter()
            .map(|item| match item {
                Incoming::Packet { body, .. } => body[0],
                _ => panic!("expected the ordered input stream"),
            })
            .collect();
        assert_eq!(ids, (1..=INPUT_SLOTS as u8).collect::<Vec<_>>());
    }

    #[test]
    fn fresh_reports_reach_the_coordinator_while_input_waits() {
        let (connection, _peer) = pair();
        let (effect, key) = correlation(1).unwrap();
        let mut stalled = Some(Box::new(StalledState {
            held: VecDeque::from([Incoming::Authenticated {
                since: Instant::now(),
                elapsed: Duration::ZERO,
            }]),
            ..StalledState::default()
        }));
        let mut fresh = vec![
            Report::Progress(WireProgress {
                effect,
                connection: key,
            }),
            Report::Written(Written::Complete {
                correlation: Some((effect, key)),
                bytes: 4,
            }),
        ];
        assert!(
            connection
                .core
                .flush_reports(&mut fresh, &mut stalled)
                .unwrap()
        );
        assert!(
            fresh.is_empty(),
            "the reactor reuses its scratch after this call"
        );
        assert_eq!(stalled.as_ref().unwrap().held.len(), 1);
        let mut progress = Vec::new();
        connection.drain_wire_progress(&mut progress, WIRE_PROGRESS_SLOTS);
        assert!(matches!(progress.as_slice(), [p] if (p.effect, p.connection) == (effect, key)));
        let mut written = Vec::new();
        connection.drain_written(&mut written, WRITTEN_SLOTS);
        assert!(
            matches!(written.as_slice(), [Written::Complete { correlation: Some(ids), bytes: 4 }] if *ids == (effect, key))
        );
    }

    #[test]
    fn fresh_reports_preserve_lane_capacity_and_retry_in_order() {
        let (connection, _peer) = pair();
        let mut stalled = None;
        let flush = |fresh: &mut Vec<Report>, stalled: &mut Option<Box<StalledState>>| {
            connection.core.flush_reports(fresh, stalled).unwrap()
        };
        let complete = |n| {
            Report::Written(Written::Complete {
                correlation: correlation(n),
                bytes: 4,
            })
        };
        let progress = |n| {
            let (effect, connection) = correlation(n).unwrap();
            Report::Progress(WireProgress { effect, connection })
        };
        for count in 1..WRITTEN_SLOTS {
            flush(&mut vec![complete(count as u64)], &mut stalled);
        }
        for count in 1..WIRE_PROGRESS_SLOTS {
            flush(&mut vec![progress(count as u64)], &mut stalled);
        }

        // One free slot per lane. The last completion stays behind the first
        // progress that cannot fit, even when written slots become available.
        let mut fresh = vec![
            complete(1101),
            progress(1102),
            progress(1103),
            complete(1104),
        ];
        flush(&mut fresh, &mut stalled);
        assert!(fresh.is_empty());
        assert_eq!(stalled.as_ref().map(|s| s.reports.len()), Some(2));
        let mut written = Vec::new();
        assert_eq!(
            connection.drain_written(&mut written, WRITTEN_SLOTS),
            DrainStatus::Empty
        );
        assert_eq!(written.len(), WRITTEN_SLOTS);
        assert!(
            matches!(written.last(), Some(Written::Complete { correlation: id, .. }) if *id == correlation(1101))
        );
        assert!(!flush(&mut fresh, &mut stalled));

        let mut wire = Vec::new();
        connection.drain_wire_progress(&mut wire, WIRE_PROGRESS_SLOTS);
        assert_eq!(wire.len(), WIRE_PROGRESS_SLOTS);
        assert_eq!(wire.last().unwrap().effect, correlation(1102).unwrap().0);
        fresh.push(complete(1105));
        assert!(flush(&mut fresh, &mut stalled));
        assert!(stalled.is_none());
        wire.clear();
        connection.drain_wire_progress(&mut wire, WIRE_PROGRESS_SLOTS);
        assert!(matches!(wire.as_slice(), [p] if p.effect == correlation(1103).unwrap().0));
        written.clear();
        connection.drain_written(&mut written, WRITTEN_SLOTS);
        assert!(matches!(written.as_slice(),
            [Written::Complete { correlation: a, .. }, Written::Complete { correlation: b, .. }]
            if *a == correlation(1104) && *b == correlation(1105)));
    }

    #[test]
    fn a_full_batch_can_return_an_ordered_suffix_after_the_producer_closes() {
        let (connection, _peer) = pair();
        let core = &connection.core;
        let mut initial: Vec<_> = (0..INPUT_SLOTS)
            .map(|_| Incoming::Authenticated {
                since: Instant::now(),
                elapsed: Duration::ZERO,
            })
            .collect();
        assert!(
            core.push_incoming_batch(&mut initial, &mut None, None)
                .unwrap()
        );

        let mut items = VecDeque::new();
        let mut batch = connection.incoming_batch().unwrap();
        batch.take(&mut items, INPUT_SLOTS);
        assert_eq!(
            core.incoming_free_slots(),
            0,
            "empty queue with all credits borrowed"
        );
        core.finish_task(None, "reader_closed", []);
        items.pop_front().unwrap();
        batch.finish(&mut items);
        assert_eq!(core.incoming_free_slots(), 1);

        // The next turn exits early. Drop retires exactly its currently
        // borrowed item; the rest of the lane precedes the terminal status.
        batch.take(&mut items, 1);
        items.clear();
        drop(batch);
        assert_eq!(core.incoming_free_slots(), 2);
        connection.drain_incoming(&mut items, INPUT_SLOTS);
        assert_eq!(items.len(), INPUT_SLOTS - 2);
        assert!(
            items
                .iter()
                .all(|item| matches!(item, Incoming::Authenticated { .. }))
        );
        assert_eq!(core.incoming_free_slots(), INPUT_SLOTS);
        items.clear();
        assert!(matches!(
            connection.drain_incoming(&mut items, 1),
            DrainStatus::Disconnected
        ));
    }

    #[test]
    fn a_shard_can_receive_a_delivery_ack_before_the_coordinator_takes_an_earlier_publish() {
        let (connection, _peer) = manual_pair();
        let (effect, key) = correlation(9).unwrap();
        let inbox = ShardInbox::new(Wake::new(), 3, 1);
        assert!(connection.install_shard_route(ShardIoRoute::new(
            effect.owner,
            key,
            Arc::clone(&inbox)
        )));
        let packet = |first, body: &[u8]| Incoming::Packet {
            first,
            body: FrameBytes::from_slice(body),
            observed: Ok(MessageTime { logical: 1 }),
        };
        let mut fresh = vec![
            packet(0x34, &[0, 1, b't', 0, 1, b'x']),
            packet(0x40, &[0, 9]),
            packet(0x62, &[0, 1]),
        ];
        let reservation = connection.core.reserve_shard_read(fresh.len());
        assert!(
            connection
                .core
                .push_incoming_batch(&mut fresh, &mut None, reservation)
                .unwrap()
        );
        let mut shard = VecDeque::new();
        assert_eq!(inbox.drain_into(&mut shard, 3), 1);
        assert!(matches!(shard.pop_front(), Some(ShardIoEvent::AckPacket {
            first: 0x40, connection, body, ..
        }) if connection == key && body.as_slice() == [0,9]));
        // The receive side still owns both QoS 2 inputs in their wire order.
        let mut incoming = VecDeque::new();
        connection.drain_incoming(&mut incoming, 3);
        let headers: Vec<_> = incoming
            .into_iter()
            .map(|packet| match packet {
                Incoming::Packet { first, .. } => first,
                _ => panic!("expected a coordinator packet"),
            })
            .collect();
        assert_eq!(headers, [0x34, 0x62]);
    }

    /// A connection routed to a shard whose acknowledgement credit is spent
    /// (by other connections of the shard, or its own earlier ACKs) still
    /// reads what needs no credit: a PINGREQ reaches the core, and keep-alive
    /// hears the client. Before an ACK can be known as one it is read; it
    /// waits in the task for credit, and what follows it waits behind it.
    #[test]
    fn a_shard_connection_without_ack_credit_still_reads_what_needs_none() {
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        let (effect, key) = correlation(9).unwrap();
        let inbox = ShardInbox::new(Wake::new(), 1, 1);
        assert!(connection.install_shard_route(ShardIoRoute::new(
            effect.owner,
            key,
            Arc::clone(&inbox)
        )));
        let spent = connection.core.reserve_shard_read(1).unwrap();
        assert_eq!(spent.remaining, 1);
        let mut scratch = ReactorScratch::new();
        let turns = |task: &mut Task, scratch: &mut ReactorScratch| {
            for _ in 0..8 {
                task.turn(scratch).unwrap();
            }
        };
        let firsts = |connection: &Connection| {
            let mut incoming = VecDeque::new();
            connection.drain_incoming(&mut incoming, 8);
            incoming
                .into_iter()
                .map(|packet| match packet {
                    Incoming::Packet { first, .. } => first,
                    _ => panic!("expected a packet"),
                })
                .collect::<Vec<_>>()
        };

        peer.write_all(&[0xc0, 0]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut read = Vec::new();
        while read.is_empty() && Instant::now() < deadline {
            turns(&mut task, &mut scratch);
            read = firsts(&connection);
        }
        assert_eq!(read, [0xc0], "a PINGREQ was not read without ACK credit");

        // An ACK, then a DISCONNECT: the ACK waits for credit, the DISCONNECT
        // behind it.
        peer.write_all(&[0x40, 2, 0, 9, 0xe0, 0]).unwrap();
        thread::sleep(Duration::from_millis(20));
        // The event of this arrival (`Driven::readable`).
        task.readable(false);
        turns(&mut task, &mut scratch);
        assert!(
            firsts(&connection).is_empty(),
            "the DISCONNECT passed the ACK"
        );
        let mut shard = VecDeque::new();
        assert_eq!(inbox.drain_into(&mut shard, 4), 0);
        drop(spent);
        turns(&mut task, &mut scratch);
        assert_eq!(inbox.drain_into(&mut shard, 4), 1);
        assert!(matches!(shard.pop_front(), Some(ShardIoEvent::AckPacket {
            first: 0x40, body, ..
        }) if body.as_slice() == [0, 9]));
        assert_eq!(firsts(&connection), [0xe0]);
    }

    #[test]
    fn sharded_ack_backpressure_preserves_the_unread_suffix_and_write_receipts() {
        let (connection, _peer) = manual_pair();
        let (effect, key) = correlation(9).unwrap();
        let inbox = ShardInbox::new(Wake::new(), 2, 1);
        assert!(connection.install_shard_route(ShardIoRoute::new(
            effect.owner,
            key,
            Arc::clone(&inbox)
        )));
        let packet = |first, index| Incoming::Packet {
            first,
            body: FrameBytes::from(vec![0, index]),
            observed: Ok(MessageTime { logical: 1 }),
        };
        let mut unread = vec![
            packet(0x40, 1),
            packet(0x40, 2),
            packet(0x40, 3),
            packet(0xe0, 0),
        ];
        let mut stalled = None;
        let read_turn = |unread: &mut Vec<Incoming>, stalled: &mut Option<Box<StalledState>>| {
            let reservation = connection.core.reserve_shard_read(unread.len()).unwrap();
            let mut batch: Vec<_> = unread.drain(..reservation.remaining).collect();
            connection
                .core
                .push_incoming_batch(&mut batch, stalled, Some(reservation))
                .unwrap();
        };
        read_turn(&mut unread, &mut stalled);
        assert_eq!(
            unread.len(),
            2,
            "the third ACK and the following DISCONNECT must wait for the shard"
        );
        let mut delivered = VecDeque::new();
        assert_eq!(inbox.drain_into(&mut delivered, 10), 2);
        assert!(
            connection
                .core
                .shard_route
                .get()
                .unwrap()
                .reserve_write(effect)
        );
        let mut written = vec![Report::Written(Written::Complete {
            correlation: Some((effect, key)),
            bytes: 4,
        })];
        assert!(
            connection
                .core
                .flush_reports(&mut written, &mut stalled)
                .unwrap()
        );
        assert_eq!(inbox.drain_into(&mut delivered, 10), 1);
        assert!(matches!(
            delivered.back(),
            Some(ShardIoEvent::Written { .. })
        ));
        read_turn(&mut unread, &mut stalled);
        assert_eq!(
            unread.len(),
            2,
            "moving ACKs to the shard's input lane must not free their credits"
        );
        assert_eq!(connection.outgoing_handle().pending_shard_acks(), 2);
        assert_eq!(connection.outgoing_handle().pending_shard_written(), 1);
        let first = delivered.pop_front().unwrap();
        assert!(
            matches!(&first, ShardIoEvent::AckPacket { body, .. } if body.as_slice() == [0, 1])
        );
        drop(first);
        read_turn(&mut unread, &mut stalled);
        assert_eq!(unread.len(), 1);
        assert_eq!(inbox.drain_into(&mut delivered, 10), 1);
        let ids: Vec<u8> = delivered
            .into_iter()
            .filter_map(|event| match event {
                ShardIoEvent::AckPacket { body, .. } => Some(body.as_slice()[1]),
                ShardIoEvent::Written { .. } => None,
            })
            .collect();
        assert_eq!(ids, [2, 3]);
        read_turn(&mut unread, &mut stalled);
        assert!(unread.is_empty());
        let mut coordinator = VecDeque::new();
        connection.drain_incoming(&mut coordinator, 10);
        assert!(matches!(
            coordinator.pop_front(),
            Some(Incoming::Packet { first: 0xe0, .. })
        ));
    }

    /// A frame of `bytes` whose end is reported.
    fn kept(effect: EffectId, connection: ConnectionKey, bytes: usize) -> Kept {
        Kept {
            correlation: Some((effect, connection)),
            report: WriteReport::Complete,
            bytes,
            payload: None,
            live: None,
        }
    }

    #[test]
    fn shard_socket_close_reports_only_admitted_unfinished_writes_once() {
        let (connection, _peer) = pair();
        let (finished, key) = correlation(1).unwrap();
        let (active, _) = correlation(2).unwrap();
        let (interrupted, _) = correlation(3).unwrap();
        let (refused, _) = correlation(4).unwrap();
        let inbox = ShardInbox::new(Wake::new(), 1, 3);
        assert!(connection.install_shard_route(ShardIoRoute::new(
            finished.owner,
            key,
            Arc::clone(&inbox)
        )));
        let route = connection.core.shard_route.get().unwrap();
        // Reserve precisely the three admitted occurrences. The active list
        // may still reference a write whose completion was already published.
        for id in [finished, active, interrupted] {
            assert!(route.reserve_write(id));
        }
        assert!(!route.reserve_write(refused));
        assert!(!connection.outgoing_handle().has_write_receipt_credit());
        let mut reports = vec![Report::Written(Written::Complete {
            correlation: Some((finished, key)),
            bytes: 4,
        })];
        connection
            .core
            .flush_reports(&mut reports, &mut None)
            .unwrap();
        connection.core.finish_task(
            None,
            "eof",
            [finished, active, refused].map(|id| kept(id, key, 4)),
        );
        let mut delivered = VecDeque::new();
        assert_eq!(
            inbox.drain_into(&mut delivered, 10),
            3,
            "exactly one terminal receipt per admitted write"
        );
        assert!(matches!(delivered.pop_front(), Some(ShardIoEvent::Written {
            written: Written::Complete { correlation: Some((id, _)), .. }, .. }) if id == finished));
        let failed: Vec<_> = delivered
            .into_iter()
            .map(|event| match event {
                ShardIoEvent::Written {
                    written:
                        Written::Failed {
                            correlation: Some((id, _)),
                            ..
                        },
                    ..
                } => id,
                _ => panic!("missing terminal failure"),
            })
            .collect();
        assert_eq!(failed, [active, interrupted]);
        assert_eq!(inbox.write_slots.load(Ordering::Acquire), 3);
        assert!(connection.outgoing_handle().has_write_receipt_credit());
        let late = Write {
            correlation: Some((refused, key)),
            expiry: None,
            report: WriteReport::Complete,
            live: None,
            bytes: FrameBytes::from(vec![0xc0, 0]),
            payload: None,
        };
        assert!(matches!(
            connection.outgoing_handle().try_send_outgoing(late),
            Err(TrySendError::Disconnected(_))
        ));
        assert_eq!(connection.outgoing_handle().pending_shard_written(), 0);
    }

    #[test]
    fn plain_write_failure_preserves_earlier_completions_in_the_same_turn() {
        // Drive the task directly so both frames share this exact output turn.
        let (connection, _peer) = manual_pair();
        let mut task = Task {
            core: Arc::clone(&connection.core),
            framing: Plain,
            clock: ticks_of(Arc::new(FakeClock::new(reading(100)))),
            leftover: None,
            parser: Parser::default(),
            stalled: None,
            active: None,
            read_owed: true,
            short_rests: false,
            may_hold_wakes: false,
            watermark: Watermark::default(),
            paused: None,
        };
        let (first, key) = correlation(1).unwrap();
        let (second, _) = correlation(2).unwrap();
        let inbox = ShardInbox::new(Wake::new(), 1, 2);
        assert!(connection.install_shard_route(ShardIoRoute::new(
            first.owner,
            key,
            Arc::clone(&inbox)
        )));
        let (bytes, mut expiry) = timed_frame();
        expiry.value_offset = Some(bytes.len());
        let output = connection.outgoing_handle();
        for (effect, expiry, bytes) in [
            (first, None, vec![0xd0, 0]),
            (second, Some(Box::new(expiry)), bytes),
        ] {
            output
                .try_send_outgoing(Write {
                    correlation: Some((effect, key)),
                    expiry,
                    bytes: FrameBytes::from(bytes),
                    payload: None,
                    report: WriteReport::Complete,
                    live: None,
                })
                .unwrap();
        }
        let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
        assert_eq!(code, "output_expiry_offset");
        Box::new(task).finish(code);
        let mut reports = VecDeque::new();
        assert_eq!(inbox.drain_into(&mut reports, 3), 2);
        assert!(
            matches!(reports.pop_front(), Some(ShardIoEvent::Written { written: Written::Complete { correlation: Some((id, _)), bytes: 2 }, .. }) if id == first)
        );
        assert!(
            matches!(reports.pop_front(), Some(ShardIoEvent::Written { written: Written::Failed { correlation: Some((id, _)), .. }, .. }) if id == second)
        );
    }

    /// Review SO3: a coalesced batch the socket took in part, its first
    /// frame whole. When the next write fails, the first frame is reported
    /// written and only the second failed, each once.
    #[test]
    fn a_failed_write_after_a_partial_batch_reports_its_whole_frames_written() {
        let (connection, _peer) = manual_pair();
        let mut task = manual_task(&connection);
        let (first, key) = correlation(1).unwrap();
        let (second, _) = correlation(2).unwrap();
        // The active batch as a write that took exactly the first frame
        // leaves it (`output_turn`, coalesced path).
        let mut active = Active::new(Write {
            correlation: None,
            bytes: FrameBytes::from(vec![0xd0, 0, 0xd0, 0]),
            payload: None,
            expiry: None,
            report: WriteReport::None,
            live: None,
        });
        active.batch = vec![kept(first, key, 2), kept(second, key, 2)];
        active.offset = 2;
        task.active = Some(Box::new(active));
        connection.core.stream.shutdown(Shutdown::Write).unwrap();
        let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
        Box::new(task).finish(code);
        let mut written = Vec::new();
        connection.drain_written(&mut written, 8);
        assert!(
            matches!(
                written.as_slice(),
                [
                    Written::Complete { correlation: Some((a, _)), bytes: 2 },
                    Written::Failed { correlation: Some((b, _)), .. },
                ] if *a == first && *b == second
            ),
            "{written:?}"
        );
    }

    /// Model transport-credit, mutation UnroutedStalledShard: one write
    /// carries a delivery shard's PUBREL and then a frame of the
    /// coordinator; the socket took the PUBREL whole and none of the other
    /// when the task ends. The PUBREL was written: its shard reads it
    /// Complete, once, and never Failed; the coordinator reads only the
    /// failure of its own frame; no reservation of the shard is left.
    #[test]
    fn a_retired_shard_frame_reaches_its_shard_complete_and_the_rest_fails_once() {
        let (connection, _peer) = manual_pair();
        let mut task = manual_task(&connection);
        let (coordinator, key) = correlation(2).unwrap();
        let shard = EffectId {
            owner: LogicalOwnerId::new(2),
            sequence: EffectSeq::new(1),
            ..coordinator
        };
        let inbox = ShardInbox::new(Wake::new(), 1, 2);
        assert!(connection.install_shard_route(ShardIoRoute::new(
            shard.owner,
            key,
            Arc::clone(&inbox)
        )));
        connection
            .outgoing_handle()
            .try_send_outgoing(Write {
                correlation: Some((shard, key)),
                bytes: FrameBytes::from(vec![0x62, 2, 0, 1]),
                payload: None,
                expiry: None,
                report: WriteReport::Complete,
                live: None,
            })
            .unwrap();
        connection
            .try_send_outgoing(Write {
                correlation: Some((coordinator, key)),
                bytes: FrameBytes::from(vec![0xd0, 0]),
                payload: None,
                expiry: None,
                report: WriteReport::Complete,
                live: None,
            })
            .unwrap();
        // The task takes both for one write (`output_turn`, coalesced
        // path), which the socket took up to the PUBREL's last byte.
        let mut batch = Vec::new();
        connection
            .core
            .pop_outgoing_batch(&mut batch, true, COALESCE_BYTES, MAX_COALESCE_FRAMES)
            .unwrap();
        assert_eq!(batch.len(), 2, "set-up: one write of both frames");
        let mut bytes = Vec::new();
        for frame in &batch {
            frame.append_to_vec(&mut bytes);
        }
        let mut active = Active::new(Write {
            correlation: None,
            bytes: FrameBytes::from(bytes),
            payload: None,
            expiry: None,
            report: WriteReport::None,
            live: None,
        });
        active.batch = batch.drain(..).map(Kept::from).collect();
        active.offset = 4;
        task.active = Some(Box::new(active));
        connection.core.stream.shutdown(Shutdown::Write).unwrap();
        let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
        Box::new(task).finish(code);
        let mut events = VecDeque::new();
        inbox.drain_into(&mut events, 8);
        let events: Vec<String> = events
            .iter()
            .map(|event| match event {
                ShardIoEvent::Written { written, .. } => format!("{written:?}"),
                ShardIoEvent::AckPacket { .. } => "AckPacket".to_owned(),
            })
            .collect();
        assert!(
            matches!(events.as_slice(), [only] if only.starts_with("Complete") && only.contains("bytes: 4")),
            "the shard's written PUBREL: {events:?}"
        );
        let mut written = Vec::new();
        connection.drain_written(&mut written, 8);
        assert!(
            matches!(
                written.as_slice(),
                [Written::Failed { correlation: Some((id, _)), .. }] if *id == coordinator
            ),
            "the coordinator's lane: {written:?}"
        );
    }

    // The tests below drive one plain task by hand, with no route to a
    // shard: the coordinator is the only producer of frames and the only
    // consumer of receipts (models/transport-credit, models/takeover).

    pub(super) fn manual_task(connection: &Connection) -> Task {
        Task {
            core: Arc::clone(&connection.core),
            framing: Plain,
            clock: ticks_of(Arc::new(FakeClock::new(reading(100)))),
            leftover: None,
            parser: Parser::default(),
            stalled: None,
            active: None,
            read_owed: true,
            short_rests: false,
            may_hold_wakes: false,
            watermark: Watermark::default(),
            paused: None,
        }
    }

    fn pingresp(sequence: u64) -> Write {
        Write {
            correlation: correlation(sequence),
            bytes: FrameBytes::from_slice(&[0xd0, 0]),
            payload: None,
            expiry: None,
            report: WriteReport::Complete,
            live: None,
        }
    }

    /// Leaves no room in the receipt lane, as a core that collects nothing.
    fn fill_written_lane(connection: &Connection) {
        for filler in 0..WRITTEN_SLOTS as u64 {
            let mut fresh = vec![Report::Written(Written::Complete {
                correlation: correlation(10_000 + filler),
                bytes: 2,
            })];
            assert!(
                connection
                    .core
                    .flush_reports(&mut fresh, &mut None)
                    .unwrap()
            );
        }
    }

    fn completed(written: &[Written]) -> Vec<Option<(EffectId, ConnectionKey)>> {
        written
            .iter()
            .map(|receipt| match receipt {
                Written::Complete { correlation, .. } => *correlation,
                other => panic!("expected a completion, got {other:?}"),
            })
            .collect()
    }

    #[test]
    fn a_full_output_queue_refuses_a_frame_until_the_task_takes_one() {
        // No reactor drives this connection: the queue keeps what it accepts.
        let (connection, _peer) = manual_pair();
        for sequence in 0..OUTPUT_SLOTS as u64 {
            connection.try_send_outgoing(pingresp(sequence)).unwrap();
        }
        let refused = match connection.try_send_outgoing(pingresp(1000)) {
            Err(TrySendError::Full(frame)) => frame,
            other => panic!("a full queue accepted a frame or was closed: {other:?}"),
        };
        assert_eq!(
            refused.correlation,
            correlation(1000),
            "the refused frame comes back intact"
        );
        let mut taken = Vec::new();
        connection
            .core
            .pop_outgoing_batch(&mut taken, false, COALESCE_BYTES, MAX_COALESCE_FRAMES)
            .unwrap();
        assert_eq!(taken.len(), 1);
        connection.try_send_outgoing(refused).unwrap();
        assert!(matches!(
            connection.try_send_outgoing(pingresp(1001)),
            Err(TrySendError::Full(_))
        ));
    }

    #[test]
    fn a_finished_task_seals_its_queue_and_fails_each_admitted_frame_once() {
        let (connection, mut peer) = manual_pair();
        let task = manual_task(&connection);
        connection.try_send_outgoing(pingresp(1)).unwrap();
        connection.try_send_outgoing(pingresp(2)).unwrap();
        // The task ends before it took either frame.
        Box::new(task).finish("eof");
        // A frame submitted afterwards is refused. Accepted, it would wait
        // in a queue nothing reads and get no receipt.
        assert!(matches!(
            connection.try_send_outgoing(pingresp(3)),
            Err(TrySendError::Disconnected(frame)) if frame.correlation == correlation(3)
        ));
        let mut written = Vec::new();
        assert_eq!(
            connection.drain_written(&mut written, WRITTEN_SLOTS),
            DrainStatus::Empty
        );
        let failed: Vec<_> = written
            .iter()
            .map(|receipt| match receipt {
                Written::Failed {
                    correlation,
                    code: "eof",
                } => *correlation,
                other => panic!("expected a failure, got {other:?}"),
            })
            .collect();
        assert_eq!(failed, [correlation(1), correlation(2)]);
        written.clear();
        assert_eq!(
            connection.drain_written(&mut written, WRITTEN_SLOTS),
            DrainStatus::Disconnected
        );
        assert!(written.is_empty());
        // The socket was shut before the queue was emptied: no queued frame left.
        peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        assert_eq!(peer.read(&mut [0u8; 2]).unwrap(), 0);
    }

    #[test]
    fn a_turn_offers_its_receipts_together_and_takes_no_frame_while_one_is_refused() {
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        fill_written_lane(&connection);
        // Two frames one write can carry, then two that are written alone.
        let large = |sequence: u64| Write {
            payload: Some(
                SharedBytes::copy_from(
                    &[7; SEGMENTED_PAYLOAD_THRESHOLD + 1],
                    SEGMENTED_PAYLOAD_THRESHOLD + 1,
                )
                .unwrap(),
            ),
            ..pingresp(sequence)
        };
        for frame in [pingresp(1), pingresp(2), large(3), large(4)] {
            connection.try_send_outgoing(frame).unwrap();
        }
        let turn = task.turn(&mut ReactorScratch::new()).unwrap();
        assert!(turn.progress && turn.deadline.is_some());
        // Every frame left in this one turn, before any receipt was offered.
        let mut bytes = vec![0; 2 * 2 + 2 * (2 + SEGMENTED_PAYLOAD_THRESHOLD + 1)];
        peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        peer.read_exact(&mut bytes).unwrap();
        // The lane had no room: the task keeps the receipts of four frames.
        assert_eq!(task.stalled.as_ref().map(|s| s.reports.len()), Some(4));
        // A fifth frame stays in the queue while those receipts wait.
        connection.try_send_outgoing(pingresp(5)).unwrap();
        // The wait of the refused receipts is not what this test measures.
        task.stalled.as_mut().unwrap().stalled_since = None;
        let turn = task.turn(&mut ReactorScratch::new()).unwrap();
        assert!(!turn.progress && turn.deadline.is_some());
        assert_eq!(connection.core.outgoing.lock().unwrap().queue.len(), 1);
        assert_eq!(task.stalled.as_ref().map(|s| s.reports.len()), Some(4));
        // The core collects: the receipts leave in order, then the frame.
        let mut written = Vec::new();
        connection.drain_written(&mut written, WRITTEN_SLOTS);
        assert_eq!(written.len(), WRITTEN_SLOTS);
        assert!(task.turn(&mut ReactorScratch::new()).unwrap().progress);
        assert!(task.stalled.is_none());
        written.clear();
        connection.drain_written(&mut written, WRITTEN_SLOTS);
        assert_eq!(
            completed(&written),
            [1, 2, 3, 4, 5].map(correlation),
            "receipts in the order of their frames"
        );
        let mut last = [0u8; 2];
        peer.read_exact(&mut last).unwrap();
        assert_eq!(last, [0xd0, 0]);
    }

    #[test]
    fn a_receipt_refused_for_the_whole_wait_ends_the_task_and_its_facts_go_past_the_full_lane() {
        let (connection, _peer) = manual_pair();
        let mut task = manual_task(&connection);
        fill_written_lane(&connection);
        connection.try_send_outgoing(pingresp(1)).unwrap();
        assert!(task.turn(&mut ReactorScratch::new()).unwrap().progress);
        // The completion of the first frame is refused; a second frame waits.
        assert_eq!(task.stalled.as_ref().map(|s| s.reports.len()), Some(1));
        connection.try_send_outgoing(pingresp(2)).unwrap();
        // The core has collected nothing for the whole wait.
        task.stalled.as_mut().unwrap().stalled_since = Some(
            Instant::now()
                .checked_sub(RESULT_WAIT)
                .expect("a monotonic clock older than the wait"),
        );
        let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
        assert_eq!(code, "write_result_queue_full");
        Box::new(task).finish(code);
        // The lane had no room for the terminal facts, and nothing follows
        // them: they go past its slots, behind what it held. The
        // completion of the first frame and the failure of the second.
        let mut written = Vec::new();
        assert_eq!(
            connection.drain_written(&mut written, WRITTEN_SLOTS + 2),
            DrainStatus::Empty
        );
        assert_eq!(
            completed(&written[..WRITTEN_SLOTS]),
            (0..WRITTEN_SLOTS as u64)
                .map(|filler| correlation(10_000 + filler))
                .collect::<Vec<_>>()
        );
        assert!(
            matches!(&written[WRITTEN_SLOTS..], [
                Written::Complete { correlation: first, bytes: 2 },
                Written::Failed { correlation: second, code: "write_result_queue_full" },
            ] if *first == correlation(1) && *second == correlation(2)),
            "{:?}",
            &written[WRITTEN_SLOTS..]
        );
        written.clear();
        assert_eq!(
            connection.drain_written(&mut written, WRITTEN_SLOTS),
            DrainStatus::Disconnected
        );
        assert!(written.is_empty());
    }

    /// A frame written whole while the progress lane has no room: its
    /// progress and its completion wait in the task. The core closes the
    /// connection before it collects anything: the completion of the bytes
    /// already written reaches the core once, and no failure of that frame.
    #[test]
    fn a_completion_held_behind_a_full_progress_lane_survives_the_close() {
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        for filler in 0..WIRE_PROGRESS_SLOTS as u64 {
            let (effect, connection_key) = correlation(20_000 + filler).unwrap();
            let mut fresh = vec![Report::Progress(WireProgress {
                effect,
                connection: connection_key,
            })];
            assert!(
                connection
                    .core
                    .flush_reports(&mut fresh, &mut None)
                    .unwrap()
            );
        }
        connection
            .try_send_outgoing(Write {
                report: WriteReport::CompleteAndWireProgress,
                live: None,
                ..pingresp(1)
            })
            .unwrap();
        assert!(task.turn(&mut ReactorScratch::new()).unwrap().progress);
        let mut frame = [0u8; 2];
        peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        peer.read_exact(&mut frame).unwrap();
        assert_eq!(frame, [0xd0, 0], "set-up: the frame left whole");
        assert_eq!(
            task.stalled.as_ref().map(|s| s.reports.len()),
            Some(2),
            "set-up: its progress and its completion wait in the task"
        );
        connection.close();
        let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
        assert_eq!(code, "cancelled");
        Box::new(task).finish(code);
        let mut written = Vec::new();
        connection.drain_written(&mut written, WRITTEN_SLOTS);
        let receipts: Vec<_> = written
            .iter()
            .filter(|receipt| match receipt {
                Written::Complete { correlation: c, .. }
                | Written::Failed { correlation: c, .. } => *c == correlation(1),
                _ => false,
            })
            .collect();
        assert!(
            matches!(receipts.as_slice(), [Written::Complete { bytes: 2, .. }]),
            "one completion of the written frame, no failure: {written:?}"
        );
    }

    #[test]
    fn a_frame_that_cannot_start_fails_once_and_the_frame_before_it_keeps_its_completion() {
        let (connection, _peer) = manual_pair();
        let mut task = manual_task(&connection);
        let (bytes, mut expiry) = timed_frame();
        expiry.value_offset = Some(bytes.len());
        connection.try_send_outgoing(pingresp(1)).unwrap();
        connection
            .try_send_outgoing(Write {
                correlation: correlation(2),
                bytes: FrameBytes::from(bytes),
                payload: None,
                expiry: Some(Box::new(expiry)),
                report: WriteReport::Complete,
                live: None,
            })
            .unwrap();
        let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
        assert_eq!(code, "output_expiry_offset");
        Box::new(task).finish(code);
        let mut written = Vec::new();
        connection.drain_written(&mut written, WRITTEN_SLOTS);
        assert!(
            matches!(written.as_slice(), [
                Written::Complete { correlation: first, bytes: 2 },
                Written::Failed { correlation: second, code: "output_expiry_offset" },
            ] if *first == correlation(1) && *second == correlation(2)),
            "one terminal receipt per frame, in order: {written:?}"
        );
    }

    #[test]
    fn a_closed_plain_connection_is_shut_when_its_reason_reads_and_writes_nothing_more() {
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        connection.try_send_outgoing(pingresp(1)).unwrap();
        // The owner closes while the frame is still queued.
        connection.close();
        assert_eq!(connection.terminal_reason(), Some("cancelled"));
        // The reason reads: the socket is already shut, whatever the task does.
        peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        assert_eq!(peer.read(&mut [0u8; 2]).unwrap(), 0);
        let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
        assert_eq!(code, "cancelled");
        Box::new(task).finish(code);
        let mut written = Vec::new();
        connection.drain_written(&mut written, WRITTEN_SLOTS);
        assert!(
            matches!(written.as_slice(), [Written::Failed { correlation: queued, code: "cancelled" }]
                if *queued == correlation(1)),
            "the queued frame fails once: {written:?}"
        );
    }

    fn control() -> AtomicBool {
        AtomicBool::new(false)
    }

    pub(super) fn reading(tick: u64) -> SessionClockReading {
        SessionClockReading {
            domain: [1; 32],
            tick,
            civil: tick,
        }
    }

    pub(super) fn timed_frame() -> (Vec<u8>, WriteExpiry) {
        let encoded = codec::encode_qos0_expiring(
            &SharedBytes::copy_from(b"t", 1).unwrap(),
            &SharedBytes::copy_from(b"payload", 7).unwrap(),
            false,
            Some(2),
        )
        .unwrap();
        (
            encoded.bytes,
            WriteExpiry {
                expiry: MessageExpiry {
                    observed: MessageTime { logical: 100 },
                    interval: 2,
                },
                value_offset: encoded.expiry_value_offset,
                started: false,
            },
        )
    }

    fn correlation(sequence: u64) -> Option<(EffectId, ConnectionKey)> {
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

    fn incoming(connection: &Connection) -> Incoming {
        connection
            .incoming
            .recv_timeout(Duration::from_millis(600))
            .unwrap()
    }

    fn refused(connection: &Connection, expected: &str) {
        match incoming(connection) {
            Incoming::Refused { code } => assert_eq!(code, expected),
            packet => panic!("expected a refused header, got {packet:?}"),
        }
    }

    /// The peer's end of input, which leaves the transport open for output.
    pub(super) fn input_ended(connection: &Connection, expected: &str) {
        match incoming(connection) {
            Incoming::InputEnded { code } => assert_eq!(code, expected),
            packet => panic!("expected the end of the input, got {packet:?}"),
        }
        assert!(
            !connection.is_finished(),
            "{:?}",
            connection.terminal_reason()
        );
    }

    fn finish(connection: &mut Connection) {
        let deadline = Instant::now() + Duration::from_millis(600);
        while !connection.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(2));
        }
        assert!(
            connection.join_finished(),
            "socket tasks outlived cancellation budget"
        );
    }

    #[test]
    fn every_zero_progress_retry_rechecks_expiry_before_any_byte_can_leave() {
        for error_kind in [io::ErrorKind::WouldBlock, io::ErrorKind::Interrupted] {
            let clock = Arc::new(FakeClock::new(reading(100)));
            let (mut bytes, expiry) = timed_frame();
            let attempts = Cell::new(0);
            let result = write_attempts(
                &mut bytes,
                Some(expiry),
                &control(),
                &ticks_of(clock.clone()),
                |_, _| {
                    attempts.set(attempts.get() + 1);
                    assert_eq!(attempts.get(), 1, "expired zero-progress retry reached I/O");
                    clock.set(reading(expiry.expiry.deadline()));
                    Err(io::Error::from(error_kind))
                },
            );
            assert_eq!(result, Err(WriteFailure::NotStarted));
            assert_eq!(attempts.get(), 1);
        }
    }

    #[test]
    fn expired_retained_publication_never_reaches_the_first_socket_attempt() {
        let (_, expiry) = timed_frame();
        let encoded = codec::encode_qos0_expiring(
            &SharedBytes::copy_from(b"t", 1).unwrap(),
            &SharedBytes::copy_from(b"retained", 8).unwrap(),
            true,
            Some(2),
        )
        .unwrap();
        let mut bytes = encoded.bytes;
        assert_eq!(bytes[0] & 1, 1, "retained fixture must preserve RETAIN");
        let expiry = WriteExpiry {
            value_offset: encoded.expiry_value_offset,
            ..expiry
        };
        let clock = Arc::new(FakeClock::new(reading(expiry.expiry.deadline())));
        let result = write_attempts(
            &mut bytes,
            Some(expiry),
            &control(),
            &ticks_of(clock.clone()),
            |_, _| panic!("expired_retained_reached_socket"),
        );
        assert_eq!(
            result,
            Err(WriteFailure::NotStarted),
            "expired_retained_missing_certain_disposal"
        );
    }

    #[test]
    fn first_positive_progress_freezes_the_value_and_finishes_after_expiry() {
        let clock = Arc::new(FakeClock::new(reading(1_000_000_100)));
        let (mut bytes, expiry) = timed_frame();
        let original = bytes.clone();
        let attempts = Cell::new(0);
        let mut observed = Vec::new();
        let result = write_attempts(
            &mut bytes,
            Some(expiry),
            &control(),
            &ticks_of(clock.clone()),
            |part, _| {
                attempts.set(attempts.get() + 1);
                let count = if attempts.get() == 1 { 1 } else { part.len() };
                observed.extend_from_slice(&part[..count]);
                // The blocking first attempt was authorized while fresh. Its
                // positive result can arrive after the deadline, and nothing
                // reads the clock after it.
                clock.set(reading(expiry.expiry.deadline()));
                clock.fail(TimeError::ClockUnavailable);
                Ok(count)
            },
        );
        assert_eq!(result, Ok(()));
        assert_eq!(attempts.get(), 2);
        assert_eq!(observed, bytes);
        assert_eq!(
            &bytes[expiry.value_offset.unwrap()..expiry.value_offset.unwrap() + 4],
            &1u32.to_be_bytes()
        );
        assert_eq!(
            &bytes[..expiry.value_offset.unwrap()],
            &original[..expiry.value_offset.unwrap()]
        );
        assert_eq!(
            &bytes[expiry.value_offset.unwrap() + 4..],
            &original[expiry.value_offset.unwrap() + 4..]
        );
    }

    #[test]
    fn a_clock_that_cannot_be_read_sends_nothing_and_expires_nothing() {
        for started in [false, true] {
            let clock = Arc::new(FakeClock::new(reading(100)));
            clock.fail(TimeError::ClockUnavailable);
            let (mut bytes, mut expiry) = timed_frame();
            expiry.started = started;
            assert_eq!(
                write_attempts(
                    &mut bytes,
                    Some(expiry),
                    &control(),
                    &ticks_of(clock),
                    |_, _| panic!("a write without a time"),
                ),
                Err(WriteFailure::Failed("session_clock_unavailable"))
            );
        }
    }

    #[test]
    fn a_known_started_exchange_replays_with_zero_after_its_expiry() {
        let (mut bytes, mut expiry) = timed_frame();
        expiry.started = true;
        let clock = Arc::new(FakeClock::new(reading(expiry.expiry.deadline())));
        let attempts = Cell::new(0);
        assert_eq!(
            write_attempts(
                &mut bytes,
                Some(expiry),
                &control(),
                &ticks_of(clock),
                |part, _| {
                    attempts.set(attempts.get() + 1);
                    assert_eq!(
                        &part[expiry.value_offset.unwrap()..expiry.value_offset.unwrap() + 4],
                        &[0; 4]
                    );
                    Ok(part.len())
                },
            ),
            Ok(())
        );
        assert_eq!(attempts.get(), 1);
    }

    #[test]
    fn expiry_without_a_property_still_gates_a_legacy_write() {
        let (_, mut expiry) = timed_frame();
        expiry.value_offset = None;
        let clock = Arc::new(FakeClock::new(reading(100)));
        let frame = b"\x30\x05\x00\x01t\0\xff";
        let mut bytes = frame.to_vec();
        assert_eq!(
            prepare_expiry(&mut bytes, expiry, &ticks_of(clock.clone())),
            Ok(())
        );
        assert_eq!(bytes, frame);
        clock.set(reading(expiry.expiry.deadline()));
        assert_eq!(
            prepare_expiry(&mut bytes, expiry, &ticks_of(clock.clone())),
            Err(WriteFailure::NotStarted),
        );
        assert_eq!(bytes, frame);
    }

    #[test]
    fn a_bad_expiry_value_offset_closes_without_touching_socket_bytes() {
        let (mut bytes, mut expiry) = timed_frame();
        expiry.value_offset = Some(usize::MAX);
        assert_eq!(
            write_attempts(
                &mut bytes,
                Some(expiry),
                &control(),
                &ticks_of(Arc::new(FakeClock::new(reading(100)))),
                |_, _| panic!("bad patch granted I/O"),
            ),
            Err(WriteFailure::Failed("output_expiry_offset"))
        );
    }

    #[test]
    fn expired_queued_publication_is_disposed_without_closing_the_transport() {
        let clock = Arc::new(FakeClock::new(reading(100)));
        let (mut connection, mut peer) = pair_with_clock(ticks_of(clock.clone()));
        connection.pause_wire_progress(true);
        connection
            .outgoing
            .send(Write {
                correlation: correlation(1),
                bytes: FrameBytes::from_slice(&[0xd0, 0]),
                payload: None,
                expiry: None,
                report: WriteReport::CompleteAndWireProgress,
                live: None,
            })
            .unwrap();
        let wait = Instant::now() + Duration::from_millis(600);
        while !connection.wire_progress_is_waiting() {
            assert!(
                Instant::now() < wait,
                "first frame never reached the queue barrier"
            );
            thread::sleep(Duration::from_millis(1));
        }
        let (bytes, expiry) = timed_frame();
        connection
            .outgoing
            .send(Write {
                correlation: correlation(2),
                bytes: FrameBytes::from(bytes),
                payload: None,
                expiry: Some(Box::new(expiry)),
                report: WriteReport::CompleteAndWireProgress,
                live: None,
            })
            .unwrap();
        connection
            .outgoing
            .send(Write {
                correlation: None,
                bytes: FrameBytes::from_slice(&[0xd0, 0]),
                payload: None,
                expiry: None,
                report: WriteReport::CompleteAndWireProgress,
                live: None,
            })
            .unwrap();
        clock.set(reading(expiry.expiry.deadline()));
        connection.pause_wire_progress(false);
        assert!(
            matches!(connection.written.recv_timeout(Duration::from_millis(600)).unwrap(), Written::Complete { correlation: value, .. } if value==correlation(1))
        );
        assert!(
            matches!(connection.written.recv_timeout(Duration::from_millis(600)).unwrap(), Written::NotStarted { correlation: value } if value==correlation(2))
        );
        assert!(matches!(
            connection
                .written
                .recv_timeout(Duration::from_millis(600))
                .unwrap(),
            Written::Complete {
                correlation: None,
                bytes: 2
            }
        ));
        let mut actual = [0; 4];
        peer.set_read_timeout(Some(Duration::from_millis(600)))
            .unwrap();
        peer.read_exact(&mut actual).unwrap();
        assert_eq!(actual, [0xd0, 0, 0xd0, 0]);
        peer.write_all(&[0xc0, 0]).unwrap();
        assert!(
            matches!(incoming(&connection), Incoming::Packet {first:0xc0, body,..} if body.is_empty())
        );
        assert!(!connection.core.is_cancelled());
        connection.close();
        finish(&mut connection);
    }

    /// Fills `stream` towards a peer that reads nothing, until it takes no
    /// more bytes.
    fn fill_socket(stream: &TcpStream) {
        stream.set_nonblocking(true).unwrap();
        let chunk = vec![0u8; 64 * 1024];
        let mut quiet = 0;
        while quiet < 3 {
            let mut took = 0usize;
            loop {
                match (&*stream).write(&chunk) {
                    Ok(count) => took += count,
                    Err(error) if retryable(&error) => break,
                    Err(error) => panic!("filling the socket: {error}"),
                }
            }
            quiet = if took == 0 { quiet + 1 } else { 0 };
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// A frame with `left` of its lifetime left on `clock`.
    fn frame_expiring_in(clock: &BrokerClock, left: Duration) -> (Vec<u8>, WriteExpiry) {
        let (bytes, mut expiry) = timed_frame();
        let now = clock.now().unwrap();
        let lived = Duration::from_secs(1).saturating_sub(left);
        expiry.expiry = MessageExpiry {
            observed: MessageTime {
                logical: now.logical - u64::try_from(lived.as_nanos()).unwrap(),
            },
            interval: 1,
        };
        (bytes, expiry)
    }

    /// The first byte of a frame with 40 ms of lifetime left meets a full
    /// socket, which stays full. The frame expires before its write budget:
    /// it is reported not started at its expiry, as the transport's 5 ms
    /// sweep used to observe, and the connection survives.
    #[test]
    fn an_unstarted_frame_that_expires_within_its_write_budget_is_not_started() {
        let clock = system();
        let (server, _peer) = socket_pair();
        fill_socket(&server);
        let mut connection = spawn_with_clock(server, clock.clone()).unwrap();
        let (bytes, expiry) = frame_expiring_in(clock.as_ref(), Duration::from_millis(40));
        let started = Instant::now();
        connection
            .outgoing
            .send(Write {
                correlation: correlation(1),
                bytes: FrameBytes::from(bytes),
                payload: None,
                expiry: Some(Box::new(expiry)),
                report: WriteReport::CompleteAndWireProgress,
                live: None,
            })
            .unwrap();
        let receipt = connection.written.recv_timeout(Duration::from_secs(1));
        assert!(
            matches!(&receipt, Ok(Written::NotStarted { correlation: value }) if *value == correlation(1)),
            "{receipt:?} after {:?}",
            started.elapsed()
        );
        assert!(
            started.elapsed() < TEST_WRITE_TIMEOUT,
            "reported after {:?}",
            started.elapsed()
        );
        thread::sleep(TEST_WRITE_TIMEOUT + Duration::from_millis(50));
        assert!(
            !connection.core.is_cancelled() && !connection.is_finished(),
            "the transport ended: {:?}",
            connection.terminal_reason()
        );
        connection.close();
        finish(&mut connection);
    }

    /// A socket write interrupted by a signal wrote nothing and says
    /// nothing of the socket's room: with no other edge to come, the frame
    /// is written well within its budget, whatever its shape (one write,
    /// a vectored header and payload, a frame with an expiry, a coalesced
    /// batch).
    #[test]
    fn an_interrupted_write_is_retried_without_another_edge() {
        let clock = system();
        let frame = |sequence: u64, payload: Option<&[u8]>| Write {
            correlation: correlation(sequence),
            bytes: FrameBytes::from_slice(&[0xd0, 0]),
            payload: payload.map(|bytes| SharedBytes::copy_from(bytes, bytes.len()).unwrap()),
            expiry: None,
            report: WriteReport::Complete,
            live: None,
        };
        for shape in ["single", "vectored", "expiring", "coalesced"] {
            let (mut connection, _peer) = pair_with_clock(clock.clone());
            // The socket's first writable edge is taken before the test.
            thread::sleep(Duration::from_millis(20));
            let frames = match shape {
                "single" => vec![frame(1, None)],
                "vectored" => vec![frame(1, Some(b"payload"))],
                "expiring" => {
                    let (bytes, expiry) =
                        frame_expiring_in(clock.as_ref(), Duration::from_millis(900));
                    vec![Write {
                        bytes: FrameBytes::from(bytes),
                        expiry: Some(Box::new(expiry)),
                        ..frame(1, None)
                    }]
                }
                _ => vec![frame(1, None), frame(2, None)],
            };
            let count = frames.len();
            connection.interrupt_writes(1);
            connection.hold_output(true);
            for write in frames {
                connection.outgoing.send(write).unwrap();
            }
            let started = Instant::now();
            connection.hold_output(false);
            for _ in 0..count {
                let receipt = connection.written.recv_timeout(Duration::from_secs(1));
                assert!(
                    matches!(receipt, Ok(Written::Complete { .. })),
                    "{shape}: {receipt:?} after {:?}",
                    started.elapsed()
                );
            }
            assert!(
                started.elapsed() < Duration::from_millis(100),
                "{shape}: written after {:?}",
                started.elapsed()
            );
            connection.close();
            finish(&mut connection);
        }
    }

    /// An unstarted frame with 40 ms of life whose first write a signal
    /// interrupts, the message clock passing its expiry meanwhile: the
    /// next attempt repeats the expiry check, the frame is reported not
    /// started and no byte of it leaves.
    #[test]
    fn an_interrupted_first_write_that_outlives_its_message_sends_nothing() {
        let start = reading(10_000_000_000);
        let fake = Arc::new(FakeClock::new(start));
        let clock = ticks_of(fake.clone());
        let (mut connection, mut peer) = pair_with_clock(clock.clone());
        // The socket's first writable edge is taken before the test.
        thread::sleep(Duration::from_millis(20));
        let (bytes, expiry) = frame_expiring_in(clock.as_ref(), Duration::from_millis(40));
        connection.interrupt_writes(1);
        connection.on_interrupted_write(move || {
            fake.set(SessionClockReading {
                tick: start.tick + 1_000_000_000,
                ..start
            });
        });
        connection
            .outgoing
            .send(Write {
                correlation: correlation(1),
                bytes: FrameBytes::from(bytes),
                payload: None,
                expiry: Some(Box::new(expiry)),
                report: WriteReport::CompleteAndWireProgress,
                live: None,
            })
            .unwrap();
        let receipt = connection.written.recv_timeout(Duration::from_secs(1));
        peer.set_nonblocking(true).unwrap();
        let mut sent = [0u8; 64];
        let read = peer.read(&mut sent);
        assert!(
            matches!(&receipt, Ok(Written::NotStarted { correlation: value }) if *value == correlation(1)),
            "{receipt:?}, the peer read {read:?}"
        );
        assert!(
            matches!(&read, Err(error) if error.kind() == io::ErrorKind::WouldBlock),
            "the peer read {read:?}"
        );
        connection.close();
        finish(&mut connection);
    }

    /// A plain transport task of `pool` on `stream`, as `spawn_plain`
    /// makes one on the shared reactors.
    fn spawn_plain_on(pool: &Reactors, stream: TcpStream, clock: Arc<BrokerClock>) -> Connection {
        spawn_plain_on_pool(
            pool,
            stream,
            clock,
            Wake::new(),
            None,
            true,
            false,
            TransportLimits {
                write: TEST_WRITE_TIMEOUT,
                ..TransportLimits::DEFAULT
            },
            Plain,
        )
        .unwrap()
    }

    /// Every write of a frame is interrupted by a signal while another
    /// transport of the same reactor has a frame ready. The reactor runs
    /// that one meanwhile, and the interrupted frame ends at one write
    /// timeout counted from its first attempt: an interruption takes no byte.
    #[test]
    fn repeated_interruptions_keep_one_write_budget_and_let_a_ready_peer_run() {
        let pool = Reactors::new(1).unwrap();
        let clock = system();
        let (server, _interrupted_peer) = socket_pair();
        let (other_server, mut other_peer) = socket_pair();
        let interrupted = spawn_plain_on(&pool, server, clock.clone());
        let mut other = spawn_plain_on(&pool, other_server, clock);
        // The sockets' first writable edges are taken before the test.
        thread::sleep(Duration::from_millis(20));
        let frame = |sequence: u64| Write {
            correlation: correlation(sequence),
            bytes: FrameBytes::from_slice(&[0xd0, 0]),
            payload: None,
            expiry: None,
            report: WriteReport::Complete,
            live: None,
        };
        interrupted.interrupt_writes(usize::MAX);
        let started = Instant::now();
        interrupted.outgoing.send(frame(1)).unwrap();
        thread::sleep(Duration::from_millis(5));
        other.outgoing.send(frame(2)).unwrap();
        other_peer
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut pingresp = [0u8; 2];
        other_peer.read_exact(&mut pingresp).unwrap();
        let other_at = started.elapsed();
        let deadline = Instant::now() + Duration::from_secs(2);
        while !interrupted.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        let ended_at = started.elapsed();
        let reason = interrupted.terminal_reason();
        interrupted.interrupt_writes(0);
        other.close();
        finish(&mut other);
        assert!(
            other_at < Duration::from_millis(100),
            "the ready transport waited {other_at:?} behind the interrupted one"
        );
        assert_eq!(reason, Some("write_timeout"), "after {ended_at:?}");
        assert!(
            ended_at < TEST_WRITE_TIMEOUT + Duration::from_millis(150),
            "the interrupted frame ended after {ended_at:?}: two write budgets"
        );
    }

    #[test]
    fn a_peer_ack_precedes_the_local_completion_receipt() {
        let clock = Arc::new(FakeClock::new(reading(100)));
        let (mut connection, mut peer) = pair_with_clock(ticks_of(clock));
        connection.pause_wire_progress(true);
        let (_, mut expiry) = timed_frame();
        let encoded = codec::encode_publish_expiring(
            mqttiumd_contract::ids::OutboundPacketId::new(7).unwrap(),
            &SharedBytes::copy_from(b"t", 1).unwrap(),
            &SharedBytes::copy_from(b"payload", 7).unwrap(),
            false,
            false,
            Some(2),
        )
        .unwrap();
        expiry.value_offset = encoded.expiry_value_offset;
        let bytes = encoded.bytes;
        let expected = bytes.clone();
        connection
            .outgoing
            .send(Write {
                correlation: correlation(1),
                bytes: FrameBytes::from(bytes),
                payload: None,
                expiry: Some(Box::new(expiry)),
                report: WriteReport::CompleteAndWireProgress,
                live: None,
            })
            .unwrap();
        let mut actual = vec![0; expected.len()];
        peer.set_read_timeout(Some(Duration::from_millis(600)))
            .unwrap();
        peer.read_exact(&mut actual).unwrap();
        assert_eq!(actual, expected);
        assert!(connection.written.try_recv().is_err());
        peer.write_all(&[0x40, 2, 0, 7]).unwrap();
        assert!(
            matches!(incoming(&connection), Incoming::Packet {first:0x40,body,..} if body==[0,7])
        );
        connection.pause_wire_progress(false);
        assert!(
            matches!(connection.written.recv_timeout(Duration::from_millis(600)).unwrap(), Written::Complete {correlation:value,..} if value==correlation(1))
        );
        assert!(connection.written.try_recv().is_err());
        connection.close();
        finish(&mut connection);
    }

    #[test]
    fn fragmented_and_concatenated_packets_keep_their_boundaries() {
        let (mut connection, mut peer) = pair();
        peer.write_all(&[0xc0]).unwrap();
        assert!(connection.incoming.try_recv().is_err());
        peer.write_all(&[0, 0xc0, 0, 0xc0, 0]).unwrap();
        for _ in 0..3 {
            assert!(
                matches!(incoming(&connection), Incoming::Packet { first: 0xc0, body,.. } if body.is_empty())
            );
        }
        connection.close();
        finish(&mut connection);
    }

    #[test]
    fn a_queued_disconnect_is_terminal_for_every_outgoing_handle() {
        let (mut connection, mut peer) = pair();
        let shard = connection.outgoing_handle();
        let write = |bytes: &[u8]| Write {
            bytes: FrameBytes::from_slice(bytes),
            correlation: None,
            payload: None,
            expiry: None,
            report: WriteReport::Complete,
            live: None,
        };
        let publish = [0x30, 4, 0, 1, b't', 0];
        let disconnect = codec::disconnect_reason(0x8e);
        shard.try_send_outgoing(write(&publish)).unwrap();
        connection.try_send_outgoing(write(&disconnect)).unwrap();
        assert!(matches!(
            shard.try_send_outgoing(write(&publish)),
            Err(TrySendError::Disconnected(_))
        ));
        assert!(matches!(
            connection.try_send_outgoing(write(&disconnect)),
            Err(TrySendError::Disconnected(_))
        ));
        let mut received = vec![0; publish.len() + disconnect.len()];
        peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        peer.read_exact(&mut received).unwrap();
        assert_eq!(received, [publish.as_slice(), &disconnect].concat());
        connection.close();
        finish(&mut connection);
    }

    /// The header of a trace of the family `disconnect-queue` (Q1).
    #[cfg(all(feature = "model-trace", feature = "test-hooks"))]
    fn queue_trace_header(planted: &str) -> String {
        serde_json::json!({
            "schema": crate::model_trace::SCHEMA,
            "family": "disconnect-queue",
            "scope": {
                "shards": [1],
                "frames": {"coordinator": ["DISCONNECT"], "shard": ["PUBLISH:1", "PUBLISH:2"]},
                "transport": "plain",
                "replay": "q1-disconnect-queue",
                "planted": planted,
                "from": "a connection's output held, nothing submitted",
                "to": "the task ended, the client read the end of the stream",
                "order": "one thread: emission order",
            },
        })
        .to_string()
    }

    /// One nanosecond of the writes' monotonic clock.
    const NS: Duration = Duration::from_nanos(1);

    /// A frame of `bytes`, correlated `sequence`, reported complete.
    pub(super) fn tracked(sequence: u64, bytes: &[u8]) -> Write {
        Write {
            correlation: correlation(sequence),
            bytes: FrameBytes::from_slice(bytes),
            payload: None,
            expiry: None,
            report: WriteReport::Complete,
            live: None,
        }
    }

    /// The limit of a write whose connection stays open.
    fn general(advanced: Instant) -> Instant {
        advanced + TEST_WRITE_TIMEOUT
    }

    /// The active write of `frames`, coalesced when there are several,
    /// `offset` of its bytes gone, its time without a byte ending at
    /// `deadline`.
    fn active_write(frames: Vec<Write>, offset: usize, deadline: Instant) -> Active {
        let mut active = if let [_] = frames.as_slice() {
            Active::new(frames.into_iter().next().expect("one frame"))
        } else {
            let mut bytes = Vec::new();
            for frame in &frames {
                frame.append_to_vec(&mut bytes);
            }
            let mut active = Active::new(Write {
                correlation: None,
                bytes: FrameBytes::from(bytes),
                payload: None,
                expiry: None,
                report: WriteReport::None,
                live: None,
            });
            active.batch = frames.into_iter().map(Kept::from).collect();
            active
        };
        active.offset = offset;
        active.advanced = deadline - TEST_WRITE_TIMEOUT;
        active
    }

    /// One PUBREL, or two coalesced, correlated from 1.
    fn late_frames(coalesced: bool) -> Vec<Write> {
        let mut frames = vec![tracked(1, &[0x62, 2, 0, 1])];
        if coalesced {
            frames.push(tracked(2, &[0x62, 2, 0, 2]));
        }
        frames
    }

    /// A write the socket takes whole is complete whatever the clock reads
    /// after it, and an overdue write is attempted before it is judged: its
    /// time is judged only after an attempt that leaves bytes. Single
    /// and coalesced; the deadline crossed during the write, or before it
    /// while the broker did not run and the peer drained its window.
    #[test]
    fn a_write_the_socket_takes_whole_completes_whatever_the_clock_reads() {
        let session = ticks_of(Arc::new(FakeClock::new(reading(100))));
        let cancelled = control();
        let deadline = Instant::now() + TEST_WRITE_TIMEOUT;
        // The clock's reading before the attempt, and after it.
        let schedules = [
            (deadline - NS, deadline - NS),
            (deadline - NS, deadline),
            (deadline - NS, deadline + NS),
            (deadline, deadline),
            (deadline + NS, deadline + NS),
        ];
        for coalesced in [false, true] {
            for (before, after) in schedules {
                let mut active = active_write(late_frames(coalesced), 1, deadline);
                let clock = Cell::new(before);
                let writes = Cell::new(0);
                let mut write = |head: &[u8], tail: &[u8]| {
                    writes.set(writes.get() + 1);
                    clock.set(after);
                    Ok(head.len() + tail.len())
                };
                let result = write_attempt(
                    &mut active,
                    &cancelled,
                    &session,
                    &|| clock.get(),
                    &general,
                    &mut write,
                );
                let case = (before.duration_since(deadline - NS), after);
                assert_eq!(
                    (result, writes.get()),
                    (Ok(Attempt::Done), 1),
                    "coalesced {coalesced}, {case:?}"
                );
                assert_eq!(active.offset, active.frame.total_len());
            }
        }
    }

    /// A late completion at the task, run as the single-owner pass runs it
    /// and under a reactor thread: a write whose budget ran out while the broker did
    /// not run is resumed with room in the socket and leaves whole. Each of
    /// its frames is reported complete once, the connection goes on, and
    /// the next frame leaves.
    #[test]
    fn a_late_complete_write_keeps_the_connection_and_reports_each_frame_once() {
        for coalesced in [false, true] {
            for threaded in [false, true] {
                let what = format!("coalesced {coalesced}, threaded {threaded}");
                let frames = late_frames(coalesced);
                let count = frames.len();
                let mut expected: Vec<u8> = Vec::new();
                for frame in &frames {
                    frame.append_to_vec(&mut expected);
                }
                let deadline = Instant::now() + TEST_WRITE_TIMEOUT;
                let active = active_write(frames, 1, deadline);
                let (server, mut peer) = socket_pair();
                peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                let pool = Reactors::new(1).unwrap();
                let (core, connection) = if threaded {
                    open_on(&pool, server, Wake::new(), None, false).unwrap()
                } else {
                    open(server, Wake::new(), None, false).unwrap()
                };
                // The broker resumes one nanosecond past the deadline.
                connection.set_write_clock(&[deadline + NS]);
                let mut task = manual_task(&connection);
                task.active = Some(Box::new(active));
                task.watermark.took(count);
                let mut manual = None;
                if threaded {
                    pool.register(&core.link, Box::new(task));
                } else {
                    manual = Some(task);
                }
                let mut scratch = ReactorScratch::new();
                // The single-owner pass runs the task's turns on its own
                // thread, as here; a reactor thread runs them on its own.
                let mut run = || {
                    if let Some(task) = manual.as_mut() {
                        for _ in 0..2 {
                            if let Err(code) = task.turn(&mut scratch) {
                                panic!("{what}: the task ended with {code}");
                            }
                        }
                    }
                };
                run();
                let mut received = vec![0; expected.len() - 1];
                peer.read_exact(&mut received)
                    .unwrap_or_else(|e| panic!("{what}: {e}: {:?}", connection.terminal_reason()));
                assert_eq!(received, expected[1..], "{what}");
                let mut written = Vec::new();
                let end = Instant::now() + Duration::from_secs(2);
                while written.len() < count && Instant::now() < end {
                    run();
                    connection.drain_written(&mut written, 8);
                    thread::sleep(Duration::from_millis(1));
                }
                assert_eq!(
                    completed(&written),
                    (1..=count as u64).map(correlation).collect::<Vec<_>>(),
                    "{what}"
                );
                assert_eq!(connection.terminal_reason(), None, "{what}");
                // The next frame leaves, with its own receipt.
                connection
                    .try_send_outgoing(tracked(9, &[0xd0, 0]))
                    .unwrap();
                run();
                let mut next = [0u8; 2];
                peer.read_exact(&mut next)
                    .unwrap_or_else(|e| panic!("{what}: {e}: {:?}", connection.terminal_reason()));
                assert_eq!(next, [0xd0, 0], "{what}");
                written.clear();
                let end = Instant::now() + Duration::from_secs(2);
                while written.is_empty() && Instant::now() < end {
                    run();
                    connection.drain_written(&mut written, 8);
                    thread::sleep(Duration::from_millis(1));
                }
                assert_eq!(completed(&written), [correlation(9)], "{what}");
                assert_eq!(connection.terminal_reason(), None, "{what}");
                connection.close();
            }
        }
    }

    /// An attempt that takes no byte at or past the deadline ends the write
    /// at once, refused (EAGAIN) or interrupted, and buys no other attempt.
    /// One nanosecond before it none does. A byte taken starts the time
    /// again, even past the deadline.
    #[test]
    fn an_attempt_without_a_byte_at_or_past_the_deadline_cannot_buy_a_retry() {
        let session = ticks_of(Arc::new(FakeClock::new(reading(100))));
        let cancelled = control();
        let deadline = Instant::now() + TEST_WRITE_TIMEOUT;
        for kind in [
            io::ErrorKind::Other,
            io::ErrorKind::WouldBlock,
            io::ErrorKind::Interrupted,
        ] {
            for (after, late) in [
                (deadline - NS, false),
                (deadline, true),
                (deadline + NS, true),
            ] {
                let case = format!("{kind:?}, read {after:?} for {deadline:?}");
                let mut active = active_write(late_frames(false), 0, deadline);
                let began = active.advanced;
                let clock = Cell::new(deadline - NS - NS);
                let writes = Cell::new(0);
                let mut write = |_: &[u8], _: &[u8]| {
                    writes.set(writes.get() + 1);
                    clock.set(after);
                    if kind == io::ErrorKind::Other {
                        Ok(1)
                    } else {
                        Err(io::Error::from(kind))
                    }
                };
                let result = write_attempt(
                    &mut active,
                    &cancelled,
                    &session,
                    &|| clock.get(),
                    &general,
                    &mut write,
                );
                let expected = match kind {
                    io::ErrorKind::Other => Ok(Attempt::Advanced),
                    _ if late => Err(WriteFailure::Failed("write_timeout")),
                    io::ErrorKind::WouldBlock => Ok(Attempt::Blocked),
                    _ => Ok(Attempt::Interrupted),
                };
                assert_eq!((result, writes.get()), (expected, 1), "{case}");
                let short = usize::from(kind == io::ErrorKind::Other);
                assert_eq!(active.offset, short, "{case}");
                let advanced = if short == 1 { after } else { began };
                assert_eq!(active.advanced, advanced, "{case}");
            }
        }
    }

    /// The first frame of a write in progress on `connection`, which the
    /// socket refuses at `now`, then what the task answers.
    fn refused_at(
        connection: &Connection,
        task: &mut Task,
        scratch: &mut ReactorScratch,
        now: Instant,
    ) -> Result<Turn, &'static str> {
        connection.script_writes(&[ScriptedWrite::WouldBlock]);
        connection.set_write_clock(&[now]);
        task.turn(scratch)
    }

    /// A client that takes a byte from time to time, each time just before
    /// the limit, is never closed for it: each byte starts the time again.
    /// The first wait without a byte that reaches the limit closes it.
    #[test]
    fn a_client_that_takes_a_byte_from_time_to_time_is_closed_only_when_it_stops() {
        let (connection, _peer) = manual_pair();
        let mut task = manual_task(&connection);
        let mut scratch = ReactorScratch::new();
        connection
            .try_send_outgoing(tracked(1, &[0x30, 6, 0, 1, b't', 1, 2, 3]))
            .unwrap();
        // The write begins with the clock of the process, not the test's.
        let turn = refused_at(&connection, &mut task, &mut scratch, Instant::now()).unwrap();
        assert!(turn.deadline.is_some() && task.active.is_some());
        let mut now = task.active.as_ref().unwrap().advanced;
        for byte in 1..=6 {
            now += TEST_WRITE_TIMEOUT - NS;
            connection.script_writes(&[ScriptedWrite::AtMost(1), ScriptedWrite::WouldBlock]);
            connection.set_write_clock(&[now]);
            let turn = task
                .turn(&mut scratch)
                .unwrap_or_else(|code| panic!("closed at byte {byte}: {code}"));
            assert_eq!(task.active.as_ref().unwrap().offset, byte);
            assert_eq!(turn.deadline, Some(now + TEST_WRITE_TIMEOUT));
        }
        let limit = now + TEST_WRITE_TIMEOUT;
        assert!(refused_at(&connection, &mut task, &mut scratch, limit - NS).is_ok());
        assert_eq!(
            refused_at(&connection, &mut task, &mut scratch, limit),
            Err("write_timeout")
        );
    }

    /// The system can take a last few bytes of a client that reads nothing
    /// any longer, and says nothing of it. The attempt made for them soon
    /// after the output stopped starts the time again, not the one at the
    /// limit. A connection closed after that does not wait.
    #[test]
    fn the_last_bytes_the_system_takes_start_the_time_again_soon_not_at_the_limit() {
        for closed in [false, true] {
            let (server, _peer) = socket_pair();
            let limits = TransportLimits::writing(10 * SOON);
            let pool = Reactors::shared().unwrap();
            let (_, connection) =
                open_with(pool, server, Wake::new(), None, Wire::Tcp, &limits).unwrap();
            let mut task = manual_task(&connection);
            let mut scratch = ReactorScratch::new();
            connection
                .try_send_outgoing(tracked(1, &[0x30, 4, 0, 1, b't', 1]))
                .unwrap();
            let turn = refused_at(&connection, &mut task, &mut scratch, Instant::now()).unwrap();
            let soon = task.active.as_ref().unwrap().advanced + SOON;
            assert_eq!(turn.deadline, Some(soon));
            connection.script_writes(&[ScriptedWrite::AtMost(1), ScriptedWrite::WouldBlock]);
            connection.set_write_clock(&[soon]);
            let turn = task.turn(&mut scratch).unwrap();
            assert_eq!(turn.deadline, Some(soon + SOON));
            let turn = refused_at(&connection, &mut task, &mut scratch, soon + SOON).unwrap();
            let limit = soon + 10 * SOON;
            assert_eq!(turn.deadline, Some(limit));
            let ends = if closed {
                connection.arm_flush();
                soon + SOON
            } else {
                assert!(refused_at(&connection, &mut task, &mut scratch, limit - NS).is_ok());
                limit
            };
            assert_eq!(
                refused_at(&connection, &mut task, &mut scratch, ends),
                Err("write_timeout")
            );
        }
    }

    /// Once the core began its closing flush, a write in progress has the
    /// short time without a byte, still renewed by each byte.
    #[test]
    fn a_write_of_a_closing_connection_has_the_short_time_without_a_byte() {
        let (connection, _peer) = manual_pair();
        let mut task = manual_task(&connection);
        let mut scratch = ReactorScratch::new();
        connection
            .try_send_outgoing(tracked(1, &[0x30, 4, 0, 1, b't', 1]))
            .unwrap();
        refused_at(&connection, &mut task, &mut scratch, Instant::now()).unwrap();
        let began = task.active.as_ref().unwrap().advanced;
        connection.arm_flush();
        assert_eq!(task.deadline(true), Some(began + SHORT_WRITE_TIMEOUT));
        let now = began + SHORT_WRITE_TIMEOUT;
        connection.script_writes(&[ScriptedWrite::AtMost(1), ScriptedWrite::WouldBlock]);
        connection.set_write_clock(&[now]);
        let turn = task.turn(&mut scratch).unwrap();
        assert_eq!(turn.deadline, Some(now + SHORT_WRITE_TIMEOUT));
        assert_eq!(
            refused_at(
                &connection,
                &mut task,
                &mut scratch,
                now + SHORT_WRITE_TIMEOUT
            ),
            Err("write_timeout")
        );
    }

    /// The task of a silent client sleeps until the general limit, a minute
    /// here. The core that begins its closing flush wakes it, and the client
    /// is closed at the short limit. The core that needs its room wakes it
    /// too, and it ends at once.
    #[test]
    fn a_sleeping_task_is_woken_by_the_core_that_closes_or_needs_the_room() {
        for (needed, code) in [(false, "write_timeout"), (true, "write_room_needed")] {
            let (server, _peer) = socket_pair();
            fill_socket(&server);
            let connection = spawn_with_clock(server, system()).unwrap();
            connection
                .try_send_outgoing(tracked(1, &[0xd0, 0]))
                .unwrap();
            thread::sleep(2 * SHORT_WRITE_TIMEOUT);
            assert!(
                !connection.is_finished(),
                "{:?}",
                connection.terminal_reason()
            );
            let started = Instant::now();
            if needed {
                connection.end_for_room(1, u64::MAX);
            } else {
                connection.arm_flush();
            }
            while !connection.is_finished() && started.elapsed() < Duration::from_secs(5) {
                thread::sleep(Duration::from_millis(1));
            }
            assert_eq!(connection.terminal_reason(), Some(code));
            assert!(connection.is_finished());
        }
    }

    /// A write that waits is tried again when it is asked, without a word from
    /// the system: the socket had room all along.
    #[test]
    fn a_write_that_waits_is_tried_again_when_asked() {
        let (server, mut peer) = socket_pair();
        let connection = spawn_with_clock(server, system()).unwrap();
        // The socket's first writable edge is taken before the test.
        thread::sleep(Duration::from_millis(50));
        connection.script_writes(&[ScriptedWrite::WouldBlock]);
        (connection.try_send_outgoing(tracked(1, &[0xd0, 0]))).unwrap();
        thread::sleep(Duration::from_millis(50));
        assert_eq!(connection.output_progress().taken, 0);
        connection.try_output();
        let mut received = [0; 2];
        peer.read_exact(&mut received).unwrap();
        assert_eq!(received, [0xd0, 0]);
    }

    /// The progress of an output counts the frames queued, those that left
    /// and the bytes the socket took, of whole writes and of parts. A
    /// connection ends for its room if one of the frames named has not left,
    /// not if only later ones wait, and the frame cut short is reported
    /// failed. Its task judges, after an attempt: one that brings the socket
    /// to the bytes asked spares it.
    #[test]
    fn a_connection_is_ended_for_its_room_unless_the_frames_named_have_left() {
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        let mut scratch = ReactorScratch::new();
        let progress = |queued, written, taken| OutputProgress {
            queued,
            written,
            taken,
            received: 0,
            input_changes: 0,
        };
        assert_eq!(connection.output_progress(), progress(0, 0, 0));
        let ping = |sequence| tracked(sequence, &[0xd0, 0]);
        connection.try_send_outgoing(ping(1)).unwrap();
        task.turn(&mut scratch).unwrap();
        assert_eq!(connection.output_progress(), progress(1, 1, 2));
        connection.try_send_outgoing(ping(2)).unwrap();
        connection.script_writes(&[ScriptedWrite::AtMost(1), ScriptedWrite::WouldBlock]);
        task.turn(&mut scratch).unwrap();
        connection.try_send_outgoing(ping(3)).unwrap();
        assert_eq!(connection.output_progress(), progress(3, 1, 3));
        connection.end_for_room(1, u64::MAX);
        connection.script_writes(&[ScriptedWrite::WouldBlock]);
        task.turn(&mut scratch).unwrap();
        connection.end_for_room(2, 3);
        connection.script_writes(&[ScriptedWrite::WouldBlock]);
        task.turn(&mut scratch).unwrap();
        connection.end_for_room(2, 4);
        assert_eq!(connection.terminal_reason(), None);
        connection.script_writes(&[ScriptedWrite::WouldBlock]);
        let code = task.turn(&mut scratch).unwrap_err();
        assert_eq!(code, "write_room_needed");
        Box::new(task).finish(code);
        let mut received = Vec::new();
        peer.read_to_end(&mut received).unwrap();
        assert_eq!(received, [0xd0, 0, 0xd0]);
        assert_eq!(connection.terminal_reason(), Some("write_room_needed"));
        assert_eq!(connection.output_progress(), progress(3, 1, 3));
        let mut written = Vec::new();
        connection.drain_written(&mut written, 8);
        assert!(
            matches!(written.as_slice(), [
                Written::Complete { correlation: first, bytes: 2 },
                Written::Failed { correlation: second, .. },
                Written::Failed { correlation: third, .. },
            ] if *first == correlation(1) && *second == correlation(2) && *third == correlation(3)),
            "{written:?}"
        );
    }

    /// The socket of a client that reads takes nothing for seconds, then some
    /// bytes at the attempt that judges it: it is spared, its frame goes on,
    /// and it is not asked again. One without a frame that waits is not judged.
    #[test]
    fn the_attempt_that_judges_spares_a_client_that_takes_bytes() {
        let (connection, _peer) = manual_pair();
        let mut task = manual_task(&connection);
        let mut scratch = ReactorScratch::new();
        connection.set_write_clock(&[Instant::now()]);
        connection.end_for_room(1, 4);
        task.turn(&mut scratch).unwrap();
        connection.try_send_outgoing(tracked(1, &[0; 9])).unwrap();
        connection.script_writes(&[ScriptedWrite::AtMost(4), ScriptedWrite::WouldBlock]);
        task.turn(&mut scratch).unwrap();
        connection.script_writes(&[ScriptedWrite::WouldBlock]);
        task.turn(&mut scratch).unwrap();
        assert_eq!(connection.output_progress().taken, 4);
        task.turn(&mut scratch).unwrap();
        assert_eq!(connection.output_progress().written, 1);
    }

    /// A client that reads nothing and ends its input is closed at the short
    /// limit though the transport reads nothing of it: the poll tells the
    /// end of the input, not a read. Before that end it is not closed.
    #[test]
    fn an_input_that_ends_unread_shortens_the_write() {
        let (server, mut peer) = socket_pair();
        fill_socket(&server);
        let connection = spawn_with_clock(server, system()).unwrap();
        connection.hold_input_for_test(true);
        connection
            .try_send_outgoing(tracked(1, &[0xd0, 0]))
            .unwrap();
        peer.write_all(&[0xc0, 0]).unwrap();
        thread::sleep(2 * SHORT_WRITE_TIMEOUT);
        assert!(
            !connection.is_finished(),
            "{:?}",
            connection.terminal_reason()
        );
        let started = Instant::now();
        peer.shutdown(Shutdown::Write).unwrap();
        while !connection.is_finished() && started.elapsed() < Duration::from_secs(5) {
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(connection.terminal_reason(), Some("write_timeout"));
        assert!(!connection.input_ended(), "set-up: the input was read");
    }

    /// Before an attempt only cancellation and the first byte's message
    /// expiry are judged, as before any attempt: an overdue frame that
    /// expired before its first byte is disposed of, and a cancelled one
    /// ends the task, neither reaching the socket.
    #[test]
    fn cancellation_and_first_byte_expiry_win_over_an_overdue_attempt() {
        let deadline = Instant::now();
        let overdue = || deadline + NS;
        let (bytes, expiry) = timed_frame();
        let session = ticks_of(Arc::new(FakeClock::new(reading(expiry.expiry.deadline()))));
        let mut active = active_write(
            vec![Write {
                bytes: FrameBytes::from(bytes),
                expiry: Some(Box::new(expiry)),
                ..tracked(1, &[])
            }],
            0,
            deadline,
        );
        let mut write = |_: &[u8], _: &[u8]| -> io::Result<usize> {
            panic!("an expired frame reached the socket")
        };
        assert_eq!(
            write_attempt(
                &mut active,
                &control(),
                &session,
                &overdue,
                &general,
                &mut write,
            ),
            Err(WriteFailure::NotStarted)
        );
        let mut active = active_write(late_frames(true), 1, deadline);
        let cancelled = control();
        cancelled.store(true, Ordering::Release);
        let mut write = |_: &[u8], _: &[u8]| -> io::Result<usize> {
            panic!("a cancelled write reached the socket")
        };
        assert_eq!(
            write_attempt(
                &mut active,
                &cancelled,
                &ticks_of(Arc::new(FakeClock::new(reading(100)))),
                &overdue,
                &general,
                &mut write,
            ),
            Err(WriteFailure::Failed("cancelled"))
        );
    }

    /// The receipts of a write that its limit ends, at the task, after an
    /// attempt that took a part of it: a coalesced write reports the frames
    /// that left whole complete and the rest failed, each once; a timed frame
    /// whose first bytes left is reported failed, once.
    #[test]
    fn an_overdue_incomplete_write_reports_its_prefix_and_its_remainder_once() {
        // Three coalesced frames of two bytes; the attempt takes three.
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        let deadline = Instant::now() + TEST_WRITE_TIMEOUT;
        let frames = (1..=3)
            .map(|sequence| tracked(sequence, &[0xd0, 0]))
            .collect();
        task.active = Some(Box::new(active_write(frames, 0, deadline)));
        task.watermark.took(3);
        connection.script_writes(&[ScriptedWrite::AtMost(3), ScriptedWrite::WouldBlock]);
        connection.set_write_clock(&[deadline, deadline + TEST_WRITE_TIMEOUT]);
        let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
        assert_eq!((code, connection.socket_writes()), ("write_timeout", 2));
        Box::new(task).finish(code);
        let mut written = Vec::new();
        connection.drain_written(&mut written, 8);
        assert!(
            matches!(written.as_slice(), [
                Written::Complete { correlation: first, bytes: 2 },
                Written::Failed { correlation: second, code: "write_timeout" },
                Written::Failed { correlation: third, code: "write_timeout" },
            ] if *first == correlation(1) && *second == correlation(2) && *third == correlation(3)),
            "{written:?}"
        );
        peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        let mut received = Vec::new();
        peer.read_to_end(&mut received).unwrap();
        assert_eq!(received, [0xd0, 0, 0xd0]);
        // A timed frame: its write is built by the turn.
        let (connection, _peer) = manual_pair();
        let mut task = manual_task(&connection);
        let (bytes, expiry) = timed_frame();
        connection
            .try_send_outgoing(Write {
                bytes: FrameBytes::from(bytes),
                expiry: Some(Box::new(expiry)),
                ..tracked(1, &[])
            })
            .unwrap();
        connection.script_writes(&[ScriptedWrite::AtMost(1), ScriptedWrite::WouldBlock]);
        let now = Instant::now();
        connection.set_write_clock(&[now, now + TEST_WRITE_TIMEOUT]);
        let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
        assert_eq!((code, connection.socket_writes()), ("write_timeout", 2));
        Box::new(task).finish(code);
        let mut written = Vec::new();
        connection.drain_written(&mut written, 8);
        assert!(
            matches!(written.as_slice(), [
                Written::Failed { correlation: failed, code: "write_timeout" },
            ] if *failed == correlation(1)),
            "{written:?}"
        );
    }

    /// Close and credit stay independent of a late completion. The receipt
    /// of a write that left whole past its deadline, refused by a full
    /// lane, keeps the refused receipts' own budget, counted from the
    /// refusal and not extended by the write; it ends the task when that
    /// budget runs out, the frame reported complete once. A close makes
    /// the task attempt no overdue write: its frames fail with the close's
    /// reason, which stays the task's.
    #[test]
    fn a_late_completion_extends_neither_the_receipt_budget_nor_a_close() {
        let (connection, _peer) = manual_pair();
        let mut task = manual_task(&connection);
        fill_written_lane(&connection);
        let deadline = Instant::now() + TEST_WRITE_TIMEOUT;
        task.active = Some(Box::new(active_write(late_frames(false), 1, deadline)));
        task.watermark.took(1);
        connection.set_write_clock(&[deadline + NS]);
        let turn = task.turn(&mut ReactorScratch::new()).unwrap();
        assert!(task.active.is_none(), "the write did not complete");
        let stalled = task.stalled.as_ref().expect("the receipt was refused");
        assert_eq!(stalled.reports.len(), 1);
        let since = stalled.stalled_since.expect("the refusal's instant");
        assert_eq!(turn.deadline, Some(since + RESULT_WAIT));
        // The core collects nothing for the whole wait.
        task.stalled.as_mut().unwrap().stalled_since = Some(
            Instant::now()
                .checked_sub(RESULT_WAIT)
                .expect("a monotonic clock older than the wait"),
        );
        let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
        assert_eq!(code, "write_result_queue_full");
        Box::new(task).finish(code);
        let mut written = Vec::new();
        connection.drain_written(&mut written, WRITTEN_SLOTS + 2);
        assert!(
            matches!(&written[WRITTEN_SLOTS..], [
                Written::Complete { correlation: first, bytes: 4 },
            ] if *first == correlation(1)),
            "{:?}",
            &written[WRITTEN_SLOTS..]
        );
        // A close while an overdue write waits for room.
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        task.active = Some(Box::new(active_write(late_frames(true), 1, deadline)));
        task.watermark.took(2);
        connection.set_write_clock(&[deadline + NS]);
        connection.close();
        let code = task.turn(&mut ReactorScratch::new()).unwrap_err();
        assert_eq!((code, connection.socket_writes()), ("cancelled", 0));
        Box::new(task).finish(code);
        let mut written = Vec::new();
        connection.drain_written(&mut written, 8);
        assert!(
            matches!(written.as_slice(), [
                Written::Failed { correlation: first, code: "cancelled" },
                Written::Failed { correlation: second, code: "cancelled" },
            ] if *first == correlation(1) && *second == correlation(2)),
            "{written:?}"
        );
        assert_eq!(connection.terminal_reason(), Some("cancelled"));
        peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        let mut received = Vec::new();
        peer.read_to_end(&mut received).unwrap();
        assert!(received.is_empty(), "{received:?} left after the close");
    }

    /// Q1's frames and the correlation each was submitted with.
    #[cfg(all(feature = "model-trace", feature = "test-hooks"))]
    fn q1_submitted() -> [(&'static str, Option<(EffectId, ConnectionKey)>); 3] {
        [
            ("PUBLISH:1", correlation(1)),
            ("DISCONNECT", correlation(2)),
            ("PUBLISH:2", correlation(3)),
        ]
    }

    /// The frame a write report of Q1 completes: the submitted frame whose
    /// correlation it carries, or none.
    #[cfg(all(feature = "model-trace", feature = "test-hooks"))]
    fn q1_frame(
        report: &Written,
        submitted: &[(&'static str, Option<(EffectId, ConnectionKey)>)],
    ) -> Option<&'static str> {
        match report {
            Written::Complete {
                correlation: Some(reported),
                ..
            } => submitted
                .iter()
                .find(|(_, submitted)| *submitted == Some(*reported))
                .map(|(frame, _)| *frame),
            _ => None,
        }
    }

    /// A completion names its frame by the whole correlation it was
    /// submitted with: the same sequence from another connection
    /// generation, session, epoch or owner names no frame of Q1.
    #[cfg(all(feature = "model-trace", feature = "test-hooks"))]
    #[test]
    fn q1_names_a_completion_by_its_whole_correlation() {
        let submitted = q1_submitted();
        let (effect, key) = correlation(2).unwrap();
        let complete = |effect: EffectId, key: ConnectionKey| Written::Complete {
            correlation: Some((effect, key)),
            bytes: 2,
        };
        assert_eq!(
            q1_frame(&complete(effect, key), &submitted),
            Some("DISCONNECT")
        );
        let others = [
            (
                effect,
                ConnectionKey {
                    generation: ConnectionGeneration::new(2),
                    ..key
                },
            ),
            (
                effect,
                ConnectionKey {
                    session: SessionId::new(2),
                    ..key
                },
            ),
            (
                EffectId {
                    epoch: RunEpoch::new(2),
                    ..effect
                },
                key,
            ),
            (
                EffectId {
                    owner: LogicalOwnerId::new(2),
                    ..effect
                },
                key,
            ),
        ];
        for (effect, key) in others {
            assert_eq!(
                q1_frame(&complete(effect, key), &submitted),
                None,
                "{effect:?} {key:?} is not DISCONNECT's correlation"
            );
        }
        let uncorrelated = Written::Complete {
            correlation: None,
            bytes: 2,
        };
        assert_eq!(q1_frame(&uncorrelated, &submitted), None);
    }

    /// Q1, the trace of `MDisconnectQueue`: the output held, the shard's
    /// handle submits PUBLISH 1, the coordinator DISCONNECT, the shard
    /// PUBLISH 2; the hold is lifted, each write report names its frame,
    /// the client reads each packet the socket carries, the core closes the
    /// connection and the task ends: the reactor retired it, and any report
    /// left after it is recorded too.
    /// With `no_seal` the DISCONNECT leaves admission open. Returns the
    /// packets the client read and the trace's lines; writes them to
    /// `MQTTIUMD_MODEL_TRACE_DIR/<name>` when that is set.
    #[cfg(all(feature = "model-trace", feature = "test-hooks"))]
    fn q1_recorded(no_seal: bool, planted: &str, name: &str) -> (Vec<Vec<u8>>, Vec<String>) {
        let (mut connection, mut peer) = pair();
        connection.hold_output(true);
        let shard = connection.outgoing_handle();
        // Each frame correlated with its own sequence: a write report names
        // the frame it completes.
        let submitted = q1_submitted();
        let write = |bytes: &[u8], sequence: u64| Write {
            bytes: FrameBytes::from_slice(bytes),
            correlation: correlation(sequence),
            payload: None,
            expiry: None,
            report: WriteReport::Complete,
            live: None,
        };
        let reported = |report: Written| {
            q1_frame(&report, &submitted)
                .unwrap_or_else(|| panic!("not the completion of a submitted frame: {report:?}"))
        };
        let first = [0x30, 4, 0, 1, b'1', 0];
        let second = [0x30, 4, 0, 1, b'2', 0];
        let disconnect = codec::disconnect_reason(0x8e);
        crate::model_trace::begin_family("disconnect-queue");
        NO_SEAL.with(|planted| planted.set(no_seal));
        let mut admitted = 0;
        admitted += usize::from(shard.try_send_outgoing(write(&first, 1)).is_ok());
        admitted += usize::from(connection.try_send_outgoing(write(&disconnect, 2)).is_ok());
        admitted += usize::from(shard.try_send_outgoing(write(&second, 3)).is_ok());
        NO_SEAL.with(|planted| planted.set(false));
        crate::model_trace::emit(|| {
            Some(crate::model_trace::Record::new(
                crate::model_trace::Actor::Task,
                "TaskRuns",
                serde_json::json!({}),
            ))
        });
        connection.hold_output(false);
        // Every admitted frame written: a fact of the task, waited for.
        let report_read = |report: Written| {
            let frame = reported(report);
            crate::model_trace::emit(|| {
                Some(crate::model_trace::Record::new(
                    crate::model_trace::Actor::Coord,
                    "WriteReported",
                    serde_json::json!({"report": "complete", "frame": frame}),
                ))
            });
        };
        for _ in 0..admitted {
            let report = connection.written.recv_timeout(Duration::from_secs(30));
            report_read(report.expect("a write report"));
        }
        peer.set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        let mut packets = Vec::new();
        for _ in 0..admitted {
            let mut header = [0u8; 2];
            peer.read_exact(&mut header).unwrap();
            assert!(header[1] < 0x80, "a short packet");
            let mut body = vec![0u8; usize::from(header[1])];
            peer.read_exact(&mut body).unwrap();
            let packet = [header.as_slice(), &body].concat();
            let frame = match packet[0] {
                0xe0 => "DISCONNECT".to_owned(),
                _ => format!("PUBLISH:{}", char::from(packet[4])),
            };
            crate::model_trace::emit(|| {
                Some(crate::model_trace::Record::new(
                    crate::model_trace::Actor::Client,
                    "ClientRead",
                    serde_json::json!({ "frame": frame }),
                ))
            });
            packets.push(packet);
        }
        crate::model_trace::emit(|| {
            Some(crate::model_trace::Record::new(
                crate::model_trace::Actor::Coord,
                "Close",
                serde_json::json!({}),
            ))
        });
        connection.close();
        // A close the owner decided: the task still reports it.
        match incoming(&connection) {
            Incoming::Closed { code } => assert_eq!(code, "cancelled"),
            other => panic!("expected the close, got {other:?}"),
        }
        // The reactor retired the task: every report it published is in.
        finish(&mut connection);
        let finished = connection.is_finished();
        while let Ok(report) = connection.written.try_recv() {
            report_read(report);
        }
        let (accepting, queued) = {
            let state = connection.core.outgoing.lock().unwrap();
            (state.accepting_frames, state.queue.len())
        };
        let mut rest = Vec::new();
        let end = peer.read_to_end(&mut rest).is_ok() && rest.is_empty();
        crate::model_trace::emit(|| {
            Some(crate::model_trace::Record::new(
                crate::model_trace::Actor::Task,
                "TaskEnded",
                serde_json::json!({
                    "accepting": accepting,
                    "queued": queued,
                    "end": end,
                    "finished": finished,
                }),
            ))
        });
        let mut lines = vec![queue_trace_header(planted)];
        lines.extend(crate::model_trace::finish());
        if let Some(out) = std::env::var_os("MQTTIUMD_MODEL_TRACE_DIR") {
            let path = std::path::Path::new(&out).join(name);
            std::fs::write(&path, lines.join("\n") + "\n").unwrap();
            eprintln!("trace written to {}", path.display());
        }
        (packets, lines)
    }

    #[cfg(all(feature = "model-trace", feature = "test-hooks"))]
    #[test]
    fn q1_records_a_trace_of_the_disconnect_queue_family() {
        let (packets, _lines) = q1_recorded(false, "none", "q1.ndjson");
        let disconnect = codec::disconnect_reason(0x8e);
        assert_eq!(packets, [vec![0x30, 4, 0, 1, b'1', 0], disconnect]);
    }

    /// The planted defect admits PUBLISH 2 after the DISCONNECT, and the
    /// socket carries it: the checker must refuse the trace.
    #[cfg(all(feature = "model-trace", feature = "test-hooks"))]
    #[test]
    fn q1_records_the_trace_of_a_disconnect_that_does_not_seal() {
        let (packets, _lines) = q1_recorded(true, "no-seal", "q1-no-seal.ndjson");
        assert_eq!(packets.len(), 3);
        assert_eq!(packets[2], [0x30, 4, 0, 1, b'2', 0]);
    }

    #[test]
    fn oversized_header_is_refused_without_waiting_for_its_body() {
        let (mut connection, mut peer) = pair();
        peer.write_all(&[0x34, 0xff, 0xff, 0x7f]).unwrap();
        refused(&connection, "packet_too_large");
        // The write side stays: the runtime can name the cause, and what
        // the peer still sends is dropped, not framed.
        peer.write_all(&[0xc0, 0]).unwrap();
        connection
            .outgoing
            .try_send(Write {
                correlation: None,
                bytes: FrameBytes::from_slice(&[0xe0, 2, 0x95, 0]),
                payload: None,
                expiry: None,
                report: WriteReport::Complete,
                live: None,
            })
            .unwrap();
        let mut answer = [0u8; 4];
        peer.read_exact(&mut answer).unwrap();
        assert_eq!(answer, [0xe0, 2, 0x95, 0]);
        assert!(connection.incoming.try_recv().is_err());
        // The peer's end adds nothing to the refusal, and the transport
        // still writes until it is closed.
        drop(peer);
        thread::sleep(Duration::from_millis(50));
        assert!(connection.incoming.try_recv().is_err());
        assert!(
            !connection.is_finished(),
            "{:?}",
            connection.terminal_reason()
        );
        connection.close();
        finish(&mut connection);
    }

    #[test]
    fn eof_in_body_is_distinct_from_clean_eof() {
        let (mut connection, mut peer) = pair();
        peer.write_all(&[0x34, 3, 0]).unwrap();
        peer.shutdown(Shutdown::Write).unwrap();
        input_ended(&connection, "truncated_packet");
        connection.close();
        finish(&mut connection);
        let (mut connection, peer) = pair();
        peer.shutdown(Shutdown::Write).unwrap();
        input_ended(&connection, "eof");
        connection.close();
        finish(&mut connection);
    }

    #[test]
    fn output_is_confirmed_only_after_all_bytes_are_written() {
        let (mut connection, mut peer) = pair();
        connection
            .outgoing
            .send(Write {
                correlation: None,
                bytes: FrameBytes::from_slice(&[0xd0, 0]),
                payload: None,
                expiry: None,
                report: WriteReport::Complete,
                live: None,
            })
            .unwrap();
        let result = connection
            .written
            .recv_timeout(Duration::from_millis(600))
            .unwrap();
        assert!(matches!(
            result,
            Written::Complete {
                correlation: None,
                bytes: 2
            }
        ));
        let mut bytes = [0; 2];
        peer.set_read_timeout(Some(Duration::from_millis(600)))
            .unwrap();
        peer.read_exact(&mut bytes).unwrap();
        assert_eq!(bytes, [0xd0, 0]);
        connection.close();
        finish(&mut connection);
    }

    #[test]
    fn nonreading_peer_is_closed_at_its_write_timeout() {
        let pool = Reactors::new(1).unwrap();
        let (server, peer) = socket_pair();
        let mut connection = spawn_plain_on(&pool, server, system());
        socket2::SockRef::from(&peer)
            .set_recv_buffer_size(4096)
            .unwrap();
        let started = Instant::now();
        for _ in 0..OUTPUT_SLOTS {
            connection
                .outgoing
                .send(Write {
                    correlation: None,
                    bytes: FrameBytes::from(vec![0; 65_536]),
                    payload: None,
                    expiry: None,
                    report: WriteReport::Complete,
                    live: None,
                })
                .unwrap();
        }
        let mut failed = false;
        for _ in 0..OUTPUT_SLOTS {
            match connection
                .written
                .recv_timeout(Duration::from_secs(1))
                .unwrap()
            {
                Written::Failed { code, .. } => {
                    assert_eq!(code, "write_timeout");
                    failed = true;
                    break;
                }
                Written::Complete { .. } => {}
                other => panic!("unexpected result: {other:?}"),
            }
        }
        assert!(failed, "test did not reach socket backpressure");
        assert!(started.elapsed() < Duration::from_secs(1));
        finish(&mut connection);
    }

    #[test]
    fn cancellation_ends_idle_and_partial_socket_tasks() {
        for partial in [false, true] {
            let (mut connection, mut peer) = pair();
            if partial {
                peer.write_all(&[0x34, 127, 0]).unwrap();
            }
            connection.close();
            finish(&mut connection);
        }
    }

    #[test]
    fn noncanonical_header_is_a_malformed_packet_not_clean_eof() {
        let (mut connection, mut peer) = pair();
        peer.write_all(&[0xc0, 0x80, 0]).unwrap();
        refused(&connection, "malformed_header");
        connection.close();
        finish(&mut connection);
    }

    /// Runs a task the way its reactor thread does: again while it advances
    /// and has not settled.
    fn turn_until_rest(task: &mut Task, scratch: &mut ReactorScratch) {
        for _ in 0..reactor::TURNS {
            let done = task.turn(scratch).unwrap();
            if !done.progress || done.settled {
                return;
            }
        }
        panic!("the task did not rest within one reactor burst");
    }

    /// A burst smaller than the read buffer is taken by one `recv`, which
    /// returns less than it asked for. The task does not ask again in that
    /// turn; it reported progress, so the reactor runs it again, and that
    /// turn's `recv` sees EAGAIN before the task rests. One read with data
    /// and one EAGAIN, where the task used to pay a second EAGAIN in the
    /// turn of the data (Lot 12 phase 0: 74 % of `recvfrom` calls).
    #[test]
    fn a_burst_that_fits_the_read_buffer_costs_one_read_and_one_eagain() {
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        let mut scratch = ReactorScratch::new();
        turn_until_rest(&mut task, &mut scratch);
        peer.write_all(&[0xc0, 0, 0xc0, 0, 0xc0, 0]).unwrap();
        thread::sleep(Duration::from_millis(20));
        let before = connection.socket_reads();
        task.readable(false);
        turn_until_rest(&mut task, &mut scratch);
        let reads = connection.socket_reads() - before;
        let mut incoming = VecDeque::new();
        connection.drain_incoming(&mut incoming, 8);
        assert_eq!(incoming.len(), 3, "the burst was not read: {incoming:?}");
        assert_eq!(reads, 2, "one read with data, one EAGAIN");
    }

    // Reads per scenario (lot12-io). A turn calls `recv` only while the
    // task owes a read: since its start, or since its reactor last reported
    // the socket readable (`Driven::readable`), and until a read returns
    // EAGAIN. The reactor calls `readable` before the turn an event runs;
    // these tests call it where an event would have come.

    fn rest_and_count(
        task: &mut Task,
        scratch: &mut ReactorScratch,
        connection: &Connection,
    ) -> usize {
        let before = connection.socket_reads();
        turn_until_rest(task, scratch);
        connection.socket_reads() - before
    }

    /// A turn run with no readiness (a coordinator wake, a deadline tick)
    /// on a drained socket calls no `recv`.
    #[test]
    fn a_turn_without_readiness_on_a_drained_socket_reads_nothing() {
        let (connection, _peer) = manual_pair();
        let mut task = manual_task(&connection);
        let mut scratch = ReactorScratch::new();
        assert_eq!(
            rest_and_count(&mut task, &mut scratch, &connection),
            1,
            "the first turn drains"
        );
        for _ in 0..3 {
            assert_eq!(rest_and_count(&mut task, &mut scratch, &connection), 0);
        }
    }

    /// A request and its response: the request costs one read with data and
    /// one EAGAIN; the turns that write the response read nothing.
    #[test]
    fn a_request_and_its_response_cost_two_reads_and_no_read_on_the_write() {
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        let mut scratch = ReactorScratch::new();
        rest_and_count(&mut task, &mut scratch, &connection);
        peer.write_all(&[0xc0, 0]).unwrap();
        thread::sleep(Duration::from_millis(20));
        task.readable(false);
        assert_eq!(
            rest_and_count(&mut task, &mut scratch, &connection),
            2,
            "one read with data, one EAGAIN"
        );
        let mut incoming = VecDeque::new();
        connection.drain_incoming(&mut incoming, 8);
        assert_eq!(incoming.len(), 1, "{incoming:?}");
        connection.try_send_outgoing(pingresp(1)).unwrap();
        assert_eq!(
            rest_and_count(&mut task, &mut scratch, &connection),
            0,
            "a write-only turn read the socket"
        );
        let mut answer = [0u8; 2];
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        peer.read_exact(&mut answer).unwrap();
        assert_eq!(answer, [0xd0, 0]);
    }

    /// The input lane fills while bytes remain unread. When the core takes
    /// from the lane the task runs again with no new readiness, and still
    /// reads the rest: a read stopped by credit is still owed. The core knows
    /// that the input stopped, and that it went on.
    #[test]
    fn a_read_stopped_by_a_full_lane_is_resumed_without_a_new_edge() {
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        let mut scratch = ReactorScratch::new();
        rest_and_count(&mut task, &mut scratch, &connection);
        assert_eq!(connection.output_progress().input_changes, 0);
        let total = INPUT_SLOTS + 4;
        let burst: Vec<u8> = (0..total).flat_map(|_| [0xc0u8, 0]).collect();
        peer.write_all(&burst).unwrap();
        thread::sleep(Duration::from_millis(20));
        task.readable(false);
        turn_until_rest(&mut task, &mut scratch);
        assert_eq!(connection.output_progress().input_changes, 1);
        let mut incoming = VecDeque::new();
        let deadline = Instant::now() + Duration::from_secs(2);
        while incoming.len() < total && Instant::now() < deadline {
            connection.drain_incoming(&mut incoming, INPUT_SLOTS);
            // The consumer returned credit: the task runs again, no event.
            turn_until_rest(&mut task, &mut scratch);
        }
        assert_eq!(incoming.len(), total, "the rest of the burst was not read");
        let progress = connection.output_progress();
        assert_eq!(
            (progress.input_changes, progress.received),
            (2, 2 * total as u64)
        );
        assert_eq!(rest_and_count(&mut task, &mut scratch, &connection), 0);
    }

    /// A `TimedOut` read (reported once by a connection the kernel timed
    /// out, before its end of file) does not count as EAGAIN: the read
    /// stays owed and the end is seen on the next turn.
    #[test]
    fn read_owed_is_cleared_by_eagain_only() {
        for (kind, clears) in [
            (io::ErrorKind::WouldBlock, true),
            (io::ErrorKind::TimedOut, false),
        ] {
            assert!(retryable(&io::Error::from(kind)));
            assert_eq!(clears_read_debt(&io::Error::from(kind)), clears, "{kind:?}");
        }
    }

    /// Review SO4: the single-owner pass tells a transport step that only
    /// wrote from one that published input by `read_bytes`. A step that
    /// publishes an input without a `recv` (a held packet and the leftover
    /// behind it, once the core returned credit) counts as input.
    #[test]
    fn an_input_published_without_a_read_counts_as_input() {
        reactor::count_reads_for_test();
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        let mut scratch = ReactorScratch::new();
        turn_until_rest(&mut task, &mut scratch);
        let total = INPUT_SLOTS + 4;
        let burst: Vec<u8> = (0..total).flat_map(|_| [0xc0u8, 0]).collect();
        peer.write_all(&burst).unwrap();
        thread::sleep(Duration::from_millis(20));
        task.readable(false);
        turn_until_rest(&mut task, &mut scratch);
        let mut incoming = VecDeque::new();
        connection.drain_incoming(&mut incoming, total);
        assert_eq!(incoming.len(), INPUT_SLOTS, "the lane is full");
        let (before, reads) = (reactor::read_bytes(), connection.socket_reads());
        // The core returned credit: the task runs again, no event.
        turn_until_rest(&mut task, &mut scratch);
        connection.drain_incoming(&mut incoming, total);
        assert_eq!(incoming.len(), total, "the rest was not published");
        assert!(
            connection.socket_reads() - reads <= 1,
            "the rest was read from the socket, not from the task"
        );
        assert!(
            reactor::read_bytes() > before,
            "inputs published without a recv were not counted"
        );
    }

    /// Through a reactor: what arrives after the task rested is read on the
    /// event it raises, and a frame written in between costs no read.
    #[test]
    fn under_a_reactor_an_arrival_after_rest_is_read_and_a_write_costs_no_read() {
        let (connection, mut peer) = pair();
        thread::sleep(Duration::from_millis(30));
        let rest = connection.socket_reads();
        connection.try_send_outgoing(pingresp(1)).unwrap();
        let mut answer = [0u8; 2];
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        peer.read_exact(&mut answer).unwrap();
        thread::sleep(Duration::from_millis(30));
        assert_eq!(
            connection.socket_reads(),
            rest,
            "the write turn read the socket"
        );
        peer.write_all(&[0xc0, 0]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if let Ok(packet) = connection.incoming.try_recv() {
                assert!(matches!(packet, Incoming::Packet { first: 0xc0, .. }));
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the PINGREQ after rest was not read"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// The read that stops after a short `recv` loses no readiness: what
    /// arrives next, a whole packet or the rest of a split one, is read on
    /// the next edge.
    #[test]
    fn what_arrives_after_a_short_read_is_still_read() {
        let (mut connection, mut peer) = pair();
        let next = |connection: &Connection, what: &str| {
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                if let Ok(packet) = connection.incoming.try_recv() {
                    break packet;
                }
                assert!(Instant::now() < deadline, "{what} never arrived");
                thread::sleep(Duration::from_millis(1));
            }
        };
        peer.write_all(&[0xc0, 0]).unwrap();
        assert!(matches!(
            next(&connection, "the first PINGREQ"),
            Incoming::Packet { first: 0xc0, .. }
        ));
        thread::sleep(Duration::from_millis(20));
        peer.write_all(&[0xc0, 0, 0x30]).unwrap();
        assert!(matches!(
            next(&connection, "the second PINGREQ"),
            Incoming::Packet { first: 0xc0, .. }
        ));
        thread::sleep(Duration::from_millis(20));
        peer.write_all(&[4, 0, 1, b't', 7]).unwrap();
        assert!(matches!(
            next(&connection, "the split PUBLISH"),
            Incoming::Packet { first: 0x30, ref body, .. } if body.as_slice() == [0, 1, b't', 7]
        ));
        assert!(!connection.is_finished());
        connection.close();
        finish(&mut connection);
    }

    /// Single-owner mode (review SO1): a final packet and the end of file
    /// queued before one `epoll_wait` raise one edge. The short read that
    /// takes the packet does not prove the socket drained: the end of file
    /// is still read, and the connection ends, with no further edge.
    #[test]
    fn a_final_packet_and_its_end_of_file_behind_one_edge_end_the_single_owner_task() {
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        task.short_rests = true;
        let mut owner = reactor::InlineHarness::new(Box::new(task));
        for _ in 0..4 {
            owner.pass();
        }
        assert!(!owner.finished());
        peer.write_all(&[0xc0, 0]).unwrap();
        peer.shutdown(Shutdown::Write).unwrap();
        thread::sleep(Duration::from_millis(20));
        for _ in 0..16 {
            owner.pass();
        }
        let mut incoming = VecDeque::new();
        connection.drain_incoming(&mut incoming, 8);
        assert!(
            matches!(incoming.front(), Some(Incoming::Packet { first: 0xc0, .. })),
            "the final packet was not read: {incoming:?}"
        );
        assert!(
            matches!(incoming.get(1), Some(Incoming::InputEnded { code: "eof" })),
            "the end of file behind the final packet was never read: {incoming:?}"
        );
        assert!(!owner.finished(), "the task ended on the peer's end");
    }

    /// Threaded plain-TCP tasks share `Loop::wait_with` -> `Driven::readable(closed)`
    /// with single-owner mode: a short read proves the socket held no more at
    /// that instant and Linux edge-triggered epoll reports every later arrival,
    /// so each packet arrival must cost one `recv` with data and zero proving
    /// `EAGAIN` `recv`.
    #[test]
    fn threaded_plain_task_short_read_rests_without_proving_eagain() {
        let pool = Reactors::new(1).unwrap();
        let clock = system();
        let (server, mut peer) = socket_pair();
        let mut connection = spawn_plain_on(&pool, server, clock);
        let wait_rest = |connection: &Connection, what: &str| {
            let deadline = Instant::now() + Duration::from_secs(2);
            while !connection.core.link.rests() {
                assert!(Instant::now() < deadline, "{what}: task did not rest");
                thread::sleep(Duration::from_millis(1));
            }
        };
        let next_ping = |connection: &Connection, what: &str| {
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                if let Ok(packet) = connection.incoming.try_recv() {
                    assert!(
                        matches!(packet, Incoming::Packet { first: 0xc0, .. }),
                        "{what}: unexpected {packet:?}"
                    );
                    return;
                }
                assert!(Instant::now() < deadline, "{what}: packet never arrived");
                thread::sleep(Duration::from_millis(1));
            }
        };
        wait_rest(&connection, "initial rest");
        let before = connection.socket_reads();
        peer.write_all(&[0xc0, 0]).unwrap();
        next_ping(&connection, "first PINGREQ");
        wait_rest(&connection, "after first PINGREQ");
        assert_eq!(
            connection.socket_reads() - before,
            1,
            "a short read on a threaded plain task must not make a proving EAGAIN recv"
        );
        peer.write_all(&[0xc0, 0]).unwrap();
        next_ping(&connection, "second PINGREQ");
        wait_rest(&connection, "after second PINGREQ");
        assert_eq!(
            connection.socket_reads() - before,
            2,
            "the second arrival after a short-read rest must cost one recv only"
        );
        connection.close();
        finish(&mut connection);
    }

    /// Threaded plain-TCP tasks with `short_rests` still drain EOF behind a
    /// final packet on one edge — both when the FIN arrives after the task
    /// rested and when the final packet and FIN were already queued before
    /// `epoll_ctl(ADD)`.
    #[test]
    fn threaded_plain_task_final_packet_and_eof_behind_one_edge_ends_cleanly() {
        let pool = Reactors::new(1).unwrap();
        let clock = system();

        // Case 1: final packet + FIN after initial rest.
        {
            let (server, mut peer) = socket_pair();
            let connection = spawn_plain_on(&pool, server, Arc::clone(&clock));
            let deadline = Instant::now() + Duration::from_secs(2);
            while !connection.core.link.rests() {
                assert!(Instant::now() < deadline, "task never reached initial rest");
                thread::sleep(Duration::from_millis(1));
            }
            peer.write_all(&[0xc0, 0]).unwrap();
            peer.shutdown(Shutdown::Write).unwrap();
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut incoming = VecDeque::new();
            while incoming.len() < 2 {
                assert!(
                    Instant::now() < deadline,
                    "EOF behind final packet was never read after rest"
                );
                connection.drain_incoming(&mut incoming, 8);
                thread::sleep(Duration::from_millis(1));
            }
            assert!(
                matches!(incoming.front(), Some(Incoming::Packet { first: 0xc0, .. })),
                "the final packet was not read: {incoming:?}"
            );
            assert!(
                matches!(incoming.get(1), Some(Incoming::InputEnded { code: "eof" })),
                "{incoming:?}"
            );
            assert!(!connection.is_finished());
            connection.close();
        }

        // Case 2: final packet + FIN already queued before registration.
        {
            let (server, mut peer) = socket_pair();
            peer.write_all(&[0xc0, 0]).unwrap();
            peer.shutdown(Shutdown::Write).unwrap();
            thread::sleep(Duration::from_millis(10));
            let connection = spawn_plain_on(&pool, server, clock);
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut incoming = VecDeque::new();
            while incoming.len() < 2 {
                assert!(
                    Instant::now() < deadline,
                    "pre-queued EOF behind final packet was never read"
                );
                connection.drain_incoming(&mut incoming, 8);
                thread::sleep(Duration::from_millis(1));
            }
            assert!(
                matches!(incoming.front(), Some(Incoming::Packet { first: 0xc0, .. })),
                "the pre-queued final packet was not read: {incoming:?}"
            );
            assert!(
                matches!(incoming.get(1), Some(Incoming::InputEnded { code: "eof" })),
                "{incoming:?}"
            );
            assert!(!connection.is_finished());
            connection.close();
        }
    }

    /// A plain-TCP turn that drains its short read or completes its output
    /// leaves no remaining work and reports `settled: true`, skipping both
    /// the burst-time clock read and the confirming empty turn. Once a
    /// closed/error edge disables `short_rests`, a short read reports
    /// `settled: false` so the follow-up turn observes EOF.
    #[test]
    fn settled_plain_turn_skips_confirming_turn_and_closed_edge_disables_short_rests() {
        let (connection, mut peer) = manual_pair();
        let mut task = manual_task(&connection);
        task.short_rests = true;
        let mut scratch = ReactorScratch::new();
        turn_until_rest(&mut task, &mut scratch);

        // 1. Short read of a single packet settles in one turn and one recv.
        peer.write_all(&[0xc0, 0]).unwrap();
        thread::sleep(Duration::from_millis(20));
        let before = connection.socket_reads();
        task.readable(false);
        let done = task.turn(&mut scratch).unwrap();
        assert!(done.progress && done.settled && done.deadline.is_none());
        assert_eq!(connection.socket_reads() - before, 1);

        // 2. Write-only turn settles in one turn and zero recvs.
        connection.try_send_outgoing(pingresp(1)).unwrap();
        let done = task.turn(&mut scratch).unwrap();
        assert!(done.progress && done.settled && done.deadline.is_none());
        assert_eq!(connection.socket_reads() - before, 1);
        let mut reply = [0u8; 2];
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        peer.read_exact(&mut reply).unwrap();
        assert_eq!(reply, [0xd0, 0]);

        // 3. Closed edge disables `short_rests`, so the short read does not settle
        //    and the follow-up turn reads EOF.
        peer.write_all(&[0xc0, 0]).unwrap();
        peer.shutdown(Shutdown::Write).unwrap();
        thread::sleep(Duration::from_millis(20));
        task.readable(true);
        let done = task.turn(&mut scratch).unwrap();
        assert!(done.progress && !done.settled);
        assert!(task.turn(&mut scratch).unwrap().progress);
        let mut incoming = VecDeque::new();
        connection.drain_incoming(&mut incoming, 8);
        assert!(
            matches!(incoming.back(), Some(Incoming::InputEnded { code: "eof" })),
            "{incoming:?}"
        );
    }

    /// A core that takes nothing slows the peer through its transport. The
    /// lane holds its packets, one more is held by the task, the rest stay
    /// in the socket, and all of them arrive in order once the core takes
    /// values again (record 0046).
    #[test]
    fn input_saturation_is_backpressure_and_loses_no_packet() {
        let (mut connection, mut peer) = pair();
        let packets = INPUT_SLOTS + 6;
        for index in 0..packets {
            peer.write_all(&[0x30, 4, 0, 1, b't', u8::try_from(index).unwrap()])
                .unwrap();
        }
        // Longer than any wait the task once bounded before closing.
        thread::sleep(Duration::from_millis(400));
        assert!(!connection.is_finished(), "a slow core closed its peer");
        assert_eq!(connection.terminal_reason(), None);
        for index in 0..packets {
            let deadline = Instant::now() + Duration::from_millis(600);
            let packet = loop {
                match connection.incoming.try_recv() {
                    Ok(packet) => break packet,
                    Err(_) => assert!(Instant::now() < deadline, "packet {index} never arrived"),
                }
                thread::sleep(Duration::from_millis(1));
            };
            assert!(
                matches!(packet, Incoming::Packet { first: 0x30, ref body, .. } if body.last() == Some(&u8::try_from(index).unwrap())),
                "packet {index} out of order: {packet:?}"
            );
        }
        connection.close();
        finish(&mut connection);
    }

    #[test]
    fn cancellation_reports_every_accepted_output_frame() {
        let (mut connection, _peer) = pair();
        for _ in 0..OUTPUT_SLOTS {
            connection
                .outgoing
                .send(Write {
                    correlation: None,
                    bytes: FrameBytes::from(vec![0; 65_536]),
                    payload: None,
                    expiry: None,
                    report: WriteReport::Complete,
                    live: None,
                })
                .unwrap();
        }
        connection.close();
        finish(&mut connection);
        assert_eq!(connection.written.try_iter().count(), OUTPUT_SLOTS);
    }

    /// The bytes a socket holds, one pull at a time; empty: nothing to read.
    struct Held(std::collections::VecDeque<u8>);

    impl Source for Held {
        fn ahead(
            &mut self,
            _observed: &mut Option<FrameObservation>,
        ) -> Result<&[u8], &'static str> {
            Ok(self.0.make_contiguous())
        }

        fn pass(&mut self, count: usize) {
            self.0.drain(..count);
        }

        fn pull(&mut self, into: &mut [u8], _partial: bool) -> Result<usize, &'static str> {
            let count = into.len().min(self.0.len());
            for (slot, byte) in into.iter_mut().zip(self.0.drain(..count)) {
                *slot = byte;
            }
            Ok(count)
        }
    }

    /// The packet in progress in `parser` has waited `longer`.
    fn waited(parser: &mut Parser, longer: Duration) {
        let partial = parser.partial.as_mut().unwrap();
        partial.wait.as_mut().unwrap().since -= longer;
    }

    /// A partial packet whose rest arrived in time but is read after the
    /// timeout, because the reading thread stalled, completes: the timeout
    /// is judged only once every byte available has been read. With
    /// nothing more to read, the same packet times out.
    #[test]
    fn a_partial_packet_read_late_completes_and_times_out_only_when_starved() {
        let clock = system();
        let publish = [
            0x32, 0x0c, 0, 1, b't', 0, 7, 0, b'p', b'a', b'y', b'l', b'o', b'a',
        ];
        for split in [1, 2, 5, 13] {
            let mut parser = Parser::default();
            let mut source = Held(publish[..split].iter().copied().collect());
            assert!(matches!(
                parser.packet(&mut source, &clock, &mut None),
                Ok(None)
            ));
            waited(&mut parser, PARTIAL_PACKET_TIMEOUT + Duration::from_secs(1));
            source.0.extend(&publish[split..]);
            match parser.packet(&mut source, &clock, &mut None) {
                Ok(Some(Incoming::Packet { first, body, .. })) => {
                    assert_eq!(first, 0x32);
                    assert_eq!(&body[..], &publish[2..], "split {split}");
                }
                other => panic!("split {split}: the packet read late was refused: {other:?}"),
            }
            let mut parser = Parser::default();
            let mut source = Held(publish[..split].iter().copied().collect());
            assert!(matches!(
                parser.packet(&mut source, &clock, &mut None),
                Ok(None)
            ));
            waited(&mut parser, PARTIAL_PACKET_TIMEOUT);
            assert_eq!(
                parser.packet(&mut source, &clock, &mut None).err(),
                Some("partial_packet_timeout"),
                "split {split}"
            );
        }
    }

    /// Each byte of a packet starts its time again: a byte just before every
    /// limit keeps the packet open for as long as it takes, and the first
    /// silence that lasts the whole time ends it.
    #[test]
    fn each_byte_of_a_packet_starts_its_time_again() {
        const NEARLY: Duration = Duration::from_millis(100);
        let clock = system();
        let next = |parser: &mut Parser, bytes: &[u8]| {
            parser.packet(
                &mut Held(bytes.iter().copied().collect()),
                &clock,
                &mut None,
            )
        };
        let mut parser = Parser::default();
        assert!(matches!(next(&mut parser, &[0x30, 9, 0]), Ok(None)));
        for byte in 1..=6 {
            waited(&mut parser, PARTIAL_PACKET_TIMEOUT - NEARLY);
            assert!(matches!(next(&mut parser, &[byte]), Ok(None)), "{byte}");
            let left = parser.deadline().unwrap() - Instant::now();
            assert!(left > PARTIAL_PACKET_TIMEOUT - NEARLY, "{byte}: {left:?}");
        }
        waited(&mut parser, PARTIAL_PACKET_TIMEOUT - NEARLY);
        assert!(matches!(next(&mut parser, &[]), Ok(None)));
        waited(&mut parser, NEARLY);
        assert_eq!(
            next(&mut parser, &[]).err(),
            Some("partial_packet_timeout"),
            "a silent packet"
        );
    }

    /// `mqttiumd_partial_packet_timeout`: a started packet whose bytes stop
    /// coming ends its connection at the configured time (1 s), not at the
    /// default (60 s); a raised time (70 s) is the partial packet's deadline.
    #[test]
    fn a_configured_partial_packet_timeout_is_the_packet_budget() {
        let (server, mut peer) = socket_pair();
        let mut connection = spawn_plain_on_pool(
            Reactors::shared().unwrap(),
            server,
            system(),
            Wake::new(),
            None,
            false,
            false,
            TransportLimits {
                partial_packet: Duration::from_secs(1),
                ..TransportLimits::DEFAULT
            },
            Plain,
        )
        .unwrap();
        let start = Instant::now();
        peer.write_all(&[0x34, 127]).unwrap();
        match connection
            .incoming
            .recv_timeout(Duration::from_secs(4))
            .unwrap()
        {
            Incoming::InputEnded { code } => assert_eq!(code, "partial_packet_timeout"),
            packet => panic!("incomplete packet was accepted: {packet:?}"),
        }
        let took = start.elapsed();
        assert!(
            took >= Duration::from_secs(1) && took < Duration::from_secs(3),
            "ended after {took:?}"
        );
        connection.close();
        finish(&mut connection);
        // Raised: the deadline the reactor waits for is 70 s after the
        // packet first starved, and it has not timed out at 60 s.
        let clock = system();
        let mut parser = Parser::with_partial_timeout(Duration::from_secs(70));
        let mut source = Held([0x34, 127].into_iter().collect());
        let first = Instant::now();
        assert!(matches!(
            parser.packet(&mut source, &clock, &mut None),
            Ok(None)
        ));
        let deadline = parser.deadline().expect("a starved packet has a deadline");
        assert!(
            deadline >= first + Duration::from_secs(70)
                && deadline < Instant::now() + Duration::from_secs(70),
            "deadline {:?} after the first starvation",
            deadline - first
        );
        waited(&mut parser, PARTIAL_PACKET_TIMEOUT);
        assert!(matches!(
            parser.packet(&mut source, &clock, &mut None),
            Ok(None)
        ));
    }

    /// A body that arrives in pieces is read whole, whether its bytes come
    /// through the scratch buffer or straight into the packet.
    #[test]
    fn a_body_in_pieces_is_assembled_exactly() {
        for length in [60usize, 3 * 65_536 + 17] {
            let (mut connection, mut peer) = pair();
            let body: Vec<u8> = (0..length).map(|i| (i % 251) as u8).collect();
            let mut header = vec![0x30];
            let mut rest = length;
            loop {
                let byte = (rest % 128) as u8;
                rest /= 128;
                header.push(if rest > 0 { byte | 0x80 } else { byte });
                if rest == 0 {
                    break;
                }
            }
            header.extend_from_slice(&body[..7]);
            peer.write_all(&header).unwrap();
            for piece in body[7..].chunks(length / 3 + 1) {
                thread::sleep(Duration::from_millis(30));
                peer.write_all(piece).unwrap();
            }
            match connection
                .incoming
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
            {
                Incoming::Packet {
                    first, body: got, ..
                } => {
                    assert_eq!(first, 0x30);
                    assert!(got == body[..], "body of {length} bytes differs");
                }
                other => panic!("no packet: {other:?}"),
            }
            connection.close();
            finish(&mut connection);
        }
    }

    /// A packet that arrives one byte at a time does not move at each of
    /// them: its room grows when it is full, to twice what has arrived.
    #[test]
    fn the_room_of_a_packet_grows_only_when_it_is_full() {
        const TOTAL: usize = 100_000;
        let mut body = FrameBytes::empty();
        let mut growths = 0;
        for arrived in 1..=TOTAL {
            let before = body.room();
            grow_body(&mut body, arrived, TOTAL).unwrap();
            growths += usize::from(body.room() != before);
            body.extend_from_slice(&[7]);
            assert!((arrived..=(2 * arrived).max(64)).contains(&body.room()));
        }
        // 64 bytes, 128, and so on to 65,536, then its own length.
        assert_eq!((growths, body.room()), (12, TOTAL));
    }

    /// The bytes of a PUBLISH whose body has `total` bytes, each its
    /// position, and the lengths of the pieces it is sent in: a header and
    /// ten bytes, one byte, a few, more than the scratch buffer, the rest.
    pub(super) fn in_pieces(total: usize) -> (Vec<u8>, Vec<usize>) {
        let mut bytes = vec![0x30];
        let mut rest = total;
        while rest > 0 {
            let low = (rest % 128) as u8;
            rest /= 128;
            bytes.push(if rest > 0 { low | 0x80 } else { low });
        }
        let mut pieces = vec![bytes.len() + 10, 1, 700, 40_000, 1, 100_000];
        bytes.extend((0..total).map(|at| (at % 251) as u8));
        pieces.push(bytes.len() - pieces.iter().sum::<usize>());
        (bytes, pieces)
    }

    /// Whether `sent` bytes of the body of the packet in progress in `parser`
    /// have been read.
    pub(super) fn arrived(parser: &Parser, sent: usize) -> bool {
        (parser.partial.as_ref()).is_some_and(|partial| partial.offset == sent)
    }

    /// The memory of the packet in progress in `parser` is counted for the
    /// transport of `core`: within what is its own, then all its length.
    pub(super) fn counted_whole(core: &ConnCore, parser: &Parser) {
        let Some(partial) = &parser.partial else {
            return;
        };
        let held = room::Holder::held(core);
        let memory = partial.body.room().max(INLINE_FRAME_CAP);
        assert!(
            memory <= held.room.max(room::OWN),
            "{memory} bytes of memory, {held:?}"
        );
    }

    /// The only packet of `connection` has the body `expected`, in as much
    /// room.
    pub(super) fn whole(connection: &Connection, expected: &[u8]) {
        match connection.incoming.recv_timeout(Duration::ZERO).unwrap() {
            Incoming::Packet {
                body: FrameBytes::Heap(body),
                ..
            } => {
                assert!(body == expected, "the body differs");
                assert_eq!(body.capacity(), expected.len());
            }
            other => panic!("no long packet: {other:?}"),
        }
    }

    /// A long packet takes memory that is counted, whatever the pieces that it
    /// comes in: no more than what is its own before it has room, then its
    /// length. Whole, it has the room of its bytes and no more.
    #[test]
    fn the_memory_of_a_long_packet_is_counted() {
        const TOTAL: usize = 1 << 20;
        let (connection, mut peer) = manual_pair();
        connection.open_input(0);
        let mut task = manual_task(&connection);
        let mut scratch = ReactorScratch::new();
        let (bytes, pieces) = in_pieces(TOTAL);
        let header = bytes.len() - TOTAL;
        let mut sent = 0;
        for piece in pieces {
            let part = &bytes[sent..sent + piece];
            sent += piece;
            thread::scope(|scope| {
                scope.spawn(|| peer.write_all(part).unwrap());
                let end = Instant::now() + Duration::from_secs(20);
                while !arrived(&task.parser, sent - header) && connection.queued_incoming() == 0 {
                    assert!(Instant::now() < end, "{sent} bytes sent, not read");
                    task.readable(false);
                    task.turn(&mut scratch).unwrap();
                    counted_whole(&task.core, &task.parser);
                }
            });
        }
        whole(&connection, &bytes[header..]);
        assert_eq!(room::Holder::held(&*task.core).whole, bytes.len());
    }

    /// Defect D7: draining a saturated outgoing socket must wake the routed
    /// delivery shard directly so held effects do not wait for a 1 ms timer.
    #[test]
    fn socket_drain_wakes_shard_without_polling_tick() {
        let (mut connection, mut peer) = pair();
        let (effect, key) = correlation(1).unwrap();
        let wake = Wake::new();
        let inbox = ShardInbox::new(wake.clone(), 4, 4);
        assert!(connection.install_shard_route(ShardIoRoute::new(
            effect.owner,
            key,
            Arc::clone(&inbox),
        )));
        connection.hold_output(true);
        let shard = connection.outgoing_handle();
        let frame = || Write {
            correlation: None,
            bytes: FrameBytes::from_slice(&[0xd0, 0]),
            payload: None,
            expiry: None,
            report: WriteReport::None,
            live: None,
        };
        for _ in 0..OUTPUT_SLOTS {
            shard.try_send_outgoing(frame()).unwrap();
        }
        assert!(matches!(
            shard.try_send_outgoing(frame()),
            Err(TrySendError::Full(_))
        ));
        let _ = wake.take();
        connection.hold_output(false);
        let woken = wake.wait(Duration::from_millis(400));
        let mut drained = [0u8; 2];
        peer.set_read_timeout(Some(Duration::from_millis(400)))
            .unwrap();
        let _ = peer.read(&mut drained);
        connection.close();
        finish(&mut connection);
        assert!(
            woken,
            "draining a saturated socket did not signal the waiting delivery shard (D7)"
        );
    }

    /// How a deadline witness drives its transport: on the one reactor
    /// thread of a pool of its own, or on the test thread as the single
    /// owner does (`--io-threads 0`). Either way the pool counts the waits
    /// of its loop that their bound ended: its timed wake-ups.
    pub(super) enum Driver {
        Threads(Reactors),
        Owner(reactor::InlinePool),
    }

    impl Driver {
        pub(super) fn both() -> [Self; 2] {
            [
                Self::Threads(Reactors::new(1).unwrap()),
                Self::Owner(Reactors::inline_for_test()),
            ]
        }

        pub(super) fn pool(&self) -> &Reactors {
            match self {
                Self::Threads(pool) => pool,
                Self::Owner(owner) => &owner.0,
            }
        }

        pub(super) fn name(&self) -> &'static str {
            match self {
                Self::Threads(_) => "reactor thread",
                Self::Owner(_) => "single owner",
            }
        }

        fn timed_wakes(&self) -> usize {
            self.pool().timed_wakes_for_test()
        }

        /// Runs the transports until `done`, for at most `patience`: the
        /// owner makes its passes, each bound by what is left of it.
        pub(super) fn until(&self, patience: Duration, mut done: impl FnMut() -> bool) -> bool {
            let end = Instant::now() + patience;
            loop {
                if done() {
                    return true;
                }
                let left = end.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return false;
                }
                match self {
                    Self::Threads(_) => thread::sleep(left.min(Duration::from_millis(1))),
                    Self::Owner(owner) => owner.pass(left),
                }
            }
        }

        /// A plain transport of this driver's pool on `server`.
        fn spawn(&self, server: TcpStream) -> Connection {
            self.spawn_parsing(server, Parser::default())
        }

        fn spawn_parsing(&self, server: TcpStream, parser: Parser) -> Connection {
            let (core, connection) =
                open_on(self.pool(), server, Wake::new(), None, false).unwrap();
            let task = Task {
                core: Arc::clone(&core),
                framing: Plain,
                clock: system(),
                leftover: None,
                parser,
                stalled: None,
                active: None,
                read_owed: true,
                short_rests: true,
                may_hold_wakes: true,
                watermark: Watermark::default(),
                paused: None,
            };
            self.pool().register(&core.link, Box::new(task));
            connection
        }
    }

    /// A partial packet whose peer goes silent ends the connection at its
    /// time, two seconds here, and its loop wakes no oftener than it needs to see a
    /// stop of the broker (`gaps::sleep_until`), in both I/O modes.
    #[test]
    fn a_silent_partial_packet_is_closed_at_its_deadline_and_seldom_woken_for_before() {
        const TIMEOUT: Duration = Duration::from_secs(2);
        for driver in Driver::both() {
            let (server, mut peer) = socket_pair();
            peer.write_all(&[0x34, 127]).unwrap();
            let before = driver.timed_wakes();
            let started = Instant::now();
            let connection = driver.spawn_parsing(server, Parser::with_partial_timeout(TIMEOUT));
            assert!(
                driver.until(TIMEOUT + Duration::from_secs(2), || {
                    connection.queued_incoming() != 0
                }),
                "{}: the partial packet was never closed",
                driver.name()
            );
            let took = started.elapsed();
            let mut incoming = VecDeque::new();
            connection.drain_incoming(&mut incoming, 8);
            assert!(
                matches!(
                    incoming.front(),
                    Some(Incoming::InputEnded {
                        code: "partial_packet_timeout"
                    })
                ),
                "{}: {incoming:?}",
                driver.name()
            );
            assert!(
                took >= TIMEOUT && took < TIMEOUT + Duration::from_secs(1),
                "{}: closed after {took:?}",
                driver.name()
            );
            let timed = driver.timed_wakes() - before;
            assert!(
                timed <= crate::gaps::sleeps(TIMEOUT) + 1,
                "{}: {timed} timed wake-ups for one deadline",
                driver.name()
            );
        }
    }

    /// A write the peer does not read fails at the end of its budget, and
    /// the loop is seldom woken for it before, in both I/O modes.
    #[test]
    fn a_stalled_write_fails_at_its_deadline_and_is_seldom_woken_for_before() {
        for driver in Driver::both() {
            let (server, peer) = socket_pair();
            socket2::SockRef::from(&peer)
                .set_recv_buffer_size(4096)
                .unwrap();
            let before = driver.timed_wakes();
            let started = Instant::now();
            let connection = driver.spawn(server);
            for _ in 0..OUTPUT_SLOTS {
                connection
                    .try_send_outgoing(Write {
                        correlation: None,
                        bytes: FrameBytes::from(vec![0; 65_536]),
                        payload: None,
                        expiry: None,
                        report: WriteReport::Complete,
                        live: None,
                    })
                    .unwrap();
            }
            let mut written = Vec::new();
            assert!(
                driver.until(Duration::from_secs(3), || {
                    connection.drain_written(&mut written, WRITTEN_SLOTS);
                    connection.is_finished()
                }),
                "{}: the stalled write never failed",
                driver.name()
            );
            let took = started.elapsed();
            assert_eq!(
                connection.terminal_reason(),
                Some("write_timeout"),
                "{}",
                driver.name()
            );
            assert!(
                took >= TEST_WRITE_TIMEOUT && took < Duration::from_secs(1),
                "{}: failed after {took:?}",
                driver.name()
            );
            let timed = driver.timed_wakes() - before;
            assert!(
                timed <= crate::gaps::sleeps(TEST_WRITE_TIMEOUT) + 1,
                "{}: {timed} timed wake-ups for one write deadline",
                driver.name()
            );
            drop(peer);
        }
    }

    /// A receipt the core leaves no room for ends the transport after its
    /// wait, and the loop is seldom woken for it before, in both I/O modes.
    #[test]
    fn a_full_report_lane_ends_the_transport_at_its_deadline_and_is_seldom_woken_for_before() {
        for driver in Driver::both() {
            let (server, _peer) = socket_pair();
            let connection = driver.spawn(server);
            fill_written_lane(&connection);
            let before = driver.timed_wakes();
            let started = Instant::now();
            connection.try_send_outgoing(pingresp(1)).unwrap();
            assert!(
                driver.until(2 * RESULT_WAIT, || connection.is_finished()),
                "{}: the refused receipt never ended the transport",
                driver.name()
            );
            let took = started.elapsed();
            assert_eq!(
                connection.terminal_reason(),
                Some("write_result_queue_full"),
                "{}",
                driver.name()
            );
            assert!(
                took >= RESULT_WAIT && took < RESULT_WAIT + Duration::from_millis(500),
                "{}: ended after {took:?}",
                driver.name()
            );
            let timed = driver.timed_wakes() - before;
            assert!(
                timed <= crate::gaps::sleeps(RESULT_WAIT) + 1,
                "{}: {timed} timed wake-ups for one receipt deadline",
                driver.name()
            );
        }
    }

    /// A reader parked solely for shard credit (an acknowledgement read
    /// without it) has no deadline: its loop sleeps until the credit
    /// returns, and that return runs it, in both I/O modes.
    #[test]
    fn a_reader_parked_for_credit_has_no_timed_wake_up_and_resumes_on_its_return() {
        const PARKED: Duration = Duration::from_millis(300);
        for driver in Driver::both() {
            let (server, mut peer) = socket_pair();
            let connection = driver.spawn(server);
            let (effect, key) = correlation(9).unwrap();
            let inbox = ShardInbox::new(Wake::new(), 1, 1);
            assert!(connection.install_shard_route(ShardIoRoute::new(
                effect.owner,
                key,
                Arc::clone(&inbox)
            )));
            let spent = connection.core.reserve_shard_read(1).unwrap();
            assert_eq!(spent.remaining, 1);
            let before = driver.timed_wakes();
            let started = Instant::now();
            peer.write_all(&[0x40, 2, 0, 9]).unwrap();
            let releaser = thread::spawn(move || {
                thread::sleep(PARKED);
                drop(spent);
            });
            let mut shard = VecDeque::new();
            assert!(
                driver.until(Duration::from_secs(5), || inbox.drain_into(&mut shard, 4)
                    != 0),
                "{}: the returned credit did not run the parked reader",
                driver.name()
            );
            let took = started.elapsed();
            releaser.join().unwrap();
            assert!(
                took >= PARKED,
                "{}: the acknowledgement passed without credit",
                driver.name()
            );
            assert!(matches!(shard.pop_front(), Some(ShardIoEvent::AckPacket {
                first: 0x40, body, ..
            }) if body.as_slice() == [0, 9]));
            assert_eq!(
                driver.timed_wakes() - before,
                0,
                "{}: a reader waiting for credit was woken on a timer",
                driver.name()
            );
            assert!(!connection.is_finished());
        }
    }

    fn spawn_plain_ready_on(
        pool: &Reactors,
        stream: TcpStream,
        clock: Arc<BrokerClock>,
        wake: Wake,
        ready: (Arc<ReadyQueue>, u64),
    ) -> Connection {
        spawn_with_ready_on(pool, stream, clock, wake, ready, true).unwrap()
    }

    fn wait_task_rests(connection: &Connection, what: &str) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !connection.core.link.rests() {
            assert!(Instant::now() < deadline, "{what}: task did not rest");
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn wait_gate_deferred(gate: &reactor::StepGate, expected: usize, what: &str) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while gate.deferred_count() < expected {
            assert!(
                Instant::now() < deadline,
                "{what}: deferred={} < {expected}",
                gate.deferred_count()
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// End-of-pass coalescing witness: two connections becoming active in one
    /// reactor `run_ready` pass must publish both IDs into `ReadyQueue` and
    /// coalesce into a single coordinator `Wake` signal.
    #[test]
    fn core_wake_end_of_pass_coalesces_two_connections_into_one_wake() {
        let pool = Reactors::new(1).unwrap();
        let clock = system();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let gate = Arc::new(reactor::StepGate::default());
        reactor::gate_new_links_for_test(Arc::clone(&gate));
        let (s1, mut peer1) = socket_pair();
        let (s2, mut peer2) = socket_pair();
        let mut conn1 = spawn_plain_ready_on(
            &pool,
            s1,
            Arc::clone(&clock),
            wake.clone(),
            (Arc::clone(&ready), 1),
        );
        let mut conn2 =
            spawn_plain_ready_on(&pool, s2, clock, wake.clone(), (Arc::clone(&ready), 2));
        reactor::ungate_new_links_for_test(&gate);

        wait_task_rests(&conn1, "conn1 initial");
        wait_task_rests(&conn2, "conn2 initial");
        assert_eq!(pool.blocked_bound_for_test(0), None);

        let mut drained = Vec::new();
        ready.drain_into(&mut drained);
        let _ = conn1.take_activity();
        let _ = conn2.take_activity();
        let _ = wake.take();
        let _ = wake.take_sets_for_test();

        gate.close();
        peer1.write_all(&[0xc0, 0]).unwrap();
        wait_gate_deferred(&gate, 1, "peer1 deferred");
        peer2.write_all(&[0xc0, 0]).unwrap();
        wait_gate_deferred(&gate, 2, "peer2 deferred");
        assert_eq!(pool.blocked_bound_for_test(0), None);

        // Open under `pool.hold()` so both links enter `Shared::queue` before
        // the reactor wakes, guaranteeing both run in one `run_ready` pass.
        {
            let _hold = pool.hold();
            gate.open();
        }

        assert!(
            wake.wait(Duration::from_secs(5)),
            "end-of-pass wake never reached coordinator"
        );
        wait_task_rests(&conn1, "conn1 after pass");
        wait_task_rests(&conn2, "conn2 after pass");

        let mut ids = Vec::new();
        ready.drain_into(&mut ids);
        ids.sort_unstable();
        assert_eq!(
            ids,
            [1, 2],
            "both connections from the pass must appear in ReadyQueue"
        );
        let sets = wake.take_sets_for_test();
        assert_eq!(
            sets.len(),
            1,
            "two connections in one run_ready pass must coalesce into one wake: {sets:?}"
        );

        conn1.close();
        conn2.close();
        finish(&mut conn1);
        finish(&mut conn2);
    }

    /// The report of a message that only gives room back lists its connection,
    /// and wakes the core only if room is wanted when the connection is listed,
    /// or once half of its lane is full. Whatever comes after one that woke
    /// nobody wakes the core as always.
    #[test]
    fn a_report_of_room_wakes_the_core_only_if_room_is_wanted() {
        let pool = Reactors::new(1).unwrap();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let (stream, _peer) = socket_pair();
        let mut connection = spawn_plain_ready_on(
            &pool,
            stream,
            system(),
            wake.clone(),
            (Arc::clone(&ready), 1),
        );
        wait_task_rests(&connection, "initial");
        let core = Arc::clone(&connection.core);
        let write = |reports: usize| {
            let mut fresh: Vec<Report> = (0..reports)
                .map(|_| {
                    Report::Room(Written::Complete {
                        correlation: None,
                        bytes: 1,
                    })
                })
                .collect();
            core.flush_reports(&mut fresh, &mut None).unwrap();
        };
        // What a pass of the core does: the connections listed.
        let visit = |connection: &Connection| {
            let mut ids = Vec::new();
            ready.drain_into(&mut ids);
            connection.take_activity();
            connection.drain_written(&mut Vec::new(), WRITTEN_SLOTS);
            wake.take_pending();
            ids
        };
        visit(&connection);

        assert!(!ready.want_room(false));
        write(1);
        assert!(!wake.is_pending(), "nothing waits for the room");
        assert!(ready.want_room(true), "the core finds it before it sleeps");
        assert_eq!(visit(&connection), [1]);

        write(1);
        assert!(wake.is_pending(), "something waits for the room");
        assert_eq!(visit(&connection), [1]);

        ready.want_room(false);
        write(1);
        core.mark_active();
        assert!(wake.is_pending(), "a packet comes after the report");
        assert_eq!(visit(&connection), [1]);

        // Held back with others of its pass, it reads what is wanted when the
        // connection is listed.
        let hold = hold_core_wakes();
        write(1);
        ready.want_room(true);
        assert!(!wake.is_pending());
        drop(hold);
        assert!(
            wake.is_pending(),
            "room was wanted before the end of the pass"
        );
        assert_eq!(visit(&connection), [1]);
        ready.want_room(false);
        let hold = hold_core_wakes();
        write(1);
        drop(hold);
        assert!(!wake.is_pending());
        let hold = hold_core_wakes();
        write(1);
        core.mark_active();
        write(1);
        drop(hold);
        assert!(wake.is_pending(), "a packet came with the reports");
        assert_eq!(visit(&connection), [1]);

        write(WRITTEN_SLOTS / 2 - 1);
        assert!(!wake.is_pending());
        write(2);
        assert!(wake.is_pending(), "half of the lane is full");
        assert_eq!(visit(&connection), [1]);

        connection.close();
        finish(&mut connection);
    }

    /// The single-owner pass holds the coordinator's publications as a
    /// reactor thread's pass does: two connections that become active in
    /// one pass take the ready list's lock once and signal the coordinator
    /// once.
    #[test]
    fn core_wake_single_owner_pass_coalesces_two_connections_into_one_lock_and_wake() {
        let owner = Reactors::inline_for_test();
        let clock = system();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let (s1, mut peer1) = socket_pair();
        let (s2, mut peer2) = socket_pair();
        let conn1 = spawn_plain_ready_on(
            &owner.0,
            s1,
            Arc::clone(&clock),
            wake.clone(),
            (Arc::clone(&ready), 1),
        );
        let conn2 =
            spawn_plain_ready_on(&owner.0, s2, clock, wake.clone(), (Arc::clone(&ready), 2));
        let deadline = Instant::now() + Duration::from_secs(5);
        while !(conn1.core.link.rests() && conn2.core.link.rests()) {
            assert!(Instant::now() < deadline, "the tasks did not rest");
            owner.pass(Duration::from_millis(10));
        }
        let mut drained = Vec::new();
        ready.drain_into(&mut drained);
        let _ = conn1.take_activity();
        let _ = conn2.take_activity();
        let _ = wake.take();
        let _ = wake.take_sets_for_test();
        let _ = ready.take_publications_for_test();

        // Both packets are in their sockets before the pass polls: one pass
        // runs both tasks.
        peer1.write_all(&[0xc0, 0]).unwrap();
        peer2.write_all(&[0xc0, 0]).unwrap();
        owner.pass(Duration::from_secs(5));

        let mut ids = Vec::new();
        ready.drain_into(&mut ids);
        ids.sort_unstable();
        assert_eq!(ids, [1, 2], "both connections of the pass are listed ready");
        assert_eq!(
            ready.take_publications_for_test(),
            1,
            "two connections active in one single-owner pass take the ready list's lock once"
        );
        let sets = wake.take_sets_for_test();
        assert_eq!(
            sets.len(),
            1,
            "two connections active in one single-owner pass signal one wake: {sets:?}"
        );
        conn1.close();
        conn2.close();
    }

    /// The single owner's own signal is not held by its pass: the owner
    /// raises it at once (`Wake::signals_its_owner`), so the second task of
    /// a held pass already finds the first one's signal, while both IDs are
    /// still published once at the end of the pass. The owner's signal sets
    /// no external pending flag, and a signal from another thread still
    /// interrupts the owner's poll.
    #[test]
    fn core_wake_single_owner_pass_raises_the_owners_own_signal_at_once() {
        struct Publisher {
            core: Arc<ConnCore>,
            id: u64,
            seen: Arc<Mutex<Vec<(u64, bool)>>>,
        }

        impl reactor::Driven for Publisher {
            fn descriptor(&self) -> RawFd {
                self.core.stream.as_raw_fd()
            }
            fn may_hold_core_wakes(&self) -> bool {
                true
            }
            fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
                let mut seen = self.seen.lock().unwrap();
                if !seen.iter().any(|(id, _)| *id == self.id) {
                    seen.push((self.id, crate::wake::take_owner_signal()));
                    drop(seen);
                    self.core.mark_active();
                }
                Ok(Turn {
                    progress: true,
                    deadline: None,
                    settled: true,
                })
            }
            fn finish(self: Box<Self>, code: &'static str) {
                self.core.stop(code);
                self.core.finish_task(None, code, std::iter::empty());
            }
        }

        let owner = Reactors::inline_for_test();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        owner.tie_wake_for_test(&wake);
        assert!(wake.signals_its_owner(), "sanity: the owner's own signal");
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (server1, _peer1) = socket_pair();
        let (server2, _peer2) = socket_pair();
        let mut cores = Vec::new();
        let mut connections = Vec::new();
        for (server, id) in [(server1, 61), (server2, 62)] {
            let (core, connection) = open_on(
                &owner.0,
                server,
                wake.clone(),
                Some((Arc::clone(&ready), id)),
                false,
            )
            .unwrap();
            owner.0.register(
                &core.link,
                Box::new(Publisher {
                    core: Arc::clone(&core),
                    id,
                    seen: Arc::clone(&seen),
                }),
            );
            cores.push(core);
            connections.push(connection);
        }
        let _ = crate::wake::take_owner_signal();
        // One pass takes both registrations and runs both tasks.
        owner.pass(Duration::from_millis(10));

        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 2, "both tasks ran in the pass: {seen:?}");
        assert!(
            seen[1].1,
            "the second task of the pass found no owner signal from the first: it was held ({seen:?})"
        );
        let mut ids = Vec::new();
        ready.drain_into(&mut ids);
        ids.sort_unstable();
        assert_eq!(
            ids,
            [61, 62],
            "both connections of the pass are listed ready"
        );
        assert_eq!(
            ready.take_publications_for_test(),
            1,
            "the pass publishes both IDs under one lock"
        );
        assert!(
            crate::wake::take_owner_signal(),
            "the second task's signal is left for the owner's next pass"
        );
        assert!(
            !crate::wake::take_owner_signal(),
            "the owner's signal is consumed once"
        );
        assert!(
            !wake.is_pending(),
            "the owner's own signal set the external pending flag"
        );

        // Another thread's signal still interrupts the owner's poll.
        let signal = wake.clone();
        let signaller = thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            signal.wake();
        });
        let started = Instant::now();
        owner.pass(Duration::from_secs(10));
        signaller.join().unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "another thread's signal did not interrupt the owner's poll"
        );
        assert!(wake.is_pending(), "another thread's signal is pending");
        for connection in &connections {
            connection.close();
        }
        drop(cores);
    }

    /// `BURST_TIME` yield witness: a task that publishes to `ReadyQueue` and
    /// then yields on `BURST_TIME` while staying continuously ready must flush
    /// the coordinator publication and wake at the yield boundary rather than
    /// stranding it while `self.ready` stays non-empty.
    #[test]
    fn core_wake_burst_time_yield_flushes_while_tasks_stay_ready() {
        struct YieldPublisher {
            core: Arc<ConnCore>,
            published: bool,
            stop: Arc<AtomicBool>,
        }

        impl reactor::Driven for YieldPublisher {
            fn descriptor(&self) -> RawFd {
                self.core.stream.as_raw_fd()
            }
            fn may_hold_core_wakes(&self) -> bool {
                true
            }
            fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
                if self.stop.load(Ordering::SeqCst) {
                    return Err("stopped");
                }
                if !self.published {
                    self.published = true;
                    self.core.mark_active();
                    thread::sleep(reactor::BURST_TIME + Duration::from_millis(1));
                } else {
                    thread::sleep(Duration::from_millis(1));
                }
                Ok(Turn {
                    progress: true,
                    deadline: None,
                    settled: false,
                })
            }
            fn finish(self: Box<Self>, code: &'static str) {
                self.core.stop(code);
                self.core.finish_task(None, code, std::iter::empty());
            }
        }

        let pool = Reactors::new(1).unwrap();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let stop = Arc::new(AtomicBool::new(false));
        let gate = Arc::new(reactor::StepGate::default());
        reactor::gate_new_links_for_test(Arc::clone(&gate));
        let (server1, _peer1) = socket_pair();
        let (server2, _peer2) = socket_pair();
        let (core1, mut connection1) = open_on(
            &pool,
            server1,
            wake.clone(),
            Some((Arc::clone(&ready), 42)),
            false,
        )
        .unwrap();
        let (core2, mut connection2) = open_on(
            &pool,
            server2,
            wake.clone(),
            Some((Arc::clone(&ready), 43)),
            false,
        )
        .unwrap();
        // Close gate before registration so both tasks enter `run_ready` together
        // (`self.ready.len() == 2 > 1`), ensuring the per-pass hold is active
        // when task 1 yields on `BURST_TIME`.
        gate.close();
        pool.register(
            &core1.link,
            Box::new(YieldPublisher {
                core: Arc::clone(&core1),
                published: false,
                stop: Arc::clone(&stop),
            }),
        );
        pool.register(
            &core2.link,
            Box::new(YieldPublisher {
                core: Arc::clone(&core2),
                published: true,
                stop: Arc::clone(&stop),
            }),
        );
        reactor::ungate_new_links_for_test(&gate);
        wait_gate_deferred(&gate, 2, "yield publishers deferred");
        assert_eq!(pool.blocked_bound_for_test(0), None);
        {
            let _hold = pool.hold();
            gate.open();
        }

        assert!(
            wake.wait(Duration::from_secs(5)),
            "BURST_TIME yield did not flush coordinator wake while task stayed ready"
        );
        let mut ids = Vec::new();
        ready.drain_into(&mut ids);
        assert!(
            ids.contains(&42),
            "published id 42 missing from ReadyQueue after BURST_TIME yield: {ids:?}"
        );
        stop.store(true, Ordering::SeqCst);
        finish(&mut connection1);
        finish(&mut connection2);
    }

    /// Before-`wait_with` witness: once a multi-task pass publishes under the
    /// per-pass hold and rests, the reactor must flush both `ReadyQueue` and
    /// `Wake` before entering unbounded `epoll_wait` (`wait_with`).
    #[test]
    fn core_wake_flushes_before_wait_with_enters_unbounded_sleep() {
        let pool = Reactors::new(1).unwrap();
        let clock = system();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let gate = Arc::new(reactor::StepGate::default());
        reactor::gate_new_links_for_test(Arc::clone(&gate));
        let (s1, mut peer1) = socket_pair();
        let (s2, mut peer2) = socket_pair();
        let mut conn1 = spawn_plain_ready_on(
            &pool,
            s1,
            Arc::clone(&clock),
            wake.clone(),
            (Arc::clone(&ready), 7),
        );
        let mut conn2 =
            spawn_plain_ready_on(&pool, s2, clock, wake.clone(), (Arc::clone(&ready), 8));
        reactor::ungate_new_links_for_test(&gate);
        wait_task_rests(&conn1, "initial conn1");
        wait_task_rests(&conn2, "initial conn2");
        assert_eq!(pool.blocked_bound_for_test(0), None);

        let mut drained = Vec::new();
        ready.drain_into(&mut drained);
        let _ = conn1.take_activity();
        let _ = conn2.take_activity();
        let _ = wake.take();

        gate.close();
        peer1.write_all(&[0xc0, 0]).unwrap();
        wait_gate_deferred(&gate, 1, "conn1 deferred");
        peer2.write_all(&[0xc0, 0]).unwrap();
        wait_gate_deferred(&gate, 2, "conn2 deferred");
        assert_eq!(pool.blocked_bound_for_test(0), None);
        {
            let _hold = pool.hold();
            gate.open();
        }

        let deadline = Instant::now() + Duration::from_secs(5);
        while conn1.framed_waiting() == 0 || conn2.framed_waiting() == 0 {
            assert!(
                Instant::now() < deadline,
                "PINGREQs were never framed by the reactor"
            );
            thread::sleep(Duration::from_millis(1));
        }
        wait_task_rests(&conn1, "after PINGREQ conn1");
        wait_task_rests(&conn2, "after PINGREQ conn2");
        assert_eq!(pool.blocked_bound_for_test(0), None);
        assert!(
            wake.is_pending(),
            "reactor entered unbounded wait_with without signalling coordinator wake"
        );
        assert!(
            ready.holds(7) && ready.holds(8),
            "reactor entered unbounded wait_with without flushing ReadyQueue"
        );
        assert!(wake.wait(Duration::from_secs(5)));
        let mut ids = Vec::new();
        ready.drain_into(&mut ids);
        ids.sort_unstable();
        assert_eq!(ids, [7, 8]);

        conn1.close();
        conn2.close();
        finish(&mut conn1);
        finish(&mut conn2);
    }

    /// Mid-pass retire / failure / panic witness: when task 1 publishes and
    /// task 2 fails (`Err`) or panics in the same `run_ready` pass, BOTH task
    /// 1's publication and task 2's terminal publication must be flushed into
    /// `ReadyQueue` and signalled via `Wake` BEFORE `retire` completes and
    /// sets `Link::finished`.
    #[test]
    fn core_wake_mid_pass_retire_and_panic_flush_before_finish_completes() {
        // Subtest A: mid-pass EOF error on task 2 behind task 1.
        {
            let pool = Reactors::new(1).unwrap();
            let clock = system();
            let ready = ReadyQueue::new();
            let wake = Wake::new();
            let gate = Arc::new(reactor::StepGate::default());
            reactor::gate_new_links_for_test(Arc::clone(&gate));
            let (s1, mut peer1) = socket_pair();
            let (s2, peer2) = socket_pair();
            let mut conn1 = spawn_plain_ready_on(
                &pool,
                s1,
                Arc::clone(&clock),
                wake.clone(),
                (Arc::clone(&ready), 11),
            );
            let mut conn2 =
                spawn_plain_ready_on(&pool, s2, clock, wake.clone(), (Arc::clone(&ready), 12));
            reactor::ungate_new_links_for_test(&gate);

            wait_task_rests(&conn1, "subtest A conn1 initial");
            wait_task_rests(&conn2, "subtest A conn2 initial");
            assert_eq!(pool.settled_bound_for_test(0), None);

            let mut drained = Vec::new();
            ready.drain_into(&mut drained);
            let _ = conn1.take_activity();
            let _ = conn2.take_activity();
            let _ = wake.take();

            let (reached, at_hold) = std::sync::mpsc::sync_channel(1);
            let (release, held) = std::sync::mpsc::sync_channel(1);
            *conn2.core.finish_hold.lock().unwrap() = Some((reached, held));

            gate.close();
            peer1.write_all(&[0xc0, 0]).unwrap();
            wait_gate_deferred(&gate, 1, "subtest A conn1 deferred first");
            // A reset: an error that ends the transport.
            socket2::SockRef::from(&peer2)
                .set_linger(Some(Duration::ZERO))
                .unwrap();
            drop(peer2);
            wait_gate_deferred(&gate, 2, "subtest A conn2 deferred second");
            assert_eq!(pool.settled_bound_for_test(0), None);

            {
                let _hold = pool.hold();
                gate.open();
            }

            at_hold
                .recv_timeout(Duration::from_secs(5))
                .expect("subtest A: conn2 never reached finish_hold");
            assert!(
                !conn2.is_finished(),
                "sanity: conn2 must still be paused before finished.store(true)"
            );
            assert!(
                wake.is_pending(),
                "mid-pass EOF retire must flush coordinator wake before retire completes"
            );
            let mut ids = Vec::new();
            ready.drain_into(&mut ids);
            ids.sort_unstable();
            assert_eq!(
                ids,
                [11, 12],
                "both earlier task (11) and retiring task (12) must be in ReadyQueue mid-retire"
            );

            release.send(()).unwrap();
            finish(&mut conn2);
            assert_eq!(conn2.terminal_reason(), Some("read_io"));
            conn1.close();
            finish(&mut conn1);
        }

        // Subtest B: mid-pass panic in task 2 behind task 1.
        {
            struct PanickingTask {
                core: Arc<ConnCore>,
                armed: Arc<AtomicBool>,
            }

            impl reactor::Driven for PanickingTask {
                fn descriptor(&self) -> RawFd {
                    self.core.stream.as_raw_fd()
                }
                fn may_hold_core_wakes(&self) -> bool {
                    true
                }
                fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
                    if self.armed.load(Ordering::SeqCst) {
                        panic!("injected mid-pass task panic");
                    }
                    Ok(Turn::default())
                }
                fn finish(self: Box<Self>, code: &'static str) {
                    self.core.stop(code);
                    self.core.finish_task(None, code, std::iter::empty());
                }
                fn finish_hold(&self) -> Option<FinishHold> {
                    self.core.finish_hold.lock().ok()?.take()
                }
            }

            let pool = Reactors::new(1).unwrap();
            let clock = system();
            let ready = ReadyQueue::new();
            let wake = Wake::new();
            let gate = Arc::new(reactor::StepGate::default());
            reactor::gate_new_links_for_test(Arc::clone(&gate));
            let (s1, mut peer1) = socket_pair();
            let (s2, _peer2) = socket_pair();
            let mut conn1 =
                spawn_plain_ready_on(&pool, s1, clock, wake.clone(), (Arc::clone(&ready), 14));
            let armed = Arc::new(AtomicBool::new(false));
            let (core2, mut conn2) = open_on(
                &pool,
                s2,
                wake.clone(),
                Some((Arc::clone(&ready), 13)),
                false,
            )
            .unwrap();
            pool.register(
                &core2.link,
                Box::new(PanickingTask {
                    core: Arc::clone(&core2),
                    armed: Arc::clone(&armed),
                }),
            );
            reactor::ungate_new_links_for_test(&gate);

            wait_task_rests(&conn1, "subtest B conn1 initial");
            wait_task_rests(&conn2, "subtest B conn2 initial");
            assert_eq!(pool.settled_bound_for_test(0), None);

            let mut drained = Vec::new();
            ready.drain_into(&mut drained);
            let _ = conn1.take_activity();
            let _ = conn2.take_activity();
            let _ = wake.take();

            let (reached, at_hold) = std::sync::mpsc::sync_channel(1);
            let (release, held) = std::sync::mpsc::sync_channel(1);
            *conn2.core.finish_hold.lock().unwrap() = Some((reached, held));

            gate.close();
            peer1.write_all(&[0xc0, 0]).unwrap();
            wait_gate_deferred(&gate, 1, "subtest B conn1 deferred first");
            armed.store(true, Ordering::SeqCst);
            conn2.core.link.notify();
            wait_gate_deferred(&gate, 2, "subtest B conn2 deferred second");
            assert_eq!(pool.settled_bound_for_test(0), None);

            {
                let _hold = pool.hold();
                gate.open();
            }

            at_hold
                .recv_timeout(Duration::from_secs(5))
                .expect("subtest B: panicking task never reached finish_hold");
            assert!(!conn2.is_finished());
            assert!(
                wake.is_pending(),
                "mid-pass task panic must flush coordinator wake before retire completes"
            );
            let mut ids = Vec::new();
            ready.drain_into(&mut ids);
            ids.sort_unstable();
            assert_eq!(
                ids,
                [13, 14],
                "both earlier task (14) and panicked task (13) must be in ReadyQueue mid-retire"
            );

            release.send(()).unwrap();
            finish(&mut conn2);
            assert_eq!(conn2.terminal_reason(), Some("task_panicked"));
            conn1.close();
            finish(&mut conn1);
        }
    }

    /// Reactor `Stop` and `Fail` witness: retiring tasks on pool drop
    /// (`Message::Stop`) or fatal poll failure (`Message::Fail`) must always
    /// publish into `ReadyQueue` and wake the coordinator.
    #[test]
    fn core_wake_reactor_stop_and_fail_never_strand_wakes() {
        let clock = system();

        // Stop path (pool drop).
        {
            let pool = Reactors::new(1).unwrap();
            let ready = ReadyQueue::new();
            let wake = Wake::new();
            let (server, _peer) = socket_pair();
            let conn = spawn_plain_ready_on(
                &pool,
                server,
                Arc::clone(&clock),
                wake.clone(),
                (Arc::clone(&ready), 31),
            );
            wait_task_rests(&conn, "stop path initial");
            assert_eq!(pool.blocked_bound_for_test(0), None);
            let mut drained = Vec::new();
            ready.drain_into(&mut drained);
            let _ = conn.take_activity();
            let _ = wake.take();

            drop(pool);
            assert!(wake.is_pending(), "Stop path did not wake coordinator");
            assert!(ready.holds(31), "Stop path did not publish id 31");
            assert_eq!(conn.terminal_reason(), Some("cancelled"));
        }

        // Fail path (fatal poll error).
        {
            let pool = Reactors::new(1).unwrap();
            let ready = ReadyQueue::new();
            let wake = Wake::new();
            let (server, _peer) = socket_pair();
            let mut conn =
                spawn_plain_ready_on(&pool, server, clock, wake.clone(), (Arc::clone(&ready), 32));
            wait_task_rests(&conn, "fail path initial");
            assert_eq!(pool.blocked_bound_for_test(0), None);
            let mut drained = Vec::new();
            ready.drain_into(&mut drained);
            let _ = conn.take_activity();
            let _ = wake.take();

            pool.fail_for_test(0);
            assert!(
                wake.wait(Duration::from_secs(5)),
                "Fail path did not wake coordinator"
            );
            finish(&mut conn);
            assert!(ready.holds(32), "Fail path did not publish id 32");
            assert_eq!(conn.terminal_reason(), Some("reactor_poll"));
        }
    }

    /// Panic-unwind witness: an unwinding panic while `CoreWakeHold` is active
    /// must flush buffered `ReadyQueue` publications and `Wake` signals via
    /// `Drop` and clear the thread-local hold so later calls are never held.
    #[test]
    fn core_wake_panic_unwind_flushes_and_clears_hold() {
        let pool = Reactors::new(1).unwrap();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let (server, _peer) = socket_pair();
        let (core, _conn) = open_on(
            &pool,
            server,
            wake.clone(),
            Some((Arc::clone(&ready), 21)),
            false,
        )
        .unwrap();

        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _hold = hold_core_wakes();
            core.mark_active();
            assert!(
                !ready.holds(21),
                "sanity: id 21 must be buffered while hold is active"
            );
            assert!(
                !wake.is_pending(),
                "sanity: wake must be deferred while hold is active"
            );
            panic!("injected unwind inside core wake hold");
        }));
        assert!(res.is_err());
        assert!(
            !has_held_core_wakes(),
            "thread-local hold must be cleared after unwind"
        );
        assert!(
            wake.is_pending(),
            "CoreWakeHold::drop must wake coordinator on unwind"
        );
        assert!(
            ready.holds(21),
            "CoreWakeHold::drop must flush ReadyQueue on unwind"
        );

        // Verify the hold did not leak on this thread.
        let mut ids = Vec::new();
        ready.drain_into(&mut ids);
        assert_eq!(ids, [21]);
        core.activity.store(false, Ordering::SeqCst);
        let _ = wake.take();
        core.mark_active();
        assert!(
            ready.holds(21) && wake.is_pending(),
            "unheld mark_active after unwind must publish and wake immediately"
        );
    }

    /// On Linux, a short successful plain-TCP `recv` can stop at a TCP urgent
    /// mark while ordinary bytes beyond the mark are already queued under the
    /// same coalesced readiness event. Both single-owner (`InlineHarness`) and
    /// threaded (`Reactors::new(1)`) modes must consume the ordinary suffix
    /// without another arrival, FIN, or timer.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn plain_short_rests_consumes_ordinary_suffix_after_tcp_urgent_mark() {
        // Subtest A: single-owner InlineHarness, coalesced OOB after initial rest.
        {
            let (connection, mut peer) = manual_pair();
            let mut task = manual_task(&connection);
            task.short_rests = true;
            let mut owner = reactor::InlineHarness::new(Box::new(task));
            // Drive to initial rest so `read_owed` is cleared.
            let _ = owner.pass();
            let _ = owner.pass();

            peer.write_all(&[0xc0, 0]).unwrap();
            socket2::SockRef::from(&peer)
                .send_out_of_band(&[0xff])
                .unwrap();
            peer.write_all(&[0xc0, 0]).unwrap();
            thread::sleep(Duration::from_millis(20));

            for _ in 0..6 {
                let _ = owner.pass();
            }
            let mut incoming = VecDeque::new();
            connection.drain_incoming(&mut incoming, 8);
            assert_eq!(
                incoming.len(),
                2,
                "InlineHarness stranded ordinary suffix after TCP urgent mark: {incoming:?}"
            );
        }

        // Subtest B: single-owner InlineHarness, prefix + OOB + suffix pre-queued before registration.
        {
            let (connection, mut peer) = manual_pair();
            peer.write_all(&[0xc0, 0]).unwrap();
            socket2::SockRef::from(&peer)
                .send_out_of_band(&[0xff])
                .unwrap();
            peer.write_all(&[0xc0, 0]).unwrap();
            thread::sleep(Duration::from_millis(20));

            let mut task = manual_task(&connection);
            task.short_rests = true;
            let mut owner = reactor::InlineHarness::new(Box::new(task));
            for _ in 0..6 {
                let _ = owner.pass();
            }
            let mut incoming = VecDeque::new();
            connection.drain_incoming(&mut incoming, 8);
            assert_eq!(
                incoming.len(),
                2,
                "InlineHarness stranded pre-queued ordinary suffix after TCP urgent mark: {incoming:?}"
            );
        }

        // Subtest C: threaded Reactors::new(1), coalesced OOB while reactor is paused in another task.
        {
            struct BarrierTask {
                stream: TcpStream,
                hold: Option<FinishHold>,
            }
            impl reactor::Driven for BarrierTask {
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

            let pool = Reactors::new(1).unwrap();
            let clock = system();
            let ready = ReadyQueue::new();
            let wake = Wake::new();
            let (server, mut peer) = socket_pair();
            let mut conn =
                spawn_plain_ready_on(&pool, server, clock, wake.clone(), (Arc::clone(&ready), 91));
            wait_task_rests(&conn, "oob threaded initial rest");
            assert_eq!(pool.blocked_bound_for_test(0), None);

            // Pause the reactor thread inside BarrierTask so prefix + OOB + suffix
            // coalesce in the kernel socket buffer before one epoll_wait event.
            let (b_srv, _b_peer) = socket_pair();
            b_srv.set_nonblocking(true).unwrap();
            let (reached, at_barrier) = std::sync::mpsc::sync_channel(1);
            let (release, held) = std::sync::mpsc::sync_channel(1);
            let b_link = pool.link(Wake::new());
            pool.register(
                &b_link,
                Box::new(BarrierTask {
                    stream: b_srv,
                    hold: Some((reached, held)),
                }),
            );
            at_barrier
                .recv_timeout(Duration::from_secs(5))
                .expect("barrier task never paused reactor");

            peer.write_all(&[0xc0, 0]).unwrap();
            socket2::SockRef::from(&peer)
                .send_out_of_band(&[0xff])
                .unwrap();
            peer.write_all(&[0xc0, 0]).unwrap();
            thread::sleep(Duration::from_millis(20));

            release.send(()).unwrap();

            let mut incoming = VecDeque::new();
            let deadline = Instant::now() + Duration::from_secs(2);
            while incoming.len() < 2 && Instant::now() < deadline {
                conn.drain_incoming(&mut incoming, 8);
                if incoming.len() < 2 {
                    thread::sleep(Duration::from_millis(5));
                }
            }
            assert_eq!(
                incoming.len(),
                2,
                "threaded reactor stranded ordinary suffix after TCP urgent mark: {incoming:?}"
            );
            conn.close();
            finish(&mut conn);
        }
    }

    /// A batch of settled-after-one-turn tasks on a threaded reactor must
    /// still check `BURST_TIME` periodically between tasks, yield leaving the
    /// next slot first, flush held coordinator wakes on yield, and allow an
    /// independently due timer to fire before the whole batch drains.
    #[test]
    fn threaded_settled_batch_yields_at_burst_time_for_due_timer_and_core_wake() {
        const BATCH_SIZE: usize = 16;

        struct SettledSlowTask {
            core: Arc<ConnCore>,
            publish: bool,
            ran: bool,
            completed: Arc<AtomicUsize>,
        }
        impl reactor::Driven for SettledSlowTask {
            fn descriptor(&self) -> RawFd {
                self.core.stream.as_raw_fd()
            }
            fn may_hold_core_wakes(&self) -> bool {
                true
            }
            fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
                if self.core.is_cancelled() {
                    return Err("cancelled");
                }
                if !self.ran {
                    self.ran = true;
                    if self.publish {
                        self.core.mark_active();
                    }
                    thread::sleep(Duration::from_millis(2));
                    self.completed.fetch_add(1, Ordering::SeqCst);
                    return Ok(Turn {
                        progress: true,
                        deadline: None,
                        settled: true,
                    });
                }
                Ok(Turn::default())
            }
            fn finish(self: Box<Self>, code: &'static str) {
                self.core.stop(code);
                self.core.finish_task(None, code, std::iter::empty());
            }
        }

        struct TimerTask {
            stream: TcpStream,
            fire_at: Option<Instant>,
            fired: Option<std::sync::mpsc::SyncSender<(usize, bool, bool)>>,
            completed: Arc<AtomicUsize>,
            ready: Arc<ReadyQueue>,
            wake: Wake,
        }
        impl reactor::Driven for TimerTask {
            fn descriptor(&self) -> RawFd {
                self.stream.as_raw_fd()
            }
            fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
                match self.fire_at {
                    None => {
                        // Armed inside the same gated pass immediately before
                        // SettledSlowTask 0 runs, eliminating any pre-batch
                        // scheduling race.
                        let due = Instant::now() + Duration::from_millis(3);
                        self.fire_at = Some(due);
                        Ok(Turn {
                            progress: false,
                            deadline: Some(due),
                            settled: false,
                        })
                    }
                    Some(fire_at) if Instant::now() >= fire_at => {
                        if let Some(tx) = self.fired.take() {
                            let _ = tx.send((
                                self.completed.load(Ordering::SeqCst),
                                self.wake.is_pending(),
                                self.ready.holds(101),
                            ));
                        }
                        Err("timer_done")
                    }
                    Some(fire_at) => Ok(Turn {
                        progress: false,
                        deadline: Some(fire_at),
                        settled: false,
                    }),
                }
            }
            fn finish(self: Box<Self>, _code: &'static str) {}
        }

        let pool = Reactors::new(1).unwrap();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let completed = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(reactor::StepGate::default());
        gate.close();

        // Register the timer task FIRST and all 16 settled tasks behind the
        // same closed StepGate so the timer arms its 3 ms deadline at exact
        // batch entry (before SettledSlowTask 0 sleeps).
        reactor::gate_new_links_for_test(Arc::clone(&gate));
        let (t_srv, _t_peer) = socket_pair();
        t_srv.set_nonblocking(true).unwrap();
        let (fired_tx, fired_rx) = std::sync::mpsc::sync_channel(1);
        let t_link = pool.link(Wake::new());
        pool.register(
            &t_link,
            Box::new(TimerTask {
                stream: t_srv,
                fire_at: None,
                fired: Some(fired_tx),
                completed: Arc::clone(&completed),
                ready: Arc::clone(&ready),
                wake: wake.clone(),
            }),
        );
        let mut conns = Vec::with_capacity(BATCH_SIZE);
        let mut peers = Vec::with_capacity(BATCH_SIZE);
        for i in 0..BATCH_SIZE {
            let (server, peer) = socket_pair();
            let (core, conn) = open_on(
                &pool,
                server,
                wake.clone(),
                Some((Arc::clone(&ready), 101 + i as u64)),
                false,
            )
            .unwrap();
            pool.register(
                &core.link,
                Box::new(SettledSlowTask {
                    core: Arc::clone(&core),
                    publish: i == 0,
                    ran: false,
                    completed: Arc::clone(&completed),
                }),
            );
            conns.push(conn);
            peers.push(peer);
        }
        reactor::ungate_new_links_for_test(&gate);
        wait_gate_deferred(
            &gate,
            BATCH_SIZE + 1,
            "timer + settled batch tasks deferred",
        );
        assert_eq!(pool.blocked_bound_for_test(0), None);

        // Open gate under `pool.hold()` so TimerTask arms and all 16 settled
        // tasks immediately follow in one pass.
        {
            let _hold = pool.hold();
            gate.open();
        }

        let (settled_at_timer, wake_visible, ready_visible) = fired_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("independent timer task never fired");

        assert!(
            settled_at_timer > 0 && settled_at_timer < BATCH_SIZE,
            "threaded settled batch ran {settled_at_timer}/{BATCH_SIZE} tasks before yielding for due timer"
        );
        assert!(
            wake_visible && ready_visible,
            "held coordinator wake/ready ID must flush on threaded BURST_TIME yield (wake={wake_visible}, ready={ready_visible}, settled={settled_at_timer})"
        );

        let deadline = Instant::now() + Duration::from_secs(5);
        while completed.load(Ordering::SeqCst) < BATCH_SIZE {
            assert!(Instant::now() < deadline, "settled batch did not finish");
            thread::sleep(Duration::from_millis(1));
        }
        for mut conn in conns {
            conn.close();
            finish(&mut conn);
        }
    }

    /// When a plain-TCP task publishes under the per-pass wake hold and the
    /// next task in the same pass is a slow or non-held task, task 1's ID and
    /// coordinator wake must already be visible while task 2 is paused inside
    /// its `turn()`.
    #[test]
    fn core_wake_flushes_before_slow_turn_runs() {
        struct GatedSlowTask {
            core: Arc<ConnCore>,
            armed: Arc<AtomicBool>,
            hold: Option<FinishHold>,
        }
        impl reactor::Driven for GatedSlowTask {
            fn descriptor(&self) -> RawFd {
                self.core.stream.as_raw_fd()
            }
            fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
                if self.core.is_cancelled() {
                    return Err("cancelled");
                }
                if self.armed.load(Ordering::SeqCst)
                    && let Some((reached, release)) = self.hold.take()
                {
                    let _ = reached.send(());
                    let _ = release.recv();
                }
                Ok(Turn::default())
            }
            fn finish(self: Box<Self>, code: &'static str) {
                self.core.stop(code);
                self.core.finish_task(None, code, std::iter::empty());
            }
        }

        let pool = Reactors::new(1).unwrap();
        let clock = system();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let gate = Arc::new(reactor::StepGate::default());
        reactor::gate_new_links_for_test(Arc::clone(&gate));

        let (s1, mut peer1) = socket_pair();
        let (s2, _peer2) = socket_pair();
        let mut conn1 =
            spawn_plain_ready_on(&pool, s1, clock, wake.clone(), (Arc::clone(&ready), 21));
        let (core2, mut conn2) = open_on(
            &pool,
            s2,
            wake.clone(),
            Some((Arc::clone(&ready), 22)),
            false,
        )
        .unwrap();
        let armed = Arc::new(AtomicBool::new(false));
        let (reached, at_turn) = std::sync::mpsc::sync_channel(1);
        let (release, held) = std::sync::mpsc::sync_channel(1);
        pool.register(
            &core2.link,
            Box::new(GatedSlowTask {
                core: Arc::clone(&core2),
                armed: Arc::clone(&armed),
                hold: Some((reached, held)),
            }),
        );
        reactor::ungate_new_links_for_test(&gate);

        wait_task_rests(&conn1, "slow-turn conn1 initial");
        wait_task_rests(&conn2, "slow-turn conn2 initial");
        assert_eq!(pool.settled_bound_for_test(0), None);
        let mut drained = Vec::new();
        ready.drain_into(&mut drained);
        let _ = conn1.take_activity();
        let _ = wake.take();

        gate.close();
        peer1.write_all(&[0xc0, 0]).unwrap();
        wait_gate_deferred(&gate, 1, "slow-turn conn1 deferred first");
        armed.store(true, Ordering::SeqCst);
        core2.link.notify();
        wait_gate_deferred(&gate, 2, "slow-turn conn2 deferred second");
        assert_eq!(pool.settled_bound_for_test(0), None);

        {
            let _hold = pool.hold();
            gate.open();
        }

        at_turn
            .recv_timeout(Duration::from_secs(5))
            .expect("task 2 never paused inside turn()");
        assert!(
            ready.holds(21),
            "task 1's ID must be visible in ReadyQueue before slow task 2's turn runs"
        );
        assert!(
            wake.is_pending(),
            "task 1's coordinator wake must be visible before slow task 2's turn runs"
        );

        release.send(()).unwrap();
        conn1.close();
        conn2.close();
        finish(&mut conn1);
        finish(&mut conn2);
    }

    /// Repeated `Interrupted` plain-TCP socket reads must yield after one read
    /// per turn (bounded by `TURNS`/`BURST_TIME`), rather than spinning
    /// unboundedly inside a single `read_some` / `turn()`, and must flush
    /// earlier held coordinator wakes before continuing retries.
    #[test]
    fn interrupted_plain_reads_yield_across_turns_and_flush_core_wake() {
        // Subtest A: direct single-turn check.
        {
            let (connection, mut peer) = manual_pair();
            let mut task = manual_task(&connection);
            let mut scratch = ReactorScratch::new();
            turn_until_rest(&mut task, &mut scratch);

            peer.write_all(&[0xc0, 0]).unwrap();
            thread::sleep(Duration::from_millis(20));
            connection.script_reads(&[ScriptedRead::Interrupted, ScriptedRead::Interrupted]);
            task.readable(false);

            let reads_before = connection.socket_reads();
            let t1 = task.turn(&mut scratch).unwrap();
            assert_eq!(
                connection.socket_reads() - reads_before,
                1,
                "one turn must attempt at most one interrupted recv rather than looping"
            );
            assert!(
                t1.progress && !t1.settled,
                "interrupted read must report progress and stay unsettled for next turn: {t1:?}"
            );
            let t2 = task.turn(&mut scratch).unwrap();
            assert_eq!(connection.socket_reads() - reads_before, 2);
            assert!(t2.progress && !t2.settled);

            let _ = task.turn(&mut scratch).unwrap();
            let mut incoming = VecDeque::new();
            connection.drain_incoming(&mut incoming, 8);
            assert_eq!(
                incoming.len(),
                1,
                "PINGREQ behind repeated Interrupted reads was not decoded: {incoming:?}"
            );
        }

        // Subtest B: reactor-level check with task 1 publishing before task 2 retries.
        {
            let pool = Reactors::new(1).unwrap();
            let clock = system();
            let ready = ReadyQueue::new();
            let wake = Wake::new();
            let gate = Arc::new(reactor::StepGate::default());
            reactor::gate_new_links_for_test(Arc::clone(&gate));
            let (s1, mut peer1) = socket_pair();
            let (s2, mut peer2) = socket_pair();
            let mut conn1 = spawn_plain_ready_on(
                &pool,
                s1,
                Arc::clone(&clock),
                wake.clone(),
                (Arc::clone(&ready), 41),
            );
            let mut conn2 =
                spawn_plain_ready_on(&pool, s2, clock, wake.clone(), (Arc::clone(&ready), 42));
            reactor::ungate_new_links_for_test(&gate);
            wait_task_rests(&conn1, "interrupted conn1 initial");
            wait_task_rests(&conn2, "interrupted conn2 initial");
            assert_eq!(pool.settled_bound_for_test(0), None);
            let mut drained = Vec::new();
            ready.drain_into(&mut drained);
            let _ = conn1.take_activity();
            let _ = conn2.take_activity();
            let _ = wake.take();

            let (reached, at_hold) = std::sync::mpsc::sync_channel(1);
            let (release, held) = std::sync::mpsc::sync_channel(1);
            conn2.script_reads(&[ScriptedRead::Interrupted]);
            *conn2.core.read_hold.lock().unwrap() = Some((reached, held));

            gate.close();
            peer1.write_all(&[0xc0, 0]).unwrap();
            wait_gate_deferred(&gate, 1, "interrupted conn1 deferred");
            peer2.write_all(&[0xc0, 0]).unwrap();
            wait_gate_deferred(&gate, 2, "interrupted conn2 deferred");
            assert_eq!(pool.settled_bound_for_test(0), None);

            {
                let _hold = pool.hold();
                gate.open();
            }

            at_hold
                .recv_timeout(Duration::from_secs(5))
                .expect("conn2 never reached second read after Interrupted");
            assert!(
                ready.holds(41) && wake.is_pending(),
                "task 1's ID and wake must flush before task 2 retries after Interrupted"
            );
            release.send(()).unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut in2 = VecDeque::new();
            while in2.is_empty() && Instant::now() < deadline {
                conn2.drain_incoming(&mut in2, 8);
                thread::sleep(Duration::from_millis(1));
            }
            assert_eq!(in2.len(), 1);
            conn1.close();
            conn2.close();
            finish(&mut conn1);
            finish(&mut conn2);
        }
    }

    /// A one-shot `TimedOut` socket read followed by peer EOF under a single
    /// readiness event must retry and observe `"eof"` rather than leaving the
    /// task unqueued with EOF unseen.
    #[test]
    fn timed_out_read_followed_by_eof_retires_under_one_readiness_event() {
        // Subtest A: threaded Reactors::new(1).
        {
            let pool = Reactors::new(1).unwrap();
            let clock = system();
            let ready = ReadyQueue::new();
            let wake = Wake::new();
            let (server, peer) = socket_pair();
            let conn = spawn_plain_ready_on(&pool, server, clock, wake, (ready, 61));
            wait_task_rests(&conn, "timedout threaded initial");
            assert_eq!(pool.blocked_bound_for_test(0), None);

            conn.script_reads(&[ScriptedRead::TimedOut]);
            peer.shutdown(Shutdown::Write).unwrap();

            let deadline = Instant::now() + Duration::from_secs(2);
            while conn.queued_incoming() == 0 && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(5));
            }
            let mut incoming = VecDeque::new();
            conn.drain_incoming(&mut incoming, 8);
            assert!(
                matches!(incoming.front(), Some(Incoming::InputEnded { code: "eof" })),
                "threaded connection hung after one-shot TimedOut + EOF under one readiness event: {incoming:?}"
            );
            conn.close();
        }

        // Subtest B: single-owner InlineHarness.
        {
            let (connection, peer) = manual_pair();
            let mut task = manual_task(&connection);
            task.short_rests = true;
            let mut owner = reactor::InlineHarness::new(Box::new(task));
            let _ = owner.pass();
            let _ = owner.pass();

            connection.script_reads(&[ScriptedRead::TimedOut]);
            peer.shutdown(Shutdown::Write).unwrap();
            thread::sleep(Duration::from_millis(20));

            for _ in 0..4 {
                let _ = owner.pass();
                if connection.queued_incoming() != 0 {
                    break;
                }
            }
            let mut incoming = VecDeque::new();
            connection.drain_incoming(&mut incoming, 8);
            assert!(
                matches!(incoming.front(), Some(Incoming::InputEnded { code: "eof" })),
                "InlineHarness hung after one-shot TimedOut + EOF under one readiness event: {incoming:?}"
            );
            assert!(!owner.finished());
        }
    }

    /// Test-visible `Link::rests()` must not declare a task settled while
    /// `CoreWakeHold` still buffers its `ReadyQueue` ID and coordinator `Wake`
    /// thread-locally.
    #[test]
    fn core_wake_test_visible_rest_follows_batch_flush() {
        let pool = Reactors::new(1).unwrap();
        let clock = system();
        let ready = ReadyQueue::new();
        let wake = Wake::new();
        let gate = Arc::new(reactor::StepGate::default());
        reactor::gate_new_links_for_test(Arc::clone(&gate));
        let (s1, mut peer1) = socket_pair();
        let (s2, mut peer2) = socket_pair();
        let mut conn1 = spawn_plain_ready_on(
            &pool,
            s1,
            Arc::clone(&clock),
            wake.clone(),
            (Arc::clone(&ready), 51),
        );
        let mut conn2 =
            spawn_plain_ready_on(&pool, s2, clock, wake.clone(), (Arc::clone(&ready), 52));
        reactor::ungate_new_links_for_test(&gate);

        wait_task_rests(&conn1, "rest-order conn1 initial");
        wait_task_rests(&conn2, "rest-order conn2 initial");
        assert_eq!(pool.blocked_bound_for_test(0), None);
        let mut drained = Vec::new();
        ready.drain_into(&mut drained);
        let _ = conn1.take_activity();
        let _ = conn2.take_activity();
        let _ = wake.take();

        gate.close();
        peer1.write_all(&[0xc0, 0]).unwrap();
        wait_gate_deferred(&gate, 1, "rest-order conn1 deferred");
        peer2.write_all(&[0xc0, 0]).unwrap();
        wait_gate_deferred(&gate, 2, "rest-order conn2 deferred");
        assert_eq!(pool.blocked_bound_for_test(0), None);

        let (reached, at_pre_flush) = std::sync::mpsc::sync_channel(1);
        let (release, held) = std::sync::mpsc::sync_channel(1);
        pool.set_pre_core_flush_hold_for_test(0, reached, held);

        {
            let _hold = pool.hold();
            gate.open();
        }

        at_pre_flush
            .recv_timeout(Duration::from_secs(5))
            .expect("reactor never reached pre-core-flush pause");
        assert!(
            !ready.holds(51) && !ready.holds(52) && !wake.is_pending(),
            "sanity: IDs and wake must still be held immediately before CoreWakeHold drop"
        );
        assert!(
            !conn1.core.link.rests() && !conn2.core.link.rests(),
            "Link::rests() must not report true before CoreWakeHold flushes ReadyQueue and Wake"
        );

        release.send(()).unwrap();
        wait_task_rests(&conn1, "rest-order conn1 settled");
        wait_task_rests(&conn2, "rest-order conn2 settled");
        assert!(
            ready.holds(51) && ready.holds(52) && wake.is_pending(),
            "once Link::rests() is true, ReadyQueue IDs and coordinator wake must already be visible"
        );

        conn1.close();
        conn2.close();
        finish(&mut conn1);
        finish(&mut conn2);
    }

    /// Public stream adoption witness: if a prior owner consumed `MSG_OOB`
    /// while leaving ordinary bytes buffered before the urgent mark, Linux
    /// clears `EPOLLPRI` while a normal `recv` still stops short at the mark.
    /// Adopting the stream through the public `spawn` entry must still drain
    /// the ordinary suffix without another arrival, FIN, or timer.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn public_adopted_stream_consumes_suffix_after_prior_oob_read() {
        let (server, mut peer) = socket_pair();
        peer.write_all(&[0xc0, 0]).unwrap();
        socket2::SockRef::from(&peer)
            .send_out_of_band(&[0xff])
            .unwrap();
        peer.write_all(&[0xc0, 0]).unwrap();
        thread::sleep(Duration::from_millis(20));

        // Prior owner consumes MSG_OOB, clearing EPOLLPRI while leaving the
        // ordinary stream positioned before the urgent mark.
        let mut oob = [std::mem::MaybeUninit::uninit(); 1];
        let oob_len = socket2::SockRef::from(&server)
            .recv_out_of_band(&mut oob)
            .unwrap();
        assert_eq!(oob_len, 1);

        // Gate the new link so registration's initial EPOLLIN is collected by
        // the reactor before the task's first read runs.
        let gate = Arc::new(reactor::StepGate::default());
        gate.close();
        reactor::gate_new_links_for_test(Arc::clone(&gate));
        let mut conn = spawn(server).unwrap();
        reactor::ungate_new_links_for_test(&gate);
        wait_gate_deferred(&gate, 1, "adopted stream deferred");
        thread::sleep(Duration::from_millis(20));

        gate.open();

        let mut incoming = VecDeque::new();
        let deadline = Instant::now() + Duration::from_secs(2);
        while incoming.len() < 2 && Instant::now() < deadline {
            conn.drain_incoming(&mut incoming, 8);
            if incoming.len() < 2 {
                thread::sleep(Duration::from_millis(5));
            }
        }
        assert_eq!(
            incoming.len(),
            2,
            "public adopted stream stranded ordinary suffix after prior MSG_OOB read: {incoming:?}"
        );
        conn.close();
        finish(&mut conn);
    }

    /// Custom-clock plain-TCP witness: a plain-TCP task with a caller-supplied
    /// `SessionClock` must not run under a held coordinator wake from an
    /// earlier peer; if its `SessionClock::read` waits for that earlier peer's
    /// wake, it must see it immediately instead of deadlocking.
    #[test]
    fn custom_clock_plain_task_does_not_deadlock_waiting_for_held_wake() {
        struct WakeWaitingClock {
            inner: SystemClock,
            armed: Arc<AtomicBool>,
            ready: Arc<ReadyQueue>,
            wake: Wake,
            saw_earlier_wake: Arc<AtomicBool>,
        }
        impl SessionClock for WakeWaitingClock {
            fn read(
                &self,
            ) -> Result<mqttiumd_store_api::SessionClockReading, crate::session_time::TimeError>
            {
                if self.armed.swap(false, Ordering::SeqCst) {
                    let woken = self.wake.wait(Duration::from_secs(2));
                    if woken && self.ready.holds(71) {
                        self.saw_earlier_wake.store(true, Ordering::SeqCst);
                    }
                }
                self.inner.read()
            }
        }

        for via_public_entry in [false, true] {
            let pool = Reactors::new(1).unwrap();
            let sys_clock = system();
            let ready = ReadyQueue::new();
            let wake = Wake::new();
            let armed = Arc::new(AtomicBool::new(false));
            let saw_earlier_wake = Arc::new(AtomicBool::new(false));
            let custom_clock = ticks_of(Arc::new(WakeWaitingClock {
                inner: SystemClock::new().unwrap(),
                armed: Arc::clone(&armed),
                ready: Arc::clone(&ready),
                wake: wake.clone(),
                saw_earlier_wake: Arc::clone(&saw_earlier_wake),
            }));

            let gate = Arc::new(reactor::StepGate::default());
            reactor::gate_new_links_for_test(Arc::clone(&gate));
            let (s1, mut peer1) = socket_pair();
            let (s2, mut peer2) = socket_pair();
            let mut conn1 = spawn_with_ready_on(
                &pool,
                s1,
                sys_clock,
                wake.clone(),
                (Arc::clone(&ready), 71),
                true,
            )
            .unwrap();
            let mut conn2 = if via_public_entry {
                spawn_with_wake_on(&pool, s2, custom_clock, wake.clone()).unwrap()
            } else {
                spawn_with_ready_on(
                    &pool,
                    s2,
                    custom_clock,
                    wake.clone(),
                    (Arc::clone(&ready), 72),
                    false,
                )
                .unwrap()
            };
            reactor::ungate_new_links_for_test(&gate);

            wait_task_rests(&conn1, "custom-clock conn1 initial");
            wait_task_rests(&conn2, "custom-clock conn2 initial");
            assert_eq!(pool.settled_bound_for_test(0), None);
            let mut drained = Vec::new();
            ready.drain_into(&mut drained);
            let _ = conn1.take_activity();
            let _ = conn2.take_activity();
            let _ = wake.take();

            gate.close();
            peer1.write_all(&[0xc0, 0]).unwrap();
            wait_gate_deferred(&gate, 1, "custom-clock conn1 deferred first");
            armed.store(true, Ordering::SeqCst);
            peer2.write_all(&[0xc0, 0]).unwrap();
            wait_gate_deferred(&gate, 2, "custom-clock conn2 deferred second");
            assert_eq!(pool.settled_bound_for_test(0), None);

            {
                let _hold = pool.hold();
                gate.open();
            }

            wait_task_rests(&conn2, "custom-clock conn2 after pass");
            assert!(
                saw_earlier_wake.load(Ordering::SeqCst),
                "custom-clock plain task (via_public_entry={via_public_entry}) ran while earlier peer's coordinator wake was still held"
            );

            conn1.close();
            conn2.close();
            finish(&mut conn1);
            finish(&mut conn2);
        }
    }

    /// Simultaneous readability + expiry behind a backlog witness: when peer
    /// T1 is already queued at the tail of `ready` by socket readability and
    /// its deadline expires alongside a later deadline T2 while a settled
    /// backlog is yielding across `BURST_TIME`, T1 must be promoted once ahead
    /// of the backlog and run before T2 (preserving earliest-first deadline order).
    #[test]
    fn simultaneous_readable_and_due_timer_behind_backlog_is_promoted_in_deadline_order() {
        const BACKLOG: usize = 12;

        struct BacklogTask {
            core: Arc<ConnCore>,
            ran: bool,
            completed: Arc<AtomicUsize>,
        }
        impl reactor::Driven for BacklogTask {
            fn descriptor(&self) -> RawFd {
                self.core.stream.as_raw_fd()
            }
            fn may_hold_core_wakes(&self) -> bool {
                true
            }
            fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
                if self.core.is_cancelled() {
                    return Err("cancelled");
                }
                if !self.ran {
                    self.ran = true;
                    thread::sleep(Duration::from_millis(2));
                    self.completed.fetch_add(1, Ordering::SeqCst);
                    return Ok(Turn {
                        progress: true,
                        deadline: None,
                        settled: true,
                    });
                }
                Ok(Turn::default())
            }
            fn finish(self: Box<Self>, code: &'static str) {
                self.core.stop(code);
                self.core.finish_task(None, code, std::iter::empty());
            }
        }

        struct DualTimerTask {
            id: u8,
            stream: TcpStream,
            delay: Duration,
            fire_at: Option<Instant>,
            completed: Arc<AtomicUsize>,
            events: Arc<Mutex<Vec<(u8, usize)>>>,
        }
        impl reactor::Driven for DualTimerTask {
            fn descriptor(&self) -> RawFd {
                self.stream.as_raw_fd()
            }
            fn turn(&mut self, _scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
                let mut sink = [0u8; 16];
                let _ = (&self.stream).read(&mut sink);
                match self.fire_at {
                    None => {
                        let due = Instant::now() + self.delay;
                        self.fire_at = Some(due);
                        Ok(Turn {
                            progress: false,
                            deadline: Some(due),
                            settled: false,
                        })
                    }
                    Some(due) if Instant::now() >= due => {
                        self.events
                            .lock()
                            .unwrap()
                            .push((self.id, self.completed.load(Ordering::SeqCst)));
                        Err("timer_done")
                    }
                    Some(due) => Ok(Turn {
                        progress: false,
                        deadline: Some(due),
                        settled: false,
                    }),
                }
            }
            fn finish(self: Box<Self>, _code: &'static str) {}
        }

        let pool = Reactors::new(1).unwrap();
        let completed = Arc::new(AtomicUsize::new(0));
        let events = Arc::new(Mutex::new(Vec::new()));
        let gate = Arc::new(reactor::StepGate::default());
        gate.close();

        reactor::gate_new_links_for_test(Arc::clone(&gate));
        let (t1_srv, mut t1_peer) = socket_pair();
        t1_srv.set_nonblocking(true).unwrap();
        let t1_link = pool.link(Wake::new());
        pool.register(
            &t1_link,
            Box::new(DualTimerTask {
                id: 1,
                stream: t1_srv,
                delay: Duration::from_millis(2),
                fire_at: None,
                completed: Arc::clone(&completed),
                events: Arc::clone(&events),
            }),
        );
        let (t2_srv, _t2_peer) = socket_pair();
        t2_srv.set_nonblocking(true).unwrap();
        let t2_link = pool.link(Wake::new());
        pool.register(
            &t2_link,
            Box::new(DualTimerTask {
                id: 2,
                stream: t2_srv,
                delay: Duration::from_millis(4),
                fire_at: None,
                completed: Arc::clone(&completed),
                events: Arc::clone(&events),
            }),
        );

        let mut conns = Vec::with_capacity(BACKLOG);
        let mut peers = Vec::with_capacity(BACKLOG);
        for _ in 0..BACKLOG {
            let (server, peer) = socket_pair();
            let (core, conn) = open_on(&pool, server, Wake::new(), None, false).unwrap();
            pool.register(
                &core.link,
                Box::new(BacklogTask {
                    core: Arc::clone(&core),
                    ran: false,
                    completed: Arc::clone(&completed),
                }),
            );
            conns.push(conn);
            peers.push(peer);
        }
        reactor::ungate_new_links_for_test(&gate);
        wait_gate_deferred(&gate, BACKLOG + 2, "T1, T2, and backlog deferred");
        assert_eq!(pool.blocked_bound_for_test(0), None);

        {
            let _hold = pool.hold();
            gate.open();
        }
        thread::sleep(Duration::from_millis(1));
        t1_peer.write_all(b"x").unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while events.lock().unwrap().len() < 2 || completed.load(Ordering::SeqCst) < BACKLOG {
            assert!(
                Instant::now() < deadline,
                "timers or backlog did not finish"
            );
            thread::sleep(Duration::from_millis(1));
        }

        let recorded = events.lock().unwrap().clone();
        let order: Vec<u8> = recorded.iter().map(|(id, _)| *id).collect();
        assert_eq!(
            order,
            [1, 2],
            "earliest-first deadline order must be preserved even when T1 is simultaneously readable: {recorded:?}"
        );
        let t1_at = recorded[0].1;
        assert!(
            t1_at < BACKLOG,
            "simultaneously readable + due T1 was not promoted ahead of backlog: {recorded:?}"
        );

        for mut conn in conns {
            conn.close();
            finish(&mut conn);
        }
    }

    /// A run on real threads recorded for the trace check of
    /// MTransportCredit (`models/transport-credit/README.md`, "Trace
    /// check"): the test thread is the core, the connection's task runs on
    /// its reactor thread, which records for itself and hands its buffer
    /// over at `retire`. The core submits two frames held back so that the
    /// task takes them as one write; the socket, its buffers at their
    /// minimum and its peer reading nothing, takes that write in part:
    /// every byte of the first frame and part of the second. The write's
    /// budget ends the task: the first frame is Complete, the second Failed.
    #[cfg(feature = "model-trace")]
    mod credit_trace {
        use super::*;
        use crate::model_trace::{
            Actor, Cause, Record, begin_thread, emit_in, finish_thread, handed,
        };

        /// A socket whose send buffer and whose peer's receive buffer are
        /// at their minimum: a write of a few kilobytes is taken in part.
        fn small_pair() -> (TcpStream, TcpStream) {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let peer =
                socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
            peer.set_recv_buffer_size(1).unwrap();
            peer.connect(&listener.local_addr().unwrap().into())
                .unwrap();
            let (server, _) = listener.accept().unwrap();
            socket2::SockRef::from(&server)
                .set_send_buffer_size(1)
                .unwrap();
            (server, peer.into())
        }

        fn frame(sequence: u64, len: usize) -> Write {
            Write {
                correlation: correlation(sequence),
                bytes: FrameBytes::from(vec![0x30; len]),
                payload: None,
                expiry: None,
                report: WriteReport::Complete,
                live: None,
            }
        }

        fn header(planted: &str) -> String {
            serde_json::json!({
                "schema": crate::model_trace::SCHEMA,
                "family": "transport-credit",
                "scope": {
                    "frames": ["1:1:1@1:1", "1:1:2@1:1"],
                    "sizes": [2, 16_000],
                    "out_slots": OUTPUT_SLOTS,
                    "written_cap": WRITTEN_SLOTS,
                    "burst": BURST,
                    "coalesce": MAX_COALESCE_FRAMES,
                    "writable": "any",
                    "preserve": true,
                    "transport": "tcp",
                    "run": "credit-partial-write-timeout",
                    "planted": planted,
                    "from": "a fresh plain connection, its output held, before the core's first frame",
                    "to": "the core read the task's end and every receipt",
                    "order": "real threads: per-thread order and synchronisation edges",
                },
            })
            .to_string()
        }

        fn recorded(run: u64, planted: bool, name: &str) -> (Vec<Written>, Vec<String>) {
            recorded_with(run, planted, name, 16_000, true, Duration::from_secs(60))
                .unwrap_or_else(|failure| panic!("{failure}"))
        }

        /// The run, its second frame of `second` bytes, on a socket at its
        /// minimum buffers (`small`) or an ordinary one, within `budget`.
        fn recorded_with(
            run: u64,
            planted: bool,
            name: &str,
            second: usize,
            small: bool,
            budget: Duration,
        ) -> Result<(Vec<Written>, Vec<String>), String> {
            let deadline = Instant::now() + budget;
            let (server, mut peer) = if small { small_pair() } else { socket_pair() };
            let wake = Wake::new();
            let connection = spawn_plain_on_pool(
                Reactors::shared().unwrap(),
                server,
                system(),
                wake.clone(),
                None,
                false,
                false,
                TransportLimits {
                    write: TEST_WRITE_TIMEOUT,
                    ..TransportLimits::DEFAULT
                },
                Plain,
            )
            .unwrap();
            connection.core.trace_run.store(run, Ordering::Relaxed);
            connection
                .core
                .planted_finished_first
                .store(planted, Ordering::Relaxed);
            begin_thread("core", &["credit"]);
            connection.hold_output(true);
            connection.try_send_outgoing(frame(1, 2)).unwrap();
            connection.try_send_outgoing(frame(2, second)).unwrap();
            connection.hold_output(false);
            let mut receipts = Vec::new();
            // One deadline for the whole run: past it, the fixture fails
            // with what it observed so far.
            let failed = |what: &str, receipts: &[Written]| {
                let _ = finish_thread();
                format!(
                    "{what} within {budget:?}: receipts {:?}, finished {}, terminal {:?}",
                    kinds(receipts),
                    connection.is_finished(),
                    connection.terminal_reason(),
                )
            };
            let left = || deadline.saturating_duration_since(Instant::now());
            loop {
                let before = receipts.len();
                if connection.drain_written(&mut receipts, 8) == DrainStatus::Disconnected {
                    break;
                }
                // A drain that took receipts may leave the lane's end for
                // the next one, its signal already consumed: wait only
                // after a drain that found nothing.
                if receipts.len() > before {
                    continue;
                }
                if left().is_zero() {
                    return Err(failed("the receipt lane did not close", &receipts));
                }
                wake.wait(left());
            }
            // `retire` hands the task's buffer over before it signals.
            let task = loop {
                let task = handed(run);
                if !task.is_empty() {
                    break task;
                }
                if left().is_zero() {
                    return Err(failed("the task's records were not handed over", &receipts));
                }
                wake.wait(left());
            };
            let finished = connection.is_finished();
            // The peer, which read nothing during the run, reads every byte
            // the socket took, to the end the task's shutdown left.
            // Its receive buffer, at its minimum during the run, is made
            // large first: the window it then announces lets the rest come
            // without the sender's zero-window probes.
            socket2::SockRef::from(&peer)
                .set_recv_buffer_size(1 << 20)
                .unwrap();
            let mut received = 0usize;
            let mut buffer = [0u8; 4096];
            loop {
                if left().is_zero() {
                    return Err(failed(
                        &format!("the peer did not read to the end ({received} bytes read)"),
                        &receipts,
                    ));
                }
                peer.set_read_timeout(Some(left())).unwrap();
                match peer.read(&mut buffer) {
                    Ok(0) => break,
                    Ok(count) => received += count,
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                    Err(error) => {
                        return Err(failed(
                            &format!("the peer's read failed ({error})"),
                            &receipts,
                        ));
                    }
                }
            }
            emit_in("credit", || {
                Record::new(
                    Actor::Thread,
                    "FinishClose",
                    serde_json::json!({ "finished": finished, "peer": received }),
                )
                .recv(Cause::Named("finished".to_owned()))
            });
            let mut lines = vec![header(if planted { "finished-first" } else { "none" })];
            lines.extend(finish_thread());
            for buffer in task {
                lines.extend(buffer);
            }
            if let Some(out) = std::env::var_os("MQTTIUMD_MODEL_TRACE_DIR") {
                let path = std::path::Path::new(&out).join(name);
                std::fs::write(&path, lines.join("\n") + "\n").unwrap();
                eprintln!("trace written to {}", path.display());
            }
            Ok((receipts, lines))
        }

        fn actions(lines: &[String], thread: &str) -> Vec<String> {
            lines[1..]
                .iter()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["thread"] == thread)
                .map(|row| row["action"].as_str().unwrap().to_owned())
                .collect()
        }

        fn kinds(receipts: &[Written]) -> Vec<&'static str> {
            receipts
                .iter()
                .map(|receipt| match receipt {
                    Written::Complete { .. } => "Complete",
                    Written::Failed { .. } => "Failed",
                    Written::NotStarted { .. } => "NotStarted",
                    Written::Live(live) => live.end.name(),
                })
                .collect()
        }

        #[test]
        fn credit_records_a_trace_of_the_transport_credit_family() {
            let (receipts, lines) = recorded(1, false, "credit.ndjson");
            assert_eq!(kinds(&receipts), ["Complete", "Failed"]);
            assert_eq!(
                actions(&lines, "core"),
                [
                    "Submit",
                    "Submit",
                    "Collect",
                    "Collect",
                    "Ended",
                    "FinishClose"
                ]
            );
            assert_eq!(
                actions(&lines, "task"),
                ["Take", "Start", "End", "Retire", "Seal", "Publish", "Flag"]
            );
        }

        #[test]
        fn credit_records_the_planted_finished_flag_before_the_facts() {
            let (receipts, lines) = recorded(2, true, "credit-finished-first.ndjson");
            assert_eq!(kinds(&receipts), ["Complete", "Failed"]);
            assert_eq!(
                actions(&lines, "task"),
                ["Take", "Start", "Flag", "End", "Retire", "Seal", "Publish"]
            );
        }

        /// A socket that takes the whole write ends nothing: the fixture
        /// gives up at its one deadline and says what it saw.
        #[test]
        fn credit_fixture_gives_up_at_its_deadline() {
            let failure = recorded_with(
                3,
                false,
                "credit-never-ends.ndjson",
                100,
                false,
                Duration::from_secs(2),
            )
            .expect_err("a write the socket took whole does not end the task");
            assert!(
                failure.contains("[\"Complete\", \"Complete\"]"),
                "{failure}"
            );
            assert!(failure.contains("finished false"), "{failure}");
            let _ = finish_thread();
        }

        fn frame_of(session: u64, sequence: u64, len: usize) -> Write {
            let (effect, _) = correlation(sequence).unwrap();
            Write {
                correlation: Some((
                    effect,
                    ConnectionKey {
                        session: SessionId::new(session),
                        generation: ConnectionGeneration::new(1),
                    },
                )),
                bytes: FrameBytes::from(vec![0x30; len]),
                payload: None,
                expiry: None,
                report: WriteReport::Complete,
                live: None,
            }
        }

        fn receipt(connection: &Connection, wake: &Wake, deadline: Instant) -> Written {
            let mut out = Vec::new();
            loop {
                connection.drain_written(&mut out, 8);
                if let Some(written) = out.pop() {
                    return written;
                }
                let left = deadline.saturating_duration_since(Instant::now());
                assert!(!left.is_zero(), "no receipt before the deadline");
                wake.wait(left);
            }
        }

        fn handed_until(run: u64, wake: &Wake, deadline: Instant) -> Vec<serde_json::Value> {
            loop {
                let buffers = handed(run);
                if !buffers.is_empty() {
                    return buffers
                        .into_iter()
                        .flatten()
                        .map(|line| serde_json::from_str(&line).unwrap())
                        .collect();
                }
                let left = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !left.is_zero(),
                    "run {run}'s records were never handed over"
                );
                wake.wait(left);
            }
        }

        /// Every frame a record names, as `<epoch>:<owner>:<sequence>@<session>:<generation>`.
        fn named_frames(row: &serde_json::Value) -> Vec<String> {
            let obs = &row["obs"];
            let mut names: Vec<String> = Vec::new();
            for key in ["frame", "frames", "published"] {
                match &obs[key] {
                    serde_json::Value::String(name) => names.push(name.clone()),
                    serde_json::Value::Array(items) => {
                        for item in items {
                            match item {
                                serde_json::Value::String(name) => names.push(name.clone()),
                                serde_json::Value::Array(pair) => {
                                    names.push(pair[0].as_str().unwrap().to_owned());
                                }
                                _ => {}
                            }
                        }
                    }
                    _ => {}
                }
            }
            names
        }

        /// Two recorded connections on one reactor thread, the second
        /// retired before the first: each run's records are handed over to
        /// that run alone, numbered from 1 on their own.
        #[test]
        fn credit_hands_two_runs_of_one_reactor_over_apart() {
            let wake = Wake::new();
            let clock = system();
            let mut opened: Vec<(Connection, TcpStream)> = Vec::new();
            let (first, second) = loop {
                let (server, peer) = socket_pair();
                let connection = spawn_with_wake(server, clock.clone(), wake.clone()).unwrap();
                if let Some(index) = opened
                    .iter()
                    .position(|(other, _)| other.core.link.same_reactor(&connection.core.link))
                {
                    break (opened.swap_remove(index), (connection, peer));
                }
                opened.push((connection, peer));
                assert!(opened.len() <= 256, "no two connections on one reactor");
            };
            for (connection, _) in &opened {
                connection.close();
            }
            let ((a, _a_peer), (b, _b_peer)) = (first, second);
            let (run_a, run_b) = (101, 102);
            a.core.trace_run.store(run_a, Ordering::Relaxed);
            b.core.trace_run.store(run_b, Ordering::Relaxed);
            // The test thread records nothing of either connection.
            begin_thread("core", &[]);
            let deadline = Instant::now() + Duration::from_secs(20);
            a.try_send_outgoing(frame_of(1, 1, 4)).unwrap();
            assert!(matches!(
                receipt(&a, &wake, deadline),
                Written::Complete { .. }
            ));
            b.try_send_outgoing(frame_of(2, 1, 4)).unwrap();
            assert!(matches!(
                receipt(&b, &wake, deadline),
                Written::Complete { .. }
            ));
            b.close();
            let records_b = handed_until(run_b, &wake, deadline);
            a.try_send_outgoing(frame_of(1, 2, 4)).unwrap();
            assert!(matches!(
                receipt(&a, &wake, deadline),
                Written::Complete { .. }
            ));
            a.close();
            let records_a = handed_until(run_a, &wake, deadline);
            let _ = finish_thread();
            for (records, session, run) in
                [(&records_a, "@1:1", run_a), (&records_b, "@2:1", run_b)]
            {
                let ords: Vec<u64> = records
                    .iter()
                    .map(|row| row["ord"].as_u64().unwrap())
                    .collect();
                let expected: Vec<u64> = (1..=records.len() as u64).collect();
                assert_eq!(ords, expected, "run {run}: {records:?}");
                for row in records.iter() {
                    for name in named_frames(row) {
                        assert!(
                            name.ends_with(session),
                            "run {run} names {name}: {records:?}"
                        );
                    }
                }
                let actions: Vec<&str> = records
                    .iter()
                    .map(|row| row["action"].as_str().unwrap())
                    .collect();
                assert!(
                    actions.contains(&"Take") && actions.ends_with(&["Flag"]),
                    "run {run}: {actions:?}"
                );
            }
            let takes = records_a
                .iter()
                .filter(|row| row["action"] == "Take")
                .count();
            assert_eq!(takes, 2, "run {run_a}: {records_a:?}");
        }
    }
}
