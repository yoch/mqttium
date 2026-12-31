//! Bounded socket tasks for the product adapter. No durable operation runs here.
//!
//! A connection is one non-blocking task driven by a reactor thread
//! (ADR 0044). The core keeps the same four bounded lanes it always had;
//! their handles tell the reactor when the core published a frame or took
//! a value from a lane the task had found full.

use std::collections::VecDeque;
use std::io::{self, IoSlice, Read, Write as _};
use std::net::{Shutdown, TcpStream};
use std::os::fd::{AsRawFd, RawFd};
#[cfg(test)]
use std::sync::Condvar;
#[cfg(test)]
use std::sync::Weak;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc::TrySendError;
#[cfg(test)]
use std::sync::mpsc::{Receiver, RecvTimeoutError, SendError, SyncSender, TryRecvError};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

#[cfg(test)]
use mqttiumd_contract::ids::ConnectionGeneration;
use mqttiumd_contract::ids::{ConnectionKey, EffectId};
use mqttiumd_contract::live::{Line, LiveFrame, OutputMark};
use mqttiumd_contract::message_expiry::{ExpiryState, MessageExpiry, MessageTime};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::pubsub::LiveOrigin;

use crate::codec::{self, ErrorKind};
use crate::security::{Policy, Principal};
use crate::session_time::{BrokerClock, TimeError};
use crate::settings::PARTIAL_PACKET_TIMEOUT;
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
mod ready_line;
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
mod window;
#[cfg(all(loom, test))]
mod window_loom_tests;
#[cfg(test)]
mod window_tests;
mod ws;

pub(crate) use arrival::{Listener as SecureListener, Places};
use framing::{Ending, Framing, Plain};
pub(crate) use intake::{Owes, ROOM_NEEDED, connect_own, counted};
pub(crate) use unread::JudgedAgain;

use crate::security::WebSocket;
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
pub use mqttiumd_wire::MAX_PACKET_BYTES;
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
    #[cfg(test)]
    pub(crate) const DEFAULT: Self = Self {
        partial_packet: PARTIAL_PACKET_TIMEOUT,
        write: crate::settings::WRITE_TIMEOUT,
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
    /// The answers that the client has given to the messages of the exchanges
    /// that its connection runs, while it has all those it was sent and owes
    /// some.
    pub unanswered: Option<u64>,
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
        /// The instant the handshake ended: the CONNECT is waited for from
        /// there.
        at: Instant,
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

pub use mqttiumd_wire::{FrameBytes, INLINE_FRAME_CAP};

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

/// A refused frame gives back what it took.
impl From<Write> for crate::emission::Taken {
    fn from(frame: Write) -> Self {
        Self {
            payload: frame.payload,
            live: frame.live,
        }
    }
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
            let of = (live.origin(), live.line());
            left.ends(live, !recorded);
            if recorded {
                let end = FrameEnd::Written { bytes };
                reports.extend(Written::live(correlation, of, end).map(Report::Written));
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
            let of = (live.origin(), live.line());
            left.ends(live, false);
            Written::live(self.correlation, of, end)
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
        (origin, line): (LiveOrigin, Line),
        end: FrameEnd,
    ) -> Option<Self> {
        let (effect, connection) = correlation?;
        Some(Self::Live(Box::new(LiveEnd {
            effect,
            connection,
            origin,
            line,
            end,
        })))
    }

    #[cfg(feature = "model-trace")]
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

/// The two parts of a frame as they are written. When they are short, `room`
/// joins them: one `send` costs less than a `writev`.
#[inline]
fn joined<'a>(head: &'a [u8], tail: &'a [u8], room: &'a mut Vec<u8>) -> (&'a [u8], &'a [u8]) {
    const SHORT: usize = 1024;
    if tail.is_empty() || head.len() + tail.len() > SHORT {
        return (head, tail);
    }
    room.clear();
    room.extend_from_slice(head);
    room.extend_from_slice(tail);
    (room, &[])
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

/// What the output of a connection takes. A client has its CONNACK before any
/// other packet (MQTT-3.2.0-1, MQTT-3.14.0-1), and nothing after a DISCONNECT
/// (MQTT-3.14.4-1): who writes has neither to look at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Takes {
    Connack,
    Frames,
    Nothing,
}

struct OutgoingState {
    #[cfg(test)]
    held: bool,
    queue: VecDeque<Write>,
    /// Frames ever admitted, of every producer and every report mode: the
    /// sequence number of the last one (`enqueue`, the only writer).
    admitted: u64,
    tx_alive: bool,
    takes: Takes,
    /// The exchanges at QoS 1 and 2 that the connection runs, if its session
    /// ends with it.
    exchanges: Option<Box<window::Exchanges>>,
    /// Saturating count of popped outgoing frames; while `< 3` (CONNACK
    /// handshake / idle phase) an empty queue frees its backing buffer.
    sent_seen: u8,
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

impl OutgoingState {
    /// Whether the output takes `frame` now, a place apart.
    #[inline]
    fn admits(&mut self, frame: &Write) -> bool {
        self.takes == Takes::Frames || self.opens(frame)
    }

    /// The CONNACK opens the output, which has a place: nothing came before it.
    #[cold]
    fn opens(&mut self, frame: &Write) -> bool {
        #[cfg(feature = "mutants")]
        if self.takes == Takes::Connack
            && [
                crate::mutant::Mutant::DisconnectBeforeConnack,
                crate::mutant::Mutant::PingreqBeforeConnack,
                crate::mutant::Mutant::RefusedConnectDisconnect,
            ]
            .map(crate::mutant::active)
            .contains(&true)
        {
            return true;
        }
        let opens = self.takes == Takes::Connack && frame.bytes.first() == Some(&0x20);
        if opens {
            self.takes = Takes::Frames;
        }
        opens
    }

    fn enqueue(&mut self, frame: Write) {
        // MQTT-3.14.4-1: admit DISCONNECT and seal the FIFO under the same
        // lock for every producer. The socket task still drains the queue.
        #[cfg(feature = "mutants")]
        let seal = !crate::mutant::active(crate::mutant::Mutant::DisconnectBeforeConnack);
        #[cfg(not(feature = "mutants"))]
        let seal = true;
        if seal && frame.bytes.first() == Some(&0xe0) {
            self.takes = Takes::Nothing;
        }
        self.admitted += 1;
        push_kept(&mut self.queue, frame);
    }
}

/// A connection kept for the takeover trace after its peer leaves.
#[cfg(feature = "model-trace")]
#[derive(Clone)]
pub struct TakeoverHandle {
    core: Arc<ConnCore>,
}

#[cfg(feature = "model-trace")]
impl TakeoverHandle {
    #[cfg(test)]
    /// load of `Link::finished` by the caller.
    pub(crate) fn link_finished(&self) -> bool {
        self.core.link.is_finished()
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
    /// The same for the messages of the exchanges that it runs.
    exchanges_gone: live::Output,
    /// The target of the core's closing flush (`arm_flush`), 0 for none:
    /// the watermark reaching it wakes the core.
    flush_target: AtomicU64,
    intake: intake::Intake,
    pub(super) cancelled: AtomicBool,
    closing: AtomicBool,
    /// Its client no longer reads, and the connection is to end.
    leaving: AtomicBool,
    /// Its input ended because others need the room that it holds.
    ended_for_room: AtomicBool,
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
    /// `OutgoingState::exchanges` is there.
    runs_exchanges: AtomicBool,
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
    /// The takeover run associated with this connection.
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
    #[cfg(feature = "model-trace")]
    removed: AtomicBool,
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
const FAMILIES: [(&str, &str); 3] = [("", ""), ("takeover", "old"), ("takeover", "new")];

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

    /// Record removal once for the takeover trace.
    fn trace_removed(&self) {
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

    pub(super) fn trace_retired(&self) {
        self.trace_family("takeover", self.role(), || {
            credit_record("Flag", serde_json::json!({ "conn": self.role() })).send(
                crate::model_trace::Cause::Named(format!("finished:{}", self.role())),
            )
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

    #[inline]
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
        let (queued, unanswered) = (self.outgoing.lock()).map_or((written, None), |state| {
            (state.admitted, state.unanswered(written))
        });
        OutputProgress {
            queued,
            written,
            taken: self.taken(),
            received: self.received.load(Ordering::Relaxed),
            input_changes: self.input_changes.load(Ordering::Relaxed),
            unanswered,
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
            exchanges_gone: live::Output::new(),
            flush_target: AtomicU64::new(0),
            intake: intake::Intake::new(limits.room.clone()),
            cancelled: AtomicBool::new(false),
            closing: AtomicBool::new(false),
            leaving: AtomicBool::new(false),
            ended_for_room: AtomicBool::new(false),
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
            runs_exchanges: AtomicBool::new(false),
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
                held: false,
                queue: VecDeque::new(),
                admitted: 0,
                tx_alive: true,
                takes: Takes::Connack,
                exchanges: None,
                sent_seen: 0,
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
            removed: AtomicBool::new(false),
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
    fn output_of(&self, line: Line) -> &live::Output {
        match line {
            Line::AtMostOnce => &self.output,
            Line::Exchanges => &self.exchanges_gone,
        }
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
        self.closing.store(true, Ordering::Release);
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
        self.try_send(frame)
    }

    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    fn try_send(&self, frame: Write) -> Result<(), TrySendError<Write>> {
        #[cfg(test)]
        let frame = misplace_qos1_publish(lose_qos1_publish(frame));
        let mut state = match self.outgoing.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(TrySendError::Disconnected(frame)),
        };
        #[cfg(feature = "model-trace")]
        let traced = trace_queue_frame(&frame.bytes);
        if !state.admits(&frame) {
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| {
                let label = "Refused";
                trace_queue_record(traced, label, state.queue.len())
            });
            return Err(TrySendError::Disconnected(frame));
        }
        if frame.is_exchange() {
            state
                .begin_exchange(frame)
                .map_err(TrySendError::Disconnected)?;
            if self.exchanges_moved(state) {
                self.link.notify();
            }
            return Ok(());
        }
        if state.places() == 0 {
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| {
                trace_queue_record(traced, "RefusedFull", state.queue.len())
            });
            self.coordinator_waiter.store(true, Ordering::Release);
            return Err(TrySendError::Full(frame));
        }
        #[cfg(feature = "model-trace")]
        let credit_frame = frame_id(frame.correlation);
        #[cfg(feature = "model-trace")]
        let credit_bytes = frame.total_len();
        state.enqueue(frame);
        self.note_capacity(state.queue.capacity());
        // The planted defect of the trace check of `MDisconnectQueue`
        // (`mut-no-seal`): admission stays open after a DISCONNECT.
        #[cfg(test)]
        if NO_SEAL.with(std::cell::Cell::get) {
            state.takes = Takes::Frames;
        }
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit(|| trace_queue_record(traced, "Admit", state.queue.len()));
        #[cfg(feature = "model-trace")]
        if let Some(frame) = credit_frame_some(&credit_frame) {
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
        drop(state);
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
        while state.takes == Takes::Frames && state.queue.len() >= OUTPUT_SLOTS {
            state = match self.changed.wait(state) {
                Ok(guard) => guard,
                Err(_) => return Err(SendError(frame)),
            };
        }
        if !state.admits(&frame) {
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
        if state.held {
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
        state.taken(out);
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
        let wake_coordinator = state.places() != 0
            && self.coordinator_waiter.load(Ordering::Acquire)
            && self.coordinator_waiter.swap(false, Ordering::AcqRel);
        drop(state);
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

    fn push_incoming_batch(
        self: &Arc<Self>,
        batch: &mut Vec<Incoming>,
        stalled: &mut Option<Box<StalledState>>,
    ) -> Result<bool, &'static str> {
        self.end_exchanges(batch);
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

    /// Capture the watermark of frames admitted before this closing flush.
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

    /// Return completions and progress in order, retaining any refused reports.
    pub(super) fn flush_reports(
        &self,
        fresh: &mut Vec<Report>,
        stalled: &mut Option<Box<StalledState>>,
    ) -> Result<bool, &'static str> {
        let has_stalled = stalled.as_ref().is_some_and(|s| !s.reports.is_empty());
        if !has_stalled && fresh.is_empty() {
            return Ok(false);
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
                return Ok(moved);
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
        Ok(moved)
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
            Ok(mut out) => {
                if let Some(exchanges) = out.exchanges.as_deref_mut() {
                    released += exchanges.shrink();
                    left |= exchanges.capacity() > IDLE_QUEUE_CAPACITY;
                }
                if above(&out.queue) {
                    if out.queue.is_empty() {
                        released += bytes(&out.queue);
                        out.queue = VecDeque::new();
                    } else {
                        left = true;
                    }
                }
            }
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

    /// Seal admission, publish outstanding reports, then report the terminal facts.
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
                out.takes = Takes::Nothing;
                let mut queued: Vec<_> = out.queue.drain(..).map(Kept::from).collect();
                if let Some(exchanges) = out.exchanges.take() {
                    queued.extend(exchanges.end().into_iter().map(Kept::from));
                }
                #[cfg(feature = "model-trace")]
                self.trace("task", || {
                    let ids = queued.iter().map(|kept| frame_id(kept.correlation));
                    let frames: Vec<String> = ids.collect();
                    credit_record(
                        "Seal",
                        serde_json::json!({ "frames": frames, "accepting": out.takes == Takes::Frames }),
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
        let mut reports: Vec<Report> = Vec::new();
        for report in stalled.into_iter().flat_map(|st| st.reports).chain(retired) {
            match report {
                Report::Written(w) | Report::Room(w) => {
                    reports.push(Report::Written(w));
                }
                progress @ Report::Progress(_) => reports.push(progress),
            }
        }
        for kept in active.into_iter().chain(queued) {
            let failed = kept.failed(code, &mut left);
            reports.push(Report::Written(failed));
        }
        self.say_left(&mut left);
        #[cfg(test)]
        if let Some((reached, held)) = self.report_hold.lock().unwrap().take() {
            let _ = reached.send(());
            let _ = held.recv();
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

    /// What the live messages have given back, read once `want_room` has said
    /// that one waits for it.
    pub(crate) fn want_live(&self) -> mqttiumd_contract::live::Freed {
        crate::sync::fence(Ordering::SeqCst);
        self.live.freed()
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
        self.0.outgoing.lock().unwrap().held = hold;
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

/// Serve plain TCP on the coordinator thread.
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

/// Debug/test invariant check: this thread waits for a signal only once it has
/// dropped its hold (`hold_wakes`). What it deferred would wait with it.
#[cfg(any(test, debug_assertions))]
pub(crate) fn wakes_are_held() -> bool {
    reactor::wakes_are_held()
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
#[cfg(test)]
fn spawn(stream: TcpStream) -> io::Result<Connection> {
    let clock = crate::session_time::SystemClock::new().map_err(io::Error::other)?;
    spawn_with_clock(stream, Arc::new(BrokerClock::from_ticks(Arc::new(clock))))
}

/// Spawns a plain-TCP connection on the shared reactor pool with a custom
/// `clock`.
///
/// Precondition: `stream` must keep the OS default 1-byte `SO_RCVLOWAT`
/// receive low-water mark.
#[cfg(test)]
fn spawn_with_clock(stream: TcpStream, clock: Arc<BrokerClock>) -> io::Result<Connection> {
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
    let (core, connection) = open_with(pool, stream, wake, ready, wire, &limits)?;
    Ok((core, connection.opened()))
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
#[cfg(test)]
fn spawn_with_wake(
    stream: TcpStream,
    clock: Arc<BrokerClock>,
    wake: Wake,
) -> io::Result<Connection> {
    spawn_with_wake_on(Reactors::shared()?, stream, clock, wake)
}

#[cfg(test)]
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
    .map(Connection::opened)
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
    /// As once its CONNACK has gone: a test of the transport alone writes what
    /// it likes.
    #[cfg(test)]
    fn opened(self) -> Self {
        self.core.outgoing.lock().unwrap().takes = Takes::Frames;
        self
    }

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

    /// The answers of the client to the exchanges that the connection runs.
    #[cfg(test)]
    pub(crate) fn exchanges_answered(&self) -> u64 {
        let state = self.core.outgoing.lock().unwrap();
        (state.exchanges.as_deref()).map_or(0, window::Exchanges::answers)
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
                if outgoing.queue.is_empty() || outgoing.held {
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

    /// Whether this transport has done all that it can do now. It may wait for
    /// its peer to take the rest of a write.
    #[cfg(test)]
    pub(crate) fn sleeps_for_test(&self) -> bool {
        self.core.link.ended_for_test() || self.core.link.sleeps()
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
    pub(crate) fn await_output(&self, line: Line, point: OutputMark) -> Option<OutputMark> {
        self.core.output_of(line).ask(point)
    }

    /// How far the output has got, once it has reached the point that the core
    /// waited for.
    #[inline]
    pub(crate) fn output_passed(&self, line: Line) -> Option<OutputMark> {
        self.core.output_of(line).passed()
    }

    /// How far the output has got with the live messages of `line`. Those that
    /// it gave up count.
    pub(crate) fn live_gone(&self, line: Line) -> OutputMark {
        match line {
            Line::AtMostOnce => self.core.output.gone(),
            Line::Exchanges => self.core.exchanges_left(),
        }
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
        self.core.outgoing.lock().unwrap().held = hold;
        if !hold {
            self.core.outgoing_pending.store(true, Ordering::Release);
        }
        self.core.link.notify();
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
        self.core.link.is_finished()
    }

    /// Returns false while the task runs. Nothing is left to reap after it.
    #[inline]
    pub fn join_finished(&mut self) -> bool {
        self.is_finished()
    }

    /// Whether the client has closed its side, or the transport is done: only
    /// what it sent before may still be read. The reactor says so before it
    /// lists the connection as ready, under the lock of the list.
    pub(crate) fn client_left(&self) -> bool {
        self.core.input_closed.load(Ordering::Relaxed) || self.is_finished()
    }

    /// Whether the connection ends because others need the room that it holds.
    pub(crate) fn ended_for_room(&self) -> bool {
        self.core.ended_for_room.load(Ordering::Relaxed)
    }

    /// The transport ends the connection for its room (tests).
    #[cfg(test)]
    pub(crate) fn end_for_its_room(&self) {
        self.core.ended_for_room.store(true, Ordering::Relaxed);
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

    /// `ConnCore::run_exchanges`.
    pub(crate) fn run_exchanges(&self, version: codec::Version, size: u16) {
        self.core.run_exchanges(version, size);
    }

    /// `ConnCore::judge_exchanges`.
    pub(crate) fn judge_exchanges(&self, reads: impl Fn(&[u8]) -> bool) -> u64 {
        self.core.judge_exchanges(reads)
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
        self.core.outgoing.lock().ok().map(|state| state.places())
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

    #[cfg(all(test, feature = "model-trace"))]
    #[inline]
    pub fn takeover_handle(&self) -> TakeoverHandle {
        TakeoverHandle {
            core: self.core.clone(),
        }
    }

    /// Mark the peer as leaving even if CONNECT still awaits its store answer.
    pub fn mark_leaving(&self) {
        self.core.mark_leaving();
    }

    /// `mark_leaving` was said.
    pub fn is_leaving(&self) -> bool {
        self.core.is_leaving()
    }

    /// Prevent new frames from entering the queue.
    #[inline]
    pub fn mark_closing(&self) {
        self.core.mark_closing();
    }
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

/// State kept only while a transport waits for room.
#[derive(Default)]
pub(super) struct StalledState {
    pub(super) held: VecDeque<Incoming>,
    pub(super) reports: VecDeque<Report>,
    pub(super) stalled_since: Option<Instant>,
}

/// When the receipts that the core has not taken since `since` are given up.
fn given_up_at(since: Instant) -> Instant {
    crate::gaps::judged_at(since, since + RESULT_WAIT)
}

impl StalledState {
    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.held.is_empty() && self.reports.is_empty()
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
        self.held.is_empty()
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
                        let (head, tail) = joined(
                            &frame.bytes,
                            frame.payload.as_ref().map_or(&[], SharedBytes::as_slice),
                            &mut scratch.coalesce_bytes,
                        );
                        let write_res = self.core.send_bytes(head, tail);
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
                        let mut active = self.active.take().expect("frame judged above");
                        self.core.exchange_did_not_begin(&mut active.frame);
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
        let limit = self.core.incoming_free_slots().clamp(1, BURST);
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
                    F::socket(&mut source).allowed.ends(&packet);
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
            self.core
                .push_incoming_batch(&mut scratch.incoming_batch, &mut self.stalled)?;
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
fn trace_queue_frame(bytes: &[u8]) -> Option<String> {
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
    Some(name)
}

/// Records the decision under the output lock and the queue length after it.
#[cfg(feature = "model-trace")]
fn trace_queue_record(
    traced: Option<String>,
    label: &'static str,
    queued: usize,
) -> Option<crate::model_trace::Record> {
    let frame = traced?;
    let obs = serde_json::json!({"frame": frame, "queued": queued});
    Some(crate::model_trace::Record::new(
        crate::model_trace::Actor::Coord,
        label,
        obs,
    ))
}

#[cfg(test)]
mod tests;
