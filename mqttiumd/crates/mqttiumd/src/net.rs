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
mod connection;
#[cfg(target_os = "linux")]
pub(crate) mod diag;
mod frame;
mod framing;
#[cfg(test)]
mod half_close_tests;
mod heard;
mod input;
mod intake;
#[cfg(test)]
mod intake_tests;
mod lanes;
mod live;
#[cfg(all(loom, test))]
mod live_loom_tests;
#[cfg(test)]
mod live_tests;
#[cfg(all(loom, test))]
mod loom_tests;
mod open;
mod outgoing;
mod parser;
#[cfg(test)]
mod planted;
pub(crate) mod reactor;
mod ready;
mod ready_line;
mod room;
#[cfg(all(loom, test))]
mod room_loom_tests;
#[cfg(all(test, not(loom)))]
mod room_tests;
mod task;
mod tls;
#[cfg(feature = "model-trace")]
mod trace;
mod traffic;
#[cfg(test)]
mod turn_tests;
mod unread;
mod window;
#[cfg(all(loom, test))]
mod window_loom_tests;
#[cfg(test)]
mod window_tests;
mod writing;
mod ws;

pub(crate) use arrival::{Listener as SecureListener, Places};
pub use connection::Connection;
use connection::Terminal;
#[cfg(test)]
pub use connection::WirePause;
pub(super) use frame::IncomingBatch;
pub use frame::{
    DrainStatus, FrameObservation, Incoming, WireProgress, Write, WriteExpiry, WriteReport, Written,
};
use frame::{Kept, Report, StalledState, given_up_at};
use framing::{Ending, Framing, Plain};
use heard::{
    HOLDING, NOT_READING, READING, epoch_mark, instant_of, peeked_or_heard_since, raise_activity,
    record_heard, take_activity_flag, turn_under_way,
};
#[cfg(all(loom, test))]
use heard::{PEEK_ATTEMPTS, reading_or_heard_since};
#[cfg(test)]
use heard::{epoch, store_heard};
#[cfg(test)]
pub(crate) use input::ScriptedRead;
use input::{Leftover, ScratchSource, Source, clears_read_debt, grow_body, retryable};
pub(crate) use intake::{Owes, ROOM_NEEDED, connect_own, counted};
#[cfg(test)]
pub use lanes::Outbound;
use lanes::{
    ALIVE_ALL, ALIVE_IN_RX, ALIVE_IN_TX, ALIVE_PROG_RX, ALIVE_PROG_TX, ALIVE_WRITTEN_RX,
    ALIVE_WRITTEN_TX, IDLE_QUEUE_CAPACITY, ToCoreState, push_kept,
};
#[cfg(test)]
use lanes::{Inbound, InboundRx, LaneKind, OutboundTx};
#[cfg(any(test, debug_assertions))]
pub(crate) use open::wakes_are_held;
use open::{SHORT_RESTS_SUPPORTED, Wire};
#[cfg(test)]
use open::{
    TEST_WRITE_TIMEOUT, open, open_on, open_with, spawn, spawn_plain_on_pool, spawn_with_clock,
    spawn_with_wake_on,
};
pub(crate) use open::{carried, hold_wakes, polls, spawn_tls, spawn_websocket, spawn_with_ready};
pub use open::{
    configure_io_mode_reason, configure_io_threads, configure_single_owner, io_mode_reason,
    single_owner,
};
#[cfg(test)]
pub(crate) use open::{spawn_tls_on, spawn_with_ready_on};
#[cfg(all(test, feature = "model-trace"))]
use outgoing::NO_SEAL;
pub(crate) use outgoing::OutputProgress;
use outgoing::{OutgoingState, Takes};
use parser::{Parser, input_end};
#[cfg(test)]
pub(crate) use planted::{
    CLEAR_DUP, DOUBLE_QOS1, HELD_QOS1, LOSE_NEXT_QOS1_PUBLISH, LOSE_RETAINED_PUBLISH,
    MISROUTE_QOS1, PANIC_ON_QOS1, REORDER_QOS1,
};
#[cfg(test)]
use planted::{lose_qos1_publish, misplace_qos1_publish};
pub(crate) use ready::ReadyQueue;
#[cfg(any(test, debug_assertions))]
use ready::has_held_core_wakes;
use ready::{
    CORE_WAKES, CoreWakeHold, HAS_HELD_WAKES, HOLDING_CORE_WAKES, flush_core_wakes, hold_core_wakes,
};
use task::{Task, earliest};
#[cfg(feature = "model-trace")]
pub use trace::TakeoverHandle;
#[cfg(feature = "model-trace")]
use trace::{
    credit_frame_some, credit_record, frame_id, receipt_entry, takeover_receipt, trace_queue_frame,
    trace_queue_record,
};
pub(crate) use unread::JudgedAgain;
#[cfg(test)]
pub(crate) use writing::ScriptedWrite;
#[cfg(test)]
use writing::write_attempts;
use writing::{
    Active, Attempt, Watermark, WriteFailure, first_byte_expiry, joined, prepare_expiry,
    write_attempt,
};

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

pub use mqttiumd_wire::{FrameBytes, INLINE_FRAME_CAP};

pub use live::{FrameEnd, LiveEnd};
pub(crate) use live::{Left, LiveTotals};

/// A refused frame gives back what it took.
impl From<Write> for crate::emission::Taken {
    fn from(frame: Write) -> Self {
        Self {
            payload: frame.payload,
            live: frame.live,
        }
    }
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

impl ConnCore {
    /// The bytes of frames that the peer took so far: those the socket took.
    fn taken(&self) -> u64 {
        self.sent.load(Ordering::Relaxed)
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

pub(crate) use reactor::{
    inline_drive, inline_has_work, inline_pass_start, inline_poll_now, inline_wait, install_inline,
    pause, read_bytes,
};

#[cfg(test)]
mod tests;
