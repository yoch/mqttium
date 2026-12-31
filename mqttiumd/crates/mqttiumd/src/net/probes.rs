//! What only the tests see and decide of a connection.

use super::*;

#[derive(Default)]
pub(in crate::net) struct Probes {
    pub(super) changed: Condvar,
    pub(super) pause_progress: AtomicBool,
    /// A test holds the task's reading of the socket (`hold_input_for_test`).
    pub(super) input_held: AtomicBool,
    pub(super) progress_waiting: AtomicBool,
    /// A test has a closing flush armed only once the task wrote every
    /// frame admitted before it (`Connection::write_before_arm`).
    pub(super) written_before_arm: AtomicBool,
    /// `recv` calls on the socket, counted for the tests of the read turn.
    pub(super) socket_reads: AtomicUsize,
    /// The buffer of the TLS state each time it has become smaller.
    pub(super) tls_buffers: Mutex<Vec<usize>>,
    /// Results the next TLS `recv` calls give instead of, or before, the
    /// socket's, for the tests of the read turn.
    pub(super) scripted_reads: Mutex<VecDeque<ScriptedRead>>,
    /// Errors the next peeks of the socket (`ConnCore::peek`) give instead
    /// of the socket's answer, for the tests of the read deferral.
    pub(super) scripted_peeks: Mutex<VecDeque<io::ErrorKind>>,
    /// What the system says from now on (`look`).
    pub(super) scripted_look: Mutex<Option<unread::Look>>,
    /// How many of the next socket writes fail with `Interrupted`, writing
    /// nothing, for the tests of the write turn.
    pub(super) interrupted_writes: AtomicUsize,
    /// Socket writes attempted, counted for the tests of the write turn.
    pub(super) socket_writes: AtomicUsize,
    /// Results the next socket writes give instead of the socket's, for
    /// the tests of the write turn.
    pub(super) scripted_writes: Mutex<VecDeque<ScriptedWrite>>,
    /// The readings of the writes' clock a test gives
    /// (`ConnCore::write_now`): each read takes the first, the last stays.
    pub(super) write_clock: Mutex<VecDeque<Instant>>,
    /// What a test does at each interrupted write, before the next
    /// attempt (a scripted clock advanced past an expiry).
    pub(super) on_interrupted_write: Mutex<Option<Box<dyn Fn() + Send>>>,
    /// What a test does once, in the next plain input turn that framed a
    /// packet, after its reads and before the packet is recorded heard.
    pub(super) before_heard: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// What a test does once, at the end of the next TLS input turn that
    /// may read, once the turn no longer counts as reading, or at the end
    /// of the handshake turn that completes the handshake.
    pub(super) after_read_turn: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// The planted defect of the `transport-credit` trace check (the
    /// model's FinishedFirst): `retire` sets `finished` before the task
    /// publishes its terminal facts.
    pub(super) planted_finished_first: AtomicBool,
    /// The planted defect of the `takeover` trace check (the model's
    /// RecordBeforeShutdown): `stop` records the reason before it cancels
    /// the task and shuts the socket.
    pub(super) planted_record_first: AtomicBool,
    /// A hold of `retire` before it sets `finished`: the reactor says it
    /// reached it, then waits for the release.
    pub(super) finish_hold: Mutex<Option<FinishHold>>,
    /// A hold of a transport that ended, once it has said what has left and
    /// before its last reports.
    pub(super) report_hold: Mutex<Option<FinishHold>>,
    /// A one-shot hold inside a socket read (`Ciphertext::read` / `read_some`):
    /// the reactor says it entered the read, then waits for the release.
    pub(super) read_hold: Mutex<Option<FinishHold>>,
}

/// `Probes::finish_hold`: the reactor's signal that it reached the hold,
/// and the release it waits for.
pub(crate) type FinishHold = (
    std::sync::mpsc::SyncSender<()>,
    std::sync::mpsc::Receiver<()>,
);

/// One scripted socket `recv` (`Probes::scripted_reads`).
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
#[derive(Clone, Copy, Debug)]
pub(crate) enum ScriptedWrite {
    /// Writes to the socket at most this many bytes of the first buffer.
    AtMost(usize),
    /// Fails with `WouldBlock`, writing nothing.
    WouldBlock,
    /// Fails with `Interrupted`, writing nothing.
    Interrupted,
}

/// Does once what a test left in `hook`.
pub(super) fn play(hook: &Mutex<Option<Box<dyn FnOnce() + Send>>>) {
    let hook = hook.lock().unwrap().take();
    if let Some(hook) = hook {
        hook();
    }
}
