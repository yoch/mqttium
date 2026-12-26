//! A TLS connection before its handshake (record 0082). It waits as a
//! socket, without TLS state: first for a whole record of its client, then
//! for one of the places its listener has for handshakes. Each rule of that
//! wait is decided in one place:
//! - how long it waits for its client, and when that one is late:
//!   `Arrival::wait`;
//! - who has the next place, in the order in which the I/O threads find the
//!   records whole, and whose room a newcomer can take: `Places`.

use super::framing::Framing;
use super::reactor::{Driven, Turn};
use super::{ConnCore, ReactorScratch, retryable, tls};
use crate::security::Policy;
use crate::session_time::BrokerClock;
use crate::sync::{AtomicU32, Mutex, MutexGuard, Ordering};
use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::os::fd::RawFd;
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

/// The bytes of a record before its content (RFC 8446 §5.1).
const HEADER: usize = 5;
/// The first length the TLS library refuses: that of the largest protected
/// record, with the room TLS 1.2 gave it, is one less.
const TOO_LONG: usize = 16_384 + 2_048;
/// The largest record, whole.
pub(super) const RECORD: usize = HEADER + TOO_LONG - 1;
const _: () = assert!(RECORD <= super::READ_BUFFER);

/// The part of its time after which a silent client is late. A client that
/// speaks as soon as it is connected never is, whatever the distance.
const LATE_PART: u32 = 8;

/// Whether the TLS library has something to do with `bytes`, the first of a
/// connection: a whole record, or a header it refuses. It waits for more
/// otherwise, and so does the connection, without it. A first byte that
/// starts no record is refused with the rest of the header, not before.
fn is_heard(bytes: &[u8]) -> bool {
    let Some(&[kind, major, _, high, low]) = bytes.first_chunk::<HEADER>() else {
        return false;
    };
    let length = usize::from(u16::from_be_bytes([high, low]));
    let refused = !(20..=24).contains(&kind) || major != 3 || length == 0 || length >= TOO_LONG;
    refused || bytes.len() >= HEADER + length
}

/// How far a connection has come towards its handshake. Every change but the
/// first value is made under the lock of its listener's `Places`.
pub(crate) struct Stage(AtomicU32);

/// The client has sent no whole record.
const SILENT: u32 = 0;
/// It has, in time, and waits for a place.
const WAITING: u32 = 1;
/// It has a place, or needs none.
const PLACED: u32 = 2;
/// It had not in time. Its room can be taken until it has a place, even if it
/// has sent one since.
const LATE: u32 = 3;
/// Its room is taken: it ends.
const TAKEN: u32 = 4;

impl Stage {
    pub(super) fn new(tls: bool) -> Self {
        Self(AtomicU32::new(if tls { SILENT } else { PLACED }))
    }

    fn get(&self) -> u32 {
        self.0.load(Ordering::Acquire)
    }

    fn set(&self, stage: u32) {
        self.0.store(stage, Ordering::Release);
    }
}

/// What `Places` asks of a connection.
pub(crate) trait Candidate {
    fn stage(&self) -> &Stage;
    /// Its number, in the order of the accepts.
    fn number(&self) -> u64;
    /// It waited, and has a place, or its room is taken.
    fn decided(&self);
}

impl Candidate for ConnCore {
    fn stage(&self) -> &Stage {
        &self.stage
    }

    fn number(&self) -> u64 {
        self.ready.as_ref().map_or(0, |ready| ready.1)
    }

    fn decided(&self) {
        self.link.notify();
    }
}

/// The places a TLS listener has for handshakes
/// (`mqttiumd_tls_max_handshakes`), the connections that wait for one, in the
/// order in which they asked, and those that are late, by number. One that is
/// late has a place or loses its room, never both: each is decided under the
/// lock, and takes it off both lists.
pub(crate) struct Places<C = ConnCore> {
    limit: usize,
    order: Mutex<Order<C>>,
}

struct Order<C> {
    taken: usize,
    waiting: VecDeque<Arc<C>>,
    late: BTreeMap<u64, Arc<C>>,
}

impl<C: Candidate> Order<C> {
    /// `next`, which does not wait any more, has a place.
    fn place(&mut self, next: &C) {
        if next.stage().get() == LATE {
            self.late.remove(&next.number());
        }
        next.stage().set(PLACED);
    }

    fn wait_no_more(&mut self, waiting: &Arc<C>) {
        self.waiting.retain(|other| !Arc::ptr_eq(other, waiting));
    }
}

impl<C> Places<C> {
    pub(crate) fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            order: Mutex::new(Order {
                taken: 0,
                waiting: VecDeque::new(),
                late: BTreeMap::new(),
            }),
        })
    }

    fn order(&self) -> MutexGuard<'_, Order<C>> {
        self.order.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// How many connections are late.
    pub(crate) fn late(&self) -> usize {
        self.order().late.len()
    }

    /// The number of the first of them.
    pub(crate) fn first_late(&self) -> Option<u64> {
        self.order().late.keys().next().copied()
    }

    /// The places taken and the connections that wait for one.
    #[cfg(test)]
    pub(crate) fn taken_and_waiting(&self) -> (usize, usize) {
        let order = self.order();
        (order.taken, order.waiting.len())
    }
}

impl<C: Candidate> Places<C> {
    /// A whole record of `heard` has come, which asks once: it takes a place,
    /// or waits for one behind those that wait.
    pub(super) fn ask(&self, heard: &Arc<C>) {
        let mut order = self.order();
        let stage = heard.stage();
        if stage.get() == TAKEN {
            return;
        }
        // One is free only when nobody waits (`give_back`).
        if order.taken < self.limit {
            order.taken += 1;
            order.place(heard);
        } else {
            order.waiting.push_back(Arc::clone(heard));
            if stage.get() == SILENT {
                stage.set(WAITING);
            }
        }
    }

    /// `silent` has let its time pass (`LATE`).
    pub(super) fn is_late(&self, silent: &Arc<C>) {
        let mut order = self.order();
        order.late.insert(silent.number(), Arc::clone(silent));
        silent.stage().set(LATE);
    }

    /// Takes the room of the first late connection, for a newcomer: that one
    /// ends. Its number.
    pub(crate) fn take_room(&self) -> Option<u64> {
        let (number, late) = {
            let mut order = self.order();
            let first = order.late.pop_first()?;
            order.wait_no_more(&first.1);
            first.1.stage().set(TAKEN);
            first
        };
        late.decided();
        Some(number)
    }

    /// A place is free: it goes to the connection that has waited the
    /// longest.
    pub(super) fn give_back(&self) {
        let next = {
            let mut order = self.order();
            let next = order.waiting.pop_front();
            match &next {
                Some(next) => order.place(next),
                None => order.taken -= 1,
            }
            next
        };
        if let Some(next) = next {
            next.decided();
        }
    }

    /// `leaving` ends before its handshake: it waits no more, and gives back
    /// the place it may just have been given.
    pub(super) fn leave(&self, leaving: &Arc<C>) {
        let mut order = self.order();
        match leaving.stage().get() {
            WAITING => order.wait_no_more(leaving),
            LATE => {
                order.late.remove(&leaving.number());
                order.wait_no_more(leaving);
            }
            PLACED => {
                drop(order);
                self.give_back();
            }
            _ => {}
        }
    }
}

/// A place taken, given back when the handshake ends, whatever ends it.
pub(super) struct Place(Arc<Places>);

impl Drop for Place {
    fn drop(&mut self) {
        self.0.give_back();
    }
}

impl ConnCore {
    /// The bytes the socket holds, left there.
    fn first_bytes<'a>(&self, buffer: &'a mut [u8]) -> io::Result<&'a [u8]> {
        #[cfg(test)]
        self.socket_reads.fetch_add(1, Ordering::Relaxed);
        let count = self.stream.peek(buffer)?;
        Ok(&buffer[..count])
    }
}

/// What a connection needs for its handshake, once it has a place.
pub(crate) struct Listener {
    pub config: Arc<rustls::ServerConfig>,
    pub policy: Option<Arc<Policy>>,
    pub min_version: rustls::ProtocolVersion,
    pub places: Arc<Places>,
    /// What it asks of a client that speaks MQTT over WebSocket; `None` for
    /// MQTT alone.
    pub websocket: Option<Arc<super::WebSocket>>,
    pub handshake_timeout: Duration,
    pub limits: super::TransportLimits,
    pub clock: Arc<BrokerClock>,
    #[cfg(feature = "test-hooks")]
    pub trace: (crate::writer::Hooks, crate::events::Events),
}

/// The transport of a TLS connection.
pub(super) enum Secure<F> {
    Arriving(Box<Arrival<F>>),
    Running(Box<tls::Task<F>>),
}

/// The transport of a connection that `listener` accepted.
pub(super) fn driven(
    core: Arc<ConnCore>,
    listener: Listener,
    framing: impl Framing,
) -> Box<dyn Driven> {
    Box::new(Secure::Arriving(Arrival::new(core, listener, framing)))
}

/// A connection that waits for its client, or for a place.
pub(super) struct Arrival<F> {
    core: Arc<ConnCore>,
    listener: Listener,
    /// That of its packets, until its task takes it.
    framing: Option<F>,
    accepted: Instant,
    /// The socket may hold more than at the last look. The bytes stay in it:
    /// only the poll says that others have come.
    look: bool,
    /// A whole record has come, and it asked for a place.
    heard: bool,
    /// The client has ended its side: no handshake can complete.
    left: bool,
    /// An edge that asks for reads up to EAGAIN (`Driven::readable`).
    must_drain: bool,
}

impl<F: Framing> Arrival<F> {
    fn new(core: Arc<ConnCore>, listener: Listener, framing: F) -> Box<Self> {
        Box::new(Self {
            core,
            listener,
            framing: Some(framing),
            accepted: Instant::now(),
            look: true,
            heard: false,
            left: false,
            must_drain: false,
        })
    }

    /// One look at the socket, if it may hold more, then the wait it leaves;
    /// none once the connection has a place. A client whose time is over is
    /// looked at once more: this thread may be late, not the client.
    fn wait(&mut self, scratch: &mut ReactorScratch) -> Result<Option<Turn>, &'static str> {
        #[cfg(test)]
        let held = self.core.input_held.load(Ordering::SeqCst);
        #[cfg(not(test))]
        let held = false;
        let time = self.listener.handshake_timeout;
        let deadline = match self.core.stage.get() {
            SILENT => self.accepted + time / LATE_PART,
            _ => self.accepted + time,
        };
        let over = !self.heard && Instant::now() >= deadline;
        if (self.look || over) && !held {
            self.look = false;
            match self.core.first_bytes(&mut scratch.read_buf[..RECORD]) {
                Ok([]) => return Err("tls_handshake_eof"),
                Ok(bytes) if !self.heard && is_heard(bytes) => {
                    self.heard = true;
                    self.listener.places.ask(&self.core);
                }
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) if retryable(&error) => self.look = true,
                Err(_) => return Err("tls_read_io"),
            }
        }
        let deadline = match self.core.stage.get() {
            PLACED => return Ok(None),
            TAKEN => return Err("connection_limit"),
            _ if self.left => return Err("tls_handshake_eof"),
            // The broker's turn, to give it a place.
            _ if self.heard => None,
            SILENT if over => {
                self.listener.places.is_late(&self.core);
                // It leaves more room to the others.
                self.core.wake.wake();
                Some(self.accepted + time)
            }
            _ if over => return Err("tls_handshake_deadline"),
            _ => Some(deadline),
        };
        Ok(Some(Turn {
            progress: self.look && !held,
            deadline,
            settled: false,
        }))
    }

    /// The handshake of this connection, which has a place: its time counts
    /// from now.
    fn start(&mut self) -> Result<tls::Task<F>, &'static str> {
        let framing = self.framing.take().ok_or("tls_handshake_state")?;
        let listener = &self.listener;
        let mut state = rustls::ServerConnection::new(Arc::clone(&listener.config))
            .map_err(|_| "tls_handshake_state")?;
        state.set_buffer_limit(Some(crate::security::TLS_BUFFER_BYTES));
        Ok(tls::Task {
            core: Arc::clone(&self.core),
            state,
            framing,
            clock: Arc::clone(&listener.clock),
            policy: listener.policy.clone(),
            min_version: listener.min_version,
            stalled: None,
            machine: tls::Machine::new()
                .with_handshake_timeout(listener.handshake_timeout)
                .with_partial_timeout(listener.limits.partial_packet)
                .with_place(Place(Arc::clone(&listener.places)), self.must_drain),
            #[cfg(feature = "test-hooks")]
            trace: listener.trace.clone(),
        })
    }
}

impl<F: Framing> Driven for Secure<F> {
    fn descriptor(&self) -> RawFd {
        match self {
            Self::Arriving(arrival) => std::os::fd::AsRawFd::as_raw_fd(&arrival.core.stream),
            Self::Running(task) => task.descriptor(),
        }
    }

    fn readable(&mut self, must_drain: bool) {
        match self {
            Self::Arriving(arrival) => {
                arrival.look = true;
                arrival.must_drain |= must_drain;
            }
            Self::Running(task) => task.readable(must_drain),
        }
    }

    fn input_closed(&mut self) {
        match self {
            Self::Arriving(arrival) => {
                arrival.left = true;
                arrival.core.input_closed.store(true, Ordering::Relaxed);
            }
            Self::Running(task) => task.input_closed(),
        }
    }

    // As `tls::Task`.
    fn wants_priority_events(&self) -> bool {
        match self {
            Self::Arriving(_) => super::SHORT_RESTS_SUPPORTED,
            Self::Running(task) => task.wants_priority_events(),
        }
    }

    fn turn(&mut self, scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
        let arrival = match self {
            Self::Running(task) => return task.turn(scratch),
            Self::Arriving(arrival) => arrival,
        };
        if arrival.core.is_cancelled() {
            return Err("cancelled");
        }
        if let Some(turn) = arrival.wait(scratch)? {
            return Ok(turn);
        }
        *self = Self::Running(Box::new(arrival.start()?));
        Ok(Turn {
            progress: true,
            deadline: None,
            settled: false,
        })
    }

    #[cfg(test)]
    fn finish_hold(&self) -> Option<super::FinishHold> {
        match self {
            Self::Arriving(arrival) => arrival.core.finish_hold.lock().ok()?.take(),
            Self::Running(task) => task.finish_hold(),
        }
    }

    fn finish(self: Box<Self>, code: &'static str) {
        match *self {
            Self::Arriving(arrival) => {
                arrival.listener.places.leave(&arrival.core);
                arrival.core.stop(code);
                arrival.core.finish_task(None, code, []);
            }
            Self::Running(task) => task.finish(code),
        }
    }
}

#[cfg(all(loom, test))]
#[path = "arrival_loom_tests.rs"]
mod loom_tests;
#[cfg(test)]
#[path = "arrival_tests.rs"]
pub(super) mod tests;
