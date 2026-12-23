//! A TLS connection before its handshake (record 0082). It waits as a
//! socket, without TLS state: first for a whole record of its client, then
//! for one of the places its listener has for handshakes. Each rule of that
//! wait is decided in one place:
//! - how long it waits for its client: `Arrival::wait`;
//! - who has the next place: `Places`, in the order in which the I/O threads
//!   find the records whole;
//! - whether it can still be closed for a newcomer: `Connection::gives_way`.

use super::reactor::{Driven, Turn};
use super::{ConnCore, Connection, ReactorScratch, retryable, tls};
use crate::security::Policy;
use crate::session_time::SessionClock;
use crate::sync::{AtomicU32, Mutex, MutexGuard, Ordering};
use std::collections::VecDeque;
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
/// It has, and waits for a place.
const WAITING: u32 = 1;
/// It has a place, or needs none.
const PLACED: u32 = 2;
/// It is closed for a newcomer.
const GIVING_WAY: u32 = 3;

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
    /// It waited, and has a place.
    fn placed(&self);
}

impl Candidate for ConnCore {
    fn stage(&self) -> &Stage {
        &self.stage
    }

    fn placed(&self) {
        self.link.notify();
    }
}

/// The places a TLS listener has for handshakes
/// (`mqttiumd_tls_max_handshakes`), and the connections that wait for one, in
/// the order in which they asked.
pub(crate) struct Places<C = ConnCore> {
    limit: usize,
    order: Mutex<Order<C>>,
}

struct Order<C> {
    taken: usize,
    waiting: VecDeque<Arc<C>>,
}

impl<C> Places<C> {
    pub(crate) fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            order: Mutex::new(Order {
                taken: 0,
                waiting: VecDeque::new(),
            }),
        })
    }

    fn order(&self) -> MutexGuard<'_, Order<C>> {
        self.order.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The places taken and the connections that wait for one.
    #[cfg(test)]
    pub(crate) fn taken_and_waiting(&self) -> (usize, usize) {
        let order = self.order();
        (order.taken, order.waiting.len())
    }
}

impl<C: Candidate> Places<C> {
    /// A whole record of `silent` has come: it takes a place, or waits for
    /// one behind those that wait. Nothing changes if it gives way already.
    pub(super) fn ask(&self, silent: &Arc<C>) {
        let mut order = self.order();
        if silent.stage().get() != SILENT {
            return;
        }
        // One is free only when nobody waits (`give_back`).
        if order.taken < self.limit {
            order.taken += 1;
            silent.stage().set(PLACED);
        } else {
            order.waiting.push_back(Arc::clone(silent));
            silent.stage().set(WAITING);
        }
    }

    /// A place is free: it goes to the connection that has waited the
    /// longest.
    pub(super) fn give_back(&self) {
        let next = {
            let mut order = self.order();
            let next = order.waiting.pop_front();
            match &next {
                Some(next) => next.stage().set(PLACED),
                None => order.taken -= 1,
            }
            next
        };
        if let Some(next) = next {
            next.placed();
        }
    }

    /// `leaving` ends before its handshake: it waits no more, and gives back
    /// the place it may just have been given.
    pub(super) fn leave(&self, leaving: &Arc<C>) {
        let mut order = self.order();
        match leaving.stage().get() {
            WAITING => order.waiting.retain(|other| !Arc::ptr_eq(other, leaving)),
            PLACED => {
                drop(order);
                self.give_back();
            }
            _ => {}
        }
    }

    /// Whether `silent` still was: it can then have no place any more.
    pub(super) fn give_way(&self, silent: &C) -> bool {
        let _order = self.order();
        let was = silent.stage().get() == SILENT;
        if was {
            silent.stage().set(GIVING_WAY);
        }
        was
    }
}

/// A place taken, given back when the handshake ends, whatever ends it.
pub(super) struct Place(Arc<Places>);

impl Drop for Place {
    fn drop(&mut self) {
        self.0.give_back();
    }
}

impl Connection {
    /// Whether the client of this TLS connection had sent no whole record,
    /// looked at once more: the record may have come unnoticed. It takes no
    /// place then, and the caller closes it.
    pub(crate) fn gives_way(&self, places: &Places) -> bool {
        self.core.stage.get() == SILENT
            && !matches!(self.core.first_bytes(&mut [0; RECORD]), Ok(bytes) if is_heard(bytes))
            && places.give_way(&self.core)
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
    pub handshake_timeout: Duration,
    pub partial_timeout: Duration,
    pub clock: Arc<dyn SessionClock>,
    #[cfg(feature = "test-hooks")]
    pub trace: (crate::writer::Hooks, crate::events::Events),
}

/// The transport of a TLS connection.
pub(super) enum Secure {
    Arriving(Box<Arrival>),
    Running(Box<tls::Task>),
}

/// A connection that waits for its client, or for a place.
pub(super) struct Arrival {
    core: Arc<ConnCore>,
    listener: Listener,
    accepted: Instant,
    /// The socket may hold more than at the last look. The bytes stay in it:
    /// only the poll says that others have come.
    look: bool,
    /// The client has ended its side: no handshake can complete.
    left: bool,
    /// An edge that asks for reads up to EAGAIN (`Driven::readable`).
    must_drain: bool,
}

impl Arrival {
    pub(super) fn new(core: Arc<ConnCore>, listener: Listener) -> Box<Self> {
        Box::new(Self {
            core,
            listener,
            accepted: Instant::now(),
            look: true,
            left: false,
            must_drain: false,
        })
    }

    /// One look at the socket, if it may hold more, then the wait it leaves;
    /// none once the connection has a place.
    fn wait(&mut self, scratch: &mut ReactorScratch) -> Result<Option<Turn>, &'static str> {
        #[cfg(test)]
        let held = self.core.input_held.load(Ordering::SeqCst);
        #[cfg(not(test))]
        let held = false;
        if self.look && !held {
            self.look = false;
            match self.core.first_bytes(&mut scratch.read_buf[..RECORD]) {
                Ok([]) => return Err("tls_handshake_eof"),
                Ok(bytes) if is_heard(bytes) => self.listener.places.ask(&self.core),
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) if retryable(&error) => self.look = true,
                Err(_) => return Err("tls_read_io"),
            }
        }
        let deadline = match self.core.stage.get() {
            PLACED => return Ok(None),
            _ if self.left => return Err("tls_handshake_eof"),
            SILENT => {
                if self.accepted.elapsed() >= self.listener.handshake_timeout {
                    return Err("tls_handshake_deadline");
                }
                Some(self.accepted + self.listener.handshake_timeout)
            }
            // The broker's turn: to give a place, or to close it.
            _ => None,
        };
        Ok(Some(Turn {
            progress: self.look && !held,
            deadline,
            settled: false,
        }))
    }

    /// The handshake of this connection, which has a place: its time counts
    /// from now.
    fn start(&mut self) -> Result<tls::Task, &'static str> {
        let listener = &self.listener;
        let mut state = rustls::ServerConnection::new(Arc::clone(&listener.config))
            .map_err(|_| "tls_handshake_state")?;
        state.set_buffer_limit(Some(crate::security::TLS_BUFFER_BYTES));
        Ok(tls::Task {
            core: Arc::clone(&self.core),
            state,
            clock: Arc::clone(&listener.clock),
            policy: listener.policy.clone(),
            min_version: listener.min_version,
            stalled: None,
            machine: tls::Machine::new()
                .with_handshake_timeout(listener.handshake_timeout)
                .with_partial_timeout(listener.partial_timeout)
                .with_place(Place(Arc::clone(&listener.places)), self.must_drain),
            #[cfg(feature = "test-hooks")]
            trace: listener.trace.clone(),
        })
    }
}

impl Driven for Secure {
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

    fn read_closed(&mut self) {
        if let Self::Arriving(arrival) = self {
            arrival.left = true;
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
mod tests;
