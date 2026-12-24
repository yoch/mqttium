//! What a connection holds of the packets that arrive, as the `room` counts
//! it. Its transport counts what it reads; the core gives back what it has
//! admitted, and says when only the client can free the rest.
//!
//! Each byte is in one of two counts, and each count has one owner:
//!
//! - `Held::read`, the bytes that are of no whole packet yet. Nobody adds to it
//!   nor takes from it: `ConnCore::count_input` measures it at the end of each
//!   turn. They are those of the packet in progress (`Parser::coming`), and
//!   those behind it that the transport holds: on plain TCP what its last read
//!   has left (`Leftover`), on TLS the plaintext that rustls says it has
//!   (`tls::held`).
//! - `Held::whole`, the packets that the core has not admitted. `Allowance::ends`
//!   adds each packet that the parser gives, and `ConnCore::settle_input` takes
//!   it away.
//!
//! So it does not matter which way the parser took a packet: as its bytes came,
//! or in one look when it was whole in what was read, on plain TCP, or in one
//! TLS record (`Source::ahead`, `Source::pass`). None of them counts anything.

use super::room::{ConnectPart, Held, Holder, OWN, Room, Verdict};
use super::{ConnCore, Incoming, Parser, READ_BUFFER, StalledState, TURN_BYTES, epoch_mark};
use crate::codec;
use crate::sync::{AtomicBool, AtomicU32, AtomicU64, Mutex, Ordering};
use std::sync::Arc;
use std::sync::atomic::AtomicU8;
use std::time::Instant;

/// The bytes that follow the fixed header of a packet that counts nowhere and
/// never waits, at most: a PINGREQ, an acknowledgement without a property, a
/// DISCONNECT with its Session Expiry Interval.
const SHORT: usize = 7;
/// The longest of them, whole.
const SHORT_PACKET: usize = SHORT + 2;

/// The bytes of a packet that counts, from those after its fixed header.
pub(crate) fn counted(remaining: usize) -> Option<usize> {
    (remaining > SHORT).then(|| codec::wire_size(remaining))
}

/// The bytes of a CONNECT that are in those of its own of its connection.
pub(crate) fn connect_own(remaining: usize) -> usize {
    codec::wire_size(remaining).min(OWN)
}

fn is_pubrel(first: u8) -> bool {
    first >> 4 == 6
}

/// The end of a connection whose room others need.
pub(super) const ROOM_NEEDED: &str = "packet_room_needed";
/// That of a connection whose CONNECT finds no room (`room::Connects`).
const NO_CONNECT_ROOM: &str = "connect_room_full";

/// What the client must do before the core takes more of its packets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Owes {
    /// Nothing: they wait for the broker, or do not wait.
    Nothing = 0,
    /// Send a PUBREL.
    Pubrel = 1,
    /// Read its answers.
    Reading = 2,
}

/// The verdicts of the room that the transport has not read yet.
const FIRST: u8 = 1;
const OVER: u8 = 2;

/// The parts of `Held`, and what the room tells the transport.
pub(super) struct Intake {
    /// `None`: nothing is counted (tests).
    room: Option<Arc<Room<ConnCore>>>,
    /// Written by the transport alone.
    read: AtomicU32,
    came: AtomicU64,
    /// Written by the room, and cleared by the transport.
    given: AtomicU32,
    /// The transport adds to it and the core takes from it.
    whole: AtomicU32,
    /// What its client owes (`Owes`, two bits), below the instant from which it
    /// does (`epoch_mark`). Written by the core alone.
    owes: AtomicU64,
    /// The next packet waits for room. Written by the transport alone.
    in_line: AtomicBool,
    /// The core has opened its session.
    open: AtomicBool,
    /// What its CONNECT has beside `whole`, once it is whole and until then.
    connect: Mutex<Option<ConnectPart>>,
    /// The core has dropped the connection, and all that it had of it.
    dropped: AtomicBool,
    followed: AtomicBool,
    told: AtomicU8,
}

impl Intake {
    pub(super) fn new(room: Option<Arc<Room<ConnCore>>>) -> Self {
        Self {
            room,
            read: AtomicU32::new(0),
            came: AtomicU64::new(0),
            given: AtomicU32::new(0),
            whole: AtomicU32::new(0),
            owes: AtomicU64::new(0),
            in_line: AtomicBool::new(false),
            open: AtomicBool::new(false),
            connect: Mutex::new(None),
            dropped: AtomicBool::new(false),
            followed: AtomicBool::new(false),
            told: AtomicU8::new(0),
        }
    }

    /// Notes whether the next packet waits for room, and returns whether that
    /// has changed.
    #[inline]
    pub(super) fn in_line(&self, waits: bool) -> bool {
        let changed = self.in_line.load(Ordering::Relaxed) != waits;
        if changed {
            self.in_line.store(waits, Ordering::Relaxed);
        }
        changed
    }

    /// Since when the client owes something (`epoch_mark`), if it does and does
    /// not wait for room.
    pub(super) fn waits_for_peer(&self) -> Option<u64> {
        let owes = self.owes.load(Ordering::Relaxed);
        (owes != 0 && !self.in_line.load(Ordering::Relaxed)).then_some(owes >> 2)
    }

    #[inline]
    fn owes(&self, owed: Owes) -> bool {
        self.owes.load(Ordering::Relaxed) & 3 == owed as u64
    }

    fn whole(&self) -> usize {
        if self.dropped.load(Ordering::Relaxed) {
            return 0;
        }
        self.whole.load(Ordering::Relaxed) as usize
    }
}

impl Holder for ConnCore {
    fn held(&self) -> Held {
        let intake = &self.intake;
        Held {
            read: intake.read.load(Ordering::Relaxed) as usize,
            room: intake.given.load(Ordering::Relaxed) as usize,
            whole: intake.whole(),
            stuck: !intake.owes(Owes::Nothing),
            came: intake.came.load(Ordering::Relaxed),
        }
    }

    fn give(&self, length: usize) {
        self.intake.given.store(length as u32, Ordering::Relaxed);
    }

    fn followed(&self) -> &AtomicBool {
        &self.intake.followed
    }

    fn tell(&self, verdict: Verdict) {
        let told = match verdict {
            Verdict::HasRoom => 0,
            Verdict::First => FIRST,
            Verdict::Over => OVER,
        };
        self.intake.told.fetch_or(told, Ordering::Relaxed);
        self.link.notify();
    }
}

/// What a transport remembers of its packets between two turns.
#[derive(Default)]
pub(super) struct Reading {
    /// `Held::came`, without the packet in progress.
    came: u64,
    /// The next packet waits for room: nothing is read.
    waits: bool,
    /// Its session is open. Before, what comes behind its CONNECT has the bytes
    /// that are its own, and waits for that instead of asking for room.
    open: bool,
    /// The CONNECT, that is the first packet, has ended.
    connected: bool,
    /// What the CONNECT has beyond the bytes of its own while it arrives.
    connect: Option<ConnectPart>,
    /// When the first of those that wait looks at the room again.
    pub(super) looks_at: Option<Instant>,
}

impl Reading {
    pub(super) fn waits(&self) -> bool {
        self.waits
    }
}

/// The packet that arrives.
#[derive(Default)]
pub(super) struct Coming {
    /// Its bytes that have arrived.
    pub(super) arrived: usize,
    /// All of them, once its header tells.
    pub(super) length: usize,
    /// The memory that they take.
    pub(super) memory: usize,
    /// Those that have arrived count for the time of its client (`Held::came`).
    pub(super) counts: bool,
}

/// Whether a turn reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Reads {
    On,
    /// It waits for room.
    Not,
    /// Others need the room that the connection holds: it ends.
    Over,
}

/// What a turn may read, and what it has read.
#[derive(Clone, Copy)]
pub(super) struct Allowance {
    /// The bytes that it may still take from its socket: `TURN_BYTES` in all at
    /// most.
    pub(super) left: usize,
    /// Those that it has taken.
    pub(super) taken: usize,
    /// The longest packet that has room.
    fits: usize,
    /// What is left to the connection outside the room.
    own: usize,
    /// The next packet is a CONNECT, which takes its room as it comes.
    connect: bool,
    /// The bytes of the CONNECT that has ended.
    connected: Option<usize>,
    /// The packet that needs room, and whether it is a PUBREL.
    asks: Option<(usize, bool)>,
    /// The bytes of the packets that have ended and count.
    whole: usize,
    came: u64,
}

impl Allowance {
    /// The turn takes `count` bytes from its socket.
    pub(super) fn takes(&mut self, count: usize) {
        self.left = self.left.saturating_sub(count);
        self.taken += count;
    }

    /// The turn reads no more, though its socket may hold more.
    pub(super) fn is_spent(&self) -> bool {
        self.left == 0
    }

    /// How much of its body the packet of `header` has room for, `arrived` bytes
    /// of it having been read, but not all: a CONNECT takes memory as it comes.
    /// `None`: it needs room, and the turn reads no more. It asks only once it
    /// has filled what is left to its connection: a header alone takes no room
    /// from the others.
    pub(super) fn room_for(&mut self, header: codec::Header, arrived: usize) -> Option<usize> {
        if self.connect {
            return Some(0);
        }
        let length = counted(header.remaining).unwrap_or_default();
        if length <= self.fits {
            return Some(header.remaining);
        }
        if arrived < self.own {
            self.left = self.left.min(self.own - arrived);
            return Some(header.remaining.min(self.own));
        }
        self.asks = Some((length, is_pubrel(header.first)));
        self.left = 0;
        None
    }

    /// A packet has ended. One that does not go `to_core` is an
    /// acknowledgement for a delivery shard, whose own credit bounds it.
    pub(super) fn ends(&mut self, packet: &Incoming, to_core: bool) {
        let Incoming::Packet { first, body, .. } = packet else {
            return;
        };
        if std::mem::take(&mut self.connect) {
            self.connected = Some(codec::wire_size(body.len()));
            self.whole = connect_own(body.len());
            self.own = OWN - self.whole;
        } else if let Some(length) = counted(body.len()) {
            if to_core {
                self.whole += length;
                self.own = self.own.saturating_sub(length);
            }
            if !is_pubrel(*first) {
                self.came += length as u64;
            }
        }
        self.fits = self.own;
    }
}

impl ConnCore {
    /// Before a turn that may read: what the room has told since the last one.
    pub(super) fn reads(self: &Arc<Self>, reading: &mut Reading) -> Reads {
        let intake = &self.intake;
        let mut told = 0;
        if intake.told.load(Ordering::Relaxed) != 0 {
            told = intake.told.swap(0, Ordering::Relaxed);
        }
        if told & OVER != 0 {
            return Reads::Over;
        }
        if !reading.open && intake.open.load(Ordering::Acquire) {
            (reading.open, reading.waits) = (true, false);
        }
        if !reading.waits {
            return Reads::On;
        }
        if intake.given.load(Ordering::Relaxed) != 0 {
            (reading.waits, reading.looks_at) = (false, None);
            return Reads::On;
        }
        let now = Instant::now();
        if (told & FIRST != 0 || reading.looks_at.is_some_and(|at| at <= now))
            && let Some(room) = &intake.room
        {
            reading.looks_at = room.look_at(self, now);
        }
        Reads::Not
    }

    /// What the turn may read. While the room is short, and before the session
    /// is open, no more than what is left to the connection, but always enough
    /// to know the next packet.
    pub(super) fn allowance(&self, parser: &Parser) -> Allowance {
        let intake = &self.intake;
        let mut allowed = Allowance {
            left: TURN_BYTES,
            taken: 0,
            fits: usize::MAX,
            own: usize::MAX,
            connect: false,
            connected: None,
            asks: None,
            whole: 0,
            came: 0,
        };
        if let Some(room) = &intake.room {
            let read = intake.read.load(Ordering::Relaxed) as usize;
            let given = intake.given.load(Ordering::Relaxed) as usize;
            allowed.own = OWN.saturating_sub(intake.whole());
            allowed.fits = allowed.own.max(given);
            let packet = given.saturating_sub(read);
            let reading = &parser.reading;
            allowed.connect = !(reading.open || reading.connected);
            let left = if allowed.connect {
                // Its rest, and what may come behind it.
                let Coming {
                    arrived, length, ..
                } = parser.coming();
                (length + OWN.saturating_sub(length).max(SHORT_PACKET)).max(OWN) - arrived
            } else if reading.open && !room.is_short() {
                packet + READ_BUFFER
            } else if packet > 0 {
                packet
            } else {
                allowed.own.max(SHORT_PACKET).saturating_sub(read)
            };
            allowed.left = left.min(TURN_BYTES);
        }
        allowed
    }

    /// After that turn, before the core can take what it has read: counts it,
    /// `buffered` bytes of which wait behind the packet in progress, and asks
    /// for the room of that packet. Whether it has just been given.
    pub(super) fn count_input(
        self: &Arc<Self>,
        parser: &mut Parser,
        buffered: usize,
        allowed: Allowance,
    ) -> Result<bool, &'static str> {
        let intake = &self.intake;
        let Some(room) = &intake.room else {
            return Ok(false);
        };
        let Coming {
            arrived,
            memory,
            counts,
            ..
        } = parser.coming();
        let reading = &mut parser.reading;
        let connect = if allowed.connect {
            memory
        } else {
            allowed.connected.unwrap_or_default()
        };
        if connect > OWN {
            let part = reading.connect.get_or_insert_with(|| room.connect_part());
            if !part.grow(connect - OWN) {
                return Err(NO_CONNECT_ROOM);
            }
        }
        if allowed.connected.is_some() {
            reading.connected = true;
            *intake.connect.lock().expect("connect lock") = reading.connect.take();
        }
        let partial = if allowed.connect {
            arrived.min(OWN)
        } else {
            arrived
        };
        let read = partial + buffered;
        reading.came += allowed.came;
        let counts = counts && !allowed.connect;
        let came = reading.came + if counts { partial as u64 } else { 0 };
        // What may be a packet that counts nowhere does not count either.
        let read = if read > SHORT_PACKET { read as u32 } else { 0 };
        // The packet that was given room has ended, or was dropped.
        let given = intake.given.load(Ordering::Relaxed);
        let ended = given != 0 && (allowed.came != 0 || allowed.whole != 0 || partial == 0);
        let change = |core: &Self| {
            let intake = &core.intake;
            intake.read.store(read, Ordering::Relaxed);
            intake.came.store(came, Ordering::Relaxed);
            if ended {
                intake.given.store(0, Ordering::Relaxed);
            }
            if allowed.whole != 0 {
                (intake.whole).fetch_add(allowed.whole as u32, Ordering::Relaxed);
            }
        };
        reading.waits = allowed.asks.is_some();
        if let Some((length, pubrel)) = allowed.asks.filter(|_| reading.open) {
            let has_room = room.ask(self, length, pubrel, Instant::now(), change);
            reading.waits = !has_room;
            return Ok(has_room);
        }
        if ended
            || allowed.whole != 0
            || read != intake.read.load(Ordering::Relaxed)
            || came != intake.came.load(Ordering::Relaxed)
        {
            room.settle(self, Instant::now, change);
        }
        Ok(false)
    }

    /// Others need the room that the connection holds: its input ends. What it
    /// sent before is taken as at any end of an input, unless that waits for
    /// its client: the connection then ends at once.
    pub(super) fn end_input_for_room(
        self: &Arc<Self>,
        parser: &mut Parser,
        batch: &mut Vec<Incoming>,
        stalled: &mut Option<Box<StalledState>>,
        failure: &'static str,
    ) -> Result<bool, &'static str> {
        if !self.intake.owes(Owes::Nothing) {
            return Err(ROOM_NEEDED);
        }
        batch.clear();
        batch.extend(parser.end(ROOM_NEEDED));
        if let Some(stalled) = stalled {
            stalled.unpaid_ack = None;
        }
        let allowed = self.allowance(parser);
        self.count_input(parser, 0, allowed)?;
        self.push_incoming_batch(batch, stalled, None)?;
        self.enter_input_end(failure)?;
        Ok(true)
    }

    /// The transport reads no more: it holds nothing.
    pub(super) fn end_reading(self: &Arc<Self>, reading: &mut Reading) {
        (reading.waits, reading.looks_at) = (false, None);
        reading.connect = None;
        if let Some(room) = &self.intake.room {
            room.leave(self, Instant::now(), |core| {
                core.intake.read.store(0, Ordering::Relaxed);
                core.intake.given.store(0, Ordering::Relaxed);
            });
        }
    }

    /// Whether the core gives back what it admits (`settle_input`).
    pub(super) fn counts_input(&self) -> bool {
        self.intake.room.is_some()
    }

    /// The core has admitted, or dropped, `bytes` of the packets of the
    /// connection, whose client owes that.
    #[inline]
    pub(super) fn settle_input(self: &Arc<Self>, bytes: u32, owed: Owes) {
        let intake = &self.intake;
        if bytes == 0 && intake.owes(owed) {
            return;
        }
        if let Some(room) = &intake.room {
            room.settle(self, Instant::now, |core| {
                let before = core.intake.whole.fetch_sub(bytes, Ordering::Relaxed);
                debug_assert!(before >= bytes, "more than what has arrived");
                if !core.intake.owes(owed) {
                    let owes = match owed {
                        Owes::Nothing => 0,
                        _ => epoch_mark() << 2 | owed as u64,
                    };
                    core.intake.owes.store(owes, Ordering::Relaxed);
                }
            });
        }
    }

    /// The core has opened the session: the CONNECT holds nothing any more, of
    /// the `own` bytes of the connection either, and what follows it may ask for
    /// room.
    pub(super) fn open_input(self: &Arc<Self>, own: u32) {
        drop(self.take_connect());
        self.settle_input(own, Owes::Nothing);
        self.intake.open.store(true, Ordering::Release);
        self.link.notify();
    }

    fn take_connect(&self) -> Option<ConnectPart> {
        self.intake.connect.lock().expect("connect lock").take()
    }

    /// The core has dropped the connection.
    pub(super) fn drop_input(self: &Arc<Self>) {
        drop(self.take_connect());
        if let Some(room) = &self.intake.room {
            room.settle(self, Instant::now, |core| {
                core.intake.dropped.store(true, Ordering::Relaxed);
            });
        }
    }
}
