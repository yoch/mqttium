//! What a connection holds of the packets that arrive, as the `room` counts
//! it. Its transport counts what it reads; the core gives back what it has
//! admitted, and says when only the client can free the rest.
//!
//! Each byte is in one of three counts, and each count has one owner:
//!
//! - `Held::read`, the bytes that are of no whole packet yet. Nobody adds to it
//!   nor takes from it: `ConnCore::count_input` measures it at the end of each
//!   turn. They are those of the packet in progress (`Parser::coming`), and
//!   those behind it that the transport holds: on plain TCP what its last read
//!   has left (`Leftover`), on TLS the plaintext that rustls says it has
//!   (`tls::held`), and the buffer of a record that has begun (`tls::Machine`).
//! - `Held::whole`, the packets that the core has not admitted. `Allowance::ends`
//!   adds each packet that the parser gives, and `ConnCore::settle_input` takes
//!   it away. The core adds the places of those that wait behind a publication,
//!   until they leave them;
//! - `Held::unread`, the long answers in the output. The core counts each of
//!   them when it takes its request out of `whole`, until it has left.
//!
//! So it does not matter which way the parser took a packet: as its bytes came,
//! or in one look when it was whole in what was read, on plain TCP, or in one
//! TLS record (`Source::ahead`, `Source::pass`). None of them counts anything.
//!
//! A TLS record opens only whole: until then nobody knows what is in it. One that
//! has begun asks for room as a packet does, in the same line, with two
//! differences: its client gets no new time with that room, since it may hold
//! nothing but PUBRELs; and the room goes back when it has opened, since its
//! plaintext then counts.

use super::room::{ConnectPart, Held, Holder, OWN, Room, Verdict};
use super::{
    ConnCore, Incoming, Parser, READ_BUFFER, StalledState, TURN_BYTES, epoch_mark, retryable,
};
use crate::codec;
use crate::sync::{AtomicBool, AtomicU32, AtomicU64, Mutex, Ordering};
use nix::libc;
use socket2::SockRef;
use std::io;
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
pub(crate) const ROOM_NEEDED: &str = "packet_room_needed";
/// That of a connection whose CONNECT finds no room (`room::Connects`).
const NO_CONNECT_ROOM: &str = "connect_room_full";

/// What must come before the core takes more of the packets of a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Owes {
    /// Nothing that the client does: they wait for the broker, or do not wait.
    Nothing = 0,
    /// A PUBREL of the client.
    Pubrel = 1,
    /// An answer must leave: the client must read if its socket takes no more
    /// (`Intake::refused`).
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
    /// Written by the core alone.
    unread: AtomicU32,
    /// What its client owes (`Owes`, two bits), below the instant from which it
    /// does (`epoch_mark`). Written by the core alone.
    owes: AtomicU64,
    /// The last output turn has left some of a write, and the socket takes no
    /// more until the client reads. Written by the transport alone.
    refused: AtomicBool,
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
            unread: AtomicU32::new(0),
            owes: AtomicU64::new(0),
            refused: AtomicBool::new(false),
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

    /// What the core has of it: `Held::whole` and `Held::unread`.
    fn in_core(&self) -> (usize, usize) {
        if self.dropped.load(Ordering::Relaxed) {
            return (0, 0);
        }
        let of = |bytes: &AtomicU32| bytes.load(Ordering::Relaxed) as usize;
        (of(&self.whole), of(&self.unread))
    }
}

impl Holder for ConnCore {
    fn held(&self) -> Held {
        let intake = &self.intake;
        let (whole, unread) = intake.in_core();
        Held {
            read: intake.read.load(Ordering::Relaxed) as usize,
            room: intake.given.load(Ordering::Relaxed) as usize,
            whole,
            unread,
            stuck: intake.owes(Owes::Pubrel)
                || intake.owes(Owes::Reading) && intake.refused.load(Ordering::Relaxed),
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
    /// The room given, or asked for, is that of a TLS record.
    record: bool,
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

/// What needs room, and how much.
#[derive(Clone, Copy)]
struct Need {
    length: usize,
    what: What,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum What {
    Packet,
    Pubrel,
    /// A TLS record that has begun.
    Record,
}

/// What a transport holds behind the packet in progress.
#[derive(Clone, Copy, Default)]
pub(super) struct Behind {
    /// The memory of it: all that was read at once, until its last byte is
    /// taken.
    pub(super) held: usize,
    /// The bytes that have come of a TLS record that is not whole.
    pub(super) record: usize,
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
    asks: Option<Need>,
    /// What a packet that asks needs besides its length, for the records that
    /// bring its rest. 0 on plain TCP.
    pub(super) records: usize,
    /// The room given to a TLS record that has not opened, if it is one's.
    record: Option<usize>,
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
        let what = if is_pubrel(header.first) {
            What::Pubrel
        } else {
            What::Packet
        };
        let length = length + self.records;
        self.asks = Some(Need { length, what });
        self.left = 0;
        None
    }

    /// Whether a TLS record that has begun has room to be read to its end: its
    /// `length` is that of the packet in progress as far as it has come, and the
    /// memory of the record until it opens. If not, it asks for that, and the turn
    /// reads no more. That of a CONNECT takes it as the CONNECT does.
    pub(super) fn room_for_record(&mut self, length: usize) -> bool {
        if self.connect || length <= self.fits.max(self.record.unwrap_or_default()) {
            return true;
        }
        let what = What::Record;
        self.asks = Some(Need { length, what });
        self.left = 0;
        false
    }

    /// A TLS record has opened: what was given for it does not serve the next.
    pub(super) fn record_opens(&mut self) {
        self.record = None;
    }

    /// Whether something needs room, and the turn reads nothing more.
    pub(super) fn asks_room(&self) -> bool {
        self.asks.is_some()
    }

    pub(super) fn ends(&mut self, packet: &Incoming) {
        let Incoming::Packet { first, body, .. } = packet else {
            return;
        };
        if std::mem::take(&mut self.connect) {
            self.connected = Some(codec::wire_size(body.len()));
            self.whole = connect_own(body.len());
            self.own = OWN - self.whole;
        } else if let Some(length) = counted(body.len()) {
            self.whole += length;
            self.own = self.own.saturating_sub(length);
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
            records: 0,
            record: None,
            whole: 0,
            came: 0,
        };
        if let Some(room) = &intake.room {
            let read = intake.read.load(Ordering::Relaxed) as usize;
            let given = intake.given.load(Ordering::Relaxed) as usize;
            let (whole, unread) = intake.in_core();
            allowed.own = OWN.saturating_sub(whole + unread);
            let reading = &parser.reading;
            allowed.fits = allowed.own;
            if reading.record {
                allowed.record = Some(given);
            } else {
                allowed.fits = allowed.own.max(given);
            }
            let packet = given.saturating_sub(read);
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
    /// with what is `behind` the packet in progress, and asks for the room that
    /// this one needs, or the record that brings more. Whether it has just been
    /// given.
    pub(super) fn count_input(
        self: &Arc<Self>,
        parser: &mut Parser,
        behind: Behind,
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
        let input_ended = parser.input_ended();
        let reading = &mut parser.reading;
        let (connect, read) = if allowed.connect {
            // Nothing opened is behind a CONNECT that is not whole.
            (memory + behind.held, arrived.min(OWN))
        } else {
            (allowed.connected.unwrap_or_default(), arrived + behind.held)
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
        reading.came += allowed.came;
        // Those of a record count as they come. Once it is open, only what does
        // among its packets.
        let came = if allowed.connect {
            0
        } else {
            behind.record + if counts { arrived } else { 0 }
        };
        let came = reading.came + came as u64;
        // What may be a packet that counts nowhere does not count either.
        let read = if read > SHORT_PACKET { read as u32 } else { 0 };
        // The packet that was given room has ended, or was dropped; or the
        // record has opened.
        let packet_ended = if reading.record {
            allowed.record.is_none()
        } else {
            allowed.came != 0 || allowed.whole != 0 || arrived == 0
        };
        let ended = packet_ended && intake.given.load(Ordering::Relaxed) != 0;
        let change = |core: &Self| {
            let intake = &core.intake;
            intake.read.store(read, Ordering::Relaxed);
            intake.came.store(came, Ordering::Relaxed);
            // It may have been given room since the line above.
            if packet_ended {
                intake.given.store(0, Ordering::Relaxed);
            }
            if allowed.whole != 0 {
                (intake.whole).fetch_add(allowed.whole as u32, Ordering::Relaxed);
            }
        };
        let waited = std::mem::replace(&mut reading.waits, allowed.asks.is_some());
        if let Some(Need { length, what }) = allowed.asks.filter(|_| reading.open) {
            reading.record = what == What::Record;
            let new_time = what == What::Packet;
            let has_room = room.ask(self, length, !new_time, Instant::now(), change);
            reading.waits = !has_room;
            return Ok(has_room);
        }
        if waited && input_ended {
            reading.looks_at = None;
            room.wait_no_more(self, Instant::now(), change);
        } else if ended
            || allowed.whole != 0
            || read != intake.read.load(Ordering::Relaxed)
            || came != intake.came.load(Ordering::Relaxed)
        {
            room.settle(self, Instant::now, change);
        }
        Ok(false)
    }

    /// Others need the room that the connection holds: its input ends. What it
    /// sent before is taken as at any end of an input, which never waits for its
    /// client then (`Runtime::end_at_limit`). The connection ends at once if any
    /// of that waits for its client already, or if its input has ended.
    pub(super) fn end_input_for_room(
        self: &Arc<Self>,
        parser: &mut Parser,
        batch: &mut Vec<Incoming>,
        stalled: &mut Option<Box<StalledState>>,
        failure: &'static str,
    ) -> Result<bool, &'static str> {
        // Before the end that the coordinator reads, or that of the transport.
        self.ended_for_room.store(true, Ordering::Relaxed);
        if parser.input_ended() || self.held().waits_for_client() {
            return Err(ROOM_NEEDED);
        }
        self.end_input(parser, batch, stalled, ROOM_NEEDED, failure)
    }

    /// While the transport waits for room, its client having ended its input:
    /// ends that input if the packet in progress can never be whole. What the
    /// socket has is then all that comes, and with the bytes that the transport
    /// has in its hands (`held`) it is less than the packet lacks, or less than
    /// the `rest` of the TLS record that has begun. Whether it has ended.
    ///
    /// Otherwise what the socket has is read once there is room: the last of it
    /// may be a DISCONNECT, which takes the Will of the client back.
    pub(super) fn end_input_cut_short(
        self: &Arc<Self>,
        parser: &mut Parser,
        batch: &mut Vec<Incoming>,
        stalled: &mut Option<Box<StalledState>>,
        (held, rest): (usize, usize),
        failure: &'static str,
    ) -> Result<bool, &'static str> {
        let Coming {
            arrived, length, ..
        } = parser.coming();
        let lacks = length.saturating_sub(arrived + held).max(rest);
        // An acknowledgement that waits for credit comes before that end.
        if lacks == 0 || stalled.is_some() {
            return Ok(false);
        }
        match self.has_less_than(lacks) {
            Ok(false) => Ok(false),
            Ok(true) => self.end_input(parser, batch, stalled, "truncated_packet", failure),
            Err(error) if retryable(&error) || error.kind() == io::ErrorKind::OutOfMemory => {
                Ok(false)
            }
            // The socket tells its error only once it has no byte.
            Err(_) => Err(failure),
        }
    }

    /// Whether the socket has less than `count` bytes. They stay there, and are
    /// not copied: Linux counts them without a write to the memory given, which
    /// takes no page then.
    fn has_less_than(&self, count: usize) -> io::Result<bool> {
        let mut space = Vec::<u8>::new();
        space.try_reserve_exact(count)?;
        let flags = libc::MSG_PEEK | libc::MSG_TRUNC;
        let space = &mut space.spare_capacity_mut()[..count];
        let found = SockRef::from(&self.stream).recv_with_flags(space, flags)?;
        Ok(found < count)
    }

    /// The input has ended for `code`, behind what was read of it.
    fn end_input(
        self: &Arc<Self>,
        parser: &mut Parser,
        batch: &mut Vec<Incoming>,
        stalled: &mut Option<Box<StalledState>>,
        code: &'static str,
        failure: &'static str,
    ) -> Result<bool, &'static str> {
        batch.clear();
        batch.extend(parser.end(code));
        let allowed = self.allowance(parser);
        self.count_input(parser, Behind::default(), allowed)?;
        self.push_incoming_batch(batch, stalled)?;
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

    /// At the end of an output turn: whether it `leaves` some of a write. For a
    /// client that reads there is nothing to note.
    #[inline]
    pub(super) fn note_output(self: &Arc<Self>, leaves: bool) {
        let intake = &self.intake;
        if intake.refused.load(Ordering::Relaxed) != leaves
            && let Some(room) = &intake.room
        {
            room.settle(self, Instant::now, |core| {
                core.intake.refused.store(leaves, Ordering::Relaxed);
            });
        }
    }

    /// Whether the core gives back what it admits (`settle_input`).
    pub(super) fn counts_input(&self) -> bool {
        self.intake.room.is_some()
    }

    /// The core has admitted, or dropped, `bytes` of the packets of the
    /// connection, whose client owes that.
    pub(super) fn settle_input(self: &Arc<Self>, bytes: u32, owed: Owes) {
        let unread = self.intake.unread.load(Ordering::Relaxed);
        self.settle_answers(bytes as i32, unread, owed);
    }

    /// `settle_input`, the long answers that have not left having `unread`
    /// bytes. `bytes` is less than 0 when the packets that wait have taken more
    /// for their places than what was admitted gives back.
    #[inline]
    pub(super) fn settle_answers(self: &Arc<Self>, bytes: i32, unread: u32, owed: Owes) {
        let intake = &self.intake;
        if bytes == 0 && intake.owes(owed) && intake.unread.load(Ordering::Relaxed) == unread {
            return;
        }
        if let Some(room) = &intake.room {
            room.settle(self, Instant::now, |core| {
                core.intake.unread.store(unread, Ordering::Relaxed);
                let before = (core.intake.whole).fetch_sub(bytes as u32, Ordering::Relaxed);
                debug_assert!(
                    i64::from(before) >= i64::from(bytes),
                    "more than what has arrived"
                );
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

    /// The transport itself has done what `bytes` of the packets asked for.
    #[cold]
    pub(super) fn settle_own(self: &Arc<Self>, bytes: u32) {
        if let Some(room) = &self.intake.room {
            room.settle(self, Instant::now, |core| {
                core.intake.whole.fetch_sub(bytes, Ordering::Relaxed);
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
