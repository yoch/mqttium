//! An input turn, but for what its transport reads and how: what comes
//! before the first read, the packets, and what follows the last read. Plain
//! TCP (`task.rs`) and TLS (`tls.rs`) have the rest.

use super::intake::{Allowance, Behind, Reads};
use super::*;

/// What a transport has of its input, at both ends of a turn.
pub(super) struct InputSide<'a> {
    pub(super) core: &'a Arc<ConnCore>,
    pub(super) parser: &'a mut Parser,
    /// `Task::read_owed`.
    pub(super) owed: &'a mut bool,
    pub(super) stalled: &'a mut Option<Box<StalledState>>,
    /// The packets of the turn, which the core has at its end.
    pub(super) batch: &'a mut Vec<Incoming>,
    /// The end of the transport for an error of its socket.
    pub(super) failure: &'static str,
}

/// What a turn has done.
#[derive(Clone, Copy, Default)]
pub(super) struct Took {
    /// Something.
    pub(super) moved: bool,
    /// It has read a packet.
    pub(super) heard: bool,
}

impl Took {
    /// The parser has given `packet`, which goes with those of the turn.
    #[inline]
    pub(super) fn packet(
        &mut self,
        packet: Incoming,
        batch: &mut Vec<Incoming>,
        allowed: &mut Allowance,
        traffic: &mut Traffic,
    ) {
        if matches!(packet, Incoming::Packet { .. }) {
            self.heard = true;
            traffic.packets_received += 1;
        }
        allowed.ends(&packet);
        batch.push(packet);
        self.moved = true;
    }
}

/// The output of a connection has failed: what its client sent before counts, a
/// DISCONNECT above all. `turn`, its input turn, is played until nothing moves:
/// a packet may ask for room between two of them.
#[cold]
pub(super) fn read_what_came(mut turn: impl FnMut() -> Result<bool, &'static str>) {
    for _ in 0..BURST {
        if !matches!(turn(), Ok(true)) {
            break;
        }
    }
}

/// Whether a turn reads.
pub(super) enum Opening {
    /// So many packets at most.
    Reads(usize),
    /// It has nothing to read, or the core has no place for more.
    Rests,
    /// The next packet waits for room (`InputSide::cut_short`).
    Waits,
    /// The input has just ended: what the transport holds of it goes.
    Ended,
}

/// Why the reads of a turn stopped.
pub(super) enum Stop {
    /// Nothing more was there, or the turn had its share.
    Rest,
    /// The peer has ended its input, which the transport survives
    /// (`Parser::end`).
    Ended(&'static str),
    Failed(&'static str),
}

impl From<Option<&'static str>> for Stop {
    fn from(code: Option<&'static str>) -> Self {
        match code {
            None => Self::Rest,
            Some(code) if input_end(code) => Self::Ended(code),
            Some(code) => Self::Failed(code),
        }
    }
}

impl InputSide<'_> {
    /// Before the first read. `due`: when what has begun must be whole.
    /// `empty`: the transport holds nothing that it has read.
    #[inline]
    pub(super) fn open(
        self,
        took: &mut Took,
        due: Option<Instant>,
        empty: bool,
    ) -> Result<Opening, &'static str> {
        let reads = self.core.reads(&mut self.parser.reading);
        if reads == Reads::Over {
            *self.owed = false;
            took.moved = self.core.end_input_for_room(
                self.parser,
                self.batch,
                self.stalled,
                self.failure,
            )?;
            return Ok(Opening::Ended);
        }
        if self.parser.input_ended() {
            let probe = std::mem::take(self.owed);
            took.moved = (self.core).ended_input_turn(self.stalled, probe, self.failure)?;
            return Ok(Opening::Rests);
        }
        // What has begun is judged at its deadline only after a read: the
        // rest may be in the socket with no readiness reported to this turn
        // (a poll interrupted by a stop and continue of the process returns
        // no event, and its deadline still runs the task). One read, at the
        // deadline only.
        if !*self.owed && due.is_some_and(|at| at <= Instant::now()) {
            *self.owed = true;
        }
        if !*self.owed && empty && self.stalled.is_none() && self.parser.is_idle() {
            return Ok(Opening::Rests);
        }
        let (moved, all) = self.core.hand_over(self.stalled)?;
        took.moved = moved;
        if !all {
            return Ok(Opening::Rests);
        }
        if reads == Reads::Not {
            return Ok(Opening::Waits);
        }
        self.batch.clear();
        // Bytes this turn takes from the socket are not yet recorded heard,
        // nor their packets in the lane (`Connection::may_have_heard_since`).
        if *self.owed {
            self.core.reading.store(READING, Ordering::SeqCst);
        }
        let places = self.core.incoming_free_slots();
        Ok(Opening::Reads(places.clamp(1, BURST)))
    }

    /// While the next packet waits for room: ends the input if its peer has
    /// ended it and that packet can never be whole
    /// (`ConnCore::end_input_cut_short`). Whether it has.
    #[cold]
    pub(super) fn cut_short(
        self,
        took: &mut Took,
        held: (usize, usize),
    ) -> Result<bool, &'static str> {
        let ended = self.core.input_closed.load(Ordering::Relaxed)
            && self.core.end_input_cut_short(
                self.parser,
                self.batch,
                self.stalled,
                held,
                self.failure,
            )?;
        *self.owed &= !ended;
        took.moved |= ended;
        Ok(ended)
    }

    /// After the last read, which `stop` ended, the transport holding what is
    /// `behind` the packet in progress. Whether the turn has done something.
    #[inline]
    pub(super) fn close(
        self,
        took: Took,
        stop: Stop,
        allowed: Allowance,
        behind: Behind,
    ) -> Result<bool, &'static str> {
        let mut moved = took.moved;
        // The peer has ended its input: that is told behind the packets read
        // before, and the transport goes on writing.
        if let Stop::Ended(code) = stop {
            *self.owed = false;
            self.batch.extend(self.parser.end(code));
            moved = true;
        }
        moved |= (self.core).count_input(self.parser, behind, allowed)?;
        let pushed = if self.batch.is_empty() {
            Ok(true)
        } else {
            self.core.push_incoming_batch(self.batch, self.stalled)
        };
        // What ended the reads prevails over the refusal of what came before.
        if let Stop::Failed(code) = stop {
            return Err(code);
        }
        pushed?;
        if let Stop::Ended(_) = stop {
            self.core.enter_input_end(self.failure)?;
        }
        Ok(moved)
    }
}

impl ConnCore {
    /// The packets of an earlier turn go to the core first. Whether some went,
    /// and whether it has them all.
    #[inline]
    pub(super) fn hand_over(
        &self,
        stalled: &mut Option<Box<StalledState>>,
    ) -> Result<(bool, bool), &'static str> {
        let Some(held) = stalled.as_mut().filter(|st| !st.held.is_empty()) else {
            return Ok((false, true));
        };
        let before = held.held.len();
        let all = self.flush_held_incoming(held)?;
        let moved = held.held.len() < before;
        if held.is_empty() {
            *stalled = None;
        }
        Ok((moved, all))
    }
}
