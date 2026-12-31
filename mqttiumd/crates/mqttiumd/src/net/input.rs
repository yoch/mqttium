//! The bytes of a plain socket, and where a parser takes its own.

use super::*;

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

impl ConnCore {
    /// The socket gave `count` more bytes of the peer. They count as they
    /// come, on TLS too: a client that sends a long record slowly is not
    /// silent.
    #[inline]
    pub(super) fn note_received(&self, count: usize) {
        let before = self.received.load(Ordering::Relaxed);
        (self.received).store(before.wrapping_add(count as u64), Ordering::Relaxed);
    }

    /// At the end of a turn: tells the core when the input stops or goes on.
    /// Returns whether the next turn reads the socket, as
    /// `StalledState::input_open` says, unless the next packet of `parser`
    /// waits for room. `holding`: the turn leaves bytes that it has taken and
    /// not framed. `reading` says so last: who finds it clear sees the packets
    /// of the turn in the lane, and the input stopped if some did not go there.
    pub(super) fn note_input(
        &self,
        parser: &Parser,
        stalled: Option<&StalledState>,
        holding: bool,
    ) -> bool {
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
    pub(super) fn input_unread(&self) -> bool {
        !(self.input_changes.load(Ordering::Acquire)).is_multiple_of(2)
    }

    /// Since when at least the peer has its time to take what is written to it.
    /// It has none while the transport leaves unread what it sends, since it may
    /// be blocked there; unless that waits for the peer.
    pub(super) fn peer_reads_since(&self) -> Option<Instant> {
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
    pub(super) fn end_for_room(&self, queued: u64, taken: u64) {
        self.room_taken.store(taken, Ordering::Relaxed);
        self.room_queued.store(queued, Ordering::Release);
        self.link.notify();
    }

    /// At the end of an output turn that has left some of a write, its last
    /// attempt being just made: ends the connection as `end_for_room` asks.
    pub(super) fn give_room(&self) -> Result<(), &'static str> {
        let queued = self.room_queued.load(Ordering::Acquire);
        if self.published_seq.load(Ordering::Relaxed) < queued
            && self.taken() < self.room_taken.load(Ordering::Relaxed)
        {
            return Err("write_room_needed");
        }
        Ok(())
    }

    /// What the system says of the socket, if it does.
    pub(super) fn look(&self) -> Option<unread::Look> {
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
    pub(super) fn peek(&self) -> io::Result<usize> {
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
    pub(super) fn record_read<F: Framing>(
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

    /// The task has just met the end of its peer's input. The edge that
    /// reported the end may have reported a socket error with it, which
    /// raises no further edge: the socket is asked for it now, and one
    /// pending ends the transport as `failure`. The end sets a limit to what
    /// the core waits for (`Connection::input_ended`): its first setting
    /// wakes the core, whatever the lane took (the end may add no item,
    /// after a refused header, or wait behind a full lane).
    pub(crate) fn enter_input_end(&self, failure: &'static str) -> Result<(), &'static str> {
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
    pub(crate) fn ended_input_turn(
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
}

/// Whether a retryable read error proves the socket drained (EAGAIN).
pub(super) fn clears_read_debt(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::WouldBlock
}

pub(super) fn retryable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut | io::ErrorKind::Interrupted
    )
}

/// Where a parser takes its bytes. Zero means none is available now; the
/// end of the stream is an error named by the source.
pub(super) trait Source {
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
pub(super) fn grow_body(
    body: &mut FrameBytes,
    arrived: usize,
    total: usize,
) -> Result<(), &'static str> {
    let room = body.room();
    if arrived < room || room >= total {
        return Ok(());
    }
    body.try_grow(body_room(arrived, total))
        .map_err(|_| "allocation_failed")
}

/// Unread partial-packet tail bytes stashed between reactor turns. All of them
/// are kept until the last one is taken.
pub(super) struct Leftover {
    pub(super) bytes: Vec<u8>,
    pub(super) start: usize,
}

impl Leftover {
    pub(super) fn len(&self) -> usize {
        self.bytes.len() - self.start
    }
}

pub(super) struct ScratchSource<'a> {
    pub(super) core: &'a ConnCore,
    pub(super) leftover: &'a mut Option<Box<Leftover>>,
    pub(super) scratch: &'a mut [u8],
    pub(super) scratch_start: usize,
    pub(super) scratch_end: usize,
    /// A read of this turn returned data but less than it asked for: the
    /// socket held no more at that instant, and the turn reads no more.
    /// Its task reports progress, so the reactor runs it again (`run`,
    /// `Turn::progress`) and that turn's read sees EAGAIN before the task
    /// rests: the task never rests on readiness it has not drained, as
    /// edge-triggered polling requires.
    pub(super) short: bool,
    /// The task owes a read (`Task::read_owed`); without it the source
    /// reads its leftover only and never calls `recv`.
    pub(super) may_read: bool,
    /// What the turn may read. Once it has read all that, the read stays owed
    /// and the turn reports progress: the reactor runs the task again, though
    /// the socket has no new event to give.
    pub(super) allowed: intake::Allowance,
    /// A read of this turn returned EAGAIN: the socket is drained.
    pub(super) drained: bool,
    /// A read of this turn hit `Interrupted` or a one-shot `TimedOut`: read
    /// debt remains owed and the task must retry on the next reactor turn.
    pub(super) retry: bool,
}

impl ScratchSource<'_> {
    /// The bytes read that no packet has taken.
    #[inline]
    pub(super) fn buffered(&self) -> usize {
        let leftover = self.leftover.as_deref();
        leftover.map_or(0, Leftover::len) + self.scratch_end - self.scratch_start
    }

    /// The bytes at hand, which may be changed where they stand.
    #[inline]
    pub(super) fn in_scratch(&mut self) -> &mut [u8] {
        match self.leftover.as_deref_mut() {
            Some(left) => &mut left.bytes[left.start..],
            None => &mut self.scratch[self.scratch_start..self.scratch_end],
        }
    }

    #[inline]
    pub(super) fn refill_scratch(&mut self, partial: bool) -> Result<usize, &'static str> {
        self.scratch_start = 0;
        self.scratch_end = self.read(partial, None)?;
        Ok(self.scratch_end)
    }

    /// One read into the scratch buffer, or into `direct` for a large body,
    /// unless an earlier read of this turn was short or needs a retry, or the
    /// turn has read all that it may.
    #[inline]
    pub(super) fn read(
        &mut self,
        partial: bool,
        direct: Option<&mut [u8]>,
    ) -> Result<usize, &'static str> {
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
pub(super) enum ReadSome {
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
