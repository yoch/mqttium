//! How the frames are written to the socket, and those that expire before their first byte.

use super::*;

/// The two parts of a frame as they are written. When they are short, `room`
/// joins them: one `send` costs less than a `writev`.
#[inline]
pub(super) fn joined<'a>(
    head: &'a [u8],
    tail: &'a [u8],
    room: &'a mut Vec<u8>,
) -> (&'a [u8], &'a [u8]) {
    const SHORT: usize = 1024;
    if tail.is_empty() || head.len() + tail.len() > SHORT {
        return (head, tail);
    }
    room.clear();
    room.extend_from_slice(head);
    room.extend_from_slice(tail);
    (room, &[])
}

impl ConnCore {
    /// Whether a test made this socket write fail with `Interrupted`.
    #[cfg(test)]
    fn write_interrupted(&self) -> bool {
        let interrupted = self
            .probes
            .interrupted_writes
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        if interrupted && let Some(hook) = self.probes.on_interrupted_write.lock().unwrap().as_ref()
        {
            hook();
        }
        interrupted
    }

    /// What a test makes of this socket write of `head` first: counted,
    /// then interrupted (`interrupt_writes`) or scripted (`script_writes`);
    /// `None` leaves it to the socket.
    #[cfg(test)]
    pub(super) fn test_write(&self, head: &[u8]) -> Option<io::Result<usize>> {
        self.probes.socket_writes.fetch_add(1, Ordering::SeqCst);
        if self.write_interrupted() {
            return Some(Err(io::Error::from(io::ErrorKind::Interrupted)));
        }
        let scripted = self.probes.scripted_writes.lock().unwrap().pop_front()?;
        Some(match scripted {
            ScriptedWrite::AtMost(most) => (&self.stream).write(&head[..most.min(head.len())]),
            ScriptedWrite::WouldBlock => Err(io::Error::from(io::ErrorKind::WouldBlock)),
            ScriptedWrite::Interrupted => Err(io::Error::from(io::ErrorKind::Interrupted)),
        })
    }

    /// The instant from which an attempt that leaves bytes ends the
    /// connection, the peer having last taken one at `advanced`.
    pub(super) fn write_limit(&self, advanced: Instant) -> Instant {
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
    pub(super) fn next_attempt(&self, advanced: Instant, tried: Instant) -> Instant {
        let limit = self.write_limit(advanced);
        let soon = advanced + SOON;
        if tried < soon { soon.min(limit) } else { limit }
    }

    /// The monotonic reading the time of a write is counted on
    /// (`write_limit`); a test may give its readings (`set_write_clock`).
    #[inline]
    pub(super) fn write_now(&self) -> Instant {
        #[cfg(test)]
        {
            let mut readings = self.probes.write_clock.lock().unwrap();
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
    pub(super) fn send_bytes(&self, head: &[u8], tail: &[u8]) -> io::Result<usize> {
        let count = self.write_socket(head, tail)?;
        self.count_sent(count);
        Ok(count)
    }

    /// `send_bytes`, judged.
    #[inline]
    pub(super) fn send(&self, head: &[u8], tail: &[u8]) -> Sent {
        Sent::of(self.send_bytes(head, tail), head.len() + tail.len(), &PLAIN)
    }

    /// `send_bytes` of bytes that others follow at once: the system may keep
    /// them for the same segment (`MSG_MORE`).
    pub(super) fn send_first(&self, head: &[u8]) -> io::Result<usize> {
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
        reactor::note_bytes(count);
    }

    /// One socket write of `head`, then `tail`.
    #[inline]
    pub(super) fn write_socket(&self, head: &[u8], tail: &[u8]) -> io::Result<usize> {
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
}

/// What one `send` did with the bytes that it was given.
pub(super) enum Sent {
    /// All of them left.
    Whole,
    /// So many left, and some remain.
    Part(usize),
    /// A signal interrupted it: nothing left, and the socket's room is unknown.
    /// The next attempt is made at once.
    Interrupted,
    /// The socket takes nothing now.
    Full,
    Failed(&'static str),
}

/// How a transport names the ends of its sends.
pub(super) struct SendCodes {
    pub(super) zero: &'static str,
    pub(super) io: &'static str,
}

pub(super) const PLAIN: SendCodes = SendCodes {
    zero: "write_zero",
    io: "write_io",
};

impl Sent {
    /// `sent`, the result of a send of `given` bytes, at least one.
    #[inline]
    pub(super) fn of(sent: io::Result<usize>, given: usize, codes: &SendCodes) -> Self {
        match sent {
            Ok(count) if count == given => Self::Whole,
            Ok(0) => Self::Failed(codes.zero),
            Ok(count) if count > given => Self::Failed("invalid_write_progress"),
            Ok(count) => Self::Part(count),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => Self::Interrupted,
            Err(error) if retryable(&error) => Self::Full,
            Err(_) => Self::Failed(codes.io),
        }
    }

    /// How many bytes left, of those that did not all leave.
    pub(super) fn count(&self) -> usize {
        match self {
            Self::Part(count) => *count,
            _ => 0,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum WriteFailure {
    /// The message expired, and no byte of it left.
    NotStarted,
    Failed(&'static str),
}

pub(super) fn prepare_expiry(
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
pub(super) fn first_byte_expiry(expiry: WriteExpiry, clock: &BrokerClock) -> Option<Instant> {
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
pub(super) enum Attempt {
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
pub(super) struct Active {
    pub(super) frame: Write,
    pub(super) batch: Vec<Kept>,
    pub(super) offset: usize,
    /// When the peer last took a byte of it; its beginning, before the first.
    pub(super) advanced: Instant,
    /// Its last attempt; its beginning, before the first.
    pub(super) tried: Instant,
    /// Every byte left in time; only the receipts remain.
    pub(super) written: bool,
}

impl Active {
    pub(super) fn new(frame: Write) -> Self {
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

    /// The frames of `batch`, joined in `bytes`, `offset` of which left.
    #[cold]
    pub(super) fn joined(batch: &mut Vec<Write>, bytes: &[u8], offset: usize) -> Box<Self> {
        let mut active = Self::new(Write {
            correlation: None,
            bytes: FrameBytes::from(bytes.to_vec()),
            payload: None,
            expiry: None,
            report: WriteReport::None,
            live: None,
        });
        active.batch = batch.drain(..).map(Kept::from).collect();
        active.offset = offset;
        Box::new(active)
    }

    /// Moves into `reports`, in order, the receipts of the frames of this
    /// write whose every byte left: they were written, whatever happens to
    /// the rest (SO3). For a coalesced batch the frames left are the
    /// unwritten ones; a single frame is retired when its last byte left.
    /// Returns the frames of the write that are left unwritten.
    pub(super) fn retire_written(self, reports: &mut Vec<Report>, left: &mut Left) -> Vec<Kept> {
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
    pub(super) fn frames(&self) -> Vec<String> {
        if self.batch.is_empty() {
            vec![frame_id(self.frame.correlation)]
        } else {
            let batch = self.batch.iter();
            batch.map(|kept| frame_id(kept.correlation)).collect()
        }
    }

    pub(super) fn into_kept(self) -> Vec<Kept> {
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
pub(super) fn write_attempt(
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
        let sent = write(first_part, second_part);
        let attempt = match Sent::of(sent, total - active.offset, &PLAIN) {
            Sent::Whole => {
                active.offset = total;
                return Ok(Attempt::Done);
            }
            Sent::Part(count) => {
                active.offset += count;
                Attempt::Advanced
            }
            Sent::Interrupted => Attempt::Interrupted,
            Sent::Full => Attempt::Blocked,
            Sent::Failed(code) => return Err(WriteFailure::Failed(code)),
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
pub(super) fn write_attempts(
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

/// What a task counts for the watermark (`ConnCore::published_seq`): the
/// frames it took from the output lane, in their order of admission, and
/// the watermark it last published. The frames taken and no longer in
/// progress finished on the wire: written whole, or expired before their
/// first byte, since a frame that fails ends the task.
#[derive(Default)]
pub(crate) struct Watermark {
    pub(super) taken: u64,
    pub(super) published: u64,
}

impl Watermark {
    /// Frames taken from the output lane.
    #[inline]
    pub(crate) fn took(&mut self, frames: usize) {
        self.taken += frames as u64;
    }

    /// The frames that finished, `in_progress` of those taken left out: the
    /// frames in progress follow them.
    #[inline]
    pub(super) fn finished(&self, in_progress: usize) -> u64 {
        self.taken - in_progress as u64
    }

    /// At the end of an output turn: publishes the frames that finished on
    /// the wire, all but `in_progress` of those taken, once the task holds
    /// no receipt (`held`), when that number moved.
    #[inline]
    pub(crate) fn advance(&mut self, core: &ConnCore, in_progress: usize, held: bool) {
        let done = self.finished(in_progress);
        if done != self.published && !held {
            self.published = done;
            core.advance_published_seq(done);
        }
    }
}
