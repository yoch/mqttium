//! What the coordinating thread and a transport give each other.

use super::*;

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
    pub(super) correlation: Option<(EffectId, ConnectionKey)>,
    pub(super) report: WriteReport,
    pub(super) bytes: usize,
    /// Of a PUBLISH: the bytes of its payload.
    pub(super) payload: Option<usize>,
    pub(super) live: Option<LiveFrame>,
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
    pub(super) fn alone<F: Framing>(frame: Write) -> Option<Self> {
        let before = F::before(&frame)?;
        Some(Self::behind(frame, before))
    }

    /// The packet that stands `before` bytes after the beginning of `frame`.
    #[inline]
    pub(super) fn behind(frame: Write, before: usize) -> Self {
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
    pub(super) fn written(self, reports: &mut Vec<Report>, left: &mut Left, traffic: &mut Traffic) {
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
    pub(super) fn expired(self, left: &mut Left) -> Written {
        self.lost(left, FrameEnd::Expired, |correlation| Written::NotStarted {
            correlation,
        })
    }

    /// The write of the frame failed, or never began.
    pub(super) fn failed(self, code: &'static str, left: &mut Left) -> Written {
        self.lost(left, FrameEnd::Failed { code }, |correlation| {
            Written::Failed { correlation, code }
        })
    }

    pub(super) fn lost(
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
    pub(super) fn published(&self, before: usize) -> Option<usize> {
        let publish = self.bytes.get(before).is_some_and(|first| first >> 4 == 3);
        publish.then(|| self.payload.as_ref().map_or(0, SharedBytes::len))
    }

    #[inline]
    pub(super) fn can_coalesce(&self, limit: usize) -> bool {
        self.expiry.is_none()
            && self.total_len() <= limit
            && self
                .payload
                .as_ref()
                .is_none_or(|p| p.len() <= SEGMENTED_PAYLOAD_THRESHOLD)
    }

    #[inline]
    pub(super) fn append_to_vec(&self, out: &mut Vec<u8>) {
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
    pub(super) fn live(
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

/// One coordinator turn can inspect batches until it encounters backpressure.
/// The producer counts the inspected packets against its input capacity until
/// the coordinator returns the ordered suffix and releases consumed slots.
pub(crate) struct IncomingBatch {
    pub(super) core: Arc<ConnCore>,
    pub(super) taken: usize,
}

impl IncomingBatch {
    pub(crate) fn take(&mut self, out: &mut VecDeque<Incoming>, limit: usize) -> DrainStatus {
        debug_assert!(out.is_empty() && self.taken == 0);
        let status = self.core.drain_incoming(out, limit, true);
        self.taken = out.len();
        status
    }

    #[inline]
    pub(crate) fn finish(&mut self, remaining: &mut VecDeque<Incoming>) {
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

pub(crate) enum Report {
    Written(Written),
    /// `WriteReport::Room`.
    Room(Written),
    Progress(WireProgress),
}

/// State kept only while a transport waits for room.
#[derive(Default)]
pub(crate) struct StalledState {
    pub(crate) held: VecDeque<Incoming>,
    pub(crate) reports: VecDeque<Report>,
    pub(crate) stalled_since: Option<Instant>,
}

/// When the receipts that the core has not taken since `since` are given up.
pub(super) fn given_up_at(since: Instant) -> Instant {
    crate::gaps::judged_at(since, since + RESULT_WAIT)
}

impl StalledState {
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.held.is_empty() && self.reports.is_empty()
    }

    /// The instant at which `ConnCore::flush_reports` gives up the refused
    /// receipts, if some wait.
    #[inline]
    pub(super) fn reports_deadline(&self) -> Option<Instant> {
        if self.reports.is_empty() {
            return None;
        }
        self.stalled_since.map(given_up_at)
    }

    /// Whether the next input turn reaches the parser: no packet waits for
    /// room in the lane towards the core (`ConnCore::consumed` runs the
    /// task) and no acknowledgement for credit (its return runs it).
    #[inline]
    pub(super) fn input_open(&self) -> bool {
        self.held.is_empty()
    }
}
