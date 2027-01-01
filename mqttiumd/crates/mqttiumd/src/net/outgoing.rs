//! The output of a connection: what it takes, in which order, and how far it has got.

use super::*;

/// How far the output of a connection has gone, and its input
/// (`Connection::output_progress`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct OutputProgress {
    /// The frames queued so far, counted in their order of admission.
    pub queued: u64,
    /// Those that finished on the wire, all of them before the others.
    pub written: u64,
    /// The bytes of frames that the peer took so far (`ConnCore::taken`).
    pub taken: u64,
    /// The bytes that the peer sent so far, as the transport read them.
    pub received: u64,
    /// How many times its input has stopped or gone on: odd while the
    /// transport leaves it unread, for want of room towards the core
    /// (`ConnCore::note_input`).
    pub input_changes: u32,
    /// The answers that the client has given to the messages of the exchanges
    /// that its connection runs, while it has all those it was sent and owes
    /// some.
    pub unanswered: Option<u64>,
}

/// What the output of a connection takes. A client has its CONNACK before any
/// other packet (MQTT-3.2.0-1, MQTT-3.14.0-1), and nothing after a DISCONNECT
/// (MQTT-3.14.4-1): who writes has neither to look at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Takes {
    Connack,
    Frames,
    Nothing,
}

pub(super) struct OutgoingState {
    #[cfg(test)]
    pub(super) held: bool,
    pub(super) queue: VecDeque<Write>,
    /// Frames ever admitted, of every producer and every report mode: the
    /// sequence number of the last one (`enqueue`, the only writer).
    pub(super) admitted: u64,
    pub(super) tx_alive: bool,
    pub(super) takes: Takes,
    /// The exchanges at QoS 1 and 2 that the connection runs, if its session
    /// ends with it.
    pub(super) exchanges: Option<Box<window::Exchanges>>,
    /// Saturating count of popped outgoing frames; while `< 3` (CONNACK
    /// handshake / idle phase) an empty queue frees its backing buffer.
    pub(super) sent_seen: u8,
    /// `model-trace`: the holdings of this lock its recorded holders
    /// counted (a section `ol:<n>` of a record).
    #[cfg(feature = "model-trace")]
    pub(super) sections: u64,
}

impl OutgoingState {
    /// Whether the output takes `frame` now, a place apart.
    #[inline]
    pub(super) fn admits(&mut self, frame: &Write) -> bool {
        self.takes == Takes::Frames || self.opens(frame)
    }

    /// The CONNACK opens the output, which has a place: nothing came before it.
    #[cold]
    pub(super) fn opens(&mut self, frame: &Write) -> bool {
        #[cfg(feature = "mutants")]
        if self.takes == Takes::Connack
            && [
                crate::mutant::Mutant::DisconnectBeforeConnack,
                crate::mutant::Mutant::PingreqBeforeConnack,
                crate::mutant::Mutant::RefusedConnectDisconnect,
            ]
            .map(crate::mutant::active)
            .contains(&true)
        {
            return true;
        }
        let opens = self.takes == Takes::Connack && frame.bytes.first() == Some(&0x20);
        if opens {
            self.takes = Takes::Frames;
        }
        opens
    }

    pub(super) fn enqueue(&mut self, frame: Write) {
        // MQTT-3.14.4-1: admit DISCONNECT and seal the FIFO under the same
        // lock for every producer. The socket task still drains the queue.
        #[cfg(feature = "mutants")]
        let seal = !crate::mutant::active(crate::mutant::Mutant::DisconnectBeforeConnack);
        #[cfg(not(feature = "mutants"))]
        let seal = true;
        if seal && frame.bytes.first() == Some(&0xe0) {
            self.takes = Takes::Nothing;
        }
        self.admitted += 1;
        push_kept(&mut self.queue, frame);
    }
}

impl ConnCore {
    /// `Connection::output_progress`.
    pub(super) fn output_progress(&self) -> OutputProgress {
        let written = self.published_seq.load(Ordering::SeqCst);
        let (queued, unanswered) = (self.outgoing.lock()).map_or((written, None), |state| {
            (state.admitted, state.unanswered(written))
        });
        OutputProgress {
            queued,
            written,
            taken: self.taken(),
            received: self.received.load(Ordering::Relaxed),
            input_changes: self.input_changes.load(Ordering::Relaxed),
            unanswered,
        }
    }

    /// The bytes of frames that the peer took so far: those the socket took.
    pub(super) fn taken(&self) -> u64 {
        self.sent.load(Ordering::Relaxed)
    }

    #[inline]
    pub(super) fn count_sent(&self, count: usize) {
        let sent = self.sent.load(Ordering::Relaxed);
        self.sent.store(sent + count as u64, Ordering::Relaxed);
        reactor::note_bytes(count);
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

    #[inline]
    pub(super) fn output_of(&self, line: Line) -> &live::Output {
        match line {
            Line::AtMostOnce => &self.output,
            Line::Exchanges => &self.exchanges_gone,
        }
    }

    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    pub(crate) fn try_send_outgoing(&self, frame: Write) -> Result<(), TrySendError<Write>> {
        self.try_send(frame)
    }

    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    pub(super) fn try_send(&self, frame: Write) -> Result<(), TrySendError<Write>> {
        #[cfg(test)]
        let frame = misplace_qos1_publish(lose_qos1_publish(frame));
        let mut state = match self.outgoing.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(TrySendError::Disconnected(frame)),
        };
        #[cfg(feature = "model-trace")]
        let traced = trace_queue_frame(&frame.bytes);
        if !state.admits(&frame) {
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| {
                let label = "Refused";
                trace_queue_record(traced, label, state.queue.len())
            });
            return Err(TrySendError::Disconnected(frame));
        }
        if frame.is_exchange() {
            state
                .begin_exchange(frame)
                .map_err(TrySendError::Disconnected)?;
            if self.exchanges_moved(state) {
                self.link.notify();
            }
            return Ok(());
        }
        if state.places() == 0 {
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit(|| {
                trace_queue_record(traced, "RefusedFull", state.queue.len())
            });
            self.coordinator_waiter.store(true, Ordering::Release);
            return Err(TrySendError::Full(frame));
        }
        #[cfg(feature = "model-trace")]
        let credit_frame = frame_id(frame.correlation);
        #[cfg(feature = "model-trace")]
        let credit_bytes = frame.total_len();
        state.enqueue(frame);
        self.note_capacity(state.queue.capacity());
        // The planted defect of the trace check of `MDisconnectQueue`
        // (`mut-no-seal`): admission stays open after a DISCONNECT.
        #[cfg(test)]
        if NO_SEAL.with(std::cell::Cell::get) {
            state.takes = Takes::Frames;
        }
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit(|| trace_queue_record(traced, "Admit", state.queue.len()));
        #[cfg(feature = "model-trace")]
        if let Some(frame) = credit_frame_some(&credit_frame) {
            self.trace_core(|| {
                let queued = state.queue.len();
                let section = self.takeover_section('o', &mut state.sections);
                credit_record(
                    "Submit",
                    serde_json::json!({ "conn": self.role(), "frame": frame, "queued": queued }),
                )
                .sync(section)
            });
        }
        #[cfg(feature = "model-trace")]
        self.trace("core", || {
            let queued = state.queue.len();
            credit_record(
                "Submit",
                serde_json::json!({
                    "frame": credit_frame,
                    "queued": queued,
                    "bytes": credit_bytes,
                }),
            )
            .sync(state.section())
        });
        self.outgoing_pending.store(true, Ordering::Release);
        drop(state);
        #[cfg(test)]
        self.probes.changed.notify_all();
        self.link.notify();
        Ok(())
    }

    #[cfg(test)]
    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    pub(super) fn send_outgoing(&self, frame: Write) -> Result<(), SendError<Write>> {
        let mut state = match self.outgoing.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(SendError(frame)),
        };
        while state.takes == Takes::Frames && state.queue.len() >= OUTPUT_SLOTS {
            state = match self.probes.changed.wait(state) {
                Ok(guard) => guard,
                Err(_) => return Err(SendError(frame)),
            };
        }
        if !state.admits(&frame) {
            return Err(SendError(frame));
        }
        state.enqueue(frame);
        self.note_capacity(state.queue.capacity());
        self.outgoing_pending.store(true, Ordering::Release);
        drop(state);
        self.probes.changed.notify_all();
        self.link.notify();
        Ok(())
    }

    /// Pops one frame or an opportunistically coalesced batch of up to
    /// `max_frames` non-expiring frames under a single mutex acquisition.
    /// Non-coalescable frames stay in `queue` without needing a peek slot.
    #[inline]
    pub(crate) fn pop_outgoing_batch(
        &self,
        out: &mut Vec<Write>,
        allow_coalesce: bool,
        max_bytes: usize,
        max_frames: usize,
    ) -> Result<(), ()> {
        out.clear();
        if !self.outgoing_pending.load(Ordering::Acquire) {
            return Ok(());
        }
        self.pop_outgoing_batch_locked(out, allow_coalesce, max_bytes, max_frames)
    }

    #[inline(never)]
    fn pop_outgoing_batch_locked(
        &self,
        out: &mut Vec<Write>,
        allow_coalesce: bool,
        max_bytes: usize,
        max_frames: usize,
    ) -> Result<(), ()> {
        let mut state = match self.outgoing.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(()),
        };
        #[cfg(test)]
        if state.held {
            return Ok(());
        }
        let Some(first) = state.queue.pop_front() else {
            if !state.tx_alive {
                return Err(());
            }
            self.outgoing_pending.store(false, Ordering::Release);
            return Ok(());
        };
        let coalesce = allow_coalesce && first.can_coalesce(max_bytes);
        let mut total = first.total_len();
        out.push(first);
        if coalesce {
            while out.len() < max_frames {
                let Some(front) = state.queue.front() else {
                    break;
                };
                let next_len = front.total_len();
                if front.can_coalesce(max_bytes) && total + next_len <= max_bytes {
                    let next = state.queue.pop_front().expect("checked front");
                    total += next_len;
                    out.push(next);
                } else {
                    break;
                }
            }
        }
        #[cfg(feature = "model-trace")]
        self.trace("task", || {
            let frames: Vec<String> = out
                .iter()
                .map(|frame| frame_id(frame.correlation))
                .collect();
            let sizes: Vec<usize> = out.iter().map(Write::total_len).collect();
            let queued = state.queue.len();
            credit_record(
                "Take",
                serde_json::json!({ "frames": frames, "queued": queued, "sizes": sizes }),
            )
            .sync(state.section())
        });
        // `takeover`: the correlated frames the task took, under the lock.
        #[cfg(feature = "model-trace")]
        if self.traced("takeover") {
            let frames = Self::takeover_frames(out.iter().map(|frame| frame.correlation));
            if !frames.is_empty() {
                self.trace_family("takeover", self.role(), || {
                    let section = self.takeover_section('o', &mut state.sections);
                    credit_record(
                        "Take",
                        serde_json::json!({ "conn": self.role(), "frames": frames }),
                    )
                    .sync(section)
                });
            }
        }
        state.taken(out);
        state.sent_seen = state.sent_seen.saturating_add(out.len().min(8) as u8);
        if state.queue.is_empty() {
            if state.sent_seen < 3 {
                state.queue = VecDeque::new();
            } else {
                state.queue.clear();
            }
        }
        self.outgoing_pending.store(
            !state.queue.is_empty() || !state.tx_alive,
            Ordering::Release,
        );
        let wake_coordinator = state.places() != 0
            && self.coordinator_waiter.load(Ordering::Acquire)
            && self.coordinator_waiter.swap(false, Ordering::AcqRel);
        drop(state);
        if wake_coordinator {
            self.mark_active();
        }
        #[cfg(test)]
        self.probes.changed.notify_one();
        Ok(())
    }

    /// Capture the watermark of frames admitted before this closing flush.
    pub(crate) fn arm_flush(&self) -> (u64, u64) {
        #[cfg(test)]
        self.await_written_before_arm();
        let target = match self.outgoing.lock() {
            Ok(state) => {
                self.mark_closing();
                state.admitted
            }
            Err(_) => {
                self.mark_closing();
                return (0, 0);
            }
        };
        if target == 0 {
            return (0, 0);
        }
        self.flush_target.store(target, Ordering::SeqCst);
        let published = self.published_seq.load(Ordering::SeqCst);
        if published < target {
            // A write in progress has less time from now on (`write_limit`):
            // its task may sleep until the general limit.
            self.link.notify();
        }
        (target, published)
    }

    /// A test's schedule (`Connection::write_before_arm`): the task writes
    /// every frame admitted so far, and publishes its watermark, before the
    /// flush is armed. A set-up: it fails the test if the watermark misses
    /// its five-second deadline.
    #[cfg(test)]
    fn await_written_before_arm(&self) {
        if !self.probes.written_before_arm.load(Ordering::Acquire) {
            return;
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let admitted = self.outgoing.lock().map_or(0, |state| state.admitted);
            let published = self.published_seq.load(Ordering::SeqCst);
            if published >= admitted {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "set-up: the watermark never reached what was admitted before the arm \
                 ({published} of {admitted})"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// The task's one write of the watermark, at the end of an output turn
    /// whose frames finished on the wire while it holds no receipt: every
    /// frame up to `seq` is written (or expired before its first byte) and
    /// its receipt is in its owner's lane. A flush whose target it reaches
    /// wakes the core.
    #[inline]
    pub(crate) fn advance_published_seq(&self, seq: u64) {
        self.published_seq.store(seq, Ordering::SeqCst);
        let target = self.flush_target.load(Ordering::SeqCst);
        if target != 0 && seq >= target {
            #[cfg(test)]
            self.probes.changed.notify_one();
            self.mark_active();
        }
    }

    /// Whether the outgoing lane holds no frame. A poisoned lane holds
    /// frames nobody can account for: not empty.
    pub(crate) fn outgoing_is_empty(&self) -> bool {
        self.outgoing.lock().is_ok_and(|out| out.queue.is_empty())
    }
}

#[cfg(test)]
thread_local! {
    /// The planted defect of `MDisconnectQueue`'s trace check, on this
    /// thread's submissions: a DISCONNECT does not seal admission.
    pub(super) static NO_SEAL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
