//! The lanes between the coordinating thread and a transport.

use super::*;

/// The capacity a connection's queues keep when idle (incoming packets,
/// write receipts, outgoing frames): one element, what one exchange (a
/// PINGREQ, its PINGRESP and that write's receipt) puts in each. A queue
/// above it is shrunk once its connection is idle
/// (`Connection::queues_grown`); one at it is not, so that a ping
/// allocates nothing and arms no shrink.
pub const IDLE_QUEUE_CAPACITY: usize = 1;

/// Queues `item`, giving a queue that holds no backing array one of
/// `IDLE_QUEUE_CAPACITY` elements, not the four `push_back` would.
#[inline]
pub(super) fn push_kept<T>(queue: &mut VecDeque<T>, item: T) {
    if queue.capacity() == 0 {
        queue.reserve_exact(IDLE_QUEUE_CAPACITY);
    }
    queue.push_back(item);
}

pub(super) const ALIVE_IN_RX: u8 = 1 << 0;

pub(super) const ALIVE_IN_TX: u8 = 1 << 1;

pub(super) const ALIVE_WRITTEN_RX: u8 = 1 << 2;

pub(super) const ALIVE_WRITTEN_TX: u8 = 1 << 3;

pub(super) const ALIVE_PROG_RX: u8 = 1 << 4;

pub(super) const ALIVE_PROG_TX: u8 = 1 << 5;

pub(super) const ALIVE_ALL: u8 =
    ALIVE_IN_RX | ALIVE_IN_TX | ALIVE_WRITTEN_RX | ALIVE_WRITTEN_TX | ALIVE_PROG_RX | ALIVE_PROG_TX;

pub(super) struct ToCoreState {
    pub(super) incoming: VecDeque<Incoming>,
    pub(super) written: VecDeque<Written>,
    #[allow(
        clippy::box_collection,
        reason = "keeps ToCoreState 24 B smaller for idle connections that never emit wire progress"
    )]
    pub(super) wire_progress: Option<Box<VecDeque<WireProgress>>>,
    pub(super) terminal: Option<Terminal>,
    pub(super) alive: u8,
    /// Saturating count of drained incoming packets; while `< 3` (CONNECT
    /// handshake / idle phase) an empty queue frees its backing buffer
    /// immediately so idle connections retain zero queue heap.
    pub(super) incoming_seen: u8,
    /// Saturating count of drained write receipts; while `< 3` an empty
    /// written queue frees its backing buffer immediately.
    pub(super) written_seen: u8,
    /// Write receipts the task published (tests).
    #[cfg(test)]
    pub(super) written_published: usize,
    /// `model-trace`: the holdings of this lock its recorded holders
    /// counted (a section `rl:<n>` of a record).
    #[cfg(feature = "model-trace")]
    pub(super) sections: u64,
}

impl ConnCore {
    #[inline]
    pub(crate) fn has_pending_incoming(&self) -> bool {
        self.in_pending.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn has_pending_written(&self) -> bool {
        self.written_pending.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn has_pending_wire_progress(&self) -> bool {
        self.progress_pending.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn incoming_free_slots(&self) -> usize {
        if !self.in_pending.load(Ordering::Acquire) {
            return INPUT_SLOTS - usize::from(self.incoming_borrowed.load(Ordering::Acquire));
        }
        self.to_core.lock().map_or(0, |s| self.incoming_room(&s))
    }

    #[inline]
    pub(super) fn incoming_room(&self, state: &ToCoreState) -> usize {
        INPUT_SLOTS
            - state.incoming.len()
            - usize::from(self.incoming_borrowed.load(Ordering::SeqCst))
    }

    pub(crate) fn push_incoming_one(
        &self,
        value: Incoming,
    ) -> Result<Option<Incoming>, &'static str> {
        for attempt in 0..2 {
            let mut state = self.to_core.lock().map_err(|_| "input_consumer_closed")?;
            if state.alive & ALIVE_IN_RX == 0 {
                return Err("input_consumer_closed");
            }
            if self.incoming_room(&state) > 0 {
                push_kept(&mut state.incoming, value);
                self.note_capacity(state.incoming.capacity());
                self.in_pending.store(true, Ordering::Release);
                drop(state);
                #[cfg(test)]
                self.probes.changed.notify_one();
                self.mark_active();
                return Ok(None);
            }
            drop(state);
            if attempt == 0 {
                self.link.owe();
            }
        }
        Ok(Some(value))
    }

    pub(super) fn push_incoming_batch(
        self: &Arc<Self>,
        batch: &mut Vec<Incoming>,
        stalled: &mut Option<Box<StalledState>>,
    ) -> Result<bool, &'static str> {
        self.end_exchanges(batch);
        if let Some(st) = stalled.as_mut()
            && !st.held.is_empty()
        {
            st.held.extend(batch.drain(..));
            let ok = self.flush_held_incoming(st)?;
            if st.is_empty() {
                *stalled = None;
            }
            return Ok(ok);
        }
        if batch.is_empty() {
            return Ok(true);
        }
        let mut cursor = 0usize;
        for attempt in 0..2 {
            let mut state = self.to_core.lock().map_err(|_| "input_consumer_closed")?;
            if state.alive & ALIVE_IN_RX == 0 {
                return Err("input_consumer_closed");
            }
            let room = self.incoming_room(&state);
            let take = room.min(batch.len() - cursor);
            if take > 0 {
                if state.incoming.capacity() == 0 {
                    state.incoming.reserve_exact(take);
                }
                for item in batch.drain(cursor..cursor + take) {
                    state.incoming.push_back(item);
                }
                self.note_capacity(state.incoming.capacity());
                reactor::note_read(take);
                self.in_pending.store(true, Ordering::Release);
                drop(state);
                #[cfg(test)]
                self.probes.changed.notify_one();
                self.mark_active();
                if batch.is_empty() {
                    return Ok(true);
                }
            } else {
                drop(state);
            }
            if attempt == 0 {
                self.link.owe();
            }
            cursor = 0;
        }
        if !batch.is_empty() {
            stalled
                .get_or_insert_with(Default::default)
                .held
                .extend(batch.drain(..));
            return Ok(false);
        }
        Ok(true)
    }

    pub(crate) fn flush_held_incoming(&self, st: &mut StalledState) -> Result<bool, &'static str> {
        if st.held.is_empty() {
            return Ok(true);
        }
        for attempt in 0..2 {
            let mut state = self.to_core.lock().map_err(|_| "input_consumer_closed")?;
            if state.alive & ALIVE_IN_RX == 0 {
                return Err("input_consumer_closed");
            }
            let take = self.incoming_room(&state).min(st.held.len());
            state.incoming.extend(st.held.drain(..take));
            let pushed = take != 0;
            if pushed {
                self.in_pending.store(true, Ordering::Release);
                reactor::note_read(take);
            }
            drop(state);
            if pushed {
                #[cfg(test)]
                self.probes.changed.notify_one();
                self.mark_active();
            }
            if st.held.is_empty() {
                return Ok(true);
            }
            if attempt == 0 {
                self.link.owe();
            }
        }
        Ok(false)
    }

    /// Return completions and progress in order, retaining any refused reports.
    pub(crate) fn flush_reports(
        &self,
        fresh: &mut Vec<Report>,
        stalled: &mut Option<Box<StalledState>>,
    ) -> Result<bool, &'static str> {
        let has_stalled = stalled.as_ref().is_some_and(|s| !s.reports.is_empty());
        if !has_stalled && fresh.is_empty() {
            return Ok(false);
        }
        let mut fresh = fresh.drain(..);
        let mut moved = false;
        let mut full_code: Option<&'static str> = None;
        for attempt in 0..2 {
            let mut state = match self.to_core.lock() {
                Ok(guard) => guard,
                Err(_) => return Err("write_result_queue_full"),
            };
            let mut pushed_written = false;
            let mut pushed_progress = false;
            // Whether one of them wakes the core, whatever waits.
            let mut wakes = false;
            full_code = None;
            #[cfg(feature = "model-trace")]
            let mut published: Vec<serde_json::Value> = Vec::new();
            // Older receipts lead. A retained input packet is independent of
            // this stream and must never hide the current write's receipts.
            while let Some(report) = stalled
                .as_mut()
                .and_then(|st| st.reports.pop_front())
                .or_else(|| fresh.next())
            {
                let room = matches!(report, Report::Room(_));
                match report {
                    Report::Written(w) | Report::Room(w) => {
                        if state.alive & ALIVE_WRITTEN_RX == 0 {
                            return Err("write_result_queue_full");
                        }
                        if state.written.len() >= WRITTEN_SLOTS {
                            stalled
                                .get_or_insert_with(Default::default)
                                .reports
                                .push_front(if room {
                                    Report::Room(w)
                                } else {
                                    Report::Written(w)
                                });
                            full_code = Some("write_result_queue_full");
                            break;
                        }
                        #[cfg(feature = "model-trace")]
                        published.push(receipt_entry(&w));
                        push_kept(&mut state.written, w);
                        #[cfg(test)]
                        {
                            state.written_published += 1;
                        }
                        self.note_capacity(state.written.capacity());
                        pushed_written = true;
                        // The lane never fills while the core sleeps.
                        wakes |= !room || state.written.len() >= WRITTEN_SLOTS / 2;
                    }
                    Report::Progress(p) => {
                        if state.alive & ALIVE_PROG_RX == 0 {
                            return Err("wire_progress_unavailable");
                        }
                        let len = state.wire_progress.as_deref().map_or(0, VecDeque::len);
                        if len >= WIRE_PROGRESS_SLOTS {
                            stalled
                                .get_or_insert_with(Default::default)
                                .reports
                                .push_front(Report::Progress(p));
                            full_code = Some("wire_progress_unavailable");
                            break;
                        }
                        state
                            .wire_progress
                            .get_or_insert_with(Default::default)
                            .push_back(p);
                        pushed_progress = true;
                        wakes = true;
                    }
                }
            }
            // `takeover`: a running task's Complete receipts published.
            #[cfg(feature = "model-trace")]
            if self.traced("takeover") {
                let completes: Vec<&serde_json::Value> = published
                    .iter()
                    .filter(|entry| entry[0] != "none" && entry[1] == "Complete")
                    .collect();
                if !completes.is_empty() {
                    self.trace_family("takeover", self.role(), || {
                        let section = self.takeover_section('r', &mut state.sections);
                        credit_record(
                            "Report",
                            serde_json::json!({ "conn": self.role(), "published": completes }),
                        )
                        .sync(section)
                    });
                }
            }
            #[cfg(feature = "model-trace")]
            self.trace("task", || {
                let held = stalled.as_ref().map_or(0, |st| st.reports.len()) + fresh.len();
                credit_record(
                    "Flush",
                    serde_json::json!({
                        "published": published,
                        "progress": pushed_progress,
                        "held": held,
                    }),
                )
                .sync(state.section())
            });
            if pushed_written {
                self.written_pending.store(true, Ordering::Release);
            }
            if pushed_progress {
                self.progress_pending.store(true, Ordering::Release);
            }
            drop(state);
            if pushed_written || pushed_progress {
                moved = true;
                if let Some(st) = stalled.as_mut() {
                    st.stalled_since = None;
                }
                #[cfg(test)]
                self.probes.changed.notify_one();
                if wakes {
                    self.mark_active();
                } else {
                    self.mark_room();
                }
            }
            if full_code.is_none() {
                if stalled.as_ref().is_some_and(|s| s.is_empty()) {
                    *stalled = None;
                }
                return Ok(moved);
            }
            if attempt == 0 {
                self.link.owe();
            }
        }
        if let Some(code) = full_code {
            let st = stalled.as_mut().expect("first blocked report retained");
            st.reports.extend(fresh);
            let since = *st.stalled_since.get_or_insert_with(Instant::now);
            if Instant::now() >= given_up_at(since) {
                return Err(code);
            }
        }
        Ok(moved)
    }

    pub(super) fn drain_incoming(
        &self,
        out: &mut VecDeque<Incoming>,
        limit: usize,
        borrow: bool,
    ) -> DrainStatus {
        if !self.in_pending.load(Ordering::Acquire) {
            return DrainStatus::Empty;
        }
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return DrainStatus::Disconnected,
        };
        let mut taken = 0usize;
        while taken < limit
            && let Some(item) = state.incoming.pop_front()
        {
            out.push_back(item);
            taken += 1;
        }
        state.incoming_seen = state.incoming_seen.saturating_add(taken.min(8) as u8);
        if state.incoming.is_empty() {
            if state.incoming_seen < 3 {
                state.incoming = VecDeque::new();
            } else {
                state.incoming.clear();
            }
        }
        let tx_alive = state.alive & ALIVE_IN_TX != 0;
        if borrow && taken > 0 {
            debug_assert_eq!(self.incoming_borrowed.load(Ordering::Relaxed), 0);
            self.incoming_borrowed.store(
                u8::try_from(taken).expect("bounded input batch"),
                Ordering::Release,
            );
        }
        let more = !state.incoming.is_empty();
        self.in_pending.store(more || !tx_alive, Ordering::Release);
        drop(state);
        if taken > 0 {
            if !borrow {
                self.input_consumed();
            }
            if more {
                DrainStatus::More
            } else {
                DrainStatus::Empty
            }
        } else if !tx_alive {
            DrainStatus::Disconnected
        } else {
            DrainStatus::Empty
        }
    }

    pub(super) fn input_consumed(&self) {
        #[cfg(test)]
        self.probes.changed.notify_one();
        self.link.consumed();
    }

    pub(crate) fn drain_written(&self, out: &mut Vec<Written>, limit: usize) -> DrainStatus {
        if !self.written_pending.load(Ordering::Acquire) {
            return DrainStatus::Empty;
        }
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return DrainStatus::Disconnected,
        };
        let mut taken = 0usize;
        while taken < limit
            && let Some(item) = state.written.pop_front()
        {
            out.push(item);
            taken += 1;
        }
        // `takeover`: the receipts the core took from the lane, in order;
        // the core's step of each is recorded where it applies it
        // (`Runtime::collect_written`).
        #[cfg(feature = "model-trace")]
        if taken > 0 {
            let receipts: Vec<serde_json::Value> = out[out.len() - taken..]
                .iter()
                .map(receipt_entry)
                .filter(takeover_receipt)
                .collect();
            if !receipts.is_empty() {
                self.trace_core(|| {
                    let section = self.takeover_section('r', &mut state.sections);
                    credit_record(
                        "Drain",
                        serde_json::json!({ "conn": self.role(), "receipts": receipts }),
                    )
                    .sync(section)
                });
            }
        }
        #[cfg(feature = "model-trace")]
        if taken > 0 && self.traced.run.load(Ordering::Relaxed) != 0 {
            let section = state.section();
            for receipt in &out[out.len() - taken..] {
                self.trace("core", || {
                    credit_record(
                        "Collect",
                        serde_json::json!({ "receipt": receipt_entry(receipt), "taken": taken }),
                    )
                    .sync(section.clone())
                });
            }
        }
        state.written_seen = state.written_seen.saturating_add(taken.min(8) as u8);
        if state.written.is_empty() {
            if state.written_seen < 3 {
                state.written = VecDeque::new();
            } else {
                state.written.clear();
            }
        }
        let tx_alive = state.alive & ALIVE_WRITTEN_TX != 0;
        let more = !state.written.is_empty();
        self.written_pending
            .store(more || !tx_alive, Ordering::Release);
        // The lane read empty and closed: the core learns the task ended.
        #[cfg(feature = "model-trace")]
        if taken == 0 && !tx_alive && self.traced.run.load(Ordering::Relaxed) != 0 {
            let section = state.section();
            self.trace("core", || {
                credit_record("Ended", serde_json::json!({})).sync(section)
            });
        }
        drop(state);
        if taken > 0 {
            #[cfg(test)]
            self.probes.changed.notify_one();
            self.link.consumed();
            if more {
                DrainStatus::More
            } else {
                DrainStatus::Empty
            }
        } else if !tx_alive {
            DrainStatus::Disconnected
        } else {
            DrainStatus::Empty
        }
    }

    pub(crate) fn drain_wire_progress(&self, out: &mut Vec<WireProgress>, limit: usize) {
        if !self.progress_pending.load(Ordering::Acquire) {
            return;
        }
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return,
        };
        let mut taken = 0usize;
        let mut more = false;
        if let Some(queue) = state.wire_progress.as_mut() {
            while taken < limit
                && let Some(item) = queue.pop_front()
            {
                out.push(item);
                taken += 1;
            }
            more = !queue.is_empty();
            if !more {
                state.wire_progress = None;
            }
        }
        let tx_alive = state.alive & ALIVE_PROG_TX != 0;
        self.progress_pending
            .store(more || !tx_alive, Ordering::Release);
        drop(state);
        if taken > 0 {
            #[cfg(test)]
            self.probes.changed.notify_one();
            self.link.consumed();
        }
    }

    #[cfg(test)]
    fn try_recv_incoming_one(&self) -> Result<Incoming, TryRecvError> {
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(TryRecvError::Disconnected),
        };
        if let Some(item) = state.incoming.pop_front() {
            let tx_alive = state.alive & ALIVE_IN_TX != 0;
            self.in_pending
                .store(!state.incoming.is_empty() || !tx_alive, Ordering::Release);
            drop(state);
            self.probes.changed.notify_one();
            self.link.consumed();
            return Ok(item);
        }
        if state.alive & ALIVE_IN_TX == 0 {
            self.in_pending.store(true, Ordering::Release);
            Err(TryRecvError::Disconnected)
        } else {
            self.in_pending.store(false, Ordering::Release);
            Err(TryRecvError::Empty)
        }
    }

    #[cfg(test)]
    fn try_recv_written_one(&self) -> Result<Written, TryRecvError> {
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(TryRecvError::Disconnected),
        };
        if let Some(item) = state.written.pop_front() {
            let tx_alive = state.alive & ALIVE_WRITTEN_TX != 0;
            self.written_pending
                .store(!state.written.is_empty() || !tx_alive, Ordering::Release);
            drop(state);
            self.probes.changed.notify_one();
            self.link.consumed();
            return Ok(item);
        }
        if state.alive & ALIVE_WRITTEN_TX == 0 {
            self.written_pending.store(true, Ordering::Release);
            Err(TryRecvError::Disconnected)
        } else {
            self.written_pending.store(false, Ordering::Release);
            Err(TryRecvError::Empty)
        }
    }

    #[cfg(test)]
    fn try_recv_progress_one(&self) -> Result<WireProgress, TryRecvError> {
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(TryRecvError::Disconnected),
        };
        if let Some(queue) = state.wire_progress.as_mut()
            && let Some(item) = queue.pop_front()
        {
            let empty = queue.is_empty();
            if empty {
                state.wire_progress = None;
            }
            let tx_alive = state.alive & ALIVE_PROG_TX != 0;
            self.progress_pending
                .store(!empty || !tx_alive, Ordering::Release);
            drop(state);
            self.probes.changed.notify_one();
            self.link.consumed();
            return Ok(item);
        }
        if state.alive & ALIVE_PROG_TX == 0 {
            self.progress_pending.store(true, Ordering::Release);
            Err(TryRecvError::Disconnected)
        } else {
            self.progress_pending.store(false, Ordering::Release);
            Err(TryRecvError::Empty)
        }
    }

    #[cfg(test)]
    fn recv_timeout_incoming(&self, timeout: Duration) -> Result<Incoming, RecvTimeoutError> {
        let deadline = Instant::now().checked_add(timeout);
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(RecvTimeoutError::Disconnected),
        };
        loop {
            if let Some(item) = state.incoming.pop_front() {
                let tx_alive = state.alive & ALIVE_IN_TX != 0;
                self.in_pending
                    .store(!state.incoming.is_empty() || !tx_alive, Ordering::Release);
                drop(state);
                self.probes.changed.notify_one();
                self.link.consumed();
                return Ok(item);
            }
            if state.alive & ALIVE_IN_TX == 0 {
                self.in_pending.store(true, Ordering::Release);
                return Err(RecvTimeoutError::Disconnected);
            }
            self.in_pending.store(false, Ordering::Release);
            let remaining =
                deadline.map_or(timeout, |d| d.saturating_duration_since(Instant::now()));
            if remaining.is_zero() {
                return Err(RecvTimeoutError::Timeout);
            }
            state = match self.probes.changed.wait_timeout(state, remaining) {
                Ok((guard, _)) => guard,
                Err(_) => return Err(RecvTimeoutError::Disconnected),
            };
        }
    }

    #[cfg(test)]
    fn recv_timeout_written(&self, timeout: Duration) -> Result<Written, RecvTimeoutError> {
        let deadline = Instant::now().checked_add(timeout);
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(RecvTimeoutError::Disconnected),
        };
        loop {
            if let Some(item) = state.written.pop_front() {
                let tx_alive = state.alive & ALIVE_WRITTEN_TX != 0;
                self.written_pending
                    .store(!state.written.is_empty() || !tx_alive, Ordering::Release);
                drop(state);
                self.probes.changed.notify_one();
                self.link.consumed();
                return Ok(item);
            }
            if state.alive & ALIVE_WRITTEN_TX == 0 {
                self.written_pending.store(true, Ordering::Release);
                return Err(RecvTimeoutError::Disconnected);
            }
            self.written_pending.store(false, Ordering::Release);
            let remaining =
                deadline.map_or(timeout, |d| d.saturating_duration_since(Instant::now()));
            if remaining.is_zero() {
                return Err(RecvTimeoutError::Timeout);
            }
            state = match self.probes.changed.wait_timeout(state, remaining) {
                Ok((guard, _)) => guard,
                Err(_) => return Err(RecvTimeoutError::Disconnected),
            };
        }
    }

    #[cfg(test)]
    fn recv_timeout_progress(&self, timeout: Duration) -> Result<WireProgress, RecvTimeoutError> {
        let deadline = Instant::now().checked_add(timeout);
        let mut state = match self.to_core.lock() {
            Ok(guard) => guard,
            Err(_) => return Err(RecvTimeoutError::Disconnected),
        };
        loop {
            if let Some(queue) = state.wire_progress.as_mut()
                && let Some(item) = queue.pop_front()
            {
                let empty = queue.is_empty();
                if empty {
                    state.wire_progress = None;
                }
                let tx_alive = state.alive & ALIVE_PROG_TX != 0;
                self.progress_pending
                    .store(!empty || !tx_alive, Ordering::Release);
                drop(state);
                self.probes.changed.notify_one();
                self.link.consumed();
                return Ok(item);
            }
            if state.alive & ALIVE_PROG_TX == 0 {
                self.progress_pending.store(true, Ordering::Release);
                return Err(RecvTimeoutError::Disconnected);
            }
            self.progress_pending.store(false, Ordering::Release);
            let remaining =
                deadline.map_or(timeout, |d| d.saturating_duration_since(Instant::now()));
            if remaining.is_zero() {
                return Err(RecvTimeoutError::Timeout);
            }
            state = match self.probes.changed.wait_timeout(state, remaining) {
                Ok((guard, _)) => guard,
                Err(_) => return Err(RecvTimeoutError::Disconnected),
            };
        }
    }
}

#[cfg(test)]
#[derive(Clone, Copy)]
pub(super) enum LaneKind {
    Incoming,
    Written,
    WireProgress,
}

/// Test-only lane handle allowing unit tests to swap an individual lane with an
/// `mpsc` channel while non-swapped lanes run the exact production `ConnCore`.
#[cfg(test)]
pub struct Inbound<T> {
    pub(super) receiver: InboundRx<T>,
}

#[cfg(test)]
pub(super) enum InboundRx<T> {
    Shared(Arc<ConnCore>, LaneKind),
    Std(Receiver<T>),
}

#[cfg(test)]
impl<T> Drop for Inbound<T> {
    fn drop(&mut self) {
        if let InboundRx::Shared(core, kind) = &self.receiver {
            if let Ok(mut state) = core.to_core.lock() {
                let bit = match kind {
                    LaneKind::Incoming => ALIVE_IN_RX,
                    LaneKind::Written => ALIVE_WRITTEN_RX,
                    LaneKind::WireProgress => ALIVE_PROG_RX,
                };
                state.alive &= !bit;
            }
            core.probes.changed.notify_all();
        }
    }
}

#[cfg(test)]
impl Inbound<Incoming> {
    #[inline]
    pub fn has_pending(&self) -> bool {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.has_pending_incoming(),
            InboundRx::Std(_) => true,
        }
    }

    pub fn try_recv(&self) -> Result<Incoming, TryRecvError> {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.try_recv_incoming_one(),
            InboundRx::Std(rx) => rx.try_recv(),
        }
    }

    pub fn recv_timeout(&self, timeout: Duration) -> Result<Incoming, RecvTimeoutError> {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.recv_timeout_incoming(timeout),
            InboundRx::Std(rx) => rx.recv_timeout(timeout),
        }
    }
}

#[cfg(test)]
impl Inbound<Written> {
    #[inline]
    pub fn has_pending(&self) -> bool {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.has_pending_written(),
            InboundRx::Std(_) => true,
        }
    }

    pub fn try_recv(&self) -> Result<Written, TryRecvError> {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.try_recv_written_one(),
            InboundRx::Std(rx) => rx.try_recv(),
        }
    }

    pub fn recv_timeout(&self, timeout: Duration) -> Result<Written, RecvTimeoutError> {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.recv_timeout_written(timeout),
            InboundRx::Std(rx) => rx.recv_timeout(timeout),
        }
    }

    pub fn try_iter(&self) -> impl Iterator<Item = Written> + '_ {
        std::iter::from_fn(|| self.try_recv().ok())
    }
}

#[cfg(test)]
impl Inbound<WireProgress> {
    #[inline]
    pub fn has_pending(&self) -> bool {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.has_pending_wire_progress(),
            InboundRx::Std(_) => true,
        }
    }

    pub fn try_recv(&self) -> Result<WireProgress, TryRecvError> {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.try_recv_progress_one(),
            InboundRx::Std(rx) => rx.try_recv(),
        }
    }

    pub fn recv_timeout(&self, timeout: Duration) -> Result<WireProgress, RecvTimeoutError> {
        match &self.receiver {
            InboundRx::Shared(core, _) => core.recv_timeout_progress(timeout),
            InboundRx::Std(rx) => rx.recv_timeout(timeout),
        }
    }
}

#[cfg(test)]
impl<T> From<Receiver<T>> for Inbound<T> {
    fn from(receiver: Receiver<T>) -> Self {
        Self {
            receiver: InboundRx::Std(receiver),
        }
    }
}

#[cfg(test)]
pub struct Outbound {
    pub(super) sender: OutboundTx,
}

#[cfg(test)]
pub(super) enum OutboundTx {
    Shared(Arc<ConnCore>),
    Std(SyncSender<Write>),
}

#[cfg(test)]
impl Drop for Outbound {
    fn drop(&mut self) {
        if let OutboundTx::Shared(core) = &self.sender {
            if let Ok(mut out) = core.outgoing.lock() {
                out.tx_alive = false;
                core.outgoing_pending.store(true, Ordering::Release);
            }
            core.probes.changed.notify_all();
            core.link.notify();
        }
    }
}

#[cfg(test)]
impl Outbound {
    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    pub fn try_send(&self, frame: Write) -> Result<(), TrySendError<Write>> {
        match &self.sender {
            OutboundTx::Shared(core) => core.try_send_outgoing(frame),
            OutboundTx::Std(tx) => tx.try_send(frame),
        }
    }

    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    pub fn send(&self, frame: Write) -> Result<(), SendError<Write>> {
        match &self.sender {
            OutboundTx::Shared(core) => core.send_outgoing(frame),
            OutboundTx::Std(tx) => tx.send(frame),
        }
    }
}

#[cfg(test)]
impl From<SyncSender<Write>> for Outbound {
    fn from(sender: SyncSender<Write>) -> Self {
        Self {
            sender: OutboundTx::Std(sender),
        }
    }
}
