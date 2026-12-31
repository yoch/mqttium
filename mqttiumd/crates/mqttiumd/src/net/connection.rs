//! A connection as the coordinating thread holds it.

use super::*;

#[derive(Clone, Copy)]
pub(super) struct Terminal {
    pub(super) code: &'static str,
    pub(super) observed_ns: Option<u64>,
}

/// The owner's handle on a connection's bounded lanes and transport lifecycle.
/// In release builds this is a single 8-byte `Arc<ConnCore>`.
pub struct Connection {
    pub(super) core: Arc<ConnCore>,
    #[cfg(test)]
    pub incoming: Inbound<Incoming>,
    #[cfg(test)]
    pub outgoing: Outbound,
    #[cfg(test)]
    pub written: Inbound<Written>,
    #[cfg(test)]
    pub wire_progress: Inbound<WireProgress>,
}

/// A handle on a transport's output, for another thread than the
/// coordinator's (`Connection::wire_pause`, tests).
#[cfg(test)]
pub struct WirePause(Arc<ConnCore>);

#[cfg(test)]
impl WirePause {
    /// `Connection::close`, of a plain transport.
    pub fn close(&self) {
        self.0.stop("cancelled");
        self.0.link.notify();
    }

    /// Holds the transport's output, or lets it go
    /// (`Connection::hold_output`).
    pub fn hold_output(&self, hold: bool) {
        self.0.outgoing.lock().unwrap().held = hold;
        if !hold {
            self.0.outgoing_pending.store(true, Ordering::Release);
        }
        self.0.link.notify();
    }

    /// The transport's task, once it has ended, waits before it reads
    /// finished: the receiver says it reached the hold, the sender (or its
    /// drop) releases it.
    pub fn hold_finish(
        &self,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        Self::hold(&self.0.probes.finish_hold)
    }

    /// The same of its last reports: it has said what has left.
    pub fn hold_reports(
        &self,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        Self::hold(&self.0.probes.report_hold)
    }

    pub(super) fn hold(
        at: &Mutex<Option<FinishHold>>,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (reached, at_hold) = std::sync::mpsc::sync_channel(1);
        let (release, held) = std::sync::mpsc::sync_channel(1);
        *at.lock().unwrap() = Some((reached, held));
        (at_hold, release)
    }

    /// Holds the lock of the queue of packets for the coordinator on
    /// another thread until the returned sender sends or is dropped;
    /// returns once the lock is held.
    pub fn hold_incoming_lock(&self) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
        let core = Arc::clone(&self.0);
        let (held, is_held) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let _guard = core.to_core.lock().unwrap();
            held.send(()).unwrap();
            let _ = released.recv();
        });
        is_held.recv().unwrap();
        (release, holder)
    }
}

impl Connection {
    /// As once its CONNACK has gone: a test of the transport alone writes what
    /// it likes.
    #[cfg(test)]
    pub(super) fn opened(self) -> Self {
        self.core.outgoing.lock().unwrap().takes = Takes::Frames;
        self
    }

    /// `recv` calls the transport made on this socket so far.
    #[cfg(test)]
    pub(crate) fn socket_reads(&self) -> usize {
        self.core.probes.socket_reads.load(Ordering::Relaxed)
    }

    /// Whether nothing was ever handed to this transport for writing: no
    /// frame queued and none taken by the reactor.
    #[cfg(test)]
    pub(crate) fn outgoing_untouched(&self) -> bool {
        let outgoing = self.core.outgoing.lock().unwrap();
        outgoing.queue.is_empty() && outgoing.sent_seen == 0
    }

    /// Packets the transport has queued for the coordinator.
    #[cfg(test)]
    pub(crate) fn queued_incoming(&self) -> usize {
        self.core.to_core.lock().unwrap().incoming.len()
    }

    /// What the transport has queued for the coordinator, read under one
    /// hold of its lock and nothing taken: the first byte of each packet
    /// and the byte count of each completed write receipt (started,
    /// unstarted and failed writes are not among them), each in order, and
    /// whether it has ended its input: the peer's end of input is queued
    /// (`Incoming::InputEnded`, the transport still writes) or the task has
    /// ended its publications. No packet can be queued any more. Read
    /// together, a fact queued just before the end is never taken for
    /// absent beside that end.
    #[cfg(test)]
    pub(crate) fn queued_for_core(&self) -> (Vec<u8>, Vec<usize>, bool) {
        let state = self.core.to_core.lock().unwrap();
        let packets = state
            .incoming
            .iter()
            .filter_map(|incoming| match incoming {
                Incoming::Packet { first, .. } => Some(*first),
                _ => None,
            })
            .collect();
        let writes = state
            .written
            .iter()
            .filter_map(|written| match written {
                Written::Complete { bytes, .. } => Some(*bytes),
                _ => None,
            })
            .collect();
        let ended = state.alive & (ALIVE_IN_TX | ALIVE_WRITTEN_TX) == 0
            || state
                .incoming
                .iter()
                .any(|incoming| matches!(incoming, Incoming::InputEnded { .. }));
        (packets, writes, ended)
    }

    /// The answers of the client to the exchanges that the connection runs.
    #[cfg(test)]
    pub(crate) fn exchanges_answered(&self) -> u64 {
        let state = self.core.outgoing.lock().unwrap();
        (state.exchanges.as_deref()).map_or(0, window::Exchanges::answers)
    }

    /// Waits, at most `patience`, until this transport rests or has
    /// ended: no run of its task asked for, queued or in progress, the
    /// last one ended idle, and no frame waits in its output queue unless
    /// a test holds it there; or its task finished and its reactor
    /// signalled the core after it, the last thing it does for the task
    /// (`finished` alone is set before that signal). It asks nothing of
    /// the reactor, drains no lane and wakes nobody: a frame left queued
    /// with no run asked for keeps it from resting, as it keeps the peer
    /// from reading it.
    #[cfg(test)]
    pub(crate) fn settle_for_test(&self, patience: Duration) -> Result<(), String> {
        let started = Instant::now();
        loop {
            if self.core.link.ended_for_test() {
                return Ok(());
            }
            if self.core.link.rests() {
                let outgoing = self.core.outgoing.lock().unwrap();
                if outgoing.queue.is_empty() || outgoing.held {
                    return Ok(());
                }
            }
            if started.elapsed() > patience {
                let queued = self.core.outgoing.lock().unwrap().queue.len();
                return Err(format!(
                    "the transport did not rest within {patience:?} ({queued} frames queued)"
                ));
            }
            std::thread::sleep(Duration::from_micros(100));
        }
    }

    /// Whether this transport has done all that it can do now. It may wait for
    /// its peer to take the rest of a write.
    #[cfg(test)]
    pub(crate) fn sleeps_for_test(&self) -> bool {
        self.core.link.ended_for_test() || self.core.link.sleeps()
    }

    /// Holds this transport's reading of its socket while `hold`: what the
    /// peer sends stays in the kernel. Released, the task is asked to run,
    /// as the readiness it did not serve would run it.
    #[cfg(test)]
    pub(crate) fn hold_input_for_test(&self, hold: bool) {
        self.core.probes.input_held.store(hold, Ordering::SeqCst);
        if !hold {
            self.core.link.notify();
        }
    }

    /// Publishes `written` to the coordinator as the transport publishes a
    /// write receipt: queued, the lane marked pending, the connection
    /// marked ready and the coordinator signalled.
    #[cfg(test)]
    pub(crate) fn publish_written_for_test(&self, written: Written) {
        self.core.to_core.lock().unwrap().written.push_back(written);
        self.core.written_pending.store(true, Ordering::Release);
        self.core.mark_active();
    }

    /// The next `count` socket writes of this transport fail with
    /// `Interrupted`, writing nothing.
    #[cfg(test)]
    pub(crate) fn interrupt_writes(&self, count: usize) {
        self.core
            .probes
            .interrupted_writes
            .store(count, Ordering::SeqCst);
    }

    /// Runs `hook` at each socket write interrupted by `interrupt_writes`.
    #[cfg(test)]
    pub(crate) fn on_interrupted_write(&self, hook: impl Fn() + Send + 'static) {
        *self.core.probes.on_interrupted_write.lock().unwrap() = Some(Box::new(hook));
    }

    /// Scripts the next socket writes of this transport, after those
    /// `interrupt_writes` interrupts.
    #[cfg(test)]
    pub(crate) fn script_writes(&self, writes: &[ScriptedWrite]) {
        self.core
            .probes
            .scripted_writes
            .lock()
            .unwrap()
            .extend(writes.iter().copied());
    }

    /// Socket writes this transport attempted so far.
    #[cfg(test)]
    pub(crate) fn socket_writes(&self) -> usize {
        self.core.probes.socket_writes.load(Ordering::SeqCst)
    }

    /// The readings the time of this transport's writes takes from now on,
    /// in order, the last one staying; none: the monotonic clock.
    #[cfg(test)]
    pub(crate) fn set_write_clock(&self, readings: &[Instant]) {
        *self.core.probes.write_clock.lock().unwrap() = readings.iter().copied().collect();
    }

    /// Runs `hook` once on the transport's thread, in its next plain input
    /// turn that frames a packet, after the turn's reads and before the
    /// packet is recorded heard.
    #[cfg(test)]
    pub(crate) fn before_heard(&self, hook: impl FnOnce() + Send + 'static) {
        *self.core.probes.before_heard.lock().unwrap() = Some(Box::new(hook));
    }

    /// Runs `hook` once on the transport's thread, at the end of its next
    /// TLS input turn that may read, or at the end of the handshake turn that
    /// completes the handshake; on a plain transport, at the end of its next
    /// input turn that frames a packet. In both, after the record, and before
    /// what the turn framed is offered to the coordinator's input lane:
    /// `reading` is still set.
    #[cfg(test)]
    pub(crate) fn after_read_turn(&self, hook: impl FnOnce() + Send + 'static) {
        *self.core.probes.after_read_turn.lock().unwrap() = Some(Box::new(hook));
    }

    /// Scripts the next peeks of this transport's socket
    /// (`Connection::may_have_heard_since`): each fails with its kind.
    #[cfg(test)]
    pub(crate) fn script_peeks(&self, peeks: &[io::ErrorKind]) {
        self.core
            .probes
            .scripted_peeks
            .lock()
            .unwrap()
            .extend(peeks.iter().copied());
    }

    /// Scripts the next TLS `recv` calls of this transport.
    #[cfg(test)]
    pub(crate) fn script_reads(&self, reads: &[ScriptedRead]) {
        self.core
            .probes
            .scripted_reads
            .lock()
            .unwrap()
            .extend(reads.iter().copied());
    }

    #[inline]
    pub fn is_tls(&self) -> bool {
        self.core.principal.is_some()
    }

    #[inline]
    pub fn principal(&self) -> Option<Principal> {
        self.core.principal.as_deref()?.get().copied()
    }

    /// Consumes and reports whether the transport task published any new
    /// incoming packet, write receipt, wire progress, or terminal state since
    /// the last check.
    #[inline]
    pub fn take_activity(&self) -> bool {
        let active = take_activity_flag(&self.core.activity);
        active || self.has_pending()
    }

    #[cfg(test)]
    pub(crate) fn uses_std_channel(&self) -> bool {
        matches!(self.incoming.receiver, InboundRx::Std(_))
            || matches!(self.written.receiver, InboundRx::Std(_))
            || matches!(self.wire_progress.receiver, InboundRx::Std(_))
    }

    /// The capacities of its incoming, written and outgoing queues
    /// (tests).
    #[cfg(test)]
    pub(crate) fn queue_capacities(&self) -> [usize; 3] {
        let state = self.core.to_core.lock().unwrap();
        let out = self.core.outgoing.lock().unwrap();
        [
            state.incoming.capacity(),
            state.written.capacity(),
            out.queue.capacity(),
        ]
    }

    /// The write receipts its task published so far.
    #[cfg(test)]
    pub(crate) fn written_published(&self) -> usize {
        self.core.to_core.lock().unwrap().written_published
    }

    /// The packets its task framed that wait for the coordinator.
    #[cfg(test)]
    pub(crate) fn framed_waiting(&self) -> usize {
        self.core
            .to_core
            .lock()
            .map_or(0, |state| state.incoming.len())
    }

    #[inline]
    pub fn has_pending_incoming(&self) -> bool {
        #[cfg(test)]
        {
            self.incoming.has_pending()
        }
        #[cfg(not(test))]
        {
            self.core.has_pending_incoming()
        }
    }

    /// `Effect::AwaitOutput`: the core waits for `point`. Returns how far the
    /// output has got with the live messages if it is there already; else
    /// `output_passed` says it, once.
    pub(crate) fn await_output(&self, line: Line, point: OutputMark) -> Option<OutputMark> {
        self.core.output_of(line).ask(point)
    }

    /// How far the output has got, once it has reached the point that the core
    /// waited for.
    #[inline]
    pub(crate) fn output_passed(&self, line: Line) -> Option<OutputMark> {
        self.core.output_of(line).passed()
    }

    /// How far the output has got with the live messages of `line`. Those that
    /// it gave up count.
    pub(crate) fn live_gone(&self, line: Line) -> OutputMark {
        match line {
            Line::AtMostOnce => self.core.output.gone(),
            Line::Exchanges => self.core.exchanges_left(),
        }
    }

    #[inline]
    pub fn has_pending_written(&self) -> bool {
        #[cfg(test)]
        {
            self.written.has_pending()
        }
        #[cfg(not(test))]
        {
            self.core.has_pending_written()
        }
    }

    #[inline]
    pub fn has_pending_wire_progress(&self) -> bool {
        #[cfg(test)]
        {
            self.wire_progress.has_pending()
        }
        #[cfg(not(test))]
        {
            self.core.has_pending_wire_progress()
        }
    }

    #[inline]
    pub fn has_pending(&self) -> bool {
        self.has_pending_incoming()
            || self.has_pending_written()
            || self.has_pending_wire_progress()
    }

    #[expect(
        clippy::result_large_err,
        reason = "the refused frame is handed back by value"
    )]
    #[inline]
    pub fn try_send_outgoing(&self, frame: Write) -> Result<(), TrySendError<Write>> {
        #[cfg(test)]
        {
            self.outgoing.try_send(frame)
        }
        #[cfg(not(test))]
        {
            self.core.try_send_outgoing(frame)
        }
    }

    /// Begins the closing flush (`ConnCore::arm_flush`): the target, every
    /// frame admitted so far, and the watermark read after it is armed.
    pub fn arm_flush(&self) -> (u64, u64) {
        self.core.arm_flush()
    }

    /// How far the output of this connection has gone. Two readings say what
    /// the peer took between them, and whether a frame queued at the first
    /// has not left.
    pub(crate) fn output_progress(&self) -> OutputProgress {
        self.core.output_progress()
    }

    /// The task tries the write that waits once more, whether the system says
    /// that the socket takes bytes again or not.
    pub(crate) fn try_output(&self) {
        self.core.link.notify();
    }

    /// Others need the room this connection holds. Its task tries the write
    /// that waits once more, then ends (`write_room_needed`) unless its first
    /// `queued` frames have left or the socket has taken `taken` bytes in all.
    /// A TLS client gets no alert, which a frame cut short forbids.
    pub(crate) fn end_for_room(&self, queued: u64, taken: u64) {
        self.core.end_for_room(queued, taken);
    }

    /// A test's schedule: a closing flush of this transport is armed only
    /// once its task wrote every frame admitted before it.
    #[cfg(test)]
    pub fn write_before_arm(&self, first: bool) {
        self.core
            .probes
            .written_before_arm
            .store(first, Ordering::Release);
    }

    /// Whether every frame up to `target` finished on the wire and its
    /// receipt is in its owner's lane (the watermark).
    #[inline]
    pub fn flush_complete(&self, target: u64) -> bool {
        self.core.published_seq.load(Ordering::Acquire) >= target
    }

    #[inline]
    pub fn drain_incoming(&self, out: &mut VecDeque<Incoming>, limit: usize) -> DrainStatus {
        #[cfg(test)]
        {
            match &self.incoming.receiver {
                InboundRx::Shared(core, _) => core.drain_incoming(out, limit, false),
                InboundRx::Std(rx) => {
                    // For test-injected std channels, drain one item at a time so
                    // backpressure/pending tests never over-read past a barrier.
                    let cap = limit.min(1);
                    if cap == 0 {
                        return DrainStatus::Empty;
                    }
                    match rx.try_recv() {
                        Ok(item) => {
                            out.push_back(item);
                            DrainStatus::More
                        }
                        Err(TryRecvError::Empty) => DrainStatus::Empty,
                        Err(TryRecvError::Disconnected) => DrainStatus::Disconnected,
                    }
                }
            }
        }
        #[cfg(not(test))]
        {
            self.core.drain_incoming(out, limit, false)
        }
    }

    #[inline]
    pub(crate) fn incoming_batch(&self) -> Option<IncomingBatch> {
        #[cfg(test)]
        if matches!(self.incoming.receiver, InboundRx::Std(_)) {
            return None;
        }
        Some(IncomingBatch {
            core: Arc::clone(&self.core),
            taken: 0,
        })
    }

    #[inline]
    pub fn drain_written(&self, out: &mut Vec<Written>, limit: usize) -> DrainStatus {
        #[cfg(test)]
        {
            match &self.written.receiver {
                InboundRx::Shared(core, _) => core.drain_written(out, limit),
                InboundRx::Std(rx) => {
                    let mut taken = 0;
                    while taken < limit {
                        match rx.try_recv() {
                            Ok(item) => {
                                out.push(item);
                                taken += 1;
                            }
                            Err(TryRecvError::Empty) => return DrainStatus::Empty,
                            Err(TryRecvError::Disconnected) => {
                                return if taken > 0 {
                                    DrainStatus::More
                                } else {
                                    DrainStatus::Disconnected
                                };
                            }
                        }
                    }
                    DrainStatus::More
                }
            }
        }
        #[cfg(not(test))]
        {
            self.core.drain_written(out, limit)
        }
    }

    #[inline]
    pub fn drain_wire_progress(&self, out: &mut Vec<WireProgress>, limit: usize) {
        #[cfg(test)]
        {
            match &self.wire_progress.receiver {
                InboundRx::Shared(core, _) => core.drain_wire_progress(out, limit),
                InboundRx::Std(rx) => {
                    for _ in 0..limit {
                        match rx.try_recv() {
                            Ok(item) => out.push(item),
                            Err(_) => break,
                        }
                    }
                }
            }
        }
        #[cfg(not(test))]
        {
            self.core.drain_wire_progress(out, limit);
        }
    }

    /// Releases the backing arrays of the empty queues above their idle
    /// capacity; returns their bytes.
    #[inline]
    pub fn shrink_idle_queues(&self) -> usize {
        self.core.shrink_idle_queues()
    }

    /// Whether a queue of this connection grew above its idle capacity
    /// since its last shrink: only then is a shrink owed.
    #[inline]
    pub fn queues_grown(&self) -> bool {
        self.core.grown.load(Ordering::Acquire)
    }

    /// Re-arms the activity flag when the core could not drain a lane fully
    /// (for example due to ordinary-input backpressure).
    #[inline]
    pub fn mark_activity(&self) {
        if !self.core.activity.load(Ordering::SeqCst)
            && !self.core.activity.swap(true, Ordering::SeqCst)
            && let Some((ready, id)) = &self.core.ready
        {
            ready.push(*id);
        }
    }

    /// Keep real frames in this connection's output FIFO until the test
    /// releases them. A blocked reader then does not depend on TCP buffers.
    #[cfg(test)]
    pub fn hold_output(&self, hold: bool) {
        self.core.outgoing.lock().unwrap().held = hold;
        if !hold {
            self.core.outgoing_pending.store(true, Ordering::Release);
        }
        self.core.link.notify();
    }

    /// The first byte of each frame waiting in the output queue, in order.
    #[cfg(test)]
    pub fn queued_first_bytes(&self) -> Vec<u8> {
        let state = self.core.outgoing.lock().unwrap();
        state
            .queue
            .iter()
            .filter_map(|frame| frame.bytes.first().copied())
            .collect()
    }

    /// A handle on this transport's output, for another thread (tests).
    #[cfg(test)]
    pub fn wire_pause(&self) -> WirePause {
        WirePause(self.core.clone())
    }

    #[cfg(test)]
    pub fn pause_wire_progress(&self, pause: bool) {
        self.core
            .probes
            .pause_progress
            .store(pause, Ordering::Release);
        if !pause {
            self.core.link.notify();
        }
    }

    #[cfg(test)]
    pub fn wire_progress_is_waiting(&self) -> bool {
        self.core.probes.progress_waiting.load(Ordering::Acquire)
    }

    /// Records `at` as the instant the transport heard its last packet,
    /// as a read does, and publishes nothing to the coordinator: an
    /// acknowledgement read without credit and parked in the task
    /// (`ConnCore::park_unpaid_ack`). Tests.
    #[cfg(test)]
    pub fn heard_at(&self, at: Instant) {
        let since =
            u64::try_from(at.saturating_duration_since(epoch()).as_nanos()).unwrap_or(u64::MAX - 1);
        self.core.heard.store(since + 1, Ordering::Relaxed);
    }

    /// A mark of what the transport has heard: it changes whenever the
    /// transport hears a packet (`last_heard`), whether or not anything
    /// is published to the coordinator. One load.
    #[inline]
    pub fn heard_mark(&self) -> u64 {
        self.core.heard.load(Ordering::Relaxed)
    }

    /// When the transport received its last complete packet, whether or
    /// not the core has taken it. Keep Alive runs from this instant: what
    /// the peer sent counts when the broker hears it, and a packet the
    /// broker holds does not stop the clock.
    #[inline]
    pub fn last_heard(&self) -> Option<Instant> {
        instant_of(self.core.heard.load(Ordering::Relaxed))
    }

    /// Whether the transport may have heard the peer since `mark`, a
    /// `heard_mark` read before: the peer's socket holds bytes the
    /// transport has not read (one non-blocking peek; the transport is then
    /// asked to run), an input turn is between a read and the record of
    /// what it framed, or a packet was recorded heard since `mark`. Keep
    /// Alive is judged only when none holds: a broker that stalled hears
    /// what arrived in time before it judges the peer silent, including
    /// bytes its transport, running on another thread, has just taken
    /// from the socket. Packets already framed count from the instant they
    /// were read (`last_heard`), taken by the core or not.
    ///
    /// The order makes the answer exact: bytes taken from the socket
    /// before the peek were taken by a turn that had set `reading`, and
    /// clears it only after its record in `heard`. A peek proves the
    /// socket empty only when it finds no byte (`peeked_or_heard_since`).
    pub fn may_have_heard_since(&self, mark: u64) -> bool {
        peeked_or_heard_since(
            || self.core.peek(),
            || self.core.link.notify(),
            &self.core.reading,
            &self.core.heard,
            mark,
        )
    }

    /// Whether something that the peer sent may still be on its way to the lane:
    /// in the socket, in the hands of the transport, or kept behind a full lane.
    /// A take-over is decided when nothing is. Keep Alive asks less: a packet
    /// kept behind the lane was heard, and its client may be silent since.
    pub fn may_hold_input(&self) -> bool {
        self.may_have_heard_since(self.heard_mark()) || self.leaves_unread()
    }

    /// Whether the transport leaves unread what the peer sends, for want of
    /// room. With bytes that wait (`may_have_heard_since`),
    /// the peer has spoken and the broker has not listened.
    pub fn leaves_unread(&self) -> bool {
        self.core.input_unread()
    }

    /// Whether the connection says that it ends, in bytes of its own: the
    /// close_notify alert of TLS (RFC 8446 §6.1), the Close of WebSocket
    /// (RFC 6455, section 7.1.1).
    #[inline]
    pub fn says_end(&self) -> bool {
        self.core.says_end
    }

    /// Ends the connection. The task of one that has nothing to say is stopped
    /// here: its socket is shut on this thread. The task of another owns what
    /// makes its last bytes (`says_end`), so it is only cancelled here: it
    /// sends them, shuts the socket and records the reason on its own thread
    /// when it ends. The owner of such a connection waits for `is_finished`
    /// before it treats the socket as shut.
    pub fn close(&self) {
        if self.says_end() {
            self.core.cancelled.store(true, Ordering::Release);
        } else {
            self.core.stop("cancelled");
        }
        self.core.link.notify();
    }

    /// The task published its terminal facts and left its reactor.
    #[inline]
    pub fn is_finished(&self) -> bool {
        self.core.link.is_finished()
    }

    /// Returns false while the task runs. Nothing is left to reap after it.
    #[inline]
    pub fn join_finished(&mut self) -> bool {
        self.is_finished()
    }

    /// Whether the client has closed its side, or the transport is done: only
    /// what it sent before may still be read. The reactor says so before it
    /// lists the connection as ready, under the lock of the list.
    pub(crate) fn client_left(&self) -> bool {
        self.core.input_closed.load(Ordering::Relaxed) || self.is_finished()
    }

    /// Whether the connection ends because others need the room that it holds.
    pub(crate) fn ended_for_room(&self) -> bool {
        self.core.ended_for_room.load(Ordering::Relaxed)
    }

    /// The transport ends the connection for its room (tests).
    #[cfg(test)]
    pub(crate) fn end_for_its_room(&self) {
        self.core.ended_for_room.store(true, Ordering::Relaxed);
    }

    /// Whether the peer ended its input while the transport still writes:
    /// what it sent is all in the lane towards the core.
    pub fn input_ended(&self) -> bool {
        self.core.input_ended.load(Ordering::Acquire)
    }

    /// Whether the output queue refused a frame of the core for want of
    /// room and has written none since (the flag that wakes the core).
    #[inline]
    pub fn output_refused(&self) -> bool {
        #[cfg(test)]
        if let OutboundTx::Std(_) = &self.outgoing.sender {
            return false;
        }
        self.core.coordinator_waiter.load(Ordering::Acquire)
    }

    /// Whether its packets count in the room of those that arrive, until the
    /// core gives their bytes back (`settle_input`).
    #[inline]
    pub fn counts_input(&self) -> bool {
        #[cfg(test)]
        if self.uses_std_channel() {
            return false;
        }
        self.core.counts_input()
    }

    /// The bytes that it holds of the packets that arrive.
    #[cfg(test)]
    pub(crate) fn held_input(&self) -> usize {
        room::Holder::held(&*self.core).all()
    }

    /// Those of them that are of whole packets, which the core has not admitted.
    #[cfg(test)]
    pub(crate) fn whole_input(&self) -> usize {
        room::Holder::held(&*self.core).whole
    }

    /// `ConnCore::open_input`.
    pub fn open_input(&self, own: u32) {
        self.core.open_input(own);
    }

    /// `ConnCore::run_exchanges`.
    pub(crate) fn run_exchanges(&self, version: codec::Version, size: u16) {
        self.core.run_exchanges(version, size);
    }

    /// `ConnCore::judge_exchanges`.
    pub(crate) fn judge_exchanges(&self, reads: impl Fn(&[u8]) -> bool) -> u64 {
        self.core.judge_exchanges(reads)
    }

    /// `ConnCore::settle_input`.
    #[cfg(test)]
    pub(crate) fn settle_input(&self, bytes: u32, owed: Owes) {
        self.core.settle_input(bytes, owed);
    }

    /// `ConnCore::settle_answers`.
    #[inline]
    pub(crate) fn settle_answers(&self, bytes: i32, unread: u32, owed: Owes) {
        self.core.settle_answers(bytes, unread, owed);
    }

    /// The frames the output queue can take now, read under its lock;
    /// `None` for a test's own channel, whose room is not known.
    pub fn output_room(&self) -> Option<usize> {
        #[cfg(test)]
        if let OutboundTx::Std(_) = &self.outgoing.sender {
            return None;
        }
        self.core.outgoing.lock().ok().map(|state| state.places())
    }

    pub fn terminal_reason(&self) -> Option<&'static str> {
        self.core
            .to_core
            .lock()
            .ok()
            .and_then(|state| state.terminal)
            .map(|end| end.code)
    }

    pub fn terminal_observed_ns(&self) -> Option<u64> {
        #[cfg(feature = "model-trace")]
        self.core.trace_removed();
        self.core
            .to_core
            .lock()
            .ok()
            .and_then(|state| state.terminal)?
            .observed_ns
    }

    #[inline]
    pub fn send_buffer_bytes(&self) -> usize {
        self.core.send_buffer as usize
    }

    #[cfg(all(test, feature = "model-trace"))]
    #[inline]
    pub fn takeover_handle(&self) -> TakeoverHandle {
        TakeoverHandle {
            core: self.core.clone(),
        }
    }

    /// Mark the peer as leaving even if CONNECT still awaits its store answer.
    pub fn mark_leaving(&self) {
        self.core.mark_leaving();
    }

    /// `mark_leaving` was said.
    pub fn is_leaving(&self) -> bool {
        self.core.is_leaving()
    }

    /// Prevent new frames from entering the queue.
    #[inline]
    pub fn mark_closing(&self) {
        self.core.mark_closing();
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.close();
        self.core.drop_input();
        #[cfg(not(test))]
        {
            if let Ok(mut state) = self.core.to_core.lock() {
                state.alive &= !(ALIVE_IN_RX | ALIVE_WRITTEN_RX | ALIVE_PROG_RX);
            }
            if let Ok(mut out) = self.core.outgoing.lock() {
                out.tx_alive = false;
                self.core.outgoing_pending.store(true, Ordering::Release);
            }
            self.core.link.notify();
        }
    }
}
