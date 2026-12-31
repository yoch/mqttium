//! The task of a connection without TLS, which a reactor runs.

use super::*;

/// The deadlines of a turn: the earliest one it reports.
#[inline]
pub(super) fn earliest(deadlines: impl IntoIterator<Item = Option<Instant>>) -> Option<Instant> {
    deadlines.into_iter().flatten().min()
}

/// One plain TCP connection task (~80 bytes when idle, zero heap buffers),
/// whose packets stand on the socket in `F`.
pub(super) struct Task<F = Plain> {
    pub(super) core: Arc<ConnCore>,
    pub(super) framing: F,
    pub(super) clock: Arc<BrokerClock>,
    pub(super) leftover: Option<Box<Leftover>>,
    pub(super) parser: Parser,
    pub(super) stalled: Option<Box<StalledState>>,
    pub(super) active: Option<Box<Active>>,
    /// Readiness to read is owed: set when the task starts and whenever its
    /// reactor reports the socket readable (`Driven::readable`), cleared
    /// when a read returns EAGAIN. A turn run for another reason (a frame
    /// to write, a returned credit with nothing left unread, a deadline)
    /// does not call `recv` on a socket it already drained.
    pub(super) read_owed: bool,
    /// A short read ends the read debt (`input_turn`), in both threaded and
    /// single-owner modes for freshly accepted broker sockets, since both drive
    /// plain TCP tasks through `Loop::wait_with` -> `Driven::readable(must_drain)`.
    /// Sound while no edge reported the end of the stream, an error, or TCP
    /// urgent data (`EPOLLRDHUP`, `EPOLLHUP`, `EPOLLERR`, `EPOLLPRI`), which
    /// clears this rule for the rest of the task's life (`Driven::readable`).
    /// Disabled on publicly adopted streams whose prior owner could have
    /// consumed `MSG_OOB` and cleared `EPOLLPRI` ahead of queued ordinary bytes.
    pub(super) short_rests: bool,
    /// Whether this task may run under a reactor pass's `CoreWakeHold`. True
    /// only when the broker proved `clock` is the host `SystemClock`, so turn 0
    /// cannot invoke a caller-supplied `SessionClock` that might wait for a
    /// coordinator wake held from an earlier peer.
    pub(super) may_hold_wakes: bool,
    /// The frames taken from the output lane and the watermark published.
    pub(super) watermark: Watermark,
    #[cfg(test)]
    pub(super) paused: Option<Instant>,
}

impl<F: Framing> Task<F> {
    /// Holds the completion of a correlated frame while a test asks for it.
    #[cfg(test)]
    fn held_by_test(&mut self) -> bool {
        if self.core.pause_progress.load(Ordering::Acquire)
            && self.paused.get_or_insert_with(Instant::now).elapsed() <= Duration::from_secs(2)
        {
            self.core.progress_waiting.store(true, Ordering::Release);
            return true;
        }
        self.paused = None;
        self.core.progress_waiting.store(false, Ordering::Release);
        false
    }

    /// The earliest instant at which a turn fires a timer of the task: the next
    /// attempt of an unfinished frame, at its limit at the latest, and, while
    /// none of its bytes has left, its message expiry (`write_attempt`), the
    /// wait of refused receipts (`ConnCore::flush_reports`) and, while the
    /// input turn reaches the parser, the partial packet's (`Parser::packet`).
    pub(super) fn deadline(&self, input_open: bool) -> Option<Instant> {
        let unfinished = self.active.as_ref().filter(|active| !active.written);
        let write = unfinished.map(|active| {
            let limit = self.core.next_attempt(active.advanced, active.tried);
            let expiry = (active.offset == 0)
                .then(|| active.frame.expiry.as_deref().copied())
                .flatten()
                .and_then(|expiry| first_byte_expiry(expiry, self.clock.as_ref()));
            expiry.map_or(limit, |expiry| expiry.min(limit))
        });
        // A completion a test holds is released after two seconds.
        #[cfg(test)]
        let write = write.or_else(|| {
            self.active
                .as_ref()
                .filter(|active| active.written)
                .and(self.paused)
                .map(|paused| paused + Duration::from_secs(2) + Duration::from_millis(1))
        });
        earliest([
            write,
            self.stalled.as_ref().and_then(|s| s.reports_deadline()),
            input_open.then(|| self.parser.deadline()).flatten(),
            self.parser.reading.looks_at,
        ])
    }

    #[inline]
    fn has_stalled_reports(&self) -> bool {
        self.stalled.as_ref().is_some_and(|s| !s.reports.is_empty())
    }

    pub(super) fn output_turn(
        &mut self,
        scratch: &mut ReactorScratch,
    ) -> Result<bool, &'static str> {
        let mut progressed = false;
        let mut written = 0usize;
        scratch.reports_batch.clear();
        for _ in 0..BURST {
            if written >= TURN_BYTES {
                break;
            }
            if self.active.is_none()
                && let Some(own) = self.framing.own()
            {
                self.active = Some(Box::new(Active::new(own)));
            }
            if self.active.is_none() {
                if self.has_stalled_reports() {
                    break;
                }
                #[cfg(test)]
                let allow_coalesce = !self.core.pause_progress.load(Ordering::Acquire);
                #[cfg(not(test))]
                let allow_coalesce = true;
                self.core
                    .pop_outgoing_batch(
                        &mut scratch.write_batch,
                        allow_coalesce,
                        COALESCE_BYTES,
                        MAX_COALESCE_FRAMES,
                    )
                    .map_err(|()| "output_producer_closed")?;
                if scratch.write_batch.is_empty() {
                    break;
                }
                self.watermark.took(scratch.write_batch.len());
                if scratch.write_batch.len() == 1 && !F::copies(&scratch.write_batch[0]) {
                    let mut frame = scratch.write_batch.pop().expect("len == 1");
                    F::wrap(&mut frame);
                    // Fast path: non-expiring single frame completing in one non-blocking write.
                    if frame.expiry.is_none() {
                        let total = frame.total_len();
                        if total > MAX_WRITE_BYTES {
                            self.active = Some(Box::new(Active::new(frame)));
                            return Err("output_packet_too_large");
                        }
                        if self.core.is_cancelled() {
                            self.active = Some(Box::new(Active::new(frame)));
                            return Err("cancelled");
                        }
                        #[cfg(feature = "model-trace")]
                        self.core.trace_takeover_task("Check", frame.correlation);
                        let (head, tail) = joined(
                            &frame.bytes,
                            frame.payload.as_ref().map_or(&[], SharedBytes::as_slice),
                            &mut scratch.coalesce_bytes,
                        );
                        let write_res = self.core.send_bytes(head, tail);
                        if let Ok(count) = &write_res {
                            reactor::note_bytes(*count);
                        }
                        #[cfg(feature = "model-trace")]
                        if let Ok(count) = &write_res
                            && *count > 0
                            && *count <= total
                        {
                            self.core.trace("task", || {
                                credit_record(
                                    "Start",
                                    serde_json::json!({
                                        "frames": [frame_id(frame.correlation)],
                                    }),
                                )
                            });
                        }
                        match write_res {
                            Ok(count) if count == total => {
                                #[cfg(feature = "model-trace")]
                                self.core.trace_takeover_task("Write", frame.correlation);
                                progressed = true;
                                written += total;
                                #[cfg(test)]
                                if frame.correlation.is_some()
                                    && (frame.report != WriteReport::None || frame.live.is_some())
                                    && self.held_by_test()
                                {
                                    let mut act = Active::new(frame);
                                    act.offset = total;
                                    act.written = true;
                                    self.active = Some(Box::new(act));
                                    break;
                                }
                                #[cfg(feature = "model-trace")]
                                self.core.trace("task", || {
                                    credit_record(
                                        "Complete",
                                        serde_json::json!({ "frames": [frame_id(frame.correlation)] }),
                                    )
                                });
                                if let Some(kept) = Kept::alone::<F>(frame) {
                                    kept.written(
                                        &mut scratch.reports_batch,
                                        &mut scratch.left,
                                        &mut scratch.traffic,
                                    );
                                }
                                if scratch.reports_batch.len() >= BURST {
                                    self.core.flush_reports(
                                        &mut scratch.reports_batch,
                                        &mut self.stalled,
                                    )?;
                                }
                                continue;
                            }
                            Ok(0) => {
                                self.active = Some(Box::new(Active::new(frame)));
                                return Err("write_zero");
                            }
                            Ok(count) if count > total => {
                                self.active = Some(Box::new(Active::new(frame)));
                                return Err("invalid_write_progress");
                            }
                            Ok(count) => {
                                let mut act = Active::new(frame);
                                act.offset = count;
                                self.active = Some(Box::new(act));
                                progressed = true;
                                continue;
                            }
                            // A signal: nothing left, and the socket's room
                            // is unknown. The time of the write starts now,
                            // and the attempt below asks again at once.
                            Err(err) if err.kind() == io::ErrorKind::Interrupted => {
                                self.active = Some(Box::new(Active::new(frame)));
                                progressed = true;
                                continue;
                            }
                            Err(err) if retryable(&err) => {
                                self.active = Some(Box::new(Active::new(frame)));
                                break;
                            }
                            Err(_) => {
                                self.active = Some(Box::new(Active::new(frame)));
                                return Err("write_io");
                            }
                        }
                    } else {
                        self.active = Some(Box::new(Active::new(frame)));
                        progressed = true;
                    }
                } else {
                    // Coalesced batch fast path: flatten into reusable scratch bytes
                    // (zero heap allocation when the single write succeeds).
                    scratch.coalesce_bytes.clear();
                    F::begin(&scratch.write_batch, &mut scratch.coalesce_bytes);
                    for f in &scratch.write_batch {
                        f.append_to_vec(&mut scratch.coalesce_bytes);
                    }
                    let total = scratch.coalesce_bytes.len();
                    let materialize =
                        |batch: &mut Vec<Write>, bytes: &[u8], offset: usize| -> Box<Active> {
                            let mut act = Active::new(Write {
                                correlation: None,
                                bytes: FrameBytes::from(bytes.to_vec()),
                                payload: None,
                                expiry: None,
                                report: WriteReport::None,
                                live: None,
                            });
                            act.batch = batch.drain(..).map(Kept::from).collect();
                            act.offset = offset;
                            Box::new(act)
                        };
                    if self.core.is_cancelled() {
                        self.active = Some(materialize(
                            &mut scratch.write_batch,
                            &scratch.coalesce_bytes,
                            0,
                        ));
                        return Err("cancelled");
                    }
                    let coalesced = self.core.send_bytes(&scratch.coalesce_bytes, &[]);
                    if let Ok(count) = &coalesced {
                        reactor::note_bytes(*count);
                    }
                    #[cfg(feature = "model-trace")]
                    if let Ok(count) = &coalesced
                        && *count > 0
                        && *count <= total
                    {
                        let frames: Vec<String> = scratch
                            .write_batch
                            .iter()
                            .map(|frame| frame_id(frame.correlation))
                            .collect();
                        self.core.trace("task", || {
                            credit_record("Start", serde_json::json!({ "frames": frames }))
                        });
                        if *count == total {
                            self.core.trace("task", || {
                                credit_record("Complete", serde_json::json!({ "frames": frames }))
                            });
                        }
                    }
                    match coalesced {
                        Ok(count) if count == total => {
                            progressed = true;
                            written += total;
                            for frame in scratch.write_batch.drain(..) {
                                Kept::from(frame).written(
                                    &mut scratch.reports_batch,
                                    &mut scratch.left,
                                    &mut scratch.traffic,
                                );
                            }
                            if scratch.reports_batch.len() >= BURST {
                                self.core
                                    .flush_reports(&mut scratch.reports_batch, &mut self.stalled)?;
                            }
                            continue;
                        }
                        Ok(0) => {
                            self.active = Some(materialize(
                                &mut scratch.write_batch,
                                &scratch.coalesce_bytes,
                                0,
                            ));
                            return Err("write_zero");
                        }
                        Ok(count) if count > total => {
                            self.active = Some(materialize(
                                &mut scratch.write_batch,
                                &scratch.coalesce_bytes,
                                0,
                            ));
                            return Err("invalid_write_progress");
                        }
                        Ok(count) => {
                            self.active = Some(materialize(
                                &mut scratch.write_batch,
                                &scratch.coalesce_bytes,
                                count,
                            ));
                            progressed = true;
                            continue;
                        }
                        // As for a single frame: its time starts now.
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => {
                            self.active = Some(materialize(
                                &mut scratch.write_batch,
                                &scratch.coalesce_bytes,
                                0,
                            ));
                            progressed = true;
                            continue;
                        }
                        Err(err) if retryable(&err) => {
                            self.active = Some(materialize(
                                &mut scratch.write_batch,
                                &scratch.coalesce_bytes,
                                0,
                            ));
                            break;
                        }
                        Err(_) => {
                            self.active = Some(materialize(
                                &mut scratch.write_batch,
                                &scratch.coalesce_bytes,
                                0,
                            ));
                            return Err("write_io");
                        }
                    }
                }
            }
            let active = self.active.as_mut().expect("frame taken above");
            if !active.written {
                #[cfg(feature = "model-trace")]
                let correlation = active.frame.correlation;
                let sender = &self.core;
                #[cfg(feature = "model-trace")]
                let unstarted = active.offset == 0;
                let attempt = write_attempt(
                    active,
                    &self.core.cancelled,
                    self.clock.as_ref(),
                    &|| sender.write_now(),
                    &|advanced| sender.write_limit(advanced),
                    &mut |head, tail| {
                        let written = sender.send_bytes(head, tail);
                        if let Ok(count) = &written {
                            reactor::note_bytes(*count);
                        }
                        written
                    },
                );
                #[cfg(feature = "model-trace")]
                if unstarted && active.offset > 0 {
                    self.core.trace("task", || {
                        credit_record("Start", serde_json::json!({ "frames": active.frames() }))
                    });
                }
                match attempt {
                    Ok(Attempt::Done) => active.written = true,
                    Ok(Attempt::Advanced) => {
                        progressed = true;
                        continue;
                    }
                    Ok(Attempt::Blocked) => break,
                    // Runnable at once, within its limit (judged after this
                    // attempt): the next attempt of this turn checks expiry
                    // first. The turn's burst bounds the attempts, and its
                    // progress has the reactor run the task again behind the
                    // other ready ones.
                    Ok(Attempt::Interrupted) => {
                        progressed = true;
                        continue;
                    }
                    Err(WriteFailure::NotStarted) => {
                        #[cfg(feature = "model-trace")]
                        self.core.trace("task", || {
                            credit_record(
                                "NotStarted",
                                serde_json::json!({ "frames": [frame_id(correlation)] }),
                            )
                        });
                        let mut active = self.active.take().expect("frame judged above");
                        self.core.exchange_did_not_begin(&mut active.frame);
                        let expired = Kept::from(active.frame).expired(&mut scratch.left);
                        scratch.reports_batch.push(Report::Written(expired));
                        progressed = true;
                        self.core
                            .flush_reports(&mut scratch.reports_batch, &mut self.stalled)?;
                        continue;
                    }
                    Err(WriteFailure::Failed(code)) => return Err(code),
                }
            }
            let active = self.active.as_ref().expect("frame written above");
            #[cfg(feature = "model-trace")]
            let frames = active.frames();
            if active.batch.is_empty() {
                #[cfg(test)]
                if active.frame.correlation.is_some() {
                    let told =
                        active.frame.report != WriteReport::None || active.frame.live.is_some();
                    if told && self.held_by_test() {
                        if !scratch.reports_batch.is_empty() {
                            self.core
                                .flush_reports(&mut scratch.reports_batch, &mut self.stalled)?;
                        }
                        break;
                    }
                }
                #[cfg(feature = "model-trace")]
                self.core.trace("task", || {
                    credit_record("Complete", serde_json::json!({ "frames": frames }))
                });
                let active = self.active.take().expect("frame written above");
                if let Some(kept) = Kept::alone::<F>(active.frame) {
                    kept.written(
                        &mut scratch.reports_batch,
                        &mut scratch.left,
                        &mut scratch.traffic,
                    );
                }
            } else {
                #[cfg(feature = "model-trace")]
                self.core.trace("task", || {
                    credit_record("Complete", serde_json::json!({ "frames": frames }))
                });
                let completed = self.active.take().expect("active batch");
                for kept in completed.batch {
                    kept.written(
                        &mut scratch.reports_batch,
                        &mut scratch.left,
                        &mut scratch.traffic,
                    );
                }
            }
            progressed = true;
            if !scratch.reports_batch.is_empty() {
                self.core
                    .flush_reports(&mut scratch.reports_batch, &mut self.stalled)?;
            }
        }
        if !scratch.reports_batch.is_empty() {
            self.core
                .flush_reports(&mut scratch.reports_batch, &mut self.stalled)?;
        }
        Ok(progressed)
    }

    pub(super) fn input_turn(
        &mut self,
        scratch: &mut ReactorScratch,
    ) -> Result<bool, &'static str> {
        let reads = self.core.reads(&mut self.parser.reading);
        if reads == Reads::Over {
            self.leftover = None;
            self.read_owed = false;
            return self.core.end_input_for_room(
                &mut self.parser,
                &mut scratch.incoming_batch,
                &mut self.stalled,
                "read_io",
            );
        }
        if self.parser.input_ended() {
            let probe = std::mem::take(&mut self.read_owed);
            return self
                .core
                .ended_input_turn(&mut self.stalled, probe, "read_io");
        }
        // A partial packet at its deadline is judged only after a read: the
        // rest may be in the socket with no readiness reported to this turn
        // (a poll interrupted by a stop and continue of the process returns
        // no event, and its deadline still runs the task). One read, at the
        // deadline only.
        if !self.read_owed
            && self
                .parser
                .deadline()
                .is_some_and(|at| at <= Instant::now())
        {
            self.read_owed = true;
        }
        if !self.read_owed
            && self.leftover.is_none()
            && self.stalled.is_none()
            && self.parser.is_idle()
        {
            return Ok(false);
        }
        let mut progressed = false;
        if let Some(st) = self.stalled.as_mut()
            && !st.held.is_empty()
        {
            let before = st.held.len();
            let drained = self.core.flush_held_incoming(st)?;
            progressed |= st.held.len() < before;
            if st.is_empty() {
                self.stalled = None;
            }
            if !drained {
                return Ok(progressed);
            }
        }
        if reads == Reads::Not {
            if self.core.input_closed.load(Ordering::Relaxed) {
                let held = self.leftover.as_deref().map_or(0, Leftover::len);
                let ended = self.core.end_input_cut_short(
                    &mut self.parser,
                    &mut scratch.incoming_batch,
                    &mut self.stalled,
                    (held, 0),
                    "read_io",
                )?;
                if ended {
                    self.leftover = None;
                    self.read_owed = false;
                }
                progressed |= ended;
            }
            return Ok(progressed);
        }
        scratch.incoming_batch.clear();
        let limit = self.core.incoming_free_slots().clamp(1, BURST);
        // Bytes this turn takes from the socket are not yet recorded heard,
        // nor their packets in the lane (`Connection::may_have_heard_since`).
        if self.read_owed {
            self.core.reading.store(READING, Ordering::SeqCst);
        }
        let mut heard_packet = false;
        // The packets of one read were received together.
        let mut observed: Option<FrameObservation> = None;
        let held = self.leftover.is_some();
        let consumed = self.parser.consumed;
        let mut source = self.framing.source(ScratchSource {
            core: &self.core,
            leftover: &mut self.leftover,
            scratch: &mut scratch.read_buf,
            scratch_start: 0,
            scratch_end: 0,
            short: false,
            may_read: self.read_owed,
            allowed: self.core.allowance(&self.parser),
            drained: false,
            retry: false,
        });
        let mut parse_err: Option<&'static str> = None;
        for _ in 0..limit {
            let before = self.parser.consumed;
            let parsed = self
                .parser
                .packet(&mut source, self.clock.as_ref(), &mut observed);
            match parsed {
                Ok(Some(packet)) => {
                    if matches!(packet, Incoming::Packet { .. }) {
                        heard_packet = true;
                        scratch.traffic.packets_received += 1;
                    }
                    F::socket(&mut source).allowed.ends(&packet);
                    scratch.incoming_batch.push(packet);
                    progressed = true;
                }
                Ok(None) => {
                    progressed |= self.parser.consumed != before;
                    break;
                }
                Err(code) => {
                    parse_err = Some(code);
                    break;
                }
            }
        }
        let moved = F::moved(&source);
        let &mut ScratchSource {
            short,
            retry,
            drained,
            allowed,
            ..
        } = F::socket(&mut source);
        drop(source);
        progressed |= moved || short || retry;
        // On Linux/Android with default 1-byte SO_RCVLOWAT, a short read proves
        // the receive queue held no more at that instant unless an edge also
        // reported EOF, error, or TCP urgent data (`short_rests`).
        if drained || (short && self.short_rests && !retry) {
            self.read_owed = false;
        }
        #[cfg(test)]
        if heard_packet {
            let hook = self.core.before_heard.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        let parsed = self.parser.consumed != consumed;
        (self.core).record_read::<F>(heard_packet, parsed, held, &allowed);
        #[cfg(test)]
        if heard_packet {
            let hook = self.core.after_read_turn.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        // The peer ended its input: reported behind the packets read
        // before, and the transport goes on writing (`Parser::end`).
        let mut ended = false;
        if let Some(code) = parse_err.filter(|code| input_end(code)) {
            parse_err = None;
            self.leftover = None;
            self.read_owed = false;
            scratch.incoming_batch.extend(self.parser.end(code));
            progressed = true;
            ended = true;
        }
        let behind = intake::Behind {
            held: (self.leftover.as_deref()).map_or(0, |left| left.bytes.capacity())
                + self.framing.holds(),
            record: 0,
        };
        progressed |= (self.core).count_input(&mut self.parser, behind, allowed)?;
        if !scratch.incoming_batch.is_empty() {
            self.core
                .push_incoming_batch(&mut scratch.incoming_batch, &mut self.stalled)?;
        }
        if ended {
            self.core.enter_input_end("read_io")?;
        }
        if let Some(code) = parse_err {
            return Err(code);
        }
        Ok(progressed)
    }

    /// A turn of a connection that goes on.
    fn serve(&mut self, scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
        if self.core.is_cancelled() {
            return Err("cancelled");
        }
        scratch.reports_batch.clear();
        let mut progress = self
            .core
            .flush_reports(&mut scratch.reports_batch, &mut self.stalled)?;
        let turned = self.output_turn(scratch);
        self.core.say_left(&mut scratch.left);
        match turned {
            Ok(moved) => {
                progress |= moved;
                let in_progress = match &self.active {
                    Some(active) if !self.framing.writes_own() => active.batch.len().max(1),
                    _ => 0,
                };
                let held = self.has_stalled_reports();
                self.watermark.advance(&self.core, in_progress, held);
                let leaves = self.active.is_some() && !held;
                self.core.note_output(leaves);
                if leaves {
                    self.core.give_room()?;
                }
            }
            Err(code) => {
                // A successful write can precede this failure in the same
                // turn. Publish its evidence before finish_task emits
                // failures for the remaining correlated writes.
                if !scratch.reports_batch.is_empty() {
                    let _ = self
                        .core
                        .flush_reports(&mut scratch.reports_batch, &mut self.stalled);
                }
                return Err(code);
            }
        }
        #[cfg(test)]
        let input_held = self.core.input_held.load(Ordering::SeqCst);
        #[cfg(not(test))]
        let input_held = false;
        if !input_held {
            let before = self.parser.consumed;
            let turned = self.input_turn(scratch);
            scratch.traffic.read(before, self.parser.consumed);
            progress |= turned?;
        }
        let settled = !input_held
            && !self.read_owed
            && self.leftover.is_none()
            && self.active.is_none()
            && !self.framing.owes()
            && self.stalled.is_none()
            && self.parser.is_idle()
            && !self.core.outgoing_pending.load(Ordering::Acquire);
        let input_open = (self.core).note_input(
            &self.parser,
            self.stalled.as_deref(),
            self.leftover.is_some(),
        ) && !input_held;
        Ok(Turn {
            progress,
            deadline: self.deadline(input_open),
            settled,
        })
    }
}

impl<F: Framing> Driven for Task<F> {
    fn descriptor(&self) -> RawFd {
        self.core.stream.as_raw_fd()
    }

    fn readable(&mut self, must_drain: bool) {
        self.read_owed = true;
        // The edge carried EOF, an error, or TCP urgent data (`EPOLLPRI`): a
        // short read can stop ahead of queued ordinary bytes or EOF with no
        // further edge, so the task falls back to confirming reads for life.
        if must_drain {
            self.short_rests = false;
        }
    }

    fn input_closed(&mut self) {
        self.core.input_closed.store(true, Ordering::Relaxed);
    }

    fn wants_priority_events(&self) -> bool {
        self.short_rests
    }

    fn may_hold_core_wakes(&self) -> bool {
        self.may_hold_wakes
    }

    fn turn(&mut self, scratch: &mut ReactorScratch) -> Result<Turn, &'static str> {
        if let Some(turn) = self.framing.ending(&self.core) {
            return turn;
        }
        self.serve(scratch).or_else(|code| {
            // Inside a frame, the client would take more bytes for a part of it.
            if self.active.is_none()
                && let Some(last) = self.framing.end(&self.core, code)
            {
                self.framing.ends(Ending::new(code, last.to_vec()));
            }
            self.framing.ending(&self.core).unwrap_or(Err(code))
        })
    }

    fn finish(self: Box<Self>, code: &'static str) {
        let mut task = *self;
        #[cfg(feature = "model-trace")]
        task.core.trace("task", || {
            credit_record("End", serde_json::json!({ "code": code }))
        });
        // Its reactor stops, and it had no turn for its last bytes (`turn`).
        if !task.framing.is_ending()
            && task.active.is_none()
            && let Some(last) = task.framing.end(&task.core, code)
        {
            // One attempt, which never waits.
            let _ = task.core.write_socket(&last, &[]);
        }
        // `takeover` records the task's `End` in `stop`, where it installs
        // its terminal reason.
        task.core.stop(code);
        task.core.end_reading(&mut task.parser.reading);
        #[cfg(feature = "model-trace")]
        let mut retired: Vec<String> = Vec::new();
        #[cfg(feature = "model-trace")]
        let offset = task.active.as_ref().map_or(0, |act| act.offset);
        // The whole frames of the write in progress are reported written,
        // before the failures of the rest, each to its owner: those of a
        // batch the socket took in part, or a single frame whose last byte
        // left before the task ended.
        let (mut written, mut left) = (Vec::new(), Left::default());
        let active = match task.active.take() {
            Some(act) if !task.framing.writes_own() => {
                let unwritten = act.retire_written(&mut written, &mut left);
                #[cfg(feature = "model-trace")]
                retired.extend(written.iter().filter_map(|report| match report {
                    Report::Written(Written::Complete { correlation, .. })
                    | Report::Room(Written::Complete { correlation, .. }) => {
                        Some(frame_id(*correlation))
                    }
                    _ => None,
                }));
                unwritten
            }
            _ => Vec::new(),
        };
        #[cfg(feature = "model-trace")]
        task.core.trace("task", || {
            credit_record(
                "Retire",
                serde_json::json!({ "frames": retired, "offset": offset }),
            )
        });
        task.core
            .finish_task_retired(task.stalled, written, left, code, active);
    }

    #[cfg(feature = "model-trace")]
    fn trace_run(&self) -> u64 {
        self.core.trace_run.load(Ordering::Relaxed)
    }

    #[cfg(feature = "model-trace")]
    fn family_core(&self) -> Option<Arc<ConnCore>> {
        (self.core.family_run.load(Ordering::Relaxed) != 0).then(|| Arc::clone(&self.core))
    }

    #[cfg(test)]
    fn planted_finished_first(&self) -> bool {
        self.core.planted_finished_first.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn finish_hold(&self) -> Option<FinishHold> {
        self.core.finish_hold.lock().ok()?.take()
    }
}
