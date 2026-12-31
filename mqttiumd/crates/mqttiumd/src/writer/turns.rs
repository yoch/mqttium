//! One pass of a writer over the lanes of its owners.

use super::*;

/// What the store holds, as the writer's thread left it: the coordinator reads
/// it without a request.
pub(super) struct Mirror {
    /// `StoreBackend::has_expiring_publications()`: without one, the empty
    /// sweeps of `MessageExpiry` neither wake the writer's thread nor take a
    /// place of the control lane.
    pub(super) expiring: AtomicBool,
    pub(super) messages: AtomicU64,
    pub(super) payload_bytes: AtomicU64,
    pub(super) retained: AtomicU64,
}

impl Mirror {
    pub(super) fn new() -> Self {
        Self {
            expiring: AtomicBool::new(true),
            messages: AtomicU64::new(0),
            payload_bytes: AtomicU64::new(0),
            retained: AtomicU64::new(0),
        }
    }

    /// The writer's thread changed `store`. A store that cannot be read leaves
    /// the numbers of the messages as they were.
    #[inline]
    fn follow(&self, store: &StoreBackend) {
        if let Ok(held) = store.held().map(StoredMessages::from) {
            self.messages.store(held.count, Ordering::Relaxed);
            (self.payload_bytes).store(held.payload_bytes, Ordering::Relaxed);
            self.retained.store(held.retained, Ordering::Relaxed);
        }
        self.expiring
            .store(store.has_expiring_publications(), Ordering::Release);
    }

    pub(super) fn messages(&self) -> StoredMessages {
        StoredMessages {
            count: self.messages.load(Ordering::Relaxed),
            payload_bytes: self.payload_bytes.load(Ordering::Relaxed),
            retained: self.retained.load(Ordering::Relaxed),
        }
    }
}

pub(super) struct OwnerLane {
    pub(super) rx: crate::wake::LaneReceiver<Request>,
    pub(super) rtx: crate::wake::LaneSender<Response>,
    pub(super) crx: crate::wake::LaneReceiver<ControlRequest>,
    pub(super) cctx: crate::wake::LaneSender<ControlResponse>,
    pub(super) wake: crate::wake::Wake,
    pub(super) pending: VecDeque<Response>,
    pub(super) pending_control: VecDeque<ControlResponse>,
    pub(super) staged_control: Option<ControlRequest>,
}

impl OwnerLane {
    pub(super) fn new(
        rx: crate::wake::LaneReceiver<Request>,
        rtx: crate::wake::LaneSender<Response>,
        crx: crate::wake::LaneReceiver<ControlRequest>,
        cctx: crate::wake::LaneSender<ControlResponse>,
        wake: crate::wake::Wake,
    ) -> Self {
        Self {
            rx,
            rtx,
            crx,
            cctx,
            wake,
            pending: VecDeque::new(),
            pending_control: VecDeque::new(),
            staged_control: None,
        }
    }
}

/// What the writer thread starts from: its start-up parameters and the
/// writer's side of every lane.
pub(crate) struct WriterStart {
    pub(super) path: PathBuf,
    pub(super) clock: Arc<dyn SessionClock>,
    pub(super) system_clock: bool,
    pub(super) policy: Option<mqttiumd_store_sqlite::StoragePolicy>,
    pub(super) require_existing: bool,
    pub(super) storage_mode: StorageMode,
    pub(super) btx: mpsc::SyncSender<Result<Boot, Failure>>,
    /// Counts what the opening of the store completes (`Writer::opening`).
    pub(super) opening: Progress,
    /// Counts what the writer completes at the stop (`Writer::ending`).
    pub(super) ending: Progress,
    pub(super) lane: OwnerLane,
    pub(super) requests: crate::wake::Wake,
    pub(super) save: crate::signals::Request,
    pub(super) events: Events,
    pub(super) hooks: Hooks,
    pub(super) cancel: Arc<AtomicBool>,
    pub(super) worker_mirror: Arc<Mirror>,
    pub(super) worker_resolve_pending: Arc<AtomicUsize>,
    pub(super) worker_entered: Arc<AtomicBool>,
    pub(super) idle: Option<Duration>,
    /// The access policy the store's retained replay serves under from its
    /// first command (`None`: allow-all until a reconcile installs one).
    pub(super) access: Option<mqttiumd_contract::access::SharedAccess>,
    /// The limits the store opens under.
    pub(super) limits: RunLimits,
    /// What the start does about the civil clock of the machine.
    pub(super) clock_start: ClockStart,
}

impl WriterStart {
    /// This start-up, its `log` store checkpointing at `bytes`.
    #[cfg(test)]
    pub(crate) fn with_log_checkpoint_bytes(mut self, bytes: u64) -> Self {
        self.limits.log_checkpoint_bytes = Some(bytes);
        self
    }

    /// The writer thread's body.
    pub(super) fn run(self) -> Result<(), Failure> {
        let Some(mut writer) = self.boot() else {
            return Ok(());
        };
        loop {
            let turn = writer.turn();
            writer.announce_cancel();
            match turn {
                WriterTurn::Again => {}
                WriterTurn::Wait { timeout, .. } => {
                    #[cfg(feature = "bench-stats")]
                    {
                        writer.bench_stats.wait_returns += 1;
                    }
                    writer.requests.wait_for(timeout);
                }
                WriterTurn::Exit(result) => {
                    #[cfg(feature = "bench-stats")]
                    writer.bench_stats.emit();
                    return result;
                }
            }
        }
    }

    /// The thread's start-up: opens the store and offers the boot to the
    /// owner. `None` where the thread ends there, its result `Ok(())`.
    pub(crate) fn boot(self) -> Option<WriterLoop> {
        let WriterStart {
            path,
            clock,
            system_clock,
            policy,
            require_existing,
            storage_mode,
            btx,
            opening,
            ending,
            lane,
            requests,
            save,
            events,
            hooks,
            cancel,
            worker_mirror,
            worker_resolve_pending,
            worker_entered,
            idle,
            access,
            limits,
            clock_start,
        } = self;
        let opened = bootstrap_bound(
            &opening,
            &path,
            clock,
            system_clock,
            policy,
            require_existing,
            storage_mode,
            limits,
            ClockWait {
                given: clock_start,
                events: Some(&events),
            },
        );
        let (store, boot) = match opened {
            Ok(value) => value,
            Err(error) => {
                let _ = btx.send(Err(error));
                return None;
            }
        };
        let mut store = store;
        if let Some(access) = access {
            store.set_access_policy(access);
        }
        #[cfg(feature = "test-hooks")]
        log_test_controls(&mut store, &hooks);
        worker_mirror.follow(&store);
        if btx.send(Ok(boot)).is_err() {
            return None;
        }
        worker_entered.store(true, Ordering::Release);
        // Barriers and one-shot controls of a test run address one
        // command at a time: no group is formed while they exist.
        let group = if hooks.directory.is_some() || group_of_one_for_test() {
            1
        } else {
            GROUP
        };
        Some(WriterLoop {
            service: Service::new(store, events, hooks, cancel),
            lane,
            requests,
            save,
            worker_mirror,
            worker_resolve_pending,
            idle,
            group,
            stopped: None,
            members: Vec::with_capacity(group),
            deferred_reads: VecDeque::new(),
            replay_pages: VecDeque::new(),
            pages_time: Duration::ZERO,
            rx_buf: VecDeque::new(),
            cancel_announced: false,
            ending,
            #[cfg(feature = "test-hooks")]
            duplicate_control: None,
            #[cfg(feature = "bench-stats")]
            bench_stats: BenchWriterStats::new(),
        })
    }
}

#[cfg(feature = "bench-stats")]
pub(super) struct BenchWriterStats {
    pub(super) started: Instant,
    turns: u64,
    wait_returns: u64,
    pub(super) groups: u64,
    pub(super) members: u64,
    /// Buckets: 1, 2, 3..4, 5..8, 9..16, 17..32, 33..64, 65..128, 129+
    group_buckets: [u64; 9],
    apply_group_ns_total: u64,
    apply_group_ns_max: u64,
    /// `(elapsed_ms, wal_len_before, pause_us)` whenever `LogStore` compacts inline.
    checkpoints: Vec<(u64, u64, u64)>,
}

#[cfg(feature = "bench-stats")]
impl BenchWriterStats {
    pub(super) fn new() -> Self {
        Self {
            started: Instant::now(),
            turns: 0,
            wait_returns: 0,
            groups: 0,
            members: 0,
            group_buckets: [0; 9],
            apply_group_ns_total: 0,
            apply_group_ns_max: 0,
            checkpoints: Vec::new(),
        }
    }

    fn record_group(
        &mut self,
        len: usize,
        dur: Duration,
        wal_before: Option<u64>,
        wal_after: Option<u64>,
    ) {
        self.groups += 1;
        self.members += len as u64;
        let b = match len {
            0 | 1 => 0,
            2 => 1,
            3..=4 => 2,
            5..=8 => 3,
            9..=16 => 4,
            17..=32 => 5,
            33..=64 => 6,
            65..=128 => 7,
            _ => 8,
        };
        self.group_buckets[b] += 1;
        let ns = u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX);
        self.apply_group_ns_total = self.apply_group_ns_total.saturating_add(ns);
        self.apply_group_ns_max = self.apply_group_ns_max.max(ns);
        if let (Some(before), Some(after)) = (wal_before, wal_after)
            && after < before
        {
            let elapsed_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
            self.checkpoints.push((elapsed_ms, before, ns / 1_000));
        }
    }

    pub(super) fn emit(&self) {
        let payload = json!({
            "turns": self.turns,
            "wait_returns": self.wait_returns,
            "groups": self.groups,
            "members": self.members,
            "mean_group": if self.groups == 0 { 0.0 } else { self.members as f64 / self.groups as f64 },
            "wakes_per_member": if self.members == 0 { 0.0 } else { self.wait_returns as f64 / self.members as f64 },
            "group_buckets_1_2_4_8_16_32_64_128_256": self.group_buckets,
            "mean_group_us": if self.groups == 0 { 0.0 } else { self.apply_group_ns_total as f64 / 1e3 / self.groups as f64 },
            "max_group_us": self.apply_group_ns_max as f64 / 1e3,
            "checkpoints_ms_wal_us": self.checkpoints,
        });
        let line = format!("BENCH_WRITER_STATS {payload}\n");
        if let Ok(path) = std::env::var("MQTTIUMD_BENCH_STATS_PATH") {
            let _ = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .and_then(|mut f| std::io::Write::write_all(&mut f, line.as_bytes()));
        } else {
            eprint!("{line}");
        }
    }
}

/// What one pass of the writer's loop asks of whoever runs it.
pub(crate) enum WriterTurn {
    /// Run the next pass at once.
    Again,
    /// Wait on `WriterLoop::requests` for a signal or `timeout`, if it has
    /// one, then run the next pass. `stalled`: an owner's reply lane is
    /// full; the owner's receive that frees a place signals the writer.
    Wait {
        timeout: Option<Duration>,
        #[cfg_attr(
            not(test),
            expect(dead_code, reason = "the thread waits the same way either way")
        )]
        stalled: bool,
    },
    /// The writer stopped with this result; no pass follows.
    Exit(Result<(), Failure>),
}

#[cfg(test)]
impl WriterTurn {
    /// The wait this pass asks for: `None` for none, `Some(None)` for a
    /// wait only a signal ends, `Some(Some(bound))` for one also bounded.
    pub(crate) fn wait_bound(&self) -> Option<Option<Duration>> {
        match self {
            Self::Wait { timeout, .. } => Some(*timeout),
            _ => None,
        }
    }
}

/// The writer thread's state from one pass of its loop to the next: what the
/// thread owned once its store was open.
pub(crate) struct WriterLoop {
    pub(super) service: Service,
    pub(super) lane: OwnerLane,
    /// Signalled by every request lane; the writer waits on it.
    pub(super) requests: crate::wake::Wake,
    /// Raised for an image now (`Writer::save`).
    pub(super) save: crate::signals::Request,
    pub(super) worker_mirror: Arc<Mirror>,
    pub(super) worker_resolve_pending: Arc<AtomicUsize>,
    /// The bound of a wait with no store deadline: the hooks directory's
    /// 1 ms poll, or none.
    pub(super) idle: Option<Duration>,
    pub(super) group: usize,
    /// The result of the stop, once `Request::Stop` is taken.
    stopped: Option<Result<(), Failure>>,
    pub(super) members: Vec<Member>,
    /// The pages asked for and not read yet, in order. The core has one page
    /// at most on its way for each session (`permits::Pool::Page`).
    deferred_reads: VecDeque<(EffectId, Effect)>,
    /// The pages of replays beyond those a group takes, in order. They come
    /// first in the next groups, and before a request that no group takes.
    replay_pages: VecDeque<Member>,
    /// How long the pages may take between two commits: as long as the last
    /// commit, `PAGES_MOST` at most.
    pub(super) pages_time: Duration,
    rx_buf: VecDeque<Request>,
    /// The coordinator was signalled for the cancel flag (`announce_cancel`).
    cancel_announced: bool,
    /// What the stop completed (`Writer::ending`).
    pub(super) ending: Progress,
    #[cfg(feature = "test-hooks")]
    duplicate_control: Option<ControlResponse>,
    #[cfg(feature = "bench-stats")]
    bench_stats: BenchWriterStats,
}

impl WriterLoop {
    /// The wake every request lane signals, on which the writer waits.
    #[cfg(test)]
    pub(crate) fn requests(&self) -> &crate::wake::Wake {
        &self.requests
    }

    /// The replies published to the coordinator that it has not read.
    #[cfg(test)]
    pub(crate) fn coordinator_replies_queued(&self) -> usize {
        self.lane.rtx.queued()
    }

    /// Whether the writer has taken `Request::Stop`.
    #[cfg(test)]
    pub(crate) fn stopping(&self) -> bool {
        self.stopped.is_some()
    }

    /// The checkpoint threshold of the writer's store when it is a log store.
    #[cfg(test)]
    pub(crate) fn log_checkpoint_bytes_for_test(&self) -> Option<u64> {
        match &self.service.store {
            StoreBackend::Log(log) => Some(log.checkpoint_bytes()),
            _ => None,
        }
    }

    /// The writer's store when it is a log store, as a test instruments it.
    #[cfg(all(test, feature = "test-hooks"))]
    pub(crate) fn log_store_for_test(&mut self) -> Option<&mut mqttiumd_store_volatile::LogStore> {
        match &mut self.service.store {
            StoreBackend::Log(log) => Some(log),
            _ => None,
        }
    }

    /// Whether the medium of the durable store takes no write.
    #[cfg(test)]
    pub(crate) fn refuse_writes(&mut self, refused: bool) {
        self.service.store.refuse_writes(refused);
    }

    /// An administrative command applied to the writer's store between two
    /// passes, as a test prepares a store's state.
    #[cfg(test)]
    pub(crate) fn admin_for_test(
        &mut self,
        command: mqttiumd_store_api::AdminCommand,
    ) -> Result<mqttiumd_store_api::AdminDone, mqttiumd_store_api::AdminRefused> {
        self.service.store.admin(command)
    }

    /// After a pass: a cancel flag this writer finds set for the first
    /// time, which a failure of its own may have set, signals the
    /// coordinator, which reads the flag only once awake. A flag the
    /// coordinator set costs it one spurious wake-up.
    pub(crate) fn announce_cancel(&mut self) {
        if !self.cancel_announced && self.service.teller.stopped() {
            self.cancel_announced = true;
            self.lane.wake.wake();
        }
    }

    /// One pass of the writer's loop. It never blocks on its lanes: where
    /// the loop waited, the pass returns `Wait` and the caller waits.
    pub(crate) fn turn(&mut self) -> WriterTurn {
        match self.pass() {
            Ok(turn) => turn,
            Err(OwnerGone) => WriterTurn::Exit(self.leave()),
        }
    }

    /// The end of the writer: what its stop returned, or its last image when
    /// its owner left without one.
    fn leave(&mut self) -> Result<(), Failure> {
        let stopped = self.stopped.take();
        stopped.unwrap_or_else(|| self.service.last_image(&self.ending))
    }

    fn pass(&mut self) -> Result<WriterTurn, OwnerGone> {
        #[cfg(feature = "bench-stats")]
        {
            self.bench_stats.turns += 1;
        }
        #[cfg(feature = "test-hooks")]
        self.service.replay_captured();
        let stalled = self.hand_over_answers()?;
        if self.stopped.is_some() && self.lane.pending.is_empty() {
            return Ok(WriterTurn::Exit(self.leave()));
        }
        // Even a completely unread ordinary result lane cannot prevent
        // a reserved receipt closure from committing and replying.
        #[cfg(feature = "test-hooks")]
        if self.lane.pending_control.is_empty() {
            let duplicate = self.duplicate_control.take();
            self.lane.pending_control.extend(duplicate);
        }
        let (mut session, more) = self.serve_controls()?;
        // Answers that the coordinator does not read, and a stop, hold the
        // ordinary commands only.
        let ordinary = self.stopped.is_none() && self.lane.pending.is_empty();
        let asked = if ordinary {
            self.gather(self.group - session.commands.len())
        } else {
            Asked::default()
        };
        // The answers of the session commands leave in this pass.
        let idle = self.members.is_empty()
            && (!ordinary || self.deferred_reads.is_empty())
            && asked.wide.is_none()
            && asked.other.is_none();
        self.commit(&mut session, asked.wide)?;
        if ordinary {
            self.read_pages(asked.other.is_some());
            match asked.other {
                Some(Request::Stop) => self.take_stop(),
                Some(request) => {
                    let answer = self.service.business(request);
                    self.lane.pending.push_back(answer);
                    self.worker_mirror.follow(&self.service.store);
                }
                None => {}
            }
            if asked.closed && self.lane.pending.is_empty() {
                return Err(OwnerGone);
            }
        }
        let timeout = self.take_timers();
        // An answer of this pass is published by the next one, before any
        // wait. An owner that has no room for its answers wakes the writer by
        // the place it frees, and so does a request of its other lane.
        let controls = self.lane.pending_control.is_empty() && self.lane.staged_control.is_none();
        Ok(if idle && !more && (stalled || controls) {
            WriterTurn::Wait { timeout, stalled }
        } else {
            WriterTurn::Again
        })
    }

    /// An answer left: the coordinator reads it, and from the stop on it is a
    /// step of the store, a commit or a refusal (`Writer::ending`).
    #[cfg_attr(test, track_caller)]
    fn answers_left(&self) {
        self.lane.wake.wake();
        if self.service.teller.stopped() {
            self.ending.completed();
        }
    }

    /// Hands over the answers of the last pass, in the order of the requests.
    /// Whether some stay, for which the owner has no room: it signals
    /// `requests` once it frees a place.
    fn hand_over_answers(&mut self) -> Result<bool, OwnerGone> {
        let lane = &mut self.lane;
        // Tests: the effects whose answers this flush transferred.
        #[cfg(test)]
        let mut answers: Vec<_> = lane
            .pending_control
            .iter()
            .map(control_answer_for_test)
            .collect();
        let mut left = hand_over_control(lane)?;
        #[cfg(test)]
        let mut answers: Vec<_> = {
            answers.truncate(answers.len() - lane.pending_control.len());
            answers.into_iter().flatten().collect()
        };
        if !lane.pending.is_empty() {
            #[cfg(feature = "model-trace")]
            let traced = trace_releases(0, &lane.pending);
            #[cfg(test)]
            let answering: Vec<_> = lane.pending.iter().map(answer_for_test).collect();
            let moved = lane
                .rtx
                .try_send_drain(&mut lane.pending)
                .ok_or(OwnerGone)?;
            #[cfg(feature = "model-trace")]
            for traced in traced.into_iter().take(moved) {
                crate::model_trace::emit(|| traced);
            }
            #[cfg(test)]
            answers.extend(answering.into_iter().take(moved).flatten());
            left |= moved > 0;
        }
        let stalled = !(lane.pending_control.is_empty() && lane.pending.is_empty());
        if left {
            #[cfg(test)]
            crate::wake::announce_answers_for_test(answers);
            self.answers_left();
        }
        Ok(stalled)
    }

    /// Serves the reserved lane, which does not wait for the business lane:
    /// every control request queued now is served in this pass and its answer
    /// handed over at once. The session commands that follow each other are
    /// returned, to be committed together with the ordinary commands of the
    /// pass; the requests behind them are served in the next pass. An answer
    /// the owner has no room for waits in `pending_control` and stops the
    /// lane until the next pass. Whether requests may still be queued: their
    /// signal may be spent, so another pass follows, never a wait.
    fn serve_controls(&mut self) -> Result<(SessionCommands, bool), OwnerGone> {
        let mut session = SessionCommands::default();
        for _ in 0..CONTROL_QUEUE {
            if !self.lane.pending_control.is_empty() {
                return Ok((session, false));
            }
            let request = match self.lane.staged_control.take() {
                Some(staged) => staged,
                None => match self.lane.crx.try_recv() {
                    Ok(request) => request,
                    Err(TryRecvError::Empty) => return Ok((session, false)),
                    Err(TryRecvError::Disconnected) => return Err(OwnerGone),
                },
            };
            match request {
                ControlRequest::Lifecycle(effect, permit)
                    if self.group > 1 && joins_a_group(effect.effect()) =>
                {
                    // The ordinary commands keep half of each commit.
                    let more = session.take(effect, permit, &mut self.lane, self.group / 2);
                    return Ok((session, more));
                }
                request => self.serve_control(request)?,
            }
        }
        Ok((session, true))
    }

    fn serve_control(&mut self, request: ControlRequest) -> Result<(), OwnerGone> {
        let resolves = matches!(
            &request,
            ControlRequest::Lifecycle(e, _) if matches!(e.effect(), Effect::ResolveAndFence { .. })
        );
        let credit = resolves.then(|| ResolveCreditRelease {
            pending: &self.worker_resolve_pending,
            wake: &self.lane.wake,
        });
        let reply = self.service.control(request);
        drop(credit);
        self.worker_mirror.follow(&self.service.store);
        #[cfg(feature = "test-hooks")]
        if let Some(duplicate) = self.service.duplicate(&reply) {
            self.duplicate_control = Some(duplicate);
        }
        self.lane.pending_control.push_back(reply);
        if hand_over_control(&mut self.lane)? {
            self.answers_left();
            control_answered();
        }
        Ok(())
    }

    /// Takes the ordinary requests of the pass: the consecutive commands
    /// that commit as one group with the session commands, `room` at most,
    /// and the reads behind them, which so see all newly committed rows
    /// without shattering the batch.
    fn gather(&mut self, room: usize) -> Asked {
        if let Some(Request::Effect(effect)) =
            self.rx_buf.pop_front_if(|next| is_wide_request(next))
        {
            // Found behind others in the last pass, whose answers have
            // left since. It is the commit of this pass, behind that of the
            // session commands, as a group is of another: the pages not
            // read yet come after it.
            #[cfg(feature = "test-hooks")]
            self.service.teller.hooks.hold_ordinary();
            return Asked {
                wide: Some(effect.into_parts()),
                ..Asked::default()
            };
        }
        let mut asked = Asked::default();
        let pages = self.replay_pages.len().min(REPLAY_PAGES);
        self.members.extend(self.replay_pages.drain(..pages));
        let mut pages = self.members.len();
        while self.members.len() < room
            && self.deferred_reads.len() < QUEUE
            && self.replay_pages.len() < QUEUE
        {
            let Some(request) = self.rx_buf.pop_front() else {
                let want = room - self.members.len();
                let (taken, disconnected) = self.lane.rx.drain_into_deque(&mut self.rx_buf, want);
                if taken == 0 {
                    asked.closed = disconnected;
                    break;
                }
                continue;
            };
            let grouped =
                matches!(&request, Request::Effect(effect) if is_grouped(effect.effect()));
            let first = self.members.is_empty() && self.deferred_reads.is_empty();
            let held =
                !(grouped || self.replay_pages.is_empty()) || (is_wide_request(&request) && !first);
            if held {
                self.rx_buf.push_front(request);
                break;
            }
            match request {
                Request::Effect(effect) if grouped && self.group > 1 => match effect.into_parts() {
                    (effect, Effect::Persist { command }) => {
                        let page = matches!(command.recipe.get(), Recipe::ReplayPage(_));
                        let member = Member { effect, command };
                        if page && pages == REPLAY_PAGES {
                            self.replay_pages.push_back(member);
                        } else {
                            pages += usize::from(page);
                            self.members.push(member);
                        }
                    }
                    read => self.deferred_reads.push_back(read),
                },
                request => {
                    asked.other = Some(request);
                    break;
                }
            }
        }
        #[cfg(feature = "test-hooks")]
        if !(self.members.is_empty() && self.deferred_reads.is_empty() && asked.other.is_none()) {
            self.service.teller.hooks.hold_ordinary();
        }
        #[cfg(test)]
        if STOP_BEFORE_COMMIT.with(std::cell::Cell::get)
            && !self.members.is_empty()
            && matches!(asked.other, Some(Request::Stop))
        {
            // The planted defect: the coordinator's Stop is handled
            // before the commit of the group formed in the same pass.
            asked.other = None;
            self.take_stop();
        }
        asked
    }

    /// The commit of the pass: its session commands and its group together,
    /// or the long command alone. The answers of the session commands leave at
    /// once: they do not wait for the reads behind the group.
    fn commit(
        &mut self,
        session: &mut SessionCommands,
        wide: Option<(EffectId, Effect)>,
    ) -> Result<(), OwnerGone> {
        let groups = !session.commands.is_empty() || !self.members.is_empty();
        if !groups && wide.is_none() {
            return Ok(());
        }
        let start = crate::mono::now();
        if groups {
            #[cfg(feature = "bench-stats")]
            let (count, before) = (
                session.commands.len() + self.members.len(),
                self.service.store.log_wal_len(),
            );
            self.service.commit(session, &self.members, &mut self.lane);
            #[cfg(feature = "bench-stats")]
            self.bench_stats.record_group(
                count,
                crate::mono::since(start),
                before,
                self.service.store.log_wal_len(),
            );
            self.members.clear();
            for question in session.questions.drain(..) {
                let answer = self.service.control(question);
                self.lane.pending_control.push_back(answer);
            }
            self.worker_mirror.follow(&self.service.store);
            if hand_over_control(&mut self.lane)? {
                self.answers_left();
            }
        }
        if let Some((effect, work)) = wide {
            let answer = self.service.effect(effect, work);
            self.lane.pending.push_back(answer);
            self.worker_mirror.follow(&self.service.store);
        }
        let took = crate::mono::since(start);
        #[cfg(test)]
        let took = COMMIT_TAKES.with(std::cell::Cell::get).unwrap_or(took);
        self.pages_time = took.min(PAGES_MOST);
        Ok(())
    }

    /// Reads one page at least, then others for as long as the last commit
    /// took: the commands that came meanwhile wait no longer. `all` of them
    /// before a request that no group takes, which came after.
    fn read_pages(&mut self, all: bool) {
        if self.deferred_reads.is_empty() {
            return;
        }
        let start = crate::mono::now();
        while let Some((effect, work)) = self.deferred_reads.pop_front() {
            let answer = self.service.effect(effect, work);
            self.lane.pending.push_back(answer);
            if !all && crate::mono::since(start) >= self.pages_time {
                break;
            }
        }
    }

    fn take_stop(&mut self) {
        self.stopped = Some(self.service.last_image(&self.ending));
        self.lane.pending.push_back(Response::Stopped);
        writer_step(WriterStep::StopTaken);
    }

    /// Does what the store owes at this time, and how long the writer may
    /// wait. A parked answer does not postpone the snapshot.
    fn take_timers(&mut self) -> Option<Duration> {
        if self.stopped.is_some() {
            return self.idle;
        }
        let now = crate::mono::now();
        self.service.look(now);
        let image = self
            .service
            .periodic_image(self.save.take(), now, |stop| Progress::until(stop.clone()));
        let looks = self.service.refusals.due(&self.service.store);
        let owed = image
            .into_iter()
            .chain(looks)
            .min()
            .map(|due| due.saturating_duration_since(crate::mono::now()));
        self.idle.into_iter().chain(owed).min()
    }
}

/// What a pass took from the ordinary lane besides its group and the reads.
#[derive(Default)]
struct Asked {
    /// A command committed alone, before the reads.
    wide: Option<(EffectId, Effect)>,
    /// A request served last.
    other: Option<Request>,
    /// The owner sends nothing more.
    closed: bool,
}

/// A control answer was handed to its owner (`CONTROL_ANSWERED`).
#[cfg(test)]
fn control_answered() {
    CONTROL_ANSWERED.with(|seam| {
        if let Some(seam) = seam.borrow_mut().as_mut() {
            seam();
        }
    });
}

#[cfg(not(test))]
#[inline(always)]
fn control_answered() {}

/// The owner no longer reads its answers.
pub(super) struct OwnerGone;

/// Hands its control answers to the owner of `lane`, as many as the lane
/// has room for; the others stay in `pending_control`. Whether one left.
#[cfg_attr(not(feature = "model-trace"), allow(unused_variables))]
fn hand_over_control(lane: &mut OwnerLane) -> Result<bool, OwnerGone> {
    let mut left = false;
    while let Some(reply) = lane.pending_control.pop_front() {
        #[cfg(feature = "model-trace")]
        let traced = trace_transfer(&reply);
        match lane.cctx.try_send(reply) {
            Ok(()) => {
                #[cfg(feature = "model-trace")]
                crate::model_trace::emit(|| traced);
                left = true;
            }
            Err(TrySendError::Full(reply)) => {
                lane.pending_control.push_front(reply);
                break;
            }
            Err(TrySendError::Disconnected(_)) => return Err(OwnerGone),
        }
    }
    Ok(left)
}
