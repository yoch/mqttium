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
            store,
            lane,
            requests,
            save,
            events,
            hooks,
            cancel,
            worker_mirror,
            worker_resolve_pending,
            idle,
            group,
            stopping: false,
            stop_result: Ok(()),
            state: BusinessState::default(),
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
    pub(super) store: StoreBackend,
    pub(super) lane: OwnerLane,
    /// Signalled by every request lane; the writer waits on it.
    pub(super) requests: crate::wake::Wake,
    /// Raised for an image now (`Writer::save`).
    pub(super) save: crate::signals::Request,
    pub(super) events: Events,
    pub(super) hooks: Hooks,
    pub(super) cancel: Arc<AtomicBool>,
    pub(super) worker_mirror: Arc<Mirror>,
    pub(super) worker_resolve_pending: Arc<AtomicUsize>,
    /// The bound of a wait with no store deadline: the hooks directory's
    /// 1 ms poll, or none.
    pub(super) idle: Option<Duration>,
    pub(super) group: usize,
    pub(super) stopping: bool,
    stop_result: Result<(), Failure>,
    pub(super) state: BusinessState,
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
        self.stopping
    }

    /// The checkpoint threshold of the writer's store when it is a log store.
    #[cfg(test)]
    pub(crate) fn log_checkpoint_bytes_for_test(&self) -> Option<u64> {
        match &self.store {
            StoreBackend::Log(log) => Some(log.checkpoint_bytes()),
            _ => None,
        }
    }

    /// The writer's store when it is a log store, as a test instruments it.
    #[cfg(all(test, feature = "test-hooks"))]
    pub(crate) fn log_store_for_test(&mut self) -> Option<&mut mqttiumd_store_volatile::LogStore> {
        match &mut self.store {
            StoreBackend::Log(log) => Some(log),
            _ => None,
        }
    }

    /// Whether the medium of the durable store takes no write.
    #[cfg(test)]
    pub(crate) fn refuse_writes(&mut self, refused: bool) {
        self.store.refuse_writes(refused);
    }

    /// An administrative command applied to the writer's store between two
    /// passes, as a test prepares a store's state.
    #[cfg(test)]
    pub(crate) fn admin_for_test(
        &mut self,
        command: mqttiumd_store_api::AdminCommand,
    ) -> Result<mqttiumd_store_api::AdminDone, mqttiumd_store_api::AdminRefused> {
        self.store.admin(command)
    }

    /// After a pass: a cancel flag this writer finds set for the first
    /// time, which a failure of its own may have set, signals the
    /// coordinator, which reads the flag only once awake. A flag the
    /// coordinator set costs it one spurious wake-up.
    pub(crate) fn announce_cancel(&mut self) {
        if !self.cancel_announced && self.cancel.load(Ordering::Relaxed) {
            self.cancel_announced = true;
            self.lane.wake.wake();
        }
    }

    /// One pass of the writer's loop. It never blocks on its lanes: where
    /// the loop waited, the pass returns `Wait` and the caller waits.
    pub(crate) fn turn(&mut self) -> WriterTurn {
        let WriterLoop {
            store,
            lane,
            save,
            events,
            hooks,
            cancel,
            worker_mirror,
            worker_resolve_pending,
            idle,
            group,
            stopping,
            stop_result,
            state,
            members,
            deferred_reads,
            replay_pages,
            pages_time,
            rx_buf,
            ending,
            #[cfg(feature = "test-hooks")]
            duplicate_control,
            #[cfg(feature = "bench-stats")]
            bench_stats,
            ..
        } = self;
        #[cfg(feature = "bench-stats")]
        {
            bench_stats.turns += 1;
        }
        let (idle, group) = (*idle, *group);
        #[cfg(feature = "test-hooks")]
        if replay_controls(store, state, hooks, events).is_err() {
            cancel.store(true, Ordering::Relaxed);
        }
        // A reply lane an owner has not drained is retried once the
        // owner frees a place (the lane signals `requests`); a dirty
        // volatile store's snapshot bounds the wait; nothing else here
        // waits on a timer.
        let mut stalled = false;
        let mut bound = idle;
        let mut any_control_pending = false;
        // A budget of this pass ended with work perhaps still queued:
        // its signal may be spent, so another pass follows, never a wait.
        let mut more = false;
        // An answer left: from the stop on, a step of the store, whether it
        // is a commit or a refusal (`Writer::ending`).
        let mut answered = false;
        {
            // Tests: the effects whose answers this flush transferred.
            #[cfg(test)]
            let mut answers: Vec<_> = lane
                .pending_control
                .iter()
                .map(control_answer_for_test)
                .collect();
            let mut woke = match hand_over_control(lane) {
                Ok(woke) => woke,
                Err(OwnerGone) => {
                    return WriterTurn::Exit(if *stopping {
                        std::mem::replace(stop_result, Ok(()))
                    } else {
                        store.last_image(events, ending)
                    });
                }
            };
            stalled |= !lane.pending_control.is_empty();
            #[cfg(test)]
            let mut answers: Vec<_> = {
                answers.truncate(answers.len() - lane.pending_control.len());
                answers.into_iter().flatten().collect()
            };
            // Replies leave in the order of their owner's requests,
            // transferred in one batch lock per owner.
            if !lane.pending.is_empty() {
                #[cfg(feature = "model-trace")]
                let traced = trace_releases(0, &lane.pending);
                #[cfg(test)]
                let answering: Vec<_> = lane.pending.iter().map(answer_for_test).collect();
                match lane.rtx.try_send_drain(&mut lane.pending) {
                    Some(moved) => {
                        #[cfg(feature = "model-trace")]
                        for traced in traced.into_iter().take(moved) {
                            crate::model_trace::emit(|| traced);
                        }
                        #[cfg(test)]
                        answers.extend(answering.into_iter().take(moved).flatten());
                        if moved > 0 {
                            woke = true;
                        }
                        if !lane.pending.is_empty() {
                            stalled = true;
                        }
                    }
                    None => {
                        return WriterTurn::Exit(if *stopping {
                            std::mem::replace(stop_result, Ok(()))
                        } else {
                            store.last_image(events, ending)
                        });
                    }
                }
            }
            answered |= woke;
            if woke {
                #[cfg(test)]
                crate::wake::announce_answers_for_test(answers);
                lane.wake.wake();
            }
            if !lane.pending_control.is_empty() {
                any_control_pending = true;
            }
        }
        if std::mem::take(&mut answered) && cancel.load(Ordering::Relaxed) {
            ending.completed();
        }
        if *stopping && lane.pending.is_empty() {
            return WriterTurn::Exit(std::mem::replace(stop_result, Ok(())));
        }
        // Even a completely unread ordinary result lane cannot prevent
        // a reserved receipt closure from committing and replying.
        #[cfg(feature = "test-hooks")]
        if lane.pending_control.is_empty()
            && let Some(dup) = duplicate_control.take()
        {
            lane.pending_control.push_back(dup);
        }
        // The reserved lane does not wait for the business lane:
        // every control request queued now is served in this pass
        // and its answer handed over at once. The session commands that
        // follow each other on owner 0 are committed together, with the
        // ordinary commands of the pass (`commit_pass`); the requests
        // behind them are served in the next pass. An answer the owner
        // has no room for waits in `pending_control` and stops the
        // lane until the next pass. A lane that spends its budget asks
        // for another pass: what it left queued may have spent its
        // signal before this pass.
        let mut session = SessionCommands::default();
        {
            let mut budget = CONTROL_QUEUE;
            loop {
                if !lane.pending_control.is_empty() {
                    break;
                }
                if budget == 0 {
                    any_control_pending = true;
                    more = true;
                    break;
                }
                budget -= 1;
                let next_req = if let Some(staged) = lane.staged_control.take() {
                    Ok(staged)
                } else {
                    lane.crx.try_recv()
                };
                match next_req {
                    Ok(ControlRequest::Lifecycle(effect, permit))
                        if group > 1 && joins_a_group(effect.effect()) =>
                    {
                        // The ordinary commands keep half of each commit.
                        more |= session.take(effect, permit, lane, group / 2);
                        break;
                    }
                    Ok(request) => {
                        let _resolve_done = matches!(
                            &request,
                            ControlRequest::Lifecycle(e, _)
                                if matches!(
                                    e.effect(),
                                    Effect::ResolveAndFence { .. }
                                )
                        )
                        .then(|| ResolveCreditRelease {
                            pending: worker_resolve_pending,
                            wake: &lane.wake,
                        });
                        let reply = control_response(store, request, events, hooks, cancel, state);
                        drop(_resolve_done);
                        worker_mirror.follow(store);
                        #[cfg(feature = "test-hooks")]
                        {
                            if let ControlResponse::Collected {
                                collection,
                                result: Ok(ReceiptCollectionReply::Applied { .. }),
                                ..
                            } = &reply
                                && hooks.directory.as_ref().is_some_and(|d| {
                                    consume_file(&d.join("duplicate-close-result"))
                                })
                            {
                                let _ = events.emit(
                                    "receipt_collection_result_duplicated",
                                    json!({
                                        "command_kind": "ReceiptCollection",
                                        "details": collection_details(*collection),
                                    }),
                                );
                                *duplicate_control = Some(reply.clone());
                            }
                            if let ControlResponse::MessageExpiry {
                                now,
                                after,
                                result: Ok(_),
                                ..
                            } = &reply
                                && hooks.directory.as_ref().is_some_and(|d| {
                                    consume_file(&d.join("duplicate-next-message-expire-result"))
                                })
                            {
                                let _ = events.emit(
                                    "message_expiry_result_duplicated",
                                    json!({
                                        "details": message_expiry_details(*now,*after),
                                    }),
                                );
                                *duplicate_control = Some(reply.clone());
                            }
                        }
                        #[cfg(feature = "model-trace")]
                        let traced = trace_transfer(&reply);
                        match lane.cctx.try_send(reply) {
                            Ok(()) => {
                                #[cfg(feature = "model-trace")]
                                crate::model_trace::emit(|| traced);
                                lane.wake.wake();
                                answered = true;
                                control_answered();
                            }
                            Err(TrySendError::Full(reply)) => {
                                lane.pending_control.push_back(reply);
                                any_control_pending = true;
                            }
                            Err(TrySendError::Disconnected(_)) => {
                                return WriterTurn::Exit(if *stopping {
                                    std::mem::replace(stop_result, Ok(()))
                                } else {
                                    store.last_image(events, ending)
                                });
                            }
                        }
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => {
                        return WriterTurn::Exit(if *stopping {
                            std::mem::replace(stop_result, Ok(()))
                        } else {
                            store.last_image(events, ending)
                        });
                    }
                }
            }
            if lane.staged_control.is_some() {
                any_control_pending = true;
            }
        }
        if answered && cancel.load(Ordering::Relaxed) {
            ending.completed();
        }
        members.clear();
        type NonGroupItem = Result<(EffectId, Effect), Request>;
        let mut other: Option<NonGroupItem> = None;
        let mut wide = None;
        let mut coord_closed = false;
        let mut waits = false;
        // Answers that the coordinator does not read, and a stop, hold the
        // ordinary commands only.
        let ordinary = !*stopping && (lane.pending.is_empty());
        if ordinary {
            // Consecutive Persist commands across all owners commit
            // as one group transaction, behind the session commands of the
            // pass. Read-only LoadWork requests
            // run immediately after the group commit so they see all
            // newly committed rows without shattering the batch.
            let room = group - session.commands.len();
            if lane.pending.is_empty()
                && let Some(Request::Effect(effect)) =
                    rx_buf.pop_front_if(|request| is_wide_request(request))
            {
                // Found behind others in the last pass, whose answers have
                // left since. It is the commit of this pass, behind that of the
                // session commands, as a group is of another: the pages not
                // read yet come after it.
                wide = Some(effect.into_parts());
            } else {
                if rx_buf.len() < room {
                    let want = room - rx_buf.len();
                    let (_, disconnected) = lane.rx.drain_into_deque(rx_buf, want);
                    if disconnected && rx_buf.is_empty() {
                        coord_closed = true;
                    }
                }
                members.extend(replay_pages.drain(..replay_pages.len().min(REPLAY_PAGES)));
                let mut pages = members.len();
                while members.len() < room
                    && deferred_reads.len() < QUEUE
                    && replay_pages.len() < QUEUE
                {
                    let Some(request) = rx_buf.pop_front() else {
                        let (taken, disconnected) =
                            lane.rx.drain_into_deque(rx_buf, room - members.len());
                        if taken == 0 {
                            if disconnected {
                                coord_closed = true;
                            }
                            break;
                        }
                        continue;
                    };
                    if is_wide_request(&request)
                        && !(members.is_empty() && deferred_reads.is_empty())
                    {
                        rx_buf.push_front(request);
                        break;
                    }
                    if !(replay_pages.is_empty() || is_grouped(&request)) {
                        rx_buf.push_front(request);
                        break;
                    }
                    match request {
                        Request::Effect(effect) => match effect.into_parts() {
                            (effect, Effect::Persist { command })
                                if group > 1 && !command.recipe.get().is_wide() =>
                            {
                                let member = Member { effect, command };
                                if !matches!(member.command.recipe.get(), Recipe::ReplayPage(_)) {
                                    members.push(member);
                                } else if pages < REPLAY_PAGES {
                                    pages += 1;
                                    members.push(member);
                                } else {
                                    replay_pages.push_back(member);
                                }
                            }
                            (effect, work @ Effect::LoadWork { .. }) if group > 1 => {
                                deferred_reads.push_back((effect, work));
                            }
                            (effect, work) => {
                                other = Some(Ok((effect, work)));
                                break;
                            }
                        },
                        request => {
                            other = Some(Err(request));
                            break;
                        }
                    }
                }
            }
            #[cfg(feature = "test-hooks")]
            if !members.is_empty()
                || !deferred_reads.is_empty()
                || wide.is_some()
                || other.is_some()
            {
                hold_ordinary(hooks);
            }
            #[cfg(test)]
            if STOP_BEFORE_COMMIT.with(std::cell::Cell::get)
                && !members.is_empty()
                && matches!(other, Some(Err(Request::Stop)))
            {
                // The planted defect: the coordinator's Stop is handled
                // before the commit of the group formed in the same pass.
                other = None;
                *stop_result = store.last_image(events, ending);
                lane.pending.push_back(Response::Stopped);
                *stopping = true;
                writer_step(WriterStep::StopTaken);
            }
        }
        // The answers of the session commands leave in this pass.
        let idle_turn = !ordinary
            || members.is_empty() && deferred_reads.is_empty() && wide.is_none() && other.is_none();
        let to_group = !session.commands.is_empty() || !members.is_empty();
        let commit_start = (to_group || wide.is_some()).then(crate::mono::now);
        if to_group {
            #[cfg(feature = "bench-stats")]
            let (bench_len, bench_wal_before) =
                (session.commands.len() + members.len(), store.log_wal_len());
            commit_pass(
                store,
                &mut state.refusals,
                &mut session,
                members,
                events,
                cancel,
                lane,
            );
            #[cfg(feature = "bench-stats")]
            bench_stats.record_group(
                bench_len,
                commit_start.map_or(Duration::ZERO, crate::mono::since),
                bench_wal_before,
                store.log_wal_len(),
            );
            members.clear();
            for question in session.questions.drain(..) {
                let answer = control_response(store, question, events, hooks, cancel, state);
                lane.pending_control.push_back(answer);
            }
            worker_mirror.follow(store);
            // The answers of the session commands do not wait for the reads
            // behind the group.
            match hand_over_control(lane) {
                Ok(woke) => {
                    if woke {
                        lane.wake.wake();
                        if cancel.load(Ordering::Relaxed) {
                            ending.completed();
                        }
                    }
                    any_control_pending |= !lane.pending_control.is_empty();
                }
                Err(OwnerGone) => {
                    return WriterTurn::Exit(if *stopping {
                        std::mem::replace(stop_result, Ok(()))
                    } else {
                        store.last_image(events, ending)
                    });
                }
            }
        }
        if let Some((effect, work)) = wide {
            let resp = effect_response(store, effect, work, events, hooks, cancel, state);
            lane.pending.push_back(resp);
            worker_mirror.follow(store);
        }
        if let Some(start) = commit_start {
            let took = crate::mono::since(start);
            #[cfg(test)]
            let took = COMMIT_TAKES.with(std::cell::Cell::get).unwrap_or(took);
            *pages_time = took.min(PAGES_MOST);
        }
        if ordinary {
            // One page at least, then others for as long as the last commit
            // took: the commands that came meanwhile wait no longer. A request
            // that no group takes comes after the pages asked for before it.
            if !deferred_reads.is_empty() {
                let pages_start = crate::mono::now();
                while let Some((effect, work)) = deferred_reads.pop_front() {
                    let resp = effect_response(store, effect, work, events, hooks, cancel, state);
                    lane.pending.push_back(resp);
                    if other.is_none() && crate::mono::since(pages_start) >= *pages_time {
                        break;
                    }
                }
            }
            match other {
                Some(Err(Request::Stop)) => {
                    *stop_result = store.last_image(events, ending);
                    lane.pending.push_back(Response::Stopped);
                    *stopping = true;
                    writer_step(WriterStep::StopTaken);
                }
                Some(Err(request)) => {
                    let resp = business_response(store, request, events, hooks, cancel, state);
                    lane.pending.push_back(resp);
                    worker_mirror.follow(store);
                }
                Some(Ok((effect, work))) => {
                    let resp = effect_response(store, effect, work, events, hooks, cancel, state);
                    lane.pending.push_back(resp);
                    worker_mirror.follow(store);
                }
                None => {}
            }
            if coord_closed && lane.pending.is_empty() {
                return WriterTurn::Exit(store.last_image(events, ending));
            }
            // All request lanes signal `requests`. Any reply produced
            // in this turn is published on the next loop pass before waiting.
            waits = idle_turn && !more && !coord_closed && !any_control_pending && !stalled;
        }
        // The snapshot is scheduled whether or not the ordinary lanes
        // were served: a parked answer does not postpone it.
        if !*stopping {
            // Owed later, if at all: this pass took what was due.
            let now = crate::mono::now();
            state.refusals.look(store, events, cancel, now);
            let owed = store
                .periodic_image(events, cancel, save.take(), now, || {
                    Progress::until(Arc::clone(cancel))
                })
                .into_iter()
                .chain(state.refusals.due(store))
                .min()
                .map(|due| due.saturating_duration_since(crate::mono::now()));
            bound = match (bound, owed) {
                (Some(bound), Some(owed)) => Some(bound.min(owed)),
                (bound, owed) => bound.or(owed),
            };
        }
        if waits {
            return WriterTurn::Wait {
                timeout: bound,
                stalled: false,
            };
        }
        if stalled && idle_turn && !more {
            // A request of another, unblocked owner wakes the writer at
            // once (D8), and so does the place the stalled owner frees.
            return WriterTurn::Wait {
                timeout: bound,
                stalled: true,
            };
        }
        WriterTurn::Again
    }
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

/// Hands its control answers to the owner of lane `idx`, as many as the lane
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
