//! Regressions of the real product reactor and its socket/writer adapters.
use super::start::run_inner;
use super::*;
use crate::session_time::SessionClock;

/// The ordinary lane of the bounded profile these tests run with: the
/// share of sixteen connections and the window of each.
const ORDINARY_INPUTS: usize = Limits::BOUNDED.ordinary_inputs;
use mqttiumd_contract::ids::InboundPacketId;
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_core::owner::ExchangePhase;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::sync::atomic::AtomicU64;

/// How long a test waits for what must happen: the boot of a store, an
/// answer of the writer, a state the runtime reaches. Bounds of one to
/// three seconds were exceeded by the durable commits of a store when the
/// tests of this file ran together on a slow disk. A long bound costs
/// nothing where the thing happens, and only delays the report of a real
/// failure.
const PATIENCE: Duration = Duration::from_secs(30);

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

thread_local! {
    /// The room for the stored messages of the runtimes this thread builds,
    /// when a test sets one: 64 MiB otherwise.
    static OUTGOING_BYTES: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    /// The room for the publications that are admitted, when a test sets one:
    /// 4 MiB otherwise.
    static PAYLOAD_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(4 << 20) };
    /// The destinations of one admission the owners this thread builds
    /// recover, when a test sets fewer than the store's.
    static ADMISSION_TARGETS: std::cell::Cell<Option<u32>> = const { std::cell::Cell::new(None) };
    /// The sessions a direct runtime this thread builds may hold, when a
    /// test sets more than 128.
    static DIRECT_SESSIONS: std::cell::Cell<u32> = const { std::cell::Cell::new(128) };
    /// The access policy that the runtimes this thread builds start with,
    /// when a test sets one: it is in force before the shards are built.
    static START_ACCESS: std::cell::RefCell<Option<mqttiumd_contract::access::SharedAccess>> =
        const { std::cell::RefCell::new(None) };
}

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let sequence = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-runtime-test-{}-{sequence}",
            std::process::id()
        ));
        std::fs::create_dir(&path).expect("isolated test directory");
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Build the real worker and fully recover the owner before handing it to a
/// test. Cleanup also runs when a regression assertion panics.
fn with_runtime(max_exchanges: u32, test: impl FnOnce(&mut Runtime<'_>, &Path)) {
    with_runtime_clock(
        max_exchanges,
        Arc::new(crate::session_time::SystemClock::new().unwrap()),
        test,
    );
}
fn with_runtime_clock(
    max_exchanges: u32,
    clock: Arc<dyn SessionClock>,
    test: impl FnOnce(&mut Runtime<'_>, &Path),
) {
    with_runtime_clock_hooks(max_exchanges, clock, Hooks::default(), test);
}
fn with_runtime_clock_hooks(
    max_exchanges: u32,
    clock: Arc<dyn SessionClock>,
    hooks: Hooks,
    test: impl FnOnce(&mut Runtime<'_>, &Path),
) {
    with_runtime_layout(max_exchanges, TestWriter::Single(clock), hooks, test);
}

enum TestWriter {
    Single(Arc<dyn SessionClock>),
    Log,
    Sharded(NonZeroUsize),
    /// Delivery shards on the log store.
    ShardedLog(NonZeroUsize),
    /// Delivery shards on the durable store, with this session clock.
    #[cfg_attr(not(feature = "test-hooks"), allow(dead_code))]
    ShardedClock(NonZeroUsize, Arc<dyn SessionClock>),
    /// The log store, its writer's loop run on a thread of the test that
    /// takes turns only when the test lets it (`TurnGate`).
    LogGated(Arc<TurnGate>),
    /// The same with delivery shards.
    ShardedLogGated(NonZeroUsize, Arc<TurnGate>),
    /// The same for the durable store.
    DurableGated(Arc<TurnGate>),
}

/// The turns of a writer whose loop a test runs: free until the test
/// closes the gate; then each `grant` lets the writer take turns until it
/// finds nothing to do. Between two grants, what the runtime submits
/// waits in the writer's lanes and forms one group at the next grant,
/// whatever a sync costs.
#[derive(Default)]
struct TurnGate {
    gated: AtomicBool,
    open: AtomicBool,
    /// It is open for one turn (`grant_turn`).
    once: AtomicBool,
    parks: AtomicU64,
    /// How often the gate was closed, and the last closing that the writer,
    /// parked, has seen.
    closings: AtomicU64,
    seen: AtomicU64,
    /// The size of each group the writer committed with a consume.
    consume_groups: std::sync::Mutex<Vec<usize>>,
    /// The medium takes no write (a durable store), once the run was told
    /// to stop.
    refuses: AtomicBool,
    /// The groups it committed.
    commits: AtomicU64,
    /// What each of them takes more, in microseconds.
    longer: AtomicU64,
}

impl TurnGate {
    fn before_commit(&self, members: &[crate::writer::Member]) {
        thread::sleep(Duration::from_micros(self.longer.load(Ordering::Acquire)));
        self.commits.fetch_add(1, Ordering::AcqRel);
        let consumes = members
            .iter()
            .filter(|member| {
                matches!(
                    member.command().recipe.get(),
                    mqttiumd_contract::command::Recipe::ConsumeDelivery(_)
                )
            })
            .count();
        if consumes != 0 {
            self.consume_groups.lock().unwrap().push(consumes);
        }
    }

    /// On the writer's thread, before a turn: parks while the gate is
    /// closed (a bounded wait, so that a failed test still ends).
    fn before_turn(&self) {
        if !self.gated.load(Ordering::Acquire) || self.open.load(Ordering::Acquire) {
            return;
        }
        self.wait_open();
        if self.once.swap(false, Ordering::AcqRel) {
            self.open.store(false, Ordering::Release);
        }
    }

    fn wait_open(&self) {
        self.parks.fetch_add(1, Ordering::AcqRel);
        let deadline = Instant::now() + PATIENCE;
        while self.gated.load(Ordering::Acquire)
            && !self.open.load(Ordering::Acquire)
            && Instant::now() < deadline
        {
            let closings = self.closings.load(Ordering::Acquire);
            self.seen.store(closings, Ordering::Release);
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// On the writer's thread, after a turn that found nothing to do.
    fn idle(&self) {
        if self.gated.load(Ordering::Acquire) {
            self.open.store(false, Ordering::Release);
        } else {
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Closes the gate and waits until the writer is parked at it. It may be
    /// so already: a gate that was free for less than a millisecond did not let
    /// it go.
    fn close(&self) {
        self.open.store(false, Ordering::Release);
        self.gated.store(true, Ordering::Release);
        let closing = self.closings.fetch_add(1, Ordering::AcqRel) + 1;
        Self::wait_writer(|| self.seen.load(Ordering::Acquire) == closing);
    }

    /// Lets the writer take one turn, and waits until it is parked again.
    fn grant_turn(&self) {
        self.once.store(true, Ordering::Release);
        self.grant();
    }

    /// Lets the writer take turns until it finds nothing to do, and waits
    /// until it is parked again. The runtime is not driven meanwhile.
    fn grant(&self) {
        let parks = self.parks.load(Ordering::Acquire);
        self.open.store(true, Ordering::Release);
        Self::wait_writer(|| self.parks.load(Ordering::Acquire) != parks);
    }

    fn wait_writer(parked: impl Fn() -> bool) {
        let deadline = Instant::now() + PATIENCE;
        while !parked() {
            assert!(Instant::now() < deadline, "the writer parks at its gate");
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Each commit takes `longer` more from now on, as on a slow disk.
    fn slow_down(&self, longer: Duration) {
        let longer = u64::try_from(longer.as_micros()).unwrap();
        self.longer.store(longer, Ordering::Release);
    }

    /// Lets the writer run freely again.
    fn free(&self) {
        self.gated.store(false, Ordering::Release);
    }
}

/// A gate freed and closed again before its writer looked holds the writer all
/// the same, and `close` returns as soon as the writer has seen it.
#[test]
fn a_gate_closed_right_after_it_was_free_is_seen() {
    let gate = Arc::new(TurnGate::default());
    let turns = Arc::new(AtomicU64::new(0));
    let (of_writer, counted) = (Arc::clone(&gate), Arc::clone(&turns));
    // It ends with the test, which holds the gate until then.
    let writer = thread::spawn(move || {
        while Arc::strong_count(&of_writer) > 1 {
            of_writer.before_turn();
            counted.fetch_add(1, Ordering::AcqRel);
            of_writer.idle();
        }
    });
    gate.close();
    for _ in 0..100 {
        let began = Instant::now();
        gate.free();
        gate.close();
        assert!(began.elapsed() < PATIENCE / 2, "it waits for its patience");
        let held = turns.load(Ordering::Acquire);
        thread::sleep(Duration::from_millis(3));
        assert_eq!(turns.load(Ordering::Acquire), held, "a turn, closed");
        gate.grant();
        assert_eq!(turns.load(Ordering::Acquire), held + 1, "one turn");
    }
    gate.free();
    drop(gate);
    writer.join().unwrap();
}

/// A writer of `mode` whose loop runs on a thread of the test, through `gate`.
fn writer_gated(
    path: PathBuf,
    events: Events,
    hooks: Hooks,
    cancel: Arc<AtomicBool>,
    gate: Arc<TurnGate>,
    mode: crate::writer::StorageMode,
    shards: usize,
) -> Result<Writer, Failure> {
    let told_to_stop = Arc::clone(&cancel);
    let (writer, start) = Writer::stepped(
        path,
        events,
        hooks,
        cancel,
        Arc::new(crate::session_time::SystemClock::new().unwrap()),
        None,
        false,
        mode,
        shards,
    )?;
    let exit = writer.stepped_exit_cell();
    // The thread ends with the writer's loop: `Writer::is_finished` reads
    // its exit.
    let _detached = thread::Builder::new()
        .name("gated-writer".into())
        .spawn(move || {
            let seam = Arc::clone(&gate);
            crate::writer::BEFORE_GROUP_COMMIT.with(|cell| {
                *cell.borrow_mut() = Some(Box::new(move |members: &[crate::writer::Member]| {
                    seam.before_commit(members);
                }));
            });
            let mut refused = false;
            let result = match start.boot() {
                None => Ok(()),
                Some(mut writer_loop) => loop {
                    gate.before_turn();
                    let refuses = gate.refuses.load(Ordering::Acquire);
                    if std::mem::replace(&mut refused, refuses) != refuses {
                        told_to_stop.store(true, Ordering::Relaxed);
                        writer_loop.refuse_writes(refuses);
                    }
                    let turn = writer_loop.turn();
                    writer_loop.announce_cancel();
                    match turn {
                        crate::writer::WriterTurn::Again => {}
                        crate::writer::WriterTurn::Wait { .. } => gate.idle(),
                        crate::writer::WriterTurn::Exit(result) => break result,
                    }
                },
            };
            *exit.lock().unwrap() = Some(result);
        })
        .map_err(|_| Failure::plain("writer_spawn"))?;
    Ok(writer)
}

fn with_runtime_layout(
    max_exchanges: u32,
    writer: TestWriter,
    hooks: Hooks,
    test: impl FnOnce(&mut Runtime<'_>, &Path),
) {
    with_runtime_sessions(max_exchanges, 128, writer, hooks, test);
}

/// `with_runtime_layout` with an owner session table of `max_sessions`.
fn with_runtime_sessions(
    max_exchanges: u32,
    max_sessions: u32,
    writer: TestWriter,
    hooks: Hooks,
    test: impl FnOnce(&mut Runtime<'_>, &Path),
) {
    let directory = Directory::new();
    with_runtime_at(
        &directory.0,
        max_exchanges,
        max_sessions,
        writer,
        hooks,
        test,
    );
}

/// `with_runtime_sessions` on the store and journal of `directory`, which
/// it keeps: a second call reopens what the first left.
fn with_runtime_at(
    directory: &Path,
    max_exchanges: u32,
    max_sessions: u32,
    writer: TestWriter,
    hooks: Hooks,
    test: impl FnOnce(&mut Runtime<'_>, &Path),
) {
    // A restart on `directory` reopens the journal and the store of the
    // runtime before it (`child_spawns`).
    crate::child_spawns::settle();
    let events = Events::open(&directory.join("events.jsonl")).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let path = directory.join("store.sqlite");
    let (writer, shards) = match writer {
        TestWriter::Single(clock) => (
            Writer::spawn_with_clock(path, events.clone(), hooks.clone(), cancel.clone(), clock),
            0,
        ),
        TestWriter::Log => (
            Writer::spawn_configured_sharded(
                path,
                events.clone(),
                hooks.clone(),
                cancel.clone(),
                None,
                false,
                crate::writer::StorageMode::Log,
                0,
            ),
            0,
        ),
        TestWriter::LogGated(gate) => (
            writer_gated(
                path,
                events.clone(),
                hooks.clone(),
                cancel.clone(),
                gate,
                crate::writer::StorageMode::Log,
                0,
            ),
            0,
        ),
        TestWriter::ShardedLogGated(count, gate) => (
            writer_gated(
                path,
                events.clone(),
                hooks.clone(),
                cancel.clone(),
                gate,
                crate::writer::StorageMode::Log,
                count.get(),
            ),
            count.get(),
        ),
        TestWriter::DurableGated(gate) => (
            writer_gated(
                path,
                events.clone(),
                hooks.clone(),
                cancel.clone(),
                gate,
                crate::writer::StorageMode::Durable,
                0,
            ),
            0,
        ),
        TestWriter::Sharded(count) => (
            Writer::spawn_configured_sharded(
                path,
                events.clone(),
                hooks.clone(),
                cancel.clone(),
                None,
                false,
                crate::writer::StorageMode::Durable,
                count.get(),
            ),
            count.get(),
        ),
        TestWriter::ShardedLog(count) => (
            Writer::spawn_configured_sharded(
                path,
                events.clone(),
                hooks.clone(),
                cancel.clone(),
                None,
                false,
                crate::writer::StorageMode::Log,
                count.get(),
            ),
            count.get(),
        ),
        TestWriter::ShardedClock(count, clock) => (
            Writer::spawn_sharded_with_clock(
                path,
                events.clone(),
                hooks.clone(),
                cancel.clone(),
                clock,
                count.get(),
            ),
            count.get(),
        ),
    };
    let mut writer = writer.unwrap();
    let boot = wait_for_boot(&writer);
    let (incarnation, epoch) = (boot.grant.incarnation(), boot.grant.epoch());
    let mut authority =
        OwnerAuthority::from_grant(boot.grant, nz(1 + u32::try_from(shards).unwrap())).unwrap();
    let outbox = authority
        .create_outbox(
            LogicalOwnerId::new(0),
            NonZeroUsize::new(128).unwrap(),
            nz(65536),
        )
        .unwrap();
    let mut owner = Owner::new(
        OwnerConfig {
            max_sessions: nz(max_sessions),
            max_routes: nz(max_sessions.max(128)),
            max_exchanges: nz(max_exchanges),
            max_deliveries: nz(max_exchanges),
            session_qos2_exchanges: nz(crate::settings::DEFAULT_INFLIGHT.into()),
            account: AccountId::new(1),
            outgoing_bytes: OUTGOING_BYTES.with(std::cell::Cell::get).unwrap_or(1 << 26),
            payload_bytes: PayloadBytes::new(PAYLOAD_BYTES.with(std::cell::Cell::get)),
            resolution_delay: LogicalDuration::new(10000),
            retained_operations: nz(128),
            remembered_connections: nz(8),
            filter_key: FilterKey::new([7; 16]),
        },
        outbox,
    )
    .unwrap();
    owner.watch_bindings();
    owner.set_open_resolution_delay(open_resolution_delay());
    owner.set_retained_in_flight(
        retained_in_flight(Limits::BOUNDED.in_flight, boot.storage_mode),
        PAYLOAD_BYTES.with(std::cell::Cell::get),
    );
    if shards != 0 {
        owner.enable_inline_claims();
        owner.enable_delegated_deliveries();
    }
    // A test that asks for more sessions than the others may have them connected.
    let connections = if max_sessions > 128 { 128 } else { 16 };
    let mut runtime = Runtime {
        progress: 0,
        wake: writer.wake.clone(),
        limits: Limits {
            connections,
            ..Limits::BOUNDED
        },
        listeners: crate::security::ListenerRuntime::single(None),
        security: None,
        access: std::sync::Arc::new(mqttiumd_contract::access::AllowAll),
        reload: Default::default(),
        auth: crate::auth::gate::AuthState::new(
            vec![crate::auth::gate::ListenerAuth::native()],
            super::CONNECT_DEADLINE,
        ),
        message_expiry_request: None,
        message_expiry_retry: false,
        message_expiry_retry_attempts: 0,
        message_expiry_deferred: super::wait_bound::OwedInstant::NONE,
        message_expiry_observation: None,
        message_expiry_after: None,
        message_expiry_scan: Instant::now(),
        wait_bound: std::cell::Cell::default(),
        message_expiry_input: None,
        message_scan_left: false,
        session_scan_left: false,
        pass_now: None,
        counters_due: super::wait_bound::OwedInstant::NONE,
        local_tallies: events.local_tallies(),
        message_expiry_refused: false,
        message_expiry_blocked: false,
        will_barrier_blocked: false,
        last_refusal: None,
        peer_deadlines: Default::default(),
        message_last_time: None,
        last_message_clock_sync: Instant::now(),
        message_clock_needed: true,
        clock: boot.clock,
        civil: boot.civil,
        system_clock: boot.system_clock,
        clock_anchor: boot.clock_anchor,
        clock_checkpoint: None,
        clock_checkpoint_deferred: super::wait_bound::OwedInstant::NONE,
        last_clock_checkpoint: Instant::now(),
        anchor_used: false,
        checkpoint_degraded: false,
        expiry_timers: BTreeMap::new(),
        session_deadlines: SessionDeadlines::default(),
        lifecycle: super::lifecycle_queue::waiting::LifecycleQueue::default(),
        last_expiry_inventory: None,
        owner,
        _authority: authority,
        shards: None,
        shard_notices: Vec::new(),
        pending_suback_notify: SegmentedSet::default(),
        incarnation,
        epoch,
        writer: StoreHandle::Threaded(&mut writer),
        events,
        peers: PeerTable::new(connections),
        topic_cache: codec::TopicCache::new(),
        ready_peers: net::ReadyQueue::new(),
        room_wanted: true,
        input_room: Arc::new(net::InputRoom::new(usize::MAX, net::PACKET_ROOM)),
        admitted_of: Vec::new(),
        ready_raw: Vec::new(),
        pending_peers: PendingPeers::new(connections),
        capacity_waiters: 0,
        retiring: Retiring::default(),
        newcomers: Vec::new(),
        first_lane: 0,
        stopping: false,
        session_ids: boot.sessions.values().map(|s| s.id).collect(),
        session_revisions: SegmentedMap::default(),
        sessions: boot.sessions.into(),
        session_requests: SessionRequests::new(),
        will_connects: BTreeMap::new(),
        closing_generations: BTreeMap::new(),
        incumbents: SegmentedMap::default(),
        will_reads: None,
        writer_pending: page_quota(Limits::BOUNDED.in_flight),
        last_will_deferred: None,
        next_session_request: 0,
        generation: ConnectionGeneration::new(0),
        peer_cursor: 0,
        peer_keys: Vec::new(),
        scratch_incoming: VecDeque::new(),
        scratch_written: Vec::new(),
        scratch_progress: Vec::new(),
        scratch_responses: Vec::new(),
        queue_dropped: crate::runtime::QueueDroppedJournal::new(16),
        sink_close: Vec::new(),
        sink_output_ended: Vec::new(),
        sink_mark_pending: Vec::new(),
        sink_work_targets: Vec::new(),
        sink_attach_ready: Vec::new(),
        sink_suback_ready: Vec::new(),
        inputs: Ordered::default(),
        ack_inputs: Ordered::default(),
        ack_streak: 0,
        releases: Releases::default(),
        control_inputs: Lane::default(),
        closing_inputs: Closes::new(16),
        terminal_inputs: Results::default(),
        terminal_effects: ScopedSeqMap::new(),
        deferred_inputs: VecDeque::new(),
        deferred_by_conn: SegmentedMap::default(),
        business_reserve: Limits::BOUNDED.control_reserve(),
        deferred_route_packets: 0,
        effects_awaited: false,
        deferred_retries: 0,
        deferred_refusal: None,
        wide: Default::default(),
        others_went: false,
        will_read_waits: false,
        progress_at: super::peer_deadlines::Progress {
            credit: Instant::now(),
            line: Instant::now(),
        },
        #[cfg(test)]
        force_result_capacity: None,
        #[cfg(test)]
        force_packet_capacity: None,
        #[cfg(test)]
        force_ack_capacity: None,
        #[cfg(test)]
        forced_release_owed: false,
        #[cfg(test)]
        force_pubrec_capacity: None,
        #[cfg(test)]
        hold_delivery_claimed: false,
        hold_effects: false,
        hold_inbound_released: false,
        #[cfg(test)]
        hold_receipts_collected: false,
        #[cfg(test)]
        hold_will_page: false,
        #[cfg(test)]
        hold_barrier_of: None,
        hold_lifecycle_plan: false,
        #[cfg(test)]
        held_barrier: None,
        #[cfg(test)]
        force_result_slots: None,
        #[cfg(test)]
        force_work_capacity: None,
        #[cfg(test)]
        held_results: Vec::new(),
        #[cfg(test)]
        selection_trace: None,
        #[cfg(feature = "model-trace")]
        takeover_trace: None,
        timers: crate::runtime::timers::Timers::default(),
        inflight: ScopedSeqMap::new(),
        inflight_route_ops: ScopedSeqMap::new(),
        lifecycle_inflight: BTreeMap::new(),
        reply_pools: crate::writer::permits::ReplyPools::new(),
        answer_permits: Vec::new(),
        lifecycle_room_waits: false,
        lifecycle_settle_due: false,
        lifecycle_extra_steps: 0,
        lifecycle_plans: Vec::new(),
        reply_room_waits: false,
        scratch_lifecycle_ops: Vec::new(),
        outbox_lifecycle_resolves: BTreeSet::new(),
        control_barriers_answered: 0,
        last_session_change: None,
        batch_session_changes: Vec::new(),
        session_cardinality_dirty: false,
        last_session_cardinality: None,
        work_reads: ScopedSeqMap::new(),
        page_permits: ScopedSeqMap::new(),
        read_line: ReadLine::new(16),
        room: RoomWatch::default(),
        pending_work: Turns::new(16),
        queued_work_sessions: SegmentedSet::default(),
        cached_bindings: SegmentedMap::default(),
        bindings_dirty: true,
        rebound: Vec::new(),
        scratch_rebound: Vec::new(),
        timers_dirty: false,
        receipt_pressure_blocked: false,
        last_work_scan: Instant::now(),
        last_will_scan: Instant::now(),
        last_maintenance_flush: Instant::now(),
        maintenance_needed: false,
        maintenance_asked: None,
        #[cfg(feature = "test-hooks")]
        work_cache: BTreeMap::new(),
        #[cfg(feature = "test-hooks")]
        deferred_work: VecDeque::new(),
        #[cfg(feature = "test-hooks")]
        emission_barriers: VecDeque::new(),
        #[cfg(feature = "test-hooks")]
        last_consume_result: None,
        started: Instant::now(),
        #[cfg(feature = "test-hooks")]
        captured: None,
        #[cfg(feature = "test-hooks")]
        hooks,
        #[cfg(feature = "test-hooks")]
        deferred_ack: None,
        #[cfg(feature = "test-hooks")]
        deferred_ack_used: false,
        retained_output: Default::default(),
        frames: ScopedSeqMap::new(),
        puback_observation: 0,
        #[cfg(feature = "test-hooks")]
        copied_puback: None,
        #[cfg(feature = "test-hooks")]
        deferred_outgoing_written: None,
        #[cfg(feature = "test-hooks")]
        copied_outgoing_frame: None,
        #[cfg(feature = "test-hooks")]
        last_finish_result: None,
        #[cfg(feature = "test-hooks")]
        copied_session_change: None,
        #[cfg(feature = "test-hooks")]
        copied_session_close: None,
    };
    runtime.events.notify(&runtime.wake);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut cursor = None;
        loop {
            runtime
                .writer
                .threaded_mut()
                .sender
                .send(Request::Recovery(cursor))
                .unwrap();
            let Response::Recovery(page) = runtime
                .writer
                .threaded_mut()
                .receiver
                .recv_timeout(PATIENCE)
                .unwrap()
            else {
                panic!("recovery response");
            };
            let mut page = page.unwrap();
            cursor = page.next;
            if let Some(targets) = ADMISSION_TARGETS.with(std::cell::Cell::get) {
                for fact in page.facts.as_mut_slice() {
                    if let mqttiumd_contract::effects::RecoveredFact::Limits {
                        max_targets_per_admission,
                        ..
                    } = fact
                    {
                        *max_targets_per_admission = targets;
                    }
                }
            }
            runtime
                .queue(Input::Recovery {
                    facts: page.facts,
                    last: cursor.is_none(),
                })
                .unwrap();
            runtime.drain_inputs().unwrap();
            if cursor.is_none() {
                break;
            }
        }
        assert!(!runtime.owner.is_recovering());
        if let Some(policy) = START_ACCESS.with_borrow(Clone::clone) {
            runtime.swap_access(policy);
        }
        if shards != 0 {
            let outboxes = (1..=shards)
                .map(|index| {
                    runtime
                        ._authority
                        .create_outbox(
                            LogicalOwnerId::new(index as u64),
                            NonZeroUsize::new(128).unwrap(),
                            nz(64),
                        )
                        .unwrap()
                })
                .collect();
            let pool = crate::delivery_shard::ShardPool::spawn(
                outboxes,
                runtime.writer.threaded_mut().take_shard_handles(),
                runtime.owner.shard_limits().unwrap(),
                (runtime.access.clone(), runtime.owner.access_revision()),
                runtime.owner.hand_over_claims(),
                Limits::BOUNDED,
                runtime.events.clone(),
                runtime.clock.clone(),
                runtime.wake.clone(),
                cancel.clone(),
            )
            .unwrap_or_else(|spawn| panic!("shard spawn: {:?}", spawn.failure));
            runtime.set_shards(Some(pool));
        }

        test(&mut runtime, directory);
    }));
    for (_, peer) in std::mem::take(&mut runtime.peers) {
        peer.io.close();
        runtime.retiring.push(peer.io);
    }
    let deadline = Instant::now() + PATIENCE;
    for mut connection in runtime.retiring {
        while !connection.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            connection.join_finished(),
            "socket cleanup exceeded its bound"
        );
    }
    cancel.store(true, Ordering::Relaxed);
    if let Some(shards) = runtime.shards.take() {
        shards.shutdown(PATIENCE).unwrap();
    }
    writer.sender.send(Request::Stop).unwrap();
    while !writer.is_finished() && Instant::now() < deadline {
        while writer.receiver.try_recv().is_ok() {}
        thread::sleep(Duration::from_millis(1));
    }
    writer.join_finished().expect("writer released after test");
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
}

/// The boot of a store the test spawned. A set-up has no deadline: the
/// boot creates the store's schema through a series of synced writes,
/// which a disk busy with other work stalls for many seconds each, beyond
/// any fixed patience. The wait ends with the boot, its refusal, or the end
/// of the writer's thread without one (a panic of the store's open); a
/// writer that never answers is the test runner's to report and end.
fn wait_for_boot(writer: &Writer) -> crate::writer::Boot {
    writer
        .boot
        .recv()
        .expect("the writer's thread ended without a boot")
        .unwrap()
}

/// Stops a run under test when dropped: by the thread that would have
/// stopped it, also when that thread fails.
#[cfg(feature = "test-hooks")]
struct CancelOnDrop<'a>(&'a AtomicBool);
#[cfg(feature = "test-hooks")]
impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Waits until the writer's thread left its start-up, its boot sent, or
/// ended there; without a deadline, as `wait_for_boot`.
#[cfg(feature = "test-hooks")]
fn wait_until_entered(writer: &Writer) {
    while !writer.entered_its_loop() && !writer.is_finished() {
        thread::sleep(Duration::from_millis(1));
    }
}

/// A connection the test made, whose CONNECT, sent by the test, is part of
/// a case's set-up: its CONNECT deadline is the test's `PATIENCE`, as every
/// other wait of a set-up, not the product's `CONNECT_DEADLINE`. The
/// product's three seconds run in real time from the take of the CONNECT
/// to the CONNACK, the store's commit of the Open included, which a machine busy
/// with other work can stall past them: the connection would be closed for
/// `connect_deadline` before the set-up's CONNACK. The cases whose subject
/// is that deadline make their connections with `accepted_peer`.
fn peer(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let (client, socket) = test_connection();
    peer_on(runtime, client, socket)
}

/// A connection the test made, accepted at the instant the product stamps
/// an acceptance: its CONNECT deadline is the product's.
fn accepted_peer(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let (client, socket) = test_connection();
    peer_with_budget(runtime, client, socket, CONNECT_DEADLINE)
}

/// The client's end and the broker's end of a TCP connection.
fn test_connection() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    let (socket, _) = listener.accept().unwrap();
    (client, socket)
}

/// `peer` on the two ends of a connection the test made.
fn peer_on(
    runtime: &mut Runtime<'_>,
    client: TcpStream,
    socket: TcpStream,
) -> (ConnectionGeneration, TcpStream) {
    peer_with_budget(runtime, client, socket, PATIENCE)
}

/// A connection on the two ends the test made whose CONNECT deadline
/// comes `connect_budget` after now: its acceptance is stamped that much
/// less the product's `CONNECT_DEADLINE` from now, the only use the
/// runtime makes of that stamp.
fn peer_with_budget(
    runtime: &mut Runtime<'_>,
    client: TcpStream,
    socket: TcpStream,
    connect_budget: Duration,
) -> (ConnectionGeneration, TcpStream) {
    runtime.generation = runtime.generation.checked_next().unwrap();
    let generation = runtime.generation;
    let ready = (runtime.ready_peers.clone(), generation.get());
    let limits = runtime.transport_limits();
    runtime.pending_peers.insert(generation);
    let now_ns = runtime.elapsed_ns(crate::mono::now());
    let created_ns =
        now_ns + u64::try_from(connect_budget.saturating_sub(CONNECT_DEADLINE).as_nanos()).unwrap();
    runtime.peers.insert(
        generation,
        Peer {
            io: net::spawn_with_ready(
                socket,
                runtime.clock.clone(),
                runtime.wake.clone(),
                ready,
                runtime.system_clock,
                limits,
            )
            .unwrap(),
            created_ns,
            connect_taken_ns: u64::MAX,
            last_packet_ns: now_ns,
            live_given: false,
            ingress: 0,
            arrived: Arrived::default(),
            opened_by_seq: 0,
            session: None,
            receiving: None,
            cold: None,
            connect_expiry: SessionExpiry::OnDisconnect,
            max_packet: 268_435_455,
            receive_maximum: crate::settings::DEFAULT_INFLIGHT,
            window: runtime.limits.settings.window(),
            keep_alive: 0,
            version: None,
            connected: false,
            pending: false,
            will_managed: false,
            has_opened_by: false,
            shrink_listed: false,
            armed: 0,
            deadline_due: false,
            read_deferred: ReadDeferral::NONE,
            active_ns: now_ns,
            held: [0; PeerDeadline::ALL.len()],
            last_frame: FrameLink::NONE,
            listener: crate::security::ListenerId(0),
            source: None,
            auth: crate::security::PeerAuth::Anonymous,
        },
    );
    if let Some(peer) = runtime.peers.get_mut(&generation) {
        if let Some(on) = runtime.listeners.get_mut(peer.listener.index()) {
            on.open += 1;
        }
        runtime
            .peer_deadlines
            .arm(generation, peer, runtime.started, runtime.progress_at);
    }
    (generation, client)
}

fn connect_packet(client: &[u8]) -> codec::Connect {
    codec::Connect {
        version: codec::Version::V5,
        will: None,
        client_id: SharedBytes::copy_from(client, BOUNDS.max_client_id).unwrap(),
        clean_start: false,
        expiry: SessionExpiry::Never,
        keep_alive: 10,
        max_packet_size: 65536,
        receive_maximum: 8,
        topic_alias_maximum: 0,
        request_problem_information: true,
        credentials: codec::Credentials::default(),
    }
}

// The new Will existence barrier is a real writer read preceding Open.
// Service this preflight without fabricating, consuming or weakening the
// authentic lifecycle result that each boundary regression retains.
fn next_control_reply(runtime: &mut Runtime<'_>) -> ControlResponse {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .expect("control reply budget");
        let response = runtime
            .writer
            .threaded_mut()
            .control_receiver
            .recv_timeout(remaining)
            .unwrap();
        if matches!(&response, ControlResponse::WillBarrier { .. }) {
            settings_applied(runtime);
            runtime.apply_control_response(response).unwrap();
            runtime.drain_inputs().unwrap();
        } else {
            return response;
        }
    }
}

/// The core is given the connections of the CONNECTs just taken, and nothing
/// else: a test that reads the answers of the store without a pass has their
/// sessions opened by those answers. As in a pass, a connection that is gone
/// is not given.
fn settings_applied(runtime: &mut Runtime<'_>) {
    while let Some(at) =
        (runtime.inputs.iter()).position(|input| matches!(input, Input::ConnectionSettings { .. }))
    {
        let settings = runtime.inputs.remove(at).unwrap();
        if let Input::ConnectionSettings { connection, .. } = &settings
            && !runtime.connect_ended(*connection)
        {
            step_settings(runtime, settings);
        }
    }
}

fn step_settings(runtime: &mut Runtime<'_>, settings: Input) {
    let grant = TurnGrant {
        work_limit: runtime.limits.turn_work,
    };
    let outcome = runtime.owner.step(settings, grant);
    assert!(matches!(outcome, StepOutcome::Applied { .. }));
}

fn pump(runtime: &mut Runtime<'_>) {
    runtime.writer_results().unwrap();
    runtime.connections().unwrap();
    runtime.discover_work();
    runtime.drain_inputs().unwrap();
    runtime.dispatch().unwrap();
}

/// Whether the CONNECT of `generation` knows that its client's Will is still
/// stored, and waits for it.
fn awaits_its_will(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    (runtime.will_connects.get(&generation)).is_some_and(|waiting| waiting.reported_pending)
}

#[track_caller]
fn until(runtime: &mut Runtime<'_>, condition: impl Fn(&Runtime<'_>) -> bool) {
    until_within(runtime, PATIENCE, condition);
}

/// `until` for a wait that spans several durable commits, one after the
/// other: its budget is that of the commits on a slow disk.
#[track_caller]
fn until_within(
    runtime: &mut Runtime<'_>,
    budget: Duration,
    condition: impl Fn(&Runtime<'_>) -> bool,
) {
    let deadline = Instant::now() + budget;
    while !condition(runtime) && Instant::now() < deadline {
        pump(runtime);
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        condition(runtime),
        "runtime failed to make bounded progress: inputs={:?} control={:?} closing={:?} terminal={:?} sessions={} requests={} lifecycle={:?} frames={} timers={} status={:?}",
        runtime.inputs,
        runtime.control_inputs,
        runtime.closing_inputs,
        runtime.terminal_inputs,
        runtime.sessions.len(),
        runtime.session_requests.len(),
        runtime.lifecycle_inflight,
        runtime.frames.len(),
        runtime.timers.len(),
        runtime.owner.session_status()
    );
}

/// Reads the next frame, serving the runtime while it has not arrived: a
/// four-slot output lane is refilled by dispatches, and a wait for output
/// must not depend on how the transport's thread was scheduled.
fn served_frame(runtime: &mut Runtime<'_>, client: &mut TcpStream) -> (u8, Vec<u8>) {
    let deadline = Instant::now() + PATIENCE;
    let mut first = [0u8; 1];
    client
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    loop {
        match client.peek(&mut first) {
            Ok(0) => panic!("peer closed before any frame byte arrived"),
            Ok(_) => break,
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                assert!(Instant::now() < deadline, "no frame arrived");
                pump(runtime);
            }
            Err(err) => panic!("peek failed waiting for frame: {err:?}"),
        }
    }
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    read_frame(client)
}

fn try_read_frame(client: &mut impl Read) -> std::io::Result<(u8, Vec<u8>)> {
    let mut byte = [0];
    client.read_exact(&mut byte)?;
    let first = byte[0];
    let mut remaining = 0usize;
    for digit in 0..4 {
        client.read_exact(&mut byte)?;
        remaining |= usize::from(byte[0] & 127) << (digit * 7);
        if byte[0] & 128 == 0 {
            assert!(remaining <= BOUNDS.max_packet);
            let mut body = vec![0; remaining];
            client.read_exact(&mut body)?;
            return Ok((first, body));
        }
    }
    panic!("malformed server frame");
}

fn read_frame(client: &mut impl Read) -> (u8, Vec<u8>) {
    try_read_frame(client).unwrap()
}

/// The identifiers of the last publication that has a place in the window of its
/// connection, and of the one that finds none.
const LAST: u16 = crate::settings::DEFAULT_INFLIGHT;
const OVER: u16 = LAST + 1;

fn publish_body(packet_id: u16) -> Vec<u8> {
    let [high, low] = packet_id.to_be_bytes();
    vec![0, 1, b't', high, low, 0, b'v']
}
/// Runs the core until it has given a live message to `generation`.
#[track_caller]
fn given_live(runtime: &mut Runtime<'_>, generation: ConnectionGeneration) {
    for _ in 0..8 {
        runtime.drain_inputs().unwrap();
        if runtime.peers[&generation].live_given {
            return;
        }
    }
    panic!("the message was not given to its connection");
}

/// Visits the connections until `generation`, which is closed, is gone.
#[track_caller]
fn gone(runtime: &mut Runtime<'_>, generation: ConnectionGeneration) {
    let deadline = Instant::now() + PATIENCE;
    while runtime.peers.contains_key(&generation) {
        assert!(Instant::now() < deadline, "the close never ended");
        runtime.connections().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn closing_qos0_without_collecting_written_retires_the_exact_attempt() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"qos0-close"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        runtime
            .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', 0])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x90);
        // The transport keeps the frame: it never writes it.
        runtime.peers[&generation].io.hold_output(true);
        runtime
            .packet(generation, 0x30, vec![0, 1, b't', 0, b'v'])
            .unwrap();
        given_live(runtime, generation);
        runtime
            .close(generation, "test_close_before_written")
            .unwrap();
        gone(runtime, generation);
        assert_eq!(qos0_drops(directory), 1, "the loss has its record");
        let freed = runtime.ready_peers.live.freed();
        assert!(freed.memory > 0 && freed.memory == freed.writing);
    });
}

/// The transport of a connection ends while the core closes it: a frame that it
/// kept is over, and its report is not there yet. The core waits for it, so the
/// loss has its record.
#[test]
fn a_close_waits_for_the_report_of_a_live_message_that_its_transport_lost() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = connected(runtime, b"lost-at-the-close");
        runtime
            .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', 0])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x90);
        let output = runtime.peers[&generation].io.wire_pause();
        output.hold_output(true);
        runtime
            .packet(generation, 0x30, vec![0, 1, b't', 0, b'v'])
            .unwrap();
        given_live(runtime, generation);
        // The transport ends the frame and says so, then stops before its report.
        let (at_hold, release) = output.hold_reports();
        output.close();
        at_hold.recv_timeout(PATIENCE).unwrap();
        runtime.close(generation, "test_close").unwrap();
        for _ in 0..20 {
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        release.send(()).unwrap();
        gone(runtime, generation);
        assert_eq!(qos0_drops(directory), 1, "the loss has its record");
        let journal = journal_file_text(directory.join("events.jsonl"));
        let mut losses = (journal.lines()).filter(|line| line.contains("\"qos0_dropped\""));
        assert!(losses.all(|line| line.contains("\"write_failed\"")));
    });
}

/// With delivery shards such a loss has the same reason: the write failed. The
/// end of the connection is not what lost it.
#[test]
fn a_live_message_that_a_shard_loses_in_its_output_has_the_same_reason() {
    let shards = TestWriter::Sharded(NonZeroUsize::new(2).unwrap());
    with_runtime_layout(128, shards, Hooks::default(), |runtime, directory| {
        let (generation, mut client) = connected(runtime, b"lost-in-a-shard");
        runtime
            .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', 0])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x90);
        let has = |kind: &str, detail: &str| {
            journal_file_text(directory.join("events.jsonl"))
                .lines()
                .any(|line| line.contains(kind) && line.contains(detail))
        };
        let output = runtime.peers[&generation].io.wire_pause();
        output.hold_output(true);
        runtime
            .packet(generation, 0x30, vec![0, 1, b't', 0, b'v'])
            .unwrap();
        until(runtime, |_| has("\"frame_queued\"", "\"PUBLISH\""));
        output.close();
        until(runtime, |r| {
            !r.peers.contains_key(&generation) && qos0_drops(directory) == 1
        });
        assert!(has("\"qos0_dropped\"", "\"write_failed\""));
    });
}

/// A message that expired in the output of its client has the two records of
/// such a loss: its frame did not begin, and the message was dropped.
#[test]
fn a_qos0_message_that_expired_in_an_output_has_its_record() {
    use mqttiumd_contract::ids::{EffectSeq, RunEpoch};
    use mqttiumd_contract::pubsub::{LiveOrigin, VolatilePublicationId};
    with_runtime(128, |runtime, directory| {
        let (generation, _client) = connected(runtime, b"expired");
        let connection = ConnectionKey {
            session: runtime.peers[&generation].session.expect("its session"),
            generation,
        };
        let publication = VolatilePublicationId {
            source: connection,
            ingress_order: 1,
        };
        runtime
            .live_ended(net::LiveEnd {
                effect: EffectId {
                    epoch: RunEpoch::new(1),
                    owner: LogicalOwnerId::new(1),
                    sequence: EffectSeq::new(1),
                },
                connection,
                origin: LiveOrigin::Volatile { publication },
                end: net::FrameEnd::Expired,
            })
            .unwrap();
        let journal = journal_file_text(directory.join("events.jsonl"));
        let of = |kind: &str| {
            (journal.lines())
                .filter(|line| line.contains(kind))
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .collect::<Vec<_>>()
        };
        let not_started = of("\"message_transmission_not_started\"");
        assert_eq!(not_started.len(), 1);
        assert_eq!(not_started[0]["details"]["reason"], "Expired");
        let dropped = of("\"qos0_dropped\"");
        assert_eq!(dropped.len(), 1);
        assert_eq!(dropped[0]["details"]["reason"], "message_expired");
    });
}

/// Review SO2: the transport wrote a QoS 0 frame and published its
/// completion, which the coordinator has not collected yet (the
/// single-owner mode parks it for the next pass; a reactor thread publishes
/// it at any instant). A close before the next visit of the peer (orderly
/// shutdown, a takeover) reports the frame written, never refused.
#[test]
fn closing_after_an_uncollected_qos0_completion_reports_it_written_not_refused() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"qos0-written-close"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        runtime
            .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', 0])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x90);
        until(runtime, |r| r.frames.is_empty());
        runtime
            .packet(generation, 0x30, vec![0, 1, b't', 0, b'v'])
            .unwrap();
        given_live(runtime, generation);
        assert_eq!(read_frame(&mut client).0, 0x30, "the frame was written");
        let deadline = Instant::now() + PATIENCE;
        while !runtime.peers[&generation].io.has_pending_written() {
            assert!(Instant::now() < deadline, "no completion was published");
            thread::sleep(Duration::from_millis(1));
        }
        runtime.close(generation, "shutdown").unwrap();
        gone(runtime, generation);
        assert_eq!(qos0_drops(directory), 0, "it was written");
        assert!(input_end_flush::frame_written(
            directory, generation, "PUBLISH"
        ));
    });
}

/// The QoS 0 drops the broker recorded, read from complete event lines.
fn qos0_drops(directory: &Path) -> usize {
    let events = journal_file_text(directory.join("events.jsonl"));
    let complete = events.rfind('\n').map_or("", |end| &events[..end]);
    complete
        .lines()
        .filter(|line| line.contains("\"qos0_dropped\""))
        .count()
}

/// A subscriber at QoS 0 whose output the test holds: nothing drains it
/// until the test takes a frame and reports it written. The messages, more
/// than the output queue holds, are published by `publish`, which returns
/// once the broker has taken each one. No message may be dropped for the
/// queue of the subscriber, and they leave in the order of their
/// publication. The broker leaves `RESERVE` places of the queue to
/// acknowledgements and to QoS 1 and 2 publications. The subscriber is
/// silent throughout and negotiates no Keep Alive: on a slow disk the
/// burst outlasts one and a half times a Keep Alive, whose close is
/// `a_silent_subscriber_past_its_keep_alive_drops_its_held_qos0_window`.
fn burst_reaches_a_subscriber_whose_output_is_held(
    client: &'static [u8],
    publish: impl Fn(&mut Runtime<'_>, ConnectionGeneration, &mut TcpStream, u16),
) {
    const MESSAGES: u16 = 300;
    const RESERVE: usize = 32;
    const _: () = assert!(MESSAGES as usize > net::OUTPUT_SLOTS);
    // A table wide enough for the hundred to wait: deliveries that wait for
    // a window may hold half of the volatile queue, which has its size.
    with_runtime(4096, |runtime, directory| {
        let (subscriber, mut reader) = peer(runtime);
        let mut connect = connect_packet(client);
        connect.keep_alive = 0;
        runtime.connect(subscriber, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut reader).0, 0x20);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 0])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut reader).0, 0x90);
        let (publisher, mut writer) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"burst-publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut writer).0, 0x20);
        until(runtime, |r| {
            r.inflight.is_empty() && r.inputs.is_empty() && r.frames.is_empty()
        });

        let (lane, held) = std::sync::mpsc::sync_channel(net::OUTPUT_SLOTS);
        let original = std::mem::replace(
            &mut runtime.peers.get_mut(&subscriber).unwrap().io.outgoing,
            lane.into(),
        );
        for index in 0..MESSAGES {
            publish(runtime, publisher, &mut writer, index);
        }
        let settle = |runtime: &mut Runtime<'_>| {
            for _ in 0..40 {
                pump(runtime);
                thread::sleep(Duration::from_millis(1));
            }
        };
        settle(runtime);
        assert_eq!(
            qos0_drops(directory),
            0,
            "a message was dropped for the output queue of a connected subscriber: {:?}",
            journal_file_text(directory.join("events.jsonl"))
                .lines()
                .filter(|line| line.contains("\"qos0_dropped\""))
                .take(4)
                .collect::<Vec<_>>()
        );
        assert!(
            runtime.peers[&subscriber].closing().is_none(),
            "the subscriber was closed for its output queue"
        );

        // Each frame the test takes is reported written; the next ones follow.
        let mut delivered = Vec::new();
        let deadline = Instant::now() + PATIENCE;
        while delivered.len() < usize::from(MESSAGES) && Instant::now() < deadline {
            let frames: Vec<net::Write> = held.try_iter().collect();
            assert!(
                frames.len() <= net::OUTPUT_SLOTS - RESERVE,
                "{} QoS 0 frames at once leave no room for acknowledgements",
                frames.len()
            );
            for frame in frames {
                // The payload is the rank of the message, on two bytes.
                let mut bytes = frame.bytes.as_slice().to_vec();
                if let Some(payload) = &frame.payload {
                    bytes.extend_from_slice(payload.as_slice());
                }
                let rank = &bytes[bytes.len() - 2..];
                delivered.push(u16::from_be_bytes([rank[0], rank[1]]));
                if frame.live.is_some() {
                    let written = runtime.peers[&subscriber].io.live_is_written(frame);
                    runtime
                        .live_ended(written.expect("its record is asked for"))
                        .unwrap();
                } else {
                    let (effect, connection) = frame.correlation.expect("a correlated PUBLISH");
                    runtime
                        .written_complete(effect, connection, frame.total_len())
                        .unwrap();
                }
            }
            settle(runtime);
        }
        assert_eq!(delivered, (0..MESSAGES).collect::<Vec<_>>());
        assert_eq!(qos0_drops(directory), 0);
        runtime.peers.get_mut(&subscriber).unwrap().io.outgoing = original;
        runtime.packet(subscriber, 0xc0, vec![]).unwrap();
        assert_eq!(served_frame(runtime, &mut reader), (0xd0, vec![]));
    });
}

/// Record 0063. A QoS 0 publication waits for the output of its subscriber
/// as an acknowledgement does: the core emits a window of frames and the
/// next ones when a write completes. The broker used to emit the burst at
/// once and drop what found the queue full, although the subscriber was
/// connected and its queue the broker's own.
#[test]
fn a_qos0_burst_waits_for_the_output_of_its_subscriber_and_keeps_its_order() {
    burst_reaches_a_subscriber_whose_output_is_held(
        b"burst-volatile",
        |runtime, publisher, _, index| {
            let [high, low] = index.to_be_bytes();
            runtime
                .packet(publisher, 0x30, vec![0, 1, b't', 0, high, low])
                .unwrap();
            // The broker takes each publication as it is read.
            runtime.drain_inputs().unwrap();
        },
    );
}

/// The same for durable publications delivered to a QoS 0 subscription:
/// each is consumed in the store before its frame is emitted, so a frame
/// dropped for a full queue is a message the store no longer owes.
#[test]
fn durable_publications_to_a_qos0_subscription_wait_for_its_output() {
    burst_reaches_a_subscriber_whose_output_is_held(
        b"burst-consumed",
        |runtime, publisher, writer, index| {
            let [high, low] = (index + 1).to_be_bytes();
            let [first, second] = index.to_be_bytes();
            runtime
                .packet(
                    publisher,
                    0x32,
                    vec![0, 1, b't', high, low, 0, first, second],
                )
                .unwrap();
            until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
            assert_eq!(served_frame(runtime, writer).0, 0x40);
        },
    );
}

/// The counterpart of the burst tests' Keep Alive zero: a subscriber that
/// negotiated a Keep Alive of 10 s and stays silent past one and a half
/// times it is closed for it (MQTT-3.1.2-22), output held or not. It came
/// back to messages stored in its absence: the consumed QoS 0 frames its
/// output held are reported dropped, each for its closed connection. The
/// delivery beyond the window was never consumed and is not dropped.
#[test]
fn a_silent_subscriber_past_its_keep_alive_drops_its_held_qos0_window() {
    use mqttiumd_core::owner::QOS0_CONSUMED_WINDOW;
    let messages = u16::try_from(QOS0_CONSUMED_WINDOW).unwrap() + 1;
    with_runtime(4096, |runtime, directory| {
        let (subscriber, mut reader) = peer(runtime);
        let connect = || connect_packet(b"silent-consumed");
        assert_eq!(connect().keep_alive, 10);
        runtime.connect(subscriber, connect()).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut reader).0, 0x20);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 0])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut reader).0, 0x90);
        qos0_order::leave(runtime, subscriber);
        let (publisher, mut writer) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"silent-publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut writer).0, 0x20);
        until(runtime, |r| {
            r.inflight.is_empty() && r.inputs.is_empty() && r.frames.is_empty()
        });
        // The clock stands still: only the advance below makes S silent.
        let clock = crate::mono::Frozen::at(crate::mono::now());
        for index in 0..messages {
            let [high, low] = (index + 1).to_be_bytes();
            let [first, second] = index.to_be_bytes();
            runtime
                .packet(
                    publisher,
                    0x32,
                    vec![0, 1, b't', high, low, 0, first, second],
                )
                .unwrap();
            until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
            assert_eq!(served_frame(runtime, &mut writer).0, 0x40);
        }
        let (subscriber, _reader) = peer(runtime);
        runtime.connect(subscriber, connect()).unwrap();
        let (lane, held) = std::sync::mpsc::sync_channel(net::OUTPUT_SLOTS);
        let _original = std::mem::replace(
            &mut runtime.peers.get_mut(&subscriber).unwrap().io.outgoing,
            lane.into(),
        );
        // Each frame of the window is emitted once the store has consumed
        // its delivery, after the CONNACK: the window is waited for, then
        // the passes go on and the delivery beyond it must not follow.
        let held_frames = std::cell::Cell::new(0);
        let count_held = || {
            let new = held.try_iter();
            let messages = new.filter(|frame| frame.bytes.as_slice()[0] == 0x30);
            held_frames.set(held_frames.get() + messages.count());
            held_frames.get()
        };
        until(runtime, |_| count_held() >= QOS0_CONSUMED_WINDOW);
        for _ in 0..40 {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            count_held(),
            QOS0_CONSUMED_WINDOW,
            "one window of frames is held, the next delivery waits"
        );
        assert_eq!(qos0_drops(directory), 0);
        assert!(runtime.peers[&subscriber].closing().is_none());
        // The publisher speaks; S has been silent longer than 15 s.
        clock.advance(Duration::from_secs(16));
        runtime.packet(publisher, 0xc0, vec![]).unwrap();
        until(runtime, |r| {
            r.peers
                .get(&subscriber)
                .is_none_or(|p| p.closing().is_some())
                && qos0_drops(directory) == QOS0_CONSUMED_WINDOW
        });
        if let Some(closing) = runtime.peers.get(&subscriber).and_then(|p| p.closing()) {
            assert_eq!(closing.0, "keep_alive");
        }
        assert!(
            runtime
                .peers
                .get(&publisher)
                .is_some_and(|p| p.closing().is_none())
        );
        let journal = journal_file_text(directory.join("events.jsonl"));
        let reasons: Vec<String> = journal
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|e| e["kind"] == "qos0_dropped")
            .map(|e| {
                e["details"]["reason"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned()
            })
            .collect();
        assert_eq!(
            reasons,
            vec!["connection_closed".to_owned(); QOS0_CONSUMED_WINDOW]
        );
        assert!(
            journal.lines().any(|line| line.contains("keep_alive")),
            "the close is journalled as a Keep Alive close"
        );
    });
}

#[test]
fn retained_qos0_replay_waits_for_the_subscriber_output() {
    check_retained_qos0_replay(codec::Version::V5);
}

#[test]
fn mqtt311_retained_qos0_replay_waits_for_the_subscriber_output() {
    check_retained_qos0_replay(codec::Version::V311);
}

/// The SUBACK takes the last slot. The replay must wait for this particular
/// connection, while the second subscription makes progress on the same owner.
fn check_retained_qos0_replay(version: codec::Version) {
    use mqttiumd_core::owner::QOS0_CONSUMED_WINDOW;
    with_runtime(128, |runtime, directory| {
        let (source, mut publisher) = connected_version(runtime, b"retained-source", version);
        let topics = b'a'..(b'a' + QOS0_CONSUMED_WINDOW as u8 + 2);
        for (index, topic) in topics.clone().enumerate() {
            let id = u16::try_from(index + 1).unwrap();
            let [high, low] = id.to_be_bytes();
            let mut body = vec![0, 1, topic, high, low];
            let mut puback = vec![high, low];
            if version == codec::Version::V5 {
                body.push(0); // No PUBLISH properties.
                puback.push(0x10); // No matching subscribers yet.
            }
            body.push(b'v');
            runtime.packet(source, 0x33, body).unwrap();
            assert_eq!(served_frame(runtime, &mut publisher), (0x40, puback));
        }
        let (slow, mut slow_socket) = connected_version(runtime, b"retained-held", version);
        let (fast, mut fast_socket) = connected_version(runtime, b"retained-reader", version);
        let (sender, held) = std::sync::mpsc::sync_channel(net::OUTPUT_SLOTS);
        for _ in 1..net::OUTPUT_SLOTS {
            sender
                .try_send(net::Write {
                    expiry: None,
                    correlation: None,
                    bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
                    payload: None,
                    report: net::WriteReport::None,
                    live: None,
                })
                .unwrap();
        }
        let original = std::mem::replace(
            &mut runtime.peers.get_mut(&slow).unwrap().io.outgoing,
            sender.into(),
        );
        let (subscribe, suback) = match version {
            codec::Version::V311 => (vec![0, 1, 0, 1, b'+', 0], (0x90, vec![0, 1, 0])),
            codec::Version::V5 => (vec![0, 1, 0, 0, 1, b'+', 0], (0x90, vec![0, 1, 0, 0])),
        };
        let replay = |topic| match version {
            codec::Version::V311 => (0x31, vec![0, 1, topic, b'v']),
            codec::Version::V5 => (0x31, vec![0, 1, topic, 0, b'v']),
        };
        runtime.packet(slow, 0x82, subscribe.clone()).unwrap();
        // Retained QoS 0 consumes pipeline within QOS0_CONSUMED_WINDOW so the
        // writer batches them into a handful of group commits instead of one
        // serial fsync per retained message.
        until_within(runtime, PATIENCE, |r| {
            r.retained_output.pending(slow) == QOS0_CONSUMED_WINDOW && r.owner.outbox_is_empty()
        });
        runtime.packet(fast, 0x82, subscribe).unwrap();
        assert_eq!(served_frame(runtime, &mut fast_socket), suback);
        for topic in topics.clone() {
            assert_eq!(served_frame(runtime, &mut fast_socket), replay(topic));
        }
        assert!(runtime.peers[&slow].closing().is_none());

        // Move the actual accepted SUBACK to the real socket before making the
        // outlet available again. Its receipt follows the usual writer path.
        for _ in 1..net::OUTPUT_SLOTS {
            assert_eq!(held.try_recv().unwrap().bytes.as_slice(), &[0xd0, 0]);
        }
        let ack = held.try_recv().expect("SUBACK behind the padding");
        assert_eq!(ack.bytes[0], suback.0);
        assert_eq!(ack.bytes[2..], suback.1);
        let peer = runtime.peers.get_mut(&slow).unwrap();
        peer.io.outgoing = original;
        peer.io.try_send_outgoing(ack).unwrap();
        assert_eq!(served_frame(runtime, &mut slow_socket), suback);
        assert_eq!(qos0_drops(directory), 0);
        for topic in topics.clone() {
            assert_eq!(served_frame(runtime, &mut slow_socket), replay(topic));
        }
        runtime.packet(slow, 0xc0, vec![]).unwrap();
        assert_eq!(served_frame(runtime, &mut slow_socket), (0xd0, vec![]));
        until(runtime, |r| {
            r.frames.is_empty() && r.owner.outbox_is_empty() && r.retained_output.is_empty()
        });
    });
}

#[test]
fn retained_qos0_replay_batches_consume_commits_in_log_mode() {
    use mqttiumd_contract::pubsub::WORK_PAGE_LIMIT;
    use mqttiumd_core::owner::QOS0_CONSUMED_WINDOW;
    fn count_mlog_frames(path: &Path) -> usize {
        let bytes = std::fs::read(path).expect("read .mlog");
        let mut pos = 44usize;
        let mut frames = 0usize;
        while pos + 4 <= bytes.len() {
            let body_len =
                u32::from_be_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
                    as usize;
            if body_len == 0 {
                break;
            }
            frames += 1;
            // v2 layout: 44-byte header; 4-byte body_len + body + 24-byte footer.
            pos += 4 + body_len + 24;
        }
        frames
    }
    // How many consume commands one commit takes depends on how many the
    // runtime submitted while the commit before was syncing. The writer
    // takes turns only when the test lets it (`TurnGate`), once everything
    // the runtime can submit before the writer's next answer is submitted:
    // the count no longer depends on how long a sync takes.
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::LogGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, directory| {
            let (source, mut publisher) =
                connected_version(runtime, b"retained-batch-src", codec::Version::V5);
            let topics = b'a'..(b'a' + QOS0_CONSUMED_WINDOW as u8);
            for (index, topic) in topics.clone().enumerate() {
                let id = u16::try_from(index + 1).unwrap();
                let [high, low] = id.to_be_bytes();
                let body = vec![0, 1, topic, high, low, 0, b'v'];
                runtime.packet(source, 0x33, body).unwrap();
                assert_eq!(
                    served_frame(runtime, &mut publisher),
                    (0x40, vec![high, low, 0x10])
                );
            }
            let (sub, mut sub_socket) =
                connected_version(runtime, b"retained-batch-sub", codec::Version::V5);
            let mlog = directory.join("store.sqlite.mlog");
            gate.close();
            let frames_before = count_mlog_frames(&mlog);
            runtime
                .packet(sub, 0x82, vec![0, 1, 0, 0, 1, b'+', 0])
                .unwrap();
            // The SUBSCRIBE first, then each page of retained replays: its
            // read, then its consumes, all submitted before the grant.
            let committed = || gate.consume_groups.lock().unwrap().iter().sum::<usize>();
            let mut grants = 0;
            while committed() < QOS0_CONSUMED_WINDOW {
                let page = (QOS0_CONSUMED_WINDOW - committed()).min(WORK_PAGE_LIMIT as usize);
                let first = grants == 0;
                until(runtime, |r| {
                    r.owner.outbox_is_empty()
                        && if first {
                            r.inflight.len() == 1
                        } else {
                            r.inflight.len() == page
                                || (r.inflight.is_empty() && !r.work_reads.is_empty())
                        }
                });
                gate.grant();
                grants += 1;
                // The writer is parked again: its answers wait in its lanes.
                pump(runtime);
                assert!(grants < 64, "the replays are consumed: {grants} grants");
            }
            gate.free();
            assert_eq!(
                served_frame(runtime, &mut sub_socket),
                (0x90, vec![0, 1, 0, 0])
            );
            for topic in topics.clone() {
                assert_eq!(
                    served_frame(runtime, &mut sub_socket),
                    (0x31, vec![0, 1, topic, 0, b'v'])
                );
            }
            until(runtime, |r| {
                r.frames.is_empty() && r.owner.outbox_is_empty() && r.retained_output.is_empty()
            });
            let frames_after = count_mlog_frames(&mlog);
            let added = frames_after - frames_before;
            // One frame for the SUBSCRIBE, then one per page of replays:
            // the core loads a session's work `WORK_PAGE_LIMIT` (8) rows at
            // a time, the consumes of a page are all in flight at once
            // (the window, `QOS0_CONSUMED_WINDOW`, is 16), and one group
            // takes them all (a log group takes up to `LOG_MAX_GROUP`).
            // Without the pipelining of ConsumeDelivery, 16 retained QoS 0
            // replays took 17 serial commits (1 SUBSCRIBE + 16 consumes).
            assert_eq!(
                *gate.consume_groups.lock().unwrap(),
                [WORK_PAGE_LIMIT as usize; 2],
                "the consumes of each page commit as one group"
            );
            assert_eq!(added, 3, "one frame for the SUBSCRIBE and one per page");
        },
    );
}

#[test]
fn burst_of_distinct_session_opens_batches_into_fewer_log_commits() {
    fn count_mlog_frames(path: &Path) -> usize {
        let bytes = std::fs::read(path).expect("read .mlog");
        let mut pos = 44usize;
        let mut frames = 0usize;
        while pos + 4 <= bytes.len() {
            let body_len =
                u32::from_be_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
                    as usize;
            if body_len == 0 {
                break;
            }
            frames += 1;
            // v2 layout: 44-byte header; 4-byte body_len + body + 24-byte footer.
            pos += 4 + body_len + 24;
        }
        frames
    }
    with_runtime_layout(
        128,
        TestWriter::Log,
        Hooks::default(),
        |runtime, directory| {
            let mlog = directory.join("store.sqlite.mlog");
            let frames_before = count_mlog_frames(&mlog);
            let mut clients = Vec::new();
            for index in 0..12usize {
                let (generation, socket) = peer(runtime);
                runtime
                    .connect(
                        generation,
                        connect_packet(format!("burst-open-{index}").as_bytes()),
                    )
                    .unwrap();
                clients.push((generation, socket));
            }
            // Collect all 12 WillBarrier replies so all 12 OpenSessionWillAt
            // inputs enter the core together and coalesce into Writer::apply_group.
            settings_applied(runtime);
            let barrier_deadline = Instant::now() + PATIENCE;
            while !runtime.will_connects.is_empty() && Instant::now() < barrier_deadline {
                runtime.writer_results().unwrap();
                thread::sleep(Duration::from_millis(1));
            }
            assert!(runtime.will_connects.is_empty());
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            until(runtime, |r| {
                r.session_requests.is_empty()
                    && r.lifecycle_inflight.is_empty()
                    && !r.owner.session_status().lifecycle_pending
                    && r.frames.is_empty()
                    && r.owner.outbox_is_empty()
            });
            for (generation, socket) in &mut clients {
                let (first, body) = served_frame(runtime, socket);
                assert_eq!((first, &body[..2]), (0x20, &[0, 0][..]));
                runtime.packet(*generation, 0xc0, vec![]).unwrap();
                assert_eq!(served_frame(runtime, socket), (0xd0, vec![]));
            }
            let frames_after = count_mlog_frames(&mlog);
            let added = frames_after - frames_before;
            // Before reserve R4 (MSessionOpenBatch), 12 distinct session opens
            // always required 12 serial commits because LIFECYCLE_IN_FLIGHT = 1.
            assert!(
                added < 10,
                "expected batched session-open commits (< 10 .mlog frames for 12 opens), observed {added}"
            );
            assert_eq!(runtime.sessions.len(), 12);
        },
    );
}

/// The session opens of a burst are committed as one group on the durable
/// store too, and the members after one that installs a Will are answered
/// like it: every connection gets its CONNACK. The SQLite store answered
/// `PendingOrUnknown` to every member after the first Will of a group, and
/// those opens stayed in flight; the burst above runs on the log store
/// and without Wills.
#[test]
fn a_burst_of_session_opens_with_wills_is_one_group_of_the_durable_store() {
    with_runtime(128, |runtime, directory| {
        let mut clients = Vec::new();
        for index in 0..12usize {
            let (generation, socket) = peer(runtime);
            runtime
                .connect(
                    generation,
                    will_connect(
                        format!("burst-will-{index}").as_bytes(),
                        SessionExpiry::OnDisconnect,
                    ),
                )
                .unwrap();
            clients.push(socket);
        }
        // Every answer of the Will barrier is collected first, so the opens
        // enter the core together and reach the writer one after the other.
        settings_applied(runtime);
        let barrier_deadline = Instant::now() + PATIENCE;
        while !runtime.will_connects.is_empty() && Instant::now() < barrier_deadline {
            runtime.writer_results().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.will_connects.is_empty());
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty()
                && r.lifecycle_inflight.is_empty()
                && !r.owner.session_status().lifecycle_pending
                && r.frames.is_empty()
                && r.owner.outbox_is_empty()
        });
        for socket in &mut clients {
            let (first, body) = served_frame(runtime, socket);
            assert_eq!((first, &body[..2]), (0x20, &[0, 0][..]));
        }
        assert_eq!(runtime.sessions.len(), 12);
        // The schedule the test is about did happen: at least one group of
        // several opens, with a Will installed by each of the twelve.
        let events = journal_file_text(directory.join("events.jsonl"));
        let count = |kind: &str| {
            events
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .filter(|event| event["kind"] == kind)
                .count()
        };
        assert!(count("store_group") >= 1, "no group was committed");
        assert_eq!(count("will_installed"), 12);
    });
}

/// Review R7 (audit A8 at the runtime): with the session table at capacity,
/// a fresh open admitted alone and the resume of a detached session that
/// may join it, in log mode. The fresh open is refused (0x97), the resume
/// commits with Session Present, and a reopen of the `.mlog` recovers
/// exactly that outcome. Whether the two are one group depends on the
/// writer taking both requests in one turn, which the product does not
/// promise: the replay
/// `a_fresh_open_at_capacity_and_a_detached_resume_are_one_log_group_of_two_records`
/// schedules that turn and asserts the one frame of two records.
#[test]
fn at_capacity_fresh_open_and_detached_resume_share_one_log_group() {
    fn settled(r: &Runtime<'_>) -> bool {
        r.session_requests.is_empty()
            && r.will_connects.is_empty()
            && r.lifecycle_inflight.is_empty()
            && !r.owner.session_status().lifecycle_pending
            && r.closing_facts() == 0
            && r.owner.outbox_is_empty()
    }
    let capacity = Capacities::DEFAULT.sessions();
    with_runtime_sessions(
        128,
        u32::try_from(capacity).unwrap(),
        TestWriter::Log,
        Hooks::default(),
        |runtime, directory| {
            // The session to resume: opened, then detached by a DISCONNECT.
            let (detaching, mut socket) = peer(runtime);
            runtime
                .connect(detaching, connect_packet(b"r7-resume"))
                .unwrap();
            until(runtime, settled);
            let (first, body) = served_frame(runtime, &mut socket);
            assert_eq!((first, &body[..2]), (0x20, &[0, 0][..]));
            runtime.packet(detaching, 0xe0, vec![]).unwrap();
            until(runtime, |r| settled(r) && !r.peers.contains_key(&detaching));
            drop(socket);

            // Fill the rest of the table with detached sessions, opened 16 at
            // a time: the owner's connection table holds as many connections
            // as sessions, so the filling ones must not stay connected.
            let mut filled = 1usize;
            while filled < capacity {
                let wave = (capacity - filled).min(16);
                let mut clients = Vec::with_capacity(wave);
                for _ in 0..wave {
                    let (generation, socket) = peer(runtime);
                    let client = format!("r7-fill-{filled}");
                    runtime
                        .connect(generation, connect_packet(client.as_bytes()))
                        .unwrap();
                    clients.push((generation, socket));
                    filled += 1;
                }
                until_within(runtime, PATIENCE, settled);
                for (generation, socket) in &mut clients {
                    let (first, body) = served_frame(runtime, socket);
                    assert_eq!((first, &body[..2]), (0x20, &[0, 0][..]));
                    runtime.packet(*generation, 0xe0, vec![]).unwrap();
                }
                until_within(runtime, PATIENCE, |r| {
                    settled(r) && clients.iter().all(|(g, _)| !r.peers.contains_key(g))
                });
            }
            assert_eq!(runtime.sessions.len(), capacity, "table not at capacity");

            // A fresh open, admitted alone at capacity, then the resume, which
            // may join its flight; both enter the core together.
            let (fresh, mut fresh_socket) = peer(runtime);
            runtime.connect(fresh, connect_packet(b"r7-fresh")).unwrap();
            let (resumed, mut resumed_socket) = peer(runtime);
            runtime
                .connect(resumed, connect_packet(b"r7-resume"))
                .unwrap();
            settings_applied(runtime);
            let barrier_deadline = Instant::now() + PATIENCE;
            while !runtime.will_connects.is_empty() && Instant::now() < barrier_deadline {
                runtime.writer_results().unwrap();
                thread::sleep(Duration::from_millis(1));
            }
            assert!(runtime.will_connects.is_empty());
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            until(runtime, settled);

            let (first, body) = served_frame(runtime, &mut fresh_socket);
            assert_eq!(
                (first, &body[..2]),
                (0x20, &[0, 0x97][..]),
                "the fresh open at capacity must be refused for quota"
            );
            let (first, body) = served_frame(runtime, &mut resumed_socket);
            assert_eq!(
                (first, &body[..2]),
                (0x20, &[1, 0][..]),
                "the resume must commit with Session Present"
            );
            // No assertion on the `.mlog` frames: the writer may take the
            // two requests in one turn or in two. The replay
            // `a_fresh_open_at_capacity_and_a_detached_resume_are_one_log_group_of_two_records`
            // carries the claim of one frame of two records.
            assert_eq!(runtime.sessions.len(), capacity);

            // A reopen of the files recovers the same outcome.
            let reopen = directory.join("reopen");
            std::fs::create_dir(&reopen).unwrap();
            for name in ["store.sqlite", "store.sqlite.mlog"] {
                std::fs::copy(directory.join(name), reopen.join(name)).unwrap();
            }
            let store = mqttiumd_store_volatile::LogStore::open_or_create(
                &reopen.join("store.sqlite"),
                mqttiumd_contract::ids::StoreIncarnation::new(1),
                crate::writer::limits(crate::writer::STORED_BYTES),
                None,
                true,
            )
            .unwrap();
            let state = mqttiumd_store_api::DurableStore::snapshot(store.store()).unwrap();
            assert_eq!(state.sessions.len(), capacity);
            assert!(
                !state
                    .sessions
                    .values()
                    .any(|s| s.client_id.as_slice() == b"r7-fresh"),
                "the refused fresh open created a session on reopen"
            );
            let resume = state
                .sessions
                .values()
                .find(|s| s.client_id.as_slice() == b"r7-resume")
                .expect("the resumed session is lost on reopen");
            assert!(
                resume.detached.is_none(),
                "the resume is not recovered: {resume:?}"
            );
            assert_eq!(
                state
                    .operations
                    .values()
                    .filter(|op| op.decision
                        == mqttiumd_store_api::Decision::Rejected(
                            mqttiumd_contract::outcome::RejectReason::SessionCapacityExceeded
                        ))
                    .count(),
                1,
                "the refusal of the fresh open is not recovered"
            );
        },
    );
}

fn event_turn_without_scan(runtime: &mut Runtime<'_>) {
    runtime.writer_results().unwrap();
    runtime.connections().unwrap();
    runtime.drain_inputs().unwrap();
    runtime.dispatch().unwrap();
}

fn until_without_scan(runtime: &mut Runtime<'_>, condition: impl Fn(&Runtime<'_>) -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !condition(runtime) && Instant::now() < deadline {
        event_turn_without_scan(runtime);
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        condition(runtime),
        "ready backlog made no autonomous progress with periodic discovery disabled"
    );
}

fn queued_publications(directory: &Path, generation: ConnectionGeneration) -> usize {
    // The file is read while the broker writes it: a last line without its
    // end is an event still being written, not an event.
    let events = journal_file_text(directory.join("events.jsonl"));
    let complete = events.rfind('\n').map_or("", |end| &events[..end]);
    complete
        .lines()
        .filter(|line| {
            let event: serde_json::Value = serde_json::from_str(line).unwrap();
            event["kind"] == "frame_queued"
                && event["connection"]
                    .as_str()
                    .and_then(|value| value.parse::<u64>().ok())
                    == Some(generation.get())
                && event["details"]["packet_kind"] == "PUBLISH"
        })
        .count()
}

#[test]
fn twelve_offline_deliveries_drain_without_a_discovery_tick_per_message_or_page() {
    with_runtime(128, |runtime, directory| {
        let (first, mut old) = peer(runtime);
        runtime
            .connect(first, connect_packet(b"ready-backlog"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut old).0, 0x20);
        runtime
            .packet(first, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut old).0, 0x90);
        runtime.close(first, "test_offline").unwrap();
        runtime.drain_inputs().unwrap();
        let (source, mut publisher) = peer(runtime);
        runtime
            .connect(source, connect_packet(b"ready-source"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut publisher).0, 0x20);
        for id in 1..=12 {
            runtime.packet(source, 0x32, publish_body(id)).unwrap();
            until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
            assert_eq!(read_frame(&mut publisher).0, 0x40);
        }
        let before =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(before.obligations.len(), 12);
        assert_eq!(before.outbound.len(), 0);
        let (target, mut subscriber) = peer(runtime);
        runtime
            .connect(target, connect_packet(b"ready-backlog"))
            .unwrap();
        // No discover_work or synthetic clock input below: only real store,
        // socket and bounded owner turns may rearm useful work.
        until_without_scan(runtime, |_| queued_publications(directory, target) == 8);
        assert_eq!(read_frame(&mut subscriber).0, 0x20);
        let mut acknowledged = Vec::new();
        for _ in 0..8 {
            let (first, body) = read_frame(&mut subscriber);
            assert_eq!(first, 0x32);
            acknowledged.extend_from_slice(&[0x40, 2, body[3], body[4]]);
        }
        until_without_scan(runtime, |r| {
            r.inputs.is_empty() && r.inflight.is_empty() && r.frames.is_empty()
        });
        let revision = runtime.owner.revision();
        for _ in 0..256 {
            event_turn_without_scan(runtime);
        }
        assert_eq!(
            runtime.owner.revision(),
            revision,
            "a full outgoing window must not rearm a busy loop"
        );
        let (other, mut independent) = peer(runtime);
        runtime
            .connect(other, connect_packet(b"ready-independent"))
            .unwrap();
        until_without_scan(runtime, |r| {
            r.session_requests.is_empty() && r.inputs.is_empty()
        });
        assert_eq!(read_frame(&mut independent).0, 0x20);
        runtime
            .packet(other, 0x82, vec![0, 1, 0, 0, 1, b'u', 1])
            .unwrap();
        until_without_scan(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut independent).0, 0x90);
        let mut separate = publish_body(13);
        separate[2] = b'u';
        runtime.packet(source, 0x32, separate).unwrap();
        until_without_scan(runtime, |_| queued_publications(directory, other) == 1);
        assert_eq!(read_frame(&mut publisher).0, 0x40);
        let (first, body) = read_frame(&mut independent);
        assert_eq!(first, 0x32);
        independent.write_all(&[0x40, 2, body[3], body[4]]).unwrap();
        until_without_scan(runtime, |r| {
            r.inflight.is_empty()
                && r.inputs.is_empty()
                && mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                    .unwrap()
                    .obligations
                    .len()
                    == 12
        });
        runtime.packet(source, 0xc0, vec![]).unwrap();
        event_turn_without_scan(runtime);
        assert_eq!(
            read_frame(&mut publisher).0,
            0xd0,
            "controls progress beside the full destination"
        );
        subscriber.write_all(&acknowledged).unwrap();
        until_without_scan(runtime, |_| queued_publications(directory, target) == 12);
        for _ in 0..4 {
            let (first, body) = read_frame(&mut subscriber);
            assert_eq!(first, 0x32);
            subscriber.write_all(&[0x40, 2, body[3], body[4]]).unwrap();
        }
        until_without_scan(runtime, |r| {
            r.inputs.is_empty()
                && r.inflight.is_empty()
                && r.work_reads.is_empty()
                && mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                    .unwrap()
                    .obligations
                    .is_empty()
        });
        let after =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(
            after
                .operations
                .values()
                .filter(|op| matches!(
                    op.decision,
                    mqttiumd_store_api::Decision::Committed(
                        CommitFacts::PublicationAdmitted { .. }
                    )
                ))
                .count(),
            13,
            "draining introduces no new admission beyond the independent publication"
        );
    });
}

#[test]
fn empty_ready_work_settles_and_wakes_are_deduplicated() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"empty-ready"))
            .unwrap();
        until_without_scan(runtime, |r| {
            r.session_requests.is_empty()
                && r.inputs.is_empty()
                && r.work_reads.is_empty()
                && r.frames.is_empty()
        });
        assert_eq!(read_frame(&mut client).0, 0x20);
        let session = runtime.sessions[b"empty-ready".as_slice()].id;
        for _ in 0..1024 {
            runtime.queue_work(session);
        }
        assert_eq!(
            runtime
                .inputs
                .iter()
                .filter(|i| matches!(i,Input::WorkAvailable{session:s} if *s==session))
                .count(),
            1
        );
        until_without_scan(runtime, |r| r.inputs.is_empty() && r.work_reads.is_empty());
        let revision = runtime.owner.revision();
        for _ in 0..256 {
            event_turn_without_scan(runtime);
        }
        assert_eq!(
            runtime.owner.revision(),
            revision,
            "an empty page must not rearm a busy loop"
        );
    });
}

#[test]
fn recipient_puback_preceding_disconnect_is_applied_before_generation_closes() {
    with_runtime(128, |runtime, directory| {
        let (subscriber, mut receiver) = peer(runtime);
        runtime
            .connect(subscriber, connect_packet(b"ordered-subscriber"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x20);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x90);
        let (publisher, mut sender) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"ordered-publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut sender).0, 0x20);
        runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
        until(runtime, |_| {
            journal_file_text(directory.join("events.jsonl"))
                .lines()
                .any(|line| line.contains("\"frame_queued\"") && line.contains("\"PUBLISH\""))
        });
        let (header, body) = read_frame(&mut receiver);
        assert_eq!(header, 0x32);
        let packet_id = [body[3], body[4]];
        // The actual reader can deliver both packets in one reactor turn.
        // Preserve their order even though close removes the live generation.
        runtime
            .packet(subscriber, 0x40, packet_id.to_vec())
            .unwrap();
        runtime.packet(subscriber, 0xe0, vec![]).unwrap();
        pump(runtime);
        let events = journal_file_text(directory.join("events.jsonl"));
        assert!(
            events
                .lines()
                .any(|line| line.contains("\"command_submitted\"") && line.contains("\"Finish\"")),
            "received PUBACK must submit its durable finish before the following DISCONNECT"
        );
    });
}

/// MQTT-4.3.2-3, MQTT-4.4.0-1: a PUBACK read before a DISCONNECT is
/// received even when the failed write of a later PUBLISH to the same
/// connection was collected before it is applied. The resumed session
/// receives the second message only.
#[test]
fn a_puback_read_before_a_disconnect_survives_a_failed_write_collected_first() {
    const CLIENT: &[u8] = b"failed-write-sub";
    with_runtime(128, |runtime, _| {
        let (subscriber, mut receiver) = connected(runtime, CLIENT);
        let (publisher, mut sender) = connected(runtime, b"failed-write-pub");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        assert_eq!(
            served_frame(runtime, &mut receiver),
            (0x90, vec![0, 1, 0, 1])
        );
        runtime
            .packet(publisher, 0x32, vec![0, 1, b't', 0, 1, 0, 7])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut sender), (0x40, vec![0, 1]));
        let (kind, body) = served_frame(runtime, &mut receiver);
        assert_eq!(kind & 0xf6, 0x32, "not a QoS 1 PUBLISH: {kind:#x}");
        assert_eq!(body[6..], [7]);
        let first_id = [body[3], body[4]];
        // The second PUBLISH stays in the transport's output.
        runtime.peers[&subscriber].io.hold_output(true);
        runtime
            .packet(publisher, 0x32, vec![0, 1, b't', 0, 2, 0, 8])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut sender), (0x40, vec![0, 2]));
        until(runtime, |r| {
            r.frames.iter().any(|(_, frame)| {
                frame.connection.generation == subscriber
                    && frame.kind == FrameKind::Publish
                    && frame
                        .packet_id
                        .is_some_and(|id| id != u16::from_be_bytes(first_id))
            })
        });
        let (effect, connection) = runtime
            .frames
            .iter()
            .find(|(_, frame)| {
                frame.connection.generation == subscriber && frame.kind == FrameKind::Publish
            })
            .map(|(effect, frame)| (effect, frame.connection))
            .unwrap();
        // The PUBACK is read, then the failure of the second write is
        // collected, then the DISCONNECT is read.
        runtime.packet(subscriber, 0x40, first_id.to_vec()).unwrap();
        assert!(
            runtime
                .ack_inputs
                .iter()
                .any(|input| matches!(input, Input::ObservedPuback { .. })),
            "the PUBACK was applied at once"
        );
        runtime.peers[&subscriber]
            .io
            .publish_written_for_test(net::Written::Failed {
                correlation: Some((effect, connection)),
                code: "write_io",
            });
        runtime.collect_written(subscriber).unwrap();
        assert!(!runtime.terminal_inputs.is_empty(), "no failure collected");
        runtime.packet(subscriber, 0xe0, vec![]).unwrap();
        until(runtime, |r| !r.peers.contains_key(&subscriber));
        drop(receiver);
        let (second, mut resumed) = peer(runtime);
        runtime.connect(second, connect_packet(CLIENT)).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        let (kind, body) = served_frame(runtime, &mut resumed);
        assert_eq!((kind, &body[..2]), (0x20, &[1, 0][..]), "not resumed");
        let (kind, body) = served_frame(runtime, &mut resumed);
        assert_eq!(kind & 0xf0, 0x30, "not a PUBLISH: {kind:#x}");
        assert_eq!(
            body[6..],
            [8],
            "the acknowledged first message was delivered again (dup: {})",
            kind & 0x08 != 0
        );
    });
}

/// MQTT-3.1.2-25 on the wire: a QoS 1 delivery larger than the subscriber's
/// Maximum Packet Size is discarded, and the persistent session keeps its
/// connection, receives what fits and resumes without the discarded message.
#[test]
fn a_delivery_over_the_subscribers_maximum_packet_size_is_discarded_and_the_session_stays_usable() {
    with_runtime(128, |runtime, directory| {
        let discards = |directory: &Path| -> Vec<serde_json::Value> {
            journal_records(directory)
                .into_iter()
                .filter(|event| event["kind"] == "delivery_discarded")
                .collect()
        };
        let obligations = |directory: &Path| {
            let state =
                mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                    .unwrap();
            (state.obligations.len(), state.outbound.len())
        };
        let subscriber_connect = |max_packet_size| {
            let mut connect = connect_packet(b"small-subscriber");
            connect.max_packet_size = max_packet_size;
            connect
        };
        let (subscriber, mut receiver) = peer(runtime);
        runtime.connect(subscriber, subscriber_connect(64)).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x20);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x90);
        let session = runtime.sessions[b"small-subscriber".as_slice()].id;
        let (publisher, mut sender) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"large-publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut sender).0, 0x20);

        // A PUBLISH of 108 bytes for a client that accepts 64.
        let mut large = publish_body(1);
        large.truncate(6);
        large.extend_from_slice(&[b'x'; 100]);
        runtime.packet(publisher, 0x32, large).unwrap();
        let (header, body) = served_frame(runtime, &mut sender);
        assert_eq!(header, 0x40);
        assert_eq!(&body[..2], &[0, 1]);
        assert_eq!(
            body.get(2).copied().unwrap_or(0),
            0,
            "the publisher's QoS 1 publication succeeds"
        );
        let open = |r: &Runtime<'_>| {
            r.peers
                .get(&subscriber)
                .is_some_and(|p| p.closing().is_none())
        };
        until(runtime, |r| !discards(directory).is_empty() || !open(r));
        assert!(
            open(runtime),
            "the connection of a persistent session was closed at a delivery it cannot accept"
        );
        let observed = discards(directory);
        assert_eq!(observed.len(), 1, "{observed:?}");
        assert_eq!(observed[0]["details"]["reason"], "packet_too_large");
        assert_eq!(observed[0]["details"]["target"], session.get().to_string());
        assert_eq!(observed[0]["command_kind"], "Finish");
        assert!(observed[0]["operation"].is_object());
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(
            obligations(directory),
            (0, 0),
            "the discarded delivery left no obligation and no claim"
        );
        runtime.packet(subscriber, 0xc0, vec![]).unwrap();
        assert_eq!(
            served_frame(runtime, &mut receiver).0,
            0xd0,
            "nothing was written to the subscriber for the discarded delivery"
        );

        // What fits is delivered and acknowledged on the same connection.
        runtime.packet(publisher, 0x32, publish_body(2)).unwrap();
        assert_eq!(served_frame(runtime, &mut sender).0, 0x40);
        let (header, body) = served_frame(runtime, &mut receiver);
        assert_eq!(header, 0x32);
        assert_eq!(body.last(), Some(&b'v'));
        receiver.write_all(&[0x40, 2, body[3], body[4]]).unwrap();
        until(runtime, |r| {
            r.inflight.is_empty() && r.inputs.is_empty() && obligations(directory) == (0, 0)
        });

        // The session resumes, under the same limit and under a larger one,
        // without the discarded message.
        let mut current = subscriber;
        for max_packet_size in [64, 1024] {
            runtime.close(current, "test_reconnect").unwrap();
            runtime.drain_inputs().unwrap();
            let (next, mut resumed) = peer(runtime);
            runtime
                .connect(next, subscriber_connect(max_packet_size))
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            let (header, body) = read_frame(&mut resumed);
            assert_eq!(header, 0x20);
            assert_eq!(body[0] & 1, 1, "Session Present");
            until(runtime, |r| {
                r.inflight.is_empty() && r.inputs.is_empty() && r.work_reads.is_empty()
            });
            runtime.packet(next, 0xc0, vec![]).unwrap();
            assert_eq!(
                served_frame(runtime, &mut resumed).0,
                0xd0,
                "no redelivery at Maximum Packet Size {max_packet_size}"
            );
            current = next;
            receiver = resumed;
        }
        let mut small = publish_body(3);
        *small.last_mut().unwrap() = b'w';
        runtime.packet(publisher, 0x32, small).unwrap();
        assert_eq!(served_frame(runtime, &mut sender).0, 0x40);
        let (header, body) = served_frame(runtime, &mut receiver);
        assert_eq!(
            header, 0x32,
            "the first PUBLISH read is new and not a duplicate"
        );
        assert_eq!(body.last(), Some(&b'w'));
        assert_eq!(discards(directory).len(), 1);
    });
}

#[test]
fn expiring_received_puback_disconnect_preserves_exact_durable_finish() {
    with_runtime(128, |runtime, path| {
        let (subscriber, mut receiver) = peer(runtime);
        runtime
            .connect(subscriber, connect_packet(b"started-subscriber"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x20);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x90);
        let session = runtime.sessions[b"started-subscriber".as_slice()].id;
        let connection = ConnectionKey {
            session,
            generation: subscriber,
        };
        let identifier = OutboundPacketId::new(1).unwrap();
        let (publisher, mut sender) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"started-publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut sender).0, 0x20);
        // Normal MQTT 5 Message Expiry Interval, long enough to stay fresh.
        runtime
            .packet(
                publisher,
                0x32,
                vec![0, 1, b't', 0, 1, 5, 2, 0, 0, 0, 60, b'v'],
            )
            .unwrap();
        until_without_socket_receipts(runtime, |r| r.ack_target(connection, identifier).is_some());
        let target = runtime.ack_target(connection, identifier).unwrap();
        let (header, body) = read_frame(&mut receiver);
        assert_eq!(header, 0x32);
        assert_eq!(&body[3..5], &[0, 1]);
        assert_eq!(body.last(), Some(&b'v'));
        // Observe authentic writer receipts only to establish the cut. Forward
        // those same values unchanged to the unread reactor lane: no invented
        // FrameResult or StoreReply.
        let (held_tx, held_rx) = std::sync::mpsc::sync_channel(net::WRITTEN_SLOTS);
        loop {
            let receipt = runtime.peers[&subscriber]
                .io
                .written
                .recv_timeout(PATIENCE)
                .unwrap();
            let complete = matches!(&receipt, net::Written::Complete { correlation: Some((effect, key)), .. } if *effect == target.frame && *key == connection);
            held_tx.send(receipt).unwrap();
            if complete {
                break;
            }
        }
        runtime.peers.get_mut(&subscriber).unwrap().io.written = held_rx.into();
        let before =
            mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite")).unwrap();
        assert_eq!(before.outbound[&target.delivery].claim, target.claim);
        // Valid PUBACK then ordinary MQTT DISCONNECT in stream order; the
        // runtime's decoder entry point freezes the exact registered target.
        runtime
            .packet(subscriber, 0x40, body[3..5].to_vec())
            .unwrap();
        runtime.packet(subscriber, 0xe0, vec![]).unwrap();
        until(runtime, |r| {
            r.inflight.is_empty()
                && r.inputs.is_empty()
                && r.session_requests.is_empty()
                && r.lifecycle_inflight.is_empty()
        });
        let (resumed, mut reconnected) = peer(runtime);
        runtime
            .connect(resumed, connect_packet(b"started-subscriber"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        let (header, connack) = read_frame(&mut reconnected);
        assert_eq!(header, 0x20);
        assert_eq!(connack[0] & 1, 1, "persistent session must actually resume");
        assert_eq!(
            runtime.sessions[b"started-subscriber".as_slice()].id,
            session
        );
        let after =
            mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite")).unwrap();
        assert!(
            after.sessions.contains_key(&session),
            "Finish must not be session deletion"
        );
        let events = journal_file_text(path.join("events.jsonl"));
        let generation_text = subscriber.get().to_string();
        assert!(
            events
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .any(|event| event["kind"] == "connection_closed"
                    && event["connection"].as_str() == Some(generation_text.as_str())
                    && event["details"]["code"] == "client_disconnect"),
            "original generation must close for its ordinary MQTT DISCONNECT"
        );
        let exact_finish = events
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .any(|event| {
                event["kind"] == "core_finish_observed"
                    && event["details"]["delivery"] == delivery_text(target.delivery)
            });
        assert!(
            exact_finish
                && !after.outbound.contains_key(&target.delivery)
                && !after.obligations.contains_key(&target.delivery),
            "received and PUBACKed delivery must have exact durable Finish after DISCONNECT and same-session resume: exact_finish={exact_finish}, remaining_claim={:?}, remaining_obligation={:?}",
            after.outbound.get(&target.delivery),
            after.obligations.get(&target.delivery)
        );
    });
}

/// The connection of a PUBLISH ends before the broker reads that it left:
/// the store keeps a claim that does not say it was sent. Once the lifetime
/// of its message has passed, it is sent again to the client that comes
/// back, with its identifier and an interval of 0, and its PUBACK ends it.
#[test]
fn a_publish_that_may_have_left_is_sent_again_after_its_lifetime() {
    with_runtime(128, |runtime, path| {
        let store = path.join("store.sqlite");
        let quiet = |r: &Runtime<'_>| {
            r.inflight.is_empty()
                && r.inputs.is_empty()
                && r.session_requests.is_empty()
                && r.lifecycle_inflight.is_empty()
        };
        let (subscriber, mut receiver) = peer(runtime);
        runtime
            .connect(subscriber, connect_packet(b"unmarked-subscriber"))
            .unwrap();
        until(runtime, quiet);
        assert_eq!(read_frame(&mut receiver).0, 0x20);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, quiet);
        assert_eq!(read_frame(&mut receiver).0, 0x90);
        let connection = ConnectionKey {
            session: runtime.sessions[b"unmarked-subscriber".as_slice()].id,
            generation: subscriber,
        };
        let (publisher, mut sender) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"unmarked-publisher"))
            .unwrap();
        until(runtime, quiet);
        assert_eq!(read_frame(&mut sender).0, 0x20);
        let published = Instant::now();
        runtime
            .packet(
                publisher,
                0x32,
                vec![0, 1, b't', 0, 1, 5, 2, 0, 0, 0, 1, b'v'],
            )
            .unwrap();
        let identifier = OutboundPacketId::new(1).unwrap();
        until_without_socket_receipts(runtime, |r| r.ack_target(connection, identifier).is_some());
        let target = runtime.ack_target(connection, identifier).unwrap();
        let (header, sent) = read_frame(&mut receiver);
        assert_eq!((header, sent.last()), (0x32, Some(&b'v')));

        // The end of the connection is read first, the receipts after it.
        let (late, receipts) = std::sync::mpsc::sync_channel(net::WRITTEN_SLOTS);
        let written = std::mem::replace(
            &mut runtime.peers.get_mut(&subscriber).unwrap().io.written,
            receipts.into(),
        );
        runtime.packet(subscriber, 0xe0, vec![]).unwrap();
        runtime.drain_inputs().unwrap();
        loop {
            let receipt = written.recv_timeout(PATIENCE).unwrap();
            let last = matches!(&receipt, net::Written::Complete { correlation: Some((effect, _)), .. } if *effect == target.frame);
            late.send(receipt).unwrap();
            if last {
                break;
            }
        }
        until(runtime, quiet);
        let state = mqttiumd_store_sqlite::SqliteStore::inspect(&store).unwrap();
        assert_eq!(state.outbound[&target.delivery].claim, target.claim);

        thread::sleep(Duration::from_millis(1_100).saturating_sub(published.elapsed()));
        let (resumed, mut receiver) = peer(runtime);
        runtime
            .connect(resumed, connect_packet(b"unmarked-subscriber"))
            .unwrap();
        let (header, connack) = served_frame(runtime, &mut receiver);
        assert_eq!((header, connack[0] & 1), (0x20, 1), "Session Present");
        let (header, again) = served_frame(runtime, &mut receiver);
        assert_eq!(header, 0x3a, "QoS 1, DUP");
        assert_eq!(again, [0, 1, b't', 0, 1, 5, 2, 0, 0, 0, 0, b'v']);
        runtime.packet(resumed, 0x40, vec![0, 1]).unwrap();
        until(runtime, |r| {
            quiet(r) && r.owner.session_status().outgoing == 0
        });
        let state = mqttiumd_store_sqlite::SqliteStore::inspect(&store).unwrap();
        assert!(state.outbound.is_empty() && state.obligations.is_empty());
    });
}

#[test]
fn a_deferred_subscription_cannot_be_overtaken_by_its_later_unsubscribe() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"ordered-controls"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        runtime
            .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.inflight.len(), 1);
        runtime
            .packet(generation, 0x82, vec![0, 2, 0, 0, 1, b'u', 1])
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !runtime
            .inputs
            .iter()
            .any(|i| matches!(i, Input::StoreResult { .. }))
            && Instant::now() < deadline
        {
            runtime.writer_results().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime
                .inputs
                .iter()
                .any(|i| matches!(i, Input::StoreResult { .. })),
            "the first mutation result is between the two later controls"
        );
        runtime
            .packet(generation, 0xa2, vec![0, 3, 0, 0, 1, b'u'])
            .unwrap();
        until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(state.routes.contains_key(b"t".as_slice()));
        assert!(
            !state.routes.contains_key(b"u".as_slice()),
            "SUBSCRIBE u preceding UNSUBSCRIBE u must leave no route, even across ResultSlots deferral"
        );
    });
}

enum LookaheadCase {
    PacketBound,
    ByteBound,
    ReleaseQueued,
}

/// Stage an already-read prefix at its exact budget without relying on
/// network timing or putting an oversized burst on the transport.
fn mqtt311_lookahead(case: LookaheadCase) {
    with_runtime(128, |runtime, directory| {
        let persistent = || codec::Connect {
            version: codec::Version::V311,
            keep_alive: 0,
            ..connect_packet(b"lookahead-source")
        };
        let (source, mut client) = peer(runtime);
        runtime.connect(source, persistent()).unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0x20, vec![0, 0]));
        let session = runtime.peers[&source].session.unwrap();
        let window = crate::settings::DEFAULT_INFLIGHT;
        let publish = |runtime: &mut Runtime<'_>, source, id: u16| {
            let [high, low] = id.to_be_bytes();
            runtime
                .packet(source, 0x34, vec![0, 1, b't', high, low, b'v'])
                .unwrap();
        };
        for id in 1..=window {
            publish(runtime, source, id);
        }
        for id in 1..=window {
            assert_eq!(
                served_frame(runtime, &mut client),
                (0x50, id.to_be_bytes().to_vec())
            );
        }
        let (other, mut independent) = peer(runtime);
        runtime
            .connect(other, connect_packet(b"independent"))
            .unwrap();
        assert_eq!(served_frame(runtime, &mut independent).0, 0x20);
        publish(runtime, source, window + 1);
        let waiting = runtime.peers.get_mut(&source).unwrap();
        assert!(waiting.deferred_publish().is_some());
        let observed = Ok(MessageTime { logical: 0 });
        if matches!(case, LookaheadCase::ByteBound) {
            // Two ordinary QoS 0 bodies, each within the supported payload bound.
            for size in [BEHIND_BYTES / 2, BEHIND_BYTES - BEHIND_BYTES / 2] {
                let mut body = vec![b'x'; size];
                body[..3].copy_from_slice(&[0, 1, b't']);
                waiting.keep_behind((0x30, body.into(), observed)).unwrap();
            }
        } else {
            for _ in 0..BEHIND_PACKETS {
                waiting
                    .keep_behind((0xc0, Vec::new().into(), observed))
                    .unwrap();
            }
        }
        waiting.cold_mut().held_packet = Some((0x30, vec![0, 1, b't'].into(), observed));
        if matches!(case, LookaheadCase::ReleaseQueued) {
            // The exact PUBREL has been decoded but its store release and
            // terminal write have yet to run. Pump the reader before either.
            runtime
                .packet(source, 0x62, 1u16.to_be_bytes().to_vec())
                .unwrap();
            runtime.connections().unwrap();
            assert!(runtime.peers[&source].deferred_publish().is_some());
            until(runtime, |r| {
                r.owner
                    .exchange(session, InboundPacketId::new(window + 1).unwrap())
                    .is_some_and(|(_, phase)| {
                        phase == mqttiumd_core::owner::ExchangePhase::AwaitPubrel
                    })
            });
            assert!(runtime.peers.contains_key(&source));
            return;
        }
        until(runtime, |r| !r.peers.contains_key(&source));
        let events = journal_file_text(directory.join("events.jsonl"));
        let source_text = source.get().to_string();
        assert!(
            events
                .lines()
                .filter_map(|s| serde_json::from_str::<serde_json::Value>(s).ok())
                .any(|e| e["kind"] == "connection_closed"
                    && e["connection"].as_str() == Some(source_text.as_str())
                    && e["details"]["code"] == "receive_lookahead_capacity")
        );

        independent.write_all(&[0xc0, 0]).unwrap();
        assert_eq!(served_frame(runtime, &mut independent), (0xd0, Vec::new()));
        let (resumed, mut client) = peer(runtime);
        runtime.connect(resumed, persistent()).unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0x20, vec![1, 0]));
        assert_eq!(runtime.peers[&resumed].session, Some(session));
        for id in 1..=window {
            assert!(
                runtime
                    .owner
                    .exchange(session, InboundPacketId::new(id).unwrap())
                    .is_some()
            );
            runtime
                .packet(resumed, 0x62, id.to_be_bytes().to_vec())
                .unwrap();
            assert_eq!(
                served_frame(runtime, &mut client),
                (0x70, id.to_be_bytes().to_vec())
            );
        }
        assert!(
            runtime
                .owner
                .exchange(session, InboundPacketId::new(window + 1).unwrap())
                .is_none()
        );
        publish(runtime, resumed, window + 1);
        assert_eq!(
            served_frame(runtime, &mut client),
            (0x50, (window + 1).to_be_bytes().to_vec())
        );
    });
}

#[test]
fn mqtt311_packet_lookahead_closes_only_the_blocked_peer() {
    mqtt311_lookahead(LookaheadCase::PacketBound);
}

#[test]
fn mqtt311_byte_lookahead_closes_only_the_blocked_peer() {
    mqtt311_lookahead(LookaheadCase::ByteBound);
}

#[test]
fn mqtt311_saturated_lookahead_waits_for_an_already_observed_release() {
    mqtt311_lookahead(LookaheadCase::ReleaseQueued);
}

/// MQTT 3.1.1 has no Receive Maximum: a client cannot know the broker's
/// window, so a burst beyond it is pressure. The publications wait for the
/// acknowledgements that free the window; every one is acknowledged and
/// the connection stays open.
#[test]
fn a_3_1_1_burst_beyond_the_receive_window_is_acknowledged_not_refused() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(
                generation,
                codec::Connect {
                    version: codec::Version::V311,
                    ..connect_packet(b"legacy-burst")
                },
            )
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        const BURST: u16 = 20;
        for id in 1..=BURST {
            let [high, low] = id.to_be_bytes();
            // The transport hands packets over one at a time; a waiting
            // publication keeps the later ones in their lane.
            let deadline = Instant::now() + PATIENCE;
            while runtime.peers[&generation].deferred_publish().is_some() {
                assert!(
                    runtime.peers[&generation].closing().is_none(),
                    "closed: {:?}",
                    runtime.peers[&generation].closing()
                );
                assert!(Instant::now() < deadline, "publication {id} never admitted");
                pump(runtime);
                thread::sleep(Duration::from_millis(1));
            }
            runtime
                .packet(generation, 0x32, vec![0, 1, b't', high, low, b'v'])
                .unwrap();
            assert!(
                runtime
                    .peers
                    .get(&generation)
                    .is_some_and(|peer| peer.closing().is_none()),
                "publication {id} closed the connection: {:?}",
                runtime
                    .peers
                    .get(&generation)
                    .and_then(|peer| peer.closing())
            );
        }
        client
            .set_read_timeout(Some(Duration::from_millis(5)))
            .unwrap();
        let mut acknowledged = Vec::new();
        let deadline = Instant::now() + PATIENCE;
        let mut first = [0u8; 1];
        while acknowledged.len() < usize::from(BURST) {
            assert!(
                Instant::now() < deadline,
                "only {acknowledged:?} were acknowledged"
            );
            pump(runtime);
            if client.peek(&mut first).is_ok() {
                client.set_read_timeout(Some(PATIENCE)).unwrap();
                let (kind, body) = read_frame(&mut client);
                assert_eq!(kind, 0x40, "PUBACK expected");
                acknowledged.push(u16::from_be_bytes([body[0], body[1]]));
                client
                    .set_read_timeout(Some(Duration::from_millis(5)))
                    .unwrap();
            }
        }
        assert_eq!(acknowledged, (1..=BURST).collect::<Vec<_>>());
    });
}

/// A connected MQTT 5 peer.
fn connected(runtime: &mut Runtime<'_>, client_id: &[u8]) -> (ConnectionGeneration, TcpStream) {
    connected_version(runtime, client_id, codec::Version::V5)
}

fn connected_version(
    runtime: &mut Runtime<'_>,
    client_id: &[u8],
    version: codec::Version,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    runtime
        .connect(
            generation,
            codec::Connect {
                version,
                ..connect_packet(client_id)
            },
        )
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    (generation, client)
}

/// The business packets of a connection that wait in a lane of the core.
fn business_packets(lane: &VecDeque<Input>, generation: ConnectionGeneration) -> usize {
    lane.iter()
        .filter(|input| business_connection(input) == Some(generation))
        .count()
}

/// Reads the transports until `condition` holds, without giving the core
/// any input: what the reading itself decides stays visible.
fn read_until(runtime: &mut Runtime<'_>, condition: impl Fn(&Runtime<'_>) -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !condition(runtime) {
        assert!(
            Instant::now() < deadline,
            "inputs={:?} deferred={:?}",
            runtime.inputs,
            runtime.deferred_inputs
        );
        runtime.connections().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
}

/// The last places of the ordinary lane are kept for the packets that
/// release capacity (acknowledgements, PINGREQ, DISCONNECT): a publication
/// that arrives when only they are left waits with its transport, and a
/// control packet of another connection still reaches the core (record
/// 0046). When room returns the publication follows.
#[test]
fn the_last_places_of_the_lane_are_kept_for_packets_that_release_capacity() {
    with_runtime(128, |runtime, _| {
        let (publisher, mut publishing) = connected(runtime, b"reserve-publisher");
        let (other, mut controlling) = connected(runtime, b"reserve-other");
        until(runtime, |r| {
            r.inputs.is_empty() && r.deferred_inputs.is_empty()
        });
        // Three places are left: more than the two a CONNECT needs, fewer
        // than the lane keeps for control.
        let mut filler = 0;
        while runtime.ordinary_room() > 3 {
            runtime.inputs.push_back(Input::DiscoverWills);
            filler += 1;
        }
        publishing
            .write_all(&[0x30, 4, 0, 1, b't', 0, 0xc0, 0])
            .unwrap();
        controlling.write_all(&[0xc0, 0]).unwrap();
        let pings = |r: &Runtime<'_>, generation| {
            r.inputs
                .iter()
                .filter(|input| {
                    matches!(input, Input::Packet { connection, packet: InboundPacket::Pingreq, .. }
                        if *connection == generation)
                })
                .count()
        };
        read_until(runtime, |r| pings(r, other) == 1);
        // The publisher's lane was read too: several passes went by.
        for _ in 0..20 {
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            business_packets(&runtime.inputs, publisher),
            0,
            "a publication took a place kept for control: {:?}",
            runtime.inputs
        );
        assert_eq!(
            pings(runtime, publisher),
            0,
            "a packet overtook the publication of its own connection"
        );
        assert!(runtime.peers[&publisher].closing().is_none());

        // Room returns: the publication is taken, then what followed it.
        for _ in 0..filler {
            assert_eq!(runtime.inputs.pop_front(), Some(Input::DiscoverWills));
        }
        read_until(runtime, |r| pings(r, publisher) == 1);
        assert_eq!(business_packets(&runtime.inputs, publisher), 1);
        let order: Vec<bool> = runtime
            .inputs
            .iter()
            .filter(|input| matches!(input, Input::Packet { connection, .. } if *connection == publisher))
            .map(|input| business_connection(input).is_some())
            .collect();
        assert_eq!(order, [true, false], "the order of the connection");
    });
}

/// A connection has at most its announced window of business packets
/// waiting for capacity in the core: the next one waits with its
/// transport, so one connection cannot fill the lane with its backlog.
/// Within the window nothing is held: a client that respects Receive
/// Maximum has all its publications taken, and the control packet it sends
/// after them (the PUBREL that returns a credit) is read. Another
/// connection is still read.
#[test]
fn a_connection_keeps_at_most_its_window_of_business_packets_waiting() {
    const WINDOW: usize = crate::settings::DEFAULT_INFLIGHT as usize;
    with_runtime(128, |runtime, _| {
        let (waiting, mut first) = connected(runtime, b"deferred-waiting");
        let (other, mut second) = connected(runtime, b"deferred-other");
        until(runtime, |r| {
            r.inputs.is_empty() && r.deferred_inputs.is_empty()
        });
        let pings = |r: &Runtime<'_>, generation| {
            r.inputs
                .iter()
                .filter(|input| {
                    matches!(input, Input::Packet { connection, packet: InboundPacket::Pingreq, .. }
                        if *connection == generation)
                })
                .count()
        };
        // One publication short of the window waits for capacity.
        for _ in 1..WINDOW {
            first.write_all(&[0x30, 4, 0, 1, b't', 0]).unwrap();
        }
        read_until(runtime, |r| {
            business_packets(&r.inputs, waiting) == WINDOW - 1
        });
        while let Some(deferred) = runtime.inputs.pop_front() {
            runtime.push_deferred_back(deferred);
        }
        // The last publication of the window and the control packet behind
        // it are both taken.
        first.write_all(&[0x30, 4, 0, 1, b'u', 0, 0xc0, 0]).unwrap();
        read_until(runtime, |r| pings(r, waiting) == 1);
        assert_eq!(business_packets(&runtime.inputs, waiting), 1);
        // The window waits now: one more publication stays with its
        // transport, and so does what follows it.
        let last = runtime
            .inputs
            .iter()
            .position(|input| business_connection(input) == Some(waiting))
            .unwrap();
        let deferred = runtime.inputs.remove(last).unwrap();
        runtime.push_deferred_back(deferred);
        first.write_all(&[0x30, 4, 0, 1, b'w', 0, 0xc0, 0]).unwrap();
        second.write_all(&[0x30, 4, 0, 1, b'v', 0]).unwrap();
        read_until(runtime, |r| business_packets(&r.inputs, other) == 1);
        for _ in 0..20 {
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            business_packets(&runtime.inputs, waiting),
            0,
            "a publication beyond the window joined the backlog of its connection"
        );
        assert_eq!(
            pings(runtime, waiting),
            1,
            "a packet overtook a held publication"
        );
        assert!(runtime.peers[&waiting].closing().is_none());

        // One waiting publication is taken up again: the held one follows.
        let resumed = runtime.pop_deferred_front().unwrap();
        runtime.inputs.push_front(resumed);
        read_until(runtime, |r| pings(r, waiting) == 2);
        assert_eq!(business_packets(&runtime.inputs, waiting), 2);
    });
}

/// The order a subscriber reads is the order the broker received the
/// publications in, whenever the answers of the store reach the core
/// (MQTT-4.6.0-5 in MQTT 5, MQTT-4.6.0-6 in 3.1.1). The test barrier keeps
/// the committed result of the first admission unknown to the core while a
/// second publication of the same client is admitted and answered. The
/// subscriber still reads the first, then the second.
///
/// The acknowledgements keep that order too (record 0050; MQTT-4.6.0-2
/// and -3 of MQTT 3.1.1): the second publication is not acknowledged while
/// the result of the first is unknown, and once the real store resolves it
/// the publisher reads the acknowledgement of the first, then that of the
/// second. Before record 0050 the second was acknowledged at once.
#[cfg(feature = "test-hooks")]
#[test]
fn deliveries_keep_the_order_of_reception_when_an_earlier_store_result_is_late() {
    use codec::Version::{V5, V311};
    // Each case waits for a resolution, which takes seconds: the four run
    // side by side, each with a runtime and a store of its own.
    std::thread::scope(|cases| {
        for (version, qos) in [(V5, 1u8), (V5, 2), (V311, 1), (V311, 2)] {
            cases.spawn(move || late_first_result(version, qos));
        }
    });
}

#[cfg(feature = "test-hooks")]
fn late_first_result(version: codec::Version, qos: u8) {
    use codec::Version::V5;
    {
        let controls = Directory::new();
        let hold = controls.0.join("hold-admission-result");
        with_runtime_clock_hooks(
            128,
            Arc::new(crate::session_time::SystemClock::new().unwrap()),
            Hooks {
                directory: Some(controls.0.clone()),
                pause: vec![],
            },
            |runtime, _| {
                let case = format!("{version:?} QoS {qos}");
                let properties: &[u8] = if version == V5 { &[0] } else { &[] };
                let open = |runtime: &mut Runtime<'_>, client_id: &[u8]| {
                    let (generation, mut client) = peer(runtime);
                    let connect = codec::Connect {
                        version,
                        ..connect_packet(client_id)
                    };
                    runtime.connect(generation, connect).unwrap();
                    until(runtime, |r| r.session_requests.is_empty());
                    assert_eq!(read_frame(&mut client).0, 0x20, "{case}");
                    (generation, client)
                };
                let (subscriber, mut subscribed) = open(runtime, b"order-subscriber");
                let (publisher, mut publishing) = open(runtime, b"order-publisher");
                let subscribe = [&[0, 1][..], properties, &[0, 1, b't', qos]].concat();
                runtime.packet(subscriber, 0x82, subscribe).unwrap();
                assert_eq!(served_frame(runtime, &mut subscribed).0, 0x90, "{case}");

                let publication = |id: u8, payload: u8| {
                    [&[0, 1, b't', 0, id][..], properties, &[payload]].concat()
                };
                let (header, acknowledgement) =
                    (0x30 | (qos << 1), if qos == 1 { 0x40 } else { 0x50 });
                std::fs::write(&hold, []).unwrap();
                runtime
                    .packet(publisher, header, publication(7, b'A'))
                    .unwrap();
                runtime
                    .packet(publisher, header, publication(8, b'B'))
                    .unwrap();

                let mut read = Vec::new();
                for _ in 0..2 {
                    let (kind, body) = served_frame(runtime, &mut subscribed);
                    assert_eq!(kind & 0xf0, 0x30, "{case}: PUBLISH expected, got {kind:#x}");
                    read.push(*body.last().unwrap());
                }
                assert_eq!(read, b"AB", "{case}: the order of reception");

                // Both publications are delivered, so the second admission
                // is committed and its result applied. Its acknowledgement
                // waits for that of the first.
                let settled = Instant::now() + Duration::from_millis(400);
                let mut first = [0u8; 1];
                publishing
                    .set_read_timeout(Some(Duration::from_millis(2)))
                    .unwrap();
                while Instant::now() < settled {
                    pump(runtime);
                    assert!(
                        publishing.peek(&mut first).is_err(),
                        "{case}: an acknowledgement left while that of an earlier publication was unknown"
                    );
                }

                // The core resolves an unknown result on a deadline of
                // seconds, with whole turns and not only the passes of
                // `pump`.
                std::fs::remove_file(&hold).unwrap();
                let deadline = Instant::now() + PATIENCE;
                let mut acknowledged = Vec::new();
                while acknowledged.len() < 2 {
                    while publishing.peek(&mut first).is_err() {
                        assert!(
                            Instant::now() < deadline,
                            "{case}: the held result never resolved"
                        );
                        runtime.turn_at(Instant::now()).unwrap();
                    }
                    publishing.set_read_timeout(Some(PATIENCE)).unwrap();
                    let (kind, body) = read_frame(&mut publishing);
                    assert_eq!(kind, acknowledgement, "{case}");
                    acknowledged.push(body[1]);
                    publishing
                        .set_read_timeout(Some(Duration::from_millis(2)))
                        .unwrap();
                }
                assert_eq!(
                    acknowledged,
                    [7, 8],
                    "{case}: the acknowledgements in the order of reception"
                );
                assert!(runtime.peers[&publisher].closing().is_none(), "{case}");
            },
        );
    }
}

/// The PUBRELs of a subscriber leave in the order of the PUBRECs it sent,
/// whenever the answers of the store reach the core (MQTT-4.6.0-6 in
/// 3.1.1; the same order is kept in MQTT 5). This is the order of the
/// PUBRELs, a rule apart from the order of the PUBLISH packets that the
/// test above states. The test barrier keeps the committed result of the
/// first preparation unknown to the core while the second PUBREC is
/// prepared and answered; the real store then resolves the first. No
/// PUBREL leaves while the earlier one is unknown, and the two leave in
/// the order of the PUBRECs. Before the core kept that order the second
/// PUBREL left first.
#[cfg(feature = "test-hooks")]
#[test]
fn pubrels_keep_the_order_of_the_pubrecs_when_an_earlier_store_result_is_late() {
    use codec::Version::{V5, V311};
    for version in [V311, V5] {
        let controls = Directory::new();
        let hold = controls.0.join("hold-pubrel-ready-result");
        with_runtime_clock_hooks(
            128,
            Arc::new(crate::session_time::SystemClock::new().unwrap()),
            Hooks {
                directory: Some(controls.0.clone()),
                pause: vec![],
            },
            |runtime, _| {
                let case = format!("{version:?}");
                let properties: &[u8] = if version == V5 { &[0] } else { &[] };
                let open = |runtime: &mut Runtime<'_>, client_id: &[u8]| {
                    let (generation, mut client) = peer(runtime);
                    let connect = codec::Connect {
                        version,
                        ..connect_packet(client_id)
                    };
                    runtime.connect(generation, connect).unwrap();
                    until(runtime, |r| r.session_requests.is_empty());
                    assert_eq!(read_frame(&mut client).0, 0x20, "{case}");
                    (generation, client)
                };
                let (subscriber, mut subscribed) = open(runtime, b"release-subscriber");
                let (publisher, mut publishing) = open(runtime, b"release-publisher");
                let subscribe = [&[0, 1][..], properties, &[0, 1, b't', 2]].concat();
                runtime.packet(subscriber, 0x82, subscribe).unwrap();
                assert_eq!(served_frame(runtime, &mut subscribed).0, 0x90, "{case}");

                let mut delivered = Vec::new();
                for (id, payload) in [(7u8, b'A'), (8, b'B')] {
                    let body = [&[0, 1, b't', 0, id][..], properties, &[payload]].concat();
                    runtime.packet(publisher, 0x34, body).unwrap();
                    assert_eq!(served_frame(runtime, &mut publishing).0, 0x50, "{case}");
                    runtime.packet(publisher, 0x62, vec![0, id]).unwrap();
                    assert_eq!(served_frame(runtime, &mut publishing).0, 0x70, "{case}");
                    let (kind, body) = served_frame(runtime, &mut subscribed);
                    assert_eq!(kind & 0xf6, 0x34, "{case}: a QoS 2 PUBLISH");
                    assert_eq!(*body.last().unwrap(), payload, "{case}");
                    delivered.push(vec![body[3], body[4]]);
                }

                std::fs::write(&hold, []).unwrap();
                for id in &delivered {
                    runtime.packet(subscriber, 0x50, id.clone()).unwrap();
                }
                // Long enough for the second preparation to be committed
                // and answered behind the held one.
                let settled = Instant::now() + Duration::from_millis(400);
                subscribed
                    .set_read_timeout(Some(Duration::from_millis(2)))
                    .unwrap();
                let mut first = [0u8; 1];
                while Instant::now() < settled {
                    pump(runtime);
                    assert!(
                        subscribed.peek(&mut first).is_err(),
                        "{case}: a PUBREL left while that of an earlier PUBREC was unknown"
                    );
                }

                // The core resolves an unknown result on a deadline of
                // seconds, with whole turns and not only the passes of
                // `pump`.
                std::fs::remove_file(&hold).unwrap();
                let deadline = Instant::now() + PATIENCE;
                let mut released = Vec::new();
                while released.len() < delivered.len() {
                    while subscribed.peek(&mut first).is_err() {
                        assert!(
                            Instant::now() < deadline,
                            "{case}: the held result never resolved"
                        );
                        runtime.turn_at(Instant::now()).unwrap();
                    }
                    subscribed.set_read_timeout(Some(PATIENCE)).unwrap();
                    let (kind, body) = read_frame(&mut subscribed);
                    assert_eq!(kind, 0x62, "{case}: PUBREL expected");
                    released.push(body[..2].to_vec());
                    runtime
                        .packet(subscriber, 0x70, body[..2].to_vec())
                        .unwrap();
                    subscribed
                        .set_read_timeout(Some(Duration::from_millis(2)))
                        .unwrap();
                }
                assert_eq!(released, delivered, "{case}: the order of the PUBRECs");
            },
        );
    }
}

/// Record 0049: the PUBACK of a publication the broker accepts and gives to
/// no subscriber says "No matching subscribers" (0x10) in MQTT 5, retained
/// or not. MQTT 3.1.1 has no reason code, and a PUBREC stays the plain one
/// in both versions, as the reference broker's does. Once a subscription
/// matches, the PUBACK is the plain success. The QoS 2 exchange goes on to
/// its PUBCOMP either way.
#[test]
fn a_publication_without_a_subscriber_is_acknowledged_as_matching_no_subscription() {
    use codec::Version::{V5, V311};
    for (version, qos) in [(V5, 1u8), (V5, 2), (V311, 1), (V311, 2)] {
        with_runtime(128, |runtime, _| {
            let case = format!("{version:?} QoS {qos}");
            let properties: &[u8] = if version == V5 { &[0] } else { &[] };
            let open = |runtime: &mut Runtime<'_>, client_id: &[u8]| {
                let (generation, mut client) = peer(runtime);
                let connect = codec::Connect {
                    version,
                    ..connect_packet(client_id)
                };
                runtime.connect(generation, connect).unwrap();
                until(runtime, |r| r.session_requests.is_empty());
                assert_eq!(read_frame(&mut client).0, 0x20, "{case}");
                (generation, client)
            };
            let (publisher, mut publishing) = open(runtime, b"unmatched-publisher");
            let acknowledgement = if qos == 1 { 0x40 } else { 0x50 };
            let mut publish = |runtime: &mut Runtime<'_>, id: u8, retain: u8, expected: &[u8]| {
                let body = [&[0, 1, b'n', 0, id][..], properties, b"v"].concat();
                runtime
                    .packet(publisher, 0x30 | (qos << 1) | retain, body)
                    .unwrap();
                assert_eq!(
                    served_frame(runtime, &mut publishing),
                    (acknowledgement, expected.to_vec()),
                    "{case}: publication {id}"
                );
                if qos == 2 {
                    runtime.packet(publisher, 0x62, vec![0, id]).unwrap();
                    assert_eq!(
                        served_frame(runtime, &mut publishing),
                        (0x70, vec![0, id]),
                        "{case}: the exchange of publication {id} completes"
                    );
                }
            };
            if version == V5 && qos == 1 {
                publish(runtime, 1, 0, &[0, 1, 0x10]);
                publish(runtime, 2, 1, &[0, 2, 0x10]);
            } else {
                publish(runtime, 1, 0, &[0, 1]);
                publish(runtime, 2, 1, &[0, 2]);
            }

            let (subscriber, mut subscribed) = open(runtime, b"unmatched-subscriber");
            let subscribe = [&[0, 1][..], properties, &[0, 1, b'n', qos]].concat();
            runtime.packet(subscriber, 0x82, subscribe).unwrap();
            assert_eq!(served_frame(runtime, &mut subscribed).0, 0x90, "{case}");
            // The retained message of publication 2 reaches the new
            // subscription: it was stored although nobody matched.
            assert_eq!(
                served_frame(runtime, &mut subscribed).0 & 0xf0,
                0x30,
                "{case}"
            );
            publish(runtime, 3, 0, &[0, 3]);
            assert!(runtime.peers[&publisher].closing().is_none(), "{case}");
        });
    }
}

/// A publication that finds every exchange credit lent to admissions in
/// flight waits for one of them: the results of the store return the
/// credits. It is pressure, not a fault of the client, and its connection
/// stays open (record 0046). Here one credit serves three publications
/// that arrive together; each is acknowledged, in order.
#[test]
fn a_publication_waits_for_the_exchange_credit_of_an_admission_in_flight() {
    with_runtime(1, |runtime, _| {
        let (generation, mut client) = connected(runtime, b"credit-waits");
        for id in 1..=3u8 {
            runtime
                .packet(generation, 0x32, vec![0, 1, b't', 0, id, 0, b'v'])
                .unwrap();
        }
        for id in 1..=3u8 {
            let (kind, body) = served_frame(runtime, &mut client);
            assert_eq!(
                (kind, &body[..2]),
                (0x40, &[0, id][..]),
                "closing: {:?}",
                runtime
                    .peers
                    .get(&generation)
                    .and_then(|peer| peer.closing())
            );
        }
        assert!(runtime.peers[&generation].closing().is_none());
    });
}

/// The same wait when the write confirmation is the last fact: at QoS 1 the
/// core returns the credit of an admission when its PUBACK is written, not
/// when the store answers. The test holds the write receipts of the
/// transport, lets the store answer everything it was asked and fall
/// silent, and only then hands the receipt over: the deferred publication
/// must be taken up by that receipt alone, with no later answer of the
/// store to wake it. Three publications share one credit; the connection
/// then serves a PINGREQ and a fourth publication.
#[test]
fn a_write_confirmation_alone_takes_up_a_publication_that_waits_for_a_credit() {
    with_runtime(1, |runtime, _| {
        let (generation, mut client) = connected(runtime, b"credit-by-receipt");
        // The receipts of the transport reach the runtime only when the
        // test forwards them.
        let (held, lane) = std::sync::mpsc::sync_channel(net::WRITTEN_SLOTS);
        let real = std::mem::replace(
            &mut runtime.peers.get_mut(&generation).unwrap().io.written,
            lane.into(),
        );
        let forward = |held: &std::sync::mpsc::SyncSender<net::Written>| {
            let mut forwarded = 0;
            while let Ok(receipt) = real.try_recv() {
                held.send(receipt).unwrap();
                forwarded += 1;
            }
            forwarded
        };
        let waiting = |runtime: &Runtime<'_>| {
            business_packets(&runtime.deferred_inputs, generation)
                + business_packets(&runtime.inputs, generation)
        };
        let quiet = |runtime: &mut Runtime<'_>| {
            // Every answer of the store is applied and it is asked nothing.
            for _ in 0..200 {
                pump(runtime);
                thread::sleep(Duration::from_millis(1));
            }
            assert!(
                runtime.inflight.is_empty(),
                "the store is still asked something"
            );
        };
        for id in 1..=3u8 {
            runtime
                .packet(generation, 0x32, vec![0, 1, b't', 0, id, 0, b'v'])
                .unwrap();
        }
        for id in 1..=3u8 {
            // The PUBACK is on the wire; its receipt is still held. Two
            // seconds are far more than a turn needs and well within the
            // bound of the wait for a credit.
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut first = [0u8; 1];
            client
                .set_read_timeout(Some(Duration::from_millis(2)))
                .unwrap();
            while client.peek(&mut first).is_err() {
                assert!(
                    Instant::now() < deadline,
                    "publication {id} was not taken up once the credit was returned: \
                     deferred={} closing={:?}",
                    business_packets(&runtime.deferred_inputs, generation),
                    runtime
                        .peers
                        .get(&generation)
                        .and_then(|peer| peer.closing())
                );
                pump(runtime);
            }
            client.set_read_timeout(Some(PATIENCE)).unwrap();
            let (kind, body) = read_frame(&mut client);
            assert_eq!((kind, &body[..2]), (0x40, &[0, id][..]));
            quiet(runtime);
            assert_eq!(
                waiting(runtime),
                usize::from(3 - id),
                "publication {id} still holds the credit until its PUBACK is confirmed"
            );
            // The receipt alone: no answer of the store follows it.
            let deadline = Instant::now() + PATIENCE;
            while forward(&held) == 0 {
                assert!(
                    Instant::now() < deadline,
                    "no write receipt for PUBACK {id}"
                );
                thread::sleep(Duration::from_millis(1));
            }
        }
        assert!(runtime.peers[&generation].closing().is_none());
        // The connection is usable: a control packet and a new publication.
        runtime.packet(generation, 0xc0, vec![]).unwrap();
        loop {
            forward(&held);
            let (kind, _) = served_frame(runtime, &mut client);
            if kind == 0xd0 {
                break;
            }
        }
        runtime
            .packet(generation, 0x32, vec![0, 1, b't', 0, 4, 0, b'v'])
            .unwrap();
        forward(&held);
        let (kind, body) = served_frame(runtime, &mut client);
        assert_eq!((kind, &body[..2]), (0x40, &[0, 4][..]));
        assert!(runtime.peers[&generation].closing().is_none());
    });
}

/// A session that was offline reads what was published meanwhile in the
/// order the broker received it, across the pages its window cuts the
/// backlog into (twelve messages, a smaller window), and at QoS 2 the
/// PUBRELs follow the order of the PUBRECs it sent (MQTT-4.6.0-5 of MQTT 5,
/// MQTT-4.6.0-6 of 3.1.1). Both protocol versions, QoS 1 and 2.
#[test]
fn a_resumed_session_reads_its_backlog_in_the_order_of_reception() {
    use codec::Version::{V5, V311};
    const MESSAGES: u8 = 12;
    for (version, qos) in [(V5, 1u8), (V5, 2), (V311, 1), (V311, 2)] {
        with_runtime(128, |runtime, _| {
            let case = format!("{version:?} QoS {qos}");
            let properties: &[u8] = if version == V5 { &[0] } else { &[] };
            let open = |runtime: &mut Runtime<'_>, client_id: &[u8]| {
                let (generation, mut client) = peer(runtime);
                let connect = codec::Connect {
                    version,
                    ..connect_packet(client_id)
                };
                runtime.connect(generation, connect).unwrap();
                until(runtime, |r| r.session_requests.is_empty());
                let (kind, body) = read_frame(&mut client);
                assert_eq!(kind, 0x20, "{case}");
                (generation, client, body[0] & 1 == 1)
            };
            let (first, mut old, _) = open(runtime, b"backlog-subscriber");
            let subscribe = [&[0, 1][..], properties, &[0, 1, b't', qos]].concat();
            runtime.packet(first, 0x82, subscribe).unwrap();
            assert_eq!(served_frame(runtime, &mut old).0, 0x90, "{case}");
            runtime.close(first, "test_offline").unwrap();
            until(runtime, |r| !r.peers.contains_key(&first));

            let (publisher, mut publishing, _) = open(runtime, b"backlog-publisher");
            for id in 1..=MESSAGES {
                let body = [&[0, 1, b't', 0, id][..], properties, &[id]].concat();
                runtime.packet(publisher, 0x30 | (qos << 1), body).unwrap();
                let (kind, answer) = served_frame(runtime, &mut publishing);
                assert_eq!(&answer[..2], &[0, id], "{case}");
                if qos == 1 {
                    assert_eq!(kind, 0x40, "{case}");
                } else {
                    assert_eq!(kind, 0x50, "{case}");
                    runtime.packet(publisher, 0x62, vec![0, id]).unwrap();
                    assert_eq!(served_frame(runtime, &mut publishing).0, 0x70, "{case}");
                }
            }

            let (resumed, mut subscriber, present) = open(runtime, b"backlog-subscriber");
            assert!(present, "{case}: the session is resumed");
            let (mut payloads, mut answered, mut released) = (Vec::new(), Vec::new(), Vec::new());
            while payloads.len() < usize::from(MESSAGES) || released.len() < answered.len() {
                let (kind, body) = served_frame(runtime, &mut subscriber);
                match kind & 0xf0 {
                    0x30 => {
                        assert_eq!(kind & 0x06, qos << 1, "{case}: the granted QoS");
                        payloads.push(*body.last().unwrap());
                        let id = vec![body[3], body[4]];
                        if qos == 1 {
                            runtime.packet(resumed, 0x40, id).unwrap();
                        } else {
                            answered.push(id.clone());
                            runtime.packet(resumed, 0x50, id).unwrap();
                        }
                    }
                    0x60 => {
                        let id = body[..2].to_vec();
                        released.push(id.clone());
                        runtime.packet(resumed, 0x70, id).unwrap();
                    }
                    other => panic!("{case}: unexpected packet {other:#x} {body:?}"),
                }
            }
            assert_eq!(
                payloads,
                (1..=MESSAGES).collect::<Vec<_>>(),
                "{case}: the order of reception"
            );
            assert_eq!(
                released, answered,
                "{case}: PUBREL in the order of the PUBRECs"
            );
        });
    }
}

/// The one-pass bindings are what a lookup per cached session answered,
/// for attached and detached sessions alike.
#[test]
fn the_bindings_of_a_dispatch_equal_a_lookup_per_session() {
    with_runtime(128, |runtime, _| {
        let per_session = |runtime: &Runtime<'_>| -> BTreeMap<_, _> {
            runtime
                .sessions
                .values()
                .filter_map(|s| runtime.owner.connection_of(s.id).map(|c| (s.id, c)))
                .collect()
        };
        let cached = |runtime: &mut Runtime<'_>| -> BTreeMap<_, _> {
            runtime.refresh_bindings();
            runtime
                .cached_bindings
                .iter()
                .map(|(&s, &g)| (s, g))
                .collect()
        };
        assert!(cached(runtime).is_empty());
        let (first, mut first_client) = peer(runtime);
        runtime.connect(first, connect_packet(b"bound-1")).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut first_client).0, 0x20);
        let (second, mut second_client) = peer(runtime);
        runtime.connect(second, connect_packet(b"bound-2")).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut second_client).0, 0x20);
        assert_eq!(cached(runtime).len(), 2);
        assert_eq!(cached(runtime), per_session(runtime));
        // A persistent session that lost its transport stays cached and
        // has no binding.
        drop(first_client);
        until(runtime, |r| !r.peers.contains_key(&first));
        assert_eq!(runtime.sessions.len(), 2);
        assert_eq!(cached(runtime), per_session(runtime));
        assert_eq!(cached(runtime).len(), 1);
    });
}

#[test]
fn capacity_blocked_publish_does_not_starve_another_clients_release_or_result() {
    with_runtime(1, |runtime, _| {
        let (first, mut first_client) = peer(runtime);
        runtime.connect(first, connect_packet(b"first")).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut first_client).0, 0x20);
        let first_session = runtime.sessions[b"first".as_slice()].id;
        let packet_id = InboundPacketId::new(7).unwrap();
        runtime.packet(first, 0x34, publish_body(7)).unwrap();
        until(runtime, |r| {
            r.owner.exchange(first_session, packet_id).map(|(_, p)| p)
                == Some(ExchangePhase::AwaitPubrel)
        });
        assert_eq!(read_frame(&mut first_client).0, 0x50);
        let (second, mut second_client) = peer(runtime);
        runtime.connect(second, connect_packet(b"second")).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut second_client).0, 0x20);
        // This admission cannot fit. The following PUBREL is precisely the
        // transition that frees the resource; neither it nor its store result
        // may wait forever behind the unapplied packet.
        runtime.packet(second, 0x34, publish_body(8)).unwrap();
        runtime.packet(first, 0x62, vec![0, 7]).unwrap();
        runtime.drain_inputs().unwrap();
        // Kept under CAPACITY_WAIT: a close of the blocked peer must not free the PUBREL.
        let deadline = Instant::now() + Duration::from_secs(1);
        while runtime.owner.exchange(first_session, packet_id).is_some()
            && Instant::now() < deadline
        {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime.owner.exchange(first_session, packet_id).is_none(),
            "capacity-blocked PUBLISH starved another client's PUBREL/store result"
        );
        assert_eq!(read_frame(&mut first_client).0, 0x70);
    });
}

#[test]
fn concatenated_fresh_connect_and_publish_wait_for_confirmed_session_creation() {
    with_runtime(1, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        // MQTT 5, Clean Start=0, infinite Session Expiry, explicit ClientID.
        // Encode independently of the codec under test, and write both
        // complete control packets in one TCP write.
        let mut bytes = vec![
            0x10, 22, 0, 4, b'M', b'Q', b'T', b'T', 5, 0, 0, 10, 5, 0x11, 0xff, 0xff, 0xff, 0xff,
            0, 4, b'p', b'i', b'p', b'e', 0x34, 7,
        ];
        bytes.extend_from_slice(&publish_body(7));
        client.write_all(&bytes).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.session_requests.is_empty() && Instant::now() < deadline {
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !runtime.session_requests.is_empty(),
            "CONNECT reached writer"
        );
        // Deliberately leave the writer response unconsumed while the second
        // TCP packet is available. The pending transport must remain usable;
        // it may not process PUBLISH or send a business success yet.
        let deadline = Instant::now() + Duration::from_millis(50);
        while Instant::now() < deadline {
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime.peers.contains_key(&generation),
            "a concatenated PUBLISH closed the fresh session before its writer reply"
        );
        until(runtime, |r| {
            r.sessions.get(b"pipe".as_slice()).is_some_and(|session| {
                r.owner
                    .exchange(session.id, InboundPacketId::new(7).unwrap())
                    .is_some_and(|(_, phase)| phase == ExchangePhase::AwaitPubrel)
            })
        });
        let (first, body) = read_frame(&mut client);
        assert_eq!(
            first, 0x20,
            "CONNACK precedes the admission acknowledgement"
        );
        assert_eq!(body[0], 0, "a new session has Session Present=0");
        assert_eq!(body[1], 0, "successful CONNECT");
        assert_eq!(read_frame(&mut client).0, 0x50);
    });
}

#[test]
fn closing_transport_reconciles_late_commit_without_acknowledging_after_disconnect() {
    with_runtime(1, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"closing-client"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        let session = runtime.sessions[b"closing-client".as_slice()].id;
        let packet_id = InboundPacketId::new(7).unwrap();
        runtime.packet(generation, 0x34, publish_body(7)).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(
            runtime.inflight.len(),
            1,
            "admission reached the real writer"
        );
        assert!(
            runtime
                .owner
                .exchange(session, packet_id)
                .is_some_and(|(_, phase)| phase == ExchangePhase::AdmissionPending)
        );

        // A valid Subscription Identifier is outside this profile. It queues a
        // DISCONNECT while the admitted command's response is still withheld.
        let subscription = vec![0, 9, 2, 0x0b, 1, 0, 1, b't', 1];
        assert_eq!(
            codec::decode(0x82, &subscription, BOUNDS)
                .unwrap_err()
                .kind(),
            codec::ErrorKind::Protocol
        );
        runtime.packet(generation, 0x82, subscription).unwrap();
        assert!(runtime.peers[&generation].closing().is_some());
        assert_eq!(read_frame(&mut client), (0xe0, vec![0xa1, 0]));

        // Reconcile the actual commit without collecting the refusal's socket
        // receipt: this establishes the precise closing-but-not-removed phase.
        let deadline = Instant::now() + PATIENCE;
        while !runtime.inflight.is_empty() && Instant::now() < deadline {
            runtime.writer_results().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime.inflight.is_empty(),
            "correlated writer result arrived"
        );
        runtime.drain_inputs().unwrap();
        assert!(runtime.peers[&generation].closing().is_some());
        assert!(
            runtime
                .owner
                .exchange(session, packet_id)
                .is_some_and(|(_, phase)| phase == ExchangePhase::AwaitPubrel)
        );
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(state.inbound.len(), 1, "the late admission remains durable");

        client
            .set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        let mut byte = [0];
        match client.read(&mut byte) {
            Ok(0) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            result => panic!(
                "a closing transport emitted MQTT output after DISCONNECT: {result:?}, first byte={:#04x}",
                byte[0]
            ),
        }

        // Suppressing the old socket's frame must not suppress reconciliation.
        // A fresh generation resumes the committed exchange without Persist.
        runtime.connections().unwrap();
        runtime.drain_inputs().unwrap();
        let (resumed, mut resumed_client) = peer(runtime);
        runtime
            .connect(resumed, connect_packet(b"closing-client"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        let (first, body) = read_frame(&mut resumed_client);
        assert_eq!(first, 0x20);
        assert_eq!(body[0], 1, "the durable session is resumed");
        runtime.packet(resumed, 0x3c, publish_body(7)).unwrap();
        runtime.drain_inputs().unwrap();
        assert!(
            runtime.inflight.is_empty(),
            "DUP does not submit a second admission"
        );
        assert_eq!(read_frame(&mut resumed_client).0, 0x50);
        let after =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(after.inbound, state.inbound);
        assert_eq!(after.publications, state.publications);
        assert_eq!(
            after.operations.len(),
            state.operations.len() + 1,
            "only the confirmed resume lifecycle adds a receipt"
        );
        for (id, record) in &state.operations {
            assert_eq!(
                after.operations.get(id),
                Some(record),
                "DUP preserves the original exact admission receipt"
            );
        }
    });
}

fn unsupported_connect_with_cap(cap: u32) -> Vec<u8> {
    // Valid and outside the profile: it carries a user name.
    let mut body = vec![
        0, 4, b'M', b'Q', b'T', b'T', 5, 0x82, 0, 10, 10, 0x11, 0, 0, 0, 1, 0x27,
    ];
    body.extend_from_slice(&cap.to_be_bytes());
    body.extend_from_slice(&[0, 4, b't', b'i', b'n', b'y', 0, 1, b'u']);
    body
}

#[test]
fn a_validated_unsupported_connect_flushes_its_bounded_failure_before_close() {
    with_runtime(1, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .packet(generation, 0x10, unsupported_connect_with_cap(10))
            .unwrap();
        until(runtime, |r| !r.peers.contains_key(&generation));
        let (first, body) = read_frame(&mut client);
        assert_eq!(first, 0x20);
        assert_ne!(body[1], 0, "unsupported profile never succeeds");
        assert!(
            runtime.sessions.is_empty(),
            "refused CONNECT never creates a session"
        );
    });
}

#[test]
fn a_refusal_never_exceeds_a_validated_connects_tiny_packet_limit() {
    with_runtime(1, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .packet(generation, 0x10, unsupported_connect_with_cap(3))
            .unwrap();
        until(runtime, |r| !r.peers.contains_key(&generation));
        let mut byte = [0];
        assert_eq!(
            client.read(&mut byte).unwrap(),
            0,
            "five-byte refusal would exceed the peer's three-byte cap"
        );
        assert!(runtime.sessions.is_empty());
    });
}

#[test]
fn a_real_delayed_pubcomp_write_receipt_cannot_release_a_new_packet_identifier_use() {
    with_runtime(8, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"receive-window"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        let session = runtime.sessions[b"receive-window".as_slice()].id;
        let id = InboundPacketId::new(1).unwrap();
        runtime.packet(generation, 0x34, publish_body(1)).unwrap();
        until(runtime, |r| {
            r.owner
                .exchange(session, id)
                .is_some_and(|(_, p)| p == ExchangePhase::AwaitPubrel)
        });
        assert_eq!(read_frame(&mut client).0, 0x50);
        runtime.packet(generation, 0x62, vec![0, 1]).unwrap();
        until(runtime, |r| r.owner.exchange(session, id).is_none());
        // The socket task writes PUBCOMP, but the reactor has not consumed its
        // receipt. A real peer is already allowed to reuse this identifier.
        assert_eq!(read_frame(&mut client).0, 0x70);
        assert!(
            runtime
                .frames
                .values()
                .any(|p| p.kind == FrameKind::Pubcomp)
        );
        runtime.packet(generation, 0x34, publish_body(1)).unwrap();
        let serial = runtime.peers[&generation].receiving_serial(1).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime
            .frames
            .values()
            .any(|p| p.kind == FrameKind::Pubcomp)
            && Instant::now() < deadline
        {
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !runtime
                .frames
                .values()
                .any(|p| p.kind == FrameKind::Pubcomp),
            "the receipt of the old PUBCOMP was consumed"
        );
        assert_eq!(runtime.peers[&generation].receiving_serial(1), Some(serial));
        for next in 2..=LAST {
            runtime
                .packet(generation, 0x34, publish_body(next))
                .unwrap();
        }
        runtime
            .packet(generation, 0x34, publish_body(OVER))
            .unwrap();
        assert_eq!(
            runtime.peers[&generation].closing().map(|v| v.0),
            Some("receive_maximum"),
            "an actual PUBLISH over the window is refused despite the late old completion"
        );
    });
}

#[test]
fn a_real_puback_write_receipt_returns_its_receive_credit() {
    with_runtime(8, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"qos1-credit"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        runtime.packet(generation, 0x32, publish_body(1)).unwrap();
        until(runtime, |r| {
            r.frames.values().any(|p| p.kind == FrameKind::Puback)
        });
        assert_eq!(read_frame(&mut client).0, 0x40);
        until(runtime, |r| {
            !r.frames.values().any(|p| p.kind == FrameKind::Puback)
        });
        assert_eq!(
            runtime.peers[&generation].receiving_serial(1),
            None,
            "a terminal PUBACK must return the QoS 1 receive credit"
        );
    });
}

/// The body of the PUBACK that accepts a publication of an MQTT 5 client
/// on a topic nobody subscribed to: "No matching subscribers" (record
/// 0049).
fn unmatched(id: u16) -> Vec<u8> {
    [&id.to_be_bytes()[..], &[0x10]].concat()
}

fn all_but_the_last_qos2(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    client: &mut TcpStream,
) {
    let session = runtime.sessions[b"flow-new-id".as_slice()].id;
    for id in 1..LAST {
        runtime.packet(generation, 0x34, publish_body(id)).unwrap();
        until(runtime, |r| {
            r.owner
                .exchange(session, InboundPacketId::new(id).unwrap())
                .is_some_and(|(_, phase)| phase == ExchangePhase::AwaitPubrel)
        });
        assert_eq!(read_frame(client), (0x50, id.to_be_bytes().to_vec()));
    }
}

#[test]
fn a_new_identifier_after_received_puback_does_not_exceed_receive_maximum() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"flow-new-id"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        all_but_the_last_qos2(runtime, generation, &mut client);
        runtime
            .packet(generation, 0x32, publish_body(LAST))
            .unwrap();
        until(runtime, |r| {
            r.frames.values().any(|p| p.kind == FrameKind::Puback)
        });
        assert_eq!(read_frame(&mut client), (0x40, unmatched(LAST)));
        assert!(
            runtime.frames.values().any(|p| p.kind == FrameKind::Puback),
            "the core's write receipt is still unprocessed"
        );
        let mut bytes = vec![0x32, 7];
        bytes.extend_from_slice(&publish_body(OVER));
        client.write_all(&bytes).unwrap();
        // The real reader has decoded a new identifier after the peer received
        // the old PUBACK. Deliberately process that input before Written.
        let net::Incoming::Packet {
            first,
            body,
            observed,
        } = runtime.peers[&generation]
            .io
            .incoming
            .recv_timeout(PATIENCE)
            .unwrap()
        else {
            panic!("network PUBLISH");
        };
        runtime
            .packet_at(generation, first, body, observed)
            .unwrap();
        assert!(
            runtime.peers[&generation].closing().is_none(),
            "received PUBACK already returned a flow credit; the new identifier is legal"
        );
        until(runtime, |r| {
            r.frames
                .values()
                .any(|p| p.kind == FrameKind::Puback && p.packet_id == Some(OVER))
        });
        assert_eq!(read_frame(&mut client), (0x40, unmatched(OVER)));
    });
}

#[test]
fn a_received_puback_can_precede_publication_of_its_network_progress() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"flow-new-id"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        all_but_the_last_qos2(runtime, generation, &mut client);
        // Pause only the private test seam between write_one success and the
        // progress lane publication. The real socket write still completes.
        until(runtime, |r| r.frames.is_empty());
        runtime.peers[&generation].io.pause_wire_progress(true);
        runtime
            .packet(generation, 0x32, publish_body(LAST))
            .unwrap();
        until(runtime, |r| {
            r.frames.values().any(|p| p.kind == FrameKind::Puback)
        });
        assert_eq!(read_frame(&mut client), (0x40, unmatched(LAST)));
        let deadline = Instant::now() + PATIENCE;
        while !runtime.peers[&generation].io.wire_progress_is_waiting() && Instant::now() < deadline
        {
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.peers[&generation].io.wire_progress_is_waiting());
        let mut bytes = vec![0x32, 7];
        bytes.extend_from_slice(&publish_body(OVER));
        client.write_all(&bytes).unwrap();
        let net::Incoming::Packet {
            first,
            body,
            observed,
        } = runtime.peers[&generation]
            .io
            .incoming
            .recv_timeout(PATIENCE)
            .unwrap()
        else {
            panic!("network PUBLISH");
        };
        runtime
            .packet_at(generation, first, body, observed)
            .unwrap();
        assert!(
            runtime.peers[&generation].closing().is_none(),
            "a preempted completion publisher is not a Receive Maximum violation"
        );
        assert!(
            runtime.peers[&generation].deferred_publish().is_some(),
            "the input remains bounded and unapplied until progress arrives"
        );
        runtime.peers[&generation].io.pause_wire_progress(false);
        until(runtime, |r| {
            r.frames
                .values()
                .any(|p| p.kind == FrameKind::Puback && p.packet_id == Some(OVER))
        });
        assert_eq!(read_frame(&mut client), (0x40, unmatched(OVER)));
        assert!(runtime.peers[&generation].deferred_publish().is_none());
    });
}

#[test]
fn a_full_window_of_live_qos2_exchanges_still_refuses_one_more_identifier() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"flow-new-id"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        all_but_the_last_qos2(runtime, generation, &mut client);
        let session = runtime.sessions[b"flow-new-id".as_slice()].id;
        runtime
            .packet(generation, 0x34, publish_body(LAST))
            .unwrap();
        until(runtime, |r| {
            r.owner
                .exchange(session, InboundPacketId::new(LAST).unwrap())
                .is_some_and(|(_, phase)| phase == ExchangePhase::AwaitPubrel)
        });
        assert_eq!(read_frame(&mut client), (0x50, LAST.to_be_bytes().to_vec()));
        runtime
            .packet(generation, 0x32, publish_body(OVER))
            .unwrap();
        assert_eq!(
            runtime.peers[&generation].closing().map(|v| v.0),
            Some("receive_maximum")
        );
        assert!(runtime.peers[&generation].deferred_publish().is_none());
        assert_eq!(read_frame(&mut client), (0xe0, vec![0x93, 0]));
    });
}

#[cfg(feature = "test-hooks")]
#[test]
fn a_new_identifier_progresses_while_the_old_core_ack_receipt_is_held() {
    with_runtime(128, |runtime, directory| {
        runtime.hooks.directory = Some(directory.to_path_buf());
        runtime.hooks.pause.push("ack.receipt".to_owned());
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"flow-new-id"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        all_but_the_last_qos2(runtime, generation, &mut client);
        runtime
            .packet(generation, 0x32, publish_body(LAST))
            .unwrap();
        until(runtime, |r| r.deferred_ack.is_some());
        assert_eq!(read_frame(&mut client), (0x40, unmatched(LAST)));
        let mut bytes = vec![0x32, 7];
        bytes.extend_from_slice(&publish_body(OVER));
        client.write_all(&bytes).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while Instant::now() < deadline
            && runtime
                .peers
                .get(&generation)
                .is_some_and(|p| p.closing().is_none())
            && !runtime
                .frames
                .values()
                .any(|p| p.kind == FrameKind::Puback && p.packet_id == Some(OVER))
        {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime
                .peers
                .get(&generation)
                .is_some_and(|p| p.closing().is_none()),
            "Receive Maximum must use actual wire progress independently of the held core receipt"
        );
        assert_eq!(read_frame(&mut client), (0x40, unmatched(OVER)));
        assert!(
            runtime.deferred_ack.is_some(),
            "the old core receipt was not released to make this pass"
        );
    });
}

#[test]
fn a_peer_reuses_qos1_identifier_before_the_old_internal_written_receipt() {
    with_runtime(4, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"qos1-reuse-race"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        let session = runtime.sessions[b"qos1-reuse-race".as_slice()].id;
        let id = InboundPacketId::new(1).unwrap();
        runtime.packet(generation, 0x32, publish_body(1)).unwrap();
        until(runtime, |r| {
            r.frames.values().any(|p| p.kind == FrameKind::Puback)
        });
        // This read proves the client can legally reuse PI 1. Deliberately do
        // not poll the socket's internal Written channel before the new input.
        assert_eq!(read_frame(&mut client), (0x40, unmatched(1)));
        let old = runtime
            .frames
            .iter()
            .find(|(_, f)| f.kind == FrameKind::Puback)
            .unwrap()
            .0;
        runtime.packet(generation, 0x3a, publish_body(1)).unwrap();
        let serial = runtime.peers[&generation].receiving_serial(1);
        runtime.drain_inputs().unwrap();
        assert_eq!(
            runtime.inflight.len(),
            1,
            "a new internal operation was submitted"
        );
        let new_operation = *runtime.inflight.values().next().unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.frames.contains_key(&old) && Instant::now() < deadline {
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !runtime.frames.contains_key(&old),
            "the actual old Written arrived"
        );
        runtime.drain_inputs().unwrap();
        assert_eq!(
            runtime.peers[&generation].receiving_serial(1),
            serial,
            "old receipt cannot return the new PUBLISH receive credit"
        );
        assert_eq!(runtime.inflight.values().next(), Some(&new_operation));
        assert_eq!(
            runtime.owner.exchange(session, id).unwrap().1,
            ExchangePhase::AdmissionPending
        );
        until(runtime, |r| {
            r.frames.values().any(|p| p.kind == FrameKind::Puback)
        });
        assert_eq!(read_frame(&mut client), (0x40, unmatched(1)));
    });
}

/// A PUBLISH offered while its connection closes is given up. Until the core
/// has applied that failure its delivery still waits for an acknowledgement,
/// and a PUBACK read meanwhile, which can only be about an earlier use of the
/// identifier, does not name it.
#[test]
fn a_puback_names_no_publish_given_up_on_a_closing_connection() {
    with_runtime(8, |runtime, _| {
        let (target, mut receiver) = peer(runtime);
        runtime
            .connect(target, connect_packet(b"given-up-target"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x20);
        runtime
            .packet(target, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| {
            r.inflight.is_empty() && r.inputs.is_empty() && r.frames.is_empty()
        });
        assert_eq!(read_frame(&mut receiver).0, 0x90);
        let connection = ConnectionKey {
            session: runtime.peers[&target].session.unwrap(),
            generation: target,
        };
        let (source, mut publisher) = peer(runtime);
        runtime
            .connect(source, connect_packet(b"given-up-source"))
            .unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty() && r.frames.is_empty()
        });
        assert_eq!(read_frame(&mut publisher).0, 0x20);

        let (blocked, _queued) = full_output();
        let _original = std::mem::replace(
            &mut runtime.peers.get_mut(&target).unwrap().io.outgoing,
            blocked.into(),
        );
        runtime.packet(source, 0x32, publish_body(1)).unwrap();
        until(runtime, |r| {
            r.owner
                .outbox()
                .pending()
                .any(|effect| matches!(effect.effect(), Effect::EmitPublish { .. }))
        });
        let identifier = OutboundPacketId::new(1).unwrap();
        assert_eq!(runtime.owner.sent_ack_target(connection, identifier), None);
        runtime
            .peers
            .get_mut(&target)
            .unwrap()
            .set_closing(("test_end", crate::mono::now()));
        runtime.dispatch().unwrap();
        assert!(
            runtime.terminal_inputs.iter().any(|input| matches!(
                input,
                Input::FrameResult {
                    progress: FrameProgress::Failed,
                    ..
                }
            )),
            "the PUBLISH was given up, and the core does not know it yet"
        );
        assert!(
            runtime
                .owner
                .sent_ack_target(connection, identifier)
                .is_some()
        );
        assert_eq!(runtime.ack_target(connection, identifier), None);
    });
}

#[test]
fn a_temporarily_full_output_retries_the_same_durable_publish_without_closing() {
    finish_retained_durable_publish(false);
}

#[test]
fn a_publish_retained_before_enqueue_reports_failure_and_resumes_the_same_claim() {
    finish_retained_durable_publish(true);
}

/// An output queue with no room left, and its reader.
fn full_output() -> (
    std::sync::mpsc::SyncSender<net::Write>,
    std::sync::mpsc::Receiver<net::Write>,
) {
    let (blocked, queued) = std::sync::mpsc::sync_channel(net::OUTPUT_SLOTS);
    for _ in 0..net::OUTPUT_SLOTS {
        blocked
            .try_send(net::Write {
                expiry: None,
                correlation: None,
                bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
                payload: None,
                report: net::WriteReport::Complete,
                live: None,
            })
            .unwrap();
    }
    (blocked, queued)
}

fn finish_retained_durable_publish(close_before_enqueue: bool) {
    with_runtime(128, |runtime, directory| {
        let (target, mut receiver) = peer(runtime);
        runtime
            .connect(target, connect_packet(b"publish-output-full-target"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x20);
        runtime
            .packet(target, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| {
            r.inflight.is_empty() && r.inputs.is_empty() && r.frames.is_empty()
        });
        assert_eq!(read_frame(&mut receiver).0, 0x90);

        let (source, mut publisher) = peer(runtime);
        runtime
            .connect(source, connect_packet(b"publish-output-full-source"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut publisher).0, 0x20);
        let (blocked, queued) = full_output();
        let original = std::mem::replace(
            &mut runtime.peers.get_mut(&target).unwrap().io.outgoing,
            blocked.into(),
        );
        runtime.packet(source, 0x32, publish_body(1)).unwrap();
        until(runtime, |r| {
            !r.peers.contains_key(&target)||r.owner.outbox().pending().any(|effect|matches!(effect.effect(),Effect::EmitPublish{connection,..}if connection.generation==target))
        });
        assert!(
            runtime.peers.contains_key(&target),
            "temporary_publish_queue_full_closed_generation"
        );
        assert!(runtime.peers[&target].closing().is_none());
        let retained:Vec<_>=runtime.owner.outbox().pending().filter(|effect|matches!(effect.effect(),Effect::EmitPublish{connection,..}if connection.generation==target)).map(|effect|(effect.id(),effect.effect().clone())).collect();
        assert_eq!(retained.len(), 1);
        let (effect, publication) = &retained[0];
        let Effect::EmitPublish {
            connection,
            delivery,
            packet_id,
            claim,
            ..
        } = publication
        else {
            panic!("actual committed outgoing claim");
        };
        let path = directory.join("store.sqlite");
        let before = mqttiumd_store_sqlite::SqliteStore::inspect(&path).unwrap();
        assert_eq!(before.outbound[delivery].claim, *claim);
        assert!(
            !runtime.ack_target(*connection, *packet_id).is_some(),
            "full_publish_left_a_provisional_binding"
        );
        assert!(!runtime.frames.contains_key(effect));

        runtime.dispatch().unwrap();
        assert!(
            runtime.peers.contains_key(&target),
            "repeated_publish_pressure_closed_generation"
        );
        let pending = runtime
            .owner
            .outbox()
            .pending()
            .find(|pending| pending.id() == *effect)
            .unwrap();
        assert_eq!(
            pending.effect(),
            publication,
            "publish_retry_changed_the_owned_effect"
        );
        assert!(!runtime.ack_target(*connection, *packet_id).is_some());
        let blocked_state = mqttiumd_store_sqlite::SqliteStore::inspect(&path).unwrap();
        assert_eq!(blocked_state.outbound, before.outbound);
        assert_eq!(blocked_state.obligations, before.obligations);
        let (target, mut receiver, active) = if close_before_enqueue {
            // Leave the substitute queue full until the old network task dies.
            receiver.shutdown(std::net::Shutdown::Both).unwrap();
            until(runtime, |r| {
                !r.peers.contains_key(&target)
                    && r.owner
                        .outbox()
                        .pending()
                        .all(|pending| pending.id() != *effect)
            });
            assert_eq!(queued.try_iter().count(), net::OUTPUT_SLOTS);
            drop(original);
            let persisted = mqttiumd_store_sqlite::SqliteStore::inspect(&path).unwrap();
            assert_eq!(persisted.outbound, before.outbound);
            assert_eq!(persisted.obligations, before.obligations);

            let retained_generation = target.get().to_string();
            let retained_effect = effect_text(*effect);
            let events = journal_file_text(directory.join("events.jsonl"));
            let events = events
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|event| {
                    event["connection"].as_str() == Some(retained_generation.as_str())
                        && event["details"]["effect"].as_str() == Some(retained_effect.as_str())
                })
                .collect::<Vec<_>>();
            assert_eq!(
                events
                    .iter()
                    .map(|event| event["kind"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                ["effect_retained", "frame_failed"],
                "retained_publish_terminal_before_enqueue"
            );
            assert!(
                events
                    .iter()
                    .all(|event| event["details"]["packet_kind"] == "PUBLISH")
            );
            assert_eq!(events[0]["details"]["code"], "output_queue_full");
            assert_eq!(events[1]["details"]["code"], "unusable_generation");

            let (resumed, mut client) = peer(runtime);
            runtime
                .connect(resumed, connect_packet(b"publish-output-full-target"))
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            let (first, body) = read_frame(&mut client);
            assert_eq!((first, &body[..2]), (0x20, &[1, 0][..]));
            assert_eq!(runtime.peers[&resumed].session, Some(connection.session));
            (
                resumed,
                client,
                ConnectionKey {
                    generation: resumed,
                    session: connection.session,
                },
            )
        } else {
            assert_eq!(queued.try_iter().count(), net::OUTPUT_SLOTS);
            runtime.peers.get_mut(&target).unwrap().io.outgoing = original;
            runtime.dispatch().unwrap();
            (target, receiver, *connection)
        };
        until(runtime, |r| r.ack_target(active, *packet_id).is_some());
        assert!(
            runtime
                .owner
                .outbox()
                .pending()
                .all(|pending| pending.id() != *effect)
        );
        let expected = runtime.ack_target(active, *packet_id).unwrap();
        assert_eq!((expected.delivery, expected.claim), (*delivery, *claim));
        assert_eq!(expected.frame == *effect, !close_before_enqueue);
        let (first, body) = read_frame(&mut receiver);
        assert_eq!(first & !0x08, 0x32);
        assert_eq!(&body[3..5], &packet_id.get().to_be_bytes());
        assert_eq!(body.last(), Some(&b'v'));
        assert_eq!(read_frame(&mut publisher).0, 0x40);
        let ack = dequeue_puback(runtime, target, &mut receiver, packet_id.get());
        assert!(matches!(&ack,Input::ObservedPuback{target:Some(target),..}if *target==expected));
        runtime.queue(ack).unwrap();
        until(runtime, |r| {
            r.inflight.is_empty() && r.inputs.is_empty() && r.ack_inputs.is_empty()
        });
        let final_state = mqttiumd_store_sqlite::SqliteStore::inspect(&path).unwrap();
        assert!(final_state.outbound.is_empty());
        assert!(final_state.obligations.is_empty());
        assert!(runtime.peers.contains_key(&target));
        let events = journal_file_text(directory.join("events.jsonl"));
        assert!(
            events
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .any(|event| event["kind"] == "effect_retained"
                    && event["details"]["packet_kind"] == "PUBLISH"
                    && event["details"]["effect"] == effect_text(*effect))
        );
    });
}

#[test]
fn a_slow_transport_holds_its_acks_while_an_independent_exchange_progresses() {
    for reverse in [false, true] {
        with_runtime(128, |runtime, _| {
            let first = peer(runtime);
            let second = peer(runtime);
            let ((slow, mut receiver_a), (independent, mut receiver_b)) = if reverse {
                (second, first)
            } else {
                (first, second)
            };
            for (id, name, client) in [
                (slow, b"slow".as_slice(), &mut receiver_a),
                (independent, b"independent".as_slice(), &mut receiver_b),
            ] {
                runtime.connect(id, connect_packet(name)).unwrap();
                until(runtime, |r| {
                    r.session_requests.is_empty() && r.frames.is_empty()
                });
                assert_eq!(read_frame(client).0, 0x20);
            }
            runtime
                .packet(independent, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
                .unwrap();
            until(runtime, |r| {
                r.frames
                    .values()
                    .all(|frame| frame.kind != FrameKind::Suback)
                    && r.inflight.is_empty()
                    && r.inputs.is_empty()
            });
            assert_eq!(read_frame(&mut receiver_b).0, 0x90);

            let (blocked, held) = std::sync::mpsc::sync_channel(net::OUTPUT_SLOTS);
            for _ in 0..net::OUTPUT_SLOTS {
                blocked
                    .try_send(net::Write {
                        expiry: None,
                        correlation: None,
                        bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
                        payload: None,
                        report: net::WriteReport::Complete,
                        live: None,
                    })
                    .unwrap();
            }
            let original = std::mem::replace(
                &mut runtime.peers.get_mut(&slow).unwrap().io.outgoing,
                blocked.into(),
            );
            for mid in [1, 2] {
                let mut body = publish_body(mid);
                body[2] = b'a';
                runtime.packet(slow, 0x32, body).unwrap();
            }
            let pending = |r: &Runtime<'_>| {
                r.owner
                    .outbox()
                    .pending()
                    .filter_map(|effect| match effect.effect() {
                        Effect::EmitFrame {
                            connection,
                            frame: OutboundFrame::Puback { packet_id, .. },
                            ..
                        } if connection.generation == slow => Some((effect.id(), packet_id.get())),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            };
            until(runtime, |r| {
                !r.peers.contains_key(&slow) || pending(r).len() == 2
            });
            assert!(
                runtime.peers.contains_key(&slow),
                "temporary_ack_backpressure_closed_connection"
            );
            let before = pending(runtime);
            assert_eq!(
                before.iter().map(|(_, mid)| *mid).collect::<Vec<_>>(),
                [1, 2]
            );
            let (incoming, held_packet) = std::sync::mpsc::sync_channel(net::INPUT_SLOTS);
            incoming
                .try_send(net::Incoming::Packet {
                    first: 0xc0,
                    body: net::FrameBytes::empty(),
                    observed: Ok(runtime.message_now().unwrap()),
                })
                .unwrap();
            let original_input = std::mem::replace(
                &mut runtime.peers.get_mut(&slow).unwrap().io.incoming,
                held_packet.into(),
            );
            let ingress = runtime.peers[&slow].ingress;

            runtime.packet(independent, 0x32, publish_body(7)).unwrap();
            until(runtime, |r| {
                r.frames.values().any(|frame| {
                    frame.connection.generation == independent && frame.kind == FrameKind::Publish
                })
            });
            let frames = [read_frame(&mut receiver_b), read_frame(&mut receiver_b)];
            assert!(
                frames
                    .iter()
                    .any(|(first, body)| *first == 0x40 && body[..2] == [0, 7])
            );
            assert!(frames.iter().any(|(first, body)| *first == 0x32
                && body[..3] == [0, 1, b't']
                && body.last() == Some(&b'v')));
            assert_eq!(
                pending(runtime),
                before,
                "slow connection must still own both ordered frames"
            );
            assert_eq!(
                runtime.peers[&slow].ingress, ingress,
                "a blocked output must stop further input for that peer"
            );
            assert_eq!(held.try_iter().count(), net::OUTPUT_SLOTS);
            runtime.peers.get_mut(&slow).unwrap().io.outgoing = original;
            runtime.dispatch().unwrap();
            for mid in [1, 2] {
                let (first, body) = read_frame(&mut receiver_a);
                assert_eq!((first, &body[..2]), (0x40, &[0, mid][..]));
            }
            assert!(pending(runtime).is_empty());
            runtime.connections().unwrap();
            runtime.drain_inputs().unwrap();
            assert_eq!(runtime.peers[&slow].ingress, ingress + 1);
            assert_eq!(read_frame(&mut receiver_a), (0xd0, vec![]));
            runtime.peers.get_mut(&slow).unwrap().io.incoming = original_input;
        });
    }
}

fn fill_ordinary_inputs(runtime: &mut Runtime<'_>, generation: ConnectionGeneration) {
    share_ordinary_inputs(runtime, &[generation]);
}

/// `fill_ordinary_inputs` with a PINGREQ of each of `connections` in turn.
fn share_ordinary_inputs(runtime: &mut Runtime<'_>, connections: &[ConnectionGeneration]) {
    let lane = runtime.limits.ordinary_inputs;
    let count = (0..=lane)
        .take_while(|order| {
            runtime
                .queue(Input::Packet {
                    connection: connections[*order % connections.len()],
                    ingress_order: 100 + *order as u64,
                    packet: InboundPacket::Pingreq,
                })
                .is_ok()
        })
        .count();
    assert!(count > 0 && count <= lane);
}

/// Every limit builds a runtime with room for at least one connection and
/// no more than the store has sessions. At the most, the frames, the terminal
/// inputs and the timers are hundreds of millions: each is only a bound a
/// count is compared with, nothing is allocated from it.
#[test]
fn limits_are_brought_within_their_bounds() {
    assert_eq!(Limits::new(0), Limits::new(1));
    let most = Limits::new(usize::MAX);
    assert_eq!(most, Limits::new(Limits::MAX_CONNECTIONS));
    assert_eq!(most.connections, Limits::MAX_CONNECTIONS);
    let sessions = Capacities::DEFAULT.sessions();
    assert_eq!(Limits::DEFAULT, Limits::new(sessions));
    assert_eq!(Limits::DEFAULT.connections, sessions);
    assert_eq!(Limits::new(16), Limits::BOUNDED);
    assert!(Limits::new(1).effect_box >= 1);
}

/// A connection with Keep Alive 1 whose input lane the core does not take.
fn held_keep_alive_peer(
    runtime: &mut Runtime<'_>,
    name: &[u8],
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    runtime
        .connect(
            generation,
            codec::Connect {
                keep_alive: 1,
                ..connect_packet(name)
            },
        )
        .unwrap();
    until(runtime, |r| {
        r.session_requests.is_empty() && r.frames.is_empty()
    });
    assert_eq!(read_frame(&mut client).0, 0x20);
    fill_ordinary_inputs(runtime, generation);
    (generation, client)
}

/// Keep Alive runs from the last complete packet the broker received, not
/// from the moment the core takes it. A packet the broker holds does not
/// stop the clock: a peer silent for one and a half Keep Alive after it is
/// closed, however long its last packet waits (independent audit of
/// 8e4303d, record 0046).
#[test]
fn keep_alive_expires_a_silent_peer_although_its_last_packet_is_still_held() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = held_keep_alive_peer(runtime, b"silent-keep-alive");
        client.write_all(&[0xc0, 0]).unwrap();
        thread::sleep(Duration::from_millis(1700));
        runtime.connections().unwrap();
        let closing = runtime.peers.get(&generation).map(|peer| peer.closing());
        assert!(
            !matches!(closing, Some(None)),
            "a peer silent for 1.7 s with Keep Alive 1 is still open"
        );
        if let Some(Some((code, _))) = closing {
            assert_eq!(code, "keep_alive");
        }
    });
}

/// Taking an old packet from its lane is not hearing the peer. A packet
/// heard 1.2 s ago and taken by the core only now leaves the deadline where
/// the reception put it: with Keep Alive 1 the peer, silent since, is
/// closed 1.5 s after that reception, not 1.5 s after the core took the
/// packet (counter-audit of bbe1453).
#[test]
fn keep_alive_is_not_extended_by_taking_an_old_packet() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = held_keep_alive_peer(runtime, b"old-packet");
        client.write_all(&[0xc0, 0]).unwrap();
        thread::sleep(Duration::from_millis(1200));
        // Room returns and the core takes the packet it was holding.
        runtime.inputs.clear();
        let taken = runtime.peers[&generation].ingress;
        runtime.connections().unwrap();
        assert!(
            runtime.inputs.iter().any(|input| matches!(input,
                Input::Packet { connection, packet: InboundPacket::Pingreq, .. }
                    if *connection == generation)),
            "the held PINGREQ was not taken: ingress {taken} -> {}",
            runtime.peers[&generation].ingress
        );
        assert!(
            runtime.peers[&generation].closing().is_none(),
            "closed 1.2 s after the last packet with Keep Alive 1"
        );
        thread::sleep(Duration::from_millis(500));
        runtime.connections().unwrap();
        let closing = runtime.peers.get(&generation).map(|peer| peer.closing());
        assert!(
            !matches!(closing, Some(None)),
            "a peer silent for 1.7 s is still open because an old packet was taken 0.5 s ago"
        );
        if let Some(Some((code, _))) = closing {
            assert_eq!(code, "keep_alive");
        }
    });
}

/// The same held lane, with a peer that keeps sending in time: the broker
/// has heard it, so its Keep Alive does not expire although the core has
/// taken none of its packets.
#[test]
fn keep_alive_does_not_expire_a_peer_the_broker_keeps_hearing() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = held_keep_alive_peer(runtime, b"heard-keep-alive");
        // Five packets fit the lane and the one the task holds.
        for _ in 0..5 {
            client.write_all(&[0xc0, 0]).unwrap();
            thread::sleep(Duration::from_millis(400));
        }
        let ingress = runtime.peers[&generation].ingress;
        runtime.connections().unwrap();
        assert!(
            runtime
                .peers
                .get(&generation)
                .is_some_and(|peer| peer.closing().is_none()),
            "a peer heard 0.4 s ago was closed: {:?}",
            runtime
                .peers
                .get(&generation)
                .and_then(|peer| peer.closing())
        );
        assert_eq!(
            runtime.peers[&generation].ingress, ingress,
            "the full lane took a packet"
        );
    });
}

/// An idle connection is visited only when its Keep Alive entry is due.
/// Of two peers with Keep Alive 1, the one heard every 400 ms has its
/// entry put back with its later deadline and stays open; the silent one
/// is closed once one and a half Keep Alive have passed, and its entry
/// goes with it.
#[test]
fn the_keep_alive_sweep_closes_the_silent_peer_and_keeps_the_heard_one() {
    with_runtime(128, |runtime, _| {
        let mut opened = Vec::new();
        for name in [&b"sweep-silent"[..], b"sweep-heard"] {
            let (generation, mut client) = peer(runtime);
            runtime
                .connect(
                    generation,
                    codec::Connect {
                        keep_alive: 1,
                        ..connect_packet(name)
                    },
                )
                .unwrap();
            until(runtime, |r| {
                r.session_requests.is_empty() && r.frames.is_empty()
            });
            assert_eq!(read_frame(&mut client).0, 0x20);
            opened.push((generation, client));
        }
        let [(silent, _silent_client), (heard, mut heard_client)]: [_; 2] =
            opened.try_into().ok().unwrap();
        let started = Instant::now();
        let keep_alive_entries = |runtime: &Runtime<'_>| {
            runtime
                .peer_deadlines
                .entries(runtime.started)
                .filter(|(_, _, kind)| *kind == PeerDeadline::KeepAlive)
                .count()
        };
        assert_eq!(keep_alive_entries(runtime), 2);
        while started.elapsed() < Duration::from_millis(1900) {
            heard_client.write_all(&[0xc0, 0]).unwrap();
            let next = Instant::now() + Duration::from_millis(400);
            while Instant::now() < next {
                pump(runtime);
                thread::sleep(Duration::from_millis(5));
            }
        }
        let closing = runtime.peers.get(&silent).map(|peer| peer.closing());
        assert!(
            !matches!(closing, Some(None)),
            "a peer silent for 1.9 s with Keep Alive 1 is still open"
        );
        assert!(
            runtime
                .peers
                .get(&heard)
                .is_some_and(|peer| peer.closing().is_none()),
            "the peer heard every 400 ms was closed"
        );
        let now = Instant::now();
        assert!(
            runtime
                .peer_deadlines
                .entries(runtime.started)
                .any(|(due, g, kind)| g == heard && kind == PeerDeadline::KeepAlive && due > now),
            "the heard peer has no entry with its later deadline"
        );
    });
}

#[test]
fn a_full_input_lane_leaves_the_next_socket_packet_in_its_bounded_channel() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"pressure-input"))
            .unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty() && r.frames.is_empty()
        });
        assert_eq!(read_frame(&mut client).0, 0x20);
        let (producer, consumer) = std::sync::mpsc::sync_channel(net::INPUT_SLOTS);
        producer
            .try_send(net::Incoming::Packet {
                first: 0xc0,
                body: net::FrameBytes::empty(),
                observed: Ok(runtime.message_now().unwrap()),
            })
            .unwrap();
        let original = std::mem::replace(
            &mut runtime.peers.get_mut(&generation).unwrap().io.incoming,
            consumer.into(),
        );
        fill_ordinary_inputs(runtime, generation);
        let ingress = runtime.peers[&generation].ingress;
        let result = runtime.connections();
        assert!(
            result.is_ok(),
            "full_input_consumed_socket_packet: {result:?}"
        );
        assert_eq!(runtime.peers[&generation].ingress, ingress);
        runtime.inputs.pop_front().unwrap();
        runtime.inputs.pop_front().unwrap();
        runtime.connections().unwrap();
        assert_eq!(runtime.peers[&generation].ingress, ingress + 1);
        runtime.connections().unwrap();
        assert_eq!(runtime.peers[&generation].ingress, ingress + 1);
        runtime.peers.get_mut(&generation).unwrap().io.incoming = original;
    });
}

#[test]
fn a_full_ordinary_lane_still_collects_an_authentic_writer_reply() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"pressure-result"))
            .unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty()
                && r.frames.is_empty()
                && r.work_reads.is_empty()
                && r.inputs.is_empty()
        });
        assert_eq!(read_frame(&mut client).0, 0x20);
        runtime.packet(generation, 0x32, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        let response = runtime
            .writer
            .threaded_mut()
            .receiver
            .recv_timeout(PATIENCE)
            .unwrap();
        assert!(matches!(
            &response,
            Response::Store {
                reply: StoreReply::Outcome(StoreOutcome::Committed(
                    CommitFacts::PublicationAdmitted { .. }
                )),
                ..
            }
        ));
        let (producer, consumer) = crate::wake::bounded(1);
        producer.try_send(response).unwrap();
        let original = std::mem::replace(&mut runtime.writer.threaded_mut().receiver, consumer);
        fill_ordinary_inputs(runtime, generation);
        runtime.writer_results().unwrap();
        runtime.writer.threaded_mut().receiver = original;
        assert!(
            runtime.inflight.is_empty(),
            "full_ordinary_input_delayed_already_committed_writer_reply"
        );
    });
}

#[test]
fn a_saturated_four_slot_output_retains_the_committed_puback_until_terminal_failure() {
    with_runtime(4, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"qos1-output-full"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        until(runtime, |r| r.frames.is_empty());
        runtime.packet(generation, 0x32, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.inflight.len(), 1);
        // Hold the connection adapter at the receiver side of its real bounded
        // channel. This isolates Sink's PUBACK queue refusal; the separate G
        // system run establishes saturation by an actual TCP nonreader.
        let (blocked, receiver) = std::sync::mpsc::sync_channel(net::OUTPUT_SLOTS);
        for _ in 0..net::OUTPUT_SLOTS {
            blocked
                .try_send(net::Write {
                    expiry: None,
                    correlation: None,
                    bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
                    payload: None,
                    report: net::WriteReport::Complete,
                    live: None,
                })
                .unwrap();
        }
        let original = std::mem::replace(
            &mut runtime.peers.get_mut(&generation).unwrap().io.outgoing,
            blocked.into(),
        );
        let deadline = Instant::now() + PATIENCE;
        while !runtime.inflight.is_empty() && Instant::now() < deadline {
            runtime.writer_results().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.inflight.is_empty());
        runtime.drain_inputs().unwrap();
        let retained: Vec<_> = runtime
            .owner
            .outbox()
            .pending()
            .filter(|e| {
                matches!(
                    e.effect(),
                    Effect::EmitFrame {
                        frame: OutboundFrame::Puback { .. },
                        ..
                    }
                )
            })
            .map(OwnedEffect::id)
            .collect();
        assert_eq!(
            retained.len(),
            1,
            "the full queue retains the same PUBACK effect"
        );
        assert!(runtime.peers.contains_key(&generation));
        runtime.close(generation, "test_write_terminal").unwrap();
        assert!(!runtime.peers.contains_key(&generation));
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        assert!(runtime.owner.outbox().is_empty());
        let events: Vec<serde_json::Value> = journal_file_text(directory.join("events.jsonl"))
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let effect = effect_text(retained[0]);
        assert!(events.iter().any(|e| e["kind"] == "effect_retained"
            && e["details"]["effect"] == effect
            && e["details"]["packet_kind"] == "PUBACK"));
        assert!(
            events
                .iter()
                .any(|e| e["kind"] == "frame_failed" && e["details"]["effect"] == effect)
        );
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(
            state.operations.len(),
            2,
            "the durable Open and accepted admission both survive transport failure"
        );
        assert!(state.inbound.is_empty() && state.publications.is_empty());
        drop((original, receiver));
    });
}

fn connect_then_subscribe(client_id: &[u8]) -> Vec<u8> {
    let mut body = vec![
        0, 4, b'M', b'Q', b'T', b'T', 5, 0, 0, 10, 5, 0x11, 255, 255, 255, 255,
    ];
    body.extend_from_slice(&u16::try_from(client_id.len()).unwrap().to_be_bytes());
    body.extend_from_slice(client_id);
    let mut packets = vec![0x10, u8::try_from(body.len()).unwrap()];
    packets.extend_from_slice(&body);
    // Valid MQTT 5 Subscription Identifier, still outside this profile.
    packets.extend_from_slice(&[0x82, 9, 0, 9, 2, 0x0b, 1, 0, 1, b't', 1]);
    packets
}

fn concatenated_subscription_waits_for_connack(known: bool) {
    with_runtime(1, |runtime, _| {
        let client_id = b"handshake";
        if known {
            let (previous, mut previous_client) = peer(runtime);
            runtime
                .connect(previous, connect_packet(client_id))
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut previous_client).0, 0x20);
            runtime.close(previous, "test_disconnect").unwrap();
            runtime.drain_inputs().unwrap();
        }
        let (generation, mut client) = peer(runtime);
        client
            .write_all(&connect_then_subscribe(client_id))
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !runtime.lifecycle.all().any(|waiting| matches!(&waiting.input, Input::OpenSessionWillAt { connection, .. } | Input::OpenSession { connection, .. } | Input::OpenSessionAt {connection,..} if *connection == generation))
            && Instant::now() < deadline
        {
            runtime.writer_results().unwrap();
            runtime.connections().unwrap();
            settings_applied(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.lifecycle.all().any(|waiting| matches!(&waiting.input, Input::OpenSessionWillAt { connection, .. } | Input::OpenSession { connection, .. } | Input::OpenSessionAt {connection,..} if *connection == generation)), "every fresh or known CONNECT reaches the correlated owner lifecycle path");
        assert!(runtime.peers[&generation].pending);
        assert!(
            !runtime.peers[&generation].connected,
            "neither a cached name nor submitted Open proves readiness"
        );
        // Hold owner input application while polling the actual transport.
        // A ready SQLite result alone must not permit a DISCONNECT to overtake
        // the core-authorized CONNACK in this connection's write FIFO.
        let poll_deadline = Instant::now() + Duration::from_millis(50);
        while Instant::now() < poll_deadline {
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        client
            .set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        let mut first = [0];
        match client.read(&mut first) {
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            result => panic!(
                "server emitted output before queued CONNECT was applied (known={known}): {result:?}, first byte={:#04x}",
                first[0]
            ),
        }
        runtime.drain_inputs().unwrap();
        until(runtime, |r| !r.peers.contains_key(&generation));
        client.set_read_timeout(Some(PATIENCE)).unwrap();
        let (kind, body) = read_frame(&mut client);
        assert_eq!(kind, 0x20, "CONNACK must be the first server packet");
        assert_eq!(body[0], u8::from(known), "accurate Session Present");
        assert_eq!(body[1], 0);
        // Subscription Identifiers were announced as unavailable (0xA1).
        assert_eq!(read_frame(&mut client), (0xe0, vec![0xa1, 0]));
    });
}

#[test]
fn a_framed_publish_waiting_for_connack_keeps_its_reader_expiry_origin() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [83; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(100)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        let mut frames = connect_then_subscribe(b"expiry-reader-handshake");
        frames.truncate(2 + usize::from(frames[1]));
        frames.extend_from_slice(&[0x31, 10, 0, 1, b't', 5, 2, 0, 0, 0, 1, b'v']);
        client.write_all(&frames).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers[&generation].held_packet().is_none() {
            runtime.connections().unwrap();
            assert!(
                Instant::now() < deadline,
                "reader never framed the held PUBLISH"
            );
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.peers[&generation].pending);
        assert!(!runtime.peers[&generation].connected);
        clock.set(sample(2_000_000_100));
        runtime.drain_inputs().unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty()
                && r.peers[&generation].held_packet().is_none()
                && r.inputs.is_empty()
                && r.inflight.is_empty()
        });
        assert_eq!(read_frame(&mut client).0, 0x20);
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(
            state.retained.is_empty(),
            "reader_queue_delay_reset_message_expiry"
        );
        assert!(state.publications.is_empty());
        assert!(state.payloads.is_empty());
        assert_eq!(state.accounts.references.get(), 0);
        let events = journal_file_text(directory.join("events.jsonl"));
        let ingress = events
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .find(|event| event["kind"] == "message_expiry_received")
            .unwrap();
        assert_eq!(
            ingress["details"]["logical"], "0",
            "queued_expiry_origin_was_refreshed"
        );
        assert_eq!(ingress["details"]["authority"], "reader_frame_completion");
    });
}

/// A client cannot make a journal record exceed its 2,048-byte budget
/// (which would set the journal's lost flag and fail the run). The only
/// records carrying client text are `message_expiry_received` and the
/// `command_submitted` of an expiring publication: both cut the topic to
/// 256 characters, and a topic has at most 1,024 bytes. The codec refuses
/// control characters, so a character's JSON form is at most four raw
/// bytes (two for an escaped quote or backslash): 1,024 bytes of topic at
/// most, and the largest record (1,603 bytes when written) stays inside.
#[test]
fn the_largest_client_topic_fits_the_journal_record_budget() {
    use crate::session_time::testing::FakeClock;
    let clock = Arc::new(FakeClock::new(SessionClockReading {
        domain: [0xab; 32],
        tick: u64::MAX / 2,
        civil: 0,
    }));
    with_runtime_clock(128, clock, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        let mut frames = connect_then_subscribe(b"journal-budget");
        frames.truncate(2 + usize::from(frames[1]));
        // 256 characters of four bytes each: the 1,024-byte topic limit, all
        // journalled, raw. (256 quotes would journal as 512 bytes.)
        let topic = "\u{1D11E}".repeat(256).into_bytes();
        let mut body = Vec::new();
        body.extend_from_slice(&u16::try_from(topic.len()).unwrap().to_be_bytes());
        body.extend_from_slice(&topic);
        body.extend_from_slice(&[0, 1, 5, 2, 0xff, 0xff, 0xff, 0xfe, b'v']);
        let mut publish = vec![0x32];
        let mut remaining = body.len();
        loop {
            let byte = (remaining % 128) as u8;
            remaining /= 128;
            publish.push(if remaining > 0 { byte | 128 } else { byte });
            if remaining == 0 {
                break;
            }
        }
        publish.extend_from_slice(&body);
        frames.extend_from_slice(&publish);
        client.write_all(&frames).unwrap();
        let path = directory.join("events.jsonl");
        let both = |path: &Path| {
            let text = journal_file_text(path);
            ["message_expiry_received", "command_submitted"]
                .iter()
                .all(|kind| {
                    text.lines()
                        .any(|line| line.contains(kind) && line.contains("\u{1D11E}\u{1D11E}"))
                })
        };
        let deadline = Instant::now() + PATIENCE;
        while !both(&path) && Instant::now() < deadline {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            both(&path),
            "both records with the topic were journalled: {}",
            journal_file_text(&path)
                .lines()
                .map(|l| l.chars().take(200).collect::<String>())
                .collect::<Vec<_>>()
                .join("\n")
        );
        assert!(!runtime.events.lost_records(), "a record was lost");
        let largest = journal_file_text(&path)
            .lines()
            .map(|line| line.len() + 1)
            .max()
            .unwrap();
        eprintln!("largest journal record: {largest} bytes");
        assert!(largest <= 2048 - 256, "{largest} bytes is near the budget");
        let _ = generation;
    });
}

#[test]
fn a_regressed_reader_sample_is_not_reclassified_as_message_expiration() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [87; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(10_000_000_000)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        let mut connect = connect_then_subscribe(b"expiry-reader-regression");
        connect.truncate(2 + usize::from(connect[1]));
        client.write_all(&connect).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !runtime.peers[&generation].pending {
            runtime.connections().unwrap();
            assert!(Instant::now() < deadline, "reader did not frame CONNECT");
            thread::sleep(Duration::from_millis(1));
        }
        clock.set(sample(5_000_000_000));
        client
            .write_all(&[0x31, 10, 0, 1, b't', 5, 2, 0, 0, 0, 1, b'v'])
            .unwrap();
        while runtime.peers[&generation].held_packet().is_none() {
            runtime.connections().unwrap();
            assert!(
                Instant::now() < deadline,
                "reader did not frame regressed PUBLISH"
            );
            thread::sleep(Duration::from_millis(1));
        }
        clock.set(sample(12_000_000_000));
        until(runtime, |r| r.peers[&generation].connected);
        assert_eq!(read_frame(&mut client).0, 0x20);
        let error = runtime
            .connections()
            .expect_err("regressed_reader_sample_became_message_expiration");
        assert_eq!(error.code, "session_clock_regressed");
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(state.publications.is_empty());
        assert!(state.retained.is_empty());
    });
}

#[test]
fn a_frozen_reader_clock_error_cannot_refresh_a_timed_publish() {
    use crate::session_time::{TimeError, testing::FakeClock};
    let sample = |tick| SessionClockReading {
        domain: [84; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(100)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"expiry-reader-error"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        clock.fail(TimeError::ClockUnavailable);
        client
            .write_all(&[0x31, 10, 0, 1, b't', 5, 2, 0, 0, 0, 1, b'v'])
            .unwrap();
        let net::Incoming::Packet {
            first,
            body,
            observed,
        } = runtime.peers[&generation]
            .io
            .incoming
            .recv_timeout(PATIENCE)
            .unwrap()
        else {
            panic!("actual framed PUBLISH");
        };
        assert!(observed.is_err());
        clock.set(sample(2_000_000_100));
        let error = runtime
            .packet_at(generation, first, body, observed)
            .expect_err("uncertain_reader_observation_was_refreshed");
        assert_eq!(error.code, "session_clock_unavailable");
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(
            state.retained.is_empty(),
            "uncertain_reader_observation_created_fresh_retained"
        );
        assert!(state.publications.is_empty());
    });
}

#[test]
fn an_untimed_packet_does_not_acquire_a_reader_clock_dependency() {
    use crate::session_time::{TimeError, testing::FakeClock};
    let sample = |tick| SessionClockReading {
        domain: [86; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(100)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"untimed-reader-error"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        clock.fail(TimeError::ClockUnavailable);
        client.write_all(&[0xc0, 0]).unwrap();
        let net::Incoming::Packet {
            first,
            body,
            observed,
        } = runtime.peers[&generation]
            .io
            .incoming
            .recv_timeout(PATIENCE)
            .unwrap()
        else {
            panic!("actual PINGREQ");
        };
        assert_eq!(observed, Err(TimeError::ClockUnavailable));
        clock.set(sample(200));
        runtime
            .packet_at(generation, first, body, observed)
            .unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(read_frame(&mut client), (0xd0, vec![]));
    });
}

#[test]
fn fresh_connect_pipeline_cannot_send_disconnect_before_core_connack() {
    concatenated_subscription_waits_for_connack(false);
}

#[test]
fn known_connect_pipeline_cannot_send_disconnect_before_core_connack() {
    concatenated_subscription_waits_for_connack(true);
}

#[test]
fn terminal_admission_results_retire_deadlines_after_the_owner_applies_them() {
    with_runtime(8, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"receipt-timer-prune"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        runtime.packet(generation, 0x32, publish_body(1)).unwrap();
        until(runtime, |r| {
            r.frames.values().any(|p| p.kind == FrameKind::Puback)
        });
        assert_eq!(read_frame(&mut client).0, 0x40);
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert!(
            runtime.timers.is_empty(),
            "a consumed terminal admission must not retain a dead resolution timer until its ten-second deadline"
        );
    });
}

#[test]
fn collection_reply_keeps_reserved_owner_input_capacity_under_business_pressure() {
    with_runtime(8, |runtime, _| {
        runtime.queue(Input::MaintainReceipts).unwrap();
        runtime.drain_inputs().unwrap();
        assert!(!runtime.owner.collection_ready());
        // Fill the regular retained-input budget while the actual SQLite
        // registration is in flight. These bounded no-op work hints are valid
        // owner inputs, so neither a fault nor a closed transport is involved.
        for _ in 0..ORDINARY_INPUTS {
            runtime.deferred_inputs.push_back(Input::WorkAvailable {
                session: SessionId::new(999),
            });
        }
        let deadline = Instant::now() + PATIENCE;
        let mut result = Ok(());
        while !runtime.owner.collection_ready() && Instant::now() < deadline {
            result = runtime.writer_results();
            if result.is_err() {
                break;
            }
            runtime.drain_inputs().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            result.is_ok(),
            "a real reserved collector response must not be rejected by the full regular input budget: {:?}",
            result.err()
        );
        assert!(
            runtime.owner.collection_ready(),
            "the exact durable registration response must reach and enable the owner under business pressure"
        );
    });
}

fn finish_startup_writer(writer: &mut Writer) {
    let deadline = Instant::now() + PATIENCE;
    if !writer.is_finished() {
        let _ = writer.sender.send(Request::Stop);
    }
    while !writer.is_finished() && Instant::now() < deadline {
        while writer.receiver.try_recv().is_ok() {}
        while writer.control_receiver.try_recv().is_ok() {}
        thread::sleep(Duration::from_millis(1));
    }
    writer
        .join_finished()
        .expect("cancelled startup releases its writer within the cleanup budget");
    // The caller may reopen the store the writer closed (`child_spawns`).
    crate::child_spawns::settle();
}

#[test]
fn cancelled_startup_never_announces_ready_and_opens_no_epoch() {
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open(&event_path).unwrap();
    let cancel = Arc::new(AtomicBool::new(true));
    let mut writer = Writer::spawn(
        path.clone(),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
    )
    .unwrap();
    let result = run_inner(
        &"127.0.0.1:0".parse().unwrap(),
        Hooks::default(),
        &events,
        cancel,
        StoreHandle::Threaded(&mut writer),
        None,
        None,
        Limits::BOUNDED,
        0,
    );
    finish_startup_writer(&mut writer);
    let store = mqttiumd_store_sqlite::SqliteStore::open(&path)
        .expect("the startup writer is no longer alive");
    let state = mqttiumd_store_api::DurableStore::snapshot(&store).unwrap();
    assert_eq!(
        state.ledger.last_opened().get(),
        0,
        "a stop asked for before the epoch is opened leaves it unopened"
    );
    assert!(state.sessions.is_empty() && state.operations.is_empty() && state.inbound.is_empty());
    assert!(
        matches!(
            result,
            Err(Failure {
                code: "startup_cancelled",
                read: None,
                ..
            })
        ),
        "an already cancelled startup must terminate as cancelled before declaring readiness"
    );
    assert!(
        !std::fs::read_to_string(event_path)
            .unwrap()
            .lines()
            .any(
                |line| serde_json::from_str::<serde_json::Value>(line).unwrap()["kind"] == "ready"
            ),
        "a stop request before startup cannot publish a transient Ready observation"
    );
}

/// Review SO5: the single-owner wait is computed after the pass. A
/// deadline 5 ms after the poll returned, crossed by a 6 ms pass, is due:
/// the next poll does not block.
#[test]
fn a_deadline_crossed_during_a_single_owner_pass_is_not_slept_past() {
    with_runtime(128, |runtime, _| {
        let polled_at = Instant::now();
        runtime.timers.insert(
            mqttiumd_contract::ids::DeadlineToken::new(u64::MAX),
            polled_at + Duration::from_millis(5),
        );
        // The pass.
        thread::sleep(Duration::from_millis(6));
        let wait = super::start::owner_wait(runtime, false, false);
        assert!(
            wait.is_some_and(|until| until <= Instant::now()),
            "the next poll would sleep until {wait:?}"
        );
        runtime.timers.clear();
    });
}

/// The complete lines of the journal in `directory` (empty without a
/// file). A test reads the file while the runtime's threads append to it,
/// and a read can return an append that has not finished, a page at a
/// time: what follows the last newline is a record still being written,
/// left for a later read.
pub(super) fn journal_text(directory: &Path) -> String {
    journal_file_text(directory.join("events.jsonl"))
}

/// `journal_text` of the journal file at `path`.
pub(super) fn journal_file_text(path: impl AsRef<Path>) -> String {
    let mut bytes = match std::fs::read(path.as_ref()) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => panic!("the journal could not be read: {error}"),
    };
    bytes.truncate(
        bytes
            .iter()
            .rposition(|&b| b == b'\n')
            .map_or(0, |end| end + 1),
    );
    String::from_utf8(bytes).expect("a complete journal line that is not UTF-8")
}

/// The complete records of the journal in `directory`, in order
/// (`journal_text`): each must be one JSON object.
pub(super) fn journal_records(directory: &Path) -> Vec<serde_json::Value> {
    journal_text(directory)
        .lines()
        .map(|line| {
            serde_json::from_str(line).unwrap_or_else(|error| {
                panic!("a complete journal line is not a record ({error}): {line:?}")
            })
        })
        .collect()
}

/// The `counters` records of the journal in `directory`, each as its
/// counts.
fn counters_records(directory: &Path) -> Vec<serde_json::Value> {
    journal_records(directory)
        .into_iter()
        .filter(|record| record["kind"] == "counters")
        .map(|record| record["details"]["counts"].clone())
        .collect()
}

/// A count made between a drain's clear of `dirty` and its takes is
/// written by that drain, and its announcement owes one more summary:
/// that one finds nothing, writes no record, and nothing is owed after it.
#[test]
#[cfg(not(loom))]
fn a_count_taken_by_the_drain_it_raced_owes_one_empty_summary() {
    with_runtime(128, |runtime, directory| {
        let producer = runtime.events.at_level_for_test(crate::events::Level::Ops);
        producer.tally("frame_written");
        let start = Instant::now();
        runtime.turn_at(start).unwrap();
        let due = start + COUNTERS_INTERVAL;
        assert_eq!(runtime.counters_due.get(), Some(due));
        let racing = producer.clone();
        crate::events::BETWEEN_CLEAR_AND_TAKES.with(|seam| {
            *seam.borrow_mut() = Some(Box::new(move || racing.tally("frame_queued")));
        });
        runtime.turn_at(due).unwrap();
        assert_eq!(
            counters_records(directory),
            [serde_json::json!({"frame_queued": "1", "frame_written": "1"})],
            "the drain takes the count that raced it"
        );
        assert_eq!(
            runtime.counters_due.get(),
            Some(due + COUNTERS_INTERVAL),
            "the race's announcement owes one more summary"
        );
        runtime.turn_at(due + COUNTERS_INTERVAL).unwrap();
        assert_eq!(
            counters_records(directory).len(),
            1,
            "an empty summary written"
        );
        assert_eq!(
            runtime.counters_due.get(),
            None,
            "owed after the empty summary"
        );
    });
}

/// The single-owner wait, without the idle tick: an idle runtime owes no
/// counters summary and waits without bound; a count made by another
/// thread signals the owner; the next pass owes the summary one interval
/// later, the pass at that instant writes the exact count once, and the
/// wait has no bound again.
#[test]
fn the_single_owner_wait_owes_the_counters_summary_only_while_a_count_is_unwritten() {
    let previous = UNCAPPED_IDLE.with(|uncapped| uncapped.replace(true));
    // An empty store's message-expiry sweep is skipped, as in the product.
    let skipped = SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.replace(true));
    with_runtime(128, |runtime, directory| {
        // The start-up's scans (the Will discovery) are answered first, and
        // the first message-expiry sweep, owed 100 ms after the start, is
        // decided. A count the start-up made owes its summary: the passes
        // go on, on the real clock, until that summary is written at its
        // instant and the runtime is idle, owing nothing.
        let settled = Instant::now() + Duration::from_secs(30);
        loop {
            runtime.turn_at(Instant::now()).unwrap();
            let mut owed = None;
            if runtime.tick_obligation().is_none() && runtime.message_expiry_observation.is_some() {
                let _ = runtime.wake.take();
                owed = super::start::owner_wait(runtime, false, false);
                if owed.is_none() {
                    break;
                }
            }
            assert!(
                Instant::now() < settled,
                "the start-up did not settle in 30 s: tick {:?}, wait {owed:?}",
                runtime.tick_obligation()
            );
            thread::sleep(Duration::from_millis(5));
        }
        // What the start-up wrote; only what follows is this test's.
        let start = counters_records(directory).len();
        let counters = || counters_records(directory)[start..].to_vec();
        let producer = runtime.events.at_level_for_test(crate::events::Level::Ops);
        thread::spawn(move || {
            for _ in 0..3 {
                producer.tally("frame_written");
            }
        })
        .join()
        .unwrap();
        assert!(
            runtime.wake.take(),
            "a count made by another thread leaves the owner asleep"
        );
        let counted = Instant::now();
        runtime.turn_at(counted).unwrap();
        let wait = super::start::owner_wait(runtime, false, false);
        assert_eq!(
            wait,
            Some(counted + COUNTERS_INTERVAL),
            "the summary is owed one interval after the count"
        );
        assert!(counters().is_empty(), "written early");
        runtime.turn_at(counted + COUNTERS_INTERVAL).unwrap();
        assert_eq!(
            counters(),
            [serde_json::json!({"frame_written": "3"})],
            "the summary at its instant"
        );
        assert_eq!(
            super::start::owner_wait(runtime, false, false),
            None,
            "a written summary is still owed"
        );
        runtime.turn_at(counted + 2 * COUNTERS_INTERVAL).unwrap();
        assert_eq!(counters().len(), 1, "written twice");
        assert_eq!(
            super::start::owner_wait(runtime, false, false),
            None,
            "nothing is owed once every count is written"
        );

        // A count the owner makes on its own thread is kept in its local
        // tallies: owed as a shared count is, from the pass that follows it,
        // and written at that instant plus one interval.
        runtime.local_tallies = runtime
            .events
            .at_level_for_test(crate::events::Level::Ops)
            .local_tallies();
        let _ = runtime.wake.take();
        runtime.counted_for_test().tally("frame_written");
        runtime.counted_for_test().tally("frame_written");
        assert!(runtime.local_tallies.holds_counts(), "counted locally");
        assert!(
            runtime.wake.take(),
            "an owner's count announces itself as a shared one does"
        );
        let local = counted + 3 * COUNTERS_INTERVAL;
        runtime.turn_at(local).unwrap();
        assert_eq!(
            super::start::owner_wait(runtime, false, false),
            Some(local + COUNTERS_INTERVAL),
            "an owner's local count owes the summary one interval after it"
        );
        runtime.turn_at(local + COUNTERS_INTERVAL).unwrap();
        assert_eq!(
            counters().last(),
            Some(&serde_json::json!({"frame_written": "2"})),
            "the owner's local count at the summary's instant"
        );
        assert!(
            !runtime.local_tallies.holds_counts(),
            "taken by the summary"
        );
        runtime.turn_at(local + 2 * COUNTERS_INTERVAL).unwrap();
        assert_eq!(
            super::start::owner_wait(runtime, false, false),
            None,
            "nothing is owed once the owner's count is written"
        );
        assert_eq!(counters().len(), 2, "written twice");
    });
    UNCAPPED_IDLE.with(|uncapped| uncapped.set(previous));
    SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.set(skipped));
}

/// The single-owner wait ends at the instant computed after the pass. An
/// owner descheduled between that computation and its poll, past that
/// instant, polls without blocking: it does not wait the remainder again.
#[test]
fn a_single_owner_descheduled_before_its_poll_does_not_wait_its_remainder_again() {
    with_runtime(128, |runtime, _| {
        let pool = crate::net::reactor::Reactors::inline_for_test();
        runtime.timers.insert(
            mqttiumd_contract::ids::DeadlineToken::new(u64::MAX),
            Instant::now() + Duration::from_millis(10),
        );
        super::start::BEFORE_OWNER_POLL.with(|seam| {
            *seam.borrow_mut() = Some(Box::new(|| thread::sleep(Duration::from_millis(15))));
        });
        let before = pool.0.timed_wakes_for_test();
        let polled = super::start::owner_poll(runtime, false, false);
        super::start::BEFORE_OWNER_POLL.with(|seam| seam.borrow_mut().take());
        runtime.timers.clear();
        assert!(polled.is_ok());
        assert_eq!(
            pool.0.timed_wakes_for_test() - before,
            0,
            "the owner blocked after the instant its wait ended at"
        );
    });
}

/// Review SO8: a single-owner start that cannot install its loop never
/// announces readiness and leaves no acceptor holding the listener: the
/// address can be bound again as soon as the run returns.
#[test]
fn a_single_owner_start_that_cannot_install_its_loop_is_never_ready_and_frees_its_address() {
    let directory = Directory::new();
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open(&event_path).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn(
        directory.0.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
    )
    .unwrap();
    let address = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    super::start::INSTALL_INLINE_FAILS.with(|fails| fails.set(true));
    let result = run_inner(
        &address,
        Hooks::default(),
        &events,
        cancel,
        StoreHandle::Threaded(&mut writer),
        None,
        None,
        Limits::BOUNDED,
        0,
    );
    super::start::INSTALL_INLINE_FAILS.with(|fails| fails.set(false));
    finish_startup_writer(&mut writer);
    assert!(
        matches!(
            result,
            Err(Failure {
                code: "single_owner_unavailable",
                ..
            })
        ),
        "{result:?}"
    );
    assert!(
        TcpStream::connect_timeout(&address, Duration::from_millis(200)).is_err(),
        "an acceptor still listens after the run returned"
    );
    assert!(
        !std::fs::read_to_string(event_path)
            .unwrap()
            .lines()
            .any(
                |line| serde_json::from_str::<serde_json::Value>(line).unwrap()["kind"] == "ready"
            ),
        "readiness was announced for a run that could not serve"
    );
}

/// A run that cannot start the accept thread of each of its listeners serves
/// nobody: it is never ready, and leaves no socket of the others listening.
#[test]
fn a_run_whose_acceptor_cannot_start_is_never_ready() {
    let directory = Directory::new();
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open(&event_path).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn(
        directory.0.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
    )
    .unwrap();
    let free = [(); 2].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
    let addresses = free.each_ref().map(|socket| socket.local_addr().unwrap());
    drop(free);
    let mut endpoints = super::start::Endpoint::single(addresses[0], None);
    endpoints[0].bind.addresses.push(addresses[1]);
    super::start::ACCEPTORS_LEFT.with(|left| left.set(1));
    let result = super::start::run_inner_with(
        endpoints,
        Hooks::default(),
        &events,
        cancel,
        StoreHandle::Threaded(&mut writer),
        None,
        None,
        Limits::BOUNDED,
        0,
        &mut StopWait::for_test(&events, PATIENCE),
        Vec::new(),
        None,
        super::reload::Reload::default(),
        None,
    );
    super::start::ACCEPTORS_LEFT.with(|left| left.set(usize::MAX));
    finish_startup_writer(&mut writer);
    assert_eq!(
        result.map_err(|failure| failure.code),
        Err("acceptor_spawn")
    );
    for address in addresses {
        assert!(
            TcpStream::connect_timeout(&address, Duration::from_millis(200)).is_err(),
            "{address} still listens after the run returned"
        );
    }
    let ready = journal_file_text(&event_path)
        .lines()
        .filter(|line| line.contains("\"kind\":\"ready\""))
        .count();
    assert_eq!(ready, 0, "a run that served nobody said it was ready");
}

#[test]
fn established_typed_startup_failure_takes_precedence_over_cancellation() {
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    std::fs::write(&path, []).unwrap();
    let events = Events::open(&directory.0.join("events.jsonl")).unwrap();
    let cancel = Arc::new(AtomicBool::new(true));
    let mut writer = Writer::spawn(
        path.clone(),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
    )
    .unwrap();
    let result = run_inner(
        &"127.0.0.1:0".parse().unwrap(),
        Hooks::default(),
        &events,
        cancel,
        StoreHandle::Threaded(&mut writer),
        None,
        None,
        Limits::BOUNDED,
        0,
    );
    finish_startup_writer(&mut writer);
    assert!(
        matches!(
            result,
            Err(Failure {
                code: "store_format_unsupported",
                ..
            })
        ),
        "a typed failure already established by bootstrap must not be flattened into startup cancellation"
    );
    assert!(
        !matches!(
            mqttiumd_store_sqlite::SqliteStore::open(&path),
            Err(mqttiumd_store_sqlite::OpenError::WriterAlive)
        ),
        "even failed bootstrap releases writer authority"
    );
}

#[test]
#[cfg(feature = "test-hooks")]
fn cancellation_during_unacknowledged_registration_never_announces_ready() {
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let event_path = directory.0.join("events.jsonl");
    let hook_path = directory.0.join("hooks");
    std::fs::create_dir(&hook_path).unwrap();
    std::fs::write(hook_path.join("drop-next-close-result"), []).unwrap();
    let hooks = Hooks {
        directory: Some(hook_path),
        pause: Vec::new(),
    };
    let events = Events::open(&event_path).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer =
        Writer::spawn(path.clone(), events.clone(), hooks.clone(), cancel.clone()).unwrap();
    let (result, returned_at, cancelled_at) = thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let deadline = Instant::now() + PATIENCE;
            let mut hit = false;
            while Instant::now() < deadline {
                if journal_file_text(&event_path)
                    .contains("\"kind\":\"receipt_collection_result_dropped\"")
                {
                    hit = true;
                    break;
                }
                thread::sleep(Duration::from_millis(1));
            }
            let at = Instant::now();
            cancel.store(true, Ordering::Relaxed);
            hit.then_some(at)
        });
        let result = run_inner(
            &"127.0.0.1:0".parse().unwrap(),
            hooks,
            &events,
            cancel.clone(),
            StoreHandle::Threaded(&mut writer),
            None,
            None,
            Limits::BOUNDED,
            0,
        );
        // Taken before the writer's cleanup, which has a budget of its own.
        let returned_at = Instant::now();
        (result, returned_at, watcher.join().unwrap())
    });
    finish_startup_writer(&mut writer);
    assert!(
        cancelled_at.is_some(),
        "the actual durable empty-prefix reply must be lost before cancellation is injected"
    );
    assert!(
        returned_at.duration_since(cancelled_at.unwrap()) < Duration::from_secs(2),
        "cancellation must not wait for the ten-second owner retry or thirty-second registration budget"
    );
    assert!(matches!(
        result,
        Err(Failure {
            code: "startup_cancelled",
            read: None,
            ..
        })
    ));
    let text = std::fs::read_to_string(event_path).unwrap();
    assert!(
        !text.lines().any(
            |line| serde_json::from_str::<serde_json::Value>(line).unwrap()["kind"] == "ready"
        )
    );
    let store = mqttiumd_store_sqlite::SqliteStore::open(&path).unwrap();
    let state = mqttiumd_store_api::DurableStore::snapshot(&store).unwrap();
    assert_eq!(
        state.receipt_frontiers.len(),
        1,
        "the accepted registration remains a durable fact even though its owner acknowledgement was lost"
    );
    assert!(state.operations.is_empty() && state.sessions.is_empty());
}

/// Review finding P2: at `--event-level ops` a QoS 0 delivery a stopping
/// shard sheds is counted, not written; the count reaches the journal in
/// the last `counters` record of the run. The run is cancelled as
/// production cancels it, and the delivery is parked behind
/// `NeedCapacity` in its shard right before the shards are stopped.
#[test]
fn a_qos0_drop_counted_while_the_shards_stop_reaches_the_last_counters_record() {
    use crate::delivery_shard::ShardTest;
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Ops).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn_configured_sharded(
        path,
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        None,
        false,
        crate::writer::StorageMode::Durable,
        1,
    )
    .unwrap();
    let result = thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let deadline = Instant::now() + PATIENCE;
            while Instant::now() < deadline
                && !journal_file_text(&event_path).contains("\"kind\":\"ready\"")
            {
                thread::sleep(Duration::from_millis(2));
            }
            cancel.store(true, Ordering::Relaxed);
        });
        super::start::BEFORE_SHARD_STOP.with(|seam| {
            *seam.borrow_mut() = Some(Box::new(|pool: &mut crate::delivery_shard::ShardPool| {
                let origin = mqttiumd_contract::pubsub::LiveOrigin::Volatile {
                    publication: mqttiumd_contract::pubsub::VolatilePublicationId {
                        source: ConnectionKey {
                            session: SessionId::new(1),
                            generation: ConnectionGeneration::new(1),
                        },
                        ingress_order: 7,
                    },
                };
                pool.send_for_test(
                    0,
                    ShardTest::ParkQos0BehindNeedCapacity {
                        origin,
                        target: SessionId::new(9),
                    },
                );
            }));
        });
        let result = run_inner(
            &"127.0.0.1:0".parse().unwrap(),
            Hooks::default(),
            &events,
            cancel.clone(),
            StoreHandle::Threaded(&mut writer),
            None,
            None,
            Limits::BOUNDED,
            1,
        );
        watcher.join().unwrap();
        result
    });
    finish_startup_writer(&mut writer);
    assert!(
        result.is_ok(),
        "the cancelled run failed: {:?}",
        result.err()
    );
    let journal = std::fs::read_to_string(&event_path).unwrap();
    let dropped: u64 = journal
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|e| e["kind"] == "counters")
        .filter_map(|e| {
            e["details"]["counts"]["qos0_dropped"]
                .as_str()
                .map(|n| n.parse::<u64>().unwrap())
        })
        .sum();
    assert_eq!(
        dropped, 1,
        "the QoS 0 delivery shed while the shards stopped is missing from the counters records"
    );
}

/// Audit B4: an operator stop that lands after the serving loop read the
/// cancel flag clear lets the acceptor end first. The lane it closes is the
/// stop, not an accept failure: the run ends in order, and the next start
/// finishes its zero-expiry session.
#[test]
fn a_stop_seen_by_the_acceptor_first_still_finishes_zero_expiry_sessions() {
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let armed = Arc::new(AtomicBool::new(false));
    let injected = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn_configured_sharded(
        path.clone(),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        None,
        false,
        crate::writer::StorageMode::Durable,
        0,
    )
    .unwrap();
    let (result, client) = thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let deadline = Instant::now() + PATIENCE;
            let address = loop {
                assert!(Instant::now() < deadline, "the run never became ready");
                let ready = journal_file_text(&event_path)
                    .lines()
                    .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                    .find(|e| e["kind"] == "ready");
                if let Some(ready) = ready {
                    break ready["details"]["address"]
                        .as_str()
                        .unwrap()
                        .parse::<SocketAddr>()
                        .unwrap();
                }
                thread::sleep(Duration::from_millis(2));
            };
            let mut client = TcpStream::connect(address).unwrap();
            client.set_read_timeout(Some(PATIENCE)).unwrap();
            // MQTT 3.1.1, Clean Session: the session ends with its binding.
            let id = b"b4-zero";
            let mut body = vec![
                0,
                4,
                b'M',
                b'Q',
                b'T',
                b'T',
                4,
                0x02,
                0,
                60,
                0,
                id.len() as u8,
            ];
            body.extend_from_slice(id);
            let mut connect = vec![0x10, body.len() as u8];
            connect.extend_from_slice(&body);
            client.write_all(&connect).unwrap();
            assert_eq!(read_frame(&mut client).0, 0x20);
            armed.store(true, Ordering::Release);
            client
        });
        let seam_cancel = cancel.clone();
        let seam_armed = armed.clone();
        let seam_injected = injected.clone();
        super::start::AFTER_SERVE_CANCEL_CHECK.with(|seam| {
            *seam.borrow_mut() = Some(Box::new(
                move |acceptor: &super::start::Acceptor, address: SocketAddr| {
                    if seam_injected.load(Ordering::Relaxed) || !seam_armed.load(Ordering::Acquire)
                    {
                        return;
                    }
                    seam_injected.store(true, Ordering::Relaxed);
                    seam_cancel.store(true, Ordering::Relaxed);
                    // One connection ends the blocking accept; the acceptor
                    // reads the stop and closes its lane without sending.
                    let _ = TcpStream::connect_timeout(&address, Duration::from_millis(200));
                    let deadline = Instant::now() + PATIENCE;
                    while !acceptor.handle.is_finished() && Instant::now() < deadline {
                        thread::sleep(Duration::from_millis(1));
                    }
                    assert!(acceptor.handle.is_finished(), "the acceptor did not stop");
                },
            ));
        });
        let result = run_inner(
            &"127.0.0.1:0".parse().unwrap(),
            Hooks::default(),
            &events,
            cancel.clone(),
            StoreHandle::Threaded(&mut writer),
            None,
            None,
            Limits::BOUNDED,
            0,
        );
        super::start::AFTER_SERVE_CANCEL_CHECK.with(|seam| seam.borrow_mut().take());
        (result, watcher.join().unwrap())
    });
    finish_startup_writer(&mut writer);
    assert!(
        injected.load(Ordering::Relaxed),
        "the stop was not injected between the cancel check and the lane read"
    );
    assert!(
        result.is_ok(),
        "an operator stop seen first by the acceptor failed the run: {:?}",
        result.err()
    );
    let journal = std::fs::read_to_string(&event_path).unwrap();
    assert!(journal.contains("\"kind\":\"session_shutdown_completed\""));
    let (reopened, start) = Writer::stepped(
        path.clone(),
        events.clone(),
        Hooks::default(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(crate::session_time::SystemClock::new().unwrap()),
        None,
        true,
        crate::writer::StorageMode::Durable,
        0,
    )
    .unwrap();
    drop(start.boot().expect("the store opens again"));
    reopened.boot.recv().unwrap().unwrap();
    let durable = mqttiumd_store_sqlite::SqliteStore::inspect(&path).unwrap();
    assert!(
        durable.sessions.is_empty(),
        "the zero-expiry session survived the next start: {:?}",
        durable.sessions.keys().collect::<Vec<_>>()
    );
    drop(client);
}

/// The address a run under test announced in its `ready` record.
fn ready_address(event_path: &Path) -> SocketAddr {
    let deadline = Instant::now() + PATIENCE;
    loop {
        assert!(Instant::now() < deadline, "the run never became ready");
        let ready = journal_file_text(event_path)
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|e| e["kind"] == "ready");
        if let Some(ready) = ready {
            return ready["details"]["address"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
        }
        thread::sleep(Duration::from_millis(2));
    }
}

/// An MQTT 3.1.1 CONNECT; `clean` ends the session with its binding.
fn connect_v311(id: &[u8], clean: bool) -> Vec<u8> {
    let flags = if clean { 0x02 } else { 0x00 };
    let mut body = vec![
        0,
        4,
        b'M',
        b'Q',
        b'T',
        b'T',
        4,
        flags,
        0,
        60,
        0,
        id.len() as u8,
    ];
    body.extend_from_slice(id);
    let mut packet = vec![0x10, body.len() as u8];
    packet.extend_from_slice(&body);
    packet
}

/// A threaded run on a journal written to a file and to one sink, stopped
/// once ready; `before_stop` arms the journal's faults before the stop.
/// The run's result, whether its journal lost a record, the file's
/// records and the sink's.
fn a_stopped_run_with_a_sink(
    before_stop: impl FnOnce(&Events),
) -> (
    Result<(), Failure>,
    bool,
    Vec<serde_json::Value>,
    Vec<serde_json::Value>,
) {
    a_stopped_run_with_a_sink_after(None, before_stop)
}

/// `a_stopped_run_with_a_sink`, the run's own result replaced by `failed`
/// when one is given, as a run refused before its stop.
fn a_stopped_run_with_a_sink_after(
    failed: Option<&'static str>,
    before_stop: impl FnOnce(&Events),
) -> (
    Result<(), Failure>,
    bool,
    Vec<serde_json::Value>,
    Vec<serde_json::Value>,
) {
    let directory = Directory::new();
    let event_path = directory.0.join("events.jsonl");
    let (mut reader, out) = std::io::pipe().unwrap();
    let events = Events::open_with_sink_for_test(&event_path, Box::new(out)).unwrap();
    let reading = thread::spawn(move || {
        let mut text = String::new();
        reader.read_to_string(&mut text).unwrap();
        text
    });
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn_configured_sharded(
        directory.0.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        None,
        false,
        crate::writer::StorageMode::Durable,
        0,
    )
    .unwrap();
    let result = thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let _ = ready_address(&event_path);
            cancel.store(true, Ordering::Relaxed);
        });
        let result = run_inner(
            &"127.0.0.1:0".parse().unwrap(),
            Hooks::default(),
            &events,
            cancel.clone(),
            StoreHandle::Threaded(&mut writer),
            None,
            None,
            Limits::BOUNDED,
            0,
        );
        watcher.join().unwrap();
        result
    });
    let result = match failed {
        Some(code) => {
            let failure = Failure::plain(code);
            let _ = events.emit("startup_or_runtime_refused", failure.fields());
            Err(failure)
        }
        None => result,
    };
    before_stop(&events);
    let run = super::start::finish_threaded(&mut writer, &events, &cancel, result);
    let lost = events.lost_records();
    drop(writer);
    drop(events);
    let parse = |text: &str| -> Vec<serde_json::Value> {
        text.lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    };
    let filed = parse(&std::fs::read_to_string(&event_path).unwrap());
    let sunk = parse(&reading.join().unwrap());
    (run, lost, filed, sunk)
}

/// The refusals a destination received, in order.
fn refusal_rows(rows: &[serde_json::Value]) -> Vec<String> {
    rows.iter()
        .filter(|row| row["kind"] == "startup_or_runtime_refused")
        .map(|row| row.to_string())
        .collect()
}

/// A run refused before its stop keeps that first refusal as its result
/// whichever of its last records then fails to be written: the drop
/// announcement of the settlement, or `stopped`. Threaded store.
#[test]
fn the_first_refusal_stays_the_result_of_a_threaded_run() {
    for failing in ["events_dropped", "stopped"] {
        let (run, lost, filed, sunk) =
            a_stopped_run_with_a_sink_after(Some("bind_refused"), |events| {
                if failing == "events_dropped" {
                    events.owe_drops_at_for_test("shutdown_step", 3);
                    events.fail_next_append_for_test("events_dropped");
                } else {
                    events.fail_next_append_for_test("stopped");
                }
            });
        assert!(lost, "{failing}: the failure was not injected");
        assert_eq!(
            run.as_ref().err().map(|failure| failure.code),
            Some("bind_refused"),
            "{failing}: {:?} / {:?}",
            refusal_rows(&filed),
            refusal_rows(&sunk)
        );
    }
}

/// The same on the direct (volatile) store.
#[test]
fn the_first_refusal_stays_the_result_of_a_direct_run() {
    for failing in ["events_dropped", "stopped"] {
        let directory = Directory::new();
        let event_path = directory.0.join("events.jsonl");
        let (mut reader, out) = std::io::pipe().unwrap();
        let events = Events::open_with_sink_for_test(&event_path, Box::new(out)).unwrap();
        let reading = thread::spawn(move || {
            let mut text = String::new();
            reader.read_to_string(&mut text).unwrap();
            text
        });
        let cancel = Arc::new(AtomicBool::new(false));
        let (direct, _boot) = crate::writer::DirectWriter::open(
            &mqttiumd_store_api::progress::Progress::default(),
            directory.0.join("store.sqlite"),
            events.clone(),
            Hooks::default(),
            cancel.clone(),
            None,
            false,
            crate::writer::StorageMode::Volatile {
                snapshot_interval: None,
            },
            crate::writer::limits(crate::writer::STORED_BYTES).into(),
            crate::session_time::ClockStart::DEFAULT,
        )
        .unwrap();
        if failing == "events_dropped" {
            events.owe_drops_at_for_test("startup_or_runtime_refused", 3);
            events.fail_next_append_for_test("events_dropped");
        } else {
            events.fail_next_append_for_test("stopped");
        }
        let run = super::start::finish_direct(
            direct,
            &events,
            &cancel,
            Err(Failure::plain("bind_refused")),
            &mut StopWait::for_test(&events, PATIENCE),
        );
        assert!(
            events.lost_records(),
            "{failing}: the failure was not injected"
        );
        drop(events);
        let sunk = reading.join().unwrap();
        assert_eq!(
            run.as_ref().err().map(|failure| failure.code),
            Some("bind_refused"),
            "{failing}: {sunk}"
        );
    }
}

/// A run ends with success only if its journal lost no record: `stopped`
/// may be the first record a sink accepts after drops, and the
/// announcement of those drops must not follow it and fail unseen.
#[test]
fn a_run_succeeds_only_if_its_journal_lost_nothing_through_stopped() {
    let (run, lost, filed, sunk) = a_stopped_run_with_a_sink(|events| {
        events.owe_drops_at_for_test("stopped", 3);
        events.fail_next_write_for_test("events_dropped");
    });
    let kinds = |rows: &[serde_json::Value]| -> Vec<String> {
        rows.iter()
            .map(|row| row["kind"].as_str().unwrap().to_owned())
            .collect()
    };
    assert_eq!(run.is_ok(), !lost, "{run:?}: {:?}", kinds(&filed));
    assert!(run.is_ok(), "{run:?}: {:?}", kinds(&filed));
    assert_eq!(kinds(&filed).last().map(String::as_str), Some("stopped"));
    assert_eq!(kinds(&sunk).last().map(String::as_str), Some("stopped"));
}

/// A `stopped` the file failed to take reaches no destination: the run
/// fails, and the other destination receives its refusal instead.
#[test]
fn a_stopped_the_file_refused_reaches_no_destination() {
    let (run, _, filed, sunk) = a_stopped_run_with_a_sink(|events| {
        events.fail_next_append_for_test("stopped");
    });
    assert!(run.is_err());
    for rows in [&filed, &sunk] {
        assert!(
            rows.iter().all(|row| row["kind"] != "stopped"),
            "a clean stop was offered: {rows:?}"
        );
    }
    let last = sunk.last().unwrap();
    assert_eq!(last["kind"], "startup_or_runtime_refused", "{sunk:?}");
    assert!(last.to_string().contains("events_unavailable"), "{last}");
    // No other record was held back from the sink.
    let filed_seqs: Vec<u64> = filed
        .iter()
        .map(|row| row["seq"].as_str().unwrap().parse().unwrap())
        .collect();
    let sunk_seqs: Vec<u64> = sunk
        .iter()
        .map(|row| row["seq"].as_str().unwrap().parse().unwrap())
        .collect();
    assert_eq!(&sunk_seqs[..filed_seqs.len()], &filed_seqs[..]);
}

/// Audit B5: the writer reads a failed write of a `store_result` record as
/// a stop. Its journal then lacks the record of a real commit: the run must
/// fail, journal no clean `stopped`, and keep the committed outcome.
#[test]
fn a_lost_store_result_record_fails_the_run_and_journals_no_clean_stop() {
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn_configured_sharded(
        path.clone(),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        None,
        false,
        crate::writer::StorageMode::Durable,
        0,
    )
    .unwrap();
    let (result, (client, stopped_by_writer)) = thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let address = ready_address(&event_path);
            events.fail_next_write_for_test("store_result");
            let mut client = TcpStream::connect(address).unwrap();
            client
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            client.write_all(&connect_v311(b"b5-kept", false)).unwrap();
            let deadline = Instant::now() + PATIENCE;
            while !cancel.load(Ordering::Relaxed) && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(2));
            }
            let stopped_by_writer = cancel.load(Ordering::Relaxed);
            cancel.store(true, Ordering::Relaxed);
            (client, stopped_by_writer)
        });
        let result = run_inner(
            &"127.0.0.1:0".parse().unwrap(),
            Hooks::default(),
            &events,
            cancel.clone(),
            StoreHandle::Threaded(&mut writer),
            None,
            None,
            Limits::BOUNDED,
            0,
        );
        (result, watcher.join().unwrap())
    });
    let run = super::start::finish_threaded(&mut writer, &events, &cancel, result);
    drop(client);
    assert!(
        stopped_by_writer,
        "the failed store_result write did not stop the run"
    );
    let journal = std::fs::read_to_string(&event_path).unwrap();
    assert!(
        run.is_err(),
        "a run whose journal lost the record of a commit ended successfully"
    );
    assert!(
        !journal
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .any(|e| e["kind"] == "stopped"),
        "a clean stopped was journalled after a lost store_result"
    );
    let durable = mqttiumd_store_sqlite::SqliteStore::inspect(&path).unwrap();
    assert_eq!(
        durable.sessions.len(),
        1,
        "the committed Open of the persistent session is kept"
    );
}

/// Plays a stopped run with two real shards, the second held past its
/// shutdown deadline when `hold`; returns the result of the whole run and
/// the kinds its journal recorded.
fn two_shard_stop(hold: bool, panic_first: bool) -> (Result<(), Failure>, Vec<serde_json::Value>) {
    use crate::delivery_shard::ShardTest;
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn_configured_sharded(
        path,
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        None,
        false,
        crate::writer::StorageMode::Durable,
        2,
    )
    .unwrap();
    let (release, held) = std::sync::mpsc::channel::<()>();
    if hold {
        super::start::BEFORE_SHARD_STOP.with(|seam| {
            *seam.borrow_mut() = Some(Box::new(
                move |pool: &mut crate::delivery_shard::ShardPool| {
                    if panic_first {
                        pool.send_for_test(0, ShardTest::Panic);
                    }
                    pool.send_for_test(1, ShardTest::Pause(held));
                },
            ));
        });
    } else {
        drop(held);
    }
    let result = thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let _ = ready_address(&event_path);
            cancel.store(true, Ordering::Relaxed);
        });
        let result = run_inner(
            &"127.0.0.1:0".parse().unwrap(),
            Hooks::default(),
            &events,
            cancel.clone(),
            StoreHandle::Threaded(&mut writer),
            None,
            None,
            Limits::BOUNDED,
            2,
        );
        watcher.join().unwrap();
        result
    });
    super::start::BEFORE_SHARD_STOP.with(|seam| seam.borrow_mut().take());
    let run = super::start::finish_threaded(&mut writer, &events, &cancel, result);
    // The held shard ends once the whole run has been judged.
    drop(release);
    let journal = std::fs::read_to_string(&event_path)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .collect();
    (run, journal)
}

/// A run that fails while it serves has no clients' phase, and leaves their
/// ends uncommitted: the stop is not a clean one, although the writer does
/// all it was given. One that never served leaves nothing of the kind.
#[test]
fn a_run_that_fails_while_serving_leaves_no_stopped() {
    for serves in [true, false] {
        let directory = Directory::new();
        let event_path = directory.0.join("events.jsonl");
        let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let mut writer = Writer::spawn(
            directory.0.join("store.sqlite"),
            events.clone(),
            Hooks::default(),
            cancel.clone(),
        )
        .unwrap();
        let mut stop = StopWait::for_test(&events, PATIENCE);
        super::start::ACCEPTORS_LEFT.with(|left| left.set(usize::from(serves)));
        let result = thread::scope(|scope| {
            if serves {
                scope.spawn(|| {
                    let address = ready_address(&event_path);
                    super::start::ACCEPTOR_UNWINDS.lock().unwrap().push(address);
                    drop(TcpStream::connect(address));
                });
            }
            super::start::run_inner_with(
                super::start::Endpoint::single("127.0.0.1:0".parse().unwrap(), None),
                Hooks::default(),
                &events,
                cancel.clone(),
                StoreHandle::Threaded(&mut writer),
                None,
                None,
                Limits::BOUNDED,
                0,
                &mut stop,
                Vec::new(),
                None,
                super::reload::Reload::default(),
                None,
            )
        });
        super::start::ACCEPTORS_LEFT.with(|left| left.set(usize::MAX));
        let run =
            super::start::finish_threaded_within(&mut writer, &events, &cancel, result, &mut stop);
        let failed = if serves {
            "accept_failed"
        } else {
            "acceptor_spawn"
        };
        assert_eq!(run.map_err(|failure| failure.code), Err(failed));
        assert!(stop.store_steps() > 0, "the stop does not see the writer");
        let journal = journal_records(&directory.0);
        let steps = shutdown_steps(&journal);
        assert_eq!(steps.last().map(String::as_str), Some("writer_joined"));
        let stopped = journal.iter().any(|row| row["kind"] == "stopped");
        assert_eq!(stopped, !serves, "{failed}");
    }
}

/// The clients' phase given up, then both shards joined and the writer
/// through its four steps: the stop stays incomplete, with the code of the
/// phase, and no `stopped` is journalled.
#[test]
fn a_stop_whose_clients_were_given_up_leaves_no_clean_stopped() {
    let directory = Directory::new();
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    // The second run ended on a failure of its own before the phase was given
    // up: its code is the run's, and the stop is no cleaner for it.
    for (failure, clean) in [
        (Some("shutdown_incomplete"), false),
        (Some("accept_failed"), false),
        (None, true),
    ] {
        let mut writer = Writer::spawn_configured_sharded(
            directory.0.join("store.sqlite"),
            events.clone(),
            Hooks::default(),
            Arc::new(AtomicBool::new(false)),
            None,
            failure != Some("shutdown_incomplete"),
            crate::writer::StorageMode::Durable,
            2,
        )
        .unwrap();
        let mut stop = StopWait::for_test(&events, PATIENCE);
        if !clean {
            stop.given_up();
        }
        let result = failure.map_or(Ok(()), |code| Err(Failure::plain(code)));
        let run =
            super::start::finish_threaded_within(&mut writer, &events, &cancel, result, &mut stop);
        assert_eq!(run.err().map(|failure| failure.code), failure);
        let stopped = journal_file_text(&event_path)
            .lines()
            .filter(|line| line.contains("\"kind\":\"stopped\""))
            .count();
        assert_eq!(stopped, usize::from(clean), "{failure:?}");
    }
}

/// Audit B11: a shard that misses its shutdown deadline leaves a thread
/// behind. The writer joining afterwards does not make the stop clean: the
/// run reports an incomplete shutdown and journals no `stopped`. When both
/// shards join, the same stop is clean.
#[test]
fn a_shard_past_its_shutdown_deadline_leaves_no_clean_stopped() {
    let (run, journal) = two_shard_stop(true, false);
    assert!(
        run.is_err(),
        "a run whose shard missed its deadline ended successfully"
    );
    assert!(
        !journal.iter().any(|e| e["kind"] == "stopped"),
        "a clean stopped was journalled although a shard was not joined"
    );
    assert!(
        journal.iter().any(|e| e["kind"] == "shutdown_incomplete"),
        "the shard left behind is not reported as an incomplete shutdown"
    );
    let (run, journal) = two_shard_stop(false, false);
    assert!(run.is_ok(), "both shards joined: {:?}", run.err());
    assert!(journal.iter().any(|e| e["kind"] == "stopped"));
    assert!(!journal.iter().any(|e| e["kind"] == "shutdown_incomplete"));
}

/// Lot 14, slice 1: once the writer's lane accepted Stop, a shard left
/// running past its deadline can submit nothing more to the writer, even
/// while the writer still runs. A persistent client opened a session
/// first; the second shard is held past the deadline, the writer is held
/// on the next request it reads (`hold-ordinary`) once Stop was accepted,
/// and the held shard is released then and tries to submit. After the
/// release, the same database opens again: the accepted Open is in the
/// store and a second run on it boots and stops clean.
#[cfg(feature = "test-hooks")]
#[test]
fn a_shard_left_past_its_deadline_submits_nothing_once_the_writer_accepted_stop() {
    use crate::delivery_shard::ShardTest;
    let directory = Directory::new();
    let controls = directory.0.join("controls");
    std::fs::create_dir(&controls).unwrap();
    let path = directory.0.join("store.sqlite");
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn_configured_sharded(
        path.clone(),
        events.clone(),
        Hooks {
            directory: Some(controls.clone()),
            pause: vec![],
        },
        cancel.clone(),
        None,
        false,
        crate::writer::StorageMode::Durable,
        2,
    )
    .unwrap();
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (probe, probed) = std::sync::mpsc::sync_channel::<bool>(1);
    super::start::BEFORE_SHARD_STOP.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(
            move |pool: &mut crate::delivery_shard::ShardPool| {
                pool.send_for_test(1, ShardTest::Pause(held));
                pool.send_for_test(1, ShardTest::Probe(probe));
            },
        ));
    });
    // The store's boot is the set-up's: the run is started on a booted
    // writer, its own start-up deadline (ten seconds for the boot) not
    // spent on synced writes a busy disk stalls.
    wait_until_entered(&writer);
    let (result, client) = thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            // A client that fails ends the run as well: it would serve on.
            let _ends = CancelOnDrop(&cancel);
            let address = ready_address(&event_path);
            // The session's open is the set-up: a CONNECT the run closes
            // at its CONNECT deadline (3 s from the take of the CONNECT, the
            // open's commit included, which a busy disk stalls past it) is made
            // again; each such close must be a `connect_deadline` record.
            let deadline = Instant::now() + PATIENCE;
            let mut remade = 0;
            let client = loop {
                let mut client = TcpStream::connect(address).unwrap();
                client.set_read_timeout(Some(PATIENCE)).unwrap();
                client.write_all(&connect_v311(b"l14-kept", false)).unwrap();
                let mut connack = [0; 4];
                match client.read_exact(&mut connack) {
                    Ok(()) => {
                        assert_eq!(connack, [0x20, 2, 0, 0], "the session opened");
                        break client;
                    }
                    Err(error) => {
                        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
                        assert!(Instant::now() < deadline, "the session never opened");
                        remade += 1;
                    }
                }
            };
            let deadline_closes = journal_file_text(&event_path)
                .lines()
                .filter(|line| {
                    line.contains("\"connection_closed\"") && line.contains("\"connect_deadline\"")
                })
                .count();
            assert_eq!(remade, deadline_closes, "a CONNECT closed otherwise");
            cancel.store(true, Ordering::Relaxed);
            client
        });
        let result = run_inner(
            &"127.0.0.1:0".parse().unwrap(),
            Hooks::default(),
            &events,
            cancel.clone(),
            StoreHandle::Threaded(&mut writer),
            None,
            None,
            Limits::BOUNDED,
            2,
        );
        let client = watcher.join();
        let client = client.unwrap_or_else(|_| panic!("no client was served; the run: {result:?}"));
        (result, client)
    });
    super::start::BEFORE_SHARD_STOP.with(|seam| seam.borrow_mut().take());
    assert!(
        matches!(&result, Err(failure) if failure.code == "shard_shutdown_deadline"),
        "the second shard was held past its deadline: {result:?}"
    );
    std::fs::write(controls.join("hold-ordinary"), b"").unwrap();
    // The writer is held by the test, which releases it once it read the
    // journal and the probe: the writer's stop budget (5 s) would measure
    // those steps of the test, which a loaded disk stretches past it.
    super::start::WRITER_STOP_BUDGET.with(|budget| budget.set(Some(PATIENCE)));
    let (run, submitted) = thread::scope(|scope| {
        let (controls, event_path) = (&controls, &event_path);
        let releaser = scope.spawn(move || {
            let journal_has = |step: &str| {
                journal_file_text(event_path)
                    .lines()
                    .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                    .any(|e| e["kind"] == "shutdown_step" && e["details"]["step"] == step)
            };
            let deadline = Instant::now() + PATIENCE;
            while !(controls.join("held-ordinary").exists() && journal_has("writer_stop_accepted"))
                && Instant::now() < deadline
            {
                thread::sleep(Duration::from_millis(2));
            }
            assert!(
                controls.join("held-ordinary").exists(),
                "the writer was not held after Stop was accepted"
            );
            drop(release);
            let submitted = probed.recv_timeout(PATIENCE);
            std::fs::remove_file(controls.join("hold-ordinary")).unwrap();
            submitted
        });
        let run = super::start::finish_threaded(&mut writer, &events, &cancel, result);
        (run, releaser.join().unwrap())
    });
    super::start::WRITER_STOP_BUDGET.with(|budget| budget.set(None));
    drop(client);
    assert_eq!(
        submitted,
        Ok(false),
        "a shard submitted to the writer after its lane accepted Stop"
    );
    assert!(
        matches!(&run, Err(failure) if failure.code == "shard_shutdown_deadline"),
        "the stop of the held run: {run:?}"
    );

    // Recovery: the accepted Open is in the store, and a run on the same
    // file boots from it and stops clean.
    let durable = mqttiumd_store_sqlite::SqliteStore::inspect(&path).unwrap();
    assert_eq!(durable.sessions.len(), 1, "the accepted Open is durable");
    // The run reopens the store the held run closed (`child_spawns`).
    crate::child_spawns::settle();
    let event_path = directory.0.join("events-reopened.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn_configured_sharded(
        path.clone(),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        None,
        true,
        crate::writer::StorageMode::Durable,
        2,
    )
    .unwrap();
    wait_until_entered(&writer);
    let result = thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let _ends = CancelOnDrop(&cancel);
            let _ = ready_address(&event_path);
        });
        let result = run_inner(
            &"127.0.0.1:0".parse().unwrap(),
            Hooks::default(),
            &events,
            cancel.clone(),
            StoreHandle::Threaded(&mut writer),
            None,
            None,
            Limits::BOUNDED,
            2,
        );
        watcher.join().unwrap();
        result
    });
    let reopened = super::start::finish_threaded(&mut writer, &events, &cancel, result);
    assert!(reopened.is_ok(), "the reopened run: {reopened:?}");
    let journal: Vec<serde_json::Value> = std::fs::read_to_string(&event_path)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    assert!(journal.iter().any(|e| e["kind"] == "stopped"));
    assert_eq!(
        mqttiumd_store_sqlite::SqliteStore::inspect(&path)
            .unwrap()
            .sessions
            .len(),
        1,
        "the session survives the reopened run"
    );
}

/// The `shutdown_step` records of a journal, in their order.
fn shutdown_steps(journal: &[serde_json::Value]) -> Vec<String> {
    journal
        .iter()
        .filter(|e| e["kind"] == "shutdown_step")
        .filter_map(|e| e["details"]["step"].as_str().map(str::to_owned))
        .collect()
}

/// Lot 14, slice 1: the stop of a run journals each of its steps apart —
/// the listeners, the clients and their transports done, every shard joined, the writer's Stop requested, accepted by its lane,
/// consumed by the writer, the writer joined — and `stopped` only after
/// all of them. A shard held past its deadline is never journalled as joined,
/// although the writer goes through its own four steps.
#[test]
fn a_stop_journals_each_of_its_steps_and_never_a_held_shard_as_joined() {
    let (run, journal) = two_shard_stop(false, false);
    // `writer_stop_consumed` without `writer_joined`: the store was closing.
    assert!(
        run.is_ok(),
        "both shards joined: {:?} after {:?}",
        run.err(),
        shutdown_steps(&journal)
    );
    assert_eq!(
        shutdown_steps(&journal),
        [
            "listeners_stopped",
            "clients_closed",
            "transports_closed",
            "shards_joined",
            "writer_stop_requested",
            "writer_stop_accepted",
            "writer_stop_consumed",
            "writer_joined",
        ],
        "the steps of a clean stop"
    );
    let last_step = journal
        .iter()
        .rposition(|e| e["kind"] == "shutdown_step")
        .unwrap();
    let stopped = journal.iter().position(|e| e["kind"] == "stopped").unwrap();
    assert!(last_step < stopped, "stopped precedes a step of the stop");

    let (run, journal) = two_shard_stop(true, false);
    assert!(run.is_err());
    assert_eq!(
        shutdown_steps(&journal),
        [
            "listeners_stopped",
            "clients_closed",
            "transports_closed",
            "writer_stop_requested",
            "writer_stop_accepted",
            "writer_stop_consumed",
            "writer_joined",
        ],
        "a held shard is not joined; the writer's steps are journalled apart"
    );
    assert!(!journal.iter().any(|e| e["kind"] == "stopped"));
}

/// Audit B11, residual: a shard that failed and joined does not mask a
/// later one left past its deadline. The deadline is the outcome.
#[test]
fn a_failed_shard_does_not_mask_one_left_past_its_shutdown_deadline() {
    let (run, journal) = two_shard_stop(true, true);
    assert!(
        matches!(&run, Err(failure) if failure.code == "shard_shutdown_deadline"),
        "the shard left running is not the outcome: {run:?}"
    );
    assert!(
        !journal.iter().any(|e| e["kind"] == "stopped"),
        "a clean stopped was journalled although a shard was not joined"
    );
    assert!(journal.iter().any(|e| e["kind"] == "shutdown_incomplete"));
    // The deadline is the outcome; the joined shard's own fault is still
    // journalled, so the diagnosis is not lost (round 5).
    assert!(
        journal
            .iter()
            .any(|e| e.to_string().contains("delivery_shard_panicked")),
        "the joined shard's panic is journalled nowhere: {journal:?}"
    );
}

/// Plays a run with two shards whose second spawn fails at startup, the
/// first shard held before it registers its receipts until the whole run
/// has been judged when `hold`; returns the result and the journal.
fn second_shard_spawn_fails(hold: bool) -> (Result<(), Failure>, Vec<serde_json::Value>) {
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn_configured_sharded(
        path,
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        None,
        false,
        crate::writer::StorageMode::Durable,
        2,
    )
    .unwrap();
    let (release, held) = std::sync::mpsc::channel::<()>();
    // Released at once (the sender dropped) unless `hold`.
    let release = hold.then_some(release);
    crate::delivery_shard::STARTUP_SEAM.with(|seam| {
        *seam.borrow_mut() = Some(crate::delivery_shard::StartupSeam {
            fail_spawn_at: 1,
            hold_first: Some(held),
            hold_second: None,
            deadline_to: None,
            decided_to: None,
        });
    });
    let result = run_inner(
        &"127.0.0.1:0".parse().unwrap(),
        Hooks::default(),
        &events,
        cancel.clone(),
        StoreHandle::Threaded(&mut writer),
        None,
        None,
        Limits::BOUNDED,
        2,
    );
    crate::delivery_shard::STARTUP_SEAM.with(|seam| seam.borrow_mut().take());
    let run = super::start::finish_threaded(&mut writer, &events, &cancel, result);
    drop(release);
    let journal = std::fs::read_to_string(&event_path)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .collect();
    (run, journal)
}

/// Review 2, A1: when the spawn of the second shard fails, the first one,
/// already running, is stopped and joined like any shard at the end of the
/// run, or reported left running (`shard_deadline`); its join is never
/// inferred from the code of the startup failure.
#[test]
fn a_shard_started_before_a_failed_spawn_is_joined_or_reported_left_running() {
    let (run, journal) = second_shard_spawn_fails(true);
    assert!(
        matches!(&run, Err(failure) if failure.code == "shard_shutdown_deadline"),
        "the first shard was held past the deadline: {run:?}"
    );
    assert!(
        !shutdown_steps(&journal).contains(&"shards_joined".to_owned()),
        "a shard left running was journalled as joined: {journal:?}"
    );
    assert!(
        journal.iter().any(|e| e["kind"] == "shutdown_incomplete"
            && e["details"]["code"] == "shard_deadline"),
        "the shard left running is not reported: {journal:?}"
    );
    assert!(!journal.iter().any(|e| e["kind"] == "stopped"));
    assert!(
        journal
            .iter()
            .any(|e| e.to_string().contains("\"shard_spawn\"")),
        "the startup failure is journalled nowhere: {journal:?}"
    );

    let (run, journal) = second_shard_spawn_fails(false);
    assert!(
        matches!(&run, Err(failure) if failure.code == "shard_spawn"),
        "the first shard was joined; the startup failure is the outcome: {run:?}"
    );
    assert!(shutdown_steps(&journal).contains(&"shards_joined".to_owned()));
    assert!(!journal.iter().any(|e| e["kind"] == "shutdown_incomplete"));
}

/// Review 2, A4: at the writer's stop deadline, a writer that answers
/// Stop and ends after the coordinator's last read of its replies, and
/// before the coordinator asks whether it finished, has its queued
/// `Stopped` counted: the stop is clean, not `writer_stop_unconsumed`.
/// The writer is held on Stop (`hold-ordinary`) past a short budget and
/// released in that interval.
#[cfg(feature = "test-hooks")]
#[test]
fn a_writer_that_answers_stop_at_its_deadline_has_its_answer_counted() {
    let directory = Directory::new();
    let controls = directory.0.join("controls");
    std::fs::create_dir(&controls).unwrap();
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn_configured_sharded(
        directory.0.join("store.sqlite"),
        events.clone(),
        Hooks {
            directory: Some(controls.clone()),
            pause: vec![],
        },
        cancel.clone(),
        None,
        false,
        crate::writer::StorageMode::Durable,
        0,
    )
    .unwrap();
    let result = thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let _ = ready_address(&event_path);
            cancel.store(true, Ordering::Relaxed);
        });
        let result = run_inner(
            &"127.0.0.1:0".parse().unwrap(),
            Hooks::default(),
            &events,
            cancel.clone(),
            StoreHandle::Threaded(&mut writer),
            None,
            None,
            Limits::BOUNDED,
            0,
        );
        watcher.join().unwrap();
        result
    });
    assert!(result.is_ok(), "the run: {result:?}");
    std::fs::write(controls.join("hold-ordinary"), b"").unwrap();
    super::start::WRITER_STOP_BUDGET.with(|budget| budget.set(Some(Duration::from_millis(300))));
    let released = controls.clone();
    super::start::AT_WRITER_DEADLINE.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(move |writer: &Writer| {
            assert!(
                released.join("held-ordinary").exists(),
                "the writer was not held on Stop at its deadline"
            );
            std::fs::remove_file(released.join("hold-ordinary")).unwrap();
            let deadline = Instant::now() + PATIENCE;
            while !writer.is_finished() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(2));
            }
        }));
    });
    let run = super::start::finish_threaded(&mut writer, &events, &cancel, result);
    super::start::WRITER_STOP_BUDGET.with(|budget| budget.set(None));
    super::start::AT_WRITER_DEADLINE.with(|seam| seam.borrow_mut().take());
    let journal: Vec<serde_json::Value> = std::fs::read_to_string(&event_path)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    assert!(
        run.is_ok(),
        "the queued Stopped of a finished writer was not counted: {run:?}"
    );
    assert_eq!(
        shutdown_steps(&journal),
        [
            "listeners_stopped",
            "clients_closed",
            "transports_closed",
            "shards_joined",
            "writer_stop_requested",
            "writer_stop_accepted",
            "writer_stop_consumed",
            "writer_joined",
        ]
    );
    assert!(journal.iter().any(|e| e["kind"] == "stopped"));
    assert!(!journal.iter().any(|e| e["kind"] == "shutdown_incomplete"));
}

#[test]
fn four_blocked_ordinary_deadlines_cannot_occupy_the_collectors_reserved_reply_lane() {
    use mqttiumd_contract::receipts::RECEIPT_COLLECTION_TRIGGER;
    let closed = RECEIPT_COLLECTION_TRIGGER as u64;
    with_runtime(8, |runtime, path| {
        runtime.queue(Input::MaintainReceipts).unwrap();
        until(runtime, |r| r.owner.collection_ready());
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"deadline-lane"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        let known_open_span = runtime.owner.receipt_status().unwrap().1;
        assert_eq!(
            known_open_span, 1,
            "the confirmed Open owns one consumed receipt before publications"
        );
        for _ in known_open_span..RECEIPT_COLLECTION_TRIGGER - 1 {
            runtime.packet(generation, 0x32, publish_body(1)).unwrap();
            until(runtime, |r| {
                r.frames.values().any(|f| f.kind == FrameKind::Puback)
            });
            assert_eq!(read_frame(&mut client).0, 0x40);
            until(runtime, |r| {
                !r.frames.values().any(|f| f.kind == FrameKind::Puback)
            });
        }
        runtime.packet(generation, 0x32, publish_body(1)).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !runtime
            .owner
            .receipt_status()
            .is_some_and(|(_, span, holes)| span == RECEIPT_COLLECTION_TRIGGER && holes == 0)
            && Instant::now() < deadline
        {
            event_turn_without_scan(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime
                .owner
                .receipt_status()
                .is_some_and(|(_, s, h)| s == RECEIPT_COLLECTION_TRIGGER && h == 0)
        );
        runtime.drain_inputs().unwrap(); // submit the real closure, leave its reply unread
        assert_eq!(runtime.timers.len(), 1);
        let collector_token = runtime.timers.keys().next().unwrap();
        assert_eq!(read_frame(&mut client).0, 0x40);
        runtime.connections().unwrap();
        runtime.drain_inputs().unwrap();
        for id in 2..=5 {
            runtime.packet(generation, 0x32, publish_body(id)).unwrap();
            runtime.drain_inputs().unwrap();
        }
        let ordinary: Vec<_> = runtime
            .timers
            .keys()
            .filter(|t| *t != collector_token)
            .collect();
        assert_eq!(
            ordinary.len(),
            4,
            "four actual submitted admissions retain their own unresolved deadlines"
        );
        for order in 0..126 {
            assert!(matches!(
                runtime.owner.step(
                    Input::Packet {
                        connection: generation,
                        ingress_order: 1000 + order,
                        packet: InboundPacket::Pingreq
                    },
                    TurnGrant {
                        work_limit: WorkUnits::new(65536)
                    }
                ),
                StepOutcome::Applied { .. }
            ));
        }
        assert_eq!(runtime.owner.outbox().len(), 126);
        assert!(
            matches!(runtime.owner.step(Input::Deadline {token:ordinary[0],now:LogicalTime::new(10000)},TurnGrant {work_limit:WorkUnits::new(65536)}),StepOutcome::NeedCapacity {need,..} if need.resource==Resource::EffectSlots),
            "ordinary retries demonstrably need the two business slots reserved for maintenance"
        );
        for token in ordinary {
            runtime.timers.rearm(token, Instant::now());
        }
        runtime.due_deadlines().unwrap();
        while runtime.ordinary_room() != 0 {
            runtime.inputs.push_back(Input::WorkAvailable {
                session: SessionId::new(999),
            });
        }
        let committed_by = Instant::now() + PATIENCE;
        while !mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite"))
            .unwrap()
            .receipt_frontiers
            .values()
            .any(|f| f.through.get() == closed)
            && Instant::now() < committed_by
        {
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite"))
                .unwrap()
                .receipt_frontiers
                .values()
                .any(|f| f.through.get() == closed),
            "the precise closure must really commit before the input-pressure check"
        );
        let deadline = Instant::now() + PATIENCE;
        let mut result = Ok(());
        while !runtime
            .control_inputs
            .iter()
            .any(|i| matches!(i, Input::ReceiptsCollected { .. }))
            && Instant::now() < deadline
        {
            result = runtime.writer_results();
            if result.is_err() {
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        // The independent reader establishes the collection actually committed,
        // so a missing collector reply cannot be attributed to unvisited SQL.
        let durable =
            mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite")).unwrap();
        assert!(
            durable
                .receipt_frontiers
                .values()
                .any(|f| f.through.get() == closed)
        );
        assert!(
            result.is_ok(),
            "ordinary command deadlines cannot consume maintenance reply capacity: {:?}",
            result.err()
        );
        let reply = runtime
            .control_inputs
            .pop_front()
            .expect("actual collector reply kept its reserved input");
        assert!(matches!(reply, Input::ReceiptsCollected { .. }));
        assert!(matches!(
            runtime.owner.step(
                reply,
                TurnGrant {
                    work_limit: WorkUnits::new(65536)
                }
            ),
            StepOutcome::Applied { .. }
        ));
        assert_eq!(
            runtime.owner.receipt_status().unwrap().0.through.get(),
            closed
        );
    });
}

/// A control lane full of maintenance inputs does not keep the real
/// collector reply in the store's lane: its permit holds its room, it is
/// read beside them, and the registration then completes.
#[test]
fn a_full_maintenance_input_lane_still_reads_the_real_collector_reply() {
    with_runtime(8, |runtime, path| {
        runtime.queue(Input::MaintainReceipts).unwrap();
        runtime.drain_inputs().unwrap();
        for _ in 0..crate::writer::CONTROL_QUEUE {
            runtime.queue(Input::MaintainReceipts).unwrap();
        }
        let deadline = Instant::now() + PATIENCE;
        while mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite"))
            .unwrap()
            .receipt_frontiers
            .is_empty()
            && Instant::now() < deadline
        {
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite"))
                .unwrap()
                .receipt_frontiers
                .len(),
            1,
            "the actual registration committed while its transport reply remains pending"
        );
        // Two ordinary read markers establish transport order: even when the
        // worker was waiting on its ordinary receiver, it checks the reserved
        // request before processing marker two, and flushes the reserved reply
        // before publishing that marker's ordinary response. No elapsed-time
        // assumption establishes that the collector reached its reply channel.
        for _ in 0..2 {
            runtime
                .writer
                .threaded_mut()
                .sender
                .send(Request::Recovery(None))
                .unwrap();
        }
        for _ in 0..2 {
            assert!(matches!(
                runtime
                    .writer
                    .threaded_mut()
                    .receiver
                    .recv_timeout(PATIENCE),
                Ok(Response::Recovery(Ok(_)))
            ));
        }
        let result = runtime.writer_results();
        assert!(
            result.is_ok(),
            "a full maintenance lane must not lose the reply it reads: {:?}",
            result.err()
        );
        assert_eq!(
            runtime.control_inputs.len(),
            crate::writer::CONTROL_QUEUE + 1,
            "the collector reply is read beside the full lane"
        );
        assert!(
            runtime
                .control_inputs
                .iter()
                .any(|input| matches!(input, Input::ReceiptsCollected { .. }))
        );
        assert!(!runtime.owner.collection_ready());
        runtime.drain_inputs().unwrap();
        until(runtime, |r| r.owner.collection_ready());
    });
}

/// Capture one real reader-channel PUBACK after the normal decoder queued it,
/// retaining its complete input rather than manufacturing a target association.
fn dequeue_puback(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    client: &mut TcpStream,
    packet_id: u16,
) -> Input {
    let [high, low] = packet_id.to_be_bytes();
    client.write_all(&[0x40, 2, high, low]).unwrap();
    let deadline = Instant::now() + PATIENCE;
    loop {
        runtime.connections().unwrap();
        if let Some(index) = runtime.ack_inputs.iter().position(|input| {
            matches!(
                input,
                Input::ObservedPuback {
                    connection,
                    packet_id: observed,
                    ..
                } if connection.generation == generation && observed.get() == packet_id
            )
        }) {
            return runtime.ack_inputs.remove(index).unwrap();
        }
        if let Some(index)=runtime.inputs.iter().position(|input|matches!(input,Input::ObservedPuback {connection,packet_id:observed,..} if connection.generation==generation && observed.get()==packet_id)) {
            return runtime.inputs.remove(index).unwrap();
        }
        assert!(
            Instant::now() < deadline,
            "the real reader/decode boundary did not observe the requested PUBACK"
        );
        thread::sleep(Duration::from_millis(1));
    }
}
fn duplicate_puback_input(input: &Input) -> Input {
    match input {
        Input::ObservedPuback {
            connection,
            packet_id,
            reason,
            target,
        } => Input::ObservedPuback {
            connection: *connection,
            packet_id: *packet_id,
            reason: *reason,
            target: *target,
        },
        _ => panic!("only a real queued PUBACK observation may be copied"),
    }
}
fn until_publish_was_accepted(
    runtime: &mut Runtime<'_>,
    path: &Path,
    generation: ConnectionGeneration,
) {
    let deadline = Instant::now() + PATIENCE;
    loop {
        pump(runtime);
        let events = journal_file_text(path.join("events.jsonl"));
        if events
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .any(|event| {
                event["kind"] == "frame_queued"
                    && event["connection"]
                        .as_str()
                        .and_then(|text| text.parse::<u64>().ok())
                        == Some(generation.get())
                    && event["details"]["packet_kind"] == "PUBLISH"
            })
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the actual claim and outgoing adapter acceptance were not reached"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn a_no_target_puback_observed_before_the_first_claim_cannot_bind_to_it_later() {
    with_runtime(8, |runtime, path| {
        let (subscriber, mut receiver) = peer(runtime);
        runtime
            .connect(subscriber, connect_packet(b"no-target-subscriber"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x20);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x90);
        assert!(
            mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite"))
                .unwrap()
                .outbound
                .is_empty()
        );
        let original = dequeue_puback(runtime, subscriber, &mut receiver, 1);
        let stale_copy = duplicate_puback_input(&original);
        runtime.queue(original).unwrap();
        runtime.drain_inputs().unwrap();
        let (publisher, mut source) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"no-target-publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut source).0, 0x20);
        runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
        until_publish_was_accepted(runtime, path, subscriber);
        let (first, body) = read_frame(&mut receiver);
        assert_eq!(first, 0x32);
        assert_eq!(
            &body[3..5],
            &[0, 1],
            "the first real outgoing claim owns Packet Identifier1"
        );
        let before =
            mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite")).unwrap();
        assert_eq!(before.outbound.len(), 1);
        runtime.queue(stale_copy).unwrap();
        runtime.drain_inputs().unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        let after =
            mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite")).unwrap();
        assert_eq!(
            after.outbound, before.outbound,
            "no_target_puback_rebound: an already observed no-target PUBACK cannot acquire the later claim"
        );
        assert_eq!(after.obligations, before.obligations);
        let own_ack = dequeue_puback(runtime, subscriber, &mut receiver, 1);
        runtime.queue(own_ack).unwrap();
        runtime.drain_inputs().unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert!(
            mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite"))
                .unwrap()
                .outbound
                .is_empty()
        );
    });
}

#[test]
fn stale_puback_during_takeover_with_a_blocked_close_cannot_stop_other_connections() {
    fn until_phase(
        runtime: &mut Runtime<'_>,
        path: &Path,
        phase: &str,
        condition: impl Fn(&Runtime<'_>) -> bool,
    ) {
        let deadline = Instant::now() + PATIENCE;
        while !condition(runtime) && Instant::now() < deadline {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            condition(runtime),
            "takeover phase {phase} failed to make bounded progress: session_requests={}, inflight={:?}, inputs={:?}, deferred={:?}, control={:?}, outbox={:?}, peers={:?}, latest_events={:?}",
            runtime.session_requests.len(),
            runtime.inflight,
            runtime.inputs,
            runtime.deferred_inputs,
            runtime.control_inputs,
            runtime.owner.outbox().pending().collect::<Vec<_>>(),
            runtime
                .peers
                .iter()
                .map(|(generation, peer)| (
                    generation,
                    peer.session,
                    peer.connected,
                    peer.pending,
                    peer.closing()
                ))
                .collect::<Vec<_>>(),
            journal_file_text(path.join("events.jsonl"))
                .lines()
                .rev()
                .take(12)
                .collect::<Vec<_>>()
        );
    }

    with_runtime(128, |runtime, path| {
        let (old_generation, mut old) = peer(runtime);
        runtime
            .connect(old_generation, connect_packet(b"takeover-boundary"))
            .unwrap();
        until_phase(runtime, path, "establish old transport", |r| {
            r.session_requests.is_empty()
        });
        assert_eq!(read_frame(&mut old).0, 0x20);
        let session = runtime.sessions[b"takeover-boundary".as_slice()].id;
        let (first, mut first_client) = peer(runtime);
        runtime
            .connect(first, connect_packet(b"takeover-pressure-a"))
            .unwrap();
        until_phase(runtime, path, "establish pressure peer A", |r| {
            r.session_requests.is_empty()
        });
        assert_eq!(read_frame(&mut first_client).0, 0x20);
        let (second, mut second_client) = peer(runtime);
        runtime
            .connect(second, connect_packet(b"takeover-pressure-b"))
            .unwrap();
        until_phase(runtime, path, "establish pressure peer B", |r| {
            r.session_requests.is_empty()
        });
        assert_eq!(read_frame(&mut second_client).0, 0x20);
        let (third, mut third_client) = peer(runtime);
        runtime
            .connect(third, connect_packet(b"takeover-pressure-c"))
            .unwrap();
        until_phase(runtime, path, "establish pressure peer C", |r| {
            r.session_requests.is_empty()
        });
        assert_eq!(read_frame(&mut third_client).0, 0x20);
        for identifier in 1..=8 {
            runtime
                .packet(first, 0x32, publish_body(identifier))
                .unwrap();
            runtime.drain_inputs().unwrap();
            runtime
                .packet(second, 0x32, publish_body(identifier))
                .unwrap();
            runtime.drain_inputs().unwrap();
        }
        assert_eq!(
            runtime.inflight.len(),
            IN_FLIGHT,
            "sixteen actual submissions block the ordinary effect head until their correlated replies are collected"
        );
        runtime.packet(third, 0x32, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        let blocked_persist = runtime
            .owner
            .outbox()
            .pending()
            .next()
            .expect("the seventeenth admission waits for a real store slot")
            .id();
        assert!(matches!(
            runtime.owner.outbox().pending().next().unwrap().effect(),
            Effect::Persist { command } if matches!(command.recipe.get(), Recipe::AdmitPublication(admission) if admission.source.session == runtime.sessions[b"takeover-pressure-c".as_slice()].id)
        ));
        // Observe a real old-generation PUBACK before the takeover cut, then
        // keep a copy of the already correlated fact for a later replay.
        let observed_before = runtime.puback_observation;
        old.write_all(&[0x40, 2, 0, 1]).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.puback_observation == observed_before && Instant::now() < deadline {
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime.puback_observation > observed_before,
            "real reader reached old-generation PUBACK"
        );
        let stale = runtime
            .ack_inputs
            .iter()
            .chain(runtime.inputs.iter())
            .find_map(|input| match input {
                Input::ObservedPuback {
                    connection,
                    packet_id,
                    reason,
                    target,
                } if connection.generation == old_generation => {
                    Some((*connection, *packet_id, *reason, *target))
                }
                _ => None,
            })
            .expect("old observation is correlated before either owner input queue");
        assert_eq!(stale.0.session, session);
        assert_eq!(stale.3, None);
        let (new_generation, mut new) = peer(runtime);
        runtime
            .connect(new_generation, connect_packet(b"takeover-boundary"))
            .unwrap();
        runtime.drain_inputs().unwrap();
        assert_ne!(
            runtime.owner.connection_of(session),
            Some(new_generation),
            "new authority waits for the durable Open"
        );
        assert_eq!(
            runtime.peers[&old_generation].session,
            Some(session),
            "Peer keeps its original confirmed durable identity"
        );
        assert!(
            runtime.peers[&old_generation].closing().is_some(),
            "reserved Close reaches the old socket even behind sixteen held ordinary operations"
        );
        assert_eq!(
            read_frame(&mut old),
            (0xe0, vec![0x8e, 0]),
            "takeover control is actually written before new Open can commit"
        );
        assert!(
            runtime.lifecycle_inflight.is_empty(),
            "Open Persist is fenced until the actual old transport shutdown, not merely a queued close intent"
        );
        // Relay one actual admission reply, retaining the real worker's other
        // replies. This distinguishes takeover/control progress from global
        // quiescence while preserving the adapter's original correlations.
        let (released, receiver) = crate::wake::bounded(IN_FLIGHT * 2);
        let worker_receiver =
            std::mem::replace(&mut runtime.writer.threaded_mut().receiver, receiver);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            until_phase(
                runtime,
                path,
                "reserved Open after actual takeover shutdown",
                |r| {
                    !r.peers.contains_key(&old_generation)
                        && r.owner.connection_of(session) == Some(new_generation)
                        && r.session_requests.is_empty()
                },
            );
            assert_eq!(
                runtime.inflight.len(),
                IN_FLIGHT,
                "session lifecycle did not consume an ordinary writer slot"
            );
            assert_eq!(
                runtime.owner.outbox().pending().next().unwrap().id(),
                blocked_persist,
                "the same ordinary effect remains retained with its original identity"
            );
            until_phase(
                runtime,
                path,
                "CONNACK does not wait for the older ordinary Persist",
                |r| !r.peers[&new_generation].pending,
            );
            assert_eq!(read_frame(&mut new).0, 0x20);
            assert_eq!(
                runtime.owner.outbox().pending().next().unwrap().id(),
                blocked_persist,
                "nothing released a store slot for it"
            );
            runtime
                .queue(Input::ObservedPuback {
                    connection: stale.0,
                    packet_id: stale.1,
                    reason: stale.2,
                    target: stale.3,
                })
                .unwrap();
            runtime.drain_inputs().unwrap();
            assert_eq!(
                runtime.owner.connection_of(session),
                Some(new_generation),
                "old observed fact cannot stop or rebind the replacement"
            );

            let mut admission_released = false;
            for _ in 0..=IN_FLIGHT {
                let response = worker_receiver
                    .recv_timeout(PATIENCE)
                    .expect("the real worker completes an accepted admission");
                let admission = matches!(
                    &response,
                    Response::Store {
                        reply: StoreReply::Outcome(StoreOutcome::Committed(
                            CommitFacts::PublicationAdmitted { .. }
                        )),
                        ..
                    }
                );
                assert!(admission || matches!(&response, Response::Work { .. }));
                if let Response::Store {
                    effect, operation, ..
                } = &response
                {
                    assert_eq!(runtime.inflight.get(effect), Some(operation));
                }
                released.send(response).unwrap();
                if admission {
                    admission_released = true;
                    break;
                }
            }
            assert!(
                admission_released,
                "bounded relay must reach the first real admission reply"
            );
            until_phase(
                runtime,
                path,
                "one ordinary reply releases only the retained Persist",
                |r| !(r.owner.outbox().pending()).any(|effect| effect.id() == blocked_persist),
            );
            assert_eq!(runtime.inflight.len(), IN_FLIGHT);
            runtime.packet(new_generation, 0xc0, vec![]).unwrap();
            runtime.packet(third, 0xc0, vec![]).unwrap();
            runtime.drain_inputs().unwrap();
            assert_eq!(
                read_frame(&mut new).0,
                0xd0,
                "the replacement answers PING before the remaining store replies are released"
            );
            assert_eq!(
                read_frame(&mut third_client).0,
                0xd0,
                "an independent connection answers PING while its admission remains inflight"
            );
            assert_eq!(
                runtime.inflight.len(),
                IN_FLIGHT,
                "control progress must not depend on collecting the held store replies"
            );
        }));
        // Restore the real adapter even if an assertion panics. Afterwards,
        // require every held effect's own correlated reply to be collected;
        // each wait measures one operation's progress, not total quiescence.
        runtime.writer.threaded_mut().receiver = worker_receiver;
        if let Err(payload) = outcome {
            std::panic::resume_unwind(payload);
        }
        let pending = runtime.inflight.keys().collect::<Vec<_>>();
        for effect in pending {
            until_phase(runtime, path, "collect held correlated admission", |r| {
                !r.inflight.contains_key(&effect)
            });
        }
        assert!(runtime.inflight.is_empty());
    });
}

fn turn_without_socket_receipts(runtime: &mut Runtime<'_>) {
    runtime.writer_results().unwrap();
    runtime.drain_inputs().unwrap();
    runtime.dispatch().unwrap();
}
fn until_without_socket_receipts(
    runtime: &mut Runtime<'_>,
    condition: impl Fn(&Runtime<'_>) -> bool,
) {
    let deadline = Instant::now() + PATIENCE;
    while !condition(runtime) && Instant::now() < deadline {
        turn_without_socket_receipts(runtime);
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        condition(runtime),
        "the real durable/owner pipeline did not progress while socket receipts were deliberately unread"
    );
}

#[test]
fn observed_puback_copy_and_actual_old_callbacks_cannot_finish_a_reused_identifier() {
    with_runtime(8, |runtime, path| {
        let (subscriber, mut receiver) = peer(runtime);
        runtime
            .connect(subscriber, connect_packet(b"copy-subscriber"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x20);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x90);
        let session = runtime.sessions[b"copy-subscriber".as_slice()].id;
        let connection = ConnectionKey {
            session,
            generation: subscriber,
        };
        let identifier = OutboundPacketId::new(1).unwrap();
        let (publisher, mut source) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"copy-publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut source).0, 0x20);
        // The actual network writer completes A's bytes, then waits before it
        // can publish either WireProgress or Written. The peer can still ACK.
        runtime.peers[&subscriber].io.pause_wire_progress(true);
        runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
        until_without_socket_receipts(runtime, |r| r.ack_target(connection, identifier).is_some());
        let first_target = runtime.ack_target(connection, identifier).unwrap();
        let (first, body) = read_frame(&mut receiver);
        assert_eq!(first, 0x32);
        assert_eq!(&body[3..5], &[0, 1]);
        let original = dequeue_puback(runtime, subscriber, &mut receiver, 1);
        assert!(
            matches!(&original,Input::ObservedPuback {target:Some(target),..} if *target==first_target)
        );
        let old_observation = duplicate_puback_input(&original);
        runtime.queue(original).unwrap();
        runtime.drain_inputs().unwrap();
        let mut old_finish = None;
        let deadline = Instant::now() + PATIENCE;
        loop {
            runtime.writer_results().unwrap();
            for input in &runtime.inputs {
                if let Input::StoreResult {
                    effect,
                    operation,
                    reply:
                        reply @ StoreReply::Outcome(StoreOutcome::Committed(
                            CommitFacts::DeliveryFinished { delivery, .. },
                        )),
                } = input
                    && *delivery == first_target.delivery
                {
                    old_finish = Some((*effect, *operation, *reply));
                }
            }
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            if runtime.inflight.is_empty() && runtime.inputs.is_empty() && old_finish.is_some() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "A's exact known Finish was not applied"
            );
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime.frames.contains_key(&first_target.frame),
            "legitimate A PUBACK must finish before the local Written callback can even be collected"
        );
        assert!(
            mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite"))
                .unwrap()
                .outbound
                .is_empty()
        );
        runtime.packet(publisher, 0x32, publish_body(2)).unwrap();
        until_without_socket_receipts(runtime, |r| {
            r.ack_target(connection, identifier)
                .is_some_and(|target| target != first_target)
        });
        let second_target = runtime.ack_target(connection, identifier).unwrap();
        assert_ne!(second_target.delivery, first_target.delivery);
        assert_ne!(second_target.claim, first_target.claim);
        assert_ne!(second_target.frame, first_target.frame);
        runtime.peers[&subscriber].io.pause_wire_progress(false);
        let (first, body) = read_frame(&mut receiver);
        assert_eq!(
            first, 0x32,
            "B is a fresh occurrence, not a DUP retransmission of A"
        );
        assert_eq!(
            &body[3..5],
            &[0, 1],
            "known Finish makes the smallest free identifier reusable"
        );
        let before =
            mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite")).unwrap();
        runtime.queue(old_observation).unwrap();
        runtime.drain_inputs().unwrap();
        let (effect, operation, reply) = old_finish.unwrap();
        runtime
            .queue(Input::StoreResult {
                effect,
                operation,
                reply,
            })
            .unwrap();
        runtime.drain_inputs().unwrap();
        until_without_socket_receipts(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        let after =
            mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite")).unwrap();
        assert_eq!(
            after.outbound, before.outbound,
            "stale_puback_observation_rebound: A's already-associated copy must not finish B"
        );
        assert_eq!(after.obligations, before.obligations);
        assert_eq!(
            runtime.owner.puback_target(connection, identifier),
            Some(second_target)
        );
        // Collect A's real delayed Written callback with B already occupying1.
        runtime.connections().unwrap();
        let delayed_b=runtime.inputs.iter().position(|input|matches!(input,Input::FrameResult {effect,..} if *effect==second_target.frame)).map(|index|runtime.inputs.remove(index).unwrap());
        runtime.drain_inputs().unwrap();
        assert_eq!(
            runtime.owner.puback_target(connection, identifier),
            Some(second_target)
        );
        assert_eq!(
            mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite"))
                .unwrap()
                .outbound,
            before.outbound,
            "old socket callbacks release no new obligation or identifier"
        );
        let own_ack = dequeue_puback(runtime, subscriber, &mut receiver, 1);
        assert!(
            matches!(&own_ack,Input::ObservedPuback {target:Some(target),..} if *target==second_target)
        );
        runtime.queue(own_ack).unwrap();
        runtime.drain_inputs().unwrap();
        until_without_socket_receipts(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        if let Some(callback) = delayed_b {
            runtime.queue(callback).unwrap();
            runtime.drain_inputs().unwrap();
        }
        let final_state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&path.join("store.sqlite")).unwrap();
        assert!(
            final_state.outbound.is_empty()
                && final_state.obligations.is_empty()
                && final_state.payloads.is_empty()
        );
        assert!(runtime.awaited_acks().is_empty());
    });
}

#[test]
fn ephemeral_sessions_return_owner_cache_and_durable_capacity() {
    with_runtime(128, |runtime, directory| {
        let mut previous = 0;
        for cycle in 0..6 {
            let (generation, mut client) = peer(runtime);
            let mut connect = connect_packet(format!("ephemeral-{cycle}").as_bytes());
            connect.expiry = SessionExpiry::OnDisconnect;
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            let (kind, body) = read_frame(&mut client);
            assert_eq!(kind, 0x20);
            assert_eq!(&body[..2], &[0, 0]);
            let session = runtime.peers[&generation].session.unwrap();
            assert!(session.get() > previous, "SessionId must never recycle");
            previous = session.get();
            runtime.packet(generation, 0x32, publish_body(1)).unwrap();
            until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x40);
            runtime.packet(generation, 0xe0, vec![]).unwrap();
            until(runtime, |r| {
                let status = r.owner.session_status();
                r.sessions.is_empty()
                    && status.sessions == 0
                    && status.bindings == 0
                    && status.inbound == 0
                    && status.outgoing == 0
                    && status.retired_flights == 0
                    && !status.lifecycle_pending
                    && r.closing_facts() == 0
                    && r.lifecycle_inflight.is_empty()
                    && r.work_reads.is_empty()
                    && r.frames.is_empty()
                    && r.timers.is_empty()
            });
            let durable =
                mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                    .unwrap();
            assert!(
                durable.sessions.is_empty(),
                "terminal session history must be physically reclaimed"
            );
            assert!(durable.routes.is_empty() && durable.inbound.is_empty());
            assert!(durable.obligations.is_empty() && durable.publications.is_empty());
            assert!(runtime.owner.session_status().closed_generations <= 8);
        }
    });
}

#[test]
fn zero_expiry_reconnect_first_resumes_then_ends_the_existing_incarnation() {
    with_runtime(128, |runtime, directory| {
        let name = b"resume-then-end";
        let (old, mut old_client) = peer(runtime);
        runtime.connect(old, connect_packet(name)).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut old_client).0, 0x20);
        let original = runtime.peers[&old].session.unwrap();
        runtime
            .packet(old, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut old_client).0, 0x90);
        runtime.close(old, "test_offline").unwrap();
        runtime.drain_inputs().unwrap();
        let (current, mut client) = peer(runtime);
        let mut connect = connect_packet(name);
        connect.expiry = SessionExpiry::OnDisconnect;
        runtime.connect(current, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        let (kind, body) = read_frame(&mut client);
        assert_eq!(kind, 0x20);
        assert_eq!(&body[..2], &[1, 0]);
        assert_eq!(runtime.peers[&current].session, Some(original));
        assert_eq!(
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                .unwrap()
                .routes
                .len(),
            1,
            "expiry0 resumes existing state before its future closure"
        );
        runtime.packet(current, 0xe0, vec![]).unwrap();
        until(runtime, |r| {
            r.sessions.is_empty()
                && !r.owner.session_status().lifecycle_pending
                && r.closing_facts() == 0
        });
        let durable =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(durable.sessions.is_empty() && durable.routes.is_empty());
        let (next, mut new_client) = peer(runtime);
        runtime.connect(next, connect_packet(name)).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(&read_frame(&mut new_client).1[..2], &[0, 0]);
        assert!(runtime.peers[&next].session.unwrap().get() > original.get());
    });
}

fn relay_control_reply(runtime: &mut Runtime<'_>, response: ControlResponse) {
    let (sender, receiver) = crate::wake::bounded(crate::writer::CONTROL_QUEUE);
    let original = std::mem::replace(
        &mut runtime.writer.threaded_mut().control_receiver,
        receiver,
    );
    sender.send(response).unwrap();
    let result = runtime.writer_results();
    runtime.writer.threaded_mut().control_receiver = original;
    result.unwrap();
}

#[test]
fn a_real_duplicated_message_expiry_reply_cannot_reapply_removed_deliveries() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [77; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(100)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (subscriber, mut receiver) = peer(runtime);
        runtime
            .connect(subscriber, connect_packet(b"expiry-copy-target"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x20);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut receiver).0, 0x90);
        runtime.close(subscriber, "test_offline").unwrap();
        until(runtime, |r| r.closing_facts() == 0);

        let (publisher, mut sender) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"expiry-copy-source"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut sender).0, 0x20);
        runtime
            .packet(
                publisher,
                0x32,
                vec![0, 1, b't', 0, 1, 5, 2, 0, 0, 0, 1, b'v'],
            )
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut sender).0, 0x40);
        let path = directory.join("store.sqlite");
        let queued = mqttiumd_store_sqlite::SqliteStore::inspect(&path).unwrap();
        assert_eq!(queued.obligations.len(), 1);
        let original = *queued.obligations.keys().next().unwrap();

        clock.set(sample(1_000_000_100));
        runtime.message_expiry_scan = Instant::now() - Duration::from_millis(101);
        runtime.expire_messages().unwrap();
        let response = next_control_reply(runtime);
        let ControlResponse::MessageExpiry {
            result: Ok(sweep), ..
        } = &response
        else {
            panic!("real committed Message Expiry response");
        };
        assert_eq!(sweep.removed.len(), 1);
        assert_eq!(sweep.removed.as_slice()[0].delivery, original);
        let duplicate = response.clone();
        relay_control_reply(runtime, response);
        runtime.drain_inputs().unwrap();
        assert!(runtime.message_expiry_input.is_none());
        let expired = mqttiumd_store_sqlite::SqliteStore::inspect(&path).unwrap();
        assert!(expired.obligations.is_empty());
        assert_eq!(expired.accounts.references.get(), 0);

        runtime
            .packet(
                publisher,
                0x32,
                vec![0, 1, b't', 0, 2, 5, 2, 0, 0, 0, 30, b'w'],
            )
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut sender).0, 0x40);
        let fresh = mqttiumd_store_sqlite::SqliteStore::inspect(&path).unwrap();
        assert_eq!(fresh.obligations.len(), 1);
        assert_ne!(*fresh.obligations.keys().next().unwrap(), original);
        relay_control_reply(runtime, duplicate);
        assert!(
            runtime.message_expiry_input.is_none(),
            "duplicate_message_expiry_reply_reapplied_removed_ids"
        );
        let after = mqttiumd_store_sqlite::SqliteStore::inspect(&path).unwrap();
        assert_eq!(
            after.accounts, fresh.accounts,
            "duplicate_expiry_reply_changed_credits"
        );
        assert_eq!(after.obligations, fresh.obligations);
        assert_eq!(after.publications, fresh.publications);
        assert_eq!(after.payloads, fresh.payloads);
    });
}

#[test]
fn a_stopped_clock_cannot_reuse_a_completed_message_expiry_header() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [78; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(100)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        runtime.message_expiry_scan = Instant::now() - Duration::from_millis(101);
        runtime.expire_messages().unwrap();
        let first_header = runtime.message_expiry_request.unwrap();
        let first = next_control_reply(runtime);
        let duplicate = first.clone();
        runtime.apply_control_response(first).unwrap();
        runtime.message_expiry_scan = Instant::now() - Duration::from_millis(101);
        runtime.expire_messages().unwrap();
        assert!(
            runtime.message_expiry_request.is_none(),
            "message_expiry_header_reused_with_stopped_clock"
        );

        clock.set(sample(101));
        runtime.message_expiry_scan = Instant::now() - Duration::from_millis(101);
        runtime.expire_messages().unwrap();
        let next_header = runtime.message_expiry_request.unwrap();
        assert_ne!(next_header, first_header);
        runtime.apply_control_response(duplicate).unwrap();
        assert_eq!(
            runtime.message_expiry_request,
            Some(next_header),
            "stale_expiry_reply_retargeted_to_new_scan"
        );
        let next = next_control_reply(runtime);
        runtime.apply_control_response(next).unwrap();
        assert!(runtime.message_expiry_request.is_none());
        let events = journal_file_text(directory.join("events.jsonl"));
        assert!(
            events
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .any(|event| event["kind"] == "message_expiry_result_ignored"
                    && event["details"]["code"] == "stale_known")
        );
    });
}

#[test]
fn all_pages_of_a_real_message_expiry_scan_keep_the_first_observation() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [81; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(100)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (publisher, mut sender) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"expiry-pages"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut sender).0, 0x20);
        for suffix in b'0'..=b'4' {
            runtime
                .packet(
                    publisher,
                    0x31,
                    vec![0, 2, b't', suffix, 5, 2, 0, 0, 0, 1, b'v'],
                )
                .unwrap();
            until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        }
        let path = directory.join("store.sqlite");
        assert_eq!(
            mqttiumd_store_sqlite::SqliteStore::inspect(&path)
                .unwrap()
                .retained
                .len(),
            5
        );
        clock.set(sample(1_000_000_100));
        runtime.message_expiry_scan = Instant::now() - Duration::from_millis(101);
        runtime.expire_messages().unwrap();
        let first_header = runtime.message_expiry_request.unwrap();
        let first = next_control_reply(runtime);
        assert!(
            matches!(&first,ControlResponse::MessageExpiry{result:Ok(sweep),..} if sweep.retained_removed==4&&sweep.next.is_some())
        );
        runtime.apply_control_response(first).unwrap();
        clock.set(sample(2_000_000_100));
        runtime.expire_messages().unwrap();
        let next_header = runtime.message_expiry_request.unwrap();
        assert_eq!(
            next_header.0, first_header.0,
            "message_expiry_page_changed_frozen_time"
        );
        assert_ne!(next_header.1, first_header.1);
        let second = next_control_reply(runtime);
        assert!(
            matches!(&second,ControlResponse::MessageExpiry{result:Ok(sweep),..} if sweep.retained_removed==1)
        );
        runtime.apply_control_response(second).unwrap();
        assert!(
            mqttiumd_store_sqlite::SqliteStore::inspect(&path)
                .unwrap()
                .retained
                .is_empty()
        );
    });
}

#[cfg(feature = "test-hooks")]
#[test]
fn the_real_writer_duplicate_expiry_hook_is_applied_once() {
    use crate::session_time::testing::FakeClock;
    let controls = Directory::new();
    std::fs::write(
        controls.0.join("duplicate-next-message-expire-result"),
        b"duplicate",
    )
    .unwrap();
    let clock = Arc::new(FakeClock::new(SessionClockReading {
        domain: [82; 32],
        tick: 100,
        civil: 0,
    }));
    with_runtime_clock_hooks(
        128,
        clock,
        Hooks {
            directory: Some(controls.0.clone()),
            pause: vec![],
        },
        |runtime, directory| {
            runtime.message_expiry_scan = Instant::now() - Duration::from_millis(101);
            runtime.expire_messages().unwrap();
            let first = next_control_reply(runtime);
            let duplicate = next_control_reply(runtime);
            assert!(
                matches!((&first,&duplicate),(ControlResponse::MessageExpiry{result:Ok(a),..},ControlResponse::MessageExpiry{result:Ok(b),..}) if Arc::ptr_eq(a,b)),
                "duplicate_hook_did_not_share_the_authentic_result"
            );
            runtime.apply_control_response(first).unwrap();
            runtime.apply_control_response(duplicate).unwrap();
            assert!(runtime.message_expiry_request.is_none());
            assert!(runtime.message_expiry_input.is_none());
            let events = journal_file_text(directory.join("events.jsonl"));
            assert!(
                events
                    .lines()
                    .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                    .any(|event| event["kind"] == "message_expiry_result_duplicated")
            );
        },
    );
}

#[cfg(feature = "test-hooks")]
#[test]
fn a_lost_real_expiry_reply_retries_its_frozen_header_and_observes_empty_success() {
    use crate::session_time::testing::FakeClock;
    let controls = Directory::new();
    let drop = controls.0.join("drop-next-message-expire-result");
    std::fs::write(&drop, b"drop").unwrap();
    let sample = |tick| SessionClockReading {
        domain: [79; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(100)));
    with_runtime_clock_hooks(
        128,
        clock.clone(),
        Hooks {
            directory: Some(controls.0.clone()),
            pause: vec![],
        },
        |runtime, directory| {
            runtime.message_expiry_scan = Instant::now() - Duration::from_millis(101);
            runtime.expire_messages().unwrap();
            let frozen = runtime.message_expiry_request.unwrap();
            let unknown = next_control_reply(runtime);
            assert!(
                matches!(&unknown,ControlResponse::MessageExpiryUnknown{now,after} if (*now,*after)==frozen)
            );
            let stale_unknown = unknown.clone();
            runtime.apply_control_response(unknown).unwrap();
            assert!(runtime.message_expiry_retry);
            clock.set(sample(1_000_000_100));
            runtime.expire_messages().unwrap();
            assert_eq!(runtime.message_expiry_request, Some(frozen));
            let reply = next_control_reply(runtime);
            assert!(
                matches!(&reply,ControlResponse::MessageExpiry{now,after,result:Ok(sweep)} if (*now,*after)==frozen&&sweep.removed.is_empty())
            );
            runtime.apply_control_response(reply).unwrap();
            runtime.apply_control_response(stale_unknown).unwrap();
            assert!(runtime.message_expiry_request.is_none());
            assert!(!runtime.message_expiry_retry);
            assert_eq!(runtime.message_expiry_retry_attempts, 0);
            let events = journal_file_text(directory.join("events.jsonl"));
            let events: Vec<serde_json::Value> = events
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            let retry = events
                .iter()
                .find(|event| event["kind"] == "message_expiry_retry")
                .unwrap();
            let applied = events
                .iter()
                .find(|event| event["kind"] == "message_expiry_retry_applied")
                .expect("empty_retry_success_not_observed");
            for field in ["logical", "after"] {
                assert_eq!(
                    retry["details"][field], applied["details"][field],
                    "retry_header_changed"
                );
            }
            assert_eq!(applied["details"]["logical"], "0");
            assert_eq!(applied["details"]["after"], "");
            assert_eq!(applied["details"]["removed"], 0);
            assert!(
                events
                    .iter()
                    .any(|event| event["kind"] == "message_expiry_result_ignored"
                        && event["details"]["code"] == "stale_unknown")
            );
        },
    );
}

#[cfg(feature = "test-hooks")]
#[test]
fn repeated_real_expiry_reply_loss_stops_at_the_finite_retry_budget() {
    use crate::session_time::testing::FakeClock;
    let controls = Directory::new();
    let clock = Arc::new(FakeClock::new(SessionClockReading {
        domain: [80; 32],
        tick: 100,
        civil: 0,
    }));
    with_runtime_clock_hooks(
        128,
        clock,
        Hooks {
            directory: Some(controls.0.clone()),
            pause: vec![],
        },
        |runtime, directory| {
            runtime.message_expiry_scan = Instant::now() - Duration::from_millis(101);
            let mut frozen = None;
            for attempt in 0..=MESSAGE_EXPIRY_RETRIES {
                std::fs::write(controls.0.join("drop-next-message-expire-result"), b"drop")
                    .unwrap();
                runtime.expire_messages().unwrap();
                let header = runtime.message_expiry_request.unwrap();
                assert_eq!(*frozen.get_or_insert(header), header);
                let unknown = next_control_reply(runtime);
                assert!(
                    matches!(&unknown,ControlResponse::MessageExpiryUnknown{now,after} if (*now,*after)==header)
                );
                runtime.apply_control_response(unknown).unwrap();
                assert_eq!(runtime.message_expiry_retry_attempts, attempt);
            }
            assert_eq!(
                runtime.expire_messages().unwrap_err().code,
                "message_expiry_retry_exhausted"
            );
            let events = journal_file_text(directory.join("events.jsonl"));
            assert_eq!(
                events
                    .lines()
                    .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                    .filter(|event| event["kind"] == "message_expiry_retry")
                    .count(),
                usize::from(MESSAGE_EXPIRY_RETRIES)
            );
        },
    );
}

#[test]
fn disconnect_zero_applies_open_already_relayed_during_its_own_drain() {
    with_runtime(128, |runtime, directory| {
        let (generation, _client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"draining-end"))
            .unwrap();
        runtime.drain_inputs().unwrap();
        let response = next_control_reply(runtime);
        assert!(
            matches!(
                &response,
                ControlResponse::Lifecycle {
                    reply: StoreReply::Outcome(StoreOutcome::Committed(
                        CommitFacts::SessionLifecycle(SessionChange::Opened { .. })
                    )),
                    ..
                }
            ),
            "the writer must really commit Open"
        );
        relay_control_reply(runtime, response);
        assert!(runtime.peers[&generation].session.is_none());
        assert!(!runtime.control_inputs.is_empty());
        // No drain between the authentic reply and this DISCONNECT. Its own
        // drain installs the attachment while the transport is still present.
        runtime
            .packet(generation, 0xe0, vec![0, 5, 0x11, 0, 0, 0, 0])
            .unwrap();
        until(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.lifecycle_inflight.is_empty()
                && r.closing_facts() == 0
        });
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(
            state.sessions.is_empty(),
            "disconnect_zero_during_open_drain_retained_durable_session"
        );
        assert!(runtime.sessions.is_empty());
        assert_eq!(runtime.owner.session_status().sessions, 0);
        let (next, mut client) = peer(runtime);
        runtime
            .connect(next, connect_packet(b"draining-end"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(&read_frame(&mut client).1[..2], &[0, 0]);
    });
}

#[test]
fn disconnect_zero_before_connack_ends_the_exact_committed_infinite_open() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"early-end"))
            .unwrap();
        runtime.drain_inputs().unwrap();
        let response = next_control_reply(runtime);
        let ControlResponse::Lifecycle {
            operation,
            reply:
                StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    SessionChange::Opened {
                        session,
                        expiry: SessionExpiry::Never,
                        ..
                    },
                ))),
            ..
        } = response.clone()
        else {
            panic!("actual Open commit, not a fabricated result");
        };
        assert!(runtime.peers[&generation].pending);
        assert!(
            runtime.sessions.is_empty(),
            "unknown Open cannot announce readiness"
        );
        // The pending reader must still observe an explicit end before CONNACK.
        client
            .write_all(&[0xe0, 7, 0, 5, 0x11, 0, 0, 0, 0])
            .unwrap();
        until(runtime, |r| !r.peers.contains_key(&generation));
        assert!(
            runtime
                .session_requests
                .values()
                .any(|pending| pending.operation == Some(operation)
                    && pending
                        .close_intent
                        .is_some_and(|i| i.expiry == SessionExpiry::OnDisconnect)),
            "late exact Open result retains the observed DISCONNECT policy"
        );
        relay_control_reply(runtime, response.clone());
        runtime.drain_inputs().unwrap();
        until(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.lifecycle_inflight.is_empty()
                && r.closing_facts() == 0
        });
        assert!(
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                .unwrap()
                .sessions
                .is_empty(),
            "early_disconnect_zero_did_not_end_known_open"
        );
        let (replacement, mut next) = peer(runtime);
        runtime
            .connect(replacement, connect_packet(b"early-end"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(&read_frame(&mut next).1[..2], &[0, 0]);
        let current = runtime.peers[&replacement].session.unwrap();
        assert_ne!(current, session);
        relay_control_reply(runtime, response);
        runtime.drain_inputs().unwrap();
        assert_eq!(
            runtime.peers[&replacement].session,
            Some(current),
            "late authentic old Open response cannot rebind a reused ClientID"
        );
    });
}

#[test]
fn closing_an_ephemeral_transport_keeps_accepted_frame_facts_under_input_pressure() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        let mut connect = connect_packet(b"close-pressure");
        connect.expiry = SessionExpiry::OnDisconnect;
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        until(runtime, |r| r.frames.is_empty() && r.inputs.is_empty());
        runtime.packet(generation, 0x32, publish_body(1)).unwrap();
        until(runtime, |r| {
            r.frames
                .values()
                .any(|frame| frame.kind == FrameKind::Puback)
        });
        assert_eq!(read_frame(&mut client).0, 0x40);
        for order in 0..ORDINARY_INPUTS {
            runtime
                .queue(Input::Packet {
                    connection: generation,
                    ingress_order: 100 + order as u64,
                    packet: InboundPacket::Pingreq,
                })
                .unwrap();
        }
        assert_eq!(
            runtime.inputs.len(),
            ORDINARY_INPUTS,
            "actual configured ordinary input budget is full"
        );
        let close = runtime.close(generation, "test_input_pressure");
        assert!(
            close.is_ok(),
            "session_close_lost_accepted_frame_fact_under_input_pressure: {close:?}"
        );
        until(runtime, |r| {
            r.sessions.is_empty()
                && !r.owner.session_status().lifecycle_pending
                && r.closing_facts() == 0
                && r.frames.is_empty()
        });
        let durable =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(durable.sessions.is_empty() && durable.publications.is_empty());
    });
}

#[test]
#[cfg(feature = "test-hooks")]
fn copied_lifecycle_effect_and_actual_old_close_cannot_rebind_a_replaced_client_id() {
    with_runtime(128, |runtime, directory| {
        let hook_dir = directory.join("session-hooks");
        std::fs::create_dir(&hook_dir).unwrap();
        runtime.hooks.directory = Some(hook_dir.clone());
        std::fs::write(hook_dir.join("capture-next-session-change"), []).unwrap();
        let (old, mut old_client) = peer(runtime);
        runtime
            .connect(old, connect_packet(b"copied-lifecycle"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut old_client).0, 0x20);
        let copied = runtime
            .copied_session_change
            .as_ref()
            .expect("captured from actual SessionChanged sink effect");
        let old_sid = runtime.peers[&old].session.unwrap();
        assert_eq!(copied.connection, Some(old));
        std::fs::write(hook_dir.join("capture-next-session-close"), []).unwrap();
        runtime.close(old, "test_end_old_transport").unwrap();
        runtime.drain_inputs().unwrap();
        let close = runtime
            .copied_session_close
            .expect("captured from actual transport close");
        assert_eq!((close.session, close.generation), (old_sid, old));
        let (current, mut client) = peer(runtime);
        let mut connect = connect_packet(b"copied-lifecycle");
        connect.clean_start = true;
        runtime.connect(current, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(&read_frame(&mut client).1[..2], &[0, 0]);
        let current_sid = runtime.peers[&current].session.unwrap();
        let current_token = runtime.peers[&current].opened_by(runtime.origin());
        assert_ne!(current_sid, old_sid);
        std::fs::write(hook_dir.join("replay-session-change"), []).unwrap();
        std::fs::write(hook_dir.join("replay-session-close"), []).unwrap();
        runtime.controls().unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(
            runtime.sessions[b"copied-lifecycle".as_slice()].id,
            current_sid,
            "stale_session_change_rebound"
        );
        assert_eq!(runtime.peers[&current].session, Some(current_sid));
        assert_eq!(
            runtime.peers[&current].opened_by(runtime.origin()),
            current_token
        );
        assert_eq!(
            runtime.owner.connection_of(current_sid),
            Some(current),
            "old_close_ended_new_incarnation"
        );
        runtime.packet(current, 0xc0, vec![]).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(read_frame(&mut client).0, 0xd0);
        let text = journal_file_text(directory.join("events.jsonl"));
        for kind in [
            "session_change_copied",
            "session_change_replayed",
            "session_change_ignored",
            "session_close_copied",
            "session_close_replayed",
        ] {
            assert!(
                text.lines().any(
                    |line| serde_json::from_str::<serde_json::Value>(line).unwrap()["kind"] == kind
                ),
                "actual hook {kind} reached"
            );
        }
    });
}

#[test]
fn real_accept_reserves_both_future_close_facts_behind_a_held_lifecycle() {
    with_runtime(128, |runtime, _| {
        let mut confirmed = Vec::new();
        let mut clients = Vec::new();
        for index in 0..CONNECTIONS {
            let (generation, mut client) = peer(runtime);
            let mut connect = connect_packet(format!("close-reserve-{index}").as_bytes());
            connect.expiry = SessionExpiry::OnDisconnect;
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20);
            confirmed.push(generation);
            clients.push(client);
        }
        until(runtime, |r| {
            r.frames.is_empty() && r.inputs.is_empty() && r.work_reads.is_empty()
        });
        runtime.close(confirmed[0], "test_hold_close").unwrap();
        runtime.drain_inputs().unwrap();
        let committed = next_control_reply(runtime);
        assert!(
            matches!(
                committed,
                ControlResponse::Lifecycle {
                    reply: StoreReply::Outcome(StoreOutcome::Committed(
                        CommitFacts::SessionLifecycle(SessionChange::Closed { .. })
                    )),
                    ..
                }
            ),
            "hold an authentic committed lifecycle result"
        );
        for generation in &confirmed[1..8] {
            runtime.close(*generation, "test_closing_backlog").unwrap();
        }
        assert_eq!(runtime.closing_facts(), 14);
        let deadline = Instant::now() + PATIENCE;
        while !runtime.retiring.is_empty() && Instant::now() < deadline {
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.retiring.is_empty());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut accepted = 0;
        for _ in 0..CONNECTIONS {
            let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let (stream, _) = listener.accept().unwrap();
            if runtime
                .accept(crate::security::ListenerId(0), stream)
                .unwrap()
            {
                accepted += 1;
                clients.push(client);
            }
            assert!(
                runtime.closing_facts() + 2 * runtime.peers.len() <= CLOSING_INPUTS,
                "session_close_reservation_overcommitted: queued={} peers={} reserve={}",
                runtime.closing_facts(),
                runtime.peers.len(),
                CLOSING_INPUTS
            );
        }
        assert_eq!(
            accepted, 1,
            "new transport consumes its conservative two-fact close reservation"
        );
        let independent = confirmed[8];
        runtime.packet(independent, 0xc0, vec![]).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(
            read_frame(&mut clients[8]).0,
            0xd0,
            "independent control progresses while new acceptance is bounded"
        );
        relay_control_reply(runtime, committed);
        until(runtime, |r| {
            r.closing_facts() == 0 && !r.owner.session_status().lifecycle_pending
        });
        drop(clients);
    });
}

/// A transport the listener accepted, waiting in the acceptor's lane; the
/// client end is returned.
fn laned(lane: &std::sync::mpsc::SyncSender<start::Accepted>) -> TcpStream {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    let (socket, _) = listener.accept().unwrap();
    lane.try_send(Ok(socket)).unwrap();
    client
}

fn refusals(directory: &Path) -> usize {
    journal_file_text(directory.join("events.jsonl"))
        .lines()
        .filter(|line| {
            serde_json::from_str::<serde_json::Value>(line).unwrap()["kind"] == "connection_refused"
        })
        .count()
}

#[test]
fn a_newcomer_waits_in_the_accept_lane_for_close_credit_behind_a_held_lifecycle() {
    with_runtime(128, |runtime, directory| {
        let mut confirmed = Vec::new();
        let mut clients = Vec::new();
        for index in 0..CONNECTIONS {
            let (generation, mut client) = peer(runtime);
            let mut connect = connect_packet(format!("close-wait-{index}").as_bytes());
            connect.expiry = SessionExpiry::OnDisconnect;
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20);
            confirmed.push(generation);
            clients.push(client);
        }
        until(runtime, |r| {
            r.frames.is_empty() && r.inputs.is_empty() && r.work_reads.is_empty()
        });
        runtime.close(confirmed[0], "test_hold_close").unwrap();
        runtime.drain_inputs().unwrap();
        let committed = next_control_reply(runtime);
        assert!(
            matches!(
                committed,
                ControlResponse::Lifecycle {
                    reply: StoreReply::Outcome(StoreOutcome::Committed(
                        CommitFacts::SessionLifecycle(SessionChange::Closed { .. })
                    )),
                    ..
                }
            ),
            "hold an authentic committed lifecycle result"
        );
        for generation in &confirmed[1..8] {
            runtime.close(*generation, "test_closing_backlog").unwrap();
        }
        assert_eq!(runtime.closing_facts(), 14);
        let deadline = Instant::now() + PATIENCE;
        while !runtime.retiring.is_empty() && Instant::now() < deadline {
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.retiring.is_empty());
        // Eight live peers and fourteen queued facts leave the close credit
        // of exactly one more transport; the hard limit leaves eight.
        let (lane, accepted) = std::sync::mpsc::sync_channel(4);
        let acceptor = super::start::Acceptor::from_lane(accepted);
        let cancel = AtomicBool::new(false);
        let first = laned(&lane);
        let mut waiting = laned(&lane);
        let drained =
            super::start::accept_some(runtime, std::slice::from_ref(&acceptor), &cancel).unwrap();
        assert_eq!(
            runtime.peers.len(),
            9,
            "the first newcomer takes the credit"
        );
        assert_eq!(
            refusals(directory),
            0,
            "transient_close_credit_pressure_refused_a_newcomer"
        );
        assert_eq!(
            drained,
            Some(true),
            "a transport waiting for close credit does not keep the loop busy"
        );
        assert!(runtime.closing_facts() + 2 * runtime.peers.len() <= CLOSING_INPUTS);
        assert!(runtime.accept_waits_for_close_credit());
        let independent = confirmed[8];
        runtime.packet(independent, 0xc0, vec![]).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(
            read_frame(&mut clients[8]).0,
            0xd0,
            "independent control progresses while the newcomer waits"
        );
        relay_control_reply(runtime, committed);
        until(runtime, |r| {
            r.closing_facts() == 0 && !r.owner.session_status().lifecycle_pending
        });
        // What the serving loops read after the pass that returned it.
        assert!(
            !runtime.accept_waits_for_close_credit(),
            "the consumed facts return the credit"
        );
        let _ =
            super::start::accept_some(runtime, std::slice::from_ref(&acceptor), &cancel).unwrap();
        assert_eq!(runtime.peers.len(), 10, "the returned credit admits it");
        let newcomer = runtime.generation;
        runtime
            .connect(newcomer, connect_packet(b"close-wait-newcomer"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(
            read_frame(&mut waiting).0,
            0x20,
            "CONNACK on the socket that waited"
        );
        assert_eq!(refusals(directory), 0);
        drop((first, clients));
    });
}

#[test]
fn a_departed_peer_keeps_its_close_credit_until_its_late_open_commit() {
    with_runtime(128, |runtime, directory| {
        let mut live = Vec::new();
        let mut clients = Vec::new();
        for index in 0..CONNECTIONS - 1 {
            let (generation, mut client) = peer(runtime);
            let mut connect = connect_packet(format!("late-credit-{index}").as_bytes());
            connect.expiry = SessionExpiry::OnDisconnect;
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20);
            live.push(generation);
            clients.push(client);
        }
        until(runtime, |r| {
            r.frames.is_empty() && r.inputs.is_empty() && r.work_reads.is_empty()
        });
        let (departed, client) = peer(runtime);
        let mut connect = connect_packet(b"late-credit-departed");
        connect.expiry = SessionExpiry::OnDisconnect;
        runtime.connect(departed, connect).unwrap();
        runtime.drain_inputs().unwrap();
        let opened = next_control_reply(runtime);
        assert!(
            matches!(
                opened,
                ControlResponse::Lifecycle {
                    reply: StoreReply::Outcome(StoreOutcome::Committed(
                        CommitFacts::SessionLifecycle(SessionChange::Opened { .. })
                    )),
                    ..
                }
            ),
            "hold an authentic committed Open"
        );
        drop(client);
        until(runtime, |r| {
            !r.peers.contains_key(&departed) && r.closing_facts() == 0
        });
        let deadline = Instant::now() + PATIENCE;
        while !runtime.retiring.is_empty() && Instant::now() < deadline {
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.retiring.is_empty());
        assert!(
            runtime
                .session_requests
                .values()
                .any(|pending| pending.connection == departed && pending.operation.is_some()),
            "the departed peer's Open is still outstanding"
        );
        // Fifteen live peers hold thirty places; the late commit owes two.
        let (lane, accepted) = std::sync::mpsc::sync_channel(4);
        let acceptor = super::start::Acceptor::from_lane(accepted);
        let cancel = AtomicBool::new(false);
        let mut newcomer = laned(&lane);
        let _ =
            super::start::accept_some(runtime, std::slice::from_ref(&acceptor), &cancel).unwrap();
        assert_eq!(refusals(directory), 0, "close_credit_refused_a_newcomer");
        // A newcomer the runtime took establishes its session: its close
        // then owes both of its facts.
        if runtime.peers.len() == CONNECTIONS {
            let admitted = runtime.generation;
            let mut connect = connect_packet(b"late-credit-newcomer");
            connect.expiry = SessionExpiry::OnDisconnect;
            runtime.connect(admitted, connect).unwrap();
            until(runtime, |r| r.peers[&admitted].session.is_some());
            assert_eq!(read_frame(&mut newcomer).0, 0x20);
        }
        relay_control_reply(runtime, opened);
        runtime.drain_inputs().unwrap();
        assert!(
            !runtime
                .session_requests
                .values()
                .any(|p| p.connection == departed)
        );
        let peers: Vec<_> = runtime.peers.keys().copied().collect();
        for generation in peers {
            let closed = runtime.close(generation, "test_close_after_late_open");
            assert!(
                closed.is_ok(),
                "late_open_commit_overflowed_the_closing_lane: {closed:?} queued={}",
                runtime.closing_facts()
            );
        }
        assert!(runtime.closing_facts() <= CLOSING_INPUTS);
        until(runtime, |r| {
            r.closing_facts() == 0 && !r.owner.session_status().lifecycle_pending
        });
        let _ =
            super::start::accept_some(runtime, std::slice::from_ref(&acceptor), &cancel).unwrap();
        assert_eq!(runtime.peers.len(), 1, "the returned credit admits it");
        let admitted = runtime.generation;
        runtime
            .connect(admitted, connect_packet(b"late-credit-newcomer"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut newcomer).0, 0x20);
        assert_eq!(refusals(directory), 0);
        drop(clients);
    });
}

#[test]
fn accepted_frames_reserve_their_terminal_fact_before_reactor_backpressure() {
    with_runtime(128, |runtime, _| {
        let mut generations = Vec::new();
        let mut clients = Vec::new();
        for index in 0..CONNECTIONS {
            let (generation, mut client) = peer(runtime);
            runtime
                .connect(
                    generation,
                    connect_packet(format!("frame-reserve-{index}").as_bytes()),
                )
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20);
            generations.push(generation);
            clients.push(client);
        }
        until(runtime, |r| {
            r.frames.is_empty() && r.inputs.is_empty() && r.work_reads.is_empty()
        });
        let mut retained = false;
        // Drive the configured reservation to saturation, with the fact
        // reserved for each accepted frame.
        for _ in 0..(2 * TERMINAL_INPUTS / CONNECTIONS + 2) {
            for generation in &generations {
                for _ in 0..3 {
                    runtime.packet(*generation, 0xc0, vec![]).unwrap();
                }
            }
            runtime.drain_inputs().unwrap();
            assert!(
                runtime.terminal_inputs.len() + runtime.frames.len() <= TERMINAL_INPUTS,
                "terminal_fact_reservation_overcommitted: facts={} accepted_frames={} reserve={}",
                runtime.terminal_inputs.len(),
                runtime.frames.len(),
                TERMINAL_INPUTS
            );
            if runtime.owner.outbox().pending().any(|effect| {
                matches!(
                    effect.effect(),
                    Effect::EmitFrame {
                        frame: OutboundFrame::Pingresp,
                        ..
                    }
                )
            }) {
                retained = true;
                break;
            }
            let deadline = Instant::now() + PATIENCE;
            while !runtime.frames.is_empty() && Instant::now() < deadline {
                runtime.connections().unwrap();
                thread::sleep(Duration::from_millis(1));
            }
            assert!(
                runtime.frames.is_empty(),
                "every prior frame had an actual local write completion before the next pass"
            );
        }
        assert!(
            retained,
            "finite genuine PING traffic reached the terminal reservation, retaining effects in the owner"
        );
        // These socket receipts are already in the reactor. Each synchronous
        // pass must apply some of them, irrespective of the OS scheduling
        // the remaining writes. The initial queue length bounds this loop.
        while !runtime.terminal_inputs.is_empty() {
            let before = runtime.terminal_inputs.len();
            runtime.drain_inputs().unwrap();
            assert!(
                runtime.terminal_inputs.len() < before,
                "the reactor must drain queued PINGRESP write receipts"
            );
        }
        until(runtime, |r| {
            r.inputs.is_empty()
                && r.terminal_inputs.is_empty()
                && r.frames.is_empty()
                && r.owner.outbox().is_empty()
        });
        assert_eq!(
            runtime.peers.len(),
            CONNECTIONS,
            "bounded write-fact backpressure did not close independent peers"
        );
        drop(clients);
    });
}

/// The stop leaves the session of zero expiry as a crash would, and the
/// next start finishes it, with its subscription; the persistent one stays.
#[test]
fn graceful_shutdown_finishes_zero_sessions_and_preserves_persistent_state() {
    let directory = Directory::new();
    let clock = || TestWriter::Single(Arc::new(crate::session_time::SystemClock::new().unwrap()));
    let stored = |directory: &Path| {
        mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap()
    };
    let mut kept = None;
    with_runtime_at(
        &directory.0,
        128,
        128,
        clock(),
        Hooks::default(),
        |runtime, directory| {
            let mut opened = Vec::new();
            for (client, expiry) in [
                (&b"shutdown-zero"[..], SessionExpiry::OnDisconnect),
                (b"shutdown-persistent", SessionExpiry::Never),
            ] {
                let (generation, mut stream) = peer(runtime);
                let mut connect = connect_packet(client);
                connect.expiry = expiry;
                runtime.connect(generation, connect).unwrap();
                until(runtime, |r| r.session_requests.is_empty());
                assert_eq!(read_frame(&mut stream).0, 0x20);
                runtime
                    .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
                    .unwrap();
                until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
                assert_eq!(read_frame(&mut stream).0, 0x90);
                opened.push((runtime.peers[&generation].session.unwrap(), stream));
            }
            let sessions = opened.iter().map(|(id, _)| *id).collect::<Vec<_>>();
            runtime.shutdown_within(PATIENCE).unwrap();
            assert_eq!(
                stored(directory)
                    .sessions
                    .keys()
                    .copied()
                    .collect::<Vec<_>>(),
                sessions,
                "the stop commits no end the next start finds by itself"
            );
            assert!(runtime.peers.is_empty());
            assert_eq!(runtime.owner.session_status().bindings, 0);
            for (_, mut stream) in opened {
                assert_eq!(stream.read(&mut [0]).unwrap(), 0);
            }
            kept = Some(sessions[1]);
        },
    );
    with_runtime_at(
        &directory.0,
        128,
        128,
        clock(),
        Hooks::default(),
        |runtime, directory| {
            let store = stored(directory);
            assert_eq!(
                store.sessions.keys().copied().collect::<Vec<_>>(),
                [kept.unwrap()],
                "the next start must finish the zero session before it serves"
            );
            assert_eq!(
                store.routes.len(),
                1,
                "persistent responsibilities survive graceful shutdown"
            );
            assert_eq!(runtime.sessions.len(), 1);
        },
    );
}

#[test]
fn bounded_shutdown_reports_an_authentic_unknown_open_without_fabricating_rejection() {
    with_runtime(128, |runtime, directory| {
        let (generation, _client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"shutdown-unknown"))
            .unwrap();
        runtime.drain_inputs().unwrap();
        let actual = next_control_reply(runtime);
        let ControlResponse::Lifecycle {
            operation,
            reply:
                StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    SessionChange::Opened { session, .. },
                ))),
            ..
        } = actual.clone()
        else {
            panic!("actual committed Open result");
        };
        let start = Instant::now();
        let stopped = runtime.shutdown_within(Duration::from_millis(30));
        assert!(matches!(stopped,Err(ref failure) if failure.code=="shutdown_incomplete"));
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "shutdown must retain a finite budget"
        );
        assert_eq!(
            runtime.owner.lifecycle_dispatch().map(|(op, _)| op),
            Some(operation),
            "unknown lifecycle keeps its exact operation identity"
        );
        assert!(
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                .unwrap()
                .sessions
                .contains_key(&session),
            "unknown result is not proof the committed session is absent"
        );
        let text = journal_file_text(directory.join("events.jsonl"));
        assert!(text.lines().any(|line| {
            let event: serde_json::Value = serde_json::from_str(line).unwrap();
            event["kind"] == "shutdown_incomplete"
                && event["details"]["code"] == "pending_or_unknown"
        }));
        relay_control_reply(runtime, actual);
        runtime.drain_inputs().unwrap();
        assert_eq!(
            runtime.owner.session_status().bindings,
            0,
            "late result may establish durability, never a ghost transport"
        );
    });
}

#[test]
#[cfg(feature = "test-hooks")]
fn an_actual_held_work_page_cannot_repopulate_a_retired_session_cache() {
    with_runtime(128, |runtime, directory| {
        let hooks = directory.join("held-page-hooks");
        std::fs::create_dir(&hooks).unwrap();
        runtime.hooks.directory = Some(hooks.clone());
        let (old, mut subscriber) = peer(runtime);
        runtime
            .connect(old, connect_packet(b"old-page-target"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut subscriber).0, 0x20);
        runtime
            .packet(old, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| {
            r.inputs.is_empty() && r.inflight.is_empty() && r.work_reads.is_empty()
        });
        assert_eq!(read_frame(&mut subscriber).0, 0x90);
        let old_sid = runtime.peers[&old].session.unwrap();
        std::fs::write(hooks.join("hold-work-pages"), []).unwrap();
        let (source, mut publisher) = peer(runtime);
        runtime
            .connect(source, connect_packet(b"old-page-source"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut publisher).0, 0x20);
        runtime.packet(source, 0x32, publish_body(1)).unwrap();
        until(runtime, |r| {
            r.deferred_work.iter().any(|response| matches!(response,Response::Work { session,result:Ok(page),.. } if *session==old_sid&&!page.items.is_empty()))
        });
        assert_eq!(read_frame(&mut publisher).0, 0x40);
        let before =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(before.obligations.len(), 1);
        assert!(
            before.outbound.is_empty(),
            "actual useful page was held before any claim"
        );
        runtime
            .packet(old, 0xe0, vec![0, 5, 0x11, 0, 0, 0, 0])
            .unwrap();
        until(runtime, |r| {
            !r.sessions.contains_key(b"old-page-target".as_slice())
                && !r.owner.session_status().lifecycle_pending
        });
        let (current, mut current_client) = peer(runtime);
        let mut connect = connect_packet(b"old-page-target");
        connect.clean_start = true;
        runtime.connect(current, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(&read_frame(&mut current_client).1[..2], &[0, 0]);
        let current_sid = runtime.peers[&current].session.unwrap();
        assert_ne!(current_sid, old_sid);
        std::fs::remove_file(hooks.join("hold-work-pages")).unwrap();
        runtime.controls().unwrap();
        runtime.drain_inputs().unwrap();
        assert!(
            runtime
                .work_cache
                .values()
                .all(|item| item.target != old_sid),
            "retired_work_page_repopulated_cache"
        );
        assert!(
            runtime
                .work_reads
                .values()
                .all(|session| *session != old_sid),
            "the real accepted read correlation is consumed exactly once"
        );
        assert_eq!(runtime.owner.connection_of(current_sid), Some(current));
        runtime.packet(current, 0xc0, vec![]).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(read_frame(&mut current_client).0, 0xd0);
    });
}

#[test]
fn finite_expiry_uses_exact_clock_boundary_and_never_expires_an_active_transport() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [42; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(100)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        let mut connect = connect_packet(b"finite-boundary");
        connect.expiry = SessionExpiry::After(1);
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(&read_frame(&mut client).1[..2], &[0, 0]);
        clock.set(sample(2_000_000_100));
        runtime.expire_sessions().unwrap();
        assert!(runtime.expiry_timers.is_empty(), "active_session_expired");
        runtime.close(generation, "test_lost").unwrap();
        until(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.closing_facts() == 0
                && r.lifecycle_inflight.is_empty()
        });
        let timer = runtime.expiry_timers.values().next().unwrap();
        assert_eq!(timer.detached.deadline, Some(3_000_000_000));
        clock.set(sample(3_000_000_099));
        runtime.expire_sessions().unwrap();
        assert!(
            runtime.lifecycle.expiries_waiting() == 0,
            "expiry_before_deadline"
        );
        clock.set(sample(3_000_000_100));
        runtime.expire_sessions().unwrap();
        until(runtime, |r| {
            r.sessions.is_empty() && r.lifecycle_inflight.is_empty()
        });
        assert!(runtime.expiry_timers.is_empty());
        assert!(
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                .unwrap()
                .sessions
                .is_empty()
        );
    });
}

#[test]
fn due_connect_cannot_resume_while_the_expiration_timer_is_deliberately_unpolled() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [43; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (old, mut old_client) = peer(runtime);
        let mut connect = connect_packet(b"late-connect");
        connect.expiry = SessionExpiry::After(1);
        runtime.connect(old, connect.clone()).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        read_frame(&mut old_client);
        let original = runtime.peers[&old].session.unwrap();
        runtime.close(old, "test_lost").unwrap();
        until(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.closing_facts() == 0
                && r.lifecycle_inflight.is_empty()
        });
        assert_eq!(runtime.expiry_timers.len(), 1);
        clock.set(sample(1_000_000_000));
        let (current, mut client) = peer(runtime);
        runtime.connect(current, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(
            &read_frame(&mut client).1[..2],
            &[0, 0],
            "late_open_resumed_without_timer"
        );
        assert_ne!(runtime.peers[&current].session, Some(original));
        assert!(runtime.expiry_timers.is_empty());
    });
}

#[test]
fn expired_session_replacement_waits_for_pending_route_admission() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [44; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (sub, mut sub_client) = peer(runtime);
        let mut sub_connect = connect_packet(b"expired-sub");
        sub_connect.clean_start = false;
        sub_connect.expiry = SessionExpiry::After(1);
        runtime.connect(sub, sub_connect.clone()).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut sub_client).0, 0x20);
        let original = runtime.peers[&sub].session.unwrap();

        // Subscribe to topic "t" at QoS 1 so admissions depend on this session's route.
        runtime
            .packet(sub, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut sub_client).0, 0x90);

        // Detach the subscriber so it has an expiry deadline at 1_000_000_000.
        runtime.close(sub, "test_lost").unwrap();
        until(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.closing_facts() == 0
                && r.lifecycle_inflight.is_empty()
        });
        assert_eq!(runtime.expiry_timers.len(), 1);

        // Connect a publisher and submit an admission against route "t",
        // leaving its store result unread so the admission stays pending.
        let (publisher, mut pub_client) = peer(runtime);
        runtime
            .connect(publisher, connect_packet(b"expired-pub"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut pub_client).0, 0x20);

        runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(
            runtime.inflight_route_ops.len(),
            1,
            "admission against route must be pending"
        );

        // Advance the clock to the subscriber's expiry deadline and reconnect with
        // clean_start: false. Service only the control-channel preflight (WillBarrier /
        // clock checkpoint) while keeping the admission reply unread on the ordinary
        // writer channel. The store will replace the expired session and remove its
        // routes, so this persistence request MUST wait for the pending admission.
        clock.set(sample(1_000_000_000));
        let (sub2, mut sub2_client) = peer(runtime);
        runtime.connect(sub2, sub_connect).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !runtime.owner.session_status().lifecycle_pending && Instant::now() < deadline {
            if let Ok(response) = runtime
                .writer
                .threaded_mut()
                .control_receiver
                .recv_timeout(Duration::from_millis(20))
            {
                runtime.apply_control_response(response).unwrap();
            }
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
        }
        assert_eq!(
            runtime.inflight_route_ops.len(),
            1,
            "admission against route must still be pending"
        );
        assert!(
            runtime.owner.session_status().lifecycle_pending,
            "replacement open must be queued in owner"
        );
        assert!(
            runtime.lifecycle_inflight.is_empty(),
            "expired-session replacement with clean_start=false must wait for pending route admission"
        );

        // Once the admission result is drained, the replacement proceeds and completes.
        until(runtime, |r| {
            r.session_requests.is_empty()
                && r.inflight.is_empty()
                && r.lifecycle_inflight.is_empty()
                && r.inputs.is_empty()
        });
        assert_eq!(read_frame(&mut pub_client).0, 0x40);
        let (kind, body) = read_frame(&mut sub2_client);
        assert_eq!(kind, 0x20);
        assert_eq!(&body[..2], &[0, 0], "expired session must be replaced");
        assert_ne!(runtime.peers[&sub2].session, Some(original));
    });
}

#[test]
fn batch_session_change_bookkeeping_stays_bounded_by_flight_window() {
    with_runtime(128, |runtime, directory| {
        // The held CONNECT stays unanswered while 22 others commit, one
        // durable commit each: on a slow disk that outlasts the 3 s CONNECT
        // deadline, which would close it. Its time is not what is tested:
        // the runtime's clock stands still.
        let _clock = crate::mono::Frozen::at(crate::mono::now());
        // 1) Start one session opening and hold its lifecycle reply unread so
        //    the owner keeps 1 unresolved lifecycle flight throughout the test.
        let (held_gen, mut held_client) = peer(runtime);
        let mut held_connect = connect_packet(b"held-open-0");
        held_connect.clean_start = true;
        held_connect.expiry = SessionExpiry::Never;
        runtime.connect(held_gen, held_connect).unwrap();
        let held_reply = next_control_reply(runtime);
        let ControlResponse::Lifecycle {
            operation: held_op, ..
        } = &held_reply
        else {
            panic!("expected Lifecycle response for held client");
        };
        let held_op = *held_op;
        assert_eq!(runtime.owner.lifecycle_count(), 1);

        // 2) Complete more than LIFECYCLE_IN_FLIGHT (16) successive distinct-client
        //    openings while `held_op` remains unresolved.
        let mut completed_sample: Option<AppliedSessionChange> = None;
        let mut clients = Vec::new();
        for idx in 1..=(LIFECYCLE_IN_FLIGHT + 6) {
            let (gen_i, mut sock_i) = peer(runtime);
            let name = format!("batch-open-{idx}");
            let mut pkt = connect_packet(name.as_bytes());
            pkt.clean_start = true;
            pkt.expiry = SessionExpiry::Never;
            runtime.connect(gen_i, pkt).unwrap();
            let reply = next_control_reply(runtime);
            let ControlResponse::Lifecycle {
                operation: op_i,
                reply: ref store_reply,
                ..
            } = reply
            else {
                panic!("expected Lifecycle reply for client {idx}");
            };
            let sample_change = match store_reply {
                StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    change,
                ))) => Some(*change),
                _ => None,
            };
            runtime.apply_control_response(reply).unwrap();
            runtime.connections().unwrap();
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            assert!(
                runtime.peers[&gen_i].connected,
                "client {idx} not connected; inputs={} control={} outbox={} batch_len={} last={:?}",
                runtime.inputs.len(),
                runtime.control_inputs.len(),
                runtime.owner.outbox().len(),
                runtime.batch_session_changes.len(),
                runtime.last_session_change,
            );
            assert_eq!(served_frame(runtime, &mut sock_i).0, 0x20);
            assert_eq!(
                runtime.owner.lifecycle_count(),
                1,
                "held opening must still be unresolved after client {idx}"
            );
            assert!(
                runtime.batch_session_changes.len() <= LIFECYCLE_IN_FLIGHT,
                "batch_session_changes grew to {} (> LIFECYCLE_IN_FLIGHT={}) at client {idx}",
                runtime.batch_session_changes.len(),
                LIFECYCLE_IN_FLIGHT
            );
            if idx == 1 {
                completed_sample = Some(AppliedSessionChange {
                    operation: op_i,
                    connection: Some(gen_i),
                    client_id: SharedBytes::copy_from(name.as_bytes(), BOUNDS.max_client_id)
                        .unwrap(),
                    change: sample_change.expect("committed SessionChange for client 1"),
                });
            }
            clients.push(sock_i);
        }

        // 3) Replaying an earlier completed change while the held flight is still
        //    unresolved MUST still be ignored as stale.
        let read_events = || -> Vec<serde_json::Value> {
            journal_file_text(directory.join("events.jsonl"))
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .collect()
        };
        let sample = completed_sample.expect("recorded completed change");
        let events_before = read_events().len();
        runtime.session_changed(sample.clone()).unwrap();
        let all_events = read_events();
        let new_events = &all_events[events_before..];
        assert!(
            new_events.iter().any(|e| {
                e["kind"] == "session_change_ignored"
                    && e["details"]["code"] == "stale_lifecycle_result"
            }),
            "replayed completed session change must be ignored: {new_events:?}"
        );

        // 4) Resolving the held opening must still succeed (not treated as stale),
        //    and replaying it afterwards must be ignored.
        let held_change = match &held_reply {
            ControlResponse::Lifecycle {
                reply:
                    StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(c))),
                ..
            } => *c,
            _ => panic!("expected committed SessionChange for held client"),
        };
        runtime.apply_control_response(held_reply).unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty()
                && r.lifecycle_inflight.is_empty()
                && r.owner.lifecycle_count() == 0
                && r.owner.outbox().is_empty()
        });
        assert_eq!(read_frame(&mut held_client).0, 0x20);
        assert!(runtime.peers[&held_gen].connected);
        assert!(runtime.batch_session_changes.is_empty());

        let events_before_held_replay = read_events().len();
        runtime
            .session_changed(AppliedSessionChange {
                operation: held_op,
                connection: Some(held_gen),
                client_id: SharedBytes::copy_from(b"held-open-0", BOUNDS.max_client_id).unwrap(),
                change: held_change,
            })
            .unwrap();
        let all_after = read_events();
        let held_replay_events = &all_after[events_before_held_replay..];
        assert!(
            held_replay_events.iter().any(|e| {
                e["kind"] == "session_change_ignored"
                    && e["details"]["code"] == "stale_lifecycle_result"
            }),
            "replayed held session change must be ignored after completion: {held_replay_events:?}"
        );
        drop(clients);
    });
}

#[test]
fn out_of_order_undispatched_session_changes_are_both_applied_not_marked_stale() {
    with_runtime(128, |runtime, directory| {
        let mut clients = Vec::new();
        let mut gens = Vec::new();
        for name in [b"r2-a".as_slice(), b"r2-b", b"r2-c"] {
            let (gen_i, sock_i) = peer(runtime);
            let mut pkt = connect_packet(name);
            pkt.clean_start = true;
            pkt.expiry = SessionExpiry::Never;
            runtime.connect(gen_i, pkt).unwrap();
            gens.push(gen_i);
            clients.push(sock_i);
        }
        // Pull all three Lifecycle replies (servicing WillBarriers along the way)
        // without feeding any Lifecycle reply into the owner yet.
        let mut replies = BTreeMap::new();
        while replies.len() < 3 {
            let resp = next_control_reply(runtime);
            if let ControlResponse::Lifecycle {
                effect,
                operation,
                reply,
                ..
            } = resp
            {
                replies.insert(operation.sequence().get(), (effect, operation, reply));
            }
        }
        let mut ordered = replies.into_values();
        let (eff_a, op_a, rep_a) = ordered.next().unwrap();
        let (eff_b, op_b, rep_b) = ordered.next().unwrap();
        let (eff_c, op_c, rep_c) = ordered.next().unwrap();
        assert_eq!(runtime.owner.lifecycle_count(), 3);

        // Step B's StoreResult, then A's StoreResult on the owner with NO dispatch
        // in between, keeping C live in owner.lifecycle.
        runtime.lifecycle_inflight.remove(&eff_b);
        runtime.lifecycle_inflight.remove(&eff_a);
        let turn = mqttiumd_contract::step::TurnGrant {
            work_limit: mqttiumd_contract::capacity::WorkUnits::new(100_000),
        };
        assert!(matches!(
            runtime.owner.step(
                Input::StoreResult {
                    effect: eff_b,
                    operation: op_b,
                    reply: rep_b,
                },
                turn,
            ),
            mqttiumd_contract::step::StepOutcome::Applied { .. }
        ));
        let a_change = match &rep_a {
            StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(c))) => *c,
            _ => panic!("expected committed SessionChange for A"),
        };
        assert!(matches!(
            runtime.owner.step(
                Input::StoreResult {
                    effect: eff_a,
                    operation: op_a,
                    reply: rep_a,
                },
                turn,
            ),
            mqttiumd_contract::step::StepOutcome::Applied { .. }
        ));
        assert_eq!(runtime.owner.lifecycle_count(), 1, "C must remain held");

        // Dispatch twice: first applies B's SessionChanged, second MUST apply A's
        // SessionChanged rather than ignoring it as stale.
        runtime.dispatch().unwrap();
        runtime.dispatch().unwrap();
        runtime.dispatch().unwrap();

        assert!(
            runtime.peers[&gens[1]].connected,
            "B must be connected after dispatch"
        );
        assert!(
            runtime.peers[&gens[0]].connected,
            "A must also be connected after out-of-order undispatched SessionChanged"
        );
        assert!(
            runtime.sessions.contains_key(b"r2-a".as_slice()),
            "A must be installed in runtime.sessions"
        );
        assert!(
            runtime.sessions.contains_key(b"r2-b".as_slice()),
            "B must be installed in runtime.sessions"
        );
        assert!(
            runtime.batch_session_changes.len() <= LIFECYCLE_IN_FLIGHT,
            "bookkeeping stays bounded by flight window"
        );

        // Replaying A now that it has been applied MUST be ignored as stale.
        let read_events = || -> Vec<serde_json::Value> {
            journal_file_text(directory.join("events.jsonl"))
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .collect()
        };
        let before = read_events().len();
        runtime
            .session_changed(AppliedSessionChange {
                operation: op_a,
                connection: Some(gens[0]),
                client_id: SharedBytes::copy_from(b"r2-a", BOUNDS.max_client_id).unwrap(),
                change: a_change,
            })
            .unwrap();
        let after = read_events();
        assert!(
            after[before..].iter().any(|e| {
                e["kind"] == "session_change_ignored"
                    && e["details"]["code"] == "stale_lifecycle_result"
            }),
            "replay of already-applied A must still be ignored"
        );

        // Cleanly finish C.
        runtime
            .apply_control_response(ControlResponse::Lifecycle {
                effect: eff_c,
                operation: op_c,
                reply: rep_c,
                permit: crate::writer::ReplyPermit::none(),
            })
            .unwrap();
        until(runtime, |r| {
            r.owner.lifecycle_count() == 0 && r.owner.outbox().is_empty()
        });
        assert!(runtime.peers[&gens[2]].connected);
        drop(clients);
    });
}

#[test]
fn early_finite_disconnect_keeps_observed_time_when_open_result_is_already_relayed() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [44; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (generation, _client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"finite-early-end"))
            .unwrap();
        runtime.drain_inputs().unwrap();
        let response = next_control_reply(runtime);
        relay_control_reply(runtime, response);
        clock.set(sample(2_000_000_000));
        runtime
            .packet(generation, 0xe0, vec![0, 5, 0x11, 0, 0, 0, 1])
            .unwrap();
        clock.set(sample(9_000_000_000));
        until(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.closing_facts() == 0
                && r.lifecycle_inflight.is_empty()
        });
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        let detached = state.sessions.values().next().unwrap().detached.unwrap();
        assert_eq!(
            detached.deadline,
            Some(3_000_000_000),
            "detach_deadline_rearmed_after_observation"
        );
        runtime.expire_sessions().unwrap();
        until(runtime, |r| r.sessions.is_empty());
    });
}

#[test]
fn blocked_expiration_keeps_its_reserved_lane_when_ordinary_inputs_are_full() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [45; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (old, mut client) = peer(runtime);
        let mut connect = connect_packet(b"lane-finite");
        connect.expiry = SessionExpiry::After(1);
        runtime.connect(old, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        read_frame(&mut client);
        let session = runtime.peers[&old].session.unwrap();
        runtime.close(old, "test_lost").unwrap();
        until(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.closing_facts() == 0
                && r.lifecycle_inflight.is_empty()
        });
        // A detached session of another client, whose destructive clean
        // start is an exclusive open: it holds the lifecycle alone (a
        // non-exclusive open would let the expiry join it, ADR 0069), and
        // leaves the session that will expire to its expiry.
        let (third, mut third_client) = peer(runtime);
        runtime
            .connect(third, connect_packet(b"lane-other"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        read_frame(&mut third_client);
        runtime.close(third, "test_lost").unwrap();
        until(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.closing_facts() == 0
                && r.lifecycle_inflight.is_empty()
        });
        let (opening, _other) = peer(runtime);
        runtime
            .connect(
                opening,
                codec::Connect {
                    clean_start: true,
                    ..connect_packet(b"lane-other")
                },
            )
            .unwrap();
        runtime.drain_inputs().unwrap();
        // A real committed result exists; retain it outside the owner.
        let held = next_control_reply(runtime);
        assert!(matches!(
            &held,
            ControlResponse::Lifecycle {
                reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
                ..
            }
        ));
        clock.set(sample(1_000_000_000));
        runtime.expire_sessions().unwrap();
        assert_eq!(runtime.lifecycle.expiries_waiting(), 1);
        for _ in 0..ORDINARY_INPUTS {
            runtime.queue(Input::WorkAvailable { session }).unwrap();
        }
        runtime.drain_inputs().unwrap();
        assert_eq!(
            runtime.lifecycle.expiries_waiting(),
            1,
            "blocked_expiry_escaped_its_reserved_lane"
        );
        assert!(
            !runtime
                .inputs
                .iter()
                .any(|i| matches!(i, Input::ExpireSession { .. })),
            "blocked_expiry_escaped_its_reserved_lane"
        );
        relay_control_reply(runtime, held);
        // Only its expiry retires the session: the held open was of
        // another client, whose session it replaced.
        until(runtime, |r| !r.sessions.values().any(|s| s.id == session));
        assert!(runtime.sessions.contains_key(b"lane-other".as_slice()));
        assert_eq!(runtime.lifecycle.expiries_waiting(), 0);
    });
}

#[test]
fn coalesced_clock_cas_reply_does_not_hide_an_uncheckpointed_interval() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [46; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        let mut connect = connect_packet(b"coalesced-clock");
        connect.expiry = SessionExpiry::After(100);
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        read_frame(&mut client);
        clock.set(sample(2_000_000_000));
        runtime.close(generation, "test_lost").unwrap();
        until(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.closing_facts() == 0
                && r.lifecycle_inflight.is_empty()
        });
        assert_eq!(
            runtime.clock_anchor.logical, 0,
            "adapter still has the earlier valid projection"
        );
        clock.set(sample(5_000_000_000));
        runtime.last_clock_checkpoint = Instant::now() - Duration::from_secs(31);
        runtime.expire_sessions().unwrap();
        runtime.expire_sessions().unwrap();
        let response = next_control_reply(runtime);
        assert!(
            matches!(&response,ControlResponse::ClockCheckpoint {result:Ok(anchor),..} if anchor.logical==2_000_000_000)
        );
        relay_control_reply(runtime, response);
        assert!(
            runtime.last_clock_checkpoint.elapsed() >= Duration::from_secs(30),
            "stale_clock_cas_reply_hid_uncommitted_progress"
        );
        assert!(runtime.clock_checkpoint.is_none());
        runtime.expire_sessions().unwrap();
        let response = next_control_reply(runtime);
        assert!(
            matches!(&response,ControlResponse::ClockCheckpoint {result:Ok(anchor),..} if anchor.logical==5_000_000_000)
        );
        relay_control_reply(runtime, response);
        assert!(runtime.last_clock_checkpoint.elapsed() < Duration::from_secs(1));
        assert!(!runtime.checkpoint_degraded);
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(state.session_clock.unwrap().logical, 5_000_000_000);
        assert_eq!(runtime.expiry_timers.len(), 1);
    });
}

#[test]
fn simultaneous_expiration_is_batched_while_an_independent_connection_pings() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [47; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (witness, mut client) = peer(runtime);
        runtime
            .connect(witness, connect_packet(b"infinite-witness"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        read_frame(&mut client);
        let retained = runtime.peers[&witness].session.unwrap();
        for n in 0..8 {
            let (generation, mut finite_client) = peer(runtime);
            let mut connect = connect_packet(format!("simultaneous-{n}").as_bytes());
            connect.expiry = SessionExpiry::After(1);
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            read_frame(&mut finite_client);
            runtime.close(generation, "test_lost").unwrap();
            until(runtime, |r| {
                !r.owner.session_status().lifecycle_pending
                    && r.closing_facts() == 0
                    && r.lifecycle_inflight.is_empty()
            });
        }
        assert_eq!(runtime.expiry_timers.len(), 8);
        clock.set(sample(1_000_000_000));
        runtime.expire_sessions().unwrap();
        assert_eq!(
            runtime.lifecycle.expiries_waiting(),
            8,
            "expiry_turn_below_sixteen"
        );
        runtime.expire_sessions().unwrap();
        assert_eq!(
            runtime.lifecycle.expiries_waiting(),
            8,
            "duplicate_expiry_wakeups"
        );
        assert_eq!(
            runtime.sessions.len(),
            9,
            "capacity_released_before_known_expiry"
        );
        runtime.packet(witness, 0xc0, vec![]).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(
            read_frame(&mut client),
            (0xd0, vec![]),
            "expiry_batch_starved_control"
        );
        until(runtime, |r| {
            r.sessions.len() == 1
                && r.lifecycle.expiries_waiting() == 0
                && r.lifecycle_inflight.is_empty()
        });
        assert!(runtime.expiry_timers.is_empty());
        assert_eq!(runtime.peers[&witness].session, Some(retained));
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(state.sessions.len(), 1);
        assert!(state.sessions.contains_key(&retained));
    });
}

fn will_connect(name: &[u8], expiry: SessionExpiry) -> codec::Connect {
    let mut connect = connect_packet(name);
    connect.expiry = expiry;
    connect.will = Some(mqttiumd_contract::will::WillSpec {
        retain: false,
        qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
        topic: SharedBytes::copy_from(b"atelier/sensor/status", 1024).unwrap(),
        payload: SharedBytes::copy_from(b"offline-private", 32768).unwrap(),
    });
    connect
}

#[test]
fn normal_disconnect_during_real_will_open_result_drain_cancels_exact_intention() {
    with_runtime(128, |runtime, directory| {
        let (generation, _client) = peer(runtime);
        runtime
            .connect(
                generation,
                will_connect(b"will-early-normal", SessionExpiry::Never),
            )
            .unwrap();
        let actual = next_control_reply(runtime);
        assert!(matches!(
            actual,
            ControlResponse::Lifecycle {
                reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    SessionChange::Opened { .. }
                ))),
                ..
            }
        ));
        let before =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(before.wills.len(), 1, "will_not_durable_before_open_result");
        relay_control_reply(runtime, actual);
        // No intervening drain: this is the authentic CONNECT-result race.
        runtime.packet(generation, 0xe0, vec![]).unwrap();
        until(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.lifecycle_inflight.is_empty()
                && r.closing_facts() == 0
        });
        let after =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(
            after.wills.is_empty(),
            "normal_disconnect_did_not_cancel_exact_will"
        );
        assert_eq!(
            after.sessions.len(),
            1,
            "normal_disconnect_erased_infinite_session"
        );
        assert!(
            after.operations.values().all(|row| !matches!(
                row.decision,
                mqttiumd_store_api::Decision::Committed(CommitFacts::WillPublished { .. })
            )),
            "will_admitted_after_normal_disconnect"
        );
        let events = journal_file_text(directory.join("events.jsonl"));
        assert!(
            !events.contains("offline-private"),
            "will_bytes_in_product_diagnostics"
        );
        let detached = events
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .find(|event| {
                event["kind"] == "session_changed" && event["details"]["action"] == "Detached"
            })
            .expect("real durable Will End diagnostic");
        assert!(
            detached["details"]["detached_by"].is_string(),
            "will_detachment_identity_not_bounded_scalar"
        );
        assert!(
            detached["details"].get("deadline").is_none(),
            "infinite_will_detachment_invented_deadline_field"
        );
    });
}

#[test]
fn disconnect_four_before_real_open_reply_survives_source_cleanup_and_admits_once() {
    with_runtime(128, |runtime, directory| {
        let (generation, _client) = peer(runtime);
        runtime
            .connect(
                generation,
                will_connect(b"will-early-publish", SessionExpiry::OnDisconnect),
            )
            .unwrap();
        let actual = next_control_reply(runtime);
        let ControlResponse::Lifecycle {
            operation: opening, ..
        } = actual
        else {
            panic!("authentic Will Open reply")
        };
        // The writer committed, but neither owner nor transport has its result.
        runtime.packet(generation, 0xe0, vec![4, 0]).unwrap();
        assert!(!runtime.peers.contains_key(&generation));
        relay_control_reply(runtime, actual);
        until(runtime, |r| {
            r.sessions.is_empty()
                && !r.owner.session_status().lifecycle_pending
                && r.closing_facts() == 0
        });
        runtime.queue(Input::DiscoverWills).unwrap();
        runtime.drain_inputs().unwrap();
        until(runtime, |r| {
            !r.owner.will_status().reading
                && !r.owner.will_status().admission_pending
                && r.will_reads.is_none()
                && r.owner.outbox().is_empty()
        });
        let after =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(
            after.sessions.is_empty() && after.wills.is_empty(),
            "early_explicit_will_lost_after_source_cleanup"
        );
        let wills: Vec<_> = after
            .operations
            .values()
            .filter_map(|row| match row.decision {
                mqttiumd_store_api::Decision::Committed(CommitFacts::WillPublished {
                    will,
                    publication,
                }) => Some((will, publication)),
                _ => None,
            })
            .collect();
        assert_eq!(wills.len(), 1, "closure_created_wrong_will_admission_count");
        assert_eq!(wills[0].0, opening, "closure_rebound_will_occurrence");
    });
}

/// Serves the runtime for a bounded while and says whether the client stayed
/// without a frame. A closed socket is silent too.
fn stays_silent(runtime: &mut Runtime<'_>, client: &mut TcpStream) -> bool {
    let deadline = Instant::now() + Duration::from_millis(100);
    let mut first = [0u8; 1];
    client
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    let mut silent = true;
    while silent && Instant::now() < deadline {
        pump(runtime);
        silent = !client.peek(&mut first).is_ok_and(|read| read > 0);
    }
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    silent
}

/// MQTT 5 §3.14.2.2.2, §3.1.2.11.2 and §4.1: the Session Expiry Interval of a
/// DISCONNECT replaces the CONNECT value whatever legal reason code carries
/// it, and zero ends the session with the network connection. §3.1.2.5
/// [MQTT-3.1.2-8, -10]: only reason 0x00 discards the Will. Each fact is
/// checked on its own: the durable session, the reply to the client, the
/// Will, Session Present at the next CONNECT, and the former subscription.
fn disconnect_with_zero_expiry_ends_the_session(reason: u8, expected_wills: usize) {
    with_runtime(128, |runtime, directory| {
        const STATUS: &[u8] = b"atelier/sensor/status";
        const COMMAND: &[u8] = b"atelier/sensor/command";
        let subscribe = |filter: &[u8]| {
            let mut body = vec![0, 1, 0, 0, filter.len() as u8];
            body.extend_from_slice(filter);
            body.push(1);
            body
        };
        let inspect = |directory: &Path| {
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap()
        };
        // No Keep Alive: the monitor stays silent through the whole case,
        // durable commits a loaded disk stretches past 15 s.
        let (monitor, mut monitor_client) = peer(runtime);
        runtime
            .connect(
                monitor,
                codec::Connect {
                    keep_alive: 0,
                    ..connect_packet(b"will-monitor")
                },
            )
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut monitor_client).0, 0x20);
        runtime.packet(monitor, 0x82, subscribe(STATUS)).unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut monitor_client).0, 0x90);

        let name = b"expiring-sensor";
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, will_connect(name, SessionExpiry::After(600)))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        let original = runtime.peers[&generation].session.unwrap();
        runtime
            .packet(generation, 0x82, subscribe(COMMAND))
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x90);
        let before = inspect(directory);
        assert!(before.sessions.contains_key(&original));
        assert_eq!(before.routes.len(), 2);

        runtime
            .packet(generation, 0xe0, vec![reason, 5, 0x11, 0, 0, 0, 0])
            .unwrap();
        until(runtime, |r| {
            !r.peers.contains_key(&generation)
                && !r.owner.session_status().lifecycle_pending
                && r.lifecycle_inflight.is_empty()
                && r.closing_facts() == 0
        });
        let after = inspect(directory);
        assert!(
            !after.sessions.contains_key(&original),
            "disconnect_{reason:#04x}_expiry_zero_kept_the_session"
        );
        assert_eq!(
            after.routes.len(),
            1,
            "disconnect_{reason:#04x}_expiry_zero_kept_the_subscription"
        );
        // A DISCONNECT is the last packet of its sender and has no answer.
        let mut byte = [0u8; 1];
        assert_eq!(
            client.read(&mut byte).unwrap(),
            0,
            "disconnect_{reason:#04x}_was_answered_with_{:#04x}",
            byte[0]
        );

        runtime.queue(Input::DiscoverWills).unwrap();
        runtime.drain_inputs().unwrap();
        until(runtime, |r| {
            !r.owner.will_status().reading
                && !r.owner.will_status().admission_pending
                && r.will_reads.is_none()
        });
        let settled = inspect(directory);
        assert!(settled.wills.is_empty(), "will_left_armed_after_disconnect");
        let published = settled
            .operations
            .values()
            .filter(|row| {
                matches!(
                    row.decision,
                    mqttiumd_store_api::Decision::Committed(CommitFacts::WillPublished { .. })
                )
            })
            .count();
        assert_eq!(
            published, expected_wills,
            "disconnect_{reason:#04x}_will_admissions"
        );
        if expected_wills == 1 {
            let (header, body) = served_frame(runtime, &mut monitor_client);
            assert_eq!(header & 0xf0, 0x30);
            assert_eq!(&body[2..2 + STATUS.len()], STATUS);
            assert!(body.ends_with(b"offline-private"));
        }
        assert!(
            stays_silent(runtime, &mut monitor_client),
            "disconnect_{reason:#04x}_extra_will_delivery"
        );

        let (next, mut next_client) = peer(runtime);
        runtime.connect(next, connect_packet(name)).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        let (kind, body) = read_frame(&mut next_client);
        assert_eq!(kind, 0x20);
        assert_eq!(
            &body[..2],
            &[0, 0],
            "disconnect_{reason:#04x}_expiry_zero_session_present"
        );
        let mut command = vec![0, COMMAND.len() as u8];
        command.extend_from_slice(COMMAND);
        command.extend_from_slice(&[0, 9, 0, b'v']);
        runtime.packet(monitor, 0x32, command).unwrap();
        let (header, body) = served_frame(runtime, &mut monitor_client);
        assert_eq!((header, &body[..2]), (0x40, &[0, 9][..]));
        assert!(
            stays_silent(runtime, &mut next_client),
            "disconnect_{reason:#04x}_former_subscription_delivered"
        );
    });
}

/// MQTT 5 §3.14.2.2.2: a session opened with Session Expiry Interval 0
/// cannot be given a non-zero one at DISCONNECT, whatever the reason code.
#[test]
fn a_disconnect_cannot_raise_a_zero_session_expiry_whatever_its_reason() {
    let close_events = |directory: &Path, generation: ConnectionGeneration| -> Vec<String> {
        let gen_id = generation.get().to_string();
        journal_file_text(directory.join("events.jsonl"))
            .lines()
            .filter(|line| {
                line.contains("\"connection_closed\"") && line.contains(&format!("\"{gen_id}\""))
            })
            .map(str::to_owned)
            .collect()
    };
    for reason in [0x00u8, 0x04, 0x80, 0x83] {
        with_runtime(128, |runtime, directory| {
            let (generation, mut client) = peer(runtime);
            let mut connect = connect_packet(b"zero-then-seven");
            connect.expiry = SessionExpiry::OnDisconnect;
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            let (connack_kind, _) = try_read_frame(&mut client).unwrap_or_else(|err| {
                panic!(
                    "reason {reason:#04x}: reading CONNACK failed ({err:?}); connection_closed={:?}",
                    close_events(directory, generation)
                )
            });
            assert_eq!(connack_kind, 0x20, "reason {reason:#04x}: expected CONNACK");
            runtime
                .packet(generation, 0xe0, vec![reason, 5, 0x11, 0, 0, 0, 7])
                .unwrap();
            let deadline = Instant::now() + PATIENCE;
            let mut first = [0u8; 1];
            client
                .set_read_timeout(Some(Duration::from_millis(2)))
                .unwrap();
            loop {
                match client.peek(&mut first) {
                    Ok(0) => panic!(
                        "reason {reason:#04x}: EOF before DISCONNECT 0x82; connection_closed={:?}",
                        close_events(directory, generation)
                    ),
                    Ok(_) => break,
                    Err(err)
                        if matches!(
                            err.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                        ) =>
                    {
                        assert!(
                            Instant::now() < deadline,
                            "reason {reason:#04x}: timed out waiting for DISCONNECT 0x82; connection_closed={:?}",
                            close_events(directory, generation)
                        );
                        pump(runtime);
                    }
                    Err(err) => panic!(
                        "reason {reason:#04x}: peek before DISCONNECT 0x82 failed ({err:?}); connection_closed={:?}",
                        close_events(directory, generation)
                    ),
                }
            }
            client.set_read_timeout(Some(PATIENCE)).unwrap();
            let frame = try_read_frame(&mut client).unwrap_or_else(|err| {
                panic!(
                    "reason {reason:#04x}: reading DISCONNECT 0x82 failed ({err:?}); connection_closed={:?}",
                    close_events(directory, generation)
                )
            });
            assert_eq!(frame, (0xe0, vec![0x82, 0]), "reason {reason:#04x}");
            until(runtime, |r| {
                !r.peers.contains_key(&generation)
                    && !r.owner.session_status().lifecycle_pending
                    && r.lifecycle_inflight.is_empty()
                    && r.closing_facts() == 0
            });
            let durable =
                mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                    .unwrap();
            assert!(durable.sessions.is_empty(), "reason {reason:#04x}");
        });
    }
}

/// A queued terminal `DISCONNECT` frame must not be shut down early by an
/// earlier anonymous completion or by the old 300 ms close grace before the
/// reactor writes it: graceful retirement waits for that terminal frame's own
/// `Written::Complete` receipt (retiring immediately, well before fallback),
/// while a genuinely stalled socket still retires past `CLOSE_FLUSH_FALLBACK`.
#[test]
fn a_queued_terminal_disconnect_survives_past_300ms_and_retires_on_its_own_completion() {
    with_runtime(128, |runtime, _| {
        // 1) Earlier anonymous completion delivered while terminal 0xe0 is held,
        // plus delayed reactor flush (> 300 ms): peer stays alive until output
        // resumes, client receives DISCONNECT 0x82, and peer retires immediately
        // on its own completion (well before CLOSE_FLUSH_FALLBACK).
        let (generation, mut client) = peer(runtime);
        let mut connect = connect_packet(b"flush-before-close");
        connect.expiry = SessionExpiry::OnDisconnect;
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        until(runtime, |r| !r.peers[&generation].io.has_pending_written());

        // Enqueue an earlier anonymous PINGRESP with WriteReport::Complete and
        // wait for the reactor to queue its Written::Complete BEFORE collecting.
        runtime.peers[&generation]
            .io
            .try_send_outgoing(net::Write {
                expiry: None,
                correlation: None,
                bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
                payload: None,
                report: net::WriteReport::Complete,
                live: None,
            })
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !runtime.peers[&generation].io.has_pending_written() {
            assert!(
                Instant::now() < deadline,
                "earlier anonymous write must complete"
            );
            thread::sleep(Duration::from_millis(1));
        }

        // Now hold output and enqueue the terminal DISCONNECT 0x82.
        runtime.peers[&generation].io.hold_output(true);
        runtime
            .packet(generation, 0xe0, vec![0x00, 5, 0x11, 0, 0, 0, 7])
            .unwrap();
        assert!(
            runtime.peers[&generation].closing().is_some(),
            "forbidden expiry DISCONNECT queues terminal close"
        );
        // Drain the earlier anonymous completion while 0xe0 is still held:
        // "close on any completion" would wrongly close the peer here.
        runtime.connections().unwrap();
        assert!(
            runtime.peers.contains_key(&generation),
            "earlier anonymous completion must not close the peer ahead of terminal 0xe0"
        );
        // Advance peer_deadline_check past 300 ms while 0xe0 is still queued.
        runtime
            .peer_deadline_check(
                generation,
                Instant::now() + Duration::from_millis(350),
                true,
                false,
            )
            .unwrap();
        assert!(
            runtime.peers.contains_key(&generation),
            "queued terminal 0xe0 must not be aborted at 350 ms"
        );

        // Release the output without serving the runtime: the reactor
        // writes both frames, and the terminal one's completion waits.
        let (code, since) = runtime.peers[&generation]
            .closing()
            .expect("the terminal close is queued");
        runtime.peers[&generation].io.hold_output(false);
        assert_eq!(read_frame(&mut client), (0xd0, vec![]));
        assert_eq!(read_frame(&mut client), (0xe0, vec![0x82, 0]));
        let deadline = Instant::now() + PATIENCE;
        while !runtime.peers[&generation].io.has_pending_written() {
            assert!(
                Instant::now() < deadline,
                "terminal 0xe0 completion must arrive"
            );
            thread::sleep(Duration::from_millis(1));
        }
        // One pass at the very instant the close was queued: no deadline of
        // the closing peer, `CLOSE_FLUSH_FALLBACK` included, can be due in
        // it, so only collecting the terminal frame's completion can start
        // the retirement, before any later deadline is due.
        runtime.connections_at(since).unwrap();
        assert!(
            runtime
                .peers
                .get(&generation)
                .is_none_or(|p| p.retire_code() == Some(code)),
            "collecting the terminal completion must start retirement in that same pass"
        );
        until(runtime, |r| {
            !r.peers.contains_key(&generation)
                && !r.owner.session_status().lifecycle_pending
                && r.lifecycle_inflight.is_empty()
        });

        // 2) Genuinely blocked output still retires past CLOSE_FLUSH_FALLBACK.
        let (stalled, mut stalled_client) = peer(runtime);
        let mut connect2 = connect_packet(b"flush-fallback");
        connect2.expiry = SessionExpiry::OnDisconnect;
        runtime.connect(stalled, connect2).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut stalled_client).0, 0x20);
        runtime.peers[&stalled].io.hold_output(true);
        runtime
            .packet(stalled, 0xe0, vec![0x00, 5, 0x11, 0, 0, 0, 7])
            .unwrap();
        assert!(runtime.peers[&stalled].closing().is_some());
        runtime
            .peer_deadline_check(
                stalled,
                Instant::now() + CLOSE_FLUSH_FALLBACK + Duration::from_millis(10),
                true,
                false,
            )
            .unwrap();
        assert!(
            !runtime.peers.contains_key(&stalled),
            "genuinely blocked close must still retire past CLOSE_FLUSH_FALLBACK"
        );
    });
}

/// An already-closing peer whose refusal CONNACK was queued just before the
/// 3 s CONNECT deadline must not fall through to the CONNECT-deadline branch
/// while below `CLOSE_FLUSH_FALLBACK`: once output resumes, the client reads
/// the refusal bytes before EOF.
#[test]
fn a_queued_refusal_survives_past_connect_deadline_until_flushed() {
    with_runtime(128, |runtime, _| {
        let (refused, mut refused_client) = accepted_peer(runtime);
        runtime.peers[&refused].io.hold_output(true);
        // Send a CONNECT with unsupported protocol level (99) so the broker
        // queues refusal CONNACK 0x84 on a still-unconnected peer.
        runtime
            .packet(
                refused,
                0x10,
                vec![0, 4, b'M', b'Q', b'T', b'T', 99, 2, 0, 60, 0, 0, 1, b'a'],
            )
            .unwrap();
        assert!(
            runtime
                .peers
                .get(&refused)
                .is_some_and(|p| !p.connected && p.closing().is_some()),
            "refused CONNECT must queue terminal CONNACK while peer is not yet connected"
        );
        // Simulate a refusal queued 100 ms before CONNECT_DEADLINE (3 s)
        // and a sweep 100 ms past CONNECT_DEADLINE: now - created > 3 s,
        // while now - since = 200 ms < CLOSE_FLUSH_FALLBACK (2 s).
        let created = runtime.peers[&refused].created_instant(runtime.started);
        let queued_at = created + CONNECT_DEADLINE - Duration::from_millis(100);
        runtime
            .peers
            .get_mut(&refused)
            .unwrap()
            .decide_close_for_test("packet_refused", queued_at);
        runtime
            .peer_deadline_check(
                refused,
                created + CONNECT_DEADLINE + Duration::from_millis(100),
                true,
                false,
            )
            .unwrap();
        assert!(
            runtime.peers.contains_key(&refused),
            "already-closing peer must not be aborted by CONNECT_DEADLINE"
        );

        runtime.peers[&refused].io.hold_output(false);
        let (kind, body) = served_frame(runtime, &mut refused_client);
        assert_eq!(kind, 0x20, "refusal CONNACK must arrive before EOF");
        assert_eq!(
            body[1], 0x01,
            "Unacceptable Protocol Version refusal reason"
        );
        let mut eof = [0u8; 1];
        refused_client.set_read_timeout(Some(PATIENCE)).unwrap();
        until(runtime, |r| !r.peers.contains_key(&refused));
        // An orderly end only: the client sent nothing on the socket, so
        // nothing unread can turn the close into a reset, and a timeout is
        // no end of stream.
        match refused_client.read(&mut eof) {
            Ok(0) => {}
            other => panic!("end of stream after the refusal, got {other:?}"),
        }
    });
}

/// Two overlapping takeovers of the same ClientID must be idempotent while the
/// incumbent is already closing, preserving its queued `DISCONNECT 0x8e` until
/// flushed instead of aborting the socket on the sealed FIFO.
#[test]
fn overlapping_takeovers_preserve_incumbent_disconnect_0x8e() {
    with_runtime(128, |runtime, _| {
        let (incumbent, mut inc_client) = connected(runtime, b"overlap-takeover");
        until(runtime, |r| !r.peers[&incumbent].io.has_pending_written());
        runtime.peers[&incumbent].io.hold_output(true);

        let (rep1, _rep1_client) = peer(runtime);
        let (rep2, _rep2_client) = peer(runtime);
        runtime
            .connect(rep1, connect_packet(b"overlap-takeover"))
            .unwrap();
        runtime
            .connect(rep2, connect_packet(b"overlap-takeover"))
            .unwrap();
        assert!(
            runtime
                .peers
                .get(&incumbent)
                .is_some_and(|p| p.closing().is_some()),
            "second overlapping takeover must keep incumbent flushing its queued 0x8e"
        );

        runtime.peers[&incumbent].io.hold_output(false);
        assert_eq!(
            served_frame(runtime, &mut inc_client),
            (0xe0, vec![0x8e, 0]),
            "incumbent must receive one complete DISCONNECT 0x8e"
        );
        until(runtime, |r| !r.peers.contains_key(&incumbent));
        inc_client.set_read_timeout(Some(PATIENCE)).unwrap();
        let mut extra = [0u8; 1];
        // An orderly end only: the incumbent's client sent nothing on the
        // socket, so nothing unread can turn the close into a reset, and a
        // timeout is no end of stream.
        match inc_client.read(&mut extra) {
            Ok(0) => {}
            other => panic!("exactly one DISCONNECT 0x8e before EOF, got {other:?}"),
        }
    });
}

/// A take-over decides the incumbent's close in the step of the CONNECT
/// that takes it over (`start_takeover`): its DISCONNECT 0x8E is queued and
/// the incumbent is closing from then on. While that notice is still
/// unwritten, every later path that closes an incumbent "still open and not
/// closing" (the pump of pending CONNECTs, a blocked open's
/// `ensure_takeover_closing`, the owner's `takeover_close`) leaves it
/// alone and the pending CONNECT is not due: the incumbent reads exactly
/// one DISCONNECT 0x8E, then the end of stream.
#[test]
fn a_closing_incumbent_is_taken_over_once_by_every_later_path() {
    with_runtime(128, |runtime, _| {
        let (incumbent, mut inc_client) = connected(runtime, b"single-takeover");
        until(runtime, |r| !r.peers[&incumbent].io.has_pending_written());
        runtime.peers[&incumbent].io.hold_output(true);

        let (successor, _successor_client) = peer(runtime);
        runtime
            .connect(successor, connect_packet(b"single-takeover"))
            .unwrap();
        assert_eq!(
            runtime.peers[&incumbent].closing().map(|(code, _)| code),
            Some("session_taken_over"),
            "the CONNECT's step decides the incumbent's close"
        );
        let now = runtime.clock_now();
        assert!(
            runtime
                .will_connect_due(successor, &runtime.will_connects[&successor], now)
                .is_none(),
            "a pending CONNECT is not due while its incumbent is closing"
        );
        for _ in 0..3 {
            runtime.pump_will_connects().unwrap();
            runtime.ensure_takeover_closing(incumbent).unwrap();
            runtime.takeover_close(incumbent).unwrap();
        }
        assert!(
            runtime.peers[&incumbent].retire_code().is_none(),
            "no later path closes the incumbent before its notice is written"
        );

        runtime.peers[&incumbent].io.hold_output(false);
        assert_eq!(
            served_frame(runtime, &mut inc_client),
            (0xe0, vec![0x8e, 0]),
            "the incumbent's one DISCONNECT 0x8E"
        );
        until(runtime, |r| !r.peers.contains_key(&incumbent));
        inc_client.set_read_timeout(Some(PATIENCE)).unwrap();
        let mut extra = [0u8; 1];
        // An orderly end only: the incumbent's client sent nothing, so
        // nothing unread can turn the close into a reset.
        match inc_client.read(&mut extra) {
            Ok(0) => {}
            other => panic!("one DISCONNECT 0x8E, then the end of stream, got {other:?}"),
        }
    });
}

/// On TLS, when a terminal close completion arrives while an earlier frame
/// fact of the same connection is still queued in `terminal_inputs`, the
/// connection pass does not remove it, and the flush the watermark marks
/// done retires the quiet TLS connection on the next pass once that fact has
/// drained, instead of waiting for `CLOSE_FLUSH_FALLBACK`. The fact is a
/// real one, the completion of a PUBACK, held in its lane by a pass budget
/// of zero terminal facts.
#[test]
fn tls_flushed_terminal_close_retires_immediately_after_terminal_input_drains() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut tls_client) = tls_test_peer(runtime, directory);
        let mut connect = connect_packet(b"tls-flushed-close");
        connect.expiry = SessionExpiry::OnDisconnect;
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut tls_client).0, 0x20);
        until(runtime, |r| !r.peers[&generation].io.has_pending_written());

        // A QoS 1 PUBLISH whose PUBACK completion stays queued: no pass
        // takes a terminal fact while the budget is zero.
        let pass_facts = runtime.limits.pass_facts;
        runtime.limits.pass_facts = 0;
        let holds_frame_fact = |r: &Runtime<'_>| {
            r.terminal_inputs.iter().any(|input| {
                matches!(input, Input::FrameResult { connection, .. }
                    if connection.generation == generation)
            })
        };
        runtime.packet(generation, 0x32, publish_body(1)).unwrap();
        until(runtime, holds_frame_fact);
        assert_eq!(read_frame(&mut tls_client).0, 0x40, "PUBACK");

        // Forbidden-expiry DISCONNECT: the TLS socket writes 0xe0 and its
        // completion arrives behind the held PUBACK fact.
        runtime
            .packet(generation, 0xe0, vec![0x00, 5, 0x11, 0, 0, 0, 7])
            .unwrap();
        assert_eq!(read_frame(&mut tls_client), (0xe0, vec![0x82, 0]));
        let (code, since) = runtime.peers[&generation]
            .closing()
            .expect("the terminal close is queued");
        let deadline = Instant::now() + PATIENCE;
        while !runtime.peers[&generation].io.has_pending_written() {
            assert!(Instant::now() < deadline, "TLS 0xe0 completion must arrive");
            thread::sleep(Duration::from_millis(1));
        }

        // Both passes run at the instant the close was queued, so neither
        // the 300 ms grace nor `CLOSE_FLUSH_FALLBACK` can decide them.
        runtime.connections_at(since).unwrap();
        assert!(holds_frame_fact(runtime), "the PUBACK fact is still held");
        let peer = runtime
            .peers
            .get(&generation)
            .expect("the close waits for the earlier frame fact");
        assert!(
            peer.retire_code().is_some()
                || peer
                    .cold
                    .as_deref()
                    .and_then(|c| c.flush_target)
                    .is_some_and(|target| peer.io.flush_complete(target)),
            "the terminal completion is remembered across passes"
        );

        runtime.limits.pass_facts = pass_facts;
        runtime.connections_at(since).unwrap();
        assert!(
            runtime
                .peers
                .get(&generation)
                .is_none_or(|p| p.retire_code() == Some(code)),
            "the quiet TLS peer starts retiring on the pass that drains the fact"
        );
        assert!(!holds_frame_fact(runtime), "the PUBACK fact drained");
        until(runtime, |r| !r.peers.contains_key(&generation));
    });
}

/// Removes a hook file when dropped, also while a failed assertion unwinds:
/// a writer or a task held on it is released before the runtime is torn down, so the
/// failure reported is the assertion, not a writer that never finished.
#[cfg(feature = "test-hooks")]
struct RemoveOnDrop(PathBuf);
#[cfg(feature = "test-hooks")]
impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Shutdown never completes past a connection still retiring. A TLS
/// client with an indefinite session expiry ends its session with a
/// DISCONNECT of expiry zero; the override is applied only when its
/// retirement finishes. That retirement is held until shutdown has nothing
/// else left: shutdown must wait for it, so the session ends durably, and
/// a reconnection after a restart finds no session (Session Present 0).
#[cfg(feature = "test-hooks")]
#[test]
fn shutdown_waits_for_a_retiring_tls_peer_that_ended_its_session() {
    let store = Directory::new();
    let controls = Directory::new();
    let hold = controls.0.join("hold-tls-finish");
    let held = controls.0.join("held-tls-finish");
    let clock: Arc<dyn SessionClock> = Arc::new(crate::session_time::SystemClock::new().unwrap());
    with_runtime_at(
        &store.0,
        128,
        128,
        TestWriter::Single(clock.clone()),
        Hooks {
            directory: Some(controls.0.clone()),
            pause: vec![],
        },
        |runtime, directory| {
            let (generation, mut tls_client) = tls_test_peer(runtime, directory);
            let mut connect = connect_packet(b"tls-ended-at-shutdown");
            connect.expiry = SessionExpiry::Never;
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut tls_client).0, 0x20);
            until(runtime, |r| !r.peers[&generation].io.has_pending_written());

            // DISCONNECT, Session Expiry Interval 0: the session ends with
            // the connection, once its retirement finishes.
            std::fs::write(&hold, b"").unwrap();
            let _guard = RemoveOnDrop(hold.clone());
            runtime
                .packet(generation, 0xe0, vec![0x00, 5, 0x11, 0, 0, 0, 0])
                .unwrap();
            until(runtime, |_| held.exists());
            assert!(runtime.peers.contains_key(&generation), "still retiring");

            // Released only once shutdown waits for it, or once it says it
            // is complete.
            let events = directory.join("events.jsonl");
            let release = {
                let hold = hold.clone();
                thread::spawn(move || {
                    let deadline = Instant::now() + PATIENCE;
                    while Instant::now() < deadline
                        && !{
                            let text = journal_file_text(&events);
                            text.contains("\"shutdown_peers_retiring\"")
                                || text.contains("\"session_shutdown_completed\"")
                        }
                    {
                        thread::sleep(Duration::from_millis(1));
                    }
                    let _ = std::fs::remove_file(&hold);
                })
            };
            let result = runtime.shutdown_within(PATIENCE);
            release.join().unwrap();
            result.unwrap();
        },
    );
    with_runtime_at(
        &store.0,
        128,
        128,
        TestWriter::Single(clock),
        Hooks::default(),
        |runtime, _| {
            let (generation, mut client) = peer(runtime);
            let mut connect = connect_packet(b"tls-ended-at-shutdown");
            connect.clean_start = false;
            connect.expiry = SessionExpiry::Never;
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            let (kind, body) = read_frame(&mut client);
            assert_eq!(kind, 0x20);
            assert_eq!(body[0] & 1, 0, "the session the client ended is gone");
        },
    );
}

#[test]
fn normal_disconnect_with_zero_expiry_ends_the_session_and_discards_the_will() {
    disconnect_with_zero_expiry_ends_the_session(0x00, 0);
}

#[test]
fn disconnect_with_will_message_and_zero_expiry_ends_the_session_and_publishes_the_will_once() {
    disconnect_with_zero_expiry_ends_the_session(0x04, 1);
}

#[test]
fn unspecified_error_disconnect_with_zero_expiry_ends_the_session_and_publishes_the_will_once() {
    disconnect_with_zero_expiry_ends_the_session(0x80, 1);
}

#[test]
fn implementation_error_disconnect_with_zero_expiry_ends_the_session_and_publishes_the_will_once() {
    disconnect_with_zero_expiry_ends_the_session(0x83, 1);
}

#[test]
fn takeover_waits_for_old_will_admission_and_old_close_cannot_publish_new_will() {
    with_runtime(128, |runtime, directory| {
        let (old, mut old_client) = peer(runtime);
        runtime
            .connect(old, will_connect(b"will-takeover", SessionExpiry::Never))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut old_client).0, 0x20);
        let old_open = runtime.peers[&old].opened_by(runtime.origin()).unwrap();
        let (new, mut new_client) = peer(runtime);
        runtime
            .connect(new, will_connect(b"will-takeover", SessionExpiry::Never))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut new_client).0, 0x20);
        let new_open = runtime.peers[&new].opened_by(runtime.origin()).unwrap();
        assert_ne!(old_open, new_open);
        runtime.close(old, "delayed_old_close").unwrap();
        runtime.drain_inputs().unwrap();
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(state.wills.len(), 1, "old_close_changed_new_will");
        assert_eq!(
            state.wills[&new_open].state,
            mqttiumd_contract::will::WillState::Armed
        );
        let admitted = state
            .operations
            .iter()
            .find_map(|(id, row)| match row.decision {
                mqttiumd_store_api::Decision::Committed(CommitFacts::WillPublished {
                    will,
                    ..
                }) if will == old_open => Some(*id),
                _ => None,
            })
            .expect("old Will admitted before replacing Open");
        assert!(
            admitted.sequence() < new_open.sequence(),
            "new_open_preceded_zero_delay_old_will_admission"
        );
        runtime.packet(new, 0xe0, vec![]).unwrap();
        until(runtime, |r| {
            !r.owner.session_status().lifecycle_pending && r.closing_facts() == 0
        });
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(state.wills.is_empty(), "new_normal_close_failed_to_cancel");
    });
}

#[test]
fn overlapping_same_client_will_connects_leave_the_replacement_connected() {
    with_runtime(128, |runtime, directory| {
        let (first, mut first_client) = peer(runtime);
        let (replacement, mut replacement_client) = peer(runtime);
        runtime
            .connect(first, will_connect(b"overlap-will", SessionExpiry::Never))
            .unwrap();
        runtime
            .connect(
                replacement,
                will_connect(b"overlap-will", SessionExpiry::Never),
            )
            .unwrap();
        // The first's authentic SQLite barrier read precedes its Open; the
        // replacement's barrier waits for that open, then takes it over.
        let one = runtime
            .writer
            .threaded_mut()
            .control_receiver
            .recv_timeout(PATIENCE)
            .unwrap();
        assert!(matches!(
            &one,
            ControlResponse::WillBarrier {
                connection,
                result: Ok(false),
            } if *connection == first
        ));
        runtime.apply_control_response(one).unwrap();
        runtime.drain_inputs().unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty()
                && r.lifecycle_inflight.is_empty()
                && !r.owner.session_status().lifecycle_pending
                && r.closing_facts() == 0
        });
        let initial = read_frame(&mut first_client);
        assert!(
            matches!(initial.0, 0x20 | 0xe0),
            "first transport receives CONNACK or takeover DISCONNECT"
        );
        assert!(
            !runtime.peers.contains_key(&first),
            "takeover must close the first generation"
        );
        let reply = read_frame(&mut replacement_client);
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(reply.0, 0x20);
        assert_eq!(
            reply.1[1], 0,
            "replacement refused after overlapping real barriers; durable wills={:?}",
            state.wills
        );
        assert!(
            runtime.peers.get(&replacement).is_some_and(|p| p.connected),
            "replacement transport lost"
        );
    });
}

/// Use the production TLS task with locally generated, verified demo credentials.
fn tls_test_peer(
    runtime: &mut Runtime<'_>,
    directory: &Path,
) -> (
    ConnectionGeneration,
    rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
) {
    let (generation, mut client) = tls_test_client(runtime, directory);
    while client.conn.is_handshaking() {
        client.conn.complete_io(&mut client.sock).unwrap();
    }
    (generation, client)
}

/// `tls_test_peer` before its handshake: the client has sent nothing.
fn tls_test_client(
    runtime: &mut Runtime<'_>,
    directory: &Path,
) -> (
    ConnectionGeneration,
    rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
) {
    tls_test_client_on(runtime, directory, None)
}

/// `tls_test_client` with its transport on `pool` when one is given, a
/// reactor of the test's own, instead of the process's shared pool.
fn tls_test_client_on(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    pool: Option<&crate::net::reactor::Reactors>,
) -> (
    ConnectionGeneration,
    rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
) {
    let pki = directory.join("pki");
    let status = crate::child_spawns::output(
        std::process::Command::new("python3")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../preview/demo-pki.py"))
            .arg(&pki),
    )
    .expect("local demo credential generator");
    assert!(
        status.status.success(),
        "local TLS fixture generation failed"
    );
    let security = Security::load(&crate::security::TlsFiles {
        cert: pki.join("server.crt"),
        key: pki.join("server.key"),
        client_ca: pki.join("ca.crt"),
        identities: pki.join("identities.json"),
    })
    .unwrap();
    let certs = |name: &str| {
        rustls_pemfile::certs(&mut std::io::Cursor::new(
            std::fs::read(pki.join(name)).unwrap(),
        ))
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
    };
    let mut roots = rustls::RootCertStore::empty();
    for certificate in certs("ca.crt") {
        roots.add(certificate).unwrap();
    }
    let key = rustls_pemfile::private_key(&mut std::io::Cursor::new(
        std::fs::read(pki.join("sensor.key")).unwrap(),
    ))
    .unwrap()
    .unwrap();
    let config = rustls::ClientConfig::builder_with_protocol_versions(&[&rustls::version::TLS13])
        .with_root_certificates(roots)
        .with_client_auth_cert(certs("sensor.crt"), key)
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    socket.set_read_timeout(Some(PATIENCE)).unwrap();
    let (server, _) = listener.accept().unwrap();
    let (generation, previous_client) = peer(runtime);
    drop(previous_client);
    let ready = Some((runtime.ready_peers.clone(), generation.get()));
    let secure = net::SecureListener {
        config: security.tls,
        policy: Some(security.policy),
        min_version: rustls::ProtocolVersion::TLSv1_3,
        places: net::Places::new(1),
        handshake_timeout: crate::security::HANDSHAKE_TIMEOUT,
        limits: crate::net::TransportLimits::DEFAULT,
        clock: runtime.clock.clone(),
        #[cfg(feature = "test-hooks")]
        trace: (runtime.hooks.clone(), runtime.events.clone()),
    };
    let wake = runtime.wake.clone();
    let io = match pool {
        None => net::spawn_tls(server, secure, wake, ready),
        Some(pool) => net::spawn_tls_on(pool, server, secure, wake, ready),
    }
    .unwrap();
    let previous = std::mem::replace(&mut runtime.peers.get_mut(&generation).unwrap().io, io);
    previous.close();
    runtime.retiring.push(previous);
    let client =
        rustls::ClientConnection::new(Arc::new(config), "127.0.0.1".try_into().unwrap()).unwrap();
    (generation, rustls::StreamOwned::new(client, socket))
}

/// TLS counterpart of `a_shard_connection_without_ack_credit_still_reads_what_needs_none`:
/// when a routed TLS connection's shard ACK budget is exhausted, a packet that
/// needs no credit (PINGREQ) still reaches the coordinator, while an ACK is
/// parked in-order ahead of a following DISCONNECT until credit returns.
#[test]
fn tls_shard_connection_without_ack_credit_still_reads_what_needs_none() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = tls_test_peer(runtime, directory);
        let wake = crate::wake::Wake::new();
        let inbox = net::ShardInbox::new(wake, 1, 1);
        let key = ConnectionKey {
            session: SessionId::new(1),
            generation,
        };
        assert!(
            runtime.peers[&generation]
                .io
                .install_shard_route(net::ShardIoRoute::new(
                    LogicalOwnerId::new(1),
                    key,
                    Arc::clone(&inbox),
                ))
        );
        // Drain the initial TLS `Authenticated` notice so later reads observe packets.
        let mut incoming = VecDeque::new();
        let deadline = Instant::now() + PATIENCE;
        while !incoming
            .iter()
            .any(|p| matches!(p, net::Incoming::Authenticated { .. }))
            && Instant::now() < deadline
        {
            runtime.peers[&generation]
                .io
                .drain_incoming(&mut incoming, 8);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            incoming
                .iter()
                .any(|p| matches!(p, net::Incoming::Authenticated { .. })),
            "the TLS `Authenticated` notice arrived before the ACK-credit scenario"
        );
        incoming.clear();

        // Consume the single ACK credit via a first PUBACK left unconsumed in the inbox.
        client.write_all(&[0x40, 2, 0, 1]).unwrap();
        client.flush().unwrap();
        let mut first_ack = VecDeque::new();
        let deadline = Instant::now() + PATIENCE;
        while first_ack.is_empty() && Instant::now() < deadline {
            inbox.drain_into(&mut first_ack, 4);
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            first_ack.len(),
            1,
            "initial PUBACK should spend the 1 ACK credit"
        );

        // With 0 ACK credit left, a PINGREQ must still be read and reach the coordinator.
        client.write_all(&[0xc0, 0]).unwrap();
        client.flush().unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !incoming
            .iter()
            .any(|p| matches!(p, net::Incoming::Packet { first: 0xc0, .. }))
            && Instant::now() < deadline
        {
            runtime.peers[&generation]
                .io
                .drain_incoming(&mut incoming, 8);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            incoming
                .iter()
                .any(|p| matches!(p, net::Incoming::Packet { first: 0xc0, .. })),
            "TLS PINGREQ did not pass while shard ACK credit was zero: {incoming:?}"
        );
        incoming.clear();

        // Next send a second PUBACK followed by DISCONNECT: the PUBACK must park
        // until credit returns, and the DISCONNECT must not overtake it.
        client.write_all(&[0x40, 2, 0, 2, 0xe0, 0]).unwrap();
        client.flush().unwrap();
        thread::sleep(Duration::from_millis(40));
        runtime.peers[&generation]
            .io
            .drain_incoming(&mut incoming, 8);
        assert!(
            incoming.is_empty(),
            "TLS DISCONNECT overtook a parked unpaid PUBACK: {incoming:?}"
        );
        let mut more_acks = VecDeque::new();
        assert_eq!(inbox.drain_into(&mut more_acks, 4), 0);

        // Release the credit held by the first PUBACK -> second PUBACK reaches the shard
        // and DISCONNECT reaches the coordinator.
        first_ack.clear();
        let deadline = Instant::now() + PATIENCE;
        while (more_acks.is_empty() || incoming.is_empty()) && Instant::now() < deadline {
            inbox.drain_into(&mut more_acks, 4);
            runtime.peers[&generation]
                .io
                .drain_incoming(&mut incoming, 8);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(matches!(
            more_acks.pop_front(),
            Some(net::ShardIoEvent::AckPacket {
                first: 0x40,
                body,
                ..
            }) if body.as_slice() == [0, 2]
        ));
        assert!(
            incoming
                .iter()
                .any(|p| matches!(p, net::Incoming::Packet { first: 0xe0, .. })),
            "TLS DISCONNECT did not arrive after ACK credit returned: {incoming:?}"
        );
    });
}

/// One record that fits a read is taken by one `recv`: the read is short
/// and the TLS state holds no plaintext once its packets are parsed, so
/// the task rests with no confirming EAGAIN (`tls::Machine::short_rests`).
/// What the client sends after that is still read.
#[test]
fn a_tls_burst_that_fits_one_read_costs_one_read() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = tls_test_peer(runtime, directory);
        let mut incoming = VecDeque::new();
        let until = |runtime: &mut Runtime<'_>, incoming: &mut VecDeque<net::Incoming>, n| {
            let deadline = Instant::now() + PATIENCE;
            while incoming
                .iter()
                .filter(|p| matches!(p, net::Incoming::Packet { first: 0xc0, .. }))
                .count()
                < n
                && Instant::now() < deadline
            {
                runtime.peers[&generation].io.drain_incoming(incoming, 8);
                thread::sleep(Duration::from_millis(1));
            }
        };
        until(runtime, &mut incoming, 0);
        thread::sleep(Duration::from_millis(50));
        runtime.peers[&generation]
            .io
            .drain_incoming(&mut incoming, 8);
        incoming.clear();
        let before = runtime.peers[&generation].io.socket_reads();
        client.write_all(&[0xc0, 0, 0xc0, 0, 0xc0, 0]).unwrap();
        client.flush().unwrap();
        until(runtime, &mut incoming, 3);
        thread::sleep(Duration::from_millis(30));
        let reads = runtime.peers[&generation].io.socket_reads() - before;
        assert_eq!(
            incoming.len(),
            3,
            "the TLS burst was not read: {incoming:?}"
        );
        assert_eq!(reads, 1, "one read with data, no confirming EAGAIN");

        incoming.clear();
        client.write_all(&[0xc0, 0]).unwrap();
        client.flush().unwrap();
        until(runtime, &mut incoming, 1);
        assert_eq!(
            incoming.len(),
            1,
            "a TLS PINGREQ sent after a short read was not read: {incoming:?}"
        );
    });
}

/// Review finding P2: a short ciphertext read makes the TLS task take one
/// more turn, which is the only one before it rests: the readiness edge
/// was consumed. If that turn's `recv` is interrupted by a signal, it must
/// be asked again, as on plain TCP (`read_some`); taken as EAGAIN, the
/// task rests with the rest of the record readable and no new edge. Here
/// the record of a PINGREQ arrives whole under one edge, the first `recv`
/// takes five bytes of it (a short read) and the next is interrupted.
#[test]
fn a_tls_read_interrupted_after_a_short_read_is_asked_again() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = tls_test_peer(runtime, directory);
        thread::sleep(Duration::from_millis(50));
        let mut incoming = VecDeque::new();
        runtime.peers[&generation]
            .io
            .drain_incoming(&mut incoming, 8);
        incoming.clear();
        runtime.peers[&generation]
            .io
            .script_reads(&[net::ScriptedRead::AtMost(5), net::ScriptedRead::Interrupted]);
        client.write_all(&[0xc0, 0]).unwrap();
        client.flush().unwrap();
        let deadline = Instant::now() + PATIENCE;
        while incoming.is_empty() && Instant::now() < deadline {
            runtime.peers[&generation]
                .io
                .drain_incoming(&mut incoming, 8);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            matches!(
                incoming.front(),
                Some(net::Incoming::Packet { first: 0xc0, .. })
            ),
            "the PINGREQ whose read was interrupted after a short read was not read: {incoming:?}"
        );
    });
}

#[test]
fn tls_terminal_writer_cannot_discard_an_already_decoded_normal_disconnect() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = tls_test_peer(runtime, directory);
        runtime
            .connect(
                generation,
                will_connect(b"tls-ordered-normal", SessionExpiry::Never),
            )
            .unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty() && r.frames.is_empty()
        });
        assert_eq!(read_frame(&mut client).0, 0x20);
        let pings = net::INPUT_SLOTS + 1;
        let total = pings + 1;
        client.write_all(&[0xc0, 0].repeat(pings)).unwrap();
        client.write_all(&[0xe0, 0]).unwrap();
        client.flush().unwrap();
        // Retain the exact facts decoded by the real TLS task. No fact or
        // writer result is manufactured. Requeue through a bounded lane so the
        // reactor's bounded input turn leaves the normal DISCONNECT for next turn.
        let mut facts = Vec::with_capacity(total);
        for _ in 0..total {
            facts.push(
                runtime.peers[&generation]
                    .io
                    .incoming
                    .recv_timeout(PATIENCE)
                    .unwrap(),
            );
        }
        assert!(matches!(
            facts.last(),
            Some(net::Incoming::Packet { first: 0xe0, .. })
        ));
        // A reset ends the transport: the peer's end of input alone leaves it
        // open for output until the runtime closes it.
        socket2::SockRef::from(&client.sock)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);
        let deadline = Instant::now() + PATIENCE;
        while !runtime.peers[&generation].io.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime.peers[&generation].io.is_finished(),
            "real TLS task did not terminate"
        );
        let (sender, lane) = std::sync::mpsc::sync_channel(net::INPUT_SLOTS);
        let tail = facts.split_off(net::INPUT_SLOTS);
        for fact in facts {
            sender.send(fact).unwrap();
        }
        runtime.peers.get_mut(&generation).unwrap().io.incoming = lane.into();
        let forwarding = thread::spawn(move || {
            for fact in tail {
                if sender.send(fact).is_err() {
                    break;
                }
            }
        });
        until(runtime, |r| {
            !r.peers.contains_key(&generation)
                && r.closing_facts() == 0
                && !r.owner.session_status().lifecycle_pending
                && r.lifecycle_inflight.is_empty()
        });
        forwarding.join().unwrap();
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(
            state.wills.is_empty(),
            "a received normal DISCONNECT must cancel the exact durable Will even when the TLS writer has already terminated"
        );
        assert!(
            state.operations.values().all(|row| !matches!(
                row.decision,
                mqttiumd_store_api::Decision::Committed(CommitFacts::WillPublished { .. })
            )),
            "normal TLS disconnect admitted an unauthorized Will occurrence"
        );
    });
}

/// The frames a client still reads, then how its stream ends: `Ok(0)` for a
/// close_notify alert, the error kind of a transport that ended without one.
type TlsEnd = (Vec<(u8, Vec<u8>)>, Result<usize, std::io::ErrorKind>);

/// What a TLS client reads once the broker has ended the connection.
fn tls_end_of_stream(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    client: &mut rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
) -> TlsEnd {
    until(runtime, |r| {
        !r.peers.contains_key(&generation)
            && r.closing_facts() == 0
            && !r.owner.session_status().lifecycle_pending
            && r.lifecycle_inflight.is_empty()
    });
    let mut frames = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        match client.read(&mut byte) {
            Ok(1) => {
                let mut rest = [0u8; 1];
                client.read_exact(&mut rest).unwrap();
                let mut body = vec![0; usize::from(rest[0])];
                client.read_exact(&mut body).unwrap();
                frames.push((byte[0], body));
            }
            other => return (frames, other.map_err(|error| error.kind())),
        }
    }
}

fn published_wills(directory: &Path) -> usize {
    mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
        .unwrap()
        .operations
        .values()
        .filter(|row| {
            matches!(
                row.decision,
                mqttiumd_store_api::Decision::Committed(CommitFacts::WillPublished { .. })
            )
        })
        .count()
}

/// RFC 8446 §6.1: each party sends a close_notify alert before it closes its
/// write side, unless it has already sent an error alert. A client that
/// said DISCONNECT must be able to tell the end of the stream from a
/// truncation. The disconnection keeps its MQTT meaning: reason 0x00
/// discards the Will, reason 0x04 publishes it once.
#[test]
fn a_tls_client_reads_close_notify_after_its_disconnect() {
    for (disconnect, wills) in [(&[0xe0, 0][..], 0), (&[0xe0, 2, 4, 0][..], 1)] {
        with_runtime(128, |runtime, directory| {
            let (generation, mut client) = tls_test_peer(runtime, directory);
            runtime
                .connect(
                    generation,
                    will_connect(b"tls-clean-close", SessionExpiry::Never),
                )
                .unwrap();
            until(runtime, |r| {
                r.session_requests.is_empty() && r.frames.is_empty()
            });
            assert_eq!(read_frame(&mut client).0, 0x20);
            client.write_all(disconnect).unwrap();
            client.flush().unwrap();
            assert_eq!(
                tls_end_of_stream(runtime, generation, &mut client),
                (vec![], Ok(0)),
                "tls_closed_without_close_notify"
            );
            runtime.queue(Input::DiscoverWills).unwrap();
            runtime.drain_inputs().unwrap();
            until(runtime, |r| {
                !r.owner.will_status().reading
                    && !r.owner.will_status().admission_pending
                    && r.will_reads.is_none()
            });
            assert_eq!(published_wills(directory), wills);
        });
    }
}

/// The broker's own DISCONNECT is followed by close_notify too: the client
/// reads the reason, then the end of the stream.
#[test]
fn a_tls_client_reads_the_broker_disconnect_and_then_close_notify() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = tls_test_peer(runtime, directory);
        runtime
            .connect(generation, connect_packet(b"tls-refused"))
            .unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty() && r.frames.is_empty()
        });
        assert_eq!(read_frame(&mut client).0, 0x20);
        // A QoS 0 PUBLISH with the DUP flag is a Malformed Packet.
        client.write_all(&[0x38, 4, 0, 1, b't', 0]).unwrap();
        client.flush().unwrap();
        assert_eq!(
            tls_end_of_stream(runtime, generation, &mut client),
            (vec![(0xe0, vec![0x81, 0])], Ok(0)),
            "tls_closed_without_close_notify"
        );
    });
}

/// A client that closes TLS first, without an MQTT DISCONNECT, is answered
/// with close_notify, and its Will is published: the transport ended
/// without a normal disconnection.
#[test]
fn a_tls_client_that_sends_close_notify_first_is_answered_with_close_notify() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = tls_test_peer(runtime, directory);
        runtime
            .connect(
                generation,
                will_connect(b"tls-closes-first", SessionExpiry::Never),
            )
            .unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty() && r.frames.is_empty()
        });
        assert_eq!(read_frame(&mut client).0, 0x20);
        client.conn.send_close_notify();
        client.conn.complete_io(&mut client.sock).unwrap();
        assert_eq!(
            tls_end_of_stream(runtime, generation, &mut client),
            (vec![], Ok(0)),
            "tls_close_notify_not_answered"
        );
        runtime.queue(Input::DiscoverWills).unwrap();
        runtime.drain_inputs().unwrap();
        until(runtime, |r| {
            !r.owner.will_status().reading
                && !r.owner.will_status().admission_pending
                && r.will_reads.is_none()
        });
        assert_eq!(published_wills(directory), 1);
    });
}

#[test]
fn blocked_output_and_full_input_preserve_independent_work_and_reconnect_credit() {
    for reverse in [false, true] {
        with_runtime(128, |runtime, directory| {
            let first = peer(runtime);
            let second = peer(runtime);
            let ((slow, mut receiver_a), (publisher, mut source)) = if reverse {
                (second, first)
            } else {
                (first, second)
            };
            let (subscriber, mut receiver_b) = peer(runtime);
            let slow_name = b"pressure-slow";
            for (generation, name, socket) in [
                (slow, slow_name.as_slice(), &mut receiver_a),
                (publisher, b"pressure-source".as_slice(), &mut source),
                (
                    subscriber,
                    b"pressure-subscriber".as_slice(),
                    &mut receiver_b,
                ),
            ] {
                let mut connect = connect_packet(name);
                if generation == slow {
                    connect.receive_maximum = 1;
                }
                runtime.connect(generation, connect).unwrap();
                until(runtime, |state| {
                    state.session_requests.is_empty() && state.frames.is_empty()
                });
                assert_eq!(read_frame(socket).0, 0x20);
            }
            for (generation, topic, socket) in [
                (slow, b'a', &mut receiver_a),
                (subscriber, b't', &mut receiver_b),
            ] {
                runtime
                    .packet(generation, 0x82, vec![0, 1, 0, 0, 1, topic, 1])
                    .unwrap();
                until(runtime, |state| {
                    state.inflight.is_empty() && state.inputs.is_empty()
                });
                assert_eq!(read_frame(socket).0, 0x90);
            }

            let session = runtime.peers[&slow].session.unwrap();
            let old_connection = ConnectionKey {
                generation: slow,
                session,
            };
            let first_id = OutboundPacketId::new(1).unwrap();
            let sqlite = directory.join("store.sqlite");
            let mut initial = publish_body(6);
            initial[2] = b'a';
            runtime.packet(publisher, 0x32, initial).unwrap();
            until_without_socket_receipts(runtime, |state| {
                state.ack_target(old_connection, first_id).is_some()
            });
            let old_target = runtime.ack_target(old_connection, first_id).unwrap();
            let (first, body) = read_frame(&mut receiver_a);
            assert_eq!(first, 0x32);
            assert_eq!(body, [0, 1, b'a', 0, 1, 0, b'v']);
            assert_eq!(read_frame(&mut source), (0x40, vec![0, 6]));

            // Take the real socket receipt before the reactor can see it.
            let wire = &runtime.peers[&slow].io.written;
            let old_completion = loop {
                match wire.recv_timeout(PATIENCE).unwrap() {
                    net::Written::Complete {
                        correlation: Some((effect, connection)),
                        bytes,
                    } if effect == old_target.frame && connection == old_connection => {
                        break bytes;
                    }
                    net::Written::Complete { .. } => {}
                    other => panic!("unexpected old write observation: {other:?}"),
                }
            };
            assert!(runtime.frames.contains_key(&old_target.frame));

            let (blocked, held) = std::sync::mpsc::sync_channel(net::OUTPUT_SLOTS);
            for _ in 0..net::OUTPUT_SLOTS {
                blocked
                    .try_send(net::Write {
                        expiry: None,
                        correlation: None,
                        bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
                        payload: None,
                        report: net::WriteReport::Complete,
                        live: None,
                    })
                    .unwrap();
            }
            let _old_sender = std::mem::replace(
                &mut runtime.peers.get_mut(&slow).unwrap().io.outgoing,
                blocked.into(),
            );
            for id in [1, 2] {
                let mut body = publish_body(id);
                body[2] = b'x';
                runtime.packet(slow, 0x32, body).unwrap();
            }
            let held_acks = |r: &Runtime<'_>| {
                r.owner
                    .outbox()
                    .pending()
                    .filter_map(|effect| match effect.effect() {
                        Effect::EmitFrame {
                            connection,
                            frame: OutboundFrame::Puback { packet_id, .. },
                            ..
                        } if connection.generation == slow => Some((effect.id(), packet_id.get())),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            };
            until(runtime, |state| {
                held_acks(state).len() == 2
                    && state.inflight.is_empty()
                    && state.work_reads.is_empty()
                    && state.inputs.is_empty()
            });
            let pending = held_acks(runtime);
            assert_eq!(
                pending.iter().map(|(_, id)| *id).collect::<Vec<_>>(),
                [1, 2]
            );
            for _ in 0..3 {
                runtime.dispatch().unwrap();
                assert_eq!(held_acks(runtime), pending);
            }

            // The Will inventory is read only while a read is owed: the
            // start owes one, which may not have run yet when the fixture
            // reaches this point. That read, and only it, starts here.
            let owed = runtime.will_reads.is_some() || runtime.owner.will_discovery_owed();
            runtime.queue(Input::DiscoverWills).unwrap();
            runtime.drain_inputs().unwrap();
            assert_eq!(runtime.will_reads.is_some(), owed);
            // Finish the unrelated read through the normal writer adapter
            // before intercepting the real admission result on that channel.
            until_without_socket_receipts(runtime, |state| {
                state.will_reads.is_none()
                    && state.work_reads.is_empty()
                    && state.control_inputs.is_empty()
                    && state.inputs.is_empty()
            });
            // No other Will read is owed: none can answer on that channel.
            assert!(!runtime.owner.will_discovery_owed());

            runtime.packet(publisher, 0x32, publish_body(7)).unwrap();
            runtime.drain_inputs().unwrap();
            let reply = runtime
                .writer
                .threaded_mut()
                .receiver
                .recv_timeout(PATIENCE)
                .unwrap();
            let Response::Store {
                effect,
                reply:
                    StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::PublicationAdmitted {
                        ..
                    })),
                ..
            } = &reply
            else {
                panic!("expected the real committed B admission");
            };
            let committed_effect = *effect;
            assert!(runtime.inflight.contains_key(&committed_effect));
            let (replay, ready) = crate::wake::bounded(1);
            replay.try_send(reply).unwrap();
            let writer = std::mem::replace(&mut runtime.writer.threaded_mut().receiver, ready);
            // Two clients share the lane, which one alone never fills in a run:
            // a turn takes at most 32 such packets of it, after its receipts.
            // Here no receipt is taken before the last PINGREQ is answered, and
            // a transport whose receipts fill their lane ends its connection.
            const { assert!(ORDINARY_INPUTS.div_ceil(2) < net::WRITTEN_SLOTS) };
            share_ordinary_inputs(runtime, &[publisher, subscriber]);
            assert_eq!(runtime.ordinary_room(), 0);
            assert_eq!(runtime.inputs.len(), ORDINARY_INPUTS);
            let progress_started = Instant::now();
            runtime.writer_results().unwrap();
            runtime.writer.threaded_mut().receiver = writer;
            assert!(!runtime.inflight.contains_key(&committed_effect));
            assert_eq!(runtime.ordinary_room(), 0);
            assert_eq!(runtime.writer_input_count(), 1);
            until(runtime, |state| {
                state
                    .awaited_acks()
                    .iter()
                    .any(|(key, _)| key.generation == subscriber)
            });
            // The order and content of the output are what is asserted;
            // how many frames the passes above had already queued is not.
            for order in 0..ORDINARY_INPUTS {
                let client = if order % 2 == 0 {
                    &mut source
                } else {
                    &mut receiver_b
                };
                assert_eq!(served_frame(runtime, client), (0xd0, vec![]));
            }
            assert_eq!(served_frame(runtime, &mut source), (0x40, vec![0, 7]));
            let (first, body) = served_frame(runtime, &mut receiver_b);
            assert_eq!((first, body[2], body[6]), (0x32, b't', b'v'));
            let b_id = u16::from_be_bytes([body[3], body[4]]);
            let independent_micros = progress_started.elapsed().as_micros();
            assert_eq!(held_acks(runtime), pending);
            let b_ack = dequeue_puback(runtime, subscriber, &mut receiver_b, b_id);
            runtime.queue(b_ack).unwrap();
            until(runtime, |state| {
                state.inputs.is_empty() && state.ack_inputs.is_empty() && state.inflight.is_empty()
            });

            let before = mqttiumd_store_sqlite::SqliteStore::inspect(&sqlite).unwrap();
            assert_eq!((before.obligations.len(), before.outbound.len()), (1, 1));
            assert_eq!(
                before.outbound[&old_target.delivery].claim,
                old_target.claim
            );
            receiver_a.shutdown(std::net::Shutdown::Both).unwrap();
            until(runtime, |state| {
                !state.peers.contains_key(&slow) && state.closing_facts() == 0
            });
            assert_eq!(held.try_iter().count(), net::OUTPUT_SLOTS);
            let offline = mqttiumd_store_sqlite::SqliteStore::inspect(&sqlite).unwrap();
            assert_eq!(offline.outbound, before.outbound);
            assert_eq!(offline.obligations, before.obligations);

            let (resumed, mut receiver) = peer(runtime);
            let mut reconnect = connect_packet(slow_name);
            reconnect.receive_maximum = 1;
            runtime.connect(resumed, reconnect).unwrap();
            until(runtime, |state| state.session_requests.is_empty());
            let (kind, connack) = read_frame(&mut receiver);
            assert_eq!((kind, &connack[..2]), (0x20, &[1, 0][..]));
            assert_eq!(runtime.peers[&resumed].session, Some(session));
            let current = ConnectionKey {
                generation: resumed,
                session,
            };
            until(runtime, |state| {
                state.ack_target(current, first_id).is_some()
            });
            assert_eq!(
                read_frame(&mut receiver),
                (0x3a, vec![0, 1, b'a', 0, 1, 0, b'v'])
            );
            let new_target = runtime.ack_target(current, first_id).unwrap();
            assert_eq!(
                (old_target.delivery, old_target.claim),
                (new_target.delivery, new_target.claim)
            );
            assert_ne!(old_target.frame, new_target.frame);

            let mut next = publish_body(8);
            next[2] = b'a';
            next[6] = b'w';
            runtime.packet(publisher, 0x32, next).unwrap();
            until(runtime, |state| {
                state.inflight.is_empty() && state.inputs.is_empty()
            });
            assert_eq!(read_frame(&mut source), (0x40, vec![0, 8]));
            let waiting = mqttiumd_store_sqlite::SqliteStore::inspect(&sqlite).unwrap();
            assert_eq!((waiting.obligations.len(), waiting.outbound.len()), (2, 1));
            runtime
                .written_complete(old_target.frame, old_connection, old_completion)
                .unwrap();
            runtime
                .queue(Input::FrameResult {
                    effect: old_target.frame,
                    connection: old_connection,
                    progress: FrameProgress::Written {
                        confirmed: old_completion as u64,
                        total: old_completion as u64,
                    },
                })
                .unwrap();
            runtime.packet(resumed, 0xc0, vec![]).unwrap();
            runtime.drain_inputs().unwrap();
            assert_eq!(read_frame(&mut receiver), (0xd0, vec![]));
            assert_eq!(
                runtime.owner.puback_target(current, first_id),
                Some(new_target)
            );
            let after_late = mqttiumd_store_sqlite::SqliteStore::inspect(&sqlite).unwrap();
            assert_eq!(after_late.outbound, waiting.outbound);
            assert_eq!(after_late.obligations, waiting.obligations);

            let genuine = dequeue_puback(runtime, resumed, &mut receiver, 1);
            runtime.queue(genuine).unwrap();
            until(runtime, |state| {
                state
                    .owner
                    .puback_target(current, first_id)
                    .is_some_and(|target| target != new_target)
            });
            assert_eq!(
                read_frame(&mut receiver),
                (0x32, vec![0, 1, b'a', 0, 1, 0, b'w'])
            );
            let final_ack = dequeue_puback(runtime, resumed, &mut receiver, 1);
            runtime.queue(final_ack).unwrap();
            until(runtime, |state| {
                state.inflight.is_empty()
                    && state.inputs.is_empty()
                    && state.owner.puback_target(current, first_id).is_none()
            });
            let final_state = mqttiumd_store_sqlite::SqliteStore::inspect(&sqlite).unwrap();
            assert!(final_state.outbound.is_empty() && final_state.obligations.is_empty());
            eprintln!(
                "progression witness {}",
                json!({
                    "reversed": reverse,
                    "slow_generation": slow.get(),
                    "publisher_generation": publisher.get(),
                    "resumed_generation": resumed.get(),
                    "ordinary_input_count": ORDINARY_INPUTS,
                    "actual_writer_reply": effect_text(committed_effect),
                    "held_frames": pending.iter().map(|(effect, mid)| (effect_text(*effect), *mid)).collect::<Vec<_>>(),
                    "repeated_dispatch_passes": 3,
                    "independent_subscriber_micros": independent_micros,
                    "independent_publisher_puback": 7,
                    "independent_subscriber_packet_id": b_id,
                    "session_present": true,
                    "replay_dup": true,
                    "packet_id": 1,
                    "original_frame": effect_text(old_target.frame),
                    "resumed_frame": effect_text(new_target.frame),
                    "late_written_bytes": old_completion,
                    "outgoing_claims_before_and_after_old_callback": [
                        waiting.outbound.len(),
                        after_late.outbound.len(),
                    ],
                    "obligations_before_and_after_old_callback": [
                        waiting.obligations.len(),
                        after_late.obligations.len(),
                    ],
                    "final_claims": final_state.outbound.len(),
                    "final_obligations": final_state.obligations.len(),
                })
            );
        });
    }
}

/// A runtime on a direct (in-thread) volatile store, recovered, as the
/// product runs it without shards: `effect_box` places in the core's box.
fn direct_runtime<'a>(
    direct: &'a mut DirectWriter,
    boot: crate::writer::Boot,
    events: Events,
    effect_box: usize,
    max_exchanges: u32,
    limits: Limits,
) -> Runtime<'a> {
    let (incarnation, epoch) = (boot.grant.incarnation(), boot.grant.epoch());
    let mut authority = OwnerAuthority::from_grant(boot.grant, NonZeroU32::MIN).unwrap();
    let outbox = authority
        .create_outbox(
            LogicalOwnerId::new(0),
            NonZeroUsize::new(effect_box).unwrap(),
            nz(65536),
        )
        .unwrap();
    let mut owner = Owner::new(
        OwnerConfig {
            max_sessions: nz(DIRECT_SESSIONS.with(std::cell::Cell::get)),
            max_routes: nz(128),
            max_exchanges: nz(max_exchanges),
            max_deliveries: nz(max_exchanges),
            session_qos2_exchanges: nz(crate::settings::DEFAULT_INFLIGHT.into()),
            account: AccountId::new(1),
            outgoing_bytes: OUTGOING_BYTES.with(std::cell::Cell::get).unwrap_or(1 << 26),
            payload_bytes: PayloadBytes::new(4 * 1024 * 1024),
            resolution_delay: LogicalDuration::new(10000),
            retained_operations: nz(128),
            remembered_connections: nz(8),
            filter_key: FilterKey::new([7; 16]),
        },
        outbox,
    )
    .unwrap();
    owner.watch_bindings();
    owner.set_open_resolution_delay(open_resolution_delay());
    owner.set_retained_in_flight(
        retained_in_flight(limits.in_flight, boot.storage_mode),
        4 << 20,
    );
    owner.enable_inline_claims();
    let mut runtime = Runtime {
        progress: 0,
        wake: crate::wake::Wake::new(),
        limits,
        listeners: crate::security::ListenerRuntime::single(None),
        security: None,
        access: std::sync::Arc::new(mqttiumd_contract::access::AllowAll),
        reload: Default::default(),
        auth: crate::auth::gate::AuthState::new(
            vec![crate::auth::gate::ListenerAuth::native()],
            super::CONNECT_DEADLINE,
        ),
        message_expiry_request: None,
        message_expiry_retry: false,
        message_expiry_retry_attempts: 0,
        message_expiry_deferred: super::wait_bound::OwedInstant::NONE,
        message_expiry_observation: None,
        message_expiry_after: None,
        message_expiry_scan: Instant::now(),
        wait_bound: std::cell::Cell::default(),
        message_expiry_input: None,
        message_scan_left: false,
        session_scan_left: false,
        pass_now: None,
        counters_due: super::wait_bound::OwedInstant::NONE,
        local_tallies: events.local_tallies(),
        message_expiry_refused: false,
        message_expiry_blocked: false,
        will_barrier_blocked: false,
        last_refusal: None,
        peer_deadlines: Default::default(),
        message_last_time: None,
        last_message_clock_sync: Instant::now(),
        message_clock_needed: true,
        clock: boot.clock,
        civil: boot.civil,
        system_clock: boot.system_clock,
        clock_anchor: boot.clock_anchor,
        clock_checkpoint: None,
        clock_checkpoint_deferred: super::wait_bound::OwedInstant::NONE,
        last_clock_checkpoint: Instant::now(),
        anchor_used: false,
        checkpoint_degraded: false,
        expiry_timers: BTreeMap::new(),
        session_deadlines: SessionDeadlines::default(),
        lifecycle: super::lifecycle_queue::waiting::LifecycleQueue::default(),
        last_expiry_inventory: None,
        owner,
        _authority: authority,
        shards: None,
        shard_notices: Vec::new(),
        pending_suback_notify: SegmentedSet::default(),
        incarnation,
        epoch,
        writer: StoreHandle::Direct(direct),
        events,
        peers: PeerTable::new(16),
        topic_cache: codec::TopicCache::new(),
        ready_peers: net::ReadyQueue::new(),
        room_wanted: true,
        input_room: Arc::new(net::InputRoom::new(usize::MAX, net::PACKET_ROOM)),
        admitted_of: Vec::new(),
        ready_raw: Vec::new(),
        pending_peers: PendingPeers::new(16),
        capacity_waiters: 0,
        retiring: Retiring::default(),
        newcomers: Vec::new(),
        first_lane: 0,
        stopping: false,
        session_ids: boot.sessions.values().map(|s| s.id).collect(),
        session_revisions: SegmentedMap::default(),
        sessions: boot.sessions.into(),
        session_requests: SessionRequests::new(),
        will_connects: BTreeMap::new(),
        closing_generations: BTreeMap::new(),
        incumbents: SegmentedMap::default(),
        will_reads: None,
        writer_pending: page_quota(limits.in_flight),
        last_will_deferred: None,
        next_session_request: 0,
        generation: ConnectionGeneration::new(0),
        peer_cursor: 0,
        peer_keys: Vec::new(),
        scratch_incoming: VecDeque::new(),
        scratch_written: Vec::new(),
        scratch_progress: Vec::new(),
        scratch_responses: Vec::new(),
        queue_dropped: crate::runtime::QueueDroppedJournal::new(16),
        sink_close: Vec::new(),
        sink_output_ended: Vec::new(),
        sink_mark_pending: Vec::new(),
        sink_work_targets: Vec::new(),
        sink_attach_ready: Vec::new(),
        sink_suback_ready: Vec::new(),
        inputs: Ordered::default(),
        ack_inputs: Ordered::default(),
        ack_streak: 0,
        releases: Releases::default(),
        control_inputs: Lane::default(),
        closing_inputs: Closes::new(16),
        terminal_inputs: Results::default(),
        terminal_effects: ScopedSeqMap::new(),
        deferred_inputs: VecDeque::new(),
        deferred_by_conn: SegmentedMap::default(),
        business_reserve: limits.control_reserve(),
        deferred_route_packets: 0,
        effects_awaited: false,
        deferred_retries: 0,
        deferred_refusal: None,
        wide: Default::default(),
        others_went: false,
        will_read_waits: false,
        progress_at: super::peer_deadlines::Progress {
            credit: Instant::now(),
            line: Instant::now(),
        },
        #[cfg(test)]
        force_result_capacity: None,
        #[cfg(test)]
        force_packet_capacity: None,
        #[cfg(test)]
        force_ack_capacity: None,
        #[cfg(test)]
        forced_release_owed: false,
        #[cfg(test)]
        force_pubrec_capacity: None,
        #[cfg(test)]
        hold_delivery_claimed: false,
        hold_effects: false,
        hold_inbound_released: false,
        #[cfg(test)]
        hold_receipts_collected: false,
        #[cfg(test)]
        hold_will_page: false,
        #[cfg(test)]
        hold_barrier_of: None,
        hold_lifecycle_plan: false,
        #[cfg(test)]
        held_barrier: None,
        #[cfg(test)]
        force_result_slots: None,
        #[cfg(test)]
        force_work_capacity: None,
        #[cfg(test)]
        held_results: Vec::new(),
        #[cfg(test)]
        selection_trace: None,
        #[cfg(feature = "model-trace")]
        takeover_trace: None,
        timers: crate::runtime::timers::Timers::default(),
        inflight: ScopedSeqMap::new(),
        inflight_route_ops: ScopedSeqMap::new(),
        lifecycle_inflight: BTreeMap::new(),
        reply_pools: crate::writer::permits::ReplyPools::new(),
        answer_permits: Vec::new(),
        lifecycle_room_waits: false,
        lifecycle_settle_due: false,
        lifecycle_extra_steps: 0,
        lifecycle_plans: Vec::new(),
        reply_room_waits: false,
        scratch_lifecycle_ops: Vec::new(),
        outbox_lifecycle_resolves: BTreeSet::new(),
        control_barriers_answered: 0,
        last_session_change: None,
        batch_session_changes: Vec::new(),
        session_cardinality_dirty: false,
        last_session_cardinality: None,
        work_reads: ScopedSeqMap::new(),
        page_permits: ScopedSeqMap::new(),
        read_line: ReadLine::new(16),
        room: RoomWatch::default(),
        pending_work: Turns::new(16),
        queued_work_sessions: SegmentedSet::default(),
        cached_bindings: SegmentedMap::default(),
        bindings_dirty: true,
        rebound: Vec::new(),
        scratch_rebound: Vec::new(),
        timers_dirty: false,
        receipt_pressure_blocked: false,
        last_work_scan: Instant::now(),
        last_will_scan: Instant::now(),
        last_maintenance_flush: Instant::now(),
        maintenance_needed: false,
        maintenance_asked: None,
        #[cfg(feature = "test-hooks")]
        work_cache: BTreeMap::new(),
        #[cfg(feature = "test-hooks")]
        deferred_work: VecDeque::new(),
        #[cfg(feature = "test-hooks")]
        emission_barriers: VecDeque::new(),
        #[cfg(feature = "test-hooks")]
        last_consume_result: None,
        started: Instant::now(),
        #[cfg(feature = "test-hooks")]
        captured: None,
        #[cfg(feature = "test-hooks")]
        hooks: Hooks::default(),
        #[cfg(feature = "test-hooks")]
        deferred_ack: None,
        #[cfg(feature = "test-hooks")]
        deferred_ack_used: false,
        retained_output: Default::default(),
        frames: ScopedSeqMap::new(),
        puback_observation: 0,
        #[cfg(feature = "test-hooks")]
        copied_puback: None,
        #[cfg(feature = "test-hooks")]
        deferred_outgoing_written: None,
        #[cfg(feature = "test-hooks")]
        copied_outgoing_frame: None,
        #[cfg(feature = "test-hooks")]
        last_finish_result: None,
        #[cfg(feature = "test-hooks")]
        copied_session_change: None,
        #[cfg(feature = "test-hooks")]
        copied_session_close: None,
    };
    runtime.events.notify(&runtime.wake);
    let mut cursor = None;
    loop {
        let Some(Response::Recovery(page)) = runtime.writer.exec_recovery(cursor).unwrap() else {
            panic!("direct recovery response");
        };
        let page = page.unwrap();
        cursor = page.next;
        runtime
            .queue(Input::Recovery {
                facts: page.facts,
                last: cursor.is_none(),
            })
            .unwrap();
        runtime.drain_inputs().unwrap();
        if cursor.is_none() {
            break;
        }
    }
    assert!(!runtime.owner.is_recovering());
    runtime
}

#[test]
fn direct_volatile_store_commits_inline_and_saves_snapshot() {
    let directory = Directory::new();
    let db_path = directory.0.join("direct.sqlite");
    let events =
        Events::open_at(&directory.0.join("events.jsonl"), crate::events::Level::Ops).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let (mut direct, boot) = DirectWriter::open(
        &mqttiumd_store_api::progress::Progress::default(),
        db_path.clone(),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        None,
        false,
        crate::writer::StorageMode::Volatile {
            snapshot_interval: Some(Duration::from_secs(60)),
        },
        crate::writer::limits(crate::writer::STORED_BYTES).into(),
        crate::session_time::ClockStart::DEFAULT,
    )
    .unwrap();
    let mut runtime = direct_runtime(&mut direct, boot, events, 128, 128, Limits::BOUNDED);

    // Connect persistent subscriber & publisher, subscribe, publish QoS 1 inline.
    let (sub_gen, mut sub_sock) = peer(&mut runtime);
    let mut sub_conn = connect_packet(b"direct-sub");
    sub_conn.clean_start = false;
    sub_conn.expiry = SessionExpiry::Never;
    runtime.connect(sub_gen, sub_conn).unwrap();
    until(&mut runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut sub_sock).0, 0x20);
    // Subscribe to topic "t" at QoS 1.
    runtime
        .packet(sub_gen, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
        .unwrap();
    until(&mut runtime, |r| r.frames.is_empty() && r.inputs.is_empty());
    assert_eq!(read_frame(&mut sub_sock).0, 0x90);

    let (pub_gen, mut pub_sock) = peer(&mut runtime);
    runtime
        .connect(pub_gen, connect_packet(b"direct-pub"))
        .unwrap();
    until(&mut runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut pub_sock).0, 0x20);

    // Publish QoS 1 on "t" with retained=true so snapshot verification observes it.
    runtime
        .packet(pub_gen, 0x33, vec![0, 1, b't', 0, 7, 0, b'o', b'k'])
        .unwrap();
    runtime.drain_inputs().unwrap();
    // Synchronous DirectWriter resolves Persist + emits PUBACK + EmitPublish in one pass,
    // with zero inflight commands and zero armed timers for the resolved admission!
    assert!(runtime.inflight.is_empty());
    assert!(runtime.timers.is_empty());
    assert_eq!(read_frame(&mut pub_sock), (0x40, vec![0, 7]));
    let (first, body) = read_frame(&mut sub_sock);
    assert_eq!(first & 0xf6, 0x32);
    assert!(body.ends_with(b"ok"));

    // Cleanly close peers and persist atomic SQLite snapshot on finish().
    runtime.shutdown_within(PATIENCE).unwrap();
    for (_, p) in std::mem::take(&mut runtime.peers) {
        p.io.close();
        runtime.retiring.push(p.io);
    }
    let deadline = Instant::now() + PATIENCE;
    for mut p in std::mem::take(&mut runtime.retiring) {
        while !p.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        assert!(p.join_finished());
    }
    drop(runtime);
    let ending = mqttiumd_store_api::progress::Progress::default();
    direct.finish(&ending).unwrap();
    assert!(ending.steps() > 0, "the last image advanced unseen");

    let saved = mqttiumd_store_sqlite::SqliteStore::inspect(&db_path).unwrap();
    assert!(
        saved.retained.contains_key(b"t".as_slice()),
        "shutdown snapshot must preserve retained message committed via DirectWriter"
    );
    assert!(
        saved
            .sessions
            .values()
            .any(|s| s.client_id == b"direct-sub"),
        "shutdown snapshot must preserve persistent subscriber session"
    );
}

/// What may go ahead of a publication that waits for a slot of the window:
/// only the PUBREL of another exchange. A PUBREL whose identifier is the
/// one of a waiting PUBLISH keeps its place, as does every other packet.
#[test]
fn only_the_pubrel_of_another_exchange_goes_ahead_of_a_waiting_publication() {
    with_runtime(128, |runtime, _| {
        let (generation, _client) = peer(runtime);
        let Ok(Packet::Core(waiting)) =
            codec::decode_for(codec::Version::V311, 0x34, b"\0\x01t\0\x09payload", BOUNDS)
        else {
            panic!("QoS 2 PUBLISH")
        };
        let peer = runtime.peers.get_mut(&generation).unwrap();
        // The packets below are MQTT 3.1.1 ones, as the connection's.
        peer.version = Some(codec::Version::V311);
        peer.cold_mut().deferred_publish = Some(DeferredPublish {
            packet: waiting,
            ingress_order: 9,
        });
        let raw = |first: u8, body: &[u8]| {
            (
                first,
                net::FrameBytes::from_slice(body),
                Err(crate::session_time::TimeError::ClockUnavailable),
            )
        };
        assert!(peer.overtakes_deferred(0x62, &[0, 1]));
        assert!(
            !peer.overtakes_deferred(0x62, &[0, 9]),
            "its own PUBLISH waits"
        );
        for (first, body) in [
            (0x40, &[0, 1][..]),
            (0x50, &[0, 1][..]),
            (0x70, &[0, 1][..]),
            (0xc0, &[][..]),
            (0xe0, &[][..]),
            (0x30, b"\0\x01tpayload"),
            (0x82, b"\0\x02\0\x01t\x01"),
            (0x62, &[0][..]),
        ] {
            assert!(!peer.overtakes_deferred(first, body), "{first:#04x}");
        }
        peer.keep_behind(raw(0x34, b"\0\x01t\0\x05payload"))
            .unwrap();
        assert!(
            !peer.overtakes_deferred(0x62, &[0, 5]),
            "a PUBLISH kept behind"
        );
        assert!(peer.overtakes_deferred(0x62, &[0, 6]));
        assert_eq!(raw_publish_id(0x34, b"\0\x01t\0\x05payload"), Some(5));
        assert_eq!(raw_publish_id(0x32, b"\0\x01t\x01\x02"), Some(0x0102));
        assert_eq!(raw_publish_id(0x30, b"\0\x01t\0\x05payload"), None);
        assert_eq!(raw_publish_id(0x34, b"\0\x01t\0"), None);
        assert_eq!(raw_publish_id(0x62, &[0, 5]), None);

        // The bound: a number of packets, and the bytes of one largest packet.
        for _ in 1..BEHIND_PACKETS {
            peer.keep_behind(raw(0xc0, &[])).unwrap();
        }
        assert!(
            peer.keep_behind(raw(0xc0, &[])).is_err(),
            "a number of packets"
        );
        peer.cold_mut().behind = Behind::default();
        let large = vec![0u8; BEHIND_BYTES];
        peer.keep_behind(raw(0x30, &large)).unwrap();
        assert!(
            peer.keep_behind(raw(0x30, &[0])).is_err(),
            "bytes of one packet"
        );
        // What leaves gives its room back; what is put back takes it again, and
        // its identifier with it.
        let behind = &mut peer.cold_mut().behind;
        let packet = behind.pop_front().unwrap();
        assert!(behind.is_empty() && behind.has_room(BEHIND_BYTES));
        behind.put_back(packet);
        assert!(!behind.has_room(1));
        behind.pop_front();
        behind.keep(raw(0x34, b"\0\x01t\0\x05payload")).unwrap();
        let packet = behind.pop_front().unwrap();
        assert!(!behind.publishes(5));
        behind.put_back(packet);
        assert!(behind.publishes(5) && !behind.publishes(6));
        assert_eq!(size_of::<behind::Packet>(), 56);
    });
}

/// A PUBREL judges each packet kept behind once: the connection ends on the
/// one that came since, whatever came before it, and at its place.
#[test]
fn a_pubrel_judges_what_came_behind_since_the_last_one() {
    with_runtime(16, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(
                generation,
                codec::Connect {
                    version: codec::Version::V311,
                    ..connect_packet(b"judged-once")
                },
            )
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0x20, vec![0, 0]));
        for id in 1..=crate::settings::DEFAULT_INFLIGHT as u8 + 1 {
            runtime
                .packet(generation, 0x34, vec![0, 1, b't', 0, id, b'v'])
                .unwrap();
        }
        let observed = Ok(MessageTime { logical: 0 });
        let keep = |runtime: &mut Runtime<'_>, first: u8, body: &[u8]| {
            let peer = runtime.peers.get_mut(&generation).unwrap();
            assert!(peer.deferred_publish().is_some());
            let body = net::FrameBytes::from_slice(body);
            peer.keep_behind((first, body, observed)).unwrap();
        };
        let judged = |runtime: &Runtime<'_>| {
            let cold = runtime.peers[&generation].cold.as_deref().unwrap();
            cold.behind.judged()
        };
        for kept in 1..=3 {
            keep(runtime, 0xc0, &[]);
            assert!(runtime.blocking_decision(generation).is_none());
            assert_eq!(judged(runtime), kept);
        }
        let cold = runtime.peers.get_mut(&generation).unwrap().cold_mut();
        assert!(cold.behind.pop_front().is_some());
        assert_eq!(judged(runtime), 2);
        keep(runtime, 0xc0, &[]);
        keep(runtime, 0xc0, &[0]);
        for _ in 0..2 {
            let (at, decision) = runtime.blocking_decision(generation).unwrap();
            assert_eq!((at, decision.code()), (3, "packet_refused"));
            assert_eq!(judged(runtime), 2, "what decides is judged again");
        }
    });
}

/// Upstream ticket 3542 on this broker: an UNSUBACK the client's output has
/// no room for. The effect of the UNSUBSCRIBE is committed, the
/// acknowledgement stays owed while the output is full, the connection is
/// not closed, and the client reads it with the identifier of its request
/// once room returns: for a filter it had, for a filter it never had
/// (MQTT-3.10.4-5), and for a request of more filters than one unit
/// request, which the runtime acknowledges once (MQTT-3.10.4-4, -6).
#[test]
fn an_unsuback_owed_while_the_output_is_full_is_delivered_when_room_returns() {
    with_runtime(128, |runtime, directory| {
        let routes = |directory: &Path| {
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                .unwrap()
                .routes
                .len()
        };
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"unsuback-output-full"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        // One filter, then nine more in one request.
        let many: Vec<[u8; 2]> = (0..9).map(|index| [b'f', b'0' + index]).collect();
        let mut subscribe = vec![0, 2, 0];
        for filter in &many {
            subscribe.extend_from_slice(&[0, 2, filter[0], filter[1], 1]);
        }
        for (body, granted) in [(vec![0, 1, 0, 0, 1, b't', 1], 1), (subscribe, 9)] {
            runtime.packet(generation, 0x82, body).unwrap();
            let (first, suback) = served_frame(runtime, &mut client);
            assert_eq!((first, suback.len()), (0x90, 3 + granted));
        }
        until(runtime, |r| {
            r.inflight.is_empty() && r.inputs.is_empty() && r.frames.is_empty()
        });
        assert_eq!(routes(directory), 10);

        let mut unsubscribe_many = vec![0, 9, 0];
        for filter in &many {
            unsubscribe_many.extend_from_slice(&[0, 2, filter[0], filter[1]]);
        }
        for (name, body, routes_after, unsuback) in [
            (
                "a filter it had",
                vec![0, 7, 0, 0, 1, b't'],
                9,
                vec![0, 7, 0, 0x00],
            ),
            (
                "a filter it never had",
                vec![0, 8, 0, 0, 1, b'u'],
                9,
                vec![0, 8, 0, 0x11],
            ),
            (
                "nine filters in one request",
                unsubscribe_many,
                0,
                [&[0, 9, 0][..], &[0x00; 9][..]].concat(),
            ),
        ] {
            // The output lane of the client has no room: a full substitute.
            let (full, _queued) = std::sync::mpsc::sync_channel(net::OUTPUT_SLOTS);
            for _ in 0..net::OUTPUT_SLOTS {
                full.try_send(net::Write {
                    expiry: None,
                    correlation: None,
                    bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
                    payload: None,
                    report: net::WriteReport::Complete,
                    live: None,
                })
                .unwrap();
            }
            let original = std::mem::replace(
                &mut runtime.peers.get_mut(&generation).unwrap().io.outgoing,
                full.into(),
            );
            runtime.packet(generation, 0xa2, body).unwrap();
            until(runtime, |r| {
                routes(directory) == routes_after
                    && r.inflight.is_empty()
                    && r.inputs.is_empty()
                    && r.peers.get(&generation).is_none_or(|peer| {
                        peer.blocked_output().is_some()
                            || peer.cold.as_deref().is_some_and(|c| c.requests.is_some())
                    })
            });
            let peer = runtime.peers.get(&generation).expect(name);
            assert!(peer.closing().is_none(), "{name}: closed for a full output");
            assert!(
                stays_silent(runtime, &mut client),
                "{name}: a frame left a full output"
            );
            assert!(
                runtime.peers.contains_key(&generation),
                "{name}: repeated pressure closed the connection"
            );

            runtime.peers.get_mut(&generation).unwrap().io.outgoing = original;
            assert_eq!(
                served_frame(runtime, &mut client),
                (0xb0, unsuback),
                "{name}"
            );
            until(runtime, |r| {
                r.peers.get(&generation).is_some_and(|peer| {
                    peer.blocked_output().is_none()
                        && peer.cold.as_deref().is_none_or(|c| c.requests.is_none())
                })
            });
        }
        // The connection goes on.
        runtime.packet(generation, 0xc0, vec![]).unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0xd0, vec![]));
    });
}

#[path = "runtime_tests/accepting_room.rs"]
mod accepting_room;
#[path = "runtime_tests/admitted_open_deadline.rs"]
mod admitted_open_deadline;
#[path = "runtime_tests/answers_ahead_of_older_ones.rs"]
mod answers_ahead_of_older_ones;
#[path = "runtime_tests/boot_timer_stop.rs"]
mod boot_timer_stop;
#[path = "runtime_tests/business_room.rs"]
mod business_room;
#[path = "runtime_tests/changes_together.rs"]
mod changes_together;
#[path = "runtime_tests/check_deadline_busy.rs"]
mod check_deadline_busy;
#[path = "runtime_tests/check_pool_schedules.rs"]
mod check_pool_schedules;
#[path = "runtime_tests/check_pool_shutdown.rs"]
mod check_pool_shutdown;
#[path = "runtime_tests/check_retry_busy.rs"]
mod check_retry_busy;
#[path = "runtime_tests/check_retry_order.rs"]
mod check_retry_order;
#[path = "runtime_tests/check_wait.rs"]
mod check_wait;
#[path = "runtime_tests/client_id_before_check.rs"]
mod client_id_before_check;
#[path = "runtime_tests/closing_coverage.rs"]
mod closing_coverage;
#[path = "runtime_tests/closing_record.rs"]
mod closing_record;
#[path = "runtime_tests/combined_charging.rs"]
mod combined_charging;
#[path = "runtime_tests/contenders.rs"]
mod contenders;
#[path = "runtime_tests/deferred_route_retry.rs"]
mod deferred_route_retry;
#[path = "runtime_tests/disconnect_behind_deferred.rs"]
mod disconnect_behind_deferred;
#[path = "runtime_tests/ended_session.rs"]
mod ended_session;
#[path = "runtime_tests/ends_take_their_turn.rs"]
mod ends_take_their_turn;
#[path = "runtime_tests/expiry_batch.rs"]
mod expiry_batch;
#[path = "runtime_tests/expiry_wake.rs"]
mod expiry_wake;
#[path = "runtime_tests/external_release.rs"]
mod external_release;
#[path = "runtime_tests/fenced_end.rs"]
mod fenced_end;
#[path = "runtime_tests/fenced_release.rs"]
mod fenced_release;
#[path = "runtime_tests/fenced_retained.rs"]
mod fenced_retained;
#[path = "runtime_tests/fenced_will.rs"]
mod fenced_will;
#[path = "runtime_tests/held_repeat_seal.rs"]
mod held_repeat_seal;
#[path = "runtime_tests/idle_discovery.rs"]
mod idle_discovery;
#[path = "runtime_tests/idle_shrink_grid.rs"]
mod idle_shrink_grid;
#[path = "runtime_tests/idle_shrink_retry.rs"]
mod idle_shrink_retry;
#[path = "runtime_tests/idle_shrink_wake.rs"]
mod idle_shrink_wake;
#[path = "runtime_tests/incomplete_stop.rs"]
mod incomplete_stop;
#[path = "runtime_tests/inflight_release.rs"]
mod inflight_release;
#[path = "runtime_tests/inline_notifications.rs"]
mod inline_notifications;
#[path = "runtime_tests/input_end_flush.rs"]
mod input_end_flush;
#[path = "runtime_tests/journal_refused.rs"]
mod journal_refused;
#[path = "runtime_tests/late_settings.rs"]
mod late_settings;
#[path = "runtime_tests/lifecycle_batch.rs"]
mod lifecycle_batch;
#[path = "runtime_tests/lifecycle_plan.rs"]
mod lifecycle_plan;
#[path = "runtime_tests/lifecycle_tables.rs"]
mod lifecycle_tables;
#[path = "runtime_tests/lifecycle_wiring.rs"]
mod lifecycle_wiring;
#[path = "runtime_tests/local_tallies.rs"]
mod local_tallies;
#[cfg(feature = "test-hooks")]
#[path = "runtime_tests/log_cap_maintenance.rs"]
mod log_cap_maintenance;
#[cfg(feature = "test-hooks")]
#[path = "runtime_tests/log_checkpoint_stall.rs"]
mod log_checkpoint_stall;
#[path = "runtime_tests/loop_exits.rs"]
mod loop_exits;
#[path = "runtime_tests/message_clock_retry.rs"]
mod message_clock_retry;
#[path = "runtime_tests/native_bounds.rs"]
mod native_bounds;
#[path = "runtime_tests/open_resolution.rs"]
mod open_resolution;
#[path = "runtime_tests/output_end.rs"]
mod output_end;
#[path = "runtime_tests/page_admission.rs"]
mod page_admission;
#[path = "runtime_tests/parked_heads.rs"]
mod parked_heads;
#[path = "runtime_tests/past_the_store.rs"]
mod past_the_store;
#[path = "runtime_tests/past_the_window.rs"]
mod past_the_window;
#[path = "runtime_tests/peer_deadlines.rs"]
mod peer_deadlines;
#[path = "runtime_tests/per_pass.rs"]
mod per_pass;
#[path = "runtime_tests/ping_wakes.rs"]
mod ping_wakes;
#[path = "runtime_tests/purge_claim_fence.rs"]
mod purge_claim_fence;
#[path = "runtime_tests/queued_counts_start.rs"]
mod queued_counts_start;
#[path = "runtime_tests/ready_turns.rs"]
mod ready_turns;
#[path = "runtime_tests/reconcile_schedules.rs"]
mod reconcile_schedules;
#[path = "runtime_tests/release_close.rs"]
mod release_close;
#[path = "runtime_tests/release_held.rs"]
mod release_held;
#[path = "runtime_tests/release_path.rs"]
mod release_path;
#[path = "runtime_tests/release_requested.rs"]
mod release_requested;
#[path = "runtime_tests/reload_held_gone.rs"]
mod reload_held_gone;
#[path = "runtime_tests/reload_progress.rs"]
mod reload_progress;
#[path = "runtime_tests/reload_replays.rs"]
mod reload_replays;
#[cfg(not(loom))]
#[path = "runtime_tests/reload_revocation.rs"]
mod reload_revocation;
#[cfg(all(feature = "model-trace", feature = "test-hooks", not(loom)))]
#[path = "runtime_tests/reload_trace.rs"]
mod reload_trace;
#[path = "runtime_tests/reply_permits.rs"]
mod reply_permits;
#[path = "runtime_tests/requested_release_wake.rs"]
mod requested_release_wake;
#[path = "runtime_tests/scalar_bound.rs"]
mod scalar_bound;
#[path = "runtime_tests/scalar_maintenance.rs"]
mod scalar_maintenance;
#[path = "runtime_tests/scalar_message_expiry.rs"]
mod scalar_message_expiry;
#[path = "runtime_tests/scalar_oracle.rs"]
mod scalar_oracle;
#[path = "runtime_tests/scalar_snapshot.rs"]
mod scalar_snapshot;
#[path = "runtime_tests/scalar_waits.rs"]
mod scalar_waits;
#[path = "runtime_tests/scalar_will_barrier.rs"]
mod scalar_will_barrier;
#[path = "runtime_tests/scalar_will_discovery.rs"]
mod scalar_will_discovery;
#[path = "runtime_tests/scan_size.rs"]
mod scan_size;
#[path = "runtime_tests/session_bounds.rs"]
mod session_bounds;
#[path = "runtime_tests/session_deadlines.rs"]
mod session_deadlines;
#[path = "runtime_tests/session_debt.rs"]
mod session_debt;
#[path = "runtime_tests/session_end_size.rs"]
mod session_end_size;
#[path = "runtime_tests/set_up_connect.rs"]
mod set_up_connect;
#[path = "runtime_tests/settings_relations.rs"]
mod settings_relations;
#[path = "runtime_tests/settle_gate.rs"]
mod settle_gate;
#[path = "runtime_tests/settled_latch.rs"]
mod settled_latch;
#[path = "runtime_tests/settled_wait.rs"]
mod settled_wait;
#[path = "runtime_tests/shard_registration_bound.rs"]
mod shard_registration_bound;
#[cfg(feature = "model-trace")]
#[path = "runtime_tests/sharded_detach.rs"]
mod sharded_detach;
#[path = "runtime_tests/sharded_faults.rs"]
mod sharded_faults;
#[path = "runtime_tests/sharded_lease.rs"]
mod sharded_lease;
#[path = "runtime_tests/sharded_retained.rs"]
mod sharded_retained;
#[path = "runtime_tests/space_wake.rs"]
mod space_wake;
#[path = "runtime_tests/stale_session_change.rs"]
mod stale_session_change;
#[path = "runtime_tests/startup_deadline_stop.rs"]
mod startup_deadline_stop;
#[path = "runtime_tests/startup_stop.rs"]
mod startup_stop;
#[path = "runtime_tests/stop_progress.rs"]
mod stop_progress;
#[path = "runtime_tests/stop_wake.rs"]
mod stop_wake;
#[path = "runtime_tests/stored_receivers.rs"]
mod stored_receivers;
#[path = "runtime_tests/takeover_framed.rs"]
mod takeover_framed;
#[path = "runtime_tests/takeover_lane.rs"]
mod takeover_lane;
#[cfg(feature = "model-trace")]
#[path = "runtime_tests/takeover_trace.rs"]
mod takeover_trace;
#[path = "runtime_tests/timer_fallback.rs"]
mod timer_fallback;
#[path = "runtime_tests/unemitted_refusal.rs"]
mod unemitted_refusal;
#[path = "runtime_tests/unread_answers.rs"]
mod unread_answers;
#[path = "runtime_tests/unread_output.rs"]
mod unread_output;
#[path = "runtime_tests/wait_bound_oracle.rs"]
mod wait_bound_oracle;
#[path = "runtime_tests/wait_bound_registry.rs"]
mod wait_bound_registry;
#[path = "runtime_tests/wide_expiry.rs"]
mod wide_expiry;
#[path = "runtime_tests/wide_turns.rs"]
mod wide_turns;
#[path = "runtime_tests/will_barrier_once.rs"]
mod will_barrier_once;
#[path = "runtime_tests/will_barrier_quiet.rs"]
mod will_barrier_quiet;
#[path = "runtime_tests/will_barrier_wake.rs"]
mod will_barrier_wake;
#[path = "runtime_tests/will_behind_retained.rs"]
mod will_behind_retained;
#[path = "runtime_tests/will_discovery_room.rs"]
mod will_discovery_room;
#[path = "runtime_tests/will_fanout_reconnect.rs"]
mod will_fanout_reconnect;
#[path = "runtime_tests/will_retained_reconnect.rs"]
mod will_retained_reconnect;
#[path = "runtime_tests/writer_budget.rs"]
mod writer_budget;
#[path = "runtime_tests/written_room.rs"]
mod written_room;
// --- L17 slice D ---
#[path = "runtime_tests/arriving_room.rs"]
mod arriving_room;
#[path = "runtime_tests/assigned_client_id.rs"]
mod assigned_client_id;

/// The count of an acceptor's lane, refreshed by every event that changes
/// what the lane holds: a transport sent is counted, taken and uncounted;
/// an empty lane is not read; the end of the acceptor's thread is counted,
/// so that its closed lane is read, under the stop, as the stop.
#[test]
fn acceptor_lane_count_follows_sends_takes_and_the_end() {
    with_runtime(16, |runtime, _| {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let acceptor = super::start::Acceptor::spawn(
            ListenerId(0),
            listener,
            Arc::clone(&cancel),
            runtime.wake.clone(),
        )
        .unwrap();
        let acceptors = std::slice::from_ref(&acceptor);
        let counted = |acceptor: &super::start::Acceptor, n: usize| {
            let deadline = Instant::now() + PATIENCE;
            while acceptor.queued_for_test() != Some(n) && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(1));
            }
            acceptor.queued_for_test() == Some(n)
        };
        assert_eq!(acceptor.queued_for_test(), Some(0));
        let peers = runtime.peers.len();
        assert_eq!(
            super::start::accept_some(runtime, acceptors, &cancel).unwrap(),
            Some(true)
        );
        assert_eq!(runtime.peers.len(), peers);
        let _client = TcpStream::connect(acceptor.address).unwrap();
        assert!(counted(&acceptor, 1), "a transport sent is counted");
        assert_eq!(
            super::start::accept_some(runtime, acceptors, &cancel).unwrap(),
            Some(true)
        );
        assert_eq!(runtime.peers.len(), peers + 1, "the counted lane is read");
        assert_eq!(acceptor.queued_for_test(), Some(0), "taken, uncounted");
        // The stop: one more connection ends the blocking accept, which
        // reads the stop and ends without sending.
        cancel.store(true, Ordering::Relaxed);
        let _last = TcpStream::connect(acceptor.address).unwrap();
        assert!(counted(&acceptor, 1), "the end of the thread is counted");
        let deadline = Instant::now() + PATIENCE;
        while !acceptor.handle.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            super::start::accept_some(runtime, acceptors, &cancel).unwrap(),
            None,
            "the closed lane is read as the stop"
        );
    });
}

#[path = "runtime_tests/keep_alive_read_record.rs"]
mod keep_alive_read_record;

#[path = "runtime_tests/keep_alive_stopped_reading.rs"]
mod keep_alive_stopped_reading;
#[path = "runtime_tests/keep_alive_tls_turn.rs"]
mod keep_alive_tls_turn;

#[path = "runtime_tests/connect_read_record.rs"]
mod connect_read_record;

#[path = "runtime_tests/connect_take_budget.rs"]
mod connect_take_budget;

#[path = "runtime_tests/read_deferral_wait.rs"]
mod read_deferral_wait;

#[path = "runtime_tests/qos0_access.rs"]
mod qos0_access;

#[path = "runtime_tests/qos0_beside_commands.rs"]
mod qos0_beside_commands;
#[path = "runtime_tests/qos0_order.rs"]
mod qos0_order;
#[path = "runtime_tests/read_record_gap.rs"]
mod read_record_gap;
#[path = "runtime_tests/replay_pages.rs"]
mod replay_pages;

#[path = "runtime_tests/connect_tls_handshake.rs"]
mod connect_tls_handshake;

#[path = "runtime_tests/connect_take_settle.rs"]
mod connect_take_settle;

#[path = "runtime_tests/clients_beside_a_full_store.rs"]
mod clients_beside_a_full_store;
#[path = "runtime_tests/closed_collection.rs"]
mod closed_collection;

#[path = "runtime_tests/page_behind_an_end.rs"]
mod page_behind_an_end;
#[path = "runtime_tests/scripted_answers.rs"]
mod scripted_answers;

#[path = "runtime_tests/way_back_in_a_flow.rs"]
mod way_back_in_a_flow;

#[path = "runtime_tests/will_behind_subscription.rs"]
mod will_behind_subscription;

#[path = "runtime_tests/will_beside_publications.rs"]
mod will_beside_publications;

#[path = "runtime_tests/will_beside_session_ends.rs"]
mod will_beside_session_ends;

#[path = "runtime_tests/will_beside_sessions.rs"]
mod will_beside_sessions;

#[path = "runtime_tests/will_pages.rs"]
mod will_pages;

#[cfg(feature = "test-hooks")]
#[path = "runtime_tests/will_unknown_outcome.rs"]
mod will_unknown_outcome;

#[path = "runtime_tests/wills_of_one_topic.rs"]
mod wills_of_one_topic;
