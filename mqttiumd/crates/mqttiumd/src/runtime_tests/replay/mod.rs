//! Deterministic replays of the threaded runtime on one test thread.
//!
//! The coordinator, the threaded writer (`WriterLoop::turn`) and the
//! delivery shards (`SteppedShard::register` until ready, then
//! `SteppedShard::pass`) run one step at a time, in the order of an
//! explicit schedule (`mqttiumd-replay/v1`). Nothing else is simulated: the
//! store (SQLite, or the log store), the lanes and their `Wake`s, the
//! reactor threads and the client sockets are the product's.
//!
//! The coordinator's start-up is the product's, stepped where its thread
//! would block: the runtime `runtime_on_boot` builds on the writer's boot
//! (each recovered session's revision and each detached session's expiry
//! timer included), each recovery page asked for and applied by
//! `Recovery::apply` with its epoch check, the conditional collection of
//! closed receipts (`closed_collection_reply`), then the coordinator's own
//! receipt registration (`Input::MaintainReceipts`, then
//! `registration_pass` until the owner's collection is ready, a pause of
//! 1 ms between passes), then the shards and their readiness, taken in
//! shard order, each with its own deadline, then `announce_clocks`, then
//! the check of the cancel flag that precedes the listener's binding. Only
//! then does the run listen: a client can connect, and the acceptor
//! publishes at most four accepted transports, as the product's lane
//! holds. A wait for the writer's answer to a recovery page or a
//! collection returns every 10 ms of the virtual clock to check the cancel
//! flag, as `startup_reply` does; `cancel` sets it as the stop signal
//! would. The served loop is `turn_at` then `after_pass`, as
//! `runtime/start.rs` calls them; the replay leaves out its counters. Not
//! stepped: the binding of the listener and the readiness records of the
//! journal (`sqlite_configuration`, `ready`, `will_capabilities`).
//!
//! The run's end (`stop-run`) covers the shard and writer suffix of the
//! product's stop: the cancel flag, `ShardPool::shutdown_reporting`, the
//! flush of the tallies, the run's outcome by `run_outcome` (the
//! coordinator's recorded failure first), then `finish_threaded`. Not
//! stepped: `Runtime::shutdown_sessions` and the join of the transports;
//! the replay closes every connection without either.
//!
//! The monotonic clock of the actors is the frozen virtual clock of this
//! thread (`crate::mono`), moved only by the schedule: every deadline the
//! coordinator arms (`ArmDeadline`) and tests, its stamps of a closing
//! connection and of a held submission, and every deadline of start-up are
//! read on it. Real time passing between two steps changes no decision of
//! the stepped actors. The session clock is the system's; the transport's
//! reception stamps are real.
//!
//! An actor may be stepped only when it is enabled: ready, or waiting with
//! its real `Wake` pending or its time-out reached on the virtual clock,
//! paused until an instant of that clock, or blocked on a lane that holds
//! an item or whose deadline passed. A step chosen while its actor is not
//! enabled fails the replay: a schedule cannot invent progress. A wake is
//! consumed only on the return from a wait, and each such return is
//! recorded as by signal or by time-out.
//!
//! The transport stays real and runs on its own threads, but never inside
//! a step: while an actor steps, the runs of the replay's transports are
//! deferred (`net::reactor::StepGate`) and asked again once the step is
//! over, so that a step never reads half of what a run it caused (a close,
//! a frame queued) publishes. A run in progress when the step starts is
//! not stopped: a schedule steps an actor once the transports rest. Who
//! set an actor's `Wake`, the site and the thread, is recorded beside each
//! executed line (`World::wake_notes`), the sets before the line was
//! chosen apart from those while it ran.
//!
//! A schedule never waits for the transport in general: it waits for one
//! named fact by a bounded passive observation that drains no lane, wakes
//! no actor, runs no step and moves no time. The transport facts it names are read in what the
//! transport queued for the coordinator, without taking it: a packet of a
//! given kind, or the receipt of a completed write of a given size (a
//! closed transport publishes neither, and a started write is not a
//! completed one). A fact that does not come fails the replay; one that
//! can no longer come (the transport ended its publications) fails it at
//! once. What was queued and the end are read under one hold of the
//! transport's lock, so a fact queued just before the end is found. `expect connack` and `expect closed` are client reads: they take
//! bytes from the client's socket, which can return TCP receive credit to
//! the broker's side, and they can change what the transport may write
//! next.
//!
//! On failure the schedule as executed is printed, each line with its
//! outcome after `#`: the text is itself a schedule, to be kept as a test.
//!
//! Two runs execute the replays. The default run serves the coordinator
//! without its 20 ms tick, as the product does at K = 0: every test of the
//! module executes, and a transcript kept with the tick is compared as
//! `as_executed_in_this_mode` gives it. The run with
//! `MQTTIUMD_CAPPED_IDLE=1` puts the tick back; the CI step "The replays
//! kept with the 20 ms tick" (`.github/workflows/mqttiumd.yml`) runs in it
//! exactly the tests whose transcripts or seeds were kept with the tick,
//! and they compare the historical texts as kept: the start-up self-test,
//! R1, its refused control, R1b, R1b after a real delay, R1 replayed to
//! itself, and the qos2 seeds of a recovered PUBREL (`CAPPED_PUBREL_SEED`
//! of `campaign/tests.rs` there, `UNCAPPED_PUBREL_SEED` without the tick).
//!
//! What the replays do not establish: anything about Keep Alive (every
//! client asks for none, and reception times are real), OS scheduling and
//! fairness, lock contention, the check-to-park race of `Wake::wait`, or the
//! delivery of wake-ups by the kernel. The real-thread tests and the Loom
//! harnesses keep those.
use super::*;
use crate::delivery_shard::{Registration, ShardPass, SteppedShard};
use crate::wake::Wake;
use crate::writer::{WriterLoop, WriterStart, WriterTurn};
use std::cell::RefCell;
use std::io::{Read, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::rc::Rc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::mpsc;

mod campaign;
mod log_group;
mod r1;
#[cfg(feature = "test-hooks")]
mod r2;
mod selftests;
mod uncapped;

/// The version line every schedule starts with.
const VERSION: &str = "mqttiumd-replay/v1";

/// The bound of a passive wait for a transport fact, and of a replay.
const PATIENCE: Duration = Duration::from_secs(30);

/// The product's bounds on the coordinator's start-up waits, read on the
/// virtual clock: the writer's boot and each recovery page, the collection
/// of closed receipts, the coordinator's receipt registration and each
/// shard's readiness.
const BOOT_WAIT: Duration = Duration::from_secs(10);
const COLLECTION_WAIT: Duration = Duration::from_secs(10);
const REGISTRATION_WAIT: Duration = Duration::from_secs(30);
const SHARD_READY_WAIT: Duration = Duration::from_secs(30);

/// The longest a start-up wait for the writer's answer (`startup_reply`)
/// blocks before it checks the cancel flag again.
const CANCEL_POLL: Duration = Duration::from_millis(10);

/// The product's acceptor publishes at most this many accepted transports
/// the coordinator has not taken (`Acceptor::spawn`).
const ACCEPTED_SLOTS: usize = 4;

/// Room a lane must have before a step that may send on it blocking:
/// every scenario stays far below the lanes' capacities, and checks it.
const SEND_HEADROOM: usize = 64;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// One of the scheduled actors.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Actor {
    Coord,
    Writer,
    Shard(usize),
}

impl std::fmt::Display for Actor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Coord => f.write_str("coord"),
            Self::Writer => f.write_str("writer"),
            Self::Shard(index) => write!(f, "shard {index}"),
        }
    }
}

/// Whether this run serves the coordinator without its 20 ms tick: the
/// default, as in the product at K = 0. `MQTTIUMD_CAPPED_IDLE=1` puts the
/// tick back for the whole run (see the module's note on the two runs).
pub(super) fn uncapped() -> bool {
    super::UNCAPPED_IDLE.with(std::cell::Cell::get)
}

/// The coordinator's first served wait as the 20 ms tick bounded it in a
/// kept transcript, and as the same wait is bounded without the tick (its
/// next deadline, 98 ms ahead at that point of the start-up, as executed).
const TICKED_WAIT: &str = " wait 20ms";
const UNTICKED_WAIT: &str = " wait 98ms";

/// The deadlines that bound the coordinator's start-up waits without the
/// tick, tied at start-up + 100 ms: the initial Will discovery and the
/// message-expiry sweep (`Runtime::wait_sources`).
pub(super) const START_UP_SOURCES: [&str; 2] = ["will-discovery", "message-expiry"];

/// A transcript kept with the 20 ms tick, as this run must execute it.
/// With the tick, the text itself. Without it, the same text with each
/// start-up wait the tick bounded bounded instead at 98 ms: a coordinator
/// wait (`coord # … wait 20ms`) after `registered; listening` with no
/// virtual time advanced since, where `START_UP_SOURCES` are due. Every
/// other line is the same, a later 20 ms wait included, so a kept
/// schedule that needed the tick to make progress (a wait ended by
/// time-out, or a later tick) fails here. A kept transcript with no such
/// wait, or a wait ended by time-out, is refused.
pub(super) fn as_executed_in_this_mode(kept: &str) -> String {
    assert!(
        kept.lines()
            .any(|line| line.starts_with("coord # ") && line.ends_with(TICKED_WAIT)),
        "no wait bounded by the tick in the kept transcript"
    );
    assert!(
        !kept.contains("by time-out"),
        "a kept transcript whose waits end by time-out has no uncapped form"
    );
    if !uncapped() {
        return kept.to_owned();
    }
    // Listening, and no virtual time advanced since.
    let mut at_start_up = false;
    kept.lines()
        .map(|line| {
            if line.starts_with("coord # ") && line.ends_with("registered; listening") {
                at_start_up = true;
            } else if line.starts_with("advance ") {
                at_start_up = false;
            }
            match line.strip_suffix(TICKED_WAIT) {
                Some(head) if at_start_up && line.starts_with("coord # ") => {
                    format!("{head}{UNTICKED_WAIT}")
                }
                _ => line.to_owned(),
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
        + if kept.ends_with('\n') { "\n" } else { "" }
}

/// Where an actor stands between two of its steps.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    /// Its next step runs at once.
    Ready,
    /// Waiting on its `Wake` for a signal or until `until`, if it has one.
    Waiting { until: Option<Instant> },
    /// Paused, with nothing to wake it, until `until`.
    Sleeping { until: Instant },
    /// Blocked receiving on a lane until `deadline` (the coordinator's
    /// start-up waits). A wait that `startup_reply` makes (`polls`, the
    /// instant it began) returns every `CANCEL_POLL` to check the cancel
    /// flag.
    Receiving {
        deadline: Instant,
        polls: Option<Instant>,
    },
    /// Held by the start-up seam before it registers.
    Held,
    /// Ended; it has no step any more.
    Exited,
}

/// The coordinator's start-up, one scheduled step each, then its loop.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum CoordPhase {
    /// Takes the writer's boot and builds the runtime on it.
    Boot,
    /// Asks the writer for the next recovery page.
    Recover,
    /// Applies the recovery page the writer published.
    Recovered,
    /// Asks the writer to collect closed receipts.
    Collect,
    /// Applies the writer's answer to the collection.
    Collected,
    /// Its own receipt registration: one pass, then a pause, until ready.
    Register,
    /// Takes each shard's readiness in shard order, as `ShardPool::spawn`
    /// waits for it.
    ShardsReady,
    /// The served loop: accepts, `turn_at`, `after_pass`.
    Serving,
}

/// A client of the replay, connected through real TCP.
pub(super) struct Client {
    pub(super) socket: TcpStream,
    /// The connection the coordinator accepted for it.
    pub(super) generation: Option<ConnectionGeneration>,
    /// The size of the CONNACK it read.
    connack_bytes: Option<usize>,
}

/// One executed line of a schedule and what it did.
struct Executed {
    line: String,
    outcome: String,
    /// Who set an actor's `Wake` before the line was chosen (since the
    /// previous line ended) and while it ran: not part of the schedule.
    wakes: String,
}

/// The real-time guard of a replay against a step that never ends: a wait
/// of the test thread with no bound of its own, a lost wake-up. Every wait
/// a step makes on a writer's answer, a transport's fact or a socket is
/// bounded by `PATIENCE` and fails the replay with its schedule, and the
/// longest step, the run's stop, holds two such budgets in sequence (the
/// shards', then the writer's). A replay that records no executed line for
/// three budgets is stuck beyond any of them, whatever the load of the
/// machine: the bound runs from the last line, not from the start of a
/// replay of any length. It then writes the
/// schedule executed so far to the process's standard error, which the
/// test harness's capture does not hold (the capture would be lost with
/// the process), and ends the process.
struct Watchdog {
    log: Arc<Mutex<String>>,
    beat: Option<mpsc::Sender<()>>,
}

impl Watchdog {
    /// The time without an executed line after which a replay is stuck.
    const STUCK: Duration = Duration::from_secs(3 * PATIENCE.as_secs());

    fn arm() -> Self {
        let log = Arc::new(Mutex::new(String::new()));
        let (beat, beats) = mpsc::channel::<()>();
        let seen = Arc::clone(&log);
        thread::spawn(move || {
            loop {
                match beats.recv_timeout(Self::STUCK) {
                    Ok(()) => {}
                    Err(mpsc::RecvTimeoutError::Disconnected) => return,
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        let log = seen.lock().map(|log| log.clone()).unwrap_or_default();
                        let _ = std::io::stderr().write_all(
                            format!(
                                "replay watchdog: no line executed for {:?}, stuck after\n{log}\n",
                                Self::STUCK
                            )
                            .as_bytes(),
                        );
                        std::process::abort();
                    }
                }
            }
        });
        Self {
            log,
            beat: Some(beat),
        }
    }

    /// A line was executed: the replay is not stuck.
    fn beat(&self) {
        if let Some(beat) = &self.beat {
            let _ = beat.send(());
        }
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        drop(self.beat.take());
    }
}

/// What a scenario's own action returns: its outcome, or why it failed.
pub(super) type ActionResult = Result<String, String>;

/// The scenario's interpreter of its own actions: `None` for an action it
/// does not know.
pub(super) type Actions = Rc<RefCell<dyn FnMut(&mut World, &[&str]) -> Option<ActionResult>>>;

/// What the coordinator's stop path takes from a run: its shards, the
/// owners' side of the writer, the journal, the cancel flag and the
/// coordinator's own result.
type StopParts = (
    Option<crate::delivery_shard::ShardPool>,
    &'static mut Writer,
    Events,
    Arc<AtomicBool>,
    Result<(), Failure>,
);

/// A world shared with the seams of the product's stop path, which run the
/// schedule while the coordinator waits there.
pub(super) type Shared = Rc<RefCell<World>>;

/// The source of a generated schedule's next line once the written ones
/// are executed: given the world and whether the coordinator's stop wait
/// runs the line, the next line, or `None` at the end of the schedule.
pub(super) type Feed = Rc<RefCell<dyn FnMut(&World, bool) -> Option<String>>>;

/// A scenario that has no action of its own.
pub(super) fn no_actions() -> Actions {
    Rc::new(RefCell::new(|_: &mut World, _: &[&str]| None))
}

/// The actors of one replay, their states and the record of its schedule.
pub(super) struct World {
    header: String,
    /// The store's database, for oracles that read it at rest.
    pub(super) store_path: PathBuf,
    pub(super) k: usize,
    /// The runtime's limits.
    limits: Limits,
    pub(super) events: Events,
    pub(super) cancel: Arc<AtomicBool>,
    /// The virtual monotonic clock of this thread.
    pub(super) clock: crate::mono::Frozen,
    /// The owners' side of the writer, until the coordinator boots on it.
    writer_side: Option<&'static mut Writer>,
    /// Where the stepped writer's exit is recorded for its owners' side.
    writer_exit_cell: Arc<Mutex<Option<Result<(), Failure>>>>,
    writer_start: Option<WriterStart>,
    pub(super) writer_loop: Option<WriterLoop>,
    writer_state: State,
    pub(super) writer_exit: Option<Result<(), Failure>>,
    /// The writer passes run so far, shared with the scenario's seams: the
    /// number of the pass in progress while it runs.
    pub(super) writer_turn: Rc<std::cell::Cell<usize>>,
    /// The pass that took `Request::Stop`.
    pub(super) writer_stop_turn: Option<usize>,
    pub(super) runtime: Option<Runtime<'static>>,
    pub(super) coord_phase: CoordPhase,
    coord_state: State,
    pub(super) coord_exit: Option<Result<(), Failure>>,
    /// The recovery read so far, as start-up keeps it.
    recovery: super::start::Recovery,
    /// Whether the boot asked for the collection of closed receipts.
    collect_closed: bool,
    /// The collection in progress: what it collects, its deadline and the
    /// attempts made.
    collection: Option<(ClosedReceiptCollection, Instant, usize)>,
    /// The deadline of the coordinator's receipt registration, once asked.
    registration_deadline: Option<Instant>,
    /// The shard whose readiness the coordinator takes next.
    next_ready: usize,
    pub(super) shards: Vec<SteppedShard>,
    shard_states: Vec<State>,
    /// Keep a second sender of each shard's request and control lanes to
    /// the writer, as a shard thread left running would hold them
    /// (`keep-shard-senders`).
    keep_shard_senders: bool,
    pub(super) shard_request_senders: Vec<crate::wake::Signalled<crate::writer::Request>>,
    pub(super) shard_control_senders: Vec<crate::wake::Signalled<crate::writer::ControlRequest>>,
    /// The shard registrations that sent their readiness.
    announced: Vec<bool>,
    /// The release of the first shard, when the start-up seam holds it.
    hold_release: Option<mpsc::Sender<()>>,
    hold_released: bool,
    listener: TcpListener,
    /// Connections the kernel holds for the listener and the acceptor has
    /// not taken, with the name of the client each belongs to.
    backlog: VecDeque<(String, TcpStream)>,
    /// Transports the acceptor published and the coordinator has not
    /// taken: the acceptor's lane.
    accepted: VecDeque<(String, TcpStream)>,
    /// The bound of a passive wait for a transport fact.
    pub(super) patience: Duration,
    pub(super) clients: BTreeMap<String, Client>,
    /// The instant of the virtual clock at which the schedule set the
    /// cancel flag during start-up (`cancel`).
    cancelled_at: Option<Instant>,
    /// The lines of the schedule not executed yet.
    pending: VecDeque<String>,
    executed: Vec<Executed>,
    /// What the coordinator's stop path returned (`stop-run`).
    pub(super) stop_result: Option<Result<(), Failure>>,
    /// The generator of a seeded campaign, asked for each line once the
    /// written ones ran out.
    pub(super) feed: Option<Feed>,
    /// The sets of the actors' wakes since the previous line ended, taken
    /// before the next line is chosen.
    wakes_before: String,
    /// Defers the runs of this replay's transports while an actor steps
    /// (`StepGate`): what a step asks of a transport runs after it.
    gate: Arc<crate::net::reactor::StepGate>,
    watchdog: Watchdog,
}

/// Closes a gate while an actor steps and opens it after, a failed step
/// included.
struct GateClosed<'g>(&'g crate::net::reactor::StepGate);

impl<'g> GateClosed<'g> {
    fn close(gate: &'g crate::net::reactor::StepGate) -> Self {
        gate.close();
        Self(gate)
    }
}

impl Drop for GateClosed<'_> {
    fn drop(&mut self) {
        self.0.open();
    }
}

/// A fresh directory for a replay's store and journal, removed on drop.
pub(super) struct Directory(pub(super) PathBuf);

impl Directory {
    pub(super) fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-replay-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The world of one replay of `schedule`, on the store and journal of
/// `dir`: a stepped writer on a durable SQLite store with no hooks
/// directory and the header's `k` shard lanes. The virtual clock is frozen
/// before anything is built, so every actor's first reading is its base.
/// The owners' side of the writer lives as long as the test process, as
/// the runtime borrows it.
pub(super) fn world(dir: &Path, schedule: &str) -> Shared {
    world_on(dir, schedule, Limits::BOUNDED)
}

/// `world` with the runtime's `limits`.
pub(super) fn world_on(dir: &Path, schedule: &str, limits: Limits) -> Shared {
    let clock = crate::mono::Frozen::at(Instant::now());
    crate::wake::mark_scheduler_thread_for_test();
    let gate = Arc::new(crate::net::reactor::StepGate::default());
    crate::net::reactor::gate_new_links_for_test(Arc::clone(&gate));
    let header = schedule
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or_default()
        .to_owned();
    let k = header_k(&header).unwrap_or(0);
    let storage = if header.split_whitespace().any(|field| field == "store=log") {
        crate::writer::StorageMode::Log
    } else {
        crate::writer::StorageMode::Durable
    };
    // A child another test spawned while the last run on `dir` had its
    // journal and store open holds their locks until its `exec` closes
    // its copies (`child_spawns`).
    crate::child_spawns::settle();
    let events = Events::open_at(&dir.join("events.jsonl"), crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    // A campaign of session time gives its own clock, which its schedule
    // moves (`session-advance`); every other replay reads the system's.
    let session_clock: Arc<dyn SessionClock> = campaign::SESSION_CLOCK
        .with(|clock| clock.borrow().clone())
        .map_or_else(
            || Arc::new(crate::session_time::SystemClock::new().unwrap()) as Arc<dyn SessionClock>,
            |fake| fake as Arc<dyn SessionClock>,
        );
    let (writer, start) = Writer::stepped(
        dir.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        Arc::clone(&cancel),
        Arc::clone(&session_clock),
        None,
        false,
        storage,
        k,
    )
    .unwrap();
    let writer: &'static mut Writer = Box::leak(Box::new(writer));
    let writer_exit_cell = writer.stepped_exit_cell();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let boot_deadline = crate::mono::now() + BOOT_WAIT;
    Rc::new(RefCell::new(World {
        header,
        store_path: dir.join("store.sqlite"),
        k,
        limits,
        events,
        cancel,
        clock,
        writer_side: Some(writer),
        writer_exit_cell,
        writer_start: Some(start),
        writer_loop: None,
        writer_state: State::Ready,
        writer_exit: None,
        writer_turn: Rc::default(),
        writer_stop_turn: None,
        runtime: None,
        coord_phase: CoordPhase::Boot,
        coord_state: State::Receiving {
            deadline: boot_deadline,
            polls: None,
        },
        coord_exit: None,
        recovery: super::start::Recovery::default(),
        collect_closed: false,
        collection: None,
        registration_deadline: None,
        next_ready: 0,
        shards: Vec::new(),
        shard_states: Vec::new(),
        keep_shard_senders: false,
        shard_request_senders: Vec::new(),
        shard_control_senders: Vec::new(),
        announced: Vec::new(),
        hold_release: None,
        hold_released: false,
        listener,
        backlog: VecDeque::new(),
        accepted: VecDeque::new(),
        patience: PATIENCE,
        clients: BTreeMap::new(),
        cancelled_at: None,
        pending: VecDeque::new(),
        executed: Vec::new(),
        stop_result: None,
        feed: None,
        wakes_before: String::new(),
        gate,
        watchdog: Watchdog::arm(),
    }))
}

/// The `k=` of a header, if it has one.
fn header_k(header: &str) -> Option<usize> {
    header
        .split_whitespace()
        .find_map(|field| field.strip_prefix("k="))
        .and_then(|k| k.parse().ok())
}

/// Checks a schedule's header: the version and its fields.
fn check_header(header: &str) -> Result<(), String> {
    let mut fields = header.split_whitespace();
    if fields.next() != Some(VERSION) {
        return Err(format!("not a {VERSION} schedule: {header:?}"));
    }
    for field in fields {
        let Some((key, value)) = field.split_once('=') else {
            return Err(format!("header field without a value: {field:?}"));
        };
        match key {
            "scenario" | "seed" | "scheduler" => {}
            "k" if matches!(value, "0" | "2") => {}
            "store" if matches!(value, "sqlite" | "log") => {}
            _ => return Err(format!("unknown header field: {field:?}")),
        }
    }
    Ok(())
}

/// One schedule line without its comment.
fn words(line: &str) -> Vec<&str> {
    line.split('#')
        .next()
        .unwrap_or_default()
        .split_whitespace()
        .collect()
}

/// Runs every line of `schedule` after its header, the scenario's own
/// actions through `actions`. A failure prints the schedule as executed
/// and panics with it.
pub(super) fn run(world: &Shared, schedule: &str, actions: &Actions) {
    if let Err(reason) = try_run(world, schedule, actions) {
        world.borrow().fail(&reason);
    }
}

/// `run`, returning the failure instead of panicking.
pub(super) fn try_run(world: &Shared, schedule: &str, actions: &Actions) -> Result<(), String> {
    {
        let mut world = world.borrow_mut();
        check_header(&world.header)?;
        let lines = schedule
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .skip(1)
            .map(str::to_owned);
        world.pending.extend(lines);
    }
    run_lines(world, actions, false)
}

/// Executes the pending lines; inside a stop wait of the coordinator
/// (`in_stop_wait`), up to and including the next `poll`.
fn run_lines(world: &Shared, actions: &Actions, in_stop_wait: bool) -> Result<(), String> {
    loop {
        {
            let mut borrowed = world.borrow_mut();
            borrowed.wakes_before = borrowed.take_wake_sets();
        }
        let written = world.borrow_mut().pending.pop_front();
        let fed = || {
            let feed = world.borrow().feed.clone()?;
            let borrowed = world.borrow();
            let mut feed = feed.borrow_mut();
            feed(&borrowed, in_stop_wait)
        };
        let Some(line) = written.or_else(fed) else {
            return if in_stop_wait {
                Err("the coordinator's stop wait polls again with no line left".into())
            } else {
                Ok(())
            };
        };
        let words = words(&line);
        let outcome = match words.as_slice() {
            [] => continue,
            ["poll"] if in_stop_wait => {
                world
                    .borrow_mut()
                    .record("poll", Ok("the stop wait polls again".into()))?;
                return Ok(());
            }
            ["poll"] => Err("poll outside a stop wait of the coordinator".into()),
            ["stop-run"] => {
                // Recorded where it starts: the lines its waits run follow.
                let at = world.borrow().executed.len();
                world
                    .borrow_mut()
                    .record("stop-run", Ok("running".into()))?;
                let outcome = stop_run(world, actions);
                let mut borrowed = world.borrow_mut();
                borrowed.executed[at].outcome = match &outcome {
                    Ok(outcome) => outcome.clone(),
                    Err(reason) => format!("FAILED: {reason}"),
                };
                outcome?;
                continue;
            }
            _ => {
                let mut borrowed = world.borrow_mut();
                let mut scenario = actions.borrow_mut();
                let outcome = borrowed.execute(&words, &mut *scenario);
                borrowed.grant_forced_release();
                outcome
            }
        };
        world.borrow_mut().record(&words.join(" "), outcome)?;
    }
}

/// The shard and writer suffix of the coordinator's stop path, as a run
/// ends: the cancel flag, the shards' `shutdown_reporting`, the flush of
/// the tallies, the run's outcome by `run_outcome` (the coordinator's
/// recorded failure first), then `finish_threaded` on the writer. The
/// graceful end of the sessions and the join of the transports are not
/// stepped: every connection is closed without them, and their results
/// are taken as clean. Its waits poll by running the schedule up to the
/// next `poll`; it reads the stepped actors' recorded exits, not join
/// handles. Its real-time budgets are `PATIENCE`, so that a slow commit
/// cannot reach a deadline.
fn stop_run(world: &Shared, actions: &Actions) -> ActionResult {
    let (pool, writer, events, cancel, coordinator) = world.borrow_mut().take_for_stop()?;
    cancel.store(true, Ordering::Relaxed);
    let (seam_world, seam_actions) = (Rc::clone(world), Rc::clone(actions));
    crate::delivery_shard::STOP_WAIT.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(move || {
            if let Err(reason) = run_lines(&seam_world, &seam_actions, true) {
                seam_world.borrow().fail(&reason);
            }
        }));
    });
    super::start::WRITER_STOP_BUDGET.with(|budget| budget.set(Some(PATIENCE)));
    let (shards, masked) = match pool {
        Some(pool) => pool.shutdown_reporting(PATIENCE),
        None => (Ok(()), None),
    };
    let masked_code = masked.as_ref().map(|masked| masked.code);
    let flushed = events.flush_tallies().map_err(event_failure);
    let result = super::start::run_outcome(
        &events,
        coordinator,
        Ok(()),
        Ok(()),
        (shards, masked),
        flushed,
    );
    let run = super::start::finish_threaded(writer, &events, &cancel, result);
    super::start::WRITER_STOP_BUDGET.with(|budget| budget.set(None));
    crate::delivery_shard::STOP_WAIT.with(|seam| seam.borrow_mut().take());
    let outcome = format!(
        "stop path {}{}",
        exit_text(&run),
        masked_code.map_or(String::new(), |code| format!(" masking {code}"))
    );
    world.borrow_mut().stop_result = Some(run);
    Ok(outcome)
}

impl World {
    /// Records what a scenario's seam observed, as a comment line of the
    /// schedule as executed.
    #[cfg(feature = "test-hooks")]
    pub(super) fn note(&mut self, text: String) {
        let _ = self.record("", Ok(text));
    }

    /// Records an executed line and its outcome; a failed outcome fails.
    fn record(&mut self, line: &str, outcome: ActionResult) -> Result<(), String> {
        // At rest, no connected session holds ready work without a work
        // turn queued or a wake pending (`Runtime::stranded_work`).
        let outcome = match outcome {
            Ok(text) => match self.stranded_at_rest() {
                Some(stranded) => Err(format!("{text}; stranded work: {stranded}")),
                None => Ok(text),
            },
            failed => failed,
        };
        let record = match &outcome {
            Ok(outcome) => outcome.clone(),
            Err(reason) => format!("FAILED: {reason}"),
        };
        let during = self.take_wake_sets();
        let before = std::mem::take(&mut self.wakes_before);
        self.executed.push(Executed {
            line: line.to_owned(),
            outcome: record,
            wakes: format!("before the choice: [{before}]; during: [{during}]"),
        });
        if let Ok(mut log) = self.watchdog.log.lock() {
            *log = self.executed_text();
        }
        self.watchdog.beat();
        outcome.map(|_| ())
    }

    /// When no actor is enabled: the first connected session, of the
    /// coordinator or of a shard, with ready work and neither a work turn
    /// queued nor a wake pending.
    pub(super) fn stranded_at_rest(&self) -> Option<String> {
        let runtime = self.runtime.as_ref()?;
        let mut actors = vec![Actor::Coord, Actor::Writer];
        actors.extend((0..self.shards.len()).map(Actor::Shard));
        if actors.into_iter().any(|actor| self.enabled(actor)) {
            return None;
        }
        runtime
            .stranded_work()
            .or_else(|| self.shards.iter().find_map(SteppedShard::stranded_work))
    }

    /// What the coordinator's stop path takes from the run: the shards, the
    /// owners' side of the writer, the journal, the cancel flag and the
    /// coordinator's result (a failure it recorded, or a clean serving
    /// loop). The acceptor stops and every connection is closed first, as
    /// `run_inner` closes them, without their graceful end.
    fn take_for_stop(&mut self) -> Result<StopParts, String> {
        let mut runtime = self.runtime.take().ok_or("no runtime to stop")?;
        self.coord_state = State::Exited;
        self.backlog.clear();
        self.accepted.clear();
        let coordinator = self.coord_exit.clone().unwrap_or(Ok(()));
        let mut closed = Vec::new();
        for (_, peer) in std::mem::take(&mut runtime.peers) {
            peer.io.close();
            closed.push(peer.io);
        }
        // The transports end before the stop path steps an actor: what
        // they publish as they end (a frame failed to a shard) is not
        // left to race its steps.
        for connection in closed.iter().chain(runtime.retiring.iter()) {
            connection.settle_for_test(self.patience)?;
        }
        let pool = runtime.take_shards();
        let Runtime {
            writer: StoreHandle::Threaded(writer),
            ..
        } = runtime
        else {
            return Err("not a threaded writer".into());
        };
        Ok((
            pool,
            writer,
            self.events.clone(),
            Arc::clone(&self.cancel),
            coordinator,
        ))
    }

    /// The schedule as executed so far: the header, then each line with
    /// its outcome.
    pub(super) fn executed_text(&self) -> String {
        let mut text = format!("{}\n", self.header);
        for executed in &self.executed {
            text.push_str(&format!("{} # {}\n", executed.line, executed.outcome));
        }
        text
    }

    /// Who set each actor's wake around each executed line, in the order
    /// of `outcomes`.
    pub(super) fn wake_notes(&self) -> Vec<String> {
        self.executed
            .iter()
            .map(|executed| executed.wakes.clone())
            .collect()
    }

    /// Takes the sets of every actor's wake since the last call: the actor,
    /// whether its signal is pending now, and each set.
    fn take_wake_sets(&self) -> String {
        let mut actors = vec![Actor::Coord, Actor::Writer];
        actors.extend((0..self.shards.len()).map(Actor::Shard));
        let mut notes = Vec::new();
        for actor in actors {
            let Some(wake) = self.wake_of(actor) else {
                continue;
            };
            let sets = wake.take_sets_for_test();
            if sets.is_empty() {
                continue;
            }
            let sets: Vec<String> = sets.iter().map(ToString::to_string).collect();
            notes.push(format!(
                "{actor} ({}): {}",
                if wake.is_pending() {
                    "pending"
                } else {
                    "clear"
                },
                sets.join(", ")
            ));
        }
        notes.join("; ")
    }

    /// The outcomes recorded so far, without the lines.
    pub(super) fn outcomes(&self) -> Vec<String> {
        self.executed
            .iter()
            .map(|executed| format!("{} # {}", executed.line, executed.outcome))
            .collect()
    }

    /// Prints the schedule as executed and panics with `reason`.
    pub(super) fn fail(&self, reason: &str) -> ! {
        eprintln!(
            "replay failed: {reason}\n--- schedule as executed ---\n{}---",
            self.executed_text()
        );
        panic!("replay failed: {reason}");
    }

    fn execute(
        &mut self,
        words: &[&str],
        actions: &mut dyn FnMut(&mut World, &[&str]) -> Option<ActionResult>,
    ) -> ActionResult {
        match words {
            ["coord"] => self.step(Actor::Coord),
            ["writer"] => self.step(Actor::Writer),
            ["shard", index] => {
                let index: usize = index.parse().map_err(|_| format!("shard {index:?}"))?;
                if index >= self.k {
                    return Err(format!("no shard {index} in a k={} replay", self.k));
                }
                self.step(Actor::Shard(index))
            }
            ["advance", ms] => {
                let ms: u64 = ms.parse().map_err(|_| format!("advance {ms:?}"))?;
                self.clock.advance(Duration::from_millis(ms));
                Ok(format!("virtual +{ms}ms"))
            }
            ["connect", client] => self.connect(client),
            ["acceptor"] => self.acceptor(),
            ["send", client, "connect", id] => self.send(client, &connect_v5(id.as_bytes(), None)),
            ["send", client, "connect", id, "expiry", seconds] => {
                let seconds: u32 = seconds.parse().map_err(|_| format!("expiry {seconds:?}"))?;
                self.send(client, &connect_v5(id.as_bytes(), Some(seconds)))
            }
            ["send", client, "disconnect"] => self.send(client, &[0xe0, 0x00]),
            ["close", client] => {
                self.client(client)?
                    .socket
                    .shutdown(std::net::Shutdown::Both)
                    .map_err(|error| format!("shutdown: {error}"))?;
                Ok("the client closed its socket".into())
            }
            ["patience", ms] => {
                let ms: u64 = ms.parse().map_err(|_| format!("patience {ms:?}"))?;
                self.patience = Duration::from_millis(ms);
                Ok(format!("transport facts awaited {ms}ms"))
            }
            ["expect", "incoming", client, kind] => self.expect_incoming(client, kind),
            ["expect", "connack", client, code] => self.expect_connack(client, code),
            ["expect", "closed", client] => self.expect_closed(client),
            ["expect", "untouched", client] => self.expect_untouched(client),
            ["settle"] => self.settle(),
            ["expect", "written", client, kind] => self.expect_written(client, kind),
            ["cancel"] => {
                // As the stop signal sets it while the coordinator starts.
                self.cancel.store(true, Ordering::Relaxed);
                self.cancelled_at = Some(crate::mono::now());
                Ok("cancel set".into())
            }
            ["keep-shard-senders"] => {
                self.keep_shard_senders = true;
                Ok("kept when the shards are built".into())
            }
            ["hold-first-shard"] => {
                let (release, hold) = mpsc::channel();
                crate::delivery_shard::STARTUP_SEAM.with(|seam| {
                    *seam.borrow_mut() = Some(crate::delivery_shard::StartupSeam {
                        fail_spawn_at: usize::MAX,
                        hold_first: Some(hold),
                        hold_second: None,
                        deadline_to: None,
                        decided_to: None,
                    });
                });
                self.hold_release = Some(release);
                Ok("held".into())
            }
            ["release-first-shard"] => {
                let release = self.hold_release.take().ok_or("no shard is held")?;
                let _ = release.send(());
                self.hold_released = true;
                Ok("released".into())
            }
            _ => match actions(self, words) {
                Some(outcome) => outcome,
                None => Err(format!("unknown action: {:?}", words.join(" "))),
            },
        }
    }

    // ---- enablement ----------------------------------------------------

    /// Whether `actor` may take a step now.
    pub(super) fn enabled(&self, actor: Actor) -> bool {
        let state = self.state(actor);
        match state {
            State::Ready => true,
            State::Exited => false,
            State::Held => self.hold_released,
            State::Waiting { until } => {
                self.wake_of(actor).is_some_and(Wake::is_pending)
                    || crate::wake::wait_left(until, crate::mono::now()).is_zero()
            }
            State::Sleeping { until } => crate::mono::now() >= until,
            State::Receiving { deadline, polls } => {
                self.can_receive()
                    || crate::mono::now() >= deadline
                    || self.cancel_seen(polls, deadline)
            }
        }
    }

    /// Whether a start-up wait that began at `polls` has returned to see
    /// the cancel flag: at its first poll, every `CANCEL_POLL` from its
    /// start and at its deadline, at or after the flag was set.
    fn cancel_seen(&self, polls: Option<Instant>, deadline: Instant) -> bool {
        let Some(since) = polls else {
            return false;
        };
        if !self.cancel.load(Ordering::Relaxed) {
            return false;
        }
        let set = self.cancelled_at.unwrap_or(since);
        let after = set.saturating_duration_since(since).as_nanos();
        let poll = CANCEL_POLL.as_nanos();
        let polls_before = u32::try_from(after.div_ceil(poll)).unwrap_or(u32::MAX);
        let seen_at = since
            .checked_add(CANCEL_POLL.saturating_mul(polls_before))
            .map_or(deadline, |at| at.min(deadline));
        crate::mono::now() >= seen_at
    }

    fn state(&self, actor: Actor) -> State {
        match actor {
            Actor::Coord => self.coord_state,
            Actor::Writer => self.writer_state,
            Actor::Shard(index) => self
                .shard_states
                .get(index)
                .copied()
                .unwrap_or(State::Exited),
        }
    }

    /// The `Wake` an actor waits on.
    /// A one-shot refusal of a result that fired in the line just run
    /// parked the result for an effect slot the refusal only simulated:
    /// the slot is released now, after the parking, as the dispatch of a
    /// held effect would release it, and the coordinator is woken.
    fn grant_forced_release(&mut self) {
        if let Some(runtime) = self.runtime.as_mut()
            && std::mem::take(&mut runtime.forced_release_owed)
        {
            runtime.release_for_test(Resource::EffectSlots);
        }
    }

    pub(super) fn wake_of(&self, actor: Actor) -> Option<&Wake> {
        match actor {
            Actor::Coord => self.runtime.as_ref().map(|runtime| &runtime.wake),
            Actor::Writer => self.writer_loop.as_ref().map(WriterLoop::requests),
            Actor::Shard(index) => self.shards.get(index).map(|shard| &shard.wake),
        }
    }

    /// Whether the coordinator's blocking start-up receive would return
    /// before its deadline: its lane holds an item or lost its sender.
    fn can_receive(&self) -> bool {
        let writer = self.runtime.as_ref().map(threaded);
        match self.coord_phase {
            CoordPhase::Boot => self.writer_loop.is_some() || self.writer_exit.is_some(),
            CoordPhase::Recovered => {
                writer.is_some_and(|writer| writer.receiver.ready_to_receive())
            }
            CoordPhase::Collected => {
                writer.is_some_and(|writer| writer.control_receiver.ready_to_receive())
            }
            // The next readiness in shard order: sent, or its sender gone
            // with the shard's exit.
            CoordPhase::ShardsReady => {
                let next = self.next_ready;
                self.announced.get(next).copied().unwrap_or(true)
                    || self.shard_states.get(next) == Some(&State::Exited)
            }
            _ => true,
        }
    }

    /// How `actor` resumes from its state: consumes the wake of a wait it
    /// returns from, and says whether a signal or the time-out ended it.
    fn resume(&mut self, actor: Actor) -> String {
        match self.state(actor) {
            State::Waiting { .. } => {
                if self.wake_of(actor).is_some_and(Wake::take) {
                    "by signal; ".into()
                } else {
                    "by time-out; ".into()
                }
            }
            State::Held => "released; ".into(),
            State::Receiving { deadline, .. } if !self.can_receive() => {
                if crate::mono::now() >= deadline {
                    "at its deadline; ".into()
                } else {
                    "at a poll, cancelled; ".into()
                }
            }
            _ => String::new(),
        }
    }

    /// One step of `actor`, which must be enabled.
    pub(super) fn step(&mut self, actor: Actor) -> ActionResult {
        if !self.enabled(actor) {
            return Err(format!(
                "choice not enabled: {actor} is {}",
                describe(self.state(actor))
            ));
        }
        let resumed = self.resume(actor);
        // What the step asks of a transport runs once it is over: the
        // step never reads it half done.
        let gate = Arc::clone(&self.gate);
        let closed = GateClosed::close(&gate);
        let outcome = match actor {
            Actor::Coord => self.coord_step(),
            Actor::Writer => self.writer_step(),
            Actor::Shard(index) => self.shard_step(index),
        };
        drop(closed);
        Ok(format!("{resumed}{}", outcome?))
    }

    /// The state after a step that asked to wait `timeout` from now.
    fn wait_for(timeout: Option<Duration>) -> State {
        State::Waiting {
            until: timeout.map(|timeout| crate::mono::now() + timeout),
        }
    }

    // ---- the writer ----------------------------------------------------

    fn writer_step(&mut self) -> ActionResult {
        if let Some(start) = self.writer_start.take() {
            // The thread's start-up: the store opens and the boot is offered.
            return Ok(match start.boot() {
                Some(writer_loop) => {
                    self.writer_loop = Some(writer_loop);
                    self.writer_state = State::Ready;
                    "boot offered".into()
                }
                None => {
                    self.writer_state = State::Exited;
                    self.writer_exit = Some(Ok(()));
                    "boot failed; exit ok".into()
                }
            });
        }
        let writer_loop = self.writer_loop.as_mut().ok_or("no writer loop")?;
        let turn_number = self.writer_turn.get() + 1;
        self.writer_turn.set(turn_number);
        let turn = writer_loop.turn();
        // What the thread's loop does after each pass.
        writer_loop.announce_cancel();
        if self.writer_stop_turn.is_none() && writer_loop.stopping() {
            self.writer_stop_turn = Some(turn_number);
        }
        Ok(match turn {
            WriterTurn::Again => {
                self.writer_state = State::Ready;
                "again".into()
            }
            WriterTurn::Wait { timeout, stalled } => {
                self.writer_state = Self::wait_for(timeout);
                format!(
                    "wait{}{}",
                    timeout.map_or(String::new(), |timeout| format!(
                        " {}ms",
                        timeout.as_millis()
                    )),
                    if stalled { " stalled" } else { "" }
                )
            }
            WriterTurn::Exit(result) => {
                self.writer_state = State::Exited;
                let unread = writer_loop.coordinator_replies_queued();
                let outcome = format!("{}; {unread} unread by the coordinator", exit_text(&result));
                // What the thread returns, as its join hands it over.
                *self.writer_exit_cell.lock().unwrap() = Some(result.clone());
                self.writer_exit = Some(result);
                // The thread ends: its state, its lanes' ends with it.
                self.writer_loop = None;
                outcome
            }
        })
    }

    // ---- the delivery shards -------------------------------------------

    fn shard_step(&mut self, index: usize) -> ActionResult {
        let shard = self.shards.get_mut(index).ok_or("no such shard")?;
        let registering = !self.announced[index];
        if registering {
            return Ok(match shard.register() {
                Ok(Registration::Held) => {
                    self.shard_states[index] = State::Held;
                    "held".into()
                }
                Ok(Registration::Wait(wait)) => {
                    self.shard_states[index] = Self::wait_for(Some(wait));
                    format!("registering; wait {}ms", wait.as_millis())
                }
                Ok(Registration::Ready) => {
                    self.announced[index] = true;
                    self.shard_states[index] = State::Ready;
                    "registered; readiness sent".into()
                }
                Err(failure) => {
                    self.shard_states[index] = State::Exited;
                    format!("exit err {}", failure.code)
                }
            });
        }
        Ok(match shard.pass() {
            Ok(ShardPass::Again) => {
                self.shard_states[index] = State::Ready;
                "again".into()
            }
            Ok(ShardPass::Wait(wait)) => {
                self.shard_states[index] = Self::wait_for(Some(wait));
                format!("wait {}ms", wait.as_millis())
            }
            Ok(ShardPass::Exit) => {
                self.shard_states[index] = State::Exited;
                "exit ok".into()
            }
            Err(failure) => {
                self.shard_states[index] = State::Exited;
                format!("exit err {}", failure.code)
            }
        })
    }

    /// What stepped shard `index`'s thread returned, once it exited.
    pub(super) fn shard_exit(&self, index: usize) -> Option<&Result<(), Failure>> {
        self.shards.get(index).and_then(SteppedShard::exit)
    }

    // ---- the coordinator -----------------------------------------------

    fn coord_step(&mut self) -> ActionResult {
        match self.coord_phase {
            CoordPhase::Boot => self.coord_boot(),
            CoordPhase::Recover => self.coord_recover(),
            CoordPhase::Recovered => self.coord_recovered(),
            CoordPhase::Collect => self.coord_collect(),
            CoordPhase::Collected => self.coord_collected(),
            CoordPhase::Register => self.coord_register(),
            CoordPhase::ShardsReady => self.coord_shards_ready(),
            CoordPhase::Serving => self.coord_serve(),
        }
    }

    /// The coordinator's thread ends with `failure`, recorded for the stop
    /// path.
    pub(super) fn coord_fails(&mut self, failure: Failure) -> ActionResult {
        self.coord_state = State::Exited;
        let outcome = format!("exit err {}", failure.code);
        self.coord_exit = Some(Err(failure));
        Ok(outcome)
    }

    /// The writer's boot, taken, and the runtime `runtime_on_boot` builds
    /// on it, as `run_inner` does.
    fn coord_boot(&mut self) -> ActionResult {
        let writer = self.writer_side.take().ok_or("the coordinator booted")?;
        let boot = match writer.boot.try_recv() {
            Ok(Ok(boot)) => boot,
            Ok(Err(failure)) => return self.coord_fails(failure),
            Err(_) => return self.coord_fails(Failure::plain("startup_deadline")),
        };
        self.collect_closed = boot.collect_closed;
        let wake = writer.wake.clone();
        let built = super::start::runtime_on_boot(
            StoreHandle::Threaded(writer),
            boot,
            wake,
            Hooks::default(),
            &self.events,
            None,
            self.limits,
            self.k,
        );
        match built {
            Ok(runtime) => self.runtime = Some(runtime),
            Err(failure) => return self.coord_fails(failure),
        }
        self.coord_phase = CoordPhase::Recover;
        self.coord_state = State::Ready;
        Ok("booted".into())
    }

    fn coord_recover(&mut self) -> ActionResult {
        if let Err(failure) = super::start::check_startup_cancel(&self.cancel) {
            return self.coord_fails(failure);
        }
        let runtime = self.runtime.as_mut().ok_or("no runtime")?;
        // `exec_recovery` sends blocking: its lane has room.
        let held = threaded(runtime).sender.queued();
        if held + SEND_HEADROOM > crate::writer::QUEUE {
            return Err(format!("the request lane holds {held}: a send could block"));
        }
        match runtime.writer.exec_recovery(self.recovery.cursor) {
            Ok(None) => {}
            Ok(Some(_)) => return Err("a threaded writer answered inline".into()),
            Err(failure) => return self.coord_fails(failure),
        }
        self.coord_phase = CoordPhase::Recovered;
        let now = crate::mono::now();
        self.coord_state = State::Receiving {
            deadline: now + BOOT_WAIT,
            polls: Some(now),
        };
        Ok("recovery asked".into())
    }

    /// The answer `startup_reply` takes from `receiver`: one waiting, or the
    /// failure of a lane without a sender, a cancelled start-up or a
    /// deadline passed (`code`).
    fn startup_reply<T>(
        receiver: &crate::wake::LaneReceiver<T>,
        cancel: &AtomicBool,
        code: &'static str,
    ) -> Result<T, Failure> {
        match receiver.try_recv() {
            Ok(reply) => Ok(reply),
            Err(TryRecvError::Disconnected) => Err(Failure::plain("writer_disconnected")),
            Err(TryRecvError::Empty) => {
                super::start::check_startup_cancel(cancel)?;
                Err(Failure::plain(code))
            }
        }
    }

    /// The recovery page the writer published, applied by `Recovery::apply`;
    /// after the last one, the collection of closed receipts if the boot
    /// asked for it, else the coordinator's receipt registration.
    fn coord_recovered(&mut self) -> ActionResult {
        let runtime = self.runtime.as_mut().ok_or("no runtime")?;
        let applied = Self::startup_reply(
            &threaded(runtime).receiver,
            &self.cancel,
            "recovery_deadline",
        )
        .and_then(|response| self.recovery.apply(runtime, response, &self.cancel));
        let last = match applied {
            Ok(last) => last,
            Err(failure) => return self.coord_fails(failure),
        };
        self.coord_state = State::Ready;
        if !last {
            self.coord_phase = CoordPhase::Recover;
            return Ok("recovery page applied".into());
        }
        if let Err(failure) = self.recovery.finish(runtime) {
            return self.coord_fails(failure);
        }
        if self.collect_closed {
            let collection = match super::start::closed_collection(runtime.epoch) {
                Ok(collection) => collection,
                Err(failure) => return self.coord_fails(failure),
            };
            self.collection = Some((collection, crate::mono::now() + COLLECTION_WAIT, 0));
            self.coord_phase = CoordPhase::Collect;
            Ok("recovered; closed receipts to collect".into())
        } else {
            self.coord_phase = CoordPhase::Register;
            Ok("recovered".into())
        }
    }

    /// One attempt of the start-up collection of closed receipts.
    fn coord_collect(&mut self) -> ActionResult {
        let (collection, deadline, attempts) = self.collection.ok_or("no collection")?;
        if attempts == 128 {
            return self.coord_fails(Failure::plain("startup_collection_budget"));
        }
        if let Err(failure) = super::start::check_startup_cancel(&self.cancel) {
            return self.coord_fails(failure);
        }
        if crate::mono::now() >= deadline {
            return self.coord_fails(Failure::plain("startup_collection_deadline"));
        }
        self.collection = Some((collection, deadline, attempts + 1));
        let runtime = self.runtime.as_mut().ok_or("no runtime")?;
        match runtime.writer.exec_closed_collection(collection) {
            Ok(None) => {}
            Ok(Some(_)) => return Err("a threaded writer answered inline".into()),
            Err(failure) => return self.coord_fails(failure),
        }
        self.coord_phase = CoordPhase::Collected;
        self.coord_state = State::Receiving {
            deadline,
            polls: Some(crate::mono::now()),
        };
        Ok("closed receipts asked".into())
    }

    fn coord_collected(&mut self) -> ActionResult {
        let (collection, _, attempts) = self.collection.ok_or("no collection")?;
        let runtime = self.runtime.as_mut().ok_or("no runtime")?;
        let answered = Self::startup_reply(
            &threaded(runtime).control_receiver,
            &self.cancel,
            "startup_collection_deadline",
        )
        .and_then(|reply| super::start::closed_collection_reply(&self.events, collection, reply));
        match answered {
            Ok(Some(true)) => {
                self.coord_phase = CoordPhase::Register;
                self.coord_state = State::Ready;
                Ok("closed receipts collected".into())
            }
            Ok(_) if attempts == 128 => {
                self.coord_fails(Failure::plain("startup_collection_budget"))
            }
            Ok(Some(false)) => {
                self.coord_phase = CoordPhase::Collect;
                self.coord_state = State::Ready;
                Ok("closed receipts collected in part".into())
            }
            Ok(None) => {
                self.coord_phase = CoordPhase::Collect;
                self.coord_state = State::Sleeping {
                    until: crate::mono::now() + Duration::from_millis(2),
                };
                Ok("collection undecided; pause 2ms".into())
            }
            Err(failure) => self.coord_fails(failure),
        }
    }

    /// The coordinator's own receipt registration, one iteration of its
    /// loop: once ready, the shards are built or, without shards, the run
    /// listens; until then one `registration_pass` and a pause of 1 ms.
    fn coord_register(&mut self) -> ActionResult {
        let runtime = self.runtime.as_mut().ok_or("no runtime")?;
        let mut outcome = String::new();
        let deadline = match self.registration_deadline {
            Some(deadline) => deadline,
            None => {
                let queued = super::start::check_startup_cancel(&self.cancel)
                    .and_then(|()| runtime.queue(Input::MaintainReceipts));
                if let Err(failure) = queued {
                    return self.coord_fails(failure);
                }
                let deadline = crate::mono::now() + REGISTRATION_WAIT;
                self.registration_deadline = Some(deadline);
                outcome.push_str("registration asked; ");
                deadline
            }
        };
        if runtime.owner.collection_ready() {
            outcome.push_str("registered; ");
            return if self.k > 0 {
                let built = self.coord_shards()?;
                Ok(format!("{outcome}{built}"))
            } else {
                let serving = self.coord_listens()?;
                Ok(format!("{outcome}{serving}"))
            };
        }
        if crate::mono::now() >= deadline {
            return self.coord_fails(Failure::plain("receipt_registration_deadline"));
        }
        if let Err(failure) = super::start::registration_pass(runtime, &self.cancel) {
            return self.coord_fails(failure);
        }
        self.coord_state = State::Sleeping {
            until: crate::mono::now() + Duration::from_millis(1),
        };
        outcome.push_str("registering; pause 1ms");
        Ok(outcome)
    }

    /// The clocks and the receipt policy announced, then the cancel flag
    /// checked before the listener is bound, then the run listens: a client
    /// can connect and the acceptor runs. As in `run_inner`, a cancel set
    /// after the registration does not suppress the announcements.
    fn coord_listens(&mut self) -> ActionResult {
        let runtime = self.runtime.as_mut().ok_or("no runtime")?;
        let announced =
            super::start::announce_clocks(runtime, &self.events, self.limits, self.collect_closed)
                .and_then(|()| super::start::check_startup_cancel(&self.cancel));
        if let Err(failure) = announced {
            return self.coord_fails(failure);
        }
        self.coord_phase = CoordPhase::Serving;
        self.coord_state = State::Ready;
        Ok("listening".into())
    }

    /// Builds the delivery shards (none runs yet); the coordinator then
    /// waits for their readiness.
    fn coord_shards(&mut self) -> ActionResult {
        let runtime = self.runtime.as_mut().ok_or("no runtime")?;
        if let Err(failure) = super::start::check_startup_cancel(&self.cancel) {
            return self.coord_fails(failure);
        }
        let outboxes = (1..=self.k)
            .map(|index| {
                runtime
                    ._authority
                    .create_outbox(
                        LogicalOwnerId::new(index as u64),
                        NonZeroUsize::new(self.limits.effect_box).expect("nonzero"),
                        nz(64),
                    )
                    .unwrap()
            })
            .collect();
        let shard_limits = runtime.owner.shard_limits().ok_or("no shard limits")?;
        let handles = runtime.writer.threaded_mut().take_shard_handles();
        if self.keep_shard_senders {
            self.shard_request_senders =
                handles.iter().map(|handle| handle.sender.clone()).collect();
            self.shard_control_senders = handles
                .iter()
                .map(|handle| handle.control_sender.clone())
                .collect();
        }
        let built = crate::delivery_shard::ShardPool::stepped(
            outboxes,
            handles,
            shard_limits,
            self.limits,
            runtime.events.clone(),
            runtime.clock.clone(),
            runtime.wake.clone(),
            Arc::clone(&self.cancel),
        );
        let (pool, shards) = match built {
            Ok(built) => built,
            Err((failure, shards)) => {
                // The shards already started are stopped with the pool.
                runtime.set_shards(failure.started.map(|pool| *pool));
                self.adopt_shards(shards);
                return self.coord_fails(failure.failure);
            }
        };
        runtime.set_shards(Some(pool));
        self.adopt_shards(shards);
        self.coord_phase = CoordPhase::ShardsReady;
        self.next_ready = 0;
        self.coord_state = State::Receiving {
            deadline: crate::mono::now() + SHARD_READY_WAIT,
            polls: None,
        };
        Ok(format!("{} shards built", self.k))
    }

    fn adopt_shards(&mut self, shards: Vec<SteppedShard>) {
        self.shard_states = vec![State::Ready; shards.len()];
        self.announced = vec![false; shards.len()];
        self.shards = shards;
    }

    /// The readiness of the shards, in shard order, each awaited until its
    /// own deadline as `ShardPool::spawn` awaits it: every readiness sent
    /// in order is taken; the first failure, a lost sender or a passed
    /// deadline ends the coordinator. Once all are taken, the run listens.
    fn coord_shards_ready(&mut self) -> ActionResult {
        let State::Receiving { mut deadline, .. } = self.coord_state else {
            return Err("the coordinator awaits no readiness".into());
        };
        let mut taken = Vec::new();
        while self.next_ready < self.shards.len() {
            let index = self.next_ready;
            match self.shards[index].ready.try_recv() {
                Ok(Ok(())) => {
                    taken.push(index.to_string());
                    self.next_ready += 1;
                    deadline = crate::mono::now() + SHARD_READY_WAIT;
                }
                Ok(Err(failure)) => return self.coord_fails(failure),
                Err(mpsc::TryRecvError::Disconnected) => {
                    return self.coord_fails(Failure::plain("shard_startup_deadline"));
                }
                Err(mpsc::TryRecvError::Empty) if crate::mono::now() >= deadline => {
                    return self.coord_fails(Failure::plain("shard_startup_deadline"));
                }
                Err(mpsc::TryRecvError::Empty) => {
                    self.coord_state = State::Receiving {
                        deadline,
                        polls: None,
                    };
                    return Ok(format!("readiness of shard {} taken", taken.join(", ")));
                }
            }
        }
        let serving = self.coord_listens()?;
        Ok(format!("shards ready; {serving}"))
    }

    /// One pass of the served loop of `runtime/start.rs`: the accepts, one
    /// reading of the clock, `turn_at`, then its decision (`served_end`):
    /// a signal raised during the pass is consumed and the next pass
    /// follows at once, as in the served loop.
    fn coord_serve(&mut self) -> ActionResult {
        self.check_send_room()?;
        let mut accepted = Vec::new();
        let runtime = self.runtime.as_mut().ok_or("no runtime")?;
        let before = runtime.progress;
        // `accept_some`, with the replay's acceptor lane.
        let lane = &mut self.accepted;
        let accepts_drained = match super::start::accept_from(
            runtime,
            crate::security::ListenerId(0),
            || {
                Ok(lane.pop_front().map_or(
                    super::start::AcceptLane::Empty,
                    super::start::AcceptLane::Accepted,
                ))
            },
            |runtime, (client, stream)| {
                let generation = if runtime.accept(crate::security::ListenerId(0), stream)? {
                    runtime.generation
                } else {
                    ConnectionGeneration::new(0)
                };
                accepted.push((client, generation));
                Ok(())
            },
        ) {
            Ok(drained) => drained == Some(true),
            Err(failure) => return self.coord_fails(failure),
        };
        let held = super::start::CloseCreditHold::after_accepts(runtime, accepts_drained);
        let now = crate::mono::now();
        if let Err(failure) = runtime.turn_at(now) {
            return self.coord_fails(failure);
        }
        let idle = runtime.progress == before;
        // A transport held for close credit is taken by the pass after the
        // one that returned the credit, as in the served loop.
        let end = if held.returned(runtime) {
            None
        } else {
            runtime.served_end(idle, accepts_drained, now)
        };
        let mut outcome = String::new();
        for (client, generation) in accepted {
            outcome.push_str(&format!("accepted {client} as {}; ", generation.get()));
            if let Some(entry) = self.clients.get_mut(&client) {
                entry.generation = Some(generation);
            }
        }
        match end.and_then(PassEnd::wait_until) {
            Some(until) => {
                self.coord_state = State::Waiting { until };
                match until {
                    Some(until) => outcome.push_str(&format!(
                        "wait {}ms",
                        until.saturating_duration_since(now).as_millis()
                    )),
                    None => outcome.push_str("wait for a signal"),
                }
            }
            None => {
                self.coord_state = State::Ready;
                outcome.push_str("again");
            }
        }
        Ok(outcome)
    }

    /// A coordinator pass may send blocking on a shard's lane: each has room.
    fn check_send_room(&self) -> Result<(), String> {
        let Some(pool) = self
            .runtime
            .as_ref()
            .and_then(|runtime| runtime.shards.as_ref())
        else {
            return Ok(());
        };
        for index in 0..self.k {
            let room = pool.coordinator_lane_room(index);
            if room < SEND_HEADROOM {
                return Err(format!(
                    "shard {index}'s lane has room for {room}: a send could block"
                ));
            }
        }
        Ok(())
    }

    // ---- the clients ---------------------------------------------------

    /// A client connects. The run must listen; the kernel holds the
    /// connection until the acceptor takes it.
    fn connect(&mut self, client: &str) -> ActionResult {
        if self.clients.contains_key(client) {
            return Err(format!("client {client} exists"));
        }
        if self.coord_phase != CoordPhase::Serving || self.runtime.is_none() {
            return Err(format!(
                "{client} cannot connect: the run does not listen ({:?})",
                self.coord_phase
            ));
        }
        let socket = TcpStream::connect(self.listener.local_addr().unwrap())
            .map_err(|error| format!("connect: {error}"))?;
        socket.set_nodelay(true).unwrap();
        let (accepted, _) = self
            .listener
            .accept()
            .map_err(|error| format!("accept: {error}"))?;
        self.backlog.push_back((client.to_owned(), accepted));
        self.clients.insert(
            client.to_owned(),
            Client {
                socket,
                generation: None,
                connack_bytes: None,
            },
        );
        Ok("connected; in the listener's backlog".into())
    }

    /// The acceptor takes the oldest connection of the backlog, hands it to
    /// the coordinator's lane and signals the coordinator, as `Acceptor`
    /// does. It runs only while the run listens, and blocks while its lane
    /// holds `ACCEPTED_SLOTS` transports.
    fn acceptor(&mut self) -> ActionResult {
        let runtime = match self.runtime.as_ref() {
            Some(runtime) if self.coord_phase == CoordPhase::Serving => runtime,
            _ => return Err("choice not enabled: the acceptor does not run".into()),
        };
        if self.accepted.len() >= ACCEPTED_SLOTS {
            return Err(format!(
                "choice not enabled: the acceptor's lane holds {ACCEPTED_SLOTS}"
            ));
        }
        let (client, stream) = self
            .backlog
            .pop_front()
            .ok_or("choice not enabled: the backlog is empty")?;
        let outcome = format!("took {client}");
        // Sent first, then signalled, as `Acceptor::spawn` does.
        self.accepted.push_back((client, stream));
        runtime.wake.wake();
        Ok(outcome)
    }

    fn client(&mut self, client: &str) -> Result<&mut Client, String> {
        self.clients
            .get_mut(client)
            .ok_or_else(|| format!("no client {client}"))
    }

    /// The connection the coordinator accepted for `client`.
    pub(super) fn generation(&self, client: &str) -> Result<ConnectionGeneration, String> {
        self.clients
            .get(client)
            .and_then(|client| client.generation)
            .ok_or_else(|| format!("the coordinator has not accepted {client}"))
    }

    /// The client writes `packet` on its socket.
    fn send(&mut self, client: &str, packet: &[u8]) -> ActionResult {
        self.client(client)?
            .socket
            .write_all(packet)
            .map_err(|error| format!("write: {error}"))?;
        Ok(format!("{} bytes written", packet.len()))
    }

    /// Bounded passive wait for `fact`: it reads, drains and runs nothing.
    /// `fact` answers `Some(true)` once the fact holds, `Some(false)` while
    /// it may still come, and `None` once it cannot come any more.
    fn observe(&self, what: &str, fact: impl Fn(&Self) -> Option<bool>) -> ActionResult {
        let started = Instant::now();
        loop {
            match fact(self) {
                Some(true) => return Ok(format!("{what} seen")),
                None => return Err(format!("{what} can no longer come")),
                Some(false) => {}
            }
            if started.elapsed() > self.patience {
                return Err(format!("{what} did not happen within {:?}", self.patience));
            }
            thread::sleep(Duration::from_micros(200));
        }
    }

    /// Whether the coordinator will see what `generation`'s transport
    /// published: the connection is marked ready and, the coordinator
    /// waiting, its wake is signalled.
    fn published(&self, runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
        runtime.ready_peers.holds(generation.get())
            && (!matches!(self.coord_state, State::Waiting { .. }) || runtime.wake.is_pending())
    }

    /// `client`'s transport has queued a packet of `kind` for the
    /// coordinator (found without taking it), marked its connection ready
    /// and, the coordinator waiting, signalled it: the next coordinator
    /// pass reads the packet.
    fn expect_incoming(&mut self, client: &str, kind: &str) -> ActionResult {
        let generation = self.generation(client)?;
        let packet_type = match kind {
            "connect" => 1,
            "publish" => 3,
            "subscribe" => 8,
            "pingreq" => 12,
            "disconnect" => 14,
            _ => return Err(format!("unknown packet kind {kind:?}")),
        };
        self.observe(&format!("{kind} of {client}"), |world| {
            let runtime = world.runtime.as_ref()?;
            let io = &runtime.peers.get(&generation)?.io;
            let (packets, _, ended) = io.queued_for_core();
            if packets.iter().any(|first| first >> 4 == packet_type) {
                return Some(world.published(runtime, generation));
            }
            (!ended).then_some(false)
        })
    }

    /// `client`'s transport has queued the receipt of a completed write of
    /// the frame `kind` names for the coordinator (found without taking
    /// it), marked its connection ready and, the coordinator waiting,
    /// signalled it. `connack`: the size of the CONNACK the client read;
    /// otherwise a size in bytes.
    fn expect_written(&mut self, client: &str, kind: &str) -> ActionResult {
        let generation = self.generation(client)?;
        let (bytes, what) = match kind {
            "connack" => (
                self.clients
                    .get(client)
                    .and_then(|client| client.connack_bytes)
                    .ok_or_else(|| format!("{client} has read no CONNACK"))?,
                format!("completed write of the connack of {client}"),
            ),
            _ => {
                let bytes: usize = kind
                    .parse()
                    .map_err(|_| format!("unknown frame kind {kind:?}"))?;
                (
                    bytes,
                    format!("completed write of {bytes} bytes of {client}"),
                )
            }
        };
        self.observe(&what, |world| {
            let runtime = world.runtime.as_ref()?;
            let io = &runtime.peers.get(&generation)?.io;
            let (_, writes, ended) = io.queued_for_core();
            if writes.contains(&bytes) {
                return Some(world.published(runtime, generation));
            }
            (!ended).then_some(false)
        })
    }

    /// A client read: a complete CONNACK with this reason code arrives on
    /// `client`'s socket as the first bytes it receives, and the client
    /// takes it. Reading can return TCP receive credit to the broker's side
    /// of the connection.
    fn expect_connack(&mut self, client: &str, code: &str) -> ActionResult {
        let code = u8::from_str_radix(code.trim_start_matches("0x"), 16)
            .map_err(|_| format!("reason code {code:?}"))?;
        let entry = self.client(client)?;
        let frame = read_complete_frame(&mut entry.socket)?;
        match frame.as_slice() {
            [0x20, _, flags, reason, ..] if *reason == code => {
                entry.connack_bytes = Some(frame.len());
                Ok(format!(
                    "CONNACK {reason:#04x} session present {}",
                    flags & 1
                ))
            }
            _ => Err(format!(
                "{client} received {frame:02x?}, not CONNACK {code:#04x}"
            )),
        }
    }

    /// A client read: `client`'s socket ends with nothing received.
    fn expect_closed(&mut self, client: &str) -> ActionResult {
        let socket = &mut self.client(client)?.socket;
        socket.set_read_timeout(Some(PATIENCE)).unwrap();
        let mut buffer = [0u8; 16];
        match socket.read(&mut buffer) {
            Ok(0) => Ok("closed, nothing received".into()),
            Ok(read) => Err(format!("{client} received {:02x?}", &buffer[..read])),
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {
                Ok("reset, nothing received".into())
            }
            Err(error) => Err(format!("{client} stayed open: {error}")),
        }
    }

    /// Every transport of the run, open or closing, rests
    /// (`Connection::settle_for_test`): no run of its task asked for,
    /// queued or in progress, the last one idle, no frame queued unless
    /// held. A bounded passive wait: it asks nothing of a reactor, drains
    /// no lane, wakes no actor and moves no time, so a frame queued with no
    /// run asked for fails it instead of being written.
    fn settle(&mut self) -> ActionResult {
        let Some(runtime) = self.runtime.as_ref() else {
            return Ok("no runtime".into());
        };
        for connection in runtime
            .peers
            .values()
            .map(|peer| &peer.io)
            .chain(runtime.retiring.iter())
        {
            connection.settle_for_test(self.patience)?;
        }
        // The connections still retiring are pruned once their transport
        // finished, in real time: only the open ones are counted, so that
        // a run's text does not depend on it.
        Ok(format!("{} settled", runtime.peers.len()))
    }

    /// Nothing was ever handed to `client`'s transport for writing, and the
    /// client has received nothing.
    fn expect_untouched(&mut self, client: &str) -> ActionResult {
        let generation = self.generation(client)?;
        let runtime = self.runtime.as_ref().ok_or("no runtime")?;
        let peer = runtime
            .peers
            .get(&generation)
            .ok_or_else(|| format!("{client} has no connection"))?;
        if !peer.io.outgoing_untouched() {
            return Err(format!("a frame was queued for {client}"));
        }
        let socket = &mut self.client(client)?.socket;
        socket.set_nonblocking(true).unwrap();
        let mut byte = [0u8; 1];
        let peeked = socket.peek(&mut byte);
        socket.set_nonblocking(false).unwrap();
        match peeked {
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                Ok("nothing queued or received".into())
            }
            Ok(_) => Err(format!("{client} received bytes")),
            Err(error) => Err(format!("{client}: {error}")),
        }
    }
}

impl Drop for World {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!(
                "--- replay schedule as executed ---\n{}---",
                self.executed_text()
            );
        }
        crate::net::reactor::ungate_new_links_for_test(&self.gate);
        self.gate.open();
        // The transports end with the world, as `run_inner` closes them.
        if let Some(runtime) = self.runtime.as_mut() {
            for (_, peer) in std::mem::take(&mut runtime.peers) {
                peer.io.close();
                runtime.retiring.push(peer.io);
            }
            let deadline = Instant::now() + PATIENCE;
            for connection in &runtime.retiring {
                while !connection.is_finished() && Instant::now() < deadline {
                    thread::sleep(Duration::from_millis(1));
                }
            }
        }
    }
}

/// A state, its instants read from now on the virtual clock.
fn describe(state: State) -> String {
    let to_go = |at: Instant| at.saturating_duration_since(crate::mono::now()).as_millis();
    match state {
        State::Waiting { until: Some(until) } => format!("waiting, {}ms to go", to_go(until)),
        State::Waiting { until: None } => "waiting for a signal".to_owned(),
        State::Sleeping { until } => format!("paused, {}ms to go", to_go(until)),
        State::Receiving { deadline, .. } => {
            format!("receiving, its deadline {}ms away", to_go(deadline))
        }
        other => format!("{other:?}"),
    }
}

/// The owners' side of the runtime's threaded writer.
fn threaded<'r>(runtime: &'r Runtime<'_>) -> &'r Writer {
    match &runtime.writer {
        StoreHandle::Threaded(writer) => writer,
        StoreHandle::Direct(_) => panic!("a replay runs the threaded writer"),
    }
}

fn exit_text(result: &Result<(), Failure>) -> String {
    match result {
        Ok(()) => "exit ok".into(),
        Err(failure) => format!("exit err {}", failure.code),
    }
}

/// An MQTT 5.0 CONNECT: `id`, no clean start, the Session Expiry Interval
/// `expiry` in seconds (0xFFFFFFFF, never, without one), Keep Alive 0, no
/// Will.
fn connect_v5(id: &[u8], expiry: Option<u32>) -> Vec<u8> {
    let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 5, 0x00, 0, 0];
    body.extend_from_slice(&[5, 0x11]);
    body.extend_from_slice(&expiry.unwrap_or(u32::MAX).to_be_bytes());
    body.extend_from_slice(&u16::try_from(id.len()).unwrap().to_be_bytes());
    body.extend_from_slice(id);
    let mut packet = vec![0x10, u8::try_from(body.len()).unwrap()];
    packet.extend_from_slice(&body);
    packet
}

/// Reads one complete frame of at most 127 bytes of body, waiting at most
/// `PATIENCE` for it.
fn read_complete_frame(socket: &mut TcpStream) -> Result<Vec<u8>, String> {
    socket.set_read_timeout(Some(PATIENCE)).unwrap();
    let mut header = [0u8; 2];
    socket
        .read_exact(&mut header)
        .map_err(|error| format!("no frame: {error}"))?;
    if header[1] & 0x80 != 0 {
        return Err(format!("a long frame: {header:02x?}"));
    }
    let mut frame = header.to_vec();
    frame.resize(2 + usize::from(header[1]), 0);
    socket
        .read_exact(&mut frame[2..])
        .map_err(|error| format!("a cut frame: {error}"))?;
    Ok(frame)
}
