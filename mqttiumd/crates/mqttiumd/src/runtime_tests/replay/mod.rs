//! Deterministic replays of the threaded runtime on one test thread.
//!
//! The coordinator (`Runtime::turn_at` then `Runtime::after_pass`, as the
//! served loop of `runtime/start.rs` calls them), the threaded writer
//! (`WriterLoop::turn`) and the delivery shards (`SteppedShard::register`
//! until ready, then `SteppedShard::pass`) run one step at a time, in the
//! order of an explicit schedule (`mqttiumd-replay/v1`). Nothing else is
//! simulated: the SQLite store, the lanes and their `Wake`s, the reactor
//! threads and the client sockets are the product's. Their monotonic clock
//! is the frozen virtual clock of this thread (`crate::mono`), moved only by
//! the schedule; the session clock is the system's.
//!
//! An actor may be stepped only when it is enabled: ready, or waiting with
//! its real `Wake` pending or its time-out reached on the virtual clock, or
//! blocked on a lane that holds an item. A step chosen while its actor is
//! not enabled fails the replay: a schedule cannot invent progress. A wake
//! is consumed only on the return from a wait, and each such return is
//! recorded as by signal or by time-out.
//!
//! The transport stays real and runs on its own threads. A schedule never
//! waits for it in general: it waits for one named fact (an incoming frame
//! of a connection, a CONNACK on a client's socket, a closed socket) by a
//! bounded passive observation that drains no lane, wakes no actor, runs no
//! step and moves no time. A fact that does not come fails the replay.
//!
//! On failure the schedule as executed is printed, each line with its
//! outcome after `#`: the text is itself a schedule, to be kept as a test.
//!
//! What the replays do not establish: anything about Keep Alive (every
//! client asks for none, and reception times are real), OS scheduling and
//! fairness, lock contention, the check-to-park race of `Wake::wait`, or the
//! delivery of wake-ups by the kernel. The real-thread tests and the Loom
//! harnesses keep those.
use super::*;
use crate::delivery_shard::{Registration, ShardPass, SteppedShard};
use crate::wake::Wake;
use crate::writer::{Response, WriterLoop, WriterStart, WriterTurn};
use std::cell::RefCell;
use std::io::{Read, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::rc::Rc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::mpsc;

mod r1;
#[cfg(feature = "test-hooks")]
mod r2;
mod selftests;

/// The version line every schedule starts with.
const VERSION: &str = "mqttiumd-replay/v1";

/// The bound of a passive wait for a transport fact, and of a replay.
const PATIENCE: Duration = Duration::from_secs(30);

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

/// Where an actor stands between two of its steps.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    /// Its next step runs at once.
    Ready,
    /// Waiting on its `Wake` for a signal or until `until`.
    Waiting { until: Instant },
    /// Blocked receiving on a lane (the coordinator's start-up waits).
    Receiving,
    /// Held by the start-up seam before it registers.
    Held,
    /// Ended; it has no step any more.
    Exited,
}

/// The coordinator's start-up, one scheduled step each, then its loop.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum CoordPhase {
    /// Takes the writer's boot and builds the runtime on it.
    Boot,
    /// Asks the writer for the next recovery page.
    Recover,
    /// Applies the recovery page the writer published.
    Recovered,
    /// Builds the delivery shards (none run yet).
    Shards,
    /// Takes each shard's readiness, as `ShardPool::spawn` waits for it.
    ShardsReady,
    /// The served loop: accepts, `turn_at`, `after_pass`.
    Serving,
}

/// A client of the replay, connected through real TCP.
pub(super) struct Client {
    pub(super) socket: TcpStream,
    /// The connection the coordinator accepted for it.
    pub(super) generation: Option<ConnectionGeneration>,
}

/// One executed line of a schedule and what it did.
struct Executed {
    line: String,
    outcome: String,
}

/// The real-time guard of a replay: past `PATIENCE * 2` it prints the
/// schedule executed so far and ends the process.
struct Watchdog {
    log: Arc<Mutex<String>>,
    done: Option<mpsc::Sender<()>>,
}

impl Watchdog {
    fn arm() -> Self {
        let log = Arc::new(Mutex::new(String::new()));
        let (done, armed) = mpsc::channel::<()>();
        let seen = Arc::clone(&log);
        thread::spawn(move || {
            if let Err(mpsc::RecvTimeoutError::Timeout) = armed.recv_timeout(PATIENCE * 2) {
                let log = seen.lock().map(|log| log.clone()).unwrap_or_default();
                eprintln!("replay watchdog: stuck after\n{log}");
                std::process::abort();
            }
        });
        Self {
            log,
            done: Some(done),
        }
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        drop(self.done.take());
    }
}

/// What a scenario's own action returns: its outcome, or why it failed.
pub(super) type ActionResult = Result<String, String>;

/// The scenario's interpreter of its own actions: `None` for an action it
/// does not know.
pub(super) type Actions = Rc<RefCell<dyn FnMut(&mut World, &[&str]) -> Option<ActionResult>>>;

/// What the coordinator's stop path takes from a run: its shards, the
/// owners' side of the writer, the journal and the cancel flag.
type StopParts = (
    Option<crate::delivery_shard::ShardPool>,
    &'static mut Writer,
    Events,
    Arc<AtomicBool>,
);

/// A world shared with the seams of the product's stop path, which run the
/// schedule while the coordinator waits there.
pub(super) type Shared = Rc<RefCell<World>>;

/// A scenario that has no action of its own.
pub(super) fn no_actions() -> Actions {
    Rc::new(RefCell::new(|_: &mut World, _: &[&str]| None))
}

/// The actors of one replay, their states and the record of its schedule.
pub(super) struct World {
    header: String,
    pub(super) k: usize,
    pub(super) events: Events,
    pub(super) cancel: Arc<AtomicBool>,
    session_clock: Arc<dyn SessionClock>,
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
    coord_phase: CoordPhase,
    coord_state: State,
    pub(super) coord_exit: Option<Result<(), Failure>>,
    cursor: Option<mqttiumd_store_api::RecoveryCursor>,
    pub(super) shards: Vec<SteppedShard>,
    shard_states: Vec<State>,
    /// Keep a second sender of each shard's request and control lanes to
    /// the writer, as a shard thread left running would hold them
    /// (`keep-shard-senders`).
    keep_shard_senders: bool,
    pub(super) shard_request_senders: Vec<crate::wake::Signalled<crate::writer::Request>>,
    shard_control_senders: Vec<crate::wake::Signalled<crate::writer::ControlRequest>>,
    /// The shard registrations that sent their readiness.
    announced: Vec<bool>,
    /// The release of the first shard, when the start-up seam holds it.
    hold_release: Option<mpsc::Sender<()>>,
    hold_released: bool,
    listener: TcpListener,
    /// Transports the acceptor took and the coordinator has not, with the
    /// name of the client each belongs to.
    accepted: VecDeque<(String, TcpStream)>,
    pub(super) clients: BTreeMap<String, Client>,
    /// The lines of the schedule not executed yet.
    pending: VecDeque<String>,
    executed: Vec<Executed>,
    /// What the coordinator's stop path returned (`stop-run`).
    pub(super) stop_result: Option<Result<(), Failure>>,
    watchdog: Watchdog,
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
    let clock = crate::mono::Frozen::at(Instant::now());
    let header = schedule
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or_default()
        .to_owned();
    let k = header_k(&header).unwrap_or(0);
    let events = Events::open_at(&dir.join("events.jsonl"), crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let session_clock: Arc<dyn SessionClock> =
        Arc::new(crate::session_time::SystemClock::new().unwrap());
    let (writer, start) = Writer::stepped(
        dir.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        Arc::clone(&cancel),
        Arc::clone(&session_clock),
        None,
        false,
        crate::writer::StorageMode::Durable,
        k,
    )
    .unwrap();
    let writer: &'static mut Writer = Box::leak(Box::new(writer));
    let writer_exit_cell = writer.stepped_exit_cell();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    Rc::new(RefCell::new(World {
        header,
        k,
        events,
        cancel,
        session_clock,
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
        coord_state: State::Receiving,
        coord_exit: None,
        cursor: None,
        shards: Vec::new(),
        shard_states: Vec::new(),
        keep_shard_senders: false,
        shard_request_senders: Vec::new(),
        shard_control_senders: Vec::new(),
        announced: Vec::new(),
        hold_release: None,
        hold_released: false,
        listener,
        accepted: VecDeque::new(),
        clients: BTreeMap::new(),
        pending: VecDeque::new(),
        executed: Vec::new(),
        stop_result: None,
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
            "scenario" => {}
            "k" if matches!(value, "0" | "2") => {}
            "store" if value == "sqlite" => {}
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
        let Some(line) = world.borrow_mut().pending.pop_front() else {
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
                borrowed.execute(&words, &mut *scenario)
            }
        };
        world.borrow_mut().record(&words.join(" "), outcome)?;
    }
}

/// The coordinator's stop path, as a run ends: the cancel flag, the
/// shards' `shutdown_reporting`, then `finish_threaded` on the writer. Its
/// waits poll by running the schedule up to the next `poll`; it reads the
/// stepped actors' recorded exits, not join handles. Its real-time budgets
/// are `PATIENCE`, so that a slow commit cannot reach a deadline.
fn stop_run(world: &Shared, actions: &Actions) -> ActionResult {
    let (pool, writer, events, cancel) = world.borrow_mut().take_for_stop()?;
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
    let run = super::start::finish_threaded(writer, &events, &cancel, shards);
    super::start::WRITER_STOP_BUDGET.with(|budget| budget.set(None));
    crate::delivery_shard::STOP_WAIT.with(|seam| seam.borrow_mut().take());
    let outcome = format!(
        "stop path {}{}",
        exit_text(&run),
        masked.map_or(String::new(), |masked| format!(" masking {}", masked.code))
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
        let record = match &outcome {
            Ok(outcome) => outcome.clone(),
            Err(reason) => format!("FAILED: {reason}"),
        };
        self.executed.push(Executed {
            line: line.to_owned(),
            outcome: record,
        });
        if let Ok(mut log) = self.watchdog.log.lock() {
            *log = self.executed_text();
        }
        outcome.map(|_| ())
    }

    /// What the coordinator's stop path takes from the run: the shards, the
    /// owners' side of the writer, the journal and the cancel flag. Every
    /// connection is closed first, as `run_inner` closes them.
    fn take_for_stop(&mut self) -> Result<StopParts, String> {
        let mut runtime = self.runtime.take().ok_or("no runtime to stop")?;
        self.coord_state = State::Exited;
        for (_, peer) in std::mem::take(&mut runtime.peers) {
            peer.io.close();
        }
        let pool = runtime.shards.take();
        let Runtime {
            writer: StoreHandle::Threaded(writer),
            ..
        } = runtime
        else {
            return Err("not a threaded writer".into());
        };
        Ok((pool, writer, self.events.clone(), Arc::clone(&self.cancel)))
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
            ["send", client, "connect", id] => self.send_connect(client, id),
            ["expect", "incoming", client] => self.expect_incoming(client),
            ["expect", "connack", client, code] => self.expect_connack(client, code),
            ["expect", "closed", client] => self.expect_closed(client),
            ["expect", "untouched", client] => self.expect_untouched(client),
            ["expect", "written", client] => self.expect_written(client),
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
                self.wake_of(actor).is_some_and(Wake::is_pending) || crate::mono::now() >= until
            }
            State::Receiving => self.can_receive(),
        }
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
    pub(super) fn wake_of(&self, actor: Actor) -> Option<&Wake> {
        match actor {
            Actor::Coord => self.runtime.as_ref().map(|runtime| &runtime.wake),
            Actor::Writer => self.writer_loop.as_ref().map(WriterLoop::requests),
            Actor::Shard(index) => self.shards.get(index).map(|shard| &shard.wake),
        }
    }

    /// Whether the coordinator's blocking start-up receive would return.
    fn can_receive(&self) -> bool {
        match self.coord_phase {
            CoordPhase::Boot => self.writer_loop.is_some() || self.writer_exit.is_some(),
            CoordPhase::Recovered => self
                .runtime
                .as_ref()
                .is_some_and(|runtime| threaded(runtime).receiver.ready_to_receive()),
            CoordPhase::ShardsReady => self
                .announced
                .iter()
                .zip(&self.shard_states)
                .all(|(announced, state)| *announced || *state == State::Exited),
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
            _ => String::new(),
        }
    }

    /// One step of `actor`, which must be enabled.
    pub(super) fn step(&mut self, actor: Actor) -> ActionResult {
        if !self.enabled(actor) {
            return Err(format!(
                "choice not enabled: {actor} is {:?}",
                self.state(actor)
            ));
        }
        let resumed = self.resume(actor);
        let outcome = match actor {
            Actor::Coord => self.coord_step(),
            Actor::Writer => self.writer_step(),
            Actor::Shard(index) => self.shard_step(index),
        }?;
        Ok(format!("{resumed}{outcome}"))
    }

    /// The state after a step that asked to wait `timeout` from now.
    fn wait_for(timeout: Duration) -> State {
        State::Waiting {
            until: crate::mono::now() + timeout,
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
                    "wait {}ms{}",
                    timeout.as_millis(),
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
                    self.shard_states[index] = Self::wait_for(wait);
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
                self.shard_states[index] = Self::wait_for(wait);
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
            CoordPhase::Shards => self.coord_shards(),
            CoordPhase::ShardsReady => self.coord_shards_ready(),
            CoordPhase::Serving => self.coord_serve(),
        }
    }

    fn coord_fails(&mut self, failure: Failure) -> ActionResult {
        self.coord_state = State::Exited;
        let outcome = format!("exit err {}", failure.code);
        self.coord_exit = Some(Err(failure));
        Ok(outcome)
    }

    fn coord_boot(&mut self) -> ActionResult {
        let writer = self.writer_side.take().ok_or("the coordinator booted")?;
        let boot = match writer.boot.try_recv() {
            Ok(Ok(boot)) => boot,
            Ok(Err(failure)) => return self.coord_fails(failure),
            Err(_) => return self.coord_fails(Failure::plain("startup_deadline")),
        };
        self.runtime = Some(runtime_on(
            writer,
            boot,
            self.k,
            self.events.clone(),
            Arc::clone(&self.session_clock),
        ));
        self.coord_phase = CoordPhase::Recover;
        self.coord_state = State::Ready;
        Ok("booted".into())
    }

    fn coord_recover(&mut self) -> ActionResult {
        let runtime = self.runtime.as_mut().ok_or("no runtime")?;
        // `exec_recovery` sends blocking: its lane has room.
        let held = threaded(runtime).sender.queued();
        if held + SEND_HEADROOM > crate::writer::QUEUE {
            return Err(format!("the request lane holds {held}: a send could block"));
        }
        match runtime.writer.exec_recovery(self.cursor) {
            Ok(None) => {}
            Ok(Some(_)) => return Err("a threaded writer answered inline".into()),
            Err(failure) => return self.coord_fails(failure),
        }
        self.coord_phase = CoordPhase::Recovered;
        self.coord_state = State::Receiving;
        Ok("recovery asked".into())
    }

    fn coord_recovered(&mut self) -> ActionResult {
        let runtime = self.runtime.as_mut().ok_or("no runtime")?;
        let response = match threaded(runtime).receiver.try_recv() {
            Ok(response) => response,
            Err(_) => return self.coord_fails(Failure::plain("writer_disconnected")),
        };
        let Response::Recovery(page) = response else {
            return self.coord_fails(Failure::plain("recovery_protocol"));
        };
        let Ok(page) = page else {
            return self.coord_fails(Failure::plain("recovery_refused"));
        };
        let last = page.next.is_none();
        self.cursor = page.next;
        let applied = runtime
            .queue(Input::Recovery {
                facts: page.facts,
                last,
            })
            .and_then(|()| runtime.drain_inputs());
        if let Err(failure) = applied {
            return self.coord_fails(failure);
        }
        self.coord_state = State::Ready;
        self.coord_phase = if !last {
            CoordPhase::Recover
        } else if runtime.owner.is_recovering() {
            return self.coord_fails(Failure::plain("recovery_incomplete"));
        } else if self.k > 0 {
            CoordPhase::Shards
        } else {
            CoordPhase::Serving
        };
        Ok(if last {
            "recovered".into()
        } else {
            "recovery page applied".into()
        })
    }

    fn coord_shards(&mut self) -> ActionResult {
        let runtime = self.runtime.as_mut().ok_or("no runtime")?;
        let outboxes = (1..=self.k)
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
            Limits::BOUNDED,
            runtime.events.clone(),
            runtime.clock.clone(),
            runtime.wake.clone(),
            Arc::clone(&self.cancel),
        );
        let (pool, shards) = match built {
            Ok(built) => built,
            Err((failure, shards)) => {
                // The shards already started are stopped with the pool.
                runtime.shards = failure.started.map(|pool| *pool);
                self.adopt_shards(shards);
                return self.coord_fails(failure.failure);
            }
        };
        runtime.shards = Some(pool);
        self.adopt_shards(shards);
        self.coord_phase = CoordPhase::ShardsReady;
        self.coord_state = State::Receiving;
        Ok(format!("{} shards built", self.k))
    }

    fn adopt_shards(&mut self, shards: Vec<SteppedShard>) {
        self.shard_states = vec![State::Ready; shards.len()];
        self.announced = vec![false; shards.len()];
        self.shards = shards;
    }

    fn coord_shards_ready(&mut self) -> ActionResult {
        for (index, shard) in self.shards.iter().enumerate() {
            match shard.ready.try_recv() {
                Ok(Ok(())) => {}
                Ok(Err(failure)) => return self.coord_fails(failure),
                Err(_) => {
                    return Err(format!("shard {index} sent no readiness"));
                }
            }
        }
        self.coord_phase = CoordPhase::Serving;
        self.coord_state = State::Ready;
        Ok("shards ready".into())
    }

    /// One pass of the served loop of `runtime/start.rs`: the accepts, one
    /// reading of the clock, `turn_at`, then `after_pass`.
    fn coord_serve(&mut self) -> ActionResult {
        self.check_send_room()?;
        let mut accepted = Vec::new();
        let runtime = self.runtime.as_mut().ok_or("no runtime")?;
        let before = runtime.progress;
        // `accept_some`, with the replay's acceptor lane.
        let mut accepts_drained = false;
        for _ in 0..32 {
            if !runtime.admits_handshake() {
                break;
            }
            let Some((client, stream)) = self.accepted.pop_front() else {
                accepts_drained = true;
                break;
            };
            runtime.progress = runtime.progress.wrapping_add(1);
            match runtime.accept(stream) {
                Ok(true) => accepted.push((client, runtime.generation)),
                Ok(false) => accepted.push((client, ConnectionGeneration::new(0))),
                Err(failure) => return self.coord_fails(failure),
            }
        }
        let now = crate::mono::now();
        if let Err(failure) = runtime.turn_at(now) {
            return self.coord_fails(failure);
        }
        let idle = runtime.progress == before;
        let wait = runtime.after_pass(idle, accepts_drained, now);
        let mut outcome = String::new();
        for (client, generation) in accepted {
            outcome.push_str(&format!("accepted {client} as {}; ", generation.get()));
            if let Some(entry) = self.clients.get_mut(&client) {
                entry.generation = Some(generation);
            }
        }
        match wait {
            Some(timeout) => {
                self.coord_state = State::Waiting {
                    until: now + timeout,
                };
                outcome.push_str(&format!("wait {}ms", timeout.as_millis()));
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

    /// A client connects; the acceptor takes the transport, hands it to the
    /// coordinator's lane and signals the coordinator, as `Acceptor` does.
    fn connect(&mut self, client: &str) -> ActionResult {
        if self.clients.contains_key(client) {
            return Err(format!("client {client} exists"));
        }
        let socket = TcpStream::connect(self.listener.local_addr().unwrap())
            .map_err(|error| format!("connect: {error}"))?;
        socket.set_nodelay(true).unwrap();
        let (accepted, _) = self
            .listener
            .accept()
            .map_err(|error| format!("accept: {error}"))?;
        self.accepted.push_back((client.to_owned(), accepted));
        self.clients.insert(
            client.to_owned(),
            Client {
                socket,
                generation: None,
            },
        );
        self.runtime.as_ref().ok_or("no runtime")?.wake.wake();
        Ok("accepted by the acceptor".into())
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

    /// The client writes an MQTT 5.0 CONNECT for `id` (no clean start, a
    /// session that never expires, no Keep Alive) on its socket.
    fn send_connect(&mut self, client: &str, id: &str) -> ActionResult {
        let packet = connect_v5(id.as_bytes());
        self.client(client)?
            .socket
            .write_all(&packet)
            .map_err(|error| format!("write: {error}"))?;
        Ok(format!("{} bytes written", packet.len()))
    }

    /// Bounded passive wait for `fact`: it reads, drains and runs nothing.
    fn observe(&self, what: &str, fact: impl Fn(&Self) -> bool) -> ActionResult {
        let started = Instant::now();
        while !fact(self) {
            if started.elapsed() > PATIENCE {
                return Err(format!("{what} did not happen within {PATIENCE:?}"));
            }
            thread::sleep(Duration::from_micros(200));
        }
        Ok(format!("{what} seen"))
    }

    /// `client`'s transport has published a frame for the coordinator,
    /// marked its connection ready and, the coordinator waiting, signalled
    /// it: the next coordinator pass sees the frame.
    fn expect_incoming(&mut self, client: &str) -> ActionResult {
        let generation = self.generation(client)?;
        self.observe(&format!("incoming of {client}"), |world| {
            let Some(runtime) = world.runtime.as_ref() else {
                return false;
            };
            let published = runtime
                .peers
                .get(&generation)
                .is_some_and(|peer| peer.io.has_pending_incoming())
                && runtime.ready_peers.holds(generation.get());
            let signalled =
                !matches!(world.coord_state, State::Waiting { .. }) || runtime.wake.is_pending();
            published && signalled
        })
    }

    /// `client`'s transport has published the terminal receipt of a write
    /// for the coordinator, marked its connection ready and, the
    /// coordinator waiting, signalled it.
    fn expect_written(&mut self, client: &str) -> ActionResult {
        let generation = self.generation(client)?;
        self.observe(&format!("write receipt of {client}"), |world| {
            let Some(runtime) = world.runtime.as_ref() else {
                return false;
            };
            let published = runtime
                .peers
                .get(&generation)
                .is_some_and(|peer| peer.io.has_pending_written())
                && runtime.ready_peers.holds(generation.get());
            let signalled =
                !matches!(world.coord_state, State::Waiting { .. }) || runtime.wake.is_pending();
            published && signalled
        })
    }

    /// A complete CONNACK with this reason code arrives on `client`'s socket,
    /// as the first bytes it receives; the client reads it.
    fn expect_connack(&mut self, client: &str, code: &str) -> ActionResult {
        let code = u8::from_str_radix(code.trim_start_matches("0x"), 16)
            .map_err(|_| format!("reason code {code:?}"))?;
        let socket = &mut self.client(client)?.socket;
        let frame = read_complete_frame(socket)?;
        match frame.as_slice() {
            [0x20, _, flags, reason, ..] if *reason == code => Ok(format!(
                "CONNACK {reason:#04x} session present {}",
                flags & 1
            )),
            _ => Err(format!(
                "{client} received {frame:02x?}, not CONNACK {code:#04x}"
            )),
        }
    }

    /// `client`'s socket ends with nothing received.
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

/// An MQTT 5.0 CONNECT: `id`, no clean start, Session Expiry Interval
/// 0xFFFFFFFF, Keep Alive 0, no Will.
fn connect_v5(id: &[u8]) -> Vec<u8> {
    let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 5, 0x00, 0, 0];
    body.extend_from_slice(&[5, 0x11, 0xff, 0xff, 0xff, 0xff]);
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

/// The runtime `run_inner` builds, on the stepped writer's boot, with the
/// owner of the runtime tests; every instant it holds is read from the
/// virtual clock. `k` delivery shards are enabled but not built.
fn runtime_on(
    writer: &'static mut Writer,
    boot: Boot,
    k: usize,
    events: Events,
    clock: Arc<dyn SessionClock>,
) -> Runtime<'static> {
    let now = crate::mono::now;
    let (incarnation, epoch) = (boot.grant.incarnation(), boot.grant.epoch());
    let mut authority =
        OwnerAuthority::from_grant(boot.grant, nz(1 + u32::try_from(k).unwrap())).unwrap();
    let outbox = authority
        .create_outbox(
            LogicalOwnerId::new(0),
            NonZeroUsize::new(128).unwrap(),
            nz(65536),
        )
        .unwrap();
    let mut owner = Owner::new(
        OwnerConfig {
            max_sessions: nz(128),
            max_routes: nz(128),
            max_exchanges: nz(128),
            session_qos2_exchanges: nz(crate::receiving::MAXIMUM as u32),
            account: AccountId::new(1),
            payload_bytes: PayloadBytes::new(4 * 1024 * 1024),
            resolution_delay: LogicalDuration::new(10000),
            retained_operations: nz(128),
            remembered_connections: nz(8),
        },
        outbox,
    )
    .unwrap();
    owner.set_open_resolution_delay(open_resolution_delay());
    owner.enable_inline_claims();
    if k != 0 {
        owner.enable_delegated_deliveries();
    }
    let _ = clock;
    Runtime {
        progress: 0,
        wake: writer.wake.clone(),
        limits: Limits::BOUNDED,
        security: None,
        message_expiry_request: None,
        message_expiry_retry: false,
        message_expiry_retry_attempts: 0,
        message_expiry_observation: None,
        message_expiry_after: None,
        message_expiry_scan: now(),
        message_expiry_input: None,
        message_scan_left: false,
        session_scan_left: false,
        pass_now: None,
        keep_alive_due: std::collections::BinaryHeap::new(),
        scratch_keep_alive: Vec::new(),
        shrink_due: Vec::new(),
        message_last_time: None,
        last_message_clock_sync: now(),
        message_clock_needed: true,
        clock: boot.clock,
        clock_anchor: boot.clock_anchor,
        clock_checkpoint: None,
        last_clock_checkpoint: now(),
        checkpoint_degraded: false,
        expiry_timers: BTreeMap::new(),
        expiry_inputs: VecDeque::new(),
        last_expiry_inventory: None,
        owner,
        _authority: authority,
        shards: None,
        shard_notices: Vec::new(),
        pending_suback_notify: FlatSet::new(),
        incarnation,
        epoch,
        writer: StoreHandle::Threaded(writer),
        events,
        peers: PeerTable::new(),
        topic_cache: codec::TopicCache::new(),
        ready_peers: net::ReadyQueue::new(),
        ready_raw: Vec::new(),
        pending_peers: FlatSet::new(),
        capacity_waiters: 0,
        retiring: Vec::new(),
        session_ids: boot.sessions.values().map(|s| s.id).collect(),
        session_revisions: FlatMap::new(),
        sessions: boot.sessions,
        session_requests: BTreeMap::new(),
        will_connects: BTreeMap::new(),
        will_reads: None,
        last_will_deferred: None,
        next_session_request: 0,
        generation: ConnectionGeneration::new(0),
        peer_cursor: 0,
        peer_keys: Vec::new(),
        scratch_incoming: VecDeque::new(),
        scratch_written: Vec::new(),
        scratch_progress: Vec::new(),
        scratch_responses: Vec::new(),
        sink_close: Vec::new(),
        sink_mark_pending: Vec::new(),
        sink_work_targets: Vec::new(),
        sink_attach_ready: Vec::new(),
        sink_suback_ready: Vec::new(),
        last_peer_deadline_scan: now(),
        inputs: VecDeque::new(),
        ack_inputs: VecDeque::new(),
        control_inputs: VecDeque::new(),
        closing_inputs: VecDeque::new(),
        terminal_inputs: VecDeque::new(),
        terminal_effects: ScopedSeqMap::new(),
        deferred_inputs: VecDeque::new(),
        deferred_by_conn: FlatMap::new(),
        effects_awaited: false,
        deferred_retries: 0,
        credit_progress: now(),
        force_result_capacity: None,
        immediate_reply_off: false,
        immediate_replies: 0,
        selection_trace: None,
        timers: BTreeMap::new(),
        inflight: ScopedSeqMap::new(),
        inflight_route_ops: ScopedSeqMap::new(),
        lifecycle_inflight: BTreeMap::new(),
        scratch_lifecycle_ops: Vec::new(),
        outbox_lifecycle_resolves: BTreeSet::new(),
        control_barriers_answered: 0,
        last_session_change: None,
        batch_session_changes: Vec::new(),
        session_cardinality_dirty: false,
        last_session_cardinality: None,
        work_reads: ScopedSeqMap::new(),
        pending_work: VecDeque::new(),
        pending_work_set: BTreeSet::new(),
        queued_work_sessions: FlatSet::new(),
        cached_bindings: FlatMap::new(),
        bindings_dirty: true,
        stale_frames_dirty: false,
        timers_dirty: false,
        receipt_pressure_blocked: false,
        last_work_scan: now(),
        last_will_scan: now(),
        last_maintenance_flush: now(),
        maintenance_needed: false,
        #[cfg(feature = "test-hooks")]
        work_cache: BTreeMap::new(),
        #[cfg(feature = "test-hooks")]
        deferred_work: VecDeque::new(),
        #[cfg(feature = "test-hooks")]
        emission_barriers: VecDeque::new(),
        #[cfg(feature = "test-hooks")]
        last_consume_result: None,
        started: now(),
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
        outgoing_bindings: FlatMap::new(),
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
    }
}
