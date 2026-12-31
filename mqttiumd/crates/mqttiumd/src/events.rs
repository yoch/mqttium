//! Bounded product observations, independent of fixture-based campaign verdicts.
use crate::settings::{MAX_LOG, QUEUE_BYTES};
use crate::wake::Wake;
use mqttiumd_contract::command::Recipe;
use mqttiumd_contract::ids::{DeliveryId, OperationId, SessionId};
use mqttiumd_contract::pubsub::{LiveOrigin, Qos0DropReason, Qos0Origin};
use mqttiumd_contract::session::SessionAction;
use mqttiumd_store_api::UnknownCause;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io;
#[cfg(test)]
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub mod lifecycle;
mod line;
mod queue;
mod segment;
mod shorten;
pub mod sink;
mod wall_time;
pub(crate) use line::Line;
use queue::{Others, Queue, Writer, Writing};
use segment::Segment;
pub(crate) use shorten::insert_text;
use sink::{ForTopics, Sink, Target};
pub(crate) use wall_time::day;

/// Where a run's records go: a file, the sinks of `log_dest`, or both.
/// Without either, standard error (Mosquitto's default), unless
/// `log_dest none`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Journal {
    pub file: Option<PathBuf>,
    pub sinks: Vec<Target>,
    /// The size of the file before it rotates to `.previous`.
    pub max_bytes: usize,
    /// What waits for the file at most, in bytes, unless
    /// [`Level::Audit`].
    pub queue_bytes: usize,
    /// `log_dest none`: no standard error when nothing is named.
    pub none: bool,
    /// `log_timestamp`: every record carries `time`, the wall clock when
    /// it took its sequence number (on by default, as in Mosquitto).
    pub timestamps: bool,
}

impl Default for Journal {
    fn default() -> Self {
        Self {
            file: None,
            sinks: Vec::new(),
            max_bytes: MAX_LOG,
            queue_bytes: QUEUE_BYTES,
            none: false,
            timestamps: true,
        }
    }
}

impl Journal {
    /// The sinks a run opens: those named, or standard error when neither a
    /// file nor a sink is, and `log_dest none` is not written.
    #[must_use]
    pub fn effective_sinks(&self) -> Vec<Target> {
        if self.file.is_none() && self.sinks.is_empty() && !self.none {
            vec![Target::Stderr]
        } else {
            self.sinks.clone()
        }
    }
}

/// The kind of a command, as the event records name it: a finite set.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum CommandKind {
    WillAdmission,
    SessionOpen,
    WillEnd,
    SessionDetach,
    SessionExpire,
    SessionClose,
    Admission,
    RetainedQos0,
    Subscriptions,
    DeliveryPubrelReady,
    MessageExpire,
    Release,
    Claim,
    Finish,
    Consume,
    /// A `ResolveAndFence` of an operation, which carries no recipe.
    Resolve,
}

impl CommandKind {
    /// The kind of `recipe`.
    #[must_use]
    pub fn of(recipe: &Recipe) -> Self {
        match recipe {
            Recipe::AnnotatedPublication(_)
            | Recipe::WithClaims(_)
            | Recipe::WithIdentifiers(_) => Self::of(recipe.inner_publication()),
            Recipe::WillPublication(_) | Recipe::WideWill(_) => Self::WillAdmission,
            Recipe::SessionLifecycle(change) => match change.action {
                SessionAction::Open { .. }
                | SessionAction::OpenAt { .. }
                | SessionAction::OpenWillAt { .. } => Self::SessionOpen,
                SessionAction::EndWill { .. } => Self::WillEnd,
                SessionAction::Detach { .. } => Self::SessionDetach,
                SessionAction::Expire { .. } => Self::SessionExpire,
                SessionAction::Close { .. } => Self::SessionClose,
            },
            Recipe::ExpiringPublication(value) => match value.admission {
                mqttiumd_contract::message_expiry::ExpiringAdmission::Qos12(_)
                | mqttiumd_contract::message_expiry::ExpiringAdmission::WideQos12(_) => {
                    Self::Admission
                }
                mqttiumd_contract::message_expiry::ExpiringAdmission::Qos0(_)
                | mqttiumd_contract::message_expiry::ExpiringAdmission::WideQos0(_) => {
                    Self::RetainedQos0
                }
            },
            Recipe::PreparePubrel(_) => Self::DeliveryPubrelReady,
            Recipe::ExpireDelivery(_) => Self::MessageExpire,
            Recipe::RetainedPublication(_)
            | Recipe::AdmitPublication(_)
            | Recipe::ClaimedPublication(_)
            | Recipe::MultiClaimedPublication(_)
            | Recipe::WideAdmit(_) => Self::Admission,
            Recipe::RetainedQos0(_) | Recipe::WideRetainedQos0(_) => Self::RetainedQos0,
            Recipe::ReplayPage(_) => Self::Subscriptions,
            Recipe::ReleaseInbound(_) => Self::Release,
            Recipe::ChangeSubscriptions(_) => Self::Subscriptions,
            Recipe::ClaimDelivery(_) => Self::Claim,
            Recipe::FinishDelivery(_) => Self::Finish,
            Recipe::ConsumeDelivery(_) => Self::Consume,
            Recipe::UpdateSubscriptions(_) => Self::Subscriptions,
        }
    }

    /// The name the event records give the kind.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::WillAdmission => "WillAdmission",
            Self::SessionOpen => "SessionOpen",
            Self::WillEnd => "WillEnd",
            Self::SessionDetach => "SessionDetach",
            Self::SessionExpire => "SessionExpire",
            Self::SessionClose => "SessionClose",
            Self::Admission => "Admission",
            Self::RetainedQos0 => "RetainedQoS0",
            Self::Subscriptions => "Subscriptions",
            Self::DeliveryPubrelReady => "DeliveryPubrelReady",
            Self::MessageExpire => "MessageExpire",
            Self::Release => "Release",
            Self::Claim => "Claim",
            Self::Finish => "Finish",
            Self::Consume => "Consume",
            Self::Resolve => "Resolve",
        }
    }
}

/// Same Linux monotonic clock as the independent client measurements.
pub(crate) fn monotonic_ns() -> Option<u64> {
    let now = nix::time::clock_gettime(nix::time::ClockId::CLOCK_MONOTONIC).ok()?;
    u64::try_from(now.tv_sec())
        .ok()?
        .checked_mul(1_000_000_000)?
        .checked_add(u64::try_from(now.tv_nsec()).ok()?)
}

/// The size of a record's line, without its `time` member. A record whose
/// text would pass it is shortened (`shorten`), never refused.
const MAX_RECORD: usize = 2048;
/// The bytes the `time` member adds to a line: `,"time":` and the quoted
/// RFC 3339 instant, at its fixed width.
const TIME_MEMBER: usize = 37;
/// The size of a record's line with its `time` member: the member only
/// adds to a line the journal wrote before it existed.
const MAX_TIMED_RECORD: usize = MAX_RECORD + TIME_MEMBER;
/// The counts one `counters` record carries, in bytes: what its budget
/// leaves beside the record's own members. A summary over it is written as
/// several records, each count in one of them.
const MAX_COUNTS: usize = MAX_RECORD - 256;
/// The capacity the reusable line buffer keeps: a buffer grown past it by
/// an oversized record is released.
const LINE_CAPACITY: usize = 2 * MAX_TIMED_RECORD;
/// What the event file records, and what the run owes it.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum Level {
    /// Every observation, including one record per frame and per command.
    /// Every record is owed: the thread that emits it writes it before it
    /// goes on, and one the file refuses ends the run.
    #[default]
    Audit,
    /// Every observation too, and none is owed (`log_type debug` and
    /// `all`): the file is written later, by a thread of its own, and says
    /// how many lines it lacks (`queue`).
    Detail,
    /// Lifecycle, refusals and faults. Observations made per message are
    /// counted and reported as one `counters` record per interval, so a
    /// drop or a refusal on the data path stays visible without a write
    /// per message. The file is written as at [`Self::Detail`].
    Ops,
}

impl Level {
    /// Whether nothing goes on before the file has the record of it.
    fn owes_every_record(self) -> bool {
        self == Self::Audit
    }
}

impl std::str::FromStr for Level {
    type Err = ();
    fn from_str(name: &str) -> Result<Self, ()> {
        match name {
            "audit" => Ok(Self::Audit),
            "ops" => Ok(Self::Ops),
            _ => Err(()),
        }
    }
}

/// The kinds written at [`Level::Ops`], sorted. Any other kind is counted.
const OPS_KINDS: &[&str] = &[
    "accept_stalled",
    "authorization_refused",
    "barrier_hit",
    "barrier_released",
    "certificate_reload_failed",
    "certificate_reloaded",
    "clean_session_messages_limit",
    "closed_receipts_collected",
    "connect_busy",
    "connect_validated",
    "connection_closed",
    "connection_opened",
    "connection_refused",
    "core_fault",
    "counters",
    "credentials_refused",
    "events_dropped",
    "expiry_inventory",
    "input_capacity_refused",
    "log_checkpoint_failed",
    "log_checkpoint_saved",
    "log_checkpoint_stalled",
    REOPEN_FAILED,
    "log_rotated",
    "log_store_leftovers",
    "log_store_stalled",
    "message_expiry_clock",
    "message_expiry_retry_exhausted",
    "mosquitto_db_found",
    "packet_refused",
    "policy_reload_completed",
    "policy_reload_deferred",
    "policy_reload_failed",
    "policy_reload_started",
    "policy_startup_pass",
    "ready",
    "receipt_policy",
    "receipt_window_pressure",
    "replay_overtaken",
    "restart_required",
    "save_without_effect",
    "session_changed",
    "session_clock_anchor",
    "session_clock_checkpoint",
    "session_clock_degraded",
    "session_clock_stop_not_counted",
    "session_clock_wait",
    "session_established",
    "session_queue_dropped",
    "session_refused",
    "session_shutdown_completed",
    "session_timer_fallback",
    "shutdown_incomplete",
    "shutdown_progress",
    "shutdown_step",
    "signal_not_served",
    "starting",
    "startup_or_runtime_refused",
    "startup_warning",
    "stopped",
    "store_file_mode_tightened",
    "store_result_undecided",
    "stored_messages_limit",
    "stored_messages_refused",
    "tls_authenticated",
    "tls_profile",
    "transit_messages_limit",
    "volatile_snapshot_failed",
    "volatile_snapshot_saved",
    "will_capabilities",
    "will_deferred",
];

/// Whether the records of `kind` tell the broker's life: those of
/// [`Level::Ops`], without the counts of the others.
fn is_of_the_broker(kind: &str) -> bool {
    kind != "counters" && OPS_KINDS.binary_search(&kind).is_ok()
}

/// Distinct suppressed kinds a `counters` record can carry.
const MAX_TALLIES: usize = 96;

/// The shortest time between two `store_result_undecided` records of one
/// cause and one command kind (see [`Events::emit_undecided`]).
const UNDECIDED_INTERVAL: Duration = Duration::from_secs(1);

/// Why an answer is undecided, as a `store_result_undecided` record names
/// it: the cause the store gave, a resolution the store left undecided
/// (its answer names no cause), or a test hook that withheld the store's
/// answer and answered `PendingOrUnknown` in its place.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum UndecidedCause {
    Store(UnknownCause),
    Unresolved,
    #[cfg_attr(not(any(test, feature = "test-hooks")), allow(dead_code))]
    Withheld,
}

impl UndecidedCause {
    /// The name the record gives the cause.
    pub(crate) const fn code(self) -> &'static str {
        match self {
            Self::Store(cause) => cause.code(),
            Self::Unresolved => "resolution_undecided",
            Self::Withheld => "answer_withheld",
        }
    }

    /// Whether the attempt that answered may have committed: the store's
    /// own reading of its cause, and conservatively true when no cause
    /// says otherwise (a resolution, whose fence may have been written, or
    /// an answer a test hook withheld, possibly a committed one). An
    /// operator's hint only: nothing decides on it.
    pub(crate) const fn attempt_may_have_committed(self) -> bool {
        match self {
            Self::Store(cause) => cause.attempt_may_have_committed(),
            Self::Unresolved | Self::Withheld => true,
        }
    }
}

/// Ordered by name: every cause has a name of its own.
impl Ord for UndecidedCause {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.code().cmp(other.code())
    }
}

impl PartialOrd for UndecidedCause {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// The last `store_result_undecided` record of one cause and one command
/// kind, and the answers counted since without a record.
struct Coalesced {
    written: Instant,
    suppressed: u64,
}

/// Hot suppressed event kinds counted lock-free in `Level::Ops`.
const FAST_TALLIES: [&str; 16] = [
    "command_submitted",
    "core_finish_observed",
    "delivery_discarded",
    "effect_retained",
    "frame_failed",
    "frame_queued",
    "frame_written",
    "puback_ignored",
    "puback_observed",
    "publish_validated",
    "qos0_dropped",
    "receive_credit",
    "store_group",
    "store_result",
    "wire_receive_credit",
    "work_page_ignored",
];

#[inline]
fn fast_tally_index(kind: &str) -> Option<usize> {
    match kind {
        "command_submitted" => Some(0),
        "core_finish_observed" => Some(1),
        "delivery_discarded" => Some(2),
        "effect_retained" => Some(3),
        "frame_failed" => Some(4),
        "frame_queued" => Some(5),
        "frame_written" => Some(6),
        "puback_ignored" => Some(7),
        "puback_observed" => Some(8),
        "publish_validated" => Some(9),
        "qos0_dropped" => Some(10),
        "receive_credit" => Some(11),
        "store_group" => Some(12),
        "store_result" => Some(13),
        "wire_receive_credit" => Some(14),
        "work_page_ignored" => Some(15),
        _ => None,
    }
}

/// The observations counted and not written yet, and whether the
/// coordinator owes their summary (`Runtime::counters_at`).
///
/// Every count is one of `fast` (its counter's `fetch_add`) or `slow` (its
/// map, under the lock). The count that takes its counter from zero, or
/// the map from empty, announces it: it raises `dirty` and, when `dirty`
/// was clear, signals the coordinator after it. Any other count joins one
/// already announced since the last drain, and the drain that takes that
/// one takes it too: a counter's read-modify-writes, and the map's
/// sections, are totally ordered. The drain clears `dirty` before it takes
/// the counts. A count it misses comes after its take of that counter (or
/// of the map), takes it from zero, and is ordered after the clear (the
/// take's release, the announcer's acquire fence): its raise is not lost
/// to the clear. The coordinator reads `dirty` after a SeqCst fence, and
/// the announcer fences between its raise and its signal: when the signal
/// coalesces with one the coordinator has not consumed yet, the read that
/// follows the coordinator's consumption sees the raise.
pub(crate) struct Tallies {
    fast: [crate::sync::AtomicU64; FAST_SLOTS],
    slow: crate::sync::Mutex<BTreeMap<String, u64>>,
    dirty: crate::sync::AtomicBool,
    /// The coordinator's signal: that of the first runtime built on this
    /// journal (`Events::notify`). Until it is set, a count only raises
    /// `dirty`, which that runtime's first pass reads.
    wake: std::sync::OnceLock<Wake>,
    /// Loom: the planted omission (`loom_tests`).
    #[cfg(all(loom, test))]
    planted: std::sync::atomic::AtomicU8,
    /// The copies that had no room, since the start (`Events::copies_dropped`).
    dropped: AtomicU64,
}

/// The fast counters. Loom models the first two: the protocol is the same
/// for each, two show a count taken under another's announcement, and
/// every other counter would add its drain's swap to every interleaving.
#[cfg(not(all(loom, test)))]
const FAST_SLOTS: usize = FAST_TALLIES.len();
#[cfg(all(loom, test))]
const FAST_SLOTS: usize = 2;

/// Loom: an announcement raises `dirty` and signals nobody.
#[cfg(all(loom, test))]
const PLANTED_NO_SIGNAL: u8 = 1;
/// Loom: the drain clears `dirty` after it took the counts.
#[cfg(all(loom, test))]
const PLANTED_LATE_CLEAR: u8 = 2;
/// Loom: the drain takes the first fast counter it finds counted and
/// leaves the others for a later drain.
#[cfg(all(loom, test))]
const PLANTED_FIRST_COUNTER_ONLY: u8 = 3;

#[cfg(all(test, not(loom)))]
thread_local! {
    /// Tests: run by the next drain of this thread between its clear of
    /// `dirty` and its takes.
    pub(crate) static BETWEEN_CLEAR_AND_TAKES: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

impl Tallies {
    fn new() -> Self {
        Self {
            fast: std::array::from_fn(|_| crate::sync::AtomicU64::new(0)),
            slow: crate::sync::Mutex::new(BTreeMap::new()),
            dirty: crate::sync::AtomicBool::new(false),
            wake: std::sync::OnceLock::new(),
            #[cfg(all(loom, test))]
            planted: std::sync::atomic::AtomicU8::new(0),
            dropped: AtomicU64::new(0),
        }
    }

    #[cfg(all(loom, test))]
    fn planted(&self) -> u8 {
        self.planted.load(Ordering::Relaxed)
    }

    /// One count of the fast kind at `index`: one `fetch_add`, and an
    /// announcement only when it takes the counter from zero.
    #[inline]
    fn fast(&self, index: usize) {
        if self.fast[index].fetch_add(1, crate::sync::Ordering::Relaxed) == 0 {
            self.announce();
        }
    }

    /// `count` counts of the fast kind at `index`, announced as one.
    fn fast_many(&self, index: usize, count: u64) {
        if self.fast[index].fetch_add(count, crate::sync::Ordering::Relaxed) == 0 {
            self.announce();
        }
    }

    /// One count of `kind` in the map, announced when it takes the map
    /// from empty.
    fn slow(&self, kind: &str) {
        let Ok(mut slow) = self.slow.lock() else {
            return;
        };
        let first = slow.is_empty();
        count(&mut slow, kind);
        drop(slow);
        if first {
            self.announce();
        }
    }

    #[cold]
    #[inline(never)]
    fn announce(&self) {
        // Synchronises with the drain whose take this count followed: its
        // clear of `dirty` comes before the raise below.
        crate::sync::fence(crate::sync::Ordering::Acquire);
        if self.dirty.swap(true, crate::sync::Ordering::AcqRel) {
            return;
        }
        // The signal's own fence (`Wake::wake`) orders the raise before its
        // read of its flag.
        #[cfg(all(loom, test))]
        if self.planted() == PLANTED_NO_SIGNAL {
            return;
        }
        if let Some(wake) = self.wake.get() {
            wake.wake();
        }
    }

    /// Whether a count was announced since the last drain. The fence
    /// orders this read after the coordinator consumed a signal.
    fn dirty(&self) -> bool {
        crate::sync::fence(crate::sync::Ordering::SeqCst);
        self.dirty.load(crate::sync::Ordering::Acquire)
    }

    /// Takes every count: `dirty` is cleared first.
    fn drain(&self) -> io::Result<BTreeMap<String, u64>> {
        #[cfg(all(loom, test))]
        let late = self.planted() == PLANTED_LATE_CLEAR;
        #[cfg(not(all(loom, test)))]
        let late = false;
        // A swap rather than a store. A store is enough in the memory
        // model: a raise that read the value the clear overwrites is ordered
        // before it. Loom keeps a partial modification order in which a
        // store does not follow a raise its thread has not seen, and a later
        // count then reads that raise instead of the clear (a false lost
        // signal); the swap reads the latest raise and follows it.
        if !late {
            self.dirty.swap(false, crate::sync::Ordering::Relaxed);
        }
        #[cfg(all(test, not(loom)))]
        if let Some(seam) = BETWEEN_CLEAR_AND_TAKES.with(|seam| seam.borrow_mut().take()) {
            seam();
        }
        #[cfg(all(loom, test))]
        let first_only = self.planted() == PLANTED_FIRST_COUNTER_ONLY;
        #[cfg(not(all(loom, test)))]
        let first_only = false;
        let mut taken = false;
        let mut counts = std::mem::take(
            &mut *self
                .slow
                .lock()
                .map_err(|_| io::Error::other("tally lock"))?,
        );
        for (index, kind) in FAST_TALLIES.iter().take(FAST_SLOTS).enumerate() {
            if first_only && taken {
                break;
            }
            let delta = self.fast[index].swap(0, crate::sync::Ordering::Release);
            taken |= delta != 0;
            if delta != 0 {
                let entry = counts.entry((*kind).to_owned()).or_insert(0);
                *entry = entry.saturating_add(delta);
            }
        }
        if late {
            self.dirty.swap(false, crate::sync::Ordering::Relaxed);
        }
        Ok(counts)
    }
}

/// The counts of the fast kinds that the coordinator makes on its own
/// thread, in plain cells: no atomic operation per count. The first count
/// since they were last added into the shared counters announces itself
/// as a shared count does (`Tallies::announce`): the summary is owed from
/// that pass, whichever counts it finds. They are added into the shared
/// counters before the summary takes them (`Runtime::counters_at`, the
/// run's end) and, at the latest, when dropped: none is lost.
pub(crate) struct LocalTallies {
    tallies: crate::sync::Arc<Tallies>,
    level: Level,
    counts: [std::cell::Cell<u64>; FAST_TALLIES.len()],
    any: std::cell::Cell<bool>,
}

impl LocalTallies {
    /// Counts `kind` here when it is a fast kind not written at this level.
    #[inline]
    fn count(&self, kind: &str) -> bool {
        if self.level != Level::Ops {
            return false;
        }
        let Some(index) = fast_tally_index(kind) else {
            return false;
        };
        let cell = &self.counts[index];
        cell.set(cell.get().wrapping_add(1));
        if !self.any.replace(true) {
            self.tallies.announce();
        }
        true
    }

    /// Adds the counts into the shared counters.
    pub(crate) fn add_into_shared(&self) {
        if !self.any.replace(false) {
            return;
        }
        for (index, cell) in self.counts.iter().enumerate() {
            let count = cell.take();
            if count != 0 {
                self.tallies.fast_many(index, count);
            }
        }
    }

    /// Whether a count is held here (tests).
    #[cfg(test)]
    pub(crate) fn holds_counts(&self) -> bool {
        self.any.get()
    }
}

/// The counts of `frame_written` and `puback_observed`, for any thread.
pub(crate) struct LiveCounts(crate::sync::Arc<Tallies>);

impl LiveCounts {
    /// Their places among the fast kinds.
    const WRITTEN: usize = 6;
    const ACKNOWLEDGED: usize = 8;

    pub(crate) fn written(&self, count: u64) {
        self.0.fast_many(Self::WRITTEN, count);
    }

    pub(crate) fn acknowledged(&self, count: u64) {
        self.0.fast_many(Self::ACKNOWLEDGED, count);
    }
}

impl Drop for LocalTallies {
    fn drop(&mut self) {
        self.add_into_shared();
    }
}

/// A journal whose fast counts made by the caller go to its `LocalTallies`;
/// everything else as `Events` does.
#[derive(Clone, Copy)]
pub(crate) struct Counted<'a> {
    events: &'a Events,
    local: &'a LocalTallies,
}

impl Counted<'_> {
    #[inline]
    #[must_use]
    pub(crate) fn records(&self, kind: &str) -> bool {
        self.events.records(kind)
    }

    /// Tests: `Events::tally`, counted here when it is a fast kind.
    #[cfg(test)]
    pub(crate) fn tally(&self, kind: &str) {
        if !self.local.count(kind) {
            self.events.tally(kind);
        }
    }

    #[inline]
    pub(crate) fn emit(&self, kind: &str, fields: Value) -> io::Result<()> {
        if self.local.count(kind) {
            return Ok(());
        }
        self.events.emit(kind, fields)
    }

    /// `Events::qos0_dropped`.
    pub(crate) fn qos0_dropped(
        &self,
        origin: Qos0Origin,
        target: Option<SessionId>,
        receivers: u32,
        reason: Qos0DropReason,
    ) -> io::Result<()> {
        self.events.qos0_dropped(origin, target, receivers, reason)
    }

    #[inline]
    pub(crate) fn emit_with(&self, kind: &str, fields: impl FnOnce() -> Value) -> io::Result<()> {
        if self.local.count(kind) {
            return Ok(());
        }
        self.events.emit_with(kind, fields)
    }
}

#[derive(Clone)]
pub struct Events {
    /// The thread that writes the file, unless every record is owed.
    /// Declared before `out`: it has ended when the sinks are closed.
    _writing: Option<Arc<Writing>>,
    out: Arc<Outputs>,
    tallies: crate::sync::Arc<Tallies>,
    level: Level,
    /// `connection_messages false`: the connection records are counted,
    /// not written.
    mute_connections: bool,
    /// Set for good by the first record that could not be written.
    lost: Arc<AtomicBool>,
}

/// Held by a run: whichever way it returns, the drop of the value waits
/// until the file has the lines that wait for it, as
/// [`Events::wait_for_the_file`].
pub(crate) struct UntilTheEnd(Option<Arc<JournalFile>>);

impl Drop for UntilTheEnd {
    fn drop(&mut self) {
        if let Some(file) = &self.0 {
            file.finish();
        }
    }
}

/// The record of a point where a test holds the broker.
const BARRIER: &str = "barrier_hit";
/// The members of `stopped` that say how many lines the file lacks, and how
/// many it may still have ([`queue::Missing`]).
const EVENTS_LOST: &str = "events_lost";
const EVENTS_UNCONFIRMED: &str = "events_unconfirmed";
/// The record of a file whose path could not be opened again.
const REOPEN_FAILED: &str = "log_reopen_failed";

/// The records `connection_messages false` counts instead of writing.
const CONNECTION_KINDS: [&str; 2] = ["connection_closed", "connection_opened"];

/// Where a record's `time` is read (`log_timestamp`).
enum Clock {
    /// `log_timestamp false`: records carry no `time`.
    Off,
    /// The system's wall clock.
    System,
    /// Tests: an instant the test sets, in microseconds since the epoch.
    #[cfg(test)]
    Set(Arc<AtomicU64>),
    /// Tests: a clock that advances by a microsecond at each read.
    #[cfg(test)]
    Ticking(Arc<AtomicU64>),
}

#[cfg(test)]
thread_local! {
    /// Tests: whether this thread holds the section in which a record
    /// takes its sequence number (the file's lock, or the stamp lock
    /// without a file). The test clocks require it at each read.
    static IN_SEQUENCE_SECTION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Marks the sequence's section on this thread while it lives (tests); a
/// unit value otherwise.
struct SequenceSection;

impl SequenceSection {
    #[inline]
    fn enter() -> Self {
        #[cfg(test)]
        IN_SEQUENCE_SECTION.with(|held| held.set(true));
        Self
    }
}

#[cfg(test)]
impl Drop for SequenceSection {
    fn drop(&mut self) {
        IN_SEQUENCE_SECTION.with(|held| held.set(false));
    }
}

impl Clock {
    /// Tests: the clock is read inside the sequence's section, so that the
    /// sequence and the time are taken together.
    #[cfg(test)]
    fn assert_in_section() {
        assert!(
            IN_SEQUENCE_SECTION.with(std::cell::Cell::get),
            "the clock was read outside the sequence's lock"
        );
    }

    /// The time of a record taking its sequence number now, if records
    /// carry one.
    #[inline]
    fn read(&self) -> Option<u64> {
        match self {
            Self::Off => None,
            Self::System => Some(wall_time::now_micros()),
            #[cfg(test)]
            Self::Set(micros) => {
                Self::assert_in_section();
                Some(micros.load(Ordering::Relaxed))
            }
            #[cfg(test)]
            Self::Ticking(micros) => {
                Self::assert_in_section();
                Some(micros.fetch_add(1, Ordering::Relaxed))
            }
        }
    }
}

/// The outputs of a journal. With a file, a record takes its sequence and
/// its time under the journal's lock, is written or added to the file's
/// queue, and handed to each sink in that order. Without one, it takes its
/// sequence from `seq` and goes to the sinks; with the clock on, it takes the
/// sequence and the time under `stamp`, held for these two reads alone.
struct Outputs {
    file: Option<Arc<JournalFile>>,
    sinks: Vec<Sink>,
    /// Until the coordinator takes it (`log_dest topic`).
    for_topics: Mutex<Option<ForTopics>>,
    /// The last sequence of a journal without a file.
    seq: AtomicU64,
    /// Without a file and with the clock on: the sequence and the clock are
    /// read in one section, so that a later sequence never has an earlier
    /// time from the same clock. Without the clock, no lock is taken.
    stamp: Mutex<()>,
    /// Where each record's `time` is read: one clock for every output.
    clock: Clock,
    /// The process identity every record carries.
    pid: u32,
    /// Keyed by cause and command kind, both finite types: the map holds at
    /// most one entry for each pair.
    undecided: Mutex<BTreeMap<(UndecidedCause, Option<CommandKind>), Coalesced>>,
}

/// The journal's file, and what its own thread and the stop wait on.
struct JournalFile {
    log: crate::sync::Mutex<Log>,
    /// Signalled when a line is added while the file's thread sleeps, when
    /// the file took or refused the lines it was given, and at the end.
    changed: crate::sync::Condvar,
}

impl JournalFile {
    fn lock(&self) -> std::sync::LockResult<crate::sync::MutexGuard<'_, Log>> {
        self.log.lock()
    }

    fn is_queued(&self) -> bool {
        self.lock().is_ok_and(|mut log| log.queue_mut().is_some())
    }
}

/// Who writes the file.
enum Medium {
    /// [`Level::Audit`]: the thread that emits a record, before it goes on.
    Direct {
        segment: Segment,
        /// False once a write, a sync or a change of file failed. What the
        /// file holds is no longer known, so it is written no more. `seq`
        /// then counts past every number the file may hold, and the other
        /// destinations keep receiving the records.
        usable: bool,
    },
    /// The other levels: a thread of its own, from this queue.
    Queued(Box<Queue>),
}

impl Outputs {
    /// The time of a record taking its sequence number now, if records
    /// carry one: read under the file's lock, which orders the sequence.
    fn time(&self) -> Option<u64> {
        let _section = SequenceSection::enter();
        self.clock.read()
    }
}

struct Log {
    medium: Medium,
    /// The last number given.
    seq: u64,
    /// The bytes of the segment, the lines that wait for the file included.
    bytes: usize,
    /// The size of the file before it rotates.
    max_bytes: usize,
    /// The room of the file's queue, if it has one.
    queue_bytes: usize,
    first_seq: u64,
    /// The process identity every record carries.
    pid: u32,
    /// The buffer each record is formatted into, kept between records.
    line: Vec<u8>,
    /// The lines the file lacks, of the whole run.
    lost: u64,
    /// Standard error, opened for the lines about a suspended file when the
    /// run has no other destination.
    stderr: Option<Sink>,
    /// The kind whose next record a test makes fail, once.
    #[cfg(test)]
    fail_next: Option<&'static str>,
    /// Tests: the next append of a record of this kind fails, once, after
    /// it took its sequence and was formatted.
    #[cfg(test)]
    fail_append: Option<&'static str>,
    /// Tests: once a record of this kind is offered, each sink owes the
    /// announcement of this many drops, as if this offer resumed it.
    #[cfg(test)]
    owe_at: Option<(&'static str, u64)>,
    /// Tests: the calls on the file that fail.
    #[cfg(test)]
    faults: Arc<Mutex<segment::faults::Faults>>,
}

impl Log {
    /// The journal of a file written by the threads that emit.
    fn new(segment: Segment, max_bytes: usize) -> Self {
        Self {
            #[cfg(test)]
            faults: segment.faults.clone(),
            medium: Medium::Direct {
                segment,
                usable: true,
            },
            seq: 0,
            bytes: 0,
            max_bytes,
            queue_bytes: QUEUE_BYTES,
            first_seq: 1,
            pid: std::process::id(),
            line: Vec::with_capacity(MAX_TIMED_RECORD),
            lost: 0,
            stderr: None,
            #[cfg(test)]
            fail_next: None,
            #[cfg(test)]
            fail_append: None,
            #[cfg(test)]
            owe_at: None,
        }
    }

    /// The same, its file written by a thread of its own.
    fn queued(mut self) -> Self {
        if let Medium::Direct { segment, .. } = self.medium {
            self.medium = Medium::Queued(Box::new(Queue::new(segment)));
        }
        self
    }

    fn queue_mut(&mut self) -> Option<&mut Queue> {
        match &mut self.medium {
            Medium::Queued(queue) => Some(queue),
            Medium::Direct { .. } => None,
        }
    }

    /// The file, for a record of [`Level::Audit`].
    fn segment(&mut self) -> io::Result<&mut Segment> {
        match &mut self.medium {
            Medium::Direct {
                segment,
                usable: true,
            } => Ok(segment),
            Medium::Direct { .. } | Medium::Queued(_) => {
                Err(io::Error::other("event file unusable"))
            }
        }
    }

    /// The next sequence number.
    fn next_seq(&self) -> io::Result<u64> {
        self.seq
            .checked_add(1)
            .ok_or_else(|| io::Error::other("event counter"))
    }

    /// Whether the segment has no room for `bytes` more.
    fn segment_is_full(&self, bytes: usize) -> bool {
        self.bytes
            .checked_add(bytes)
            .is_none_or(|total| total > self.max_bytes)
    }

    /// Formats into `line` the first record of the next segment, at `seq`.
    fn rotation_marker(&self, line: &mut Vec<u8>, time: Option<u64>, seq: u64) {
        event_bytes(line, seq, time, "log_rotated", self.pid, &|line| {
            line.object("details", |details| {
                details.u64_text("discarded_through", self.first_seq - 1);
                details.u64_text("previous_last_seq", self.seq);
                details.u64_text("retained_from", self.first_seq);
            });
        });
    }

    /// A segment begins with its marker, of `bytes`, at `seq`.
    fn begin_segment(&mut self, seq: u64, bytes: usize) {
        self.seq = seq;
        self.begins(seq, bytes);
    }

    /// The first of the segment's records is `first`; it has `bytes` so far.
    fn begins(&mut self, first: u64, bytes: usize) {
        self.first_seq = first;
        self.bytes = bytes;
    }

    /// Opens the path of a file that the emitting threads write again
    /// ([`Segment::reopen`]).
    fn reopen(&mut self) -> io::Result<()> {
        if self.segment()?.reopen()? {
            self.begins(self.next_seq()?, 0);
        }
        Ok(())
    }
}

impl Events {
    /// Makes the next sync of the file fail, once, after its write.
    #[cfg(test)]
    pub(crate) fn fail_next_sync_for_test(&self) {
        let log = self.log_for_test().lock().unwrap();
        log.faults.lock().unwrap().fail_next_sync = true;
    }

    /// Makes each of `calls` on the file fail with `errno` until
    /// `accept_file_for_test`, a refused write still taking `taken` bytes.
    #[cfg(test)]
    fn refuse_file_for_test(
        &self,
        calls: &[segment::faults::Call],
        errno: nix::errno::Errno,
        taken: usize,
    ) {
        let log = self.log_for_test().lock().unwrap();
        log.faults.lock().unwrap().refuse(calls, errno, taken);
    }

    /// The file's disk is full, or fails with `errno`, until
    /// `accept_file_for_test`: the next line is cut after a few bytes.
    #[cfg(test)]
    pub(crate) fn fill_disk_for_test(&self, errno: nix::errno::Errno) {
        self.refuse_file_for_test(&segment::faults::FULL_DISK, errno, 7);
    }

    /// Ends the faults of `refuse_file_for_test`.
    #[cfg(test)]
    pub(crate) fn accept_file_for_test(&self) {
        let log = self.log_for_test().lock().unwrap();
        log.faults
            .lock()
            .unwrap()
            .refuse(&[], nix::errno::Errno::EIO, 0);
    }

    /// Holds the next write to the file, which neither ends nor fails until
    /// the value is dropped.
    #[cfg(test)]
    pub(crate) fn hold_file_for_test(&self) -> segment::faults::Held {
        let log = self.log_for_test().lock().unwrap();
        segment::faults::Held::next(&log.faults, segment::faults::Call::Append)
    }

    /// The text of the file at `path`, once it has every line emitted so
    /// far.
    #[cfg(test)]
    pub(crate) fn filed_for_test(&self, path: &Path) -> String {
        self.out.file.as_ref().unwrap().written_for_test();
        std::fs::read_to_string(path).unwrap()
    }

    /// Makes the next append of a record of `kind` to the file fail, once.
    #[cfg(test)]
    pub(crate) fn fail_next_append_for_test(&self, kind: &'static str) {
        self.log_for_test().lock().unwrap().fail_append = Some(kind);
    }

    /// A journal on the file at `path` and on one sink writing to `out`.
    #[cfg(test)]
    pub(crate) fn open_with_sink_for_test(
        path: &Path,
        out: Box<dyn Write + Send>,
    ) -> io::Result<Self> {
        Self::open_with_sink_at_for_test(path, out, Level::Audit)
    }

    /// [`Self::open_with_sink_for_test`] at `level`.
    #[cfg(test)]
    pub(crate) fn open_with_sink_at_for_test(
        path: &Path,
        out: Box<dyn Write + Send>,
        level: Level,
    ) -> io::Result<Self> {
        let sink = Sink::to_writer("stdout", out)?;
        let file = Self::open_file(path, MAX_LOG)?;
        Self::from_outputs(Some(file), vec![sink], level, Clock::System).writing()
    }

    /// Tests: once the next record of `kind` is offered, each sink owes
    /// the announcement of `dropped` records, as if that offer was the
    /// first it accepted after dropping them.
    #[cfg(test)]
    pub(crate) fn owe_drops_at_for_test(&self, kind: &'static str, dropped: u64) {
        self.log_for_test().lock().unwrap().owe_at = Some((kind, dropped));
    }

    /// Makes the next write of a record of `kind` fail, once.
    #[cfg(test)]
    pub(crate) fn fail_next_write_for_test(&self, kind: &'static str) {
        self.log_for_test().lock().unwrap().fail_next = Some(kind);
    }

    /// The file of a journal opened on one.
    #[cfg(test)]
    fn log_for_test(&self) -> &crate::sync::Mutex<Log> {
        &self.out.file.as_ref().expect("a journal with a file").log
    }

    /// Records the sinks dropped since the run started.
    #[must_use]
    pub fn dropped_by_sinks(&self) -> u64 {
        self.out.sinks.iter().map(Sink::dropped).sum()
    }

    /// This journal, recording at `level`: a producer on another thread
    /// that counts what `level` does not write.
    #[cfg(test)]
    pub(crate) fn at_level_for_test(&self, level: Level) -> Self {
        let mut events = self.clone();
        events.level = level;
        events
    }

    pub fn open(path: &Path) -> io::Result<Self> {
        Self::open_at(path, Level::Audit)
    }

    /// Whether a record of this kind is written at the current level. A
    /// caller on the data path asks before it builds the fields.
    #[inline]
    #[must_use]
    pub fn records(&self, kind: &str) -> bool {
        if self.muted(kind) {
            return false;
        }
        if self.level != Level::Ops {
            return true;
        }
        if kind == "session_cardinality" || fast_tally_index(kind).is_some() {
            return false;
        }
        OPS_KINDS.binary_search(&kind).is_ok()
    }

    /// Counts one observation that the current level does not write.
    #[inline]
    pub fn tally(&self, kind: &str) {
        if self.level == Level::Ops
            && let Some(index) = fast_tally_index(kind)
        {
            self.tallies.fast(index);
            return;
        }
        if self.records(kind) {
            return;
        }
        self.tally_slow(kind);
    }

    #[cold]
    fn tally_slow(&self, kind: &str) {
        if let Some(index) = fast_tally_index(kind) {
            self.tallies.fast(index);
            return;
        }
        self.tallies.slow(kind);
    }

    /// Writes one `store_result_undecided` record, bounded. On a failing
    /// medium every command is answered undecided, and a record for each
    /// would flood a disk that is already failing. The first answer of each
    /// cause and command kind is written at once; later ones are counted and
    /// written at most once per [`UNDECIDED_INTERVAL`], their record carrying
    /// how many answers of the pair it suppressed since the previous one,
    /// and each suppressed answer is also counted in the next `counters`
    /// record as `store_result_undecided_suppressed`. Session lifecycle
    /// commands are bounded too: clients that get no CONNACK reconnect in a
    /// loop. `fields` receives the suppressed count.
    pub(crate) fn emit_undecided(
        &self,
        cause: UndecidedCause,
        kind: Option<CommandKind>,
        now: Instant,
        fields: impl FnOnce(u64) -> Value,
    ) -> io::Result<()> {
        let suppressed = {
            let mut undecided = self
                .out
                .undecided
                .lock()
                .map_err(|_| io::Error::other("event lock"))?;
            match undecided.get_mut(&(cause, kind)) {
                Some(last) if now.saturating_duration_since(last.written) < UNDECIDED_INTERVAL => {
                    last.suppressed = last.suppressed.saturating_add(1);
                    self.tallies.slow("store_result_undecided_suppressed");
                    return Ok(());
                }
                Some(last) => {
                    last.written = now;
                    std::mem::take(&mut last.suppressed)
                }
                None => {
                    undecided.insert(
                        (cause, kind),
                        Coalesced {
                            written: now,
                            suppressed: 0,
                        },
                    );
                    0
                }
            }
        };
        self.emit("store_result_undecided", fields(suppressed))
    }

    /// Writes the counts gathered since the previous call as one `counters`
    /// record (more when they pass [`MAX_COUNTS`]), or nothing when no
    /// suppressed observation was made.
    pub fn flush_tallies(&self) -> io::Result<()> {
        for counts in summaries(self.tallies.drain()?) {
            self.write("counters", Value::Object(counts))?;
        }
        Ok(())
    }

    /// Ties the announcements of the counts to the coordinator's signal
    /// (`Tallies`). The first call on this journal, or on any of its
    /// clones, sets it for good.
    pub(crate) fn notify(&self, wake: &Wake) {
        let _ = self.tallies.wake.set(wake.clone());
    }

    /// Where the transports count the frames they wrote, and the PUBACKs of
    /// their messages, that no report tells.
    pub(crate) fn live_counts(&self) -> LiveCounts {
        LiveCounts(self.tallies.clone())
    }

    /// The coordinator's own counts of the fast kinds (`LocalTallies`).
    pub(crate) fn local_tallies(&self) -> LocalTallies {
        LocalTallies {
            tallies: self.tallies.clone(),
            level: self.level,
            counts: std::array::from_fn(|_| std::cell::Cell::new(0)),
            any: std::cell::Cell::new(false),
        }
    }

    /// This journal, with the fast counts the caller makes going to `local`.
    #[inline]
    pub(crate) fn counted<'a>(&'a self, local: &'a LocalTallies) -> Counted<'a> {
        Counted {
            events: self,
            local,
        }
    }

    /// Whether a count was made since the last summary took the counts:
    /// the coordinator then owes the next one.
    pub(crate) fn tallies_dirty(&self) -> bool {
        self.tallies.dirty()
    }

    /// A journal on the file at `path` alone, its records carrying the
    /// wall clock (the default of [`Journal`]).
    pub fn open_at(path: &Path, level: Level) -> io::Result<Self> {
        Self::from_outputs(
            Some(Self::open_file(path, MAX_LOG)?),
            Vec::new(),
            level,
            Clock::System,
        )
        .writing()
    }

    /// Tests: a journal on the file at `path` whose records carry the time
    /// `micros` holds when each takes its sequence number.
    #[cfg(test)]
    pub(crate) fn open_with_clock_for_test(
        path: &Path,
        level: Level,
        micros: &Arc<AtomicU64>,
    ) -> io::Result<Self> {
        Self::from_outputs(
            Some(Self::open_file(path, MAX_LOG)?),
            Vec::new(),
            level,
            Clock::Set(micros.clone()),
        )
        .writing()
    }

    /// The journal of a run: its file, if any, and its sinks, standard
    /// error when it names neither ([`Journal::effective_sinks`]).
    pub fn start(journal: &Journal, level: Level) -> io::Result<Self> {
        let file = journal
            .file
            .as_deref()
            .map(|path| {
                Self::open_file(path, journal.max_bytes).map_err(|error| {
                    io::Error::new(error.kind(), format!("{}: {error}", path.display()))
                })
            })
            .transpose()?
            .map(|mut log| {
                log.queue_bytes = journal.queue_bytes;
                log
            });
        let (mut sinks, mut for_topics) = (Vec::new(), None);
        for target in journal.effective_sinks() {
            sinks.push(if target == Target::Topic {
                let (sink, lines) = Sink::for_topics();
                for_topics = Some(lines);
                sink
            } else {
                Sink::spawn(target)?
            });
        }
        let clock = if journal.timestamps {
            Clock::System
        } else {
            Clock::Off
        };
        let events = Self::from_outputs(file, sinks, level, clock);
        *(events.out.for_topics.lock()).unwrap_or_else(std::sync::PoisonError::into_inner) =
            for_topics;
        events.writing()
    }

    /// The records of `log_dest topic`, for the one who publishes them.
    pub(crate) fn take_for_topics(&self) -> Option<ForTopics> {
        let mut for_topics =
            (self.out.for_topics.lock()).unwrap_or_else(std::sync::PoisonError::into_inner);
        for_topics.take()
    }

    fn from_outputs(file: Option<Log>, sinks: Vec<Sink>, level: Level, clock: Clock) -> Self {
        let file = file.map(|log| {
            let log = if level.owes_every_record() {
                log
            } else {
                log.queued()
            };
            Arc::new(JournalFile {
                log: crate::sync::Mutex::new(log),
                changed: crate::sync::Condvar::new(),
            })
        });
        Self {
            _writing: None,
            out: Arc::new(Outputs {
                file,
                sinks,
                for_topics: Mutex::new(None),
                seq: AtomicU64::new(0),
                stamp: Mutex::new(()),
                clock,
                pid: std::process::id(),
                undecided: Mutex::new(BTreeMap::new()),
            }),
            tallies: crate::sync::Arc::new(Tallies::new()),
            level,
            mute_connections: false,
            lost: Arc::new(AtomicBool::new(false)),
        }
    }

    /// This journal, with the thread that writes its file unless every
    /// record is owed.
    fn writing(mut self) -> io::Result<Self> {
        let file = self.out.file.as_ref();
        if let Some(writer) = file.and_then(|file| Writer::new(file, &self.out)) {
            self._writing = Some(Arc::new(Writing::spawn(writer)?));
        }
        Ok(self)
    }

    /// This journal, counting the connection records instead of writing
    /// them when `messages` is false (`connection_messages`).
    #[must_use]
    pub fn with_connection_messages(mut self, messages: bool) -> Self {
        self.mute_connections = !messages;
        self
    }

    #[inline]
    fn muted(&self, kind: &str) -> bool {
        self.mute_connections && CONNECTION_KINDS.contains(&kind)
    }

    /// The file at `path`, once a prior run's is with those before it.
    fn open_file(path: &Path, max_bytes: usize) -> io::Result<Log> {
        Ok(Log::new(Segment::open(path, max_bytes)?, max_bytes))
    }

    #[inline]
    pub fn emit(&self, kind: &str, fields: Value) -> io::Result<()> {
        if self.muted(kind) {
            self.tally_slow(kind);
            return Ok(());
        }
        if self.level == Level::Ops {
            if let Some(index) = fast_tally_index(kind) {
                self.tallies.fast(index);
                return Ok(());
            }
            if OPS_KINDS.binary_search(&kind).is_err() {
                self.tally_slow(kind);
                return Ok(());
            }
        }
        self.write(kind, fields)
    }
    /// Lazily builds the JSON fields only when `kind` is actually recorded.
    #[inline]
    pub fn emit_with(&self, kind: &str, fields: impl FnOnce() -> Value) -> io::Result<()> {
        if self.muted(kind) {
            self.tally_slow(kind);
            return Ok(());
        }
        if self.level == Level::Ops {
            if let Some(index) = fast_tally_index(kind) {
                self.tallies.fast(index);
                return Ok(());
            }
            if OPS_KINDS.binary_search(&kind).is_err() {
                self.tally_slow(kind);
                return Ok(());
            }
        }
        self.write(kind, fields())
    }
    /// `copies` of messages find no room for their receivers.
    #[inline]
    pub(crate) fn count_dropped(&self, copies: u64) {
        self.tallies.dropped.fetch_add(copies, Ordering::Relaxed);
    }

    /// The copies that found no room since the start: at QoS 0, that of a
    /// connection or of the messages in transit; at QoS 1 and 2, that of
    /// `max_queued_messages`.
    pub(crate) fn copies_dropped(&self) -> u64 {
        self.tallies.dropped.load(Ordering::Relaxed)
    }

    /// `receivers` lose a message published at QoS 0, `target` if it is
    /// told alone. Counted and not written, it counts once for each.
    pub(crate) fn qos0_dropped(
        &self,
        origin: Qos0Origin,
        target: Option<SessionId>,
        receivers: u32,
        reason: Qos0DropReason,
    ) -> io::Result<()> {
        const KIND: &str = "qos0_dropped";
        if matches!(
            reason,
            Qos0DropReason::CapacityExceeded | Qos0DropReason::OutputSaturated
        ) {
            self.count_dropped(u64::from(receivers.max(1)));
        }
        if self.level == Level::Ops
            && let Some(index) = fast_tally_index(KIND)
        {
            self.tallies.fast_many(index, u64::from(receivers.max(1)));
            return Ok(());
        }
        self.emit_with(KIND, || {
            json!({
                "details": {
                    "origin": qos0_origin(origin),
                    "target": target.map(|target| target.get().to_string()).unwrap_or_default(),
                    "receivers": receivers,
                    "reason": reason.code(),
                },
            })
        })
    }

    /// Writes the record of `kind` whose members `fields` writes, straight
    /// into the journal's buffer, when `kind` is recorded; counts it
    /// otherwise, without building anything. `fields` writes its members
    /// in key order (see [`Line`]); it runs again when the record opens a
    /// new file.
    #[inline]
    pub(crate) fn emit_fields(&self, kind: &str, fields: impl Fn(&mut Line<'_>)) -> io::Result<()> {
        if self.muted(kind) {
            self.tally_slow(kind);
            return Ok(());
        }
        if self.level == Level::Ops {
            if let Some(index) = fast_tally_index(kind) {
                self.tallies.fast(index);
                return Ok(());
            }
            if OPS_KINDS.binary_search(&kind).is_err() {
                self.tally_slow(kind);
                return Ok(());
            }
        }
        self.write_fields(kind, &fields)
    }
    /// Whether a record of this journal, by any writer, could not be
    /// written. A run whose journal lost a record does not end cleanly. A
    /// line its suspended file lacks is not one: the file says so itself.
    #[must_use]
    pub fn lost_records(&self) -> bool {
        self.lost.load(Ordering::Acquire)
    }

    fn write(&self, kind: &str, fields: Value) -> io::Result<()> {
        // A free-form record: its members are those of the object, in the
        // object's (sorted) order.
        let Some(map) = fields.as_object() else {
            self.lost.store(true, Ordering::Release);
            return Err(io::Error::other("event fields"));
        };
        self.write_fields(kind, &|line: &mut Line<'_>| {
            // Serialising a `Value` into a `Vec` cannot fail.
            let _ = line.members(map);
        })
    }

    fn write_fields(&self, kind: &str, fields: &dyn Fn(&mut Line<'_>)) -> io::Result<()> {
        let written = self.write_record(kind, fields);
        if written.is_err() {
            self.lost.store(true, Ordering::Release);
        }
        if !self.out.sinks.is_empty() {
            self.announce_drops();
        }
        written
    }

    /// Announces now every drop the sinks have not announced, whether
    /// writes resumed since or not, and however recent the last
    /// announcement: before a run's last record, which announces none
    /// after it. The file has the lines that wait for it first, or a moment
    /// to take them.
    pub(crate) fn announce_owed_drops(&self) {
        if let Some(file) = &self.out.file {
            file.settle();
        }
        if !self.out.sinks.is_empty() {
            self.announce_drops_taking(Sink::take_all_owed);
        }
    }

    /// Opens the path of the journal's file again if it no longer leads to
    /// the file in use, as once a program that rotates logs moved it: every
    /// record emitted after this call is in the file at the path. The thread
    /// that writes the file does it. When it cannot, the file stays in use
    /// and has a `log_reopen_failed` record.
    pub(crate) fn reopen_file(&self) -> io::Result<()> {
        let Some(file) = &self.out.file else {
            return Ok(());
        };
        let mut log = file.lock().map_err(|_| io::Error::other("event lock"))?;
        if let Some(queue) = log.queue_mut() {
            queue.reopen();
            file.changed.notify_all();
            return Ok(());
        }
        let reopened = log.reopen();
        drop(log);
        reopened.or_else(|error| self.emit_fields(REOPEN_FAILED, reopen_failed(&error)))
    }

    /// Waits until the file has every line emitted so far, or refuses one:
    /// a moment at most, for a medium that does neither.
    pub(crate) fn wait_for_the_file(&self) {
        if let Some(file) = &self.out.file {
            file.wait_a_moment();
        }
    }

    /// What the run holds until it returns.
    pub(crate) fn until_the_end(&self) -> UntilTheEnd {
        UntilTheEnd(self.out.file.clone())
    }

    /// Writes a run's last record, `stopped` with `details`, once
    /// `announce_owed_drops` ran: it announces no drop after it, reaches no
    /// destination unless the file (if any) took it, and succeeds only if
    /// the journal lost no record, itself included. Drops a sink makes from
    /// here on are counted and not announced.
    ///
    /// A run that owes its file nothing goes on without it:
    /// `details.events_lost` says how many lines the file lacks, and the
    /// record goes to the other destinations when the file does not take it.
    /// `details.events_unconfirmed` counts apart those whose write had
    /// neither ended nor failed.
    pub(crate) fn emit_stopped(&self, details: serde_json::Map<String, Value>) -> io::Result<()> {
        let missing = std::cell::Cell::new(queue::Missing::default());
        let details = std::cell::RefCell::new(details);
        let fields = |line: &mut Line<'_>| {
            let mut details = details.borrow_mut();
            let queue::Missing { lost, unconfirmed } = missing.get();
            for (name, lines) in [(EVENTS_LOST, lost), (EVENTS_UNCONFIRMED, unconfirmed)] {
                if lines != 0 {
                    details.insert(name.to_owned(), json!(lines.to_string()));
                }
            }
            line.object("details", |line| {
                // Serialising a `Value` into a `Vec` cannot fail.
                let _ = line.members(&details);
            });
        };
        let written = match &self.out.file {
            Some(file) if file.is_queued() => self.out.add_last(file, "stopped", &fields, &missing),
            _ => self.write_record_as("stopped", &fields, true),
        };
        if let Err(error) = written {
            self.lost.store(true, Ordering::Release);
            return Err(error);
        }
        if self.lost_records() {
            return Err(io::Error::other("event record lost"));
        }
        Ok(())
    }

    /// One `events_dropped` record for each sink whose writes resumed after
    /// it dropped records (`Sink::take_owed`). Its own drop, if any, is
    /// announced by a later record.
    #[cold]
    fn announce_drops(&self) {
        let now = monotonic_ns().unwrap_or(0);
        self.announce_drops_taking(|sink| sink.take_owed(now));
    }

    /// One `events_dropped` record for each sink for which `take` returns
    /// a count of drops to announce.
    fn announce_drops_taking(&self, take: impl Fn(&Sink) -> u64) {
        for sink in &self.out.sinks {
            let dropped = take(sink);
            if dropped == 0 {
                continue;
            }
            let name = sink.name();
            let written = self.write_record("events_dropped", &|line| {
                line.object("details", |details| {
                    details.u64_text("dropped", dropped);
                    details.str("sink", name);
                });
            });
            if written.is_err() {
                self.lost.store(true, Ordering::Release);
            }
        }
    }

    fn write_record(&self, kind: &str, fields: &dyn Fn(&mut Line<'_>)) -> io::Result<()> {
        self.write_record_as(kind, fields, false)
    }

    /// [`Self::write_record`]; a record the file refused once it took its
    /// sequence still reaches the other destinations, unless it is the run's
    /// `last`.
    fn write_record_as(
        &self,
        kind: &str,
        fields: &dyn Fn(&mut Line<'_>),
        last: bool,
    ) -> io::Result<()> {
        let Some(file) = &self.out.file else {
            return self.write_to_sinks(kind, fields);
        };
        let mut log = file.lock().map_err(|_| io::Error::other("event lock"))?;
        #[cfg(test)]
        if log.fail_next == Some(kind) {
            log.fail_next = None;
            return Err(io::Error::other("injected event write failure"));
        }
        let mut line = std::mem::take(&mut log.line);
        // Read under the lock that orders the sequence.
        let time = self.out.time();
        let written = if matches!(log.medium, Medium::Queued(_)) {
            let all = Others::All;
            self.out.add(&mut log, &mut line, time, kind, fields, all)
        } else {
            self.out
                .write_through(&mut log, &mut line, time, kind, fields, last)
        };
        if line.capacity() > LINE_CAPACITY {
            line = Vec::with_capacity(MAX_TIMED_RECORD);
        }
        log.line = line;
        // A barrier is acknowledged only after its observation is outside
        // the broker.
        if kind == BARRIER
            && let Some(queue) = log.queue_mut()
        {
            queue.sync();
            file.wait_for_the_file(log);
        }
        written
    }

    /// A journal without a file: the record takes the next sequence and its
    /// time, under a lock held for these two reads alone, and is formatted
    /// into a line of its own, which the sinks take. A journal with no
    /// output for its `kind` (`log_dest none`) writes nothing.
    fn write_to_sinks(&self, kind: &str, fields: &dyn Fn(&mut Line<'_>)) -> io::Result<()> {
        if !self.out.sinks.iter().any(|sink| sink.takes(kind)) {
            return Ok(());
        }
        let next = || {
            self.out
                .seq
                .fetch_add(1, Ordering::Relaxed)
                .checked_add(1)
                .ok_or_else(|| io::Error::other("event counter"))
        };
        let (seq, time) = if matches!(self.out.clock, Clock::Off) {
            (next()?, None)
        } else {
            let _stamp = self
                .out
                .stamp
                .lock()
                .map_err(|_| io::Error::other("event lock"))?;
            let _section = SequenceSection::enter();
            (next()?, self.out.clock.read())
        };
        let mut line = Vec::new();
        event_bytes(&mut line, seq, time, kind, self.out.pid, fields);
        let severity = sink::severity(kind);
        let (last, others) = self
            .out
            .sinks
            .split_last()
            .ok_or_else(|| io::Error::other("journal without output"))?;
        for sink in others.iter().filter(|sink| sink.takes(kind)) {
            sink.offer(severity, line.clone());
        }
        if last.takes(kind) {
            last.offer(severity, line);
        }
        Ok(())
    }
}

/// [`Level::Audit`]: the file, written by the thread that emits.
impl Outputs {
    /// Writes the record of `kind` to the file, then hands it to the other
    /// destinations, a run's `last` one only if the file took it. Once the
    /// file refused a record every later one fails; it still takes the next
    /// number, for the other destinations.
    fn write_through(
        &self,
        log: &mut Log,
        line: &mut Vec<u8>,
        time: Option<u64>,
        kind: &str,
        fields: &dyn Fn(&mut Line<'_>),
        last: bool,
    ) -> io::Result<()> {
        line.clear();
        let written = if log.segment().is_ok() {
            self.write_locked(log, line, time, kind, fields)
        } else {
            let seq = log.next_seq()?;
            event_bytes(line, seq, time, kind, log.pid, fields);
            log.seq = seq;
            Err(io::Error::other("event file unusable"))
        };
        // Under the lock: the sinks receive the records in sequence. The
        // line is empty when the record found no number, or no segment.
        if !line.is_empty() && (written.is_ok() || !last) {
            offer(&self.sinks, kind, line);
        }
        #[cfg(test)]
        if written.is_ok()
            && let Some((at, dropped)) = log.owe_at
            && at == kind
        {
            log.owe_at = None;
            for sink in &self.sinks {
                sink.owe_for_test(dropped);
            }
        }
        written
    }

    /// The file refused `through`: a write, a sync or a change of file
    /// failed. It may hold every number up to that one, and is written no
    /// more.
    fn latch(log: &mut Log, through: u64, error: io::Error) -> io::Error {
        log.seq = log.seq.max(through);
        if let Medium::Direct { usable, .. } = &mut log.medium {
            *usable = false;
        }
        error
    }

    /// Writes the record at the next sequence and at `time`, under the
    /// file's lock. A rotation's marker takes the same time as the record
    /// that caused it, and goes to the sinks once it is in the new file, so
    /// that every destination receives the sequence without a gap.
    fn write_locked(
        &self,
        log: &mut Log,
        bytes: &mut Vec<u8>,
        time: Option<u64>,
        kind: &str,
        fields: &dyn Fn(&mut Line<'_>),
    ) -> io::Result<()> {
        let mut seq = log.next_seq()?;
        event_bytes(bytes, seq, time, kind, log.pid, fields);
        if log.segment_is_full(bytes.len()) {
            // Reserve both sequence values before changing files. A rotation
            // marker is a real observation with its own continuous sequence.
            let next = seq
                .checked_add(1)
                .ok_or_else(|| io::Error::other("event counter"))?;
            log.rotation_marker(bytes, time, seq);
            // From the rename on, a failure leaves the files in a state no
            // longer known.
            let segment = log.segment()?;
            let rotated = segment
                .rotate()
                .and_then(|()| segment.append(bytes))
                .and_then(|()| segment.sync());
            if let Err(error) = rotated {
                bytes.clear();
                return Err(Self::latch(log, seq, error));
            }
            // Before the buffer takes the record itself.
            offer(&self.sinks, "log_rotated", bytes);
            log.begin_segment(seq, bytes.len());
            seq = next;
            event_bytes(bytes, seq, time, kind, log.pid, fields);
        }
        #[cfg(test)]
        let refused = (log.fail_append == Some(kind)).then(|| {
            log.fail_append = None;
            io::Error::other("injected event append failure")
        });
        #[cfg(not(test))]
        let refused: Option<io::Error> = None;
        let segment = log.segment()?;
        let appended = refused
            .map_or_else(|| segment.append(bytes), Err)
            .and_then(|()| {
                // A barrier is acknowledged only after its observation is
                // outside the broker.
                if kind == BARRIER {
                    segment.sync()
                } else {
                    Ok(())
                }
            });
        if let Err(error) = appended {
            // The other destinations still receive the record.
            return Err(Self::latch(log, seq, error));
        }
        log.seq = seq;
        log.bytes = log
            .bytes
            .checked_add(bytes.len())
            .ok_or_else(|| io::Error::other("event budget"))?;
        Ok(())
    }
}

/// The members of the `counters` records that carry `counts`: one, or more
/// when the counts pass [`MAX_COUNTS`]; none without a count.
fn summaries(
    counts: impl IntoIterator<Item = (String, u64)>,
) -> impl Iterator<Item = serde_json::Map<String, Value>> {
    let object = |key: &str, value| {
        let mut object = serde_json::Map::new();
        object.insert(key.to_owned(), Value::Object(value));
        object
    };
    let counts = counts.into_iter();
    let mut counts = counts
        .map(|(kind, count)| (kind, count.to_string()))
        .peekable();
    std::iter::from_fn(move || {
        let mut counted = serde_json::Map::new();
        let mut bytes = 0;
        while let Some((kind, count)) = counts.next_if(|(kind, count)| {
            // `"kind":"count",`
            bytes += kind.len() + count.len() + 6;
            counted.is_empty() || bytes <= MAX_COUNTS
        }) {
            counted.insert(kind, Value::String(count));
        }
        (!counted.is_empty()).then(|| object("details", object("counts", counted)))
    })
}

/// The members of the record of a file whose path could not be opened again.
fn reopen_failed(error: &io::Error) -> impl Fn(&mut Line<'_>) + use<> {
    let cause = cause_of(error);
    move |line| {
        line.object("details", |details| {
            details.str("cause", &cause);
            details.str("sink", "file");
        });
    }
}

/// The name of a refusal of the system, or of its kind.
fn cause_of(error: &io::Error) -> String {
    error.raw_os_error().map_or_else(
        || format!("{:?}", error.kind()),
        |code| format!("{:?}", nix::errno::Errno::from_raw(code)),
    )
}

/// Hands a copy of a record to every sink.
fn offer(sinks: &[Sink], kind: &str, line: &[u8]) {
    if sinks.is_empty() {
        return;
    }
    let severity = sink::severity(kind);
    for sink in sinks.iter().filter(|sink| sink.takes(kind)) {
        sink.offer(severity, line.to_vec());
    }
}

/// Counts one observation of `kind` among at most `MAX_TALLIES` kinds.
fn count(tallies: &mut BTreeMap<String, u64>, kind: &str) {
    if let Some(count) = tallies.get_mut(kind) {
        *count = count.saturating_add(1);
    } else if tallies.len() < MAX_TALLIES {
        tallies.insert(kind.to_owned(), 1);
    } else {
        let other = tallies.entry("other".to_owned()).or_insert(0);
        *other = other.saturating_add(1);
    }
}

/// Formats one record, with its newline, into `bytes`, within the budget
/// of a line whatever its fields hold: text that does not fit is cut, and
/// the record names what was (`shorten`).
fn event_bytes(
    bytes: &mut Vec<u8>,
    seq: u64,
    time: Option<u64>,
    kind: &str,
    pid: u32,
    fields: &dyn Fn(&mut Line<'_>),
) {
    let mut line = Line::start(bytes, seq, time, kind, pid);
    fields(&mut line);
    line.finish();
    // The budget applies to the line without its `time` member.
    let budget = if time.is_some() {
        MAX_TIMED_RECORD
    } else {
        MAX_RECORD
    };
    if bytes.len() > budget {
        fit(bytes, seq, time, kind, pid, budget);
    }
}

/// Brings a record formatted over its budget within it. One still over it
/// once its texts are cut keeps its own members alone.
#[cold]
fn fit(bytes: &mut Vec<u8>, seq: u64, time: Option<u64>, kind: &str, pid: u32, budget: usize) {
    if let Some(line) = shorten::shortened(bytes, budget) {
        *bytes = line;
        return;
    }
    let mut line = Line::start(bytes, seq, time, kind, pid);
    line.object("details", |details| {
        details.str(shorten::MARK, shorten::EVERY_MEMBER);
    });
    line.finish();
}
pub fn operation(id: OperationId) -> Value {
    json!({
        "incarnation": id.incarnation().get().to_string(),
        "epoch": id.epoch().get().to_string(),
        "owner": id.owner().get().to_string(),
        "sequence": id.sequence().get().to_string(),
    })
}
/// An operation identity as one text.
pub(crate) fn operation_text(id: OperationId) -> String {
    format!(
        "{}/{}/{}/{}",
        id.incarnation().get(),
        id.epoch().get(),
        id.owner().get(),
        id.sequence().get()
    )
}
/// A delivery identity as one text.
pub(crate) fn delivery_text(id: DeliveryId) -> String {
    format!(
        "{}/{}/{}/{}/{}",
        id.publication.incarnation().get(),
        id.publication.epoch().get(),
        id.publication.owner().get(),
        id.publication.sequence().get(),
        id.index
    )
}
/// The origin of a QoS 0 delivery as the journal names it.
pub(crate) fn qos0_origin(origin: Qos0Origin) -> String {
    match origin {
        Qos0Origin::Live(LiveOrigin::Volatile { publication }) => format!(
            "volatile/{}/{}/{}",
            publication.source.session.get(),
            publication.source.generation.get(),
            publication.ingress_order
        ),
        Qos0Origin::Live(LiveOrigin::Will { will }) => format!("will/{}", operation_text(will)),
        Qos0Origin::Live(LiveOrigin::Copy { consumed }) => {
            format!("copy/{}", operation_text(consumed))
        }
        Qos0Origin::Live(LiveOrigin::Broker { .. }) => String::from("broker"),
        Qos0Origin::Consumed {
            delivery,
            operation: id,
        } => format!(
            "consumed/{}/{}",
            delivery_text(delivery),
            operation_text(id)
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read as _;
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    struct Directory(std::path::PathBuf);
    impl Directory {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "mqttiumd-log-test-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    fn read(path: &Path) -> Vec<Value> {
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    #[test]
    fn fast_tallies_and_session_cardinality_are_disjoint_from_ops_kinds() {
        assert!(OPS_KINDS.windows(2).all(|w| w[0] < w[1]));
        assert!(OPS_KINDS.binary_search(&"session_cardinality").is_err());
        for kind in FAST_TALLIES {
            assert!(
                OPS_KINDS.binary_search(&kind).is_err(),
                "{kind} must not appear in OPS_KINDS"
            );
            assert!(fast_tally_index(kind).is_some());
        }
    }
    fn sequence(value: &Value) -> u64 {
        value["seq"].as_str().unwrap().parse().unwrap()
    }

    #[test]
    fn observations_rotate_bounded_files_without_stopping_a_long_lived_product() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let events = Events::open(&path).unwrap();
        let text = "x".repeat(240);
        for index in 0..34_000 {
            events
                .emit(
                    "frame_queued",
                    json!({
                        "details": {
                            "packet_kind": "PUBLISH",
                            "effect": index.to_string(),
                            "a": text,
                            "b": text,
                            "c": text,
                            "d": text,
                        },
                    }),
                )
                .expect("bounded observations rotate instead of exhausting the product log budget");
        }
        let previous = directory.0.join("events.jsonl.previous");
        assert!(
            previous.is_file(),
            "a previous bounded file preserves rotation evidence"
        );
        assert!(std::fs::metadata(&path).unwrap().len() <= MAX_LOG as u64);
        assert!(std::fs::metadata(&previous).unwrap().len() <= MAX_LOG as u64);
        assert_eq!(std::fs::read_dir(&directory.0).unwrap().count(), 2);
        let before = read(&previous);
        let current = read(&path);
        assert_eq!(current[0]["kind"], "log_rotated");
        assert_eq!(
            current[0]["details"]["retained_from"],
            sequence(&before[0]).to_string()
        );
        assert_eq!(
            current[0]["details"]["previous_last_seq"],
            sequence(before.last().unwrap()).to_string()
        );
        assert_eq!(
            current[0]["details"]["discarded_through"],
            (sequence(&before[0]) - 1).to_string()
        );
        // The marker carries the time of the record that caused it.
        assert!(well_formed(time(&current[0])), "{}", current[0]);
        assert_eq!(time(&current[0]), time(&current[1]));
        let all: Vec<_> = before.iter().chain(current.iter()).collect();
        assert!(
            all.windows(2)
                .all(|pair| sequence(pair[1]) == sequence(pair[0]) + 1)
        );
        assert!(
            sequence(before.first().unwrap()) > 1,
            "this witness crosses more than one real 16MiB boundary"
        );
    }

    /// The line of a record of `fields` at sequence 7, without the clock.
    fn line_of(fields: &Value) -> Vec<u8> {
        let map = fields.as_object().unwrap();
        let mut bytes = Vec::new();
        event_bytes(&mut bytes, 7, None, "starting", 4242, &|line| {
            line.members(map).unwrap();
        });
        bytes
    }

    /// In a record over its budget each text is cut to its first 256
    /// characters and named, whatever it holds and however long it was; the
    /// other members, and the texts within that length, keep every byte.
    #[test]
    fn a_text_that_does_not_fit_is_cut_and_the_record_names_it() {
        let shortened = |fields: &Value| -> Value {
            let line = line_of(fields);
            assert!(line.len() <= MAX_RECORD, "{} bytes", line.len());
            assert_eq!(line.last(), Some(&b'\n'));
            serde_json::from_slice(&line).unwrap()
        };
        for text in ["x", "\"", "\u{1}", "\u{1D11E}"] {
            for length in [2_100, 65_535] {
                let record = shortened(&json!({
                    "client_id": text.repeat(length), "details": {"dropped": 3}, "session": "12",
                }));
                assert_eq!(record["seq"], "7");
                assert_eq!(record["session"], "12");
                assert_eq!(record["client_id"], text.repeat(256));
                assert_eq!(
                    record["details"],
                    json!({"dropped": 3, "shortened": "client_id"})
                );
            }
        }
        let record = shortened(&json!({"details": {
            "errors": 2, "first": "\"".repeat(900), "path": "p".repeat(2_000), "short": "whole",
        }}));
        assert_eq!(
            record["details"],
            json!({
                "errors": 2, "first": "\"".repeat(256), "path": "p".repeat(256), "short": "whole",
                "shortened": "first,path",
            })
        );
        let record = shortened(&json!({"client_id": "z".repeat(3_000)}));
        assert_eq!(record["details"], json!({"shortened": "client_id"}));
        // Still over its budget: the record's own members alone.
        let texts = "\u{1}".repeat(1_000);
        let record = shortened(&json!({"details": {"first": texts, "path": texts}}));
        assert_eq!(record["details"], json!({"shortened": "*"}));
        assert_eq!(record["kind"], "starting");
        // A record that fits says nothing and keeps a longer text.
        let record = shortened(&json!({"details": {"path": "p".repeat(1_000)}}));
        assert_eq!(record["details"], json!({"path": "p".repeat(1_000)}));
    }

    /// A text cut before its record is formatted stays named, however few
    /// bytes the record is over its budget: 256 characters of a longer
    /// topic, 250 of them six bytes each, beside 0 to 500 other bytes.
    #[test]
    fn a_text_cut_before_its_record_stays_named() {
        let topic = format!("{}abcdefg", "\u{1}".repeat(250));
        let mut marks = std::collections::BTreeSet::new();
        for other in 0..=500_usize {
            let first = other.min(250);
            let mut details = json!({"a": "p".repeat(first), "b": "p".repeat(other - first)});
            insert_text(&mut details, "topic", &topic);
            let line = line_of(&json!({"details": details}));
            assert!(line.len() <= MAX_RECORD, "{} bytes", line.len());
            let record: Value = serde_json::from_slice(&line).unwrap();
            let mark = record["details"]["shortened"].as_str().unwrap();
            if mark == "topic" {
                assert_eq!(record["details"]["topic"], topic[..256]);
            }
            marks.insert(mark.to_owned());
        }
        assert!(marks.iter().eq(["*", "topic"]), "{marks:?}");
    }

    /// A record longer than its budget is written, in sequence, to the file
    /// and to a journal without one: no record is lost, and the next one is
    /// written whole.
    #[test]
    fn an_oversized_record_is_written_and_loses_nothing_else() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let events = Events::open(&path).unwrap();
        events.emit("starting", json!({})).unwrap();
        let long = json!({"details": {"first": "\"".repeat(MAX_LOG / 8)}});
        events.emit("policy_reload_failed", long.clone()).unwrap();
        events.emit("stopped", json!({})).unwrap();
        assert!(!events.lost_records());
        assert!(!directory.0.join("events.jsonl.previous").exists());
        let rows = read(&path);
        assert_eq!(rows.iter().map(sequence).collect::<Vec<_>>(), [1, 2, 3]);
        assert_eq!(rows[1]["details"]["shortened"], "first");
        assert!(rows[2].get("details").is_none());
        let released = events.log_for_test().lock().unwrap().line.capacity();
        assert!(released <= LINE_CAPACITY, "{released} bytes kept");

        let (mut reader, writer) = io::pipe().unwrap();
        let sink = Sink::to_writer("stdout", Box::new(writer)).unwrap();
        let events = Events::from_outputs(None, vec![sink], Level::Audit, Clock::System);
        events.emit("policy_reload_failed", long).unwrap();
        assert!(!events.lost_records());
        drop(events);
        let mut text = String::new();
        reader.read_to_string(&mut text).unwrap();
        assert!(text.len() <= MAX_TIMED_RECORD);
        let row: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(row["details"]["shortened"], "first");
    }

    /// A record that fits the budget at its sequence number but, once a
    /// rotation took that number for its marker, no longer fits at the next
    /// one (one more digit) follows the marker, shortened.
    #[test]
    fn a_record_over_the_budget_after_rotation_is_shortened_behind_the_marker() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let events = Events::open(&path).unwrap();
        events.emit("starting", json!({})).unwrap();
        let pid = std::process::id();
        let padded = |length: usize| json!({"details":{"pad":"x".repeat(length)}});
        let mut buffer = Vec::new();
        // The padding whose record is exactly the budget at sequence 9 999.
        let length = (0..MAX_RECORD)
            .find(|&length| {
                let fields = padded(length);
                let map = fields.as_object().unwrap();
                // Any time: it is written at a fixed width.
                event_bytes(&mut buffer, 9_999, Some(0), "starting", pid, &|line| {
                    line.members(map).unwrap();
                });
                buffer.len() == MAX_TIMED_RECORD
            })
            .unwrap();
        {
            let mut log = events.log_for_test().lock().unwrap();
            log.seq = 9_998;
            // The record does not fit in the current file: it rotates.
            log.bytes = MAX_LOG - MAX_TIMED_RECORD + 1;
        }
        events.emit("starting", padded(length)).unwrap();
        assert!(!events.lost_records());
        let rows = read(&path);
        assert_eq!(
            rows.iter().map(sequence).collect::<Vec<_>>(),
            [9_999, 10_000]
        );
        assert_eq!(rows[0]["kind"], "log_rotated");
        assert_eq!(rows[1]["details"]["shortened"], "pad");
    }

    /// Counts of more kinds than one record holds are written as several,
    /// each count once.
    #[test]
    fn a_long_summary_is_written_as_several_records() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let events = Events::open_at(&path, Level::Ops).unwrap();
        for index in 0..MAX_TALLIES {
            for _ in 0..=index {
                events.tally(&format!(
                    "a_kind_of_observation_with_a_long_name_{index:03}"
                ));
            }
        }
        events.flush_tallies().unwrap();
        let rows = rows(&events.filed_for_test(&path));
        assert!(rows.len() > 1, "{} record", rows.len());
        let mut counts = BTreeMap::new();
        for row in &rows {
            assert_eq!(row["kind"], "counters");
            assert_eq!(row["details"].as_object().unwrap().len(), 1, "{row}");
            for (kind, count) in row["details"]["counts"].as_object().unwrap() {
                let count: usize = count.as_str().unwrap().parse().unwrap();
                assert!(counts.insert(kind.clone(), count).is_none(), "{kind} twice");
            }
        }
        assert_eq!(
            counts.into_values().collect::<Vec<_>>(),
            (1..=MAX_TALLIES).collect::<Vec<_>>()
        );
    }

    #[test]
    fn the_operations_level_keeps_lifecycle_records_and_counts_the_rest() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let events = Events::open_at(&path, Level::Ops).unwrap();
        let filed = || rows(&events.filed_for_test(&path));
        assert!(events.records("ready"));
        assert!(!events.records("frame_queued"));
        events.emit("ready", json!({})).unwrap();
        for _ in 0..3 {
            events
                .emit("frame_queued", json!({"details":{"packet_kind":"PUBLISH"}}))
                .unwrap();
        }
        events.tally("qos0_dropped");
        events.tally("qos0_dropped");
        events.emit("connection_closed", json!({})).unwrap();
        // Nothing per message was written, and nothing was lost either.
        assert_eq!(
            filed()
                .iter()
                .map(|row| row["kind"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>(),
            ["ready", "connection_closed"]
        );
        events.flush_tallies().unwrap();
        let rows = filed();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[2]["kind"], "counters");
        assert_eq!(rows[2]["details"]["counts"]["frame_queued"], "3");
        assert_eq!(rows[2]["details"]["counts"]["qos0_dropped"], "2");
        assert!(
            rows.windows(2)
                .all(|pair| sequence(&pair[1]) == sequence(&pair[0]) + 1)
        );
        // An interval without a suppressed record writes nothing.
        events.flush_tallies().unwrap();
        assert_eq!(filed().len(), 3);
    }

    /// A CONNECT answered Server busy is written at the operations level,
    /// with the stage it waited in, before its `connection_closed`: an
    /// operator reads why the broker refused it, not only the close.
    #[test]
    fn the_operations_level_writes_a_busy_answer() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let events = Events::open_at(&path, Level::Ops).unwrap();
        assert!(events.records("connect_busy"));
        events
            .emit(
                "connect_busy",
                json!({"connection":"7","details":{"stage":"open_queued","reason":0x89}}),
            )
            .unwrap();
        events
            .emit(
                "connection_closed",
                json!({"connection":"7","details":{"code":"server_busy"}}),
            )
            .unwrap();
        let rows = rows(&events.filed_for_test(&path));
        assert_eq!(
            rows.iter()
                .map(|row| row["kind"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>(),
            ["connect_busy", "connection_closed"]
        );
        assert_eq!(rows[0]["details"]["stage"], "open_queued");
    }

    #[test]
    fn undecided_answers_are_bounded_per_cause_and_kind() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let events = Events::open_at(&path, Level::Ops).unwrap();
        let start = Instant::now();
        let failing = UndecidedCause::Store(UnknownCause::FailingMedium);
        let commit = UndecidedCause::Store(UnknownCause::Commit);
        let emit = |cause: UndecidedCause, kind: CommandKind, ms: u64| {
            events
                .emit_undecided(
                    cause,
                    Some(kind),
                    start + Duration::from_millis(ms),
                    |suppressed| {
                        json!({
                            "command_kind": kind.name(),
                            "details": {"cause": cause.code(), "suppressed": suppressed.to_string()},
                        })
                    },
                )
                .unwrap();
        };
        // A flood of one cause and one kind: the first answer at once, the
        // others within the interval counted.
        for ms in 0..100 {
            emit(failing, CommandKind::Admission, ms);
        }
        // Another cause, and another kind, are pairs of their own.
        emit(commit, CommandKind::Admission, 50);
        emit(failing, CommandKind::Release, 50);
        // Session opens are bounded as well: a client that gets no answer
        // reconnects in a loop.
        for ms in 0..3 {
            emit(failing, CommandKind::SessionOpen, ms);
        }
        // Once the interval passed, the next answer of the pair is written
        // with the count it suppressed; the one after is counted again.
        emit(failing, CommandKind::Admission, 1_000);
        emit(failing, CommandKind::Admission, 1_001);
        events.flush_tallies().unwrap();
        let rows = rows(&events.filed_for_test(&path));
        let written: Vec<(&str, &str, &str)> = rows
            .iter()
            .filter(|row| row["kind"] == "store_result_undecided")
            .map(|row| {
                (
                    row["command_kind"].as_str().unwrap(),
                    row["details"]["cause"].as_str().unwrap(),
                    row["details"]["suppressed"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            written,
            [
                ("Admission", "failing_medium", "0"),
                ("Admission", "commit", "0"),
                ("Release", "failing_medium", "0"),
                ("SessionOpen", "failing_medium", "0"),
                ("Admission", "failing_medium", "99"),
            ]
        );
        // Every suppressed answer is counted, the last one included.
        let counters = rows.last().unwrap();
        assert_eq!(counters["kind"], "counters");
        assert_eq!(
            counters["details"]["counts"]["store_result_undecided_suppressed"],
            "102"
        );
    }

    #[test]
    fn the_audit_level_writes_every_record() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let events = Events::open(&path).unwrap();
        assert!(events.records("frame_queued"));
        events.emit("frame_queued", json!({})).unwrap();
        events.tally("qos0_dropped");
        events.flush_tallies().unwrap();
        assert_eq!(read(&path).len(), 1);
    }

    #[test]
    fn the_operations_kinds_are_sorted_for_their_lookup() {
        assert!(OPS_KINDS.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn a_level_is_parsed_from_its_name_only() {
        assert_eq!("audit".parse(), Ok(Level::Audit));
        assert_eq!("ops".parse(), Ok(Level::Ops));
        assert!("AUDIT".parse::<Level>().is_err());
    }

    #[test]
    fn consecutive_starts_keep_the_prior_journals_and_a_concurrent_one_is_refused() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let previous = directory.0.join("events.jsonl.previous");

        // First run opens fresh journal and holds an exclusive lock.
        let first = Events::open(&path).unwrap();
        first
            .emit("starting", json!({"details":{"run":1}}))
            .unwrap();

        // A live concurrent broker must not displace the locked journal.
        let concurrent = Events::open(&path);
        assert!(
            concurrent
                .as_ref()
                .is_err_and(|err| err.kind() == io::ErrorKind::WouldBlock),
            "concurrent open on active journal must fail with WouldBlock"
        );
        drop(first);
        // A child spawned by another test holds a copy of the lock until
        // its `exec` (`crate::child_spawns`).
        crate::child_spawns::settle();

        // The second start on the same journal moves run 1 to `.previous`.
        let second = Events::open(&path).unwrap();
        second
            .emit("starting", json!({"details":{"run":2}}))
            .unwrap();
        assert!(previous.is_file());
        let prev_rows = read(&previous);
        assert_eq!(prev_rows.len(), 1);
        assert_eq!(prev_rows[0]["details"]["run"], 1);
        let cur_rows = read(&path);
        assert_eq!(cur_rows.len(), 1);
        assert_eq!(cur_rows[0]["details"]["run"], 2);
        assert_eq!(sequence(&cur_rows[0]), 1);
        drop(second);
        crate::child_spawns::settle();

        // The third keeps both runs, in their order.
        let third = Events::open(&path).unwrap();
        third
            .emit("starting", json!({"details":{"run":3}}))
            .unwrap();
        let prev_rows = read(&previous);
        assert_eq!(prev_rows.len(), 2);
        assert_eq!(prev_rows[0]["details"]["run"], 1);
        assert_eq!(prev_rows[1]["details"]["run"], 2);
        let cur_rows = read(&path);
        assert_eq!(cur_rows[0]["details"]["run"], 3);
    }

    #[test]
    fn a_journal_file_is_readable_by_the_broker_alone() {
        use std::os::unix::fs::PermissionsExt as _;
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        drop(Events::open(&path).unwrap());
        // The next run rotates it and opens a new one.
        crate::child_spawns::settle();
        let events = Events::open(&path).unwrap();
        events.emit("starting", json!({})).unwrap();
        for file in [&path, &directory.0.join("events.jsonl.previous")] {
            let mode = std::fs::metadata(file).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "{}", file.display());
        }
    }

    /// A journal with no file and no sink writes to standard error, as
    /// Mosquitto does without `log_dest`.
    #[test]
    fn without_a_file_or_a_sink_the_journal_goes_to_standard_error() {
        assert_eq!(Journal::default().effective_sinks(), [Target::Stderr]);
        let file_only = Journal {
            file: Some(PathBuf::from("events.jsonl")),
            ..Journal::default()
        };
        assert!(file_only.effective_sinks().is_empty());
        let stdout = Journal {
            sinks: vec![Target::Stdout],
            ..Journal::default()
        };
        assert_eq!(stdout.effective_sinks(), [Target::Stdout]);
        let none = Journal {
            none: true,
            ..Journal::default()
        };
        assert!(none.effective_sinks().is_empty());
        // Such a journal writes nothing, and nothing is lost.
        let events = Events::start(&none, Level::Audit).unwrap();
        events.emit("starting", json!({})).unwrap();
        assert!(!events.lost_records());
    }

    fn pipe_journal(file: Option<&Path>) -> (io::PipeReader, Events) {
        let (reader, writer) = io::pipe().unwrap();
        let sink = Sink::to_writer("stderr", Box::new(writer)).unwrap();
        let file = file.map(|path| Events::open_file(path, MAX_LOG).unwrap());
        let events = Events::from_outputs(file, vec![sink], Level::Audit, Clock::System);
        (reader, events)
    }

    fn rows(text: &str) -> Vec<Value> {
        text.lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    /// The file and a sink receive the same records, in the same order.
    #[test]
    fn a_sink_receives_what_the_file_receives() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let (mut reader, events) = pipe_journal(Some(&path));
        events.emit("starting", json!({})).unwrap();
        events
            .emit("connection_opened", json!({"details":{"n":"1"}}))
            .unwrap();
        events.emit("stopped", json!({})).unwrap();
        drop(events);
        let mut text = String::new();
        reader.read_to_string(&mut text).unwrap();
        assert_eq!(rows(&text), read(&path));
    }

    /// Without a file the records go to the sink in sequence. A reader that never reads holds nothing up; once it reads,
    /// the next record is followed by one `events_dropped` record that
    /// counts what was dropped, and the sequence shows where.
    #[test]
    fn drops_are_counted_and_announced_when_writes_resume() {
        let (mut reader, events) = pipe_journal(None);
        let offered = sink::QUEUE_LINES * 20;
        let started = Instant::now();
        for index in 0..offered {
            events
                .emit(
                    "frame_queued",
                    json!({"details":{"index":index.to_string()}}),
                )
                .unwrap();
        }
        assert!(started.elapsed() < Duration::from_secs(10));
        assert!(events.dropped_by_sinks() > 0);
        assert!(!events.lost_records(), "a drop is not a lost record");
        let reading = std::thread::spawn(move || {
            let mut text = String::new();
            reader.read_to_string(&mut text).unwrap();
            text
        });
        // Once the reader drains the pipe, records are taken again, and a
        // record past the announcement interval announces the count.
        let deadline = Instant::now() + Duration::from_secs(30);
        while events.out.sinks[0].unannounced() != 0 {
            assert!(Instant::now() < deadline, "never announced");
            events.emit("stopped", json!({})).unwrap();
            std::thread::sleep(Duration::from_millis(20));
        }
        let dropped = events.dropped_by_sinks();
        drop(events);
        let rows = rows(&reading.join().unwrap());
        let announced: u64 = rows
            .iter()
            .filter(|row| row["kind"] == "events_dropped")
            .map(|row| {
                assert_eq!(row["details"]["sink"], "stderr");
                row["details"]["dropped"]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
            })
            .sum();
        assert_eq!(announced, dropped);
        // Every record kept, in sequence; the gaps are the drops.
        let seqs: Vec<u64> = rows.iter().map(sequence).collect();
        assert!(seqs.windows(2).all(|pair| pair[0] < pair[1]));
        let total = *seqs.last().unwrap();
        assert_eq!(total, rows.len() as u64 + dropped);
    }

    /// 2026-12-19T21:57:45.161840Z.
    const KNOWN: u64 = 1_797_717_465_161_840;

    fn time(row: &Value) -> &str {
        row["time"]
            .as_str()
            .unwrap_or_else(|| panic!("no time: {row}"))
    }

    /// The members of a record but `time`, in their order.
    fn without_time(row: &Value) -> Vec<(String, Value)> {
        row.as_object()
            .unwrap()
            .iter()
            .filter(|(key, _)| *key != "time")
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }

    /// `2026-12-19T21:57:45.161840Z`: four-digit year, every field at its
    /// width, microseconds, UTC.
    fn well_formed(text: &str) -> bool {
        let bytes = text.as_bytes();
        bytes.len() == 27
            && bytes.iter().enumerate().all(|(index, byte)| match index {
                4 | 7 => *byte == b'-',
                10 => *byte == b'T',
                13 | 16 => *byte == b':',
                19 => *byte == b'.',
                26 => *byte == b'Z',
                _ => byte.is_ascii_digit(),
            })
    }

    /// By default every record carries `time`, read where it takes its
    /// sequence: the free-form records, those written into the buffer, the
    /// counters, the announcement of a rotation and the record after it.
    /// Ordered by `seq`, the times never decrease while the clock advances,
    /// and a set instant is written exactly.
    #[test]
    fn every_record_carries_the_wall_clock_in_sequence_order() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let previous = directory.0.join("events.jsonl.previous");
        let clock = Arc::new(AtomicU64::new(KNOWN));
        let events = Events::open_with_clock_for_test(&path, Level::Ops, &clock).unwrap();
        events.emit("starting", json!({})).unwrap();
        clock.fetch_add(1, Ordering::Relaxed);
        events
            .emit_fields("ready", |line| {
                line.object("details", |details| details.bool("single_owner", true));
            })
            .unwrap();
        // Counted at this level, then written as one `counters` record.
        events.tally("frame_queued");
        clock.fetch_add(999_999, Ordering::Relaxed);
        events.flush_tallies().unwrap();
        {
            let mut log = events.log_for_test().lock().unwrap();
            // The next record does not fit: the file rotates first.
            log.bytes = MAX_LOG - 1;
        }
        clock.store(KNOWN + 86_400_000_000, Ordering::Relaxed);
        events.emit("stopped", json!({})).unwrap();
        let current = rows(&events.filed_for_test(&path));
        let mut rows = read(&previous);
        rows.extend(current);
        let kinds: Vec<&str> = rows
            .iter()
            .map(|row| row["kind"].as_str().unwrap())
            .collect();
        assert_eq!(
            kinds,
            ["starting", "ready", "counters", "log_rotated", "stopped"]
        );
        let times: Vec<&str> = rows.iter().map(time).collect();
        assert_eq!(
            times,
            [
                "2026-12-19T21:57:45.161840Z",
                "2026-12-19T21:57:45.161841Z",
                "2026-12-19T21:57:46.161840Z",
                "2026-12-20T21:57:45.161840Z",
                "2026-12-20T21:57:45.161840Z",
            ]
        );
        assert!(times.iter().all(|text| well_formed(text)));
        let seqs: Vec<u64> = rows.iter().map(sequence).collect();
        assert!(seqs.windows(2).all(|pair| pair[0] < pair[1]), "{seqs:?}");
        // Fixed width: RFC 3339 strings of one width order as instants.
        assert!(times.windows(2).all(|pair| pair[0] <= pair[1]), "{times:?}");
    }

    /// A journal without a file takes the sequence and the time together:
    /// records emitted from several threads, ordered by `seq`, never go
    /// back in time while the clock advances; the test clock also requires
    /// to be read inside the sequence's section.
    #[test]
    fn without_a_file_the_sequence_and_the_time_are_taken_together() {
        let (mut reader, writer) = io::pipe().unwrap();
        let sink = Sink::to_writer("stderr", Box::new(writer)).unwrap();
        let clock = Arc::new(AtomicU64::new(KNOWN));
        let events = Events::from_outputs(None, vec![sink], Level::Audit, Clock::Ticking(clock));
        let reading = std::thread::spawn(move || {
            let mut text = String::new();
            reader.read_to_string(&mut text).unwrap();
            text
        });
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let events = events.clone();
                std::thread::spawn(move || {
                    for _ in 0..200 {
                        events.emit("frame_queued", json!({})).unwrap();
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        drop(events);
        let mut rows = rows(&reading.join().unwrap());
        assert_eq!(rows.len(), 800);
        rows.sort_by_key(sequence);
        let times: Vec<&str> = rows.iter().map(time).collect();
        assert!(times.iter().all(|text| well_formed(text)));
        let inverted = times.windows(2).filter(|pair| pair[0] > pair[1]).count();
        assert_eq!(inverted, 0, "a later sequence has an earlier time");
        // One read of the clock per record, at its own sequence: the
        // record of sequence i + 1 has the i-th tick.
        for (index, row) in rows.iter().enumerate() {
            let expected = (index as u64 + 1, written_time(KNOWN + index as u64));
            assert_eq!((sequence(row), time(row).to_owned()), expected);
        }
    }

    /// Without the clock and without a file, records emitted from eight
    /// threads take every sequence number once.
    #[test]
    fn without_the_clock_the_sequence_is_dense_and_unique_across_threads() {
        let (mut reader, writer) = io::pipe().unwrap();
        let sink = Sink::to_writer("stderr", Box::new(writer)).unwrap();
        let events = Events::from_outputs(None, vec![sink], Level::Audit, Clock::Off);
        let reading = std::thread::spawn(move || {
            let mut text = String::new();
            reader.read_to_string(&mut text).unwrap();
            text
        });
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let events = events.clone();
                std::thread::spawn(move || {
                    for _ in 0..200 {
                        events.emit("frame_queued", json!({})).unwrap();
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        drop(events);
        let rows = rows(&reading.join().unwrap());
        assert!(rows.iter().all(|row| row.get("time").is_none()));
        let mut seqs: Vec<u64> = rows.iter().map(sequence).collect();
        seqs.sort_unstable();
        assert_eq!(seqs, (1..=1_600).collect::<Vec<u64>>());
    }

    /// After a sync of the file fails once its bytes are written (a
    /// rotation's marker, or a barrier), what the file holds is not known:
    /// no sequence number is written twice to the file nor offered twice
    /// to another destination, the file is written no more, the other
    /// destination keeps receiving, and the journal reports its loss.
    #[test]
    fn a_failed_sync_never_writes_a_sequence_number_twice() {
        for rotation in [true, false] {
            let directory = Directory::new();
            let path = directory.0.join("events.jsonl");
            let previous = directory.0.join("events.jsonl.previous");
            let (mut reader, writer) = io::pipe().unwrap();
            let sink = Sink::to_writer("stdout", Box::new(writer)).unwrap();
            let file = Events::open_file(&path, MAX_LOG).unwrap();
            let events = Events::from_outputs(Some(file), vec![sink], Level::Audit, Clock::Off);
            events.emit("starting", json!({})).unwrap();
            if rotation {
                events.log_for_test().lock().unwrap().bytes = MAX_LOG - 1;
            }
            events.fail_next_sync_for_test();
            let failing = if rotation { "stopped" } else { "barrier_hit" };
            assert!(events.emit(failing, json!({})).is_err(), "{failing}");
            // The same size again, then a smaller record: neither is
            // written to the file, whose content is no longer known.
            let again = events.emit(failing, json!({}));
            let smaller = events.emit("frame_queued", json!({}));
            assert!(events.lost_records());
            drop(events);
            let mut text = String::new();
            reader.read_to_string(&mut text).unwrap();
            let mut written = if previous.exists() {
                read(&previous)
            } else {
                Vec::new()
            };
            written.extend(read(&path));
            let mut filed: Vec<u64> = written.iter().map(sequence).collect();
            filed.sort_unstable();
            let unique: std::collections::BTreeSet<u64> = filed.iter().copied().collect();
            assert_eq!(
                unique.len(),
                filed.len(),
                "rotation {rotation}: file {filed:?}"
            );
            let sunk: Vec<u64> = rows(&text).iter().map(sequence).collect();
            assert!(
                sunk.windows(2).all(|pair| pair[0] < pair[1]),
                "rotation {rotation}: sink {sunk:?}"
            );
            // The records after the failure reach the other destination,
            // past every number the file may hold.
            let last_filed = *filed.last().unwrap();
            let sunk_rows = rows(&text);
            let after: Vec<&Value> = sunk_rows
                .iter()
                .filter(|row| sequence(row) > last_filed)
                .collect();
            assert_eq!(after.len(), 2, "rotation {rotation}: {text}");
            assert_eq!(after[1]["kind"], "frame_queued");
            assert!(again.is_err() && smaller.is_err());
        }
    }

    /// The `time` member does not count against a record's budget: a line
    /// of exactly the budget without it is written whole with and without
    /// it, and one byte more is cut in both, so `log_timestamp` shortens no
    /// record.
    #[test]
    fn the_time_member_does_not_count_against_the_record_budget() {
        let pid = std::process::id();
        let padded = |length: usize| json!({"details":{"pad":"x".repeat(length)}});
        let line = |length: usize, time: Option<u64>| {
            let fields = padded(length);
            let map = fields.as_object().unwrap().clone();
            let mut bytes = Vec::new();
            event_bytes(&mut bytes, 7, time, "starting", pid, &|line| {
                line.members(&map).unwrap();
            });
            let record: Value = serde_json::from_slice(&bytes).unwrap();
            (record["details"].get("shortened").is_none(), bytes.len())
        };
        let (_, untimed) = line(0, None);
        let (_, timed) = line(0, Some(KNOWN));
        assert_eq!(timed - untimed, TIME_MEMBER);
        let exact = MAX_RECORD - untimed;
        assert_eq!(line(exact, None), (true, MAX_RECORD));
        assert_eq!(line(exact, Some(KNOWN)), (true, MAX_TIMED_RECORD));
        assert!(!line(exact + 1, None).0);
        assert!(!line(exact + 1, Some(KNOWN)).0);
    }

    /// At the stop, every drop not announced is announced, even within
    /// the interval that limits announcements while the journal runs.
    #[test]
    fn at_the_stop_every_drop_not_announced_is_announced() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let events = Events::open_with_sink_for_test(&path, Box::new(io::sink())).unwrap();
        events.owe_drops_at_for_test("frame_queued", 2);
        events.emit("frame_queued", json!({})).unwrap();
        events.owe_drops_at_for_test("frame_queued", 3);
        events.emit("frame_queued", json!({})).unwrap();
        events.announce_owed_drops();
        let announced: u64 = read(&path)
            .iter()
            .filter(|row| row["kind"] == "events_dropped")
            .map(|row| {
                row["details"]["dropped"]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
            })
            .sum();
        assert_eq!(announced, 5);
    }

    /// `micros` as a record writes it, without its quotes.
    fn written_time(micros: u64) -> String {
        let mut out = Vec::new();
        wall_time::write_rfc3339(&mut out, micros);
        String::from_utf8(out[1..out.len() - 1].to_vec()).unwrap()
    }

    /// A rotation with a file and another destination: the marker and the
    /// record after it reach both, with the same sequence numbers and the
    /// time of the record that caused the rotation.
    #[test]
    fn a_rotation_marker_reaches_every_destination() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let previous = directory.0.join("events.jsonl.previous");
        let (mut reader, writer) = io::pipe().unwrap();
        let sink = Sink::to_writer("stdout", Box::new(writer)).unwrap();
        let clock = Arc::new(AtomicU64::new(KNOWN));
        let file = Events::open_file(&path, MAX_LOG).unwrap();
        let events = Events::from_outputs(
            Some(file),
            vec![sink],
            Level::Audit,
            Clock::Set(clock.clone()),
        );
        events.emit("starting", json!({})).unwrap();
        events.log_for_test().lock().unwrap().bytes = MAX_LOG - 1;
        clock.fetch_add(5, Ordering::Relaxed);
        events.emit("stopped", json!({})).unwrap();
        drop(events);
        let mut text = String::new();
        reader.read_to_string(&mut text).unwrap();
        let mut files = std::fs::read(&previous).unwrap();
        files.extend(std::fs::read(&path).unwrap());
        let sunk = rows(&text);
        let seqs: Vec<u64> = sunk.iter().map(sequence).collect();
        assert_eq!(seqs, [1, 2, 3], "{text}");
        assert_eq!(sunk[1]["kind"], "log_rotated");
        assert_eq!(time(&sunk[1]), "2026-12-19T21:57:45.161845Z");
        assert_eq!(time(&sunk[1]), time(&sunk[2]));
        assert_eq!(
            String::from_utf8(files).unwrap(),
            text,
            "the file and the sink differ"
        );
    }

    /// The wall clock may step back: a record then has a later sequence
    /// and an earlier time, as the clock read it, with a file or without.
    #[test]
    fn a_clock_stepping_back_gives_the_later_record_an_earlier_time() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let clock = Arc::new(AtomicU64::new(KNOWN));
        let events = Events::open_with_clock_for_test(&path, Level::Audit, &clock).unwrap();
        let (mut reader, writer) = io::pipe().unwrap();
        let sink = Sink::to_writer("stderr", Box::new(writer)).unwrap();
        let unfiled =
            Events::from_outputs(None, vec![sink], Level::Audit, Clock::Set(clock.clone()));
        for journal in [&events, &unfiled] {
            clock.store(KNOWN, Ordering::Relaxed);
            journal.emit("starting", json!({})).unwrap();
            clock.store(KNOWN - 1_000_000, Ordering::Relaxed);
            journal.emit("stopped", json!({})).unwrap();
        }
        drop(unfiled);
        let mut text = String::new();
        reader.read_to_string(&mut text).unwrap();
        for rows in [read(&path), rows(&text)] {
            let pairs: Vec<(u64, &str)> =
                rows.iter().map(|row| (sequence(row), time(row))).collect();
            assert_eq!(
                pairs,
                [
                    (1, "2026-12-19T21:57:45.161840Z"),
                    (2, "2026-12-19T21:57:44.161840Z")
                ]
            );
        }
    }

    /// Every destination receives the same record, its time included.
    #[test]
    fn a_sink_receives_the_time_the_file_receives() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let (reader, writer) = io::pipe().unwrap();
        let sink = Sink::to_writer("stderr", Box::new(writer)).unwrap();
        let clock = Arc::new(AtomicU64::new(KNOWN));
        let file = Events::open_file(&path, MAX_LOG).unwrap();
        let events = Events::from_outputs(
            Some(file),
            vec![sink],
            Level::Audit,
            Clock::Set(clock.clone()),
        );
        events.emit("starting", json!({})).unwrap();
        clock.fetch_add(5, Ordering::Relaxed);
        events.emit("stopped", json!({})).unwrap();
        drop(events);
        let mut text = String::new();
        let mut reader = reader;
        reader.read_to_string(&mut text).unwrap();
        assert_eq!(text.into_bytes(), std::fs::read(&path).unwrap());
        let times: Vec<String> = read(&path).iter().map(|row| time(row).to_owned()).collect();
        assert_eq!(
            times,
            ["2026-12-19T21:57:45.161840Z", "2026-12-19T21:57:45.161845Z"]
        );
    }

    /// `log_timestamp false`: no record carries `time`, and each line is
    /// the line this version wrote before records carried it.
    #[test]
    fn without_timestamps_a_line_is_the_line_without_time() {
        let directory = Directory::new();
        let path = directory.0.join("events.jsonl");
        let journal = Journal {
            file: Some(path.clone()),
            timestamps: false,
            ..Journal::default()
        };
        let events = Events::start(&journal, Level::Audit).unwrap();
        events.emit("starting", json!({})).unwrap();
        events
            .emit("ready", json!({"details":{"single_owner":true},"tls":"x"}))
            .unwrap();
        drop(events);
        let pid = std::process::id();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            format!(
                "{{\"format\":\"mqttiumd.product-event\",\"kind\":\"starting\",\"pid\":{pid},\"schema_version\":1,\"seq\":\"1\"}}\n\
                 {{\"details\":{{\"single_owner\":true}},\"format\":\"mqttiumd.product-event\",\"kind\":\"ready\",\"pid\":{pid},\"schema_version\":1,\"seq\":\"2\",\"tls\":\"x\"}}\n"
            )
        );
        // The same records with the clock: the same members, and `time`.
        let timed = directory.0.join("timed.jsonl");
        let clock = Arc::new(AtomicU64::new(KNOWN));
        let events = Events::open_with_clock_for_test(&timed, Level::Audit, &clock).unwrap();
        events.emit("starting", json!({})).unwrap();
        events
            .emit("ready", json!({"details":{"single_owner":true},"tls":"x"}))
            .unwrap();
        let (bare, timed) = (read(&path), read(&timed));
        for (bare, timed) in bare.iter().zip(&timed) {
            assert_eq!(bare.get("time"), None);
            assert_eq!(without_time(timed), without_time(bare));
            assert_eq!(time(timed), "2026-12-19T21:57:45.161840Z");
        }
    }
}

/// Loom harnesses of the counters summary (ADR 0072). The coordinator
/// follows `Runtime::counters_at`: its pass owes the summary when it finds
/// `dirty` raised; a summary owed is due at once (time is not modelled),
/// its drain takes the counts, and it is owed again if `dirty` is still
/// raised; with nothing owed it waits with no bound. A Loom condvar wait
/// never times out: a count left with neither a signal nor a summary owed
/// is a deadlock, which Loom reports. The coordinator ends only when every
/// count was written once, under its own kind, before it joins the
/// producers. Loom models two fast counters (`FAST_SLOTS`). The hand-off
/// harnesses bound the preemptions of a schedule (`PREEMPTIONS`).
#[cfg(all(loom, test))]
mod loom_tests {
    use super::*;
    use crate::loom_model::model;
    use crate::wake::loom_tests::lost_signal;

    /// The two fast kinds Loom models (`FAST_SLOTS`).
    const FAST: [&str; 2] = [FAST_TALLIES[0], FAST_TALLIES[1]];
    /// A kind neither fast nor written at `Level::Ops`: the map counts it.
    const SLOW: &str = "counted_in_the_map";

    /// A journal at `Level::Ops` whose records go nowhere, with the
    /// coordinator's signal and the planted omission, if any.
    fn journal(wake: &Wake, planted: u8) -> Events {
        let log = Log::new(Segment::nowhere(), MAX_LOG);
        let events = Events::from_outputs(Some(log), Vec::new(), Level::Ops, Clock::Off);
        events.tallies.planted.store(planted, Ordering::Relaxed);
        events.notify(wake);
        events
    }

    /// The preemptions a hand-off schedule may take. Three threads, two
    /// of them signalling through the `Wake`'s lock and condvar, do not
    /// finish an unbounded search in the suite's time; every planted
    /// omission is found within this bound.
    const PREEMPTIONS: usize = 5;

    /// `model` with at most `PREEMPTIONS` preemptions per schedule.
    fn bounded_model<F>(f: F)
    where
        F: Fn() + Sync + Send + 'static,
    {
        let mut builder = loom::model::Builder::new();
        builder.max_permutations = None;
        builder.max_duration = None;
        builder.preemption_bound = Some(PREEMPTIONS);
        builder.checkpoint_file = None;
        builder.checkpoint_interval = 20_000;
        builder.max_branches = 1_000;
        builder.check(f);
    }

    /// The coordinator from a pass that owes the summary (`owed`), until
    /// it has written exactly one count of each kind of `expected`.
    fn coordinator(events: &Events, wake: &Wake, mut owed: bool, expected: &[&str]) {
        let mut written = BTreeMap::<String, u64>::new();
        loop {
            owed = owed || events.tallies_dirty();
            if owed {
                for (kind, count) in events.tallies.drain().unwrap() {
                    let total = written.entry(kind).or_insert(0);
                    *total += count;
                }
                owed = events.tallies_dirty();
            }
            for (kind, count) in &written {
                assert!(
                    *count == 1 && expected.contains(&kind.as_str()),
                    "{count} of {kind} written"
                );
            }
            if written.len() == expected.len() {
                return;
            }
            if !owed {
                wake.wait_for(None);
            }
        }
    }

    /// A count already made (`made`) owes a summary, and a signal is
    /// pending that the coordinator consumes only after its first drain; two producers, each the first of its kind, count once
    /// while that summary is due. Every count is written under its kind
    /// before the producers are joined.
    fn handoff(
        planted: u8,
        made: fn(&Events),
        first: fn(&Events),
        second: fn(&Events),
        kinds: [&'static str; 3],
    ) {
        bounded_model(move || {
            let wake = Wake::new();
            let events = journal(&wake, planted);
            made(&events);
            // Its signal is pending (raised again here for the planted
            // omissions that raise none).
            wake.wake();
            let producers = [first, second].map(|produce| {
                let events = events.clone();
                loom::thread::spawn(move || produce(&events))
            });
            coordinator(&events, &wake, true, &kinds);
            for producer in producers {
                producer.join().unwrap();
            }
            assert!(events.tallies.drain().unwrap().is_empty());
        });
    }

    fn fast_0(events: &Events) {
        events.tally(FAST[0]);
    }

    fn fast_1(events: &Events) {
        events.tally(FAST[1]);
    }

    fn slow(events: &Events) {
        events.tally(SLOW);
    }

    fn two_counters(planted: u8) {
        handoff(planted, slow, fast_0, fast_1, [SLOW, FAST[0], FAST[1]]);
    }

    /// Two fast counters, each taken from zero by its own producer, race
    /// a due summary (of a count of the map) and its stale signal.
    #[test]
    fn loom_counters_two_counters_race_a_due_summary() {
        two_counters(0);
    }

    /// A fast counter and the map race a due summary (of the other fast
    /// counter) and its stale signal.
    #[test]
    fn loom_counters_a_counter_and_the_map_race_a_due_summary() {
        handoff(0, fast_1, fast_0, slow, [FAST[1], FAST[0], SLOW]);
    }

    /// `emit_with` alone, twice, against the coordinator: its fields are
    /// never built at `Level::Ops`, and both counts are written.
    #[test]
    fn loom_counters_emit_with_is_the_only_producer() {
        model(|| {
            let wake = Wake::new();
            let events = journal(&wake, 0);
            let producer = {
                let events = events.clone();
                loom::thread::spawn(move || {
                    for _ in 0..2 {
                        events
                            .emit_with(FAST[0], || unreachable!("fields built at Level::Ops"))
                            .unwrap();
                    }
                })
            };
            let (mut owed, mut written) = (false, 0);
            while written < 2 {
                owed = owed || events.tallies_dirty();
                if owed {
                    written += events.tallies.drain().unwrap().values().sum::<u64>();
                    owed = events.tallies_dirty();
                }
                assert!(written <= 2, "a count written twice");
                if !owed && written < 2 {
                    wake.wait_for(None);
                }
            }
            producer.join().unwrap();
            assert!(events.tallies.drain().unwrap().is_empty());
        });
    }

    /// The announcement raises `dirty` and signals nobody.
    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_counters_no_signal_mutant_fails() {
        lost_signal(
            "events::loom_tests::loom_counters_no_signal_mutant_fails",
            || {
                two_counters(PLANTED_NO_SIGNAL);
            },
        );
    }

    /// The drain clears `dirty` after its takes: a count after the take of
    /// its counter reads `dirty` still raised and signals nobody.
    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_counters_late_clear_mutant_fails() {
        lost_signal(
            "events::loom_tests::loom_counters_late_clear_mutant_fails",
            || {
                two_counters(PLANTED_LATE_CLEAR);
            },
        );
    }

    /// The drain takes the first fast counter it finds counted: the other,
    /// already announced, is left with `dirty` cleared and no signal.
    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_counters_first_counter_only_mutant_fails() {
        lost_signal(
            "events::loom_tests::loom_counters_first_counter_only_mutant_fails",
            || {
                two_counters(PLANTED_FIRST_COUNTER_ONLY);
            },
        );
    }
}
