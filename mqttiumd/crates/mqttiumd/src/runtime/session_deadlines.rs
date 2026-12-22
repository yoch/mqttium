//! The coordinator's deadlines of its detached sessions, waited for at
//! their instants.
//!
//! A detached session with a finite Session Expiry Interval holds an
//! expiry timer (`Runtime::expiry_timers`) whose deadline is a logical
//! instant of the session clock. A min-heap orders the deadlines; an entry
//! is live while its session's timer still holds that deadline and has
//! not queued its expiry. Each change of a timer prunes the entries that
//! are no longer live from the top of the heap, so that the earliest entry
//! is always a deadline still owed: the wait after a pass ends there, and
//! `Runtime::expire_sessions` takes the due ones earliest first.
//!
//! The session clock is `CLOCK_BOOTTIME`, which advances while the system
//! is suspended; the coordinator's waits run on the monotonic clock, which
//! does not. The wait projects the earliest deadline on the monotonic
//! clock, and when the clock reads `CLOCK_BOOTTIME`, a timer of that clock
//! (`BootTimer`, a `timerfd`) is armed at the same deadline as well: after
//! a resume it is due at once, and a reactor task signals the
//! coordinator. It is armed again only when the earliest deadline changes.
//! An injected clock touches no host timer: the projection alone drives
//! the wait. A clock that reads `CLOCK_BOOTTIME` without a timer armed
//! at the earliest deadline (none could be created or armed, or the
//! reading that converts the deadline failed, or its task ended) is in
//! the fallback (`SessionDeadlines::fallback`): the coordinator's wait is
//! then bounded by a re-check interval while a deadline is owed, so that a
//! deadline a suspend brought forward is still served.
//!
//! The same timer is armed at the earliest expiry of a row of a work page
//! parked for the payload cache (`Runtime::arm_parked_page_expiry`), a
//! reading of the session clock, when it comes first: one timer for the
//! earlier of both, so that a page waiting for its row's expiry is taken
//! up after a suspend too, with no detached session.
use super::{ExpiryTimer, SessionId};
use crate::net::ReactorScratch;
use crate::net::reactor::{Driven, Link, Reactors, Turn};
use crate::session_time::{SessionClock, logical_now};
use crate::wake::Wake;
use mqttiumd_store_api::{SessionClockAnchor, SessionClockReading};
use nix::errno::Errno;
use nix::sys::time::TimeSpec;
use nix::sys::timerfd::{ClockId, Expiration, TimerFd, TimerFlags, TimerSetTimeFlags};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::os::fd::{AsFd, AsRawFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// The age of the last durable clock checkpoint at which the next one is
/// requested, while a finite session deadline is held (`>=`).
pub(super) const CHECKPOINT_PERIOD: Duration = Duration::from_secs(30);
/// The age past which a checkpoint not yet recorded is reported late
/// (`>`, strict).
pub(super) const CHECKPOINT_LATE: Duration = Duration::from_secs(31);

/// The boot-time instant, in session clock ticks, at which a session due
/// at the logical instant `due` expires, from a reading of the clock under
/// `anchor`. The due instant is compared with the current logical instant
/// before any subtraction: a deadline restored from the store can precede
/// the anchor, and one already passed is due at the reading itself.
/// `None` when the reading is not of the anchor's domain or the instant is
/// not representable.
pub(super) fn boot_target(
    due: u64,
    anchor: SessionClockAnchor,
    reading: SessionClockReading,
) -> Option<u64> {
    let logical = logical_now(anchor, reading).ok()?;
    if due <= logical {
        return Some(reading.tick);
    }
    reading.tick.checked_add(due - logical)
}

/// Whether the expiry on `clock` is owed a boot-time timer: the clock
/// reads `CLOCK_BOOTTIME`, and (tests) the coordinator's clock is the
/// host's, not one a test froze and moves by hand, whose replays no host
/// timer may perturb.
fn boot_timed(clock: &dyn SessionClock) -> bool {
    #[cfg(test)]
    if crate::mono::frozen() {
        return false;
    }
    clock.reads_boottime()
}

/// Whether the heap entry `(due, session)` is still a deadline owed.
#[inline]
fn live(timers: &BTreeMap<SessionId, ExpiryTimer>, due: u64, session: SessionId) -> bool {
    timers
        .get(&session)
        .is_some_and(|timer| !timer.queued && timer.detached.deadline == Some(due))
}

/// The expiry deadlines of the detached sessions, earliest first, and
/// the state of the durable clock checkpoint's submission (module
/// documentation).
#[derive(Default)]
pub(super) struct SessionDeadlines {
    heap: BinaryHeap<Reverse<(u64, SessionId)>>,
    /// The checkpoint request the last pass offered was refused for want
    /// of room in the writer's control lane: its submission waits for the
    /// lane's space signal, not for an instant. Cleared by each pass.
    pub(super) checkpoint_refused: bool,
    /// The earliest expiry of an unclaimed row of a parked page, on the
    /// session clock, in the domain the owner last judged.
    page: Option<SessionClockReading>,
    boot: Boot,
    /// The fallback the journal last reported (`fallback_changed`).
    reported: Option<Fallback>,
}

/// What the boot-time timer is armed for: the earliest session deadline,
/// a logical instant, and the earliest expiry of a parked page's row.
type Owed = (Option<u64>, Option<SessionClockReading>);

/// The boot-time tick at which the earlier of `owed` falls due, from a
/// reading of the clock under `anchor`: a row's expiry of another domain
/// than the reading's is due at the reading (the change of domain is what
/// takes the page up). `None` when the session deadline does not convert
/// (`boot_target`) or nothing is owed.
fn boot_tick(owed: Owed, anchor: SessionClockAnchor, reading: SessionClockReading) -> Option<u64> {
    let session = match owed.0 {
        Some(due) => Some(boot_target(due, anchor, reading)?),
        None => None,
    };
    let page = owed.1.map(|page| {
        if page.domain == reading.domain {
            page.tick
        } else {
            reading.tick
        }
    });
    session.into_iter().chain(page).min()
}

/// The boot-time timer of the coordinator.
#[derive(Default)]
enum Boot {
    /// Not needed yet: no deadline was held since the start.
    #[default]
    Unopened,
    Open(BootTimer),
    /// The clock is not `CLOCK_BOOTTIME`, or its timer could not be
    /// created.
    Unavailable,
    /// An open timer given up: its task ended or its arm failed (the
    /// cause), or the run retired it at its end
    /// (`SessionDeadlines::retire_boot_timer`). The descriptor is released
    /// when its task ends, at its loop's next turn, and the flag says when
    /// the descriptor is closed (`SessionDeadlines::boot_timer_released`).
    Closed(std::sync::Weak<TimerShared>, Arc<AtomicBool>, Fallback),
}

/// Why a deadline owed on a clock that a suspend advances has no live
/// boot-time timer armed at it: the coordinator's wait is then bounded by
/// a re-check interval (`SessionDeadlines::fallback`), and the journal
/// says so (`session_timer_fallback`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fallback {
    /// The timer could not be created.
    Unavailable,
    /// Its task ended: nothing reads its expirations.
    Ended,
    /// Its arm failed.
    ArmFailed,
    /// It is open, but not armed at what is owed now: the reading that
    /// converts the deadline failed or did not convert, or no pass has
    /// armed it yet.
    Unarmed,
    /// Retired at the end of the run.
    Retired,
}

impl Fallback {
    /// The name of the cause in the journal.
    pub(super) fn code(self) -> &'static str {
        match self {
            Self::Unavailable => "timer_unavailable",
            Self::Ended => "timer_ended",
            Self::ArmFailed => "arm_failed",
            Self::Unarmed => "not_armed",
            Self::Retired => "timer_retired",
        }
    }
}

impl SessionDeadlines {
    /// The deadlines of the timers recovered at start-up.
    pub(super) fn restored(timers: &BTreeMap<SessionId, ExpiryTimer>) -> Self {
        let mut deadlines = Self::default();
        for (session, timer) in timers {
            if let Some(due) = timer.detached.deadline.filter(|_| !timer.queued) {
                deadlines.heap.push(Reverse((due, *session)));
            }
        }
        deadlines
    }

    /// Holds the deadline `due` of `session`, whose timer `timers` now
    /// holds; the entry of a deadline it replaced is no longer live.
    pub(super) fn arm(
        &mut self,
        session: SessionId,
        due: u64,
        timers: &BTreeMap<SessionId, ExpiryTimer>,
    ) {
        #[cfg(test)]
        if PLANTED.with(std::cell::Cell::get) == Planted::NoArm {
            return;
        }
        self.heap.push(Reverse((due, session)));
        self.prune(timers);
    }

    /// Drops the entries no longer live from the top of the heap, so that
    /// the earliest entry is a deadline owed; the others once they
    /// outnumber the timers.
    pub(super) fn prune(&mut self, timers: &BTreeMap<SessionId, ExpiryTimer>) {
        #[cfg(test)]
        if PLANTED.with(std::cell::Cell::get) == Planted::NoPrune {
            return;
        }
        while let Some(&Reverse((due, session))) = self.heap.peek() {
            if live(timers, due, session) {
                break;
            }
            self.heap.pop();
        }
        if self.heap.len() > 2 * timers.len() + 64 {
            super::note_end_visited(self.heap.len());
            self.heap
                .retain(|Reverse((due, session))| live(timers, *due, *session));
        }
    }

    /// Holds the earliest expiry of a parked page's row, or none.
    pub(super) fn set_page_expiry(&mut self, page: Option<SessionClockReading>) {
        self.page = page;
    }

    /// The earliest expiry of a parked page's row held.
    #[inline]
    pub(super) fn page_expiry(&self) -> Option<SessionClockReading> {
        self.page
    }

    /// Whether `settle` and `fallback_changed` have nothing to do: no
    /// deadline or page expiry owed, no timer ever opened and no fallback
    /// reported (what `settle` returns at first in that state, and what
    /// `fallback_changed` finds unchanged).
    #[inline]
    pub(super) fn at_rest(&self) -> bool {
        self.heap.is_empty()
            && self.page.is_none()
            && matches!(self.boot, Boot::Unopened)
            && self.reported.is_none()
    }

    /// What the boot-time timer is owed now.
    #[inline]
    fn owed(&self) -> Owed {
        (self.earliest(), self.page)
    }

    /// The earliest deadline owed, a logical instant.
    #[inline]
    pub(super) fn earliest(&self) -> Option<u64> {
        self.heap.peek().map(|Reverse((due, _))| *due)
    }

    /// The session whose deadline is the earliest owed, if it is due at
    /// the logical instant `now`. `taken` removes it.
    pub(super) fn due(
        &mut self,
        now: u64,
        timers: &BTreeMap<SessionId, ExpiryTimer>,
    ) -> Option<SessionId> {
        self.prune(timers);
        self.heap
            .peek()
            .filter(|Reverse((due, _))| *due <= now)
            .map(|Reverse((_, session))| *session)
    }

    /// Removes the earliest entry, whose expiry was queued.
    pub(super) fn taken(&mut self) {
        self.heap.pop();
    }

    /// Arms the boot-time timer at the earliest deadline or parked page's
    /// expiry, if either changed since it was last armed, or disarms it
    /// when none is owed. Opens the timer on the process's reactors the
    /// first time one is held on a clock that reads `CLOCK_BOOTTIME`;
    /// `wake` is signalled when it fires.
    pub(super) fn settle(
        &mut self,
        clock: &dyn SessionClock,
        anchor: SessionClockAnchor,
        wake: &Wake,
    ) {
        let owed = self.owed();
        if let Boot::Open(timer) = &self.boot
            && timer.armed == Some(owed)
            && !timer.shared.ended.load(Ordering::Acquire)
        {
            return;
        }
        if matches!(self.boot, Boot::Unopened) {
            if owed == (None, None) {
                return;
            }
            self.boot = if boot_timed(clock)
                && let Ok(pool) = Reactors::shared()
            {
                BootTimer::open(pool, wake)
            } else {
                Boot::Unavailable
            };
        }
        let Boot::Open(timer) = &mut self.boot else {
            return;
        };
        if timer.shared.ended.load(Ordering::Acquire) {
            self.close_boot_timer(Fallback::Ended);
            return;
        }
        if timer.armed == Some(owed) {
            return;
        }
        let target = if owed == (None, None) {
            None
        } else {
            // Never a disarm while a deadline is owed: a reading that fails
            // or does not convert leaves the timer's earlier arm, and the
            // earliest deadline unarmed until a pass arms it (`fallback`).
            // An unreadable clock is reported by the next pass, which reads
            // it for the expiry.
            let reading = clock.read().ok();
            #[cfg(test)]
            let reading =
                reading.filter(|_| PLANTED.with(std::cell::Cell::get) != Planted::Unconverted);
            let Some(tick) = reading.and_then(|reading| boot_tick(owed, anchor, reading)) else {
                timer.armed = None;
                return;
            };
            Some(tick)
        };
        #[cfg(test)]
        let planted = PLANTED.with(std::cell::Cell::get) == Planted::ArmFails;
        #[cfg(not(test))]
        let planted = false;
        let armed = if planted {
            Err(Errno::EINVAL)
        } else {
            timer.arm(target)
        };
        match armed {
            Ok(()) => timer.armed = Some(owed),
            Err(_) => self.close_boot_timer(Fallback::ArmFailed),
        }
    }

    /// Gives up the open boot-time timer for `cause`: its task ends at its
    /// loop's next turn, which releases the descriptor.
    fn close_boot_timer(&mut self, cause: Fallback) {
        if let Boot::Open(timer) = &self.boot {
            self.boot = Boot::Closed(
                Arc::downgrade(&timer.shared),
                timer.shared.closed_fd.0.clone(),
                cause,
            );
        }
    }

    /// Why what is owed waits in the fallback, if it does: a session
    /// deadline or a parked page's expiry is owed on a clock that reads
    /// `CLOCK_BOOTTIME`, and no live boot-time timer is armed at the
    /// earliest of them, so that a suspend would bring it forward with
    /// nothing to signal the coordinator. Evaluated after `settle`, which
    /// arms the timer when it can.
    pub(super) fn fallback(&self, clock: &dyn SessionClock) -> Option<Fallback> {
        let owed = self.owed();
        if owed == (None, None) || !boot_timed(clock) {
            return None;
        }
        match &self.boot {
            Boot::Open(timer) if timer.shared.ended.load(Ordering::Acquire) => {
                Some(Fallback::Ended)
            }
            Boot::Open(timer) if timer.armed == Some(owed) => None,
            Boot::Open(_) | Boot::Unopened => Some(Fallback::Unarmed),
            Boot::Unavailable => Some(Fallback::Unavailable),
            Boot::Closed(_, _, cause) => Some(*cause),
        }
    }

    /// Retires the boot-time timer at the end of the run: no deadline is
    /// waited for any more, and its task ends at its loop's next turn,
    /// which releases the timer (`boot_timer_released`).
    pub(super) fn retire_boot_timer(&mut self) {
        match &self.boot {
            Boot::Open(_) => self.close_boot_timer(Fallback::Retired),
            Boot::Closed(shared, closed, _) => {
                self.boot = Boot::Closed(shared.clone(), closed.clone(), Fallback::Retired);
            }
            Boot::Unopened | Boot::Unavailable => {}
        }
    }

    /// The fallback now, when it is not the one last reported: entered,
    /// left (`Some(None)`) or for another cause.
    pub(super) fn fallback_changed(
        &mut self,
        clock: &dyn SessionClock,
    ) -> Option<Option<Fallback>> {
        let now = self.fallback(clock);
        (now != self.reported).then(|| {
            self.reported = now;
            now
        })
    }

    /// Whether no boot-time timer is held any more: none was opened, or
    /// the task of the one given up or retired ended and its descriptor
    /// is closed. The last holder's drop closes the descriptor after the
    /// count of holders has reached zero: the flag that drop sets once it
    /// is closed says so, the count does not.
    pub(super) fn boot_timer_released(&self) -> bool {
        match &self.boot {
            Boot::Open(_) => false,
            Boot::Closed(_, closed, _) => closed.load(Ordering::Acquire),
            Boot::Unopened | Boot::Unavailable => true,
        }
    }

    /// Whether a deadline or a parked page's expiry owed waits in the
    /// fallback (`fallback`, tests).
    #[cfg(test)]
    pub(super) fn needs_tick(&self, clock: &dyn SessionClock) -> bool {
        self.fallback(clock).is_some()
    }

    /// A hold on the boot-time timer's descriptor, open or given up, as
    /// its task's: the descriptor is not released while it lives (tests).
    #[cfg(test)]
    pub(super) fn hold_boot_timer(&self) -> Box<dyn std::any::Any + Send> {
        match &self.boot {
            Boot::Open(timer) => Box::new(timer.shared.clone()),
            Boot::Closed(shared, _, _) => Box::new(shared.upgrade().expect("a timer held")),
            Boot::Unopened | Boot::Unavailable => panic!("no boot-time timer"),
        }
    }

    /// Pauses the drop of the boot-time timer's last holder, once the count
    /// of holders is zero and before its descriptor is closed (tests).
    #[cfg(test)]
    pub(super) fn pause_boot_timer_drop(&self) -> Arc<DropPause> {
        let shared = match &self.boot {
            Boot::Open(timer) => timer.shared.clone(),
            Boot::Closed(shared, _, _) => shared.upgrade().expect("a timer held"),
            Boot::Unopened | Boot::Unavailable => panic!("no boot-time timer"),
        };
        let pause = Arc::new(DropPause::default());
        *shared.drop_pause.lock().unwrap() = Some(pause.clone());
        pause
    }

    /// Ends the task of the open boot-time timer as if it failed: it ends
    /// at its loop's next turn and signals the coordinator, and the timer
    /// stays open, its task ended (tests).
    #[cfg(test)]
    pub(super) fn end_boot_timer_task(&self) {
        let Boot::Open(timer) = &self.boot else {
            panic!("no boot-time timer")
        };
        timer.shared.failed.store(true, Ordering::SeqCst);
        timer.link.notify();
    }

    /// Opens the boot-time timer on `pool` (tests: a pool the test owns).
    #[cfg(test)]
    pub(super) fn open_boot_timer_on(&mut self, pool: &Reactors, wake: &Wake) {
        self.boot = BootTimer::open(pool, wake);
        assert!(matches!(self.boot, Boot::Open(_)), "a boot-time timer");
    }

    /// The time left on the boot-time timer: `None` when none is open,
    /// `Some(None)` when it is disarmed (tests).
    #[cfg(test)]
    pub(super) fn boot_timer_left(&self) -> Option<Option<Duration>> {
        let Boot::Open(timer) = &self.boot else {
            return None;
        };
        Some(timer.shared.fd.get().unwrap().map(|expiration| {
            let Expiration::OneShot(left) = expiration else {
                panic!("a one-shot timer")
            };
            Duration::new(
                u64::try_from(left.tv_sec()).unwrap(),
                u32::try_from(left.tv_nsec()).unwrap(),
            )
        }))
    }

    /// Plants the omission of the boot-time timer's signal after each
    /// expiration its task reads (tests).
    #[cfg(test)]
    pub(super) fn silence_boot_timer(&self) {
        let Boot::Open(timer) = &self.boot else {
            panic!("no boot-time timer")
        };
        timer.shared.silent.store(true, Ordering::SeqCst);
    }

    /// The expirations the boot-time timer's task read (tests).
    #[cfg(test)]
    pub(super) fn boot_timer_fired(&self) -> u64 {
        match &self.boot {
            Boot::Open(timer) => timer.shared.fired.load(Ordering::SeqCst),
            _ => 0,
        }
    }

    /// The earliest entry, `(deadline, session)` (tests).
    #[cfg(test)]
    pub(super) fn first(&self) -> Option<(u64, SessionId)> {
        self.heap.peek().map(|Reverse(entry)| *entry)
    }

    /// The oracle of the boot-time timer's arm (tests), the earliest
    /// deadline being the one a scan of every timer found. A live timer
    /// recorded as armed at it holds its boot-time target, to a
    /// millisecond, or has expired if it is due, and one recorded as
    /// disarmed holds none; a live timer not recorded at the earliest
    /// deadline leaves it to the fallback. Unchecked: that the timer's task
    /// reads the expiration and signals the coordinator.
    #[cfg(test)]
    pub(super) fn check_boot_arm(&self, clock: &dyn SessionClock, anchor: SessionClockAnchor) {
        let Boot::Open(timer) = &self.boot else {
            return;
        };
        if timer.shared.ended.load(Ordering::Acquire) {
            return;
        }
        let owed = self.owed();
        if timer.armed != Some(owed) {
            assert!(
                owed == (None, None) || self.needs_tick(clock),
                "the earliest deadline is not armed and not left to the fallback"
            );
            return;
        }
        let (Ok(before), Ok(left), Ok(after)) = (clock.read(), timer.shared.fd.get(), clock.read())
        else {
            return;
        };
        if owed == (None, None) {
            assert!(left.is_none(), "the timer is armed with no deadline owed");
            return;
        }
        let Some(target) = boot_tick(owed, anchor, before) else {
            return;
        };
        let slack = 1_000_000;
        match left {
            Some(Expiration::OneShot(left)) => {
                let left = u64::try_from(left.tv_sec()).unwrap() * 1_000_000_000
                    + u64::try_from(left.tv_nsec()).unwrap();
                assert!(
                    before.tick + left <= target + slack && target <= after.tick + left + slack,
                    "the timer is armed {left} ns from {}, the earliest deadline at {target}",
                    before.tick
                );
            }
            Some(_) => panic!("a one-shot timer"),
            None => assert!(
                target <= after.tick + slack,
                "the timer is disarmed with a deadline owed at {target}, now {}",
                after.tick
            ),
        }
    }

    /// The entries, in no order (tests).
    #[cfg(test)]
    pub(super) fn entries(&self) -> impl Iterator<Item = (u64, SessionId)> {
        self.heap.iter().map(|Reverse(entry)| *entry)
    }
}

/// A `timerfd` of `CLOCK_BOOTTIME`, armed at an absolute instant, whose
/// expiration a reactor task turns into a signal of the coordinator.
struct BootTimer {
    shared: Arc<TimerShared>,
    link: Arc<Link>,
    /// What the timer is armed for, `Some((None, None))` when disarmed;
    /// `None` while the earliest could not be armed (its reading failed
    /// or did not convert): the timer keeps its earlier arm, and the next
    /// pass tries again.
    armed: Option<Owed>,
}

struct TimerShared {
    fd: TimerFd,
    /// The coordinator dropped its timer: the task ends.
    closed: AtomicBool,
    /// The task ended: nothing reads the timer any more.
    ended: AtomicBool,
    #[cfg(test)]
    fired: std::sync::atomic::AtomicU64,
    /// Planted (tests): an expiration read signals nobody.
    #[cfg(test)]
    silent: AtomicBool,
    /// Planted (tests): the next turn of the task fails.
    #[cfg(test)]
    failed: AtomicBool,
    /// Planted (tests): the drop of the last holder waits here, the count
    /// of holders at zero and the descriptor still open, until released.
    #[cfg(test)]
    drop_pause: std::sync::Mutex<Option<Arc<DropPause>>>,
    /// Set once `fd` is closed: declared after it, it is dropped after it.
    closed_fd: ClosedFd,
}

/// Sets its flag when dropped: as the last field of `TimerShared`, once
/// the timer's descriptor, an earlier field, is closed.
struct ClosedFd(Arc<AtomicBool>);

impl Drop for ClosedFd {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Where the drop of a `TimerShared` waits (tests).
#[cfg(test)]
#[derive(Default)]
pub(super) struct DropPause {
    state: std::sync::Mutex<(bool, bool)>,
    changed: std::sync::Condvar,
}

#[cfg(test)]
impl DropPause {
    /// Whether the drop has reached the pause, waiting up to `bound`.
    pub(super) fn reached(&self, bound: Duration) -> bool {
        let state = self.state.lock().unwrap();
        let (state, _) = self
            .changed
            .wait_timeout_while(state, bound, |(reached, _)| !*reached)
            .unwrap();
        state.0
    }

    /// Lets the drop go on.
    pub(super) fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.changed.notify_all();
    }
}

#[cfg(test)]
impl Drop for TimerShared {
    fn drop(&mut self) {
        let pause = self.drop_pause.lock().unwrap().take();
        if let Some(pause) = pause {
            let mut state = pause.state.lock().unwrap();
            state.0 = true;
            pause.changed.notify_all();
            while !state.1 {
                state = pause.changed.wait(state).unwrap();
            }
        }
    }
}

impl BootTimer {
    fn open(pool: &Reactors, wake: &Wake) -> Boot {
        #[cfg(test)]
        if PLANTED.with(std::cell::Cell::get) == Planted::OpenFails {
            return Boot::Unavailable;
        }
        let Ok(fd) = TimerFd::new(
            ClockId::CLOCK_BOOTTIME,
            TimerFlags::TFD_NONBLOCK | TimerFlags::TFD_CLOEXEC,
        ) else {
            return Boot::Unavailable;
        };
        let shared = Arc::new(TimerShared {
            fd,
            closed: AtomicBool::new(false),
            ended: AtomicBool::new(false),
            #[cfg(test)]
            fired: std::sync::atomic::AtomicU64::new(0),
            #[cfg(test)]
            silent: AtomicBool::new(false),
            #[cfg(test)]
            failed: AtomicBool::new(false),
            #[cfg(test)]
            drop_pause: std::sync::Mutex::new(None),
            closed_fd: ClosedFd(Arc::new(AtomicBool::new(false))),
        });
        let link = pool.link(wake.clone());
        pool.register(
            &link,
            Box::new(TimerTask {
                shared: shared.clone(),
                wake: wake.clone(),
            }),
        );
        Boot::Open(Self {
            shared,
            link,
            armed: Some((None, None)),
        })
    }

    /// Arms the timer at the boot-time tick `target`, or disarms it.
    fn arm(&self, target: Option<u64>) -> nix::Result<()> {
        match target {
            // Tick 0 would disarm it: the boot clock is past it anyway.
            Some(tick) => self.shared.fd.set(
                Expiration::OneShot(TimeSpec::from(Duration::from_nanos(tick.max(1)))),
                TimerSetTimeFlags::TFD_TIMER_ABSTIME,
            ),
            None => self.shared.fd.unset(),
        }
    }
}

impl Drop for BootTimer {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::Release);
        self.link.notify();
    }
}

/// The reactor task of a boot-time timer: each expiration it reads
/// signals the coordinator.
struct TimerTask {
    shared: Arc<TimerShared>,
    wake: Wake,
}

impl Driven for TimerTask {
    fn descriptor(&self) -> RawFd {
        self.shared.fd.as_fd().as_raw_fd()
    }

    fn turn(&mut self, _: &mut ReactorScratch) -> Result<Turn, &'static str> {
        if self.shared.closed.load(Ordering::Acquire) {
            return Err("boot_timer_closed");
        }
        #[cfg(test)]
        if self.shared.failed.load(Ordering::SeqCst) {
            return Err("boot_timer_read");
        }
        match self.shared.fd.wait() {
            Ok(()) => {
                #[cfg(test)]
                {
                    self.shared.fired.fetch_add(1, Ordering::SeqCst);
                    if self.shared.silent.load(Ordering::SeqCst) {
                        return Ok(Turn::default());
                    }
                }
                self.wake.wake();
            }
            Err(Errno::EAGAIN) => {}
            Err(_) => return Err("boot_timer_read"),
        }
        Ok(Turn::default())
    }

    fn finish(self: Box<Self>, _code: &'static str) {
        self.shared.ended.store(true, Ordering::Release);
        // The coordinator enters the fallback at its next pass.
        self.wake.wake();
    }
}

/// A defect a test plants in the index to show that the oracle
/// (`Runtime::check_session_deadlines`) rejects it.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Planted {
    None,
    /// A detached session's deadline is never held: a finite deadline is
    /// missing.
    NoArm,
    /// Entries no longer live are kept: a genuinely idle broker would
    /// wait zero.
    NoPrune,
    /// The boot-time timer cannot be created.
    OpenFails,
    /// Each arm of the boot-time timer fails.
    ArmFails,
    /// The reading that converts what is owed into the boot-time timer's
    /// target fails.
    Unconverted,
}

#[cfg(test)]
thread_local! {
    pub(super) static PLANTED: std::cell::Cell<Planted> = const { std::cell::Cell::new(Planted::None) };
}
