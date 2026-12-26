//! The signals the broker answers: SIGINT and SIGTERM stop the run; SIGHUP
//! asks for a reload of the configuration, SIGUSR1 for what the store has
//! not written yet, SIGUSR2 for the subscriptions, which are not printed,
//! and SIGRTMIN (Linux) for the journal's file to be opened again. The
//! coordinator looks at these requests on its next turn.
//!
//! A program that owns its process (the executable) calls `block` in its
//! main thread before it starts any other: every thread inherits the mask,
//! and one waiting thread takes the signals, so no handler runs inside an
//! arbitrary thread and SIGHUP, SIGUSR1, SIGUSR2 and SIGRTMIN never take
//! their default action (terminate).
//!
//! A program that embeds the broker keeps its own threads' signal masks:
//! a run never changes the mask of a thread it did not start. If the
//! calling thread does not block SIGINT, SIGTERM and SIGHUP, the run
//! installs a process-wide handler for these three instead: one taken by
//! any thread of the process stops the run cleanly, SIGHUP included, and
//! the others stay the program's own. Such a program gets what
//! the executable does by calling `block` before it starts any thread.
//!
//! A signal's disposition belongs to the process: the waiting thread or
//! the handler is installed once, by the first run, and a signal reaches
//! every run of the process that has not returned.

use std::sync::{OnceLock, PoisonError};

use nix::sys::signal::{SigSet, Signal};

// Loom's primitives under `cfg(all(loom, test))` (ADR 0072). A run's
// cancel flag is the standard one its stop waiter sets.
use crate::sync::{Arc, AtomicBool, AtomicU64, Mutex, Ordering};
use crate::wake::{StopWaiter, Wake};

fn answered() -> SigSet {
    let mut set = SigSet::empty();
    set.add(Signal::SIGINT);
    set.add(Signal::SIGTERM);
    set.add(Signal::SIGHUP);
    set.add(Signal::SIGUSR1);
    set.add(Signal::SIGUSR2);
    set
}

/// The signals of `mask` that the waiting thread takes: those answered, and
/// every real-time one, since the binding has no name for SIGRTMIN alone. The
/// others of these are taken and ignored.
fn taken_of(mask: SigSet) -> SigSet {
    let (mut set, answered) = (mask, answered());
    for signal in Signal::iterator().filter(|&signal| !answered.contains(signal)) {
        set.remove(signal);
    }
    set
}

/// Takes the signals of `set`, one after the other, for ever.
#[cfg(not(target_os = "linux"))]
fn wait_for_ever(set: SigSet) -> std::io::Result<impl FnOnce() + Send> {
    Ok(move || {
        loop {
            // EINTR, or a signal outside the set: wait again.
            if let Ok(signal) = set.wait() {
                deliver(signal);
            }
        }
    })
}

/// Takes the signals of `set`, one after the other, for ever: from a
/// descriptor, which gives a real-time one by its number.
#[cfg(target_os = "linux")]
fn wait_for_ever(set: SigSet) -> std::io::Result<impl FnOnce() + Send> {
    let taken = nix::sys::signalfd::SignalFd::new(&set)?;
    Ok(move || {
        loop {
            // EINTR: wait again.
            let Ok(Some(signal)) = taken.read_signal() else {
                continue;
            };
            let number = signal.ssi_signo.cast_signed();
            if let Ok(signal) = Signal::try_from(number) {
                deliver(signal);
            } else if number == nix::libc::SIGRTMIN() {
                ROUTES.reopen_journal();
            }
        }
    })
}

/// What a signal asks of a run that goes on: requests raised before it is
/// taken coalesce into one.
#[derive(Clone, Default)]
pub struct Request(Arc<(AtomicBool, Mutex<Option<Wake>>)>);

impl Request {
    /// Asks, and wakes whoever answers if it is installed.
    pub fn raise(&self) {
        self.0.0.store(true, Ordering::SeqCst);
        let waiter = self
            .0
            .1
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }

    /// Installs the wake of the thread that answers; a request raised
    /// before is read by the next `take`.
    pub fn install(&self, wake: &Wake) {
        *self.0.1.lock().unwrap_or_else(PoisonError::into_inner) = Some(wake.clone());
    }

    /// Whether it was asked since the last call. Read first, taken only
    /// when set: `raise` stores before it wakes, so a request raised after
    /// the read wakes the thread that answers, whose next pass reads it.
    pub fn take(&self) -> bool {
        self.0.0.load(Ordering::SeqCst) && self.0.0.swap(false, Ordering::SeqCst)
    }

    /// Whether a request waits to be taken (read without taking it).
    #[must_use]
    pub fn raised(&self) -> bool {
        self.0.0.load(Ordering::SeqCst)
    }
}

/// SIGHUP's request, by the name the models give it.
pub type ReloadRequest = Request;

/// The requests a signal can make of a run, one for each.
#[derive(Clone, Default)]
pub struct Requests {
    /// SIGHUP: the configuration is read again.
    pub reload: ReloadRequest,
    /// SIGUSR1: what the store has not written yet is written.
    pub save: Request,
    /// SIGUSR2: the subscriptions, which this version does not print.
    pub tree: Request,
    /// SIGRTMIN: the journal's file is opened again.
    pub journal: Request,
}

impl Requests {
    /// Installs the coordinator's wake for each (`Request::install`).
    pub fn install(&self, wake: &Wake) {
        for request in [&self.reload, &self.save, &self.tree, &self.journal] {
            request.install(wake);
        }
    }
}

/// Where the signals of the process go: a live run's stop and requests.
struct Route {
    cancel: std::sync::Arc<std::sync::atomic::AtomicBool>,
    stop: StopWaiter,
    asked: Requests,
}

/// The live runs of the process, by registration number: a signal reaches
/// every one of them.
struct Registry {
    routes: Mutex<Vec<(u64, Route)>>,
    next: AtomicU64,
}

impl Registry {
    /// Adds `route`: a signal delivered from now on reaches it.
    fn register(&self, route: Route) -> u64 {
        let number = self.next.fetch_add(1, Ordering::Relaxed);
        self.routes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((number, route));
        number
    }

    /// Removes the route registered as `number`, and no other.
    fn remove(&self, number: u64) {
        self.routes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(registered, _)| *registered != number);
    }

    /// What the waiting thread does with SIGRTMIN.
    #[cfg(target_os = "linux")]
    fn reopen_journal(&self) {
        let routes = self.routes.lock().unwrap_or_else(PoisonError::into_inner);
        for (_, route) in routes.iter() {
            route.asked.journal.raise();
        }
    }

    /// What the waiting thread or the handler does with any other `signal`.
    fn deliver(&self, signal: Signal) {
        let routes = self.routes.lock().unwrap_or_else(PoisonError::into_inner);
        for (_, route) in routes.iter() {
            match signal {
                Signal::SIGHUP => route.asked.reload.raise(),
                Signal::SIGUSR1 => route.asked.save.raise(),
                Signal::SIGUSR2 => route.asked.tree.raise(),
                _ => route.stop.stop(&route.cancel),
            }
        }
    }
}

#[cfg(not(all(loom, test)))]
static ROUTES: Registry = Registry {
    routes: Mutex::new(Vec::new()),
    next: AtomicU64::new(0),
};
// A Loom static is created again for each explored execution.
#[cfg(all(loom, test))]
loom::lazy_static! {
    static ref ROUTES: Registry = Registry {
        routes: Mutex::new(Vec::new()),
        next: AtomicU64::new(0),
    };
}
/// What the waiting threads take: one for each set that a run had blocked.
static WAITED: std::sync::Mutex<Vec<SigSet>> = std::sync::Mutex::new(Vec::new());
static HANDLER: OnceLock<Result<(), ()>> = OnceLock::new();

/// Blocks the answered signals in the calling thread, and so in every
/// thread it starts afterwards: called by a program's main thread before
/// any other exists, it hands them all to the broker's waiting thread.
///
/// # Errors
/// The mask cannot be set.
pub fn block() -> Result<(), &'static str> {
    taken_of(SigSet::all())
        .thread_block()
        .map_err(|_| "signal_mask")
}

/// Delivers `signal` to the live runs of the process.
fn deliver(signal: Signal) {
    ROUTES.deliver(signal);
}

/// A run's registration for the signals: dropped when the run ends, so a
/// run that ended (refused at start-up, or stopped) is never signalled in
/// place of one that is serving.
#[must_use]
pub struct Routed(u64);

impl Drop for Routed {
    fn drop(&mut self) {
        ROUTES.remove(self.0);
    }
}

/// Routes the answered signals to this run's `cancel`/`stop` and `asked`
/// while the returned registration lives. Where the calling thread blocks
/// SIGINT, SIGTERM and SIGHUP, a waiting thread of the process takes them, and
/// those of the others that it blocks too (`block`: all of them); otherwise a
/// process-wide handler stops the run on SIGINT, SIGTERM or SIGHUP. The
/// calling thread's mask is never changed.
///
/// # Errors
/// The mask cannot be read, or the waiting thread or the handler cannot be
/// installed.
pub fn install(
    cancel: &std::sync::Arc<std::sync::atomic::AtomicBool>,
    stop: &StopWaiter,
    asked: &Requests,
) -> Result<Routed, &'static str> {
    let mask = SigSet::thread_get_mask().map_err(|_| "signal_mask")?;
    // A program that blocks these three alone has them waited for: the others
    // keep what it gave them.
    let waited = [Signal::SIGINT, Signal::SIGTERM, Signal::SIGHUP]
        .into_iter()
        .all(|signal| mask.contains(signal));
    // The route exists before anything can take a signal: one that was
    // pending while the caller blocked it, taken by the waiting thread the
    // moment it starts, finds this run. Dropped on an error below.
    let routed = Routed(ROUTES.register(Route {
        cancel: cancel.clone(),
        stop: stop.clone(),
        asked: asked.clone(),
    }));
    if waited {
        let set = taken_of(mask);
        let mut running = WAITED.lock().unwrap_or_else(PoisonError::into_inner);
        if !running.contains(&set) {
            wait_for_ever(set)
                .and_then(|taking| {
                    std::thread::Builder::new()
                        .name("mqttiumd-signals".into())
                        .spawn(taking)
                })
                .map_err(|_| "signal_handler")?;
            running.push(set);
        }
    } else {
        let handled =
            HANDLER.get_or_init(|| ctrlc::set_handler(|| deliver(Signal::SIGTERM)).map_err(drop));
        handled.map_err(|()| "signal_handler")?;
    }
    Ok(routed)
}

#[cfg(all(loom, test))]
mod loom_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// A program may keep the signals that it does not block: SIGUSR1 stays its
    /// own when it blocks only the three that a run needs.
    #[test]
    fn only_what_the_program_blocks_is_taken() {
        let three = [Signal::SIGINT, Signal::SIGTERM, Signal::SIGHUP];
        let three = SigSet::from_iter(three);
        let taken = |mask: SigSet| taken_of(mask).iter().collect::<Vec<_>>();
        assert_eq!(taken(three), three.iter().collect::<Vec<_>>());
        assert_eq!(taken(three | Signal::SIGCHLD), taken(three));
        let more = taken(three | Signal::SIGUSR1);
        assert!(more.contains(&Signal::SIGUSR1) && !more.contains(&Signal::SIGUSR2));
        let answered: Vec<_> = answered().iter().collect();
        assert_eq!(taken(SigSet::all()), answered);
    }

    /// SIGHUP, SIGUSR1 and SIGUSR2 each raise their own request and never
    /// stop the run; SIGTERM and SIGINT stop it. The test harness's other
    /// threads do not block the signals, so the waiting thread's dispatch is
    /// driven directly; the wire tests send real signals to a broker process.
    #[test]
    fn signals_hup_raises_reload_term_stops() {
        let cancel = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop = StopWaiter::default();
        let asked = Requests::default();
        block().unwrap();
        let _routed = install(&cancel, &stop, &asked).unwrap();
        let take = || [asked.reload.take(), asked.save.take(), asked.tree.take()];
        deliver(Signal::SIGHUP);
        deliver(Signal::SIGHUP);
        assert_eq!(take(), [true, false, false], "SIGHUP asks for a reload");
        assert_eq!(take(), [false; 3], "two requests coalesce into one");
        deliver(Signal::SIGUSR1);
        assert_eq!(take(), [false, true, false], "SIGUSR1 asks for a save");
        deliver(Signal::SIGUSR2);
        assert_eq!(take(), [false, false, true], "SIGUSR2 asks for the tree");
        assert!(!cancel.load(Ordering::SeqCst), "none of them stops");
        deliver(Signal::SIGTERM);
        assert!(cancel.load(Ordering::SeqCst), "SIGTERM stops");
        cancel.store(false, Ordering::SeqCst);
        deliver(Signal::SIGINT);
        assert!(cancel.load(Ordering::SeqCst), "SIGINT stops");
    }
}
