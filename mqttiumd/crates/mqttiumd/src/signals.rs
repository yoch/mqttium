//! The signals the broker answers: SIGINT and SIGTERM stop the run; SIGHUP
//! asks for a reload of the configuration, which the coordinator performs
//! on its next turn.
//!
//! A program that owns its process (the executable) calls `block` in its
//! main thread before it starts any other: every thread inherits the mask,
//! and one waiting thread takes the three signals (`sigwait`), so no
//! handler runs inside an arbitrary thread and SIGHUP never takes its
//! default action (terminate).
//!
//! A program that embeds the broker keeps its own threads' signal masks:
//! a run never changes the mask of a thread it did not start. If the
//! calling thread does not block the three signals, the run installs a
//! process-wide handler instead, as the broker did before it reloaded: a
//! signal taken by any thread of the process stops the run cleanly, SIGHUP
//! included. Such a program gets the reload by blocking the three signals
//! in all its threads before the run, as the executable does.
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
    set
}

/// A reload asked for by SIGHUP: requests raised before it is taken
/// coalesce into one.
#[derive(Clone, Default)]
pub struct ReloadRequest(Arc<(AtomicBool, Mutex<Option<Wake>>)>);

impl ReloadRequest {
    /// Asks for a reload and wakes the coordinator if it is installed.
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

    /// Installs the coordinator's wake; a request raised before is read by
    /// the next `take`.
    pub fn install(&self, wake: &Wake) {
        *self.0.1.lock().unwrap_or_else(PoisonError::into_inner) = Some(wake.clone());
    }

    /// Whether a reload was asked for since the last call. Read first,
    /// taken only when set: `raise` stores before it wakes, so a request
    /// raised after the read wakes the coordinator, whose next pass reads
    /// it.
    pub fn take(&self) -> bool {
        self.0.0.load(Ordering::SeqCst) && self.0.0.swap(false, Ordering::SeqCst)
    }

    /// Whether a reload waits to be taken (read without taking it).
    #[must_use]
    pub fn raised(&self) -> bool {
        self.0.0.load(Ordering::SeqCst)
    }
}

/// Where the signals of the process go: a live run's stop and reload.
struct Route {
    cancel: std::sync::Arc<std::sync::atomic::AtomicBool>,
    stop: StopWaiter,
    reload: ReloadRequest,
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

    /// What the waiting thread or the handler does with `signal`.
    fn deliver(&self, signal: Signal) {
        let routes = self.routes.lock().unwrap_or_else(PoisonError::into_inner);
        for (_, route) in routes.iter() {
            if signal == Signal::SIGHUP {
                route.reload.raise();
            } else {
                route.stop.stop(&route.cancel);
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
static WAITER: OnceLock<std::io::Result<()>> = OnceLock::new();
static HANDLER: OnceLock<Result<(), ()>> = OnceLock::new();

/// Blocks the answered signals in the calling thread, and so in every
/// thread it starts afterwards: called by a program's main thread before
/// any other exists, it hands them all to the broker's waiting thread.
///
/// # Errors
/// The mask cannot be set.
pub fn block() -> Result<(), &'static str> {
    answered().thread_block().map_err(|_| "signal_mask")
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

/// Routes the answered signals to this run's `cancel`/`stop` and
/// `reload` while the returned registration lives. Where the calling
/// thread blocks them (`block`), the process's waiting thread takes them;
/// otherwise a process-wide handler stops the run on any of them. The
/// calling thread's mask is never changed.
///
/// # Errors
/// The mask cannot be read, or the waiting thread or the handler cannot be
/// installed.
pub fn install(
    cancel: &std::sync::Arc<std::sync::atomic::AtomicBool>,
    stop: &StopWaiter,
    reload: &ReloadRequest,
) -> Result<Routed, &'static str> {
    let mask = SigSet::thread_get_mask().map_err(|_| "signal_mask")?;
    let waited = answered().iter().all(|signal| mask.contains(signal));
    // The route exists before anything can take a signal: one that was
    // pending while the caller blocked it, taken by the waiting thread the
    // moment it starts, finds this run. Dropped on an error below.
    let routed = Routed(ROUTES.register(Route {
        cancel: cancel.clone(),
        stop: stop.clone(),
        reload: reload.clone(),
    }));
    if waited {
        let started = WAITER.get_or_init(|| {
            std::thread::Builder::new()
                .name("mqttiumd-signals".into())
                .spawn(|| {
                    let set = answered();
                    loop {
                        // EINTR, or a signal outside the set: wait again.
                        if let Ok(signal) = set.wait() {
                            deliver(signal);
                        }
                    }
                })
                .map(drop)
        });
        started.as_ref().map_err(|_| "signal_handler")?;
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

    /// SIGHUP raises a reload and never stops the run; SIGTERM and SIGINT
    /// stop it. The test harness's other threads do not block the signals,
    /// so the waiting thread's dispatch is driven directly; the wire test
    /// sends real signals to a broker process.
    #[test]
    fn signals_hup_raises_reload_term_stops() {
        let cancel = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop = StopWaiter::default();
        let reload = ReloadRequest::default();
        block().unwrap();
        let _routed = install(&cancel, &stop, &reload).unwrap();
        deliver(Signal::SIGHUP);
        deliver(Signal::SIGHUP);
        assert!(!cancel.load(Ordering::SeqCst), "SIGHUP never stops");
        assert!(reload.take(), "SIGHUP asks for a reload");
        assert!(!reload.take(), "two requests coalesce into one");
        deliver(Signal::SIGTERM);
        assert!(cancel.load(Ordering::SeqCst), "SIGTERM stops");
        cancel.store(false, Ordering::SeqCst);
        deliver(Signal::SIGINT);
        assert!(cancel.load(Ordering::SeqCst), "SIGINT stops");
    }
}
