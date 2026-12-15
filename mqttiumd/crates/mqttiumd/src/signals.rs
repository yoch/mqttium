//! The signals the broker answers, taken by one thread that waits for them
//! (`sigwait`): SIGINT and SIGTERM stop the run; SIGHUP asks for a reload
//! of the configuration, which the coordinator performs on its next turn.
//!
//! The three signals are blocked in the thread that starts the run before
//! it starts any other (`install`), so every thread of the run inherits the
//! mask and only the waiting thread receives them: no handler runs inside
//! an arbitrary thread, and SIGHUP never takes its default action
//! (terminate). A signal's disposition belongs to the process: there is one
//! waiting thread per process, started by the first run, and each run
//! installs where its signals go.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use nix::sys::signal::{SigSet, Signal};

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

    /// Whether a reload was asked for since the last call.
    pub fn take(&self) -> bool {
        self.0.0.swap(false, Ordering::SeqCst)
    }

    /// Whether a reload waits to be taken (read without taking it).
    #[must_use]
    pub fn raised(&self) -> bool {
        self.0.0.load(Ordering::SeqCst)
    }
}

/// Where the signals of the process go: the current run's stop and reload.
struct Route {
    cancel: Arc<AtomicBool>,
    stop: StopWaiter,
    reload: ReloadRequest,
}

static ROUTE: Mutex<Option<Route>> = Mutex::new(None);
static WAITER: OnceLock<std::io::Result<()>> = OnceLock::new();

/// What the waiting thread does with `signal`.
fn deliver(signal: Signal) {
    let route = ROUTE.lock().unwrap_or_else(PoisonError::into_inner);
    let Some(route) = route.as_ref() else {
        return;
    };
    if signal == Signal::SIGHUP {
        route.reload.raise();
    } else {
        route.stop.stop(&route.cancel);
    }
}

/// Blocks the answered signals in the calling thread (and so in every
/// thread it starts afterwards), routes them to this run's `cancel`/`stop`
/// and `reload`, and starts the process's waiting thread once.
///
/// # Errors
/// The mask cannot be set, or the waiting thread cannot be started.
pub fn install(
    cancel: &Arc<AtomicBool>,
    stop: &StopWaiter,
    reload: &ReloadRequest,
) -> Result<(), &'static str> {
    answered().thread_block().map_err(|_| "signal_mask")?;
    *ROUTE.lock().unwrap_or_else(PoisonError::into_inner) = Some(Route {
        cancel: cancel.clone(),
        stop: stop.clone(),
        reload: reload.clone(),
    });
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
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SIGHUP raises a reload and never stops the run; SIGTERM and SIGINT
    /// stop it. The test harness's other threads do not block the signals,
    /// so the waiting thread's dispatch is driven directly; the wire test
    /// sends real signals to a broker process.
    #[test]
    fn signals_hup_raises_reload_term_stops() {
        let cancel = Arc::new(AtomicBool::new(false));
        let stop = StopWaiter::default();
        let reload = ReloadRequest::default();
        install(&cancel, &stop, &reload).unwrap();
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
