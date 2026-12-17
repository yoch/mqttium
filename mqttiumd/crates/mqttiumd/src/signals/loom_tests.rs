//! Loom harnesses of the signal routes and the reload request (ADR 0072).
//!
//! The process-wide registry is not shared by the harnesses: each explored
//! execution builds a `Registry` of its own, and the waiting thread is a
//! Loom thread that calls `Registry::deliver` as `sigwait`'s loop does (an
//! operating-system signal is outside Loom). Bounds: at most three threads
//! (two in the reload and two-run harnesses), at most two routes, two
//! signals per delivery round, at most two rounds; each harness has its
//! demonstrated mutant.

use super::*;
use crate::delivery_shard::loom_tests::model;
use crate::wake::loom_tests::lost_signal;

type Cancel = std::sync::Arc<std::sync::atomic::AtomicBool>;

fn registry() -> Arc<Registry> {
    Arc::new(Registry {
        routes: Mutex::new(Vec::new()),
        next: AtomicU64::new(0),
    })
}

/// One run's ends of a route: its cancel flag and its reload request.
struct Run {
    cancel: Cancel,
    reload: ReloadRequest,
}

impl Run {
    fn new() -> Self {
        Self {
            cancel: Cancel::default(),
            reload: ReloadRequest::default(),
        }
    }

    /// The run's route; its stop waiter has no wake installed, so a stop
    /// sets the cancel flag only.
    fn route(&self) -> Route {
        Route {
            cancel: self.cancel.clone(),
            stop: StopWaiter::default(),
            reload: self.reload.clone(),
        }
    }

    fn stopped(&self) -> bool {
        self.cancel.load(Ordering::SeqCst)
    }

    /// Takes what reached the run: (reload asked, stopped).
    fn take(&self) -> (bool, bool) {
        (
            self.reload.take(),
            self.cancel.swap(false, Ordering::SeqCst),
        )
    }
}

/// The waiting thread's dispatch of one SIGHUP and one SIGTERM.
fn deliver_both(registry: &Registry, first_only: bool) {
    for signal in [Signal::SIGHUP, Signal::SIGTERM] {
        if first_only {
            // Mutant: only the first registered run is signalled.
            let routes = registry
                .routes
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some((_, route)) = routes.first() {
                if signal == Signal::SIGHUP {
                    route.reload.raise();
                } else {
                    route.stop.stop(&route.cancel);
                }
            }
        } else {
            registry.deliver(signal);
        }
    }
}

/// `install`'s order: the run's route is registered before the waiting
/// thread exists, so a signal that was pending while the caller blocked
/// it, taken by that thread as it starts, reaches the run. With
/// `spawn_first`, the thread is started first (the mutant). The run goes
/// on to install its coordinator's wake while the thread delivers.
fn pending_signals(spawn_first: bool) {
    model(move || {
        let registry = registry();
        let run = Run::new();
        let wake = Wake::new();
        let spawn = |registry: &Arc<Registry>| {
            let registry = Arc::clone(registry);
            loom::thread::spawn(move || deliver_both(&registry, false))
        };
        let (number, waiter) = if spawn_first {
            let waiter = spawn(&registry);
            (registry.register(run.route()), waiter)
        } else {
            let number = registry.register(run.route());
            (number, spawn(&registry))
        };
        run.reload.install(&wake);
        waiter.join().unwrap();
        assert!(
            run.reload.raised() && run.stopped(),
            "pending signal lost: the run was not registered when it was taken"
        );
        registry.remove(number);
    });
}

#[test]
fn loom_signal_route_registered_before_waiter_receives_pending_signals() {
    pending_signals(false);
}

#[test]
#[should_panic(expected = "pending signal lost")]
fn loom_signal_waiter_started_before_route_mutant_fails() {
    pending_signals(true);
}

/// How the coordinator of the reload harness reads the request.
#[derive(Clone, Copy, PartialEq)]
enum Reader {
    /// The product: `take` on each pass, the wait only after a pass found
    /// nothing (`start.rs` reads it on the pass before its first wait).
    Product,
    /// Mutant: a read then a separate clear instead of `take`'s
    /// load-then-swap; a request raised between them is erased.
    LoadThenStore,
    /// Mutant: the coordinator waits before its first read; a request
    /// raised before `install` found no wake to signal.
    WaitFirst,
}

/// The waiting thread raises one reload while the coordinator installs its
/// wake, reads the request, and waits with no bound only when the read
/// found nothing. In every interleaving the request is taken on the first
/// or the second pass, and the wait ends.
fn reload_wake(reader: Reader) {
    model(move || {
        let reload = ReloadRequest::default();
        let wake = Wake::new();
        let raiser = reload.clone();
        let waiter = loom::thread::spawn(move || raiser.raise());
        reload.install(&wake);
        let pass = |reload: &ReloadRequest| match reader {
            Reader::LoadThenStore => {
                let raised = reload.0.0.load(Ordering::SeqCst);
                reload.0.0.store(false, Ordering::SeqCst);
                raised
            }
            Reader::Product | Reader::WaitFirst => reload.take(),
        };
        if reader == Reader::WaitFirst {
            wake.wait_for(None);
        }
        let taken = pass(&reload) || {
            wake.wait_for(None);
            pass(&reload)
        };
        assert!(taken, "reload request lost");
        waiter.join().unwrap();
    });
}

#[test]
fn loom_reload_request_raise_install_take_never_loses_wake() {
    reload_wake(Reader::Product);
}

#[test]
#[should_panic(expected = "reload request lost")]
fn loom_reload_request_load_then_store_mutant_fails() {
    reload_wake(Reader::LoadThenStore);
}

/// A wait before the first read sleeps for good when the request was
/// raised before `install`: Loom reports the deadlock (in a child process,
/// `lost_signal`).
#[test]
#[should_panic(expected = "lost signal")]
fn loom_reload_request_wait_before_first_take_mutant_fails() {
    lost_signal(
        "signals::loom_tests::loom_reload_request_wait_before_first_take_mutant_fails",
        || reload_wake(Reader::WaitFirst),
    );
}

/// Two runs registered; the first ends (its registration is dropped) while
/// the waiting thread delivers a SIGHUP and a SIGTERM; a second round is
/// delivered once the first run's registration is gone. The second run
/// receives both signals of both rounds, the first run none of the second
/// round. `pop` removes the last route instead of the dropped one (mutant).
fn two_runs(first_only: bool, pop: bool) {
    model(move || {
        let registry = registry();
        let (one, two) = (Run::new(), Run::new());
        let first = registry.register(one.route());
        let _second = registry.register(two.route());
        let waiter = {
            let registry = Arc::clone(&registry);
            loom::thread::spawn(move || deliver_both(&registry, first_only))
        };
        if pop {
            registry
                .routes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop();
        } else {
            registry.remove(first);
        }
        waiter.join().unwrap();
        assert_eq!(
            two.take(),
            (true, true),
            "misrouted signal: a live run missed one"
        );
        let _ = one.take();
        deliver_both(&registry, first_only);
        assert_eq!(
            one.take(),
            (false, false),
            "misrouted signal: a run that ended was signalled"
        );
        assert_eq!(
            two.take(),
            (true, true),
            "misrouted signal: a live run missed one"
        );
    });
}

#[test]
fn loom_signal_two_runs_overlapping_drop_and_deliver() {
    two_runs(false, false);
}

#[test]
#[should_panic(expected = "misrouted signal")]
fn loom_signal_deliver_first_route_only_mutant_fails() {
    two_runs(true, false);
}

#[test]
#[should_panic(expected = "misrouted signal")]
fn loom_signal_drop_pops_last_route_mutant_fails() {
    two_runs(false, true);
}
