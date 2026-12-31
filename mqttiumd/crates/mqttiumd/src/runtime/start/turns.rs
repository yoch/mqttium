//! The loop of the coordinator: its waits, its passes and the steps of the core between them.
use super::*;

/// Makes this thread the owner of the single-owner loop.
pub(super) fn install_owner(wake: &crate::wake::Wake) -> Result<(), Failure> {
    #[cfg(test)]
    if INSTALL_INLINE_FAILS.with(std::cell::Cell::get) {
        // A failure that takes a while (the pool's poll is created on first
        // use): a thread spawned before it reaches whatever it blocks in.
        thread::sleep(Duration::from_millis(50));
        return Err(Failure::plain("single_owner_unavailable"));
    }
    crate::net::install_inline(wake).map_err(|_| Failure::plain("single_owner_unavailable"))
}

/// Coordinator steps one single-owner pass may take after its first
/// transport step before it yields to the next `epoll_wait`.
pub(super) const OWNER_STEPS: usize = 8;

/// The longest a write completion deferred to the next pass waits for it.
pub(super) const DEFERRED_WAIT: Duration = Duration::from_millis(1);

/// The instant the single-owner loop's next `epoll_wait` ends at, `None`
/// for no bound. It reads the clock after the pass, not the one read after
/// the previous poll: a deadline the pass crossed is due now (SO5). An
/// instant, not a duration: a delay before the poll takes from the wait,
/// it does not add to it. A pass that left work polls without blocking.
pub(in crate::runtime) fn owner_wait(
    runtime: &mut Runtime<'_>,
    leftover: bool,
    deferred: bool,
) -> Option<Instant> {
    let now = Instant::now();
    if leftover {
        return Some(now);
    }
    if deferred {
        let bound = now + DEFERRED_WAIT;
        // The earliest connection deadline is settled only when it may end
        // the wait: an unsettled entry is never later than its deadline,
        // so one beyond the deferred instant leaves the bound as it is.
        if runtime
            .peer_deadlines
            .earliest()
            .is_some_and(|earliest| earliest <= bound)
        {
            runtime.settle_wait(now);
        }
        let idle = runtime.idle_until(now);
        Some(idle.map_or(bound, |idle| idle.min(bound)))
    } else {
        runtime.settle_wait(now);
        runtime.idle_until(now)
    }
}

/// The single-owner loop's wait (`owner_wait`) and its `epoll_wait`, or,
/// after a pass that left work, a poll that does not block
/// (`net::inline_poll_now`); returns the clock read after the poll.
pub(in crate::runtime) fn owner_poll(
    runtime: &mut Runtime<'_>,
    leftover: bool,
    deferred: bool,
) -> Result<Instant, Failure> {
    if leftover {
        // A pass that left work polls without blocking: no bound to
        // compute, no clock reading before the poll, no sleep advertised.
        return crate::net::inline_poll_now().map_err(|_| Failure::plain("reactor_poll"));
    }
    let until = owner_wait(runtime, false, deferred);
    #[cfg(test)]
    BEFORE_OWNER_POLL.with(|seam| {
        if let Some(seam) = seam.borrow_mut().as_mut() {
            seam();
        }
    });
    #[cfg(test)]
    census_bound(runtime, until);
    let now = crate::net::inline_wait(until).map_err(|_| Failure::plain("reactor_poll"))?;
    #[cfg(test)]
    census_woke(None, false, until, now);
    Ok(now)
}

/// What one coordinator step of a single-owner pass saw.
#[derive(Clone, Copy, Debug)]
pub(in crate::runtime) struct OwnerStep {
    /// The step made progress.
    pub(in crate::runtime) turned: bool,
    /// The transport step after it ran a socket turn.
    pub(in crate::runtime) drove: bool,
    /// That transport step wrote and read nothing: it only published
    /// write completions.
    pub(in crate::runtime) wrote_only: bool,
    /// A transport published to the coordinator during it.
    pub(in crate::runtime) signalled: bool,
    /// The coordinator steps of this pass so far.
    pub(in crate::runtime) steps: usize,
}

/// How a single-owner pass goes on after a coordinator step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) enum OwnerStepEnd {
    /// Another coordinator step in this pass.
    Again,
    /// The pass ends; the next poll blocks until the wait's bound.
    Wait,
    /// The pass ends; write completions it left wait for the next pass,
    /// at most `DEFERRED_WAIT` later.
    Deferred,
    /// The pass ends; the next poll does not block.
    Leftover,
}

/// The decision of the single-owner loop after a coordinator step: the
/// threaded loop's (`Runtime::pass_runnable`), within the pass's
/// fairness budget (`OWNER_STEPS`). A step that left something runnable
/// (an input no attempt refused, a scan that can go on, progress with
/// work left) is followed by another; a step whose transport turn ran or
/// signalled is too, as its input may be waiting. The accepts are the
/// poll's: the pass after one that left some takes them (`leftover`).
pub(in crate::runtime) fn owner_step_end(
    runtime: &Runtime<'_>,
    step: OwnerStep,
    _now: Instant,
) -> OwnerStepEnd {
    // The decision only: the wait's bound is computed once, by the poll
    // that blocks (`owner_wait`), not after every step.
    let runnable = runtime.pass_runnable(!step.turned, true);
    // Runnable whatever the transports did.
    let untried = matches!(runnable, Some(Runnable::Untried | Runnable::ScanLeft));
    // A transport step that only wrote published write completions
    // and no input; they wait in `ready_peers` for the next pass
    // (bounded by DEFERRED_WAIT) unless the core has other work.
    if !untried && step.wrote_only && (!step.turned || runtime.settled_but_peers()) {
        return OwnerStepEnd::Deferred;
    }
    if !step.drove && !step.signalled && runnable.is_none() {
        return OwnerStepEnd::Wait;
    }
    if step.steps >= OWNER_STEPS {
        return OwnerStepEnd::Leftover;
    }
    OwnerStepEnd::Again
}

/// The single-owner loop (`--io-threads 0`): ONE pass per wake-up.
///
/// `epoll_wait` (blocking, with the coordinator's own timeout, or none
/// when the previous pass left work) -> one clock reading -> accepts ->
/// the reported sockets are read -> coordinator step -> the writes it
/// produced are flushed at once -> what those writes completed (a
/// "PUBACK written" report) is taken by the next coordinator step of the
/// same pass -> back to `epoll_wait`. The pass ends when a step moved
/// nothing and signalled nothing; the budget (`INLINE_BUDGET`, about
/// 500 us or 256 KiB) ends it early, and the next pass then polls without
/// blocking. The owner never signals itself through the condvar or the
/// eventfd (`Wake::wake` records a thread-local flag) and holds no
/// wake-ups (`hold_wakes` is a no-op in this mode).
pub(super) fn serve_single_owner(
    runtime: &mut Runtime<'_>,
    acceptors: &[Acceptor],
    cancel: &AtomicBool,
) -> Result<(), Failure> {
    let mut leftover = true;
    // Write completions left for the next pass (in `ready_peers`).
    let mut deferred = false;
    while !cancel.load(Ordering::Relaxed) {
        #[cfg(test)]
        AFTER_SERVE_CANCEL_CHECK.with(|seam| {
            if let Some(seam) = seam.borrow_mut().as_mut() {
                seam(&acceptors[0]);
            }
        });
        let now = owner_poll(runtime, leftover, deferred)?;
        let accepts_drained = match accept_some(runtime, acceptors, cancel)? {
            Some(drained) => drained,
            None => return Ok(()),
        };
        let held = AcceptHold::after_accepts(runtime, accepts_drained);
        let start = crate::net::inline_pass_start(now);
        // The sockets the poll reported are read first, so that the
        // coordinator step below takes what they carried.
        // A pass whose reads spent the budget still takes one coordinator
        // step: timers and other peers are not starved by a flood.
        leftover = crate::net::inline_drive(&start).spent;
        deferred = false;
        let mut steps = 0;
        #[cfg(test)]
        let pass_before = runtime.progress;
        loop {
            let before = runtime.progress;
            // This step takes every input queued so far: a signal raised
            // before it is consumed by it.
            let _ = crate::wake::take_owner_signal();
            runtime.turn_at(now)?;
            // The writes the step produced leave now.
            let read0 = crate::net::read_bytes();
            let drive = crate::net::inline_drive(&start);
            // A transport that published to the coordinator (an input, a
            // write completion) signalled the owner.
            let signalled = crate::wake::take_owner_signal();
            steps += 1;
            if drive.spent || leftover {
                leftover = true;
                break;
            }
            let step = OwnerStep {
                turned: runtime.progress != before,
                drove: drive.ran,
                wrote_only: drive.ran && crate::net::read_bytes() == read0,
                signalled,
                steps,
            };
            match owner_step_end(runtime, step, now) {
                OwnerStepEnd::Again => {}
                OwnerStepEnd::Wait => break,
                OwnerStepEnd::Deferred => {
                    deferred = true;
                    break;
                }
                OwnerStepEnd::Leftover => {
                    leftover = true;
                    break;
                }
            }
        }
        #[cfg(test)]
        census_pass(runtime.progress != pass_before);
        // An expiry scan that can go on has no producer to announce it, nor
        // has the turn of a wide message, nor one for which there is memory.
        // A transport held for close credit is taken by the pass after the
        // one that returned the credit.
        leftover |= !accepts_drained
            || held.returned(runtime)
            || runtime.wide_line_moves()
            || runtime.owner.publishers_are_woken()
            || runtime.message_sweep.goes_on()
            || runtime.session_scan_left
            || runtime.visits.are_left()
            || crate::net::inline_has_work();
    }
    Ok(())
}

/// The wait of the threaded served loop after a pass that ended in `end`;
/// none when something is runnable. Every producer signals after it
/// publishes, and every resource an input waits for signals its release;
/// the instant bounds the core's deadlines and the wall-clock checks that
/// have no producer. The time left is read when the wait blocks, not at
/// the pass's start: a pass that crossed the instant does not block.
/// `Some(signalled)` after a wait, `None` when there was none.
pub(in crate::runtime) fn served_wait(wake: &crate::wake::Wake, end: PassEnd) -> Option<bool> {
    #[cfg(any(test, debug_assertions))]
    debug_assert!(
        !crate::net::wakes_are_held(),
        "the owner waits while it holds the wake-ups of the reactors"
    );
    end.wait_until().map(|until| wake.wait_until(until))
}

/// Tests: the coordinator steps a single-owner pass may take
/// (`OWNER_STEPS`).
#[cfg(test)]
pub(in crate::runtime) const OWNER_STEPS_FOR_TEST: usize = OWNER_STEPS;

/// Tests: the longest wait of deferred write completions
/// (`DEFERRED_WAIT`).
#[cfg(test)]
pub(in crate::runtime) const DEFERRED_WAIT_FOR_TEST: Duration = DEFERRED_WAIT;

/// Serves until the stop with a thread for each group of connections: this one
/// accepts, turns, and waits for them.
pub(super) fn serve_threaded(
    runtime: &mut Runtime<'_>,
    acceptors: &[Acceptor],
    cancel: &AtomicBool,
) -> Result<(), Failure> {
    while !cancel.load(Ordering::Relaxed) {
        #[cfg(test)]
        AFTER_SERVE_CANCEL_CHECK.with(|seam| {
            if let Some(seam) = seam.borrow_mut().as_mut() {
                seam(&acceptors[0]);
            }
        });
        let before = runtime.progress;
        // Whether this pass took every accepted transport: only then
        // may the pass end in a wait without a confirming pass.
        let accepts_drained = match accept_some(runtime, acceptors, cancel)? {
            Some(drained) => drained,
            None => return Ok(()),
        };
        let held = AcceptHold::after_accepts(runtime, accepts_drained);
        // One clock reading serves the pass and its interval checks
        // (the counters summary included): each is at most one pass
        // late.
        let now = Instant::now();
        crate::gaps::look(now);
        runtime.turn_at(now)?;
        let idle = runtime.progress == before;
        // A pass that made progress but left nothing behind needs no
        // confirming pass (`Runtime::after_pass`).
        // A transport held for close credit is taken by the pass
        // after the one that returned the credit.
        #[cfg(test)]
        census_pass(!idle);
        if !held.returned(runtime) {
            // A signal raised during the pass would end the wait at
            // once (`Wake::wait_until` consumes it first): the next
            // pass follows without the wait's decision and bound.
            let Some(end) = runtime.served_end(idle, accepts_drained, now) else {
                #[cfg(test)]
                if runtime.pass_runnable(idle, accepts_drained).is_none() {
                    census_woke(Some(true), true, None, Instant::now());
                }
                continue;
            };
            #[cfg(test)]
            if let Some(until) = end.wait_until() {
                census_bound(runtime, until);
            }
            #[cfg(test)]
            let pending = runtime.wake.is_pending();
            let _signalled = served_wait(&runtime.wake, end);
            #[cfg(test)]
            if let Some(signalled) = _signalled {
                census_woke(Some(signalled), pending, None, Instant::now());
            }
        }
    }
    Ok(())
}
