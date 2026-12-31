//! The wake-ups of the coordinator's loop, recorded for a test.
use super::*;

/// One wake-up of a serving loop: what ended its wait, and what the pass
/// after it did (tests).
#[derive(Clone, Debug)]
pub(in crate::runtime) struct CensusWake {
    /// When the wait ended.
    pub(in crate::runtime) at: Instant,
    /// `signal`, `event` (a poll the single-owner loop's sockets ended),
    /// or `timeout:` and what bounded the wait: the kind of the earliest
    /// connection deadline, or `other`.
    pub(in crate::runtime) cause: String,
    /// The pass after it made progress.
    pub(in crate::runtime) progress: bool,
    /// Idle shrinks the passes after it ran, until the next wake-up.
    pub(in crate::runtime) shrinks: u64,
    /// The census's shrinks before it.
    pub(super) before: u64,
}

/// The wake-ups a serving loop recorded (tests).
#[derive(Debug, Default)]
pub(in crate::runtime) struct WakeCensus {
    pub(in crate::runtime) wakes: Vec<CensusWake>,
    /// The bound of the wait in progress, named.
    pub(super) bound: Option<String>,
    /// Idle shrinks run, and the bytes of queue capacity they released.
    pub(in crate::runtime) shrinks: u64,
    pub(in crate::runtime) released: usize,
    /// At each wait, the sum over the connections of the capacities of
    /// their incoming, written and outgoing queues.
    pub(in crate::runtime) capacities: Vec<(Instant, [usize; 3])>,
}

/// Records, while a census runs, what the wait after a pass is bounded by.
pub(super) fn census_bound(runtime: &Runtime<'_>, until: Option<Instant>) {
    WAKE_CENSUS.with(|census| {
        if let Some(census) = census.borrow_mut().as_mut() {
            let named = match until {
                None => "none".to_owned(),
                Some(at) => match runtime.peer_deadlines.head() {
                    Some((head, kind)) if head == at => format!("{kind:?}"),
                    _ => runtime.wait_source(Instant::now(), at).to_owned(),
                },
            };
            census.bound = Some(named);
            let mut capacities = [0; 3];
            for peer in runtime.peers.values() {
                for (sum, capacity) in capacities.iter_mut().zip(peer.io.queue_capacities()) {
                    *sum += capacity;
                }
            }
            census.capacities.push((Instant::now(), capacities));
        }
    });
}

/// Records, while a census runs, the end of a wait: `Some(signalled)`, or
/// `None` for a single-owner poll, ended by its sockets unless its bound
/// passed. `pending`: a signal was pending when the wait began, which
/// therefore did not block.
pub(super) fn census_woke(
    signalled: Option<bool>,
    pending: bool,
    until: Option<Instant>,
    now: Instant,
) {
    WAKE_CENSUS.with(|census| {
        if let Some(census) = census.borrow_mut().as_mut() {
            let bound = census.bound.take().unwrap_or_else(|| "none".to_owned());
            let timed_out = match signalled {
                Some(signalled) => !signalled,
                None => until.is_some_and(|until| now >= until),
            };
            let cause = match (timed_out, signalled) {
                _ if pending => "pending".to_owned(),
                (true, _) => format!("timeout:{bound}"),
                (false, Some(_)) => "signal".to_owned(),
                (false, None) => "event".to_owned(),
            };
            census.wakes.push(CensusWake {
                at: now,
                cause,
                progress: false,
                shrinks: 0,
                before: census.shrinks,
            });
        }
    });
}

/// Records, while a census runs, the end of a pass: it belongs to the
/// last wake-up.
pub(super) fn census_pass(progress: bool) {
    WAKE_CENSUS.with(|census| {
        if let Some(census) = census.borrow_mut().as_mut() {
            let total = census.shrinks;
            if let Some(wake) = census.wakes.last_mut() {
                wake.progress |= progress;
                wake.shrinks = total - wake.before;
            }
        }
    });
}

/// Records, while a census runs, an idle shrink that released `bytes`.
pub(in crate::runtime) fn census_shrink(bytes: usize) {
    WAKE_CENSUS.with(|census| {
        if let Some(census) = census.borrow_mut().as_mut() {
            census.shrinks += 1;
            census.released += bytes;
        }
    });
}
