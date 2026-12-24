//! A Will barrier the writer's control lane refused waits quietly for a
//! place: while the writer holds the lane, its retry instant, already
//! past, is not due (`will_barrier_due`), so no pass runs again and again
//! for it; the place the writer frees, and that signal alone, sends it.
use super::external_release::{Untick, arrived, lane_space};
use super::*;
use std::sync::atomic::AtomicBool;

/// What the coordinator did while a refusal stood (`quiet_passes`).
#[derive(Debug)]
pub(super) struct Quiet {
    /// The passes made.
    pub(super) passes: usize,
    /// The passes that made no progress and ended in a wait whose instant
    /// was already reached: a pass again and again for a past instant.
    pub(super) spins: usize,
    /// The waits the tick bounded (`tick_obligation`), with the tick off.
    pub(super) ticked: usize,
}

/// Serves the coordinator as its loop does, without the tick, for
/// `within`, `standing` required after every pass. A wait that only a
/// signal or a genuine instant ends lets a few passes run in that time;
/// the 20 ms tick, or an instant already past, makes dozens.
pub(super) fn quiet_passes(
    runtime: &mut Runtime<'_>,
    what: &str,
    within: Duration,
    standing: impl Fn(&Runtime<'_>) -> bool,
) -> Quiet {
    let _untick = Untick::on();
    let deadline = Instant::now() + within;
    let mut quiet = Quiet {
        passes: 0,
        spins: 0,
        ticked: 0,
    };
    loop {
        let now = Instant::now();
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        let idle = runtime.progress == before;
        let end = runtime.after_pass(idle, true, now);
        quiet.passes += 1;
        assert!(
            standing(runtime),
            "{what}: released while held; {}",
            runtime.rest_report()
        );
        quiet.ticked += usize::from(runtime.tick_obligation().is_some());
        let until = end.wait_until();
        if idle && matches!(until, Some(Some(until)) if until <= now) {
            quiet.spins += 1;
        }
        if Instant::now() >= deadline {
            return quiet;
        }
        if let Some(until) = until {
            let bound = until.map_or(deadline, |until| until.min(deadline));
            runtime.wake.wait_until(Some(bound));
        }
    }
}

/// How far the frozen clock moves past the barriers' retry instant: well
/// short of the connections' CONNECT deadline (three seconds), which it
/// never reaches.
const PAST_RETRY: Duration = Duration::from_millis(1500);

/// Whether a barrier refused by the full control lane is pending: one
/// connection's open is not with the writer, and the lane refused it.
fn barrier_refused(runtime: &Runtime<'_>) -> bool {
    runtime.will_barrier_blocked
        && runtime
            .will_connects
            .values()
            .any(|pending| !pending.awaiting)
}

/// The coordinator's control lane, built as the writer builds it
/// (`writer::owner_request_lanes`) but of one place, is held: nothing
/// reads it. A first client's Will barrier fills it; a second client's,
/// due at once, is refused (`will_barrier_blocked`). The coordinator's
/// clock is frozen before either connection is accepted and only moved by
/// the case, so that no host delay reaches the CONNECT deadline: moved
/// past the barriers' retry instant, short of that deadline, the passes
/// must leave the refusal standing, owe no tick and end in a wait for a
/// future instant, not for the retry already reached. Then a releasing
/// thread takes the first barrier and withholds it from the writer, so
/// that no answer of the writer exists: the coordinator, in a real wait
/// with a wall-clock watchdog, must be woken, the lane's space signal
/// (`lane_space`) among the signals, and the second barrier must reach
/// the lane while the first is still withheld. Both CONNACKs arrive once
/// the lane is forwarded to the writer, the clock still where it was.
#[test]
fn a_refused_will_barrier_waits_quietly_and_goes_on_the_space_signal() {
    with_runtime(128, |runtime, _| {
        let _untick = Untick::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let requests = crate::wake::Wake::new();
        let (_business, (held, lane)) =
            crate::writer::owner_request_lanes(1, 1, &requests, &runtime.wake);
        let original = std::mem::replace(&mut runtime.writer.threaded_mut().control_sender, held);
        let mut clients = Vec::new();
        for client_id in [&b"quiet-barrier-first"[..], b"quiet-barrier-second"] {
            let (generation, client) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                ..connect_packet(client_id)
            };
            runtime.connect(generation, connect).unwrap();
            clients.push((client, Vec::new()));
        }
        let watchdog = Instant::now() + PATIENCE;
        while !barrier_refused(runtime) {
            assert!(Instant::now() < watchdog, "{}", runtime.rest_report());
            super::external_release::round(runtime, clock.now());
        }
        // Past the retry instant, short of the CONNECT deadline: the
        // passes end in a wait for a future instant, the refusal standing.
        clock.advance(PAST_RETRY);
        let now = clock.now();
        assert!(
            runtime
                .will_connects
                .values()
                .all(|pending| pending.retry_at.is_none_or(|at| at < now)),
            "a barrier's retry instant is not past"
        );
        let mut passes = 0;
        loop {
            let before = runtime.progress;
            runtime.turn_at(now).unwrap();
            let idle = runtime.progress == before;
            let end = runtime.after_pass(idle, true, now);
            passes += 1;
            assert!(
                barrier_refused(runtime),
                "released while held; {}",
                runtime.rest_report()
            );
            assert_eq!(runtime.tick_obligation(), None, "a tick bounds the wait");
            if let Some(until) = end.wait_until() {
                assert!(
                    until.is_none_or(|until| until > now),
                    "the refused barrier's past retry is due again: a wait for {:?} before now",
                    until.map(|until| now.saturating_duration_since(until))
                );
                break;
            }
            assert!(passes < 20, "{passes} passes without a wait");
        }
        let seen = Arc::new(std::sync::Mutex::new(None));
        let over = Arc::new(AtomicBool::new(false));
        let _ = runtime.wake.take_sets_for_test();
        let releaser = {
            let (seen, over, writer) = (seen.clone(), over.clone(), original.clone());
            thread::spawn(move || {
                let first = lane.try_recv().expect("the lane holds the first barrier");
                let limit = Instant::now() + PATIENCE;
                while !lane.ready_to_receive() && Instant::now() < limit {
                    thread::sleep(Duration::from_millis(1));
                }
                *seen.lock().unwrap() = Some(lane.ready_to_receive());
                let forward = |mut request| loop {
                    match writer.try_send(request) {
                        Ok(()) => return true,
                        Err(TrySendError::Full(back)) => {
                            request = back;
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(TrySendError::Disconnected(_)) => return false,
                    }
                };
                if !forward(first) {
                    return;
                }
                while !over.load(Ordering::SeqCst) {
                    while let Ok(request) = lane.try_recv() {
                        if !forward(request) {
                            return;
                        }
                    }
                    thread::sleep(Duration::from_millis(1));
                }
            })
        };
        // Real waits, which only a signal ends before the watchdog; the
        // passes between them at the frozen instant.
        let mut sets = Vec::new();
        let watchdog = Instant::now() + PATIENCE;
        'waits: loop {
            let signalled = runtime.wake.wait_until(Some(watchdog));
            assert!(
                signalled,
                "no signal ended the wait after the release; {}",
                runtime.rest_report()
            );
            sets.extend(runtime.wake.take_sets_for_test());
            loop {
                let before = runtime.progress;
                runtime.turn_at(now).unwrap();
                let idle = runtime.progress == before;
                let end = runtime.after_pass(idle, true, now);
                if !barrier_refused(runtime) {
                    break 'waits;
                }
                if let Some(until) = end.wait_until() {
                    assert!(until.is_none_or(|until| until > now), "a past instant");
                    break;
                }
            }
        }
        let space = lane_space();
        while !sets
            .iter()
            .any(|set| set.site.file().ends_with(space.0) && set.site.line() == space.1)
        {
            assert!(
                Instant::now() < watchdog,
                "the barrier went on without the lane's space signal ({}:{}); the sets: {:?}",
                space.0,
                space.1,
                sets.iter().map(ToString::to_string).collect::<Vec<_>>()
            );
            thread::sleep(Duration::from_millis(1));
            sets.extend(runtime.wake.take_sets_for_test());
        }
        let submitted = loop {
            if let Some(submitted) = *seen.lock().unwrap() {
                break submitted;
            }
            assert!(
                Instant::now() < watchdog,
                "the releasing thread did not decide"
            );
            thread::sleep(Duration::from_millis(1));
        };
        assert!(
            submitted,
            "the refused barrier was not submitted on the place freed alone"
        );
        // Both CONNACKs, the clock still at the same instant.
        let watchdog = Instant::now() + PATIENCE;
        loop {
            let before = runtime.progress;
            runtime.turn_at(now).unwrap();
            let idle = runtime.progress == before;
            let end = runtime.after_pass(idle, true, now);
            if clients
                .iter_mut()
                .all(|(client, seen)| arrived(client, seen, 0x20, 1))
            {
                break;
            }
            assert!(
                Instant::now() < watchdog,
                "a CONNACK is missing; {}",
                runtime.rest_report()
            );
            if end.wait_until().is_some() {
                runtime
                    .wake
                    .wait_until(Some(Instant::now() + Duration::from_millis(10)));
            }
        }
        assert_eq!(clock.now(), now, "the clock moved");
        over.store(true, Ordering::SeqCst);
        releaser.join().unwrap();
        runtime.writer.threaded_mut().control_sender = original;
    });
}
