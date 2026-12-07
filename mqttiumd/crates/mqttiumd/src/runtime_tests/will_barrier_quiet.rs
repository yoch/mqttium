//! A Will barrier the writer's control lane refused waits quietly for a
//! place: while the writer holds the lane, its retry instant, already
//! past, is not due (`will_barrier_due`), so no pass runs again and again
//! for it; the place the writer frees, and that signal alone, sends it.
use super::external_release::{Untick, arrived, released_from_a_wait};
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

/// The time the connections' CONNECT deadline (three seconds) must still
/// leave when the release starts: the refused open's wait is bounded by
/// that deadline, and the signal must end the wait before it.
const CONNECT_LEFT: Duration = Duration::from_secs(1);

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
/// due at once, is refused (`will_barrier_blocked`). For half a second,
/// long after its retry instant passed, no pass of the coordinator may end
/// in a wait for an instant already reached, and it makes no more than a
/// few passes (the tick would make a hundred): its wait is quiet. Then the releasing thread takes
/// the first barrier and withholds it from the writer, so that no answer
/// of the writer exists: the place freed alone must wake the coordinator,
/// before the CONNECT deadline that bounds its wait, and the second barrier must be submitted while the
/// first is still withheld. Both CONNACKs arrive once the lane is
/// forwarded to the writer.
#[test]
fn a_refused_will_barrier_waits_quietly_and_goes_on_the_space_signal() {
    with_runtime(128, |runtime, _| {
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
        // Reach the refusal, then measure the wait it leaves.
        let deadline = Instant::now() + Duration::from_secs(5);
        while !barrier_refused(runtime) {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            super::external_release::round(runtime, Instant::now());
        }
        let quiet = quiet_passes(
            runtime,
            "refused barrier",
            Duration::from_millis(500),
            barrier_refused,
        );
        assert!(
            quiet.spins == 0 && quiet.ticked == 0 && quiet.passes <= 20,
            "the refused barrier's past retry is due again and again: {quiet:?}"
        );
        let seen = Arc::new(AtomicBool::new(false));
        let release = {
            let seen = seen.clone();
            let writer = original.clone();
            move |release: super::external_release::Release| {
                release.released();
                let first = lane.try_recv().expect("the lane holds the first barrier");
                let limit = Instant::now() + PATIENCE;
                while !lane.ready_to_receive() && Instant::now() < limit && !release.over() {
                    thread::sleep(Duration::from_millis(1));
                }
                seen.store(lane.ready_to_receive(), Ordering::SeqCst);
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
                while !release.over() {
                    while let Ok(request) = lane.try_recv() {
                        if !forward(request) {
                            return;
                        }
                    }
                    thread::sleep(Duration::from_millis(1));
                }
            }
        };
        released_from_a_wait(
            runtime,
            "refused barrier",
            CONNECT_LEFT,
            super::external_release::lane_space(),
            barrier_refused,
            release,
            |_| {
                clients
                    .iter_mut()
                    .all(|(client, seen)| arrived(client, seen, 0x20, 1))
            },
        );
        assert!(
            seen.load(Ordering::SeqCst),
            "the refused barrier was not submitted on the place freed alone"
        );
        runtime.writer.threaded_mut().control_sender = original;
    });
}
