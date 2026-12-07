//! A take-over close needs no place in the writer's control lane: a full
//! lane that refuses an unrelated Will barrier does not keep the barrier
//! pump from closing an incumbent, and the coordinator, which then has
//! nothing it can do before the lane has a place, waits.
use super::release_close::connack;
use super::scalar_waits::{HeldControlLane, Uncapped};
use super::*;

/// One pass of the served loop with no periodic pass, then its wait for
/// a signal or the instant the pass named (bounded by `deadline`):
/// whether the wait was a real one (it did not end at once).
fn served_pass(runtime: &mut Runtime<'_>, deadline: Instant) -> bool {
    let now = Instant::now();
    let before = runtime.progress;
    runtime.turn_at(now).unwrap();
    let end = runtime.after_pass(runtime.progress == before, true, now);
    let Some(until) = end.wait_until() else {
        return false;
    };
    if until.is_some_and(|until| until <= now) {
        return false;
    }
    runtime
        .wake
        .wait_until(Some(until.map_or(deadline, |until| until.min(deadline))));
    true
}

/// A and B connect with one Client Identifier, A's CONNECT first: B waits
/// behind A's open. Once A's open is with the writer, the test holds the
/// writer's control lane full, and X, a lower-numbered connection than B
/// with another Client Identifier, connects: its Will barrier is refused
/// and stays ready to send. A's open then commits, and A is the live
/// incumbent B takes over, which only the barrier pump closes; the pump
/// meets X's barrier first. A's close starts while the lane is still
/// full, and while it stays full the coordinator reaches a wait that does
/// not end at once, instead of a pass after pass for B's due deadline.
/// Once the lane is released, B opens and A has read DISCONNECT 0x8E.
#[test]
fn a_full_control_lane_does_not_hold_a_takeover_close() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let (a, mut a_client) = peer(runtime);
        let (x, _x_client) = peer(runtime);
        let (b, mut b_client) = peer(runtime);
        assert!(a < x && x < b, "the sockets were accepted A, X, B");
        runtime
            .connect(a, connect_packet(b"lane-takeover"))
            .unwrap();
        runtime
            .connect(b, connect_packet(b"lane-takeover"))
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        loop {
            let submitted = runtime
                .session_requests
                .values()
                .any(|request| request.connection == a && request.operation.is_some());
            if (submitted && runtime.owner.outbox_is_empty())
                || runtime.peers.get(&a).is_some_and(|peer| peer.connected)
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "A's open was never submitted; {}",
                runtime.rest_report()
            );
            runtime.turn_at(Instant::now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let lane = HeldControlLane::full(runtime);
        runtime.connect(x, connect_packet(b"lane-other")).unwrap();
        assert!(
            runtime
                .will_connects
                .get(&x)
                .is_some_and(|pending| !pending.awaiting),
            "X's barrier was not refused by the full lane"
        );
        let a_closing = |runtime: &Runtime<'_>| {
            runtime
                .peers
                .get(&a)
                .is_none_or(|peer| peer.closing().is_some())
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut passes = 0usize;
        while !a_closing(runtime) && Instant::now() < deadline {
            passes += 1;
            served_pass(runtime, deadline);
        }
        assert!(
            a_closing(runtime),
            "A's take-over close did not start while the lane was full ({passes} passes); {}",
            runtime.rest_report()
        );
        // The lane stays full: the coordinator must reach a real wait.
        let deadline = Instant::now() + Duration::from_millis(300);
        let mut passes = 0usize;
        let mut waited = false;
        while Instant::now() < deadline {
            passes += 1;
            waited |= served_pass(runtime, deadline);
            if passes > 200 {
                break;
            }
        }
        assert!(
            waited && passes <= 200,
            "with the lane full the coordinator spins: {passes} passes in 300 ms, \
             a real wait {waited}; {}",
            runtime.rest_report()
        );
        lane.release(runtime);
        let mut a_frames = Vec::new();
        let mut b_frames = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while connack(&b_frames).is_none() && Instant::now() < deadline {
            served_pass(
                runtime,
                (Instant::now() + Duration::from_millis(10)).min(deadline),
            );
            a_frames.extend(super::page_admission::received(&mut a_client));
            b_frames.extend(super::page_admission::received(&mut b_client));
        }
        a_frames.extend(super::page_admission::received(&mut a_client));
        assert!(
            connack(&b_frames).is_some(),
            "B never opened: {b_frames:?}; {}",
            runtime.rest_report()
        );
        assert!(
            a_frames
                .iter()
                .any(|(kind, body)| *kind == 0xe0 && body.first() == Some(&0x8e)),
            "A was not taken over: {a_frames:?}"
        );
        runtime.will_connects.remove(&x);
    });
}
