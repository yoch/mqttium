//! The verdict lane of the password check pool when it is full. The
//! coordinator reads the lane once at the start of a pass, and only when a
//! check was queued since the last read or was pending at it
//! (`AuthState::lane_due`); a pass that takes CONNECTs queues their checks
//! while the workers hash. One long pass can therefore put more verdicts on
//! the lane than it holds before the next read, those of connections that
//! went since included. A worker then waits in `ResultSender::send`. Each
//! case runs the coordinator's side (`AuthState`) as a pass does, without a
//! read between the submissions.
use super::reconcile_schedules::{alice, configure, write_config_of};
use super::*;
use crate::auth::gate::{AuthState, Decision, Settled};
use crate::auth::pool::{MAX_DEPTH, WORKERS};

/// The lane's capacity.
const CAPACITY: u64 = (MAX_DEPTH + WORKERS) as u64;

/// A password-file line for `user`, at two PBKDF2 iterations: a check
/// costs next to nothing, so the workers fill the lane at once.
pub(super) fn cheap_line(user: &str, password: &str) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    fn base64(bytes: &[u8]) -> String {
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let n =
                chunk.iter().fold(0u32, |n, b| (n << 8) | u32::from(*b)) << (8 * (3 - chunk.len()));
            for i in 0..4 {
                if i <= chunk.len() {
                    out.push(ALPHABET[(n >> (18 - 6 * i)) as usize & 63] as char);
                } else {
                    out.push('=');
                }
            }
        }
        out
    }
    let salt: Vec<u8> = (0..12u8).map(|i| i.wrapping_mul(29)).collect();
    let digest = crate::auth::passwd::pbkdf2_sha512(password.as_bytes(), &salt, 2);
    format!("{user}:$7$2${}${}", base64(&salt), base64(&digest[..]))
}

/// The coordinator's side of authentication with alice's cheap line, taken
/// out of the run so that a case owns it.
fn cheap_auth(runtime: &mut Runtime<'_>, directory: &Path) -> AuthState {
    let line = cheap_line("alice", "alice-pw");
    configure(runtime, &write_config_of(directory, &[&line], None));
    std::mem::replace(
        &mut runtime.auth,
        AuthState::new(Vec::new(), CONNECT_DEADLINE),
    )
}

/// Queues alice's checks, as the takes of one pass do, until `until`
/// holds; past a full queue, where a CONNECT would wait for the next read,
/// the next one comes after the workers took a job. Returns the connections
/// queued.
fn queue_checks(
    auth: &mut AuthState,
    runtime: &Runtime<'_>,
    next: &mut ConnectionGeneration,
    until: impl Fn(&AuthState, usize) -> bool,
) -> Vec<ConnectionGeneration> {
    let deadline = Instant::now() + Duration::from_secs(3600);
    let patience = Instant::now() + PATIENCE;
    let mut queued = Vec::new();
    while !until(auth, queued.len()) {
        assert!(
            Instant::now() < patience,
            "{} checks hashed",
            auth.pool_counts().0
        );
        *next = next.checked_next().unwrap();
        let connect = alice(format!("c{}", next.get()).as_bytes(), codec::Version::V5);
        if auth.queued_checks() < auth.depth()
            && auth
                .submit(*next, 0, connect, None, deadline, &runtime.wake)
                .is_ok()
        {
            queued.push(*next);
        } else {
            thread::sleep(Duration::from_micros(200));
        }
    }
    queued
}

/// Waits until the hashes counted stop growing for 200 ms; returns them.
fn hashed_settled(auth: &AuthState) -> u64 {
    let mut last = auth.pool_counts().0;
    loop {
        thread::sleep(Duration::from_millis(200));
        let now = auth.pool_counts().0;
        if now == last {
            return now;
        }
        last = now;
    }
}

/// Verdicts left on the lane by connections that went, then a wave of
/// checks queued before the lane is read: the lane fills and the workers
/// wait with checks still queued. The next pass, which reads the lane,
/// frees them, and every CONNECT of the wave is decided on its own verdict:
/// the wait delays the wave by at most the passes that read it, and decides
/// nothing wrongly.
#[test]
fn orphaned_verdicts_and_a_wave_fill_the_lane_until_the_next_read() {
    with_runtime(128, |runtime, directory| {
        let mut auth = cheap_auth(runtime, directory);
        let mut next = runtime.generation;
        let orphans = 2_000usize;
        let gone = queue_checks(&mut auth, runtime, &mut next, |_, n| n == orphans);
        let patience = Instant::now() + PATIENCE;
        while auth.pool_counts().0 < orphans as u64 {
            assert!(
                Instant::now() < patience,
                "the first checks were not hashed"
            );
            thread::sleep(Duration::from_millis(1));
        }
        thread::sleep(Duration::from_millis(50));
        // Their connections go: the verdicts stay on the lane until the
        // next pass.
        for generation in &gone {
            auth.forget(*generation);
        }
        assert!(!auth.has_waiting());
        // A wave, queued without a read, until more verdicts were hashed
        // than the lane holds.
        let wave = queue_checks(&mut auth, runtime, &mut next, |auth, _| {
            auth.pool_counts().0 > CAPACITY
        });
        let hashed = hashed_settled(&auth);
        // More hashed than the lane holds: a worker holds a verdict in
        // `send`, and no worker hashes past it.
        assert!(
            hashed > CAPACITY && hashed <= CAPACITY + WORKERS as u64,
            "{hashed} hashed of {} queued",
            orphans + wave.len()
        );
        // The next passes read the lane: each CONNECT of the wave is
        // decided once, admitted, and none of those gone is.
        let mut decided = std::collections::HashSet::new();
        let patience = Instant::now() + PATIENCE;
        while decided.len() < wave.len() {
            assert!(
                Instant::now() < patience,
                "{} of {} decided",
                decided.len(),
                wave.len()
            );
            for settled in auth.settle().unwrap() {
                match settled {
                    Settled::Decided(generation, _, decision) => {
                        assert!(
                            matches!(decision, Decision::Admit(_)),
                            "{generation:?} refused"
                        );
                        assert!(wave.contains(&generation), "a gone connection was decided");
                        assert!(decided.insert(generation), "{generation:?} decided twice");
                    }
                    Settled::Retry(generation) => panic!("{generation:?} retried without a reload"),
                    Settled::Busy(generation, _) => panic!("{generation:?} not checked"),
                }
            }
            thread::sleep(Duration::from_millis(1));
        }
        assert!(!auth.has_waiting());
    });
}

/// More checks than the lane holds are answered before a pass reads it, and
/// every one of their connections goes: the lane is full of verdicts that
/// decide nothing, and the workers wait on it. The next pass reads the lane
/// although no CONNECT waits, so that the CONNECT it takes is checked, and
/// its verdict signals the coordinator: no other event, and no deadline, is
/// needed.
#[test]
fn a_lane_full_of_verdicts_of_gone_connections_does_not_hold_the_next_check() {
    with_runtime(128, |runtime, directory| {
        let mut auth = cheap_auth(runtime, directory);
        let mut next = runtime.generation;
        let gone = queue_checks(&mut auth, runtime, &mut next, |auth, _| {
            auth.pool_counts().0 > CAPACITY
        });
        hashed_settled(&auth);
        for generation in &gone {
            auth.forget(*generation);
        }
        runtime.auth = auth;
        // The pass their signals began; it consumed the signals.
        runtime.wake.take_pending();
        runtime.turn_at(Instant::now()).unwrap();
        assert!(!runtime.auth.has_waiting());
        // The workers, let go, end the checks of the gone connections.
        let settled = hashed_settled(&runtime.auth);
        runtime.wake.take_pending();
        next = next.checked_next().unwrap();
        let deadline = Instant::now() + Duration::from_secs(3600);
        assert!(
            runtime
                .auth
                .submit(
                    next,
                    0,
                    alice(b"after-the-gone", codec::Version::V5),
                    None,
                    deadline,
                    &runtime.wake
                )
                .is_ok()
        );
        let patience = Instant::now() + PATIENCE;
        while !runtime.wake.is_pending() {
            assert!(
                Instant::now() < patience,
                "no verdict came: the workers wait on a lane nothing reads \
                 ({settled} checks hashed before, {} now)",
                runtime.auth.pool_counts().0
            );
            thread::sleep(Duration::from_millis(1));
        }
        let decided = runtime.auth.settle().unwrap();
        assert!(
            decided
                .iter()
                .any(|one| matches!(one, Settled::Decided(generation, ..) if *generation == next)),
            "the signal was not the live check's"
        );
        assert!(!runtime.auth.has_waiting());
    });
}

/// More checks than the lane holds are queued and never read: the lane
/// fills, a worker waits to send the next verdict, and the coordinator's
/// side of authentication is dropped, as at the broker's stop. The drop
/// returns within five seconds.
#[test]
fn a_full_verdict_lane_does_not_hold_the_pools_stop() {
    with_runtime(128, |runtime, directory| {
        let mut auth = cheap_auth(runtime, directory);
        let mut next = runtime.generation;
        queue_checks(&mut auth, runtime, &mut next, |auth, _| {
            auth.pool_counts().0 > CAPACITY
        });
        // The worker that hashed past the lane's capacity waits in `send`.
        hashed_settled(&auth);
        let (done, ended) = std::sync::mpsc::channel();
        let _stopper = thread::spawn(move || {
            drop(auth);
            let _ = done.send(());
        });
        assert!(
            ended.recv_timeout(Duration::from_secs(5)).is_ok(),
            "the pool's stop waits for a worker blocked on the full verdict lane"
        );
    });
}
