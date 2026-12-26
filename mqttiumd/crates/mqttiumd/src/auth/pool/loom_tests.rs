//! Loom harnesses of the credential checks off the coordinator (ADR 0072):
//! the verdict lane and its wake, the coordinator's gate (`lane_due`)
//! and drain (`AuthState::settle`), and the pool's stop. A Loom condvar
//! wait never times out, so a verdict or a stop lost between a waiter's
//! last check and its sleep is a deadlock, which Loom reports; a mutant
//! that loses one runs in a child process (`wake::loom_tests::lost_signal`).
//!
//! Bounds: at most three threads (the coordinator and the pool's two
//! workers), lanes of two places, two connections from one source, one
//! table generation; a signal of another source pending when a single
//! worker starts, or two workers signalling. Each harness bounds the
//! preemptions of an execution (two or three, stated on it): the
//! interleavings with more were not all explored.

use super::*;
use crate::auth::gate::{AuthState, ListenerAuth, PLANTED_STOP_AT_GONE, Settled};
use crate::auth::passwd::{MAX_ITERATIONS, PasswordFile};
use crate::wake::loom_tests::lost_signal;

/// `delivery_shard::loom_tests::model`, with at most `preemptions`
/// preemptions in each execution: every interleaving within that bound,
/// whatever the environment says.
pub(crate) fn model_preempting<F>(preemptions: usize, f: F)
where
    F: Fn() + Sync + Send + 'static,
{
    let mut builder = loom::model::Builder::new();
    builder.max_permutations = None;
    builder.max_duration = None;
    builder.preemption_bound = Some(preemptions);
    builder.checkpoint_file = None;
    builder.checkpoint_interval = 20_000;
    builder.max_branches = 1_000;
    builder.check(f);
}

fn verdict(n: u64) -> Verdict {
    Verdict {
        connection: ConnectionGeneration::new(n),
        table_generation: 1,
        accepted: Some(true),
    }
}

/// How a worker hands its verdict over; `Code` is `ResultSender::send`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Hand {
    Code,
    /// The wake raised before the verdict is pushed.
    WakeFirst,
    /// The push and the wake alone, as `ResultSender::send` does (run with
    /// `Wake`'s fences left out, `unfenced`).
    NoFence,
}

/// The pool's two workers each push one verdict on the one lane and wake
/// the coordinator: either one's wake may find the other's signal pending
/// and leave it as it is. Bounds: three threads, a lane of two places, two
/// verdicts, two preemptions.
fn two_workers(hand: Hand) {
    model_preempting(2, move || {
        let wake = Wake::new();
        let (sender, lane) = result_lane(2, wake.clone());
        let workers: Vec<_> = (1..=2)
            .map(|n| {
                let sender = sender.clone();
                loom::thread::spawn(move || match hand {
                    Hand::NoFence => {
                        sender.sender.send(verdict(n)).unwrap();
                        sender.wake.wake();
                    }
                    _ => sender.send(verdict(n)).unwrap(),
                })
            })
            .collect();
        drop(sender);
        let mut taken = Vec::new();
        while taken.len() < 2 {
            if let Some(next) = lane.try_next().unwrap() {
                taken.push(next.connection);
                continue;
            }
            wake.wait_until(None);
        }
        for worker in workers {
            worker.join().unwrap();
        }
        taken.sort();
        assert_eq!(
            taken,
            [ConnectionGeneration::new(1), ConnectionGeneration::new(2)]
        );
    });
}

#[test]
fn loom_auth_verdict_lane_of_two_workers_never_loses_wake() {
    two_workers(Hand::Code);
}

#[test]
#[should_panic(expected = "lost signal")]
fn loom_auth_verdict_lane_of_two_workers_without_fence_mutant_fails() {
    lost_signal(
        "auth::pool::loom_tests::loom_auth_verdict_lane_of_two_workers_without_fence_mutant_fails",
        || {
            unfenced();
            two_workers(Hand::NoFence)
        },
    );
}

/// A worker pushes one verdict and wakes the coordinator, which reads the
/// lane, and waits on the wake with no time bound when it finds nothing
/// (`Runtime::turn_from`, `Runtime::after_pass`). Bounds: two threads, a
/// lane of two places, one verdict, three preemptions.
fn verdict_lane(hand: Hand, prior_signal: bool) {
    model_preempting(3, move || {
        let wake = Wake::new();
        if prior_signal {
            wake.wake();
        }
        let (sender, lane) = result_lane(2, wake.clone());
        let worker = loom::thread::spawn(move || match hand {
            Hand::Code => sender.send(verdict(1)).unwrap(),
            Hand::WakeFirst => {
                sender.wake.wake();
                sender.sender.send(verdict(1)).unwrap();
            }
            Hand::NoFence => {
                sender.sender.send(verdict(1)).unwrap();
                sender.wake.wake();
            }
        });
        let taken = loop {
            if let Some(taken) = lane.try_next().unwrap() {
                break taken;
            }
            wake.wait_until(None);
        };
        worker.join().unwrap();
        assert_eq!(taken, verdict(1));
    });
}

#[test]
fn loom_auth_verdict_lane_never_loses_wake() {
    verdict_lane(Hand::Code, false);
}

/// A signal of another source is pending: the worker's wake leaves it as
/// it is, and the coordinator consumes it before its reading.
#[test]
fn loom_auth_verdict_lane_never_loses_wake_behind_a_pending_signal() {
    verdict_lane(Hand::Code, true);
}

/// Without the fence of `ResultSender::send`, the coordinator that
/// consumed the other source's signal may read the lane empty and sleep
/// with the verdict on it.
#[test]
#[should_panic(expected = "lost signal")]
fn loom_auth_verdict_lane_without_fence_mutant_fails() {
    lost_signal(
        "auth::pool::loom_tests::loom_auth_verdict_lane_without_fence_mutant_fails",
        || {
            unfenced();
            verdict_lane(Hand::NoFence, true)
        },
    );
}

#[test]
#[should_panic(expected = "lost signal")]
fn loom_auth_verdict_lane_wake_before_push_mutant_fails() {
    lost_signal(
        "auth::pool::loom_tests::loom_auth_verdict_lane_wake_before_push_mutant_fails",
        || verdict_lane(Hand::WakeFirst, false),
    );
}

/// The mutants of the publication rule: `Wake`'s fences left out
/// (`wake::PLANTED_UNFENCED`, set in the mutant's own child process).
pub(crate) fn unfenced() {
    crate::wake::PLANTED_UNFENCED.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// `alice` / `alice-pw`, one PBKDF2 iteration (made up for the tests).
fn table() -> std::sync::Arc<PasswordFile> {
    let digest = crate::auth::passwd::pbkdf2_sha512(b"alice-pw", &[1; 12], 1);
    let b64 = |bytes: &[u8]| {
        const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let n =
                chunk.iter().fold(0u32, |n, b| (n << 8) | u32::from(*b)) << (8 * (3 - chunk.len()));
            for i in 0..4 {
                if i <= chunk.len() {
                    out.push(A[(n >> (18 - 6 * i)) as usize & 63] as char);
                } else {
                    out.push('=');
                }
            }
        }
        out
    };
    let line = format!("alice:$7$1${}${}", b64(&[1; 12]), b64(&digest[..]));
    std::sync::Arc::new(PasswordFile::parse(line.as_bytes(), MAX_ITERATIONS).unwrap())
}

fn connect() -> crate::codec::Connect {
    crate::codec::Connect {
        version: crate::codec::Version::V5,
        will: None,
        client_id: mqttiumd_contract::packet::SharedBytes::copy_from(b"c", 1).unwrap(),
        clean_start: true,
        expiry: mqttiumd_contract::session::SessionExpiry::OnDisconnect,
        keep_alive: 10,
        max_packet_size: 65_536,
        receive_maximum: 8,
        topic_alias_maximum: 0,
        request_problem_information: true,
        credentials: crate::codec::Credentials {
            user_name: Some("alice".into()),
            password: Some(Zeroizing::new(b"alice-pw".to_vec()).into()),
            flagged: true,
        },
    }
}

/// Two CONNECTs of one source are checked by the pool's two workers; the
/// first connection goes (`forget`) while its check may be queued, running
/// or answered. The coordinator reads the lane only while a verdict may be
/// on it (`lane_due`), settles what it reads, and waits on the wake with no
/// time bound otherwise. The second connection's check is decided in every
/// interleaving, though its verdict may come before its `waiting` entry is
/// written (`AuthState::submit` queues the job first); the first one's
/// verdict, if any, is discarded; the source's slots return to zero.
/// Bounds: three threads (coordinator, two workers), two connections, a
/// queue of two jobs, one table generation, a signal of another source
/// pending at the start, two preemptions.
fn gate(planted: bool) {
    model_preempting(2, move || {
        let wake = Wake::new();
        wake.wake();
        let mut auth = AuthState::new(
            vec![ListenerAuth {
                offered: true,
                allow_anonymous: false,
                passwords: Some(table()),
            }],
            Duration::from_secs(60),
        );
        let source = std::net::IpAddr::from([192, 0, 2, 1]);
        let (gone, live) = (ConnectionGeneration::new(1), ConnectionGeneration::new(2));
        let deadline = crate::mono::now() + Duration::from_secs(60);
        for connection in [gone, live] {
            assert!(
                auth.submit(connection, 0, connect(), Some(source), deadline, &wake)
                    .is_ok()
            );
        }
        auth.forget(gone);
        PLANTED_STOP_AT_GONE.with(|cell| cell.set(planted));
        let decided = 'turns: loop {
            if auth.lane_due() {
                for settled in auth.settle().unwrap() {
                    match settled {
                        Settled::Decided(connection, _, decision) => {
                            assert_eq!(connection, live);
                            break 'turns decision;
                        }
                        Settled::Retry(_) => panic!("one table generation"),
                        Settled::Busy(..) => panic!("a minute is enough"),
                    }
                }
            }
            wake.wait_until(None);
        };
        PLANTED_STOP_AT_GONE.with(|cell| cell.set(false));
        assert!(matches!(
            decided,
            crate::auth::gate::Decision::Admit(crate::security::PeerAuth::User(_))
        ));
        assert!(!auth.has_waiting());
        assert_eq!(auth.source_held_for_test(source), 0);
    });
}

#[test]
fn loom_auth_has_waiting_gate_with_cancelled_peer_and_live_peer() {
    gate(false);
}

/// `settle` stopping at the gone connection's verdict loses the live one's
/// read after it in the same drain.
#[test]
#[should_panic(expected = "lost signal")]
fn loom_auth_has_waiting_gate_stop_at_gone_mutant_fails() {
    lost_signal(
        "auth::pool::loom_tests::loom_auth_has_waiting_gate_stop_at_gone_mutant_fails",
        || gate(true),
    );
}

/// Answers every check at once.
struct AtOnce;

impl Verifier for AtOnce {
    fn check(
        &self,
        _user: &str,
        _password: &[u8],
        _stop: &dyn Fn(u32, u32) -> bool,
    ) -> Option<bool> {
        Some(true)
    }
}

/// How the pool is stopped; `Code` is `Pool::stop`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stop {
    Code,
    /// The workers notified before `stopped` is set.
    NotifyFirst,
}

/// The pool's two workers wait for a job (`work`) while the coordinator
/// stops the pool, with a job queued or running when `job`. Every worker
/// ends and `stop` returns in every interleaving; the job is hashed and
/// answered at most once. Bounds: three threads, a queue of one job, a
/// lane of two places, three preemptions.
fn pool_stop(stop: Stop, job: bool) {
    model_preempting(3, move || {
        let (results, lane) = result_lane(2, Wake::new());
        let mut pool = Pool::<AtOnce>::start(1, results).unwrap();
        if job {
            assert!(
                pool.submit(Job {
                    connection: ConnectionGeneration::new(1),
                    table_generation: 1,
                    table: std::sync::Arc::new(AtOnce),
                    user: kept("alice"),
                    password: kept(Zeroizing::new(b"alice-pw".to_vec())),
                    since: crate::mono::now(),
                    deadline: crate::mono::now() + Duration::from_secs(60),
                    cancel: Arc::new(AtomicBool::new(false)),
                })
                .is_ok()
            );
        }
        match stop {
            Stop::Code => pool.stop(),
            Stop::NotifyFirst => {
                pool.shared.ready.notify_all();
                {
                    let mut queue = pool.shared.lock();
                    queue.stopped = true;
                    queue.jobs.clear();
                }
                for handle in pool.workers.drain(..) {
                    handle.join().unwrap();
                }
            }
        }
        let mut answered = 0_u64;
        while let Ok(Some(_)) = lane.try_next() {
            answered += 1;
        }
        assert!(pool.hashed() <= 1);
        assert_eq!(answered, pool.hashed());
        assert_eq!(pool.queued(), 0);
    });
}

#[test]
fn loom_auth_pool_stop_wakes_waiting_worker() {
    pool_stop(Stop::Code, false);
}

#[test]
fn loom_auth_pool_stop_while_a_job_runs() {
    pool_stop(Stop::Code, true);
}

#[test]
#[should_panic(expected = "lost signal")]
fn loom_auth_pool_stop_notify_before_stopped_mutant_fails() {
    lost_signal(
        "auth::pool::loom_tests::loom_auth_pool_stop_notify_before_stopped_mutant_fails",
        || pool_stop(Stop::NotifyFirst, false),
    );
}

fn job(n: u64, cancel: &Arc<AtomicBool>) -> Job<AtOnce> {
    Job {
        connection: ConnectionGeneration::new(n),
        table_generation: 1,
        table: std::sync::Arc::new(AtOnce),
        user: kept("alice"),
        password: kept(Zeroizing::new(b"alice-pw".to_vec())),
        since: crate::mono::now(),
        deadline: crate::mono::now() + Duration::from_secs(60),
        cancel: Arc::clone(cancel),
    }
}

/// The order in which the coordinator's pool and verdict lane are dropped
/// (`AuthState::pool`, a tuple dropped field by field).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Teardown {
    /// The lane first: a worker waiting for room on it is refused and
    /// ends, then the pool's stop joins it.
    LaneFirst,
    /// The pool first: its stop joins a worker that waits for room on a
    /// lane nobody reads any more.
    PoolFirst,
}

/// The pool's two workers answer two jobs on a lane of ONE place that the
/// coordinator never reads, so the second worker may wait for room when
/// the coordinator drops the pool and the lane. The stop ends in every
/// interleaving only when the lane goes first. Bounds: three threads, a
/// queue of two jobs, a lane of one place, two preemptions.
fn full_lane_teardown(order: Teardown) {
    model_preempting(2, move || {
        let (results, lane) = result_lane(1, Wake::new());
        let pool = Pool::<AtOnce>::start(2, results).unwrap();
        for n in 1..=2 {
            let cancel = Arc::new(AtomicBool::new(false));
            assert!(pool.submit(job(n, &cancel)).is_ok());
        }
        match order {
            Teardown::LaneFirst => drop((lane, pool)),
            Teardown::PoolFirst => drop((pool, lane)),
        }
    });
}

#[test]
fn loom_auth_pool_stop_with_a_full_lane_drops_the_lane_first() {
    full_lane_teardown(Teardown::LaneFirst);
}

/// The pool dropped before its lane: the stop waits for ever on a worker
/// that waits for room on the lane.
#[test]
#[should_panic(expected = "lost signal")]
fn loom_auth_pool_stop_with_a_full_lane_pool_first_mutant_fails() {
    lost_signal(
        "auth::pool::loom_tests::loom_auth_pool_stop_with_a_full_lane_pool_first_mutant_fails",
        || full_lane_teardown(Teardown::PoolFirst),
    );
}

/// A connection goes (`forget`: its cancel flag set, Release) while its
/// check is queued, hashed, or about to be pushed: the worker reads the
/// flag (Acquire) before the hash and again after it, before the push.
/// Whatever it reads, the connection is never decided: a verdict pushed
/// after all is discarded by `settle`, and the source's slot is back at
/// once. Bounds: three threads (coordinator, two workers), one connection,
/// two preemptions.
#[test]
fn loom_auth_cancel_after_the_hash_never_decides() {
    model_preempting(2, || {
        let wake = Wake::new();
        let mut auth = AuthState::new(
            vec![ListenerAuth {
                offered: true,
                allow_anonymous: false,
                passwords: Some(table()),
            }],
            Duration::from_secs(60),
        );
        let source = std::net::IpAddr::from([192, 0, 2, 1]);
        let gone = ConnectionGeneration::new(1);
        let deadline = crate::mono::now() + Duration::from_secs(60);
        assert!(
            auth.submit(gone, 0, connect(), Some(source), deadline, &wake)
                .is_ok()
        );
        auth.forget(gone);
        assert_eq!(auth.source_held_for_test(source), 0);
        assert!(!auth.has_waiting());
        // Whatever the worker pushed or will push decides nothing.
        assert!(auth.settle().unwrap().is_empty());
        let (hashed, dropped) = auth.pool_counts();
        assert!(hashed + dropped <= 1);
        drop(auth);
    });
}
