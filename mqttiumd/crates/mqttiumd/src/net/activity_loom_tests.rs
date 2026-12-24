//! Loom harnesses of a connection's `activity` flag (ADR 0072): a
//! transport publishes (its pending flag, stored with release) and then
//! raises the flag (`ConnCore::mark_active`), which queues the connection
//! for the coordinator unless the flag is already set; the coordinator,
//! visiting a connection it took from its ready queue, takes the flag
//! (`Connection::take_activity`) and looks at what was published. For
//! every publication and every visit: the publication is read in that
//! visit, or the connection is queued for another one. The connection has
//! a packet already signalled when the harness starts: its flag is set and
//! the coordinator has taken it from the queue.

use std::collections::VecDeque;

use super::{ReadyQueue, raise_activity, take_activity_flag};
use crate::delivery_shard::loom_tests::model;
use crate::sync::{Arc, AtomicBool, AtomicUsize, Mutex, Ordering};
use crate::wake::Wake;
use crate::wake::loom_tests::{lost_signal, model_bounded};

/// One connection: its `activity` flag and a transport's pending flag
/// (`ConnCore::in_pending`).
struct Core {
    activity: AtomicBool,
    pending: AtomicBool,
}

/// The coordinator's ready queue and its `Wake`.
struct Coordinator {
    ready: Mutex<VecDeque<usize>>,
    wake: Wake,
}

/// The transport of connection `id`: publishes, then `mark_active`.
fn publish(core: &Core, id: usize, coordinator: &Coordinator) {
    core.pending.store(true, Ordering::Release);
    if raise_activity(&core.activity) {
        coordinator.ready.lock().unwrap().push_back(id);
    }
    coordinator.wake.wake();
}

/// The coordinator's visit of a connection: takes the flag, then reads
/// the pending flag (`take_activity`, `has_pending`) and consumes what it
/// finds. Returns whether it read a publication.
fn visit(core: &Core) -> bool {
    let _ = take_activity_flag(&core.activity);
    core.pending.load(Ordering::Acquire) && core.pending.swap(false, Ordering::AcqRel)
}

fn activity_seen(transports: usize) {
    let harness = move || {
        let coordinator = Arc::new(Coordinator {
            ready: Mutex::new(VecDeque::new()),
            wake: Wake::new(),
        });
        // A packet already signalled, its connection taken from the queue.
        let cores: Vec<_> = (0..transports)
            .map(|_| {
                Arc::new(Core {
                    activity: AtomicBool::new(true),
                    pending: AtomicBool::new(false),
                })
            })
            .collect();
        let threads: Vec<_> = cores
            .iter()
            .enumerate()
            .map(|(id, core)| {
                let (core, coordinator) = (Arc::clone(core), Arc::clone(&coordinator));
                loom::thread::spawn(move || publish(&core, id, &coordinator))
            })
            .collect();
        let mut seen = 0;
        let mut visits: VecDeque<usize> = (0..transports).collect();
        loop {
            while let Some(id) = visits.pop_front() {
                if visit(&cores[id]) {
                    seen += 1;
                }
            }
            if seen == transports {
                break;
            }
            coordinator.wake.wait_for(None);
            visits.extend(coordinator.ready.lock().unwrap().drain(..));
        }
        for thread in threads {
            thread.join().unwrap();
        }
    };
    if transports > 1 {
        model_bounded(harness);
    } else {
        model(harness);
    }
}

#[test]
fn loom_activity_one_transport_is_visited() {
    activity_seen(1);
}

/// Preemption bound 3 (`model_bounded`).
#[test]
fn loom_activity_two_transports_are_visited() {
    activity_seen(2);
}

/// The publication rule's mutant (`PLANTED_UNFENCED`): without its fences
/// the transport's raise coalesces into the flag already set, and the
/// coordinator's visit misses the publication.
#[test]
#[should_panic(expected = "lost signal")]
fn loom_activity_unfenced_mutant_fails() {
    lost_signal(
        "net::activity_loom_tests::loom_activity_unfenced_mutant_fails",
        || {
            crate::wake::PLANTED_UNFENCED.store(true, std::sync::atomic::Ordering::Relaxed);
            activity_seen(1);
        },
    );
}

/// Two reports of messages that only give room back (`ConnCore::mark_room`),
/// while the coordinator, which said before an earlier wait that nothing waits
/// for room, is about to wait for some (`Runtime::tell_if_room_waits`). It
/// reads both before its wait or is woken from it. `held`: the thread of the
/// transport holds the connection back to the end of its pass
/// (`CoreWakeBatch`), and asks whether room is wanted then.
fn room_seen(held: bool, say: fn(&ReadyQueue) -> bool) {
    model(move || {
        let (ready, wake) = (ReadyQueue::new(), Wake::new());
        ready.want_room(false);
        let activity = Arc::new(AtomicBool::new(false));
        let reports = Arc::new(AtomicUsize::new(0));
        let transport = {
            let (ready, wake) = (ready.clone(), wake.clone());
            let (activity, reports) = (Arc::clone(&activity), Arc::clone(&reports));
            loom::thread::spawn(move || {
                let mut batch = Vec::new();
                for written in 1..=2 {
                    reports.store(written, Ordering::Release);
                    if !raise_activity(&activity) {
                        continue;
                    }
                    if held {
                        batch.push(1);
                        continue;
                    }
                    ready.push(1);
                    if ready.wanted() {
                        wake.wake();
                    }
                }
                if held {
                    ready.push_batch(&mut batch);
                    if ready.wanted() {
                        wake.wake();
                    }
                }
            })
        };
        let mut listed = say(&ready);
        loop {
            if !listed {
                wake.wait_for(None);
            }
            let mut ids = Vec::new();
            ready.drain_into(&mut ids);
            if !ids.is_empty() {
                let _ = take_activity_flag(&activity);
                if reports.load(Ordering::Acquire) == 2 {
                    break;
                }
            }
            listed = false;
        }
        transport.join().unwrap();
    });
}

#[test]
fn loom_a_report_of_room_is_read_before_the_wait_or_ends_it() {
    room_seen(false, |ready| ready.want_room(true));
}

#[test]
fn loom_a_report_of_room_held_back_is_read_before_the_wait_or_ends_it() {
    room_seen(true, |ready| ready.want_room(true));
}

/// Looking at the list before it says that room is wanted, the coordinator
/// misses a report that comes between the two.
#[test]
#[should_panic(expected = "lost signal")]
fn loom_a_look_before_room_is_wanted_mutant_fails() {
    lost_signal(
        "net::activity_loom_tests::loom_a_look_before_room_is_wanted_mutant_fails",
        || {
            room_seen(false, |ready| {
                let listed = !ready.queue.lock().unwrap().is_empty();
                ready.wanted.store(true, Ordering::SeqCst);
                listed
            });
        },
    );
}
