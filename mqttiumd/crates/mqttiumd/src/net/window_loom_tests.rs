//! Loom harnesses of the exchanges that a connection runs (`window`).
//!
//! The core gives messages while the transport writes them, takes their
//! acknowledgements, and rests when nothing is in the output. The state is the
//! product's, under its lock. The mark that something is in the output changes
//! under that lock, as in `ConnCore::exchanges_moved` and
//! `ConnCore::pop_outgoing_batch_locked`.
//!
//! Bounds: two threads, a window of one, two messages. The property: each message
//! comes once, in its order, and the transport does not rest when one can leave.

use super::*;
use crate::loom_model::model;
use crate::sync::{Arc, AtomicBool, Mutex};
use crate::wake::loom_tests::lost_signal;
use mqttiumd_contract::packet::Qos;

use Ordering::{Acquire, Release};

/// The transport as it is, or with a defect.
#[derive(Clone, Copy, PartialEq)]
enum Transport {
    Product,
    /// It clears the mark once it has left the lock.
    ClearsBehindTheLock,
    /// An acknowledgement lets nobody go on.
    KeepsTheLine,
}

fn output() -> OutgoingState {
    OutgoingState {
        held: false,
        queue: VecDeque::new(),
        admitted: 0,
        tx_alive: true,
        accepting_frames: true,
        exchanges: Some(Box::new(window::Exchanges::new(codec::Version::V5, 1))),
        sent_seen: 0,
        #[cfg(feature = "model-trace")]
        sections: 0,
    }
}

fn every_message_comes(transport: Transport) {
    let message = |number| window_tests::message(number, Qos::AtLeastOnce, 1, false);
    model(move || {
        let output = Arc::new(Mutex::new(output()));
        let pending = Arc::new(AtomicBool::new(false));
        let wake = Wake::new();
        let core = {
            let (output, pending, wake) = (output.clone(), pending.clone(), wake.clone());
            loom::thread::spawn(move || {
                for number in 1..=2 {
                    let mut state = output.lock().unwrap();
                    state.begin_exchange(message(number)).unwrap();
                    let some = !state.queue.is_empty();
                    if some {
                        pending.store(true, Release);
                    }
                    drop(state);
                    if some {
                        wake.wake();
                    }
                }
            })
        };
        let mut come = Vec::new();
        while come.len() < 2 {
            if !pending.load(Acquire) {
                wake.wait_for(None);
                continue;
            }
            let mut state = output.lock().unwrap();
            if let Some(frame) = state.queue.pop_front() {
                assert_eq!(frame.bytes[5..7], [0, 1], "the only identifier");
                state.taken(std::slice::from_ref(&frame));
                come.push(frame.payload.unwrap().as_slice()[3]);
                assert!(state.acknowledged(0x40, &[0, 1]));
                if transport != Transport::KeepsTheLine {
                    state.go_on();
                }
            }
            let some = !state.queue.is_empty();
            if transport == Transport::ClearsBehindTheLock {
                drop(state);
                pending.store(some, Release);
            } else {
                pending.store(some, Release);
                drop(state);
            }
        }
        assert_eq!(come, [1, 2]);
        core.join().unwrap();
    });
}

#[test]
fn loom_each_message_comes_while_the_client_acknowledges() {
    every_message_comes(Transport::Product);
}

#[test]
#[should_panic(expected = "lost signal")]
fn loom_a_mark_cleared_behind_the_lock_mutant_fails() {
    lost_signal(
        "net::window_loom_tests::loom_a_mark_cleared_behind_the_lock_mutant_fails",
        || every_message_comes(Transport::ClearsBehindTheLock),
    );
}

#[test]
#[should_panic(expected = "lost signal")]
fn loom_an_acknowledgement_that_lets_nobody_go_on_mutant_fails() {
    lost_signal(
        "net::window_loom_tests::loom_an_acknowledgement_that_lets_nobody_go_on_mutant_fails",
        || every_message_comes(Transport::KeepsTheLine),
    );
}
