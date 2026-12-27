//! Loom harnesses of the point that a lane waits for in the output of its
//! connection (`live::Output`).
//!
//! The core gives messages, asks for a point if one has to wait, and sleeps.
//! The transport says how far it has got, and wakes the core if that takes it
//! to the point. Whichever comes first, the core sees that the output has got
//! there, or is woken for it.

use mqttiumd_contract::live::{Freed, Held, OutputMark};

use super::ReadyQueue;
use super::live::{NONE, Output, PASSED};
use crate::loom_model::model;
use crate::sync::{Arc, Ordering, fence};
use crate::wake::Wake;
use crate::wake::loom_tests::lost_signal;

type Ask = fn(&Output, OutputMark) -> Option<OutputMark>;
type Left = fn(&Output, OutputMark) -> bool;

fn mark(messages: u16) -> OutputMark {
    OutputMark::new(messages, u64::from(messages) * 10)
}

/// The transport writes the messages of `turns`, one turn each, while the core
/// waits for each point of `asked`, one after the other.
fn waits(turns: &'static [u16], asked: &'static [u16], ask: Ask, left: Left) {
    model(move || {
        let (output, wake) = (Arc::new(Output::new()), Wake::new());
        let transport = {
            let (output, wake) = (Arc::clone(&output), wake.clone());
            loom::thread::spawn(move || {
                for messages in turns {
                    if left(&output, mark(*messages)) {
                        wake.wake();
                    }
                }
            })
        };
        for point in asked.iter().map(|messages| mark(*messages)) {
            let mut gone = ask(&output, point);
            while gone.is_none() {
                wake.wait_for(None);
                gone = output.passed();
            }
            assert!(gone.is_some_and(|gone| gone.reaches(point)));
            assert!(output.passed().is_none(), "it is said once");
        }
        transport.join().unwrap();
    });
}

#[test]
fn loom_a_client_that_waits_is_served_or_wakes_the_core() {
    waits(&[1], &[1], Output::ask, Output::left);
    waits(&[1, 1], &[2], Output::ask, Output::left);
}

/// The core sleeps while a message waits for the memory of the others: the
/// transport that gives some back wakes it, or it was seen before.
fn waits_for_memory(looks: fn(&ReadyQueue) -> Freed) {
    model(move || {
        let (ready, wake) = (ReadyQueue::new(), Wake::new());
        ready.want_room(false);
        let transport = {
            let (ready, wake) = (std::sync::Arc::clone(&ready), wake.clone());
            loom::thread::spawn(move || {
                ready.live.add(Freed {
                    exchanges: Held {
                        bytes: 10,
                        ..Held::default()
                    },
                    ..Freed::default()
                });
                Output::new().left(mark(1));
                if ready.wanted() {
                    wake.wake();
                }
            })
        };
        ready.want_room(true);
        if looks(&ready).exchanges == Held::default() {
            while ready.live.freed().exchanges == Held::default() {
                wake.wait_for(None);
            }
        }
        transport.join().unwrap();
    });
}

#[test]
fn loom_what_is_given_back_is_seen_or_wakes_the_core() {
    waits_for_memory(ReadyQueue::want_live);
}

#[test]
#[should_panic(expected = "lost signal")]
fn loom_what_is_given_back_without_a_fence_mutant_fails() {
    lost_signal(
        "net::live_loom_tests::loom_what_is_given_back_without_a_fence_mutant_fails",
        || waits_for_memory(|ready| ready.live.freed()),
    );
}

/// `Output::ask`, with an exchange in place of its store, at the ordering of
/// that store. Loom 0.7.3 lets a store of one thread fall between the value that
/// the exchange of another reads and the one that it writes, which the language
/// forbids (`Output::takes`). Two exchanges it puts one after the other.
fn asks_by_exchange(output: &Output, point: OutputMark) -> Option<OutputMark> {
    let asked = point.to_bits() | OutputMark::FLAG;
    output.point.swap(asked, Ordering::Release);
    fence(Ordering::SeqCst);
    let gone = output.gone();
    (gone.reaches(point) && output.takes(asked, NONE)).then_some(gone)
}

/// The core asks for a point beside a transport that is taking it to an
/// earlier one, which nobody waits for any more: a message was refused, or a
/// new one came.
fn asks_again(left: Left) {
    model(move || {
        let (output, wake) = (Arc::new(Output::new()), Wake::new());
        assert!(output.ask(mark(1)).is_none());
        let transport = {
            let (output, wake) = (Arc::clone(&output), wake.clone());
            loom::thread::spawn(move || {
                for _ in 0..2 {
                    if left(&output, mark(1)) {
                        wake.wake();
                    }
                }
            })
        };
        let mut gone = asks_by_exchange(&output, mark(2));
        while gone.is_none_or(|gone| !gone.reaches(mark(2))) {
            wake.wait_for(None);
            gone = output.passed();
        }
        transport.join().unwrap();
    });
}

#[test]
fn loom_a_newer_point_is_kept() {
    asks_again(Output::left);
}

/// The core reads how far the output has got before it stores the point, and
/// not again.
fn does_not_read_again(output: &Output, point: OutputMark) -> Option<OutputMark> {
    let gone = output.gone();
    let asked = point.to_bits() | OutputMark::FLAG;
    output.point.store(asked, Ordering::Release);
    fence(Ordering::SeqCst);
    gone.reaches(point).then_some(gone)
}

/// The core reads it again, with nothing that orders the two.
fn asks_without_a_fence(output: &Output, point: OutputMark) -> Option<OutputMark> {
    let asked = point.to_bits() | OutputMark::FLAG;
    output.point.store(asked, Ordering::Release);
    let gone = output.gone();
    (gone.reaches(point) && output.takes(asked, NONE)).then_some(gone)
}

/// The transport reads the point before it says how far it has got.
fn reads_the_point_first(output: &Output, more: OutputMark) -> bool {
    let asked = output.point.load(Ordering::Acquire);
    fence(Ordering::SeqCst);
    let gone = further(output, more);
    asked & OutputMark::FLAG != 0
        && gone.reaches(OutputMark::from_bits(asked))
        && output.takes(asked, PASSED)
}

/// The transport takes back whatever point is there.
fn erases_a_newer_point(output: &Output, more: OutputMark) -> bool {
    let gone = further(output, more);
    fence(Ordering::SeqCst);
    let asked = output.point.load(Ordering::Acquire);
    let passed = asked & OutputMark::FLAG != 0 && gone.reaches(OutputMark::from_bits(asked));
    if passed {
        output.point.store(PASSED, Ordering::Release);
    }
    passed
}

fn further(output: &Output, more: OutputMark) -> OutputMark {
    let (messages, bytes) = more.since(OutputMark::default());
    let gone = output.gone().plus(messages, bytes);
    output.gone.store(gone.to_bits(), Ordering::Release);
    gone
}

#[test]
#[should_panic(expected = "lost signal")]
fn loom_an_output_not_read_again_mutant_fails() {
    lost_signal(
        "net::live_loom_tests::loom_an_output_not_read_again_mutant_fails",
        || waits(&[1], &[1], does_not_read_again, Output::left),
    );
}

#[test]
#[should_panic(expected = "lost signal")]
fn loom_a_point_read_too_early_mutant_fails() {
    lost_signal(
        "net::live_loom_tests::loom_a_point_read_too_early_mutant_fails",
        || waits(&[1], &[1], Output::ask, reads_the_point_first),
    );
}

#[test]
#[should_panic(expected = "lost signal")]
fn loom_a_newer_point_erased_mutant_fails() {
    lost_signal(
        "net::live_loom_tests::loom_a_newer_point_erased_mutant_fails",
        || asks_again(erases_a_newer_point),
    );
}

#[test]
#[should_panic(expected = "lost signal")]
fn loom_a_point_without_a_fence_mutant_fails() {
    lost_signal(
        "net::live_loom_tests::loom_a_point_without_a_fence_mutant_fails",
        || waits(&[1], &[1], asks_without_a_fence, Output::left),
    );
}
