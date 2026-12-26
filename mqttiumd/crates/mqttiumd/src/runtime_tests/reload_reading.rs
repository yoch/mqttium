//! The coordinator and the thread that reads the files of a reload: neither
//! waits for the other. In the tests of the coordinator the test is the
//! thread, and answers when it chooses.

use std::sync::mpsc::{Receiver, Sender, channel};

use super::reconcile_schedules::{
    ALICE, BOB, alice, configure, narrowing_rules, records, turns_until, write_config_of,
};
use super::*;
use crate::runtime::reading::{Found, Order, Reading, answer};
use crate::security::{ListenerId, Pair, Served};

#[path = "../../tests/support/certificates.rs"]
mod certificates;

/// The thread's side of a reading: what it is asked, and where it answers.
type Thread = (Receiver<Order>, Sender<Found>);

/// Gives `runtime` the configuration of `conf` and a thread that is the test.
fn read_by_hand(runtime: &mut Runtime<'_>, conf: &Path) -> Thread {
    configure(runtime, conf);
    runtime.reload.no_thread = false;
    let (orders, asked) = channel();
    let (say, found) = channel();
    runtime.reload.reading = Some(Reading {
        orders,
        found,
        asked: 0,
        file: None,
    });
    (asked, say)
}

/// A SIGHUP and the turn that takes it; what the thread is asked.
fn hup(runtime: &mut Runtime<'_>, thread: &Thread) -> Order {
    runtime.reload.request.raise();
    runtime.turn_at(Instant::now()).unwrap();
    thread.0.try_recv().expect("the thread is asked at once")
}

/// The thread reads the file of `order` and hands it over.
fn read(thread: &Thread, order: &Order) {
    let file = order.file.as_ref().expect("a file").read();
    thread.1.send(Found::File(order.number, file)).unwrap();
}

/// `alice` connects as `client`, with her password.
fn entered(runtime: &mut Runtime<'_>, client: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket) = peer(runtime);
    let connect = alice(client, codec::Version::V5);
    runtime.wait_for_credentials(generation, connect).unwrap();
    turns_until(runtime, Instant::now, |r| {
        r.session_requests.is_empty() && r.peers[&generation].connected
    });
    assert_eq!(read_frame(&mut socket).1.get(1), Some(&0), "CONNACK");
    (generation, socket)
}

/// A signal has the files read elsewhere: until they are, the broker serves
/// its clients under the rules in force, and nothing of the reload is begun.
#[test]
fn clients_are_served_while_the_files_are_read() {
    with_runtime(128, |runtime, directory| {
        let conf = write_config_of(directory, &[ALICE, BOB], None);
        let thread = read_by_hand(runtime, &conf);
        let (before, _before) = entered(runtime, b"before");
        write_config_of(directory, &[BOB], None);
        let order = hup(runtime, &thread);
        let (meanwhile, _meanwhile) = entered(runtime, b"meanwhile");
        assert!(runtime.reload.event.is_none() && runtime.reload.pending.is_none());
        assert!(runtime.peers.contains_key(&before));
        read(&thread, &order);
        thread.1.send(Found::Done(order.number)).unwrap();
        turns_until(runtime, Instant::now, |_| {
            records(directory, "policy_reload_completed").len() == 1
        });
        for gone in [before, meanwhile] {
            assert!(!runtime.peers.contains_key(&gone), "a removed user stayed");
        }
        assert!(runtime.reload.reading.is_none(), "the thread is kept");
    });
}

/// What is read during the event of a reload waits for its end, the last file
/// only: two events for three signals.
#[test]
fn the_last_file_read_during_an_event_is_the_next_event() {
    with_runtime(128, |runtime, directory| {
        let conf = write_config_of(directory, &[ALICE, BOB], None);
        let thread = read_by_hand(runtime, &conf);
        // The event cannot end meanwhile.
        runtime.reload.test_deferrals = u32::MAX;
        runtime.reload_begin_rules(narrowing_rules());
        assert!(runtime.reload.event.is_some());
        for users in [&[BOB][..], &[ALICE]] {
            write_config_of(directory, users, None);
            let order = hup(runtime, &thread);
            read(&thread, &order);
            runtime.files_found().unwrap();
            assert!(runtime.reload.pending.is_some());
        }
        runtime.reload.test_deferrals = 0;
        turns_until(runtime, Instant::now, |r| {
            r.reload.event.is_none() && r.reload.pending.is_none()
        });
        assert_eq!(records(directory, "policy_reload_completed").len(), 2);
        let scope = &runtime.auth.scopes()[0];
        assert!(scope.admits(Some(b"alice"), false) && !scope.admits(Some(b"bob"), false));
    });
}

/// A thread that ends before it has read the file is a reload that failed, and
/// the journal says so; what it has read before it ends is applied.
#[test]
fn a_thread_that_ends_without_an_answer_is_a_reload_that_failed() {
    with_runtime(128, |runtime, directory| {
        for read_first in [false, true] {
            let conf = write_config_of(directory, &[ALICE, BOB], None);
            let thread = read_by_hand(runtime, &conf);
            write_config_of(directory, &[BOB], None);
            let order = hup(runtime, &thread);
            if read_first {
                read(&thread, &order);
            }
            drop(thread);
            turns_until(runtime, Instant::now, |r| {
                r.reload.reading.is_none() && r.reload.event.is_none()
            });
            assert_eq!(records(directory, "policy_reload_failed").len(), 1);
            let alice = runtime.auth.scopes()[0].admits(Some(b"alice"), false);
            assert_eq!(alice, !read_first);
        }
    });
}

/// While the thread waits between two readings of a pair that is not whole,
/// here an hour, a new signal is answered at once, its file first; the wait
/// ends too when the broker stops.
#[test]
fn a_signal_ends_the_wait_between_two_readings() {
    with_runtime(128, |runtime, directory| {
        let authority = certificates::Authority::new(directory);
        authority.pair("live");
        let (cert, key) = (directory.join("live.crt"), directory.join("live.key"));
        let served = Served {
            pair: Pair::read(&cert, &key).unwrap(),
            cert: cert.clone(),
            key,
            port: 8883,
            by_file: true,
            authority: None,
        };
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let whole = std::fs::read(&cert).unwrap();
        std::fs::write(&cert, b"").unwrap();
        let (orders, asked) = channel();
        let (say, found) = channel();
        let thread = thread::spawn(move || {
            answer(&asked, Duration::from_secs(3600), |found| {
                say.send(found).unwrap();
            });
        });
        let mut order = |number| {
            let file = runtime.file_to_read();
            let pairs = vec![(ListenerId(0), served.clone())];
            orders
                .send(Order {
                    number,
                    file,
                    pairs,
                })
                .unwrap();
        };
        let next = || found.recv_timeout(PATIENCE).expect("an answer");
        for number in [1, 2] {
            order(number);
            assert!(matches!(next(), Found::File(_, Ok(_))), "order {number}");
        }
        std::fs::write(&cert, whole).unwrap();
        order(3);
        // The second order may have found the pair whole just before.
        while !matches!(next(), Found::File(3, Ok(_))) {}
        let Found::Pair(on, Ok(_)) = next() else {
            panic!("the pair in force is whole again");
        };
        assert_eq!(on, [ListenerId(0)]);
        assert!(matches!(next(), Found::Done(3)));
        std::fs::write(&cert, b"").unwrap();
        order(4);
        assert!(matches!(next(), Found::File(_, Ok(_))));
        drop(orders);
        thread.join().unwrap();
    });
}
