//! The report of a written message wakes the coordinator only while something
//! waits for what the message gives back, its bytes or its place among the
//! frames (`Runtime::tell_if_room_waits`). One case for each that may wait:
//! left out, it would wait until another signal.
use super::page_admission::*;
use super::*;

/// `with_writers`, the journal at its ordinary level: a report that it records
/// wakes the coordinator, whatever waits.
fn with_quiet_reports(
    writers: Writers,
    room: u64,
    reads: usize,
    test: impl FnOnce(&mut Runtime<'_>),
) {
    with_writers(writers, room, reads, |runtime| {
        runtime.events = runtime.events.at_level_for_test(crate::events::Level::Ops);
        test(runtime);
    });
}

/// Passes of the coordinator until it waits with `standing` true.
fn asleep(runtime: &mut Runtime<'_>, standing: impl Fn(&Runtime<'_>) -> bool) {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let now = Instant::now();
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        let end = runtime.end_pass(runtime.progress == before, true, now);
        let Some(until) = end.wait_until() else {
            continue;
        };
        if standing(runtime) && !runtime.wake.is_pending() {
            return;
        }
        assert!(now < deadline, "{}", page_state(runtime, &end));
        let bound = until.map_or(deadline, |until| until.min(deadline));
        runtime.wake.wait_until(Some(bound));
    }
}

/// The message of `held` waits in its output, and nothing else is under way: no
/// frame, no command, no read. The PUBACK of its publisher is a frame too until
/// its report is served, and that message may still be read from the store then.
fn only_its_message_waits(runtime: &Runtime<'_>, held: ConnectionGeneration) -> bool {
    runtime.peers[&held].io.queued_first_bytes().len() == 1
        && runtime.frames.len() == 1
        && runtime.inflight.is_empty()
        && runtime.stored_reads.in_flight.is_empty()
}

/// The output of `held` is let go: the coordinator, which waits, is woken.
fn its_report_wakes(runtime: &mut Runtime<'_>, held: ConnectionGeneration) {
    runtime.peers[&held].io.hold_output(false);
    let deadline = Instant::now() + PATIENCE;
    while !runtime.wake.is_pending() {
        assert!(
            Instant::now() < deadline,
            "the report woke nobody: {}",
            runtime.rest_report()
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// `kib` KiB that end in `last`.
fn long(kib: usize, last: u8) -> Vec<u8> {
    let mut payload = vec![b'0'; kib * 1024];
    *payload.last_mut().unwrap() = last;
    payload
}

/// Serves until `client` has received `count` messages that end in `last`.
fn arrive(runtime: &mut Runtime<'_>, client: &mut TcpStream, count: usize, last: u8) {
    let mut frames = 0;
    let (delivered, end) = served(runtime, PATIENCE, |_| {
        frames += publications(&received(client), last);
        frames == count
    });
    assert!(
        delivered,
        "{frames} received: {}",
        page_state(runtime, &end)
    );
}

/// The read of B lacks the room that the message of A holds.
fn a_read_without_room(writers: Writers) {
    with_quiet_reports(writers, 16, 1, |runtime| {
        let (a, _a_client) = subscriber(runtime, b"room-a", 8, SessionExpiry::Never, b'a');
        let (_, mut b_client) = subscriber(runtime, b"room-b", 8, SessionExpiry::Never, b'b');
        let mut publisher = Publisher::new(runtime, b"room-publisher");
        runtime.peers[&a].io.hold_output(true);
        publisher.publish(runtime, b'a', b"012345678a");
        asleep(runtime, |r| only_its_message_waits(r, a));
        publisher.publish(runtime, b'b', b"0123456789");
        asleep(runtime, |r| r.stored_reads.line.len() == 1);
        its_report_wakes(runtime, a);
        arrive(runtime, &mut b_client, 1, b'9');
    });
}

#[test]
fn threaded_a_report_wakes_for_a_read_without_room() {
    a_read_without_room(Writers::Threaded);
}

#[test]
fn direct_a_report_wakes_for_a_read_without_room() {
    a_read_without_room(Writers::Direct);
}

/// A holds as much as a client may, and has more to read: nobody waits in the
/// line of the reads. It goes on with the reports of its own messages.
fn a_client_at_its_limit(writers: Writers) {
    with_quiet_reports(writers, 160 << 10, 1, |runtime| {
        let (a, mut a_client) = subscriber(runtime, b"limit-a", 8, SessionExpiry::Never, b'a');
        let mut publisher = Publisher::new(runtime, b"limit-publisher");
        runtime.peers[&a].io.hold_output(true);
        for _ in 0..4 {
            publisher.publish(runtime, b'a', &long(40, b'9'));
        }
        asleep(runtime, |r| {
            r.stored_reads.line.is_empty()
                && r.stored_reads.in_flight.is_empty()
                && r.inflight.is_empty()
        });
        its_report_wakes(runtime, a);
        arrive(runtime, &mut a_client, 4, b'9');
    });
}

#[test]
fn threaded_a_report_wakes_for_a_client_at_its_limit() {
    a_client_at_its_limit(Writers::Threaded);
}

#[test]
fn direct_a_report_wakes_for_a_client_at_its_limit() {
    a_client_at_its_limit(Writers::Direct);
}

/// The message of A has the last place among the frames; the answer to a
/// PINGREQ waits for it in the box.
#[test]
fn a_report_wakes_for_an_effect_in_the_box() {
    with_quiet_reports(Writers::Threaded, 1 << 20, 1, |runtime| {
        let (a, _a_client) = subscriber(runtime, b"box-a", 8, SessionExpiry::Never, b'a');
        let (b, mut b_client) = subscriber(runtime, b"box-b", 8, SessionExpiry::Never, b'b');
        let mut publisher = Publisher::new(runtime, b"box-publisher");
        runtime.peers[&a].io.hold_output(true);
        publisher.publish(runtime, b'a', &long(40, b'9'));
        asleep(runtime, |r| only_its_message_waits(r, a));
        runtime.limits.frames = 1;
        runtime.packet(b, 0xc0, Vec::new()).unwrap();
        asleep(runtime, |r| !r.owner.outbox_is_empty());
        its_report_wakes(runtime, a);
        assert_eq!(served_frame(runtime, &mut b_client).0, 0xd0);
    });
}

/// The message of A has the last place among the frames; a retained message
/// for B, whose output was full, waits for it out of the box.
#[test]
fn a_report_wakes_for_a_retained_message() {
    with_quiet_reports(Writers::Threaded, 1 << 20, 1, |runtime| {
        let (a, _a_client) = subscriber(runtime, b"retained-a", 8, SessionExpiry::Never, b'a');
        let (b, mut b_client) = subscriber(runtime, b"retained-b", 8, SessionExpiry::Never, b'b');
        let mut publisher = Publisher::new(runtime, b"retained-publisher");
        let retained = vec![0, 1, b'r', 0, 100, 0, b'v'];
        (runtime.packet(publisher.generation(), 0x33, retained)).unwrap();
        assert_eq!(publisher.next_frame(runtime).0, 0x40);
        runtime.peers[&a].io.hold_output(true);
        publisher.publish(runtime, b'a', &long(40, b'9'));
        asleep(runtime, |r| only_its_message_waits(r, a));
        // The SUBACK takes the last slot of the output of B.
        let (sender, full) = std::sync::mpsc::sync_channel(1);
        let output = std::mem::replace(
            &mut runtime.peers.get_mut(&b).unwrap().io.outgoing,
            sender.into(),
        );
        let subscribe = vec![0, 2, 0, 0, 1, b'r', 0];
        runtime.packet(b, 0x82, subscribe).unwrap();
        asleep(runtime, |r| r.retained_output.pending(b) == 1);
        runtime.limits.frames = 2;
        let suback = full.try_recv().unwrap();
        runtime.peers.get_mut(&b).unwrap().io.outgoing = output;
        asleep(runtime, |r| r.retained_output.pending(b) == 1);
        assert!(runtime.owner.outbox_is_empty() && runtime.frames.len() == 2);
        its_report_wakes(runtime, a);
        assert_eq!(served_frame(runtime, &mut b_client).0, 0x31);
        runtime.peers[&b].io.try_send_outgoing(suback).unwrap();
        assert_eq!(served_frame(runtime, &mut b_client).0, 0x90);
    });
}

/// A's delivery is written while nothing waits: its report wakes nobody. In the
/// same pass, the read of B found no room beside it. The coordinator finds the
/// report before it waits, and B is served.
fn a_report_that_woke_nobody_is_found_before_the_wait(writers: Writers) {
    with_quiet_reports(writers, 16, 1, |runtime| {
        let (a, _a_client) = subscriber(runtime, b"quiet-a", 8, SessionExpiry::Never, b'a');
        let (_, mut b_client) = subscriber(runtime, b"quiet-b", 8, SessionExpiry::Never, b'b');
        let mut publisher = Publisher::new(runtime, b"quiet-publisher");
        runtime.peers[&a].io.hold_output(true);
        publisher.publish(runtime, b'a', b"012345678a");
        // Its frame waits in the output, and the core sleeps with nothing in flight.
        let (quiet, end) = served(runtime, PATIENCE, |r| {
            only_its_message_waits(r, a) && !r.room_wanted
        });
        assert!(quiet, "something waits: {}", page_state(runtime, &end));
        // The report of the PUBACK would wake the coordinator: it is not written.
        (runtime.peers[&publisher.generation()].io).hold_output(true);
        // These passes do not end as those of the loop, which says that B waits.
        publisher.send(runtime, b'b', b"0123456789");
        until(runtime, |r| r.stored_reads.line.len() == 1);
        loop {
            for peer in runtime.peers.values() {
                peer.io.settle_for_test(PATIENCE).unwrap();
            }
            let listed = |peer: &ConnectionGeneration| runtime.ready_peers.holds(peer.get());
            if runtime.pass_runnable(true, true).is_none() && !runtime.peers.keys().any(listed) {
                break;
            }
            runtime.turn_at(Instant::now()).unwrap();
        }
        let _ = runtime.wake.take_sets_for_test();
        let written = runtime.peers[&a].io.written_published();
        runtime.peers[&a].io.hold_output(false);
        // A transport that rests has signalled all that it reported.
        runtime.peers[&a].io.settle_for_test(PATIENCE).unwrap();
        assert_eq!(runtime.peers[&a].io.written_published(), written + 1);
        assert!(runtime.ready_peers.holds(a.get()), "A is not listed");
        // Not `Wake::is_pending`: the writer's thread signals an answer after it
        // gave it, and the coordinator may have taken that answer before.
        let mut sets = runtime.wake.take_sets_for_test();
        sets.retain(|set| !set.site.file().ends_with("writer/turns.rs"));
        assert!(sets.is_empty(), "the report woke the coordinator: {sets:?}");
        let now = Instant::now();
        assert_eq!(
            runtime.end_pass(true, true, now),
            PassEnd::Again(Runnable::Progress)
        );
        let mut frames = Vec::new();
        let (delivered, end) = served(runtime, PATIENCE, |_| {
            frames.extend(received(&mut b_client));
            publications(&frames, b'9') == 1
        });
        assert!(
            delivered,
            "B received {frames:x?}: {}",
            page_state(runtime, &end)
        );
    });
}

#[test]
fn threaded_a_report_that_woke_nobody_is_found_before_the_wait() {
    a_report_that_woke_nobody_is_found_before_the_wait(Writers::Threaded);
}

#[test]
fn direct_a_report_that_woke_nobody_is_found_before_the_wait() {
    a_report_that_woke_nobody_is_found_before_the_wait(Writers::Direct);
}
