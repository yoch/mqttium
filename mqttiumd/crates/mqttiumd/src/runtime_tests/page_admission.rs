//! A read of a session's stored work is admitted before the core emits it
//! (K = 0): its page permit and its room are taken first, or the session
//! waits in the line and the core plans the rest of its work. The command that
//! makes room is never held behind a read.
//!
//! Each case runs on the threaded writer and on the direct store, served
//! as the product's loop serves it, without the coordinator's tick: after
//! each pass the coordinator waits for a signal or the instant its pass
//! named (`served`). The conservation of the permits is checked at each
//! transition of a read by the runtime itself (`check_page_permits`).
use super::*;

/// The two writers a case runs on.
#[derive(Clone, Copy, Debug)]
pub(super) enum Writers {
    Threaded,
    Direct,
}

/// Runs `test` on `writers`, with `room` bytes for the stored messages, the
/// coordinator without its tick, admitting `reads` reads of work at once.
pub(super) fn with_writers(
    writers: Writers,
    room: u64,
    reads: usize,
    test: impl FnOnce(&mut Runtime<'_>),
) {
    let _uncapped = super::peer_deadlines::Uncapped::on();
    OUTGOING_BYTES.with(|bytes| bytes.set(Some(room)));
    let test = |runtime: &mut Runtime<'_>| {
        runtime.set_in_flight_limit(reads);
        test(runtime);
    };
    match writers {
        Writers::Threaded => with_runtime(128, |runtime, _| test(runtime)),
        Writers::Direct => super::settled_wait::with_settling_store(
            Limits::BOUNDED,
            crate::stored_memory::StorageMode::Durable,
            |runtime, _| test(runtime),
        ),
    }
    OUTGOING_BYTES.with(|bytes| bytes.set(None));
}

/// `Runtime::after_pass`, a wait told to the transports as the served loop
/// tells them (`Runtime::end_pass`).
pub(super) fn pass_end(runtime: &mut Runtime<'_>, idle: bool, now: Instant) -> PassEnd {
    let end = runtime.after_pass(idle, true, now);
    if end.wait_until().is_some() && runtime.tell_if_room_waits() {
        return PassEnd::Again(Runnable::Progress);
    }
    end
}

/// Passes of the coordinator as its served loop makes them, without the
/// tick, until `done` holds after a pass or `within` has passed: after a
/// pass that leaves nothing runnable it waits for a signal (a transport,
/// the writer, a release) or the instant the pass named, and for nothing
/// else. Returns whether `done` held, and how the last pass ended.
pub(super) fn served(
    runtime: &mut Runtime<'_>,
    within: Duration,
    mut done: impl FnMut(&mut Runtime<'_>) -> bool,
) -> (bool, PassEnd) {
    let deadline = Instant::now() + within;
    loop {
        let now = Instant::now();
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        let idle = runtime.progress == before;
        let end = pass_end(runtime, idle, now);
        if done(runtime) {
            return (true, end);
        }
        if Instant::now() >= deadline {
            return (false, end);
        }
        if let Some(until) = end.wait_until() {
            let bound = until.map_or(deadline, |until| until.min(deadline));
            runtime.wake.wait_until(Some(bound));
        }
    }
}

/// The frames `client` has received so far, without waiting for more.
pub(super) fn received(client: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut frames = Vec::new();
    let mut first = [0u8; 1];
    client.set_nonblocking(true).unwrap();
    while matches!(client.peek(&mut first), Ok(n) if n > 0) {
        client.set_nonblocking(false).unwrap();
        client.set_read_timeout(Some(PATIENCE)).unwrap();
        frames.push(read_frame(client));
        client.set_nonblocking(true).unwrap();
    }
    client.set_nonblocking(false).unwrap();
    frames
}

/// The QoS 1 PUBLISH frames among `frames` whose payload ends in `last`.
pub(super) fn publications(frames: &[(u8, Vec<u8>)], last: u8) -> usize {
    frames
        .iter()
        .filter(|(kind, body)| kind & 0xf6 == 0x32 && body.last() == Some(&last))
        .count()
}

/// The reads of work charged where they wait, by the effect of their read:
/// in the core's outbox, at the writer, as a page queued in a lane. Each
/// holds one page permit until its page is disposed of.
#[cfg(feature = "test-hooks")]
pub(super) fn charged_reads(runtime: &Runtime<'_>) -> usize {
    let mut effects: Vec<EffectId> = runtime
        .stored_reads
        .in_flight
        .iter()
        .map(|(id, _)| id)
        .collect();
    effects.extend(
        runtime
            .owner
            .outbox()
            .pending()
            .filter(|effect| matches!(effect.effect(), Effect::LoadWork { .. }))
            .map(mqttiumd_core::contract::effects::OwnedEffect::id),
    );
    for page in runtime.inputs.all() {
        if let Input::WorkPage { effect, .. } = page {
            effects.push(*effect);
        }
    }
    effects.sort();
    effects.dedup();
    effects.len()
}

/// What a witness reports of a coordinator that did not deliver.
pub(super) fn page_state(runtime: &Runtime<'_>, end: &PassEnd) -> String {
    format!(
        "{} releases, {} reads, {} page permits, waiting {:?}, outbox {}, end {end:?}; {}",
        runtime.owner.page_room_releases(),
        runtime.stored_reads.in_flight.len(),
        runtime.stored_reads.permits.len(),
        runtime.stored_reads.line,
        runtime.owner.outbox().len(),
        runtime.rest_report()
    )
}

/// A client connected with no Keep Alive, `receive_maximum` and
/// `expiry`, subscribed to `topic` at QoS 1.
pub(super) fn subscriber(
    runtime: &mut Runtime<'_>,
    client_id: &[u8],
    receive_maximum: u16,
    expiry: SessionExpiry,
    topic: u8,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        max_packet_size: codec::ANNOUNCED_PACKET_BYTES,
        receive_maximum,
        expiry,
        ..connect_packet(client_id)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    runtime
        .packet(generation, 0x82, vec![0, 1, 0, 0, 1, topic, 1])
        .unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x90);
    (generation, client)
}

/// A publisher of QoS 1 publications, each acknowledged.
pub(super) struct Publisher {
    generation: ConnectionGeneration,
    client: TcpStream,
    next: u8,
}

impl Publisher {
    pub(super) fn new(runtime: &mut Runtime<'_>, client_id: &[u8]) -> Self {
        let (generation, client) = subscriber(runtime, client_id, 8, SessionExpiry::Never, b'p');
        Self {
            generation,
            client,
            next: 1,
        }
    }

    pub(super) fn generation(&self) -> ConnectionGeneration {
        self.generation
    }

    /// The next frame that the broker sends it.
    pub(super) fn next_frame(&mut self, runtime: &mut Runtime<'_>) -> (u8, Vec<u8>) {
        served_frame(runtime, &mut self.client)
    }

    /// Publishes `payload` to `topic` and waits for its PUBACK.
    pub(super) fn publish(&mut self, runtime: &mut Runtime<'_>, topic: u8, payload: &[u8]) {
        self.send(runtime, topic, payload);
        assert_eq!(self.next_frame(runtime).0, 0x40);
    }

    /// `publish` without the wait.
    pub(super) fn send(&mut self, runtime: &mut Runtime<'_>, topic: u8, payload: &[u8]) {
        let body = [&[0, 1, topic, 0, self.next][..], &[0], payload].concat();
        self.next += 1;
        runtime.packet(self.generation, 0x32, body).unwrap();
    }
}

/// Two reads of work admitted at once: one
/// publication of ten bytes to six subscribers while A's delivery, which its
/// connection has not written, holds eleven of the sixteen bytes for the
/// stored messages. No read has room: every scan waits before its read is
/// emitted. Once A's delivery is written, unacknowledged, the sessions read
/// their pages in turn: every subscriber receives the publication, with no
/// tick, and no more than two reads are charged at any pass.
#[cfg(feature = "test-hooks")]
pub(super) fn six_subscribers_wait_to_read(writers: Writers) {
    with_writers(writers, 16, 2, |runtime| {
        let (a, _a_client) = subscriber(runtime, b"charge-a", 8, SessionExpiry::Never, b'a');
        let mut subscribers = Vec::new();
        for id in [
            &b"charge-b"[..],
            b"charge-c",
            b"charge-d",
            b"charge-e",
            b"charge-f",
            b"charge-g",
        ] {
            subscribers.push(subscriber(runtime, id, 8, SessionExpiry::Never, b'b'));
        }
        let mut publisher = Publisher::new(runtime, b"charge-publisher");
        runtime.peers[&a].io.hold_output(true);
        publisher.publish(runtime, b'a', b"012345678a");
        publisher.publish(runtime, b'b', b"0123456789");
        let mut most = 0;
        let mut waited = false;
        let (_, end) = served(runtime, Duration::from_secs(1), |r| {
            most = most.max(charged_reads(r));
            waited |= !r.stored_reads.line.is_empty();
            false
        });
        let before = page_state(runtime, &end);
        runtime.peers[&a].io.hold_output(false);
        let mut delivered = vec![0; subscribers.len()];
        let (all, end) = served(runtime, PATIENCE, |r| {
            most = most.max(charged_reads(r));
            for (count, (generation, client)) in delivered.iter_mut().zip(subscribers.iter_mut()) {
                for (kind, body) in received(client) {
                    if kind & 0xf6 == 0x32 && body.last() == Some(&b'9') {
                        *count += 1;
                        r.packet(*generation, 0x40, body[3..5].to_vec()).unwrap();
                    }
                }
            }
            delivered.iter().all(|count| *count >= 1)
        });
        assert!(waited, "no scan waited before its read: {before}");
        assert!(
            most <= 2,
            "{most} reads were charged at once, two at most (delivered once A's is written: {delivered:?}): {before}"
        );
        assert!(
            all,
            "{writers:?}: the subscribers received {delivered:?} once A's was written; before it: {before}; now: {}",
            page_state(runtime, &end)
        );
    });
}

/// One read admitted at a time. A's delivery, which its connection has not
/// written, leaves no room; B and C wait to read a publication of theirs. The
/// connection of the first of them ends, and its session with it or not, by its
/// `expiry`: it leaves the line. Once A's delivery is written, the other reads
/// and receives the publication.
pub(super) fn one_that_goes_leaves_the_line_of_the_reads(writers: Writers, expiry: SessionExpiry) {
    with_writers(writers, 16, 1, |runtime| {
        let (a, _a_client) = subscriber(runtime, b"retire-a", 8, SessionExpiry::Never, b'a');
        for client_id in [b"retire-b", b"retire-c"] {
            super::release_path::kept_session(runtime, client_id);
        }
        let (b, mut b_client) = subscriber(runtime, b"retire-b", 8, expiry, b'b');
        let (c, mut c_client) = subscriber(runtime, b"retire-c", 8, expiry, b'b');
        let mut publisher = Publisher::new(runtime, b"retire-publisher");
        runtime.peers[&a].io.hold_output(true);
        publisher.publish(runtime, b'a', b"012345678a");
        publisher.publish(runtime, b'b', b"0123456789");
        let (waits, end) = served(runtime, Duration::from_secs(2), |r| {
            r.stored_reads.line.len() == 2
        });
        assert!(
            waits,
            "the two sessions do not wait to read: {}",
            page_state(runtime, &end)
        );
        let first = [b, c]
            .into_iter()
            .map(|connection| runtime.peers[&connection].session.expect("a session"))
            .find(|&session| runtime.stored_reads.line.is_first(session))
            .expect("one of them is the first");
        let (ended, waiting) = if runtime.owner.connection_of(first) == Some(b) {
            (&mut b_client, &mut c_client)
        } else {
            (&mut c_client, &mut b_client)
        };
        ended.write_all(&[0xe0, 0]).unwrap();
        let (gone, end) = served(runtime, PATIENCE, |r| {
            r.owner.connection_of(first).is_none()
                && r.sessions.holds(first) == (expiry == SessionExpiry::Never)
        });
        assert!(gone, "the first is there: {}", page_state(runtime, &end));
        runtime.peers[&a].io.hold_output(false);
        let mut frames = Vec::new();
        let (delivered, end) = served(runtime, PATIENCE, |_| {
            frames.extend(received(&mut *waiting));
            publications(&frames, b'9') >= 1
        });
        assert!(
            delivered,
            "the waiting subscriber received {frames:x?}: {}",
            page_state(runtime, &end)
        );
    });
}

#[test]
fn threaded_a_retired_session_leaves_the_line_of_the_reads() {
    one_that_goes_leaves_the_line_of_the_reads(Writers::Threaded, SessionExpiry::OnDisconnect);
}

#[test]
fn direct_a_retired_session_leaves_the_line_of_the_reads() {
    one_that_goes_leaves_the_line_of_the_reads(Writers::Direct, SessionExpiry::OnDisconnect);
}

#[test]
fn threaded_a_client_that_leaves_gives_its_place_in_the_line_of_the_reads() {
    one_that_goes_leaves_the_line_of_the_reads(Writers::Threaded, SessionExpiry::Never);
}

#[test]
fn direct_a_client_that_leaves_gives_its_place_in_the_line_of_the_reads() {
    one_that_goes_leaves_the_line_of_the_reads(Writers::Direct, SessionExpiry::Never);
}

/// A's delivery, which its connection has not written, leaves no room, and B
/// waits to read a publication. A's connection ends: its delivery leaves the
/// memory with it, and B reads at once.
fn a_connection_that_ends_gives_its_room(writers: Writers) {
    with_writers(writers, 16, 4, |runtime| {
        let (a, a_client) = subscriber(runtime, b"gives-a", 8, SessionExpiry::Never, b'a');
        let (_b, mut b_client) = subscriber(runtime, b"gives-b", 8, SessionExpiry::Never, b'b');
        let mut publisher = Publisher::new(runtime, b"gives-publisher");
        runtime.peers[&a].io.hold_output(true);
        publisher.publish(runtime, b'a', b"012345678a");
        publisher.publish(runtime, b'b', b"0123456789");
        let (waits, end) = served(runtime, Duration::from_secs(2), |r| {
            r.stored_reads.line.len() == 1
        });
        assert!(waits, "B does not wait: {}", page_state(runtime, &end));
        drop(a_client);
        let mut frames = Vec::new();
        let (delivered, end) = served(runtime, PATIENCE, |_| {
            frames.extend(received(&mut b_client));
            publications(&frames, b'9') == 1
        });
        assert!(
            delivered,
            "{writers:?}: B received {frames:x?}: {}",
            page_state(runtime, &end)
        );
    });
}

#[test]
fn threaded_a_connection_that_ends_gives_its_room() {
    a_connection_that_ends_gives_its_room(Writers::Threaded);
}

#[test]
fn direct_a_connection_that_ends_gives_its_room() {
    a_connection_that_ends_gives_its_room(Writers::Direct);
}

/// A read takes the room of a whole page, 64 KiB, before it is asked for, and
/// there is room for one. B and C wait behind A's long delivery; once it is
/// written one of them reads. Its page has eleven bytes: the room it gives back
/// is that of the other, which reads though nothing more is written.
fn a_page_gives_back_the_room_it_did_not_need(writers: Writers) {
    const PAGE: usize = 64 * 1024;
    with_writers(writers, PAGE as u64 + 40, 4, |runtime| {
        let (a, mut a_client) = subscriber(runtime, b"short-a", 8, SessionExpiry::Never, b'a');
        let (b, mut b_client) = subscriber(runtime, b"short-b", 8, SessionExpiry::Never, b'b');
        let (c, mut c_client) = subscriber(runtime, b"short-c", 8, SessionExpiry::Never, b'b');
        let mut publisher = Publisher::new(runtime, b"short-publisher");
        for held in [a, b, c] {
            runtime.peers[&held].io.hold_output(true);
        }
        publisher.publish(runtime, b'a', &[b'a'; PAGE + 30]);
        publisher.publish(runtime, b'b', b"0123456789");
        let (waits, end) = served(runtime, Duration::from_secs(2), |r| {
            r.stored_reads.line.len() == 2
        });
        assert!(waits, "B and C do not wait: {}", page_state(runtime, &end));
        runtime.peers[&a].io.hold_output(false);
        let mut long = Vec::new();
        let (read, end) = served(runtime, PATIENCE, |r| {
            long.extend(received(&mut a_client));
            r.stored_reads.line.is_empty() && r.stored_reads.in_flight.is_empty()
        });
        assert!(
            read,
            "{writers:?}: one of them still waits: {}",
            page_state(runtime, &end)
        );
        for held in [b, c] {
            runtime.peers[&held].io.hold_output(false);
        }
        let mut frames = [Vec::new(), Vec::new()];
        let (delivered, end) = served(runtime, PATIENCE, |_| {
            frames[0].extend(received(&mut b_client));
            frames[1].extend(received(&mut c_client));
            frames.iter().all(|frames| publications(frames, b'9') == 1)
        });
        assert!(
            delivered,
            "{writers:?}: B and C received {frames:x?}: {}",
            page_state(runtime, &end)
        );
    });
}

#[test]
fn threaded_a_page_gives_back_the_room_it_did_not_need() {
    a_page_gives_back_the_room_it_did_not_need(Writers::Threaded);
}

#[test]
fn direct_a_page_gives_back_the_room_it_did_not_need() {
    a_page_gives_back_the_room_it_did_not_need(Writers::Direct);
}

/// A message longer than the whole room waits behind
/// three short ones that their connections have not written, while short ones
/// keep coming for other sessions. Those wait behind it: it leaves once half
/// of the room is free, and they follow.
fn a_long_message_leaves_before_the_short_ones_that_come_after_it(writers: Writers) {
    with_writers(writers, 64, 4, |runtime| {
        let mut receivers: Vec<_> = (b'0'..b'5')
            .map(|topic| {
                let id = [b't', topic];
                let (generation, client) = subscriber(runtime, &id, 8, SessionExpiry::Never, topic);
                (topic, generation, client)
            })
            .collect();
        let (_, mut long) = subscriber(runtime, b"turn-long", 8, SessionExpiry::Never, b'l');
        let mut publisher = Publisher::new(runtime, b"turn-publisher");
        // Sixteen bytes each, with the topic.
        let short = [b's'; 15];
        for (topic, generation, _) in &receivers[..3] {
            runtime.peers[generation].io.hold_output(true);
            publisher.publish(runtime, *topic, &short);
        }
        publisher.publish(runtime, b'l', &[b'l'; 200]);
        for (topic, _, _) in &receivers[3..] {
            publisher.publish(runtime, *topic, &short);
        }
        let (waits, end) = served(runtime, Duration::from_secs(1), |r| {
            r.stored_reads.line.len() == 3
        });
        assert!(waits, "they do not wait: {}", page_state(runtime, &end));
        let mut frames = received(&mut long);
        assert!(frames.is_empty(), "sent without room: {frames:x?}");
        // The end of the third one is reported: it took more than half.
        runtime.peers[&receivers[2].1].io.hold_output(false);
        let (sent, end) = served(runtime, PATIENCE, |_| {
            frames.extend(received(&mut long));
            publications(&frames, b'l') == 1
        });
        assert!(
            sent,
            "{writers:?}: the long message still waits, half of the room free: {}",
            page_state(runtime, &end)
        );
        for (_, _, client) in &mut receivers[3..] {
            let mut frames = Vec::new();
            let (sent, end) = served(runtime, PATIENCE, |_| {
                frames.extend(received(client));
                publications(&frames, b's') == 1
            });
            assert!(sent, "{writers:?}: {}", page_state(runtime, &end));
        }
        for (_, generation, _) in &receivers[..2] {
            runtime.peers[generation].io.hold_output(false);
        }
    });
}

#[test]
fn threaded_a_long_message_leaves_before_the_short_ones_that_come_after_it() {
    a_long_message_leaves_before_the_short_ones_that_come_after_it(Writers::Threaded);
}

#[test]
fn direct_a_long_message_leaves_before_the_short_ones_that_come_after_it() {
    a_long_message_leaves_before_the_short_ones_that_come_after_it(Writers::Direct);
}

/// With room for one message at a time: two sessions
/// wait to read a message longer than a page, a third one a short message. The
/// first page of a long one is empty, and it is asked for again before the
/// others read: the three leave in the order they came.
fn a_message_longer_than_a_page_keeps_its_place(writers: Writers) {
    with_writers(writers, 1, 4, |runtime| {
        let (held, _held_client) = subscriber(runtime, b"rank-a", 8, SessionExpiry::Never, b'a');
        let mut receivers: Vec<_> = [(b'x', 100 << 10), (b'y', 100 << 10), (b'z', 1)]
            .into_iter()
            .map(|(topic, length)| {
                let id = [b'r', topic];
                let (_, client) = subscriber(runtime, &id, 8, SessionExpiry::Never, topic);
                (topic, length, client)
            })
            .collect();
        let mut publisher = Publisher::new(runtime, b"rank-publisher");
        runtime.peers[&held].io.hold_output(true);
        publisher.publish(runtime, b'a', b"a");
        for (waiting, (topic, length, _)) in (1..).zip(&receivers) {
            publisher.publish(runtime, *topic, &vec![*topic; *length]);
            let (waits, end) = served(runtime, Duration::from_secs(5), |r| {
                r.stored_reads.line.len() == waiting
            });
            assert!(waits, "it does not wait: {}", page_state(runtime, &end));
        }
        runtime.peers[&held].io.hold_output(false);
        let mut order = Vec::new();
        let (all, end) = served(runtime, PATIENCE, |_| {
            for (topic, _, client) in &mut receivers {
                if publications(&received(client), *topic) == 1 {
                    order.push(*topic);
                }
            }
            order.len() == 3
        });
        assert!(all, "{writers:?}: {order:?}: {}", page_state(runtime, &end));
        assert_eq!(order, [b'x', b'y', b'z'], "{writers:?}");
    });
}

#[test]
fn threaded_a_message_longer_than_a_page_keeps_its_place() {
    a_message_longer_than_a_page_keeps_its_place(Writers::Threaded);
}

#[test]
fn direct_a_message_longer_than_a_page_keeps_its_place() {
    a_message_longer_than_a_page_keeps_its_place(Writers::Direct);
}
