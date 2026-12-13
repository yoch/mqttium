//! A read of a session's stored work is admitted before the core emits it
//! (K = 0): its page permit is taken first, or the session waits for one
//! and the core plans the rest of its work. A page parked for the payload
//! cache keeps its permit; the command that frees the cache is never held
//! behind a read.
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

/// Runs `test` on `writers`, the payload cache holding `cache` bytes, the
/// coordinator without its tick, admitting `reads` reads of work at once.
pub(super) fn with_writers(
    writers: Writers,
    cache: u64,
    reads: usize,
    test: impl FnOnce(&mut Runtime<'_>),
) {
    let _uncapped = super::peer_deadlines::Uncapped::on();
    PAYLOAD_BYTES.with(|bytes| bytes.set(Some(cache)));
    let test = |runtime: &mut Runtime<'_>| {
        runtime.set_in_flight_limit(reads);
        test(runtime);
    };
    match writers {
        Writers::Threaded => with_runtime(128, |runtime, _| test(runtime)),
        Writers::Direct => super::settled_wait::with_settling_store(
            Limits::BOUNDED,
            crate::writer::StorageMode::Durable,
            |runtime, _| test(runtime),
        ),
    }
    PAYLOAD_BYTES.with(|bytes| bytes.set(None));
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
        let end = runtime.after_pass(idle, true, now);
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
/// in the core's outbox, at the writer, as a page queued in a lane or
/// parked for the payload cache. Each holds one page permit until its
/// page is disposed of.
#[cfg(feature = "test-hooks")]
pub(super) fn charged_reads(runtime: &Runtime<'_>) -> usize {
    let mut effects: Vec<EffectId> = runtime.work_reads.iter().map(|(id, _)| id).collect();
    effects.extend(
        runtime
            .owner
            .outbox()
            .pending()
            .filter(|effect| matches!(effect.effect(), Effect::LoadWork { .. }))
            .map(mqttiumd_core::contract::effects::OwnedEffect::id),
    );
    for page in runtime.inputs.all().chain(runtime.parked_pages.iter()) {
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
        "room {:?}, {} parked, {} reads, {} page permits, waiting {:?}, outbox {}, end {end:?}; {}",
        runtime.owner.work_page_room(),
        runtime.parked_pages.len(),
        runtime.work_reads.len(),
        runtime.page_permits.len(),
        runtime.page_waiters,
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

    /// Publishes `payload` to `topic` and waits for its PUBACK.
    pub(super) fn publish(&mut self, runtime: &mut Runtime<'_>, topic: u8, payload: &[u8]) {
        let body = [&[0, 1, topic, 0, self.next][..], &[0], payload].concat();
        self.next += 1;
        runtime.packet(self.generation, 0x32, body).unwrap();
        assert_eq!(served_frame(runtime, &mut self.client).0, 0x40);
    }
}

/// Without delivery shards, two reads of work admitted at once: one
/// publication of ten bytes to six subscribers while A's unacknowledged
/// delivery of ten bytes holds ten of the sixteen bytes of the payload
/// cache. No page fits: the first two reads are parked with their
/// permits, and the third and later scans wait before their read is
/// emitted. A's PUBACK, whose finish releases the cache, is not held
/// behind a read: it commits, the parked pages fit, their permits return,
/// and the waiting sessions read their pages in turn, each subscriber's
/// acknowledgement making room for the next page. Every subscriber
/// receives the publication, with no tick, and no more than two reads are
/// charged at any pass.
#[cfg(feature = "test-hooks")]
pub(super) fn six_subscribers_wait_for_page_permits(writers: Writers) {
    with_writers(writers, 16, 2, |runtime| {
        let (a, mut a_client) = subscriber(runtime, b"charge-a", 8, SessionExpiry::Never, b'a');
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
        publisher.publish(runtime, b'a', b"012345678a");
        let (kind, body) = served_frame(runtime, &mut a_client);
        assert_eq!(kind & 0xf6, 0x32, "A's QoS 1 PUBLISH");
        let packet_id = body[3..5].to_vec();
        publisher.publish(runtime, b'b', b"0123456789");
        let mut most = 0;
        let mut waited = false;
        let (_, end) = served(runtime, Duration::from_secs(2), |r| {
            most = most.max(charged_reads(r));
            waited |= !r.page_waiters.is_empty();
            false
        });
        let parked = runtime.parked_pages.len();
        let before = page_state(runtime, &end);
        runtime.packet(a, 0x40, packet_id).unwrap();
        let mut delivered = vec![0; subscribers.len()];
        let (all, end) = served(runtime, PATIENCE, |r| {
            most = most.max(charged_reads(r));
            // Each subscriber acknowledges what it receives: its delivery
            // then leaves the cache to the next page.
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
        assert!(
            parked >= 1,
            "no page was parked for the payload cache: {before}"
        );
        assert!(
            waited,
            "no scan waited for a page permit before its read: {before}"
        );
        assert!(
            most <= 2,
            "{most} reads were charged at once, two at most (delivered after A's PUBACK: {delivered:?}): {before}"
        );
        assert!(
            all,
            "{writers:?}: the subscribers received {delivered:?} after A's PUBACK; before it: {before}; now: {}",
            page_state(runtime, &end)
        );
    });
}

/// One read admitted at a time. S (Receive Maximum 1) resumes a session
/// holding two publications, of one and six bytes: one page reads both,
/// the first is sent and the second stays in the payload cache. T's page
/// of twelve bytes does not fit (seven plus twelve over sixteen) and is
/// parked with the only permit. S's PUBACK makes its cached publication
/// runnable while no page permit is free: it is claimed and sent all the
/// same, T's page still parked (six plus twelve over sixteen). S's second
/// PUBACK frees the cache: T's page fits, its permit returns, and S reads
/// and receives a third publication.
pub(super) fn cached_work_runs_while_no_page_permit_is_free(writers: Writers) {
    with_writers(writers, 16, 1, |runtime| {
        let (s, mut s_client) = subscriber(runtime, b"cached-s", 1, SessionExpiry::Never, b's');
        s_client.write_all(&[0xe0, 0]).unwrap();
        until(runtime, |r| !r.peers.contains_key(&s));
        drop(s_client);
        let (_, mut t_client) = subscriber(runtime, b"cached-t", 8, SessionExpiry::Never, b't');
        let mut publisher = Publisher::new(runtime, b"cached-publisher");
        publisher.publish(runtime, b's', b"1");
        publisher.publish(runtime, b's', b"222222");
        // S resumes: one page reads both publications.
        let (s, mut s_client) = {
            let (generation, mut client) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                receive_maximum: 1,
                ..connect_packet(b"cached-s")
            };
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20);
            (generation, client)
        };
        let (kind, body) = served_frame(runtime, &mut s_client);
        assert_eq!((kind & 0xf6, body.last()), (0x32, Some(&b'1')));
        let first = body[3..5].to_vec();
        publisher.publish(runtime, b't', b"33333333333t");
        publisher.publish(runtime, b's', b"4");
        let (parked, end) = served(runtime, Duration::from_secs(2), |r| {
            r.parked_pages.len() == 1
        });
        assert!(
            parked,
            "T's page is not parked: {}",
            page_state(runtime, &end)
        );
        assert_eq!(
            runtime.reply_pools.free(crate::writer::permits::Pool::Page),
            crate::writer::permits::Pool::Page.total() - 1,
            "the one admitted permit is T's"
        );
        runtime.packet(s, 0x40, first).unwrap();
        let mut frames = Vec::new();
        let (second, end) = served(runtime, PATIENCE, |r| {
            frames.extend(received(&mut s_client));
            publications(&frames, b'2') >= 1 || r.parked_pages.is_empty()
        });
        assert!(
            second && publications(&frames, b'2') == 1,
            "S's cached publication was not sent: {frames:x?}; {}",
            page_state(runtime, &end)
        );
        assert_eq!(
            runtime.parked_pages.len(),
            1,
            "T's page was still parked when S's cached work ran"
        );
        let (_, body) = frames
            .iter()
            .find(|(kind, body)| kind & 0xf6 == 0x32 && body.last() == Some(&b'2'))
            .unwrap();
        let second_id = body[3..5].to_vec();
        runtime.packet(s, 0x40, second_id).unwrap();
        let mut t_frames = Vec::new();
        let (resumed, end) = served(runtime, PATIENCE, |_| {
            frames.extend(received(&mut s_client));
            t_frames.extend(received(&mut t_client));
            publications(&frames, b'4') >= 1 && publications(&t_frames, b't') >= 1
        });
        assert!(
            resumed,
            "S {frames:x?} and T {t_frames:x?} after the cache was freed: {}",
            page_state(runtime, &end)
        );
    });
}

#[test]
fn threaded_cached_work_runs_while_no_page_permit_is_free() {
    cached_work_runs_while_no_page_permit_is_free(Writers::Threaded);
}

#[test]
fn direct_cached_work_runs_while_no_page_permit_is_free() {
    cached_work_runs_while_no_page_permit_is_free(Writers::Direct);
}

/// One read admitted at a time. A's unacknowledged delivery of ten bytes
/// holds the payload cache; B's page of ten bytes for a publication to B
/// and C is parked with the only permit, C waiting for it. B's session
/// ends while its page is parked: the page is disposed of, its permit
/// returns, and C's read is admitted. A's PUBACK then lets C's page fit:
/// C receives the publication.
pub(super) fn a_retired_sessions_parked_page_returns_its_permit(writers: Writers) {
    with_writers(writers, 16, 1, |runtime| {
        let (a, mut a_client) = subscriber(runtime, b"retire-a", 8, SessionExpiry::Never, b'a');
        let (b, mut b_client) =
            subscriber(runtime, b"retire-b", 8, SessionExpiry::OnDisconnect, b'b');
        let (c, mut c_client) =
            subscriber(runtime, b"retire-c", 8, SessionExpiry::OnDisconnect, b'b');
        let mut publisher = Publisher::new(runtime, b"retire-publisher");
        publisher.publish(runtime, b'a', b"012345678a");
        let (kind, body) = served_frame(runtime, &mut a_client);
        assert_eq!(kind & 0xf6, 0x32, "A's QoS 1 PUBLISH");
        let packet_id = body[3..5].to_vec();
        publisher.publish(runtime, b'b', b"0123456789");
        let (parked, end) = served(runtime, Duration::from_secs(2), |r| {
            r.parked_pages.len() == 1 && r.page_waiters.len() == 1
        });
        assert!(
            parked,
            "no page parked with a session waiting: {}",
            page_state(runtime, &end)
        );
        let Input::WorkPage { session, .. } = &runtime.parked_pages[0] else {
            panic!("a parked page");
        };
        let parked_session = *session;
        let (ended, waiting) = if runtime.owner.connection_of(parked_session) == Some(b) {
            ((b, &mut b_client), (c, &mut c_client))
        } else {
            ((c, &mut c_client), (b, &mut b_client))
        };
        assert_eq!(runtime.owner.connection_of(parked_session), Some(ended.0));
        ended.1.write_all(&[0xe0, 0]).unwrap();
        let (retired, end) = served(runtime, PATIENCE, |r| {
            !r.session_ids.contains(&parked_session) && r.page_waiters.is_empty()
        });
        assert!(
            retired,
            "the retirement of the parked page's session admitted no read: {}",
            page_state(runtime, &end)
        );
        assert!(
            runtime
                .parked_pages
                .iter()
                .all(|page| !matches!(page, Input::WorkPage { session, .. } if *session == parked_session)),
            "the retired session's page is still parked"
        );
        runtime.packet(a, 0x40, packet_id).unwrap();
        let mut frames = Vec::new();
        let (delivered, end) = served(runtime, PATIENCE, |_| {
            frames.extend(received(&mut *waiting.1));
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
fn threaded_a_retired_sessions_parked_page_returns_its_permit() {
    a_retired_sessions_parked_page_returns_its_permit(Writers::Threaded);
}

#[test]
fn direct_a_retired_sessions_parked_page_returns_its_permit() {
    a_retired_sessions_parked_page_returns_its_permit(Writers::Direct);
}
