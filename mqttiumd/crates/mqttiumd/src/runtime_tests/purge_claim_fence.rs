//! While the purge of a policy reload is under way, no copy is claimed for
//! a subscriber the new rules narrow, and no QoS 0 copy consumed: from
//! before its first page runs (even a page the store defers) until its last
//! page is answered, in every storage mode.

use super::*;

/// Anonymous clients may publish on `t` and read only `nothing/#`.
fn narrowing_rules() -> Arc<crate::auth::acl::AclPolicy> {
    Arc::new(crate::auth::acl::AclPolicy::new(
        crate::auth::acl::AclRules::parse(b"topic write t\ntopic read nothing/#\n").unwrap(),
    ))
}

/// Where the purge stands when the subscriber acknowledges its window.
#[derive(Clone, Copy)]
enum AckDuring {
    /// Between two pages: the first was answered, more remain.
    BetweenPages,
    /// The first page was deferred by the store and waits to be sent again.
    DeferredFirstPage,
}

/// The PUBLISH frames `sub` receives within `window`, the runtime pumped.
fn publishes_within(runtime: &mut Runtime<'_>, sub: &mut TcpStream, window: Duration) -> usize {
    let mut seen = 0;
    let deadline = Instant::now() + window;
    sub.set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    while Instant::now() < deadline {
        pump(runtime);
        if let Ok((first, _)) = try_read_frame(sub) {
            seen += usize::from(first & 0xf0 == 0x30);
        }
    }
    seen
}

/// A live subscriber the event narrows, its outgoing window (8) full, with
/// twelve more copies queued unclaimed, and a purge of two rows a page.
/// While the purge is under way it acknowledges its window: no copy is
/// claimed for it after the event began.
fn claims_nothing_new(writer: TestWriter, during: AckDuring) {
    with_runtime_layout(128, writer, Hooks::default(), |runtime, _directory| {
        let (subscriber, mut sub) = peer(runtime);
        runtime
            .connect(
                subscriber,
                codec::Connect {
                    receive_maximum: 8,
                    ..connect_packet(b"narrowed")
                },
            )
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut sub).0, 0x20);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut sub).0, 0x90);
        let (source, mut publisher) = connected(runtime, b"publisher");
        for id in 1..=20 {
            runtime.packet(source, 0x32, publish_body(id)).unwrap();
            until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
            assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        }
        let mut sent = Vec::new();
        for _ in 0..8 {
            let (first, body) = served_frame(runtime, &mut sub);
            assert_eq!(first, 0x32);
            sent.push([body[3], body[4]]);
        }
        runtime.reload.test_page_rows = Some(2);
        if let AckDuring::DeferredFirstPage = during {
            runtime.reload.test_deferrals = u32::MAX;
        }
        runtime.reload_begin_rules(narrowing_rules());
        runtime.reload_progress(Instant::now()).unwrap();
        let deadline = Instant::now() + PATIENCE;
        let reached = |r: &Runtime<'_>| {
            r.reload_pages()
                .is_some_and(|(out, cursor, _, retry)| match during {
                    AckDuring::BetweenPages => !out && cursor,
                    AckDuring::DeferredFirstPage => !out && !cursor && retry,
                })
        };
        while !reached(runtime) && Instant::now() < deadline {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(reached(runtime), "the purge did not reach the point");
        for id in &sent {
            sub.write_all(&[0x40, 2, id[0], id[1]]).unwrap();
        }
        let mut claimed_after = publishes_within(runtime, &mut sub, Duration::from_millis(300));
        runtime.reload.test_deferrals = 0;
        let deadline = Instant::now() + PATIENCE;
        while runtime.reload.event.is_some() && Instant::now() < deadline {
            pump(runtime);
            runtime.reload_progress(Instant::now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.reload.event.is_none(), "the event did not end");
        claimed_after += publishes_within(runtime, &mut sub, Duration::from_millis(300));
        assert_eq!(
            claimed_after, 0,
            "copies claimed after the event began were sent"
        );
    });
}

#[test]
fn purge_claims_nothing_new_between_pages_in_log_storage() {
    claims_nothing_new(TestWriter::Log, AckDuring::BetweenPages);
}

#[test]
fn purge_claims_nothing_new_while_its_first_page_is_deferred() {
    claims_nothing_new(
        TestWriter::Single(Arc::new(crate::session_time::SystemClock::new().unwrap())),
        AckDuring::DeferredFirstPage,
    );
}

#[test]
fn purge_claims_nothing_new_while_its_first_page_is_deferred_in_log_storage() {
    claims_nothing_new(TestWriter::Log, AckDuring::DeferredFirstPage);
}

/// A subscriber that came back to QoS 0 copies, stored behind a full window
/// of consumed ones, its output held: most on a topic the event takes from
/// it, the last on one it keeps. Its output goes on while the purge is
/// deferred: only the window consumed before the event reaches it. Once
/// the purge has ended, the copy it may still read does.
fn sends_no_revoked_qos0(writer: TestWriter) {
    use mqttiumd_core::owner::QOS0_CONSUMED_WINDOW;
    with_runtime_layout(4096, writer, Hooks::default(), |runtime, _directory| {
        // Moved by the passes below alone, faster than the time they take:
        // a fenced consumption waits ten seconds.
        let clock = crate::mono::Frozen::at(crate::mono::now());
        let connect = || codec::Connect {
            keep_alive: 0,
            ..connect_packet(b"narrowed")
        };
        let (subscriber, mut sub) = peer(runtime);
        runtime.connect(subscriber, connect()).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut sub).0, 0x20);
        runtime
            .packet(
                subscriber,
                0x82,
                vec![0, 1, 0, 0, 1, b't', 0, 0, 1, b'k', 0],
            )
            .unwrap();
        assert_eq!(served_frame(runtime, &mut sub).0, 0x90);
        qos0_order::leave(runtime, subscriber);
        let (source, mut publisher) = connected(runtime, b"publisher");
        let revoked = 2 * QOS0_CONSUMED_WINDOW as u16 + 4;
        for id in 1..=revoked + 1 {
            let mut body = publish_body(id);
            if id > revoked {
                body[2] = b'k';
            }
            runtime.packet(source, 0x32, body).unwrap();
            until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
            assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        }
        let (subscriber, mut sub) = peer(runtime);
        runtime.connect(subscriber, connect()).unwrap();
        runtime.peers[&subscriber].io.hold_output(true);
        until(runtime, |r| r.session_requests.is_empty());
        sub.set_read_timeout(Some(Duration::from_millis(1)))
            .unwrap();
        // The topics of the messages received until `done` or for `window`.
        let mut topics = |runtime: &mut Runtime<'_>,
                          window: Duration,
                          done: &dyn Fn(&Runtime<'_>, &[u8]) -> bool| {
            let deadline = Instant::now() + window;
            let mut seen = Vec::new();
            while !done(runtime, &seen) && Instant::now() < deadline {
                clock.advance(Duration::from_millis(10));
                runtime.turn_at(clock.now()).unwrap();
                while let Ok((first, body)) = try_read_frame(&mut sub) {
                    // The CONNACK was held with them.
                    if first != 0x20 {
                        assert_eq!(first, 0x30);
                        seen.push(body[2]);
                    }
                }
            }
            seen
        };
        topics(runtime, PATIENCE, &|r, _| {
            let held = r.peers[&subscriber].io.queued_first_bytes();
            held.iter().filter(|first| **first == 0x30).count() >= QOS0_CONSUMED_WINDOW
        });
        topics(runtime, Duration::from_millis(100), &|_, _| false);
        runtime.reload.test_deferrals = u32::MAX;
        runtime.reload_begin_rules(Arc::new(crate::auth::acl::AclPolicy::new(
            crate::auth::acl::AclRules::parse(b"topic write #\ntopic read k\n").unwrap(),
        )));
        let deferred = |r: &Runtime<'_>| {
            r.reload_pages()
                .is_some_and(|(out, cursor, _, retry)| !out && !cursor && retry)
        };
        topics(runtime, PATIENCE, &|r, _| deferred(r));
        assert!(runtime.reload.event.is_some());
        runtime.peers[&subscriber].io.hold_output(false);
        let waiting = topics(runtime, Duration::from_millis(500), &|_, _| false);
        assert_eq!(waiting, [b't'; QOS0_CONSUMED_WINDOW], "consumed since");
        runtime.reload.test_deferrals = 0;
        let ended = topics(runtime, PATIENCE, &|r, seen| {
            r.reload.event.is_none() && !seen.is_empty()
        });
        assert_eq!(ended, [b'k']);
    });
}

#[test]
fn purge_sends_no_revoked_qos0_copy_while_its_first_page_is_deferred() {
    sends_no_revoked_qos0(TestWriter::Single(Arc::new(
        crate::session_time::SystemClock::new().unwrap(),
    )));
}

#[test]
fn purge_sends_no_revoked_qos0_copy_while_its_first_page_is_deferred_in_log_storage() {
    sends_no_revoked_qos0(TestWriter::Log);
}
