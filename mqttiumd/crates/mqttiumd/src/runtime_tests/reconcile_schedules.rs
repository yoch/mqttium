//! The deterministic schedules of a policy reload (the reconcile event):
//! where a publication is judged, what an event purges and what it leaves
//! to finish. Each drives the event step by step (`reload_progress`) with
//! the store and the core of a real run.

use super::*;
use std::collections::BTreeSet;

/// Anonymous clients may publish on `t` and read only `nothing/#`: a
/// subscriber of `t` that could read it under `AllowAll` can no longer.
fn narrowing_rules() -> mqttiumd_contract::access::SharedAccess {
    Arc::new(crate::auth::acl::AclPolicy::new(
        crate::auth::acl::AclRules::parse(b"topic write t\ntopic read nothing/#\n").unwrap(),
    ))
}

/// One step of the run and one of the event, until `condition`.
#[track_caller]
fn until_reconciled(runtime: &mut Runtime<'_>, condition: impl Fn(&Runtime<'_>) -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !condition(runtime) && Instant::now() < deadline {
        pump(runtime);
        runtime.reload_progress(Instant::now()).unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    assert!(condition(runtime), "the event did not progress");
}

fn obligations(directory: &Path) -> usize {
    mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
        .unwrap()
        .obligations
        .len()
}

/// Schedule 1: a publication whose receivers were chosen before the swap
/// (old policy) commits before the event's purge, which then removes its
/// delivery to the narrowed subscriber; a publication after the swap never
/// selects that subscriber. The purged delivery releases its place in the
/// subscriber's queue count.
#[test]
fn reconcile_selection_before_swap_commits_before_purge() {
    with_runtime(128, |runtime, directory| {
        // An offline subscriber of `t`, anonymous.
        let (subscriber, mut sub) = connected(runtime, b"narrowed");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut sub).0, 0x90);
        runtime.close(subscriber, "test_offline").unwrap();
        runtime.drain_inputs().unwrap();
        let session = runtime
            .owner
            .session_owners()
            .next()
            .map(|(guard, _, _)| guard.session)
            .unwrap();
        let (source, mut publisher) = connected(runtime, b"publisher");
        // Chosen under the old policy: its admission is drafted, then the
        // event begins before it is answered.
        runtime.packet(source, 0x32, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        runtime.reload_begin_rules(narrowing_rules(), BTreeSet::from([None]));
        until_reconciled(runtime, |r| r.reload.event.is_none());
        let (first, body) = read_frame(&mut publisher);
        assert_eq!(
            (first, body.get(2)),
            (0x40, None),
            "the old publication was refused"
        );
        assert_eq!(
            obligations(directory),
            0,
            "the narrowed delivery was not purged"
        );
        until(runtime, |r| r.owner.queued_count(session).unwrap_or(0) == 0);
        // After the swap: the subscriber is not selected.
        runtime.packet(source, 0x32, publish_body(2)).unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut publisher).0, 0x40);
        assert_eq!(
            obligations(directory),
            0,
            "a new publication selected a narrowed reader"
        );
        let journal = std::fs::read_to_string(directory.join("events.jsonl")).unwrap();
        assert!(
            journal
                .lines()
                .any(|l| l.contains("policy_reload_completed")
                    && l.contains("\"purged_obligations\":1")),
            "{journal}"
        );
    });
}

/// Schedule 3: while an event is under way, a CONNECT of a principal it
/// touches waits; a Will publication is not planned; at its end both go on.
/// A held CONNECT answered at its deadline is answered busy (Server busy,
/// 0x89), not closed silently.
#[test]
fn reconcile_control_lane_gating_and_busy_timeout() {
    with_runtime(128, |runtime, _directory| {
        // The event is not driven yet: it stays under way.
        runtime.reload_begin_rules(narrowing_rules(), BTreeSet::from([None]));
        assert!(!runtime.owner.will_discovery_startable());
        let (held, mut client) = peer(runtime);
        runtime.connect(held, connect_packet(b"held")).unwrap();
        pump(runtime);
        assert!(
            runtime.reload_holds(held),
            "the CONNECT of a touched principal went on"
        );
        assert!(
            runtime.session_requests.is_empty(),
            "its session was opened"
        );
        // Its deadline: answered busy.
        runtime.reload_busy(held).unwrap();
        let (first, body) = read_frame(&mut client);
        assert_eq!((first, body.get(1)), (0x20, Some(&0x89)));
        // A second CONNECT, held, goes on once the event ends.
        let (later, mut other) = peer(runtime);
        runtime.connect(later, connect_packet(b"later")).unwrap();
        assert!(runtime.reload_holds(later));
        until_reconciled(runtime, |r| r.reload.event.is_none());
        until(runtime, |r| r.session_requests.is_empty());
        let (first, body) = read_frame(&mut other);
        assert_eq!((first, body.get(1)), (0x20, Some(&0)));
        assert!(!runtime.reload_holds(later));
    });
}

/// Schedule 2, and the rule on claimed rows: a subscriber whose outgoing
/// window (2) holds two deliveries already claimed for sending, with two
/// more queued unclaimed, is narrowed. The two claimed are delivered and
/// finish when acknowledged (at most the window: the stated rule); the two
/// unclaimed are purged, released from the session's queue count, and
/// never sent.
#[test]
fn reconcile_claimed_finishes_unclaimed_purged() {
    with_runtime(128, |runtime, directory| {
        let (subscriber, mut sub) = peer(runtime);
        runtime
            .connect(
                subscriber,
                codec::Connect {
                    receive_maximum: 2,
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
        let session = runtime
            .owner
            .session_owners()
            .next()
            .map(|(guard, _, _)| guard.session)
            .unwrap();
        let (source, mut publisher) = connected(runtime, b"publisher");
        for id in 1..=4 {
            runtime.packet(source, 0x32, publish_body(id)).unwrap();
            until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
            assert_eq!(read_frame(&mut publisher).0, 0x40);
        }
        // Two sent (the window), two waiting.
        let mut sent = Vec::new();
        for _ in 0..2 {
            let (first, body) = served_frame(runtime, &mut sub);
            assert_eq!(first, 0x32);
            sent.push([body[3], body[4]]);
        }
        assert_eq!(obligations(directory), 4);
        runtime.reload_begin_rules(narrowing_rules(), BTreeSet::from([None]));
        until_reconciled(runtime, |r| r.reload.event.is_none());
        assert_eq!(
            obligations(directory),
            2,
            "a claimed delivery was purged, or an unclaimed one kept"
        );
        // The claimed ones finish.
        for id in &sent {
            sub.write_all(&[0x40, 2, id[0], id[1]]).unwrap();
        }
        until(runtime, |_| obligations(directory) == 0);
        until(runtime, |r| r.owner.queued_count(session).unwrap_or(0) == 0);
        // Nothing else is sent.
        sub.set_read_timeout(Some(Duration::from_millis(300)))
            .unwrap();
        let mut byte = [0u8; 1];
        pump(runtime);
        assert!(
            !matches!(sub.read(&mut byte), Ok(n) if n > 0),
            "a purged delivery was sent"
        );
    });
}
