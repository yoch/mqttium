//! A session command that changes no route, an opening or the end of a session
//! without subscriptions, goes beside the messages and the subscription changes
//! of the other clients. The end of a session with subscriptions waits for them,
//! and the others go past it. It has its turn all the same, and so have the
//! messages and the subscription changes that wait for it, beside a client that
//! connects and whose answer has not come. On the real writer and store.
use super::clients_beside_a_full_store::a_message_waits;
use super::deferred_route_retry::{detached_with_a_subscription, falls_due, sample};
use super::will_behind_subscription::subscribe_to;
use super::will_beside_session_ends::receiver;
use super::will_beside_sessions::{gated, leave_answers, newcomer, subscribe, take_answers};
use super::*;
use crate::session_time::testing::FakeClock;
use mqttiumd_contract::session::SessionChange;

/// What the store did, in the answer that `input` brings.
fn done(input: &Input) -> Option<&CommitFacts> {
    match input {
        Input::StoreResult {
            reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
            ..
        } => Some(facts),
        _ => None,
    }
}

/// The answers to the session commands, `which` of them.
fn of_a_session(input: &Input, which: fn(&SessionChange) -> bool) -> bool {
    matches!(done(input), Some(CommitFacts::SessionLifecycle(change)) if which(change))
}

fn opened(input: &Input) -> bool {
    of_a_session(input, |change| {
        matches!(change, SessionChange::Opened { .. })
    })
}

fn not_an_end(input: &Input) -> bool {
    let ended = |change: &SessionChange| matches!(change, SessionChange::Closed { .. });
    done(input).is_some() && !of_a_session(input, ended)
}

/// Of the answers that were left, only those of `kind` still are.
fn leave_only(runtime: &mut Runtime<'_>, kind: fn(&Input) -> bool) {
    take_answers(runtime);
    runtime.test_controls.force_result_slots = Some(kind);
    runtime.release_for_test(Resource::ResultSlots);
}

/// A subscription change is with the store, its answer not taken.
fn changing(runtime: &Runtime<'_>) -> bool {
    runtime.owner.changes_in_flight() != ChangesInFlight::None
}

/// The packets in the line. The read of the Wills may stand there with them.
fn in_line(runtime: &Runtime<'_>) -> usize {
    let packet = |input: &&Input| matches!(input, Input::Packet { .. });
    runtime.deferred_inputs.iter().filter(packet).count()
}

fn at_rest(runtime: &Runtime<'_>) -> bool {
    runtime.lifecycle.is_empty()
        && runtime.owner.lifecycle_count() == 0
        && runtime.deferred_inputs.is_empty()
        && runtime.inflight.is_empty()
        && !changing(runtime)
}

/// One client comes and one without subscriptions leaves, before the store has
/// answered the message of another client and the subscription of a third one.
/// The next ones of these are answered before the first two clients are.
#[test]
fn a_client_comes_and_one_leaves_beside_a_message_and_a_subscription() {
    with_runtime(128, |runtime, _| {
        let (publisher, mut publishing) = qos0_order::client(runtime, b"publisher", 8);
        let (subscriber, mut receiving) = qos0_order::client(runtime, b"dashboard", 8);
        let ends = SessionExpiry::OnDisconnect;
        let (leaving, mut left) = external_release::connected(runtime, b"leaving", ends);
        let ask = |runtime: &mut Runtime<'_>, id| {
            runtime.packet(publisher, 0x33, publish_body(id)).unwrap();
            let subscribe = subscribe_to(b"other", id);
            runtime.packet(subscriber, 0x82, subscribe).unwrap();
        };
        let mut answered = |runtime: &mut Runtime<'_>, id| {
            let (first, body) = served_frame(runtime, &mut publishing);
            assert_eq!((first, &body[..2]), (0x40, [0, id].as_slice()));
            let (first, body) = served_frame(runtime, &mut receiving);
            assert_eq!((first, &body[..2]), (0x90, [0, id].as_slice()));
        };
        leave_answers(runtime);
        ask(runtime, 1);
        until(runtime, changing);
        let mut coming = newcomer(runtime, 0);
        runtime.packet(leaving, 0xe0, Vec::new()).unwrap();
        until(runtime, |r| {
            r.owner.lifecycle_count() == 2 && r.owner.outbox_is_empty()
        });
        assert!(changing(runtime));
        leave_only(runtime, |input| of_a_session(input, |_| true));
        answered(runtime, 1);
        ask(runtime, 2);
        answered(runtime, 2);
        assert_eq!(runtime.owner.lifecycle_count(), 2);
        take_answers(runtime);
        assert_eq!(served_frame(runtime, &mut coming).0, 0x20);
        until(runtime, at_rest);
        assert_eq!(left.read(&mut [0]).unwrap(), 0);
    });
}

/// The end of a session with subscriptions waits for the subscription of
/// another client, and a client that comes after it does not wait for it.
#[test]
fn a_client_goes_past_an_end_that_waits_for_a_subscription() {
    with_runtime(128, |runtime, _| {
        let (subscriber, mut receiving) = qos0_order::client(runtime, b"dashboard", 8);
        let (leaving, _left) = receiver(runtime, b"leaving");
        let session = runtime.sessions[b"leaving".as_slice()].id;
        leave_answers(runtime);
        subscribe(runtime, subscriber);
        until(runtime, changing);
        runtime.close(leaving, "test_close").unwrap();
        until(runtime, |r| r.lifecycle.len() == 1);
        let mut coming = newcomer(runtime, 0);
        until(runtime, |r| r.owner.lifecycle_count() == 1);
        assert_eq!(runtime.lifecycle.len(), 1, "the end did not wait");
        assert!(runtime.owner.session_client(session).is_some());
        take_answers(runtime);
        assert_eq!(served_frame(runtime, &mut coming).0, 0x20);
        assert_eq!(served_frame(runtime, &mut receiving).0, 0x90);
        until(runtime, at_rest);
        assert_eq!(runtime.owner.session_client(session), None);
    });
}

/// The end of a session with subscriptions stays in the box until the store
/// has answered the message that went before it, and the message that comes
/// after it waits for its answer.
#[test]
fn an_end_with_subscriptions_waits_for_a_message_and_holds_the_next() {
    gated(|runtime, gate| {
        let (publisher, mut publishing) = qos0_order::client(runtime, b"publisher", 8);
        let (leaving, _left) = receiver(runtime, b"leaving");
        until(runtime, at_rest);
        gate.close();
        runtime.packet(publisher, 0x33, publish_body(1)).unwrap();
        until(runtime, |r| !r.inflight.is_empty());
        runtime.close(leaving, "test_close").unwrap();
        until(runtime, |r| r.owner.lifecycle_count() == 1);
        runtime.packet(publisher, 0x33, publish_body(2)).unwrap();
        for _ in 0..3 {
            pump(runtime);
        }
        assert_eq!(
            in_line(runtime),
            1,
            "the message went past it; {}",
            runtime.rest_report()
        );
        assert!(!runtime.owner.outbox_is_empty(), "the end did not wait");
        gate.free();
        for id in 1..=2 {
            let (first, body) = served_frame(runtime, &mut publishing);
            assert_eq!((first, &body[..2]), (0x40, [0, id].as_slice()));
        }
        until(runtime, at_rest);
    });
}

/// A message waits for a place in the store, and a client that connects for its
/// answer. The end of a session with subscriptions waits for neither: there
/// are always such messages and such clients.
#[test]
fn an_end_with_subscriptions_goes_while_the_store_is_full_and_clients_connect() {
    with_runtime(128, |runtime, _| {
        let (leaving, _left) = receiver(runtime, b"leaving");
        let session = runtime.sessions[b"leaving".as_slice()].id;
        let mut publishing = a_message_waits(runtime);
        leave_answers(runtime);
        let mut coming = newcomer(runtime, 0);
        until(runtime, |r| r.owner.lifecycle_count() == 1);
        runtime.close(leaving, "test_close").unwrap();
        until(runtime, |r| r.owner.lifecycle_count() == 2);
        assert_eq!(in_line(runtime), 1, "the message still waits");
        FORCE_REPLY_ROOM.with(|room| room.set(None));
        take_answers(runtime);
        assert_eq!(served_frame(runtime, &mut coming).0, 0x20);
        assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
        until(runtime, at_rest);
        assert_eq!(runtime.owner.session_client(session), None);
    });
}

/// A message waited for the end of a session with subscriptions. It goes
/// before the next one, although a client that connects still waits for its
/// answer: there is always such a client, and such an end.
#[test]
fn a_message_that_waited_for_an_end_goes_before_the_next_one() {
    with_runtime(128, |runtime, _| {
        let (publisher, mut publishing) = qos0_order::client(runtime, b"publisher", 8);
        let (leaving, _left) = receiver(runtime, b"leaving");
        let (next, _next) = receiver(runtime, b"next");
        leave_answers(runtime);
        runtime.close(leaving, "test_close").unwrap();
        let mut coming = newcomer(runtime, 0);
        until(runtime, |r| r.owner.lifecycle_count() == 2);
        runtime.packet(publisher, 0x33, publish_body(1)).unwrap();
        until(runtime, |r| in_line(r) == 1);
        runtime.close(next, "test_close").unwrap();
        until(runtime, |r| r.lifecycle.len() == 1);
        leave_only(runtime, not_an_end);
        until(runtime, |r| r.lifecycle.is_empty());
        assert_eq!(in_line(runtime), 0, "the end went before it");
        assert_eq!(runtime.owner.lifecycle_count(), 2);
        take_answers(runtime);
        assert_eq!(served_frame(runtime, &mut coming).0, 0x20);
        assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
        until(runtime, at_rest);
    });
}

/// A session with subscriptions expires. It waits for the subscription of a
/// client, then for the answer to another one that connects: an expiry joins no
/// client that connects. The next subscription goes after it all the same: there
/// is always one, and a client that connects.
#[test]
fn an_end_with_subscriptions_goes_while_clients_subscribe_and_connect() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (subscriber, mut receiving) = qos0_order::client(runtime, b"dashboard", 8);
        detached_with_a_subscription(runtime);
        leave_answers(runtime);
        // No answer of the store is read between these steps.
        let first = subscribe_to(b"other", 1);
        runtime.packet(subscriber, 0x82, first).unwrap();
        runtime.drain_inputs().unwrap();
        falls_due(runtime, &clock);
        runtime.drain_inputs().unwrap();
        let changes = runtime.owner.changes_in_flight();
        assert_eq!(changes, ChangesInFlight::Closed, "the expiry waits");
        let next = subscribe_to(b"other", 2);
        runtime.packet(subscriber, 0x82, next).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(in_line(runtime), 1, "so does the next one");
        let mut coming = newcomer(runtime, 0);
        until(runtime, |r| r.owner.lifecycle_count() == 1);
        let before = runtime.owner.subscription_changes_counted();
        let moved = |r: &Runtime<'_>| r.owner.subscription_changes_counted() - before;
        leave_only(runtime, opened);
        until(runtime, |r| moved(r) != 0);
        for _ in 0..3 {
            pump(runtime);
        }
        assert_eq!(runtime.lifecycle.len(), 1, "the expiry did not wait");
        assert_eq!(moved(runtime), 1, "the next subscription went before it");
        take_answers(runtime);
        until(runtime, |r| r.lifecycle.is_empty());
        assert_eq!(moved(runtime), 1, "the next subscription went before it");
        assert_eq!(served_frame(runtime, &mut coming).0, 0x20);
        for id in 1..=2 {
            let (first, body) = served_frame(runtime, &mut receiving);
            assert_eq!((first, &body[..2]), (0x90, [0, id].as_slice()));
        }
        until(runtime, at_rest);
    });
}
