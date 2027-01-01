//! The messages with a lifetime: what a sweep takes, and whether the store
//! says that there is something to sweep.
use mqttiumd_lab::store::retained_conformance::expiry::reading;
use mqttiumd_store_api::{AdminDone, ReadError};

use super::*;

/// A store whose clock was set.
fn timed_twin(case: Case) -> Twin {
    let mut twin = Twin::new(case, fixture_limits());
    let set = twin.each(|store| store.checkpoint_session_clock(None, reading(at(0))));
    set.expect("a clock");
    twin
}

fn lifetime(seconds: u32) -> Option<MessageExpiry> {
    Some(MessageExpiry {
        observed: at(0),
        interval: seconds,
    })
}

/// The retained message `sequence`, for `targets`, that ends after `seconds`.
fn expiring(twin: &Twin, sequence: u64, targets: &[SessionId], seconds: u32) -> Command {
    let packet = sequence as u16;
    let message = twin.model.admission(sequence, packet, b"payload", targets);
    kept(&message, lifetime(seconds))
}

/// How many messages have a lifetime, and whether the log stores say that a
/// sweep may have something to take.
fn lifetimes(twin: &Twin) -> (usize, bool) {
    let state = twin.state();
    let publications = state.publications.values();
    let count = publications.filter(|p| p.expiry.is_some()).count();
    let [one, other] =
        [&twin.grouped, &twin.sequential].map(|log| log.store.store().has_expiring_publications());
    assert_eq!(one, other);
    (count, one)
}

/// How many messages can expire, none of which a sweep has visited.
fn can_expire(twin: &Twin) -> usize {
    let (count, to_sweep) = lifetimes(twin);
    assert_eq!(to_sweep, count != 0);
    count
}

/// How many copies, and how many retained values, a sweep takes.
fn sweep(twin: &mut Twin, seconds: u64) -> Result<(usize, usize), ReadError> {
    let page = twin.each(|store| store.expire_messages(at(seconds), None, 4))?;
    assert!(!page.more);
    Ok((page.removed.len(), page.retained_removed as usize))
}

/// A sweep takes the retained value and leaves the copy that was claimed; one
/// that is not written takes nothing.
#[test]
fn a_lifetime_and_a_claim_survive_a_reopening_and_a_failed_sweep() {
    each_case(|case| {
        let mut twin = timed_twin(case);
        let (epoch, b) = (twin.model.epoch, twin.model.b);
        let message = expiring(&twin, 1, &[b], 1);
        assert!(twin.apply(&message).committed_now());
        let claim = claim(epoch, 2, delivery(epoch, 1, 0), b, 1);
        assert!(twin.apply(&claim).committed_now());
        let mut twin = twin.reopen();
        assert_eq!(can_expire(&twin), 1);
        let page = twin.each(|store| store.read_work(b, None, 8));
        let page = page.expect("healthy");
        let [copy] = page.items.as_slice() else {
            panic!("one copy: {page:?}");
        };
        assert_eq!(copy.expiry.expect("a lifetime").interval, 1);
        assert!(copy.claim.is_some());

        let before = twin.state();
        twin.durability(Durability::Failing);
        assert_eq!(sweep(&mut twin, 1), Err(ReadError::Unavailable));
        assert_eq!(twin.state(), before);
        twin.durability(Durability::Available);
        assert_eq!(sweep(&mut twin, 1), Ok((0, 1)));
        let state = twin.reopen().state();
        assert_eq!(state.outbound, before.outbound);
        assert_eq!(state.accounts.references.get(), 1);
    });
}

/// From the first message with a lifetime to the end of the last one, also
/// when the publisher ends it.
#[test]
fn a_store_says_whether_something_can_expire() {
    each_case(|case| {
        let mut twin = timed_twin(case);
        let b = twin.model.b;
        assert_eq!(can_expire(&twin), 0);
        let plain = twin.model.admission(1, 1, b"payload", &[b]);
        assert!(twin.apply(&plain).committed_now());
        assert_eq!(can_expire(&twin), 0, "a message without a lifetime");
        let mut twin = twin.reopen();
        assert_eq!(can_expire(&twin), 0, "nor once it was read again");
        let message = expiring(&twin, 2, &[b], 1);
        assert!(twin.apply(&message).committed_now());
        assert_eq!(can_expire(&twin), 1);
        // Its exchange still holds the message, which no sweep visits again.
        assert_eq!(sweep(&mut twin, 1), Ok((1, 1)));
        assert_eq!(lifetimes(&twin), (1, false));
        let release = twin.model.release(3, 2, 2);
        assert!(twin.apply(&release).committed_now());
        assert_eq!(can_expire(&twin), 0);

        // What is refused for want of a medium counts for nothing.
        let two = [expiring(&twin, 4, &[b], 60), expiring(&twin, 5, &[b], 60)];
        twin.durability(Durability::Failing);
        assert_eq!(committed_now(&twin.compare(&two[..1])), [false]);
        assert_eq!(committed_now(&twin.compare(&two)), [false; 2]);
        assert_eq!(can_expire(&twin), 0);
        twin.durability(Durability::Available);
        assert_eq!(committed_now(&twin.compare(&two)), [true; 2]);
        assert_eq!(can_expire(&twin), 2);
    });
}

#[test]
fn a_message_that_only_its_publisher_holds_ends_with_it() {
    each_case(|case| {
        let mut twin = timed_twin(case);
        let message = twin.model.admission(1, 1, b"payload", &[]);
        let message = kept_as(&message, lifetime(60), |admit| {
            admit.retain = false;
            admit.costs.references = References::ZERO;
        });
        assert!(twin.apply(&message).committed_now());
        assert_eq!(can_expire(&twin), 1);
        let session = twin.model.producer;
        let ended = twin.each(|store| store.admin(AdminCommand::DeleteSession { session }));
        assert_eq!(ended, Ok(AdminDone::SessionDeleted));
        assert!(twin.state().publications.is_empty());
        assert_eq!(can_expire(&twin), 0);
    });
}

#[test]
fn a_replayed_copy_has_the_lifetime_of_its_value() {
    each_case(|case| {
        let mut twin = timed_twin(case);
        let (epoch, b, routes) = (twin.model.epoch, twin.model.b, twin.model.route_revision);
        let message = expiring(&twin, 1, &[], 10);
        assert!(twin.apply(&message).committed_now());
        let replay = replay(epoch, 2, b, routes, Qos::AtLeastOnce, &[b"#"]);
        assert!(twin.apply(&replay).committed_now());
        twin.serve_at(b, (4, 1000), at(1));
        assert_eq!(twin.state().obligations.len(), 1);
        let mut twin = twin.reopen();
        assert_eq!(can_expire(&twin), 2);
        assert_eq!(sweep(&mut twin, 10), Ok((1, 1)));
        let left = lifetimes(&twin);
        assert_eq!(left, (1, false), "what the publisher did not release");
        let release = twin.model.release(3, 1, 1);
        assert!(twin.apply(&release).committed_now());
        assert_eq!(can_expire(&twin), 0);
    });
}
