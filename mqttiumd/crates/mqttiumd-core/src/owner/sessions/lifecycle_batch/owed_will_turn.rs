//! An owed read of the Will inventory, with no CONNECT waiting for its
//! Will, against a lifecycle kept live by overlapping opens of unrelated
//! clients: each new open would join the live flights before the older one
//! finishes, so the lifecycle would never empty. Overdue, the read raises
//! the drain barrier: the next open waits, the lifecycle drains, the read
//! starts; operations join again as soon as it runs. A page behind an
//! uncommitted route change is read again, not submitted.

use super::*;
use crate::contract::will::{WillIntent, WillSpec, WillState};

/// The steps given to the owed read: an open admitted beside the live one,
/// the older one answered, the read asked for.
const STEPS: u64 = 16;

/// The runtime's rule before a step (`Runtime::will_waits_empty`): the
/// read, held only by the live lifecycle, is overdue (each step here
/// stands for at least the discovery's throttle), so the drain barrier is
/// raised and the read goes first.
fn runtime_rule(owner: &mut Owner) -> bool {
    let overdue = owner.will_discovery_ready_ignoring_lifecycle();
    let waits = overdue || owner.will_read_waits_first();
    owner.set_lifecycle_barrier(waits);
    owner.set_will_read_first(waits);
    overdue
}

#[test]
fn an_owed_will_read_starts_while_unrelated_opens_overlap() {
    let mut owner = world(64);
    assert!(owner.will_discovery_owed(), "no read owed at start-up");
    // The first open, live.
    let mut live = Some(persist(&apply(&mut owner, open_input(1, &[1], EXPIRY))));
    let mut live_session = 1;
    let mut started = None;
    let mut read = None;
    for step in 2..=STEPS + 1 {
        let overdue = runtime_rule(&mut owner);
        // An unrelated client's open joins the live flight, unless the
        // drain barrier holds it.
        let joined = admitted(&mut owner, open_input(step, &[step as u8], EXPIRY));
        assert_eq!(
            joined.is_none(),
            overdue,
            "a disjoint open joins the live flight unless the read is overdue"
        );
        let next = joined.as_deref().map(persist);
        // The older open is answered.
        let older = live.take().expect("a live open");
        assert!(matches!(
            answer(
                &mut owner,
                older,
                committed(opened(live_session, EXPIRY, 0))
            ),
            StepOutcome::Applied { .. }
        ));
        if next.is_some() {
            live = next;
            live_session = step;
        }
        // The runtime asks for the owed read.
        let asked = owner.step_checked(Input::DiscoverWills, TURN);
        let effects = drain(&mut owner);
        if matches!(asked, StepOutcome::Applied { .. })
            && let Some((effect, _)) = effects
                .iter()
                .find(|(_, effect)| matches!(effect, Effect::LoadWills { .. }))
        {
            started = Some(step - 1);
            read = Some(*effect);
            break;
        }
        assert_eq!(owner.lifecycle_count(), 1);
    }
    assert!(
        started.is_some(),
        "the owed Will read did not start within {STEPS} overlapping opens \
         (startable once the lifecycle is empty: {})",
        owner.lifecycle_count() == 0 || owner.will_discovery_ready_ignoring_lifecycle()
    );
    // The bound: the first overlap after the read is overdue drains.
    assert_eq!(started, Some(1));
    assert_eq!(owner.lifecycle_count(), 0);
    // Once the read runs, operations join again: lifecycle admission never
    // waits for its page, which the business lane brings.
    runtime_rule(&mut owner);
    assert!(!owner.will_read_waits_first());
    assert!(admitted(&mut owner, open_input(100, &[100], EXPIRY)).is_some());
    // The page is answered (no Will stored): nothing is owed any more.
    apply(
        &mut owner,
        Input::WillPage {
            effect: read.unwrap(),
            items: BoundedVec::from_slice(&[], 1).unwrap(),
            next: None,
        },
    );
    assert!(!runtime_rule(&mut owner));
    assert!(!owner.will_discovery_owed());
}

/// A pending Will of an unrelated client, as the inventory pages it.
fn pending_will() -> WillIntent {
    WillIntent {
        id: OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(4),
            OperationSeq::new(7),
        ),
        session: SessionId::new(99),
        client_id: bytes(b"capteur"),
        owner: None,
        spec: WillSpec {
            retain: false,
            qos: crate::contract::packet::Qos::AtLeastOnce,
            topic: bytes(b"atelier/capteur/status"),
            payload: bytes(b"offline"),
        },
        state: WillState::Pending,
    }
}

/// An owner whose sessions `1..=count` are detached, each holding a route,
/// so that the expiry of any of them advances the route revision: the
/// operation that opened each and its detachment.
fn detached_with_routes(count: u64) -> (Owner, Vec<(u64, OperationId, SessionDetachment)>) {
    let mut owner = world(32);
    let mut due = Vec::new();
    for n in 1..=count {
        let by = open_session(&mut owner, n, EXPIRY);
        due.push((n, by, detach_session(&mut owner, n, by)));
    }
    // The routes the sessions hold, as the store would have them: the
    // owner's table is rebuilt from the same rows at recovery.
    for &(n, _, _) in &due {
        *owner
            .routes_by_session
            .get_or_insert_default(SessionId::new(n)) += 1;
    }
    (owner, due)
}

/// Whether `effects` submit a Will publication.
fn publishes(effects: &[(EffectId, Effect)]) -> bool {
    effects.iter().any(|(_, effect)| {
        matches!(effect, Effect::Persist { command }
            if matches!(command.recipe.get(), crate::contract::command::Recipe::WillPublication(_)))
    })
}

/// The page of a read that runs while an expiry (a route change) joined
/// the idle lifecycle: its publication would be planned against a route
/// revision the expiry's commit moves on, which the store refuses. The
/// page is read again, not submitted; once the expiry is answered, the
/// next read publishes the Will.
#[test]
fn a_will_page_behind_an_uncommitted_route_change_is_read_again() {
    let (mut owner, due) = detached_with_routes(1);
    let (_, by1, detached) = due[0];
    // The read starts on the idle lifecycle.
    let read = apply(&mut owner, Input::DiscoverWills);
    let [(effect, Effect::LoadWills { .. })] = read.as_slice() else {
        panic!("a read of the inventory: {read:?}");
    };
    // An expiry joins while the read runs: admission does not wait.
    let expiry = persist(
        &admitted(&mut owner, expire_input(1, by1, detached))
            .expect("admission does not wait for the page"),
    );
    let will = pending_will();
    let page = apply(
        &mut owner,
        Input::WillPage {
            effect: *effect,
            items: BoundedVec::from_slice(core::slice::from_ref(&will), 1).unwrap(),
            next: None,
        },
    );
    assert!(
        !publishes(&page),
        "a Will publication was submitted behind an uncommitted route change: {page:?}"
    );
    assert!(owner.will_discovery_owed(), "the Will was forgotten");
    assert!(!owner.will_discovery_startable());
    // The expiry commits, moving the route revision on.
    assert!(matches!(
        answer(&mut owner, expiry, committed(closed(1, 1))),
        StepOutcome::Applied { .. }
    ));
    assert!(owner.will_discovery_startable());
    let read = apply(&mut owner, Input::DiscoverWills);
    let [(effect, Effect::LoadWills { .. })] = read.as_slice() else {
        panic!("a read of the inventory: {read:?}");
    };
    let page = apply(
        &mut owner,
        Input::WillPage {
            effect: *effect,
            items: BoundedVec::from_slice(core::slice::from_ref(&will), 1).unwrap(),
            next: None,
        },
    );
    assert!(publishes(&page), "the Will was not published: {page:?}");
}

/// The limit of the rule: route changes that keep joining as soon as each
/// read starts (expiries of unrelated sessions, one per read) keep its
/// page behind an uncommitted route change, and the page is asked again
/// at every read, without bound. Each read is overdue, the lifecycle
/// drains for it and it starts on an idle lifecycle; the expiry admitted
/// while it runs is what sends the page back.
#[test]
fn a_will_page_is_asked_again_while_a_route_change_joins_every_read() {
    const READS: u64 = 8;
    let (mut owner, due) = detached_with_routes(READS);
    let will = pending_will();
    for (n, by, detached) in due {
        assert!(runtime_rule(&mut owner), "the read is not overdue");
        let read = apply(&mut owner, Input::DiscoverWills);
        let [(effect, Effect::LoadWills { .. })] = read.as_slice() else {
            panic!("a read of the inventory: {read:?}");
        };
        // A route's removal rebuilds the owner's index from its table:
        // the next session's route is restated.
        *owner
            .routes_by_session
            .get_or_insert_default(SessionId::new(n)) = 1;
        let expiry =
            persist(&admitted(&mut owner, expire_input(n, by, detached)).expect("an expiry joins"));
        let page = apply(
            &mut owner,
            Input::WillPage {
                effect: *effect,
                items: BoundedVec::from_slice(core::slice::from_ref(&will), 1).unwrap(),
                next: None,
            },
        );
        assert!(!publishes(&page), "read {n}: published");
        assert!(matches!(
            answer(&mut owner, expiry, committed(closed(n, n))),
            StepOutcome::Applied { .. }
        ));
    }
    assert!(owner.will_discovery_owed(), "the Will is still owed");
}

/// The end of a session without a route changes no route revision: a page
/// that arrives beside its expiry is published at once.
#[test]
fn a_will_page_beside_the_expiry_of_a_session_without_routes_is_published() {
    let mut owner = world(8);
    let by1 = open_session(&mut owner, 1, EXPIRY);
    let detached = detach_session(&mut owner, 1, by1);
    let read = apply(&mut owner, Input::DiscoverWills);
    let [(effect, Effect::LoadWills { .. })] = read.as_slice() else {
        panic!("a read of the inventory: {read:?}");
    };
    admitted(&mut owner, expire_input(1, by1, detached)).expect("an expiry joins");
    let page = apply(
        &mut owner,
        Input::WillPage {
            effect: *effect,
            items: BoundedVec::from_slice(core::slice::from_ref(&pending_will()), 1).unwrap(),
            next: None,
        },
    );
    assert!(publishes(&page), "the Will was not published: {page:?}");
}
