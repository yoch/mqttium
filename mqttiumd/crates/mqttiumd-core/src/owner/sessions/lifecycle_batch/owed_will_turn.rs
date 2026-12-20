//! An owed read of the Will inventory, with no CONNECT waiting for its
//! Will, against a lifecycle kept live by overlapping opens of unrelated
//! clients: each new open would join the live flights before the older one
//! finishes, so the lifecycle would never empty. Overdue, the read raises
//! the drain barrier: the next open waits, the lifecycle drains, the read
//! starts, and no operation joins the idle lifecycle until its page.

use super::*;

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
    // While the read runs, the idle lifecycle admits nothing: its page is
    // planned against the routes of an idle lifecycle.
    runtime_rule(&mut owner);
    assert!(admitted(&mut owner, open_input(100, &[100], EXPIRY)).is_none());
    // The page is answered (no Will stored): operations join again.
    apply(
        &mut owner,
        Input::WillPage {
            effect: read.unwrap(),
            items: BoundedVec::from_slice(&[], 1).unwrap(),
            next: None,
        },
    );
    assert!(!runtime_rule(&mut owner));
    assert!(!owner.will_read_waits_first());
    assert!(admitted(&mut owner, open_input(100, &[100], EXPIRY)).is_some());
}
