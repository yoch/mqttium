//! An owed read of the Will inventory, with no CONNECT waiting for its
//! Will, against a lifecycle kept live by overlapping opens of unrelated
//! clients: each new open joins the live flights before the older one
//! finishes, so the lifecycle is never empty.

use super::*;

/// The steps given to the owed read: an open admitted beside the live one,
/// the older one answered, the read asked for.
const STEPS: u64 = 16;

#[test]
#[ignore = "an owed Will read waits for an empty lifecycle: overlapping opens postpone it without bound"]
fn an_owed_will_read_starts_while_unrelated_opens_overlap() {
    let mut owner = world(64);
    assert!(owner.will_discovery_owed(), "no read owed at start-up");
    // The first open, live.
    let mut live = persist(&apply(&mut owner, open_input(1, &[1], EXPIRY)));
    let mut live_session = 1;
    let mut started = None;
    for step in 2..=STEPS + 1 {
        // An unrelated client's open joins the live flight.
        let joined = admitted(&mut owner, open_input(step, &[step as u8], EXPIRY))
            .expect("a disjoint open joins the live flight");
        let next = persist(&joined);
        // The older open is answered: the lifecycle still holds the new one.
        assert!(matches!(
            answer(&mut owner, live, committed(opened(live_session, EXPIRY, 0))),
            StepOutcome::Applied { .. }
        ));
        live = next;
        live_session = step;
        // The runtime asks for the owed read.
        let asked = owner.step_checked(Input::DiscoverWills, TURN);
        let read = drain(&mut owner);
        if matches!(asked, StepOutcome::Applied { .. })
            && read
                .iter()
                .any(|(_, effect)| matches!(effect, Effect::LoadWills { .. }))
        {
            started = Some(step - 1);
            break;
        }
        assert_eq!(owner.lifecycle_count(), 1);
    }
    // Control: once the lifecycle empties, the read could start, so only
    // the live flights held it back.
    assert!(matches!(
        answer(&mut owner, live, committed(opened(live_session, EXPIRY, 0))),
        StepOutcome::Applied { .. }
    ));
    let drained = owner.will_discovery_startable();
    assert!(
        started.is_some(),
        "the owed Will read did not start within {STEPS} overlapping opens \
         (startable once the lifecycle is empty: {drained})"
    );
}
