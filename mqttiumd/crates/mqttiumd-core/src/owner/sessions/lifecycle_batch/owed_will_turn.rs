//! A Will and the lifecycle operations of unrelated clients. Its read needs
//! no route and starts beside them. Its command names the routes: it is
//! planned once those that move them are answered, and no other joins them.

use super::*;
use crate::contract::packet::Qos;
use crate::contract::will::{WillIntent, WillSpec, WillState};

/// The Will of a client whose connection was lost, read from the inventory.
fn page(owner: &mut Owner) -> Input {
    let load = apply(owner, Input::DiscoverWills);
    let [(effect, Effect::LoadWills { .. })] = load.as_slice() else {
        panic!("no read of the inventory: {load:?}");
    };
    let due = WillIntent {
        id: OperationId::new(
            owner.incarnation,
            owner.epoch,
            owner.id,
            OperationSeq::new(9),
        ),
        session: SessionId::new(99),
        client_id: bytes(b"lost"),
        owner: None,
        spec: WillSpec {
            retain: false,
            qos: Qos::AtLeastOnce,
            topic: bytes(b"atelier/presence/status"),
            payload: bytes(b"offline"),
            properties: Default::default(),
        },
        state: WillState::Due(0),
    };
    Input::WillPage {
        effect: *effect,
        items: BoundedVec::from_slice(&[due], 1).expect("one"),
        next: None,
        next_due: None,
    }
}

/// Lifecycle operations overlap for ever, each admitted before the one ahead
/// is answered. The read starts beside them. The Will goes after those that
/// change the routes and were in flight when its page came: no other such one
/// joins them meanwhile, and the openings go on.
#[test]
fn an_owed_will_goes_while_unrelated_opens_overlap() {
    let mut owner = world(64);
    let opened_by = open_session(&mut owner, 1, EXPIRY);
    let detached = detach_session(&mut owner, 1, opened_by);
    let other = open_session(&mut owner, 4, EXPIRY);
    subscribe(&mut owner, 1);
    subscribe(&mut owner, 4);
    let first = persist(&apply(&mut owner, open_input(2, &[2], EXPIRY)));
    let page = page(&mut owner);
    // The end of a session with a subscription moves the routes.
    let second = persist(&apply(&mut owner, expire_input(1, opened_by, detached)));
    let _ = answer(&mut owner, first, committed(opened(2, EXPIRY, 0)));
    drain(&mut owner);
    let StepOutcome::NeedCapacity { input, need, .. } = owner.step_checked(page, TURN) else {
        panic!("the Will was planned beside the end of a session");
    };
    assert_eq!(need.wake, WakeCondition::ResultDelivered);
    // The adapter keeps the page as a packet that waits for the routes.
    owner.set_lifecycle_barrier(LifecycleBarrier::RouteChanges);
    assert!(admitted(&mut owner, end_input(4, other)).is_none());
    assert!(admitted(&mut owner, open_input(3, &[3], EXPIRY)).is_some());
    let _ = answer(&mut owner, second, committed(closed(1, 1)));
    let planned = apply(&mut owner, input);
    assert!(
        planned
            .iter()
            .any(|(_, effect)| matches!(effect, Effect::Persist { command }
                if matches!(command.recipe.get().inner_publication(), Recipe::WillPublication(_)))),
        "{planned:?}"
    );
}
