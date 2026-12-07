//! Guards of the transition contract (record 0074, as amended) that hold
//! across the states of an inbound exchange: the guard every PUBLISH meets
//! before its slot is examined, and the late results judged first by the
//! effect they answer, then by the terminal history the owner retains.
//! Fixtures from `release_requested.rs` and `release_wake.rs`.

use super::release_requested::{
    WHOLE, applied, kinds, phase, publish, pubrel, resumed_with, taken,
};
use super::release_wake::subscribe;
use super::*;

/// The guard every PUBLISH meets first: while an unrelated SUBSCRIBE waits
/// for its result, a PUBLISH of an identifier in any state of its exchange
/// (none, admission pending, PUBREL awaited, release requested, release
/// pending) is handed back intact before its slot is examined and waits for
/// that result; nothing is drawn or emitted and every exchange is kept. The
/// repeat of an admission still pending, on the same connection, is among
/// them. With nothing pending that repeat is absorbed, as the row
/// `inbound_qos2.admission_pending.publish.repeat_on_live_connection` says.
#[test]
fn a_publish_waits_behind_a_pending_control_in_every_state_then_a_repeat_is_absorbed() {
    use ExchangePhase::{AdmissionPending, AwaitPubrel, ReleasePending, ReleaseRequested};
    // Identifiers 1 to 4 await their PUBREL.
    let mut owner = resumed_with(64, 4);
    let admitted = applied(&mut owner, publish(20, 1));
    assert!(kinds(&admitted).contains(&"Persist"), "{admitted:?}");
    assert_eq!(
        kinds(&applied(&mut owner, pubrel(2, 2))),
        ["ReleaseInbound", "ArmDeadline"]
    );
    owner.set_reply_room(ReplyRoom { free: 0 });
    assert!(applied(&mut owner, pubrel(3, 3)).is_empty());
    owner.set_reply_room(ReplyRoom::UNBOUNDED);
    let states = [
        (30, None),
        (20, Some(AdmissionPending)),
        (1, Some(AwaitPubrel)),
        (3, Some(ReleaseRequested)),
        (2, Some(ReleasePending)),
    ];
    for (raw, at) in states {
        assert_eq!(phase(&owner, raw), at, "{raw}");
    }
    applied(
        &mut owner,
        Input::ConnectionSettings {
            connection: ConnectionGeneration::new(super::release_requested::CONN),
            receive_maximum: 8,
            maximum_packet_size: 65536,
        },
    );
    let subscribed = applied(&mut owner, subscribe(40, 4));
    assert!(kinds(&subscribed).contains(&"Persist"), "{subscribed:?}");
    for (order, (raw, at)) in (5..).zip(states) {
        let counters = owner.counters;
        let outcome = owner.step_checked(publish(raw, order), WHOLE);
        let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
            panic!("{at:?}: {outcome:?}");
        };
        assert_eq!(input, publish(raw, order), "{at:?}: handed back intact");
        assert_eq!(need.resource, Resource::ResultSlots, "{at:?}");
        assert_eq!(need.wake, WakeCondition::ResultDelivered, "{at:?}");
        assert_eq!(owner.counters, counters, "{at:?}: nothing drawn");
        assert_eq!(owner.outbox().len(), 0, "{at:?}: nothing emitted");
        for (raw, at) in states {
            assert_eq!(phase(&owner, raw), at, "{raw}: kept");
        }
    }

    let mut owner = resumed_with(64, 0);
    applied(&mut owner, publish(20, 1));
    let counters = owner.counters;
    let outcome = owner.step_checked(publish(20, 2), WHOLE);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "absorbed: {outcome:?}"
    );
    assert!(taken(&mut owner).is_empty(), "no command, no answer");
    assert_eq!(owner.counters, counters, "nothing drawn");
    assert_eq!(phase(&owner, 20), Some(AdmissionPending));
}
