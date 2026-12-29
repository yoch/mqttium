//! A release that the end of its session has overtaken. The revocation of a
//! session is the one end that does not wait for the releases of its exchanges
//! (`Owner::releases_unresolved`): the store may commit it first, find the
//! exchange gone with the session, and refuse the release. An end by an expiry,
//! by a Clean Start or with its connection waits for them in the runtime
//! (`ClosingGeneration::is_settled`). Fixtures from `release_requested.rs`.

use super::release_requested::{
    CONN, SESSION, WHOLE, applied, exchange, phase, publish, pubrel, resumed_with, taken,
};
use super::*;
use crate::contract::ids::LogicalTime;
use crate::contract::session::{SessionCancellations, SessionChange, SessionGuard};
use alloc::vec::Vec;

type Asked = (EffectId, OperationId);

/// The command among `effects`.
fn persisted(effects: &[(EffectId, Effect)]) -> Option<Asked> {
    effects.iter().find_map(|(effect, taken)| match taken {
        Effect::Persist { command } => Some((*effect, command.recipe.operation())),
        _ => None,
    })
}

pub(super) fn revoke() -> Input {
    let guard = SessionGuard {
        session: SESSION,
        opened_by: None,
    };
    Input::EndAbsentSession {
        guard,
        reason: crate::contract::session::SessionEndReason::PolicyRevoked,
    }
}

/// The release of exchange 1 is with the store, the client is gone and its
/// session is revoked: the release, and the end if it has left the box.
fn revoked(before: impl FnOnce(&mut Owner)) -> (Owner, Asked, Option<Asked>) {
    let mut owner = resumed_with(64, 2);
    owner.enable_session_lifecycle();
    before(&mut owner);
    let release = persisted(&applied(&mut owner, pubrel(1, 2))).expect("a release");
    let connection = ConnectionGeneration::new(CONN);
    applied(&mut owner, Input::ConnectionClosed { connection });
    let end = persisted(&applied(&mut owner, revoke()));
    assert!(owner.releases_unresolved(SESSION));
    (owner, release, end)
}

fn answer((effect, operation): Asked, outcome: StoreOutcome) -> Input {
    Input::StoreResult {
        effect,
        operation,
        reply: StoreReply::Outcome(outcome),
    }
}

const REFUSED: StoreOutcome = StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed);

/// The session has ended.
pub(super) fn ended() -> StoreOutcome {
    StoreOutcome::Committed(CommitFacts::SessionLifecycle(SessionChange::Closed {
        session: SESSION,
        route_revision: Revision::new(1),
        cancelled: SessionCancellations::default(),
    }))
}

/// The deadline `token` passes.
fn passes(owner: &mut Owner, token: DeadlineToken) -> Vec<(EffectId, Effect)> {
    let now = LogicalTime::new(1 << 20);
    applied(owner, Input::Deadline { token, now })
}

/// The deadline of the release that is kept.
fn kept(owner: &Owner) -> DeadlineToken {
    let mut slots = owner.slots.iter().map(|(_, slot)| slot);
    let slot = slots.find(|slot| slot.exchange == exchange(1));
    let held = slot.and_then(Slot::in_flight).expect("a release kept");
    assert_eq!(held.phase, CommandPhase::RejectedCertain);
    held.deadline().expect("armed")
}

/// The store does not know what became of the end: the question asked at its
/// deadline.
fn asks_again(owner: &mut Owner, (_, end): Asked) -> Asked {
    let flight = owner.lifecycle.first().expect("the end");
    let token = flight.in_flight.deadline().expect("armed");
    let effects = passes(owner, token);
    let asked = effects.iter().find_map(|(effect, taken)| match taken {
        Effect::ResolveAndFence { operation } if *operation == end => Some(*effect),
        _ => None,
    });
    (asked.expect("a resolution"), end)
}

/// The answer to the release may be read before the answer to the end, and the
/// store may say of the end that it does not know: the session ends all the
/// same, and its exchanges with it.
#[test]
fn a_release_refused_behind_the_end_of_its_session_goes_with_it() {
    for is_known in [true, false] {
        let (mut owner, release, end) = revoked(|_| {});
        let mut end = end.expect("nothing holds it");
        if !is_known {
            applied(&mut owner, answer(end, StoreOutcome::PendingOrUnknown));
        }
        let answered = applied(&mut owner, answer(release, REFUSED));
        assert_eq!(persisted(&answered), None, "not made again at once");
        if !is_known {
            end = asks_again(&mut owner, end);
        }
        applied(&mut owner, answer(end, ended()));
        assert_eq!(owner.held_session(SESSION), None);
        let token = kept(&owner);
        assert!(owner.ended_release_kept_until(token));
        assert!(passes(&mut owner, token).is_empty(), "it goes in silence");
        assert!(owner.slots.is_empty(), "its place is back");
        assert!(!owner.releases_unresolved(SESSION));
    }
}

/// The end was not committed after all: the release was refused for another
/// reason. It is made again, and its next refusal stops the owner.
#[test]
fn a_release_refused_beside_an_end_that_failed_stops_the_owner() {
    for is_known in [true, false] {
        let (mut owner, release, end) = revoked(|_| {});
        let mut end = end.expect("nothing holds it");
        if !is_known {
            applied(&mut owner, answer(end, StoreOutcome::PendingOrUnknown));
        }
        applied(&mut owner, answer(release, REFUSED));
        if !is_known {
            end = asks_again(&mut owner, end);
        }
        applied(&mut owner, answer(end, REFUSED));
        assert_eq!(phase(&owner, 1), Some(ExchangePhase::ReleasePending));
        let token = kept(&owner);
        let again = persisted(&passes(&mut owner, token)).expect("the release");
        assert_ne!(again.1, release.1);
        stops(&mut owner, again, RejectReason::PreconditionFailed);
    }
}

/// `release` is refused for `reason`: the owner stops.
fn stops(owner: &mut Owner, release: Asked, reason: RejectReason) {
    let refused = answer(release, StoreOutcome::RejectedCertain(reason));
    let outcome = owner.step_checked(refused, WHOLE);
    let fault = CoreFault::ReleaseRefused {
        operation: release.1,
        reason,
    };
    assert_eq!(outcome, StepOutcome::Fatal(fault));
}

/// The end of the session explains the exchange that is gone, and nothing else.
/// An end that is still in the box explains nothing.
#[test]
fn the_end_of_a_session_explains_no_other_refusal() {
    for reason in [
        RejectReason::EpochClosed,
        RejectReason::CapacityExceeded(Resource::ExchangeSlots),
    ] {
        let (mut owner, release, end) = revoked(|_| {});
        assert!(end.is_some());
        stops(&mut owner, release, reason);
    }
    // A message of the client has no answer yet: its end waits.
    let (mut owner, release, end) = revoked(|owner| {
        let message = applied(owner, publish(3, 1));
        assert!(persisted(&message).is_some());
    });
    assert_eq!(end, None);
    assert!(taken(&mut owner).is_empty());
    stops(&mut owner, release, RejectReason::PreconditionFailed);
}
