//! The end of a session owes a read of the Wills if it leaves one, or
//! returns what one put off waits for, and otherwise none.

use super::super::*;
use super::capacity_wake::{applied, bytes, idle, refused, world};
use crate::contract::session::{
    SessionCancellations, SessionChange, SessionDetachment, SessionExpiry,
};
use crate::contract::will::WillSpec;

/// The store commits the session command among `effects`, which makes
/// `change`.
pub(super) fn committed(
    owner: &mut Owner,
    effects: &[(EffectId, Effect)],
    change: impl FnOnce(OperationId) -> SessionChange,
) -> OperationId {
    let (effect, operation) = effects
        .iter()
        .find_map(|(effect, value)| match value {
            Effect::Persist { command } => Some((*effect, command.recipe.operation())),
            _ => None,
        })
        .expect("a command of the session");
    let facts = CommitFacts::SessionLifecycle(change(operation));
    let reply = StoreReply::Outcome(StoreOutcome::Committed(facts));
    let input = Input::StoreResult {
        effect,
        operation,
        reply,
    };
    applied(owner, input);
    operation
}

/// Session `id` opens, with a Will or without, and ends; `publish` as a loss
/// does, or not, as a DISCONNECT. Whether its end leaves a read owed.
fn end_owes_a_read(
    owner: &mut Owner,
    id: u64,
    with_a_will: bool,
    publish: bool,
    expiry: SessionExpiry,
) -> bool {
    let connection = ConnectionGeneration::new(20 + id);
    let session = SessionId::new(id);
    let will = with_a_will.then(|| WillSpec {
        retain: false,
        qos: Qos::AtMostOnce,
        topic: bytes(b"status"),
        payload: bytes(b"offline"),
        properties: Default::default(),
    });
    let open = Input::OpenSessionWillAt {
        owner: None,
        connection,
        client_id: bytes(&[b'a' + u8::try_from(id).expect("small")]),
        clean_start: false,
        expiry,
        now: 10,
        will,
    };
    let effects = applied(owner, open);
    let opened_by = committed(owner, &effects, |_| SessionChange::Opened {
        session,
        revision: Revision::new(1),
        session_present: false,
        expiry,
        retired: None,
        route_revision: Revision::new(1),
        cancelled: SessionCancellations::default(),
    });
    assert!(!owner.will_discovery_owed(), "an open owes a read");
    let end = Input::EndSessionWill {
        connection: ConnectionKey {
            session,
            generation: connection,
        },
        opened_by: Some(opened_by),
        expiry,
        observed_at: 11,
        publish,
    };
    let effects = applied(owner, end);
    committed(owner, &effects, |operation| match expiry {
        SessionExpiry::OnDisconnect => SessionChange::Closed {
            session,
            route_revision: Revision::new(1),
            cancelled: SessionCancellations::default(),
        },
        _ => SessionChange::Detached {
            session,
            expiry,
            detached: SessionDetachment {
                operation,
                deadline: None,
            },
        },
    });
    owner.will_discovery_owed()
}

#[test]
fn an_end_owes_a_read_only_if_it_leaves_a_will() {
    for expiry in [SessionExpiry::OnDisconnect, SessionExpiry::Never] {
        for (id, with_a_will, publish) in [
            (3, true, true),
            (4, true, false),
            (5, false, true),
            (6, false, false),
        ] {
            let mut owner = world();
            idle(&mut owner);
            let owed = end_owes_a_read(&mut owner, id, with_a_will, publish, expiry);
            assert_eq!(
                owed,
                with_a_will && publish,
                "{expiry:?} {with_a_will} {publish}"
            );
        }
    }
}

/// A session ends and leaves a Will while the inventory is read, too late for
/// the page, which is empty: the read that this end owes stays owed.
#[test]
fn an_end_beside_an_empty_page_keeps_its_read() {
    let mut owner = world();
    let load = applied(&mut owner, Input::DiscoverWills);
    let [(effect, Effect::LoadWills { .. })] = load.as_slice() else {
        panic!("no read of the inventory: {load:?}");
    };
    assert!(end_owes_a_read(
        &mut owner,
        3,
        true,
        true,
        SessionExpiry::Never
    ));
    let page = Input::WillPage {
        effect: *effect,
        items: BoundedVec::from_slice(&[], 1).expect("none"),
        next: None,
        next_due: None,
    };
    assert!(applied(&mut owner, page).is_empty());
    assert!(
        owner.will_discovery_owed(),
        "the page took the read that the end owes"
    );
}

/// A Will refused for the references of the stored messages waits: a session
/// that goes returns those of its own, and a Will cancelled its room, though
/// its session stays. A session that stays and had none returns nothing.
#[test]
fn an_end_that_returns_what_a_will_waits_for_owes_a_read() {
    for (with_a_will, publish, expiry, owes) in [
        (false, true, SessionExpiry::OnDisconnect, true),
        (true, false, SessionExpiry::Never, true),
        (false, false, SessionExpiry::Never, false),
    ] {
        let mut owner = world();
        let reason = RejectReason::CapacityExceeded(Resource::References);
        let _ = refused(&mut owner, reason);
        let owed = end_owes_a_read(&mut owner, 3, with_a_will, publish, expiry);
        assert_eq!(owed, owes, "{expiry:?} {with_a_will} {publish}");
    }
}
