//! A Will that waits for its delay: the owner reads the inventory when its time
//! comes, not before, and forgets none.

use super::super::*;
use super::capacity_wake::{applied, bytes, idle, will, world};
use super::ends::committed;
use crate::contract::session::{
    SessionCancellations, SessionChange, SessionDetachment, SessionEndReason, SessionExpiry,
    SessionGuard,
};
use crate::contract::will::{WillIntent, WillProperties, WillSpec};

const SECOND: u64 = 1_000_000_000;

fn time(owner: &mut Owner, seconds: u64) {
    let now = MessageTime {
        logical: seconds * SECOND,
    };
    applied(owner, Input::MessageClock { now });
}

/// Session `id` opens at the 10th second with a Will that waits for `delay`
/// seconds.
fn opens(owner: &mut Owner, id: u64, delay: u32, expiry: SessionExpiry) -> OperationId {
    let will = WillSpec {
        properties: WillProperties {
            delay,
            ..WillProperties::default()
        },
        ..will(1).spec
    };
    let open = Input::OpenSessionWillAt {
        owner: None,
        connection: ConnectionGeneration::new(20 + id),
        client_id: bytes(&[b'a' + u8::try_from(id).expect("small")]),
        clean_start: false,
        expiry,
        now: 10 * SECOND,
        will: Some(will),
    };
    let effects = applied(owner, open);
    committed(owner, &effects, |_| SessionChange::Opened {
        session: SessionId::new(id),
        revision: Revision::new(1),
        session_present: false,
        expiry,
        retired: None,
        route_revision: Revision::new(1),
        cancelled: SessionCancellations::default(),
    })
}

/// Its connection is lost at the 20th second.
fn lost(owner: &mut Owner, id: u64, opened_by: OperationId, expiry: SessionExpiry) {
    let session = SessionId::new(id);
    let end = Input::EndSessionWill {
        connection: ConnectionKey {
            session,
            generation: ConnectionGeneration::new(20 + id),
        },
        opened_by: Some(opened_by),
        expiry,
        observed_at: 20 * SECOND,
        publish: true,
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
                deadline: expiry.deadline(20 * SECOND).expect("in time"),
            },
        },
    });
}

/// The owner reads the inventory at `at` seconds, and finds `items`; the next
/// one is due at `next_due` seconds.
fn read(
    owner: &mut Owner,
    at: u64,
    items: &[WillIntent],
    next_due: Option<u64>,
) -> Vec<(EffectId, Effect)> {
    let load = applied(owner, Input::DiscoverWills);
    let [(effect, Effect::LoadWills { now, .. })] = load.as_slice() else {
        panic!("no read of the inventory: {load:?}");
    };
    assert_eq!(*now, at * SECOND);
    page(owner, *effect, items, next_due)
}

fn page(
    owner: &mut Owner,
    effect: EffectId,
    items: &[WillIntent],
    next_due: Option<u64>,
) -> Vec<(EffectId, Effect)> {
    let page = Input::WillPage {
        effect,
        items: BoundedVec::from_slice(items, 1).expect("one"),
        next: None,
        next_due: next_due.map(|at| at * SECOND),
    };
    applied(owner, page)
}

#[test]
fn a_will_that_waits_owes_a_read_when_it_is_due() {
    for (delay, expiry, due) in [
        (0, SessionExpiry::Never, 20),
        (5, SessionExpiry::Never, 25),
        (5, SessionExpiry::After(3), 23),
        (5, SessionExpiry::OnDisconnect, 20),
    ] {
        let mut owner = world();
        idle(&mut owner);
        let opened_by = opens(&mut owner, 3, delay, expiry);
        lost(&mut owner, 3, opened_by, expiry);
        if due > 20 {
            assert_eq!(owner.next_will(), Some(due * SECOND));
            time(&mut owner, due - 1);
            assert!(!owner.will_discovery_owed(), "{delay} {expiry:?}");
            time(&mut owner, due);
        }
        assert!(owner.will_discovery_owed(), "{delay} {expiry:?}");
        assert!(owner.will_read_at_once());
        assert_eq!(owner.next_will(), None);
        assert!(read(&mut owner, due, &[], None).is_empty());
        assert!(!owner.will_discovery_owed());
    }
}

/// What a page says of the next one brings the wake nearer, and never puts it
/// off: a Will may have been left since the page was read.
#[test]
fn a_page_brings_the_next_read_nearer_only() {
    for (said, next) in [(None, 25), (Some(22), 22), (Some(30), 25)] {
        let mut owner = world();
        time(&mut owner, 20);
        let load = applied(&mut owner, Input::DiscoverWills);
        let opened_by = opens(&mut owner, 3, 5, SessionExpiry::Never);
        lost(&mut owner, 3, opened_by, SessionExpiry::Never);
        assert!(page(&mut owner, load[0].0, &[], said).is_empty());
        assert_eq!(owner.next_will(), Some(next * SECOND), "{said:?}");
    }
    // Its time has come while the page was on its way.
    let mut owner = world();
    let load = applied(&mut owner, Input::DiscoverWills);
    time(&mut owner, 40);
    assert!(page(&mut owner, load[0].0, &[], Some(30)).is_empty());
    assert!(owner.will_discovery_owed());
}

/// Its client asks for a new session, which waits for the Will: the end of the
/// one it leaves makes the Will due.
#[test]
fn the_end_of_an_absent_session_makes_its_will_due() {
    let mut owner = world();
    idle(&mut owner);
    let opened_by = opens(&mut owner, 3, 50, SessionExpiry::Never);
    lost(&mut owner, 3, opened_by, SessionExpiry::Never);
    let session = SessionId::new(3);
    let client = bytes(b"d");
    assert_eq!(owner.resumed_by(&client, false, 0), Some(session));
    assert_eq!(owner.resumed_by(&client, true, 0), None);
    let guard = SessionGuard {
        session,
        opened_by: Some(opened_by),
    };
    let reason = SessionEndReason::Replaced;
    let effects = applied(&mut owner, Input::EndAbsentSession { guard, reason });
    committed(&mut owner, &effects, |_| SessionChange::Closed {
        session,
        route_revision: Revision::new(1),
        cancelled: SessionCancellations::default(),
    });
    assert!(owner.will_discovery_owed());
    assert_eq!(owner.resumed_by(&client, false, 0), None);
}

/// A Will may have gone because its session ends by the time of a read: no open
/// says after it that it is earlier.
#[test]
fn an_open_is_no_earlier_than_a_read_before_it() {
    let mut owner = world();
    time(&mut owner, 30);
    let _ = applied(&mut owner, Input::DiscoverWills);
    let open = Input::OpenSessionWillAt {
        owner: None,
        connection: ConnectionGeneration::new(30),
        client_id: bytes(b"other"),
        clean_start: false,
        expiry: SessionExpiry::Never,
        now: 29 * SECOND,
        will: None,
    };
    let effects = applied(&mut owner, open);
    let Some((_, Effect::Persist { command })) = effects.first() else {
        panic!("no open: {effects:?}");
    };
    let Recipe::SessionLifecycle(lifecycle) = command.recipe.get() else {
        panic!("another command");
    };
    assert!(matches!(
        lifecycle.action,
        crate::contract::session::SessionAction::OpenWillAt { now, .. } if now == 30 * SECOND
    ));
}
