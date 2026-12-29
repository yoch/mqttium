//! The text of a filter, held once by all that name it, goes with the last
//! of them.

use mqttiumd_contract::capacity::BoundedVec;
use mqttiumd_contract::command::UpdateSubscriptions;
use mqttiumd_contract::effects::RecoveredFact;
use mqttiumd_lab::store::conformance::{World, open, operation_id};

use super::*;

const FILTER: &[u8] = b"site/device/+/state";

fn text() -> SharedBytes {
    SharedBytes::copy_from(FILTER, FILTER.len()).unwrap()
}

/// `session` subscribes to `filter`, or leaves it.
fn change(
    world: &mut World<VolatileStore>,
    sequence: u64,
    session: SessionId,
    filter: SharedBytes,
    granted: Option<Qos>,
) {
    let change = GrantedSubscriptionChange {
        topic: filter,
        granted,
        options: SubscriptionOptions::DEFAULT,
        identifier: None,
    };
    let update = Recipe::UpdateSubscriptions(UpdateSubscriptions {
        operation: operation_id(world.epoch, sequence),
        session,
        session_revision: Revision::new(1),
        route_revision: world.store.route_revision,
        changes: BoundedVec::from_slice(&[change], 1).unwrap(),
    });
    let command = Command {
        recipe: FrozenRecipe::freeze(update).unwrap(),
        payload: None,
        digest: None,
    };
    assert!(world.store.apply(&command).committed_now());
}

/// The text the row of the filter holds, which its sessions share.
fn held(store: &VolatileStore, sessions: &[SessionId]) -> SharedBytes {
    let (held, _) = store.routes.get_key_value(FILTER).unwrap();
    for session in sessions {
        let of_session = store.routes_by_session[session].get(FILTER).unwrap();
        assert!(of_session.shares_storage_with(held));
    }
    held.clone()
}

/// Every order of three.
const ORDERS: [[usize; 3]; 6] = [
    [0, 1, 2],
    [0, 2, 1],
    [1, 0, 2],
    [1, 2, 0],
    [2, 0, 1],
    [2, 1, 0],
];

/// One session leaves the filter, another ends, and the receipts of their
/// SUBSCRIBE packets are collected.
#[test]
fn the_text_of_a_filter_goes_with_its_last_holder() {
    for order in ORDERS {
        let mut world = World::new(&VolatileStore::create);
        let (leaves, ends) = (world.b, world.c);
        let (first, second) = (text(), text());
        change(&mut world, 1, leaves, first.clone(), Some(Qos::AtLeastOnce));
        change(&mut world, 2, ends, second.clone(), Some(Qos::AtMostOnce));
        // The same session again.
        let again = text();
        change(&mut world, 3, ends, again.clone(), Some(Qos::AtLeastOnce));
        assert!(held(&world.store, &[leaves, ends]).shares_storage_with(&first));

        let mut left = [false; 3];
        for (step, event) in order.into_iter().enumerate() {
            match event {
                0 => change(&mut world, 4, leaves, text(), None),
                1 => {
                    let end = AdminCommand::DeleteSession { session: ends };
                    world.store.admin(end).unwrap();
                }
                _ => {
                    let through = world.epoch;
                    world.epoch = open(&mut world.store);
                    let collect = AdminCommand::CollectClosedEpochs { through };
                    world.store.admin(collect).unwrap();
                }
            }
            left[event] = true;
            let sessions = usize::from(!left[0]) + usize::from(!left[1]);
            let row = usize::from(sessions > 0);
            let receipt = usize::from(!left[2]);
            let what = format!("{order:?}, step {step}");
            assert_eq!(first.holders(), 1 + row + sessions + receipt, "{what}");
            for own in [&second, &again] {
                assert_eq!(own.holders(), 1 + receipt, "{what}");
            }
        }
    }
}

/// A start makes one text for each filter, which its facts share.
#[test]
fn a_filter_has_one_text_after_a_start() {
    let mut world = World::new(&VolatileStore::create);
    let sessions = [world.b, world.c];
    for (sequence, session) in (1..).zip(sessions) {
        change(
            &mut world,
            sequence,
            session,
            text(),
            Some(Qos::AtLeastOnce),
        );
    }
    for order in [[0, 1], [1, 0]] {
        let mut store = VolatileStore::reopen(world.store.snapshot().unwrap());
        let filter = held(&store, &sessions);
        let mut routes = Vec::new();
        let mut cursor = None;
        loop {
            // One fact a page: the pages of a filter share its text too.
            let page = store.recover(cursor, 1).unwrap();
            for fact in page.facts.as_slice() {
                if let RecoveredFact::Route { topic, .. } = fact
                    && topic.as_slice() == FILTER
                {
                    routes.push(topic.clone());
                }
            }
            cursor = page.next;
            if cursor.is_none() {
                break;
            }
        }
        assert_eq!(routes.len(), sessions.len());
        assert!(
            routes
                .iter()
                .all(|topic| topic.shares_storage_with(&filter))
        );
        drop(routes);
        assert_eq!(filter.holders(), 1 + 1 + sessions.len());
        for session in order {
            let end = AdminCommand::DeleteSession {
                session: sessions[session],
            };
            store.admin(end).unwrap();
        }
        assert_eq!(filter.holders(), 1);
    }
}
