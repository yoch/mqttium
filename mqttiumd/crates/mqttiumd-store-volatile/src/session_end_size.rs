//! What the end of one session visits in the store's tables: what that
//! session holds, not what the others hold. Counted in rows
//! (`note_end_visited`), never timed.
use super::*;

/// The filters every session of a store is subscribed to.
const FILTERS: [&[u8]; 4] = [b"a", b"b/+", b"c/#", b"d"];
const OTHERS: u64 = 1_000;
/// A list of subscribers this short may be searched from end to end.
const SHORT: u64 = 32;

fn bytes(value: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(value, 64).unwrap()
}

/// A session of the client `n`, subscribed to every filter, with a Will
/// armed by the operation that opened it.
fn subscribed(store: &mut VolatileStore, n: u64) -> SessionId {
    let client = format!("client-{n}").into_bytes();
    let Ok(AdminDone::SessionCreated { session, .. }) = store.admin(AdminCommand::CreateSession {
        client_id: client.clone(),
    }) else {
        panic!("client {n} has no session")
    };
    for topic in FILTERS {
        store
            .admin(AdminCommand::AddRoute {
                topic: topic.to_vec(),
                session,
                qos: Qos::AtLeastOnce,
            })
            .unwrap();
    }
    let opened_by = OperationId::new(
        StoreIncarnation::new(1),
        RunEpoch::new(1),
        LogicalOwnerId::new(0),
        OperationSeq::new(session.get()),
    );
    store
        .sessions
        .unwritten()
        .set_opened_by(session, Some(opened_by));
    store.wills.unwritten().insert(WillIntent {
        id: opened_by,
        session,
        client_id: bytes(&client),
        owner: None,
        spec: mqttiumd_contract::will::WillSpec {
            retain: false,
            qos: Qos::AtMostOnce,
            topic: bytes(b"w"),
            payload: bytes(b"gone"),
            properties: Default::default(),
        },
        state: WillState::Armed,
    });
    session
}

/// The rows visited by the end of one session among `others`, half of
/// them older and half younger. Its Will is then to be published, theirs
/// are not, and each filter keeps them in the order they subscribed.
fn rows_visited(others: u64) -> u64 {
    let mut store = VolatileStore::create(
        StoreIncarnation::new(1),
        Limits {
            max_sessions: 2_000,
            max_route_targets: 2_000,
            ..mqttiumd_lab::store::conformance::fixture_limits()
        },
    );
    let mut kept: Vec<_> = (0..others / 2).map(|n| subscribed(&mut store, n)).collect();
    let ending = subscribed(&mut store, others);
    kept.extend((others / 2..others).map(|n| subscribed(&mut store, n)));
    let before = END_VISITED.with(std::cell::Cell::get);
    store
        .admin(AdminCommand::DeleteSession { session: ending })
        .unwrap();
    let visited = END_VISITED.with(std::cell::Cell::get) - before;
    for filter in FILTERS {
        let left: Vec<_> = store.routes.get(filter).map_or_else(Vec::new, |targets| {
            targets.iter().map(|t| t.session).collect()
        });
        assert_eq!(left, kept, "the subscribers of {filter:?}");
    }
    assert_eq!(store.total_routes, kept.len() * FILTERS.len());
    for intent in store.wills.rows().values() {
        let state = if intent.session == ending {
            WillState::Due(AT_ONCE)
        } else {
            WillState::Armed
        };
        assert_eq!(intent.state, state, "the Will of {:?}", intent.session);
    }
    visited
}

#[test]
fn the_end_of_a_session_visits_only_what_it_holds() {
    let visited = [0, SHORT / 2, OTHERS].map(rows_visited);
    println!(
        "rows visited by one end among 0, {} and {OTHERS} others: {visited:?}",
        SHORT / 2
    );
    assert!(
        visited
            .iter()
            .all(|rows| *rows <= FILTERS.len() as u64 * SHORT + 1),
        "one end visited {visited:?} rows among 0, {} and {OTHERS} other sessions",
        SHORT / 2
    );
}
