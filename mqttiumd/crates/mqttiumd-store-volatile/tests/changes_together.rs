//! The subscription changes of several clients in one group, in every store:
//! all name the number of the subscriptions that the broker held when it sent
//! them, and each is judged on what those before it left.

use std::path::Path;

use mqttiumd_contract::capacity::BoundedVec;
use mqttiumd_contract::command::{Command, FrozenRecipe, Recipe, UpdateSubscriptions};
use mqttiumd_contract::ids::{Revision, SessionId};
use mqttiumd_contract::outcome::{CommitFacts, RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions};
use mqttiumd_lab::store::conformance::{
    INCARNATION, World, accounts_match_what_is_held, fixture_limits, operation_id,
};
use mqttiumd_lab::store::durable::MemoryStore;
use mqttiumd_store_api::{AdminCommand, AdminDone, Applied, DurableStore, Limits, ReceiptLimit};
use mqttiumd_store_sqlite::SqliteStore;
use mqttiumd_store_volatile::{LogStore, VolatileStore};

/// The most commands that the writer gives to SQLite at once.
const TOGETHER: usize = 64;

fn limits(max_subscriptions: usize, of_one_session: usize) -> Limits {
    Limits {
        max_sessions: TOGETHER + 3,
        max_subscriptions,
        max_subscriptions_per_session: of_one_session,
        max_route_targets: TOGETHER + 3,
        max_targets_per_admission: TOGETHER + 3,
        receipt_slots: ReceiptLimit::of(1024),
        ..fixture_limits()
    }
}

/// The fixture and `TOGETHER` sessions without a subscription.
fn prepared<S: DurableStore>(mut store: S) -> (World<S>, Vec<SessionId>) {
    let clients = (0..TOGETHER)
        .map(|n| {
            let client_id = format!("client-{n}").into_bytes();
            match store.admin(AdminCommand::CreateSession { client_id }) {
                Ok(AdminDone::SessionCreated { session, .. }) => session,
                other => panic!("no session: {other:?}"),
            }
        })
        .collect();
    (World::prepare(store), clients)
}

fn change<S>(
    world: &World<S>,
    sequence: u64,
    session: SessionId,
    filters: &[(&str, bool)],
) -> Command {
    let changes: Vec<_> = (filters.iter())
        .map(|(filter, held)| GrantedSubscriptionChange {
            topic: SharedBytes::copy_from(filter.as_bytes(), 256).expect("fits"),
            granted: held.then_some(Qos::AtLeastOnce),
            options: SubscriptionOptions::DEFAULT,
        })
        .collect();
    let recipe = Recipe::UpdateSubscriptions(UpdateSubscriptions {
        operation: operation_id(world.epoch, sequence),
        session,
        session_revision: Revision::new(1),
        route_revision: world.route_revision,
        changes: BoundedVec::from_slice(&changes, 8).expect("fits"),
    });
    Command {
        recipe: FrozenRecipe::freeze(recipe).expect("well formed"),
        payload: None,
        digest: None,
    }
}

/// How many of `replies` were kept, after a check that the number of the
/// subscriptions went up by one for each.
fn kept(from: Revision, replies: &[Applied]) -> usize {
    let mut number = from;
    let mut kept = 0;
    for reply in replies {
        if let StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SubscriptionsChanged {
            route_revision,
            ..
        })) = reply.reply()
        {
            number = number.checked_next().expect("a number");
            assert_eq!(route_revision, number);
            kept += 1;
        } else {
            assert!(
                matches!(
                    reply.reply(),
                    StoreReply::Outcome(StoreOutcome::RejectedCertain(
                        RejectReason::CapacityExceeded(_)
                    ))
                ),
                "{reply:?}"
            );
        }
    }
    kept
}

/// Plays `group` as one group in memory, on the log and on SQLite, and one
/// command after the other in the reference store. All answer the same, hold
/// the same, and the log gives the same again when it is read back.
fn everywhere(
    limits: Limits,
    group: impl Fn(&World<MemoryStore>, &[SessionId]) -> Vec<Command>,
) -> usize {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-changes-{}-{}",
        std::process::id(),
        limits.max_subscriptions
    ));
    std::fs::create_dir_all(&dir).expect("a directory");
    let log_path = dir.join("log.sqlite");
    let log_at = |path: &Path, again| {
        LogStore::open_or_create(path, INCARNATION, limits, None, again).expect("a log")
    };
    let (mut reference, clients) = prepared(MemoryStore::create(INCARNATION, limits));
    let commands = group(&reference, &clients);
    let refs: Vec<&Command> = commands.iter().collect();
    let expected: Vec<Applied> = refs.iter().map(|c| reference.store.apply(c)).collect();
    let state = reference.store.snapshot().expect("a state");
    accounts_match_what_is_held(&state).expect("true accounts");

    let (mut memory, _) = prepared(VolatileStore::create(INCARNATION, limits));
    assert_eq!(memory.store.apply_group(&refs).expect("a group"), expected);
    assert_eq!(memory.store.snapshot().as_ref(), Ok(&state));
    let (mut sqlite, _) = prepared(
        SqliteStore::create(&dir.join("sql.sqlite"), INCARNATION, limits).expect("a database"),
    );
    assert_eq!(sqlite.store.apply_group(&refs).expect("a group"), expected);
    assert_eq!(sqlite.store.snapshot().as_ref(), Ok(&state));
    let (mut log, _) = prepared(log_at(&log_path, false));
    assert_eq!(log.store.apply_group(&refs).expect("a group"), expected);
    assert_eq!(log.store.snapshot().as_ref(), Ok(&state));
    drop(log);
    assert_eq!(log_at(&log_path, true).snapshot().as_ref(), Ok(&state));
    std::fs::remove_dir_all(&dir).expect("removed");
    kept(reference.route_revision, &expected)
}

/// Sixty-four clients subscribe in one group, half of them to one filter, and
/// there is room for forty: forty are kept, whoever the others are.
#[test]
fn a_group_of_changes_stops_at_the_limit_of_the_subscriptions() {
    let kept = everywhere(limits(2 + 40, 8), |world, clients| {
        (clients.iter().zip(1..))
            .map(|(client, n)| {
                let own = format!("own/{n}");
                let filter = if n % 2 == 0 { "shared" } else { own.as_str() };
                change(world, n, *client, &[(filter, true)])
            })
            .collect()
    });
    assert_eq!(kept, 40);
}

/// A place that one client leaves serves the client behind it in the group.
#[test]
fn a_place_left_in_a_group_serves_the_next_change() {
    let kept = everywhere(limits(2 + 3, 8), |world, clients| {
        let mut group: Vec<Command> = (clients[..5].iter().zip(1..))
            .map(|(client, n)| change(world, n, *client, &[("shared", true)]))
            .collect();
        group.insert(4, change(world, 9, world.b, &[("p1/example", false)]));
        group
    });
    assert_eq!(kept, 3 + 1 + 1);
}

/// The limit of one client refuses its change, and none of the others.
#[test]
fn the_limit_of_one_client_holds_in_a_group() {
    let kept = everywhere(limits(1024, 2), |world, clients| {
        (clients.iter().zip(1..))
            .map(|(client, n)| {
                let filters = [("a", true), ("b", true), ("c", true)];
                change(
                    world,
                    n,
                    *client,
                    &filters[..if n % 4 == 0 { 3 } else { 2 }],
                )
            })
            .collect()
    });
    assert_eq!(kept, TOGETHER - TOGETHER / 4);
}
