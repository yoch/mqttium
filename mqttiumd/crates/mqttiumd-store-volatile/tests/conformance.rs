//! Full contract conformance, differential parity, and atomic SQLite snapshot
//! verification for `VolatileStore` (ADR 0052).

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use mqttiumd_contract::command::{ClaimDelivery, Command, FinishDelivery, FrozenRecipe, Recipe};
use mqttiumd_contract::ids::{DeliveryId, OutboundPacketId, Revision, StoreIncarnation};
use mqttiumd_contract::outcome::{RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::replay_page::InlineBounds;
use mqttiumd_contract::session::{SessionAction, SessionExpiry, SessionLifecycle};
use mqttiumd_lab::store::conformance::{self, World, fixture_limits, operation_id, publication_id};
use mqttiumd_lab::store::durable::MemoryStore;
use mqttiumd_lab::store::{account_conformance, bounds_conformance, limits_conformance};
use mqttiumd_lab::store::{replay_conformance, retained_conformance, wide_conformance};
use mqttiumd_store_api::{
    AdminCommand, AdminRefused, Budget, Durability, DurableState, DurableStore, Limits, ReadError,
    ReceiptLimit, RunLimits,
};
use mqttiumd_store_sqlite::{
    OpenError, SqliteStore, StoragePolicy, acquire_writer_lock, save_state_atomic,
};
use mqttiumd_store_volatile::{
    Contents, GroupRefused, LogStore, MAX_GROUP, VolatileHandle, VolatileStore,
};

static NEXT: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-volatile-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("isolated directory");
    dir
}

fn log_reopened(
    check: impl Fn(&dyn Fn(StoreIncarnation, Limits) -> LogStore, &dyn Fn(LogStore) -> LogStore),
) {
    let dir = temp_dir("replay-log");
    let last = RefCell::new(None);
    let make = |i, l| {
        let path = dir.join(format!("{}.sqlite", NEXT.fetch_add(1, Ordering::Relaxed)));
        let mut store = LogStore::open_or_create(&path, i, l, None, false).unwrap();
        store.set_inline_replays(InlineBounds::FORMAT);
        *last.borrow_mut() = Some((path, i, l));
        store
    };
    // Recover once by replaying the log and once from its SQLite image.
    for compact in [false, true] {
        check(&make, &|mut store| {
            if compact {
                store.compact().unwrap();
            }
            drop(store);
            let last = last.borrow();
            let (path, i, l) = last.as_ref().unwrap();
            let mut store = LogStore::open_or_create(path, *i, *l, None, true).unwrap();
            store.set_inline_replays(InlineBounds::FORMAT);
            store
        });
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn replay_order_volatile() {
    replay_conformance::replay_order(&paged, &|store| {
        let mut store = VolatileStore::reopen(store.snapshot().unwrap());
        store.set_inline_replays(InlineBounds::FORMAT);
        store
    });
}
#[test]
fn replay_order_log() {
    log_reopened(replay_conformance::replay_order);
}
#[test]
fn consume_above_qos0_volatile() {
    retained_conformance::consume_above_qos0(&paged, &|store| {
        VolatileStore::reopen(store.snapshot().unwrap())
    });
}
#[test]
fn consume_above_qos0_log() {
    log_reopened(retained_conformance::consume_above_qos0);
}
#[test]
fn volatile_passes_full_store_conformance_suite() {
    conformance::all(&VolatileStore::create);
}

#[test]
fn a_new_first_page_ends_the_read_before_it() {
    conformance::a_new_first_page_ends_the_read_before_it(&VolatileStore::create);
}

#[test]
fn volatile_passes_full_retained_conformance_suite() {
    retained_conformance::all(&VolatileStore::create);
}

#[test]
fn a_qos0_message_loses_its_copies_then_its_value() {
    retained_conformance::a_qos0_message_loses_its_copies_then_its_value(
        &VolatileStore::create,
        &|store| VolatileStore::reopen(store.snapshot().expect("the state is read")),
        &|store, commands| store.apply_group(commands).expect("a group"),
    );
}

#[test]
fn volatile_passes_full_message_expiry_conformance_suite() {
    retained_conformance::expiry::all(&VolatileStore::create);
}

/// A case of a store opened on an image that holds a given state.
type ImageCase = fn(&dyn Fn(&DurableState) -> VolatileHandle);

fn from_an_image(case: ImageCase) {
    let dir = temp_dir("kinds");
    let open = |state: &DurableState| {
        let next = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = dir.join(format!("{next}.sqlite"));
        let lease = acquire_writer_lock(&path).expect("the only writer");
        save_state_atomic(&path, state, None, &lease).expect("the image is saved");
        drop(lease);
        let (incarnation, limits) = (state.ledger.incarnation(), state.limits);
        VolatileHandle::open_or_create(&path, incarnation, limits, None, true)
            .expect("the image opens")
    };
    case(&open);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_receipt_with_the_targets_of_a_wide_publication_is_damage() {
    from_an_image(|open| {
        conformance::a_receipt_of_an_unknown_kind_is_damage(open, conformance::wide);
    });
}

#[test]
fn wide_publications_are_those_of_the_reference() {
    from_an_image(|open| wide_conformance::a_wide_publication_goes_to_every_target(open));
    from_an_image(|open| wide_conformance::a_damaged_receipt_of_a_wide_publication_is_seen(open));
    let open = |state: &DurableState| VolatileStore::reopen(state.clone());
    wide_conformance::a_refused_wide_publication_reaches_nobody(&open);
    wide_conformance::a_wide_qos0_message_loses_its_copies_then_its_value(&open);
    wide_conformance::a_wide_message_expires_in_slices(&open);
}

/// A store that serves large replays in pages.
fn paged(incarnation: StoreIncarnation, limits: Limits) -> VolatileStore {
    let mut store = VolatileStore::create(incarnation, limits);
    store.set_inline_replays(InlineBounds::FORMAT);
    store
}

#[test]
fn volatile_serves_large_replays_in_pages() {
    let reopen = |store: VolatileStore| {
        let mut store = VolatileStore::reopen(store.snapshot().expect("the state is read"));
        store.set_inline_replays(InlineBounds::FORMAT);
        store
    };
    replay_conformance::a_large_replay_comes_in_pages(&paged, &reopen);
    replay_conformance::a_store_replays_as_the_reference_does(&paged, &reopen);
    replay_conformance::a_page_serves_the_replay_it_was_asked_for(&paged);
    replay_conformance::a_page_is_for_the_first_replay_of_its_session(&paged);
    replay_conformance::the_place_of_a_replay_is_counted(&paged);
    replay_conformance::a_small_subscription_during_a_replay_comes_after_it(&paged);
    replay_conformance::a_replay_asked_for_again_without_a_topic_ends(&paged);
    replay_conformance::a_full_store_serves_one_message_at_a_time(&paged);
    replay_conformance::a_page_follows_what_holds_when_it_is_served(&paged);
    replay_conformance::the_end_of_a_session_ends_its_replays(&paged);
    replay_conformance::a_recovery_lists_the_replays_under_way(&paged);
}

#[test]
fn the_account_is_the_sum_of_the_messages() {
    account_conformance::all(
        &VolatileStore::create,
        &|store| VolatileStore::reopen(store.snapshot().expect("the state is read")),
        1_500,
    );
}

#[test]
fn a_full_store_takes_the_client_that_empties_it() {
    account_conformance::a_full_store_takes_the_client_that_empties_it(&VolatileStore::create);
}

/// Runs a case of a store opened under other limits on an image.
fn under_other_limits(
    case: fn(
        &dyn Fn(StoreIncarnation, Limits) -> VolatileHandle,
        account_conformance::Reopen<'_, VolatileHandle>,
    ),
) {
    let dir = temp_dir("limits");
    let path = dir.join("store.sqlite");
    let open = |incarnation, limits: RunLimits, existing| {
        VolatileHandle::open_or_create(&path, incarnation, limits, None, existing)
    };
    case(
        &|incarnation, limits| open(incarnation, limits.into(), false).expect("a new store"),
        &|store, limits| {
            if let Some(mut store) = store {
                store.save_snapshot().expect("the image is saved");
            }
            let before = limits_conformance::every_file(&dir);
            match open(StoreIncarnation::new(999), limits, true) {
                Err(OpenError::OverLimit(over)) => {
                    assert_eq!(limits_conformance::every_file(&dir), before, "{over:?}");
                    Err(over)
                }
                opened => Ok(opened.expect("the image opens")),
            }
        },
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_image_opens_under_another_budget_that_holds_it() {
    under_other_limits(account_conformance::another_budget);
}

#[test]
fn wills_never_pass_a_limit() {
    under_other_limits(account_conformance::wills_never_pass_the_budget);
    under_other_limits(account_conformance::wills_never_pass_the_recipients);
}

#[test]
fn the_client_of_a_will_and_of_a_retained_message_counts() {
    under_other_limits(account_conformance::the_client_of_a_will_and_of_a_retained_message_counts);
}

#[test]
fn an_image_over_a_limit_is_refused_by_its_name() {
    under_other_limits(limits_conformance::a_limit_below_what_is_held_is_refused_by_name);
}

#[test]
fn an_image_over_a_calculated_budget_opens() {
    under_other_limits(limits_conformance::a_calculated_budget_refuses_no_start);
}

#[test]
fn an_image_that_counted_less_opens_under_the_same_limit() {
    under_other_limits(limits_conformance::the_same_budget_counted_otherwise_refuses_no_start);
}

#[test]
fn an_image_whose_budget_was_counted_otherwise_opens_when_it_fits() {
    under_other_limits(limits_conformance::a_budget_counted_otherwise_is_read);
}

#[test]
fn a_bound_of_one_message_applies_to_the_next_ones() {
    under_other_limits(limits_conformance::a_bound_of_one_message_applies_to_the_next_ones);
}

#[test]
fn a_refused_subscription_stays_refused_in_the_next_run() {
    under_other_limits(limits_conformance::a_refused_subscription_stays_refused);
}

#[test]
fn a_refused_message_stays_refused_in_the_next_run() {
    under_other_limits(limits_conformance::a_refused_message_stays_refused);
}

#[test]
fn a_message_refused_under_other_shares_stays_refused_in_the_next_run() {
    under_other_limits(limits_conformance::a_refused_message_shared_otherwise_stays_refused);
}

#[test]
fn a_refused_session_stays_refused_in_the_next_run() {
    under_other_limits(limits_conformance::a_refused_session_stays_refused);
}

/// The image a volatile store saves is what it opens on.
#[test]
fn a_volatile_store_recovers_what_it_admitted() {
    let dir = temp_dir("bounds");
    let path = RefCell::new(PathBuf::new());
    bounds_conformance::what_is_admitted_is_recovered(
        &|incarnation, limits| {
            let next = NEXT.fetch_add(1, Ordering::Relaxed);
            *path.borrow_mut() = dir.join(format!("{next}.sqlite"));
            VolatileHandle::open_or_create(&path.borrow(), incarnation, limits, None, false)
                .expect("a new store")
        },
        &|mut store| {
            store.save_snapshot().expect("the image is saved");
            let limits = store.limits().expect("limits");
            drop(store);
            VolatileHandle::open_or_create(
                &path.borrow(),
                StoreIncarnation::new(999),
                limits,
                None,
                true,
            )
            .expect("the image opens")
        },
        400,
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_last_opening_receipt_is_read_back() {
    bounds_conformance::the_last_opening_receipt_is_read_back(
        &|state| VolatileStore::reopen(state.clone()),
        &|store| VolatileStore::reopen(store.snapshot().expect("the state is read")),
    );
}

#[test]
fn a_store_over_a_limit_only_goes_down() {
    bounds_conformance::a_store_over_a_limit_only_goes_down(&|state| {
        VolatileStore::reopen(state.clone())
    });
}

#[test]
fn a_retained_will_takes_the_place_of_the_message_of_its_topic() {
    bounds_conformance::a_retained_will_takes_the_place_of_the_message_of_its_topic(&|state| {
        VolatileStore::reopen(state.clone())
    });
}

#[test]
fn a_group_over_a_limit_only_goes_down() {
    limits_conformance::a_group_over_a_limit_only_goes_down(
        &|state| VolatileStore::reopen(state.clone()),
        &|store, commands| store.apply_group(commands).expect("a group"),
    );
}

#[test]
fn volatile_apply_group_matches_sqlite_and_memory_differentially() {
    let dir = temp_dir("diff-group");
    let path = dir.join("store.sqlite");
    let limits = fixture_limits();
    let mut mem = World::with_limits(&MemoryStore::create, limits);
    let mut vol = World::with_limits(&VolatileStore::create, limits);
    let mut sql = World::with_limits(
        &|incarnation, lim| SqliteStore::create(&path, incarnation, lim).expect("sqlite"),
        limits,
    );

    // Oversized group refused without mutation.
    let c0 = vol.admission(1, 7, b"one", &[vol.b]);
    let oversized: Vec<&Command> = vec![&c0; MAX_GROUP + 1];
    assert_eq!(
        vol.store.apply_group(&oversized),
        Err(GroupRefused::TooLarge {
            commands: MAX_GROUP + 1,
            max: MAX_GROUP,
        })
    );

    // Group with valid admissions, duplicate presentation, invalid admission, and claim/finish.
    let a1 = vol.admission(1, 7, b"alpha", &[vol.b, vol.c]);
    let a2 = vol.admission(2, 8, b"beta", &[vol.b]);
    let a_dup = vol.admission(1, 7, b"alpha", &[vol.b, vol.c]);
    let a_bad = vol.admission(3, 7, b"dup-pi", &[vol.b]); // collides on inbound packet_id 7!
    let claim = Command {
        recipe: FrozenRecipe::freeze(Recipe::ClaimDelivery(ClaimDelivery {
            operation: operation_id(vol.epoch, 4),
            delivery: DeliveryId {
                publication: publication_id(vol.epoch, 1),
                index: 0,
            },
            target: vol.b,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(11).unwrap(),
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };
    let finish = Command {
        recipe: FrozenRecipe::freeze(Recipe::FinishDelivery(FinishDelivery {
            operation: operation_id(vol.epoch, 5),
            delivery: DeliveryId {
                publication: publication_id(vol.epoch, 1),
                index: 0,
            },
            target: vol.b,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(11).unwrap(),
            claim: operation_id(vol.epoch, 4),
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };
    let batch = [&a1, &a2, &a_dup, &a_bad, &claim, &finish];

    let mem_replies: Vec<_> = batch.iter().map(|c| mem.store.apply(c)).collect();
    let vol_replies = vol.store.apply_group(&batch).expect("volatile group");
    let sql_replies = sql.store.apply_group(&batch).expect("sqlite group");
    assert_eq!(vol_replies, mem_replies);
    assert_eq!(vol_replies, sql_replies);
    assert_eq!(vol.store.snapshot(), mem.store.snapshot());
    assert_eq!(vol.store.snapshot(), sql.store.snapshot());

    // Work pages match identically across all three stores.
    for target in [vol.b, vol.c] {
        assert_eq!(
            vol.store.read_work(target, None, 8),
            mem.store.read_work(target, None, 8)
        );
        assert_eq!(
            vol.store.read_work(target, None, 8),
            sql.store.read_work(target, None, 8)
        );
    }

    // Failing medium on a group that needs a write leaves state intact and answers Unknown.
    let before = vol.store.snapshot().unwrap();
    let fresh = vol.admission(6, 9, b"gamma", &[vol.c]);
    vol.store.set_durability(Durability::Failing);
    sql.store.set_durability(Durability::Failing);
    let vol_fail = vol.store.apply_group(&[&a1, &fresh]).unwrap();
    let sql_fail = sql.store.apply_group(&[&a1, &fresh]).unwrap();
    assert_eq!(vol_fail, sql_fail);
    assert!(vol_fail.iter().all(|r| {
        matches!(
            r.reply(),
            StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
        )
    }));
    assert_eq!(vol.store.snapshot().unwrap(), before);

    // Read-only group on failing medium still answers established outcomes.
    let vol_ro = vol.store.apply_group(&[&a1, &a2]).unwrap();
    let sql_ro = sql.store.apply_group(&[&a1, &a2]).unwrap();
    assert_eq!(vol_ro, sql_ro);

    drop(sql);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn volatile_handle_snapshot_round_trips_through_sqlite_and_enforces_writer_lock() {
    let dir = temp_dir("snapshot-roundtrip");
    let path = dir.join("store.sqlite");
    let limits = fixture_limits();

    let handle =
        VolatileHandle::open_or_create(&path, StoreIncarnation::new(1), limits, None, false)
            .expect("fresh volatile handle");

    // Exclusive writer lock refuses a second SQLite or Volatile opener while alive.
    assert!(matches!(
        VolatileHandle::open_or_create(&path, StoreIncarnation::new(1), limits, None, false),
        Err(OpenError::WriterAlive)
    ));

    let mut world = World::prepare(handle);
    let a1 = world.admission(1, 7, b"snapshot-payload-1", &[world.b, world.c]);
    let a2 = world.admission(2, 8, b"snapshot-payload-2", &[world.c]);
    assert!(world.store.apply(&a1).committed_now());
    assert!(world.store.apply(&a2).committed_now());
    let expected = world.store.snapshot().expect("volatile snapshot");

    // Atomic Schema-14 snapshot on disk.
    world.store.save_snapshot().expect("save atomic snapshot");

    // Inspector reads the live snapshot cleanly while VolatileHandle holds the writer lock.
    let inspected = SqliteStore::inspect(&path).expect("inspect snapshot");
    assert_eq!(inspected, expected);
    // Second writer is still refused while VolatileHandle lives.
    assert!(matches!(
        SqliteStore::open(&path),
        Err(OpenError::WriterAlive)
    ));
    let target_b = world.b;
    drop(world);

    // Reopen as a real durable SqliteStore: passes PRAGMA quick_check and matches byte-for-byte.
    let sqlite = SqliteStore::open(&path).expect("reopen as SqliteStore");
    assert_eq!(
        sqlite.effective_settings().user_version,
        mqttiumd_store_sqlite::SCHEMA_VERSION
    );
    assert_eq!(sqlite.snapshot().expect("sqlite snapshot"), expected);
    drop(sqlite);

    // Reopen again as VolatileHandle (loads SQLite state + transfers lock with no gap).
    let mut reopened =
        VolatileHandle::open_or_create(&path, StoreIncarnation::new(999), limits, None, true)
            .expect("reopen as VolatileHandle");
    assert_eq!(reopened.snapshot().expect("reopened snapshot"), expected);
    // Continue committing after restart, then snapshot again.
    let _ = reopened
        .admin(AdminCommand::AddRoute {
            topic: b"sensors/#".to_vec(),
            session: target_b,
            qos: Qos::AtLeastOnce,
        })
        .expect("add route after reload");
    let updated = reopened.snapshot().expect("updated snapshot");
    reopened.save_snapshot().expect("second snapshot");
    drop(reopened);

    assert_eq!(SqliteStore::inspect(&path).expect("re-inspect"), updated);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The start of a `durable` run turns an image into a file with a write-ahead
/// log, through a rollback journal that a power cut may leave. Every mode takes
/// the last committed content back from it, and leaves none itself: the others
/// write nothing in an image they only read.
#[test]
fn a_change_cut_short_is_undone_at_the_next_opening() {
    let durable = |path: &Path| {
        let limits = fixture_limits();
        let (store, _) = SqliteStore::open_under(path, limits, None).expect("the file");
        store.snapshot()
    };
    let log = |path: &Path| {
        let (incarnation, limits) = (StoreIncarnation::new(1), fixture_limits());
        LogStore::open_or_create(path, incarnation, limits, None, true)
            .expect("the log")
            .snapshot()
    };
    let volatile = |path: &Path| {
        let (incarnation, limits) = (StoreIncarnation::new(1), fixture_limits());
        VolatileHandle::open_or_create(path, incarnation, limits, None, true)
            .expect("the image")
            .snapshot()
    };
    type Open<'a> = &'a dyn Fn(&Path) -> Result<DurableState, ReadError>;
    let modes: [(&str, Open<'_>); 3] = [
        ("durable", &durable),
        ("log", &log),
        ("volatile", &volatile),
    ];
    for (mode, open) in modes {
        let dir = temp_dir(&format!("cut-short-{mode}"));
        let path = dir.join("store.sqlite");
        let world = World::prepare(MemoryStore::create(
            StoreIncarnation::new(1),
            fixture_limits(),
        ));
        let state = world.store.snapshot().expect("the state");
        let lease = acquire_writer_lock(&path).expect("the lock");
        save_state_atomic(&path, &state, None, &lease).expect("the image is written");
        drop(lease);
        let image = std::fs::read(&path).unwrap();

        // The change is in the file, and its journal with it.
        let changed = dir.join("changed.sqlite");
        std::fs::copy(&path, &changed).unwrap();
        let conn = rusqlite::Connection::open(&changed).unwrap();
        conn.execute_batch("BEGIN; DELETE FROM routes; DELETE FROM sessions")
            .unwrap();
        conn.cache_flush().unwrap();
        for suffix in ["", "-journal"] {
            let named = |name: &str| dir.join(format!("{name}{suffix}"));
            std::fs::copy(named("changed.sqlite"), named("store.sqlite")).unwrap();
        }
        drop(conn);
        assert!(std::fs::read(&path).unwrap() != image);

        for run in 0..2 {
            assert_eq!(open(&path).as_ref(), Ok(&state), "{mode}, run {run}");
            assert!(!dir.join("store.sqlite-journal").exists(), "{mode}");
            if mode != "durable" {
                assert!(std::fs::read(&path).unwrap() == image, "{mode}, run {run}");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// An image cut off in its header or in a row is refused as damaged. Its last
/// byte is one that no row uses: without it, the image still opens whole. In
/// each case the file stays as it was.
#[test]
fn a_cut_off_image_is_refused_and_kept() {
    let limits = Limits {
        budget: Budget::of(1024 * 1024),
        max_payload_bytes: 16 * 1024,
        ..fixture_limits()
    };
    let mut world = World::prepare(MemoryStore::create(StoreIncarnation::new(1), limits));
    let payload: Vec<u8> = (0..2_500_u32).flat_map(u32::to_be_bytes).collect();
    let message = world.admission(1, 7, &payload, &[world.b, world.c]);
    assert!(world.store.apply(&message).committed_now());
    let state = world.store.snapshot().expect("the state");

    let dir = temp_dir("cut-off");
    let path = dir.join("store.sqlite");
    let lease = acquire_writer_lock(&path).expect("the lock");
    save_state_atomic(&path, &state, None, &lease).expect("the image is written");
    drop(lease);
    let image = std::fs::read(&path).unwrap();
    let in_a_row = (image.windows(20))
        .position(|bytes| *bytes == payload[5_000..5_020])
        .expect("the payload is in the image");

    let log = || {
        LogStore::open_or_create(&path, StoreIncarnation::new(1), limits, None, true)
            .map(|store| store.snapshot().expect("the state"))
    };
    let volatile = || {
        VolatileHandle::open_or_create(&path, StoreIncarnation::new(1), limits, None, true)
            .map(|store| store.snapshot().expect("the state"))
    };
    type Open<'a> = &'a dyn Fn() -> Result<DurableState, OpenError>;
    let modes: [(&str, Open<'_>); 2] = [("volatile", &volatile), ("log", &log)];
    for (mode, open) in modes {
        for (length, whole) in [
            (0, false),
            (50, false),
            (in_a_row, false),
            (image.len() - 1, true),
        ] {
            std::fs::write(&path, &image[..length]).unwrap();
            let opened = open().map_err(|error| error.read_error());
            let expected = if whole {
                Ok(&state)
            } else {
                Err(&ReadError::InvalidData)
            };
            assert_eq!(opened.as_ref(), expected, "{mode}, {length} bytes");
            let kept = std::fs::read(&path).unwrap();
            assert!(kept == image[..length], "{mode}, {length} bytes");
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn volatile_handle_preserves_schema15_security_policy_in_snapshots() {
    let dir = temp_dir("secured-snapshot");
    let path = dir.join("secured.sqlite");
    let limits = fixture_limits();
    let mut owners = BTreeMap::new();
    owners.insert(b"p1-producer".to_vec(), "alice".to_owned());
    owners.insert(b"p1-b".to_vec(), "bob".to_owned());
    owners.insert(b"p1-c".to_vec(), "carol".to_owned());
    let policy = StoragePolicy {
        fingerprint: [0x5a; 32],
        owners,
    };

    let handle = VolatileHandle::open_or_create(
        &path,
        StoreIncarnation::new(1),
        limits,
        Some(policy.clone()),
        false,
    )
    .expect("secured volatile handle");
    let mut world = World::prepare(handle);
    let expected = world.store.snapshot().expect("snapshot");
    world
        .store
        .save_snapshot()
        .expect("save Schema 15 snapshot");
    drop(world);

    // Must refuse plain open (Schema 14 expected vs 15 on disk) and accept secured open!
    assert!(matches!(
        SqliteStore::open(&path),
        Err(OpenError::SchemaVersion(
            mqttiumd_store_sqlite::SECURE_SCHEMA_VERSION
        ))
    ));
    let sqlite = SqliteStore::open_secured(&path, &policy).expect("open_secured");
    assert_eq!(
        sqlite.effective_settings().user_version,
        mqttiumd_store_sqlite::SECURE_SCHEMA_VERSION
    );
    assert_eq!(sqlite.snapshot().expect("secured snapshot"), expected);
    drop(sqlite);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A secured store takes no session of a client that its policy gives to
/// nobody: its file would refuse it, and the store would not open again.
#[test]
fn a_secured_store_refuses_a_session_of_a_client_without_an_owner() {
    fn play<S: DurableStore>(store: &mut S) -> DurableState {
        let epoch = conformance::open(store);
        let mut open = |sequence, client: &[u8]| {
            let recipe = Recipe::SessionLifecycle(SessionLifecycle {
                operation: operation_id(epoch, sequence),
                action: SessionAction::Open {
                    client_id: SharedBytes::copy_from(client, 64).unwrap(),
                    expected: None,
                    clean_start: false,
                    expiry: SessionExpiry::Never,
                },
            });
            store.apply(&Command {
                recipe: FrozenRecipe::freeze(recipe).unwrap(),
                payload: None,
                digest: None,
            })
        };
        let refused = open(1, b"intruder");
        assert_eq!(
            refused.reply(),
            StoreReply::Outcome(StoreOutcome::RejectedCertain(
                RejectReason::PreconditionFailed
            ))
        );
        assert_eq!(open(1, b"intruder").reply(), refused.reply());
        assert!(open(2, b"owned").committed_now());
        let client_id = b"stranger".to_vec();
        let created = store.admin(AdminCommand::CreateSession { client_id });
        assert_eq!(created, Err(AdminRefused::WriteFailed));
        let state = store.snapshot().expect("a state");
        assert_eq!(state.sessions.len(), 1);
        state
    }
    let dir = temp_dir("without-owner");
    let (incarnation, limits) = (conformance::INCARNATION, fixture_limits());
    let policy = || {
        Some(StoragePolicy {
            fingerprint: [0x5a; 32],
            owners: BTreeMap::from([(b"owned".to_vec(), "sensor".to_owned())]),
        })
    };
    let path = dir.join("volatile.sqlite");
    let open = |exists| {
        VolatileHandle::open_or_create(&path, incarnation, limits, policy(), exists)
            .expect("a volatile store")
    };
    let mut store = open(false);
    let state = play(&mut store);
    store.save_snapshot().expect("an image");
    drop(store);
    assert_eq!(open(true).snapshot(), Ok(state));
    for contents in [Contents::InMemory, Contents::OnFile] {
        let path = dir.join(format!("{contents:?}.sqlite"));
        let open = |exists| {
            LogStore::open_with_contents(&path, incarnation, limits, policy(), exists, contents)
                .expect("a log store")
        };
        let mut store = open(false);
        let state = play(&mut store);
        drop(store);
        let mut store = open(true);
        assert_eq!(store.snapshot().as_ref(), Ok(&state), "from its log");
        store.compact().expect("a checkpoint");
        drop(store);
        assert_eq!(open(true).snapshot(), Ok(state), "from its file");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A secured store has as many owners and sessions as the limits of the run
/// let it: more than 4,096 here, saved, then opened by each store.
#[test]
fn a_secured_store_holds_more_than_4096_sessions() {
    const OWNERS: usize = 4_200;
    let dir = temp_dir("many-owners");
    let path = dir.join("secured.sqlite");
    let mut limits = fixture_limits();
    limits.max_sessions = OWNERS;
    let id = |index: usize| format!("client-{index}").into_bytes();
    let policy = StoragePolicy {
        fingerprint: [0x5a; 32],
        owners: (0..OWNERS)
            .map(|index| (id(index), "alice".to_owned()))
            .collect(),
    };
    let incarnation = StoreIncarnation::new(1);
    let secured = || Some(policy.clone());
    let mut store =
        VolatileHandle::open_or_create(&path, incarnation, limits, secured(), false).unwrap();
    for index in 0..OWNERS {
        store
            .admin(AdminCommand::CreateSession {
                client_id: id(index),
            })
            .expect("a session of an owner");
    }
    store.save_snapshot().expect("the image is saved");
    drop(store);
    let sessions = |state: DurableState| state.sessions.len();
    let sqlite = SqliteStore::open_secured(&path, &policy).expect("SQLite opens it");
    assert_eq!(sessions(sqlite.snapshot().unwrap()), OWNERS);
    drop(sqlite);
    let store = VolatileHandle::open_or_create(&path, incarnation, limits, secured(), true)
        .expect("the volatile store opens it");
    assert_eq!(sessions(store.snapshot().unwrap()), OWNERS);
    drop(store);
    let log = dir.join("log.sqlite");
    LogStore::open_or_create(&log, incarnation, limits, secured(), false)
        .expect("a log is created for as many");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A live receipt collection with more receipts in scope than its limit
/// removes exactly `limit` of them, lowest first, fences included, says
/// `more` until the last page, and answers as the reference store and
/// SQLite do round after round. Admissions 1 to 4 arrive after 6 to 12,
/// so the volatile operation table holds them outside its ring and the
/// collection merges the two.
#[test]
fn volatile_receipt_collection_pages_in_ascending_order_like_sqlite_and_memory() {
    use mqttiumd_contract::capacity::ExchangeSlots;
    use mqttiumd_contract::ids::{OperationSeq, PayloadSeq, PublicationSeq};
    use mqttiumd_contract::receipts::{
        ReceiptClosure, ReceiptCollection, ReceiptCollectionReply, ReceiptOrigin,
    };
    let dir = temp_dir("receipt-pages");
    let path = dir.join("store.sqlite");
    let mut limits = fixture_limits();
    limits.receipt_slots = ReceiptLimit::of(2048);
    let mut vol = World::with_limits(&VolatileStore::create, limits);
    let mut mem = World::with_limits(&MemoryStore::create, limits);
    let mut sql = World::with_limits(
        &|incarnation, lim| SqliteStore::create(&path, incarnation, lim).expect("sqlite"),
        limits,
    );
    let origin = ReceiptOrigin::of(operation_id(vol.epoch, 1));
    let closure = ReceiptClosure {
        through: OperationSeq::new(13),
        publication_through: PublicationSeq::new(13),
        payload_through: PayloadSeq::new(13),
        ..ReceiptClosure::empty(origin)
    };
    let fences = [5, 13];
    for seq in (6..=12).chain(1..=4) {
        let admission = conformance::altered(&vol.admission(seq, 7, b"same", &[]), |admit| {
            admit.qos = Qos::AtLeastOnce;
            admit.costs.exchange_slots = ExchangeSlots::ZERO;
        });
        assert!(vol.store.apply(&admission).committed_now());
        assert!(mem.store.apply(&admission).committed_now());
        assert!(sql.store.apply(&admission).committed_now());
    }
    for seq in fences {
        let operation = operation_id(vol.epoch, seq);
        assert!(vol.store.resolve_and_fence(operation).fenced_now);
        assert!(mem.store.resolve_and_fence(operation).fenced_now);
        assert!(sql.store.resolve_and_fence(operation).fenced_now);
    }
    let mut next = 1u64;
    for (removed, more) in [(3, true), (3, true), (3, true), (3, true), (1, false)] {
        let collection = ReceiptCollection { closure, limit: 3 };
        let reply = vol.store.collect_receipts(collection);
        let Ok(ReceiptCollectionReply::Applied {
            removed: got,
            more: got_more,
            ..
        }) = reply
        else {
            panic!("collection not applied: {reply:?}");
        };
        assert_eq!((got, got_more), (removed, more));
        assert_eq!(reply, mem.store.collect_receipts(collection));
        assert_eq!(reply, sql.store.collect_receipts(collection));
        assert_eq!(vol.store.snapshot(), mem.store.snapshot());
        assert_eq!(vol.store.snapshot(), sql.store.snapshot());
        next += u64::from(removed);
        let state = vol.store.snapshot().unwrap();
        let held: Vec<u64> = state
            .operations
            .keys()
            .chain(state.fences.iter())
            .map(|id| id.sequence().get())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        assert_eq!(held, (next..=13).collect::<Vec<_>>(), "not lowest first");
    }
    drop(sql);
    let _ = std::fs::remove_dir_all(&dir);
}
