//! The contract tests of the store (`mqttiumd_lab::store::conformance`),
//! the same cases the deterministic store passes, run on SQLite. Each
//! case is a test of its own, on a file of its own. A case that fails is
//! a finding about this store, never a case to remove.

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use mqttiumd_contract::ids::StoreIncarnation;
use mqttiumd_contract::opening::OpeningOutcome;
use mqttiumd_contract::outcome::StoreReply;
use mqttiumd_lab::store::durable::{
    DurableState, DurableStore, Limits, OverLimit, ReceiptLimit, RunLimits,
};
use mqttiumd_lab::store::limits_conformance::{self, every_file};
use mqttiumd_lab::store::ownership_conformance::open_command;
use mqttiumd_lab::store::{
    account_conformance, bounds_conformance, conformance, retained_conformance, wide_conformance,
};
use mqttiumd_store_api::progress::Progress;
use mqttiumd_store_sqlite::{OpenError, SqliteStore, acquire_writer_lock, save_state_atomic};

static NEXT: AtomicU64 = AtomicU64::new(0);

/// A path no other test uses, with no file behind it.
fn fresh_path() -> PathBuf {
    let directory = std::env::temp_dir().join("mqttiumd-store-sqlite-tests");
    std::fs::create_dir_all(&directory).expect("a temporary directory");
    let name = format!(
        "{}-{}.db",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let path = directory.join(name);
    for suffix in ["", "-wal", "-shm"] {
        let mut file = path.clone().into_os_string();
        file.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(file));
    }
    path
}

fn sqlite(incarnation: StoreIncarnation, limits: Limits) -> SqliteStore {
    SqliteStore::create(&fresh_path(), incarnation, limits).expect("a new store")
}

#[test]
fn a_qos0_message_loses_its_copies_then_its_value() {
    let path = RefCell::new(PathBuf::new());
    retained_conformance::a_qos0_message_loses_its_copies_then_its_value(
        &|incarnation, limits| {
            *path.borrow_mut() = fresh_path();
            SqliteStore::create(&path.borrow(), incarnation, limits).expect("a new store")
        },
        &|store| {
            drop(store);
            SqliteStore::open(&path.borrow()).expect("the file opens")
        },
        &|store, commands| store.apply_group(commands).expect("a group"),
    );
}

/// A file closed and opened again gives back every state its limits admit.
#[test]
fn the_account_is_the_sum_of_the_messages() {
    let path = RefCell::new(PathBuf::new());
    account_conformance::all(
        &|incarnation, limits| {
            *path.borrow_mut() = fresh_path();
            SqliteStore::create(&path.borrow(), incarnation, limits).expect("a new store")
        },
        &|store| {
            drop(store);
            SqliteStore::open(&path.borrow()).expect("the file opens")
        },
        800,
    );
}

#[test]
fn a_full_store_takes_the_client_that_empties_it() {
    account_conformance::a_full_store_takes_the_client_that_empties_it(&sqlite);
}

/// Opens the file at `path` under other limits; a refusal leaves it, and its
/// write-ahead log, as they were.
fn open_under(path: &Path, run: impl Into<RunLimits>) -> Result<SqliteStore, OverLimit> {
    let dir = path.parent().expect("a directory");
    let before = every_file(dir);
    match SqliteStore::open_under(path, run, None) {
        Ok((store, session_clock)) => {
            let state = store.snapshot().expect("the state");
            assert_eq!(state.session_clock, session_clock);
            Ok(store)
        }
        Err(OpenError::OverLimit(over)) => {
            assert_eq!(every_file(dir), before, "{over:?}");
            Err(over)
        }
        Err(error) => panic!("the file does not open: {error:?}"),
    }
}

/// Runs a case of [`limits_conformance`] or its like on a file alone in its
/// directory.
fn under_other_limits(
    case: fn(
        &dyn Fn(StoreIncarnation, Limits) -> SqliteStore,
        account_conformance::Reopen<'_, SqliteStore>,
    ),
) {
    let dir = fresh_path().with_extension("limits");
    std::fs::create_dir_all(&dir).expect("a directory");
    let path = dir.join("store.db");
    case(
        &|incarnation, limits| {
            SqliteStore::create(&path, incarnation, limits).expect("a new store")
        },
        &|store, limits| {
            drop(store);
            open_under(&path, limits)
        },
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_file_opens_under_another_budget_that_holds_it() {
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
fn a_file_over_a_limit_is_refused_by_its_name() {
    under_other_limits(limits_conformance::a_limit_below_what_is_held_is_refused_by_name);
}

#[test]
fn a_file_over_a_calculated_budget_opens() {
    under_other_limits(limits_conformance::a_calculated_budget_refuses_no_start);
}

#[test]
fn a_file_that_counted_less_opens_under_the_same_limit() {
    under_other_limits(limits_conformance::the_same_budget_counted_otherwise_refuses_no_start);
}

#[test]
fn a_file_whose_budget_was_counted_otherwise_opens_when_it_fits() {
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

/// What a crash leaves: commits in the write-ahead log that the file does
/// not have. A refused start reads them and leaves both as they were.
#[test]
fn a_file_refused_with_its_write_ahead_log_keeps_it() {
    let dir = fresh_path().with_extension("wal");
    let (live, left) = (dir.join("live"), dir.join("left"));
    for dir in [&live, &left] {
        std::fs::create_dir_all(dir).expect("a directory");
    }
    let world = bounds_conformance::a_store_of_every_account(&|incarnation, limits| {
        SqliteStore::create(&live.join("store.db"), incarnation, limits).expect("a new store")
    });
    for file in ["store.db", "store.db-wal"] {
        std::fs::copy(live.join(file), left.join(file)).expect("a copy");
    }
    let expected = world.store.snapshot().expect("the state");
    let path = left.join("store.db");
    let log = std::fs::metadata(left.join("store.db-wal")).expect("the log");
    assert!(log.len() > 0);
    let sessions = expected.sessions.len();
    let low = Limits {
        max_sessions: sessions - 1,
        ..expected.limits
    };
    let refused = open_under(&path, low).expect_err("it holds more");
    assert_eq!(
        (refused.limit, refused.held),
        ("max_sessions", sessions as u64)
    );
    let store = open_under(&path, expected.limits).expect("under the limits it had");
    assert_eq!(store.snapshot(), Ok(expected));
    drop((store, world));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_file_recovers_what_it_admitted() {
    let path = RefCell::new(PathBuf::new());
    bounds_conformance::what_is_admitted_is_recovered(
        &|incarnation, limits| {
            *path.borrow_mut() = fresh_path();
            SqliteStore::create(&path.borrow(), incarnation, limits).expect("a new store")
        },
        &|store| {
            drop(store);
            SqliteStore::open(&path.borrow()).expect("the file opens")
        },
        120,
    );
}

/// A file with this state.
fn file_of(state: &DurableState) -> SqliteStore {
    let path = fresh_path();
    let lease = acquire_writer_lock(&path).expect("the lock");
    save_state_atomic(&path, state, None, &lease).expect("the image is written");
    drop(lease);
    SqliteStore::open(&path).expect("the file opens")
}

#[test]
fn a_file_over_a_limit_only_goes_down() {
    bounds_conformance::a_store_over_a_limit_only_goes_down(&file_of);
}

#[test]
fn a_retained_will_takes_the_place_of_the_message_of_its_topic() {
    bounds_conformance::a_retained_will_takes_the_place_of_the_message_of_its_topic(&file_of);
}

#[test]
fn a_group_over_a_limit_only_goes_down() {
    limits_conformance::a_group_over_a_limit_only_goes_down(&file_of, &|store, commands| {
        store.apply_group(commands).expect("a group")
    });
}

/// Opening an epoch takes memory for the sessions a file holds, not for the
/// number it says it may hold.
#[test]
fn an_epoch_opens_whatever_number_of_sessions_a_file_allows() {
    let path = fresh_path();
    let world = bounds_conformance::a_store_of_every_account(&|incarnation, limits| {
        SqliteStore::create(&path, incarnation, limits).expect("a new store")
    });
    drop(world);
    rusqlite::Connection::open(&path)
        .and_then(|raw| {
            raw.execute(
                "UPDATE meta SET max_sessions=?1",
                [(1u64 << 60).to_be_bytes().as_slice()],
            )
        })
        .expect("the limit is written");
    let mut store = SqliteStore::open(&path).expect("the file opens");
    let opening = conformance::opening_command(&store);
    assert!(matches!(
        store.open_epoch(&opening),
        Ok(OpeningOutcome::Committed(_))
    ));
}

#[test]
fn the_last_opening_receipt_is_read_back() {
    let path = fresh_path();
    bounds_conformance::the_last_opening_receipt_is_read_back(
        &|state| {
            let lease = acquire_writer_lock(&path).expect("the lock");
            save_state_atomic(&path, state, None, &lease).expect("the image is written");
            drop(lease);
            SqliteStore::open(&path).expect("the file opens")
        },
        &|store| {
            drop(store);
            SqliteStore::open(&path).expect("the file opens")
        },
    );
}

/// The opening of a file is counted from the check of its pages to the
/// reading of its rows, and the statements that follow it are not. A stop
/// ends it at the first step.
#[test]
fn the_opening_of_a_file_counts_its_steps() {
    let path = fresh_path();
    let limits = Limits {
        receipt_slots: ReceiptLimit::of(1_024),
        ..conformance::fixture_limits()
    };
    let mut world = conformance::World::with_limits(
        &|incarnation, limits| SqliteStore::create(&path, incarnation, limits).expect("a store"),
        limits,
    );
    // Enough rows that reading them takes a step, each the receipt of an open.
    for sequence in 1..=200 {
        let open = open_command(world.epoch, sequence, b"client", None, None, true, None);
        assert!(matches!(
            world.store.apply(&open).reply(),
            StoreReply::Outcome(_)
        ));
    }
    drop(world);
    let opening = Progress::default();
    opening.watch(|| {
        let mut store = SqliteStore::open(&path).expect("the file opens");
        let opened = opening.steps();
        assert!(opened > 0);
        store.snapshot().expect("the state is read");
        let read = opening.steps();
        assert!(read > opened);
        store.end_opening().expect("no more steps");
        store.snapshot().expect("the state is read");
        assert_eq!(opening.steps(), read);
    });
    let stopped = Progress::until(Arc::new(AtomicBool::new(true)));
    assert!(stopped.watch(|| SqliteStore::open(&path)).is_err());
    assert!(stopped.gave_up());
    assert_eq!(stopped.steps(), 1);
    assert!(SqliteStore::open(&path).is_ok());
}

/// A store whose file holds `state`.
fn holding(state: &DurableState) -> SqliteStore {
    let path = fresh_path();
    let lease = acquire_writer_lock(&path).expect("the only writer");
    save_state_atomic(&path, state, None, &lease).expect("the file is written");
    drop(lease);
    SqliteStore::open(&path).expect("the file opens")
}

#[test]
fn a_receipt_with_the_targets_of_a_wide_publication_is_damage() {
    conformance::a_receipt_of_an_unknown_kind_is_damage(&holding, conformance::wide);
}

#[test]
fn wide_publications_are_those_of_the_reference() {
    wide_conformance::a_wide_publication_goes_to_every_target(&holding);
    wide_conformance::a_wide_message_expires_in_slices(&holding);
    wide_conformance::a_refused_wide_publication_reaches_nobody(&holding);
    wide_conformance::a_wide_qos0_message_loses_its_copies_then_its_value(&holding);
    wide_conformance::a_damaged_receipt_of_a_wide_publication_is_seen(&holding);
}

#[test]
fn the_suite_runs_every_check() {
    conformance::all(&sqlite);
}

#[test]
fn opening_opens_the_next_epoch_and_closes_the_older_ones() {
    conformance::opening_opens_the_next_epoch_and_closes_the_older_ones(&sqlite);
}

#[test]
fn an_opening_that_expected_another_epoch_opens_nothing() {
    conformance::an_opening_that_expected_another_epoch_opens_nothing(&sqlite);
}

#[test]
fn an_opening_delivered_again_returns_its_commit() {
    conformance::an_opening_delivered_again_returns_its_commit(&sqlite);
}

#[test]
fn the_opener_of_the_last_epoch_cannot_open_the_next_under_its_identity() {
    conformance::the_opener_of_the_last_epoch_cannot_open_the_next_under_its_identity(&sqlite);
}

#[test]
fn the_first_command_of_a_restart_is_not_its_predecessors() {
    conformance::the_first_command_of_a_restart_is_not_its_predecessors(&sqlite);
}

#[test]
fn a_command_of_an_unopened_epoch_never_executes() {
    conformance::a_command_of_an_unopened_epoch_never_executes(&sqlite);
}

#[test]
fn an_admission_commits_everything_together() {
    conformance::an_admission_commits_everything_together(&sqlite);
}

#[test]
fn a_repeated_command_returns_its_result_without_a_second_effect() {
    conformance::a_repeated_command_returns_its_result_without_a_second_effect(&sqlite);
}

#[test]
fn a_failed_guard_leaves_no_admitted_subset() {
    conformance::a_failed_guard_leaves_no_admitted_subset(&sqlite);
}

#[test]
fn each_account_is_checked() {
    conformance::each_account_is_checked(&sqlite);
}

#[test]
fn a_rejection_stays_a_rejection_after_quota_is_released() {
    conformance::a_rejection_stays_a_rejection_after_quota_is_released(&sqlite);
}

#[test]
fn another_recipe_under_the_same_operation_is_a_violation() {
    conformance::another_recipe_under_the_same_operation_is_a_violation(&sqlite);
}

#[test]
fn resolve_returns_a_commit_and_fences_an_absence() {
    conformance::resolve_returns_a_commit_and_fences_an_absence(&sqlite);
}

#[test]
fn a_release_ends_the_inbound_exchange() {
    conformance::a_release_ends_the_inbound_exchange(&sqlite);
}

#[test]
fn a_release_holds_the_slot_of_its_receipt() {
    conformance::a_release_holds_the_slot_of_its_receipt(&sqlite);
}

#[test]
fn a_release_without_a_receipt_slot_changes_nothing() {
    conformance::a_release_without_a_receipt_slot_changes_nothing(&sqlite);
}

#[test]
fn collecting_an_epoch_gives_back_the_slots_of_its_releases() {
    conformance::collecting_an_epoch_gives_back_the_slots_of_its_releases(&sqlite);
}

#[test]
fn deleting_the_producer_deletes_no_obligation_of_another_session() {
    conformance::deleting_the_producer_deletes_no_obligation_of_another_session(&sqlite);
}

#[test]
fn an_older_epoch_is_not_entered_again() {
    conformance::an_older_epoch_is_not_entered_again(&sqlite);
}

#[test]
fn a_collected_identity_is_retired_not_rejected() {
    conformance::a_collected_identity_is_retired_not_rejected(&sqlite);
}

#[test]
fn an_identity_of_another_data_set_is_refused() {
    conformance::an_identity_of_another_data_set_is_refused(&sqlite);
}

#[test]
fn recovery_reads_bounded_pages_of_durable_facts() {
    conformance::recovery_reads_bounded_pages_of_durable_facts(&sqlite);
}

#[test]
fn a_session_is_served_in_the_order_of_the_commits() {
    conformance::a_session_is_served_in_the_order_of_the_commits(&sqlite);
}

#[test]
fn a_new_first_page_ends_the_read_before_it() {
    conformance::a_new_first_page_ends_the_read_before_it(&sqlite);
}

#[test]
fn administration_refusals_change_nothing() {
    conformance::administration_refusals_change_nothing(&sqlite);
}

#[test]
fn an_admission_without_targets_holds_no_payload_bytes() {
    conformance::an_admission_without_targets_holds_no_payload_bytes(&sqlite);
}

#[test]
fn a_completed_unrouted_exchange_releases_its_publication() {
    conformance::a_completed_unrouted_exchange_releases_its_publication(&sqlite);
}

#[test]
fn publication_metadata_lives_until_its_last_relation_ends() {
    conformance::publication_metadata_lives_until_its_last_relation_ends(&sqlite);
}

#[test]
fn collected_publication_identities_never_enter_a_new_epoch() {
    conformance::collected_publication_identities_never_enter_a_new_epoch(&sqlite);
}

#[test]
fn a_deleted_session_frees_its_place() {
    conformance::a_deleted_session_frees_its_place(&sqlite);
}

#[test]
fn a_client_id_longer_than_mqtt_allows_is_refused() {
    conformance::a_client_id_longer_than_mqtt_allows_is_refused(&sqlite);
}

#[test]
fn what_is_established_in_epoch_zero_is_never_collected() {
    conformance::what_is_established_in_epoch_zero_is_never_collected(&sqlite);
}

#[test]
fn every_receipt_and_fence_holds_a_receipt_slot() {
    conformance::every_receipt_and_fence_holds_a_receipt_slot(&sqlite);
}

#[test]
fn recovered_facts_follow_the_order_of_an_inventory() {
    conformance::recovered_facts_follow_the_order_of_an_inventory(&sqlite);
}
