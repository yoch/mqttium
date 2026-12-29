//! The contract tests of `DurableStore`, run on the deterministic store.
//!
//! The checks live in `mqttiumd_lab::store::conformance`; the SQLite
//! store of lot L7 runs the same ones with its own factory.

use mqttiumd_contract::ids::StoreIncarnation;
use mqttiumd_contract::outcome::{StoreOutcome, StoreReply};
use mqttiumd_contract::packet::Qos;
use mqttiumd_contract::session::SessionExpiry;
use mqttiumd_lab::store::account_conformance::{self, end_will};
use mqttiumd_lab::store::conformance::{self, World, operation_id};
use mqttiumd_lab::store::durable::{
    DurableStore, Limits, MAX_CLIENT_ID_BYTES, MemoryStore, ReadBudget, ReadError, RecoveryRefused,
};
use mqttiumd_lab::store::ownership_conformance::{self, open_command, opened};
use mqttiumd_lab::store::retained_conformance::expiry;

fn memory(incarnation: StoreIncarnation, limits: Limits) -> MemoryStore {
    MemoryStore::create(incarnation, limits)
}

#[test]
fn the_account_is_the_sum_of_the_messages() {
    account_conformance::all(|check| check(&memory, &|store| store), 1_500);
}

#[test]
fn a_full_store_takes_the_client_that_empties_it() {
    account_conformance::a_full_store_takes_the_client_that_empties_it(&memory);
}

#[test]
fn wills_never_pass_a_limit() {
    let same = |store: Option<MemoryStore>, _| Ok(store.expect("still open"));
    account_conformance::wills_never_pass_the_budget(&memory, &same);
    account_conformance::wills_never_pass_the_recipients(&memory, &same);
}

#[test]
fn the_client_of_a_will_and_of_a_retained_message_counts() {
    account_conformance::the_client_of_a_will_and_of_a_retained_message_counts(
        &memory,
        &|store, _| Ok(store.expect("still open")),
    );
}

#[test]
fn opening_opens_the_next_epoch_and_closes_the_older_ones() {
    conformance::opening_opens_the_next_epoch_and_closes_the_older_ones(&memory);
}

#[test]
fn an_opening_that_expected_another_epoch_opens_nothing() {
    conformance::an_opening_that_expected_another_epoch_opens_nothing(&memory);
}

#[test]
fn an_opening_delivered_again_returns_its_commit() {
    conformance::an_opening_delivered_again_returns_its_commit(&memory);
}

#[test]
fn the_opener_of_the_last_epoch_cannot_open_the_next_under_its_identity() {
    conformance::the_opener_of_the_last_epoch_cannot_open_the_next_under_its_identity(&memory);
}

#[test]
fn the_first_command_of_a_restart_is_not_its_predecessors() {
    conformance::the_first_command_of_a_restart_is_not_its_predecessors(&memory);
}

#[test]
fn a_command_of_an_unopened_epoch_never_executes() {
    conformance::a_command_of_an_unopened_epoch_never_executes(&memory);
}

#[test]
fn an_admission_commits_everything_together() {
    conformance::an_admission_commits_everything_together(&memory);
}

#[test]
fn a_repeated_command_returns_its_result_without_a_second_effect() {
    conformance::a_repeated_command_returns_its_result_without_a_second_effect(&memory);
}

#[test]
fn a_failed_guard_leaves_no_admitted_subset() {
    conformance::a_failed_guard_leaves_no_admitted_subset(&memory);
}

#[test]
fn each_account_is_checked() {
    conformance::each_account_is_checked(&memory);
}

#[test]
fn a_rejection_stays_a_rejection_after_quota_is_released() {
    conformance::a_rejection_stays_a_rejection_after_quota_is_released(&memory);
}

#[test]
fn another_recipe_under_the_same_operation_is_a_violation() {
    conformance::another_recipe_under_the_same_operation_is_a_violation(&memory);
}

#[test]
fn resolve_returns_a_commit_and_fences_an_absence() {
    conformance::resolve_returns_a_commit_and_fences_an_absence(&memory);
}

#[test]
fn a_release_ends_the_inbound_exchange() {
    conformance::a_release_ends_the_inbound_exchange(&memory);
}

#[test]
fn deleting_the_producer_deletes_no_obligation_of_another_session() {
    conformance::deleting_the_producer_deletes_no_obligation_of_another_session(&memory);
}

#[test]
fn an_older_epoch_is_not_entered_again() {
    conformance::an_older_epoch_is_not_entered_again(&memory);
}

#[test]
fn a_collected_identity_is_retired_not_rejected() {
    conformance::a_collected_identity_is_retired_not_rejected(&memory);
}

#[test]
fn an_identity_of_another_data_set_is_refused() {
    conformance::an_identity_of_another_data_set_is_refused(&memory);
}

#[test]
fn recovery_reads_bounded_pages_of_durable_facts() {
    conformance::recovery_reads_bounded_pages_of_durable_facts(&memory);
}

#[test]
fn a_new_first_page_ends_the_read_before_it() {
    conformance::a_new_first_page_ends_the_read_before_it(&memory);
}

#[test]
fn administration_refusals_change_nothing() {
    conformance::administration_refusals_change_nothing(&memory);
}

#[test]
fn the_suite_runs_every_check() {
    conformance::all(&memory);
}

#[test]
fn an_admission_without_targets_holds_no_payload_bytes() {
    conformance::an_admission_without_targets_holds_no_payload_bytes(&memory);
}

#[test]
fn a_completed_unrouted_exchange_releases_its_publication() {
    conformance::a_completed_unrouted_exchange_releases_its_publication(&memory);
}

#[test]
fn publication_metadata_lives_until_its_last_relation_ends() {
    conformance::publication_metadata_lives_until_its_last_relation_ends(&memory);
}

#[test]
fn collected_publication_identities_never_enter_a_new_epoch() {
    conformance::collected_publication_identities_never_enter_a_new_epoch(&memory);
}

#[test]
fn an_unreadable_identity_witness_does_not_authorise_an_admission() {
    for recipe in [
        b"invalid".to_vec(),
        vec![0; ReadBudget::SNAPSHOT.max_field_bytes + 1],
    ] {
        let mut world = World::new(&memory);
        let first = world.admission(1, 7, b"payload", &[]);
        assert!(world.store.apply(&first).committed_now());
        let next = world.admission(2, 8, b"next", &[]);
        let mut durable = world.store.snapshot().expect("healthy snapshot");
        durable
            .operations
            .get_mut(&first.recipe.operation())
            .expect("receipt")
            .recipe = recipe;
        let mut reopened = MemoryStore::reopen(durable);
        let applied = reopened.apply(&next);
        assert_eq!(
            applied.reply(),
            StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
        );
        assert!(
            !applied.wrote(),
            "a failed witness read cannot mutate durable state"
        );
        assert_eq!(reopened.established(next.recipe.operation()), Ok(None));
    }
}

#[test]
fn a_deleted_session_frees_its_place() {
    conformance::a_deleted_session_frees_its_place(&memory);
}

#[test]
fn a_client_id_longer_than_mqtt_allows_is_refused() {
    conformance::a_client_id_longer_than_mqtt_allows_is_refused(&memory);
}

#[test]
fn what_is_established_in_epoch_zero_is_never_collected() {
    conformance::what_is_established_in_epoch_zero_is_never_collected(&memory);
}

#[test]
fn a_release_holds_the_slot_of_its_receipt() {
    conformance::a_release_holds_the_slot_of_its_receipt(&memory);
}

#[test]
fn a_release_without_a_receipt_slot_changes_nothing() {
    conformance::a_release_without_a_receipt_slot_changes_nothing(&memory);
}

#[test]
fn collecting_an_epoch_gives_back_the_slots_of_its_releases() {
    conformance::collecting_an_epoch_gives_back_the_slots_of_its_releases(&memory);
}

#[test]
fn every_receipt_and_fence_holds_a_receipt_slot() {
    conformance::every_receipt_and_fence_holds_a_receipt_slot(&memory);
}

/// A fact that cannot be built within its budget is an error where it
/// stands, never the end of the inventory: the page before it is
/// complete and says that more follows, and the page that reaches it is
/// refused. Durable state that holds a ClientID longer than MQTT allows
/// can only come from outside the store (a corrupt or foreign file);
/// it is read back here as such.
#[test]
fn a_fact_that_cannot_be_built_is_not_the_end_of_the_inventory() {
    let world = World::new(&memory);
    let mut durable = world.store.snapshot().expect("healthy durable snapshot");
    let record = durable.sessions.get_mut(&world.b).expect("b exists");
    record.client_id = vec![b'x'; MAX_CLIENT_ID_BYTES + 1];
    let reopened = MemoryStore::reopen(durable);

    // The epoch, the limits, the route table, its two targets and the
    // session `producer` come before `b`.
    let first = reopened.recover(None, 6).expect("six facts that fit");
    assert_eq!(first.facts.as_slice().len(), 6);
    let next = first.next.expect("the inventory goes on");
    assert_eq!(
        reopened.recover(Some(next), 4),
        Err(RecoveryRefused::Read(ReadError::LimitExceeded))
    );
    assert_eq!(
        reopened.recover(None, 64),
        Err(RecoveryRefused::Read(ReadError::LimitExceeded))
    );
}

#[test]
fn recovered_facts_follow_the_order_of_an_inventory() {
    conformance::recovered_facts_follow_the_order_of_an_inventory(&memory);
}

#[test]
fn snapshot_limits_refuse_without_changing_the_store() {
    conformance::snapshot_limits_refuse_without_changing_the_store(&memory);
}

#[test]
fn recovery_limits_refuse_without_claiming_the_inventory_ends() {
    conformance::recovery_limits_refuse_without_claiming_the_inventory_ends(&memory);
}

#[test]
fn snapshot_fields_include_the_opening_identity() {
    conformance::snapshot_fields_include_the_opening_identity(&memory);
}

#[test]
fn recovery_field_limits_apply_to_the_selected_page() {
    conformance::recovery_field_limits_apply_to_the_selected_page(&memory);
}

#[test]
fn recovery_field_limits_include_fixed_identities() {
    conformance::recovery_field_limits_include_fixed_identities(&memory);
}

#[test]
fn a_never_started_claim_is_ended_once_by_its_guarded_finish() {
    use mqttiumd_contract::packet::Qos;
    // The deterministic store keeps its state across the simulated restart:
    // the next epoch is opened on the same value.
    for (qos, timed) in [
        (Qos::AtLeastOnce, false),
        (Qos::ExactlyOnce, false),
        (Qos::AtLeastOnce, true),
        (Qos::ExactlyOnce, true),
    ] {
        conformance::a_never_started_claim_is_ended_once_by_its_guarded_finish(
            &memory,
            &|store| store,
            qos,
            timed,
        );
    }
}

#[test]
fn ownership_conformance_on_the_oracle() {
    ownership_conformance::all(&memory);
}

#[test]
fn the_longest_subscriptions_fit_the_budget_of_a_collection() {
    conformance::a_maximum_product_subscription_prefix_fits_the_collection_budget(&memory);
}

/// A route on what is not a filter would match nothing and be seen by nobody.
#[test]
fn an_invalid_filter_is_refused_by_every_whole_read() {
    let mut state = World::new(&memory).store.snapshot().expect("healthy");
    let (_, targets) = state.routes.pop_first().expect("a route");
    state.routes.insert(b"a#".to_vec(), targets);
    refused_whole(&MemoryStore::reopen(state));
}

/// The next run does not take such a session for one that ended.
#[test]
fn an_impossible_deadline_is_refused_before_a_run_can_erase_the_session() {
    let mut world = World::new(&memory);
    let set = (world.store).checkpoint_session_clock(None, expiry::reading(expiry::at(0)));
    set.expect("a clock");
    let open = open_command(world.epoch, 1, b"client", None, None, false, None);
    let guard = opened(world.store.apply(&open).reply(), world.epoch, 1);
    let end = end_will(
        operation_id(world.epoch, 2),
        guard,
        SessionExpiry::After(1),
        false,
    );
    assert!(world.store.apply(&end).committed_now());
    let mut state = world.store.snapshot().expect("healthy");
    let session = state.sessions.get_mut(&guard.session).expect("kept");
    session.detached.as_mut().expect("detached").deadline = Some(0);
    let mut store = MemoryStore::reopen(state);
    refused_whole(&store);
    let work = store.read_work(guard.session, None, 8);
    assert_eq!(work, Err(ReadError::InvalidData));
    let before = store.ledger();
    let next = conformance::opening_command(&store);
    assert_eq!(store.open_epoch(&next), Err(ReadError::InvalidData));
    assert_eq!(store.ledger(), before);
}

fn refused_whole(store: &MemoryStore) {
    assert_eq!(store.snapshot(), Err(ReadError::InvalidData));
    let refused = RecoveryRefused::Read(ReadError::InvalidData);
    assert_eq!(store.recover(None, 8), Err(refused));
}

/// The bytes of a page of Wills are counted before they are copied.
#[test]
fn a_page_of_wills_over_its_bytes_is_refused() {
    let mut world = World::new(&memory);
    let will = ownership_conformance::will(conformance::TOPIC, Qos::AtLeastOnce, false);
    let open = open_command(world.epoch, 1, b"client", None, None, false, Some(will));
    let guard = opened(world.store.apply(&open).reply(), world.epoch, 1);
    let end = end_will(
        operation_id(world.epoch, 2),
        guard,
        SessionExpiry::Never,
        true,
    );
    assert!(world.store.apply(&end).committed_now());
    let mut page = |max_bytes| {
        let budget = ReadBudget {
            max_rows: 1,
            max_bytes,
            max_field_bytes: 32_768,
        };
        world.store.read_wills(None, 0, 1, budget)
    };
    assert_eq!(page(100), Err(ReadError::LimitExceeded));
    assert_eq!(page(1 << 20).expect("fits").items.len(), 1);
}
