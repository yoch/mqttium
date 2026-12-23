//! Both writers obey the same message-lifetime ownership contract.
use mqttiumd_contract::ids::StoreIncarnation;
use mqttiumd_lab::store::retained_conformance::expiry;
use mqttiumd_store_api::Limits;
use mqttiumd_store_sqlite::SqliteStore;
use std::sync::atomic::{AtomicU64, Ordering};
static NEXT: AtomicU64 = AtomicU64::new(0);
fn sqlite(i: StoreIncarnation, l: Limits) -> SqliteStore {
    let path = std::env::temp_dir().join(format!(
        "mqttiumd-message-expiry-{}-{}.db",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    assert!(!path.exists());
    SqliteStore::create(&path, i, l).unwrap()
}
#[test]
fn shared_refs_replay_and_source_end() {
    expiry::shared_refs_replay_and_source_end(&sqlite);
}
#[test]
fn claimed_copies_require_exact_never_started_guard() {
    expiry::claimed_copies_require_exact_never_started_guard(&sqlite);
}
#[test]
fn zero_replacement_at_capacity_and_qos2_continuation() {
    expiry::zero_replacement_at_capacity_and_qos2_continuation(&sqlite);
}
#[test]
fn a_stop_counts_in_the_age_of_a_message() {
    expiry::a_stop_counts_in_the_age_of_a_message(&sqlite);
}
#[test]
fn thirty_two_timed_replays_keep_original_ttl() {
    expiry::thirty_two_timed_replays_keep_original_ttl(&sqlite);
}

#[test]
fn expired_retained_values_are_skipped_without_maintenance() {
    expiry::expired_retained_values_are_skipped_without_maintenance(&sqlite);
}
#[test]
fn offline_expiry_removes_pending_copies() {
    expiry::offline_expiry_removes_pending_copies(&sqlite);
}
#[test]
fn frozen_observations_may_precede_latest_checkpoint() {
    expiry::frozen_observations_may_precede_latest_checkpoint(&sqlite);
}

fn prepared_file() -> (
    std::path::PathBuf,
    SqliteStore,
    mqttiumd_contract::ids::SessionId,
) {
    use mqttiumd_contract::capacity::References;
    use mqttiumd_contract::command::{ClaimDelivery, Command, FrozenRecipe, Recipe};
    use mqttiumd_contract::ids::{DeliveryId, OutboundPacketId, Revision};
    use mqttiumd_contract::message_expiry::{
        ExpiringAdmission, ExpiringPublication, MessageExpiry,
    };
    use mqttiumd_contract::retained::RetainedPublication;
    use mqttiumd_lab::store::conformance::{World, fixture_limits, operation_id, publication_id};
    use mqttiumd_store_api::DurableStore;
    let path = std::env::temp_dir().join(format!(
        "mqttiumd-message-expiry-read-{}-{}.db",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let mut w = World::with_limits(
        &|i, l| SqliteStore::create(&path, i, l).unwrap(),
        fixture_limits(),
    );
    let now = expiry::at(0);
    w.store
        .checkpoint_session_clock(None, expiry::reading(now))
        .unwrap();
    let old = w.admission(1, 1, b"payload", &[w.b]);
    let mut canonical = Vec::new();
    old.recipe.get().encode_canonical(&mut canonical).unwrap();
    let Recipe::AdmitPublication(mut admission) =
        Recipe::decode_canonical(&canonical, 16, 256).unwrap()
    else {
        panic!()
    };
    admission.retain = true;
    admission.costs.references = References::new(2);
    let c = Command {
        recipe: FrozenRecipe::freeze(Recipe::ExpiringPublication(ExpiringPublication {
            admission: ExpiringAdmission::Qos12(RetainedPublication {
                admission,
                retain_targets: mqttiumd_contract::retained::RetainMask::EMPTY,
            }),
            expiry: MessageExpiry {
                observed: now,
                interval: 1,
            },
        }))
        .unwrap(),
        payload: old.payload,
    };
    assert!(w.store.apply(&c).committed_now());
    let claim = Command {
        recipe: FrozenRecipe::freeze(Recipe::ClaimDelivery(ClaimDelivery {
            operation: operation_id(w.epoch, 2),
            delivery: DeliveryId {
                publication: publication_id(w.epoch, 1),
                index: 0,
            },
            target: w.b,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(1).unwrap(),
        }))
        .unwrap(),
        payload: None,
    };
    assert!(w.store.apply(&claim).committed_now());
    (path, w.store, w.b)
}

#[test]
fn expiry_and_started_metadata_survive_reopen() {
    use mqttiumd_store_api::DurableStore;
    let (path, store, target) = prepared_file();
    let expected = store.snapshot().unwrap();
    drop(store);
    let reopened = SqliteStore::open(&path).unwrap();
    assert_eq!(reopened.snapshot().unwrap(), expected);
    let work = reopened.read_work(target, None, 8).unwrap();
    assert_eq!(work.items.as_slice()[0].expiry.unwrap().interval, 1);
    assert!(!work.items.as_slice()[0].claim.unwrap().started);
}

#[test]
fn physically_healthy_expiry_corruption_refuses_before_selection() {
    use mqttiumd_store_api::{DurableStore, ReadError, RecoveryRefused};
    for sql in [
        "PRAGMA ignore_check_constraints=ON; UPDATE publications SET expiry_from=zeroblob(7)",
        "PRAGMA ignore_check_constraints=ON; UPDATE publications SET expiry_interval=4294967296",
        "DELETE FROM session_clock",
        "UPDATE outbound SET started=1; UPDATE obligations SET phase=2",
    ] {
        let (path, store, target) = prepared_file();
        let raw = rusqlite::Connection::open(&path).unwrap();
        raw.execute_batch(sql).unwrap();
        let quick: String = raw
            .query_row("PRAGMA quick_check", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            quick, "ok",
            "requires semantic, physically consistent corruption"
        );
        assert_eq!(
            store.snapshot(),
            Err(ReadError::InvalidData),
            "snapshot {sql}"
        );
        assert_eq!(
            SqliteStore::inspect(&path),
            Err(ReadError::InvalidData),
            "inspect {sql}"
        );
        assert_eq!(
            store.recover(None, 1),
            Err(RecoveryRefused::Read(ReadError::InvalidData)),
            "recovery {sql}"
        );
        let after = store.read_work(target, None, 8).err();
        assert_eq!(after, Some(ReadError::InvalidData), "work {sql}");
    }
}

#[test]
fn failed_expiry_transaction_preserves_all_shared_ownership() {
    use mqttiumd_store_api::{Durability, DurableStore, ReadError};
    let (_path, mut store, _target) = prepared_file();
    let before = store.snapshot().unwrap();
    store.set_durability(Durability::Failing);
    assert_eq!(
        store.expire_messages(expiry::at(1), None, 4),
        Err(ReadError::Unavailable)
    );
    assert_eq!(store.snapshot().unwrap(), before);
    store.set_durability(Durability::Available);
    let result = store.expire_messages(expiry::at(1), None, 4).unwrap();
    assert_eq!(result.retained_removed, 1);
    assert!(result.removed.is_empty());
    let state = store.snapshot().unwrap();
    assert_eq!(state.outbound, before.outbound);
    assert_eq!(state.accounts.references.get(), 1);
}

/// It would stay in the store when its message leaves.
#[test]
fn a_claim_without_its_copy_stops_the_sweep() {
    use mqttiumd_store_api::{DurableStore, ReadError};
    let (path, mut store, _target) = prepared_file();
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch("DELETE FROM obligations").unwrap();
    assert_eq!(
        store.expire_messages(expiry::at(1), None, 4),
        Err(ReadError::InvalidData)
    );
}

#[test]
fn maintenance_does_not_read_past_its_publication_budget() {
    use mqttiumd_contract::command::{Command, FrozenRecipe, Recipe};
    use mqttiumd_contract::message_expiry::{
        ExpiringAdmission, ExpiringPublication, MessageExpiry,
    };
    use mqttiumd_contract::retained::RetainedPublication;
    use mqttiumd_lab::store::conformance::{World, fixture_limits, publication_id};
    use mqttiumd_store_api::{DurableStore, ExpiryCursor, ReadError, Shares};
    let path = std::env::temp_dir().join(format!(
        "mqttiumd-message-expiry-bound-{}-{}.db",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let mut l = fixture_limits();
    l.references = Shares::of(128);
    l.exchange_slots = mqttiumd_contract::capacity::ExchangeSlots::new(128);
    let mut w = World::with_limits(&|i, l| SqliteStore::create(&path, i, l).unwrap(), l);
    let now = expiry::at(0);
    w.store
        .checkpoint_session_clock(None, expiry::reading(now))
        .unwrap();
    for n in 1..=5 {
        let old = w.admission(n, n as u16, b"state", &[w.b]);
        let mut raw = Vec::new();
        old.recipe.get().encode_canonical(&mut raw).unwrap();
        let Recipe::AdmitPublication(admission) = Recipe::decode_canonical(&raw, 16, 256).unwrap()
        else {
            panic!()
        };
        let c = Command {
            recipe: FrozenRecipe::freeze(Recipe::ExpiringPublication(ExpiringPublication {
                admission: ExpiringAdmission::Qos12(RetainedPublication {
                    admission,
                    retain_targets: mqttiumd_contract::retained::RetainMask::EMPTY,
                }),
                expiry: MessageExpiry {
                    observed: now,
                    interval: 1,
                },
            }))
            .unwrap(),
            payload: old.payload,
        };
        assert!(w.store.apply(&c).committed_now());
    }
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch("PRAGMA ignore_check_constraints=ON")
        .unwrap();
    raw.execute(
        "UPDATE publications SET expiry_from=zeroblob(7) WHERE id=?1",
        [publication_id(w.epoch, 5).to_be_bytes().as_slice()],
    )
    .unwrap();
    let page = w
        .store
        .expire_messages(expiry::at(1), None, 4)
        .expect("sweep_read_past_publication_budget");
    assert_eq!(page.removed.len(), 4);
    assert!(page.more);
    assert_eq!(
        page.next,
        Some(ExpiryCursor::AfterPublication(publication_id(w.epoch, 4)))
    );
    assert_eq!(
        w.store.expire_messages(expiry::at(1), page.next, 4),
        Err(ReadError::InvalidData),
        "selected_corrupt_expiry_was_hidden"
    );
}

#[test]
fn an_instant_is_kept_only_beside_its_anchor() {
    expiry::an_instant_is_kept_only_beside_its_anchor(&sqlite);
}
#[test]
fn timed_replay_rejection_reserves_the_full_identity_range() {
    expiry::timed_replay_rejection_reserves_the_full_identity_range(&sqlite);
}
#[test]
fn empty_retained_clear_still_creates_its_live_publication() {
    expiry::empty_retained_clear_still_creates_its_live_publication(&sqlite);
}

#[test]
fn a_message_later_than_the_observation_is_fresh() {
    expiry::a_message_later_than_the_observation_is_fresh(&sqlite);
}

#[test]
fn maintenance_retry_skips_admissions_after_the_frozen_observation() {
    expiry::maintenance_retry_skips_admissions_after_the_frozen_observation(&sqlite);
}

#[test]
fn started_marker_requires_message_expiry() {
    expiry::started_marker_requires_message_expiry(&sqlite);
}

#[test]
fn delayed_started_result_remains_admissible_after_expiry() {
    expiry::delayed_started_result_remains_admissible_after_expiry(&sqlite);
}

/// The summary that lets the broker skip an empty sweep, and the count the
/// file holds, agree.
fn summary(store: &SqliteStore) -> u64 {
    let counted = store.expiring_publications().expect("an exact summary");
    assert_eq!(
        counted,
        store.expiring_publications_in_file().unwrap(),
        "the summary of expiring publications differs from the file"
    );
    assert_eq!(store.has_expiring_publications(), counted != 0);
    counted
}

/// A fresh store at `path`, with its clock at `at(0)`.
fn expiring_world(path: &std::path::Path) -> mqttiumd_lab::store::conformance::World<SqliteStore> {
    use mqttiumd_lab::store::conformance::{World, fixture_limits};
    use mqttiumd_store_api::DurableStore;
    let mut w = World::with_limits(
        &|i, l| SqliteStore::create(path, i, l).unwrap(),
        fixture_limits(),
    );
    let now = expiry::at(0);
    w.store
        .checkpoint_session_clock(None, expiry::reading(now))
        .unwrap();
    w
}

/// An expiring retained QoS 2 admission of `sequence` from the producer's
/// packet `packet_id` towards `targets`, alive for `seconds` from `at(0)`.
fn expiring_admission(
    w: &mqttiumd_lab::store::conformance::World<SqliteStore>,
    sequence: u64,
    packet_id: u16,
    targets: &[mqttiumd_contract::ids::SessionId],
    seconds: u32,
) -> mqttiumd_contract::command::Command {
    expiring_admission_kept(w, sequence, packet_id, targets, seconds, true)
}

/// `expiring_admission`, retained or not.
fn expiring_admission_kept(
    w: &mqttiumd_lab::store::conformance::World<SqliteStore>,
    sequence: u64,
    packet_id: u16,
    targets: &[mqttiumd_contract::ids::SessionId],
    seconds: u32,
    retain: bool,
) -> mqttiumd_contract::command::Command {
    use mqttiumd_contract::capacity::References;
    use mqttiumd_contract::command::{Command, FrozenRecipe, Recipe};
    use mqttiumd_contract::message_expiry::{
        ExpiringAdmission, ExpiringPublication, MessageExpiry,
    };
    use mqttiumd_contract::retained::RetainedPublication;
    let plain = w.admission(sequence, packet_id, b"payload", targets);
    let mut canonical = Vec::new();
    plain.recipe.get().encode_canonical(&mut canonical).unwrap();
    let Recipe::AdmitPublication(mut admission) =
        Recipe::decode_canonical(&canonical, 16, 256).unwrap()
    else {
        panic!()
    };
    admission.retain = retain;
    admission.costs.references = References::new(targets.len() as u64 + u64::from(retain));
    Command {
        recipe: FrozenRecipe::freeze(Recipe::ExpiringPublication(ExpiringPublication {
            admission: ExpiringAdmission::Qos12(RetainedPublication {
                admission,
                retain_targets: mqttiumd_contract::retained::RetainMask::EMPTY,
            }),
            expiry: MessageExpiry {
                observed: expiry::at(0),
                interval: seconds,
            },
        }))
        .unwrap(),
        payload: plain.payload,
    }
}

fn scratch(name: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "mqttiumd-expiry-summary-{name}-{}-{}.db",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    assert!(!path.exists());
    path
}

#[test]
fn an_empty_store_reports_nothing_that_can_expire_until_an_expiring_commit() {
    use mqttiumd_store_api::DurableStore;
    let path = scratch("first");
    let mut w = expiring_world(&path);
    assert_eq!(summary(&w.store), 0);
    let plain = w.admission(1, 1, b"payload", &[w.b]);
    assert!(w.store.apply(&plain).committed_now());
    assert_eq!(summary(&w.store), 0, "a publication without expiry");
    let c = expiring_admission(&w, 2, 2, &[w.b], 1);
    assert!(w.store.apply(&c).committed_now());
    assert_eq!(summary(&w.store), 1);
    // At its deadline the sweep ends its copy and its retained value; the
    // publisher's exchange, not yet released, still holds the row.
    let swept = w.store.expire_messages(expiry::at(1), None, 4).unwrap();
    assert_eq!((swept.removed.len(), swept.retained_removed), (1, 1));
    assert_eq!(summary(&w.store), 1);
    // The release of the exchange deletes the last expiring publication.
    assert!(w.store.apply(&w.release(3, 2, 2)).committed_now());
    assert_eq!(summary(&w.store), 0);
}

#[test]
fn an_expiring_commit_that_is_not_made_leaves_the_summary_unchanged() {
    use mqttiumd_store_api::{Durability, DurableStore};
    let path = scratch("rollback");
    let mut w = expiring_world(&path);
    let one = expiring_admission(&w, 1, 1, &[w.b], 60);
    let two = expiring_admission(&w, 2, 2, &[w.b], 60);
    w.store.set_durability(Durability::Failing);
    assert!(!w.store.apply(&one).committed_now());
    assert_eq!(summary(&w.store), 0);
    let group = w.store.apply_group(&[&one, &two]).unwrap();
    assert!(group.iter().all(|applied| !applied.committed_now()));
    assert_eq!(summary(&w.store), 0);
    w.store.set_durability(Durability::Available);
    let group = w.store.apply_group(&[&one, &two]).unwrap();
    assert!(group.iter().all(|applied| applied.committed_now()));
    assert_eq!(summary(&w.store), 2);
}

#[test]
fn a_reopened_store_reports_the_expiring_publications_it_holds() {
    use mqttiumd_store_api::DurableStore;
    let path = scratch("reopen");
    let w = expiring_world(&path);
    drop(w);
    let reopened = SqliteStore::open(&path).unwrap();
    assert_eq!(summary(&reopened), 0);
    drop(reopened);
    let (path, store, _) = prepared_file();
    assert_eq!(summary(&store), 1);
    drop(store);
    let mut reopened = SqliteStore::open(&path).unwrap();
    // Not counted at opening: a pass of the sweep owed, then exact.
    assert_eq!(reopened.expiring_publications(), None);
    assert!(reopened.has_expiring_publications());
    reopened.expire_messages(expiry::at(0), None, 4).unwrap();
    assert_eq!(summary(&reopened), 1);
}

#[test]
fn a_reopened_store_is_swept_once_before_it_reports_nothing_to_expire() {
    use mqttiumd_store_api::DurableStore;
    let path = scratch("opening-pass");
    let mut w = expiring_world(&path);
    let plain = w.admission(1, 1, b"payload", &[w.b]);
    assert!(w.store.apply(&plain).committed_now());
    drop(w);
    let mut reopened = SqliteStore::open(&path).unwrap();
    assert_eq!(reopened.expiring_publications(), None);
    assert!(
        reopened.has_expiring_publications(),
        "a stored publication not yet checked by a pass of the sweep"
    );
    reopened.expire_messages(expiry::at(1), None, 4).unwrap();
    assert_eq!(summary(&reopened), 0);
}

#[test]
fn a_timed_replay_copies_the_expiry_into_the_summary() {
    use mqttiumd_contract::capacity::BoundedVec;
    use mqttiumd_contract::command::{Command, FrozenRecipe, Recipe, UpdateSubscriptions};
    use mqttiumd_contract::ids::Revision;
    use mqttiumd_contract::message_expiry::TimedReplaySubscriptions;
    use mqttiumd_contract::packet::{Qos, SharedBytes};
    use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions};
    use mqttiumd_contract::retained::ReplaySubscriptions;
    use mqttiumd_lab::store::conformance::{operation_id, publication_id};
    use mqttiumd_store_api::DurableStore;
    let path = scratch("replay");
    let mut w = expiring_world(&path);
    let c = expiring_admission(&w, 1, 1, &[], 10);
    assert!(w.store.apply(&c).committed_now());
    assert_eq!(summary(&w.store), 1);
    let replay = Command {
        recipe: FrozenRecipe::freeze(Recipe::TimedReplaySubscriptions(TimedReplaySubscriptions {
            replay: ReplaySubscriptions {
                update: UpdateSubscriptions {
                    operation: operation_id(w.epoch, 2),
                    session: w.b,
                    session_revision: Revision::new(1),
                    route_revision: w.store.snapshot().unwrap().route_revision,
                    changes: BoundedVec::from_slice(
                        &[GrantedSubscriptionChange {
                            topic: SharedBytes::copy_from(b"#", 8).unwrap(),
                            granted: Some(Qos::AtLeastOnce),
                            options: SubscriptionOptions::from_bits(0).unwrap(),
                        }],
                        8,
                    )
                    .unwrap(),
                },
                first_publication: publication_id(w.epoch, 1000),
            },
            observed: expiry::at(1),
        }))
        .unwrap(),
        payload: None,
    };
    assert!(w.store.apply(&replay).committed_now());
    assert_eq!(w.store.snapshot().unwrap().obligations.len(), 1);
    assert_eq!(summary(&w.store), 2, "the replayed copy keeps the expiry");
    let swept = w.store.expire_messages(expiry::at(10), None, 4).unwrap();
    assert_eq!((swept.removed.len(), swept.retained_removed), (1, 1));
    // The producer's exchange still holds the source publication.
    assert_eq!(summary(&w.store), 1);
    assert!(w.store.apply(&w.release(3, 1, 1)).committed_now());
    assert_eq!(summary(&w.store), 0);
}

#[test]
fn ending_the_publisher_before_its_release_leaves_nothing_to_expire() {
    use mqttiumd_store_api::{AdminCommand, AdminDone, DurableStore};
    let path = scratch("erase");
    let mut w = expiring_world(&path);
    let c = expiring_admission_kept(&w, 1, 1, &[], 60, false);
    assert!(w.store.apply(&c).committed_now());
    assert_eq!(summary(&w.store), 1);
    // The session ends with its exchange awaiting PUBREL: the publication
    // it alone held goes with it.
    assert_eq!(
        w.store.admin(AdminCommand::DeleteSession {
            session: w.producer
        }),
        Ok(AdminDone::SessionDeleted)
    );
    assert!(w.store.snapshot().unwrap().publications.is_empty());
    assert_eq!(summary(&w.store), 0);
    assert!(!w.store.has_expiring_publications());
}

#[test]
fn the_opening_pass_is_discharged_only_by_a_contiguous_pass() {
    use mqttiumd_lab::store::conformance::publication_id;
    use mqttiumd_store_api::{DurableStore, ExpiryCursor};
    let path = scratch("contiguous");
    let mut w = expiring_world(&path);
    for n in 1..=3u16 {
        let plain = w.admission(u64::from(n), n, b"payload", &[w.b]);
        assert!(w.store.apply(&plain).committed_now());
    }
    let epoch = w.epoch;
    drop(w);
    let mut reopened = SqliteStore::open(&path).unwrap();
    assert!(
        reopened.has_expiring_publications(),
        "an opening pass is owed"
    );
    let first = reopened.expire_messages(expiry::at(1), None, 1).unwrap();
    assert!(first.more);
    // A page after the third publication skips the second.
    let last = reopened
        .expire_messages(
            expiry::at(1),
            Some(ExpiryCursor::AfterPublication(publication_id(epoch, 3))),
            4,
        )
        .unwrap();
    assert!(!last.more);
    assert!(
        reopened.has_expiring_publications(),
        "a discontinuous page discharged the opening pass"
    );
    // The pass continued from its cursor reaches the end.
    let rest = reopened
        .expire_messages(expiry::at(1), first.next, 4)
        .unwrap();
    assert!(!rest.more);
    assert_eq!(summary(&reopened), 0);
}
