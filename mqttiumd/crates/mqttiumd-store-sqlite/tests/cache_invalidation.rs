//! Regression tests for `StoreCaches` (`frontiers`, `origin_max_op`,
//! `active_sessions`) across grouped saves, rollbacks, fences, session
//! lifecycle mutations, and receipt collection.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use mqttiumd_contract::capacity::ExchangeSlots;
use mqttiumd_contract::command::{Command, FrozenRecipe, Recipe};
use mqttiumd_contract::ids::{
    LogicalOwnerId, OperationId, OperationSeq, PayloadSeq, PublicationSeq, SessionId,
};
use mqttiumd_contract::outcome::{RejectReason, StoreOutcome, StoreReply, StoreViolation};
use mqttiumd_contract::receipts::{
    ReceiptClosure, ReceiptCollection, ReceiptCollectionReply, ReceiptOrigin,
};
use mqttiumd_contract::session::{SessionAction, SessionEndReason, SessionGuard, SessionLifecycle};
use mqttiumd_lab::store::conformance::{INCARNATION, World, fixture_limits, operation_id};
use mqttiumd_store_api::{
    AdminCommand, Budget, DurableStore, Limits, ReceiptLimit, Shares, UnknownCause,
};
use mqttiumd_store_sqlite::SqliteStore;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn fresh_path(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-cache-inv-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir.join(format!("{name}.sqlite"))
}

fn fresh_world(name: &str) -> (World<SqliteStore>, PathBuf) {
    let path = fresh_path(name);
    let limits = Limits {
        budget: Budget::of(1 << 20),
        references: Shares::of(1024),
        exchange_slots: ExchangeSlots::new(256),
        receipt_slots: ReceiptLimit::of(1024),
        ..fixture_limits()
    };
    let world = World::with_limits(
        &|incarnation, lim| SqliteStore::create(&path, incarnation, lim).expect("create"),
        limits,
    );
    (world, path)
}

/// What the store says from memory that it holds is what its file has: after
/// the opening, a message, a group with a refusal, a collection of receipts and
/// the end of the session that the messages were for.
#[test]
fn what_is_held_from_memory_is_what_the_file_has() {
    let (mut world, path) = fresh_world("held");
    let messages = |store: &SqliteStore| {
        let (file, _) = store.usage().expect("the file");
        assert_eq!(store.held().expect("from memory"), file);
        file.payloads
    };
    assert_eq!(messages(&world.store), 0);
    let first = world.admission(1, 1, b"p1", &[world.b]);
    assert!(world.store.apply(&first).committed_now());
    assert_eq!(messages(&world.store), 1);
    let second = world.admission(2, 2, b"p2", &[world.b]);
    let refused = world.release(3, 99, 99);
    (world.store.apply_group(&[&second, &refused])).expect("group");
    assert_eq!(messages(&world.store), 2);
    let origin = ReceiptOrigin {
        incarnation: INCARNATION,
        epoch: world.epoch,
        owner: LogicalOwnerId::new(0),
    };
    let before = world.store.held().expect("from memory").receipt_slots.get();
    let collected = world.store.collect_receipts(ReceiptCollection {
        closure: ReceiptClosure {
            origin,
            through: OperationSeq::new(1),
            publication_through: PublicationSeq::new(1),
            payload_through: PayloadSeq::new(1),
        },
        limit: 16,
    });
    assert!(matches!(
        collected,
        Ok(ReceiptCollectionReply::Applied { .. })
    ));
    assert_eq!(messages(&world.store), 2);
    assert!(world.store.held().expect("from memory").receipt_slots.get() < before);
    let session = world.b;
    (world.store.admin(AdminCommand::DeleteSession { session })).expect("deleted");
    assert_eq!(messages(&world.store), 0);

    drop(world);
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

#[test]
fn staged_duplicate_and_rejection_in_same_group_bypass_fresh_op_fast_path() {
    let (mut world, path) = fresh_world("same-group-dup");
    // Prime caches with one committed command.
    let prime = world.admission(1, 1, b"p1", &[world.b]);
    assert!(world.store.apply(&prime).committed_now());

    // Submit seq 2 twice in the same group, plus a refused seq 3 twice in the
    // same group (exercises staged `origin_max_op` for both commits and
    // rejections inside a single group).
    let fresh = world.admission(2, 2, b"p2", &[world.b]);
    let refused_cmd = world.release(3, 99, 99);

    let replies = world
        .store
        .apply_group(&[&fresh, &fresh, &refused_cmd, &refused_cmd])
        .expect("group");
    assert!(replies[0].committed_now());
    assert!(!replies[1].committed_now());
    assert_eq!(replies[1].reply(), replies[0].reply());
    assert_eq!(
        replies[2].reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(
            RejectReason::PreconditionFailed
        ))
    );
    assert!(replies[2].wrote());
    assert_eq!(
        replies[3].reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(
            RejectReason::PreconditionFailed
        ))
    );
    assert!(!replies[3].wrote());

    drop(world);
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

#[test]
fn fence_and_receipt_collection_invalidate_cached_operation_and_frontier_state() {
    let (mut world, path) = fresh_world("fence-frontier");
    let c1 = world.admission(1, 1, b"a", &[world.b]);
    assert!(world.store.apply(&c1).committed_now());

    // Fence a higher sequence number directly; subsequent apply must see Fenced.
    let fenced_op = operation_id(world.epoch, 5);
    let resolved = world.store.resolve_and_fence(fenced_op);
    assert!(resolved.fenced_now);
    let c5 = world.admission(5, 5, b"e", &[world.b]);
    let reply = world.store.apply(&c5);
    assert_eq!(
        reply.reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced))
    );
    assert!(!reply.wrote());

    // Close seq 1 via receipt collection; cached frontier must update so seq 1
    // now reports RetiredOutcomeUnavailable.
    let origin = ReceiptOrigin {
        incarnation: INCARNATION,
        epoch: world.epoch,
        owner: LogicalOwnerId::new(0),
    };
    let collected = world
        .store
        .collect_receipts(ReceiptCollection {
            closure: ReceiptClosure {
                origin,
                through: OperationSeq::new(1),
                publication_through: PublicationSeq::new(1),
                payload_through: PayloadSeq::new(1),
            },
            limit: 16,
        })
        .expect("collect");
    assert!(matches!(collected, ReceiptCollectionReply::Applied { .. }));
    let retired = world.store.apply(&c1);
    assert_eq!(
        retired.reply(),
        StoreReply::Outcome(StoreOutcome::RetiredOutcomeUnavailable)
    );

    drop(world);
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

#[test]
fn session_cache_tracks_lifecycle_close_in_same_group_and_admin_delete() {
    let (mut world, path) = fresh_world("session-inv");
    // Prime active_sessions cache for producer & subscriber b.
    let c1 = world.admission(1, 1, b"a", &[world.b]);
    assert!(world.store.apply(&c1).committed_now());

    // Close subscriber b in member 0, then publish to b in member 1 of the SAME group.
    // Closing b removes its route, advancing route_revision by 1.
    let close_b = Command {
        recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation_id(world.epoch, 2),
            action: SessionAction::Close {
                guard: SessionGuard {
                    session: world.b,
                    opened_by: None,
                },
                reason: SessionEndReason::Disconnect,
            },
        }))
        .expect("valid"),
        payload: None,
        digest: None,
    };
    world.route_revision = world.route_revision.checked_next().expect("next");
    let pub_to_closed = world.admission(3, 3, b"b", &[world.b]);
    let replies = world
        .store
        .apply_group(&[&close_b, &pub_to_closed])
        .expect("group");
    assert!(replies[0].committed_now());
    assert_eq!(
        replies[1].reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(
            RejectReason::PreconditionFailed
        ))
    );

    // Admin delete of session c must also invalidate active_sessions cache.
    let c4 = world.admission(4, 4, b"c", &[world.c]);
    assert!(world.store.apply(&c4).committed_now());
    world
        .store
        .admin(AdminCommand::DeleteSession { session: world.c })
        .expect("delete");
    world.route_revision = world.route_revision.checked_next().expect("next");
    let c5 = world.admission(5, 5, b"d", &[world.c]);
    assert_eq!(
        world.store.apply(&c5).reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(
            RejectReason::PreconditionFailed
        ))
    );

    // Refused lifecycle close inside a group rolls back cleanly without hiding
    // still-active sessions.
    let missing_close = Command {
        recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
            operation: OperationId::new(
                INCARNATION,
                world.epoch,
                LogicalOwnerId::new(0),
                OperationSeq::new(6),
            ),
            action: SessionAction::Close {
                guard: SessionGuard {
                    session: SessionId::new(999),
                    opened_by: None,
                },
                reason: SessionEndReason::Disconnect,
            },
        }))
        .expect("valid"),
        payload: None,
        digest: None,
    };
    let c7 = world.admission(7, 7, b"e", &[]);
    let replies = world
        .store
        .apply_group(&[&missing_close, &c7])
        .expect("group");
    assert_eq!(
        replies[0].reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(
            RejectReason::PreconditionFailed
        ))
    );
    assert!(replies[1].committed_now());

    drop(world);
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

#[test]
fn settled_retry_succeeds_read_only_while_another_connection_holds_write_lock() {
    let (mut world, path) = fresh_world("retry-under-write-lock");
    let committed_cmd = world.admission(1, 1, b"alpha", &[world.b]);
    let first = world.store.apply(&committed_cmd);
    assert!(first.committed_now());

    let mismatched_cmd = world.admission(1, 2, b"alpha", &[world.b]);
    let absent_cmd = world.admission(2, 2, b"gamma", &[world.b]);

    let holder = rusqlite::Connection::open(&path).expect("second raw connection");
    holder
        .execute_batch("BEGIN IMMEDIATE;")
        .expect("hold write lock");

    let retry = world.store.apply(&committed_cmd);
    assert_eq!(retry.reply(), first.reply());
    assert!(!retry.wrote());

    let mismatch = world.store.apply(&mismatched_cmd);
    assert_eq!(
        mismatch.reply(),
        StoreReply::Violation(StoreViolation::RecipeMismatch)
    );
    assert!(!mismatch.wrote());

    let absent = world.store.apply(&absent_cmd);
    assert_eq!(
        absent.reply(),
        StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
    );
    assert_eq!(absent.unknown_cause(), Some(UnknownCause::Begin));
    assert!(!absent.wrote());

    holder
        .execute_batch("ROLLBACK;")
        .expect("release write lock");
    drop(holder);

    // Repeat with cold caches after reopening the store.
    drop(world.store);
    let mut reopened = SqliteStore::open(&path).expect("reopen");
    let holder = rusqlite::Connection::open(&path).expect("second raw connection");
    holder
        .execute_batch("BEGIN IMMEDIATE;")
        .expect("hold write lock");

    let cold_retry = reopened.apply(&committed_cmd);
    assert_eq!(cold_retry.reply(), first.reply());
    assert!(!cold_retry.wrote());

    let cold_mismatch = reopened.apply(&mismatched_cmd);
    assert_eq!(
        cold_mismatch.reply(),
        StoreReply::Violation(StoreViolation::RecipeMismatch)
    );
    assert!(!cold_mismatch.wrote());

    let cold_absent = reopened.apply(&absent_cmd);
    assert_eq!(
        cold_absent.reply(),
        StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
    );
    assert_eq!(cold_absent.unknown_cause(), Some(UnknownCause::Begin));
    assert!(!cold_absent.wrote());

    holder
        .execute_batch("ROLLBACK;")
        .expect("release write lock");
    drop(holder);

    // Once the external write lock clears, the absent operation commits.
    assert!(reopened.apply(&absent_cmd).committed_now());

    drop(reopened);
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}

#[test]
fn second_connection_session_revision_and_higher_fence_invalidate_all_caches() {
    let (mut world, path) = fresh_world("second-conn-invalidation");
    // Warm frontiers, origin_max_op, and active_sessions caches.
    let c1 = world.admission(1, 1, b"warm", &[world.b]);
    assert!(world.store.apply(&c1).committed_now());

    // Through a second raw connection, bump session b's revision from 1 to 2,
    // insert a higher fence at seq 10, and record a frontier closing seq 1.
    let other = rusqlite::Connection::open(&path).expect("second raw connection");
    let tx = other
        .unchecked_transaction()
        .expect("second connection transaction");
    tx.execute(
        "UPDATE sessions SET revision = ?1 WHERE id = ?2",
        rusqlite::params![
            2u64.to_be_bytes().as_slice(),
            world.b.to_be_bytes().as_slice()
        ],
    )
    .expect("bump session revision");
    let fenced_op = operation_id(world.epoch, 10);
    tx.execute(
        "INSERT INTO fences(id) VALUES (?1)",
        [fenced_op.to_be_bytes().as_slice()],
    )
    .expect("insert higher fence");
    tx.execute(
        "UPDATE meta SET used_receipt_slots = ?1 WHERE one = 1",
        [2u64.to_be_bytes().as_slice()],
    )
    .expect("account for fence receipt slot");
    tx.execute(
        "INSERT INTO receipt_origins(epoch, owner, consumed_through, publication_through, payload_through) \
         VALUES (?1, ?2, ?3, ?4, ?5)",
        rusqlite::params![
            world.epoch.to_be_bytes().as_slice(),
            LogicalOwnerId::new(0).to_be_bytes().as_slice(),
            1u64.to_be_bytes().as_slice(),
            1u64.to_be_bytes().as_slice(),
            1u64.to_be_bytes().as_slice(),
        ],
    )
    .expect("insert frontier");
    tx.commit().expect("commit second connection changes");
    drop(other);

    // Without reopening, the original handle must invalidate all three caches
    // on PRAGMA data_version change:
    // 1. active_sessions: admission targeting world.b at old revision 1 is refused.
    let stale_rev = world.admission(3, 3, b"stale", &[world.b]);
    let rev_reply = world.store.apply(&stale_rev);
    assert_eq!(
        rev_reply.reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(
            RejectReason::PreconditionFailed
        ))
    );
    assert!(rev_reply.wrote());

    // 2. origin_max_op: operation at seq 10 is recognised as Fenced without writing.
    let fenced_cmd = world.admission(10, 10, b"fenced", &[world.c]);
    let fenced_reply = world.store.apply(&fenced_cmd);
    assert_eq!(
        fenced_reply.reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced))
    );
    assert!(!fenced_reply.wrote());

    // 3. frontiers: seq 1 is recognised as RetiredOutcomeUnavailable without writing.
    let retired_reply = world.store.apply(&c1);
    assert_eq!(
        retired_reply.reply(),
        StoreReply::Outcome(StoreOutcome::RetiredOutcomeUnavailable)
    );
    assert!(!retired_reply.wrote());

    drop(world);
    let _ = std::fs::remove_dir_all(path.parent().unwrap());
}
