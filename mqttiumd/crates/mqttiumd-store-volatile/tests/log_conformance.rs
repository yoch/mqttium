//! Full contract conformance, differential parity, crash recovery, torn-tail
//! handling, fail-closed corruption detection, and checkpoint compaction tests
//! for `LogStore`.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use mqttiumd_contract::capacity::{ExchangeSlots, PayloadBytes};
use mqttiumd_contract::command::{ClaimDelivery, Command, FinishDelivery, FrozenRecipe, Recipe};
use mqttiumd_contract::ids::{DeliveryId, OutboundPacketId, Revision, StoreIncarnation};
use mqttiumd_contract::outcome::{StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::session::SessionExpiry;
use mqttiumd_lab::store::child_spawns::{settle, spawning};
use mqttiumd_lab::store::conformance::{
    self, World, fixture_limits, operation_id, power_cuts, publication_id,
};
use mqttiumd_lab::store::durable::MemoryStore;
use mqttiumd_lab::store::ownership_conformance::{open_command, opened};
use mqttiumd_lab::store::{
    account_conformance, bounds_conformance, identifiers_conformance, limits_conformance,
    retained_conformance, will_conformance,
};
use mqttiumd_store_api::{
    AdminCommand, AdminDone, Applied, Budget, Durability, DurableStore, Limits, ReceiptLimit,
    RunLimits, STORED_PAYLOAD_BYTES, Shares,
};
use mqttiumd_store_sqlite::{OpenError, StoragePolicy, acquire_writer_lock, save_state_atomic};
use mqttiumd_store_volatile::{Contents, GroupRefused, LOG_MAX_GROUP, LogStore};

static NEXT: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-logstore-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("isolated directory");
    dir
}

/// Every open of this file: one that follows the close of the same store
/// must not find it held by a child of a test beside it (`child_spawns`).
fn open_log(
    path: &Path,
    incarnation: StoreIncarnation,
    run: impl Into<RunLimits>,
    policy: Option<StoragePolicy>,
    require_existing: bool,
) -> Result<LogStore, OpenError> {
    settle();
    LogStore::open_or_create(path, incarnation, run, policy, require_existing)
}

/// Wrapper that cleans up its temporary directory when dropped during the
/// conformance suites (which instantiate hundreds of short-lived stores).
struct TempLogStore {
    inner: Option<LogStore>,
    dir: PathBuf,
    /// A checkpoint follows each change, and the contents are in the file alone.
    on_file: bool,
}

impl TempLogStore {
    fn create(incarnation: StoreIncarnation, limits: Limits) -> Self {
        let dir = temp_dir("conf");
        let path = dir.join("store.sqlite");
        let store = open_log(&path, incarnation, limits, None, false).expect("log store");
        Self {
            inner: Some(store),
            dir,
            on_file: false,
        }
    }

    fn on_file(incarnation: StoreIncarnation, limits: Limits) -> Self {
        let dir = temp_dir("filed");
        let path = dir.join("store.sqlite");
        let contents = Contents::OnFile;
        settle();
        let store = LogStore::open_with_contents(&path, incarnation, limits, None, false, contents);
        Self {
            inner: Some(store.expect("log store")),
            dir,
            on_file: true,
        }
    }

    /// Makes a change, then a checkpoint of it if the contents are in the file.
    fn change<T>(&mut self, change: impl FnOnce(&mut LogStore) -> T) -> T {
        let on_file = self.on_file;
        let store = self.store_mut();
        let answer = change(store);
        if on_file {
            store.compact().expect("a checkpoint");
        }
        answer
    }

    fn store(&self) -> &LogStore {
        self.inner.as_ref().expect("live store")
    }

    fn store_mut(&mut self) -> &mut LogStore {
        self.inner.as_mut().expect("live store")
    }
}

impl Drop for TempLogStore {
    fn drop(&mut self) {
        drop(self.inner.take());
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl DurableStore for TempLogStore {
    fn set_access_policy(&mut self, policy: mqttiumd_contract::access::SharedAccess) {
        self.store_mut().set_access_policy(policy);
    }

    fn begin_policy_purge(&mut self) {
        self.store_mut().begin_policy_purge();
    }

    fn purge_unreadable(
        &mut self,
        policy: &dyn mqttiumd_contract::access::AccessCheck,
        scope: &mqttiumd_store_api::PurgeScope,
        after: Option<mqttiumd_contract::ids::DeliveryId>,
        limit: usize,
    ) -> Result<mqttiumd_store_api::PolicyPurgePage, mqttiumd_store_api::ReadError> {
        self.change(|store| store.purge_unreadable(policy, scope, after, limit))
    }

    fn queued_counts(
        &self,
    ) -> Result<Vec<mqttiumd_store_api::QueuedCount>, mqttiumd_store_api::ReadError> {
        self.store().queued_counts()
    }

    fn read_wills(
        &mut self,
        after: Option<mqttiumd_contract::ids::OperationId>,
        now: u64,
        limit: usize,
        budget: mqttiumd_store_api::ReadBudget,
    ) -> Result<mqttiumd_store_api::WillPage, mqttiumd_store_api::ReadError> {
        self.store_mut().read_wills(after, now, limit, budget)
    }

    fn read_will_of(
        &self,
        client: &[u8],
    ) -> Result<Option<mqttiumd_contract::will::WillIntent>, mqttiumd_store_api::ReadError> {
        self.store().read_will_of(client)
    }

    fn expire_messages(
        &mut self,
        now: mqttiumd_contract::message_expiry::MessageTime,
        after: Option<mqttiumd_store_api::ExpiryCursor>,
        limit: u32,
    ) -> Result<mqttiumd_store_api::MessageExpirySweep, mqttiumd_store_api::ReadError> {
        self.change(|store| store.expire_messages(now, after, limit))
    }

    fn checkpoint_session_clock(
        &mut self,
        expected: Option<mqttiumd_store_api::SessionClockAnchor>,
        reading: mqttiumd_store_api::SessionClockReading,
    ) -> Result<mqttiumd_store_api::SessionClockAnchor, mqttiumd_store_api::ReadError> {
        self.store_mut().checkpoint_session_clock(expected, reading)
    }

    fn collect_receipts(
        &mut self,
        collection: mqttiumd_contract::receipts::ReceiptCollection,
    ) -> Result<mqttiumd_contract::receipts::ReceiptCollectionReply, mqttiumd_store_api::ReadError>
    {
        self.change(|store| store.collect_receipts(collection))
    }

    fn receipt_frontier(
        &self,
        origin: mqttiumd_contract::receipts::ReceiptOrigin,
    ) -> Result<Option<mqttiumd_contract::receipts::ReceiptClosure>, mqttiumd_store_api::ReadError>
    {
        self.store().receipt_frontier(origin)
    }

    fn collect_closed_receipts(
        &mut self,
        collection: mqttiumd_contract::receipts::ClosedReceiptCollection,
    ) -> Result<mqttiumd_contract::receipts::ClosedReceiptReply, mqttiumd_store_api::ReadError>
    {
        self.change(|store| store.collect_closed_receipts(collection))
    }

    fn ledger(
        &self,
    ) -> Result<mqttiumd_contract::command::EpochLedger, mqttiumd_store_api::ReadError> {
        self.store().ledger()
    }

    fn limits(&self) -> Result<mqttiumd_store_api::Limits, mqttiumd_store_api::ReadError> {
        self.store().limits()
    }

    fn open_epoch(
        &mut self,
        command: &mqttiumd_contract::command::OpenEpoch,
    ) -> Result<mqttiumd_contract::outcome::OpeningOutcome, mqttiumd_store_api::ReadError> {
        self.change(|store| store.open_epoch(command))
    }

    fn apply(&mut self, command: &Command) -> mqttiumd_store_api::Applied {
        self.change(|store| store.apply(command))
    }

    fn established(
        &self,
        operation: mqttiumd_contract::ids::OperationId,
    ) -> Result<Option<StoreOutcome>, mqttiumd_store_api::ReadError> {
        self.store().established(operation)
    }

    fn resolve_and_fence(
        &mut self,
        operation: mqttiumd_contract::ids::OperationId,
    ) -> mqttiumd_store_api::Resolved {
        self.change(|store| store.resolve_and_fence(operation))
    }

    fn admin(
        &mut self,
        command: AdminCommand,
    ) -> Result<mqttiumd_store_api::AdminDone, mqttiumd_store_api::AdminRefused> {
        self.change(|store| store.admin(command))
    }

    fn recover_with_budget(
        &self,
        cursor: Option<mqttiumd_store_api::RecoveryCursor>,
        limit: usize,
        budget: mqttiumd_store_api::ReadBudget,
    ) -> Result<mqttiumd_store_api::RecoveryPage, mqttiumd_store_api::RecoveryRefused> {
        self.store().recover_with_budget(cursor, limit, budget)
    }

    fn read_work_within(
        &self,
        session: mqttiumd_contract::ids::SessionId,
        after: Option<mqttiumd_contract::pubsub::WorkCursor>,
        until: Option<DeliveryId>,
        limit: usize,
        bytes: u64,
    ) -> Result<mqttiumd_store_api::WorkPage, mqttiumd_store_api::ReadError> {
        self.store()
            .read_work_within(session, after, until, limit, bytes)
    }

    fn snapshot_with_budget(
        &self,
        budget: mqttiumd_store_api::ReadBudget,
    ) -> Result<mqttiumd_store_api::DurableState, mqttiumd_store_api::ReadError> {
        self.store().snapshot_with_budget(budget)
    }
}

#[test]
fn log_passes_full_store_conformance_suite() {
    conformance::all(&TempLogStore::create);
}

#[test]
fn log_with_contents_on_file_passes_the_store_suite() {
    conformance::all(&TempLogStore::on_file);
}

#[test]
fn log_with_contents_on_file_passes_the_retained_suite() {
    retained_conformance::all(&TempLogStore::on_file);
}

#[test]
fn log_with_contents_on_file_passes_the_message_expiry_suite() {
    retained_conformance::expiry::all(&TempLogStore::on_file);
}

#[test]
fn a_new_first_page_ends_the_read_before_it() {
    conformance::a_new_first_page_ends_the_read_before_it(&TempLogStore::create);
}

#[test]
fn log_passes_full_retained_conformance_suite() {
    retained_conformance::all(&TempLogStore::create);
}

#[test]
fn log_passes_full_message_expiry_conformance_suite() {
    retained_conformance::expiry::all(&TempLogStore::create);
}

#[test]
fn log_apply_group_matches_the_reference_and_recovers_after_uncompacted_crash() {
    let dir = temp_dir("diff-group");
    let log_path = dir.join("log.sqlite");
    let limits = fixture_limits();

    let mut log_world = World::with_limits(
        &|incarnation, lim| open_log(&log_path, incarnation, lim, None, false).expect("log"),
        limits,
    );
    let mut reference = World::with_limits(&MemoryStore::create, limits);

    // Oversized group refused without mutation.
    let c0 = log_world.admission(1, 7, b"one", &[log_world.b]);
    let oversized: Vec<&Command> = vec![&c0; LOG_MAX_GROUP + 1];
    assert_eq!(
        log_world.store.apply_group(&oversized),
        Err(GroupRefused::TooLarge {
            commands: LOG_MAX_GROUP + 1,
            max: LOG_MAX_GROUP,
        })
    );

    let a1 = log_world.admission(1, 7, b"alpha", &[log_world.b, log_world.c]);
    let a2 = log_world.admission(2, 8, b"beta", &[log_world.b]);
    let a_dup = log_world.admission(1, 7, b"alpha", &[log_world.b, log_world.c]);
    let a_bad = log_world.admission(3, 7, b"dup-pi", &[log_world.b]);
    let claim = Command {
        recipe: FrozenRecipe::freeze(Recipe::ClaimDelivery(ClaimDelivery {
            operation: operation_id(log_world.epoch, 4),
            delivery: DeliveryId {
                publication: publication_id(log_world.epoch, 1),
                index: 0,
            },
            target: log_world.b,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(11).unwrap(),
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };
    let finish = Command {
        recipe: FrozenRecipe::freeze(Recipe::FinishDelivery(FinishDelivery {
            operation: operation_id(log_world.epoch, 5),
            delivery: DeliveryId {
                publication: publication_id(log_world.epoch, 1),
                index: 0,
            },
            target: log_world.b,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(11).unwrap(),
            claim: operation_id(log_world.epoch, 4),
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };
    let batch = [&a1, &a2, &a_dup, &a_bad, &claim, &finish];

    let log_replies = log_world.store.apply_group(&batch).expect("log group");
    let expected = batch.map(|command| reference.store.apply(command));
    assert_eq!(log_replies, expected);
    let expected = reference.store.snapshot().expect("reference snapshot");
    assert_eq!(log_world.store.snapshot().expect("log snapshot"), expected);

    // Failing durability on a write group leaves state & WAL intact and answers Unknown.
    let wal_before = log_world.store.wal_len();
    let fresh = log_world.admission(6, 9, b"gamma", &[log_world.c]);
    log_world.store.set_durability(Durability::Failing);
    reference.store.set_durability(Durability::Failing);
    let log_fail = log_world.store.apply_group(&[&a1, &fresh]).unwrap();
    // A member needs a write: its answer is that of the whole group.
    assert_eq!(log_fail, [reference.store.apply(&fresh); 2]);
    assert!(log_fail.iter().all(|r| matches!(
        r.reply(),
        StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
    )));
    assert_eq!(log_world.store.wal_len(), wal_before);
    assert_eq!(log_world.store.snapshot().unwrap(), expected);

    // Read-only group on failing medium still answers established outcomes.
    let log_ro = log_world.store.apply_group(&[&a1, &a2]).unwrap();
    assert_eq!(log_ro, [&a1, &a2].map(|c| reference.store.apply(c)));

    // Simulate sudden crash WITHOUT calling compact(): drop LogStore and reopen!
    drop(log_world);
    let reopened = open_log(&log_path, StoreIncarnation::new(999), limits, None, true)
        .expect("crash recovery reopen");
    assert_eq!(
        reopened.snapshot().expect("recovered snapshot"),
        expected,
        "crash recovery from uncompacted .mlog must match the reference"
    );

    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A Will and its claims, one command, come back from the log after a crash, and
/// from the image after a checkpoint. The same command is then answered as before.
#[test]
fn a_will_and_its_claims_survive_a_restart() {
    for kind in [(Qos::AtLeastOnce, false), (Qos::ExactlyOnce, true)] {
        let dir = temp_dir("will-claims");
        let path = dir.join("log.sqlite");
        let limits = retained_conformance::limits();
        let make = |incarnation, limits: Limits| {
            open_log(&path, incarnation, limits, None, false).expect("log")
        };
        let (mut w, will) = retained_conformance::will_due(&make, limits, kind);
        let command = retained_conformance::will_to_three(&w, 4, will, kind, Some((5, 5)));
        let answer = w.store.apply(&command).reply();
        let expected = w.store.snapshot().unwrap();
        assert_eq!(expected.outbound.len(), 3, "the older one, and two claims");
        drop(w);
        for _ in 0..2 {
            let mut log = open_log(&path, StoreIncarnation::new(9), limits, None, true)
                .expect("the log opens again");
            assert_eq!(log.snapshot().unwrap(), expected);
            assert_eq!(log.apply(&command).reply(), answer);
            assert_eq!(log.snapshot().unwrap(), expected);
            log.compact().expect("a checkpoint");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A group the writer may legitimately form must survive a restart whatever
/// its size on disk. Seventy admissions of one mebibyte each are one group
/// of the writer (at most `LOG_MAX_GROUP` commands, each within the payload
/// limit) and more than the 64 MiB a frame may hold when it is read back.
/// Every member is answered committed, so every member must be found again.
#[test]
fn log_reopens_after_a_group_larger_than_one_frame() {
    const MEMBERS: u64 = 70;
    const PAYLOAD: usize = 1024 * 1024;
    let dir = temp_dir("large-group");
    let path = dir.join("store.sqlite");
    let limits = Limits {
        budget: Budget::of(128 * 1024 * 1024),
        references: Shares::of(256),
        exchange_slots: mqttiumd_contract::capacity::ExchangeSlots::new(128),
        receipt_slots: ReceiptLimit::of(256),
        max_payload_bytes: PAYLOAD,
        ..fixture_limits()
    };
    let mut world = World::with_limits(
        &|incarnation, lim| open_log(&path, incarnation, lim, None, false).expect("log"),
        limits,
    );
    let payload =
        SharedBytes::copy_from(&vec![0x5a_u8; PAYLOAD], PAYLOAD).expect("within the limit");
    let length = PayloadBytes::new(PAYLOAD as u64);
    let commands: Vec<Command> = (1..=MEMBERS)
        .map(|sequence| {
            let packet_id = u16::try_from(sequence).expect("small");
            // The builder of the fixture copies at most a kibibyte: the
            // admission is rebuilt around the large payload.
            let small = world.admission(sequence, packet_id, b"x", &[world.b]);
            let mut large = conformance::altered(&small, |admit| {
                admit.payload.length = length;
                admit.costs.payload_bytes = length;
            });
            large.payload = Some(payload.clone());
            large
        })
        .collect();
    let group: Vec<&Command> = commands.iter().collect();
    assert!(group.len() <= LOG_MAX_GROUP);
    let replies = world
        .store
        .apply_group(&group)
        .expect("a group within the bound");
    for (sequence, reply) in (1..=MEMBERS).zip(&replies) {
        assert!(
            matches!(
                reply.reply(),
                StoreReply::Outcome(StoreOutcome::Committed(_))
            ),
            "member {sequence}: {:?}",
            reply.reply()
        );
    }
    let expected = world
        .store
        .snapshot()
        .expect("the state that was acknowledged");
    drop(world);

    let reopened = open_log(&path, StoreIncarnation::new(9), limits, None, true)
        .expect("a log the store wrote and acknowledged opens again");
    assert_eq!(reopened.snapshot().unwrap(), expected);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A message longer than a store reads back is refused, whatever the limits the
/// store was opened with, and the log stays readable. The broker cannot form
/// one: its own limit is under that of the stores.
#[test]
fn log_refuses_a_message_longer_than_it_reads_back() {
    for length in [STORED_PAYLOAD_BYTES + 1, 65 * 1024 * 1024] {
        let dir = temp_dir("large-message");
        let path = dir.join("store.sqlite");
        let limits = Limits {
            budget: Budget::of(128 * 1024 * 1024),
            max_payload_bytes: length,
            ..fixture_limits()
        };
        let mut world = World::with_limits(
            &|incarnation, lim| open_log(&path, incarnation, lim, None, false).expect("log"),
            limits,
        );
        let before = world.admission(1, 1, b"before", &[world.b]);
        assert!(world.store.apply(&before).committed_now());

        let announced = PayloadBytes::new(length as u64);
        let small = world.admission(2, 2, b"x", &[world.b]);
        let mut large = conformance::altered(&small, |admit| {
            admit.payload.length = announced;
            admit.costs.payload_bytes = announced;
        });
        large.payload = Some(SharedBytes::copy_from(&vec![0x5a_u8; length], length).unwrap());
        let refused = world.store.apply(&large);
        assert!(
            matches!(
                refused.reply(),
                StoreReply::Outcome(StoreOutcome::RejectedCertain(_))
            ),
            "{length}: {refused:?}"
        );
        let expected = world.store.snapshot().expect("the state after");
        assert_eq!(expected.publications.len(), 1, "{length}");
        drop(world);

        let reopened = open_log(&path, StoreIncarnation::new(9), limits, None, true)
            .expect("the log holds only frames the store reads back");
        assert_eq!(reopened.snapshot().unwrap(), expected);
        drop(reopened);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn log_recovers_from_torn_tail_and_refuses_midfile_corruption() {
    let dir = temp_dir("torn-tail");
    let path = dir.join("store.sqlite");
    let wal_path = dir.join("store.sqlite.mlog");
    let limits = fixture_limits();

    let mut world = World::with_limits(
        &|incarnation, lim| open_log(&path, incarnation, lim, None, false).expect("log"),
        limits,
    );
    let a1 = world.admission(1, 7, b"first", &[world.b]);
    let a2 = world.admission(2, 8, b"second", &[world.c]);
    assert!(world.store.apply(&a1).committed_now());
    assert!(world.store.apply(&a2).committed_now());
    let valid_len = world.store.wal_len();
    let expected = world.store.snapshot().expect("expected state");
    drop(world);

    // Case 1: Truncated partial frame at EOF (power loss mid-write).
    {
        let mut f = OpenOptions::new().write(true).open(&wal_path).unwrap();
        f.set_len(valid_len).unwrap();
        f.seek(SeekFrom::Start(valid_len)).unwrap();
        f.write_all(&[0, 0, 0, 80, 0, 1, 1, 0, 0, 0, 5]).unwrap();
        f.sync_all().unwrap();
    }
    {
        let recovered = open_log(&path, StoreIncarnation::new(9), limits, None, true)
            .expect("recover truncated tail");
        assert_eq!(recovered.snapshot().unwrap(), expected);
        assert_eq!(recovered.wal_len(), valid_len);
    }

    // Case 2: Complete-length final frame with corrupted CRC inside pre-allocated tail.
    {
        let mut f = OpenOptions::new().write(true).open(&wal_path).unwrap();
        f.seek(SeekFrom::Start(valid_len)).unwrap();
        // body_len = 6, body = [0,1, 9,9,9,9], bad crc = 0xdeadbeef
        f.write_all(&[0, 0, 0, 6, 0, 1, 9, 9, 9, 9, 0xde, 0xad, 0xbe, 0xef])
            .unwrap();
        // Pre-allocated zero bytes follow the torn frame.
        f.write_all(&[0u8; 4096]).unwrap();
        f.sync_all().unwrap();
    }
    {
        let recovered = open_log(&path, StoreIncarnation::new(9), limits, None, true)
            .expect("recover corrupt tail frame");
        assert_eq!(recovered.snapshot().unwrap(), expected);
        assert_eq!(recovered.wal_len(), valid_len);
    }

    // Case 3: Mid-file bit-flip corruption MUST fail closed with OpenError::Corrupt.
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&wal_path)
            .unwrap();
        // Flip a byte inside the very first committed frame body (offset 30).
        f.seek(SeekFrom::Start(30)).unwrap();
        let mut byte = [0u8; 1];
        f.read_exact(&mut byte).unwrap();
        byte[0] ^= 0xff;
        f.seek(SeekFrom::Start(30)).unwrap();
        f.write_all(&byte).unwrap();
        f.sync_all().unwrap();
    }
    let err = open_log(&path, StoreIncarnation::new(9), limits, None, true)
        .expect_err("mid-file corruption must fail closed");
    assert!(matches!(err, OpenError::Corrupt), "got {err:?}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn log_compacts_automatically_and_handles_stale_wal_and_schema15_policy() {
    let dir = temp_dir("compact-policy");
    let path = dir.join("secured.sqlite");
    let wal_path = dir.join("secured.sqlite.mlog");
    let limits = fixture_limits();

    let mut owners = BTreeMap::new();
    owners.insert(b"p1-producer".to_vec(), "alice".to_owned());
    owners.insert(b"p1-b".to_vec(), "bob".to_owned());
    owners.insert(b"p1-c".to_vec(), "carol".to_owned());
    let policy = StoragePolicy {
        fingerprint: [0x5a; 32],
        owners,
    };

    let mut world = World::with_limits(
        &|incarnation, lim| {
            let mut s = open_log(&path, incarnation, lim, Some(policy.clone()), false)
                .expect("secured log store");
            s.set_checkpoint_bytes(256);
            s
        },
        limits,
    );
    // The writes of the setup may have started rotations: completed first.
    world.store.compact().expect("the setup's checkpoint");
    let before = world.store.checkpoint_stats().rotations;
    let a1 = world.admission(1, 7, &[b'x'; 512], &[world.b]);
    assert!(world.store.apply(&a1).committed_now());
    // The write started the automatic checkpoint: its image is written off
    // the writer, then installed and `.mlog.next` promoted by a later
    // write, with no explicit checkpoint. No other rotation starts
    // meanwhile.
    assert_eq!(world.store.checkpoint_stats().rotations, before + 1);
    let r1 = world.store.snapshot().expect("snapshot").revision;
    world.store.set_checkpoint_bytes(1 << 40);
    let next_path = dir.join("secured.sqlite.mlog.next");
    let mut writes = 1u16;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while next_path.exists() {
        assert!(writes < 500, "the automatic checkpoint completes");
        // The image is installed by the first write after the worker
        // published it: the fixture admits only a few writes, so the test
        // waits for the worker rather than writing at a fixed pace.
        while world.store.image_in_progress() {
            assert!(std::time::Instant::now() < deadline, "the worker ends");
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        writes += 1;
        let more = world.admission(u64::from(writes), 7 + writes, b"y", &[world.b]);
        assert!(world.store.apply(&more).committed_now());
    }
    let promoted = std::fs::read(&wal_path).unwrap();
    assert_eq!(
        u16::from_be_bytes([promoted[6], promoted[7]]),
        0x0001,
        "the promoted log is unsealed"
    );
    assert_eq!(
        u64::from_be_bytes(promoted[16..24].try_into().unwrap()),
        r1,
        "the promoted log is based at the checkpoint of the rotation"
    );
    let stats = world.store.checkpoint_stats();
    assert_eq!(
        (stats.rotations, stats.failures),
        (before + 1, 0),
        "{stats:?}"
    );
    // The writes since are checkpointed too, leaving the log header-only.
    world.store.compact().expect("the explicit checkpoint");
    assert_eq!(world.store.wal_len(), HEADER);
    let expected = world.store.snapshot().expect("snapshot");
    let target_b = world.b;
    drop(world);

    // An open without the policy MUST be refused (Schema 15 on disk).
    assert!(matches!(
        open_log(&path, StoreIncarnation::new(99), limits, None, true),
        Err(OpenError::SchemaVersion(
            mqttiumd_store_sqlite::SECURE_SCHEMA_VERSION
        ))
    ));
    // The file alone holds the exact compacted state.
    let alone = dir.join("alone.sqlite");
    std::fs::copy(&path, &alone).unwrap();
    let secured = Some(policy.clone());
    let opened = open_log(&alone, StoreIncarnation::new(99), limits, secured, true).expect("open");
    assert_eq!(opened.snapshot().unwrap(), expected);
    drop(opened);

    // Simulate crash between checkpoint rename (rev = R > 0) and WAL rotation
    // (stale .mlog header still claiming base_revision = 0 with stale bytes).
    {
        let mut raw = std::fs::read(&wal_path).unwrap();
        raw[16..24].copy_from_slice(&0u64.to_be_bytes());
        // The log of the checkpoint before had a header of its own, whole.
        let check = crc32c_bitwise(&raw[..40]);
        raw[40..44].copy_from_slice(&check.to_be_bytes());
        raw.extend_from_slice(b"stale-pre-checkpoint-bytes");
        std::fs::write(&wal_path, &raw).unwrap();
    }
    let mut reopened = open_log(
        &path,
        StoreIncarnation::new(99),
        limits,
        Some(policy.clone()),
        true,
    )
    .expect("reopen discards stale wal");
    assert_eq!(reopened.wal_len(), HEADER);
    assert_eq!(reopened.snapshot().unwrap(), expected);

    // Add a route after recovery (uncompacted) and verify crash reopen preserves it.
    reopened.set_checkpoint_bytes(64 * 1024 * 1024);
    reopened
        .admin(AdminCommand::AddRoute {
            topic: b"factory/#".to_vec(),
            session: target_b,
            qos: Qos::AtLeastOnce,
        })
        .expect("admin add route");
    let updated = reopened.snapshot().unwrap();
    assert!(reopened.wal_len() > HEADER);
    drop(reopened);

    let final_reopened = open_log(&path, StoreIncarnation::new(99), limits, Some(policy), true)
        .expect("final reopen");
    assert_eq!(final_reopened.snapshot().unwrap(), updated);
    drop(final_reopened);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn claimed_publication_matches_the_reference_and_recovers_after_crash() {
    use mqttiumd_contract::command::{ClaimedPublication, FinishDelivery, InlineClaim};

    let dir = temp_dir("claimed-pub");
    let log_path = dir.join("log.sqlite");
    let limits = fixture_limits();

    let mut log_world = World::with_limits(
        &|incarnation, lim| {
            let mut s = open_log(&log_path, incarnation, lim, None, false).expect("log store");
            s.set_checkpoint_bytes(64 * 1024 * 1024);
            s
        },
        limits,
    );
    let mut reference = World::with_limits(&MemoryStore::create, limits);

    let make_claimed = |world: &World<LogStore>, seq: u64, in_pi: u16, out_pi: u16, body: &[u8]| {
        let base = world.admission(seq, in_pi, body, &[world.b]);
        let Recipe::AdmitPublication(admit) =
            Recipe::decode_canonical(&base.recipe.to_canonical_bytes(), 16, 64).unwrap()
        else {
            panic!("expected AdmitPublication");
        };
        Command {
            recipe: FrozenRecipe::freeze(Recipe::ClaimedPublication(ClaimedPublication {
                admission: admit,
                claim: InlineClaim {
                    target_index: 0,
                    packet_id: OutboundPacketId::new(out_pi).unwrap(),
                },
            }))
            .unwrap(),
            payload: base.payload,
            digest: None,
        }
    };

    let c1 = make_claimed(&log_world, 1, 7, 11, b"inline-one");
    let c_dup_pi = make_claimed(&log_world, 2, 8, 11, b"inline-dup-pi");
    let c2 = make_claimed(&log_world, 3, 9, 12, b"inline-two");
    let fin1 = Command {
        recipe: FrozenRecipe::freeze(Recipe::FinishDelivery(FinishDelivery {
            operation: operation_id(log_world.epoch, 4),
            delivery: DeliveryId {
                publication: publication_id(log_world.epoch, 1),
                index: 0,
            },
            target: log_world.b,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(11).unwrap(),
            claim: operation_id(log_world.epoch, 1),
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };

    let log_replies = log_world
        .store
        .apply_group(&[&c1, &c_dup_pi, &c2, &fin1])
        .expect("log group");
    let expected = [&c1, &c_dup_pi, &c2, &fin1].map(|command| reference.store.apply(command));
    assert_eq!(log_replies, expected);
    assert!(log_replies[0].committed_now());
    assert!(matches!(
        log_replies[1].reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(
            mqttiumd_contract::outcome::RejectReason::PreconditionFailed
        ))
    ));
    assert!(log_replies[2].committed_now());
    assert!(log_replies[3].committed_now());

    let expected = reference.store.snapshot().expect("reference snapshot");
    assert_eq!(log_world.store.snapshot().expect("log snapshot"), expected);
    // Delivery 1 was finished; delivery 3 remains claimed with packet_id 12 and claim = op 3.
    assert_eq!(expected.outbound.len(), 1);
    let rec = expected
        .outbound
        .get(&DeliveryId {
            publication: publication_id(log_world.epoch, 3),
            index: 0,
        })
        .expect("inline claim row present");
    assert_eq!(rec.packet_id, OutboundPacketId::new(12).unwrap());
    assert_eq!(rec.claim, operation_id(log_world.epoch, 3));

    // Uncompacted .mlog crash recovery must reconstruct exact outbound & account state!
    let target_b = log_world.b;
    let epoch = log_world.epoch;
    drop(log_world);
    let mut reopened = open_log(&log_path, StoreIncarnation::new(999), limits, None, true)
        .expect("reopen after crash");
    assert_eq!(reopened.snapshot().unwrap(), expected);

    // Finishing the recovered inline-claimed delivery after crash releases all slots cleanly.
    let fin2 = Command {
        recipe: FrozenRecipe::freeze(Recipe::FinishDelivery(FinishDelivery {
            operation: operation_id(epoch, 5),
            delivery: DeliveryId {
                publication: publication_id(epoch, 3),
                index: 0,
            },
            target: target_b,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(12).unwrap(),
            claim: operation_id(epoch, 3),
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };
    let r_log = reopened.apply(&fin2);
    let r_reference = reference.store.apply(&fin2);
    assert_eq!(r_log, r_reference);
    assert!(r_log.committed_now());
    assert_eq!(
        reopened.snapshot().unwrap(),
        reference.store.snapshot().unwrap()
    );
    assert!(reopened.snapshot().unwrap().outbound.is_empty());

    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The copies of a QoS 2 message have ended: it waits for its PUBREL without
/// its content. A log has no number for it, and its image gives new ones:
/// replayed after a crash, then read from its image, it holds what the
/// reference store does.
#[test]
fn a_message_that_lost_its_content_is_replayed_beside_the_next() {
    let dir = temp_dir("number-again");
    let path = dir.join("log.sqlite");
    let limits = fixture_limits();
    let mut log = World::with_limits(
        &|incarnation, limits| open_log(&path, incarnation, limits, None, false).expect("log"),
        limits,
    );
    let mut reference = World::with_limits(&MemoryStore::create, limits);
    let (epoch, target) = (log.epoch, log.b);
    let delivery = DeliveryId {
        publication: publication_id(epoch, 1),
        index: 0,
    };
    let packet_id = OutboundPacketId::new(11).unwrap();
    let ends = [
        Recipe::ClaimDelivery(ClaimDelivery {
            operation: operation_id(epoch, 2),
            delivery,
            target,
            target_revision: Revision::new(1),
            packet_id,
        }),
        Recipe::FinishDelivery(FinishDelivery {
            operation: operation_id(epoch, 3),
            delivery,
            target,
            target_revision: Revision::new(1),
            packet_id,
            claim: operation_id(epoch, 2),
        }),
    ]
    .map(|recipe| Command {
        recipe: FrozenRecipe::freeze(recipe).unwrap(),
        payload: None,
        digest: None,
    });
    let [claim, finish] = &ends;
    let first = log.admission(1, 7, b"first", &[target]);
    let next = log.admission(4, 8, b"next", &[target]);
    let release = log.release(5, 7, 1);
    for command in [&first, claim, finish, &next] {
        assert!(log.store.apply(command).committed_now());
        assert!(reference.store.apply(command).committed_now());
    }
    let expected = reference.store.snapshot().expect("state");
    assert_eq!(
        (expected.publications.len(), expected.payloads.len()),
        (2, 1)
    );
    let reopen = |store: LogStore| {
        drop(store);
        open_log(&path, StoreIncarnation::new(999), limits, None, true).expect("log")
    };
    let mut store = reopen(log.store);
    assert_eq!(store.snapshot().expect("state"), expected);
    store.compact().expect("the checkpoint is made");
    let mut store = reopen(store);
    assert_eq!(store.snapshot().expect("state"), expected);
    assert_eq!(store.apply(&release), reference.store.apply(&release));
    let store = reopen(store);
    assert_eq!(
        store.snapshot().expect("state"),
        reference.store.snapshot().expect("state")
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn multi_claimed_publication_matches_the_reference_and_recovers_after_crash() {
    use mqttiumd_contract::capacity::{BoundedVec, ExchangeSlots};
    use mqttiumd_contract::command::{
        ClaimDelivery, FinishDelivery, InlineClaim, MultiClaimedPublication,
    };

    let dir = temp_dir("multi-claimed-pub");
    let log_path = dir.join("log.sqlite");
    let mut limits = fixture_limits();
    limits.exchange_slots = ExchangeSlots::new(16);
    limits.references = Shares::of(16);

    let mut log_world = World::with_limits(
        &|incarnation, lim| {
            let mut s = open_log(&log_path, incarnation, lim, None, false).expect("log store");
            s.set_checkpoint_bytes(64 * 1024 * 1024);
            s
        },
        limits,
    );
    let mut reference = World::with_limits(&MemoryStore::create, limits);
    // Open two extra active subscriber sessions (c and d) on both stores so we test 1:3 fan-out
    // with partial claiming (claim b and d inline, leave c unclaimed as an ordinary obligation).
    let open_pair = |log_w: &mut World<LogStore>, other: &mut World<MemoryStore>, name: &[u8]| {
        let cmd = AdminCommand::CreateSession {
            client_id: name.to_vec(),
        };
        let mqttiumd_store_api::AdminDone::SessionCreated { session: s_log, .. } =
            log_w.store.admin(cmd.clone()).expect("open log")
        else {
            panic!("expected SessionCreated");
        };
        let mqttiumd_store_api::AdminDone::SessionCreated {
            session: s_other, ..
        } = other.store.admin(cmd).expect("open reference")
        else {
            panic!("expected SessionCreated");
        };
        assert_eq!(s_log, s_other);
        s_log
    };
    let sub_c = open_pair(&mut log_world, &mut reference, b"sub-c");
    let sub_d = open_pair(&mut log_world, &mut reference, b"sub-d");

    let make_multi =
        |world: &World<LogStore>, seq: u64, in_pi: u16, claims: &[(u16, u16)], body: &[u8]| {
            let base = world.admission(seq, in_pi, body, &[world.b, sub_c, sub_d]);
            let Recipe::AdmitPublication(admit) =
                Recipe::decode_canonical(&base.recipe.to_canonical_bytes(), 16, 64).unwrap()
            else {
                panic!("expected AdmitPublication");
            };
            let mut vec = BoundedVec::with_capacity(claims.len()).unwrap();
            for &(target_index, pi) in claims {
                vec.try_push(InlineClaim {
                    target_index,
                    packet_id: OutboundPacketId::new(pi).unwrap(),
                })
                .unwrap();
            }
            Command {
                recipe: FrozenRecipe::freeze(Recipe::MultiClaimedPublication(
                    MultiClaimedPublication {
                        admission: admit,
                        claims: vec,
                    },
                ))
                .unwrap(),
                payload: base.payload,
                digest: None,
            }
        };

    // 1) Partial multi-claim: targets 0 (b, pi=11) and 2 (d, pi=21) claimed inline; target 1 (c) unclaimed.
    let m1 = make_multi(&log_world, 1, 7, &[(0, 11), (2, 21)], b"fanout-partial");
    // 2) Full multi-claim colliding on target 2's packet_id 21 MUST be refused atomically (no partial insert for target 0/1!).
    let m_dup = make_multi(
        &log_world,
        2,
        8,
        &[(0, 12), (1, 31), (2, 21)],
        b"fanout-dup-pi",
    );
    // 3) Full multi-claim on all 3 targets succeeds atomically.
    let m2 = make_multi(
        &log_world,
        3,
        9,
        &[(0, 12), (1, 31), (2, 22)],
        b"fanout-full",
    );
    // 4) Finish target 0 of m1 using claim = op 1.
    let fin_b = Command {
        recipe: FrozenRecipe::freeze(Recipe::FinishDelivery(FinishDelivery {
            operation: operation_id(log_world.epoch, 4),
            delivery: DeliveryId {
                publication: publication_id(log_world.epoch, 1),
                index: 0,
            },
            target: log_world.b,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(11).unwrap(),
            claim: operation_id(log_world.epoch, 1),
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };

    let log_replies = log_world
        .store
        .apply_group(&[&m1, &m_dup, &m2, &fin_b])
        .expect("log group");
    let expected = [&m1, &m_dup, &m2, &fin_b].map(|command| reference.store.apply(command));
    assert_eq!(log_replies, expected);
    assert!(log_replies[0].committed_now());
    assert!(matches!(
        log_replies[1].reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(
            mqttiumd_contract::outcome::RejectReason::PreconditionFailed
        ))
    ));
    assert!(log_replies[2].committed_now());
    assert!(log_replies[3].committed_now());

    let expected = reference.store.snapshot().expect("reference snapshot");
    assert_eq!(log_world.store.snapshot().expect("log snapshot"), expected);
    // 1 remaining outbound from m1 (sub_d) + 3 from m2 (b, c, d) = 4 outbound rows;
    // m1's sub_c remains an unclaimed obligation.
    assert_eq!(expected.outbound.len(), 4);
    assert_eq!(expected.obligations.len(), 5);
    assert_eq!(
        expected.outbound[&DeliveryId {
            publication: publication_id(log_world.epoch, 1),
            index: 2,
        }]
            .claim,
        operation_id(log_world.epoch, 1)
    );

    // Crash and recover from uncompacted .mlog!
    let epoch = log_world.epoch;
    drop(log_world);
    let mut reopened = open_log(&log_path, StoreIncarnation::new(999), limits, None, true)
        .expect("reopen after crash");
    assert_eq!(reopened.snapshot().unwrap(), expected);

    // Claim the unclaimed m1 target (sub_c, index 1) and finish m1's sub_d (index 2).
    let claim_c = Command {
        recipe: FrozenRecipe::freeze(Recipe::ClaimDelivery(ClaimDelivery {
            operation: operation_id(epoch, 5),
            delivery: DeliveryId {
                publication: publication_id(epoch, 1),
                index: 1,
            },
            target: sub_c,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(32).unwrap(),
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };
    let fin_d = Command {
        recipe: FrozenRecipe::freeze(Recipe::FinishDelivery(FinishDelivery {
            operation: operation_id(epoch, 6),
            delivery: DeliveryId {
                publication: publication_id(epoch, 1),
                index: 2,
            },
            target: sub_d,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(21).unwrap(),
            claim: operation_id(epoch, 1),
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };
    for cmd in [&claim_c, &fin_d] {
        let r_log = reopened.apply(cmd);
        let r_reference = reference.store.apply(cmd);
        assert_eq!(r_log, r_reference);
        assert!(r_log.committed_now());
    }
    assert_eq!(
        reopened.snapshot().unwrap(),
        reference.store.snapshot().unwrap()
    );
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn failed_wal_replacement_suspends_durable_writes_until_repaired() {
    let dir = temp_dir("wal-replace-fail");
    let path = dir.join("broker.sqlite");
    let wal_path = dir.join("broker.sqlite.mlog");
    let limits = fixture_limits();

    let mut world = World::with_limits(
        &|incarnation, lim| open_log(&path, incarnation, lim, None, false).expect("log store"),
        limits,
    );
    let a1 = world.admission(1, 7, b"before-compact", &[world.b]);
    assert!(world.store.apply(&a1).committed_now());
    let snapshot_before = world.store.snapshot().expect("snapshot before");

    // Replace the WAL path with a directory so `save_state_atomic(&path)`
    // advances the SQLite checkpoint on disk while `write_fresh_wal_atomic`
    // fails at rename (EISDIR).
    std::fs::remove_file(&wal_path).expect("remove old wal");
    std::fs::create_dir(&wal_path).expect("block wal path with directory");
    assert!(
        world.store.compact().is_err(),
        "compact must report WAL replacement failure"
    );

    // Subsequent durable writes MUST fail closed rather than confirming onto
    // the stale/unlinked WAL file descriptor and vanishing on restart.
    let a2 = world.admission(2, 8, b"must-not-confirm-desynced", &[world.b]);
    let blocked = world.store.apply(&a2);
    assert_eq!(
        blocked.reply(),
        StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
        "desynced WAL must suspend durable confirmations"
    );
    assert!(!blocked.committed_now() && !blocked.wrote());
    assert_eq!(world.store.snapshot().expect("unchanged"), snapshot_before);

    // Once the WAL path is restored, a fresh compaction recovers durability.
    std::fs::remove_dir(&wal_path).expect("remove blocking directory");
    world
        .store
        .compact()
        .expect("compaction succeeds after WAL path restored");
    let resumed = world.store.apply(&a2);
    assert!(resumed.committed_now());
    let expected = world.store.snapshot().expect("snapshot after resume");
    drop(world);

    let reopened = open_log(&path, StoreIncarnation::new(1), limits, None, true)
        .expect("reopen after repaired compaction");
    assert_eq!(reopened.snapshot().expect("recovered"), expected);

    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A store with two committed admissions, closed: its paths, its limits, the
/// length of its log and the state it must give back.
struct ClosedLog {
    dir: PathBuf,
    path: PathBuf,
    wal_path: PathBuf,
    limits: Limits,
    valid_len: u64,
    expected: mqttiumd_store_api::DurableState,
    /// A third admission, not applied.
    third: Command,
}

fn closed_log(name: &str) -> ClosedLog {
    let dir = temp_dir(name);
    let path = dir.join("store.sqlite");
    let wal_path = dir.join("store.sqlite.mlog");
    let limits = fixture_limits();
    let mut world = World::with_limits(
        &|incarnation, lim| open_log(&path, incarnation, lim, None, false).expect("log"),
        limits,
    );
    assert!(
        world
            .store
            .apply(&world.admission(1, 7, b"first", &[world.b]))
            .committed_now()
    );
    assert!(
        world
            .store
            .apply(&world.admission(2, 8, b"second", &[world.c]))
            .committed_now()
    );
    let valid_len = world.store.wal_len();
    let expected = world.store.snapshot().expect("expected state");
    let third = world.admission(3, 9, b"third", &[world.b]);
    drop(world);
    ClosedLog {
        dir,
        path,
        wal_path,
        limits,
        valid_len,
        expected,
        third,
    }
}

/// Leaves, after the last committed frame, zeros and then `residue` at
/// `residue_at`: what a frame cut by a power loss leaves when the sectors
/// written last reached the medium and earlier ones did not.
fn leave_residue(log: &ClosedLog, residue_at: u64, residue: &[u8]) {
    let mut file = OpenOptions::new().write(true).open(&log.wal_path).unwrap();
    file.set_len(log.valid_len).unwrap();
    file.seek(SeekFrom::Start(residue_at)).unwrap();
    file.write_all(residue).unwrap();
    file.write_all(&[0u8; 4096]).unwrap();
    file.sync_all().unwrap();
}

const SECTOR: u64 = 512;
/// The header of a `.mlog`, with its footer secret and its check.
const HEADER: u64 = 44;
/// The footer of a frame: `[body_crc][body_len][tag: 12][b"MLGE"]`.
const FOOTER: u64 = 24;
const FRAME_LIMIT: u64 = 64 * 1024 * 1024;

/// A frame is written over several sectors and a power loss keeps any of
/// them. When the first is lost the log shows, after its last committed
/// frame, zeros up to a sector boundary and then the rest of the frame. No
/// answer was given for that frame: the log opens and the residue is cut.
#[test]
fn log_recovers_from_a_torn_frame_whose_first_sector_was_lost() {
    let log = closed_log("torn-headless");
    let next_sector = (log.valid_len / SECTOR + 1) * SECTOR;
    leave_residue(&log, next_sector, &[0xa5; 3000]);

    let recovered = open_log(&log.path, StoreIncarnation::new(9), log.limits, None, true)
        .expect("a log cut by a power loss opens");
    assert_eq!(recovered.snapshot().unwrap(), log.expected);
    assert_eq!(recovered.wal_len(), log.valid_len);
    drop(recovered);
    assert_eq!(
        std::fs::metadata(&log.wal_path).unwrap().len(),
        log.valid_len,
        "the residue is cut"
    );
    let _ = std::fs::remove_dir_all(&log.dir);
}

/// A power loss may keep any sectors of the last frame, wherever it begins, its
/// length on two of them included. Nobody had an answer for it: the log opens
/// with all that comes before. With one more frame behind, the same bytes are
/// damage, and the log is refused as it is.
#[test]
fn log_opens_whatever_sectors_a_power_loss_keeps_of_the_last_frame() {
    let limits = Limits {
        budget: Budget::of(1024 * 1024),
        references: Shares::of(64),
        exchange_slots: ExchangeSlots::new(64),
        receipt_slots: ReceiptLimit::of(128),
        max_topic_bytes: 1024,
        max_payload_bytes: 128 * 1024,
        ..fixture_limits()
    };
    let route = |world: &mut World<LogStore>, length: u64, first: u8| {
        let mut topic = vec![b't'; length as usize];
        topic[0] = first;
        let before = world.store.wal_len();
        let (session, qos) = (world.b, Qos::AtLeastOnce);
        let route = AdminCommand::AddRoute {
            topic,
            session,
            qos,
        };
        world.store.admin(route).expect("a route");
        world.store.wal_len() - before
    };
    for at in 508..=SECTOR {
        for length in [100, 300, 700, 1_000, 66_000] {
            let dir = temp_dir("cut-last-frame");
            let path = dir.join("store.sqlite");
            let wal_path = dir.join("store.sqlite.mlog");
            let mut world = World::with_limits(
                &|incarnation, lim| open_log(&path, incarnation, lim, None, false).expect("log"),
                limits,
            );
            // The frame before ends at `at` in its sector.
            let around = route(&mut world, 10, b'a') - 10;
            let missing = (at + 2 * SECTOR - (world.store.wal_len() + around) % SECTOR) % SECTOR;
            route(
                &mut world,
                if missing == 0 { SECTOR } else { missing },
                b'b',
            );
            let pos = world.store.wal_len();
            assert_eq!(pos % SECTOR, at % SECTOR);
            let before = world.store.snapshot().unwrap();
            world.route_revision = before.route_revision;
            if length < 1024 {
                route(&mut world, length, b'c');
            } else {
                let long = world.admission(1, 7, &vec![0xa5; length as usize], &[world.b]);
                assert!(world.store.apply(&long).committed_now());
            }
            let end = world.store.wal_len();
            let whole = world.store.snapshot().unwrap();
            route(&mut world, 10, b'd');
            drop(world);

            let log = std::fs::read(&wal_path).unwrap();
            let (from, to) = (pos as usize, end as usize);
            for (lost, image) in power_cuts(pos, &log[from..to]).enumerate() {
                let what = format!("{length} bytes at {at}, lost {lost:b}");
                let open = |bytes: &[u8]| {
                    std::fs::write(&wal_path, bytes).unwrap();
                    open_log(&path, StoreIncarnation::new(9), limits, None, true)
                };
                let is_whole = image == log[from..to];
                let last = [&log[..from], &image, &vec![0; log.len() - to]].concat();
                let store = open(&last).unwrap_or_else(|error| panic!("{what}: {error:?}"));
                let expected = if is_whole { &whole } else { &before };
                assert_eq!(&store.snapshot().unwrap(), expected, "{what}");
                drop(store);
                if !is_whole {
                    let followed = [&log[..from], &image, &log[to..]].concat();
                    let error = open(&followed).expect_err(&what);
                    assert!(matches!(error, OpenError::Corrupt), "{what}: {error:?}");
                    assert_eq!(std::fs::read(&wal_path).unwrap(), followed, "{what}");
                }
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

/// What a single frame cannot have left is not a torn tail. A zero length
/// followed by bytes in the same sector is damage inside a sector, and bytes
/// farther than one frame may reach belong to frames that were committed:
/// both are refused.
#[test]
fn log_refuses_a_zero_length_that_no_torn_frame_explains() {
    let log = closed_log("zero-length-damage");
    assert!(
        (log.valid_len / SECTOR + 1) * SECTOR - log.valid_len > 5,
        "the fixture leaves room in the sector of the next frame"
    );
    leave_residue(&log, log.valid_len + 4, &[0xa5]);
    let err = open_log(&log.path, StoreIncarnation::new(9), log.limits, None, true)
        .expect_err("damage inside the first sector");
    assert!(matches!(err, OpenError::Corrupt), "got {err:?}");

    leave_residue(&log, log.valid_len + 8 + FRAME_LIMIT + SECTOR, &[0xa5]);
    let err = open_log(&log.path, StoreIncarnation::new(9), log.limits, None, true)
        .expect_err("bytes beyond the reach of one frame");
    assert!(matches!(err, OpenError::Corrupt), "got {err:?}");
    let _ = std::fs::remove_dir_all(&log.dir);
}

/// A committed frame whose first sector reads as zeros, followed by another
/// committed frame well within the reach of one frame (64 MiB), MUST fail
/// closed with `OpenError::Corrupt` rather than being truncated as a torn
/// tail (closing the open condition of ADR 0055).
#[test]
fn log_refuses_a_zeroed_first_sector_when_a_committed_frame_follows_within_one_frame() {
    let dir = temp_dir("zeroed-first-sector-followed");
    let path = dir.join("store.sqlite");
    let wal_path = dir.join("store.sqlite.mlog");
    let limits = fixture_limits();

    // Case A: Frame 2 spans across a 512-byte sector boundary, followed by
    // committed Frame 3 completely past that sector.
    {
        let mut world = World::with_limits(
            &|incarnation, lim| open_log(&path, incarnation, lim, None, false).expect("log"),
            limits,
        );
        assert!(
            world
                .store
                .apply(&world.admission(1, 1, b"anchor", &[world.b]))
                .committed_now()
        );
        let pos2 = world.store.wal_len();
        assert!(
            world
                .store
                .apply(&world.admission(2, 2, &[0x42; 700], &[world.b]))
                .committed_now()
        );
        assert!(
            world
                .store
                .apply(&world.admission(3, 3, b"later-committed", &[world.c]))
                .committed_now()
        );
        drop(world);

        let sector_end = (pos2 / SECTOR + 1) * SECTOR;
        let mut f = OpenOptions::new().write(true).open(&wal_path).unwrap();
        f.seek(SeekFrom::Start(pos2)).unwrap();
        f.write_all(&vec![0u8; (sector_end - pos2) as usize])
            .unwrap();
        f.sync_all().unwrap();

        let err = open_log(&path, StoreIncarnation::new(9), limits, None, true)
            .expect_err("committed frame following zeroed first sector must fail closed");
        assert!(matches!(err, OpenError::Corrupt), "got {err:?}");
    }
    let _ = std::fs::remove_dir_all(&dir);

    // Case B: Frame 2 and Frame 3's header BOTH lie inside the zeroed sector,
    // leaving only Frame 3's tail + backward-readable footer in the next sector.
    let dir2 = temp_dir("zeroed-shared-sector-followed");
    let path2 = dir2.join("store.sqlite");
    let wal_path2 = dir2.join("store.sqlite.mlog");
    let wide_limits = Limits {
        budget: Budget::of(64 * 1024),
        references: Shares::of(32),
        exchange_slots: mqttiumd_contract::capacity::ExchangeSlots::new(32),
        receipt_slots: ReceiptLimit::of(64),
        ..limits
    };
    {
        let mut world = World::with_limits(
            &|incarnation, lim| open_log(&path2, incarnation, lim, None, false).expect("log"),
            wide_limits,
        );
        // Advance until `pos2` falls near the beginning of a 512-byte sector so
        // Frame 2 (small) fits completely inside that sector and Frame 3 starts
        // in the same sector before crossing into the next sector.
        let mut seq = 1u64;
        while world.store.wal_len() % SECTOR > 160 {
            let cmd = world.admission(seq, u16::try_from(seq).unwrap(), &[0x11; 32], &[world.b]);
            let applied = world.store.apply(&cmd);
            assert!(applied.committed_now(), "seq={seq}: {applied:?}");
            seq += 1;
        }
        let pos2 = world.store.wal_len();
        let sector_end = (pos2 / SECTOR + 1) * SECTOR;
        // Frame 2 stays completely inside this sector.
        let f2 = world.admission(seq, u16::try_from(seq).unwrap(), b"small-f2", &[world.b]);
        assert!(world.store.apply(&f2).committed_now());
        seq += 1;
        let pos3 = world.store.wal_len();
        assert!(
            pos3 < sector_end,
            "expected Frame 3 to start inside the same sector ({pos3} < {sector_end}; pos2={pos2})"
        );
        // Frame 3 crosses into the next sector so its tail + footer survive.
        let f3 = world.admission(seq, u16::try_from(seq).unwrap(), &[0x33; 600], &[world.c]);
        assert!(world.store.apply(&f3).committed_now());
        assert!(world.store.wal_len() > sector_end + 32);
        drop(world);

        let mut f = OpenOptions::new().write(true).open(&wal_path2).unwrap();
        f.seek(SeekFrom::Start(pos2)).unwrap();
        f.write_all(&vec![0u8; (sector_end - pos2) as usize])
            .unwrap();
        f.sync_all().unwrap();

        let err = open_log(&path2, StoreIncarnation::new(9), wide_limits, None, true)
            .expect_err("shared zeroed sector wiping Frame 2 and Frame 3 header must fail closed");
        assert!(matches!(err, OpenError::Corrupt), "got {err:?}");
    }
    let _ = std::fs::remove_dir_all(&dir2);

    // Case B2: Frame 3 ends exactly 19 bytes past the zeroed sector boundary, so
    // the high byte of its trailer `body_len` (0x00 for a small frame) lies inside
    // the zeroed sector while the remaining 19 footer bytes (the low bytes of
    // `body_len`, the 12-byte tag and the magic) survive past it.
    let dir2b = temp_dir("zeroed-sector-straddling-footer");
    let path2b = dir2b.join("store.sqlite");
    let wal_path2b = dir2b.join("store.sqlite.mlog");
    {
        let mut world = World::with_limits(
            &|incarnation, lim| open_log(&path2b, incarnation, lim, None, false).expect("log"),
            wide_limits,
        );
        // Write one anchor admission so we have a committed prefix, then align
        // `pos2` with room in the same sector for Frame 2 and Frame 3's prefix.
        let mut seq = 1u64;
        while SECTOR - (world.store.wal_len() % SECTOR) < 120 {
            let cmd = world.admission(seq, u16::try_from(seq).unwrap(), &[0x11; 32], &[world.b]);
            assert!(world.store.apply(&cmd).committed_now());
            seq += 1;
        }
        let pos2 = world.store.wal_len();
        let sector_end = (pos2 / SECTOR + 1) * SECTOR;

        // Frame 2: small committed AdminCommand::AddRoute completely inside this sector.
        let topic2 = b"a1/f2".to_vec();
        world
            .store
            .admin(AdminCommand::AddRoute {
                topic: topic2.clone(),
                session: world.b,
                qos: Qos::AtLeastOnce,
            })
            .expect("frame 2 add route");
        let pos3 = world.store.wal_len();
        let route_base_frame_len = (pos3 - pos2) - topic2.len() as u64;
        assert!(
            pos3 < sector_end,
            "expected Frame 3 to start inside the same sector ({pos3} < {sector_end}; pos2={pos2})"
        );

        // Frame 3: AdminCommand::AddRoute sized so it ends at `sector_end + 19`.
        let target_end = sector_end + 19;
        let f3_total = target_end - pos3;
        assert!(
            f3_total > route_base_frame_len,
            "Frame 3 needs room for header+footer+topic ({f3_total} >= {})",
            route_base_frame_len + 1
        );
        let f3_topic_len = usize::try_from(f3_total - route_base_frame_len).unwrap();
        let mut topic3 = vec![b't'; f3_topic_len];
        topic3[0] = b'z';
        world
            .store
            .admin(AdminCommand::AddRoute {
                topic: topic3,
                session: world.c,
                qos: Qos::AtLeastOnce,
            })
            .expect("frame 3 add route");
        assert_eq!(
            world.store.wal_len(),
            sector_end + 19,
            "Frame 3 must end exactly 19 bytes into the next sector"
        );
        drop(world);

        let mut f = OpenOptions::new().write(true).open(&wal_path2b).unwrap();
        f.seek(SeekFrom::Start(pos2)).unwrap();
        f.write_all(&vec![0u8; (sector_end - pos2) as usize])
            .unwrap();
        f.sync_all().unwrap();
        drop(f);

        let wal_before = std::fs::read(&wal_path2b).unwrap();
        let err = open_log(&path2b, StoreIncarnation::new(9), wide_limits, None, true)
            .expect_err("straddling footer ending 19 bytes past zeroed sector must fail closed");
        assert!(matches!(err, OpenError::Corrupt), "got {err:?}");
        let wal_after = std::fs::read(&wal_path2b).unwrap();
        assert_eq!(
            wal_after, wal_before,
            "WAL must be preserved byte-for-byte on Corrupt refusal"
        );
    }
    let _ = std::fs::remove_dir_all(&dir2b);

    // Case C: A single multi-sector tail frame whose first sector was lost
    // STILL recovers cleanly even when its valid footer reached disk (because
    // its footer's computed start equals `pos`).
    let dir3 = temp_dir("single-torn-first-sector");
    let path3 = dir3.join("store.sqlite");
    let wal_path3 = dir3.join("store.sqlite.mlog");
    {
        let mut world = World::with_limits(
            &|incarnation, lim| open_log(&path3, incarnation, lim, None, false).expect("log"),
            limits,
        );
        assert!(
            world
                .store
                .apply(&world.admission(1, 1, b"anchor", &[world.b]))
                .committed_now()
        );
        let pos2 = world.store.wal_len();
        let expected = world.store.snapshot().expect("anchor state");
        // Write a real multi-sector frame at `pos2`, then zero its first
        // sector while keeping its later sectors including its footer.
        assert!(
            world
                .store
                .apply(&world.admission(2, 2, &[0x77; 900], &[world.b]))
                .committed_now()
        );
        drop(world);

        let sector_end = (pos2 / SECTOR + 1) * SECTOR;
        let mut f = OpenOptions::new().write(true).open(&wal_path3).unwrap();
        f.seek(SeekFrom::Start(pos2)).unwrap();
        f.write_all(&vec![0u8; (sector_end - pos2) as usize])
            .unwrap();
        f.sync_all().unwrap();

        let recovered = open_log(&path3, StoreIncarnation::new(9), limits, None, true)
            .expect("single torn tail frame with lost first sector still recovers");
        assert_eq!(recovered.snapshot().unwrap(), expected);
        assert_eq!(recovered.wal_len(), pos2);
    }
    let _ = std::fs::remove_dir_all(&dir3);
}

/// A damaged non-zero `body_len` on an earlier committed frame MUST NOT bypass
/// the backward footer witness and truncate an intact subsequent committed
/// frame.
#[test]
fn log_refuses_a_damaged_nonzero_length_when_a_committed_frame_follows() {
    let dir = temp_dir("damaged-nonzero-len");
    let path = dir.join("store.sqlite");
    let wal_path = dir.join("store.sqlite.mlog");
    let limits = fixture_limits();

    let mut world = World::with_limits(
        &|incarnation, lim| open_log(&path, incarnation, lim, None, false).expect("log"),
        limits,
    );
    let pos1 = world.store.wal_len();
    assert!(
        world
            .store
            .apply(&world.admission(1, 1, b"first-committed", &[world.b]))
            .committed_now()
    );
    assert!(
        world
            .store
            .apply(&world.admission(2, 2, b"second-committed", &[world.c]))
            .committed_now()
    );
    let end2 = world.store.wal_len();
    drop(world);

    let orig_wal = std::fs::read(&wal_path).unwrap();
    let file_len = orig_wal.len() as u64;
    assert!(
        file_len > end2 + 256,
        "fixture should have pre-allocated zero tail ({file_len} > {end2})"
    );

    // Subcase 1: damaged in-range length puts apparent frame end past Frame 2
    // inside the zero-filled pre-allocation (CRC mismatch + zeros past apparent end).
    {
        let mut damaged = orig_wal.clone();
        let overshoot_len = u32::try_from((end2 - pos1) + 64).unwrap();
        damaged[pos1 as usize..pos1 as usize + 4].copy_from_slice(&overshoot_len.to_be_bytes());
        std::fs::write(&wal_path, &damaged).unwrap();

        let err = open_log(&path, StoreIncarnation::new(9), limits, None, true)
            .expect_err("damaged length overshooting second committed frame must fail closed");
        assert!(matches!(err, OpenError::Corrupt), "got {err:?}");
        assert_eq!(
            std::fs::read(&wal_path).unwrap(),
            damaged,
            "WAL must remain unchanged byte-for-byte (overshoot)"
        );
    }

    // Subcase 2: damaged in-range length exceeds remaining file length.
    {
        let mut damaged = orig_wal.clone();
        let past_eof_len = u32::try_from(file_len + 64).unwrap();
        damaged[pos1 as usize..pos1 as usize + 4].copy_from_slice(&past_eof_len.to_be_bytes());
        std::fs::write(&wal_path, &damaged).unwrap();

        let err = open_log(&path, StoreIncarnation::new(9), limits, None, true)
            .expect_err("damaged length past EOF hiding second committed frame must fail closed");
        assert!(matches!(err, OpenError::Corrupt), "got {err:?}");
        assert_eq!(
            std::fs::read(&wal_path).unwrap(),
            damaged,
            "WAL must remain unchanged byte-for-byte (past EOF)"
        );
    }

    // Subcase 3: damaged out-of-range length when remaining <= 4096.
    {
        let mut damaged = orig_wal[..end2 as usize].to_vec();
        assert!(end2 - pos1 <= 4096);
        damaged[pos1 as usize..pos1 as usize + 4].copy_from_slice(&u32::MAX.to_be_bytes());
        std::fs::write(&wal_path, &damaged).unwrap();

        let err = open_log(&path, StoreIncarnation::new(9), limits, None, true)
            .expect_err("out-of-range damaged length hiding second frame must fail closed");
        assert!(matches!(err, OpenError::Corrupt), "got {err:?}");
        assert_eq!(
            std::fs::read(&wal_path).unwrap(),
            damaged,
            "WAL must remain unchanged byte-for-byte (out-of-range)"
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

/// A log of another version is refused by its version before anything is
/// changed, whether the checkpoint already holds what it says or not: the
/// short header of version 1, alone or before a frame, and headers of the
/// size of this one.
#[test]
fn a_log_of_another_version_is_refused_and_left_as_it_is() {
    let log = closed_log("other-version");
    let mut store =
        open_log(&log.path, StoreIncarnation::new(9), log.limits, None, true).expect("log");
    store.compact().expect("compact to checkpoint");
    let revision = store.snapshot().expect("checkpoint state").revision;
    drop(store);
    let ours = std::fs::read(&log.wal_path).unwrap();
    assert_eq!(ours.len() as u64, HEADER);
    let checkpoint = std::fs::read(&log.path).unwrap();
    let whole = |version: u16| {
        let mut header = ours.clone();
        header[4..6].copy_from_slice(&version.to_be_bytes());
        header
    };
    let mut short = whole(1);
    short.truncate(24);
    short[6..8].copy_from_slice(&0u16.to_be_bytes());
    let mut with_a_frame = short.clone();
    with_a_frame.extend_from_slice(&[0, 0, 0, 12, 1, 2, 3, 4, 5, 6, 7, 8]);
    let short = [(1, short), (1, with_a_frame)];
    for (version, header) in short.into_iter().chain([2, 3, 5].map(|v| (v, whole(v)))) {
        for base in [revision, revision - 1] {
            let mut other = header.clone();
            other[16..24].copy_from_slice(&base.to_be_bytes());
            if other.len() == ours.len() {
                let check = crc32c_bitwise(&other[..40]);
                other[40..].copy_from_slice(&check.to_be_bytes());
            }
            std::fs::write(&log.wal_path, &other).unwrap();
            let refused = open_log(&log.path, StoreIncarnation::new(9), log.limits, None, true)
                .expect_err("another version");
            assert!(
                matches!(refused, OpenError::UnsupportedLogFormat(v) if v == version),
                "{refused:?}"
            );
            assert_eq!(std::fs::read(&log.wal_path).unwrap(), other);
            assert_eq!(std::fs::read(&log.path).unwrap(), checkpoint);
        }
    }
    let _ = std::fs::remove_dir_all(&log.dir);
}

/// Review R3: if the last committed frame's leading nonzero `body_len` is
/// damaged to `L' != L` while its own self-authenticating footer for
/// `(pos, L)` is intact, recovery MUST fail closed with `OpenError::Corrupt`
/// and leave WAL bytes untouched (all three length-damage branches), while a
/// single torn tail whose first sector is zeroed (Case C) still truncates.
#[test]
fn log_refuses_last_frame_whose_nonzero_header_contradicts_its_own_footer() {
    let dir = temp_dir("last-frame-header-footer-mismatch");
    let path = dir.join("store.sqlite");
    let wal_path = dir.join("store.sqlite.mlog");
    let limits = fixture_limits();

    let mut world = World::with_limits(
        &|incarnation, lim| open_log(&path, incarnation, lim, None, false).expect("log"),
        limits,
    );
    assert!(
        world
            .store
            .apply(&world.admission(1, 1, b"first-committed", &[world.b]))
            .committed_now()
    );
    let pos2 = world.store.wal_len();
    assert!(
        world
            .store
            .apply(&world.admission(2, 2, b"second-last-committed", &[world.c]))
            .committed_now()
    );
    let end2 = world.store.wal_len();
    drop(world);

    let orig_wal = std::fs::read(&wal_path).unwrap();
    let file_len = orig_wal.len() as u64;
    let real_len2 = u32::from_be_bytes([
        orig_wal[pos2 as usize],
        orig_wal[pos2 as usize + 1],
        orig_wal[pos2 as usize + 2],
        orig_wal[pos2 as usize + 3],
    ]);

    // Subcase 1: damaged in-range length overshoots into pre-allocated zero tail.
    {
        let mut damaged = orig_wal.clone();
        let overshoot_len = real_len2 + 64;
        damaged[pos2 as usize..pos2 as usize + 4].copy_from_slice(&overshoot_len.to_be_bytes());
        std::fs::write(&wal_path, &damaged).unwrap();

        let err = open_log(&path, StoreIncarnation::new(9), limits, None, true).expect_err(
            "last frame header contradicting its own footer (overshoot) must fail closed",
        );
        assert!(matches!(err, OpenError::Corrupt), "got {err:?}");
        assert_eq!(std::fs::read(&wal_path).unwrap(), damaged);
    }

    // Subcase 2: damaged in-range length exceeds remaining file length.
    {
        let mut damaged = orig_wal.clone();
        let past_eof_len = u32::try_from(file_len + 64).unwrap();
        damaged[pos2 as usize..pos2 as usize + 4].copy_from_slice(&past_eof_len.to_be_bytes());
        std::fs::write(&wal_path, &damaged).unwrap();

        let err = open_log(&path, StoreIncarnation::new(9), limits, None, true).expect_err(
            "last frame header contradicting its own footer (past EOF) must fail closed",
        );
        assert!(matches!(err, OpenError::Corrupt), "got {err:?}");
        assert_eq!(std::fs::read(&wal_path).unwrap(), damaged);
    }

    // Subcase 3: damaged out-of-range length when remaining <= 4096.
    {
        let mut damaged = orig_wal[..end2 as usize].to_vec();
        assert!(end2 - pos2 <= 4096);
        damaged[pos2 as usize..pos2 as usize + 4].copy_from_slice(&u32::MAX.to_be_bytes());
        std::fs::write(&wal_path, &damaged).unwrap();

        let err = open_log(&path, StoreIncarnation::new(9), limits, None, true).expect_err(
            "last frame header contradicting its own footer (out-of-range) must fail closed",
        );
        assert!(matches!(err, OpenError::Corrupt), "got {err:?}");
        assert_eq!(std::fs::read(&wal_path).unwrap(), damaged);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

/// Review R4: parametrises the straddling-footer boundary (Case B2) over all
/// surviving tail offsets `sector_end + 0..=24` and both physically realizable
/// `body_len` widths for a shared zeroed 512-byte sector (1-byte `< 256` and
/// 2-byte `256..512`), asserting fail-closed `Corrupt` where the surviving
/// footer bytes authenticate `computed_start > pos` and documenting the exact
/// unauthenticated truncation limit where too many footer bytes were wiped.
#[test]
fn log_straddling_footer_detection_boundary_and_documented_limit() {
    let base_limits = fixture_limits();
    let wide_limits = Limits {
        budget: Budget::of(64 * 1024),
        references: Shares::of(64),
        exchange_slots: mqttiumd_contract::capacity::ExchangeSlots::new(64),
        receipt_slots: ReceiptLimit::of(128),
        max_topic_bytes: 1024,
        ..base_limits
    };

    // (label, want_two_byte_len, min_surviving_bytes_detected), for the
    // 24-byte footer `[body_crc][body_len][tag: 12][b"MLGE"]`:
    // - 1-byte body_len (< 256): high 3 bytes of trailer body_len are 0x00,
    //   so surviving >= 17 (k <= 7 wiped) authenticates; surviving <= 16 is the
    //   documented limit (body_len reads as 0, or the tag or magic is wiped).
    // - 2-byte body_len (256..512): high 2 bytes of trailer body_len are 0x00,
    //   so surviving >= 18 (k <= 6 wiped) authenticates; surviving <= 17 is the
    //   documented limit (non-zero second length byte is wiped).
    for (label, two_byte_len, min_detected) in [
        ("1-byte-body-len", false, 17u64),
        ("2-byte-body-len", true, 18u64),
    ] {
        for surviving in 0u64..=FOOTER {
            let dir = temp_dir(&format!("r4-{label}-s{surviving}"));
            let path = dir.join("store.sqlite");
            let wal_path = dir.join("store.sqlite.mlog");
            let mut world = World::with_limits(
                &|incarnation, lim| open_log(&path, incarnation, lim, None, false).expect("log"),
                wide_limits,
            );

            // Position `pos2` inside a 512-byte sector so Frame 2 fits inside the
            // sector and Frame 3 starts inside the same sector with the desired
            // `body_len` byte width when ending at `sector_end + surviving`.
            let mut seq = 1u64;
            loop {
                let rem = SECTOR - (world.store.wal_len() % SECTOR);
                let ok = if two_byte_len {
                    // Need f3_total = (rem - f2_len) + surviving >= 276 (body_len >= 256)
                    // and rem > f2_len (~42).
                    rem >= 340
                } else {
                    // Need f3_total = (rem - f2_len) + surviving in 38..276 (body_len < 256).
                    (120..=260).contains(&rem)
                };
                if ok {
                    break;
                }
                let pad_topic = vec![b'p'; 20];
                world
                    .store
                    .admin(AdminCommand::AddRoute {
                        topic: {
                            let mut t = pad_topic;
                            t.extend_from_slice(seq.to_string().as_bytes());
                            t
                        },
                        session: world.b,
                        qos: Qos::AtLeastOnce,
                    })
                    .expect("align route");
                seq += 1;
            }
            let pos2 = world.store.wal_len();
            let expected_prefix = world.store.snapshot().expect("prefix snapshot");
            let sector_end = (pos2 / SECTOR + 1) * SECTOR;

            let topic2 = b"r4/f2".to_vec();
            world
                .store
                .admin(AdminCommand::AddRoute {
                    topic: topic2.clone(),
                    session: world.b,
                    qos: Qos::AtLeastOnce,
                })
                .expect("frame 2");
            let pos3 = world.store.wal_len();
            let route_base_frame_len = (pos3 - pos2) - topic2.len() as u64;
            assert!(pos3 < sector_end);

            let f3_total = (sector_end + surviving) - pos3;
            let f3_body_len = f3_total - (4 + FOOTER);
            if two_byte_len {
                assert!(
                    (256..65536).contains(&f3_body_len),
                    "{label} s={surviving}: expected 2-byte body_len, got {f3_body_len}"
                );
            } else {
                assert!(
                    f3_body_len < 256,
                    "{label} s={surviving}: expected 1-byte body_len, got {f3_body_len}"
                );
            }
            let f3_topic_len = usize::try_from(f3_total - route_base_frame_len).unwrap();
            let mut topic3 = vec![b't'; f3_topic_len];
            topic3[0] = b'x';
            world
                .store
                .admin(AdminCommand::AddRoute {
                    topic: topic3,
                    session: world.c,
                    qos: Qos::AtLeastOnce,
                })
                .expect("frame 3");
            assert_eq!(world.store.wal_len(), sector_end + surviving);
            drop(world);

            // Wipe `[pos2 .. sector_end]`.
            let mut f = OpenOptions::new().write(true).open(&wal_path).unwrap();
            f.seek(SeekFrom::Start(pos2)).unwrap();
            f.write_all(&vec![0u8; (sector_end - pos2) as usize])
                .unwrap();
            f.sync_all().unwrap();
            drop(f);

            let wal_before = std::fs::read(&wal_path).unwrap();
            let result = open_log(&path, StoreIncarnation::new(9), wide_limits, None, true);
            if surviving >= min_detected {
                let err = result.expect_err(&format!(
                    "{label} surviving={surviving} (k={} wiped) must fail closed",
                    FOOTER - surviving
                ));
                assert!(matches!(err, OpenError::Corrupt), "got {err:?}");
                assert_eq!(std::fs::read(&wal_path).unwrap(), wal_before);
            } else {
                // Documented ADR 0068 limit: with k > (24 - min_detected) bytes
                // of the 24-byte footer wiped into the zeroed sector, the
                // surviving bytes cannot authenticate a subsequent frame and
                // recovery truncates cleanly back to `pos2`.
                let recovered = result.unwrap_or_else(|err| {
                    panic!(
                        "{label} surviving={surviving} (documented unauthenticated limit) truncates cleanly: {err:?}"
                    )
                });
                assert_eq!(recovered.snapshot().unwrap(), expected_prefix);
                assert_eq!(recovered.wal_len(), pos2);
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

/// A frame whose write failed is cut from the file; when the cut fails too
/// its bytes stay beyond the end of the log. Before the next frame is
/// written every byte beyond the end is zero again, so that no later crash
/// leaves a frame followed by them.
#[test]
fn log_zeroes_what_lies_beyond_its_end_before_it_appends() {
    let log = closed_log("uncut-bytes");
    // The store holds a log that ends with its last frame, as after a cut.
    let file = OpenOptions::new().write(true).open(&log.wal_path).unwrap();
    file.set_len(log.valid_len).unwrap();
    drop(file);
    let mut store =
        open_log(&log.path, StoreIncarnation::new(9), log.limits, None, true).expect("reopen");
    {
        // One mebibyte of a frame that was neither committed nor cut.
        let mut file = OpenOptions::new().write(true).open(&log.wal_path).unwrap();
        file.seek(SeekFrom::Start(log.valid_len)).unwrap();
        file.write_all(&vec![0xab; 1024 * 1024]).unwrap();
        file.sync_all().unwrap();
    }
    assert!(store.apply(&log.third).committed_now());
    let end = store.wal_len();
    let expected = store
        .snapshot()
        .expect("the state with the third admission");
    drop(store);

    let mut beyond = Vec::new();
    let mut file = OpenOptions::new().read(true).open(&log.wal_path).unwrap();
    file.seek(SeekFrom::Start(end)).unwrap();
    file.read_to_end(&mut beyond).unwrap();
    assert!(
        beyond.iter().all(|&byte| byte == 0),
        "{} bytes of the frame that failed are left beyond the end of the log",
        beyond.iter().filter(|&&byte| byte != 0).count()
    );
    let reopened = open_log(&log.path, StoreIncarnation::new(9), log.limits, None, true)
        .expect("the log opens");
    assert_eq!(reopened.snapshot().unwrap(), expected);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&log.dir);
}

/// A checkpoint whose log could not be replaced leaves the store unable to
/// write. The replacement is tried again by the next write: once the cause
/// is gone the store writes again, without waiting for anyone to ask for a
/// checkpoint.
#[test]
fn log_resumes_a_rotation_that_failed_at_the_next_write() {
    let log = closed_log("rotation-resumed");
    let mut store =
        open_log(&log.path, StoreIncarnation::new(9), log.limits, None, true).expect("reopen");
    std::fs::remove_file(&log.wal_path).expect("remove the log");
    std::fs::create_dir(&log.wal_path).expect("a directory in the way of the log");
    assert!(store.compact().is_err(), "the log cannot be replaced");
    assert_eq!(
        store.apply(&log.third).reply(),
        StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
        "nothing is written while the log is stale"
    );

    std::fs::remove_dir(&log.wal_path).expect("the way is free again");
    assert!(
        store.apply(&log.third).committed_now(),
        "the next write replaces the log and is committed"
    );
    let expected = store
        .snapshot()
        .expect("the state with the third admission");
    drop(store);
    let reopened = open_log(&log.path, StoreIncarnation::new(9), log.limits, None, true)
        .expect("the log opens");
    assert_eq!(reopened.snapshot().unwrap(), expected);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&log.dir);
}

/// A checkpoint that fails is not attempted again by every commit: each
/// attempt writes the whole state. The next one waits until the log has
/// grown by the checkpoint threshold again.
#[test]
fn log_does_not_retry_a_failed_checkpoint_at_every_commit() {
    const THRESHOLD: u64 = 8 * 1024;
    let dir = temp_dir("checkpoint-retry");
    let path = dir.join("store.sqlite");
    let limits = Limits {
        budget: Budget::of(1024 * 1024),
        references: Shares::of(256),
        exchange_slots: mqttiumd_contract::capacity::ExchangeSlots::new(128),
        receipt_slots: ReceiptLimit::of(256),
        ..fixture_limits()
    };
    let mut world = World::with_limits(
        &|incarnation, lim| open_log(&path, incarnation, lim, None, false).expect("log"),
        limits,
    );
    world.store.set_checkpoint_bytes(THRESHOLD);
    let mut sequence = 0u64;
    let mut admit = |world: &mut World<LogStore>| {
        sequence += 1;
        let packet_id = u16::try_from(sequence).expect("small");
        let command = world.admission(sequence, packet_id, &[0x5a; 1024], &[world.b]);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            let answer = world.store.apply(&command);
            if answer.committed_now() {
                break;
            }
            // Refused at the cap while the worker writes the image, without
            // waiting for it: submitted again once it ended.
            assert!(
                world.store.is_checkpoint_stalled() && std::time::Instant::now() < deadline,
                "{sequence}: {answer:?}"
            );
            while world.store.image_in_progress() {
                assert!(std::time::Instant::now() < deadline, "the worker ends");
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        }
        // The store reads the worker's result at the next commit and never
        // waits for it: the test waits until it is published, so that each
        // step below takes the same number of commits whether a commit
        // syncs slower or faster than the worker writes its image.
        while world.store.image_in_progress() {
            assert!(std::time::Instant::now() < deadline, "the worker ends");
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    };

    // The checkpoint file cannot be replaced: every attempt fails.
    std::fs::remove_file(&path).expect("remove the checkpoint");
    std::fs::create_dir(&path).expect("a directory in the way of the checkpoint");
    while world.store.wal_len() < THRESHOLD {
        admit(&mut world);
    }
    // The image is written by the checkpoint worker and its failure is
    // collected by a later commit (at the latest the one at the cap of the
    // second segment): the way stays blocked until the failure is counted,
    // or the worker could find it free and succeed.
    for _ in 0..32 {
        if world.store.checkpoint_stats().failures > 0 {
            break;
        }
        admit(&mut world);
    }
    assert!(
        world.store.checkpoint_stats().failures > 0,
        "the checkpoint failed"
    );
    let at_failure = world.store.wal_len();

    std::fs::remove_dir(&path).expect("the way is free again");
    admit(&mut world);
    assert!(
        world.store.wal_len() > at_failure,
        "the commit after a failed checkpoint attempts another one"
    );
    for _ in 0..32 {
        if world.store.wal_len() < at_failure {
            break;
        }
        admit(&mut world);
    }
    assert!(
        world.store.wal_len() < at_failure,
        "the checkpoint is attempted again once the log has grown"
    );
    let expected = world.store.snapshot().expect("state");
    drop(world);
    let reopened =
        open_log(&path, StoreIncarnation::new(9), limits, None, true).expect("the log opens");
    assert_eq!(reopened.snapshot().unwrap(), expected);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn multi_owner_admission_and_shard_finish_collect_and_recover_identically_in_log_and_reference() {
    use mqttiumd_contract::capacity::BoundedVec;
    use mqttiumd_contract::command::{InlineClaim, MultiClaimedPublication};
    use mqttiumd_contract::ids::{
        LogicalOwnerId, OperationId, OperationSeq, PayloadSeq, PublicationSeq, SessionId,
    };
    use mqttiumd_contract::receipts::{
        ReceiptClosure, ReceiptCollection, ReceiptCollectionReply, ReceiptOrigin,
    };
    use mqttiumd_contract::session::{SessionAction, SessionLifecycle};

    let dir = temp_dir("multi-owner-sharding");
    let log_path = dir.join("log.sqlite");
    let limits = fixture_limits();

    let mut log_world = World::with_limits(
        &|incarnation, lim| open_log(&log_path, incarnation, lim, None, false).expect("log store"),
        limits,
    );
    let mut reference = World::with_limits(&MemoryStore::create, limits);
    let sub_c = SessionId::new(3);
    let sub_d = SessionId::new(4);
    for (seq, name) in [(100u64, b"sub-c".as_slice()), (101u64, b"sub-d".as_slice())] {
        let open = Command {
            recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
                operation: operation_id(log_world.epoch, seq),
                action: SessionAction::Open {
                    client_id: SharedBytes::copy_from(name, 64).unwrap(),
                    expected: None,
                    clean_start: true,
                    expiry: SessionExpiry::Never,
                },
            }))
            .unwrap(),
            payload: None,
            digest: None,
        };
        assert_eq!(log_world.store.apply(&open), reference.store.apply(&open));
    }

    let owner_op = |owner: u64, seq: u64| {
        OperationId::new(
            StoreIncarnation::new(1),
            log_world.epoch,
            LogicalOwnerId::new(owner),
            OperationSeq::new(seq),
        )
    };

    // Owner 0 admits MultiClaimedPublication targeting (b, c, d), claiming b & c inline.
    let base = log_world.admission(1, 1, b"multi-owner-payload", &[log_world.b, sub_c, sub_d]);
    let Recipe::AdmitPublication(admit) =
        Recipe::decode_canonical(&base.recipe.to_canonical_bytes(), 16, 64).unwrap()
    else {
        panic!("expected AdmitPublication");
    };
    let mut claims = BoundedVec::with_capacity(2).unwrap();
    claims
        .try_push(InlineClaim {
            target_index: 0,
            packet_id: OutboundPacketId::new(1).unwrap(),
        })
        .unwrap();
    claims
        .try_push(InlineClaim {
            target_index: 1,
            packet_id: OutboundPacketId::new(1).unwrap(),
        })
        .unwrap();
    let multi = Command {
        recipe: FrozenRecipe::freeze(Recipe::MultiClaimedPublication(MultiClaimedPublication {
            admission: admit,
            claims,
        }))
        .unwrap(),
        payload: base.payload,
        digest: None,
    };
    assert_eq!(log_world.store.apply(&multi), reference.store.apply(&multi));

    // Delivery Shard 1 (LogicalOwnerId(1)) finishes delivery index 0 (b, claimed by Owner 0 op 1)
    // and claims+finishes unclaimed delivery index 2 (d) using its own OperationIds.
    let fin_b = Command {
        recipe: FrozenRecipe::freeze(Recipe::FinishDelivery(FinishDelivery {
            operation: owner_op(1, 1),
            delivery: DeliveryId {
                publication: publication_id(log_world.epoch, 1),
                index: 0,
            },
            target: log_world.b,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(1).unwrap(),
            claim: owner_op(0, 1),
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };
    // Delivery Shard 2 (LogicalOwnerId(2)) finishes delivery index 1 (c, claimed by Owner 0 op 1)
    // and claims unclaimed delivery index 2 (d) under Owner 2 op 2.
    let fin_c = Command {
        recipe: FrozenRecipe::freeze(Recipe::FinishDelivery(FinishDelivery {
            operation: owner_op(2, 1),
            delivery: DeliveryId {
                publication: publication_id(log_world.epoch, 1),
                index: 1,
            },
            target: sub_c,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(1).unwrap(),
            claim: owner_op(0, 1),
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };
    let claim_d = Command {
        recipe: FrozenRecipe::freeze(Recipe::ClaimDelivery(ClaimDelivery {
            operation: owner_op(2, 2),
            delivery: DeliveryId {
                publication: publication_id(log_world.epoch, 1),
                index: 2,
            },
            target: sub_d,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(7).unwrap(),
        }))
        .unwrap(),
        payload: None,
        digest: None,
    };
    for cmd in [&fin_b, &fin_c, &claim_d] {
        let r_log = log_world.store.apply(cmd);
        let r_reference = reference.store.apply(cmd);
        assert_eq!(r_log, r_reference);
        assert!(r_log.committed_now());
    }

    // Independent ReceiptCollection per owner (Owner 1 & Owner 2) while Owner 0 keeps its frontier.
    for (owner_id, through) in [(1u64, 1u64), (2u64, 2u64)] {
        let col = ReceiptCollection {
            closure: ReceiptClosure {
                origin: ReceiptOrigin {
                    incarnation: StoreIncarnation::new(1),
                    epoch: log_world.epoch,
                    owner: LogicalOwnerId::new(owner_id),
                },
                through: OperationSeq::new(through),
                publication_through: PublicationSeq::new(0),
                payload_through: PayloadSeq::new(0),
            },
            limit: 64,
        };
        let r_log = log_world.store.collect_receipts(col).expect("log collect");
        let r_reference = reference
            .store
            .collect_receipts(col)
            .expect("reference collect");
        assert_eq!(r_log, r_reference);
        assert!(matches!(r_log, ReceiptCollectionReply::Applied { .. }));
    }

    let expected = reference.store.snapshot().expect("reference snapshot");
    assert_eq!(log_world.store.snapshot().expect("log snapshot"), expected);
    assert_eq!(expected.outbound.len(), 1);
    assert_eq!(
        expected.outbound[&DeliveryId {
            publication: publication_id(log_world.epoch, 1),
            index: 2,
        }]
            .claim,
        owner_op(2, 2)
    );

    // Crash & recover uncompacted .mlog, then compact and re-verify against the reference.
    drop(log_world);
    let mut reopened = open_log(&log_path, StoreIncarnation::new(999), limits, None, true)
        .expect("reopen uncompacted");
    assert_eq!(reopened.snapshot().expect("reopened snapshot"), expected);
    reopened.compact().expect("compact multi-owner log");
    drop(reopened);
    let reopened2 = open_log(&log_path, StoreIncarnation::new(999), limits, None, true)
        .expect("reopen compacted");
    assert_eq!(reopened2.snapshot().expect("compacted snapshot"), expected);

    drop(reopened2);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Bitwise CRC-32C, the checksum of the journal's frames and of the
/// forger below.
fn crc32c_bitwise(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0x82F6_3B78
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

/// A topic name replayed from the journal is the name of an outgoing
/// PUBLISH: a frame whose admission carries an invalid one, its checksum
/// intact, is refused at recovery, where the recipe is decoded.
#[test]
fn log_refuses_a_journal_admission_whose_topic_name_is_invalid() {
    let log = closed_log("invalid-topic-name");
    let topic = mqttiumd_lab::store::conformance::TOPIC;
    let mut wal = std::fs::read(&log.wal_path).unwrap();
    let at = wal[..log.valid_len as usize]
        .windows(topic.len())
        .rposition(|window| window == topic)
        .expect("the last admission names its topic");
    wal[at + topic.len() - 1] = b'+';
    // Find the frame that holds it and give it back a valid checksum:
    // `[body_len][body][body_crc][body_len][footer_tag; 12][b"MLGE"]` after a
    // 44-byte header; the footer tag does not cover the body's checksum.
    let mut pos = 44usize;
    loop {
        let body_len = u32::from_be_bytes(wal[pos..pos + 4].try_into().unwrap()) as usize;
        let end = pos + 4 + body_len;
        if (pos..end).contains(&at) {
            let crc = crc32c_bitwise(&wal[pos..end]);
            wal[end..end + 4].copy_from_slice(&crc.to_be_bytes());
            break;
        }
        pos = end + 24;
        assert!(pos < log.valid_len as usize, "the frame of the topic");
    }
    std::fs::write(&log.wal_path, &wal).unwrap();
    let err = open_log(&log.path, StoreIncarnation::new(9), log.limits, None, true)
        .expect_err("an invalid topic name in the journal is refused");
    assert!(matches!(err, OpenError::Corrupt), "got {err:?}");
    assert_eq!(std::fs::read(&log.wal_path).unwrap(), wal, "nothing is cut");
    let _ = std::fs::remove_dir_all(&log.dir);
}

/// Limits wide enough for a payload that spans several sectors.
fn wide_limits() -> Limits {
    Limits {
        budget: Budget::of(64 * 1024),
        references: Shares::of(32),
        exchange_slots: mqttiumd_contract::capacity::ExchangeSlots::new(32),
        receipt_slots: ReceiptLimit::of(64),
        ..fixture_limits()
    }
}

/// Audit finding A9: a client payload can carry bytes that look like a
/// footer. The last frame of the log holds such a payload, a footer that
/// authenticates a frame starting past the start of the last frame, with
/// everything a writer without the file's secret can compute (the keyless
/// check of the footer, its length and its magic). A power loss then
/// loses the first sector of that last frame: it was never answered, and
/// recovery must cut it. A forged footer must not turn that genuine torn
/// tail into a refusal to open.
#[test]
fn log_cuts_a_torn_tail_whose_payload_carries_a_forged_footer() {
    let dir = temp_dir("forged-footer-in-payload");
    let path = dir.join("store.sqlite");
    let wal_path = dir.join("store.sqlite.mlog");
    let limits = wide_limits();
    let marker = [0x5au8; 1000];
    let (pos, expected) = {
        let mut world = World::with_limits(
            &|incarnation, lim| open_log(&path, incarnation, lim, None, false).expect("log"),
            limits,
        );
        assert!(
            world
                .store
                .apply(&world.admission(1, 1, b"anchor", &[world.b]))
                .committed_now()
        );
        let pos = world.store.wal_len();
        let expected = world.store.snapshot().expect("anchor state");
        assert!(
            world
                .store
                .apply(&world.admission(2, 2, &marker, &[world.b]))
                .committed_now()
        );
        (pos, expected)
    };
    let mut wal = std::fs::read(&wal_path).unwrap();
    let sector_end = (pos / SECTOR + 1) * SECTOR;
    // The payload of the last frame, as the client sent it.
    let payload_at = wal
        .windows(marker.len())
        .position(|window| window == marker)
        .expect("the payload is in the last frame") as u64;
    let forged_from = sector_end.max(payload_at) + 16;
    assert!(payload_at > pos && payload_at + marker.len() as u64 > forged_from + 200);
    // Forged footers, in the payload past the first sector, for frames that
    // would start strictly after `pos`: one for each footer layout a forger
    // may assume (16 bytes with a 4-byte check, 24 bytes with a 12-byte
    // tag), the check field filled with the keyless CRC-32C.
    for (at, footer_len) in [(forged_from, 16u64), (forged_from + 96, 24u64)] {
        assert!(at + footer_len <= payload_at + marker.len() as u64);
        let frame_end = at + footer_len;
        let start = pos + 8;
        let body_len = u32::try_from(frame_end - start - (4 + footer_len)).unwrap();
        let mut authenticated = Vec::new();
        authenticated.extend_from_slice(&start.to_be_bytes());
        authenticated.extend_from_slice(&body_len.to_be_bytes());
        authenticated.extend_from_slice(b"MLGE");
        let check = crc32c_bitwise(&authenticated).to_be_bytes();
        let mut footer = Vec::new();
        footer.extend_from_slice(&[0x5a; 4]);
        footer.extend_from_slice(&body_len.to_be_bytes());
        for _ in 0..(footer_len - 12) / 4 {
            footer.extend_from_slice(&check);
        }
        footer.extend_from_slice(b"MLGE");
        assert_eq!(footer.len() as u64, footer_len);
        wal[at as usize..frame_end as usize].copy_from_slice(&footer);
    }
    // The power loss: the first sector of the last frame reads as zeros.
    wal[pos as usize..sector_end as usize].fill(0);
    std::fs::write(&wal_path, &wal).unwrap();

    let recovered = open_log(&path, StoreIncarnation::new(9), limits, None, true)
        .expect("a torn tail opens whatever its payload carries");
    assert_eq!(recovered.snapshot().unwrap(), expected);
    assert_eq!(recovered.wal_len(), pos, "the torn tail is cut");
    drop(recovered);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The per-file secret of the footers lives in the header of the log. A
/// header whose own check fails is a refusal to open, before anything is
/// cut: a damaged secret would otherwise make every genuine footer fail
/// and the last frame read as a torn tail. The log holds a single
/// committed frame, the case where reading it as a torn tail would cut it.
#[test]
fn log_refuses_a_damaged_header_secret_and_cuts_nothing() {
    for damaged_at in [24usize, 30, 39] {
        let dir = temp_dir("damaged-header-secret");
        let path = dir.join("store.sqlite");
        let wal_path = dir.join("store.sqlite.mlog");
        let limits = fixture_limits();
        {
            let mut store =
                open_log(&path, StoreIncarnation::new(3), limits, None, false).expect("log");
            store
                .admin(AdminCommand::CreateSession {
                    client_id: b"only-committed".to_vec(),
                })
                .expect("one committed frame");
        }
        let mut wal = std::fs::read(&wal_path).unwrap();
        wal[damaged_at] ^= 0x01;
        std::fs::write(&wal_path, &wal).unwrap();

        let err = open_log(&path, StoreIncarnation::new(9), limits, None, true)
            .expect_err("a damaged header is refused");
        assert!(
            matches!(err, OpenError::Corrupt),
            "byte {damaged_at}: {err:?}"
        );
        assert_eq!(
            std::fs::read(&wal_path).unwrap(),
            wal,
            "byte {damaged_at}: nothing is cut"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Review 2, B1: a `.mlog` holds the secret of its footers, and a local user
/// who reads it can forge a footer through a client payload. The log is
/// created, and created again at each rotation, readable and writable by
/// its owner only, whatever the umask. The umask is the process's: the
/// test plays itself again in a child process under `umask 022`.
#[cfg(unix)]
#[test]
fn log_and_its_rotations_are_owner_only_under_umask_022() {
    use std::os::unix::fs::PermissionsExt;
    const CHILD: &str = "MQTTIUMD_LOG_UMASK_022_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let spawning = spawning();
        let child = std::process::Command::new("sh")
            .arg("-c")
            .arg("umask 022 && exec \"$0\" --exact log_and_its_rotations_are_owner_only_under_umask_022 --test-threads 1")
            .arg(std::env::current_exe().unwrap())
            .env(CHILD, "1")
            .output()
            .unwrap();
        drop(spawning);
        // One test played: a name that matches none also succeeds.
        let said = String::from_utf8_lossy(&child.stdout);
        assert!(
            child.status.success() && said.contains("test result: ok. 1 passed"),
            "the play under umask 022 failed: {said}{}",
            String::from_utf8_lossy(&child.stderr)
        );
        return;
    }
    let dir = temp_dir("owner-only");
    let path = dir.join("store.sqlite");
    let wal_path = dir.join("store.sqlite.mlog");
    let mode = || std::fs::metadata(&wal_path).unwrap().permissions().mode() & 0o777;
    let mut store = open_log(
        &path,
        StoreIncarnation::new(3),
        fixture_limits(),
        None,
        false,
    )
    .expect("log");
    assert_eq!(mode(), 0o600, "the created log is not owner-only");
    store
        .admin(AdminCommand::CreateSession {
            client_id: b"owner-only".to_vec(),
        })
        .expect("one committed frame");
    store.compact().expect("checkpoint and rotation");
    assert_eq!(mode(), 0o600, "the rotated log is not owner-only");
    drop(store);
    // A log behind its checkpoint is replaced when the store opens.
    std::fs::remove_file(&wal_path).unwrap();
    let store = open_log(
        &path,
        StoreIncarnation::new(9),
        fixture_limits(),
        None,
        true,
    )
    .expect("reopened");
    assert_eq!(mode(), 0o600, "the log recreated at open is not owner-only");
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The members of one group present an operation twice, with another recipe or
/// with other bytes for the same recipe: each is valid against the state before
/// the group, the first writes, the second is answered `RecipeMismatch`. The
/// log holds only what recovery replays as the store answered it: the store
/// reopens with the first receipt.
#[test]
fn log_reopens_after_a_group_that_presents_a_fresh_operation_twice() {
    for other_recipe in [true, false] {
        let first = |world: &World<LogStore>| world.admission(1, 7, b"alpha", &[world.b]);
        let presented = |world: &World<LogStore>| {
            let second = if other_recipe {
                world.admission(1, 7, b"another payload", &[world.c])
            } else {
                let payload = SharedBytes::copy_from(b"alphb", 5).unwrap();
                Command {
                    payload: Some(payload),
                    digest: None,
                    ..first(world)
                }
            };
            vec![first(world), second]
        };
        let replies = reopens_after("same-operation", presented);
        assert!(replies[0].committed_now(), "{replies:?}");
        assert!(
            matches!(replies[1].reply(), StoreReply::Violation(_)),
            "{replies:?}"
        );
    }
}

/// A command whose bytes are more than a store keeps for a message, and not
/// those its recipe announces, is refused, and the refusal is recorded. The
/// log that records it opens again, whether it came alone or in a group.
#[test]
fn log_reopens_after_a_refused_command_with_more_bytes_than_a_message_may_have() {
    for alone in [true, false] {
        let presented = |world: &World<LogStore>| {
            let too_long = vec![0x5a; STORED_PAYLOAD_BYTES + 1];
            let refused = Command {
                payload: Some(SharedBytes::copy_from(&too_long, too_long.len()).unwrap()),
                digest: None,
                ..world.admission(2, 8, b"beta", &[world.b])
            };
            let first = world.admission(1, 7, b"alpha", &[world.b]);
            if alone {
                vec![refused]
            } else {
                vec![first, refused]
            }
        };
        let replies = reopens_after("too-many-bytes", presented);
        let last = replies.last().expect("answered").reply();
        assert!(
            matches!(last, StoreReply::Outcome(StoreOutcome::RejectedCertain(_))),
            "{replies:?}"
        );
    }
}

/// Presents to a new log, in one group, the commands that `presented` makes:
/// they are answered as the reference answers them one by one, and the log
/// opens again on the same state.
fn reopens_after(name: &str, presented: impl Fn(&World<LogStore>) -> Vec<Command>) -> Vec<Applied> {
    let dir = temp_dir(name);
    let path = dir.join("log.sqlite");
    let limits = fixture_limits();
    let mut world = World::with_limits(
        &|incarnation, lim| open_log(&path, incarnation, lim, None, false).expect("log"),
        limits,
    );
    let mut reference = World::with_limits(&MemoryStore::create, limits);
    let commands = presented(&world);
    let group: Vec<&Command> = commands.iter().collect();
    let replies = world.store.apply_group(&group).expect("a group");
    let expected: Vec<Applied> = (commands.iter())
        .map(|command| reference.store.apply(command))
        .collect();
    assert_eq!(replies, expected);
    let expected = world.store.snapshot().expect("the acknowledged state");
    assert_eq!(reference.store.snapshot().expect("reference"), expected);
    drop(world);
    let reopened = open_log(&path, StoreIncarnation::new(999), limits, None, true)
        .expect("the log the store wrote opens again");
    assert_eq!(reopened.snapshot().expect("recovered"), expected);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
    replies
}

/// The log rotates and is checkpointed whatever the store holds within its
/// limits: here every reference is taken, seven eighths by messages and the
/// last one by those of Wills, and the rows of all the tables together are
/// more than one of them admits. The checkpoint holds that state, and the
/// store opens on it.
#[test]
fn a_log_holding_every_reference_is_rotated_while_it_serves() {
    const SESSIONS: usize = 64;
    let limits = Limits {
        budget: Budget::of(256 * 1024 * 1024),
        references: Shares::of(65_536),
        exchange_slots: ExchangeSlots::new(32_768),
        receipt_slots: ReceiptLimit::of(65_536),
        max_targets_per_admission: 1_024,
        max_topic_bytes: 1_024,
        max_payload_bytes: 1_048_576,
        max_sessions: 4_096,
        max_subscriptions: 16_384,
        max_subscriptions_per_session: 16_384,
        max_route_targets: 1_024,
        max_retained_topics: 4_096,
        max_wills: 1_024,
    };
    let dir = temp_dir("full");
    let path = dir.join("store.sqlite");
    let mut world = World::with_limits(
        &|incarnation, limits| {
            LogStore::open_or_create(&path, incarnation, limits, None, false).expect("log")
        },
        limits,
    );
    let mut targets = vec![world.b, world.c];
    while targets.len() < SESSIONS {
        let client_id = format!("absent-{}", targets.len()).into_bytes();
        match world.store.admin(AdminCommand::CreateSession { client_id }) {
            Ok(AdminDone::SessionCreated { session, .. }) => targets.push(session),
            other => panic!("the session was not created: {other:?}"),
        }
        match world.store.admin(AdminCommand::AddRoute {
            topic: conformance::TOPIC.to_vec(),
            session: *targets.last().unwrap(),
            qos: Qos::AtLeastOnce,
        }) {
            Ok(AdminDone::RouteAdded { route_revision }) => world.route_revision = route_revision,
            other => panic!("the route was not added: {other:?}"),
        }
    }
    let publications = limits.references.whole / SESSIONS as u64;
    let wills = publications / 8;
    let (messages, epoch) = (publications - wills, world.epoch);
    for sequence in 1..=messages {
        let packet = u16::try_from(sequence).unwrap();
        let command = world.admission(sequence, packet, b"queued", &targets);
        assert!(world.store.apply(&command).committed_now(), "{sequence}");
    }
    let will_of = |will: u64| messages + 2 * will;
    for will in 1..=wills {
        let client = format!("cut-{will}").into_bytes();
        let a_will = Some(account_conformance::a_will());
        let connect = open_command(epoch, will_of(will), &client, None, None, true, a_will);
        let connected = world.store.apply(&connect);
        assert!(connected.committed_now(), "{will}");
        let cut = account_conformance::end_will(
            operation_id(epoch, will_of(will) + 1),
            opened(connected.reply(), epoch, will_of(will)),
            SessionExpiry::OnDisconnect,
            true,
        );
        assert!(world.store.apply(&cut).committed_now(), "{will}");
    }
    let cut = world.store.snapshot().expect("state");
    for will in 1..=wills {
        // The last message brings the log to its threshold.
        if will == wills {
            world.store.set_checkpoint_bytes(world.store.wal_len());
        }
        let message = account_conformance::will_message(
            &cut,
            epoch,
            will_of(wills) + 1 + will,
            operation_id(epoch, will_of(will)),
            &targets,
        );
        assert!(world.store.apply(&message).committed_now(), "{will}");
    }
    let stats = world.store.checkpoint_stats();
    assert_eq!((stats.rotations, stats.failures), (1, 0), "{stats:?}");
    assert_eq!(world.store.take_report(std::time::Instant::now()), None);

    world.store.compact().expect("the checkpoint is made");
    let expected = world.store.snapshot().expect("state");
    assert_eq!(expected.accounts.references.get(), limits.references.whole);
    assert_eq!(expected.obligations.len(), 65_536);
    drop(world);
    let reopened = LogStore::open_or_create(&path, StoreIncarnation::new(999), limits, None, true)
        .expect("the store opens again");
    assert!(reopened.snapshot().expect("state") == expected);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_qos0_message_loses_its_copies_then_its_value() {
    let dir = temp_dir("short");
    let path = RefCell::new(PathBuf::new());
    retained_conformance::a_qos0_message_loses_its_copies_then_its_value(
        &|incarnation, limits| {
            let next = NEXT.fetch_add(1, Ordering::Relaxed);
            *path.borrow_mut() = dir.join(format!("{next}.sqlite"));
            open_log(&path.borrow(), incarnation, limits, None, false).expect("a new store")
        },
        &|store| {
            let (path, limits) = (path.borrow(), store.limits().expect("limits"));
            drop(store);
            open_log(&path, StoreIncarnation::new(999), limits, None, true).expect("the log opens")
        },
        &|store, commands| store.apply_group(commands).expect("a group"),
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_account_is_the_sum_of_the_messages() {
    let dir = temp_dir("account");
    account_conformance::all(
        |check| {
            let path = RefCell::new(PathBuf::new());
            check(
                &|incarnation, limits| {
                    let next = NEXT.fetch_add(1, Ordering::Relaxed);
                    *path.borrow_mut() = dir.join(format!("{next}.sqlite"));
                    open_log(&path.borrow(), incarnation, limits, None, false).expect("a new store")
                },
                &|store: LogStore| {
                    let limits = store.limits().expect("limits");
                    drop(store);
                    let next = StoreIncarnation::new(999);
                    open_log(&path.borrow(), next, limits, None, true).expect("the log opens")
                },
            );
        },
        800,
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_copy_has_its_identifiers_for_as_long_as_it_is_held() {
    let dir = temp_dir("identifiers");
    let path = RefCell::new(PathBuf::new());
    identifiers_conformance::all(
        &|incarnation, limits| {
            let next = NEXT.fetch_add(1, Ordering::Relaxed);
            *path.borrow_mut() = dir.join(format!("{next}.sqlite"));
            open_log(&path.borrow(), incarnation, limits, None, false).expect("a new store")
        },
        &|store| {
            let (path, limits) = (path.borrow(), store.limits().expect("limits"));
            drop(store);
            open_log(&path, StoreIncarnation::new(999), limits, None, true).expect("the log opens")
        },
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_will_waits_and_comes_back_after_a_restart() {
    let dir = temp_dir("wills");
    let path = RefCell::new(PathBuf::new());
    will_conformance::all(
        &|incarnation, limits| {
            let next = NEXT.fetch_add(1, Ordering::Relaxed);
            *path.borrow_mut() = dir.join(format!("{next}.sqlite"));
            open_log(&path.borrow(), incarnation, limits, None, false).expect("a new store")
        },
        &|store| {
            let (path, limits) = (path.borrow(), store.limits().expect("limits"));
            drop(store);
            open_log(&path, StoreIncarnation::new(999), limits, None, true).expect("the log opens")
        },
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Runs a case of a store opened under other limits on a log.
fn under_other_limits(
    case: fn(
        &dyn Fn(StoreIncarnation, Limits) -> LogStore,
        account_conformance::Reopen<'_, LogStore>,
    ),
) {
    let dir = temp_dir("limits");
    let path = dir.join("store.sqlite");
    let open = |incarnation, limits: RunLimits, existing| {
        open_log(&path, incarnation, limits, None, existing)
    };
    case(
        &|incarnation, limits| open(incarnation, limits.into(), false).expect("a new store"),
        &|store, limits| {
            drop(store);
            let before = limits_conformance::every_file(&dir);
            match open(StoreIncarnation::new(999), limits, true) {
                Err(OpenError::OverLimit(over)) => {
                    assert_eq!(limits_conformance::every_file(&dir), before, "{over:?}");
                    Err(over)
                }
                opened => Ok(opened.expect("the log opens")),
            }
        },
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The commands a log holds were decided under the budget of their run: a
/// later run replays those decisions, not its own.
#[test]
fn a_log_opens_under_another_budget_that_holds_it() {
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
fn a_log_over_a_limit_is_refused_by_its_name() {
    under_other_limits(limits_conformance::a_limit_below_what_is_held_is_refused_by_name);
}

#[test]
fn a_log_over_a_calculated_budget_opens() {
    under_other_limits(limits_conformance::a_calculated_budget_refuses_no_start);
}

#[test]
fn a_log_that_counted_less_opens_under_the_same_limit() {
    under_other_limits(limits_conformance::the_same_budget_counted_otherwise_refuses_no_start);
}

#[test]
fn a_log_whose_budget_was_counted_otherwise_opens_when_it_fits() {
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

/// The log alone, and the checkpoint with the log after it, are what a
/// store opens on.
#[test]
fn a_log_store_recovers_what_it_admitted() {
    let dir = temp_dir("bounds");
    let path = RefCell::new(PathBuf::new());
    let opened = Cell::new(0_u32);
    bounds_conformance::what_is_admitted_is_recovered(
        &|incarnation, limits| {
            let next = NEXT.fetch_add(1, Ordering::Relaxed);
            *path.borrow_mut() = dir.join(format!("{next}.sqlite"));
            LogStore::open_or_create(&path.borrow(), incarnation, limits, None, false)
                .expect("a new store")
        },
        &|mut store| {
            opened.set(opened.get() + 1);
            if opened.get().is_multiple_of(2) {
                store.compact().expect("the checkpoint is made");
            }
            let limits = store.limits().expect("limits");
            drop(store);
            LogStore::open_or_create(
                &path.borrow(),
                StoreIncarnation::new(999),
                limits,
                None,
                true,
            )
            .expect("the log opens")
        },
        120,
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A log in `dir` whose checkpoint is `state`.
fn log_of(dir: &Path, state: &mqttiumd_store_api::DurableState) -> LogStore {
    let path = dir.join(format!("{}.sqlite", NEXT.fetch_add(1, Ordering::Relaxed)));
    let lease = acquire_writer_lock(&path).expect("the lock");
    save_state_atomic(&path, state, None, &lease).expect("the image is written");
    drop(lease);
    let run = RunLimits {
        calculated: true,
        ..state.limits.into()
    };
    LogStore::open_or_create(&path, StoreIncarnation::new(999), run, None, true)
        .expect("the log opens")
}

#[test]
fn a_log_over_a_limit_only_goes_down() {
    let dir = temp_dir("over");
    bounds_conformance::a_store_over_a_limit_only_goes_down(&|state| log_of(&dir, state));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_group_over_a_limit_only_goes_down() {
    let dir = temp_dir("group-over");
    limits_conformance::a_group_over_a_limit_only_goes_down(
        &|state| log_of(&dir, state),
        &|store, commands| store.apply_group(commands).expect("a group"),
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_last_opening_receipt_is_read_back() {
    let dir = temp_dir("openings");
    let path = dir.join("store.sqlite");
    let open = |limits| {
        LogStore::open_or_create(&path, StoreIncarnation::new(999), limits, None, true)
            .expect("the log opens")
    };
    bounds_conformance::the_last_opening_receipt_is_read_back(
        &|state| {
            let lease = acquire_writer_lock(&path).expect("the lock");
            save_state_atomic(&path, state, None, &lease).expect("the image is written");
            drop(lease);
            open(state.limits)
        },
        &|store| {
            let limits = store.limits().expect("limits");
            drop(store);
            open(limits)
        },
    );
    let _ = std::fs::remove_dir_all(&dir);
}
