//! Session ownership, the Will QoS, `PolicyRevoked`, the retained producer's
//! owner and the policy purge on the in-memory store and its log store; the
//! log store replays a purge and the new rows after a reopen.
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use mqttiumd_contract::ids::StoreIncarnation;
use mqttiumd_contract::outcome::RejectReason;
use mqttiumd_lab::store::conformance::{World, budget_for};
use mqttiumd_lab::store::ownership_conformance::{self, DenyTopic, limits, purge_all, will_rows};
use mqttiumd_store_api::{
    Applied, DurableStore, Limits, PurgeScope, ReceiptLimit, Shares, UnknownCause,
};
use mqttiumd_store_volatile::{LogStore, VolatileHandle, VolatileStore};

static NEXT: AtomicU64 = AtomicU64::new(0);

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-volatile-ownership-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn database(&self) -> PathBuf {
        let dir = self
            .0
            .join(format!("{}", NEXT.fetch_add(1, Ordering::Relaxed)));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("store.sqlite")
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn log_store(directory: &Directory) -> impl Fn(StoreIncarnation, Limits) -> LogStore + '_ {
    move |incarnation, limits| {
        LogStore::open_or_create(&directory.database(), incarnation, limits, None, false).unwrap()
    }
}

#[test]
fn ownership_conformance_on_the_volatile_store() {
    ownership_conformance::all(&VolatileStore::create);
}

/// Through the handle the writer holds in volatile mode: the purge and the
/// recovery count reach the store.
#[test]
fn ownership_conformance_through_the_volatile_handle() {
    ownership_conformance::all(&|incarnation, limits| {
        VolatileHandle::in_memory(incarnation, limits, None).unwrap()
    });
}

#[test]
fn ownership_conformance_on_the_log_store() {
    let directory = Directory::new();
    ownership_conformance::all(&log_store(&directory));
}

/// A consumption of a QoS 0 copy meets the fence of a purge as a claim
/// does, in both stores.
#[test]
fn a_purge_that_waits_fences_consumptions() {
    let directory = Directory::new();
    ownership_conformance::purge_fences_consumptions_until_its_last_page(
        &mut World::with_limits(&VolatileStore::create, limits()),
        &VolatileStore::set_durability,
    );
    ownership_conformance::purge_fences_consumptions_until_its_last_page(
        &mut World::with_limits(&log_store(&directory), limits()),
        &LogStore::set_durability,
    );
}

/// The process ends while a purge waits, after the fence refused claims
/// and consumptions, one of them in the group that queued its copy:
/// recovery, which knows neither the policy nor the purge, refuses them as
/// well and holds the same rows. So it does once the purge has ended the
/// copies they named.
#[test]
fn the_log_replays_what_the_fence_of_a_purge_refused() {
    use ownership_conformance::{consumption, copy_of, qos0_copy};
    let directory = Directory::new();
    let path = directory.database();
    let mut world = World::with_limits(
        &|incarnation, limits| {
            LogStore::open_or_create(&path, incarnation, limits, None, false).unwrap()
        },
        limits(),
    );
    let narrowed = ownership_conformance::purge_page_refused_with_copies_fenced(
        &mut world,
        &LogStore::set_durability,
    );
    let group = [
        qos0_copy(&world, 230, ownership_conformance::ALLOWED),
        qos0_copy(&world, 231, mqttiumd_lab::store::conformance::TOPIC),
        consumption(&world, 232, 230),
        consumption(&world, 233, 231),
        consumption(&world, 234, 202),
    ];
    let replies = world
        .store
        .apply_group(&group.iter().collect::<Vec<_>>())
        .unwrap();
    let committed: Vec<bool> = replies.iter().map(|reply| reply.committed_now()).collect();
    assert_eq!(committed, [true, true, true, false, false]);
    let held = [200, 202, 203, 231].map(|sequence| copy_of(&world, sequence));
    let reopen = || {
        LogStore::open_or_create(&path, StoreIncarnation::new(999), limits(), None, true).unwrap()
    };
    let before = world.store.snapshot().unwrap();
    assert!(before.obligations.keys().eq(&held));
    drop(world);
    let mut store = reopen();
    assert_eq!(store.snapshot().unwrap(), before);
    assert_eq!(
        purge_all(&mut store, narrowed.as_ref(), &PurgeScope::All, 2).len(),
        held.len()
    );
    let purged = store.snapshot().unwrap();
    assert!(purged.obligations.is_empty());
    drop(store);
    assert_eq!(reopen().snapshot().unwrap(), purged);
}

/// While a purge waits, a group is one frame as long as every copy it names
/// may be read. With one that may not, or one queued by the group itself,
/// each member has its own, and recovery holds the same rows.
#[test]
fn a_purge_splits_only_a_group_whose_copies_it_may_fence() {
    use ownership_conformance::{claim_of, consumption, copy_of, qos0_copy};
    const REVOKED: &[u8] = b"revoked";
    let directory = Directory::new();
    let path = directory.database();
    let mut world = World::with_limits(
        &|incarnation, limits| {
            LogStore::open_or_create(&path, incarnation, limits, None, false).unwrap()
        },
        limits(),
    );
    for sequence in 1..4 {
        let copy = world.admission(sequence, sequence as u16, b"x", &[world.b]);
        assert!(world.store.apply(&copy).committed_now());
    }
    let copy = qos0_copy(&world, 4, REVOKED);
    assert!(world.store.apply(&copy).committed_now());
    world
        .store
        .set_access_policy(std::sync::Arc::new(DenyTopic(REVOKED)));
    world.store.begin_policy_purge();
    let claim =
        |sequence, of: u16| claim_of(&world, sequence, copy_of(&world, of.into()), world.b, of);
    let readable = [claim(10, 1), claim(11, 2)];
    let revoked = [claim(12, 3), consumption(&world, 13, 4)];
    let queued = [qos0_copy(&world, 14, REVOKED), consumption(&world, 15, 14)];
    let mut log = path.clone().into_os_string();
    log.push(".mlog");
    let answers = [readable, revoked, queued].map(|group| {
        let mut at = usize::try_from(world.store.wal_len()).unwrap();
        let replies = world.store.apply_group(&[&group[0], &group[1]]).unwrap();
        let end = usize::try_from(world.store.wal_len()).unwrap();
        let log = std::fs::read(&log).unwrap();
        // A frame: the length of its body, the body, which begins by the
        // number of its records, and a footer of 24 bytes.
        let mut records = Vec::new();
        while at < end {
            let body = u32::from_be_bytes(log[at..at + 4].try_into().unwrap());
            records.push(u16::from_be_bytes(log[at + 4..at + 6].try_into().unwrap()));
            at += 4 + body as usize + 24;
        }
        let committed = [replies[0].committed_now(), replies[1].committed_now()];
        (records, committed)
    });
    assert_eq!(
        answers,
        [
            (vec![2], [true, true]),
            (vec![1, 1], [true, false]),
            (vec![1, 1], [true, false]),
        ]
    );
    let held = world.store.snapshot().unwrap();
    drop(world);
    let reopened =
        LogStore::open_or_create(&path, StoreIncarnation::new(999), limits(), None, true).unwrap();
    assert_eq!(reopened.snapshot().unwrap(), held);
}

/// A command the fence refuses takes a receipt like any other: once none
/// is left, both stores answer it unknown and keep nothing of it.
#[test]
fn a_fenced_consumption_without_receipt_room_is_not_known() {
    fn answers<S: DurableStore>(world: &mut World<S>) -> Vec<Applied> {
        let topic = mqttiumd_lab::store::conformance::TOPIC;
        let copy = ownership_conformance::qos0_copy(world, 1, topic);
        assert!(world.store.apply(&copy).committed_now());
        world
            .store
            .set_access_policy(std::sync::Arc::new(DenyTopic(topic)));
        world.store.begin_policy_purge();
        (2..12)
            .map(|sequence| {
                let command = ownership_conformance::consumption(world, sequence, 1);
                world.store.apply(&command)
            })
            .collect()
    }
    let directory = Directory::new();
    let path = directory.database();
    let mut few = limits();
    few.receipt_slots = ReceiptLimit::of(6);
    let mut world = World::with_limits(
        &|incarnation, limits| {
            LogStore::open_or_create(&path, incarnation, limits, None, false).unwrap()
        },
        few,
    );
    let logged = answers(&mut world);
    let expected = answers(&mut World::with_limits(&VolatileStore::create, few));
    assert_eq!(logged, expected);
    assert_eq!(logged[0], Applied::rejection_recorded(RejectReason::Fenced));
    assert_eq!(logged[9], Applied::unknown(UnknownCause::NoReceiptRoom));
    let before = world.store.snapshot().unwrap();
    drop(world);
    let reopened =
        LogStore::open_or_create(&path, StoreIncarnation::new(999), few, None, true).unwrap();
    assert_eq!(reopened.snapshot().unwrap(), before);
}

/// Retained replays the policy narrowed, one command after the other then
/// in one group, and the process ends: recovery, which does not know the
/// policy, serves what was served. The references have room for that and
/// no more: a replay that also served the hidden value would be refused,
/// and its subscription with it.
#[test]
fn the_log_replays_the_retained_replays_a_policy_narrowed() {
    use mqttiumd_lab::store::durable::settled;
    use mqttiumd_lab::store::retained_conformance::{hiding_policy, limits, narrowed_replays};
    let mut world = World::with_limits(&VolatileStore::create, limits());
    let commands = narrowed_replays(&mut world);
    let mut bounded = limits();
    let mut world = World::with_limits(&VolatileStore::create, limits());
    world.store.set_access_policy(hiding_policy());
    let most = commands
        .iter()
        .map(|command| {
            assert!(world.store.apply(command).committed_now());
            world.store.snapshot().unwrap().accounts.references.get()
        })
        .max()
        .unwrap();
    bounded.references = Shares::of(budget_for(most));
    let mut world = World::with_limits(&VolatileStore::create, bounded);
    narrowed_replays(&mut world);
    let expected = settled(&world.store.snapshot().unwrap());
    let directory = Directory::new();
    for together in [false, true] {
        let path = directory.database();
        let mut store = World::with_limits(
            &|incarnation, limits| {
                LogStore::open_or_create(&path, incarnation, limits, None, false).unwrap()
            },
            bounded,
        )
        .store;
        store.set_access_policy(hiding_policy());
        let replies = if together {
            store
                .apply_group(&commands.iter().collect::<Vec<_>>())
                .unwrap()
        } else {
            commands
                .iter()
                .map(|command| store.apply(command))
                .collect()
        };
        assert!(replies.iter().all(|reply| reply.committed_now()));
        let state = store.snapshot().unwrap();
        assert_eq!(settled(&state), expected, "together: {together}");
        drop(store);
        let reopened =
            LogStore::open_or_create(&path, StoreIncarnation::new(999), bounded, None, true)
                .unwrap();
        let state = reopened.snapshot().unwrap();
        assert_eq!(settled(&state), expected, "together: {together}");
    }
}

/// The rows of this schema, and a purge, replayed from the log after a
/// reopen without a checkpoint: the same state as before.
#[test]
fn the_log_replays_owners_will_qos_and_a_purge() {
    let directory = Directory::new();
    let path = directory.database();
    let mut world = World::with_limits(
        &|incarnation, limits| {
            LogStore::open_or_create(&path, incarnation, limits, None, false).unwrap()
        },
        limits(),
    );
    ownership_conformance::wills_at_every_qos(&mut world);
    for (n, payload) in [&b"one"[..], b"three"].into_iter().enumerate() {
        let sequence = 300 + n as u64;
        let admission = world.admission(sequence, sequence as u16, payload, &[world.b, world.c]);
        assert!(world.store.apply(&admission).committed_now());
    }
    let removed = purge_all(
        &mut world.store,
        &DenyTopic(mqttiumd_lab::store::conformance::TOPIC),
        &PurgeScope::All,
        3,
    );
    assert_eq!(removed.len(), 4);
    let before = world.store.snapshot().unwrap();
    let rows = will_rows(&world.store);
    assert!(before.obligations.is_empty());
    drop(world);
    let reopened =
        LogStore::open_or_create(&path, StoreIncarnation::new(999), limits(), None, true).unwrap();
    assert_eq!(will_rows(&reopened), rows);
    let after = reopened.snapshot().unwrap();
    assert_eq!(after.sessions, before.sessions);
    assert_eq!(after.wills, before.wills);
    assert_eq!(after.obligations, before.obligations);
    assert_eq!(after.accounts, before.accounts);
}

/// A retained Will refused at fire, replayed from the log: still consumed,
/// the retained value unchanged.
#[test]
fn the_log_replays_a_refused_retained_will() {
    let directory = Directory::new();
    let path = directory.database();
    let mut world = World::with_limits(
        &|incarnation, limits| {
            LogStore::open_or_create(&path, incarnation, limits, None, false).unwrap()
        },
        limits(),
    );
    ownership_conformance::retained_will_refused_at_fire(&mut world);
    let before = world.store.snapshot().unwrap();
    drop(world);
    let reopened =
        LogStore::open_or_create(&path, StoreIncarnation::new(999), limits(), None, true).unwrap();
    let after = reopened.snapshot().unwrap();
    assert_eq!(after.wills, before.wills);
    assert_eq!(after.retained, before.retained);
    assert_eq!(after.accounts, before.accounts);
}
