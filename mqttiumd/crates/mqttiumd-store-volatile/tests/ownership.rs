//! Session ownership, the Will QoS, `PolicyRevoked`, the retained producer's
//! owner and the policy purge on the in-memory store and its log store; the
//! log store replays a purge and the new rows after a reopen.
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use mqttiumd_contract::ids::StoreIncarnation;
use mqttiumd_lab::store::conformance::World;
use mqttiumd_lab::store::ownership_conformance::{self, DenyTopic, limits, purge_all, will_rows};
use mqttiumd_store_api::{DurableStore, Limits, PurgeScope};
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
