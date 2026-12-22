//! Session ownership, the Will QoS, `PolicyRevoked`, the retained producer's
//! owner and the policy purge (schema 16), on the SQLite store and the oracle;
//! and what a reopened SQLite file gives back.
use mqttiumd_contract::ids::StoreIncarnation;
use mqttiumd_contract::packet::Qos;
use mqttiumd_lab::store::conformance::{World, fixture_limits};
use mqttiumd_lab::store::durable::MemoryStore;
use mqttiumd_lab::store::ownership_conformance::{self, limits, open_as, opened, will_rows};
use mqttiumd_store_api::{DurableStore, Limits};
use mqttiumd_store_sqlite::{OpenError, SCHEMA_VERSION, SECURE_SCHEMA_VERSION, SqliteStore};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT: AtomicU64 = AtomicU64::new(0);

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-ownership-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    /// A fresh database path inside this directory.
    fn database(&self) -> PathBuf {
        self.0
            .join(format!("{}.sqlite", NEXT.fetch_add(1, Ordering::Relaxed)))
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn sqlite(directory: &Directory) -> impl Fn(StoreIncarnation, Limits) -> SqliteStore + '_ {
    move |incarnation, limits| {
        SqliteStore::create(&directory.database(), incarnation, limits).unwrap()
    }
}

#[test]
fn ownership_conformance_on_the_oracle() {
    ownership_conformance::all(&MemoryStore::create);
}

#[test]
fn ownership_conformance_on_sqlite() {
    let directory = Directory::new();
    ownership_conformance::all(&sqlite(&directory));
}

/// A consumption of a QoS 0 copy meets the fence of a purge as a claim
/// does, in the reference store and in this one.
#[test]
fn a_purge_that_waits_fences_consumptions() {
    let directory = Directory::new();
    ownership_conformance::purge_fences_consumptions_until_its_last_page(
        &mut World::with_limits(&MemoryStore::create, limits()),
        &MemoryStore::set_durability,
    );
    ownership_conformance::purge_fences_consumptions_until_its_last_page(
        &mut World::with_limits(&sqlite(&directory), limits()),
        &SqliteStore::set_durability,
    );
}

fn reopened(path: &Path) -> SqliteStore {
    SqliteStore::open(path).unwrap()
}

#[test]
fn will_qos_and_owners_survive_a_reopen() {
    let directory = Directory::new();
    let path = directory.database();
    let mut world = World::with_limits(
        &|incarnation, limits| SqliteStore::create(&path, incarnation, limits).unwrap(),
        limits(),
    );
    ownership_conformance::wills_at_every_qos(&mut world);
    let anonymous = opened(
        open_as(
            &mut world.store,
            world.epoch,
            200,
            b"anon",
            None,
            None,
            false,
            None,
        ),
        world.epoch,
        200,
    );
    let before = world.store.snapshot().unwrap();
    let rows = will_rows(&world.store);
    assert_eq!(
        rows.iter().map(|(qos, _)| *qos).collect::<Vec<_>>(),
        [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce]
    );
    drop(world);
    let store = reopened(&path);
    assert_eq!(will_rows(&store), rows);
    let after = store.snapshot().unwrap();
    assert_eq!(after.sessions, before.sessions);
    assert_eq!(after.sessions[&anonymous.session].owner, None);
    assert!(
        after
            .sessions
            .values()
            .filter(|record| record.client_id != b"anon")
            .filter(|record| record.client_id.starts_with(b"w"))
            .all(|record| record.owner.as_deref() == Some(&b"alice"[..]))
    );
    // The recovery inventory hands the owners to the core.
    let page = store.recover(None, 64).unwrap();
    let owners: Vec<_> = page
        .facts
        .as_slice()
        .iter()
        .filter_map(|fact| match fact {
            mqttiumd_contract::effects::RecoveredFact::Session {
                client_id, owner, ..
            } => Some((
                client_id.as_slice().to_vec(),
                owner.as_ref().map(|o| o.as_slice().to_vec()),
            )),
            _ => None,
        })
        .collect();
    assert!(owners.contains(&(b"anon".to_vec(), None)));
    assert!(owners.contains(&(b"w2".to_vec(), Some(b"alice".to_vec()))));
}

/// A schema-14 (plain) or schema-15 (pinned-certificate) file is refused by
/// both open paths with its version, before anything is written.
#[test]
fn a_schema_before_the_session_owner_is_refused() {
    assert_eq!((SCHEMA_VERSION, SECURE_SCHEMA_VERSION), (16, 17));
    let directory = Directory::new();
    for version in [14, 15] {
        let path = directory.database();
        drop(SqliteStore::create(&path, StoreIncarnation::new(1), fixture_limits()).unwrap());
        {
            let connection = rusqlite::Connection::open(&path).unwrap();
            connection
                .pragma_update(None, "user_version", version)
                .unwrap();
            connection
                .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
                .unwrap();
        }
        let bytes = std::fs::read(&path).unwrap();
        assert!(
            matches!(SqliteStore::open(&path), Err(OpenError::SchemaVersion(found)) if found == version)
        );
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
}

/// A retained Will refused at fire stays consumed after a reopen, and the
/// retained value of its topic is the one before it.
#[test]
fn a_refused_retained_will_stays_consumed_after_a_reopen() {
    let directory = Directory::new();
    let path = directory.database();
    let mut world = World::with_limits(
        &|incarnation, limits| SqliteStore::create(&path, incarnation, limits).unwrap(),
        limits(),
    );
    ownership_conformance::retained_will_refused_at_fire(&mut world);
    let before = world.store.snapshot().unwrap();
    drop(world);
    let after = reopened(&path).snapshot().unwrap();
    assert_eq!(after.wills, before.wills);
    assert_eq!(after.retained, before.retained);
    assert_eq!(after.accounts, before.accounts);
}
