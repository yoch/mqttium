//! The writer lease asks of the store's directory only what the SQLite
//! store itself needs: an operator may grant write and search permission
//! on it without the permission to list it, and the store opens there.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;

use mqttiumd_lab::store::conformance::World;
use mqttiumd_lab::store::durable::DurableStore;
use mqttiumd_store_sqlite::SqliteStore;

/// Restores the directory's mode, then removes it, whatever the outcome.
struct Root(PathBuf);

impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::set_permissions(self.0.join("db"), PermissionsExt::from_mode(0o700));
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_store_reopens_in_a_directory_it_may_search_and_write_but_not_list() {
    let root = Root(std::env::temp_dir().join(format!(
        "mqttiumd-lease-permissions-{}",
        std::process::id()
    )));
    let dir = root.0.join("db");
    std::fs::create_dir_all(&dir).expect("the store's directory");
    let path = dir.join("store.sqlite");
    let mut world = World::new(&|incarnation, limits| {
        SqliteStore::create(&path, incarnation, limits).expect("created")
    });
    let command = world.admission(1, 7, b"payload", &[world.b]);
    assert!(world.store.apply(&command).committed_now(), "committed");
    drop(world);

    std::fs::set_permissions(&dir, PermissionsExt::from_mode(0o300)).expect("write and search");
    if std::fs::read_dir(&dir).is_ok() {
        eprintln!(
            "SKIPPED: this user lists a directory without read permission (root or \
             CAP_DAC_READ_SEARCH); the case needs an unprivileged user"
        );
        return;
    }
    let store = SqliteStore::open(&path);
    assert!(
        store.is_ok(),
        "the store reopens without permission to list its directory: {:?}",
        store.err()
    );
}
