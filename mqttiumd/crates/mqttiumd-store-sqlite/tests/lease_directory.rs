//! The writer lease binds the removal of a store's sidecars to the
//! directory it was taken in, not to the spelling of a path: a relative
//! name read after a change of working directory names another store.
//!
//! The working directory is the process's: the case runs in a child
//! process (this test binary, run again with the case selected), never in
//! the test binary's own process.

use std::path::{Path, PathBuf};
use std::process::Command;

use mqttiumd_store_sqlite::{acquire_writer_lock, remove_state_sidecars};

const CASE: &str = "MQTTIUMD_LEASE_DIRECTORY_CASE";
const NAME: &str = "state.sqlite";

fn sidecars(dir: &Path) -> [PathBuf; 2] {
    [
        dir.join(format!("{NAME}-wal")),
        dir.join(format!("{NAME}-shm")),
    ]
}

/// The child: takes the lease of the relative name in `a`, moves to `b`
/// and asks for the sidecars of the same relative name to be removed.
fn child(a: &Path, b: &Path) {
    std::env::set_current_dir(a).expect("into a");
    let lease = acquire_writer_lock(Path::new(NAME)).expect("the lease of a's store");
    std::env::set_current_dir(b).expect("into b");
    let _ = remove_state_sidecars(Path::new(NAME), &lease);
    drop(lease);
}

#[test]
fn a_lease_taken_in_one_directory_removes_no_sidecar_of_another() {
    if let Some(dirs) = std::env::var_os(CASE) {
        let dirs = PathBuf::from(dirs);
        child(&dirs.join("a"), &dirs.join("b"));
        return;
    }
    let root =
        std::env::temp_dir().join(format!("mqttiumd-lease-directory-{}", std::process::id()));
    let (a, b) = (root.join("a"), root.join("b"));
    std::fs::create_dir_all(&a).expect("a");
    std::fs::create_dir_all(&b).expect("b");
    for sidecar in sidecars(&b) {
        std::fs::write(&sidecar, b"live").expect("b's sidecar");
    }
    let status = Command::new(std::env::current_exe().expect("this test binary"))
        .args([
            "--exact",
            "a_lease_taken_in_one_directory_removes_no_sidecar_of_another",
            "--test-threads=1",
        ])
        .env(CASE, &root)
        .status()
        .expect("the child runs");
    assert!(status.success(), "the child completes");
    for sidecar in sidecars(&b) {
        assert!(
            sidecar.exists(),
            "{} survives a lease of another directory",
            sidecar.display()
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}

const OWN_CASE: &str = "MQTTIUMD_LEASE_OWN_DIRECTORY_CASE";

/// The child: takes the lease of the relative name in `a`, moves to `b`,
/// then renames `a` to `moved` and removes the sidecars through the path
/// that reaches the store's directory now.
fn own_child(root: &Path) {
    let (a, b, moved) = (root.join("a"), root.join("b"), root.join("moved"));
    std::env::set_current_dir(&a).expect("into a");
    let lease = acquire_writer_lock(Path::new(NAME)).expect("the lease of a's store");
    std::env::set_current_dir(&b).expect("into b");
    std::fs::rename(&a, &moved).expect("a moves");
    remove_state_sidecars(&moved.join(NAME), &lease).expect("the store's own sidecars");
    drop(lease);
}

#[test]
fn a_lease_removes_the_sidecars_of_its_own_directory_however_it_is_reached() {
    if let Some(root) = std::env::var_os(OWN_CASE) {
        own_child(Path::new(&root));
        return;
    }
    let root = std::env::temp_dir().join(format!(
        "mqttiumd-lease-own-directory-{}",
        std::process::id()
    ));
    let (a, b) = (root.join("a"), root.join("b"));
    std::fs::create_dir_all(&a).expect("a");
    std::fs::create_dir_all(&b).expect("b");
    for sidecar in sidecars(&a).into_iter().chain(sidecars(&b)) {
        std::fs::write(&sidecar, b"live").expect("a sidecar");
    }
    let status = Command::new(std::env::current_exe().expect("this test binary"))
        .args([
            "--exact",
            "a_lease_removes_the_sidecars_of_its_own_directory_however_it_is_reached",
            "--test-threads=1",
        ])
        .env(OWN_CASE, &root)
        .status()
        .expect("the child runs");
    assert!(status.success(), "the child completes");
    for sidecar in sidecars(&root.join("moved")) {
        assert!(!sidecar.exists(), "{} is removed", sidecar.display());
    }
    for sidecar in sidecars(&b) {
        assert!(sidecar.exists(), "{} survives", sidecar.display());
    }
    let _ = std::fs::remove_dir_all(&root);
}
