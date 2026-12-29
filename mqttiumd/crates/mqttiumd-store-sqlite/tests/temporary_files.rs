//! Where SQLite writes its temporary files. The process has one directory for
//! them, so this file has one test.
#![cfg(target_os = "linux")]

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use mqttiumd_contract::packet::Qos;
use mqttiumd_contract::pubsub::SubscriptionOptions;
use mqttiumd_lab::store::conformance::World;
use mqttiumd_lab::store::durable::MemoryStore;
use mqttiumd_store_api::progress::Progress;
use mqttiumd_store_api::{DurableStore, RouteTarget};
use mqttiumd_store_sqlite::{acquire_writer_lock, keep_temporary_files_beside, save_state_atomic};

/// The directories of the files that this process has open and that no name
/// leads to any more.
fn without_a_name() -> BTreeSet<PathBuf> {
    let open = std::fs::read_dir("/proc/self/fd").expect("descriptors");
    open.filter_map(|descriptor| std::fs::read_link(descriptor.ok()?.path()).ok())
        .filter(|file| file.to_string_lossy().ends_with(" (deleted)"))
        .filter_map(|file| file.parent().map(PathBuf::from))
        .collect()
}

/// The indexes of an image are built after its rows. SQLite sorts the topics of
/// many routes in a file: it is beside the store.
#[test]
fn the_rows_of_an_index_that_is_built_stay_in_the_directory_of_its_store() {
    let directory =
        std::env::temp_dir().join(format!("mqttiumd-temporary-files-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir(&directory).expect("directory");
    let directory = directory.canonicalize().expect("directory");
    let path = directory.join("store.sqlite");
    keep_temporary_files_beside(&path).expect("a directory that can be written");

    let world = World::new(&MemoryStore::create);
    let mut state = world.store.snapshot().expect("a sound state");
    for route in 0..10_000 {
        let target = RouteTarget {
            session: world.b,
            qos: Qos::AtLeastOnce,
            options: SubscriptionOptions::DEFAULT,
            identifier: None,
        };
        let topic = format!("{route:01000}").into_bytes();
        state.routes.insert(topic, vec![target]);
    }
    let seen = Arc::new(Mutex::new(BTreeSet::new()));
    let sink = Arc::clone(&seen);
    let work = Progress::telling(Arc::new(AtomicBool::new(false)), move || {
        sink.lock().expect("sink").extend(without_a_name());
    });
    let lease = acquire_writer_lock(&path).expect("the lease");
    work.watch(|| save_state_atomic(&path, &state, None, &lease))
        .expect("written");
    let seen = seen.lock().expect("sink").clone();
    assert_eq!(seen, BTreeSet::from([directory.clone()]));
    let _ = std::fs::remove_dir_all(&directory);
}
