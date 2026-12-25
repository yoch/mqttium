//! Where SQLite writes its temporary files. The process has one directory for
//! them, so this file has one test.
#![cfg(target_os = "linux")]

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use mqttiumd_contract::command::{Command, FrozenRecipe, Recipe};
use mqttiumd_contract::packet::Qos;
use mqttiumd_contract::session::{SessionAction, SessionEndReason, SessionGuard, SessionLifecycle};
use mqttiumd_lab::store::conformance::{World, fixture_limits, operation_id};
use mqttiumd_store_api::{AdminCommand, Applied, DurableStore, Limits};
use mqttiumd_store_sqlite::kill_points::KillPoint;
use mqttiumd_store_sqlite::{SqliteStore, keep_temporary_files_beside};

/// The directories of the files that this process has open and that no name
/// leads to any more.
fn without_a_name() -> BTreeSet<PathBuf> {
    let open = std::fs::read_dir("/proc/self/fd").expect("descriptors");
    open.filter_map(|descriptor| std::fs::read_link(descriptor.ok()?.path()).ok())
        .filter(|file| file.to_string_lossy().ends_with(" (deleted)"))
        .filter_map(|file| file.parent().map(PathBuf::from))
        .collect()
}

/// The second command of a group ends a session with routes on many pages.
/// SQLite keeps those pages as they were, in a file once they are many: it is
/// beside the store.
#[test]
fn the_pages_kept_for_a_group_stay_in_the_directory_of_its_store() {
    let directory =
        std::env::temp_dir().join(format!("mqttiumd-temporary-files-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir(&directory).expect("directory");
    let directory = directory.canonicalize().expect("directory");
    let path = directory.join("store.sqlite");
    keep_temporary_files_beside(&path).expect("a directory that can be written");
    let limits = Limits {
        max_topic_bytes: 1_024,
        ..fixture_limits()
    };
    let create = |incarnation, limits| SqliteStore::create(&path, incarnation, limits);
    let mut world = World::with_limits(
        &|incarnation, limits| create(incarnation, limits).expect("store"),
        limits,
    );
    for route in 0..200 {
        let added = world.store.admin(AdminCommand::AddRoute {
            topic: format!("{route:01000}").into_bytes(),
            session: world.b,
            qos: Qos::AtLeastOnce,
        });
        assert!(added.is_ok(), "{added:?}");
    }
    world.route_revision = world.store.snapshot().expect("state").route_revision;
    let seen = Arc::new(Mutex::new(BTreeSet::new()));
    let sink = Arc::clone(&seen);
    let look = move |point| {
        if point == KillPoint::CommitPrepared {
            sink.lock().expect("sink").extend(without_a_name());
        }
    };
    world
        .store
        .set_kill_hook(Some(Box::new(look)))
        .expect("hook");
    let end = SessionAction::Close {
        guard: SessionGuard {
            session: world.b,
            opened_by: None,
        },
        reason: SessionEndReason::Disconnect,
    };
    let end = Command {
        recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation_id(world.epoch, 2),
            action: end,
        }))
        .expect("well formed"),
        payload: None,
        digest: None,
    };
    let message = world.admission(1, 7, b"message", &[world.c]);
    let applied = world.store.apply_group(&[&message, &end]).expect("group");
    assert!(applied.iter().all(Applied::committed_now), "{applied:?}");
    let seen = seen.lock().expect("sink").clone();
    assert_eq!(seen, BTreeSet::from([directory.clone()]));
    drop(world);
    let _ = std::fs::remove_dir_all(&directory);
}
