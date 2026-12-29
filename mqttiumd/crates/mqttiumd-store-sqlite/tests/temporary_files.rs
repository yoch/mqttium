//! Where SQLite writes its temporary files. The process has one directory for
//! them, so this file has one test.
#![cfg(target_os = "linux")]

use std::collections::BTreeSet;
use std::path::PathBuf;

use mqttiumd_store_sqlite::keep_temporary_files_beside;

/// The directories of the files that this process has open and that no name
/// leads to any more.
fn without_a_name() -> BTreeSet<PathBuf> {
    let open = std::fs::read_dir("/proc/self/fd").expect("descriptors");
    open.filter_map(|descriptor| std::fs::read_link(descriptor.ok()?.path()).ok())
        .filter(|file| file.to_string_lossy().ends_with(" (deleted)"))
        .filter_map(|file| file.parent().map(PathBuf::from))
        .collect()
}

/// SQLite sorts many rows in a file: it is beside the store, for every
/// connection of the process.
#[test]
fn the_rows_that_are_sorted_stay_in_the_directory_of_the_store() {
    let directory =
        std::env::temp_dir().join(format!("mqttiumd-temporary-files-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir(&directory).expect("directory");
    let directory = directory.canonicalize().expect("directory");
    keep_temporary_files_beside(&directory.join("store.sqlite"))
        .expect("a directory that can be written");

    let conn = rusqlite::Connection::open_in_memory().expect("a connection");
    let mut sorted = conn
        .prepare(
            "WITH RECURSIVE number(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM number LIMIT 10000)
             SELECT printf('%01000d', n) AS topic FROM number ORDER BY topic DESC",
        )
        .expect("a statement");
    let mut rows = sorted.query([]).expect("rows");
    assert!(rows.next().expect("the last topic").is_some());
    assert_eq!(without_a_name(), BTreeSet::from([directory.clone()]));
    let _ = std::fs::remove_dir_all(&directory);
}
