//! What is no file of a store is refused, and left as it is.

use mqttiumd_lab::store::conformance::accounts_match_what_is_held;
use mqttiumd_store_api::ReadError;
use mqttiumd_store_sqlite::{OpenError, SCHEMA_VERSION, SECURE_SCHEMA_VERSION, inspect};
use mqttiumd_store_volatile::Contents;

use super::{Files, start, states};

#[test]
fn another_schema_version_is_refused_and_its_file_is_unchanged() {
    assert_eq!((SCHEMA_VERSION, SECURE_SCHEMA_VERSION), (24, 25));
    let files = Files::of(&states::sessions());
    for version in (0..SCHEMA_VERSION).chain([SECURE_SCHEMA_VERSION, SECURE_SCHEMA_VERSION + 1]) {
        let conn = rusqlite::Connection::open(files.path()).expect("the file");
        conn.pragma_update(None, "user_version", version)
            .expect("set");
        drop(conn);
        let before = files.bytes();
        assert_eq!(inspect(&files.path()), Err(ReadError::InvalidData));
        let refused = start(&files.path(), states::limits(), Contents::InMemory);
        assert!(
            matches!(refused, Err(OpenError::SchemaVersion(found)) if found == version),
            "{version}: {refused:?}"
        );
        assert!(files.bytes() == before, "{version}");
    }
}

#[test]
fn earlier_schema_refusal_preserves_main_and_uncheckpointed_wal_bytes() {
    for version in [1, 2, 3] {
        let files = Files::new();
        let raw = rusqlite::Connection::open(files.path()).expect("a file");
        raw.execute_batch(&format!(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; PRAGMA user_version={version}; \
             CREATE TABLE old_store(one INTEGER PRIMARY KEY, contents BLOB); \
             INSERT INTO old_store VALUES(1, x'01020304');"
        ))
        .expect("written");
        let log = || std::fs::read(files.sidecar("-wal")).expect("its log");
        let before = (files.bytes(), log());
        assert!(!before.1.is_empty());
        for _ in 0..2 {
            let refused = start(&files.path(), states::limits(), Contents::InMemory);
            assert!(
                matches!(refused, Err(OpenError::SchemaVersion(found)) if found == version),
                "{refused:?}"
            );
            assert!((files.bytes(), log()) == before);
        }
        drop(raw);
    }
}

#[test]
fn a_missing_file_is_unavailable_and_is_not_created() {
    let files = Files::new();
    assert_eq!(inspect(&files.path()), Err(ReadError::Unavailable));
    let refused = start(&files.path(), states::limits(), Contents::InMemory)
        .expect_err("an existing store is required");
    assert_eq!(refused.read_error(), ReadError::Unavailable);
    assert!(!files.path().exists());
}

/// A page may be damaged where a start reads nothing: `PRAGMA quick_check` reads
/// them all.
#[test]
fn a_damaged_file_is_refused_at_restart() {
    let files = Files::of(&states::sessions());
    let conn = rusqlite::Connection::open(files.path()).expect("the file");
    let page: u32 = conn
        .query_row(
            "SELECT pageno FROM dbstat WHERE name = 'sessions' ORDER BY pageno LIMIT 1",
            [],
            |row| row.get(0),
        )
        .expect("the page of the sessions");
    let size: u32 = conn
        .query_row("PRAGMA page_size", [], |row| row.get(0))
        .expect("page size");
    drop(conn);
    let mut bytes = files.bytes();
    // The page type byte: no valid b-tree page has type 0xFF.
    bytes[((page - 1) * size) as usize] = 0xFF;
    std::fs::write(files.path(), &bytes).expect("damaged");
    match start(&files.path(), states::limits(), Contents::InMemory) {
        Err(OpenError::Integrity(found)) => {
            assert!(found.contains(&format!("page {page}")), "{found}");
        }
        other => panic!("a damaged file was opened: {other:?}"),
    }
}

/// A row that is missing whole is no damage for SQLite: the comparison of the
/// states and of the accounts, which the kill tests make, finds it.
#[test]
fn the_comparison_of_states_detects_a_missing_copy_in_a_sound_file() {
    let complete = states::message(1);
    let files = Files::of(&complete);
    assert_eq!(inspect(&files.path()).as_ref(), Ok(&complete));
    files.change("DELETE FROM obligations");
    let partial = inspect(&files.path()).expect("each row is sound");
    assert_ne!(partial, complete);
    assert!(accounts_match_what_is_held(&partial).is_err());
}
