//! What a file must be to be read, and what is left of it when a writer stops.
//!
//! The states come from the reference store (`MemoryStore`). A file is read as
//! an inspector does (`inspect`) and as a start does, by the log store.

mod changes;
mod damages;
mod refusals;
mod starts;
mod states;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use mqttiumd_lab::store::conformance::INCARNATION;
use mqttiumd_store_api::{DurableState, Limits};
use mqttiumd_store_sqlite::{OpenError, acquire_writer_lock, save_state_atomic};
use mqttiumd_store_volatile::{Contents, LogStore};

/// The directory of one store, removed with it.
struct Files(PathBuf);

impl Files {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("mqttiumd-file-{}-{number}", std::process::id());
        let directory = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a directory");
        Self(directory)
    }

    /// Those of a store that holds `state`.
    fn of(state: &DurableState) -> Self {
        let files = Self::new();
        let lease = acquire_writer_lock(&files.path()).expect("the lease");
        save_state_atomic(&files.path(), state, None, &lease).expect("the state is written");
        files
    }

    fn path(&self) -> PathBuf {
        self.0.join("store.sqlite")
    }

    fn sidecar(&self, end: &str) -> PathBuf {
        self.0.join(format!("store.sqlite{end}"))
    }

    fn bytes(&self) -> Vec<u8> {
        std::fs::read(self.path()).expect("the file")
    }

    /// Changes rows, which SQLite then finds sound.
    fn change(&self, sql: &str) {
        let conn = rusqlite::Connection::open(self.path()).expect("the file");
        let sql = format!("PRAGMA ignore_check_constraints = ON; {sql}");
        conn.execute_batch(&sql).expect(&sql);
        assert!(conn.total_changes() > 0, "it changes nothing: {sql}");
        let found: String = conn
            .query_row("PRAGMA quick_check", [], |row| row.get(0))
            .expect("the check runs");
        assert_eq!(found, "ok", "{sql}");
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Starts a store on the file at `path`.
fn start(path: &Path, limits: Limits, contents: Contents) -> Result<LogStore, OpenError> {
    LogStore::open_with_contents(path, INCARNATION, limits, None, true, contents)
}
