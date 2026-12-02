//! `UnknownCause::attempt_may_have_committed` describes the attempt that
//! answered, never the operation: an operation an earlier attempt committed
//! is answered undecided, with a cause that says this attempt wrote
//! nothing, when the read of its receipt fails.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use mqttiumd_contract::outcome::{StoreOutcome, StoreReply};
use mqttiumd_lab::store::conformance::World;
use mqttiumd_store_api::{DurableStore, ReadError, UnknownCause};
use mqttiumd_store_sqlite::SqliteStore;

static NEXT: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-attempt-diagnostics-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("isolated directory");
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_failed_receipt_read_of_a_committed_operation_says_this_attempt_wrote_nothing() {
    let dir = TempDir::new("receipt-read");
    let path = dir.0.join("store.sqlite");
    let mut world = World::new(&|incarnation, limits| {
        SqliteStore::create(&path, incarnation, limits).expect("created")
    });
    let command = world.admission(1, 7, b"payload", &[world.b]);
    assert!(
        world.store.apply(&command).committed_now(),
        "committed once"
    );
    drop(world);
    // The receipt of the committed operation no longer decodes.
    rusqlite::Connection::open(&path)
        .expect("raw")
        .execute("UPDATE operations SET decision = 99", [])
        .expect("damaged");
    let mut store = SqliteStore::open(&path).expect("the file is sound, a value is not");
    let again = store.apply(&command);
    assert_eq!(
        again.reply(),
        StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
        "{again:?}"
    );
    let cause = again
        .unknown_cause()
        .expect("an undecided answer names a cause");
    assert_eq!(cause, UnknownCause::Read(ReadError::InvalidData));
    assert!(
        !cause.attempt_may_have_committed(),
        "this attempt wrote nothing, although an earlier one committed"
    );
}
