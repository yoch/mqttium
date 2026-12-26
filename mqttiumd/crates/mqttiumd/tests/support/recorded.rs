//! Waiting for a record in the journal of a broker that still serves.

use std::time::{Duration, Instant};

/// What `look` finds in the journal, once it does. A thread of its own writes
/// the journal, so what a client sees may come before its record.
#[track_caller]
pub fn recorded<T>(what: &str, look: impl Fn() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(found) = look() {
            return found;
        }
        assert!(Instant::now() < deadline, "not in the journal: {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}
