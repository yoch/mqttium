//! The count of `room` against changes made without its lock, and against the
//! end of a connection that is given room.

use super::room::{Held, Holder, OWN, Room, Verdict};
use crate::sync::{AtomicBool, AtomicUsize, Mutex, Ordering};
use crate::wake::loom_tests::model_bounded;
use std::sync::Arc;
use std::time::Instant;

/// The parts of `Held` that the tests change, each on its own, as those of a
/// transport and of the core are.
struct Connection {
    read: AtomicUsize,
    room: AtomicUsize,
    whole: AtomicUsize,
    followed: AtomicBool,
    told: Mutex<Vec<Verdict>>,
}

impl Connection {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            read: AtomicUsize::new(0),
            room: AtomicUsize::new(0),
            whole: AtomicUsize::new(0),
            followed: AtomicBool::new(false),
            told: Mutex::new(Vec::new()),
        })
    }
}

impl Holder for Connection {
    fn held(&self) -> Held {
        Held {
            read: self.read.load(Ordering::Relaxed),
            room: self.room.load(Ordering::Relaxed),
            whole: self.whole.load(Ordering::Relaxed),
            ..Held::default()
        }
    }

    fn give(&self, length: usize) {
        self.room.store(length, Ordering::Relaxed);
    }

    fn followed(&self) -> &AtomicBool {
        &self.followed
    }

    fn tell(&self, verdict: Verdict) {
        self.told.lock().unwrap().push(verdict);
    }
}

/// The transport of a connection reads while the core admits what was whole:
/// whatever the order, the room counts what is left past what is its own, and
/// nothing once that is gone, which the core's change alone may do.
#[test]
fn loom_a_change_without_the_lock_is_counted() {
    for (read, past) in [(OWN, 0), (OWN + 1, 1)] {
        model_bounded(move || {
            let now = Instant::now();
            let room = Arc::new(Room::new(100 * OWN, 100 * OWN));
            let connection = Connection::new();
            room.settle(
                &connection,
                || now,
                |c| c.whole.store(OWN, Ordering::Relaxed),
            );
            let core = {
                let (room, connection) = (Arc::clone(&room), Arc::clone(&connection));
                loom::thread::spawn(move || {
                    room.settle(&connection, || now, |c| c.whole.store(0, Ordering::Relaxed));
                })
            };
            room.settle(
                &connection,
                || now,
                |c| c.read.store(read, Ordering::Relaxed),
            );
            core.join().unwrap();
            assert_eq!(room.count(), past);
            room.settle(
                &connection,
                || now,
                |c| c.read.store(OWN, Ordering::Relaxed),
            );
            assert_eq!(room.count(), 0);
            assert!(!connection.followed.load(Ordering::Relaxed));
            assert_eq!(Arc::strong_count(&connection), 1);
        });
    }
}

/// A connection ends while another one gives back the room that it waits for:
/// whether it has it or not, the next one has it in the end.
#[test]
fn loom_room_given_to_a_connection_that_ends_comes_back() {
    model_bounded(|| {
        let now = Instant::now();
        let room = Arc::new(Room::new(8 * OWN, 8 * OWN));
        let (first, ends, next) = (Connection::new(), Connection::new(), Connection::new());
        assert!(room.ask(&first, 9 * OWN, false, now, |_| {}));
        room.settle(
            &first,
            || now,
            |c| {
                c.whole.store(9 * OWN, Ordering::Relaxed);
                c.room.store(0, Ordering::Relaxed);
            },
        );
        assert!(!room.ask(&ends, 8 * OWN, false, now, |_| {}));
        assert!(!room.ask(&next, 8 * OWN, false, now, |_| {}));
        let core = {
            let (room, first) = (Arc::clone(&room), Arc::clone(&first));
            loom::thread::spawn(move || {
                room.settle(&first, || now, |c| c.whole.store(0, Ordering::Relaxed));
            })
        };
        room.leave(&ends, now, |c| c.room.store(0, Ordering::Relaxed));
        core.join().unwrap();
        assert_eq!(room.count(), 7 * OWN);
        assert_eq!(next.room.load(Ordering::Relaxed), 8 * OWN);
        assert!(next.told.lock().unwrap().contains(&Verdict::HasRoom));
        room.leave(&next, now, |c| c.room.store(0, Ordering::Relaxed));
        assert_eq!(room.count(), 0);
        assert_eq!(Arc::strong_count(&ends) + Arc::strong_count(&next), 2);
    });
}
