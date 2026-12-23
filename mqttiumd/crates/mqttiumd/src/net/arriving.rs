//! The memory of the packets that have not arrived whole, over every
//! connection, and which of them must end soon when it passes its limit.
//!
//! A client on a slow link may take minutes to send a long packet, so
//! nothing but its silence ends it (`Parser`, `PacketTime`). When such
//! packets hold more than their part of the memory, the largest ones, as
//! many as it takes, have `SHORT_PACKET_TIMEOUT` in all: they end whole, or
//! their connections close. One of them always keeps its time: a packet that
//! passes the limit alone may end. No socket is ever left unread to make
//! room: its packet could then not end.
//!
//! The transports' tasks do this among themselves, each change under one
//! lock: a packet changes at each doubling of its room and at its end.

use crate::sync::{AtomicBool, Mutex, Ordering};
use std::collections::BTreeMap;
use std::sync::Arc;

/// A packet with less room is not counted: its connection takes more.
pub(super) const COUNTED: usize = 4_096;

/// A connection, as the count sees it.
pub(crate) trait Holder {
    /// Its packet in progress is among those that must end soon. Written
    /// under the lock of the count; its task reads it.
    fn hurried(&self) -> &AtomicBool;
    /// Asks a run of its task, which then reads `hurried`.
    fn notify(&self);
}

/// The packets in progress and their limit.
pub(crate) struct Arriving<H = super::ConnCore> {
    limit: u64,
    held: Mutex<Held<H>>,
}

struct Held<H> {
    /// The room of every packet counted.
    total: u64,
    /// Of it, that of the packets that must end soon.
    hurried: u64,
    /// The others, by their room, then the address of their connection.
    others: BTreeMap<(usize, usize), Arc<H>>,
}

impl<H: Holder> Arriving<H> {
    pub(crate) fn new(limit: u64) -> Self {
        Self {
            limit,
            held: Mutex::new(Held {
                total: 0,
                hurried: 0,
                others: BTreeMap::new(),
            }),
        }
    }

    /// The packet in progress on `holder`, counted for `from` bytes, now has
    /// `room` bytes, none for a packet that ended; `begins`: it is another
    /// packet than the one counted. Returns what is counted from now on.
    pub(super) fn moves(&self, holder: &Arc<H>, from: usize, room: usize, begins: bool) -> usize {
        let to = if room < COUNTED { 0 } else { room };
        if from == 0 && to == 0 {
            return 0;
        }
        let key = |room| (room, Arc::as_ptr(holder) as usize);
        let mut hurry = Vec::new();
        {
            let mut held = self.held.lock().unwrap_or_else(|e| e.into_inner());
            let hurried = holder.hurried().load(Ordering::Relaxed);
            held.total -= from as u64;
            if hurried {
                held.hurried -= from as u64;
            } else if from > 0 {
                held.others.remove(&key(from));
            }
            let hurried = hurried && !begins && to > 0;
            holder.hurried().store(hurried, Ordering::Relaxed);
            held.total += to as u64;
            if hurried {
                held.hurried += to as u64;
            } else if to > 0 {
                held.others.insert(key(to), Arc::clone(holder));
            }
            while held.total - held.hurried > self.limit
                && held.others.len() > 1
                && let Some(((room, _), largest)) = held.others.pop_last()
            {
                held.hurried += room as u64;
                largest.hurried().store(true, Ordering::Relaxed);
                hurry.push(largest);
            }
        }
        for holder in hurry {
            holder.notify();
        }
        to
    }

    /// What the packets counted hold, and of it what must end soon (tests).
    #[cfg(test)]
    pub(super) fn held(&self) -> (u64, u64) {
        let held = self.held.lock().unwrap();
        let others: usize = held.others.keys().map(|(room, _)| room).sum();
        assert_eq!(held.total, held.hurried + others as u64);
        (held.total, held.hurried)
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use crate::sync::AtomicU64;

    const KIB: usize = 1_024;

    #[derive(Default)]
    struct Connection {
        hurried: AtomicBool,
        notified: AtomicU64,
    }

    impl Holder for Connection {
        fn hurried(&self) -> &AtomicBool {
            &self.hurried
        }

        fn notify(&self) {
            assert!(self.hurried.load(Ordering::Relaxed), "asked for nothing");
            self.notified.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Connections and what the count was told of each packet.
    struct Bench {
        arriving: Arriving<Connection>,
        connections: Vec<(Arc<Connection>, usize)>,
    }

    impl Bench {
        fn new(limit: usize, connections: usize) -> Self {
            Self {
                arriving: Arriving::new(limit as u64),
                connections: (0..connections)
                    .map(|_| (Arc::new(Connection::default()), 0))
                    .collect(),
            }
        }

        fn moves(&mut self, index: usize, room: usize, begins: bool) {
            let (connection, counted) = &mut self.connections[index];
            *counted = self.arriving.moves(connection, *counted, room, begins);
        }

        fn hurried(&self) -> Vec<usize> {
            (0..self.connections.len())
                .filter(|&index| self.connections[index].0.hurried.load(Ordering::Relaxed))
                .collect()
        }
    }

    /// Past the limit, the largest packets must end soon, as few as it
    /// takes, and each of their tasks is asked to run once. The next packet
    /// of the same connection has its whole time again, and a small one is
    /// not counted.
    #[test]
    fn the_largest_packets_end_soon_past_the_limit_and_no_other() {
        let mut bench = Bench::new(1_000 * KIB, 5);
        for (index, room) in [100, 300, 200, 400].into_iter().enumerate() {
            bench.moves(index, room * KIB, true);
        }
        assert_eq!(bench.arriving.held(), (1_000 * KIB as u64, 0));
        assert!(bench.hurried().is_empty());
        // 1,100 KiB: without the largest, 700 have their whole time.
        bench.moves(0, 200 * KIB, false);
        assert_eq!(bench.hurried(), [3]);
        assert_eq!(
            bench.arriving.held(),
            (1_100 * KIB as u64, 400 * KIB as u64)
        );
        // It still grows, and takes nothing from the others.
        bench.moves(3, 800 * KIB, false);
        assert_eq!(bench.hurried(), [3]);
        // It ends and another begins, in the same turn.
        bench.moves(3, 10 * KIB, true);
        assert!(bench.hurried().is_empty());
        assert_eq!(bench.arriving.held(), (710 * KIB as u64, 0));
        // Two must end soon for one long packet.
        bench.moves(0, 600 * KIB, false);
        bench.moves(2, 700 * KIB, false);
        assert_eq!(bench.hurried(), [0, 2]);
        // What is left passes the limit alone: it keeps its time.
        bench.moves(3, 0, true);
        bench.moves(1, 2_000 * KIB, false);
        assert_eq!(bench.hurried(), [0, 2]);
        bench.moves(4, COUNTED - 1, true);
        assert_eq!(bench.connections[4].1, 0);
        for index in 0..5 {
            bench.moves(index, 0, true);
        }
        assert_eq!(bench.arriving.held(), (0, 0));
        let asked = |index: usize| bench.connections[index].0.notified.load(Ordering::Relaxed);
        assert_eq!([0, 1, 2, 3, 4].map(asked), [1, 0, 1, 1, 0]);
        assert!(bench.hurried().is_empty());
        assert_eq!(Arc::strong_count(&bench.connections[0].0), 1);
    }

    /// Any order of growths and ends keeps the count equal to the packets
    /// it was told of, and those that do not end soon under the limit; none
    /// ends soon while all of them hold less.
    #[test]
    fn the_count_follows_its_packets_in_any_order() {
        const LIMIT: usize = 4 * KIB * KIB;
        let mut bench = Bench::new(LIMIT, 40);
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut random = |below: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % below as u64) as usize
        };
        let mut rooms = [0_usize; 40];
        for step in 0..20_000 {
            let index = random(40);
            let begins = rooms[index] == 0 || random(4) == 0;
            let room = match random(3) {
                0 => 0,
                _ if begins => random(64 * KIB) + 1,
                _ => (2 * rooms[index]).min(KIB * KIB),
            };
            let before = bench.hurried();
            bench.moves(index, room, begins);
            rooms[index] = if room < COUNTED { 0 } else { room };
            let hurried = bench.hurried();
            let total = rooms.iter().sum::<usize>() as u64;
            let soon = hurried.iter().map(|&index| rooms[index]).sum::<usize>() as u64;
            assert_eq!(bench.arriving.held(), (total, soon), "step {step}");
            assert!(total - soon <= LIMIT as u64, "step {step}");
            if total <= LIMIT as u64 {
                assert!(
                    hurried.iter().all(|index| before.contains(index)),
                    "step {step}: a packet ends soon with room left"
                );
            }
        }
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use super::*;
    use crate::sync::AtomicUsize;
    use crate::wake::loom_tests::model_bounded;

    /// A connection whose task reads its mark when it is asked to run.
    struct Connection {
        hurried: AtomicBool,
        asked: AtomicUsize,
    }

    impl Holder for Connection {
        fn hurried(&self) -> &AtomicBool {
            &self.hurried
        }

        // `Link::notify` and the run that takes it (`reactor::run_wanted`,
        // `run_taken`), whose own harnesses are in `reactor`.
        fn notify(&self) {
            self.asked.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn connection() -> Arc<Connection> {
        Arc::new(Connection {
            hurried: AtomicBool::new(false),
            asked: AtomicUsize::new(0),
        })
    }

    /// Two packets that fill the limit grow at once, and one of them may
    /// end and leave its place to another. Whatever the order, the count is
    /// right, a packet marked has its task asked to run after the mark, and
    /// the mark never passes to the packet that follows it.
    #[test]
    fn loom_growths_and_an_end_leave_the_count_and_the_marks_right() {
        const HALF: usize = 8_192;
        model_bounded(|| {
            let arriving = Arc::new(Arriving::new(2 * HALF as u64));
            let (ends, grows) = (connection(), connection());
            let first = arriving.moves(&ends, 0, HALF, true);
            let second = arriving.moves(&grows, 0, HALF, true);
            let other = {
                let (arriving, grows) = (Arc::clone(&arriving), Arc::clone(&grows));
                loom::thread::spawn(move || arriving.moves(&grows, second, 3 * HALF, false))
            };
            let first = arriving.moves(&ends, first, 2 * HALF, false);
            let first = arriving.moves(&ends, first, HALF, true);
            // The task that ended its packet reads its own mark next.
            let marked = ends.hurried.load(Ordering::Relaxed);
            let second = other.join().unwrap();
            assert!(!marked && !ends.hurried.load(Ordering::Relaxed));
            assert!(grows.hurried.load(Ordering::Relaxed));
            assert!(grows.asked.load(Ordering::Acquire) == 1);
            assert_eq!(arriving.held(), (4 * HALF as u64, 3 * HALF as u64));
            assert_eq!(arriving.moves(&ends, first, 0, true), 0);
            assert_eq!(arriving.moves(&grows, second, 0, true), 0);
            assert_eq!(arriving.held(), (0, 0));
        });
    }
}
