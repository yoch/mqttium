//! Loom harnesses of the places for handshakes (ADR 0072). A connection's
//! task asks for a place, is late, and may leave, the task of another gives a
//! place back, and the coordinator takes the room of a late connection.
//! Everything here is the product's but the connections, which count what they
//! are told.
//!
//! Bounds: two or three threads, one place, two connections. The property: no
//! place is lost or given twice, nobody waits while one is free, and a late
//! connection has a place or loses its room, never both.

use super::*;
use crate::delivery_shard::loom_tests::model;

struct Told(Stage, AtomicU32);

impl Told {
    fn silent() -> Arc<Self> {
        Arc::new(Self(Stage::new(true), AtomicU32::new(0)))
    }

    fn told(&self) -> u32 {
        self.1.load(Ordering::Relaxed)
    }
}

impl Candidate for Told {
    fn stage(&self) -> &Stage {
        &self.0
    }

    fn number(&self) -> u64 {
        1
    }

    fn decided(&self) {
        self.1.fetch_add(1, Ordering::Relaxed);
    }
}

/// One place, taken by a connection whose task then gives it back.
fn taken() -> Arc<Places<Told>> {
    let places = Places::new(1);
    places.ask(&Told::silent());
    places
}

fn on_a_thread(
    places: &Arc<Places<Told>>,
    act: impl FnOnce(&Places<Told>) + Send + 'static,
) -> loom::thread::JoinHandle<()> {
    let places = Arc::clone(places);
    loom::thread::spawn(move || act(&places))
}

/// What the places hold once `late`, which asked, has a place or lost its room:
/// the first when the coordinator took none.
fn decided_once(places: &Places<Told>, late: &Told, taken: Option<u64>) {
    let (stage, held) = match taken {
        None => (PLACED, 1),
        Some(number) => {
            assert_eq!((number, late.told()), (1, 1));
            (TAKEN, 0)
        }
    };
    assert_eq!(late.0.get(), stage);
    assert_eq!((places.taken_and_waiting(), places.late()), ((held, 0), 0));
}

/// The record of a late connection becomes whole, the only place is given back
/// and the coordinator takes a room, at the same time: the connection has the
/// place, or the coordinator its room.
#[test]
fn loom_a_late_connection_has_a_place_or_loses_its_room() {
    model(|| {
        let (places, late) = (taken(), Told::silent());
        places.is_late(&late);
        let end = on_a_thread(&places, |places| places.give_back());
        let asks = Arc::clone(&late);
        let ask = on_a_thread(&places, move |places| places.ask(&asks));
        let room = places.take_room();
        end.join().unwrap();
        ask.join().unwrap();
        decided_once(&places, &late, room);
    });
}

/// A late connection waits for the only place, which is given back while the
/// coordinator takes a room, twice: one of them has the connection, once.
#[test]
fn loom_the_place_given_as_the_room_is_taken() {
    model(|| {
        let (places, late) = (taken(), Told::silent());
        places.is_late(&late);
        places.ask(&late);
        let end = on_a_thread(&places, |places| places.give_back());
        let rooms = [places.take_room(), places.take_room()];
        end.join().unwrap();
        assert_eq!(rooms[1], None);
        assert_eq!(late.told(), 1);
        decided_once(&places, &late, rooms[0]);
    });
}

/// A client is late as the coordinator looks for a room, and leaves as it takes
/// one: nothing of it stays, and its room is taken once at the most.
#[test]
fn loom_a_late_connection_that_leaves_has_no_room_to_take() {
    model(|| {
        let (places, late) = (Places::new(1), Told::silent());
        let task = Arc::clone(&late);
        let task = on_a_thread(&places, move |places| {
            places.is_late(&task);
            places.leave(&task);
        });
        let rooms = [places.take_room(), places.take_room()];
        task.join().unwrap();
        assert_eq!(late.0.get() == TAKEN, rooms.iter().any(Option::is_some));
        assert!(rooms.iter().flatten().count() <= 1);
        assert_eq!((places.taken_and_waiting(), places.late()), ((0, 0), 0));
    });
}

/// The first that waits leaves while the only place is given back: the one
/// behind it has the place, and is told once.
#[test]
fn loom_a_place_given_to_one_that_leaves_goes_to_the_next() {
    model(|| {
        let (places, first, second) = (taken(), Told::silent(), Told::silent());
        places.ask(&first);
        places.ask(&second);
        let end = on_a_thread(&places, |places| places.give_back());
        places.leave(&first);
        end.join().unwrap();
        assert_eq!((second.0.get(), second.told()), (PLACED, 1));
        assert_eq!(places.taken_and_waiting(), (1, 0));
    });
}
