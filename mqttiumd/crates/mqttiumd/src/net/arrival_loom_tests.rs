//! Loom harnesses of the places for handshakes (ADR 0072). A connection's
//! task asks for a place and may leave, the task of another gives one back,
//! and the coordinator closes a connection that has not asked. Everything
//! here is the product's but the connections, which count what they are told.
//!
//! Bounds: two or three threads, one place, two connections. The property: no
//! place is lost or given twice, and nobody waits while one is free.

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

    fn placed(&self) {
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

/// A record becomes whole, the only place is given back, and the coordinator
/// closes the connection for a newcomer, at the same time.
#[test]
fn loom_a_connection_has_a_place_or_gives_way() {
    model(|| {
        let (places, silent) = (taken(), Told::silent());
        let end = on_a_thread(&places, |places| places.give_back());
        let asks = Arc::clone(&silent);
        let ask = on_a_thread(&places, move |places| places.ask(&asks));
        let gave_way = places.give_way(&silent);
        end.join().unwrap();
        ask.join().unwrap();
        let expected = if gave_way {
            (GIVING_WAY, (0, 0))
        } else {
            (PLACED, (1, 0))
        };
        assert_eq!((silent.0.get(), places.taken_and_waiting()), expected);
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
