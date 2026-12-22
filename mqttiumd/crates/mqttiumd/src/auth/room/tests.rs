use super::*;
use std::net::Ipv4Addr;

fn source(n: u8) -> Option<IpAddr> {
    (n > 0).then(|| IpAddr::V4(Ipv4Addr::new(192, 0, 2, n)))
}

/// One address never fills the room, whatever the depth and the setting:
/// it has at most half of it, and never less than 64 places.
#[test]
fn one_address_has_at_most_half_of_the_room() {
    for depth in [0, 1, 2, 63, 64, 65, 300, 2_048, MAX_DEPTH, usize::MAX] {
        for per_source in 1..=64 {
            let bounds = Bounds::of(depth, per_source);
            assert!((MIN_WAITING..=MAX_DEPTH).contains(&bounds.total));
            assert!(bounds.per_source * 2 <= bounds.total, "{bounds:?}");
            assert!(bounds.per_source >= MIN_WAITING_PER_SOURCE, "{bounds:?}");
        }
    }
    let default = Bounds::of(300, super::super::pool::PER_SOURCE);
    assert_eq!((default.total, default.per_source), (600, 64));
}

/// The room against a plain reference: a list of the CONNECTs that wait,
/// each with its rank, and the addresses in turn. Every operation the
/// coordinator does, in an arbitrary order, leaves the same order of turns,
/// and every count exact.
#[test]
fn the_room_keeps_the_order_of_each_address_and_the_turns() {
    // A fixed linear congruential sequence: the run is the same every time.
    let mut state = 0x2545_f491_u64;
    let mut draw = |below: usize| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        usize::try_from(state >> 33).unwrap() % below
    };
    let connection = |rank: u64| ConnectionGeneration::new(rank + 1);
    let mut room = Room::default();
    let mut waiting: Vec<(u8, u64)> = Vec::new();
    let mut turns: Vec<u8> = Vec::new();
    // The CONNECTs given a place, which may give it up and wait again.
    let mut placed: Vec<(u8, u64)> = Vec::new();
    let mut rank = 0;
    let (mut returned, mut emptied) = (0, 0);
    for _ in 0..20_000 {
        match draw(5) {
            0 => {
                let from = u8::try_from(draw(4)).unwrap();
                room.push(source(from), connection(rank));
                if !turns.contains(&from) {
                    turns.push(from);
                }
                waiting.push((from, rank));
                rank += 1;
            }
            1 => {
                let oldest = turns
                    .first()
                    .and_then(|turn| waiting.iter().find(|(from, _)| from == turn).copied());
                assert_eq!(room.next(), oldest.map(|(_, rank)| connection(rank)));
                room.pop();
                if let Some(taken) = oldest {
                    waiting.retain(|other| *other != taken);
                    turns.remove(0);
                    if waiting.iter().any(|(from, _)| *from == taken.0) {
                        turns.push(taken.0);
                    }
                    placed.push(taken);
                }
            }
            2 => {
                room.pass();
                if !turns.is_empty() {
                    turns.rotate_left(1);
                }
            }
            3 if !placed.is_empty() => {
                let (from, rank) = placed.swap_remove(draw(placed.len()));
                room.put_back(source(from), connection(rank), |other| {
                    other.get() > rank + 1
                });
                if !turns.contains(&from) {
                    turns.insert(0, from);
                }
                waiting.push((from, rank));
                waiting.sort_unstable_by_key(|(_, rank)| *rank);
                returned += 1;
            }
            4 if !waiting.is_empty() => {
                let (from, rank) = waiting.remove(draw(waiting.len()));
                room.remove(source(from), connection(rank));
                if !waiting.iter().any(|(other, _)| *other == from) {
                    turns.retain(|other| *other != from);
                }
            }
            _ => {}
        }
        emptied += usize::from(waiting.is_empty());
        assert_eq!(room.total(), waiting.len());
        assert_eq!(room.is_empty(), waiting.is_empty());
        assert_eq!(room.sources(), turns.len());
        for from in 0..4 {
            let held = waiting.iter().filter(|(other, _)| *other == from).count();
            assert_eq!(room.held(source(from)), held);
        }
    }
    assert!(rank > 1_000 && returned > 1_000 && emptied > 10);
}

/// A CONNECT that waits no more, and one of an address without any, change
/// nothing when removed.
#[test]
fn removing_a_connect_that_does_not_wait_changes_nothing() {
    let mut room = Room::default();
    let [first, second] = [1, 2].map(ConnectionGeneration::new);
    room.push(source(1), first);
    room.remove(source(2), first);
    room.remove(source(1), second);
    assert_eq!((room.total(), room.next()), (1, Some(first)));
    room.pop();
    room.pop();
    room.pass();
    room.remove(source(1), first);
    assert!(room.is_empty() && room.next().is_none());
}
