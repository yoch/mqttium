//! What a client acknowledges does the same in the window of a connection
//! (`contract::window`), whose messages have no row, and in the rows of a
//! session that outlives it.
use super::any_order::World;
use super::*;
use crate::contract::window::{Acknowledged, Acknowledgement, Window};
use alloc::collections::BTreeMap;

/// The numbers of the messages that the client was sent, and of those that it
/// was sent the PUBREL of.
type Sent = (Vec<u16>, Vec<u16>);
type Names = BTreeMap<u16, OutboundPacketId>;

/// The owner, its store and the wire do all that they can. Returns what the
/// client was sent.
fn from_the_rows(world: &mut World, names: &mut Names) -> Sent {
    let had = world.arrived.len() - world.unanswered.len();
    loop {
        world.stored(0);
        if world.frames.is_empty() && world.releases.is_empty() {
            break;
        }
        while !world.frames.is_empty() {
            world.write();
        }
        world.release();
    }
    let sent = world.arrived[had..].to_vec();
    for (number, (id, _)) in sent.iter().zip(world.unanswered.drain(..)) {
        names.insert(*number, id);
    }
    let of = |id| names.iter().find(|(_, held)| **held == id).unwrap().0;
    let released = world.released.drain(..).map(of).copied().collect();
    (sent, released)
}

fn said_to(world: &mut World, said: Acknowledgement, packet_id: OutboundPacketId, reason: u8) {
    world.received(match said {
        Acknowledgement::Puback => InboundPacket::Puback { packet_id, reason },
        Acknowledgement::Pubrec | Acknowledgement::Pubcomp => InboundPacket::Qos2Ack {
            kind: if said == Acknowledgement::Pubrec {
                Qos2Ack::Pubrec
            } else {
                Qos2Ack::Pubcomp
            },
            packet_id,
            reason,
        },
    });
}

#[test]
fn a_window_answers_a_client_as_the_rows_of_a_stored_session() {
    let (mut over, mut released, mut ignored, mut waited) = (0, 0, 0, 0);
    for seed in 1..=80u64 {
        let mut seed = seed;
        let mut random = move |below: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            (seed >> 33) % below
        };
        let size = [1, 2, 5, 20][random(4) as usize];
        let mut world = World::new(Qos::ExactlyOnce, size);
        let mut window = Window::new(size);
        let (mut in_rows, mut in_window) = (Names::new(), Names::new());
        for _ in 0..80 {
            let mut expected = Sent::default();
            let number = u16::try_from(world.published.len() + 1).unwrap();
            if number <= 40 && random(3) == 0 {
                let exactly_once = random(2) == 0;
                world.qos = if exactly_once {
                    Qos::ExactlyOnce
                } else {
                    Qos::AtLeastOnce
                };
                world.publish();
                if let Some((id, number)) = window.enter(exactly_once, number) {
                    in_window.insert(number, id);
                    expected.0.push(number);
                }
                waited = waited.max(window.waiting());
            } else {
                let (said, reasons) = [
                    (Acknowledgement::Puback, [0, 0x10, 0x87]),
                    (Acknowledgement::Pubrec, [0, 0x10, 0x87]),
                    (Acknowledgement::Pubcomp, [0, 0x92, 0]),
                ][random(3) as usize];
                let reason = reasons[random(3) as usize];
                let held = random(in_window.len() as u64 + 1) as usize;
                let Some((&number, &id)) = in_window.iter().nth(held) else {
                    let unknown = OutboundPacketId::new(200).unwrap();
                    said_to(&mut world, said, unknown, reason);
                    let answer = window.acknowledge(said, unknown, reason);
                    assert_eq!(answer, Acknowledged::Ignored);
                    let sent = from_the_rows(&mut world, &mut in_rows);
                    assert_eq!(sent, Sent::default());
                    continue;
                };
                said_to(&mut world, said, in_rows[&number], reason);
                match window.acknowledge(said, id, reason) {
                    Acknowledged::Over => {
                        over += 1;
                        in_window.remove(&number);
                        in_rows.remove(&number);
                        while let Some((id, number)) = window.next_ready() {
                            in_window.insert(number, id);
                            expected.0.push(number);
                        }
                    }
                    Acknowledged::Release => {
                        released += 1;
                        expected.1.push(number);
                    }
                    Acknowledged::Ignored => ignored += 1,
                    Acknowledged::Refused => unreachable!(),
                }
            }
            let sent = from_the_rows(&mut world, &mut in_rows);
            assert_eq!(sent, expected);
        }
    }
    assert!(
        over > 300 && released > 300 && ignored > 300 && waited > 10,
        "{over} {released} {ignored} {waited}"
    );
}
