//! A client that reads nothing more, and what the box, which all the
//! connections share, holds for it.
use super::super::super::tests::wire::Wire;
use super::*;
use crate::contract::effects::{EffectOffer, SubmitBlock, SubmitDecision};

/// The output of the client takes `room` frames, and is full then. It answers
/// the core all the same, and everything else is taken.
struct Output {
    room: usize,
    wire: Wire,
    /// The frames that it has and has not written.
    frames: Vec<EffectId>,
    read: Vec<u64>,
    /// For the core.
    inputs: VecDeque<Input>,
    /// How often it had got as far as the core asked.
    there_already: usize,
}

impl EffectSink for Output {
    fn offer<'o>(&mut self, offer: EffectOffer<'o>) -> SubmitDecision<'o> {
        let is_frame = matches!(offer.effect().effect(), Effect::EmitQos0 { .. });
        if is_frame && self.room == 0 {
            return offer.refuse(SubmitBlock::TransportBackpressure);
        }
        offer.submit_with(|effect: OwnedEffect| {
            let (id, effect) = effect.into_parts();
            let (effect, answer) = self.wire.given(id, effect);
            self.there_already += usize::from(answer.is_some());
            self.inputs.extend(answer);
            match effect {
                Some(Effect::EmitQos0 { payload, .. }) => {
                    self.room -= 1;
                    self.frames.push(id);
                    let number = payload.as_slice().try_into().unwrap();
                    self.read.push(u64::from_be_bytes(number));
                }
                Some(Effect::Continue { continuation }) => {
                    self.inputs.push_back(Input::Continue {
                        continuation,
                        budget: WorkUnits::new(64),
                    });
                }
                _ => {}
            }
            SubmitResult::Accepted
        })
    }
}

impl Output {
    /// It writes all that it has. The core is not told, unless it waits for it.
    fn writes(&mut self) {
        for effect in self.frames.drain(..) {
            let written = Input::FrameResult {
                effect,
                connection: ConnectionKey {
                    session: TARGET,
                    generation: CONNECTION,
                },
                progress: FrameProgress::Written {
                    confirmed: 20,
                    total: 20,
                },
            };
            assert!(self.wire.ends(written).is_none());
        }
        self.inputs.extend(self.wire.passed());
    }

    /// The turns of the core until it has nothing to do. Returns the most that
    /// the box has held after one.
    fn turns(&mut self, owner: &mut Owner) -> usize {
        let mut most = 0;
        while let Some(input) = self.inputs.pop_front() {
            owner.live_freed(self.wire.freed());
            let result = owner.step_checked(input, TURN);
            assert!(matches!(result, StepOutcome::Applied { .. }), "{result:?}");
            let _ = owner.dispatch(self);
            most = most.max(owner.outbox().len());
        }
        most
    }
}

/// Its output is full with half of a window behind it, which the core does not
/// know. The core learns it past the frames that wait in the box, since a
/// question to an output is no frame: the box then holds one window for this
/// client, and never more, whatever is published. The client reads again: it
/// has what was kept for it in order, the last message included.
#[test]
fn the_box_holds_one_window_at_most_for_a_client_that_reads_nothing() {
    const PUBLISHED: u64 = 4_000;
    let (mut owner, source) = a_reader_at_qos0(world_with_exchanges(1_024));
    let mut output = Output {
        room: QOS0_WINDOW / 2,
        wire: Wire::default(),
        frames: Vec::new(),
        read: Vec::new(),
        inputs: VecDeque::new(),
        there_already: 0,
    };
    let mut most = 0;
    for number in 1..=PUBLISHED {
        output.inputs.push_back(Input::Packet {
            connection: source,
            ingress_order: number,
            packet: InboundPacket::Publish {
                topic: bytes(b"t/direct"),
                qos: Qos::AtMostOnce,
                retain: false,
                dup: false,
                packet_id: None,
                expiry: None,
                properties: None,
                payload: bytes(&number.to_be_bytes()),
            },
        });
        most = most.max(output.turns(&mut owner));
        if output.room == 0 {
            output.writes();
        }
    }
    assert_eq!(output.there_already, 1, "the question passed the frames");
    assert_eq!(most, QOS0_WINDOW);

    output.room = usize::MAX;
    let _ = owner.dispatch(&mut output);
    while !(output.frames.is_empty() && output.inputs.is_empty()) {
        output.writes();
        let _ = output.turns(&mut owner);
    }
    assert!(owner.outbox().is_empty());
    assert!(output.read.is_sorted_by(|one, next| one < next));
    assert_eq!(output.read.last(), Some(&PUBLISHED));
}
