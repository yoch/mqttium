//! The outputs of the connections, for the tests of the core. As a transport
//! does, they hold the share of each live message that they are given, end it
//! with its frame, count how far they have got, and answer a lane that asks.
use super::*;
use crate::contract::live::{Freed, LiveFrame, OutputMark, Qos0Frame};
use crate::contract::pubsub::VolatilePublicationId;

#[derive(Default)]
struct Output {
    gone: OutputMark,
    /// What its lane waits for.
    point: Option<OutputMark>,
    /// It has got there: the core is told when it next looks.
    passed: bool,
}

struct Frame {
    connection: ConnectionKey,
    live: LiveFrame,
}

#[derive(Default)]
pub(in crate::owner) struct Wire {
    frames: BTreeMap<EffectId, Frame>,
    outputs: BTreeMap<ConnectionKey, Output>,
    freed: Freed,
}

impl Wire {
    /// The outputs are given `effect`. Returns it unless it is a question to
    /// one, and the answer that this one has at once.
    pub(in crate::owner) fn given(
        &mut self,
        id: EffectId,
        mut effect: Effect,
    ) -> (Option<Effect>, Option<Input>) {
        match &mut effect {
            Effect::EmitQos0 {
                connection,
                frame: Qos0Frame::Live(live),
                ..
            } => {
                let connection = *connection;
                let publication = match live.origin() {
                    LiveOrigin::Volatile { publication } => publication,
                    LiveOrigin::Will { .. } | LiveOrigin::Broker { .. } => VolatilePublicationId {
                        source: connection,
                        ingress_order: 0,
                    },
                };
                // It holds the content: none is left in what the test reads.
                let bytes = crate::contract::live::RECEIVER_BYTES;
                let live = core::mem::replace(live, LiveFrame::Whole { publication, bytes });
                self.frames.insert(id, Frame { connection, live });
                (Some(effect), None)
            }
            Effect::AwaitOutput { connection, point } => {
                let output = self.outputs.entry(*connection).or_default();
                output.passed = false;
                output.point = (!output.gone.reaches(*point)).then_some(*point);
                let answer = output.point.is_none().then_some(Input::OutputGone {
                    connection: *connection,
                    gone: output.gone,
                    waited: false,
                });
                (None, answer)
            }
            _ => (Some(effect), None),
        }
    }

    /// What the core learns of `input`, the end of a frame: nothing of a live
    /// message that has left, its loss if its output refused it.
    pub(in crate::owner) fn ends(&mut self, input: Input) -> Option<Input> {
        let (effect, refused) = match &input {
            Input::FrameResult {
                effect, progress, ..
            } if !matches!(progress, FrameProgress::Written { confirmed, total } if confirmed < total) => {
                (effect, None)
            }
            Input::Qos0EmitRefused { effect, reason, .. } => (effect, Some(*reason)),
            _ => return Some(input),
        };
        let Some(frame) = self.frames.remove(effect) else {
            return Some(input);
        };
        let bytes = frame.live.carried();
        let (connection, origin) = (frame.connection, frame.live.origin());
        self.freed += frame.live.end();
        if let Some(reason) = refused {
            return Some(Input::LiveRefused {
                connection,
                origin,
                bytes,
                reason,
            });
        }
        let output = self.outputs.entry(connection).or_default();
        output.gone = output.gone.plus(1, bytes);
        if output.point.is_some_and(|point| output.gone.reaches(point)) {
            output.point = None;
            output.passed = true;
        }
        None
    }

    /// What the frames that have ended gave back.
    pub(in crate::owner) fn freed(&self) -> Freed {
        self.freed
    }

    /// The outputs that have got to the point that was asked for, as the core
    /// finds them when it looks.
    pub(in crate::owner) fn passed(&mut self) -> Vec<Input> {
        let outputs = self.outputs.iter_mut();
        outputs
            .filter_map(|(connection, output)| {
                core::mem::take(&mut output.passed).then_some(Input::OutputGone {
                    connection: *connection,
                    gone: output.gone,
                    waited: true,
                })
            })
            .collect()
    }
}
