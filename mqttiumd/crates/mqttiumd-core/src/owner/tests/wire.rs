//! The outputs of the connections, for the tests of the core. As a transport
//! does, they hold the share of each live message that they are given, end it
//! with its frame, count how far they have got, and answer a lane that asks.
use super::*;
use crate::contract::live::{Freed, LiveFrame, LivePlace, OutputMark, Qos0Frame};
use crate::contract::pubsub::VolatilePublicationId;
use std::collections::VecDeque;

#[derive(Default)]
struct Output {
    gone: OutputMark,
    /// What its lane waits for.
    point: Option<OutputMark>,
    /// It has got there: the core is told when it next looks.
    passed: bool,
}

/// The messages at QoS 1 and 2 of a connection that runs the exchanges of its
/// session: what it was given and has not written.
#[derive(Default)]
struct Exchanges {
    waiting: VecDeque<LivePlace>,
    gone: OutputMark,
    point: Option<OutputMark>,
    /// Those that it gave up, which count with the next one that it writes.
    removed: OutputMark,
}

struct Frame {
    connection: ConnectionKey,
    live: LiveFrame,
}

#[derive(Default)]
pub(in crate::owner) struct Wire {
    frames: BTreeMap<EffectId, Frame>,
    outputs: BTreeMap<ConnectionKey, Output>,
    exchanges: BTreeMap<ConnectionKey, Exchanges>,
    freed: Freed,
    /// The messages without a claim, as the connections were given them.
    pub(in crate::owner) sent: Vec<(ConnectionGeneration, SharedBytes)>,
}

impl Wire {
    /// The outputs are given `effect`. Returns it unless it is a question to
    /// one, and the answer that this one has at once.
    pub(in crate::owner) fn given(
        &mut self,
        id: EffectId,
        mut effect: Effect,
    ) -> (Option<Effect>, Option<Input>) {
        if let Effect::EmitQos0 {
            connection,
            payload,
            ..
        } = &effect
        {
            self.sent.push((connection.generation, payload.clone()));
        }
        match &mut effect {
            Effect::EmitQos0 {
                connection,
                frame: Qos0Frame::Live(live),
                ..
            } => {
                let connection = *connection;
                let publication = match live.origin() {
                    LiveOrigin::Volatile { publication } => publication,
                    _ => VolatilePublicationId {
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
            Effect::GiveLive { places } => {
                for place in core::mem::take(places) {
                    let payload = place.content.message().payload.clone();
                    self.sent.push((place.connection.generation, payload));
                    let output = self.exchanges.entry(place.connection).or_default();
                    output.point = place.tell.or(output.point);
                    output.waiting.push_back(place);
                }
                (None, None)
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

    /// The output of `connection` writes `count` of its messages at QoS 1 and 2,
    /// or all that it has.
    pub(in crate::owner) fn writes(
        &mut self,
        connection: ConnectionKey,
        count: usize,
    ) -> Vec<LivePlace> {
        let Some(output) = self.exchanges.get_mut(&connection) else {
            return Vec::new();
        };
        let count = count.min(output.waiting.len());
        let written: Vec<_> = output.waiting.drain(..count).collect();
        for place in &written {
            output.gone = output.gone.plus(1, place.content.carried());
        }
        if !written.is_empty() {
            let (messages, bytes) =
                core::mem::take(&mut output.removed).since(OutputMark::default());
            output.gone = output.gone.plus(messages, bytes);
        }
        written
    }

    /// `connection` gives up all but the one that it is writing. Returns how
    /// many.
    pub(in crate::owner) fn gives_up(&mut self, connection: ConnectionKey) -> u64 {
        let Some(output) = self.exchanges.get_mut(&connection) else {
            return 0;
        };
        let dropped = output.waiting.split_off(output.waiting.len().min(1));
        for place in &dropped {
            output.removed = output.removed.plus(1, place.content.carried());
        }
        let count = dropped.len() as u64;
        self.frees(dropped.into());
        count
    }

    /// How far `connection` has got, with what it gave up.
    pub(in crate::owner) fn exchanges_left(&self, connection: ConnectionKey) -> Option<OutputMark> {
        let output = self.exchanges.get(&connection)?;
        let (messages, bytes) = output.removed.since(OutputMark::default());
        Some(output.gone.plus(messages, bytes))
    }

    /// The transport is done with `places`: they are in memory no more.
    pub(in crate::owner) fn frees(&mut self, places: Vec<LivePlace>) {
        for place in places {
            self.freed += LiveFrame::Shared(place.content).end();
        }
    }

    /// What the frames that have ended gave back.
    pub(in crate::owner) fn freed(&self) -> Freed {
        self.freed
    }

    /// The outputs that have got to the point that was asked for, as the core
    /// finds them when it looks.
    pub(in crate::owner) fn passed(&mut self) -> Vec<Input> {
        let outputs = self.outputs.iter_mut();
        let passed = outputs.filter_map(|(connection, output)| {
            core::mem::take(&mut output.passed).then_some(Input::OutputGone {
                connection: *connection,
                gone: output.gone,
                waited: true,
            })
        });
        let exchanges = self.exchanges.iter_mut();
        let gone = exchanges.filter_map(|(&connection, output)| {
            let gone = output.gone;
            let reached = output.point.take_if(|point| gone.reaches(*point));
            reached.map(|_| Input::ExchangesGone { connection, gone })
        });
        passed.chain(gone).collect()
    }
}
