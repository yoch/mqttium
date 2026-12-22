//! The frames of one connection that wait for the report of their write,
//! found from the connection.
//!
//! The transport of a connection reports its frames in the order it took
//! them, the order they were recorded in: those that wait are the last
//! recorded. The connection keeps its last one and each frame the one
//! recorded before it on the same connection, so that going back from the
//! last until a frame already reported finds them all, whatever the other
//! connections have in flight. A frame recorded costs one word exchanged,
//! its report nothing.
use mqttiumd_contract::effects::OutboxId;
use mqttiumd_contract::ids::{EffectId, EffectSeq, LogicalOwnerId, RunEpoch};

/// A frame of a connection, by the sequence of its effect, or none.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct FrameLink(u64);

impl FrameLink {
    pub(crate) const NONE: Self = Self(u64::MAX);

    /// `id` is the last frame recorded: gives back the one before it.
    #[inline]
    pub(crate) fn follow(&mut self, id: EffectId) -> Self {
        std::mem::replace(self, Self(id.sequence.get()))
    }
}

/// What the effects of one box have in common.
#[derive(Clone, Copy)]
pub(crate) struct Scope {
    epoch: RunEpoch,
    owner: LogicalOwnerId,
}

impl From<OutboxId> for Scope {
    fn from(outbox: OutboxId) -> Self {
        Self {
            epoch: outbox.epoch(),
            owner: outbox.owner(),
        }
    }
}

impl Scope {
    fn id(self, sequence: u64) -> EffectId {
        EffectId {
            epoch: self.epoch,
            owner: self.owner,
            sequence: EffectSeq::new(sequence),
        }
    }
}

/// The frames that wait of the connection whose last one is `last`, the
/// first recorded first: effects of `scope`. `before` gives the link of a
/// frame that waits.
pub(crate) fn waiting_frames(
    last: FrameLink,
    scope: Scope,
    before: impl Fn(&EffectId) -> Option<FrameLink>,
) -> Vec<EffectId> {
    let mut waiting = Vec::new();
    let mut link = last;
    while link != FrameLink::NONE {
        let id = scope.id(link.0);
        let Some(earlier) = before(&id) else { break };
        super::note_end_visited(1);
        waiting.push(id);
        link = earlier;
    }
    waiting.reverse();
    waiting
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// Two connections whose frames alternate: each finds its own that
    /// wait, in the order they were recorded, before and after the report
    /// of its first ones, and none once all are reported.
    #[test]
    fn a_connection_finds_its_frames_that_wait_in_their_order() {
        let scope = Scope {
            epoch: RunEpoch::new(1),
            owner: LogicalOwnerId::new(0),
        };
        let id = |sequence| scope.id(sequence);
        let mut frames = BTreeMap::new();
        let mut last = [FrameLink::NONE; 2];
        for sequence in 0..8 {
            let connection = usize::from(sequence % 2 == 1);
            frames.insert(id(sequence), last[connection].follow(id(sequence)));
        }
        let waiting = |frames: &BTreeMap<EffectId, FrameLink>, connection: usize| -> Vec<u64> {
            waiting_frames(last[connection], scope, |id| frames.get(id).copied())
                .iter()
                .map(|id| id.sequence.get())
                .collect()
        };
        assert_eq!(waiting(&frames, 0), [0, 2, 4, 6]);
        assert_eq!(waiting(&frames, 1), [1, 3, 5, 7]);
        for reported in [0, 2, 1] {
            frames.remove(&id(reported));
        }
        assert_eq!(waiting(&frames, 0), [4, 6]);
        assert_eq!(waiting(&frames, 1), [3, 5, 7]);
        for reported in [4, 6] {
            frames.remove(&id(reported));
        }
        assert!(waiting(&frames, 0).is_empty());
        assert_eq!(waiting(&frames, 1), [3, 5, 7]);
    }
}
