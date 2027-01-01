//! The messages at QoS 1 and 2 of a session that ends with its connection. They
//! have no row in a store: the connection gives them their Packet Identifiers,
//! keeps those that its client does not take yet, and ends their exchanges.
//!
//! All of it is under the lock of the output. A message is given by the core;
//! an acknowledgement, and what it lets go, are the work of the transport's own
//! task. The core hears of neither: it reads how far the output has got, as it
//! does for a message at QoS 0 (`live`).

use super::framing::Framing;
use super::{ConnCore, Incoming, OUTPUT_SLOTS, OutgoingState, Takes, Write, WriteReport};
use crate::codec::{self, Version};
use mqttiumd_contract::ids::OutboundPacketId;
use mqttiumd_contract::live::{Freed, Line, LiveFrame, OutputMark};
use mqttiumd_contract::packet::OutboundFrame;
use mqttiumd_contract::window::{Acknowledged, Window};
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::{Arc, MutexGuard};

/// The exchanges that a connection runs.
pub(super) struct Exchanges {
    version: Version,
    window: Window<Write>,
    /// Those of its messages that are in the output. They take no place there
    /// that others need: the window of the client bounds them.
    queued: usize,
    /// The number of the last one in the output (`OutgoingState::admitted`), and
    /// how many answers its client has given.
    last: u64,
    answers: u64,
    /// The PUBRELs that found no place in the output, in the order of their
    /// PUBRECs.
    releases: VecDeque<OutboundPacketId>,
    /// The messages taken out of its line (`ConnCore::judge_exchanges`) that its
    /// output does not count yet.
    removed: OutputMark,
}

impl Write {
    /// Whether its connection gives it its Packet Identifier.
    #[inline]
    pub(super) fn is_exchange(&self) -> bool {
        (self.live.as_ref()).is_some_and(|live| live.line() == Line::Exchanges)
    }

    /// Its Packet Identifier, behind its topic. Its packet stands `before` bytes
    /// after its beginning.
    fn identifier(&mut self, before: usize) -> Option<&mut [u8]> {
        let packet = self.bytes.get_mut(before..)?;
        let length = packet.iter().skip(1).position(|byte| byte & 0x80 == 0)?;
        let topic = length + 2;
        let bytes = packet.get(topic..topic + 2)?;
        let at = topic + 2 + usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
        packet.get_mut(at..at + 2)
    }
}

fn is_acknowledgement(item: &Incoming) -> bool {
    matches!(item, Incoming::Packet { first, .. } if matches!(first >> 4, 4 | 5 | 7))
}

impl OutgoingState {
    /// The places that the output has left for others than the messages of
    /// exchanges.
    #[inline]
    pub(super) fn places(&self) -> usize {
        let apart = (self.exchanges.as_deref()).map_or(0, |exchanges| exchanges.queued);
        OUTPUT_SLOTS.saturating_sub(self.queue.len() - apart)
    }

    /// `frame`, one of an exchange, enters the output with an identifier if the
    /// client takes one message more. It waits otherwise. It comes back if the
    /// connection runs no exchange.
    #[expect(clippy::result_large_err, reason = "the frame is handed back by value")]
    pub(super) fn begin_exchange(&mut self, frame: Write) -> Result<(), Write> {
        let Some(exchanges) = self.exchanges.as_deref_mut() else {
            debug_assert!(false, "a session with a store has its messages there");
            return Err(frame);
        };
        let exactly_once = frame.bytes[0] & 0x04 != 0;
        if let Some((id, frame)) = exchanges.window.enter(exactly_once, frame) {
            self.enqueue_with(id, frame);
        }
        Ok(())
    }

    fn enqueue_with(&mut self, id: OutboundPacketId, mut frame: Write) {
        let id = id.get();
        #[cfg(feature = "mutants")]
        let id = (self.exchanges.as_deref()).map_or(id, |exchanges| {
            crate::mutant::outgoing_identifier(exchanges.version, id)
        });
        if let Some(identifier) = frame.identifier(0) {
            identifier.copy_from_slice(&id.to_be_bytes());
        }
        self.enqueue(frame);
        if let Some(exchanges) = self.exchanges.as_deref_mut() {
            exchanges.queued += 1;
            exchanges.last = self.admitted;
        }
    }

    /// `OutputProgress::unanswered`, once the output has written its first
    /// `written` frames.
    pub(super) fn unanswered(&self, written: u64) -> Option<u64> {
        let exchanges = self.exchanges.as_deref()?;
        (exchanges.window.held() != 0 && exchanges.last <= written).then_some(exchanges.answers)
    }

    /// `frames` have left the output for the socket.
    #[inline]
    pub(super) fn taken(&mut self, frames: &[Write]) {
        if let Some(exchanges) = self.exchanges.as_deref_mut() {
            exchanges.queued -= frames.iter().filter(|frame| frame.is_exchange()).count();
            self.go_on();
        }
    }

    /// What waits enters the output: the PUBRELs as far as there are places,
    /// the messages as far as there are identifiers.
    pub(super) fn go_on(&mut self) {
        while self.takes == Takes::Frames {
            let place = self.places() != 0;
            let Some(exchanges) = self.exchanges.as_deref_mut() else {
                return;
            };
            if place && let Some(packet_id) = exchanges.releases.pop_front() {
                let frame = OutboundFrame::Pubrel { packet_id };
                let Ok(bytes) = codec::encode_frame_bytes(exchanges.version, frame) else {
                    continue;
                };
                #[cfg(feature = "mutants")]
                let bytes = crate::mutant::after_size_check(exchanges.version, frame, bytes);
                self.enqueue(Write {
                    correlation: None,
                    bytes,
                    payload: None,
                    expiry: None,
                    report: WriteReport::None,
                    live: None,
                });
            } else if let Some((id, frame)) = exchanges.window.next_ready() {
                self.enqueue_with(id, frame);
            } else {
                return;
            }
        }
    }

    /// Whether this packet acknowledges a message of an exchange that the
    /// connection runs, and what it does is done. The core judges any other.
    pub(super) fn acknowledged(&mut self, first: u8, body: &[u8]) -> bool {
        let Some(exchanges) = self.exchanges.as_deref_mut() else {
            return false;
        };
        let Some((said, id, reason)) = codec::acknowledgement(exchanges.version, first, body)
        else {
            return false;
        };
        match exchanges.window.acknowledge(said, id, reason) {
            Acknowledged::Over => {}
            Acknowledged::Release => {
                // One answers all the PUBRECs before it.
                if !exchanges.releases.contains(&id) {
                    exchanges.releases.push_back(id);
                }
            }
            Acknowledged::Ignored | Acknowledged::Refused => return false,
        }
        exchanges.answers += 1;
        true
    }
}

impl ConnCore {
    /// The connection runs the exchanges of its messages at QoS 1 and 2, and its
    /// client takes `size` of them at a time. Said before the CONNACK leaves.
    pub(super) fn run_exchanges(&self, version: Version, size: u16) {
        if let Ok(mut state) = self.outgoing.lock() {
            state.exchanges = Some(Box::new(Exchanges::new(version, size)));
            self.runs_exchanges.store(true, Ordering::Release);
        }
    }

    /// Takes out of `batch` the acknowledgements of the messages whose exchanges
    /// it runs, and does what they allow. They pass what arrived before them: no
    /// other packet of the client changes what they mean.
    pub(super) fn end_exchanges(self: &Arc<Self>, batch: &mut Vec<Incoming>) {
        if !self.runs_exchanges.load(Ordering::Acquire) || !batch.iter().any(is_acknowledgement) {
            return;
        }
        let Ok(mut state) = self.outgoing.lock() else {
            return;
        };
        let (before, mut counted, mut pubacks) = (batch.len(), 0, 0);
        batch.retain(|item| {
            let Incoming::Packet { first, body, .. } = item else {
                return true;
            };
            let ours = state.acknowledged(*first, body);
            if ours {
                counted += super::counted(body.len()).unwrap_or(0);
                pubacks += u64::from(first >> 4 == 4);
            }
            !ours
        });
        if batch.len() == before {
            return;
        }
        self.go_on_after(state);
        if counted != 0 {
            self.settle_own(counted as u32);
        }
        if pubacks != 0
            && let Some((ready, _)) = self.ready.as_ref()
        {
            ready.live.acknowledged(pubacks);
        }
    }

    /// `frame` expired before its first byte. If it was an exchange, its client
    /// has nothing to acknowledge, and the next message takes its identifier.
    pub(super) fn exchange_did_not_begin<F: Framing>(&self, frame: &mut Write) {
        if !frame.is_exchange() {
            return;
        }
        let id = F::before(frame)
            .and_then(|before| frame.identifier(before))
            .map(|id| u16::from_be_bytes([id[0], id[1]]));
        debug_assert!(id.is_some(), "its identifier would be lost");
        let (Some(id), Ok(mut state)) = (id.and_then(OutboundPacketId::new), self.outgoing.lock())
        else {
            return;
        };
        if let Some(exchanges) = state.exchanges.as_deref_mut() {
            exchanges.window.give_back(id);
        }
        self.go_on_after(state);
    }

    /// The transport has freed identifiers: what waits enters the output. What
    /// was taken out of the line counts as gone from now on. The core has no use
    /// for it before: a message waits here only while the client holds all that
    /// it takes.
    fn go_on_after(&self, mut state: MutexGuard<'_, OutgoingState>) {
        state.go_on();
        let exchanges = state.exchanges.as_deref_mut();
        let removed = exchanges.map_or_else(OutputMark::default, |exchanges| {
            std::mem::take(&mut exchanges.removed)
        });
        self.exchanges_moved(state);
        if removed != OutputMark::default() && self.exchanges_gone.left(removed) {
            self.mark_active();
        }
    }

    /// How far the output has got with the messages of exchanges. What was taken
    /// out of the line counts.
    pub(super) fn exchanges_left(&self) -> OutputMark {
        // Before the lock: what an acknowledgement moves there afterwards is
        // counted at the next look, and never twice.
        let gone = self.exchanges_gone.gone();
        let removed = (self.outgoing.lock().ok())
            .and_then(|state| Some(state.exchanges.as_deref()?.removed))
            .unwrap_or_default();
        let (messages, bytes) = removed.since(OutputMark::default());
        gone.plus(messages, bytes)
    }

    /// The rights to read have changed: the messages that wait for an identifier
    /// stay if `reads` says so of their topic. The others go to nobody. Returns
    /// how many.
    pub(super) fn judge_exchanges(&self, reads: impl Fn(&[u8]) -> bool) -> u64 {
        if !self.runs_exchanges.load(Ordering::Acquire) {
            return 0;
        }
        let dropped = match self.outgoing.lock().as_deref_mut() {
            Ok(OutgoingState {
                exchanges: Some(exchanges),
                takes: Takes::Frames,
                ..
            }) => {
                // So an acknowledgement is due, and counts what is taken out.
                debug_assert!(exchanges.window.waiting() == 0 || exchanges.window.is_full());
                let dropped = exchanges.window.drop_waiting(|frame| match &frame.live {
                    Some(LiveFrame::Shared(content)) => reads(content.message().topic.as_slice()),
                    _ => true,
                });
                for live in dropped.iter().filter_map(|frame| frame.live.as_ref()) {
                    exchanges.removed = exchanges.removed.plus(1, live.carried());
                }
                dropped
            }
            _ => return 0,
        };
        let count = dropped.len() as u64;
        let mut freed = Freed::default();
        for live in dropped.into_iter().filter_map(|frame| frame.live) {
            freed += live.end();
        }
        if let Some((ready, _)) = self.ready.as_ref() {
            ready.live.add(freed);
        }
        count
    }

    /// Frames may have entered the output, or its line. Whether the transport has
    /// some to write.
    pub(super) fn exchanges_moved(&self, state: MutexGuard<'_, OutgoingState>) -> bool {
        self.note_capacity(state.queue.capacity());
        self.note_capacity((state.exchanges.as_deref()).map_or(0, Exchanges::capacity));
        let some = !state.queue.is_empty();
        if some {
            self.outgoing_pending.store(true, Ordering::Release);
        }
        some
    }
}

impl Exchanges {
    pub(super) fn new(version: Version, size: u16) -> Self {
        Self {
            version,
            window: Window::new(size),
            queued: 0,
            last: 0,
            answers: 0,
            releases: VecDeque::new(),
            removed: OutputMark::default(),
        }
    }

    #[cfg(test)]
    pub(super) fn answers(&self) -> u64 {
        self.answers
    }

    /// The client holds nothing, and nothing waits.
    #[cfg(test)]
    pub(super) fn is_idle(&self) -> bool {
        (self.window.held(), self.window.waiting(), self.queued) == (0, 0, 0)
            && self.releases.is_empty()
    }

    /// The places of the line of those that wait.
    pub(super) fn capacity(&self) -> usize {
        self.window.capacity()
    }

    /// Gives back the memory of an empty line. Returns its bytes.
    pub(super) fn shrink(&mut self) -> usize {
        let before = self.window.capacity();
        self.window.shrink();
        (before - self.window.capacity()) * std::mem::size_of::<Write>()
    }

    /// The connection ends: the messages that wait, which will not leave.
    pub(super) fn end(self) -> Vec<Write> {
        let mut window = self.window;
        window.drop_waiting(|_| false)
    }
}
