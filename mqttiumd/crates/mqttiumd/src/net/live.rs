//! The live messages in the outputs of the connections.
//!
//! No report says that one has left. Its transport ends its share of the
//! memory, and adds up what its turn has done ([`Left`]). At the end of the
//! turn it says it once: what comes back to all (`LiveTotals`), and how far
//! this output has got (`Output`). The core reads the first when it decides,
//! and is woken by the second only at the point that a lane waits for. A
//! message that does not leave is lost: only then is there a report, for the
//! record of it.

use crate::sync::{AtomicU64, Ordering, fence};
use mqttiumd_contract::ids::{ConnectionKey, EffectId};
use mqttiumd_contract::live::{Freed, Held, Line, LiveFrame, OutputMark};
use mqttiumd_contract::pubsub::LiveOrigin;

/// The end of the frame of a live message, for its record: it was lost, or the
/// record of each frame written was asked for (`WriteReport::Complete`).
#[derive(Clone, Copy, Debug)]
pub struct LiveEnd {
    pub effect: EffectId,
    pub connection: ConnectionKey,
    pub origin: LiveOrigin,
    pub line: Line,
    pub end: FrameEnd,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameEnd {
    Written {
        bytes: usize,
    },
    /// The message expired before the first byte of its frame left.
    Expired,
    Failed {
        code: &'static str,
    },
}

impl FrameEnd {
    /// `model-trace`: its name in a record.
    #[cfg(feature = "model-trace")]
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Written { .. } => "Complete",
            Self::Expired => "NotStarted",
            Self::Failed { .. } => "Failed",
        }
    }
}

/// What a transport has done of its live messages, not said yet.
#[derive(Default)]
pub(crate) struct Left {
    gone: OutputMark,
    /// Of `Line::Exchanges`.
    exchanges: OutputMark,
    freed: Freed,
    written: u64,
}

impl Left {
    /// The frame of `live` has ended. `counts`: it was written, and no report
    /// of it says so.
    pub(super) fn ends(&mut self, live: LiveFrame, counts: bool) {
        let gone = match live.line() {
            Line::AtMostOnce => &mut self.gone,
            Line::Exchanges => &mut self.exchanges,
        };
        *gone = gone.plus(1, live.carried());
        self.freed += live.end();
        self.written += u64::from(counts);
    }
}

/// What the frames of the live messages of an owner have given back, whatever
/// their connection, since its start.
pub(crate) struct LiveTotals {
    memory: AtomicU64,
    writing: AtomicU64,
    /// Those of `Freed::exchanges`.
    exchanges: AtomicU64,
    messages: AtomicU64,
    payload: AtomicU64,
    /// Where the frames written and the acknowledgements are counted.
    counts: std::sync::OnceLock<crate::events::LiveCounts>,
}

impl LiveTotals {
    pub(super) fn new() -> Self {
        Self {
            memory: AtomicU64::new(0),
            writing: AtomicU64::new(0),
            exchanges: AtomicU64::new(0),
            messages: AtomicU64::new(0),
            payload: AtomicU64::new(0),
            counts: std::sync::OnceLock::new(),
        }
    }

    /// The frames written, and their acknowledgements, are counted in `counts`.
    pub(crate) fn count_in(&self, counts: crate::events::LiveCounts) {
        let _ = self.counts.set(counts);
    }

    /// The clients have sent `count` PUBACKs of live messages.
    pub(super) fn acknowledged(&self, count: u64) {
        if let Some(counts) = self.counts.get() {
            counts.acknowledged(count);
        }
    }

    pub(crate) fn add(&self, freed: Freed) {
        let add = |total: &AtomicU64, freed: u64| {
            if freed != 0 {
                total.fetch_add(freed, Ordering::Relaxed);
            }
        };
        add(&self.memory, freed.memory);
        add(&self.writing, freed.writing);
        add(&self.exchanges, freed.exchanges.bytes);
        add(&self.messages, freed.exchanges.messages);
        add(&self.payload, freed.exchanges.payload);
    }

    /// `Owner::live_freed`.
    #[inline]
    pub(crate) fn freed(&self) -> Freed {
        Freed {
            memory: self.memory.load(Ordering::Relaxed),
            writing: self.writing.load(Ordering::Relaxed),
            exchanges: Held {
                bytes: self.exchanges.load(Ordering::Relaxed),
                messages: self.messages.load(Ordering::Relaxed),
                payload: self.payload.load(Ordering::Relaxed),
            },
        }
    }
}

/// How far the output of a connection has got with the live messages of a line,
/// and the point that the core waits for.
pub(super) struct Output {
    /// An `OutputMark`. Written by the transport only.
    pub(super) gone: AtomicU64,
    /// `NONE`, a mark with `OutputMark::FLAG`, or `PASSED`. Whoever takes a
    /// point back answers it: the core as it asks if the output is there
    /// already, the transport otherwise.
    pub(super) point: AtomicU64,
}

pub(super) const NONE: u64 = 0;
/// The output has got to the point: the core is told at its next visit.
pub(super) const PASSED: u64 = 1;

impl Output {
    pub(super) fn new() -> Self {
        Self {
            gone: AtomicU64::new(0),
            point: AtomicU64::new(NONE),
        }
    }

    /// The core waits for `point`, whatever it waited for before. Returns how
    /// far the output has got if it is there already: nobody else tells it
    /// then.
    ///
    /// The core stores the point, then loads `gone`. The transport stores
    /// `gone`, then loads the point. With a fence between the two on both
    /// sides, one of them at least sees what the other has stored.
    pub(super) fn ask(&self, point: OutputMark) -> Option<OutputMark> {
        let asked = point.to_bits() | OutputMark::FLAG;
        self.point.store(asked, Ordering::Release);
        fence(Ordering::SeqCst);
        let gone = self.gone();
        (gone.reaches(point) && self.takes(asked, NONE)).then_some(gone)
    }

    /// The transport has got `more` further. Returns whether that takes it to
    /// the point that the core waits for: the core is to be woken.
    pub(super) fn left(&self, more: OutputMark) -> bool {
        let (messages, bytes) = more.since(OutputMark::default());
        let gone = self.gone().plus(messages, bytes);
        self.gone.store(gone.to_bits(), Ordering::Release);
        fence(Ordering::SeqCst);
        let asked = self.point.load(Ordering::Relaxed);
        asked & OutputMark::FLAG != 0
            && gone.reaches(OutputMark::from_bits(asked))
            && self.takes(asked, PASSED)
    }

    /// Takes the point `asked` back. Not a newer one: the core has asked for it
    /// after the load of this one, and loads `gone` after that.
    ///
    /// Nor does what it leaves hide a newer one, though `ask` only stores it: an
    /// exchange reads the last value written before its own, in the one order of
    /// all the changes of an atomic (C++20, [atomics.order], the paragraph on
    /// read-modify-write operations, which Rust follows). A point stored before
    /// the exchange makes it fail, and any other comes after `then`.
    pub(super) fn takes(&self, asked: u64, then: u64) -> bool {
        let (taken, other) = (Ordering::AcqRel, Ordering::Relaxed);
        (self.point)
            .compare_exchange(asked, then, taken, other)
            .is_ok()
    }

    pub(super) fn gone(&self) -> OutputMark {
        OutputMark::from_bits(self.gone.load(Ordering::Acquire))
    }

    /// How far the output has got, if it has reached the point that the core
    /// waited for. Said once.
    #[inline]
    pub(super) fn passed(&self) -> Option<OutputMark> {
        if self.point.load(Ordering::Acquire) != PASSED {
            return None;
        }
        // The transport changes a point only while one is asked for.
        self.point.store(NONE, Ordering::Relaxed);
        Some(self.gone())
    }
}

impl super::ConnCore {
    /// The end of an output turn: says what it has done of the live messages.
    #[inline]
    pub(super) fn say_left(&self, left: &mut Left) {
        if (left.gone, left.exchanges) != Default::default() {
            self.say_some_left(std::mem::take(left));
        }
    }

    fn say_some_left(&self, left: Left) {
        if let Some((ready, _)) = self.ready.as_ref() {
            ready.live.add(left.freed);
            if left.written != 0
                && let Some(counts) = ready.live.counts.get()
            {
                counts.written(left.written);
            }
        }
        // The totals first: the core that sees how far this output has got
        // sees what that gave back.
        let gone =
            |left: OutputMark, output: &Output| left != OutputMark::default() && output.left(left);
        // Both, whatever the first says.
        let passed = gone(left.gone, &self.output) | gone(left.exchanges, &self.exchanges_gone);
        // A message may wait for the memory of the others. Read behind the
        // fence of `Output::left`, that of `ReadyQueue::want_live` on the other
        // side: the core sees what came back, or is woken.
        let wanted = || (self.ready.as_ref()).is_some_and(|(ready, _)| ready.wanted());
        if passed || left.freed.exchanges.bytes != 0 && wanted() {
            self.mark_active();
        }
    }
}
