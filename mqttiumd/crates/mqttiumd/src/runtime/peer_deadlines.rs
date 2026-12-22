//! The coordinator's deadlines of its connections, each armed at the
//! instant its check first holds.
//!
//! A connection owes at most one deadline of each kind (`PeerDeadline`):
//! its close flush, its TLS terminal grace, its CONNECT deadline, the wire
//! progress of a publication that waits for its window, a wait for a
//! credit, its Keep Alive and the shrinking of its idle queues. Each is
//! computed from the connection's own fields (`deadline_of`), the same
//! fields `Runtime::peer_deadline_check` and the visit of
//! `Runtime::connections_at` decide on.
//!
//! One min-heap holds an entry per (connection, kind) armed; a bit of
//! `Peer::armed` says that the entry exists. An entry is a lower bound of
//! its deadline: the last packet heard or a credit returned only move a
//! deadline later, and the entry slides when it is popped (no heap
//! operation per packet). An entry popped at `now` is revalidated
//! against the connection: dropped when the connection is gone or no
//! longer owes the kind, pushed back at the instant it has now when that
//! is later, and otherwise fired: the connection is visited with its
//! checks (`Peer::deadline_due`). A fired kind is armed again only when
//! the connection still owes it after the visit (`arm`), which the
//! one-shot kinds (TLS grace, wire progress) record as fired.
//!
//! The strict checks (`now - base > span`) fire at `base + span + 1 ns`
//! (`fire_instant`): on the nanosecond clock of `Instant` the two are the
//! same condition, and a wake at exactly `base + span` does not spin.
use super::{CLOSE_FLUSH_FALLBACK, ConnectionGeneration, Peer, PeerTable, note_end_visited};
use crate::settings::Bounds;
use mqttiumd_contract::packet::InboundPacket;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::time::{Duration, Instant};

/// How long a TLS connection whose input ended waits for the frame facts
/// of its exchange before it is closed anyway.
pub(super) const TLS_TERMINAL_GRACE: Duration = Duration::from_millis(300);
/// How long a publication waits for its window while a frame whose write
/// is not yet reported holds it.
pub(super) const WIRE_PROGRESS: Duration = Duration::from_millis(500);
/// How long a connection stays idle before its queues are shrunk.
pub(super) const IDLE_SHRINK: Duration = Duration::from_millis(200);

/// How early the earliest entry may stay before a wait: an entry whose
/// deadline moved later within the same cell of this grid (counted from
/// the run's start) is not moved (`PeerDeadlines::settle`). A busy
/// connection's entry is then moved about once per cell instead of after
/// every packet, and a wait never ends later than a deadline nor earlier
/// than it by a cell or more, except to move the entry to its instant.
/// Shorter than every period a quiet connection's Keep Alive slides by
/// (one second or more): such a slide always crosses a cell, so the entry
/// of a connection that only pings stays exact and adds no wake-up. The
/// last burst of a connection may cost one: activity that moves its idle
/// shrink later within the cell (a read at 210 ms, its write completions
/// at 211 ms) leaves the entry at the first instant (410 ms), where the
/// wait ends, finds nothing due and moves the entry to its instant
/// (411 ms): two wake-ups for one shrink.
pub(super) const SETTLE_GRID: Duration = Duration::from_millis(100);

/// Whether `a` and `b` lie in the same cell of `SETTLE_GRID`.
#[inline]
pub(super) fn same_cell(started: Instant, a: Instant, b: Instant) -> bool {
    grid_cell(started, a) == grid_cell(started, b)
}

/// The cell of `SETTLE_GRID` (a tenth of a second) that `at` lies in,
/// counted from `started`: whole seconds and the tenth of the second's
/// nanoseconds, without a division of 128-bit nanoseconds.
#[inline]
fn grid_cell(started: Instant, at: Instant) -> u64 {
    const _: () = assert!(SETTLE_GRID.as_nanos() == 100_000_000);
    let since = at.saturating_duration_since(started);
    since
        .as_secs()
        .saturating_mul(10)
        .saturating_add(u64::from(since.subsec_nanos() / 100_000_000))
}

/// The first instant at which a check of `now - base` against `span`
/// holds: `now - base > span` when `strict`, `>=` otherwise. `None` when
/// the instant is not representable: the check never holds.
#[inline]
pub(super) fn fire_instant(base: Instant, span: Duration, strict: bool) -> Option<Instant> {
    let at = base.checked_add(span)?;
    if strict {
        at.checked_add(Duration::from_nanos(1))
    } else {
        Some(at)
    }
}

/// A kind of deadline a connection owes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum PeerDeadline {
    /// A closing connection whose terminal frame did not flush
    /// (`CLOSE_FLUSH_FALLBACK`, strict).
    CloseFlush,
    /// A TLS connection in its terminal grace (`TLS_TERMINAL_GRACE` from
    /// its closing instant, not strict).
    TlsGrace,
    /// A connection not yet established (`CONNECT_DEADLINE` from its
    /// acceptance, then from the take of its CONNECT, strict).
    Connect,
    /// A publication waiting for a window held by an unreported write
    /// (`WIRE_PROGRESS`, strict).
    DeferredWire,
    /// A packet waiting for a credit while the broker returns none
    /// (`CAPACITY_WAIT`, strict).
    CapacityWait,
    /// One and a half Keep Alive of silence (strict).
    KeepAlive,
    /// Queues idle long enough to be shrunk (`IDLE_SHRINK`, not strict).
    IdleShrink,
}

impl PeerDeadline {
    pub(super) const ALL: [Self; 7] = [
        Self::CloseFlush,
        Self::TlsGrace,
        Self::Connect,
        Self::DeferredWire,
        Self::CapacityWait,
        Self::KeepAlive,
        Self::IdleShrink,
    ];

    #[inline]
    pub(super) fn bit(self) -> u8 {
        1 << self as u8
    }
}

/// The instant at which `peer` is due for `kind`, from its own fields, or
/// `None` when it does not owe it. A retiring connection owes nothing: its
/// end waits for its task and its terminal facts, which signal. Closing
/// suspends the CONNECT deadline, the credit wait, Keep Alive and
/// shrinking, as in `Runtime::peer_deadline_check`.
pub(super) fn deadline_of(
    peer: &Peer,
    kind: PeerDeadline,
    started: Instant,
    credit_progress: Instant,
    bounds: &Bounds,
) -> Option<Instant> {
    let cold = peer.cold.as_deref();
    if cold.is_some_and(|c| c.retire_code.is_some()) {
        return None;
    }
    let closing = cold.and_then(|c| c.closing).map(|f| (f.code, f.decided));
    match kind {
        PeerDeadline::CloseFlush => {
            closing.and_then(|(_, since)| fire_instant(since, CLOSE_FLUSH_FALLBACK, true))
        }
        PeerDeadline::TlsGrace => closing
            .filter(|_| cold.is_some_and(|c| c.tls_grace))
            .and_then(|(_, since)| fire_instant(since, TLS_TERMINAL_GRACE, false)),
        // The retry of a waiting publication runs whether or not its
        // connection is closing.
        PeerDeadline::DeferredWire => cold
            .and_then(|c| {
                c.deferred_publish
                    .as_ref()
                    .filter(|d| d.wire && c.wire_fired != Some(d.ingress_order))
            })
            .and_then(|d| fire_instant(d.since, WIRE_PROGRESS, true)),
        _ if closing.is_some() => None,
        PeerDeadline::Connect => (peer.pending || !peer.connected)
            .then(|| peer.connect_at(started, bounds.connect))
            .flatten(),
        PeerDeadline::CapacityWait => cold
            .and_then(|c| c.capacity_wait)
            .and_then(|since| fire_instant(since.max(credit_progress), bounds.credit, true)),
        PeerDeadline::KeepAlive => peer.keep_alive_at(peer.last_heard_or_packet(started), started),
        PeerDeadline::IdleShrink => peer
            .shrink_eligible()
            .then(|| fire_instant(peer.idle_since(started), IDLE_SHRINK, false))
            .flatten(),
    }
}

/// The kinds `peer` may owe, from flags alone: a superset of those
/// `deadline_of` gives an instant, cheap enough for every visit.
#[inline]
fn may_owe(peer: &Peer) -> u8 {
    let mut kinds = 0;
    if peer.pending || !peer.connected {
        kinds |= PeerDeadline::Connect.bit();
    }
    if peer.keep_alive != 0 {
        kinds |= PeerDeadline::KeepAlive.bit();
    }
    if peer.shrink_eligible() {
        kinds |= PeerDeadline::IdleShrink.bit();
    }
    if let Some(cold) = peer.cold.as_deref() {
        if cold.closing.is_some() {
            kinds |= PeerDeadline::CloseFlush.bit() | PeerDeadline::TlsGrace.bit();
        }
        if cold.deferred_publish.is_some() {
            kinds |= PeerDeadline::DeferredWire.bit();
        }
        if cold.capacity_wait.is_some() {
            kinds |= PeerDeadline::CapacityWait.bit();
        }
    }
    kinds
}

/// Whether the publication `peer` keeps waiting for its window is past
/// its wire progress deadline at `now` while its window still refuses it:
/// the condition on which `Runtime::retry_deferred_publish` closes the
/// connection, decided without the room that retry needs to queue it.
pub(super) fn wire_progress_overdue(peer: &Peer, now: Instant) -> bool {
    let Some(deferred) = peer.deferred_publish().filter(|d| d.wire) else {
        return false;
    };
    if fire_instant(deferred.since, WIRE_PROGRESS, true).is_none_or(|at| now < at) {
        return false;
    }
    let InboundPacket::Publish {
        packet_id: Some(id),
        qos,
        ..
    } = &deferred.packet
    else {
        return false;
    };
    !peer
        .receiving
        .as_ref()
        .is_none_or(|window| window.can_publish_qos(id.get(), *qos))
}

/// The earliest entry a `settle` left, when, and where to read what its
/// connection's transport had heard then (`PeerDeadlines::settle`).
#[derive(Clone, Copy)]
struct Settled {
    at: Instant,
    head: (Instant, ConnectionGeneration, PeerDeadline),
    /// The connection's row in `PeerTable`.
    row: u32,
    /// `net::Connection::heard_mark` of its transport, read before the
    /// entry's deadline was computed: a packet heard after that read
    /// differs from it.
    heard: u64,
}

/// The connections' deadlines, earliest first (module documentation).
#[derive(Default)]
pub(super) struct PeerDeadlines {
    heap: BinaryHeap<Reverse<(Instant, ConnectionGeneration, PeerDeadline)>>,
    scratch: Vec<(Instant, ConnectionGeneration, PeerDeadline)>,
    /// The last `settle` that settled the earliest entry; forgotten when
    /// the connection of that entry is touched (`touch`). A wait less than
    /// `SETTLE_GRID` after it does not settle again while the same entry
    /// is the earliest and, a Keep Alive, its transport heard nothing since.
    last_settle: Option<Settled>,
    /// Entries pushed, slides included (tests: the hot path pushes none).
    #[cfg(test)]
    pub(super) pushes: u64,
    /// The instant of the last revalidation: every entry at or before it
    /// was revalidated then (tests: later ones are lower bounds no pass
    /// has popped yet).
    #[cfg(test)]
    pub(super) revalidated: Option<Instant>,
    /// The instant of the last `prune` when no visit, arming or firing
    /// came after it (tests): only then is the earliest entry exact.
    #[cfg(test)]
    pub(super) settled: Option<Instant>,
    /// The CONNECT deadline and the credit wait of the run.
    pub(super) bounds: Bounds,
}

impl PeerDeadlines {
    /// No deadline yet, under the run's `bounds`.
    pub(super) fn with_bounds(bounds: Bounds) -> Self {
        Self {
            bounds,
            ..Self::default()
        }
    }

    /// The earliest entry: no later than the earliest deadline owed, and,
    /// after `prune`, either later than the pass or due.
    #[inline]
    pub(super) fn earliest(&self) -> Option<Instant> {
        self.heap.peek().map(|Reverse((at, ..))| *at)
    }

    /// The earliest entry and its kind (tests).
    #[cfg(test)]
    pub(super) fn head(&self) -> Option<(Instant, PeerDeadline)> {
        self.first().map(|(at, _, kind)| (at, kind))
    }

    /// The earliest entry (tests).
    #[cfg(test)]
    pub(super) fn first(&self) -> Option<(Instant, ConnectionGeneration, PeerDeadline)> {
        self.heap.peek().map(|Reverse(entry)| *entry)
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.heap.len()
    }

    /// An entry planted as is, stale or not (tests).
    #[cfg(test)]
    pub(super) fn plant(
        &mut self,
        at: Instant,
        generation: ConnectionGeneration,
        kind: PeerDeadline,
    ) {
        self.push(at, generation, kind);
    }

    /// The entries, in no order (tests).
    #[cfg(test)]
    pub(super) fn entries(
        &self,
    ) -> impl Iterator<Item = (Instant, ConnectionGeneration, PeerDeadline)> {
        self.heap.iter().map(|Reverse(entry)| *entry)
    }

    #[inline]
    fn push(&mut self, at: Instant, generation: ConnectionGeneration, kind: PeerDeadline) {
        #[cfg(test)]
        {
            self.pushes += 1;
        }
        self.heap.push(Reverse((at, generation, kind)));
    }

    /// Something that may move a deadline of `generation` later (a packet
    /// heard or taken, a visit) happened: when its entry is the one the
    /// last settle left at the head, the next wait settles it again. A
    /// quiet connection's Keep Alive moves a whole period at a packet,
    /// across many cells: a head kept would end the wait that much early.
    #[inline]
    pub(super) fn touch(&mut self, generation: ConnectionGeneration) {
        if self
            .last_settle
            .is_some_and(|settled| settled.head.1 == generation)
        {
            self.last_settle = None;
        }
    }

    /// Arms every deadline `peer` owes that has no entry yet. Cheap when
    /// nothing is missing: a few flags, no heap operation.
    #[inline]
    pub(super) fn arm(
        &mut self,
        generation: ConnectionGeneration,
        peer: &mut Peer,
        started: Instant,
        credit_progress: Instant,
    ) {
        #[cfg(test)]
        {
            self.settled = None;
        }
        let missing = may_owe(peer) & !peer.armed;
        if missing == 0 {
            return;
        }
        self.arm_missing(generation, peer, missing, started, credit_progress);
    }

    #[cold]
    #[inline(never)]
    fn arm_missing(
        &mut self,
        generation: ConnectionGeneration,
        peer: &mut Peer,
        missing: u8,
        started: Instant,
        credit_progress: Instant,
    ) {
        for kind in PeerDeadline::ALL {
            if missing & kind.bit() == 0 {
                continue;
            }
            #[cfg(test)]
            if planted_unarmed(peer, kind) {
                continue;
            }
            if let Some(at) = deadline_of(peer, kind, started, credit_progress, &self.bounds) {
                peer.armed |= kind.bit();
                self.push(at, generation, kind);
            }
        }
    }

    /// Takes the entries due at `now`: each connection due is added to
    /// `keys` and flagged for its checks (`Peer::deadline_due`); an entry
    /// whose deadline moved later goes back with it, one no longer owed is
    /// dropped.
    pub(super) fn take_due(
        &mut self,
        now: Instant,
        peers: &mut PeerTable,
        started: Instant,
        credit_progress: Instant,
        keys: &mut Vec<ConnectionGeneration>,
    ) {
        #[cfg(test)]
        {
            self.settled = None;
        }
        // Nothing to take while the earliest entry is later than `now`
        // (a pass then neither walks nor compacts the index), unless
        // entries of closed connections are to be dropped.
        if self.earliest().is_some_and(|at| at <= now)
            || self.heap.len() > PeerDeadline::ALL.len() * peers.len() + 64
        {
            self.revalidate(now, peers, started, credit_progress, Some(keys));
        } else {
            #[cfg(test)]
            {
                self.revalidated = Some(now);
            }
        }
    }

    /// Takes the CONNECT deadlines due at `now` of the CONNECTs the
    /// coordinator has taken and not answered (`Peer::connect_taken`): each
    /// such connection goes to `due` once, its CONNECT entry consumed. Every
    /// other entry at or before `now` (another kind, the CONNECT deadline of
    /// a connection whose CONNECT is not taken yet, which the visit judges
    /// with its read grace) goes back unfired at its instant, still due for
    /// `take_due`; one that moved later (a takeover's extension) goes back
    /// at its new instant, one no longer owed is dropped. The index holds
    /// every deadline owed at or before its instant (`arm`), so a CONNECT
    /// past its budget has an entry here, behind whatever other kind.
    pub(super) fn take_due_connects(
        &mut self,
        now: Instant,
        peers: &mut PeerTable,
        started: Instant,
        credit_progress: Instant,
        due: &mut Vec<ConnectionGeneration>,
    ) {
        if self.earliest().is_none_or(|at| at > now) {
            return;
        }
        #[cfg(test)]
        {
            self.settled = None;
        }
        let mut back = std::mem::take(&mut self.scratch);
        while let Some(&Reverse((at, generation, kind))) = self.heap.peek() {
            if at > now {
                break;
            }
            self.heap.pop();
            let Some(peer) = peers.get_mut(&generation) else {
                peers.dead_entries = peers.dead_entries.saturating_sub(1);
                continue;
            };
            if kind != PeerDeadline::Connect {
                back.push((at, generation, kind));
                continue;
            }
            match deadline_of(peer, kind, started, credit_progress, &self.bounds) {
                #[cfg(test)]
                None if PLANTED.with(std::cell::Cell::get) == Planted::NoRevalidation => {
                    back.push((at, generation, kind));
                }
                None => peer.armed &= !kind.bit(),
                Some(actual) if actual > now => back.push((actual, generation, kind)),
                Some(_) if !peer.connect_taken() => back.push((at, generation, kind)),
                Some(_) => {
                    peer.armed &= !kind.bit();
                    if !due.contains(&generation) {
                        due.push(generation);
                    }
                }
            }
        }
        for (at, generation, kind) in back.drain(..) {
            self.push(at, generation, kind);
        }
        self.scratch = back;
    }

    /// Revalidates the entries at or before `now` without firing any: an
    /// entry still due stays, so that the wait after the pass is zero; the
    /// others go back at their instant or are dropped. Afterwards the
    /// earliest entry is due or later than `now`; only a wait needs it
    /// exact (`settle`).
    pub(super) fn prune(
        &mut self,
        now: Instant,
        peers: &mut PeerTable,
        started: Instant,
        credit_progress: Instant,
    ) {
        #[cfg(test)]
        {
            self.revalidated = Some(now);
        }
        self.discard_closed(peers);
        if self.earliest().is_some_and(|at| at <= now) {
            self.revalidate(now, peers, started, credit_progress, None);
        }
    }

    /// Settles the earliest entry before a wait at `now` takes its
    /// instant (`settle_head`): exact, or a lower bound within its cell of
    /// `SETTLE_GRID`. A pass followed by another at once does not need it:
    /// activity only slides entries later, and a stale entry is moved when
    /// it is popped. Neither does a wait less than `SETTLE_GRID` after the
    /// last settle while the earliest entry is the one it settled, is not
    /// due, its connection was not touched since (`touch`) and, a Keep
    /// Alive, its transport heard nothing since: the earliest is then exact
    /// or within its cell, and a busy loop settles about once per cell
    /// instead of at every wait. A packet heard and kept in the transport
    /// (an acknowledgement parked for credit) moves a Keep Alive without a
    /// visit; reading the transport's mark at the row recorded is a load
    /// and a compare. An entry pushed or popped since that changed the
    /// earliest is settled.
    #[inline]
    pub(super) fn settle(
        &mut self,
        now: Instant,
        peers: &mut PeerTable,
        started: Instant,
        credit_progress: Instant,
    ) {
        self.discard_closed(peers);
        if let Some(settled) = self.last_settle
            && now.saturating_duration_since(settled.at) < SETTLE_GRID
            && self
                .heap
                .peek()
                .is_some_and(|Reverse(head)| *head == settled.head && head.0 > now)
            && (settled.head.2 != PeerDeadline::KeepAlive
                || peers.heard_at_row(settled.row, settled.head.1) == Some(settled.heard))
        {
            return;
        }
        self.settle_at(now, peers, started, credit_progress);
    }

    #[inline(never)]
    fn settle_at(
        &mut self,
        now: Instant,
        peers: &mut PeerTable,
        started: Instant,
        credit_progress: Instant,
    ) {
        let heard = self.settle_head(peers, started, credit_progress);
        #[cfg(test)]
        if let Some(between) = BETWEEN_SETTLE_READS.with(|seam| seam.borrow_mut().take()) {
            between(peers);
        }
        // The mark read before the head's deadline was computed: one heard
        // since, even before this record, differs from it.
        self.last_settle = heard.and_then(|heard| {
            let &Reverse(head) = self.heap.peek()?;
            Some(Settled {
                at: now,
                head,
                row: peers.row(&head.1)?,
                heard,
            })
        });
        #[cfg(test)]
        {
            self.settled = Some(now);
        }
    }

    /// Moves the earliest entry to the instant its deadline has now, until
    /// the earliest is exact or within its cell (`SETTLE_GRID`): activity
    /// since it was armed (a packet heard, a visit that found the
    /// connection active, a credit returned) moved its deadline later, and
    /// the wait after the pass would otherwise end at the old instant only
    /// to find nothing due. An entry no longer owed is dropped. One
    /// deadline computed per wait when the head is settled. Returns the
    /// transport's heard mark of the head's connection, read before its
    /// deadline was computed; `None` when no entry is left.
    fn settle_head(
        &mut self,
        peers: &mut PeerTable,
        started: Instant,
        credit_progress: Instant,
    ) -> Option<u64> {
        #[cfg(test)]
        if PLANTED.with(std::cell::Cell::get) == Planted::NoRevalidation {
            let &Reverse((_, generation, _)) = self.heap.peek()?;
            return peers.get(&generation).map(|peer| peer.io.heard_mark());
        }
        while let Some(&Reverse((at, generation, kind))) = self.heap.peek() {
            let Some(peer) = peers.get_mut(&generation) else {
                self.heap.pop();
                peers.dead_entries = peers.dead_entries.saturating_sub(1);
                continue;
            };
            let heard = peer.io.heard_mark();
            match deadline_of(peer, kind, started, credit_progress, &self.bounds) {
                Some(actual) if actual <= at => return Some(heard),
                // Still in the entry's cell: a lower bound less than
                // `SETTLE_GRID` early, kept as it is (activity slides a
                // busy connection's deadline at every packet). A wait that
                // ends at it moves it to its instant (`revalidate`).
                Some(actual) if same_cell(started, at, actual) => return Some(heard),
                // Moved in place: one sift down, not a pop and a push.
                Some(actual) => {
                    if let Some(mut head) = self.heap.peek_mut() {
                        head.0 = (actual, generation, kind);
                    }
                    #[cfg(test)]
                    {
                        self.pushes += 1;
                    }
                }
                None => {
                    self.heap.pop();
                    peer.armed &= !kind.bit();
                }
            }
        }
        None
    }

    /// Drops the entries of removed connections from the head of the
    /// index, so that the wait after a pass ends at a live entry rather
    /// than once at each old instant of a closed connection. Nothing to do
    /// while none is left (`PeerTable::dead_entries`).
    #[inline]
    fn discard_closed(&mut self, peers: &mut PeerTable) {
        while peers.dead_entries != 0
            && let Some(&Reverse((_, generation, _))) = self.heap.peek()
            && !peers.contains_key(&generation)
        {
            self.heap.pop();
            note_end_visited(1);
            peers.dead_entries -= 1;
        }
    }

    fn revalidate(
        &mut self,
        now: Instant,
        peers: &mut PeerTable,
        started: Instant,
        credit_progress: Instant,
        mut fire: Option<&mut Vec<ConnectionGeneration>>,
    ) {
        #[cfg(test)]
        {
            self.revalidated = Some(now);
        }
        let mut later = std::mem::take(&mut self.scratch);
        while let Some(&Reverse((at, generation, kind))) = self.heap.peek() {
            if at > now {
                break;
            }
            self.heap.pop();
            let Some(peer) = peers.get_mut(&generation) else {
                note_end_visited(1);
                peers.dead_entries = peers.dead_entries.saturating_sub(1);
                continue;
            };
            match deadline_of(peer, kind, started, credit_progress, &self.bounds) {
                #[cfg(test)]
                None if PLANTED.with(std::cell::Cell::get) == Planted::NoRevalidation => {
                    later.push((at, generation, kind));
                }
                None => peer.armed &= !kind.bit(),
                Some(actual) if actual > now => later.push((actual, generation, kind)),
                Some(actual) => match fire.as_deref_mut() {
                    None => later.push((actual, generation, kind)),
                    Some(keys) => {
                        peer.armed &= !kind.bit();
                        peer.deadline_due = true;
                        keys.push(generation);
                        if let Some(cold) = peer.cold.as_deref_mut() {
                            match kind {
                                PeerDeadline::TlsGrace => cold.tls_grace = false,
                                #[cfg(test)]
                                PeerDeadline::DeferredWire
                                    if PLANTED.with(std::cell::Cell::get)
                                        == Planted::WireRefires => {}
                                PeerDeadline::DeferredWire => {
                                    cold.wire_fired =
                                        cold.deferred_publish.as_ref().map(|d| d.ingress_order);
                                }
                                _ => {}
                            }
                        }
                    }
                },
            }
        }
        for (at, generation, kind) in later.drain(..) {
            self.push(at, generation, kind);
        }
        self.scratch = later;
        // Entries of closed connections: dropped once they outnumber the
        // live ones (at most one per kind and connection).
        if self.heap.len() > PeerDeadline::ALL.len() * peers.len() + 64 {
            note_end_visited(self.heap.len());
            self.heap
                .retain(|Reverse((_, generation, _))| peers.contains_key(generation));
            peers.dead_entries = 0;
        }
    }
}

/// A defect a test plants in the index to show that the oracle
/// (`Runtime::check_peer_deadlines`) rejects it.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Planted {
    None,
    /// The CONNECT deadline is never armed: a finite deadline is missing.
    NoConnect,
    /// Entries past are kept unrevalidated: a genuinely idle broker would
    /// wait zero.
    NoRevalidation,
    /// Keep Alive is never armed: missing once past, or behind an earlier
    /// entry of another kind.
    NoKeepAlive,
    /// A one-shot deadline (TLS grace, wire progress) is recorded as fired
    /// when armed, and never held.
    OneShotForgotten,
    /// A fired wire progress deadline is not recorded as fired: the same
    /// entry fires again at every pass.
    WireRefires,
}

/// Whether the defect planted leaves `kind` unarmed for `peer`, which it
/// may record as fired (tests).
#[cfg(test)]
fn planted_unarmed(peer: &mut Peer, kind: PeerDeadline) -> bool {
    match (PLANTED.with(std::cell::Cell::get), kind) {
        (Planted::NoConnect, PeerDeadline::Connect)
        | (Planted::NoKeepAlive, PeerDeadline::KeepAlive) => true,
        (Planted::OneShotForgotten, PeerDeadline::TlsGrace) => {
            peer.cold_mut().tls_grace = false;
            true
        }
        (Planted::OneShotForgotten, PeerDeadline::DeferredWire) => {
            let cold = peer.cold_mut();
            cold.wire_fired = cold.deferred_publish.as_ref().map(|d| d.ingress_order);
            true
        }
        _ => false,
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static PLANTED: std::cell::Cell<Planted> = const { std::cell::Cell::new(Planted::None) };
    /// Run once by the next settle of this thread after it computed the
    /// earliest entry's deadline and before it recorded the settle
    /// (tests): a packet heard there by a transport.
    pub(super) static BETWEEN_SETTLE_READS: std::cell::RefCell<Option<BetweenSettleReads>> =
        const { std::cell::RefCell::new(None) };
}

/// What a test runs between the two reads of a settle.
#[cfg(test)]
type BetweenSettleReads = Box<dyn FnOnce(&PeerTable)>;
