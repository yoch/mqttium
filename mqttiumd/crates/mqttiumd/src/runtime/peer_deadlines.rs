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
//! One ordered set holds an entry per (connection, kind) armed; a bit of
//! `Peer::armed` says that the entry exists, `Peer::held` at which
//! instant: a connection that goes takes its own entries with it
//! (`forget`), whatever the others hold. An entry is a lower bound of
//! its deadline: the last packet heard or a credit returned only move a
//! deadline later, and the entry slides when it falls due (no operation
//! on the set per packet). An entry due at `now` is revalidated
//! against the connection: dropped when the connection no longer owes
//! the kind, moved to the instant it has now when that is later, and
//! otherwise fired: the connection is visited with its checks
//! (`Peer::deadline_due`). A fired kind is armed again only when the
//! connection still owes it after the visit (`arm`), which the one-shot
//! kinds (TLS grace, wire progress) record as fired.
//!
//! The strict checks (`now - base > span`) fire at `base + span + 1 ns`
//! (`fire_instant`): on the nanosecond clock of `Instant` the two are the
//! same condition, and a wake at exactly `base + span` does not spin.
use super::{
    CLOSE_FLUSH_FALLBACK, ConnectionGeneration, Peer, PeerTable, note_end_visited, ns_since,
};
use crate::settings::Bounds;
use mqttiumd_contract::packet::InboundPacket;
use std::collections::BTreeSet;
use std::ops::Bound;
use std::time::{Duration, Instant};

/// How long a TLS connection whose input ended waits for the frame facts
/// of its exchange before it is closed anyway.
pub(super) const TLS_TERMINAL_GRACE: Duration = Duration::from_millis(300);
/// How long a publication past the window that MQTT 5 announces waits for
/// the report of an answer that its client says it has.
pub(super) const WIRE_PROGRESS: Duration = Duration::from_millis(500);
/// How long a connection stays idle before its queues are shrunk.
pub(super) const IDLE_SHRINK: Duration = Duration::from_millis(200);

/// When the broker last moved what a connection may wait for.
#[derive(Clone, Copy)]
pub(super) struct Progress {
    /// It returned a credit while a connection waited for one.
    pub(super) credit: Instant,
    /// The head of the packets put aside (`Runtime::deferred_inputs`) was
    /// taken or given up: every packet behind it is nearer to its turn.
    pub(super) line: Instant,
}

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
    /// A packet waiting for a credit while the broker returns none, or the
    /// end of a connection waiting for what its client sent before it while
    /// none of it is taken (`EndWait`) (`CAPACITY_WAIT`, strict).
    CapacityWait,
    /// A take-over that waits for what the client sent on this connection to
    /// be read (`PeerCold::takeover_look`, not strict).
    Takeover,
    /// One and a half Keep Alive of silence (strict).
    KeepAlive,
    /// Queues idle long enough to be shrunk (`IDLE_SHRINK`, not strict).
    IdleShrink,
}

impl PeerDeadline {
    pub(super) const ALL: [Self; 8] = [
        Self::CloseFlush,
        Self::TlsGrace,
        Self::Connect,
        Self::DeferredWire,
        Self::CapacityWait,
        Self::Takeover,
        Self::KeepAlive,
        Self::IdleShrink,
    ];

    #[inline]
    pub(super) fn bit(self) -> u8 {
        1 << self as u8
    }
}

/// An entry of the index: an instant, in nanoseconds since the run's
/// start, a connection and the kind of deadline it owes.
type Entry = (u64, ConnectionGeneration, PeerDeadline);

/// The instant at which `peer` is due for `kind`, from its own fields, or
/// `None` when it does not owe it. A retiring connection owes the wait of its
/// end for the packets the core has put aside, if any (`EndWait`), and nothing
/// else: its task and its terminal facts signal. Closing suspends the CONNECT
/// deadline, the credit wait, the wire progress, Keep Alive and shrinking, as
/// in `Runtime::peer_deadline_check`.
pub(super) fn deadline_of(
    peer: &Peer,
    kind: PeerDeadline,
    started: Instant,
    progress: Progress,
    bounds: &Bounds,
) -> Option<Instant> {
    let cold = peer.cold.as_deref();
    let end = || {
        cold.and_then(|c| c.end_wait.as_ref())
            .and_then(|wait| wait.limit(progress.line, bounds.credit))
    };
    if cold.is_some_and(|c| c.retire_code.is_some()) {
        return (kind == PeerDeadline::CapacityWait).then(end).flatten();
    }
    let closing = cold.and_then(|c| c.closing).map(|f| (f.code, f.decided));
    match kind {
        PeerDeadline::CloseFlush => {
            closing.and_then(|(_, since)| fire_instant(since, CLOSE_FLUSH_FALLBACK, true))
        }
        PeerDeadline::TlsGrace => closing
            .filter(|_| cold.is_some_and(|c| c.tls_grace))
            .and_then(|(_, since)| fire_instant(since, TLS_TERMINAL_GRACE, false)),
        // Once the close is decided, the waiting publication is not taken
        // (`Runtime::retry_deferred_publish`), and the flush has its limit.
        PeerDeadline::DeferredWire => cold
            .filter(|_| closing.is_none())
            .and_then(|c| {
                c.deferred_publish
                    .as_ref()
                    .filter(|d| d.wire && c.wire_fired != Some(d.ingress_order))
            })
            .and_then(|d| fire_instant(d.since, WIRE_PROGRESS, true)),
        // Once the close is decided, its flush has the limit.
        _ if closing.is_some() => None,
        PeerDeadline::CapacityWait => {
            let credit = cold
                .and_then(|c| c.capacity_wait)
                .and_then(|since| fire_instant(since.max(progress.credit), bounds.credit, true));
            [credit, end()].into_iter().flatten().min()
        }
        PeerDeadline::Takeover => cold.and_then(|c| c.takeover_look),
        PeerDeadline::Connect => (peer.pending || !peer.connected)
            .then(|| peer.connect_at(started, bounds.connect))
            .flatten(),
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
        if cold.capacity_wait.is_some() || cold.end_wait.is_some() {
            kinds |= PeerDeadline::CapacityWait.bit();
        }
        if cold.takeover_look.is_some() {
            kinds |= PeerDeadline::Takeover.bit();
        }
    }
    kinds
}

/// Whether the publication `peer` keeps waiting for its window is past
/// its wire progress deadline at `now` while its window still refuses it,
/// the connection not closing: the condition on which
/// `Runtime::retry_deferred_publish` closes the connection, decided without
/// the room that retry needs to queue it.
pub(super) fn wire_progress_overdue(peer: &Peer, now: Instant) -> bool {
    let Some(deferred) = peer.deferred_publish().filter(|d| d.wire) else {
        return false;
    };
    if peer.closing().is_some() {
        return false;
    }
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
    head: Entry,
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
    owed: BTreeSet<Entry>,
    /// The earliest entry of `owed`, with its instant: read at every pass,
    /// where the set is searched only when an entry moves.
    first: Option<(Instant, Entry)>,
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
    /// has met yet).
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
        self.first.map(|(at, _)| at)
    }

    /// The earliest entry and its kind (tests).
    #[cfg(test)]
    pub(super) fn head(&self) -> Option<(Instant, PeerDeadline)> {
        self.first().map(|(at, _, kind)| (at, kind))
    }

    /// The earliest entry (tests).
    #[cfg(test)]
    pub(super) fn first(&self) -> Option<(Instant, ConnectionGeneration, PeerDeadline)> {
        self.first
            .map(|(at, (_, generation, kind))| (at, generation, kind))
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.owed.len()
    }

    /// The entries, earliest first (tests).
    #[cfg(test)]
    pub(super) fn entries(
        &self,
        started: Instant,
    ) -> impl Iterator<Item = (Instant, ConnectionGeneration, PeerDeadline)> {
        self.owed
            .iter()
            .map(move |&(at, generation, kind)| (instant(started, at), generation, kind))
    }

    /// The entries held are those the connections have armed (tests).
    #[cfg(test)]
    pub(super) fn check_held(&self, peers: &PeerTable) {
        let held = peers
            .iter()
            .flat_map(|(&generation, peer)| {
                PeerDeadline::ALL
                    .into_iter()
                    .filter(|kind| peer.armed & kind.bit() != 0)
                    .map(move |kind| (peer.held[kind as usize], generation, kind))
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(
            self.owed, held,
            "the index holds other deadlines than the connections"
        );
        assert_eq!(self.first.map(|(_, first)| first), held.first().copied());
    }

    /// Holds the entry of `kind` of `peer`, which has none, at `at`.
    pub(super) fn push(
        &mut self,
        at: Instant,
        generation: ConnectionGeneration,
        kind: PeerDeadline,
        peer: &mut Peer,
        started: Instant,
    ) {
        #[cfg(test)]
        {
            self.pushes += 1;
        }
        let entry = (ns_since(started, at), generation, kind);
        peer.armed |= kind.bit();
        peer.held[kind as usize] = entry.0;
        self.owed.insert(entry);
        if self.first.is_none_or(|(_, first)| entry < first) {
            self.first = Some((instant(started, entry.0), entry));
        }
    }

    /// Removes the entry of `kind` of `peer`, which has one.
    fn remove(
        &mut self,
        generation: ConnectionGeneration,
        kind: PeerDeadline,
        peer: &mut Peer,
        started: Instant,
    ) {
        peer.armed &= !kind.bit();
        self.discard((peer.held[kind as usize], generation, kind), started);
    }

    fn discard(&mut self, entry: Entry, started: Instant) {
        self.owed.remove(&entry);
        if self.first.is_some_and(|(_, first)| first == entry) {
            self.first = self
                .owed
                .first()
                .map(|&first| (instant(started, first.0), first));
        }
    }

    /// Moves the entry of `kind` of `peer` to `at`.
    fn slide(
        &mut self,
        at: Instant,
        generation: ConnectionGeneration,
        kind: PeerDeadline,
        peer: &mut Peer,
        started: Instant,
    ) {
        self.remove(generation, kind, peer, started);
        self.push(at, generation, kind, peer, started);
    }

    /// `peer` goes: its entries go with it.
    pub(super) fn forget(
        &mut self,
        generation: ConnectionGeneration,
        peer: &Peer,
        started: Instant,
    ) {
        for kind in PeerDeadline::ALL {
            if peer.armed & kind.bit() != 0 {
                note_end_visited(1);
                self.discard((peer.held[kind as usize], generation, kind), started);
            }
        }
    }

    /// The entry after `met`, or the earliest, when it is due at `now`.
    #[inline]
    fn next_due(&self, met: Option<Entry>, now: u64) -> Option<Entry> {
        match met {
            None => self.first.map(|(_, first)| first),
            Some(met) => self
                .owed
                .range((Bound::Excluded(met), Bound::Unbounded))
                .next()
                .copied(),
        }
        .filter(|(at, ..)| *at <= now)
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
    /// nothing is missing: a few flags, no operation on the set.
    #[inline]
    pub(super) fn arm(
        &mut self,
        generation: ConnectionGeneration,
        peer: &mut Peer,
        started: Instant,
        progress: Progress,
    ) {
        #[cfg(test)]
        {
            self.settled = None;
        }
        let missing = may_owe(peer) & !peer.armed;
        if missing == 0 {
            return;
        }
        self.arm_missing(generation, peer, missing, started, progress);
    }

    #[cold]
    #[inline(never)]
    fn arm_missing(
        &mut self,
        generation: ConnectionGeneration,
        peer: &mut Peer,
        missing: u8,
        started: Instant,
        progress: Progress,
    ) {
        for kind in PeerDeadline::ALL {
            if missing & kind.bit() == 0 {
                continue;
            }
            #[cfg(test)]
            if planted_unarmed(peer, kind) {
                continue;
            }
            if let Some(at) = deadline_of(peer, kind, started, progress, &self.bounds) {
                self.push(at, generation, kind, peer, started);
            }
        }
    }

    /// Takes the entries due at `now`: each connection due is added to
    /// `keys` and flagged for its checks (`Peer::deadline_due`); an entry
    /// whose deadline moved later moves with it, one no longer owed is
    /// dropped.
    pub(super) fn take_due(
        &mut self,
        now: Instant,
        peers: &mut PeerTable,
        started: Instant,
        progress: Progress,
        keys: &mut Vec<ConnectionGeneration>,
    ) {
        #[cfg(test)]
        {
            self.settled = None;
        }
        self.revalidate(now, peers, started, progress, Some(keys));
    }

    /// Takes the CONNECT deadlines due at `now` of the CONNECTs the
    /// coordinator has taken and not answered (`Peer::connect_taken`): each
    /// such connection goes to `due` once, its CONNECT entry consumed. Every
    /// other entry at or before `now` (another kind, the CONNECT deadline of
    /// a connection whose CONNECT is not taken yet, which the visit judges
    /// with its read grace) stays unfired at its instant, still due for
    /// `take_due`; one that moved later (a takeover's extension) moves to
    /// its new instant, one no longer owed is dropped. The index holds
    /// every deadline owed at or before its instant (`arm`), so a CONNECT
    /// past its budget has an entry here, behind whatever other kind.
    pub(super) fn take_due_connects(
        &mut self,
        now: Instant,
        peers: &mut PeerTable,
        started: Instant,
        progress: Progress,
        due: &mut Vec<ConnectionGeneration>,
    ) {
        if self.earliest().is_none_or(|at| at > now) {
            return;
        }
        #[cfg(test)]
        {
            self.settled = None;
        }
        let until = ns_since(started, now);
        let mut met = None;
        while let Some(entry) = self.next_due(met, until) {
            met = Some(entry);
            let (_, generation, kind) = entry;
            if kind != PeerDeadline::Connect {
                continue;
            }
            let Some(peer) = peers.get_mut(&generation) else {
                self.discard(entry, started);
                continue;
            };
            match deadline_of(peer, kind, started, progress, &self.bounds) {
                #[cfg(test)]
                None if PLANTED.with(std::cell::Cell::get) == Planted::NoRevalidation => {}
                None => self.remove(generation, kind, peer, started),
                Some(actual) if actual > now => {
                    self.slide(actual, generation, kind, peer, started);
                }
                Some(_) if !peer.connect_taken() => {}
                Some(_) => {
                    self.remove(generation, kind, peer, started);
                    if !due.contains(&generation) {
                        due.push(generation);
                    }
                }
            }
        }
    }

    /// Revalidates the entries at or before `now` without firing any: an
    /// entry still due stays, so that the wait after the pass is zero; the
    /// others move to their instant or are dropped. Afterwards the
    /// earliest entry is due or later than `now`; only a wait needs it
    /// exact (`settle`).
    pub(super) fn prune(
        &mut self,
        now: Instant,
        peers: &mut PeerTable,
        started: Instant,
        progress: Progress,
    ) {
        self.revalidate(now, peers, started, progress, None);
    }

    /// Settles the earliest entry before a wait at `now` takes its
    /// instant (`settle_head`): exact, or a lower bound within its cell of
    /// `SETTLE_GRID`. A pass followed by another at once does not need it:
    /// activity only slides entries later, and a stale entry is moved when
    /// it falls due. Neither does a wait less than `SETTLE_GRID` after the
    /// last settle while the earliest entry is the one it settled, is not
    /// due, its connection was not touched since (`touch`) and, a Keep
    /// Alive, its transport heard nothing since: the earliest is then exact
    /// or within its cell, and a busy loop settles about once per cell
    /// instead of at every wait. A packet heard and kept in the transport
    /// (an acknowledgement parked for credit) moves a Keep Alive without a
    /// visit; reading the transport's mark at the row recorded is a load
    /// and a compare. An entry pushed or removed since that changed the
    /// earliest is settled.
    #[inline]
    pub(super) fn settle(
        &mut self,
        now: Instant,
        peers: &mut PeerTable,
        started: Instant,
        progress: Progress,
    ) {
        if let Some(settled) = self.last_settle
            && now.saturating_duration_since(settled.at) < SETTLE_GRID
            && self
                .first
                .is_some_and(|(at, head)| head == settled.head && at > now)
            && (settled.head.2 != PeerDeadline::KeepAlive
                || peers.heard_at_row(settled.row, settled.head.1) == Some(settled.heard))
        {
            return;
        }
        self.settle_at(now, peers, started, progress);
    }

    #[inline(never)]
    fn settle_at(
        &mut self,
        now: Instant,
        peers: &mut PeerTable,
        started: Instant,
        progress: Progress,
    ) {
        let heard = self.settle_head(peers, started, progress);
        #[cfg(test)]
        if let Some(between) = BETWEEN_SETTLE_READS.with(|seam| seam.borrow_mut().take()) {
            between(peers);
        }
        // The mark read before the head's deadline was computed: one heard
        // since, even before this record, differs from it.
        self.last_settle = heard.and_then(|heard| {
            let (_, head) = self.first?;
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
        progress: Progress,
    ) -> Option<u64> {
        #[cfg(test)]
        if PLANTED.with(std::cell::Cell::get) == Planted::NoRevalidation {
            let (_, (_, generation, _)) = self.first?;
            return peers.get(&generation).map(|peer| peer.io.heard_mark());
        }
        while let Some((at, entry @ (_, generation, kind))) = self.first {
            let Some(peer) = peers.get_mut(&generation) else {
                self.discard(entry, started);
                continue;
            };
            let heard = peer.io.heard_mark();
            match deadline_of(peer, kind, started, progress, &self.bounds) {
                Some(actual) if actual <= at => return Some(heard),
                // Still in the entry's cell: a lower bound less than
                // `SETTLE_GRID` early, kept as it is (activity slides a
                // busy connection's deadline at every packet). A wait that
                // ends at it moves it to its instant (`revalidate`).
                Some(actual) if same_cell(started, at, actual) => return Some(heard),
                Some(actual) => self.slide(actual, generation, kind, peer, started),
                None => self.remove(generation, kind, peer, started),
            }
        }
        None
    }

    fn revalidate(
        &mut self,
        now: Instant,
        peers: &mut PeerTable,
        started: Instant,
        progress: Progress,
        mut fire: Option<&mut Vec<ConnectionGeneration>>,
    ) {
        #[cfg(test)]
        {
            self.revalidated = Some(now);
        }
        if self.earliest().is_none_or(|at| at > now) {
            return;
        }
        let until = ns_since(started, now);
        let mut met = None;
        while let Some(entry) = self.next_due(met, until) {
            met = Some(entry);
            let (_, generation, kind) = entry;
            let Some(peer) = peers.get_mut(&generation) else {
                self.discard(entry, started);
                continue;
            };
            match deadline_of(peer, kind, started, progress, &self.bounds) {
                #[cfg(test)]
                None if PLANTED.with(std::cell::Cell::get) == Planted::NoRevalidation => {}
                None => self.remove(generation, kind, peer, started),
                Some(actual) if actual > now => {
                    self.slide(actual, generation, kind, peer, started);
                }
                Some(_) => {
                    let Some(keys) = fire.as_deref_mut() else {
                        continue;
                    };
                    self.remove(generation, kind, peer, started);
                    peer.deadline_due = true;
                    keys.push(generation);
                    if let Some(cold) = peer.cold.as_deref_mut() {
                        match kind {
                            PeerDeadline::TlsGrace => cold.tls_grace = false,
                            #[cfg(test)]
                            PeerDeadline::DeferredWire
                                if PLANTED.with(std::cell::Cell::get) == Planted::WireRefires => {}
                            PeerDeadline::DeferredWire => {
                                cold.wire_fired =
                                    cold.deferred_publish.as_ref().map(|d| d.ingress_order);
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
    }
}

/// The instant `at` nanoseconds after `started`.
#[inline]
fn instant(started: Instant, at: u64) -> Instant {
    started + Duration::from_nanos(at)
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
