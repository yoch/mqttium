//! The set-forming rules (`plan`) explored with what the first model
//! leaves out: unsettled closes, the interactive class split into closes
//! (rank 0) and opens (rank 1) in one total order `(stamp, rank, seq)`, a
//! close that a waiting open of its session depends on taking the open's
//! stamp, operations parked out of the classes while their session has a
//! blocking close and promoted when the count of blocking closes reaches
//! zero on any departure, connection identity, a room of a few
//! operations instead of a yes or no, and the receipts: one kept for opens,
//! and those the rest of the traffic takes or gives back, the last of which
//! no open takes. An operation that finds none waits, and those that open,
//! or those that do not, go on past it. The sessions of every other client have
//! subscriptions: what ends one changes the routes, and waits for the
//! subscription change with the store, or for another such operation while a
//! packet waits. The others go on past it too.
//!
//! Every state reachable from the empty one within the depth is explored
//! breadth first, once for all those that differ only by the names of their
//! clients and connections; the cycle search looks for a reachable cycle, every
//! answer of which includes the oldest live flight, along which an eligible
//! operation waits while the other class is admitted.

use super::super::*;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::time::Instant;

const LIMITS: Limits = Limits {
    places: 3,
    open_reserve: 1,
};

/// The most receipts free beside the one kept for opens.
const RECEIPTS: u8 = 3;

/// Of these, the last ones, that no open takes.
const LAST: u8 = 1;

/// The rules of parking under exploration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Rules {
    /// The specified rules.
    Specified,
    /// Promotion only when the last blocking close leaves the settled
    /// closes: one that leaves unsettled (cancelled, turned into a close
    /// without store work) promotes nothing.
    PromoteFromSettledOnly,
    /// Nothing is parked and nothing re-keyed: a blocked operation stays
    /// visible in its class.
    VisibleBlocked,
    /// No receipt is kept for opens.
    NoOpenPart,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum K {
    OpenFresh,
    OpenResume,
    OpenReplaces,
    Close,
    Expire,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Op {
    kind: K,
    client: u8,
    /// Connection generation (an expiry has none).
    generation: u8,
    stamp: u8,
    seq: u8,
    cohorts: u8,
    overtakes: u8,
    behind_other: bool,
    watched: bool,
}

impl Op {
    fn opens(&self) -> bool {
        matches!(self.kind, K::OpenFresh | K::OpenResume | K::OpenReplaces)
    }
    fn session(&self) -> Option<u8> {
        (self.kind != K::OpenFresh).then_some(self.client)
    }
    fn connection(&self) -> Option<u8> {
        (self.kind != K::Expire).then_some(self.client * 2 + self.generation)
    }
    fn rank(&self) -> u8 {
        u8::from(self.opens())
    }
    fn key(&self) -> u64 {
        (u64::from(self.stamp) * 2 + u64::from(self.rank())) * 64 + u64::from(self.seq)
    }
    fn mutates_routes(&self) -> bool {
        matches!(self.kind, K::OpenReplaces | K::Close | K::Expire) && self.client.is_multiple_of(2)
    }
    fn entry(&self) -> Entry<u8, u8, u8> {
        Entry {
            key: self.key(),
            opens: self.opens(),
            creates_session: self.kind == K::OpenFresh,
            may_fence: matches!(self.kind, K::OpenReplaces | K::Close | K::Expire),
            mutates_routes: self.mutates_routes(),
            client: self.client,
            session: self.session(),
            connection: self.connection(),
        }
    }
    fn class(&self) -> Class {
        if self.kind == K::Expire {
            Class::Background
        } else {
            Class::Interactive
        }
    }
    fn shares(&self, o: &Op) -> bool {
        self.client == o.client
            || (self.session().is_some() && self.session() == o.session())
            || (self.connection().is_some() && self.connection() == o.connection())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct D {
    closes: Vec<Op>,
    opens: Vec<Op>,
    unsettled: Vec<Op>,
    bg: Vec<Op>,
    parked: Vec<Op>,
    /// Live flights, oldest first.
    live: Vec<Op>,
    route: bool,
    retry: bool,
    /// A subscription change is with the store.
    change: bool,
    room: u8,
    /// Receipts kept for opens, whatever the rest of the traffic takes.
    part: u8,
    /// Receipts free beside them; every live operation holds one of these,
    /// or of the part.
    receipts: u8,
    turn: Turn,
    /// The next set formed is executed up to this many members less one.
    cut: u8,
    hit: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Ev {
    Open(K, u8, u8),
    Close(u8, u8),
    Expire(u8),
    Settle,
    /// The unsettled close leaves without store work.
    Leave,
    DropClose(u8),
    DropOpen(u8),
    DropBg(u8),
    DropParked(u8),
    Commit(u8),
    Refuse(u8),
    Route,
    Retry,
    /// A subscription change goes to the store, or its answer comes.
    Change,
    Room,
    /// Receipts taken or given back by operations of another kind.
    Receipts,
}

#[derive(Clone, Copy)]
struct Cfg {
    rules: Rules,
    depth: usize,
    clients: u8,
}

#[derive(Debug)]
struct Violation {
    property: &'static str,
    detail: String,
}

impl D {
    fn new(rules: Rules) -> Self {
        D {
            closes: Vec::new(),
            opens: Vec::new(),
            unsettled: Vec::new(),
            bg: Vec::new(),
            parked: Vec::new(),
            live: Vec::new(),
            route: false,
            retry: false,
            change: false,
            room: 3,
            part: u8::from(rules != Rules::NoOpenPart),
            receipts: RECEIPTS,
            turn: Turn::default(),
            cut: 0,
            hit: false,
        }
    }
    fn change_live(&self) -> bool {
        self.live.iter().any(Op::mutates_routes)
    }
    /// The part of the opens that none of them holds.
    fn held(&self) -> u8 {
        let live = self.live.iter().filter(|o| o.opens()).count();
        self.part - self.part.min(live as u8)
    }
    fn open_receipts(&self) -> u8 {
        self.held() + self.receipts.saturating_sub(LAST)
    }
    fn interactive(&self) -> Vec<Op> {
        let mut v: Vec<Op> = self.closes.iter().chain(&self.opens).copied().collect();
        v.sort_by_key(Op::key);
        v
    }
    fn waiting(&self) -> impl Iterator<Item = &Op> {
        self.closes
            .iter()
            .chain(&self.opens)
            .chain(&self.unsettled)
            .chain(&self.bg)
            .chain(&self.parked)
    }
    fn blocking(&self, session: Option<u8>) -> bool {
        session.is_some()
            && self
                .closes
                .iter()
                .chain(&self.unsettled)
                .any(|c| c.session() == session)
    }
    fn next_stamp(&self) -> u8 {
        self.waiting().map(|o| o.stamp + 1).max().unwrap_or(0)
    }
    fn next_seq(&self) -> u8 {
        self.waiting().map(|o| o.seq + 1).max().unwrap_or(0)
    }
    /// Stamps and sequences renumbered densely, keeping their order.
    fn normalize(&mut self) {
        let mut stamps: Vec<u8> = self.waiting().map(|o| o.stamp).collect();
        stamps.sort_unstable();
        stamps.dedup();
        let mut seqs: Vec<u8> = self.waiting().map(|o| o.seq).collect();
        seqs.sort_unstable();
        for v in [
            &mut self.closes,
            &mut self.opens,
            &mut self.unsettled,
            &mut self.bg,
            &mut self.parked,
        ] {
            for o in v.iter_mut() {
                o.stamp =
                    u8::try_from(stamps.binary_search(&o.stamp).expect("known")).expect("small");
                o.seq = u8::try_from(seqs.binary_search(&o.seq).expect("known")).expect("small");
            }
            v.sort();
        }
    }
    /// The state's representative among those that differ only by names.
    ///
    /// The rules compare clients, sessions and connections for equality and
    /// nothing else (`plan` knows only that these types are `PartialEq`), so
    /// two states are the same up to an exchange of the two connections of
    /// a client, or of two clients that both have subscriptions, or both
    /// none. The names are given again in the order in which the waiting
    /// operations came, then that of the live ones. A cycle over
    /// representatives is a cycle of the states: followed again as many
    /// times as its exchange needs, it comes back to the names it left.
    fn canonical(mut self) -> Self {
        self.normalize();
        let mut order: Vec<Op> = self.waiting().copied().collect();
        order.sort_unstable_by_key(|o| o.seq);
        order.extend(&self.live);
        let mut clients: Vec<(u8, u8)> = Vec::new();
        let mut generations: Vec<(u8, u8)> = Vec::new();
        for o in &order {
            if !clients.iter().any(|&(from, _)| from == o.client) {
                let same = clients.iter().filter(|c| c.0 % 2 == o.client % 2).count();
                clients.push((o.client, o.client % 2 + 2 * same as u8));
            }
            if o.connection().is_some() && !generations.iter().any(|&(c, _)| c == o.client) {
                generations.push((o.client, o.generation));
            }
        }
        for v in [
            &mut self.closes,
            &mut self.opens,
            &mut self.unsettled,
            &mut self.bg,
            &mut self.parked,
            &mut self.live,
        ] {
            for o in v.iter_mut() {
                if o.connection().is_some() {
                    let first = generations
                        .iter()
                        .find(|g| g.0 == o.client)
                        .expect("named")
                        .1;
                    o.generation = u8::from(o.generation != first);
                }
                o.client = clients.iter().find(|c| c.0 == o.client).expect("named").1;
            }
        }
        for v in [
            &mut self.closes,
            &mut self.opens,
            &mut self.unsettled,
            &mut self.bg,
            &mut self.parked,
        ] {
            v.sort();
        }
        self
    }
    /// Promotes the parked operations of `session` once no close blocks it.
    fn promote(&mut self, session: Option<u8>) {
        if self.blocking(session) {
            return;
        }
        let (back, keep): (Vec<Op>, Vec<Op>) =
            self.parked.iter().partition(|o| o.session() == session);
        self.parked = keep;
        for o in back {
            if o.kind == K::Expire {
                self.bg.push(o);
            } else {
                self.opens.push(o);
            }
        }
    }
    fn place(&mut self, op: Op, rules: Rules) {
        let blocked =
            rules != Rules::VisibleBlocked && op.kind != K::Close && self.blocking(op.session());
        if blocked {
            self.parked.push(op);
        } else if op.kind == K::Expire {
            self.bg.push(op);
        } else if op.kind == K::Close {
            self.closes.push(op);
        } else {
            self.opens.push(op);
        }
    }
}

impl std::fmt::Display for D {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ops = |v: &[Op]| {
            v.iter()
                .map(|o| {
                    format!(
                        "{}{:?}(c{}g{} k{}.{}.{})",
                        if o.watched { "*" } else { "" },
                        o.kind,
                        o.client,
                        o.generation,
                        o.stamp,
                        o.rank(),
                        o.seq
                    )
                })
                .collect::<Vec<_>>()
                .join(" ")
        };
        write!(
            f,
            "closes=[{}] opens=[{}] unsettled=[{}] bg=[{}] parked=[{}] live=[{}] route={} retry={} change={} room={} receipts={} bg_next={} cohort_bg={}",
            ops(&self.closes),
            ops(&self.opens),
            ops(&self.unsettled),
            ops(&self.bg),
            ops(&self.parked),
            ops(&self.live),
            self.route,
            self.retry,
            self.change,
            self.room,
            self.receipts,
            self.turn.bg_next,
            self.turn.cohort_bg
        )
    }
}

// ---- The oracle.

/// An operation that finds no receipt: the owner refuses it, and what lets
/// it go is a receipt, not an operation admitted or answered before it.
fn lacks_receipt(d: &D, op: &Op) -> bool {
    if op.opens() {
        d.open_receipts() == 0
    } else {
        d.receipts == 0
    }
}

/// An operation that changes the routes, while what names them holds it.
fn held(d: &D, op: &Op) -> bool {
    op.mutates_routes() && (d.change || (d.route && d.change_live()))
}

/// `Owner::lifecycle_admits` (no fenced end in this model) with the
/// persistence room, `taken` operations already stepped in this set, and the
/// receipts.
fn owner_admits(d: &D, op: &Op, taken: usize) -> bool {
    if usize::from(d.room) <= taken || lacks_receipt(d, op) || held(d, op) {
        return false;
    }
    let e = op.entry();
    let flights: Vec<Entry<u8, u8, u8>> = d.live.iter().map(Op::entry).collect();
    if e.may_fence && flights.iter().filter(|f| f.may_fence).count() >= LIMITS.places {
        return false;
    }
    if flights.is_empty() {
        return true;
    }
    if flights.len() >= LIMITS.places {
        return false;
    }
    if !e.opens
        && flights.iter().filter(|f| !f.opens).count() >= LIMITS.places - LIMITS.open_reserve
    {
        return false;
    }
    !flights.iter().any(|f| {
        f.client == e.client
            || (e.session.is_some() && f.session == e.session)
            || (e.connection.is_some() && f.connection == e.connection)
    })
}

/// A waiting operation that must go before `op`: an earlier one (by the
/// total order) sharing its client, session or connection, a close of its
/// session wherever it waits, and for an expiry any close of its session.
fn predecessor(d: &D, op: &Op) -> bool {
    d.waiting().any(|o| {
        o != op
            && ((o.kind == K::Close
                && op.session().is_some()
                && o.session() == op.session()
                && (op.kind != K::Close || o.key() < op.key()))
                || (op.class() == Class::Interactive
                    && o.class() == Class::Interactive
                    && o.key() < op.key()
                    && o.shares(op)))
    })
}

fn eligible(d: &D, op: &Op) -> bool {
    !predecessor(d, op)
        && !d.live.iter().any(|f| f.shares(op))
        && !lacks_receipt(d, op)
        && !held(d, op)
}

fn needs_empty(d: &D, op: &Op) -> bool {
    !d.live.is_empty()
        && !owner_admits(d, op, 0)
        && {
            let mut empty = d.clone();
            empty.live.clear();
            owner_admits(&empty, op, 0)
        }
        && !(!op.opens()
            && d.live.iter().filter(|f| !f.opens()).count() >= LIMITS.places - LIMITS.open_reserve)
}

fn class_ops(d: &D, class: Class) -> Vec<Op> {
    match class {
        Class::Interactive => d.interactive(),
        Class::Background => d.bg.clone(),
    }
}

fn lead(d: &D) -> Class {
    let bg = if d.live.is_empty() {
        d.turn.bg_next && !d.bg.is_empty()
    } else {
        d.turn.cohort_bg
    };
    if bg {
        Class::Background
    } else {
        Class::Interactive
    }
}

fn other(c: Class) -> Class {
    match c {
        Class::Interactive => Class::Background,
        Class::Background => Class::Interactive,
    }
}

/// Every eligible operation of `class` that could be admitted, in its
/// class order: settled closes, opens and expiries, and the parked ones
/// (parked rightly, they are never eligible); never an unsettled close.
fn eligible_of(d: &D, class: Class) -> Vec<Op> {
    let mut v: Vec<Op> = d
        .closes
        .iter()
        .chain(&d.opens)
        .chain(&d.bg)
        .chain(&d.parked)
        .filter(|o| o.class() == class && eligible(d, o))
        .copied()
        .collect();
    v.sort_by_key(|o| {
        if class == Class::Interactive {
            o.key()
        } else {
            u64::from(o.seq)
        }
    });
    v
}

fn other_waits(d: &D) -> bool {
    !eligible_of(d, other(lead(d))).is_empty()
}

fn oldest_eligible(d: &D, class: Class) -> Option<Op> {
    eligible_of(d, class).into_iter().min_by_key(|o| o.seq)
}

fn update(d: &mut D, target: &Op, f: impl Fn(&mut Op)) {
    for v in [
        &mut d.closes,
        &mut d.opens,
        &mut d.unsettled,
        &mut d.bg,
        &mut d.parked,
    ] {
        for o in v.iter_mut() {
            if o == target {
                f(o);
            }
        }
    }
}

/// `d` as the owner sees it at the step of `op`, `taken` others of its set
/// being admitted. A class may leave a place to an end of the other
/// (`Limits::passes`).
fn check_admit(d: &D, op: &Op, taken: usize, leaves: Option<Class>) -> Result<(), Violation> {
    let fail = |property, detail: String| Err(Violation { property, detail });
    if !owner_admits(d, op, taken) {
        return fail("safety: admitted what the owner refuses", format!("{op:?}"));
    }
    if predecessor(d, op) {
        return fail("causal order: a predecessor waits", format!("{op:?}"));
    }
    if taken == 0 && !d.live.is_empty() && other_waits(d) {
        return fail(
            "cohort closed: joined while the other class waits",
            format!("{op:?}"),
        );
    }
    // Class order: no older eligible operation of its class that fits.
    let class = op.class();
    for o in eligible_of(d, class) {
        let ends = d.live.iter().filter(|f| !f.opens()).count();
        let fits = o.opens()
            || ends + usize::from(leaves == Some(class)) < LIMITS.places - LIMITS.open_reserve;
        if o.key() < op.key() && class == Class::Interactive && fits {
            return fail(
                "class order: an older eligible operation passed",
                format!("{o:?} before {op:?}"),
            );
        }
        if o.seq < op.seq && class == Class::Background && fits {
            return fail(
                "class order: an older eligible operation passed",
                format!("{o:?} before {op:?}"),
            );
        }
    }
    Ok(())
}

fn check_idle(d: &D, decision: &Planned) -> Result<(), Violation> {
    if d.live.is_empty()
        && let Some(o) = d.opens.iter().find(|o| lacks_receipt(d, o))
    {
        return Err(Violation {
            property: "no hold for ever: the rest of the traffic alone keeps an open out",
            detail: format!("{o:?}"),
        });
    }
    // Work conservation, with its exemptions written down.
    let closed = !d.live.is_empty() && other_waits(d);
    if closed || d.retry {
        return Ok(());
    }
    let order = [lead(d), other(lead(d))];
    let mut ahead_needs_empty = false;
    for class in order {
        for o in eligible_of(d, class) {
            if owner_admits(d, &o, 0) && !ahead_needs_empty {
                return Err(Violation {
                    property: if d.live.is_empty() {
                        "no hold for ever: idle lifecycle, admissible waiter, nothing admitted"
                    } else {
                        "work conservation: admissible waiter left"
                    },
                    detail: format!("{decision:?}; {o:?}"),
                });
            }
            if needs_empty(d, &o) {
                ahead_needs_empty = true;
            }
        }
    }
    Ok(())
}

fn admit(d: &mut D, op: &Op) -> Result<(), Violation> {
    let class = op.class();
    let waiting = other(class);
    let was_empty = d.live.is_empty();
    if eligible_of(d, waiting).iter().any(|o| o.watched) {
        d.hit = true;
    }
    if was_empty {
        let oldest = oldest_eligible(d, waiting);
        let all: Vec<Op> = d.waiting().copied().collect();
        for o in all {
            if o.class() == class || Some(o) != oldest {
                update(d, &o, |x| {
                    x.behind_other = false;
                    if x.class() != class {
                        x.cohorts = 0;
                        x.overtakes = 0;
                    }
                });
            }
        }
    }
    if let Some(o) = oldest_eligible(d, waiting) {
        let bound = match waiting {
            Class::Interactive => LIMITS.places - LIMITS.open_reserve,
            Class::Background => LIMITS.places,
        };
        if o.behind_other {
            return Err(Violation {
                property: "claims 1/3: admitted the other class after it arrived behind a live cohort of it",
                detail: format!("{o:?}"),
            });
        }
        if usize::from(o.overtakes) + 1 > bound {
            return Err(Violation {
                property: "claims 2/4: more admissions of the other class than the bound",
                detail: format!("{o:?}"),
            });
        }
        if was_empty && o.cohorts >= 1 {
            return Err(Violation {
                property: "two cohorts of the other class while it waited",
                detail: format!("{o:?}"),
            });
        }
        update(d, &o, |x| {
            x.overtakes += 1;
            if was_empty {
                x.cohorts += 1;
            }
        });
    }
    let found = |v: &[Op]| {
        v.iter()
            .position(|o| o.key() == op.key() && o.kind == op.kind)
    };
    if let Some(p) = found(&d.closes) {
        d.closes.remove(p);
    } else if let Some(p) = found(&d.opens) {
        d.opens.remove(p);
    } else if let Some(p) = found(&d.bg) {
        d.bg.remove(p);
    }
    if !op.opens() || d.held() == 0 {
        d.receipts = d.receipts.saturating_sub(1);
    }
    d.live.push(Op {
        stamp: 0,
        seq: 0,
        cohorts: 0,
        overtakes: 0,
        behind_other: false,
        watched: false,
        ..*op
    });
    if was_empty {
        d.turn = d.turn.on_first(class);
    }
    if d.bg.is_empty() {
        d.turn = d.turn.background_emptied();
    }
    Ok(())
}

fn settle(mut d: D) -> Result<D, Violation> {
    d.hit = false;
    for _ in 0..8 {
        if d.bg.is_empty() {
            d.turn = d.turn.background_emptied();
        }
        let ib: Vec<Op> = d.interactive();
        let ie: Vec<Entry<u8, u8, u8>> = ib.iter().map(Op::entry).collect();
        let be: Vec<Entry<u8, u8, u8>> = d.bg.iter().map(Op::entry).collect();
        let ue: Vec<Entry<u8, u8, u8>> = d.unsettled.iter().map(Op::entry).collect();
        let flights: Vec<Flight<u8, u8, u8>> = d.live.iter().map(|o| o.entry().flight()).collect();
        let live = Live {
            flights: &flights,
            fenced: &[],
            in_writer: false,
        };
        let ext = External {
            route_deferred: d.route,
            route_retry_ready: d.retry,
            changes_in_flight: d.change,
            persist_room: d.room > 0,
            room: usize::from(d.room),
            control_receipts: usize::from(d.receipts),
            open_receipts: usize::from(d.open_receipts()),
            fresh_room: 3,
        };
        let planned = plan(&ie, &be, &ue, d.turn, &live, &ext, LIMITS);
        let Planned::Admit(set) = planned.clone() else {
            check_idle(&d, &planned)?;
            return Ok(d);
        };
        let ops: Vec<Op> = set
            .iter()
            .map(|&(class, key)| {
                let from = match class {
                    Class::Interactive => &ib,
                    Class::Background => &d.bg,
                };
                *from
                    .iter()
                    .find(|o| o.key() == key)
                    .expect("planned from its class")
            })
            .collect();
        let executed = if d.cut > 0 {
            usize::from(d.cut - 1)
        } else {
            usize::MAX
        };
        let partial = executed < ops.len();
        let leads = lead(&d);
        let other_ends = class_ops(&d, other(leads)).iter().any(|o| !o.opens());
        let leaves = (d.live.is_empty() && other_ends).then_some(leads);
        for (taken, op) in ops.iter().take(executed).enumerate() {
            // The barrier is for what joins without a plan.
            let mut seen = d.clone();
            seen.route &= taken == 0;
            check_admit(&seen, op, taken, leaves)?;
            admit(&mut d, op)?;
        }
        if d.cut > 0 {
            d.cut = 0;
            if partial {
                return Ok(d);
            }
        }
    }
    Err(Violation {
        property: "no spin",
        detail: String::new(),
    })
}

const QI: usize = 2;

/// Whether the names of an arrival are the first of those that it could
/// have: a client, or the connection of a client, that no operation has
/// is the same as any other that none has (`D::canonical`).
fn first_of_its_names(d: &D, client: u8, generation: u8) -> bool {
    let mut held = d
        .waiting()
        .chain(&d.live)
        .filter(|o| o.client % 2 == client % 2);
    if generation == 1 {
        return held.any(|o| o.client == client && o.connection().is_some());
    }
    client < 2 || held.any(|o| o.client == client - 2)
}

fn events(d: &D, clients: u8) -> Vec<Ev> {
    let mut v = Vec::new();
    let interactive =
        d.closes.len() + d.opens.len() + d.parked.iter().filter(|o| o.kind != K::Expire).count();
    if interactive < QI {
        for k in [K::OpenFresh, K::OpenResume, K::OpenReplaces] {
            for c in 0..clients {
                for g in 0..2 {
                    if first_of_its_names(d, c, g) {
                        v.push(Ev::Open(k, c, g));
                    }
                }
            }
        }
    }
    if d.unsettled.is_empty() && interactive < QI {
        for c in 0..clients {
            for g in 0..2 {
                // A connection with its CONNECT waiting holds no session yet.
                if first_of_its_names(d, c, g)
                    && !d
                        .waiting()
                        .any(|o| o.opens() && o.client == c && o.generation == g)
                {
                    v.push(Ev::Close(c, g));
                }
            }
        }
    }
    if !d.waiting().any(|o| o.kind == K::Expire) {
        for c in (0..clients).filter(|&c| first_of_its_names(d, c, 0)) {
            v.push(Ev::Expire(c));
        }
    }
    if !d.unsettled.is_empty() {
        v.push(Ev::Settle);
        v.push(Ev::Leave);
    }
    for (n, kind) in [d.closes.len(), d.opens.len(), d.bg.len(), d.parked.len()]
        .into_iter()
        .zip(0..)
    {
        for k in 0..n {
            let k = u8::try_from(k).expect("small");
            v.push(match kind {
                0 => Ev::DropClose(k),
                1 => Ev::DropOpen(k),
                2 => Ev::DropBg(k),
                _ => Ev::DropParked(k),
            });
        }
    }
    for mask in 1..(1u8 << d.live.len()) {
        v.push(Ev::Commit(mask));
    }
    if d.cut == 0 {
        for k in 0..3 {
            v.push(Ev::Refuse(k));
        }
    }
    v.extend([Ev::Route, Ev::Retry, Ev::Room, Ev::Receipts]);
    if !d.change_live() {
        v.push(Ev::Change);
    }
    v
}

fn apply(mut d: D, ev: Ev, rules: Rules) -> D {
    match ev {
        Ev::Open(kind, client, generation) => {
            arrive_interactive(&mut d, kind, client, generation, rules)
        }
        Ev::Close(client, generation) => {
            arrive_interactive(&mut d, K::Close, client, generation, rules)
        }
        Ev::Expire(client) => {
            let op = Op {
                kind: K::Expire,
                client,
                generation: 0,
                stamp: d.next_stamp(),
                seq: d.next_seq(),
                cohorts: 0,
                overtakes: 0,
                behind_other: !d.live.is_empty() && !d.turn.cohort_bg,
                watched: false,
            };
            d.place(op, rules);
            d.normalize();
            arrived(&mut d, op);
        }
        Ev::Settle => {
            let c = d.unsettled.remove(0);
            d.closes.push(c);
        }
        Ev::Leave => {
            let c = d.unsettled.remove(0);
            if rules != Rules::PromoteFromSettledOnly {
                d.promote(c.session());
            }
        }
        Ev::DropClose(k) => {
            let c = d.closes.remove(usize::from(k));
            d.promote(c.session());
        }
        Ev::DropOpen(k) => {
            d.opens.remove(usize::from(k));
        }
        Ev::DropBg(k) => {
            d.bg.remove(usize::from(k));
        }
        Ev::DropParked(k) => {
            d.parked.remove(usize::from(k));
        }
        Ev::Commit(mask) => {
            for k in (0..d.live.len()).rev() {
                if mask & (1 << k) != 0 {
                    let f = d.live.remove(k);
                    if !f.opens() || d.held() == 0 {
                        d.receipts = (d.receipts + 1).min(RECEIPTS);
                    }
                    if f.kind == K::Close {
                        d.promote(f.session());
                    }
                    if d.live.is_empty() {
                        d.turn = d.turn.on_empty(!d.bg.is_empty());
                    }
                }
            }
        }
        Ev::Refuse(k) => d.cut = k + 1,
        Ev::Route => d.route = !d.route,
        Ev::Retry => d.retry = !d.retry,
        Ev::Change => d.change = !d.change,
        Ev::Room => d.room = (d.room + 1) % 4,
        Ev::Receipts => d.receipts = (d.receipts + 1) % (RECEIPTS + 1),
    }
    d
}

fn arrive_interactive(d: &mut D, kind: K, client: u8, generation: u8, rules: Rules) {
    let mut op = Op {
        kind,
        client,
        generation,
        stamp: d.next_stamp(),
        seq: d.next_seq(),
        cohorts: 0,
        overtakes: 0,
        behind_other: false,
        watched: false,
    };
    if kind == K::Close {
        // A close a waiting open of its session depends on takes
        // the open's stamp.
        if rules != Rules::VisibleBlocked
            && let Some(s) = d
                .opens
                .iter()
                .chain(&d.parked)
                .filter(|o| {
                    o.opens() && o.session() == op.session() && o.connection() != op.connection()
                })
                .map(|o| o.stamp)
                .min()
        {
            op.stamp = op.stamp.min(s);
        }
        d.unsettled.push(op);
        if rules != Rules::VisibleBlocked {
            let (park, keep): (Vec<Op>, Vec<Op>) =
                d.opens.iter().partition(|o| o.session() == op.session());
            d.opens = keep;
            d.parked.extend(park);
            let (park, keep): (Vec<Op>, Vec<Op>) =
                d.bg.iter().partition(|o| o.session() == op.session());
            d.bg = keep;
            d.parked.extend(park);
        }
    } else {
        op.behind_other = !d.live.is_empty() && d.turn.cohort_bg;
        d.place(op, rules);
    }
    d.normalize();
    arrived(d, op);
}

/// The claims about an arrival concern the oldest eligible operation of
/// its class only.
fn arrived(d: &mut D, op: Op) {
    let mut placed = op;
    // Find it again after renumbering: the newest sequence.
    let newest = d.waiting().map(|o| o.seq).max().expect("it waits");
    if let Some(o) = d.waiting().find(|o| o.seq == newest) {
        placed = *o;
    }
    if oldest_eligible(d, placed.class()) != Some(placed) {
        update(d, &placed, |x| x.behind_other = false);
    }
}

// The admission of a planned close leaves `closes`: promote its parked
// operations when it was the last blocking close.
fn promote_after_admissions(d: &mut D, before: &D) {
    for c in before.closes.iter() {
        if !d.closes.contains(c) {
            d.promote(c.session());
        }
    }
}

fn step(d: &D, ev: Ev, cfg: &Cfg) -> Result<(D, D), Violation> {
    let raw = apply(d.clone(), ev, cfg.rules);
    let before = raw.clone();
    let mut next = settle(raw.clone())?;
    promote_after_admissions(&mut next, &before);
    // A promotion is an opportunity too.
    let next = if next.waiting().count() != before.waiting().count() || next != before {
        let hit = next.hit;
        let mut again = settle(next)?;
        again.hit |= hit;
        again
    } else {
        next
    };
    Ok((raw, next))
}

struct Report {
    states: usize,
    transitions: u64,
    depth: usize,
    secs: f64,
    violation: Option<String>,
}

impl std::fmt::Display for Report {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "states {}, transitions {}, depth {}, {:.1} s",
            self.states, self.transitions, self.depth, self.secs
        )?;
        if let Some(v) = &self.violation {
            write!(f, "\n{v}")?;
        }
        Ok(())
    }
}

fn trace(nodes: &[(D, usize, Option<Ev>)], at: usize) -> String {
    let mut chain = Vec::new();
    let mut c = at;
    while c != usize::MAX {
        chain.push(c);
        c = nodes[c].1;
    }
    chain.reverse();
    let mut out = String::new();
    for c in chain {
        let _ = writeln!(out, "  {:?} -> {}", nodes[c].2, nodes[c].0);
    }
    out
}

const MAX_STATES: usize = 3_000_000;

/// Breadth first from the empty state.
fn explore(cfg: &Cfg) -> (Report, Vec<(D, usize, Option<Ev>)>) {
    let start = Instant::now();
    let mut nodes: Vec<(D, usize, Option<Ev>)> = vec![(D::new(cfg.rules), usize::MAX, None)];
    let mut index: HashMap<D, usize> = HashMap::from([(D::new(cfg.rules), 0)]);
    let mut report = Report {
        states: 0,
        transitions: 0,
        depth: 0,
        secs: 0.0,
        violation: None,
    };
    let mut level = 0..1;
    for depth in 0..cfg.depth {
        let end = nodes.len();
        for id in level.clone() {
            let d = nodes[id].0.clone();
            for ev in events(&d, cfg.clients) {
                report.transitions += 1;
                match step(&d, ev, cfg) {
                    Ok((_, mut next)) => {
                        next.hit = false;
                        let next = next.canonical();
                        if !index.contains_key(&next) {
                            index.insert(next.clone(), nodes.len());
                            nodes.push((next, id, Some(ev)));
                        }
                    }
                    Err(v) => {
                        let raw = apply(d.clone(), ev, cfg.rules);
                        report.violation = Some(format!(
                            "VIOLATION {}: {}\n{}  {ev:?} -> before settling: {raw}",
                            v.property,
                            v.detail,
                            trace(&nodes, id)
                        ));
                        report.depth = depth + 1;
                        report.states = nodes.len();
                        report.secs = start.elapsed().as_secs_f64();
                        return (report, nodes);
                    }
                }
            }
            assert!(
                nodes.len() <= MAX_STATES,
                "outgrew its bound at depth {}",
                depth + 1
            );
        }
        report.depth = depth + 1;
        level = end..nodes.len();
    }
    report.states = nodes.len();
    report.secs = start.elapsed().as_secs_f64();
    (report, nodes)
}

/// The cycle search over the reachable states, each waiting operation of
/// each in turn watched: a reachable cycle (arrivals, answers that include
/// the oldest live flight, drops of others, settling and leaving of the
/// unsettled close), never emptying the lifecycle, along which the watched
/// operation waits and an operation of the other class is admitted while
/// the watched one is eligible.
fn lasso(nodes: &[(D, usize, Option<Ev>)], cfg: &Cfg, reach: usize) -> (usize, Option<String>) {
    let mut seen: HashSet<D> = HashSet::new();
    let mut graph: Vec<D> = Vec::new();
    let mut level: Vec<usize> = Vec::new();
    let mut index: HashMap<D, usize> = HashMap::new();
    for (d, ..) in nodes {
        for k in 0..d.waiting().count() {
            let mut w = d.clone();
            let target = *w.waiting().nth(k).expect("k");
            update(&mut w, &target, |x| x.watched = true);
            if seen.insert(w.clone()) {
                index.insert(w.clone(), graph.len());
                graph.push(w);
                level.push(0);
            }
        }
    }
    let mut succ: Vec<Vec<(usize, bool, Ev)>> = Vec::new();
    let mut id = 0;
    while id < graph.len() {
        let d = graph[id].clone();
        let mut out = Vec::new();
        // Beyond `reach` events from a seed, a state is a target only: a
        // cycle found is real, its absence holds within the reach.
        let evs = if level[id] < reach {
            events(&d, cfg.clients)
        } else {
            Vec::new()
        };
        for ev in evs {
            let allowed = match ev {
                Ev::Commit(mask) => mask & 1 != 0,
                Ev::DropClose(k) => !d.closes[usize::from(k)].watched,
                Ev::DropOpen(k) => !d.opens[usize::from(k)].watched,
                Ev::DropBg(k) => !d.bg[usize::from(k)].watched,
                Ev::DropParked(k) => !d.parked[usize::from(k)].watched,
                Ev::Open(..) | Ev::Close(..) | Ev::Expire(_) | Ev::Settle => true,
                Ev::Leave => !d.unsettled.iter().any(|o| o.watched),
                _ => false,
            };
            if !allowed {
                continue;
            }
            let Ok((raw, mut next)) = step(&d, ev, cfg) else {
                continue;
            };
            if !next.waiting().any(|o| o.watched) {
                continue;
            }
            let hit = next.hit;
            next.hit = false;
            let next = next.canonical();
            let to = if let Some(&t) = index.get(&next) {
                t
            } else {
                index.insert(next.clone(), graph.len());
                graph.push(next.clone());
                level.push(level[id] + 1);
                graph.len() - 1
            };
            if !d.live.is_empty() && !raw.live.is_empty() && !next.live.is_empty() {
                out.push((to, hit, ev));
            }
            assert!(
                graph.len() <= MAX_STATES,
                "the cycle search outgrew its bound"
            );
        }
        succ.push(out);
        id += 1;
    }
    // A hit edge inside a strongly connected component (iterative Tarjan).
    let n = graph.len();
    let mut idx = vec![usize::MAX; n];
    let mut low = vec![0usize; n];
    let mut on = vec![false; n];
    let mut comp = vec![usize::MAX; n];
    let mut stack: Vec<usize> = Vec::new();
    let (mut counter, mut ncomp) = (0usize, 0usize);
    for root in 0..n {
        if idx[root] != usize::MAX {
            continue;
        }
        let mut call: Vec<(usize, usize)> = vec![(root, 0)];
        idx[root] = counter;
        low[root] = counter;
        counter += 1;
        stack.push(root);
        on[root] = true;
        while let Some(&(v, i)) = call.last() {
            if i < succ[v].len() {
                if let Some(top) = call.last_mut() {
                    top.1 += 1;
                }
                let w = succ[v][i].0;
                if idx[w] == usize::MAX {
                    idx[w] = counter;
                    low[w] = counter;
                    counter += 1;
                    stack.push(w);
                    on[w] = true;
                    call.push((w, 0));
                } else if on[w] {
                    low[v] = low[v].min(idx[w]);
                }
            } else {
                call.pop();
                if let Some(&(u, _)) = call.last() {
                    low[u] = low[u].min(low[v]);
                }
                if low[v] == idx[v] {
                    loop {
                        let w = stack.pop().expect("on the stack");
                        on[w] = false;
                        comp[w] = ncomp;
                        if w == v {
                            break;
                        }
                    }
                    ncomp += 1;
                }
            }
        }
    }
    for v in 0..n {
        for &(w, hit, ev) in &succ[v] {
            if !hit || comp[v] != comp[w] {
                continue;
            }
            // The way back from w to v inside the component.
            let mut prev: HashMap<usize, usize> = HashMap::new();
            let mut q = VecDeque::from([w]);
            let mut visited = HashSet::from([w]);
            while let Some(x) = q.pop_front() {
                if x == v {
                    break;
                }
                for &(y, _, _) in &succ[x] {
                    if comp[y] == comp[v] && visited.insert(y) {
                        prev.insert(y, x);
                        q.push_back(y);
                    }
                }
            }
            let mut out = String::new();
            let _ = writeln!(out, "  from: {}", graph[v]);
            let _ = writeln!(out, "  {ev:?} -> {}", graph[w]);
            let mut back = Vec::new();
            let mut x = v;
            while x != w {
                back.push(x);
                x = prev[&x];
            }
            for x in back.into_iter().rev() {
                let _ = writeln!(out, "  -> {}", graph[x]);
            }
            return (n, Some(out));
        }
    }
    (graph.len(), None)
}

/// `MQTTIUMD_LIFECYCLE_DETAIL=clients,depth` replaces a default bound.
fn bound(default: (u8, usize)) -> (u8, usize) {
    std::env::var("MQTTIUMD_LIFECYCLE_DETAIL")
        .ok()
        .and_then(|s| {
            let (c, d) = s.split_once(',')?;
            Some((c.trim().parse().ok()?, d.trim().parse().ok()?))
        })
        .unwrap_or(default)
}

fn run(rules: Rules, clients: u8, depth: usize) -> Option<String> {
    let (report, _) = explore(&Cfg {
        rules,
        depth,
        clients,
    });
    println!("detail {rules:?}, {clients} clients: {report}");
    report.violation
}

/// The set-forming rules with unsettled closes, re-keying, parking,
/// connections, a room of 0 to 3, one receipt kept for opens and 0 to 3
/// others free: every sequence from the empty state up to the depth.
#[test]
fn the_set_forming_function_with_closes_parking_and_room() {
    // Three clients to depth 4, two clients deeper.
    let (clients, depth) = bound((3, 4));
    let found = run(Rules::Specified, clients, depth);
    assert!(found.is_none(), "{found:?}");
    let found = run(Rules::Specified, 2, 5);
    assert!(found.is_none(), "{found:?}");
}

/// No eligible operation of two clients waits for ever while the other class
/// is admitted: the search starts from the states of the first two events and
/// follows its events four more from them.
#[test]
fn no_operation_waits_through_a_cycle_of_the_set_forming_function() {
    let cfg = Cfg {
        rules: Rules::Specified,
        depth: 2,
        clients: 2,
    };
    let start = Instant::now();
    let (states, cycle) = lasso(&explore(&cfg).1, &cfg, 4);
    println!(
        "detail cycles: states {states}, {:.1} s",
        start.elapsed().as_secs_f64()
    );
    assert!(
        cycle.is_none(),
        "UNBOUNDED WAIT\n{}",
        cycle.unwrap_or_default()
    );
}

/// Promotion forgotten when an unsettled close leaves without store work:
/// the parked operation is ineligible for ever.
#[test]
fn finds_a_parked_operation_never_promoted() {
    let found = run(Rules::PromoteFromSettledOnly, 3, 5).expect("found");
    assert!(found.contains("no hold for ever"), "{found}");
}

/// A blocked operation left visible, keys not taken: the open and the
/// close of its session wait for each other, or the open passes it.
#[test]
fn finds_a_blocked_operation_left_visible() {
    let found = run(Rules::VisibleBlocked, 3, 5).expect("found");
    assert!(
        found.contains("causal order") || found.contains("no hold for ever"),
        "{found}"
    );
}

/// Without a part of their own, an open waits for ever while the rest of
/// the traffic takes every receipt.
#[test]
fn finds_an_open_kept_out_without_its_part() {
    let found = run(Rules::NoOpenPart, 1, 4).expect("found");
    assert!(found.contains("keeps an open out"), "{found}");
}
