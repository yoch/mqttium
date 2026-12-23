//! Exhaustive small-scope exploration of `select` and of the kept bits.
//!
//! A state holds both classes (each operation with its kind, client,
//! arrival rank, and the counters of the bounds), the live flights, the
//! fenced ends, the external conditions, the writer bit and the kept bits.
//! Clients are 0..3 and each client's stored session is its own number, so
//! that two operations of one client act on one session. Every state up to
//! a bound is a seed; from each, every sequence of events up to a depth is
//! applied breadth first (states equal up to a renaming of the clients are
//! explored once). After each event the runtime is played: `select` is
//! applied until it returns something other than an admission.
//!
//! The admission rule of the owner (`Owner::lifecycle_admits` with its
//! callers' fenced, persistence and control refusals) is encoded here
//! independently as the oracle; so are eligibility and the class order.

use super::*;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::time::Instant;

const CLIENTS: u8 = 3;
const Q: usize = 3;
const P: usize = 3;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Kind {
    /// A close, Will end or detach.
    #[default]
    End,
    /// A fresh open (with a Will or a lasting expiry; then fencing: no
    /// Will and expiry on disconnect).
    OpenFresh,
    OpenFreshFencing,
    /// A non-destructive resume.
    OpenResume,
    OpenResumeFencing,
    /// A takeover, destructive clean start or expired replacement.
    OpenExclusive,
    /// A due session expiry (the background class).
    Expire,
}

const I_KINDS: [Kind; 6] = [
    Kind::End,
    Kind::OpenFresh,
    Kind::OpenFreshFencing,
    Kind::OpenResume,
    Kind::OpenResumeFencing,
    Kind::OpenExclusive,
];
const LIVE_KINDS: [Kind; 7] = [
    Kind::End,
    Kind::OpenFresh,
    Kind::OpenFreshFencing,
    Kind::OpenResume,
    Kind::OpenResumeFencing,
    Kind::OpenExclusive,
    Kind::Expire,
];

impl Kind {
    fn entry(self, client: u8, key: u64) -> Entry<u8, u8, u8> {
        let (opens, exclusive, creates_session, may_fence) = match self {
            Kind::End | Kind::Expire => (false, false, false, true),
            Kind::OpenFresh => (true, false, true, false),
            Kind::OpenFreshFencing => (true, false, true, true),
            Kind::OpenResume => (true, false, false, false),
            Kind::OpenResumeFencing => (true, false, false, true),
            Kind::OpenExclusive => (true, true, false, true),
        };
        Entry {
            key,
            opens,
            exclusive,
            creates_session,
            may_fence,
            client,
            session: (!creates_session).then_some(client),
            connection: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Op {
    kind: Kind,
    client: u8,
    /// Arrival rank within its class (the queue order may differ only
    /// under a variant that moves operations).
    age: u8,
    /// Cohorts the other class started while this operation was the
    /// oldest eligible of its class.
    cohorts: u8,
    /// Admissions of the other class while it was.
    overtakes: u8,
    /// The operation the search for an unbounded wait follows.
    watched: bool,
    /// It arrived while a cohort of the other class was live.
    behind_other: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Fl {
    kind: Kind,
    client: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct St {
    i: [Op; Q],
    ni: u8,
    b: [Op; Q],
    nb: u8,
    live: [Fl; P],
    nl: u8,
    /// Sessions with a fenced end.
    fenced: u8,
    route: bool,
    will_waits: bool,
    will_startable: bool,
    persist: bool,
    control: bool,
    fresh_room: u8,
    in_writer: bool,
    /// A deferred route packet can be retried now.
    retry: bool,
    turn: Turn,
    /// Admissions of the live cohort (saturated; a seed counts its live
    /// flights).
    group: u8,
    /// The live set went from empty to one outside `select` (a fenced end
    /// reissued), and `select` has admitted nothing since.
    fresh_cohort: bool,
    /// The next set formed is executed only up to this many members less
    /// one (the owner refuses the next), 0 when executed whole.
    cut: u8,
    /// The last settling admitted an operation of the other class while
    /// the watched operation was eligible (not stored).
    hit: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Ev {
    ArriveI(Kind, u8),
    ArriveB(u8),
    /// Commit the live flights of the mask.
    Commit(u8),
    /// The flight at this place leaves a fenced end.
    Fence(u8),
    DropI(u8),
    DropB(u8),
    Route,
    WillWaits,
    WillStartable,
    Persist,
    Control,
    FreshRoom,
    InWriter,
    RouteRetry,
    Unfence(u8),
    /// The fenced end of this session is issued again: it joins the live
    /// set without passing `select`: an end of the interactive class, or
    /// of the background class when true.
    Reissue(u8, bool),
    /// The owner refuses the member of this rank of the next set formed:
    /// the members before it are admitted, it and the rest stay waiting.
    Refuse(u8),
}

#[derive(Clone, Copy, Debug)]
struct Cfg {
    limits: Limits,
    variant: Variant,
    /// Most operations per class reached by arrivals.
    qi: usize,
    qb: usize,
    depth: usize,
    /// The bound of admissions of the other class while an operation is
    /// the oldest eligible of its class: what is left of the running
    /// group plus one cohort, each at most one group of `places`.
    overtakes: u8,
    /// Whether a cohort longer than one group while the other class waits
    /// is reported.
    check_group: bool,
    check_overtakes: bool,
    /// Properties already reported for this function, whose violations
    /// are passed over so that the exploration looks further.
    ignore: &'static [&'static str],
}

#[derive(Clone, Debug)]
struct Violation {
    property: &'static str,
    detail: String,
}

impl St {
    fn empty(ext: [bool; 5], fresh_room: u8) -> Self {
        St {
            i: [Op::default(); Q],
            ni: 0,
            b: [Op::default(); Q],
            nb: 0,
            live: [Fl::default(); P],
            nl: 0,
            fenced: 0,
            route: ext[0],
            will_waits: ext[1],
            will_startable: ext[2],
            persist: ext[3],
            control: ext[4],
            fresh_room,
            in_writer: false,
            retry: false,
            turn: Turn::default(),
            group: 0,
            fresh_cohort: false,
            cut: 0,
            hit: false,
        }
    }
    fn iq(&self) -> &[Op] {
        &self.i[..usize::from(self.ni)]
    }
    fn bq(&self) -> &[Op] {
        &self.b[..usize::from(self.nb)]
    }
    fn lv(&self) -> &[Fl] {
        &self.live[..usize::from(self.nl)]
    }
    fn queue(&self, class: Class) -> &[Op] {
        match class {
            Class::Interactive => self.iq(),
            Class::Background => self.bq(),
        }
    }
    fn ext(&self) -> External {
        External {
            route_deferred: self.route,
            will_connect_waits: self.will_waits,
            will_read_startable: self.will_startable,
            route_retry_ready: self.retry,
            persist_room: self.persist,
            room: P,
            control_receipts: if self.control { P } else { 0 },
            open_receipts: if self.control { P } else { 0 },
            fresh_room: usize::from(self.fresh_room),
        }
    }
    fn entries(&self, class: Class) -> Vec<Entry<u8, u8, u8>> {
        self.queue(class)
            .iter()
            .enumerate()
            .map(|(k, op)| op.kind.entry(op.client, k as u64))
            .collect()
    }
    fn entry(&self, class: Class, idx: usize) -> Entry<u8, u8, u8> {
        let op = self.queue(class)[idx];
        op.kind.entry(op.client, idx as u64)
    }
    fn fl(&self) -> impl Iterator<Item = Entry<u8, u8, u8>> + '_ {
        self.lv().iter().map(|f| f.kind.entry(f.client, 0))
    }
    fn flights(&self) -> Vec<Flight<u8, u8, u8>> {
        self.lv()
            .iter()
            .map(|f| f.kind.entry(f.client, 0).flight())
            .collect()
    }
    fn fenced_list(&self) -> Vec<Option<u8>> {
        (0..CLIENTS)
            .filter(|s| self.fenced & (1 << s) != 0)
            .map(Some)
            .collect()
    }
    fn remove(&mut self, class: Class, idx: usize) -> Op {
        let (q, n) = match class {
            Class::Interactive => (&mut self.i, &mut self.ni),
            Class::Background => (&mut self.b, &mut self.nb),
        };
        let op = q[idx];
        for k in idx..usize::from(*n) - 1 {
            q[k] = q[k + 1];
        }
        *n -= 1;
        q[usize::from(*n)] = Op::default();
        for o in q[..usize::from(*n)].iter_mut() {
            if o.age > op.age {
                o.age -= 1;
            }
        }
        op
    }
    fn push(&mut self, class: Class, kind: Kind, client: u8) {
        let behind_other = self.nl > 0 && self.turn.cohort_bg == (class == Class::Interactive);
        let (q, n) = match class {
            Class::Interactive => (&mut self.i, &mut self.ni),
            Class::Background => (&mut self.b, &mut self.nb),
        };
        let age = *n;
        q[usize::from(*n)] = Op {
            kind,
            client,
            age,
            cohorts: 0,
            overtakes: 0,
            watched: false,
            behind_other,
        };
        *n += 1;
    }
    /// Moves an operation behind the others of its class, keeping its
    /// arrival rank.
    fn rotate(&mut self, class: Class, idx: usize) {
        let (q, n) = match class {
            Class::Interactive => (&mut self.i, self.ni),
            Class::Background => (&mut self.b, self.nb),
        };
        q[idx..usize::from(n)].rotate_left(1);
    }
    fn remove_live(&mut self, idx: usize) -> Fl {
        let f = self.live[idx];
        for k in idx..usize::from(self.nl) - 1 {
            self.live[k] = self.live[k + 1];
        }
        self.nl -= 1;
        self.live[usize::from(self.nl)] = Fl::default();
        f
    }
    /// The state with its clients renamed by `perm`, in a canonical
    /// order of the live flights.
    fn renamed(&self, perm: [u8; 3]) -> Self {
        let mut s = *self;
        for o in s.i[..usize::from(s.ni)]
            .iter_mut()
            .chain(s.b[..usize::from(s.nb)].iter_mut())
        {
            o.client = perm[usize::from(o.client)];
        }
        for f in s.live[..usize::from(s.nl)].iter_mut() {
            f.client = perm[usize::from(f.client)];
        }
        let mut fenced = 0;
        for c in 0..CLIENTS {
            if self.fenced & (1 << c) != 0 {
                fenced |= 1 << perm[usize::from(c)];
            }
        }
        s.fenced = fenced;
        s
    }
    /// The canonical form with the live flights sorted: seeds are
    /// generated sorted, and one seed of each class is explored.
    fn seed_canonical(&self) -> Self {
        let mut s = self.canonical_by(true);
        s.live[..usize::from(s.nl)].sort();
        s
    }
    /// The canonical form of a state: the live flights stay in the order
    /// of their admission (the lasso search answers the oldest first).
    fn canonical(&self) -> Self {
        self.canonical_by(false)
    }
    fn canonical_by(&self, sorted: bool) -> Self {
        const PERMS: [[u8; 3]; 6] = [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];
        let renamed = |perm: [u8; 3]| {
            let mut s = self.renamed(perm);
            if sorted {
                s.live[..usize::from(s.nl)].sort();
            }
            s
        };
        let mut best = renamed(PERMS[0]);
        let mut best_key = best.order_key();
        for perm in &PERMS[1..] {
            let s = renamed(*perm);
            let k = s.order_key();
            if k < best_key {
                best = s;
                best_key = k;
            }
        }
        best
    }
    fn order_key(&self) -> ([Op; Q], [Op; Q], [Fl; P], u8) {
        (self.i, self.b, self.live, self.fenced)
    }
}

impl St {
    fn pack(&self) -> u128 {
        let mut w = 0u128;
        let mut put = |v: u8, bits: u32| {
            w = (w << bits) | u128::from(v);
        };
        put(self.ni, 2);
        put(self.nb, 2);
        put(self.nl, 2);
        for o in &self.i {
            put(o.kind as u8, 3);
            put(o.client, 2);
            put(o.age, 2);
            put(o.cohorts, 2);
            put(o.overtakes, 3);
            put(u8::from(o.watched), 1);
            put(u8::from(o.behind_other), 1);
        }
        for o in &self.b {
            put(o.kind as u8, 3);
            put(o.client, 2);
            put(o.age, 2);
            put(o.cohorts, 2);
            put(o.overtakes, 3);
            put(u8::from(o.watched), 1);
            put(u8::from(o.behind_other), 1);
        }
        for f in &self.live {
            put(f.kind as u8, 3);
            put(f.client, 2);
        }
        put(self.fenced, 3);
        for b in [
            self.route,
            self.will_waits,
            self.will_startable,
            self.persist,
            self.control,
            self.in_writer,
            self.turn.bg_next,
            self.turn.cohort_bg,
            self.fresh_cohort,
            self.turn.cohort_draining,
            self.retry,
        ] {
            put(u8::from(b), 1);
        }
        put(self.cut, 2);
        put(self.fresh_room, 2);
        put(self.group, 3);
        w
    }
    fn unpack(mut w: u128) -> Self {
        let mut take = |bits: u32| -> u8 {
            let v = (w & ((1u128 << bits) - 1)) as u8;
            w >>= bits;
            v
        };
        const KINDS: [Kind; 7] = LIVE_KINDS;
        let mut s = St::empty([false; 5], 0);
        s.group = take(3);
        s.fresh_room = take(2);
        s.cut = take(2);
        s.retry = take(1) != 0;
        s.turn.cohort_draining = take(1) != 0;
        s.fresh_cohort = take(1) != 0;
        s.turn.cohort_bg = take(1) != 0;
        s.turn.bg_next = take(1) != 0;
        s.in_writer = take(1) != 0;
        s.control = take(1) != 0;
        s.persist = take(1) != 0;
        s.will_startable = take(1) != 0;
        s.will_waits = take(1) != 0;
        s.route = take(1) != 0;
        s.fenced = take(3);
        for f in s.live.iter_mut().rev() {
            f.client = take(2);
            f.kind = KINDS[usize::from(take(3))];
        }
        for o in s.b.iter_mut().rev().chain(s.i.iter_mut().rev()) {
            o.behind_other = take(1) != 0;
            o.watched = take(1) != 0;
            o.overtakes = take(3);
            o.cohorts = take(2);
            o.age = take(2);
            o.client = take(2);
            o.kind = KINDS[usize::from(take(3))];
        }
        s.nl = take(2);
        s.nb = take(2);
        s.ni = take(2);
        s
    }
}

impl std::fmt::Display for St {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ops = |q: &[Op]| {
            q.iter()
                .map(|o| {
                    format!(
                        "{}{:?}(c{},age{},cohorts{},overtakes{})",
                        if o.watched { "*" } else { "" },
                        o.kind,
                        o.client,
                        o.age,
                        o.cohorts,
                        o.overtakes
                    )
                })
                .collect::<Vec<_>>()
                .join(" ")
        };
        let live = self
            .lv()
            .iter()
            .map(|l| format!("{:?}(c{})", l.kind, l.client))
            .collect::<Vec<_>>()
            .join(" ");
        write!(
            f,
            "I=[{}] B=[{}] live=[{}] fenced={:03b} route={} will_waits={} will_startable={} \
             persist={} control={} fresh_room={} in_writer={} retry={} bg_next={} cohort_bg={} draining={} group={}",
            ops(self.iq()),
            ops(self.bq()),
            live,
            self.fenced,
            self.route,
            self.will_waits,
            self.will_startable,
            self.persist,
            self.control,
            self.fresh_room,
            self.in_writer,
            self.retry,
            self.turn.bg_next,
            self.turn.cohort_bg,
            self.turn.cohort_draining,
            self.group
        )
    }
}

// ---- The oracle: the owner's rule and the scheduling rules, encoded here.

fn shares(st: &St, e: &Entry<u8, u8, u8>) -> bool {
    st.fl()
        .any(|f| f.client == e.client || (e.session.is_some() && f.session == e.session))
}

fn is_fenced(st: &St, e: &Entry<u8, u8, u8>) -> bool {
    e.session.is_some_and(|s| st.fenced & (1 << s) != 0)
}

/// `Owner::lifecycle_admits`, with the waits of its callers: no
/// persistence room, control receipts pending, a fenced end of the
/// session.
fn owner_admits(st: &St, e: &Entry<u8, u8, u8>, limits: Limits, live_empty: bool) -> bool {
    let n = if live_empty { 0 } else { usize::from(st.nl) };
    let flights = || st.live[..n].iter().map(|f| f.kind.entry(f.client, 0));
    let fenced = st.fenced.count_ones() as usize;
    if !st.persist || !st.control || is_fenced(st, e) {
        return false;
    }
    let fenced_room = if e.may_fence {
        fenced + flights().filter(|f| f.may_fence).count() < limits.places
    } else {
        fenced < limits.places
    };
    if !fenced_room {
        return false;
    }
    if n == 0 {
        return !(st.will_waits && st.will_startable);
    }
    if e.exclusive
        || n >= limits.places
        || flights().any(|f| f.exclusive)
        || st.route
        || st.will_waits
    {
        return false;
    }
    if !e.opens && flights().filter(|f| !f.opens).count() >= limits.places - limits.open_reserve {
        return false;
    }
    if e.creates_session
        && flights().filter(|f| f.creates_session).count() >= usize::from(st.fresh_room)
    {
        return false;
    }
    !flights().any(|f| f.client == e.client || (e.session.is_some() && f.session == e.session))
}

/// An earlier waiting operation goes first: for an interactive one, an
/// earlier interactive operation of its client or session; for a
/// background one, an interactive close of its session.
fn predecessor_waits(st: &St, class: Class, idx: usize) -> bool {
    let e = st.entry(class, idx);
    match class {
        Class::Interactive => (0..idx)
            .map(|k| st.entry(Class::Interactive, k))
            .any(|o| o.client == e.client || (e.session.is_some() && o.session == e.session)),
        Class::Background => (0..usize::from(st.ni))
            .map(|k| st.entry(Class::Interactive, k))
            .any(|o| !o.opens && e.session.is_some() && o.session == e.session),
    }
}

fn eligible(st: &St, class: Class, idx: usize) -> bool {
    let e = st.entry(class, idx);
    !shares(st, &e) && !is_fenced(st, &e) && !predecessor_waits(st, class, idx)
}

fn end_places_full(st: &St, limits: Limits) -> bool {
    st.fl().filter(|f| !f.opens).count() >= limits.places - limits.open_reserve
}

/// An eligible operation that the owner refuses now, admits on an empty
/// lifecycle, and is not refused for the end places only.
fn waits_for_empty(st: &St, class: Class, idx: usize, limits: Limits) -> bool {
    let e = st.entry(class, idx);
    eligible(st, class, idx)
        && !owner_admits(st, &e, limits, false)
        && owner_admits(st, &e, limits, true)
        && !(!e.opens && end_places_full(st, limits))
}

fn lead_class(st: &St) -> Class {
    if lead_bg(st) {
        Class::Background
    } else {
        Class::Interactive
    }
}

fn lead_bg(st: &St) -> bool {
    if st.nl == 0 {
        st.turn.bg_next && st.nb > 0
    } else {
        st.turn.cohort_bg
    }
}

fn traversal(st: &St) -> Vec<(Class, usize)> {
    let order = if lead_bg(st) {
        [Class::Background, Class::Interactive]
    } else {
        [Class::Interactive, Class::Background]
    };
    order
        .iter()
        .flat_map(|&c| (0..st.queue(c).len()).map(move |k| (c, k)))
        .collect()
}

fn writer_drain(st: &St, limits: Limits) -> bool {
    st.nl > 0
        && st.in_writer
        && !st.turn.bg_next
        && (0..usize::from(st.ni))
            .find(|&k| eligible(st, Class::Interactive, k))
            .is_some_and(|k| waits_for_empty(st, Class::Interactive, k, limits))
}

/// The oldest eligible operation of a class, by arrival.
fn oldest_eligible(st: &St, class: Class) -> Option<usize> {
    (0..st.queue(class).len())
        .filter(|&k| eligible(st, class, k))
        .min_by_key(|&k| st.queue(class)[k].age)
}

fn other(class: Class) -> Class {
    match class {
        Class::Interactive => Class::Background,
        Class::Background => Class::Interactive,
    }
}

fn op_mut(st: &mut St, class: Class, idx: usize) -> &mut Op {
    match class {
        Class::Interactive => &mut st.i[idx],
        Class::Background => &mut st.b[idx],
    }
}

/// Checks one choice against the oracle.
fn check_choice(st: &St, decision: Decision, cfg: &Cfg) -> Result<(), Violation> {
    let limits = cfg.limits;
    match decision {
        Decision::Admit(class, key) => {
            let idx = usize::try_from(key).expect("small key");
            let e = st.entry(class, idx);
            if !owner_admits(st, &e, limits, st.nl == 0) {
                return Err(Violation {
                    property: "safety: admitted what the owner refuses",
                    detail: format!("{class:?} {idx}"),
                });
            }
            if cfg.variant == Variant::Corrected
                && st.nl > 0
                && st.turn.cohort_draining
                && (0..st.queue(other(lead_class(st))).len())
                    .any(|k| eligible(st, other(lead_class(st)), k))
            {
                return Err(Violation {
                    property: "drain: admitted while the cohort drains and the other class waits",
                    detail: format!("{class:?} {idx}"),
                });
            }
            let age = st.queue(class)[idx].age;
            for k in 0..st.queue(class).len() {
                let o = st.entry(class, k);
                if st.queue(class)[k].age < age
                    && (o.client == e.client || (o.session.is_some() && o.session == e.session))
                {
                    return Err(Violation {
                        property: "causal order: an earlier operation of its client or session passed",
                        detail: format!("{class:?} admitted {idx}, earlier {k}"),
                    });
                }
            }
            for k in 0..st.queue(class).len() {
                let o = st.entry(class, k);
                if st.queue(class)[k].age < age
                    && eligible(st, class, k)
                    && !(!o.opens && end_places_full(st, limits))
                {
                    return Err(Violation {
                        property: "class order: an older eligible operation passed",
                        detail: format!("{class:?} admitted {idx}, older {k}"),
                    });
                }
            }
            let leading = if lead_bg(st) {
                Class::Background
            } else {
                Class::Interactive
            };
            if class != leading {
                for k in 0..st.queue(leading).len() {
                    let o = st.entry(leading, k);
                    if eligible(st, leading, k) && !(!o.opens && end_places_full(st, limits)) {
                        return Err(Violation {
                            property: "class order: the leading class passed",
                            detail: format!("{class:?} admitted {idx}, {leading:?} {k} waits"),
                        });
                    }
                }
            }
            if st.nl == 0
                && !st.turn.bg_next
                && class == Class::Background
                && (0..usize::from(st.ni)).any(|k| eligible(st, Class::Interactive, k))
            {
                return Err(Violation {
                    property: "interactive bound: idle lifecycle owing nothing went to the background",
                    detail: String::new(),
                });
            }
        }
        Decision::Hold | Decision::Nothing => {
            let order = traversal(st);
            for (pos, &(class, idx)) in order.iter().enumerate() {
                let e = st.entry(class, idx);
                if !owner_admits(st, &e, limits, st.nl == 0) {
                    continue;
                }
                let corrected = cfg.variant == Variant::Corrected;
                let set = cfg.variant == Variant::SetForming;
                let exempt = (!corrected && !set && writer_drain(st, limits))
                    || ((corrected || set) && st.nl == 0 && st.retry)
                    || (corrected && st.nl > 0 && st.turn.cohort_draining && other_waits(st))
                    || (set && st.nl > 0 && other_waits(st))
                    || predecessor_waits(st, class, idx)
                    || order[..pos]
                        .iter()
                        .any(|&(c, k)| waits_for_empty(st, c, k, limits));
                if !exempt {
                    let property = if st.nl == 0 {
                        "no hold for ever: idle lifecycle, admissible waiter, nothing admitted"
                    } else {
                        "work conservation: admissible waiter left"
                    };
                    return Err(Violation {
                        property,
                        detail: format!("{decision:?}; {class:?} {idx} admissible"),
                    });
                }
            }
        }
    }
    Ok(())
}

/// `check_choice`, passing over the properties the configuration ignores.
fn checked(st: &St, decision: Decision, cfg: &Cfg) -> Result<(), Violation> {
    match check_choice(st, decision, cfg) {
        Err(v) if !cfg.ignore.iter().any(|p| v.property.starts_with(p)) => Err(v),
        _ => Ok(()),
    }
}

/// The class other than the live cohort's has an eligible operation.
fn other_waits(st: &St) -> bool {
    let o = other(lead_class(st));
    (0..st.queue(o).len()).any(|k| eligible(st, o, k))
}

/// Admits the operation at `idx` of `class`, counting the bounds for the
/// oldest eligible operation of the other class.
fn admit_one(st: &mut St, class: Class, idx: usize, cfg: &Cfg) -> Result<(), Violation> {
    let limits = cfg.limits;
    // A cohort starts at the first admission onto an empty lifecycle,
    // or the first admission of `select` into a lifecycle that a
    // reissued fenced end refilled.
    let was_empty = st.nl == 0 || st.fresh_cohort;
    st.fresh_cohort = false;
    // The bounds, counted for the oldest eligible operation of the
    // other class.
    let waiting = other(class);
    if (0..st.queue(waiting).len())
        .any(|k| st.queue(waiting)[k].watched && eligible(&*st, waiting, k))
    {
        st.hit = true;
    }
    if was_empty {
        // The turn of its class came: an operation of it left waiting
        // is no longer one that arrived behind the other class.
        for k in 0..st.queue(class).len() {
            op_mut(st, class, k).behind_other = false;
        }
        // At a cohort start, the counters of every operation that is
        // not the oldest eligible one start again.
        let oldest = oldest_eligible(&*st, waiting);
        for k in 0..st.queue(waiting).len() {
            if Some(k) != oldest {
                let o = op_mut(st, waiting, k);
                o.cohorts = 0;
                o.overtakes = 0;
                o.behind_other = false;
            }
        }
    }
    if let Some(k) = oldest_eligible(&*st, waiting) {
        let o = op_mut(st, waiting, k);
        if cfg.check_overtakes {
            o.overtakes = o.overtakes.saturating_add(1).min(7);
        }
        if was_empty {
            o.cohorts = o.cohorts.saturating_add(1).min(2);
        }
        let (cohorts, overtakes) = (o.cohorts, o.overtakes);
        if cohorts > 1 {
            return Err(Violation {
                property: match waiting {
                    Class::Interactive => {
                        "interactive bound: two background cohorts started while it waited"
                    }
                    Class::Background => {
                        "background bound: two interactive cohorts started while it waited"
                    }
                },
                detail: format!("{waiting:?} {k}"),
            });
        }
        if cfg.variant == Variant::SetForming && st.queue(waiting)[k].behind_other {
            return Err(Violation {
                property: match waiting {
                    Class::Interactive => {
                        "interactive bound (claim 1): a background admission after it arrived behind a live background cohort"
                    }
                    Class::Background => {
                        "background bound (claim 3): an interactive admission after it arrived behind a live interactive cohort"
                    }
                },
                detail: format!("{waiting:?} {k}"),
            });
        }
        let bound = match (cfg.variant, waiting) {
            (Variant::SetForming, Class::Interactive) => limits.places - limits.open_reserve,
            (Variant::SetForming, Class::Background) => limits.places,
            _ => usize::from(cfg.overtakes),
        };
        if cfg.check_overtakes && usize::from(overtakes) > bound {
            return Err(Violation {
                property: match waiting {
                    Class::Interactive => {
                        "interactive bound: more background admissions than its bound"
                    }
                    Class::Background => {
                        "background bound: more interactive admissions than its bound"
                    }
                },
                detail: format!("{waiting:?} {k}: {overtakes}"),
            });
        }
    }
    if cfg.check_group {
        st.group = if was_empty {
            1
        } else {
            st.group.saturating_add(1)
        }
        .min(7);
    }
    if cfg.check_group
        && usize::from(st.group) > limits.places
        && oldest_eligible(&*st, waiting).is_some()
    {
        return Err(Violation {
            property: "cohort longer than one group while the other class waits",
            detail: format!("{} admissions", st.group),
        });
    }
    let op = st.remove(class, idx);
    st.live[usize::from(st.nl)] = Fl {
        kind: op.kind,
        client: op.client,
    };
    st.nl += 1;
    Ok(())
}

/// Plays the runtime: admits what `select` returns until it returns
/// something else, checking every choice and the bounds.
fn settle(mut st: St, cfg: &Cfg) -> Result<St, Violation> {
    let limits = cfg.limits;
    if !cfg.check_group {
        st.group = 0;
    }
    st.hit = false;
    for _ in 0..=(2 * Q + 1) {
        if st.nl == 0 {
            // `cohort_bg` stays as it was: it is only read while the
            // lifecycle is not empty.
            st.in_writer = false;
            st.group = 0;
            st.fresh_cohort = false;
        }
        let ib = st.entries(Class::Interactive);
        let bb = st.entries(Class::Background);
        let flights = st.flights();
        let fenced = st.fenced_list();
        let live = Live {
            flights: &flights,
            fenced: &fenced,
            in_writer: st.in_writer,
        };
        if cfg.variant == Variant::SetForming {
            if st.nb == 0 {
                st.turn = st.turn.background_emptied();
            }
            let planned = plan(&ib, &bb, &[], st.turn, &live, &st.ext(), limits);
            let set = match planned {
                Planned::Hold => {
                    checked(&st, Decision::Hold, cfg)?;
                    return Ok(st);
                }
                Planned::Nothing => {
                    checked(&st, Decision::Nothing, cfg)?;
                    return Ok(st);
                }
                Planned::Admit(set) => set,
            };
            if st.nl > 0 && other_waits(&st) {
                return Err(Violation {
                    property: "cohort closed: joined while the other class waits",
                    detail: format!("{set:?}"),
                });
            }
            let mut removed: Vec<(Class, usize)> = Vec::new();
            let executed = if st.cut > 0 {
                usize::from(st.cut - 1)
            } else {
                usize::MAX
            };
            let partial = executed < set.len();
            for (class, key) in set.into_iter().take(executed) {
                let orig = usize::try_from(key).expect("small key");
                let idx = orig
                    - removed
                        .iter()
                        .filter(|&&(c, r)| c == class && r < orig)
                        .count();
                checked(&st, Decision::Admit(class, idx as u64), cfg)?;
                let was_empty = st.nl == 0;
                admit_one(&mut st, class, idx, cfg)?;
                if was_empty {
                    st.turn = st.turn.on_first(class);
                }
                if st.nb == 0 {
                    st.turn = st.turn.background_emptied();
                }
                removed.push((class, orig));
            }
            if st.cut > 0 {
                st.cut = 0;
                if partial {
                    // The refusal latch: nothing is planned again before
                    // the next event.
                    return Ok(st);
                }
            }
            continue;
        }
        let (decision, turn, rotate) =
            offer(cfg.variant, &ib, &bb, st.turn, &live, &st.ext(), limits);
        checked(&st, decision, cfg)?;
        let Decision::Admit(class, key) = decision else {
            st.turn = turn;
            if let Some((class, key)) = rotate {
                st.rotate(class, usize::try_from(key).expect("small key"));
            }
            return Ok(st);
        };
        let idx = usize::try_from(key).expect("small key");
        admit_one(&mut st, class, idx, cfg)?;
        st.turn = turn;
    }
    Err(Violation {
        property: "no spin: the admissions do not end",
        detail: String::new(),
    })
}

fn events(st: &St, cfg: &Cfg) -> Vec<Ev> {
    let mut v = Vec::new();
    if usize::from(st.ni) < cfg.qi {
        for k in I_KINDS {
            for c in 0..CLIENTS {
                v.push(Ev::ArriveI(k, c));
            }
        }
    }
    if usize::from(st.nb) < cfg.qb {
        for c in 0..CLIENTS {
            v.push(Ev::ArriveB(c));
        }
    }
    for mask in 1..(1u8 << st.nl) {
        v.push(Ev::Commit(mask));
    }
    for (k, f) in st.lv().iter().enumerate() {
        let e = f.kind.entry(f.client, 0);
        if e.may_fence
            && let Some(s) = e.session
            && st.fenced & (1 << s) == 0
        {
            v.push(Ev::Fence(u8::try_from(k).expect("small")));
        }
    }
    for k in 0..st.ni {
        v.push(Ev::DropI(k));
    }
    for k in 0..st.nb {
        v.push(Ev::DropB(k));
    }
    v.extend([
        Ev::Route,
        Ev::WillWaits,
        Ev::WillStartable,
        Ev::Persist,
        Ev::Control,
        Ev::FreshRoom,
        Ev::RouteRetry,
    ]);
    if st.nl > 0 {
        v.push(Ev::InWriter);
    }
    if cfg.variant == Variant::SetForming && st.cut == 0 {
        for k in 0..cfg.limits.places {
            v.push(Ev::Refuse(u8::try_from(k).expect("small")));
        }
    }
    for s in 0..CLIENTS {
        if st.fenced & (1 << s) != 0 {
            v.push(Ev::Unfence(s));
            // The set-forming rules: the owner refuses a reissue while the
            // cohort is closed.
            let closed = cfg.variant == Variant::SetForming && st.nl > 0 && other_waits(st);
            if usize::from(st.nl) < cfg.limits.places
                && !st.lv().iter().any(|f| f.client == s)
                && !closed
            {
                v.push(Ev::Reissue(s, false));
                v.push(Ev::Reissue(s, true));
            }
        }
    }
    v
}

/// An arrival; the claims of a cohort of the other class live at the
/// arrival concern the oldest eligible operation of its class only.
fn arrive(st: &mut St, class: Class, kind: Kind, client: u8) {
    st.push(class, kind, client);
    let last = st.queue(class).len() - 1;
    if oldest_eligible(st, class) != Some(last) {
        op_mut(st, class, last).behind_other = false;
    }
}

fn apply(st: St, ev: Ev) -> St {
    apply_v(st, ev, Variant::Specified)
}

fn apply_v(mut st: St, ev: Ev, variant: Variant) -> St {
    match ev {
        Ev::ArriveI(k, c) => arrive(&mut st, Class::Interactive, k, c),
        Ev::ArriveB(c) => arrive(&mut st, Class::Background, Kind::Expire, c),
        Ev::Commit(mask) => {
            for k in (0..usize::from(st.nl)).rev() {
                if mask & (1 << k) != 0 {
                    st.remove_live(k);
                    st.turn = finished(variant, st.turn, usize::from(st.nl), st.nb > 0);
                }
            }
        }
        Ev::Fence(k) => {
            let f = st.remove_live(usize::from(k));
            st.fenced |= 1 << f.client;
            st.turn = finished(variant, st.turn, usize::from(st.nl), st.nb > 0);
        }
        Ev::DropI(k) => {
            st.remove(Class::Interactive, usize::from(k));
        }
        Ev::DropB(k) => {
            st.remove(Class::Background, usize::from(k));
        }
        Ev::Route => st.route = !st.route,
        Ev::WillWaits => st.will_waits = !st.will_waits,
        Ev::WillStartable => st.will_startable = !st.will_startable,
        Ev::Persist => st.persist = !st.persist,
        Ev::Control => st.control = !st.control,
        Ev::FreshRoom => st.fresh_room = (st.fresh_room + 1) % 3,
        Ev::InWriter => st.in_writer = !st.in_writer,
        Ev::Unfence(s) => st.fenced &= !(1 << s),
        Ev::Reissue(s, bg) => {
            st.fenced &= !(1 << s);
            let was_empty = st.nl == 0;
            if was_empty {
                st.fresh_cohort = true;
            }
            st.live[usize::from(st.nl)] = Fl {
                kind: if bg { Kind::Expire } else { Kind::End },
                client: s,
            };
            st.nl += 1;
            let class = if bg {
                Class::Background
            } else {
                Class::Interactive
            };
            st.turn = reissued(variant, st.turn, class, was_empty, st.nb > 0);
        }
        Ev::RouteRetry => st.retry = !st.retry,
        Ev::Refuse(k) => st.cut = k + 1,
    }
    st
}

// ---- Seeds: every state up to a bound.

#[derive(Clone, Copy)]
struct Bound {
    i: usize,
    b: usize,
    live: usize,
    /// Every fenced set and external condition, or none (no fenced end,
    /// no condition raised, room for one fresh session).
    ext: bool,
    /// Both values of the drain bit of the corrected rules (else clear).
    draining: bool,
}

fn queues(kinds: &[Kind], n: usize) -> Vec<Vec<(Kind, u8)>> {
    let mut out = vec![Vec::new()];
    let mut layer = vec![Vec::new()];
    for _ in 0..n {
        let mut next = Vec::new();
        for q in &layer {
            for &k in kinds {
                for c in 0..CLIENTS {
                    let mut q2: Vec<(Kind, u8)> = q.clone();
                    q2.push((k, c));
                    next.push(q2);
                }
            }
        }
        out.extend(next.iter().cloned());
        layer = next;
    }
    out
}

/// Live sets the owner can hold: distinct clients, at most `places`, an
/// exclusive flight alone.
fn live_sets(max: usize, places: usize) -> Vec<Vec<Fl>> {
    let mut out = vec![Vec::new()];
    for c0 in 0..CLIENTS {
        for &k0 in &LIVE_KINDS {
            out.push(vec![Fl {
                kind: k0,
                client: c0,
            }]);
        }
    }
    let shared = LIVE_KINDS
        .iter()
        .copied()
        .filter(|k| *k != Kind::OpenExclusive)
        .collect::<Vec<_>>();
    if max >= 2 && places >= 2 {
        for c0 in 0..CLIENTS {
            for c1 in c0 + 1..CLIENTS {
                for &k0 in &shared {
                    for &k1 in &shared {
                        out.push(vec![
                            Fl {
                                kind: k0,
                                client: c0,
                            },
                            Fl {
                                kind: k1,
                                client: c1,
                            },
                        ]);
                    }
                }
            }
        }
    }
    if max >= 3 && places >= 3 {
        for &k0 in &shared {
            for &k1 in &shared {
                for &k2 in &shared {
                    out.push(vec![
                        Fl {
                            kind: k0,
                            client: 0,
                        },
                        Fl {
                            kind: k1,
                            client: 1,
                        },
                        Fl {
                            kind: k2,
                            client: 2,
                        },
                    ]);
                }
            }
        }
    }
    out
}

fn seeds(bound: Bound, limits: Limits, mut each: impl FnMut(St)) {
    let ext_all = bound.ext;
    let iqs = queues(&I_KINDS, bound.i);
    let bqs = queues(&[Kind::Expire], bound.b);
    let lives = live_sets(bound.live, limits.places);
    for iq in &iqs {
        for bq in &bqs {
            for live in &lives {
                let live_sessions: u8 = live
                    .iter()
                    .filter(|f| f.kind.entry(f.client, 0).session.is_some())
                    .fold(0, |m, f| m | (1 << f.client));
                for fenced in 0..(1u8 << CLIENTS) {
                    if fenced & live_sessions != 0 {
                        continue;
                    }
                    if !ext_all && fenced != 0 {
                        continue;
                    }
                    for ext in 0..32u8 {
                        let bits = [0, 1, 2, 3, 4].map(|b| ext & (1 << b) != 0);
                        // Without every condition: none raised, room.
                        if !ext_all && bits != [false, false, false, true, true] {
                            continue;
                        }
                        for fresh_room in 0..3 {
                            if !ext_all && fresh_room != 1 {
                                continue;
                            }
                            for turn in 0..8u8 {
                                if turn & 4 != 0 && (!bound.draining || live.is_empty()) {
                                    continue;
                                }
                                let turn = Turn {
                                    bg_next: turn & 1 != 0,
                                    cohort_bg: turn & 2 != 0,
                                    cohort_draining: turn & 4 != 0,
                                };
                                for in_writer in [false, true] {
                                    if live.is_empty() && in_writer {
                                        continue;
                                    }
                                    let mut st = St::empty(bits, fresh_room);
                                    for &(k, c) in iq {
                                        st.push(Class::Interactive, k, c);
                                    }
                                    for &(k, c) in bq {
                                        st.push(Class::Background, k, c);
                                    }
                                    for (n, f) in live.iter().enumerate() {
                                        st.live[n] = *f;
                                    }
                                    st.nl = u8::try_from(live.len()).expect("small");
                                    st.live[..live.len()].sort();
                                    st.group = st.nl;
                                    st.fenced = fenced;
                                    st.turn = turn;
                                    st.in_writer = in_writer;
                                    each(st);
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

// ---- The exploration.

struct Report {
    seeds: u64,
    classes: u64,
    states: u64,
    transitions: u64,
    depth: usize,
    per_depth: Vec<u64>,
    secs: f64,
    violation: Option<(Violation, String)>,
}

impl std::fmt::Display for Report {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "seeds {} (classes up to renaming {}), states {}, transitions {}, depth {} \
             (new states per depth {:?}), {:.1} s",
            self.seeds,
            self.classes,
            self.states,
            self.transitions,
            self.depth,
            self.per_depth,
            self.secs
        )?;
        if let Some((v, trace)) = &self.violation {
            write!(f, "\nVIOLATION {}: {}\n{}", v.property, v.detail, trace)?;
        }
        Ok(())
    }
}

/// A state stored by the exploration: its packed form, its parent and the
/// event that led to it (for the shortest trace).
struct Node {
    state: u128,
    parent: u32,
    event: Option<Ev>,
}

const MAX_STATES: usize = 6_000_000;

/// From every seed, breadth first up to `cfg.depth` events, so that the
/// first violation found has a shortest trace. Depth 0 only checks the
/// choices of every seed, without storing anything.
fn explore(bound: Bound, cfg: &Cfg) -> Report {
    let start = Instant::now();
    let bound = Bound {
        draining: cfg.variant == Variant::Corrected,
        ..bound
    };
    let mut report = Report {
        seeds: 0,
        classes: 0,
        states: 0,
        transitions: 0,
        depth: 0,
        per_depth: Vec::new(),
        secs: 0.0,
        violation: None,
    };
    let mut nodes: Vec<Node> = Vec::new();
    let mut index: HashMap<u128, u32> = HashMap::new();
    let mut raw_seeds: HashMap<u32, St> = HashMap::new();
    let store = cfg.depth > 0;
    let mut stop: Option<(Violation, String)> = None;
    seeds(bound, cfg.limits, |seed| {
        if stop.is_some() {
            return;
        }
        report.seeds += 1;
        // One seed of each class of states equal up to a renaming of the
        // clients.
        if seed != seed.seed_canonical() {
            return;
        }
        report.classes += 1;
        match settle(seed, cfg) {
            Ok(st) if store => {
                let key = st.canonical().pack();
                if let std::collections::hash_map::Entry::Vacant(v) = index.entry(key) {
                    let id = u32::try_from(nodes.len()).expect("bounded");
                    v.insert(id);
                    raw_seeds.insert(id, seed);
                    nodes.push(Node {
                        state: key,
                        parent: u32::MAX,
                        event: None,
                    });
                }
            }
            Ok(_) => {}
            Err(v) => stop = Some((v, format!("  seed: {seed}\n"))),
        }
    });
    report.per_depth.push(nodes.len() as u64);
    let finish = |mut report: Report, nodes: &Vec<Node>| {
        report.states = nodes
            .len()
            .max(usize::try_from(report.classes).expect("fits")) as u64;
        report.secs = start.elapsed().as_secs_f64();
        report
    };
    if let Some(found) = stop {
        report.violation = Some(found);
        return finish(report, &nodes);
    }
    let trace = |nodes: &Vec<Node>, raw_seeds: &HashMap<u32, St>, at: u32, last: (Ev, St)| {
        let mut chain = Vec::new();
        let mut cur = at;
        while cur != u32::MAX {
            chain.push(cur);
            cur = nodes[cur as usize].parent;
        }
        chain.reverse();
        let mut out = String::new();
        for (n, id) in chain.iter().enumerate() {
            let node = &nodes[*id as usize];
            let st = St::unpack(node.state);
            match node.event {
                None if n == 0 => {
                    let _ = writeln!(out, "  seed: {}", raw_seeds[id]);
                    let _ = writeln!(out, "  seed, settled: {st}");
                }
                ev => {
                    let _ = writeln!(out, "  {ev:?} -> settled: {st}");
                }
            }
        }
        let _ = writeln!(out, "  {:?} -> before settling: {}", last.0, last.1);
        out
    };
    let mut level_start = 0usize;
    for d in 0..cfg.depth {
        let level_end = nodes.len();
        if level_start == level_end {
            break;
        }
        report.depth = d + 1;
        for id in level_start..level_end {
            let st = St::unpack(nodes[id].state);
            for ev in events(&st, cfg) {
                report.transitions += 1;
                let raw = apply_v(st, ev, cfg.variant);
                match settle(raw, cfg) {
                    Ok(next) => {
                        let key = next.canonical().pack();
                        if let std::collections::hash_map::Entry::Vacant(v) = index.entry(key) {
                            v.insert(u32::try_from(nodes.len()).expect("bounded"));
                            nodes.push(Node {
                                state: key,
                                parent: u32::try_from(id).expect("bounded"),
                                event: Some(ev),
                            });
                        }
                    }
                    Err(v) => {
                        let t = trace(
                            &nodes,
                            &raw_seeds,
                            u32::try_from(id).expect("bounded"),
                            (ev, raw),
                        );
                        report.violation = Some((v, t));
                        return finish(report, &nodes);
                    }
                }
            }
            assert!(
                nodes.len() <= MAX_STATES,
                "the exploration outgrew its bound: {} states at depth {}",
                nodes.len(),
                d + 1
            );
        }
        report.per_depth.push((nodes.len() - level_end) as u64);
        level_start = level_end;
    }
    finish(report, &nodes)
}

const LIMITS: Limits = Limits {
    places: 3,
    open_reserve: 1,
};

fn cfg(variant: Variant, depth: usize) -> Cfg {
    Cfg {
        limits: LIMITS,
        variant,
        qi: 2,
        qb: 2,
        depth,
        // At most the rest of the running group plus one group (the first
        // candidate's reading); the corrected one: a group of places plus
        // the end places, plus one reissue. The set-forming rules: their
        // claims, in `admit_one`.
        overtakes: match variant {
            Variant::Corrected => 3 + 2 + 1,
            _ => 2 * 3,
        },
        check_group: false,
        check_overtakes: true,
        ignore: &[],
    }
}

/// `MQTTIUMD_LIFECYCLE_EXPLORE=i,b,live,ext,depth` (operations per class,
/// live flights, every external condition 0/1, events) replaces a default
/// bound, to widen a run.
fn bounds(name: &str, default: [usize; 5]) -> (Bound, usize) {
    let v = std::env::var(format!("MQTTIUMD_LIFECYCLE_{name}"))
        .ok()
        .map(|s| {
            s.split(',')
                .map(|n| n.trim().parse().expect("a number"))
                .collect::<Vec<usize>>()
        })
        .filter(|v| v.len() == 5)
        .map_or(default, |v| [v[0], v[1], v[2], v[3], v[4]]);
    (
        Bound {
            i: v[0],
            b: v[1],
            live: v[2],
            ext: v[3] != 0,
            draining: false,
        },
        v[4],
    )
}

/// The exhaustive exploration of one function: every choice of every
/// state up to the first bound; from every state up to the second, every
/// sequence of events up to its depth (the first violation, with a
/// shortest trace); and the search for reachable cycles in which an
/// eligible operation waits for ever.
fn exploration(variant: Variant, ignore: &'static [&'static str]) -> [Option<String>; 3] {
    let mut c = cfg(variant, 0);
    c.ignore = ignore;
    c.check_group = true;
    // Wider runs: `MQTTIUMD_LIFECYCLE_CHOICES=1,1,3,1,0` (minutes each)
    // and `MQTTIUMD_LIFECYCLE_SEQUENCES=1,1,1,0,3`.
    let (seeds, depth) = bounds("CHOICES", [1, 1, 1, 1, 0]);
    c.depth = depth;
    let choices = explore(seeds, &c);
    println!("{variant:?} choices: {choices}");
    let (seeds, depth) = bounds("SEQUENCES", [1, 1, 1, 0, 2]);
    c.depth = depth;
    let sequences = explore(seeds, &c);
    println!("{variant:?} sequences: {sequences}");
    let lasso = lasso_report(variant);
    let name = |r: &Report| r.violation.as_ref().map(|(v, _)| v.property.to_owned());
    [
        name(&choices),
        name(&sequences),
        lasso.found.map(|_| "unbounded wait".to_owned()),
    ]
}

/// The first candidate, as written: what the exploration finds unaided.
#[test]
fn exploration_of_the_function_as_written() {
    let found = exploration(Variant::Specified, &[]);
    println!("as written: {found:?}");
    assert!(found.iter().any(Option::is_some));
    let found = exploration(Variant::Specified, &["work conservation"]);
    println!("as written, work conservation passed over: {found:?}");
}

/// The reading that passes an interactive end at full end places.
#[test]
fn exploration_of_the_function_passing_interactive_ends() {
    let found = exploration(Variant::PassInteractiveEnds, &[]);
    println!("passing interactive ends: {found:?}");
    assert!(found.iter().any(Option::is_some));
}

/// The corrected candidate: the same exploration, with the bounds it
/// states as invariants.
#[test]
fn exploration_of_the_corrected_function() {
    let found = exploration(Variant::Corrected, &[]);
    println!("corrected: {found:?}");
}

/// The set-forming candidate: the same exploration; every member of
/// a set is checked against the owner's rule with the members stepped
/// before it, and in class order.
#[test]
fn exploration_of_the_set_forming_function() {
    let found = exploration(Variant::SetForming, &[]);
    println!("set forming: {found:?}");
    assert_eq!(found, [None, None, None]);
}

fn finds(variant: Variant, property: &str) {
    let (seeds, depth) = bounds("VARIANTS", [1, 1, 1, 0, 4]);
    let mut c = cfg(variant, depth);
    // Found for the function as written, which these variants share.
    c.ignore = &["work conservation", "causal order"];
    let report = explore(seeds, &c);
    println!("{variant:?}: {report}");
    let (v, _) = report.violation.as_ref().expect("the defect is found");
    assert!(v.property.contains(property), "{report}");
}

#[test]
fn finds_the_turn_flipped_on_an_offer() {
    finds(Variant::FlipOnOffer, "bound: two");
}

#[test]
fn finds_the_debt_cleared_without_an_interactive_waiter() {
    finds(Variant::DebtClearedWithoutInteractive, "bound: two");
}

#[test]
fn finds_a_refused_operation_rotated() {
    finds(Variant::RotateRefused, "class order");
}

/// Plays `cycle` from `from` and returns the state reached, failing if a
/// choice breaks a property other than the overtaking bound.
fn play(from: St, cycle: &[Ev], cfg: &Cfg) -> St {
    cycle.iter().fold(from, |st, ev| {
        settle(apply_v(st, *ev, cfg.variant), cfg)
            .unwrap_or_else(|v| panic!("{}: {}", v.property, v.detail))
    })
}

// ---- Unbounded waits: lassos.

/// The events of a cycle in which the lifecycle never empties: arrivals,
/// answers one by one or together, dispatch to the writer, and the drop of
/// a waiter other than the watched one. External conditions stay as they
/// are along the cycle.
fn cycle_event(ev: Ev, st: &St) -> bool {
    match ev {
        Ev::ArriveI(..) | Ev::ArriveB(_) | Ev::InWriter => true,
        // Every answer of the cycle includes the oldest live flight: no
        // flight stays unanswered along it.
        Ev::Commit(mask) => mask & 1 != 0,
        Ev::DropI(k) => !st.i[usize::from(k)].watched,
        Ev::DropB(k) => !st.b[usize::from(k)].watched,
        _ => false,
    }
}

fn watched_waits(st: &St) -> bool {
    st.iq().iter().chain(st.bq()).any(|o| o.watched)
}

struct Lasso {
    states: u64,
    edges: u64,
    secs: f64,
    found: Option<String>,
}

impl std::fmt::Display for Lasso {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "states {}, cycle edges {}, {:.1} s",
            self.states, self.edges, self.secs
        )?;
        if let Some(t) = &self.found {
            write!(f, "\nUNBOUNDED WAIT\n{t}")?;
        }
        Ok(())
    }
}

/// Searches every state reachable from the seeds, one waiting operation of
/// each watched, for a reachable cycle along which the lifecycle never
/// empties, the watched operation waits throughout, and an operation of
/// the other class is admitted while the watched one is eligible: repeated,
/// it overtakes that operation without bound.
fn find_lasso(bound: Bound, cfg: &Cfg) -> Lasso {
    let start = Instant::now();
    let bound = Bound {
        draining: cfg.variant == Variant::Corrected,
        ..bound
    };
    let mut nodes: Vec<Node> = Vec::new();
    let mut index: HashMap<u128, u32> = HashMap::new();
    let mut add = |nodes: &mut Vec<Node>, st: St, parent: u32, event: Option<Ev>| -> Option<u32> {
        let mut st = st;
        st.hit = false;
        let key = st.canonical().pack();
        match index.entry(key) {
            std::collections::hash_map::Entry::Occupied(o) => Some(*o.get()),
            std::collections::hash_map::Entry::Vacant(v) => {
                let id = u32::try_from(nodes.len()).expect("bounded");
                v.insert(id);
                nodes.push(Node {
                    state: key,
                    parent,
                    event,
                });
                assert!(
                    nodes.len() <= MAX_STATES,
                    "the lasso search outgrew its bound"
                );
                None
            }
        }
    };
    seeds(bound, cfg.limits, |seed| {
        if seed != seed.seed_canonical() {
            return;
        }
        let Ok(st) = settle(seed, cfg) else {
            return;
        };
        for class in [Class::Interactive, Class::Background] {
            for k in 0..st.queue(class).len() {
                let mut w = st;
                op_mut(&mut w, class, k).watched = true;
                add(&mut nodes, w, u32::MAX, None);
            }
        }
    });
    // Every reachable state, and the cycle edges among them.
    let mut succ: Vec<Vec<(u32, bool, Ev)>> = Vec::new();
    let mut edges = 0u64;
    let mut id = 0usize;
    while id < nodes.len() {
        let st = St::unpack(nodes[id].state);
        let mut out = Vec::new();
        for ev in events(&st, cfg) {
            if !cycle_event(ev, &st) {
                continue;
            }
            let raw = apply_v(st, ev, cfg.variant);
            let Ok(next) = settle(raw, cfg) else {
                continue;
            };
            if !watched_waits(&next) {
                continue;
            }
            let hit = next.hit;
            let parent = u32::try_from(id).expect("bounded");
            let to = add(&mut nodes, next, parent, Some(ev))
                .unwrap_or_else(|| u32::try_from(nodes.len() - 1).expect("bounded"));
            if st.nl > 0 && raw.nl > 0 && next.nl > 0 {
                out.push((to, hit, ev));
                edges += 1;
            }
        }
        succ.push(out);
        id += 1;
    }
    // Strongly connected components (iterative Tarjan).
    let n = nodes.len();
    let mut idx = vec![u32::MAX; n];
    let mut low = vec![0u32; n];
    let mut on = vec![false; n];
    let mut comp = vec![u32::MAX; n];
    let mut stack: Vec<u32> = Vec::new();
    let mut counter = 0u32;
    let mut ncomp = 0u32;
    for root in 0..n {
        if idx[root] != u32::MAX {
            continue;
        }
        let mut call: Vec<(u32, usize)> = vec![(root as u32, 0)];
        idx[root] = counter;
        low[root] = counter;
        counter += 1;
        stack.push(root as u32);
        on[root] = true;
        while let Some(&(v, i)) = call.last() {
            let v = v as usize;
            if i < succ[v].len() {
                let w = succ[v][i].0 as usize;
                if let Some(top) = call.last_mut() {
                    top.1 += 1;
                }
                if idx[w] == u32::MAX {
                    idx[w] = counter;
                    low[w] = counter;
                    counter += 1;
                    stack.push(w as u32);
                    on[w] = true;
                    call.push((w as u32, 0));
                } else if on[w] {
                    low[v] = low[v].min(idx[w]);
                }
            } else {
                call.pop();
                if let Some(&(u, _)) = call.last() {
                    let u = u as usize;
                    low[u] = low[u].min(low[v]);
                }
                if low[v] == idx[v] {
                    loop {
                        let w = stack.pop().expect("on the stack") as usize;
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
    // An accepting edge inside a component: the shortest lasso to it.
    let mut best: Option<(usize, u32, u32, Ev)> = None;
    for v in 0..n {
        for &(w, hit, ev) in &succ[v] {
            if hit && comp[v] == comp[w as usize] {
                let depth = {
                    let mut d = 0;
                    let mut c = v as u32;
                    while c != u32::MAX {
                        d += 1;
                        c = nodes[c as usize].parent;
                    }
                    d
                };
                if best.is_none_or(|(d, ..)| depth < d) {
                    best = Some((depth, v as u32, w, ev));
                }
            }
        }
    }
    let found = best.map(|(_, v, w, ev)| {
        let mut out = String::new();
        let mut chain = Vec::new();
        let mut c = v;
        while c != u32::MAX {
            chain.push(c);
            c = nodes[c as usize].parent;
        }
        chain.reverse();
        let _ = writeln!(out, "  prefix:");
        for c in &chain {
            let node = &nodes[*c as usize];
            let _ = writeln!(out, "    {:?} -> {}", node.event, St::unpack(node.state));
        }
        let _ = writeln!(
            out,
            "  cycle (admission of the other class on the first edge):"
        );
        let _ = writeln!(out, "    {ev:?} -> {}", St::unpack(nodes[w as usize].state));
        // Back from w to v inside the component, breadth first.
        let target = comp[v as usize];
        let mut prev: HashMap<u32, (u32, Ev)> = HashMap::new();
        let mut queue = std::collections::VecDeque::from([w]);
        let mut seen = std::collections::HashSet::from([w]);
        while let Some(x) = queue.pop_front() {
            if x == v {
                break;
            }
            for &(y, _, e) in &succ[x as usize] {
                if comp[y as usize] == target && seen.insert(y) {
                    prev.insert(y, (x, e));
                    queue.push_back(y);
                }
            }
        }
        let mut back = Vec::new();
        let mut x = v;
        while x != w {
            let (p, e) = prev[&x];
            back.push((e, x));
            x = p;
        }
        back.reverse();
        for (e, x) in back {
            let _ = writeln!(out, "    {e:?} -> {}", St::unpack(nodes[x as usize].state));
        }
        out
    });
    Lasso {
        states: n as u64,
        edges,
        secs: start.elapsed().as_secs_f64(),
        found,
    }
}

fn lasso_cfg() -> Cfg {
    let mut c = cfg(Variant::Specified, 0);
    c.overtakes = 7;
    c
}

/// Plays a cycle of four events (two answers, two arrivals) three times
/// from `st`: the lifecycle never empties, the one operation of the class
/// other than `class` is never admitted, eligible, it is overtaken twice a
/// round, no cohort starts, and the cycle comes back to its state.
fn assert_lasso(st: St, cycle: [Ev; 4], class: Class) {
    let c = lasso_cfg();
    let waiting = other(class);
    let mut st = st;
    for o in st.i.iter_mut().chain(st.b.iter_mut()) {
        o.overtakes = 0;
        o.cohorts = 0;
    }
    let mut cur = st;
    for round in 1..=3u8 {
        cur = play(cur, &cycle, &c);
        assert!(cur.nl > 0, "the lifecycle never empties: {cur}");
        assert_eq!(
            cur.queue(waiting).len(),
            1,
            "it is never admitted: round {round}: {cur}"
        );
        let op = cur.queue(waiting)[0];
        assert_eq!(
            op.overtakes,
            2 * round,
            "two admissions of the other class a round"
        );
        assert_eq!(op.cohorts, 0, "no cohort starts");
    }
    let strip = |mut s: St| {
        for o in s.i.iter_mut().chain(s.b.iter_mut()) {
            o.overtakes = 0;
        }
        s.canonical()
    };
    assert_eq!(strip(st), strip(cur), "the cycle comes back to its state");
}

/// Finding 1: nothing closes a background cohort; every place an answer
/// frees goes back to an expiry, and a close (a Will end) waits behind the
/// whole wave, although the owner would admit it.
#[test]
fn f1_a_close_waits_behind_the_whole_expiry_wave() {
    let c = lasso_cfg();
    let mut st = St::empty([false, false, false, true, true], 1);
    st.push(Class::Background, Kind::Expire, 0);
    st.push(Class::Background, Kind::Expire, 1);
    st.push(Class::Interactive, Kind::End, 2);
    st.turn.bg_next = true;
    let st = settle(st, &c).expect("admits both expiries");
    let st = settle(apply(st, Ev::ArriveB(0)), &c).expect("waits");
    assert_eq!((st.nl, st.ni, st.nb, st.turn.cohort_bg), (2, 1, 1, true));
    // One answer: the owner would admit the close in the freed place.
    let after = apply(st, Ev::Commit(0b01));
    assert!(owner_admits(
        &after,
        &after.entry(Class::Interactive, 0),
        LIMITS,
        false
    ));
    assert_lasso(
        st,
        [
            Ev::Commit(0b01),
            Ev::ArriveB(1),
            Ev::Commit(0b01),
            Ev::ArriveB(0),
        ],
        Class::Background,
    );
}

/// Finding 2, the mirror: closes arriving at the answer rate keep an
/// interactive cohort open, and an expiry waits for ever.
#[test]
fn f2_a_stream_of_closes_starves_an_expiry() {
    let c = lasso_cfg();
    let mut st = St::empty([false, false, false, true, true], 1);
    st.push(Class::Interactive, Kind::End, 0);
    st.push(Class::Interactive, Kind::End, 1);
    st.push(Class::Background, Kind::Expire, 2);
    let st = settle(st, &c).expect("admits both closes");
    let st = settle(apply(st, Ev::ArriveI(Kind::End, 0)), &c).expect("waits");
    assert_eq!((st.nl, st.ni, st.nb, st.turn.cohort_bg), (2, 1, 1, false));
    assert_lasso(
        st,
        [
            Ev::Commit(0b01),
            Ev::ArriveI(Kind::End, 1),
            Ev::Commit(0b01),
            Ev::ArriveI(Kind::End, 0),
        ],
        Class::Interactive,
    );
}

fn decide(variant: Variant, st: &St) -> Decision {
    let ib = st.entries(Class::Interactive);
    let bb = st.entries(Class::Background);
    let flights = st.flights();
    let fenced = st.fenced_list();
    let live = Live {
        flights: &flights,
        fenced: &fenced,
        in_writer: st.in_writer,
    };
    offer(variant, &ib, &bb, st.turn, &live, &st.ext(), LIMITS).0
}

fn background_cohort(interactive: Kind) -> St {
    let mut st = St::empty([false, false, false, true, true], 1);
    st.live[0] = Fl {
        kind: Kind::Expire,
        client: 0,
    };
    st.nl = 1;
    st.in_writer = true;
    st.turn = Turn {
        bg_next: false,
        cohort_bg: true,
        cohort_draining: false,
    };
    st.push(Class::Background, Kind::Expire, 1);
    st.push(Class::Interactive, interactive, 2);
    st
}

/// Finding 3: with the cohort in the writer, the writer line stops the
/// background from refilling only for an interactive operation that needs
/// an empty lifecycle, never for a close.
#[test]
fn f3_the_writer_line_holds_only_for_an_operation_needing_empty() {
    let st = background_cohort(Kind::End);
    assert_eq!(
        decide(Variant::Specified, &st),
        Decision::Admit(Class::Background, 0)
    );
    let st = background_cohort(Kind::OpenExclusive);
    assert_eq!(decide(Variant::Specified, &st), Decision::Hold);
}

/// Finding 4: as written, an interactive end at full end places ends the
/// scan: an open of another client behind it, which the owner admits in
/// a place kept for opens, waits.
#[test]
fn f4_an_interactive_end_at_full_end_places_keeps_an_open_out() {
    let mut st = St::empty([false, false, false, true, true], 1);
    st.live[0] = Fl {
        kind: Kind::Expire,
        client: 0,
    };
    st.live[1] = Fl {
        kind: Kind::Expire,
        client: 1,
    };
    st.nl = 2;
    st.turn.cohort_bg = true;
    st.push(Class::Interactive, Kind::End, 2);
    st.push(Class::Interactive, Kind::OpenResume, 3);
    assert!(owner_admits(
        &st,
        &st.entry(Class::Interactive, 1),
        LIMITS,
        false
    ));
    assert_eq!(decide(Variant::Specified, &st), Decision::Nothing);
    assert_eq!(
        decide(Variant::PassInteractiveEnds, &st),
        Decision::Admit(Class::Interactive, 1)
    );
    let c = cfg(Variant::Specified, 0);
    let v = check_choice(&st, Decision::Nothing, &c).expect_err("conservation");
    assert!(
        v.property.starts_with("work conservation"),
        "{}",
        v.property
    );
}

/// Finding 5: a fenced end reissued onto an empty lifecycle starts a
/// cohort without the latch; `select` reads the class of the cohort before
/// and gives the background a second cohort in a row.
#[test]
fn f5_a_reissued_end_inherits_a_stale_cohort_class() {
    let c = cfg(Variant::Specified, 0);
    let mut st = St::empty([false, false, false, true, true], 1);
    st.push(Class::Interactive, Kind::OpenExclusive, 2);
    st.push(Class::Background, Kind::Expire, 1);
    st.turn.bg_next = true;
    let st = settle(st, &c).expect("the background cohort starts");
    let st = settle(apply(st, Ev::Persist), &c).expect("held");
    let st = settle(apply(st, Ev::ArriveB(0)), &c).expect("held");
    let st = settle(apply(st, Ev::Fence(0)), &c).expect("held");
    assert_eq!((st.nl, st.turn.cohort_bg), (0, true));
    let st = settle(apply(st, Ev::Reissue(1, true)), &c).expect("held");
    let v = settle(apply(st, Ev::Persist), &c).expect_err("a second background cohort");
    assert!(
        v.property
            .starts_with("interactive bound: two background cohorts"),
        "{}",
        v.property
    );
}

/// Finding 6: `select` sees no causal predecessor outside its classes (an
/// unsettled end of the session, kept apart), and keys the one it sees by
/// session: passing an interactive end at full end places, a fresh open of
/// the same client goes before that client's close.
#[test]
fn f6_a_causal_predecessor_is_passed() {
    // The unsettled end is in no class: the open is admitted.
    let mut st = St::empty([false, false, false, true, true], 1);
    st.push(Class::Interactive, Kind::OpenResume, 0);
    assert_eq!(
        decide(Variant::Specified, &st),
        Decision::Admit(Class::Interactive, 0)
    );
    // The close of client 2 is passed by its own fresh open.
    let mut st = St::empty([false, false, false, true, true], 1);
    st.live[0] = Fl {
        kind: Kind::Expire,
        client: 0,
    };
    st.live[1] = Fl {
        kind: Kind::Expire,
        client: 1,
    };
    st.nl = 2;
    st.turn.cohort_bg = true;
    st.push(Class::Interactive, Kind::End, 2);
    st.push(Class::Interactive, Kind::OpenFresh, 2);
    let d = decide(Variant::PassInteractiveEnds, &st);
    assert_eq!(d, Decision::Admit(Class::Interactive, 1));
    let c = cfg(Variant::PassInteractiveEnds, 0);
    let v = check_choice(&st, d, &c).expect_err("causal order");
    assert!(v.property.starts_with("causal order"), "{}", v.property);
}

/// Finding 7: the scan is not bounded by the live flights: passing the
/// interactive ends at full end places, it reads the whole class before
/// the open it admits (at the product's sizes, 16 places, 4 kept).
#[test]
fn f7_a_scan_reads_the_whole_class() {
    let limits = Limits {
        places: 16,
        open_reserve: 4,
    };
    let flights: Vec<Flight<u16, u16, u16>> = (100..112)
        .map(|c| Flight {
            opens: false,
            exclusive: false,
            creates_session: false,
            may_fence: true,
            client: c,
            session: Some(c),
            connection: Some(c),
        })
        .collect();
    let mut interactive: Vec<Entry<u16, u16, u16>> = (0..50)
        .map(|c| Entry {
            key: u64::from(c),
            opens: false,
            exclusive: false,
            creates_session: false,
            may_fence: true,
            client: c,
            session: Some(c),
            connection: Some(c),
        })
        .collect();
    interactive.push(Entry {
        key: 50,
        opens: true,
        exclusive: false,
        creates_session: false,
        may_fence: false,
        client: 60,
        session: Some(60),
        connection: Some(60),
    });
    let live = Live {
        flights: &flights,
        fenced: &[],
        in_writer: false,
    };
    let ext = External {
        route_deferred: false,
        will_connect_waits: false,
        will_read_startable: false,
        route_retry_ready: false,
        persist_room: true,
        room: 16,
        control_receipts: 16,
        open_receipts: 16,
        fresh_room: 1,
    };
    let turn = Turn {
        bg_next: false,
        cohort_bg: true,
        cohort_draining: false,
    };
    let (d, ..) = offer(
        Variant::PassInteractiveEnds,
        &interactive,
        &[],
        turn,
        &live,
        &ext,
        limits,
    );
    assert_eq!(
        d,
        Decision::Admit(Class::Interactive, 50),
        "51 entries read"
    );
}

/// Finding 8: an idle lifecycle admits an operation while a route packet
/// waits for it to be empty: the runtime must retry the packet first.
#[test]
fn f8_an_idle_lifecycle_admits_with_a_route_packet_deferred() {
    let mut st = St::empty([true, false, false, true, true], 1);
    st.push(Class::Background, Kind::Expire, 0);
    assert_eq!(
        decide(Variant::Specified, &st),
        Decision::Admit(Class::Background, 0)
    );
}

/// Every function, one report each: the reachable cycles in which an
/// eligible operation waits for ever while the other class is admitted.
fn lasso_report(variant: Variant) -> Lasso {
    let (seeds, _) = bounds("LASSO", [1, 1, 2, 0, 0]);
    let mut c = cfg(variant, 0);
    c.check_overtakes = false;
    c.qi = 1;
    c.qb = 1;
    let report = find_lasso(seeds, &c);
    println!("{variant:?} lassos: {report}");
    report
}

#[path = "detail.rs"]
mod detail;
