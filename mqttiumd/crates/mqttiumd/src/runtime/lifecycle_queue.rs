//! The choice of the lifecycle operations to admit, as pure functions of
//! who waits and what is live, with the bits of history kept between
//! cohorts (`Turn`). Three candidates, explored by `tests` with the same
//! oracle:
//!
//! - `select`: one operation at a time, the leading class refilling the
//!   live set as it frees places (`Turn::admitted`). The exploration finds
//!   that nothing ends a cohort while answers keep arriving: the other
//!   class can wait for ever;
//! - `select_corrected`: the same, a cohort draining once one of its
//!   flights finished while the other class waits (`Turn::on_admit`,
//!   `Turn::on_finish`);
//! - `plan`: the cohort formed as a set at the empty boundary, nothing
//!   joining it while the other class has an eligible operation waiting
//!   (`Turn::on_first`, `Turn::on_unplanned_first`, `Turn::on_empty`).
//!   The one meant for the runtime.
//!
//! Lifecycle operations (session opens, closes, Will ends, detaches and
//! expiries) wait for a place in the lifecycle, of limited size, some of
//! them for an empty lifecycle. They wait in two classes, each in
//! ascending key order:
//!
//! - interactive: somebody waits for the operation (a CONNECT, the third
//!   parties of a Will, a reconnect behind the close of its predecessor):
//!   opens and settled close, Will end and detach intents, by the arrival
//!   key of their CONNECT or intent;
//! - background: nobody waits (due session expiries), by due sequence.
//!
//! A cohort is the period from an admission onto an empty lifecycle to the
//! moment the lifecycle is empty again. Its first admission chooses which
//! class leads it (`Turn::cohort_bg`); `Turn::bg_next` says whether the
//! background leads the next one. Without that bit no choice can serve
//! both classes: a choice that only reads the waiting set and the live set
//! must prefer the interactive class on an idle lifecycle, and then
//! prefers it for ever.
//!
//! Nothing else is kept: an operation that cannot be admitted stays where
//! its key puts it, and a held choice changes nothing. The caller admits
//! what the function returns at every opportunity (an arrival, an answer,
//! a change of an external condition), applies the writes of the bits,
//! and clears `Turn::bg_next` once the background class is empty
//! (`Turn::background_emptied`).
//!
//! `plan` is the runtime's: `waiting::LifecycleQueue` walks the same
//! rules over its real containers, and every test build recomputes each
//! of its decisions with `plan` (`LifecycleQueue::check_decision`).

/// The class of a waiting operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Class {
    Interactive,
    Background,
}

/// What the choice reads of a waiting operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct Entry<C, S, K> {
    /// Its place in its class: arrival key, or due sequence.
    pub(super) key: u64,
    /// A session open, of any form.
    pub(super) opens: bool,
    /// A live takeover, a destructive clean start or an expired
    /// replacement: it runs alone.
    pub(super) exclusive: bool,
    /// A fresh open: it needs a place among the sessions.
    pub(super) creates_session: bool,
    /// It may leave a fenced end.
    pub(super) may_fence: bool,
    pub(super) client: C,
    /// The stored session it acts on, if any.
    pub(super) session: Option<S>,
    /// Its connection; `None` for an expiry, which has none.
    pub(super) connection: Option<K>,
}

/// What the choice reads of a live lifecycle flight.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct Flight<C, S, K> {
    pub(super) opens: bool,
    pub(super) exclusive: bool,
    pub(super) creates_session: bool,
    pub(super) may_fence: bool,
    pub(super) client: C,
    pub(super) session: Option<S>,
    /// `None` for an expiry: a live expiry shares no connection.
    pub(super) connection: Option<K>,
}

impl<C: Copy, S: Copy, K: Copy> Entry<C, S, K> {
    /// The flight this operation becomes once admitted.
    pub(super) fn flight(&self) -> Flight<C, S, K> {
        Flight {
            opens: self.opens,
            exclusive: self.exclusive,
            creates_session: self.creates_session,
            may_fence: self.may_fence,
            client: self.client,
            session: self.session,
            connection: self.connection,
        }
    }
}

/// The live lifecycle: its flights, its fenced ends (by the session each
/// guards, if any), and whether its flights are already with the writer.
#[derive(Clone, Copy, Debug)]
pub(super) struct Live<'a, C, S, K> {
    pub(super) flights: &'a [Flight<C, S, K>],
    pub(super) fenced: &'a [Option<S>],
    /// Some live flight was dispatched to the writer: one that joins now
    /// starts a second write behind it.
    pub(super) in_writer: bool,
}

/// The conditions outside the two classes and the live set.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct External {
    /// A deferred PUBLISH, SUBSCRIBE or UNSUBSCRIBE waits for the
    /// lifecycle to empty.
    pub(super) route_deferred: bool,
    /// A CONNECT waits for its own Will, still stored.
    pub(super) will_connect_waits: bool,
    /// The owed read of the Will inventory could start.
    pub(super) will_read_startable: bool,
    /// A deferred route packet can be retried now (read by the corrected
    /// rules only: it goes before a new lifecycle operation).
    pub(super) route_retry_ready: bool,
    /// The persistence admits another command.
    pub(super) persist_room: bool,
    /// The set-forming rules: operations that fit in the persistence and
    /// the outbox (the lesser of the two).
    pub(super) room: usize,
    /// The set-forming rules: operations that leave a receipt for one that
    /// does not open after them, and for an open. Opens have a part of the
    /// receipts of their own, and never the last: either may be left with
    /// none. An operation that finds none is not eligible: it waits for a
    /// receipt, and those of the other kind go past it.
    pub(super) control_receipts: usize,
    pub(super) open_receipts: usize,
    /// Sessions that can still be created: the session capacity less the
    /// sessions held.
    pub(super) fresh_room: usize,
}

impl External {
    /// Whether an operation that opens, or one that does not, finds a
    /// receipt behind `taken` others of its set.
    pub(super) fn receipt(&self, opens: bool, taken: usize) -> bool {
        taken
            < if opens {
                self.open_receipts
            } else {
                self.control_receipts
            }
    }

    /// Whether no lifecycle operation can be admitted, whatever it is.
    pub(super) fn full(&self) -> bool {
        !self.persist_room || self.room == 0 || !(self.receipt(false, 0) || self.receipt(true, 0))
    }
}

/// The sizes of the lifecycle: its places, and those of them kept for
/// opens. The fenced ends have the same bound as the places.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct Limits {
    pub(super) places: usize,
    pub(super) open_reserve: usize,
}

/// The kept history between cohorts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(super) struct Turn {
    /// The background leads the next cohort.
    pub(super) bg_next: bool,
    /// The background leads the live cohort (read only while the
    /// lifecycle is not empty).
    pub(super) cohort_bg: bool,
    /// The corrected rules: a flight of the live cohort has finished, so
    /// that the cohort drains while the other class waits.
    pub(super) cohort_draining: bool,
}

impl Turn {
    /// The bits after an admission of an operation of `class`, onto an
    /// empty lifecycle when `was_empty`, leaving the background class
    /// waiting when `background_waits`. Only an admission onto an empty
    /// lifecycle starts a cohort; any other admission changes nothing,
    /// except that an empty background owes nothing.
    #[must_use]
    pub(super) fn admitted(self, class: Class, was_empty: bool, background_waits: bool) -> Self {
        let turn = if was_empty {
            let cohort_bg = class == Class::Background;
            Self {
                bg_next: !cohort_bg && background_waits,
                cohort_bg,
                cohort_draining: false,
            }
        } else {
            self
        };
        if background_waits {
            turn
        } else {
            turn.background_emptied()
        }
    }

    /// The corrected rules: the bits after an operation of `class` joined
    /// the live set, empty before when `was_empty`, through `select` when
    /// `from_select` (otherwise a fenced end issued again).
    #[must_use]
    pub(super) fn on_admit(self, class: Class, was_empty: bool, from_select: bool) -> Self {
        if !was_empty {
            return self;
        }
        let bg = class == Class::Background;
        Self {
            cohort_bg: bg,
            cohort_draining: !from_select && bg != self.bg_next,
            ..self
        }
    }

    /// The corrected rules: the bits after a flight left the live set
    /// (answered, refused, fenced, or replaced by its follow-up),
    /// `live_after` flights remaining, the background class waiting when
    /// `background_waits`.
    #[must_use]
    pub(super) fn on_finish(self, live_after: usize, background_waits: bool) -> Self {
        if live_after == 0 {
            Self {
                bg_next: !self.cohort_bg && background_waits,
                cohort_draining: false,
                ..self
            }
        } else {
            Self {
                cohort_draining: true,
                ..self
            }
        }
    }

    /// The set-forming rules: the bits after `plan` took the live set from
    /// empty to one, the first operation of `class`.
    #[must_use]
    pub(super) fn on_first(self, class: Class) -> Self {
        Self {
            cohort_bg: class == Class::Background,
            ..self
        }
    }

    /// The set-forming rules: the bits after an operation joined the empty
    /// live set without `plan` (a fenced end issued again): the cohort is
    /// labelled with the class that does not lead next, so that the class
    /// that does closes it, and the turn is kept.
    #[must_use]
    pub(super) fn on_unplanned_first(self, background_waits: bool) -> Self {
        Self {
            cohort_bg: !(self.bg_next && background_waits),
            ..self
        }
    }

    /// The set-forming rules: the bits after the live set went from one to
    /// empty, the background class waiting when `background_waits`.
    #[must_use]
    pub(super) fn on_empty(self, background_waits: bool) -> Self {
        Self {
            bg_next: !self.cohort_bg && background_waits,
            ..self
        }
    }

    /// The bits once the background class is empty (its last operation
    /// admitted, cancelled or dropped): nothing is owed to it.
    #[must_use]
    pub(super) fn background_emptied(self) -> Self {
        Self {
            bg_next: false,
            ..self
        }
    }
}

/// The choice.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Decision {
    /// Admit the operation of this class and key.
    Admit(Class, u64),
    /// Admit nothing until the lifecycle drains or an external condition
    /// changes, although something waits.
    Hold,
    /// Nothing waits that could be admitted now.
    Nothing,
}

impl<C: PartialEq, S: PartialEq + Copy, K: PartialEq + Copy> Live<'_, C, S, K> {
    fn is_empty(&self) -> bool {
        self.flights.is_empty()
    }
    fn fenced_full(&self, limits: Limits) -> bool {
        self.fenced.len() >= limits.places
    }
    fn non_opens(&self) -> usize {
        self.flights.iter().filter(|f| !f.opens).count()
    }
    /// Whether the operation cannot be admitted until something other than
    /// the drain of the lifecycle happens: a live flight shares its client
    /// or session, its session has a fenced end, or, for an open, a close
    /// of its session waits ahead of it.
    fn eligible(&self, op: &Entry<C, S, K>, interactive: &[Entry<C, S, K>]) -> bool {
        let shares = self
            .flights
            .iter()
            .any(|f| f.client == op.client || (op.session.is_some() && f.session == op.session));
        let fenced = op.session.is_some() && self.fenced.contains(&op.session);
        let close_ahead = op.opens
            && op.session.is_some()
            && interactive
                .iter()
                .take_while(|e| e.key < op.key)
                .any(|e| !e.opens && e.session == op.session);
        !(shares || fenced || close_ahead)
    }
    /// Whether the operation, eligible, can join only an empty lifecycle:
    /// it is exclusive, a fresh open with no session place beside the
    /// fresh opens in flight, or one that may leave a fenced end with no
    /// room beside the live flights that may.
    fn needs_empty(&self, op: &Entry<C, S, K>, ext: &External, limits: Limits) -> bool {
        let fresh = self.flights.iter().filter(|f| f.creates_session).count();
        let fencing = self.flights.iter().filter(|f| f.may_fence).count();
        op.exclusive
            || (op.creates_session && fresh >= ext.fresh_room)
            || (op.may_fence && self.fenced.len() + fencing >= limits.places)
    }
}

/// The next lifecycle operation to admit. `interactive` and `background`
/// are in ascending key order.
pub(super) fn select<C: PartialEq, S: PartialEq + Copy, K: PartialEq + Copy>(
    interactive: &[Entry<C, S, K>],
    background: &[Entry<C, S, K>],
    turn: Turn,
    live: &Live<'_, C, S, K>,
    ext: &External,
    limits: Limits,
) -> Decision {
    choose(interactive, background, turn, live, ext, limits, false).0
}

/// `select`, with the operation a hold is for, if one is: the first
/// eligible one that needs an empty lifecycle. As written, an end that
/// finds the end places full ends the scan of its class;
/// `pass_interactive_ends` passes it instead in the interactive class, so
/// that an open behind it may take a place kept for opens.
fn choose<C: PartialEq, S: PartialEq + Copy, K: PartialEq + Copy>(
    interactive: &[Entry<C, S, K>],
    background: &[Entry<C, S, K>],
    turn: Turn,
    live: &Live<'_, C, S, K>,
    ext: &External,
    limits: Limits,
    pass_interactive_ends: bool,
) -> (Decision, Option<(Class, u64)>) {
    if interactive.is_empty() && background.is_empty() {
        return (Decision::Nothing, None);
    }
    let empty = live.is_empty();
    if empty && ext.will_connect_waits && ext.will_read_startable {
        return (Decision::Hold, None);
    }
    if !empty && (ext.route_deferred || ext.will_connect_waits) {
        return (Decision::Hold, None);
    }
    if !ext.persist_room || ext.control_receipts == 0 || live.fenced_full(limits) {
        return (Decision::Hold, None);
    }
    if !empty && (live.flights.len() >= limits.places || live.flights.iter().any(|f| f.exclusive)) {
        return (Decision::Hold, None);
    }
    let bg_leads = if empty {
        turn.bg_next && !background.is_empty()
    } else {
        // Flights already with the writer: an interactive operation that
        // needs an empty lifecycle is not made to wait for a second write
        // of the background cohort.
        if live.in_writer && !turn.bg_next {
            let head = interactive.iter().find(|op| live.eligible(op, interactive));
            if let Some(op) = head.filter(|op| live.needs_empty(op, ext, limits)) {
                return (Decision::Hold, Some((Class::Interactive, op.key)));
            }
        }
        turn.cohort_bg
    };
    let order = if bg_leads {
        [
            (Class::Background, background),
            (Class::Interactive, interactive),
        ]
    } else {
        [
            (Class::Interactive, interactive),
            (Class::Background, background),
        ]
    };
    let end_places = limits.places - limits.open_reserve;
    for (class, ops) in order {
        for op in ops {
            if !live.eligible(op, interactive) {
                continue;
            }
            if live.needs_empty(op, ext, limits) {
                return if empty {
                    (Decision::Admit(class, op.key), None)
                } else {
                    (Decision::Hold, Some((class, op.key)))
                };
            }
            if !op.opens && live.non_opens() >= end_places {
                // The end places are full: the next class may still offer
                // an open for the places kept for opens.
                if class == Class::Interactive && pass_interactive_ends {
                    continue;
                }
                break;
            }
            return (Decision::Admit(class, op.key), None);
        }
    }
    (Decision::Nothing, None)
}

/// The next lifecycle operation to admit under the corrected rules: a
/// cohort drains once one of its flights finished while the other class
/// has an eligible operation waiting; an end at full end places is passed
/// for the opens behind it; eligibility looks at the earlier waiting
/// operations of the same client and session; a deferred route packet
/// ready to be retried goes before an idle lifecycle. `interactive` holds
/// the opens and the closes in one ascending key order.
pub(super) fn select_corrected<C: PartialEq, S: PartialEq + Copy, K: PartialEq + Copy>(
    interactive: &[Entry<C, S, K>],
    background: &[Entry<C, S, K>],
    turn: Turn,
    live: &Live<'_, C, S, K>,
    ext: &External,
    limits: Limits,
) -> Decision {
    choose_corrected(interactive, background, turn, live, ext, limits).0
}

impl<C: PartialEq, S: PartialEq + Copy, K: PartialEq + Copy> Live<'_, C, S, K> {
    /// Eligibility under the corrected rules: no live flight shares its
    /// client or session, its session has no fenced end, no earlier
    /// interactive operation shares its client or session and, for a
    /// background operation, no interactive close of its session waits.
    fn eligible_corrected(
        &self,
        op: &Entry<C, S, K>,
        class: Class,
        interactive: &[Entry<C, S, K>],
    ) -> bool {
        let shares = |e: &Entry<C, S, K>| {
            e.client == op.client || (op.session.is_some() && e.session == op.session)
        };
        let live = self
            .flights
            .iter()
            .any(|f| f.client == op.client || (op.session.is_some() && f.session == op.session));
        let fenced = op.session.is_some() && self.fenced.contains(&op.session);
        let earlier = match class {
            Class::Interactive => interactive
                .iter()
                .take_while(|e| e.key < op.key)
                .any(shares),
            Class::Background => interactive
                .iter()
                .any(|e| !e.opens && op.session.is_some() && e.session == op.session),
        };
        !(live || fenced || earlier)
    }
}

fn choose_corrected<C: PartialEq, S: PartialEq + Copy, K: PartialEq + Copy>(
    interactive: &[Entry<C, S, K>],
    background: &[Entry<C, S, K>],
    turn: Turn,
    live: &Live<'_, C, S, K>,
    ext: &External,
    limits: Limits,
) -> (Decision, Option<(Class, u64)>) {
    if interactive.is_empty() && background.is_empty() {
        return (Decision::Nothing, None);
    }
    let empty = live.is_empty();
    if !ext.persist_room || ext.control_receipts == 0 || live.fenced_full(limits) {
        return (Decision::Hold, None);
    }
    if empty && ((ext.will_connect_waits && ext.will_read_startable) || ext.route_retry_ready) {
        return (Decision::Hold, None);
    }
    if !empty
        && (ext.route_deferred
            || ext.will_connect_waits
            || live.flights.len() >= limits.places
            || live.flights.iter().any(|f| f.exclusive))
    {
        return (Decision::Hold, None);
    }
    let class_of = |bg: bool| {
        if bg {
            (Class::Background, background)
        } else {
            (Class::Interactive, interactive)
        }
    };
    if !empty && turn.cohort_draining {
        let (other, ops) = class_of(!turn.cohort_bg);
        if ops
            .iter()
            .any(|op| live.eligible_corrected(op, other, interactive))
        {
            return (Decision::Hold, None);
        }
    }
    let bg_leads = if empty {
        turn.bg_next && !background.is_empty()
    } else {
        turn.cohort_bg
    };
    let ends_full = live.non_opens() >= limits.places - limits.open_reserve;
    for bg in [bg_leads, !bg_leads] {
        let (class, ops) = class_of(bg);
        if bg && ends_full {
            continue;
        }
        for op in ops {
            if (!bg && ends_full && !op.opens) || !live.eligible_corrected(op, class, interactive) {
                continue;
            }
            if live.needs_empty(op, ext, limits) {
                return if empty {
                    (Decision::Admit(class, op.key), None)
                } else {
                    (Decision::Hold, Some((class, op.key)))
                };
            }
            return (Decision::Admit(class, op.key), None);
        }
    }
    (Decision::Nothing, None)
}

/// The set of operations a plan admits, in the order they are stepped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Planned {
    Admit(Vec<(Class, u64)>),
    Hold,
    Nothing,
}

/// The set-forming rules (the final form): the cohort is formed as a set at the empty
/// boundary, every operation of it stepped before one dispatch; while the
/// live set is not empty, nothing joins it if the other class has an
/// eligible operation waiting. `interactive` holds the closes and the
/// opens in one total order (a close before an open of the same key).
pub(super) fn plan<C: PartialEq + Copy, S: PartialEq + Copy, K: PartialEq + Copy>(
    interactive: &[Entry<C, S, K>],
    background: &[Entry<C, S, K>],
    unsettled: &[Entry<C, S, K>],
    turn: Turn,
    live: &Live<'_, C, S, K>,
    ext: &External,
    limits: Limits,
) -> Planned {
    if interactive.is_empty() && background.is_empty() {
        return Planned::Nothing;
    }
    let empty = live.is_empty();
    if ext.full() || live.fenced_full(limits) {
        return Planned::Hold;
    }
    if empty && ((ext.will_connect_waits && ext.will_read_startable) || ext.route_retry_ready) {
        return Planned::Hold;
    }
    let barrier = ext.route_deferred || ext.will_connect_waits;
    if !empty
        && (barrier
            || live.flights.len() >= limits.places
            || live.flights.iter().any(|f| f.exclusive))
    {
        return Planned::Hold;
    }
    let class_of = |bg: bool| {
        if bg {
            (Class::Background, background)
        } else {
            (Class::Interactive, interactive)
        }
    };
    if !empty {
        let (other, ops) = class_of(!turn.cohort_bg);
        if ops.iter().any(|op| {
            ext.receipt(op.opens, 0) && live.eligible_set(op, other, interactive, unsettled)
        }) {
            return Planned::Hold;
        }
    }
    // What fits: never more than the room, never a hold for want of it.
    let cap = (limits.places - live.flights.len()).min(ext.room);
    let bg_leads = if empty {
        turn.bg_next && !background.is_empty()
    } else {
        turn.cohort_bg
    };
    let mut sim: Vec<Flight<C, S, K>> = live.flights.to_vec();
    let mut out: Vec<(Class, u64)> = Vec::new();
    while out.len() < cap {
        let view = Live {
            flights: &sim,
            fenced: live.fenced,
            in_writer: live.in_writer,
        };
        match view.pick_one(
            interactive,
            background,
            unsettled,
            &out,
            bg_leads,
            ext,
            limits,
        ) {
            Decision::Admit(class, key) => {
                let ops = class_of(class == Class::Background).1;
                let op = ops
                    .iter()
                    .find(|o| o.key == key)
                    .expect("picked from its class");
                sim.push(op.flight());
                out.push((class, key));
                if op.exclusive || barrier {
                    break;
                }
            }
            Decision::Hold => {
                return if out.is_empty() {
                    Planned::Hold
                } else {
                    Planned::Admit(out)
                };
            }
            Decision::Nothing => break,
        }
    }
    if out.is_empty() {
        Planned::Nothing
    } else {
        Planned::Admit(out)
    }
}

impl<C: PartialEq, S: PartialEq + Copy, K: PartialEq + Copy> Live<'_, C, S, K> {
    /// Eligibility under the set-forming rules: no live (or picked) flight
    /// shares its client, session or connection, and its session has no
    /// fenced end; for an interactive operation, no earlier one, waiting
    /// or an unsettled close, shares its client, session or connection;
    /// for a background one, no close of its session waits, settled or
    /// not (callers keep such an operation parked out of the classes).
    fn eligible_set(
        &self,
        op: &Entry<C, S, K>,
        class: Class,
        interactive: &[Entry<C, S, K>],
        unsettled: &[Entry<C, S, K>],
    ) -> bool {
        let conflict = |client: &C, session: &Option<S>, connection: &Option<K>| {
            *client == op.client
                || (op.session.is_some() && *session == op.session)
                || (op.connection.is_some() && *connection == op.connection)
        };
        let live = self
            .flights
            .iter()
            .any(|f| conflict(&f.client, &f.session, &f.connection));
        let fenced = op.session.is_some() && self.fenced.contains(&op.session);
        let earlier = match class {
            Class::Interactive => unsettled
                .iter()
                .chain(interactive)
                .any(|e| e.key < op.key && conflict(&e.client, &e.session, &e.connection)),
            Class::Background => unsettled
                .iter()
                .chain(interactive)
                .any(|e| !e.opens && op.session.is_some() && e.session == op.session),
        };
        !(live || fenced || earlier)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the three classes, the picked set and the plan's leader are its whole input"
    )]
    fn pick_one(
        &self,
        interactive: &[Entry<C, S, K>],
        background: &[Entry<C, S, K>],
        unsettled: &[Entry<C, S, K>],
        picked: &[(Class, u64)],
        bg_leads: bool,
        ext: &External,
        limits: Limits,
    ) -> Decision {
        let ends_full = self.non_opens() >= limits.places - limits.open_reserve;
        for bg in [bg_leads, !bg_leads] {
            let (class, ops) = if bg {
                (Class::Background, background)
            } else {
                (Class::Interactive, interactive)
            };
            if bg && ends_full {
                continue;
            }
            for op in ops {
                if picked.contains(&(class, op.key))
                    || (!bg && ends_full && !op.opens)
                    || !ext.receipt(op.opens, picked.len())
                    || !self.eligible_set(op, class, interactive, unsettled)
                {
                    continue;
                }
                if self.needs_empty(op, ext, limits) {
                    return if self.is_empty() {
                        Decision::Admit(class, op.key)
                    } else {
                        Decision::Hold
                    };
                }
                return Decision::Admit(class, op.key);
            }
        }
        Decision::Nothing
    }
}

/// The functions under exploration: the rules above, a reading of them,
/// and deliberately wrong rules of the kept state, each a defect of an
/// earlier mechanism, for the exploration to find.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Variant {
    /// The rules above, as written.
    Specified,
    /// The rules above, an interactive end at full end places passed
    /// instead of ending the scan of its class.
    PassInteractiveEnds,
    /// The turn passes when an operation is offered on an empty lifecycle,
    /// admitted or not.
    FlipOnOffer,
    /// What the background is owed is cleared when no interactive
    /// operation waits.
    DebtClearedWithoutInteractive,
    /// The operation a hold is for is moved behind the others of its
    /// class.
    RotateRefused,
    /// The corrected rules (`select_corrected`, `Turn::on_admit`,
    /// `Turn::on_finish`).
    Corrected,
    /// The set-forming rules (`plan`, `Turn::on_first`, `Turn::on_empty`).
    SetForming,
}

/// One admission opportunity under `variant`: the choice, the kept bits
/// after it, and the operation to move behind the others of its class.
#[cfg(test)]
pub(super) fn offer<C: PartialEq, S: PartialEq + Copy, K: PartialEq + Copy>(
    variant: Variant,
    interactive: &[Entry<C, S, K>],
    background: &[Entry<C, S, K>],
    turn: Turn,
    live: &Live<'_, C, S, K>,
    ext: &External,
    limits: Limits,
) -> (Decision, Turn, Option<(Class, u64)>) {
    let mut turn = turn;
    if background.is_empty() {
        turn = turn.background_emptied();
    }
    if variant == Variant::DebtClearedWithoutInteractive && interactive.is_empty() {
        turn.bg_next = false;
    }
    if variant == Variant::Corrected {
        let (decision, _) = choose_corrected(interactive, background, turn, live, ext, limits);
        let turn = match decision {
            Decision::Admit(class, _) => {
                let left = background.len() - usize::from(class == Class::Background);
                let turn = turn.on_admit(class, live.is_empty(), true);
                if left > 0 {
                    turn
                } else {
                    turn.background_emptied()
                }
            }
            Decision::Hold | Decision::Nothing => turn,
        };
        return (decision, turn, None);
    }
    let pass = variant == Variant::PassInteractiveEnds;
    let (decision, refused) = choose(interactive, background, turn, live, ext, limits, pass);
    if variant == Variant::FlipOnOffer {
        if live.is_empty() {
            let lead = turn.bg_next && !background.is_empty();
            turn = Turn {
                bg_next: !lead && !background.is_empty(),
                cohort_bg: lead,
                cohort_draining: false,
            };
        }
        return (decision, turn, None);
    }
    let turn = match decision {
        Decision::Admit(class, _) => {
            let left = background.len() - usize::from(class == Class::Background);
            turn.admitted(class, live.is_empty(), left > 0)
        }
        Decision::Hold | Decision::Nothing => turn,
    };
    let rotate = if variant == Variant::RotateRefused && decision == Decision::Hold {
        refused
    } else {
        None
    };
    (decision, turn, rotate)
}

/// The kept bits after a flight left the live set, under `variant`: only
/// the corrected rules keep anything for it.
#[cfg(test)]
pub(super) fn finished(
    variant: Variant,
    turn: Turn,
    live_after: usize,
    background_waits: bool,
) -> Turn {
    match variant {
        Variant::Corrected => turn.on_finish(live_after, background_waits),
        Variant::SetForming if live_after == 0 => turn.on_empty(background_waits),
        _ => turn,
    }
}

/// The kept bits after a fenced end of `class` joined the live set without
/// `select`, under `variant`.
#[cfg(test)]
pub(super) fn reissued(
    variant: Variant,
    turn: Turn,
    class: Class,
    was_empty: bool,
    background_waits: bool,
) -> Turn {
    match variant {
        Variant::Corrected => turn.on_admit(class, was_empty, false),
        Variant::SetForming if was_empty => turn.on_unplanned_first(background_waits),
        _ => turn,
    }
}

#[path = "lifecycle_queue/waiting.rs"]
pub(super) mod waiting;

#[cfg(test)]
#[path = "lifecycle_queue/tests.rs"]
mod tests;
