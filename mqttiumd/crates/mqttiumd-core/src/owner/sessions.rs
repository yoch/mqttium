//! Receipted session incarnations; transport loss alone is not business completion.

use super::*;
use crate::contract::receipts::ReceiptClass;
use crate::contract::session::{
    SessionAction, SessionChange, SessionDetachment, SessionEndReason, SessionExpiry, SessionGuard,
    SessionLifecycle,
};
use crate::contract::will;

/// Bounded facts about owner-held state; no transport/cache authority is inferred.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SessionStatus {
    pub sessions: usize,
    pub bindings: usize,
    pub retired_flights: usize,
    pub inbound: usize,
    /// Durable delivery metadata plus volatile delivery permissions.
    pub outgoing: usize,
    pub closed_generations: usize,
    pub lifecycle_pending: bool,
}

/// The session commands under way at once, and the ends that a refused
/// attempt left to be issued again. A place is given back with the answer of
/// the store: they serve the commit under way and the one that forms behind
/// it, sixteen commands for each.
pub const MAX_CONCURRENT_SESSION_OPENS: usize = 32;

/// Places of the live lifecycle flights kept for session opens (ADR 0069):
/// detachments, closes, Will ends and expiries take at most
/// `MAX_CONCURRENT_SESSION_OPENS - LIFECYCLE_OPEN_RESERVE` of them, so that
/// a mass expiry leaves an unrelated CONNECT a place in its next group.
pub const LIFECYCLE_OPEN_RESERVE: usize = 8;

/// Prompt resolutions of session opens that may be unanswered at a time
/// (ADR 0071). A failed group of opens would otherwise ask the store for as
/// many resolutions at once, each a write transaction of its own on a
/// medium that is failing. An open whose prompt resolution finds them all
/// unanswered keeps its permission and tries again after the open
/// resolution delay: in a transient failure every open of the group still
/// gets its answer, a few at a time. While no place frees, the retries
/// emit no resolution: one deadline per waiting open per open delay, and at
/// most [`MAX_CONCURRENT_SESSION_OPENS`] opens wait. A prompt resolution
/// left unanswered frees its place at the next deadline of its open, after
/// the full resolution delay.
pub const PROMPT_OPEN_RESOLUTIONS: usize = 4;

/// The adapter's room for the answers of lifecycle resolutions
/// (`ResolveAndFence`), as it stands before a step
/// (`Owner::set_resolution_room`). The adapter reserves the room of an
/// answer when it accepts the resolution and returns it once the answer is
/// disposed of; a resolution it cannot admit waits in the box, and with it
/// everything behind it that waits for the store. So a resolution is
/// emitted only when the room left, less the resolutions already waiting in
/// the box, admits it: a deadline that finds none is handed back and taken
/// up again once an answer is disposed of; an undecided answer that finds
/// none keeps the open's prompt permission, as when its places are all
/// taken.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ResolutionRoom {
    /// The answers the adapter can admit now.
    pub free: usize,
    /// The answers one operation may hold at once.
    pub per_operation: usize,
    /// The operation of each answer admitted and not yet disposed of.
    pub held: [Option<OperationId>; PROMPT_OPEN_RESOLUTIONS],
}

impl ResolutionRoom {
    /// No bound: an adapter that says nothing admits every resolution.
    pub const UNBOUNDED: Self = Self {
        free: usize::MAX,
        per_operation: usize::MAX,
        held: [None; PROMPT_OPEN_RESOLUTIONS],
    };
}

/// A deadline whose resolution finds no room for its answer: it waits for
/// an answer to be disposed of.
pub(super) fn no_resolution_room() -> Stop {
    Stop::Need(CapacityNeed {
        resource: Resource::ResultSlots,
        amount: 1,
        wake: WakeCondition::ResourceReleased,
    })
}

/// The adapter's room for the `Persist`s of lifecycle operations, as it
/// stands before a step (`Owner::set_persist_room`). The adapter
/// takes the room of a `Persist`'s answer when it accepts the `Persist`
/// and returns it once the answer is disposed of; a `Persist` it cannot
/// admit waits in the box, and with it every control and effect the box
/// holds behind it, among which the session changes whose answers would
/// return that room. So a lifecycle `Persist` is emitted only when
/// the room left, less those already waiting in the box, admits it: a
/// step that finds none is handed back and taken up again once an answer
/// of a lifecycle operation is disposed of. The room the adapter
/// gives for the step that disposes of a `Persist`'s answer includes that
/// answer's own: a follow-up of the answer (the close of an open whose
/// connection ended, or of the session a refused takeover left) reuses it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct PersistRoom {
    /// The `Persist`s the adapter can admit after the step.
    pub free: usize,
}

impl PersistRoom {
    /// No bound: an adapter that says nothing admits every `Persist`.
    pub const UNBOUNDED: Self = Self { free: usize::MAX };
}

/// A lifecycle operation as the adapter's choice of what to admit reads
/// it (`Owner::lifecycle_profile`): the identities by which it collides
/// with a live flight, and what it needs of the live flights.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct LifecycleProfile {
    pub client_id: SharedBytes,
    /// The stored session it acts on, if any.
    pub session: Option<SessionId>,
    /// Its connection; `None` for an expiry.
    pub connection: Option<ConnectionGeneration>,
    /// A session open, of any form.
    pub opens: bool,
    /// A fresh open: it needs a place among the sessions.
    pub creates_session: bool,
    /// It may leave a fenced end.
    pub may_fence: bool,
    /// It ends a session that has subscriptions. While a subscription change
    /// has no last answer, or while a packet that names the routes waits and
    /// another such operation is live, it does not start.
    pub mutates_routes: bool,
}

/// What nothing joins, or not all, of a live lifecycle
/// (`Owner::set_lifecycle_barrier`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum LifecycleBarrier {
    /// Any operation may join.
    #[default]
    Down,
    /// Those that change the routes do not join one another.
    RouteChanges,
    /// None joins.
    Raised,
}

/// What bounds the lifecycle operations admitted before a dispatch
/// (`Owner::lifecycle_room`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct LifecycleRoom {
    /// Lifecycle `Persist`s the room admits beside those in the box.
    pub persist: usize,
    /// Receipts free for the lifecycle operations that do not open.
    pub control_receipts: usize,
    /// Receipts free for the opens, which have a part of their own and
    /// none of the last of the window.
    pub open_receipts: usize,
    /// Sessions that can still be created.
    pub fresh_sessions: usize,
    /// The subscription changes in flight, which hold the operations that
    /// change the routes.
    pub changes: super::ChangesInFlight,
}

/// A step whose lifecycle `Persist` finds no room for its answer:
/// it waits for an answer to be disposed of.
pub(super) fn no_persist_room() -> Stop {
    no_resolution_room()
}

/// The adapter's room for the answers its business lane keeps, as it
/// stands before a step (`Owner::set_reply_room`): the answers of business
/// `Persist`s and resolutions, and the pages of Will reads. The adapter
/// charges an answer's room from the effect's acceptance to the answer's
/// disposition; an effect it cannot admit waits in the box, and with it
/// everything behind it that waits for the store. So such an effect is
/// emitted only when the room left, less those already waiting in the box or
/// drafted in this step, admits it: a step that finds none is handed back and
/// taken up again once a business answer is disposed of. The step that
/// disposes of an answer finds that answer's room among the free: a follow-up
/// of the answer reuses it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ReplyRoom {
    /// The business answers the adapter can admit before the step.
    pub free: usize,
}

impl ReplyRoom {
    /// No bound: an adapter that says nothing admits every answer.
    pub const UNBOUNDED: Self = Self { free: usize::MAX };
}

/// A step whose business `Persist`, resolution or Will read finds no room
/// for its answer: it waits for a business answer to be disposed of.
pub(super) fn no_reply_room() -> Stop {
    no_resolution_room()
}

/// The one prompt resolution a session open may have (ADR 0071): either
/// its first deadline, which falls after the open resolution delay, or an
/// undecided answer, whichever comes first, spends it when a place among
/// the [`PROMPT_OPEN_RESOLUTIONS`] is free; otherwise the open keeps it and
/// tries again at its next deadline, after the open resolution delay.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Prompt {
    /// Not an open: every resolution waits the resolution delay.
    Never,
    /// An open whose prompt resolution is still to come: no trigger
    /// reached it yet, or none found a free place.
    Allowed,
    /// The prompt `ResolveAndFence`, still unanswered: it counts against
    /// [`PROMPT_OPEN_RESOLUTIONS`].
    Probing(EffectId),
    /// Spent: every further resolution waits the resolution delay.
    Spent,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct Flight {
    pub(super) command: SessionLifecycle,
    pub(super) client_id: SharedBytes,
    pub(super) connection: ConnectionGeneration,
    pub(super) connection_closed: bool,
    pub(super) creates_session: bool,
    /// An end, or an open whose close follow-up joins without a new
    /// admission: it may leave a fenced end, counted against the bound of
    /// the fenced ends from its admission.
    pub(super) may_fence: bool,
    /// The session that the store ends with it, if any.
    pub(super) ends: Option<SessionId>,
    /// That session has subscriptions: the routes change with it.
    pub(super) mutates_routes: bool,
    /// Its command stays in the box (`Owner::command_waits`).
    pub(super) held: bool,
    /// The route revision the owner held when the operation was
    /// submitted: the revision its answer carries is at least this one,
    /// whatever answers of its group were applied before it.
    pub(super) submitted_revision: Option<Revision>,
    pub(super) prompt: Prompt,
    pub(super) in_flight: InFlight,
}

/// A lifecycle operation asking to join the live flights (ADR 0069).
#[derive(Clone, Copy)]
struct Joining<'a> {
    client_id: &'a SharedBytes,
    /// The stored session it acts on.
    session: Option<SessionId>,
    /// Its connection; `None` for a transportless expiry, whose
    /// placeholder generation is no connection.
    connection: Option<ConnectionGeneration>,
    creates_session: bool,
    /// It may leave a fenced end.
    may_fence: bool,
    mutates_routes: bool,
    /// A session open, of any form.
    opens: bool,
}

impl<'a> Joining<'a> {
    /// An end (a detachment, a close, a Will end or an expiry) of
    /// `session`, held by `client_id`.
    fn end(
        client_id: &'a SharedBytes,
        session: SessionId,
        connection: Option<ConnectionGeneration>,
        mutates_routes: bool,
    ) -> Self {
        Self {
            client_id,
            session: Some(session),
            connection,
            creates_session: false,
            may_fence: true,
            mutates_routes,
            opens: false,
        }
    }
}

impl Flight {
    /// Whether the flight is a session open (any of its forms).
    fn opens(&self) -> bool {
        self.command.action.opens()
    }
}

/// A session end whose operation its resolution fenced: certain never to
/// execute, while the end itself is still owed. The owner keeps the exact
/// action (its guard, Will disposition, expiry and observation time) and
/// issues it again under a fresh operation at `deadline`, one resolution
/// delay later: the medium that left the first answer undecided may still
/// be failing. A session whose end is kept here admits no other lifecycle
/// command until that end is decided.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct FencedEnd {
    pub(super) action: SessionAction,
    pub(super) client_id: SharedBytes,
    pub(super) connection: ConnectionGeneration,
    pub(super) deadline: DeadlineToken,
}

impl FencedEnd {
    fn guard(&self) -> Option<SessionGuard> {
        match &self.action {
            SessionAction::Close { guard, .. }
            | SessionAction::Detach { guard, .. }
            | SessionAction::Expire { guard, .. }
            | SessionAction::EndWill { guard, .. } => Some(*guard),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub(super) enum Change {
    Submit(Flight),
    /// The command stays open. Each `Some` replaces what the flight holds:
    /// the deadline armed for it, a resolution whose answer it now takes,
    /// the state of its prompt resolution.
    Await {
        operation: OperationId,
        phase: CommandPhase,
        deadline: Option<DeadlineToken>,
        resolution: Option<EffectId>,
        prompt: Option<Prompt>,
    },
    TransportClosed(OperationId),
    Applied {
        operation: OperationId,
        finished: Finished,
        change: SessionChange,
        followup: Option<Flight>,
    },
    Refused {
        operation: OperationId,
        finished: Finished,
        followup: Option<Flight>,
    },
    /// The end's operation was fenced: the end is kept to be issued again.
    Fenced {
        operation: OperationId,
        finished: Finished,
        end: FencedEnd,
    },
    /// The fenced end of `deadline` leaves its place: issued again as
    /// `flight`, or no longer owed.
    Reissued {
        deadline: DeadlineToken,
        flight: Option<Flight>,
    },
}

fn changed(change: Change) -> super::Change {
    super::Change::Session(alloc::boxed::Box::new(change))
}
fn waiting() -> Stop {
    Stop::Need(CapacityNeed {
        resource: Resource::ResultSlots,
        amount: 1,
        wake: WakeCondition::ResultDelivered,
    })
}

impl Owner {
    /// Whether a resolution of `operation`, a lifecycle operation, finds
    /// room for its answer beside the resolutions of live lifecycle
    /// operations already waiting in the box (`ResolutionRoom`).
    pub(super) fn resolution_admitted(&self, operation: OperationId) -> bool {
        let room = &self.resolution_room;
        if room.free == usize::MAX {
            return true;
        }
        if room.free == 0 {
            return false;
        }
        let (mut waiting, mut own) = (0usize, 0usize);
        for effect in self.outbox.pending() {
            if let Effect::ResolveAndFence { operation: waits } = effect.effect()
                && self
                    .lifecycle
                    .iter()
                    .any(|f| f.in_flight.operation == *waits)
            {
                waiting += 1;
                own += usize::from(*waits == operation);
            }
        }
        let held = room
            .held
            .iter()
            .filter(|held| **held == Some(operation))
            .count();
        waiting < room.free && held + own < room.per_operation
    }
    /// Whether a business `Persist`, a resolution or a Will read finds room
    /// for its answer beside those already waiting in the box or drafted in
    /// this step (`ReplyRoom`). Two reads and a comparison while the room
    /// exceeds what a transition can draft: it is on the path of every
    /// QoS 1 and 2 publication and delivery.
    ///
    /// Near the bound the effects drafted in this step are counted (three
    /// at most), and the box counts every resolution with the business
    /// answers: when that count refuses, those the business lane does not
    /// keep are left out (`unkept_resolutions_waiting`, a walk of the box).
    #[inline(always)]
    pub(super) fn reply_admitted(&self, draft: &Draft) -> bool {
        let free = self.reply_room.free;
        let waiting = self.outbox.business_replies();
        free == usize::MAX
            || waiting + super::MAX_TRANSITION_EFFECTS < free
            || self.reply_admitted_near_bound(waiting, draft)
    }

    /// `reply_admitted` near the bound: the effects drafted in this step
    /// counted, the resolutions the business lane does not keep left out.
    #[cold]
    fn reply_admitted_near_bound(&self, waiting: usize, draft: &Draft) -> bool {
        let free = self.reply_room.free;
        let drafted = draft
            .effects
            .items
            .iter()
            .take(draft.effects.count)
            .flatten()
            .filter(|effect| match effect.effect() {
                Effect::Persist { command } => {
                    !matches!(command.recipe.get(), Recipe::SessionLifecycle(_))
                }
                Effect::LoadWills { .. } | Effect::ResolveAndFence { .. } => true,
                _ => false,
            })
            .count();
        let waiting = waiting + drafted;
        waiting < free
            || (self.outbox.resolutions() != 0
                && waiting - self.unkept_resolutions_waiting() < free)
    }

    /// The resolutions waiting in the box whose answer the adapter's
    /// business lane does not keep: those of live lifecycle operations,
    /// answered on its control lane, and those of finished operations,
    /// which it drops.
    #[cold]
    fn unkept_resolutions_waiting(&self) -> usize {
        self.outbox
            .pending()
            .filter(|effect| {
                matches!(effect.effect(), Effect::ResolveAndFence { operation }
                    if self
                        .lifecycle
                        .iter()
                        .any(|f| f.in_flight.operation == *operation)
                        || self.is_finished_operation(*operation))
            })
            .count()
    }

    /// The effects waiting in the box whose answer the adapter's business
    /// lane keeps (`ReplyRoom`): business `Persist`s, Will reads and
    /// resolutions of business operations. Walks the box when it holds a
    /// resolution: for checks.
    #[must_use]
    pub fn waiting_business_replies(&self) -> usize {
        let waiting = self.outbox.business_replies();
        if self.outbox.resolutions() == 0 {
            waiting
        } else {
            waiting - self.unkept_resolutions_waiting()
        }
    }
    /// Whether a lifecycle `Persist` finds room for its answer beside
    /// those already waiting in the box or drafted in this step
    /// (`PersistRoom`).
    pub(super) fn persist_admitted(&self, draft: &Draft) -> bool {
        let free = self.persist_room.free;
        if free == usize::MAX {
            return true;
        }
        let drafted = draft
            .effects
            .items
            .iter()
            .take(draft.effects.count)
            .flatten()
            .filter(|effect| {
                matches!(
                    effect.effect(),
                    Effect::Persist { command }
                        if matches!(command.recipe.get(), Recipe::SessionLifecycle(_))
                )
            })
            .count();
        self.outbox.control_persists() + drafted < free
    }
    pub(super) fn session_metadata_valid(
        &self,
        expiry: SessionExpiry,
        detached: Option<SessionDetachment>,
    ) -> bool {
        if matches!(expiry, SessionExpiry::After(0 | u32::MAX)) {
            return false;
        }
        detached.is_none_or(|d| {
            d.operation.incarnation() == self.incarnation
                && d.operation.epoch().get() > 0
                && d.operation.epoch() <= self.epoch
                && d.valid_for(expiry)
        })
    }
    /// The owner of each session open in flight: the session it commits
    /// is held, and listed by `session_owners`, only once its answer is
    /// applied (`Open` and `OpenAt` open one of the anonymous principal).
    pub fn opening_owners(&self) -> impl Iterator<Item = Option<&SharedBytes>> + '_ {
        self.lifecycle
            .iter()
            .filter_map(|f| match &f.command.action {
                SessionAction::OpenWillAt { owner, .. } => Some(owner.as_ref()),
                SessionAction::Open { .. } | SessionAction::OpenAt { .. } => Some(None),
                _ => None,
            })
    }
    /// Whether a lifecycle operation of the incarnation `guard` names is
    /// in flight: a close, detach, expiry or Will end the store has not
    /// answered, or an end kept fenced to be issued again. A policy reload
    /// queues no revocation behind it; a refused operation leaves the
    /// lifecycle, and the session may be revoked again. Matched by the
    /// incarnation, fenced ends included: an operation of an earlier one
    /// holds nothing back. Reads the flights, not the sessions.
    #[must_use]
    pub fn session_operation_in_flight(&self, guard: SessionGuard) -> bool {
        self.lifecycle.iter().any(|f| {
            matches!(
                &f.command.action,
                SessionAction::Close { guard: g, .. }
                    | SessionAction::Detach { guard: g, .. }
                    | SessionAction::Expire { guard: g, .. }
                    | SessionAction::EndWill { guard: g, .. }
                    if *g == guard
            )
        }) || self
            .fenced_ends
            .iter()
            .any(|end| end.guard() == Some(guard))
    }
    /// An accepted opening request, including a transport already closed.
    /// This is an observation for bounded adapter follow-up, not a session grant.
    #[must_use]
    pub fn opening_connection(&self) -> Option<ConnectionGeneration> {
        self.lifecycle.iter().find_map(|f| {
            matches!(
                f.command.action,
                SessionAction::Open { .. }
                    | SessionAction::OpenAt { .. }
                    | SessionAction::OpenWillAt { .. }
            )
            .then_some(f.connection)
        })
    }
    /// Whether an operation on the stored session `session` has no answer
    /// yet: its revision may have changed, or its connection be about to.
    pub(super) fn session_is_changing(&self, session: SessionId) -> bool {
        (self.lifecycle.iter()).any(|f| Self::target_session(&f.command.action) == Some(session))
    }
    /// Whether the store may have ended `session` before this owner knows it:
    /// an operation on it has no answer yet.
    pub(super) fn session_may_have_ended(&self, session: SessionId) -> bool {
        if self.lifecycle_enabled {
            self.session_is_changing(session)
        } else {
            self.connection_of(session).is_none()
        }
    }
    #[must_use]
    pub fn lifecycle_dispatch(&self) -> Option<(OperationId, DeadlineToken)> {
        self.lifecycle
            .first()
            .and_then(|f| Some((f.in_flight.operation, f.in_flight.deadline()?)))
    }
    /// Number of currently in-flight session lifecycle operations.
    #[must_use]
    #[inline]
    pub fn lifecycle_count(&self) -> usize {
        self.lifecycle.len()
    }
    /// Copies every live session lifecycle operation ID into `out`.
    pub fn copy_lifecycle_ops(&self, out: &mut alloc::vec::Vec<OperationId>) {
        out.clear();
        for flight in &self.lifecycle {
            out.push(flight.in_flight.operation);
        }
    }
    /// Returns the live session lifecycle operation associated with `connection`, if any.
    #[must_use]
    pub fn lifecycle_op_for_connection(
        &self,
        connection: ConnectionGeneration,
    ) -> Option<OperationId> {
        self.lifecycle
            .iter()
            .find(|f| f.connection == connection)
            .map(|f| f.in_flight.operation)
    }
    /// Observe the first correlated lifecycle request without granting
    /// authority to apply a result or fabricate a retry identity.
    #[must_use]
    pub fn lifecycle_action(&self) -> Option<&SessionAction> {
        self.lifecycle.first().map(|flight| &flight.command.action)
    }
    /// Observe the correlated lifecycle request for a specific operation.
    #[must_use]
    pub fn lifecycle_action_of(&self, operation: OperationId) -> Option<&SessionAction> {
        self.lifecycle
            .iter()
            .find(|f| f.in_flight.operation == operation)
            .map(|flight| &flight.command.action)
    }
    /// The client of the session that the lifecycle command `operation` opens
    /// or ends.
    #[must_use]
    pub fn lifecycle_client_of(&self, operation: OperationId) -> Option<&SharedBytes> {
        self.lifecycle
            .iter()
            .find(|f| f.in_flight.operation == operation)
            .map(|flight| &flight.client_id)
    }
    #[must_use]
    pub fn lifecycle_operation_is_live(&self, operation: OperationId) -> bool {
        self.lifecycle
            .iter()
            .any(|f| f.in_flight.operation == operation)
    }
    #[must_use]
    pub fn lifecycle_deadline_is_live(&self, token: DeadlineToken) -> bool {
        self.lifecycle
            .iter()
            .any(|f| f.in_flight.deadline() == Some(token))
            || self.fenced_ends.iter().any(|end| end.deadline == token)
    }
    /// Whether a fenced end of `session` waits to be issued again.
    fn end_fenced(&self, session: SessionId) -> bool {
        self.fenced_ends
            .iter()
            .any(|end| end.guard().is_some_and(|g| g.session == session))
    }
    /// A new lifecycle command waits while the fenced ends fill their
    /// bound: each command can leave at most one.
    fn fenced_ends_full(&self) -> bool {
        self.fenced_ends.len() >= MAX_CONCURRENT_SESSION_OPENS
    }
    /// Sets the drain barrier of the lifecycle, before a step (ADR 0069). The
    /// adapter raises it for the operations that change the routes while a
    /// PUBLISH, SUBSCRIBE or UNSUBSCRIBE, or the page of a Will, that it
    /// deferred may wait for one of them, unless the step is a member of a
    /// group it chose with that in mind. No other joins the live one then:
    /// it ends, and what waits is admitted before the next.
    pub fn set_lifecycle_barrier(&mut self, barrier: LifecycleBarrier) {
        self.lifecycle_barrier = barrier;
    }
    /// Whether an open that finds the session `known` may leave a fenced end:
    /// its close follow-up joins the live operations without a new admission.
    /// The session it opens may end with its connection, without a Will, or its
    /// refusal closes the session that it takes over or replaces.
    fn open_may_fence(
        known: Option<&Session>,
        clean_start: bool,
        expiry: SessionExpiry,
        now: Option<u64>,
        with_will: bool,
    ) -> bool {
        known.is_some_and(|s| s.connection.is_some() || s.is_replaced(clean_start, now))
            || (!with_will && expiry == SessionExpiry::OnDisconnect)
    }
    /// The stored session an operation acts on, if any.
    fn target_session(action: &SessionAction) -> Option<SessionId> {
        match action {
            SessionAction::Open { expected, .. }
            | SessionAction::OpenAt { expected, .. }
            | SessionAction::OpenWillAt { expected, .. } => expected.map(|g| g.session),
            SessionAction::Close { guard, .. }
            | SessionAction::Detach { guard, .. }
            | SessionAction::Expire { guard, .. }
            | SessionAction::EndWill { guard, .. } => Some(guard.session),
        }
    }
    /// The session that the store ends with `action`: that of an end, of an
    /// expiry or of a revocation, and the one that an open replaces.
    fn session_ended_by(&self, action: &SessionAction) -> Option<SessionId> {
        let replaced = |guard: &SessionGuard, clean_start: bool, now: Option<u64>| {
            self.session_by_id
                .get(&guard.session)
                .and_then(|&idx| self.sessions.as_slice().get(idx))
                .is_none_or(|session| session.is_replaced(clean_start, now))
                .then_some(guard.session)
        };
        match action {
            SessionAction::Close { guard, .. }
            | SessionAction::Expire { guard, .. }
            | SessionAction::EndWill {
                guard,
                expiry: SessionExpiry::OnDisconnect,
                ..
            } => Some(guard.session),
            SessionAction::Open {
                expected: Some(guard),
                clean_start,
                ..
            } => replaced(guard, *clean_start, None),
            SessionAction::OpenAt {
                expected: Some(guard),
                clean_start,
                now,
                ..
            }
            | SessionAction::OpenWillAt {
                expected: Some(guard),
                clean_start,
                now,
                ..
            } => replaced(guard, *clean_start, Some(*now)),
            SessionAction::Open { expected: None, .. }
            | SessionAction::OpenAt { expected: None, .. }
            | SessionAction::OpenWillAt { expected: None, .. }
            | SessionAction::Detach { .. }
            | SessionAction::EndWill { .. } => None,
        }
    }
    /// The session that an open of `client_id` at `now` would resume.
    #[must_use]
    pub fn resumed_by(
        &self,
        client_id: &SharedBytes,
        clean_start: bool,
        now: u64,
    ) -> Option<SessionId> {
        let index = *self.session_by_client.get(client_id)?;
        let known = self.sessions.as_slice().get(index)?;
        (!known.is_replaced(clean_start, Some(now))).then_some(known.id)
    }
    /// Whether an open that finds the session `known` ends it, and it has
    /// subscriptions.
    fn replaces_routes(
        &self,
        known: Option<&Session>,
        clean_start: bool,
        now: Option<u64>,
    ) -> bool {
        known.is_some_and(|s| s.is_replaced(clean_start, now) && self.has_routes(s.id))
    }
    /// Whether the routes change when `session` ends: it has subscriptions, or
    /// a change of them has no last answer.
    fn has_routes(&self, session: SessionId) -> bool {
        self.pubsub.changes.of(session).is_some() || self.route_of(session).is_some()
    }
    /// Whether the command of `flight` stays in the box. A message names the
    /// session of its publisher and those of its receivers. It must be with
    /// the store before one of them ends: so an end waits for the first
    /// answer to the messages of its own client, and to all of them if the
    /// session has subscriptions. A deadline that passes is no answer.
    fn command_waits(&self, flight: &Flight) -> bool {
        if flight.mutates_routes {
            return self.has_pending_route_admissions();
        }
        (flight.ends).is_some_and(|session| self.messages_unanswered(session))
    }
    /// Whether a command that has left the box ends `session`, and has no last
    /// answer: the store may have ended the session already.
    pub(super) fn is_ending(&self, session: SessionId) -> bool {
        (self.lifecycle.iter()).any(|flight| flight.ends == Some(session) && !flight.held)
    }
    /// The commands that wait no longer may leave the box.
    pub(super) fn release_held_commands(&mut self) {
        for at in 0..self.lifecycle.len() {
            let flight = &self.lifecycle[at];
            if flight.held && !self.command_waits(flight) {
                self.lifecycle[at].held = false;
            }
        }
    }
    /// Whether an operation of `client_id`, on `session` and `connection`
    /// (`None` for a transportless expiry, whose placeholder generation is
    /// no connection), may join the live lifecycle flights (ADR 0069): any
    /// operation joins an idle lifecycle. Otherwise a place is left, no live
    /// flight shares its client, session or connection, and a fresh open fits
    /// the sessions held plus the fresh opens in flight, an uncommitted expiry
    /// or close freeing nothing. An operation other than an open finds no place among
    /// the [`LIFECYCLE_OPEN_RESERVE`] kept for opens.
    fn lifecycle_joins(&self, joining: Joining<'_>) -> bool {
        if self.lifecycle.is_empty() {
            return true;
        }
        if self.lifecycle.len() >= MAX_CONCURRENT_SESSION_OPENS {
            return false;
        }
        let held = match self.lifecycle_barrier {
            LifecycleBarrier::Down => false,
            LifecycleBarrier::RouteChanges => {
                joining.mutates_routes && self.lifecycle_mutates_routes()
            }
            LifecycleBarrier::Raised => true,
        };
        if held {
            return false;
        }
        // The places kept for opens.
        if !joining.opens
            && self.lifecycle.iter().filter(|f| !f.opens()).count()
                >= MAX_CONCURRENT_SESSION_OPENS - LIFECYCLE_OPEN_RESERVE
        {
            return false;
        }
        if joining.creates_session {
            let pending_fresh = self.lifecycle.iter().filter(|f| f.creates_session).count();
            if self.sessions.len().saturating_add(pending_fresh) >= self.sessions.capacity() {
                return false;
            }
        }
        !self.lifecycle.iter().any(|f| {
            f.client_id == *joining.client_id
                || joining
                    .session
                    .is_some_and(|s| Self::target_session(&f.command.action) == Some(s))
                || joining
                    .connection
                    .is_some_and(|c| !transportless(&f.command.action) && f.connection == c)
        })
    }
    /// [`Self::lifecycle_joins`], and room among the fenced ends: an
    /// operation that may leave one is admitted only while the fenced ends
    /// plus the live operations that may leave one stay below their bound,
    /// so that every live one can be fenced; any other operation only
    /// while the fenced ends are below it.
    fn lifecycle_admits(&self, joining: Joining<'_>) -> bool {
        let fenced_room = if joining.may_fence {
            let pending = self.lifecycle.iter().filter(|f| f.may_fence).count();
            self.fenced_ends.len().saturating_add(pending) < MAX_CONCURRENT_SESSION_OPENS
        } else {
            !self.fenced_ends_full()
        };
        fenced_room && self.lifecycle_joins(joining)
    }
    /// Whether an operation starts now: it joins the live ones
    /// ([`Self::lifecycle_admits`]), and one that changes the routes waits for
    /// the end of the subscription changes in flight.
    fn starts(&self, joining: Joining<'_>, draft: &mut Draft) -> Result<(), Stop> {
        let mutates_routes = joining.mutates_routes;
        if !self.lifecycle_admits(joining) {
            return Err(waiting());
        }
        if mutates_routes {
            self.no_change_in_flight(draft)?;
        }
        Ok(())
    }
    /// What the adapter's choice of the lifecycle operations to admit
    /// reads of a waiting lifecycle input (ADR 0069): the identities and
    /// the needs its step would present to the admission of the live
    /// flights (`lifecycle_admits`), judged now; an open as of `now`.
    /// `None` for an input that is no lifecycle operation, or whose step
    /// would find nothing to act on (an end of a session no longer held):
    /// it joins nothing.
    #[must_use]
    pub fn lifecycle_profile(&self, input: &Input, now: Option<u64>) -> Option<LifecycleProfile> {
        let end = |session, connection: Option<ConnectionGeneration>, ends: bool| {
            let held = self
                .session_by_id
                .get(&session)
                .and_then(|&idx| self.sessions.as_slice().get(idx))?;
            Some(LifecycleProfile {
                client_id: held.client_id.clone(),
                session: Some(held.id),
                connection,
                opens: false,
                creates_session: false,
                may_fence: true,
                mutates_routes: ends && self.has_routes(held.id),
            })
        };
        match input {
            Input::OpenSession {
                connection,
                client_id,
                clean_start,
                expiry,
            } => Some(self.open_profile(*connection, client_id, *clean_start, *expiry, now, false)),
            Input::OpenSessionAt {
                connection,
                client_id,
                clean_start,
                expiry,
                now: at,
            } => Some(self.open_profile(
                *connection,
                client_id,
                *clean_start,
                *expiry,
                Some(now.unwrap_or(*at)),
                false,
            )),
            Input::OpenSessionWillAt {
                connection,
                client_id,
                clean_start,
                expiry,
                now: at,
                ..
            } => Some(self.open_profile(
                *connection,
                client_id,
                *clean_start,
                *expiry,
                Some(now.unwrap_or(*at)),
                true,
            )),
            Input::EndSessionWill {
                connection, expiry, ..
            } => end(
                connection.session,
                Some(connection.generation),
                *expiry == SessionExpiry::OnDisconnect,
            ),
            Input::EndSession { connection, .. } => {
                end(connection.session, Some(connection.generation), true)
            }
            Input::DetachSession { connection, .. } => {
                end(connection.session, Some(connection.generation), false)
            }
            Input::ExpireSession { guard, .. } | Input::EndAbsentSession { guard, .. } => {
                end(guard.session, None, true)
            }
            _ => None,
        }
    }
    /// Every held session: the guard of its current incarnation, its owner
    /// (None: the shared anonymous principal) and whether a connection is
    /// bound to it. Read by a policy reload to find whose sessions it ends.
    pub fn session_owners(
        &self,
    ) -> impl ExactSizeIterator<Item = (SessionGuard, Option<&SharedBytes>, bool)> + '_ {
        self.sessions.as_slice().iter().map(Session::ownership)
    }
    /// What `session_owners` says of `session`; `None` when it is not held.
    #[must_use]
    pub fn held_session(
        &self,
        session: SessionId,
    ) -> Option<(SessionGuard, Option<&SharedBytes>, bool)> {
        self.session_by_id
            .get(&session)
            .and_then(|&idx| self.sessions.as_slice().get(idx))
            .map(Session::ownership)
    }
    /// The held session `guard` names, in the incarnation it names.
    fn guarded(&self, guard: &SessionGuard) -> Option<&Session> {
        self.session_by_id
            .get(&guard.session)
            .and_then(|&idx| self.sessions.as_slice().get(idx))
            .filter(|held| held.opened_by == guard.opened_by)
    }
    /// The owner of the held session `session` (`Some(None)`: the shared
    /// anonymous principal); `None` when it is not held.
    #[must_use]
    pub fn session_owner(&self, session: SessionId) -> Option<Option<&SharedBytes>> {
        self.session_by_id
            .get(&session)
            .and_then(|&idx| self.sessions.as_slice().get(idx))
            .map(|held| held.owner.as_ref())
    }
    /// The client of the stored session `session`, if it is held.
    #[must_use]
    pub fn session_client(&self, session: SessionId) -> Option<&SharedBytes> {
        self.session_by_id
            .get(&session)
            .and_then(|&idx| self.sessions.as_slice().get(idx))
            .map(|held| &held.client_id)
    }
    /// Whether a session of `client_id` is held, live or detached.
    #[must_use]
    pub fn holds_client(&self, client_id: &[u8]) -> bool {
        self.session_by_client.contains_key(client_id)
    }
    /// `lifecycle_profile` of an open, as `plan_session_open` judges it.
    fn open_profile(
        &self,
        connection: ConnectionGeneration,
        client_id: &SharedBytes,
        clean_start: bool,
        expiry: SessionExpiry,
        now: Option<u64>,
        with_will: bool,
    ) -> LifecycleProfile {
        let known = self
            .session_by_client
            .get(client_id)
            .and_then(|&idx| self.sessions.as_slice().get(idx));
        LifecycleProfile {
            client_id: client_id.clone(),
            session: known.map(|s| s.id),
            connection: Some(connection),
            opens: true,
            creates_session: known.is_none(),
            may_fence: Self::open_may_fence(known, clean_start, expiry, now, with_will),
            mutates_routes: self.replaces_routes(known, clean_start, now),
        }
    }
    /// The live lifecycle flights as `lifecycle_profile` presents a
    /// waiting operation, in their order: the session each acts on, and no
    /// connection for an expiry.
    pub fn lifecycle_profiles(&self) -> impl Iterator<Item = LifecycleProfile> + '_ {
        self.lifecycle.iter().map(|f| LifecycleProfile {
            client_id: f.client_id.clone(),
            session: Self::target_session(&f.command.action),
            connection: (!transportless(&f.command.action)).then_some(f.connection),
            opens: f.opens(),
            creates_session: f.creates_session,
            may_fence: f.may_fence,
            mutates_routes: f.mutates_routes,
        })
    }
    /// The session each fenced end guards, if any, in their order.
    pub fn fenced_end_sessions(&self) -> impl Iterator<Item = Option<SessionId>> + '_ {
        self.fenced_ends
            .iter()
            .map(|end| end.guard().map(|g| g.session))
    }
    /// Whether `token` ends the delay of a fenced end.
    #[must_use]
    pub fn end_kept_until(&self, token: DeadlineToken) -> bool {
        self.fenced_ends.iter().any(|end| end.deadline == token)
    }
    /// The number of fenced ends kept.
    #[must_use]
    pub fn fenced_end_count(&self) -> usize {
        self.fenced_ends.len()
    }
    /// What bounds the number of lifecycle operations that can be
    /// admitted one after the other before a dispatch (ADR 0069): the
    /// `Persist`s the room set before the step admits beside those
    /// waiting in the box (`persist_admitted`), the receipts, the
    /// sessions that can still be created, and whether a subscription
    /// change holds those that change the routes.
    #[must_use]
    pub fn lifecycle_room(&self) -> LifecycleRoom {
        let persist = if self.persist_room.free == usize::MAX {
            usize::MAX
        } else {
            self.persist_room
                .free
                .saturating_sub(self.outbox.control_persists())
        };
        LifecycleRoom {
            persist,
            control_receipts: self.receipts.free(ReceiptClass::of_lifecycle(false)),
            open_receipts: self.receipts.free(ReceiptClass::of_lifecycle(true)),
            fresh_sessions: self.sessions.capacity().saturating_sub(self.sessions.len()),
            changes: self.changes_in_flight(),
        }
    }
    /// A digest of the live lifecycle flights and fenced ends: it changes
    /// whenever one joins or leaves, a follow-up replacing its flight in
    /// place included.
    #[must_use]
    pub fn lifecycle_digest(&self) -> u64 {
        let mut digest = ((self.lifecycle.len() as u64) << 32) | self.fenced_ends.len() as u64;
        for flight in &self.lifecycle {
            digest = digest
                .rotate_left(7)
                .wrapping_add(flight.in_flight.operation.sequence().get());
        }
        for end in &self.fenced_ends {
            digest = digest.rotate_left(5).wrapping_add(end.deadline.get());
        }
        digest
    }
    #[must_use]
    pub fn session_status(&self) -> SessionStatus {
        debug_assert!(
            self.slots
                .iter()
                .filter(|(_, slot)| slot.retired)
                .map(|(index, _)| index)
                .eq(self.slots.retired()),
            "the index of retired exchanges drifted from its rows"
        );
        SessionStatus {
            sessions: self.sessions.len(),
            bindings: self.session_by_conn.len(),
            retired_flights: self
                .slots
                .retired()
                .filter(|&index| self.slots[index].in_flight().is_some())
                .count()
                + self.pubsub.retired_flights()
                + self.retired_replay_pages(),
            inbound: self.slots.len(),
            outgoing: self.pubsub.deliveries.len() + self.pubsub.volatile.len(),
            closed_generations: self.closed.len(),
            lifecycle_pending: !self.lifecycle.is_empty() || !self.fenced_ends.is_empty(),
        }
    }
    pub(super) fn session_work_bound(&self, input: &Input) -> u64 {
        let is_session_input = matches!(
            input,
            Input::OpenSession { .. }
                | Input::OpenSessionAt { .. }
                | Input::OpenSessionWillAt { .. }
                | Input::EndSessionWill { .. }
                | Input::EndSession { .. }
                | Input::DetachSession { .. }
                | Input::ExpireSession { .. }
                | Input::EndAbsentSession { .. }
        );
        if !is_session_input && !self.lifecycle_enabled {
            return 0;
        }
        let base = capacity_of(self.sessions.capacity()).min(32);
        if is_session_input {
            base.saturating_mul(2)
        } else {
            base
        }
    }
    /// The operation that asks the store for `action`. An end acts for no open
    /// transport, and may leave a fenced end; an open says for itself what it
    /// creates and may leave.
    fn session_flight(
        &self,
        action: SessionAction,
        client_id: SharedBytes,
        connection: ConnectionGeneration,
        draft: &mut Draft,
    ) -> Result<Flight, Stop> {
        if !self.persist_admitted(draft) {
            return Err(no_persist_room());
        }
        let operation = self.operation(draft)?;
        let opens = action.opens();
        let ends = self.session_ended_by(&action);
        let command = SessionLifecycle { operation, action };
        let recipe = Recipe::SessionLifecycle(command.clone());
        // An open is resolved first after the shorter open delay: its
        // client waits for a CONNACK (ADR 0071).
        let (in_flight, prompt) = if opens {
            let delay = self.open_resolution_delay;
            let in_flight = self.plan_submission_after(operation, recipe, delay, draft)?;
            (in_flight, Prompt::Allowed)
        } else {
            (
                self.plan_submission(operation, recipe, None, draft)?,
                Prompt::Never,
            )
        };
        Ok(Flight {
            command,
            client_id,
            connection,
            connection_closed: !opens,
            creates_session: false,
            may_fence: true,
            ends,
            mutates_routes: ends.is_some_and(|session| self.has_routes(session)),
            held: ends.is_some(),
            submitted_revision: self.route_revision,
            prompt,
            in_flight,
        })
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "one shared planner retains legacy opening semantics and the explicit Will-aware variant"
    )]
    pub(super) fn plan_session_open(
        &self,
        connection: ConnectionGeneration,
        client_id: &SharedBytes,
        clean_start: bool,
        expiry: SessionExpiry,
        now: Option<u64>,
        will: Option<Option<&crate::contract::will::WillSpec>>,
        owner: Option<&SharedBytes>,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        if self.is_closed(connection) {
            return Ok(super::Change::Nothing);
        }
        if self.session_of(connection).is_some() {
            return Self::plan_close(
                connection,
                self.session_of(connection),
                CloseReason::ProtocolError,
                draft,
            );
        }
        // A Will may have gone because its session ends by the time the owner
        // knows: no open that comes behind says that it is earlier.
        let now = now.map(|now| now.max(self.time()));
        let known = self
            .session_by_client
            .get(client_id)
            .and_then(|&idx| self.sessions.as_slice().get(idx));
        // A session belongs to the user who opened it: another user's
        // CONNECT with its ClientID is refused before anything happens to
        // it, takeover and Clean Start included. The store compares again
        // inside the Open's transaction and stays the authority.
        if known.is_some_and(|s| s.owner.as_ref() != owner) {
            draft.emit(|| Effect::SessionRefused {
                connection,
                reason: 0x87,
            })?;
            return Ok(super::Change::Nothing);
        }
        if now.is_none() && known.is_some_and(|s| matches!(s.expiry, SessionExpiry::After(_))) {
            // An old untimed interface cannot turn an unobserved expiry into
            // a resume, even when the requested replacement policy is Never.
            return Err(IMPOSSIBLE);
        }
        let creates_session = known.is_none();
        // The fenced end of the session this CONNECT names is decided
        // first: the old Will disposition precedes any successor.
        if self.fenced_ends_full() || known.is_some_and(|s| self.end_fenced(s.id)) {
            return Err(waiting());
        }
        // It joins the live operations of other clients (ADR 0069).
        let may_fence = Self::open_may_fence(known, clean_start, expiry, now, will.is_some());
        self.starts(
            Joining {
                client_id,
                session: known.map(|s| s.id),
                connection: Some(connection),
                creates_session,
                may_fence,
                mutates_routes: self.replaces_routes(known, clean_start, now),
                opens: true,
            },
            draft,
        )?;
        if let Some(previous) = known.and_then(|s| s.connection) {
            draft.close(previous, CloseReason::SessionTakenOver)?;
        }
        let expected = known.map(|s| SessionGuard {
            session: s.id,
            opened_by: s.opened_by,
        });
        let action = match (now, will) {
            (Some(now), Some(will)) => SessionAction::OpenWillAt {
                owner: owner.cloned(),
                client_id: client_id.clone(),
                expected,
                clean_start,
                expiry,
                now,
                will: will.cloned(),
            },
            // The untimed and Will-less forms carry no owner: only the
            // shared anonymous principal opens through them.
            (_, None) if owner.is_some() => return Err(IMPOSSIBLE),
            (Some(now), None) => SessionAction::OpenAt {
                client_id: client_id.clone(),
                expected,
                clean_start,
                expiry,
                now,
            },
            (None, None) => SessionAction::Open {
                client_id: client_id.clone(),
                expected,
                clean_start,
                expiry,
            },
            (None, Some(_)) => return Err(IMPOSSIBLE),
        };
        let flight = Flight {
            creates_session,
            may_fence,
            ..self.session_flight(action, client_id.clone(), connection, draft)?
        };
        Ok(changed(Change::Submit(flight)))
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "a CONNECT supplies policy, observation and its bounded optional Will"
    )]
    pub(super) fn plan_session_will_open(
        &self,
        connection: ConnectionGeneration,
        client_id: &SharedBytes,
        clean_start: bool,
        expiry: SessionExpiry,
        now: u64,
        will: Option<&crate::contract::will::WillSpec>,
        owner: Option<&SharedBytes>,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        self.plan_session_open(
            connection,
            client_id,
            clean_start,
            expiry,
            Some(now),
            Some(will),
            owner,
            draft,
        )
    }

    pub(super) fn plan_session_will_end(
        &self,
        connection: ConnectionKey,
        opened_by: Option<OperationId>,
        expiry: SessionExpiry,
        observed_at: u64,
        publish: bool,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        let Some(session) = self
            .session_by_id
            .get(&connection.session)
            .and_then(|&idx| self.sessions.as_slice().get(idx))
        else {
            return Ok(super::Change::Nothing);
        };
        if opened_by.is_none()
            || session.opened_by != opened_by
            || session.detached.is_some()
            || session
                .connection
                .is_some_and(|g| g != connection.generation)
        {
            return Ok(super::Change::Nothing);
        }
        if expiry.deadline(observed_at).is_none() {
            return Err(IMPOSSIBLE);
        }
        if self.end_fenced(session.id) {
            return Ok(super::Change::Nothing);
        }
        self.starts(
            Joining::end(
                &session.client_id,
                session.id,
                Some(connection.generation),
                expiry == SessionExpiry::OnDisconnect && self.has_routes(session.id),
            ),
            draft,
        )?;
        draft.end(connection.generation)?;
        let flight = self.session_flight(
            SessionAction::EndWill {
                guard: SessionGuard {
                    session: session.id,
                    opened_by,
                },
                expiry,
                observed_at,
                publish,
            },
            session.client_id.clone(),
            connection.generation,
            draft,
        )?;
        Ok(changed(Change::Submit(flight)))
    }

    pub(super) fn plan_session_end(
        &self,
        connection: ConnectionKey,
        opened_by: Option<OperationId>,
        reason: SessionEndReason,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        let Some(session) = self
            .session_by_id
            .get(&connection.session)
            .and_then(|&idx| self.sessions.as_slice().get(idx))
        else {
            return Ok(super::Change::Nothing);
        };
        if session.opened_by != opened_by
            || session
                .connection
                .is_some_and(|g| g != connection.generation)
        {
            return Ok(super::Change::Nothing);
        }
        if self.end_fenced(session.id) {
            return Ok(super::Change::Nothing);
        }
        self.starts(
            Joining::end(
                &session.client_id,
                session.id,
                Some(connection.generation),
                self.has_routes(session.id),
            ),
            draft,
        )?;
        draft.end(connection.generation)?;
        let flight = self.session_flight(
            SessionAction::Close {
                guard: SessionGuard {
                    session: session.id,
                    opened_by,
                },
                reason,
            },
            session.client_id.clone(),
            connection.generation,
            draft,
        )?;
        Ok(changed(Change::Submit(flight)))
    }
    pub(super) fn plan_session_detach(
        &self,
        connection: ConnectionKey,
        opened_by: Option<OperationId>,
        expiry: SessionExpiry,
        observed_at: u64,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        let Some(session) = self
            .session_by_id
            .get(&connection.session)
            .and_then(|&idx| self.sessions.as_slice().get(idx))
        else {
            return Ok(super::Change::Nothing);
        };
        if opened_by.is_none()
            || session.opened_by != opened_by
            || session.detached.is_some()
            || session
                .connection
                .is_some_and(|g| g != connection.generation)
        {
            return Ok(super::Change::Nothing);
        }
        if expiry == SessionExpiry::OnDisconnect || expiry.deadline(observed_at).is_none() {
            return Err(IMPOSSIBLE);
        }
        if self.end_fenced(session.id) {
            return Ok(super::Change::Nothing);
        }
        self.starts(
            Joining::end(
                &session.client_id,
                session.id,
                Some(connection.generation),
                false,
            ),
            draft,
        )?;
        draft.end(connection.generation)?;
        let flight = self.session_flight(
            SessionAction::Detach {
                guard: SessionGuard {
                    session: session.id,
                    opened_by,
                },
                expiry,
                observed_at,
            },
            session.client_id.clone(),
            connection.generation,
            draft,
        )?;
        Ok(changed(Change::Submit(flight)))
    }
    pub(super) fn plan_session_expire(
        &self,
        guard: SessionGuard,
        detached: SessionDetachment,
        now: u64,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        let Some(session) = self
            .session_by_id
            .get(&guard.session)
            .and_then(|&idx| self.sessions.as_slice().get(idx))
        else {
            return Ok(super::Change::Nothing);
        };
        if session.opened_by != guard.opened_by
            || session.connection.is_some()
            || session.detached() != Some(detached)
            || !detached.deadline.is_some_and(|deadline| now >= deadline)
            || self.end_fenced(session.id)
        {
            return Ok(super::Change::Nothing);
        }
        self.starts(
            Joining::end(
                &session.client_id,
                session.id,
                None,
                self.has_routes(session.id),
            ),
            draft,
        )?;
        // This transportless flight never emits a frame/close or exposes the
        // placeholder generation; its SessionChanged effect carries None.
        let flight = self.session_flight(
            SessionAction::Expire {
                guard,
                detached,
                now,
            },
            session.client_id.clone(),
            ConnectionGeneration::new(0),
            draft,
        )?;
        Ok(changed(Change::Submit(flight)))
    }
    /// The end of the detached session `guard` names, whatever its expiry: a
    /// policy reload removed its owner, and the store deletes its Wills
    /// (`SessionEndReason::PolicyRevoked`); or its client asks for a new one, and
    /// the Will that waits in this one is to be published first (`Replaced`).
    /// Like an expiry it has no transport. Nothing when the session is not that
    /// detached one.
    pub(super) fn plan_absent_session_end(
        &self,
        guard: SessionGuard,
        reason: SessionEndReason,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        let Some(session) = self
            .session_by_id
            .get(&guard.session)
            .and_then(|&idx| self.sessions.as_slice().get(idx))
        else {
            return Ok(super::Change::Nothing);
        };
        if session.opened_by != guard.opened_by
            || session.connection.is_some()
            || self.end_fenced(session.id)
        {
            return Ok(super::Change::Nothing);
        }
        self.starts(
            Joining::end(
                &session.client_id,
                session.id,
                None,
                self.has_routes(session.id),
            ),
            draft,
        )?;
        let flight = self.session_flight(
            SessionAction::Close { guard, reason },
            session.client_id.clone(),
            ConnectionGeneration::new(0),
            draft,
        )?;
        Ok(changed(Change::Submit(flight)))
    }
    pub(super) fn plan_session_transport_closed(
        &self,
        connection: ConnectionGeneration,
        draft: &mut Draft,
    ) -> Result<Option<super::Change>, Stop> {
        if let Some(flight) = self.lifecycle.iter().find(|f| {
            f.connection == connection
                && matches!(
                    f.command.action,
                    SessionAction::Open { .. }
                        | SessionAction::OpenAt { .. }
                        | SessionAction::OpenWillAt { .. }
                )
        }) {
            draft.end(connection)?;
            return Ok(Some(changed(Change::TransportClosed(
                flight.in_flight.operation,
            ))));
        }
        let Some(session) = self
            .session_of(connection)
            .and_then(|idx| self.sessions.as_slice().get(idx))
        else {
            return Ok(None);
        };
        // The product opens every session Will-managed (its CONNECTs open
        // with their Will disposition): this branch plans no end for them.
        // The runtime's test-build check on admissions outside its plan is
        // the guard.
        if session.will_managed
            || session.expiry != SessionExpiry::OnDisconnect
            || self.end_fenced(session.id)
        {
            return Ok(None);
        }
        let covered = self
            .lifecycle
            .iter()
            .any(|flight| match &flight.command.action {
                SessionAction::Open { expected, .. }
                | SessionAction::OpenAt { expected, .. }
                | SessionAction::OpenWillAt { expected, .. } => expected
                    .is_some_and(|g| g.session == session.id && g.opened_by == session.opened_by),
                SessionAction::Close { guard, .. }
                | SessionAction::Detach { guard, .. }
                | SessionAction::Expire { guard, .. }
                | SessionAction::EndWill { guard, .. } => {
                    guard.session == session.id && guard.opened_by == session.opened_by
                }
            });
        // Its end already in flight; otherwise the end is planned and
        // waits there for its admission.
        if covered {
            return Ok(None);
        }
        self.plan_session_end(
            ConnectionKey {
                session: session.id,
                generation: connection,
            },
            session.opened_by,
            SessionEndReason::TransportLost,
            draft,
        )
        .map(Some)
    }
    fn followup_for_closed_open(
        &self,
        flight: &Flight,
        change: SessionChange,
        draft: &mut Draft,
    ) -> Result<Option<Flight>, Stop> {
        // The runtime captured normal/abnormal intent before any delayed Open
        // result. Only its EndSessionWill may decide this attachment's Will.
        if matches!(flight.command.action, SessionAction::OpenWillAt { .. }) {
            return Ok(None);
        }
        let SessionChange::Opened {
            session,
            expiry: SessionExpiry::OnDisconnect,
            ..
        } = change
        else {
            return Ok(None);
        };
        if !flight.connection_closed && !self.closed.iter().any(|g| *g == flight.connection) {
            return Ok(None);
        }
        if !self.receipts.control_available() {
            return Ok(None);
        }
        self.session_flight(
            SessionAction::Close {
                guard: SessionGuard {
                    session,
                    opened_by: Some(flight.in_flight.operation),
                },
                reason: SessionEndReason::TransportLost,
            },
            flight.client_id.clone(),
            flight.connection,
            draft,
        )
        .map(Some)
    }
    fn followup_for_refused_takeover(
        &self,
        flight: &Flight,
        draft: &mut Draft,
    ) -> Result<Option<Flight>, Stop> {
        if matches!(flight.command.action, SessionAction::OpenWillAt { .. }) {
            return Ok(None);
        }
        let (SessionAction::Open {
            expected: Some(guard),
            ..
        }
        | SessionAction::OpenAt {
            expected: Some(guard),
            ..
        }) = flight.command.action
        else {
            return Ok(None);
        };
        let Some(previous) = self
            .guarded(&guard)
            .filter(|s| s.expiry == SessionExpiry::OnDisconnect && s.connection.is_none())
        else {
            return Ok(None);
        };
        // The earlier takeover closed this ephemeral transport before Open.
        // A refused Open cannot make that old incarnation persistent again.
        // Keep the result unapplied if even the reserved close lane is full.
        if !self.receipts.control_available() {
            return Err(waiting());
        }
        self.session_flight(
            SessionAction::Close {
                guard,
                reason: SessionEndReason::TransportLost,
            },
            previous.client_id.clone(),
            flight.connection,
            draft,
        )
        .map(Some)
    }
    pub(super) fn plan_session_result(
        &self,
        effect: EffectId,
        operation: OperationId,
        reply: &StoreReply,
        draft: &mut Draft,
    ) -> Result<Option<super::Change>, Stop> {
        let Some(flight) = self
            .lifecycle
            .iter()
            .find(|f| f.in_flight.operation == operation)
        else {
            return Ok(None);
        };
        if !flight.in_flight.answers.names(effect) {
            return Ok(Some(super::Change::Nothing));
        }
        let outcome = match reply {
            StoreReply::Outcome(o) => *o,
            StoreReply::Violation(StoreViolation::RecipeMismatch) => {
                return Err(Stop::Fatal(CoreFault::RecipeMismatch { operation }));
            }
        };
        let verdict = flight
            .in_flight
            .phase
            .on(CommandEvent::StoreResult(OutcomeClass::of(&outcome)));
        match (verdict, outcome) {
            (
                Verdict::Transition(CommandPhase::Committed),
                StoreOutcome::Committed(CommitFacts::SessionLifecycle(change)),
            ) => {
                if !self.valid_session_change(flight, change) {
                    return Err(Stop::Fatal(CoreFault::ContradictoryOutcome { operation }));
                }
                draft.receipt_consumed = Some(operation);
                let finished = Finished::new(
                    operation,
                    flight.in_flight.answers.clone(),
                    CommandPhase::Consumed,
                    Some(CommitFacts::SessionLifecycle(change)),
                );
                draft.emit(|| Effect::SessionChanged {
                    operation,
                    connection: if transportless(&flight.command.action) {
                        None
                    } else {
                        Some(flight.connection)
                    },
                    client_id: flight.client_id.clone(),
                    change,
                })?;
                let retired_session = match change {
                    SessionChange::Closed { session, .. } => Some(session),
                    SessionChange::Opened { retired, .. } => retired,
                    SessionChange::Detached { .. } => None,
                };
                if let Some(retired_session) = retired_session
                    && self.pubsub.deliveries.has_qos0_ready()
                {
                    for (delivery, target, op) in self
                        .pubsub
                        .deliveries
                        .qos0_ready_for_session(retired_session, draft.closed)
                    {
                        draft.emit(|| Effect::Qos0Dropped {
                            origin: crate::contract::pubsub::Qos0Origin::Consumed {
                                delivery,
                                operation: op,
                            },
                            target: Some(target),
                            receivers: 1,
                            reason: crate::contract::pubsub::Qos0DropReason::ConnectionClosed,
                        })?;
                    }
                }
                let followup = self.followup_for_closed_open(flight, change, draft)?;
                if let SessionChange::Opened {
                    session,
                    session_present,
                    ..
                } = change
                    && !flight.connection_closed
                    && !self.closed.iter().any(|g| *g == flight.connection)
                {
                    draft.frame(
                        ConnectionKey {
                            session,
                            generation: flight.connection,
                        },
                        OutboundFrame::Connack { session_present },
                    )?;
                }
                Ok(Some(changed(Change::Applied {
                    operation,
                    finished,
                    change,
                    followup,
                })))
            }
            (
                Verdict::Transition(CommandPhase::RejectedCertain),
                StoreOutcome::RejectedCertain(reason),
            ) => {
                draft.receipt_consumed = Some(operation);
                let finished = Finished::new(
                    operation,
                    flight.in_flight.answers.clone(),
                    CommandPhase::RejectedCertain,
                    None,
                );
                // A fenced end never executed, and the end is still owed:
                // it is kept, exactly, and issued again after the
                // resolution delay. A fenced open keeps its refusal.
                if reason == RejectReason::Fenced
                    && matches!(
                        flight.command.action,
                        SessionAction::Close { .. }
                            | SessionAction::Detach { .. }
                            | SessionAction::Expire { .. }
                            | SessionAction::EndWill { .. }
                    )
                {
                    let deadline = self.arm_deadline(draft)?;
                    return Ok(Some(changed(Change::Fenced {
                        operation,
                        finished,
                        end: FencedEnd {
                            action: flight.command.action.clone(),
                            client_id: flight.client_id.clone(),
                            connection: flight.connection,
                            deadline,
                        },
                    })));
                }
                if matches!(
                    flight.command.action,
                    SessionAction::Open { .. }
                        | SessionAction::OpenAt { .. }
                        | SessionAction::OpenWillAt { .. }
                ) && !flight.connection_closed
                {
                    // A fenced open certainly never executes: Server
                    // unavailable (ADR 0071).
                    draft.emit(|| Effect::SessionRefused {
                        connection: flight.connection,
                        reason: match reason {
                            // A collection of receipts makes the room.
                            RejectReason::CapacityExceeded(Resource::ReceiptSlots) => 0x89,
                            RejectReason::SessionCapacityExceeded
                            | RejectReason::CapacityExceeded(_) => 0x97,
                            RejectReason::Fenced => 0x88,
                            RejectReason::OwnerMismatch => 0x87,
                            _ => 0x80,
                        },
                    })?;
                }
                let followup = self.followup_for_refused_takeover(flight, draft)?;
                Ok(Some(changed(Change::Refused {
                    operation,
                    finished,
                    followup,
                })))
            }
            // An undecided answer spends the prompt resolution of an
            // open at once rather than after its deadline (ADR 0071).
            (Verdict::Transition(CommandPhase::Indeterminate), _)
                if flight.prompt == Prompt::Allowed =>
            {
                self.plan_prompt_resolution(flight, CommandPhase::Indeterminate, draft)
                    .map(Some)
            }
            (Verdict::Transition(CommandPhase::Indeterminate), _) => {
                let prompt = (flight.prompt == Prompt::Probing(effect)).then_some(Prompt::Spent);
                // Undecided again, with no prompt to spend: the phase stays
                // and no deadline, resolution or prompt changes, so the
                // answer is absorbed.
                if prompt.is_none() && flight.in_flight.phase == CommandPhase::Indeterminate {
                    return Ok(Some(super::Change::Nothing));
                }
                Ok(Some(changed(Change::Await {
                    operation,
                    phase: CommandPhase::Indeterminate,
                    deadline: None,
                    resolution: None,
                    prompt,
                })))
            }
            _ => Err(IMPOSSIBLE),
        }
    }
    /// Spends the prompt resolution of an open when fewer than
    /// [`PROMPT_OPEN_RESOLUTIONS`] are unanswered: a `ResolveAndFence`, and
    /// a deadline after the full resolution delay. Otherwise the open keeps
    /// its permission and gets a deadline after the open resolution delay,
    /// at which it tries again. Either deadline replaces the one armed, so
    /// an earlier deadline resolves nothing. The writer serves the
    /// lifecycle commands of the owner in order: the resolution cannot
    /// overtake the open it resolves.
    fn plan_prompt_resolution(
        &self,
        flight: &Flight,
        phase: CommandPhase,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        let operation = flight.in_flight.operation;
        let probing = self
            .lifecycle
            .iter()
            .filter(|f| matches!(f.prompt, Prompt::Probing(_)))
            .count();
        let (resolution, prompt, delay) =
            if probing < PROMPT_OPEN_RESOLUTIONS && self.resolution_admitted(operation) {
                let effect = draft.emit(|| Effect::ResolveAndFence { operation })?;
                (Some(effect), Prompt::Probing(effect), self.resolution_delay)
            } else {
                (None, Prompt::Allowed, self.open_resolution_delay)
            };
        let deadline = self.arm_deadline_after(delay, draft)?;
        Ok(changed(Change::Await {
            operation,
            phase,
            deadline: Some(deadline),
            resolution,
            prompt: Some(prompt),
        }))
    }
    fn valid_session_change(&self, flight: &Flight, change: SessionChange) -> bool {
        // The revision an answer carries is checked against the one the
        // owner held at the operation's submission: answers of one group
        // are applied in any order, and one applied earlier may carry a
        // later revision (ADR 0069).
        let (Some(_), Some(submitted)) = (self.route_revision, flight.submitted_revision) else {
            return false;
        };
        match (&flight.command.action, change) {
            (
                SessionAction::Open {
                    expected,
                    clean_start,
                    expiry,
                    ..
                }
                | SessionAction::OpenAt {
                    expected,
                    clean_start,
                    expiry,
                    ..
                }
                | SessionAction::OpenWillAt {
                    expected,
                    clean_start,
                    expiry,
                    ..
                },
                SessionChange::Opened {
                    session,
                    revision,
                    session_present,
                    expiry: reported,
                    retired,
                    route_revision,
                    ..
                },
            ) => {
                let old = expected.and_then(|guard| self.guarded(&guard));
                let now = match flight.command.action {
                    SessionAction::OpenAt { now, .. } | SessionAction::OpenWillAt { now, .. } => {
                        Some(now)
                    }
                    _ => None,
                };
                let resumes = old.is_some_and(|s| !s.is_replaced(*clean_start, now));
                (expected.is_none() || old.is_some())
                    && reported == *expiry
                    && session_present == resumes
                    && route_revision >= submitted
                    && if resumes {
                        old.is_some_and(|s| s.id == session && s.revision == revision)
                            && retired.is_none()
                    } else {
                        retired == old.map(|s| s.id)
                            && (retired.is_some() || self.sessions.len() < self.sessions.capacity())
                            && revision == Revision::new(1)
                            && session.get() > 0
                            && !self.session_by_id.contains_key(&session)
                    }
            }
            (
                SessionAction::Detach {
                    guard,
                    expiry,
                    observed_at,
                }
                | SessionAction::EndWill {
                    guard,
                    expiry,
                    observed_at,
                    ..
                },
                SessionChange::Detached {
                    session,
                    expiry: reported,
                    detached,
                },
            ) => {
                session == guard.session
                    && *expiry != SessionExpiry::OnDisconnect
                    && reported == *expiry
                    && expiry.deadline(*observed_at) == Some(detached.deadline)
                    && detached.operation == flight.command.operation
                    && self.guarded(guard).is_some_and(|s| {
                        s.detached.is_none() && s.connection.is_none_or(|g| g == flight.connection)
                    })
            }
            (
                SessionAction::Close { guard, .. }
                | SessionAction::EndWill {
                    guard,
                    expiry: SessionExpiry::OnDisconnect,
                    ..
                },
                SessionChange::Closed {
                    session,
                    route_revision,
                    ..
                },
            ) => {
                session == guard.session
                    && route_revision >= submitted
                    && self.guarded(guard).is_some()
            }
            (
                SessionAction::Expire {
                    guard,
                    detached,
                    now,
                },
                SessionChange::Closed {
                    session,
                    route_revision,
                    ..
                },
            ) => {
                session == guard.session
                    && route_revision >= submitted
                    && self.guarded(guard).is_some_and(|s| {
                        s.connection.is_none()
                            && s.detached() == Some(*detached)
                            && detached.deadline.is_some_and(|deadline| *now >= deadline)
                    })
            }
            _ => false,
        }
    }
    pub(super) fn plan_session_deadline(
        &self,
        token: DeadlineToken,
        draft: &mut Draft,
    ) -> Result<Option<super::Change>, Stop> {
        if let Some(end) = self.fenced_ends.iter().find(|end| end.deadline == token) {
            return self.plan_fenced_reissue(end, draft).map(Some);
        }
        let Some(flight) = self
            .lifecycle
            .iter()
            .find(|f| f.in_flight.deadline() == Some(token))
        else {
            return Ok(None);
        };
        let Verdict::Transition(phase) = flight.in_flight.phase.on(CommandEvent::ResultTimeout)
        else {
            return Err(IMPOSSIBLE);
        };
        // No room for the answer of a resolution: the deadline waits for
        // an answer to be disposed of, whatever resolution it would ask for.
        let operation = flight.in_flight.operation;
        if !self.resolution_admitted(operation) {
            return Err(no_resolution_room());
        }
        // The first deadline of an open no answer reached: its prompt
        // resolution (ADR 0071).
        if flight.prompt == Prompt::Allowed {
            return self.plan_prompt_resolution(flight, phase, draft).map(Some);
        }
        let effect = draft.emit(|| Effect::ResolveAndFence { operation })?;
        let deadline = draw(&mut draft.counters.deadline, DeadlineToken::checked_next)?;
        draft.emit(|| Effect::ArmDeadline {
            token: deadline,
            after: self.resolution_delay,
        })?;
        Ok(Some(changed(Change::Await {
            operation,
            phase,
            deadline: Some(deadline),
            resolution: Some(effect),
            // A prompt resolution left unanswered this long no longer
            // holds a place among the prompt ones.
            prompt: matches!(flight.prompt, Prompt::Probing(_)).then_some(Prompt::Spent),
        })))
    }
    /// Issues a fenced end again, under a fresh operation, if the session
    /// still is as it was when the end was decided; for an expiry, the same
    /// detachment and a deadline reached at the original observation.
    /// Otherwise the end is no longer owed. It waits, as any end, for the
    /// lifecycle and the subscription control to be idle and for a place
    /// among the control receipts: the deadline is handed back.
    fn plan_fenced_reissue(
        &self,
        end: &FencedEnd,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        let owed = end.guard().is_some_and(|guard| {
            self.session_by_id
                .get(&guard.session)
                .and_then(|&idx| self.sessions.as_slice().get(idx))
                .is_some_and(|s| {
                    s.opened_by == guard.opened_by
                        && match &end.action {
                            SessionAction::Expire { detached, now, .. } => {
                                s.connection.is_none()
                                    && s.detached() == Some(*detached)
                                    && detached.deadline.is_some_and(|deadline| *now >= deadline)
                            }
                            SessionAction::Detach { .. } | SessionAction::EndWill { .. } => {
                                s.detached.is_none()
                                    && s.connection.is_none_or(|g| g == end.connection)
                            }
                            _ => s.connection.is_none_or(|g| g == end.connection),
                        }
                })
        });
        if !owed {
            return Ok(changed(Change::Reissued {
                deadline: end.deadline,
                flight: None,
            }));
        }
        // It leaves the fenced ends for the live flights: no room among
        // the fenced ends is taken, it joins as any end of its session.
        let mutates_routes =
            (self.session_ended_by(&end.action)).is_some_and(|session| self.has_routes(session));
        if !self.lifecycle_joins(Joining {
            client_id: &end.client_id,
            session: Self::target_session(&end.action),
            connection: (!transportless(&end.action)).then_some(end.connection),
            creates_session: false,
            may_fence: true,
            mutates_routes,
            opens: false,
        }) {
            return Err(waiting());
        }
        if mutates_routes {
            self.no_change_in_flight(draft)?;
        }
        let flight = self.session_flight(
            end.action.clone(),
            end.client_id.clone(),
            end.connection,
            draft,
        )?;
        Ok(changed(Change::Reissued {
            deadline: end.deadline,
            flight: Some(flight),
        }))
    }
    pub(super) fn apply_session(&mut self, change: Change) -> Result<(), CoreFault> {
        self.lifecycle_dispatch_dirty = true;
        match change {
            Change::Submit(flight) => {
                self.lifecycle_enabled = true;
                self.lifecycle.push(flight);
            }
            Change::TransportClosed(operation) => {
                let flight = self
                    .lifecycle
                    .iter_mut()
                    .find(|f| f.in_flight.operation == operation)
                    .ok_or(CoreFault::StalePlan)?;
                flight.connection_closed = true;
            }
            Change::Await {
                operation,
                phase,
                deadline,
                resolution,
                prompt,
            } => {
                let flight = self
                    .lifecycle
                    .iter_mut()
                    .find(|f| f.in_flight.operation == operation)
                    .ok_or(CoreFault::StalePlan)?;
                flight.in_flight.phase = phase;
                if let Some(deadline) = deadline {
                    flight.in_flight.deadline = deadline;
                }
                if let Some(effect) = resolution {
                    let prev =
                        core::mem::replace(&mut flight.in_flight.answers, Answers::new(effect));
                    flight.in_flight.answers = prev.with(effect);
                }
                if let Some(prompt) = prompt {
                    flight.prompt = prompt;
                }
            }
            Change::Applied {
                operation,
                finished,
                change,
                followup,
            } => {
                let pos = self
                    .lifecycle
                    .iter()
                    .position(|f| f.in_flight.operation == operation)
                    .ok_or(CoreFault::StalePlan)?;
                let flight = self.lifecycle.remove(pos);
                // The end of a session that has a Will leaves it Pending,
                // unless it cancels it: the inventory owes a read. No other
                // end asks for one: with clients that come and go, each read
                // would stand between the commands the writer commits
                // together.
                let ended = match (&flight.command.action, &change) {
                    (SessionAction::EndWill { guard, .. }, _) => Some(guard.session),
                    (_, SessionChange::Closed { session, .. }) => Some(*session),
                    (_, SessionChange::Opened { retired, .. }) => *retired,
                    (_, SessionChange::Detached { .. }) => None,
                };
                let armed = ended
                    .and_then(|session| self.session_by_id.get(&session))
                    .and_then(|&index| self.sessions.as_slice().get(index))
                    .and_then(|session| session.will_delay);
                let cancelled = matches!(
                    flight.command.action,
                    SessionAction::EndWill { publish: false, .. }
                );
                let due = match flight.command.action {
                    SessionAction::EndWill {
                        expiry,
                        observed_at,
                        ..
                    } => {
                        self.wills.lost_at = self.wills.lost_at.max(observed_at);
                        armed.map(|delay| will::due(delay, observed_at, expiry))
                    }
                    // It ends for want of the Will that waits in it.
                    SessionAction::Close {
                        reason: SessionEndReason::Replaced,
                        ..
                    } => Some(will::AT_ONCE),
                    _ => armed.map(|_| will::AT_ONCE),
                };
                if let Some(at) = due.filter(|_| !cancelled) {
                    self.wills.comes_due(at, self.time());
                }
                // A session that goes returns its routes and its stored
                // deliveries, and a Will that is cancelled its room: one put
                // off for want of them may go now.
                let goes = matches!(
                    change,
                    SessionChange::Closed { .. }
                        | SessionChange::Opened {
                            retired: Some(_),
                            ..
                        }
                );
                if goes {
                    self.will_routes_removed();
                }
                if goes || armed.is_some() && cancelled {
                    self.will_stored_released();
                }
                match change {
                    SessionChange::Opened {
                        session,
                        revision,
                        expiry,
                        retired,
                        route_revision,
                        cancelled,
                        session_present,
                    } => {
                        if let Some(old) = retired {
                            self.retire_session(old)?;
                        }
                        let connection = (!flight.connection_closed
                            && !self.is_closed(flight.connection))
                        .then_some(flight.connection);
                        let owner = match &flight.command.action {
                            SessionAction::OpenWillAt { owner, .. } => owner.clone(),
                            _ => None,
                        };
                        // A resumed session keeps its count.
                        let queued_messages = self
                            .session_by_id
                            .get(&session)
                            .and_then(|&index| self.sessions.as_slice().get(index))
                            .map_or(0, |held| held.queued_messages);
                        // The one place that decides it.
                        let in_memory = !session_present && expiry == SessionExpiry::OnDisconnect;
                        let value = Session {
                            in_memory,
                            owner,
                            queued_messages,
                            id: session,
                            client_id: flight.client_id,
                            revision,
                            connection,
                            expiry,
                            opened_by: Some(finished.operation),
                            detached: None,
                            will_managed: matches!(
                                flight.command.action,
                                SessionAction::OpenWillAt { .. }
                            ),
                            will_delay: match &flight.command.action {
                                SessionAction::OpenWillAt {
                                    will: Some(will), ..
                                } => Some(will.properties.delay),
                                _ => None,
                            },
                        };
                        let bound = value.connection.is_some();
                        if let Some(&index) = self.session_by_id.get(&session) {
                            self.replace_session(index, value)?;
                        } else {
                            self.push_session(value)?;
                        }
                        if in_memory && let Some(generation) = connection {
                            self.begin_line(session, generation);
                        }
                        // The connection's settings came with its CONNECT:
                        // the scan owed to the session goes to them now.
                        if bound {
                            self.hand_discovery_owed(session);
                        }
                        if cancelled.routes > 0 {
                            self.merge_route_revision(route_revision);
                        }
                    }
                    SessionChange::Detached {
                        session,
                        expiry,
                        detached,
                    } => {
                        let &index = self
                            .session_by_id
                            .get(&session)
                            .ok_or(CoreFault::StalePlan)?;
                        self.set_session_connection(index, None)?;
                        let held = &mut self.sessions.as_mut_slice()[index];
                        held.expiry = expiry;
                        held.detached = Some(alloc::boxed::Box::new(detached));
                        held.will_delay = None;
                    }
                    SessionChange::Closed {
                        session,
                        route_revision,
                        cancelled,
                    } => {
                        self.retire_session(session)?;
                        if cancelled.routes > 0 {
                            self.merge_route_revision(route_revision);
                        }
                    }
                }
                self.remember_finished(finished)?;
                if let Some(next_flight) = followup {
                    self.lifecycle.push(next_flight);
                }
            }
            Change::Refused {
                operation,
                finished,
                followup,
            } => {
                let pos = self
                    .lifecycle
                    .iter()
                    .position(|f| f.in_flight.operation == operation)
                    .ok_or(CoreFault::StalePlan)?;
                let refused = self.lifecycle.remove(pos);
                self.remember_finished(finished)?;
                if let Some(next_flight) = followup {
                    self.lifecycle.push(next_flight);
                }
                // The session stays as it was: what waited for the answer
                // goes on.
                if let Some(session) = Self::target_session(&refused.command.action)
                    && self.replay_page_due(session).is_some()
                {
                    self.push_ready_target_once(session);
                }
            }
            Change::Fenced {
                operation,
                finished,
                end,
            } => {
                let pos = self
                    .lifecycle
                    .iter()
                    .position(|f| f.in_flight.operation == operation)
                    .ok_or(CoreFault::StalePlan)?;
                self.fenced_ends
                    .try_reserve(1)
                    .map_err(|_| CoreFault::AllocationFailed)?;
                self.lifecycle.remove(pos);
                self.remember_finished(finished)?;
                self.fenced_ends.push(end);
            }
            Change::Reissued { deadline, flight } => {
                let pos = self
                    .fenced_ends
                    .iter()
                    .position(|end| end.deadline == deadline)
                    .ok_or(CoreFault::StalePlan)?;
                self.fenced_ends.remove(pos);
                if let Some(flight) = flight {
                    self.lifecycle.push(flight);
                }
            }
        }
        Ok(())
    }
    /// The route revision an applied answer carries, merged by its
    /// maximum: answers of one group are applied in any order (ADR 0069).
    /// Only that of an answer that removed routes: another one may carry the
    /// revision of a subscription change whose answer has not come yet.
    fn merge_route_revision(&mut self, route_revision: Revision) {
        self.route_revision = Some(
            self.route_revision
                .map_or(route_revision, |held| held.max(route_revision)),
        );
    }
    pub(super) fn retire_session(&mut self, session: SessionId) -> Result<(), CoreFault> {
        if let Some(&index) = self.session_by_id.get(&session) {
            if let Some(generation) = self.sessions.as_slice()[index].connection {
                for (_, _, done) in self.pubsub.close(generation, &*self.work) {
                    self.remember_finished(done)?;
                }
                self.lines.end(generation);
            }
            let _ = self.remove_session_at(index)?;
        }
        self.remove_routes_of(session);
        self.end_exchanges(self.slots.retire(session))?;
        for (_, _, done) in self.pubsub.retire_session(session) {
            self.remember_finished(done)?;
        }
        Ok(())
    }
}

/// A lifecycle action with no transport: the expiry of a detached session
/// and the revocation of one. Its flight carries the placeholder generation
/// 0, which names no connection.
fn transportless(action: &SessionAction) -> bool {
    matches!(
        action,
        SessionAction::Expire { .. }
            | SessionAction::Close {
                reason: SessionEndReason::PolicyRevoked,
                ..
            }
    )
}

#[cfg(test)]
mod lifecycle_batch;
#[cfg(test)]
mod ownership;
#[cfg(test)]
mod tests;
